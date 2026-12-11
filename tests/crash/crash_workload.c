/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * crash_workload: deterministic workload generator and crash-consistency verifier for
 * kernel block-layer (dm-log-writes / dm-flakey) and QEMU/KVM hard power-cut testing.
 *
 * Modes:
 *   --mode step       Execute --steps N deterministic steps over TCP against --nodes H:P[,...],
 *                     recording BEGIN/ACK/FAIL to --ledger FILE (fsync'd on host), and optionally
 *                     issuing `dmsetup message <dmdev> 0 mark ack_<step>` after each ACK.
 *   --mode continuous Continuously execute steps over TCP until SIGINT/SIGTERM or --seconds S,
 *                     reconnecting across abrupt VM power cuts / EIO failures and recording every
 *                     acknowledged step durably to --ledger FILE.
 *   --mode verify-dir Open a local/replayed database directory (--dir PATH) directly with libtsdb
 *                     (triggering WAL + intent + MANIFEST recovery) and verify durability, atomic
 *                     batch visibility, mutations (delete/replace), and QUERY_LATEST against
 *                     --ledger FILE (optionally bounded by --at-step K).
 *   --mode verify-net Connect over TCP to --nodes H:P[,...] (single node or cluster) and run the
 *                     same full verification against --ledger FILE.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "tsdb.h"
#include "tsdb_client.h"

#define N_WAL_SERIES    4
#define WAL_ROWS_STEP   16
#define BIG_ROWS_STEP   2048
#define MUT_ROWS_STEP   8
#define MUT_REPL_ROWS   4
#define BIG_TS_STRIDE   100 /* 2048 * 100ms = 204.8s -> spans >3 partitions at --partition-ms 60000 */
#define TOKEN_MAGIC_VAL 0x5453444243524153LL

static int parse_u64_opt(const char *opt, const char *val, uint64_t *out) {
    if (!val || !val[0] || val[0] == '-') {
        fprintf(stderr, "crash-workload: invalid %s value: %s\n", opt, val ? val : "(null)");
        return -1;
    }
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(val, &end, 10);
    if (errno != 0 || !end || *end != '\0') {
        fprintf(stderr, "crash-workload: invalid %s value: %s\n", opt, val);
        return -1;
    }
    *out = (uint64_t)v;
    return 0;
}

static int parse_int_opt(const char *opt, const char *val, int *out) {
    uint64_t v = 0;
    if (parse_u64_opt(opt, val, &v) < 0 || v > INT32_MAX) {
        fprintf(stderr, "crash-workload: invalid %s value: %s\n", opt, val ? val : "(null)");
        return -1;
    }
    *out = (int)v;
    return 0;
}

static volatile sig_atomic_t g_stop = 0;

static void on_sig(int sig) {
    (void)sig;
    g_stop = 1;
}

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static int64_t wal_ts(uint64_t step, int row) {
    return (int64_t)(step * 1000ULL + (uint64_t)row);
}

static int64_t wal_val(uint64_t step, int sidx, int row) {
    return (int64_t)((step << 20) | ((uint64_t)sidx << 12) | (uint64_t)row);
}

static int64_t big_ts(uint64_t step, int row) {
    return (int64_t)(step * 300000ULL + (uint64_t)row * BIG_TS_STRIDE);
}

static int64_t big_val(uint64_t step, int row) {
    return (int64_t)((step << 20) | 0x50000ULL | (uint64_t)row);
}

static int64_t mut_ts(uint64_t step, int row) {
    return (int64_t)(step * 1000ULL + (uint64_t)row);
}

static int64_t mut_init_val(uint64_t step, int row) {
    return (int64_t)((step << 20) | 0xA0000ULL | (uint64_t)row);
}

static int64_t mut_repl_val(uint64_t repl_step, int row) {
    return (int64_t)((repl_step << 20) | 0xB0000ULL | (uint64_t)row);
}

static int ledger_append(int fd, const char *line) {
    size_t len = strlen(line);
    size_t done = 0;
    while (done < len) {
        ssize_t n = write(fd, line + done, len - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        done += (size_t)n;
    }
    if (fsync(fd) < 0) return -1;
    return 0;
}

static int emit_dm_mark(const char *dm_dev, uint64_t step) {
    if (!dm_dev || !dm_dev[0]) return 0;
    char label[64];
    snprintf(label, sizeof(label), "ack_%" PRIu64, step);
    pid_t pid = fork();
    if (pid < 0) {
        perror("fork dmsetup");
        return -1;
    }
    if (pid == 0) {
        execlp("dmsetup", "dmsetup", "message", dm_dev, "0", "mark", label, (char *)NULL);
        _exit(127);
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0) {
        if (errno != EINTR) return -1;
    }
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
        fprintf(stderr, "crash-workload: dmsetup message %s 0 mark %s failed (status=%d)\n",
                dm_dev, label, st);
        return -1;
    }
    return 0;
}

struct ledger_state {
    uint64_t max_begin;
    uint64_t max_ack;
    uint64_t ack_count;
    uint64_t fail_count;
    uint8_t *state; /* per step 1..cap: 0=none, 1=BEGIN, 2=ACK, 3=FAIL */
    uint64_t cap;
};

static void ledger_ensure(struct ledger_state *ls, uint64_t step) {
    if (step < ls->cap) return;
    uint64_t ncap = ls->cap ? ls->cap : 1024;
    while (ncap <= step) ncap *= 2;
    uint8_t *p = realloc(ls->state, (size_t)ncap);
    if (!p) {
        perror("realloc ledger");
        exit(2);
    }
    memset(p + ls->cap, 0, (size_t)(ncap - ls->cap));
    ls->state = p;
    ls->cap = ncap;
}

static int ledger_load(const char *path, struct ledger_state *ls) {
    memset(ls, 0, sizeof(*ls));
    FILE *f = fopen(path, "r");
    if (!f) {
        if (errno == ENOENT) return 0;
        perror(path);
        return -1;
    }
    char buf[128];
    while (fgets(buf, sizeof(buf), f)) {
        char tag[16];
        uint64_t step = 0;
        if (sscanf(buf, "%15s %" PRIu64, tag, &step) != 2 || step == 0) continue;
        ledger_ensure(ls, step);
        if (strcmp(tag, "BEGIN") == 0) {
            if (ls->state[step] == 0) ls->state[step] = 1;
            if (step > ls->max_begin) ls->max_begin = step;
        } else if (strcmp(tag, "ACK") == 0) {
            ls->state[step] = 2;
            if (step > ls->max_ack) ls->max_ack = step;
            ls->ack_count++;
        } else if (strcmp(tag, "FAIL") == 0) {
            if (ls->state[step] != 2) ls->state[step] = 3;
            ls->fail_count++;
        }
    }
    fclose(f);
    return 0;
}

struct row_vec {
    int64_t *ts;
    int64_t *val;
    size_t n;
    size_t cap;
    bool type_err;
    bool null_err;
};

static void rv_free(struct row_vec *rv) {
    free(rv->ts);
    free(rv->val);
    memset(rv, 0, sizeof(*rv));
}

static int rv_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n) {
    struct row_vec *rv = (struct row_vec *)ctx;
    if (v->type != TSDB_INT64) {
        rv->type_err = true;
        return 1;
    }
    const int64_t *vals = (const int64_t *)v->values;
    if (rv->n + n > rv->cap) {
        size_t ncap = rv->cap ? rv->cap * 2 : 4096;
        while (ncap < rv->n + n) ncap *= 2;
        int64_t *nts = realloc(rv->ts, ncap * sizeof(*nts));
        int64_t *nval = realloc(rv->val, ncap * sizeof(*nval));
        if (!nts || !nval) {
            free(nts ? nts : rv->ts);
            free(nval ? nval : rv->val);
            rv->ts = NULL;
            rv->val = NULL;
            rv->n = 0;
            rv->cap = 0;
            return 1;
        }
        rv->ts = nts;
        rv->val = nval;
        rv->cap = ncap;
    }
    for (size_t i = 0; i < n; i++) {
        if (v->valid && !(v->valid[i >> 3] & (1u << (i & 7)))) {
            rv->null_err = true;
            return 1;
        }
        rv->ts[rv->n] = ts[i];
        rv->val[rv->n] = vals[i];
        rv->n++;
    }
    return 0;
}

static const int64_t *rv_find(const struct row_vec *rv, int64_t ts) {
    size_t lo = 0, hi = rv->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (rv->ts[mid] < ts) lo = mid + 1;
        else if (rv->ts[mid] > ts) hi = mid;
        else return &rv->val[mid];
    }
    return NULL;
}

static tsdbc *connect_nodes_retry(const char *nodes, int timeout_ms, int retry_budget_ms,
                                  int connect_wait_ms) {
    uint64_t deadline = now_ms() + (uint64_t)connect_wait_ms;
    tsdbc_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.connect_ms = 2000;
    while (!g_stop) {
        tsdbc *c = NULL;
        int rc = tsdbc_connect_nodes(nodes, &opts, &c);
        if (rc == TSDB_OK && c) {
            tsdbc_set_timeout(c, timeout_ms);
            tsdbc_set_retry(c, retry_budget_ms);
            return c;
        }
        if (now_ms() >= deadline) return NULL;
        usleep(100000);
    }
    return NULL;
}

struct series_ids {
    tsdb_sid wal[N_WAL_SERIES];
    tsdb_sid big;
    tsdb_sid mut;
};

static int ensure_series_net(tsdbc *c, const char *volume, struct series_ids *ids) {
    char name[64];
    const char *path = (volume && volume[0]) ? volume : NULL;
    for (int s = 0; s < N_WAL_SERIES; s++) {
        snprintf(name, sizeof(name), "crash.wal.%d", s);
        int rc = tsdbc_series_create(c, name, TSDB_INT64, path, &ids->wal[s]);
        if (rc != TSDB_OK) return rc;
    }
    int rc = tsdbc_series_create(c, "crash.big", TSDB_INT64, path, &ids->big);
    if (rc != TSDB_OK) return rc;
    rc = tsdbc_series_create(c, "crash.mut", TSDB_INT64, path, &ids->mut);
    if (rc != TSDB_OK) return rc;
    return TSDB_OK;
}

static int run_one_step(tsdbc *c, const struct series_ids *ids, uint64_t step, bool *any_applied) {
    *any_applied = false;
    int64_t wts[WAL_ROWS_STEP], wval[WAL_ROWS_STEP];
    tsdb_values v = { .type = TSDB_INT64, .values = wval, .valid = NULL };

    for (int s = 0; s < N_WAL_SERIES; s++) {
        for (int r = 0; r < WAL_ROWS_STEP; r++) {
            wts[r] = wal_ts(step, r);
            wval[r] = wal_val(step, s, r);
        }
        int rc = tsdbc_insert_series_values(c, ids->wal[s], wts, &v, WAL_ROWS_STEP);
        if (rc != TSDB_OK) return rc;
        *any_applied = true;
    }

    int64_t bts[BIG_ROWS_STEP], bval[BIG_ROWS_STEP];
    for (int r = 0; r < BIG_ROWS_STEP; r++) {
        bts[r] = big_ts(step, r);
        bval[r] = big_val(step, r);
    }
    tsdb_values bv = { .type = TSDB_INT64, .values = bval, .valid = NULL };
    int rc = tsdbc_insert_series_values(c, ids->big, bts, &bv, BIG_ROWS_STEP);
    if (rc != TSDB_OK) return rc;

    int64_t mts[MUT_ROWS_STEP], mval[MUT_ROWS_STEP];
    for (int r = 0; r < MUT_ROWS_STEP; r++) {
        mts[r] = mut_ts(step, r);
        mval[r] = mut_init_val(step, r);
    }
    tsdb_values mv = { .type = TSDB_INT64, .values = mval, .valid = NULL };
    rc = tsdbc_insert_series_values(c, ids->mut, mts, &mv, MUT_ROWS_STEP);
    if (rc != TSDB_OK) return rc;

    if (step >= 3 && (step % 3) == 0) {
        uint64_t target = step - 2;
        rc = tsdbc_delete_range(c, ids->mut, mut_ts(target, 0), mut_ts(target, MUT_ROWS_STEP));
        if (rc != TSDB_OK) return rc;
    }
    if (step >= 2 && (step % 2) == 0) {
        uint64_t target = step - 1;
        int64_t rts[MUT_REPL_ROWS], rval[MUT_REPL_ROWS];
        for (int r = 0; r < MUT_REPL_ROWS; r++) {
            rts[r] = mut_ts(target, r);
            rval[r] = mut_repl_val(step, r);
        }
        tsdb_values rv = { .type = TSDB_INT64, .values = rval, .valid = NULL };
        rc = tsdbc_replace_range(c, ids->mut, mut_ts(target, 0), mut_ts(target, MUT_REPL_ROWS),
                                 rts, &rv, MUT_REPL_ROWS);
        if (rc != TSDB_OK) return rc;
    }

    return TSDB_OK;
}

static int verify_series_data(const struct row_vec *wal_rv, const struct row_vec *big_rv,
                              const struct row_vec *mut_rv, const tsdb_latest_result *latest_res,
                              const struct ledger_state *ls, uint64_t req_max_step,
                              uint64_t inflight_bound) {
    int errors = 0;
    uint64_t max_check = (ls->max_begin > req_max_step) ? ls->max_begin : req_max_step;

    for (int s = 0; s < N_WAL_SERIES; s++) {
        if (wal_rv[s].type_err || wal_rv[s].null_err) {
            fprintf(stderr, "VERIFY FAIL: crash.wal.%d type/null corruption\n", s);
            return 1;
        }
        uint64_t expected_total = 0;
        for (uint64_t step = 1; step <= max_check; step++) {
            bool must_exist = (step <= req_max_step) &&
                              (step < ls->cap ? ls->state[step] == 2 : false);
            bool must_not_exist = (step < ls->cap && ls->state[step] == 3);
            int present = 0;
            for (int r = 0; r < WAL_ROWS_STEP; r++) {
                const int64_t *got = rv_find(&wal_rv[s], wal_ts(step, r));
                if (got) {
                    present++;
                    int64_t want = wal_val(step, s, r);
                    if (*got != want) {
                        fprintf(stderr,
                                "VERIFY FAIL: crash.wal.%d step=%" PRIu64 " row=%d value mismatch "
                                "got=0x%" PRIx64 " want=0x%" PRIx64 "\n",
                                s, step, r, (uint64_t)*got, (uint64_t)want);
                        errors++;
                        if (errors >= 16) return 1;
                    }
                }
            }
            if (must_exist && present != WAL_ROWS_STEP) {
                fprintf(stderr,
                        "VERIFY FAIL: LOST ACKNOWLEDGED DATA in crash.wal.%d step=%" PRIu64
                        " (present=%d/%d)\n",
                        s, step, present, WAL_ROWS_STEP);
                errors++;
                if (errors >= 16) return 1;
            }
            if (must_not_exist && present > 0) {
                fprintf(stderr,
                        "VERIFY FAIL: DEFINITELY FAILED WRITE APPEARED in crash.wal.%d step=%" PRIu64
                        " (present=%d)\n",
                        s, step, present);
                errors++;
                if (errors >= 16) return 1;
            }
            if (present != 0 && present != WAL_ROWS_STEP) {
                fprintf(stderr,
                        "VERIFY FAIL: TORN/NON-ATOMIC BATCH in crash.wal.%d step=%" PRIu64
                        " (present=%d/%d)\n",
                        s, step, present, WAL_ROWS_STEP);
                errors++;
                if (errors >= 16) return 1;
            }
            expected_total += (uint64_t)present;
        }
        if (wal_rv[s].n != expected_total) {
            fprintf(stderr, "VERIFY FAIL: crash.wal.%d unexpected extra rows got=%zu expected=%" PRIu64 "\n",
                    s, wal_rv[s].n, expected_total);
            errors++;
        }
    }

    /* Verify crash.big */
    if (big_rv->type_err || big_rv->null_err) {
        fprintf(stderr, "VERIFY FAIL: crash.big type/null corruption\n");
        return 1;
    }
    uint64_t big_expected = 0;
    for (uint64_t step = 1; step <= max_check; step++) {
        bool must_exist = (step <= req_max_step) &&
                          (step < ls->cap ? ls->state[step] == 2 : false);
        bool must_not_exist = (step < ls->cap && ls->state[step] == 3);
        int present = 0;
        for (int r = 0; r < BIG_ROWS_STEP; r++) {
            const int64_t *got = rv_find(big_rv, big_ts(step, r));
            if (got) {
                present++;
                int64_t want = big_val(step, r);
                if (*got != want) {
                    fprintf(stderr,
                            "VERIFY FAIL: crash.big step=%" PRIu64 " row=%d value mismatch "
                            "got=0x%" PRIx64 " want=0x%" PRIx64 "\n",
                            step, r, (uint64_t)*got, (uint64_t)want);
                    errors++;
                    if (errors >= 16) return 1;
                }
            }
        }
        if (must_exist && present != BIG_ROWS_STEP) {
            fprintf(stderr,
                    "VERIFY FAIL: LOST ACKNOWLEDGED LARGE WRITE in crash.big step=%" PRIu64
                    " (present=%d/%d)\n",
                    step, present, BIG_ROWS_STEP);
            errors++;
            if (errors >= 16) return 1;
        }
        if (must_not_exist && present > 0) {
            fprintf(stderr,
                    "VERIFY FAIL: DEFINITELY FAILED WRITE APPEARED in crash.big step=%" PRIu64
                    " (present=%d)\n",
                    step, present);
            errors++;
            if (errors >= 16) return 1;
        }
        if (present != 0 && present != BIG_ROWS_STEP) {
            fprintf(stderr,
                    "VERIFY FAIL: TORN/NON-ATOMIC LARGE BATCH in crash.big step=%" PRIu64
                    " (present=%d/%d)\n",
                    step, present, BIG_ROWS_STEP);
            errors++;
            if (errors >= 16) return 1;
        }
        big_expected += (uint64_t)present;
    }
    if (big_rv->n != big_expected) {
        fprintf(stderr, "VERIFY FAIL: crash.big unexpected extra rows got=%zu expected=%" PRIu64 "\n",
                big_rv->n, big_expected);
        errors++;
    }

    /* Verify crash.mut: check every step's final state considering acknowledged deletes & replaces */
    if (mut_rv->type_err || mut_rv->null_err) {
        fprintf(stderr, "VERIFY FAIL: crash.mut type/null corruption\n");
        return 1;
    }
    for (uint64_t step = 1; step <= req_max_step; step++) {
        if (step >= ls->cap || ls->state[step] != 2) continue;
        /* Was this step deleted by an acknowledged step (step + 2, when (step+2) % 3 == 0)? */
        uint64_t del_step = step + 2;
        bool del_acked = (del_step % 3 == 0) && del_step <= req_max_step &&
                         del_step < ls->cap && ls->state[del_step] == 2;
        bool del_inflight = (del_step % 3 == 0) && !del_acked &&
                            del_step <= inflight_bound &&
                            (del_step < ls->cap && ls->state[del_step] != 3);

        /* Was this step replaced by step + 1 (when (step+1) % 2 == 0)? */
        uint64_t repl_step = step + 1;
        bool repl_acked = (repl_step % 2 == 0) && repl_step <= req_max_step &&
                          repl_step < ls->cap && ls->state[repl_step] == 2;
        bool repl_abandoned = (repl_step % 2 == 0) &&
                              repl_step < ls->cap && ls->state[repl_step] == 1;
        bool repl_inflight = (repl_step % 2 == 0) && !repl_acked &&
                             repl_step <= inflight_bound &&
                             (repl_step < ls->cap && ls->state[repl_step] != 3);

        int present = 0;
        for (int r = 0; r < MUT_ROWS_STEP; r++) {
            const int64_t *got = rv_find(mut_rv, mut_ts(step, r));
            if (del_acked) {
                if (got) {
                    /*
                     * In continuous mode, a timed-out (BEGIN-only) replace from step+1 can
                     * legitimately finish on the server after step+2's delete was acked.
                     * Only accept that exact replace value on r < MUT_REPL_ROWS when
                     * step+1 was left indeterminate (state == 1).
                     */
                    if (repl_abandoned && r < MUT_REPL_ROWS && *got == mut_repl_val(repl_step, r)) {
                        continue;
                    }
                    fprintf(stderr,
                            "VERIFY FAIL: RESURRECTED DELETED ROW in crash.mut step=%" PRIu64
                            " row=%d (deleted at step %" PRIu64 ")\n",
                            step, r, del_step);
                    errors++;
                }
                continue;
            }
            if (got) {
                present++;
                int64_t init_v = mut_init_val(step, r);
                int64_t repl_v = mut_repl_val(repl_step, r);
                if (r < MUT_REPL_ROWS && repl_acked) {
                    if (*got != repl_v) {
                        fprintf(stderr,
                                "VERIFY FAIL: LOST REPLACE in crash.mut step=%" PRIu64
                                " row=%d got=0x%" PRIx64 " want=0x%" PRIx64 "\n",
                                step, r, (uint64_t)*got, (uint64_t)repl_v);
                        errors++;
                    }
                } else if (r < MUT_REPL_ROWS && repl_inflight) {
                    if (*got != init_v && *got != repl_v) {
                        fprintf(stderr,
                                "VERIFY FAIL: CORRUPT VALUE in crash.mut step=%" PRIu64
                                " row=%d got=0x%" PRIx64 "\n",
                                step, r, (uint64_t)*got);
                        errors++;
                    }
                } else {
                    if (*got != init_v) {
                        fprintf(stderr,
                                "VERIFY FAIL: CORRUPT VALUE in crash.mut step=%" PRIu64
                                " row=%d got=0x%" PRIx64 " want=0x%" PRIx64 "\n",
                                step, r, (uint64_t)*got, (uint64_t)init_v);
                        errors++;
                    }
                }
            }
        }
        if (!del_acked && !del_inflight && present != MUT_ROWS_STEP) {
            fprintf(stderr,
                    "VERIFY FAIL: LOST ACKNOWLEDGED MUT ROW in crash.mut step=%" PRIu64
                    " (present=%d/%d)\n",
                    step, present, MUT_ROWS_STEP);
            errors++;
        }
        if (del_inflight && present != 0 && present != MUT_ROWS_STEP) {
            fprintf(stderr,
                    "VERIFY FAIL: TORN DELETE in crash.mut step=%" PRIu64 " (present=%d/%d)\n",
                    step, present, MUT_ROWS_STEP);
            errors++;
        }
        if (errors >= 16) return 1;
    }

    /* Verify QUERY_LATEST matches the newest raw row on crash.wal.* and crash.big */
    for (int i = 0; i < N_WAL_SERIES + 1; i++) {
        const struct row_vec *rv = (i < N_WAL_SERIES) ? &wal_rv[i] : big_rv;
        const tsdb_latest_result *lr = &latest_res[i];
        if (rv->n == 0) {
            if (lr->kind != TSDB_LATEST_NONE) {
                fprintf(stderr, "VERIFY FAIL: latest[%d] expected NONE for empty series\n", i);
                errors++;
            }
        } else {
            int64_t want_ts = rv->ts[rv->n - 1];
            int64_t want_val = rv->val[rv->n - 1];
            if (lr->status != TSDB_OK || lr->kind != TSDB_LATEST_VALUE ||
                lr->ts != want_ts || lr->v.i64 != want_val) {
                fprintf(stderr,
                        "VERIFY FAIL: latest[%d] mismatch status=%d kind=%u ts=%" PRId64
                        " val=0x%" PRIx64 " (want ts=%" PRId64 " val=0x%" PRIx64 ")\n",
                        i, lr->status, lr->kind, lr->ts, (uint64_t)lr->v.i64,
                        want_ts, (uint64_t)want_val);
                errors++;
            }
        }
    }

    return errors ? 1 : 0;
}

static int do_verify_dir(const char *dir, const char *ledger_path, bool has_at_step,
                         uint64_t at_step) {
    struct ledger_state ls;
    if (ledger_load(ledger_path, &ls) < 0) return 1;
    uint64_t req_max = has_at_step ? at_step : ls.max_ack;

    tsdb_options opts;
    tsdb_options_init(&opts);
    opts.verify_checksums = 1;
    tsdb *db = NULL;
    int rc = tsdb_open(dir, &opts, &db);
    if (rc != TSDB_OK) {
        fprintf(stderr, "VERIFY FAIL: tsdb_open(%s) failed rc=%d\n", dir, rc);
        free(ls.state);
        return 1;
    }

    struct row_vec wal_rv[N_WAL_SERIES];
    memset(wal_rv, 0, sizeof(wal_rv));
    struct row_vec big_rv = {0}, mut_rv = {0};
    tsdb_sid check_ids[N_WAL_SERIES + 1];
    tsdb_latest_result latest_res[N_WAL_SERIES + 1];
    memset(latest_res, 0, sizeof(latest_res));
    bool found_all = true;

    for (int s = 0; s < N_WAL_SERIES; s++) {
        char name[64];
        snprintf(name, sizeof(name), "crash.wal.%d", s);
        rc = tsdb_series_lookup(db, name, &check_ids[s]);
        if (rc == TSDB_ERR_NOTFOUND) {
            if (req_max > 0) {
                fprintf(stderr, "VERIFY FAIL: series %s missing at step %" PRIu64 "\n", name, req_max);
                found_all = false;
            }
            check_ids[s] = TSDB_SID_NONE;
            latest_res[s].kind = TSDB_LATEST_NONE;
            continue;
        }
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: lookup %s rc=%d\n", name, rc);
            found_all = false;
            continue;
        }
        rc = tsdb_query_values(db, check_ids[s], 0, TSDB_TS_MAX, NULL, rv_cb, &wal_rv[s]);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query %s rc=%d\n", name, rc);
            found_all = false;
        }
    }

    rc = tsdb_series_lookup(db, "crash.big", &check_ids[N_WAL_SERIES]);
    if (rc == TSDB_ERR_NOTFOUND) {
        if (req_max > 0) {
            fprintf(stderr, "VERIFY FAIL: series crash.big missing at step %" PRIu64 "\n", req_max);
            found_all = false;
        }
        check_ids[N_WAL_SERIES] = TSDB_SID_NONE;
        latest_res[N_WAL_SERIES].kind = TSDB_LATEST_NONE;
    } else if (rc == TSDB_OK) {
        rc = tsdb_query_values(db, check_ids[N_WAL_SERIES], 0, TSDB_TS_MAX, NULL, rv_cb, &big_rv);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query crash.big rc=%d\n", rc);
            found_all = false;
        }
    } else {
        fprintf(stderr, "VERIFY FAIL: lookup crash.big rc=%d\n", rc);
        found_all = false;
    }

    tsdb_sid mut_id = TSDB_SID_NONE;
    rc = tsdb_series_lookup(db, "crash.mut", &mut_id);
    if (rc == TSDB_ERR_NOTFOUND) {
        if (req_max > 0) {
            fprintf(stderr, "VERIFY FAIL: series crash.mut missing at step %" PRIu64 "\n", req_max);
            found_all = false;
        }
    } else if (rc == TSDB_OK) {
        rc = tsdb_query_values(db, mut_id, 0, TSDB_TS_MAX, NULL, rv_cb, &mut_rv);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query crash.mut rc=%d\n", rc);
            found_all = false;
        }
    } else {
        fprintf(stderr, "VERIFY FAIL: lookup crash.mut rc=%d\n", rc);
        found_all = false;
    }

    if (found_all) {
        for (int i = 0; i < N_WAL_SERIES + 1; i++) {
            if (check_ids[i] != TSDB_SID_NONE) {
                rc = tsdb_latest(db, &check_ids[i], 1, NULL, &latest_res[i]);
                if (rc != TSDB_OK) {
                    fprintf(stderr, "VERIFY FAIL: tsdb_latest[%d] rc=%d\n", i, rc);
                    found_all = false;
                }
            }
        }
    }

    uint64_t inflight_bound = has_at_step ? (req_max + 1) : ls.max_begin;
    int vrc = found_all ? verify_series_data(wal_rv, &big_rv, &mut_rv, latest_res, &ls, req_max,
                                             inflight_bound)
                        : 1;

    if (vrc == 0) {
        printf("VERIFY OK (dir=%s): required_step=%" PRIu64 " wal0_rows=%zu big_rows=%zu mut_rows=%zu\n",
               dir, req_max, wal_rv[0].n, big_rv.n, mut_rv.n);
    }

    for (int s = 0; s < N_WAL_SERIES; s++) rv_free(&wal_rv[s]);
    rv_free(&big_rv);
    rv_free(&mut_rv);
    tsdb_close(db);
    free(ls.state);
    return vrc;
}

static int lookup_series_net(tsdbc *c, const char *name, const char *volume, tsdb_sid *out) {
    if (volume && volume[0]) {
        /*
         * In cluster mode, naming the volume allows a non-leader entry node to forward or
         * answer MOVED to the volume's current leader (plain create=0 lookup has no volume
         * name). If the series had been lost, the subsequent row checks still fail immediately
         * with LOST ACKNOWLEDGED DATA.
         */
        return tsdbc_series_create(c, name, TSDB_INT64, volume, out);
    }
    return tsdbc_series(c, name, 0, out);
}

static int init_server_token(const char *nodes, const char *volume, const char *token, int wait_ms) {
    uint64_t deadline = now_ms() + (uint64_t)wait_ms;
    char name[128];
    snprintf(name, sizeof(name), "crash.token.%s", token);
    const char *path = (volume && volume[0]) ? volume : NULL;
    int last_rc = TSDB_ERR_IO;

    while (!g_stop) {
        tsdbc *c = connect_nodes_retry(nodes, 10000, 15000, 3000);
        if (c) {
            tsdb_sid sid = TSDB_SID_NONE;
            int rc = tsdbc_series_create(c, name, TSDB_INT64, path, &sid);
            if (rc == TSDB_OK) {
                int64_t ts = 1, val = TOKEN_MAGIC_VAL;
                tsdb_values v = { .type = TSDB_INT64, .values = &val, .valid = NULL };
                rc = tsdbc_insert_series_values(c, sid, &ts, &v, 1);
            }
            tsdbc_close(c);
            if (rc == TSDB_OK) return 0;
            last_rc = rc;
        }
        if (now_ms() >= deadline) break;
        usleep(200000);
    }
    fprintf(stderr, "crash-workload: init-token failed rc=%d\n", last_rc);
    return 1;
}

static int verify_server_token(tsdbc *c, const char *volume, const char *token) {
    if (!token || !token[0]) return TSDB_OK;
    char name[128];
    snprintf(name, sizeof(name), "crash.token.%s", token);
    tsdb_sid sid = TSDB_SID_NONE;
    int rc = lookup_series_net(c, name, volume, &sid);
    if (rc != TSDB_OK) return rc;
    struct row_vec rv = {0};
    rc = tsdbc_query_values(c, sid, 1, 2, NULL, rv_cb, &rv);
    bool ok = (rc == TSDB_OK && !rv.type_err && !rv.null_err && rv.n == 1 &&
               rv.ts[0] == 1 && rv.val[0] == TOKEN_MAGIC_VAL);
    rv_free(&rv);
    if (!ok) {
        fprintf(stderr, "crash-workload: server identity token '%s' mismatch/missing (refusing alien server)\n",
                token);
        return TSDB_ERR_NOTFOUND;
    }
    return TSDB_OK;
}

static int do_verify_net(const char *nodes, const char *volume, const char *run_token,
                         const char *ledger_path, bool has_at_step, uint64_t at_step, int wait_ms) {
    struct ledger_state ls;
    if (ledger_load(ledger_path, &ls) < 0) return 1;
    uint64_t req_max = has_at_step ? at_step : ls.max_ack;

    tsdbc *c = connect_nodes_retry(nodes, 10000, 15000, wait_ms);
    if (!c) {
        fprintf(stderr, "VERIFY FAIL: could not connect to %s within %d ms\n", nodes, wait_ms);
        free(ls.state);
        return 1;
    }
    if (run_token && run_token[0]) {
        int trc = verify_server_token(c, volume, run_token);
        if (trc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: server token '%s' check failed (rc=%d)\n", run_token, trc);
            tsdbc_close(c);
            free(ls.state);
            return 1;
        }
    }

    struct row_vec wal_rv[N_WAL_SERIES];
    memset(wal_rv, 0, sizeof(wal_rv));
    struct row_vec big_rv = {0}, mut_rv = {0};
    tsdb_sid check_ids[N_WAL_SERIES + 1];
    tsdb_latest_result latest_res[N_WAL_SERIES + 1];
    memset(latest_res, 0, sizeof(latest_res));
    bool found_all = true;

    for (int s = 0; s < N_WAL_SERIES; s++) {
        char name[64];
        snprintf(name, sizeof(name), "crash.wal.%d", s);
        int rc = lookup_series_net(c, name, volume, &check_ids[s]);
        if (rc == TSDB_ERR_NOTFOUND) {
            if (req_max > 0) {
                fprintf(stderr, "VERIFY FAIL: series %s missing (req_max=%" PRIu64 ")\n", name, req_max);
                found_all = false;
            }
            check_ids[s] = TSDB_SID_NONE;
            latest_res[s].kind = TSDB_LATEST_NONE;
            continue;
        }
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: lookup %s rc=%d\n", name, rc);
            found_all = false;
            continue;
        }
        rc = tsdbc_query_values(c, check_ids[s], 0, TSDB_TS_MAX, NULL, rv_cb, &wal_rv[s]);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query %s rc=%d\n", name, rc);
            found_all = false;
        }
    }

    int rc = lookup_series_net(c, "crash.big", volume, &check_ids[N_WAL_SERIES]);
    if (rc == TSDB_ERR_NOTFOUND) {
        if (req_max > 0) {
            fprintf(stderr, "VERIFY FAIL: series crash.big missing (req_max=%" PRIu64 ")\n", req_max);
            found_all = false;
        }
        check_ids[N_WAL_SERIES] = TSDB_SID_NONE;
        latest_res[N_WAL_SERIES].kind = TSDB_LATEST_NONE;
    } else if (rc == TSDB_OK) {
        rc = tsdbc_query_values(c, check_ids[N_WAL_SERIES], 0, TSDB_TS_MAX, NULL, rv_cb, &big_rv);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query crash.big rc=%d\n", rc);
            found_all = false;
        }
    } else {
        fprintf(stderr, "VERIFY FAIL: lookup crash.big rc=%d\n", rc);
        found_all = false;
    }

    tsdb_sid mut_id = TSDB_SID_NONE;
    rc = lookup_series_net(c, "crash.mut", volume, &mut_id);
    if (rc == TSDB_ERR_NOTFOUND) {
        if (req_max > 0) {
            fprintf(stderr, "VERIFY FAIL: series crash.mut missing (req_max=%" PRIu64 ")\n", req_max);
            found_all = false;
        }
    } else if (rc == TSDB_OK) {
        rc = tsdbc_query_values(c, mut_id, 0, TSDB_TS_MAX, NULL, rv_cb, &mut_rv);
        if (rc != TSDB_OK) {
            fprintf(stderr, "VERIFY FAIL: query crash.mut rc=%d\n", rc);
            found_all = false;
        }
    } else {
        fprintf(stderr, "VERIFY FAIL: lookup crash.mut rc=%d\n", rc);
        found_all = false;
    }

    if (found_all) {
        for (int i = 0; i < N_WAL_SERIES + 1; i++) {
            if (check_ids[i] != TSDB_SID_NONE) {
                rc = tsdbc_latest(c, &check_ids[i], 1, NULL, &latest_res[i]);
                if (rc != TSDB_OK) {
                    fprintf(stderr, "VERIFY FAIL: tsdbc_latest[%d] rc=%d\n", i, rc);
                    found_all = false;
                }
            }
        }
    }

    uint64_t inflight_bound = has_at_step ? (req_max + 1) : ls.max_begin;
    int vrc = found_all ? verify_series_data(wal_rv, &big_rv, &mut_rv, latest_res, &ls, req_max,
                                             inflight_bound)
                        : 1;

    if (vrc == 0) {
        printf("VERIFY OK (nodes=%s): acked=%" PRIu64 " max_ack=%" PRIu64 " max_begin=%" PRIu64
               " wal0_rows=%zu big_rows=%zu mut_rows=%zu\n",
               nodes, ls.ack_count, req_max, ls.max_begin, wal_rv[0].n, big_rv.n, mut_rv.n);
    }

    for (int s = 0; s < N_WAL_SERIES; s++) rv_free(&wal_rv[s]);
    rv_free(&big_rv);
    rv_free(&mut_rv);
    tsdbc_close(c);
    free(ls.state);
    return vrc;
}

static void usage(void) {
    fprintf(stderr,
            "Usage: crash-workload --mode init-token|step|continuous|verify-dir|verify-net [--ledger FILE]\n"
            "         [--nodes H:P[,H2:P2,...]] [--dir PATH] [--volume NAME] [--run-token TOKEN]\n"
            "         [--steps N] [--seconds S] [--at-step K] [--dm-mark DEV]\n"
            "         [--wait-ms MS] [--timeout-ms MS]\n");
}

int main(int argc, char **argv) {
    const char *mode = NULL;
    const char *ledger_path = NULL;
    const char *nodes = "127.0.0.1:4222";
    const char *dir = NULL;
    const char *volume = NULL;
    const char *run_token = NULL;
    const char *dm_mark = NULL;
    uint64_t steps = 20;
    uint64_t seconds = 0;
    bool has_at_step = false;
    uint64_t at_step = 0;
    int wait_ms = 30000;
    int timeout_ms = 4000;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc) mode = argv[++i];
        else if (strcmp(argv[i], "--ledger") == 0 && i + 1 < argc) ledger_path = argv[++i];
        else if (strcmp(argv[i], "--nodes") == 0 && i + 1 < argc) nodes = argv[++i];
        else if (strcmp(argv[i], "--dir") == 0 && i + 1 < argc) dir = argv[++i];
        else if (strcmp(argv[i], "--volume") == 0 && i + 1 < argc) volume = argv[++i];
        else if (strcmp(argv[i], "--run-token") == 0 && i + 1 < argc) run_token = argv[++i];
        else if (strcmp(argv[i], "--dm-mark") == 0 && i + 1 < argc) dm_mark = argv[++i];
        else if (strcmp(argv[i], "--steps") == 0 && i + 1 < argc) {
            if (parse_u64_opt("--steps", argv[++i], &steps) < 0) return 2;
        } else if (strcmp(argv[i], "--seconds") == 0 && i + 1 < argc) {
            if (parse_u64_opt("--seconds", argv[++i], &seconds) < 0) return 2;
        } else if (strcmp(argv[i], "--at-step") == 0 && i + 1 < argc) {
            has_at_step = true;
            if (parse_u64_opt("--at-step", argv[++i], &at_step) < 0) return 2;
        } else if (strcmp(argv[i], "--wait-ms") == 0 && i + 1 < argc) {
            if (parse_int_opt("--wait-ms", argv[++i], &wait_ms) < 0) return 2;
        } else if (strcmp(argv[i], "--timeout-ms") == 0 && i + 1 < argc) {
            if (parse_int_opt("--timeout-ms", argv[++i], &timeout_ms) < 0) return 2;
        } else {
            fprintf(stderr, "crash-workload: unknown arg: %s\n", argv[i]);
            usage();
            return 2;
        }
    }

    if (!mode) {
        usage();
        return 2;
    }

    signal(SIGINT, on_sig);
    signal(SIGTERM, on_sig);
    signal(SIGPIPE, SIG_IGN);

    if (strcmp(mode, "init-token") == 0) {
        if (!run_token || !run_token[0]) {
            fprintf(stderr, "crash-workload: --run-token required for init-token\n");
            return 2;
        }
        return init_server_token(nodes, volume, run_token, wait_ms);
    }

    if (!ledger_path) {
        usage();
        return 2;
    }

    if (strcmp(mode, "verify-dir") == 0) {
        if (!dir) {
            fprintf(stderr, "crash-workload: --dir required for verify-dir\n");
            return 2;
        }
        return do_verify_dir(dir, ledger_path, has_at_step, at_step);
    }

    if (strcmp(mode, "verify-net") == 0) {
        return do_verify_net(nodes, volume, run_token, ledger_path, has_at_step, at_step, wait_ms);
    }

    bool is_step = (strcmp(mode, "step") == 0);
    bool is_cont = (strcmp(mode, "continuous") == 0);
    if (!is_step && !is_cont) {
        fprintf(stderr, "crash-workload: invalid mode %s\n", mode);
        return 2;
    }

    struct ledger_state prev;
    if (ledger_load(ledger_path, &prev) < 0) return 1;
    uint64_t next_step = prev.max_begin + 1;
    free(prev.state);

    int lfd = open(ledger_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (lfd < 0) {
        perror(ledger_path);
        return 1;
    }

    tsdbc *c = NULL;
    struct series_ids ids;
    bool have_ids = false;
    uint64_t start_ms = now_ms();
    uint64_t acked_this_run = 0;
    uint64_t errs_this_run = 0;

    while (!g_stop) {
        if (is_step && acked_this_run >= steps) break;
        if (seconds > 0 && now_ms() - start_ms >= seconds * 1000ULL) break;

        if (!c) {
            c = connect_nodes_retry(nodes, timeout_ms, is_step ? 10000 : 1500,
                                    is_step ? wait_ms : 2000);
            if (!c) {
                if (is_step) {
                    fprintf(stderr, "crash-workload: failed to connect to %s\n", nodes);
                    close(lfd);
                    return 1;
                }
                continue;
            }
            have_ids = false;
        }
        if (!have_ids) {
            if (run_token && run_token[0]) {
                int trc = verify_server_token(c, volume, run_token);
                if (trc != TSDB_OK) {
                    tsdbc_close(c);
                    c = NULL;
                    if (is_step) {
                        fprintf(stderr, "crash-workload: server identity token check failed rc=%d\n", trc);
                        close(lfd);
                        return 1;
                    }
                    usleep(100000);
                    continue;
                }
            }
            int rc = ensure_series_net(c, volume, &ids);
            if (rc != TSDB_OK) {
                tsdbc_close(c);
                c = NULL;
                if (is_step) {
                    fprintf(stderr, "crash-workload: ensure_series_net failed rc=%d\n", rc);
                    close(lfd);
                    return 1;
                }
                usleep(100000);
                continue;
            }
            have_ids = true;
        }

        uint64_t step = next_step++;
        char line[64];
        snprintf(line, sizeof(line), "BEGIN %" PRIu64 "\n", step);
        if (ledger_append(lfd, line) < 0) {
            perror("ledger write BEGIN");
            tsdbc_close(c);
            close(lfd);
            return 1;
        }

        bool any_applied = false;
        int rc = run_one_step(c, &ids, step, &any_applied);
        if (rc == TSDB_OK) {
            snprintf(line, sizeof(line), "ACK %" PRIu64 "\n", step);
            if (ledger_append(lfd, line) < 0) {
                perror("ledger write ACK");
                tsdbc_close(c);
                close(lfd);
                return 1;
            }
            if (dm_mark && emit_dm_mark(dm_mark, step) < 0) {
                tsdbc_close(c);
                close(lfd);
                return 1;
            }
            acked_this_run++;
        } else {
            errs_this_run++;
            if (!any_applied && (rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED)) {
                snprintf(line, sizeof(line), "FAIL %" PRIu64 "\n", step);
                if (ledger_append(lfd, line) < 0) {
                    perror("ledger write FAIL");
                    tsdbc_close(c);
                    close(lfd);
                    return 1;
                }
            }
            /* Reconnect on error so broken sockets are discarded cleanly */
            tsdbc_close(c);
            c = NULL;
            have_ids = false;
            if (is_step) {
                fprintf(stderr, "crash-workload: step %" PRIu64 " failed rc=%d\n", step, rc);
                close(lfd);
                return 1;
            }
            usleep(50000);
        }
    }

    if (c) tsdbc_close(c);
    close(lfd);
    printf("WORKLOAD DONE: mode=%s acked=%" PRIu64 " errors=%" PRIu64 " last_step=%" PRIu64 "\n",
           mode, acked_this_run, errs_this_run, next_step - 1);
    return 0;
}
