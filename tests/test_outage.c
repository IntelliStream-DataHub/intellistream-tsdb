/* SPDX-License-Identifier: AGPL-3.0-only */
/* tsdbd with two volumes on two storage domains under the outagefs shim (ha.md 15.3 and 15.5, N1).
 *
 * The root is local; volume A and volume B each are a domain (--health-domain), and C is a domain with no volume. One writer thread per volume inserts
 * rows (ts = counter) and records what the server said: acknowledged, refused with TSDB_ERR_UNAVAILABLE ("definitely
 * not applied"), or anything else (indeterminate). The faults come from the shim's control socket. After each one
 * the rows are read back and checked: every acknowledged row is there, no refused row is, and the server is still the
 * process this test started.
 *
 *   hang   A hangs for a few seconds longer than the DOWN threshold, then heals: B's writes keep their latency, A's
 *          answer UNAVAILABLE quickly once it is DOWN, the call that hung finishes, A recovers by itself.
 *   busy   (no fault) 16 connections read one volume: a busy volume is not an unavailable one, nothing is refused.
 *   packed (during the hang) 16 connections send packed multi-series inserts to A: B keeps its pace anyway.
 *   diverged  a part of A is removed while A is down: A comes back DIVERGED (refused, the server stays), and a second
 *          outage of its domain does not recover it again.
 *   (the domain of A: after the second outage it is UP again, though its volume stays DIVERGED; C, with no volume,
 *          comes back UP after its outage.)
 *   eiodrop  writes on A are dropped and the first fsync of each descriptor fails (fsyncgate), then the server is
 *          killed and restarted: everything acknowledged is still there (an engine that retried its fsync fails this).
 *   eio    every call on A fails: the engine fails stop, the server does not exit (the volume is in a domain), A
 *          recovers after the heal by a reopen, and what was acknowledged before is there.
 *
 * Usage: test_outage [scratch directory]  (re-executes itself under build/liboutagefs.so; TSDBD, TSDBD_IO as in
 * test_server) */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_client.h"
#include <limits.h>
#include "watchdog.h"
#include "harness.h"
#include "outagefs_ctl.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <sys/wait.h>
#include <time.h>

/* Every check is a verdict: nothing is run again and no failure is excused by a busy machine. A bound on a time is
 * what tsdb promises (a refusal instead of a wait, another volume going on), at the width of the outage here (6 s), not
 * what one machine happened to take. */
static int failures;
#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #cond);                                        \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static char ctl[256], root[512];
static int port;
static pid_t server;

/* The server runs with login on (users made with the CLI before it starts): "root" for the test's own clients, and
 * "weak", who may read pump.b and nothing else (the admission-before-rights check). */
#define ROOT_PW "outage-root-pw"
#define WEAK_PW "outage-weak-pw"
static int oconnect_as(const char *user, const char *pw, int ms, tsdbc **c)
{
    tsdbc_options o = {0};
    o.user = user;
    o.password = pw;
    o.connect_ms = ms;
    o.require_auth = 1;
    return tsdbc_connect_opts("127.0.0.1", port, &o, c);
}
#define tsdbc_connect_timeout(host, port_, ms, c) oconnect_as("root", ROOT_PW, ms, c)

/* This test is about what the server answers: the client's own retry of UNAVAILABLE (protocol 13) is off here
 * (tests/test_unavailable.c has it on). */
static int connect_noretry(const char *host, int port, int ms, tsdbc **out)
{
    int rc = tsdbc_connect_timeout(host, port, ms, out);
    if (rc == 0)
        tsdbc_set_retry(*out, 0);
    return rc;
}

static double now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1e3 + t.tv_nsec / 1e6;
}
static void msleep(int ms)
{
    struct timespec d = {ms / 1000, (long)(ms % 1000) * 1000000L};
    nanosleep(&d, NULL);
}

static int fault(const char *cmd, const char *dir, const char *arg)
{
    char line[600], out[256];
    snprintf(line, sizeof line, "%s %s%s%s", cmd, dir, arg ? " " : "", arg ? arg : "");
    int rc = outagefs_cmd(ctl, line, out, sizeof out);
    if (rc)
        fprintf(stderr, "ctl '%s': %s\n", line, out);
    return rc;
}

static pid_t start_server(const char *dir_a, const char *dir_b, const char *dir_c)
{
    char pf[PATH_MAX + 64], follow[64], da[PATH_MAX + 32], db_[PATH_MAX + 32], dc[PATH_MAX + 32];
    th_portfile(pf, sizeof pf, root);
    th_follow_me(follow, sizeof follow);
    snprintf(da, sizeof da, "%s", dir_a);
    snprintf(db_, sizeof db_, "%s", dir_b);
    snprintf(dc, sizeof dc, "%s", dir_c);
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    setenv("TSDBD_TEST_HEALTH", "down=2500,read=200,write=500,recover=1500,flap=3000,fast=400,spawn=60000", 1);
    pid_t pid = fork();
    if (pid == 0) {
        const char *argv[32] = {"tsdbd", "--dir", root, "--port", "0", "--port-file", pf, "--workers", "8",
                                follow, "--send-timeout", "3", "--health-domain", da, "--health-domain", db_,
                                "--health-domain", dc}; /* C: a domain with no volume */
        int n = 18;
        if (getenv("TSDBD_IO")) {
            argv[n++] = "--io";
            argv[n++] = getenv("TSDBD_IO");
        }
        argv[n] = NULL;
        execv(bin, (char *const *)argv);
        _exit(127);
    }
    int p = th_await(pf, pid, 30000);
    unlink(pf);
    if (p <= 0) {
        fputs(th_why, stderr);
        exit(1);
    }
    port = p;
    return pid;
}

#ifdef TSDB_EC
static void count_ec(void *ctx, const tsdb_part_info *info)
{
    size_t n = strlen(info->name);
    if (n > 3 && strcmp(info->name + n - 3, ".ec") == 0)
        ++*(int *)ctx;
}

/* the settled parts listed in db (-1: the listing failed) */
static int listed_ec(tsdb *db)
{
    int n = 0;
    return tsdb_foreach_part(db, count_ec, &n) == 0 ? n : -1;
}
#endif

/* The CLI beside tsdbd makes the users: root (superuser) and weak (read on pump.b only). */
static void make_users(const char *dir)
{
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    const char *slash = strrchr(bin, '/');
    char pwf[PATH_MAX + 16], cmd[4 * PATH_MAX];
    for (int k = 0; k < 2; k++) {
        snprintf(pwf, sizeof pwf, "%s.pw%d", dir, k);
        FILE *f = fopen(pwf, "w");
        if (!f || fprintf(f, "%s\n", k ? WEAK_PW : ROOT_PW) < 0 || fclose(f)) {
            fprintf(stderr, "cannot write %s\n", pwf);
            exit(1);
        }
    }
    for (int k = 0; k < 3; k++) {
        int n = snprintf(cmd, sizeof cmd, "%.*stsdb '%s' user ", slash ? (int)(slash - bin + 1) : 0, bin, dir);
        if (k == 0)
            snprintf(cmd + n, sizeof cmd - (size_t)n, "add root --superuser --password-file '%s.pw0'", dir);
        else if (k == 1)
            snprintf(cmd + n, sizeof cmd - (size_t)n, "add weak --password-file '%s.pw1'", dir);
        else
            snprintf(cmd + n, sizeof cmd - (size_t)n, "grant weak read name:pump.b");
        strcat(cmd, " </dev/null >/dev/null 2>&1");
        int st = system(cmd);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
            fprintf(stderr, "make_users: '%s' failed\n", cmd);
            exit(1);
        }
    }
    for (int k = 0; k < 2; k++) {
        snprintf(pwf, sizeof pwf, "%s.pw%d", dir, k);
        unlink(pwf);
    }
}

/* Step 4's reader: a client that reads a long reply steadily but slowly (some hundred KB/s, so --send-timeout never cuts
 * it) and keeps the volume's engine referenced for as long as the server lets it. */
static tsdb_sid big_id;
static atomic_bool slow_stop;
static atomic_int slow_calls;
static int slow_cb(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ctx, (void)ts, (void)v, (void)n;
    atomic_fetch_add(&slow_calls, 1);
    if (atomic_load(&slow_stop))
        return -1;
    msleep(300);
    return 0;
}
static void *slow_main(void *arg)
{
    (void)arg;
    tsdbc *c;
    if (tsdbc_connect_timeout("127.0.0.1", port, 3000, &c))
        return NULL;
    tsdbc_query_raw(c, big_id, 0, INT64_MAX / 2, slow_cb, NULL);
    tsdbc_close(c);
    return NULL;
}

/* what the writers saw of one series */
typedef struct side {
    tsdb_sid id;
    const char *name;
    int64_t next;                   /* the next ts to write */
    /* the counts are read by the main thread while the writer runs: an entry is stored before its count grows */
    int64_t acked[20000];
    _Atomic int64_t nacked;         /* the server said ok */
    int64_t refused[20000];
    _Atomic int64_t nrefused;       /* UNAVAILABLE: not applied */
    _Atomic int64_t maybe, worst_ok_ms; /* indeterminate answers; the slowest acknowledged call */
    int refused_fast;               /* UNAVAILABLE answers that came in under 2 s */
} side;

static side sa, sb;
static atomic_bool stop_writers, stop_extra;
static _Atomic int64_t extra_ok, extra_unavail, extra_other;

typedef struct seen {
    int64_t *ts;
    size_t n, cap;
} seen;
static int collect_extra(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ctx, (void)ts, (void)v, (void)n;
    return 0;
}

/* 16 of these read A (busy) or send packed multi-series inserts to A (packed) */
static void *extra_main(void *arg)
{
    intptr_t k = (intptr_t)arg, packed = k >= 1000;
    tsdbc *c;
    if (connect_noretry("127.0.0.1", port, 3000, &c))
        return NULL;
    int64_t base = 3000000000LL + k * 1000000LL;
    while (!atomic_load(&stop_extra)) {
        int rc;
        if (packed) {
            tsdb_sid ids[2] = {sa.id, sa.id};
            int64_t ts[2] = {base, base + 1};
            float v[2] = {1, 2};
            base += 2;
            rc = tsdbc_insert(c, ids, ts, v, 2);
        } else {
            seen got = {0};
            rc = tsdbc_query_raw(c, sa.id, 0, 100, collect_extra, &got);
            free(got.ts);
        }
        if (rc == 0)
            atomic_fetch_add(&extra_ok, 1);
        else if (rc == TSDB_ERR_UNAVAILABLE) {
            atomic_fetch_add(&extra_unavail, 1);
            msleep(20);
        } else {
            atomic_fetch_add(&extra_other, 1);
            msleep(20);
        }
    }
    tsdbc_close(c);
    return NULL;
}

static void *writer(void *arg)
{
    side *s = arg;
    tsdbc *c;
    if (connect_noretry("127.0.0.1", port, 3000, &c))
        return NULL;
    while (!atomic_load(&stop_writers)) {
        int64_t ts = s->next++;
        float v = (float)ts;
        double t0 = now_ms();
        int rc = tsdbc_insert_series(c, s->id, &ts, &v, 1);
        double dt = now_ms() - t0;
        if (rc == 0) {
            int64_t n = atomic_load(&s->nacked);
            if (n < 20000) {
                s->acked[n] = ts;
                atomic_store(&s->nacked, n + 1);
            }
            if (dt > atomic_load(&s->worst_ok_ms))
                atomic_store(&s->worst_ok_ms, (int64_t)dt);
        } else if (rc == TSDB_ERR_UNAVAILABLE) {
            int64_t n = atomic_load(&s->nrefused);
            if (n < 20000) {
                s->refused[n] = ts;
                atomic_store(&s->nrefused, n + 1);
            }
            if (dt < 2000)
                s->refused_fast++;
            msleep(20);
        } else {
            atomic_fetch_add(&s->maybe, 1);
            msleep(20);
            if (rc == TSDB_ERR_IO) { /* the connection may be gone */
                tsdbc_close(c);
                c = NULL;
                for (int i = 0; i < 50 && !c; i++)
                    if (connect_noretry("127.0.0.1", port, 1000, &c))
                        c = NULL, msleep(100);
                if (!c)
                    return NULL;
            }
        }
        msleep(5);
    }
    tsdbc_close(c);
    return NULL;
}

static int collect(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    seen *s = ctx;
    (void)v;
    for (size_t i = 0; i < n; i++) {
        if (s->n == s->cap) {
            s->cap = s->cap ? s->cap * 2 : 1024;
            s->ts = realloc(s->ts, s->cap * sizeof *s->ts);
        }
        s->ts[s->n++] = ts[i];
    }
    return 0;
}

static int has(const seen *s, int64_t ts)
{
    size_t lo = 0, hi = s->n;
    while (lo < hi) {
        size_t m = (lo + hi) / 2;
        if (s->ts[m] < ts)
            lo = m + 1;
        else
            hi = m;
    }
    return lo < s->n && s->ts[lo] == ts;
}

/* Reads the series back (retrying while the volume is unavailable) and checks the history. */
static void verify(const char *what, side *s)
{
    tsdbc *c;
    CHECK(connect_noretry("127.0.0.1", port, 3000, &c) == 0);
    if (!c)
        return;
    /* The writers go on while this runs: judge only what was acknowledged or refused before the read began (a row
     * acknowledged after the query started is not expected in its answer). */
    int64_t nacked = s->nacked, nrefused = s->nrefused;
    atomic_thread_fence(memory_order_seq_cst);
    seen got = {0};
    int rc = -1;
    for (int i = 0; i < 300 && rc != 0; i++) {
        got.n = 0;
        rc = tsdbc_query_raw(c, s->id, 0, INT64_MAX / 2, collect, &got);
        if (rc)
            msleep(100);
    }
    if (rc) {
        fprintf(stderr, "%s: %s: read back failed: %d\n", what, s->name, rc);
        CHECK(!"the read back of the history");
    }
    int64_t lost = 0, ghost = 0;
    for (int64_t i = 0; i < nacked; i++)
        if (!has(&got, s->acked[i]))
            lost++;
    for (int64_t i = 0; i < nrefused; i++)
        if (has(&got, s->refused[i]))
            ghost++;
    fprintf(stderr, "%s: %s: %lld acknowledged, %lld refused, %lld indeterminate, %zu rows; lost %lld, refused but visible %lld\n",
            what, s->name, (long long)nacked, (long long)nrefused, (long long)s->maybe, got.n, (long long)lost,
            (long long)ghost);
    CHECK(nacked < 20000 && nrefused < 20000); /* the history is whole: recording stopped at no cap */
    CHECK(lost == 0);
    CHECK(ghost == 0);
    free(got.ts);
    tsdbc_close(c);
}

static int alive(void) { return waitpid(server, NULL, WNOHANG) == 0; }

/* STATUS (a superuser's) says what the server thinks: "vol.N.reason=nfs_down", "domain.D.state=down". A test that has
 * made a fault waits for that state to show, instead of for a time it hopes is long enough, and sees why a request is
 * refused rather than only that it is. */
static char *status_line(tsdbc *c, const char *key, char *val, size_t cap)
{
    char *text = NULL;
    val[0] = 0;
    if (tsdbc_status(c, &text) != 0 || !text)
        return NULL;
    size_t kl = strlen(key);
    for (char *l = text; l && *l;) {
        char *nl = strchr(l, '\n');
        if (strncmp(l, key, kl) == 0 && l[kl] == '=') {
            size_t n = nl ? (size_t)(nl - l) - kl - 1 : strlen(l + kl + 1);
            snprintf(val, cap, "%.*s", (int)(n < cap - 1 ? n : cap - 1), l + kl + 1);
            break;
        }
        l = nl ? nl + 1 : NULL;
    }
    free(text);
    return val;
}

/* Waits (timeout_ms) until STATUS says key=want (want "!x": any value but x). Returns the ms it took, -1 on timeout
 * (the last value seen goes to stderr). */
static double await_status(const char *key, const char *want, int timeout_ms)
{
    tsdbc *c;
    if (connect_noretry("127.0.0.1", port, 3000, &c))
        return -1;
    double t0 = now_ms();
    char val[64] = "";
    bool neg = want[0] == '!';
    while (now_ms() - t0 < timeout_ms) {
        status_line(c, key, val, sizeof val);
        if (neg ? strcmp(val, want + 1) != 0 && val[0] : strcmp(val, want) == 0) {
            tsdbc_close(c);
            return now_ms() - t0;
        }
        msleep(50);
    }
    fprintf(stderr, "await_status: %s did not become %s in %d ms (last: '%s')\n", key, want, timeout_ms, val);
    tsdbc_close(c);
    return -1;
}

static char key_vol_reason[32], key_vol_health[32], key_dom_state[32];

/* Waits until a write on s is acknowledged (the volume recovered). */
static int await_writes(side *s, int timeout_ms)
{
    tsdbc *c;
    if (connect_noretry("127.0.0.1", port, 3000, &c))
        return -1;
    double t0 = now_ms();
    int rc = -1;
    while (now_ms() - t0 < timeout_ms) {
        int64_t ts = 1000000000 + (int64_t)(now_ms());
        float v = 0;
        rc = tsdbc_insert_series(c, s->id, &ts, &v, 1);
        if (rc == 0)
            break;
        msleep(100);
    }
    tsdbc_close(c);
    return rc;
}

int main(int argc, char **argv)
{
    const char *base = argc > 1 ? argv[1] : "/tmp";
    const char *names[] = {"a", "b", "c", "t1"};
    if (outagefs_reexec(argv, base, names, 4) != 0)
        return 1;
    th_watchdog("test_outage", 900);
    const char *dir_a = outagefs_dir("a"), *dir_b = outagefs_dir("b"), *dir_c = outagefs_dir("c");
#ifdef TSDB_EC
    const char *dir_t1 = outagefs_dir("t1");
#endif
    snprintf(ctl, sizeof ctl, "%s", getenv("OUTAGEFS_CTL"));
    snprintf(root, sizeof root, "%s.root", getenv("OUTAGEFS_CTL"));
    signal(SIGPIPE, SIG_IGN);

    /* the database: a root, two volumes, a series in each */
    tsdb *db;
    tsdb_options o;
    tsdb_options_init(&o);
    o.create_volumes = 1;
    CHECK(tsdb_open(root, &o, &db) == 0);
    uint32_t vi;
    CHECK(tsdb_volume_add(db, dir_a, &vi) == 0);
    CHECK(tsdb_volume_add(db, dir_b, &vi) == 0);
    sa.name = "pump.a";
    sb.name = "pump.b";
    CHECK(tsdb_series_at(db, sa.name, dir_a, &sa.id) == 0);
    CHECK(tsdb_series_at(db, sb.name, dir_b, &sb.id) == 0);
    /* a long series on A, for the slow reader (step 4): more than the socket and both output buffers hold */
    CHECK(tsdb_series_at(db, "big.a", dir_a, &big_id) == 0);
    {
        enum { BIG = 6000000 };
        int64_t *bt = malloc(BIG * sizeof *bt);
        float *bv = malloc(BIG * sizeof *bv);
        for (int i = 0; i < BIG; i++)
            bt[i] = i, bv[i] = (float)(i % 1000) * 0.25f;
        CHECK(bt && bv && tsdb_insert_series(db, big_id, bt, bv, BIG) == 0);
        free(bt);
        free(bv);
    }
    CHECK(tsdb_close(db) == 0);
    make_users(root);

    server = start_server(dir_a, dir_b, dir_c);
    {
        tsdbc *tc;
        tsdbc_topo *topo = NULL;
        CHECK(connect_noretry("127.0.0.1", port, 3000, &tc) == 0 && tc);
        CHECK(tc && tsdbc_topology(tc, &topo) == 0 && topo);
        unsigned va = TSDB_SID_VOLUME(sa.id), found = 0;
        for (size_t i = 0; topo && i < topo->nvols; i++)
            if (topo->vols[i].vol == va && topo->vols[i].domain != 0xffff) {
                snprintf(key_vol_reason, sizeof key_vol_reason, "vol.%u.reason", va);
                snprintf(key_vol_health, sizeof key_vol_health, "vol.%u.health", va);
                snprintf(key_dom_state, sizeof key_dom_state, "domain.%u.state", topo->vols[i].domain);
                found = 1;
            }
        CHECK(found); /* A is in a storage domain: STATUS has its state */
        if (topo)
            tsdbc_topology_free(topo);
        if (tc)
            tsdbc_close(tc);
    }
    pthread_t ta, tb;
    pthread_create(&ta, NULL, writer, &sa);
    pthread_create(&tb, NULL, writer, &sb);
    for (int i = 0; i < 300 && !(sa.nacked > 10 && sb.nacked > 10); i++) /* both are writing: a count, not a time */
        msleep(100);
    CHECK(sa.nacked > 10 && sb.nacked > 10);

    /* 0. a busy volume with its domain UP refuses nothing (more callers than the four a hung one may hold) */
    pthread_t xs[16];
    for (int i = 0; i < 16; i++)
        pthread_create(&xs[i], NULL, extra_main, (void *)(intptr_t)i);
    msleep(2000);
    atomic_store(&stop_extra, true);
    for (int i = 0; i < 16; i++)
        pthread_join(xs[i], NULL);
    fprintf(stderr, "busy: %lld ok, %lld unavailable, %lld other\n", (long long)extra_ok, (long long)extra_unavail,
            (long long)extra_other);
    CHECK(extra_ok > 10); /* the callers worked (the check that matters is the next one) */
    CHECK(extra_unavail == 0);
    atomic_store(&stop_extra, false);
    extra_ok = extra_unavail = extra_other = 0;

    /* 1. hang A: B goes on at its pace; A's callers get UNAVAILABLE once the domain is DOWN; heal; A is back */
    int64_t b_before = sb.nacked, a_before = sa.nacked;
    CHECK(fault("hang", dir_a, NULL) == 0);
    for (int i = 0; i < 16; i++) /* packed inserts to A: they hang inside it, and must not take every worker */
        pthread_create(&xs[i], NULL, extra_main, (void *)(intptr_t)(1000 + i));
    /* past the DOWN threshold (2.5 s here); A's own writer is inside a hung call until the heal */
    CHECK(await_status(key_dom_state, "down", 30000) >= 0);
    /* a request that arrives now is refused at once: DOWN quiesces the volume, and at most four wait inside it */
    tsdbc *pc;
    CHECK(connect_noretry("127.0.0.1", port, 3000, &pc) == 0);
    for (int i = 0; i < 3 && pc; i++) {
        int64_t ts = 2000000000 + i;
        float v = 1;
        double t0 = now_ms();
        int rc = tsdbc_insert_series(pc, sa.id, &ts, &v, 1);
        CHECK(rc == TSDB_ERR_UNAVAILABLE);
        CHECK(now_ms() - t0 < 2000); /* refused, not held: the volume is DOWN, and a held call waits for the outage (6 s here) */
    }
    if (pc)
        tsdbc_close(pc);
    /* m3 (security review 0.9.1): a user with no insert right is DENIED, not told that A is full and degraded, by an
     * unpacked insert of many series (the packed one checked rights first) */
    {
        tsdbc *wc;
        CHECK(oconnect_as("weak", WEAK_PW, 3000, &wc) == 0);
        if (wc) {
            CHECK(tsdbc_set_compression(wc, 0) == 0);
            tsdb_sid ids[2] = {sa.id, sa.id};
            int64_t ts[2] = {2100000000, 2100000001};
            float v[2] = {1, 2};
            int rc = tsdbc_insert(wc, ids, ts, v, 2);
            if (rc != TSDB_ERR_DENIED)
                fprintf(stderr, "weak user, unpacked insert on a degraded volume: %d, expected DENIED\n", rc);
            CHECK(rc == TSDB_ERR_DENIED);
            tsdbc_close(wc);
        }
    }
    msleep(2500);
    CHECK(sb.nacked - b_before > 10);           /* B kept writing */
    /* and at its latency: the packed inserts of A may hold every worker until the domain is seen to be in trouble
     * (about a second), but not the whole outage (6 s here) */
    CHECK(sb.worst_ok_ms < 5000);
    CHECK(sa.nacked - a_before <= 1);           /* nothing on A was acknowledged while it hung */
    CHECK(alive());
    atomic_store(&stop_extra, true);
    CHECK(fault("heal", dir_a, NULL) == 0);
    for (int i = 0; i < 16; i++)
        pthread_join(xs[i], NULL);
    CHECK(await_writes(&sa, 30000) == 0);
    msleep(1000);
    CHECK(alive());
    verify("hang", &sa);
    verify("hang", &sb);

    /* 2. eio on A: the engine fails stop; the server stays (A is in a domain) and A recovers after the heal */
    int64_t a_mid = sa.nacked;
    CHECK(fault("eio", dir_a, NULL) == 0);
    /* until the domain is DOWN (state, not a fixed 4 s: the check below means "while A is failing", and a slow
     * machine that had not noticed yet would pass it for nothing), then a moment for calls already inside A */
    CHECK(await_status(key_dom_state, "down", 30000) >= 0);
    msleep(500);
    CHECK(alive());
    CHECK(sa.nacked - a_mid <= 1);
    CHECK(fault("heal", dir_a, NULL) == 0);
    CHECK(await_writes(&sa, 40000) == 0);
    msleep(1000);
    CHECK(alive());
    int64_t a_after = sa.nacked;
    msleep(1500);
    CHECK(sa.nacked > a_after); /* writes go on */

    /* 2b. the kernel drops the pages of a failed writeback (fsyncgate): writes on A are thrown away, the first fsync
     * of each descriptor fails and later ones succeed. A volume that retried its fsync would acknowledge rows that
     * are not on the storage; the server is killed afterwards, so only what reached the disk is left to read */
    int64_t a_drop = sa.nacked;
    CHECK(fault("eiodrop", dir_a, NULL) == 0);
    /* until A is seen to fail, not a fixed 3 s: here the domain may stay UP (the volume fail-stops and cannot reopen
     * over the dropped pages: "reopen failed, will retry"), so the volume's own health says it */
    CHECK(await_status(key_vol_health, "!available", 30000) >= 0);
    msleep(500);
    CHECK(alive());
    CHECK(sa.nacked - a_drop <= 1);
    CHECK(fault("heal", dir_a, NULL) == 0);
    CHECK(await_writes(&sa, 40000) == 0);
    msleep(1500);

    atomic_store(&stop_writers, true);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    verify("eio", &sa);
    verify("eio", &sb);
    CHECK(alive());
    kill(server, SIGKILL);
    waitpid(server, NULL, 0);
    server = start_server(dir_a, dir_b, dir_c);
    verify("restart", &sa);
    verify("restart", &sb);

    /* 4. (m2, security review 0.9.1) a query on A streams to a client that reads slowly but steadily: when A's domain
     * goes DOWN the reply is cut after --send-timeout (3 s here) instead of keeping the engine referenced, which the
     * volume's recovery waits for. Without the deadline A stays unavailable for as long as the client reads. */
    {
        pthread_t sr;
        pthread_create(&sr, NULL, slow_main, NULL);
        msleep(2000);
        int calls0 = slow_calls;
        msleep(1000);
        fprintf(stderr, "slow reader: %d batches a second\n", slow_calls - calls0);
        CHECK(slow_calls > calls0); /* it reads, steadily: the send timeout is not what ends it */
        CHECK(fault("hang", dir_a, NULL) == 0);
        CHECK(await_status(key_dom_state, "down", 30000) >= 0); /* DOWN at 2.5 s */
        msleep(1500); /* then the next 1 s look of the waiting worker */
        CHECK(fault("heal", dir_a, NULL) == 0);
        int rc = await_writes(&sa, 25000);
        if (rc)
            fprintf(stderr, "A did not recover while a slow client streams from it: %d\n", rc);
        CHECK(rc == 0);
        fprintf(stderr, "slow reader: %d batches in all\n", (int)slow_calls);
        atomic_store(&slow_stop, true);
        pthread_join(sr, NULL);
        CHECK(alive());
    }

    /* 2b. a domain with no volume (C) that goes DOWN comes back UP: nothing recovers there, so the monitor's own
     * RECOVERING has to be answered. It stayed DOWN for good, and with it the server's count of requests that wait. */
    {
        CHECK(fault("hang", dir_c, NULL) == 0);
        CHECK(await_status("domain.2.state", "down", 30000) >= 0);
        CHECK(fault("heal", dir_c, NULL) == 0);
        double ms = await_status("domain.2.state", "up", 15000);
        fprintf(stderr, "domain C (no volume): up %.0f ms after the heal\n", ms);
        CHECK(ms >= 0);
    }

    /* 3. a part of A lost while A is down: DIVERGED, and a second outage does not resume it */
    {
        tsdbc *c;
        CHECK(connect_noretry("127.0.0.1", port, 3000, &c) == 0);
        /* the rows so far are in parts: a flush of a volume nothing touched is answered, not refused (a probe starved
         * by the machine would send it UNAVAILABLE, and that fails the test: it is asked about, never asked again) */
        int frc = c ? tsdbc_flush(c) : -1;
        if (frc != 0)
            fprintf(stderr, "flush before the part loss answered %d\n", frc);
        CHECK(frc == 0);
        CHECK(fault("hang", dir_a, NULL) == 0);
        CHECK(await_status(key_dom_state, "down", 30000) >= 0);
        /* without the shim in the child: its init would take over the control socket */
        char cmd[PATH_MAX + 64];
        snprintf(cmd, sizeof cmd, "rm -f '%s'/p*.part", dir_a);
        pid_t rm = fork();
        if (rm == 0) {
            unsetenv("LD_PRELOAD");
            execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
            _exit(127);
        }
        int rst = -1;
        CHECK(rm > 0 && waitpid(rm, &rst, 0) == rm && WIFEXITED(rst) && WEXITSTATUS(rst) == 0);
        CHECK(fault("heal", dir_a, NULL) == 0);
        /* RECOVERING, the reopen, the report: A's reason becomes DIVERGED, not just "refused" */
        CHECK(await_status(key_vol_reason, "diverged", 60000) >= 0);
        int64_t ts = 4000000000LL;
        float v = 1;
        int rc = c ? tsdbc_insert_series(c, sa.id, &ts, &v, 1) : -1;
        CHECK(rc == TSDB_ERR_UNAVAILABLE);
        /* one DIVERGED answer (r8i, D8): the outage report's flag reads as DIVERGED in the reply and in STATUS, as
         * the engine's DIVERGED file does (test_diverge's tsdbd case); not merely some UNAVAILABLE */
        uint32_t va = TSDB_SID_VOLUME(sa.id);
        tsdb_unavail ue[4];
        unsigned un = 0;
        CHECK(c && tsdbc_unavailable(c, ue, 4, &un) == 0 && un >= 1 && ue[0].reason == TSDB_WHY_DIVERGED);
        char *text = NULL, want[96];
        snprintf(want, sizeof want, "\nvol.%u.health=unavailable\nvol.%u.reason=diverged\n", va, va);
        CHECK(c && tsdbc_status(c, &text) == 0 && text && strstr(text, want));
        free(text);
        CHECK(fault("hang", dir_a, NULL) == 0);
        CHECK(await_status(key_dom_state, "down", 30000) >= 0);
        CHECK(fault("heal", dir_a, NULL) == 0);
        /* The domain is UP again (its only volume is diverged and has no thread to say so: the monitor's RECOVERING
         * is what sets it, after the heal and the 3 s a flapping domain waits here (flap=: A had its third DOWN; that wait is
         * 60 s by default, which the first run of this check took for the bug); it stayed DOWN for good). */
        double up_ms = await_status(key_dom_state, "up", 15000);
        fprintf(stderr, "domain A (its only volume DIVERGED): up %.0f ms after the second heal\n", up_ms);
        CHECK(up_ms >= 0);
        /* A stays DIVERGED: a second recovery must not resume it, as it once did. Resuming would show after the UP
         * (a write is acknowledged), so the refusals below are asked after two more recover periods. */
        msleep(3000);
        CHECK(await_status(key_dom_state, "up", 1000) >= 0); /* no relapse */
        char why[64];
        tsdbc *sc;
        CHECK(connect_noretry("127.0.0.1", port, 3000, &sc) == 0 && sc);
        CHECK(sc && status_line(sc, key_vol_reason, why, sizeof why) && strcmp(why, "diverged") == 0);
        if (sc)
            tsdbc_close(sc);
        ts++;
        rc = c ? tsdbc_insert_series(c, sa.id, &ts, &v, 1) : -1;
        CHECK(rc == TSDB_ERR_UNAVAILABLE);
        un = 0;
        CHECK(c && tsdbc_unavailable(c, ue, 4, &un) == 0 && un >= 1 && ue[0].reason == TSDB_WHY_DIVERGED);
        ts = 4000000100LL; /* B is untouched */
        rc = c ? tsdbc_insert_series(c, sb.id, &ts, &v, 1) : -1;
        CHECK(rc == 0);
        if (c)
            tsdbc_close(c);
    }
    /* the history checks above judge what was refused; they must have had something to judge */
    fprintf(stderr, "refused: A %lld (%d within 2 s), B %lld; other answers on busy readers %lld\n",
            (long long)sa.nrefused, sa.refused_fast, (long long)sb.nrefused, (long long)extra_other);
    CHECK(sa.nrefused > 0);
    CHECK(sa.refused_fast > 0);
    CHECK(sb.nrefused == 0); /* B never had an outage: a refusal there is a probe starved (DOWN needs 2.5 s stuck) */
    CHECK(extra_other == 0);
    CHECK(alive());
    kill(server, SIGTERM);
    int st;
    waitpid(server, &st, 0);
    CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);

#ifdef TSDB_EC
    /* 5. R15 r15-health (D8): a --health-domain covering a tier store drives that store DOWN when the domain faults
     *    and enqueues attach when it recovers, NEVER quiescing the volume! */
    {
        char troot[PATH_MAX], tst0[PATH_MAX], tst1[PATH_MAX], tst2[PATH_MAX], tpf[PATH_MAX + 64], tfollow[64];
        snprintf(troot, sizeof troot, "%s.tier_root", getenv("OUTAGEFS_CTL"));
        snprintf(tst0, sizeof tst0, "%s.tier_st0", getenv("OUTAGEFS_CTL"));
        snprintf(tst1, sizeof tst1, "%s/st1", dir_t1);
        snprintf(tst2, sizeof tst2, "%s.tier_st2", getenv("OUTAGEFS_CTL"));

        tsdb *tdb = NULL;
        tsdb_options to;
        tsdb_options_init(&to);
        to.merge_threads = 0;
        to.partition_ms = 1000;
        CHECK(tsdb_open(troot, &to, &tdb) == 0 && tdb);
        if (tdb)
            CHECK(tsdb_close(tdb) == 0);
        CHECK(tsdb_tier_add_dir(troot, tst0, "hdd", TSDB_TIER_ALLOW_SHARED_DEV) == 0);
        CHECK(tsdb_tier_add_dir(troot, tst1, "hdd", TSDB_TIER_ALLOW_SHARED_DEV) == 0);
        CHECK(tsdb_tier_add_dir(troot, tst2, "hdd", TSDB_TIER_ALLOW_SHARED_DEV) == 0);
        {
            /* The scratch disk may be nearly full (a CI runner, a build machine): at the default mark of 90% the volume is
             * FULL and refuses every insert, whatever the domain does. (Above 95% the stores take no chunk either.) */
            const char *d = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd", *slash = strrchr(d, '/');
            char cmd[2 * PATH_MAX + 80];
            snprintf(cmd, sizeof cmd, "%.*stsdb '%s' tier set --young-high-pct 100 </dev/null >/dev/null",
                     slash ? (int)(slash - d + 1) : 0, d, troot);
            CHECK(system(cmd) == 0);
        }

        /* The stores share that disk too, and above 95% a single-server tier takes no regular put: the settle waits
         * ("settle waiting: tier store above 95% full") and no .ec part ever appears (a scratch disk 97% full failed so). The
         * stores' fill is not what this part tests: they count as empty, here and in tsdbd, which inherits the variable. */
        setenv("TSDB_TEST_STORE_FILL_PCT", "0", 1);

        /* Populate & settle a partition before starting tsdbd so queries hit the tier immediately. */
        setenv("TSDB_TEST_TIER", "grace_s=0,keep_s=0", 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        CHECK(tsdb_open(troot, &to, &tdb) == 0 && tdb);
        tsdb_sid tsid = 0;
        if (tdb) {
            CHECK(tsdb_series_create(tdb, "tier.s", TSDB_FLOAT32, NULL, &tsid) == 0);
            int64_t ts[128];
            float v[128];
            for (int i = 0; i < 128; i++)
                ts[i] = i * 5, v[i] = (float)i;
            CHECK(tsdb_insert_series(tdb, tsid, ts, v, 128) == 0);
            CHECK(tsdb_flush(tdb) == 0);
            /* The settle thread (nice 19, grace_s=0) moves the flushed part to the tier: a state promised to come, so
             * a generous bound, not a tuned one. Settled means an .ec part in the list: never a file name in the
             * directory, where the settle writes its .ec as tmp_<pid>_<n>.ec first (an `ls *.ec` saw that one, and the
             * next `ls` failed when the swap renamed it between the shell's glob and ls's stat). */
            for (int w = 0; w < 600 && listed_ec(tdb) == 0; w++)
                msleep(100);
            CHECK(listed_ec(tdb) == 1);
            CHECK(tsdb_close(tdb) == 0);
        }
        unsetenv("TSDB_TEST_TIER");
        unsetenv("TSDB_TEST_TIER_I_KNOW");
        make_users(troot);

        th_portfile(tpf, sizeof tpf, troot);
        th_follow_me(tfollow, sizeof tfollow);
        const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
        setenv("TSDBD_TEST_HEALTH", "down=1500,read=150,write=300,recover=1000,flap=2000,fast=400,spawn=60000", 1);
        pid_t tpid = fork();
        if (tpid == 0) {
            const char *argv[24] = {"tsdbd", "--dir", troot, "--port", "0", "--port-file", tpf, "--workers", "4",
                                    tfollow, "--health-domain", dir_t1};
            int n = 12;
            if (getenv("TSDBD_IO")) {
                argv[n++] = "--io";
                argv[n++] = getenv("TSDBD_IO");
            }
            argv[n] = NULL;
            execv(bin, (char *const *)argv);
            _exit(127);
        }
        int tp = th_await(tpf, tpid, 30000);
        unlink(tpf);
        CHECK(tp > 0);
        if (tp > 0) {
            int saved_port = port;
            port = tp;
            CHECK(await_status("tier.stores", "3", 5000) >= 0);
            CHECK(await_status("tier.store.1.state", "UP", 5000) >= 0);
            char dir_t1_rp[PATH_MAX];
            const char *expect_dom = realpath(dir_t1, dir_t1_rp) ? dir_t1_rp : dir_t1;
            CHECK(await_status("tier.store.1.domain", expect_dom, 5000) >= 0);
            CHECK(await_status("vol.0.health", "available", 5000) >= 0);

            /* Fault the tier store's health domain with hang: domain goes DOWN, store 1 goes DOWN_STALLED,
             * volume 0 STAYS AVAILABLE, writes to vol 0 succeed, and queries of settled tier.s decode around st1! */
            CHECK(fault("hang", dir_t1, NULL) == 0);
            CHECK(await_status("domain.0.state", "down", 15000) >= 0);
            CHECK(await_status("tier.store.1.state", "DOWN_STALLED", 10000) >= 0);
            {
                tsdbc *tc = NULL;
                CHECK(connect_noretry("127.0.0.1", port, 3000, &tc) == 0 && tc);
                if (tc) {
                    char vhealth[64] = "";
                    CHECK(status_line(tc, "vol.0.health", vhealth, sizeof vhealth) &&
                          strcmp(vhealth, "available") == 0);
                    int64_t wts = 500000;
                    float wv = 42.0f;
                    CHECK(tsdbc_insert_series(tc, tsid, &wts, &wv, 1) == 0);
                    seen got = {0};
                    CHECK(tsdbc_query_raw(tc, tsid, 0, 1000, collect, &got) == 0 && got.n == 128);
                    free(got.ts);
                    tsdbc_close(tc);
                }
            }

            /* Heal the domain: domain goes UP and store 1 attaches back to UP. */
            CHECK(fault("heal", dir_t1, NULL) == 0);
            CHECK(await_status("domain.0.state", "up", 15000) >= 0);
            CHECK(await_status("tier.store.1.state", "UP", 15000) >= 0);
            CHECK(await_status("vol.0.health", "available", 5000) >= 0);
            {
                tsdbc *tc = NULL;
                CHECK(connect_noretry("127.0.0.1", port, 3000, &tc) == 0 && tc);
                if (tc) {
                    seen got = {0};
                    CHECK(tsdbc_query_raw(tc, tsid, 0, 1000, collect, &got) == 0 && got.n == 128);
                    free(got.ts);
                    tsdbc_close(tc);
                }
            }
            port = saved_port;
        }
        if (tpid > 0) {
            int thung = 0;
            int tst = th_stop(tpid, 15000, &thung);
            CHECK(!thung && WIFEXITED(tst) && WEXITSTATUS(tst) == 0);
        }
        fprintf(stderr, "tier health-domain: volume stayed available while tier store domain faulted and recovered\n");
    }
#else
    fprintf(stderr, "tier health-domain: skipped (no TSDB_EC in this build)\n");
#endif
    fprintf(stderr, "test_outage: %s\n", failures ? "FAILED" : "ok");
    return failures ? 1 : 0;
}
