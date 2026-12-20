/* SPDX-License-Identifier: AGPL-3.0-only */
/* Jepsen lossy compression workload (docs/design-lossy.md §9):
 *
 * - 4 float32 UNIQUE_TS series: series 0..2 created via SERIES_CREATE_LOSSY with STEP10(2) (0.01 step, ±0.005) and
 *   toggled mid-run between STEP10(1) (0.1 step, ±0.05) and STEP10(2) (0.01 step, ±0.005); series 3 is lossless.
 * - Keys move forward ahead of the server's clock (`base_ts + k * 1000`, `base_ts = wall_ms + 10000`) so rows land
 *   above each finer change's effective `from_ts` (W9 moves a finer change past max(now, newest_row + 1)), exposing
 *   racing writers if generation rechecking is skipped (`gennocheck`).
 * - Write records (`lwl_recs`) grow dynamically so long (e.g. 300 s) weekly runs never hit a fixed key cap.
 * - Write tag `t` in [1, 40000] sends raw value `t * 0.1 + 0.023` (float32 ULP <= 0.000244 << 0.005):
 *     * STEP10(1) produces exact float32 `(float)((double)t / 10.0)`
 *     * STEP10(2) produces exact float32 `(float)((double)(t * 10 + 2) / 100.0)`
 *     * raw unrounded is off both grids (`quantafterwal` returns raw bytes after WAL replay)
 * - Checker verifies:
 *     1. State is bit-identical across a clean restart.
 *     2. Every stored row on series 0..2 matches the exact bit pattern of STEP10(1) or STEP10(2) for a tag written to
 *        that key (never off-grid / raw unrounded).
 *     3. Under the final documented LOSSY history, any row at `ts` covered by STEP10(2) MUST carry the STEP10(2) bit
 *        pattern (never STEP10(1) from a racing coarser write, killing `gennocheck`).
 *     4. Every acknowledged write is present with its exact tag (keys are unique).
 *     5. Lossless series 3 retains exact unrounded raw bit patterns. */
#ifndef TSDB_JEPSEN_LOSSY_WORKLOAD_H
#define TSDB_JEPSEN_LOSSY_WORKLOAD_H

#include <inttypes.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LWL_NSERIES 4
#define LWL_INIT_KEYS 8192
#define LWL_MAX_TAG 40000

static inline uint32_t lwl_f32_bits(float f)
{
    uint32_t u;
    memcpy(&u, &f, 4);
    return u;
}

static inline float lwl_raw(uint32_t tag) { return (float)((double)tag * 0.1 + 0.023); }
static inline float lwl_grid1(uint32_t tag) { return (float)((double)tag / 10.0); }
static inline float lwl_grid2(uint32_t tag) { return (float)((double)(tag * 10u + 2u) / 100.0); }

/* Decode float32 `v` written with `lwl_raw(tag)`. Returns step (1 or 2), 0 if raw unrounded, -1 if bogus/off-grid. */
static inline int lwl_decode(float v, uint32_t *out_tag)
{
    if (!isfinite(v))
        return -1;
    int64_t k = llround((double)v * 10.0);
    if (k < 1 || k > LWL_MAX_TAG)
        return -1;
    uint32_t tag = (uint32_t)k;
    uint32_t b = lwl_f32_bits(v);
    if (out_tag)
        *out_tag = tag;
    if (b == lwl_f32_bits(lwl_grid1(tag)))
        return 1;
    if (b == lwl_f32_bits(lwl_grid2(tag)))
        return 2;
    if (b == lwl_f32_bits(lwl_raw(tag)))
        return 0;
    return -1;
}

typedef struct lwl_write_rec {
    int64_t ts;
    uint32_t tag;
    uint8_t state; /* 0 = unused, 1 = in-flight/indeterminate, 2 = ok, 3 = failed */
} lwl_write_rec;

typedef struct lwl_series_snap {
    int64_t *ts;
    float *vals;
    size_t n;
    tsdb_lossy hist[TSDB_LOSSY_HISTORY_MAX];
    size_t nhist;
} lwl_series_snap;

static int64_t lwl_base_ts;
static _Atomic uint32_t lwl_next_k[LWL_NSERIES];
static _Atomic uint32_t lwl_tag_seq[LWL_NSERIES];
static lwl_write_rec *lwl_recs[LWL_NSERIES];
static size_t lwl_rec_cap[LWL_NSERIES];
static _Atomic uint32_t lwl_ok_writes, lwl_info_writes, lwl_fail_writes;
static _Atomic uint32_t lwl_ok_reads, lwl_live_violations;
static _Atomic uint32_t lwl_ok_finer, lwl_ok_coarser;
static pthread_mutex_t lwl_mu = PTHREAD_MUTEX_INITIALIZER;

static int64_t lwl_wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + (int64_t)ts.tv_nsec / 1000000;
}

/* Caller holds lwl_mu. Ensures lwl_recs[s][k] is allocated and zero-initialized for new slots. */
static bool lwl_ensure_rec_locked(int s, uint32_t k)
{
    size_t need = (size_t)k + 1;
    if (need <= lwl_rec_cap[s])
        return true;
    size_t ncap = lwl_rec_cap[s] ? lwl_rec_cap[s] : LWL_INIT_KEYS;
    while (ncap < need) {
        if (ncap > SIZE_MAX / 2 / sizeof(lwl_write_rec))
            return false;
        ncap *= 2;
    }
    lwl_write_rec *np = realloc(lwl_recs[s], ncap * sizeof *np);
    if (!np)
        return false;
    memset(np + lwl_rec_cap[s], 0, (ncap - lwl_rec_cap[s]) * sizeof *np);
    lwl_recs[s] = np;
    lwl_rec_cap[s] = ncap;
    return true;
}

static void lwl_free_recs(void)
{
    pthread_mutex_lock(&lwl_mu);
    for (int s = 0; s < LWL_NSERIES; s++) {
        free(lwl_recs[s]);
        lwl_recs[s] = NULL;
        lwl_rec_cap[s] = 0;
    }
    pthread_mutex_unlock(&lwl_mu);
}

static int lwl_setup(tsdbc *c, int from, int to)
{
    if (from == 0) {
        lwl_base_ts = lwl_wall_ms() + 10000;
        pthread_mutex_lock(&lwl_mu);
        for (int s = 0; s < LWL_NSERIES; s++) {
            free(lwl_recs[s]);
            lwl_recs[s] = calloc(LWL_INIT_KEYS, sizeof(lwl_write_rec));
            lwl_rec_cap[s] = lwl_recs[s] ? LWL_INIT_KEYS : 0;
            atomic_store(&lwl_next_k[s], 0);
            atomic_store(&lwl_tag_seq[s], 0);
        }
        pthread_mutex_unlock(&lwl_mu);
        atomic_store(&lwl_ok_writes, 0);
        atomic_store(&lwl_info_writes, 0);
        atomic_store(&lwl_fail_writes, 0);
        atomic_store(&lwl_ok_reads, 0);
        atomic_store(&lwl_live_violations, 0);
        atomic_store(&lwl_ok_finer, 0);
        atomic_store(&lwl_ok_coarser, 0);
    }
    tsdb_lossy init_cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    for (int s = from; s < to && s < LWL_NSERIES; s++) {
        char name[32];
        snprintf(name, sizeof name, "jepsen.%d", s);
        int rc;
        if (s < LWL_NSERIES - 1)
            rc = REQ("create lossy series",
                     tsdbc_series_create_lossy(c, name, TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &init_cfg, &ids[s]));
        else
            rc = REQ("create lossless series",
                     tsdbc_series_create_ex(c, name, TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &ids[s]));
        if (rc != 0)
            return rc;
    }
    return 0;
}

static void lwl_bump_k_past(int s, int64_t ts)
{
    if (ts < lwl_base_ts)
        return;
    int64_t diff = (ts - lwl_base_ts) / 1000 + 2;
    if (diff <= 0 || diff >= (int64_t)UINT32_MAX)
        return;
    uint32_t want = (uint32_t)diff;
    uint32_t cur = atomic_load(&lwl_next_k[s]);
    while (cur < want && !atomic_compare_exchange_weak(&lwl_next_k[s], &cur, want))
        ;
}

static void *lwl_changer(void *arg)
{
    (void)arg;
    tsdbc *c = connect_retry();
    int cur_exp[LWL_NSERIES] = {2, 2, 2, 0};
    int64_t last_eff[LWL_NSERIES] = {TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL, TSDB_LOSSY_TS_ALL};
    bool full[LWL_NSERIES] = {false, false, false, true};
    /* Pace across the run so even 300 s weekly runs toggle evenly without exhausting TSDB_LOSSY_HISTORY_MAX early. */
    useconds_t pace_us = seconds > 15.0 ? (useconds_t)(seconds * 1e6 / 150.0) : 60000;
    uint32_t round = 0;
    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        if (!c) {
            usleep(20000);
            c = connect_retry();
            continue;
        }
        int s = -1;
        for (int off = 0; off < LWL_NSERIES - 1; off++) {
            int cand = (int)((round + (uint32_t)off) % (LWL_NSERIES - 1));
            if (!full[cand]) {
                s = cand;
                break;
            }
        }
        if (s < 0) {
            usleep(100000);
            continue;
        }
        int next_exp = (cur_exp[s] == 2) ? 1 : 2;
        int64_t req_from = TSDB_LOSSY_TS_NOW;
        if (next_exp == 1) {
            /* Place the coarser change at the live key frontier instead of TSDB_LOSSY_TS_NOW so the previous
             * STEP10(2) window actually covers all rows written during it (instead of collapsing to 1 ms). */
            int64_t frontier = lwl_base_ts + ((int64_t)atomic_load(&lwl_next_k[s]) + 1) * 1000;
            if (last_eff[s] != TSDB_LOSSY_TS_ALL && frontier <= last_eff[s])
                frontier = last_eff[s] + 1000;
            req_from = frontier;
        }
        tsdb_lossy cfg = {.mode = TSDB_LOSSY_STEP10, .exp = (int8_t)next_exp, .from_ts = req_from};
        int64_t eff = 0;
        int rc = REQ("set_lossy", tsdbc_series_set_lossy(c, ids[s], &cfg, &eff));
        if (rc == 0) {
            cur_exp[s] = next_exp;
            last_eff[s] = eff;
            if (next_exp == 2) {
                atomic_fetch_add(&lwl_ok_finer, 1);
                lwl_bump_k_past(s, eff);
            } else {
                atomic_fetch_add(&lwl_ok_coarser, 1);
            }
            round++;
            usleep(pace_us);
        } else if (rc == TSDB_ERR_INVALID) {
            tsdb_lossy tmp[TSDB_LOSSY_HISTORY_MAX];
            size_t nh = 0;
            if (REQ("check_lossy_hist", tsdbc_series_lossy_history(c, ids[s], tmp, TSDB_LOSSY_HISTORY_MAX, &nh)) == 0) {
                if (nh >= TSDB_LOSSY_HISTORY_MAX) {
                    full[s] = true;
                    round++;
                } else if (nh > 0) {
                    last_eff[s] = tmp[nh - 1].from_ts;
                    cur_exp[s] = tmp[nh - 1].mode == TSDB_LOSSY_STEP10 ? tmp[nh - 1].exp : 2;
                    usleep(20000);
                } else {
                    usleep(20000);
                }
            } else {
                usleep(20000);
            }
        } else if (rc == TSDB_ERR_UNAVAILABLE) {
            usleep(10000);
        } else {
            tsdbc_close(c);
            c = connect_retry();
        }
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

static void *lwl_client(void *arg)
{
    int id = (int)(intptr_t)arg;
    if (id == 0)
        return lwl_changer(arg);
    tsdbc *c = connect_retry();
    uint64_t rng = seed * 0x9e3779b97f4a7c15ULL ^ (uint64_t)(id + 1) * 0xbf58476d1ce4e5b9ULL;
    while (!atomic_load(&stop) && !atomic_load(&hung_flag)) {
        if (!c) {
            usleep(20000);
            c = connect_retry();
            continue;
        }
        rng = mix(rng + 1);
        int s = (int)(rng % LWL_NSERIES);
        if ((rng >> 8) % 100 < 75) {
            uint32_t k = atomic_fetch_add(&lwl_next_k[s], 1);
            uint32_t seq = atomic_fetch_add(&lwl_tag_seq[s], 1);
            uint32_t tag = (seq % LWL_MAX_TAG) + 1;
            int64_t ts = lwl_base_ts + (int64_t)k * 1000;
            float v = lwl_raw(tag);
            pthread_mutex_lock(&lwl_mu);
            bool have_rec = lwl_ensure_rec_locked(s, k);
            if (have_rec) {
                lwl_recs[s][k].ts = ts;
                lwl_recs[s][k].tag = tag;
                lwl_recs[s][k].state = 1;
            }
            pthread_mutex_unlock(&lwl_mu);
            if (!have_rec) {
                usleep(10000);
                continue;
            }
            int rc = REQ("lossy insert", tsdbc_insert_series(c, ids[s], &ts, &v, 1));
            bool def_fail = rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_MOVED || rc == TSDB_ERR_INVALID ||
                            rc == TSDB_ERR_DROPPED || rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_DENIED;
            pthread_mutex_lock(&lwl_mu);
            if (rc == 0)
                lwl_recs[s][k].state = 2;
            else if (def_fail)
                lwl_recs[s][k].state = 3;
            else
                lwl_recs[s][k].state = 1;
            pthread_mutex_unlock(&lwl_mu);
            if (rc == 0) {
                atomic_fetch_add(&lwl_ok_writes, 1);
            } else if (!def_fail) {
                atomic_fetch_add(&lwl_info_writes, 1);
                tsdbc_close(c);
                c = connect_retry();
            } else {
                atomic_fetch_add(&lwl_fail_writes, 1);
                if (rc == TSDB_ERR_UNAVAILABLE)
                    usleep(2000);
            }
        } else {
            uint32_t hi_k = atomic_load(&lwl_next_k[s]);
            if (hi_k == 0) {
                usleep(5000);
                continue;
            }
            uint32_t lo_k = hi_k > 64 ? hi_k - 64 : 0;
            tsdb_points p = {0};
            int rc = REQ("lossy read", tsdbc_query_points(c, ids[s], lwl_base_ts + (int64_t)lo_k * 1000,
                                                          lwl_base_ts + (int64_t)hi_k * 1000 + 1, &p));
            if (rc == 0) {
                atomic_fetch_add(&lwl_ok_reads, 1);
                for (size_t i = 0; i < p.n; i++) {
                    uint32_t tag = 0;
                    int st = lwl_decode(p.values[i], &tag);
                    if (s < LWL_NSERIES - 1) {
                        if (st != 1 && st != 2) {
                            if (atomic_fetch_add(&lwl_live_violations, 1) < 10)
                                fprintf(stderr,
                                        "  VIOLATION [lossy live]: series %d ts %" PRId64
                                        " has off-grid/raw value %.6f (bits 0x%08x, decoded %d)\n",
                                        s, p.ts[i], (double)p.values[i], lwl_f32_bits(p.values[i]), st);
                        }
                    } else if (st != 0) {
                        if (atomic_fetch_add(&lwl_live_violations, 1) < 10)
                            fprintf(stderr,
                                    "  VIOLATION [lossless live]: series %d ts %" PRId64
                                    " was rounded (val %.6f, decoded %d)\n",
                                    s, p.ts[i], (double)p.values[i], st);
                    }
                }
                free(p.ts);
                free(p.values);
            } else if (rc == TSDB_ERR_UNAVAILABLE) {
                usleep(2000);
            } else {
                tsdbc_close(c);
                c = connect_retry();
            }
        }
        usleep(1000);
    }
    if (c)
        tsdbc_close(c);
    return NULL;
}

static int lwl_take_snap(lwl_series_snap snap[LWL_NSERIES])
{
    memset(snap, 0, sizeof(lwl_series_snap) * LWL_NSERIES);
    tsdbc *c = connect_setup();
    int err = 0;
    for (int s = 0; s < LWL_NSERIES; s++) {
        tsdb_points p = {0};
        if (REQ("lossy final read", tsdbc_query_points(c, ids[s], TSDB_TS_MIN, TSDB_TS_MAX, &p)) != 0) {
            err = 1;
            break;
        }
        snap[s].ts = p.ts;
        snap[s].vals = p.values;
        snap[s].n = p.n;
        if (REQ("lossy final history",
                tsdbc_series_lossy_history(c, ids[s], snap[s].hist, TSDB_LOSSY_HISTORY_MAX, &snap[s].nhist)) != 0) {
            err = 1;
            break;
        }
    }
    tsdbc_close(c);
    return err;
}

static void lwl_free_snap(lwl_series_snap snap[LWL_NSERIES])
{
    for (int s = 0; s < LWL_NSERIES; s++) {
        free(snap[s].ts);
        free(snap[s].vals);
    }
}

static int lwl_hist_exp_at(const tsdb_lossy *hist, size_t nhist, int64_t ts)
{
    int exp = 0;
    for (size_t i = 0; i < nhist; i++) {
        if (hist[i].from_ts <= ts)
            exp = hist[i].mode == TSDB_LOSSY_STEP10 ? hist[i].exp : 0;
        else
            break;
    }
    return exp;
}

static int lwl_check(const lwl_series_snap snap1[LWL_NSERIES], const lwl_series_snap snap2[LWL_NSERIES])
{
    int v = (int)atomic_load(&lwl_live_violations);
    uint32_t ok = atomic_load(&lwl_ok_writes);
    uint32_t info = atomic_load(&lwl_info_writes);
    uint32_t fail = atomic_load(&lwl_fail_writes);
    uint32_t rok = atomic_load(&lwl_ok_reads);
    uint32_t nfiner = atomic_load(&lwl_ok_finer);
    uint32_t ncoarser = atomic_load(&lwl_ok_coarser);
    printf("jepsen lossy %s: %.0f s, %d clients, %d restarts; writes %u ok / %u indeterminate / %u failed, "
           "reads %u ok, set_lossy %u finer / %u coarser\n",
           nemesis, seconds, nclients, restarts, ok, info, fail, rok, nfiner, ncoarser);

    /* 1. Exact bit equality across clean restart */
    for (int s = 0; s < LWL_NSERIES; s++) {
        if (snap1[s].n != snap2[s].n || snap1[s].nhist != snap2[s].nhist) {
            VIOLATION("lossy: series %d row/history count changed across restart (%zu/%zu vs %zu/%zu)\n", s,
                      snap1[s].n, snap1[s].nhist, snap2[s].n, snap2[s].nhist);
            v++;
            continue;
        }
        for (size_t i = 0; i < snap1[s].n; i++) {
            if (snap1[s].ts[i] != snap2[s].ts[i] ||
                lwl_f32_bits(snap1[s].vals[i]) != lwl_f32_bits(snap2[s].vals[i])) {
                VIOLATION("lossy: series %d row %zu changed across restart (ts %" PRId64 " bits 0x%08x vs 0x%08x)\n",
                          s, i, snap1[s].ts[i], lwl_f32_bits(snap1[s].vals[i]), lwl_f32_bits(snap2[s].vals[i]));
                v++;
                break;
            }
        }
    }

    /* 2. Check every stored row against write log and documented LOSSY history */
    int grid_errs = 0, step_errs = 0, tag_errs = 0, lost_errs = 0;
    for (int s = 0; s < LWL_NSERIES; s++) {
        size_t lim = lwl_rec_cap[s];
        uint32_t nk = atomic_load(&lwl_next_k[s]);
        if (nk < lim)
            lim = nk;
        uint8_t *seen = lim ? calloc(lim, 1) : NULL;
        if (lim && !seen) {
            fprintf(stderr, "jepsen: out of memory allocating lossy seen bitmap (%zu)\n", lim);
            lwl_free_recs();
            exit(2);
        }
        for (size_t i = 0; i < snap1[s].n; i++) {
            int64_t ts = snap1[s].ts[i];
            int64_t diff = ts - lwl_base_ts;
            if (diff < 0 || diff % 1000 != 0 || (uint64_t)(diff / 1000) >= lwl_rec_cap[s]) {
                if (tag_errs++ < 5)
                    VIOLATION("lossy: series %d stray timestamp %" PRId64 "\n", s, ts);
                v++;
                continue;
            }
            size_t k = (size_t)(diff / 1000);
            if (seen && k < lim)
                seen[k] = 1;
            const lwl_write_rec *wr = &lwl_recs[s][k];
            uint32_t got_tag = 0;
            int got_step = lwl_decode(snap1[s].vals[i], &got_tag);
            if (s < LWL_NSERIES - 1) {
                if (got_step != 1 && got_step != 2) {
                    if (grid_errs++ < 5)
                        VIOLATION("lossy: series %d ts %" PRId64
                                  " has raw/off-grid value %.6f (bits 0x%08x, decoded %d)\n",
                                  s, ts, (double)snap1[s].vals[i], lwl_f32_bits(snap1[s].vals[i]), got_step);
                    v++;
                    continue;
                }
                if (wr->state == 0 || wr->state == 3 || wr->tag != got_tag) {
                    if (tag_errs++ < 5)
                        VIOLATION("lossy: series %d k=%zu tag/state mismatch (got %u, want %u, state %u)\n", s, k,
                                  got_tag, wr->tag, wr->state);
                    v++;
                }
                int doc_exp = lwl_hist_exp_at(snap1[s].hist, snap1[s].nhist, ts);
                /* Under STEP10(2), stored value MUST be on the 0.01 grid (never 0.1 from a racing write). */
                if (doc_exp == 2 && got_step != 2) {
                    if (step_errs++ < 5)
                        VIOLATION("lossy: series %d ts %" PRId64
                                  " documented STEP10(2) (±0.005) but stored STEP10(%d) (val %.6f)\n",
                                  s, ts, got_step, (double)snap1[s].vals[i]);
                    v++;
                }
            } else {
                if (got_step != 0 || wr->state == 0 || wr->state == 3 || wr->tag != got_tag) {
                    if (grid_errs++ < 5)
                        VIOLATION("lossless: series %d ts %" PRId64
                                  " expected raw tag %u (state %u), got step=%d tag=%u val=%.6f\n",
                                  s, ts, wr->tag, wr->state, got_step, got_tag, (double)snap1[s].vals[i]);
                    v++;
                }
            }
        }
        /* Every acknowledged write must be present in final state */
        if (seen) {
            for (size_t k = 0; k < lim; k++) {
                if (lwl_recs[s][k].state == 2 && !seen[k]) {
                    if (lost_errs++ < 5)
                        VIOLATION("lossy: series %d lost acknowledged write k=%zu ts=%" PRId64 " tag=%u\n", s, k,
                                  lwl_recs[s][k].ts, lwl_recs[s][k].tag);
                    v++;
                }
            }
            free(seen);
        }
    }
    lwl_free_recs();

    if (seconds >= 10) {
        if (ok < 20)
            INCONCLUSIVE("lossy-coverage", "only %u acknowledged writes in %.0f s (want >= 20)\n", ok, seconds);
        else if (nfiner < 1 || ncoarser < 1)
            INCONCLUSIVE("lossy-coverage", "too few set_lossy transitions (%u finer, %u coarser; want >= 1 each)\n",
                         nfiner, ncoarser);
    }
    return v;
}

#endif
