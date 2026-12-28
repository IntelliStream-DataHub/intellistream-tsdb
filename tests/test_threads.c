/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Threads per query (query_threads_for): a query's answer must not depend on how many threads decoded it.
 * Aggregates, spreads and TWAs (step and linear) over windows of 1 to 40 granules, cut by buckets that do not
 * line up with granules, over parts that overlap in places, are compared byte for byte at query_threads 1, 2 and
 * 32 with query_rows_per_thread at one thread, one thread per granule, and around the default. Besides two float
 * series over overlapping parts, an int64 series with deleted ranges, a bool series with a replaced range, a float64
 * series with rows still in the memtable and a float32 series under retention make the snapshot windows
 * (tombstones, memtable runs, the cutoff) part of what the thread counts must agree on. The multi-thread
 * configurations must in fact have used more than one thread (query_threads_peak), or they prove nothing.
 * LTTB and tsdb_query_multi (buckets, spread, TWA, LTTB) are part of the answers too.
 *
 * Rounding modes (fpmode.h): a host may call fesetround (both the SSE and the x87 control words), set only the x87
 * word, or run with flush-to-zero and denormals-are-zero (-ffast-math). The answers must still be the
 * round-to-nearest ones bit for bit, at one thread and fanned out, whether the calling thread is in that mode, the
 * database was opened in it (its helper threads created there), or both; and the caller's mode and the exception
 * flags its queries raised must be there after each call.
 *
 *   test_threads [scratch dir]
 */
#include "internal.h"
#include "fpmode.h"

#include <fenv.h>
#include <pthread.h>

#include <stdio.h>
#include "watchdog.h"
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define GR 8192
#define NG 48 /* granules of the base series */
#define NSERIES 6 /* a, b: float32 and float64 over overlapping parts; c, d, e, f: see load() */

static int fails;
#define CHECK(c, ...)                                                                                                  \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: ", __FILE__, __LINE__);                                                       \
            fprintf(stderr, __VA_ARGS__);                                                                              \
            fprintf(stderr, "\n");                                                                                     \
            if (++fails > 20)                                                                                          \
                exit(1);                                                                                               \
        }                                                                                                              \
    } while (0)

static void must(int rc, const char *what)
{
    if (rc) {
        fprintf(stderr, "FAIL %s: %s\n", what, tsdb_strerror(rc));
        exit(1);
    }
}

/* a stopped clock: retention's "now" is the end of the data, so the cutoff falls inside it */
static int64_t clock_at_end(void *arg)
{
    (void)arg;
    return (int64_t)NG * GR * 1000;
}

static tsdb *open_db(const char *dir, int threads)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = clock_at_end;
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = threads;
    tsdb *db;
    must(tsdb_open(dir, &o, &db), "open");
    return db;
}

static void load(tsdb *db)
{
    tsdb_sid a, b;
    must(tsdb_series_create(db, "a", TSDB_FLOAT32, NULL, &a), "create a");
    must(tsdb_series_create(db, "b", TSDB_FLOAT64, NULL, &b), "create b");
    size_t n = (size_t)NG * GR;
    int64_t *ts = malloc(n * sizeof *ts);
    float *v = malloc(n * sizeof *v);
    double *d = malloc(n * sizeof *d);
    uint8_t *valid = calloc((n + 7) / 8, 1); /* b: one row in 19 null */
    uint64_t x = 0x9e3779b97f4a7c15ull;
    for (size_t i = 0; i < n; i++) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        ts[i] = (int64_t)i * 1000 + (int64_t)(x % 700); /* irregular steps */
        v[i] = (float)((double)(x % 100000) / 7.0 - 3000.0);
        d[i] = (double)(x % 1000003) * 1.000001e-3 + 1e9;
        if (i / GR == 3 || i % 89 == 3) /* subnormals, granule 3 all of them: flush-to-zero and denormals-are-zero
                                           * would change its sums, extremes and areas */
            v[i] = (float)(x % 1000 + 1) * 1e-42f, d[i] = (double)(x % 1000 + 1) * 5e-321;
        if (i % 19)
            valid[i / 8] |= (uint8_t)(1u << (i % 8));
    }
    must(tsdb_insert_series(db, a, ts, v, n), "insert a");
    tsdb_values vals = {.type = TSDB_FLOAT64, .values = d, .valid = valid};
    must(tsdb_insert_series_values(db, b, ts, &vals, n), "insert b");
    /* overlap: every 5th row of granules 10 to 13 again, other values, as a later part */
    size_t m = 0;
    for (size_t i = 10 * GR; i < 14 * GR; i += 5) {
        ts[m] = ts[i];
        v[m] = v[i] + 1.5f;
        d[m] = d[i] - 2.25;
        m++;
    }
    must(tsdb_insert_series(db, a, ts, v, m), "overlap a");
    vals.valid = NULL;
    must(tsdb_insert_series_values(db, b, ts, &vals, m), "overlap b");
    must(tsdb_flush(db), "flush");

    /* c (int64): ranges in granules 20 to 22 and 30 deleted; d (bool): granules 25 to 27 replaced by a sparse set;
     * e (float64): a tail of rows, written after the flush, that stays in the memtable; f (float32): retention
     * cuts at granule 28 (the clock stands at the end of the data) */
    tsdb_sid c, bl, e, f;
    must(tsdb_series_create(db, "c", TSDB_INT64, NULL, &c), "create c");
    must(tsdb_series_create(db, "d", TSDB_BOOL, NULL, &bl), "create d");
    must(tsdb_series_create(db, "e", TSDB_FLOAT64, NULL, &e), "create e");
    must(tsdb_series_create(db, "f", TSDB_FLOAT32, NULL, &f), "create f");
    int64_t *iv = malloc(n * sizeof *iv);
    uint8_t *bv = malloc(n);
    x = 0x9e3779b97f4a7c15ull; /* the overlap pass overwrote the head of ts: the same base timestamps again */
    for (size_t i = 0; i < n; i++) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        ts[i] = (int64_t)i * 1000 + (int64_t)(x % 700);
        iv[i] = (int64_t)(x % 2000003) - 1000000 + (int64_t)i * 3;
        bv[i] = (uint8_t)((x >> 20) % 3 == 0);
        d[i] = (double)(x % 1000003) * 1.000001e-3 - 5.0;
        v[i] = (float)((double)(x % 100000) / 7.0 - 3000.0);
    }
    tsdb_values ivals = {.type = TSDB_INT64, .values = iv};
    must(tsdb_insert_series_values(db, c, ts, &ivals, n), "insert c");
    tsdb_values bvals = {.type = TSDB_BOOL, .values = bv};
    must(tsdb_insert_series_values(db, bl, ts, &bvals, n), "insert d");
    must(tsdb_insert_series(db, f, ts, v, n), "insert f");
    tsdb_values dvals = {.type = TSDB_FLOAT64, .values = d};
    must(tsdb_insert_series_values(db, e, ts, &dvals, n - 300), "insert e");
    must(tsdb_set_retention(db, f, (int64_t)(NG - 28) * GR * 1000), "retention f");
    must(tsdb_delete_range(db, c, 20 * (int64_t)GR * 1000 + 777, 23 * (int64_t)GR * 1000 - 4242), "delete c");
    must(tsdb_delete_range(db, c, 30 * (int64_t)GR * 1000, 30 * (int64_t)GR * 1000 + 5000000), "delete c 2");
    size_t lo = 25 * (size_t)GR, hi = 28 * (size_t)GR, m2 = 0;
    int64_t *rts = malloc((hi - lo) / 7 * 8 + 8);
    uint8_t *rbv = malloc((hi - lo) / 7 + 1);
    for (size_t i = lo; i < hi; i += 7)
        rts[m2] = ts[i], rbv[m2] = (uint8_t)!bv[i], m2++;
    tsdb_values rvals = {.type = TSDB_BOOL, .values = rbv};
    must(tsdb_replace_range(db, bl, ts[lo], ts[hi - 1] + 1, rts, &rvals, m2), "replace d");
    free(rts);
    free(rbv);
    must(tsdb_flush(db), "flush 2");
    /* the memtable tail of e: its last 300 rows, then 40 of them again, newer, over rows already in parts */
    tsdb_values tail = {.type = TSDB_FLOAT64, .values = d + (n - 300)};
    must(tsdb_insert_series_values(db, e, ts + (n - 300), &tail, 300), "tail e");
    for (size_t i = 0; i < 40; i++)
        d[n - 340 + i] += 9.0;
    tail.values = d + (n - 340);
    must(tsdb_insert_series_values(db, e, ts + (n - 340), &tail, 40), "tail e over parts");
    free(ts);
    free(v);
    free(d);
    free(valid);
    free(iv);
    free(bv);
}

/* every answer of one configuration, concatenated */
typedef struct blob {
    uint8_t *p;
    size_t n, cap;
} blob;

static void put(blob *b, const void *p, size_t n)
{
    if (b->n + n + 8 > b->cap) {
        b->cap = (b->n + n + 8) * 2;
        b->p = realloc(b->p, b->cap);
    }
    memcpy(b->p + b->n, &n, 8);
    if (n)
        memcpy(b->p + b->n + 8, p, n);
    b->n += n + 8;
}

/* the bytes of n values of a tsdb_values column: a bool is one byte a row there, not a 4-byte slot */
static void put_values(blob *out, const tsdb_values *v, size_t n)
{
    put(out, v->values, n * (v->type == TSDB_BOOL ? 1 : type_width(v->type)));
    if (v->valid)
        put(out, v->valid, (n + 7) / 8);
}

static void lttb_mode_seen(void);

static int lttb_put(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    lttb_mode_seen();
    blob *out = ctx;
    put(out, ts, n * sizeof *ts);
    put_values(out, v, n);
    return 0;
}

/* record counts at the starts of the sections of answers() (the same in every blob), for naming where two differ */
static size_t sect_rec[8], lttb_rec[NSERIES][2];
static const char *const sect_name[8] = {"agg/spread/twa", "lttb", "multi buckets", "multi spread", "multi twa step",
                                         "multi twa linear", "multi lttb", "end"};

static size_t blob_recs(const blob *b)
{
    size_t r = 0;
    for (size_t o = 0; o + 8 <= b->n; r++) {
        size_t len;
        memcpy(&len, b->p + o, 8);
        o += 8 + len;
    }
    return r;
}

/* "section S, record R of it" for byte i of b */
static void blob_where(const blob *b, size_t i, char *buf, size_t sz)
{
    size_t r = 0, o = 0;
    while (o + 8 <= b->n) {
        size_t len;
        memcpy(&len, b->p + o, 8);
        if (i < o + 8 + len)
            break;
        o += 8 + len;
        r++;
    }
    int s = 0;
    while (s < 7 && r >= sect_rec[s + 1])
        s++;
    int ls = -1, lc = 0;
    for (int k = 0; k < NSERIES; k++)
        for (int c = 0; c < 2; c++)
            if (r >= lttb_rec[k][c] && s == 1)
                ls = k, lc = c;
    size_t len = 0;
    if (o + 8 <= b->n) /* i at the very end of b (the other blob is longer): no record header there */
        memcpy(&len, b->p + o, 8);
    snprintf(buf, sz, "%s, record %zu of it (series %d call %d, record %zu of the call; %zu bytes), byte %zu of it",
             sect_name[s], r - sect_rec[s], ls, lc, ls >= 0 ? r - lttb_rec[ls][lc] : 0, len, i - o);
}

static void answers(tsdb *db, blob *out)
{
    sect_rec[0] = blob_recs(out);
    static const int ng[] = {1, 2, 3, 4, 5, 7, 8, 9, 16, 17, 33, 40};
    static const int64_t iv[] = {420000, 60000, 3600000, 0};
    size_t buckets = 0;
    size_t per_series[NSERIES] = {0};
    for (tsdb_sid s = TSDB_SID(0, 0); s <= TSDB_SID(0, NSERIES - 1); s++) /* a to f, the first six series */
        for (size_t gi = 0; gi < sizeof ng / sizeof *ng; gi++)
            for (size_t k = 0; k < sizeof iv / sizeof *iv; k++) {
                int64_t start = 6 * GR * 1000LL + 12345, end = start + (int64_t)ng[gi] * GR * 1000;
                if (ng[gi] == 40)
                    start = INT64_MIN, end = INT64_MAX;
                void *r;
                size_t n;
                must(tsdb_query_agg(db, s, start, end, iv[k], (tsdb_bucket **)&r, &n), "agg");
                buckets += n;
                per_series[TSDB_SID_LOCAL(s)] += n;
                put(out, r, n * sizeof(tsdb_bucket));
                free(r);
                /* the other kinds may refuse a type; the refusal must be the same at every thread count */
                int rc = tsdb_query_spread(db, s, start, end, iv[k], NULL, (tsdb_spread_bucket **)&r, &n);
                put(out, &rc, sizeof rc);
                if (rc == 0) {
                    put(out, r, n * sizeof(tsdb_spread_bucket));
                    free(r);
                }
                rc = tsdb_query_first_last(db, s, start, end, iv[k], NULL, (tsdb_first_last_bucket **)&r, &n);
                put(out, &rc, sizeof rc);
                if (rc == 0) {
                    put(out, r, n * sizeof(tsdb_first_last_bucket));
                    free(r);
                }
                for (int meth = 0; meth < 2; meth++) {
                    tsdb_twa_opts o = {.method = meth ? TSDB_TWA_LINEAR : TSDB_TWA_STEP};
                    rc = tsdb_query_twa(db, s, start, end, iv[k], &o, (tsdb_twa_bucket **)&r, &n);
                    put(out, &rc, sizeof rc);
                    if (rc == 0) {
                        put(out, r, n * sizeof(tsdb_twa_bucket));
                        free(r);
                    }
                }
            }
    /* LTTB (triangle areas) and the multi-series call over every kind that computes */
    sect_rec[1] = blob_recs(out);
    for (tsdb_sid s = TSDB_SID(0, 0); s <= TSDB_SID(0, NSERIES - 1); s++) {
        int64_t start = 6 * GR * 1000LL + 12345, end = start + 17LL * GR * 1000;
        lttb_rec[TSDB_SID_LOCAL(s)][0] = blob_recs(out);
        int rc = tsdb_query_lttb(db, s, start, end, 777, lttb_put, out);
        put(out, &rc, sizeof rc);
        lttb_rec[TSDB_SID_LOCAL(s)][1] = blob_recs(out);
        rc = tsdb_query_lttb(db, s, INT64_MIN, INT64_MAX, 5000, lttb_put, out);
        put(out, &rc, sizeof rc);
        for (int m = TSDB_RESAMPLE_LINEAR; m <= TSDB_RESAMPLE_AKIMA; m++) {
            tsdb_resample_opts ro = {.method = (tsdb_resample_method)m};
            rc = tsdb_query_resample(db, s, start, end, 7919, &ro, lttb_put, out);
            put(out, &rc, sizeof rc);
        }
    }
    tsdb_sid ids[NSERIES];
    for (int i = 0; i < NSERIES; i++)
        ids[i] = TSDB_SID(0, (uint32_t)i);
    static const int64_t mb[] = {6 * GR * 1000LL + 999, 9 * GR * 1000LL + 12, 9 * GR * 1000LL + 54321,
                                 23 * GR * 1000LL + 7, 40 * GR * 1000LL + 4242};
    for (int kind = 0; kind < 5; kind++) {
        sect_rec[2 + kind] = blob_recs(out);
        tsdb_multi_query q = {.start = 6 * GR * 1000LL + 12345, .end = 41LL * GR * 1000, .interval_ms = 420000};
        q.kind = kind == 0 ? TSDB_MULTI_BUCKETS
                 : kind == 1 ? TSDB_MULTI_SPREAD
                 : kind == 4 ? TSDB_MULTI_LTTB
                             : TSDB_MULTI_TWA;
        q.twa.method = kind == 3 ? TSDB_TWA_LINEAR : TSDB_TWA_STEP;
        q.threshold = 600;
        if (kind == 0 || kind == 2) { /* the bounds forms */
            q.interval_ms = 0;
            q.bounds = mb;
            q.nbounds = sizeof mb / sizeof *mb;
        }
        tsdb_series_result *r = NULL;
        int rc = tsdb_query_multi_collect(db, &q, ids, NSERIES, NULL, &r);
        put(out, &rc, sizeof rc);
        if (rc != 0)
            continue;
        size_t bsz = kind == 0 ? sizeof(tsdb_bucket) : kind == 1 ? sizeof(tsdb_spread_bucket) : sizeof(tsdb_twa_bucket);
        for (int i = 0; i < NSERIES; i++) {
            put(out, &r[i].status, sizeof r[i].status);
            put(out, &r[i].n, sizeof r[i].n);
            if (r[i].status != 0 || !r[i].n)
                continue;
            if (kind == 4) {
                put(out, r[i].ts, r[i].n * sizeof *r[i].ts);
                put_values(out, &r[i].values, r[i].n);
            } else
                put(out, r[i].buckets, r[i].n * bsz);
        }
        tsdb_series_results_free(r, NSERIES);
    }
    sect_rec[7] = blob_recs(out);
    for (int s = 0; s < NSERIES; s++)
        if (per_series[s] == 0) {
            fprintf(stderr, "FAIL: the queries found no rows of series %d\n", s);
            exit(1);
        }
    if (buckets == 0) { /* ids that name no series answer nothing, alike at every thread count */
        fprintf(stderr, "FAIL: the queries found no rows\n");
        exit(1);
    }
}

/* ---- rounding modes ---- */
typedef struct {
    const char *name;
    int fe;            /* fesetround's mode (it sets the SSE and the x87 word), or -1 */
    unsigned csr;      /* MXCSR bits set alone (FTZ, DAZ) */
    unsigned short cw; /* x87 rounding bits set alone, in the x87 word only */
} fmode;

static const fmode fmodes[] = {
    {"FE_UPWARD", FE_UPWARD, 0, 0},
    {"FE_DOWNWARD", FE_DOWNWARD, 0, 0},
    {"FE_TOWARDZERO", FE_TOWARDZERO, 0, 0},
#if defined(__SSE2__)
    {"x87 upward only", -1, 0, 0x0b00},
    {"x87 toward zero, 53-bit precision", -1, 0, 0x0e00},
    {"FTZ and DAZ", -1, 0x8040, 0},
#elif defined(__aarch64__)
    {"FZ", -1, 0x01000000, 0}, /* FPCR flush-to-zero, as -ffast-math sets it */
    {"FZ and FE_UPWARD", FE_UPWARD, 0x01000000, 0},
#endif
};

typedef struct {
    int fe;
    unsigned csr;
    unsigned cw;
} fstate;

static fstate fstate_now(void)
{
    fstate f = {fegetround(), 0, 0};
#if defined(__SSE2__)
    f.csr = _mm_getcsr() & FP_CSR_MASK;
    f.cw = fp_x87_get() & FP_X87_MASK;
#elif defined(__aarch64__)
    f.csr = (unsigned)(fp_fpcr_get() & FP_FPCR_MASK);
#endif
    return f;
}

static void mode_set(const fmode *m)
{
    if (m->fe >= 0)
        fesetround(m->fe);
#if defined(__SSE2__)
    if (m->csr)
        _mm_setcsr(_mm_getcsr() | m->csr);
    if (m->cw)
        fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | m->cw));
#elif defined(__aarch64__)
    if (m->csr)
        fp_fpcr_set(fp_fpcr_get() | m->csr);
#endif
}

static void mode_reset(void)
{
    fesetround(FE_TONEAREST);
#if defined(__SSE2__)
    _mm_setcsr(_mm_getcsr() & ~FP_CSR_MASK);
    fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | FP_X87_NEAR));
#elif defined(__aarch64__)
    fp_fpcr_set(fp_fpcr_get() & ~FP_FPCR_MASK);
#endif
}

static bool fstate_eq(fstate a, fstate b) { return a.fe == b.fe && a.csr == b.csr && a.cw == b.cw; }

/* LTTB's callback is the host's code: it runs in the caller's mode, not the query's round-to-nearest */
static fstate lttb_want;
static bool lttb_watch;
static int lttb_wrong;

static void lttb_mode_seen(void)
{
    if (lttb_watch && !fstate_eq(fstate_now(), lttb_want))
        lttb_wrong++;
}

static void *probe_main(void *arg)
{
    *(fstate *)arg = fstate_now();
    return NULL;
}

/* What a new thread starts with: plain pthread_create (the kernel's and libc's choice, printed: it decides whether the
 * helpers of a database opened in a mode compute in it) and tsdb_thread_create (round-to-nearest, always). */
static void thread_start_modes(void)
{
    for (size_t k = 0; k < sizeof fmodes / sizeof *fmodes; k++) {
        mode_set(&fmodes[k]);
        fstate want = fstate_now(), plain, ours;
        pthread_t t;
        must(pthread_create(&t, NULL, probe_main, &plain), "pthread_create");
        pthread_join(t, NULL);
        must(tsdb_thread_create(&t, probe_main, &ours), "tsdb_thread_create");
        pthread_join(t, NULL);
        fstate after = fstate_now();
        mode_reset();
        fstate nearest = fstate_now();
        printf("test_threads: a thread created under %s starts %s (pthread_create)\n", fmodes[k].name,
               fstate_eq(plain, want) ? "in its creator's mode" : fstate_eq(plain, nearest) ? "at nearest" : "elsewhere");
        CHECK(fstate_eq(ours, nearest), "tsdb_thread_create under %s: the thread does not start at nearest",
              fmodes[k].name);
        CHECK(fstate_eq(after, want), "tsdb_thread_create under %s: the creator's mode is not put back",
              fmodes[k].name);
    }
}

/* fp_restore keeps the exception flags the arithmetic between fp_nearest and it raised, in every mode, as if the mode
 * had not been changed (fpmode.h). Asked of the flags register itself (MXCSR on x86, which fetestexcept would OR with
 * the x87 status word that long double arithmetic sets; FPSR elsewhere), with float arithmetic only. */
/* the volatile local keeps GCC's IPA constant propagation (third.constprop) from folding 1.0 / 3.0 at -O3: the clone
 * still divides at run time (no noclone, which is GCC's alone and an unknown attribute to clang) */
static __attribute__((noinline)) double third(double x)
{
    volatile double v = x;
    return v / 3.0;
}

static bool sse_inexact(void)
{
#if defined(__SSE2__)
    return (_mm_getcsr() & 0x20) != 0; /* PE */
#else
    return fetestexcept(FE_INEXACT) != 0;
#endif
}

static void restore_keeps_flags(void)
{
    for (size_t k = 0; k < sizeof fmodes / sizeof *fmodes; k++) {
        mode_set(&fmodes[k]);
        fstate want = fstate_now();
        feclearexcept(FE_ALL_EXCEPT);
#if defined(__SSE2__)
        _mm_setcsr(_mm_getcsr() & ~0x3fu);
#endif
        fp_mode m = fp_nearest();
        volatile double r = third(1.0);
        (void)r;
        fp_restore(m);
        bool kept = sse_inexact();
        fstate after = fstate_now();
        mode_reset();
        feclearexcept(FE_ALL_EXCEPT);
        CHECK(kept, "fp_restore under %s: the inexact flag raised between fp_nearest and it was not kept",
              fmodes[k].name);
        CHECK(fstate_eq(after, want), "fp_restore under %s: the mode is not put back", fmodes[k].name);
    }
}

/* the answers under mode m against the round-to-nearest ones: `open_in` opens the database in m (its threads
 * created there), `query_in` asks in m */
static int mode_case(const char *dir, const fmode *m, int qt, bool open_in, bool query_in, const blob *ref)
{
    query_rows_per_thread = qt == 1 ? UINT64_MAX : GR;
    if (open_in)
        mode_set(m);
    tsdb *db = open_db(dir, qt);
    if (open_in && !query_in)
        mode_reset();
    if (query_in && !open_in)
        mode_set(m);
    fstate want = fstate_now();
    feclearexcept(FE_ALL_EXCEPT);
    blob got = {0};
    atomic_store(&query_threads_peak, 0);
    lttb_want = want;
    lttb_watch = true;
    lttb_wrong = 0;
    answers(db, &got);
    lttb_watch = false;
    fstate after = fstate_now();
    int inexact = fetestexcept(FE_INEXACT);
    int peak = atomic_load(&query_threads_peak);
    mode_reset();
    tsdb_close(db);
    int bad = 0;
    const char *how = open_in && query_in ? "opened and asked" : open_in ? "opened" : "asked";
    if (!(got.n == ref->n && memcmp(got.p, ref->p, ref->n) == 0)) {
        size_t i = 0;
        while (i < got.n && i < ref->n && ((uint8_t *)got.p)[i] == ((uint8_t *)ref->p)[i])
            i++;
        char wh[160];
        blob_where(ref, i, wh, sizeof wh);
        CHECK(0, "%s under %s, query_threads %d: answers differ from round-to-nearest's (first at byte %zu of %zu: %s)",
              how, m->name, qt, i, ref->n, wh);
        bad = 1;
    }
    CHECK(fstate_eq(after, want), "%s under %s, query_threads %d: the caller's mode is not put back", how, m->name, qt);
    CHECK(lttb_wrong == 0,
          "%s under %s, query_threads %d: LTTB's callback ran in another mode than the caller's (%d calls)", how,
          m->name, qt, lttb_wrong);
    if (query_in && qt == 1) /* the arithmetic ran in this thread: the flags it raised must stay */
        CHECK(inexact, "%s under %s: the inexact flag the queries raised was not kept", how, m->name);
    if (qt > 1)
        CHECK(peak >= 2, "%s under %s, query_threads %d: only %d thread(s): the case proves nothing", how, m->name, qt,
              peak);
    free(got.p);
    return bad;
}

int main(int argc, char **argv)
{
    th_watchdog("test_threads", 1200);
    char dir[512];
    snprintf(dir, sizeof dir, "%s/test_threads_%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    /* --mutant twanofp|spreadnox87|lttbnohost|resamplenofp: a planted wrapper bug (fp_test_mutant); only the reference and the mode
     * cases run */
    const char *mutant = argc > 3 && !strcmp(argv[2], "--mutant") ? argv[3] : NULL;
    if (mutant) {
        fp_test_mutant = !strcmp(mutant, "twanofp")       ? FP_MUT_TWA
                         : !strcmp(mutant, "spreadnox87") ? FP_MUT_X87
                         : !strcmp(mutant, "lttbnohost")  ? FP_MUT_LTTB
                         : !strcmp(mutant, "resamplenofp") ? FP_MUT_RESAMPLE
                                                          : -1;
        if (fp_test_mutant < 0) {
            fprintf(stderr, "unknown mutant %s\n", mutant);
            return 2;
        }
    }
    tsdb *db = open_db(dir, 1);
    load(db);
    tsdb_close(db);

    static const int qt[] = {1, 2, 32};
    static const uint64_t per[] = {UINT64_MAX, 1, GR, 2 * GR, QUERY_ROWS_PER_THREAD, 3 * GR + 1};
    blob ref = {0};
    int configs = 0, fanned = 0;
    for (size_t a = 0; a < sizeof qt / sizeof *qt; a++) {
        db = open_db(dir, qt[a]);
        for (size_t b = 0; b < sizeof per / sizeof *per; b++) {
            query_rows_per_thread = per[b];
            blob got = {0};
            atomic_store(&query_threads_peak, 0);
            answers(db, &got);
            /* the configuration did what its name says: one thread where it must, several where it can. At one
             * granule or two per thread over windows of 1 to 40 granules, query_threads 2 and 32 must fan out. */
            int peak = atomic_load(&query_threads_peak);
            CHECK(peak >= 1 && peak <= qt[a], "query_threads %d, rows per thread %llu: peak %d threads", qt[a],
                  (unsigned long long)per[b], peak);
            if (qt[a] == 1 || per[b] == UINT64_MAX)
                CHECK(peak == 1, "query_threads %d, rows per thread %llu: %d threads, expected one", qt[a],
                      (unsigned long long)per[b], peak);
            else if (per[b] <= 2 * GR) {
                CHECK(peak >= 2, "query_threads %d, rows per thread %llu: only %d thread(s) ever asked for: the "
                                 "comparison proves nothing",
                      qt[a], (unsigned long long)per[b], peak);
                if (qt[a] == 32)
                    CHECK(peak >= 8, "query_threads 32, rows per thread %llu: peak only %d", (unsigned long long)per[b],
                          peak);
            }
            if (qt[a] > 1 && per[b] <= 2 * GR)
                fanned++;
            if (!ref.p)
                ref = got;
            else {
                if (!(got.n == ref.n && memcmp(got.p, ref.p, ref.n) == 0)) {
                    size_t i = 0;
                    while (i < got.n && i < ref.n && got.p[i] == ref.p[i])
                        i++;
                    char wh[160];
                    blob_where(&ref, i, wh, sizeof wh);
                    int64_t rv = 0, gv = 0;
                    size_t w = i & ~(size_t)7;
                    if (w + 8 <= ref.n)
                        memcpy(&rv, ref.p + w, 8);
                    if (w + 8 <= got.n)
                        memcpy(&gv, got.p + w, 8);
                    CHECK(0, "answers at query_threads %d, rows per thread %llu differ from one thread's (first at "
                             "byte %zu of %zu: %s; word %lld vs %lld, %zu vs %zu bytes)",
                          qt[a], (unsigned long long)per[b], i, ref.n, wh, (long long)rv, (long long)gv, ref.n, got.n);
                }
                free(got.p);
            }
            configs++;
            if (mutant)
                break;
        }
        tsdb_close(db);
        if (mutant)
            break;
    }
    query_rows_per_thread = QUERY_ROWS_PER_THREAD;

    /* rounding modes: the caller in the mode at one thread and fanned out, the database opened in it with the caller
     * at nearest (only the helpers' mode can differ), and both */
    thread_start_modes();
    restore_keeps_flags();
    int mode_cases = 0, mode_bad = 0;
    for (size_t k = 0; k < sizeof fmodes / sizeof *fmodes; k++) {
        mode_bad += mode_case(dir, &fmodes[k], 1, false, true, &ref);
        mode_bad += mode_case(dir, &fmodes[k], 32, false, true, &ref);
        mode_bad += mode_case(dir, &fmodes[k], 32, true, false, &ref);
        mode_bad += mode_case(dir, &fmodes[k], 32, true, true, &ref);
        mode_cases += 4;
    }
    query_rows_per_thread = QUERY_ROWS_PER_THREAD;
    free(ref.p);

    /* Verify worker-local qstats and granule_checks folding produce identical counters at 1 vs 8 threads. */
    if (!mutant) {
        tsdb_options o;
        tsdb_options_init(&o);
        o.clock_ms = clock_at_end;
        o.fsync = 0;
        o.merge_threads = 0;
        o.verify_checksums = 1;
        tsdb_sid s = TSDB_SID(0, 0);
        int64_t start = 6 * GR * 1000LL + 12345, end = start + 33LL * GR * 1000;
        tsdb_twa_opts to = {.method = TSDB_TWA_STEP};
        tsdb_query_stats q1[3], q8[3];
        uint64_t gc1[3] = {0}, gc8[3] = {0};
        void *r1[3] = {0}, *r8[3] = {0};
        size_t n1[3] = {0}, n8[3] = {0};

        query_rows_per_thread = GR;
        for (int pass = 0; pass < 2; pass++) {
            o.query_threads = pass == 0 ? 1 : 8;
            tsdb *vdb = NULL;
            must(tsdb_open(dir, &o, &vdb), pass == 0 ? "open verify 1" : "open verify 8");
            tsdb_query_stats *qs = pass == 0 ? q1 : q8;
            uint64_t *gc = pass == 0 ? gc1 : gc8;
            void **res = pass == 0 ? r1 : r8;
            size_t *ns = pass == 0 ? n1 : n8;

            uint64_t b = atomic_load(&granule_checks);
            must(tsdb_query_agg(vdb, s, start, end, 420000, (tsdb_bucket **)&res[0], &ns[0]), "agg verify");
            gc[0] = atomic_load(&granule_checks) - b;
            tsdb_last_query_stats(&qs[0]);

            b = atomic_load(&granule_checks);
            must(tsdb_query_spread(vdb, s, start, end, 420000, NULL, (tsdb_spread_bucket **)&res[1], &ns[1]),
                 "spread verify");
            gc[1] = atomic_load(&granule_checks) - b;
            tsdb_last_query_stats(&qs[1]);

            b = atomic_load(&granule_checks);
            must(tsdb_query_twa(vdb, s, start, end, 420000, &to, (tsdb_twa_bucket **)&res[2], &ns[2]), "twa verify");
            gc[2] = atomic_load(&granule_checks) - b;
            tsdb_last_query_stats(&qs[2]);

            tsdb_close(vdb);
        }

        static const size_t rsz[3] = {sizeof(tsdb_bucket), sizeof(tsdb_spread_bucket), sizeof(tsdb_twa_bucket)};
        static const char *const kname[3] = {"agg", "spread", "twa"};
        for (int k = 0; k < 3; k++) {
            CHECK(n1[k] == n8[k] && memcmp(r1[k], r8[k], n1[k] * rsz[k]) == 0, "%s verify results differ", kname[k]);
            CHECK(q1[k].rows_decoded == q8[k].rows_decoded && q1[k].bytes_read == q8[k].bytes_read &&
                      q1[k].rows_decoded > 0,
                  "%s verify qstats differ: %llu/%llu vs %llu/%llu", kname[k], (unsigned long long)q1[k].rows_decoded,
                  (unsigned long long)q1[k].bytes_read, (unsigned long long)q8[k].rows_decoded,
                  (unsigned long long)q8[k].bytes_read);
#ifdef TSDB_TEST_HOOKS
            CHECK(gc1[k] == gc8[k] && gc1[k] > 0, "%s verify granule_checks differ: %llu vs %llu", kname[k],
                  (unsigned long long)gc1[k], (unsigned long long)gc8[k]);
#endif
            free(r1[k]);
            free(r8[k]);
        }
        query_rows_per_thread = QUERY_ROWS_PER_THREAD;
    }

    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd)) {
    }
    if (fails)
        return 1;
    printf("test_threads: %d configurations (%d fanned out over several threads), identical answers (%zu bytes each); "
           "%d rounding-mode cases, %d differing\n",
           configs, fanned, ref.n, mode_cases, mode_bad);
    return 0;
}
