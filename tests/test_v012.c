/* SPDX-License-Identifier: AGPL-3.0-only */
/* Comprehensive v0.12.0 test suite:
 *   1. Duplicate-by-default timestamps (memtable, parts, merges, >granule_rows identical ts,
 *      additive aggregates over overlapping parts without tombstones, tombstones, latest, twa)
 *   2. Opt-in TSDB_SERIES_UNIQUE_TS (LWW semantics, immutability, validation)
 *   3. Fast persistent counter (TSDB_COUNTER: same-ms coalescing across memtable/flush/large-insert/
 *      merge/WAL-crash, signed 64-bit saturating clamping, null semantics, aggregates/twa/lttb/latest/total)
 *   4. HA per-volume session-seq retry idempotency (sess_tab sliding bitmap + LRU + persistence,
 *      WAL replay, txn_*.intent recovery, replica + snapshot SNAP_SESSIONS failover)
 *   5. Wire protocol 16, C client, raw wire TSDB_IDEMP retries & reconnects, SERIES_FLAGS, SERIES_LIST,
 *      TSDB_COUNTER over wire, CLI create --unique-ts / --type counter, export/import round-trip.
 *
 *   TSDBD=build/tsdbd TSDBD_IO=epoll TSDB_CLI=build/tsdb ./build/test_v012 [scratch]
 */
#define _GNU_SOURCE
#include "feed.h"
#include "harness.h"
#include "internal.h"
#include "replica.h"
#include "snapshot.h"
#include "tsdb.h"
#include "tsdb_client.h"
#include "tsdb_protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <math.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int failures;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);                                               \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

#define OK(expr)                                                                                                       \
    do {                                                                                                               \
        int rc_ = (expr);                                                                                              \
        if (rc_ != 0) {                                                                                                \
            fprintf(stderr, "FAIL %s:%d: %s -> %d (%s)\n", __FILE__, __LINE__, #expr, rc_, tsdb_strerror(rc_));        \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static int rm_cb(const char *p, const struct stat *sb, int tf, struct FTW *ftw)
{
    (void)sb;
    (void)tf;
    (void)ftw;
    return remove(p);
}

static void rm_rf(const char *dir) { nftw(dir, rm_cb, 32, FTW_DEPTH | FTW_PHYS); }

static tsdb_options base_opts(void)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.granule_rows = 64;
    o.wal_max_batch_rows = 128;
    return o;
}

typedef struct val_buf {
    tsdb_type type;
    int64_t *ts;
    double *f64;
    int64_t *i64;
    uint8_t *nul;
    size_t n, cap;
} val_buf;

static void vb_free(val_buf *b)
{
    free(b->ts);
    free(b->f64);
    free(b->i64);
    free(b->nul);
    memset(b, 0, sizeof *b);
}

static int vb_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    val_buf *b = ctx;
    if (b->n + n > b->cap) {
        size_t nc = b->cap ? b->cap * 2 : 64;
        while (nc < b->n + n)
            nc *= 2;
        b->ts = realloc(b->ts, nc * sizeof *b->ts);
        b->f64 = realloc(b->f64, nc * sizeof *b->f64);
        b->i64 = realloc(b->i64, nc * sizeof *b->i64);
        b->nul = realloc(b->nul, nc * sizeof *b->nul);
        b->cap = nc;
    }
    b->type = v->type;
    for (size_t i = 0; i < n; i++) {
        size_t k = b->n + i;
        b->ts[k] = ts[i];
        bool ok = !v->valid || ((v->valid[i >> 3] >> (i & 7)) & 1u) != 0;
        b->nul[k] = ok ? 0 : 1;
        b->f64[k] = 0;
        b->i64[k] = 0;
        if (!ok)
            continue;
        switch (v->type) {
        case TSDB_FLOAT32: b->f64[k] = ((const float *)v->values)[i]; break;
        case TSDB_FLOAT64: b->f64[k] = ((const double *)v->values)[i]; break;
        case TSDB_INT64:
        case TSDB_COUNTER: b->i64[k] = ((const int64_t *)v->values)[i]; b->f64[k] = (double)b->i64[k]; break;
        case TSDB_BOOL: b->i64[k] = ((const uint8_t *)v->values)[i]; break;
        case TSDB_STATE: b->i64[k] = ((const uint32_t *)v->values)[i]; break;
        }
    }
    b->n += n;
    return 0;
}

static int count_lttb_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts;
    (void)v;
    *(size_t *)ctx += n;
    return 0;
}

/* ------------------------------------------------------------------ 1. duplicate-by-default timestamps */

static void test_dup_ts_engine(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/v012-dup-%d", base, (int)getpid());
    rm_rf(dir);
    tsdb_options o = base_opts();
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));

    tsdb_sid sf, sd, si, sb, ss;
    OK(tsdb_series_create(db, "dup.f32", TSDB_FLOAT32, NULL, &sf));
    OK(tsdb_series_create(db, "dup.f64", TSDB_FLOAT64, NULL, &sd));
    OK(tsdb_series_create(db, "dup.i64", TSDB_INT64, NULL, &si));
    OK(tsdb_series_create(db, "dup.bool", TSDB_BOOL, NULL, &sb));
    OK(tsdb_series_create(db, "dup.state", TSDB_STATE, NULL, &ss));
    uint32_t fl = 99;
    OK(tsdb_series_flags(db, sf, &fl));
    CHECK(fl == 0);

    const int64_t T = 1700000000000LL;
    /* Unsorted batch with multiple duplicates at T and T+1000 */
    int64_t t1[] = {T + 1000, T, T, T + 1000, T};
    double d1[] = {10.0, 1.0, 2.0, 20.0, 3.0};
    tsdb_values cv1 = {TSDB_FLOAT64, d1, NULL};
    OK(tsdb_insert_series_values(db, sd, t1, &cv1, 5));

    /* Check insertion order in memtable (ASC and DESC) */
    val_buf got = {0};
    OK(tsdb_query_values(db, sd, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 5);
    if (got.n == 5) {
        CHECK(got.ts[0] == T && got.f64[0] == 1.0);
        CHECK(got.ts[1] == T && got.f64[1] == 2.0);
        CHECK(got.ts[2] == T && got.f64[2] == 3.0);
        CHECK(got.ts[3] == T + 1000 && got.f64[3] == 10.0);
        CHECK(got.ts[4] == T + 1000 && got.f64[4] == 20.0);
    }
    vb_free(&got);

    tsdb_query_opts desc_lim = {.order = TSDB_DESC, .limit = 4};
    OK(tsdb_query_values(db, sd, INT64_MIN, INT64_MAX, &desc_lim, vb_cb, &got));
    CHECK(got.n == 4);
    if (got.n == 4) {
        CHECK(got.ts[0] == T + 1000 && got.f64[0] == 20.0);
        CHECK(got.ts[1] == T + 1000 && got.f64[1] == 10.0);
        CHECK(got.ts[2] == T && got.f64[2] == 3.0);
        CHECK(got.ts[3] == T && got.f64[3] == 2.0);
    }
    vb_free(&got);

    /* Flush to part 1, then insert a second overlapping part at the exact same timestamps */
    OK(tsdb_flush(db));
    int64_t t2[] = {T, T + 1000};
    double d2[] = {4.0, 30.0};
    tsdb_values cv2 = {TSDB_FLOAT64, d2, NULL};
    OK(tsdb_insert_series_values(db, sd, t2, &cv2, 2));
    OK(tsdb_flush(db));

    /* Additive aggregates over overlapping parts without tombstones: exact count/sum/min/max and zero rows decoded! */
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    tsdb_query_stats qs;
    OK(tsdb_query_agg(db, sd, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    tsdb_last_query_stats(&qs);
    CHECK(nb == 1 && bk[0].count == 7 && fabs(bk[0].sum - 70.0) < 1e-9 && bk[0].min == 1.0 && bk[0].max == 30.0);
    CHECK(qs.rows_decoded == 0 && qs.granules_from_stats == 2);
    free(bk);

    tsdb_spread_bucket *sbk = NULL;
    size_t nsb = 0;
    OK(tsdb_query_spread(db, sd, INT64_MIN, INT64_MAX, 0, NULL, &sbk, &nsb));
    tsdb_last_query_stats(&qs);
    CHECK(nsb == 1 && sbk[0].b.count == 7 && fabs(sbk[0].b.sum - 70.0) < 1e-9);
    CHECK(qs.rows_decoded == 0);
    free(sbk);

    /* Optimize merges both overlapping parts while preserving insertion order */
    OK(tsdb_optimize(db));
    OK(tsdb_query_values(db, sd, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 7);
    if (got.n == 7) {
        double want[] = {1.0, 2.0, 3.0, 4.0, 10.0, 20.0, 30.0};
        for (size_t i = 0; i < 7; i++)
            CHECK(got.f64[i] == want[i]);
    }
    vb_free(&got);

    /* Tombstone deletes earlier rows at T, newer write at T survives */
    OK(tsdb_delete_range(db, sd, T, T + 1));
    double d3 = 99.0;
    tsdb_values cv3 = {TSDB_FLOAT64, &d3, NULL};
    OK(tsdb_insert_series_values(db, sd, &T, &cv3, 1));
    OK(tsdb_query_values(db, sd, T, T + 1, NULL, vb_cb, &got));
    CHECK(got.n == 1 && got.f64[0] == 99.0);
    vb_free(&got);
    OK(tsdb_optimize(db));
    OK(tsdb_query_values(db, sd, T, T + 1, NULL, vb_cb, &got));
    CHECK(got.n == 1 && got.f64[0] == 99.0);
    vb_free(&got);

    /* > granule_rows (64) identical timestamps spanning 4 granules + LTTB shared-boundary cluster */
    enum { N_SAME = 200 };
    int64_t t_same[N_SAME];
    float v_same[N_SAME];
    for (int i = 0; i < N_SAME; i++) {
        t_same[i] = T + 5000;
        v_same[i] = (float)(i + 1);
    }
    OK(tsdb_insert_series(db, sf, t_same, v_same, N_SAME));
    OK(tsdb_flush(db));
    OK(tsdb_query_values(db, sf, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == N_SAME);
    if (got.n == N_SAME) {
        for (int i = 0; i < N_SAME; i++)
            CHECK(got.ts[i] == T + 5000 && got.f64[i] == (double)(i + 1));
    }
    vb_free(&got);
    size_t lttb_n = 0;
    OK(tsdb_query_lttb(db, sf, INT64_MIN, INT64_MAX, 50, count_lttb_cb, &lttb_n));
    CHECK(lttb_n == 50);

    /* tsdb_latest on dup-allowing series: trailing null at T does NOT hide earlier non-null at T */
    tsdb_sid sl;
    OK(tsdb_series_create(db, "dup.latest", TSDB_FLOAT64, NULL, &sl));
    int64_t lt[] = {T - 1000, T, T, T + 1000, T + 1000};
    double lv[] = {5.0, 42.0, 0.0, 0.0, 0.0};
    uint8_t lvalid = 0x03; /* bits 0 (5.0 at T-1000) and 1 (42.0 at T) valid; 2,3,4 null */
    tsdb_values lcol = {TSDB_FLOAT64, lv, &lvalid};
    OK(tsdb_insert_series_values(db, sl, lt, &lcol, 5));
    for (int phase = 0; phase < 3; phase++) {
        if (phase == 1)
            OK(tsdb_flush(db));
        if (phase == 2) {
            OK(tsdb_close(db));
            OK(tsdb_open(dir, &o, &db));
            OK(tsdb_series_lookup(db, "dup.latest", &sl));
        }
        tsdb_latest_result r;
        /* end = T + 1: trailing null at T does NOT hide 42.0 at T when with_nulls = 0 */
        tsdb_latest_opts o0 = {.end = T + 1, .with_nulls = 0};
        OK(tsdb_latest(db, &sl, 1, &o0, &r));
        CHECK(r.kind == TSDB_LATEST_VALUE && r.ts == T && r.v.f64 == 42.0);
        /* with_nulls = 1 returns the trailing null at T */
        tsdb_latest_opts o1 = {.end = T + 1, .with_nulls = 1};
        OK(tsdb_latest(db, &sl, 1, &o1, &r));
        CHECK(r.kind == TSDB_LATEST_NULL && r.ts == T);
        /* end = TSDB_TS_MAX: all rows at T+1000 are null, so with_nulls = 0 searches < T+1000 and finds 42.0 at T */
        tsdb_latest_opts o2 = {.end = TSDB_TS_MAX, .with_nulls = 0};
        OK(tsdb_latest(db, &sl, 1, &o2, &r));
        CHECK(r.kind == TSDB_LATEST_VALUE && r.ts == T && r.v.f64 == 42.0);
        tsdb_latest_opts o3 = {.end = TSDB_TS_MAX, .with_nulls = 1};
        OK(tsdb_latest(db, &sl, 1, &o3, &r));
        CHECK(r.kind == TSDB_LATEST_NULL && r.ts == T + 1000);
    }

    /* TWA with dt == 0 segments including +/-inf must NOT produce NaN */
    tsdb_sid stwa;
    OK(tsdb_series_create(db, "dup.twa", TSDB_FLOAT64, NULL, &stwa));
    int64_t twt[] = {T, T, T + 1000, T + 1000, T + 2000};
    double twv[] = {INFINITY, 10.0, -INFINITY, 20.0, 30.0};
    tsdb_values twcol = {TSDB_FLOAT64, twv, NULL};
    OK(tsdb_insert_series_values(db, stwa, twt, &twcol, 5));
    OK(tsdb_flush(db));
    for (int m = 0; m < 2; m++) {
        tsdb_twa_opts to = {.method = m};
        tsdb_twa_bucket *tb = NULL;
        size_t ntb = 0;
        OK(tsdb_query_twa(db, stwa, T, T + 3000, 0, &to, &tb, &ntb));
        CHECK(ntb == 1 && !isnan(tb[0].area) && !isnan(tb[0].twa) && tb[0].covered_ms == 2000);
        free(tb);
    }

    /* Persist flags == 0 across reopen */
    OK(tsdb_series_lookup(db, "dup.f32", &sf));
    OK(tsdb_series_flags(db, sf, &fl));
    CHECK(fl == 0);
    OK(tsdb_close(db));
    rm_rf(dir);
    printf("  1. duplicate-by-default timestamps: ok\n");
}

/* ------------------------------------------------------------------ 2. opt-in TSDB_SERIES_UNIQUE_TS */

static void test_unique_ts_engine(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/v012-uniq-%d", base, (int)getpid());
    rm_rf(dir);
    tsdb_options o = base_opts();
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));

    tsdb_sid u, again;
    OK(tsdb_series_create_ex(db, "uniq.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &u));
    uint32_t fl = 0;
    OK(tsdb_series_flags(db, u, &fl));
    CHECK(fl == TSDB_SERIES_UNIQUE_TS);

    /* Immutability and flag validation */
    CHECK(tsdb_series_create_ex(db, "uniq.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &again) == 0 && again == u);
    CHECK(tsdb_series_create_ex(db, "uniq.f64", TSDB_FLOAT64, NULL, 0, &again) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create(db, "uniq.f64", TSDB_FLOAT64, NULL, &again) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_ex(db, "uniq.f64", TSDB_INT64, NULL, TSDB_SERIES_UNIQUE_TS, &again) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_ex(db, "bad.flags", TSDB_FLOAT64, NULL, 2u, &again) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_ex(db, "bad.counter", TSDB_COUNTER, NULL, TSDB_SERIES_UNIQUE_TS, &again) ==
          TSDB_ERR_INVALID);

    const int64_t T = 1700000000000LL;
    /* LWW across single batch, memtable, overlapping parts, merge, and latest */
    int64_t t1[] = {T, T, T + 1000};
    double v1[] = {1.0, 2.0, 3.0};
    tsdb_values c1 = {TSDB_FLOAT64, v1, NULL};
    OK(tsdb_insert_series_values(db, u, t1, &c1, 3));
    OK(tsdb_flush(db));
    double v2 = 9.0;
    tsdb_values c2 = {TSDB_FLOAT64, &v2, NULL};
    OK(tsdb_insert_series_values(db, u, &T, &c2, 1));
    val_buf got = {0};
    OK(tsdb_query_values(db, u, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 2 && got.f64[0] == 9.0 && got.f64[1] == 3.0);
    vb_free(&got);

    /* Trailing null at T+1000 DOES hide 3.0 at T+1000 for UNIQUE_TS */
    int64_t tn = T + 1000;
    double vn = 0.0;
    uint8_t valid0 = 0;
    tsdb_values cn = {TSDB_FLOAT64, &vn, &valid0};
    OK(tsdb_insert_series_values(db, u, &tn, &cn, 1));
    tsdb_latest_result r;
    tsdb_latest_opts o0 = {.end = TSDB_TS_MAX, .with_nulls = 0};
    OK(tsdb_latest(db, &u, 1, &o0, &r));
    CHECK(r.kind == TSDB_LATEST_VALUE && r.ts == T && r.v.f64 == 9.0);

    OK(tsdb_optimize(db));
    OK(tsdb_close(db));
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "uniq.f64", &again));
    OK(tsdb_series_flags(db, again, &fl));
    CHECK(fl == TSDB_SERIES_UNIQUE_TS);
    CHECK(tsdb_series_create(db, "uniq.f64", TSDB_FLOAT64, NULL, &again) == TSDB_ERR_INVALID);
    OK(tsdb_latest(db, &again, 1, &o0, &r));
    CHECK(r.kind == TSDB_LATEST_VALUE && r.ts == T && r.v.f64 == 9.0);
    OK(tsdb_close(db));
    rm_rf(dir);
    printf("  2. opt-in TSDB_SERIES_UNIQUE_TS: ok\n");
}

/* ------------------------------------------------------------------ 3. TSDB_COUNTER */

static void test_counter_engine(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/v012-ctr-%d", base, (int)getpid());
    rm_rf(dir);
    tsdb_options o = base_opts();
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));

    tsdb_sid c, i64, empty;
    OK(tsdb_series_create(db, "req.count", TSDB_COUNTER, NULL, &c));
    OK(tsdb_series_create(db, "plain.i64", TSDB_INT64, NULL, &i64));
    OK(tsdb_series_create(db, "req.empty", TSDB_COUNTER, NULL, &empty));

    tsdb_type ty;
    OK(tsdb_series_type(db, c, &ty));
    CHECK(ty == TSDB_COUNTER);

    /* Wrong-type rejection & INT64_MIN rejection */
    int64_t total = 999;
    CHECK(tsdb_counter_add(db, i64, 1000, 1) == TSDB_ERR_INVALID);
    CHECK(tsdb_counter_total(db, i64, INT64_MIN, INT64_MAX, &total) == TSDB_ERR_INVALID);
    CHECK(tsdb_counter_add(db, c, 1000, INT64_MIN) == TSDB_ERR_INVALID);
    int64_t bad_t[2] = {1000, 2000}, bad_d[2] = {1, INT64_MIN};
    CHECK(tsdb_counter_add_batch(db, c, bad_t, bad_d, 2) == TSDB_ERR_INVALID);
    OK(tsdb_counter_total(db, empty, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 0);

    const int64_t T = 1700000000000LL;
    /* Same-ms coalescing in memtable */
    OK(tsdb_counter_add(db, c, T, 10));
    OK(tsdb_counter_add(db, c, T, 25));
    OK(tsdb_counter_add(db, c, T, -5));
    int64_t bt[] = {T + 1000, T, T + 1000, T + 2000};
    int64_t bd[] = {7, 3, 8, 100};
    OK(tsdb_counter_add_batch(db, c, bt, bd, 4));
    /* Expected: T -> 33, T+1000 -> 15, T+2000 -> 100 (total = 148) */
    val_buf got = {0};
    OK(tsdb_query_values(db, c, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 3 && got.i64[0] == 33 && got.i64[1] == 15 && got.i64[2] == 100);
    vb_free(&got);
    OK(tsdb_counter_total(db, c, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 148);

    /* Flush to part 1, then large direct insert (> wal_max_batch_rows = 128) overlapping T and T+1000 */
    OK(tsdb_flush(db));
    enum { NL = 200 };
    int64_t lt[NL], ld[NL];
    for (int i = 0; i < NL; i++) {
        lt[i] = T + (i % 2) * 1000; /* 100 rows at T (+1 each), 100 rows at T+1000 (+2 each) */
        ld[i] = (i % 2) ? 2 : 1;
    }
    OK(tsdb_counter_add_batch(db, c, lt, ld, NL));
    /* Expected across overlapping parts: T -> 133, T+1000 -> 215, T+2000 -> 100 (total = 448) */
    OK(tsdb_query_values(db, c, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 3 && got.i64[0] == 133 && got.i64[1] == 215 && got.i64[2] == 100);
    vb_free(&got);
    OK(tsdb_counter_total(db, c, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 448);
    OK(tsdb_counter_total(db, c, T, T + 2000, &total));
    CHECK(total == 348);

    /* Fast range agg / spread / twa / lttb / latest on counter */
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    OK(tsdb_query_agg(db, c, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 3 && bk[0].sum == 448.0 && bk[0].min == 100.0 && bk[0].max == 215.0);
    free(bk);

    tsdb_latest_result lr;
    OK(tsdb_latest(db, &c, 1, NULL, &lr));
    CHECK(lr.kind == TSDB_LATEST_VALUE && lr.ts == T + 2000 && lr.v.i64 == 100);
    tsdb_latest_opts lo = {.end = T + 1001};
    OK(tsdb_latest(db, &c, 1, &lo, &lr));
    CHECK(lr.kind == TSDB_LATEST_VALUE && lr.ts == T + 1000 && lr.v.i64 == 215);

    /* Optimize merges overlapping parts by summing same-ms deltas */
    OK(tsdb_optimize(db));
    OK(tsdb_query_values(db, c, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 3 && got.i64[0] == 133 && got.i64[1] == 215 && got.i64[2] == 100);
    vb_free(&got);

    /* Null semantics: null + 5 = 5, 5 + null = 5, null + null = null */
    tsdb_sid cn;
    OK(tsdb_series_create(db, "req.nulls", TSDB_COUNTER, NULL, &cn));
    int64_t nt[] = {T, T, T + 1000, T + 1000, T + 2000, T + 2000};
    int64_t nv[] = {0, 5, 7, 0, 0, 0};
    uint8_t nvalid = 0x06; /* idx 1 (5) and idx 2 (7) valid; 0,3,4,5 null */
    tsdb_values ncol = {TSDB_COUNTER, nv, &nvalid};
    OK(tsdb_insert_series_values(db, cn, nt, &ncol, 6));
    OK(tsdb_flush(db));
    OK(tsdb_query_values(db, cn, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 3);
    if (got.n == 3) {
        CHECK(!got.nul[0] && got.i64[0] == 5);
        CHECK(!got.nul[1] && got.i64[1] == 7);
        CHECK(got.nul[2]);
    }
    vb_free(&got);

    /* Signed 64-bit saturating clamping to [INT64_MIN + 1, INT64_MAX] */
    tsdb_sid cs;
    OK(tsdb_series_create(db, "req.sat", TSDB_COUNTER, NULL, &cs));
    OK(tsdb_counter_add(db, cs, T, INT64_MAX - 5));
    OK(tsdb_counter_add(db, cs, T, 100));
    OK(tsdb_counter_add(db, cs, T + 1000, INT64_MIN + 10));
    OK(tsdb_counter_add(db, cs, T + 1000, -100));
    OK(tsdb_flush(db));
    OK(tsdb_query_values(db, cs, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 2 && !got.nul[0] && got.i64[0] == INT64_MAX && !got.nul[1] && got.i64[1] == INT64_MIN + 1);
    vb_free(&got);

    /* WAL crash recovery on counter: fork child, write to WAL, _exit(0), reopen in parent */
    OK(tsdb_close(db));
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        tsdb *cdb = NULL;
        tsdb_sid cid = 0;
        if (tsdb_open(dir, &o, &cdb) != 0 || tsdb_series_lookup(cdb, "req.count", &cid) != 0)
            _exit(2);
        if (tsdb_counter_add(cdb, cid, T, 10) != 0 || tsdb_counter_add(cdb, cid, T, 20) != 0 ||
            tsdb_counter_add(cdb, cid, T + 3000, 50) != 0 || tsdb_commit(cdb) != 0)
            _exit(3);
        _exit(0); /* crash without close */
    }
    int wst = 0;
    waitpid(pid, &wst, 0);
    CHECK(WIFEXITED(wst) && WEXITSTATUS(wst) == 0);

    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "req.count", &c));
    OK(tsdb_query_values(db, c, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 4 && got.i64[0] == 163 && got.i64[1] == 215 && got.i64[2] == 100 && got.i64[3] == 50);
    vb_free(&got);
    OK(tsdb_counter_total(db, c, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 528);
    OK(tsdb_close(db));
    rm_rf(dir);
    printf("  3. TSDB_COUNTER coalescing, clamping, nulls, WAL crash recovery: ok\n");
}

/* ------------------------------------------------------------------ 4. session-seq dedup + replica + snapshot */

static int v012_ship(void *ctx, eng *db, const char *file, const char *mname, uint64_t size)
{
    (void)ctx;
    (void)db;
    (void)file;
    (void)mname;
    (void)size;
    return 0;
}

static int v012_wait(void *ctx, eng *db, uint64_t last)
{
    (void)ctx;
    (void)db;
    (void)last;
    return 0;
}

static void v012_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                       uint64_t last)
{
    (void)ctx;
    (void)seq;
    (void)off;
    (void)buf;
    (void)len;
    (void)first;
    eng_leader_commit(db, last);
}

static const struct jr_ops v012_jr_ops = {.ship = v012_ship, .wait = v012_wait, .bytes = v012_bytes};

static void test_idemp_engine_and_replica(const char *base)
{
    /* 4a. Unit test sess_tab sliding 64-seq bitmap, LRU eviction, and SESSIONS file save/load */
    char dir[512];
    snprintf(dir, sizeof dir, "%s/v012-sess-%d", base, (int)getpid());
    rm_rf(dir);
    CHECK(mkdir(dir, 0755) == 0);
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    CHECK(dfd >= 0);

    struct sess_tab *st = sess_tab_new(4);
    CHECK(st != NULL);
    uint8_t s1[16] = {1}, s2[16] = {2}, s3[16] = {3}, s4[16] = {4}, s5[16] = {5};
    CHECK(!sess_tab_seen(st, s1, 10));
    sess_tab_record(st, s1, 10);
    CHECK(sess_tab_seen(st, s1, 10));
    CHECK(!sess_tab_seen(st, s1, 12));
    sess_tab_record(st, s1, 12);
    CHECK(sess_tab_seen(st, s1, 12));
    CHECK(!sess_tab_seen(st, s1, 11)); /* out-of-order seq inside 64-seq window */
    sess_tab_record(st, s1, 11);
    CHECK(sess_tab_seen(st, s1, 11));
    sess_tab_record(st, s1, 100);
    CHECK(sess_tab_seen(st, s1, 100));
    CHECK(sess_tab_seen(st, s1, 10)); /* seq <= last_seq - 64 treated as already committed */
    CHECK(!sess_tab_seen(st, s1, 99));

    /* Save & reload SESSIONS */
    OK(sess_tab_save(st, dfd, false));
    struct sess_tab *st2 = sess_tab_new(4);
    OK(sess_tab_load(st2, dfd));
    CHECK(sess_tab_seen(st2, s1, 100));
    CHECK(sess_tab_seen(st2, s1, 10));
    CHECK(!sess_tab_seen(st2, s1, 99));
    sess_tab_free(st2);

    /* LRU eviction past cap (4): s1 is touched by a new write, s2 is oldest and gets evicted when s5 arrives */
    sess_tab_record(st, s2, 1);
    sess_tab_record(st, s3, 1);
    sess_tab_record(st, s4, 1);
    sess_tab_record(st, s1, 101); /* bumps s1 to MRU */
    sess_tab_record(st, s5, 1);   /* evicts s2 */
    CHECK(!sess_tab_seen(st, s2, 1));
    CHECK(sess_tab_seen(st, s1, 101));
    CHECK(sess_tab_seen(st, s5, 1));
    sess_tab_free(st);
    close(dfd);
    rm_rf(dir);

    /* 4b. Engine-level idempotency across WAL crash + flush + large write + SESSIONS persistence */
    snprintf(dir, sizeof dir, "%s/v012-idemp-eng-%d", base, (int)getpid());
    rm_rf(dir);
    tsdb_options o = base_opts();
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    tsdb_sid ctr, dup;
    OK(tsdb_series_create(db, "id.ctr", TSDB_COUNTER, NULL, &ctr));
    OK(tsdb_series_create(db, "id.dup", TSDB_FLOAT64, NULL, &dup));

    tsdb_write_idemp idemp = {.seq = 1};
    memcpy(idemp.session, s1, 16);
    const int64_t T = 1700000000000LL;
    /* Small WAL write + retry */
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add(db, ctr, T, 7));
    OK(tsdb_counter_add(db, ctr, T, 7)); /* duplicate (s1, 1) -> no-op */
    tsdb_set_write_idemp(NULL);

    int64_t total = 0;
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 7);

    /* Large direct-part write (> wal_max_batch_rows = 128) + retry */
    enum { NL = 200 };
    int64_t lt[NL], ld[NL];
    for (int i = 0; i < NL; i++) {
        lt[i] = T + i * 1000;
        ld[i] = 2;
    }
    idemp.seq = 2;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add_batch(db, ctr, lt, ld, NL));
    OK(tsdb_counter_add_batch(db, ctr, lt, ld, NL)); /* duplicate (s1, 2) -> no-op */
    tsdb_set_write_idemp(NULL);
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 7 + 2 * NL);

    /* Reopen and retry both (s1, 1) and (s1, 2): SESSIONS persisted them! */
    OK(tsdb_close(db));
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "id.ctr", &ctr));
    idemp.seq = 1;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add(db, ctr, T, 7));
    idemp.seq = 2;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add_batch(db, ctr, lt, ld, NL));
    tsdb_set_write_idemp(NULL);
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 7 + 2 * NL);
    OK(tsdb_close(db));

    /* 4c. WAL crash recovery of (session, seq) in WAL_COL_SESSION (fork + _exit without close/flush) */
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        tsdb *cdb = NULL;
        tsdb_sid cid = 0;
        if (tsdb_open(dir, &o, &cdb) != 0 || tsdb_series_lookup(cdb, "id.ctr", &cid) != 0)
            _exit(2);
        tsdb_write_idemp w = {.seq = 3};
        memcpy(w.session, s1, 16);
        tsdb_set_write_idemp(&w);
        if (tsdb_counter_add(cdb, cid, T, 11) != 0 || tsdb_commit(cdb) != 0)
            _exit(3);
        _exit(0);
    }
    int wst = 0;
    waitpid(pid, &wst, 0);
    CHECK(WIFEXITED(wst) && WEXITSTATUS(wst) == 0);
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "id.ctr", &ctr));
    idemp.seq = 3;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add(db, ctr, T, 11)); /* must be deduped after WAL replay! */
    tsdb_set_write_idemp(NULL);
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 7 + 2 * NL + 11);
    OK(tsdb_close(db));
    rm_rf(dir);

    /* 4d. Replicated volume + snapshot SNAP_SESSIONS failover: promoted follower deduplicates leader's (session, seq) */
    char ldir[512], fdir[512], sroot[512], sstage[560];
    snprintf(ldir, sizeof ldir, "%s/v012-rep-L-%d", base, (int)getpid());
    snprintf(fdir, sizeof fdir, "%s/v012-rep-F-%d", base, (int)getpid());
    snprintf(sroot, sizeof sroot, "%s/v012-rep-S-%d", base, (int)getpid());
    snprintf(sstage, sizeof sstage, "%s/v0.snap", sroot);
    meta_cluster_open_allow(false);
    rm_rf(ldir);
    rm_rf(fdir);
    rm_rf(sroot);
    CHECK(mkdir(sroot, 0755) == 0);
    tsdb_options ro = base_opts();
    ro.wal_sync_ms = 0;
    for (int d = 0; d < 2; d++) {
        const char *dd = d ? fdir : ldir;
        eng *tmp = NULL;
        OK(eng_open(dd, &ro, &tmp));
        OK(eng_close(tmp));
        char mp[560];
        snprintf(mp, sizeof mp, "%s/META", dd);
        FILE *mf = fopen(mp, "a");
        CHECK(mf != NULL);
        if (mf) {
            fprintf(mf, "requires=cluster,replica\n");
            fclose(mf);
        }
    }

    meta_cluster_open_allow(true);
    eng *L = NULL, *F = NULL;
    OK(eng_open_leader(ldir, &ro, &L));
    OK(eng_leader_attach(L, &v012_jr_ops));
    OK(eng_open_replica(fdir, &ro, 0, &F));

    uint32_t lctr = 0;
    OK(eng_series_ex(L, "rep.ctr", TSDB_COUNTER, 0, &lctr));
    tsdb_write_idemp rid = {.seq = 42};
    memcpy(rid.session, s3, 16);
    int64_t rts = T, rval = 19;
    tsdb_set_write_idemp(&rid);
    OK(eng_insert_series(L, TSDB_COUNTER, lctr, &rts, &rval, 1));
    tsdb_set_write_idemp(NULL);

    /* Replicate WAL records from L to F */
    uint64_t from = 1;
    for (;;) {
        uint8_t *rbuf = NULL;
        uint64_t seq = 0, off = 0, last = 0;
        size_t got_len = 0;
        OK(replica_read(L, from, &rbuf, &got_len, 65536, &seq, &off, &last));
        if (got_len == 0) {
            free(rbuf);
            break;
        }
        OK(replica_append(F, seq, off, rbuf, got_len));
        free(rbuf);
        from = last + 1;
    }
    OK(replica_sync(F));
    uint64_t hend = replica_durable_end(F);
    CHECK(hend > 0);
    OK(replica_apply(F, hend));
    OK(eng_flush(L));

    /* Take a snapshot of L (including SNAP_SESSIONS) and install into sroot/v0 */
    struct snap_info si = {0};
    struct snap_epoch se = {.epoch = 1, .first = 1};
    si.hist = &se;
    si.nhist = 1;
    OK(snap_make(L, "snap_v012", &si));
    struct snap_man sm = {0};
    OK(snap_man_read(si.path, &sm));
    bool saw_sessions = false;
    for (size_t i = 0; i < sm.nfiles; i++)
        if (sm.files[i].kind == SNAP_SESSIONS)
            saw_sessions = true;
    CHECK(saw_sessions);
    snap_man_free(&sm);
    CHECK(rename(si.path, sstage) == 0);
    struct snap_ident sid_id = {.node = 1, .incarnation = 1, .rid = 1};
    sid_id.volume_uuid[0] = 0x11;
    sid_id.cluster_uuid[0] = 0x22;
    OK(snap_install(sroot, 0, sstage, &sid_id, NULL));

    /* Close F and L, reopen F and snapshot-installed sroot/v0 as leaders, retry (s3, 42): MUST be deduped! */
    OK(eng_close(F));
    OK(eng_close(L));

    char v0dir[600];
    snprintf(v0dir, sizeof v0dir, "%s/v0", sroot);
    const char *promoted[2] = {fdir, v0dir};
    for (int k = 0; k < 2; k++) {
        eng *P = NULL;
        OK(eng_open_leader(promoted[k], &ro, &P));
        OK(eng_leader_attach(P, &v012_jr_ops));
        tsdb_set_write_idemp(&rid);
        OK(eng_insert_series(P, TSDB_COUNTER, lctr, &rts, &rval, 1));
        tsdb_set_write_idemp(NULL);
        CHECK(sess_tab_seen(P->sess, s3, 42));
        OK(eng_close(P));
        /* Verify via public tsdb_open(read_only) that the counter total is still exactly 19 (not 38)! */
        tsdb_options ro2 = base_opts();
        ro2.read_only = 1;
        tsdb *rodb = NULL;
        OK(tsdb_open(promoted[k], &ro2, &rodb));
        tsdb_sid psid = 0;
        OK(tsdb_series_lookup(rodb, "rep.ctr", &psid));
        int64_t ptot = 0;
        OK(tsdb_counter_total(rodb, psid, INT64_MIN, INT64_MAX, &ptot));
        CHECK(ptot == 19);
        OK(tsdb_close(rodb));
    }

    meta_cluster_open_allow(false);
    rm_rf(ldir);
    rm_rf(fdir);
    rm_rf(sroot);
    printf("  4. session-seq dedup (bitmap, LRU, WAL crash, replica + SNAP_SESSIONS failover): ok\n");
}

/* ------------------------------------------------------------------ 4b. review regressions */

typedef struct {
    struct sess_tab *st;
    int dirfd;
    int tid;
    int errs;
} save_stress_arg;

static void *save_stress_worker(void *arg)
{
    save_stress_arg *a = arg;
    for (int i = 1; i <= 50; i++) {
        uint8_t s[16] = {0};
        s[0] = (uint8_t)(a->tid + 1);
        s[1] = (uint8_t)i;
        sess_tab_record(a->st, s, (uint64_t)i);
        if (sess_tab_save(a->st, a->dirfd, false) != 0)
            a->errs++;
    }
    return NULL;
}

typedef struct {
    eng *db;
    uint8_t session[16];
    pthread_mutex_t *mu;
    pthread_cond_t *cv;
    int *entered;
    int *released_first;
    int *saw_after_release;
    int *shared_ctr;
    int iters;
} sess_guard_arg;

static void sess_wait_cb(void *ctx, int delta)
{
    int64_t *st = ctx; /* st[0]: net balance, st[1]: max observed */
    int64_t cur = __atomic_add_fetch(&st[0], (int64_t)delta, __ATOMIC_SEQ_CST);
    int64_t prev = __atomic_load_n(&st[1], __ATOMIC_SEQ_CST);
    while (cur > prev && !__atomic_compare_exchange_n(&st[1], &prev, cur, false, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
        ;
}

static void *sess_guard_distinct_worker(void *arg)
{
    sess_guard_arg *a = arg;
    struct sess_guard sg;
    sess_tab_lock_session(a->db, a->session, &sg);
    pthread_mutex_lock(a->mu);
    *a->entered = 1;
    pthread_cond_broadcast(a->cv);
    pthread_mutex_unlock(a->mu);
    sess_tab_unlock_session(a->db->sess, &sg);
    return NULL;
}

static void *sess_guard_same_worker(void *arg)
{
    sess_guard_arg *a = arg;
    struct sess_guard sg;
    sess_tab_lock_session(a->db, a->session, &sg);
    pthread_mutex_lock(a->mu);
    *a->saw_after_release = *a->released_first;
    *a->entered = 1;
    pthread_cond_broadcast(a->cv);
    pthread_mutex_unlock(a->mu);
    sess_tab_unlock_session(a->db->sess, &sg);
    return NULL;
}

static void *sess_guard_race_worker(void *arg)
{
    sess_guard_arg *a = arg;
    for (int i = 0; i < a->iters; i++) {
        struct sess_guard sg;
        sess_tab_lock_session(a->db, a->session, &sg);
        /* Non-atomic read-modify-write must be strictly serialized by sess_guard */
        int v = *a->shared_ctr;
        *a->shared_ctr = v + 1;
        sess_tab_unlock_session(a->db->sess, &sg);
    }
    return NULL;
}

static void test_review_regressions(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/v012-reg-%d", base, (int)getpid());
    rm_rf(dir);

    /* R1 (MUST-FIX #1): internal mt_flush before a failing large write must NOT consume (session, seq) */
    tsdb_options o = base_opts();
    o.wal_max_batch_rows = 16;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    tsdb_sid ctr;
    OK(tsdb_series_create_ex(db, "reg.ctr", TSDB_COUNTER, NULL, 0, &ctr));
    const int64_t T = 1700000000000LL;
    /* Put 1 row in active memtable so the next large write triggers lw_enter -> mt_flush(db) */
    OK(tsdb_counter_add(db, ctr, T, 5));

    uint8_t s1[16] = {0x91, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    tsdb_write_idemp idemp = {.seq = 100};
    memcpy(idemp.session, s1, 16);

    /* Large batch (20 >= wal_max_batch_rows=16) containing an invalid TS_UNREACHABLE (INT64_MAX) timestamp:
     * lw_enter triggers mt_flush(db) while cur_write_idemp is set, then insert_rows fails with TSDB_ERR_INVALID. */
    int64_t bad_ts[20], bad_d[20];
    for (int i = 0; i < 20; i++) {
        bad_ts[i] = T + (i + 1) * 1000;
        bad_d[i] = 1;
    }
    bad_ts[19] = TS_UNREACHABLE;
    tsdb_set_write_idemp(&idemp);
    CHECK(tsdb_counter_add_batch(db, ctr, bad_ts, bad_d, 20) == TSDB_ERR_INVALID);
    /* Retry with the SAME (s1, seq=100) and valid timestamps: must NOT be falsely deduped! */
    bad_ts[19] = T + 20 * 1000;
    OK(tsdb_counter_add_batch(db, ctr, bad_ts, bad_d, 20));
    /* Second retry after success: MUST be deduped! */
    OK(tsdb_counter_add_batch(db, ctr, bad_ts, bad_d, 20));
    tsdb_set_write_idemp(NULL);

    int64_t total = 0;
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 25);

    /* R2 (MUST-FIX #4): idempotent batch >= wal_rec_max_rows routes to insert_rows and persists session */
    uint32_t old_rmax = atomic_exchange(&wal_rec_max_rows, 4);
    int64_t ts10[10], d10[10];
    for (int i = 0; i < 10; i++) {
        ts10[i] = T + 100000 + i * 1000;
        d10[i] = 2;
    }
    idemp.seq = 101;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add_batch(db, ctr, ts10, d10, 10));
    tsdb_set_write_idemp(NULL);
    atomic_store(&wal_rec_max_rows, old_rmax);
    OK(tsdb_close(db));

    /* R3 (SHOULD-FIX): leftover SESSIONS.tmp.<pid>.<n> swept at open, user file untouched */
    char stale[560], keep[560];
    snprintf(stale, sizeof stale, "%s/SESSIONS.tmp.99999.1", dir);
    snprintf(keep, sizeof keep, "%s/SESSIONS.tmp.notes", dir);
    FILE *f1 = fopen(stale, "wb");
    CHECK(f1 != NULL);
    if (f1)
        fclose(f1);
    FILE *f2 = fopen(keep, "wb");
    CHECK(f2 != NULL);
    if (f2)
        fclose(f2);

    OK(tsdb_open(dir, &o, &db));
    CHECK(access(stale, F_OK) != 0);
    CHECK(access(keep, F_OK) == 0);
    OK(tsdb_series_lookup(db, "reg.ctr", &ctr));
    idemp.seq = 101;
    tsdb_set_write_idemp(&idemp);
    OK(tsdb_counter_add_batch(db, ctr, ts10, d10, 10)); /* must be deduped after reopen! */
    tsdb_set_write_idemp(NULL);
    OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 45);
    OK(tsdb_close(db));
    rm_rf(dir);

    /* R4 (MUST-FIX #2): concurrent sess_tab_save across threads never drops entries or corrupts SESSIONS */
    char sdir[512];
    snprintf(sdir, sizeof sdir, "%s/v012-ssave-%d", base, (int)getpid());
    rm_rf(sdir);
    CHECK(mkdir(sdir, 0755) == 0);
    int dfd = open(sdir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(dfd >= 0);
    struct sess_tab *st = sess_tab_new(TSDB_SESSION_TAB_MAX);
    CHECK(st != NULL);
    pthread_t th[4];
    save_stress_arg args[4];
    for (int t = 0; t < 4; t++) {
        args[t] = (save_stress_arg){.st = st, .dirfd = dfd, .tid = t, .errs = 0};
        CHECK(pthread_create(&th[t], NULL, save_stress_worker, &args[t]) == 0);
    }
    for (int t = 0; t < 4; t++) {
        pthread_join(th[t], NULL);
        CHECK(args[t].errs == 0);
    }
    OK(sess_tab_save(st, dfd, false));
    sess_tab_free(st);
    struct sess_tab *st2 = sess_tab_new(TSDB_SESSION_TAB_MAX);
    OK(sess_tab_load(st2, dfd));
    for (int t = 0; t < 4; t++) {
        for (int i = 1; i <= 50; i++) {
            uint8_t s[16] = {0};
            s[0] = (uint8_t)(t + 1);
            s[1] = (uint8_t)i;
            CHECK(sess_tab_seen(st2, s, (uint64_t)i));
        }
    }
    sess_tab_free(st2);
    close(dfd);
    rm_rf(sdir);

    /* R5 (wal_relog): relogging un-flushed memtable rows must replace old un-flushed WAL segments so
     * dup-allowing series do not duplicate rows and TSDB_COUNTER series do not double-count deltas. */
    char rdir[512];
    snprintf(rdir, sizeof rdir, "%s/v012-relog-%d", base, (int)getpid());
    rm_rf(rdir);
    eng *edb = NULL;
    tsdb_options eo = base_opts();
    eo.wal_sync_ms = 0;
    OK(eng_open(rdir, &eo, &edb));
    uint32_t s_dup = 0, s_ctr = 0;
    OK(eng_series_ex(edb, "relog.dup", TSDB_FLOAT64, 0, &s_dup));
    OK(eng_series_ex(edb, "relog.ctr", TSDB_COUNTER, 0, &s_ctr));
    int64_t rts[3] = {T, T, T + 1000};
    double rdv[3] = {1.5, 2.5, 3.5};
    int64_t rcv[3] = {10, 20, 30};
    OK(eng_insert_series(edb, TSDB_FLOAT64, s_dup, rts, rdv, 3));
    OK(eng_insert_series(edb, TSDB_COUNTER, s_ctr, rts, rcv, 3));
    uint64_t relogged = 0;
    OK(wal_relog(edb, rdir, &relogged));
    CHECK(relogged == 5); /* 3 dup rows + 2 coalesced counter rows */
    /* Simulate outage halt without flushing edb; reopen fresh and verify exact counts/totals */
    pthread_mutex_t rmu = PTHREAD_MUTEX_INITIALIZER;
    char **kept = NULL;
    size_t nkept = 0, capkept = 0;
    OK(eng_retire(edb, &rmu, &kept, &nkept, &capkept));
    for (size_t i = 0; i < nkept; i++)
        free(kept[i]);
    free(kept);
    pthread_mutex_destroy(&rmu);
    tsdb *rdb = NULL;
    OK(tsdb_open(rdir, &eo, &rdb));
    tsdb_sid rdup = 0, rctr = 0;
    OK(tsdb_series_lookup(rdb, "relog.dup", &rdup));
    OK(tsdb_series_lookup(rdb, "relog.ctr", &rctr));
    val_buf rvb = {0};
    OK(tsdb_query_values(rdb, rdup, INT64_MIN, INT64_MAX, NULL, vb_cb, &rvb));
    CHECK(rvb.n == 3);
    vb_free(&rvb);
    int64_t rtot = 0;
    OK(tsdb_counter_total(rdb, rctr, INT64_MIN, INT64_MAX, &rtot));
    CHECK(rtot == 60);
    OK(tsdb_close(rdb));
    rm_rf(rdir);

    /* R6 (oracle settle divergence): multi-threaded agg/spread over overlapping TS_MODE_DUP granules must fold
     * interior buckets in the exact same work order as single-threaded (bit-for-bit identical sums and variances). */
    char qdir[512];
    snprintf(qdir, sizeof qdir, "%s/v012-dup-mt-agg-%d", base, (int)getpid());
    rm_rf(qdir);
    tsdb_options qo = base_opts();
    qo.query_threads = 4;
    qo.granule_rows = 32;
    tsdb *qdb = NULL;
    OK(tsdb_open(qdir, &qo, &qdb));
    tsdb_sid qf64, qf32;
    OK(tsdb_series_create(qdb, "mt.f64", TSDB_FLOAT64, NULL, &qf64));
    OK(tsdb_series_create(qdb, "mt.f32", TSDB_FLOAT32, NULL, &qf32));
    /* Bucket size = 10000 ms; bucket 2 is [20000, 30000):
     *   part 0 (w=0): [10000, 25000] -> bucket 2 is an EDGE bucket (1e16)
     *   part 1 (w=1): [11000, 26000] -> bucket 2 is an EDGE bucket (-1e16)
     *   part 2 (w=2): [12000, 35000] spanning buckets 1, 2, 3 -> bucket 2 is an INTERIOR bucket (1.0)
     * Work order (0, 1, 2) gives (1e16 + -1e16) + 1.0 = 1.0; folding interior w=2 before edges gives 0.0! */
    int64_t pt0[] = {10000, 25000};
    double pv0[] = {5.0, 1e16};
    tsdb_values pc0 = {TSDB_FLOAT64, pv0, NULL};
    OK(tsdb_insert_series_values(qdb, qf64, pt0, &pc0, 2));
    OK(tsdb_flush(qdb));
    int64_t pt1[] = {11000, 26000};
    double pv1[] = {6.0, -1e16};
    tsdb_values pc1 = {TSDB_FLOAT64, pv1, NULL};
    OK(tsdb_insert_series_values(qdb, qf64, pt1, &pc1, 2));
    OK(tsdb_flush(qdb));
    int64_t pt2[] = {12000, 22000, 35000};
    double pv2[] = {7.0, 1.0, 8.0};
    tsdb_values pc2 = {TSDB_FLOAT64, pv2, NULL};
    OK(tsdb_insert_series_values(qdb, qf64, pt2, &pc2, 3));
    OK(tsdb_flush(qdb));

    /* Also exercise 4 overlapping float32 parts spanning 6 buckets (multi-threaded interior-bucket spread coverage). */
    for (int p = 0; p < 4; p++) {
        int64_t ft[12];
        float fv[12];
        for (int i = 0; i < 12; i++) {
            ft[i] = 10000 + (int64_t)i * 5000 + p * 100;
            fv[i] = (float)((p + 1) * 37.25 + (double)i * (p % 2 ? -19.75 : 13.5));
        }
        OK(tsdb_insert_series(qdb, qf32, ft, fv, 12));
        OK(tsdb_flush(qdb));
    }

    uint64_t saved_qrpt = query_rows_per_thread;
    query_rows_per_thread = UINT64_MAX;
    tsdb_bucket *ref_agg = NULL;
    size_t n_ref_agg = 0;
    OK(tsdb_query_agg(qdb, qf64, 0, 50000, 10000, &ref_agg, &n_ref_agg));
    CHECK(n_ref_agg == 3 && ref_agg[1].start == 20000 && ref_agg[1].sum == 1.0);
    tsdb_spread_bucket *ref_sp64 = NULL, *ref_sp32 = NULL;
    size_t n_ref_sp64 = 0, n_ref_sp32 = 0;
    OK(tsdb_query_spread(qdb, qf64, 0, 50000, 10000, NULL, &ref_sp64, &n_ref_sp64));
    OK(tsdb_query_spread(qdb, qf32, 0, 100000, 10000, NULL, &ref_sp32, &n_ref_sp32));
    CHECK(n_ref_sp64 == 3 && n_ref_sp32 == 6);

    query_rows_per_thread = 1;
    for (int rep = 0; rep < 20; rep++) {
        tsdb_bucket *mt_agg = NULL;
        size_t n_mt_agg = 0;
        OK(tsdb_query_agg(qdb, qf64, 0, 50000, 10000, &mt_agg, &n_mt_agg));
        CHECK(n_mt_agg == n_ref_agg && memcmp(mt_agg, ref_agg, n_ref_agg * sizeof *ref_agg) == 0);
        free(mt_agg);

        tsdb_spread_bucket *mt_sp64 = NULL, *mt_sp32 = NULL;
        size_t n_mt_sp64 = 0, n_mt_sp32 = 0;
        OK(tsdb_query_spread(qdb, qf64, 0, 50000, 10000, NULL, &mt_sp64, &n_mt_sp64));
        CHECK(n_mt_sp64 == n_ref_sp64 && memcmp(mt_sp64, ref_sp64, n_ref_sp64 * sizeof *ref_sp64) == 0);
        free(mt_sp64);

        OK(tsdb_query_spread(qdb, qf32, 0, 100000, 10000, NULL, &mt_sp32, &n_mt_sp32));
        CHECK(n_mt_sp32 == n_ref_sp32 && memcmp(mt_sp32, ref_sp32, n_ref_sp32 * sizeof *ref_sp32) == 0);
        free(mt_sp32);
    }
    query_rows_per_thread = saved_qrpt;
    free(ref_agg);
    free(ref_sp64);
    free(ref_sp32);
    OK(tsdb_close(qdb));
    rm_rf(qdir);

    /* R7 (sess_guard): per-session in-flight serialization blocks same-session callers while distinct sessions
     * proceed concurrently without blocking, and reports balanced wait_fn (+1/-1) callbacks. */
    char gdir[512];
    snprintf(gdir, sizeof gdir, "%s/v012-sguard-%d", base, (int)getpid());
    rm_rf(gdir);
    eng *gdb = NULL;
    OK(eng_open(gdir, &eo, &gdb));
    int64_t wait_stats[2] = {0, 0}; /* [0]=net balance, [1]=peak */
    pthread_mutex_lock(&gdb->buf_lock);
    gdb->wait_fn = sess_wait_cb;
    gdb->wait_ctx = wait_stats;
    pthread_mutex_unlock(&gdb->buf_lock);

    uint8_t sa[16] = {0xa1, 1, 2, 3}, sb[16] = {0xb2, 4, 5, 6};
    pthread_mutex_t gmu = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t gcv = PTHREAD_COND_INITIALIZER;
    int b_entered = 0, a2_entered = 0, a_released = 0, a2_saw_released = 0;

    struct sess_guard ga;
    sess_tab_lock_session(gdb, sa, &ga);

    /* Distinct session B must acquire & release immediately while A is still held. */
    sess_guard_arg arg_b = {.db = gdb, .mu = &gmu, .cv = &gcv, .entered = &b_entered};
    memcpy(arg_b.session, sb, 16);
    pthread_t th_b;
    CHECK(pthread_create(&th_b, NULL, sess_guard_distinct_worker, &arg_b) == 0);
    CHECK(pthread_join(th_b, NULL) == 0);
    CHECK(b_entered == 1);
    CHECK(__atomic_load_n(&wait_stats[1], __ATOMIC_SEQ_CST) == 0); /* no wait triggered for distinct session */

    /* Same session A2 must block until A releases, triggering wait_fn > 0 while blocked. */
    sess_guard_arg arg_a2 = {.db = gdb,
                             .mu = &gmu,
                             .cv = &gcv,
                             .entered = &a2_entered,
                             .released_first = &a_released,
                             .saw_after_release = &a2_saw_released};
    memcpy(arg_a2.session, sa, 16);
    pthread_t th_a2;
    CHECK(pthread_create(&th_a2, NULL, sess_guard_same_worker, &arg_a2) == 0);
    /* Wait until A2 registers both wait_fn(+1) increments (holder + waiter) before releasing A, so peak >= 2 is deterministic. */
    for (int spins = 0; spins < 5000 && __atomic_load_n(&wait_stats[0], __ATOMIC_SEQ_CST) < 2; spins++)
        usleep(1000);
    CHECK(__atomic_load_n(&wait_stats[0], __ATOMIC_SEQ_CST) >= 2);
    pthread_mutex_lock(&gmu);
    CHECK(a2_entered == 0);
    a_released = 1;
    pthread_mutex_unlock(&gmu);
    sess_tab_unlock_session(gdb->sess, &ga);
    CHECK(pthread_join(th_a2, NULL) == 0);
    CHECK(a2_entered == 1 && a2_saw_released == 1);
    CHECK(__atomic_load_n(&wait_stats[0], __ATOMIC_SEQ_CST) == 0); /* wait_fn +1/-1 fully balanced */
    CHECK(__atomic_load_n(&wait_stats[1], __ATOMIC_SEQ_CST) >= 2); /* both waiter and holder counted */

    /* Multi-thread same-session contention stress: non-atomic counter must reach exact 4 * 500 = 2000. */
    int shared_ctr = 0;
    pthread_t rth[4];
    sess_guard_arg rarg[4];
    for (int t = 0; t < 4; t++) {
        rarg[t] = (sess_guard_arg){.db = gdb, .shared_ctr = &shared_ctr, .iters = 500};
        memcpy(rarg[t].session, sa, 16);
        CHECK(pthread_create(&rth[t], NULL, sess_guard_race_worker, &rarg[t]) == 0);
    }
    for (int t = 0; t < 4; t++)
        CHECK(pthread_join(rth[t], NULL) == 0);
    CHECK(shared_ctr == 2000);
    CHECK(__atomic_load_n(&wait_stats[0], __ATOMIC_SEQ_CST) == 0);

    pthread_cond_destroy(&gcv);
    pthread_mutex_destroy(&gmu);
    OK(eng_close(gdb));
    rm_rf(gdir);
    printf("  4b. review regressions (flush TLS leak, wal_rec_max_rows route, tmp sweep, concurrent save, wal_relog, "
           "dup mt agg/spread, sess_guard): ok\n");
}

/* ------------------------------------------------------------------ 4c. crashfs SESSIONS fail-stop & power-loss */

static int run_crashfs_child(const char *mode, const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    o.wal_sync_ms = 0;
    o.wal_max_batch_rows = 64;
    o.buffer_rows = 4096;

    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 10;
    tsdb_sid ctr = 0;
    if (tsdb_series_create_ex(db, "cf.ctr", TSDB_COUNTER, NULL, 0, &ctr) != 0)
        return 11;

    uint8_t s[16] = {0xcf, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    tsdb_write_idemp id = {.seq = 1};
    memcpy(id.session, s, 16);
    const int64_t T = 1700000000000LL;

    if (strcmp(mode, "eio") == 0) {
        /* Synced idempotent write -> flush triggers wal_unlink_upto -> sess_tab_save_eng hits EIO on SESSIONS.tmp.* */
        tsdb_set_write_idemp(&id);
        int rc = tsdb_counter_add(db, ctr, T, 42);
        tsdb_set_write_idemp(NULL);
        if (rc != 0)
            return 12;
        /* Flush must fail-stop engine when SESSIONS save fails and NOT unlink WAL segment */
        (void)tsdb_flush(db);
        /* Subsequent write must be refused because the engine fail-stopped */
        id.seq = 2;
        tsdb_set_write_idemp(&id);
        int rc2 = tsdb_counter_add(db, ctr, T + 1000, 10);
        tsdb_set_write_idemp(NULL);
        if (rc2 == 0)
            return 13;
        _exit(0);
    }
    if (strcmp(mode, "power") == 0) {
        /* Synced idempotent write + synced flush (persisting SESSIONS) -> sudden power loss on next op */
        tsdb_set_write_idemp(&id);
        int rc = tsdb_counter_add(db, ctr, T, 77);
        tsdb_set_write_idemp(NULL);
        if (rc != 0)
            return 20;
        if (tsdb_flush(db) != 0)
            return 21;
        /* Request crashfs power loss and trigger next tracked write -> child exits 99 dropping unsynced state */
        kill(getpid(), SIGUSR2);
        id.seq = 2;
        tsdb_set_write_idemp(&id);
        (void)tsdb_counter_add(db, ctr, T + 1000, 99);
        tsdb_set_write_idemp(NULL);
        _exit(22);
    }
    return 99;
}

static void test_sessions_crashfs(const char *self, const char *base)
{
    const char *shim = getenv("CRASHFS_SO");
    if (!shim || !*shim)
        shim = "build/libcrashfs.so";
    if (access(shim, R_OK) != 0) {
        printf("  4c. crashfs SESSIONS tests: SKIPPED (no %s)\n", shim);
        return;
    }
#if defined(__SANITIZE_ADDRESS__)
    (void)self;
    (void)base;
    printf("  4c. crashfs SESSIONS tests: SKIPPED (under ASan)\n");
    return;
#else
    char abs_shim[PATH_MAX];
    if (!realpath(shim, abs_shim)) {
        printf("  4c. crashfs SESSIONS tests: SKIPPED (realpath %s failed)\n", shim);
        return;
    }
    /* A. EIO on SESSIONS.tmp.* write: engine fail-stops, keeps WAL, reopen recovers session & deduplicates retry */
    {
        char dir[512], mark[560];
        snprintf(dir, sizeof dir, "%s/v012-cfeio-%d", base, (int)getpid());
        snprintf(mark, sizeof mark, "%s/v012-cfeio-mark-%d", base, (int)getpid());
        rm_rf(dir);
        unlink(mark);
        CHECK(mkdir(dir, 0755) == 0);
        pid_t pid = fork();
        if (pid == 0) {
            setenv("LD_PRELOAD", abs_shim, 1);
            setenv("CRASHFS_ROOT", dir, 1);
            setenv("CRASHFS_MODE", "eio", 1);
            setenv("CRASHFS_PROB", "1", 1);
            setenv("CRASHFS_WARMUP", "0", 1);
            setenv("CRASHFS_EIO_ONLY", "SESSIONS.tmp.", 1);
            setenv("CRASHFS_EIO_ON", "write", 1);
            setenv("CRASHFS_MARK", mark, 1);
            execl(self, self, "--crashfs-child", "eio", dir, (char *)NULL);
            _exit(127);
        }
        int st = 0;
        waitpid(pid, &st, 0);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        CHECK(access(mark, F_OK) == 0); /* prove crashfs actually injected EIO on SESSIONS.tmp.* */

        tsdb_options o = base_opts();
        tsdb *db = NULL;
        OK(tsdb_open(dir, &o, &db));
        tsdb_sid ctr = 0;
        OK(tsdb_series_lookup(db, "cf.ctr", &ctr));
        uint8_t s[16] = {0xcf, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
        tsdb_write_idemp id = {.seq = 1};
        memcpy(id.session, s, 16);
        tsdb_set_write_idemp(&id);
        OK(tsdb_counter_add(db, ctr, 1700000000000LL, 42)); /* MUST be deduped after WAL recovery! */
        tsdb_set_write_idemp(NULL);
        int64_t tot = 0;
        OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &tot));
        CHECK(tot == 42);
        OK(tsdb_close(db));
        rm_rf(dir);
        unlink(mark);
    }

    /* B. Power loss right after synced write + flush: SESSIONS survives power cut and deduplicates retry */
    {
        char dir[512];
        snprintf(dir, sizeof dir, "%s/v012-cfpow-%d", base, (int)getpid());
        rm_rf(dir);
        CHECK(mkdir(dir, 0755) == 0);
        pid_t pid = fork();
        if (pid == 0) {
            setenv("LD_PRELOAD", abs_shim, 1);
            setenv("CRASHFS_ROOT", dir, 1);
            setenv("CRASHFS_PROB", "0", 1);
            execl(self, self, "--crashfs-child", "power", dir, (char *)NULL);
            _exit(127);
        }
        int st = 0;
        waitpid(pid, &st, 0);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 99); /* crashfs power-loss exit */

        tsdb_options o = base_opts();
        tsdb *db = NULL;
        OK(tsdb_open(dir, &o, &db));
        tsdb_sid ctr = 0;
        OK(tsdb_series_lookup(db, "cf.ctr", &ctr));
        uint8_t s[16] = {0xcf, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
        tsdb_write_idemp id = {.seq = 1};
        memcpy(id.session, s, 16);
        tsdb_set_write_idemp(&id);
        OK(tsdb_counter_add(db, ctr, 1700000000000LL, 77)); /* MUST be deduped from durable SESSIONS! */
        /* seq 2 crashed before wal_commit fsync: must NOT be falsely deduped! */
        id.seq = 2;
        OK(tsdb_counter_add(db, ctr, 1700000001000LL, 99));
        tsdb_set_write_idemp(NULL);
        int64_t tot = 0;
        OK(tsdb_counter_total(db, ctr, INT64_MIN, INT64_MAX, &tot));
        CHECK(tot == 77 + 99);
        OK(tsdb_close(db));
        rm_rf(dir);
    }
    printf("  4c. crashfs SESSIONS fail-stop EIO & power-loss durability: ok\n");
#endif
}

/* ------------------------------------------------------------------ 5. wire protocol 16, C client, CLI, dump */

static bool raw_read_all(int fd, void *buf, size_t n)
{
    uint8_t *p = buf;
    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r <= 0) {
            if (r < 0 && errno == EINTR)
                continue;
            return false;
        }
        p += r;
        n -= (size_t)r;
    }
    return true;
}

static int raw_connect_port(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static bool raw_send_frame(int fd, uint32_t rid, uint8_t op, const void *body, uint32_t blen)
{
    uint8_t h[9];
    uint32_t flen = 5 + blen;
    memcpy(h, &flen, 4);
    memcpy(h + 4, &rid, 4);
    h[8] = op;
    if (write(fd, h, 9) != 9)
        return false;
    if (blen && write(fd, body, blen) != (ssize_t)blen)
        return false;
    return true;
}

static int32_t raw_recv_frame(int fd, uint32_t *rid_out)
{
    uint8_t h[13];
    if (!raw_read_all(fd, h, 13))
        return INT32_MIN;
    uint32_t flen = 0, rid = 0;
    int32_t st = 0;
    memcpy(&flen, h, 4);
    memcpy(&rid, h + 4, 4);
    memcpy(&st, h + 9, 4);
    if (rid_out)
        *rid_out = rid;
    size_t rem = flen >= 9 ? flen - 9 : 0;
    uint8_t sink[256];
    while (rem > 0) {
        size_t chunk = rem < sizeof sink ? rem : sizeof sink;
        if (!raw_read_all(fd, sink, chunk))
            return INT32_MIN;
        rem -= chunk;
    }
    return st;
}

/* tsdbd on a port the kernel picks (--port 0 --port-file: AGENTS.md "Ports"; a port found free and released can be taken
 * by another run's server, whose answers this test would then read), stopped by itself once this test is gone
 * (--exit-with-parent). th_await checks that the port file names this child and that the child holds the port. */
static pid_t spawn_tsdbd(const char *dbdir, int *port)
{
    const char *bin = getenv("TSDBD");
    if (!bin || !*bin)
        bin = "build/tsdbd";
    const char *io = getenv("TSDBD_IO");
    if (!io || !*io)
        io = "epoll";
    char pf[PATH_MAX + 64], follow[64];
    th_portfile(pf, sizeof pf, dbdir);
    th_follow_me(follow, sizeof follow);
    pid_t pid = fork();
    if (pid == 0) {
        execl(bin, bin, "--no-config", "--dir", dbdir, "--listen", "127.0.0.1", "--port", "0", "--port-file", pf,
              follow, "--no-auth", "--io", io, "--workers", "2", "--wal-max-batch-rows", "64", "--no-fsync",
              (char *)NULL);
        _exit(127);
    }
    *port = pid > 0 ? th_await(pf, pid, 30000) : TH_BAD;
    unlink(pf);
    if (*port <= 0) {
        fputs(th_why, stderr);
        if (*port != TH_EXITED && pid > 0) { /* TH_EXITED: th_await reaped it already */
            kill(pid, SIGKILL);
            waitpid(pid, NULL, 0);
        }
        return -1;
    }
    return pid;
}

static void stop_tsdbd(pid_t pid)
{
    th_stop(pid, 20000, NULL);
}

static void test_wire_client_cli_dump(const char *base)
{
    char dbdir[512], expdir[512], dumpfile[560];
    snprintf(dbdir, sizeof dbdir, "%s/v012-srv-%d", base, (int)getpid());
    snprintf(expdir, sizeof expdir, "%s/v012-imp-%d", base, (int)getpid());
    snprintf(dumpfile, sizeof dumpfile, "%s/v012-%d.dump", base, (int)getpid());
    rm_rf(dbdir);
    rm_rf(expdir);
    unlink(dumpfile);

    int port = 0;
    pid_t srv = spawn_tsdbd(dbdir, &port);
    CHECK(srv > 0 && port > 0);

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    /* AGENTS.md "Ports": ask after the connect whether OUR server LISTENS on that port now (another run's server may have
     * taken it, whose answers this test would read) */
    CHECK(th_owns_port(srv, port));
    CHECK(tsdbc_server_version(c) == TSDB_PROTOCOL_VERSION);

    /* 5a. SERIES_CREATE_EX, SERIES_FLAGS, SERIES_LIST (prefix + cursor pagination) */
    tsdb_sid s_dup, s_uniq, s_ctr, s_other;
    OK(tsdbc_series_create_ex(c, "app/dup", TSDB_FLOAT64, NULL, 0, &s_dup));
    OK(tsdbc_series_create_ex(c, "app/uniq", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s_uniq));
    OK(tsdbc_series_create_ex(c, "app/ctr", TSDB_COUNTER, NULL, 0, &s_ctr));
    OK(tsdbc_series_create_ex(c, "sys/mem", TSDB_INT64, NULL, 0, &s_other));

    uint32_t fl = 99;
    OK(tsdbc_series_flags(c, s_dup, &fl));
    CHECK(fl == 0);
    OK(tsdbc_series_flags(c, s_uniq, &fl));
    CHECK(fl == TSDB_SERIES_UNIQUE_TS);
    CHECK(tsdbc_series_create_ex(c, "app/uniq", TSDB_FLOAT64, NULL, 0, &s_other) == TSDB_ERR_INVALID);
    CHECK(tsdbc_series_create_ex(c, "app/bad", TSDB_COUNTER, NULL, TSDB_SERIES_UNIQUE_TS, &s_other) ==
          TSDB_ERR_INVALID);

    /* Paginate app/ with limit = 2 */
    tsdbc_series_entry *ents = NULL;
    size_t nents = 0, total_app = 0;
    uint64_t cursor = 0;
    int pages = 0;
    do {
        OK(tsdbc_series_list(c, "app/", 2, cursor, &ents, &nents, &cursor));
        for (size_t i = 0; i < nents; i++) {
            CHECK(strncmp(ents[i].name, "app/", 4) == 0);
            if (strcmp(ents[i].name, "app/uniq") == 0)
                CHECK(ents[i].flags == TSDB_SERIES_UNIQUE_TS && ents[i].type == TSDB_FLOAT64);
            if (strcmp(ents[i].name, "app/ctr") == 0)
                CHECK(ents[i].flags == 0 && ents[i].type == TSDB_COUNTER);
        }
        total_app += nents;
        tsdbc_series_list_free(ents, nents);
        pages++;
    } while (cursor != 0 && pages < 10);
    CHECK(total_app == 3 && pages >= 2 && cursor == 0);

    /* 5b. TSDB_COUNTER helpers over wire */
    const int64_t T = 1700000000000LL;
    OK(tsdbc_counter_add(c, s_ctr, T, 10));
    int64_t cbt[3] = {T, T + 1000, T};
    int64_t cbd[3] = {5, 20, 3};
    OK(tsdbc_counter_add_batch(c, s_ctr, cbt, cbd, 3));
    int64_t total = 0;
    OK(tsdbc_counter_total(c, s_ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 38);

    /* 5c. Raw wire HELLO session validation + TSDB_IDEMP retries on dup & counter + reconnect */
    {
        /* All-zero session rejected */
        int zfd = raw_connect_port(port);
        CHECK(zfd >= 0);
        uint8_t zhello[20] = {0};
        uint32_t ver = TSDB_PROTOCOL_VERSION;
        memcpy(zhello, &ver, 4);
        CHECK(raw_send_frame(zfd, 1, TSDB_OP_HELLO, zhello, sizeof zhello));
        CHECK(raw_recv_frame(zfd, NULL) == TSDB_ERR_INVALID);
        close(zfd);
    }
    uint8_t raw_sess[16] = {0xaa, 0xbb, 0xcc, 0xdd, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    for (int conn_pass = 0; conn_pass < 2; conn_pass++) {
        int fd = raw_connect_port(port);
        CHECK(fd >= 0);
        uint8_t hello[20];
        uint32_t ver = TSDB_PROTOCOL_VERSION;
        memcpy(hello, &ver, 4);
        memcpy(hello + 4, raw_sess, 16);
        CHECK(raw_send_frame(fd, 1, TSDB_OP_HELLO, hello, sizeof hello));
        CHECK(raw_recv_frame(fd, NULL) == 0);

        /* Small INSERT_VALUES with TSDB_IDEMP (seq = 1, attempt = conn_pass) on TSDB_COUNTER */
        uint8_t p[TSDB_VALUES_HEADER + TSDB_IDEMP_HEADER + 16] = {0};
        uint32_t n1 = 1, att = (uint32_t)conn_pass;
        uint64_t seq1 = 1;
        int64_t ts1 = T + 2000, v1 = 100;
        memcpy(p, &n1, 4);
        p[4] = TSDB_COUNTER;
        p[5] = TSDB_IDEMP;
        memcpy(p + 8, &s_ctr, 8);
        memcpy(p + 16, &seq1, 8);
        memcpy(p + 24, &att, 4);
        memcpy(p + 32, &ts1, 8);
        memcpy(p + 40, &v1, 8);
        CHECK(raw_send_frame(fd, 2, TSDB_OP_INSERT_VALUES, p, sizeof p));
        CHECK(raw_recv_frame(fd, NULL) == 0);
        /* Immediate retry on same connection (attempt + 1) */
        att++;
        memcpy(p + 24, &att, 4);
        CHECK(raw_send_frame(fd, 3, TSDB_OP_INSERT_VALUES, p, sizeof p));
        CHECK(raw_recv_frame(fd, NULL) == 0);

        /* Large INSERT_VALUES (> wal_max_batch_rows = 64) with TSDB_IDEMP (seq = 2) on dup-allowing series */
        enum { NLG = 80 };
        size_t lglen = TSDB_VALUES_HEADER + TSDB_IDEMP_HEADER + NLG * 16;
        uint8_t *lg = calloc(1, lglen);
        uint32_t nlg = NLG;
        uint64_t seq2 = 2;
        uint32_t att2 = (uint32_t)conn_pass;
        memcpy(lg, &nlg, 4);
        lg[4] = TSDB_FLOAT64;
        lg[5] = TSDB_IDEMP;
        memcpy(lg + 8, &s_dup, 8);
        memcpy(lg + 16, &seq2, 8);
        memcpy(lg + 24, &att2, 4);
        for (int i = 0; i < NLG; i++) {
            int64_t t = T;
            double dv = (double)(i + 1);
            memcpy(lg + 32 + (size_t)i * 8, &t, 8);
            memcpy(lg + 32 + NLG * 8 + (size_t)i * 8, &dv, 8);
        }
        CHECK(raw_send_frame(fd, 4, TSDB_OP_INSERT_VALUES, lg, (uint32_t)lglen));
        CHECK(raw_recv_frame(fd, NULL) == 0);
        free(lg);

        /* DELETE_RANGE (40B with TSDB_IDEMP, seq = 3) on empty range and REPLACE_RANGE (seq = 4) */
        uint8_t del[40] = {0};
        uint64_t seq3 = 3;
        int64_t d0 = T + 90000, d1 = T + 91000;
        memcpy(del, &s_dup, 8);
        memcpy(del + 8, &d0, 8);
        memcpy(del + 16, &d1, 8);
        memcpy(del + 24, &seq3, 8);
        memcpy(del + 32, &att2, 4);
        CHECK(raw_send_frame(fd, 5, TSDB_OP_DELETE_RANGE, del, sizeof del));
        CHECK(raw_recv_frame(fd, NULL) == 0);

        uint8_t rep[TSDB_REPLACE_HEADER + TSDB_IDEMP_HEADER + 16] = {0};
        uint64_t seq4 = 4;
        int64_t r0 = T + 50000, r1 = T + 51000, rts = T + 50000;
        double rv = 77.5;
        memcpy(rep, &n1, 4);
        rep[4] = TSDB_FLOAT64;
        rep[5] = TSDB_IDEMP;
        memcpy(rep + 8, &s_dup, 8);
        memcpy(rep + 16, &r0, 8);
        memcpy(rep + 24, &r1, 8);
        memcpy(rep + 32, &seq4, 8);
        memcpy(rep + 40, &att2, 4);
        memcpy(rep + 48, &rts, 8);
        memcpy(rep + 56, &rv, 8);
        CHECK(raw_send_frame(fd, 6, TSDB_OP_REPLACE_RANGE, rep, sizeof rep));
        CHECK(raw_recv_frame(fd, NULL) == 0);
        close(fd);
    }

    /* Counter must have 38 + 100 = 138 (NOT 38 + 400!) */
    OK(tsdbc_counter_total(c, s_ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 138);
    /* Dup series must have 80 + 1 = 81 rows (NOT 162!) */
    val_buf got = {0};
    OK(tsdbc_query_values(c, s_dup, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 81);
    vb_free(&got);

    tsdbc_close(c);
    stop_tsdbd(srv);

    /* 5d. CLI create --unique-ts, --type counter, and export/import round-trip */
    const char *cli = getenv("TSDB_CLI");
    if (!cli || !*cli)
        cli = "build/tsdb";
    char cmd[4096];
    snprintf(cmd, sizeof cmd,
             "'%s' '%s' create cli/uniq --type float64 --unique-ts >/dev/null && "
             "'%s' '%s' create cli/ctr --type counter >/dev/null && "
             "'%s' '%s' export -o '%s' >/dev/null 2>&1 && "
             "'%s' '%s' import '%s' >/dev/null 2>&1",
             cli, dbdir, cli, dbdir, cli, dbdir, dumpfile, cli, expdir, dumpfile);
    CHECK(system(cmd) == 0);

    /* Verify imported DB preserved dup timestamps, UNIQUE_TS flags, and TSDB_COUNTER type & total */
    tsdb *imp = NULL;
    tsdb_options io;
    tsdb_options_init(&io);
    io.read_only = 1;
    OK(tsdb_open(expdir, &io, &imp));
    tsdb_sid is_dup, is_uniq, is_ctr, is_cuniq, is_cctr;
    OK(tsdb_series_lookup(imp, "app/dup", &is_dup));
    OK(tsdb_series_lookup(imp, "app/uniq", &is_uniq));
    OK(tsdb_series_lookup(imp, "app/ctr", &is_ctr));
    OK(tsdb_series_lookup(imp, "cli/uniq", &is_cuniq));
    OK(tsdb_series_lookup(imp, "cli/ctr", &is_cctr));

    OK(tsdb_series_flags(imp, is_dup, &fl));
    CHECK(fl == 0);
    OK(tsdb_series_flags(imp, is_uniq, &fl));
    CHECK(fl == TSDB_SERIES_UNIQUE_TS);
    OK(tsdb_series_flags(imp, is_cuniq, &fl));
    CHECK(fl == TSDB_SERIES_UNIQUE_TS);
    tsdb_type ty;
    OK(tsdb_series_type(imp, is_ctr, &ty));
    CHECK(ty == TSDB_COUNTER);
    OK(tsdb_series_type(imp, is_cctr, &ty));
    CHECK(ty == TSDB_COUNTER);
    OK(tsdb_counter_total(imp, is_ctr, INT64_MIN, INT64_MAX, &total));
    CHECK(total == 138);
    OK(tsdb_query_values(imp, is_dup, INT64_MIN, INT64_MAX, NULL, vb_cb, &got));
    CHECK(got.n == 81);
    vb_free(&got);
    OK(tsdb_close(imp));

    rm_rf(dbdir);
    rm_rf(expdir);
    unlink(dumpfile);
    printf("  5. wire protocol 16, C client, TSDB_IDEMP retries/reconnects, CLI & export/import: ok\n");
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    if (argc == 4 && strcmp(argv[1], "--crashfs-child") == 0)
        return run_crashfs_child(argv[2], argv[3]);
    const char *base = argc > 1 ? argv[1] : "/tmp";
    printf("test_v012\n");
    test_dup_ts_engine(base);
    test_unique_ts_engine(base);
    test_counter_engine(base);
    test_idemp_engine_and_replica(base);
    test_review_regressions(base);
    test_sessions_crashfs(argv[0], base);
    test_wire_client_cli_dump(base);
    if (failures) {
        fprintf(stderr, "test_v012: FAILED (%d checks)\n", failures);
        return 1;
    }
    printf("test_v012: ok\n");
    return 0;
}
