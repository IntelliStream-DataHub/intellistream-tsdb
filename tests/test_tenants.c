/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tenants, hot lists and residency (docs/design-stats.md steps 3 and 4; src/stats_tenant.c, src/stats_hot.c).
 *
 * The oracle: a tenant's numbers are the sums of its series' per-series numbers (tsdb_series_stats, itself checked
 * against decoded rows and part files in test_stats), with the tenant of each name found by this test's own
 * longest-prefix match. It is compared after every way the part list changes (flush, merge, delete, replace,
 * retention, drop_before, a reopen) and after every change of the tenant list (a prefix added, removed, a series
 * moved between tenants), against a database opened fresh with the same list. Totals must also add up to the
 * volumes' own totals (nothing unattributed, nothing counted twice) and never wrap.
 *
 * The approximate numbers are checked against bounds: the hot-reads list against exact counts of a Zipf stream (every
 * series above W / k plus its sampling noise is listed, every estimate is within its error and the noise), a round
 * robin over eight series is sampled evenly, the writes list is exact below 256 series, bytes per row lists each
 * series once, HyperLogLog is within 10% on 20,000 series, ingest equals the rows inserted while merges run, and
 * residency drops after posix_fadvise(DONTNEED) and rises with a query (skipped where mincore does not tell).
 *
 *   test_tenants [scratch dir]
 *   test_tenants --map-bench N [scratch dir]   the tenant map's memory with N series created across tenants
 */
#include "internal.h"
#include "stats_priv.h"
#include "tsdb.h"

#include <dirent.h>
#include "watchdog.h"
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)
#define OK(expr)                                                                        \
    do {                                                                                \
        int rc_ = (expr);                                                               \
        if (rc_ != 0) {                                                                 \
            fprintf(stderr, "%s:%d: %s returned %d\n", __FILE__, __LINE__, #expr, rc_); \
            exit(1);                                                                    \
        }                                                                               \
    } while (0)

static int rm_one(const char *p, const struct stat *sb, int flag, struct FTW *ftw)
{
    (void)sb, (void)flag, (void)ftw;
    return remove(p);
}
static void rm_rf(const char *dir) { nftw(dir, rm_one, 16, FTW_DEPTH | FTW_PHYS); }

#define DAY 86400000ll
#define T0 1704067200000ll /* 2024-01-01 UTC */

static tsdb_options base_opts(void)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0; /* the test decides when a merge happens */
    o.query_threads = 1;
    o.granule_rows = 64;
    o.wal_max_batch_rows = 1000; /* a batch of more rows goes straight to parts */
    o.stats = 1;
    o.stats_sweep_mb_s = -1;
    o.stats_recompute_s = 3600; /* only a settle counts a stale partition again: the test decides when */
    return o;
}

static void put_rows(tsdb *db, tsdb_sid id, int type, int64_t t0, int64_t step, size_t k0, size_t n)
{
    int64_t *ts = malloc(n * sizeof *ts);
    uint8_t *v = calloc(n, 8);
    uint8_t *valid = calloc((n + 7) / 8, 1);
    for (size_t i = 0; i < n; i++) {
        size_t k = k0 + i;
        ts[i] = t0 + (int64_t)k * step;
        if (k % 7 != 3)
            valid[i >> 3] |= (uint8_t)(1u << (i & 7));
        switch (type) {
        case TSDB_FLOAT32: ((float *)v)[i] = (float)(k % 1000) * 0.25f; break;
        case TSDB_FLOAT64: ((double *)v)[i] = (double)(k % 1000) * 0.125; break;
        case TSDB_INT64: ((int64_t *)v)[i] = (int64_t)(k / 3); break;
        case TSDB_BOOL: v[i] = (uint8_t)((k / 5) & 1); break;
        default: ((uint32_t *)v)[i] = 1 + (uint32_t)((k / 50) % 3); break;
        }
    }
    tsdb_values col = {(tsdb_type)type, v, valid};
    OK(tsdb_insert_series_values(db, id, ts, &col, n));
    free(ts);
    free(v);
    free(valid);
}

typedef struct ser {
    tsdb_sid id;
    char name[48];
    int type;
} ser;

/* the longest prefix of name in pf[0..np): its index, or -1 */
static int longest(const char *const *pf, size_t np, const char *name)
{
    int best = -1;
    for (size_t i = 0; i < np; i++)
        if (strncmp(name, pf[i], strlen(pf[i])) == 0 && (best < 0 || strlen(pf[i]) > strlen(pf[best])))
            best = (int)i;
    return best;
}

typedef struct sums {
    uint64_t series, rows, nulls, logical, ts, val, index, granules;
} sums;

/* the tenants' numbers against the sums of the series' (the memtables are empty: tsdb_flush first) */
static void check_tenants(tsdb *db, const ser *sv, size_t ns, const char *const *pf, size_t np, const char *when)
{
    OK(tsdb_flush(db));
    OK(tsdb_stats_settle(db, 60000));
    sums want[16];
    memset(want, 0, sizeof want);
    for (size_t i = 0; i < ns; i++) {
        tsdb_series_stat st;
        size_t done;
        OK(tsdb_series_stats(db, &sv[i].id, 1, 0, &st, &done));
        int t = longest(pf, np, sv[i].name) + 1; /* 0: none */
        sums *w = &want[t];
        w->series++;
        w->rows += st.rows - st.memtable_rows;
        w->nulls += st.nulls;
        w->logical += st.logical_bytes;
        w->ts += st.ts_bytes;
        w->val += st.value_bytes;
        w->index += st.index_bytes;
        w->granules += st.granules;
    }
    sums total;
    memset(&total, 0, sizeof total);
    for (size_t t = 0; t <= np; t++) {
        tsdb_tenant_stats ts;
        OK(tsdb_tenant_stats_get(db, t ? pf[t - 1] : NULL, TSDB_TENANT_VOLUME_SUM, &ts));
        const sums *w = &want[t];
        if (ts.series != w->series || ts.rows != w->rows || ts.nulls != w->nulls || ts.logical_bytes != w->logical ||
            ts.ts_bytes != w->ts || ts.value_bytes != w->val || ts.index_bytes != w->index || ts.granules != w->granules)
            fprintf(stderr,
                    "  %s tenant %s: series %" PRIu64 "/%" PRIu64 " rows %" PRIu64 "/%" PRIu64 " nulls %" PRIu64 "/%" PRIu64
                    " logical %" PRIu64 "/%" PRIu64 " ts %" PRIu64 "/%" PRIu64 " val %" PRIu64 "/%" PRIu64 " index %" PRIu64
                    "/%" PRIu64 " granules %" PRIu64 "/%" PRIu64 "\n",
                    when, t ? pf[t - 1] : "(none)", ts.series, w->series, ts.rows, w->rows, ts.nulls, w->nulls,
                    ts.logical_bytes, w->logical, ts.ts_bytes, w->ts, ts.value_bytes, w->val, ts.index_bytes, w->index,
                    ts.granules, w->granules);
        CHECK(ts.series == w->series);
        CHECK(ts.rows == w->rows);
        CHECK(ts.nulls == w->nulls);
        CHECK(ts.logical_bytes == w->logical);
        CHECK(ts.ts_bytes == w->ts);
        CHECK(ts.value_bytes == w->val);
        CHECK(ts.index_bytes == w->index);
        CHECK(ts.granules == w->granules);
        CHECK(!(ts.flags & TSDB_TENANT_PARTIAL));
        CHECK(ts.stale_s == 0);
        total.rows += ts.rows;
        total.logical += ts.logical_bytes;
        total.ts += ts.ts_bytes;
        total.val += ts.value_bytes;
        total.index += ts.index_bytes;
    }
    uint64_t vl = 0, vts = 0, vval = 0, vidx = 0; /* nothing unattributed, nothing counted twice */
    for (uint32_t v = 0; v < tsdb_volume_count(db); v++) {
        tsdb_volume_stats vs;
        OK(tsdb_get_volume_stats(db, v, &vs));
        vl += vs.logical_bytes;
        vts += vs.ts_bytes;
        vval += vs.value_bytes;
        vidx += vs.index_bytes;
    }
    if (total.logical != vl || total.ts != vts || total.val != vval || total.index != vidx)
        fprintf(stderr, "  %s: tenants sum logical %" PRIu64 " ts %" PRIu64 " val %" PRIu64 " idx %" PRIu64
                        ", volumes %" PRIu64 " %" PRIu64 " %" PRIu64 " %" PRIu64 "\n",
                when, total.logical, total.ts, total.val, total.index, vl, vts, vval, vidx);
    CHECK(total.logical == vl && total.ts == vts && total.val == vval && total.index == vidx);
}

static void add_series(tsdb *db, ser *sv, size_t *ns, const char *name, int type, const char *vol)
{
    snprintf(sv[*ns].name, sizeof sv[*ns].name, "%s", name);
    sv[*ns].type = type;
    OK(tsdb_series_create_ex(db, name, (tsdb_type)type, vol, TSDB_SERIES_UNIQUE_TS, &sv[*ns].id));
    (*ns)++;
}

static void load_series(tsdb *db, const ser *sv, size_t ns, size_t rows, size_t k0)
{
    for (size_t i = 0; i < ns; i++)
        for (size_t k = 0; k < rows; k += 5000)
            put_rows(db, sv[i].id, sv[i].type, T0, 60000, k0 + k, rows - k < 5000 ? rows - k : 5000);
}

/* ---------------------------------------------------------------------------- the oracle */

static void test_oracle(const char *base)
{
    char dir[512], vol2[512];
    snprintf(dir, sizeof dir, "%s/oracle", base);
    snprintf(vol2, sizeof vol2, "%s/oracle-vol2", base);
    OK(mkdir(dir, 0755));
    const char *pf[] = {"a/", "a/b/", "c/"};
    tsdb_options o = base_opts();
    o.tenants = pf;
    o.ntenants = 3;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    uint32_t vi;
    OK(tsdb_volume_add(db, vol2, &vi));
    ser sv[16];
    size_t ns = 0;
    add_series(db, sv, &ns, "a/x1", TSDB_FLOAT32, dir);
    add_series(db, sv, &ns, "a/b/y1", TSDB_FLOAT64, vol2);
    add_series(db, sv, &ns, "a/b/y2", TSDB_INT64, dir);
    add_series(db, sv, &ns, "c/z1", TSDB_BOOL, vol2);
    add_series(db, sv, &ns, "c/z2", TSDB_STATE, dir);
    add_series(db, sv, &ns, "d/w", TSDB_FLOAT64, vol2);
    add_series(db, sv, &ns, "a/b", TSDB_FLOAT32, dir); /* "a/b" is under a/ but not a/b/ */
    const char *pfn[] = {"a/", "a/b/", "c/"};
    check_tenants(db, sv, ns, pfn, 3, "empty");

    load_series(db, sv, ns, 12000, 0);
    check_tenants(db, sv, ns, pfn, 3, "after the inserts");
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pfn, 3, "after the merge");

    /* a delete and a replace: tombstone parts, rows the merge keeps hidden until it runs */
    OK(tsdb_delete_range(db, sv[0].id, T0 + 1000 * 60000, T0 + 3000 * 60000));
    check_tenants(db, sv, ns, pfn, 3, "after the delete");
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pfn, 3, "after the delete's merge");
    int64_t rts[300];
    float rv[300];
    for (int i = 0; i < 300; i++) {
        rts[i] = T0 + (4000 + i) * 60000ll;
        rv[i] = (float)i;
    }
    tsdb_values rcol = {TSDB_FLOAT32, rv, NULL};
    OK(tsdb_replace_range(db, sv[0].id, T0 + 4000 * 60000ll, T0 + 4300 * 60000ll, rts, &rcol, 300));
    check_tenants(db, sv, ns, pfn, 3, "after the replace");

    /* retention drops whole partitions: subtracted with no walk, and counted as retention_dropped_rows */
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pfn, 3, "settled before the drop");
    tsdb_tenant_stats before[4], after[4];
    for (int t = 0; t < 4; t++)
        OK(tsdb_tenant_stats_get(db, t ? pfn[t - 1] : NULL, TSDB_TENANT_VOLUME_SUM, &before[t]));
    OK(tsdb_drop_before(db, T0 + 2 * DAY));
    check_tenants(db, sv, ns, pfn, 3, "after drop_before");
    uint64_t dropped = 0, lost = 0;
    for (int t = 0; t < 4; t++) {
        OK(tsdb_tenant_stats_get(db, t ? pfn[t - 1] : NULL, TSDB_TENANT_VOLUME_SUM, &after[t]));
        dropped += after[t].retention_dropped_rows - before[t].retention_dropped_rows;
        lost += before[t].rows - after[t].rows;
        CHECK(after[t].rows <= before[t].rows);
    }
    CHECK(dropped == lost && dropped > 0);

    /* more rows after the drop, then a class switch is not needed: the hourly series spans partitions */
    load_series(db, sv, ns, 3000, 12000);
    check_tenants(db, sv, ns, pfn, 3, "after more inserts");
    tsdb_close(db);

    /* the open follows the parts with the list in the options: the same numbers */
    OK(tsdb_open(dir, &o, &db));
    check_tenants(db, sv, ns, pfn, 3, "after a reopen");

    /* counters since start: the reopen counts nothing as ingest, the numbers are stored ones */
    tsdb_tenant_stats ts;
    OK(tsdb_tenant_stats_get(db, "a/", TSDB_TENANT_VOLUME_SUM, &ts));
    CHECK(ts.ingested_rows == 0 && ts.merged_rows == 0 && ts.rows > 0);
    OK(tsdb_tenant_stats_get(db, "a/", 0, &ts)); /* one volume (a/b/y1 is in the second) */
    CHECK(ts.rows > 0);
    CHECK(tsdb_tenant_stats_get(db, "nope/", TSDB_TENANT_VOLUME_SUM, &ts) == TSDB_ERR_NOTFOUND);
    CHECK(tsdb_tenant_stats_get(db, "a/", 9, &ts) == TSDB_ERR_INVALID);
    char name[64];
    CHECK(tsdb_tenant_prefix(db, 0, name, sizeof name) == 2 && strcmp(name, "a/") == 0);
    CHECK(tsdb_tenant_prefix(db, 1, name, sizeof name) == 4 && strcmp(name, "a/b/") == 0);
    CHECK(tsdb_tenant_prefix(db, 3, name, sizeof name) == TSDB_ERR_NOTFOUND);

    /* ---- list changes: a sub-prefix added (a series moves from a/ to it), one removed (a/b/'s go back to a/), a
     * new top prefix for what was none, everything compared with the oracle and with a database opened fresh */
    const char *l1[] = {"a/", "a/b/", "c/", "a/b/y1", "d/"};
    OK(tsdb_set_tenants(db, l1, 5));
    check_tenants(db, sv, ns, l1, 5, "after adding a/b/y1 and d/");
    const char *l2[] = {"a/", "c/", "d/"};
    OK(tsdb_set_tenants(db, l2, 3));
    check_tenants(db, sv, ns, l2, 3, "after removing a/b/ and a/b/y1");
    OK(tsdb_tenant_stats_get(db, "c/", TSDB_TENANT_VOLUME_SUM, &ts));
    CHECK(ts.generation == 3); /* open, then two lists */
    CHECK(tsdb_tenant_stats_get(db, "a/b/", TSDB_TENANT_VOLUME_SUM, &ts) == TSDB_ERR_NOTFOUND);
    const char *l3[] = {"c/", "d/w", "a/b/y"};
    OK(tsdb_set_tenants(db, l3, 3));
    check_tenants(db, sv, ns, l3, 3, "after a wholly new list");
    const char *l3b[] = {"d/w", "c/", "a/b/y", "c/", ""}; /* order, duplicates and an empty prefix change nothing */
    OK(tsdb_set_tenants(db, l3b, 5));
    check_tenants(db, sv, ns, l3b, 5 - 2, "the same list again"); /* the oracle's list without the repeats: same */
    tsdb_close(db);

    o.tenants = l3;
    o.ntenants = 3;
    OK(tsdb_open(dir, &o, &db)); /* a fresh open with the last list gives the same numbers (compared above) */
    check_tenants(db, sv, ns, l3, 3, "a fresh open with the new list");
    tsdb_close(db);
}

/* ------------------------------------------------------------------- ingest and merges */

typedef struct opt_ctx {
    tsdb *db;
    atomic_bool stop;
} opt_ctx;

static void *optimize_loop(void *arg)
{
    opt_ctx *c = arg;
    while (!atomic_load(&c->stop)) {
        tsdb_optimize(c->db);
        usleep(1000);
    }
    return NULL;
}

static void test_ingest(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/ingest", base);
    OK(mkdir(dir, 0755));
    const char *pf[] = {"i/", "j/"};
    tsdb_options o = base_opts();
    o.tenants = pf;
    o.ntenants = 2;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    ser sv[4];
    size_t ns = 0;
    add_series(db, sv, &ns, "i/a", TSDB_FLOAT32, dir);
    add_series(db, sv, &ns, "i/b", TSDB_FLOAT64, dir);
    add_series(db, sv, &ns, "j/a", TSDB_INT64, dir);
    opt_ctx c = {db, false};
    pthread_t th;
    pthread_create(&th, NULL, optimize_loop, &c); /* merges run while parts arrive: level-0 parts leave within a tick */
    uint64_t sent[2] = {0, 0};
    for (int round = 0; round < 12; round++) {
        for (size_t i = 0; i < ns; i++) {
            size_t n = (i == 0 ? 3000 : 1500) + (size_t)round * 7;
            put_rows(db, sv[i].id, sv[i].type, T0 + round * 3 * DAY, 60000, 0, n); /* no overlap: nothing overwritten */
            sent[sv[i].name[0] == 'j'] += n;
        }
        OK(tsdb_flush(db));
        for (size_t i = 0; i < ns; i++) { /* and small writes through the WAL and a memtable flush */
            put_rows(db, sv[i].id, sv[i].type, T0 + 50 * DAY + round * 1000000, 1000, 0, 100);
            sent[sv[i].name[0] == 'j'] += 100;
        }
        OK(tsdb_flush(db));
    }
    atomic_store(&c.stop, true);
    pthread_join(th, NULL);
    OK(tsdb_stats_settle(db, 60000));
    tsdb_tenant_stats ti, tj;
    OK(tsdb_tenant_stats_get(db, "i/", TSDB_TENANT_VOLUME_SUM, &ti));
    OK(tsdb_tenant_stats_get(db, "j/", TSDB_TENANT_VOLUME_SUM, &tj));
    CHECK(ti.ingested_rows == sent[0]);
    CHECK(tj.ingested_rows == sent[1]);
    CHECK(ti.ingested_bytes > 0 && ti.ingested_bytes <= ti.ingested_rows * 16);
    CHECK(ti.merged_rows > 0 && tj.merged_rows > 0); /* the merges that ran were seen */
    CHECK(ti.merge_removed_rows == 0 && tj.merge_removed_rows == 0); /* nothing overwritten or deleted */
    check_tenants(db, sv, ns, pf, 2, "after a load with merges running");
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pf, 2, "after the final merge");
    OK(tsdb_tenant_stats_get(db, "i/", TSDB_TENANT_VOLUME_SUM, &ti));
    CHECK(ti.ingested_rows == sent[0]); /* a merge is not ingest */
    CHECK(ti.rows == sent[0]);
    /* overwriting rows: merges remove them, and say so */
    put_rows(db, sv[0].id, sv[0].type, T0, 60000, 0, 3000);
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pf, 2, "after an overwrite and its merge");
    OK(tsdb_tenant_stats_get(db, "i/", TSDB_TENANT_VOLUME_SUM, &ti));
    CHECK(ti.merge_removed_rows >= 3000);
    CHECK(ti.ingested_rows == sent[0] + 3000);
    tsdb_close(db);
}

/* ---------------------------------------------------------------- active series (HyperLogLog) */

static void test_hll(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/hll", base);
    OK(mkdir(dir, 0755));
    const char *pf[] = {"h/"};
    tsdb_options o = base_opts();
    o.tenants = pf;
    o.ntenants = 1;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    enum { N = 20000 };
    tsdb_sid *ids = malloc(N * sizeof *ids);
    int64_t *ts = malloc(N * sizeof *ts);
    float *v = malloc(N * sizeof *v);
    for (int i = 0; i < N; i++) {
        char name[32];
        snprintf(name, sizeof name, "h/s%05d", i);
        OK(tsdb_series_create(db, name, TSDB_FLOAT32, dir, &ids[i]));
        ts[i] = T0 + i;
        v[i] = (float)i;
    }
    int64_t hour = 1704067200000ll + 5 * 3600000ll + 600000;
    atomic_store(&stats_hot_clock_ms, hour);
    OK(tsdb_insert(db, ids, ts, v, N)); /* one part: every series flushed in this hour */
    OK(tsdb_stats_settle(db, 60000));
    tsdb_tenant_stats st;
    OK(tsdb_tenant_stats_get(db, "h/", TSDB_TENANT_VOLUME_SUM, &st));
    CHECK(st.series == N && st.series_created == N);
    double err = fabs((double)st.active_series_cur - N) / N;
    if (err > 0.10)
        fprintf(stderr, "  hll: %" PRIu64 " of %d\n", st.active_series_cur, N);
    CHECK(err <= 0.10);
    CHECK(st.active_series_prev == 0);
    atomic_store(&stats_hot_clock_ms, hour + 3600000); /* the next hour: 10,000 of them again */
    for (int i = 0; i < N / 2; i++)
        ts[i] = T0 + 100000 + i;
    OK(tsdb_insert(db, ids, ts, v, N / 2));
    OK(tsdb_stats_settle(db, 60000));
    OK(tsdb_tenant_stats_get(db, "h/", TSDB_TENANT_VOLUME_SUM, &st));
    err = fabs((double)st.active_series_cur - N / 2) / (N / 2);
    CHECK(err <= 0.10);
    err = fabs((double)st.active_series_prev - N) / N;
    CHECK(err <= 0.10);
    atomic_store(&stats_hot_clock_ms, hour + 3 * 3600000); /* two hours on: nothing is current or previous */
    OK(tsdb_tenant_stats_get(db, "h/", TSDB_TENANT_VOLUME_SUM, &st));
    CHECK(st.active_series_cur == 0 && st.active_series_prev == 0);
    atomic_store(&stats_hot_clock_ms, 0);
    free(ids);
    free(ts);
    free(v);
    tsdb_close(db);
}

/* -------------------------------------------------------------------------------- hot lists */

static uint64_t rng_state = 88172645463325252ull;
static uint64_t rng(void)
{
    rng_state ^= rng_state << 13;
    rng_state ^= rng_state >> 7;
    rng_state ^= rng_state << 17;
    return rng_state;
}

static int q_cb(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    (void)ctx, (void)ts, (void)col, (void)n;
    return 0;
}

static void test_hot(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/hot", base);
    OK(mkdir(dir, 0755));
    tsdb_options o = base_opts();
    o.stats_resident_s = 3600;
    tsdb *db;
    atomic_store(&stats_hot_clock_ms, T0 + 7 * 60000); /* the windows do not move during the test */
    OK(tsdb_open(dir, &o, &db));
    enum { NS = 600 };
    tsdb_sid ids[NS];
    uint64_t truth[NS];
    for (int i = 0; i < NS; i++) {
        char name[32];
        snprintf(name, sizeof name, "z%03d", i);
        OK(tsdb_series_create(db, name, TSDB_FLOAT64, dir, &ids[i]));
        put_rows(db, ids[i], TSDB_FLOAT64, T0, 1000, 0, 20);
        truth[i] = 0;
    }

    /* Zipf: series i weighs 1 / (i + 1) */
    double cum[NS], tot = 0;
    for (int i = 0; i < NS; i++)
        cum[i] = (tot += 1.0 / (i + 1));
    const int Q = 60000;
    for (int q = 0; q < Q; q++) {
        double x = (double)(rng() >> 11) / (double)(1ull << 53) * tot;
        int i = 0;
        while (i < NS - 1 && cum[i] < x)
            i++;
        OK(tsdb_query_values(db, ids[i], INT64_MIN, INT64_MAX, NULL, q_cb, NULL));
        truth[i]++;
    }
    tsdb_hot hot[256];
    size_t n = 0;
    uint64_t thr = 0;
    OK(tsdb_hot_series(db, TSDB_HOT_READS, hot, 256, &n, &thr));
    CHECK(n > 0 && n <= 256);
    int idx_of[NS];
    for (int i = 0; i < NS; i++)
        idx_of[i] = -1;
    for (size_t k = 0; k < n; k++) {
        int i = (int)(hot[k].id - ids[0]);
        if (i >= 0 && i < NS)
            idx_of[i] = (int)k;
        if (k)
            CHECK(hot[k - 1].estimate >= hot[k].estimate);
    }
    int missing = 0, off = 0;
    for (int i = 0; i < NS; i++) {
        double sigma = sqrt(7.0 * (double)(truth[i] + 1)); /* samples ~ Binomial(count, 1/8), each weighing 8 */
        if (idx_of[i] >= 0) {
            const tsdb_hot *h = &hot[idx_of[i]];
            double est = (double)h->estimate, t = (double)truth[i];
            /* high by at most err (the space-saving floor) plus sampling noise; low by sampling noise only */
            if (est < t - 5 * sigma || est > t + (double)h->error + 5 * sigma)
                off++;
        } else if ((double)truth[i] > (double)thr + 5 * sqrt(7.0 * (double)thr + 1) + 8) {
            missing++; /* an unlisted series weighs at most the threshold, up to the sampling noise */
        }
    }
    if (off || missing)
        fprintf(stderr, "  hot reads: %d estimates out of bounds, %d heavy series missing (threshold %" PRIu64 ")\n", off,
                missing, thr);
    CHECK(off == 0 && missing == 0);
    CHECK(idx_of[0] == 0 && idx_of[1] >= 0 && idx_of[1] < 3); /* the heaviest are first */
    tsdb_series_stat ss[2];
    size_t done;
    tsdb_sid two[2] = {ids[0], ids[NS - 1]};
    OK(tsdb_series_stats(db, two, 2, 0, ss, &done));
    CHECK(ss[0].reads_est == hot[0].estimate && ss[0].reads_err == hot[0].error);
    CHECK(ss[0].writes_est == 0 || ss[0].writes_est >= 20); /* listed with its rows or below the floor */

    /* a round robin over eight series: sampled evenly, never aliased with the one in eight */
    int64_t rr_before[8];
    for (int i = 0; i < 8; i++) {
        tsdb_hot dummy[256];
        size_t m;
        OK(tsdb_hot_series(db, TSDB_HOT_READS, dummy, 256, &m, NULL));
        rr_before[i] = 0;
        for (size_t k = 0; k < m; k++)
            if (dummy[k].id == ids[200 + i])
                rr_before[i] = (int64_t)dummy[k].estimate;
    }
    const int R = 8000;
    for (int q = 0; q < R; q++)
        OK(tsdb_query_values(db, ids[200 + q % 8], INT64_MIN, INT64_MAX, NULL, q_cb, NULL));
    OK(tsdb_hot_series(db, TSDB_HOT_READS, hot, 256, &n, &thr));
    for (int i = 0; i < 8; i++) {
        int64_t est = -1;
        for (size_t k = 0; k < n; k++)
            if (hot[k].id == ids[200 + i])
                est = (int64_t)hot[k].estimate - rr_before[i];
        double sigma = sqrt(7.0 * 1000);
        if (est < 1000 - 5 * sigma - (int64_t)thr || est > 1000 + 5 * sigma + (int64_t)thr)
            fprintf(stderr, "  round robin: series %d estimated %" PRId64 " of 1000 (threshold %" PRIu64 ")\n", i, est,
                    thr);
        CHECK(est >= 1000 - 5 * sigma - (int64_t)thr && est <= 1000 + 5 * sigma + (int64_t)thr);
    }

    /* the writes list: every series flushed 20 rows, so below 256 series' worth it is exact; the rest ride the floor */
    OK(tsdb_flush(db)); /* the 600 memtable flushes become one level-0 part: the sweeper feeds the list with it */
    OK(tsdb_stats_settle(db, 60000));
    OK(tsdb_hot_series(db, TSDB_HOT_WRITES, hot, 256, &n, &thr));
    CHECK(n == 256);
    for (size_t k = 0; k < n; k++)
        CHECK(hot[k].estimate >= 20 && hot[k].estimate >= hot[k].error);
    atomic_store(&stats_hot_clock_ms, 0);
    tsdb_close(db);

    /* a small database: exact writes, and bytes per row once a merge wrote full granules */
    snprintf(dir, sizeof dir, "%s/hot2", base);
    OK(mkdir(dir, 0755));
    OK(tsdb_open(dir, &o, &db));
    tsdb_sid w[5];
    const int64_t rows[5] = {500, 4000, 100, 2500, 800};
    for (int i = 0; i < 5; i++) {
        char name[16];
        snprintf(name, sizeof name, "w%d", i);
        OK(tsdb_series_create(db, name, i % 2 ? TSDB_FLOAT64 : TSDB_INT64, dir, &w[i]));
        put_rows(db, w[i], i % 2 ? TSDB_FLOAT64 : TSDB_INT64, T0, 1000, 0, (size_t)rows[i]);
    }
    OK(tsdb_flush(db));
    OK(tsdb_stats_settle(db, 60000));
    OK(tsdb_hot_series(db, TSDB_HOT_WRITES, hot, 10, &n, &thr));
    CHECK(n == 5 && thr == 0);
    int64_t order[5] = {1, 3, 4, 0, 2}; /* by rows, most first */
    for (size_t k = 0; k < n; k++) {
        CHECK(hot[k].id == w[order[k]]);
        CHECK(hot[k].estimate == (uint64_t)rows[order[k]] && hot[k].error == 0);
    }
    OK(tsdb_optimize(db));
    OK(tsdb_stats_settle(db, 60000));
    OK(tsdb_hot_series(db, TSDB_HOT_BYTES_PER_ROW, hot, 10, &n, &thr));
    CHECK(n == 5 && thr == 0); /* every series has a full granule of 64 rows */
    n = 0;
    for (int pass = 0; pass < 2; pass++) { /* each series once, and its value the series' own bytes per row */
        OK(tsdb_hot_series(db, TSDB_HOT_BYTES_PER_ROW, hot, 10, &n, &thr));
        for (size_t k = 0; k < n; k++)
            for (size_t j = k + 1; j < n; j++)
                CHECK(hot[k].id != hot[j].id);
    }
    for (size_t k = 0; k < n; k++) {
        tsdb_series_stat st;
        OK(tsdb_series_stats(db, &hot[k].id, 1, 0, &st, &done));
        CHECK(st.rows > 0 && hot[k].estimate == (st.ts_bytes + st.value_bytes) * 1000 / st.rows);
        if (k)
            CHECK(hot[k - 1].estimate >= hot[k].estimate);
    }
    CHECK(tsdb_hot_series(db, 9, hot, 10, &n, &thr) == TSDB_ERR_INVALID);
    CHECK(tsdb_hot_series(db, TSDB_HOT_READS, hot, 257, &n, &thr) == TSDB_ERR_INVALID);
    tsdb_close(db);

    /* an empty database: no entries, no memory behind the lists (qsort and memcpy take no null: ASan + UBSan) */
    char edir[512];
    snprintf(edir, sizeof edir, "%s/hot-empty", base);
    OK(mkdir(edir, 0755));
    tsdb_options eo = base_opts();
    tsdb *edb;
    OK(tsdb_open(edir, &eo, &edb));
    OK(tsdb_stats_settle(edb, 60000));
    for (int kind = TSDB_HOT_READS; kind <= TSDB_HOT_BYTES_PER_ROW; kind++) {
        n = 99;
        OK(tsdb_hot_series(edb, kind, hot, 10, &n, &thr));
        CHECK(n == 0);
    }
    tsdb_close(edb);

    o.stats = -1;
    OK(tsdb_open(dir, &o, &db));
    CHECK(tsdb_hot_series(db, TSDB_HOT_READS, hot, 10, &n, &thr) == TSDB_ERR_INVALID);
    tsdb_tenant_stats st;
    CHECK(tsdb_tenant_stats_get(db, NULL, TSDB_TENANT_VOLUME_SUM, &st) == TSDB_ERR_INVALID);
    OK(tsdb_set_tenants(db, NULL, 0)); /* nothing counts, nothing fails */
    tsdb_close(db);
}

/* -------------------------------------------------------------------------------- residency */

static void drop_cache(const char *dir)
{
    DIR *d = opendir(dir);
    struct dirent *e;
    while (d && (e = readdir(d))) {
        if (e->d_name[0] != 'p' || !strstr(e->d_name, ".part"))
            continue;
        char path[1024];
        snprintf(path, sizeof path, "%s/%s", dir, e->d_name);
        int fd = open(path, O_RDONLY);
        if (fd >= 0) {
            fdatasync(fd);
            posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
            close(fd);
        }
    }
    if (d)
        closedir(d);
}

/* returns 1 when the file system keeps its pages (tmpfs) or the kernel reads everything ahead: nothing can be learned there */
static int test_residency(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/resident", base);
    OK(mkdir(dir, 0755));
    const char *pf[] = {"r/"};
    tsdb_options o = base_opts();
    o.fsync = 1;
    o.granule_rows = 1024;
    o.tenants = pf;
    o.ntenants = 1;
    o.stats_resident_s = 1;
    o.stats = 0; /* lazy: nothing reads the file before the test asks */
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    tsdb_sid id;
    OK(tsdb_series_create(db, "r/big", TSDB_FLOAT64, dir, &id));
    /* random-looking values: incompressible, so the part is large enough to span many pages */
    size_t n = 400000;
    int64_t *ts = malloc(n * sizeof *ts);
    double *v = malloc(n * sizeof *v);
    for (size_t i = 0; i < n; i++) {
        ts[i] = T0 + (int64_t)i * 1000;
        v[i] = (double)(rng() >> 11) / 1e6;
    }
    tsdb_values col = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db, id, ts, &col, n));
    free(ts);
    free(v);
    tsdb_close(db);
    drop_cache(dir);
    OK(tsdb_open(dir, &o, &db));
    tsdb_series_stat st;
    size_t done;
    OK(tsdb_series_stats(db, &id, 1, TSDB_SSTAT_REQ_RESIDENT, &st, &done));
    uint64_t bytes = st.ts_bytes + st.value_bytes;
    uint64_t cold = st.resident_bytes;
    if (cold * 10 > bytes * 9) { /* a file system whose pages stay (tmpfs) or a kernel that reads it all ahead */
        printf("test_tenants: residency not measurable in %s (%" PRIu64 " of %" PRIu64 " bytes stay in the cache)\n", base,
               cold, bytes);
        tsdb_close(db);
        return 1;
    }
    OK(tsdb_query_values(db, id, INT64_MIN, INT64_MAX, NULL, q_cb, NULL)); /* decodes every granule */
    OK(tsdb_series_stats(db, &id, 1, TSDB_SSTAT_REQ_RESIDENT, &st, &done));
    CHECK(st.resident_bytes > cold);
    CHECK(st.resident_bytes * 10 >= bytes * 9 && st.resident_bytes <= bytes + 8192);
    /* the sampled number of the tenant follows: a sweep after the query sees it resident */
    OK(tsdb_stats_settle(db, 60000));
    uint64_t seen = 0;
    for (int tries = 0; tries < 100 && seen * 2 < bytes; tries++) {
        tsdb_tenant_stats ts2;
        OK(tsdb_tenant_stats_get(db, "r/", TSDB_TENANT_VOLUME_SUM, &ts2));
        seen = ts2.resident_bytes;
        if (seen * 2 < bytes)
            usleep(100000);
    }
    CHECK(seen * 2 >= bytes && seen <= bytes * 2);
    CHECK(tsdb_series_stats(db, &id, 1, 4, &st, &done) == TSDB_ERR_INVALID);
    tsdb_close(db);
    return 0;
}

/* The scratch directory may be a tmpfs (/tmp often is), where every page stays resident: the residency test then
 * tries a directory on a disk (TSDB_RESIDENCY_DIR, else /var/tmp). Where that is no better, the skip is named in the
 * last line, and a failure when TSDB_REQUIRE_RESIDENCY is set. */
static int residency_with_fallback(const char *base)
{
    if (!test_residency(base))
        return 0;
    const char *alt = getenv("TSDB_RESIDENCY_DIR");
    char dir[512];
    snprintf(dir, sizeof dir, "%s/test_tenants_res_%d", alt && *alt ? alt : "/var/tmp", (int)getpid());
    if (mkdir(dir, 0755) != 0)
        return 1;
    int skipped = test_residency(dir);
    rm_rf(dir);
    return skipped;
}

/* ------------------------------------------------------------------------ lazy start and races */

typedef struct race_ctx {
    tsdb *db;
    const tsdb_sid *ids;
    int n;
    union { atomic_bool stop; uint64_t stop_word_; };
    atomic_int errs;
} race_ctx;

static void *race_reader(void *arg)
{
    race_ctx *c = arg;
    uint64_t x = (uint64_t)(uintptr_t)&x | 1;
    while (!atomic_load(&c->stop)) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        if (tsdb_query_values(c->db, c->ids[x % (uint64_t)c->n], INT64_MIN, INT64_MAX, NULL, q_cb, NULL) != 0)
            atomic_fetch_add(&c->errs, 1);
        tsdb_hot start[1];
        size_t n;
        uint64_t thr;
        if ((x & 63) == 0 && tsdb_hot_series(c->db, TSDB_HOT_READS, start, 1, &n, &thr) != 0)
            atomic_fetch_add(&c->errs, 1);
    }
    return NULL;
}

static void *race_writer(void *arg)
{
    race_ctx *c = arg;
    for (int round = 0; !atomic_load(&c->stop); round++) {
        for (int i = 0; i < c->n && !atomic_load(&c->stop); i++) {
            int64_t ts[200];
            double v[200];
            for (int k = 0; k < 200; k++) {
                ts[k] = T0 + ((int64_t)round * 200 + k) * 1000;
                v[k] = (double)k;
            }
            tsdb_values col = {TSDB_FLOAT64, v, NULL};
            if (tsdb_insert_series_values(c->db, c->ids[i], ts, &col, 200) != 0)
                atomic_fetch_add(&c->errs, 1);
        }
    }
    return NULL;
}

/* stats = 0: the first tenant call starts the sweeper and the numbers are right; then readers, a writer and a stream of
 * list changes run together (TSan), and once they stop the numbers are the oracle's for the last list */
static void test_lazy_and_races(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/race", base);
    OK(mkdir(dir, 0755));
    tsdb_options o = base_opts();
    o.stats = 0;
    o.stats_recompute_s = 1;
    const char *l0[] = {"a/"};
    o.tenants = l0;
    o.ntenants = 1;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    enum { NS = 12 };
    ser sv[NS];
    size_t ns = 0;
    tsdb_sid ids[NS];
    for (int i = 0; i < NS; i++) {
        char name[32];
        snprintf(name, sizeof name, "%c/s%02d", "abcd"[i % 4], i);
        add_series(db, sv, &ns, name, TSDB_FLOAT64, dir);
        ids[i] = sv[i].id;
    }
    load_series(db, sv, ns, 3000, 0);
    OK(tsdb_flush(db));
    tsdb_tenant_stats ts;
    OK(tsdb_tenant_stats_get(db, "a/", TSDB_TENANT_VOLUME_SUM, &ts)); /* starts the sweeper; may be partial */
    check_tenants(db, sv, ns, l0, 1, "lazy start");
    OK(tsdb_tenant_stats_get(db, "a/", TSDB_TENANT_VOLUME_SUM, &ts));
    CHECK(ts.series == 3 && ts.rows == 9000);

    race_ctx c = {.db = db, .ids = ids, .n = NS};
    pthread_t th[5];
    for (int i = 0; i < 4; i++)
        pthread_create(&th[i], NULL, race_reader, &c);
    pthread_create(&th[4], NULL, race_writer, &c);
    const char *ls[][3] = {{"a/", "b/", "c/"}, {"b/", "d/", NULL}, {"a/", "c/s02", "d/"}, {"c/", NULL, NULL}};
    const size_t lsn[] = {3, 2, 3, 1};
    for (int r = 0; r < 24; r++) {
        OK(tsdb_set_tenants(db, ls[r % 4], lsn[r % 4]));
        struct timespec ms = {0, 20 * 1000 * 1000};
        nanosleep(&ms, NULL);
        tsdb_tenant_stats t;
        OK(tsdb_tenant_stats_get(db, NULL, TSDB_TENANT_VOLUME_SUM, &t)); /* never fails, never goes negative */
        CHECK(t.rows < (uint64_t)1 << 40 && t.series <= NS);
    }
    atomic_store(&c.stop, true);
    for (int i = 0; i < 5; i++)
        pthread_join(th[i], NULL);
    CHECK(atomic_load(&c.errs) == 0);
    OK(tsdb_set_tenants(db, ls[2], lsn[2]));
    /* the writer put rows into the series too: the oracle is the series' own numbers (check_tenants reads them) */
    check_tenants(db, sv, ns, ls[2], lsn[2], "after the race");
    tsdb_close(db);
}

/* ------------------------------------------------------------------ list changes: races, cost, lag, no memory */

static double mono_s(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec / 1e9;
}

typedef struct setter_ctx {
    tsdb *db;
    int k;
} setter_ctx;

static void *setter(void *arg)
{
    setter_ctx *c = arg;
    const char *all[] = {"a/", "b/", "c/", "d/", "a/s0"};
    for (int i = 0; i < 400; i++) {
        const char *l[5];
        size_t n = 0;
        for (int j = 0; j < 5; j++)
            if (((i + c->k) >> j & 1) || j == (i + c->k) % 5)
                l[n++] = all[j];
        if (tsdb_set_tenants(c->db, l, n) != 0)
            failures++;
    }
    return NULL;
}

/* Concurrent tsdb_set_tenants: one call freed the list another still read (a heap use-after-free under ASan), and
 * two pushes to the engines could land in the reverse order of the swaps, so the engines counted by another list
 * than the handle answered with. After the threads end, the engines must count by the handle's list. */
static void test_set_races(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/setrace", base);
    OK(mkdir(dir, 0755));
    tsdb_options o = base_opts();
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    ser sv[8];
    size_t ns = 0;
    const char *names[] = {"a/s0", "a/s1", "b/s2", "c/s3", "d/s4", "e/s5"};
    for (int i = 0; i < 6; i++)
        add_series(db, sv, &ns, names[i], TSDB_FLOAT64, dir);
    load_series(db, sv, ns, 2000, 0);
    OK(tsdb_flush(db));
    setter_ctx c[4];
    pthread_t th[4];
    for (int i = 0; i < 4; i++) {
        c[i] = (setter_ctx){db, i};
        pthread_create(&th[i], NULL, setter, &c[i]);
    }
    for (int i = 0; i < 4; i++)
        pthread_join(th[i], NULL);
    char buf[8][32];
    const char *pf[8];
    size_t np = 0;
    while (np < 8 && tsdb_tenant_prefix(db, np, buf[np], sizeof buf[np]) >= 0) {
        pf[np] = buf[np];
        np++;
    }
    CHECK(np >= 1);
    check_tenants(db, sv, ns, pf, np, "after concurrent sets");
    tsdb_close(db);
}

/* A list change that moves many series over parts that each hold a few of them, at a slow sweep rate. The old move
 * searched all moved ids in every part (parts x moved series: minutes here); it must cost about one walk of the index,
 * and a tenant the change does not touch stays exact meanwhile. Right after the call the engine has not applied the
 * list: the answers are PARTIAL then, not the new list's zeros. Then a list change with no memory for its moves:
 * the tenant totals of the volume stop and read PARTIAL; nothing else fails, and a reopen counts again. */
static void test_list_change(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/lchg", base);
    OK(mkdir(dir, 0755));
    tsdb_options o = base_opts();
    o.wal_max_batch_rows = 10; /* every batch below goes straight to parts */
    o.stats_sweep_mb_s = 1;
    o.partition_classes = 0;
    const char *l0[] = {"o/"};
    o.tenants = l0;
    o.ntenants = 1;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    enum { NS = 6000, CH = 50, ND = 3 };
    ser *sv = calloc(NS, sizeof *sv);
    size_t ns = 0;
    for (int i = 0; i < NS; i++) {
        char name[32];
        snprintf(name, sizeof name, "%c/s%05d", i % 6 == 5 ? 'o' : 'm', i);
        add_series(db, sv, &ns, name, TSDB_FLOAT32, dir);
    }
    tsdb_sid ids[CH * ND];
    int64_t tsv[CH * ND];
    float vv[CH * ND];
    for (int c = 0; c < NS; c += CH) {
        size_t k = 0;
        for (int i = c; i < c + CH; i++)
            for (int d = 0; d < ND; d++, k++) {
                ids[k] = sv[i].id;
                tsv[k] = T0 + d * DAY + 1000;
                vv[k] = (float)(i % 100);
            }
        OK(tsdb_insert(db, ids, tsv, vv, k));
    }
    OK(tsdb_flush(db));
    OK(tsdb_stats_settle(db, 120000));

    const char *l1[] = {"o/", "m/"};
    tsdb_tenant_stats fm, fo;
    atomic_store(&stats_pause, 1); /* the engine has not applied the list yet */
    OK(tsdb_set_tenants(db, l1, 2));
    OK(tsdb_tenant_stats_get(db, "m/", TSDB_TENANT_VOLUME_SUM, &fm));
    OK(tsdb_tenant_stats_get(db, "o/", TSDB_TENANT_VOLUME_SUM, &fo));
    CHECK(fm.flags & TSDB_TENANT_PARTIAL);
    CHECK(fo.flags & TSDB_TENANT_PARTIAL);
    atomic_store(&stats_pause, 0);

    double t0 = mono_s();
    bool seen_move = false, o_exact = false;
    for (;;) {
        OK(tsdb_tenant_stats_get(db, "m/", TSDB_TENANT_VOLUME_SUM, &fm));
        OK(tsdb_tenant_stats_get(db, "o/", TSDB_TENANT_VOLUME_SUM, &fo));
        if (!(fo.flags & TSDB_TENANT_PARTIAL)) {
            o_exact = true;
            seen_move = seen_move || (fm.flags & TSDB_TENANT_PARTIAL);
        } else if (o_exact) {
            CHECK(!"a tenant the change does not touch went PARTIAL during the move");
            break;
        }
        if (o_exact && !(fm.flags & TSDB_TENANT_PARTIAL))
            break;
        if (mono_s() - t0 > 40) {
            CHECK(!"the list change takes more than one walk of the index");
            break;
        }
        struct timespec ms = {0, 10 * 1000 * 1000};
        nanosleep(&ms, NULL);
    }
    CHECK(seen_move); /* the move was in progress while the untouched tenant answered exactly */
    check_tenants(db, sv, ns, l1, 2, "after the move");

    /* no memory for the moved series: the tenant side stops, the rest goes on */
    atomic_store(&stats_test_alloc_cap, 20000);
    OK(tsdb_set_tenants(db, l0, 1));
    OK(tsdb_stats_settle(db, 60000));
    atomic_store(&stats_test_alloc_cap, 0);
    OK(tsdb_tenant_stats_get(db, "o/", TSDB_TENANT_VOLUME_SUM, &fo));
    CHECK(fo.flags & TSDB_TENANT_PARTIAL);
    tsdb_volume_stats vs;
    OK(tsdb_get_volume_stats(db, 0, &vs));
    CHECK(vs.parts > 0 && vs.logical_bytes > 0);
    tsdb_series_stat st;
    size_t done;
    OK(tsdb_series_stats(db, &sv[0].id, 1, 0, &st, &done));
    CHECK(st.rows == ND);
    put_rows(db, sv[0].id, TSDB_FLOAT32, T0 + 10 * DAY, 60000, 0, 100); /* inserts, flushes and queries still work */
    OK(tsdb_flush(db));
    tsdb_close(db);
    OK(tsdb_open(dir, &o, &db)); /* opened again: counted from the parts */
    check_tenants(db, sv, ns, l0, 1, "after the failed list change, reopened");
    tsdb_close(db);
    free(sv);
}

/* ------------------------------------------------------------------------ the map's memory */

static void map_bench(const char *base, size_t n)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/mapbench", base);
    OK(mkdir(dir, 0755));
    const char *pf[16];
    char names[16][16];
    for (int i = 0; i < 16; i++) {
        snprintf(names[i], sizeof names[i], "t%02d/", i);
        pf[i] = names[i];
    }
    for (int layout = 0; layout < 2; layout++) { /* 0: interleaved by tenant (the Pulsar sink's order), 1: in runs */
        char d2[600];
        snprintf(d2, sizeof d2, "%s/%d", dir, layout);
        OK(mkdir(d2, 0755));
        tsdb_options o = base_opts();
        o.tenants = pf;
        o.ntenants = 16;
        o.stats = 1;
        tsdb *db;
        OK(tsdb_open(d2, &o, &db));
        struct timespec a, b;
        clock_gettime(CLOCK_MONOTONIC, &a);
        for (size_t i = 0; i < n; i++) {
            char name[64];
            size_t t = layout == 0 ? i % 16 : i / ((n + 15) / 16);
            snprintf(name, sizeof name, "t%02zu/s%zu", t, i);
            tsdb_sid id;
            OK(tsdb_series_create(db, name, TSDB_FLOAT32, d2, &id));
        }
        clock_gettime(CLOCK_MONOTONIC, &b);
        double create_s = (double)(b.tv_sec - a.tv_sec) + (double)(b.tv_nsec - a.tv_nsec) / 1e9;
        tsdb_tenant_stats st;
        clock_gettime(CLOCK_MONOTONIC, &a);
        for (int tries = 0; tries < 6000; tries++) { /* the sweeper fills the map in the background */
            OK(tsdb_tenant_stats_get(db, "t00/", TSDB_TENANT_VOLUME_SUM, &st));
            if (st.series >= n / 16)
                break;
            usleep(10000);
        }
        clock_gettime(CLOCK_MONOTONIC, &b);
        tsdb_volume_stats vs;
        OK(tsdb_get_volume_stats(db, 0, &vs));
        printf("map-bench: %zu series %s: created in %.1f s, map filled %.1f s later, map %.1f MB (%.2f bytes a series)\n",
               n, layout ? "in runs per tenant" : "interleaved", create_s,
               (double)(b.tv_sec - a.tv_sec) + (double)(b.tv_nsec - a.tv_nsec) / 1e9, (double)vs.stats_tmap_bytes / 1e6,
               (double)vs.stats_tmap_bytes / (double)n);
        tsdb_close(db);
    }
}

/* P-42: hotl_add_batch must produce bit-for-bit identical space-saving state to single hotl_add,
 * including zero-weight entries, all-zero chunks (no epoch roll), evictions past SS_K, and epoch jumps. */
static void check_hotl_equal(const hotl *a, const hotl *b)
{
    CHECK(a->epoch == b->epoch);
    CHECK(a->cur == b->cur);
    for (int w = 0; w < 2; w++) {
        CHECK(a->w[w].n == b->w[w].n);
        for (uint32_t i = 0; i < a->w[w].n && i < SS_K; i++) {
            CHECK(a->w[w].e[i].id == b->w[w].e[i].id);
            CHECK(a->w[w].e[i].est == b->w[w].e[i].est);
            CHECK(a->w[w].e[i].err == b->w[w].e[i].err);
        }
    }
}

static void test_hotl_batch_parity(void)
{
    hotl *a = hotl_new(), *b = hotl_new();
    CHECK(a != NULL && b != NULL);
    enum { N = 6000 };
    uint32_t *ids = malloc(N * sizeof *ids);
    uint64_t *ws = malloc(N * sizeof *ws);
    CHECK(ids != NULL && ws != NULL);
    uint64_t rng = 0x123456789abcdef0ull;
    for (size_t i = 0; i < N; i++) {
        rng = rng * 6364136223846793005ull + 1442695040888963407ull;
        ids[i] = (uint32_t)((rng >> 32) % 1000); /* > SS_K=256 to exercise evictions */
        ws[i] = (i % 7 == 0) ? 0 : (1 + ((rng >> 16) % 50));
    }

    /* Phase 1: epoch 100 in varied chunk sizes (0, 1, 7, 128, 4096). */
    const size_t chunks[] = {0, 1, 7, 128, 4096, 1768};
    size_t off = 0;
    for (size_t c = 0; c < sizeof chunks / sizeof chunks[0]; c++) {
        size_t len = chunks[c];
        for (size_t i = 0; i < len; i++)
            if (ws[off + i])
                hotl_add(a, 100, ids[off + i], ws[off + i]);
        hotl_add_batch(b, 100, ids + off, ws + off, len);
        off += len;
        check_hotl_equal(a, b);
    }

    /* Phase 2: all-zero chunk at epoch 101 must NOT roll either list. */
    uint32_t zids[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    uint64_t zws[8] = {0};
    hotl_add_batch(b, 101, zids, zws, 8);
    CHECK(b->epoch == 100);
    check_hotl_equal(a, b);

    /* Phase 3: epoch + 1 roll (101) swaps current/previous window cleanly. */
    for (size_t i = 0; i < 500; i++)
        if (ws[i])
            hotl_add(a, 101, ids[i], ws[i]);
    hotl_add_batch(b, 101, ids, ws, 500);
    check_hotl_equal(a, b);

    /* Phase 4: epoch jump (110) clears both windows identically. */
    for (size_t i = 500; i < 1000; i++)
        if (ws[i])
            hotl_add(a, 110, ids[i], ws[i]);
    hotl_add_batch(b, 110, ids + 500, ws + 500, 500);
    check_hotl_equal(a, b);

    free(ids);
    free(ws);
    hotl_free(a);
    hotl_free(b);
}

/* A recount handles the events queued meanwhile (partition_cut). When those retire another partition that is queued
 * in the same step, its vector is freed under the step's feet: the step must look each queued partition up again
 * rather than touch the vector it listed (CI, ASan: heap-use-after-free in tenants_step). The sweeper is held right
 * after it listed the queue [newer, older]; the older partition is dropped meanwhile; the recount of the newer one then
 * takes the drop's events and frees the older one's vector before the step reaches it. */
static pthread_mutex_t hk_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t hk_cv = PTHREAD_COND_INITIALIZER;
static int hk_state; /* 1 armed, 2 the sweeper waits in the hook, 3 released */

static void step_hook(size_t n, bool forced)
{
    pthread_mutex_lock(&hk_mu);
    /* only the settle's forced step: a periodic tick that lists both first counts neither (stats_recompute_s) */
    if (hk_state == 1 && forced && n >= 2) {
        hk_state = 2;
        pthread_cond_broadcast(&hk_cv);
        while (hk_state == 2)
            pthread_cond_wait(&hk_cv, &hk_mu);
    }
    pthread_mutex_unlock(&hk_mu);
}

static void *settle_thread(void *arg)
{
    OK(tsdb_stats_settle(arg, 60000));
    return NULL;
}

static void test_step_drop(const char *base)
{
    char dir[512];
    snprintf(dir, sizeof dir, "%s/stepdrop", base);
    OK(mkdir(dir, 0755));
    tsdb_options o = base_opts();
    o.partition_classes = 0;
    const char *pf[] = {"a/"};
    o.tenants = pf;
    o.ntenants = 1;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    ser sv[2];
    size_t ns = 0;
    add_series(db, sv, &ns, "a/x", TSDB_FLOAT32, dir);
    add_series(db, sv, &ns, "b/y", TSDB_FLOAT64, dir);
    /* two days, two parts each, merged and counted again: both vectors have a recent count */
    for (int r = 0; r < 2; r++)
        for (size_t i = 0; i < ns; i++)
            put_rows(db, sv[i].id, sv[i].type, T0, 60000, (size_t)r * 7, 2 * 1440 - 10);
    OK(tsdb_optimize(db));
    check_tenants(db, sv, ns, pf, 1, "step drop: counted");

    eng *e = tsdb_test_engine(db, 0);
    int64_t keys[2];
    size_t nk = 0;
    pthread_mutex_lock(&e->lock);
    for (size_t i = 0; i < e->nparts; i++)
        if (!nk || keys[nk - 1] != e->parts[i]->partition) {
            if (nk < 2)
                keys[nk] = e->parts[i]->partition;
            nk++;
        }
    pthread_mutex_unlock(&e->lock);
    CHECK(nk == 2);
    if (nk != 2) {
        tsdb_close(db);
        return;
    }
    /* a new part in each, then the newer partition merged before the older one: the queue is [newer, older] */
    for (size_t i = 0; i < ns; i++)
        put_rows(db, sv[i].id, sv[i].type, T0, 60000, 3, 2 * 1440 - 10);
    OK(eng_optimize_keys(e, &keys[1], 1));
    OK(eng_optimize_keys(e, &keys[0], 1));

    hk_state = 1;
    atomic_store(&stats_test_step_hook, step_hook);
    pthread_t th;
    pthread_create(&th, NULL, settle_thread, db);
    struct timespec dl;
    clock_gettime(CLOCK_REALTIME, &dl);
    dl.tv_sec += 60;
    pthread_mutex_lock(&hk_mu);
    while (hk_state == 1 && pthread_cond_timedwait(&hk_cv, &hk_mu, &dl) == 0)
        ;
    bool held = hk_state == 2;
    pthread_mutex_unlock(&hk_mu);
    CHECK(held); /* the settle's step listed both partitions */
    OK(tsdb_drop_before(db, T0 + DAY)); /* the older partition, whole: its vector goes without a walk */
    pthread_mutex_lock(&hk_mu);
    hk_state = 3;
    pthread_cond_broadcast(&hk_cv);
    pthread_mutex_unlock(&hk_mu);
    pthread_join(th, NULL);
    atomic_store(&stats_test_step_hook, NULL);
    check_tenants(db, sv, ns, pf, 1, "step drop: after the drop");
    tsdb_close(db);
}

int main(int argc, char **argv)
{
    th_watchdog("test_tenants", 1200);
    int bench = argc > 2 && strcmp(argv[1], "--map-bench") == 0;
    const char *scratch = bench ? (argc > 3 ? argv[3] : "/tmp") : (argc > 1 ? argv[1] : "/tmp");
    char base[400];
    snprintf(base, sizeof base, "%s/tsdb-tenants-%d", scratch, (int)getpid());
    rm_rf(base);
    if (mkdir(base, 0755) != 0) {
        perror(base);
        return 1;
    }
    if (bench) {
        map_bench(base, (size_t)strtoull(argv[2], NULL, 10));
        rm_rf(base);
        return 0;
    }
    test_step_drop(base);
    test_oracle(base);
    test_ingest(base);
    test_hll(base);
    test_hot(base);
    test_hotl_batch_parity();
    int residency_skipped = residency_with_fallback(base);
    test_lazy_and_races(base);
    test_set_races(base);
    test_list_change(base);
    rm_rf(base);
    if (failures) {
        fprintf(stderr, "test_tenants: %d failures\n", failures);
        return 1;
    }
    if (residency_skipped) {
        const char *req = getenv("TSDB_REQUIRE_RESIDENCY");
        if (req && *req && strcmp(req, "0") != 0) {
            fprintf(stderr, "test_tenants: FAIL: the residency test could not measure anything (TSDB_REQUIRE_RESIDENCY)\n");
            return 1;
        }
        printf("test_tenants: ok (SKIPPED: residency, no file system here drops its pages)\n");
        return 0;
    }
    printf("test_tenants: ok\n");
    return 0;
}
