/* SPDX-License-Identifier: AGPL-3.0-only */
/* tsdb_query_multi: every kind, mode, order and limit equals the single-series call, byte for byte, on data with
 * all five types, nulls, memtable rows, unmerged overlaps, deletes, replaces, retention, series in partitions of
 * several classes and two volumes; for 1, 2,
 * 7 and 32 threads and with forced deferral; stop, cancel, max_rows, statistics, TRIM against *_group_local
 * across DST, and one cut per request (no insert seen by some series of a request and not by others), also over 12 volumes. */
#include "internal.h"
#include "tsdb.h"
#include "tsdb_calendar.h"

#include <math.h>
#include "watchdog.h"
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            exit(1);                                                                 \
        }                                                                            \
    } while (0)
#define OK(expr)                                                                                          \
    do {                                                                                                  \
        int rc_ = (expr);                                                                                 \
        if (rc_ != 0) {                                                                                   \
            fprintf(stderr, "%s:%d: %s = %d (%s)\n", __FILE__, __LINE__, #expr, rc_, tsdb_strerror(rc_)); \
            exit(1);                                                                                      \
        }                                                                                                 \
    } while (0)

static const int64_t T0 = 1711846800000LL; /* 2024-03-31 01:00 UTC: Oslo's DST starts that night */
static int64_t clock_now;
static int64_t test_clock(void *arg)
{
    (void)arg;
    return clock_now;
}

static char root[512], vol2[512];
static tsdb_sid ids[16];
static size_t nids;
static tsdb_sid big; /* two rows 5 M ms apart: interval 1 ms is TOO_MANY_BUCKETS */

static size_t api_w(tsdb_type t)
{
    return t == TSDB_BOOL ? 1 : t == TSDB_FLOAT64 || t == TSDB_INT64 || t == TSDB_COUNTER ? 8 : 4;
}

static void put(tsdb *db, tsdb_sid id, tsdb_type t, const int64_t *ts, size_t n, int salt, int nulls)
{
    uint8_t *v = calloc(n, 8), *valid = calloc((n + 7) / 8, 1);
    for (size_t i = 0; i < n; i++) {
        double x = sin((double)(ts[i] / 1000 + salt) * 0.01) * 100 + salt;
        switch (t) {
        case TSDB_FLOAT32: ((float *)v)[i] = (float)x; break;
        case TSDB_FLOAT64: ((double *)v)[i] = x * 1.000001; break;
        case TSDB_INT64: case TSDB_COUNTER: ((int64_t *)v)[i] = (int64_t)(x * 1000); break;
        case TSDB_BOOL: v[i] = x > salt; break;
        case TSDB_STATE: ((uint32_t *)v)[i] = 1 + (uint32_t)(ts[i] / 7000 + salt) % 5; break;
        }
        if (!nulls || i % 13 != 5)
            valid[i / 8] |= (uint8_t)(1u << (i % 8));
    }
    tsdb_values vals = {t, v, nulls ? valid : NULL};
    OK(tsdb_insert_series_values(db, id, ts, &vals, n));
    free(v);
    free(valid);
}

static void rows_per_cls(void *ctx, const tsdb_part_info *p) { ((uint64_t *)ctx)[p->cls & 3] += p->rows; }

static void fill(tsdb *db)
{
    int64_t *ts = malloc(40000 * sizeof *ts);
    char name[64];
    for (int vol = 0; vol < 2; vol++)
        for (int t = 0; t < 5; t++) {
            tsdb_sid id;
            snprintf(name, sizeof name, "s%d_%d", vol, t);
            OK(tsdb_series_create(db, name, (tsdb_type)t, vol ? vol2 : NULL, &id));
            if (t == TSDB_STATE)
                for (int k = 0; k < 5; k++) {
                    uint32_t code;
                    char st[16];
                    snprintf(st, sizeof st, "st%d", k);
                    OK(tsdb_state(db, id, st, &code));
                }
            ids[nids++] = id;
        }
    /* batch A: 30000 rows, 1 s apart with jitter, over a DST change; flushed */
    for (size_t k = 0; k < nids; k++) {
        tsdb_type t;
        OK(tsdb_series_type(db, ids[k], &t));
        for (size_t i = 0; i < 30000; i++)
            ts[i] = T0 - 3600000LL * 4 + (int64_t)i * 1000 + (int64_t)((i * 7 + k) % 5) * 100;
        put(db, ids[k], t, ts, 30000, (int)k, 0);
    }
    OK(tsdb_flush(db));
    /* batch B overlaps A's middle with other values and nulls: a second part over the same range */
    for (size_t k = 0; k < nids; k++) {
        tsdb_type t;
        OK(tsdb_series_type(db, ids[k], &t));
        for (size_t i = 0; i < 6000; i++)
            ts[i] = T0 - 3600000LL + (int64_t)i * 2000 + 300;
        put(db, ids[k], t, ts, 6000, (int)k + 50, 1);
    }
    OK(tsdb_flush(db));
    /* deletes and replaces, in both volumes */
    OK(tsdb_delete_range(db, ids[1], T0, T0 + 600000));
    OK(tsdb_delete_range(db, ids[7], T0 - 7200000, T0 - 7000000));
    {
        int64_t rts[100];
        for (int i = 0; i < 100; i++)
            rts[i] = T0 + 3600000 + i * 1500;
        tsdb_type t;
        OK(tsdb_series_type(db, ids[2], &t));
        uint8_t v[800];
        for (int i = 0; i < 100; i++)
            ((int64_t *)v)[i] = i * 3;
        tsdb_values vals = {t, v, NULL};
        OK(tsdb_replace_range(db, ids[2], T0 + 3600000, T0 + 3800000, rts, &vals, 100));
    }
    /* three series switch partition classes (one in the second volume); batch D lies after the switch, in the new
     * class's partitions, and batch C below goes into the past: into the class-0 partitions of batch A */
    const size_t sw[3] = {3, 6, 9};
    for (int j = 0; j < 3; j++) {
        OK(tsdb_test_class_switch(db, ids[sw[j]], 3 - j, NULL));
        int c;
        OK(tsdb_series_class(db, ids[sw[j]], &c));
        CHECK(c == 3 - j);
        tsdb_type t;
        OK(tsdb_series_type(db, ids[sw[j]], &t));
        for (size_t i = 0; i < 3000; i++)
            ts[i] = T0 + 23 * 3600000LL + (int64_t)i * 1000 + 500;
        put(db, ids[sw[j]], t, ts, 3000, (int)sw[j] + 70, 1);
    }
    OK(tsdb_flush(db));
    uint64_t per_cls[4] = {0};
    OK(tsdb_foreach_part(db, rows_per_cls, per_cls));
    CHECK(per_cls[1] == 3000 && per_cls[2] == 3000 && per_cls[3] == 3000);
    /* batch C: in the memtable */
    for (size_t k = 0; k < nids; k++) {
        tsdb_type t;
        OK(tsdb_series_type(db, ids[k], &t));
        for (size_t i = 0; i < 2000; i++)
            ts[i] = T0 + 30000LL * 1000 - 3600000LL * 4 + (int64_t)i * 1000 - 500000;
        put(db, ids[k], t, ts, 2000, (int)k + 99, 1);
    }
    /* retention: the first hour of one series has expired */
    clock_now = T0 + 86400000LL;
    OK(tsdb_set_retention(db, ids[5], 86400000LL + 3 * 3600000LL));
    OK(tsdb_series_create(db, "big", TSDB_FLOAT64, NULL, &big));
    int64_t bts[2] = {T0, T0 + 5000000};
    double bv[2] = {1, 2};
    tsdb_values bvals = {TSDB_FLOAT64, bv, NULL};
    OK(tsdb_insert_series_values(db, big, bts, &bvals, 2));
    free(ts);
}

/* ------------------------------------------------------------ reference: the single calls */

typedef struct res {
    int status;
    size_t n;
    int64_t *ts;
    uint8_t *vals, *valid;
    int type;
    void *buckets;
} res;

static void res_free(res *r)
{
    free(r->ts);
    free(r->vals);
    free(r->valid);
    free(r->buckets);
    memset(r, 0, sizeof *r);
}

static int res_values(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    res *r = ctx;
    size_t w = api_w(v->type);
    r->type = v->type;
    r->ts = realloc(r->ts, (r->n + n) * 8);
    r->vals = realloc(r->vals, (r->n + n) * w);
    r->valid = realloc(r->valid, (r->n + n + 7) / 8 + 1);
    for (size_t i = 0; i < n; i++) {
        size_t k = r->n + i;
        bool b = !v->valid || (v->valid[i / 8] >> (i % 8) & 1);
        if (k % 8 == 0)
            r->valid[k / 8] = 0;
        if (b)
            r->valid[k / 8] |= (uint8_t)(1u << (k % 8));
    }
    memcpy(r->ts + r->n, ts, n * 8);
    memcpy(r->vals + r->n * w, v->values, n * w);
    r->n += n;
    return 0;
}

static size_t row_of(tsdb_multi_kind k)
{
    return k == TSDB_MULTI_BUCKETS ? sizeof(tsdb_bucket)
           : k == TSDB_MULTI_SPREAD ? sizeof(tsdb_spread_bucket)
                                    : sizeof(tsdb_twa_bucket);
}

/* group: a zone through *_group_local, the reference of TRIM */
static void single(tsdb *db, const tsdb_multi_query *q, const tsdb_group *local, size_t i, tsdb_sid id, res *r)
{
    memset(r, 0, sizeof *r);
    int64_t s = q->starts ? q->starts[i] : q->start, e = q->ends ? q->ends[i] : q->end;
    int64_t iv = q->intervals ? q->intervals[i] : q->interval_ms;
    void *out = NULL;
    size_t nb = 0;
    int rc;
    switch (q->kind) {
    case TSDB_MULTI_VALUES: rc = tsdb_query_values(db, id, s, e, &q->opts, res_values, r); break;
    case TSDB_MULTI_LTTB: rc = tsdb_query_lttb_ex(db, id, s, e, q->threshold, &q->opts, res_values, r); break;
    default:
        if (local) {
            if (q->kind == TSDB_MULTI_BUCKETS)
                rc = tsdb_query_group_local(db, id, s, e, local, &q->opts, (tsdb_bucket **)&out, &nb);
            else if (q->kind == TSDB_MULTI_SPREAD)
                rc = tsdb_query_spread_group_local(db, id, s, e, local, &q->opts, (tsdb_spread_bucket **)&out, &nb);
            else
                rc = tsdb_query_twa_group_local(db, id, s, e, local, &q->twa, (tsdb_twa_bucket **)&out, &nb);
        } else if (q->nbounds) {
            if (q->kind == TSDB_MULTI_BUCKETS)
                rc = tsdb_query_bounds(db, id, s, e, q->bounds, q->nbounds, &q->opts, (tsdb_bucket **)&out, &nb);
            else if (q->kind == TSDB_MULTI_SPREAD)
                rc = tsdb_query_spread_bounds(db, id, s, e, q->bounds, q->nbounds, &q->opts,
                                              (tsdb_spread_bucket **)&out, &nb);
            else
                rc = tsdb_query_twa_bounds(db, id, s, e, q->bounds, q->nbounds, &q->twa, (tsdb_twa_bucket **)&out,
                                           &nb);
        } else if (q->group) {
            if (q->kind == TSDB_MULTI_BUCKETS)
                rc = tsdb_query_group_local(db, id, s, e, q->group, &q->opts, (tsdb_bucket **)&out, &nb);
            else if (q->kind == TSDB_MULTI_SPREAD)
                rc = tsdb_query_spread_group_local(db, id, s, e, q->group, &q->opts, (tsdb_spread_bucket **)&out,
                                                   &nb);
            else
                rc = tsdb_query_twa_group_local(db, id, s, e, q->group, &q->twa, (tsdb_twa_bucket **)&out, &nb);
        } else {
            if (q->kind == TSDB_MULTI_BUCKETS)
                rc = tsdb_query_agg_ex(db, id, s, e, iv, &q->opts, (tsdb_bucket **)&out, &nb);
            else if (q->kind == TSDB_MULTI_SPREAD)
                rc = tsdb_query_spread(db, id, s, e, iv, &q->opts, (tsdb_spread_bucket **)&out, &nb);
            else
                rc = tsdb_query_twa(db, id, s, e, iv, &q->twa, (tsdb_twa_bucket **)&out, &nb);
        }
        r->buckets = out;
        r->n = nb;
    }
    r->status = rc;
    if (rc) {
        free(r->buckets);
        r->buckets = NULL;
        r->n = 0;
        free(r->ts), free(r->vals), free(r->valid);
        r->ts = NULL, r->vals = NULL, r->valid = NULL;
    }
}

static char cur_mode[64];

/* Float sums, and the TWA areas and variances built from them, are combined in the order parallel decode finishes
 * (docs: "they may differ in the last bits with the order in which rows were combined"), and a request's series
 * get as many decode threads as are free: those fields may differ in the last bits. Everything else is exact. */
static bool dbl_close(const void *x, const void *y)
{
    double a, b;
    memcpy(&a, x, 8);
    memcpy(&b, y, 8);
    if (memcmp(&a, &b, 8) == 0 || (isnan(a) && isnan(b)))
        return true;
    return fabs(a - b) <= 1e-12 * fmax(fabs(a), fabs(b));
}

static bool bucket_same(tsdb_multi_kind kind, const char *x, const char *y)
{
    /* the double fields that are sums or come from sums, by 8-byte word */
    static const int agg[] = {2}, spread[] = {2, 9, 10, 11, 12}, twa[] = {1, 2};
    const int *f = kind == TSDB_MULTI_TWA ? twa : kind == TSDB_MULTI_SPREAD ? spread : agg;
    size_t nf = kind == TSDB_MULTI_TWA ? 2 : kind == TSDB_MULTI_SPREAD ? 5 : 1;
    size_t words = row_of(kind) / 8;
    for (size_t w = 0; w < words; w++) {
        bool sum = false;
        for (size_t j = 0; j < nf; j++)
            sum |= (size_t)f[j] == w;
        if (sum ? !dbl_close(x + 8 * w, y + 8 * w) : memcmp(x + 8 * w, y + 8 * w, 8) != 0)
            return false;
    }
    return true;
}
static void same(const tsdb_multi_query *q, const res *a, const tsdb_series_result *b, const char *what, size_t i)
{
    if (a->status != b->status || a->n != b->n) {
        fprintf(stderr, "%s: series #%zu (%llu): single status %d n %zu, multi status %d n %zu\n", what, i, (unsigned long long)b->series,
                a->status, a->n, b->status, b->n);
        exit(1);
    }
    if (!a->n)
        return;
    if (q->kind == TSDB_MULTI_VALUES || q->kind == TSDB_MULTI_LTTB) {
        CHECK(b->values.type == (tsdb_type)a->type);
        CHECK(memcmp(a->ts, b->ts, a->n * 8) == 0);
        size_t w = api_w(b->values.type);
        for (size_t k = 0; k < a->n; k++) {
            bool va = a->valid[k / 8] >> (k % 8) & 1;
            bool vb = !b->values.valid || (b->values.valid[k / 8] >> (k % 8) & 1);
            CHECK(va == vb);
            if (va && memcmp(a->vals + k * w, (const uint8_t *)b->values.values + k * w, w) != 0) {
                fprintf(stderr, "%s: series #%zu row %zu differs\n", what, i, k);
                exit(1);
            }
        }
    } else if (memcmp(a->buckets, b->buckets, a->n * row_of(q->kind)) != 0) {
        size_t row = row_of(q->kind);
        for (size_t k = 0; k < a->n; k++)
            if (!bucket_same(q->kind, (const char *)a->buckets + k * row, (const char *)b->buckets + k * row)) {
                const double *x = (const void *)((const char *)a->buckets + k * row);
                const double *y = (const void *)((const char *)b->buckets + k * row);
                fprintf(stderr, "%s: series #%zu bucket %zu of %zu differs (%s):", what, i, k, a->n, cur_mode);
                for (size_t f = 0; f < row / 8; f++)
                    fprintf(stderr, " [%zu] %.17g/%.17g", f, x[f], y[f]);
                fprintf(stderr, "\n");
                exit(1);
            }
    }
}

static tsdb_sid list[64];
static size_t nlist;

static void compare(tsdb *db, const tsdb_multi_query *q, const tsdb_group *local, const char *what)
{
    static const int threads[] = {1, 2, 7, 32};
    res *ref = calloc(nlist, sizeof *ref);
    for (size_t i = 0; i < nlist; i++) {
        single(db, q, local, i, list[i], &ref[i]);
        /* tsdb_query_twa_group_local looks the type up first; TRIM answers an unknown id as the clients' local
         * groups and every single request do: no rows */
        if (local && ref[i].status == TSDB_ERR_NOTFOUND && list[i] == TSDB_SID(0, 999999))
            ref[i].status = 0;
    }
    for (int defer = 0; defer < 3; defer++) {
        for (size_t t = 0; t < sizeof threads / sizeof *threads; t++) {
            size_t sb = multi_defer_bytes, sr = multi_defer_rows;
            tsdb_multi_opts mo = {.threads = threads[t]};
            if (defer == 1) /* every series ahead of the head defers */
                multi_defer_bytes = 1, multi_defer_rows = 1;
            if (defer == 2) /* results ahead have no room: one at a time once the first does not fit */
                mo.max_held_bytes = 1;
            tsdb_series_result *out;
            OK(tsdb_query_multi_collect(db, q, list, nlist, &mo, &out));
            multi_defer_bytes = sb, multi_defer_rows = sr;
            snprintf(cur_mode, sizeof cur_mode, "threads %d defer %d", threads[t], defer);
            for (size_t i = 0; i < nlist; i++) {
                CHECK(out[i].index == i && out[i].series == list[i]);
                same(q, &ref[i], &out[i], what, i);
            }
            tsdb_series_results_free(out, nlist);
        }
    }
    for (size_t i = 0; i < nlist; i++)
        res_free(&ref[i]);
    free(ref);
}

static void kinds(tsdb *db)
{
    int64_t starts[64], ends[64], ivs[64];
    for (size_t i = 0; i < nlist; i++) {
        starts[i] = T0 - 3600000LL * 3 + (int64_t)i * 1234567 % 7200000;
        ends[i] = starts[i] + 3600000LL * (1 + (int64_t)i % 9);
        ivs[i] = (int64_t)(1 + i % 4) * 60000;
    }
    const tsdb_query_opts opts[] = {{TSDB_ASC, 0}, {TSDB_DESC, 0}, {TSDB_ASC, 100}, {TSDB_DESC, 7}};
    const int64_t ranges[][2] = {{INT64_MIN, INT64_MAX}, {T0 - 3600000, T0 + 7200000}};
    char what[128];
    for (size_t o = 0; o < 4; o++)
        for (size_t r = 0; r < 3; r++) {
            tsdb_multi_query q = {.kind = TSDB_MULTI_VALUES, .opts = opts[o]};
            if (r < 2)
                q.start = ranges[r][0], q.end = ranges[r][1];
            else
                q.starts = starts, q.ends = ends;
            snprintf(what, sizeof what, "values o%zu r%zu", o, r);
            compare(db, &q, NULL, what);
            q.kind = TSDB_MULTI_LTTB;
            q.threshold = 300;
            snprintf(what, sizeof what, "lttb o%zu r%zu", o, r);
            compare(db, &q, NULL, what);
        }
    tsdb_group hour = {TSDB_HOUR, 1, NULL}, oslo = {TSDB_DAY, 1, "Europe/Oslo"}, lh = {TSDB_HOUR, 6, "Australia/Lord_Howe"};
    int64_t *bounds;
    size_t nb;
    OK(tsdb_calendar_bounds("Europe/Oslo", TSDB_HOUR, 2, T0 - 86400000, T0 + 2 * 86400000, &bounds, &nb));
    /* Regression (release review N1): one call checks its bounds once, not once per series (65,536 series over the
     * 33 M bounds of one frame were 250 s of comparisons). Bounds that do not increase still answer INVALID for every
     * series, as each series' own query does, trimmed or not. */
    CHECK(nlist > 1);
    for (int kind = TSDB_MULTI_BUCKETS; kind <= TSDB_MULTI_TWA; kind++)
        for (unsigned trim = 0; trim < 2; trim++) {
            tsdb_multi_query q = {.kind = (tsdb_multi_kind)kind, .start = INT64_MIN, .end = INT64_MAX,
                                  .bounds = bounds, .nbounds = nb,
                                  .trim = trim ? TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI : 0};
            tsdb_series_result *res;
            size_t before = __atomic_load_n(&bounds_checked, __ATOMIC_RELAXED);
            OK(tsdb_query_multi_collect(db, &q, list, nlist, NULL, &res));
            size_t looked = __atomic_load_n(&bounds_checked, __ATOMIC_RELAXED) - before;
            if (looked != nb) {
                fprintf(stderr, "kind %d trim %u: %zu bounds checked for %zu bounds and %zu series\n", kind, trim,
                        looked, nb, nlist);
                CHECK(looked == nb);
            }
            tsdb_series_results_free(res, nlist); /* the answers themselves are compared below */
            int64_t bad[] = {T0, T0 + 3600000, T0 + 3600000, T0 + 7200000};
            q.bounds = bad;
            q.nbounds = 4;
            OK(tsdb_query_multi_collect(db, &q, list, nlist, NULL, &res));
            for (size_t i = 0; i < nlist; i++)
                CHECK(res[i].status == TSDB_ERR_INVALID && res[i].n == 0);
            tsdb_series_results_free(res, nlist);
        }
    for (int kind = TSDB_MULTI_BUCKETS; kind <= TSDB_MULTI_TWA; kind++)
        for (size_t o = 0; o < 4; o++)
            for (int mode = 0; mode < 6; mode++)
                for (size_t r = 0; r < 3; r++) {
                    tsdb_multi_query q = {.kind = (tsdb_multi_kind)kind, .opts = opts[o]};
                    q.twa.order = opts[o].order;
                    q.twa.limit = opts[o].limit;
                    q.twa.method = (tsdb_twa_method)(r & 1);
                    if (r < 2)
                        q.start = ranges[r][0], q.end = ranges[r][1];
                    else
                        q.starts = starts, q.ends = ends;
                    switch (mode) {
                    case 0: q.interval_ms = 0; break;
                    case 1: q.interval_ms = 600000; break;
                    case 2: q.intervals = ivs; break;
                    case 3: q.group = &hour; break;
                    case 4: q.group = &oslo; break;
                    case 5: q.bounds = bounds, q.nbounds = nb; break;
                    }
                    snprintf(what, sizeof what, "kind %d o%zu mode %d r%zu", kind, o, mode, r);
                    compare(db, &q, NULL, what);
                }
    free(bounds);
    /* TRIM: one union of local bounds serves every series, as *_group_local per series computes them */
    const tsdb_group *zones[] = {&oslo, &lh};
    for (int z = 0; z < 2; z++) {
        OK(tsdb_calendar_bounds(zones[z]->timezone, zones[z]->unit, zones[z]->count, T0 - 86400000 * 3,
                                T0 + 86400000 * 3, &bounds, &nb));
        for (int kind = TSDB_MULTI_BUCKETS; kind <= TSDB_MULTI_TWA; kind++)
            for (size_t r = 0; r < 3; r++) {
                tsdb_multi_query q = {.kind = (tsdb_multi_kind)kind, .bounds = bounds, .nbounds = nb};
                if (r < 2)
                    q.start = ranges[r][0], q.end = ranges[r][1];
                else
                    q.starts = starts, q.ends = ends;
                /* buckets trim both sides; TWA only the open ones */
                if (kind != TSDB_MULTI_TWA)
                    q.trim = TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI;
                else
                    q.trim = (r == 0 ? TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI : 0);
                if (kind == TSDB_MULTI_TWA && !q.trim)
                    continue; /* closed ranges: the union of bounds is the reference, tested above */
                snprintf(what, sizeof what, "trim zone %d kind %d r%zu", z, kind, r);
                compare(db, &q, zones[z], what);
            }
        free(bounds);
    }
}

/* ------------------------------------------------------------ stop, cancel, max_rows, statistics */

typedef struct counter {
    int calls, stop_at;
    uint64_t rows;
    size_t last_index;
    int lasts;
} counter;

static int count_fn(void *ctx, const tsdb_series_result *r)
{
    counter *c = ctx;
    c->calls++;
    c->rows += r->status ? 0 : r->n;
    CHECK(r->index >= c->last_index);
    c->last_index = r->index;
    c->lasts += r->last;
    return c->stop_at && c->lasts >= c->stop_at; /* after stop_at series */
}

static int cancel_after;
static int cancelled_fn(void *ctx)
{
    (void)ctx;
    return --cancel_after < 0;
}

static void control(tsdb *db)
{
    tsdb_multi_query q = {.kind = TSDB_MULTI_VALUES, .start = INT64_MIN, .end = INT64_MAX};
    for (int t = 1; t <= 8; t *= 2) {
        tsdb_multi_opts mo = {.threads = t};
        counter c = {0};
        OK(tsdb_query_multi(db, &q, list, nlist, &mo, count_fn, &c));
        CHECK(c.lasts == (int)nlist);
        uint64_t total = c.rows;
        int calls = c.calls;
        /* fn stops: no call after it */
        (void)calls;
        counter s = {.stop_at = (int)nlist / 2};
        CHECK(tsdb_query_multi(db, &q, list, nlist, &mo, count_fn, &s) == TSDB_ERR_STOPPED);
        CHECK(s.lasts == (int)nlist / 2 && s.last_index == nlist / 2 - 1);
        /* cancelled between series */
        cancel_after = 3;
        mo.cancelled = cancelled_fn;
        counter k = {0};
        CHECK(tsdb_query_multi(db, &q, list, nlist, &mo, count_fn, &k) == TSDB_ERR_STOPPED);
        CHECK(k.lasts <= 3); /* polled before every step of the conductor, not only between deliveries */
        mo.cancelled = NULL;
        /* max_rows: the series that would pass it is not sent */
        mo.max_rows = total - 1;
        counter m = {0};
        CHECK(tsdb_query_multi(db, &q, list, nlist, &mo, count_fn, &m) == TSDB_ERR_TOO_MANY_BUCKETS);
        CHECK(m.rows <= total - 1);
        mo.max_rows = total;
        counter m2 = {0};
        OK(tsdb_query_multi(db, &q, list, nlist, &mo, count_fn, &m2));
        CHECK(m2.rows == total);
    }
    /* statistics are the sums of the single calls' (one thread: nothing is run twice) */
    tsdb_query_stats sum = {0}, st;
    for (size_t i = 0; i < nlist; i++) {
        res r;
        single(db, &q, NULL, i, list[i], &r);
        res_free(&r);
        tsdb_last_query_stats(&st);
        sum.rows_decoded += st.rows_decoded;
        sum.rows_from_stats += st.rows_from_stats;
        sum.memtable_rows += st.memtable_rows;
        sum.parts += st.parts;
        sum.granules += st.granules;
        sum.result_rows += st.result_rows;
    }
    tsdb_multi_opts one = {.threads = 1};
    counter c = {0};
    OK(tsdb_query_multi(db, &q, list, nlist, &one, count_fn, &c));
    tsdb_last_query_stats(&st);
    CHECK(st.rows_decoded == sum.rows_decoded && st.rows_from_stats == sum.rows_from_stats);
    CHECK(st.memtable_rows == sum.memtable_rows && st.parts == sum.parts && st.granules == sum.granules);
    CHECK(st.result_rows == sum.result_rows && st.result_rows == c.rows);
    /* bad queries */
    tsdb_multi_query bad = {.kind = (tsdb_multi_kind)9};
    CHECK(tsdb_query_multi(db, &bad, list, nlist, NULL, count_fn, &c) == TSDB_ERR_INVALID);
    bad.kind = TSDB_MULTI_BUCKETS;
    bad.trim = 4;
    CHECK(tsdb_query_multi(db, &bad, list, nlist, NULL, count_fn, &c) == TSDB_ERR_INVALID);
}

/* ------------------------------------------------------------ one cut per request */

typedef struct cutrun {
    tsdb *db;
    tsdb_sid *s;
    size_t n;
    atomic_int stop;
    atomic_long checked, torn;
    atomic_long gens;     /* inserts the writer completed */
    atomic_long nonempty; /* requests whose first series had a row */
    atomic_long advanced; /* requests that saw a newer generation than the reader's previous one */
} cutrun;

static void *cut_writer(void *a)
{
    cutrun *r = a;
    int64_t *ts = malloc(r->n * sizeof *ts);
    float *v = malloc(r->n * sizeof *v);
    for (int64_t g = 1; !atomic_load(&r->stop); g++) {
        for (size_t i = 0; i < r->n; i++)
            ts[i] = T0 + 100000000 + g, v[i] = (float)g;
        OK(tsdb_insert(r->db, r->s, ts, v, r->n)); /* one insert: every series or none */
        atomic_fetch_add(&r->gens, 1);
        if (g % 500 == 0)
            OK(tsdb_flush(r->db));
    }
    free(ts);
    free(v);
    return NULL;
}

static int newest_fn(void *ctx, const tsdb_series_result *r)
{
    int64_t *last = ctx;
    if (r->n)
        last[r->index] = r->ts[0];
    return 0;
}

static void *cut_reader(void *a)
{
    cutrun *r = a;
    int64_t *last = malloc(r->n * sizeof *last);
    tsdb_multi_query q = {.kind = TSDB_MULTI_VALUES, .start = T0 + 100000000, .end = INT64_MAX,
                          .opts = {TSDB_DESC, 1}};
    tsdb_multi_opts mo = {.threads = 4};
    int64_t before = -1;
    while (!atomic_load(&r->stop)) {
        for (size_t i = 0; i < r->n; i++)
            last[i] = -1;
        OK(tsdb_query_multi(r->db, &q, r->s, r->n, &mo, newest_fn, last));
        for (size_t i = 1; i < r->n; i++)
            if (last[i] != last[0])
                atomic_fetch_add(&r->torn, 1);
        if (last[0] >= 0)
            atomic_fetch_add(&r->nonempty, 1);
        if (last[0] > before) {
            if (before >= 0)
                atomic_fetch_add(&r->advanced, 1);
            before = last[0];
        }
        atomic_fetch_add(&r->checked, 1);
    }
    free(last);
    return NULL;
}

static void cuts(tsdb *db, double secs)
{
    cutrun r = {.db = db, .n = 32};
    r.s = malloc(r.n * sizeof *r.s);
    for (size_t i = 0; i < r.n; i++) {
        char name[32];
        snprintf(name, sizeof name, "cut%zu", i);
        OK(tsdb_series(db, name, &r.s[i]));
    }
    pthread_t w, rd[3];
    pthread_create(&w, NULL, cut_writer, &r);
    for (int i = 0; i < 3; i++)
        pthread_create(&rd[i], NULL, cut_reader, &r);
    /* Not a bare sleep: a writer that never ran, or readers that only ever saw empty answers, would make "no torn
     * answer" true of nothing. Run for `secs`, then until the writer has made GENS inserts and the readers have seen
     * the data and its newer generations (the floors), or fail at the deadline. */
    enum { GENS = 200, NONEMPTY = 100, ADVANCED = 20 };
    struct timespec t0, now;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    double waited;
    for (;;) {
        usleep(10000);
        clock_gettime(CLOCK_MONOTONIC, &now);
        waited = (double)(now.tv_sec - t0.tv_sec) + (double)(now.tv_nsec - t0.tv_nsec) / 1e9;
        if (waited >= secs && atomic_load(&r.gens) >= GENS && atomic_load(&r.nonempty) >= NONEMPTY &&
            atomic_load(&r.advanced) >= ADVANCED)
            break;
        if (waited >= secs + 60)
            break;
    }
    atomic_store(&r.stop, 1);
    pthread_join(w, NULL);
    for (int i = 0; i < 3; i++)
        pthread_join(rd[i], NULL);
    printf("  cuts: %ld requests over %zu series, %ld torn; the writer made %ld inserts, %ld answers held rows, %ld saw "
           "a newer generation\n", atomic_load(&r.checked), r.n, atomic_load(&r.torn), atomic_load(&r.gens),
           atomic_load(&r.nonempty), atomic_load(&r.advanced));
    CHECK(atomic_load(&r.gens) >= GENS);       /* the writer ran */
    CHECK(atomic_load(&r.nonempty) >= NONEMPTY); /* the readers read rows, not empty answers */
    CHECK(atomic_load(&r.advanced) >= ADVANCED); /* and saw the writer's progress while it ran */
    CHECK(atomic_load(&r.torn) == 0);
    free(r.s);
}

/* More volumes than the request's first room for cuts (4): the first series of the 5th, 9th... volume grows the
 * array while other threads read their cuts (a use-after-free before each cut was allocated on its own; make asan
 * sees it). Series interleaved over the volumes, so first touches race; answers equal single queries. */
static void many_volumes(const char *base)
{
    enum { NV = 12, PER = 6, ROWS = 6000 };
    char r[600], vol[700], name[64], cmd[1400];
    snprintf(r, sizeof r, "%s/test_multi-%d-nv", base, (int)getpid());
    snprintf(cmd, sizeof cmd, "rm -rf '%s'*", r);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 32;
    o.granule_rows = 1024;
    tsdb *db;
    OK(tsdb_open(r, &o, &db));
    tsdb_sid vids[NV * PER], order[NV * PER];
    int64_t *ts = malloc(ROWS * sizeof *ts);
    float *v = malloc(ROWS * sizeof *v);
    tsdb_sid *sid = malloc(ROWS * sizeof *sid);
    CHECK(ts && v && sid);
    for (int k = 0; k < NV; k++) {
        snprintf(vol, sizeof vol, "%s-vol%d", r, k);
        for (int j = 0; j < PER; j++) {
            snprintf(name, sizeof name, "nv%d_%d", k, j);
            tsdb_sid id;
            OK(tsdb_series_create(db, name, TSDB_FLOAT32, k ? vol : NULL, &id));
            for (int i = 0; i < ROWS; i++)
                ts[i] = T0 + (int64_t)i * 1000, v[i] = (float)(i % 97 + k + j), sid[i] = id;
            OK(tsdb_insert(db, sid, ts, v, ROWS));
            vids[k * PER + j] = id;
        }
    }
    free(ts);
    free(v);
    free(sid);
    size_t m = 0;
    for (int j = 0; j < PER; j++)
        for (int k = 0; k < NV; k++)
            order[m++] = vids[k * PER + j];
    tsdb_multi_query q = {.kind = TSDB_MULTI_BUCKETS, .start = INT64_MIN, .end = INT64_MAX, .interval_ms = 60000};
    tsdb_bucket *ref[NV * PER];
    size_t nref[NV * PER];
    for (size_t i = 0; i < m; i++)
        OK(tsdb_query_agg_ex(db, order[i], q.start, q.end, q.interval_ms, NULL, &ref[i], &nref[i]));
    for (int it = 0; it < 60; it++) {
        tsdb_series_result *out;
        tsdb_multi_opts mo = {.threads = 32};
        OK(tsdb_query_multi_collect(db, &q, order, m, &mo, &out));
        for (size_t i = 0; i < m; i++) {
            CHECK(out[i].status == 0 && out[i].n == nref[i]);
            CHECK(memcmp(out[i].buckets, ref[i], nref[i] * sizeof(tsdb_bucket)) == 0);
        }
        tsdb_series_results_free(out, m);
    }
    for (size_t i = 0; i < m; i++)
        tsdb_free(ref[i]);
    OK(tsdb_close(db));
    if (system(cmd)) {
    }
}

/* The memory bounds of one request and a series that fails ahead of the head. The head's first delivery waits, so
 * helpers run the others ahead (at most W = 2 x threads). Budget hooks count what results ahead hold. */
typedef struct {
    atomic_long out, peak, takes, small_takes, deferred;
    atomic_int deny; /* when non-zero: b_take returns -1 (transient external budget refusal) */
} budget;
static int b_take(void *ctx, size_t n)
{
    budget *b = ctx;
    if (atomic_load(&b->deny))
        return -1;
    long o = atomic_fetch_add(&b->out, (long)n) + (long)n, p = atomic_load(&b->peak);
    while (o > p && !atomic_compare_exchange_weak(&b->peak, &p, o)) {
    }
    atomic_fetch_add(&b->takes, 1);
    if (n < (64 << 10))
        atomic_fetch_add(&b->small_takes, 1);
    return 0;
}
static void b_give(void *ctx, size_t n) { atomic_fetch_sub(&((budget *)ctx)->out, (long)n); }
static void b_deferred(void *ctx) { atomic_fetch_add(&((budget *)ctx)->deferred, 1); }
/* calls[i]: a series with rows that ran at the head streams them and closes with a call of its own (2 or more
 * calls); one collected ahead of the head arrives in a single call. Which one ran where is up to the scheduler: a
 * helper woken by the call can claim series 0 before the caller does. */
typedef struct {
    int status[64], calls[64];
    uint64_t rows;
    /* when set: the head's last call holds until *gate reaches 1 (a helper ahead was refused by the budget, or holds
     * a result), at most 10 s, instead of a fixed 300 ms in the hope that the helpers got there. `gate_hit` counts
     * the waits that ended by the counter rather than by the deadline. */
    atomic_long *gate;
    int gate_hit;
    /* optional second gate on a later series (P-10 headonly recovery): holds at index `gate2_idx` until `*gate2`
     * reaches 1, proving helpers resumed lookahead after pressure cleared. */
    size_t gate2_idx;
    atomic_long *gate2;
    int gate2_hit;
    /* optional external-budget deny flag cleared once series 1 finishes at the head */
    atomic_int *clear_deny;
} slow_ctx;
static atomic_long gate_open = 1;
static void late_conductor(void) { usleep(20000); } /* the helpers run first */

static int slow_head(void *ctx, const tsdb_series_result *r)
{
    slow_ctx *s = ctx;
    if (r->index == 0 && r->last) {
        if (!s->gate)
            usleep(300000);
        else {
            for (int i = 0; i < 10000 && atomic_load(s->gate) < 1; i++)
                usleep(1000);
            s->gate_hit += atomic_load(s->gate) >= 1;
        }
    }
    if (s->clear_deny && r->index == 1 && r->last)
        atomic_store(s->clear_deny, 0);
    if (s->gate2 && r->index == s->gate2_idx && r->last) {
        for (int i = 0; i < 5000 && atomic_load(s->gate2) < 1; i++)
            usleep(1000);
        s->gate2_hit += atomic_load(s->gate2) >= 1;
    }
    s->rows += r->status ? 0 : r->n;
    if (r->index < 64)
        s->calls[r->index]++;
    if (r->last && r->index < 64)
        s->status[r->index] = r->status;
    return 0;
}

static void find_part(const char *dir, char *out, size_t len)
{
    DIR *d = opendir(dir);
    CHECK(d != NULL);
    struct dirent *e;
    bool found = false;
    while (!found && (e = readdir(d)) != NULL) {
        size_t n = strlen(e->d_name);
        if (e->d_name[0] == 'p' && n > 5 && strcmp(e->d_name + n - 5, ".part") == 0)
            found = snprintf(out, len, "%s/%s", dir, e->d_name) > 0;
    }
    closedir(d);
    CHECK(found);
}

static void bounds(const char *base)
{
    enum { ROWS = 20000 };
    char r[600], vol[700], cmd[1400], pfile[1000];
    snprintf(r, sizeof r, "%s/test_multi-%d-bd", base, (int)getpid());
    snprintf(vol, sizeof vol, "%s-bad", r);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'*", r);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 8;
    o.granule_rows = 1024;
    tsdb *db;
    OK(tsdb_open(r, &o, &db));
    tsdb_sid good[8], wide, bad, tiny;
    int64_t *ts = malloc(ROWS * sizeof *ts);
    float *v = malloc(ROWS * sizeof *v);
    CHECK(ts && v);
    for (int i = 0; i < ROWS; i++)
        ts[i] = T0 + (int64_t)i * 1000, v[i] = (float)(i % 101);
    char name[32];
    for (int k = 0; k < 8; k++) {
        snprintf(name, sizeof name, "bd%d", k);
        OK(tsdb_series_create(db, name, TSDB_FLOAT32, NULL, &good[k]));
        OK(tsdb_insert_series(db, good[k], ts, v, ROWS));
    }
    OK(tsdb_series_create(db, "bd_tiny", TSDB_FLOAT32, NULL, &tiny));
    OK(tsdb_insert_series(db, tiny, ts, v, 10));
    OK(tsdb_series_create(db, "bd_bad", TSDB_FLOAT32, vol, &bad)); /* alone in its volume: one part to damage */
    OK(tsdb_insert_series(db, bad, ts, v, ROWS));
    int64_t two[2] = {T0, T0 + 20000000};
    float tv[2] = {1, 2};
    OK(tsdb_series_create(db, "bd_wide", TSDB_FLOAT32, NULL, &wide)); /* 20,000 buckets of 1 s for two rows */
    OK(tsdb_insert_series(db, wide, two, tv, 2));
    OK(tsdb_close(db));
    find_part(vol, pfile, sizeof pfile);
    {
        /* a flipped byte in the last granule's values: rows come, then CORRUPT */
        int dfd = open(vol, O_RDONLY | O_DIRECTORY);
        part *pt;
        CHECK(dfd >= 0);
        OK(part_open(dfd, strrchr(pfile, '/') + 1, false, &pt));
        CHECK(pt->ng >= 10);
        granule gb;
        gx_load(pt, pt->ng - 1, GW_LOC, &gb);
        const granule *g = &gb;
        off_t at = (off_t)(g->off + g->ts_len + g->val_len / 2);
        part_unref(pt);
        int fd = openat(dfd, strrchr(pfile, '/') + 1, O_RDWR);
        uint8_t b;
        CHECK(fd >= 0 && pread(fd, &b, 1, at) == 1);
        b ^= 0x5a;
        CHECK(pwrite(fd, &b, 1, at) == 1);
        close(fd);
        close(dfd);
    }
    o.verify_checksums = 1;
    OK(tsdb_open(r, &o, &db));
    tsdb_sid list[17];
    tsdb_multi_query qv = {.kind = TSDB_MULTI_VALUES, .start = INT64_MIN, .end = INT64_MAX};

    /* a series that fails ahead holds nothing, and is never charged for the rows it had before the error */
    list[0] = good[0];
    for (int i = 1; i < 9; i++)
        list[i] = bad;
    budget b = {0};
    tsdb_multi_opts mo = {.threads = 8, .budget_take = b_take, .budget_give = b_give, .on_deferred = b_deferred,
                          .hook_ctx = &b};
    slow_ctx sc = {0};
    /* Regression: the caller is preempted right after waking the helpers (the hook makes it certain); the head is
     * still the caller's, streamed, never collected ahead by a helper and charged (multi-flake: 2.5% of runs) */
    atomic_store(&multi_open_hook, late_conductor);
    OK(tsdb_query_multi(db, &qv, list, 9, &mo, slow_head, &sc));
    atomic_store(&multi_open_hook, NULL);
    CHECK(sc.status[0] == 0);
    int failed_ahead = 0;
    for (int i = 1; i < 9; i++) {
        CHECK(sc.status[i] == TSDB_ERR_CORRUPT);
        failed_ahead += sc.calls[i] == 1;
    }
    /* the failed ones are never charged, wherever they ran */
    bool good_ahead = sc.calls[0] == 1;
    fprintf(stderr, "  failures ahead: %d of 8, the head %s\n", failed_ahead,
            good_ahead ? "collected ahead" : "streamed");
    CHECK(sc.calls[0] > 1 && !good_ahead);
    CHECK(atomic_load(&b.takes) == 0 && atomic_load(&b.out) == 0);
    CHECK(atomic_load(&b.deferred) == 0); /* and nothing flipped the call to one series at a time */

    /* results ahead stop at max_held_bytes: a refused one makes the call head-only */
    for (int i = 0; i < 16; i++)
        list[i] = good[i % 8];
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    sc.gate = &b.deferred;
    mo.max_held_bytes = 600 << 10; /* one result of 20,000 float32 rows (room for 32,768: 384 KiB) fits */
    OK(tsdb_query_multi(db, &qv, list, 16, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1); /* a helper ahead was refused while the head was held */
    CHECK(sc.rows == 16 * (uint64_t)ROWS);
    fprintf(stderr, "  held ahead: peak %ld KiB of %zu KiB, %ld deferred\n", atomic_load(&b.peak) >> 10,
            mo.max_held_bytes >> 10, atomic_load(&b.deferred));
    /* each helper takes its result's 384 KiB before the check against max_held and gives it back when refused */
    CHECK(atomic_load(&b.peak) <= (long)mo.max_held_bytes + 8 * (400 << 10));
    CHECK(atomic_load(&b.deferred) >= 1 && atomic_load(&b.out) == 0); /* refused, not merely held less */

    /* P-10 regression: after max_held pressure sets headonly, draining held back under max_held / 2 recovers
     * parallel lookahead for subsequent small series (calls[i] == 1 means collected ahead by a helper). */
    tsdb_sid rec_list[32];
    for (int i = 0; i < 8; i++)
        rec_list[i] = good[i];
    for (int i = 8; i < 32; i++)
        rec_list[i] = tiny;
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    sc.gate = &b.deferred;
    sc.gate2_idx = 8;
    sc.gate2 = &b.small_takes;
    OK(tsdb_query_multi(db, &qv, rec_list, 32, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1);  /* headonly was tripped during the heavy prefix */
    CHECK(sc.gate2_hit == 1); /* helpers resumed running small series ahead once held drained */
    CHECK(sc.rows == 8 * (uint64_t)ROWS + 24 * 10);
    int ahead_after = 0;
    for (int i = 8; i < 32; i++)
        ahead_after += sc.calls[i] == 1;
    CHECK(ahead_after >= 1);
    CHECK(atomic_load(&b.out) == 0);

    /* P-10 regression: transient external budget_take refusal while held == 0 honors the W-series cooldown and
     * recovers parallel lookahead afterward. Use 2 threads (1 helper, W = 4) with an atomic deny flag cleared at
     * index 1 so zero takes can succeed before recovery and zero can fail after cooldown ends at head == 4. */
    tsdb_sid ext_list[40];
    for (int i = 0; i < 40; i++)
        ext_list[i] = tiny;
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    atomic_store(&b.deny, 1);
    mo.threads = 2; /* 1 helper, W = 4 */
    mo.max_held_bytes = 0;
    sc.gate = &b.deferred;
    sc.clear_deny = &b.deny;
    sc.gate2_idx = 5; /* past cooldown (headonly_at == 4) */
    sc.gate2 = &b.small_takes;
    OK(tsdb_query_multi(db, &qv, ext_list, 40, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1);
    CHECK(sc.gate2_hit == 1);
    CHECK(sc.rows == 40 * 10);
    for (int i = 0; i < 4; i++)
        CHECK(sc.calls[i] > 1); /* series 0..3 ran at the head during the W = 4 cooldown */
    ahead_after = 0;
    for (int i = 4; i < 40; i++)
        ahead_after += sc.calls[i] == 1;
    CHECK(ahead_after >= 1);
    CHECK(atomic_load(&b.out) == 0);
    mo.threads = 8;
    mo.max_held_bytes = 0;

    /* bucket accumulators over multi_defer_bytes ahead of the head defer to its turn, before allocating */
    size_t sb = multi_defer_bytes;
    multi_defer_bytes = 64 << 10;
    tsdb_multi_query qb = {.kind = TSDB_MULTI_BUCKETS, .start = INT64_MIN, .end = INT64_MAX, .interval_ms = 1000};
    list[0] = good[0];
    for (int i = 1; i < 9; i++)
        list[i] = wide;
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    sc.gate = &b.deferred;
    OK(tsdb_query_multi(db, &qb, list, 9, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1);
    multi_defer_bytes = sb;
    for (int i = 0; i < 9; i++)
        CHECK(sc.status[i] == 0);
    tsdb_bucket *one;
    size_t n0, nw;
    OK(tsdb_query_agg_ex(db, good[0], qb.start, qb.end, qb.interval_ms, NULL, &one, &n0));
    tsdb_free(one);
    OK(tsdb_query_agg_ex(db, wide, qb.start, qb.end, qb.interval_ms, NULL, &one, &nw));
    tsdb_free(one);
    CHECK(sc.rows == n0 + 8 * nw);
    CHECK(atomic_load(&b.deferred) >= 1);

    /* so does LTTB's buffer of two buckets: 3 points of 20,000 rows buffer 2 x 20,000 points (640 KiB) */
    multi_defer_bytes = 64 << 10;
    tsdb_multi_query ql = {.kind = TSDB_MULTI_LTTB, .start = INT64_MIN, .end = INT64_MAX, .threshold = 3};
    for (int i = 0; i < 9; i++)
        list[i] = good[i % 8];
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    sc.gate = &b.deferred;
    OK(tsdb_query_multi(db, &ql, list, 9, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1);
    multi_defer_bytes = sb;
    for (int i = 0; i < 9; i++)
        CHECK(sc.status[i] == 0);
    CHECK(sc.rows == 9 * 3);
    fprintf(stderr, "  LTTB ahead: %ld deferred\n", atomic_load(&b.deferred));
    CHECK(atomic_load(&b.deferred) >= 1);

    /* TRIM keeps a series' bounds within one request's: 49 hourly bounds, of which 5.6 hours of rows need 7 */
    int64_t hb[49];
    for (int i = 0; i < 49; i++)
        hb[i] = T0 - 24 * 3600000LL + (int64_t)i * 3600000;
    size_t sm = multi_max_bounds;
    multi_max_bounds = 8;
    tsdb_multi_query qt = {.kind = TSDB_MULTI_BUCKETS, .start = INT64_MIN, .end = INT64_MAX, .bounds = hb,
                           .nbounds = 49, .trim = TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI};
    OK(tsdb_query_bounds(db, good[0], qt.start, qt.end, hb, 49, NULL, &one, &n0));
    tsdb_free(one);
    CHECK(n0 == 6);
    for (int trim = 0; trim < 3; trim++) {
        qt.trim = trim == 0 ? TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI : trim == 1 ? TSDB_MULTI_TRIM_LO
                                                                                    : TSDB_MULTI_TRIM_HI;
        memset(&sc, 0, sizeof sc);
        sc.gate = &gate_open; /* no budget here: the head need not be slow */
        OK(tsdb_query_multi(db, &qt, good, 8, NULL, slow_head, &sc));
        for (int i = 0; i < 8; i++)
            CHECK(sc.status[i] == (trim == 0 ? 0 : TSDB_ERR_TOO_MANY_BUCKETS));
        CHECK(sc.rows == (trim == 0 ? 8 * n0 : 0));
    }
    multi_max_bounds = sm;
    OK(tsdb_close(db));

    /* threads past request_threads are clamped to it: with 2, at most W = 4 results (384 KiB each) wait ahead */
    o.request_threads = 2;
    OK(tsdb_open(r, &o, &db));
    for (int i = 0; i < 16; i++)
        list[i] = good[i % 8];
    memset(&b, 0, sizeof b);
    memset(&sc, 0, sizeof sc);
    mo.threads = 32;
    sc.gate = &b.peak; /* hold the head until a result waits ahead */
    OK(tsdb_query_multi(db, &qv, list, 16, &mo, slow_head, &sc));
    CHECK(sc.gate_hit == 1);
    CHECK(sc.rows == 16 * (uint64_t)ROWS);
    fprintf(stderr, "  threads 32 of 2: peak %ld KiB ahead\n", atomic_load(&b.peak) >> 10);
    CHECK(atomic_load(&b.peak) > 0 && atomic_load(&b.peak) <= 4 * (400 << 10));
    OK(tsdb_close(db));
    free(ts);
    free(v);
    if (system(cmd)) {
    }
}

/* P-29 + P-36: multi-series over >64 parts (heap & inline snapshot_cut, uniform & per-series ranges,
 * tombstones, memtable rows, TWA with/without max_gap, and collect_fn zero-copy bucket transfer with budget hooks). */
static void many_parts_and_collect(const char *base)
{
    char d0[600], d1[600], cmd[1400];
    snprintf(d0, sizeof d0, "%s/test_multi_mp0-%d", base, (int)getpid());
    snprintf(d1, sizeof d1, "%s/test_multi_mp1-%d", base, (int)getpid());
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", d0, d1);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 8;
    o.granule_rows = 64;
    o.partition_ms = 86400000;
    tsdb *db = NULL;
    OK(tsdb_open(d0, &o, &db));
    const size_t NS = 12;
    tsdb_sid sids[12];
    for (size_t i = 0; i < NS; i++) {
        char nm[32];
        snprintf(nm, sizeof nm, "mp_%zu", i);
        OK(tsdb_series_create(db, nm, (tsdb_type)(i % 4), i >= 6 ? d1 : NULL, &sids[i]));
    }
    /* 70 disjoint daily parts (> 64 inline_parts threshold) */
    for (int p = 0; p < 70; p++) {
        int64_t b = (int64_t)p * 86400000LL;
        for (size_t i = 0; i < NS; i++) {
            int64_t ts[4] = {b + 1000, b + 61000, b + 121000, b + 181000};
            put(db, sids[i], (tsdb_type)(i % 4), ts, 4, p + (int)i, p % 5 == 0);
        }
        OK(tsdb_flush(db));
    }
    /* Tombstones on both volumes + active memtable rows */
    OK(tsdb_delete_range(db, sids[0], 10LL * 86400000LL, 12LL * 86400000LL));
    OK(tsdb_delete_range(db, sids[7], 30LL * 86400000LL, 32LL * 86400000LL));
    for (size_t i = 0; i < NS; i++) {
        int64_t ts[2] = {70LL * 86400000LL + 1000, 70LL * 86400000LL + 61000};
        put(db, sids[i], (tsdb_type)(i % 4), ts, 2, 999 + (int)i, 0);
    }

    budget bgt = {0};
    tsdb_multi_opts mo = {.threads = 4, .max_held_bytes = 4096, .budget_take = b_take, .budget_give = b_give,
                          .hook_ctx = &bgt};
    /* 1. Uniform full range (> 64 parts), BUCKETS + SPREAD + TWA (max_gap=0 and max_gap>0) via collect */
    const int kinds_list[4] = {TSDB_MULTI_BUCKETS, TSDB_MULTI_SPREAD, TSDB_MULTI_TWA, TSDB_MULTI_TWA};
    for (int k = 0; k < 4; k++) {
        tsdb_multi_query mq = {.kind = kinds_list[k], .start = 0, .end = 71LL * 86400000LL, .interval_ms = 86400000};
        if (k == 3)
            mq.twa.max_gap_ms = 120000;
        atomic_store(&bgt.out, 0);
        tsdb_series_result *res = NULL;
        OK(tsdb_query_multi_collect(db, &mq, sids, NS, &mo, &res));
        CHECK(atomic_load(&bgt.out) == 0); /* zero-copy transfer still released full budget */
        for (size_t i = 0; i < NS; i++) {
            CHECK(res[i].status == 0);
            if (mq.kind == TSDB_MULTI_BUCKETS) {
                tsdb_bucket *ref = NULL;
                size_t nr = 0;
                OK(tsdb_query_agg_ex(db, sids[i], mq.start, mq.end, mq.interval_ms, NULL, &ref, &nr));
                CHECK(res[i].n == nr && (nr == 0 || memcmp(res[i].buckets, ref, nr * sizeof *ref) == 0));
                free(ref);
            } else if (mq.kind == TSDB_MULTI_SPREAD) {
                tsdb_spread_bucket *ref = NULL;
                size_t nr = 0;
                OK(tsdb_query_spread(db, sids[i], mq.start, mq.end, mq.interval_ms, NULL, &ref, &nr));
                CHECK(res[i].n == nr && (nr == 0 || memcmp(res[i].buckets, ref, nr * sizeof *ref) == 0));
                free(ref);
            } else {
                tsdb_twa_bucket *ref = NULL;
                size_t nr = 0;
                OK(tsdb_query_twa(db, sids[i], mq.start, mq.end, mq.interval_ms, &mq.twa, &ref, &nr));
                CHECK(res[i].n == nr && (nr == 0 || memcmp(res[i].buckets, ref, nr * sizeof *ref) == 0));
                free(ref);
            }
        }
        tsdb_series_results_free(res, NS);
    }

    /* 2. Narrow uniform range (2 parts out of 70) + per-series starts/ends (non-uniform) */
    int64_t starts[12], ends[12];
    for (size_t i = 0; i < NS; i++) {
        starts[i] = (int64_t)(i * 5) * 86400000LL;
        ends[i] = starts[i] + 3LL * 86400000LL;
    }
    tsdb_multi_query mq_var = {.kind = TSDB_MULTI_BUCKETS, .starts = starts, .ends = ends, .interval_ms = 60000};
    tsdb_series_result *vres = NULL;
    OK(tsdb_query_multi_collect(db, &mq_var, sids, NS, &mo, &vres));
    CHECK(atomic_load(&bgt.out) == 0);
    for (size_t i = 0; i < NS; i++) {
        tsdb_bucket *ref = NULL;
        size_t nr = 0;
        OK(tsdb_query_agg_ex(db, sids[i], starts[i], ends[i], 60000, NULL, &ref, &nr));
        CHECK(vres[i].status == 0 && vres[i].n == nr &&
              (nr == 0 || memcmp(vres[i].buckets, ref, nr * sizeof *ref) == 0));
        free(ref);
    }
    tsdb_series_results_free(vres, NS);

    /* 3. max_rows abort mid-collect: must not leak transferred or untransferred buckets */
    tsdb_multi_opts mo_cut = {.threads = 4, .max_rows = 5, .budget_take = b_take, .budget_give = b_give,
                              .hook_ctx = &bgt};
    tsdb_multi_query mq_cut = {.kind = TSDB_MULTI_BUCKETS, .start = 0, .end = 71LL * 86400000LL, .interval_ms = 60000};
    tsdb_series_result *cres = NULL;
    CHECK(tsdb_query_multi_collect(db, &mq_cut, sids, NS, &mo_cut, &cres) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(atomic_load(&bgt.out) == 0);
    tsdb_series_results_free(cres, NS);

    OK(tsdb_close(db));
    if (system(cmd)) {
    }
}

/* Regression (route_q eng_ref leak): when a thread inside tsdb_query_multi has volume v cached in
 * cur_route (cache->depth == 0) and the next series on volume v has loc >= eng_series_count(cache->e)
 * (a newly created series on a read-only follower or concurrent writer), route_q must release the
 * cached eng_ref before falling through to route_opt; otherwise the previous ref is overwritten and
 * leaked permanently, hanging tsdb_volume_idle / reopen. */
typedef struct rc_creator {
    tsdb *db;
    const char *vol_dir;
    atomic_int stop;
    atomic_uint created;
} rc_creator;

static void *rc_create_thread(void *arg)
{
    rc_creator *c = arg;
    for (unsigned i = 0; i < 100 && !atomic_load(&c->stop); i++) {
        char name[64];
        snprintf(name, sizeof name, "rc.conc.%u", i);
        tsdb_sid id;
        OK(tsdb_series_at(c->db, name, c->vol_dir, &id));
        atomic_fetch_add(&c->created, 1);
    }
    return NULL;
}

static void route_cache_reload(const char *base)
{
    char r[512], v1[512], cmd[1200];
    snprintf(r, sizeof r, "%s/test_multi-rc-%d-root", base, (int)getpid());
    snprintf(v1, sizeof v1, "%s/test_multi-rc-%d-vol1", base, (int)getpid());
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", r, v1);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 4;
    o.granule_rows = 128;

    tsdb *w;
    OK(tsdb_open(r, &o, &w));
    tsdb_sid s0, s1, s2;
    OK(tsdb_series_at(w, "rc.0", v1, &s0));
    int64_t ts[10];
    float vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = T0 + i * 1000;
        vals[i] = (float)(i + 1);
    }
    OK(tsdb_insert_series(w, s0, ts, vals, 10));
    OK(tsdb_flush(w));

    /* Open read-only handle (no background follow thread) so its SERIES count on volume 1 stays at 1. */
    tsdb_options fo = o;
    fo.read_only = 1;
    fo.follow = 0;
    tsdb *f;
    OK(tsdb_open(r, &fo, &f));

    /* Create a new series on the same volume in the writer and flush it. */
    OK(tsdb_series_at(w, "rc.1", v1, &s1));
    OK(tsdb_insert_series(w, s1, ts, vals, 10));
    OK(tsdb_flush(w));

    /* Series 0 caches volume 1 in cur_route (depth returns to 0 after collect_fn); series 1 hits the
     * loc >= eng_series_count(cache->e) miss path on the same volume and reloads SERIES via route_opt.
     * The call's cut for volume 1 was taken on series 0 (before route_opt's eng_refresh), so series 1
     * resolves cleanly with status 0 and its rows appear on the next call. */
    tsdb_sid sids2[2] = {s0, s1};
    tsdb_multi_query q = {.kind = TSDB_MULTI_VALUES, .start = INT64_MIN, .end = INT64_MAX};
    tsdb_multi_opts mo1 = {.threads = 1};
    tsdb_series_result *out = NULL;
    OK(tsdb_query_multi_collect(f, &q, sids2, 2, &mo1, &out));
    CHECK(out[0].status == 0 && out[0].n == 10);
    CHECK(out[1].status == 0);
    tsdb_series_results_free(out, 2);

    /* A leaked eng_ref in route_q keeps e->refs > 0 forever and makes tsdb_volume_idle time out. */
    OK(tsdb_volume_quiesce(f, 1));
    CHECK(tsdb_volume_idle(f, 1, 500) == 0);
    OK(tsdb_volume_resume(f, 1));

    /* Also exercise the multi-threaded bucket path with another newly created series on volume 1. */
    OK(tsdb_series_at(w, "rc.2", v1, &s2));
    OK(tsdb_insert_series(w, s2, ts, vals, 10));
    OK(tsdb_flush(w));
    tsdb_sid sids3[3] = {s0, s1, s2};
    tsdb_multi_query qb = {.kind = TSDB_MULTI_BUCKETS, .start = T0, .end = T0 + 20000, .interval_ms = 5000};
    tsdb_multi_opts mo4 = {.threads = 4};
    out = NULL;
    OK(tsdb_query_multi_collect(f, &qb, sids3, 3, &mo4, &out));
    CHECK(out[0].status == 0 && out[0].n == 2);
    CHECK(out[1].status == 0 && out[1].n == 2);
    CHECK(out[2].status == 0);
    tsdb_series_results_free(out, 3);
    OK(tsdb_volume_quiesce(f, 1));
    CHECK(tsdb_volume_idle(f, 1, 500) == 0);
    OK(tsdb_close(f));

    /* Concurrent series creation on a writer while tsdb_query_multi queries across cached volume 1. */
    rc_creator cr = {.db = w, .vol_dir = v1};
    atomic_init(&cr.stop, 0);
    atomic_init(&cr.created, 0);
    pthread_t cth;
    CHECK(pthread_create(&cth, NULL, rc_create_thread, &cr) == 0);
    for (int iter = 0; iter < 50; iter++) {
        unsigned cur = atomic_load(&cr.created);
        tsdb_sid pair[2] = {s0, TSDB_SID(1, 3 + cur)};
        out = NULL;
        OK(tsdb_query_multi_collect(w, &q, pair, 2, &mo4, &out));
        CHECK(out[0].status == 0 && out[0].n == 10);
        tsdb_series_results_free(out, 2);
    }
    atomic_store(&cr.stop, 1);
    pthread_join(cth, NULL);
    OK(tsdb_volume_quiesce(w, 1));
    CHECK(tsdb_volume_idle(w, 1, 500) == 0);
    OK(tsdb_close(w));

    if (system(cmd)) {
    }
}

/* Regression (bq_dense threads == 1 cancel): single-threaded bq_dense must still honour
 * sched_cancel() per granule when cur_cuts != NULL (i.e. inside tsdb_query_multi). */
static void dense_cancel_single(const char *base)
{
    char r[512], cmd[1200];
    snprintf(r, sizeof r, "%s/test_multi-dc-%d", base, (int)getpid());
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", r);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 4;
    o.granule_rows = 64;

    tsdb *db;
    OK(tsdb_open(r, &o, &db));
    tsdb_sid s0, s1;
    OK(tsdb_series(db, "dc.small", &s0));
    OK(tsdb_series(db, "dc.heavy", &s1));

    const size_t N = 200 * 64; /* 200 granules, each spanning >6 buckets at interval 1000ms -> all decoded */
    int64_t *ts = malloc(N * sizeof *ts);
    float *vals = malloc(N * sizeof *vals);
    CHECK(ts && vals);
    for (size_t i = 0; i < N; i++) {
        ts[i] = T0 + (int64_t)i * 100;
        vals[i] = (float)(i % 100);
    }
    OK(tsdb_insert_series(db, s0, ts, vals, 10));
    OK(tsdb_insert_series(db, s1, ts, vals, N));
    OK(tsdb_flush(db));
    free(ts);
    free(vals);

    /* Deterministic check: pre-cancelled group with cur_cuts != NULL and threads == 1 forced. */
    uint64_t saved_rpt = query_rows_per_thread;
    query_rows_per_thread = UINT64_MAX;
    qcuts cuts;
    qcuts_init_range(&cuts, true, T0, T0 + (int64_t)N * 100 + 1000);
    qrun qr;
    query_run_begin(db, &qr, 1);
    qcuts *saved_cuts = cur_cuts;
    cur_cuts = &cuts;
    sched_cancel(&qr.g);
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    int rc = tsdb_query_agg_ex(db, s1, T0, T0 + (int64_t)N * 100 + 1000, 1000, NULL, &b, &nb);
    cur_cuts = saved_cuts;
    query_run_end(&qr, -1, 0);
    qcuts_free(&cuts);
    free(b);
    CHECK(rc == TSDB_ERR_STOPPED);
    tsdb_query_stats st;
    tsdb_last_query_stats(&st);
    CHECK(st.rows_decoded < N);

    /* End-to-end tsdb_query_multi cancellation on dense buckets with threads == 1 per series. */
    tsdb_sid sids[2] = {s0, s1};
    tsdb_multi_query mq = {.kind = TSDB_MULTI_BUCKETS, .start = T0, .end = T0 + (int64_t)N * 100 + 1000,
                           .interval_ms = 1000};
    tsdb_multi_opts mo = {.threads = 2};
    counter c = {.stop_at = 1};
    CHECK(tsdb_query_multi(db, &mq, sids, 2, &mo, count_fn, &c) == TSDB_ERR_STOPPED);
    CHECK(c.lasts == 1 && c.last_index == 0);
    query_rows_per_thread = saved_rpt;

    OK(tsdb_close(db));
    if (system(cmd)) {
    }
}

int main(int argc, char **argv)
{
    th_watchdog("test_multi", 1200);
    const char *base = argc > 1 ? argv[1] : "/tmp";
    many_parts_and_collect(base);
    printf("  >64 parts cut & zero-copy collect: ok\n");
    route_cache_reload(base);
    printf("  route_cache reload & quiesce/idle: ok\n");
    dense_cancel_single(base);
    printf("  bq_dense threads==1 cancel under cur_cuts: ok\n");
    snprintf(root, sizeof root, "%s/test_multi-%d", base, (int)getpid());
    snprintf(vol2, sizeof vol2, "%s/test_multi-%d-vol2", base, (int)getpid());
    char cmd[1200];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", root, vol2);
    if (system(cmd)) {
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0; /* overlaps stay unmerged */
    o.query_threads = 32;
    o.clock_ms = test_clock;
    o.granule_rows = 1024;
    clock_now = T0;
    tsdb *db;
    OK(tsdb_open(root, &o, &db));
    fill(db);
    /* every series, a duplicate, an unknown id, the big one */
    for (size_t i = 0; i < nids; i++)
        list[nlist++] = ids[i];
    list[nlist++] = ids[3];
    list[nlist++] = TSDB_SID(0, 999999); /* well formed: a truncated id is INVALID */
    list[nlist++] = big;
    list[nlist++] = ids[0];
    {
        /* the big series over 4 M buckets: its own status */
        tsdb_multi_query q = {.kind = TSDB_MULTI_BUCKETS, .start = INT64_MIN, .end = INT64_MAX, .interval_ms = 1};
        tsdb_series_result *out;
        OK(tsdb_query_multi_collect(db, &q, list, nlist, NULL, &out));
        CHECK(out[nlist - 2].status == TSDB_ERR_TOO_MANY_BUCKETS);
        CHECK(out[nlist - 3].status == 0 && out[nlist - 3].n == 0); /* unknown id */
        tsdb_series_results_free(out, nlist);
        compare(db, &q, NULL, "big");
        q.kind = TSDB_MULTI_TWA;
        compare(db, &q, NULL, "big twa");
    }
    kinds(db);
    printf("  kinds: equal to the single calls\n");
    control(db);
    printf("  stop, cancel, max_rows, statistics\n");
    OK(tsdb_close(db));
    /* again with a WAL synced on every write: rows are visible once durable */
    o.fsync = 1;
    o.merge_threads = 2;
    o.flush_interval_ms = 50;
    OK(tsdb_open(root, &o, &db));
    cuts(db, 2.0);
    OK(tsdb_close(db));
    many_volumes(base);
    printf("  %d volumes in one request\n", 12);
    bounds(base);
    printf("  held results, deferral and failures ahead\n");
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", root, vol2);
    if (system(cmd)) {
    }
    printf("test_multi: ok\n");
    return 0;
}
