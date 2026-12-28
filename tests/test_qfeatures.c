/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The value filter, the first and last values of a bucket, and resampling, against models.
 *
 * Random data of every type (duplicate timestamps kept or unique, counters), written as large inserts, small ones,
 * replaces and deletes, with nulls, NaN, infinities, int64 values past 2^53, flushed, merged or left in the memtable.
 * An unfiltered tsdb_query_values over everything is the reference; every query here is computed from those rows by
 * the plainest code there is and compared: rows, counts, extrema, integer sums and ends exactly, float sums within
 * rounding, and the interpolations with a second implementation written from the published formulas.
 *
 * test_qfeatures [DIR] [--mutant NAME]: a planted bug (rs_test_mutant, vf_test_mutant), which must make a check fail.
 */
#include "internal.h"

#include "seed.h"
#include "tsdb_calendar.h"
#include "watchdog.h"

#include <math.h>
#include <stdlib.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                                              \
    do {                                                                                                         \
        if (!(cond)) {                                                                                           \
            if (failures++ < 20)                                                                                 \
                fprintf(stderr, "%s:%d: CHECK failed: %s [%s]\n", __FILE__, __LINE__, #cond, where);             \
        }                                                                                                        \
    } while (0)
#define OK(expr)                                                                                                 \
    do {                                                                                                         \
        int rc_ = (expr);                                                                                        \
        if (rc_ != 0) {                                                                                          \
            fprintf(stderr, "%s:%d: %s -> %s [%s]\n", __FILE__, __LINE__, #expr, tsdb_strerror(rc_), where);     \
            exit(1);                                                                                             \
        }                                                                                                        \
    } while (0)

static char where[256];
static uint64_t rng;
static uint64_t rnd(void)
{
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    return rng;
}
static size_t pick(size_t n) { return (size_t)(rnd() >> 11) % n; }

typedef struct col {
    int type;
    size_t n, cap;
    int64_t *ts;
    uint64_t *v; /* slots: the bits of the value, zero-extended */
    bool *ok;
} col;

static void col_free(col *c)
{
    free(c->ts);
    free(c->v);
    free(c->ok);
    memset(c, 0, sizeof *c);
}

static void col_add(col *c, int64_t ts, uint64_t v, bool ok)
{
    if (c->n == c->cap) {
        c->cap = c->cap ? 2 * c->cap : 1024;
        c->ts = realloc(c->ts, c->cap * sizeof *c->ts);
        c->v = realloc(c->v, c->cap * sizeof *c->v);
        c->ok = realloc(c->ok, c->cap * sizeof *c->ok);
    }
    c->ts[c->n] = ts;
    c->v[c->n] = ok ? v : 0;
    c->ok[c->n++] = ok;
}

static int col_fn(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    col *c = ctx;
    c->type = v->type;
    for (size_t i = 0; i < n; i++) {
        uint64_t x = 0;
        switch (v->type) {
        case TSDB_BOOL: x = ((const uint8_t *)v->values)[i]; break;
        case TSDB_FLOAT32:
        case TSDB_STATE: x = ((const uint32_t *)v->values)[i]; break;
        default: x = ((const uint64_t *)v->values)[i]; break;
        }
        col_add(c, ts[i], x, !v->valid || (v->valid[i >> 3] >> (i & 7) & 1));
    }
    return 0;
}

static double num(int type, uint64_t v)
{
    if (type == TSDB_FLOAT32) {
        uint32_t u = (uint32_t)v;
        float f;
        memcpy(&f, &u, 4);
        return (double)f;
    }
    if (type == TSDB_FLOAT64) {
        double d;
        memcpy(&d, &v, 8);
        return d;
    }
    return (double)(int64_t)v;
}

/* ---------------------------------------------------------------- the data */

#define T0 1704067200000LL
#define SPAN (6 * 86400000LL)

static uint64_t rand_value(int type, int shape, size_t i)
{
    double x = shape == 0 ? (double)((int64_t)pick(2001) - 1000) / 10 : 50 + 40 * sin((double)i / 90) + (double)pick(9) / 10;
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) {
        size_t k = shape == 0 ? pick(200) : 9;
        if (k == 0)
            x = NAN;
        else if (k == 1)
            x = INFINITY;
        else if (k == 2)
            x = -INFINITY;
        else if (k == 3)
            x = -0.0;
        if (type == TSDB_FLOAT32) {
            float f = (float)x;
            uint32_t u;
            memcpy(&u, &f, 4);
            return u;
        }
        uint64_t u;
        memcpy(&u, &x, 8);
        return u;
    }
    if (type == TSDB_BOOL)
        return shape ? (i / 700) & 1 : pick(2);
    if (type == TSDB_STATE)
        return 1 + (shape ? (i / 500) % 3 : pick(3));
    int64_t v = (int64_t)x;
    if (shape == 2 && type == TSDB_INT64) /* neighbours no double tells apart */
        v = ((int64_t)1 << 53) + (int64_t)pick(5) + (int64_t)i / 64;
    return (uint64_t)v;
}

static void put(tsdb *db, tsdb_sid id, int type, int64_t t0, int64_t step, size_t n, int shape, bool nulls, bool dups,
                bool replace)
{
    int64_t *ts = malloc(n * sizeof *ts);
    uint64_t *v8 = malloc(n * 8);
    uint8_t *valid = malloc(n / 8 + 1);
    memset(valid, 0xff, n / 8 + 1);
    int64_t t = t0;
    for (size_t i = 0; i < n; i++) {
        ts[i] = t;
        t += dups && pick(4) == 0 ? 0 : 1 + (int64_t)pick((size_t)step * 2);
        uint64_t x = rand_value(type, shape, i);
        if (type == TSDB_BOOL)
            ((uint8_t *)v8)[i] = (uint8_t)x;
        else if (type == TSDB_FLOAT32 || type == TSDB_STATE)
            ((uint32_t *)v8)[i] = (uint32_t)x;
        else
            v8[i] = x;
        if (nulls && pick(10) == 0)
            valid[i >> 3] &= (uint8_t)~(1u << (i & 7));
    }
    tsdb_values v = {(tsdb_type)type, v8, nulls ? valid : NULL};
    if (replace)
        OK(tsdb_replace_range(db, id, t0, t + 1, ts, &v, n));
    else
        OK(tsdb_insert_series_values(db, id, ts, &v, n));
    free(ts);
    free(v8);
    free(valid);
}

static void fill(tsdb *db, tsdb_sid id, int type, int shape)
{
    bool nulls = type != TSDB_COUNTER && pick(3) != 0, dups = type != TSDB_COUNTER && pick(2);
    size_t rounds = 1 + pick(6);
    for (size_t r = 0; r < rounds; r++) {
        int64_t t0 = T0 + (int64_t)pick(SPAN);
        size_t n = 1 + pick(6000);
        put(db, id, type, t0, 1 + (int64_t)pick(40000), n, shape, nulls, dups, type != TSDB_COUNTER && pick(5) == 0);
        if (pick(3) == 0)
            OK(tsdb_flush(db));
        if (pick(5) == 0) {
            int64_t a = T0 + (int64_t)pick(SPAN);
            OK(tsdb_delete_range(db, id, a, a + (int64_t)pick(SPAN / 6)));
        }
        if (pick(6) == 0)
            OK(tsdb_optimize(db));
    }
}

/* -------------------------------------------------------------- the filter */

static bool match(int type, const tsdb_value_filter *f, uint64_t v)
{
    if (f->kind == TSDB_FILTER_NONE)
        return true;
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) {
        double x = num(type, v);
        if (f->kind == TSDB_FILTER_FLOAT)
            return x >= f->min && x <= f->max;
        /* long double holds every double and every int64 */
        return (f->imin == INT64_MIN ? x == x : (long double)x >= (long double)f->imin) &&
               (f->imax == INT64_MAX ? x == x : (long double)x <= (long double)f->imax);
    }
    int64_t x = (int64_t)v;
    if (f->kind == TSDB_FILTER_INT)
        return x >= f->imin && x <= f->imax;
    return (long double)x >= (long double)f->min && (long double)x <= (long double)f->max;
}

static tsdb_value_filter rand_filter(int type, const col *all)
{
    tsdb_value_filter f = {0};
    if (pick(4) == 0)
        return f;
    /* bounds that are values of the data half of the time: the ends are inclusive */
    double a = (double)((int64_t)pick(2400) - 1200) / 10, b = (double)((int64_t)pick(2400) - 1200) / 10;
    int64_t ia = (int64_t)pick(240) - 120, ib = (int64_t)pick(240) - 120;
    for (int k = 0; k < 2 && all->n; k++) {
        size_t i = pick(all->n);
        if (!all->ok[i] || pick(2))
            continue;
        double x = num(type, all->v[i]);
        if (x == x)
            *(k ? &b : &a) = x;
        if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64)
            *(k ? &ib : &ia) = (int64_t)all->v[i];
    }
    if (type == TSDB_BOOL || type == TSDB_STATE) {
        ia = ib = (int64_t)pick(type == TSDB_BOOL ? 2 : 5);
        a = b = (double)ia;
    }
    f.kind = pick(2) ? TSDB_FILTER_FLOAT : TSDB_FILTER_INT;
    f.min = MIN(a, b), f.max = MAX(a, b);
    f.imin = MIN(ia, ib), f.imax = MAX(ia, ib);
    if (type != TSDB_BOOL && type != TSDB_STATE) {
        if (pick(5) == 0)
            f.min = -INFINITY, f.imin = INT64_MIN;
        else if (pick(5) == 0)
            f.max = INFINITY, f.imax = INT64_MAX;
    }
    return f;
}

static void same_rows(const col *a, const col *b)
{
    CHECK(a->n == b->n);
    if (a->n != b->n)
        return;
    for (size_t i = 0; i < a->n; i++)
        if (a->ts[i] != b->ts[i] || a->ok[i] != b->ok[i] || a->v[i] != b->v[i]) {
            CHECK(!"the rows differ");
            return;
        }
}

static bool deq(double a, double b) { return a == b || (a != a && b != b); }

static bool near_sum(double a, double b, double scale)
{
    return deq(a, b) || fabs(a - b) <= 1e-9 * (scale + 1);
}

/* the rows of [s, e) that match, oldest first */
static col model(const col *all, const tsdb_value_filter *f, int64_t s, int64_t e)
{
    col m = {.type = all->type};
    for (size_t i = 0; i < all->n; i++)
        if (all->ts[i] >= s && all->ts[i] < e &&
            (f->kind == TSDB_FILTER_NONE || (all->ok[i] && match(all->type, f, all->v[i]))))
            col_add(&m, all->ts[i], all->v[i], all->ok[i]);
    return m;
}

static void check_buckets(int type, const col *m, const int64_t *bounds, size_t nb, int64_t iv, int64_t s, bool desc,
                          size_t limit, const void *out, size_t n, size_t row)
{
    tsdb_first_last_bucket *want = calloc(m->n + 1, sizeof *want);
    double *scale = calloc(m->n + 1, sizeof *scale);
    size_t k = 0;
    __int128 isum = 0;
    bool integer = type == TSDB_INT64 || type == TSDB_COUNTER || type == TSDB_BOOL;
    for (size_t i = 0; i <= m->n; i++) {
        int64_t b = 0;
        if (i < m->n) {
            int64_t t = m->ts[i];
            if (bounds) {
                size_t x = 0;
                while (x + 1 < nb && bounds[x + 1] <= t)
                    x++;
                b = bounds[x];
            } else
                b = iv ? t - ((t % iv) + iv) % iv : s;
        }
        if (k && integer && (i == m->n || want[k - 1].b.start != b)) {
            tsdb_first_last_bucket *w = &want[k - 1];
            w->b.isum = isum > INT64_MAX ? INT64_MAX : isum < INT64_MIN ? INT64_MIN : (int64_t)isum;
            isum = 0;
        }
        if (i == m->n)
            break;
        if (!k || want[k - 1].b.start != b) {
            want[k++] = (tsdb_first_last_bucket){.b = {.start = b, .min = NAN, .max = NAN}, .first = NAN, .last = NAN};
            if (type == TSDB_STATE)
                want[k - 1].b.sum = NAN;
        }
        if (!m->ok[i])
            continue;
        tsdb_first_last_bucket *w = &want[k - 1];
        double x = num(type, m->v[i]);
        if (!w->b.count++)
            w->first_ts = m->ts[i], w->first = type == TSDB_STATE ? NAN : x,
            w->ifirst = integer || type == TSDB_STATE ? (int64_t)m->v[i] : 0;
        w->last_ts = m->ts[i], w->last = type == TSDB_STATE ? NAN : x;
        w->ilast = integer || type == TSDB_STATE ? (int64_t)m->v[i] : 0;
        if (type == TSDB_STATE)
            continue;
        w->b.sum += x;
        scale[k - 1] += isfinite(x) ? fabs(x) : 0;
        if (!(w->b.min <= x))
            w->b.min = x == x ? x : w->b.min;
        if (!(w->b.max >= x))
            w->b.max = x == x ? x : w->b.max;
        if (integer) {
            int64_t v = (int64_t)m->v[i];
            isum += v;
            if (w->b.count == 1 || v < w->b.imin)
                w->b.imin = v;
            if (w->b.count == 1 || v > w->b.imax)
                w->b.imax = v;
        }
    }
    size_t nw = limit && limit < k ? limit : k;
    CHECK(n == nw);
    for (size_t i = 0; n == nw && i < n; i++) {
        size_t wi = desc ? k - 1 - i : i;
        const tsdb_first_last_bucket *w = &want[wi];
        const tsdb_first_last_bucket *g = (const void *)((const char *)out + i * row);
        CHECK(g->b.start == w->b.start);
        CHECK(g->b.count == w->b.count);
        if (type != TSDB_STATE) {
            CHECK(near_sum(g->b.sum, w->b.sum, scale[wi]) || type == TSDB_INT64);
            if (w->b.count)
                CHECK(deq(g->b.min, w->b.min) && deq(g->b.max, w->b.max));
        }
        if (integer && w->b.count)
            CHECK(g->b.isum == w->b.isum && g->b.imin == w->b.imin && g->b.imax == w->b.imax);
        if (row == sizeof *g) {
            CHECK(g->first_ts == w->first_ts && g->last_ts == w->last_ts);
            CHECK(deq(g->first, w->first) && deq(g->last, w->last));
            CHECK(g->ifirst == w->ifirst && g->ilast == w->ilast);
        }
        if (failures)
            break;
    }
    free(want);
    free(scale);
}

static void one_filter(tsdb *db, tsdb_sid id, const col *all)
{
    int type = all->type;
    tsdb_query_opts o = {.order = pick(2) ? TSDB_DESC : TSDB_ASC, .limit = pick(2) ? 0 : 1 + pick(40)};
    o.filter = rand_filter(type, all);
    int64_t s = pick(4) ? T0 + (int64_t)pick(SPAN * 2) - SPAN / 2 : TSDB_TS_MIN;
    int64_t e = pick(4) ? T0 + (int64_t)pick(SPAN * 2) - SPAN / 2 : TSDB_TS_MAX;
    if (s > e) {
        int64_t x = s;
        s = e, e = x;
    }
    bool desc = o.order == TSDB_DESC;
    snprintf(where, sizeof where, "type %d filter %d [%g, %g] [%" PRId64 ", %" PRId64 "] range [%" PRId64 ", %" PRId64
             ") %s limit %zu", type, o.filter.kind, o.filter.min, o.filter.max, o.filter.imin,
             o.filter.imax, s, e, desc ? "desc" : "asc", o.limit);
    col m = model(all, &o.filter, s, e);

    /* raw rows */
    col got = {.type = type}, want = {.type = type};
    OK(tsdb_query_values(db, id, s, e, &o, col_fn, &got));
    size_t n = o.limit ? MIN(o.limit, m.n) : m.n;
    for (size_t i = 0; i < n; i++) {
        size_t k = desc ? m.n - 1 - i : i;
        col_add(&want, m.ts[k], m.v[k], m.ok[k]);
    }
    same_rows(&got, &want);
    col_free(&got);
    /* LTTB with room for every row is those rows; with less it returns as many as asked for, of the matching ones */
    if (m.n >= 3 && type != TSDB_STATE) {
        tsdb_query_opts lo = {.filter = o.filter};
        OK(tsdb_query_lttb_ex(db, id, s, e, m.n + 3, &lo, col_fn, &got));
        col pts = {.type = type}; /* nulls, NaN and infinities are no points */
        for (size_t i = 0; i < m.n; i++)
            if (m.ok[i] && isfinite(num(type, m.v[i])))
                col_add(&pts, m.ts[i], m.v[i], true);
        same_rows(&got, &pts);
        col_free(&pts);
        col_free(&got);
        size_t th = 3 + pick(50);
        OK(tsdb_query_lttb_ex(db, id, s, e, th, &lo, col_fn, &got));
        CHECK(got.n <= MAX(th, (size_t)3) && got.n <= m.n);
        for (size_t i = 0; i < got.n && o.filter.kind; i++)
            CHECK(got.ok[i] && match(type, &o.filter, got.v[i]));
        col_free(&got);
    }
    col_free(&want);

    /* buckets: plain, spread and first-last; one bucket, intervals, bounds */
    static const int64_t ivs[] = {0, 60000, 3600000, 7 * 3600000 + 1, 86400000};
    int64_t iv = ivs[pick(5)];
    size_t nb = pick(2) ? 1 + pick(30) : 0;
    int64_t bounds[32];
    for (size_t i = 0; i < nb; i++)
        bounds[i] = i ? bounds[i - 1] + 1 + (int64_t)pick(SPAN / 12) : s == TSDB_TS_MIN ? T0 : s;
    col bm = {0};
    const col *use = &m;
    if (nb) { /* rows before the first bound belong to no bucket */
        bm = model(&m, &(tsdb_value_filter){0}, bounds[0], TSDB_TS_MAX);
        bm.type = type;
        use = &bm;
    }
    void *out;
    size_t nout;
    tsdb_first_last_bucket *fl;
    tsdb_bucket *pb;
    if (nb)
        OK(tsdb_query_first_last_bounds(db, id, s, e, bounds, nb, &o, &fl, &nout));
    else
        OK(tsdb_query_first_last(db, id, s, e, iv, &o, &fl, &nout));
    check_buckets(type, use, nb ? bounds : NULL, nb, iv, s, desc, o.limit, fl, nout, sizeof *fl);
    if (nb)
        OK(tsdb_query_bounds(db, id, s, e, bounds, nb, &o, &pb, &nout));
    else
        OK(tsdb_query_agg_ex(db, id, s, e, iv, &o, &pb, &nout));
    check_buckets(type, use, nb ? bounds : NULL, nb, iv, s, desc, o.limit, pb, nout, sizeof *pb);
    free(fl);
    tsdb_spread_bucket *sb;
    if (nb)
        OK(tsdb_query_spread_bounds(db, id, s, e, bounds, nb, &o, &sb, &nout));
    else
        OK(tsdb_query_spread(db, id, s, e, iv, &o, &sb, &nout));
    out = sb;
    check_buckets(type, use, nb ? bounds : NULL, nb, iv, s, desc, o.limit, out, nout, sizeof *sb);
    if (type != TSDB_STATE && nout) { /* the variance of the matching rows alone */
        const tsdb_spread_bucket *x = &sb[0];
        int64_t lo = x->b.start, hi = TSDB_TS_MAX;
        for (size_t i = 0; i + 1 < nb; i++)
            if (bounds[i] == lo)
                hi = bounds[i + 1];
        if (!nb && iv)
            hi = lo + iv;
        long double mean = 0, sq = 0;
        size_t c = 0;
        for (size_t i = 0; i < use->n; i++)
            if (use->ok[i] && use->ts[i] >= lo && use->ts[i] < hi)
                mean += (long double)num(type, use->v[i]), c++;
        mean /= (long double)c;
        for (size_t i = 0; i < use->n; i++)
            if (use->ok[i] && use->ts[i] >= lo && use->ts[i] < hi) {
                long double d = (long double)num(type, use->v[i]) - mean;
                sq += d * d;
            }
        if (c && isfinite((double)sq) && fabsl(mean) < 1e9L)
            CHECK(fabs(x->var_pop - (double)(sq / (long double)c)) <= 1e-6 * (1 + (double)(sq / (long double)c)));
    }
    free(sb);
    free(pb);
    col_free(&bm);
    col_free(&m);

    /* local periods: the days of Oslo, through the bounds, by hand */
    if (pick(8) == 0) {
        tsdb_group g = {.unit = TSDB_DAY, .count = 1, .timezone = "Europe/Oslo"};
        OK(tsdb_query_first_last_group_local(db, id, T0, T0 + SPAN, &g, &o, &fl, &nout));
        int64_t *lb;
        size_t nlb;
        OK(tsdb_calendar_bounds("Europe/Oslo", TSDB_DAY, 1, T0, T0 + SPAN, &lb, &nlb));
        col lm = model(all, &o.filter, T0, T0 + SPAN);
        check_buckets(type, &lm, lb, nlb, 0, T0, desc, o.limit, fl, nout, sizeof *fl);
        free(lb);
        free(fl);
        col_free(&lm);
    }
}

/* -------------------------------------------------------------- resampling */

static double lin(double av, double bv, int64_t at, int64_t bt, int64_t x)
{
    return av + (bv - av) * ((double)(x - at) / (double)(bt - at));
}

/* The curves over one run of readings (x, y)[0 .. n), n >= 2, at time t in [x[i], x[i + 1]): slopes for the whole run first,
 * as the papers and scipy have them. */
static double curve(int method, const int64_t *x, const double *y, size_t n, size_t i, int64_t t)
{
    if (n == 2 || method == TSDB_RESAMPLE_LINEAR)
        return lin(y[i], y[i + 1], x[i], x[i + 1], t);
    size_t ns = n - 1;
    double *mm = calloc(ns + 4, sizeof *mm), *m = mm + 2, d[2];
    for (size_t k = 0; k < ns; k++)
        m[k] = (y[k + 1] - y[k]) / (double)(x[k + 1] - x[k]);
    if (method == TSDB_RESAMPLE_AKIMA) {
        m[-1] = 2 * m[0] - m[1], m[-2] = 2 * m[-1] - m[0];
        m[ns] = 2 * m[ns - 1] - m[ns - 2], m[ns + 1] = 2 * m[ns] - m[ns - 1];
        for (size_t e = 0; e < 2; e++) {
            const double *p = m + i + e;
            double w1 = fabs(p[1] - p[0]), w2 = fabs(p[-1] - p[-2]);
            d[e] = w1 + w2 == 0 ? (p[-1] + p[0]) / 2 : (w1 * p[-1] + w2 * p[0]) / (w1 + w2);
        }
    } else {
        for (size_t e = 0; e < 2; e++) {
            size_t k = i + e;
            if (k > 0 && k < ns) {
                double h0 = (double)(x[k] - x[k - 1]), h1 = (double)(x[k + 1] - x[k]);
                double a = 2 * h1 + h0, b = h1 + 2 * h0;
                d[e] = m[k - 1] * m[k] <= 0 ? 0 : (a + b) / (a / m[k - 1] + b / m[k]);
            } else {
                size_t k0 = k ? ns - 1 : 0, k1 = k ? ns - 2 : 1;
                double h0 = (double)(x[k0 + 1] - x[k0]), h1 = (double)(x[k1 + 1] - x[k1]);
                double v = ((2 * h0 + h1) * m[k0] - h0 * m[k1]) / (h0 + h1);
                if (v * m[k0] <= 0)
                    v = 0;
                else if (m[k0] * m[k1] <= 0 && fabs(v) > 3 * fabs(m[k0]))
                    v = 3 * m[k0];
                d[e] = v;
            }
        }
    }
    double h = (double)(x[i + 1] - x[i]), s = (double)(t - x[i]) / h;
    double r = (2 * s * s * s - 3 * s * s + 1) * y[i] + (s * s * s - 2 * s * s + s) * h * d[0] +
               (3 * s * s - 2 * s * s * s) * y[i + 1] + (s * s * s - s * s) * h * d[1];
    free(mm);
    return r;
}

static bool in_run(const col *r, size_t i, int64_t gap)
{
    return i + 1 < r->n && r->ok[i] && r->ok[i + 1] && (!gap || r->ts[i + 1] - r->ts[i] <= gap) &&
           isfinite(num(r->type, r->v[i])) && isfinite(num(r->type, r->v[i + 1]));
}

/* value at t (false: null), r: the readings, one a timestamp */
static bool model_at(const col *r, int method, int64_t gap, int64_t t, uint64_t *slot, double *val)
{
    size_t lo = 0, hi = r->n; /* hi: the readings at or before t */
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (r->ts[mid] <= t)
            lo = mid + 1;
        else
            hi = mid;
    }
    bool prev = hi > 0, next = hi < r->n;
    size_t p = hi - 1, q = hi;
    if (method == TSDB_RESAMPLE_PREVIOUS || method == TSDB_RESAMPLE_NEAREST) {
        size_t k = p;
        if (method == TSDB_RESAMPLE_NEAREST && (!prev || (next && r->ts[q] - t < t - r->ts[p])))
            k = q, prev = next;
        if (!prev || !r->ok[k] || (gap && llabs(r->ts[k] - t) > gap))
            return false;
        *slot = r->v[k];
        return true;
    }
    if (prev && r->ts[p] == t) {
        *val = num(r->type, r->v[p]);
        return r->ok[p];
    }
    if (!prev || !next || !r->ok[p] || !r->ok[q] || (gap && r->ts[q] - r->ts[p] > gap))
        return false;
    double a = num(r->type, r->v[p]), b = num(r->type, r->v[q]);
    if (!isfinite(a) || !isfinite(b)) {
        *val = a + b;
        return true;
    }
    size_t i0 = p, i1 = q;
    while (i0 > 0 && in_run(r, i0 - 1, gap) && p - i0 < 8)
        i0--;
    while (in_run(r, i1, gap) && i1 - q < 8)
        i1++;
    double y[32];
    for (size_t k = i0; k <= i1; k++)
        y[k - i0] = num(r->type, r->v[k]);
    *val = curve(method, r->ts + i0, y, i1 - i0 + 1, p - i0, t);
    return true;
}

static col readings(const col *all)
{
    col r = {.type = all->type};
    for (size_t i = 0; i < all->n; i++)
        if (i + 1 == all->n || all->ts[i + 1] != all->ts[i])
            col_add(&r, all->ts[i], all->v[i], all->ok[i]);
    return r;
}

static void one_resample(tsdb *db, tsdb_sid id, const col *all, const col *r)
{
    static const int64_t steps[] = {0, 1000, 7919, 60000, 3600000, 86400000};
    int64_t step = steps[pick(6)];
    int64_t s = all->n && pick(2) ? all->ts[pick(all->n)] : T0 - SPAN / 4 + (int64_t)pick(SPAN * 2);
    int64_t e = s + (step ? step * (int64_t)pick(3000) : 0) + (int64_t)pick(2000);
    tsdb_resample_opts o = {.method = (tsdb_resample_method)pick(5), .max_gap_ms = pick(2) ? 0 : 1 + (int64_t)pick(120000)};
    bool smooth = o.method >= TSDB_RESAMPLE_LINEAR;
    snprintf(where, sizeof where, "type %d resample %d gap %" PRId64 " step %" PRId64 " range [%" PRId64 ", %" PRId64 ")",
             all->type, o.method, o.max_gap_ms, step, s, e);
    col got = {0}, cut = {0};
    int rc = tsdb_query_resample(db, id, s, e, step, &o, col_fn, &got);
    if (smooth && (all->type == TSDB_BOOL || all->type == TSDB_STATE)) {
        CHECK(rc == TSDB_ERR_INVALID && got.n == 0);
        return;
    }
    OK(rc);
    size_t count = s >= e ? 0 : step ? (size_t)((e - 1 - s) / step + 1) : 1;
    CHECK(got.n == count);
    if (got.n)
        CHECK(got.type == (smooth ? TSDB_FLOAT64 : all->type));
    for (size_t i = 0; got.n == count && i < count && !failures; i++) {
        uint64_t slot = 0;
        double v = 0;
        CHECK(got.ts[i] == s + step * (int64_t)i);
        bool ok = model_at(r, (int)o.method, o.max_gap_ms, got.ts[i], &slot, &v);
        CHECK(got.ok[i] == ok);
        if (!ok || !got.ok[i])
            continue;
        if (!smooth)
            CHECK(got.v[i] == slot);
        else {
            double g = num(TSDB_FLOAT64, got.v[i]);
            CHECK(deq(g, v) || fabs(g - v) <= 1e-9 * (1 + fabs(v)));
        }
    }
    /* order and limit: the same values, cut */
    o.order = pick(2) ? TSDB_DESC : TSDB_ASC;
    o.limit = pick(2) ? 0 : 1 + pick(200);
    OK(tsdb_query_resample(db, id, s, e, step, &o, col_fn, &cut));
    size_t nc = o.limit ? MIN(o.limit, count) : count;
    CHECK(cut.n == nc);
    for (size_t i = 0; cut.n == nc && got.n == count && i < nc && !failures; i++) {
        size_t k = o.order == TSDB_DESC ? count - 1 - i : i;
        CHECK(cut.ts[i] == got.ts[k] && cut.ok[i] == got.ok[k] && cut.v[i] == got.v[k]);
    }
    col_free(&got);
    col_free(&cut);
}

/* ------------------------------------------------------- the fixed examples */

static col resample(tsdb *db, tsdb_sid id, int64_t s, int64_t e, int64_t step, tsdb_resample_opts o)
{
    col c = {0};
    OK(tsdb_query_resample(db, id, s, e, step, &o, col_fn, &c));
    return c;
}

/* scipy 1.14: x = 0, 10, 20, 35, 50, 60, 80 (s), y = 1, 3, 2, 2, 7, 8, 0; at 5, 15, 25, 45, 55, 70 */
static void known_values(tsdb *db)
{
    snprintf(where, sizeof where, "the known values");
    tsdb_sid id;
    OK(tsdb_series_create(db, "known", TSDB_FLOAT64, NULL, &id));
    int64_t ts[] = {0, 10000, 20000, 35000, 50000, 60000, 80000};
    double y[] = {1, 3, 2, 2, 7, 8, 0};
    for (size_t i = 0; i < 7; i++)
        ts[i] += T0;
    OK(tsdb_insert_series_values(db, id, ts, &(tsdb_values){TSDB_FLOAT64, y, NULL}, 7));
    static const int64_t at[] = {5, 15, 25, 45, 55, 70};
    for (size_t i = 0; i < 6; i++) {
        int64_t t = T0 + at[i] * 1000;
        int64_t x[7];
        memcpy(x, ts, sizeof x);
        size_t k = 0;
        while (ts[k + 1] <= t)
            k++;
        for (int m = TSDB_RESAMPLE_LINEAR; m <= TSDB_RESAMPLE_AKIMA; m++) {
            col c = resample(db, id, t, t + 1, 0, (tsdb_resample_opts){.method = (tsdb_resample_method)m});
            CHECK(c.n == 1 && c.ok[0] && fabs(num(TSDB_FLOAT64, c.v[0]) - curve(m, x, y, 7, k, t)) < 1e-12);
            col_free(&c);
        }
    }
    /* by hand: the line at 5 s, PCHIP between equal neighbours stays there, and never leaves the readings' range */
    col c = resample(db, id, T0 + 5000, T0 + 5001, 0, (tsdb_resample_opts){.method = TSDB_RESAMPLE_LINEAR});
    CHECK(c.n == 1 && num(TSDB_FLOAT64, c.v[0]) == 2.0);
    col_free(&c);
    c = resample(db, id, T0 + 20000, T0 + 35000, 1000, (tsdb_resample_opts){.method = TSDB_RESAMPLE_PCHIP});
    CHECK(c.n == 15);
    for (size_t i = 0; i < c.n; i++)
        CHECK(num(TSDB_FLOAT64, c.v[i]) == 2.0);
    col_free(&c);
    /* PCHIP at 5 s: slopes 0.2, -0.1: d0 = min(3 * 0.2, (3 * 0.2 + 0.1) / 2 = 0.35), d1 = 0 (per s) */
    c = resample(db, id, T0 + 5000, T0 + 5001, 0, (tsdb_resample_opts){.method = TSDB_RESAMPLE_PCHIP});
    CHECK(c.n == 1 && fabs(num(TSDB_FLOAT64, c.v[0]) - (0.5 * 1 + 0.125 * 10 * 0.35 + 0.5 * 3)) < 1e-12);
    col_free(&c);
    /* Akima at 25 s: slopes 0.2, -0.1, 0, 1/3, 0.1. At 20 s: w = 1/3 and 0.3; at 35 s: w = 7/30 and 0.1 */
    double d0 = (1.0 / 3 * -0.1 + 0.3 * 0) / (1.0 / 3 + 0.3), d1 = (7.0 / 30 * 0 + 0.1 / 3) / (7.0 / 30 + 0.1);
    double s = 1.0 / 3, h = 15;
    double want = 2 + (s * s * s - 2 * s * s + s) * h * d0 + (s * s * s - s * s) * h * d1;
    c = resample(db, id, T0 + 25000, T0 + 25001, 0, (tsdb_resample_opts){.method = TSDB_RESAMPLE_AKIMA});
    CHECK(c.n == 1 && fabs(num(TSDB_FLOAT64, c.v[0]) - want) < 1e-12);
    col_free(&c);
    /* a line through the points is a line in every method, however the grid falls */
    tsdb_sid ln;
    OK(tsdb_series_create(db, "line", TSDB_FLOAT64, NULL, &ln));
    for (int i = 0; i < 7; i++)
        y[i] = (double)(ts[i] - T0) / 1000 * 0.25 - 3;
    OK(tsdb_insert_series_values(db, ln, ts, &(tsdb_values){TSDB_FLOAT64, y, NULL}, 7));
    for (int m = TSDB_RESAMPLE_LINEAR; m <= TSDB_RESAMPLE_AKIMA; m++) {
        c = resample(db, ln, T0, T0 + 80000, 777, (tsdb_resample_opts){.method = (tsdb_resample_method)m});
        for (size_t i = 0; i < c.n; i++)
            CHECK(c.ok[i] && fabs(num(TSDB_FLOAT64, c.v[i]) - ((double)i * 0.777 * 0.25 - 3)) < 1e-9);
        col_free(&c);
    }
    /* limits and refusals */
    tsdb_resample_opts bad = {.method = (tsdb_resample_method)5};
    CHECK(tsdb_query_resample(db, ln, T0, T0 + 10, 1, &bad, col_fn, &c) == TSDB_ERR_INVALID);
    CHECK(tsdb_query_resample(db, ln, T0, T0 + 10, -1, NULL, col_fn, &c) == TSDB_ERR_INVALID);
    bad = (tsdb_resample_opts){.max_gap_ms = -1};
    CHECK(tsdb_query_resample(db, ln, T0, T0 + 10, 1, &bad, col_fn, &c) == TSDB_ERR_INVALID);
    CHECK(tsdb_query_resample(db, ln, T0, T0 + (4 << 20) + 1, 1, NULL, col_fn, &c) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(tsdb_query_resample(db, ln, TSDB_TS_MIN, TSDB_TS_MAX, 1, NULL, col_fn, &c) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(c.n == 0);
}

static void refused_filters(tsdb *db)
{
    snprintf(where, sizeof where, "refused filters");
    tsdb_sid id, st, fl;
    OK(tsdb_series_create(db, "refused.b", TSDB_BOOL, NULL, &id));
    OK(tsdb_series_create(db, "refused.s", TSDB_STATE, NULL, &st));
    OK(tsdb_series_create(db, "refused.f", TSDB_FLOAT32, NULL, &fl));
    const struct {
        tsdb_sid id;
        tsdb_value_filter f;
    } bad[] = {
        {fl, {.kind = TSDB_FILTER_FLOAT, .min = 2, .max = 1}},
        {fl, {.kind = TSDB_FILTER_FLOAT, .min = NAN, .max = 1}},
        {fl, {.kind = TSDB_FILTER_FLOAT, .min = 1, .max = NAN}},
        {fl, {.kind = TSDB_FILTER_INT, .imin = 2, .imax = 1}},
        {fl, {.kind = (tsdb_filter_kind)3}},
        {id, {.kind = TSDB_FILTER_INT, .imin = 0, .imax = 1}},
        {id, {.kind = TSDB_FILTER_INT, .imin = 2, .imax = 2}},
        {id, {.kind = TSDB_FILTER_FLOAT, .min = 0.5, .max = 0.5}},
        {st, {.kind = TSDB_FILTER_INT, .imin = -1, .imax = -1}},
        {st, {.kind = TSDB_FILTER_FLOAT, .min = 1, .max = 2}},
    };
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) {
        snprintf(where, sizeof where, "refused filter %zu", i);
        tsdb_query_opts o = {.filter = bad[i].f};
        col c = {0};
        tsdb_bucket *b;
        tsdb_spread_bucket *sb;
        tsdb_first_last_bucket *f;
        size_t n;
        CHECK(tsdb_query_values(db, bad[i].id, T0, T0 + 1, &o, col_fn, &c) == TSDB_ERR_INVALID);
        CHECK(tsdb_query_agg_ex(db, bad[i].id, T0, T0 + 1, 0, &o, &b, &n) == TSDB_ERR_INVALID && !b && !n);
        CHECK(tsdb_query_spread(db, bad[i].id, T0, T0 + 1, 0, &o, &sb, &n) == TSDB_ERR_INVALID && !sb && !n);
        CHECK(tsdb_query_first_last(db, bad[i].id, T0, T0 + 1, 0, &o, &f, &n) == TSDB_ERR_INVALID && !f && !n);
        CHECK(tsdb_query_lttb_ex(db, bad[i].id, T0, T0 + 1, 3, &o, col_fn, &c) == TSDB_ERR_INVALID);
        /* no rows, so the periods of a zone and the trimmed bounds end before anything is asked with the filter */
        tsdb_group g = {.count = 1, .unit = TSDB_DAY, .timezone = "Europe/Oslo"};
        CHECK(tsdb_query_group_local(db, bad[i].id, T0, T0 + 1, &g, &o, &b, &n) == TSDB_ERR_INVALID && !b && !n);
        CHECK(tsdb_query_spread_group_local(db, bad[i].id, T0, T0 + 1, &g, &o, &sb, &n) == TSDB_ERR_INVALID && !sb && !n);
        CHECK(tsdb_query_first_last_group_local(db, bad[i].id, T0, T0 + 1, &g, &o, &f, &n) == TSDB_ERR_INVALID && !f && !n);
        static const tsdb_multi_kind kinds[] = {TSDB_MULTI_BUCKETS, TSDB_MULTI_SPREAD, TSDB_MULTI_FIRST_LAST, TSDB_MULTI_TWA};
        const int64_t bounds[] = {T0, T0 + 1000};
        for (size_t k = 0; k < sizeof kinds / sizeof kinds[0]; k++) {
            tsdb_multi_query q = {.kind = kinds[k], .start = T0, .end = T0 + 1, .opts = o, .bounds = bounds,
                                  .nbounds = 2, .trim = TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI};
            tsdb_series_result *r;
            OK(tsdb_query_multi_collect(db, &q, &bad[i].id, 1, NULL, &r));
            CHECK(r[0].status == (kinds[k] == TSDB_MULTI_TWA ? 0 : TSDB_ERR_INVALID)); /* which takes no filter */
            tsdb_series_results_free(r, 1);
        }
    }
}

/* What makes the features cheap: a filter leaves granules out by their statistics, and the ends come from them too. */
static void few_rows_decoded(tsdb *db)
{
    snprintf(where, sizeof where, "the granules decoded");
    tsdb_sid id;
    OK(tsdb_series_create(db, "ramp", TSDB_FLOAT32, NULL, &id));
    size_t n = 400000;
    int64_t *ts = malloc(n * sizeof *ts);
    float *v = malloc(n * sizeof *v);
    for (size_t i = 0; i < n; i++)
        ts[i] = T0 + (int64_t)i * 1000, v[i] = (float)i;
    OK(tsdb_insert_series(db, id, ts, v, n));
    OK(tsdb_flush(db));
    tsdb_query_opts o = {.filter = {.kind = TSDB_FILTER_FLOAT, .min = 100000, .max = 100009}};
    tsdb_query_stats st;
    col c = {0};
    OK(tsdb_query_values(db, id, T0, TSDB_TS_MAX, &o, col_fn, &c));
    tsdb_last_query_stats(&st);
    CHECK(c.n == 10 && st.rows_decoded <= 2 * 8192);
    col_free(&c);
    tsdb_bucket *b;
    size_t nb;
    o.filter.max = INFINITY;
    OK(tsdb_query_agg_ex(db, id, T0, TSDB_TS_MAX, 0, &o, &b, &nb));
    tsdb_last_query_stats(&st);
    CHECK(nb == 1 && b->count == n - 100000 && st.rows_decoded <= 2 * 8192);
    free(b);
    tsdb_first_last_bucket *f;
    OK(tsdb_query_first_last(db, id, T0, TSDB_TS_MAX, 86400000, NULL, &f, &nb));
    tsdb_last_query_stats(&st);
    CHECK(nb == 5 && st.rows_decoded == 0);
    CHECK(f[1].first == 86400 && f[1].last == 2 * 86400 - 1 && f[1].last_ts == T0 + 2 * 86400000LL - 1000);
    free(f);
    /* a coarse grid over dense rows, and one time alone */
    c = resample(db, id, T0, T0 + (int64_t)n * 1000, 3600000, (tsdb_resample_opts){.method = TSDB_RESAMPLE_AKIMA});
    CHECK(c.n == 112);
    for (size_t i = 0; i < c.n; i++)
        CHECK(c.ok[i] && num(TSDB_FLOAT64, c.v[i]) == (double)(i * 3600));
    col_free(&c);
    c = resample(db, id, T0 + 200000500, T0 + 200000501, 0, (tsdb_resample_opts){0});
    tsdb_last_query_stats(&st);
    CHECK(c.n == 1 && num(TSDB_FLOAT32, c.v[0]) == 200000 && st.rows_decoded <= 3 * 8192);
    col_free(&c);
    free(ts);
    free(v);
}

/* A value that a later write replaced does not come back when the filter leaves the newer one out, though the older
 * part's granules hold nothing else that matches and the newer one's nothing that does. */
static void replaced_values(tsdb *db)
{
    snprintf(where, sizeof where, "replaced values");
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "replaced", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    enum { N = 30000, HALF = N / 2 };
    static int64_t ts[N];
    static float v[N];
    for (int k = 0; k < 2; k++) { /* 1 everywhere, then 100 over the first half */
        for (int i = 0; i < N; i++)
            ts[i] = T0 + i * 1000, v[i] = k ? 100 : 1;
        OK(tsdb_insert_series(db, id, ts, v, k ? HALF : N));
        OK(tsdb_flush(db));
    }
    for (int k = 0; k < 2; k++) {
        tsdb_query_opts o = {.filter = {.kind = TSDB_FILTER_FLOAT, .min = k ? 50 : 0, .max = k ? 200 : 10}};
        col c = {0};
        OK(tsdb_query_values(db, id, T0, TSDB_TS_MAX, &o, col_fn, &c));
        CHECK(c.n == HALF && c.ts[0] == T0 + (k ? 0 : HALF * 1000));
        col_free(&c);
        tsdb_first_last_bucket *f;
        size_t nf;
        OK(tsdb_query_first_last(db, id, T0, TSDB_TS_MAX, 0, &o, &f, &nf));
        CHECK(nf == 1 && f->b.count == HALF && f->first == (k ? 100 : 1) && f->first_ts == T0 + (k ? 0 : HALF * 1000));
        free(f);
    }
}

static int64_t fake_now;
static int64_t fake_clock(void *arg)
{
    (void)arg;
    return fake_now;
}

/* Summarized intervals: the rows are gone but the two at the ends, the totals are not. */
static void summarized(const char *dir)
{
    char d2[600], cmd[700];
    snprintf(d2, sizeof d2, "%s.sum", dir);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", d2);
    if (system(cmd))
        exit(2);
    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = 3600000;
    opt.clock_ms = fake_clock;
    fake_now = T0 + 10 * 86400000LL;
    tsdb *db;
    OK(tsdb_open(d2, &opt, &db));
    tsdb_sid id;
    OK(tsdb_series_create(db, "sum", TSDB_FLOAT64, NULL, &id));
    enum { N = 60 }; /* 5 minutes of 12 rows each; interval k holds 100 k + 0 .. 11, the third begins with a null */
    int64_t ts[N];
    double v[N];
    uint8_t valid[N / 8 + 1];
    memset(valid, 0xff, sizeof valid);
    for (int i = 0; i < N; i++)
        ts[i] = T0 + i * 25000LL, v[i] = 100 * (i / 12) + i % 12;
    valid[24 >> 3] &= (uint8_t)~(1u << (24 & 7));
    OK(tsdb_insert_series_values(db, id, ts, &(tsdb_values){TSDB_FLOAT64, v, valid}, N));
    OK(tsdb_flush(db));
    tsdb_summary_policy pol = {3 * 86400000LL, 300000};
    OK(tsdb_series_set_summary(db, id, &pol));
    for (int physical = 0; physical < 2; physical++) {
        snprintf(where, sizeof where, "summarized, physical %d", physical);
        if (physical) {
            OK(tsdb_optimize(db));
        }
        tsdb_first_last_bucket *f;
        size_t n;
        OK(tsdb_query_first_last(db, id, T0, T0 + 1500000, 300000, NULL, &f, &n));
        CHECK(n == 5);
        for (size_t i = 0; n == 5 && i < n; i++) {
            CHECK(f[i].last == 100.0 * (double)i + 11 && f[i].last_ts == T0 + (int64_t)i * 300000 + 275000);
            if (i == 2) /* the summary does not tell which row came first after the null */
                CHECK(f[i].first != f[i].first && f[i].first_ts == TSDB_TS_MIN && f[i].b.count == 11);
            else
                CHECK(f[i].first == 100.0 * (double)i && f[i].first_ts == T0 + (int64_t)i * 300000);
        }
        free(f);
        /* buckets of several intervals: the one that began with a null hides only what comes after it */
        for (int k = 0; k < 4; k++) {
            int64_t s = T0 + k * 300000LL;
            OK(tsdb_query_first_last(db, id, s, T0 + 1500000, 0, NULL, &f, &n));
            CHECK(n == 1 && f->last == 411 && f->b.count == (size_t)(12 * (5 - k) - (k <= 2)));
            if (n == 1 && k == 2)
                CHECK(f->first != f->first && f->first_ts == TSDB_TS_MIN && f->ifirst == 0);
            else if (n == 1)
                CHECK(f->first == 100.0 * k && f->first_ts == s);
            free(f);
        }
        tsdb_bucket *b;
        tsdb_query_opts o = {.filter = {.kind = TSDB_FILTER_FLOAT, .min = 100, .max = 211}};
        OK(tsdb_query_agg_ex(db, id, T0, T0 + 1500000, 0, &o, &b, &n));
        CHECK(n == 1 && b->count == 23 && b->min == 100 && b->max == 211);
        free(b);
        o.filter.max = 205; /* through the third interval */
        CHECK(tsdb_query_agg_ex(db, id, T0, T0 + 1500000, 0, &o, &b, &n) == TSDB_ERR_INVALID && !b);
        CHECK(tsdb_query_first_last(db, id, T0, T0 + 1500000, 0, &o, &f, &n) == TSDB_ERR_INVALID && !f);
        /* the end rows are readings, the rows between them are not */
        col c = resample(db, id, T0 + 100000, T0 + 100001, 0, (tsdb_resample_opts){0});
        CHECK(c.n == 1 && c.ok[0] && num(TSDB_FLOAT64, c.v[0]) == 0);
        col_free(&c);
        c = resample(db, id, T0 + 100000, T0 + 100001, 0, (tsdb_resample_opts){.method = TSDB_RESAMPLE_LINEAR});
        CHECK(c.n == 1 && c.ok[0] && fabs(num(TSDB_FLOAT64, c.v[0]) - 4) < 1e-12);
        col_free(&c);
    }
    /* expired readings are none: with a week of retention the first rows are gone, before the range as within it */
    snprintf(where, sizeof where, "expired readings");
    OK(tsdb_series_create(db, "ret", TSDB_FLOAT64, NULL, &id));
    int64_t t2[2] = {fake_now - 8 * 86400000LL, fake_now - 6 * 86400000LL};
    OK(tsdb_insert_series_values(db, id, t2, &(tsdb_values){TSDB_FLOAT64, v, NULL}, 2));
    OK(tsdb_set_retention(db, id, 7 * 86400000LL));
    col c = resample(db, id, t2[1] - 1000, t2[1] + 1, 1000, (tsdb_resample_opts){0});
    CHECK(c.n == 2 && !c.ok[0] && c.ok[1]);
    col_free(&c);
    OK(tsdb_close(db));
    if (system(cmd))
        exit(2);
}

/* ---- rows of one timestamp keep the order they were written in, against a model of their own ----
 * Every row's value is its number in the order of the writes, so the answer names the row. Many rows share a timestamp,
 * so granule edges fall between rows of one, and deletions beside them have some granules decoded and filtered into runs
 * of their own while their neighbours stay as they are: the order must come out the same. */
typedef struct tie {
    int64_t ts, no;
} tie;
static int cmp_tie(const void *a, const void *b)
{
    const tie *x = a, *y = b;
    if (x->ts != y->ts)
        return x->ts < y->ts ? -1 : 1;
    return (x->no > y->no) - (x->no < y->no);
}

static void check_ties(tsdb *db, tsdb_sid id, const tie *m, size_t n, int64_t span)
{
    for (int desc = 0; desc < 2; desc++) {
        static const size_t limits[] = {0, 1, 2, 3, 7, 50};
        for (size_t k = 0; k < sizeof limits / sizeof limits[0]; k++) {
            size_t a = k % 2 ? 0 : pick(n), b = n; /* rows [a, b) of the model: a whole range by time */
            while (a > 0 && m[a].ts == m[a - 1].ts)
                a--;
            if (pick(2) && a + 1 < n) {
                b = a + 1 + pick(n - a - 1);
                while (b < n && m[b].ts == m[b - 1].ts)
                    b++;
            }
            tsdb_query_opts o = {.order = desc ? TSDB_DESC : TSDB_ASC, .limit = limits[k]};
            col c = {0};
            OK(tsdb_query_values(db, id, m[a].ts, m[b - 1].ts + 1, &o, col_fn, &c));
            size_t want = o.limit ? MIN(o.limit, b - a) : b - a;
            CHECK(c.n == want);
            for (size_t i = 0; c.n == want && i < want && !failures; i++) {
                const tie *t = &m[desc ? b - 1 - i : a + i];
                CHECK(c.ts[i] == t->ts && (int64_t)c.v[i] == t->no);
            }
            col_free(&c);
        }
    }
    for (int r = 0; r < 12; r++) {
        int64_t iv = 1 + (int64_t)pick((size_t)span / 3), s = m[pick(n)].ts;
        tsdb_first_last_bucket *f;
        size_t nf, i = 0, k = 0;
        OK(tsdb_query_first_last(db, id, s, T0 + span, iv, NULL, &f, &nf));
        while (i < n && m[i].ts < s)
            i++;
        for (; i < n && k < nf && !failures; k++) {
            size_t j = i;
            while (j < n && m[j].ts / iv == m[i].ts / iv)
                j++;
            CHECK(f[k].b.start == m[i].ts / iv * iv && f[k].b.count == j - i);
            CHECK(f[k].ifirst == m[i].no && f[k].first_ts == m[i].ts);
            CHECK(f[k].ilast == m[j - 1].no && f[k].last_ts == m[j - 1].ts);
            i = j;
        }
        CHECK(failures || (i == n && k == nf));
        free(f);
        /* the last row written of the last timestamp up to t */
        int64_t t = m[0].ts + (int64_t)pick((size_t)span);
        for (i = n; m[i - 1].ts > t;)
            i--;
        col c = resample(db, id, t, t + 1, 0, (tsdb_resample_opts){0});
        CHECK(c.n == 1 && c.ok[0] && (int64_t)c.v[0] == m[i - 1].no);
        col_free(&c);
    }
}

static void ties(const char *dir)
{
    char d2[600], cmd[700];
    snprintf(d2, sizeof d2, "%s.ties", dir);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", d2);
    if (system(cmd))
        exit(2);
    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.granule_rows = 64;
    opt.fsync = 0;
    opt.wal_sync_ms = 100;
    opt.wal_max_batch_rows = 300;
    opt.merge_threads = 0;
    opt.flush_interval_ms = 3600000;
    tsdb *db;
    OK(tsdb_open(d2, &opt, &db));
    enum { CAP = 6000, SPAN_MS = 400000 };
    tie *m = malloc(CAP * sizeof *m);
    int64_t *ts = malloc(CAP * sizeof *ts), *v = malloc(CAP * sizeof *v);
    for (int s = 0; s < 40 && !failures; s++) {
        char name[32];
        tsdb_sid id;
        snprintf(name, sizeof name, "ties.%d", s);
        OK(tsdb_series_create(db, name, TSDB_INT64, NULL, &id));
        size_t n = 0;
        int64_t no = 1, step = 1 + (int64_t)pick(4) * 1000; /* few or many rows of a timestamp */
        for (int w = 0; w < 6 && !failures; w++) {
            size_t k = 1 + pick(w ? 600 : 2000);
            for (size_t i = 0; i < k; i++) {
                ts[i] = T0 + (int64_t)pick(SPAN_MS) / step * step, v[i] = no++;
                m[n++] = (tie){ts[i], v[i]};
            }
            OK(tsdb_insert_series_values(db, id, ts, &(tsdb_values){TSDB_INT64, v, NULL}, k));
            qsort(m, n, sizeof *m, cmp_tie);
            if (pick(2))
                OK(tsdb_optimize(db));
            for (size_t d = pick(4); d-- > 0 && n > 100;) { /* one timestamp or a few */
                int64_t lo = m[pick(n)].ts, hi = lo + 1 + (int64_t)pick(3) * step;
                OK(tsdb_delete_range(db, id, lo, hi));
                size_t j = 0;
                for (size_t i = 0; i < n; i++)
                    if (m[i].ts < lo || m[i].ts >= hi)
                        m[j++] = m[i];
                n = j;
            }
            snprintf(where, sizeof where, "rows of one timestamp, series %d, write %d", s, w);
            check_ties(db, id, m, n, SPAN_MS);
        }
    }
    free(m);
    free(ts);
    free(v);
    OK(tsdb_close(db));
    if (system(cmd))
        exit(2);
}

/* A row at the first timestamp there is, which must not be taken for "the first is not known". */
static void first_at_ts_min(tsdb *db)
{
    snprintf(where, sizeof where, "a row at TSDB_TS_MIN");
    tsdb_sid id;
    OK(tsdb_series_create(db, "tsmin", TSDB_INT64, NULL, &id));
    int64_t ts[2] = {TSDB_TS_MIN, TSDB_TS_MIN + 5}, v[2] = {7, 8};
    OK(tsdb_insert_series_values(db, id, ts, &(tsdb_values){TSDB_INT64, v, NULL}, 2));
    for (int k = 0; k < 2; k++) {
        tsdb_first_last_bucket *f;
        size_t n;
        OK(tsdb_query_first_last(db, id, TSDB_TS_MIN, 0, 0, NULL, &f, &n));
        CHECK(n == 1 && f->first == 7 && f->ifirst == 7 && f->first_ts == TSDB_TS_MIN && f->ilast == 8);
        free(f);
        OK(tsdb_flush(db));
    }
}

/* ---- a callback that calls tsdb again ---- */
typedef struct again {
    tsdb *db;
    tsdb_sid id;
    const char *dir2; /* another database to open, query and close, or NULL */
    int calls;
} again;

static void ask_again(again *a)
{
    int64_t t = T0 + 500000 + a->calls;
    double x = 40 + a->calls;
    if (a->calls++ >= 3)
        return;
    OK(tsdb_insert_series_values(a->db, a->id, &t, &(tsdb_values){TSDB_FLOAT64, &x, NULL}, 1));
    for (int k = 0; k < 2; k++) { /* twice: the second must not find what the first one freed */
        col c = {0};
        OK(tsdb_query_values(a->db, a->id, t, t + 1, NULL, col_fn, &c));
        CHECK(c.n == 1 && num(TSDB_FLOAT64, c.v[0]) == x); /* written before the query was made */
        col_free(&c);
        c = resample(a->db, a->id, t, t + 1, 0, (tsdb_resample_opts){0});
        CHECK(c.n == 1 && c.ok[0] && num(TSDB_FLOAT64, c.v[0]) == x);
        col_free(&c);
    }
    if (!a->dir2)
        return;
    tsdb *d2;
    tsdb_sid id2;
    OK(tsdb_open(a->dir2, NULL, &d2));
    if (tsdb_series_lookup(d2, "z", &id2) != 0)
        OK(tsdb_series_create(d2, "z", TSDB_FLOAT64, NULL, &id2));
    OK(tsdb_insert_series_values(d2, id2, &t, &(tsdb_values){TSDB_FLOAT64, &x, NULL}, 1));
    col c = resample(d2, id2, t, t + 1, 0, (tsdb_resample_opts){0});
    CHECK(c.n == 1 && num(TSDB_FLOAT64, c.v[0]) == x);
    col_free(&c);
    OK(tsdb_close(d2));
}
static int again_fn(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts, (void)v, (void)n;
    ask_again(ctx);
    return 0;
}
static int again_multi(void *ctx, const tsdb_series_result *r)
{
    CHECK(r->status == 0);
    ask_again(ctx);
    return 0;
}

static void callbacks_ask(tsdb *db, const char *dir)
{
    char d2[600], cmd[700];
    snprintf(d2, sizeof d2, "%s.other", dir);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", d2);
    if (system(cmd))
        exit(2);
    tsdb_sid ids[3];
    int64_t ts[3] = {T0, T0 + 1000, T0 + 2000};
    double v[3] = {1, 2, 3};
    for (int i = 0; i < 3; i++) {
        char name[32];
        snprintf(name, sizeof name, "again.%d", i);
        OK(tsdb_series_create_ex(db, name, TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &ids[i]));
        OK(tsdb_insert_series_values(db, ids[i], ts, &(tsdb_values){TSDB_FLOAT64, v, NULL}, 3));
    }
    for (int other = 0; other < 2; other++) {
        const char *o = other ? d2 : NULL;
        snprintf(where, sizeof where, "a resampling's callback asks again, other database %d", other);
        for (int desc = 0; desc < 2; desc++) { /* 9000 values: several calls */
            tsdb_resample_opts ro = {.order = desc ? TSDB_DESC : TSDB_ASC};
            again a = {db, ids[0], o, 0};
            OK(tsdb_query_resample(db, ids[1], T0, T0 + 9000, 1, &ro, again_fn, &a));
            CHECK(a.calls >= (desc ? 1 : 3));
        }
        static const tsdb_multi_kind kinds[] = {TSDB_MULTI_VALUES, TSDB_MULTI_RESAMPLE, TSDB_MULTI_FIRST_LAST};
        for (size_t k = 0; k < 3; k++)
            for (size_t n = 1; n <= 3; n += 2) { /* one series takes no cut of its own, three do */
                snprintf(where, sizeof where, "a multi call's callback asks again, kind %d, %zu series, other database %d",
                         (int)kinds[k], n, other);
                tsdb_multi_query q = {.kind = kinds[k], .start = T0, .end = T0 + 3000, .interval_ms = 1000};
                again a = {db, ids[0], o, 0};
                OK(tsdb_query_multi(db, &q, ids, n, NULL, again_multi, &a));
                CHECK(a.calls >= (int)n);
            }
    }
    if (system(cmd))
        exit(2);
}

/* ---- the filter in a host that flushes subnormal numbers to zero (-ffast-math sets it at startup) ---- */
#if defined(__SSE2__)
#include <xmmintrin.h>
static void flushing_host(tsdb *db)
{
    static const int types[] = {TSDB_FLOAT32, TSDB_FLOAT64};
    unsigned csr = _mm_getcsr();
    for (int k = 0; k < 2; k++) {
        bool f32 = types[k] == TSDB_FLOAT32;
        double unit = f32 ? 1e-42 : 1e-315; /* subnormal: 1 to 200 of them */
        enum { N = 30000 };
        static int64_t ts[N];
        static double d[N];
        static float f[N];
        tsdb_sid id;
        OK(tsdb_series_create(db, f32 ? "flush.32" : "flush.64", (tsdb_type)types[k], NULL, &id));
        for (int i = 0; i < N; i++)
            ts[i] = T0 + i * 1000, d[i] = unit * (1 + i * 200 / N), f[i] = (float)d[i];
        OK(tsdb_insert_series_values(db, id, ts, &(tsdb_values){(tsdb_type)types[k], f32 ? (void *)f : d, NULL}, N));
        OK(tsdb_flush(db));
        tsdb_query_opts o = {.filter = {.kind = TSDB_FILTER_FLOAT, .min = unit * 50.5, .max = unit * 60.5}};
        for (int mode = 0; mode < 2; mode++) {
            snprintf(where, sizeof where, "subnormal values, float%d, flushing %d", f32 ? 32 : 64, mode);
            for (int desc = 0; desc < 2; desc++) {
                col c = {0};
                o.order = desc ? TSDB_DESC : TSDB_ASC;
                if (mode)
                    _mm_setcsr(csr | 0x8040);
                int rc = tsdb_query_values(db, id, T0, TSDB_TS_MAX, &o, col_fn, &c);
                CHECK(((_mm_getcsr() ^ csr) & 0xe040) == (mode ? 0x8040 : 0)); /* the host's mode is its own */
                _mm_setcsr(csr);
                OK(rc);
                CHECK(c.n == 10 * N / 200 && c.ts[desc ? c.n - 1 : 0] == T0 + 50 * (N / 200) * 1000LL);
                col_free(&c);
            }
            o.order = TSDB_ASC;
            tsdb_first_last_bucket *b;
            size_t nb;
            if (mode)
                _mm_setcsr(csr | 0x8040);
            int rc = tsdb_query_first_last(db, id, T0, TSDB_TS_MAX, 0, &o, &b, &nb);
            _mm_setcsr(csr);
            OK(rc);
            CHECK(nb == 1 && b->b.count == 10 * N / 200 && b->first == num(types[k], 0) + (f32 ? (double)f[50 * N / 200] : d[50 * N / 200]));
            free(b);
            /* the wrong way round, by less than flushing leaves */
            tsdb_query_opts bad = {.filter = {.kind = TSDB_FILTER_FLOAT, .min = 2e-320, .max = 1e-320}};
            col c = {0};
            if (mode)
                _mm_setcsr(csr | 0x8040);
            rc = tsdb_query_values(db, id, T0, TSDB_TS_MAX, &bad, col_fn, &c);
            _mm_setcsr(csr);
            CHECK(rc == TSDB_ERR_INVALID && c.n == 0);
            col_free(&c);
        }
    }
}
#else
static void flushing_host(tsdb *db)
{
    (void)db;
    printf("test_qfeatures: subnormal values in a flushing host: skipped (needs SSE2)\n");
}
#endif

/* The same through tsdb_query_multi: every kind, against the single calls */
static void multi_same(tsdb *db, const tsdb_sid *ids, const int *types, size_t n)
{
    snprintf(where, sizeof where, "tsdb_query_multi");
    tsdb_multi_query q = {.kind = TSDB_MULTI_FIRST_LAST, .start = T0, .end = T0 + SPAN, .interval_ms = 3600000};
    q.opts.filter = (tsdb_value_filter){.kind = TSDB_FILTER_INT, .imin = 1, .imax = 1};
    tsdb_series_result *r;
    OK(tsdb_query_multi_collect(db, &q, ids, n, NULL, &r));
    for (size_t i = 0; i < n; i++) {
        tsdb_first_last_bucket *f;
        size_t nf;
        OK(tsdb_query_first_last(db, ids[i], q.start, q.end, q.interval_ms, &q.opts, &f, &nf));
        CHECK(r[i].status == 0 && r[i].n == nf && (!nf || memcmp(r[i].buckets, f, nf * sizeof *f) == 0));
        free(f);
    }
    tsdb_series_results_free(r, n);
    q = (tsdb_multi_query){.kind = TSDB_MULTI_RESAMPLE, .start = T0 + SPAN / 3, .end = T0 + SPAN / 2, .interval_ms = 61000};
    for (int m = 0; m < 2; m++) {
        q.resample.method = m ? TSDB_RESAMPLE_LINEAR : TSDB_RESAMPLE_PREVIOUS;
        OK(tsdb_query_multi_collect(db, &q, ids, n, NULL, &r));
        for (size_t i = 0; i < n; i++) {
            if (m && (types[i] == TSDB_BOOL || types[i] == TSDB_STATE)) {
                CHECK(r[i].status == TSDB_ERR_INVALID);
                continue;
            }
            col c = {0}, x = {0};
            OK(tsdb_query_resample(db, ids[i], q.start, q.end, q.interval_ms, &q.resample, col_fn, &c));
            CHECK(r[i].status == 0 && r[i].n == c.n);
            if (r[i].n)
                col_fn(&x, r[i].ts, &r[i].values, r[i].n);
            same_rows(&x, &c);
            col_free(&c);
            col_free(&x);
        }
        tsdb_series_results_free(r, n);
    }
}

int main(int argc, char **argv)
{
    const char *base = argc > 1 ? argv[1] : "/tmp";
    const char *mutant = argc > 3 && !strcmp(argv[2], "--mutant") ? argv[3] : NULL;
    if (mutant) {
        static const struct {
            const char *name;
            int *var, v;
        } muts[] = {{"rsgap", &rs_test_mutant, RS_MUT_GAP}, {"rsdup", &rs_test_mutant, RS_MUT_DUP},
                    {"rsnobefore", &rs_test_mutant, RS_MUT_NOBEFORE}, {"vfreplaced", &vf_test_mutant, VF_MUT_REPLACED},
                    {"vfround", &vf_test_mutant, VF_MUT_ROUND}, {"vfnan", &vf_test_mutant, VF_MUT_NAN},
                    {"flstats", &vf_test_mutant, VF_MUT_FLSTATS}, {"flprio", &vf_test_mutant, VF_MUT_FLPRIO},
                    {"noplace", &vf_test_mutant, VF_MUT_NOPLACE}, {"unknown", &vf_test_mutant, VF_MUT_UNKNOWN},
                    {"flushmode", &vf_test_mutant, VF_MUT_MODE}, {"emptyok", &vf_test_mutant, VF_MUT_EMPTY},
                    {"rscuts", &rs_test_mutant, RS_MUT_CUTS}};
        size_t i = 0;
        while (i < sizeof muts / sizeof muts[0] && strcmp(muts[i].name, mutant))
            i++;
        if (i == sizeof muts / sizeof muts[0]) {
            fprintf(stderr, "unknown mutant %s\n", mutant);
            return 2;
        }
        *muts[i].var = muts[i].v;
    }
    th_watchdog("test_qfeatures", 1200);
    rng = ts_seed("test_qfeatures", 0x51f15eedull);
    char dir[512];
    snprintf(dir, sizeof dir, "%s/tsdb_qfeatures_%d", base, (int)getpid());
    for (int round = 0; round < 24 && !failures; round++) {
        char cmd[600];
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
        if (system(cmd))
            return 2;
        tsdb_options opt;
        tsdb_options_init(&opt);
        opt.granule_rows = round % 3 == 0 ? 8192 : 64 << (round % 3);
        opt.wal_sync_ms = 100;
        opt.fsync = 0;
        opt.query_threads = round & 1 ? 1 : 4;
        opt.merge_threads = 0;
        opt.wal_max_batch_rows = 2000;
        opt.flush_interval_ms = 3600000;
        opt.partition_classes = round & 2 ? 1 : 0;
        tsdb *db;
        OK(tsdb_open(dir, &opt, &db));
        if (round == 0) {
            summarized(dir);
            known_values(db);
            refused_filters(db);
            few_rows_decoded(db);
            replaced_values(db);
            first_at_ts_min(db);
            flushing_host(db);
            callbacks_ask(db, dir);
            ties(dir);
        }
        static const int types[] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_INT64, TSDB_INT64, TSDB_BOOL, TSDB_STATE, TSDB_COUNTER};
        enum { NS = sizeof types / sizeof types[0] };
        tsdb_sid ids[NS];
        for (size_t k = 0; k < NS; k++) {
            char name[32];
            snprintf(name, sizeof name, "s%zu", k);
            uint32_t fl = types[k] != TSDB_COUNTER && pick(2) ? TSDB_SERIES_UNIQUE_TS : 0;
            OK(tsdb_series_create_ex(db, name, (tsdb_type)types[k], NULL, fl, &ids[k]));
            for (int s = 1; types[k] == TSDB_STATE && s <= 3; s++) {
                uint32_t code;
                char nm[8];
                snprintf(nm, sizeof nm, "st%d", s);
                OK(tsdb_state(db, ids[k], nm, &code));
            }
            fill(db, ids[k], types[k], k == 3 ? 2 : (int)pick(2));
        }
        for (size_t k = 0; k < NS && !failures; k++) {
            col all = {0};
            snprintf(where, sizeof where, "round %d", round);
            OK(tsdb_query_values(db, ids[k], TSDB_TS_MIN, TSDB_TS_MAX, NULL, col_fn, &all));
            all.type = types[k];
            col r = readings(&all);
            for (int i = 0; i < 60 && !failures; i++)
                one_filter(db, ids[k], &all);
            for (int i = 0; i < 60 && !failures; i++)
                one_resample(db, ids[k], &all, &r);
            if (failures)
                fprintf(stderr, "round %d, series %zu\n", round, k);
            col_free(&all);
            col_free(&r);
        }
        if (!failures)
            multi_same(db, ids, types, NS);
        OK(tsdb_close(db));
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
        if (system(cmd))
            return 2;
    }
    if (failures) {
        fprintf(stderr, "test_qfeatures: %d checks failed\n", failures);
        return 1;
    }
    printf("test_qfeatures: value filter, first and last, resampling: ok\n");
    return 0;
}
