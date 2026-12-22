/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Resampling (tsdb_query_resample): one value per time of a regular grid, from the readings around it.
 *
 * Every method is local: a value depends on at most three readings on each side of its time (Akima's slopes at both
 * ends of an interval; PCHIP takes two, a line one). So a query reads three readings before the grid, the grid's range,
 * and three after it, in that order, and a window of six readings r[0..5] slides over them: the times in
 * [r[2].t, r[3].t) are answered when r[3], r[4] and r[5] are known, or known to be missing. Three queries read the
 * readings, of one cut (qcuts), so that no write is seen by one and not by the next.
 *
 * Because the methods are local, newest first is the same work in pieces from the end, each answered oldest first and
 * reversed, and a grid coarser than the data skips the rows between: feed() jumps by a search from grid time to grid
 * time, two readings back.
 *
 * The arithmetic is written out in doubles, at round-to-nearest, without contraction and without libm functions that
 * differ by CPU, so every machine answers the same bits.
 */
#include "internal.h"

#include "fpmode.h"

#define RS_MAX_POINTS (4u << 20) /* query.c MAX_BUCKETS */
#define RS_CHUNK 4096            /* values per call of the callback */
#define RS_PIECE 65536           /* grid times per piece, newest first */
#define RS_SIDE 3                /* readings a value may depend on, on each side */

int rs_test_mutant;

typedef struct rpt {
    int64_t t;
    uint64_t slot;
    double v;
    bool there; /* a reading, not an end of the data */
    bool known; /* not null */
} rpt;

typedef struct rsmp {
    int method, type, otype;
    size_t w, ow;
    uint64_t gap; /* 0: none */
    int64_t step; /* > 0 */
    int64_t x;    /* the next time to answer, */
    size_t left;  /* and how many there are from it on */
    rpt r[2 * RS_SIDE];
    /* the interval [r[2], r[3]]: decided once per interval */
    bool open;  /* it holds values */
    bool cubic; /* and da, db are the curve's slopes at its ends */
    double h, dy, da, db;
    /* output */
    int64_t *ts;
    uint8_t *vals;
    size_t n, cap;
    bool collect; /* grow the buffers (newest first), else hand them out when full */
    slot_fn fn;
    void *ctx;
    fp_mode m;
} rsmp;

/* The callback computes in the host's mode (as LTTB's does), and what it asks of tsdb is no part of this query's cut. */
static int rs_host(rsmp *q, const int64_t *ts, const void *v, size_t n)
{
    host_scope h = {0};
    if (rs_test_mutant != RS_MUT_CUTS) /* planted: a query of the callback reads the cut, and stays in it */
        h = host_enter();
    fp_restore(q->m);
    int rc = q->fn(q->ctx, ts, v, n);
    if (rs_test_mutant != RS_MUT_CUTS)
        host_leave(h);
    if (fp_test_mutant != FP_MUT_RESAMPLE)
        q->m = fp_nearest();
    return rc ? TSDB_ERR_STOPPED : 0;
}

static int rs_flush(rsmp *q)
{
    int rc = q->n ? rs_host(q, q->ts, q->vals, q->n) : 0;
    q->n = 0;
    return rc;
}

static int rs_emit(rsmp *q, uint64_t slot)
{
    if (q->n == q->cap) {
        int rc = q->collect ? TSDB_ERR_CORRUPT : rs_flush(q); /* collect: the buffer holds the whole piece */
        if (rc)
            return rc;
    }
    q->ts[q->n] = q->x;
    slot_put(q->vals, q->ow, q->n++, slot);
    q->left--;
    if (q->left)
        q->x += q->step;
    return 0;
}

static uint64_t dist(int64_t a, int64_t b) { return (uint64_t)b - (uint64_t)a; }

/* two neighbours on one curve: known, finite, and no gap between them */
static bool joined(const rsmp *q, const rpt *a, const rpt *b)
{
    return a->there && b->there && a->known && b->known && (!q->gap || dist(a->t, b->t) <= q->gap) &&
           __builtin_isfinite(a->v) && __builtin_isfinite(b->v);
}

static double slope(const rpt *a, const rpt *b) { return (b->v - a->v) / (double)dist(a->t, b->t); }

/* PCHIP's slope at a reading between two intervals (Fritsch and Butland 1984: the weighted harmonic mean) */
static double pchip_mid(double h0, double h1, double m0, double m1)
{
    if (!(m0 > 0 && m1 > 0) && !(m0 < 0 && m1 < 0))
        return 0;
    double w1 = 2 * h1 + h0, w2 = h1 + 2 * h0;
    return (w1 + w2) / (w1 / m0 + w2 / m1);
}

/* and at an end of the curve: h0, m0 the interval at the end, h1, m1 the one inside (Moler's three-point rule) */
static double pchip_end(double h0, double h1, double m0, double m1)
{
    double d = ((2 * h0 + h1) * m0 - h0 * m1) / (h0 + h1);
    if (!(d > 0 && m0 > 0) && !(d < 0 && m0 < 0))
        return 0;
    if (!(m0 > 0 && m1 > 0) && !(m0 < 0 && m1 < 0) && __builtin_fabs(d) > 3 * __builtin_fabs(m0))
        return 3 * m0;
    return d;
}

/* Akima's slope between m2 and m3, given two slopes on each side */
static double akima_at(double m1, double m2, double m3, double m4)
{
    double w1 = __builtin_fabs(m4 - m3), w2 = __builtin_fabs(m2 - m1);
    return w1 + w2 > 0 ? (w1 * m2 + w2 * m3) / (w1 + w2) : 0.5 * (m2 + m3);
}

/* What holds between r[2] and r[3]. */
static void rs_interval(rsmp *q)
{
    const rpt *r = q->r, *a = &r[2], *b = &r[3];
    q->open = q->cubic = false;
    if (q->method < TSDB_RESAMPLE_LINEAR || !a->there || !b->there || !a->known || !b->known)
        return;
    if (q->gap && dist(a->t, b->t) > q->gap)
        return;
    q->open = true;
    if (q->method == TSDB_RESAMPLE_LINEAR || !joined(q, a, b))
        return;
    double h = (double)dist(a->t, b->t), m = slope(a, b), da, db;
    bool before = joined(q, &r[1], a), after = joined(q, b, &r[4]);
    if (!before && !after)
        return; /* two readings alone: a line */
    double mb = before ? slope(&r[1], a) : 0, ma = after ? slope(b, &r[4]) : 0;
    if (q->method == TSDB_RESAMPLE_PCHIP) {
        double hb = before ? (double)dist(r[1].t, a->t) : 0, ha = after ? (double)dist(b->t, r[4].t) : 0;
        da = before ? pchip_mid(hb, h, mb, m) : pchip_end(h, ha, m, ma);
        db = after ? pchip_mid(h, ha, m, ma) : pchip_end(h, hb, m, mb);
    } else {
        /* the slopes past an end of the curve go on as the last two do */
        if (!before)
            mb = 2 * m - ma;
        if (!after)
            ma = 2 * m - mb;
        double mbb = before && joined(q, &r[0], &r[1]) ? slope(&r[0], &r[1]) : 2 * mb - m;
        double maa = after && joined(q, &r[4], &r[5]) ? slope(&r[4], &r[5]) : 2 * ma - m;
        da = akima_at(mbb, mb, m, ma);
        db = akima_at(mb, m, ma, maa);
    }
    q->h = h;
    q->da = da;
    q->db = db;
    q->dy = b->v - a->v;
    /* an overflow on the way (values near the end of double's range): the line */
    q->cubic = __builtin_isfinite(q->dy) && __builtin_isfinite(h * da) && __builtin_isfinite(h * db);
}

static double rs_between(const rsmp *q, int64_t x)
{
    const rpt *a = &q->r[2], *b = &q->r[3];
    double s = (double)dist(a->t, x) / (double)dist(a->t, b->t);
    if (q->cubic) {
        double hda = q->h * q->da, hdb = q->h * q->db;
        double v = a->v + s * (hda + s * ((3 * q->dy - 2 * hda - hdb) + s * (hda + hdb - 2 * q->dy)));
        if (q->method == TSDB_RESAMPLE_PCHIP) { /* never out of the readings' range, not by a rounding either */
            double lo = MIN(a->v, b->v), hi = MAX(a->v, b->v);
            v = v < lo ? lo : v > hi ? hi : v;
        }
        if (__builtin_isfinite(v))
            return v;
    }
    /* a line to an infinity is that infinity throughout (+inf to -inf: NaN), as twa.c's */
    if (!__builtin_isfinite(a->v) || !__builtin_isfinite(b->v))
        return a->v + b->v;
    double d = b->v - a->v;
    return __builtin_isfinite(d) ? a->v + d * s : a->v * (1 - s) + b->v * s;
}

static uint64_t f64_slot(double v)
{
    uint64_t s;
    v = canon_nan(v);
    memcpy(&s, &v, 8);
    return s;
}

static uint64_t rs_value(const rsmp *q)
{
    const rpt *a = &q->r[2], *b = &q->r[3];
    uint64_t null = type_null(q->otype);
    const rpt *p = a;
    switch (q->method) {
    case TSDB_RESAMPLE_NEAREST:
        if (!a->there || (b->there && dist(q->x, b->t) < dist(a->t, q->x)))
            p = b;
        /* fall through */
    case TSDB_RESAMPLE_PREVIOUS: {
        if (!p->there || !p->known)
            return null;
        uint64_t d = p == a ? dist(a->t, q->x) : dist(q->x, b->t);
        return q->gap && d > q->gap && rs_test_mutant != RS_MUT_GAP ? null : p->slot;
    }
    default:
        if (a->there && a->t == q->x)
            return a->known ? f64_slot(a->v) : null;
        return q->open ? f64_slot(rs_between(q, q->x)) : null;
    }
}

/* The next reading, or (p NULL) one more place without one: the times the window can now answer. */
static int rs_push(rsmp *q, const rpt *p)
{
    memmove(q->r, q->r + 1, sizeof q->r - sizeof *q->r);
    q->r[2 * RS_SIDE - 1] = p ? *p : (rpt){0};
    const rpt *a = &q->r[2], *b = &q->r[3];
    if (!q->left || (!a->there && !b->there) || (b->there && b->t <= q->x))
        return 0;
    /* nothing but the first reading's left side is left of it: r[2] is missing only there and after the last */
    rs_interval(q);
    while (q->left && (!b->there || q->x < b->t)) {
        int rc = rs_emit(q, rs_value(q));
        if (rc)
            return rc;
    }
    return 0;
}

/* Rows in time order, in chunks. Of rows with one timestamp the last is the reading, so one is held back until the
 * next timestamp comes. */
typedef struct rfeed {
    rsmp *q;
    rpt held;
    int rc;
} rfeed;

static rpt rs_row(const rsmp *q, int64_t t, const void *v, size_t i)
{
    rpt p = {.t = t, .slot = slot_get(v, q->w, i), .there = true};
    p.known = p.slot != type_null(q->type);
    if (!p.known)
        return p;
    if (q->type == TSDB_FLOAT32) {
        uint32_t b = (uint32_t)p.slot;
        float f;
        memcpy(&f, &b, 4);
        p.v = (double)f;
    } else if (q->type == TSDB_FLOAT64) {
        memcpy(&p.v, &p.slot, 8);
    } else if (q->type == TSDB_INT64 || q->type == TSDB_COUNTER) {
        p.v = (double)(int64_t)p.slot;
    }
    return p;
}

/* The first row from i on that the times from q->x on can need: two readings before the last one at or before it. */
static size_t rs_skip(const rsmp *q, const int64_t *ts, size_t i, size_t n)
{
    size_t lo = i, step = 1;
    while (lo + step < n && ts[lo + step] <= q->x)
        lo += step, step *= 2;
    if (lo == i)
        return i;
    size_t hi = MIN(lo + step, n); /* ts[lo] <= x; ts[hi] > x or the end */
    while (hi - lo > 1) {
        size_t mid = lo + (hi - lo) / 2;
        if (ts[mid] <= q->x)
            lo = mid;
        else
            hi = mid;
    }
    for (int back = 0; back < RS_SIDE; back++) { /* to the first row of the third timestamp back, lo's own included */
        while (lo > i && ts[lo - 1] == ts[lo])
            lo--;
        if (lo == i)
            return i;
        if (back + 1 < RS_SIDE)
            lo--;
    }
    return lo;
}

static int rs_feed(void *arg, const int64_t *ts, const void *v, size_t n)
{
    rfeed *f = arg;
    rsmp *q = f->q;
    for (size_t i = 0; i < n; i++) {
        if (i + 8 < n && ts[i + 8] <= q->x)
            i = rs_skip(q, ts, i, n);
        rpt p = rs_row(q, ts[i], v, i);
        if (f->held.there && (f->held.t != p.t || rs_test_mutant == RS_MUT_DUP) && (f->rc = rs_push(q, &f->held)))
            return 1;
        f->held = p;
    }
    return 0;
}

static int rs_feed_end(rfeed *f)
{
    int rc = f->held.there ? rs_push(f->q, &f->held) : 0;
    f->held.there = false;
    return rc;
}

/* The readings nearest to one side of the grid: up to RS_SIDE timestamps, those before it in p[0..n), in time order. */
typedef struct rside {
    const rsmp *q;
    rpt p[RS_SIDE + 1];
    size_t n, rows;
    bool desc;
} rside;

static int rs_side_fn(void *arg, const int64_t *ts, const void *v, size_t n)
{
    rside *s = arg;
    for (size_t i = 0; i < n; i++) {
        s->rows++;
        rpt p = rs_row(s->q, ts[i], v, i);
        if (s->n && s->p[s->n - 1].t == p.t) {
            if (!s->desc) /* oldest first the last one written comes last, newest first it came first */
                s->p[s->n - 1] = p;
            continue;
        }
        if (s->n > RS_SIDE)
            return 1;
        s->p[s->n++] = p;
    }
    return 0;
}

/* One timestamp more than needed is asked for: only then is the last needed one known to be complete (a series may hold
 * many rows of one timestamp, and then the rows asked for grow). */
static int rs_side(eng *db, uint32_t series, const rsmp *q, int64_t lo, int64_t hi, bool desc, size_t want, rside *s)
{
    for (size_t limit = want + 1;; limit *= 16) {
        *s = (rside){.q = q, .desc = desc};
        if (lo >= hi || !want)
            return 0;
        int rc = eng_query_raw_ex(db, series, lo, hi, desc, limit, rs_side_fn, s);
        if (rc && rc != TSDB_ERR_STOPPED)
            return rc;
        if (s->n > want) {
            s->n = want;
            return 0;
        }
        if (s->rows < limit || limit > SIZE_MAX / 16)
            return 0;
    }
}

/* The grid's times x0 + i * step for i in [i0, i0 + n), oldest first into q's output. */
static int rs_run(eng *db, uint32_t series, rsmp *q, int64_t x0, size_t i0, size_t n)
{
    static const uint8_t side[] = {1, 1, 1, 2, RS_SIDE};
    int64_t lo = (int64_t)((uint64_t)x0 + (uint64_t)q->step * i0);
    int64_t hi = (int64_t)((uint64_t)lo + (uint64_t)q->step * (n - 1)); /* the last time, included */
    memset(q->r, 0, sizeof q->r);
    q->x = lo;
    q->left = n;
    q->n = 0;
    /* a reading further away than that is past a gap from every one that counts */
    int64_t from = INT64_MIN, to = INT64_MAX;
    if (q->gap && q->gap < (uint64_t)INT64_MAX / 4) {
        int64_t reach = (int64_t)q->gap * RS_SIDE;
        from = sat_add(lo, -reach);
        to = sat_add(sat_add(hi, reach), 1);
    }
    size_t want = side[q->method];
    rside s;
    int rc = rs_test_mutant == RS_MUT_NOBEFORE ? (s.n = 0, 0) : rs_side(db, series, q, from, lo, true, want, &s);
    for (size_t i = s.n; rc == 0 && i-- > 0;)
        rc = rs_push(q, &s.p[i]);
    rfeed f = {.q = q};
    if (rc == 0) {
        /* INT64_MAX is no timestamp (TSDB_TS_MAX is the open end), so hi + 1 does not overflow */
        rc = eng_query_raw_ex(db, series, lo, hi + 1, false, 0, rs_feed, &f);
        if (f.rc)
            rc = f.rc;
    }
    if (rc == 0)
        rc = rs_feed_end(&f);
    if (rc == 0 && q->method != TSDB_RESAMPLE_PREVIOUS && hi + 1 < to) {
        rc = rs_side(db, series, q, hi + 1, to, false, want, &s);
        for (size_t i = 0; rc == 0 && i < s.n; i++)
            rc = rs_push(q, &s.p[i]);
    }
    for (int i = 0; rc == 0 && i < RS_SIDE; i++)
        rc = rs_push(q, NULL);
    while (rc == 0 && q->left) /* no reading near any of the rest */
        rc = rs_emit(q, type_null(q->otype));
    return rc;
}

static void rs_reverse(rsmp *q)
{
    for (size_t i = 0, j = q->n; i + 1 < j; i++) {
        j--;
        int64_t t = q->ts[i];
        q->ts[i] = q->ts[j];
        q->ts[j] = t;
        uint64_t a = slot_get(q->vals, q->ow, i), b = slot_get(q->vals, q->ow, j);
        slot_put(q->vals, q->ow, i, b);
        slot_put(q->vals, q->ow, j, a);
    }
}

static __attribute__((noinline)) int query_resample(eng *db, uint32_t series, int64_t start, size_t count,
                                                    const tsdb_resample_opts *opts, rsmp *q)
{
    bool desc = opts->order == TSDB_DESC;
    size_t i0 = 0;
    if (opts->limit && opts->limit < count) {
        if (desc)
            i0 = count - opts->limit;
        count = opts->limit;
    }
    q->collect = desc;
    q->cap = MIN(count, (size_t)(desc ? RS_PIECE : RS_CHUNK));
    q->ts = malloc(q->cap * sizeof *q->ts);
    q->vals = malloc(q->cap * q->ow);
    if (!q->ts || !q->vals)
        return TSDB_ERR_NOMEM;
    if (!desc) {
        int rc = rs_run(db, series, q, start, i0, count);
        return rc ? rc : rs_flush(q);
    }
    for (size_t left = count; left;) {
        size_t n = MIN(left, q->cap);
        left -= n;
        int rc = rs_run(db, series, q, start, i0 + left, n);
        if (rc)
            return rc;
        rs_reverse(q);
        if ((rc = rs_flush(q)))
            return rc;
    }
    return 0;
}

int eng_query_resample(eng *db, uint32_t series, int64_t start, int64_t end, int64_t step,
                       const tsdb_resample_opts *opts, slot_fn fn, void *ctx)
{
    if (start >= end)
        return 0;
    uint64_t count = step ? ((uint64_t)end - 1 - (uint64_t)start) / (uint64_t)step + 1 : 1;
    if (count > RS_MAX_POINTS)
        return TSDB_ERR_TOO_MANY_BUCKETS;
    int type = eng_series_type(db, series);
    if (type < 0)
        return 0;
    int otype = opts->method >= TSDB_RESAMPLE_LINEAR ? TSDB_FLOAT64 : type;
    rsmp q = {.method = (int)opts->method, .type = type, .otype = otype, .w = type_width(type),
              .ow = type_width(otype), .gap = (uint64_t)opts->max_gap_ms, .step = step ? step : 1, .fn = fn,
              .ctx = ctx};
    qcuts cuts;
    bool own = cur_cuts == NULL; /* else the call's, which holds every time (multi.c) */
    if (own) {
        qcuts_init(&cuts);
        cur_cuts = &cuts;
    }
    q.m = fp_nearest();
    if (fp_test_mutant == FP_MUT_RESAMPLE) /* planted: the caller's mode */
        fp_restore(q.m);
    int rc = query_resample(db, series, start, (size_t)count, opts, &q);
    fp_restore(q.m);
    if (own) {
        cur_cuts = NULL;
        qcuts_free(&cuts);
    }
    free(q.ts);
    free(q.vals);
    return rc;
}
