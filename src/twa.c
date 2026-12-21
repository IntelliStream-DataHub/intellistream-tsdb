/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Time-weighted averages.
 *
 * Consecutive readings of a series bound segments; a segment carries the
 * value of its first reading (STEP) or a straight line between both
 * (LINEAR), and covers nothing when its first reading is null (LINEAR: either
 * reading), or when it is longer than the staleness limit. A bucket's result is
 * the integral of the segments over the bucket and the query range, cut
 * exactly at the edges (include/tsdb.h has the contract).
 *
 * Fast path: each granule stores its first and last values and, over the
 * segments between its own rows, both areas, the time they cover and the
 * longest segment (granule_twa, written with the granule). A granule that no
 * other source overlaps, that lies inside the range and inside one bucket, and
 * whose longest segment is within the staleness limit adds its stored area
 * without decoding; only the segment joining it to its neighbour comes from
 * its first and last values. Granules that a bucket edge cuts are decoded in
 * parallel into per-bucket partial sums plus their first and last readings;
 * the joins between pieces are added in time order. Clusters where sources
 * overlap go through the deduplicating merge (last write wins), like the
 * other aggregates.
 *
 * The value in force at the start of the range comes from the last reading
 * before it, and a reading after the end closes the last segment: the
 * snapshot reaches back and forward by the staleness limit (without one, as far
 * as needed), and each source contributes its last granule before the range
 * and its first after it. Rows of those granules only bound segments; the
 * parts of segments outside [start, end) are cut off.
 */
#include "internal.h"
#include "fpmode.h"
#include "eccache.h"
#include "lossy.h"
#include "summary.h"
#include "tsdb_protocol.h"

#include <inttypes.h>
#include <math.h>
#include <stdlib.h>

/* A TWA bucket needs no reading of its own (a segment across it is enough), so two readings far apart can ask
 * for a bucket per millisecond between them: the limit is what one reply can carry over the wire, far below
 * the aggregates' MAX_BUCKETS, and bounds a request's memory (about 100 bytes a bucket) to some 400 MB. */
#define TWA_MAX_BUCKETS (4u << 20)
_Static_assert((uint64_t)TWA_MAX_BUCKETS * TSDB_TWA_ROW + 64 <= TSDB_MAX_FRAME, "a TWA reply must fit a frame");

/* ------------------------------------------------------------- slots */

static inline bool slot_ok(int type, const uint8_t *p)
{
    switch (type) {
    case TSDB_FLOAT64:
    case TSDB_INT64:
    case TSDB_COUNTER: {
        uint64_t x;
        memcpy(&x, p, 8);
        return x != type_null(type);
    }
    default: return load32(p) != (uint32_t)type_null(type);
    }
}

static inline double slot_val(int type, const uint8_t *p)
{
    switch (type) {
    case TSDB_FLOAT32: {
        float f;
        memcpy(&f, p, 4);
        return f;
    }
    case TSDB_FLOAT64: {
        double d;
        memcpy(&d, p, 8);
        return d;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        int64_t i;
        memcpy(&i, p, 8);
        return (double)i;
    }
    default: return (double)load32(p);
    }
}

/* ------------------------------------------------- granule statistics */

/* A short granule: the segments in order, as seg() below adds a segment inside one bucket, and the first and last
 * readings from the same loop (main's loop exactly: no reading is loaded twice). */
static inline void twa_seq(int type, const int64_t *ts, const uint8_t *v, size_t n, size_t w, granule *g)
{
    bool okp = slot_ok(type, v);
    double vp = okp ? slot_val(type, v) : 0;
    double step = 0, lin = 0;
    uint64_t sms = 0, lms = 0, gap = 0;
    g->tw_first = vp;
    g->tw_flags = okp ? 0 : GT_FIRST_NULL;
    for (size_t i = 1; i < n; i++) {
        uint64_t dt = (uint64_t)ts[i] - (uint64_t)ts[i - 1];
        gap = dt > gap ? dt : gap;
        bool ok = slot_ok(type, v + i * w);
        double x = ok ? slot_val(type, v + i * w) : 0;
        if (dt > 0 && okp) {
            step += vp * (double)dt;
            sms += dt;
            if (ok) {
                lin += (vp + x) * 0.5 * (double)dt;
                lms += dt;
            }
        }
        vp = x;
        okp = ok;
    }
    g->tw_last = vp;
    if (!okp)
        g->tw_flags |= GT_LAST_NULL;
    if (__builtin_expect(isunordered(step, lin), 0)) { /* canon_nan on both, behind one test */
        step = canon_nan(step);
        lin = canon_nan(lin);
    }
    g->tw_step = step;
    g->tw_lin = lin;
    g->tw_step_ms = sms;
    g->tw_lin_ms = lms;
    g->tw_gap = gap > UINT32_MAX ? UINT32_MAX : (uint32_t)gap;
}

static inline __attribute__((always_inline)) void granule_twa_t(int type, const int64_t *ts, const void *vv, size_t n,
                                                                 granule *g)
{
    const uint8_t *v = vv;
    size_t w = type_width(type);
    g->tw_first = g->tw_last = g->tw_step = g->tw_lin = 0;
    g->tw_step_ms = g->tw_lin_ms = 0;
    g->tw_gap = 0;
    g->tw_flags = GT_FIRST_NULL | GT_LAST_NULL;
    if (n == 0 || type == TSDB_STATE)
        return;
    if (n <= TWA_SEQ_MAX) {
        twa_seq(type, ts, v, n, w, g);
        return;
    }
    bool ok0 = slot_ok(type, v), okl = slot_ok(type, v + (n - 1) * w);
    twa_sums o;
    simd_twa(type, ts, v, n, &o);
    g->tw_first = ok0 ? slot_val(type, v) : 0;
    g->tw_flags = (ok0 ? 0 : GT_FIRST_NULL) | (okl ? 0 : GT_LAST_NULL);
    g->tw_last = okl ? slot_val(type, v + (n - 1) * w) : 0;
    g->tw_step = o.step;
    g->tw_lin = o.lin;
    g->tw_step_ms = o.sms;
    g->tw_lin_ms = o.lms;
    uint64_t gap = o.gap;
    g->tw_gap = gap > UINT32_MAX ? UINT32_MAX : (uint32_t)gap;
}

/* one copy per type: the slots' loads and null tests then cost no switch (short granules are mostly that) */
void granule_twa(int type, const int64_t *ts, const void *v, size_t n, granule *g)
{
    switch (type) {
    case TSDB_FLOAT32: granule_twa_t(TSDB_FLOAT32, ts, v, n, g); break;
    case TSDB_FLOAT64: granule_twa_t(TSDB_FLOAT64, ts, v, n, g); break;
    case TSDB_INT64:
    case TSDB_COUNTER: granule_twa_t(TSDB_INT64, ts, v, n, g); break;
    case TSDB_BOOL: granule_twa_t(TSDB_BOOL, ts, v, n, g); break;
    default: granule_twa_t(type, ts, v, n, g); break;
    }
}

/* ------------------------------------------------------------ query */

typedef struct twa_q {
    const bucketer *bk;
    bool linear;
    uint64_t max_gap; /* 0: none */
    int64_t start, end;
    int64_t floor; /* retention: readings before it have expired and start no segment */
    int type;
    size_t w;
} twa_q;

typedef struct twa_pt {
    int64_t t;
    double v;
    bool ok;
} twa_pt;

/* partial sums for one bucket */
typedef struct twa_part {
    int64_t k;
    double area;
    uint64_t ms;
    uint64_t count;
} twa_part;

/* A walk over readings in time order: the previous reading, the bucket last
 * looked up, and partial sums per bucket (keys only grow along a walk). */
typedef struct twa_cur {
    bool have;
    twa_pt p;
    int64_t k, kb, ke; /* bucket k is [kb, ke) */
    /* the newest bucket's sums, not yet in v: per row they stay in registers rather than going through memory
     * (cur_seal moves them; the same additions in the same order, so the same bits) */
    bool pend;
    twa_part e;
    twa_part *v;
    size_t n, cap;
    int err;
    int64_t val_lo, val_hi; /* A3: min/max timestamp of readings whose value entered the TWA answer */
} twa_cur;

static void cur_init(twa_cur *c)
{
    memset(c, 0, sizeof *c);
    c->kb = 1;
    c->ke = 0; /* no bucket cached */
    c->val_lo = INT64_MAX;
    c->val_hi = INT64_MIN;
}

static inline void cur_bucket(const twa_q *q, twa_cur *c, int64_t t)
{
    if (t >= c->kb && t < c->ke)
        return;
    c->k = bucketer_key(q->bk, t);
    if (q->bk->kind == BK_ONE) {
        c->kb = INT64_MIN;
        c->ke = INT64_MAX;
    } else {
        c->kb = bucketer_start(q->bk, c->k);
        c->ke = c->k == INT64_MAX ? INT64_MAX : bucketer_start(q->bk, c->k + 1);
    }
}

static void cur_push(twa_cur *c, twa_part e)
{
    if (c->n == c->cap) {
        size_t cap = c->cap ? c->cap * 2 : 16;
        twa_part *v = realloc(c->v, cap * sizeof *v);
        if (!v) {
            c->err = TSDB_ERR_NOMEM;
            return;
        }
        c->v = v;
        c->cap = cap;
    }
    c->v[c->n++] = e;
}

/* moves the pending sums into v: before anything reads v, n or err */
static inline void cur_seal(twa_cur *c)
{
    if (c->pend) {
        cur_push(c, c->e);
        c->pend = false;
    }
}

static inline void cur_add(twa_cur *c, double area, uint64_t ms, uint64_t count)
{
    if (c->pend && c->e.k == c->k) {
        c->e.area += area;
        c->e.ms += ms;
        c->e.count += count;
        return;
    }
    if (c->pend)
        cur_push(c, c->e);
    c->e = (twa_part){c->k, area, ms, count};
    c->pend = true;
}

static inline double interp(twa_pt a, twa_pt b, int64_t x)
{
    if (x == a.t)
        return a.v;
    if (x == b.t)
        return b.v;
    /* a line to an infinity is that infinity throughout (+inf to -inf: NaN), so that a segment comes out the
     * same wherever bucket edges cut it, and as granule_twa's uncut trapezoid */
    if (!isfinite(a.v) || !isfinite(b.v))
        return a.v + b.v;
    return a.v + (b.v - a.v) * ((double)((uint64_t)x - (uint64_t)a.t) / (double)((uint64_t)b.t - (uint64_t)a.t));
}

/* The segment from reading a to the next reading b, cut at the range and the bucket edges. */
static inline void seg(const twa_q *q, twa_cur *c, twa_pt a, twa_pt b)
{
    if (!a.ok || (q->linear && !b.ok))
        return;
    if (q->max_gap && (uint64_t)b.t - (uint64_t)a.t > q->max_gap)
        return;
    if (a.t < q->floor) /* an expired reading: no value is in force until the next live one */
        return;
    int64_t x = MAX(a.t, q->start), y = MIN(b.t, q->end);
    if (x < y) {
        if (a.t < c->val_lo)
            c->val_lo = a.t;
        int64_t hi_t = q->linear ? b.t : a.t;
        if (hi_t > c->val_hi)
            c->val_hi = hi_t;
    }
    while (x < y) {
        cur_bucket(q, c, x);
        int64_t e = MIN(y, c->ke);
        uint64_t len = (uint64_t)e - (uint64_t)x;
        double area = q->linear ? (interp(a, b, x) + interp(a, b, e)) * 0.5 * (double)len : a.v * (double)len;
        cur_add(c, area, len, 0);
        x = e;
    }
}

static inline void feed(const twa_q *q, twa_cur *c, twa_pt p)
{
    if (c->have)
        seg(q, c, c->p, p);
    if (p.ok && p.t >= q->start && p.t < q->end) {
        if (p.t < c->val_lo)
            c->val_lo = p.t;
        if (p.t > c->val_hi)
            c->val_hi = p.t;
        cur_bucket(q, c, p.t);
        cur_add(c, 0, 0, 1);
    }
    /* field by field: a struct copy goes through a 16-byte load of what was just stored in pieces, a store
     * forwarding stall on every row */
    c->p.t = p.t;
    c->p.v = p.v;
    c->p.ok = p.ok;
    c->have = true;
}

static inline __attribute__((always_inline)) void feed_rows_as(const twa_q *q, twa_cur *c, const int64_t *ts,
                                                               const uint8_t *v, size_t n)
{
    twa_cur l = *c; /* a local the compiler can keep in registers, whatever it inlines */
    for (size_t i = 0; i < n; i++) {
        const uint8_t *s = v + i * q->w;
        bool ok = slot_ok(q->type, s);
        feed(q, &l, (twa_pt){ts[i], ok ? slot_val(q->type, s) : 0, ok});
    }
    *c = l;
}

/* The per-row loop, once per method and specialized for float32, float64 and int64: with those known at compile
 * time, the compiler eliminates the per-row type switch and keeps the loop's state in registers. */
static void feed_rows(const twa_q *q, twa_cur *c, const int64_t *ts, const uint8_t *v, size_t n)
{
    twa_q l = *q;
    switch (q->type) {
    case TSDB_FLOAT32:
        l.type = TSDB_FLOAT32;
        l.w = 4;
        if (q->linear) {
            l.linear = true;
            feed_rows_as(&l, c, ts, v, n);
        } else {
            l.linear = false;
            feed_rows_as(&l, c, ts, v, n);
        }
        break;
    case TSDB_FLOAT64:
        l.type = TSDB_FLOAT64;
        l.w = 8;
        if (q->linear) {
            l.linear = true;
            feed_rows_as(&l, c, ts, v, n);
        } else {
            l.linear = false;
            feed_rows_as(&l, c, ts, v, n);
        }
        break;
    case TSDB_INT64:
    case TSDB_COUNTER:
        l.type = TSDB_INT64;
        l.w = 8;
        if (q->linear) {
            l.linear = true;
            feed_rows_as(&l, c, ts, v, n);
        } else {
            l.linear = false;
            feed_rows_as(&l, c, ts, v, n);
        }
        break;
    default:
        if (q->linear) {
            l.linear = true;
            feed_rows_as(&l, c, ts, v, n);
        } else {
            l.linear = false;
            feed_rows_as(&l, c, ts, v, n);
        }
        break;
    }
}

typedef struct twa_acc {
    double area;
    uint64_t ms;
    uint64_t count;
} twa_acc;

typedef struct twa_out {
    twa_acc *acc;
    int64_t b0;
    size_t nb;
} twa_out;

/* Moves a walk's partial sums into the result. */
static void flush(twa_out *o, twa_cur *c)
{
    cur_seal(c);
    for (size_t i = 0; i < c->n; i++) {
        uint64_t k = (uint64_t)c->v[i].k - (uint64_t)o->b0;
        if (k >= o->nb) /* cannot happen: contributions lie within [dmin, dmax] */
            continue;
        o->acc[k].area += c->v[i].area;
        o->acc[k].ms += c->v[i].ms;
        o->acc[k].count += c->v[i].count;
    }
    c->n = 0;
}

static int rows_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    void **a = ctx;
    feed_rows(a[0], a[1], ts, v, n);
    return 0;
}

/* One step of the walk: a granule from statistics, a decoded granule, a memtable run or a merged cluster. */
enum { PC_STATS, PC_POINT, PC_DECODE, PC_MEM, PC_MERGE };
typedef struct twa_piece {
    int kind;
    uint32_t src;
    uint32_t k;        /* PC_STATS, PC_POINT, PC_DECODE: the granule's entry in parts[src]; else TW_NONE */
    size_t a, b;       /* PC_MERGE: items [a, b) */
    /* PC_DECODE, filled by the workers */
    twa_pt first, last;
    twa_part *v;
    size_t n;
    int64_t val_lo, val_hi;
} twa_piece;

typedef struct twa_item {
    int64_t lo, hi;
    uint32_t src;
    uint32_t k; /* the granule's entry in parts[src]; TW_NONE for a memtable run */
} twa_item;
#define TW_NONE UINT32_MAX

static int cmp_twa_item(const void *a, const void *b)
{
    const twa_item *x = a, *y = b;
    if (x->lo != y->lo)
        return (x->lo > y->lo) - (x->lo < y->lo);
    if (x->src != y->src)
        return (x->src > y->src) - (x->src < y->src);
    return (x->k > y->k) - (x->k < y->k);
}

typedef struct twa_job {
    eng *db;
    qstats *qs;
    const twa_q *q;
    const snapshot *sn;
    twa_piece *pc;
    size_t *work;
    size_t nwork;
    atomic_int err;
    atomic_int cold_err;
    /* stack-allocated in twa_window: explicit 64-byte padding isolates next without over-aligning on ASan's fake stack */
    char pad_next_pre[64];
    atomic_size_t next;
    char pad_next_post[64];
} twa_job;

static void twa_worker(void *arg, int idx)
{
    (void)idx;
    twa_job *j = arg;
    eccache_clear_thread_err();
    qstats local_qs;
    if (j->qs) {
        memset(&local_qs, 0, sizeof local_qs);
        local_qs.unshared = true;
    }
    qstats *mine = cur_qstats;
    cur_qstats = j->qs ? &local_qs : NULL;
#ifdef TSDB_TEST_HOOKS
    uint64_t local_gc = 0;
    uint64_t *prev_gc = cur_granule_checks;
    cur_granule_checks = &local_gc;
#endif
    codec_ctx *cc = NULL; /* taken with the first granule: a helper that finds the work gone takes none */
    size_t cap = j->db->granule_rows;
    int64_t *ts = qscratch_get(0, cap * sizeof *ts);
    uint8_t *v = qscratch_get(1, cap * sizeof(uint64_t));
    if (!ts || !v) {
        atomic_store(&j->err, TSDB_ERR_NOMEM);
        goto out;
    }
    for (;;) {
        size_t w = atomic_fetch_add(&j->next, 1);
        if (w >= j->nwork || atomic_load_explicit(&j->err, memory_order_relaxed))
            break;
        if (!cc && !(cc = cc_get(j->db))) {
            atomic_store(&j->err, TSDB_ERR_NOMEM);
            break;
        }
        twa_piece *pc = &j->pc[j->work[w]];
        const part *p = j->sn->parts[pc->src];
        granule gb;
        int rc = granule_read_at(cc, p, pc->k, j->q->type, ts, v, cap, p->verify, &gb);
        if (rc) {
            atomic_store(&j->err, rc);
            break;
        }
        size_t n = gb.count;
        twa_cur c;
        cur_init(&c);
        feed_rows(j->q, &c, ts, v, n);
        cur_seal(&c);
        if (c.err) {
            free(c.v);
            atomic_store(&j->err, c.err);
            break;
        }
        bool ok0 = slot_ok(j->q->type, v), ok1 = slot_ok(j->q->type, v + (n - 1) * j->q->w);
        pc->first = (twa_pt){ts[0], ok0 ? slot_val(j->q->type, v) : 0, ok0};
        pc->last = (twa_pt){ts[n - 1], ok1 ? slot_val(j->q->type, v + (n - 1) * j->q->w) : 0, ok1};
        pc->v = c.v;
        pc->n = c.n;
        pc->val_lo = c.val_lo;
        pc->val_hi = c.val_hi;
        int lv = sched_leave();
        if (lv < 0)
            atomic_store(&j->err, lv);
        if (lv)
            break;
    }
out:
    {
        int ce = eccache_take_thread_err();
        if (ce != 0)
            atomic_store(&j->cold_err, ce);
    }
    if (cc)
        cc_put(j->db, cc);
    qscratch_put(ts);
    qscratch_put(v);
    if (j->qs)
        qstats_fold(j->qs, &local_qs);
    cur_qstats = mine;
#ifdef TSDB_TEST_HOOKS
    if (local_gc)
        atomic_fetch_add_explicit(&granule_checks, local_gc, memory_order_relaxed);
    cur_granule_checks = prev_gc;
#endif
}

/* One TWA query over one snapshot, window by window (bucket_windows in query.c: order, limit, early stop).
 * A window [start, end) between bucket edges is computed exactly as a query of that range: the readings
 * around it come from the same snapshot, which reaches around the whole query range. */
typedef struct twa_run {
    eng *db;
    snapshot sn;
    twa_q q;
    uint32_t series;
    int64_t lo, hi; /* the snapshot's reach */
    int64_t max_gap;
    bool force_decode;
    int64_t first, last; /* the earliest and the latest reading in the snapshot (granule bounds) */
    int64_t val_lo, val_hi; /* A3: min/max timestamp of readings whose value entered the answer */
} twa_run;

/* Covered time lies between two readings and a counted reading is one: no bucket before the first reading or
 * after the last is returned. Empty stretches between readings may still be covered, so only the ends skip. */
static bool twa_bound(void *ctx, int64_t lo, int64_t hi, bool newest, int64_t *at)
{
    const twa_run *R = ctx;
    if (R->last < lo || R->first >= hi)
        return false;
    *at = newest ? MIN(R->last, hi - 1) : MAX(R->first, lo);
    return true;
}

static int twa_window(void *ctx, int64_t start, int64_t end, void **outp, size_t *nout)
{
    twa_run *R = ctx;
    eng *db = R->db;
    snapshot sn = R->sn; /* a copy to read: eng_query_twa releases it */
    uint32_t series = R->series;
    int64_t lo = R->lo, hi = R->hi, max_gap = R->max_gap;
    bool force_decode = R->force_decode;
    twa_q q = R->q;
    q.start = start;
    q.end = end;
    const bucketer *bk = q.bk;
    int type = q.type;
    tsdb_twa_bucket **out = (tsdb_twa_bucket **)outp;
    *out = NULL;
    *nout = 0;
    int rc = 0;

    size_t nitem = 0, cap = 0;
    twa_item *items = NULL;
    twa_piece *pc = NULL;
    size_t *work = NULL;
    src *srcs = NULL;
    codec_ctx *cc = NULL;
    twa_acc *acc = NULL;
    twa_cur c;
    cur_init(&c);
    size_t npc = 0, nwork = 0;
    int64_t dmin = INT64_MAX, dmax = INT64_MIN;
    for (size_t i = 0; i < sn.np + sn.nmem && rc == 0; i++) {
        uint32_t gi = 0, gj = 1;
        if (i < sn.np) {
            /* Only within the entry's window: granules that tombstones touch were moved to mem runs (their live
             * rows only), so the neighbours found here and there are the nearest live readings. */
            const part *p = sn.parts[i];
            snap_find(&sn, i, series, start, end, &gi, &gj);
            /* the last granule before the range, unless one in it already starts before it */
            if (gi > sn.gi[i] && gx_series(p, gi - 1) == series && (gi == gj || gx_ts_min(p, gi) >= start))
                gi--;
            /* and the first after it */
            if (gj < sn.gj[i] && gx_series(p, gj) == series && (gj == gi || gx_ts_max(p, gj - 1) < end))
                gj++;
        } else if (mem_from_memtable(&sn, i - sn.np)) {
            QS_ADD(memtable_rows, sn.mem[i - sn.np].n);
        }
        for (uint32_t k = gi; k < gj; k++) {
            if (nitem == cap) {
                cap = cap ? cap * 2 : 256;
                twa_item *it = realloc(items, cap * sizeof *it);
                if (!it) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                items = it;
            }
            twa_item *it = &items[nitem++];
            it->src = (uint32_t)i;
            if (i < sn.np) {
                it->k = k;
                it->lo = gx_ts_min(sn.parts[i], k);
                it->hi = gx_ts_max(sn.parts[i], k);
            } else {
                const mem_run *r = &sn.mem[i - sn.np];
                it->k = TW_NONE;
                it->lo = r->ts[0];
                it->hi = r->ts[r->n - 1];
            }
        }
    }
    /* Outside the range, only the latest reading before it and the earliest after it bound segments that reach
     * into it: keep the items that hold them (several where sources tie on that time: last write wins there).
     * Without a staleness limit the snapshot spans all history, and every part would add a granule. */
    int64_t mb = INT64_MIN, ma = INT64_MAX;
    for (size_t k = 0; k < nitem; k++) {
        if (items[k].hi < start)
            mb = MAX(mb, items[k].hi);
        if (items[k].lo >= end)
            ma = MIN(ma, items[k].lo);
    }
    size_t kept = 0;
    uint32_t last_src = UINT32_MAX;
    for (size_t k = 0; k < nitem; k++) {
        const twa_item *it = &items[k];
        if (it->hi < mb || it->lo > ma)
            continue;
        if (it->k != TW_NONE) {
            QS_ADD(granules, 1);
            if (it->src != last_src) /* items come grouped by source */
                QS_ADD(parts, 1);
            last_src = it->src;
        }
        dmin = MIN(dmin, it->lo);
        dmax = MAX(dmax, it->hi);
        items[kept++] = *it;
    }
    nitem = kept;
    dmin = MAX(dmin, start);
    dmax = MIN(dmax, end - 1);
    if (rc || nitem == 0 || dmin > dmax)
        goto done;

    twa_out o = {.b0 = 0, .nb = 1};
    if (bk->kind != BK_ONE) {
        o.b0 = bucketer_key(bk, dmin);
        uint64_t span = (uint64_t)bucketer_key(bk, dmax) - (uint64_t)o.b0 + 1;
        if (span > TWA_MAX_BUCKETS) {
            rc = TSDB_ERR_TOO_MANY_BUCKETS;
            goto done;
        }
        if (!qbudget_ok(span * (sizeof *acc + sizeof(tsdb_twa_bucket)))) {
            rc = TSDB_ERR_DEFER; /* a multi-series task ahead of the head: run it at its turn */
            goto done;
        }
        o.nb = (size_t)span;
    }
    acc = calloc(o.nb, sizeof *acc);
    pc = malloc(nitem * sizeof *pc);
    work = malloc(nitem * sizeof *work);
    srcs = malloc((sn.np + sn.nmem) * sizeof *srcs);
    if (!acc || !pc || !work || !srcs) {
        rc = TSDB_ERR_NOMEM;
        goto done;
    }
    o.acc = acc;

    /* pieces in time order: clusters of overlapping items */
    for (size_t k = 1; k < nitem; k++) /* usually in order already (see sort_items in query.c) */
        if (items[k].lo < items[k - 1].lo) {
            qsort(items, nitem, sizeof *items, cmp_twa_item);
            break;
        }
    for (size_t a = 0; a < nitem;) {
        size_t b = a + 1;
        int64_t h = items[a].hi;
        bool multi = false;
        while (b < nitem && items[b].lo <= h) {
            multi |= items[b].src != items[a].src;
            h = MAX(h, items[b].hi);
            b++;
        }
        if (multi) {
            pc[npc++] = (twa_piece){.kind = PC_MERGE, .a = a, .b = b};
        } else {
            for (size_t k = a; k < b; k++) {
                const twa_item *it = &items[k];
                twa_piece *x = &pc[npc++];
                *x = (twa_piece){.kind = PC_MEM, .src = it->src, .k = it->k};
                if (it->k == TW_NONE)
                    continue;
                if (!force_decode && (it->hi < start || it->lo >= end)) {
                    x->kind = PC_POINT;
                    continue;
                }
                uint32_t gap = (uint32_t)gix_get(&sn.parts[it->src]->ix, it->k, GF_GAP);
                bool usable = !force_decode && it->lo >= start && it->hi < end &&
                              bucketer_key(bk, it->lo) == bucketer_key(bk, it->hi) &&
                              (!max_gap || (gap < UINT32_MAX && gap <= (uint64_t)max_gap));
                x->kind = usable ? PC_STATS : PC_DECODE;
                if (!usable)
                    work[nwork++] = npc - 1;
            }
        }
        a = b;
    }

    if (nwork) {
        twa_job j = {.db = db, .qs = cur_qstats, .q = &q, .sn = &sn, .pc = pc, .work = work, .nwork = nwork};
        atomic_init(&j.next, 0);
        atomic_init(&j.err, 0);
        atomic_init(&j.cold_err, 0);
        uint64_t rows = 0;
        for (size_t w = 0; w < nwork; w++)
            rows += (uint64_t)gx_count(sn.parts[pc[work[w]].src], pc[work[w]].k) * TWA_ROW_WEIGHT;
        sched_run(db->sched, query_threads_for(db, rows, nwork), twa_worker, &j);
        rc = atomic_load(&j.err);
        int ce = atomic_load(&j.cold_err);
        if (ce != 0)
            eccache_note_thread_err(ce);
        if (rc)
            goto done;
    }

    /* cc only for a merge of overlapping sources (PC_MERGE, below): pieces from statistics and memtable rows take
     * none, so such a query never meets every other one on the volume's cc_lock */
    for (size_t i = 0; i < npc && rc == 0; i++) {
        twa_piece *x = &pc[i];
        switch (x->kind) {
        case PC_STATS: {
            granule gb;
            gb.tw_step = gb.tw_lin = 0; /* the one not asked for stays unread */
            gb.tw_step_ms = gb.tw_lin_ms = 0;
            gx_load(sn.parts[x->src], x->k, GW_TWEND | (q.linear ? GW_TWLIN : GW_TWSTEP), &gb);
            const granule *g = &gb;
            QS_ADD(granules_from_stats, 1);
            QS_ADD(rows_from_stats, g->count);
            twa_pt first = {g->ts_min, g->tw_first, !(g->tw_flags & GT_FIRST_NULL)};
            if (c.have)
                seg(&q, &c, c.p, first);
            cur_bucket(&q, &c, g->ts_min);
            cur_add(&c, q.linear ? g->tw_lin : g->tw_step, q.linear ? g->tw_lin_ms : g->tw_step_ms,
                    g->count - g->nulls);
            if (g->count > g->nulls) {
                if (g->ts_min < c.val_lo)
                    c.val_lo = g->ts_min;
                if (g->ts_max > c.val_hi)
                    c.val_hi = g->ts_max;
            }
            c.p = (twa_pt){g->ts_max, g->tw_last, !(g->tw_flags & GT_LAST_NULL)};
            c.have = true;
            break;
        }
        case PC_POINT: {
            /* before or after the range: the segments inside it do not reach into the range */
            granule gb;
            gx_load(sn.parts[x->src], x->k, GW_TWEND, &gb);
            const granule *g = &gb;
            twa_pt first = {g->ts_min, g->tw_first, !(g->tw_flags & GT_FIRST_NULL)};
            if (c.have)
                seg(&q, &c, c.p, first);
            c.p = (twa_pt){g->ts_max, g->tw_last, !(g->tw_flags & GT_LAST_NULL)};
            c.have = true;
            break;
        }
        case PC_DECODE:
            if (c.have)
                seg(&q, &c, c.p, x->first);
            if (x->val_lo < c.val_lo)
                c.val_lo = x->val_lo;
            if (x->val_hi > c.val_hi)
                c.val_hi = x->val_hi;
            c.p = x->last;
            c.have = true;
            {
                twa_cur d = {.v = x->v, .n = x->n};
                flush(&o, &d);
            }
            break;
        case PC_MEM: {
            const mem_run *r = &sn.mem[x->src - sn.np];
            feed_rows(&q, &c, r->ts, r->v, r->n);
            break;
        }
        default: {
            /* sources overlap here: merge them so replaced rows do not count */
            size_t ns = 0;
            for (uint32_t s = 0; s < sn.np + sn.nmem; s++) {
                uint32_t gi = UINT32_MAX, gj = 0;
                bool any = false;
                for (size_t k = x->a; k < x->b; k++) {
                    if (items[k].src != s)
                        continue;
                    any = true;
                    if (s < sn.np) {
                        uint32_t idx = items[k].k;
                        gi = MIN(gi, idx);
                        gj = MAX(gj, idx + 1);
                    }
                }
                if (!any)
                    continue;
                if (s < sn.np)
                    src_init_part(&srcs[ns++], sn.parts[s], gi, gj, type);
                else
                    src_init_mem(&srcs[ns++], &sn.mem[s - sn.np], mem_prio(&sn, s - sn.np), type);
            }
            void *ctx[2] = {&q, &c};
            if (!cc)
                cc = cc_get(db);
            rc = cc ? merge_stream(cc, srcs, ns, eng_series_mode(db, series), lo, hi, rows_cb, ctx) : TSDB_ERR_NOMEM;
            for (size_t k = 0; k < ns; k++)
                src_free(&srcs[k]);
        }
        }
        cur_seal(&c);
        if (c.err)
            rc = c.err;
        flush(&o, &c);
    }

    if (rc == 0) {
        size_t nonempty = 0;
        for (size_t k = 0; k < o.nb; k++)
            nonempty += acc[k].ms || acc[k].count;
        tsdb_twa_bucket *res = malloc((nonempty ? nonempty : 1) * sizeof *res);
        if (!res) {
            rc = TSDB_ERR_NOMEM;
        } else {
            size_t n = 0;
            for (size_t k = 0; k < o.nb; k++) {
                const twa_acc *a = &acc[k];
                if (!a->ms && !a->count)
                    continue;
                tsdb_twa_bucket *r = &res[n++];
                r->start = bucketer_start(bk, o.b0 + (int64_t)k);
                r->area = isnan(a->area) ? __builtin_nan("") : a->area;
                r->covered_ms = a->ms > INT64_MAX ? INT64_MAX : (int64_t)a->ms;
                r->count = a->count;
                r->twa = a->ms ? a->area / (double)a->ms : __builtin_nan("");
                if (isnan(r->twa))
                    r->twa = __builtin_nan("");
            }
            *out = res;
            *nout = n;
            if (n > 0 && c.val_lo <= c.val_hi) {
                if (c.val_lo < R->val_lo)
                    R->val_lo = c.val_lo;
                if (c.val_hi > R->val_hi)
                    R->val_hi = c.val_hi;
            }
        }
    }
done:
    if (cc)
        cc_put(db, cc);
    for (size_t i = 0; i < npc; i++)
        if (pc[i].kind == PC_DECODE)
            free(pc[i].v);
    free(c.v);
    free(pc);
    free(work);
    free(srcs);
    free(acc);
    free(items);
    return rc;
}

static __attribute__((noinline)) int query_twa(eng *db, uint32_t series, int64_t start, int64_t end,
                                               const bucketer *bk, const tsdb_twa_opts *opts, tsdb_twa_bucket **out,
                                               size_t *nout);

typedef struct twa_bentry {
    int64_t key;
    twa_acc a;
} twa_bentry;

typedef struct twa_bmap {
    twa_bentry *e;
    size_t n, cap;
    int err;
} twa_bmap;

static twa_bentry *twa_bmap_get(twa_bmap *m, int64_t key)
{
    if (m->n > 0 && m->e[m->n - 1].key == key)
        return &m->e[m->n - 1];
    size_t lo = 0, hi = m->n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (m->e[mid].key < key)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < m->n && m->e[lo].key == key)
        return &m->e[lo];
    if (m->n >= TWA_MAX_BUCKETS) {
        m->err = TSDB_ERR_TOO_MANY_BUCKETS;
        return NULL;
    }
    if (m->n == m->cap) {
        size_t nc = m->cap ? m->cap * 2 : 16;
        twa_bentry *ne = realloc(m->e, nc * sizeof *ne);
        if (!ne) {
            m->err = TSDB_ERR_NOMEM;
            return NULL;
        }
        m->e = ne;
        m->cap = nc;
    }
    if (lo < m->n)
        memmove(&m->e[lo + 1], &m->e[lo], (m->n - lo) * sizeof *m->e);
    m->n++;
    twa_bentry *b = &m->e[lo];
    b->key = key;
    b->a = (twa_acc){0};
    return b;
}

static int twa_bmap_flush(twa_bmap *m, twa_cur *c)
{
    cur_seal(c);
    if (c->err)
        return c->err;
    for (size_t i = 0; i < c->n; i++) {
        twa_bentry *b = twa_bmap_get(m, c->v[i].k);
        if (!b)
            return m->err;
        b->a.area += c->v[i].area;
        b->a.ms += c->v[i].ms;
        b->a.count += c->v[i].count;
    }
    c->n = 0;
    return 0;
}

typedef struct twa_sum_ctx {
    const summary_list *sl;
    size_t si;
    twa_q q;
    twa_cur c;
    twa_bmap bm;
    const bucketer *bk;
    const bucketer *chk_bk;
    int64_t start, end, sum_iv;
    size_t w;
    bool done;
    int rc;
} twa_sum_ctx;

static int twa_sum_feed_entry(twa_sum_ctx *st, const summary_entry *se)
{
    const granule *g = &se->g;
    twa_pt first = {g->ts_min, g->tw_first, !(g->tw_flags & GT_FIRST_NULL)};
    twa_pt last = {g->ts_max, g->tw_last, !(g->tw_flags & GT_LAST_NULL)};
    if (g->ts_max < st->start) {
        /* Carried-in summary before [start, end): only its ending point feeds seg(). */
        if (st->c.have)
            seg(&st->q, &st->c, st->c.p, first);
        st->c.p = last;
        st->c.have = true;
        return twa_bmap_flush(&st->bm, &st->c);
    }
    if (g->ts_min >= st->end) {
        /* Closing summary at/after [start, end): only its starting point feeds seg(). */
        if (st->c.have)
            seg(&st->q, &st->c, st->c.p, first);
        st->c.p = last;
        st->c.have = true;
        st->done = true;
        return twa_bmap_flush(&st->bm, &st->c);
    }
    bool aligned = summary_interval_aligned(st->chk_bk, st->start, st->end, se->iv_start, se->iv_end);
    int64_t anchor = st->sum_iv > 0 ? se->iv_start : g->ts_min;
    if (!aligned && (anchor < st->start || anchor >= st->end)) {
        if (st->c.have)
            seg(&st->q, &st->c, st->c.p, first);
        st->c.p = last;
        st->c.have = true;
        return twa_bmap_flush(&st->bm, &st->c);
    }
    if (st->c.have)
        seg(&st->q, &st->c, st->c.p, first);
    int rc = twa_bmap_flush(&st->bm, &st->c);
    if (rc != 0)
        return rc;
    int64_t bkey = st->bk->kind == BK_ONE ? 0 : bucketer_key(st->bk, anchor);
    if (st->bk->kind == BK_BOUNDS && bkey < 0)
        bkey = 0;
    twa_bentry *b = twa_bmap_get(&st->bm, bkey);
    if (!b)
        return st->bm.err;
    double area = st->q.linear ? g->tw_lin : g->tw_step;
    uint64_t ms = st->q.linear ? g->tw_lin_ms : g->tw_step_ms;
    uint64_t cnt = g->count - g->nulls;
#ifdef TSDB_TEST_HOOKS
    if (UNLIKELY(lossy_mutant_get() == LOSSY_MUT_SUM_TWA))
        area += (st->c.have ? st->c.p.v : g->tw_first) * 1000.0;
#endif
    b->a.area += area;
    b->a.ms += ms;
    b->a.count += cnt;
    if (cnt > 0) {
        if (g->ts_min < st->c.val_lo)
            st->c.val_lo = g->ts_min;
        if (g->ts_max > st->c.val_hi)
            st->c.val_hi = g->ts_max;
    }
    summary_note_qstats(se, !aligned);
    st->c.p = last;
    st->c.have = true;
    return 0;
}

static int twa_sum_stream_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    twa_sum_ctx *st = ctx;
    const uint8_t *vb = v;
    size_t i = 0;
    while (i < n && st->rc == 0 && !st->done) {
        while (st->si < st->sl->n && st->sl->e[st->si].g.ts_min <= ts[i]) {
            st->rc = twa_sum_feed_entry(st, &st->sl->e[st->si++]);
            if (st->rc != 0 || st->done)
                return 1;
        }
        /* Refuse any raw row falling inside an already-fed summary interval [ts_min, ts_max]:
         * feeding it would move c.p backward and double-count area/covered_ms. */
        if (st->si > 0 && ts[i] <= st->sl->e[st->si - 1].g.ts_max) {
            fprintf(stderr,
                    "tsdb: TWA encountered a raw row (ts %" PRId64 ") overlapping a summarized interval [%" PRId64
                    ", %" PRId64 "]\n",
                    ts[i], st->sl->e[st->si - 1].g.ts_min, st->sl->e[st->si - 1].g.ts_max);
            st->rc = TSDB_ERR_INVALID;
            return 1;
        }
        int64_t next_sum = st->si < st->sl->n ? st->sl->e[st->si].g.ts_min : INT64_MAX;
        size_t j = i;
        while (j < n && ts[j] < next_sum)
            j++;
        bool hit_end = false;
        if (j > i && ts[j - 1] >= st->end) {
            size_t pos = i + lower_bound_i64(ts + i, j - i, st->end);
            j = pos < j ? pos + 1 : j; /* include the first row >= end to close the final segment */
            hit_end = true;
        }
        feed_rows(&st->q, &st->c, ts + i, vb + i * st->w, j - i);
        st->rc = twa_bmap_flush(&st->bm, &st->c);
        if (st->rc != 0)
            return 1;
        if (hit_end) {
            st->done = true;
            return 1;
        }
        i = j;
    }
    return (st->rc != 0 || st->done) ? 1 : 0;
}

static int query_twa_summary(twa_run *R, const summary_list *sl, int64_t start, int64_t end, int64_t raw_cutoff,
                             int64_t sum_lo, int64_t sum_horizon, int64_t sum_iv, const bucketer *bk,
                             const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    eng *db = R->db;
    const snapshot *sn = &R->sn;
    uint32_t series = R->series;
    int type = R->q.type;
    size_t w = R->q.w;
    bool approx = (opts->flags & TSDB_QOPT_APPROXIMATE) != 0;
    const bucketer *chk_bk = bk->kind == BK_ONE ? NULL : bk;
    int64_t max_gap = R->max_gap;

    int64_t dmin = INT64_MAX, dmax = INT64_MIN;
    for (size_t i = 0; i < sl->n; i++) {
        const summary_entry *se = &sl->e[i];
        if (i > 0 && se->g.ts_min <= sl->e[i - 1].g.ts_max) {
            fprintf(stderr, "tsdb: TWA encountered overlapping summary intervals (ts_min %" PRId64 " <= prev ts_max %" PRId64 ")\n",
                    se->g.ts_min, sl->e[i - 1].g.ts_max);
            return TSDB_ERR_INVALID;
        }
        if (se->g.ts_min < dmin)
            dmin = se->g.ts_min;
        if (se->g.ts_max > dmax)
            dmax = se->g.ts_max;
        if (se->iv_end <= start || se->iv_start >= end)
            continue;
        if (!summary_interval_aligned(chk_bk, start, end, se->iv_start, se->iv_end) && !approx)
            return summary_refuse_unaligned(sum_iv, se);
        if (max_gap > 0 && se->g.tw_gap > (uint64_t)max_gap) {
            fprintf(stderr, "tsdb: TWA max_gap_ms cannot split a summarized interval whose max gap exceeds it\n");
            return TSDB_ERR_INVALID;
        }
    }

    int64_t raw_lo = MAX(sum_lo, raw_cutoff);
    if (sum_iv > 0 && sum_horizon > raw_lo)
        raw_lo = sum_horizon;
    int rc = 0;
    sum_src_vec sv = {0};
    mem_run *clipped = NULL;
    if (raw_lo < R->hi) {
        clipped = sn->nmem ? calloc(sn->nmem, sizeof *clipped) : NULL;
        if (sn->nmem && !clipped) {
            rc = TSDB_ERR_NOMEM;
        } else {
            for (size_t i = 0; rc == 0 && i < sn->np; i++) {
                const part *p = sn->parts[i];
                uint32_t gi = sn->gi[i], gj = sn->gj[i];
                bool may_sum = gix_may_have_summary(p);
                uint32_t run_start = UINT32_MAX;
                for (uint32_t k = gi; rc == 0 && k < gj; k++) {
                    bool is_sum = may_sum && gx_is_summary(p, k);
                    int64_t tmin, tmax;
                    gx_ts(p, k, &tmin, &tmax);
                    bool ov = !is_sum && tmax >= raw_lo && tmin < R->hi;
                    if (ov) {
                        if (tmin < dmin)
                            dmin = tmin;
                        if (tmax > dmax)
                            dmax = tmax;
                        if (run_start == UINT32_MAX)
                            run_start = k;
                    } else if (run_start != UINT32_MAX) {
                        rc = sum_src_push_part(&sv, p, run_start, k, type);
                        run_start = UINT32_MAX;
                    }
                }
                if (rc == 0 && run_start != UINT32_MAX)
                    rc = sum_src_push_part(&sv, p, run_start, gj, type);
            }
            for (size_t i = 0; rc == 0 && i < sn->nmem; i++) {
                const mem_run *r = &sn->mem[i];
                size_t lo = lower_bound_i64(r->ts, r->n, raw_lo);
                size_t hi = lower_bound_i64(r->ts, r->n, R->hi);
                if (lo >= hi)
                    continue;
                if (r->ts[lo] < dmin)
                    dmin = r->ts[lo];
                if (r->ts[hi - 1] > dmax)
                    dmax = r->ts[hi - 1];
                clipped[i] = (mem_run){r->ts + lo, r->v + lo * w, hi - lo};
                rc = sum_src_push_mem(&sv, &clipped[i], mem_prio(sn, i), type);
            }
        }
    }

    /* Enforce TWA_MAX_BUCKETS and multi-query budget before streaming (matching normal twa_query_run). */
    if (rc == 0 && bk->kind != BK_ONE && dmin <= dmax) {
        int64_t cmin = MAX(dmin, start);
        int64_t cmax = MIN(dmax, end - 1);
        if (cmin <= cmax) {
            int64_t b0 = bucketer_key(bk, cmin);
            uint64_t span = (uint64_t)bucketer_key(bk, cmax) - (uint64_t)b0 + 1;
            if (span > TWA_MAX_BUCKETS)
                rc = TSDB_ERR_TOO_MANY_BUCKETS;
            else if (!qbudget_ok(span * (sizeof(twa_acc) + sizeof(tsdb_twa_bucket))))
                rc = TSDB_ERR_DEFER;
        }
    }

    twa_sum_ctx st = {
        .sl = sl,
        .si = 0,
        .q = R->q,
        .bk = bk,
        .chk_bk = chk_bk,
        .start = start,
        .end = end,
        .sum_iv = sum_iv,
        .w = w,
    };
    st.q.start = start;
    st.q.end = end;
    cur_init(&st.c);

    if (rc == 0 && sv.n > 0) {
        codec_ctx *cc = cc_get(db);
        if (!cc) {
            rc = TSDB_ERR_NOMEM;
        } else {
            rc = merge_stream(cc, sv.s, sv.n, eng_series_mode(db, series), raw_lo, R->hi, twa_sum_stream_cb, &st);
            if (rc == TSDB_ERR_STOPPED)
                rc = st.rc;
            cc_put(db, cc);
        }
    }
    sum_src_vec_free(&sv);
    free(clipped);

    while (rc == 0 && !st.done && st.si < sl->n)
        rc = twa_sum_feed_entry(&st, &sl->e[st.si++]);
    if (rc == 0)
        rc = twa_bmap_flush(&st.bm, &st.c);

    if (rc == 0 && st.bm.n > 0) {
        size_t nonempty = 0;
        for (size_t i = 0; i < st.bm.n; i++)
            nonempty += (st.bm.e[i].a.ms || st.bm.e[i].a.count);
        if (nonempty > 0) {
            bool desc = opts->order == TSDB_DESC;
            size_t want = (opts->limit && opts->limit < nonempty) ? opts->limit : nonempty;
            tsdb_twa_bucket *res = malloc(want * sizeof *res);
            if (!res) {
                rc = TSDB_ERR_NOMEM;
            } else {
                size_t *idx = malloc(nonempty * sizeof *idx);
                if (!idx) {
                    free(res);
                    rc = TSDB_ERR_NOMEM;
                } else {
                    size_t m = 0;
                    for (size_t i = 0; i < st.bm.n; i++)
                        if (st.bm.e[i].a.ms || st.bm.e[i].a.count)
                            idx[m++] = i;
                    for (size_t k = 0; k < want; k++) {
                        const twa_bentry *b = &st.bm.e[idx[desc ? (nonempty - 1 - k) : k]];
                        tsdb_twa_bucket *r = &res[k];
                        r->start = bucketer_start(bk, b->key);
                        r->area = isnan(b->a.area) ? __builtin_nan("") : b->a.area;
                        r->covered_ms = b->a.ms > INT64_MAX ? INT64_MAX : (int64_t)b->a.ms;
                        r->count = b->a.count;
                        r->twa = b->a.ms ? b->a.area / (double)b->a.ms : __builtin_nan("");
                        if (isnan(r->twa))
                            r->twa = __builtin_nan("");
                    }
                    free(idx);
                    *out = res;
                    *nout = want;
                    if (st.c.val_lo <= st.c.val_hi) {
                        R->val_lo = MIN(R->val_lo, st.c.val_lo);
                        R->val_hi = MAX(R->val_hi, st.c.val_hi);
                    }
                }
            }
        }
    }
    free(st.c.v);
    free(st.bm.e);
    return rc;
}

/* areas and averages at round-to-nearest whatever the caller's mode, the caller's mode put back (fpmode.h) */
int eng_query_twa(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk,
                  const tsdb_twa_opts *opts, tsdb_twa_bucket **out, size_t *nout)
{
    if (fp_test_mutant == FP_MUT_TWA) /* planted: the caller's mode */
        return query_twa(db, series, start, end, bk, opts, out, nout);
    fp_mode m = fp_nearest();
    int rc = query_twa(db, series, start, end, bk, opts, out, nout);
    fp_restore(m);
    return rc;
}

static __attribute__((noinline)) int query_twa(eng *db, uint32_t series, int64_t start, int64_t end,
                                               const bucketer *bk, const tsdb_twa_opts *opts, tsdb_twa_bucket **out,
                                               size_t *nout)
{
    *out = NULL;
    *nout = 0;
    int method = (int)opts->method;
    int64_t max_gap = opts->max_gap_ms;
    int type = eng_series_type(db, series);
    if (type == TSDB_STATE || max_gap < 0 || (method != TSDB_TWA_STEP && method != TSDB_TWA_LINEAR))
        return TSDB_ERR_INVALID;
    int64_t raw_cutoff = eng_cutoff(db, series); /* expired rows are gone at once, merged away or not */
    int64_t sum_iv = 0, sum_horizon = summary_horizon_ms(db, series, eng_now_ms(db), &sum_iv);
    int64_t eff_cutoff, snap_lo, snap_hi;
    summary_expand_bounds(raw_cutoff, sum_horizon, sum_iv, start, end, &eff_cutoff, &snap_lo, &snap_hi);
    int64_t clamped_start = MAX(start, raw_cutoff);
    if (eff_cutoff >= end || type < 0)
        return 0;
    if (sum_iv <= 0 && clamped_start >= end)
        return 0;
    int64_t orig_start = start;
    twa_run R = {.db = db, .series = series, .max_gap = max_gap, .force_decode = opts->no_stats,
                 .first = INT64_MAX, .last = INT64_MIN, .val_lo = INT64_MAX, .val_hi = INT64_MIN};
    R.q = (twa_q){.bk = bk, .linear = method == TSDB_TWA_LINEAR, .max_gap = (uint64_t)max_gap, .start = clamped_start,
                  .end = end, .floor = eff_cutoff, .type = type, .w = type_width(type)};
    /* the readings around the range that bound its first and last segments; none expired */
    R.lo = MAX(max_gap ? sat_add(orig_start, -max_gap) : INT64_MIN, eff_cutoff);
    if (sum_iv > 0 && sum_horizon > INT64_MIN && R.lo > INT64_MIN && R.lo < sum_horizon)
        R.lo = summary_iv_start(R.lo, sum_iv);
    R.hi = max_gap ? sat_add(sat_add(end, max_gap), 1) : INT64_MAX;
    if (sum_iv > 0 && sum_horizon > INT64_MIN && R.hi > INT64_MIN && R.hi - 1 < sum_horizon) {
        int64_t ive = summary_iv_end(R.hi - 1, sum_iv);
        if (ive > R.hi)
            R.hi = ive;
    }
    int rc = snapshot_take(db, series, R.q.w, R.lo, R.hi, &R.sn);
    if (rc)
        return rc;
    bool any_phys = summary_snap_may_have_physical(&R.sn);
    bool may_sum = (sum_iv > 0 && sum_horizon > INT64_MIN && orig_start < sum_horizon) || any_phys;
    if (may_sum) {
        /* Bound summary_list_build to [sum_lo, sum_hi): at most the 1 carried-in interval before orig_start and
         * 1 closing interval at/after end, instead of summarizing the entire history when max_gap == 0. */
        int64_t sum_lo = orig_start, sum_hi = end;
        if (max_gap > 0) {
            sum_lo = R.lo;
            sum_hi = R.hi;
        } else {
            int64_t prev_ts = INT64_MIN, next_ts = INT64_MAX;
            for (size_t i = 0; i < R.sn.np; i++) {
                const part *p = R.sn.parts[i];
                uint32_t gi = R.sn.gi[i], gj = R.sn.gj[i];
                if (gi >= gj)
                    continue;
                /* Rightmost granule starting < orig_start */
                uint32_t lo = gi, hi = gj;
                while (lo < hi) {
                    uint32_t mid = lo + (hi - lo) / 2;
                    if (gx_ts_min(p, mid) < orig_start)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo > gi) {
                    int64_t tmin, tmax;
                    gx_ts(p, lo - 1, &tmin, &tmax);
                    int64_t cand = tmax < orig_start ? tmax : tmin;
                    if (cand > prev_ts)
                        prev_ts = cand;
                }
                /* Leftmost granule ending >= end */
                lo = gi, hi = gj;
                while (lo < hi) {
                    uint32_t mid = lo + (hi - lo) / 2;
                    if (gx_ts_max(p, mid) < end)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo < gj) {
                    int64_t tmin, tmax;
                    gx_ts(p, lo, &tmin, &tmax);
                    int64_t cand = tmin >= end ? tmin : tmax;
                    if (cand < next_ts)
                        next_ts = cand;
                }
            }
            for (size_t i = 0; i < R.sn.nmem; i++) {
                const mem_run *mr = &R.sn.mem[i];
                if (mr->n == 0)
                    continue;
                size_t p1 = lower_bound_i64(mr->ts, mr->n, orig_start);
                if (p1 > 0 && mr->ts[p1 - 1] > prev_ts)
                    prev_ts = mr->ts[p1 - 1];
                size_t p2 = lower_bound_i64(mr->ts, mr->n, end);
                if (p2 < mr->n && mr->ts[p2] < next_ts)
                    next_ts = mr->ts[p2];
            }
            if (prev_ts > INT64_MIN) {
                int64_t clo = sum_iv > 0 ? summary_iv_start(prev_ts, sum_iv) : prev_ts;
                if (clo < sum_lo)
                    sum_lo = clo;
            }
            if (next_ts < INT64_MAX) {
                int64_t chi = sum_iv > 0 ? summary_iv_end(next_ts, sum_iv) : sat_add(next_ts, 1);
                if (chi > sum_hi)
                    sum_hi = chi;
            }
            if (sum_lo < R.lo)
                sum_lo = R.lo;
        }
        summary_list sl;
        rc = summary_list_build(db, NULL, series, type, &R.sn, raw_cutoff, sum_horizon, sum_iv, sum_lo, sum_hi,
                                true, &sl);
        if (rc == 0 && sl.n > 0) {
            bool any_ov = false;
            for (size_t i = 0; i < sl.n; i++) {
                if (sl.e[i].iv_end > orig_start && sl.e[i].iv_start < end) {
                    any_ov = true;
                    break;
                }
            }
            if (any_ov || any_phys) {
                rc = query_twa_summary(&R, &sl, orig_start, end, raw_cutoff, sum_lo, sum_horizon, sum_iv, bk, opts, out,
                                       nout);
                if (rc == 0) {
                    if (*nout > 0 && R.val_lo <= R.val_hi)
                        lossy_note_qstats(db, series, R.val_lo, sat_add(R.val_hi, 1), R.sn.lossy_finer_seq);
                    lossy_note_qstats_filter(db, series, orig_start, end, R.sn.lossy_finer_seq);
                }
                summary_list_free(&sl);
                snapshot_release(&R.sn);
                return rc;
            }
        }
        summary_list_free(&sl);
        if (rc != 0) {
            snapshot_release(&R.sn);
            return rc;
        }
    }
    start = clamped_start;
    if (start >= end) {
        snapshot_release(&R.sn);
        return 0;
    }
    R.q.start = start;
    R.q.floor = raw_cutoff;
    for (size_t i = 0; i < R.sn.np; i++)
        if (R.sn.gi[i] < R.sn.gj[i]) {
            R.first = MIN(R.first, gx_ts_min(R.sn.parts[i], R.sn.gi[i]));
            R.last = MAX(R.last, gx_ts_max(R.sn.parts[i], R.sn.gj[i] - 1));
        }
    for (size_t i = 0; i < R.sn.nmem; i++)
        if (R.sn.mem[i].n) {
            R.first = MIN(R.first, R.sn.mem[i].ts[0]);
            R.last = MAX(R.last, R.sn.mem[i].ts[R.sn.mem[i].n - 1]);
        }
    bk_windows w = {.bk = bk, .desc = opts->order == TSDB_DESC, .limit = opts->limit, .ctx = &R,
                    .run = twa_window, .bound = twa_bound, .row = sizeof(tsdb_twa_bucket)};
    rc = bucket_windows(&w, start, end, (void **)out, nout);
    if (rc == 0) {
        if (*nout > 0 && R.val_lo <= R.val_hi)
            lossy_note_qstats(db, series, R.val_lo, sat_add(R.val_hi, 1), R.sn.lossy_finer_seq);
        lossy_note_qstats_filter(db, series, start, end, R.sn.lossy_finer_seq);
    }
    snapshot_release(&R.sn);
    return rc;
}
