/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Queries.
 *
 * A query reads one series from a consistent snapshot: the parts that
 * overlap the range plus the rows of the series in the memtables. Each
 * part's granule index is sorted by (series, ts), so finding the granules of
 * one series in a time range is two binary searches per part (the sparse
 * primary index of MergeTree).
 *
 * (series, ts) is unique: when several sources hold the same timestamp, only
 * the newest source's row counts (memtables, newest first, then parts by
 * block number), so results never contain duplicates, as if every read used
 * ReplacingMergeTree's FINAL.
 *
 * Aggregates: granules are grouped into clusters of overlapping time ranges.
 * A granule that overlaps nothing from another source cannot hold a replaced
 * row, so when it lies inside the range and inside one bucket it is answered
 * from its stored count/sum/min/max without decoding; otherwise it is decoded
 * in parallel and folded with the SIMD kernels. Clusters spanning several
 * sources go through the deduplicating merge.
 *
 * Raw: sources whose time ranges are disjoint are concatenated; otherwise
 * they are merged by timestamp, again keeping the newest row per timestamp.
 *
 * Values move as slots of the series' type (4 or 8 bytes); aggregation skips
 * nulls, and a bucket whose rows are all null is reported with count 0.
 */
#include "busguard.h"
#include "internal.h"
#include "fpmode.h"
#include "eccache.h"
#include "summary.h"

#include <float.h>
#include <inttypes.h>
#include <math.h>
#include <stdlib.h>
#if LDBL_MANT_DIG != 64
#include "ext80.h"
#endif

/* The buckets one query may compute (TSDB_ERR_TOO_MANY_BUCKETS beyond), counted from the first to the last
 * reading in range: two readings far apart in 1 ms buckets ask for one per millisecond between them. 64 Mi let a
 * 37-byte request make tsdbd allocate gigabytes before it found that the reply would not fit a frame; the working
 * memory now follows the buckets with rows (bq_window), and 4 Mi, as for TWA, keep the result within a frame. */
#define MAX_BUCKETS (4u << 20)
/* No assert that MAX_BUCKETS rows fit a reply frame: it held for QUERY_AGG's 32-byte rows (removed in protocol 11),
 * but 4 Mi rows of TSDB_BUCKET_ROW (64 bytes) are the whole 256 MiB frame. tsdbd sizes replies itself: it runs a
 * query with a limit at most one row past a frame (frame_limit) and refuses a larger reply (TOO_MANY_BUCKETS). */
#define AGG_DENSE_BYTES (32u << 20) /* one dense array of bucket states (bq_window) */
#define AGG_STRIPES 64
#define AGG_STRIPE_SHIFT 10 /* 1024 consecutive buckets share a lock */

/* --------------------------------------------------------------- snapshot */


static void snap_free_parts(part **parts, size_t np, bool borrowed, bool owned)
{
    if (!borrowed) {
        for (size_t i = 0; i < np; i++)
            part_unref(parts[i]);
    }
    if (owned)
        free(parts);
}

void snapshot_release(snapshot *s)
{
    snap_free_parts(s->parts, s->np, s->borrowed, s->parts_owned);
    for (size_t i = 0; i < s->nmem; i++)
        mem_run_free(&s->mem[i]);
    free(s->mem);
    if (s->gi != s->inline_gi)
        free(s->gi);
    if (s->gj != s->inline_gj)
        free(s->gj);
    free(s->mprio);
    memset(s, 0, sizeof *s);
}

static int snapshot_prepare(eng *db, snapshot *s, uint32_t series, int64_t start, int64_t end);

/* --------------------------------------------------------------- cuts */

__thread qcuts *cur_cuts;

void qcuts_init_range(qcuts *cs, bool has_range, int64_t rstart, int64_t rend)
{
    memset(cs, 0, sizeof *cs);
    cs->has_range = has_range;
    cs->rstart = rstart;
    cs->rend = rend;
    pthread_mutex_init(&cs->lock, NULL);
}

void qcuts_init(qcuts *cs) { qcuts_init_range(cs, false, 0, 0); }

void cut_release(qcut *c)
{
    db_release(c->parts, c->np); /* frees the array */
    for (size_t i = 0; i < c->nms; i++)
        mt_unref(c->ms[i]);
    for (size_t i = 0; i < c->ntails; i++)
        mt_unref(c->tails[i]);
}

void qcuts_free(qcuts *cs)
{
    for (size_t i = 0; i < cs->n; i++) {
        eng *db = cs->c[i]->db;
        cut_release(cs->c[i]); /* the parts first: part_unref of a retired name uses the engine's directory */
        free(cs->c[i]);
        eng_cut_drop(db);
    }
    free(cs->c);
    pthread_mutex_destroy(&cs->lock);
    memset(cs, 0, sizeof *cs);
    if (cur_route && cur_route->cuts == cs) { /* the next request's cuts may lie at the same address */
        cur_route->cuts = NULL;
        cur_route->cut = NULL;
    }
}

/* The engine as snapshot_take sees it, for every series and time (or pre-filtered to [rstart, rend) when uniform
 * across a multi-series call): what a later snapshot_take would add is a newer part, a new memtable, or rows with
 * a higher lsn. */
static int cut_take_range(eng *db, qcut *c, bool has_range, int64_t rstart, int64_t rend)
{
    memset(c, 0, sizeof *c);
    c->db = db;
    c->has_range = has_range;
    c->rstart = rstart;
    c->rend = rend;
    pthread_mutex_lock(&db->lock);
    size_t want = db->nparts;
    if (has_range) {
        want = 0;
        for (size_t i = 0; i < db->nparts; i++)
            if (db->parts[i]->max_ts >= rstart && db->parts[i]->min_ts < rend)
                want++;
    }
    c->parts = malloc((want ? want : 1) * sizeof *c->parts);
    if (!c->parts) {
        pthread_mutex_unlock(&db->lock);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < db->nparts; i++) {
        part *p = db->parts[i];
        if (!has_range || (p->max_ts >= rstart && p->min_ts < rend)) {
            part_ref(p);
            c->parts[c->np++] = p;
        }
    }
    for (size_t i = 0; i < db->nflushing; i++) {
        mt_ref(db->flushing[i]);
        c->ms[c->nms++] = db->flushing[i];
    }
    uint64_t visible = eng_visible(db); /* a leader: no further than its commit point */
    pthread_mutex_lock(&db->buf_lock);
    c->visible = MIN(visible, atomic_load_explicit(&db->wal_appended, memory_order_relaxed));
    if (db->active) {
        mt_ref(db->active);
        c->ms[c->nms++] = db->active;
        c->has_active = true;
    }
    for (size_t i = 0; i < db->ntails; i++) {
        mt_ref(db->tails[i].m);
        c->tails[c->ntails++] = db->tails[i].m;
    }
    c->tail_visible = atomic_load_explicit(&db->tail_lsn, memory_order_relaxed);
    c->lossy_finer_seq = atomic_load_explicit(&db->lossy_finer_seq, memory_order_acquire);
    pthread_mutex_unlock(&db->buf_lock);
    pthread_mutex_unlock(&db->lock);
    return 0;
}

int cut_take(eng *db, qcut *c) { return cut_take_range(db, c, false, 0, 0); }

/* The request's cut of db, taken by its first series there. Each cut is allocated on its own: threads read theirs
 * after the lock is dropped while another volume's first series grows the array of pointers. */
static int cut_get(qcuts *cs, eng *db, qcut **out)
{
    route_cache *rc_cache = cur_route;
    if (rc_cache && rc_cache->cuts == cs && rc_cache->cut && rc_cache->cut->db == db) {
        *out = rc_cache->cut;
        return 0;
    }
    int rc = 0;
    pthread_mutex_lock(&cs->lock);
    size_t i = 0;
    while (i < cs->n && cs->c[i]->db != db)
        i++;
    if (i == cs->n) {
        if (cs->n == cs->cap) {
            size_t cap = cs->cap ? 2 * cs->cap : 4;
            qcut **c = realloc(cs->c, cap * sizeof *c);
            if (!c)
                rc = TSDB_ERR_NOMEM;
            else {
                cs->c = c;
                cs->cap = cap;
            }
        }
        qcut *c = rc ? NULL : calloc(1, sizeof *c);
        if (rc == 0 && !c)
            rc = TSDB_ERR_NOMEM;
        if (rc == 0 && (rc = cut_take_range(db, c, cs->has_range, cs->rstart, cs->rend)) == 0) {
            /* The cut holds parts of this engine until the request ends: it holds a reference too (the request's
             * series each hold one while they run, which is how this thread is here), so a recovery waits for the
             * request instead of replacing the engine under its parts (part_unref of an obsolete part unlinks
             * through the engine's directory), and a new engine at the old one's address is never taken for it. */
            eng_cut_hold(db);
            cs->c[cs->n++] = c;
        } else
            free(c);
    }
    *out = rc ? NULL : cs->c[i];
    pthread_mutex_unlock(&cs->lock);
    if (rc == 0 && rc_cache && rc_cache->e == db) {
        rc_cache->cuts = cs;
        rc_cache->cut = *out;
    }
    return rc;
}

/* snapshot_take from a cut: the same memtable order (tails, flushing, active), each bounded by the cut's lsn.
 * The cut already pins every c->parts[i] for the lifetime of the request, so we borrow them without per-series
 * atomic part_ref/part_unref traffic. */
int snapshot_cut(eng *db, const qcut *c, uint32_t series, size_t w, int64_t start, int64_t end,
                 snapshot *s)
{
    int rc = 0;
    s->borrowed = true;
    s->lossy_finer_seq = c->lossy_finer_seq;
    if (c->np == 0) {
        s->parts = NULL;
        s->parts_owned = false;
    } else if (c->has_range && start == c->rstart && end == c->rend) {
        /* Every part in c was already filtered for [start, end): borrow c->parts directly with zero scan/copy. */
        s->parts = c->parts;
        s->np = c->np;
        s->parts_owned = false;
    } else {
        if (c->np <= sizeof s->inline_parts / sizeof s->inline_parts[0]) {
            s->parts = s->inline_parts;
            s->parts_owned = false;
        } else {
            s->parts = malloc(c->np * sizeof *s->parts);
            s->parts_owned = s->parts != NULL;
            if (!s->parts)
                rc = TSDB_ERR_NOMEM;
        }
        for (size_t i = 0; rc == 0 && i < c->np; i++) {
            part *p = c->parts[i];
            if (p->max_ts >= start && p->min_ts < end)
                s->parts[s->np++] = p;
        }
    }
    mem_run runs[MAX_TAILS + MAX_FLUSHING + 1];
    size_t nruns = 0;
    mem_run tail_raw[MAX_TAILS];
    bool tail_sorted[MAX_TAILS];
    if (c->ntails)
        memset(tail_raw, 0, c->ntails * sizeof tail_raw[0]);
    mem_run act_raw = {0};
    bool act_sorted = true;
    /* Only tails and the active memtable may still grow: copy their raw slices under buf_lock,
     * then sort/dedup and read immutable flushing memtables completely unlocked. */
    if (rc == 0 && (c->ntails || c->has_active)) {
        pthread_mutex_lock(&db->buf_lock);
        for (size_t i = 0; rc == 0 && i < c->ntails; i++)
            rc = mt_copy_raw(c->tails[i], series, start, end, c->tail_visible, &tail_raw[i], &tail_sorted[i]);
        if (rc == 0 && c->has_active)
            rc = mt_copy_raw(c->ms[c->nms - 1], series, start, end, c->visible, &act_raw, &act_sorted);
        pthread_mutex_unlock(&db->buf_lock);
    }
    ts_mode mode = eng_series_mode(db, series);
    for (size_t i = 0; i < c->ntails; i++) {
        if (rc == 0)
            rc = mt_finish(&tail_raw[i], w, tail_sorted[i], mode);
        if (rc == 0 && tail_raw[i].n)
            runs[nruns++] = tail_raw[i];
        else
            mem_run_free(&tail_raw[i]);
    }
    size_t nflush = c->nms - (c->has_active ? 1 : 0);
    for (size_t i = 0; rc == 0 && i < nflush; i++) {
        mem_run r = {0};
        rc = mt_collect(c->ms[i], series, w, start, end, c->visible, mode, &r);
        if (rc == 0 && r.n)
            runs[nruns++] = r;
        else
            mem_run_free(&r);
    }
    if (c->has_active) {
        if (rc == 0)
            rc = mt_finish(&act_raw, w, act_sorted, mode);
        if (rc == 0 && act_raw.n)
            runs[nruns++] = act_raw;
        else
            mem_run_free(&act_raw);
    }
    if (rc == 0 && nruns) {
        s->mem = malloc(nruns * sizeof *s->mem);
        if (!s->mem) {
            rc = TSDB_ERR_NOMEM;
        } else {
            memcpy(s->mem, runs, nruns * sizeof *s->mem);
            s->nmem = nruns;
        }
    }
    if (rc && !s->mem) {
        for (size_t i = 0; i < nruns; i++)
            mem_run_free(&runs[i]);
    }
    if (rc == 0)
        rc = snapshot_prepare(db, s, series, start, end);
    if (rc)
        snapshot_release(s);
    return rc;
}

void (*snapshot_test_after_lock)(eng *db);

/* Parts and memtables as of one instant: a flush publishes its parts and
 * retires its memtable under db->lock, so nothing is seen twice or missed. */
int snapshot_take(eng *db, uint32_t series, size_t w, int64_t start, int64_t end, snapshot *s)
{
    memset(s, 0, sizeof *s);
    if (cur_cuts && (!cur_cuts->has_range || (start >= cur_cuts->rstart && end <= cur_cuts->rend))) {
        qcut *c;
        int rc = cut_get(cur_cuts, db, &c);
        return rc ? rc : snapshot_cut(db, c, series, w, start, end, s);
    }
    memtable *ms[MAX_FLUSHING];
    size_t nms = 0;
    memtable *tail_ms[MAX_TAILS];
    size_t ntail_ms = 0;
    memtable *active_m = NULL;
    int rc = 0;
    pthread_mutex_lock(&db->lock);
    /* With a WAL synced on every write, a row is visible once it is durable:
     * no reader sees a write that a power failure could still take back. That
     * includes the flushing memtables: a flush rotates the active one before
     * it writes and syncs the rest of its segment. Bound by wal_appended and
     * tail_lsn read under db->lock so rows appended after we drop db->lock
     * (possibly after a newer large insert, delete, COMMIT, or refresh) stay
     * outside this snapshot. */
    uint64_t visible = eng_visible(db); /* a leader: no further than its commit point */
    uint64_t app = atomic_load_explicit(&db->wal_appended, memory_order_acquire);
    if (app < visible)
        visible = app;
    uint64_t tail_vis = atomic_load_explicit(&db->tail_lsn, memory_order_acquire);
    s->lossy_finer_seq = atomic_load_explicit(&db->lossy_finer_seq, memory_order_acquire);
    if (db->nparts <= sizeof s->inline_parts / sizeof s->inline_parts[0]) {
        s->parts = s->inline_parts;
        s->parts_owned = false;
    } else {
        s->parts = malloc(db->nparts * sizeof *s->parts);
        s->parts_owned = s->parts != NULL;
    }
    if (s->parts) {
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            if (p->max_ts >= start && p->min_ts < end) {
                part_ref(p);
                s->parts[s->np++] = p;
            }
        }
    } else {
        rc = TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < db->nflushing; i++) {
        mt_ref(db->flushing[i]);
        ms[nms++] = db->flushing[i];
    }
    if (rc == 0) {
        for (size_t i = 0; i < db->ntails; i++) {
            mt_ref(db->tails[i].m);
            tail_ms[ntail_ms++] = db->tails[i].m;
        }
        if (db->active) {
            mt_ref(db->active);
            active_m = db->active;
        }
    }
    pthread_mutex_unlock(&db->lock);

    void (*snap_hook)(eng *) = __atomic_load_n(&snapshot_test_after_lock, __ATOMIC_ACQUIRE);
    if (UNLIKELY(snap_hook != NULL))
        snap_hook(db);

    /* Copy raw slices of mutable memtables under buf_lock alone, then drop buf_lock before sorting/deduping. */
    mem_run tails[MAX_TAILS];
    bool tail_sorted[MAX_TAILS];
    if (ntail_ms)
        memset(tails, 0, ntail_ms * sizeof tails[0]);
    mem_run active = {0};
    bool act_sorted = true;
    if (rc == 0 && (ntail_ms || active_m)) {
        pthread_mutex_lock(&db->buf_lock);
        for (size_t i = 0; rc == 0 && i < ntail_ms; i++)
            rc = mt_copy_raw(tail_ms[i], series, start, end, tail_vis, &tails[i], &tail_sorted[i]);
        if (rc == 0 && active_m)
            rc = mt_copy_raw(active_m, series, start, end, visible, &active, &act_sorted);
        pthread_mutex_unlock(&db->buf_lock);
    }
    for (size_t i = 0; i < ntail_ms; i++)
        mt_unref(tail_ms[i]);
    mt_unref(active_m);

    ts_mode mode = eng_series_mode(db, series);
    mem_run runs[MAX_TAILS + MAX_FLUSHING + 1];
    size_t nruns = 0;
    for (size_t i = 0; i < ntail_ms; i++) { /* oldest first, like the writer's memtables */
        if (rc == 0)
            rc = mt_finish(&tails[i], w, tail_sorted[i], mode);
        if (rc == 0 && tails[i].n)
            runs[nruns++] = tails[i];
        else
            mem_run_free(&tails[i]);
    }
    for (size_t i = 0; i < nms; i++) {
        /* flushing memtables are immutable: read them without locks */
        mem_run r = {0};
        if (rc == 0)
            rc = mt_collect(ms[i], series, w, start, end, visible, mode, &r);
        if (rc == 0 && r.n)
            runs[nruns++] = r;
        else
            mem_run_free(&r);
        mt_unref(ms[i]);
    }
    if (rc == 0)
        rc = mt_finish(&active, w, act_sorted, mode);
    if (rc == 0 && active.n)
        runs[nruns++] = active;
    else
        mem_run_free(&active);
    if (rc == 0 && nruns) {
        s->mem = malloc(nruns * sizeof *s->mem);
        if (!s->mem) {
            rc = TSDB_ERR_NOMEM;
        } else {
            memcpy(s->mem, runs, nruns * sizeof *s->mem);
            s->nmem = nruns;
        }
    }
    if (rc && !s->mem) {
        for (size_t i = 0; i < nruns; i++)
            mem_run_free(&runs[i]);
    }
    if (rc == 0)
        rc = snapshot_prepare(db, s, series, start, end);
    if (rc)
        snapshot_release(s);
    return rc;
}

/* Granules [*gi, *gj) of series s that may hold rows in [start, end). */
void part_find(const part *p, uint32_t s, int64_t start, int64_t end, uint32_t *gi, uint32_t *gj)
{
    uint32_t a, b;
    gix_run(&p->ix, s, &a, &b);
    uint32_t lo = a, hi = b;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (gx_ts_max(p, mid) < start)
            lo = mid + 1;
        else
            hi = mid;
    }
    *gi = lo;
    hi = b;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (gx_ts_min(p, mid) < end)
            lo = mid + 1;
        else
            hi = mid;
    }
    *gj = lo;
}

typedef struct find_arg {
    const part *p;
    bool bounds;
    uint32_t s;
    int64_t start, end;
    uint32_t *gi, *gj;
} find_arg;

static int find_g(void *arg) /* a leaf under a guard (busguard.h): it writes *gi and *gj only */
{
    const find_arg *a = arg;
    const gix *ix = &a->p->ix;
    if (a->bounds && (!ix->nruns || a->s < ix->rser[0] || a->s > ix->rser[ix->nruns - 1])) {
        *a->gi = *a->gj = 0;
        return 0;
    }
    part_find(a->p, a->s, a->start, a->end, a->gi, a->gj);
    /* The binary searches read a few pages of the index; the caller then reads every entry of [gi, gj) (bucket
     * statistics, LTTB, TWA, raw cursors) and steps one past either end, unguarded. A page between that the searches
     * skipped and that cannot be read (a bad sector, a page failing on NFS) would fault there and end the process, so
     * one byte of each such page is read here, under this guard: about one load per 128 entries the query reads
     * anyway. A page the kernel drops between this read and the caller's and cannot read again is not covered. */
    bool touch = !a->p->icopy && *a->gi < *a->gj;
#ifdef TSDB_TEST_HOOKS
    touch &= bg_test_mutant != BG_MUT_NOWINDOW;
#endif
    if (touch) {
        uint32_t lo = *a->gi ? *a->gi - 1 : 0, hi = *a->gj < ix->n ? *a->gj + 1 : ix->n;
        const volatile uint8_t *b = ix->e + (size_t)lo * ix->stride;
        const volatile uint8_t *e = ix->e + (size_t)hi * ix->stride + 7; /* gix_get loads 8 bytes */
        for (; b < e; b += 4096)
            (void)*b;
        (void)*(e - 1);
    }
    return 0;
}

int part_find_g(const part *p, const char *what, bool bounds, uint32_t s, int64_t start, int64_t end, uint32_t *gi,
                uint32_t *gj)
{
    find_arg fa = {p, bounds, s, start, end, gi, gj};
    int rc = bg_run(p, what, find_g, &fa);
    if (rc)
        *gi = *gj = 0;
    return rc;
}

typedef struct gx_arg {
    const part *p;
    uint32_t g;
    unsigned want;
    int64_t *mn, *mx;
    granule *out;
} gx_arg;

static int bounds_leaf(void *arg) /* writes *mn and *mx only */
{
    const gx_arg *a = arg;
    *a->mn = gx_ts_min(a->p, a->g);
    *a->mx = gx_ts_max(a->p, a->g);
    return 0;
}

static int load_leaf(void *arg) /* writes *out only */
{
    const gx_arg *a = arg;
    gx_load(a->p, a->g, a->want, a->out);
    return 0;
}

int gx_bounds_g(const part *p, const char *what, uint32_t g, int64_t *mn, int64_t *mx)
{
    gx_arg a = {.p = p, .g = g, .mn = mn, .mx = mx};
    return bg_run(p, what, bounds_leaf, &a);
}

int gx_load_g(const part *p, const char *what, uint32_t g, unsigned want, granule *out)
{
    gx_arg a = {.p = p, .g = g, .want = want, .out = out};
    return bg_run(p, what, load_leaf, &a);
}

/* Entry i's granules that may hold rows in [start, end), within its window. */
void snap_find(const snapshot *sn, size_t i, uint32_t series, int64_t start, int64_t end, uint32_t *gi,
                      uint32_t *gj)
{
    if (start <= sn->start && end >= sn->end) { /* the snapshot's window is the answer: no second search */
        *gi = sn->gi[i];
        *gj = sn->gj[i];
        return;
    }
    part_find(sn->parts[i], series, start, end, gi, gj);
    /* both ends clamped into the window: an empty answer stays inside it, so a caller stepping one granule
     * outward (TWA's neighbours) never reaches a granule the snapshot moved to mem */
    *gi = MIN(MAX(*gi, sn->gi[i]), sn->gj[i]);
    *gj = MAX(MIN(*gj, sn->gj[i]), sn->gi[i]);
}

typedef struct snap_build {
    part **parts;
    uint32_t *gi, *gj;
    size_t np, pcap;
    mem_run *mem;
    uint64_t *mprio;
    size_t nmem, mcap;
} snap_build;

static int sb_part(snap_build *b, part *p, uint32_t gi, uint32_t gj, bool borrowed)
{
    if (b->np == b->pcap) {
        size_t cap = b->pcap ? b->pcap * 2 : 16;
        part **x = realloc(b->parts, cap * sizeof *x);
        if (x)
            b->parts = x;
        uint32_t *y = realloc(b->gi, cap * sizeof *y);
        if (y)
            b->gi = y;
        uint32_t *z = realloc(b->gj, cap * sizeof *z);
        if (z)
            b->gj = z;
        if (!x || !y || !z)
            return TSDB_ERR_NOMEM;
        b->pcap = cap;
    }
    if (!borrowed)
        part_ref(p);
    b->parts[b->np] = p;
    b->gi[b->np] = gi;
    b->gj[b->np] = gj;
    b->np++;
    return 0;
}

static int sb_mem(snap_build *b, mem_run r, uint64_t prio)
{
    if (b->nmem == b->mcap) {
        size_t cap = b->mcap ? b->mcap * 2 : 8;
        mem_run *x = realloc(b->mem, cap * sizeof *x);
        if (x)
            b->mem = x;
        uint64_t *y = realloc(b->mprio, cap * sizeof *y);
        if (y)
            b->mprio = y;
        if (!x || !y)
            return TSDB_ERR_NOMEM;
        b->mcap = cap;
    }
    b->mem[b->nmem] = r;
    b->mprio[b->nmem] = prio;
    b->nmem++;
    return 0;
}

/* Granules [k, e) of p decoded, cut to [start, end), without the rows h deletes. */
static int decode_visible(codec_ctx *cc, const part *p, uint32_t k, uint32_t e, int type, uint32_t series,
                          int64_t start, int64_t end, const tomb_set *h, mem_run *out)
{
    size_t w = type_width(type), total = 0;
    for (uint32_t x = k; x < e; x++)
        total += gx_count(p, x);
    *out = (mem_run){.at = vf_test_mutant == VF_MUT_NOPLACE ? UINT32_MAX : k}; /* planted: after the part's others */
    out->ts = malloc(total * sizeof *out->ts + 1);
    out->v = malloc(total * w + 1);
    if (!out->ts || !out->v)
        return TSDB_ERR_NOMEM;
    IX_HOOK(p, k, IX_VISIBLE);
    for (uint32_t x = k; x < e; x++) {
        granule gb;
        gx_load(p, x, GW_LOC, &gb);
        const granule *g = &gb;
        int64_t *ts = out->ts + out->n;
        uint8_t *v = out->v + out->n * w;
        int rc = p->ec ? ec_granule_read_at(cc, p, g, x, type, ts, v, total - out->n, p->verify)
                       : granule_read_map(cc, p, g, type, ts, v, total - out->n, p->verify); /* counts loaded again */
        if (rc)
            return rc;
        size_t lo = lower_bound_i64(ts, g->count, start), hi = lower_bound_i64(ts, g->count, end);
        if (lo) {
            memmove(ts, ts + lo, (hi - lo) * sizeof *ts);
            memmove(v, v + lo * w, (hi - lo) * w);
        }
        out->n += tomb_set_filter(h, series, INT64_MIN, ts, v, w, hi - lo);
    }
    return 0;
}

/*
 * Each part entry gets its window of granules. When parts in the snapshot hold
 * tombstones, a part's granules that the tombstones of newer parts (of its
 * partition) touch are decoded and filtered into a run with the part's
 * priority; its other granules stay entries of their own, so their statistics
 * still answer aggregates. Without tombstones this is one part_find per part.
 */
static int snapshot_prepare(eng *db, snapshot *s, uint32_t series, int64_t start, int64_t end)
{
    s->start = start;
    s->end = end;
    if (s->np <= sizeof s->inline_gi / sizeof s->inline_gi[0]) {
        s->gi = s->inline_gi;
        s->gj = s->inline_gj;
    } else {
        s->gi = malloc(s->np * sizeof *s->gi);
        s->gj = malloc(s->np * sizeof *s->gj);
        if (!s->gi || !s->gj)
            return TSDB_ERR_NOMEM;
    }
    if (s->nmem) {
        s->mprio = malloc(s->nmem * sizeof *s->mprio);
        if (!s->mprio)
            return TSDB_ERR_NOMEM;
        for (size_t i = 0; i < s->nmem; i++)
            s->mprio[i] = UINT64_MAX - (s->nmem - i); /* memtables are newer than every part */
    }
    bool tombs = false;
    for (size_t i = 0; i < s->np; i++) {
        /* the first read of each part's index by a query: guarded, so a part whose mapping fails (a truncated file, a
         * bad sector) fails this query with TSDB_ERR_IO (the caller releases the snapshot), never the process */
        int frc = part_find_g(s->parts[i], "query", false, series, start, end, &s->gi[i], &s->gj[i]);
        if (frc)
            return frc;
        tombs |= s->parts[i]->nt > 0;
    }
    if (!tombs)
        return 0;

    int type = eng_series_type(db, series);
    snap_build b = {0};
    codec_ctx *cc = NULL;
    int rc = 0;
    for (size_t i = 0; rc == 0 && i < s->np; i++) {
        part *p = s->parts[i];
        tomb_set h = {0};
        for (size_t j = 0; rc == 0 && s->gi[i] < s->gj[i] && j < s->np; j++) {
            const part *q = s->parts[j];
            if (!q->nt || q->partition != p->partition || q->min_block <= p->max_block)
                continue;
            for (uint32_t t = 0; rc == 0 && t < q->nt; t++)
                if (q->t[t].series == series && q->t[t].start < end && q->t[t].end > start)
                    rc = tomb_set_add(&h, &q->t[t], 1);
        }
        tomb_set_finish(&h);
        if (rc == 0 && h.n == 0) {
            rc = sb_part(&b, p, s->gi[i], s->gj[i], s->borrowed);
        } else {
            for (uint32_t k = s->gi[i], e; rc == 0 && k < s->gj[i]; k = e) {
                if (gx_is_summary(p, k)) {
                    int64_t tmin = gx_ts_min(p, k), tmax = gx_ts_max(p, k);
                    bool hit = tomb_set_hits(&h, series, tmin, tmax);
                    if (hit) {
                        if (tomb_set_covers(&h, series, tmin, tmax)) {
                            e = k + 1; /* whole-interval delete: skip summary cleanly */
                            continue;
                        }
                        rc = TSDB_ERR_INVALID; /* partial tombstone cannot cut inside a summary granule */
                        break;
                    }
                    rc = sb_part(&b, p, k, k + 1, s->borrowed);
                    e = k + 1;
                    continue;
                }
                bool dirty = tomb_set_hits(&h, series, gx_ts_min(p, k), gx_ts_max(p, k));
                for (e = k + 1; e < s->gj[i] && !gx_is_summary(p, e) &&
                                tomb_set_hits(&h, series, gx_ts_min(p, e), gx_ts_max(p, e)) == dirty;)
                    e++;
                if (!dirty) {
                    rc = sb_part(&b, p, k, e, s->borrowed);
                    continue;
                }
                if (!cc && !(cc = cc_get(db))) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                mem_run r;
                rc = decode_visible(cc, p, k, e, type, series, start, end, &h, &r);
                if (rc == 0 && r.n)
                    rc = sb_mem(&b, r, p->max_block);
                if (rc || !r.n)
                    mem_run_free(&r);
            }
        }
        tomb_set_free(&h);
    }
    if (cc)
        cc_put(db, cc);
    for (size_t i = 0; rc == 0 && i < s->nmem; i++) {
        rc = sb_mem(&b, s->mem[i], s->mprio[i]);
        if (rc == 0)
            s->mem[i] = (mem_run){0}; /* moved */
    }
    if (rc) {
        snap_free_parts(b.parts, b.np, s->borrowed, b.parts != NULL);
        for (size_t i = 0; i < b.nmem; i++)
            if (b.mprio[i] < UINT64_MAX - s->nmem) /* decoded here; memtable runs stay with s */
                mem_run_free(&b.mem[i]);
        for (size_t i = 0, k = 0; i < b.nmem; i++) /* give moved memtable runs back */
            if (b.mprio[i] >= UINT64_MAX - s->nmem)
                s->mem[k++] = b.mem[i];
        free(b.gi);
        free(b.gj);
        free(b.mem);
        free(b.mprio);
        return rc;
    }
    snap_free_parts(s->parts, s->np, s->borrowed, s->parts_owned);
    if (s->gi != s->inline_gi)
        free(s->gi);
    if (s->gj != s->inline_gj)
        free(s->gj);
    free(s->mem);
    free(s->mprio);
    s->parts = b.parts;
    s->parts_owned = b.parts != NULL;
    s->gi = b.gi;
    s->gj = b.gj;
    s->np = b.np;
    s->mem = b.mem;
    s->mprio = b.mprio;
    s->nmem = b.nmem;
    return 0;
}

/* ---------------------------------------------------- deduplicating merge */

/* A time-ordered stream of unique timestamps from one source: a range of a
 * part's granules, or a memtable run. */

void src_init_part(src *c, const part *p, uint32_t gi, uint32_t gj, int type)
{
    memset(c, 0, sizeof *c);
    c->p = p;
    c->gi = gi;
    c->gj = gj;
    c->prio = p->max_block;
    c->at = gi;
    c->type = type;
    c->w = type_width(type);
}

/* Memtable runs are newer than every part; later memtables are newer. */
void src_init_mem(src *c, const mem_run *r, uint64_t prio, int type)
{
    memset(c, 0, sizeof *c);
    c->prio = prio;
    c->at = r->at;
    c->ts = r->ts;
    c->v = r->v;
    c->n = r->n;
    c->loaded = r->n > 0;
    c->type = type;
    c->w = type_width(type);
}

void src_free(src *c)
{
    if (c->own) {
        free(c->ts);
        free(c->v);
    }
}

static int64_t src_first_ts(const src *c) { return c->p ? gx_ts_min(c->p, c->gi) : c->ts[0]; }
static int64_t src_last_ts(const src *c) { return c->p ? gx_ts_max(c->p, c->gj - 1) : c->ts[c->n - 1]; }

/* Whether granule idx of c holds no row that c->vf lets through, by its statistics. The index's floats become doubles
 * here, so in round-to-nearest: a caller's denormals-are-zero mode would make 0 of a subnormal minimum. */
static __attribute__((noinline)) bool src_no_match_near(const src *c, uint32_t idx, uint32_t *rows)
{
    granule gb;
    gx_load(c->p, idx, GW_STAT | (type_is_int(c->type) ? GW_INT : 0), &gb);
    *rows = gb.count;
    return vf_class(c->vf, &gb) == VF_NONE;
}
static bool src_no_match(const src *c, uint32_t idx, uint32_t *rows)
{
    if (vf_test_mutant == VF_MUT_MODE) /* planted: the caller's mode */
        return src_no_match_near(c, idx, rows);
    fp_mode m = fp_nearest();
    bool none = src_no_match_near(c, idx, rows);
    fp_restore(m);
    return none;
}

/* Decodes granules until one has rows in [start, end), or the source ends. */
static int src_fill(codec_ctx *cc, src *c, int64_t start, int64_t end)
{
    if (c->loaded || !c->p)
        return 0;
    if (!c->own && c->gi < c->gj) {
        /* as many rows as its largest granule, not the part's granule size: a query holds a source per part of
           its range at once, and parts of small batches (unmerged, or many series each) have granules of a few
           hundred rows. Sized by granule_rows, 4,500 such parts asked for 576 MB per query, and the heap's trim
           and the page faults after it were a third of a raw scan. A count above the buffers (loaded again below,
           and changed in the mapping since) is refused by granule_read before it decodes. */
        uint32_t rows = 1;
        for (uint32_t k = c->gi; k < c->gj; k++)
            rows = MAX(rows, gx_count(c->p, k));
        rows = MIN(rows, c->p->grows);
        c->ts = malloc(rows * sizeof *c->ts);
        c->v = malloc(rows * c->w);
        c->own = true;
        c->cap = rows;
        if (!c->ts || !c->v)
            return TSDB_ERR_NOMEM;
        IX_HOOK(c->p, c->gi, IX_SRC);
    }
    while (c->gi < c->gj) {
        granule gb;
        uint32_t idx = c->gi++;
        uint32_t skipped;
        if (c->vf && src_no_match(c, idx, &skipped)) {
            QS_ADD(granules_from_stats, 1);
            QS_ADD(rows_from_stats, skipped);
            continue;
        }
        gx_load(c->p, idx, GW_LOC | GW_TIME, &gb);
        const granule *g = &gb;
        int rc = c->p->ec ? ec_granule_read_at(cc, c->p, g, idx, c->type, c->ts, c->v, c->cap, c->p->verify)
                          : granule_read_map(cc, c->p, g, c->type, c->ts, c->v, c->cap, c->p->verify);
        if (rc)
            return rc;
        c->pos = g->ts_min >= start ? 0 : lower_bound_i64(c->ts, g->count, start);
        c->n = g->ts_max < end ? g->count : lower_bound_i64(c->ts, g->count, end);
        if (c->pos < c->n) {
            c->loaded = true;
            return 0;
        }
    }
    return 0;
}

static int src_advance(codec_ctx *cc, src *c, size_t rows, int64_t start, int64_t end)
{
    c->pos += rows;
    if (c->pos < c->n)
        return 0;
    c->loaded = false;
    return src_fill(cc, c, start, end);
}


static inline bool src_before(const src *a, const src *b, ts_mode mode)
{
    int64_t ta = a->ts[a->pos], tb = b->ts[b->pos];
    if (ta != tb)
        return ta < tb;
    if (a->prio != b->prio)
        return mode == TS_MODE_DUP ? a->prio < b->prio : a->prio > b->prio;
    if (a->at != b->at) /* one part's */
        return mode == TS_MODE_DUP ? a->at < b->at : a->at > b->at;
    return a < b;
}

static inline void src_heap_sift_down(src **h, size_t n, size_t i, ts_mode mode)
{
    src *x = h[i];
    for (;;) {
        size_t l = 2 * i + 1;
        if (l >= n)
            break;
        size_t r = l + 1;
        size_t best = (r < n && src_before(h[r], h[l], mode)) ? r : l;
        if (!src_before(h[best], x, mode))
            break;
        h[i] = h[best];
        i = best;
    }
    h[i] = x;
}

/* Emits the union of the sources in time order according to mode:
 * - TS_MODE_DUP: emit all rows in (ts ASC, source prio ASC / insertion) order;
 * - TS_MODE_UNIQUE: emit the highest-priority source's row per timestamp;
 * - TS_MODE_COUNTER: coalesce equal timestamps by saturating int64 delta sum.
 * Every live source is kept decoded, so the head timestamps are exact. Uses a
 * binary min-heap when more than 8 sources are active, keeping a tiny linear scan for <= 8. */
int merge_stream(codec_ctx *cc, src *cur, size_t nc, ts_mode mode, int64_t start, int64_t end, slot_fn fn, void *ctx)
{
    int rc = 0;
    size_t hn = 0;
    for (size_t i = 0; i < nc && rc == 0; i++) {
        rc = src_fill(cc, &cur[i], start, end);
        if (rc == 0 && cur[i].loaded)
            hn++;
    }
    if (rc || hn == 0)
        return rc;
    if (hn <= 8) {
        while (rc == 0) {
            src *c = NULL;
            int64_t bound = INT64_MAX;
            bool has_bound = false;
            for (size_t i = 0; i < nc; i++) {
                src *x = &cur[i];
                if (!x->loaded)
                    continue;
                int64_t t = x->ts[x->pos];
                if (!c || src_before(x, c, mode)) {
                    if (c) {
                        int64_t ct = c->ts[c->pos];
                        if (!has_bound || ct < bound)
                            bound = ct;
                        has_bound = true;
                    }
                    c = x;
                } else if (!has_bound || t < bound) {
                    bound = t;
                    has_bound = true;
                }
            }
            if (!c)
                break;
            int64_t head = c->ts[c->pos];
            if (has_bound && head == bound && mode == TS_MODE_COUNTER) {
                int64_t acc = (int64_t)slot_get(c->v, 8, c->pos);
                rc = src_advance(cc, c, 1, start, end);
                for (size_t i = 0; i < nc && rc == 0; i++) {
                    if (&cur[i] != c && cur[i].loaded && cur[i].ts[cur[i].pos] == head) {
                        acc = counter_slot_add(acc, (int64_t)slot_get(cur[i].v, 8, cur[i].pos));
                        rc = src_advance(cc, &cur[i], 1, start, end);
                    }
                }
                if (rc == 0 && fn(ctx, &head, &acc, 1))
                    return TSDB_ERR_STOPPED;
                continue;
            }
            size_t e = c->n;
            if (has_bound) {
                if (head < bound) {
                    e = c->pos + lower_bound_i64(c->ts + c->pos, c->n - c->pos, bound);
                } else if (mode == TS_MODE_DUP) {
                    e = c->pos + 1;
                    while (e < c->n && c->ts[e] == head)
                        e++;
                } else {
                    e = c->pos + 1;
                }
            }
            if (fn(ctx, c->ts + c->pos, c->v + c->pos * c->w, e - c->pos))
                return TSDB_ERR_STOPPED;
            rc = src_advance(cc, c, e - c->pos, start, end);
            if (mode == TS_MODE_UNIQUE && has_bound && head == bound) {
                /* the same timestamp in older sources: replaced, drop it */
                for (size_t i = 0; i < nc && rc == 0; i++)
                    if (&cur[i] != c && cur[i].loaded && cur[i].ts[cur[i].pos] == head)
                        rc = src_advance(cc, &cur[i], 1, start, end);
            }
        }
        return rc;
    }

    src *heap_buf[64];
    src **heap = hn <= sizeof heap_buf / sizeof heap_buf[0] ? heap_buf : malloc(hn * sizeof *heap);
    if (!heap)
        return TSDB_ERR_NOMEM;
    size_t j = 0;
    for (size_t i = 0; i < nc; i++)
        if (cur[i].loaded)
            heap[j++] = &cur[i];
    for (size_t i = hn / 2; i > 0; i--)
        src_heap_sift_down(heap, hn, i - 1, mode);

    while (rc == 0 && hn > 0) {
        src *c = heap[0];
        int64_t head = c->ts[c->pos];
        int64_t bound = INT64_MAX;
        bool has_bound = hn > 1;
        if (hn == 2) {
            bound = heap[1]->ts[heap[1]->pos];
        } else if (hn >= 3) {
            int64_t t1 = heap[1]->ts[heap[1]->pos], t2 = heap[2]->ts[heap[2]->pos];
            bound = t1 < t2 ? t1 : t2;
        }
        if (has_bound && head == bound && mode == TS_MODE_COUNTER) {
            int64_t acc = (int64_t)slot_get(c->v, 8, c->pos);
            rc = src_advance(cc, c, 1, start, end);
            if (rc)
                break;
            if (!c->loaded) {
                heap[0] = heap[--hn];
                if (hn)
                    src_heap_sift_down(heap, hn, 0, mode);
            } else {
                src_heap_sift_down(heap, hn, 0, mode);
            }
            while (rc == 0 && hn > 0 && heap[0]->ts[heap[0]->pos] == head) {
                src *d = heap[0];
                acc = counter_slot_add(acc, (int64_t)slot_get(d->v, 8, d->pos));
                rc = src_advance(cc, d, 1, start, end);
                if (rc)
                    break;
                if (!d->loaded) {
                    heap[0] = heap[--hn];
                    if (hn)
                        src_heap_sift_down(heap, hn, 0, mode);
                } else {
                    src_heap_sift_down(heap, hn, 0, mode);
                }
            }
            if (rc == 0 && fn(ctx, &head, &acc, 1)) {
                rc = TSDB_ERR_STOPPED;
                break;
            }
            continue;
        }
        size_t e = c->n;
        if (has_bound) {
            if (head < bound) {
                e = c->pos + lower_bound_i64(c->ts + c->pos, c->n - c->pos, bound);
            } else if (mode == TS_MODE_DUP) {
                e = c->pos + 1;
                while (e < c->n && c->ts[e] == head)
                    e++;
            } else {
                e = c->pos + 1;
            }
        }
        if (fn(ctx, c->ts + c->pos, c->v + c->pos * c->w, e - c->pos)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        rc = src_advance(cc, c, e - c->pos, start, end);
        if (rc)
            break;
        if (!c->loaded) {
            heap[0] = heap[--hn];
            if (hn)
                src_heap_sift_down(heap, hn, 0, mode);
        } else {
            src_heap_sift_down(heap, hn, 0, mode);
        }
        if (mode == TS_MODE_UNIQUE && has_bound && head == bound) {
            while (rc == 0 && hn > 0 && heap[0]->ts[heap[0]->pos] == head) {
                src *d = heap[0];
                rc = src_advance(cc, d, 1, start, end);
                if (rc)
                    break;
                if (!d->loaded) {
                    heap[0] = heap[--hn];
                    if (hn)
                        src_heap_sift_down(heap, hn, 0, mode);
                } else {
                    src_heap_sift_down(heap, hn, 0, mode);
                }
            }
        }
    }
    if (heap != heap_buf)
        free(heap);
    return rc;
}

/* --------------------------------------------------------------- buckets */

static const int64_t unit_ms[] = {0, 1000, 60000, 3600000};

int bucketer_init(bucketer *bk, int64_t start, const tsdb_group *g)
{
    memset(bk, 0, sizeof *bk);
    bk->start = start;
    if (!g) {
        bk->kind = BK_ONE;
        return 0;
    }
    if (g->unit < TSDB_SECOND || g->unit > TSDB_YEAR)
        return TSDB_ERR_INVALID;
    if (g->timezone && strcmp(g->timezone, "UTC") != 0)
        return TSDB_ERR_INVALID; /* UTC only: a client turns local periods into bounds */
    bk->count = g->count ? g->count : 1;
    if (g->unit <= TSDB_HOUR) {
        bk->kind = BK_FIXED;
        bk->interval = unit_ms[g->unit] * bk->count;
        return 0;
    }
    bk->kind = BK_CALENDAR;
    bk->unit = g->unit;
    return 0;
}

size_t bounds_checked; /* bounds bounds_check has looked at so far; tests */

int bounds_check(const int64_t *bounds, size_t n)
{
    __atomic_fetch_add(&bounds_checked, n, __ATOMIC_RELAXED);
    if (n == 0)
        return TSDB_ERR_INVALID;
    for (size_t i = 1; i < n; i++)
        if (bounds[i] <= bounds[i - 1])
            return TSDB_ERR_INVALID;
    return 0;
}

int bucketer_bounds(bucketer *bk, const int64_t *bounds, size_t n, bool checked)
{
    memset(bk, 0, sizeof *bk);
    int rc = checked ? (n ? 0 : TSDB_ERR_INVALID) : bounds_check(bounds, n);
    if (rc)
        return rc;
    bk->kind = BK_BOUNDS;
    bk->bounds = bounds;
    bk->nbounds = n;
    return 0;
}

static inline int64_t days_from_civil(int64_t y, unsigned m, unsigned d)
{
    y -= m <= 2;
    int64_t era = (y >= 0 ? y : y - 399) / 400;
    unsigned yoe = (unsigned)(y - era * 400);
    unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}

static inline void civil_from_days(int64_t days, int64_t *y, int *m)
{
    int64_t z = days + 719468, era = (z >= 0 ? z : z - 146096) / 146097;
    unsigned doe = (unsigned)(z - era * 146097), yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100), mp = (5 * doy + 2) / 153;
    *m = (int)(mp < 10 ? mp + 3 : mp - 9);
    *y = (int64_t)yoe + era * 400 + (*m <= 2);
}

/* index of the UTC calendar unit (days, ISO weeks, months, quarters, years since 1970) */
static int64_t cal_index(const bucketer *bk, int64_t ts)
{
    int64_t day = floor_div(ts, 86400000);
    switch (bk->unit) {
    case TSDB_DAY: return day;
    case TSDB_WEEK: return floor_div(day + 3, 7); /* 1970-01-01 was a Thursday */
    default: {
        int64_t y;
        int m;
        civil_from_days(day, &y, &m);
        int64_t month = (y - 1970) * 12 + (m - 1);
        return bk->unit == TSDB_MONTH ? month : bk->unit == TSDB_QUARTER ? floor_div(month, 3) : y - 1970;
    }
    }
}

/* the day (since 1970) on which calendar unit `idx` begins */
static int64_t cal_start_day(const bucketer *bk, int64_t idx)
{
    switch (bk->unit) {
    case TSDB_DAY: return idx;
    case TSDB_WEEK: return idx * 7 - 3;
    case TSDB_MONTH:
    case TSDB_QUARTER: {
        int64_t month = bk->unit == TSDB_MONTH ? idx : idx * 3;
        return days_from_civil(1970 + floor_div(month, 12), (unsigned)(month - floor_div(month, 12) * 12) + 1, 1);
    }
    default: return days_from_civil(1970 + idx, 1, 1);
    }
}

static inline int64_t bk_key(const bucketer *bk, int64_t ts)
{
    switch (bk->kind) {
    case BK_ONE: return 0;
    case BK_FIXED: return floor_div(ts, bk->interval);
    case BK_BOUNDS: { /* the last bound at or before ts */
        size_t i = lower_bound_i64(bk->bounds, bk->nbounds, sat_add(ts, 1));
        return (int64_t)i - 1;
    }
    default: return floor_div(cal_index(bk, ts), bk->count);
    }
}

/* The first instant (ms) of bucket `key`. */
static inline int64_t bk_start(const bucketer *bk, int64_t key)
{
    switch (bk->kind) {
    case BK_ONE: return bk->start;
    case BK_FIXED: return sat_mul(key, bk->interval);
    case BK_BOUNDS: return key < 0 ? INT64_MIN : (size_t)key < bk->nbounds ? bk->bounds[key] : INT64_MAX;
    default: return sat_mul(cal_start_day(bk, key * bk->count), 86400000);
    }
}

int64_t bucketer_key(const bucketer *bk, int64_t ts) { return bk_key(bk, ts); }
int64_t bucketer_start(const bucketer *bk, int64_t key) { return bk_start(bk, key); }

/* -------------------------------------------------------------- aggregate */

/* u[k..] += x * y, in 64-bit limbs (the carry runs off the top of a 256-bit number: never, for the callers) */
static void mul_add256(uint64_t u[4], int k, uint64_t x, uint64_t y)
{
    unsigned __int128 p = (unsigned __int128)x * y;
    unsigned __int128 c = 0;
    for (int i = k; i < 4; i++) {
        c += u[i];
        if (i == k)
            c += (uint64_t)p;
        else if (i == k + 1)
            c += (uint64_t)(p >> 64);
        u[i] = (uint64_t)c;
        c >>= 64;
    }
}

/* Integer variances from the exact sums: n^2 var_pop = n sum(x^2) - sum(x)^2,
 * a 256-bit integer, exact; converted once to long double (64-bit mantissa on
 * x86, so two roundings at most before the final one to double; src/ext80.h
 * does the same where long double is another format). Depends on the multiset
 * of values only: the same bits whatever the order. */
static void int_variance(const agg_state *a, const agg_dev *x, double *vp, double *vs)
{
    uint64_t n = a->count, A[4] = {0}, B[4] = {0}, D[4];
    mul_add256(A, 0, n, (uint64_t)x->isq);
    mul_add256(A, 1, n, (uint64_t)(x->isq >> 64));
    mul_add256(A, 2, n, x->isq_hi);
    unsigned __int128 s = a->isum < 0 ? -(unsigned __int128)a->isum : (unsigned __int128)a->isum;
    uint64_t lo = (uint64_t)s, hi = (uint64_t)(s >> 64);
    mul_add256(B, 0, lo, lo);
    mul_add256(B, 1, lo, hi);
    mul_add256(B, 1, lo, hi);
    mul_add256(B, 2, hi, hi);
    unsigned __int128 borrow = 0;
    for (int i = 0; i < 4; i++) {
        unsigned __int128 d = (unsigned __int128)A[i] - B[i] - borrow;
        D[i] = (uint64_t)d;
        borrow = (d >> 64) ? 1 : 0;
    }
#if LDBL_MANT_DIG == 64
    long double num = 0;
    for (int i = 3; i >= 0; i--)
        num = num * 0x1p64L + (long double)D[i];
    long double ln = (long double)n;
    *vp = (double)(num / (ln * ln));
    *vs = n > 1 ? (double)(num / (ln * (long double)(n - 1))) : nan_canonical();
#else
    /* long double is not the x87 format here (arm64): the same arithmetic in integers, for the same bits */
    *vs = nan_canonical();
    ext80_variance(D, n, vp, vs);
#endif
}

void agg_spread(int type, const agg_state *a, const agg_dev *x, tsdb_spread_bucket *b)
{
    const double nan = nan_canonical();
    double vp, vs;
    b->range = b->var_pop = b->var_samp = b->stddev_pop = b->stddev_samp = nan;
    if (type == TSDB_STATE || a->count == 0)
        return;
    if (type_is_int(type)) {
        b->range = (double)((__int128)a->imax - a->imin);
        int_variance(a, x, &vp, &vs);
    } else {
        if (a->min <= a->max) /* else only NaN values */
            b->range = canon_nan(a->max - a->min);
        /* constant data: exactly 0, where the means of the runs combined may differ in the last bit */
        double m2 = a->min == a->max && isfinite(a->sum) ? 0 : x->m2;
        vp = m2 / (double)a->count;
        vs = a->count > 1 ? m2 / (double)(a->count - 1) : nan;
    }
    b->var_pop = canon_nan(vp);
    b->var_samp = canon_nan(vs);
    b->stddev_pop = canon_nan(__builtin_sqrt(vp));
    b->stddev_samp = canon_nan(__builtin_sqrt(vs));
}


typedef struct local_bucket {
    int64_t b;
    agg_state a;
} local_bucket;

/* The first and the last known value of a bucket (tsdb_query_first_last), beside its agg_state. A row's place is its
 * timestamp and, among rows of one timestamp, the order a raw query returns them in: the source's priority (older
 * first), then the granule of that part (a run decoded around a deletion: the one it began with; src_before). With that
 * place kept, folding is commutative: workers fold granules in any order, straight into the bucket. Nothing is known
 * while the bucket's agg_state counts no value. */
typedef struct agg_fl {
    int64_t first_ts, last_ts;
    uint64_t first, last; /* slots */
    uint64_t fprio, lprio;
    uint32_t fat, lat;
    bool lost; /* the first known value is not known any more: a summarized interval that began with a null has it */
} agg_fl;

typedef struct agg_target {
    int64_t start, end, b0;
    const bucketer *bk;
    agg_state *acc;
    agg_dev *accx; /* beside acc for the spread (tsdb_query_spread), else NULL */
    agg_fl *accf;  /* beside acc for the first and last values (tsdb_query_first_last), else NULL */
    const vfilter *vf; /* only rows that match, or NULL */
    int type;
    size_t w;
} agg_target;

static inline void agg_fl_init(agg_fl *f)
{
    *f = (agg_fl){.first_ts = INT64_MAX, .last_ts = INT64_MIN, .fprio = UINT64_MAX, .fat = UINT32_MAX};
}

static inline bool fl_first_wins(const agg_fl *f, int64_t ts, uint64_t prio, uint32_t at)
{
    if (ts != f->first_ts)
        return ts < f->first_ts;
    if (vf_test_mutant == VF_MUT_FLPRIO) /* planted: whichever came to be folded first */
        return false;
    return prio != f->fprio ? prio < f->fprio : at < f->fat;
}

/* ties go to the later call: the rows of one granule or merged stream arrive in order */
static inline bool fl_last_wins(const agg_fl *f, int64_t ts, uint64_t prio, uint32_t at)
{
    if (ts != f->last_ts)
        return ts > f->last_ts;
    return prio != f->lprio ? prio > f->lprio : at >= f->lat;
}

static inline void fl_first(agg_fl *f, int64_t ts, uint64_t slot, uint64_t prio, uint32_t at)
{
    if (fl_first_wins(f, ts, prio, at)) {
        f->first_ts = ts;
        f->first = slot;
        f->fprio = prio;
        f->fat = at;
        f->lost = false;
    }
}

/* A summarized interval that began, at ts, with a null: it holds a known value, but not which came first. A bucket with
 * a known value before it has that one all the same. */
static inline void fl_first_lost(agg_fl *f, int64_t ts)
{
    if (vf_test_mutant == VF_MUT_UNKNOWN) /* planted: before everything, as if nothing were known */
        ts = INT64_MIN;
    if (fl_first_wins(f, ts, 0, 0)) {
        fl_first(f, ts, 0, 0, 0);
        f->lost = true;
    }
}

static inline void fl_last(agg_fl *f, int64_t ts, uint64_t slot, uint64_t prio, uint32_t at)
{
    if (fl_last_wins(f, ts, prio, at)) {
        f->last_ts = ts;
        f->last = slot;
        f->lprio = prio;
        f->lat = at;
    }
}

/* The first and last known value of one run of rows in time order */
static void fl_run(agg_fl *f, int type, size_t w, const int64_t *ts, const uint8_t *v, size_t n, uint64_t prio,
                   uint32_t at)
{
    const uint64_t null = type_null(type);
    size_t i = 0, j = n;
    while (i < n && slot_get(v, w, i) == null)
        i++;
    if (i == n)
        return;
    while (slot_get(v, w, j - 1) == null)
        j--;
    fl_first(f, ts[i], slot_get(v, w, i), prio, at);
    fl_last(f, ts[j - 1], slot_get(v, w, j - 1), prio, at);
}

/* A value slot as the public struct has it */
static void fl_result(int type, uint64_t slot, double *d, int64_t *i)
{
    *i = 0;
    switch (type) {
    case TSDB_FLOAT32: {
        uint32_t u = (uint32_t)slot;
        float f;
        memcpy(&f, &u, 4);
        *d = canon_nan((double)f);
        return;
    }
    case TSDB_FLOAT64: {
        double x;
        memcpy(&x, &slot, 8);
        *d = canon_nan(x);
        return;
    }
    case TSDB_STATE:
        *i = (int64_t)(uint32_t)slot;
        *d = nan_canonical();
        return;
    default:
        *i = (int64_t)slot;
        *d = (double)*i;
        return;
    }
}

static void agg_first_last(int type, const agg_state *a, const agg_fl *f, tsdb_first_last_bucket *b)
{
    b->first_ts = b->last_ts = 0;
    b->first = b->last = nan_canonical();
    b->ifirst = b->ilast = 0;
    if (!a->count)
        return;
    b->first_ts = f->lost ? INT64_MIN : f->first_ts;
    b->last_ts = f->last_ts;
    if (!f->lost)
        fl_result(type, f->first, &b->first, &b->ifirst);
    fl_result(type, f->last, &b->last, &b->ilast);
}

/* What a bucketed query returns per bucket */
enum { BR_PLAIN, BR_SPREAD, BR_ENDS };
static inline size_t br_row(int kind)
{
    return kind == BR_SPREAD ? sizeof(tsdb_spread_bucket)
           : kind == BR_ENDS ? sizeof(tsdb_first_last_bucket)
                             : sizeof(tsdb_bucket);
}
/* and keeps per bucket beside its agg_state */
static inline size_t br_side(int kind)
{
    return kind == BR_SPREAD ? sizeof(agg_dev) : kind == BR_ENDS ? sizeof(agg_fl) : 0;
}

/* One run of rows into a: float32 without nulls goes straight to the SIMD
 * kernel, which matters when buckets hold a handful of rows each. A short run takes the short-run kernel (the
 * same bits, as values.c's fold_f32 picks it): the long kernel's setup and 32-lane combine cost more than the
 * fold itself at a few rows (tsdb-bench "agg buckets of 10", AVX-512: 10% faster). */
static inline void fold_run(const agg_target *t, const uint8_t *v, size_t n, bool may_be_null, agg_state *a,
                            agg_dev *x)
{
    if (t->type == TSDB_FLOAT32 && !may_be_null) {
        a->rows += n;
        if (n < simd_short)
            simd_small_f32((const float *)v, n, false, a, x);
        else
            simd_agg_f32((const float *)v, n, a, x);
    } else {
        agg_fold_hint(t->type, v, n, may_be_null, a, x);
    }
}

/* The first of rows (i, n) at or after bend, given ts[i] < bend. A series' runs are about as long as the one before
 * (len rows after its first), so the search starts there and steps a few rows; a binary search over the rest of the
 * granule (13 steps for 8192 rows, mispredicted half the time) took most of fold_rows on 60-row buckets. */
static inline size_t run_end(const int64_t *ts, size_t i, size_t n, size_t len, int64_t bend)
{
    size_t e = i + 1 + MIN(len, n - i - 1);
    for (int k = 0; k < 4; k++) {
        if (e < n && ts[e] < bend)
            e++;
        else if (e > i + 1 && ts[e - 1] >= bend)
            e--;
        else
            return e;
    }
    return i + 1 + lower_bound_i64(ts + i + 1, n - i - 1, bend);
}

/* Folds time-sorted rows (all within [start, end)) into per-bucket states,
 * one entry per bucket touched (and its spread in outx, with t->accx); returns the number of entries. */
static size_t fold_rows(const agg_target *t, const int64_t *ts, const void *vv, size_t n, bool may_be_null,
                        local_bucket *out, agg_dev *outx)
{
    const uint8_t *v = vv;
    if (!n)
        return 0;
    if (t->bk->kind == BK_ONE) {
        out[0].b = t->b0;
        agg_init(&out[0].a, t->type);
        if (outx)
            agg_dev_init(&outx[0]);
        fold_run(t, v, n, may_be_null, &out[0].a, outx);
        return 1;
    }
    size_t nl = 0, len = 0;
    int64_t b = bk_key(t->bk, ts[0]);
    for (size_t i = 0;;) {
        /* one run of rows per bucket: the next bucket's start ends it */
        int64_t bend = bk_start(t->bk, b + 1);
        size_t e = bend == INT64_MAX ? n : run_end(ts, i, n, len, bend);
        out[nl].b = b;
        agg_init(&out[nl].a, t->type);
        if (outx)
            agg_dev_init(&outx[nl]);
        fold_run(t, v + i * t->w, e - i, may_be_null, &out[nl].a, outx ? &outx[nl] : NULL);
        nl++;
        if (e == n)
            break;
        len = e - i - 1;
        i = e;
        /* ts[i] >= bend: in the next bucket when before the one after it, as at every edge of regular rows; only
         * a gap of whole buckets needs the key computed (a division, or a search of the bounds) */
        int64_t b2;
        if (__builtin_add_overflow(b, 2, &b2) || ts[i] >= bk_start(t->bk, b2))
            b = bk_key(t->bk, ts[i]);
        else
            b++;
    }
    return nl;
}

static inline void fold_into(const agg_target *t, const local_bucket *l, const agg_dev *lx, size_t nl)
{
    agg_state *acc = t->acc;
    if (t->accx) { /* the spread: its cost stays out of the loops below */
        for (size_t k = 0; k < nl; k++)
            agg_combine(&acc[l[k].b - t->b0], &t->accx[l[k].b - t->b0], &l[k].a, &lx[k], t->type);
        return;
    }
    /* the type decided once, not per bucket: buckets can be a handful of rows each */
    if (t->type == TSDB_FLOAT32 || t->type == TSDB_FLOAT64) {
        for (size_t k = 0; k < nl; k++) {
            agg_state *a = &acc[l[k].b - t->b0];
            const agg_state *x = &l[k].a;
            a->rows += x->rows;
            a->count += x->count;
            a->sum += x->sum;
            a->min = x->min < a->min ? x->min : a->min;
            a->max = x->max > a->max ? x->max : a->max;
        }
    } else {
        for (size_t k = 0; k < nl; k++)
            agg_combine(&acc[l[k].b - t->b0], NULL, &l[k].a, NULL, t->type);
    }
}

/* The first and last values of the rows fold_rows just folded into l[0 .. nl): each bucket's run is as long as its rows */
static void fl_fold(const agg_target *t, const local_bucket *l, size_t nl, const int64_t *ts, const uint8_t *v,
                    uint64_t prio, uint32_t at)
{
    for (size_t k = 0; k < nl; k++) {
        size_t n = l[k].a.rows;
        fl_run(&t->accf[l[k].b - t->b0], t->type, t->w, ts, v, n, prio, at);
        ts += n;
        v += n * t->w;
    }
}

typedef struct fold_ctx {
    const agg_target *t;
    local_bucket *scratch;
    agg_dev *scratchx; /* with t->accx */
    int64_t *fts;      /* with t->vf: the matching rows (the rows given are the caller's, or a memtable's) */
    uint8_t *fv;
    size_t cap;
    uint64_t prio; /* with t->accf: the rows' place */
    uint32_t at;
} fold_ctx;

static int fold_emit(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    fold_ctx *f = ctx;
    if (n > f->cap) {
        local_bucket *s = realloc(f->scratch, n * sizeof *s);
        if (!s)
            return 1;
        f->scratch = s;
        if (f->t->accx) {
            agg_dev *x = realloc(f->scratchx, n * sizeof *x);
            if (!x)
                return 1;
            f->scratchx = x;
        }
        if (f->t->vf) {
            int64_t *ft = realloc(f->fts, n * sizeof *ft);
            if (ft)
                f->fts = ft;
            uint8_t *fv = realloc(f->fv, n * f->t->w);
            if (fv)
                f->fv = fv;
            if (!ft || !fv)
                return 1;
        }
        f->cap = n;
    }
    if (f->t->vf) {
        n = vf_rows(f->t->vf, ts, v, n, f->fts, f->fv);
        ts = f->fts;
        v = f->fv;
    }
    size_t nl = fold_rows(f->t, ts, v, n, !f->t->vf, f->scratch, f->scratchx);
    fold_into(f->t, f->scratch, f->scratchx, nl);
    if (f->t->accf)
        fl_fold(f->t, f->scratch, nl, ts, v, f->prio, f->at);
    return 0;
}

typedef struct gref {
    const part *p;
    uint32_t k;   /* the entry */
    bool overlap; /* part of a multi-source cluster (always false outside TS_MODE_DUP): interior buckets may overlap */
} gref;

typedef struct agg_stripe_lock {
    _Alignas(64) pthread_mutex_t m;
} agg_stripe_lock;
_Static_assert(sizeof(agg_stripe_lock) % 64 == 0, "agg_stripe_lock must fill whole cache lines");

/* Per-work-item edge buckets on exclusive cache lines so parallel workers never false-share adjacent slots. */
typedef struct agg_edge {
    _Alignas(64) agg_state a[2];
    int64_t b[2];
    local_bucket *mid; /* non-NULL only when gref.overlap && nl > 2: interior buckets folded in work order */
    size_t nmid;
    uint8_t n;
} agg_edge;
_Static_assert(sizeof(agg_edge) % 64 == 0, "agg_edge must fill whole cache lines");

typedef struct agg_edge_dev {
    _Alignas(64) agg_state a[2];
    agg_dev x[2];
    int64_t b[2];
    local_bucket *mid; /* non-NULL only when gref.overlap && nl > 2: interior buckets folded in work order */
    agg_dev *midx;
    size_t nmid;
    uint8_t n;
} agg_edge_dev;
_Static_assert(sizeof(agg_edge_dev) % 64 == 0, "agg_edge_dev must fill whole cache lines");

typedef struct agg_job {
    /* read-only during worker execution (err is written only on error) */
    eng *db;
    qstats *qs; /* the caller's: workers accumulate locally and fold once on exit */
    const gref *work;
    size_t nwork;
    agg_target t;
    /* Each granule's first and last bucket (plus interior buckets in `mid` when gref.overlap is set), folded in
     * work order once the workers are done: a bucket's states combine in one order, however the threads ran (the
     * spread and float sums depend on it), and a window of the range (bucket_windows) combines as the whole range. */
    agg_edge *edge;      /* when !t.accx */
    agg_edge_dev *edged; /* when t.accx */
    atomic_int err;
    atomic_int cold_err; /* propagated from eccache_take_thread_err() on helper threads */
    /* claimed by every worker per granule: isolated from read-only fields and stripe locks */
    _Alignas(64) atomic_size_t next;
    /* striped by bucket range: each lock on its own cache line so adjacent stripes never false-share */
    _Alignas(64) agg_stripe_lock locks[AGG_STRIPES];
} agg_job;
_Static_assert(sizeof(agg_job) % 64 == 0, "agg_job must fill whole cache lines");

uint64_t query_rows_per_thread = QUERY_ROWS_PER_THREAD;
_Atomic int query_threads_peak;

int query_threads_for(const eng *db, uint64_t rows, size_t items)
{
    uint64_t per = query_rows_per_thread ? query_rows_per_thread : 1;
    uint64_t t = rows / per;
    t = MIN(t, (uint64_t)items);
    t = MIN(t, (uint64_t)db->opt.query_threads);
    int r = t > 1 ? (int)t : 1;
    /* test_threads: the most threads any step asked for (a load and a compare once the peak is reached) */
    if (r > atomic_load_explicit(&query_threads_peak, memory_order_relaxed))
        atomic_store_explicit(&query_threads_peak, r, memory_order_relaxed);
    return r;
}

/* The passes over a dense array of bucket states that are not per granule (setting the states up, turning them into
 * results) run by chunks of DENSE_CHUNK buckets on the query's threads. Minute buckets over months are hundreds of
 * thousands of states (48 bytes each, results 64): on the caller alone these passes, their first touches of fresh
 * memory included, were 40% of a 10 M-row query of 60-row buckets on 32 threads (scale-bench grp_1s_minute). Each
 * bucket is handled alone, so how the chunks fall among threads changes no bit. */
#define DENSE_CHUNK 8192
size_t dense_chunk = DENSE_CHUNK;

typedef struct dense_job {
    atomic_size_t next;
    size_t n, chunk;
    void (*fn)(void *ctx, size_t lo, size_t hi);
    void *ctx;
} dense_job;

static void dense_worker(void *arg, int idx)
{
    (void)idx;
    dense_job *j = arg;
    for (size_t lo; (lo = atomic_fetch_add(&j->next, j->chunk)) < j->n;) {
        j->fn(j->ctx, lo, MIN(lo + j->chunk, j->n));
        /* a helper told to go leaves the rest to the others and the caller (who never leaves); a cancelled query
         * still completes the pass, which is short: its states must be whole */
        if (sched_leave() > 0)
            break;
    }
}

static void dense_run(eng *db, size_t n, size_t chunk, void (*fn)(void *ctx, size_t lo, size_t hi), void *ctx)
{
    size_t chunks = (n + chunk - 1) / chunk;
    if (chunks <= 1) {
        fn(ctx, 0, n);
        return;
    }
    if (db->opt.query_threads <= 1) {
        for (size_t lo = 0; lo < n; lo += chunk)
            fn(ctx, lo, MIN(lo + chunk, n));
        return;
    }
    dense_job j = {.n = n, .chunk = chunk, .fn = fn, .ctx = ctx};
    atomic_init(&j.next, 0);
    sched_run(db->sched, (int)MIN(chunks, (size_t)db->opt.query_threads), dense_worker, &j);
}

typedef struct dense_out {
    const agg_target *t;
    size_t chunk;
    size_t *nonempty; /* per chunk: counted in the first pass, then where the chunk's results begin */
    uint8_t *res;
    size_t row;
} dense_out;

static void dense_init(void *ctx, size_t lo, size_t hi)
{
    const agg_target *t = ctx;
    for (size_t k = lo; k < hi; k++)
        agg_init(&t->acc[k], t->type);
    for (size_t k = lo; t->accx && k < hi; k++)
        agg_dev_init(&t->accx[k]);
    for (size_t k = lo; t->accf && k < hi; k++)
        agg_fl_init(&t->accf[k]);
}

static void dense_count(void *ctx, size_t lo, size_t hi)
{
    dense_out *o = ctx;
    size_t c = 0;
    for (size_t k = lo; k < hi; k++)
        c += o->t->acc[k].rows != 0;
    o->nonempty[lo / o->chunk] = c;
}

static void dense_results(void *ctx, size_t lo, size_t hi)
{
    dense_out *o = ctx;
    const agg_target *t = o->t;
    size_t at = o->nonempty[lo / o->chunk];
    for (size_t k = lo; k < hi; k++) {
        if (!t->acc[k].rows)
            continue;
        tsdb_bucket *r = (tsdb_bucket *)(o->res + at * o->row);
        r->start = bk_start(t->bk, t->b0 + (int64_t)k);
        agg_to_bucket(t->type, &t->acc[k], r);
        if (t->accx)
            agg_spread(t->type, &t->acc[k], &t->accx[k], (tsdb_spread_bucket *)r);
        if (t->accf)
            agg_first_last(t->type, &t->acc[k], &t->accf[k], (tsdb_first_last_bucket *)r);
        at++;
    }
}

static void agg_worker(void *arg, int idx)
{
    (void)idx;
    agg_job *j = arg;
    eng *db = j->db;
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
    size_t cap = db->granule_rows;
    int64_t *ts = qscratch_get(0, cap * sizeof *ts);
    uint8_t *v = qscratch_get(1, cap * sizeof(uint64_t));
    local_bucket *local = qscratch_get(2, cap * sizeof *local); /* a granule touches at most count buckets */
    agg_dev *localx = j->t.accx ? qscratch_get(3, cap * sizeof *localx) : NULL;
    if (!ts || !v || !local || (j->t.accx && !localx)) {
        atomic_store(&j->err, TSDB_ERR_NOMEM);
        goto out;
    }
    for (;;) {
        size_t w = atomic_fetch_add(&j->next, 1);
        if (w >= j->nwork || atomic_load_explicit(&j->err, memory_order_relaxed))
            break;
        if (!cc && !(cc = cc_get(db))) {
            atomic_store(&j->err, TSDB_ERR_NOMEM);
            break;
        }
        const gref *r = &j->work[w];
        granule gb;
        int rc = granule_read_at(cc, r->p, r->k, j->t.type, ts, v, cap, r->p->verify, &gb);
        if (rc) {
            atomic_store(&j->err, rc);
            break;
        }
        size_t n = gb.count;
        size_t lo = lower_bound_i64(ts, n, j->t.start);
        size_t hi = lower_bound_i64(ts, n, j->t.end);
        size_t m = hi > lo ? hi - lo : 0;
        if (j->t.vf)
            m = vf_rows(j->t.vf, ts + lo, v + lo * j->t.w, m, ts + lo, v + lo * j->t.w);
        size_t nl = fold_rows(&j->t, ts + lo, v + lo * j->t.w, m, gb.nulls > 0 && !j->t.vf, local, localx);
        if (j->t.accf) {
            /* commutative (agg_fl), so into the shared buckets at once, edges included, a stripe at a time */
            const int64_t *rts = ts + lo;
            const uint8_t *rv = v + lo * j->t.w;
            for (size_t a = 0; a < nl;) {
                size_t stripe = (size_t)((local[a].b - j->t.b0) >> AGG_STRIPE_SHIFT);
                size_t e = a, rows = 0;
                while (e < nl && (size_t)((local[e].b - j->t.b0) >> AGG_STRIPE_SHIFT) == stripe)
                    rows += local[e++].a.rows;
                pthread_mutex_t *mu = &j->locks[stripe % AGG_STRIPES].m;
                pthread_mutex_lock(mu);
                fl_fold(&j->t, local + a, e - a, rts, rv, r->p->max_block, r->k);
                pthread_mutex_unlock(mu);
                rts += rows;
                rv += rows * j->t.w;
                a = e;
            }
        }
        if (localx) {
            agg_edge_dev *ed = &j->edged[w];
            ed->n = nl > 1 ? 2 : (uint8_t)nl;
            if (nl) {
                ed->b[0] = local[0].b;
                ed->a[0] = local[0].a;
                ed->x[0] = localx[0];
                if (nl > 1) {
                    ed->b[1] = local[nl - 1].b;
                    ed->a[1] = local[nl - 1].a;
                    ed->x[1] = localx[nl - 1];
                }
            }
            if (r->overlap && nl > 2) {
                size_t nmid = nl - 2;
                local_bucket *mid = malloc(nmid * sizeof *mid);
                agg_dev *midx = mid ? malloc(nmid * sizeof *midx) : NULL;
                if (!mid || !midx) {
                    free(mid);
                    free(midx);
                    atomic_store(&j->err, TSDB_ERR_NOMEM);
                    break;
                }
                memcpy(mid, local + 1, nmid * sizeof *mid);
                memcpy(midx, localx + 1, nmid * sizeof *midx);
                ed->mid = mid;
                ed->midx = midx;
                ed->nmid = nmid;
            }
        } else {
            agg_edge *ed = &j->edge[w];
            ed->n = nl > 1 ? 2 : (uint8_t)nl;
            if (nl) {
                ed->b[0] = local[0].b;
                ed->a[0] = local[0].a;
                if (nl > 1) {
                    ed->b[1] = local[nl - 1].b;
                    ed->a[1] = local[nl - 1].a;
                }
            }
            if (r->overlap && nl > 2) {
                size_t nmid = nl - 2;
                local_bucket *mid = malloc(nmid * sizeof *mid);
                if (!mid) {
                    atomic_store(&j->err, TSDB_ERR_NOMEM);
                    break;
                }
                memcpy(mid, local + 1, nmid * sizeof *mid);
                ed->mid = mid;
                ed->nmid = nmid;
            }
        }
        if (nl > 2 && !r->overlap) {
            /* local buckets ascend: fold each run that falls in one stripe under its lock (the buckets between
             * the edges are this granule's alone when !r->overlap: anything else with rows there would overlap it) */
            for (size_t a = 1; a + 1 < nl;) {
                size_t stripe = (size_t)((local[a].b - j->t.b0) >> AGG_STRIPE_SHIFT);
                size_t e = a + 1;
                while (e + 1 < nl && (size_t)((local[e].b - j->t.b0) >> AGG_STRIPE_SHIFT) == stripe)
                    e++;
                pthread_mutex_t *m = &j->locks[stripe % AGG_STRIPES].m;
                pthread_mutex_lock(m);
                fold_into(&j->t, local + a, localx ? localx + a : NULL, e - a);
                pthread_mutex_unlock(m);
                a = e;
            }
        }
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
        cc_put(db, cc);
    qscratch_put(ts);
    qscratch_put(v);
    qscratch_put(local);
    qscratch_put(localx);
    if (j->qs)
        qstats_fold(j->qs, &local_qs);
    cur_qstats = mine;
#ifdef TSDB_TEST_HOOKS
    if (local_gc)
        atomic_fetch_add_explicit(&granule_checks, local_gc, memory_order_relaxed);
    cur_granule_checks = prev_gc;
#endif
}

/* One granule, or one memtable run, with its time range and source. */
typedef struct item {
    int64_t lo, hi;
    uint32_t src; /* index into the snapshot's sources: parts, then memtable runs */
    uint32_t k;   /* the granule's entry in parts[src]; GNONE for a memtable run */
} item;
#define GNONE UINT32_MAX

static int cmp_item(const void *a, const void *b)
{
    const item *x = a, *y = b;
    if (x->lo != y->lo)
        return (x->lo > y->lo) - (x->lo < y->lo);
    if (x->src != y->src)
        return (x->src > y->src) - (x->src < y->src);
    return (x->k > y->k) - (x->k < y->k);
}

/* Sorts items by lo. Parts of disjoint time (the usual case: one per partition, in partition order) list them in
 * order already, and a check is far cheaper than qsort, which costs a statistics query over many small parts
 * more than everything else together. A stable sort leaves sorted input as it is, so the answer is the same. */
static void sort_items(item *it, size_t n)
{
    for (size_t k = 1; k < n; k++)
        if (it[k].lo < it[k - 1].lo) {
            qsort(it, n, sizeof *it, cmp_item);
            return;
        }
}

uint64_t mem_prio(const snapshot *sn, size_t i) { return sn->mprio[i]; }

/* Decoded runs take their part's max_block as priority, far below the memtables' UINT64_MAX - k; their rows are
 * already counted in rows_decoded. */
bool mem_from_memtable(const snapshot *sn, size_t i) { return sn->mprio[i] >= UINT64_MAX - sn->nmem; }

/* ------------------------------------------------- order, limit, early stop
 *
 * A bucketed query with a limit computes only the buckets it returns, plus
 * a few: one snapshot of the whole range, then windows whose edges are bucket
 * edges, from the start (ascending) or from the end (descending), each
 * computed on its own as if it were the query range, until `limit` non-empty
 * buckets are in. A bucket lies inside one window, so it is computed from the
 * same rows, the same granule statistics and in the same order as by one pass
 * over the whole range: the results are those of computing everything and
 * cutting. A window spans max(still needed, twice the previous) buckets
 * counted from the nearest data (w->bound skips empty time), so a sparse
 * range takes a few windows, and the last N of a long range touch about N
 * buckets' granules (plus those a window edge cuts, which are decoded). */
static void bk_swap(uint8_t *a, uint8_t *b, size_t row)
{
    uint8_t x[sizeof(tsdb_first_last_bucket)]; /* the largest row */
    _Static_assert(sizeof x >= sizeof(tsdb_spread_bucket) && sizeof x >= sizeof(tsdb_twa_bucket), "a row fits x");
    memcpy(x, a, row);
    memcpy(a, b, row);
    memcpy(b, x, row);
}

int bucket_windows(const bk_windows *w, int64_t start, int64_t end, void **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (start >= end)
        return 0;
    if (w->limit == 0 || w->bk->kind == BK_ONE) { /* everything, then order and cut */
        int rc = w->run(w->ctx, start, end, out, nout);
        if (rc == 0 && w->desc)
            for (size_t i = 0, j = *nout ? *nout - 1 : 0; i < j; i++, j--)
                bk_swap((uint8_t *)*out + i * w->row, (uint8_t *)*out + j * w->row, w->row);
        if (rc == 0 && w->limit && *nout > w->limit)
            *nout = w->limit;
        return rc;
    }
    uint8_t *res = NULL;
    size_t got = 0, span = 0;
    int64_t kfirst = bk_key(w->bk, start), klast = bk_key(w->bk, end - 1);
    int64_t lo = start, hi = end;
    int rc = 0;
    while (rc == 0 && got < w->limit && lo < hi) {
        size_t need = w->limit - got;
        span = MAX(need, span > SIZE_MAX / 2 ? SIZE_MAX : span * 2);
        uint64_t n = MIN(span, (uint64_t)INT64_MAX);
        int64_t p; /* the nearest data: buckets before it are empty */
        if (!w->bound(w->ctx, lo, hi, w->desc, &p))
            break;
        int64_t kp = bk_key(w->bk, p), a = lo, b = hi;
        if (w->desc) {
            if ((uint64_t)kp - (uint64_t)kfirst >= n)
                a = bk_start(w->bk, kp - (int64_t)(n - 1));
        } else if ((uint64_t)klast - (uint64_t)kp >= n) {
            b = bk_start(w->bk, kp + (int64_t)n);
        }
        void *wr;
        size_t wn;
        rc = w->run(w->ctx, a, b, &wr, &wn);
        if (rc)
            break;
        if (wn && !res) { /* the first window with buckets: its array is the result so far, in the query's order */
            for (size_t i = 0, j = wn - 1; w->desc && i < j; i++, j--)
                bk_swap((uint8_t *)wr + i * w->row, (uint8_t *)wr + j * w->row, w->row);
            res = wr;
            got = wn;
            if (w->desc)
                hi = a;
            else
                lo = b;
            continue;
        }
        uint8_t *r2 = wn ? realloc(res, (got + wn) * w->row) : res;
        if (wn && !r2) {
            free(wr);
            rc = TSDB_ERR_NOMEM;
            break;
        }
        res = r2;
        for (size_t i = 0; i < wn; i++) /* a window's buckets are ascending */
            memcpy(res + (got + i) * w->row, (uint8_t *)wr + (w->desc ? wn - 1 - i : i) * w->row, w->row);
        got += wn;
        free(wr);
        if (w->desc)
            hi = a;
        else
            lo = b;
    }
    if (rc) {
        free(res);
        return rc;
    }
    *out = res ? res : malloc(w->row);
    if (!*out)
        return TSDB_ERR_NOMEM;
    *nout = MIN(got, w->limit);
    return 0;
}

/* Items that overlap in time form a cluster; one with items of several sources is merged (last write wins).
 * Clusters are found once for the whole range: a window takes each from it as it is, so every row is folded
 * the same way (from statistics, decoded, merged) and in the same order as without windows. */
typedef struct cluster {
    size_t a, b; /* items [a, b) */
    int64_t lo, hi;
    bool multi;
} cluster;

/* One bucketed query (aggregates, the spread) over one snapshot, window by window. */
typedef struct bq {
    eng *db;
    const snapshot *sn;
    uint32_t series;
    int type;
    ts_mode mode;
    const bucketer *bk;
    int kind; /* BR_* */
    const vfilter *vf;
    item *items; /* every granule and memtable run of the series in the range, by time */
    size_t nitem;
    cluster *cl; /* ascending and disjoint in time */
    size_t ncl;
} bq;

static int bq_items(bq *q, int64_t start, int64_t end)
{
    const snapshot *sn = q->sn;
    size_t cap = 0;
    for (size_t i = 0; i < sn->np + sn->nmem; i++) {
        uint32_t gi = 0, gj;
        if (i < sn->np)
            snap_find(sn, i, q->series, start, end, &gi, &gj);
        else
            gj = sn->mem[i - sn->np].n > 0;
        for (uint32_t k = gi; k < gj; k++) {
            if (q->nitem == cap) {
                cap = cap ? cap * 2 : 256;
                item *it = realloc(q->items, cap * sizeof *it);
                if (!it)
                    return TSDB_ERR_NOMEM;
                q->items = it;
            }
            item *it = &q->items[q->nitem++];
            it->src = (uint32_t)i;
            if (i < sn->np) {
                it->k = k;
                gx_ts(sn->parts[i], k, &it->lo, &it->hi);
            } else {
                const mem_run *r = &sn->mem[i - sn->np];
                it->k = GNONE;
                it->lo = r->ts[0];
                it->hi = r->ts[r->n - 1];
            }
        }
    }
    if (!q->nitem)
        return 0;
    sort_items(q->items, q->nitem);
    if (!(q->cl = malloc(q->nitem * sizeof *q->cl)))
        return TSDB_ERR_NOMEM;
    const item *items = q->items;
    for (size_t a = 0; a < q->nitem;) {
        size_t b = a + 1;
        int64_t hi = items[a].hi;
        bool multi = false;
        while (b < q->nitem && items[b].lo <= hi) {
            multi |= items[b].src != items[a].src;
            hi = MAX(hi, items[b].hi);
            b++;
        }
        q->cl[q->ncl++] = (cluster){a, b, items[a].lo, hi, multi};
        a = b;
    }
    return 0;
}

/* A memtable run's rows in [start, end): a view */
static mem_run run_cut(const mem_run *r, int64_t start, int64_t end, size_t w)
{
    size_t a = lower_bound_i64(r->ts, r->n, start), b = lower_bound_i64(r->ts, r->n, end);
    return mem_run_cut(r, a, b, w);
}

/* The newest (oldest) row time in [lo, hi), from the granule index and the memtable runs; a granule that
 * reaches out of the range answers with the range's edge. False when there is none. */
static bool bq_bound(void *ctx, int64_t lo, int64_t hi, bool newest, int64_t *at)
{
    const bq *q = ctx;
    const snapshot *sn = q->sn;
    bool any = false;
    int64_t best = newest ? INT64_MIN : INT64_MAX;
    for (size_t i = 0; i < sn->np; i++) {
        uint32_t gi, gj;
        snap_find(sn, i, q->series, lo, hi, &gi, &gj);
        if (gi < gj) {
            any = true;
            best = newest ? MAX(best, MIN(gx_ts_max(sn->parts[i], gj - 1), hi - 1))
                          : MIN(best, MAX(gx_ts_min(sn->parts[i], gi), lo));
        }
    }
    for (size_t i = 0; i < sn->nmem; i++) {
        mem_run r = run_cut(&sn->mem[i], lo, hi, type_width(q->type));
        if (r.n) {
            any = true;
            best = newest ? MAX(best, r.ts[r.n - 1]) : MIN(best, r.ts[0]);
        }
    }
    *at = best;
    return any;
}

/* Bucket states of every dense array so far (once per array, not per row); tests check the work follows the rows */
size_t agg_dense_states;

/* The first cluster that ends at or after `start` */
static size_t bq_first_cluster(const bq *q, int64_t start)
{
    size_t a = 0, b = q->ncl;
    while (a < b) {
        size_t m = a + (b - a) / 2;
        if (q->cl[m].hi < start)
            a = m + 1;
        else
            b = m;
    }
    return a;
}

/* The clusters that reach into [start, end): [*c0, *c1) */
static void bq_clusters(const bq *q, int64_t start, int64_t end, size_t *c0, size_t *c1)
{
    size_t a = bq_first_cluster(q, start), b;
    for (b = a; b < q->ncl && q->cl[b].lo < end;)
        b++;
    *c0 = a;
    *c1 = b;
}

/* A granule answered from its statistics whose first or last value they do not hold exactly (agg_fl) */
typedef struct fl_pend {
    gref r;
    int64_t b, lo, hi;
    bool first, last;
} fl_pend;

/* Decodes the granules of pd[0 .. n), ascending in time, that may still hold their bucket's first or last value: the
 * firsts forwards and the lasts backwards, so one or two granules a bucket and not all of it. */
static int fl_resolve(eng *db, codec_ctx **cc, const agg_target *t, fl_pend *pd, size_t n)
{
    int rc = 0;
    size_t cap = db->granule_rows;
    int64_t *ts = qscratch_get(0, cap * sizeof *ts);
    uint8_t *v = qscratch_get(1, cap * sizeof(uint64_t));
    if (!ts || !v || (!*cc && !(*cc = cc_get(db))))
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < 2 * n; i++) {
        bool fwd = i < n;
        fl_pend *p = &pd[fwd ? i : 2 * n - 1 - i];
        agg_fl *f = &t->accf[p->b - t->b0];
        const uint64_t prio = p->r.p->max_block;
        const uint32_t at = p->r.k;
        if (fwd ? !p->first || !fl_first_wins(f, p->lo, prio, at) : !p->last || !fl_last_wins(f, p->hi, prio, at))
            continue;
        granule gb;
        rc = granule_read_at(*cc, p->r.p, p->r.k, t->type, ts, v, cap, p->r.p->verify, &gb);
        if (rc == 0) /* both ends: rows folded twice change nothing */
            fl_run(f, t->type, t->w, ts, v, gb.count, prio, at);
        p->first = p->last = false;
        if (rc == 0 && sched_cancelled())
            rc = TSDB_ERR_STOPPED;
    }
    qscratch_put(ts);
    qscratch_put(v);
    return rc;
}

/* The buckets of [start, end) (bucket edges, or the query's ends) in one dense array of nb states from bucket b0
 * on, which holds every bucket with rows there; clusters [c0, c1), at most nin items. Ascending. out: tsdb_bucket,
 * or the row of q->kind, which begins with one */
static int bq_dense(const bq *q, int64_t start, int64_t end, size_t c0, size_t c1, size_t nin, int64_t b0,
                    size_t nb, void **out, size_t *nout)
{
    eng *db = q->db;
    const snapshot *sn = q->sn;
    int type = q->type;
    size_t wd = type_width(type);
    const bucketer *bk = q->bk;
    const item *items = q->items;
    int rc = 0;
    *out = NULL;
    *nout = 0;
    agg_state *acc = NULL;
    agg_dev *accx = NULL;
    agg_fl *accf = NULL;
    fl_pend *pend = NULL;
    size_t npend = 0, pend_cap = 0;
    const vfilter *vf = q->vf;
    gref work_buf[64];
    gref *work = NULL;
    src srcs_buf[64];
    src *srcs = NULL;
    codec_ctx *cc = NULL;
    fold_ctx fc = {0};
    agg_job *j = NULL;
    agg_target t = {.start = start, .end = end, .b0 = b0, .bk = bk, .vf = vf, .type = type, .w = wd};
    __atomic_fetch_add(&agg_dense_states, nb, __ATOMIC_RELAXED);
    acc = malloc(nb * sizeof *acc);
    accx = q->kind == BR_SPREAD ? malloc(nb * sizeof *accx) : NULL;
    accf = q->kind == BR_ENDS ? malloc(nb * sizeof *accf) : NULL;
    work = nin <= sizeof work_buf / sizeof work_buf[0] ? work_buf : malloc(nin * sizeof *work);
    size_t nsrc_cap = sn->np + sn->nmem;
    srcs = nsrc_cap <= sizeof srcs_buf / sizeof srcs_buf[0] ? srcs_buf : malloc(nsrc_cap * sizeof *srcs);
    /* the codec context only once a cluster's sources overlap (merge_stream; the granules decoded alone take the
     * workers' own): an answer from statistics and memtable rows never meets other queries on cc_lock */
    if (!acc || (q->kind == BR_SPREAD && !accx) || (q->kind == BR_ENDS && !accf) || !work || !srcs) {
        rc = TSDB_ERR_NOMEM;
        goto done;
    }
    t.acc = acc;
    t.accx = accx;
    t.accf = accf;
    const size_t chunk = dense_chunk ? dense_chunk : DENSE_CHUNK;
    dense_run(db, nb, chunk, dense_init, &t);
    fc.t = &t;
    const unsigned want = GW_STAT | (accx ? GW_SPREAD : 0) | (accf ? GW_TWEND : 0) | (type_is_int(type) ? GW_INT : 0);

    size_t nwork = 0;
    for (size_t ci = c0; ci < c1 && rc == 0; ci++) {
        const cluster *c = &q->cl[ci];
        if (!c->multi || q->mode == TS_MODE_DUP) {
            for (size_t k = c->a; k < c->b && rc == 0; k++) {
                const item *it = &items[k];
                if (it->hi < start || it->lo >= end)
                    continue;
                if (it->k == GNONE) {
                    mem_run r = run_cut(&sn->mem[it->src - sn->np], start, end, wd);
                    fc.prio = mem_prio(sn, it->src - sn->np);
                    fc.at = r.at;
                    if (r.n && fold_emit(&fc, r.ts, r.v, r.n))
                        rc = TSDB_ERR_NOMEM;
                    continue;
                }
                bool inside = it->lo >= start && it->hi < end; /* the item's lo and hi: the granule's ts_min, ts_max */
                int64_t bmin = bk_key(bk, it->lo);
                int64_t bmax = bk_key(bk, it->hi);
                bool one = bmin == bmax; /* keys only grow with time: one key, one bucket */
                granule g;
                bool stats = inside && one;
                if (stats || vf)
                    gx_load(sn->parts[it->src], it->k, want, &g);
                if (vf) {
                    /* every row of this granule is a row of the answer without the filter (nothing here replaces
                     * another's), so its statistics decide for it alone */
                    int cl = vf_class(vf, &g);
                    if (cl == VF_NONE) {
                        QS_ADD(granules_from_stats, 1);
                        QS_ADD(rows_from_stats, g.count);
                        continue;
                    }
                    stats = stats && cl == VF_ALL;
                }
                const gref gr = {sn->parts[it->src], it->k, c->multi};
                if (!stats) {
                    work[nwork++] = gr;
                    continue;
                }
                agg_state ga;
                agg_dev gx;
                QS_ADD(granules_from_stats, 1);
                QS_ADD(rows_from_stats, g.count);
                agg_from_granule(type, &g, &ga, accx ? &gx : NULL);
                if (vf) /* its nulls do not match */
                    ga.rows = ga.count;
                agg_combine(&acc[bmin - t.b0], accx ? &accx[bmin - t.b0] : NULL, &ga, &gx, type);
                if (!accf || !ga.count)
                    continue;
                agg_fl *f = &accf[bmin - t.b0];
                uint64_t prio = gr.p->max_block, slot;
                fl_pend pd = {gr, bmin, it->lo, it->hi, true, true};
                if (vf_test_mutant == VF_MUT_FLSTATS && type == TSDB_INT64) { /* planted: the index's double as it is */
                    fl_first(f, it->lo, (uint64_t)(int64_t)g.tw_first, prio, gr.k);
                    pd.first = false;
                } else if (!(g.tw_flags & GT_FIRST_NULL) && slot_of_double(type, g.tw_first, &slot)) {
                    fl_first(f, it->lo, slot, prio, gr.k);
                    pd.first = false;
                }
                if (!(g.tw_flags & GT_LAST_NULL) && slot_of_double(type, g.tw_last, &slot)) {
                    fl_last(f, it->hi, slot, prio, gr.k);
                    pd.last = false;
                }
                if (!pd.first && !pd.last)
                    continue;
                if (npend == pend_cap) {
                    size_t cap = pend_cap ? pend_cap * 2 : 64;
                    fl_pend *np = realloc(pend, cap * sizeof *np);
                    if (!np) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    pend = np;
                    pend_cap = cap;
                }
                pend[npend++] = pd;
            }
            continue;
        }
        /* sources overlap here: merge them so replaced rows are not counted */
        size_t ns = 0;
        for (uint32_t s = 0; s < sn->np + sn->nmem; s++) {
            uint32_t gi = UINT32_MAX, gj = 0;
            bool any = false;
            for (size_t k = c->a; k < c->b; k++) {
                const item *it = &items[k];
                if (it->src != s || it->hi < start || it->lo >= end)
                    continue;
                any = true;
                if (s < sn->np) {
                    uint32_t idx = it->k;
                    gi = MIN(gi, idx);
                    gj = MAX(gj, idx + 1);
                }
            }
            if (!any)
                continue;
            if (s < sn->np) {
                src_init_part(&srcs[ns++], sn->parts[s], gi, gj, type);
            } else {
                mem_run r = run_cut(&sn->mem[s - sn->np], start, end, wd);
                if (r.n)
                    src_init_mem(&srcs[ns++], &r, mem_prio(sn, s - sn->np), type);
            }
        }
        if (!cc)
            cc = cc_get(db);
        fc.prio = fc.at = 0; /* one row per timestamp, and no other source has rows of this time */
        rc = cc ? merge_stream(cc, srcs, ns, q->mode, start, end, fold_emit, &fc) : TSDB_ERR_NOMEM;
        if (rc == TSDB_ERR_STOPPED)
            rc = TSDB_ERR_NOMEM;
        for (size_t k = 0; k < ns; k++)
            src_free(&srcs[k]);
    }
    if (rc == 0 && nwork) {
        uint64_t rows = 0;
        for (size_t w = 0; w < nwork; w++)
            rows += gx_count(work[w].p, work[w].k);
        int threads = query_threads_for(db, rows, nwork);
        if (threads == 1) {
            /* Direct single-threaded fast path: fold straight into &t with zero agg_job/edge allocs,
             * zero stripe mutex init/destroy/lock/unlock, and zero sched_run barriers. */
            if (!cc && !(cc = cc_get(db))) {
                rc = TSDB_ERR_NOMEM;
                goto done;
            }
            size_t cap = db->granule_rows;
            int64_t *ts = qscratch_get(0, cap * sizeof *ts);
            uint8_t *v = qscratch_get(1, cap * sizeof(uint64_t));
            local_bucket *local = qscratch_get(2, cap * sizeof *local);
            agg_dev *localx = accx ? qscratch_get(3, cap * sizeof *localx) : NULL;
            if (!ts || !v || !local || (accx && !localx)) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t w = 0; w < nwork; w++) {
                    const gref *r = &work[w];
                    granule gb;
                    rc = granule_read_at(cc, r->p, r->k, type, ts, v, cap, r->p->verify, &gb);
                    if (rc)
                        break;
                    size_t n = gb.count;
                    size_t lo = lower_bound_i64(ts, n, start);
                    size_t hi = lower_bound_i64(ts, n, end);
                    size_t m = hi > lo ? hi - lo : 0;
                    if (vf)
                        m = vf_rows(vf, ts + lo, v + lo * wd, m, ts + lo, v + lo * wd);
                    size_t nl = fold_rows(&t, ts + lo, v + lo * wd, m, gb.nulls > 0 && !vf, local, localx);
                    if (nl)
                        fold_into(&t, local, localx, nl);
                    if (nl && accf)
                        fl_fold(&t, local, nl, ts + lo, v + lo * wd, r->p->max_block, r->k);
                    if (sched_cancelled()) {
                        rc = TSDB_ERR_STOPPED;
                        break;
                    }
                }
            }
            qscratch_put(ts);
            qscratch_put(v);
            qscratch_put(local);
            qscratch_put(localx);
        } else {
            j = aligned_alloc(64, sizeof *j);
            agg_edge *edge = j && !accx ? aligned_alloc(64, nwork * sizeof *edge) : NULL;
            agg_edge_dev *edged = j && accx ? aligned_alloc(64, nwork * sizeof *edged) : NULL;
            if (!j || (!accx && !edge) || (accx && !edged)) {
                free(edge);
                free(edged);
                rc = TSDB_ERR_NOMEM;
                goto done;
            }
            memset(j, 0, sizeof *j);
            if (edge)
                memset(edge, 0, nwork * sizeof *edge);
            if (edged)
                memset(edged, 0, nwork * sizeof *edged);
            j->db = db;
            j->qs = cur_qstats;
            j->work = work;
            j->nwork = nwork;
            j->t = t;
            j->edge = edge;
            j->edged = edged;
            atomic_init(&j->next, 0);
            atomic_init(&j->err, 0);
            atomic_init(&j->cold_err, 0);
            for (int k = 0; k < AGG_STRIPES; k++)
                pthread_mutex_init(&j->locks[k].m, NULL);
            sched_run(db->sched, threads, agg_worker, j);
            for (int k = 0; k < AGG_STRIPES; k++)
                pthread_mutex_destroy(&j->locks[k].m);
            rc = atomic_load(&j->err);
            int ce = atomic_load(&j->cold_err);
            if (ce != 0)
                eccache_note_thread_err(ce);
            if (edged) {
                for (size_t w = 0; w < nwork; w++) {
                    agg_edge_dev *ed = &edged[w];
                    if (rc == 0 && ed->n) {
                        local_bucket lb0 = {.b = ed->b[0], .a = ed->a[0]};
                        fold_into(&t, &lb0, &ed->x[0], 1);
                        if (ed->nmid)
                            fold_into(&t, ed->mid, ed->midx, ed->nmid);
                        if (ed->n > 1) {
                            local_bucket lb1 = {.b = ed->b[1], .a = ed->a[1]};
                            fold_into(&t, &lb1, &ed->x[1], 1);
                        }
                    }
                    free(ed->mid);
                    free(ed->midx);
                }
            } else {
                for (size_t w = 0; w < nwork; w++) {
                    agg_edge *ed = &edge[w];
                    if (rc == 0 && ed->n) {
                        local_bucket lb0 = {.b = ed->b[0], .a = ed->a[0]};
                        fold_into(&t, &lb0, NULL, 1);
                        if (ed->nmid)
                            fold_into(&t, ed->mid, NULL, ed->nmid);
                        if (ed->n > 1) {
                            local_bucket lb1 = {.b = ed->b[1], .a = ed->a[1]};
                            fold_into(&t, &lb1, NULL, 1);
                        }
                    }
                    free(ed->mid);
                }
            }
            free(edge);
            free(edged);
        }
    }
    if (rc == 0 && npend)
        rc = fl_resolve(db, &cc, &t, pend, npend);
    if (rc == 0) {
        size_t nchunks = (nb + chunk - 1) / chunk;
        size_t nonempty_buf[64];
        size_t *nonempty_arr = nchunks <= sizeof nonempty_buf / sizeof nonempty_buf[0]
                                   ? nonempty_buf
                                   : malloc((nchunks ? nchunks : 1) * sizeof(size_t));
        dense_out o = {.t = &t, .chunk = chunk, .nonempty = nonempty_arr,
                       .row = br_row(q->kind)};
        if (!o.nonempty) {
            rc = TSDB_ERR_NOMEM;
            goto done;
        }
        dense_run(db, nb, chunk, dense_count, &o);
        size_t nonempty = 0;
        for (size_t c = 0; c < nchunks; c++) {
            size_t n = o.nonempty[c];
            o.nonempty[c] = nonempty;
            nonempty += n;
        }
        o.res = malloc((nonempty ? nonempty : 1) * o.row);
        if (!o.res) {
            rc = TSDB_ERR_NOMEM;
        } else {
            dense_run(db, nb, chunk, dense_results, &o);
            *out = o.res;
            *nout = nonempty;
        }
        if (o.nonempty != nonempty_buf)
            free(o.nonempty);
    }
done:
    if (cc)
        cc_put(db, cc);
    free(j);
    free(fc.scratch);
    free(fc.scratchx);
    free(fc.fts);
    free(fc.fv);
    free(acc);
    free(accx);
    free(accf);
    free(pend);
    if (work != work_buf)
        free(work);
    if (srcs != srcs_buf)
        free(srcs);
    return rc;
}

/* The most buckets one dense array holds (0: AGG_DENSE_BYTES worth); tests make it small to exercise chunks */
size_t agg_dense_buckets;
/* Empty buckets a chunk spans rather than ending and starting a new one at the next cluster: about what a chunk's
 * own setup costs, so a chunk's states stay near its buckets with rows (plus the time its granules span). */
#define AGG_CHUNK_GAP 4096

/* The buckets of [start, end) (bucket edges, or the query's ends), ascending: bq_window's contract.
 *
 * The working memory follows the buckets that have rows, never the span between the first and the last row: a
 * span up to the dense limit (some tens of MB of states) is one dense array, as fast as it gets; a longer one is
 * computed chunk by chunk. A chunk begins at the next row (empty time costs nothing) and takes whole clusters
 * while they fit in the dense limit and follow each other within AGG_CHUNK_GAP buckets, so its states follow the
 * time its granules span, not the gaps between them, and no granule is decoded twice; only a cluster longer than
 * the limit is cut, at a bucket edge, and its granules there are decoded once per chunk. A chunk's edges are
 * bucket edges, so it computes each of its buckets from the same rows, the same granule statistics and in the
 * same order as one pass would (bucket_windows relies on the same): the results are those of one dense array, bit
 * for bit. TSDB_ERR_TOO_MANY_BUCKETS still counts the span. */
static int bq_window(void *ctx, int64_t start, int64_t end, void **out, size_t *nout)
{
    const bq *q = ctx;
    const snapshot *sn = q->sn;
    size_t wd = type_width(q->type);
    const bucketer *bk = q->bk;
    const item *items = q->items;
    *out = NULL;
    *nout = 0;
    if (!q->ncl)
        return 0;
    size_t c0, c1;
    bq_clusters(q, start, end, &c0, &c1);
    size_t nin = 0;
    int64_t dmin = INT64_MAX, dmax = INT64_MIN;
    uint8_t seen_buf[256];
    uint8_t *seen;
    if (sn->np < sizeof seen_buf) {
        memset(seen_buf, 0, sn->np + 1);
        seen = seen_buf;
    } else {
        seen = calloc(sn->np + 1, 1);
        if (!seen)
            return TSDB_ERR_NOMEM;
    }
    for (size_t k = c0 < c1 ? q->cl[c0].a : 0; c0 < c1 && k < q->cl[c1 - 1].b; k++) {
        const item *it = &items[k];
        if (it->hi < start || it->lo >= end)
            continue;
        nin++;
        dmin = MIN(dmin, MAX(it->lo, start));
        dmax = MAX(dmax, MIN(it->hi, end - 1));
        if (it->k != GNONE) {
            QS_ADD(granules, 1);
            if (!seen[it->src])
                QS_ADD(parts, 1);
            seen[it->src] = 1;
        } else if (mem_from_memtable(sn, it->src - sn->np)) {
            QS_ADD(memtable_rows, run_cut(&sn->mem[it->src - sn->np], start, end, wd).n);
        }
    }
    if (seen != seen_buf)
        free(seen);
    if (nin == 0)
        return 0;
    if (bk->kind == BK_ONE)
        return bq_dense(q, start, end, c0, c1, nin, 0, 1, out, nout);
    int64_t kfirst = bk_key(bk, dmin), klast = bk_key(bk, dmax);
    uint64_t span = (uint64_t)klast - (uint64_t)kfirst + 1;
    if (span > MAX_BUCKETS)
        return TSDB_ERR_TOO_MANY_BUCKETS;
    if (!qbudget_ok(span * (sizeof(agg_state) + br_side(q->kind) + br_row(q->kind))))
        return TSDB_ERR_DEFER; /* a multi-series task ahead of the head: run it at its turn */
    size_t dense = agg_dense_buckets ? agg_dense_buckets
                                     : AGG_DENSE_BYTES / (sizeof(agg_state) + br_side(q->kind));
    if (span <= dense)
        return bq_dense(q, start, end, c0, c1, nin, kfirst, (size_t)span, out, nout);
    size_t row = br_row(q->kind);
    uint8_t *res = NULL;
    size_t got = 0;
    int rc = 0;
    for (int64_t lo = start, p; rc == 0 && lo < end && bq_bound((void *)q, lo, end, false, &p);) {
        int64_t kp = bk_key(bk, p); /* the buckets before the next row are empty */
        if (kp > klast)
            break;
        size_t a = bq_first_cluster(q, lo), b;
        int64_t kmax = kp; /* the chunk's last bucket */
        for (size_t c = a; c < q->ncl && q->cl[c].lo < end; c++) {
            int64_t kc = bk_key(bk, MAX(q->cl[c].lo, lo)), ke = bk_key(bk, MIN(q->cl[c].hi, end - 1));
            /* a cluster that starts in a later bucket may begin the next chunk: after a gap, or if it does not fit */
            if (c > a && kc > kmax &&
                ((uint64_t)kc - (uint64_t)kmax > AGG_CHUNK_GAP || (uint64_t)ke - (uint64_t)kp >= dense))
                break;
            kmax = MAX(kmax, ke);
            if ((uint64_t)kmax - (uint64_t)kp >= dense) /* one cluster longer than a chunk: cut it */
                break;
        }
        size_t n = (size_t)MIN((uint64_t)dense, (uint64_t)kmax - (uint64_t)kp + 1);
        int64_t hi = (uint64_t)klast - (uint64_t)kp + 1 > n ? bk_start(bk, kp + (int64_t)n) : end;
        bq_clusters(q, lo, hi, &a, &b);
        void *wr;
        size_t wn;
        rc = bq_dense(q, lo, hi, a, b, nin, kp, n, &wr, &wn);
        if (rc == 0 && wn && !res) { /* the first chunk's array is the result so far */
            res = wr;
            got = wn;
            wr = NULL;
        } else if (rc == 0 && wn) {
            uint8_t *r2 = realloc(res, (got + wn) * row);
            if (r2) {
                memcpy(r2 + got * row, wr, wn * row);
                res = r2;
                got += wn;
            } else {
                rc = TSDB_ERR_NOMEM;
            }
        }
        free(wr);
        lo = hi;
    }
    if (rc) {
        free(res);
        return rc;
    }
    *out = res;
    *nout = got;
    return 0;
}

/* Streams live non-summary rows of `sn` in [raw_lo, raw_hi) in canonical (ts, dup-order) order. */
int sum_stream_non_summary_raw(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type,
                               int64_t raw_lo, int64_t raw_hi, slot_fn fn, void *ctx)
{
    if (raw_lo >= raw_hi)
        return 0;
    sum_src_vec sv = {0};
    mem_run *clipped = sn->nmem ? calloc(sn->nmem, sizeof *clipped) : NULL;
    if (sn->nmem && !clipped)
        return TSDB_ERR_NOMEM;
    size_t w = type_width(type);
    int rc = 0;
    for (size_t i = 0; rc == 0 && i < sn->np; i++) {
        const part *p = sn->parts[i];
        uint32_t gi = sn->gi[i], gj = sn->gj[i];
        bool may_sum = gix_may_have_summary(p);
        uint32_t run_start = UINT32_MAX;
        for (uint32_t k = gi; rc == 0 && k < gj; k++) {
            bool is_sum = may_sum && gx_is_summary(p, k);
            int64_t tmin, tmax;
            gx_ts(p, k, &tmin, &tmax);
            bool ov = !is_sum && tmax >= raw_lo && tmin < raw_hi;
            if (ov) {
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
        size_t hi = lower_bound_i64(r->ts, r->n, raw_hi);
        if (lo >= hi)
            continue;
        clipped[i] = mem_run_cut(r, lo, hi, w);
        rc = sum_src_push_mem(&sv, &clipped[i], mem_prio(sn, i), type);
    }
    if (rc == 0 && sv.n > 0) {
        codec_ctx *own_cc = NULL;
        codec_ctx *use_cc = cc;
        if (!use_cc) {
            own_cc = cc_get(db);
            use_cc = own_cc;
        }
        if (!use_cc)
            rc = TSDB_ERR_NOMEM;
        else
            rc = merge_stream(use_cc, sv.s, sv.n, eng_series_mode(db, series), raw_lo, raw_hi, fn, ctx);
        if (own_cc)
            cc_put(db, own_cc);
    }
    sum_src_vec_free(&sv);
    free(clipped);
    return rc;
}

/* Passes only the matching rows on. The rows given may be a memtable's, so they are copied. */
typedef struct vf_wrap {
    const vfilter *vf;
    size_t w;
    slot_fn fn;
    void *ctx;
    int64_t *ts;
    uint8_t *v;
    size_t cap;
    bool nomem;
} vf_wrap;

static int vf_wrap_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    vf_wrap *f = arg;
    if (n > f->cap) {
        size_t cap = MAX(n, f->cap * 2);
        int64_t *t2 = realloc(f->ts, cap * sizeof *t2);
        if (t2)
            f->ts = t2;
        uint8_t *v2 = realloc(f->v, cap * f->w);
        if (v2)
            f->v = v2;
        if (!t2 || !v2) {
            f->nomem = true;
            return 1;
        }
        f->cap = cap;
    }
    size_t k = vf_rows(f->vf, ts, v, n, f->ts, f->v);
    return k ? f->fn(f->ctx, f->ts, f->v, k) : 0;
}

static void vf_wrap_free(vf_wrap *f)
{
    free(f->ts);
    free(f->v);
}

typedef struct sum_bentry {
    int64_t key;
    agg_state a;
    agg_dev x;
    agg_fl f;
} sum_bentry;

typedef struct sum_bmap {
    int type;
    int kind; /* BR_* */
    const vfilter *vf;
    const bucketer *bk;
    sum_bentry *e;
    size_t n, cap;
    int err;
} sum_bmap;

static sum_bentry *sum_bmap_get(sum_bmap *m, int64_t key)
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
    if (m->n >= MAX_BUCKETS) {
        m->err = TSDB_ERR_TOO_MANY_BUCKETS;
        return NULL;
    }
    if (m->n == m->cap) {
        size_t nc = m->cap ? m->cap * 2 : 16;
        sum_bentry *ne = realloc(m->e, nc * sizeof *ne);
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
    sum_bentry *b = &m->e[lo];
    b->key = key;
    agg_init(&b->a, m->type);
    agg_dev_init(&b->x);
    agg_fl_init(&b->f);
    return b;
}

static int sum_bmap_raw_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    sum_bmap *m = ctx;
    const uint8_t *vb = v;
    size_t w = type_width(m->type);
    size_t i = 0;
    while (i < n) {
        int64_t key = m->bk->kind == BK_ONE ? 0 : bk_key(m->bk, ts[i]);
        size_t j = i + 1;
        while (j < n && (m->bk->kind == BK_ONE ? 0 : bk_key(m->bk, ts[j])) == key)
            j++;
        sum_bentry *b = sum_bmap_get(m, key);
        if (!b)
            return 1;
        agg_fold(m->type, vb + i * w, j - i, &b->a, m->kind == BR_SPREAD ? &b->x : NULL);
        if (m->kind == BR_ENDS)
            fl_run(&b->f, m->type, w, ts + i, vb + i * w, j - i, 0, 0);
        i = j;
    }
    return 0;
}

static int query_buckets_summary(eng *db, uint32_t series, int type, const snapshot *sn, const summary_list *sl,
                                 int64_t start, int64_t end, int64_t raw_cutoff, int64_t sum_horizon, int64_t sum_iv,
                                 const bucketer *bk, int kind, const vfilter *vf, bool desc, size_t limit, void **out,
                                 size_t *nout)
{
    bool approx = (cur_qopt_flags & TSDB_QOPT_APPROXIMATE) != 0;
    const bucketer *chk_bk = bk->kind == BK_ONE ? NULL : bk;
    int64_t dmin = INT64_MAX, dmax = INT64_MIN;
    for (size_t i = 0; i < sl->n; i++) {
        const summary_entry *se = &sl->e[i];
        int cl = vf ? vf_class(vf, &se->g) : VF_ALL;
        if (cl == VF_NONE)
            continue;
        if (!summary_interval_aligned(chk_bk, start, end, se->iv_start, se->iv_end) && !approx)
            return summary_refuse_unaligned(sum_iv, se);
        if (cl == VF_SOME) {
            fprintf(stderr, "tsdb: a value filter cuts through the summarized interval at %" PRId64
                    ", whose rows are gone\n", se->iv_start);
            return TSDB_ERR_INVALID;
        }
        int64_t anchor = sum_iv > 0 ? se->iv_start : se->g.ts_min;
        if (anchor >= start && anchor < end) {
            if (anchor < dmin)
                dmin = anchor;
            if (anchor > dmax)
                dmax = anchor;
        }
    }
    int64_t raw_lo = MAX(start, raw_cutoff);
    if (sum_iv > 0 && sum_horizon > raw_lo)
        raw_lo = sum_horizon;
    if (bk->kind != BK_ONE && raw_lo < end) {
        for (size_t i = 0; i < sn->np; i++) {
            const part *p = sn->parts[i];
            uint32_t gi = sn->gi[i], gj = sn->gj[i];
            bool may_sum = gix_may_have_summary(p);
            for (uint32_t k = gi; k < gj; k++) {
                if (may_sum && gx_is_summary(p, k))
                    continue;
                int64_t tmin, tmax;
                gx_ts(p, k, &tmin, &tmax);
                if (tmax < raw_lo || tmin >= end)
                    continue;
                int64_t c0 = MAX(tmin, raw_lo), c1 = MIN(tmax, end - 1);
                if (c0 < dmin)
                    dmin = c0;
                if (c1 > dmax)
                    dmax = c1;
            }
        }
        for (size_t i = 0; i < sn->nmem; i++) {
            const mem_run *r = &sn->mem[i];
            size_t lo = lower_bound_i64(r->ts, r->n, raw_lo);
            size_t hi = lower_bound_i64(r->ts, r->n, end);
            if (lo >= hi)
                continue;
            if (r->ts[lo] < dmin)
                dmin = r->ts[lo];
            if (r->ts[hi - 1] > dmax)
                dmax = r->ts[hi - 1];
        }
    }
    if (bk->kind != BK_ONE && dmin <= dmax) {
        int64_t kfirst = bk_key(bk, dmin), klast = bk_key(bk, dmax);
        uint64_t span = (uint64_t)klast - (uint64_t)kfirst + 1;
        if (span > MAX_BUCKETS)
            return TSDB_ERR_TOO_MANY_BUCKETS;
        if (!qbudget_ok(span * (sizeof(agg_state) + br_side(kind) + br_row(kind))))
            return TSDB_ERR_DEFER;
    }

    const bool spread = kind == BR_SPREAD;
    sum_bmap bm = {.type = type, .kind = kind, .vf = vf, .bk = bk};
    int rc = 0;
    for (size_t i = 0; rc == 0 && i < sl->n; i++) {
        const summary_entry *se = &sl->e[i];
        if (vf && vf_class(vf, &se->g) == VF_NONE)
            continue;
        bool aligned = summary_interval_aligned(chk_bk, start, end, se->iv_start, se->iv_end);
        int64_t anchor = sum_iv > 0 ? se->iv_start : se->g.ts_min;
        if (!aligned && (anchor < start || anchor >= end))
            continue;
        int64_t key = 0;
        if (bk->kind != BK_ONE) {
            key = bk_key(bk, anchor);
            if (bk->kind == BK_BOUNDS && key < 0)
                key = 0;
        }
        sum_bentry *b = sum_bmap_get(&bm, key);
        if (!b) {
            rc = bm.err;
            break;
        }
        agg_state ga;
        agg_dev gx;
        agg_from_granule(type, &se->g, &ga, spread ? &gx : NULL);
        if (vf)
            ga.rows = ga.count;
        agg_combine(&b->a, spread ? &b->x : NULL, &ga, &gx, type);
        if (kind == BR_ENDS && ga.count) {
            const granule *g = &se->g;
            if (g->tw_flags & GT_FIRST_NULL)
                fl_first_lost(&b->f, g->ts_min);
            else
                fl_first(&b->f, g->ts_min, g->sum_first_bits, 0, 0);
            if (g->tw_flags & GT_LAST_NULL)
                fl_last(&b->f, (int64_t)((uint64_t)g->ts_max - g->sum_lnn_delta), g->sum_lnn_bits, 0, 0);
            else
                fl_last(&b->f, g->ts_max, g->sum_last_bits, 0, 0);
        }
        summary_note_qstats(se, !aligned);
    }

    if (rc == 0 && raw_lo < end) {
        vf_wrap vw = {.vf = vf, .w = type_width(type), .fn = sum_bmap_raw_cb, .ctx = &bm};
        rc = sum_stream_non_summary_raw(db, NULL, sn, series, type, raw_lo, end, vf ? vf_wrap_cb : sum_bmap_raw_cb,
                                        vf ? (void *)&vw : &bm);
        if (rc == TSDB_ERR_STOPPED)
            rc = vw.nomem ? TSDB_ERR_NOMEM : bm.err;
        vf_wrap_free(&vw);
    }

    if (rc == 0 && bm.n > 0) {
        size_t want = (limit && limit < bm.n) ? limit : bm.n;
        if (spread) {
            tsdb_spread_bucket *res = malloc(want * sizeof *res);
            if (!res) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < want; i++) {
                    const sum_bentry *b = &bm.e[desc ? (bm.n - 1 - i) : i];
                    res[i].b.start = bk->kind == BK_ONE ? start : bk_start(bk, b->key);
                    agg_to_bucket(type, &b->a, &res[i].b);
                    agg_spread(type, &b->a, &b->x, &res[i]);
                }
                *out = res;
                *nout = want;
            }
        } else if (kind == BR_ENDS) {
            tsdb_first_last_bucket *res = malloc(want * sizeof *res);
            if (!res) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < want; i++) {
                    const sum_bentry *b = &bm.e[desc ? (bm.n - 1 - i) : i];
                    res[i].b.start = bk->kind == BK_ONE ? start : bk_start(bk, b->key);
                    agg_to_bucket(type, &b->a, &res[i].b);
                    agg_first_last(type, &b->a, &b->f, &res[i]);
                }
                *out = res;
                *nout = want;
            }
        } else {
            tsdb_bucket *res = malloc(want * sizeof *res);
            if (!res) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < want; i++) {
                    const sum_bentry *b = &bm.e[desc ? (bm.n - 1 - i) : i];
                    res[i].start = bk->kind == BK_ONE ? start : bk_start(bk, b->key);
                    agg_to_bucket(type, &b->a, &res[i]);
                }
                *out = res;
                *nout = want;
            }
        }
    }
    free(bm.e);
    return rc;
}

/* noinline: run between fp_nearest and fp_restore (fpmode.h), which the compiler does not order arithmetic against */
static __attribute__((noinline)) int query_buckets(eng *db, uint32_t series, int64_t start, int64_t end,
                                                   const bucketer *bk, int kind, bool desc, size_t limit,
                                                   void **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    int type = eng_series_type(db, series);
    vfilter vfb;
    const vfilter *vf = NULL;
    if (type >= 0) {
        int frc = vf_resolve(cur_vfilter, type, &vfb, &vf);
        if (frc)
            return frc;
    }
    int64_t raw_cutoff = eng_cutoff(db, series); /* expired rows are gone at once, merged away or not */
    int64_t sum_iv = 0, sum_horizon = summary_horizon_ms(db, series, eng_now_ms(db), &sum_iv);
    int64_t eff_cutoff, snap_lo, snap_hi;
    summary_expand_bounds(raw_cutoff, sum_horizon, sum_iv, start, end, &eff_cutoff, &snap_lo, &snap_hi);
    if (eff_cutoff >= end || type < 0)
        return 0;
    int64_t clamped_start = MAX(start, raw_cutoff);
    if (sum_iv <= 0 && clamped_start >= end)
        return 0;
    snapshot sn;
    int rc = snapshot_take(db, series, type_width(type), snap_lo, snap_hi, &sn);
    if (rc)
        return rc;
    bool may_sum = (sum_iv > 0 && sum_horizon > INT64_MIN && snap_lo < sum_horizon) ||
                   summary_snap_may_have_physical(&sn);
    if (may_sum) {
        summary_list sl;
        rc = summary_list_build(db, NULL, series, type, &sn, raw_cutoff, sum_horizon, sum_iv, start, end, true, &sl);
        if (rc != 0) {
            snapshot_release(&sn);
            return rc;
        }
        if (sl.n > 0) {
            rc = query_buckets_summary(db, series, type, &sn, &sl, start, end, raw_cutoff, sum_horizon, sum_iv, bk,
                                       kind, vf, desc, limit, out, nout);
            if (rc == 0) {
                if (*nout > 0)
                    lossy_note_qstats(db, series, start, end, sn.lossy_finer_seq);
                else
                    lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
            }
            summary_list_free(&sl);
            snapshot_release(&sn);
            return rc;
        }
        summary_list_free(&sl);
        if (clamped_start >= end) {
            snapshot_release(&sn);
            return 0;
        }
    }
    start = clamped_start;
    bq q = {.db = db, .sn = &sn, .series = series, .type = type, .mode = eng_series_mode(db, series),
            .bk = bk, .kind = kind, .vf = vf};
    rc = bq_items(&q, start, end);
    bk_windows w = {.bk = bk, .desc = desc, .limit = limit, .ctx = &q, .run = bq_window, .bound = bq_bound,
                    .row = br_row(kind)};
    if (rc == 0)
        rc = bucket_windows(&w, start, end, out, nout);
    if (rc == 0) {
        if (*nout > 0)
            lossy_note_qstats(db, series, start, end, sn.lossy_finer_seq);
        else
            lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
    }
    free(q.items);
    free(q.cl);
    snapshot_release(&sn);
    return rc;
}

/* Sums, variances (long double too) and spreads at round-to-nearest whatever the caller's mode, the same bits as the
 * scheduler's helpers, which start at it (fpmode.h); the caller's mode is put back. */
int fp_test_mutant;

int eng_query_group(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                    size_t limit, tsdb_bucket **out, size_t *nout)
{
    fp_mode m = fp_nearest();
    int rc = query_buckets(db, series, start, end, bk, BR_PLAIN, desc, limit, (void **)out, nout);
    fp_restore(m);
    return rc;
}

int eng_query_spread(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                     size_t limit, tsdb_spread_bucket **out, size_t *nout)
{
#if defined(__SSE2__)
    if (fp_test_mutant == FP_MUT_X87) { /* planted: MXCSR only, the x87 word (int_variance's long double) left alone */
        unsigned c = _mm_getcsr();
        _mm_setcsr(c & ~FP_CSR_MASK);
        int rc = query_buckets(db, series, start, end, bk, BR_SPREAD, desc, limit, (void **)out, nout);
        _mm_setcsr(c);
        return rc;
    }
#endif
    fp_mode m = fp_nearest();
    int rc = query_buckets(db, series, start, end, bk, BR_SPREAD, desc, limit, (void **)out, nout);
    fp_restore(m);
    return rc;
}

int eng_query_first_last(eng *db, uint32_t series, int64_t start, int64_t end, const bucketer *bk, bool desc,
                         size_t limit, tsdb_first_last_bucket **out, size_t *nout)
{
    fp_mode m = fp_nearest();
    int rc = query_buckets(db, series, start, end, bk, BR_ENDS, desc, limit, (void **)out, nout);
    fp_restore(m);
    return rc;
}

/* -------------------------------------------------------------------- raw */

static int cmp_src_first(const void *a, const void *b)
{
    const src *s = a, *t = b;
    int64_t x = src_first_ts(s), y = src_first_ts(t);
    if (x != y)
        return x < y ? -1 : 1;
    if (s->prio != t->prio)
        return s->prio < t->prio ? -1 : 1;
    return (s->at > t->at) - (s->at < t->at);
}

/* Streams [start, end) of one series from a snapshot, in time order. When skip_summary is true, GT_SUMMARY granules
 * are omitted entirely (used by MK_DIGEST so summary granules are hashed via their full canonical fields). */
static int raw_range_ex(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type, int64_t start,
                        int64_t end, bool skip_summary, const vfilter *vf, slot_fn fn, void *ctx)
{
    size_t w = type_width(type);
    vf_wrap vw = {.vf = vf, .w = w, .fn = fn, .ctx = ctx};
    if (vf) {
        fn = vf_wrap_cb;
        ctx = &vw;
    }
    src cur_buf[64];
    src *cur = cur_buf;
    size_t cur_cap = sizeof cur_buf / sizeof cur_buf[0];
    size_t cur_need = sn->np + sn->nmem;
    if (cur_need > cur_cap) {
        cur = calloc(cur_need + 1, sizeof *cur);
        cur_cap = cur ? cur_need + 1 : 0;
    }
    size_t nc = 0;
    int rc = cur ? 0 : TSDB_ERR_NOMEM;
    (void)db;
    for (size_t i = 0; rc == 0 && i < sn->np; i++) {
        uint32_t gi, gj;
        snap_find(sn, i, series, start, end, &gi, &gj);
        if (gi >= gj)
            continue;
        if (!skip_summary || !gix_may_have_summary(sn->parts[i])) {
            if (nc == cur_cap) {
                size_t ncap = cur_cap * 2;
                src *nb = cur == cur_buf ? malloc(ncap * sizeof *nb) : realloc(cur, ncap * sizeof *nb);
                if (!nb) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                if (cur == cur_buf)
                    memcpy(nb, cur_buf, nc * sizeof *nb);
                cur = nb;
                cur_cap = ncap;
            }
            src_init_part(&cur[nc++], sn->parts[i], gi, gj, type);
            QS_ADD(parts, 1);
            QS_ADD(granules, gj - gi);
            continue;
        }
        bool added_part = false;
        uint32_t run_start = UINT32_MAX;
        for (uint32_t k = gi; k <= gj; k++) {
            bool is_raw = k < gj && !gx_is_summary(sn->parts[i], k);
            if (is_raw) {
                if (run_start == UINT32_MAX)
                    run_start = k;
            } else if (run_start != UINT32_MAX) {
                if (nc == cur_cap) {
                    size_t ncap = cur_cap * 2;
                    src *nb = cur == cur_buf ? malloc(ncap * sizeof *nb) : realloc(cur, ncap * sizeof *nb);
                    if (!nb) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    if (cur == cur_buf)
                        memcpy(nb, cur_buf, nc * sizeof *nb);
                    cur = nb;
                    cur_cap = ncap;
                }
                src_init_part(&cur[nc++], sn->parts[i], run_start, k, type);
                QS_ADD(granules, k - run_start);
                added_part = true;
                run_start = UINT32_MAX;
            }
        }
        if (added_part)
            QS_ADD(parts, 1);
    }
    /* memtable runs were cut to the snapshot's range: cut them to this one */
    mem_run clip_buf[16];
    mem_run *clipped = sn->nmem <= sizeof clip_buf / sizeof clip_buf[0] ? clip_buf : calloc(sn->nmem + 1, sizeof *clipped);
    if (!clipped)
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < sn->nmem; i++) {
        const mem_run *r = &sn->mem[i];
        size_t lo = lower_bound_i64(r->ts, r->n, start), hi = lower_bound_i64(r->ts, r->n, end);
        if (lo >= hi)
            continue;
        if (nc == cur_cap) {
            size_t ncap = cur_cap ? cur_cap * 2 : 16;
            src *nb = cur == cur_buf ? malloc(ncap * sizeof *nb) : realloc(cur, ncap * sizeof *nb);
            if (!nb) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            if (cur == cur_buf)
                memcpy(nb, cur_buf, nc * sizeof *nb);
            cur = nb;
            cur_cap = ncap;
        }
        clipped[i] = mem_run_cut(r, lo, hi, w);
        if (mem_from_memtable(sn, i))
            QS_ADD(memtable_rows, hi - lo);
        src_init_mem(&cur[nc++], &clipped[i], mem_prio(sn, i), type);
    }
    if (rc || nc == 0)
        goto out;

    qsort(cur, nc, sizeof *cur, cmp_src_first);
    bool disjoint = true;
    for (size_t i = 1; i < nc; i++)
        if (src_last_ts(&cur[i - 1]) >= src_first_ts(&cur[i]))
            disjoint = false;
    if (disjoint) {
        /* no timestamp can appear twice: stream the sources one after another, reusing one decode buffer pair
         * across disjoint parts instead of malloc/free per part */
        int64_t *rts = NULL;
        uint8_t *rv = NULL;
        uint32_t rcap = 0;
        for (size_t i = 0; i < nc && rc == 0; i++) {
            src *c = &cur[i];
            if (c->p && c->gi < c->gj) {
                uint32_t rows = 1;
                for (uint32_t k = c->gi; k < c->gj; k++)
                    rows = MAX(rows, gx_count(c->p, k));
                rows = MIN(rows, c->p->grows);
                if (rows > rcap) {
                    int64_t *nt = realloc(rts, rows * sizeof *nt);
                    if (nt)
                        rts = nt;
                    uint8_t *nv = realloc(rv, rows * w);
                    if (nv)
                        rv = nv;
                    if (!nt || !nv) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    rcap = rows;
                }
                c->ts = rts;
                c->v = rv;
                c->cap = rows;
                c->own = true;
                c->vf = vf; /* no other source has rows of this time: granules without a match need no decoding */
                IX_HOOK(c->p, c->gi, IX_SRC);
            }
            rc = src_fill(cc, c, start, end);
            while (rc == 0 && c->loaded) {
                if (fn(ctx, c->ts + c->pos, c->v + c->pos * c->w, c->n - c->pos)) {
                    rc = TSDB_ERR_STOPPED;
                    break;
                }
                rc = src_advance(cc, c, c->n - c->pos, start, end);
            }
            if (c->p) {
                c->ts = NULL;
                c->v = NULL;
                c->own = false;
            }
        }
        free(rts);
        free(rv);
    } else {
        for (size_t i = 0; vf_test_mutant == VF_MUT_REPLACED && i < nc; i++) /* planted: a replaced value comes back */
            cur[i].vf = vf;
        rc = merge_stream(cc, cur, nc, eng_series_mode(db, series), start, end, fn, ctx);
    }
out:
    if (rc == TSDB_ERR_STOPPED && vw.nomem)
        rc = TSDB_ERR_NOMEM;
    vf_wrap_free(&vw);
    for (size_t i = 0; i < nc; i++)
        src_free(&cur[i]);
    if (cur != cur_buf)
        free(cur);
    if (clipped != clip_buf)
        free(clipped);
    return rc;
}

static int raw_range(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type, int64_t start,
                     int64_t end, const vfilter *vf, slot_fn fn, void *ctx)
{
    return raw_range_ex(db, cc, sn, series, type, start, end, false, vf, fn, ctx);
}

/* ascending with a limit: stop once enough rows went out */
typedef struct limit_ctx {
    slot_fn fn;
    void *ctx;
    size_t left;
    bool done;
} limit_ctx;

static int limit_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    limit_ctx *l = arg;
    size_t take = n < l->left ? n : l->left;
    if (take && l->fn(l->ctx, ts, v, take))
        return 1;
    l->left -= take;
    if (l->left == 0) {
        l->done = true;
        return 1;
    }
    return 0;
}

/* descending: a window of rows is collected in time order, then sent back to front */
typedef struct window_buf {
    int64_t *ts;
    uint8_t *v;
    size_t n, cap, w;
} window_buf;

static int window_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    window_buf *w = arg;
    if (w->n + n > w->cap) {
        size_t cap = MAX(w->cap * 2, w->n + n);
        int64_t *t2 = realloc(w->ts, cap * sizeof *t2);
        if (!t2)
            return 1;
        w->ts = t2;
        uint8_t *v2 = realloc(w->v, cap * w->w);
        if (!v2)
            return 1;
        w->v = v2;
        w->cap = cap;
    }
    memcpy(w->ts + w->n, ts, n * sizeof *ts);
    memcpy(w->v + w->n * w->w, v, n * w->w);
    w->n += n;
    return 0;
}

typedef struct span {
    int64_t lo;
    uint64_t rows;
} span;

static int cmp_span_desc(const void *a, const void *b)
{
    int64_t x = ((const span *)a)->lo, y = ((const span *)b)->lo;
    return (x < y) - (x > y);
}

size_t desc_window_rows = 65536; /* tests make it small to exercise many windows */

/* Newest first: walks the range backwards in windows of about
 * desc_window_rows rows, sized from the granule index, all from one snapshot. */
static int raw_desc(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type, int64_t start,
                    int64_t end, size_t limit, const vfilter *vf, slot_fn fn, void *ctx)
{
    size_t wd = type_width(type);
    size_t ns = 0, cap = 64;
    span *sp = malloc(cap * sizeof *sp);
    int rc = sp ? 0 : TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < sn->np + sn->nmem; i++) {
        uint32_t gi = 0, gj = 1;
        if (i < sn->np)
            snap_find(sn, i, series, start, end, &gi, &gj);
        for (uint32_t k = gi; k < gj; k++) {
            if (ns == cap) {
                span *s2 = realloc(sp, (cap *= 2) * sizeof *sp);
                if (!s2) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                sp = s2;
            }
            if (i < sn->np)
                sp[ns++] = (span){gx_ts_min(sn->parts[i], k), gx_count(sn->parts[i], k)};
            else if (sn->mem[i - sn->np].n)
                sp[ns++] = (span){sn->mem[i - sn->np].ts[0], sn->mem[i - sn->np].n};
        }
    }
    if (rc == 0 && ns)
        qsort(sp, ns, sizeof *sp, cmp_span_desc);
    window_buf w = {.w = wd};
    int64_t *rt = NULL;
    uint8_t *rv = NULL;
    size_t rcap = 0, sent = 0, k = 0;
    int64_t hi = end;
    /* a small limit begins with a small window: the reading before a time (a resampling, a probe for the last row) is
     * a granule or two, not 65,536 rows. Rows that are gone, or do not match a filter, make the windows grow. */
    uint64_t win = limit ? MIN((uint64_t)limit, (uint64_t)desc_window_rows) : desc_window_rows;
    while (rc == 0 && hi > start && (limit == 0 || sent < limit)) {
        /* the window's lower edge: enough granules starting at or after it */
        uint64_t rows = 0;
        int64_t lo = start;
        while (k < ns) {
            if (sp[k].lo >= hi) {
                k++;
                continue;
            }
            rows += sp[k].rows;
            lo = MAX(sp[k].lo, start);
            k++;
            if (rows >= win)
                break;
        }
        if (k >= ns && rows < win)
            lo = start;
        win = MIN(win * 4, (uint64_t)desc_window_rows);
        w.n = 0;
        rc = raw_range(db, cc, sn, series, type, lo, hi, vf, window_cb, &w);
        if (rc == TSDB_ERR_STOPPED)
            rc = TSDB_ERR_NOMEM; /* window_cb only stops when it cannot allocate */
        if (rc)
            break;
        if (w.n > rcap) {
            free(rt);
            free(rv);
            rt = malloc(w.n * sizeof *rt);
            rv = malloc(w.n * wd);
            rcap = rt && rv ? w.n : 0;
            if (!rcap) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
        }
        size_t m = w.n;
        if (limit && m > limit - sent)
            m = limit - sent;
        for (size_t i = 0; i < m; i++) {
            rt[i] = w.ts[w.n - 1 - i];
            memcpy(rv + i * wd, w.v + (w.n - 1 - i) * wd, wd);
        }
        if (m && fn(ctx, rt, rv, m)) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        sent += m;
        if (lo <= start)
            break;
        hi = lo;
    }
    free(w.ts);
    free(w.v);
    free(rt);
    free(rv);
    free(sp);
    return rc;
}

static bool snap_has_part_granules(const snapshot *sn)
{
    for (size_t i = 0; i < sn->np; i++)
        if (sn->gi[i] < sn->gj[i])
            return true;
    return false;
}

typedef struct raw_lossy_wrap {
    slot_fn fn;
    void *ctx;
    bool emitted;
} raw_lossy_wrap;

static int raw_lossy_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    raw_lossy_wrap *w = arg;
    if (n > 0)
        w->emitted = true;
    return w->fn(w->ctx, ts, v, n);
}

typedef struct sum_row_vec {
    int64_t *ts;
    uint8_t *v;
    size_t n, cap, w;
    int err;
} sum_row_vec;

static int sum_row_vec_push(sum_row_vec *rv, int64_t ts, uint64_t slot)
{
    if (rv->n == rv->cap) {
        size_t nc = rv->cap ? rv->cap * 2 : 64;
        int64_t *nt = realloc(rv->ts, nc * sizeof *nt);
        uint8_t *nv = realloc(rv->v, nc * rv->w);
        if (!nt || !nv) {
            if (nt)
                rv->ts = nt;
            if (nv)
                rv->v = nv;
            rv->err = TSDB_ERR_NOMEM;
            return rv->err;
        }
        rv->ts = nt;
        rv->v = nv;
        rv->cap = nc;
    }
    rv->ts[rv->n] = ts;
    slot_put(rv->v, rv->w, rv->n, slot);
    rv->n++;
    return 0;
}

static int sum_row_vec_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    sum_row_vec *rv = ctx;
    const uint8_t *vb = v;
    for (size_t i = 0; i < n; i++) {
        if (sum_row_vec_push(rv, ts[i], slot_get(vb, rv->w, i)))
            return 1;
    }
    return 0;
}

typedef struct sum_tv_pair {
    int64_t ts;
    uint64_t slot;
    size_t seq;
} sum_tv_pair;

static int cmp_sum_tv_pair(const void *a, const void *b)
{
    const sum_tv_pair *x = a, *y = b;
    if (x->ts != y->ts)
        return x->ts < y->ts ? -1 : 1;
    return (x->seq > y->seq) - (x->seq < y->seq);
}

typedef struct sum_desc_cnt {
    slot_fn fn;
    void *ctx;
    size_t sent;
    bool emitted;
} sum_desc_cnt;

static int sum_desc_cnt_cb(void *v, const int64_t *ts, const void *vals, size_t n)
{
    sum_desc_cnt *c = v;
    if (n > 0) {
        c->sent += n;
        c->emitted = true;
    }
    return c->fn(c->ctx, ts, vals, n);
}

static int query_raw_summary(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type,
                             const summary_list *sl, int64_t start, int64_t end, int64_t raw_cutoff,
                             int64_t sum_horizon, int64_t sum_iv, bool descending, size_t limit, const vfilter *vf,
                             slot_fn fn, void *ctx, bool *emitted_out)
{
    size_t w = type_width(type);
    sum_row_vec rv = {.w = w};
    int rc = 0;

    bool phys_mixed = false;
    for (size_t i = 0; i < sl->n; i++) {
        if ((sl->e[i].from_physical && (sum_iv <= 0 || sl->e[i].g.ts_max >= sum_horizon)) ||
            (i > 0 && sl->e[i].g.ts_min <= sl->e[i - 1].g.ts_max)) {
            phys_mixed = true;
            break;
        }
    }

    if (phys_mixed) {
        for (size_t i = 0; rc == 0 && i < sl->n; i++) {
            int64_t ets[2];
            uint8_t ev[16];
            size_t en = summary_end_rows(type, &sl->e[i].g, start, end, ets, ev);
            summary_note_qstats(&sl->e[i], false);
            for (size_t j = 0; rc == 0 && j < en; j++)
                rc = sum_row_vec_push(&rv, ets[j], slot_get(ev, w, j));
        }
        if (rc == 0) {
            int64_t raw_lo = MAX(start, raw_cutoff);
            if (sum_iv > 0 && sum_horizon > raw_lo)
                raw_lo = sum_horizon;
            rc = sum_stream_non_summary_raw(db, cc, sn, series, type, raw_lo, end, sum_row_vec_cb, &rv);
            if (rc == TSDB_ERR_STOPPED)
                rc = rv.err;
        }
        if (vf && rc == 0)
            rv.n = vf_rows(vf, rv.ts, rv.v, rv.n, rv.ts, rv.v);
        if (rc == 0 && rv.n > 0) {
            sum_tv_pair *ord = malloc(rv.n * sizeof *ord);
            if (!ord) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < rv.n; i++)
                    ord[i] = (sum_tv_pair){rv.ts[i], slot_get(rv.v, w, i), i};
                qsort(ord, rv.n, sizeof *ord, cmp_sum_tv_pair);
                size_t want = (limit && limit < rv.n) ? limit : rv.n;
                uint8_t *ov = malloc(want * w);
                int64_t *ots = malloc(want * sizeof *ots);
                if (!ov || !ots) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    for (size_t i = 0; i < want; i++) {
                        const sum_tv_pair *p = &ord[descending ? (rv.n - 1 - i) : i];
                        ots[i] = p->ts;
                        slot_put(ov, w, i, p->slot);
                    }
                    *emitted_out = want > 0;
                    if (fn(ctx, ots, ov, want))
                        rc = TSDB_ERR_STOPPED;
                }
                free(ov);
                free(ots);
                free(ord);
            }
        }
        free(rv.ts);
        free(rv.v);
        return rc;
    }

    int64_t raw_lo = MAX(start, raw_cutoff);
    if (sum_iv > 0 && sum_horizon > raw_lo)
        raw_lo = sum_horizon;
    size_t sent = 0;
    if (!descending) {
        for (size_t i = 0; rc == 0 && i < sl->n; i++) {
            int64_t ets[2];
            uint8_t ev[16];
            size_t en = summary_end_rows(type, &sl->e[i].g, start, end, ets, ev);
            summary_note_qstats(&sl->e[i], false);
            for (size_t j = 0; rc == 0 && j < en; j++) {
                if (limit && sent >= limit)
                    break;
                if (vf && !vf_slot(vf, slot_get(ev, w, j)))
                    continue;
                rc = sum_row_vec_push(&rv, ets[j], slot_get(ev, w, j));
                sent++;
            }
            if (limit && sent >= limit)
                break;
        }
        if (rc == 0 && rv.n > 0) {
            *emitted_out = true;
            if (fn(ctx, rv.ts, rv.v, rv.n))
                rc = TSDB_ERR_STOPPED;
        }
        if (rc == 0 && (!limit || sent < limit) && raw_lo < end) {
            size_t rem = limit ? (limit - sent) : 0;
            if (rem) {
                limit_ctx l = {fn, ctx, rem, false};
                rc = raw_range(db, cc, sn, series, type, raw_lo, end, vf, limit_cb, &l);
                if (rc == TSDB_ERR_STOPPED && l.done)
                    rc = 0;
            } else {
                rc = raw_range(db, cc, sn, series, type, raw_lo, end, vf, fn, ctx);
            }
        }
    } else {
        if (raw_lo < end) {
            sum_desc_cnt dc = {.fn = fn, .ctx = ctx, .sent = 0, .emitted = false};
            rc = raw_desc(db, cc, sn, series, type, raw_lo, end, limit, vf, sum_desc_cnt_cb, &dc);
            if (dc.emitted)
                *emitted_out = true;
            sent += dc.sent;
        }
        for (size_t i = sl->n; rc == 0 && i > 0 && (!limit || sent < limit); i--) {
            int64_t ets[2];
            uint8_t ev[16];
            size_t en = summary_end_rows(type, &sl->e[i - 1].g, start, end, ets, ev);
            summary_note_qstats(&sl->e[i - 1], false);
            for (size_t j = en; rc == 0 && j > 0 && (!limit || sent < limit); j--) {
                if (vf && !vf_slot(vf, slot_get(ev, w, j - 1)))
                    continue;
                rc = sum_row_vec_push(&rv, ets[j - 1], slot_get(ev, w, j - 1));
                sent++;
            }
        }
        if (rc == 0 && rv.n > 0) {
            *emitted_out = true;
            if (fn(ctx, rv.ts, rv.v, rv.n))
                rc = TSDB_ERR_STOPPED;
        }
    }
    free(rv.ts);
    free(rv.v);
    return rc;
}

int eng_query_raw_ex(eng *db, uint32_t series, int64_t start, int64_t end, bool descending, size_t limit,
                     slot_fn fn, void *ctx)
{
    int type = eng_series_type(db, series);
    vfilter vfb;
    const vfilter *vf = NULL;
    if (type >= 0) {
        int frc = vf_resolve(cur_vfilter, type, &vfb, &vf);
        if (frc)
            return frc;
    }
    int64_t raw_cutoff = eng_cutoff(db, series); /* expired rows are gone at once, merged away or not */
    int64_t sum_iv = 0, sum_horizon = summary_horizon_ms(db, series, eng_now_ms(db), &sum_iv);
    int64_t eff_cutoff, snap_lo, snap_hi;
    summary_expand_bounds(raw_cutoff, sum_horizon, sum_iv, start, end, &eff_cutoff, &snap_lo, &snap_hi);
    if (eff_cutoff >= end || type < 0)
        return 0;
    int64_t clamped_start = MAX(start, raw_cutoff);
    if (sum_iv <= 0 && clamped_start >= end)
        return 0;
    snapshot sn;
    int rc = snapshot_take(db, series, type_width(type), snap_lo, snap_hi, &sn);
    if (rc)
        return rc;
    bool has_parts = snap_has_part_granules(&sn);
    if (!has_parts && sn.nmem == 0) {
        lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
        snapshot_release(&sn);
        return 0;
    }
    codec_ctx *cc = NULL;
    if (has_parts && !(cc = cc_get(db))) {
        snapshot_release(&sn);
        return TSDB_ERR_NOMEM;
    }
    bool track_lossy = cur_qstats && !cur_qstats_probe && atomic_load_explicit(&db->has_lossy, memory_order_acquire);
    raw_lossy_wrap lw = {fn, ctx, false};
    slot_fn eff_fn = track_lossy ? raw_lossy_cb : fn;
    void *eff_ctx = track_lossy ? &lw : ctx;
    bool may_sum = (sum_iv > 0 && sum_horizon > INT64_MIN && snap_lo < sum_horizon) ||
                   summary_snap_may_have_physical(&sn);
    if (may_sum) {
        summary_list sl;
        rc = summary_list_build(db, cc, series, type, &sn, raw_cutoff, sum_horizon, sum_iv, start, end, true, &sl);
        if (rc == 0 && sl.n > 0) {
            bool emitted = false;
            rc = query_raw_summary(db, cc, &sn, series, type, &sl, start, end, raw_cutoff, sum_horizon, sum_iv,
                                   descending, limit, vf, eff_fn, eff_ctx, &emitted);
            if (track_lossy) {
                if (emitted || lw.emitted)
                    lossy_note_qstats(db, series, start, end, sn.lossy_finer_seq);
                else
                    lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
            }
            summary_list_free(&sl);
            if (cc)
                cc_put(db, cc);
            snapshot_release(&sn);
            return rc;
        }
        summary_list_free(&sl);
        if (rc != 0) {
            if (cc)
                cc_put(db, cc);
            snapshot_release(&sn);
            return rc;
        }
    }
    start = clamped_start;
    if (start >= end) {
        if (cc)
            cc_put(db, cc);
        snapshot_release(&sn);
        return 0;
    }
    if (descending) {
        rc = raw_desc(db, cc, &sn, series, type, start, end, limit, vf, eff_fn, eff_ctx);
    } else if (limit) {
        limit_ctx l = {eff_fn, eff_ctx, limit, false};
        rc = raw_range(db, cc, &sn, series, type, start, end, vf, limit_cb, &l);
        if (rc == TSDB_ERR_STOPPED && l.done)
            rc = 0;
    } else {
        rc = raw_range(db, cc, &sn, series, type, start, end, vf, eff_fn, eff_ctx);
    }
    if (track_lossy) {
        if (lw.emitted)
            lossy_note_qstats(db, series, start, end, sn.lossy_finer_seq);
        else
            lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
    }
    if (cc)
        cc_put(db, cc);
    snapshot_release(&sn);
    return rc;
}

/* R8 (src/ecdigest.c, the logical digest): the rows of `series` in [start, end) of exactly parts[0 .. np) (one
 * partition, sorted by min_block; .ec parts read through the seam like any other), with their own tombstones and last
 * write wins among them as every query applies them, and nothing else: no memtable, no other part, no retention clamp
 * (the caller passes its own cutoff as `start`). The parts are referenced by the caller. */
static int query_raw_parts_ex(eng *db, part **parts, size_t np, uint32_t series, int64_t start, int64_t end,
                              bool skip_summary, slot_fn fn, void *ctx)
{
    int type = eng_series_type(db, series);
    if (start >= end || type < 0)
        return type < 0 ? TSDB_ERR_NOTFOUND : 0;
    qcut c = {.db = db, .parts = parts, .np = np};
    snapshot sn;
    memset(&sn, 0, sizeof sn);
    int rc = snapshot_cut(db, &c, series, type_width(type), start, end, &sn);
    if (rc)
        return rc;
    bool has_parts = snap_has_part_granules(&sn);
    if (!has_parts && sn.nmem == 0) {
        snapshot_release(&sn);
        return 0;
    }
    codec_ctx *cc = NULL;
    if (has_parts && !(cc = cc_get(db))) {
        snapshot_release(&sn);
        return TSDB_ERR_NOMEM;
    }
    rc = raw_range_ex(db, cc, &sn, series, type, start, end, skip_summary, NULL, fn, ctx);
    if (cc)
        cc_put(db, cc);
    snapshot_release(&sn);
    return rc;
}

int eng_query_raw_parts(eng *db, part **parts, size_t np, uint32_t series, int64_t start, int64_t end, slot_fn fn,
                        void *ctx)
{
    return query_raw_parts_ex(db, parts, np, series, start, end, false, fn, ctx);
}

int eng_query_raw_parts_nosum(eng *db, part **parts, size_t np, uint32_t series, int64_t start, int64_t end, slot_fn fn,
                              void *ctx)
{
    return query_raw_parts_ex(db, parts, np, series, start, end, true, fn, ctx);
}

/* ------------------------------------------------------------------- lttb */

/* Largest-Triangle-Three-Buckets (Steinarsson 2013) over the known, finite
 * points of one series: point 0 and point n - 1 are kept; points 1 .. n - 2
 * fall into nb = threshold - 2 buckets, bucket b holding [lttb_start(b),
 * lttb_start(b + 1)) as the paper bounds them; from each bucket the point
 * with the largest triangle (previously chosen point, the point, the mean of
 * the next bucket) is kept.
 * The bucket after the last one, whose mean the last choice uses, is
 * [lttb_start(nb), n): the last point, or the last two where nb * every
 * rounds below n - 2.
 *
 * The bucket boundaries need n, so a first pass counts the points: from the
 * granule index where a granule lies inside the range, overlaps no other
 * source and its statistics show no NaN or infinity (its float sum is finite),
 * by streaming the rest. Choosing in bucket b needs the mean of bucket b + 1,
 * known only once that bucket is read. Two exact ways, both on one snapshot:
 *  - buffered: one pass that keeps the points of two buckets (16 bytes each);
 *  - two passes: the means of every bucket first, then the choice while
 *    streaming again, with O(threshold) memory.
 * Buffered is used while two buckets fit in lttb_buffer_bytes; it decodes the
 * range once instead of twice. Both add the coordinates in time order, so they
 * choose the same points. */
size_t lttb_buffer_bytes = 32u << 20;

typedef struct lttb_buf {
    int64_t *ts;
    uint64_t *v; /* slot bits, zero-extended */
    size_t n;
} lttb_buf;

typedef struct lttb_run {
    int type;
    size_t w;
    uint64_t n, nb; /* points, buckets (threshold - 2) */
    double every;   /* (n - 2) / nb, the paper's bucket width */
    bool buffered;
    int pass;       /* two passes: 1 sums the buckets, 2 chooses */
    uint64_t i;     /* index of the next point */
    uint64_t b;     /* bucket of the points being read; nb is the last point */
    uint64_t bend;  /* first point of bucket b + 1 */
    int64_t t0;     /* x is milliseconds since the first point */
    double ax, ay;  /* the point chosen last */
    double sx, sy;  /* sums of bucket b */
    uint64_t cnt;
    lttb_buf cur, nxt; /* buffered: bucket b - 1 (to choose from) and bucket b */
    double *mx, *my;   /* two passes: mean of bucket b at [b - 1], b = 1 .. nb */
    double best;       /* two passes: the choice so far in bucket b */
    int64_t bts;
    uint64_t bv;
    double bx, by;
    int64_t lts;       /* the last point read */
    uint64_t lv;
    int64_t ots[256];  /* chosen points not yet sent */
    uint64_t ov[256];
    uint8_t oslots[256 * 8];
    size_t on;
    slot_fn fn;
    void *ctx;
    int err;
} lttb_run;

/* A point's value as a double; false for nulls, NaN and infinities, which are
 * not points (they have no place on a chart and would poison the means). */
static inline bool lttb_value(int type, uint64_t x, double *y)
{
    switch (type) {
    case TSDB_FLOAT32: {
        float f;
        uint32_t u = (uint32_t)x;
        memcpy(&f, &u, 4);
        *y = f;
        return u != NULL_F32 && isfinite(f);
    }
    case TSDB_FLOAT64: {
        double d;
        memcpy(&d, &x, 8);
        *y = d;
        return x != NULL_F64 && isfinite(d);
    }
    case TSDB_INT64:
    case TSDB_COUNTER: *y = (double)(int64_t)x; return x != (uint64_t)NULL_I64;
    default: *y = (double)x; return x != NULL_BOOL;
    }
}

/* first point of bucket b (b <= nb): floor(b * every) + 1 in doubles, as in the
 * paper's code, ClickHouse and the TimescaleDB toolkit, so that the same
 * points come out. Exact integer division would differ where b * every rounds
 * below an integer (n = 17, threshold 13: bucket 11 starts at 15, not 16). */
static inline uint64_t lttb_start(const lttb_run *r, uint64_t b)
{
    return (uint64_t)floor((double)b * r->every) + 1;
}

static inline double lttb_x(const lttb_run *r, int64_t ts) { return (double)((uint64_t)ts - (uint64_t)r->t0); }

/* the triangle's area, computed as in the paper */
static inline double lttb_area(double ax, double ay, double cx, double cy, double x, double y)
{
    return fabs((ax - cx) * (y - ay) - (ax - x) * (cy - ay)) * 0.5;
}

static int lttb_flush_out(lttb_run *r)
{
    if (!r->on)
        return 0;
    for (size_t k = 0; k < r->on; k++)
        slot_put(r->oslots, r->w, k, r->ov[k]);
    size_t n = r->on;
    r->on = 0;
    if (r->fn(r->ctx, r->ots, r->oslots, n)) {
        r->err = TSDB_ERR_STOPPED;
        return 1;
    }
    return 0;
}

static int lttb_emit(lttb_run *r, int64_t ts, uint64_t v)
{
    r->ots[r->on] = ts;
    r->ov[r->on++] = v;
    return r->on == 256 ? lttb_flush_out(r) : 0;
}

/* buffered: bucket b is complete; choose from bucket b - 1 with its mean */
static int lttb_choose_buffered(lttb_run *r)
{
    if (r->b >= 1) {
        double cx = r->sx / (double)r->cnt, cy = r->sy / (double)r->cnt;
        size_t k = lttb_argmax(r->type, r->cur.ts, r->cur.v, r->cur.n, r->t0, r->ax, r->ay, cx, cy);
        lttb_value(r->type, r->cur.v[k], &r->ay);
        r->ax = lttb_x(r, r->cur.ts[k]);
        if (lttb_emit(r, r->cur.ts[k], r->cur.v[k]))
            return 1;
    }
    lttb_buf t = r->cur;
    r->cur = r->nxt;
    r->nxt = t;
    r->nxt.n = 0;
    return 0;
}

/* bucket b is complete */
static int lttb_finish_bucket(lttb_run *r)
{
    if (r->buffered) {
        if (lttb_choose_buffered(r))
            return 1;
    } else if (r->pass == 1) {
        if (r->b >= 1) {
            r->mx[r->b - 1] = r->sx / (double)r->cnt;
            r->my[r->b - 1] = r->sy / (double)r->cnt;
        }
    } else if (r->b < r->nb) {
        r->ax = r->bx;
        r->ay = r->by;
        if (lttb_emit(r, r->bts, r->bv))
            return 1;
    }
    r->sx = r->sy = 0;
    r->cnt = 0;
    r->best = -1;
    return 0;
}

enum { LTTB_MODE_BUFFERED = 0, LTTB_MODE_PASS1 = 1, LTTB_MODE_PASS2 = 2 };

static inline __attribute__((always_inline)) int lttb_point_mode(lttb_run *r, int64_t ts, uint64_t v, double y,
                                                                 int mode)
{
    uint64_t i = r->i++;
    r->lts = ts;
    r->lv = v;
    if (UNLIKELY(i >= r->n)) {
        r->err = TSDB_ERR_CORRUPT; /* the count disagrees with the rows */
        return 1;
    }
    if (UNLIKELY(i == 0)) {
        r->t0 = ts;
        r->ax = 0;
        r->ay = y;
        r->b = 0;
        r->bend = lttb_start(r, 1);
        r->best = -1;
        return mode == LTTB_MODE_PASS1 ? 0 : lttb_emit(r, ts, v);
    }
    if (UNLIKELY(i == r->bend)) {
        if (lttb_finish_bucket(r))
            return 1;
        r->b++;
        r->bend = r->b < r->nb ? lttb_start(r, r->b + 1) : r->n;
    }
    double x = lttb_x(r, ts);
    if (mode == LTTB_MODE_BUFFERED) {
        r->nxt.ts[r->nxt.n] = ts;
        r->nxt.v[r->nxt.n++] = v;
    } else if (mode == LTTB_MODE_PASS2 && r->b < r->nb) {
        double a = lttb_area(r->ax, r->ay, r->mx[r->b], r->my[r->b], x, y);
        if (a > r->best || r->cnt == 0) { /* the first of equal areas wins */
            r->best = a > r->best ? a : r->best;
            r->bts = ts;
            r->bv = v;
            r->bx = x;
            r->by = y;
        }
    }
    r->sx += x;
    r->sy += y;
    r->cnt++;
    return 0;
}

static inline __attribute__((always_inline)) int lttb_loop(lttb_run *r, const int64_t *ts, const void *v, size_t n,
                                                           int type, int mode)
{
    size_t w = type_width(type);
    for (size_t k = 0; k < n; k++) {
        uint64_t x = slot_get(v, w, k);
        double y;
        if (lttb_value(type, x, &y) && lttb_point_mode(r, ts[k], x, y, mode))
            return 1;
    }
    return 0;
}

static int lttb_cb_mode(lttb_run *r, const int64_t *ts, const void *v, size_t n, int mode)
{
    switch (r->type) {
    case TSDB_FLOAT32: return lttb_loop(r, ts, v, n, TSDB_FLOAT32, mode);
    case TSDB_FLOAT64: return lttb_loop(r, ts, v, n, TSDB_FLOAT64, mode);
    case TSDB_INT64:
    case TSDB_COUNTER: return lttb_loop(r, ts, v, n, TSDB_INT64, mode);
    default:           return lttb_loop(r, ts, v, n, TSDB_BOOL, mode);
    }
}

/* raw rows to lttb_point, without nulls, NaN and infinities; type and mode hoisted outside the row loop */
static int lttb_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    lttb_run *r = arg;
    if (r->buffered)
        return lttb_cb_mode(r, ts, v, n, LTTB_MODE_BUFFERED);
    if (r->pass == 1)
        return lttb_cb_mode(r, ts, v, n, LTTB_MODE_PASS1);
    return lttb_cb_mode(r, ts, v, n, LTTB_MODE_PASS2);
}

/* n <= threshold: every point, in runs straight from the decode buffers */
static int lttb_all_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    lttb_run *r = arg;
    size_t k = 0;
    while (k < n) {
        double y;
        while (k < n && !lttb_value(r->type, slot_get(v, r->w, k), &y))
            k++;
        size_t a = k;
        while (k < n && lttb_value(r->type, slot_get(v, r->w, k), &y))
            k++;
        if (k > a) {
            r->i += k - a;
            if (r->fn(r->ctx, ts + a, (const uint8_t *)v + a * r->w, k - a)) {
                r->err = TSDB_ERR_STOPPED;
                return 1;
            }
        }
    }
    return 0;
}

static inline __attribute__((always_inline)) uint64_t lttb_count_loop(const void *v, size_t n, int type)
{
    size_t w = type_width(type);
    uint64_t cnt = 0;
    for (size_t k = 0; k < n; k++) {
        double y;
        cnt += lttb_value(type, slot_get(v, w, k), &y);
    }
    return cnt;
}

static int lttb_count_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    (void)ts;
    lttb_run *r = arg;
    switch (r->type) {
    case TSDB_FLOAT32: r->n += lttb_count_loop(v, n, TSDB_FLOAT32); break;
    case TSDB_FLOAT64: r->n += lttb_count_loop(v, n, TSDB_FLOAT64); break;
    case TSDB_INT64:
    case TSDB_COUNTER: r->n += lttb_count_loop(v, n, TSDB_INT64); break;
    default:           r->n += lttb_count_loop(v, n, TSDB_BOOL); break;
    }
    return 0;
}

/* The known, finite points in [start, end), as one read of the snapshot would
 * see them: granules alone in their time span count from the index. */
static int lttb_count(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, lttb_run *r, int64_t start,
                      int64_t end, const vfilter *vf)
{
    size_t cap = sn->nmem + 16, nitem = 0;
    item *items = malloc(cap * sizeof *items);
    int rc = items ? 0 : TSDB_ERR_NOMEM;
    for (uint32_t s = 0; rc == 0 && s < sn->np; s++) {
        uint32_t gi, gj;
        snap_find(sn, s, series, start, end, &gi, &gj); /* never granules a tombstone hides: those are in mem */
        for (uint32_t k = gi; k < gj; k++) {
            if (nitem == cap) {
                item *i2 = realloc(items, (cap *= 2) * sizeof *items);
                if (!i2) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                items = i2;
            }
            items[nitem++] = (item){gx_ts_min(sn->parts[s], k), gx_ts_max(sn->parts[s], k), s, k};
        }
    }
    for (size_t m = 0; rc == 0 && m < sn->nmem; m++) {
        const mem_run *mr = &sn->mem[m];
        size_t lo = lower_bound_i64(mr->ts, mr->n, start), hi = lower_bound_i64(mr->ts, mr->n, end);
        if (lo >= hi)
            continue;
        if (nitem == cap) {
            item *i2 = realloc(items, (cap *= 2) * sizeof *items);
            if (!i2) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            items = i2;
        }
        items[nitem++] = (item){mr->ts[lo], mr->ts[hi - 1], (uint32_t)(sn->np + m), GNONE};
    }
    if (rc == 0)
        sort_items(items, nitem);
    ts_mode mode = eng_series_mode(db, series);
    for (size_t a = 0; a < nitem && rc == 0;) {
        size_t b = a + 1;
        int64_t hi = items[a].hi;
        bool multi = false;
        while (b < nitem && items[b].lo <= hi) {
            multi |= items[b].src != items[a].src;
            hi = MAX(hi, items[b].hi);
            b++;
        }
        bool all_stats = !multi || mode == TS_MODE_DUP;
        uint64_t stats_n = 0;
        for (size_t k = a; all_stats && k < b; k++) {
            if (items[k].k == GNONE || items[k].lo < start || items[k].hi >= end) {
                all_stats = false;
                break;
            }
            granule gb;
            gx_load(sn->parts[items[k].src], items[k].k, GW_STAT | (type_is_int(r->type) ? GW_INT : 0), &gb);
            int cl = vf ? vf_class(vf, &gb) : VF_ALL;
            if (cl == VF_NONE)
                continue;
            if (cl == VF_SOME || (!type_is_int(r->type) && !isfinite(gb.fsum))) {
                all_stats = false;
                break;
            }
            stats_n += gb.count - gb.nulls;
        }
        if (all_stats) {
            r->n += stats_n;
        } else {
            /* Count the whole disjoint cluster once via raw_range (avoids double-counting shared boundary timestamps). */
            int64_t lo = MAX(items[a].lo, start);
            int64_t h = MIN(hi, end - 1);
            if (lo <= h)
                rc = raw_range(db, cc, sn, series, r->type, lo, h + 1, vf, lttb_count_cb, r);
        }
        a = b;
    }
    free(items);
    return rc;
}

/* Newest first: the choice runs oldest first (each point depends on the one chosen before it), so the last `cap`
 * chosen points are kept in a ring, grown as they come (never more than were chosen), and sent backwards. */
typedef struct lttb_ring {
    size_t w, cap, alloc, total;
    int err;
    int64_t *ts;
    uint8_t *v;
} lttb_ring;

static int lttb_ring_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    lttb_ring *g = arg;
    for (size_t k = 0; k < n; k++, g->total++) {
        if (g->total < g->cap && g->total == g->alloc) {
            size_t a = MIN(g->cap, MAX(g->alloc * 2, (size_t)1024));
            int64_t *t2 = realloc(g->ts, a * sizeof *t2);
            if (t2)
                g->ts = t2;
            uint8_t *v2 = t2 ? realloc(g->v, a * g->w) : NULL;
            if (!v2) {
                g->err = TSDB_ERR_NOMEM;
                return 1;
            }
            g->v = v2;
            g->alloc = a;
        }
        size_t i = g->total % g->cap;
        g->ts[i] = ts[k];
        memcpy(g->v + i * g->w, (const uint8_t *)v + k * g->w, g->w);
    }
    return 0;
}

static void reverse_slots(int64_t *ts, uint8_t *v, size_t w, size_t n)
{
    for (size_t i = 0, j = n; i + 1 < j; i++, j--) {
        int64_t x = ts[i];
        ts[i] = ts[j - 1];
        ts[j - 1] = x;
        uint8_t tmp[8];
        memcpy(tmp, v + i * w, w);
        memcpy(v + i * w, v + (j - 1) * w, w);
        memcpy(v + (j - 1) * w, tmp, w);
    }
}

/* the ring newest first: [0, head) holds the newest, [head, kept) the older ones */
static int lttb_ring_send(lttb_ring *g, slot_fn fn, void *ctx)
{
    size_t kept = MIN(g->total, g->cap), head = g->total > g->cap ? g->total % g->cap : kept;
    reverse_slots(g->ts, g->v, g->w, head);
    reverse_slots(g->ts + head, g->v + head * g->w, g->w, kept - head);
    if (head && fn(ctx, g->ts, g->v, head))
        return TSDB_ERR_STOPPED;
    if (kept > head && fn(ctx, g->ts + head, g->v + head * g->w, kept - head))
        return TSDB_ERR_STOPPED;
    return 0;
}

/* LTTB's triangle areas at round-to-nearest (fpmode.h); the caller's callback runs in the caller's mode again */
typedef struct {
    slot_fn fn;
    void *ctx;
    fp_mode m;
} lttb_host;

static int lttb_host_fn(void *arg, const int64_t *ts, const void *v, size_t n)
{
    lttb_host *h = arg;
    if (fp_test_mutant != FP_MUT_LTTB) /* planted otherwise: the callback at nearest */
        fp_restore(h->m);
    int rc = h->fn(h->ctx, ts, v, n);
    h->m = fp_nearest(); /* a mode the callback set is the caller's from now on */
    return rc;
}

static __attribute__((noinline)) int query_lttb(eng *db, uint32_t series, int64_t start, int64_t end,
                                                size_t threshold, bool desc, size_t keep, slot_fn fn, void *ctx);

int eng_query_lttb(eng *db, uint32_t series, int64_t start, int64_t end, size_t threshold, bool desc, size_t keep,
                   slot_fn fn, void *ctx)
{
    lttb_host h = {fn, ctx, fp_nearest()};
    int rc = query_lttb(db, series, start, end, threshold, desc, keep, lttb_host_fn, &h);
    fp_restore(h.m);
    return rc;
}

static int query_lttb_summary(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type,
                              const summary_list *sl, int64_t start, int64_t end, int64_t raw_cutoff,
                              int64_t sum_horizon, int64_t sum_iv, size_t threshold, bool desc, size_t keep,
                              const vfilter *vf, slot_fn fn, void *ctx)
{
    size_t w = type_width(type);
    sum_row_vec rv = {.w = w};
    int rc = 0;
    bool phys_mixed = false;
    for (size_t i = 0; i < sl->n; i++) {
        if ((sl->e[i].from_physical && (sum_iv <= 0 || sl->e[i].g.ts_max >= sum_horizon)) ||
            (i > 0 && sl->e[i].g.ts_min <= sl->e[i - 1].g.ts_max)) {
            phys_mixed = true;
            break;
        }
    }
    for (size_t i = 0; rc == 0 && i < sl->n; i++) {
        int64_t pts_ts[4];
        uint8_t pts_v[32];
        size_t pn = summary_lttb_points(type, &sl->e[i].g, start, end, pts_ts, pts_v);
        summary_note_qstats(&sl->e[i], false);
        for (size_t j = 0; rc == 0 && j < pn; j++)
            rc = sum_row_vec_push(&rv, pts_ts[j], slot_get(pts_v, w, j));
    }
    if (rc == 0) {
        int64_t raw_lo = MAX(start, raw_cutoff);
        if (sum_iv > 0 && sum_horizon > raw_lo)
            raw_lo = sum_horizon;
        if (raw_lo < end) {
            rc = sum_stream_non_summary_raw(db, cc, sn, series, type, raw_lo, end, sum_row_vec_cb, &rv);
            if (rc == TSDB_ERR_STOPPED)
                rc = rv.err;
        }
    }
    if (rc == 0 && rv.n > 0 && phys_mixed) {
        sum_tv_pair *ord = malloc(rv.n * sizeof *ord);
        if (!ord) {
            rc = TSDB_ERR_NOMEM;
        } else {
            for (size_t i = 0; i < rv.n; i++)
                ord[i] = (sum_tv_pair){rv.ts[i], slot_get(rv.v, w, i), i};
            qsort(ord, rv.n, sizeof *ord, cmp_sum_tv_pair);
            for (size_t i = 0; i < rv.n; i++) {
                rv.ts[i] = ord[i].ts;
                slot_put(rv.v, w, i, ord[i].slot);
            }
            free(ord);
        }
    }
    if (rc != 0) {
        free(rv.ts);
        free(rv.v);
        return rc;
    }

    if (vf)
        rv.n = vf_rows(vf, rv.ts, rv.v, rv.n, rv.ts, rv.v);
    sum_row_vec pts = {.w = w};
    for (size_t i = 0; rc == 0 && i < rv.n; i++) {
        double y;
        if (lttb_value(type, slot_get(rv.v, w, i), &y))
            rc = sum_row_vec_push(&pts, rv.ts[i], slot_get(rv.v, w, i));
    }
    free(rv.ts);
    free(rv.v);
    if (rc != 0 || pts.n == 0) {
        free(pts.ts);
        free(pts.v);
        if (rc == 0)
            lossy_note_qstats_filter(db, series, start, end, sn->lossy_finer_seq);
        return rc;
    }

    lttb_ring ring = {0};
    lttb_run *r = calloc(1, sizeof *r);
    if (!r) {
        free(pts.ts);
        free(pts.v);
        return TSDB_ERR_NOMEM;
    }
    r->type = type;
    r->w = w;
    r->fn = fn;
    r->ctx = ctx;
    r->n = pts.n;
    if (r->n <= threshold) {
        if (desc) {
            int64_t *ots = malloc(r->n * sizeof *ots);
            uint8_t *ov = malloc(r->n * w);
            if (!ots || !ov) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < r->n; i++) {
                    ots[i] = pts.ts[r->n - 1 - i];
                    slot_put(ov, w, i, slot_get(pts.v, w, r->n - 1 - i));
                }
                if (lttb_all_cb(r, ots, ov, r->n))
                    rc = TSDB_ERR_STOPPED;
            }
            free(ots);
            free(ov);
        } else {
            if (lttb_all_cb(r, pts.ts, pts.v, r->n))
                rc = TSDB_ERR_STOPPED;
        }
    } else {
        if (desc) {
            ring = (lttb_ring){.w = w, .cap = keep ? MIN(keep, threshold) : threshold};
            r->fn = lttb_ring_cb;
            r->ctx = &ring;
        }
        r->nb = threshold - 2;
        r->every = (double)(r->n - 2) / (double)r->nb;
        uint64_t per = (r->n - 2) / r->nb + 2;
        r->buffered = true;
        r->cur.ts = malloc(per * sizeof(int64_t));
        r->cur.v = malloc(per * sizeof(uint64_t));
        r->nxt.ts = malloc(per * sizeof(int64_t));
        r->nxt.v = malloc(per * sizeof(uint64_t));
        if (!r->cur.ts || !r->cur.v || !r->nxt.ts || !r->nxt.v) {
            rc = TSDB_ERR_NOMEM;
        } else {
            if (lttb_cb(r, pts.ts, pts.v, pts.n))
                rc = TSDB_ERR_STOPPED;
            if (rc == 0 && r->i == r->n && !lttb_finish_bucket(r) && !lttb_emit(r, r->lts, r->lv))
                lttb_flush_out(r);
        }
    }
    if (rc == TSDB_ERR_STOPPED || (rc == 0 && r->err))
        rc = r->err ? r->err : TSDB_ERR_STOPPED;
    if (rc == TSDB_ERR_STOPPED && ring.err)
        rc = ring.err;
    if (rc == 0 && r->fn == lttb_ring_cb)
        rc = lttb_ring_send(&ring, fn, ctx);
    if (rc == 0)
        lossy_note_qstats(db, series, start, end, sn->lossy_finer_seq);
    free(ring.ts);
    free(ring.v);
    free(r->cur.ts);
    free(r->cur.v);
    free(r->nxt.ts);
    free(r->nxt.v);
    free(r->mx);
    free(r->my);
    free(r);
    free(pts.ts);
    free(pts.v);
    return rc;
}

static __attribute__((noinline)) int query_lttb(eng *db, uint32_t series, int64_t start, int64_t end,
                                                size_t threshold, bool desc, size_t keep, slot_fn fn, void *ctx)
{
    if (threshold < 3)
        return TSDB_ERR_INVALID;
    int type = eng_series_type(db, series);
    if (type == TSDB_STATE)
        return TSDB_ERR_INVALID;
    vfilter vfb;
    const vfilter *vf = NULL;
    if (type >= 0) {
        int frc = vf_resolve(cur_vfilter, type, &vfb, &vf);
        if (frc)
            return frc;
    }
    int64_t raw_cutoff = eng_cutoff(db, series); /* expired rows are gone at once, merged away or not */
    int64_t sum_iv = 0, sum_horizon = summary_horizon_ms(db, series, eng_now_ms(db), &sum_iv);
    int64_t eff_cutoff, snap_lo, snap_hi;
    summary_expand_bounds(raw_cutoff, sum_horizon, sum_iv, start, end, &eff_cutoff, &snap_lo, &snap_hi);
    if (eff_cutoff >= end || type < 0)
        return 0;
    int64_t clamped_start = MAX(start, raw_cutoff);
    if (sum_iv <= 0 && clamped_start >= end)
        return 0;
    snapshot sn;
    int rc = snapshot_take(db, series, type_width(type), snap_lo, snap_hi, &sn);
    if (rc)
        return rc;
    bool has_parts = snap_has_part_granules(&sn);
    if (!has_parts && sn.nmem == 0) {
        lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
        snapshot_release(&sn);
        return 0;
    }
    codec_ctx *cc = NULL;
    if (has_parts && !(cc = cc_get(db))) {
        snapshot_release(&sn);
        return TSDB_ERR_NOMEM;
    }
    bool may_sum = (sum_iv > 0 && sum_horizon > INT64_MIN && snap_lo < sum_horizon) ||
                   summary_snap_may_have_physical(&sn);
    if (may_sum) {
        summary_list sl;
        rc = summary_list_build(db, cc, series, type, &sn, raw_cutoff, sum_horizon, sum_iv, start, end, true, &sl);
        if (rc == 0 && sl.n > 0) {
            rc = query_lttb_summary(db, cc, &sn, series, type, &sl, start, end, raw_cutoff, sum_horizon, sum_iv,
                                    threshold, desc, keep, vf, fn, ctx);
            summary_list_free(&sl);
            if (cc)
                cc_put(db, cc);
            snapshot_release(&sn);
            return rc;
        }
        summary_list_free(&sl);
        if (rc != 0) {
            if (cc)
                cc_put(db, cc);
            snapshot_release(&sn);
            return rc;
        }
    }
    start = clamped_start;
    if (start >= end) {
        if (cc)
            cc_put(db, cc);
        snapshot_release(&sn);
        return 0;
    }
    lttb_ring ring = {0};
    lttb_run *r = calloc(1, sizeof *r);
    if (!r) {
        rc = TSDB_ERR_NOMEM;
        goto out;
    }
    r->type = type;
    r->w = type_width(type);
    r->fn = fn;
    r->ctx = ctx;
    /* statistics describe one read of the range: the count and the means are extra passes */
    qstats *mine = cur_qstats;
    cur_qstats = NULL;
    rc = lttb_count(db, cc, &sn, series, r, start, end, vf);
    cur_qstats = mine;
    if (rc)
        goto out;
    if (r->n == 0) {
        lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
        goto out;
    }
    if (r->n <= threshold) {
        /* every point: newest first is a backwards read, which stops early with the caller */
        rc = desc ? raw_desc(db, cc, &sn, series, type, start, end, 0, vf, lttb_all_cb, r)
                  : raw_range(db, cc, &sn, series, type, start, end, vf, lttb_all_cb, r);
    } else {
        if (desc) {
            ring = (lttb_ring){.w = r->w, .cap = keep ? MIN(keep, threshold) : threshold};
            r->fn = lttb_ring_cb;
            r->ctx = &ring;
        }
        r->nb = threshold - 2;
        r->every = (double)(r->n - 2) / (double)r->nb;
        /* the largest bucket: floor(e) + 1 points, one more for rounding; bucket nb (the
         * last mean) holds n - lttb_start(nb) <= 2 */
        uint64_t per = (r->n - 2) / r->nb + 2;
        r->buffered = per <= lttb_buffer_bytes / 32;
        if (r->buffered && !qbudget_ok(per * 32)) {
            rc = TSDB_ERR_DEFER; /* a multi-series task ahead of the head: run it at its turn */
            goto out;
        }
        if (r->buffered) {
            r->cur.ts = malloc(per * sizeof(int64_t));
            r->cur.v = malloc(per * sizeof(uint64_t));
            r->nxt.ts = malloc(per * sizeof(int64_t));
            r->nxt.v = malloc(per * sizeof(uint64_t));
            if (!r->cur.ts || !r->cur.v || !r->nxt.ts || !r->nxt.v) {
                rc = TSDB_ERR_NOMEM;
                goto out;
            }
        } else {
            r->mx = malloc(r->nb * sizeof *r->mx);
            r->my = malloc(r->nb * sizeof *r->my);
            if (!r->mx || !r->my) {
                rc = TSDB_ERR_NOMEM;
                goto out;
            }
            r->pass = 1;
            cur_qstats = NULL;
            rc = raw_range(db, cc, &sn, series, type, start, end, vf, lttb_cb, r);
            cur_qstats = mine;
            if (rc == 0 && r->i != r->n)
                rc = TSDB_ERR_CORRUPT; /* no means for the last buckets: send nothing */
            if (rc == 0)
                lttb_finish_bucket(r); /* the mean of the last bucket */
            r->pass = 2;
            r->i = 0;
            r->sx = r->sy = 0;
            r->cnt = 0;
        }
        if (rc == 0)
            rc = raw_range(db, cc, &sn, series, type, start, end, vf, lttb_cb, r);
        if (rc == 0 && r->i == r->n && !lttb_finish_bucket(r) && !lttb_emit(r, r->lts, r->lv))
            lttb_flush_out(r);
    }
    if (rc == TSDB_ERR_STOPPED || (rc == 0 && r->err))
        rc = r->err ? r->err : TSDB_ERR_STOPPED;
    if (rc == 0 && r->i != r->n)
        rc = TSDB_ERR_CORRUPT; /* the granule index promised more points than the parts hold */
    if (rc == TSDB_ERR_STOPPED && ring.err)
        rc = ring.err;
    if (rc == 0 && r->fn == lttb_ring_cb)
        rc = lttb_ring_send(&ring, fn, ctx);
    if (rc == 0) {
        if (r->n > 0)
            lossy_note_qstats(db, series, start, end, sn.lossy_finer_seq);
        else
            lossy_note_qstats_filter(db, series, start, end, sn.lossy_finer_seq);
    }
out:
    free(ring.ts);
    free(ring.v);
    if (r) {
        free(r->cur.ts);
        free(r->cur.v);
        free(r->nxt.ts);
        free(r->nxt.v);
        free(r->mx);
        free(r->my);
        free(r);
    }
    if (cc)
        cc_put(db, cc);
    snapshot_release(&sn);
    return rc;
}

void tsdb_free(void *p) { free(p); }

size_t tsdb_struct_size(int kind)
{
    switch (kind) {
    case TSDB_STRUCT_OPTIONS: return sizeof(tsdb_options);
    case TSDB_STRUCT_VALUES: return sizeof(tsdb_values);
    case TSDB_STRUCT_BUCKET: return sizeof(tsdb_bucket);
    case TSDB_STRUCT_POINTS: return sizeof(tsdb_points);
    case TSDB_STRUCT_GROUP: return sizeof(tsdb_group);
    case TSDB_STRUCT_QUERY_OPTS: return sizeof(tsdb_query_opts);
    case TSDB_STRUCT_QUERY_STATS: return sizeof(tsdb_query_stats);
    case TSDB_STRUCT_STATS: return sizeof(tsdb_stats);
    case TSDB_STRUCT_PART_INFO: return sizeof(tsdb_part_info);
    case TSDB_STRUCT_SPREAD_BUCKET: return sizeof(tsdb_spread_bucket);
    case TSDB_STRUCT_TWA_OPTS: return sizeof(tsdb_twa_opts);
    case TSDB_STRUCT_TWA_BUCKET: return sizeof(tsdb_twa_bucket);
    case TSDB_STRUCT_MULTI_QUERY: return sizeof(tsdb_multi_query);
    case TSDB_STRUCT_SERIES_RESULT: return sizeof(tsdb_series_result);
    case TSDB_STRUCT_MULTI_OPTS: return sizeof(tsdb_multi_opts);
    case TSDB_STRUCT_LATEST: return sizeof(tsdb_latest_result);
    case TSDB_STRUCT_LATEST_OPTS: return sizeof(tsdb_latest_opts);
    case TSDB_STRUCT_VALUE_FILTER: return sizeof(tsdb_value_filter);
    case TSDB_STRUCT_FIRST_LAST_BUCKET: return sizeof(tsdb_first_last_bucket);
    case TSDB_STRUCT_RESAMPLE_OPTS: return sizeof(tsdb_resample_opts);
    case TSDB_STRUCT_FEED_CURSOR: return sizeof(tsdb_feed_cursor);
    case TSDB_STRUCT_FEED_OPTS: return sizeof(tsdb_feed_opts);
    case TSDB_STRUCT_FEED_EVENT: return sizeof(tsdb_feed_event);
    case TSDB_STRUCT_FEED_OPTIONS: return sizeof(tsdb_feed_options);
    case TSDB_STRUCT_FEED_INFO: return sizeof(tsdb_feed_info);
    case TSDB_STRUCT_FEED_SLOT_SPEC: return sizeof(tsdb_feed_slot_spec);
    case TSDB_STRUCT_FEED_SLOT_VOL_INFO: return sizeof(tsdb_feed_slot_vol_info);
    case TSDB_STRUCT_FEED_SLOT_INFO: return sizeof(tsdb_feed_slot_info);
    default: return 0;
    }
}

void tsdb_points_free(tsdb_points *p)
{
    free(p->ts);
    free(p->values);
    memset(p, 0, sizeof *p);
}
