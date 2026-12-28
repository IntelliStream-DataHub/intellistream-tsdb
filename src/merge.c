/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Background merges, modelled on ClickHouse's SimpleMergeSelector.
 *
 * Within a partition, parts are ordered by block number and only contiguous
 * ranges are merged, so a merged part's block range never overlaps another
 * part's. A range is allowed when its parts are balanced enough:
 *
 *     (sum_size + count * fixed_cost) / (max_size + fixed_cost) >= base
 *
 * where base drops from 5 towards 2 as the parts age or the partition fills
 * up, and the best allowed range minimizes (sum + fixed * count) / (count - 1.9).
 *
 * Merging is a k-way merge on (series, ts). Equal keys collapse to the row of
 * the newest source part (highest block number), which is what makes the
 * table behave like a ReplacingMergeTree. When a whole source granule sorts
 * strictly before everything else that remains, it is copied as compressed bytes
 * where one writer would cut its rows the same way: a full one (granule_rows) that
 * crosses no cut (day, or hour cut: HOUR_CUT_MIN), or a shorter one that ends where
 * the writer ends it (an hour cut, a day cut, the series' last row) with nothing of
 * the series before that edge left.
 *
 * Deletes and retention: a source's rows covered by the tombstones of a newer
 * source, or older than their series' retention cutoff, are dropped (a granule
 * that has any is decoded, never copied). The output keeps the union of the
 * sources' tombstones, which still hide older parts of the partition, unless
 * no older part is listed: block numbers only grow, so none can come later. An
 * output with no rows is still written, with no granules, so that it replaces
 * its sources and keeps their wal_seq: WAL replay skips a partition by it.
 *
 * R7 (src/ecskip.h): .ec and settling parts are barriers like damaged ones, and never rewritten alone, by
 * optimize or by the TTL rewrite; a settled partition keeps its expired rows hidden by the queries' clamp.
 */
#include "ecskip.h"
#include "ecapply.h"
#include "summary.h"
#include "busguard.h"
#include "internal.h"
#include "eccold.h"
#include "ecdigest.h"
#include "lossy.h"
#include "marker.h"
#include "ppos.h"
#include "settle.h"
#include "replica.h"

#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <sys/stat.h>
#include <stdlib.h>
#include <unistd.h>

void (*_Atomic sum_leader_test_hook)(struct eng *db, int step);

#define MERGE_BASE 5.0
#define MERGE_FIXED_COST (1u << 20) /* small parts compress well; ClickHouse uses 5 MiB */
#define MIN_SIZE_TO_LOWER_BASE (1u << 20)
#define MAX_SIZE_TO_LOWER_BASE (100ull << 30)
#define MIN_PARTS_TO_LOWER_BASE 10
#define MAX_PARTS_TO_LOWER_BASE 50

int ecskip_mutant;

static double unit(double v, double lo, double hi) { return v <= lo ? 0 : v >= hi ? 1 : (v - lo) / (hi - lo); }
static double lerp(double a, double b, double t) { return a + (b - a) * t; }

static bool merge_allowed(double sum, double max_size, double min_age, double partition_parts, double count)
{
    double size_norm = unit(log1p(sum), log1p(MIN_SIZE_TO_LOWER_BASE), log1p((double)MAX_SIZE_TO_LOWER_BASE));
    double max_age = lerp(3600, 30 * 86400, size_norm);
    double age_norm = unit(min_age, 10, max_age);
    double parts_norm = unit(partition_parts, MIN_PARTS_TO_LOWER_BASE, MAX_PARTS_TO_LOWER_BASE);
    double base = lerp(MERGE_BASE, 2, MIN(1.0, age_norm + parts_norm));
    return (sum + count * MERGE_FIXED_COST) / (max_size + MERGE_FIXED_COST) >= base;
}

static double merge_score(double count, double sum) { return (sum + MERGE_FIXED_COST * count) / (count - 1.9); }

/* A part no merge has written holds blocks encoded at insert speed (CODEC_FAST), and by default without zstd
 * (insert_zstd_level 0). Once its partition is idle, or on tsdb_optimize, it is rewritten alone when it has
 * nothing to merge with, so that every part at rest ends up encoded at CODEC_MERGE and zstd_level. Such a part
 * is never copied granule by granule into a merge (merge_parts): level 0 is how a part says its blocks may lack
 * zstd, so no flag in the part is needed. */
static bool insert_written(const part *p) { return p->level == 0 && p->ng > 0; }

static bool rewrite_alone(const part *p) { return insert_written(p); }

/* Picks the best range over all partitions, or with `solo`, when there is none, one part to rewrite alone.
 * Solo rewrites come last (merge_thread_main): after real merges and after the retention work, so that an
 * expired partition is dropped rather than rewritten and the WAL's removal is made durable without waiting
 * for every part of a bulk load. Caller holds db->lock. The chosen parts are marked merging and referenced. */
static size_t select_merge_locked(eng *db, part **sel, bool solo_ok, bool shrink_only)
{
    time_t now = time(NULL);
    double best = INFINITY;
    size_t best_i = 0, best_n = 0, solo = SIZE_MAX;
    for (size_t a = 0; a < db->nparts;) {
        size_t b = a + 1;
        while (b < db->nparts && db->parts[b]->partition == db->parts[a]->partition)
            b++;
        /* R7: .ec parts are not counted towards the base (db_wait_merges leaves them out for the same reason): they
         * are at rest for good, and a settled key's objects would lower it for every young part above them */
        size_t nparts = 0;
        time_t newest = 0;
        for (size_t i = a; i < b; i++) {
            newest = MAX(newest, db->parts[i]->written);
            nparts += !part_is_ec(db->parts[i]) || ecskip_mutant == ECSKIP_MUT_MERGECOUNTEC;
        }
        if (partition_dropping(db, db->parts[a]->partition)) { /* the drop retires it: start nothing */
            a = b;
            continue;
        }
        bool idle = db->opt.merge_idle_s >= 0 && now - newest >= db->opt.merge_idle_s;
        for (size_t i = a; i < b && solo_ok && !shrink_only && idle && solo == SIZE_MAX; i++)
            if (rewrite_alone(db->parts[i]) && !db->parts[i]->merging && !atomic_load(&db->parts[i]->damaged) &&
                !part_no_rewrite(db->parts[i])) /* R7: an .ec part is at rest already, a settling one is taken */
                solo = i;
        if (nparts >= 2) {
            for (size_t i = a; i < b; i++) {
                double sum = 0, max_size = 0, min_age = INFINITY;
                bool has_tombs = false;
                for (size_t j = i; j < b && j - i < MAX_MERGE_PARTS; j++) {
                    part *p = db->parts[j];
                    /* a damaged part is a barrier (merge_parts would fail on it again, part_checked): the ranges
                     * on either side go on, never one across it, which would let a lower block's row win. So are
                     * an .ec part (no granule bytes in its map) and a settling one (the swap would list its .ec
                     * beside an output that holds the same rows): src/ecskip.h */
                    if (p->merging || atomic_load(&p->damaged) || part_merge_barrier(p))
                        break;
                    if (p->nt > 0)
                        has_tombs = true;
                    double size = (double)p->map_len;
                    if (sum + size > (double)db->opt.max_part_bytes && j > i)
                        break;
                    sum += size;
                    max_size = MAX(max_size, size);
                    min_age = MIN(min_age, (double)(now - p->created));
                    double count = (double)(j - i + 1);
                    if (count < 2)
                        continue;
                    if (shrink_only && !has_tombs)
                        continue; /* E53: at >= young_high_pct, hold merges whose output would not shrink the disk */
                    if (!idle && !merge_allowed(sum, max_size, min_age, (double)nparts, count))
                        continue;
                    double s = merge_score(count, sum);
                    if (s < best) {
                        best = s;
                        best_i = i;
                        best_n = j - i + 1;
                    }
                }
            }
        }
        a = b;
    }
    if (best_n == 0 && solo != SIZE_MAX) { /* nothing to merge: re-encode a part only inserts wrote */
        best_i = solo;
        best_n = 1;
    }
    for (size_t k = 0; k < best_n; k++) {
        sel[k] = db->parts[best_i + k];
        sel[k]->merging = true;
        sel[k]->merge_len_gen = atomic_load(&db->ret_len_gen);
        part_ref(sel[k]);
    }
    return best_n;
}

/* ------------------------------------------------------------- k-way merge */

typedef struct cursor {
    part *p;
    uint32_t gi; /* current granule */
    bool loaded; /* rows of granule gi are decoded into ts/v */
    size_t pos, n;
    int64_t *ts;
    uint8_t *v; /* slots of type */
    int type;   /* of the loaded granule's series */
    ts_mode mode; /* cached timestamp/coalescing mode for c->series */
    tomb_set hide; /* tombstones of newer sources */
    uint32_t series, run_end; /* the series of the run holding gi, which ends before entry run_end (0: unknown) */
    uint32_t cut_series;      /* series whose cutoff is cached in g_cut (UINT32_MAX: none) */
    int64_t g_cut;            /* cached retention cutoff for cut_series (interval-aligned if g_sum_iv > 0) */
    int64_t g_sum_iv;         /* active summary interval_ms for cut_series (0 if none) */
    granule gb;               /* cached GW_TIME + series for current granule gi */
    bool g_filter;            /* cached (g_cut > gb.ts_min || tomb_set_hits) for current granule gi */
} cursor;

static inline bool cur_done(const cursor *c) { return c->gi >= c->p->ng; }

/* The series of granule gi: cursors only move forward, so the run is looked up once per run. */
static inline uint32_t cur_series(cursor *c)
{
    if (c->gi >= c->run_end) {
        const gix *x = &c->p->ix;
        uint32_t r = gix_run_of(x, c->gi);
        c->series = x->rser[r];
        c->run_end = r + 1 < x->nruns ? gix_rstart(x, r + 1) : x->n;
    }
    return c->series;
}

/* Smallest remaining timestamp; for an undecoded granule its first row is gb.ts_min (cached on granule advance). */
static inline int64_t cur_ts(const cursor *c) { return c->loaded ? c->ts[c->pos] : c->gb.ts_min; }

static inline bool key_lt(uint32_t s1, int64_t t1, uint32_t s2, int64_t t2)
{
    return s1 < s2 || (s1 == s2 && t1 < t2);
}

/* Strict total order matching the linear scan: smallest (series, ts), then for TS_MODE_DUP lowest max_block
 * (oldest part first: preserves insertion order), otherwise highest max_block (newest part wins). */
static inline bool cur_before(const cursor *a, const cursor *b)
{
    if (a->series != b->series)
        return a->series < b->series;
    int64_t ta = cur_ts(a), tb = cur_ts(b);
    if (ta != tb)
        return ta < tb;
    if (a->p->max_block != b->p->max_block)
        return a->mode == TS_MODE_DUP ? a->p->max_block < b->p->max_block : a->p->max_block > b->p->max_block;
    return a < b;
}

static inline void cur_heap_sift_down(cursor **h, size_t n, size_t i)
{
    cursor *x = h[i];
    for (;;) {
        size_t l = 2 * i + 1;
        if (l >= n)
            break;
        size_t r = l + 1;
        size_t best = (r < n && cur_before(h[r], h[l])) ? r : l;
        if (!cur_before(h[best], x))
            break;
        h[i] = h[best];
        i = best;
    }
    h[i] = x;
}

static int64_t cut_of_frozen(const ecd_cut *cuts, size_t ncuts, uint32_t series);

static int64_t merge_cutoff_align(eng *db, uint32_t s, int64_t cut, int64_t *iv_out)
{
    int64_t iv = 0;
    if (cut > INT64_MIN && atomic_load_explicit(&db->has_summary, memory_order_acquire)) {
        tsdb_summary_policy pol;
        if (eng_series_summary_get(db, s, &pol) == 0 && pol.summarize_after_ms > 0 && pol.interval_ms > 0) {
            iv = pol.interval_ms;
            cut = summary_iv_start(cut, iv);
        }
    }
    if (iv_out)
        *iv_out = iv;
    return cut;
}

static bool merge_summary_expired(const granule *g, int64_t gcut, int64_t sum_iv)
{
    if (sum_iv > 0) {
        int64_t iv_end = summary_iv_end(g->ts_min, sum_iv);
        int64_t row_end = sat_add(g->ts_max, 1);
        if (row_end > iv_end)
            iv_end = row_end;
        return iv_end <= gcut;
    }
    return gcut > g->ts_max;
}

/* Refreshes the cached granule metadata (GW_TIME, series, cutoff, tombstone hit) once when entering granule gi.
 * Skips fully expired or whole-tombstone-covered summary granules immediately so they never compete on keys or ties. */
static inline void cur_refresh(eng *db, cursor *c, bool ttl, bool reencode, const ecd_cut *cuts, size_t ncuts,
                               int64_t now)
{
    while (!cur_done(c)) {
        uint32_t s = cur_series(c);
        c->mode = eng_series_mode(db, s);
        gx_load(c->p, c->gi, GW_TIME, &c->gb);
        c->gb.tw_flags = (uint32_t)gix_get(&c->p->ix, c->gi, GF_FLAGS);
        c->gb.series = s;
        if (ttl && s != c->cut_series) {
            c->cut_series = s;
            int64_t raw_cut = reencode ? cut_of_frozen(cuts, ncuts, s) : eng_cutoff_at(db, s, now);
            c->g_cut = merge_cutoff_align(db, s, raw_cut, &c->g_sum_iv);
        }
        int64_t gcut = ttl ? c->g_cut : INT64_MIN;
        if (granule_is_summary(&c->gb)) {
            bool expired = merge_summary_expired(&c->gb, gcut, ttl ? c->g_sum_iv : 0);
            if (expired || (c->hide.n && tomb_set_covers(&c->hide, s, c->gb.ts_min, c->gb.ts_max))) {
                c->gi++;
                continue;
            }
        }
        c->g_filter = gcut > c->gb.ts_min || (c->hide.n && tomb_set_hits(&c->hide, s, c->gb.ts_min, c->gb.ts_max));
        return;
    }
}

static int cur_load(eng *db, codec_ctx *cc, cursor *c, bool reencode)
{
    if (granule_is_summary(&c->gb))
        return TSDB_ERR_INVALID;
    if (!c->ts) {
        c->ts = malloc(c->p->grows * sizeof(int64_t));
        c->v = malloc(c->p->grows * sizeof(uint64_t));
        if (!c->ts || !c->v)
            return TSDB_ERR_NOMEM;
    }
    granule gb;
    gx_load(c->p, c->gi, GW_LOC, &gb);
    const granule *g = &gb;
    c->type = series_type(&db->series, c->series);
    if (c->type < 0)
        return TSDB_ERR_CORRUPT; /* a granule of a series the dictionary does not have */
    int rc = granule_read(cc, c->p, g, c->type, c->ts, c->v, c->p->grows, true);
    if (rc) {
        /* R10: an .ec source read through the seam that is DOWN (UNAVAILABLE) or CORRUPT aborts a re-encode without
         * marking the part damaged (a store away is not damage to the part). Ordinary merges and .part sources mark
         * payload damage on CORRUPT as before. */
        if (rc == TSDB_ERR_UNAVAILABLE && reencode && part_is_ec(c->p) && settle_mutant == SETTLE_MUT_MARKUNAVAIL)
            part_mark_payload(db, c->p, "reencode");
        if (rc == TSDB_ERR_CORRUPT && !(reencode && part_is_ec(c->p)))
            part_mark_payload(db, c->p, "merge");
        return rc;
    }
    c->loaded = true;
    c->pos = 0;
    c->n = g->count;
    return 0;
}

/* Drops the cursor's current row (a duplicate key replaced by a newer part). */
static int cur_skip(eng *db, codec_ctx *cc, cursor *c, bool reencode)
{
    int rc;
    if (!c->loaded && (rc = cur_load(db, cc, c, reencode)) != 0)
        return rc;
    if (++c->pos == c->n) {
        c->loaded = false;
        c->gi++;
    }
    return 0;
}

static int64_t cut_of_frozen(const ecd_cut *cuts, size_t ncuts, uint32_t series)
{
    size_t lo = 0, hi = ncuts;
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (cuts[mid].series < series)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < ncuts && cuts[lo].series == series ? cuts[lo].cutoff : INT64_MIN;
}

void (*_Atomic merge_hook)(int at);

typedef struct sum_emit_ctx {
    bool active;
    uint32_t cur_sid;
    int cur_type;
    int64_t sum_iv;
    int64_t sum_horizon;
    int64_t cur_iv_start;
    uint32_t last_sum_sid;
    int64_t last_sum_iv_end;
    summary_acc acc;
} sum_emit_ctx;

static int64_t sat_add64(int64_t a, int64_t b);

static const sum_pol_snap *sum_plan_lookup(const sum_sel_plan *plan, uint32_t sid)
{
    if (!plan || !plan->pols || !plan->npols)
        return NULL;
    size_t lo = 0, hi = plan->npols;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (plan->pols[mid].sid < sid)
            lo = mid + 1;
        else
            hi = mid;
    }
    return (lo < plan->npols && plan->pols[lo].sid == sid) ? &plan->pols[lo] : NULL;
}

static int64_t sum_plan_horizon(const sum_sel_plan *plan, uint32_t sid, int64_t *iv_out)
{
    const sum_pol_snap *sp = sum_plan_lookup(plan, sid);
    if (!sp || sp->after <= 0 || sp->iv <= 0) {
        if (iv_out)
            *iv_out = 0;
        return INT64_MIN;
    }
    if (iv_out)
        *iv_out = sp->iv;
    int64_t raw_hor = sat_add64(plan->now, -sp->after);
    return raw_hor == INT64_MIN ? INT64_MIN : summary_iv_start(raw_hor, sp->iv);
}

static int sum_emit_flush(sum_emit_ctx *se, part_writer *w)
{
    if (!se->active)
        return 0;
    granule sg;
    int rc = 0;
    if (summary_acc_finish(&se->acc, &sg)) {
        sg.series = se->cur_sid;
        rc = pw_add_summary(w, &sg);
        if (rc == 0 && se->sum_iv > 0) {
            se->last_sum_sid = se->cur_sid;
            se->last_sum_iv_end = summary_iv_end(se->cur_iv_start, se->sum_iv);
        }
    }
    se->active = false;
    return rc;
}

static int sum_emit_rows(const sum_sel_plan *plan, sum_emit_ctx *se, part_writer *w, uint32_t sid, int type,
                         const int64_t *ts, const void *v, size_t m)
{
    if (m == 0)
        return 0;
    if (sid != se->cur_sid) {
        int rc = sum_emit_flush(se, w);
        if (rc != 0)
            return rc;
        se->sum_iv = 0;
        se->sum_horizon = sum_plan_horizon(plan, sid, &se->sum_iv);
        se->cur_sid = sid;
        se->cur_type = type;
    }
    /* Reject raw rows arriving after an emitted or copied GT_SUMMARY in the same interval (prevents duplicate summaries). */
    if (sid == se->last_sum_sid && ts[0] < se->last_sum_iv_end)
        return TSDB_ERR_INVALID;
    if (se->sum_iv <= 0 || se->sum_horizon <= INT64_MIN || ts[0] >= se->sum_horizon) {
        int rc = sum_emit_flush(se, w);
        if (rc != 0)
            return rc;
        return pw_add(w, sid, type, ts, v, m);
    }
    size_t wd = type_width(type);
    const uint8_t *vb = v;
    size_t i = 0;
    while (i < m && ts[i] < se->sum_horizon) {
        int64_t ivs = summary_iv_start(ts[i], se->sum_iv);
        if (!se->active || ivs != se->cur_iv_start) {
            int rc = sum_emit_flush(se, w);
            if (rc != 0)
                return rc;
            summary_acc_init(&se->acc, type);
            se->active = true;
            se->cur_iv_start = ivs;
        }
        summary_acc_push(&se->acc, ts[i], slot_get(vb, wd, i));
        i++;
    }
    if (i < m) {
        int rc = sum_emit_flush(se, w);
        if (rc != 0)
            return rc;
        return pw_add(w, sid, type, ts + i, vb + i * wd, m - i);
    }
    return 0;
}

static int merge_parts_ex(eng *db, part **src, size_t k, bool pending, bool reencode, const ecd_cut *cuts,
                          size_t ncuts, bool keep_tombs, const requant_plan *rq, const sum_sel_plan *sum_plan,
                          part **out)
{
    bool sum_rewrite = sum_plan != NULL;
    *out = NULL;
    cursor *cur = calloc(k, sizeof *cur);
    if (!cur)
        return TSDB_ERR_NOMEM;
    uint64_t min_block = UINT64_MAX, max_block = 0;
    uint32_t level = 0;
    for (size_t i = 0; i < k; i++) {
        /* Without pin_index a source's index is read in the mapping, where damage after its open shows. The merge
         * copies granule statistics from it verbatim and takes series and time ranges from it for the rows it
         * decodes, and would write either under the new part's fresh hash: wrong answers for good, which no later
         * check could see. So the index is hashed again first (it is about 0.3% of the part); on a mismatch the
         * merge fails and the part stays, for the next open to refuse. Decoding instead would still trust its run
         * table and offsets. In re-encode mode an .ec source is checked without marking it damaged. */
        bool ok = (reencode && part_is_ec(src[i])) ? (!atomic_load(&src[i]->damaged) && part_index_intact(src[i]))
                                                   : part_checked(db, src[i], "merge");
        if (!ok) {
            free(cur);
            return TSDB_ERR_CORRUPT;
        }
        cur[i].p = src[i];
        min_block = MIN(min_block, src[i]->min_block);
        max_block = MAX(max_block, src[i]->max_block);
        level = MAX(level, src[i]->level);
    }
    if (rq && k == 1) {
        /* Strictly higher max_block ensures out deterministically sorts before and covers src[0] on crash recovery. */
        uint64_t nb;
        int nrc = block_take(db, 1, &nb);
        if (nrc) {
            free(cur);
            return nrc;
        }
        max_block = nb > max_block ? nb : max_block + 1;
    }
    uint64_t wal_seq = 0, fno_lo = 0, fno_hi = 0;
    int64_t written_ms = 0;
    bool tombs = false;
    int64_t min_ts = INT64_MAX;
    for (size_t i = 0; i < k; i++) {
        wal_seq = MAX(wal_seq, src[i]->wal_seq);
        if (src[i]->fno_hi) { /* a source without numbers (0, 0) adds none to the range */
            fno_lo = fno_lo ? MIN(fno_lo, src[i]->fno_lo) : src[i]->fno_lo;
            fno_hi = MAX(fno_hi, src[i]->fno_hi);
        }
        written_ms = MAX(written_ms, src[i]->written_ms);
        tombs |= src[i]->nt > 0;
        min_ts = MIN(min_ts, src[i]->min_ts);
    }
    int64_t now = sum_rewrite ? sum_plan->now : (reencode ? 0 : eng_now_ms(db)); /* one instant for the whole merge */
    bool ttl = rq ? false : (reencode ? (ncuts > 0) : atomic_load(&db->has_retention));
    part_writer w;
    int rc = pw_begin(&w, db, src[0]->partition, wal_seq);
    if (rc) {
        free(cur);
        return rc;
    }
    w.fno_lo = fno_lo, w.fno_hi = fno_hi, w.written_ms = written_ms;
    w.keep_empty = true; /* replaces its sources even when nothing is left */
    w.lf_on = false;     /* a merge keeps every live last-write-wins value: the latest table is not told (L8) */
    w.effort = CODEC_MERGE;
    w.zstd_level = db->opt.zstd_level; /* pw_begin chose the insert level */
    w.empty_ts = min_ts;
    if (tombs) {
        bool older = false; /* a listed part of the partition below the merge: the tombstones still hide it */
        if (reencode) {
            older = keep_tombs;
        } else {
            pthread_mutex_lock(&db->lock);
            for (size_t i = 0; i < db->nparts && !older; i++)
                older = db->parts[i]->partition == src[0]->partition && db->parts[i]->max_block < min_block;
            pthread_mutex_unlock(&db->lock);
        }
        tomb_set keep = {0};
        for (size_t i = 0; i < k && rc == 0; i++) {
            for (size_t j = 0; j < k && rc == 0; j++)
                if (src[j]->min_block > src[i]->max_block)
                    rc = tomb_set_add(&cur[i].hide, src[j]->t, src[j]->nt);
            tomb_set_finish(&cur[i].hide);
            if (older && rc == 0 && !(reencode && settle_mutant == SETTLE_MUT_DROPTOMB))
                rc = tomb_set_add(&keep, src[i]->t, src[i]->nt);
        }
        tomb_set_finish(&keep);
        size_t o = 0;
        for (size_t i = 0; i < keep.n; i++) { /* what retention removes needs no tombstone */
            int64_t cut = reencode ? cut_of_frozen(cuts, ncuts, keep.t[i].series)
                                   : (ttl ? eng_cutoff_at(db, keep.t[i].series, now) : INT64_MIN);
            if (ttl)
                cut = merge_cutoff_align(db, keep.t[i].series, cut, NULL);
            if (keep.t[i].end <= cut)
                continue;
            keep.t[o] = keep.t[i];
            keep.t[o].start = MAX(keep.t[o].start, cut);
            o++;
        }
        if (rc == 0)
            rc = pw_set_tombs(&w, keep.t, o);
        tomb_set_free(&keep);
    }
    int64_t *fts = NULL;
    uint8_t *fv = NULL;
    codec_ctx *cc = cc_get(db);
    uint64_t rows = 0, copied = 0;
    if (!cc)
        rc = TSDB_ERR_NOMEM;

    cursor *heap_buf[128];
    cursor **heap = NULL;
    size_t hn = 0;
    bool use_heap = false;
    sum_emit_ctx sum_ctx = {
        .cur_sid = UINT32_MAX,
        .sum_horizon = INT64_MIN,
        .last_sum_sid = UINT32_MAX,
        .last_sum_iv_end = INT64_MIN,
    };
    if (rc == 0) {
        size_t active = 0;
        for (size_t i = 0; i < k; i++) {
            cur[i].cut_series = UINT32_MAX;
            cur[i].g_cut = INT64_MIN;
            cur[i].g_sum_iv = 0;
            if (!cur_done(&cur[i])) {
                cur_refresh(db, &cur[i], ttl, reencode, cuts, ncuts, now);
                if (!cur_done(&cur[i]))
                    active++;
            }
        }
        use_heap = active > 8;
        if (use_heap) {
            heap = active <= sizeof heap_buf / sizeof heap_buf[0] ? heap_buf : malloc(active * sizeof *heap);
            if (!heap) {
                rc = TSDB_ERR_NOMEM;
            } else {
                for (size_t i = 0; i < k; i++)
                    if (!cur_done(&cur[i]))
                        heap[hn++] = &cur[i];
                for (size_t i = hn / 2; i > 0; i--)
                    cur_heap_sift_down(heap, hn, i - 1);
            }
        }
    }

    while (rc == 0) {
        if (atomic_load_explicit(&db->stop, memory_order_relaxed) || (reencode && ecsettle_stopping(db))) {
            rc = TSDB_ERR_STOPPED;
            break;
        }
        /* the cursor with the smallest key (the newest part on ties), and the
         * next smallest key as a bound; an undecoded granule's key is exact:
         * its first row is (series, ts_min) */
        cursor *c = NULL;
        uint32_t cs = 0, bs = UINT32_MAX;
        int64_t ct = 0, bt = INT64_MAX;
        bool has_bound = false;
        if (use_heap) {
            if (hn == 0)
                break;
            c = heap[0];
            cs = c->series;
            ct = cur_ts(c);
            if (hn > 1) {
                cursor *b = (hn == 2 || cur_before(heap[1], heap[2])) ? heap[1] : heap[2];
                bs = b->series;
                bt = cur_ts(b);
                has_bound = true;
            }
        } else {
            for (size_t i = 0; i < k; i++) {
                if (cur_done(&cur[i]))
                    continue;
                uint32_t s = cur[i].series;
                int64_t t = cur_ts(&cur[i]);
                bool better = !c || key_lt(s, t, cs, ct) ||
                              (s == cs && t == ct &&
                               (cur[i].mode == TS_MODE_DUP ? cur[i].p->max_block < c->p->max_block
                                                           : cur[i].p->max_block > c->p->max_block));
                if (better) {
                    if (c) {
                        bs = cs;
                        bt = ct;
                        has_bound = true;
                    }
                    c = &cur[i];
                    cs = s;
                    ct = t;
                } else if (!has_bound || key_lt(s, t, bs, bt)) {
                    bs = s;
                    bt = t;
                    has_bound = true;
                }
            }
            if (!c)
                break;
        }
        const granule *g = &c->gb;
        int64_t gcut = ttl ? c->g_cut : INT64_MIN;
        bool filter = c->g_filter;
        if (!c->loaded && granule_is_summary(g)) {
            /* Summary granules have no row payload: drop only when fully expired or covered by a whole tombstone;
             * refuse partial tombstones or overlapping rows from another cursor cleanly without marking any part
             * damaged (D2/D3 refine straddling retention cutoffs and refuse writes/partial deletes below horizon). */
            bool full_tomb = c->hide.n && tomb_set_covers(&c->hide, g->series, g->ts_min, g->ts_max);
            bool hit_tomb = c->hide.n && tomb_set_hits(&c->hide, g->series, g->ts_min, g->ts_max);
            bool drop = merge_summary_expired(g, gcut, ttl ? c->g_sum_iv : 0) || full_tomb;
            if (!drop) {
                if (hit_tomb) {
                    rc = TSDB_ERR_INVALID;
                    break;
                }
                bool overlap = has_bound && bs == g->series && bt <= g->ts_max;
                if (!overlap && w.pend_n && w.pend_series == g->series) {
                    bool strict = (g->tw_flags & GT_STRICT_TS) != 0;
                    overlap = strict ? g->ts_min <= w.pend_ts[w.pend_n - 1] : g->ts_min < w.pend_ts[w.pend_n - 1];
                }
                if (!overlap && w.ng && w.idx[w.ng - 1].series == g->series) {
                    bool strict = (g->tw_flags & GT_STRICT_TS) != 0;
                    overlap = strict ? g->ts_min <= w.idx[w.ng - 1].ts_max : g->ts_min < w.idx[w.ng - 1].ts_max;
                }
                if (sum_rewrite && sum_ctx.active && sum_ctx.cur_sid == g->series && sum_ctx.sum_iv > 0 &&
                    summary_iv_end(sum_ctx.cur_iv_start, sum_ctx.sum_iv) > g->ts_min)
                    overlap = true;
                if (overlap) {
                    rc = TSDB_ERR_INVALID;
                    break;
                }
                if (sum_rewrite && (rc = sum_emit_flush(&sum_ctx, &w)) != 0)
                    break;
                if ((rc = pw_copy_granule(&w, c->p, c->gi)) != 0)
                    break;
                if (sum_rewrite) {
                    int64_t siv = 0;
                    (void)sum_plan_horizon(sum_plan, g->series, &siv);
                    int64_t iv_end = siv > 0 ? summary_iv_end(g->ts_min, siv) : sat_add64(g->ts_max, 1);
                    if (sum_ctx.last_sum_sid != g->series || iv_end > sum_ctx.last_sum_iv_end) {
                        sum_ctx.last_sum_sid = g->series;
                        sum_ctx.last_sum_iv_end = iv_end;
                    }
                }
                rows += g->count;
                copied++;
            }
            c->gi++;
            if (!cur_done(c))
                cur_refresh(db, c, ttl, reencode, cuts, ncuts, now);
            if (use_heap) {
                if (cur_done(c)) {
                    heap[0] = heap[--hn];
                    if (hn)
                        cur_heap_sift_down(heap, hn, 0);
                } else {
                    cur_heap_sift_down(heap, hn, 0);
                }
            }
            continue;
        }
        if (!c->loaded) {
            bool before_rest = !has_bound || g->series < bs || (g->series == bs && g->ts_max < bt);
            /* Copied only where one writer given these rows would cut them the same way (pw_copy_fits): a granule
             * across a cut (written before the cut, by another GRANULE_CUT, or by a writer that saw less of the
             * hour) is re-cut. Pending rows of its series go first as a granule of their own: only where the
             * writer would end them, at a day cut or an hour cut. */
            bool day = !w.cut_ms || floor_div(g->ts_min, w.cut_ms) == floor_div(g->ts_max, w.cut_ms);
            bool pend_ok = w.pend_n == 0 || w.pend_series != g->series ||
                           (w.cut_ms && floor_div(w.pend_ts[w.pend_n - 1], w.cut_ms) < floor_div(g->ts_min, w.cut_ms)) ||
                           pw_hcut_before(&w, g->ts_min);
            /* a part no merge has written was encoded at insert speed (CODEC_FAST), maybe without zstd: re-encoded
             * once here, never copied, so that no merged part carries an insert's blocks. An .ec source has no granule
             * bytes in its map: never passed to pw_copy_fits or pw_copy_granule (R10 decodes its rows). */
            bool merged = c->p->level > 0 && !part_is_ec(c->p);
            bool rq_hit = rq && g->series < rq->cap && rq->active[g->series] &&
                          g->ts_min < rq->before_ts[g->series];
            bool sum_hit = false;
            if (sum_rewrite) {
                int64_t siv = 0;
                int64_t shor = sum_plan_horizon(sum_plan, g->series, &siv);
                sum_hit = siv > 0 && shor > INT64_MIN && g->ts_min < shor;
            }
            int fit = 0;
            if (!filter && !rq_hit && !sum_hit && before_rest && day && merged && pend_ok) {
                bool shrt = g->count < w.grows;
                int64_t end, d;
                if ((fit = pw_copy_fits(&w, c->p, c->gi, g, shrt, &end)) < 0) {
                    rc = fit;
                    break;
                }
                if (fit && shrt) {
                    /* a short one ends where the writer ends it: at an hour edge where it cuts, at a day cut, or at
                     * the end of the series' rows; nothing else of the series may come before that, in another
                     * cursor or after it in its own part */
                    if (w.cut_ms && (d = floor_div(g->ts_min, w.cut_ms) + 1) <= INT64_MAX / w.cut_ms)
                        end = MIN(end, d * w.cut_ms);
                    bool open = end == INT64_MAX; /* no edge: only the end of the series' rows ends it */
                    uint32_t nx = c->gi + 1;      /* cur_series set run_end: entries before it are of g's series */
                    fit = !(has_bound && bs == g->series && (open || bt < end)) &&
                          !(nx < c->run_end && (open || gx_ts_min(c->p, nx) < end));
                }
            }
            if (fit) {
                if (sum_rewrite && (rc = sum_emit_flush(&sum_ctx, &w)) != 0)
                    break;
                /* a fault in the copy marked the part: never read its index again (cur_refresh) */
                if ((rc = pw_copy_granule(&w, c->p, c->gi)) != 0)
                    break;
                rows += g->count;
                copied++;
                c->gi++;
                if (!cur_done(c))
                    cur_refresh(db, c, ttl, reencode, cuts, ncuts, now);
                if (use_heap) {
                    if (cur_done(c)) {
                        heap[0] = heap[--hn];
                        if (hn)
                            cur_heap_sift_down(heap, hn, 0);
                    } else {
                        cur_heap_sift_down(heap, hn, 0);
                    }
                }
                continue;
            }
            if ((rc = cur_load(db, cc, c, reencode)) != 0)
                break;
        }
        size_t end = c->n;
        bool tie = false;
        ts_mode cmode = c->mode;
        if (has_bound && g->series == bs) {
            /* rows strictly before the bound are unique to this cursor */
            end = c->pos + lower_bound_i64(c->ts + c->pos, c->n - c->pos, bt);
            if (end == c->pos) {
                if (cmode == TS_MODE_DUP) {
                    /* emit all contiguous rows of this (oldest) cursor at bt in insertion order */
                    end = c->pos + 1;
                    while (end < c->n && c->ts[end] == bt)
                        end++;
                } else {
                    end = c->pos + 1; /* tie at bt: UNIQUE keeps newest, COUNTER sums all live tied cursors */
                    tie = true;
                }
            }
        }
        if (tie && cmode == TS_MODE_COUNTER) {
            /* Coalesce live counter deltas at (cs, bt) across c and all tied cursors. */
            bool any = false;
            uint64_t acc = (uint64_t)NULL_I64;
            bool c_live = bt >= gcut && (!c->hide.n || !tomb_set_hits(&c->hide, cs, bt, bt));
            if (c_live) {
                acc = slot_get(c->v, 8, c->pos);
                any = true;
            }
            c->pos = end;
            if (c->pos == c->n) {
                c->loaded = false;
                c->gi++;
                if (!cur_done(c))
                    cur_refresh(db, c, ttl, reencode, cuts, ncuts, now);
            }
            if (use_heap) {
                if (cur_done(c)) {
                    heap[0] = heap[--hn];
                    if (hn)
                        cur_heap_sift_down(heap, hn, 0);
                } else {
                    cur_heap_sift_down(heap, hn, 0);
                }
                while (rc == 0 && hn > 0) {
                    cursor *d = heap[0];
                    if (d->series != cs || cur_ts(d) != bt)
                        break;
                    if (!d->loaded && (rc = cur_load(db, cc, d, reencode)) != 0)
                        break;
                    int64_t dcut = ttl ? d->g_cut : INT64_MIN;
                    bool d_live = bt >= dcut && (!d->hide.n || !tomb_set_hits(&d->hide, cs, bt, bt));
                    if (d_live) {
                        uint64_t dv = slot_get(d->v, 8, d->pos);
                        acc = any ? counter_slot_add(acc, dv) : dv;
                        any = true;
                    }
                    if (++d->pos == d->n) {
                        d->loaded = false;
                        d->gi++;
                        if (!cur_done(d))
                            cur_refresh(db, d, ttl, reencode, cuts, ncuts, now);
                    }
                    if (cur_done(d)) {
                        heap[0] = heap[--hn];
                        if (hn)
                            cur_heap_sift_down(heap, hn, 0);
                    } else {
                        cur_heap_sift_down(heap, hn, 0);
                    }
                }
            } else {
                for (size_t i = 0; rc == 0 && i < k; i++) {
                    cursor *d = &cur[i];
                    if (d == c || cur_done(d) || d->series != cs || cur_ts(d) != bt)
                        continue;
                    if (!d->loaded && (rc = cur_load(db, cc, d, reencode)) != 0)
                        break;
                    int64_t dcut = ttl ? d->g_cut : INT64_MIN;
                    bool d_live = bt >= dcut && (!d->hide.n || !tomb_set_hits(&d->hide, cs, bt, bt));
                    if (d_live) {
                        uint64_t dv = slot_get(d->v, 8, d->pos);
                        acc = any ? counter_slot_add(acc, dv) : dv;
                        any = true;
                    }
                    if (++d->pos == d->n) {
                        d->loaded = false;
                        d->gi++;
                        if (!cur_done(d))
                            cur_refresh(db, d, ttl, reencode, cuts, ncuts, now);
                    }
                }
            }
            if (rc == 0 && any) {
                rc = sum_rewrite ? sum_emit_rows(sum_plan, &sum_ctx, &w, cs, TSDB_COUNTER, &bt, &acc, 1)
                                 : pw_add(&w, cs, TSDB_COUNTER, &bt, &acc, 1);
                rows++;
            }
            continue;
        }
        bool rq_hit = rq && g->series < rq->cap && rq->active[g->series] &&
                      (c->type == TSDB_FLOAT32 || c->type == TSDB_FLOAT64);
        if (filter || rq_hit) {
            size_t wd = type_width(c->type), m = end - c->pos;
            if (!fts && (!(fts = malloc(MAX_GRANULE_ROWS * sizeof *fts)) || !(fv = malloc(MAX_GRANULE_ROWS * 8)))) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            const int64_t *ts_out = c->ts + c->pos;
            if (filter) {
                memcpy(fts, c->ts + c->pos, m * sizeof *fts);
                memcpy(fv, c->v + c->pos * wd, m * wd);
                m = tomb_set_filter(&c->hide, g->series, gcut, fts, fv, wd, m);
                ts_out = fts;
                if (rq_hit && m) {
                    int64_t bt_lim = rq->before_ts[g->series];
                    size_t qlen = bt_lim == INT64_MAX ? m : lower_bound_i64(fts, m, bt_lim);
                    if (qlen > 0)
                        quant_vals(c->type, fv, fv, qlen, &rq->cfg[g->series]);
                }
            } else {
                int64_t bt_lim = rq->before_ts[g->series];
                size_t qlen = bt_lim == INT64_MAX ? m : lower_bound_i64(ts_out, m, bt_lim);
                if (qlen > 0)
                    quant_vals(c->type, c->v + c->pos * wd, fv, qlen, &rq->cfg[g->series]);
                if (qlen < m)
                    memcpy(fv + qlen * wd, c->v + (c->pos + qlen) * wd, (m - qlen) * wd);
            }
            rc = m ? (sum_rewrite ? sum_emit_rows(sum_plan, &sum_ctx, &w, g->series, c->type, ts_out, fv, m)
                                  : pw_add(&w, g->series, c->type, ts_out, fv, m))
                   : 0;
            rows += m;
        } else {
            rc = sum_rewrite
                     ? sum_emit_rows(sum_plan, &sum_ctx, &w, g->series, c->type, c->ts + c->pos,
                                     c->v + c->pos * type_width(c->type), end - c->pos)
                     : pw_add(&w, g->series, c->type, c->ts + c->pos, c->v + c->pos * type_width(c->type),
                              end - c->pos);
            rows += end - c->pos;
        }
        c->pos = end;
        if (c->pos == c->n) {
            c->loaded = false;
            c->gi++;
            if (!cur_done(c))
                cur_refresh(db, c, ttl, reencode, cuts, ncuts, now);
        }
        if (use_heap) {
            if (cur_done(c)) {
                heap[0] = heap[--hn];
                if (hn)
                    cur_heap_sift_down(heap, hn, 0);
            } else {
                cur_heap_sift_down(heap, hn, 0);
            }
            while (tie && rc == 0 && hn > 0) {
                cursor *d = heap[0];
                if (d->series != bs || cur_ts(d) != bt)
                    break;
                rc = cur_skip(db, cc, d, reencode);
                if (rc)
                    break;
                if (!d->loaded && !cur_done(d))
                    cur_refresh(db, d, ttl, reencode, cuts, ncuts, now);
                if (cur_done(d)) {
                    heap[0] = heap[--hn];
                    if (hn)
                        cur_heap_sift_down(heap, hn, 0);
                } else {
                    cur_heap_sift_down(heap, hn, 0);
                }
            }
        } else {
            for (size_t i = 0; tie && rc == 0 && i < k; i++) {
                if (&cur[i] == c || cur_done(&cur[i]))
                    continue;
                if (cur[i].series == bs && cur_ts(&cur[i]) == bt) {
                    rc = cur_skip(db, cc, &cur[i], reencode);
                    if (rc == 0 && !cur[i].loaded && !cur_done(&cur[i]))
                        cur_refresh(db, &cur[i], ttl, reencode, cuts, ncuts, now);
                }
            }
        }
    }

    if (heap != heap_buf)
        free(heap);
    if (rc == 0 && sum_rewrite)
        rc = sum_emit_flush(&sum_ctx, &w);

    if (cc)
        cc_put(db, cc);
    for (size_t i = 0; i < k; i++) {
        free(cur[i].ts);
        free(cur[i].v);
        tomb_set_free(&cur[i].hide);
    }
    free(cur);
    free(fts);
    free(fv);
    if (rc) {
        pw_abort(&w);
        return rc;
    }
    /* an ec cluster volume (R8, src/ppos.h): the output's position is its newest source's, recorded before it is named
     * (pw_finish) */
    for (size_t i = 0; db->ppos && !pending && i < k; i++) {
        uint64_t pp = 0;
        if ((rc = ppos_of(db, src[i]->name, &pp)) != 0) {
            pw_abort(&w);
            return rc;
        }
        w.ppos = MAX(w.ppos, pp);
    }
    /* On any replica (D4), ecapply_cold() may retire this merge's inputs while the merge is in flight and crash before
     * merge_commit_locked() runs; keep the merged output under its tmp_ name until merge_commit_locked() checks
     * !dropped under db->lock so a crash/restart never resurrects the already-settled/summarized rows beside the new
     * parts (even if the merge started before the first MK_LOSSY summary policy arrived). */
    bool defer_name = !pending && !reencode && (db->rp != NULL || sum_plan != NULL);
    uint64_t out_ppos = w.ppos; /* pw_finish_pending() zeroes w via pw_abort() */
    void (*hook)(int) = atomic_load(&merge_hook);
    if (hook && !reencode)
        hook(0);
    rc = (pending || defer_name) ? pw_finish_pending(&w, min_block, max_block, level + 1, out)
                                 : pw_finish(&w, min_block, max_block, level + 1, out);
    if (rc == 0 && *out && defer_name && db->ppos) {
        if (ppos_test_record)
            ppos_test_record(db, (*out)->name, 1, out_ppos);
        const char *nm = (*out)->name;
        rc = ppos_record(db, &nm, 1, out_ppos);
        if (rc != 0) {
            unlinkat(db->dirfd, (*out)->pending, 0);
            part_unref(*out);
            *out = NULL;
        }
    }
    if (hook && !reencode)
        hook(1);
    if (rc == 0 && *out) {
        time_t written = 0;
        for (size_t i = 0; i < k; i++)
            written = MAX(written, src[i]->written);
        (*out)->written = written; /* a merge is not a write: the partition stays as idle as it was */
    }
    if (rc == 0) {
        atomic_fetch_add(&db->st_merges, 1);
        atomic_fetch_add(&db->st_merged_rows, rows);
        atomic_fetch_add(&db->st_passthrough, copied);
    }
    return rc;
}

int merge_parts(eng *db, part **src, size_t k, part **out)
{
    return merge_parts_ex(db, src, k, false, false, NULL, 0, false, NULL, NULL, out);
}

int merge_parts_reencode(eng *db, part **src, size_t k, const ecd_cut *cuts, size_t ncuts, bool keep_tombs, part **out)
{
    return merge_parts_ex(db, src, k, true, true, cuts, ncuts, keep_tombs, NULL, NULL, out);
}

int merge_parts_requant(eng *db, part **src, size_t k, const requant_plan *rq, part **out)
{
    return merge_parts_ex(db, src, k, false, false, NULL, 0, false, rq, NULL, out);
}

int merge_parts_summary(eng *db, part **src, size_t k, const sum_sel_plan *plan, part **out)
{
    if (!plan)
        return TSDB_ERR_INVALID;
    return merge_parts_ex(db, src, k, false, false, NULL, 0, false, NULL, plan, out);
}

int merge_parts_summary_pending(eng *db, part **src, size_t k, const sum_sel_plan *plan, part **out)
{
    if (!plan)
        return TSDB_ERR_INVALID;
    return merge_parts_ex(db, src, k, true, false, NULL, 0, false, NULL, plan, out);
}

int merge_parts_reencode_summary(eng *db, part **src, size_t k, const ecd_cut *cuts, size_t ncuts, bool keep_tombs,
                                 const sum_sel_plan *plan, part **out)
{
    return merge_parts_ex(db, src, k, true, true, cuts, ncuts, keep_tombs, NULL, plan, out);
}

/* Replaces src with out in the parts list. Caller holds db->lock and still
 * owns one reference to each source part (dropped later by the caller). Returns true when out was listed: only
 * then is the caller's out still a live part (otherwise this dropped the last reference to it). When a deferred
 * rename fails before out becomes visible, *rc_io is set to TSDB_ERR_IO so callers back off / stop instead of looping.
 * When sum_sel_gen != 0 and db->sum_gen changed since selection, the rewrite is aborted cleanly without failing the
 * engine or counting a merge failure (*stale_out = true, *rc_io = 0). */
/* True when any series in plan->pols changed its summary policy since selection. Fast-path avoids taking
 * lossy_rw when the volume's sum_gen has not moved; otherwise compares only the selected key's series so
 * changes to unrelated series never abort an in-flight rewrite. Caller holds db->lock (lossy_rw is a leaf). */
static bool sum_plan_is_stale(eng *db, const sum_sel_plan *plan)
{
    if (!plan)
        return false;
    if (atomic_load_explicit(&db->sum_gen, memory_order_acquire) == plan->gen)
        return false;
    bool stale = false;
    pthread_rwlock_rdlock(&db->lossy_rw);
    for (size_t i = 0; i < plan->npols; i++) {
        uint32_t sid = plan->pols[i].sid;
        int64_t after = 0, iv = 0;
        if (sid < db->lossy.sum_cap) {
            after = db->lossy.sum[sid].summarize_after_ms;
            iv = db->lossy.sum[sid].interval_ms;
        }
        if (after != plan->pols[i].after || iv != plan->pols[i].iv) {
            stale = true;
            break;
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return stale;
}

bool sum_plan_is_stale_pub(eng *db, const sum_sel_plan *plan)
{
    return sum_plan_is_stale(db, plan);
}

static bool merge_commit_locked_ex(eng *db, part **src, size_t k, part *out, int *rc_io, const sum_sel_plan *sum_plan,
                                   bool *stale_out)
{
    int rc = rc_io ? *rc_io : 0;
    bool dropped = false;
    bool sum_stale = sum_plan_is_stale(db, sum_plan);
    /* A limit lengthened since this merge's sources were selected (db->ret_len_gen, bumped under db->lock): the
     * merge may have dropped rows the new limit keeps, and the latest table may name one of them. It lists across the
     * change (design-latest.md 3.5): in a write section of the table, which comes before db->lock, it marks the
     * entries that may name a row it dropped (lt_merge_marks) and lists. The sources are still `merging`, so no
     * drop or other merge takes them while db->lock is let go. */
    bool lengthened = false;
    for (size_t i = 0; i < k; i++)
        lengthened |= src[i]->merge_len_gen != atomic_load(&db->ret_len_gen);
    lt_sec lsec;
    bool in_sec = false;
    if (!sum_stale && lengthened && out && db->lt) {
        pthread_mutex_unlock(&db->lock);
        lt_begin(db, &lsec);
        pthread_mutex_lock(&db->lock);
        in_sec = true;
        if (sum_plan_is_stale(db, sum_plan))
            sum_stale = true;
    }
    if (stale_out)
        *stale_out = sum_stale;
    for (size_t i = 0; i < k; i++) {
        src[i]->merging = false;
        dropped |= src[i]->dropped;
    }
    if (sum_stale && rc_io)
        *rc_io = 0;
    if (!sum_stale && !out && rc != 0 && rc != TSDB_ERR_STOPPED && !dropped) {
        /* a failed merge is no progress, whatever the reason (a full disk, EIO on the output, NOMEM): db_wait_merges
         * counts the time of its partition's merges as idle once one has failed since its wait began */
        db->merge_fail_seq++;
        for (size_t i = 0; i < k; i++)
            src[i]->fail_seq = db->merge_fail_seq;
    }
    bool listed = false;
    if (out && !dropped && !sum_stale && eng_check(db)) {
        part_unref(out); /* failed engine: no renames; the next open sees what a crash here leaves */
    } else if (out && !dropped && !sum_stale) {
        bool named = true;
        if (out->pending) {
            /* Lock order: db->lock > dir_sync_lock > fail_lock. Cluster EC replica merges defer naming until !dropped
             * is verified here; a failed rename before the output is visible fails just this merge (like pw_finish),
             * while a failed directory fsync after naming fails the engine so the next open decides. */
            if (renameat(db->dirfd, out->pending, db->dirfd, out->name) != 0) {
                fprintf(stderr, "tsdb: rename of merged part %s failed: %s\n", out->name, strerror(errno));
                unlinkat(db->dirfd, out->pending, 0);
                db->merge_fail_seq++;
                for (size_t i = 0; i < k; i++)
                    src[i]->fail_seq = db->merge_fail_seq;
                if (rc_io && *rc_io == 0)
                    *rc_io = TSDB_ERR_IO;
                named = false;
            } else {
                part_clear_pending(out);
                if (eng_sync_dir(db, "fsync of the directory after naming a merged part") != 0) {
                    unlinkat(db->dirfd, out->name, 0); /* eng_sync_dir failed the engine; best-effort cleanup, next open decides */
                    if (rc_io && *rc_io == 0)
                        *rc_io = TSDB_ERR_IO;
                    named = false;
                }
            }
        }
        if (named) {
            if (in_sec)
                lt_merge_marks(db, &lsec, src, k);
            db_parts_insert_locked(db, out);
            db_stall_clear_locked(db, out->partition);
            for (size_t i = 0; i < k; i++)
                db_retire_locked(db, src[i]);
            listed = true;
            jr_commit(db, JR_MERGE, out);
        } else {
            part_unref(out);
        }
    } else if (out) {
        /* A source was dropped meanwhile: the merged data must not come back. Neither eng_drop_before nor the
         * retention drop lets this happen (they wait for, or leave, a partition with a merging part), so this is a
         * backstop. For a deferred-name merge output (out->pending != NULL), the output still has its tmp_ name and can
         * simply be unlinked without ever becoming visible across a crash; otherwise it already has its listed name,
         * durable (pw_finish), so it goes by rename and a directory fsync, never by an unlink a power loss can undo. A
         * failed engine names no new file, so there it stays as it is (the next open sees what a crash here leaves, and
         * the sources are retired or listed as the open finds them). */
        if (!eng_check(db)) {
            if (out->pending) {
                unlinkat(db->dirfd, out->pending, 0);
            } else {
                db_retire_unlisted_locked(db, out);
                atomic_store(&out->obsolete, true);
            }
        }
        part_unref(out);
    }
    if (in_sec)
        lt_end(db, &lsec);
    pthread_cond_broadcast(&db->merged_cv);
    return listed;
}

bool merge_commit_locked(eng *db, part **src, size_t k, part *out, int rc)
{
    return merge_commit_locked_ex(db, src, k, out, &rc, NULL, NULL);
}

bool merge_commit_locked_summary(eng *db, part **src, size_t k, part *out, int rc, const sum_sel_plan *plan,
                                 bool *stale_out)
{
    return merge_commit_locked_ex(db, src, k, out, &rc, plan, stale_out);
}

/* ------------------------------------------------------------ retention */

static int64_t sat_add64(int64_t a, int64_t b)
{
    int64_t r;
    return __builtin_add_overflow(a, b, &r) ? (b > 0 ? INT64_MAX : INT64_MIN) : r;
}

struct ttl_arg {
    eng *db;
    const part *p;
    int64_t pend, any, all;
};

static int ttl_walk(void *v)
{
    struct ttl_arg *a = v;
    const part *p = a->p;
    for (uint32_t r = 0; r < p->ix.nruns; r++) { /* a run's earliest row is its first granule's */
        int64_t lim = eng_retention(a->db, p->ix.rser[r]);
        if (lim <= 0) {
            a->all = INT64_MAX;
            continue;
        }
        uint32_t g0 = gix_rstart(&p->ix, r);
        a->any = MIN(a->any, sat_add64(gx_ts_min(p, g0 < p->ng ? g0 : 0), lim));
        a->all = MAX(a->all, sat_add64(a->pend, lim));
    }
    for (uint32_t i = 0; i < p->nt; i++) {
        int64_t lim = eng_retention(a->db, p->t[i].series);
        a->all = MAX(a->all, lim <= 0 ? INT64_MAX : sat_add64(a->pend, lim));
    }
    return 0;
}

/* When some row of p expires (ttl_any) and when all of it, tombstones included, has expired past the end of
 * its partition (ttl_all), in retention "now"; cached per part until a limit changes. Caller holds db->lock.
 * The index and tombstones are read in the mapping (without pin_index) under the guard, and a part whose read
 * faulted (now or before) never expires: the merge thread must not die of it, nor drop what it cannot read. */
void ttl_compute_locked(eng *db, part *p, uint32_t gen)
{
    struct ttl_arg a = {.db = db, .p = p, .any = INT64_MAX, .all = INT64_MIN};
    int64_t lo;
    partition_range(db, p->partition, &lo, &a.pend);
    if (atomic_load(&p->damaged) || bg_run(p, "retention index", ttl_walk, &a) != 0) {
        a.any = INT64_MAX;
        a.all = INT64_MAX;
    }
    p->ttl_any = a.any;
    p->ttl_all = a.all;
    p->ttl_gen = gen;
}

/* Parts [a, b) of one partition looked expired. Without pin_index, ttl_all came from series ids read in the mapping,
 * where damage since the open shows (a run of a series without retention renamed to one with a short limit), and a
 * drop is for good: the files go after obsolete_part_lifetime_s, where no later open can see them. So each part's
 * index is checked first and the decision made again from the checked bytes; a damaged part keeps its partition
 * (part_checked). Hashing every part at every retention change would hold db->lock for a pass over all indexes;
 * only a drop needs it, and a TTL rewrite is checked by merge_parts. Caller holds db->lock. */
static bool partition_expired_checked_locked(eng *db, size_t a, size_t b, uint32_t gen, int64_t now)
{
    int64_t all = INT64_MIN;
    for (size_t i = a; i < b; i++) {
        part *p = db->parts[i];
        if (!p->ng && !p->nt)
            continue;
        if (!part_checked(db, p, "retention"))
            return false;
        ttl_compute_locked(db, p, gen);
        all = MAX(all, p->ttl_all);
    }
    return now >= all;
}

/* Expired partitions and partitions left with nothing but empty parts are retired (*dropped); one part with
 * expired rows is selected for a rewrite. An empty part (a merge's wal_seq anchor) holds its partition only while
 * a WAL segment up to its wal_seq may still be replayed: *sync_wal asks for a directory fsync that makes the
 * removal of such segments durable, after which it can go. Caller holds db->lock. */
size_t ttl_select_locked(eng *db, part **sel, bool *dropped, bool *sync_wal, char drop_intent[64])
{
    *dropped = *sync_wal = false;
    drop_intent[0] = '\0';
    if (db->opt.read_only)
        return 0;
    bool ret = atomic_load_explicit(&db->has_retention, memory_order_relaxed);
    struct timespec mono;
    clock_gettime(CLOCK_MONOTONIC, &mono);
    int64_t mono_ms = (int64_t)mono.tv_sec * 1000 + mono.tv_nsec / 1000000;
    if (db->last_ttl_ms && mono_ms - db->last_ttl_ms < 1000)
        return 0;
    db->last_ttl_ms = mono_ms;
    uint32_t gen = atomic_load(&db->ret_gen);
    int64_t now = ret ? eng_now_ms(db) : 0;
    time_t wall = time(NULL);
    size_t k = 0, ndrop = 0;
    part **drop = NULL; /* the parts of the expired partitions, in list order */
    for (size_t a = 0, b; a < db->nparts; a = b) {
        int64_t all = INT64_MIN;
        bool busy = partition_dropping(db, db->parts[a]->partition); /* a drop retires it: no rewrite, no second drop */
        for (b = a; b < db->nparts && db->parts[b]->partition == db->parts[a]->partition; b++) {
            part *p = db->parts[b];
            busy |= p->merging;
            /* a cluster ec volume (R8): a settle between its gate and its swap has the key pinned, and its MK_COLD names
             * the key's parts; a TTL rewrite or drop of them would retire rows the replicas then settle (r8g-cut).
             * R15 (eng_unsettle): an .ec part with settling set is being unsettled; block TTL drops so a retention drop
             * cannot retire P.ec under a reverse intent and let recovery resurrect the part. */
            busy |= p->settling && (atomic_load(&p->ec) != NULL ||
                                    (db->ec_cluster && eccold_mutant != ECCOLD_MUT_TTLSETTLING));
            if (!p->ng && !p->nt) {
                if (p->wal_seq > db->wal_removed_synced) {
                    all = INT64_MAX;
                    *sync_wal |= p->wal_seq <= db->wal_removed;
                }
                continue;
            }
            if (!ret) {
                all = INT64_MAX;
                continue;
            }
            if (p->ttl_gen != gen)
                ttl_compute_locked(db, p, gen);
            all = MAX(all, p->ttl_all);
        }
        if (busy) /* a merge of it is in flight: its output would be named after the drop (merge_commit_locked) */
            continue;
        if (now >= all && !eng_check(db) && partition_expired_checked_locked(db, a, b, gen, now)) {
            /* every series in the partition has expired past its end, or nothing is left in it: drop it like
             * tsdb_drop_before. Memtable rows of it are hidden by the same cutoffs; flushed later, they go the
             * same way (or, for an empty partition, are newer than what was deleted). R7: .ec and settling parts
             * go like any other (db_retire_locked retires an .ec one with its object), and a settle is not waited
             * for (busy counts merges only): the single-server swap checks its inputs under db->lock in the hold
             * that lists the .ec and its recovery rolls back over retired sources, so a source retired here never
             * comes back (r7-swap items 2-4; drop_settle_locked) */
            /* retired after the loop, the whole partition or none of it (out of memory: next time) */
            part **grown = realloc(drop, (ndrop + (b - a)) * sizeof *drop);
            if (grown) {
                drop = grown;
                for (size_t i = a; i < b; i++)
                    drop[ndrop++] = db->parts[i];
            }
            continue;
        }
        for (size_t i = a; ret && i < b && !k; i++) {
            part *p = db->parts[i];
            /* R7: an .ec or settling part is never rewritten for its expired rows: queries clamp to the cutoff,
             * and the partition goes whole once all of it has expired (above). E53: TTL rewrites shrink the disk,
             * so they still run while disk_full is set. */
            if (p->merging || atomic_load(&p->damaged) || part_no_rewrite(p) || (!p->ng && !p->nt) ||
                now <= p->ttl_any || db->opt.retention_merge_s < 0 || wall - p->created < db->opt.retention_merge_s)
                continue;
            p->merging = true;
            p->merge_len_gen = atomic_load(&db->ret_len_gen);
            part_ref(p);
            sel[k++] = p;
        }
    }
    if (ndrop) {
        /* One drop intent for every partition of this pass, the renames in block order (oldest first) like
         * drop_retire's: newest first, a crash with fsync off (no synced intent) would keep older parts with the
         * newer retired, and their overwritten or deleted rows would come back once retention is lengthened */
        if (drop_test_mutant == DROP_MUT_TTL_REVERSE)
            for (size_t i = 0; i < ndrop / 2; i++) {
                part *t = drop[i];
                drop[i] = drop[ndrop - 1 - i];
                drop[ndrop - 1 - i] = t;
            }
        size_t done = 0;
        /* A failed intent fails just this pass, also on a replicated leader: no DROP marker precedes a retention
         * drop, nothing was promised, and the next pass tries again (fail-stop would depose the leader for a full
         * disk). A failed directory fsync after the intent or the renames is fail-stop, as everywhere. */
        (void)drop_retire_parts_locked(db, drop, ndrop, drop_intent, &done,
                                       drop_test_mutant == DROP_MUT_TTL_FAIL_STOP && drop_marker_logged(db));
        *dropped = done > 0;
        free(drop);
    }
    if (k || *sync_wal)
        db->last_ttl_ms = 0; /* there may be more: look again once this one is done */
    return k;
}

static bool sum_mt_has_below(const memtable *m, uint32_t sid, int64_t iv_end)
{
    if (!m || sid >= m->scap)
        return false;
    const mt_series *s = &m->s[sid];
    if (s->pend > 0)
        return true;
    if (s->n == 0)
        return false;
    if (s->sorted)
        return mt_series_ts(s, 0) < iv_end;
    for (uint32_t i = 0; i < s->n; i++) {
        if (mt_series_ts(s, i) < iv_end)
            return true;
    }
    return false;
}

static bool sum_wtail_contains(const struct cls_wtail *e, uint32_t sid)
{
    if (!e->sorted) {
        for (size_t i = 0; i < e->n; i++) {
            if (e->ids[i] == sid)
                return true;
        }
        return false;
    }
    size_t a = 0, z = e->n;
    while (a < z) {
        size_t mid = a + (z - a) / 2;
        if (e->ids[mid] < sid)
            a = mid + 1;
        else
            z = mid;
    }
    return a < e->n && e->ids[a] == sid;
}

/* True if any active/flushing memtable or replayable WAL segment may hold/replay a row for `sid` with ts < iv_end.
 * Caller holds db->lock. */
static bool sum_series_open_locked(eng *db, uint32_t sid, int64_t iv_end, uint64_t p_max_wal, bool *sync_wal)
{
#ifdef TSDB_TEST_HOOKS
    if (UNLIKELY(lossy_mutant_get() == LOSSY_MUT_SUM_OPEN))
        return false;
#endif
    uint64_t synced = atomic_load(&db->wal_removed_synced);
    uint64_t removed = atomic_load(&db->wal_removed);
    if (eng_jr(db) && !db->rp) {
        /* Cluster leaders retain flushed WAL segments on disk for replica catch-up (repl_retain_s); segments durably
         * recorded in RSTATE.kept and covered by the saved commit floor are never replayed on writer or replica reopen. */
        uint64_t kept = leader_kept_seq(db);
        if (kept > synced)
            synced = kept;
    }
    if (p_max_wal > synced) {
        *sync_wal |= (p_max_wal <= removed);
        return true;
    }
    if (db->wtail_all_seq && db->wtail_all_seq > synced) {
        *sync_wal |= (db->wtail_all_seq <= removed);
        return true;
    }
    for (struct cls_wtail *e = db->wtail; e; e = e->next) {
        if (e->seq <= synced)
            continue;
        if (e->min_ts >= iv_end)
            continue;
        if (sum_wtail_contains(e, sid)) {
            *sync_wal |= (e->seq <= removed);
            return true;
        }
    }
    pthread_mutex_lock(&db->buf_lock);
    bool open = sum_mt_has_below(db->active, sid, iv_end);
    for (size_t i = 0; !open && i < db->nflushing; i++)
        open = sum_mt_has_below(db->flushing[i], sid, iv_end);
    pthread_mutex_unlock(&db->buf_lock);
    return open;
}

struct sum_rser_arg {
    const part *p;
    uint32_t *dst;
    size_t cap;
    size_t n;
};

/* Lock-free and allocation-free inside bg_run: collects run series ids from p's mmap index. */
static int sum_collect_rser(void *v)
{
    struct sum_rser_arg *a = v;
    const part *p = a->p;
    for (uint32_t r = 0; r < p->ix.nruns && a->n < a->cap; r++)
        a->dst[a->n++] = p->ix.rser[r];
    return 0;
}

static int sum_u32_cmp(const void *pa, const void *pb)
{
    uint32_t a = *(const uint32_t *)pa;
    uint32_t b = *(const uint32_t *)pb;
    return (a > b) - (a < b);
}

struct sum_cand {
    uint32_t sid;
    int64_t iv_end;
};

struct sum_scan_arg {
    const sum_pol_snap *pols; /* sorted by sid, compact (only active policies for this key) */
    size_t npols;
    const part *p;
    int64_t now;
    struct sum_cand *cands;
    size_t ncands;
    int64_t part_next_ms;
    int64_t min_gmin;
    int64_t min_hor;
    int64_t min_iv;
    int64_t min_after;
    bool need_rw;
    bool part_hit;
};

static size_t sum_cand_lower_bound(const struct sum_cand *cands, size_t n, uint32_t sid)
{
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (cands[mid].sid < sid)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Lock-free and allocation-free inside bg_run: caller snapshotted sorted policies and sized cands >= ncands + p->ix.nruns. */
static int sum_scan_walk(void *v)
{
    struct sum_scan_arg *a = v;
    const part *p = a->p;
    int64_t part_next = INT64_MAX;
    a->part_hit = false;
    size_t pi = 0;
    for (uint32_t r = 0; r < p->ix.nruns; r++) {
        uint32_t sid = p->ix.rser[r];
        while (pi < a->npols && a->pols[pi].sid < sid)
            pi++;
        if (pi >= a->npols)
            break; /* both rser and pols are sorted by series id */
        if (a->pols[pi].sid != sid)
            continue;
        int64_t after = a->pols[pi].after;
        int64_t sum_iv = a->pols[pi].iv;
        if (after <= 0 || sum_iv <= 0)
            continue;
        int64_t raw_hor = sat_add64(a->now, -after);
        int64_t hor = raw_hor == INT64_MIN ? INT64_MIN : summary_iv_start(raw_hor, sum_iv);
        uint32_t g0 = gix_rstart(&p->ix, r);
        uint32_t g1 = r + 1 < p->ix.nruns ? gix_rstart(&p->ix, r + 1) : p->ng;
        bool hit = false;
        int64_t max_end = INT64_MIN;
        int64_t first_gmin = INT64_MAX;
        for (uint32_t g = g0; g < g1; g++) {
            if (gx_is_summary(p, g))
                continue;
            int64_t gmin = gx_ts_min(p, g);
            if (gmin < first_gmin)
                first_gmin = gmin;
            if (hor <= INT64_MIN || gmin >= hor) {
                int64_t need_now = sat_add64(summary_iv_end(gmin, sum_iv), after);
                if (need_now < part_next)
                    part_next = need_now;
                break; /* granules are in ascending timestamp order */
            }
            int64_t gmax = gx_ts_max(p, g);
            int64_t ce = gmax >= hor ? hor : summary_iv_end(gmax, sum_iv);
            if (ce > hor)
                ce = hor;
            if (ce > max_end)
                max_end = ce;
            hit = true;
        }
        if (!hit)
            continue;
        a->need_rw = true;
        a->part_hit = true;
        if (first_gmin < a->min_gmin)
            a->min_gmin = first_gmin;
        if (hor < a->min_hor)
            a->min_hor = hor;
        if (sum_iv < a->min_iv)
            a->min_iv = sum_iv;
        if (after < a->min_after)
            a->min_after = after;
        size_t idx = (a->ncands > 0 && a->cands[a->ncands - 1].sid < sid)
                         ? a->ncands
                         : sum_cand_lower_bound(a->cands, a->ncands, sid);
        if (idx == a->ncands || a->cands[idx].sid != sid) {
            if (idx < a->ncands)
                memmove(a->cands + idx + 1, a->cands + idx, (a->ncands - idx) * sizeof *a->cands);
            a->cands[idx] = (struct sum_cand){.sid = sid, .iv_end = max_end};
            a->ncands++;
        } else if (max_end > a->cands[idx].iv_end) {
            a->cands[idx].iv_end = max_end;
        }
    }
    a->part_next_ms = part_next;
    return 0;
}

/* Builds a compact per-key summary policy snapshot for pin[0..np) and checks whether any non-GT_SUMMARY granule
 * lies below its series' aligned summary horizon at `now`. Safe with db->lock held or not (lossy_rw is a leaf).
 * When cache_locked is true (caller holds db->lock), skips parts whose (sum_gen, sum_next_ms) cache proves they are
 * not yet due and updates that cache for non-matching parts. */
static int sum_build_plan_for_parts_ex(eng *db, part *const *pin, size_t np, int64_t now, sum_sel_plan *plan_out,
                                       bool *any_elig_out, bool cache_locked)
{
    if (plan_out)
        *plan_out = (sum_sel_plan){0};
    if (any_elig_out)
        *any_elig_out = false;
    if (!np || LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
    uint32_t cur_gen = atomic_load_explicit(&db->sum_gen, memory_order_acquire);
    if (cache_locked) {
        bool any_due = false;
        for (size_t i = 0; i < np; i++) {
            if (pin[i]->sum_gen != cur_gen || now >= pin[i]->sum_next_ms) {
                any_due = true;
                break;
            }
        }
        if (!any_due)
            return 0;
    }
    size_t total_runs = 0;
    for (size_t i = 0; i < np; i++)
        total_runs += pin[i]->ng ? pin[i]->ix.nruns : 0;
    if (total_runs == 0)
        return 0;
    uint32_t *run_sids = malloc(total_runs * sizeof *run_sids);
    if (!run_sids)
        return TSDB_ERR_NOMEM;
    struct sum_rser_arg ra = {.dst = run_sids, .cap = total_runs, .n = 0};
    for (size_t i = 0; i < np; i++) {
        if (!pin[i]->ng)
            continue;
        ra.p = pin[i];
        if (bg_run(pin[i], "summary plan series", sum_collect_rser, &ra) != 0) {
            free(run_sids);
            return TSDB_ERR_IO;
        }
    }
    if (ra.n == 0) {
        free(run_sids);
        return 0;
    }
    if (ra.n > 1)
        qsort(run_sids, ra.n, sizeof *run_sids, sum_u32_cmp);
    size_t nsids = 1;
    for (size_t i = 1; i < ra.n; i++)
        if (run_sids[i] != run_sids[nsids - 1])
            run_sids[nsids++] = run_sids[i];
    sum_pol_snap *pols = malloc(nsids * sizeof *pols);
    if (!pols) {
        free(run_sids);
        return TSDB_ERR_NOMEM;
    }
    size_t npols = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    for (size_t i = 0; i < nsids; i++) {
        uint32_t sid = run_sids[i];
        if (sid < db->lossy.sum_cap) {
            int64_t after = db->lossy.sum[sid].summarize_after_ms;
            int64_t iv = db->lossy.sum[sid].interval_ms;
            if (after > 0 && iv > 0)
                pols[npols++] = (sum_pol_snap){.sid = sid, .after = after, .iv = iv};
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    free(run_sids);
    if (npols == 0) {
        if (cache_locked) {
            for (size_t i = 0; i < np; i++) {
                pin[i]->sum_next_ms = INT64_MAX;
                pin[i]->sum_gen = cur_gen;
            }
        }
        free(pols);
        return 0;
    }
    struct sum_scan_arg sa = {
        .now = now,
        .pols = pols,
        .npols = npols,
        .cands = malloc(total_runs * sizeof *sa.cands),
        .min_gmin = INT64_MAX,
        .min_hor = INT64_MAX,
        .min_iv = INT64_MAX,
        .min_after = INT64_MAX,
    };
    if (!sa.cands) {
        free(pols);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    for (size_t i = 0; i < np; i++) {
        if (!pin[i]->ng)
            continue;
        if (cache_locked && pin[i]->sum_gen == cur_gen && now < pin[i]->sum_next_ms)
            continue;
        sa.p = pin[i];
        if (bg_run(pin[i], "summary plan scan", sum_scan_walk, &sa) != 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        if (cache_locked && !sa.part_hit) {
            pin[i]->sum_next_ms = sa.part_next_ms;
            pin[i]->sum_gen = cur_gen;
        }
    }
    free(sa.cands);
    if (rc != 0 || !sa.need_rw) {
        free(pols);
        return rc;
    }
    if (any_elig_out)
        *any_elig_out = true;
    if (plan_out) {
        plan_out->now = now;
        plan_out->gen = cur_gen;
        plan_out->pols = pols;
        plan_out->npols = npols;
    } else {
        free(pols);
    }
    return 0;
}

int sum_build_plan_for_parts(eng *db, part *const *pin, size_t np, int64_t now, sum_sel_plan *plan_out,
                             bool *any_elig_out)
{
    return sum_build_plan_for_parts_ex(db, pin, np, now, plan_out, any_elig_out, false);
}

int sum_build_plan_for_parts_locked(eng *db, part *const *pin, size_t np, int64_t now, sum_sel_plan *plan_out,
                                    bool *any_elig_out)
{
    return sum_build_plan_for_parts_ex(db, pin, np, now, plan_out, any_elig_out, true);
}

/* Checks whether any candidate interval of parts[0..np) is still open (active/flushing memtable, replayable WAL
 * segment, or unsynced removed WAL segment). Caller holds flush_lock AND db->lock. */
bool sum_key_is_open_locked(eng *db, part *const *parts, size_t np, int64_t now, const sum_sel_plan *plan,
                            bool *sync_wal_out)
{
    if (sync_wal_out)
        *sync_wal_out = false;
    if (!np || !plan || !plan->npols)
        return false;
    size_t total_runs = 0;
    uint64_t max_wal = 0;
    for (size_t i = 0; i < np; i++) {
        total_runs += parts[i]->ng ? parts[i]->ix.nruns : 0;
        if (parts[i]->wal_seq > max_wal)
            max_wal = parts[i]->wal_seq;
    }
    if (!total_runs)
        return false;
    struct sum_scan_arg sa = {
        .now = now,
        .pols = plan->pols,
        .npols = plan->npols,
        .cands = malloc(total_runs * sizeof *sa.cands),
        .min_gmin = INT64_MAX,
        .min_hor = INT64_MAX,
        .min_iv = INT64_MAX,
        .min_after = INT64_MAX,
    };
    if (!sa.cands)
        return true; /* conservative: defer on OOM */
    bool open = false;
    for (size_t i = 0; i < np; i++) {
        if (!parts[i]->ng)
            continue;
        sa.p = parts[i];
        if (bg_run(parts[i], "summary close scan", sum_scan_walk, &sa) != 0) {
            open = true;
            break;
        }
    }
    for (size_t i = 0; !open && i < sa.ncands; i++) {
        bool sw = false;
        if (sum_series_open_locked(db, sa.cands[i].sid, sa.cands[i].iv_end, max_wal, &sw)) {
            open = true;
            if (sync_wal_out)
                *sync_wal_out = sw;
        }
    }
    free(sa.cands);
    return open;
}

/* Physical age rewrite selector alongside ttl_select_locked (docs/design-lossy.md §7.3, D3/D4).
 * When allow_leader is false: standalone volumes only. When allow_leader is true: also selects young-only keys on a
 * replicated leader (eng_jr(db) && !db->rp && !db->leader_open && !lead_deposed); keys with .ec parts go through R10
 * re-encode with summaries in ecpolicy_pick_reencode/eccold_reencode.
 * Caller holds db->flush_lock AND db->lock (lock order: flush_lock > db->lock > buf_lock). */
static size_t summary_select_locked_ex(eng *db, part **sel, bool *sync_wal, sum_sel_plan *plan_out, bool allow_leader)
{
    if (plan_out)
        *plan_out = (sum_sel_plan){0};
    if (db->opt.read_only || db->rp || db->leader_open || eng_check(db))
        return 0;
    if (eng_jr(db) && (!allow_leader || atomic_load(&db->lead_deposed)))
        return 0;
    if (LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
    struct timespec mono;
    clock_gettime(CLOCK_MONOTONIC, &mono);
    int64_t mono_ms = (int64_t)mono.tv_sec * 1000 + mono.tv_nsec / 1000000;
    uint32_t mono_s = (uint32_t)mono.tv_sec;
    if (db->last_sum_ms && mono_ms - db->last_sum_ms < 1000)
        return 0;
    /* Sample now and sum_gen BEFORE checking lw_head so any large write registering its fence afterwards sees now_w >= now. */
    int64_t now = eng_now_ms(db);
    uint32_t cur_gen = atomic_load_explicit(&db->sum_gen, memory_order_acquire);
    /* Defer while any large write is between flush and publish so we never rewrite under an in-flight fence. */
    pthread_mutex_lock(&db->buf_lock);
    bool lw_busy = db->lw_head != NULL;
    pthread_mutex_unlock(&db->buf_lock);
    if (lw_busy)
        return 0;
    db->last_sum_ms = mono_ms;

    size_t k = 0;
    bool asked_sync = false;
    size_t ccap = 0;
    uint32_t *run_sids = NULL;
    size_t run_cap = 0;
    sum_pol_snap *pols = NULL;
    size_t pol_cap = 0;
    struct sum_scan_arg sa = {
        .now = now,
    };

    for (size_t a = 0, b; a < db->nparts && !k; a = b) {
        int64_t pkey = db->parts[a]->partition;
        bool busy = partition_dropping(db, pkey);
        bool all_cached_skip = true;
        bool key_backoff = false;
        uint64_t max_wal = 0;
        size_t total_runs = 0;
        for (b = a; b < db->nparts && db->parts[b]->partition == pkey; b++) {
            part *p = db->parts[b];
            busy |= p->merging || atomic_load(&p->damaged) || part_no_rewrite(p) || p->settling ||
                    atomic_load(&p->ec) != NULL;
            if (p->sum_gen != cur_gen) {
                p->sum_fail_until_s = 0;
                p->sum_fail_shift = 0;
                all_cached_skip = false;
            } else if (p->sum_fail_until_s != 0 && (int32_t)(mono_s - p->sum_fail_until_s) < 0) {
                key_backoff = true;
            } else if (now >= p->sum_next_ms) {
                all_cached_skip = false;
            }
            if (p->wal_seq > max_wal)
                max_wal = p->wal_seq;
            total_runs += p->ix.nruns;
        }
        /* O(1) per-part cache & backoff check BEFORE reading any policy table or allocating buffers. */
        if (busy || key_backoff || all_cached_skip || b - a == 0 || b - a > MAX_MERGE_PARTS)
            continue;
        bool any_ng = false;
        for (size_t i = a; i < b; i++) {
            part *p = db->parts[i];
            if (!p->ng) {
                p->sum_next_ms = INT64_MAX;
                p->sum_gen = cur_gen;
            } else {
                any_ng = true;
            }
        }
        if (!any_ng || total_runs == 0)
            continue;
        if (total_runs > run_cap) {
            size_t nc = total_runs < 16 ? 16 : total_runs;
            uint32_t *x = realloc(run_sids, nc * sizeof *x);
            if (!x)
                break;
            run_sids = x;
            run_cap = nc;
        }
        struct sum_rser_arg ra = {.dst = run_sids, .cap = total_runs, .n = 0};
        bool fault = false;
        for (size_t i = a; i < b; i++) {
            part *p = db->parts[i];
            if (!p->ng)
                continue;
            ra.p = p;
            if (bg_run(p, "summary rewrite series", sum_collect_rser, &ra) != 0) {
                fault = true;
                break;
            }
        }
        if (fault)
            continue;
        if (ra.n == 0) {
            for (size_t i = a; i < b; i++) {
                db->parts[i]->sum_next_ms = INT64_MAX;
                db->parts[i]->sum_gen = cur_gen;
            }
            continue;
        }
        if (ra.n > 1)
            qsort(run_sids, ra.n, sizeof *run_sids, sum_u32_cmp);
        size_t nsids = 1;
        for (size_t i = 1; i < ra.n; i++) {
            if (run_sids[i] != run_sids[nsids - 1])
                run_sids[nsids++] = run_sids[i];
        }
        if (nsids > pol_cap) {
            size_t nc = nsids < 16 ? 16 : nsids;
            sum_pol_snap *x = realloc(pols, nc * sizeof *x);
            if (!x)
                break;
            pols = x;
            pol_cap = nc;
        }
        /* Look up summary policies for ONLY this key's series (lossy_rw is a pure leaf lock). */
        size_t npols = 0;
        pthread_rwlock_rdlock(&db->lossy_rw);
        for (size_t i = 0; i < nsids; i++) {
            uint32_t sid = run_sids[i];
            if (sid < db->lossy.sum_cap) {
                int64_t after = db->lossy.sum[sid].summarize_after_ms;
                int64_t iv = db->lossy.sum[sid].interval_ms;
                if (after > 0 && iv > 0)
                    pols[npols++] = (sum_pol_snap){.sid = sid, .after = after, .iv = iv};
            }
        }
        pthread_rwlock_unlock(&db->lossy_rw);
        if (npols == 0) {
            for (size_t i = a; i < b; i++) {
                db->parts[i]->sum_next_ms = INT64_MAX;
                db->parts[i]->sum_gen = cur_gen;
            }
            continue;
        }
        if (total_runs > ccap) {
            size_t nc = total_runs < 16 ? 16 : total_runs;
            struct sum_cand *x = realloc(sa.cands, nc * sizeof *x);
            if (!x)
                break;
            sa.cands = x;
            ccap = nc;
        }
        sa.pols = pols;
        sa.npols = npols;
        sa.ncands = 0;
        sa.need_rw = false;
        sa.min_gmin = INT64_MAX;
        sa.min_hor = INT64_MAX;
        sa.min_iv = INT64_MAX;
        sa.min_after = INT64_MAX;
        for (size_t i = a; i < b; i++) {
            part *p = db->parts[i];
            if (!p->ng)
                continue;
            sa.p = p;
            if (bg_run(p, "summary rewrite index", sum_scan_walk, &sa) != 0) {
                fault = true;
                break;
            }
            if (!sa.part_hit) {
                p->sum_next_ms = sa.part_next_ms;
                p->sum_gen = cur_gen;
            }
        }
        if (fault)
            continue;
        if (!sa.need_rw)
            continue;
        /* Avoid write amplification on large still-open partitions: rewrite once the whole partition is past
         * horizon, OR once at least MIN(pspan/8, 1 day) (and >= 16*iv for multi-day partitions) is past horizon. */
        int64_t plo = 0, pend = 0;
        partition_range(db, pkey, &plo, &pend);
        if (pend > sa.min_hor) {
            int64_t pspan = (pend != INT64_MAX && pend > plo) ? (pend - plo) : 0;
            int64_t thresh = pspan > 86400000LL ? MAX(16LL * sa.min_iv, MIN(pspan / 8, 86400000LL))
                                                : MIN(pspan / 8, 86400000LL);
            if (sa.min_hor - sa.min_gmin < thresh) {
                int64_t defer_now = sat_add64(sat_add64(sa.min_gmin, thresh), sa.min_after);
                for (size_t i = a; i < b; i++) {
                    db->parts[i]->sum_next_ms = defer_now;
                    db->parts[i]->sum_gen = cur_gen;
                }
                continue;
            }
        }
        bool open = false;
        for (size_t i = 0; i < sa.ncands; i++) {
            bool sw = false;
            if (sum_series_open_locked(db, sa.cands[i].sid, sa.cands[i].iv_end, max_wal, &sw)) {
                open = true;
                asked_sync |= sw;
                break;
            }
        }
        if (open)
            continue;
        for (size_t i = a; i < b; i++) {
            part *p = db->parts[i];
            p->merging = true;
            p->merge_len_gen = atomic_load(&db->ret_len_gen);
            part_ref(p);
            sel[k++] = p;
        }
        if (plan_out) {
            plan_out->now = now;
            plan_out->gen = cur_gen;
            plan_out->pols = pols;
            plan_out->npols = npols;
            pols = NULL;
            pol_cap = 0;
        }
    }
    free(sa.cands);
    free(run_sids);
    free(pols);
    if (asked_sync)
        *sync_wal = true;
    if (k || asked_sync)
        db->last_sum_ms = 0;
    return k;
}

size_t summary_select_locked(eng *db, part **sel, bool *sync_wal, sum_sel_plan *plan_out)
{
    return summary_select_locked_ex(db, sel, sync_wal, plan_out, false);
}

/* ---- D4: leader-made summary rewrite (non-EC replicated volumes & cluster EC young-only keys) ---- */

static inline void sl_sn_add(size_t *len, size_t cap, int r)
{
    if (r > 0 && *len < cap)
        *len += (size_t)r < cap - *len ? (size_t)r : cap - *len - 1;
}

static int sl_fence_make(lw_fence *f, int64_t lo, int64_t hi)
{
    memset(f, 0, sizeof *f);
    int64_t *r = malloc(2 * LW_BUCKETS * sizeof *r);
    if (!r)
        return TSDB_ERR_NOMEM;
    for (size_t b = 0; b < LW_BUCKETS; b++) {
        r[2 * b] = lo;
        r[2 * b + 1] = hi;
    }
    f->nb = LW_BUCKETS;
    f->r = r;
    f->r_heap = true;
    f->lo = lo;
    f->hi = hi;
    return 0;
}

static bool sl_mt_may_hold(eng *db, int64_t lo, int64_t hi)
{
    pthread_mutex_lock(&db->lock);
    pthread_mutex_lock(&db->buf_lock);
    const memtable *a = db->active;
    bool any = db->nflushing > 0 || (a && a->rows > 0 && a->min_ts <= hi && a->max_ts >= lo);
    pthread_mutex_unlock(&db->buf_lock);
    pthread_mutex_unlock(&db->lock);
    return any;
}

static uint64_t sl_log_end(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    uint64_t e = db->fno_next - 1;
    pthread_mutex_unlock(&db->buf_lock);
    return e;
}

static int sl_intent_write(eng *db, const char *intent, const part *out, part *const *own, size_t nown)
{
    size_t cap = 64 + 16 + strlen(out->pending) + strlen(out->name);
    for (size_t i = 0; i < nown; i++)
        cap += 16 + 2 * strlen(own[i]->name);
    char *buf = malloc(cap);
    if (!buf)
        return TSDB_ERR_NOMEM;
    size_t len = 0;
    sl_sn_add(&len, cap, snprintf(buf + len, cap - len, INTENT_V5_HEAD "%zu\n", 1 + nown));
    sl_sn_add(&len, cap, snprintf(buf + len, cap - len, "Y %s %s\n", out->pending, out->name));
    for (size_t i = 0; i < nown; i++)
        sl_sn_add(&len, cap, snprintf(buf + len, cap - len, "R %s retired_%s\n", own[i]->name, own[i]->name));
    sl_sn_add(&len, cap, snprintf(buf + len, cap - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0)));
    int fd = openat(db->dirfd, intent, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    int rc = fd < 0 || write_full(fd, buf, len) != 0 || (db->opt.fsync && tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
    if (fd >= 0 && close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    free(buf);
    if (rc)
        unlinkat(db->dirfd, intent, 0);
    return rc;
}

static void sl_hook(eng *db, int step)
{
    void (*h)(eng *, int) = atomic_load(&sum_leader_test_hook);
    if (h)
        h(db, step);
}

static void sl_unpin(eng *db, part **arr, size_t n)
{
    if (!n)
        return;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < n; i++) {
        if (!arr[i])
            continue;
        arr[i]->merging = false;
        arr[i]->settling = false;
    }
    pthread_cond_broadcast(&db->merged_cv);
    pthread_mutex_unlock(&db->lock);
    for (size_t i = 0; i < n; i++)
        if (arr[i])
            part_unref(arr[i]);
}

static void sum_backoff_locked(part **sel, size_t nsel, uint32_t gen)
{
    if (!nsel)
        return;
    struct timespec fmono;
    clock_gettime(CLOCK_MONOTONIC, &fmono);
    uint8_t sh = 0;
    for (size_t i = 0; i < nsel; i++) {
        if (sel[i]->sum_fail_shift > sh)
            sh = sel[i]->sum_fail_shift;
    }
    uint32_t delay_s = 30u << (sh > 5u ? 5u : sh);
    uint32_t until = (uint32_t)fmono.tv_sec + delay_s;
    until = until ? until : 1u;
    uint8_t next_sh = sh < 5u ? (uint8_t)(sh + 1u) : 5u;
    for (size_t i = 0; i < nsel; i++) {
        sel[i]->sum_gen = gen;
        sel[i]->sum_fail_until_s = until;
        sel[i]->sum_fail_shift = next_sh;
    }
}

struct bg_xxh_arg {
    const part *p;
    uint64_t h;
};

static int bg_xxh_cb(void *v)
{
    struct bg_xxh_arg *a = v;
    a->h = xxh64(a->p->map, a->p->map_len, 0);
    return 0;
}

static int bg_xxh64(const part *p, uint64_t *out)
{
    struct bg_xxh_arg a = {.p = p, .h = 0};
    int rc = bg_run(p, "summary xxh64", bg_xxh_cb, &a);
    if (rc == 0)
        *out = a.h;
    return rc;
}

/* Executes a leader-made summary rewrite for `key`. If premerged != NULL, caller already built the pending summary
 * part outside jr_serial and owns sel[0..nsel) (marked merging=true). If premerged == NULL (direct call from
 * eng_summary_rewrite_leader), snapshots the key's parts and builds the pending summary part BEFORE entering the gate.
 * Always switches merging -> settling BEFORE lw_enter / jr_serial so eng_drop_before can never deadlock on us.
 * Always takes ownership of sel[0..nsel) and premerged (unless caller sets apply_backoff and passes backoff_out).
 * Lock order: jr_serial (lw_enter) > flush_lock > publish_lock > latest_rw > db->lock > buf_lock > lossy_rw. */
static int sum_leader_rewrite(eng *db, int64_t key, part **sel_in, size_t nsel_in, const sum_sel_plan *plan_in,
                              part *premerged, bool want_backoff)
{
    part **sel = sel_in;
    size_t nsel = nsel_in;
    part **own_sel = NULL;
    sum_sel_plan own_plan = {0};
    const sum_sel_plan *plan = plan_in;
    part *out = premerged;
    lw_fence f;
    memset(&f, 0, sizeof f);
    bool gated = false;
    bool swapped = false;
    bool indet = false;
    int rc = 0;

    if (!eng_jr(db) || db->rp || db->leader_open || atomic_load(&db->lead_deposed)) {
        rc = TSDB_ERR_STOPPED;
        goto out;
    }
    if ((rc = eng_leader_admits(db)) != 0)
        goto out;

    /* Direct entry (eng_summary_rewrite_leader): snapshot current parts and build pending summary part OUTSIDE gate. */
    if (!sel && !nsel) {
        pthread_mutex_lock(&db->flush_lock);
        cls_wtail_sort_listed(db);
        pthread_mutex_lock(&db->lock);
        if (eng_check(db) || atomic_load(&db->lead_deposed) || partition_dropping(db, key)) {
            rc = TSDB_ERR_STOPPED;
        } else {
            size_t cnt = 0;
            bool bad = false;
            for (size_t i = 0; i < db->nparts; i++) {
                part *p = db->parts[i];
                if (p->partition != key)
                    continue;
                cnt++;
                if (p->merging || p->settling || atomic_load(&p->damaged) || part_no_rewrite(p) ||
                    atomic_load(&p->ec) != NULL)
                    bad = true;
            }
            if (bad || cnt == 0 || cnt > MAX_MERGE_PARTS) {
                rc = bad ? TSDB_ERR_STOPPED : TSDB_ERR_NOTFOUND;
            } else {
                own_sel = calloc(cnt, sizeof *own_sel);
                if (!own_sel) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    for (size_t i = 0; i < db->nparts; i++) {
                        part *p = db->parts[i];
                        if (p->partition != key)
                            continue;
                        p->merging = true;
                        p->merge_len_gen = atomic_load(&db->ret_len_gen);
                        part_ref(p);
                        own_sel[nsel++] = p;
                    }
                    sel = own_sel;
                    int64_t now = eng_now_ms(db);
                    bool any_elig = false;
                    rc = sum_build_plan_for_parts_locked(db, sel, nsel, now, &own_plan, &any_elig);
                    if (rc == 0 && !any_elig)
                        rc = TSDB_ERR_NOTFOUND;
                    else if (rc == 0) {
                        bool sw = false;
                        if (sum_key_is_open_locked(db, sel, nsel, now, &own_plan, &sw))
                            rc = TSDB_ERR_STOPPED;
                        else
                            plan = &own_plan;
                    }
                }
            }
        }
        pthread_mutex_unlock(&db->lock);
        pthread_mutex_unlock(&db->flush_lock);
        if (rc != 0)
            goto out;
    }

    if (!out) {
        rc = merge_parts_summary_pending(db, sel, nsel, plan, &out);
        if (rc != 0 || !out || out->ng == 0) {
            if (rc == 0)
                rc = TSDB_ERR_NOTFOUND;
            goto out;
        }
    }
    if (sum_plan_is_stale_pub(db, plan)) {
        rc = TSDB_ERR_STOPPED;
        goto out;
    }

    /* Switch merging -> settling BEFORE lw_enter / jr_serial so eng_drop_before never deadlocks. */
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < nsel; i++) {
        sel[i]->merging = false;
        sel[i]->settling = true;
    }
    pthread_cond_broadcast(&db->merged_cv);
    pthread_mutex_unlock(&db->lock);

    int64_t plo = 0, phi = 0;
    partition_range(db, key, &plo, &phi);
    int64_t hi = phi == INT64_MAX ? INT64_MAX : phi - 1;
    if ((rc = sl_fence_make(&f, plo, hi)) != 0)
        goto out;
    bool pending = lw_enter(db, &f);
    gated = true;
    uint64_t cut_l = sl_log_end(db);
    if (pending && sl_mt_may_hold(db, plo, hi)) {
        if ((rc = mt_flush(db)) != 0)
            goto out;
    }
    pthread_mutex_lock(&db->lock);
    uint64_t cut_f = db->wal_flushed;
    pthread_mutex_unlock(&db->lock);
    if ((rc = eng_leader_wait(db, cut_l, false)) != 0)
        goto out;
    uint64_t cut_z = sl_log_end(db);

    /* Under flush_lock > db->lock, verify no new parts/writes arrived in `key`, nothing was dropped, and the plan is
     * still valid and closed. If the key's part set changed while we built `out`, abort cleanly and retry later. */
    pthread_mutex_lock(&db->flush_lock);
    cls_wtail_sort_listed(db);
    pthread_mutex_lock(&db->lock);
    if (eng_check(db) || atomic_load(&db->lead_deposed) || partition_dropping(db, key)) {
        rc = TSDB_ERR_STOPPED;
    } else if (sum_plan_is_stale(db, plan)) {
        rc = TSDB_ERR_STOPPED;
    } else {
        uint64_t cur_ret_len = atomic_load(&db->ret_len_gen);
        bool ret_lengthened = false;
        for (size_t j = 0; j < nsel; j++)
            ret_lengthened |= sel[j]->merge_len_gen != cur_ret_len;
        size_t cnt = 0, matched = 0;
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            if (p->partition != key)
                continue;
            cnt++;
            for (size_t j = 0; j < nsel; j++) {
                if (sel[j] == p && !p->dropped) {
                    matched++;
                    break;
                }
            }
        }
        if (ret_lengthened || cnt != nsel || matched != nsel) {
            rc = TSDB_ERR_STOPPED;
        } else {
            bool sw = false;
            if (sum_key_is_open_locked(db, sel, nsel, plan->now, plan, &sw))
                rc = TSDB_ERR_STOPPED;
        }
    }
    pthread_mutex_unlock(&db->lock);
    pthread_mutex_unlock(&db->flush_lock);
    if (rc != 0)
        goto out;

    uint64_t out_xxh = 0;
    if ((rc = bg_xxh64(out, &out_xxh)) != 0)
        goto out;
    mk_file mf = {
        .name = out->name,
        .name_len = (uint32_t)strlen(out->name),
        .size = out->map_len,
        .xxh64 = out_xxh,
        .header_check = out->index_hash,
        .kind = MK_FILE_Y,
    };
    size_t flen = mk_file_size(&mf);
    uint8_t *fbuf = malloc(flen);
    if (!fbuf) {
        rc = TSDB_ERR_NOMEM;
        goto out;
    }
    (void)mk_file_put(fbuf, &mf);
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_COLD;
    m.flags = MK_COLD_SUMMARY;
    m.span = 1;
    m.u.cold.z = cut_z;
    m.u.cold.flush_through = cut_f;
    m.u.cold.stripe_version = 0;
    m.u.cold.key = key;
    m.u.cold.nobjs = 0;
    m.u.cold.nretired = 0;
    m.u.cold.nfiles = 1;
    m.u.cold.files = fbuf;
    m.u.cold.files_len = flen;
    const char *src1[1] = {out->pending};

    sl_hook(db, SUM_LDR_PRE_MARKER);
    bool hold_armed = false;
    pthread_mutex_lock(&db->lock);
    if (atomic_load_explicit(&db->unsettle_hold_pos, memory_order_acquire) != 0) {
        rc = TSDB_ERR_STOPPED;
    } else {
        pthread_mutex_lock(&db->buf_lock);
        uint64_t hold_pos = db->fno_next ? db->fno_next : 1;
        pthread_mutex_unlock(&db->buf_lock);
        atomic_store_explicit(&db->unsettle_hold_pos, hold_pos, memory_order_release);
        hold_armed = true;
    }
    pthread_mutex_unlock(&db->lock);
    if (rc != 0) {
        free(fbuf);
        goto out;
    }
    uint64_t pos = 0, appended_fno = 0;
    rc = jr_cold_ex(db, &m, src1, 1, &pos, &appended_fno);
    free(fbuf);
    if (rc != 0) {
        /* Release hold ONLY if the marker never entered WAL (appended_fno == 0). If it entered WAL (e.g.
         * deposed between append and commit -> TSDB_ERR_INDETERMINATE), leave armed so REPL.floor and
         * snap_make stay clamped below appended_fno until close/reopen. */
        if (appended_fno == 0 && hold_armed) {
            atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            hold_armed = false;
        }
        /* If deposed (INDETERMINATE), do NOT unlink out->pending or swap; next leader's log decides. */
        if (rc == TSDB_ERR_INDETERMINATE)
            indet = true;
        goto out;
    }
    sl_hook(db, SUM_LDR_POST_MARKER);

    /* Committed at `pos`: atomically swap on the leader under publish_lock > latest_rw > db->lock. */
    pthread_mutex_lock(&db->publish_lock);
    size_t pre_listed = 0;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        pre_listed += db->parts[i]->partition == key;
    pthread_mutex_unlock(&db->lock);
    if (pre_listed == 0) {
        /* Dropped between gate check and swap: do not resurrect the key; mark the marker committed. */
        (void)jr_cold_commit(db, pos);
        if (hold_armed) {
            atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            hold_armed = false;
        }
        pthread_mutex_unlock(&db->publish_lock);
        rc = 0;
        goto out;
    }
    if (db->ppos) {
        const char *nm = out->name;
        rc = ppos_record(db, &nm, 1, cut_z ? cut_z : PPOS_UNKNOWN);
    }
    if (rc == 0)
        rc = jr_cold_precommit(db, pos, key);
    if (rc != 0) {
        pthread_mutex_unlock(&db->publish_lock);
        if (!eng_check(db))
            eng_fail(db, "a leader summary swap failed before its intent", EIO);
        goto out;
    }

    char intent[64];
    snprintf(intent, sizeof intent, "txn_%d_%u.intent", (int)getpid(), atomic_fetch_add(&db->tmp_counter, 1));
    bool renamed = false;
    bool key_dropped = false;
    lt_sec lsec;
    lt_begin(db, &lsec);
    pthread_mutex_lock(&db->lock);
    rc = eng_check(db) ? TSDB_ERR_IO : 0;
    if (rc == 0) {
        size_t listed = 0, matched = 0;
        for (size_t i = 0; i < db->nparts; i++) {
            part *p = db->parts[i];
            if (p->partition != key)
                continue;
            listed++;
            for (size_t j = 0; j < nsel; j++) {
                if (sel[j] == p && !p->dropped) {
                    matched++;
                    break;
                }
            }
        }
        if (listed == 0)
            key_dropped = true;
        else if (listed != nsel || matched != nsel)
            rc = TSDB_ERR_IO;
    }
    if (rc == 0 && !key_dropped)
        rc = sl_intent_write(db, intent, out, sel, nsel);
    if (rc == 0 && !key_dropped && eng_sync_dir(db, "fsync of the directory after writing a leader summary intent") != 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && !key_dropped) {
        renamed = true;
        if (renameat(db->dirfd, out->pending, db->dirfd, out->name) != 0) {
            eng_fail(db, "rename of a leader summary part", errno);
            renamed = false;
            rc = TSDB_ERR_IO;
        }
        if (renamed)
            sl_hook(db, SUM_LDR_MID_INTENT);
        for (size_t i = 0; renamed && i < nsel; i++) {
            char rt[160];
            snprintf(rt, sizeof rt, "retired_%s", sel[i]->name);
            if (renameat(db->dirfd, sel[i]->name, db->dirfd, rt) != 0) {
                eng_fail(db, "rename of a leader summary old part", errno);
                renamed = false;
                rc = TSDB_ERR_IO;
            }
        }
    }
    if (renamed) {
        /* sel[i] already holds 2 refs (db->parts list + sel selection): drop list membership without an extra ref,
         * and mark retired+obsolete (or graveyard) under db->lock so out:'s part_unref frees it and unlinks retired_. */
        ecapply_summary_retire(db, sel, nsel);
        for (size_t i = 0; i < nsel; i++) {
            sel[i]->dropped = true;
            sel[i]->merging = false;
            sel[i]->settling = false;
            db_parts_remove_locked(db, sel[i]);
        }
        part_clear_pending(out);
        db_parts_insert_locked(db, out);
        out = NULL; /* ref transferred to db->parts */
        pthread_cond_broadcast(&db->merged_cv);
        swapped = true;
    }
    pthread_mutex_unlock(&db->lock);
    lt_end(db, &lsec);
    if (renamed) {
        if ((rc = eng_sync_dir(db, "fsync of the directory after a leader summary swap")) == 0 &&
            unlinkat(db->dirfd, intent, 0) != 0)
            fprintf(stderr, "tsdb: unlink of leader summary intent %s: %s (the next open rolls it forward)\n", intent,
                    strerror(errno));
        if (rc == 0) {
            (void)jr_cold_commit(db, pos);
            if (hold_armed) {
                atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
                hold_armed = false;
            }
        }
    } else if (key_dropped) {
        (void)jr_cold_commit(db, pos);
        if (hold_armed) {
            atomic_store_explicit(&db->unsettle_hold_pos, 0, memory_order_release);
            hold_armed = false;
        }
    } else if (!eng_check(db)) {
        eng_fail(db, "a leader summary swap failed after its COLD marker committed", EIO);
    }
    pthread_mutex_unlock(&db->publish_lock);
    if (swapped)
        (void)manifest_publish(db);

out:
    if (out) {
        if (out->pending && !swapped && !indet)
            (void)unlinkat(db->dirfd, out->pending, 0);
        part_unref(out);
    }
    if (want_backoff && !swapped && rc != 0 && rc != TSDB_ERR_STOPPED && rc != TSDB_ERR_INDETERMINATE && nsel) {
        pthread_mutex_lock(&db->lock);
        sum_backoff_locked(sel, nsel, plan ? plan->gen : atomic_load_explicit(&db->sum_gen, memory_order_acquire));
        pthread_mutex_unlock(&db->lock);
    }
    if (swapped) {
        for (size_t i = 0; i < nsel; i++)
            part_unref(sel[i]);
    } else {
        sl_unpin(db, sel, nsel);
    }
    free(own_sel);
    if (gated)
        lw_leave(db, &f);
    sum_sel_plan_free(&own_plan);
    return rc;
}

int eng_summary_rewrite_leader(eng *db, int64_t key)
{
    if (!db)
        return TSDB_ERR_INVALID;
    return sum_leader_rewrite(db, key, NULL, 0, NULL, NULL, false);
}

/* Cap on concurrent background merge_parts() per device (st_dev of the volume's directory: a disk, or an NFS mount), so
 * a multi-volume node does not run dozens of simultaneous merges against one device and starve foreground ingest and
 * its I/O. The cap is per device, never per process: a merge hung in write, fdatasync or a page fault on a dead disk
 * or NFS server holds its slot until the call returns, and a process-wide cap let two such volumes take every slot,
 * after which no healthy volume merged and its drops and large writes waited behind parts marked `merging` (ha.md 15,
 * R13 E57: the other volumes must go on). A thread never waits for a slot with parts marked `merging`: a merge that
 * finds its device full gives its sources back (merge_commit_locked_ex clears `merging`, counts no failure), and the
 * thread queues on the device, holding nothing, and is handed a slot in arrival order (a release gives the slot to the
 * first waiter, and a thread that has just released may not pass one: a plain retry loop starved a quiet volume for the
 * whole time busier volumes of its device had merges to do). The woken thread selects only then, and gives the slot
 * on at once when nothing is left to merge. Small and single-volume setups run at least 4 merges at once (above the
 * default merge_threads of 2). */
struct merge_waiter {
    struct merge_waiter *next;
    bool granted;
};
struct merge_dev {
    struct merge_dev *next;
    dev_t dev;
    int active;
    pthread_cond_t cv;
    struct merge_waiter *head, *tail; /* FIFO; a non-empty queue means the device is at its cap */
};
static struct merge_dev *g_merge_devs;
static pthread_mutex_t g_merge_mu = PTHREAD_MUTEX_INITIALIZER;

dev_t (*merge_test_dev)(struct eng *db); /* tests: a fake device number per volume */
void (*_Atomic merge_test_busy)(void); /* tests: a thread refused a slot is here before it queues for one */
void (*_Atomic merge_test_slot)(int ev, struct eng *db, const void *w, int arg); /* tests: see internal.h */
int merge_test_mutant;

static void merge_ev(int ev, eng *db, const void *w, int arg)
{
    void (*h)(int, struct eng *, const void *, int) = atomic_load(&merge_test_slot);
    if (h)
        h(ev, db, w, arg);
}

int merge_slot_limit(void)
{
    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    int lim = (int)(ncpu > 0 ? ncpu / 10 : 4);
    return lim < 4 ? 4 : lim > 8 ? 8 : lim;
}

/* the device a volume's merges are counted on: the st_dev of its directory (one number when it cannot be asked) */
dev_t merge_dev_of(struct eng *db)
{
    if (merge_test_dev)
        return merge_test_dev(db);
    struct stat sb;
    return fstat(db->dirfd, &sb) == 0 ? sb.st_dev : 0;
}

static struct merge_dev *merge_dev_get_locked(dev_t dev)
{
    struct merge_dev *d = g_merge_devs;
    while (d && d->dev != dev)
        d = d->next;
    if (!d && (d = calloc(1, sizeof *d)) != NULL) {
        d->dev = dev;
        tsdb_cond_init_mono(&d->cv);
        d->next = g_merge_devs;
        g_merge_devs = d;
    }
    return d;
}

/* a slot on dev, or NULL when its merges are at the cap or a thread is queued before this one (no memory for the
 * device's entry: the same answer, the caller then polls like a waiter without a queue place) */
static struct merge_dev *merge_slot_try(eng *db, dev_t dev, struct merge_dev **devp)
{
    pthread_mutex_lock(&g_merge_mu);
    struct merge_dev *d = merge_dev_get_locked(dev);
    *devp = d;
    if (d && (d->head || d->active >= merge_slot_limit())) {
        d = NULL;
        merge_ev(MERGE_EV_REFUSED, db, NULL, 0);
    } else if (d) {
        d->active++;
        merge_ev(MERGE_EV_TAKEN, db, NULL, 0);
    }
    pthread_mutex_unlock(&g_merge_mu);
    return d;
}

/* hands the slot to the first waiter, or frees it */
static void merge_slot_release(struct merge_dev *d)
{
    pthread_mutex_lock(&g_merge_mu);
    struct merge_waiter *w = d->head;
    if (w) {
        d->head = w->next;
        if (!d->head)
            d->tail = NULL;
        w->granted = true; /* the slot stays counted in active: it is the waiter's now */
        merge_ev(MERGE_EV_HANDOFF, NULL, w, 0);
        pthread_cond_broadcast(&d->cv);
    } else {
        d->active--;
    }
    pthread_mutex_unlock(&g_merge_mu);
}

/* queues for a slot of d (never called holding db->lock or any part marked merging) and waits in slices of 100 ms
 * until it is handed one; false when the engine is closing (the place in the queue is given up) */
static bool merge_slot_wait(struct merge_dev *d, eng *db)
{
    struct merge_waiter w = {0};
    pthread_mutex_lock(&g_merge_mu);
    /* The refusal (merge_slot_try) is old by now: the caller gave its sources back since. If every merge ended
     * meanwhile nobody is left to hand a slot on, and a thread that queued here would wait for ever, with every later
     * one behind it. So whoever queues does it with the cap reached or others ahead: a head implies `active` at the cap. */
    if (!d->head && d->active < merge_slot_limit()) {
        d->active++;
        merge_ev(MERGE_EV_LATE, db, NULL, 0);
        pthread_mutex_unlock(&g_merge_mu);
        return true;
    }
    int ahead = 0; /* for the test hook only: no walk of the queue without it */
    if (atomic_load(&merge_test_slot))
        for (struct merge_waiter *q = d->head; q; q = q->next)
            ahead++;
    if (merge_test_mutant == MERGE_MUT_LIFO) { /* planted: the newest waiter is served first */
        w.next = d->head;
        d->head = &w;
        if (!d->tail)
            d->tail = &w;
    } else if (d->tail) {
        d->tail->next = &w;
        d->tail = &w;
    } else {
        d->head = d->tail = &w;
    }
    merge_ev(MERGE_EV_QUEUED, db, &w, ahead);
    while (!w.granted && !atomic_load(&db->stop))
        tsdb_cond_timedwait_ms(&d->cv, &g_merge_mu, 100);
    merge_ev(w.granted ? MERGE_EV_GRANTED : MERGE_EV_GAVEUP, db, &w, 0);
    if (!w.granted) {
        struct merge_waiter **pp = &d->head, *prev = NULL;
        while (*pp != &w) {
            prev = *pp;
            pp = &prev->next;
        }
        *pp = w.next;
        if (d->tail == &w)
            d->tail = prev;
    }
    pthread_mutex_unlock(&g_merge_mu);
    return w.granted;
}

void *merge_thread_main(void *arg)
{
    eng *db = arg;
    part *sel[MAX_MERGE_PARTS];
    tsdb_thread_name("tsdb-merge");
    dev_t dev = merge_dev_of(db);
    struct merge_dev *dv = NULL; /* the device's entry, once the thread has asked for a slot */
    bool held = false; /* a slot of dv was handed to this thread while it waited, and it has not used it yet */
    pthread_mutex_lock(&db->lock);
    while (!atomic_load(&db->stop)) {
        bool full_hold = atomic_load_explicit(&db->disk_full, memory_order_acquire) && !eng_disk_fill_merge_on();
        size_t k = eng_check(db) ? 0 : select_merge_locked(db, sel, false, full_hold); /* a failed engine writes nothing more; E53 holds non-shrinking merges at >= young_high_pct */
        bool dropped = false, sync_wal = false, sum_rw = false;
        sum_sel_plan sum_plan = {0};
        char drop_intent[64] = "";
        if (!k && !eng_check(db))
            k = ttl_select_locked(db, sel, &dropped, &sync_wal, drop_intent);
        if (!k && !dropped && !eng_check(db) && !db->opt.read_only && !db->rp && !db->leader_open &&
            atomic_load_explicit(&db->has_summary, memory_order_acquire)) {
            struct timespec smono;
            clock_gettime(CLOCK_MONOTONIC, &smono);
            int64_t smono_ms = (int64_t)smono.tv_sec * 1000 + smono.tv_nsec / 1000000;
            if (!db->last_sum_ms || smono_ms - db->last_sum_ms >= 1000) {
                /* Lock order: flush_lock > db->lock > buf_lock (sort wtail under flush_lock BEFORE db->lock). */
                pthread_mutex_unlock(&db->lock);
                pthread_mutex_lock(&db->flush_lock);
                cls_wtail_sort_listed(db);
                pthread_mutex_lock(&db->lock);
                if (!atomic_load(&db->stop) && !eng_check(db)) {
                    k = summary_select_locked_ex(db, sel, &sync_wal, &sum_plan, true);
                    sum_rw = k > 0;
                }
                pthread_mutex_unlock(&db->flush_lock);
            }
        }
        if (!k && !dropped && !sync_wal && !eng_check(db))
            k = select_merge_locked(db, sel, true, full_hold);
        if (full_hold && !k && !dropped && !sync_wal && !eng_check(db)) {
            /* Count when merge work is actually waiting behind disk_full (E53). */
            bool has_work = false;
            for (size_t a = 0; a < db->nparts && !has_work;) {
                size_t b = a + 1;
                while (b < db->nparts && db->parts[b]->partition == db->parts[a]->partition)
                    b++;
                size_t nyoung = 0;
                for (size_t i = a; i < b; i++) {
                    part *p = db->parts[i];
                    if (p->merging || atomic_load(&p->damaged) || part_merge_barrier(p))
                        continue;
                    nyoung++;
                    if (rewrite_alone(p))
                        has_work = true;
                }
                if (nyoung >= 2)
                    has_work = true;
                a = b;
            }
            if (has_work)
                atomic_fetch_add_explicit(&db->st_merges_held, 1, memory_order_relaxed);
        }
        if ((dropped || sync_wal) && held) {
            merge_slot_release(dv); /* the sync below may hang: the slot goes to the next waiter */
            held = false;
        }
        if (dropped || sync_wal) {
            pthread_mutex_unlock(&db->lock);
            if (drop_test_mutant == DROP_MUT_TTL_UNLINK_FIRST && dropped)
                drop_intent_done(db, drop_intent); /* planted: the intent goes before its renames are synced */
            if (dropped && drop_test_presync)
                drop_test_presync(db);
            int src = eng_sync_dir(db, "fsync of the directory after retiring expired partitions");
            if (src == 0 && dropped) {
                drop_intent_done(db, drop_intent); /* after the fsync: the open finishes a drop whose fsync failed */
                manifest_publish(db);
            }
            pthread_mutex_lock(&db->lock); /* eng_sync_dir moved wal_removed_synced on */
            dropped |= sync_wal && src == 0; /* look again at once */
        }
        if (!k) {
            if (held) {
                merge_slot_release(dv); /* nothing left to merge: the next waiter gets the slot */
                held = false;
            }
            if (dropped) {
                sum_sel_plan_free(&sum_plan);
                continue;
            }
            sum_sel_plan_free(&sum_plan);
            tsdb_cond_timedwait_ms(&db->merge_cv, &db->lock, 1000);
            continue;
        }
        pthread_mutex_unlock(&db->lock);
        if (sum_rw && eng_jr(db)) {
            /* D4: merge outside jr_serial under a merge slot, then take the gate (with settling=true, never merging=true),
             * ship via MK_COLD_SUMMARY, and swap atomically. */
            struct merge_dev *slot = held ? dv : merge_slot_try(db, dev, &dv);
            held = false;
            if (!slot) {
                sum_sel_plan_free(&sum_plan);
                pthread_mutex_lock(&db->lock);
                for (size_t i = 0; i < k; i++)
                    sel[i]->merging = false;
                pthread_cond_broadcast(&db->merged_cv);
                pthread_mutex_unlock(&db->lock);
                for (size_t i = 0; i < k; i++)
                    part_unref(sel[i]);
                if (dv && merge_test_mutant != MERGE_MUT_POLL)
                    held = merge_slot_wait(dv, db);
                else
                    usleep(100000);
                pthread_mutex_lock(&db->lock);
                continue;
            }
            part *premerged = NULL;
            int src_rc = merge_parts_summary_pending(db, sel, k, &sum_plan, &premerged);
            merge_slot_release(slot);
            if (src_rc == 0 && (!premerged || premerged->ng == 0))
                src_rc = TSDB_ERR_NOTFOUND;
            if (src_rc == 0) {
                src_rc = sum_leader_rewrite(db, sel[0]->partition, sel, k, &sum_plan, premerged, true);
            } else {
                if (premerged) {
                    if (premerged->pending)
                        (void)unlinkat(db->dirfd, premerged->pending, 0);
                    part_unref(premerged);
                }
                pthread_mutex_lock(&db->lock);
                if (src_rc != TSDB_ERR_STOPPED && src_rc != TSDB_ERR_INDETERMINATE)
                    sum_backoff_locked(sel, k, sum_plan.gen);
                for (size_t i = 0; i < k; i++)
                    sel[i]->merging = false;
                pthread_cond_broadcast(&db->merged_cv);
                pthread_mutex_unlock(&db->lock);
                for (size_t i = 0; i < k; i++)
                    part_unref(sel[i]);
            }
            sum_sel_plan_free(&sum_plan);
            pthread_mutex_lock(&db->lock);
            if (src_rc != 0) {
                struct timespec fmono;
                clock_gettime(CLOCK_MONOTONIC, &fmono);
                db->last_sum_ms = (int64_t)fmono.tv_sec * 1000 + fmono.tv_nsec / 1000000;
            }
            if (src_rc != 0 && src_rc != TSDB_ERR_STOPPED && src_rc != TSDB_ERR_INDETERMINATE &&
                !atomic_load(&db->stop)) {
                struct timespec until;
                tsdb_cond_deadline_ms(&until, 1000);
                while (!atomic_load(&db->stop) && pthread_cond_timedwait(&db->merge_cv, &db->lock, &until) == 0) {
                }
            }
            continue;
        }
        part *out = NULL;
        int fault_ms = atomic_load(&merge_fault_ms);
        int rc = 0;
        bool busy = false; /* the device is at its cap: nothing was done, the sources are given back below */
        struct merge_dev *slot = NULL;
        for (int slept = 0; slept < fault_ms && !atomic_load(&db->stop); slept += 50)
            usleep(50000);
        if (fault_ms > 0) {
            rc = TSDB_ERR_IO;
            if (held) {
                merge_slot_release(dv);
                held = false;
            }
        } else if (!(held ? (slot = dv) : (slot = merge_slot_try(db, dev, &dv)))) {
            rc = TSDB_ERR_STOPPED;
            busy = true;
        } else {
            held = false;
            rc = sum_rw ? merge_parts_summary(db, sel, k, &sum_plan, &out) : merge_parts(db, sel, k, &out);
            merge_slot_release(slot);
        }
        if (rc != 0 && rc != TSDB_ERR_STOPPED && (!sum_rw || sel[0]->sum_fail_shift == 0 || rc != TSDB_ERR_INVALID))
            fprintf(stderr, "tsdb: merge of %s..%s failed: %s\n", sel[0]->name, sel[k - 1]->name,
                    tsdb_strerror(rc));
        pthread_mutex_lock(&db->lock);
        bool sum_stale = false;
        bool listed = merge_commit_locked_ex(db, sel, k, out, &rc, sum_rw ? &sum_plan : NULL,
                                             sum_rw ? &sum_stale : NULL);
        if (sum_rw && !listed && rc != 0 && rc != TSDB_ERR_STOPPED && !sum_stale)
            sum_backoff_locked(sel, k, sum_plan.gen);
        sum_sel_plan_free(&sum_plan);
        part *watch = NULL; /* an idle partition merged down to one part: its series' rates are measured */
        if (listed && db->opt.merge_idle_s >= 0 &&
            time(NULL) - out->written >= db->opt.merge_idle_s && partition_part_count_locked(db, out->partition) == 1) {
            watch = out;
            part_ref(watch);
        }
        pthread_mutex_unlock(&db->lock);
        if (listed)
            manifest_publish(db);
        for (size_t i = 0; i < k; i++)
            part_unref(sel[i]);
        if (watch) {
            int crc = cls_observe(db, watch);
            if (crc && crc != TSDB_ERR_IO)
                fprintf(stderr, "tsdb: measuring the series of %s failed: %s\n", watch->name, tsdb_strerror(crc));
            part_unref(watch);
        }
        if (busy) {
            /* the device is at its cap and the sources are given back: wait for a slot in the device's queue, holding
             * nothing (no part `merging`, no engine lock), then select again with the slot in hand. Without an entry
             * for the device (no memory) look again in 100 ms. */
            void (*hook)(void) = atomic_load(&merge_test_busy);
            if (hook)
                hook();
            if (dv && merge_test_mutant != MERGE_MUT_POLL) /* planted: no queue, look again in 100 ms */
                held = merge_slot_wait(dv, db);
            else
                usleep(100000);
        }
        pthread_mutex_lock(&db->lock);
        if (rc != 0 && rc != TSDB_ERR_STOPPED) {
            /* back off instead of retrying a failing merge in a tight loop, but on the condition variable:
             * close must not wait out the back-off (tsdbd closes right after a storage failure) */
            struct timespec until;
            tsdb_cond_deadline_ms(&until, 1000);
            while (!atomic_load(&db->stop) && pthread_cond_timedwait(&db->merge_cv, &db->lock, &until) == 0) {
            }
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (held)
        merge_slot_release(dv);
    return NULL;
}

static int optimize_where_inner(eng *db, const int64_t *keys, size_t nkeys);

static int optimize_where(eng *db, const int64_t *keys, size_t nkeys)
{
    const tsdb_write_idemp *saved_idemp = cur_write_idemp;
    cur_write_idemp = NULL;
    int rc = optimize_where_inner(db, keys, nkeys);
    cur_write_idemp = saved_idemp;
    return rc;
}

int eng_optimize(eng *db) { return optimize_where(db, NULL, 0); }

int eng_optimize_keys(eng *db, const int64_t *keys, size_t nkeys) { return optimize_where(db, keys, nkeys); }

static bool key_in(const int64_t *keys, size_t n, int64_t key)
{
    for (size_t i = 0; i < n; i++)
        if (keys[i] == key)
            return true;
    return false;
}

static bool optimize_barrier(const part *p) { return atomic_load(&p->damaged) || part_merge_barrier(p); }

/* keys: only those partitions, and no flush first (a replica's purge before a CLASS record, classes.c cls_apply) */
static int optimize_where_inner(eng *db, const int64_t *keys, size_t nkeys)
{
    if (db->opt.read_only)
        return TSDB_ERR_READONLY;
    int rc = keys ? 0 : eng_flush(db);
    if (rc)
        return rc;
    part *sel[MAX_MERGE_PARTS];
    bool skipped = false; /* a partition with a damaged part was left as it is: TSDB_ERR_CORRUPT at the end */
    pthread_mutex_lock(&db->lock);
    for (;;) {
        /* first range between damaged parts (barriers) with several parts, or with one only inserts wrote, and no
         * merge in flight; one a merge thread is rewriting right now is waited for like any other busy range. R7:
         * .ec and settling parts are barriers too, without the error a damaged one gives (src/ecskip.h), and a
         * settle is not waited for: its part is left as it is */
        size_t a = SIZE_MAX, e = 0, k = 0;
        bool waiting = false;
        for (size_t i = 0, j; i < db->nparts && a == SIZE_MAX; i = j) {
            bool damaged = false;
            for (j = i; j < db->nparts && db->parts[j]->partition == db->parts[i]->partition; j++)
                damaged |= atomic_load(&db->parts[j]->damaged);
            if (partition_dropping(db, db->parts[i]->partition)) /* the drop retires it: nothing to optimize */
                continue;
            if (keys && !key_in(keys, nkeys, db->parts[i]->partition))
                continue;
            if (damaged && (j - i >= 2 || rewrite_alone(db->parts[i]))) /* the call fails at the end */
                skipped = true;
            for (size_t s = i, t; s < j && a == SIZE_MAX; s = t) {
                if (optimize_barrier(db->parts[s])) {
                    t = s + 1;
                    continue;
                }
                bool busy = false;
                for (t = s; t < j && !optimize_barrier(db->parts[t]); t++)
                    busy |= db->parts[t]->merging;
                if (t - s < 2 && !rewrite_alone(db->parts[s])) /* a lone .ec or settling part: a barrier above */
                    continue;
                if (busy)
                    waiting = true;
                else {
                    a = s;
                    e = t;
                }
            }
        }
        if (a == SIZE_MAX) {
            if (!waiting)
                break;
            pthread_cond_wait(&db->merged_cv, &db->lock);
            continue;
        }
        for (size_t i = a; i < e && k < MAX_MERGE_PARTS; i++) {
            sel[k] = db->parts[i];
            sel[k]->merging = true;
            sel[k]->merge_len_gen = atomic_load(&db->ret_len_gen);
            part_ref(sel[k]);
            k++;
        }
        pthread_mutex_unlock(&db->lock);
        part *out = NULL;
        rc = merge_parts(db, sel, k, &out);
        pthread_mutex_lock(&db->lock);
        bool listed = merge_commit_locked_ex(db, sel, k, out, &rc, NULL, NULL);
        pthread_mutex_unlock(&db->lock);
        if (listed) {
            int mrc = manifest_publish(db);
            rc = rc ? rc : mrc;
        }
        bool marked = false;
        for (size_t i = 0; i < k; i++) {
            marked |= rc == TSDB_ERR_CORRUPT && atomic_load(&sel[i]->damaged);
            part_unref(sel[i]);
        }
        if (marked) { /* the loop leaves its partition out from now on */
            skipped = true;
            rc = 0;
        }
        pthread_mutex_lock(&db->lock);
        if (rc || (rc = eng_check(db)) != 0) /* failed meanwhile: the output was dropped, do not select again */
            break;
    }
    pthread_mutex_unlock(&db->lock);
    return rc == 0 && skipped ? TSDB_ERR_CORRUPT : rc;
}
