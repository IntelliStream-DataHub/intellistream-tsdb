/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Canonical age-based summary accumulator, horizon alignment, and logical-view
 * iterator (docs/design-lossy.md §7.2-7.4, Phase D Milestone D2).
 *
 * Every series defaults to disabled (summarize_after_ms == 0, interval_ms == 0:
 * 100% lossless, zero overhead). When enabled, intervals older than the aligned
 * horizon (or already stored physically as GT_SUMMARY granules) are viewed
 * through the single canonical accumulator defined here so the logical view and
 * post-rewrite physical GT_SUMMARY granules agree bit for bit.
 */
#ifndef TSDB_SUMMARY_H
#define TSDB_SUMMARY_H

#include "internal.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* ---- Aligned interval math ---- */

static inline int64_t summary_floor_div(int64_t x, int64_t d)
{
    int64_t q = x / d;
    int64_t r = x % d;
    if (r < 0)
        q--;
    return q;
}

static inline int64_t summary_iv_start(int64_t ts, int64_t iv)
{
    if (iv <= 0)
        return ts;
    int64_t q = summary_floor_div(ts, iv);
    if (q < INT64_MIN / iv)
        return INT64_MIN;
    return q * iv;
}

static inline int64_t summary_iv_end(int64_t ts, int64_t iv)
{
    int64_t st = summary_iv_start(ts, iv);
    return sat_add(st, iv);
}

/* Aligned horizon = floor_div(sat_sub(now, summarize_after_ms), interval_ms) * interval_ms.
 * Returns INT64_MIN (and *interval_out = 0 if non-NULL) when series has no summary policy. */
int64_t summary_horizon_ms(const eng *db, uint32_t sid, int64_t now, int64_t *interval_out);

/* Returns the series' locked_interval_ms (0 if it has never had a summary policy). */
int64_t summary_locked_iv_ms(const eng *db, uint32_t sid);

/* D6 write guard (fast path, lossy_rw ONLY, NEVER takes db->lock):
 * Returns 0 if safe, TSDB_ERR_SUMMARIZED if a row is below the active summary horizon,
 * or 1 if a physical GT_SUMMARY granule may overlap the batch (caller should call summary_check_write
 * outside buf_lock). */
int summary_check_write_fast(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n);

/* D6 write guard: refuses any row below the series' active summary horizon OR overlapping an
 * existing physical GT_SUMMARY granule (even if policy was later disabled) with TSDB_ERR_SUMMARIZED.
 * Fast-path gated on db->has_summary; takes db->lock only when phys_sum_max_ts >= batch min ts. */
int summary_check_write(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n);

/* Records physical GT_SUMMARY ts_max values from a newly listed part (caller holds db->lock). */
void summary_note_phys_part_locked(eng *db, const part *p);

/* D6 delete guard: refuses any partial-interval delete below the series' active summary horizon
 * OR overlapping an existing physical GT_SUMMARY granule with TSDB_ERR_SUMMARIZED.
 * Whole-interval deletes (start on an interval edge or INT64_MIN, and end on an interval edge or >= horizon) succeed. */
int summary_check_delete(eng *db, uint32_t series, int64_t start, int64_t end);

/* Fast O(np) check whether any part in sn may hold a GT_SUMMARY granule. */
bool summary_snap_may_have_physical(const snapshot *sn);

/* ---- Canonical streaming accumulator (§7.2) ---- */

typedef struct summary_acc {
    int type;
    uint64_t count, nulls;
    int64_t ts_min, ts_max;
    bool has_first, first_null, last_null, strict_ts, has_lnn;
    int64_t lnn_ts;
    uint64_t first_bits, last_bits, lnn_bits;
    agg_state agg;
    agg_dev dev;
    double mean, m2; /* sequential Welford for float32/float64 */
    bool has_prev, prev_null;
    int64_t prev_ts;
    double prev_val;
    double tw_first, tw_last;
    double tw_step, tw_lin;
    uint64_t tw_step_ms, tw_lin_ms, tw_max_gap;
} summary_acc;

void summary_acc_init(summary_acc *acc, int type);
/* Pushes one live row in (ts, dup-order) order after UNIQUE_TS replacement, COUNTER coalescing,
 * and tombstones. Runs under fp_nearest() / fp_restore(). */
void summary_acc_push(summary_acc *acc, int64_t ts, uint64_t slot);
/* Finalizes *acc into *out (always satisfies granule_summary_valid(out) when returning true).
 * Returns false if acc->count == 0. Runs under fp_nearest() / fp_restore(). */
bool summary_acc_finish(const summary_acc *acc, granule *out);

/* ---- Logical-view summary list ---- */

typedef struct summary_entry {
    int64_t iv_start, iv_end; /* [iv_start, iv_end) aligned to sum_iv (or [ts_min, ts_max] if sum_iv == 0) */
    granule g;                /* canonical summary granule (always passes granule_summary_valid) */
    bool from_physical;       /* true if copied verbatim from a physical GT_SUMMARY granule */
} summary_entry;

typedef struct summary_list {
    summary_entry *e;
    size_t n, cap;
    int64_t sum_iv;      /* active summary interval_ms (0 if policy disabled / physical-only) */
    int64_t sum_horizon; /* aligned horizon used when building (INT64_MIN if none) */
} summary_list;

void summary_list_free(summary_list *l);

/* Computes canonical summary intervals from snapshot `sn` over [cutoff_eff, snap_hi):
 * - Physical GT_SUMMARY granules are copied verbatim (skipping fully expired ones where iv_end <= cutoff).
 * - Raw granules / memtable rows strictly below `sum_horizon` are merged in canonical (ts, dup-order)
 *   order and summarized via summary_acc_* into canonical summary entries.
 * - Intervals with iv_end <= cutoff are expired and skipped; intervals straddling cutoff are kept whole.
 * Only intervals overlapping [q_start, q_end) are included in `out` when `clip_to_query` is true.
 * Returns 0, TSDB_ERR_INVALID (e.g. partial overlap on a physical summary), TSDB_ERR_CORRUPT, or TSDB_ERR_NOMEM. */
int summary_list_build(eng *db, codec_ctx *cc, uint32_t series, int type, const snapshot *sn, int64_t cutoff,
                       int64_t sum_horizon, int64_t sum_iv, int64_t q_start, int64_t q_end, bool clip_to_query,
                       summary_list *out);

/* True when a summary interval [iv_start, iv_end) lies completely inside [q_start, q_end)
 * and inside one bucket of `bk` (NULL = single bucket [q_start, q_end)). */
bool summary_interval_aligned(const bucketer *bk, int64_t q_start, int64_t q_end, int64_t iv_start, int64_t iv_end);

/* Refuses with TSDB_ERR_INVALID (logging sum_iv) when unaligned and !approx. */
int summary_refuse_unaligned(int64_t sum_iv, const summary_entry *se);

/* Notes summary statistics into cur_qstats (rows_from_summary, granules_from_summary,
 * TSDB_LOSSY_F_SUMMARY [| TSDB_LOSSY_F_SUMMARY_APPROX]; adds to rows_from_stats / granules_from_stats
 * only when se->from_physical is true so logically summarized rows are not double-counted against rows_decoded). */
void summary_note_qstats(const summary_entry *se, bool approx);

/* Emits canonical summary end rows (first and last, or 1 if count == 1) clipped to [q_start, q_end). */
size_t summary_end_rows(int type, const granule *g, int64_t q_start, int64_t q_end, int64_t ts_out[2],
                        uint8_t *v_out);

/* Checked grow-on-demand vector of merge sources (prevents heap overflow when parts contain
 * many interleaved raw/summary runs). */
typedef struct sum_src_vec {
    src *s;
    size_t n, cap;
} sum_src_vec;

int sum_src_push_part(sum_src_vec *v, const part *p, uint32_t gi, uint32_t gj, int type);
int sum_src_push_mem(sum_src_vec *v, const mem_run *r, uint64_t prio, int type);
void sum_src_vec_free(sum_src_vec *v);

/* Emits canonical summary LTTB points (first, optional distinct finite min/max at 1/3 and 2/3, last)
 * strictly clipped to [q_start, q_end). */
size_t summary_lttb_points(int type, const granule *g, int64_t q_start, int64_t q_end, int64_t ts_out[4],
                           uint8_t *v_out);

/* Adjusts a snapshot query start/end so straddling summary intervals are read whole. */
void summary_expand_bounds(int64_t cutoff, int64_t sum_horizon, int64_t sum_iv, int64_t q_start, int64_t q_end,
                           int64_t *eff_cutoff, int64_t *snap_lo, int64_t *snap_hi);

/* Streams live non-summary rows of `sn` in [raw_lo, raw_hi) in canonical (ts, dup-order) order (src/query.c). */
int sum_stream_non_summary_raw(eng *db, codec_ctx *cc, const snapshot *sn, uint32_t series, int type,
                               int64_t raw_lo, int64_t raw_hi, slot_fn fn, void *ctx);

/* ---- Export / import helpers (docs/export-format.md REC_SUMMARY, internal to tsdb/dump/fuzz) ---- */

typedef int (*summary_export_cb)(void *ctx, const tsdb_summary_policy *pol, int64_t locked_iv,
                                 const summary_list *sums);

int eng_summary_export_series(eng *db, uint32_t sid, int64_t from, int64_t to, bool *has_summary_out,
                              summary_export_cb sums_cb, slot_fn raw_fn, void *raw_ctx);

int eng_summary_import_granules(eng *db, uint32_t sid, int64_t locked_iv, const granule *gs, size_t n);

int summary_db_locked_iv(tsdb *t, tsdb_sid id, int64_t *out);
int summary_db_validate_policy(tsdb *t, tsdb_sid id, const tsdb_summary_policy *pol, int64_t locked_iv);
int summary_db_export(tsdb *t, tsdb_sid id, int64_t from, int64_t to, bool *has_summary_out,
                      summary_export_cb sums_cb, slot_fn raw_fn, void *raw_ctx);
int summary_db_import(tsdb *t, tsdb_sid id, int64_t locked_iv, const granule *gs, size_t n);

#endif
