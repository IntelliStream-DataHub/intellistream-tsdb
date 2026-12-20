/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Per-volume opt-in lossy compression catalog (LOSSY file, requires=lossy,
 * per-series timestamp histories, write-path rounding/smoothing helpers,
 * and BLK_QUANT_STEP bound hints).
 *
 * Every series defaults to TSDB_LOSSY_NONE (100% lossless). When has_lossy is
 * false (the default), every write and part-encode hook is a single relaxed
 * atomic load with zero overhead.
 */
#ifndef TSDB_LOSSY_H
#define TSDB_LOSSY_H

#include "quant.h"
#include "tsdb.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

struct eng;

#define LOSSY_FILE "LOSSY"
#define LOSSY_REC_SIZE 32
#define LOSSY_REC_CREATE 1u

typedef struct lossy_entry {
    int64_t from_ts;
    quant_cfg cfg;
    uint64_t finer_seq; /* 0 for create/coarser/open; >0 monotonic seq for finer changes (W15) */
} lossy_entry;

typedef struct lossy_hist {
    uint32_t n, cap;
    lossy_entry *e;
    uint64_t next_off; /* byte offset past the last applied LOSSY record for this series (follower reload) */
    bool deferred;     /* follower non-finer reload deferred a finer (or later) record for this series */
} lossy_hist;

typedef struct lossy_state {
    lossy_hist *h;          /* indexed by local series id [0..cap) */
    size_t cap;
    int fd;                 /* LOSSY append fd (-1 until first record) */
    uint64_t size;          /* lowest durable byte offset of LOSSY not yet fully applied */
    uint64_t nonfiner_size; /* byte offset up to which lossy_reload_nonfiner has scanned */
    uint64_t cut_len; /* torn tail length found at open (cut by lossy_cut_tail) */
    uint8_t *cut_tail;
    size_t cut_tail_len;
    bool has_cut;
    bool broken;      /* set on failed LOSSY write/sync so later callers cannot bypass fail-stop */
    bool pin_sticky;  /* C1: once a leader MK_LOSSY ends INDETERMINATE, keep lead_lossy_pin until eng_close */
    uint64_t active_lossy_series; /* O(1) gauge of series whose newest mode != QUANT_NONE (under lossy_rw) */
    const uint32_t *active_finer_sids; /* series ids of in-flight finer change (under buf_lock / lossy_gen odd) */
    size_t active_finer_n;
} lossy_state;

/* Lifecycle (called from eng_open / eng_close / follow_refresh). */
int lossy_open(struct eng *db, bool read_only);
int lossy_cut_tail(struct eng *db);
void lossy_close(struct eng *db);
int lossy_reload(struct eng *db);
/* Reloads new LOSSY create/coarser records without applying finer entries (F1/F7/W15: finer entries wait for MANIFEST). */
int lossy_reload_nonfiner(struct eng *db);
bool lossy_has_deferred(const struct eng *db);
bool lossy_series_deferred(const struct eng *db, uint32_t sid);
uint64_t lossy_file_size(struct eng *db);
/* Fast check + engine-side META requires=lossy ensure (caller in volumes.c holds create_lock + VOLUMES WRLCK). */
bool eng_lossy_meta_ready(const struct eng *db);
int eng_lossy_require_meta(struct eng *db);
int eng_series_set_lossy_preflight(struct eng *db, uint32_t sid, const tsdb_lossy *lossy, bool *need_write,
                                   int64_t *noop_from_ts);
/* Record packer (exposed for tests/test_lossy.c S5 remnant verification; internal symbol, not exported). */
void lossy_rec_pack(uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                    uint16_t flags);

/* Conversion & validation helpers. */
bool lossy_from_api(int type, const tsdb_lossy *in, quant_cfg *out);
void lossy_to_api(const lossy_entry *in, tsdb_lossy *out);
bool lossy_is_finer(int type, const quant_cfg *old_c, const quant_cfg *new_c);

/* Series creation and setting changes (local engine). */
int eng_series_create_lossy_history(struct eng *db, const char *name, int type, uint32_t flags, const tsdb_lossy *hist,
                                    size_t nhist, uint32_t *id);
int eng_series_create_lossy(struct eng *db, const char *name, int type, uint32_t flags, const tsdb_lossy *lossy,
                            uint32_t *id);
int eng_series_set_lossy(struct eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts);
/* Batch set on a single volume (W13); `*done` receives count applied before any error. */
int eng_series_set_lossy_batch(struct eng *db, const uint32_t *sids, size_t n, const tsdb_lossy *lossy,
                               int64_t *eff_from_ts, size_t *done);
int eng_series_lossy_get(struct eng *db, uint32_t sid, tsdb_lossy *out);
int eng_series_lossy_history(struct eng *db, uint32_t sid, tsdb_lossy *out, size_t cap, size_t *count);
int eng_series_lossy_bound(struct eng *db, uint32_t sid, int64_t start, int64_t end, double *max_abs,
                           double *max_rel, uint32_t *flags);
/* Query approximate-answer stats propagation (A1-A3, W15). */
void lossy_note_qstats(struct eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq);
/* Metrics helper: counts series on this volume whose active (newest) lossy setting is not NONE. */
uint64_t eng_lossy_series_count(struct eng *db);

/* Write-path rounding/smoothing helpers (Track L3, W1-W11). */
uint64_t lossy_gen_now(const struct eng *db);
bool lossy_batch_active(struct eng *db, int type, const uint32_t *series, uint32_t cs, size_t n);
/* Quantizes/smooths caller's `in` into `out` (never mutates `in`). Returns true if any row was transformed. */
bool lossy_quantize_batch(struct eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                          const void *in, void *out, size_t n);
/* Checks under buf_lock whether a small write that read `gen_before` may proceed or must re-round.
 * Returns true if ok to append; false if a finer change for an affected series raced (caller waits and re-rounds). */
bool lossy_small_check_locked(struct eng *db, uint64_t gen_before, const uint32_t *series, uint32_t cs, size_t n);
/* Part-writer hint: returns > 0 error bound `e` if `sid` uses QUANT_BOUND over [tmin, tmax], else 0.0. */
double lossy_bound_hint(struct eng *db, uint32_t sid, int64_t tmin, int64_t tmax);

/* Replica apply helpers for MK_LOSSY (C1, S5/S6). */
int lossy_apply_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_create_marker(struct eng *db, const struct mk_lossy *ml);

/* Offline historical requantization helpers (Milestone 2c, docs/design-lossy.md D11). */
typedef struct requant_lossy_upd {
    uint32_t sid;
    quant_cfg cfg;
    uint32_t keep_from_idx; /* preserve existing history entries [keep_from_idx..n-1] after the new ALL entry */
    bool replace_existing;
} requant_lossy_upd;

typedef struct requant_plan {
    size_t cap;         /* == eng_series_count(db) */
    uint8_t *active;    /* 1 if series sid has a lossless prefix to quantize */
    int64_t *before_ts; /* quantize ONLY rows with ts < before_ts[sid] (INT64_MAX = all rows) */
    quant_cfg *cfg;     /* lossy config applied once to rows < before_ts[sid] */
    requant_lossy_upd *upds;
    size_t nupds;
    tsdb_requant_stats stats;
} requant_plan;

int lossy_requant_plan_build(struct eng *db, uint32_t single_sid, bool all, const tsdb_lossy *spec, uint32_t flags,
                             tsdb_requant_cb cb, void *ctx, requant_plan *out_plan);
int lossy_requant_plan_apply(struct eng *db, requant_plan *plan, tsdb_requant_stats *out);
void lossy_requant_plan_free(requant_plan *plan);
int lossy_requantize_eng(struct eng *db, uint32_t single_sid, bool all, const tsdb_lossy *spec, uint32_t flags,
                         tsdb_requant_cb cb, void *ctx, tsdb_requant_stats *out);

/* Planted mutants for make lossy-mutants (active only under TSDB_TEST_HOOKS). */
enum {
    LOSSY_MUT_NONE = 0,
    LOSSY_MUT_CREATE_SERIES_FIRST, /* createseriesfirst: write SERIES before LOSSY on create */
    LOSSY_MUT_CREATE_ORPHAN_KEEP,  /* createorphankeep: skip cutting trailing create-remnant on reopen */
    LOSSY_MUT_FINER_EARLY,         /* lossyfinerearly: ignore snap_finer_seq / allow_finer (W15) */
    LOSSY_MUT_FINER_NO_GUARD,      /* finernoguard: skip newest-row search on finer change (W9) */
    LOSSY_MUT_WTAIL_NO_CLASS,      /* wtailnoclass: skip building wtail when !cls_on && has_lossy (W11) */
    LOSSY_MUT_CREATE_TWO_MARKERS,  /* createtwomarkers: emit MK_SERIES ahead of MK_LOSSY_CREATE (S5) */
    LOSSY_MUT_FINER_NO_FLOOR,      /* finernofloor: skip leader replay-floor check on finer change (W12) */
    LOSSY_MUT_QUANT_AFTER_WAL,     /* quantafterwal: log raw values to WAL and quantize only in memtable */
    LOSSY_MUT_REPLICA_QUANT,       /* replicaquant: re-quantize replicated rows on follower apply */
    LOSSY_MUT_GEN_NO_CHECK,        /* gennocheck: skip lossy generation recheck on racing writes */
};
#ifdef TSDB_TEST_HOOKS
int lossy_mutant_parse(const char *name);
void lossy_mutant_set(int mut);
int lossy_mutant_get(void);
#else
static inline int lossy_mutant_get(void) { return LOSSY_MUT_NONE; }
#endif

#endif
