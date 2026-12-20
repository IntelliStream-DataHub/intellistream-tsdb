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
struct lossy_glob_prog;

#define LOSSY_FILE "LOSSY"
#define LOSSY_REC_SIZE 32
#define LOSSY_FILTER_REC_SIZE 40
#define LOSSY_SUMMARY_REC_SIZE 40
#define LOSSY_RULE_HDR_SIZE 48
#define LOSSY_REC_CREATE 1u
#define LOSSY_REC_RULE 2u
#define LOSSY_REC_RULE_DROP 4u
#define LOSSY_REC_RULE_EXISTING 8u /* rule-add record flag */
#define LOSSY_REC_FILTER 8u        /* series record flag: 40-byte filter record (+ i64 max_gap_ms) */
#define LOSSY_REC_SUMMARY 16u      /* summary policy record / summary rule-add / summary rule-drop */
#define LOSSY_GLOB_MAX 256u

typedef struct lossy_rule_entry {
    uint64_t id;
    uint32_t first_id;
    uint32_t end_id;   /* UINT32_MAX while active; set to drop's next local series id when dropped */
    uint32_t sel_kind; /* TSDB_LOSSY_SEL_* */
    uint32_t flags;    /* 0 or TSDB_LOSSY_RULE_EXISTING */
    int64_t from_ts;
    quant_cfg cfg;
    uint16_t pat_len;
    char *pattern;                  /* NUL-terminated normalized pattern (NULL or "" for ALL) */
    struct lossy_glob_prog *glob_prog; /* precompiled glob program when sel_kind == TSDB_LOSSY_SEL_GLOB */
    uint64_t next_off;              /* byte offset past the rule-add record in LOSSY */
    uint64_t drop_off;              /* byte offset past the rule-drop record in LOSSY (0 if active) */
    bool existing_deferred;         /* true if nonfiner reload skipped EXISTING apply on deferred series */
} lossy_rule_entry;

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
    bool has_explicit; /* true once an explicit LOSSY record (CREATE/SET) or EXISTING-rule append was applied */
    bool has_quant;    /* true if any entry in e[0..n) is a quantization mode (STEP10/STEP2/MANTISSA/BOUND) */
} lossy_hist;

typedef struct lossy_sum_entry {
    int64_t summarize_after_ms;
    int64_t interval_ms;
    int64_t locked_interval_ms; /* first non-zero interval_ms ever set; never cleared on disable */
    int64_t phys_sum_max_ts;    /* highest ts_max seen in a physical GT_SUMMARY granule (INT64_MIN if none) */
    bool has_explicit;
    uint64_t next_off;
} lossy_sum_entry;

typedef struct lossy_sum_rule_entry {
    uint64_t id;
    uint32_t first_id;
    uint32_t end_id; /* UINT32_MAX while active */
    uint32_t sel_kind;
    uint32_t flags;
    tsdb_summary_policy policy;
    uint16_t pat_len;
    char *pattern;
    struct lossy_glob_prog *glob_prog;
    uint64_t next_off;
    uint64_t drop_off;
} lossy_sum_rule_entry;

typedef struct lossy_state {
    lossy_hist *h;          /* indexed by local series id [0..cap) */
    size_t cap;
    lossy_rule_entry *rules;
    size_t nrules, rcap;
    _Atomic bool has_rules; /* true once any rule (including mode NONE) is loaded or added */
    uint64_t next_rule_id;  /* monotonic next rule id (>= 1) */
    uint32_t applied_nseries; /* series count last matched against active rules (follower reload F3) */
    lossy_sum_entry *sum;   /* indexed by local series id [0..sum_cap) */
    size_t sum_cap;
    lossy_sum_rule_entry *sum_rules;
    size_t nsum_rules, sum_rcap;
    _Atomic bool has_sum_rules;
    uint64_t next_sum_rule_id;
    uint32_t sum_applied_nseries;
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
/* Fast check + engine-side META requires=lossy/lossyfilter ensure (caller in volumes.c holds create_lock + VOLUMES WRLCK). */
bool eng_lossy_meta_ready(const struct eng *db);
int eng_lossy_require_meta(struct eng *db);
bool eng_lossy_filter_meta_ready(const struct eng *db);
int eng_lossy_filter_require_meta(struct eng *db);
int eng_series_set_lossy_preflight(struct eng *db, uint32_t sid, const tsdb_lossy *lossy, bool *need_write,
                                   int64_t *noop_from_ts);
/* Record packers (exposed for tests/test_lossy.c S5 remnant verification; internal symbols, not exported). */
void lossy_rec_pack(uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                    uint16_t flags);
void lossy_filter_rec_pack(uint8_t rec[LOSSY_FILTER_REC_SIZE], uint64_t off, uint32_t sid, int64_t from_ts,
                           const quant_cfg *cfg, uint16_t flags);
void lossy_summary_rec_pack(uint8_t rec[LOSSY_SUMMARY_REC_SIZE], uint64_t off, uint32_t sid,
                            const tsdb_summary_policy *pol);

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
void lossy_note_qstats_filter(struct eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq);
void lossy_note_qstats_sid_filter(tsdb *db, tsdb_sid series, int64_t start, int64_t end);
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

/* Selector normalization & linear-time glob matching (matches server/users.c semantics). */
int lossy_sel_normalize(uint32_t kind, const char *in, size_t len, uint32_t *out_kind, char *out, size_t *out_len);
bool lossy_sel_matches(uint32_t kind, const char *pat, size_t pat_len, const char *name, size_t name_len);

/* Rule-based lossy defaults (S4, S7, P2-P5, D16). */
int eng_lossy_rule_validate(uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg, uint32_t flags,
                            uint32_t *norm_kind, char *norm_pat, size_t *norm_len, quant_cfg *qcfg);
int eng_lossy_rule_add(struct eng *db, uint32_t volume, uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg,
                       uint32_t flags, uint64_t *rule_id);
int eng_lossy_rule_drop(struct eng *db, uint64_t rule_id);
int eng_lossy_rule_list(struct eng *db, uint32_t volume, tsdb_lossy_rule *out, size_t cap, size_t *count);
int eng_lossy_rule_find(struct eng *db, uint64_t rule_id, uint32_t *sel_kind, char *pat, size_t pat_cap,
                        size_t *pat_len);
/* Hook installed on db->series.on_plain_create (attaches newest matching rule before publishing series id, S7).
 * Returns 0 on success or an error code (e.g. TSDB_ERR_NOMEM) to abort publishing the series id. */
int lossy_on_plain_create(void *arg, uint32_t sid, const char *name, size_t len, int type);

/* Replica apply helpers for MK_LOSSY (C1, S5/S6). */
int lossy_apply_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_create_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_rule_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_rule_drop_marker(struct eng *db, const struct mk_lossy *ml);

/* Age-based summary policy API (Phase D D2, orthogonal to quantization/filter histories). */
int64_t lossy_summary_min_horizon_ms(void);
bool lossy_summary_type_ok(int type);
bool lossy_summary_pol_valid(int type, const tsdb_summary_policy *pol, int64_t partition_ms);
int eng_series_set_summary(struct eng *db, uint32_t sid, const tsdb_summary_policy *pol);
int eng_series_summary_get(struct eng *db, uint32_t sid, tsdb_summary_policy *out);
int eng_series_summary_lock_iv(struct eng *db, uint32_t sid, int64_t locked_iv);
bool eng_series_has_summary(const struct eng *db, uint32_t sid);
void summary_note_phys_batch(struct eng *db, const uint32_t *sids, const int64_t *ts_max, size_t n);
int eng_summary_rule_validate(uint32_t sel_kind, const char *pattern, const tsdb_summary_policy *pol, uint32_t flags,
                              int64_t partition_ms, uint32_t *norm_kind, char *norm_pat, size_t *norm_len);
int eng_summary_rule_add(struct eng *db, uint32_t volume, uint32_t sel_kind, const char *pattern,
                         const tsdb_summary_policy *pol, uint32_t flags, uint64_t *rule_id);
int eng_summary_rule_drop(struct eng *db, uint64_t rule_id);
int eng_summary_rule_list(struct eng *db, uint32_t volume, tsdb_summary_rule *out, size_t cap, size_t *count);
int lossy_apply_summary_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_summary_rule_marker(struct eng *db, const struct mk_lossy *ml);
int lossy_apply_summary_rule_drop_marker(struct eng *db, const struct mk_lossy *ml);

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
    LOSSY_MUT_FILTER_ROWS_ONLY,    /* filterrowsonly: restrict declared filter bounds to stored rows (A3) */
    LOSSY_MUT_SUMMARY_CROSS_PART,  /* summarycrosspart: skip partition_ms % interval_ms == 0 validation (§7.3) */
    LOSSY_MUT_SUM_OPEN,            /* sumopen: skip wtail/memtable close check during physical age rewrite (D3) */
    LOSSY_MUT_SUM_LATE,            /* sumlate: skip write horizon guard (D3/D6) */
    LOSSY_MUT_SUM_TWA,             /* sumtwa: corrupt TWA area/boundary across a summarized interval (D3) */
    LOSSY_MUT_SUM_PARTIAL_DEL,     /* sumpartialdel: skip partial-delete horizon guard (D3/D6) */
};
#ifdef TSDB_TEST_HOOKS
extern _Atomic int64_t eng_test_summary_min_horizon_ms;
int lossy_mutant_parse(const char *name);
void lossy_mutant_set(int mut);
int lossy_mutant_get(void);
#else
static inline int lossy_mutant_get(void) { return LOSSY_MUT_NONE; }
#endif

#endif
