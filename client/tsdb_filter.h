/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side deadband / store-on-change and swinging-door compression filters.
 *
 * Canonical algorithm matching tests/data/lossy_filter_vectors.json bit-for-bit.
 * Pair with tsdbc_series_create_filtered() / tsdbc_filter_declare() (or
 * tsdbc_spool_set_filter()) so the server records the declared filter metadata
 * and flags query results via tsdb_query_stats.lossy_flags.
 */
#ifndef TSDB_FILTER_H
#define TSDB_FILTER_H

#include "tsdb.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tsdb_filter_cfg {
    tsdb_lossy_mode mode; /* TSDB_LOSSY_DEADBAND or TSDB_LOSSY_SWINGDOOR */
    double band;          /* >= 0.0 (0.0 = exact store-on-change / exact linear) */
    int64_t max_gap_ms;   /* >= 0 (0 = unbounded) */
} tsdb_filter_cfg;

typedef struct tsdb_filter_point {
    int64_t ts;
    double val;
    bool is_null;
} tsdb_filter_point;

typedef struct tsdb_filter_stat {
    uint64_t seen;
    uint64_t emitted;
    uint64_t dropped;
    uint64_t forced_gap;
    uint64_t nulls;
} tsdb_filter_stat;

typedef struct tsdb_filter {
    tsdb_filter_cfg cfg;
    bool has_anchor;
    bool has_pend;
    int64_t a_ts;
    double a_val;
    int64_t p_ts;
    double p_val;
    int64_t last_ts;
    double slope_hi;
    double slope_lo;
    tsdb_filter_stat stat;
} tsdb_filter;

/* Validates cfg (mode is DEADBAND or SWINGDOOR, band is finite and >= 0.0, max_gap_ms >= 0). */
int tsdb_filter_cfg_validate(const tsdb_filter_cfg *cfg);

/* Converts cfg to a tsdb_lossy wire/API declaration with the given from_ts. */
int tsdb_filter_cfg_to_lossy(const tsdb_filter_cfg *cfg, int64_t from_ts, tsdb_lossy *out);

/* Initializes a per-series streaming filter. Returns 0 or TSDB_ERR_INVALID. */
int tsdb_filter_init(tsdb_filter *f, const tsdb_filter_cfg *cfg);

/* Resets streaming state and counters while preserving cfg. */
void tsdb_filter_reset(tsdb_filter *f);

/* Copies current filter statistics into *out. */
void tsdb_filter_stats(const tsdb_filter *f, tsdb_filter_stat *out);

/* Streaming push calls. Each emits 0, 1, or 2 points into out[0..cap) (cap >= 2 covers every call)
 * and returns the number of points emitted. */
size_t tsdb_filter_push_f64(tsdb_filter *f, int64_t ts, double val, tsdb_filter_point *out, size_t cap);
size_t tsdb_filter_push_f32(tsdb_filter *f, int64_t ts, float val, tsdb_filter_point *out, size_t cap);
size_t tsdb_filter_push_null(tsdb_filter *f, int64_t ts, tsdb_filter_point *out, size_t cap);

/* Flushes any pending swinging-door point (0 or 1 point emitted). Always returns 0 for deadband. */
size_t tsdb_filter_flush(tsdb_filter *f, tsdb_filter_point *out, size_t cap);

/* Batch helpers for n samples with optional LSB-first validity bitmap (NULL = all valid).
 * out_cap must be large enough for the emitted points (n + 1 is always sufficient).
 * out_valid may be NULL if the caller does not have nulls (or valid == NULL).
 * Returns 0 on success with *nout set, or TSDB_ERR_INVALID on bad arguments / insufficient out_cap. */
int tsdb_filter_batch_f64(tsdb_filter *f, const int64_t *ts, const double *vals, const uint8_t *valid, size_t n,
                          bool flush, int64_t *out_ts, double *out_vals, uint8_t *out_valid, size_t out_cap,
                          size_t *nout);
int tsdb_filter_batch_f32(tsdb_filter *f, const int64_t *ts, const float *vals, const uint8_t *valid, size_t n,
                          bool flush, int64_t *out_ts, float *out_vals, uint8_t *out_valid, size_t out_cap,
                          size_t *nout);

/* Returns a plain warning string if st->lossy_flags includes TSDB_LOSSY_F_DEADBAND or
 * TSDB_LOSSY_F_SWINGDOOR (suggesting TWA for counts, sums, and plain means), or NULL otherwise.
 * If buf != NULL && cap > 0, writes the NUL-terminated warning (or "") into buf and returns buf
 * when warning is present. */
const char *tsdb_filter_query_warning(const tsdb_query_stats *st, char *buf, size_t cap);

#ifdef __cplusplus
}
#endif

#endif
