/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side deadband / store-on-change and swinging-door compression filters.
 */
#include "tsdb_filter.h"

#include <math.h>
#include <stdio.h>
#include <string.h>

static bool is_valid_mode(tsdb_lossy_mode m)
{
    return m == TSDB_LOSSY_DEADBAND || m == TSDB_LOSSY_SWINGDOOR;
}

static bool gap_reached(int64_t ts, int64_t a_ts, int64_t max_gap_ms)
{
    if (max_gap_ms <= 0 || ts <= a_ts)
        return false;
    return ((uint64_t)ts - (uint64_t)a_ts) >= (uint64_t)max_gap_ms;
}

static void emit_pt(tsdb_filter *f, tsdb_filter_point *out, size_t cap, size_t *n, int64_t ts, double val, bool is_null)
{
    if (out && *n < cap) {
        out[*n].ts = ts;
        out[*n].val = val;
        out[*n].is_null = is_null;
    }
    f->stat.emitted++;
    (*n)++;
}

int tsdb_filter_cfg_validate(const tsdb_filter_cfg *cfg)
{
    if (!cfg)
        return TSDB_ERR_INVALID;
    if (!is_valid_mode(cfg->mode))
        return TSDB_ERR_INVALID;
    if (!isfinite(cfg->band) || !(cfg->band >= 0.0))
        return TSDB_ERR_INVALID;
    if (cfg->max_gap_ms < 0)
        return TSDB_ERR_INVALID;
    return 0;
}

int tsdb_filter_cfg_to_lossy(const tsdb_filter_cfg *cfg, int64_t from_ts, tsdb_lossy *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    int rc = tsdb_filter_cfg_validate(cfg);
    if (rc != 0)
        return rc;
    memset(out, 0, sizeof *out);
    out->mode = cfg->mode;
    out->exp = 0;
    out->band = cfg->band == 0.0 ? 0.0 : cfg->band; /* normalize -0.0 to +0.0 */
    out->from_ts = from_ts;
    out->max_gap_ms = cfg->max_gap_ms;
    return 0;
}

int tsdb_filter_init(tsdb_filter *f, const tsdb_filter_cfg *cfg)
{
    if (!f)
        return TSDB_ERR_INVALID;
    int rc = tsdb_filter_cfg_validate(cfg);
    if (rc != 0)
        return rc;
    memset(f, 0, sizeof *f);
    f->cfg.mode = cfg->mode;
    f->cfg.band = cfg->band == 0.0 ? 0.0 : cfg->band;
    f->cfg.max_gap_ms = cfg->max_gap_ms;
    f->slope_hi = INFINITY;
    f->slope_lo = -INFINITY;
    return 0;
}

void tsdb_filter_reset(tsdb_filter *f)
{
    if (!f)
        return;
    tsdb_filter_cfg cfg = f->cfg;
    memset(f, 0, sizeof *f);
    f->cfg = cfg;
    f->slope_hi = INFINITY;
    f->slope_lo = -INFINITY;
}

void tsdb_filter_stats(const tsdb_filter *f, tsdb_filter_stat *out)
{
    if (!out)
        return;
    if (!f) {
        memset(out, 0, sizeof *out);
        return;
    }
    *out = f->stat;
}

static size_t push_deadband(tsdb_filter *f, int64_t ts, double val, bool is_null, tsdb_filter_point *out, size_t cap)
{
    size_t n = 0;
    f->stat.seen++;
    if (is_null) {
        f->stat.nulls++;
        emit_pt(f, out, cap, &n, ts, NAN, true);
        f->has_anchor = false;
        return n;
    }
    if (!isfinite(val)) {
        emit_pt(f, out, cap, &n, ts, val, false);
        f->has_anchor = false;
        return n;
    }
    if (!f->has_anchor || ts <= f->last_ts) {
        emit_pt(f, out, cap, &n, ts, val, false);
        f->has_anchor = true;
        f->a_ts = ts;
        f->a_val = val;
        f->last_ts = ts;
        return n;
    }
    f->last_ts = ts;
    bool outside = fabs(val - f->a_val) > f->cfg.band;
    bool gap = gap_reached(ts, f->a_ts, f->cfg.max_gap_ms);
    if (outside || gap) {
        if (!outside && gap)
            f->stat.forced_gap++;
        emit_pt(f, out, cap, &n, ts, val, false);
        f->a_ts = ts;
        f->a_val = val;
    } else {
        f->stat.dropped++;
    }
    return n;
}

static size_t push_swingdoor(tsdb_filter *f, int64_t ts, double val, bool is_null, tsdb_filter_point *out, size_t cap)
{
    size_t n = 0;
    f->stat.seen++;
    if (is_null || !isfinite(val)) {
        if (is_null)
            f->stat.nulls++;
        if (f->has_pend) {
            emit_pt(f, out, cap, &n, f->p_ts, f->p_val, false);
            f->has_pend = false;
        }
        emit_pt(f, out, cap, &n, ts, is_null ? NAN : val, is_null);
        f->has_anchor = false;
        f->slope_hi = INFINITY;
        f->slope_lo = -INFINITY;
        return n;
    }
    if (!f->has_anchor) {
        emit_pt(f, out, cap, &n, ts, val, false);
        f->a_ts = ts;
        f->a_val = val;
        f->has_anchor = true;
        f->has_pend = false;
        f->slope_hi = INFINITY;
        f->slope_lo = -INFINITY;
        return n;
    }
    int64_t prev_ts = f->has_pend ? f->p_ts : f->a_ts;
    if (ts <= prev_ts) {
        if (f->has_pend) {
            emit_pt(f, out, cap, &n, f->p_ts, f->p_val, false);
            f->has_pend = false;
        }
        emit_pt(f, out, cap, &n, ts, val, false);
        f->a_ts = ts;
        f->a_val = val;
        f->slope_hi = INFINITY;
        f->slope_lo = -INFINITY;
        return n;
    }
    double band = f->cfg.band;
    double dt = (double)((uint64_t)ts - (uint64_t)f->a_ts);
    double s = (val - f->a_val) / dt;
    if (!isfinite(s)) {
        if (f->has_pend) {
            emit_pt(f, out, cap, &n, f->p_ts, f->p_val, false);
            f->has_pend = false;
        }
        emit_pt(f, out, cap, &n, ts, val, false);
        f->a_ts = ts;
        f->a_val = val;
        f->slope_hi = INFINITY;
        f->slope_lo = -INFINITY;
        return n;
    }
    double s_hi = ((val + band) - f->a_val) / dt;
    double s_lo = ((val - band) - f->a_val) / dt;
    if (s >= f->slope_lo && s <= f->slope_hi) {
        f->slope_hi = fmin(f->slope_hi, s_hi);
        f->slope_lo = fmax(f->slope_lo, s_lo);
        if (gap_reached(ts, f->a_ts, f->cfg.max_gap_ms)) {
            if (f->has_pend)
                f->stat.dropped++;
            f->stat.forced_gap++;
            emit_pt(f, out, cap, &n, ts, val, false);
            f->a_ts = ts;
            f->a_val = val;
            f->has_pend = false;
            f->slope_hi = INFINITY;
            f->slope_lo = -INFINITY;
        } else {
            if (f->has_pend)
                f->stat.dropped++;
            f->p_ts = ts;
            f->p_val = val;
            f->has_pend = true;
        }
    } else {
        if (f->has_pend) {
            emit_pt(f, out, cap, &n, f->p_ts, f->p_val, false);
            f->a_ts = f->p_ts;
            f->a_val = f->p_val;
            f->has_pend = false;
        }
        if (gap_reached(ts, f->a_ts, f->cfg.max_gap_ms)) {
            f->stat.forced_gap++;
            emit_pt(f, out, cap, &n, ts, val, false);
            f->a_ts = ts;
            f->a_val = val;
            f->slope_hi = INFINITY;
            f->slope_lo = -INFINITY;
        } else {
            double dt2 = (double)((uint64_t)ts - (uint64_t)f->a_ts);
            f->slope_hi = ((val + band) - f->a_val) / dt2;
            f->slope_lo = ((val - band) - f->a_val) / dt2;
            f->p_ts = ts;
            f->p_val = val;
            f->has_pend = true;
        }
    }
    return n;
}

static size_t push_common(tsdb_filter *f, int64_t ts, double val, bool is_null, tsdb_filter_point *out, size_t cap)
{
    if (!f)
        return 0;
    if (f->cfg.mode == TSDB_LOSSY_DEADBAND)
        return push_deadband(f, ts, val, is_null, out, cap);
    if (f->cfg.mode == TSDB_LOSSY_SWINGDOOR)
        return push_swingdoor(f, ts, val, is_null, out, cap);
    return 0;
}

size_t tsdb_filter_push_f64(tsdb_filter *f, int64_t ts, double val, tsdb_filter_point *out, size_t cap)
{
    return push_common(f, ts, val, false, out, cap);
}

size_t tsdb_filter_push_f32(tsdb_filter *f, int64_t ts, float val, tsdb_filter_point *out, size_t cap)
{
    return push_common(f, ts, (double)val, false, out, cap);
}

size_t tsdb_filter_push_null(tsdb_filter *f, int64_t ts, tsdb_filter_point *out, size_t cap)
{
    return push_common(f, ts, NAN, true, out, cap);
}

size_t tsdb_filter_flush(tsdb_filter *f, tsdb_filter_point *out, size_t cap)
{
    size_t n = 0;
    if (!f || f->cfg.mode != TSDB_LOSSY_SWINGDOOR || !f->has_pend)
        return 0;
    emit_pt(f, out, cap, &n, f->p_ts, f->p_val, false);
    f->a_ts = f->p_ts;
    f->a_val = f->p_val;
    f->has_pend = false;
    f->slope_hi = INFINITY;
    f->slope_lo = -INFINITY;
    return n;
}

static inline bool valid_bit_get(const uint8_t *valid, size_t i)
{
    if (!valid)
        return true;
    return ((valid[i >> 3] >> (i & 7u)) & 1u) != 0;
}

static inline void valid_bit_set(uint8_t *valid, size_t i, bool is_valid)
{
    if (!valid)
        return;
    uint8_t mask = (uint8_t)(1u << (i & 7u));
    if (is_valid)
        valid[i >> 3] |= mask;
    else
        valid[i >> 3] &= (uint8_t)~mask;
}

int tsdb_filter_batch_f64(tsdb_filter *f, const int64_t *ts, const double *vals, const uint8_t *valid, size_t n,
                          bool flush, int64_t *out_ts, double *out_vals, uint8_t *out_valid, size_t out_cap,
                          size_t *nout)
{
    if (!f || !nout)
        return TSDB_ERR_INVALID;
    *nout = 0;
    if (n > 0 && (!ts || !vals || (valid && !out_valid)))
        return TSDB_ERR_INVALID;
    if (out_cap > 0 && (!out_ts || !out_vals))
        return TSDB_ERR_INVALID;
    if (!is_valid_mode(f->cfg.mode))
        return TSDB_ERR_INVALID;
    if (n == SIZE_MAX)
        return TSDB_ERR_INVALID;
    size_t max_out = n + (f->has_pend ? 1u : 0u);
    if (out_cap < max_out)
        return TSDB_ERR_INVALID;

    size_t written = 0;
    tsdb_filter_point tmp[2];
    for (size_t i = 0; i < n; i++) {
        size_t k;
        if (valid_bit_get(valid, i))
            k = push_common(f, ts[i], vals[i], false, tmp, 2);
        else
            k = push_common(f, ts[i], NAN, true, tmp, 2);
        for (size_t j = 0; j < k; j++) {
            out_ts[written] = tmp[j].ts;
            out_vals[written] = tmp[j].val;
            valid_bit_set(out_valid, written, !tmp[j].is_null);
            written++;
        }
    }
    if (flush) {
        size_t k = tsdb_filter_flush(f, tmp, 2);
        for (size_t j = 0; j < k; j++) {
            out_ts[written] = tmp[j].ts;
            out_vals[written] = tmp[j].val;
            valid_bit_set(out_valid, written, !tmp[j].is_null);
            written++;
        }
    }
    *nout = written;
    return 0;
}

int tsdb_filter_batch_f32(tsdb_filter *f, const int64_t *ts, const float *vals, const uint8_t *valid, size_t n,
                          bool flush, int64_t *out_ts, float *out_vals, uint8_t *out_valid, size_t out_cap,
                          size_t *nout)
{
    if (!f || !nout)
        return TSDB_ERR_INVALID;
    *nout = 0;
    if (n > 0 && (!ts || !vals || (valid && !out_valid)))
        return TSDB_ERR_INVALID;
    if (out_cap > 0 && (!out_ts || !out_vals))
        return TSDB_ERR_INVALID;
    if (!is_valid_mode(f->cfg.mode))
        return TSDB_ERR_INVALID;
    if (n == SIZE_MAX)
        return TSDB_ERR_INVALID;
    size_t max_out = n + (f->has_pend ? 1u : 0u);
    if (out_cap < max_out)
        return TSDB_ERR_INVALID;

    size_t written = 0;
    tsdb_filter_point tmp[2];
    for (size_t i = 0; i < n; i++) {
        size_t k;
        if (valid_bit_get(valid, i))
            k = push_common(f, ts[i], (double)vals[i], false, tmp, 2);
        else
            k = push_common(f, ts[i], NAN, true, tmp, 2);
        for (size_t j = 0; j < k; j++) {
            out_ts[written] = tmp[j].ts;
            out_vals[written] = tmp[j].is_null ? NAN : (float)tmp[j].val;
            valid_bit_set(out_valid, written, !tmp[j].is_null);
            written++;
        }
    }
    if (flush) {
        size_t k = tsdb_filter_flush(f, tmp, 2);
        for (size_t j = 0; j < k; j++) {
            out_ts[written] = tmp[j].ts;
            out_vals[written] = tmp[j].is_null ? NAN : (float)tmp[j].val;
            valid_bit_set(out_valid, written, !tmp[j].is_null);
            written++;
        }
    }
    *nout = written;
    return 0;
}

const char *tsdb_filter_query_warning(const tsdb_query_stats *st, char *buf, size_t cap)
{
    if (buf && cap > 0)
        buf[0] = '\0';
    if (!st)
        return NULL;
    uint32_t fl = st->lossy_flags & (TSDB_LOSSY_F_DEADBAND | TSDB_LOSSY_F_SWINGDOOR);
    if (fl == 0)
        return NULL;
    const char *msg;
    if (fl == (TSDB_LOSSY_F_DEADBAND | TSDB_LOSSY_F_SWINGDOOR)) {
        msg = "warning: series span includes client-side deadband and swinging-door filtering; "
              "counts, sums, and plain means reflect stored points only (use TWA for averages)";
    } else if (fl & TSDB_LOSSY_F_DEADBAND) {
        msg = "warning: series span includes client-side deadband filtering; "
              "counts, sums, and plain means reflect stored points only (use TWA for averages)";
    } else {
        msg = "warning: series span includes client-side swinging-door filtering; "
              "counts, sums, and plain means reflect stored points only (use TWA for averages)";
    }
    if (buf && cap > 0) {
        snprintf(buf, cap, "%s", msg);
        return buf;
    }
    return msg;
}
