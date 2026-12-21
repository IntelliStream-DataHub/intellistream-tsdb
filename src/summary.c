/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Canonical age-based summary accumulator, horizon alignment, and logical-view
 * iterator (docs/design-lossy.md §7.2-7.4, Phase D Milestone D2).
 */
#include "summary.h"
#include "busguard.h"
#include "fpmode.h"
#include "lossy.h"

#include <inttypes.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static inline double sum_slot_to_double(int type, uint64_t slot)
{
    switch (type) {
    case TSDB_FLOAT32: {
        uint32_t u = (uint32_t)slot;
        float f;
        memcpy(&f, &u, 4);
        return (double)f;
    }
    case TSDB_FLOAT64: {
        double d;
        memcpy(&d, &slot, 8);
        return d;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        int64_t i;
        memcpy(&i, &slot, 8);
        return (double)i;
    }
    default: return (double)(uint32_t)slot;
    }
}

static inline uint64_t sum_double_to_slot(int type, double d)
{
    switch (type) {
    case TSDB_FLOAT32: {
        float f = (float)d;
        uint32_t u;
        memcpy(&u, &f, 4);
        return (uint64_t)u;
    }
    case TSDB_FLOAT64: {
        uint64_t u;
        memcpy(&u, &d, 8);
        return u;
    }
    default: {
        int64_t i = (int64_t)d;
        uint64_t u;
        memcpy(&u, &i, 8);
        return u;
    }
    }
}

int64_t summary_horizon_ms(const eng *db, uint32_t sid, int64_t now, int64_t *interval_out)
{
    if (interval_out)
        *interval_out = 0;
    if (LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return INT64_MIN;
    int64_t after = 0, iv = 0;
    pthread_rwlock_rdlock(&((eng *)db)->lossy_rw);
    if (sid < db->lossy.sum_cap) {
        after = db->lossy.sum[sid].summarize_after_ms;
        iv = db->lossy.sum[sid].interval_ms;
    }
    pthread_rwlock_unlock(&((eng *)db)->lossy_rw);
    if (after <= 0 || iv <= 0)
        return INT64_MIN;
    if (interval_out)
        *interval_out = iv;
    int64_t raw = sat_add(now, -after);
    if (raw == INT64_MIN)
        return INT64_MIN;
    return summary_iv_start(raw, iv);
}

int64_t summary_locked_iv_ms(const eng *db, uint32_t sid)
{
    if (LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
    int64_t iv = 0;
    pthread_rwlock_rdlock(&((eng *)db)->lossy_rw);
    if (sid < db->lossy.sum_cap)
        iv = db->lossy.sum[sid].locked_interval_ms;
    pthread_rwlock_unlock(&((eng *)db)->lossy_rw);
    return iv;
}

typedef struct sum_iv_span {
    int64_t lo, hi; /* [lo, hi) */
} sum_iv_span;

typedef struct sum_chk_entry {
    uint32_t sid;
    int64_t iv;
    int64_t phys_max;
    int64_t min_ts, max_ts;
} sum_chk_entry;

enum { SUM_PHYS_BATCH = 64 };

typedef struct sum_phys_walk_arg {
    const part *p;
    uint32_t next_run;
    uint32_t sids[SUM_PHYS_BATCH];
    int64_t ts_max[SUM_PHYS_BATCH];
    size_t nhits;
} sum_phys_walk_arg;

/* Allocation-free & lock-free inside bg_run: fills up to SUM_PHYS_BATCH hits per chunk. */
static int sum_phys_walk(void *v)
{
    sum_phys_walk_arg *a = v;
    const part *p = a->p;
    a->nhits = 0;
    while (a->next_run < p->ix.nruns && a->nhits < SUM_PHYS_BATCH) {
        uint32_t r = a->next_run++;
        uint32_t g0 = gix_rstart(&p->ix, r);
        uint32_t g1 = r + 1 < p->ix.nruns ? gix_rstart(&p->ix, r + 1) : p->ng;
        int64_t mx = INT64_MIN;
        bool found = false;
        for (uint32_t g = g0; g < g1; g++) {
            if (!gx_is_summary(p, g))
                continue;
            int64_t gmax = gx_ts_max(p, g);
            if (!found || gmax > mx)
                mx = gmax;
            found = true;
        }
        if (found) {
            a->sids[a->nhits] = p->ix.rser[r];
            a->ts_max[a->nhits] = mx;
            a->nhits++;
        }
    }
    return 0;
}

void summary_note_phys_part_locked(eng *db, const part *p)
{
    if (!p || !p->ng || !p->ix.nruns || !gix_may_have_summary(p))
        return;
    sum_phys_walk_arg a = {.p = p, .next_run = 0, .nhits = 0};
    while (a.next_run < p->ix.nruns) {
        if (bg_run(p, "summary phys note", sum_phys_walk, &a) != 0)
            return;
        if (a.nhits > 0)
            summary_note_phys_batch(db, a.sids, a.ts_max, a.nhits);
    }
}

static size_t sum_chk_find_sorted(const sum_chk_entry *ents, size_t n, uint32_t sid)
{
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (ents[mid].sid < sid)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

static void sum_get_meta_locked(const eng *db, uint32_t sid, int64_t now, int64_t *hor_out, int64_t *iv_out,
                                int64_t *liv_out, int64_t *pmax_out)
{
    int64_t after = 0, iv = 0, liv = 0, pmax = INT64_MIN;
    if (sid < db->lossy.sum_cap) {
        after = db->lossy.sum[sid].summarize_after_ms;
        iv = db->lossy.sum[sid].interval_ms;
        liv = db->lossy.sum[sid].locked_interval_ms;
        pmax = db->lossy.sum[sid].phys_sum_max_ts;
    }
    if (after > 0 && iv > 0) {
        int64_t raw = sat_add(now, -after);
        *hor_out = raw == INT64_MIN ? INT64_MIN : summary_iv_start(raw, iv);
        *iv_out = iv;
    } else {
        *hor_out = INT64_MIN;
        *iv_out = 0;
    }
    *liv_out = liv;
    *pmax_out = pmax;
}

/* Fast check holding lossy_rw rdlock ONLY (never takes db->lock).
 * Returns 0 if safe, TSDB_ERR_SUMMARIZED if below active horizon, or 1 if a physical GT_SUMMARY may overlap. */
int summary_check_write_fast(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n)
{
    if (n == 0 || LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
#ifdef TSDB_TEST_HOOKS
    if (UNLIKELY(lossy_mutant_get() == LOSSY_MUT_SUM_LATE))
        return 0;
#endif
    int64_t now = eng_now_ms(db);
    int rc = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (!series) {
        int64_t hor = INT64_MIN, iv = 0, liv = 0, pmax = INT64_MIN;
        sum_get_meta_locked(db, cs, now, &hor, &iv, &liv, &pmax);
        if (iv <= 0 && liv <= 0 && pmax == INT64_MIN) {
            pthread_rwlock_unlock(&db->lossy_rw);
            return 0;
        }
        int64_t min_ts = ts[0];
        for (size_t i = 0; i < n; i++) {
            if (iv > 0 && hor > INT64_MIN && ts[i] < hor) {
                rc = TSDB_ERR_SUMMARIZED;
                break;
            }
            if (ts[i] < min_ts)
                min_ts = ts[i];
        }
        if (rc == 0 && pmax > INT64_MIN) {
            int64_t eff_iv = iv > 0 ? iv : liv;
            int64_t phys_hi = eff_iv > 0 ? summary_iv_end(pmax, eff_iv) : sat_add(pmax, 1);
            if (min_ts < phys_hi)
                rc = 1;
        }
    } else {
        uint32_t last_sid = UINT32_MAX;
        int64_t last_hor = INT64_MIN, last_iv = 0, last_liv = 0, last_pmax = INT64_MIN;
        for (size_t i = 0; i < n; i++) {
            uint32_t sid = series[i];
            if (sid != last_sid) {
                last_sid = sid;
                sum_get_meta_locked(db, sid, now, &last_hor, &last_iv, &last_liv, &last_pmax);
            }
            if (last_iv > 0 && last_hor > INT64_MIN && ts[i] < last_hor) {
                rc = TSDB_ERR_SUMMARIZED;
                break;
            }
            if (last_pmax > INT64_MIN) {
                int64_t eff_iv = last_iv > 0 ? last_iv : last_liv;
                int64_t phys_hi = eff_iv > 0 ? summary_iv_end(last_pmax, eff_iv) : sat_add(last_pmax, 1);
                if (ts[i] < phys_hi)
                    rc = 1;
            }
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return rc;
}

static int sum_span_cmp(const void *a, const void *b)
{
    const sum_iv_span *sa = a, *sb = b;
    return sa->lo < sb->lo ? -1 : sa->lo > sb->lo ? 1 : 0;
}

/* Collects physical GT_SUMMARY intervals of `sid` overlapping [qlo, qhi). Caller must NOT hold db->lock. */
static int summary_collect_phys_spans(eng *db, uint32_t sid, int64_t qlo, int64_t qhi, int64_t iv,
                                      sum_iv_span **out, size_t *out_n)
{
    *out = NULL;
    *out_n = 0;
    int64_t slo = iv > 0 ? summary_iv_start(qlo, iv) : qlo;
    int64_t shi = iv > 0 ? summary_iv_end(qhi, iv) : sat_add(qhi, 1);
    sum_iv_span *spans = NULL;
    size_t n = 0, cap = 0;
    int rc = 0;

    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; rc == 0 && i < db->nparts; i++) {
        part *p = db->parts[i];
        if (p->max_ts < slo || p->min_ts >= shi || !gix_may_have_summary(p))
            continue;
        uint32_t gi = 0, gj = 0;
        rc = part_find_g(p, "summary", false, sid, slo, shi, &gi, &gj);
        for (uint32_t g = gi; rc == 0 && g < gj; g++) {
            granule gl;
            if ((rc = gx_load_g(p, "summary", g, GW_LOC | GW_TWEND, &gl)) != 0)
                break;
            if (!granule_is_summary(&gl))
                continue;
            int64_t ivs = iv > 0 ? summary_iv_start(gl.ts_min, iv) : gl.ts_min;
            int64_t ive = iv > 0 ? summary_iv_end(gl.ts_min, iv) : sat_add(gl.ts_max, 1);
            if (gl.ts_max >= ive)
                ive = sat_add(gl.ts_max, 1);
            if (n == cap) {
                size_t nc = cap ? cap * 2 : 8;
                sum_iv_span *x = realloc(spans, nc * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                spans = x;
                cap = nc;
            }
            spans[n++] = (sum_iv_span){.lo = ivs, .hi = ive};
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (rc != 0) {
        free(spans);
        return rc;
    }
    if (n > 1)
        qsort(spans, n, sizeof *spans, sum_span_cmp);
    *out = spans;
    *out_n = n;
    return 0;
}

static bool sum_spans_hit(const sum_iv_span *spans, size_t nspans, int64_t ts)
{
    size_t lo = 0, hi = nspans;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (spans[mid].hi <= ts)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < nspans && ts >= spans[lo].lo && ts < spans[lo].hi;
}

int summary_check_write(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n)
{
    if (n == 0 || LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
#ifdef TSDB_TEST_HOOKS
    if (UNLIKELY(lossy_mutant_get() == LOSSY_MUT_SUM_LATE))
        return 0;
#endif
    int64_t now = eng_now_ms(db);
    if (!series) {
        int64_t hor = INT64_MIN, sum_iv = 0, locked_iv = 0, phys_max = INT64_MIN;
        pthread_rwlock_rdlock(&db->lossy_rw);
        sum_get_meta_locked(db, cs, now, &hor, &sum_iv, &locked_iv, &phys_max);
        pthread_rwlock_unlock(&db->lossy_rw);
        if (sum_iv <= 0 && locked_iv <= 0 && phys_max == INT64_MIN)
            return 0;
        int64_t min_ts = ts[0], max_ts = ts[0];
        for (size_t i = 0; i < n; i++) {
            if (sum_iv > 0 && hor > INT64_MIN && ts[i] < hor)
                return TSDB_ERR_SUMMARIZED;
            if (ts[i] < min_ts)
                min_ts = ts[i];
            if (ts[i] > max_ts)
                max_ts = ts[i];
        }
        /* Fast exit: zero db->lock unless phys_sum_max_ts can actually overlap batch! */
        if (phys_max == INT64_MIN)
            return 0;
        int64_t iv = sum_iv > 0 ? sum_iv : locked_iv;
        int64_t phys_hi = iv > 0 ? summary_iv_end(phys_max, iv) : sat_add(phys_max, 1);
        if (min_ts >= phys_hi)
            return 0;
        sum_iv_span *spans = NULL;
        size_t nspans = 0;
        int rc = summary_collect_phys_spans(db, cs, min_ts, max_ts, iv, &spans, &nspans);
        if (rc != 0)
            return rc;
        if (nspans > 0) {
            for (size_t i = 0; i < n; i++) {
                if (sum_spans_hit(spans, nspans, ts[i])) {
                    rc = TSDB_ERR_SUMMARIZED;
                    break;
                }
            }
        }
        free(spans);
        return rc;
    }

    sum_chk_entry *ents = NULL;
    size_t nents = 0, cap = 0;
    uint32_t last_sid = UINT32_MAX;
    int64_t last_hor = INT64_MIN, last_iv = 0, last_liv = 0, last_pmax = INT64_MIN;
    int rc = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    for (size_t i = 0; i < n; i++) {
        uint32_t sid = series[i];
        if (sid != last_sid) {
            last_sid = sid;
            sum_get_meta_locked(db, sid, now, &last_hor, &last_iv, &last_liv, &last_pmax);
        }
        if (last_iv > 0 && last_hor > INT64_MIN && ts[i] < last_hor) {
            rc = TSDB_ERR_SUMMARIZED;
            break;
        }
        if (last_pmax == INT64_MIN)
            continue;
        int64_t eff_iv = last_iv > 0 ? last_iv : last_liv;
        int64_t phys_hi = eff_iv > 0 ? summary_iv_end(last_pmax, eff_iv) : sat_add(last_pmax, 1);
        if (ts[i] >= phys_hi)
            continue;
        size_t idx = sum_chk_find_sorted(ents, nents, sid);
        if (idx == nents || ents[idx].sid != sid) {
            if (nents == cap) {
                size_t nc = cap ? cap * 2 : 8;
                sum_chk_entry *x = realloc(ents, nc * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                ents = x;
                cap = nc;
            }
            if (idx < nents)
                memmove(ents + idx + 1, ents + idx, (nents - idx) * sizeof *ents);
            ents[idx] = (sum_chk_entry){
                .sid = sid,
                .iv = eff_iv,
                .phys_max = last_pmax,
                .min_ts = ts[i],
                .max_ts = ts[i],
            };
            nents++;
        } else {
            if (ts[i] < ents[idx].min_ts)
                ents[idx].min_ts = ts[i];
            if (ts[i] > ents[idx].max_ts)
                ents[idx].max_ts = ts[i];
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0 || nents == 0) {
        free(ents);
        return rc;
    }

    /* Collect spans once per candidate series (O(nents)), then check all rows in ONE pass (O(n log nents)). */
    typedef struct {
        sum_iv_span *spans;
        size_t nspans;
    } span_vec;
    span_vec *svecs = calloc(nents, sizeof *svecs);
    if (!svecs) {
        free(ents);
        return TSDB_ERR_NOMEM;
    }
    bool any_spans = false;
    for (size_t j = 0; rc == 0 && j < nents; j++) {
        rc = summary_collect_phys_spans(db, ents[j].sid, ents[j].min_ts, ents[j].max_ts, ents[j].iv, &svecs[j].spans,
                                        &svecs[j].nspans);
        if (svecs[j].nspans > 0)
            any_spans = true;
    }
    if (rc == 0 && any_spans) {
        for (size_t i = 0; i < n; i++) {
            size_t idx = sum_chk_find_sorted(ents, nents, series[i]);
            if (idx < nents && ents[idx].sid == series[i] && svecs[idx].nspans > 0 &&
                sum_spans_hit(svecs[idx].spans, svecs[idx].nspans, ts[i])) {
                rc = TSDB_ERR_SUMMARIZED;
                break;
            }
        }
    }
    for (size_t j = 0; j < nents; j++)
        free(svecs[j].spans);
    free(svecs);
    free(ents);
    return rc;
}

int summary_check_delete(eng *db, uint32_t series, int64_t start, int64_t end)
{
    if (start >= end || LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
#ifdef TSDB_TEST_HOOKS
    if (UNLIKELY(lossy_mutant_get() == LOSSY_MUT_SUM_PARTIAL_DEL))
        return 0;
#endif
    int64_t now = eng_now_ms(db);
    int64_t hor = INT64_MIN, sum_iv = 0, locked_iv = 0, phys_max = INT64_MIN;
    pthread_rwlock_rdlock(&db->lossy_rw);
    sum_get_meta_locked(db, series, now, &hor, &sum_iv, &locked_iv, &phys_max);
    pthread_rwlock_unlock(&db->lossy_rw);
    if (sum_iv <= 0 && locked_iv <= 0 && phys_max == INT64_MIN)
        return 0;
    if (sum_iv > 0 && hor > INT64_MIN) {
        if (start < hor && start != INT64_MIN && summary_iv_start(start, sum_iv) != start)
            return TSDB_ERR_SUMMARIZED;
        if (end < hor && summary_iv_start(end, sum_iv) != end)
            return TSDB_ERR_SUMMARIZED;
    }
    /* Fast exit: zero db->lock when no physical summary can overlap [start, end). */
    if (phys_max == INT64_MIN)
        return 0;
    int64_t iv = sum_iv > 0 ? sum_iv : locked_iv;
    int64_t phys_hi = iv > 0 ? summary_iv_end(phys_max, iv) : sat_add(phys_max, 1);
    if (start >= phys_hi)
        return 0;
    sum_iv_span *spans = NULL;
    size_t nspans = 0;
    int rc = summary_collect_phys_spans(db, series, start, end > INT64_MIN ? end - 1 : INT64_MIN, iv, &spans, &nspans);
    if (rc != 0)
        return rc;
    for (size_t s = 0; s < nspans; s++) {
        if (start < spans[s].hi && end > spans[s].lo) {
            if (start > spans[s].lo || end < spans[s].hi) {
                rc = TSDB_ERR_SUMMARIZED;
                break;
            }
        }
    }
    free(spans);
    return rc;
}

bool summary_snap_may_have_physical(const snapshot *sn)
{
    for (size_t i = 0; i < sn->np; i++) {
        if (sn->gi[i] >= sn->gj[i])
            continue;
        if (gix_may_have_summary(sn->parts[i]))
            return true;
    }
    return false;
}

void summary_expand_bounds(int64_t cutoff, int64_t sum_horizon, int64_t sum_iv, int64_t q_start, int64_t q_end,
                           int64_t *eff_cutoff, int64_t *snap_lo, int64_t *snap_hi)
{
    int64_t ec = cutoff;
    int64_t lo = q_start;
    int64_t hi = q_end;
    if (sum_iv > 0 && sum_horizon > INT64_MIN) {
        if (cutoff > INT64_MIN && cutoff < sum_horizon) {
            ec = summary_iv_start(cutoff, sum_iv);
        }
        if (lo < sum_horizon)
            lo = summary_iv_start(lo, sum_iv);
        if (lo < ec)
            lo = ec;
        if (hi > INT64_MIN && hi - 1 < sum_horizon) {
            int64_t iv_e = summary_iv_end(hi - 1, sum_iv);
            if (iv_e > hi)
                hi = iv_e;
        }
    } else if (lo < ec) {
        lo = ec;
    }
    if (eff_cutoff)
        *eff_cutoff = ec;
    if (snap_lo)
        *snap_lo = lo;
    if (snap_hi)
        *snap_hi = hi;
}

void summary_acc_init(summary_acc *acc, int type)
{
    memset(acc, 0, sizeof *acc);
    acc->type = type;
    acc->strict_ts = true;
    agg_init(&acc->agg, type);
    agg_dev_init(&acc->dev);
}

static __attribute__((noinline)) void summary_acc_push_nearest(summary_acc *acc, int64_t ts, uint64_t slot)
{
    uint64_t null_slot = type_null(acc->type);
    bool is_null = (slot == null_slot);
    double val = is_null ? 0.0 : sum_slot_to_double(acc->type, slot);

    if (!acc->has_first) {
        acc->has_first = true;
        acc->ts_min = ts;
        acc->first_null = is_null;
        acc->first_bits = is_null ? null_slot : slot;
        acc->tw_first = is_null ? 0.0 : val;
    } else {
        if (ts == acc->prev_ts)
            acc->strict_ts = false;
        uint64_t dt = (uint64_t)ts - (uint64_t)acc->prev_ts;
        if (dt > acc->tw_max_gap)
            acc->tw_max_gap = dt;
        if (dt > 0 && !acc->prev_null) {
            acc->tw_step += acc->prev_val * (double)dt;
            acc->tw_step_ms += dt;
            if (!is_null) {
                acc->tw_lin += (acc->prev_val + val) * 0.5 * (double)dt;
                acc->tw_lin_ms += dt;
            }
        }
    }

    acc->ts_max = ts;
    acc->last_null = is_null;
    acc->last_bits = is_null ? null_slot : slot;
    acc->tw_last = is_null ? 0.0 : val;
    acc->has_prev = true;
    acc->prev_ts = ts;
    acc->prev_null = is_null;
    acc->prev_val = val;

    acc->count++;
    acc->agg.rows++;
    if (is_null) {
        acc->nulls++;
        return;
    }

    acc->has_lnn = true;
    acc->lnn_ts = ts;
    acc->lnn_bits = slot;
    acc->agg.count++;

    if (acc->type == TSDB_FLOAT32 || acc->type == TSDB_FLOAT64) {
        double sum_before = acc->agg.sum;
        acc->agg.sum = canon_nan(sum_before + val);
        if (isnan(val)) {
            acc->m2 = nan_canonical();
        } else {
            if (val < acc->agg.min)
                acc->agg.min = val;
            if (val > acc->agg.max)
                acc->agg.max = val;
            if (!isfinite(val) || !isfinite(acc->agg.sum)) {
                acc->m2 = nan_canonical();
            } else if (acc->agg.count == 1) {
                acc->mean = val;
                acc->m2 = 0.0;
            } else if (!isnan(acc->m2)) {
                double delta = val - acc->mean;
                acc->mean += delta / (double)acc->agg.count;
                double delta2 = val - acc->mean;
                acc->m2 += delta * delta2;
                if (acc->m2 < 0.0)
                    acc->m2 = 0.0;
                else if (isnan(acc->m2))
                    acc->m2 = nan_canonical();
            }
        }
    } else if (type_is_int(acc->type)) {
        int64_t x;
        memcpy(&x, &slot, 8);
        acc->agg.isum += x;
        if (x < acc->agg.imin)
            acc->agg.imin = x;
        if (x > acc->agg.imax)
            acc->agg.imax = x;
        uint64_t u = x < 0 ? 0 - (uint64_t)x : (uint64_t)x;
        unsigned __int128 sq = (unsigned __int128)u * u;
        acc->dev.isq_hi += __builtin_add_overflow(acc->dev.isq, sq, &acc->dev.isq);
    }
}

void summary_acc_push(summary_acc *acc, int64_t ts, uint64_t slot)
{
    fp_mode m = fp_nearest();
    summary_acc_push_nearest(acc, ts, slot);
    fp_restore(m);
}

static __attribute__((noinline)) bool summary_acc_finish_nearest(const summary_acc *acc, granule *out)
{
    memset(out, 0, sizeof *out);
    if (acc->count == 0)
        return false;
    out->ts_min = acc->ts_min;
    out->ts_max = acc->ts_max;
    out->count = (uint32_t)(acc->count > UINT32_MAX ? UINT32_MAX : acc->count);
    out->nulls = (uint32_t)(acc->nulls > UINT32_MAX ? UINT32_MAX : acc->nulls);
    if (acc->type == TSDB_FLOAT32 || acc->type == TSDB_FLOAT64) {
        out->fmin = acc->agg.min;
        out->fmax = acc->agg.max;
        /* Canonicalize signed zero (-0.0 -> +0.0) identically to values.c tiny_n. */
        out->fsum = canon_nan(acc->agg.sum + 0.0);
        out->fm2 = canon_nan(acc->m2);
        out->isum_hi = 0;
        out->isq1 = out->isq2 = 0;
    } else if (type_is_int(acc->type)) {
        out->imin = acc->agg.imin;
        out->imax = acc->agg.imax;
        out->isum_lo = (uint64_t)acc->agg.isum;
        out->isum_hi = (int64_t)(acc->agg.isum >> 64);
        out->isq0 = (uint64_t)acc->dev.isq;
        out->isq1 = (uint64_t)(acc->dev.isq >> 64);
        out->isq2 = acc->dev.isq_hi;
    }
    out->tw_first = acc->tw_first;
    out->tw_last = acc->tw_last;
    out->tw_step = canon_nan(acc->tw_step);
    out->tw_lin = canon_nan(acc->tw_lin);
    out->tw_step_ms = acc->tw_step_ms;
    out->tw_lin_ms = acc->tw_lin_ms;
    out->tw_gap = acc->tw_max_gap > UINT32_MAX ? UINT32_MAX : (uint32_t)acc->tw_max_gap;
    uint32_t fl = GT_SUMMARY;
    if (acc->first_null)
        fl |= GT_FIRST_NULL;
    if (acc->last_null)
        fl |= GT_LAST_NULL;
    if (acc->strict_ts)
        fl |= GT_STRICT_TS;
    out->tw_flags = fl;
    out->sum_first_bits = acc->first_bits;
    out->sum_last_bits = acc->last_bits;
    if ((fl & GT_LAST_NULL) && acc->nulls < acc->count && acc->has_lnn) {
        out->sum_lnn_delta = (uint64_t)out->ts_max - (uint64_t)acc->lnn_ts;
        out->sum_lnn_bits = acc->lnn_bits;
    }
    return granule_summary_valid(out);
}

bool summary_acc_finish(const summary_acc *acc, granule *out)
{
    fp_mode m = fp_nearest();
    bool ok = summary_acc_finish_nearest(acc, out);
    fp_restore(m);
    return ok;
}

void summary_list_free(summary_list *l)
{
    free(l->e);
    l->e = NULL;
    l->n = 0;
    l->cap = 0;
}

static int summary_list_push(summary_list *l, const summary_entry *ent)
{
    if (l->n == l->cap) {
        size_t nc = l->cap ? l->cap * 2 : 16;
        summary_entry *ne = realloc(l->e, nc * sizeof *ne);
        if (!ne)
            return TSDB_ERR_NOMEM;
        l->e = ne;
        l->cap = nc;
    }
    l->e[l->n++] = *ent;
    return 0;
}

typedef struct sum_stream_ctx {
    int type;
    size_t w;
    int64_t sum_iv;
    int64_t cutoff;
    int64_t q_start, q_end;
    bool clip_to_query;
    bool have_iv;
    int64_t cur_iv_start, cur_iv_end;
    summary_acc acc;
    summary_list *out;
    int err;
} sum_stream_ctx;

static int sum_stream_flush(sum_stream_ctx *sc)
{
    if (!sc->have_iv || sc->acc.count == 0) {
        sc->have_iv = false;
        return 0;
    }
    if (sc->cur_iv_end <= sc->cutoff) {
        sc->have_iv = false;
        return 0;
    }
    if (sc->clip_to_query && (sc->cur_iv_end <= sc->q_start || sc->cur_iv_start >= sc->q_end)) {
        sc->have_iv = false;
        return 0;
    }
    summary_entry ent;
    memset(&ent, 0, sizeof ent);
    ent.iv_start = sc->cur_iv_start;
    ent.iv_end = sc->cur_iv_end;
    ent.from_physical = false;
    if (!summary_acc_finish(&sc->acc, &ent.g)) {
        sc->have_iv = false;
        return TSDB_ERR_CORRUPT;
    }
    sc->have_iv = false;
    return summary_list_push(sc->out, &ent);
}

static int sum_stream_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    sum_stream_ctx *sc = ctx;
    const uint8_t *vb = v;
    for (size_t i = 0; i < n; i++) {
        int64_t t = ts[i];
        int64_t ivs = summary_iv_start(t, sc->sum_iv);
        if (!sc->have_iv || ivs != sc->cur_iv_start) {
            int rc = sum_stream_flush(sc);
            if (rc) {
                sc->err = rc;
                return 1;
            }
            sc->have_iv = true;
            sc->cur_iv_start = ivs;
            sc->cur_iv_end = sat_add(ivs, sc->sum_iv);
            summary_acc_init(&sc->acc, sc->type);
        }
        uint64_t slot = slot_get(vb, sc->w, i);
        summary_acc_push(&sc->acc, t, slot);
    }
    return 0;
}

static int cmp_sum_entry(const void *a, const void *b)
{
    const summary_entry *x = a, *y = b;
    if (x->g.ts_min != y->g.ts_min)
        return x->g.ts_min < y->g.ts_min ? -1 : 1;
    if (x->g.ts_max != y->g.ts_max)
        return x->g.ts_max < y->g.ts_max ? -1 : 1;
    return (x->from_physical < y->from_physical) - (x->from_physical > y->from_physical);
}

static int sum_src_reserve(sum_src_vec *v)
{
    if (v->n < v->cap)
        return 0;
    size_t nc;
    if (v->cap == 0)
        nc = 16;
    else if (v->cap > SIZE_MAX / 2 / sizeof *v->s)
        return TSDB_ERR_NOMEM;
    else
        nc = v->cap * 2;
    src *ns = realloc(v->s, nc * sizeof *ns);
    if (!ns)
        return TSDB_ERR_NOMEM;
    v->s = ns;
    v->cap = nc;
    return 0;
}

int sum_src_push_part(sum_src_vec *v, const part *p, uint32_t gi, uint32_t gj, int type)
{
    int rc = sum_src_reserve(v);
    if (rc)
        return rc;
    src_init_part(&v->s[v->n++], p, gi, gj, type);
    return 0;
}

int sum_src_push_mem(sum_src_vec *v, const mem_run *r, uint64_t prio, int type)
{
    int rc = sum_src_reserve(v);
    if (rc)
        return rc;
    src_init_mem(&v->s[v->n++], r, prio, type);
    return 0;
}

void sum_src_vec_free(sum_src_vec *v)
{
    for (size_t i = 0; i < v->n; i++)
        src_free(&v->s[i]);
    free(v->s);
    v->s = NULL;
    v->n = 0;
    v->cap = 0;
}

int summary_list_build(eng *db, codec_ctx *cc, uint32_t series, int type, const snapshot *sn, int64_t cutoff,
                       int64_t sum_horizon, int64_t sum_iv, int64_t q_start, int64_t q_end, bool clip_to_query,
                       summary_list *out)
{
    memset(out, 0, sizeof *out);
    out->sum_iv = sum_iv;
    out->sum_horizon = sum_horizon;
    size_t w = type_width(type);
    int rc = 0;

    /* 1. Collect all physical GT_SUMMARY granules verbatim (skipping expired ones). */
    sum_src_vec sv = {0};
    codec_ctx *own_cc = NULL;
    bool need_raw = (sum_iv > 0 && sum_horizon > INT64_MIN);

    for (size_t i = 0; rc == 0 && i < sn->np; i++) {
        const part *p = sn->parts[i];
        uint32_t gi = sn->gi[i], gj = sn->gj[i];
        if (gi >= gj)
            continue;
        bool may_sum = gix_may_have_summary(p);
        if (!may_sum) {
            if (need_raw && gx_ts_min(p, gi) < sum_horizon) {
                uint32_t rgj = gj;
                while (rgj > gi && gx_ts_min(p, rgj - 1) >= sum_horizon)
                    rgj--;
                if (gi < rgj)
                    rc = sum_src_push_part(&sv, p, gi, rgj, type);
            }
            continue;
        }
        uint32_t run_start = UINT32_MAX;
        for (uint32_t k = gi; rc == 0 && k < gj; k++) {
            if (gx_is_summary(p, k)) {
                if (need_raw && run_start != UINT32_MAX) {
                    rc = sum_src_push_part(&sv, p, run_start, k, type);
                    run_start = UINT32_MAX;
                    if (rc)
                        break;
                }
                summary_entry ent;
                memset(&ent, 0, sizeof ent);
                gx_load(p, k, GW_TIME | GW_STAT | GW_SPREAD | GW_TW | GW_SUM | (type_is_int(type) ? GW_INT : 0),
                        &ent.g);
                if (!granule_summary_valid(&ent.g)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                ent.from_physical = true;
                if (sum_iv > 0) {
                    ent.iv_start = summary_iv_start(ent.g.ts_min, sum_iv);
                    ent.iv_end = summary_iv_end(ent.g.ts_min, sum_iv);
                    int64_t row_end = sat_add(ent.g.ts_max, 1);
                    if (row_end > ent.iv_end)
                        ent.iv_end = row_end;
                } else {
                    ent.iv_start = ent.g.ts_min;
                    ent.iv_end = sat_add(ent.g.ts_max, 1);
                }
                if (ent.iv_end <= cutoff)
                    continue;
                if (clip_to_query && (ent.iv_end <= q_start || ent.iv_start >= q_end))
                    continue;
                rc = summary_list_push(out, &ent);
            } else if (need_raw && gx_ts_min(p, k) < sum_horizon) {
                if (run_start == UINT32_MAX)
                    run_start = k;
            } else if (need_raw && run_start != UINT32_MAX) {
                rc = sum_src_push_part(&sv, p, run_start, k, type);
                run_start = UINT32_MAX;
            }
        }
        if (rc == 0 && need_raw && run_start != UINT32_MAX)
            rc = sum_src_push_part(&sv, p, run_start, gj, type);
    }

    /* 2. Add memtable runs strictly below sum_horizon. */
    mem_run *clipped = NULL;
    if (rc == 0 && need_raw && sn->nmem > 0) {
        clipped = calloc(sn->nmem, sizeof *clipped);
        if (!clipped) {
            rc = TSDB_ERR_NOMEM;
        } else {
            for (size_t i = 0; rc == 0 && i < sn->nmem; i++) {
                const mem_run *r = &sn->mem[i];
                size_t hi = lower_bound_i64(r->ts, r->n, sum_horizon);
                if (hi == 0)
                    continue;
                clipped[i] = (mem_run){r->ts, r->v, hi};
                rc = sum_src_push_mem(&sv, &clipped[i], mem_prio(sn, i), type);
            }
        }
    }

    /* 3. Merge live raw rows below sum_horizon in canonical (ts, dup-order) order. */
    if (rc == 0 && sv.n > 0) {
        codec_ctx *use_cc = cc;
        if (!use_cc) {
            own_cc = cc_get(db);
            use_cc = own_cc;
        }
        if (!use_cc) {
            rc = TSDB_ERR_NOMEM;
        } else {
            int64_t eff_lo = cutoff > INT64_MIN ? summary_iv_start(cutoff, sum_iv) : INT64_MIN;
            sum_stream_ctx sc = {
                .type = type,
                .w = w,
                .sum_iv = sum_iv,
                .cutoff = cutoff,
                .q_start = q_start,
                .q_end = q_end,
                .clip_to_query = clip_to_query,
                .out = out,
            };
            rc = merge_stream(use_cc, sv.s, sv.n, eng_series_mode(db, series), eff_lo, sum_horizon, sum_stream_cb,
                              &sc);
            if (rc == TSDB_ERR_STOPPED)
                rc = sc.err;
            else if (rc == 0)
                rc = sum_stream_flush(&sc);
        }
    }

    if (own_cc)
        cc_put(db, own_cc);
    sum_src_vec_free(&sv);
    free(clipped);

    if (rc != 0) {
        summary_list_free(out);
        return rc;
    }

    if (out->n > 1)
        qsort(out->e, out->n, sizeof *out->e, cmp_sum_entry);
    return 0;
}

bool summary_interval_aligned(const bucketer *bk, int64_t q_start, int64_t q_end, int64_t iv_start, int64_t iv_end)
{
    if (iv_start < q_start || iv_end > q_end)
        return false;
    if (!bk)
        return true;
    int64_t b0 = bucketer_key(bk, iv_start);
    int64_t b1 = bucketer_key(bk, iv_end - 1);
    return b0 == b1;
}

int summary_refuse_unaligned(int64_t sum_iv, const summary_entry *se)
{
    int64_t iv = sum_iv > 0 ? sum_iv : (se ? (se->iv_end - se->iv_start) : 0);
    fprintf(stderr,
            "tsdb: query buckets or bounds cut inside a summarized interval (interval_ms=%" PRId64
            "); use aligned buckets or TSDB_QOPT_APPROXIMATE\n",
            iv);
    return TSDB_ERR_INVALID;
}

void summary_note_qstats(const summary_entry *se, bool approx)
{
    qstats *q = cur_qstats;
    if (!q || cur_qstats_probe)
        return;
    if (se) {
        QS_ADD(granules_from_summary, 1);
        QS_ADD(rows_from_summary, se->g.count);
        if (se->from_physical) {
            QS_ADD(granules_from_stats, 1);
            QS_ADD(rows_from_stats, se->g.count);
        }
    }
    uint32_t fl = TSDB_LOSSY_F_SUMMARY | (approx ? TSDB_LOSSY_F_SUMMARY_APPROX : 0u);
    qstats_note_lossy(q, 0.0, 0.0, fl);
}

size_t summary_end_rows(int type, const granule *g, int64_t q_start, int64_t q_end, int64_t ts_out[2],
                        uint8_t *v_out)
{
    size_t w = type_width(type);
    uint64_t null_slot = type_null(type);
    size_t n = 0;
    if (g->count >= 2 && g->ts_min >= q_start && g->ts_min < q_end) {
        ts_out[n] = g->ts_min;
        slot_put(v_out, w, n, (g->tw_flags & GT_FIRST_NULL) ? null_slot : g->sum_first_bits);
        n++;
    }
    if (g->ts_max >= q_start && g->ts_max < q_end) {
        ts_out[n] = g->ts_max;
        slot_put(v_out, w, n, (g->tw_flags & GT_LAST_NULL) ? null_slot : g->sum_last_bits);
        n++;
    }
    return n;
}

static bool sum_val_finite(int type, uint64_t slot)
{
    if (slot == type_null(type))
        return false;
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64)
        return isfinite(sum_slot_to_double(type, slot));
    return true;
}

size_t summary_lttb_points(int type, const granule *g, int64_t q_start, int64_t q_end, int64_t ts_out[4],
                           uint8_t *v_out)
{
    size_t w = type_width(type);
    size_t n = 0;
    bool has_first = (g->tw_flags & GT_FIRST_NULL) == 0 && sum_val_finite(type, g->sum_first_bits);
    bool has_last = g->count >= 2 && (g->tw_flags & GT_LAST_NULL) == 0 && sum_val_finite(type, g->sum_last_bits);

    if (has_first && g->ts_min >= q_start && g->ts_min < q_end) {
        ts_out[n] = g->ts_min;
        slot_put(v_out, w, n, g->sum_first_bits);
        n++;
    }
    if (g->count > 2 && g->nulls < g->count) {
        uint64_t span = (uint64_t)g->ts_max - (uint64_t)g->ts_min;
        int64_t t1 = g->ts_min + (int64_t)(span / 3u);
        int64_t t2 = g->ts_min + (int64_t)((unsigned __int128)span * 2u / 3u);
        bool is_flt = (type == TSDB_FLOAT32 || type == TSDB_FLOAT64);
        double dmin = is_flt ? g->fmin : (double)g->imin;
        double dmax = is_flt ? g->fmax : (double)g->imax;
        double df = has_first ? sum_slot_to_double(type, g->sum_first_bits) : 0.0;
        double dl = has_last ? sum_slot_to_double(type, g->sum_last_bits) : 0.0;
        bool min_ok = is_flt ? isfinite(dmin) && g->fmin <= g->fmax : g->imin <= g->imax;
        bool max_ok = is_flt ? isfinite(dmax) && g->fmin <= g->fmax : g->imin <= g->imax;
        if (min_ok && (!has_first || dmin != df) && (!has_last || dmin != dl)) {
            if (t1 >= q_start && t1 < q_end) {
                uint64_t slot = is_flt ? sum_double_to_slot(type, g->fmin) : (uint64_t)g->imin;
                ts_out[n] = t1;
                slot_put(v_out, w, n, slot);
                n++;
            }
        }
        if (max_ok && (!min_ok || dmax != dmin) && (!has_first || dmax != df) && (!has_last || dmax != dl)) {
            if (t2 >= q_start && t2 < q_end) {
                uint64_t slot = is_flt ? sum_double_to_slot(type, g->fmax) : (uint64_t)g->imax;
                ts_out[n] = t2;
                slot_put(v_out, w, n, slot);
                n++;
            }
        }
    }
    if (has_last && g->ts_max >= q_start && g->ts_max < q_end) {
        ts_out[n] = g->ts_max;
        slot_put(v_out, w, n, g->sum_last_bits);
        n++;
    }
    return n;
}

/* ---- Export / import helpers (docs/export-format.md REC_SUMMARY) ---- */

typedef struct import_ov_ctx {
    const sum_iv_span *spans;
    size_t nspans;
    bool hit;
} import_ov_ctx;

static bool sum_spans_overlap(const sum_iv_span *spans, size_t nspans, int64_t qlo, int64_t qhi)
{
    size_t lo = 0, hi = nspans;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (spans[mid].hi <= qlo)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < nspans && spans[lo].lo < qhi;
}

static int import_ov_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    (void)v;
    import_ov_ctx *c = ctx;
    for (size_t i = 0; i < n; i++) {
        if (sum_spans_hit(c->spans, c->nspans, ts[i])) {
            c->hit = true;
            return TSDB_ERR_INVALID;
        }
    }
    return 0;
}

int eng_summary_export_series(eng *db, uint32_t sid, int64_t from, int64_t to, bool *has_summary_out,
                              summary_export_cb sums_cb, slot_fn raw_fn, void *raw_ctx)
{
    if (!db || !has_summary_out)
        return TSDB_ERR_INVALID;
    *has_summary_out = false;
    int type = eng_series_type(db, sid);
    if (type < 0)
        return TSDB_ERR_NOTFOUND;
    tsdb_summary_policy pol = {0, 0};
    int rc = eng_series_summary_get(db, sid, &pol);
    if (rc != 0)
        return rc;
    int64_t locked_iv = summary_locked_iv_ms(db, sid);
    bool has_pol = (pol.summarize_after_ms > 0 && pol.interval_ms > 0);
    if (!atomic_load_explicit(&db->has_summary, memory_order_acquire))
        return 0;
    /* SHOULD-FIX: skip snapshot when series has neither a summary policy nor any physical GT_SUMMARY granule. */
    int64_t phys_max = INT64_MIN;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.sum_cap)
        phys_max = db->lossy.sum[sid].phys_sum_max_ts;
    pthread_rwlock_unlock(&db->lossy_rw);
    if (!has_pol && locked_iv == 0 && phys_max == INT64_MIN)
        return 0;
    if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64 && type != TSDB_INT64 && type != TSDB_COUNTER) {
        if (has_pol)
            return TSDB_ERR_INVALID;
        return 0;
    }
    int64_t now = eng_now_ms(db);
    int64_t sum_iv = 0;
    int64_t sum_horizon = summary_horizon_ms(db, sid, now, &sum_iv);
    int64_t raw_cutoff = eng_cutoff_at(db, sid, now);
    int64_t eff_cutoff = raw_cutoff, snap_lo = from, snap_hi = to;
    summary_expand_bounds(raw_cutoff, sum_horizon, sum_iv, from, to, &eff_cutoff, &snap_lo, &snap_hi);
    if (sum_iv > 0 && eff_cutoff > snap_lo)
        snap_lo = eff_cutoff;
    else if (sum_iv <= 0 && raw_cutoff > snap_lo)
        snap_lo = raw_cutoff;
    summary_list sums = {0};
    if (snap_lo >= snap_hi) {
        if (!has_pol && locked_iv == 0)
            return 0;
        *has_summary_out = true;
        if (sums_cb)
            rc = sums_cb(raw_ctx, &pol, locked_iv, &sums);
        return rc;
    }
    snapshot sn;
    if ((rc = snapshot_take(db, sid, type_width(type), snap_lo, snap_hi, &sn)) != 0)
        return rc;
    bool may_phys = summary_snap_may_have_physical(&sn);
    if (!has_pol && locked_iv == 0 && !may_phys) {
        snapshot_release(&sn);
        return 0;
    }
    if ((has_pol && sum_iv > 0 && sum_horizon > INT64_MIN && snap_lo < sum_horizon) || may_phys) {
        rc = summary_list_build(db, NULL, sid, type, &sn, raw_cutoff, sum_horizon, sum_iv, from, to, true, &sums);
        if (rc != 0) {
            snapshot_release(&sn);
            return rc;
        }
        /* MUST-FIX 2(a): refuse unaligned --from/--to cutting inside a summarized interval with data so every
         * exported stream passes its own importer's [from, to) granule bounds check. */
        for (size_t i = 0; i < sums.n; i++) {
            if (sums.e[i].g.ts_min < from || sums.e[i].g.ts_max >= to) {
                fprintf(stderr,
                        "tsdb: export range [%" PRId64 ", %" PRId64 ") cuts inside summarized interval [%" PRId64
                        ", %" PRId64 "]; align --from/--to to interval_ms=%" PRId64 "\n",
                        from, to, sums.e[i].g.ts_min, sums.e[i].g.ts_max,
                        sum_iv > 0 ? sum_iv : locked_iv);
                summary_list_free(&sums);
                snapshot_release(&sn);
                return TSDB_ERR_INVALID;
            }
        }
    }
    if (!has_pol && locked_iv == 0 && sums.n == 0) {
        summary_list_free(&sums);
        snapshot_release(&sn);
        return 0;
    }
    *has_summary_out = true;
    if (sums_cb)
        rc = sums_cb(raw_ctx, &pol, locked_iv, &sums);
    summary_list_free(&sums);
    if (raw_fn && rc == 0) {
        int64_t raw_lo = from > raw_cutoff ? from : raw_cutoff;
        if (sum_iv > 0 && sum_horizon > raw_lo)
            raw_lo = sum_horizon;
        if (raw_lo < to)
            rc = sum_stream_non_summary_raw(db, NULL, &sn, sid, type, raw_lo, to, raw_fn, raw_ctx);
    }
    snapshot_release(&sn);
    return rc;
}

int eng_summary_import_granules(eng *db, uint32_t sid, int64_t locked_iv, const granule *gs, size_t n)
{
    if (!db)
        return TSDB_ERR_INVALID;
    if (db->opt.read_only)
        return TSDB_ERR_READONLY;
    if (n == 0)
        return 0;
    if (!gs || eng_jr(db) || db->rp || db->leader_open)
        return TSDB_ERR_INVALID;
    int type = eng_series_type(db, sid);
    if (type < 0)
        return TSDB_ERR_NOTFOUND;
    if (!lossy_summary_type_ok(type))
        return TSDB_ERR_INVALID;
    tsdb_summary_policy cur_pol = {0, 0};
    int rc = eng_series_summary_get(db, sid, &cur_pol);
    if (rc != 0)
        return rc;
    int64_t cur_liv = summary_locked_iv_ms(db, sid);
    int64_t eff_iv = cur_pol.interval_ms > 0 ? cur_pol.interval_ms : (cur_liv > 0 ? cur_liv : locked_iv);
    if (eff_iv <= 0 || db->partition_ms % eff_iv != 0)
        return TSDB_ERR_INVALID;

    sum_iv_span *spans = malloc(n * sizeof *spans);
    if (!spans)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < n; i++) {
        if (!granule_summary_valid(&gs[i]) || gs[i].ts_max >= INT64_MAX) {
            free(spans);
            return TSDB_ERR_INVALID;
        }
        if (i > 0 && gs[i].ts_min <= gs[i - 1].ts_max) {
            free(spans);
            return TSDB_ERR_INVALID;
        }
        if (eff_iv > 0 && summary_iv_start(gs[i].ts_min, eff_iv) != summary_iv_start(gs[i].ts_max, eff_iv)) {
            free(spans);
            return TSDB_ERR_INVALID;
        }
        int64_t lo = eff_iv > 0 ? summary_iv_start(gs[i].ts_min, eff_iv) : gs[i].ts_min;
        int64_t hi = eff_iv > 0 ? summary_iv_end(gs[i].ts_max, eff_iv) : sat_add(gs[i].ts_max, 1);
        if (i > 0 && lo < spans[i - 1].hi) {
            free(spans);
            return TSDB_ERR_INVALID;
        }
        spans[i] = (sum_iv_span){lo, hi};
    }

    /* SHOULD-FIX 3: hold cls_freeze across overlap check, partition_of(), part creation, and listing. */
    bool cls_held = cls_freeze(db);

    for (size_t i = 0; i < n; i++) {
        int64_t pk0 = partition_of(db, sid, gs[i].ts_min);
        int64_t pk1 = partition_of(db, sid, gs[i].ts_max);
        if (pk0 != pk1) {
            cls_thaw(db, cls_held);
            free(spans);
            return TSDB_ERR_INVALID;
        }
    }

    /* MUST-FIX 3: refuse if any existing physical GT_SUMMARY granule OR live raw row overlaps any imported
     * summary interval (prevents double-counting on --merge). */
    int64_t min_lo = spans[0].lo, max_hi = spans[n - 1].hi;
    snapshot sn;
    rc = snapshot_take(db, sid, type_width(type), min_lo, max_hi, &sn);
    if (rc != 0) {
        cls_thaw(db, cls_held);
        free(spans);
        return rc;
    }
    bool overlap = false;
    for (size_t i = 0; i < sn.np && !overlap && rc == 0; i++) {
        const part *p = sn.parts[i];
        if (!gix_may_have_summary(p))
            continue;
        for (uint32_t k = sn.gi[i]; k < sn.gj[i]; k++) {
            if (!gx_is_summary(p, k))
                continue;
            int64_t tmin, tmax;
            gx_ts(p, k, &tmin, &tmax);
            int64_t glo = eff_iv > 0 ? summary_iv_start(tmin, eff_iv) : tmin;
            int64_t ghi = eff_iv > 0 ? summary_iv_end(tmax, eff_iv) : sat_add(tmax, 1);
            if (sum_spans_overlap(spans, n, glo, ghi)) {
                overlap = true;
                break;
            }
        }
    }
    if (!overlap && rc == 0) {
        import_ov_ctx octx = {.spans = spans, .nspans = n, .hit = false};
        int rrc = sum_stream_non_summary_raw(db, NULL, &sn, sid, type, min_lo, max_hi, import_ov_cb, &octx);
        if (octx.hit)
            overlap = true;
        else if (rrc != 0)
            rc = rrc;
    }
    snapshot_release(&sn);
    if (overlap) {
        cls_thaw(db, cls_held);
        free(spans);
        return TSDB_ERR_INVALID;
    }
    if (rc != 0) {
        cls_thaw(db, cls_held);
        free(spans);
        return rc;
    }
    free(spans);

    /* Ensure locked_interval_ms is durably recorded in LOSSY atomically (single {0, eff_iv} record). */
    if (cur_pol.interval_ms == 0 && eff_iv > 0) {
        if ((rc = eng_series_summary_lock_iv(db, sid, eff_iv)) != 0) {
            cls_thaw(db, cls_held);
            return rc;
        }
    }
    atomic_store_explicit(&db->has_summary, true, memory_order_release);

    size_t cap = 0, np = 0;
    part **ps = NULL;
    size_t i = 0;
    while (i < n && rc == 0) {
        int64_t pk = partition_of(db, sid, gs[i].ts_min);
        size_t j = i;
        while (j < n && partition_of(db, sid, gs[j].ts_min) == pk)
            j++;
        part_writer w;
        if ((rc = pw_begin(&w, db, pk, 0)) != 0)
            break;
        w.zstd_level = db->opt.zstd_level;
        for (size_t k = i; k < j && rc == 0; k++) {
            granule g = gs[k];
            g.series = sid;
            rc = pw_add_summary(&w, &g);
        }
        part *p = NULL;
        if (rc == 0)
            rc = pw_finish_pending(&w, 0, 0, 0, &p);
        else
            pw_abort(&w);
        if (rc != 0)
            break;
        if (np == cap) {
            size_t nc = cap ? cap * 2 : 8;
            part **nps = realloc(ps, nc * sizeof *nps);
            if (!nps) {
                parts_discard(db, &p, 1);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            ps = nps;
            cap = nc;
        }
        ps[np++] = p;
        i = j;
    }
    if (rc == 0 && np > 0) {
        pthread_mutex_lock(&db->publish_lock);
        db_pub_begin(db, ps, np);
        rc = parts_commit(db, ps, np);
        if (rc == 0) {
            db_add_parts(db, ps, np);
        } else {
            db_pub_end(db);
        }
        pthread_mutex_unlock(&db->publish_lock);
        cls_thaw(db, cls_held);
        if (rc == 0)
            manifest_publish(db);
        else
            parts_discard(db, ps, np);
    } else {
        cls_thaw(db, cls_held);
        if (np > 0)
            parts_discard(db, ps, np);
    }
    free(ps);
    return rc;
}
