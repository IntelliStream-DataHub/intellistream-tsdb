/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The value filter of a query (tsdb_query_opts.filter): the range a caller gives, in the terms of the series' type, and
 * the two tests a query makes with it: on a granule's stored minimum and maximum (skip it, take it whole, decode it)
 * and on decoded rows.
 *
 * Every comparison is exact. A float range on an int64 series becomes the integers inside it, an integer range on a
 * float series the doubles inside it, so no value is rounded to be compared: 2^53 + 1 is not taken for 2^53.
 *
 * A granule's float minimum and maximum leave out its NaN values, which never match: a granule is only taken whole when
 * its sum is a number, as a NaN in the rows makes it one (so does a sum of infinities: then the rows decide).
 *
 * The comparisons run in round-to-nearest without flushing (fpmode.h), whatever mode the caller is in: with
 * denormals-are-zero (a host built with -ffast-math) every subnormal value would compare as 0. Hence the *_near bodies.
 */
#include "internal.h"

#include "fpmode.h"

#include <stdlib.h>

#define NEAR static __attribute__((noinline))

int vf_test_mutant;

static fp_mode vf_enter(void)
{
    fp_mode m = {0};
    return vf_test_mutant == VF_MUT_MODE ? m : fp_nearest(); /* planted: the caller's mode */
}

static void vf_leave(fp_mode m)
{
    if (vf_test_mutant != VF_MUT_MODE)
        fp_restore(m);
}

NEAR bool vf_valid_near(const tsdb_value_filter *in)
{
    switch ((int)in->kind) {
    case TSDB_FILTER_NONE: return true;
    case TSDB_FILTER_FLOAT: return in->min <= in->max; /* false for NaN */
    case TSDB_FILTER_INT: return in->imin <= in->imax;
    default: return false;
    }
}

bool vf_valid(const tsdb_value_filter *in)
{
    if (in->kind == TSDB_FILTER_NONE)
        return true;
    fp_mode m = vf_enter();
    bool ok = vf_valid_near(in);
    vf_leave(m);
    return ok;
}

#define TWO63 9223372036854775808.0

/* the smallest double at or above x; the largest at or below it (up false) */
static double int_bound(int64_t x, bool up)
{
    double d = (double)x; /* the nearest: at most one step off */
    if (up ? d < TWO63 && (int64_t)d < x : d >= TWO63 || (int64_t)d > x) {
        /* |x| > 2^53 here, so the neighbour in the wanted direction is one bit pattern away */
        uint64_t b;
        memcpy(&b, &d, 8);
        b = up == (d > 0) ? b + 1 : b - 1;
        memcpy(&d, &b, 8);
    }
    return d;
}

NEAR int vf_resolve_near(const tsdb_value_filter *in, int type, vfilter *f, const vfilter **use)
{
    if (!vf_valid_near(in))
        return TSDB_ERR_INVALID;
    memset(f, 0, sizeof *f);
    f->type = type;
    *use = f;
    if (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) {
        if (in->kind == TSDB_FILTER_FLOAT) {
            f->lo = in->min;
            f->hi = in->max;
        } else {
            f->lo = in->imin == INT64_MIN ? -__builtin_inf() : int_bound(in->imin, true);
            f->hi = in->imax == INT64_MAX ? __builtin_inf() : int_bound(in->imax, false);
            f->none = !(f->lo <= f->hi); /* no double between them */
        }
        return 0;
    }
    if (in->kind == TSDB_FILTER_INT) {
        f->ilo = in->imin;
        f->ihi = in->imax;
        const int64_t lim = INT64_C(1) << 62; /* the planted conversion back is defined for these: UBSan must not end it */
        if (vf_test_mutant == VF_MUT_ROUND && f->ilo > -lim && f->ilo < lim && f->ihi > -lim && f->ihi < lim)
            f->ilo = (int64_t)(double)f->ilo, f->ihi = (int64_t)(double)f->ihi;
    } else {
        double lo = in->min, hi = in->max;
        if (lo >= TWO63 || hi < -TWO63) {
            f->none = true;
        } else {
            f->ilo = lo <= -TWO63 ? INT64_MIN : (int64_t)lo;
            if (lo > -TWO63 && (double)f->ilo < lo) /* truncated down: a fraction, so below 2^53 */
                f->ilo++;
            f->ihi = hi >= TWO63 ? INT64_MAX : (int64_t)hi;
            if (hi < TWO63 && (double)f->ihi > hi)
                f->ihi--;
            f->none = f->ilo > f->ihi;
        }
    }
    if (type == TSDB_BOOL || type == TSDB_STATE) {
        bool eq = in->kind == TSDB_FILTER_INT ? in->imin == in->imax : in->min == in->max;
        int64_t top = type == TSDB_BOOL ? 1 : (int64_t)UINT32_MAX;
        if (!eq || f->none || f->ilo < 0 || f->ilo > top)
            return TSDB_ERR_INVALID;
        if (type == TSDB_STATE && f->ilo == 0) /* the null */
            f->none = true;
    } else if (f->ilo == INT64_MIN) {
        f->ilo++; /* the null; a range of it alone holds nothing */
        f->none |= f->ilo > f->ihi;
    }
    return 0;
}

int vf_resolve(const tsdb_value_filter *in, int type, vfilter *f, const vfilter **use)
{
    *use = NULL;
    if (!in || in->kind == TSDB_FILTER_NONE)
        return 0;
    fp_mode m = vf_enter();
    int rc = vf_resolve_near(in, type, f, use);
    vf_leave(m);
    return rc;
}

NEAR int vf_class_near(const vfilter *f, const granule *g)
{
    if (f->none || g->nulls >= g->count)
        return VF_NONE;
    if (f->type == TSDB_FLOAT32 || f->type == TSDB_FLOAT64) {
        if (!(g->fmin <= g->fmax) || g->fmax < f->lo || g->fmin > f->hi)
            return VF_NONE; /* the first: only NaN values */
        return g->fmin >= f->lo && g->fmax <= f->hi &&
                       (g->fsum == g->fsum || vf_test_mutant == VF_MUT_NAN) ? VF_ALL : VF_SOME;
    }
    if (g->imax < f->ilo || g->imin > f->ihi)
        return VF_NONE;
    return g->imin >= f->ilo && g->imax <= f->ihi ? VF_ALL : VF_SOME;
}

int vf_class(const vfilter *f, const granule *g)
{
    fp_mode m = vf_enter();
    int c = vf_class_near(f, g);
    vf_leave(m);
    return c;
}

bool vf_slot(const vfilter *f, uint64_t slot)
{
    int64_t ts = 0;
    uint64_t v = 0; /* aligned for every type */
    slot_put(&v, type_width(f->type), 0, slot);
    return vf_rows(f, &ts, &v, 1, &ts, &v) == 1;
}

/* a store per row and a counter that moves on for a match: no branch on the value, whose outcome is as random as the
 * data. The null slots fail every range: NaN for floats, below ilo for int64, no bool or state code asked for. */
#define VF_LOOP(T, MATCH)                                                                                              \
    do {                                                                                                               \
        const T *s = v;                                                                                                \
        T *d = v_out;                                                                                                  \
        for (size_t i = 0; i < n; i++) {                                                                               \
            T x = s[i];                                                                                                \
            ts_out[k] = ts[i];                                                                                         \
            d[k] = x;                                                                                                  \
            k += (size_t)(MATCH);                                                                                      \
        }                                                                                                              \
    } while (0)

NEAR size_t vf_rows_near(const vfilter *f, const int64_t *ts, const void *v, size_t n, int64_t *ts_out, void *v_out)
{
    size_t k = 0;
    if (f->none)
        return 0;
    const double lo = f->lo, hi = f->hi;
    const int64_t ilo = f->ilo, ihi = f->ihi;
    switch (f->type) {
    case TSDB_FLOAT32: VF_LOOP(float, ((double)x >= lo) & ((double)x <= hi)); break;
    case TSDB_FLOAT64: VF_LOOP(double, (x >= lo) & (x <= hi)); break;
    case TSDB_INT64:
    case TSDB_COUNTER: VF_LOOP(int64_t, (x >= ilo) & (x <= ihi)); break;
    default: VF_LOOP(uint32_t, x == (uint32_t)ilo); break;
    }
    return k;
}

size_t vf_rows(const vfilter *f, const int64_t *ts, const void *v, size_t n, int64_t *ts_out, void *v_out)
{
    fp_mode m = vf_enter();
    size_t k = vf_rows_near(f, ts, v, n, ts_out, v_out);
    vf_leave(m);
    return k;
}
