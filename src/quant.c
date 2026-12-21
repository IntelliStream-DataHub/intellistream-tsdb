/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Error-bounded lossy quantization and lossless BLK_QUANT_STEP codec (docs/design-lossy.md Track L1).
 *
 * Compiled once per CPU level (Makefile LV_SRC, src/levels.h):
 *   - No constructors (no .init_array/.ctors)
 *   - No libm transcendental calls (check-isa.sh enforced)
 *   - No FMA instructions (-ffp-contract=off)
 *   - Identical output bits on every CPU level (base, v3, v4, zen4, zen5)
 *   - Runs under fp_nearest() / fp_restore() inside noinline bodies (Q2)
 */
#include "internal.h"
#include "fpmode.h"
#include "quant.h"

#include <float.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

#if defined(__AVX2__) || (defined(__AVX512DQ__) && defined(__AVX512VL__))
#include <immintrin.h>
#endif

#define QP2S(b) ((double)(1LL << (b)))
#define QP2I(b) (1.0 / (double)(1LL << (b)))

/* Exact mirror of src/codec.c:368-380 */
static const double q_f32_scale[QUANT_F32_MAX_EXP + 1] = {
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
    QP2S(1),  QP2S(2),  QP2S(3),  QP2S(4),  QP2S(5),  QP2S(6),  QP2S(7),  QP2S(8),
    QP2S(9),  QP2S(10), QP2S(11), QP2S(12), QP2S(13), QP2S(14), QP2S(15), QP2S(16),
    QP2S(17), QP2S(18), QP2S(19), QP2S(20), QP2S(21), QP2S(22), QP2S(23), QP2S(24),
    1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6,
    QP2I(1), QP2I(2), QP2I(3), QP2I(4), QP2I(5), QP2I(6), QP2I(7), QP2I(8), QP2I(9), QP2I(10),
};

static const double q_f32_inv[QUANT_F32_MAX_EXP + 1] = {
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10,
    QP2I(1),  QP2I(2),  QP2I(3),  QP2I(4),  QP2I(5),  QP2I(6),  QP2I(7),  QP2I(8),
    QP2I(9),  QP2I(10), QP2I(11), QP2I(12), QP2I(13), QP2I(14), QP2I(15), QP2I(16),
    QP2I(17), QP2I(18), QP2I(19), QP2I(20), QP2I(21), QP2I(22), QP2I(23), QP2I(24),
    1e1, 1e2, 1e3, 1e4, 1e5, 1e6,
    QP2S(1), QP2S(2), QP2S(3), QP2S(4), QP2S(5), QP2S(6), QP2S(7), QP2S(8), QP2S(9), QP2S(10),
};

/* Exact mirror of src/codec_typed.c:797-811 */
static const double q_f64_scale[QUANT_F64_MAX_EXP + 1] = {
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
    QP2S(1),  QP2S(2),  QP2S(3),  QP2S(4),  QP2S(5),  QP2S(6),  QP2S(7),  QP2S(8),
    QP2S(9),  QP2S(10), QP2S(11), QP2S(12), QP2S(13), QP2S(14), QP2S(15), QP2S(16),
    QP2S(17), QP2S(18), QP2S(19), QP2S(20), QP2S(21), QP2S(22), QP2S(23), QP2S(24),
    QP2S(25), QP2S(26), QP2S(27), QP2S(28), QP2S(29), QP2S(30),
    1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6,
    QP2I(1), QP2I(2), QP2I(3), QP2I(4), QP2I(5), QP2I(6), QP2I(7), QP2I(8), QP2I(9), QP2I(10),
};

static const double q_f64_inv[QUANT_F64_MAX_EXP + 1] = {
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15,
    QP2I(1),  QP2I(2),  QP2I(3),  QP2I(4),  QP2I(5),  QP2I(6),  QP2I(7),  QP2I(8),
    QP2I(9),  QP2I(10), QP2I(11), QP2I(12), QP2I(13), QP2I(14), QP2I(15), QP2I(16),
    QP2I(17), QP2I(18), QP2I(19), QP2I(20), QP2I(21), QP2I(22), QP2I(23), QP2I(24),
    QP2I(25), QP2I(26), QP2I(27), QP2I(28), QP2I(29), QP2I(30),
    1e1, 1e2, 1e3, 1e4, 1e5, 1e6,
    QP2S(1), QP2S(2), QP2S(3), QP2S(4), QP2S(5), QP2S(6), QP2S(7), QP2S(8), QP2S(9), QP2S(10),
};

#undef QP2S
#undef QP2I

/* ---- Test mutant hooks (compiled out in RELEASE builds) ---- */
#ifdef TSDB_TEST_HOOKS
enum {
    QM_NONE = 0,
    QM_NONEAREST,
    QM_TRUNC,
    QM_FMA,
    QM_MULMODE,
    QM_NULL,
    QM_NEGZERO,
    QM_CARRYINF,
    QM_BIGK,
};

/* Read TSDB_QUANT_MUTANT directly so every per-CPU-level compile observes the same active mutant. */
static int q_parse_mutant(const char *s)
{
    if (!s || !*s)
        return QM_NONE;
    if (!strcmp(s, "qnonearest")) return QM_NONEAREST;
    if (!strcmp(s, "qtrunc")) return QM_TRUNC;
    if (!strcmp(s, "qfma")) return QM_FMA;
    if (!strcmp(s, "qmulmode")) return QM_MULMODE;
    if (!strcmp(s, "qnull")) return QM_NULL;
    if (!strcmp(s, "qnegzero")) return QM_NEGZERO;
    if (!strcmp(s, "qcarryinf")) return QM_CARRYINF;
    if (!strcmp(s, "qbigk")) return QM_BIGK;
    return QM_NONE;
}

static inline int q_mutant(void)
{
    /* Fast path: tests either use TSDB_QUANT_MUTANT before first call or call quant_test_set_mutant().
     * Re-reading getenv when TSDB_TEST_HOOKS is enabled ensures all CPU levels agree. */
    const char *env = getenv("TSDB_QUANT_MUTANT");
    if (!env || !*env)
        return QM_NONE;
    return q_parse_mutant(env);
}
#else
static inline int q_mutant(void) { return 0; }
#define QM_NONE 0
#define QM_NONEAREST 1
#define QM_TRUNC 2
#define QM_FMA 3
#define QM_MULMODE 4
#define QM_NULL 5
#define QM_NEGZERO 6
#define QM_CARRYINF 7
#define QM_BIGK 8
#endif

/* ---- Scale index, validation, and limits ---- */

static inline int f32_scale_idx(const quant_cfg *cfg)
{
    if (cfg->mode == QUANT_STEP10) {
        if (cfg->exp >= 0 && cfg->exp < QUANT_F32_NDEC)
            return cfg->exp;
        if (cfg->exp <= -1 && cfg->exp >= -QUANT_F32_NNEG_DEC)
            return QUANT_F32_NEG_DEC_OFF + (-cfg->exp) - 1;
        return -1;
    }
    if (cfg->mode == QUANT_STEP2) {
        if (cfg->exp == 0)
            return 0;
        if (cfg->exp >= 1 && cfg->exp <= QUANT_F32_NBIN)
            return QUANT_F32_NDEC + cfg->exp - 1;
        if (cfg->exp <= -1 && cfg->exp >= -QUANT_F32_NNEG_BIN)
            return QUANT_F32_NEG_BIN_OFF + (-cfg->exp) - 1;
        return -1;
    }
    return -1;
}

static inline int f64_scale_idx(const quant_cfg *cfg)
{
    if (cfg->mode == QUANT_STEP10) {
        if (cfg->exp >= 0 && cfg->exp < QUANT_F64_NDEC)
            return cfg->exp;
        if (cfg->exp <= -1 && cfg->exp >= -QUANT_F64_NNEG_DEC)
            return QUANT_F64_NEG_DEC_OFF + (-cfg->exp) - 1;
        return -1;
    }
    if (cfg->mode == QUANT_STEP2) {
        if (cfg->exp == 0)
            return 0;
        if (cfg->exp >= 1 && cfg->exp <= QUANT_F64_NBIN)
            return QUANT_F64_NDEC + cfg->exp - 1;
        if (cfg->exp <= -1 && cfg->exp >= -QUANT_F64_NNEG_BIN)
            return QUANT_F64_NEG_BIN_OFF + (-cfg->exp) - 1;
        return -1;
    }
    return -1;
}

int quant_scale_idx(int type, const quant_cfg *cfg)
{
    if (!cfg)
        return -1;
    if (type == TSDB_FLOAT32)
        return f32_scale_idx(cfg);
    if (type == TSDB_FLOAT64)
        return f64_scale_idx(cfg);
    return -1;
}

bool quant_cfg_valid(int type, const quant_cfg *cfg)
{
    if (!cfg)
        return false;
    if (cfg->mode == QUANT_NONE)
        return cfg->exp == 0 && cfg->band == 0.0 && cfg->max_gap_ms == 0;
    if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64)
        return false;
    if (quant_mode_is_filter(cfg->mode)) {
        if (cfg->exp != 0 || cfg->max_gap_ms < 0)
            return false;
        if (!isfinite(cfg->band) || !(cfg->band >= 0.0))
            return false;
        if (cfg->band == 0.0) {
            uint64_t bb;
            memcpy(&bb, &cfg->band, 8);
            if (bb != 0)
                return false; /* reject -0.0 for canonical encoding */
        }
        return true;
    }
    if (cfg->max_gap_ms != 0)
        return false;
    if (cfg->mode == QUANT_STEP10 || cfg->mode == QUANT_STEP2) {
        if (cfg->band != 0.0)
            return false;
        return quant_scale_idx(type, cfg) >= 0;
    }
    if (cfg->mode == QUANT_MANTISSA) {
        if (cfg->band != 0.0)
            return false;
        return type == TSDB_FLOAT32 ? (cfg->exp >= 1 && cfg->exp <= 22) : (cfg->exp >= 1 && cfg->exp <= 51);
    }
    if (cfg->mode == QUANT_BOUND) {
        if (cfg->exp != 0)
            return false;
        if (!isfinite(cfg->band) || !(cfg->band > 0.0))
            return false;
        /* Prevent overflow in 2*e and subnormal underflow in e/64 */
        double min_e = type == TSDB_FLOAT32 ? 1e-30 : 1e-290;
        double max_e = type == TSDB_FLOAT32 ? 1e35 : 1e300;
        return cfg->band >= min_e && cfg->band <= max_e;
    }
    return false;
}

double quant_step_of(int type, const quant_cfg *cfg)
{
    if (!cfg)
        return 0.0;
    if (cfg->mode == QUANT_BOUND)
        return 2.0 * cfg->band;
    int e = quant_scale_idx(type, cfg);
    if (e < 0)
        return 0.0;
    return type == TSDB_FLOAT32 ? q_f32_inv[e] : q_f64_inv[e];
}

double quant_abs_error(int type, const quant_cfg *cfg)
{
    if (!cfg)
        return 0.0;
    if (cfg->mode == QUANT_BOUND || quant_mode_is_filter(cfg->mode))
        return cfg->band;
    if (cfg->mode == QUANT_STEP10 || cfg->mode == QUANT_STEP2)
        return 0.5 * quant_step_of(type, cfg);
    return 0.0;
}

double quant_rel_error(const quant_cfg *cfg)
{
    if (!cfg || cfg->mode != QUANT_MANTISSA || cfg->exp < 1 || cfg->exp > 51)
        return 0.0;
    /* 2^-(exp + 1) computed without libm ldexp/pow */
    uint64_t bits = (uint64_t)(1023 - (cfg->exp + 1)) << 52;
    double d;
    memcpy(&d, &bits, 8);
    return d;
}

static inline int64_t f32_max_k(int e)
{
    if (e >= QUANT_F32_NEG_DEC_OFF && e < QUANT_F32_NEG_BIN_OFF) {
        int p = e - QUANT_F32_NEG_DEC_OFF + 1;
        int64_t pow5 = 1;
        for (int i = 0; i < p; i++)
            pow5 *= 5;
        return ((1LL << 24) - 1) / pow5; /* |k| * 5^p < 2^24 */
    }
    return (1LL << 23) - 1; /* |k| < 2^23 */
}

static inline int64_t f64_max_k(int e)
{
    if (e >= QUANT_F64_NEG_DEC_OFF && e < QUANT_F64_NEG_BIN_OFF) {
        int p = e - QUANT_F64_NEG_DEC_OFF + 1;
        int64_t pow10 = 1;
        for (int i = 0; i < p; i++)
            pow10 *= 10;
        return ((1LL << 52) - 1) / pow10; /* |k * 10^p| < 2^52 */
    }
    if (e >= QUANT_F64_NEG_BIN_OFF) {
        int b = e - QUANT_F64_NEG_BIN_OFF + 1;
        return (1LL << (52 - b)) - 1; /* |k * 2^b| < 2^52 */
    }
    return (1LL << 51) - 1; /* |k| < 2^51 */
}

/* Integer floor/ceil without libm calls (valid for |x| < 2^52). */
static inline int64_t i64_floor_d(double x)
{
    int64_t t = (int64_t)x;
    return (double)t > x ? t - 1 : t;
}

static inline int64_t i64_ceil_d(double x)
{
    int64_t t = (int64_t)x;
    return (double)t < x ? t + 1 : t;
}

/* ---- Scalar reference kernels ---- */

static inline float mantissa_f32_one(float v, int m, int mut)
{
    uint32_t u;
    memcpy(&u, &v, 4);
    uint32_t sign = u & 0x80000000u;
    uint32_t mag = u & 0x7fffffffu;
    if (mag >= 0x7f800000u)
        return UNLIKELY(mut == QM_NULL) ? 0.0f : v;
    if (mag == 0u)
        return UNLIKELY(mut == QM_NEGZERO) ? v : 0.0f;
    unsigned shift = (unsigned)(23 - m);
    uint32_t mask = (1u << shift) - 1u;
    uint32_t half = 1u << (shift - 1u);
    uint32_t rem = mag & mask;
    uint32_t lsb = (mag >> shift) & 1u;
    uint32_t qmag = mag & ~mask;
    if (LIKELY(mut != QM_TRUNC) && (rem > half || (rem == half && lsb)))
        qmag += (1u << shift);
    if (qmag >= 0x7f800000u && LIKELY(mut != QM_CARRYINF))
        qmag = mag & ~mask;
    if (qmag == 0u)
        return UNLIKELY(mut == QM_NEGZERO) ? (sign ? -0.0f : 0.0f) : 0.0f;
    uint32_t res = sign | qmag;
    float out;
    memcpy(&out, &res, 4);
    return out;
}

static inline double mantissa_f64_one(double v, int m, int mut)
{
    uint64_t u;
    memcpy(&u, &v, 8);
    uint64_t sign = u & 0x8000000000000000ull;
    uint64_t mag = u & 0x7fffffffffffffffull;
    if (mag >= 0x7ff0000000000000ull)
        return UNLIKELY(mut == QM_NULL) ? 0.0 : v;
    if (mag == 0ull)
        return UNLIKELY(mut == QM_NEGZERO) ? v : 0.0;
    unsigned shift = (unsigned)(52 - m);
    uint64_t mask = (1ull << shift) - 1ull;
    uint64_t half = 1ull << (shift - 1u);
    uint64_t rem = mag & mask;
    uint64_t lsb = (mag >> shift) & 1ull;
    uint64_t qmag = mag & ~mask;
    if (LIKELY(mut != QM_TRUNC) && (rem > half || (rem == half && lsb)))
        qmag += (1ull << shift);
    if (qmag >= 0x7ff0000000000000ull && LIKELY(mut != QM_CARRYINF))
        qmag = mag & ~mask;
    if (qmag == 0ull)
        return UNLIKELY(mut == QM_NEGZERO) ? (sign ? -0.0 : 0.0) : 0.0;
    uint64_t res = sign | qmag;
    double out;
    memcpy(&out, &res, 8);
    return out;
}

static inline float step_f32_one(float v, double scale, double inv, int64_t max_k, double pre_lim, int mut)
{
    if (!isfinite(v))
        return UNLIKELY(mut == QM_NULL) ? 0.0f : v;
    double d = (double)v * scale;
    if (UNLIKELY(mut == QM_FMA) && d != 0.0) {
        uint64_t db;
        memcpy(&db, &d, 8);
        db ^= 1ull;
        memcpy(&d, &db, 8);
    }
    if (LIKELY(mut != QM_BIGK)) {
        if (!(d > -pre_lim && d < pre_lim))
            return v;
    } else if (!(d > -4503599627370496.0 && d < 4503599627370496.0)) {
        return v;
    }
    int64_t k = UNLIKELY(mut == QM_TRUNC) ? (int64_t)d : (int64_t)__builtin_llrint(d);
    if (LIKELY(mut != QM_BIGK) && (k > max_k || k < -max_k))
        return v;
    if (k == 0)
        return UNLIKELY(mut == QM_NEGZERO) ? (signbit(v) ? -0.0f : 0.0f) : 0.0f;
    return (float)((double)k * inv);
}

static inline double step_f64_one(double v, double scale, double inv, bool mul, int64_t max_k, double pre_lim, int mut)
{
    if (!isfinite(v))
        return UNLIKELY(mut == QM_NULL) ? 0.0 : v;
    double d = v * scale;
    if (UNLIKELY(mut == QM_FMA) && d != 0.0) {
        uint64_t db;
        memcpy(&db, &d, 8);
        db ^= 1ull;
        memcpy(&d, &db, 8);
    }
    if (LIKELY(mut != QM_BIGK)) {
        if (!(d > -pre_lim && d < pre_lim))
            return v;
    } else if (!(d > -4503599627370496.0 && d < 4503599627370496.0)) {
        return v;
    }
    int64_t k = UNLIKELY(mut == QM_TRUNC) ? (int64_t)d : (int64_t)__builtin_llrint(d);
    if (LIKELY(mut != QM_BIGK) && (k > max_k || k < -max_k))
        return v;
    if (k == 0)
        return UNLIKELY(mut == QM_NEGZERO) ? (signbit(v) ? -0.0 : 0.0) : 0.0;
    bool use_mul = mul || UNLIKELY(mut == QM_MULMODE);
    return use_mul ? (double)k * inv : (double)k / scale;
}

/* ---- Option B: Adaptive QUANT_BOUND smoother (arb-q + integer-slope PLA) ---- */

#define QPLA_CHUNK 4096

static inline float arbq_f32_one(float v, double step, double e, int mut)
{
    if (!isfinite(v))
        return UNLIKELY(mut == QM_NULL) ? 0.0f : v;
    double d = (double)v / step;
    if (!(d > -4194304.0 && d < 4194304.0)) /* |k| < 2^22 ensures exact float32 grid recovery */
        return v;
    int64_t k = UNLIKELY(mut == QM_TRUNC) ? (int64_t)d : (int64_t)__builtin_llrint(d);
    if (k >= 4194304 || k <= -4194304)
        return v;
    if (k == 0)
        return UNLIKELY(mut == QM_NEGZERO) ? (signbit(v) ? -0.0f : 0.0f) : 0.0f;
    float qv = (float)((double)k * step);
    if (fabs((double)qv - (double)v) > e)
        return v;
    if ((int64_t)__builtin_llrint((double)qv / step) != k)
        return v;
    return qv;
}

static inline double arbq_f64_one(double v, double step, double e, int mut)
{
    if (!isfinite(v))
        return UNLIKELY(mut == QM_NULL) ? 0.0 : v;
    double d = v / step;
    if (!(d > -1125899906842624.0 && d < 1125899906842624.0)) /* |k| < 2^50 */
        return v;
    int64_t k = UNLIKELY(mut == QM_TRUNC) ? (int64_t)d : (int64_t)__builtin_llrint(d);
    if (k >= 1125899906842624LL || k <= -1125899906842624LL)
        return v;
    if (k == 0)
        return UNLIKELY(mut == QM_NEGZERO) ? (signbit(v) ? -0.0 : 0.0) : 0.0;
    double qv = (double)k * step;
    if (fabs(qv - v) > e)
        return v;
    if ((int64_t)__builtin_llrint(qv / step) != k)
        return v;
    return qv;
}

static int pick_pla_sub(double max_abs, double e, bool is_f32)
{
    static const int subs[3] = {64, 16, 4};
    double lim = is_f32 ? 2097152.0 : 562949953421312.0; /* 2^21 for f32, 2^49 for f64 */
    for (int i = 0; i < 3; i++) {
        double qgrid = e / (double)subs[i];
        if (qgrid > 0.0 && (max_abs + 2.0 * e) / qgrid < lim)
            return subs[i];
    }
    return 0;
}

static void bound_f64_chunk(const double *in, double *out, size_t n, double e, int mut)
{
    double step = 2.0 * e;
    if (n < 8 || UNLIKELY(mut != QM_NONE)) {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f64_one(in[i], step, e, mut);
        return;
    }
    double max_abs = 0.0;
    for (size_t i = 0; i < n; i++) {
        if (isfinite(in[i])) {
            double a = fabs(in[i]);
            if (a > max_abs)
                max_abs = a;
        }
    }
    int sub = pick_pla_sub(max_abs, e, false);
    if (sub == 0) {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f64_one(in[i], step, e, mut);
        return;
    }
    double qgrid = e / (double)sub;
    double inv_q = 1.0 / qgrid;
    double tmp[QPLA_CHUNK];
    size_t a = 0, nseg = 0;
    while (a < n) {
        if (!isfinite(in[a])) {
            tmp[a] = in[a];
            a++;
            nseg++;
            continue;
        }
        double d0 = in[a] * inv_q;
        if (!(d0 > -1125899906842624.0 && d0 < 1125899906842624.0)) {
            tmp[a] = in[a];
            a++;
            nseg++;
            continue;
        }
        int64_t k0 = (int64_t)__builtin_llrint(d0);
        double s_min = -INFINITY, s_max = INFINITY;
        size_t best_b = a;
        int64_t best_m = 0;
        for (size_t i = a + 1; i < n; i++) {
            if (!isfinite(in[i]))
                break;
            double dt = (double)(i - a);
            double lo = ((in[i] - e) * inv_q - (double)k0) / dt;
            double hi = ((in[i] + e) * inv_q - (double)k0) / dt;
            if (!(lo > -1e15 && lo < 1e15 && hi > -1e15 && hi < 1e15))
                break;
            double nmin = lo > s_min ? lo : s_min;
            double nmax = hi < s_max ? hi : s_max;
            int64_t m_lo = i64_ceil_d(nmin);
            int64_t m_hi = i64_floor_d(nmax);
            if (m_lo > m_hi)
                break;
            int64_t m = (m_lo <= 0 && 0 <= m_hi) ? 0 : (m_lo + m_hi) / 2;
            int64_t ke = k0 + (int64_t)(i - a) * m;
            if (ke >= 1125899906842624LL || ke <= -1125899906842624LL)
                break;
            double ye = ke == 0 ? 0.0 : (double)ke * qgrid;
            if (fabs(ye - in[i]) > e)
                break;
            s_min = nmin;
            s_max = nmax;
            best_b = i;
            best_m = m;
        }
        /* Strict single-pass verification of every sample in [a..best_b] */
        for (size_t i = a; i <= best_b; i++) {
            int64_t ki = k0 + (int64_t)(i - a) * best_m;
            double yi = ki == 0 ? 0.0 : (double)ki * qgrid;
            if (fabs(yi - in[i]) > e || (int64_t)__builtin_llrint(yi / qgrid) != ki) {
                best_b = i > a ? i - 1 : a;
                break;
            }
        }
        for (size_t i = a; i <= best_b; i++) {
            int64_t ki = k0 + (int64_t)(i - a) * best_m;
            double yi = ki == 0 ? 0.0 : (double)ki * qgrid;
            if (best_b == a && (fabs(yi - in[a]) > e || (int64_t)__builtin_llrint(yi / qgrid) != ki))
                yi = in[a];
            tmp[i] = yi;
        }
        nseg++;
        a = best_b + 1;
    }
    if (n >= nseg * 10) {
        memcpy(out, tmp, n * sizeof(double));
    } else {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f64_one(in[i], step, e, mut);
    }
}

static void bound_f32_chunk(const float *in, float *out, size_t n, double e, int mut)
{
    double step = 2.0 * e;
    if (n < 8 || UNLIKELY(mut != QM_NONE)) {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f32_one(in[i], step, e, mut);
        return;
    }
    double max_abs = 0.0;
    for (size_t i = 0; i < n; i++) {
        if (isfinite(in[i])) {
            double a = fabs((double)in[i]);
            if (a > max_abs)
                max_abs = a;
        }
    }
    int sub = pick_pla_sub(max_abs, e, true);
    if (sub == 0) {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f32_one(in[i], step, e, mut);
        return;
    }
    double qgrid = e / (double)sub;
    double inv_q = 1.0 / qgrid;
    float tmp[QPLA_CHUNK];
    size_t a = 0, nseg = 0;
    while (a < n) {
        if (!isfinite(in[a])) {
            tmp[a] = in[a];
            a++;
            nseg++;
            continue;
        }
        double d0 = (double)in[a] * inv_q;
        if (!(d0 > -4194304.0 && d0 < 4194304.0)) {
            tmp[a] = in[a];
            a++;
            nseg++;
            continue;
        }
        int64_t k0 = (int64_t)__builtin_llrint(d0);
        double s_min = -INFINITY, s_max = INFINITY;
        size_t best_b = a;
        int64_t best_m = 0;
        for (size_t i = a + 1; i < n; i++) {
            if (!isfinite(in[i]))
                break;
            double vi = (double)in[i];
            double dt = (double)(i - a);
            double lo = ((vi - e) * inv_q - (double)k0) / dt;
            double hi = ((vi + e) * inv_q - (double)k0) / dt;
            if (!(lo > -1e9 && lo < 1e9 && hi > -1e9 && hi < 1e9))
                break;
            double nmin = lo > s_min ? lo : s_min;
            double nmax = hi < s_max ? hi : s_max;
            int64_t m_lo = i64_ceil_d(nmin);
            int64_t m_hi = i64_floor_d(nmax);
            if (m_lo > m_hi)
                break;
            int64_t m = (m_lo <= 0 && 0 <= m_hi) ? 0 : (m_lo + m_hi) / 2;
            int64_t ke = k0 + (int64_t)(i - a) * m;
            if (ke >= 4194304 || ke <= -4194304)
                break;
            float ye = ke == 0 ? 0.0f : (float)((double)ke * qgrid);
            if (fabs((double)ye - vi) > e)
                break;
            s_min = nmin;
            s_max = nmax;
            best_b = i;
            best_m = m;
        }
        for (size_t i = a; i <= best_b; i++) {
            int64_t ki = k0 + (int64_t)(i - a) * best_m;
            float yi = ki == 0 ? 0.0f : (float)((double)ki * qgrid);
            if (fabs((double)yi - (double)in[i]) > e || (int64_t)__builtin_llrint((double)yi / qgrid) != ki) {
                best_b = i > a ? i - 1 : a;
                break;
            }
        }
        for (size_t i = a; i <= best_b; i++) {
            int64_t ki = k0 + (int64_t)(i - a) * best_m;
            float yi = ki == 0 ? 0.0f : (float)((double)ki * qgrid);
            if (best_b == a && (fabs((double)yi - (double)in[a]) > e || (int64_t)__builtin_llrint((double)yi / qgrid) != ki))
                yi = in[a];
            tmp[i] = yi;
        }
        nseg++;
        a = best_b + 1;
    }
    if (n >= nseg * 10) {
        memcpy(out, tmp, n * sizeof(float));
    } else {
        for (size_t i = 0; i < n; i++)
            out[i] = arbq_f32_one(in[i], step, e, mut);
    }
}

/* ---- SIMD fast paths for STEP10 / STEP2 (bit-identical to scalar under FE_TONEAREST) ---- */

static void step_f32_vec(const float *in, float *out, size_t n, double scale, double inv, int64_t max_k,
                         double pre_lim, int mut)
{
    size_t i = 0;
#if defined(__AVX512DQ__) && defined(__AVX512VL__)
    if (LIKELY(mut == QM_NONE)) {
        const __m256d vsc = _mm256_set1_pd(scale);
        const __m256d vinv = _mm256_set1_pd(inv);
        const __m256d vlim = _mm256_set1_pd((double)max_k + 0.5);
        const __m256d vabs = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7fffffffffffffffll));
        const __m256i vmax = _mm256_set1_epi64x(max_k);
        const __m256i vmin = _mm256_set1_epi64x(-max_k);
        const __m256i vzero = _mm256_setzero_si256();
        for (; i + 4 <= n; i += 4) {
            __m128 vf = _mm_loadu_ps(in + i);
            __m256d vd = _mm256_cvtps_pd(vf);
            __m256d d = _mm256_mul_pd(vd, vsc);
            __mmask8 in_rng = _mm256_cmp_pd_mask(_mm256_and_pd(d, vabs), vlim, _CMP_LT_OQ);
            if (LIKELY(in_rng == 0x0f)) {
                __m256i ki = _mm256_cvtpd_epi64(d);
                __mmask8 ok = _mm256_cmpge_epi64_mask(ki, vmin) & _mm256_cmple_epi64_mask(ki, vmax);
                if (LIKELY(ok == 0x0f)) {
                    __m256d kd = _mm256_cvtepi64_pd(ki);
                    __mmask8 nz = _mm256_cmpneq_epi64_mask(ki, vzero);
                    __m256d back = _mm256_maskz_mul_pd(nz, kd, vinv);
                    _mm_storeu_ps(out + i, _mm256_cvtpd_ps(back));
                    continue;
                }
            }
            for (size_t j = 0; j < 4; j++)
                out[i + j] = step_f32_one(in[i + j], scale, inv, max_k, pre_lim, mut);
        }
    }
#elif defined(__AVX2__)
    if (LIKELY(mut == QM_NONE)) {
        /* 1.5 * 2^52 magic rounding (same as src/codec_typed.c:874): exact for |d| < 2^51 under FE_TONEAREST */
        const __m256d vsc = _mm256_set1_pd(scale);
        const __m256d vinv = _mm256_set1_pd(inv);
        const __m256d vmag = _mm256_set1_pd(6755399441055744.0);
        const __m256d vlim = _mm256_set1_pd((double)max_k + 0.5);
        const __m256d vabs = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7fffffffffffffffll));
        const __m256d vmax = _mm256_set1_pd((double)max_k);
        const __m256d vzero = _mm256_setzero_pd();
        for (; i + 4 <= n; i += 4) {
            __m128 vf = _mm_loadu_ps(in + i);
            __m256d vd = _mm256_cvtps_pd(vf);
            __m256d d = _mm256_mul_pd(vd, vsc);
            int m1 = _mm256_movemask_pd(_mm256_cmp_pd(_mm256_and_pd(d, vabs), vlim, _CMP_LT_OQ));
            if (LIKELY(m1 == 0x0f)) {
                __m256d kd = _mm256_sub_pd(_mm256_add_pd(d, vmag), vmag);
                int m2 = _mm256_movemask_pd(_mm256_cmp_pd(_mm256_and_pd(kd, vabs), vmax, _CMP_LE_OQ));
                if (LIKELY(m2 == 0x0f)) {
                    __m256d nz = _mm256_cmp_pd(kd, vzero, _CMP_NEQ_OQ);
                    __m256d back = _mm256_and_pd(nz, _mm256_mul_pd(kd, vinv));
                    _mm_storeu_ps(out + i, _mm256_cvtpd_ps(back));
                    continue;
                }
            }
            for (size_t j = 0; j < 4; j++)
                out[i + j] = step_f32_one(in[i + j], scale, inv, max_k, pre_lim, mut);
        }
    }
#endif
    for (; i < n; i++)
        out[i] = step_f32_one(in[i], scale, inv, max_k, pre_lim, mut);
}

static void step_f64_vec(const double *in, double *out, size_t n, double scale, double inv, bool mul, int64_t max_k,
                         double pre_lim, int mut)
{
    size_t i = 0;
#if defined(__AVX512DQ__) && defined(__AVX512VL__)
    if (LIKELY(mut == QM_NONE)) {
        const __m256d vsc = _mm256_set1_pd(scale);
        const __m256d vinv = _mm256_set1_pd(inv);
        const __m256d vlim = _mm256_set1_pd((double)max_k + 0.5);
        const __m256d vabs = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7fffffffffffffffll));
        const __m256i vmax = _mm256_set1_epi64x(max_k);
        const __m256i vmin = _mm256_set1_epi64x(-max_k);
        const __m256i vzero = _mm256_setzero_si256();
        for (; i + 4 <= n; i += 4) {
            __m256d vd = _mm256_loadu_pd(in + i);
            __m256d d = _mm256_mul_pd(vd, vsc);
            __mmask8 in_rng = _mm256_cmp_pd_mask(_mm256_and_pd(d, vabs), vlim, _CMP_LT_OQ);
            if (LIKELY(in_rng == 0x0f)) {
                __m256i ki = _mm256_cvtpd_epi64(d);
                __mmask8 ok = _mm256_cmpge_epi64_mask(ki, vmin) & _mm256_cmple_epi64_mask(ki, vmax);
                if (LIKELY(ok == 0x0f)) {
                    __m256d kd = _mm256_cvtepi64_pd(ki);
                    __mmask8 nz = _mm256_cmpneq_epi64_mask(ki, vzero);
                    __m256d back = mul ? _mm256_maskz_mul_pd(nz, kd, vinv) : _mm256_maskz_div_pd(nz, kd, vsc);
                    _mm256_storeu_pd(out + i, back);
                    continue;
                }
            }
            for (size_t j = 0; j < 4; j++)
                out[i + j] = step_f64_one(in[i + j], scale, inv, mul, max_k, pre_lim, mut);
        }
    }
#elif defined(__AVX2__)
    if (LIKELY(mut == QM_NONE)) {
        const __m256d vsc = _mm256_set1_pd(scale);
        const __m256d vinv = _mm256_set1_pd(inv);
        const __m256d vmag = _mm256_set1_pd(6755399441055744.0);
        const __m256d vlim = _mm256_set1_pd((double)max_k + 0.5);
        const __m256d vabs = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7fffffffffffffffll));
        const __m256d vmax = _mm256_set1_pd((double)max_k);
        const __m256d vzero = _mm256_setzero_pd();
        for (; i + 4 <= n; i += 4) {
            __m256d vd = _mm256_loadu_pd(in + i);
            __m256d d = _mm256_mul_pd(vd, vsc);
            int m1 = _mm256_movemask_pd(_mm256_cmp_pd(_mm256_and_pd(d, vabs), vlim, _CMP_LT_OQ));
            if (LIKELY(m1 == 0x0f)) {
                __m256d kd = _mm256_sub_pd(_mm256_add_pd(d, vmag), vmag);
                int m2 = _mm256_movemask_pd(_mm256_cmp_pd(_mm256_and_pd(kd, vabs), vmax, _CMP_LE_OQ));
                if (LIKELY(m2 == 0x0f)) {
                    __m256d nz = _mm256_cmp_pd(kd, vzero, _CMP_NEQ_OQ);
                    __m256d back = _mm256_and_pd(nz, mul ? _mm256_mul_pd(kd, vinv) : _mm256_div_pd(kd, vsc));
                    _mm256_storeu_pd(out + i, back);
                    continue;
                }
            }
            for (size_t j = 0; j < 4; j++)
                out[i + j] = step_f64_one(in[i + j], scale, inv, mul, max_k, pre_lim, mut);
        }
    }
#endif
    for (; i < n; i++)
        out[i] = step_f64_one(in[i], scale, inv, mul, max_k, pre_lim, mut);
}

/* ---- Noinline entry bodies (must not inline into fp_nearest wrapper: fpmode.h) ---- */

static __attribute__((noinline)) void quant_f32_nearest(const float *in, float *out, size_t n, const quant_cfg *cfg,
                                                        int mut)
{
    if (!cfg || cfg->mode == QUANT_NONE || quant_mode_is_filter(cfg->mode)) {
        if (out != in && n)
            memcpy(out, in, n * sizeof(float));
        return;
    }
    if (cfg->mode == QUANT_MANTISSA) {
        int m = cfg->exp;
        for (size_t i = 0; i < n; i++)
            out[i] = mantissa_f32_one(in[i], m, mut);
        return;
    }
    if (cfg->mode == QUANT_BOUND) {
        for (size_t off = 0; off < n; off += QPLA_CHUNK)
            bound_f32_chunk(in + off, out + off, MIN((size_t)QPLA_CHUNK, n - off), cfg->band, mut);
        return;
    }
    int e = f32_scale_idx(cfg);
    if (e < 0) {
        if (out != in && n)
            memcpy(out, in, n * sizeof(float));
        return;
    }
    int64_t max_k = f32_max_k(e);
    step_f32_vec(in, out, n, q_f32_scale[e], q_f32_inv[e], max_k, (double)(max_k + 2), mut);
}

static __attribute__((noinline)) void quant_f64_nearest(const double *in, double *out, size_t n, const quant_cfg *cfg,
                                                        int mut)
{
    if (!cfg || cfg->mode == QUANT_NONE || quant_mode_is_filter(cfg->mode)) {
        if (out != in && n)
            memcpy(out, in, n * sizeof(double));
        return;
    }
    if (cfg->mode == QUANT_MANTISSA) {
        int m = cfg->exp;
        for (size_t i = 0; i < n; i++)
            out[i] = mantissa_f64_one(in[i], m, mut);
        return;
    }
    if (cfg->mode == QUANT_BOUND) {
        for (size_t off = 0; off < n; off += QPLA_CHUNK)
            bound_f64_chunk(in + off, out + off, MIN((size_t)QPLA_CHUNK, n - off), cfg->band, mut);
        return;
    }
    int e = f64_scale_idx(cfg);
    if (e < 0) {
        if (out != in && n)
            memcpy(out, in, n * sizeof(double));
        return;
    }
    bool mul = e >= QUANT_F64_NEG_DEC_OFF;
    int64_t max_k = f64_max_k(e);
    step_f64_vec(in, out, n, q_f64_scale[e], q_f64_inv[e], mul, max_k, (double)(max_k + 2), mut);
}

void quant_f32(const float *in, float *out, size_t n, const quant_cfg *cfg)
{
    int mut = q_mutant();
    if (UNLIKELY(mut == QM_NONEAREST)) {
        quant_f32_nearest(in, out, n, cfg, mut);
        return;
    }
    fp_mode m = fp_nearest();
    quant_f32_nearest(in, out, n, cfg, mut);
    fp_restore(m);
}

void quant_f64(const double *in, double *out, size_t n, const quant_cfg *cfg)
{
    int mut = q_mutant();
    if (UNLIKELY(mut == QM_NONEAREST)) {
        quant_f64_nearest(in, out, n, cfg, mut);
        return;
    }
    fp_mode m = fp_nearest();
    quant_f64_nearest(in, out, n, cfg, mut);
    fp_restore(m);
}

void quant_vals(int type, const void *in, void *out, size_t n, const quant_cfg *cfg)
{
    if (type == TSDB_FLOAT32) {
        quant_f32((const float *)in, (float *)out, n, cfg);
    } else if (type == TSDB_FLOAT64) {
        quant_f64((const double *)in, (double *)out, n, cfg);
    } else if (out != in && n) {
        memcpy(out, in, n * type_width(type));
    }
}

/* ============================================================================
 * Lossless BLK_QUANT_STEP block codec (block kind 21, FORMAT_VERSION 12)
 *
 * Layout (uncompressed inner payload; block_wrap_src adds optional BLK_ZSTD):
 *   [0..7]   double step (finite, > 0)
 *   [8]      u8 submode: 0 = delta-1, 1 = constant-slope RLE (len, dk0, slope_m)
 *   [9..11]  u8[3] reserved = 0
 *   [12..15] u32 nexc (<= n)
 *   [16..19] u32 len1 (submode 0: ntags; submode 1: nseg)
 *   [20..23] u32 len2 (submode 0: nextra; submode 1: ntags)
 *   [24..]   exceptions: nexc * (u32 pos + raw value (4B f32 or 8B f64))
 *            submode 0: i64 k0, u8 tags[ntags], u8 extra[nextra]
 *            submode 1: u8 lens (nseg entries: <255 or 255+u16), u8 tags[ntags], u8 extra[...]
 *
 * Tag encoding for signed int64 deltas/slopes:
 *   0..253 -> zigzag(i32) inline (covers [-126, +126] in 1 byte)
 *   254    -> 4-byte i32 in extra
 *   255    -> 8-byte i64 in extra
 * ============================================================================ */

#define QSTEP_HDR 24
#define QSTEP_SUB_DELTA1 0
#define QSTEP_SUB_SLOPE_RLE 1

size_t quant_step_bound(size_t n) { return 64 + n * 12; }

static inline uint32_t qzz32(int32_t x) { return ((uint32_t)x << 1) ^ (uint32_t)(x >> 31); }
static inline int32_t qunzz32(uint32_t z) { return (int32_t)(z >> 1) ^ -(int32_t)(z & 1); }

static inline void qtag_put(int64_t x, uint8_t *tags, size_t *nt, uint8_t *extra, size_t *ne)
{
    if (x >= -126 && x <= 126) {
        tags[(*nt)++] = (uint8_t)qzz32((int32_t)x);
    } else if (x >= INT32_MIN && x <= INT32_MAX) {
        int32_t v32 = (int32_t)x;
        tags[(*nt)++] = 254u;
        memcpy(extra + *ne, &v32, 4);
        *ne += 4;
    } else {
        tags[(*nt)++] = 255u;
        memcpy(extra + *ne, &x, 8);
        *ne += 8;
    }
}

static inline bool qtag_get(const uint8_t *tags, size_t ntags, size_t *ti, const uint8_t *extra, size_t nextra,
                            size_t *ei, int64_t *out)
{
    if (*ti >= ntags)
        return false;
    uint8_t t = tags[(*ti)++];
    if (t < 254u) {
        *out = (int64_t)qunzz32(t);
        return true;
    }
    if (t == 254u) {
        if (nextra - *ei < 4)
            return false;
        int32_t v32;
        memcpy(&v32, extra + *ei, 4);
        *ei += 4;
        *out = (int64_t)v32;
        return true;
    }
    if (nextra - *ei < 8)
        return false;
    int64_t v64;
    memcpy(&v64, extra + *ei, 8);
    *ei += 8;
    *out = v64;
    return true;
}

static size_t qstep_encode_ints(const int64_t *kv, size_t n, double step, const uint8_t *exc, size_t nexc,
                                size_t exc_stride, uint8_t *out)
{
    size_t exc_bytes = nexc * exc_stride;
    /* Encode submode 0 (delta-1) into out, and submode 1 (slope-RLE) into temp if n >= 4; pick smaller */
    uint8_t *tags0 = malloc(n);
    uint8_t *extra0 = malloc(n * 8);
    if (!tags0 || !extra0) {
        free(tags0);
        free(extra0);
        return 0;
    }
    size_t nt0 = 0, ne0 = 0;
    for (size_t i = 1; i < n; i++) {
        int64_t dk = (int64_t)((uint64_t)kv[i] - (uint64_t)kv[i - 1]);
        qtag_put(dk, tags0, &nt0, extra0, &ne0);
    }
    size_t sz0 = QSTEP_HDR + exc_bytes + 8 + nt0 + ne0;

    /* Submode 1 (constant-slope RLE): check if runs are shorter than delta-1 */
    uint8_t *lens1 = NULL, *tags1 = NULL, *extra1 = NULL;
    size_t lbytes1 = 0, nseg1 = 0, nt1 = 0, ne1 = 0, sz1 = SIZE_MAX;
    if (n >= 4) {
        lens1 = malloc(n + 2 * (n / 255 + 2));
        tags1 = malloc(n);
        extra1 = malloc(n * 8);
        if (lens1 && tags1 && extra1) {
            int64_t prev_k = 0;
            size_t a = 0;
            while (a < n) {
                size_t b = a;
                int64_t m = 0;
                if (a + 1 < n) {
                    m = (int64_t)((uint64_t)kv[a + 1] - (uint64_t)kv[a]);
                    b = a + 1;
                    while (b + 1 < n && (int64_t)((uint64_t)kv[b + 1] - (uint64_t)kv[b]) == m && (b - a + 1) < 65535)
                        b++;
                    if (b == a + 1 && a + 3 < n &&
                        (int64_t)((uint64_t)kv[a + 2] - (uint64_t)kv[a + 1]) ==
                            (int64_t)((uint64_t)kv[a + 3] - (uint64_t)kv[a + 2]))
                        b = a;
                }
                uint16_t slen = (uint16_t)(b - a + 1);
                if (slen < 255) {
                    lens1[lbytes1++] = (uint8_t)slen;
                } else {
                    lens1[lbytes1++] = 255u;
                    memcpy(lens1 + lbytes1, &slen, 2);
                    lbytes1 += 2;
                }
                nseg1++;
                qtag_put((int64_t)((uint64_t)kv[a] - (uint64_t)prev_k), tags1, &nt1, extra1, &ne1);
                if (slen > 1)
                    qtag_put(m, tags1, &nt1, extra1, &ne1);
                prev_k = kv[b];
                a = b + 1;
            }
            sz1 = QSTEP_HDR + exc_bytes + lbytes1 + nt1 + ne1;
        }
    }

    bool use_rle = sz1 < sz0;
    memcpy(out, &step, 8);
    out[8] = use_rle ? QSTEP_SUB_SLOPE_RLE : QSTEP_SUB_DELTA1;
    out[9] = out[10] = out[11] = 0;
    store32(out + 12, (uint32_t)nexc);
    uint8_t *p = out + QSTEP_HDR;
    if (exc_bytes) {
        memcpy(p, exc, exc_bytes);
        p += exc_bytes;
    }
    if (use_rle) {
        store32(out + 16, (uint32_t)nseg1);
        store32(out + 20, (uint32_t)nt1);
        memcpy(p, lens1, lbytes1);
        p += lbytes1;
        memcpy(p, tags1, nt1);
        p += nt1;
        memcpy(p, extra1, ne1);
        p += ne1;
    } else {
        store32(out + 16, (uint32_t)nt0);
        store32(out + 20, (uint32_t)ne0);
        memcpy(p, &kv[0], 8);
        p += 8;
        memcpy(p, tags0, nt0);
        p += nt0;
        memcpy(p, extra0, ne0);
        p += ne0;
    }
    free(tags0);
    free(extra0);
    free(lens1);
    free(tags1);
    free(extra1);
    return (size_t)(p - out);
}

/* Zero-allocation direct decode into out (safe inside bg_run SIGBUS guards: src/busguard.h). */
static inline void qstep_write_val(void *out, size_t idx, int64_t k, double step, bool is_f32)
{
    if (is_f32)
        ((float *)out)[idx] = k == 0 ? 0.0f : (float)((double)k * step);
    else
        ((double *)out)[idx] = k == 0 ? 0.0 : (double)k * step;
}

static int qstep_decode_direct(const uint8_t *in, size_t len, size_t n, bool is_f32, void *out)
{
    if (n == 0)
        return len == 0 ? 0 : TSDB_ERR_CORRUPT;
    if (len < QSTEP_HDR)
        return TSDB_ERR_CORRUPT;
    double step;
    memcpy(&step, in, 8);
    if (!isfinite(step) || !(step > 0.0))
        return TSDB_ERR_CORRUPT;
    uint8_t submode = in[8];
    if (in[9] || in[10] || in[11])
        return TSDB_ERR_CORRUPT;
    uint32_t nexc = load32(in + 12);
    uint32_t len1 = load32(in + 16);
    uint32_t len2 = load32(in + 20);
    if (nexc > n)
        return TSDB_ERR_CORRUPT;
    size_t val_width = is_f32 ? 4 : 8;
    size_t exc_stride = 4 + val_width;
    if ((len - QSTEP_HDR) / exc_stride < nexc)
        return TSDB_ERR_CORRUPT;
    size_t exc_bytes = (size_t)nexc * exc_stride;
    const uint8_t *exc = in + QSTEP_HDR;
    const uint8_t *p = exc + exc_bytes;
    const uint8_t *end = in + len;

    if (submode == QSTEP_SUB_DELTA1) {
        if ((size_t)(end - p) < 8)
            return TSDB_ERR_CORRUPT;
        if (len1 != n - 1)
            return TSDB_ERR_CORRUPT;
        int64_t cur;
        memcpy(&cur, p, 8);
        p += 8;
        if ((size_t)(end - p) < (size_t)len1 || (size_t)(end - p) - (size_t)len1 != (size_t)len2)
            return TSDB_ERR_CORRUPT;
        const uint8_t *tags = p;
        const uint8_t *extra = p + len1;
        size_t ti = 0, ei = 0;
        qstep_write_val(out, 0, cur, step, is_f32);
        for (size_t i = 1; i < n; i++) {
            int64_t dk;
            if (!qtag_get(tags, len1, &ti, extra, len2, &ei, &dk))
                return TSDB_ERR_CORRUPT;
            cur = (int64_t)((uint64_t)cur + (uint64_t)dk);
            qstep_write_val(out, i, cur, step, is_f32);
        }
        if (ti != len1 || ei != len2)
            return TSDB_ERR_CORRUPT;
    } else if (submode == QSTEP_SUB_SLOPE_RLE) {
        uint32_t nseg = len1, ntags = len2;
        if (nseg == 0 || nseg > n || ntags > n)
            return TSDB_ERR_CORRUPT;
        const uint8_t *lp = p;
        size_t sum_len = 0, want_tags = 0;
        for (uint32_t s = 0; s < nseg; s++) {
            if (p >= end)
                return TSDB_ERR_CORRUPT;
            uint16_t slen;
            if (*p < 255u) {
                slen = *p++;
            } else {
                p++;
                if ((size_t)(end - p) < 2)
                    return TSDB_ERR_CORRUPT;
                memcpy(&slen, p, 2);
                p += 2;
            }
            if (slen == 0 || slen > n - sum_len)
                return TSDB_ERR_CORRUPT;
            sum_len += slen;
            want_tags += slen == 1 ? 1 : 2;
        }
        if (sum_len != n || want_tags != ntags || (size_t)(end - p) < ntags)
            return TSDB_ERR_CORRUPT;
        const uint8_t *tags = p;
        const uint8_t *extra = p + ntags;
        size_t nextra = (size_t)(end - extra);
        size_t ti = 0, ei = 0, out_i = 0;
        int64_t prev_k = 0;
        p = lp;
        for (uint32_t s = 0; s < nseg; s++) {
            uint16_t slen;
            if (*p < 255u) {
                slen = *p++;
            } else {
                p++;
                memcpy(&slen, p, 2);
                p += 2;
            }
            int64_t dk0;
            if (!qtag_get(tags, ntags, &ti, extra, nextra, &ei, &dk0))
                return TSDB_ERR_CORRUPT;
            int64_t k0 = (int64_t)((uint64_t)prev_k + (uint64_t)dk0);
            qstep_write_val(out, out_i, k0, step, is_f32);
            if (slen > 1) {
                int64_t m;
                if (!qtag_get(tags, ntags, &ti, extra, nextra, &ei, &m))
                    return TSDB_ERR_CORRUPT;
                for (uint16_t j = 1; j < slen; j++) {
                    int64_t kj = (int64_t)((uint64_t)k0 + (uint64_t)j * (uint64_t)m);
                    qstep_write_val(out, out_i + j, kj, step, is_f32);
                }
                prev_k = (int64_t)((uint64_t)k0 + (uint64_t)(slen - 1) * (uint64_t)m);
            } else {
                prev_k = k0;
            }
            out_i += slen;
        }
        if (ti != ntags || ei != nextra || out_i != n)
            return TSDB_ERR_CORRUPT;
    } else {
        return TSDB_ERR_CORRUPT;
    }

    uint32_t prev_pos = 0;
    for (uint32_t i = 0; i < nexc; i++) {
        uint32_t pos = load32(exc + (size_t)i * exc_stride);
        if (pos >= n || (i > 0 && pos <= prev_pos))
            return TSDB_ERR_CORRUPT;
        prev_pos = pos;
        memcpy((uint8_t *)out + (size_t)pos * val_width, exc + (size_t)i * exc_stride + 4, val_width);
    }
    return 0;
}

static __attribute__((noinline)) size_t quant_step_encode_f32_nearest(const float *in, size_t n, double step,
                                                                      uint8_t *out)
{
    if (n == 0 || n > UINT32_MAX || !isfinite(step) || !(step > 0.0))
        return 0;
    size_t max_exc = n / 8;
    int64_t *kv = malloc(n * sizeof(int64_t));
    uint8_t *exc = malloc((max_exc + 1) * 8);
    if (!kv || !exc) {
        free(kv);
        free(exc);
        return 0;
    }
    size_t nexc = 0;
    int64_t prev = 0;
    bool ok = true;
    for (size_t i = 0; i < n; i++) {
        float v = in[i];
        double d = (double)v / step;
        bool exact = false;
        int64_t k = 0;
        if (isfinite(v) && d > -4503599627370496.0 && d < 4503599627370496.0) {
            k = (int64_t)__builtin_llrint(d);
            float back = k == 0 ? 0.0f : (float)((double)k * step);
            uint32_t a, b;
            memcpy(&a, &back, 4);
            memcpy(&b, &v, 4);
            exact = (a == b);
        }
        if (exact) {
            kv[i] = k;
            prev = k;
        } else {
            if (nexc >= max_exc) {
                ok = false;
                break;
            }
            store32(exc + nexc * 8, (uint32_t)i);
            memcpy(exc + nexc * 8 + 4, &v, 4);
            nexc++;
            kv[i] = prev;
        }
    }
    size_t r = ok ? qstep_encode_ints(kv, n, step, exc, nexc, 8, out) : 0;
    free(kv);
    free(exc);
    return r;
}

size_t quant_step_encode_f32(const float *in, size_t n, double step, uint8_t *out)
{
    fp_mode m_ = fp_nearest();
    size_t r_ = quant_step_encode_f32_nearest(in, n, step, out);
    fp_restore(m_);
    return r_;
}

static __attribute__((noinline)) int quant_step_decode_f32_nearest(const uint8_t *in, size_t len, size_t n,
                                                                   float *out)
{
    return qstep_decode_direct(in, len, n, true, out);
}

int quant_step_decode_f32(const uint8_t *in, size_t len, size_t n, float *out)
{
    fp_mode m_ = fp_nearest();
    int r_ = quant_step_decode_f32_nearest(in, len, n, out);
    fp_restore(m_);
    return r_;
}

static __attribute__((noinline)) size_t quant_step_encode_f64_nearest(const double *in, size_t n, double step,
                                                                      uint8_t *out)
{
    if (n == 0 || n > UINT32_MAX || !isfinite(step) || !(step > 0.0))
        return 0;
    size_t max_exc = n / 8;
    int64_t *kv = malloc(n * sizeof(int64_t));
    uint8_t *exc = malloc((max_exc + 1) * 12);
    if (!kv || !exc) {
        free(kv);
        free(exc);
        return 0;
    }
    size_t nexc = 0;
    int64_t prev = 0;
    bool ok = true;
    for (size_t i = 0; i < n; i++) {
        double v = in[i];
        double d = v / step;
        bool exact = false;
        int64_t k = 0;
        if (isfinite(v) && d > -4503599627370496.0 && d < 4503599627370496.0) {
            k = (int64_t)__builtin_llrint(d);
            double back = k == 0 ? 0.0 : (double)k * step;
            uint64_t a, b;
            memcpy(&a, &back, 8);
            memcpy(&b, &v, 8);
            exact = (a == b);
        }
        if (exact) {
            kv[i] = k;
            prev = k;
        } else {
            if (nexc >= max_exc) {
                ok = false;
                break;
            }
            store32(exc + nexc * 12, (uint32_t)i);
            memcpy(exc + nexc * 12 + 4, &v, 8);
            nexc++;
            kv[i] = prev;
        }
    }
    size_t r = ok ? qstep_encode_ints(kv, n, step, exc, nexc, 12, out) : 0;
    free(kv);
    free(exc);
    return r;
}

size_t quant_step_encode_f64(const double *in, size_t n, double step, uint8_t *out)
{
    fp_mode m_ = fp_nearest();
    size_t r_ = quant_step_encode_f64_nearest(in, n, step, out);
    fp_restore(m_);
    return r_;
}

static __attribute__((noinline)) int quant_step_decode_f64_nearest(const uint8_t *in, size_t len, size_t n,
                                                                   double *out)
{
    return qstep_decode_direct(in, len, n, false, out);
}

int quant_step_decode_f64(const uint8_t *in, size_t len, size_t n, double *out)
{
    fp_mode m_ = fp_nearest();
    int r_ = quant_step_decode_f64_nearest(in, len, n, out);
    fp_restore(m_);
    return r_;
}

/* Try candidate steps derived from hint_e: {2e, e/64, e/16, e/4}. Keep BLK_QUANT_STEP iff strictly smaller. */
size_t quant_step_try_f32(codec_ctx *c, int level, const float *v, size_t n, double hint_e, size_t best_len,
                          uint8_t *out)
{
    if (!isfinite(hint_e) || !(hint_e > 0.0) || n < 2)
        return best_len;
    size_t need = quant_step_bound(n);
    if (codec_scratch_reserve(c, need) != 0)
        return best_len;
    size_t wcap = block_bound(n);
    if (codec_alt_reserve(c, wcap) != 0)
        return best_len;
    double cands[4] = {2.0 * hint_e, hint_e / 64.0, hint_e / 16.0, hint_e / 4.0};
    for (int ci = 0; ci < 4; ci++) {
        double st = cands[ci];
        if (!isfinite(st) || !(st > 0.0))
            continue;
        size_t inner = quant_step_encode_f32_nearest(v, n, st, c->scratch);
        if (!inner)
            continue;
        size_t wrapped = block_wrap_src(c, level, BLK_QUANT_STEP, c->scratch, inner, c->alt);
        if (wrapped && wrapped < best_len) {
            memcpy(out, c->alt, wrapped);
            best_len = wrapped;
        }
    }
    return best_len;
}

size_t quant_step_try_f64(codec_ctx *c, int level, const double *v, size_t n, double hint_e, size_t best_len,
                          uint8_t *out)
{
    if (!isfinite(hint_e) || !(hint_e > 0.0) || n < 2)
        return best_len;
    size_t need = quant_step_bound(n);
    if (codec_scratch_reserve(c, need) != 0)
        return best_len;
    size_t wcap = block_bound(n);
    if (codec_alt_reserve(c, wcap) != 0)
        return best_len;
    double cands[4] = {2.0 * hint_e, hint_e / 64.0, hint_e / 16.0, hint_e / 4.0};
    for (int ci = 0; ci < 4; ci++) {
        double st = cands[ci];
        if (!isfinite(st) || !(st > 0.0))
            continue;
        size_t inner = quant_step_encode_f64_nearest(v, n, st, c->scratch);
        if (!inner)
            continue;
        size_t wrapped = block_wrap_src(c, level, BLK_QUANT_STEP, c->scratch, inner, c->alt);
        if (wrapped && wrapped < best_len) {
            memcpy(out, c->alt, wrapped);
            best_len = wrapped;
        }
    }
    return best_len;
}
