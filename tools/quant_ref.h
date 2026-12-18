/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Track L0 reference quantizer, filter simulators (store-on-change, deadband,
 * swinging door), and block-inspection helpers for lossy compression
 * experiments (docs/design-lossy.md §5.1, §5.2, §5.9, §6).
 *
 * No engine code is modified in L0: this header lives in tools/ and mirrors
 * the exact scale tables and rebuild rules of src/codec.c and src/codec_typed.c.
 */
#ifndef TSDB_TOOLS_QUANT_REF_H
#define TSDB_TOOLS_QUANT_REF_H

#include "../src/fpmode.h"
#include "../src/internal.h"

#include <float.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef enum {
    QR_NONE = 0,
    QR_STEP10 = 1,   /* step = 10^-exp (exp > 0: fractional, exp == 0: 1, exp < 0: dividing 10^(-exp)) */
    QR_STEP2 = 2,    /* step = 2^-exp  (exp > 0: fractional, exp < 0: dividing 2^(-exp)) */
    QR_MANTISSA = 3, /* keep exp stored mantissa bits (float32: 1..22, float64: 1..51) */
} qr_mode;

typedef struct qr_spec {
    qr_mode mode;
    int exp;
} qr_spec;

/* Exact scale and inverse tables from src/codec.c:366-380 (float32) */
#define QR_F32_NDEC 11
#define QR_F32_NBIN 24
#define QR_F32_NNEG_DEC 6
#define QR_F32_NNEG_BIN 10
#define QR_F32_NEG_DEC_OFF (QR_F32_NDEC + QR_F32_NBIN)
#define QR_F32_NEG_BIN_OFF (QR_F32_NEG_DEC_OFF + QR_F32_NNEG_DEC)
#define QR_F32_MAX_EXP (QR_F32_NEG_BIN_OFF + QR_F32_NNEG_BIN - 1)

/* Exact scale and inverse tables from src/codec_typed.c:779-811 (float64) */
#define QR_F64_NDEC 16
#define QR_F64_NBIN 30
#define QR_F64_NNEG_DEC 6
#define QR_F64_NNEG_BIN 10
#define QR_F64_NEG_DEC_OFF (QR_F64_NDEC + QR_F64_NBIN)
#define QR_F64_NEG_BIN_OFF (QR_F64_NEG_DEC_OFF + QR_F64_NNEG_DEC)
#define QR_F64_MAX_EXP (QR_F64_NEG_BIN_OFF + QR_F64_NNEG_BIN - 1)

#define QR_P2S(b) ((double)(1LL << (b)))
#define QR_P2I(b) (1.0 / (double)(1LL << (b)))

static const double qr_f32_scale[QR_F32_MAX_EXP + 1] = {
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
    QR_P2S(1),  QR_P2S(2),  QR_P2S(3),  QR_P2S(4),  QR_P2S(5),  QR_P2S(6),  QR_P2S(7),  QR_P2S(8),
    QR_P2S(9),  QR_P2S(10), QR_P2S(11), QR_P2S(12), QR_P2S(13), QR_P2S(14), QR_P2S(15), QR_P2S(16),
    QR_P2S(17), QR_P2S(18), QR_P2S(19), QR_P2S(20), QR_P2S(21), QR_P2S(22), QR_P2S(23), QR_P2S(24),
    1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6,
    QR_P2I(1), QR_P2I(2), QR_P2I(3), QR_P2I(4), QR_P2I(5), QR_P2I(6), QR_P2I(7), QR_P2I(8), QR_P2I(9), QR_P2I(10),
};

static const double qr_f32_inv[QR_F32_MAX_EXP + 1] = {
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10,
    QR_P2I(1),  QR_P2I(2),  QR_P2I(3),  QR_P2I(4),  QR_P2I(5),  QR_P2I(6),  QR_P2I(7),  QR_P2I(8),
    QR_P2I(9),  QR_P2I(10), QR_P2I(11), QR_P2I(12), QR_P2I(13), QR_P2I(14), QR_P2I(15), QR_P2I(16),
    QR_P2I(17), QR_P2I(18), QR_P2I(19), QR_P2I(20), QR_P2I(21), QR_P2I(22), QR_P2I(23), QR_P2I(24),
    1e1, 1e2, 1e3, 1e4, 1e5, 1e6,
    QR_P2S(1), QR_P2S(2), QR_P2S(3), QR_P2S(4), QR_P2S(5), QR_P2S(6), QR_P2S(7), QR_P2S(8), QR_P2S(9), QR_P2S(10),
};

static const double qr_f64_scale[QR_F64_MAX_EXP + 1] = {
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
    QR_P2S(1),  QR_P2S(2),  QR_P2S(3),  QR_P2S(4),  QR_P2S(5),  QR_P2S(6),  QR_P2S(7),  QR_P2S(8),
    QR_P2S(9),  QR_P2S(10), QR_P2S(11), QR_P2S(12), QR_P2S(13), QR_P2S(14), QR_P2S(15), QR_P2S(16),
    QR_P2S(17), QR_P2S(18), QR_P2S(19), QR_P2S(20), QR_P2S(21), QR_P2S(22), QR_P2S(23), QR_P2S(24),
    QR_P2S(25), QR_P2S(26), QR_P2S(27), QR_P2S(28), QR_P2S(29), QR_P2S(30),
    1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6,
    QR_P2I(1), QR_P2I(2), QR_P2I(3), QR_P2I(4), QR_P2I(5), QR_P2I(6), QR_P2I(7), QR_P2I(8), QR_P2I(9), QR_P2I(10),
};

static const double qr_f64_inv[QR_F64_MAX_EXP + 1] = {
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15,
    QR_P2I(1),  QR_P2I(2),  QR_P2I(3),  QR_P2I(4),  QR_P2I(5),  QR_P2I(6),  QR_P2I(7),  QR_P2I(8),
    QR_P2I(9),  QR_P2I(10), QR_P2I(11), QR_P2I(12), QR_P2I(13), QR_P2I(14), QR_P2I(15), QR_P2I(16),
    QR_P2I(17), QR_P2I(18), QR_P2I(19), QR_P2I(20), QR_P2I(21), QR_P2I(22), QR_P2I(23), QR_P2I(24),
    QR_P2I(25), QR_P2I(26), QR_P2I(27), QR_P2I(28), QR_P2I(29), QR_P2I(30),
    1e1, 1e2, 1e3, 1e4, 1e5, 1e6,
    QR_P2S(1), QR_P2S(2), QR_P2S(3), QR_P2S(4), QR_P2S(5), QR_P2S(6), QR_P2S(7), QR_P2S(8), QR_P2S(9), QR_P2S(10),
};

#undef QR_P2S
#undef QR_P2I

/* Map (mode, exp) to codec scale index, or -1 if invalid for the type. */
static inline int qr_f32_scale_idx(qr_spec s)
{
    if (s.mode == QR_STEP10) {
        if (s.exp >= 0 && s.exp < QR_F32_NDEC)
            return s.exp;
        if (s.exp <= -1 && s.exp >= -QR_F32_NNEG_DEC)
            return QR_F32_NEG_DEC_OFF + (-s.exp) - 1;
        return -1;
    }
    if (s.mode == QR_STEP2) {
        if (s.exp == 0)
            return 0;
        if (s.exp >= 1 && s.exp <= QR_F32_NBIN)
            return QR_F32_NDEC + s.exp - 1;
        if (s.exp <= -1 && s.exp >= -QR_F32_NNEG_BIN)
            return QR_F32_NEG_BIN_OFF + (-s.exp) - 1;
        return -1;
    }
    return -1;
}

static inline int qr_f64_scale_idx(qr_spec s)
{
    if (s.mode == QR_STEP10) {
        if (s.exp >= 0 && s.exp < QR_F64_NDEC)
            return s.exp;
        if (s.exp <= -1 && s.exp >= -QR_F64_NNEG_DEC)
            return QR_F64_NEG_DEC_OFF + (-s.exp) - 1;
        return -1;
    }
    if (s.mode == QR_STEP2) {
        if (s.exp == 0)
            return 0;
        if (s.exp >= 1 && s.exp <= QR_F64_NBIN)
            return QR_F64_NDEC + s.exp - 1;
        if (s.exp <= -1 && s.exp >= -QR_F64_NNEG_BIN)
            return QR_F64_NEG_BIN_OFF + (-s.exp) - 1;
        return -1;
    }
    return -1;
}

static inline bool qr_valid(qr_spec s, int type)
{
    if (s.mode == QR_NONE)
        return true;
    if (type == TSDB_FLOAT32) {
        if (s.mode == QR_MANTISSA)
            return s.exp >= 1 && s.exp <= 22;
        return qr_f32_scale_idx(s) >= 0;
    }
    if (type == TSDB_FLOAT64) {
        if (s.mode == QR_MANTISSA)
            return s.exp >= 1 && s.exp <= 51;
        return qr_f64_scale_idx(s) >= 0;
    }
    return false;
}

static inline int64_t qr_f32_max_k(int e)
{
    if (e >= QR_F32_NEG_DEC_OFF && e < QR_F32_NEG_BIN_OFF) {
        int p = e - QR_F32_NEG_DEC_OFF + 1;
        int64_t pow5 = 1;
        for (int i = 0; i < p; i++)
            pow5 *= 5;
        return ((1LL << 24) - 1) / pow5; /* |k| * 5^p < 2^24 */
    }
    return (1LL << 23) - 1; /* |k| < 2^23 */
}

static inline int64_t qr_f64_max_k(int e)
{
    if (e >= QR_F64_NEG_DEC_OFF && e < QR_F64_NEG_BIN_OFF) {
        int p = e - QR_F64_NEG_DEC_OFF + 1;
        int64_t pow10 = 1;
        for (int i = 0; i < p; i++)
            pow10 *= 10;
        return ((1LL << 52) - 1) / pow10; /* |k * 10^p| < 2^52 */
    }
    if (e >= QR_F64_NEG_BIN_OFF) {
        int b = e - QR_F64_NEG_BIN_OFF + 1;
        return (1LL << (52 - b)) - 1; /* |k * 2^b| < 2^52 */
    }
    return (1LL << 51) - 1; /* |k| < 2^51 */
}

static inline double qr_step_value(qr_spec s, int type)
{
    if (s.mode == QR_STEP10 || s.mode == QR_STEP2) {
        if (type == TSDB_FLOAT32) {
            int e = qr_f32_scale_idx(s);
            return e >= 0 ? qr_f32_inv[e] : 0.0;
        }
        int e = qr_f64_scale_idx(s);
        return e >= 0 ? qr_f64_inv[e] : 0.0;
    }
    return 0.0;
}

static inline double qr_rel_bound(qr_spec s)
{
    return s.mode == QR_MANTISSA ? ldexp(1.0, -(s.exp + 1)) : 0.0;
}

static inline const char *qr_fmt(qr_spec s, char buf[64])
{
    if (s.mode == QR_NONE) {
        snprintf(buf, 64, "none");
    } else if (s.mode == QR_STEP10) {
        if (s.exp >= 0 && s.exp <= 6) {
            double v = pow(10.0, -s.exp);
            snprintf(buf, 64, "%.*f", s.exp, v);
        } else {
            snprintf(buf, 64, "1e%d", -s.exp);
        }
    } else if (s.mode == QR_STEP2) {
        snprintf(buf, 64, "2^%d", -s.exp);
    } else if (s.mode == QR_MANTISSA) {
        snprintf(buf, 64, "m%d", s.exp);
    } else {
        snprintf(buf, 64, "?");
    }
    return buf;
}

/* Parse a step string: exact power of 10 (e.g. 0.01, 1e-3, 1, 10, 1e3) or power of 2
 * (2^-9, 2^3, 0.5, 0.25, 0.125, 2, 4, 8, ...). Returns false if not in the type's table. */
static inline bool qr_parse_step(const char *str, int type, qr_spec *out)
{
    if (!str || !*str)
        return false;
    /* Explicit 2^k or 2^-k */
    if (str[0] == '2' && str[1] == '^') {
        char *end = NULL;
        long p = strtol(str + 2, &end, 10);
        if (!end || *end != '\0' || p < -60 || p > 60)
            return false;
        qr_spec s = {QR_STEP2, (int)(-p)};
        if (p == 0)
            s = (qr_spec){QR_STEP10, 0};
        if (!qr_valid(s, type))
            return false;
        *out = s;
        return true;
    }
    /* Explicit 10^k or 10^-k */
    if (str[0] == '1' && str[1] == '0' && str[2] == '^') {
        char *end = NULL;
        long p = strtol(str + 3, &end, 10);
        if (!end || *end != '\0' || p < -60 || p > 60)
            return false;
        qr_spec s = {QR_STEP10, (int)(-p)};
        if (!qr_valid(s, type))
            return false;
        *out = s;
        return true;
    }
    /* Parse decimal number and match exactly against the allowed tables */
    char *end = NULL;
    double val = strtod(str, &end);
    if (!end || *end != '\0' || !(val > 0.0) || !isfinite(val))
        return false;
    /* Check powers of 10 first: 10^-15 .. 10^6 */
    int max_dec = type == TSDB_FLOAT32 ? QR_F32_NDEC - 1 : QR_F64_NDEC - 1;
    for (int exp = -6; exp <= max_dec; exp++) {
        qr_spec s = {QR_STEP10, exp};
        int idx = type == TSDB_FLOAT32 ? qr_f32_scale_idx(s) : qr_f64_scale_idx(s);
        if (idx < 0)
            continue;
        double ref = type == TSDB_FLOAT32 ? qr_f32_inv[idx] : qr_f64_inv[idx];
        if (val == ref) {
            *out = s;
            return true;
        }
    }
    /* Check powers of 2: 2^-30 .. 2^10 (excluding 1 which matched 10^0 above) */
    int max_bin = type == TSDB_FLOAT32 ? QR_F32_NBIN : QR_F64_NBIN;
    for (int exp = -10; exp <= max_bin; exp++) {
        if (exp == 0)
            continue;
        qr_spec s = {QR_STEP2, exp};
        int idx = type == TSDB_FLOAT32 ? qr_f32_scale_idx(s) : qr_f64_scale_idx(s);
        if (idx < 0)
            continue;
        double ref = type == TSDB_FLOAT32 ? qr_f32_inv[idx] : qr_f64_inv[idx];
        if (val == ref) {
            *out = s;
            return true;
        }
    }
    return false;
}

static inline bool qr_parse_mantissa(const char *str, int type, qr_spec *out)
{
    if (!str || !*str)
        return false;
    char *end = NULL;
    long m = strtol(str, &end, 10);
    if (!end || *end != '\0' || m < 1 || m > 51)
        return false;
    qr_spec s = {QR_MANTISSA, (int)m};
    if (!qr_valid(s, type))
        return false;
    *out = s;
    return true;
}

/* ---- Reference quantization kernels (noinline, run under fp_nearest) ---- */

static inline float qr_mantissa_f32_one(float v, int m)
{
    uint32_t u;
    memcpy(&u, &v, 4);
    uint32_t sign = u & 0x80000000u;
    uint32_t mag = u & 0x7fffffffu;
    if (mag >= 0x7f800000u) /* NaN or Inf: untouched bitwise (Q6) */
        return v;
    if (mag == 0u) /* +0.0 or -0.0 -> +0.0 (Q5) */
        return 0.0f;
    unsigned shift = (unsigned)(23 - m);
    uint32_t mask = (1u << shift) - 1u;
    uint32_t half = 1u << (shift - 1u);
    uint32_t rem = mag & mask;
    uint32_t lsb = (mag >> shift) & 1u;
    uint32_t qmag = (mag & ~mask);
    if (rem > half || (rem == half && lsb))
        qmag += (1u << shift);
    if (qmag >= 0x7f800000u) /* carry into infinity: round down instead (§5.1) */
        qmag = mag & ~mask;
    if (qmag == 0u) /* negative subnormal rounded to zero -> +0.0 (Q5) */
        return 0.0f;
    uint32_t res = sign | qmag;
    float out;
    memcpy(&out, &res, 4);
    return out;
}

static inline double qr_mantissa_f64_one(double v, int m)
{
    uint64_t u;
    memcpy(&u, &v, 8);
    uint64_t sign = u & 0x8000000000000000ull;
    uint64_t mag = u & 0x7fffffffffffffffull;
    if (mag >= 0x7ff0000000000000ull) /* NaN or Inf: untouched bitwise (Q6) */
        return v;
    if (mag == 0ull) /* +0.0 or -0.0 -> +0.0 (Q5) */
        return 0.0;
    unsigned shift = (unsigned)(52 - m);
    uint64_t mask = (1ull << shift) - 1ull;
    uint64_t half = 1ull << (shift - 1u);
    uint64_t rem = mag & mask;
    uint64_t lsb = (mag >> shift) & 1ull;
    uint64_t qmag = (mag & ~mask);
    if (rem > half || (rem == half && lsb))
        qmag += (1ull << shift);
    if (qmag >= 0x7ff0000000000000ull) /* carry into infinity: round down instead (§5.1) */
        qmag = mag & ~mask;
    if (qmag == 0ull) /* negative subnormal rounded to zero -> +0.0 (Q5) */
        return 0.0;
    uint64_t res = sign | qmag;
    double out;
    memcpy(&out, &res, 8);
    return out;
}

static __attribute__((noinline)) void qr_quant_f32_body(const float *in, float *out, size_t n, qr_spec s)
{
    if (s.mode == QR_NONE) {
        if (out != in)
            memcpy(out, in, n * sizeof(float));
        return;
    }
    if (s.mode == QR_MANTISSA) {
        for (size_t i = 0; i < n; i++)
            out[i] = qr_mantissa_f32_one(in[i], s.exp);
        return;
    }
    int e = qr_f32_scale_idx(s);
    if (e < 0)
        return;
    double scale = qr_f32_scale[e];
    double inv = qr_f32_inv[e];
    int64_t max_k = qr_f32_max_k(e);
    double pre_lim = (double)(max_k + 2);
    for (size_t i = 0; i < n; i++) {
        float v = in[i];
        if (!isfinite(v)) {
            out[i] = v;
            continue;
        }
        double d = (double)v * scale;
        if (!(d > -pre_lim && d < pre_lim)) {
            out[i] = v;
            continue;
        }
        int64_t k = (int64_t)__builtin_llrint(d);
        if (k > max_k || k < -max_k) {
            out[i] = v;
            continue;
        }
        if (k == 0) {
            out[i] = 0.0f;
            continue;
        }
        out[i] = (float)((double)k * inv);
    }
}

static __attribute__((noinline)) void qr_quant_f64_body(const double *in, double *out, size_t n, qr_spec s)
{
    if (s.mode == QR_NONE) {
        if (out != in)
            memcpy(out, in, n * sizeof(double));
        return;
    }
    if (s.mode == QR_MANTISSA) {
        for (size_t i = 0; i < n; i++)
            out[i] = qr_mantissa_f64_one(in[i], s.exp);
        return;
    }
    int e = qr_f64_scale_idx(s);
    if (e < 0)
        return;
    double scale = qr_f64_scale[e];
    double inv = qr_f64_inv[e];
    bool mul = e >= QR_F64_NEG_DEC_OFF;
    int64_t max_k = qr_f64_max_k(e);
    double pre_lim = (double)(max_k + 2);
    for (size_t i = 0; i < n; i++) {
        double v = in[i];
        if (!isfinite(v)) {
            out[i] = v;
            continue;
        }
        double d = v * scale;
        if (!(d > -pre_lim && d < pre_lim)) {
            out[i] = v;
            continue;
        }
        int64_t k = (int64_t)__builtin_llrint(d);
        if (k > max_k || k < -max_k) {
            out[i] = v;
            continue;
        }
        if (k == 0) {
            out[i] = 0.0;
            continue;
        }
        out[i] = mul ? (double)k * inv : (double)k / scale;
    }
}

static inline void qr_quant_f32(const float *in, float *out, size_t n, qr_spec s)
{
    fp_mode m = fp_nearest();
    qr_quant_f32_body(in, out, n, s);
    fp_restore(m);
}

static inline void qr_quant_f64(const double *in, double *out, size_t n, qr_spec s)
{
    fp_mode m = fp_nearest();
    qr_quant_f64_body(in, out, n, s);
    fp_restore(m);
}

/* ---- Exact codec scale-match check (Q7) & error-bound verification ---- */

static inline bool qr_f32_exact_at(float v, int e)
{
    double d = (double)v * qr_f32_scale[e];
    if (!(d > -4503599627370496.0 && d < 4503599627370496.0))
        return false;
    int64_t k = (int64_t)__builtin_llrint(d);
    float back = (float)((double)k * qr_f32_inv[e]);
    uint32_t a, b;
    memcpy(&a, &back, 4);
    memcpy(&b, &v, 4);
    return a == b;
}

static inline bool qr_f64_exact_at(double v, int e)
{
    bool mul = e >= QR_F64_NEG_DEC_OFF;
    double d = v * qr_f64_scale[e];
    if (!(d > -4503599627370496.0 && d < 4503599627370496.0))
        return false;
    int64_t k = (int64_t)__builtin_llrint(d);
    double back = mul ? (double)k * qr_f64_inv[e] : (double)k / qr_f64_scale[e];
    uint64_t a, b;
    memcpy(&a, &back, 8);
    memcpy(&b, &v, 8);
    return a == b;
}

static inline double qr_ulp_f32(float v)
{
    if (!isfinite(v))
        return 0.0;
    float av = fabsf(v);
    return (double)nextafterf(av, INFINITY) - (double)av;
}

static inline double qr_ulp_f64(double v)
{
    if (!isfinite(v))
        return 0.0;
    double av = fabs(v);
    return nextafter(av, INFINITY) - av;
}

static inline double qr_abs_diff_f64(double a, double b)
{
    return fabs(a - b);
}

typedef struct qr_check_stats {
    double max_abs_err;
    double max_rel_err;
    size_t scale_exceptions; /* values within |k| limits that failed exact scale match (must be 0!) */
    size_t over_limit;       /* values outside |k| limits (stored as written) */
    size_t bound_violations;
    size_t idemp_violations;
    size_t negzero_violations;
    size_t special_violations;
} qr_check_stats;

static inline qr_check_stats qr_verify_f32(const float *raw, const float *q, size_t n, qr_spec s)
{
    qr_check_stats st = {0};
    if (s.mode == QR_NONE)
        return st;
    fp_mode fm = fp_nearest();
    int e = (s.mode == QR_STEP10 || s.mode == QR_STEP2) ? qr_f32_scale_idx(s) : -1;
    double step = e >= 0 ? qr_f32_inv[e] : 0.0;
    int64_t max_k = e >= 0 ? qr_f32_max_k(e) : 0;
    double rbound = qr_rel_bound(s);
    for (size_t i = 0; i < n; i++) {
        float v = raw[i], qv = q[i];
        uint32_t ub, qb;
        memcpy(&ub, &v, 4);
        memcpy(&qb, &qv, 4);
        if (!isfinite(v)) {
            if (ub != qb)
                st.special_violations++;
            continue;
        }
        if (!isfinite(qv)) {
            st.bound_violations++;
            continue;
        }
        if (qb == 0x80000000u)
            st.negzero_violations++;
        /* Idempotence */
        float q2;
        qr_quant_f32_body(&qv, &q2, 1, s);
        uint32_t q2b;
        memcpy(&q2b, &q2, 4);
        if (q2b != qb)
            st.idemp_violations++;
        double err = fabs((double)qv - (double)v);
        if (err > st.max_abs_err)
            st.max_abs_err = err;
        double av = fabs((double)v);
        if (av > 0.0) {
            double re = err / av;
            if (re > st.max_rel_err)
                st.max_rel_err = re;
        }
        if (e >= 0) {
            double d = (double)v * qr_f32_scale[e];
            bool in_lim = (d > -(double)(max_k + 2) && d < (double)(max_k + 2));
            if (in_lim) {
                int64_t k = (int64_t)__builtin_llrint(d);
                if (k > max_k || k < -max_k)
                    in_lim = false;
            }
            if (!in_lim) {
                st.over_limit++;
                if (ub != qb)
                    st.bound_violations++;
            } else {
                double bound = 0.5 * step + 2.0 * qr_ulp_f32(v) + qr_ulp_f32(qv);
                if (err > bound * (1.0 + 1e-12))
                    st.bound_violations++;
                if (!qr_f32_exact_at(qv, e))
                    st.scale_exceptions++;
            }
        } else {
            double bound = rbound * (av > (double)FLT_MIN ? av : (double)FLT_MIN);
            unsigned shift = (unsigned)(23 - s.exp);
            if ((ub & 0x7fffffffu) >= (0x7f800000u - (1u << shift)))
                bound = 2.0 * bound; /* carry-to-inf rounds down to keep finite */
            if (err > bound * (1.0 + 1e-12))
                st.bound_violations++;
        }
    }
    fp_restore(fm);
    return st;
}

static inline qr_check_stats qr_verify_f64(const double *raw, const double *q, size_t n, qr_spec s)
{
    qr_check_stats st = {0};
    if (s.mode == QR_NONE)
        return st;
    fp_mode fm = fp_nearest();
    int e = (s.mode == QR_STEP10 || s.mode == QR_STEP2) ? qr_f64_scale_idx(s) : -1;
    double step = e >= 0 ? qr_f64_inv[e] : 0.0;
    int64_t max_k = e >= 0 ? qr_f64_max_k(e) : 0;
    double rbound = qr_rel_bound(s);
    for (size_t i = 0; i < n; i++) {
        double v = raw[i], qv = q[i];
        uint64_t ub, qb;
        memcpy(&ub, &v, 8);
        memcpy(&qb, &qv, 8);
        if (!isfinite(v)) {
            if (ub != qb)
                st.special_violations++;
            continue;
        }
        if (!isfinite(qv)) {
            st.bound_violations++;
            continue;
        }
        if (qb == 0x8000000000000000ull)
            st.negzero_violations++;
        /* Idempotence */
        double q2;
        qr_quant_f64_body(&qv, &q2, 1, s);
        uint64_t q2b;
        memcpy(&q2b, &q2, 8);
        if (q2b != qb)
            st.idemp_violations++;
        double err = qr_abs_diff_f64(qv, v);
        if (err > st.max_abs_err)
            st.max_abs_err = err;
        double av = fabs(v);
        if (av > 0.0) {
            double re = err / av;
            if (re > st.max_rel_err)
                st.max_rel_err = re;
        }
        if (e >= 0) {
            double d = v * qr_f64_scale[e];
            bool in_lim = (d > -(double)(max_k + 2) && d < (double)(max_k + 2));
            if (in_lim) {
                int64_t k = (int64_t)__builtin_llrint(d);
                if (k > max_k || k < -max_k)
                    in_lim = false;
            }
            if (!in_lim) {
                st.over_limit++;
                if (ub != qb)
                    st.bound_violations++;
            } else {
                double bound = 0.5 * step + 2.0 * qr_ulp_f64(v) + qr_ulp_f64(qv);
                if (err > bound * (1.0 + 1e-12))
                    st.bound_violations++;
                if (!qr_f64_exact_at(qv, e))
                    st.scale_exceptions++;
            }
        } else {
            double bound = rbound * (av > DBL_MIN ? av : DBL_MIN);
            unsigned shift = (unsigned)(52 - s.exp);
            if ((ub & 0x7fffffffffffffffull) >= (0x7ff0000000000000ull - (1ull << shift)))
                bound = 2.0 * bound; /* carry-to-inf rounds down to keep finite */
            if (err > bound * (1.0 + 1e-12))
                st.bound_violations++;
        }
    }
    fp_restore(fm);
    return st;
}

/* ---- Block inspection (extracts inner codec, scale and decimal exceptions from encoded block) ---- */

typedef struct qr_blk_info {
    int kind;       /* outer block kind (BLK_KIND_MASK) */
    int inner_kind; /* inner kind when BLK_F32_WIDE, else same as kind */
    bool zstd;
    bool is_decimal;
    bool scale_is_f32; /* true when scale_idx indexes qr_f32_scale, false for qr_f64_scale */
    int scale_idx;
    uint32_t nexc;
} qr_blk_info;

static inline qr_blk_info qr_inspect_block(ZSTD_DCtx *dctx, const uint8_t *blk, size_t len, uint8_t *tmp,
                                           size_t tmp_cap)
{
    qr_blk_info info = {0};
    info.scale_idx = -1;
    if (len == 0)
        return info;
    uint8_t h = blk[0];
    info.kind = h & BLK_KIND_MASK;
    info.inner_kind = info.kind;
    info.zstd = (h & BLK_ZSTD) != 0;

    const uint8_t *p = blk + 1;
    size_t plen = len - 1;
    if (info.kind == BLK_F32_WIDE && plen >= 1) {
        h = p[0];
        info.inner_kind = h & BLK_KIND_MASK;
        info.zstd = (h & BLK_ZSTD) != 0;
        p++;
        plen--;
    }
    if (info.zstd) {
        if (plen < 4)
            return info;
        uint32_t ulen = load32(p);
        p += 4;
        plen -= 4;
        if (ulen > tmp_cap)
            return info;
        size_t r = ZSTD_decompressDCtx(dctx, tmp, ulen, p, plen);
        if (ZSTD_isError(r) || r != ulen)
            return info;
        p = tmp;
        plen = r;
    }
    if ((info.inner_kind == BLK_DECIMAL || info.inner_kind == BLK_DECIMAL_BP) && plen >= 14) {
        info.is_decimal = true;
        info.scale_is_f32 = true;
        info.scale_idx = p[0];
        info.nexc = load32(p + 10);
    } else if (info.inner_kind == BLK_F64_DECIMAL && plen >= 5) {
        info.is_decimal = true;
        info.scale_is_f32 = false;
        info.scale_idx = p[0] & 0x3f;
        info.nexc = load32(p + 1);
    }
    return info;
}

static inline const char *qr_kind_name(int k)
{
    switch (k & BLK_KIND_MASK) {
    case BLK_GORILLA: return "gorilla";
    case BLK_DECIMAL: return "decimal";
    case BLK_DECIMAL_BP: return "dec-bp";
    case BLK_CHIMP: return "chimp";
    case BLK_DELTA32: return "delta32";
    case BLK_BYTESPLIT: return "bytesplit";
    case BLK_ALPRD: return "alp_rd";
    case BLK_F64_DECIMAL: return "f64-dec";
    case BLK_XOR64: return "gorilla64";
    case BLK_BYTESPLIT64: return "bsplit64";
    case BLK_INT: return "int-bp";
    case BLK_DELTA_BP: return "bit-delta";
    case BLK_DICT: return "dict";
    case BLK_F32_WIDE: return "f32-wide";
    case BLK_INT_FOR: return "int-for";
    case BLK_BOOL_PACK: return "bool-pack";
    case BLK_TS_FOR_BP: return "ts-for-bp";
    case BLK_QUANT_STEP: return "quant-step";
    default: return "?";
    }
}

/* ---- Deadband, Store-on-Change, and Swinging Door simulators (§6, §5.9) ---- */

/* Store-on-change (e == 0) and deadband (e > 0): keeps row i iff first row, value outside |v - last| <= e,
 * NaN/Inf change, or ts - last_ts >= max_gap_ms (when max_gap_ms > 0). Returns kept count. */
static inline size_t qr_filter_deadband_f64(const int64_t *ts, const double *v, size_t n, double e, int64_t max_gap_ms,
                                            int64_t *out_ts, double *out_v)
{
    if (n == 0)
        return 0;
    size_t kept = 0;
    double anchor = v[0];
    int64_t anchor_ts = ts[0];
    out_ts[kept] = anchor_ts;
    out_v[kept] = anchor;
    kept++;
    for (size_t i = 1; i < n; i++) {
        bool emit = false;
        if (max_gap_ms > 0 && ts[i] - anchor_ts >= max_gap_ms) {
            emit = true;
        } else if (!isfinite(v[i]) || !isfinite(anchor)) {
            uint64_t a, b;
            memcpy(&a, &v[i], 8);
            memcpy(&b, &anchor, 8);
            emit = (a != b);
        } else if (e == 0.0) {
            emit = (v[i] != anchor);
        } else {
            emit = (fabs(v[i] - anchor) > e);
        }
        if (emit) {
            anchor = v[i];
            anchor_ts = ts[i];
            out_ts[kept] = anchor_ts;
            out_v[kept] = anchor;
            kept++;
        }
    }
    return kept;
}

/* Swinging door trending (e > 0) emitting only real input points: keeps a subsequence of points such that
 * piecewise linear interpolation between consecutive kept points stays within e of every dropped reading.
 * Always keeps first and last point. */
static inline size_t qr_filter_swingdoor_f64(const int64_t *ts, const double *v, size_t n, double e, int64_t max_gap_ms,
                                             int64_t *out_ts, double *out_v)
{
    if (n == 0)
        return 0;
    size_t kept = 0;
    size_t a_idx = 0;
    out_ts[kept] = ts[0];
    out_v[kept] = v[0];
    kept++;
    if (n == 1)
        return kept;

    while (a_idx + 1 < n) {
        double s_min = -INFINITY, s_max = INFINITY;
        size_t last_valid = a_idx + 1;
        for (size_t i = a_idx + 1; i < n; i++) {
            int64_t dt_i = ts[i] - ts[a_idx];
            if (!isfinite(v[i]) || !isfinite(v[a_idx]) || dt_i <= 0) {
                if (i == a_idx + 1)
                    last_valid = i;
                break;
            }
            if (max_gap_ms > 0 && dt_i >= max_gap_ms) {
                if (i == a_idx + 1)
                    last_valid = i;
                else {
                    double dt = (double)dt_i;
                    double sc = (v[i] - v[a_idx]) / dt;
                    if (sc >= s_min && sc <= s_max)
                        last_valid = i;
                }
                break;
            }
            double dt = (double)dt_i;
            double sc = (v[i] - v[a_idx]) / dt;
            if (sc >= s_min && sc <= s_max)
                last_valid = i;
            double lo = (v[i] - e - v[a_idx]) / dt;
            double hi = (v[i] + e - v[a_idx]) / dt;
            if (lo > s_min)
                s_min = lo;
            if (hi < s_max)
                s_max = hi;
            if (s_min > s_max)
                break;
        }
        a_idx = last_valid;
        out_ts[kept] = ts[a_idx];
        out_v[kept] = v[a_idx];
        kept++;
    }
    return kept;
}

/* Sensible per-kind default quantization spec for synthetic datasets (docs/design-lossy.md §4, §5.9). */
static inline qr_spec qr_default_for_ds(int kind)
{
    switch (kind) {
    case 0: /* DS_HDD_TEMP (native 0.1 degC) -> 0.5 degC (2^-1) */
        return (qr_spec){QR_STEP2, 1};
    case 1: /* DS_CPU_TEMP (native 0.1 degC) -> 1 degC */
        return (qr_spec){QR_STEP10, 0};
    case 2: /* DS_TANK_BAR (native 0.001 bar) -> 0.01 bar */
        return (qr_spec){QR_STEP10, 2};
    case 3: /* DS_TANK_PSI (unrounded psi) -> 0.01 psi */
        return (qr_spec){QR_STEP10, 2};
    case 4: /* DS_VIBRATION (16-bit ADC, 2^-13 g) -> drop 4 low ADC bits: 2^-9 g */
        return (qr_spec){QR_STEP2, 9};
    case 5: /* DS_FLOW_RATE (native 0.01 m3/h) -> 0.1 m3/h */
        return (qr_spec){QR_STEP10, 1};
    case 6: /* DS_FLOW_TOTAL (native 0.001 m3) -> 0.01 m3 */
        return (qr_spec){QR_STEP10, 2};
    default: /* DS_RANDOM ([-100, 100]) -> 0.1 (~1/2000 of range) */
        return (qr_spec){QR_STEP10, 1};
    }
}

#endif
