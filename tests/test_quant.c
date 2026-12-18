/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Unit, property, codec-match, BLK_QUANT_STEP, rounding-mode, exhaustive-f32,
 * and planted-mutant tests for src/quant.c (docs/design-lossy.md Track L1).
 *
 *   test_quant                       standard suite (includes 2^32 f32 sweep at 10^-2)
 *   test_quant --exhaustive          full 2^32 f32 sweep across representative scales
 *   test_quant --mutant <name>       run under a planted mutant (must fail)
 */
#include "internal.h"
#include "fpmode.h"
#include "../tools/datasets.h"

#include <fenv.h>
#include <float.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(__SSE2__)
#include <xmmintrin.h>
#endif

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)

static inline uint32_t f32_bits(float f)
{
    uint32_t u;
    memcpy(&u, &f, 4);
    return u;
}

static inline float bits_f32(uint32_t u)
{
    float f;
    memcpy(&f, &u, 4);
    return f;
}

static inline uint64_t f64_bits(double d)
{
    uint64_t u;
    memcpy(&u, &d, 8);
    return u;
}

static inline double bits_f64(uint64_t u)
{
    double d;
    memcpy(&d, &u, 8);
    return d;
}

static double ulp_f32(float x)
{
    if (!isfinite(x))
        return 0.0;
    float ax = fabsf(x);
    if (ax == 0.0f)
        return (double)bits_f32(1u);
    uint32_t u = f32_bits(ax);
    if (u == 0x7f7fffffu)
        return (double)ax - (double)bits_f32(u - 1u);
    return (double)bits_f32(u + 1u) - (double)ax;
}

static double ulp_f64(double x)
{
    if (!isfinite(x))
        return 0.0;
    double ax = fabs(x);
    if (ax == 0.0)
        return bits_f64(1ull);
    uint64_t u = f64_bits(ax);
    if (u == 0x7fefffffffffffffull)
        return ax - bits_f64(u - 1ull);
    return bits_f64(u + 1ull) - ax;
}

/* ---- 1. Config validation and bound queries ---- */
static void test_config(void)
{
    quant_cfg c = {QUANT_NONE, 0, 0.0};
    CHECK(quant_cfg_valid(TSDB_FLOAT32, &c));
    CHECK(quant_cfg_valid(TSDB_FLOAT64, &c));
    CHECK(quant_cfg_valid(TSDB_INT64, &c));
    CHECK(quant_cfg_valid(TSDB_BOOL, &c));
    CHECK(quant_cfg_valid(TSDB_STATE, &c));
    CHECK(quant_cfg_valid(TSDB_COUNTER, &c));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_NONE, 1, 0.0}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_NONE, 0, 1.0}));

    /* Non-float types reject all lossy modes */
    int non_fp[] = {TSDB_INT64, TSDB_BOOL, TSDB_STATE, TSDB_COUNTER};
    for (size_t i = 0; i < sizeof non_fp / sizeof *non_fp; i++) {
        CHECK(!quant_cfg_valid(non_fp[i], &(quant_cfg){QUANT_STEP10, 2, 0.0}));
        CHECK(!quant_cfg_valid(non_fp[i], &(quant_cfg){QUANT_STEP2, 2, 0.0}));
        CHECK(!quant_cfg_valid(non_fp[i], &(quant_cfg){QUANT_MANTISSA, 8, 0.0}));
        CHECK(!quant_cfg_valid(non_fp[i], &(quant_cfg){QUANT_BOUND, 0, 0.1}));
    }

    /* STEP10 ranges */
    for (int e = -12; e <= 20; e++) {
        quant_cfg q = {QUANT_STEP10, (int8_t)e, 0.0};
        CHECK(quant_cfg_valid(TSDB_FLOAT32, &q) == (e >= -6 && e <= 10));
        CHECK(quant_cfg_valid(TSDB_FLOAT64, &q) == (e >= -6 && e <= 15));
    }
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_STEP10, 2, 0.1}));

    /* STEP2 ranges */
    for (int e = -16; e <= 34; e++) {
        quant_cfg q = {QUANT_STEP2, (int8_t)e, 0.0};
        CHECK(quant_cfg_valid(TSDB_FLOAT32, &q) == (e >= -10 && e <= 24));
        CHECK(quant_cfg_valid(TSDB_FLOAT64, &q) == (e >= -10 && e <= 30));
    }

    /* MANTISSA ranges */
    for (int m = -2; m <= 55; m++) {
        quant_cfg q = {QUANT_MANTISSA, (int8_t)m, 0.0};
        CHECK(quant_cfg_valid(TSDB_FLOAT32, &q) == (m >= 1 && m <= 22));
        CHECK(quant_cfg_valid(TSDB_FLOAT64, &q) == (m >= 1 && m <= 51));
    }

    /* BOUND ranges */
    CHECK(quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, 0.05}));
    CHECK(quant_cfg_valid(TSDB_FLOAT64, &(quant_cfg){QUANT_BOUND, 0, 1e-9}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, 0.0}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, -1.0}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, NAN}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, INFINITY}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 1, 0.05}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, 1e-35}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT32, &(quant_cfg){QUANT_BOUND, 0, 1e38}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT64, &(quant_cfg){QUANT_BOUND, 0, 1e-305}));
    CHECK(!quant_cfg_valid(TSDB_FLOAT64, &(quant_cfg){QUANT_BOUND, 0, 1e305}));

    /* Error bound helpers */
    quant_cfg s10 = {QUANT_STEP10, 2, 0.0};
    CHECK(fabs(quant_step_of(TSDB_FLOAT64, &s10) - 0.01) < 1e-18);
    CHECK(fabs(quant_abs_error(TSDB_FLOAT64, &s10) - 0.005) < 1e-18);
    CHECK(quant_rel_error(&s10) == 0.0);

    quant_cfg m10 = {QUANT_MANTISSA, 10, 0.0};
    CHECK(quant_abs_error(TSDB_FLOAT64, &m10) == 0.0);
    CHECK(quant_rel_error(&m10) == 1.0 / 2048.0);

    quant_cfg bnd = {QUANT_BOUND, 0, 0.25};
    CHECK(quant_step_of(TSDB_FLOAT64, &bnd) == 0.5);
    CHECK(quant_abs_error(TSDB_FLOAT64, &bnd) == 0.25);
}

/* ---- 2. Edge values, bounds, idempotence, monotonicity, specials ---- */
static void check_f32_pointwise(const quant_cfg *cfg, const float *in, size_t n)
{
    float *out = malloc(n * sizeof *out);
    float *out2 = malloc(n * sizeof *out2);
    float *inp = malloc(n * sizeof *inp);
    memcpy(inp, in, n * sizeof *inp);
    quant_f32(in, out, n, cfg);
    quant_f32(inp, inp, n, cfg); /* in-place must match out-of-place */
    CHECK(memcmp(out, inp, n * sizeof *out) == 0);
    if (cfg->mode != QUANT_BOUND) {
        quant_f32(out, out2, n, cfg); /* idempotence */
        CHECK(memcmp(out, out2, n * sizeof *out) == 0);
    }

    double step = quant_step_of(TSDB_FLOAT32, cfg);
    double rel = quant_rel_error(cfg);
    for (size_t i = 0; i < n; i++) {
        float v = in[i], q = out[i];
        if (!isfinite(v)) {
            CHECK(f32_bits(q) == f32_bits(v));
            continue;
        }
        CHECK(isfinite(q));
        if (q == 0.0f)
            CHECK(f32_bits(q) == 0u); /* never -0.0f */
        double err = fabs((double)q - (double)v);
        if (cfg->mode == QUANT_STEP10) {
            double lim = 0.5 * step + 2.0 * ulp_f32(v) + ulp_f32(q);
            CHECK(err <= lim);
        } else if (cfg->mode == QUANT_STEP2) {
            double lim = 0.5 * step + 2.0 * ulp_f32(v) + ulp_f32(q);
            CHECK(err <= lim);
        } else if (cfg->mode == QUANT_MANTISSA) {
            double base = fabs((double)v);
            if (base < (double)FLT_MIN)
                base = (double)FLT_MIN;
            CHECK(err <= rel * base + 2.0 * ulp_f32(v));
        } else if (cfg->mode == QUANT_BOUND) {
            CHECK(err <= cfg->band);
        }
    }
    free(out);
    free(out2);
    free(inp);
}

static void check_f64_pointwise(const quant_cfg *cfg, const double *in, size_t n)
{
    double *out = malloc(n * sizeof *out);
    double *out2 = malloc(n * sizeof *out2);
    double *inp = malloc(n * sizeof *inp);
    memcpy(inp, in, n * sizeof *inp);
    quant_f64(in, out, n, cfg);
    quant_f64(inp, inp, n, cfg);
    CHECK(memcmp(out, inp, n * sizeof *out) == 0);
    if (cfg->mode != QUANT_BOUND) {
        quant_f64(out, out2, n, cfg);
        CHECK(memcmp(out, out2, n * sizeof *out) == 0);
    }

    double step = quant_step_of(TSDB_FLOAT64, cfg);
    double rel = quant_rel_error(cfg);
    for (size_t i = 0; i < n; i++) {
        double v = in[i], q = out[i];
        if (!isfinite(v)) {
            CHECK(f64_bits(q) == f64_bits(v));
            continue;
        }
        CHECK(isfinite(q));
        if (q == 0.0)
            CHECK(f64_bits(q) == 0ull); /* never -0.0 */
        double err = fabs(q - v);
        if (cfg->mode == QUANT_STEP10 || cfg->mode == QUANT_STEP2) {
            double lim = 0.5 * step + 2.0 * ulp_f64(v) + ulp_f64(q);
            CHECK(err <= lim);
        } else if (cfg->mode == QUANT_MANTISSA) {
            double base = fabs(v);
            if (base < DBL_MIN)
                base = DBL_MIN;
            CHECK(err <= rel * base + 2.0 * ulp_f64(v));
        } else if (cfg->mode == QUANT_BOUND) {
            CHECK(err <= cfg->band);
        }
    }
    free(out);
    free(out2);
    free(inp);
}

static void test_edges_and_properties(void)
{
    /* Float32 edges: specials, subnormals, ties, FLT_MAX (carry-to-inf!), -0.0, huge */
    uint32_t sp32[] = {
        0x00000000u, 0x80000000u, 0x7f800000u, 0xff800000u, 0x7fc00000u, 0xffc00001u, NULL_F32,
        0x00000001u, 0x80000001u, 0x007fffffu, 0x00800000u, 0x7f7fffffu, 0xff7fffffu, 0x7f7ffffeu,
        0x3f800000u, 0xbf800000u, 0x3f000000u, 0xbf000000u, 0x3fc00000u, 0xbfc00000u, 0x40200000u,
        0xc0200000u, 0x4b000000u, 0xcb000000u, 0x4affffffu, 0xcaffffffu, 0x4b7fffffu, 0x4b800000u,
    };
    size_t n32 = sizeof sp32 / sizeof *sp32 + 128;
    float *f32 = malloc(n32 * sizeof *f32);
    for (size_t i = 0; i < sizeof sp32 / sizeof *sp32; i++)
        f32[i] = bits_f32(sp32[i]);
    uint64_t rng = 12345;
    for (size_t i = sizeof sp32 / sizeof *sp32; i < n32; i++) {
        rng = ds_mix(rng + i);
        f32[i] = (float)(((double)(int64_t)(rng % 200001) - 100000.0) / 137.0);
    }

    static const quant_cfg cfgs32[] = {
        {QUANT_STEP10, 0, 0.0},   {QUANT_STEP10, 2, 0.0},    {QUANT_STEP10, 6, 0.0},
        {QUANT_STEP10, 10, 0.0},  {QUANT_STEP10, -2, 0.0},   {QUANT_STEP10, -6, 0.0},
        {QUANT_STEP2, 0, 0.0},    {QUANT_STEP2, 1, 0.0},     {QUANT_STEP2, 8, 0.0},
        {QUANT_STEP2, 24, 0.0},   {QUANT_STEP2, -4, 0.0},    {QUANT_STEP2, -10, 0.0},
        {QUANT_MANTISSA, 1, 0.0}, {QUANT_MANTISSA, 8, 0.0},  {QUANT_MANTISSA, 12, 0.0},
        {QUANT_MANTISSA, 22, 0.0},{QUANT_BOUND, 0, 0.05},    {QUANT_BOUND, 0, 2.5},
    };
    for (size_t c = 0; c < sizeof cfgs32 / sizeof *cfgs32; c++)
        check_f32_pointwise(&cfgs32[c], f32, n32);

    /* Ties-to-even check (catches qtrunc) */
    float ties32[] = {-2.5f, -1.5f, -0.5f, 0.5f, 1.5f, 2.5f, 0.7f, -0.7f, 1.9f, -1.9f};
    float want32[] = {-2.0f, -2.0f, 0.0f, 0.0f, 2.0f, 2.0f, 1.0f, -1.0f, 2.0f, -2.0f};
    float got32[10];
    quant_f32(ties32, got32, 10, &(quant_cfg){QUANT_STEP10, 0, 0.0});
    for (int i = 0; i < 10; i++)
        CHECK(f32_bits(got32[i]) == f32_bits(want32[i]));

    /* Mantissa carry-to-inf check on FLT_MAX (catches qcarryinf) and ties-to-even (catches qtrunc) */
    float fmax = bits_f32(0x7f7fffffu), fq = 0.0f;
    quant_f32(&fmax, &fq, 1, &(quant_cfg){QUANT_MANTISSA, 8, 0.0});
    CHECK(isfinite(fq) && fq <= fmax);
    float m_in = 1.75f, m_out = 0.0f; /* mantissa=1: 1.75 -> 2.0 (round-to-even), trunc gives 1.5 */
    quant_f32(&m_in, &m_out, 1, &(quant_cfg){QUANT_MANTISSA, 1, 0.0});
    CHECK(m_out == 2.0f);

    /* Monotonicity on sorted finite sweep */
    float mono32[512];
    for (int i = 0; i < 512; i++)
        mono32[i] = -10.0f + (float)i * 0.0391f;
    for (size_t c = 0; c < sizeof cfgs32 / sizeof *cfgs32; c++) {
        if (cfgs32[c].mode == QUANT_BOUND)
            continue; /* int-PLA is segment-wise, not pointwise monotone */
        float out[512];
        quant_f32(mono32, out, 512, &cfgs32[c]);
        for (int i = 1; i < 512; i++)
            CHECK(out[i - 1] <= out[i]);
    }

    /* Float64 edges */
    uint64_t sp64[] = {
        0ull, 0x8000000000000000ull, 0x7ff0000000000000ull, 0xfff0000000000000ull, 0x7ff8000000000000ull,
        0xfff8000000000001ull, NULL_F64, 1ull, 0x8000000000000001ull, 0x000fffffffffffffull,
        0x0010000000000000ull, 0x7fefffffffffffffull, 0xffefffffffffffffull, 0x3ff0000000000000ull,
        0x3fe0000000000000ull, 0xbfe0000000000000ull, 0x4320000000000000ull, 0x4330000000000000ull,
    };
    size_t n64 = sizeof sp64 / sizeof *sp64 + 128;
    double *f64 = malloc(n64 * sizeof *f64);
    for (size_t i = 0; i < sizeof sp64 / sizeof *sp64; i++)
        f64[i] = bits_f64(sp64[i]);
    for (size_t i = sizeof sp64 / sizeof *sp64; i < n64; i++) {
        rng = ds_mix(rng + i);
        f64[i] = ((double)(int64_t)(rng % 20000001) - 10000000.0) / 1371.0;
    }

    static const quant_cfg cfgs64[] = {
        {QUANT_STEP10, 0, 0.0},   {QUANT_STEP10, 2, 0.0},    {QUANT_STEP10, 9, 0.0},
        {QUANT_STEP10, 15, 0.0},  {QUANT_STEP10, -2, 0.0},   {QUANT_STEP10, -6, 0.0},
        {QUANT_STEP2, 0, 0.0},    {QUANT_STEP2, 1, 0.0},     {QUANT_STEP2, 12, 0.0},
        {QUANT_STEP2, 30, 0.0},   {QUANT_STEP2, -4, 0.0},    {QUANT_STEP2, -10, 0.0},
        {QUANT_MANTISSA, 1, 0.0}, {QUANT_MANTISSA, 12, 0.0}, {QUANT_MANTISSA, 24, 0.0},
        {QUANT_MANTISSA, 51, 0.0},{QUANT_BOUND, 0, 0.05},    {QUANT_BOUND, 0, 2.5},
    };
    for (size_t c = 0; c < sizeof cfgs64 / sizeof *cfgs64; c++)
        check_f64_pointwise(&cfgs64[c], f64, n64);

    double dmax = bits_f64(0x7fefffffffffffffull), dq = 0.0;
    quant_f64(&dmax, &dq, 1, &(quant_cfg){QUANT_MANTISSA, 12, 0.0});
    CHECK(isfinite(dq) && dq <= dmax);

    /* quant_vals dispatch */
    double dv[8] = {1.234, -0.001, 5.678, 0.0, -0.0, 9.999, 12.345, -7.777};
    double dv1[8], dv2[8];
    quant_cfg q2 = {QUANT_STEP10, 2, 0.0};
    quant_vals(TSDB_FLOAT64, dv, dv1, 8, &q2);
    quant_f64(dv, dv2, 8, &q2);
    CHECK(memcmp(dv1, dv2, sizeof dv1) == 0);

    free(f32);
    free(f64);
}

/* ---- 3. Non-default FP rounding modes (catches qnonearest) ---- */
static void test_rounding_modes(void)
{
    enum { N = 257 };
    float f32[N], ref32[N], got32[N];
    double f64[N], ref64[N], got64[N];
    uint64_t r = 777;
    for (int i = 0; i < N; i++) {
        r = ds_mix(r + i);
        f64[i] = ((double)(int64_t)(r % 20001) - 10000.0) / 37.0;
        f32[i] = (float)f64[i];
    }
    f32[0] = 0.005f;
    f32[1] = -0.005f;
    f64[0] = 0.005;
    f64[1] = -0.005;

    quant_cfg c10 = {QUANT_STEP10, 2, 0.0};
    quant_cfg cbnd = {QUANT_BOUND, 0, 0.05};
    uint8_t ref_blk[4096], got_blk[4096], ref_blk32[4096], got_blk32[4096];

    fesetround(FE_TONEAREST);
    quant_f32(f32, ref32, N, &c10);
    quant_f64(f64, ref64, N, &c10);
    double ref_b64[N], got_b64[N];
    float ref_b32[N], got_b32[N];
    quant_f64(f64, ref_b64, N, &cbnd);
    quant_f32(f32, ref_b32, N, &cbnd);
    size_t ref_len = quant_step_encode_f64(ref_b64, N, 0.1, ref_blk);
    size_t ref_len32 = quant_step_encode_f32(ref_b32, N, 0.1, ref_blk32);
    CHECK(ref_len > 0 && ref_len32 > 0);
    double ref_dec[N], got_dec[N];
    float ref_dec32[N], got_dec32[N];
    CHECK(quant_step_decode_f64(ref_blk, ref_len, N, ref_dec) == 0);
    CHECK(memcmp(ref_dec, ref_b64, sizeof ref_dec) == 0);
    CHECK(quant_step_decode_f32(ref_blk32, ref_len32, N, ref_dec32) == 0);
    CHECK(memcmp(ref_dec32, ref_b32, sizeof ref_dec32) == 0);

    static const int modes[] = {FE_UPWARD, FE_DOWNWARD, FE_TOWARDZERO};
    for (size_t k = 0; k < sizeof modes / sizeof *modes; k++) {
        fesetround(modes[k]);
        quant_f32(f32, got32, N, &c10);
        CHECK(fegetround() == modes[k]);
        quant_f64(f64, got64, N, &c10);
        CHECK(fegetround() == modes[k]);
        quant_f64(f64, got_b64, N, &cbnd);
        CHECK(fegetround() == modes[k]);
        quant_f32(f32, got_b32, N, &cbnd);
        CHECK(fegetround() == modes[k]);
        size_t gl = quant_step_encode_f64(got_b64, N, 0.1, got_blk);
        CHECK(fegetround() == modes[k]);
        int rc = quant_step_decode_f64(ref_blk, ref_len, N, got_dec);
        CHECK(fegetround() == modes[k]);
        size_t gl32 = quant_step_encode_f32(got_b32, N, 0.1, got_blk32);
        CHECK(fegetround() == modes[k]);
        int rc32 = quant_step_decode_f32(ref_blk32, ref_len32, N, got_dec32);
        CHECK(fegetround() == modes[k]);
        fesetround(FE_TONEAREST);

        CHECK(memcmp(got32, ref32, sizeof ref32) == 0);
        CHECK(memcmp(got64, ref64, sizeof ref64) == 0);
        CHECK(memcmp(got_b64, ref_b64, sizeof ref_b64) == 0);
        CHECK(memcmp(got_b32, ref_b32, sizeof ref_b32) == 0);
        CHECK(gl == ref_len && memcmp(got_blk, ref_blk, ref_len) == 0);
        CHECK(rc == 0 && memcmp(got_dec, ref_dec, sizeof ref_dec) == 0);
        CHECK(gl32 == ref_len32 && memcmp(got_blk32, ref_blk32, ref_len32) == 0);
        CHECK(rc32 == 0 && memcmp(got_dec32, ref_dec32, sizeof ref_dec32) == 0);
    }
#if defined(__SSE2__)
    /* FTZ + DAZ */
    unsigned orig = _mm_getcsr();
    _mm_setcsr(orig | 0x8040u);
    quant_f64(f64, got64, N, &c10);
    CHECK((_mm_getcsr() & 0x8040u) == 0x8040u);
    _mm_setcsr(orig);
    CHECK(memcmp(got64, ref64, sizeof ref64) == 0);
#endif
}

/* ---- 4. Codec match (Q7): 0 exceptions at every allowed STEP10 / STEP2 scale ---- */
static void test_codec_match(void)
{
    enum { N = 8192 };
    float *f32 = malloc(N * sizeof *f32);
    float *q32 = malloc(N * sizeof *q32);
    float *d32 = malloc(N * sizeof *d32);
    double *f64 = malloc(N * sizeof *f64);
    double *q64 = malloc(N * sizeof *q64);
    double *d64 = malloc(N * sizeof *d64);
    int64_t *keep = malloc(N * sizeof *keep);
    uint8_t *blk = malloc(MAX(decimal_bp_bound(N), f64_decimal_bound(N)) + BLK_SLACK);

    /* Float32: all 17 STEP10 scales (-6..10) and all 35 STEP2 scales (-10..24) */
    for (int mode = QUANT_STEP10; mode <= QUANT_STEP2; mode++) {
        int lo = mode == QUANT_STEP10 ? -6 : -10;
        int hi = mode == QUANT_STEP10 ? 10 : 24;
        for (int exp = lo; exp <= hi; exp++) {
            quant_cfg cfg = {(uint8_t)mode, (int8_t)exp, 0.0};
            double step = quant_step_of(TSDB_FLOAT32, &cfg);
            /* Keep random walk within f32_max_k (smallest is 1073 at 10^6) and cross zero */
            int64_t k_lim = (mode == QUANT_STEP10 && exp <= -5) ? 500 : 10000;
            int64_t cur = -200;
            uint64_t r = 1000 + (uint64_t)(mode * 100 + exp + 20);
            for (size_t i = 0; i < N; i++) {
                r = ds_mix(r + i);
                cur += (int64_t)(r % 21) - 10;
                if (cur > k_lim)
                    cur = k_lim - 20;
                if (cur < -k_lim)
                    cur = -k_lim + 20;
                double frac = (double)(r >> 48) / 65536.0 - 0.5;
                f32[i] = (float)(((double)cur + frac) * step);
            }
            /* Include values right near max_k (catches qbigk) and -0.0 (catches qnegzero) */
            f32[0] = -0.0f;
            f32[1] = 0.0f;
            f32[2] = (float)(-0.1 * step);
            f32[3] = (float)(16000000.0 * step); /* exceeds f32_max_k (2^23-1): must pass through unchanged */
            quant_f32(f32, q32, N, &cfg);
            CHECK(f32_bits(q32[0]) == 0u && f32_bits(q32[2]) == 0u);
            /* Value past max_k stays exact original float32 (no overflow/clamping bug) */
            CHECK(f32_bits(q32[3]) == f32_bits(f32[3]));
            /* Replace the intentionally out-of-range element with an in-range value for 0-exception codec check */
            f32[3] = (float)(10.25 * step);
            quant_f32(f32, q32, N, &cfg);
            size_t nexc = 999;
            size_t len = decimal_bp_encode_keep(q32, N, blk, keep, &nexc);
            if (!(len > 0 && nexc == 0))
                fprintf(stderr, "f32 codec match fail: mode=%d exp=%d len=%zu nexc=%zu\n", mode, exp, len, nexc);
            CHECK(len > 0 && nexc == 0);
            if (len > 0) {
                CHECK(decimal_bp_decode(blk, len, N, d32) == 0);
                CHECK(memcmp(d32, q32, N * sizeof *d32) == 0);
            }
        }
    }

    /* Float64: all 22 STEP10 scales (-6..15) and all 41 STEP2 scales (-10..30) */
    for (int mode = QUANT_STEP10; mode <= QUANT_STEP2; mode++) {
        int lo = mode == QUANT_STEP10 ? -6 : -10;
        int hi = mode == QUANT_STEP10 ? 15 : 30;
        for (int exp = lo; exp <= hi; exp++) {
            quant_cfg cfg = {(uint8_t)mode, (int8_t)exp, 0.0};
            double step = quant_step_of(TSDB_FLOAT64, &cfg);
            int64_t cur = -200;
            uint64_t r = 5000 + (uint64_t)(mode * 100 + exp + 20);
            for (size_t i = 0; i < N; i++) {
                r = ds_mix(r + i);
                cur += (int64_t)(r % 21) - 10;
                double frac = (double)(r >> 48) / 65536.0 - 0.5;
                f64[i] = ((double)cur + frac) * step;
            }
            f64[0] = -0.0;
            f64[1] = 0.0;
            f64[2] = -0.1 * step;
            /* Value past f64_max_k (catches qbigk) */
            f64[3] = 3.0e15 * step;
            quant_f64(f64, q64, N, &cfg);
            CHECK(f64_bits(q64[0]) == 0ull && f64_bits(q64[2]) == 0ull);
            CHECK(f64_bits(q64[3]) == f64_bits(f64[3]));

            f64[3] = 29.0 * step;
            quant_f64(f64, q64, N, &cfg);
            size_t nexc = 999;
            size_t len = f64_decimal_encode_keep(q64, N, blk, keep, &nexc);
            if (!(len > 0 && nexc == 0))
                fprintf(stderr, "f64 codec match fail: mode=%d exp=%d len=%zu nexc=%zu\n", mode, exp, len, nexc);
            CHECK(len > 0 && nexc == 0);
            if (len > 0) {
                CHECK(f64_decimal_decode(blk, len, N, d64) == 0);
                CHECK(memcmp(d64, q64, N * sizeof *d64) == 0);
            }
        }
    }

    /* Exact max_k boundary tests (edges of k limits for f32 and f64: +/-max_k quantized, +/-(max_k+1) passthrough) */
    {
        /* f32 STEP10 exp=2: max_k = 2^23 - 1 = 8388607; exp=-6: max_k = (2^24-1)/5^6 = 1073 */
        struct {
            quant_cfg cfg;
            int64_t mk;
        } edges32[] = {
            {{QUANT_STEP10, 2, 0.0}, (1LL << 23) - 1},
            {{QUANT_STEP10, -6, 0.0}, ((1LL << 24) - 1) / 15625},
            {{QUANT_STEP2, 4, 0.0}, (1LL << 23) - 1},
            {{QUANT_STEP2, -10, 0.0}, (1LL << 23) - 1},
        };
        for (size_t i = 0; i < sizeof edges32 / sizeof *edges32; i++) {
            double st = quant_step_of(TSDB_FLOAT32, &edges32[i].cfg);
            int64_t mk = edges32[i].mk;
            float in_e[6] = {
                (float)((double)mk * st),
                (float)((double)(-mk) * st),
                (float)(((double)(mk - 1) + 0.25) * st),
                (float)(((double)(-(mk - 1)) - 0.25) * st),
                (float)((double)(mk + 2) * st),
                (float)((double)(-(mk + 2)) * st),
            };
            float out_e[6];
            quant_f32(in_e, out_e, 6, &edges32[i].cfg);
            CHECK(f32_bits(out_e[0]) == f32_bits((float)((double)mk * st)));
            CHECK(f32_bits(out_e[1]) == f32_bits((float)((double)(-mk) * st)));
            CHECK(f32_bits(out_e[2]) == f32_bits((float)((double)(mk - 1) * st)));
            CHECK(f32_bits(out_e[3]) == f32_bits((float)((double)(-(mk - 1)) * st)));
            /* Past max_k: unchanged passthrough */
            CHECK(f32_bits(out_e[4]) == f32_bits(in_e[4]));
            CHECK(f32_bits(out_e[5]) == f32_bits(in_e[5]));
        }

        /* f64 STEP10 exp=2: max_k = 2^51 - 1; exp=-6: max_k = (2^52-1)/10^6; STEP2 exp=-10: max_k = 2^42 - 1 */
        struct {
            quant_cfg cfg;
            int64_t mk;
            bool mul;
        } edges64[] = {
            {{QUANT_STEP10, 2, 0.0}, (1LL << 51) - 1, false},
            {{QUANT_STEP10, -6, 0.0}, ((1LL << 52) - 1) / 1000000LL, true},
            {{QUANT_STEP2, 4, 0.0}, (1LL << 51) - 1, false},
            {{QUANT_STEP2, -10, 0.0}, (1LL << 42) - 1, true},
        };
        for (size_t i = 0; i < sizeof edges64 / sizeof *edges64; i++) {
            double st = quant_step_of(TSDB_FLOAT64, &edges64[i].cfg);
            int64_t mk = edges64[i].mk;
            double sc = 1.0 / st;
            double want_pos = edges64[i].mul ? (double)mk * st : (double)mk / sc;
            double want_neg = edges64[i].mul ? (double)(-mk) * st : (double)(-mk) / sc;
            double in_e[4] = {
                want_pos,
                want_neg,
                (double)(mk + 4) * st,
                (double)(-(mk + 4)) * st,
            };
            double out_e[4];
            quant_f64(in_e, out_e, 4, &edges64[i].cfg);
            CHECK(f64_bits(out_e[0]) == f64_bits(want_pos));
            CHECK(f64_bits(out_e[1]) == f64_bits(want_neg));
            CHECK(f64_bits(out_e[2]) == f64_bits(in_e[2]));
            CHECK(f64_bits(out_e[3]) == f64_bits(in_e[3]));
        }
    }

    /* Q3 bit-exact div mode check for positive f64 STEP10 (catches qmulmode and qfma):
     * for k in 1..200, quant_f64(k / 100.0) must equal k / 100.0 bit-for-bit (not k * 1e-2). */
    quant_cfg s10_2 = {QUANT_STEP10, 2, 0.0};
    for (int k = 1; k <= 200; k++) {
        double want = (double)k / 100.0;
        double in_v = want + 1e-4;
        double got = 0.0;
        quant_f64(&in_v, &got, 1, &s10_2);
        CHECK(f64_bits(got) == f64_bits(want));
    }

    free(f32);
    free(q32);
    free(d32);
    free(f64);
    free(q64);
    free(d64);
    free(keep);
    free(blk);
}

/* ---- 5. Option B: QUANT_BOUND + BLK_QUANT_STEP + shifted re-merge + corrupt inputs ---- */
static void test_quant_bound_and_codec(void)
{
    enum { N = 8192 };
    codec_ctx *cc = codec_new();
    CHECK(cc != NULL);
    uint8_t *blk = malloc(block_bound(N) + BLK_SLACK);
    double *raw64 = malloc(2 * N * sizeof *raw64);
    double *q64 = malloc(2 * N * sizeof *q64);
    double *dec64 = malloc(N * sizeof *dec64);
    float *raw32 = malloc(2 * N * sizeof *raw32);
    float *q32 = malloc(2 * N * sizeof *q32);
    float *dec32 = malloc(N * sizeof *dec32);

    /* Test smooth + noisy datasets from datasets.h in both f64 and f32 */
    static const struct {
        ds_kind kind;
        double e;
        bool expect_tiny; /* smooth series should hit < 1.5 bits/val via int-PLA */
    } cases[] = {
        {DS_CPU_TEMP, 0.30, true},
        {DS_TANK_BAR, 0.25, true},
        {DS_TANK_PSI, 3.60, true},
        {DS_FLOW_TOTAL, 2.50, true},
        {DS_FLOW_RATE, 2.00, false},
        {DS_VIBRATION, 0.05, false},
    };

    for (size_t ci = 0; ci < sizeof cases / sizeof *cases; ci++) {
        ds_state st;
        ds_init(&st, cases[ci].kind, 1, 1700000000000ll);
        for (size_t i = 0; i < 2 * N; i++) {
            int64_t ts;
            ds_next_f64(&st, &ts, &raw64[i]);
            raw32[i] = (float)raw64[i];
        }
        quant_cfg cfg = {QUANT_BOUND, 0, cases[ci].e};

        /* Float64: smooth 2*N rows, check strict error <= e */
        quant_f64(raw64, q64, 2 * N, &cfg);
        double max_err = 0.0;
        for (size_t i = 0; i < 2 * N; i++) {
            double err = fabs(q64[i] - raw64[i]);
            if (err > max_err)
                max_err = err;
        }
        CHECK(max_err <= cases[ci].e);

        /* Encode normal block [0..N) with lossy_hint_e */
        cc->effort = CODEC_MERGE;
        cc->lossy_hint_e = cases[ci].e;
        size_t len = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT64, q64, N, blk);
        CHECK(len > 0 && cc->lossy_hint_e == cases[ci].e);
        CHECK(block_decode_vals(cc, TSDB_FLOAT64, blk, len, N, dec64) == 0);
        CHECK(memcmp(dec64, q64, N * sizeof *dec64) == 0);
        if (cases[ci].expect_tiny) {
            double bv = (double)len * 8.0 / (double)N;
            double cap = cases[ci].kind == DS_CPU_TEMP ? 2.0 : 1.5;
            if (!(bv < cap))
                fprintf(stderr, "f64 ds=%s e=%g bv=%.3f kind=%d\n", ds_info[cases[ci].kind].name, cases[ci].e, bv,
                        blk[0] & BLK_KIND_MASK);
            CHECK(bv < cap);
        }

        /* Shifted re-merge at offset +137 rows: MUST re-encode losslessly & stay tiny! */
        size_t slen = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT64, q64 + 137, N, blk);
        CHECK(slen > 0);
        CHECK(block_decode_vals(cc, TSDB_FLOAT64, blk, slen, N, dec64) == 0);
        CHECK(memcmp(dec64, q64 + 137, N * sizeof *dec64) == 0);
        if (cases[ci].expect_tiny) {
            double bv = (double)slen * 8.0 / (double)N;
            double cap = cases[ci].kind == DS_CPU_TEMP ? 2.0 : 1.5;
            if (!(bv < cap))
                fprintf(stderr, "f64 shifted ds=%s e=%g bv=%.3f kind=%d\n", ds_info[cases[ci].kind].name, cases[ci].e,
                        bv, blk[0] & BLK_KIND_MASK);
            CHECK(bv < cap);
            CHECK((blk[0] & BLK_KIND_MASK) == BLK_QUANT_STEP);
        }

        /* Float32: smooth, encode, shifted re-merge */
        quant_f32(raw32, q32, 2 * N, &cfg);
        for (size_t i = 0; i < 2 * N; i++)
            CHECK(fabs((double)q32[i] - (double)raw32[i]) <= cases[ci].e);
        size_t flen = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT32, q32 + 137, N, blk);
        CHECK(flen > 0);
        CHECK(block_decode_vals(cc, TSDB_FLOAT32, blk, flen, N, dec32) == 0);
        CHECK(memcmp(dec32, q32 + 137, N * sizeof *dec32) == 0);
        if (cases[ci].expect_tiny) {
            double bv = (double)flen * 8.0 / (double)N;
            double cap = cases[ci].kind == DS_CPU_TEMP ? 2.0 : 1.5;
            CHECK(bv < cap);
        }
    }

    /* Mixed exceptions (nulls, NaNs, Inf, -0.0, huge) in QUANT_BOUND and BLK_QUANT_STEP */
    for (size_t i = 0; i < 512; i++) {
        raw64[i] = 100.0 + 0.05 * (double)i;
        raw32[i] = (float)raw64[i];
    }
    raw64[10] = bits_f64(NULL_F64);
    raw64[20] = bits_f64(0x7ff8000000001234ull);
    raw64[30] = INFINITY;
    raw64[40] = -INFINITY;
    raw64[50] = -0.0;
    raw64[60] = 1e100;
    raw32[10] = bits_f32(NULL_F32);
    raw32[20] = bits_f32(0x7fc01234u);
    raw32[30] = INFINITY;
    raw32[40] = -INFINITY;
    raw32[50] = -0.0f;
    raw32[60] = 1e35f;

    quant_cfg bcfg = {QUANT_BOUND, 0, 0.25};
    quant_f64(raw64, q64, 512, &bcfg);
    quant_f32(raw32, q32, 512, &bcfg);
    CHECK(f64_bits(q64[10]) == NULL_F64);
    CHECK(f64_bits(q64[20]) == 0x7ff8000000001234ull);
    CHECK(isinf(q64[30]) && !signbit(q64[30]));
    CHECK(isinf(q64[40]) && signbit(q64[40]));
    CHECK(f64_bits(q64[50]) == 0ull);
    CHECK(f64_bits(q64[60]) == f64_bits(raw64[60]));
    CHECK(f32_bits(q32[10]) == NULL_F32);
    CHECK(f32_bits(q32[20]) == 0x7fc01234u);
    CHECK(f32_bits(q32[50]) == 0u);

    /* Direct quant_step_encode/decode with exceptions (including -0.0 injected as exception) */
    q64[50] = -0.0;
    q32[50] = -0.0f;
    size_t l64 = quant_step_encode_f64(q64, 512, 0.25 / 64.0, blk);
    CHECK(l64 > 0);
    CHECK(quant_step_decode_f64(blk, l64, 512, dec64) == 0);
    CHECK(memcmp(dec64, q64, 512 * sizeof *dec64) == 0);

    size_t l32 = quant_step_encode_f32(q32, 512, 0.25 / 64.0, blk);
    CHECK(l32 > 0);
    CHECK(quant_step_decode_f32(blk, l32, 512, dec32) == 0);
    CHECK(memcmp(dec32, q32, 512 * sizeof *dec32) == 0);

    /* Too many exceptions (> n/8) returns 0 cleanly */
    for (size_t i = 0; i < 64; i++)
        raw64[i] = (double)i * 0.1234567890123;
    CHECK(quant_step_encode_f64(raw64, 64, 0.5, blk) == 0);

    /* Corrupt input rejection for quant_step_decode_f32 and quant_step_decode_f64 */
    uint8_t good64[4096], good32[4096], bad[4096];
    for (size_t i = 0; i < 128; i++) {
        q64[i] = (double)(i / 4) * 0.37;
        q32[i] = (float)q64[i];
    }
    q64[5] = bits_f64(NULL_F64);
    q64[9] = INFINITY;
    q32[5] = bits_f32(NULL_F32);
    q32[9] = INFINITY;
    size_t gl64 = quant_step_encode_f64(q64, 128, 0.37, good64);
    size_t gl32 = quant_step_encode_f32(q32, 128, 0.37, good32);
    CHECK(gl64 > 24 && gl32 > 24);

    /* n == 0 with trailing bytes */
    CHECK(quant_step_decode_f64(good64, 0, 0, dec64) == 0);
    CHECK(quant_step_decode_f64(good64, 1, 0, dec64) == TSDB_ERR_CORRUPT);
    CHECK(quant_step_decode_f32(good32, 1, 0, dec32) == TSDB_ERR_CORRUPT);

    /* Truncated header & body */
    CHECK(quant_step_decode_f64(good64, 23, 128, dec64) == TSDB_ERR_CORRUPT);
    CHECK(quant_step_decode_f64(good64, gl64 - 1, 128, dec64) == TSDB_ERR_CORRUPT);
    CHECK(quant_step_decode_f32(good32, gl32 - 1, 128, dec32) == TSDB_ERR_CORRUPT);

    /* Trailing garbage byte */
    memcpy(bad, good64, gl64);
    bad[gl64] = 0;
    CHECK(quant_step_decode_f64(bad, gl64 + 1, 128, dec64) == TSDB_ERR_CORRUPT);

    /* Bad step (0, -1, NaN, Inf) */
    double bad_steps[] = {0.0, -1.0, NAN, INFINITY};
    for (size_t i = 0; i < 4; i++) {
        memcpy(bad, good64, gl64);
        memcpy(bad, &bad_steps[i], 8);
        CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);
        memcpy(bad, good32, gl32);
        memcpy(bad, &bad_steps[i], 8);
        CHECK(quant_step_decode_f32(bad, gl32, 128, dec32) == TSDB_ERR_CORRUPT);
    }

    /* Bad submode and non-zero reserved bytes */
    memcpy(bad, good64, gl64);
    bad[8] = 2;
    CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);
    memcpy(bad, good64, gl64);
    bad[10] = 1;
    CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);

    /* Out-of-range exception position and duplicate/non-increasing exception position */
    memcpy(bad, good64, gl64);
    store32(bad + 24, 128u); /* pos == n */
    CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);
    memcpy(bad, good64, gl64);
    store32(bad + 24 + 12, 5u); /* duplicate pos == prev_pos */
    CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);
    memcpy(bad, good32, gl32);
    store32(bad + 24 + 8, 5u);
    CHECK(quant_step_decode_f32(bad, gl32, 128, dec32) == TSDB_ERR_CORRUPT);

    /* Also test submode 0 (delta-1) corruption (use noisy data so delta-1 wins) */
    uint64_t rng = 42;
    for (size_t i = 0; i < 128; i++) {
        rng = ds_mix(rng + i);
        q64[i] = (double)((int64_t)(rng % 1000) - 500) * 0.37;
    }
    gl64 = quant_step_encode_f64(q64, 128, 0.37, good64);
    CHECK(gl64 > 24 && good64[8] == 0);
    CHECK(quant_step_decode_f64(good64, gl64, 128, dec64) == 0);
    CHECK(memcmp(dec64, q64, 128 * sizeof *dec64) == 0);
    memcpy(bad, good64, gl64);
    store32(bad + 16, 126u); /* len1 != n - 1 */
    CHECK(quant_step_decode_f64(bad, gl64, 128, dec64) == TSDB_ERR_CORRUPT);

    codec_free(cc);
    free(blk);
    free(raw64);
    free(q64);
    free(dec64);
    free(raw32);
    free(q32);
    free(dec32);
}

/* ---- 6. Exhaustive float32 sweep (multithreaded) ---- */
typedef struct {
    uint64_t lo, hi;
    uint32_t stride;
    quant_cfg cfg;
    int fails;
} sweep_arg;

static void *sweep_worker(void *p)
{
    sweep_arg *a = p;
    enum { CHUNK = 4096 };
    float in[CHUNK], out[CHUNK], out2[CHUNK];
    double step = quant_step_of(TSDB_FLOAT32, &a->cfg);
    double rel = quant_rel_error(&a->cfg);
    int local_fails = 0;

    for (uint64_t u = a->lo; u < a->hi && local_fails < 8;) {
        size_t n = 0;
        for (; n < CHUNK && u < a->hi; n++, u += a->stride)
            in[n] = bits_f32((uint32_t)u);
        quant_f32(in, out, n, &a->cfg);
        quant_f32(out, out2, n, &a->cfg);
        for (size_t i = 0; i < n; i++) {
            float v = in[i], q = out[i];
            if (f32_bits(out2[i]) != f32_bits(q)) {
                fprintf(stderr, "sweep idempotence fail u=0x%08x q=0x%08x q2=0x%08x\n", f32_bits(v), f32_bits(q),
                        f32_bits(out2[i]));
                local_fails++;
                break;
            }
            if (!isfinite(v)) {
                if (f32_bits(q) != f32_bits(v)) {
                    fprintf(stderr, "sweep nonfinite fail u=0x%08x q=0x%08x\n", f32_bits(v), f32_bits(q));
                    local_fails++;
                    break;
                }
                continue;
            }
            if (!isfinite(q)) {
                fprintf(stderr, "sweep finite->nonfinite u=0x%08x q=0x%08x\n", f32_bits(v), f32_bits(q));
                local_fails++;
                break;
            }
            if (q == 0.0f && f32_bits(q) != 0u) {
                fprintf(stderr, "sweep negzero u=0x%08x q=0x%08x\n", f32_bits(v), f32_bits(q));
                local_fails++;
                break;
            }
            double err = fabs((double)q - (double)v);
            double lim = a->cfg.mode == QUANT_MANTISSA
                             ? rel * MAX(fabs((double)v), (double)FLT_MIN) + 2.0 * ulp_f32(v)
                             : 0.5 * step + 2.0 * ulp_f32(v) + ulp_f32(q);
            if (err > lim) {
                fprintf(stderr, "sweep bound fail u=0x%08x v=%.9g q=%.9g err=%.9g lim=%.9g\n", f32_bits(v), v, q, err,
                        lim);
                local_fails++;
                break;
            }
        }
    }
    a->fails = local_fails;
    return NULL;
}

static void run_f32_sweep(const quant_cfg *cfg, uint32_t stride)
{
    enum { NTHR = 8 };
    pthread_t th[NTHR];
    sweep_arg args[NTHR];
    uint64_t total = 1ull << 32;
    uint64_t per = total / NTHR;
    for (int t = 0; t < NTHR; t++) {
        args[t].lo = (uint64_t)t * per;
        args[t].hi = t == NTHR - 1 ? total : (uint64_t)(t + 1) * per;
        args[t].stride = stride;
        args[t].cfg = *cfg;
        args[t].fails = 0;
        pthread_create(&th[t], NULL, sweep_worker, &args[t]);
    }
    for (int t = 0; t < NTHR; t++) {
        pthread_join(th[t], NULL);
        failures += args[t].fails;
    }
}

static void test_exhaustive_f32(bool full_all_scales, bool quick)
{
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    uint32_t stride = full_all_scales ? 1u : 256u; /* 2^24 samples under sanitizers */
#else
    uint32_t stride = (!full_all_scales && quick) ? 256u : 1u; /* 2^24 with --quick, all 2^32 by default */
#endif
    if (!full_all_scales) {
        quant_cfg c = {QUANT_STEP10, 2, 0.0};
        run_f32_sweep(&c, stride);
        return;
    }
    static const quant_cfg scales[] = {
        {QUANT_STEP10, -6, 0.0}, {QUANT_STEP10, -1, 0.0}, {QUANT_STEP10, 0, 0.0},
        {QUANT_STEP10, 2, 0.0},  {QUANT_STEP10, 6, 0.0},  {QUANT_STEP10, 10, 0.0},
        {QUANT_STEP2, -10, 0.0}, {QUANT_STEP2, 1, 0.0},   {QUANT_STEP2, 12, 0.0},
        {QUANT_STEP2, 24, 0.0},  {QUANT_MANTISSA, 1, 0.0},{QUANT_MANTISSA, 8, 0.0},
        {QUANT_MANTISSA, 22, 0.0},
    };
    for (size_t i = 0; i < sizeof scales / sizeof *scales; i++) {
        printf("quant exhaustive f32 mode=%u exp=%d...\n", scales[i].mode, scales[i].exp);
        fflush(stdout);
        run_f32_sweep(&scales[i], stride);
    }
}

int main(int argc, char **argv)
{
    bool exhaustive = false, quick = false;
    const char *mutant = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--exhaustive"))
            exhaustive = true;
        else if (!strcmp(argv[i], "--quick"))
            quick = true;
        else if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            mutant = argv[++i];
    }

#ifdef TSDB_TEST_HOOKS
    if (mutant)
        quant_test_set_mutant(mutant);
#else
    if (mutant) {
        fprintf(stderr, "test_quant: built without TSDB_TEST_HOOKS\n");
        return 2;
    }
#endif

    if (exhaustive) {
        test_exhaustive_f32(true, false);
    } else {
        test_config();
        test_edges_and_properties();
        test_rounding_modes();
        test_codec_match();
        test_quant_bound_and_codec();
        if (!mutant)
            test_exhaustive_f32(false, quick);
    }

#ifdef TSDB_TEST_HOOKS
    if (mutant)
        quant_test_set_mutant(NULL);
#endif

    if (failures) {
        printf("test_quant: %d failures\n", failures);
        return 1;
    }
    printf("test_quant: all passed\n");
    return 0;
}
