/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Error-bounded lossy quantization and lossless BLK_QUANT_STEP block codec
 * (docs/design-lossy.md §5.1, §5.2, §9 Track L1, Option B).
 *
 * Every series is lossless by default (QUANT_NONE). Opt-in lossy modes:
 *   - QUANT_STEP10:  step = 10^-exp (f32: exp in [-6..10], f64: exp in [-6..15])
 *   - QUANT_STEP2:   step = 2^-exp  (f32: exp in [-10..24], f64: exp in [-10..30])
 *   - QUANT_MANTISSA: keep exp stored mantissa bits (f32: 1..22, f64: 1..51)
 *   - QUANT_BOUND:   arbitrary absolute error bound e = band > 0; leader-side
 *                    adaptive arb-q (step = 2e) / integer-slope PLA (qgrid = e/sub)
 *                    applied once before the WAL and encoded losslessly by
 *                    BLK_QUANT_STEP (survives arbitrary merge shifts bit-for-bit).
 */
#ifndef TSDB_QUANT_H
#define TSDB_QUANT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

struct codec_ctx;

enum {
    QUANT_NONE = 0,
    QUANT_STEP10 = 1,
    QUANT_STEP2 = 2,
    QUANT_MANTISSA = 3,
    QUANT_BOUND = 4,
    QUANT_DEADBAND = 5,
    QUANT_SWINGDOOR = 6,
};

static inline bool quant_mode_is_filter(uint8_t mode)
{
    return mode == QUANT_DEADBAND || mode == QUANT_SWINGDOOR;
}

typedef struct quant_cfg {
    uint8_t mode;
    int8_t exp;
    double band;        /* QUANT_BOUND: e > 0; QUANT_DEADBAND/SWINGDOOR: e >= 0; 0 otherwise */
    int64_t max_gap_ms; /* QUANT_DEADBAND/SWINGDOOR: >= 0 (0 = unbounded); 0 otherwise */
} quant_cfg;

/* Scale index limits (exact match with src/codec.c and src/codec_typed.c) */
#define QUANT_F32_NDEC 11
#define QUANT_F32_NBIN 24
#define QUANT_F32_NNEG_DEC 6
#define QUANT_F32_NNEG_BIN 10
#define QUANT_F32_NEG_DEC_OFF (QUANT_F32_NDEC + QUANT_F32_NBIN)
#define QUANT_F32_NEG_BIN_OFF (QUANT_F32_NEG_DEC_OFF + QUANT_F32_NNEG_DEC)
#define QUANT_F32_MAX_EXP (QUANT_F32_NEG_BIN_OFF + QUANT_F32_NNEG_BIN - 1)

#define QUANT_F64_NDEC 16
#define QUANT_F64_NBIN 30
#define QUANT_F64_NNEG_DEC 6
#define QUANT_F64_NNEG_BIN 10
#define QUANT_F64_NEG_DEC_OFF (QUANT_F64_NDEC + QUANT_F64_NBIN)
#define QUANT_F64_NEG_BIN_OFF (QUANT_F64_NEG_DEC_OFF + QUANT_F64_NNEG_DEC)
#define QUANT_F64_MAX_EXP (QUANT_F64_NEG_BIN_OFF + QUANT_F64_NNEG_BIN - 1)

/* Validation and bound queries (implemented in src/quant.c; listed in src/levels.h). */
bool quant_cfg_valid(int type, const quant_cfg *cfg);
int quant_scale_idx(int type, const quant_cfg *cfg);
double quant_step_of(int type, const quant_cfg *cfg);
double quant_abs_error(int type, const quant_cfg *cfg);
double quant_rel_error(const quant_cfg *cfg);

/* Per-CPU-level quantization entry points (listed in src/levels.h).
 * In-place (out == in) is supported. Each runs under fp_nearest()/fp_restore(). */
void quant_f32(const float *in, float *out, size_t n, const quant_cfg *cfg);
void quant_f64(const double *in, double *out, size_t n, const quant_cfg *cfg);
void quant_vals(int type, const void *in, void *out, size_t n, const quant_cfg *cfg);

/* Lossless BLK_QUANT_STEP block codec (block kind 21, FORMAT_VERSION 12; listed in src/levels.h). */
size_t quant_step_bound(size_t n);
size_t quant_step_encode_f32(const float *in, size_t n, double step, uint8_t *out);
int quant_step_decode_f32(const uint8_t *in, size_t len, size_t n, float *out);
size_t quant_step_encode_f64(const double *in, size_t n, double step, uint8_t *out);
int quant_step_decode_f64(const uint8_t *in, size_t len, size_t n, double *out);

/* Called by block_encode_f32 / encode_f64 when c->lossy_hint_e > 0.0: tries BLK_QUANT_STEP
 * candidates derived from hint_e and writes into out only if strictly smaller than best_len. */
size_t quant_step_try_f32(struct codec_ctx *c, int level, const float *v, size_t n, double hint_e, size_t best_len,
                          uint8_t *out);
size_t quant_step_try_f64(struct codec_ctx *c, int level, const double *v, size_t n, double hint_e, size_t best_len,
                          uint8_t *out);

#ifdef TSDB_TEST_HOOKS
/* Set/clear a planted mutant by name (for tests/test_quant.c; NULL resets).
 * Header-only inline so TSDB_LEVEL_FNS is identical between release and test builds. */
static inline void quant_test_set_mutant(const char *name)
{
    if (name && *name)
        setenv("TSDB_QUANT_MUTANT", name, 1);
    else
        unsetenv("TSDB_QUANT_MUTANT");
}
#endif

#endif
