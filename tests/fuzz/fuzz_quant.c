/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Fuzz harness for src/quant.c: quant_f32, quant_f64, quant_step_decode_f32, quant_step_decode_f64.
 * Verifies memory safety, strict error bounds, finite->finite, and non-finite bit preservation on
 * arbitrary fuzzer bytes.
 */
#include "fuzz.h"
#include "internal.h"

#include <math.h>
#include <stdlib.h>
#include <string.h>

static void check_f32_quant(const uint8_t *data, size_t size)
{
    if (size < 10)
        return;
    quant_cfg cfg = {0};
    cfg.mode = data[0] % 5;
    cfg.exp = (int8_t)data[1];
    memcpy(&cfg.band, data + 2, 8);
    if (!quant_cfg_valid(TSDB_FLOAT32, &cfg))
        return;
    size_t n = (size - 10) / 4;
    if (n == 0 || n > 4096)
        n = n > 4096 ? 4096 : 0;
    if (!n)
        return;
    float *in = malloc(n * sizeof *in);
    float *out = malloc(n * sizeof *out);
    if (!in || !out) {
        free(in);
        free(out);
        return;
    }
    memcpy(in, data + 10, n * 4);
    quant_f32(in, out, n, &cfg);
    for (size_t i = 0; i < n; i++) {
        uint32_t a, b;
        memcpy(&a, &in[i], 4);
        memcpy(&b, &out[i], 4);
        if (cfg.mode == QUANT_NONE || !isfinite(in[i])) {
            if (a != b)
                abort();
        } else {
            if (!isfinite(out[i]))
                abort();
            if (out[i] == 0.0f && b != 0u)
                abort();
            if (cfg.mode == QUANT_BOUND && fabs((double)out[i] - (double)in[i]) > cfg.band)
                abort();
        }
    }
    free(in);
    free(out);
}

static void check_f64_quant(const uint8_t *data, size_t size)
{
    if (size < 10)
        return;
    quant_cfg cfg = {0};
    cfg.mode = data[0] % 5;
    cfg.exp = (int8_t)data[1];
    memcpy(&cfg.band, data + 2, 8);
    if (!quant_cfg_valid(TSDB_FLOAT64, &cfg))
        return;
    size_t n = (size - 10) / 8;
    if (n == 0 || n > 4096)
        n = n > 4096 ? 4096 : 0;
    if (!n)
        return;
    double *in = malloc(n * sizeof *in);
    double *out = malloc(n * sizeof *out);
    if (!in || !out) {
        free(in);
        free(out);
        return;
    }
    memcpy(in, data + 10, n * 8);
    quant_f64(in, out, n, &cfg);
    for (size_t i = 0; i < n; i++) {
        uint64_t a, b;
        memcpy(&a, &in[i], 8);
        memcpy(&b, &out[i], 8);
        if (cfg.mode == QUANT_NONE || !isfinite(in[i])) {
            if (a != b)
                abort();
        } else {
            if (!isfinite(out[i]))
                abort();
            if (out[i] == 0.0 && b != 0ull)
                abort();
            if (cfg.mode == QUANT_BOUND && fabs(out[i] - in[i]) > cfg.band)
                abort();
        }
    }
    free(in);
    free(out);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size)
{
    if (size < 4)
        return 0;
    int op = data[0] & 3;
    if (op == 0) {
        check_f32_quant(data + 1, size - 1);
    } else if (op == 1) {
        check_f64_quant(data + 1, size - 1);
    } else {
        size_t n = 1 + (size_t)(data[1] | (data[2] << 8)) % MAX_GRANULE_ROWS;
        const uint8_t *p = data + 3;
        size_t len = size - 3;
        if (op == 2) {
            float *out = malloc(n * sizeof *out);
            if (out) {
                quant_step_decode_f32(p, len, n, out);
                free(out);
            }
        } else {
            double *out = malloc(n * sizeof *out);
            if (out) {
                quant_step_decode_f64(p, len, n, out);
                free(out);
            }
        }
    }
    return 0;
}

void fuzz_seeds(const char *dir)
{
    uint8_t buf[4096];
    /* Seed 0: f32 STEP10 */
    buf[0] = 0;
    buf[1] = QUANT_STEP10;
    buf[2] = 2;
    memset(buf + 3, 0, 8);
    float f[32];
    for (int i = 0; i < 32; i++)
        f[i] = (float)(i - 16) * 0.123f;
    memcpy(buf + 11, f, sizeof f);
    fuzz_put(dir, "seed-f32-step10", buf, 11 + sizeof f);

    /* Seed 1: f64 BOUND */
    buf[0] = 1;
    buf[1] = QUANT_BOUND;
    buf[2] = 0;
    double band = 0.25;
    memcpy(buf + 3, &band, 8);
    double d[32];
    for (int i = 0; i < 32; i++)
        d[i] = 100.0 + (double)i * 0.05;
    memcpy(buf + 11, d, sizeof d);
    fuzz_put(dir, "seed-f64-bound", buf, 11 + sizeof d);

    /* Seed 2 & 3: BLK_QUANT_STEP f32 & f64 */
    uint8_t blk[1024];
    for (int i = 0; i < 32; i++) {
        d[i] = (double)(i * 2) * 0.37;
        f[i] = (float)d[i];
    }
    size_t l32 = quant_step_encode_f32(f, 32, 0.37, blk);
    buf[0] = 2;
    buf[1] = 31;
    buf[2] = 0;
    memcpy(buf + 3, blk, l32);
    fuzz_put(dir, "seed-qstep-f32", buf, 3 + l32);

    size_t l64 = quant_step_encode_f64(d, 32, 0.37, blk);
    buf[0] = 3;
    buf[1] = 31;
    buf[2] = 0;
    memcpy(buf + 3, blk, l64);
    fuzz_put(dir, "seed-qstep-f64", buf, 3 + l64);
}
