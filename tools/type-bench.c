/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Compression and decode speed of the value types beyond float32: the
 * sensor streams of datasets.h as float64, integer counters, flags and
 * states, each coded per granule of 8192 values the way parts store them
 * (AUTO, with ZSTD(1) where it pays).
 *
 *   type-bench [--merge] [--quantize STEP | --mantissa M]
 *   type-bench [--merge] --file F float32|float64 [--quantize STEP | --mantissa M]
 *                                         F holds raw values of that type (little-endian), one series in
 *                                         time order: AUTO as above, the block kinds it chose, and for
 *                                         float64 each transform alone and with ZSTD(1)
 *   type-bench --merge [...]              AUTO as background merges write (CODEC_MERGE: with the
 *                                         dictionary) instead of as inserts write (CODEC_FAST)
 */
#include "../src/internal.h"
#include "common.h"
#include "datasets.h"
#include "quant_ref.h"

#include <math.h>
#include <stdlib.h>

#define N (1u << 20)
#define GR 8192

static const char *kind_name(int k)
{
    switch (k & BLK_KIND_MASK) {
    case BLK_F64_DECIMAL:
    case BLK_DECIMAL: return "decimal";
    case BLK_DECIMAL_BP: return "dec-bp";
    case BLK_XOR64:
    case BLK_GORILLA: return "gorilla";
    case BLK_CHIMP: return "chimp";
    case BLK_BYTESPLIT64:
    case BLK_BYTESPLIT: return "bytesplit";
    case BLK_INT: return "int-bp";
    case BLK_DELTA_BP: return "bit-delta";
    case BLK_ALPRD: return "alp_rd";
    case BLK_DICT: return "dict";
    case BLK_F32_WIDE: return "float32";
    case BLK_INT_FOR: return "int-for";
    case BLK_BOOL_PACK: return "bool-pack";
    case BLK_TS_FOR_BP: return "ts-for-bp";
    case BLK_QUANT_STEP: return "quant-step";
    default: return "?";
    }
}

static int show_kinds;
static int effort = CODEC_FAST;
static qr_spec g_qspec = {QR_NONE, 0};

/* bits per value and decode speed of n values of `type`, granule by granule */
static void measure(const char *name, int type, const void *v, size_t n)
{
    size_t w = type_width(type);
    const void *in = v;
    void *qv = NULL;
    qr_check_stats qst = {0};
    bool apply_q = g_qspec.mode != QR_NONE && (type == TSDB_FLOAT32 || type == TSDB_FLOAT64);
    if (apply_q) {
        qv = malloc(n * w);
        if (type == TSDB_FLOAT32) {
            qr_quant_f32((const float *)v, (float *)qv, n, g_qspec);
            qst = qr_verify_f32((const float *)v, (const float *)qv, n, g_qspec);
        } else {
            qr_quant_f64((const double *)v, (double *)qv, n, g_qspec);
            qst = qr_verify_f64((const double *)v, (const double *)qv, n, g_qspec);
        }
        if (qst.bound_violations || qst.idemp_violations || qst.negzero_violations || qst.special_violations ||
            qst.scale_exceptions) {
            fprintf(stderr, "QUANT CHECK FAILED (%s): bound=%zu idemp=%zu negzero=%zu special=%zu scale_exc=%zu\n",
                    name, qst.bound_violations, qst.idemp_violations, qst.negzero_violations, qst.special_violations,
                    qst.scale_exceptions);
            exit(1);
        }
        in = qv;
    }
    codec_ctx *c = codec_new();
    c->effort = effort;
    size_t bcap = block_bound(GR);
    uint8_t *blk = malloc(bcap + BLK_SLACK);
    uint8_t *itmp = malloc(bcap + BLK_SLACK);
    uint8_t *out = malloc(GR * 8 + BLK_SLACK);
    size_t bytes = 0, kinds[BLK_KIND_MASK + 1] = {0};
    uint64_t dec_exc = 0;
    for (size_t g = 0; g < n; g += GR) {
        size_t m = MIN((size_t)GR, n - g);
        size_t len = block_encode_vals(c, 1, TSDB_VALUES_AUTO, type, (const uint8_t *)in + g * w, m, blk);
        bytes += len;
        qr_blk_info bi = qr_inspect_block(c->dctx, blk, len, itmp, bcap);
        kinds[bi.kind]++;
        if (bi.is_decimal)
            dec_exc += bi.nexc;
    }
    /* decode speed: one granule decoded repeatedly, each in turn */
    double t0 = now_s(), decoded = 0;
    for (int rep = 0; rep < 3; rep++)
        for (size_t g = 0; g < n; g += GR) {
            size_t m = MIN((size_t)GR, n - g);
            size_t len = block_encode_vals(c, 1, TSDB_VALUES_AUTO, type, (const uint8_t *)in + g * w, m, blk);
            double d0 = now_s();
            if (block_decode_vals(c, type, blk, len, m, out) != 0 || memcmp(out, (const uint8_t *)in + g * w, m * w)) {
                fprintf(stderr, "%s: round trip failed\n", name);
                exit(1);
            }
            decoded += now_s() - d0;
        }
    (void)t0;
    int top = 0;
    for (int k = 0; k <= BLK_KIND_MASK; k++)
        top = kinds[k] > kinds[top] ? k : top;
    printf("%-24s %-8s %8.2f %7.1fx %8.0f   %s\n", name, (const char *[]){"float32", "float64", "int64", "bool", "state"}[type],
           8.0 * (double)bytes / (double)n, (double)(n * (type == TSDB_BOOL ? 1 : w)) / (double)bytes,
           3.0 * (double)n / decoded / 1e6, kind_name(top));
    if (show_kinds) {
        printf("    kinds:");
        for (int k = 0; k <= BLK_KIND_MASK; k++)
            if (kinds[k])
                printf(" %s(%d)=%zu", kind_name(k), k, kinds[k]);
        printf("\n");
    }
    if (apply_q) {
        char sbuf[64];
        printf("    lossy: spec=%s dec_exc=%" PRIu64 " scale_exc=%zu max_err=%.6g max_rel=%.6g\n",
               qr_fmt(g_qspec, sbuf), dec_exc, qst.scale_exceptions, qst.max_abs_err, qst.max_rel_err);
    }
    free(blk);
    free(itmp);
    free(out);
    free(qv);
    codec_free(c);
}

/* one float64 transform alone and + ZSTD(1), granule by granule; NAN if it refuses a granule */
static void one64(const char *name, size_t (*enc)(const uint64_t *, size_t, uint8_t *), const double *v, size_t n)
{
    uint8_t *o = malloc(GR * 16 + 4096), *z = malloc(ZSTD_compressBound(GR * 16 + 4096));
    ZSTD_CCtx *zc = ZSTD_createCCtx();
    size_t raw = 0, zs = 0;
    for (size_t g = 0; g < n; g += GR) {
        size_t m = MIN((size_t)GR, n - g), len = enc((const uint64_t *)(v + g), m, o);
        if (!len) {
            printf("    %-10s n/a\n", name);
            goto out;
        }
        size_t zl = ZSTD_compressCCtx(zc, z, ZSTD_compressBound(len), o, len, 1);
        raw += len;
        zs += MIN(zl, len);
    }
    printf("    %-10s alone %.3f  +zstd %.3f bits/value\n", name, 8.0 * raw / n, 8.0 * zs / n);
out:
    ZSTD_freeCCtx(zc);
    free(o);
    free(z);
}
static size_t dec64_w(const uint64_t *in, size_t n, uint8_t *o) { return f64_decimal_encode((const double *)in, n, o); }
static size_t dict64_w(const uint64_t *in, size_t n, uint8_t *o) { return dict_encode(in, n, 8, o); }
static size_t bss64_w(const uint64_t *in, size_t n, uint8_t *o)
{
    const uint8_t *b = (const uint8_t *)in;
    for (size_t i = 0; i < n; i++)
        for (int k = 0; k < 8; k++)
            o[k * n + i] = b[8 * i + k];
    return n * 8;
}

int main(int argc, char **argv)
{
    const char *file = NULL, *ftype = NULL;
    const char *q_arg = NULL, *m_arg = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--merge")) {
            effort = CODEC_MERGE;
        } else if (!strcmp(argv[i], "--file") && i + 2 < argc) {
            file = argv[++i];
            ftype = argv[++i];
        } else if (!strcmp(argv[i], "--quantize") && i + 1 < argc) {
            q_arg = argv[++i];
        } else if (!strcmp(argv[i], "--mantissa") && i + 1 < argc) {
            m_arg = argv[++i];
        } else {
            fprintf(stderr,
                    "usage: type-bench [--merge] [--quantize STEP | --mantissa M] [--file FILE float32|float64]\n");
            return 2;
        }
    }
    if (q_arg && m_arg) {
        fprintf(stderr, "type-bench: --quantize and --mantissa are mutually exclusive\n");
        return 2;
    }
    int parse_type = TSDB_FLOAT64;
    if (file) {
        if (strcmp(ftype, "float64") && strcmp(ftype, "float32")) {
            fprintf(stderr, "type-bench --file: the type is float32 or float64\n");
            return 2;
        }
        parse_type = !strcmp(ftype, "float64") ? TSDB_FLOAT64 : TSDB_FLOAT32;
    }
    if (q_arg && !qr_parse_step(q_arg, parse_type, &g_qspec)) {
        fprintf(stderr, "type-bench: invalid step '%s' for %s\n", q_arg,
                parse_type == TSDB_FLOAT32 ? "float32" : "float64");
        return 2;
    }
    if (m_arg && !qr_parse_mantissa(m_arg, parse_type, &g_qspec)) {
        fprintf(stderr, "type-bench: invalid mantissa '%s' for %s\n", m_arg,
                parse_type == TSDB_FLOAT32 ? "float32" : "float64");
        return 2;
    }
    if (file) { /* raw values of type ftype: float32 or float64 */
        int type = parse_type;
        size_t w = type_width(type);
        FILE *f = fopen(file, "rb");
        size_t n;
        if (!f || fseek(f, 0, SEEK_END) || (n = (size_t)ftell(f) / w) == 0) {
            fprintf(stderr, "%s: cannot read, or empty\n", file);
            return 1;
        }
        rewind(f);
        void *v = malloc(n * w);
        if (!v || fread(v, w, n, f) != n) {
            fprintf(stderr, "%s: short read\n", file);
            return 1;
        }
        fclose(f);
        show_kinds = 1;
        const char *base = strrchr(file, '/');
        measure(base ? base + 1 : file, type, v, n);
        if (type == TSDB_FLOAT64) {
            double *tv = (double *)v;
            double *qv = NULL;
            if (g_qspec.mode != QR_NONE) {
                qv = malloc(n * sizeof *qv);
                qr_quant_f64((const double *)v, qv, n, g_qspec);
                tv = qv;
            }
            one64("decimal", dec64_w, tv, n);
            one64("gorilla64", xor64_encode, tv, n);
            one64("bytesplit", bss64_w, tv, n);
            one64("alp_rd64", alprd64_encode, tv, n);
            one64("bitdelta64", delta_bp64_encode, tv, n);
            one64("dict64", dict64_w, tv, n);
            free(qv);
        }
        free(v);
        return 0;
    }
    double *d = malloc(N * sizeof *d);
    int64_t *iv = malloc(N * sizeof *iv);
    uint32_t *u = malloc(N * sizeof *u);
    printf("%-24s %-8s %8s %8s %8s   %s\n", "dataset", "type", "bits/val", "ratio", "dec M/s", "codec (most granules)");
    for (int k = 0; k < DS_KINDS; k++) {
        ds_state st;
        ds_init(&st, (ds_kind)k, 7, 1700000000000);
        int64_t ts;
        for (size_t i = 0; i < N; i++)
            ds_next_f64(&st, &ts, &d[i]);
        char name[64];
        snprintf(name, sizeof name, "%s", ds_info[k].name);
        measure(name, TSDB_FLOAT64, d, N);
    }
    uint64_t r = 1;
    double flow = 0, liters = 0;
    for (size_t i = 0; i < N; i++) { /* a totalizer in whole liters, 1 Hz at ~245 m3/h */
        r = ds_mix(r);
        flow = 245 + 5 * sin((double)i / 3600) + (double)(r % 100) / 100;
        liters += flow / 3.6;
        iv[i] = (int64_t)liters;
    }
    measure("totalizer, liters", TSDB_INT64, iv, N);
    for (size_t i = 0; i < N; i++) { /* packets per second */
        r = ds_mix(r);
        iv[i] = 50000 + (int64_t)(r % 20000);
    }
    measure("rate, random 50k-70k", TSDB_INT64, iv, N);
    for (size_t i = 0; i < N; i++) /* an event id */
        iv[i] = 9000000000000 + (int64_t)i * 3;
    measure("sequence", TSDB_INT64, iv, N);
    for (size_t i = 0; i < N; i++) { /* a door: changes a few times an hour */
        r = ds_mix(r);
        u[i] = i ? (r % 1200 == 0 ? !u[i - 1] : u[i - 1]) : 0;
    }
    measure("door, 1 Hz", TSDB_BOOL, u, N);
    for (size_t i = 0; i < N; i++) {
        r = ds_mix(r);
        u[i] = r & 1;
    }
    measure("coin flips", TSDB_BOOL, u, N);
    for (size_t i = 0; i < N; i++) { /* a machine mode of 5: changes every few minutes */
        r = ds_mix(r);
        u[i] = i ? (r % 300 == 0 ? 1 + (uint32_t)(r >> 32) % 5 : u[i - 1]) : 1;
    }
    measure("machine mode", TSDB_STATE, u, N);
    free(d);
    free(iv);
    free(u);
    return 0;
}
