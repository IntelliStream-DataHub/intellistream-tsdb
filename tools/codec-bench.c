/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Float32 codec comparison: size and speed per 8192-value granule, the unit
 * tsdb stores. Every result is checked to round-trip bit for bit.
 *
 *   codec-bench [--quantize STEP | --mantissa M] [--merge]
 *   codec-bench --file F [--quantize STEP | --mantissa M] [--merge]
 *                               F holds raw float32 values (little-endian), one series in time order;
 *                               prints one line per setting (codec alone, + ZSTD(1)): codec=bits per value
 */
#include "../src/internal.h"
#include "common.h"
#include "datasets.h"
#include "quant_ref.h"

#include <math.h>

#define GR 8192
static size_t NGR = 128;
static size_t N = GR * 128;

/* ---- datasets: the sensor streams of datasets.h ---- */
static void gen(int kind, float *v)
{
    ds_state st;
    ds_init(&st, (ds_kind)kind, 3, 1704067200000);
    for (size_t i = 0; i < N; i++) {
        int64_t t;
        ds_next(&st, &t, &v[i]);
    }
}
#define NDS DS_KINDS

/* ---- codecs (transform only; zstd is layered on in main) ---- */
static size_t raw_enc(const float *in, size_t n, uint8_t *o) { memcpy(o, in, n * 4); return n * 4; }
static int raw_dec(const uint8_t *in, size_t len, size_t n, float *o) { memcpy(o, in, n * 4); return len == n * 4 ? 0 : -1; }

static size_t bss_enc(const float *in, size_t n, uint8_t *o)
{
    const uint8_t *b = (const uint8_t *)in;
    for (size_t i = 0; i < n; i++)
        for (int k = 0; k < 4; k++)
            o[k * n + i] = b[4 * i + k];
    return n * 4;
}
static int bss_dec(const uint8_t *in, size_t len, size_t n, float *o)
{
    uint8_t *b = (uint8_t *)o;
    for (size_t i = 0; i < n; i++)
        for (int k = 0; k < 4; k++)
            b[4 * i + k] = in[k * n + i];
    return len == n * 4 ? 0 : -1;
}

static size_t delta_enc(const float *in, size_t n, uint8_t *o)
{
    const uint32_t *u = (const uint32_t *)in;
    uint32_t prev = 0;
    for (size_t i = 0; i < n; i++) {
        uint32_t d = u[i] - prev;
        prev = u[i];
        memcpy(o + 4 * i, &d, 4);
    }
    return n * 4;
}
static int delta_dec(const uint8_t *in, size_t len, size_t n, float *o)
{
    uint32_t *u = (uint32_t *)o, prev = 0;
    for (size_t i = 0; i < n; i++) {
        prev += load32(in + 4 * i);
        u[i] = prev;
    }
    return len == n * 4 ? 0 : -1;
}

#define XOR_WRAP(name)                                                                                  \
    static size_t name##_e(const float *in, size_t n, uint8_t *o) { return name##_encode((const uint32_t *)in, n, o); } \
    static int name##_d(const uint8_t *in, size_t len, size_t n, float *o) { return name##_decode(in, len, n, (uint32_t *)o); }
XOR_WRAP(gorilla)
XOR_WRAP(chimp)
XOR_WRAP(chimp128)
XOR_WRAP(patas)

static size_t alp_e(const float *in, size_t n, uint8_t *o) { return alp_encode(in, n, o); }
static int alp_d(const uint8_t *in, size_t len, size_t n, float *o) { return alp_decode(in, len, n, o); }
static size_t alprd_e(const float *in, size_t n, uint8_t *o) { return alprd_encode((const uint32_t *)in, n, o); }
static int alprd_d(const uint8_t *in, size_t len, size_t n, float *o) { return alprd_decode(in, len, n, (uint32_t *)o); }
/* the paper's scheme: ALP where it applies, ALP_rd otherwise (1 tag byte) */
static size_t alpx_e(const float *in, size_t n, uint8_t *o)
{
    size_t r = alp_encode(in, n, o + 1);
    o[0] = r != 0;
    return 1 + (r ? r : alprd_encode((const uint32_t *)in, n, o + 1));
}
static int alpx_d(const uint8_t *in, size_t len, size_t n, float *o)
{
    return in[0] ? alp_decode(in + 1, len - 1, n, o) : alprd_decode(in + 1, len - 1, n, (uint32_t *)o);
}

static size_t dbp_e(const float *in, size_t n, uint8_t *o) { return decimal_bp_encode(in, n, o); }
static int dbp_d(const uint8_t *in, size_t len, size_t n, float *o) { return decimal_bp_decode(in, len, n, o); }

static size_t dbd_e(const float *in, size_t n, uint8_t *o) { return delta_bp32_encode((const uint32_t *)in, n, o); }
static int dbd_d(const uint8_t *in, size_t len, size_t n, float *o) { return delta_bp32_decode(in, len, n, (uint32_t *)o); }

static size_t dec_e(const float *in, size_t n, uint8_t *o) { return decimal_encode(in, n, o); }
static int dec_d(const uint8_t *in, size_t len, size_t n, float *o) { return decimal_decode(in, len, n, o); }

/* tsdb's production AUTO block (includes its own ZSTD choice; see run()) */
static codec_ctx *auto_cc;
static int auto_level;
static size_t auto_e(const float *in, size_t n, uint8_t *o) { return block_encode_f32(auto_cc, auto_level, TSDB_VALUES_AUTO, in, n, o); }
static int auto_d(const uint8_t *in, size_t len, size_t n, float *o) { return block_decode_f32(auto_cc, in, len, n, o); }

typedef struct codec {
    const char *name;
    size_t (*enc)(const float *, size_t, uint8_t *);
    int (*dec)(const uint8_t *, size_t, size_t, float *);
} codec;

static const codec codecs[] = {
    {"raw", raw_enc, raw_dec},          {"bytesplit", bss_enc, bss_dec}, {"delta", delta_enc, delta_dec},
    {"gorilla", gorilla_e, gorilla_d},  {"chimp", chimp_e, chimp_d},     {"chimp128", chimp128_e, chimp128_d},
    {"patas", patas_e, patas_d},        {"alp", alp_e, alp_d},           {"alp_rd", alprd_e, alprd_d},
    {"alp|rd", alpx_e, alpx_d},         {"decimal", dec_e, dec_d},       {"dec-bp", dbp_e, dbp_d},
    {"bitdelta", dbd_e, dbd_d},         {"auto", auto_e, auto_d},
};
#define NC (sizeof codecs / sizeof *codecs)

typedef struct result {
    double bits;      /* per value; NAN if not applicable */
    double enc_mvs, dec_mvs;
    int top_kind;
    uint64_t dec_exc;
} result;

static result run(const codec *c, const float *v, int zlevel, ZSTD_CCtx *cc, ZSTD_DCtx *dc)
{
    bool self_zstd = c->enc == auto_e; /* the block encoder applies ZSTD itself */
    auto_level = zlevel;
    if (self_zstd)
        zlevel = 0;
    size_t cap = MAX(MAX(block_bound(GR), decimal_bp_bound(GR)), MAX(alp_bound(GR), alprd_bound(GR))) + 64;
    cap = MAX(cap, delta_bp32_bound(GR) + 64);
    uint8_t *inner = calloc(1, cap + BLK_SLACK), *z = calloc(1, ZSTD_compressBound(cap) + BLK_SLACK);
    uint8_t *inspect_tmp = self_zstd ? calloc(1, cap + BLK_SLACK) : NULL;
    uint8_t **blocks = calloc(NGR, sizeof *blocks);
    size_t *blen = calloc(NGR, sizeof *blen), *ilen = calloc(NGR, sizeof *ilen);
    float *out = malloc(GR * sizeof *out);
    result r = {0, 0, 0, 0, 0};
    size_t kinds[BLK_KIND_MASK + 1] = {0};
    size_t total = 0;
    double t0 = now_s();
    for (size_t g = 0; g < NGR; g++) {
        size_t m = MIN((size_t)GR, N - (size_t)g * GR);
        size_t n = c->enc(v + (size_t)g * GR, m, inner);
        if (!n) {
            r.bits = NAN;
            goto out;
        }
        ilen[g] = n;
        if (zlevel) {
            size_t zn = ZSTD_compressCCtx(cc, z, ZSTD_compressBound(n), inner, n, zlevel);
            blocks[g] = malloc(zn + BLK_SLACK);
            memcpy(blocks[g], z, zn);
            blen[g] = zn;
        } else {
            blocks[g] = malloc(n + BLK_SLACK);
            memcpy(blocks[g], inner, n);
            blen[g] = n;
        }
        total += blen[g];
    }
    double te = now_s() - t0;
    if (self_zstd) {
        for (size_t g = 0; g < NGR; g++) {
            qr_blk_info bi = qr_inspect_block(auto_cc->dctx, blocks[g], blen[g], inspect_tmp, cap);
            kinds[bi.kind]++;
            if (bi.is_decimal)
                r.dec_exc += bi.nexc;
        }
        int top = 0;
        for (int k = 0; k <= BLK_KIND_MASK; k++)
            if (kinds[k] > kinds[top])
                top = k;
        r.top_kind = top;
    }
    /* decode several rounds for stable timing */
    int rounds = 5;
    t0 = now_s();
    for (int k = 0; k < rounds; k++) {
        for (size_t g = 0; g < NGR; g++) {
            const uint8_t *src = blocks[g];
            size_t len = blen[g];
            if (zlevel) {
                ZSTD_decompressDCtx(dc, inner, cap, src, len);
                memset(inner + ilen[g], 0, BLK_SLACK);
                src = inner;
                len = ilen[g];
            }
            size_t m = MIN((size_t)GR, N - (size_t)g * GR);
            if (c->dec(src, len, m, out) != 0 || (k == 0 && memcmp(out, v + (size_t)g * GR, m * 4) != 0)) {
                fprintf(stderr, "ROUND TRIP FAILED: %s granule %zu\n", c->name, g);
                exit(1);
            }
        }
    }
    double td = (now_s() - t0) / rounds;
    r.bits = total * 8.0 / N;
    r.enc_mvs = N / te / 1e6;
    r.dec_mvs = N / td / 1e6;
out:
    for (size_t g = 0; g < NGR; g++)
        free(blocks[g]);
    free(blocks);
    free(blen);
    free(ilen);
    free(inner);
    free(inspect_tmp);
    free(z);
    free(out);
    return r;
}

static void fail_if_check_bad(const char *label, qr_check_stats st)
{
    if (st.bound_violations || st.idemp_violations || st.negzero_violations || st.special_violations ||
        st.scale_exceptions) {
        fprintf(stderr,
                "QUANT CHECK FAILED (%s): bound=%zu idemp=%zu negzero=%zu special=%zu scale_exc=%zu\n",
                label, st.bound_violations, st.idemp_violations, st.negzero_violations, st.special_violations,
                st.scale_exceptions);
        exit(1);
    }
}

int main(int argc, char **argv)
{
    const char *file = NULL;
    const char *q_arg = NULL, *m_arg = NULL;
    int effort = CODEC_FAST;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--file") && i + 1 < argc) {
            file = argv[++i];
        } else if (!strcmp(argv[i], "--quantize") && i + 1 < argc) {
            q_arg = argv[++i];
        } else if (!strcmp(argv[i], "--mantissa") && i + 1 < argc) {
            m_arg = argv[++i];
        } else if (!strcmp(argv[i], "--merge")) {
            effort = CODEC_MERGE;
        } else {
            fprintf(stderr, "usage: codec-bench [--file FLOAT32_FILE] [--quantize STEP | --mantissa M] [--merge]\n");
            return 2;
        }
    }
    if (q_arg && m_arg) {
        fprintf(stderr, "codec-bench: --quantize and --mantissa are mutually exclusive\n");
        return 2;
    }
    qr_spec qspec = {QR_NONE, 0};
    if (q_arg && !qr_parse_step(q_arg, TSDB_FLOAT32, &qspec)) {
        fprintf(stderr, "codec-bench: invalid float32 step '%s'\n", q_arg);
        return 2;
    }
    if (m_arg && !qr_parse_mantissa(m_arg, TSDB_FLOAT32, &qspec)) {
        fprintf(stderr, "codec-bench: invalid float32 mantissa '%s' (expected 1..22)\n", m_arg);
        return 2;
    }
    if (file) { /* raw little-endian float32 values: one line of bits/value */
        FILE *f = fopen(file, "rb");
        if (!f || fseek(f, 0, SEEK_END) || (N = (size_t)ftell(f) / 4) == 0) {
            fprintf(stderr, "%s: cannot read, or empty\n", file);
            return 1;
        }
        rewind(f);
        NGR = (N + GR - 1) / GR;
        float *fv = malloc(N * 4);
        if (!fv || fread(fv, 4, N, f) != N) {
            fprintf(stderr, "%s: short read\n", file);
            return 1;
        }
        fclose(f);
        float *qv = fv;
        qr_check_stats qst = {0};
        if (qspec.mode != QR_NONE) {
            qv = malloc(N * 4);
            qr_quant_f32(fv, qv, N, qspec);
            qst = qr_verify_f32(fv, qv, N, qspec);
            fail_if_check_bad(file, qst);
        }
        ZSTD_CCtx *zc = ZSTD_createCCtx();
        ZSTD_DCtx *zd = ZSTD_createDCtx();
        auto_cc = codec_new();
        auto_cc->effort = effort;
        result auto_z1 = {0};
        for (int z = 0; z < 2; z++) {
            const char *base = strrchr(file, '/');
            printf("%s zstd=%d", base ? base + 1 : file, z);
            for (size_t c = 0; c < NC; c++) {
                result r = run(&codecs[c], qv, z, zc, zd);
                printf(" %s=%.3f", codecs[c].name, r.bits);
                if (z == 1 && codecs[c].enc == auto_e)
                    auto_z1 = r;
            }
            printf("\n");
        }
        if (qspec.mode != QR_NONE) {
            char sbuf[64];
            const char *base = strrchr(file, '/');
            printf("lossy %s spec=%s auto=%.3f codec=%s dec_exc=%" PRIu64 " scale_exc=%zu max_err=%.6g max_rel=%.6g\n",
                   base ? base + 1 : file, qr_fmt(qspec, sbuf), auto_z1.bits, qr_kind_name(auto_z1.top_kind),
                   auto_z1.dec_exc, qst.scale_exceptions, qst.max_abs_err, qst.max_rel_err);
            free(qv);
        }
        codec_free(auto_cc);
        ZSTD_freeCCtx(zc);
        ZSTD_freeDCtx(zd);
        free(fv);
        return 0;
    }
    float *v = malloc(N * sizeof *v);
    float *qv = qspec.mode != QR_NONE ? malloc(N * sizeof *qv) : NULL;
    ZSTD_CCtx *cc = ZSTD_createCCtx();
    ZSTD_DCtx *dc = ZSTD_createDCtx();
    auto_cc = codec_new();
    auto_cc->effort = effort;
    static result res[NDS][NC][2];
    static qr_check_stats qstats[NDS];
    for (size_t d = 0; d < NDS; d++) {
        gen((int)d, v);
        const float *in = v;
        if (qspec.mode != QR_NONE) {
            qr_quant_f32(v, qv, N, qspec);
            qstats[d] = qr_verify_f32(v, qv, N, qspec);
            fail_if_check_bad(ds_info[d].name, qstats[d]);
            in = qv;
        }
        for (size_t c = 0; c < NC; c++)
            for (int z = 0; z < 2; z++)
                res[d][c][z] = run(&codecs[c], in, z, cc, dc);
    }
    for (int z = 0; z < 2; z++) {
        char sbuf[64];
        printf("\nbits per value, %s (float32 = 32 bits; granules of %d values%s%s)\n",
               z ? "codec + ZSTD(1)" : "codec alone", GR, qspec.mode != QR_NONE ? "; lossy " : "",
               qspec.mode != QR_NONE ? qr_fmt(qspec, sbuf) : "");
        printf("%-24s", "dataset");
        for (size_t c = 0; c < NC; c++)
            printf("%10s", codecs[c].name);
        printf("\n");
        for (size_t d = 0; d < NDS; d++) {
            printf("%-24s", ds_info[d].name);
            double best = INFINITY;
            for (size_t c = 0; c < NC; c++)
                if (!isnan(res[d][c][z].bits))
                    best = fmin(best, res[d][c][z].bits);
            for (size_t c = 0; c < NC; c++) {
                double b = res[d][c][z].bits;
                if (isnan(b))
                    printf("%10s", "n/a");
                else
                    printf("%9.2f%s", b, b == best ? "*" : " ");
            }
            printf("\n");
        }
    }
    if (qspec.mode != QR_NONE) {
        char sbuf[64];
        printf("\nlossy summary (spec=%s, auto + ZSTD(1)):\n", qr_fmt(qspec, sbuf));
        printf("%-20s %9s %-10s %8s %10s %12s %12s\n", "dataset", "bits/val", "codec", "dec_exc", "scale_exc",
               "max_err", "max_rel");
        for (size_t d = 0; d < NDS; d++) {
            result r = res[d][NC - 1][1];
            printf("%-20s %9.3f %-10s %8" PRIu64 " %10zu %12.6g %12.6g\n", ds_info[d].name, r.bits,
                   qr_kind_name(r.top_kind), r.dec_exc, qstats[d].scale_exceptions, qstats[d].max_abs_err,
                   qstats[d].max_rel_err);
        }
    }
    for (int z = 0; z < 2; z++) {
        printf("\nspeed, million values/s, 1 thread, median over datasets (%s)\n",
               z ? "codec + ZSTD(1)" : "codec alone");
        printf("%-24s", "");
        for (size_t c = 0; c < NC; c++)
            printf("%10s", codecs[c].name);
        printf("\n");
        for (int which = 0; which < 2; which++) {
            printf("%-24s", which ? "encode" : "decode");
            for (size_t c = 0; c < NC; c++) {
                double xs[NDS];
                int k = 0;
                for (size_t d = 0; d < NDS; d++)
                    if (!isnan(res[d][c][z].bits))
                        xs[k++] = which ? res[d][c][z].enc_mvs : res[d][c][z].dec_mvs;
                for (int i = 1; i < k; i++)
                    for (int j = i; j > 0 && xs[j - 1] > xs[j]; j--) {
                        double t = xs[j];
                        xs[j] = xs[j - 1];
                        xs[j - 1] = t;
                    }
                printf("%10.0f", k ? xs[k / 2] : 0.0);
            }
            printf("\n");
        }
    }
    codec_free(auto_cc);
    ZSTD_freeCCtx(cc);
    ZSTD_freeDCtx(dc);
    free(qv);
    free(v);
    return 0;
}
