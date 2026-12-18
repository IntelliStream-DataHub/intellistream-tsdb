/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Every block decoder on arbitrary bytes. Granule payloads are hashed only
 * with verify_checksums, so a damaged or crafted part hands its bytes straight
 * to these: they must not read or write out of bounds, whatever the bytes.
 *
 * Input: byte 0 picks the decoder (the block dispatchers by type, or one
 * transform directly), bytes 1-2 the row count, the rest is the block. Like a
 * mapped part, the block is followed by BLK_SLACK readable bytes.
 *
 * With CODEC_EXACT_OUT (fuzz_codecx.c) the output buffer is exactly n values of the decoder's width, so a decoder
 * that writes past n is caught; fuzz_codec.c hands every decoder MAX_GRANULE_ROWS x 8 bytes, which tolerates that.
 */
#include "fuzz.h"
#include "internal.h"

static codec_ctx *cc;
static uint8_t *buf;
static void *out;

int LLVMFuzzerInitialize(int *argc, char ***argv)
{
    (void)argc, (void)argv;
    cc = codec_new();
    out = malloc(MAX_GRANULE_ROWS * 8);
    return cc && out ? 0 : -1;
}

enum { NSEL = 32 };

#ifdef CODEC_EXACT_OUT
/* the bytes per output value of each selector */
static size_t width(int sel)
{
    static const unsigned char w[NSEL] = {8, 0, 0, 0, 0, 0, 8, 4, 4, 4, 4, 4, 4, 8, 8, 4,
                                          4, 4, 4, 8, 8, 8, 4, 8, 8, 4, 8, 8, 4, 8, 4, 8};
    return sel >= 1 && sel <= 5 ? type_width(sel - 1) : w[sel];
}
#endif

/* The _sorted timestamp decoders (granule_decode's) against the plain ones: the same values, and TSDB_ERR_CORRUPT
 * exactly when those values do not strictly increase. */
static int ts_sorted(int sel, const uint8_t *p, size_t len, size_t n, int rc)
{
    int64_t *a = out, *b = malloc(n * sizeof *b);
    if (!b)
        return rc;
    int rs = sel == 0 ? block_decode_ts_sorted(cc, p, len, n, b) : sel == 6 ? dd_decode_sorted(p, len, n, b)
             : sel == 13                                          ? ts_grid_decode_sorted(p, len, n, b)
             : sel == 14                                          ? ts_delta_decode_sorted(p, len, n, b)
                                                                  : ts_for_bp_decode_sorted(p, len, n, b);
    bool inc = true;
    for (size_t i = 1; rc == 0 && i < n; i++)
        inc &= a[i] > a[i - 1];
    if (rc != 0 ? rs != rc : rs != (inc ? 0 : TSDB_ERR_CORRUPT) || (rs == 0 && memcmp(a, b, n * sizeof *b)))
        abort();
    free(b);
    return rc;
}

static int decode(int sel, const uint8_t *p, size_t len, size_t n)
{
    switch (sel) {
    case 0: case 6: case 13: case 14: case 29: {
        int rc = sel == 0 ? block_decode_ts(cc, p, len, n, out) : sel == 6 ? dd_decode(p, len, n, out)
                 : sel == 13                                       ? ts_grid_decode(p, len, n, out)
                 : sel == 14                                       ? ts_delta_decode(p, len, n, out)
                                                                   : ts_for_bp_decode(p, len, n, out);
        return ts_sorted(sel, p, len, n, rc);
    }
    case 1: case 2: case 3: case 4: case 5: return block_decode_vals(cc, sel - 1, p, len, n, out);
    case 7: return gorilla_decode(p, len, n, out);
    case 8: return chimp_decode(p, len, n, out);
    case 9: return chimp128_decode(p, len, n, out);
    case 10: return patas_decode(p, len, n, out);
    case 11: return delta32_decode(p, len, n, out);
    case 12: return bytesplit_decode(p, len, n, out);
    case 15: return decimal_bp_decode(p, len, n, out);
    case 16: return alp_decode(p, len, n, out);
    case 17: return alprd_decode(p, len, n, out);
    case 18: return decimal_decode(p, len, n, out);
    case 19: return int_bp_decode(p, len, n, out);
    case 20: return f64_decimal_decode(p, len, n, out);
    case 21: return xor64_decode(p, len, n, out);
    case 22: return delta_bp32_decode(p, len, n, out);
    case 23: return delta_bp64_decode(p, len, n, out);
    case 24: return alprd64_decode(p, len, n, out);
    case 25: return dict_decode(p, len, n, 4, out);
    case 26: return dict_decode(p, len, n, 8, out);
    case 27: return int_for_decode(p, len, n, out);
    case 28: return bool_pack_decode(p, len, n, out);
    case 30: return quant_step_decode_f32(p, len, n, out);
    default: return quant_step_decode_f64(p, len, n, out);
    }
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size)
{
    if (!cc)
        LLVMFuzzerInitialize(NULL, NULL);
    if (size < 3)
        return 0;
    int sel = data[0] % NSEL;
    size_t n = 1 + (size_t)(data[1] | data[2] << 8) % MAX_GRANULE_ROWS;
    size_t len = size - 3;
    free(buf);
    buf = malloc(len + BLK_SLACK);
    memcpy(buf, data + 3, len);
    memset(buf + len, 0xa5, BLK_SLACK);
#ifdef CODEC_EXACT_OUT
    free(out);
    out = malloc(n * width(sel));
    if (!out)
        return 0;
#endif
    decode(sel, buf, len, n);
    return 0;
}

/* ------------------------------------------------------------- seeds */

static void seed(const char *dir, int sel, size_t n, const uint8_t *blk, size_t len)
{
    uint8_t *b = malloc(len + 3);
    b[0] = (uint8_t)sel;
    b[1] = (uint8_t)((n - 1) & 0xff);
    b[2] = (uint8_t)((n - 1) >> 8);
    memcpy(b + 3, blk, len);
    char name[64];
    static int k;
    snprintf(name, sizeof name, "seed-%02d-%03d", sel, k++);
    fuzz_put(dir, name, b, len + 3);
    free(b);
}

/* the raw decoder for a block kind of a type, or -1 */
static int raw_sel(int kind, int type)
{
    bool f64 = type == TSDB_FLOAT64;
    switch (kind) {
    case BLK_DD: return 6;
    case BLK_GORILLA: return 7;
    case BLK_DECIMAL: return 18;
    case BLK_CHIMP: return 8;
    case BLK_DELTA32: return 11;
    case BLK_BYTESPLIT: return 12;
    case BLK_TS_DELTA: return 14;
    case BLK_TS_GRID: return 13;
    case BLK_ALPRD: return f64 ? 24 : 17;
    case BLK_DELTA_BP: return f64 ? 23 : 22;
    case BLK_DECIMAL_BP: return 15;
    case BLK_F64_DECIMAL: return 20;
    case BLK_XOR64: return 21;
    case BLK_INT: return 19;
    case BLK_DICT: return f64 ? 26 : 25;
    case BLK_F32_WIDE: return 1 + TSDB_FLOAT32; /* a float32 block inside */
    case BLK_INT_FOR: return 27;
    case BLK_BOOL_PACK: return 28;
    case BLK_TS_FOR_BP: return 29;
    case BLK_QUANT_STEP: return f64 ? 31 : 30;
    default: return -1;
    }
}

static void seed_block(const char *dir, int sel, size_t n, const uint8_t *blk, size_t len)
{
    seed(dir, sel, n, blk, len);
    int kind;
    const uint8_t *p;
    size_t plen;
    int type = sel - 1; /* the block dispatchers by type */
    if (block_open(cc, blk, len, n, &kind, &p, &plen) == 0 && raw_sel(kind, type) >= 0)
        seed(dir, raw_sel(kind, type), n, p, plen);
}

void fuzz_seeds(const char *dir)
{
    enum { N = 200 };
    int64_t ts[N];
    float f[N];
    double d[N];
    int64_t iv[N];
    uint32_t st[N];
    uint8_t *blk = malloc(block_bound(N) + BLK_SLACK);
    uint64_t r = 1;
    for (int shape = 0; shape < 5; shape++) {
        for (int i = 0; i < N; i++) {
            r = r * 6364136223846793005ull + 1442695040888963407ull;
            int jitter = (int)(r >> 60);
            ts[i] = 1700000000000 + (int64_t)i * (shape == 2 ? 997 : 1000) + (shape == 1 ? jitter : 0);
            double x = shape == 0 ? 20 + i * 0.1 : shape == 1 ? (double)(r >> 40) / 1e3 : (double)(r >> 11) / 1e15;
            if (shape == 3) /* converted units, unrounded: packed bit deltas */
                x = 14.503773773 * (1.5 + 0.001 * (double)(i % 37) + 0.0001 * (double)(r >> 61));
            if (shape == 4) /* the same, of few distinct values: a dictionary at merge effort */
                x = 14.503773773 * (1.5 + 0.001 * (double)(i % 23));
            d[i] = shape == 0 ? (double)(int64_t)(x * 10) / 10 : x;
            f[i] = (float)d[i];
            iv[i] = shape == 0 ? 1000 + i : shape == 1 ? (int64_t)(r >> 45) : (int64_t)r;
            st[i] = shape == 0 ? (uint32_t)(i / 50 & 1) : (uint32_t)(r >> 62);
        }
        /* the transforms AUTO may pass over on these values, directly */
        seed(dir, 22, N, blk, delta_bp32_encode((const uint32_t *)f, N, blk));
        seed(dir, 23, N, blk, delta_bp64_encode((const uint64_t *)d, N, blk));
        seed(dir, 24, N, blk, alprd64_encode((const uint64_t *)d, N, blk));
        seed(dir, 25, N, blk, dict_encode(f, N, 4, blk));
        seed(dir, 26, N, blk, dict_encode(d, N, 8, blk));
        for (int k = 0; k < 4; k++) {
            int lvl = k & 1;
            cc->effort = k >> 1 ? CODEC_MERGE : CODEC_FAST; /* the kinds of both efforts */
            size_t len = block_encode_ts(cc, lvl, ts, N, blk);
            seed_block(dir, 0, N, blk, len);
            for (int vc = 0; vc <= 2; vc++) {
                len = block_encode_f32(cc, lvl, vc, f, N, blk);
                seed_block(dir, 1 + TSDB_FLOAT32, N, blk, len);
            }
            len = block_encode_vals(cc, lvl, 0, TSDB_FLOAT64, d, N, blk);
            seed_block(dir, 1 + TSDB_FLOAT64, N, blk, len);
            len = block_encode_vals(cc, lvl, 0, TSDB_INT64, iv, N, blk);
            seed_block(dir, 1 + TSDB_INT64, N, blk, len);
            len = block_encode_vals(cc, lvl, 0, TSDB_BOOL, st, N, blk);
            seed_block(dir, 1 + TSDB_BOOL, N, blk, len);
            len = block_encode_vals(cc, lvl, 0, TSDB_STATE, st, N, blk);
            seed_block(dir, 1 + TSDB_STATE, N, blk, len);
        }
    }
    /* float64 series of float32 readings (BLK_F32_WIDE), with nulls, at both efforts and levels */
    for (int i = 0; i < N; i++) {
        float x = (float)(20 + (double)(i % 50) * 0.1);
        d[i] = x;
        if (i % 17 == 0)
            memcpy(&d[i], &(uint64_t){NULL_F64}, 8);
    }
    for (int k = 0; k < 4; k++) {
        cc->effort = k >> 1 ? CODEC_MERGE : CODEC_FAST;
        size_t len = block_encode_vals(cc, k & 1, 0, TSDB_FLOAT64, d, N, blk);
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, len);
    }
    /* fixed point of a few codes far apart, with exceptions (-0.0, NaN payloads, nulls, infinities): a dictionary
     * whose exceptions get ranks of their own (dict_encode_q), written by merges */
    static const uint32_t sp32[] = {0x80000000u, 0x7fc00001u, NULL_F32, 0x7f800000u, 0x00000001u};
    static const uint64_t sp64[] = {0x8000000000000000ull, 0x7ff8000000000001ull, NULL_F64, 0xfff0000000000000ull, 1};
    for (int i = 0; i < N; i++) {
        static const int codes[] = {0, 977, 4100, 12345, 30001, 45678, 59999};
        d[i] = 1.5 + 0.001 * codes[(i / 5) % 7];
        f[i] = (float)d[i];
        if (i % 23 == 5) {
            memcpy(&f[i], &sp32[i % 5], 4);
            memcpy(&d[i], &sp64[i % 5], 8);
        }
    }
    cc->effort = CODEC_MERGE;
    for (int lvl = 0; lvl <= 1; lvl++) {
        size_t len = block_encode_vals(cc, lvl, 0, TSDB_FLOAT32, f, N, blk);
        seed_block(dir, 1 + TSDB_FLOAT32, N, blk, len);
        len = block_encode_vals(cc, lvl, 0, TSDB_FLOAT64, d, N, blk);
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, len);
    }
    /* float32 readings that are no compact fixed point, in a float64 series: float64 kinds at insert */
    for (int i = 0; i < N; i++) {
        r = r * 6364136223846793005ull + 1442695040888963407ull;
        d[i] = (float)(20 + 0.1 * (double)(i * 37 % 300) + (r >> 62 ? 0 : 1e-3 * (double)(r >> 54)));
    }
    for (int k = 0; k < 4; k++) {
        cc->effort = k >> 1 ? CODEC_MERGE : CODEC_FAST;
        size_t len = block_encode_vals(cc, k & 1, 0, TSDB_FLOAT64, d, N, blk);
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, len);
    }
    /* BLK_INT_FOR (steady, PFOR outliers, 40-bit), BLK_BOOL_PACK (direct + RLE), BLK_TS_FOR_BP (grid + delta),
     * and dividing decimal/binary scales */
    iv[0] = 1000000;
    ts[0] = 1700000000000ll;
    for (int i = 0; i < N; i++) {
        r = r * 6364136223846793005ull + 1442695040888963407ull;
        if (i) {
            iv[i] = i == 77 ? 0 : i == 140 ? NULL_I64 : iv[i - 1] + 1000 + (int64_t)(r & 3);
            ts[i] = 1700000000000ll + (int64_t)i * 1000 + (int64_t)((r >> 48) % 401) - 200;
        }
        st[i] = (uint32_t)(r & 1);
        d[i] = (double)(100 + (i % 30)) * 1000.0;
        f[i] = (float)d[i];
    }
    seed(dir, 27, N, blk, int_for_encode(iv, N, blk));
    seed(dir, 28, N, blk, bool_pack_encode(st, N, blk));
    seed(dir, 29, N, blk, ts_for_bp_encode(ts, N, blk));
    for (int lvl = 0; lvl <= 1; lvl++) {
        seed_block(dir, 0, N, blk, block_encode_ts(cc, lvl, ts, N, blk));
        seed_block(dir, 1 + TSDB_INT64, N, blk, block_encode_vals(cc, lvl, 0, TSDB_INT64, iv, N, blk));
        seed_block(dir, 1 + TSDB_BOOL, N, blk, block_encode_vals(cc, lvl, 0, TSDB_BOOL, st, N, blk));
        seed_block(dir, 1 + TSDB_FLOAT32, N, blk, block_encode_vals(cc, lvl, 0, TSDB_FLOAT32, f, N, blk));
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, block_encode_vals(cc, lvl, 0, TSDB_FLOAT64, d, N, blk));
    }
    /* RLE bool/state + delta-mode ts_for_bp + 40-bit int_for */
    ts[0] = 1700000000000ll;
    iv[0] = 0;
    for (int i = 0; i < N; i++) {
        r = r * 6364136223846793005ull + 1442695040888963407ull;
        st[i] = (uint32_t)(1 + (i / 60));
        if (i) {
            ts[i] = ts[i - 1] + 100 + (int64_t)((r >> 20) % 50000);
            iv[i] = iv[i - 1] + (int64_t)(r & ((1ull << 40) - 1));
        }
    }
    seed(dir, 27, N, blk, int_for_encode(iv, N, blk));
    seed(dir, 28, N, blk, bool_pack_encode(st, N, blk));
    seed(dir, 29, N, blk, ts_for_bp_encode(ts, N, blk));
    /* BLK_F64_DECIMAL with F64_FOR (steady counter + spike + exception) */
    for (int i = 0; i < N; i++) {
        r = r * 6364136223846793005ull + 1442695040888963407ull;
        if (i == 99) {
            uint64_t nf = NULL_F64;
            memcpy(&d[i], &nf, 8);
        } else if (i == 150) {
            d[i] = 99999.9;
        } else {
            d[i] = (double)(100000 + i * 999 + (int)((r >> 60) & 3)) / 10.0;
        }
    }
    seed(dir, 20, N, blk, f64_decimal_encode(d, N, blk));
    for (int lvl = 0; lvl <= 1; lvl++)
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, block_encode_vals(cc, lvl, 0, TSDB_FLOAT64, d, N, blk));
    /* BLK_QUANT_STEP: delta-1 and constant-slope RLE with exceptions, f32 and f64 */
    for (int i = 0; i < N; i++) {
        d[i] = (i < 100 ? (double)(10 + i * 2) : (double)(210 - (i - 100))) * 0.37;
        f[i] = (float)d[i];
    }
    memcpy(&d[7], &(uint64_t){NULL_F64}, 8);
    memcpy(&f[7], &(uint32_t){NULL_F32}, 4);
    seed(dir, 30, N, blk, quant_step_encode_f32(f, N, 0.37, blk));
    seed(dir, 31, N, blk, quant_step_encode_f64(d, N, 0.37, blk));
    cc->lossy_hint_e = 0.37 / 2.0;
    for (int lvl = 0; lvl <= 1; lvl++) {
        seed_block(dir, 1 + TSDB_FLOAT32, N, blk, block_encode_vals(cc, lvl, 0, TSDB_FLOAT32, f, N, blk));
        seed_block(dir, 1 + TSDB_FLOAT64, N, blk, block_encode_vals(cc, lvl, 0, TSDB_FLOAT64, d, N, blk));
    }
    cc->lossy_hint_e = 0.0;
    free(blk);
}
