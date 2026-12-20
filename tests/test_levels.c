/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Every CPU level gives the same bytes and the same numbers.
 *
 * A portable build compiles the codecs and value folds per x86-64 level
 * (src/levels.h) and picks the aggregation kernels at runtime (src/simd.c);
 * a part written on one CPU is read on another, and its granule statistics
 * answer queries. So at every level this CPU has, and with every aggregation
 * kernel up to it, this encodes the sensor datasets, the type-bench streams and
 * edge cases (NaN payloads, infinities, -0, denormals, nulls, int64 extremes,
 * odd lengths) with each codec and the block layer, decodes them, folds them
 * into aggregates, granule statistics and the packed granule index, and compares everything, byte for
 * byte, with the baseline. Decoded values must also equal the input.
 *
 * The baseline is also compared with tests/data/levels-golden.txt (committed digests), so a machine that has one
 * configuration still checks every output against what the other CPUs gave; a missing file fails. The bytes of
 * blocks compressed with ZSTD are compared there only where the zstd library is the version the file names
 * (golden_check: they are zstd's bytes as well as tsdb's).
 *
 * In a build without CPU levels (the default -march=native `make`) the codecs
 * exist once and only the aggregation kernels vary; the test still runs.
 *
 *   test_levels            (TSDB_CPU caps the levels it can reach; TSDB_LEVELS_GOLDEN_UPDATE=1 rewrites the digests)
 */
#include "internal.h"
#include "bitpack.h"
#if defined(__AVX2__) && !defined(BITPACK_AVX2)
#error "BITPACK_AVX2 must be enabled on all AVX2 builds (including AVX-512 / v4)"
#endif
#include "fpmode.h"
#include "../tools/datasets.h"
#include "hydraulic_psi.h"

#include <dirent.h>
#include <fenv.h>
#include "watchdog.h"
#include "require.h"
#include <float.h>
#include <stdio.h>
#include <stdlib.h>
#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#endif

#ifdef TSDB_EC
#include "ec/compat.h"
#include "ec/gf256.h"
#include "ec/rs.h"
#endif

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)

/* ---- what one configuration produced: a name and a hash per output ---- */
typedef struct rec {
    size_t n, cap;
    char (*name)[160];
    uint64_t *hash;
} rec;

static uint64_t fnv(const void *p, size_t len, uint64_t h)
{
    const uint8_t *b = p;
    for (size_t i = 0; i < len; i++)
        h = (h ^ b[i]) * 0x100000001b3ull;
    return h;
}

static void put(rec *r, const char *what, const char *cs, const void *p, size_t len)
{
    if (r->n == r->cap) {
        r->cap = r->cap ? 2 * r->cap : 4096;
        r->name = realloc(r->name, r->cap * sizeof *r->name);
        r->hash = realloc(r->hash, r->cap * sizeof *r->hash);
    }
    snprintf(r->name[r->n], sizeof r->name[0], "%.80s / %.70s", cs, what);
    r->hash[r->n++] = fnv(p, len, fnv(&len, sizeof len, 0xcbf29ce484222325ull));
}

/* The group of the outputs whose bytes depend on the zstd library as well as on tsdb's code: the blocks compressed at
 * a level above 0. Their compressed bytes are zstd's (1.5.5 and 1.5.7 compress some of these inputs differently), and
 * so is the transform AUTO picks at such a level, which it judges by the size of zstd's output (auto_pick,
 * sample_block_size). The format promises what such a block decodes to, not its bytes; the golden digests keep these
 * apart (golden_check). Within one run every configuration links the same zstd, so the levels still compare them. */
#define ZGROUP "zstd "

/* ---- the inputs ---- */
#define GR 8192
typedef struct input {
    char name[64];
    int type;
    size_t n;
    void *v;     /* n slots of type_width(type) */
    int64_t *ts; /* n sorted timestamps */
} input;

static input in[512];
static int nin;

static input *add(const char *name, int type, size_t n)
{
    if (nin == (int)(sizeof in / sizeof *in)) {
        fprintf(stderr, "test_levels: more than %zu inputs\n", sizeof in / sizeof *in);
        exit(1);
    }
    input *x = &in[nin++];
    snprintf(x->name, sizeof x->name, "%s", name);
    x->type = type;
    x->n = n;
    x->v = calloc(n ? n : 1, type_width(type));
    x->ts = calloc(n ? n : 1, sizeof *x->ts);
    for (size_t i = 0; i < n; i++)
        x->ts[i] = 1700000000000 + (int64_t)i * 1000;
    return x;
}

static uint64_t rnd = 42;
static uint64_t next(void) { return rnd = ds_mix(rnd + 0x9e3779b97f4a7c15ull); }

static void make_inputs(void)
{
    char name[64];
    /* the sensor streams of codec-bench and type-bench, as float32 and float64, with their timestamps */
    for (int k = 0; k < DS_KINDS; k++) {
        ds_state st;
        snprintf(name, sizeof name, "f32 %s", ds_info[k].name);
        input *x = add(name, TSDB_FLOAT32, GR);
        ds_init(&st, (ds_kind)k, 3, 1704067200000);
        for (size_t i = 0; i < GR; i++)
            ds_next(&st, &x->ts[i], (float *)x->v + i);
        snprintf(name, sizeof name, "f64 %s", ds_info[k].name);
        x = add(name, TSDB_FLOAT64, GR);
        ds_init(&st, (ds_kind)k, 7, 1700000000000);
        for (size_t i = 0; i < GR; i++)
            ds_next_f64(&st, &x->ts[i], (double *)x->v + i);
    }
    /* type-bench's integer, bool and state streams */
    input *x = add("int64 totalizer", TSDB_INT64, GR);
    double liters = 0;
    for (size_t i = 0; i < GR; i++) {
        liters += (245 + 5 * sin((double)i / 3600) + (double)(next() % 100) / 100) / 3.6;
        ((int64_t *)x->v)[i] = (int64_t)liters;
    }
    x = add("int64 random rate", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        ((int64_t *)x->v)[i] = 50000 + (int64_t)(next() % 20000);
    x = add("int64 sequence", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        ((int64_t *)x->v)[i] = 9000000000000 + (int64_t)i * 3;
    x = add("int64 extremes", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++) {
        static const int64_t e[] = {INT64_MAX, INT64_MIN + 1, 0, -1, 1, INT64_MAX - 1, INT64_MIN}; /* MIN: null */
        ((int64_t *)x->v)[i] = i % 3 ? e[next() % 7] : (int64_t)next();
    }
    x = add("int64 random bits", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        ((int64_t *)x->v)[i] = (int64_t)next();
    x = add("int64 nulls", TSDB_INT64, 1000);
    for (size_t i = 0; i < 1000; i++)
        ((int64_t *)x->v)[i] = next() % 4 ? NULL_I64 : (int64_t)(next() % 100) - 50;
    /* int64 kernels: lane sums in 32-bit halves and a sign count, squares in vectors only within int32 */
    static const size_t i64_n[] = {GR, 1000, 33, 32, 31, 17, 16, 15, 9, 8, 7, 1};
    for (size_t k = 0; k < sizeof i64_n / sizeof *i64_n; k++) {
        snprintf(name, sizeof name, "int64 int32 range with nulls, %zu", i64_n[k]);
        x = add(name, TSDB_INT64, i64_n[k]);
        for (size_t i = 0; i < x->n; i++) {
            static const int64_t e[] = {INT32_MIN, INT32_MAX, -1, 0, 1, INT32_MIN + 1};
            uint64_t r = next();
            ((int64_t *)x->v)[i] = r % 5 == 0 ? NULL_I64 : r % 5 == 1 ? e[(r >> 8) % 6] : (int32_t)(r >> 16);
        }
        snprintf(name, sizeof name, "int64 just past int32, %zu", i64_n[k]);
        x = add(name, TSDB_INT64, i64_n[k]);
        for (size_t i = 0; i < x->n; i++)
            ((int64_t *)x->v)[i] = i == x->n / 2 ? (int64_t)INT32_MAX + 2 : (int32_t)next();
        snprintf(name, sizeof name, "int64 just below int32, %zu", i64_n[k]); /* squares from all 64 bits */
        x = add(name, TSDB_INT64, i64_n[k]);
        for (size_t i = 0; i < x->n; i++)
            ((int64_t *)x->v)[i] = i == x->n / 2 ? (int64_t)INT32_MIN - 1 - (int64_t)(i & 1) : (int32_t)next();
        snprintf(name, sizeof name, "int64 most negative, %zu", i64_n[k]);
        x = add(name, TSDB_INT64, i64_n[k]);
        for (size_t i = 0; i < x->n; i++)
            ((int64_t *)x->v)[i] = next() % 9 ? INT64_MIN + 1 : NULL_I64;
        snprintf(name, sizeof name, "int64 most positive, %zu", i64_n[k]);
        x = add(name, TSDB_INT64, i64_n[k]);
        for (size_t i = 0; i < x->n; i++)
            ((int64_t *)x->v)[i] = INT64_MAX - (int64_t)(next() % 3);
    }
    /* TWA's cheap int64 conversion (SSE, AVX) takes [-2^51, 2^51): its edges early, one value past each end later */
    for (int k = 0; k < 2; k++) {
        x = add(k ? "int64 around -2^51" : "int64 around 2^51", TSDB_INT64, 1000);
        for (size_t i = 0; i < x->n; i++) {
            static const int64_t e[] = {-(INT64_C(1) << 51), (INT64_C(1) << 51) - 1, -(INT64_C(1) << 51) + 1,
                                        (INT64_C(1) << 51) - 2};
            uint64_t r = next();
            ((int64_t *)x->v)[i] = i == 300  ? (k ? -(INT64_C(1) << 51) - 1 : INT64_C(1) << 51)
                                   : i == 600 ? (k ? INT64_C(1) << 51 : -(INT64_C(1) << 51) - 1)
                                   : r % 7 == 0 ? NULL_I64
                                   : r % 7 == 1 ? e[(r >> 8) % 4]
                                                : (int64_t)(r >> 13) - (INT64_C(1) << 50);
        }
    }
    x = add("int64 only nulls", TSDB_INT64, 100);
    for (size_t i = 0; i < 100; i++)
        ((int64_t *)x->v)[i] = NULL_I64;
    x = add("bool door", TSDB_BOOL, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint32_t *)x->v)[i] = i ? (next() % 1200 == 0 ? !((uint32_t *)x->v)[i - 1] : ((uint32_t *)x->v)[i - 1]) : 0;
    x = add("bool coin with nulls", TSDB_BOOL, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint32_t *)x->v)[i] = (uint32_t)(next() % 3); /* 2 is null */
    x = add("state machine mode", TSDB_STATE, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint32_t *)x->v)[i] = i ? (next() % 300 == 0 ? 1 + (uint32_t)(next() % 5) : ((uint32_t *)x->v)[i - 1]) : 1;
    x = add("state with nulls", TSDB_STATE, 777);
    for (size_t i = 0; i < 777; i++)
        ((uint32_t *)x->v)[i] = (uint32_t)(next() % 7); /* 0 is null */
    /* bool and state kernels: nulls at every lane position, codes at the top of uint32 (squares near 2^64),
     * values a bool should not hold (a damaged block decodes to anything), runs of only nulls */
    for (size_t k = 0; k < sizeof i64_n / sizeof *i64_n; k++) {
        snprintf(name, sizeof name, "state near 2^32 with nulls, %zu", i64_n[k]);
        x = add(name, TSDB_STATE, i64_n[k]);
        for (size_t i = 0; i < x->n; i++) {
            uint64_t r = next();
            ((uint32_t *)x->v)[i] = r % 4 == 0 ? NULL_STATE : r % 4 == 1 ? UINT32_MAX - (uint32_t)(r >> 40) % 3
                                    : r % 4 == 2 ? 1 + (uint32_t)(r >> 40) % 3 : (uint32_t)(r >> 16);
        }
        snprintf(name, sizeof name, "bool odd values with nulls, %zu", i64_n[k]);
        x = add(name, TSDB_BOOL, i64_n[k]);
        for (size_t i = 0; i < x->n; i++) {
            static const uint32_t e[] = {0, 1, NULL_BOOL, 3, UINT32_MAX, 0x80000000u};
            uint64_t r = next();
            ((uint32_t *)x->v)[i] = r % 3 ? (uint32_t)(r >> 8) % 3 : e[(r >> 8) % 6];
        }
    }
    x = add("state only nulls", TSDB_STATE, 100);
    for (size_t i = 0; i < 100; i++)
        ((uint32_t *)x->v)[i] = NULL_STATE;
    x = add("bool only nulls", TSDB_BOOL, 99);
    for (size_t i = 0; i < 99; i++)
        ((uint32_t *)x->v)[i] = NULL_BOOL;

    /* float32 edge cases */
    static const uint32_t f32_special[] = {
        0x00000000, 0x80000000, 0x7f800000, 0xff800000, 0x7fc00000, 0xffc00000, 0x7f800001, 0x7fffffff,
        0x00000001, 0x807fffff, 0x00800000, 0x7f7fffff, 0xff7fffff, 0x3f800000, 0x4b800001, 0xcf000000,
    };
    static const size_t lens[] = {1, 2, 3, 15, 16, 17, 31, 33, 1000, 8191, GR};
    for (size_t l = 0; l < sizeof lens / sizeof *lens; l++) {
        size_t n = lens[l];
        snprintf(name, sizeof name, "f32 specials, %zu", n);
        x = add(name, TSDB_FLOAT32, n);
        for (size_t i = 0; i < n; i++) {
            uint32_t b = next() % 3 ? f32_special[next() % 16] : (uint32_t)(next() % 100000) * 0x3c23d70a / 100000;
            memcpy((uint32_t *)x->v + i, &b, 4);
        }
        snprintf(name, sizeof name, "f32 decimals with nulls, %zu", n);
        x = add(name, TSDB_FLOAT32, n);
        for (size_t i = 0; i < n; i++) {
            float f = (float)((int64_t)(next() % 200001) - 100000) / 100;
            uint32_t b;
            memcpy(&b, &f, 4);
            ((uint32_t *)x->v)[i] = next() % 5 ? b : NULL_F32;
        }
    }
    struct { const char *name; float a, step; } ramps[] = {
        {"f32 zeros", 0, 0},          {"f32 -0", -0.0f, 0},        {"f32 2^24 counter", 16777000, 1},
        {"f32 beyond 2^24", 3e7f, 3}, {"f32 tiny", 1e-40f, 1e-45f}, {"f32 huge", 3e38f, -1e34f},
        {"f32 0.1 steps", 0, 0.1f},   {"f32 -1e9 ramp", -1e9f, 12345.678f},
    };
    for (size_t r = 0; r < sizeof ramps / sizeof *ramps; r++) {
        x = add(ramps[r].name, TSDB_FLOAT32, GR);
        for (size_t i = 0; i < GR; i++)
            ((float *)x->v)[i] = ramps[r].a + (float)i * ramps[r].step;
    }
    x = add("f32 random bits", TSDB_FLOAT32, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint32_t *)x->v)[i] = (uint32_t)next();
    /* finite values of random sign and magnitude: their sum in double rounds, so it depends on the
     * order of the additions (the kernels must share one); lengths around the 32-lane groups too */
    static const size_t spread_n[] = {GR, 64, 31, 33, 47, 95, 1000};
    for (size_t k = 0; k < sizeof spread_n / sizeof *spread_n; k++) {
        snprintf(name, sizeof name, "f32 random exponents, %zu", spread_n[k]);
        x = add(name, TSDB_FLOAT32, spread_n[k]);
        for (size_t i = 0; i < x->n; i++) {
            uint64_t r = next();
            uint32_t exp = 127 - 40 + (uint32_t)(r % 81); /* 2^-40 .. 2^40 */
            ((uint32_t *)x->v)[i] = (uint32_t)(r >> 63) << 31 | exp << 23 | (uint32_t)(r >> 8 & 0x7fffff);
        }
    }
    /* the same with nulls, which the kernels mask to +0.0 in their lane (lane order kept): every position mod
     * 16 and 32, runs of nulls longer than a lane group, nothing but nulls; and float64 likewise */
    static const size_t null_n[] = {GR, 1000, 95, 64, 47, 33, 32, 31, 17, 16, 15, 1};
    for (size_t k = 0; k < sizeof null_n / sizeof *null_n; k++) {
        for (int t = 0; t < 2; t++) {
            snprintf(name, sizeof name, "%s random exponents with nulls, %zu", t ? "f64" : "f32", null_n[k]);
            x = add(name, t ? TSDB_FLOAT64 : TSDB_FLOAT32, null_n[k]);
            for (size_t i = 0; i < x->n; i++) {
                uint64_t r = next();
                bool null = r % 3 == 0 || (i / 40) % 5 == 4; /* scattered, and runs of 40 */
                if (t) {
                    uint64_t exp = 1023 - 60 + (r >> 8) % 121; /* 2^-60 .. 2^60 */
                    ((uint64_t *)x->v)[i] = null ? NULL_F64 : (r >> 63) << 63 | exp << 52 | (next() >> 12);
                } else {
                    uint32_t exp = 127 - 40 + (uint32_t)((r >> 8) % 81);
                    ((uint32_t *)x->v)[i] =
                        null ? NULL_F32 : (uint32_t)(r >> 63) << 31 | exp << 23 | (uint32_t)(r >> 20 & 0x7fffff);
                }
            }
        }
    }
    x = add("f32 only nulls", TSDB_FLOAT32, 100);
    for (size_t i = 0; i < 100; i++)
        ((uint32_t *)x->v)[i] = NULL_F32;
    x = add("f64 only nulls", TSDB_FLOAT64, 100);
    for (size_t i = 0; i < 100; i++)
        ((uint64_t *)x->v)[i] = NULL_F64;
    x = add("f32 NaN, inf and nulls", TSDB_FLOAT32, 200);
    for (size_t i = 0; i < 200; i++) {
        static const uint32_t sp[] = {0x7fc00000, 0xffc00001, 0x7f800000, 0xff800000, 0x80000000, 0, NULL_F32,
                                      0x3f800000};
        ((uint32_t *)x->v)[i] = sp[next() % 8];
    }
    x = add("f64 -0 and +0 with nulls", TSDB_FLOAT64, 100);
    for (size_t i = 0; i < 100; i++)
        ((uint64_t *)x->v)[i] = next() % 3 ? (next() & 1 ? 0x8000000000000000ull : 0) : NULL_F64;
    x = add("f32 -0 and +0", TSDB_FLOAT32, 100);
    for (size_t i = 0; i < 100; i++)
        ((float *)x->v)[i] = next() & 1 ? -0.0f : 0.0f;

    /* float64 edge cases */
    static const uint64_t f64_special[] = {
        0, 0x8000000000000000ull, 0x7ff0000000000000ull, 0xfff0000000000000ull, 0x7ff8000000000000ull,
        0xfff8000000000001ull, 0x7ff0000000000001ull, 1, 0x000fffffffffffffull, 0x7fefffffffffffffull,
        0x3ff0000000000000ull, 0x4340000000000001ull, 0xc3e0000000000000ull, 0x43e0000000000000ull,
        0x3fb999999999999aull, NULL_F64,
    };
    for (size_t l = 0; l < sizeof lens / sizeof *lens; l++) {
        size_t n = lens[l];
        snprintf(name, sizeof name, "f64 specials, %zu", n);
        x = add(name, TSDB_FLOAT64, n);
        for (size_t i = 0; i < n; i++)
            ((uint64_t *)x->v)[i] = f64_special[next() % 16];
        snprintf(name, sizeof name, "f64 decimals, %zu", n);
        x = add(name, TSDB_FLOAT64, n);
        for (size_t i = 0; i < n; i++) {
            double d = (double)((int64_t)(next() % 2000000001) - 1000000000) / 1000;
            memcpy((uint64_t *)x->v + i, &d, 8);
            if (next() % 7 == 0)
                ((uint64_t *)x->v)[i] = NULL_F64;
        }
    }
    /* float64 decimals at every scale, rebuilt either way (k / 10^e, k * 10^-e), with exceptions at random places:
     * the AVX2 encoder takes four values at a time and hands a group with an exception, or a value at or beyond
     * 2^51 scaled, to the one-at-a-time code; lengths around the group of four */
    {
        static const size_t flens[] = {4, 5, 6, 7, 8, 9, 13, 33, 1001};
        static const double odd[] = {-0.0, 0.5, -0.5, 1.5, 2.5, -2.5, 0.1 + 0.2, 1e300, -1e-300, 4.9e-324};
        for (int c = 0; c < 92; c++) {
            int e = c < 64 ? c / 4 : 1 + (c - 64) % 30; /* 10^0 .. 10^15, then 2^1 .. 2^30 */
            bool mul = c & 1;
            size_t n = flens[(size_t)c % (sizeof flens / sizeof *flens)];
            double sc, inv;
            if (c < 64) {
                sc = 1.0;
                for (int j = 0; j < e; j++)
                    sc *= 10;
                static const double invs[] = {1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7,
                                              1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15};
                inv = invs[e];
            } else {
                sc = (double)(1L << e);
                inv = 1.0 / sc;
            }
            snprintf(name, sizeof name, "f64 decimal scale %s%d %s, %zu", c < 64 ? "1e" : "2^", e, mul ? "mul" : "div", n);
            x = add(name, TSDB_FLOAT64, n);
            int64_t k = (int64_t)(next() % 100000) - 50000;
            for (size_t i = 0; i < n; i++) {
                k += (int64_t)(next() % 41) - 20;
                double d = mul ? (double)k * inv : (double)k / sc;
                switch (next() % (c % 3 == 0 ? 9 : 40)) { /* every third input is rich in exceptions */
                case 0: d = odd[next() % (sizeof odd / sizeof *odd)]; break;
                case 1: d = (double)((int64_t)(next() % 1000) - 500) / 7; break;
                case 2: memcpy(&d, &(uint64_t){NULL_F64}, 8); break;
                default: break;
                }
                memcpy((double *)x->v + i, &d, 8);
            }
        }
        /* counters near 2^51 and 2^52 as doubles (scale 1): the fast path ends at 2^51, the scalar one at 2^52 */
        static const double bases[] = {2251799813685248.0 - 6, 2251799813685248.0 - 2, 2251799813685248.0 - 1,
                                       2251799813685248.0,     4503599627370496.0 - 10, 4503599627370496.0 - 2,
                                       4503599627370496.0,     -2251799813685248.0 + 6, -2251799813685248.0,
                                       -4503599627370496.0 + 10};
        for (size_t b = 0; b < sizeof bases / sizeof *bases; b++)
            for (size_t n = 5; n <= 9; n += 4) {
                snprintf(name, sizeof name, "f64 integers near 2^51 and 2^52, %zu from %.0f", n, bases[b]);
                x = add(name, TSDB_FLOAT64, n);
                for (size_t i = 0; i < n; i++)
                    ((double *)x->v)[i] = bases[b] + (double)i * (b & 1 ? -1 : 1);
            }
    }

    struct { const char *name; double a, step; } ramps64[] = {
        {"f64 2^53 counter", 9007199254740000.0, 1}, {"f64 1e15 decimals", 1e15, 0.01},
        {"f64 1e300 ramp", 1e300, -1e296},            {"f64 0.1 steps", 0, 0.1},
    };
    for (size_t r = 0; r < sizeof ramps64 / sizeof *ramps64; r++) {
        x = add(ramps64[r].name, TSDB_FLOAT64, GR);
        for (size_t i = 0; i < GR; i++)
            ((double *)x->v)[i] = ramps64[r].a + (double)i * ramps64[r].step;
    }
    x = add("f64 random bits", TSDB_FLOAT64, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint64_t *)x->v)[i] = next();

    /* short runs: values.c's tiny path (a fixed tree, n <= 12) and the short-run kernels must give the kernels'
     * bits for every prefix of these (short_run): signed zeros, infinities, NaNs and nulls at every position (11
     * rotations of 11 specials: each special at each position), and random draws from them */
    static const uint64_t sp64[11] = {0, 0x8000000000000000ull, 0x7ff0000000000000ull, 0xfff0000000000000ull,
                                      0x7ff8000000000000ull, 0xfff8000000000001ull, NULL_F64, 0x3ff0000000000000ull,
                                      0xbff0000000000000ull, 0x7fefffffffffffffull, 0xffefffffffffffffull};
    static const uint32_t sp32[11] = {0, 0x80000000u, 0x7f800000u, 0xff800000u, 0x7fc00000u, 0xffc00001u,
                                      NULL_F32, 0x3f800000u, 0xbf800000u, 0x7f7fffffu, 0xff7fffffu};
    for (int t = 0; t < 2; t++)
        for (int r = 0; r < 15; r++) {
            snprintf(name, sizeof name, "%s short specials %d", t ? "f32" : "f64", r);
            x = add(name, t ? TSDB_FLOAT32 : TSDB_FLOAT64, 34);
            for (size_t i = 0; i < 34; i++) {
                /* 0-10: rotations; 11, 12: zeros of both signs and nulls; 13, 14: anything */
                size_t k = r < 11 ? (i + (size_t)r) % 11 : r < 13 ? next() % 3 == 2 ? 6 : next() % 2 : next() % 11;
                if (t)
                    ((uint32_t *)x->v)[i] = sp32[k];
                else
                    ((uint64_t *)x->v)[i] = sp64[k];
            }
        }

    /* ties of zeros: which lane min/max keep is the tree's priority order (the bit-reversed lane order); input t has
     * nulls in the first t lanes of that order, -0.0 in lane t of it and +0.0 elsewhere, so -0.0 must win both
     * min and max, and a tiny path that visits any two lanes out of order gets +0.0 for some t */
    static const int prio16[16] = {0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15};
    _Static_assert(SIMD_LANES_F64 == 16, "the order above is for 16 lanes");
    for (int t = 0; t < 16; t++) {
        snprintf(name, sizeof name, "f64 zero ties %d", t);
        x = add(name, TSDB_FLOAT64, 34);
        for (size_t i = 0; i < 34; i++)
            ((uint64_t *)x->v)[i] = 0;
        for (int k = 0; k < t; k++)
            ((uint64_t *)x->v)[prio16[k]] = NULL_F64;
        ((uint64_t *)x->v)[prio16[t]] = 0x8000000000000000ull;
    }
    /* float32 (simd_small_f32): a run of up to 16 uses lanes 0-15 of the 32, in the same order */
    for (int t = 0; t < 16; t++) {
        snprintf(name, sizeof name, "f32 zero ties %d", t);
        x = add(name, TSDB_FLOAT32, 34);
        for (size_t i = 0; i < 34; i++)
            ((uint32_t *)x->v)[i] = 0;
        for (int k = 0; k < t; k++)
            ((uint32_t *)x->v)[prio16[k]] = NULL_F32;
        ((uint32_t *)x->v)[prio16[t]] = 0x80000000u;
    }

    /* few distinct values, where merges (CODEC_MERGE) pick the dictionary: real pressures at 0.001 bar from a
     * coarse ADC (fixed point), the same in psi (unrounded), edge values cycling, and one past the cap */
    for (int t = 0; t < 2; t++) {
        bool f32 = t == 0;
        x = add(f32 ? "f32 PS3 bar" : "f64 PS3 bar", f32 ? TSDB_FLOAT32 : TSDB_FLOAT64, HYD_N);
        for (size_t i = 0; i < HYD_N; i++) {
            double v = hyd_ps3[i] / 1000.0;
            if (f32)
                ((float *)x->v)[i] = (float)v;
            else
                ((double *)x->v)[i] = v;
        }
        x = add(f32 ? "f32 PS3 psi" : "f64 PS3 psi", f32 ? TSDB_FLOAT32 : TSDB_FLOAT64, HYD_N);
        for (size_t i = 0; i < HYD_N; i++) {
            double v = hyd_ps3[i] / 1000.0 * 14.503773773;
            if (f32)
                ((float *)x->v)[i] = (float)v;
            else
                ((double *)x->v)[i] = v;
        }
        x = add(f32 ? "f32 edge values cycling" : "f64 edge values cycling", f32 ? TSDB_FLOAT32 : TSDB_FLOAT64, GR);
        for (size_t i = 0; i < GR; i++) {
            static const uint64_t e64[] = {0x8000000000000000ull, 0x7ff8000000000001ull, 0xfff0000000000000ull,
                                           0x7ff0000000000000ull, 1, 0x3ff0000000000000ull, 0x7ff4000000000000ull};
            static const uint32_t e32[] = {0x80000000u, 0x7fc00001u, 0xff800000u, 0x7f800000u, 1, 0x3f800000u,
                                           0x7fa00000u};
            size_t j = (i / 7 + next() % 3) % 7;
            if (f32)
                ((uint32_t *)x->v)[i] = e32[j];
            else
                ((uint64_t *)x->v)[i] = e64[j];
        }
        x = add(f32 ? "f32 2049 distinct" : "f64 2049 distinct", f32 ? TSDB_FLOAT32 : TSDB_FLOAT64, 65536);
        for (size_t i = 0; i < 65536; i++) {
            double v = (double)(i < 2049 ? i : next() % 2049) * 0.37 + 1e-7;
            if (f32)
                ((float *)x->v)[i] = (float)v;
            else
                ((double *)x->v)[i] = v;
        }
    }

    /* float64 series fed float32 readings (BLK_F32_WIDE): the sensor streams widened, with the specials that
     * survive the float32 round trip, and with one value that does not, late in the block */
    for (int k = 0; k < DS_KINDS; k++) {
        ds_state st;
        snprintf(name, sizeof name, "f64 widened %s", ds_info[k].name);
        x = add(name, TSDB_FLOAT64, GR);
        ds_init(&st, (ds_kind)k, 5, 1704067200000);
        for (size_t i = 0; i < GR; i++) {
            float f;
            ds_next(&st, &x->ts[i], &f);
            ((double *)x->v)[i] = f;
        }
    }
    static const uint64_t wide_sp[] = {NULL_F64, 0x8000000000000000ull, 0x7ff0000000000000ull, 0xfff0000000000000ull,
                                       0x7ff8000000000000ull, 0xfff8000000000000ull, 0x36a0000000000000ull,
                                       0x47efffffe0000000ull /* FLT_MAX */, 0x3fb99999a0000000ull /* 0.1f */};
    for (int t = 0; t < 2; t++) {
        x = add(t ? "f64 widened specials and a double" : "f64 widened specials", TSDB_FLOAT64, GR);
        for (size_t i = 0; i < GR; i++)
            ((uint64_t *)x->v)[i] = wide_sp[next() % 9];
        if (t)
            ((uint64_t *)x->v)[GR - 5] = 0x7ff8020020000000ull; /* the float32 null widened: not one */
    }

    /* timestamps: regular, jittered, random gaps, duplicates, negative, extremes */
    x = add("ts jitter", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        x->ts[i] = 1700000000000 + (int64_t)i * 1000 + (int64_t)(next() % 41) - 20;
    x = add("ts random gaps and duplicates", TSDB_INT64, GR);
    for (size_t i = 1; i < GR; i++)
        x->ts[i] = x->ts[i - 1] + (next() % 4 ? (int64_t)(next() % 100000) : 0);
    x = add("ts negative", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        x->ts[i] = -86400000000 + (int64_t)i * 10;
    x = add("ts extremes", TSDB_INT64, 5);
    int64_t te[] = {INT64_MIN + 1, -1, 0, 1, INT64_MAX};
    memcpy(x->ts, te, sizeof te);

    /* format-level codecs: BLK_INT_FOR (steady, PFOR outliers, 40-bit), BLK_TS_FOR_BP (+-200 ms),
     * BLK_BOOL_PACK (coin flips), and dividing decimal/binary scales (f32 and f64) */
    x = add("int64 steady +1000", TSDB_INT64, GR);
    ((int64_t *)x->v)[0] = 1000000;
    for (size_t i = 1; i < GR; i++)
        ((int64_t *)x->v)[i] = ((int64_t *)x->v)[i - 1] + 998 + (int64_t)(next() % 5);
    x = add("int64 counter resets nulls", TSDB_INT64, GR);
    ((int64_t *)x->v)[0] = 5000000;
    for (size_t i = 1; i < GR; i++) {
        int64_t prev = ((int64_t *)x->v)[i - 1];
        if (i % 500 == 123)
            ((int64_t *)x->v)[i] = 0;
        else if (i % 700 == 333)
            ((int64_t *)x->v)[i] = prev + 900000000ll;
        else if (i % 200 == 55)
            ((int64_t *)x->v)[i] = NULL_I64;
        else
            ((int64_t *)x->v)[i] = (prev == NULL_I64 ? 5000000 + (int64_t)i * 1000 : prev) + 1000 + (int64_t)(next() % 4);
    }
    x = add("int64 40-bit deltas", TSDB_INT64, GR);
    ((int64_t *)x->v)[0] = 0;
    for (size_t i = 1; i < GR; i++)
        ((int64_t *)x->v)[i] = ((int64_t *)x->v)[i - 1] + (int64_t)(next() & ((1ull << 40) - 1));
    x = add("bool coin flips", TSDB_BOOL, GR);
    for (size_t i = 0; i < GR; i++)
        ((uint32_t *)x->v)[i] = (uint32_t)(next() & 1);
    x = add("ts jitter 200ms", TSDB_INT64, GR);
    for (size_t i = 0; i < GR; i++)
        x->ts[i] = 1700000000000ll + (int64_t)i * 1000 + (int64_t)(next() % 401) - 200;
    x = add("f32 multiples of 1000", TSDB_FLOAT32, GR);
    {
        int64_t cur = 23;
        for (size_t i = 0; i < GR; i++) {
            cur += (int64_t)(next() % 7) - 3;
            float f = (float)((double)cur * 1000.0);
            memcpy((float *)x->v + i, &f, 4);
            if (i % 137 == 5)
                ((uint32_t *)x->v)[i] = NULL_F32;
        }
    }
    x = add("f64 multiples of 1000", TSDB_FLOAT64, GR);
    {
        int64_t cur = 23;
        for (size_t i = 0; i < GR; i++) {
            cur += (int64_t)(next() % 7) - 3;
            double d = (double)cur * 1000.0;
            memcpy((double *)x->v + i, &d, 8);
            if (i % 137 == 5)
                ((uint64_t *)x->v)[i] = NULL_F64;
        }
    }
    x = add("f32 multiples of 256", TSDB_FLOAT32, GR);
    {
        int64_t cur = 50;
        for (size_t i = 0; i < GR; i++) {
            cur += (int64_t)(next() % 5) - 2;
            ((float *)x->v)[i] = (float)((double)cur * 256.0);
        }
    }
    x = add("f64 multiples of 256", TSDB_FLOAT64, GR);
    {
        int64_t cur = 50;
        for (size_t i = 0; i < GR; i++) {
            cur += (int64_t)(next() % 5) - 2;
            ((double *)x->v)[i] = (double)cur * 256.0;
        }
    }
}

/* ---- one configuration: everything into r ---- */
typedef size_t (*enc_fn)(const void *, size_t, uint8_t *);
typedef int (*dec_fn)(const uint8_t *, size_t, size_t, void *);

static uint8_t *buf, *dec;
#define BUF(n) ((n) * 16 + 4096)

/* A run shorter than simd_short (simd_short_f64 for float64) takes values.c's tiny path (float64, n <= 12) or simd_small_*: it must give the
 * bits of the lane kernels of the level, which it skips, with and without the spread and the search for nulls,
 * from a new state, from states whose bounds and sum are zeros of either sign, and from one whose bounds are no
 * float32 values (the float32 kernels start their lanes at the bounds rounded to float: here zeros of either sign). */
static void short_run(const input *x, size_t m)
{
    for (int st = 0; st < 4; st++)
    for (int sp = 0; sp < 2; sp++)
        for (int hint = 0; hint < 2; hint++) {
            size_t nulls = 0;
            for (size_t i = 0; i < m; i++)
                nulls += x->type == TSDB_FLOAT32 ? ((const uint32_t *)x->v)[i] == NULL_F32
                                                 : ((const uint64_t *)x->v)[i] == NULL_F64;
            if (hint && nulls)
                continue; /* "no nulls" would be a lie */
            struct {
                agg_state a;
                agg_dev x;
            } a, b;
            memset(&a, 0, sizeof a);
            memset(&b, 0, sizeof b);
            agg_init(&a.a, x->type);
            agg_dev_init(&a.x);
            if (st) { /* a state with zeros of either sign as bounds and sum: which operand wins on ties */
                a.a.count = 3;
                a.a.sum = st == 1 ? -0.0 : 0.0;
                a.a.min = st == 1 ? 0.0 : -0.0;
                a.a.max = st == 1 ? -0.0 : 0.0;
                a.x.m2 = 1;
            }
            if (st == 3) {
                a.a.min = 1e-300;
                a.a.max = -1e-300;
            }
            b = a;
            agg_fold_hint(x->type, x->v, m, !hint, &a.a, sp ? &a.x : NULL);
            b.a.rows += m;
            if (x->type == TSDB_FLOAT32)
                simd_fold_f32(x->v, m, nulls, &b.a, sp ? &b.x : NULL);
            else
                simd_fold_f64(x->v, m, nulls, &b.a, sp ? &b.x : NULL);
            if (memcmp(&a, &b, sizeof a) != 0) {
                fprintf(stderr, "%s, %zu values%s%s, state %d: the short path differs from the kernel %s\n", x->name,
                        m, sp ? ", spread" : "", hint ? ", no nulls" : "", st, simd_name());
                failures++;
            }
        }
}

/* a transform codec alone: its bytes, and its decoding (which must give back the input) */
static void codec(rec *r, const input *x, const char *what, enc_fn enc, dec_fn dc, const void *v, size_t w)
{
    memset(buf, 0, BUF(x->n));
    size_t len = enc(v, x->n, buf);
    put(r, what, x->name, buf, len);
    if (!len) /* not applicable to these values */
        return;
    memset(dec, 0xa5, x->n * w);
    int rc = dc(buf, len, x->n, dec);
    put(r, what, x->name, dec, x->n * w);
    if (rc != 0 || memcmp(dec, v, x->n * w) != 0) {
        fprintf(stderr, "%s / %s: does not round-trip\n", x->name, what);
        failures++;
    }
}

static size_t dict32_encode(const void *v, size_t n, uint8_t *out) { return dict_encode(v, n, 4, out); }
static int dict32_decode(const uint8_t *in, size_t len, size_t n, void *out) { return dict_decode(in, len, n, 4, out); }
static size_t dict64_encode(const void *v, size_t n, uint8_t *out) { return dict_encode(v, n, 8, out); }
static int dict64_decode(const uint8_t *in, size_t len, size_t n, void *out) { return dict_decode(in, len, n, 8, out); }
#define CODEC(name, src, w) codec(r, x, #name, (enc_fn)name##_encode, (dec_fn)name##_decode, src, w)

/* ---- the running sums of the bit-packed decoders, against plain sequential loops ----
 * decimal_bp and int_bp sum zigzag deltas four lanes at a time, relative to the vector's start, where the
 * widths and the starting value allow it (bitpack.h, zz_prefix32). Crafted blocks put every width and the
 * extremes of the widest deltas it takes (and the next width) at vectors of every length, from starting
 * values at and beyond 2^53, where a double stops being exact: the output must equal these references. */
static int ref_dbp_decode(const uint8_t *in, size_t len, size_t n, float *out)
{
    uint64_t k;
    memcpy(&k, in + 2, 8);
    static const double inv[] = {1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10};
    const double sc = in[0] <= 10 ? inv[in[0]] : 1.0 / (double)(1L << (in[0] - 10));
    const uint8_t *p = in + 14, *end = in + len;
    uint32_t z[1024];
    out[0] = (float)((double)(int64_t)k * sc);
    for (size_t v0 = 0; v0 + 1 < n; v0 += 1024) {
        size_t nv = MIN((size_t)1024, n - 1 - v0);
        int w = *p++;
        unpack(p, nv, w, z);
        p += packed_bytes(nv, w);
        for (size_t i = 0; i < nv; i++) {
            k += (uint64_t)((int64_t)(z[i] >> 1) ^ -(int64_t)(z[i] & 1));
            out[v0 + 1 + i] = (float)((double)(int64_t)k * sc);
        }
    }
    return p == end ? 0 : -1;
}

static int ref_ibp_decode(const uint8_t *in, size_t len, size_t n, int64_t *out)
{
    uint64_t k;
    memcpy(&k, in, 8);
    const uint8_t *p = in + 8, *end = in + len;
    uint32_t z[1024];
    out[0] = (int64_t)k;
    for (size_t v0 = 1; v0 < n; v0 += 1024) {
        size_t nv = MIN((size_t)1024, n - v0);
        int w = *p++;
        unpack(p, nv, w, z);
        p += packed_bytes(nv, w);
        for (size_t i = 0; i < nv; i++) {
            k += (uint64_t)((int64_t)(z[i] >> 1) ^ -(int64_t)(z[i] & 1));
            out[v0 + i] = (int64_t)k;
        }
    }
    return p == end ? 0 : -1;
}

static void crafted_sums(rec *r)
{
    static const size_t lens[] = {2, 3, 4, 5, 6, 7, 8, 9, 1024, 1025, 1026, 1027, 1028, 1029, 2049, 2050, 3075, 8192};
    const int64_t P53 = 9007199254740992ll;
    const int64_t firsts[] = {0, 1, -1, 123456789, P53 - 1, P53, P53 + 1, P53 + 3, -P53 + 1, -P53, -P53 - 1, -P53 - 3,
                              INT64_MAX, INT64_MIN, (int64_t)1 << 62};
    enum { NF = sizeof firsts / sizeof *firsts };
    uint64_t s = 99;
    uint32_t *z = malloc(1024 * sizeof *z);
    uint8_t *blk = malloc(14 + 9 * (1024 * 4 + 8) + BLK_SLACK);
    for (int c = 0; c < 600; c++) {
        size_t n = lens[c % (sizeof lens / sizeof *lens)];
        int64_t first = c % 4 == 3 ? (int64_t)(s = ds_mix(s + c)) : firsts[(c / 4) % NF];
        bool dbp = c & 1;
        size_t hdr = dbp ? 14 : 8;
        memset(blk, 0, 14);
        if (dbp) {
            blk[0] = (uint8_t)(c / 2 % 35);
            memcpy(blk + 2, &first, 8);
        } else {
            memcpy(blk, &first, 8);
        }
        uint8_t *o = blk + hdr;
        for (size_t v0 = 0; v0 + 1 < n; v0 += 1024) {
            size_t nv = MIN((size_t)1024, n - 1 - v0);
            s = ds_mix(s + v0 + 1);
            int mode = (int)(s % 5);
            /* widths around the widest the relative sums take, or any; deltas the most negative (odd zigzags),
             * the most positive (even), or random */
            int w = mode < 3 ? ZZ_PREFIX32_MAX_W - 1 + (int)(s >> 8) % 3 : (int)((s >> 8) % 33);
            uint32_t top = w == 32 ? UINT32_MAX : (uint32_t)((1ull << w) - 1);
            for (size_t i = 0; i < nv; i++) {
                s = ds_mix(s + i);
                z[i] = mode == 0 ? top : mode == 1 ? top & ~1u : (uint32_t)s & top;
            }
            *o++ = (uint8_t)w;
            pack(z, nv, w, o);
            o += packed_bytes(nv, w);
        }
        size_t len = (size_t)(o - blk);
        memset(o, 0x5a, BLK_SLACK);
        memset(dec, 0xa5, n * 8);
        memset(dec + n * 8, 0xa5, n * 8);
        int rc = dbp ? decimal_bp_decode(blk, len, n, (float *)dec) : int_bp_decode(blk, len, n, (int64_t *)dec);
        int rc2 = dbp ? ref_dbp_decode(blk, len, n, (float *)(dec + n * 8))
                      : ref_ibp_decode(blk, len, n, (int64_t *)(dec + n * 8));
        size_t w = dbp ? 4 : 8;
        char what[64];
        snprintf(what, sizeof what, "crafted %s %d", dbp ? "decimal_bp" : "int_bp", c);
        put(r, what, "running sums", dec, n * w);
        if (rc != 0 || rc2 != 0 || memcmp(dec, dec + n * 8, n * w) != 0) {
            fprintf(stderr, "%s (n %zu, first %lld): differs from the sequential sum\n", what, n, (long long)first);
            failures++;
        }
    }
    free(z);
    free(blk);
}

/* BLK_F64_DECIMAL blocks (nothing but the integers: no exceptions) whose integers lie anywhere in the int64 range, as
 * a damaged part's would, or as a counter at 2^51 and beyond does: the AVX2 conversion takes a block only when every
 * integer is below 2^51 in magnitude, and the rest must come out as the scalar conversion gives it. The reference
 * builds each double from the integers of ref_ibp_decode. */
static void crafted_f64_decimal(rec *r)
{
    static const size_t lens[] = {2, 3, 4, 5, 7, 8, 9, 33, 1025, 8192};
    const int64_t P51 = INT64_C(1) << 51;
    const int64_t firsts[] = {0, 1, -1, P51 - 1, P51, -P51, -P51 - 1, P51 + 1, P51 - 5000, -P51 + 5000, P51 - 2,
                              2 * P51, -2 * P51, 4 * P51 + 1, INT64_MAX, INT64_MIN, INT64_C(1) << 62};
    enum { NF = sizeof firsts / sizeof *firsts };
    static const double dec_inv[] = {1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7,
                                     1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15};
    uint64_t s = 4242;
    uint32_t *z = malloc(1024 * sizeof *z);
    uint8_t *blk = malloc(5 + 8 + 9 * (1024 * 4 + 8) + BLK_SLACK);
    for (int c = 0; c < 400; c++) {
        size_t n = lens[c % (sizeof lens / sizeof *lens)];
        int e = (c * 7) % 46;
        bool mul = (c >> 2) & 1;
        int64_t first = c % 5 == 4 ? (int64_t)(s = ds_mix(s + c)) : firsts[(c / 10) % NF];
        blk[0] = (uint8_t)(e | (mul ? 0x80 : 0));
        memset(blk + 1, 0, 4); /* nexc 0 */
        memcpy(blk + 5, &first, 8);
        uint8_t *o = blk + 13;
        for (size_t v0 = 1; v0 < n; v0 += 1024) {
            size_t nv = MIN((size_t)1024, n - v0);
            s = ds_mix(s + v0);
            int w = c % 3 == 0 ? (int)(s % 33) : (int)(s % 12); /* small steps keep a block near the edge */
            uint32_t mask = w == 32 ? UINT32_MAX : (uint32_t)((1ull << w) - 1);
            for (size_t i = 0; i < nv; i++)
                z[i] = (uint32_t)(s = ds_mix(s + i)) & mask;
            *o++ = (uint8_t)w;
            pack(z, nv, w, o);
            o += packed_bytes(nv, w);
        }
        size_t len = (size_t)(o - blk);
        memset(o, 0x5a, BLK_SLACK);
        memset(dec, 0xa5, n * 16);
        double *got = (double *)(void *)dec, *want = (double *)(void *)(dec + n * 8);
        int rc = f64_decimal_decode(blk, len, n, got);
        int rc2 = ref_ibp_decode(blk + 5, len - 5, n, (int64_t *)(void *)want);
        double sc = e < 16 ? 1 : (double)(1L << (e - 15));
        for (int j = 0; j < e && e < 16; j++)
            sc *= 10;
        double inv = e < 16 ? dec_inv[e] : 1.0 / (double)(1L << (e - 15));
        for (size_t i = 0; i < n; i++) {
            int64_t k;
            memcpy(&k, &want[i], 8);
            want[i] = mul ? (double)k * inv : (double)k / sc;
        }
        char what[64];
        snprintf(what, sizeof what, "crafted f64_decimal %d", c);
        put(r, what, "integers", got, n * 8);
        if (rc != 0 || rc2 != 0 || memcmp(got, want, n * 8) != 0) {
            fprintf(stderr, "%s (n %zu, first %lld, e %d%s): differs from the scalar conversion\n", what, n,
                    (long long)first, e, mul ? " mul" : "");
            failures++;
        }
    }
    free(z);
    free(blk);
}

/* ---- unpack, at every width ----
 * bitpack.h's AVX2 unpack takes eight values per step for widths 1 to 25 (v3, v4, and native builds without
 * AVX-512VBMI); the AVX-512VBMI kernel (zen4/zen5, and native builds with VBMI) takes sixteen values per step
 * via VPERMB up to the zero-overread n16 cutoff (handing the tail to AVX2) and eight values per step for widths
 * 26 to 31 (unpack_avx512_wide, <=6 bytes over-read). Blocks of int_bp with one vector of every width and of
 * lengths around the group of eight and the vector of 1024, whose unused bits and bytes past the end are ones,
 * decode at every level to what ref_ibp_decode (the test's own unpack) gives; and unpack itself, on a heap buffer
 * with no more bytes past the packed ones than its contract allows (16 - ceil(w / 2), at least 7, where the
 * vector loop runs; 7 otherwise): ASan sees a read beyond. */
static void crafted_unpack(rec *r)
{
    static const size_t lens[] = {2,  3,  4,  5,  6,  7,   8,   9,   10,  11,   12,   13,   14,   15,   16,  17,
                                  18, 19, 23, 24, 25, 31,  32,  33,  34,  39,   40,   41,   1023, 1024,  1025, 8192};
    uint64_t s = 777;
    uint32_t *z = malloc(1024 * sizeof *z);
    uint8_t *blk = malloc(8 + 9 * (1024 * 4 + 8) + BLK_SLACK);
    for (int w = 0; w <= 32; w++)
        for (size_t l = 0; l < sizeof lens / sizeof *lens; l++) {
            size_t n = lens[l];
            int64_t first = (int64_t)(s = ds_mix(s + 1));
            memcpy(blk, &first, 8);
            uint8_t *o = blk + 8;
            uint32_t top = w == 32 ? UINT32_MAX : (uint32_t)((1ull << w) - 1);
            for (size_t v0 = 1; v0 < n; v0 += 1024) {
                size_t nv = MIN((size_t)1024, n - v0);
                for (size_t i = 0; i < nv; i++) {
                    s = ds_mix(s + i);
                    z[i] = (uint32_t)s & top;
                    if (i % 5 == 0) /* extremes: all ones, all zeros */
                        z[i] = (i / 5) & 1 ? top : 0;
                }
                *o++ = (uint8_t)w;
                pack(z, nv, w, o);
                o += packed_bytes(nv, w);
            }
            size_t len = (size_t)(o - blk);
            memset(o, 0xff, BLK_SLACK); /* what the loads past the end see */
            memset(dec, 0xa5, n * 16);
            int rc = int_bp_decode(blk, len, n, (int64_t *)(void *)dec);
            int rc2 = ref_ibp_decode(blk, len, n, (int64_t *)(void *)(dec + n * 8));
            char what[64];
            snprintf(what, sizeof what, "crafted unpack w %d n %zu", w, n);
            put(r, what, "int_bp", dec, n * 8);
            if (rc != 0 || rc2 != 0 || memcmp(dec, dec + n * 8, n * 8) != 0) {
                fprintf(stderr, "%s: differs from the reference unpack\n", what);
                failures++;
            }
        }
    free(z);
    free(blk);

    /* unpack alone, against bits read one value at a time from a stream pack wrote */
    for (int w = 1; w <= 32; w++)
        for (size_t n = 1; n <= 70; n++) {
            uint32_t top = w == 32 ? UINT32_MAX : (uint32_t)((1ull << w) - 1), in[70], got[70];
            for (size_t i = 0; i < n; i++)
                in[i] = (uint32_t)(s = ds_mix(s + i)) & top;
            size_t pb = packed_bytes(n, w);
            size_t spare = n >= 8 && w <= 25 ? MAX((size_t)(16 - (w + 1) / 2), (size_t)7) : 7;
            uint8_t *buf = malloc(pb + 4 + spare), *exact = malloc(pb + spare);
            memset(buf, 0xff, pb + 4 + spare);
            pack(in, n, w, buf); /* pack may write up to 3 bytes of padding */
            memcpy(exact, buf, pb);
            memset(exact + pb, 0xff, spare);
            unpack(exact, n, w, got);
            if (memcmp(got, in, n * 4) != 0) {
                fprintf(stderr, "unpack w %d n %zu: wrong values\n", w, n);
                failures++;
            }
            free(buf);
            free(exact);
        }

    /* pack64 / unpack64 alone: exact write-pad (+7) and read-slack bounds at every width 1..64 and n = 1..70 */
    for (int w = 1; w <= 64; w++)
        for (size_t n = 1; n <= 70; n++) {
            uint64_t top = w == 64 ? ~0ull : ((1ull << (w & 63)) - 1), in64[70], got64[70];
            for (size_t i = 0; i < n; i++)
                in64[i] = (s = ds_mix(s + i)) & top;
            size_t pb = packed_bytes(n, w);
            size_t spare = n >= 8 && w <= 57 ? MAX((size_t)(((6 * w) >> 3) + 16 - w), (size_t)7) : 7;
            uint8_t *buf64 = malloc(pb + 7), *exact64 = malloc(pb + spare);
            memset(buf64, 0xff, pb + 7);
            pack64(in64, n, w, buf64); /* pack64 may write up to 7 bytes of padding */
            memcpy(exact64, buf64, pb);
            memset(exact64 + pb, 0xff, spare);
            unpack64(exact64, n, w, got64);
            if (memcmp(got64, in64, n * 8) != 0) {
                fprintf(stderr, "unpack64 w %d n %zu: wrong values\n", w, n);
                failures++;
            }
            free(buf64);
            free(exact64);
        }

    /* bytesplit_encode/decode, ts_grid, ts_delta, zz_prefix32/64 at every length 0..70 (around 16/32 SIMD tails) */
    for (size_t n = 0; n <= 70; n++) {
        uint32_t u32[70], g32[70], z32[70], z32_ref[70];
        uint64_t z64[70], z64_ref[70];
        int64_t ts[70], ts_out[70];
        uint8_t btmp[70 * 8 + 64];
        int64_t cur = 1700000000000ll;
        for (size_t i = 0; i < n; i++) {
            u32[i] = (uint32_t)(s = ds_mix(s + i));
            z32[i] = z32_ref[i] = u32[i];
            z64[i] = z64_ref[i] = (s = ds_mix(s + i));
            cur += 1000 + (int64_t)(s & 0x3ff);
            ts[i] = cur;
        }
        size_t bl = bytesplit_encode(u32, n, btmp);
        if (bl != 4 * n || bytesplit_decode(btmp, bl, n, g32) != 0 || (n && memcmp(u32, g32, n * 4) != 0)) {
            fprintf(stderr, "bytesplit n %zu: round-trip failed\n", n);
            failures++;
        }
        uint32_t acc32 = 0;
        for (size_t i = 0; i < n; i++) {
            acc32 += (z32_ref[i] >> 1) ^ (0u - (z32_ref[i] & 1));
            z32_ref[i] = acc32;
        }
        if (zz_prefix32(z32, n) != acc32 || (n && memcmp(z32, z32_ref, n * 4) != 0)) {
            fprintf(stderr, "zz_prefix32 n %zu: mismatch\n", n);
            failures++;
        }
        uint64_t acc64 = 0;
        for (size_t i = 0; i < n; i++) {
            acc64 += (z64_ref[i] >> 1) ^ (0ull - (z64_ref[i] & 1));
            z64_ref[i] = acc64;
        }
        if (zz_prefix64(z64, n) != acc64 || (n && memcmp(z64, z64_ref, n * 8) != 0)) {
            fprintf(stderr, "zz_prefix64 n %zu: mismatch\n", n);
            failures++;
        }
        if (n >= 2) {
            for (int wcase = 0; wcase < 4; wcase++) {
                int64_t step = wcase == 0 ? 10 : wcase == 1 ? 1000 : wcase == 2 ? 100000 : 10000000000ll;
                ts[0] = 1700000000000ll;
                for (size_t i = 1; i < n; i++)
                    ts[i] = ts[i - 1] + 1000 + ((i & 1) ? step : 0);
                size_t gl = ts_grid_encode(ts, n, btmp);
                if (!gl || ts_grid_decode(btmp, gl, n, ts_out) != 0 || memcmp(ts, ts_out, n * 8) != 0 ||
                    ts_grid_decode_sorted(btmp, gl, n, ts_out) != 0 || memcmp(ts, ts_out, n * 8) != 0) {
                    fprintf(stderr, "ts_grid n %zu wcase %d: round-trip failed\n", n, wcase);
                    failures++;
                }
                size_t dl = ts_delta_encode(ts, n, btmp);
                if (!dl || ts_delta_decode(btmp, dl, n, ts_out) != 0 || memcmp(ts, ts_out, n * 8) != 0 ||
                    ts_delta_decode_sorted(btmp, dl, n, ts_out) != 0 || memcmp(ts, ts_out, n * 8) != 0) {
                    fprintf(stderr, "ts_delta n %zu wcase %d: round-trip failed\n", n, wcase);
                    failures++;
                }
            }
        }
    }
}

/* The lengths of the prefixes folded and searched: every one up to SHORT_LENS (the short runs, the kernels' tails,
 * most of the sets' thresholds), the longer thresholds on both sides (check_thresholds), then all of it. */
#define SHORT_LENS 66
static const size_t long_lens[] = {127, 128, 255, 256, TWA_SEQ_MAX, TWA_SEQ_MAX + 1};
_Static_assert(TWA_SEQ_MAX > 256, "long_lens ascending");
static size_t next_len(size_t m, size_t n)
{
    if (m < SHORT_LENS)
        return m + 1;
    for (size_t i = 0; i < sizeof long_lens / sizeof *long_lens; i++)
        if (long_lens[i] > m && long_lens[i] < n)
            return long_lens[i];
    return m < n ? n : n + 1;
}

/* main's granule_twa: the segments one after another (twa.c below TWA_SEQ_MAX points), NaN canonical */
static void twa_ref(int type, const int64_t *ts, const void *v, size_t n, twa_sums *o)
{
    size_t w = type_width(type);
    uint64_t nul = type_null(type);
    double step = 0, lin = 0, vp = 0;
    uint64_t sms = 0, lms = 0, gap = 0;
    bool okp = false;
    for (size_t i = 0; i < n; i++) {
        uint64_t b = 0;
        memcpy(&b, (const uint8_t *)v + i * w, w);
        bool ok = w == 4 ? (uint32_t)b != (uint32_t)nul : b != nul;
        double x = 0;
        if (ok) {
            float f;
            double d;
            memcpy(&f, &b, 4);
            memcpy(&d, &b, 8);
            x = type == TSDB_FLOAT32 ? f : type == TSDB_FLOAT64 ? d : type == TSDB_INT64 ? (double)(int64_t)b
                                                                                         : (double)(uint32_t)b;
        }
        if (i) {
            uint64_t dt = (uint64_t)ts[i] - (uint64_t)ts[i - 1];
            gap = dt > gap ? dt : gap;
            if (okp && dt) {
                step += vp * (double)dt;
                sms += dt;
                if (ok) {
                    lin += (vp + x) * 0.5 * (double)dt;
                    lms += dt;
                }
            }
        }
        vp = x;
        okp = ok;
    }
    *o = (twa_sums){.step = canon_nan(step), .lin = canon_nan(lin), .sms = sms, .lms = lms, .gap = gap};
}

/* ---- the CPU's rounding mode ----
 * The decimal codecs keep an integer only when it rebuilds the value bit for bit, so their blocks and their decoded
 * values depend on how the CPU rounds (fpmode.h). A host application may have set FE_UPWARD, FE_DOWNWARD or
 * FE_TOWARDZERO: every float32 and float64 input must then encode to the very bytes it gives at FE_TONEAREST (AUTO,
 * as inserts and as merges write it), the block of the nearest encode must decode to the input under each mode, and
 * the caller's mode must be there again after the call, also where only the SSE control register was set (glibc's
 * fegetround reads the x87 word, which a program that sets MXCSR itself does not touch). */
static unsigned rc_bits(void)
{
#if defined(__SSE2__)
    return _mm_getcsr() & FP_RC_MASK;
#else
    return (unsigned)fegetround();
#endif
}

static void rounding_modes(codec_ctx *c)
{
    static const int modes[] = {FE_UPWARD, FE_DOWNWARD, FE_TOWARDZERO};
    static const char *const names[] = {"FE_UPWARD", "FE_DOWNWARD", "FE_TOWARDZERO"};
    size_t mx = 0;
    for (int k = 0; k < nin; k++)
        mx = MAX(mx, in[k].n);
    uint8_t *ref = malloc(BUF(mx) + BLK_SLACK);
    int shown = 0;
    for (int k = 0; k < nin; k++) {
        const input *x = &in[k];
        if (x->type != TSDB_FLOAT32 && x->type != TSDB_FLOAT64)
            continue;
        size_t w = type_width(x->type);
        for (int effort = 0; effort < 2; effort++) {
            c->effort = effort ? CODEC_MERGE : CODEC_FAST;
            fesetround(FE_TONEAREST);
            memset(ref, 0, BUF(x->n));
            size_t lenr = block_encode_vals(c, 0, 0, x->type, x->v, x->n, ref);
            CHECK(lenr > 0);
            for (int mi = 0; mi < 3; mi++) {
                const char *bad = NULL;
                fesetround(modes[mi]);
                unsigned want = rc_bits();
                memset(buf, 0, BUF(x->n));
                size_t len = block_encode_vals(c, 0, 0, x->type, x->v, x->n, buf);
                if (rc_bits() != want || fegetround() != modes[mi])
                    bad = "encode left another mode";
                if (!bad && x->type == TSDB_FLOAT32) { /* the float32 entry on its own, as codec-bench calls it */
                    memset(dec, 0, BUF(x->n) > x->n * 16 ? x->n * 16 : BUF(x->n));
                    size_t l32 = block_encode_f32(c, 0, TSDB_VALUES_AUTO, x->v, x->n, dec);
                    if (rc_bits() != want || fegetround() != modes[mi])
                        bad = "block_encode_f32 left another mode";
                    else if (l32 != len || memcmp(dec, buf, len) != 0)
                        bad = "block_encode_f32 differs from block_encode_vals";
                }
                fesetround(FE_TONEAREST);
                if (!bad && (len != lenr || memcmp(buf, ref, lenr) != 0))
                    bad = "encodes to other bytes than at FE_TONEAREST";
                fesetround(modes[mi]);
                memset(dec, 0xa5, x->n * w);
                int rc = block_decode_vals(c, x->type, ref, lenr, x->n, dec);
                if (!bad && (rc_bits() != want || fegetround() != modes[mi]))
                    bad = "decode left another mode";
                fesetround(FE_TONEAREST);
                if (!bad && (rc != 0 || memcmp(dec, x->v, x->n * w) != 0))
                    bad = "decodes to other values than were written";
                if (!bad && x->type == TSDB_FLOAT32) {
                    fesetround(modes[mi]);
                    memset(dec, 0xa5, x->n * w);
                    int r32 = block_decode_f32(c, ref, lenr, x->n, (float *)(void *)dec);
                    unsigned after = rc_bits();
                    fesetround(FE_TONEAREST);
                    if (after != want)
                        bad = "block_decode_f32 left another mode";
                    else if (r32 != 0 || memcmp(dec, x->v, x->n * w) != 0)
                        bad = "block_decode_f32 decodes to other values than were written";
                }
                if (bad) {
                    failures++;
                    if (shown++ < 8)
                        fprintf(stderr, "rounding mode %s, %s (effort %d): %s\n", names[mi], x->name, effort, bad);
                }
            }
        }
    }
    /* timestamps with ZSTD: the entropy estimates that pick the transform are double arithmetic */
    for (int k = 0; k < nin; k++) {
        const input *x = &in[k];
        fesetround(FE_TONEAREST);
        memset(ref, 0, BUF(x->n));
        size_t lenr = block_encode_ts(c, 3, x->ts, x->n, ref);
        CHECK(lenr > 0);
        for (int mi = 0; mi < 3; mi++) {
            const char *bad = NULL;
            fesetround(modes[mi]);
            unsigned want = rc_bits();
            memset(buf, 0, BUF(x->n));
            size_t len = block_encode_ts(c, 3, x->ts, x->n, buf);
            if (rc_bits() != want || fegetround() != modes[mi])
                bad = "block_encode_ts left another mode";
            fesetround(FE_TONEAREST);
            if (!bad && (len != lenr || memcmp(buf, ref, lenr) != 0))
                bad = "block_encode_ts encodes to other bytes than at FE_TONEAREST";
            if (bad) {
                failures++;
                if (shown++ < 8)
                    fprintf(stderr, "rounding mode %s, %s: %s\n", names[mi], x->name, bad);
            }
        }
    }
#if defined(__SSE2__)
    /* the mode set in MXCSR alone, not through fesetround: left as it was, flags raised by the arithmetic kept */
    for (int mi = 1; mi < 4; mi++) {
        unsigned csr = (_mm_getcsr() & ~FP_RC_MASK) | ((unsigned)mi << 13);
        _mm_setcsr(csr);
        for (int k = 0; k < nin; k += 7) {
            const input *x = &in[k];
            if (x->type != TSDB_FLOAT32 && x->type != TSDB_FLOAT64)
                continue;
            c->effort = CODEC_FAST;
            size_t len = block_encode_vals(c, 0, 0, x->type, x->v, x->n, buf);
            int rc = block_decode_vals(c, x->type, buf, len, x->n, dec);
            CHECK(rc == 0 && (_mm_getcsr() & FP_RC_MASK) == ((unsigned)mi << 13));
            CHECK(memcmp(dec, x->v, x->n * type_width(x->type)) == 0);
        }
        _mm_setcsr(_mm_getcsr() & ~FP_RC_MASK);
    }
#endif
    free(ref);
}

#ifdef TSDB_EC
/* the erasure codec (src/ec) at this level: the parity of fixed data (8+4, a length that leaves every vector kernel a
 * tail), and the data rebuilt from the loss of four shards, must be the same bytes at every level, and the kernel the
 * level picked must be one it may run (the exhaustive checks are tests/test_rs.c) */
static void ec_parity(rec *r)
{
    enum { K = 8, M = 4, LEN = 4096 + 77 };
    static uint8_t sh[K + M][LEN + 64], keep[K][LEN];
    uint8_t *p[K + M];
    bool present[K + M];
    uint64_t x = 0x9e3779b97f4a7c15ull;
    for (int i = 0; i < K + M; i++) {
        p[i] = sh[i] + 3 * (i & 1); /* some unaligned */
        for (int j = 0; j < LEN; j++) {
            x = x * 6364136223846793005ull + 1442695040888963407ull;
            p[i][j] = i < K ? (uint8_t)(x >> 56) : 0;
        }
        present[i] = true;
    }
    iso_rs *rs = iso_rs_new(K, M);
    iso_rs_encode(rs, p, LEN);
    char what[64];
    snprintf(what, sizeof what, "ec 8+4 parity");
    for (int i = K; i < K + M; i++)
        put(r, what, "ec", p[i], LEN);
    for (int i = 0; i < K; i++)
        memcpy(keep[i], p[i], LEN);
    for (int i = 0; i < M; i++) { /* lose one shard in each corner of the data, wipe it, decode */
        int gone = (i * 3) % K;
        present[gone] = false;
        memset(p[gone], 0xa5, LEN);
    }
    CHECK(iso_rs_decode(rs, p, present, LEN) == ISO_OK);
    for (int i = 0; i < K; i++)
        CHECK(memcmp(p[i], keep[i], LEN) == 0);
    snprintf(what, sizeof what, "ec 8+4 decode");
    for (int i = 0; i < K; i++)
        put(r, what, "ec", p[i], LEN);
    iso_rs_free(rs);
    const char *k = iso_gf256_impl();
    int lv = cpu_level();
    if (lv < CPU_V3)
        CHECK(!strcmp(k, "ssse3") || !strcmp(k, "scalar"));
    if (lv < CPU_V4)
        CHECK(strncmp(k, "avx512", 6) != 0 && strcmp(k, "gfni512") != 0);
}
#endif

static void run(rec *r, codec_ctx *c)
{
#ifdef TSDB_EC
    ec_parity(r);
#endif
    crafted_sums(r);
    crafted_f64_decimal(r);
    crafted_unpack(r);
    rounding_modes(c);
    for (int k = 0; k < nin; k++) {
        const input *x = &in[k];
        size_t w = type_width(x->type);
        char what[64];
        /* the block layer, as parts store values and timestamps, with and without ZSTD, as inserts and
         * merges write them; the bytes of a block with ZSTD are the zstd library's too (ZGROUP) */
        char zname[80];
        snprintf(zname, sizeof zname, ZGROUP "%.60s", x->name);
        for (int level = 0; level <= 3; level += 3) {
            const char *bname = level > 0 ? zname : x->name;
            int ncodecs = x->type == TSDB_FLOAT32 ? 3 : 1;
            for (int ve = 0; ve < 2 * ncodecs; ve++) {
                int vc = ve / 2;
                c->effort = ve % 2 ? CODEC_MERGE : CODEC_FAST;
                memset(buf, 0, BUF(x->n));
                size_t len = block_encode_vals(c, level, vc, x->type, x->v, x->n, buf);
                snprintf(what, sizeof what, "block zstd %d codec %d effort %d", level, vc, c->effort);
                put(r, what, bname, buf, len);
                CHECK(len > 0);
                memset(dec, 0xa5, x->n * w);
                CHECK(block_decode_vals(c, x->type, buf, len, x->n, dec) == 0);
                CHECK(memcmp(dec, x->v, x->n * w) == 0);
                put(r, what, x->name, dec, x->n * w);
            }
            memset(buf, 0, BUF(x->n));
            size_t len = block_encode_ts(c, level, x->ts, x->n, buf);
            snprintf(what, sizeof what, "ts block zstd %d", level);
            put(r, what, bname, buf, len);
            CHECK(block_decode_ts(c, buf, len, x->n, (int64_t *)dec) == 0);
            CHECK(memcmp(dec, x->ts, x->n * 8) == 0);
        }
        /* each transform on its own */
        CODEC(dd, x->ts, 8);
        CODEC(ts_grid, x->ts, 8);
        CODEC(ts_delta, x->ts, 8);
        CODEC(ts_for_bp, x->ts, 8);
        switch (x->type) {
        case TSDB_FLOAT32:
            CODEC(gorilla, x->v, 4);
            CODEC(chimp, x->v, 4);
            CODEC(chimp128, x->v, 4);
            CODEC(patas, x->v, 4);
            CODEC(delta32, x->v, 4);
            CODEC(bytesplit, x->v, 4);
            CODEC(alprd, x->v, 4);
            CODEC(decimal, x->v, 4);
            CODEC(decimal_bp, x->v, 4);
            CODEC(alp, x->v, 4);
            CODEC(delta_bp32, x->v, 4);
            CODEC(dict32, x->v, 4);
            break;
        case TSDB_FLOAT64:
            CODEC(f64_decimal, x->v, 8);
            CODEC(xor64, x->v, 8);
            CODEC(delta_bp64, x->v, 8);
            CODEC(alprd64, x->v, 8);
            CODEC(dict64, x->v, 8);
            break;
        case TSDB_INT64:
            CODEC(int_bp, x->v, 8);
            CODEC(int_for, x->v, 8);
            CODEC(dd, x->v, 8);
            break;
        case TSDB_BOOL:
        case TSDB_STATE:
            CODEC(bool_pack, x->v, 4);
            break;
        }
        /* aggregates: whole, every short prefix (the kernels' tails, the short runs), and the statistics parts
         * store */
        for (size_t m = 0; m <= x->n; m = next_len(m, x->n)) {
            struct {
                agg_state a;
                agg_dev x;
            } a; /* the state and its spread, compared together */
            memset(&a, 0, sizeof a);
            agg_init(&a.a, x->type);
            agg_dev_init(&a.x);
            agg_fold(x->type, x->v, m, &a.a, &a.x);
            snprintf(what, sizeof what, "agg_fold %zu", m);
            put(r, what, x->name, &a, sizeof a);
            memset(&a, 0, sizeof a); /* without the spread: another tail (sum_finish) */
            agg_init(&a.a, x->type);
            agg_fold(x->type, x->v, m, &a.a, NULL);
            snprintf(what, sizeof what, "agg_fold %zu without spread", m);
            put(r, what, x->name, &a, sizeof a);
            granule g;
            memset(&g, 0, sizeof g);
            granule_stats(x->type, x->v, m, &g);
            snprintf(what, sizeof what, "granule_stats %zu", m);
            put(r, what, x->name, &g, sizeof g);
            memset(&a, 0, sizeof a);
            agg_from_granule(x->type, &g, &a.a, &a.x);
            put(r, "agg_from_granule", x->name, &a, sizeof a);
            if ((x->type == TSDB_FLOAT32 && m < simd_short) || (x->type == TSDB_FLOAT64 && m < simd_short_f64))
                short_run(x, m);
            for (int sp = 0; m && g.nulls == 0 && sp < 2; sp++) { /* queries without and with the spread */
                memset(&a, 0, sizeof a);
                agg_init(&a.a, x->type);
                agg_dev_init(&a.x);
                agg_fold_hint(x->type, x->v, m, false, &a.a, sp ? &a.x : NULL);
                snprintf(what, sizeof what, "agg_fold_hint %zu%s", m, sp ? " spread" : "");
                put(r, what, x->name, &a, sizeof a);
            }
        }
        /* the packed granule index of the input's granules (of 64, 1000 and all rows), as a part writer makes
         * it from granule_stats and granule_twa: the bytes a part stores, identical at every level */
        for (int gk = 0; gk < 3 && x->n; gk++) {
            static const size_t grs[] = {64, 1000, GR};
            size_t gr = grs[gk], ng = (x->n + gr - 1) / gr;
            granule *gi = calloc(ng, sizeof *gi);
            uint64_t off = sizeof(part_header);
            for (size_t k = 0; k < ng; k++) {
                size_t a = k * gr, m = MIN(gr, x->n - a);
                granule_stats(x->type, (const uint8_t *)x->v + a * w, m, &gi[k]);
                granule_twa(x->type, x->ts + a, (const uint8_t *)x->v + a * w, m, &gi[k]);
                gi[k].series = (uint32_t)(k / 3);
                gi[k].count = (uint32_t)m;
                gi[k].ts_min = x->ts[a];
                gi[k].ts_max = x->ts[a + m - 1];
                gi[k].off = off;
                gi[k].ts_len = (uint32_t)(m / 2 + 9);
                gi[k].val_len = (uint32_t)(m + 17);
                gi[k].crc = (uint32_t)xxh64((const uint8_t *)x->v + a * w, m * w, 3);
                off += gi[k].ts_len + gi[k].val_len;
            }
            uint8_t *ix = NULL;
            size_t ilen = 0;
            CHECK(gix_encode(gi, ng, &ix, &ilen) == 0);
            snprintf(what, sizeof what, "granule index %zu", gr);
            put(r, what, x->name, ix, ilen);
            free(ix);
            free(gi);
        }
        /* summary granule index encoding (GT_SUMMARY, 0 payload bytes, exact end-row/lnn fields) */
        if ((x->type == TSDB_FLOAT32 || x->type == TSDB_FLOAT64 || x->type == TSDB_INT64) && x->n >= 2) {
            granule sg[2];
            memset(sg, 0, sizeof sg);
            granule_stats(x->type, x->v, x->n, &sg[0]);
            granule_twa(x->type, x->ts, x->v, x->n, &sg[0]);
            sg[0].series = 0;
            sg[0].count = (uint32_t)x->n;
            sg[0].ts_min = x->ts[0];
            sg[0].ts_max = x->ts[x->n - 1];
            sg[0].tw_flags |= GT_SUMMARY | GT_STRICT_TS;
            sg[0].sum_first_bits = w == 4 ? ((const uint32_t *)x->v)[0] : ((const uint64_t *)x->v)[0];
            sg[0].sum_last_bits = w == 4 ? ((const uint32_t *)x->v)[x->n - 1] : ((const uint64_t *)x->v)[x->n - 1];
            if ((sg[0].tw_flags & GT_LAST_NULL) && sg[0].nulls < sg[0].count) {
                sg[0].sum_lnn_delta = 1;
                sg[0].sum_lnn_bits = sg[0].sum_first_bits;
            }
            sg[1] = sg[0];
            sg[1].series = 1;
            sg[1].count = MAX_GRANULE_ROWS + 17;
            uint8_t *ix = NULL;
            size_t ilen = 0;
            CHECK(gix_encode(sg, 2, &ix, &ilen) == 0);
            put(r, "granule index summary", x->name, ix, ilen);
            free(ix);
        }
        /* TWA areas and LTTB picks (simd.c): gaps beyond 2^55 (dt rounds when converted), large time
         * offsets, every short prefix (the lanes' tails), equal areas (cy == ay: the area follows y alone) */
        /* Then a timeline across all of int64 (TSDB_TS_MIN is INT64_MIN): from near INT64_MIN, one jump of
         * 2^63 + 2^62 past 0, so dt and ts - t0 reach 2^63 and more and only an unsigned conversion is right. */
        int64_t *ts = malloc((x->n + 1) * sizeof *ts);
        uint64_t *sl = malloc((x->n + 1) * sizeof *sl);
        /* and one with every gap below 2^52, where the SSE and AVX TWA kernels keep their cheap conversion, and
         * one with gaps around 2^52 (2^52 - 1 early, so the shorter prefixes keep the cheap conversion) */
        static const char *const tl[] = {"", " wide", " narrow", " 2^52"};
        static const uint64_t edge[] = {(1ull << 52) - 1, 1ull << 52, (1ull << 52) + 1, (1ull << 53) - 1};
        for (int wide = 0; wide < 4; wide++) {
            uint64_t z = 0x9e3779b97f4a7c15u * (uint64_t)(x->n + 1);
            uint64_t t = wide == 1 ? (uint64_t)INT64_MIN + 10000 : wide == 3 ? 0 : 1ull << 62;
            for (size_t i = 0; i < x->n; i++) {
                z = z * 6364136223846793005u + 1442695040888963407u;
                uint64_t r = z >> 11;
                if (wide == 3)
                    t += i % 61 == 7 ? edge[i / 61 % 4] : r % 997;
                else if (wide == 2)
                    t += r % 997;
                else if (wide)
                    t += i == x->n / 2 ? (1ull << 63) + (1ull << 62) : 1 + r % 997;
                else
                    t += 1 + (r % 61 == 0 ? (r << 3) | (1ull << 55) | 1 : r % 997);
                ts[i] = (int64_t)t;
                sl[i] = w == 4 ? ((const uint32_t *)x->v)[i] : ((const uint64_t *)x->v)[i];
            }
            for (size_t m = 0; m <= x->n; m = next_len(m, x->n)) {
                granule g;
                memset(&g, 0, sizeof g);
                granule_twa(x->type, ts, x->v, m, &g);
                snprintf(what, sizeof what, "granule_twa %zu%s", m, tl[wide]);
                put(r, what, x->name, &g, sizeof g);
                if (!m)
                    continue;
                if (x->type != TSDB_STATE && m >= 2) {
                    /* the kernel at every length (the same bits in every set), though granule_twa takes it only
                     * beyond TWA_SEQ_MAX points: there granule_twa has its bits, below it the sequential loop's */
                    twa_sums o, q;
                    memset(&o, 0, sizeof o);
                    simd_twa(x->type, ts, x->v, m, &o);
                    snprintf(what, sizeof what, "simd_twa %zu%s", m, tl[wide]);
                    put(r, what, x->name, &o, sizeof o);
                    if (m <= TWA_SEQ_MAX)
                        twa_ref(x->type, ts, x->v, m, &q);
                    else
                        q = o;
                    uint32_t gap = q.gap > UINT32_MAX ? UINT32_MAX : (uint32_t)q.gap;
                    if (memcmp(&g.tw_step, &q.step, 8) || memcmp(&g.tw_lin, &q.lin, 8) ||
                        g.tw_step_ms != q.sms || g.tw_lin_ms != q.lms || g.tw_gap != gap) {
                        fprintf(stderr, "%s, %zu points%s: granule_twa differs from the %s %s\n", x->name, m,
                                tl[wide], m <= TWA_SEQ_MAX ? "sequential loop" : "kernel", simd_name());
                        failures++;
                    }
                }
                size_t k[2] = {
                    lttb_argmax(x->type, ts, sl, m, ts[0] - 5000, 0, 1.5, (double)(t - (uint64_t)ts[0]), -3),
                    lttb_argmax(x->type, ts, sl, m, ts[0], -7, 1, 1e6, 1)};
                snprintf(what, sizeof what, "lttb_argmax %zu%s", m, tl[wide]);
                put(r, what, x->name, k, sizeof k);
            }
        }
        free(ts);
        free(sl);
        snprintf(what, sizeof what, "xxh64");
        uint64_t h = xxh64(x->v, x->n * w, 7);
        put(r, what, x->name, &h, sizeof h);
    }
}

static bool same(const rec *a, const rec *b, const char *label)
{
    if (a->n != b->n) {
        fprintf(stderr, "%s: %zu outputs, baseline %zu\n", label, b->n, a->n);
        return false;
    }
    int bad = 0;
    for (size_t i = 0; i < a->n; i++)
        if (a->hash[i] != b->hash[i] && bad++ < 20)
            fprintf(stderr, "%s differs from the baseline: %s\n", label, b->name[i]);
    return bad == 0;
}

/* ---- golden digests: what every level must give, kept in the repository ----
 * The comparison above is among the levels this CPU has: on a machine with one configuration (an older CPU, a
 * build without levels) it compares nothing. The golden file holds, per input and kind of output, the number of
 * outputs and one hash over their hashes (a block's bytes, a decoded array, an aggregate); every run on every CPU
 * must reproduce it. It changes only with a codec or format change, deliberately: TSDB_LEVELS_GOLDEN_UPDATE=1
 * rewrites it (tests/data/levels-golden.txt), and the diff is the review. Found next to the executable (the
 * tarball's tests/) or at tests/data/ below the current directory (the source tree).
 *
 * The file has two parts. The first holds everything tsdb's code alone decides (every transform's bytes, the blocks
 * without ZSTD, decoded values, aggregates, statistics, the index, the erasure codec) and is compared on every
 * machine. The second, after the line "libzstd TAB VERSION", holds the ZGROUP outputs, which the zstd library
 * decides too (a block with ZSTD: zstd's bytes, and the transform AUTO picked by zstd's sizes); it is compared only
 * where the linked libzstd (ZSTD_versionString) is that version, and skipped with a line elsewhere: Ubuntu 24.04's
 * 1.5.5 compresses some inputs otherwise than the 1.5.7 the file was made with, and both are right, since what a
 * block promises is what it decodes to, which every run checks against the input. Lines starting with '#' are
 * comments. */
#define GOLDEN_NAME "levels-golden.txt"
#define GOLDEN_ZSTD "libzstd\t"

static void golden_group(const char *name, char *out, size_t cap)
{
    const char *sep = strstr(name, " / ");
    size_t n = sep ? (size_t)(sep - name) : strlen(name);
    snprintf(out, cap, "%.*s", (int)n, name);
}

static bool zstd_output(const char *name)
{
    return strncmp(name, ZGROUP, strlen(ZGROUP)) == 0;
}

/* One line per group of outputs in the order of first appearance: "group TAB count TAB hash"; the groups of one part
 * (zstd: the ZGROUP outputs, else the rest). The outputs of a group are consecutive once the other part's are left
 * out. */
static char *golden_text(const rec *r, bool zstd)
{
    size_t cap = 1 << 16, len = 0;
    char *t = malloc(cap);
    t[0] = 0;
    for (size_t i = 0; i < r->n;) {
        if (zstd_output(r->name[i]) != zstd) {
            i++;
            continue;
        }
        char g[160], g2[160];
        golden_group(r->name[i], g, sizeof g);
        uint64_t h = 0xcbf29ce484222325ull;
        size_t j = i, count = 0;
        for (; j < r->n; j++) {
            if (zstd_output(r->name[j]) != zstd)
                continue;
            golden_group(r->name[j], g2, sizeof g2);
            if (strcmp(g, g2) != 0)
                break;
            h = fnv(&r->hash[j], sizeof r->hash[j], h);
            count++;
        }
        if (len + 400 > cap)
            t = realloc(t, cap *= 2);
        len += (size_t)snprintf(t + len, cap - len, "%s\t%zu\t%016llx\n", g, count, (unsigned long long)h);
        i = j;
    }
    return t;
}

static char *read_all(const char *path)
{
    FILE *f = fopen(path, "rb");
    if (!f)
        return NULL;
    fseek(f, 0, SEEK_END);
    long n = ftell(f);
    rewind(f);
    char *b = malloc((size_t)n + 1);
    size_t got = fread(b, 1, (size_t)n, f);
    fclose(f);
    b[got] = 0;
    return b;
}

/* The next line of the file at *b that is not a comment, its length in *len (*b then at its start, *line its
 * number); false at the end of the file or at the libzstd line (*b left there). */
static bool golden_next(const char **b, size_t *len, int *line)
{
    for (;;) {
        if (!**b || strncmp(*b, GOLDEN_ZSTD, strlen(GOLDEN_ZSTD)) == 0)
            return false;
        const char *e = strchr(*b, '\n');
        *len = e ? (size_t)(e - *b) : strlen(*b);
        ++*line;
        if (**b != '#')
            return true;
        *b += *len + (e != NULL);
    }
}

/* Compares the lines of want with the file's lines at *b up to the libzstd line or the end; returns how many differ. */
static int golden_compare(const char *want, const char **b, int *line, const char *path, int *groups)
{
    int bad = 0;
    const char *a = want;
    for (;;) {
        size_t bl = 0;
        bool more = golden_next(b, &bl, line);
#ifndef TSDB_EC
        /* The committed file has the erasure codec's group, which a build without TSDB_EC cannot produce. */
        if (more && strncmp(*b, "ec\t", 3) == 0) {
            *b += bl + ((*b)[bl] == '\n');
            continue;
        }
#endif
        if (!more && !*a)
            return bad;
        const char *ae = strchr(a, '\n');
        size_t al = ae ? (size_t)(ae - a) : strlen(a);
        ++*groups;
        if (!more || !*a || al != bl || memcmp(a, *b, al) != 0) {
            if (bad++ < 20)
                fprintf(stderr, "golden %s, line %d:\n  produced %.*s\n  expected %.*s\n", path, *line, (int)al, a,
                        more ? (int)bl : 5, more ? *b : "(end)");
        }
        a += al + (ae != NULL);
        if (more)
            *b += bl + ((*b)[bl] == '\n');
    }
}

static void golden_check_texts(const char *want_text, const char *want_zstd, const char *argv0)
{
    char exe_path[PATH_MAX + 32] = "", src_path[] = "tests/data/" GOLDEN_NAME;
    const char *slash = strrchr(argv0, '/');
    if (slash)
        snprintf(exe_path, sizeof exe_path, "%.*s/%s", (int)(slash - argv0), argv0, GOLDEN_NAME);
    const char *upd = getenv("TSDB_LEVELS_GOLDEN_UPDATE");
    const char *zv = ZSTD_versionString();
#ifndef TSDB_EC
    /* Without the erasure codec there is no "ec" group to write: a rewrite here would drop the committed line. */
    if (upd && *upd && strcmp(upd, "0") != 0) {
        fprintf(stderr, "test_levels: TSDB_LEVELS_GOLDEN_UPDATE needs a build with TSDB_EC (the \"ec\" group)\n");
        failures++;
        return;
    }
#endif
    if (upd && *upd && strcmp(upd, "0") != 0) {
        FILE *f = fopen(src_path, "wb");
        if (!f ||
            fprintf(f, "# test_levels' golden digests (tests/test_levels.c, \"golden digests\"): group, outputs, hash.\n"
                       "# Written by TSDB_LEVELS_GOLDEN_UPDATE=1. The lines after \"libzstd\" depend on the zstd library\n"
                       "# as well and are compared only where the linked libzstd is that version.\n") < 0 ||
            fputs(want_text, f) < 0 || fprintf(f, GOLDEN_ZSTD "%s\n", zv) < 0 || fputs(want_zstd, f) < 0 ||
            fclose(f) != 0) {
            fprintf(stderr, "test_levels: cannot write %s (run from the source directory)\n", src_path);
            failures++;
        } else
            printf("golden digests written to %s (libzstd %s): review the diff\n", src_path, zv);
        return;
    }
    const char *path = src_path;
    char *have = read_all(path);
    if (!have && exe_path[0]) {
        path = exe_path;
        have = read_all(path);
    }
    if (!have) {
        fprintf(stderr, "test_levels: FAIL: no golden digests (looked for %s and %s)\n", src_path, exe_path);
        failures++;
        return;
    }
    int line = 0, groups = 0;
    const char *b = have;
    int bad = golden_compare(want_text, &b, &line, path, &groups);
    if (strncmp(b, GOLDEN_ZSTD, strlen(GOLDEN_ZSTD)) != 0) {
        fprintf(stderr, "test_levels: FAIL: %s has no \"libzstd\" line (the digests that depend on zstd)\n", path);
        failures++;
    } else {
        const char *v = b + strlen(GOLDEN_ZSTD), *e = strchr(v, '\n');
        size_t vl = e ? (size_t)(e - v) : strlen(v);
        line++;
        b = e ? e + 1 : v + vl;
        int zgroups = 0;
        if (vl == strlen(zv) && memcmp(v, zv, vl) == 0) {
            bad += golden_compare(want_zstd, &b, &line, path, &zgroups);
            printf("golden digests of the blocks with ZSTD: %d groups compared (libzstd %s)\n", zgroups, zv);
        } else
            printf("golden digests of the blocks with ZSTD: not compared, made with libzstd %.*s and this is %s (the "
                   "levels of this run compared them, and every block decoded to its input)\n", (int)vl, v, zv);
    }
    if (bad) {
        fprintf(stderr, "test_levels: FAIL: %d of the golden digests differ (a codec or kernel changed its bytes; if on "
                        "purpose, TSDB_LEVELS_GOLDEN_UPDATE=1 from the source directory)\n", bad);
        failures++;
    } else
        printf("golden digests (%s): %d groups, as committed\n", path, groups);
    free(have);
}

static void golden_check(const rec *base, const char *argv0)
{
    char *want_text = golden_text(base, false), *want_zstd = golden_text(base, true);
    golden_check_texts(want_text, want_zstd, argv0);
    free(want_text);
    free(want_zstd);
}

#ifdef TSDB_LEVELS
/* The dispatch itself: a level the CPU has must be used, and must call that level's compile. A broken
 * CPU check or table would otherwise ship baseline code everywhere with every comparison still equal. */
uint64_t xxh64_base(const void *data, size_t len, uint64_t seed);
#ifdef TSDB_HAVE_v3
uint64_t xxh64_v3(const void *data, size_t len, uint64_t seed);
#endif
#ifdef TSDB_HAVE_v4
uint64_t xxh64_v4(const void *data, size_t len, uint64_t seed);
#endif
#ifdef TSDB_HAVE_zen4
uint64_t xxh64_zen4(const void *data, size_t len, uint64_t seed);
#endif
#ifdef TSDB_HAVE_zen5
uint64_t xxh64_zen5(const void *data, size_t len, uint64_t seed);
#endif

static const void *level_fn(int level)
{
    switch (level) {
#ifdef TSDB_HAVE_v3
    case CPU_V3: return (const void *)xxh64_v3;
#endif
#ifdef TSDB_HAVE_v4
    case CPU_V4: return (const void *)xxh64_v4;
#endif
#ifdef TSDB_HAVE_zen4
    case CPU_ZEN4: return (const void *)xxh64_zen4;
#endif
#ifdef TSDB_HAVE_zen5
    case CPU_ZEN5: return (const void *)xxh64_zen5;
#endif
    default: return (const void *)xxh64_base;
    }
}

static void check_dispatch(void)
{
    int isa_hw = CPU_BASE, pick_hw = CPU_BASE;
    __builtin_cpu_init();
    if (__builtin_cpu_supports("avx2") && __builtin_cpu_supports("bmi") && __builtin_cpu_supports("bmi2") &&
        __builtin_cpu_supports("fma") && __builtin_cpu_supports("lzcnt") && __builtin_cpu_supports("movbe"))
        isa_hw = pick_hw = CPU_V3;
    if (isa_hw == CPU_V3 && __builtin_cpu_supports("avx512f") && __builtin_cpu_supports("avx512bw") &&
        __builtin_cpu_supports("avx512cd") && __builtin_cpu_supports("avx512dq") &&
        __builtin_cpu_supports("avx512vl")) {
        isa_hw = pick_hw = CPU_V4;
        /* Independent CPUID oracle (mirrors src/cpu.c without calling it):
         * any AVX-512VBMI CPU can execute zen4 and zen5 (isa_hw = CPU_ZEN5),
         * while production default selects zen4 on AMD Zen 4, zen5 on AMD Zen 5+, and v4 on Intel. */
        if (__builtin_cpu_supports("avx512vbmi")) {
            isa_hw = CPU_ZEN5;
            unsigned eax = 0, ebx = 0, ecx = 0, edx = 0;
            if (__get_cpuid(0, &eax, &ebx, &ecx, &edx) && eax >= 1 &&
                ebx == 0x68747541u && edx == 0x69746e65u && ecx == 0x444d4163u &&
                __get_cpuid(1, &eax, &ebx, &ecx, &edx)) {
                unsigned fam = (eax >> 8) & 0xfu;
                if (fam == 0xfu)
                    fam += (eax >> 20) & 0xffu;
                if (fam >= 0x1au)
                    pick_hw = CPU_ZEN5;
                else if (fam == 0x19u)
                    pick_hw = CPU_ZEN4;
            }
        }
    }
#ifndef TSDB_HAVE_zen5
    if (isa_hw == CPU_ZEN5)
        isa_hw = CPU_ZEN4;
    if (pick_hw == CPU_ZEN5)
        pick_hw = CPU_ZEN4;
#endif
#ifndef TSDB_HAVE_zen4
    if (isa_hw == CPU_ZEN4)
        isa_hw = CPU_V4;
    if (pick_hw == CPU_ZEN4)
        pick_hw = CPU_V4;
#endif
#ifndef TSDB_HAVE_v4
    if (isa_hw == CPU_V4)
        isa_hw = CPU_V3;
    if (pick_hw == CPU_V4)
        pick_hw = CPU_V3;
#endif
#ifndef TSDB_HAVE_v3
    isa_hw = pick_hw = CPU_BASE;
#endif
    const char *env = getenv("TSDB_CPU");
    if (!env || !*env) {
        printf("dispatch: this CPU has %s, the build uses up to %s (default %s)\n", cpu_level_name(isa_hw),
               cpu_level_name(cpu_level_max()), cpu_level_name(pick_hw));
        CHECK(cpu_level_max() == isa_hw);
        CHECK(cpu_level() == pick_hw);
    }
    for (int level = CPU_BASE; level <= cpu_level_max(); level++) {
        CHECK(cpu_set_level(level) == 0);
        CHECK(cpu_level() == level);
        CHECK(cpu_level_probe() == level_fn(level));
    }
}
#else
static void check_dispatch(void) {}
#endif

/* each threshold of the selected kernel set is tried on both sides */
static void check_thresholds(void)
{
    /* TWA_SEQ_MAX is the same for every set; SIZE_MAX means the set never takes that kernel (its loop is faster) */
    const size_t t[] = {simd_i64_min, simd_i64_dev_min, simd_u32_min, simd_lttb_small, simd_short, simd_short_f64,
                        TWA_SEQ_MAX + 1};
    for (size_t i = 0; i < sizeof t / sizeof *t; i++) {
        if (t[i] == SIZE_MAX)
            continue;
        bool lo = t[i] <= SHORT_LENS, hi = t[i] <= SHORT_LENS;
        for (size_t j = 0; j < sizeof long_lens / sizeof *long_lens; j++) {
            lo |= long_lens[j] == t[i] - 1;
            hi |= long_lens[j] == t[i];
        }
        if (!lo || !hi) {
            fprintf(stderr, "kernel %s: threshold %zu (#%zu) is not tested on both sides\n", simd_name(), t[i], i);
            failures++;
        }
    }
}

/* ---- parts written in another mode ----
 * A part stores granule statistics (sums, m2, TWA areas) beside its blocks. A host that writes (a large insert, a
 * flush, tsdb_optimize's merges) with another rounding mode, only the x87 word set, or flush-to-zero and
 * denormals-are-zero must write the very bytes the same writes give at round-to-nearest, and get its mode back. The
 * database is opened in the mode, so the engine's own threads are created there too. */
static int64_t parts_clock(void *arg)
{
    (void)arg;
    return 1735689600000LL + 3 * 86400000LL; /* a day after the data: no retention, the same written_ms */
}

#define PM_ROWS (5 * GR + 1234)

/* the rows, made once at round-to-nearest: made in the mode under test they would be other values */
static struct {
    int64_t *ts;
    float *f, *f2;
    double *d, *d2;
    int64_t *iv, *iv2;
    float *f3;       /* s3: float32, subnormals only (the float32 forms of the statistics; DAZ would zero them) */
    int64_t *ts4;    /* s4: a regular 3 ms grid (derived TWA areas, gix_dstep and gix_dlin) */
    double *d4;
    int64_t *tsb, *ts4b; /* the second round: after everything else, merged with the parts of the first */
    /* s3 also two days later, on a 1 s grid, in a partition of its own: its parts hold float32 rows only, so their
     * entries keep row values as float32 bits (GK_F32: one float64 series in a part keeps every field 64-bit), which
     * a load widens (DAZ would zero them: the latest table's build, a merge's granule copies); the newest row of s3 */
    int64_t *ts5, *ts5b;
} pm;
static atomic_int pm_copies; /* granules tsdb_optimize copied (index_reload_hook at IX_COPY) */

#define PM_SERIES 5
#define PM_ROWS_B GR

static void parts_gen(void)
{
    pm.ts = malloc(PM_ROWS * sizeof *pm.ts);
    pm.f = malloc(PM_ROWS * sizeof *pm.f);
    pm.d = malloc(PM_ROWS * sizeof *pm.d);
    pm.iv = malloc(PM_ROWS * sizeof *pm.iv);
    uint64_t x = 0x2545f4914f6cdd1dull;
    for (size_t i = 0; i < PM_ROWS; i++) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        pm.ts[i] = 1735689600000LL + (int64_t)i * 1000 + (int64_t)(x % 600);
        pm.f[i] = (float)((double)(x % 1000003) / 7.0 - 70000.0);
        pm.d[i] = (double)(x % 1000003) * 1.000001e-3 + 1e9;
        pm.iv[i] = (int64_t)(x % 4000037) - 2000000;
        if (i % 97 == 5) /* subnormals: flush-to-zero and denormals-are-zero would change the sums */
            pm.f[i] = (float)(x % 1000) * 1e-42f, pm.d[i] = (double)(x % 1000) * 5e-321;
    }
    /* newer values over [GR, 3 GR) */
    pm.f2 = malloc(PM_ROWS * sizeof *pm.f2);
    pm.d2 = malloc(PM_ROWS * sizeof *pm.d2);
    pm.iv2 = malloc(PM_ROWS * sizeof *pm.iv2);
    for (size_t i = 0; i < PM_ROWS; i++)
        pm.f2[i] = pm.f[i] * 1.0009765625f, pm.d2[i] = pm.d[i] - 0.1, pm.iv2[i] = pm.iv[i] + 7;
    pm.f3 = malloc(PM_ROWS * sizeof *pm.f3);
    pm.ts4 = malloc(PM_ROWS * sizeof *pm.ts4);
    pm.d4 = malloc(PM_ROWS * sizeof *pm.d4);
    for (size_t i = 0; i < PM_ROWS; i++) {
        x ^= x << 13, x ^= x >> 7, x ^= x << 17;
        pm.f3[i] = (float)(x % 5000 + 1) * 1e-42f;
        pm.ts4[i] = 1735689600000LL + (int64_t)i * 3;
        pm.d4[i] = (double)(i / 64 % 13) / 3.0 + 0.1; /* runs of one value: steps and lines whose areas derive */
    }
    pm.ts5 = malloc(3 * GR * sizeof *pm.ts5);
    pm.ts5b = malloc(PM_ROWS_B * sizeof *pm.ts5b);
    for (size_t i = 0; i < 3 * GR; i++) /* hour-cut granules of 3600 rows, which the second merge copies */
        pm.ts5[i] = 1735689600000LL + 2 * 86400000LL + (int64_t)i * 1000;
    for (size_t i = 0; i < PM_ROWS_B; i++)
        pm.ts5b[i] = 1735689600000LL + 2 * 86400000LL + 8 * 3600000LL + (int64_t)i * 1000;
    pm.tsb = malloc(PM_ROWS_B * sizeof *pm.tsb);
    pm.ts4b = malloc(PM_ROWS_B * sizeof *pm.ts4b);
    for (size_t i = 0; i < PM_ROWS_B; i++)
        pm.tsb[i] = 1735689600000LL + 12 * 3600000LL + (int64_t)i * 1000, pm.ts4b[i] = pm.ts4[PM_ROWS - 1] + 3 + 3 * (int64_t)i;
}

static void parts_free(void)
{
    free(pm.ts);
    free(pm.ts5);
    free(pm.ts5b);
    free(pm.f);
    free(pm.d);
    free(pm.iv);
    free(pm.f2);
    free(pm.d2);
    free(pm.iv2);
    free(pm.f3);
    free(pm.ts4);
    free(pm.d4);
    free(pm.tsb);
    free(pm.ts4b);
}

static void pm_copy_seen(const part *p, uint32_t i, int at)
{
    (void)p, (void)i;
    if (at == IX_COPY)
        atomic_fetch_add(&pm_copies, 1);
}

static void parts_write(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = parts_clock;
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    static const int types[PM_SERIES] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_INT64, TSDB_FLOAT32, TSDB_FLOAT64};
    tsdb_sid ids[PM_SERIES];
    for (int k = 0; k < PM_SERIES; k++) {
        char name[16];
        snprintf(name, sizeof name, "s%d", k);
        CHECK(tsdb_series_create(db, name, types[k], NULL, &ids[k]) == 0);
    }
    tsdb_values vf = {.type = TSDB_FLOAT32, .values = pm.f}, vd = {.type = TSDB_FLOAT64, .values = pm.d},
                vi = {.type = TSDB_INT64, .values = pm.iv};
    tsdb_values vf2 = {.type = TSDB_FLOAT32, .values = pm.f2}, vd2 = {.type = TSDB_FLOAT64, .values = pm.d2},
                vi2 = {.type = TSDB_INT64, .values = pm.iv2};
    const tsdb_values *vs[3] = {&vf, &vd, &vi}, *vs2[3] = {&vf2, &vd2, &vi2};
    const int64_t *ts = pm.ts;
    /* a large insert (a part written by this thread), small ones into the memtable and a flush, an overlapping later
     * part, then tsdb_optimize's merges re-encode the overlap */
    for (int k = 0; k < 3; k++)
        CHECK(tsdb_insert_series_values(db, ids[k], ts, vs[k], 4 * GR) == 0);
    for (size_t i = 4 * GR; i < PM_ROWS; i += 50)
        for (int k = 0; k < 3; k++) {
            tsdb_values v = *vs[k];
            v.values = (const char *)v.values + i * (k == 0 ? 4 : 8);
            CHECK(tsdb_insert_series_values(db, ids[k], ts + i, &v, MIN(50, PM_ROWS - i)) == 0);
        }
    CHECK(tsdb_flush(db) == 0);
    for (int k = 0; k < 3; k++) {
        tsdb_values v = *vs2[k];
        v.values = (const char *)v.values + GR * (k == 0 ? 4 : 8);
        CHECK(tsdb_insert_series_values(db, ids[k], ts + GR, &v, 2 * GR) == 0);
    }
    tsdb_values vf3 = {.type = TSDB_FLOAT32, .values = pm.f3}, vd4 = {.type = TSDB_FLOAT64, .values = pm.d4};
    CHECK(tsdb_insert_series_values(db, ids[3], ts, &vf3, PM_ROWS) == 0);
    CHECK(tsdb_insert_series_values(db, ids[4], pm.ts4, &vd4, PM_ROWS) == 0);
    CHECK(tsdb_insert_series_values(db, ids[3], pm.ts5, &vf3, 3 * GR) == 0);
    CHECK(tsdb_optimize(db) == 0);
    /* a second round after it: this optimize merges the level-1 parts with these, and copies the granules it can
     * (pw_copy_granule: their entries loaded whole and stored again) */
    const tsdb_values *vb[PM_SERIES] = {&vf, &vd, &vi, &vf3, &vd4};
    for (int k = 0; k < PM_SERIES; k++)
        CHECK(tsdb_insert_series_values(db, ids[k], k == 4 ? pm.ts4b : pm.tsb, vb[k], PM_ROWS_B) == 0);
    tsdb_values vf3b = {.type = TSDB_FLOAT32, .values = pm.f3 + 3 * GR};
    CHECK(tsdb_insert_series_values(db, ids[3], pm.ts5b, &vf3b, PM_ROWS_B) == 0);
    atomic_store(&pm_copies, 0);
    atomic_store(&index_reload_hook, pm_copy_seen);
    CHECK(tsdb_optimize(db) == 0);
    atomic_store(&index_reload_hook, NULL);
    CHECK(atomic_load(&pm_copies) > 0); /* else the copies' loads go untested */
    CHECK(tsdb_close(db) == 0);
}

static int name_cmp(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }

/* the part files of dir, sorted, and their bytes concatenated after their names */
static char *parts_bytes(const char *dir, size_t *len, int *nparts)
{
    DIR *dd = opendir(dir);
    CHECK(dd != NULL);
    char *names[256];
    int n = 0;
    struct dirent *e;
    while (dd && (e = readdir(dd)) && n < 256)
        if (strlen(e->d_name) > 5 && !strcmp(e->d_name + strlen(e->d_name) - 5, ".part"))
            names[n++] = strdup(e->d_name);
    if (dd)
        closedir(dd);
    qsort(names, (size_t)n, sizeof *names, name_cmp);
    char *out = NULL;
    size_t used = 0;
    for (int i = 0; i < n; i++) {
        char path[1024];
        snprintf(path, sizeof path, "%s/%s", dir, names[i]);
        FILE *fp = fopen(path, "rb");
        CHECK(fp != NULL);
        fseek(fp, 0, SEEK_END);
        long sz = ftell(fp);
        fseek(fp, 0, SEEK_SET);
        /* NUL, name, NUL, bytes: the leading NUL ends a backward scan for the name (a footer ends in TSDBEND1) */
        size_t nl = strlen(names[i]) + 2;
        out = realloc(out, used + nl + (size_t)sz);
        out[used] = 0;
        memcpy(out + used + 1, names[i], nl - 1);
        CHECK(fread(out + used + nl, 1, (size_t)sz, fp) == (size_t)sz);
        /* the wall clock the writes ran at (written_ms) and the footer's hash, which covers it, are the only bytes
         * that may differ between two runs */
        if ((size_t)sz >= sizeof(part_header) + sizeof(part_footer)) {
            memset(out + used + nl + offsetof(part_header, written_ms), 0, sizeof(int64_t));
            memset(out + used + nl + (size_t)sz - sizeof(part_footer) + offsetof(part_footer, index_hash), 0,
                   sizeof(uint64_t));
        }
        used += nl + (size_t)sz;
        fclose(fp);
        free(names[i]);
    }
    *len = used;
    *nparts = n;
    return out;
}

static void rm_rf(const char *dir)
{
    char cmd[1100];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd)) {
    }
}

/* the newest value of every series of dir as an open in the current mode builds the latest table (query_threads 1:
 * the opening thread builds every block of it), read at round-to-nearest */
static void parts_latest(const char *dir, void (*mode)(void *), void *arg, tsdb_latest_result *out)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = parts_clock;
    o.fsync = 0;
    o.merge_threads = 0;
    o.query_threads = 1;
    tsdb *db;
    if (mode)
        mode(arg);
    int want_fe = fegetround();
#if defined(__SSE2__)
    unsigned want_csr = _mm_getcsr() & FP_CSR_MASK, want_cw = fp_x87_get() & FP_X87_MASK;
#elif defined(__aarch64__)
    uint64_t want_fpcr = fp_fpcr_get() & FP_FPCR_MASK;
#endif
    int rc = tsdb_open(dir, &o, &db);
    /* the open built the latest table from these parts at round-to-nearest (latest_build): the mode is put back */
    bool back = fegetround() == want_fe;
#if defined(__SSE2__)
    back = back && (_mm_getcsr() & FP_CSR_MASK) == want_csr && (fp_x87_get() & FP_X87_MASK) == want_cw;
#elif defined(__aarch64__)
    back = back && (fp_fpcr_get() & FP_FPCR_MASK) == want_fpcr;
#endif
    if (!back)
        fprintf(stderr, "an open of the parts did not put the opening thread's mode back\n");
    CHECK(back);
    fesetround(FE_TONEAREST);
#if defined(__SSE2__)
    _mm_setcsr(_mm_getcsr() & ~FP_CSR_MASK);
    fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | FP_X87_NEAR));
#elif defined(__aarch64__)
    fp_fpcr_set(fp_fpcr_get() & ~FP_FPCR_MASK);
#endif
    CHECK(rc == 0);
    if (rc)
        return;
    tsdb_sid ids[PM_SERIES];
    for (int k = 0; k < PM_SERIES; k++) {
        char name[16];
        snprintf(name, sizeof name, "s%d", k);
        CHECK(tsdb_series_lookup(db, name, &ids[k]) == 0);
    }
    CHECK(tsdb_latest(db, ids, PM_SERIES, NULL, out) == 0);
    CHECK(tsdb_close(db) == 0);
}

static bool latest_same1(const tsdb_latest_result *a, const tsdb_latest_result *b)
{
    return a->status == b->status && a->kind == b->kind && a->ts == b->ts && !memcmp(&a->v, &b->v, sizeof a->v);
}

static bool latest_same(const tsdb_latest_result *a, const tsdb_latest_result *b)
{
    for (int k = 0; k < PM_SERIES; k++)
        if (!latest_same1(&a[k], &b[k]))
            return false;
    return true;
}

struct pm_mode {
    int fe;
    unsigned csr;
    unsigned short cw;
};

static void pm_set(void *arg)
{
    const struct pm_mode *m = arg;
    if (m->fe >= 0)
        fesetround(m->fe);
#if defined(__SSE2__)
    _mm_setcsr(_mm_getcsr() | m->csr);
    if (m->cw)
        fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | m->cw));
#elif defined(__aarch64__)
    fp_fpcr_set(fp_fpcr_get() | m->csr);
#endif
}

static void parts_under_modes(const char *scratch)
{
    static const struct {
        const char *name;
        int fe;
        unsigned csr;
        unsigned short cw;
    } modes[] = {
        {"FE_UPWARD", FE_UPWARD, 0, 0},
        {"FE_DOWNWARD", FE_DOWNWARD, 0, 0},
        {"FE_TOWARDZERO", FE_TOWARDZERO, 0, 0},
#if defined(__SSE2__)
        {"FTZ and DAZ", -1, 0x8040, 0},
        {"x87 upward only", -1, 0, 0x0b00},
#elif defined(__aarch64__)
        {"FZ", -1, 0x01000000, 0}, /* FPCR flush-to-zero, as -ffast-math sets it */
#endif
    };
    char dir[1024], refdir[1040];
    snprintf(dir, sizeof dir, "%s/test_levels_parts_%d", scratch, (int)getpid());
    snprintf(refdir, sizeof refdir, "%s_ref", dir);
    rm_rf(dir);
    rm_rf(refdir);
    fesetround(FE_TONEAREST);
    parts_gen();
    parts_write(refdir);
    size_t rlen;
    int rn;
    char *ref = parts_bytes(refdir, &rlen, &rn);
    CHECK(rn >= 1);
    tsdb_latest_result lref[PM_SERIES];
    parts_latest(refdir, NULL, NULL, lref);
    int ok = 0;
    for (size_t k = 0; k < sizeof modes / sizeof *modes; k++) {
        if (modes[k].fe >= 0)
            fesetround(modes[k].fe);
#if defined(__SSE2__)
        _mm_setcsr(_mm_getcsr() | modes[k].csr);
        if (modes[k].cw)
            fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | modes[k].cw));
        unsigned want_csr = _mm_getcsr() & FP_CSR_MASK, want_cw = fp_x87_get() & FP_X87_MASK;
#elif defined(__aarch64__)
        fp_fpcr_set(fp_fpcr_get() | modes[k].csr);
        uint64_t want_fpcr = fp_fpcr_get() & FP_FPCR_MASK;
#endif
        int want_fe = fegetround();
        parts_write(dir);
        bool back = fegetround() == want_fe;
#if defined(__SSE2__)
        back = back && (_mm_getcsr() & FP_CSR_MASK) == want_csr && (fp_x87_get() & FP_X87_MASK) == want_cw;
        _mm_setcsr(_mm_getcsr() & ~FP_CSR_MASK);
        fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | FP_X87_NEAR));
#elif defined(__aarch64__)
        back = back && (fp_fpcr_get() & FP_FPCR_MASK) == want_fpcr;
        fp_fpcr_set(fp_fpcr_get() & ~FP_FPCR_MASK);
#endif
        fesetround(FE_TONEAREST);
        size_t len;
        int n;
        char *got = parts_bytes(dir, &len, &n);
        rm_rf(dir);
        bool same_bytes = len == rlen && n == rn && memcmp(got, ref, rlen) == 0;
        if (!same_bytes) {
            size_t i = 0;
            while (i < len && i < rlen && got[i] == ref[i])
                i++;
            /* the part the first difference is in: the last name before it */
            size_t at = 0;
            for (size_t j = 0; j + 6 <= i && j + 6 <= rlen; j++)
                if (!memcmp(ref + j, ".part", 6))
                    at = j + 6;
            size_t nm = at ? at - 1 : 0;
            while (nm > 0 && ref[nm - 1] >= ' ' && ref[nm - 1] < 127)
                nm--;
            fprintf(stderr, "parts written under %s differ from round-to-nearest's (%d parts, %zu bytes; nearest %d, "
                            "%zu): first at byte %zu of %s\n",
                    modes[k].name, n, len, rn, rlen, i - at, at ? ref + nm : "?");
        }
        if (!back)
            fprintf(stderr, "parts written under %s: the writer's mode was not put back\n", modes[k].name);
        CHECK(same_bytes);
        CHECK(back);
        free(got);
        /* the latest table an open in the mode builds from the reference parts */
        struct pm_mode pmm = {modes[k].fe, modes[k].csr, modes[k].cw};
        tsdb_latest_result lgot[PM_SERIES];
        parts_latest(refdir, pm_set, &pmm, lgot);
        bool same_latest = latest_same(lgot, lref);
        if (!same_latest)
            for (int s = 0; s < PM_SERIES; s++)
                if (!latest_same1(&lgot[s], &lref[s]))
                    fprintf(stderr, "latest values after an open under %s differ from round-to-nearest's: s%d %016llx vs "
                                "%016llx\n",
                        modes[k].name, s, (unsigned long long)lgot[s].v.i64, (unsigned long long)lref[s].v.i64);
        CHECK(same_latest);
        ok += same_bytes && back && same_latest;
    }
    rm_rf(refdir);
    printf("parts written under %zu other modes: %d byte-identical to round-to-nearest's (%d parts, %zu bytes)\n",
           sizeof modes / sizeof *modes, ok, rn, rlen);
    free(ref);
    parts_free();
}

/* A series' partition class comes from its rate, a double: 8 * granule_rows + 1 rows over exactly one base partition
 * lie on the edge of class 0, where a rate rounded down falls short of it. Written in any mode (a large insert, and
 * small inserts that a flush decides) the database must get the classes, so the part names and CLASSES, that it
 * gets at round-to-nearest. */
static char *cls_layout(const char *dir)
{
    char *out = calloc(1, 1);
    size_t used = 0;
    DIR *dd = opendir(dir);
    CHECK(dd != NULL);
    char *names[64];
    int n = 0;
    struct dirent *e;
    while (dd && (e = readdir(dd)) && n < 64) {
        size_t l = strlen(e->d_name);
        if ((l > 5 && !strcmp(e->d_name + l - 5, ".part")) || !strcmp(e->d_name, "CLASSES"))
            names[n++] = strdup(e->d_name);
    }
    if (dd)
        closedir(dd);
    qsort(names, (size_t)n, sizeof *names, name_cmp);
    for (int i = 0; i < n; i++) {
        char line[1100];
        int l = snprintf(line, sizeof line, "%s", names[i]);
        if (!strcmp(names[i], "CLASSES")) { /* its records too */
            char path[1024];
            snprintf(path, sizeof path, "%s/%s", dir, names[i]);
            FILE *fp = fopen(path, "rb");
            CHECK(fp != NULL);
            unsigned long h = 5381;
            int c;
            while (fp && (c = fgetc(fp)) != EOF)
                h = h * 33 + (unsigned)c;
            if (fp)
                fclose(fp);
            l += snprintf(line + l, sizeof line - (size_t)l, " %lx", h);
        }
        out = realloc(out, used + (size_t)l + 2);
        memcpy(out + used, line, (size_t)l);
        used += (size_t)l;
        out[used++] = ' ';
        out[used] = 0;
        free(names[i]);
    }
    return out;
}

int tsdb_test_observe(tsdb *t); /* volumes.c: cls_observe on every part of the root volume, in this thread */

/* rows of one series, from `ts`: at most 10000 per call, so every call goes through the WAL into the memtable */
static void cls_put(tsdb *db, tsdb_sid s, const int64_t *ts, size_t n)
{
    double *v = malloc(n * sizeof *v);
    for (size_t i = 0; i < n; i++)
        v[i] = (double)i;
    for (size_t i = 0; i < n; i += 10000) {
        tsdb_values w = {.type = TSDB_FLOAT64, .values = v + i};
        CHECK(tsdb_insert_series_values(db, s, ts + i, &w, MIN(10000, n - i)) == 0);
    }
    free(v);
}

/* n timestamps from `from`, the last exactly `span` later (so tmax - tmin is that exactly) */
static int64_t *cls_ts(int64_t from, int64_t span, size_t n)
{
    int64_t *ts = malloc(n * sizeof *ts);
    for (size_t i = 0; i < n; i++)
        ts[i] = from + (int64_t)((unsigned __int128)i * (uint64_t)span / (n - 1));
    return ts;
}

/* Each case puts a rate on a class edge, where the double arithmetic decides it (rate * length against a multiple
 * of 8 granules; the quotient's rounding moves the product across under FE_DOWNWARD and FE_TOWARDZERO):
 *   CLS_FRESH: a series' first rows (decide_fresh_ex), 8 granules over exactly one base partition: class 0;
 *   CLS_GUARD: a series of class 1 whose memtable rows run at exactly 2x its band's top (16 granules a day): the flush
 *              in this thread (tsdb_flush) moves it to class 0 (cls_flush_guard);
 *   CLS_OBS:   a series of class 0 whose part holds exactly half a band's bottom (4 granules in the day): an observation
 *              in this thread (cls_observe, which the merge thread runs on an idle partition) leaves it there. */
enum { CLS_FRESH, CLS_GUARD, CLS_OBS };
static const char *const cls_case_name[] = {"a fresh series", "the flush guard", "an observed part"};

static char *cls_write(const char *dir, int sc)
{
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = parts_clock;
    o.fsync = 0;
    o.merge_threads = 0;
    o.flush_interval_ms = 3600 * 1000; /* only this thread flushes: the flusher's thread starts at nearest */
    tsdb *db;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    const int64_t base = 1735689600000LL, day = o.partition_ms;
    const size_t t = 8 * (size_t)o.granule_rows; /* target_rows */
    tsdb_sid obs = 0;
    if (sc == CLS_FRESH) {
        size_t n = t + 1;
        int64_t *ts = cls_ts(base, day, n);
        double *v = malloc(n * sizeof *v);
        for (size_t i = 0; i < n; i++)
            v[i] = (double)i;
        tsdb_sid a, b;
        CHECK(tsdb_series_create(db, "large", TSDB_FLOAT64, NULL, &a) == 0);
        CHECK(tsdb_series_create(db, "small", TSDB_FLOAT64, NULL, &b) == 0);
        tsdb_values vv = {.type = TSDB_FLOAT64, .values = v};
        CHECK(tsdb_insert_series_values(db, a, ts, &vv, n) == 0);
        for (size_t i = 0; i < n; i += 50) {
            tsdb_values w = {.type = TSDB_FLOAT64, .values = v + i};
            CHECK(tsdb_insert_series_values(db, b, ts + i, &w, MIN(50, n - i)) == 0);
        }
        free(ts);
        free(v);
    } else if (sc == CLS_GUARD) {
        tsdb_sid s;
        CHECK(tsdb_series_create(db, "guard", TSDB_FLOAT64, NULL, &s) == 0);
        int64_t *slow = cls_ts(base, day - 1000, 20000); /* about 2.4 granules a day: class 1 */
        cls_put(db, s, slow, 20000);
        free(slow);
        CHECK(tsdb_flush(db) == 0);
        int cls = -1;
        CHECK(tsdb_series_class(db, s, &cls) == 0 && cls == 1);
        size_t n = 2 * t + 1;
        int64_t *fast = cls_ts(base + day, day, n);
        cls_put(db, s, fast, n);
        free(fast);
    } else {
        tsdb_sid s;
        CHECK(tsdb_series_create(db, "observed", TSDB_FLOAT64, NULL, &s) == 0);
        int64_t seed[64]; /* fast first rows, flushed alone: the series is decided class 0 before the slow day */
        for (size_t i = 0; i < 64; i++)
            seed[i] = base + (int64_t)i * 1000;
        cls_put(db, s, seed, 64);
        CHECK(tsdb_flush(db) == 0);
        int cls = -1;
        CHECK(tsdb_series_class(db, s, &cls) == 0 && cls == 0);
        size_t n = t / 2; /* the next day: a class-0 part of t / 2 rows spanning most of it, rate * length == t / 2 */
        int64_t *ts = cls_ts(base + day, day - 1000, n);
        cls_put(db, s, ts, n);
        free(ts);
        obs = s;
    }
    CHECK(tsdb_flush(db) == 0);
    if (sc == CLS_OBS) {
        CHECK(tsdb_test_observe(db) == 0);
        /* the reference stays in class 0 (rate * length == t / 2 exactly at round-to-nearest), or the case has no
         * edge to fall off and the mutant obsnofp could not be caught */
        int cls = -1;
        if (fegetround() == FE_TONEAREST)
            CHECK(tsdb_series_class(db, obs, &cls) == 0 && cls == 0);
    }
    CHECK(tsdb_close(db) == 0);
    char *got = cls_layout(dir);
    rm_rf(dir);
    return got;
}

static void classes_under_modes(const char *scratch, int only)
{
    static const struct {
        const char *name;
        int fe;
    } modes[] = {{"FE_UPWARD", FE_UPWARD}, {"FE_DOWNWARD", FE_DOWNWARD}, {"FE_TOWARDZERO", FE_TOWARDZERO}};
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/test_levels_cls_%d", scratch, (int)getpid());
    for (int sc = CLS_FRESH; sc <= CLS_OBS; sc++) {
        if (only >= 0 && sc != only)
            continue;
        fesetround(FE_TONEAREST);
        char *ref = cls_write(dir, sc);
        int ok = 0;
        for (size_t k = 0; k < sizeof modes / sizeof *modes; k++) {
            fesetround(modes[k].fe);
            char *got = cls_write(dir, sc);
            bool back = fegetround() == modes[k].fe;
            fesetround(FE_TONEAREST);
            bool same = strcmp(got, ref) == 0;
            if (!same)
                fprintf(stderr, "classes chosen for %s under %s differ from round-to-nearest's: %s vs %s\n",
                        cls_case_name[sc], modes[k].name, got, ref);
            if (!back)
                fprintf(stderr, "classes chosen for %s under %s: the writer's mode was not put back\n",
                        cls_case_name[sc], modes[k].name);
            CHECK(same);
            CHECK(back);
            ok += same && back;
            free(got);
        }
        printf("classes chosen for %s under %zu other modes: %d as at round-to-nearest (%s)\n", cls_case_name[sc],
               sizeof modes / sizeof *modes, ok, ref);
        free(ref);
    }
}

static void quant_levels(void)
{
    /* Verify quant_f32, quant_f64, and BLK_QUANT_STEP produce bit-identical bytes across every CPU level. */
    enum { N = 4096 };
    float *f32 = malloc(N * sizeof *f32);
    double *f64 = malloc(N * sizeof *f64);
    float *q32_ref = malloc(N * sizeof *q32_ref), *q32 = malloc(N * sizeof *q32);
    double *q64_ref = malloc(N * sizeof *q64_ref), *q64 = malloc(N * sizeof *q64);
    uint8_t *blk_ref = malloc(block_bound(N) + BLK_SLACK), *blk = malloc(block_bound(N) + BLK_SLACK);
    uint8_t *blk32_ref = malloc(block_bound(N) + BLK_SLACK);
    double *dec64 = malloc(N * sizeof *dec64);
    float *dec32 = malloc(N * sizeof *dec32);

    ds_state st;
    ds_init(&st, DS_TANK_PSI, 1, 1700000000000ll);
    for (size_t i = 0; i < N; i++) {
        int64_t ts;
        ds_next_f64(&st, &ts, &f64[i]);
        if (i % 97 == 3)
            f64[i] = -f64[i];
        f32[i] = (float)f64[i];
    }
    /* Inject specials and boundary values */
    f32[0] = -0.0f;
    f32[1] = 0.005f;
    f32[2] = -0.005f;
    f32[3] = INFINITY;
    memcpy(&f32[4], &(uint32_t){NULL_F32}, 4);
    f64[0] = -0.0;
    f64[1] = 0.005;
    f64[2] = -0.005;
    f64[3] = INFINITY;
    memcpy(&f64[4], &(uint64_t){NULL_F64}, 8);

    static const quant_cfg cfgs[] = {
        {QUANT_STEP10, 2, 0.0},  {QUANT_STEP10, -2, 0.0}, {QUANT_STEP2, 8, 0.0},
        {QUANT_STEP2, -4, 0.0},  {QUANT_MANTISSA, 10, 0.0},{QUANT_BOUND, 0, 3.60},
    };
    codec_ctx *cc = codec_new();
    int saved = cpu_level();
    for (size_t ci = 0; ci < sizeof cfgs / sizeof *cfgs; ci++) {
        CHECK(cpu_set_level(CPU_BASE) == 0);
        quant_f32(f32, q32_ref, N, &cfgs[ci]);
        quant_f64(f64, q64_ref, N, &cfgs[ci]);
        size_t len64_ref = 0, len32_ref = 0;
        if (cfgs[ci].mode == QUANT_BOUND) {
            cc->effort = CODEC_MERGE;
            cc->lossy_hint_e = cfgs[ci].band;
            len64_ref = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT64, q64_ref, N, blk_ref);
            CHECK(len64_ref > 0 && block_decode_vals(cc, TSDB_FLOAT64, blk_ref, len64_ref, N, dec64) == 0);
            CHECK(memcmp(dec64, q64_ref, N * sizeof *dec64) == 0);
            len32_ref = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT32, q32_ref, N, blk32_ref);
            CHECK(len32_ref > 0 && block_decode_vals(cc, TSDB_FLOAT32, blk32_ref, len32_ref, N, dec32) == 0);
            CHECK(memcmp(dec32, q32_ref, N * sizeof *dec32) == 0);
        }
        for (int lv = CPU_BASE + 1; lv <= cpu_level_max(); lv++) {
            if (cpu_set_level(lv) != 0)
                continue;
            static const int rmodes[] = {FE_TONEAREST, FE_UPWARD, FE_DOWNWARD, FE_TOWARDZERO};
            for (size_t rm = 0; rm < sizeof rmodes / sizeof *rmodes; rm++) {
                fesetround(rmodes[rm]);
                quant_f32(f32, q32, N, &cfgs[ci]);
                CHECK(fegetround() == rmodes[rm]);
                quant_f64(f64, q64, N, &cfgs[ci]);
                CHECK(fegetround() == rmodes[rm]);
                fesetround(FE_TONEAREST);
                if (memcmp(q32, q32_ref, N * sizeof *q32) != 0) {
                    fprintf(stderr, "quant_f32 mode=%u exp=%d rmode=%zu differs at level %s\n", cfgs[ci].mode,
                            cfgs[ci].exp, rm, cpu_level_name(lv));
                    failures++;
                }
                if (memcmp(q64, q64_ref, N * sizeof *q64) != 0) {
                    fprintf(stderr, "quant_f64 mode=%u exp=%d rmode=%zu differs at level %s\n", cfgs[ci].mode,
                            cfgs[ci].exp, rm, cpu_level_name(lv));
                    failures++;
                }
            }
            if (cfgs[ci].mode == QUANT_BOUND) {
                cc->effort = CODEC_MERGE;
                cc->lossy_hint_e = cfgs[ci].band;
                size_t l64 = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT64, q64, N, blk);
                if (l64 != len64_ref || memcmp(blk, blk_ref, l64) != 0) {
                    fprintf(stderr, "BLK_QUANT_STEP f64 differs at level %s\n", cpu_level_name(lv));
                    failures++;
                }
                CHECK(block_decode_vals(cc, TSDB_FLOAT64, blk, l64, N, dec64) == 0);
                CHECK(memcmp(dec64, q64_ref, N * sizeof *dec64) == 0);
                size_t l32 = block_encode_vals(cc, 3, TSDB_VALUES_AUTO, TSDB_FLOAT32, q32, N, blk);
                if (l32 != len32_ref || memcmp(blk, blk32_ref, l32) != 0) {
                    fprintf(stderr, "BLK_QUANT_STEP f32 differs at level %s\n", cpu_level_name(lv));
                    failures++;
                }
                CHECK(block_decode_vals(cc, TSDB_FLOAT32, blk, l32, N, dec32) == 0);
                CHECK(memcmp(dec32, q32_ref, N * sizeof *dec32) == 0);
            }
        }
    }
    cpu_set_level(saved);
    codec_free(cc);
    free(f32);
    free(f64);
    free(q32_ref);
    free(q32);
    free(q64_ref);
    free(q64);
    free(blk_ref);
    free(blk32_ref);
    free(blk);
    free(dec64);
    free(dec32);
}

int main(int argc, char **argv)
{
    /* test_levels [scratch] [--mutant pwnofp|ixnofp|copynofp|ltabnofp|clsnofp|guardnofp|obsnofp]: the planted bug runs the parts-under-modes
     * check alone */
    if (argc > 3 && !strcmp(argv[2], "--mutant")) {
        static const struct {
            const char *name;
            int mut;
        } muts[] = {{"pwnofp", FP_MUT_PW}, {"ixnofp", FP_MUT_IX}, {"copynofp", FP_MUT_COPY}, {"ltabnofp", FP_MUT_LTAB},
                      {"clsnofp", FP_MUT_CLS}, {"guardnofp", FP_MUT_GUARD}, {"obsnofp", FP_MUT_OBS}};
        for (size_t k = 0; k < sizeof muts / sizeof *muts; k++)
            if (!strcmp(argv[3], muts[k].name))
                fp_test_mutant = muts[k].mut;
        if (!fp_test_mutant) {
            fprintf(stderr, "unknown mutant %s\n", argv[3]);
            return 2;
        }
        if (fp_test_mutant == FP_MUT_CLS || fp_test_mutant == FP_MUT_GUARD || fp_test_mutant == FP_MUT_OBS)
            classes_under_modes(argv[1], fp_test_mutant == FP_MUT_CLS     ? CLS_FRESH
                                         : fp_test_mutant == FP_MUT_GUARD ? CLS_GUARD
                                                                          : CLS_OBS);
        else
            parts_under_modes(argv[1]);
        printf("test_levels: %d failures\n", failures);
        return failures ? 1 : 0;
    }
    th_watchdog("test_levels", 1200);
    check_dispatch();
    make_inputs();
    size_t maxn = GR;
    for (int k = 0; k < nin; k++)
        maxn = MAX(maxn, in[k].n);
    buf = malloc(BUF(maxn) + BLK_SLACK);
    dec = malloc(maxn * 16 + BLK_SLACK);
    static const char *const kernels[] = {"scalar", "sse", "avx", "avx2", "avx512"};
    static const int kmin[] = {CPU_BASE, CPU_BASE, CPU_BASE, CPU_V3, CPU_V4}; /* the lowest level of each */
    rec base = {0};
    int configs = 0;
    for (int level = CPU_BASE; level <= cpu_level_max(); level++) {
        for (int k = 0; k < 5 && kmin[k] <= level; k++) { /* each kernel the level allows */
            setenv("TSDB_SIMD", kernels[k], 1);
            if (cpu_set_level(level) != 0)
                break;
            if (strcmp(simd_name(), kernels[k]) != 0)
                continue; /* this CPU lacks it */
            check_thresholds();
            codec_ctx *c = codec_new();
            rec r = {0};
            run(&r, c);
            codec_free(c);
            char label[64];
            snprintf(label, sizeof label, "level %s, kernel %s", cpu_level_name(level), simd_name());
            if (!configs++) {
                base = r;
                printf("%s: %zu outputs\n", label, r.n);
                golden_check(&base, argv[0]);
                continue;
            }
            bool ok = same(&base, &r, label);
            printf("%s: %s\n", label, ok ? "identical" : "DIFFERENT");
            failures += !ok;
            free(r.name);
            free(r.hash);
        }
    }
    unsetenv("TSDB_SIMD");
    free(base.name);
    free(base.hash);
    if (configs > 1)
        printf("%d inputs, %d configurations compared\n", nin, configs);
    else { /* an older CPU, or TSDB_CPU=v2 on a build without levels: still decodes every input exactly */
        printf("%d inputs: ", nin);
        tr_skip("the comparison", "one configuration on this CPU: nothing to compare");
    }
    quant_levels();
    parts_under_modes(argc > 1 ? argv[1] : "/tmp");
    classes_under_modes(argc > 1 ? argv[1] : "/tmp", -1);
    if (failures) {
        printf("test_levels: %d failures\n", failures);
        return 1;
    }
    printf("test_levels: all passed%s\n", tr_skips());
    return 0;
}
