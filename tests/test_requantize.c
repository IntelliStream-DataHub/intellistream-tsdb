/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for offline historical `tsdb requantize` (Milestone 2c, docs/design-lossy.md D11/D19).
 */
#define _GNU_SOURCE
#include "ecpart.h"
#include "internal.h"
#include "lossy.h"
#include "tsdb.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int g_fails;

#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);                                            \
            g_fails++;                                                                                                 \
        }                                                                                                              \
    } while (0)

#define CHECK_EQ_I(a, b)                                                                                               \
    do {                                                                                                               \
        long long _a = (long long)(a), _b = (long long)(b);                                                            \
        if (_a != _b) {                                                                                                \
            fprintf(stderr, "FAIL %s:%d: %s (%lld) != %s (%lld)\n", __FILE__, __LINE__, #a, _a, #b, _b);               \
            g_fails++;                                                                                                 \
        }                                                                                                              \
    } while (0)

static char SELF_EXE[PATH_MAX];
static char CRASHFS_SHIM[PATH_MAX + 64];
static char CLI_BIN[PATH_MAX + 64];

static void rm_rf(const char *path)
{
    struct stat st;
    if (lstat(path, &st) != 0)
        return;
    if (S_ISDIR(st.st_mode)) {
        DIR *d = opendir(path);
        if (d) {
            struct dirent *e;
            while ((e = readdir(d)) != NULL) {
                if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
                    continue;
                char sub[1280];
                snprintf(sub, sizeof sub, "%s/%s", path, e->d_name);
                rm_rf(sub);
            }
            closedir(d);
        }
        rmdir(path);
    } else {
        unlink(path);
    }
}

static uint64_t dir_part_bytes(const char *dir)
{
    uint64_t total = 0;
    DIR *d = opendir(dir);
    if (!d)
        return 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t len = strlen(e->d_name);
        if (len > 5 && strcmp(e->d_name + len - 5, ".part") == 0 && strncmp(e->d_name, "retired_", 8) != 0 &&
            strncmp(e->d_name, "tmp_", 4) != 0) {
            char p[1280];
            snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
            struct stat st;
            if (stat(p, &st) == 0)
                total += (uint64_t)st.st_size;
        }
    }
    closedir(d);
    return total;
}

static bool has_lossy_file(const char *dir)
{
    char p[1280];
    snprintf(p, sizeof p, "%s/LOSSY", dir);
    return access(p, F_OK) == 0;
}

static void fill_signal_f64(double *v, size_t n, int seed)
{
    uint64_t s = 0x123456789abcdef0ULL ^ (uint64_t)seed * 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < n; i++) {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        double noise = ((double)(s & 0xffffu) / 65535.0 - 0.5) * 0.08;
        v[i] = 20.0 + 5.0 * sin((double)i * 0.005) + noise;
    }
}

static void fill_signal_f32(float *v, size_t n, int seed)
{
    uint64_t s = 0xfedcba9876543210ULL ^ (uint64_t)seed * 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < n; i++) {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        double noise = ((double)(s & 0xffffu) / 65535.0 - 0.5) * 0.08;
        v[i] = (float)(20.0 + 5.0 * sin((double)i * 0.005) + noise);
    }
}

static void fill_ramp_f64(double *v, size_t n)
{
    for (size_t i = 0; i < n; i++)
        v[i] = 100.0 + (double)i * 0.0123456789 + 0.003 * sin((double)i * 0.002);
}

static void fill_ramp_f32(float *v, size_t n)
{
    for (size_t i = 0; i < n; i++)
        v[i] = (float)(100.0 + (double)i * 0.0123456789 + 0.003 * sin((double)i * 0.002));
}

struct read_ctx {
    int64_t *ts;
    double *v;
    size_t cap;
    size_t n;
};

static int read_values_cb(void *vctx, const int64_t *ts, const tsdb_values *values, size_t n)
{
    struct read_ctx *c = vctx;
    for (size_t i = 0; i < n && c->n < c->cap; i++) {
        c->ts[c->n] = ts[i];
        if (values->type == TSDB_FLOAT32)
            c->v[c->n] = (double)((const float *)values->values)[i];
        else
            c->v[c->n] = ((const double *)values->values)[i];
        c->n++;
    }
    return 0;
}

static int ins_f64(tsdb *db, tsdb_sid id, const int64_t *ts, const double *v, size_t n)
{
    tsdb_values val = {.type = TSDB_FLOAT64, .values = v, .valid = NULL};
    return tsdb_insert_series_values(db, id, ts, &val, n);
}

static int ins_f32(tsdb *db, tsdb_sid id, const int64_t *ts, const float *v, size_t n)
{
    tsdb_values val = {.type = TSDB_FLOAT32, .values = v, .valid = NULL};
    return tsdb_insert_series_values(db, id, ts, &val, n);
}

static int ins_i64(tsdb *db, tsdb_sid id, const int64_t *ts, const int64_t *v, size_t n)
{
    tsdb_values val = {.type = TSDB_INT64, .values = v, .valid = NULL};
    return tsdb_insert_series_values(db, id, ts, &val, n);
}

static int read_all_rows_f64(tsdb *db, tsdb_sid id, int64_t start, int64_t end, int64_t *ts_out, double *v_out,
                             size_t cap, size_t *n_out, tsdb_query_stats *qst)
{
    struct read_ctx ctx = {.ts = ts_out, .v = v_out, .cap = cap, .n = 0};
    int rc = tsdb_query_values(db, id, start, end, NULL, read_values_cb, &ctx);
    if (qst)
        tsdb_last_query_stats(qst);
    *n_out = ctx.n;
    return rc;
}

static bool pick_all_parts(void *ctx, uint32_t vol, int64_t partition, uint32_t level, uint64_t rows)
{
    (void)ctx;
    (void)vol;
    (void)partition;
    (void)level;
    (void)rows;
    return true;
}

/* 1. Default lossless series are never touched (no LOSSY file, bit-exact values). */
static void test_lossless_untouched(const char *root)
{
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_lossless", root);
    rm_rf(dir);

    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v64 = malloc(N * sizeof *v64);
    float *v32 = malloc(N * sizeof *v32);
    int64_t *vi = malloc(N * sizeof *vi);
    CHECK(ts && v64 && v32 && vi);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
        vi[i] = (int64_t)i * 3 - 500;
    }
    fill_signal_f64(v64, N, 1);
    fill_signal_f32(v32, N, 2);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s64, s32, si, sb;
    CHECK_EQ_I(tsdb_series_create_ex(db, "ll.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s64), 0);
    CHECK_EQ_I(tsdb_series_create_ex(db, "ll.f32", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s32), 0);
    CHECK_EQ_I(tsdb_series_create_ex(db, "ll.i64", TSDB_INT64, NULL, TSDB_SERIES_UNIQUE_TS, &si), 0);
    CHECK_EQ_I(tsdb_series_create_ex(db, "ll.bool", TSDB_BOOL, NULL, TSDB_SERIES_UNIQUE_TS, &sb), 0);
    CHECK_EQ_I(ins_f64(db, s64, ts, v64, N), 0);
    CHECK_EQ_I(ins_f32(db, s32, ts, v32, N), 0);
    CHECK_EQ_I(ins_i64(db, si, ts, vi, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 0);
    CHECK_EQ_I(st.parts_rewritten, 0);
    CHECK_EQ_I(st.series_skipped, 4);
    CHECK(!has_lossy_file(dir));

    /* Verify exact bit-for-bit equality after requantize no-op. */
    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    size_t rn = 0;
    tsdb_query_stats qst = {0};
    CHECK_EQ_I(read_all_rows_f64(db, s64, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
    CHECK_EQ_I(rn, N);
    CHECK_EQ_I(qst.lossy_flags, 0);
    for (size_t i = 0; i < N; i++) {
        uint64_t a, b;
        memcpy(&a, &v64[i], 8);
        memcpy(&b, &rv[i], 8);
        if (a != b) {
            fprintf(stderr, "FAIL lossless f64 mismatch at %zu\n", i);
            g_fails++;
            break;
        }
    }
    CHECK_EQ_I(tsdb_close(db), 0);

    free(ts);
    free(v64);
    free(v32);
    free(vi);
    free(rts);
    free(rv);
    printf("  lossless series untouched: ok\n");
}

/* 2. All 4 lossy modes (step10, step2, mantissa, bound) for both float32 and float64 shrink bytes
 *    and keep every row strictly within its declared bound, updating LOSSY from TSDB_LOSSY_TS_ALL. */
static void test_all_modes_f32_f64(const char *root)
{
    static const struct {
        const char *label;
        tsdb_lossy cfg;
        bool is_rel;
        bool is_ramp;
        double abs_bound;
        double rel_bound;
    } cases[] = {
        {"step10", {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_NOW}, false, false, 0.0501, 0.0},
        {"step2", {.mode = TSDB_LOSSY_STEP2, .exp = 3, .from_ts = TSDB_LOSSY_TS_NOW}, false, false, 0.0626, 0.0},
        {"mantissa", {.mode = TSDB_LOSSY_MANTISSA, .exp = 8, .from_ts = TSDB_LOSSY_TS_NOW}, true, false, 0.0,
         1.0 / 512.0 + 1e-9},
        {"bound", {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_NOW}, false, true, 0.050001, 0.0},
    };

    enum { N = 16384 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v64 = malloc(N * sizeof *v64);
    float *v32 = malloc(N * sizeof *v32);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v64 && v32 && rts && rv);
    for (size_t i = 0; i < N; i++)
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;

    for (size_t ci = 0; ci < sizeof(cases) / sizeof(cases[0]); ci++) {
        char dir[1152];
        snprintf(dir, sizeof dir, "%s/t_mode_%s", root, cases[ci].label);
        rm_rf(dir);
        if (cases[ci].is_ramp) {
            fill_ramp_f64(v64, N);
            fill_ramp_f32(v32, N);
        } else {
            fill_signal_f64(v64, N, (int)ci + 10);
            fill_signal_f32(v32, N, (int)ci + 20);
        }

        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 1;
        o.merge_threads = 0;
        tsdb *db = NULL;
        CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
        tsdb_sid s64, s32, s_keep;
        CHECK_EQ_I(tsdb_series_create_ex(db, "m.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s64), 0);
        CHECK_EQ_I(tsdb_series_create_ex(db, "m.f32", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s32), 0);
        CHECK_EQ_I(tsdb_series_create_ex(db, "m.keep", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s_keep), 0);
        CHECK_EQ_I(ins_f64(db, s64, ts, v64, N), 0);
        CHECK_EQ_I(ins_f32(db, s32, ts, v32, N), 0);
        CHECK_EQ_I(ins_f64(db, s_keep, ts, v64, N), 0);
        CHECK_EQ_I(tsdb_flush(db), 0);
        /* Set lossy AFTER historical rows were written lossless (FROM_NOW). */
        CHECK_EQ_I(tsdb_series_set_lossy(db, s64, &cases[ci].cfg, NULL), 0);
        CHECK_EQ_I(tsdb_series_set_lossy(db, s32, &cases[ci].cfg, NULL), 0);
        CHECK_EQ_I(tsdb_close(db), 0);

        uint64_t disk_before = dir_part_bytes(dir);
        tsdb_requant_stats dst = {0}, rst = {0};
        CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL | TSDB_REQUANT_DRY_RUN, NULL, NULL, &dst), 0);
        CHECK_EQ_I(dst.series_rewritten, 2);
        CHECK_EQ_I(dst.series_skipped, 1);
        CHECK(dst.bytes_after < dst.bytes_before);

        CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &rst), 0);
        CHECK_EQ_I(rst.series_rewritten, 2);
        CHECK_EQ_I(rst.series_skipped, 1);
        CHECK(rst.parts_rewritten >= 1);
        CHECK(rst.bytes_after < rst.bytes_before);
        uint64_t disk_after = dir_part_bytes(dir);
        CHECK(disk_after < disk_before);

        o.read_only = 1;
        CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);

        /* Verify LOSSY history starts at TSDB_LOSSY_TS_ALL so every row is documented. */
        tsdb_lossy hist[4];
        size_t hcnt = 0;
        CHECK_EQ_I(tsdb_series_lossy_history(db, s64, hist, 4, &hcnt), 0);
        CHECK_EQ_I(hcnt, 1);
        CHECK_EQ_I(hist[0].mode, cases[ci].cfg.mode);
        CHECK_EQ_I(hist[0].from_ts, TSDB_LOSSY_TS_ALL);

        /* Verify m.f64 within bound and query stats report lossy flag. */
        size_t rn = 0;
        tsdb_query_stats qst = {0};
        CHECK_EQ_I(read_all_rows_f64(db, s64, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
        CHECK_EQ_I(rn, N);
        CHECK(qst.lossy_flags != 0);
        double max_err64 = 0.0;
        for (size_t i = 0; i < N; i++) {
            double err = fabs(rv[i] - v64[i]);
            if (cases[ci].is_rel) {
                double lim = cases[ci].rel_bound * fabs(v64[i]);
                if (err > lim) {
                    fprintf(stderr, "FAIL %s f64 rel err %.12g > %.12g at %zu\n", cases[ci].label, err, lim, i);
                    g_fails++;
                    break;
                }
            } else {
                if (err > cases[ci].abs_bound) {
                    fprintf(stderr, "FAIL %s f64 abs err %.12g > %.12g at %zu\n", cases[ci].label, err,
                            cases[ci].abs_bound, i);
                    g_fails++;
                    break;
                }
            }
            if (err > max_err64)
                max_err64 = err;
        }

        /* Verify m.f32 within bound. */
        CHECK_EQ_I(read_all_rows_f64(db, s32, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
        CHECK_EQ_I(rn, N);
        CHECK(qst.lossy_flags != 0);
        double max_err32 = 0.0;
        for (size_t i = 0; i < N; i++) {
            double err = fabs(rv[i] - (double)v32[i]);
            if (cases[ci].is_rel) {
                double lim = cases[ci].rel_bound * fabs((double)v32[i]);
                if (err > lim) {
                    fprintf(stderr, "FAIL %s f32 rel err %.12g > %.12g at %zu\n", cases[ci].label, err, lim, i);
                    g_fails++;
                    break;
                }
            } else {
                if (err > cases[ci].abs_bound) {
                    fprintf(stderr, "FAIL %s f32 abs err %.12g > %.12g at %zu\n", cases[ci].label, err,
                            cases[ci].abs_bound, i);
                    g_fails++;
                    break;
                }
            }
            if (err > max_err32)
                max_err32 = err;
        }

        /* Verify untouched lossless sibling m.keep is still bit-exact. */
        CHECK_EQ_I(read_all_rows_f64(db, s_keep, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
        CHECK_EQ_I(rn, N);
        CHECK_EQ_I(qst.lossy_flags, 0);
        for (size_t i = 0; i < N; i++) {
            uint64_t a, b;
            memcpy(&a, &v64[i], 8);
            memcpy(&b, &rv[i], 8);
            if (a != b) {
                fprintf(stderr, "FAIL %s sibling lossless altered at %zu\n", cases[ci].label, i);
                g_fails++;
                break;
            }
        }
        CHECK_EQ_I(tsdb_close(db), 0);
        printf("  mode %-8s: %llu -> %llu bytes (disk %llu -> %llu), max_err f64=%.6g f32=%.6g: ok\n",
               cases[ci].label, (unsigned long long)rst.bytes_before, (unsigned long long)rst.bytes_after,
               (unsigned long long)disk_before, (unsigned long long)disk_after, max_err64, max_err32);
    }

    free(ts);
    free(v64);
    free(v32);
    free(rts);
    free(rv);
}

/* 3. --dry-run, D19 >10% range guard (refused without --force, allowed with --force), and live writer lock refusal. */
static void test_dry_run_d19_and_lock(const char *root)
{
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_d19", root);
    rm_rf(dir);

    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v && rts && rv);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
        v[i] = 10.0 + (double)i / (double)(N - 1); /* range exactly [10.0, 11.0] -> range = 1.0 */
    }

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s;
    CHECK_EQ_I(tsdb_series_create_ex(db, "g.narrow", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s), 0);
    CHECK_EQ_I(ins_f64(db, s, ts, v, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);

    /* Live writer lock refusal (both dry-run and real run). */
    tsdb_lossy bad_step = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &bad_step, TSDB_REQUANT_DRY_RUN, NULL, NULL, &st), TSDB_ERR_LOCKED);
    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &bad_step, 0, NULL, NULL, &st), TSDB_ERR_LOCKED);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* D19 guard: step 0.1 = 10% of range 1.0 (not > 10% -> allowed); bound 0.15 = 15% (> 10% -> refused). */
    tsdb_lossy over_bound = {.mode = TSDB_LOSSY_BOUND, .band = 0.15, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &over_bound, TSDB_REQUANT_DRY_RUN, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(st.series_guard_fail, 1);
    CHECK(!has_lossy_file(dir));

    /* Real run without --force also refused with zero disk modifications. */
    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &over_bound, 0, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(st.series_guard_fail, 1);
    CHECK(!has_lossy_file(dir));

    /* step10:0 (step 1.0 = 100% > 10%) refused without --force, allowed with --force. */
    tsdb_lossy huge_step = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &huge_step, TSDB_REQUANT_DRY_RUN, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(st.series_guard_fail, 1);
    CHECK(!has_lossy_file(dir));

    CHECK_EQ_I(tsdb_requantize(dir, "g.narrow", &huge_step, TSDB_REQUANT_FORCE, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 1);
    CHECK(has_lossy_file(dir));

    /* Verify rows were rounded to integer grid (step 1.0: only 10.0 or 11.0). */
    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    size_t rn = 0;
    CHECK_EQ_I(read_all_rows_f64(db, s, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
    CHECK_EQ_I(rn, N);
    for (size_t i = 0; i < N; i++)
        CHECK(rv[i] == 10.0 || rv[i] == 11.0);
    CHECK_EQ_I(tsdb_close(db), 0);

    free(ts);
    free(v);
    free(rts);
    free(rv);
    printf("  dry-run + D19 >10%% guard + writer lock refusal: ok\n");
}

/* 4. Multi-part partition with overlaps/tombstones, multi-entry coarser history, and tighter --spec refusal. */
static void test_multipart_tombstones_and_history(const char *root)
{
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_multi", root);
    rm_rf(dir);

    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v1 = malloc(N * sizeof *v1);
    double *v2 = malloc(N * sizeof *v2);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v1 && v2 && rts && rv);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
        v1[i] = 50.0 + (double)(i % 100) * 0.1234;
        v2[i] = 50.0 + (double)(i % 100) * 0.5678;
    }

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s;
    CHECK_EQ_I(tsdb_series_create_ex(db, "mp.s", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s), 0);
    /* Write two overlapping parts in the same partition + delete a range. */
    CHECK_EQ_I(ins_f64(db, s, ts, v1, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(ins_f64(db, s, ts + 1000, v2 + 1000, 1000), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_delete_range(db, s, ts[100], ts[200]), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    /* Active-setting requantize (no spec): when history already covers ALL (step10:1 then step10:2),
     * zero rows are re-quantized and history stays untouched. Test both that case AND a lossless prefix. */
    tsdb_lossy coarse = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = ts[1000]};
    tsdb_lossy fine = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = ts[3000]};
    int64_t fine_eff = 0;
    CHECK_EQ_I(tsdb_series_set_lossy(db, s, &coarse, NULL), 0);
    CHECK_EQ_I(tsdb_series_set_lossy(db, s, &fine, &fine_eff), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Conflicting --spec (finer, coarser, or different mode) must be refused even WITH --force. */
    tsdb_lossy tighter = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy coarser = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy rel = {.mode = TSDB_LOSSY_MANTISSA, .exp = 8, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", &tighter, 0, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", &tighter, TSDB_REQUANT_FORCE, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", &coarser, TSDB_REQUANT_FORCE, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", &rel, TSDB_REQUANT_FORCE, NULL, NULL, &st), TSDB_ERR_INVALID);

    /* Active-history requantize (no spec) quantizes only the lossless prefix [0, ts[1000]) using the
     * ACTIVE (last) setting step10:2, preserves rows >= ts[1000] verbatim, preserves tombstones, and
     * updates LOSSY to [{ALL, step10:2}, {ts[1000], step10:1}, {fine_eff, step10:2}]. */
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", NULL, 0, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 1);

    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    size_t hcnt = 0;
    tsdb_lossy hist[4];
    CHECK_EQ_I(tsdb_series_lossy_history(db, s, hist, 4, &hcnt), 0);
    CHECK_EQ_I(hcnt, 3);
    CHECK_EQ_I(hist[0].from_ts, TSDB_LOSSY_TS_ALL);
    CHECK_EQ_I(hist[0].exp, 2);
    CHECK_EQ_I(hist[1].from_ts, ts[1000]);
    CHECK_EQ_I(hist[1].exp, 1);
    CHECK_EQ_I(hist[2].from_ts, fine_eff);
    CHECK_EQ_I(hist[2].exp, 2);
    size_t rn = 0;
    CHECK_EQ_I(read_all_rows_f64(db, s, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
    CHECK_EQ_I(rn, N - 100);
    for (size_t i = 0; i < rn; i++) {
        CHECK(!(rts[i] >= ts[100] && rts[i] < ts[200]));
        size_t idx = (size_t)((rts[i] - ts[0]) / 1000LL);
        double orig = (idx >= 1000 && idx < 2000) ? v2[idx] : v1[idx];
        if (rts[i] < ts[1000]) {
            CHECK(fabs(rv[i] - orig) <= 0.0051);
        } else {
            /* Rows written >= ts[1000] were untouched verbatim. */
            uint64_t a, b;
            memcpy(&a, &orig, 8);
            memcpy(&b, &rv[i], 8);
            CHECK(a == b);
        }
    }
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Second run must be an idempotent no-op (0 parts rewritten). */
    CHECK_EQ_I(tsdb_requantize(dir, "mp.s", NULL, 0, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 0);
    CHECK_EQ_I(st.parts_rewritten, 0);

    free(ts);
    free(v1);
    free(v2);
    free(rts);
    free(rv);
    printf("  multi-part + tombstones + lossless-prefix + conflicting-spec refusal: ok\n");
}

/* 4b. Adversarial BOUND-at-ingest (90-row batches on slow ramp) + rerun never exceeds declared band,
 *     and multi-volume --all D19 guard never partially modifies volume 0 when volume 1 fails. */
static void test_bound_no_drift_and_multivol_d19(const char *root)
{
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_bound_nodrift", root);
    rm_rf(dir);

    enum { N = 8192 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v && rts && rv);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
        v[i] = 100.0 + (double)i * 0.0001; /* slow ramp from Claude review repro */
    }

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s;
    tsdb_lossy bcfg = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_series_create_lossy(db, "b.ramp", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &bcfg, &s), 0);
    for (size_t pos = 0; pos < N; pos += 90) {
        size_t chunk = (N - pos < 90) ? (N - pos) : 90;
        CHECK_EQ_I(ins_f64(db, s, ts + pos, v + pos, chunk), 0);
    }
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 0);
    CHECK_EQ_I(st.parts_rewritten, 0);

    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    size_t rn = 0;
    CHECK_EQ_I(read_all_rows_f64(db, s, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
    CHECK_EQ_I(rn, N);
    double max_err = 0.0;
    for (size_t i = 0; i < N; i++) {
        double e = fabs(rv[i] - v[i]);
        if (e > max_err)
            max_err = e;
        CHECK(e <= 0.050001);
    }
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Multi-volume --all D19 guard: vol 0 has wide range (safe), vol 1 has narrow range (fails D19). */
    char mdir[1152], v2dir[1152];
    snprintf(mdir, sizeof mdir, "%s/t_mvd19", root);
    snprintf(v2dir, sizeof v2dir, "%s/t_mvd19_v2", root);
    rm_rf(mdir);
    rm_rf(v2dir);
    o.read_only = 0;
    CHECK_EQ_I(tsdb_open(mdir, &o, &db), 0);
    uint32_t v2idx = 0;
    CHECK_EQ_I(tsdb_volume_add(db, v2dir, &v2idx), 0);
    tsdb_sid s0, s1;
    CHECK_EQ_I(tsdb_series_create_ex(db, "mv.wide", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s0), 0);
    CHECK_EQ_I(tsdb_series_create_ex(db, "mv.narrow", TSDB_FLOAT64, v2dir, TSDB_SERIES_UNIQUE_TS, &s1), 0);
    double *vw = malloc(N * sizeof *vw);
    double *vn = malloc(N * sizeof *vn);
    CHECK(vw && vn);
    for (size_t i = 0; i < N; i++) {
        vw[i] = (double)i * (100.0 / (double)(N - 1)); /* range 100.0 -> step 1.0 = 1% (ok) */
        vn[i] = 10.0 + (double)i * (1.0 / (double)(N - 1)); /* range 1.0 -> step 1.0 = 100% (refused) */
    }
    CHECK_EQ_I(ins_f64(db, s0, ts, vw, N), 0);
    CHECK_EQ_I(ins_f64(db, s1, ts, vn, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    tsdb_lossy step1 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_requantize(mdir, NULL, &step1, TSDB_REQUANT_ALL, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(st.series_guard_fail, 1);
    CHECK_EQ_I(st.parts_rewritten, 0);
    CHECK(!has_lossy_file(mdir));
    CHECK(!has_lossy_file(v2dir));

    /* Verify vol 0 remained bit-exact untouched. */
    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(mdir, &o, &db), 0);
    CHECK_EQ_I(read_all_rows_f64(db, s0, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
    CHECK_EQ_I(rn, N);
    for (size_t i = 0; i < N; i++) {
        uint64_t a, b;
        memcpy(&a, &vw[i], 8);
        memcpy(&b, &rv[i], 8);
        CHECK(a == b);
    }
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Series switched back to NONE ({t0, STEP10:1}, {t1, NONE}) must be skipped (never rounded by --all). */
    char ndir[1152];
    snprintf(ndir, sizeof ndir, "%s/t_back_none", root);
    rm_rf(ndir);
    o.read_only = 0;
    CHECK_EQ_I(tsdb_open(ndir, &o, &db), 0);
    tsdb_sid snone;
    CHECK_EQ_I(tsdb_series_create_ex(db, "bn.s", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &snone), 0);
    CHECK_EQ_I(ins_f64(db, snone, ts, vn, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    tsdb_lossy l_on = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = ts[1000]};
    tsdb_lossy l_off = {.mode = TSDB_LOSSY_NONE, .from_ts = TSDB_LOSSY_TS_NOW};
    CHECK_EQ_I(tsdb_series_set_lossy(db, snone, &l_on, NULL), 0);
    CHECK_EQ_I(tsdb_series_set_lossy(db, snone, &l_off, NULL), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    CHECK_EQ_I(tsdb_requantize(ndir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 0);
    CHECK_EQ_I(st.parts_rewritten, 0);
    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(ndir, &o, &db), 0);
    CHECK_EQ_I(read_all_rows_f64(db, snone, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
    CHECK_EQ_I(rn, N);
    for (size_t i = 0; i < N; i++) {
        uint64_t a, b;
        memcpy(&a, &vn[i], 8);
        memcpy(&b, &rv[i], 8);
        CHECK(a == b);
    }
    tsdb_lossy hback[4];
    size_t hbc = 0;
    CHECK_EQ_I(tsdb_series_lossy_history(db, snone, hback, 4, &hbc), 0);
    CHECK_EQ_I(hbc, 2);
    CHECK_EQ_I(hback[1].mode, TSDB_LOSSY_NONE);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Constant series (0.04) with step10:1 triggers D19 guard without --force, allowed with --force. */
    char cdir[1152], edir[1152];
    snprintf(cdir, sizeof cdir, "%s/t_const_d19", root);
    snprintf(edir, sizeof edir, "%s/t_empty_dir", root);
    rm_rf(cdir);
    rm_rf(edir);
    CHECK_EQ_I(mkdir(edir, 0755), 0);
    tsdb_lossy s10_1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_requantize(edir, NULL, &s10_1, TSDB_REQUANT_ALL, NULL, NULL, &st), TSDB_ERR_NOTFOUND);
    char emeta[1200];
    snprintf(emeta, sizeof emeta, "%s/META", edir);
    CHECK(access(emeta, F_OK) != 0);

    o.read_only = 0;
    CHECK_EQ_I(tsdb_open(cdir, &o, &db), 0);
    tsdb_sid sc;
    CHECK_EQ_I(tsdb_series_create_ex(db, "c.const", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &sc), 0);
    for (size_t i = 0; i < N; i++)
        vn[i] = 0.04;
    CHECK_EQ_I(ins_f64(db, sc, ts, vn, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);
    CHECK_EQ_I(tsdb_requantize(cdir, "c.const", &s10_1, TSDB_REQUANT_DRY_RUN, NULL, NULL, &st), TSDB_ERR_INVALID);
    CHECK_EQ_I(st.series_guard_fail, 1);
    CHECK_EQ_I(tsdb_requantize(cdir, "c.const", &s10_1, TSDB_REQUANT_FORCE, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.series_rewritten, 1);

    free(vw);
    free(vn);
    free(ts);
    free(v);
    free(rts);
    free(rv);
    printf("  BOUND no-drift (max_err=%.6g) + multi-vol D19 + back-to-NONE + const D19 + empty-dir: ok\n", max_err);
}

/* 5. Settled .ec part is cleanly skipped and counted without modifying it. */
static void test_ec_part_skipped(const char *root)
{
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_ec", root);
    rm_rf(dir);

    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    CHECK(ts && v);
    for (size_t i = 0; i < N; i++)
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
    fill_signal_f64(v, N, 77);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s;
    CHECK_EQ_I(tsdb_series_create_ex(db, "ec.s", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s), 0);
    CHECK_EQ_I(ins_f64(db, s, ts, v, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    tsdb_lossy cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_NOW};
    CHECK_EQ_I(tsdb_series_set_lossy(db, s, &cfg, NULL), 0);

    eng *e = tsdb_test_engine(db, 0);
    CHECK(e != NULL);
    size_t nmarked = tsdb_test_mark_ec(db, EC_MARK_EC, pick_all_parts, NULL);
    CHECK(nmarked >= 1);

    tsdb_requant_stats st = {0};
    CHECK_EQ_I(lossy_requantize_eng(e, 0, true, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK_EQ_I(st.ec_parts_skipped, nmarked);
    CHECK_EQ_I(st.parts_rewritten, 0);
    CHECK_EQ_I(st.series_rewritten, 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    free(ts);
    free(v);
    printf("  settled .ec parts skipped cleanly: ok\n");
}

/* 6. crashfs power-loss sweep across requantize (both active-setting and --spec META->LOSSY->part). */
static int crashfs_child(const char *dir, int mode)
{
    tsdb_lossy spec = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    int rc = mode == 0 ? tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, NULL)
                       : tsdb_requantize(dir, "cf.lossy", &spec, 0, NULL, NULL, NULL);
    if (rc != 0)
        return 2;
    exit(0); /* run crashfs at-exit destructor */
}

#ifndef __APPLE__
static int run_crashfs_child(const char *dir, int mode, int warmup, int seed)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", CRASHFS_SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int dn = open("/dev/null", O_WRONLY);
        if (dn >= 0) {
            dup2(dn, 1);
            dup2(dn, 2);
            close(dn);
        }
        execl(SELF_EXE, "test_requantize", mode == 0 ? "--child0" : "--child1", dir, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid)
        return -1;
    if (WIFEXITED(st))
        return WEXITSTATUS(st);
    return 100 + WTERMSIG(st);
}

static void test_crashfs_sweep_one(const char *root, int mode)
{
    if (!CRASHFS_SHIM[0] || access(CRASHFS_SHIM, R_OK) != 0) {
        printf("  crashfs requantize sweep (mode %d): skipped (%s not built)\n", mode, CRASHFS_SHIM);
        return;
    }
    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v && rts && rv);
    for (size_t i = 0; i < N; i++)
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
    if (mode == 0)
        fill_signal_f64(v, N, 55);
    else
        fill_ramp_f64(v, N);

    char cdir[1152];
    snprintf(cdir, sizeof cdir, "%s/t_crashfs_%d", root, mode);
    int steps = 0, seen_old = 0, seen_new = 0, consec_ok = 0;
    for (int w = 0; w < 160; w++) {
        rm_rf(cdir);
        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 1;
        o.merge_threads = 0;
        tsdb *db = NULL;
        CHECK_EQ_I(tsdb_open(cdir, &o, &db), 0);
        tsdb_sid sl, sk;
        CHECK_EQ_I(tsdb_series_create_ex(db, "cf.lossy", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &sl), 0);
        CHECK_EQ_I(tsdb_series_create_ex(db, "cf.keep", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &sk), 0);
        CHECK_EQ_I(ins_f64(db, sl, ts, v, N), 0);
        CHECK_EQ_I(ins_f64(db, sk, ts, v, N), 0);
        CHECK_EQ_I(tsdb_flush(db), 0);
        if (mode == 0) {
            tsdb_lossy cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_NOW};
            CHECK_EQ_I(tsdb_series_set_lossy(db, sl, &cfg, NULL), 0);
        }
        CHECK_EQ_I(tsdb_close(db), 0);

        int ex = run_crashfs_child(cdir, mode, w, 200 + mode * 1000 + w);
        CHECK(ex == 0 || ex == 99 || ex >= 100);
        steps++;

        /* Recover cleanly (writer open cleans any tmp_ / LOSSY.tmp / covered source parts). */
        CHECK_EQ_I(tsdb_open(cdir, &o, &db), 0);
        size_t rn = 0;
        tsdb_lossy cur;
        CHECK_EQ_I(tsdb_series_lossy(db, sl, &cur), 0);
        CHECK_EQ_I(read_all_rows_f64(db, sl, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
        CHECK_EQ_I(rn, N);
        bool all_exact = true;
        double bound = 0.0501;
        for (size_t i = 0; i < N; i++) {
            uint64_t a, b;
            memcpy(&a, &v[i], 8);
            memcpy(&b, &rv[i], 8);
            if (a != b)
                all_exact = false;
            CHECK(a == b || fabs(rv[i] - v[i]) <= bound);
        }
        if (all_exact)
            seen_old++;
        else {
            seen_new++;
            /* If quantized rows are visible, LOSSY MUST document the lossy setting honestly! */
            CHECK(cur.mode != TSDB_LOSSY_NONE);
            CHECK_EQ_I(cur.from_ts, TSDB_LOSSY_TS_ALL);
        }

        /* Untouched lossless sibling must always be exact. */
        CHECK_EQ_I(read_all_rows_f64(db, sk, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
        CHECK_EQ_I(rn, N);
        for (size_t i = 0; i < N; i++) {
            uint64_t a, b;
            memcpy(&a, &v[i], 8);
            memcpy(&b, &rv[i], 8);
            if (a != b) {
                fprintf(stderr, "FAIL crashfs mode %d w=%d sibling corrupted at %zu\n", mode, w, i);
                g_fails++;
                break;
            }
        }
        CHECK_EQ_I(tsdb_close(db), 0);

        /* Crash-then-rerun check: re-running requantize after recovery must never exceed declared bound. */
        if (mode == 1) {
            tsdb_lossy spec = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
            CHECK_EQ_I(tsdb_requantize(cdir, "cf.lossy", &spec, 0, NULL, NULL, NULL), 0);
            o.read_only = 1;
            CHECK_EQ_I(tsdb_open(cdir, &o, &db), 0);
            CHECK_EQ_I(read_all_rows_f64(db, sl, 0, INT64_MAX, rts, rv, N, &rn, NULL), 0);
            CHECK_EQ_I(rn, N);
            for (size_t i = 0; i < N; i++)
                CHECK(fabs(rv[i] - v[i]) <= bound);
            CHECK_EQ_I(tsdb_close(db), 0);
            o.read_only = 0;
        }

        if (!all_exact && ex == 0) {
            if (++consec_ok >= 3)
                break;
        } else {
            consec_ok = 0;
        }
    }
    free(ts);
    free(v);
    free(rts);
    free(rv);
    CHECK(seen_new > 0);
    printf("  crashfs requantize sweep (%s, %d steps: old=%d new=%d): ok\n",
           mode == 0 ? "active" : "spec+META+LOSSY", steps, seen_old, seen_new);
}
#else
static void test_crashfs_sweep_one(const char *root, int mode)
{
    (void)root;
    printf("  crashfs requantize sweep (mode %d): skipped (Linux only)\n", mode);
}
#endif

/* 7. CLI `tsdb DIR requantize` end-to-end test. */
static int run_cli(char *const argv[])
{
    pid_t pid = fork();
    if (pid == 0) {
        int dn = open("/dev/null", O_WRONLY);
        if (dn >= 0) {
            dup2(dn, 1);
            dup2(dn, 2);
            close(dn);
        }
        execv(argv[0], argv);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid)
        return -1;
    return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
}

static void test_cli_end_to_end(const char *root)
{
    if (!CLI_BIN[0] || access(CLI_BIN, X_OK) != 0) {
        printf("  CLI requantize end-to-end: skipped (%s not executable)\n", CLI_BIN);
        return;
    }
    char dir[1152];
    snprintf(dir, sizeof dir, "%s/t_cli", root);
    rm_rf(dir);

    enum { N = 4096 };
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v && rts && rv);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL;
        v[i] = 20.0 + (double)i / (double)(N - 1); /* range [20.0, 21.0] */
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_sid s, sn;
    CHECK_EQ_I(tsdb_series_create_ex(db, "cli.s", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &s), 0);
    CHECK_EQ_I(tsdb_series_create_ex(db, "cli.narrow", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &sn), 0);
    CHECK_EQ_I(ins_f64(db, s, ts, v, N), 0);
    CHECK_EQ_I(ins_f64(db, sn, ts, v, N), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* dry-run with D19 >10% (bound:0.5 on range 1.0) must fail without --force. */
    char *a_guard[] = {CLI_BIN, dir, "requantize", "cli.s", "--spec", "bound:0.5", "--dry-run", NULL};
    CHECK(run_cli(a_guard) != 0);
    CHECK(!has_lossy_file(dir));

    /* --dry-run with safe step (step10:2 = 0.01 = 1% of range) succeeds without creating LOSSY. */
    char *a_dry[] = {CLI_BIN, dir, "requantize", "cli.s", "--spec", "step10:2", "--dry-run", NULL};
    CHECK_EQ_I(run_cli(a_dry), 0);
    CHECK(!has_lossy_file(dir));

    /* single-series --spec step10:2 applies cleanly to cli.s (leaving cli.narrow lossless). */
    char *a_run[] = {CLI_BIN, dir, "requantize", "cli.s", "--spec", "step10:2", NULL};
    CHECK_EQ_I(run_cli(a_run), 0);
    CHECK(has_lossy_file(dir));

    /* conflicting --spec step10:0 --force on already-lossy cli.s MUST fail. */
    char *a_conflict[] = {CLI_BIN, dir, "requantize", "cli.s", "--spec", "step10:0", "--force", NULL};
    CHECK(run_cli(a_conflict) != 0);

    o.read_only = 1;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    size_t rn = 0;
    tsdb_query_stats qst = {0};
    CHECK_EQ_I(read_all_rows_f64(db, s, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
    CHECK_EQ_I(rn, N);
    CHECK(qst.lossy_flags != 0);
    for (size_t i = 0; i < N; i++)
        CHECK(fabs(rv[i] - v[i]) <= 0.0051);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* --force overrides D19 guard on lossless cli.narrow. */
    char *a_force[] = {CLI_BIN, dir, "requantize", "cli.narrow", "--spec", "step10:0", "--force", NULL};
    CHECK_EQ_I(run_cli(a_force), 0);

    free(ts);
    free(v);
    free(rts);
    free(rv);
    printf("  CLI `tsdb DIR requantize` end-to-end: ok\n");
}

/* Verify offline tsdb_requantize preserves LOSSY_REC_RULE and LOSSY_REC_RULE_DROP records in
 * causal S3 order across reopen (active future rules, dropped rules, single & stacked EXISTING
 * rules, future+EXISTING combinations, and EXISTING mode-NONE --spec conflict refusal). */
static void test_rules_preserved_across_requantize(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/rules_requant", root);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);

    const size_t N = 200;
    int64_t *ts = malloc(N * sizeof *ts);
    double *v = malloc(N * sizeof *v);
    int64_t *rts = malloc(N * sizeof *rts);
    double *rv = malloc(N * sizeof *rv);
    CHECK(ts && v && rts && rv);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1000000 + (int64_t)i * 1000;
        v[i] = 10.0 + (double)i * 0.5 + 0.0137;
    }

    /* 1. Series created BEFORE any rule (will receive stacked EXISTING rules). */
    tsdb_sid s_ex = 0, s_none = 0;
    CHECK_EQ_I(tsdb_series_create(db, "exist.a", TSDB_FLOAT64, NULL, &s_ex), 0);
    CHECK_EQ_I(tsdb_series_create(db, "none.a", TSDB_FLOAT64, NULL, &s_none), 0);
    CHECK_EQ_I(ins_f64(db, s_ex, ts, v, N), 0);
    CHECK_EQ_I(ins_f64(db, s_none, ts, v, N), 0);

    /* 2. Add a future-only rule (temp.*) with explicit from_ts > TSDB_LOSSY_TS_ALL, and a rule we'll drop. */
    uint64_t r_temp = 0, r_drop = 0, r_ex1 = 0, r_ex2 = 0, r_none = 0;
    tsdb_lossy cfg_temp = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = 1050000};
    tsdb_lossy cfg_drop = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "temp.", &cfg_temp, 0, &r_temp), 0);
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "drop.", &cfg_drop, 0, &r_drop), 0);
    CHECK_EQ_I(tsdb_lossy_rule_drop(db, 0, r_drop), 0);

    /* 3. Create series after rules: temp.s matches active future rule r_temp; drop.s does NOT match dropped r_drop. */
    tsdb_sid s_temp = 0, s_drop = 0;
    CHECK_EQ_I(tsdb_series_create(db, "temp.s", TSDB_FLOAT64, NULL, &s_temp), 0);
    CHECK_EQ_I(tsdb_series_create(db, "drop.s", TSDB_FLOAT64, NULL, &s_drop), 0);
    CHECK_EQ_I(ins_f64(db, s_temp, ts, v, N), 0);
    CHECK_EQ_I(ins_f64(db, s_drop, ts, v, N), 0);

    /* 4. Add stacked EXISTING rules on exist.* (T1 STEP10(2) -> T2 STEP10(1)), a coarser EXISTING rule on temp.*,
     *    and an EXISTING mode-NONE rule on none.* (which must refuse --spec to avoid reopen understatement). */
    tsdb_lossy cfg_ex1 = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = 1100000};
    tsdb_lossy cfg_ex2 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = 1150000};
    tsdb_lossy cfg_none = {.mode = TSDB_LOSSY_NONE, .from_ts = 1100000};
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "exist.", &cfg_ex1, TSDB_LOSSY_RULE_EXISTING, &r_ex1),
               0);
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "exist.", &cfg_ex2, TSDB_LOSSY_RULE_EXISTING, &r_ex2),
               0);
    uint64_t r_temp_ex = 0;
    CHECK_EQ_I(
        tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "temp.", &cfg_ex2, TSDB_LOSSY_RULE_EXISTING, &r_temp_ex), 0);
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "none.", &cfg_none, TSDB_LOSSY_RULE_EXISTING, &r_none),
               0);

    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* 5. Refuses --spec on none.a (EXISTING mode-NONE rule conflict). */
    tsdb_lossy spec1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1};
    CHECK_EQ_I(tsdb_requantize(dir, "none.a", &spec1, 0, NULL, NULL, NULL), TSDB_ERR_INVALID);

    /* 6. Run offline requantize --all: must rewrite lossless prefixes of exist.a and temp.s, skip drop.s & none.a,
     *    and preserve all active rules + drops cleanly. */
    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK(st.series_rewritten >= 2);

    /* 7. Reopen DB writable: must succeed without CORRUPT, list all 5 active rules (not r_drop), match new series
     *    against active rules, and preserve exact histories & bounded values. */
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);

    tsdb_lossy_rule rules[16];
    size_t nr = 0;
    CHECK_EQ_I(tsdb_lossy_rule_list(db, 0, rules, 16, &nr), 0);
    CHECK_EQ_I(nr, 5);
    for (size_t i = 0; i < nr; i++)
        CHECK(rules[i].id != r_drop);

    /* Verify histories on reopen match:
     *   exist.a: [ (ALL, STEP10(1)), (1100000, STEP10(2)), (1150000, STEP10(1)) ]
     *   temp.s:  [ (ALL, STEP10(1)), (1050000, STEP10(2)), (1150000, STEP10(1)) ]
     *   drop.s:  lossless (0 entries) */
    tsdb_lossy hist[8];
    size_t nh = 0;
    CHECK_EQ_I(tsdb_series_lossy_history(db, s_ex, hist, 8, &nh), 0);
    CHECK_EQ_I(nh, 3);
    CHECK(hist[0].from_ts == TSDB_LOSSY_TS_ALL && hist[0].mode == TSDB_LOSSY_STEP10 && hist[0].exp == 1);
    CHECK(hist[1].from_ts == 1100000 && hist[1].mode == TSDB_LOSSY_STEP10 && hist[1].exp == 2);
    CHECK(hist[2].from_ts == 1150000 && hist[2].mode == TSDB_LOSSY_STEP10 && hist[2].exp == 1);

    CHECK_EQ_I(tsdb_series_lossy_history(db, s_temp, hist, 8, &nh), 0);
    CHECK_EQ_I(nh, 3);
    CHECK(hist[0].from_ts == TSDB_LOSSY_TS_ALL && hist[0].mode == TSDB_LOSSY_STEP10 && hist[0].exp == 1);
    CHECK(hist[1].from_ts == 1050000 && hist[1].mode == TSDB_LOSSY_STEP10 && hist[1].exp == 2);
    CHECK(hist[2].from_ts == 1150000 && hist[2].mode == TSDB_LOSSY_STEP10 && hist[2].exp == 1);

    CHECK_EQ_I(tsdb_series_lossy_history(db, s_drop, hist, 8, &nh), 0);
    CHECK_EQ_I(nh, 0);

    /* Newly created series after reopen must still inherit active rules and ignore dropped r_drop. */
    tsdb_sid s_new_temp = 0, s_new_drop = 0;
    CHECK_EQ_I(tsdb_series_create(db, "temp.after", TSDB_FLOAT64, NULL, &s_new_temp), 0);
    CHECK_EQ_I(tsdb_series_create(db, "drop.after", TSDB_FLOAT64, NULL, &s_new_drop), 0);
    tsdb_lossy cur = {0};
    CHECK_EQ_I(tsdb_series_lossy(db, s_new_temp, &cur), 0);
    CHECK(cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1); /* newest matching rule r_temp_ex wins */
    CHECK_EQ_I(tsdb_series_lossy(db, s_new_drop, &cur), 0);
    CHECK(cur.mode == TSDB_LOSSY_NONE);

    /* Verify rows of exist.a are within ±0.05 on [0, 1100000) and drop.s is bit-identical lossless. */
    size_t rn = 0;
    tsdb_query_stats qst = {0};
    CHECK_EQ_I(read_all_rows_f64(db, s_ex, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
    CHECK_EQ_I(rn, N);
    for (size_t i = 0; i < N; i++)
        CHECK(fabs(rv[i] - v[i]) <= 0.0501);
    CHECK_EQ_I(read_all_rows_f64(db, s_drop, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
    CHECK_EQ_I(rn, N);
    CHECK(memcmp(rv, v, N * sizeof(double)) == 0);

    CHECK_EQ_I(tsdb_close(db), 0);

    /* 8. Regression for mixed history with EXISTING mode-NONE rule (explicit T0, INT64_MIN+1, and TS_NOW)
     *    followed by a later lossy setting: must refuse (with --spec, without --spec, and with differing
     *    active setting) rather than corrupting LOSSY or understating stored error on reopen. */
    for (int variant = 0; variant < 3; variant++) {
        char mdir[1024];
        snprintf(mdir, sizeof mdir, "%s/rules_mixed_none_%d", root, variant);
        CHECK_EQ_I(tsdb_open(mdir, &o, &db), 0);
        tsdb_sid sm = 0, sm2 = 0;
        CHECK_EQ_I(tsdb_series_create(db, "mix.s", TSDB_FLOAT64, NULL, &sm), 0);
        CHECK_EQ_I(tsdb_series_create(db, "mix.s2", TSDB_FLOAT64, NULL, &sm2), 0);
        CHECK_EQ_I(ins_f64(db, sm, ts, v, N), 0);
        CHECK_EQ_I(ins_f64(db, sm2, ts, v, N), 0);

        uint64_t rn_id = 0;
        int64_t r_ft = variant == 0 ? 1050000 : (variant == 1 ? (INT64_MIN + 1) : TSDB_LOSSY_TS_NOW);
        tsdb_lossy rnone = {.mode = TSDB_LOSSY_NONE, .from_ts = r_ft};
        CHECK_EQ_I(
            tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "mix.", &rnone, TSDB_LOSSY_RULE_EXISTING, &rn_id), 0);
        /* Coarser explicit setting after the NONE rule. */
        tsdb_lossy l1 = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = variant == 2 ? TSDB_LOSSY_TS_NOW : 1100000};
        CHECK_EQ_I(tsdb_series_set_lossy(db, sm, &l1, NULL), 0);
        CHECK_EQ_I(tsdb_series_set_lossy(db, sm2, &l1, NULL), 0);
        tsdb_lossy cur2 = {0};
        CHECK_EQ_I(tsdb_series_lossy(db, sm2, &cur2), 0);
        tsdb_lossy l2 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = cur2.from_ts + 50000};
        CHECK_EQ_I(tsdb_series_set_lossy(db, sm2, &l2, NULL), 0);
        CHECK_EQ_I(tsdb_flush(db), 0);
        CHECK_EQ_I(tsdb_close(db), 0);

        /* Default (no --spec), matching --spec, differing active setting, and --all must all refuse cleanly. */
        CHECK_EQ_I(tsdb_requantize(mdir, "mix.s", NULL, 0, NULL, NULL, NULL), TSDB_ERR_INVALID);
        tsdb_lossy sp2 = {.mode = TSDB_LOSSY_STEP10, .exp = 2};
        CHECK_EQ_I(tsdb_requantize(mdir, "mix.s", &sp2, 0, NULL, NULL, NULL), TSDB_ERR_INVALID);
        CHECK_EQ_I(tsdb_requantize(mdir, "mix.s2", NULL, 0, NULL, NULL, NULL), TSDB_ERR_INVALID);
        CHECK_EQ_I(tsdb_requantize(mdir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, NULL), TSDB_ERR_INVALID);

        /* Reopen must succeed cleanly with original histories & exact raw data intact. */
        CHECK_EQ_I(tsdb_open(mdir, &o, &db), 0);
        CHECK_EQ_I(tsdb_series_lossy_history(db, sm, hist, 8, &nh), 0);
        CHECK_EQ_I(nh, 2);
        CHECK(hist[0].mode == TSDB_LOSSY_NONE);
        if (variant != 2)
            CHECK(hist[0].from_ts == r_ft);
        CHECK(hist[1].mode == TSDB_LOSSY_STEP10 && hist[1].exp == 2 && hist[1].from_ts > hist[0].from_ts);
        CHECK_EQ_I(read_all_rows_f64(db, sm, 0, INT64_MAX, rts, rv, N, &rn, &qst), 0);
        CHECK_EQ_I(rn, N);
        CHECK(memcmp(rv, v, N * sizeof(double)) == 0);
        CHECK_EQ_I(tsdb_close(db), 0);
    }

    free(ts);
    free(v);
    free(rts);
    free(rv);
    printf("  rules preserved across requantize & reopen: ok\n");
}

/* Phase E1: declared filter series are skipped cleanly during requantize, and 40-byte filter records +
 * filter rules (with max_gap_ms) are preserved verbatim when rewriting LOSSY. */
static void test_filter_series_skipped_and_preserved(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/flt_skip", root);
    rm_rf(dir);
    mkdir(dir, 0755);

    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_ms = 3600000;
    o.fsync = 1;
    tsdb *db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);

    tsdb_lossy fcfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 60000};
    tsdb_lossy qcfg = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_NOW};
    tsdb_lossy rcfg = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.2, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 5000};
    tsdb_sid s_flt = 0, s_q = 0;
    uint64_t r_flt = 0;
    CHECK_EQ_I(tsdb_series_create_lossy(db, "flt.s1", TSDB_FLOAT64, NULL, 0, &fcfg, &s_flt), 0);
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "sdrule/", &rcfg, 0, &r_flt), 0);
    CHECK_EQ_I(tsdb_series_create(db, "q.s1", TSDB_FLOAT64, NULL, &s_q), 0);

    int64_t ts[4] = {1000, 2000, 3000, 4000};
    double vs[4] = {1.23456, 2.34567, 3.45678, 4.56789};
    tsdb_values cv = {.type = TSDB_FLOAT64, .values = vs, .valid = NULL};
    CHECK_EQ_I(tsdb_insert_series_values(db, s_flt, ts, &cv, 4), 0);
    CHECK_EQ_I(tsdb_insert_series_values(db, s_q, ts, &cv, 4), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    CHECK_EQ_I(tsdb_series_set_lossy(db, s_q, &qcfg, NULL), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    tsdb_requant_stats st = {0};
    CHECK_EQ_I(tsdb_requantize(dir, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st), 0);
    CHECK_EQ_I((int)st.series_rewritten, 1);
    CHECK_EQ_I((int)st.series_skipped, 1);

    db = NULL;
    CHECK_EQ_I(tsdb_open(dir, &o, &db), 0);
    tsdb_lossy got = {0};
    CHECK_EQ_I(tsdb_series_lossy(db, s_flt, &got), 0);
    CHECK(got.mode == TSDB_LOSSY_DEADBAND && got.band == 0.5 && got.max_gap_ms == 60000);
    tsdb_lossy_rule rl[4];
    size_t rn = 0;
    CHECK_EQ_I(tsdb_lossy_rule_list(db, 0, rl, 4, &rn), 0);
    CHECK_EQ_I((int)rn, 1);
    CHECK(rl[0].cfg.mode == TSDB_LOSSY_SWINGDOOR && rl[0].cfg.band == 0.2 && rl[0].cfg.max_gap_ms == 5000);
    CHECK_EQ_I(tsdb_close(db), 0);

    /* Regression: future-only DEADBAND rule with explicit from_ts T -> matching series inherits rule-derived e[0]
     * -> later set to STEP10 -> requantize --all must emit a valid 40-byte filter record for e[0] and reopen cleanly! */
    char dir2[1024];
    snprintf(dir2, sizeof dir2, "%s/filter_rule_then_step", root);
    db = NULL;
    CHECK_EQ_I(tsdb_open(dir2, &o, &db), 0);
    tsdb_lossy db_rcfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.25, .from_ts = 2500, .max_gap_ms = 15000};
    uint64_t r_db = 0;
    CHECK_EQ_I(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "dbrule/", &db_rcfg, 0, &r_db), 0);
    tsdb_sid s_db = 0;
    CHECK_EQ_I(tsdb_series_create(db, "dbrule/s1", TSDB_FLOAT64, NULL, &s_db), 0);
    CHECK_EQ_I(tsdb_insert_series_values(db, s_db, ts, &cv, 4), 0);
    CHECK_EQ_I(tsdb_flush(db), 0);
    tsdb_lossy later_step = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = 5000};
    CHECK_EQ_I(tsdb_series_set_lossy(db, s_db, &later_step, NULL), 0);
    CHECK_EQ_I(tsdb_close(db), 0);

    tsdb_requant_stats st2 = {0};
    CHECK_EQ_I(tsdb_requantize(dir2, NULL, NULL, TSDB_REQUANT_ALL, NULL, NULL, &st2), 0);
    CHECK_EQ_I((int)st2.series_rewritten, 1);

    db = NULL;
    CHECK_EQ_I(tsdb_open(dir2, &o, &db), 0);
    tsdb_lossy hist2[8];
    size_t nh2 = 0;
    CHECK_EQ_I(tsdb_series_lossy_history(db, s_db, hist2, 8, &nh2), 0);
    CHECK_EQ_I((int)nh2, 3);
    CHECK(hist2[0].mode == TSDB_LOSSY_STEP10 && hist2[0].exp == 1 && hist2[0].from_ts == TSDB_LOSSY_TS_ALL);
    CHECK(hist2[1].mode == TSDB_LOSSY_DEADBAND && fabs(hist2[1].band - 0.25) < 1e-12 && hist2[1].from_ts == 2500 &&
          hist2[1].max_gap_ms == 15000);
    CHECK(hist2[2].mode == TSDB_LOSSY_STEP10 && hist2[2].exp == 1 && hist2[2].from_ts >= 5000);
    CHECK_EQ_I(tsdb_close(db), 0);
    printf("  filter series skipped & preserved across requantize: ok\n");
}

int main(int argc, char **argv)
{
    if (argc >= 3 && (strcmp(argv[1], "--child0") == 0 || strcmp(argv[1], "--child1") == 0))
        return crashfs_child(argv[2], strcmp(argv[1], "--child0") == 0 ? 0 : 1);

    if (argc > 0 && argv[0][0]) {
        if (!realpath(argv[0], SELF_EXE))
            snprintf(SELF_EXE, sizeof SELF_EXE, "%s", argv[0]);
        char *slash = strrchr(SELF_EXE, '/');
        snprintf(CRASHFS_SHIM, sizeof CRASHFS_SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF_EXE) : 1,
                 slash ? SELF_EXE : ".");
        snprintf(CLI_BIN, sizeof CLI_BIN, "%.*s/tsdb", slash ? (int)(slash - SELF_EXE) : 1, slash ? SELF_EXE : ".");
    }

    const char *base = argc > 1 ? argv[1] : "/tmp";
    char root[1024];
    snprintf(root, sizeof root, "%s/tsdb_test_requantize_%d", base, (int)getpid());
    rm_rf(root);
    if (mkdir(root, 0755) != 0) {
        perror("mkdir");
        return 1;
    }

    printf("test_requantize:\n");
    test_lossless_untouched(root);
    test_all_modes_f32_f64(root);
    test_dry_run_d19_and_lock(root);
    test_multipart_tombstones_and_history(root);
    test_bound_no_drift_and_multivol_d19(root);
    test_ec_part_skipped(root);
    test_crashfs_sweep_one(root, 0);
    test_crashfs_sweep_one(root, 1);
    test_cli_end_to_end(root);
    test_rules_preserved_across_requantize(root);
    test_filter_series_skipped_and_preserved(root);

    rm_rf(root);
    if (g_fails) {
        fprintf(stderr, "test_requantize: %d failure(s)\n", g_fails);
        return 1;
    }
    printf("test_requantize: all passed\n");
    return 0;
}
