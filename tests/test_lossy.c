/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * End-to-end tests for Track L2 + L3: opt-in per-series lossy compression
 * (LOSSY catalog, requires=lossy, write-path rounding/smoothing, Option B
 * TSDB_LOSSY_BOUND + BLK_QUANT_STEP, finer/coarser setting transitions,
 * concurrent write/change safety, query error bounds, follower reload,
 * snapshot/recovery).
 *
 * Key invariant verified first: every series created through the standard
 * APIs (tsdb_series, tsdb_series_at, tsdb_series_create, tsdb_series_create_ex)
 * is 100% lossless by default (TSDB_LOSSY_NONE) and never creates LOSSY or
 * requires=lossy.
 */
#define _GNU_SOURCE
#include "internal.h"
#include "bkcut.h"
#include "quant.h"
#include "tsdb.h"
#include "../tools/datasets.h"

#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)

static void rm_rf(const char *path)
{
    char cmd[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", path);
    int r = system(cmd);
    (void)r;
}

static bool file_exists(const char *dir, const char *name)
{
    char p[1024];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    struct stat st;
    return stat(p, &st) == 0;
}

static bool file_contains(const char *dir, const char *name, const char *needle)
{
    char p[1024];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    FILE *f = fopen(p, "rb");
    if (!f)
        return false;
    char buf[4096];
    size_t n = fread(buf, 1, sizeof buf - 1, f);
    fclose(f);
    buf[n] = '\0';
    return strstr(buf, needle) != NULL;
}

typedef struct raw_cap {
    int64_t *ts;
    double *v;
    uint64_t *bits;
    size_t n, cap;
} raw_cap;

static void raw_cap_free(raw_cap *c)
{
    free(c->ts);
    free(c->v);
    free(c->bits);
    memset(c, 0, sizeof *c);
}

static int raw_cb_f32(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    raw_cap *c = ctx;
    if (c->n + n > c->cap) {
        size_t nc = c->cap ? c->cap * 2 : 1024;
        while (nc < c->n + n)
            nc *= 2;
        c->ts = realloc(c->ts, nc * sizeof *c->ts);
        c->v = realloc(c->v, nc * sizeof *c->v);
        c->bits = realloc(c->bits, nc * sizeof *c->bits);
        c->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        c->ts[c->n] = ts[i];
        c->v[c->n] = (double)v[i];
        uint32_t u = 0;
        memcpy(&u, &v[i], 4);
        c->bits[c->n] = u;
        c->n++;
    }
    return 0;
}

static int raw_cb_vals(void *ctx, const int64_t *ts, const tsdb_values *vals, size_t n)
{
    raw_cap *c = ctx;
    if (c->n + n > c->cap) {
        size_t nc = c->cap ? c->cap * 2 : 1024;
        while (nc < c->n + n)
            nc *= 2;
        c->ts = realloc(c->ts, nc * sizeof *c->ts);
        c->v = realloc(c->v, nc * sizeof *c->v);
        c->bits = realloc(c->bits, nc * sizeof *c->bits);
        c->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        c->ts[c->n] = ts[i];
        if (vals->type == TSDB_FLOAT32) {
            float x = ((const float *)vals->values)[i];
            c->v[c->n] = (double)x;
            uint32_t u = 0;
            memcpy(&u, &x, 4);
            c->bits[c->n] = u;
        } else {
            double x = ((const double *)vals->values)[i];
            c->v[c->n] = x;
            uint64_t u = 0;
            memcpy(&u, &x, 8);
            c->bits[c->n] = u;
        }
        c->n++;
    }
    return 0;
}

/* 1. Default lossless guarantee: standard APIs never activate lossy or write LOSSY/requires=lossy. */
static void test_default_lossless(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_default", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_sid s1 = 0, s2 = 0, s3 = 0, s4 = 0, s5 = 0;
    CHECK(tsdb_series(db, "def.f32", &s1) == 0);
    CHECK(tsdb_series_create(db, "def.f64", TSDB_FLOAT64, NULL, &s2) == 0);
    CHECK(tsdb_series_create_ex(db, "def.uniq", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s3) == 0);
    tsdb_lossy none_cfg = {.mode = TSDB_LOSSY_NONE, .exp = 0, .band = 0.0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "def.null", TSDB_FLOAT32, NULL, 0, NULL, &s4) == 0);
    CHECK(tsdb_series_create_lossy(db, "def.none", TSDB_FLOAT64, NULL, 0, &none_cfg, &s5) == 0);

    tsdb_lossy got;
    tsdb_sid all[5] = {s1, s2, s3, s4, s5};
    for (int i = 0; i < 5; i++) {
        memset(&got, 0xaa, sizeof got);
        CHECK(tsdb_series_lossy(db, all[i], &got) == 0);
        CHECK(got.mode == TSDB_LOSSY_NONE && got.exp == 0 && got.band == 0.0);
        size_t cnt = 99;
        CHECK(tsdb_series_lossy_history(db, all[i], &got, 1, &cnt) == 0);
        CHECK(cnt == 0);
        double ma = -1, mr = -1;
        uint32_t fl = 99;
        CHECK(tsdb_series_lossy_bound(db, all[i], INT64_MIN, INT64_MAX, &ma, &mr, &fl) == 0);
        CHECK(ma == 0.0 && mr == 0.0 && fl == 0);
    }

    /* Bit-exact float32 including -0.0f and irregular ULPs */
    int64_t ts[4] = {1000, 2000, 3000, 4000};
    float fv[4] = {-0.0f, 3.1415927f, 1e-30f, -12345.678f};
    CHECK(tsdb_insert_series(db, s1, ts, fv, 4) == 0);
    CHECK(tsdb_flush(db) == 0);
    raw_cap cap = {0};
    CHECK(tsdb_query_raw(db, s1, 0, 10000, raw_cb_f32, &cap) == 0);
    CHECK(cap.n == 4);
    for (int i = 0; i < 4; i++) {
        uint32_t want = 0;
        memcpy(&want, &fv[i], 4);
        CHECK(cap.bits[i] == want);
    }
    raw_cap_free(&cap);

    /* Setting NONE on a plain series or refused set on int64/leader must NEVER create LOSSY or requires=lossy! */
    CHECK(tsdb_series_set_lossy(db, s1, &none_cfg, NULL) == 0);
    tsdb_sid s_i64 = 0;
    CHECK(tsdb_series_create(db, "def.i64", TSDB_INT64, NULL, &s_i64) == 0);
    tsdb_lossy c_bad = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_NOW};
    CHECK(tsdb_series_set_lossy(db, s_i64, &c_bad, NULL) == TSDB_ERR_INVALID);
    eng *e0 = tsdb_test_engine(db, 0);
    if (e0) {
        e0->leader_open = true;
        CHECK(tsdb_series_set_lossy(db, s1, &c_bad, NULL) == TSDB_ERR_INVALID);
        tsdb_sid s_l = 0;
        CHECK(tsdb_series_create_lossy(db, "def.lead", TSDB_FLOAT32, NULL, 0, &c_bad, &s_l) == TSDB_ERR_INVALID);
        e0->leader_open = false;
    }

    /* LOSSY file must not exist and META must not have requires=lossy */
    CHECK(!file_exists(dir, "LOSSY"));
    CHECK(!file_contains(dir, "META", "lossy"));
    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    printf("  default lossless: ok\n");
}

/* 2. Opt-in create, validation, idempotency, persistence, corruption & torn-tail recovery. */
static void test_catalog_and_recovery(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_cat", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_sid sid = 0;
    tsdb_lossy bad_int = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "i64.bad", TSDB_INT64, NULL, 0, &bad_int, &sid) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_lossy(db, "b.bad", TSDB_BOOL, NULL, 0, &bad_int, &sid) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_lossy(db, "st.bad", TSDB_STATE, NULL, 0, &bad_int, &sid) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create_lossy(db, "c.bad", TSDB_COUNTER, NULL, 0, &bad_int, &sid) == TSDB_ERR_INVALID);

    tsdb_lossy bad_exp = {.mode = TSDB_LOSSY_STEP10, .exp = 11, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "f32.badexp", TSDB_FLOAT32, NULL, 0, &bad_exp, &sid) == TSDB_ERR_INVALID);
    tsdb_lossy bad_band = {.mode = TSDB_LOSSY_BOUND, .band = 0.0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "f32.badb0", TSDB_FLOAT32, NULL, 0, &bad_band, &sid) == TSDB_ERR_INVALID);
    bad_band.band = NAN;
    CHECK(tsdb_series_create_lossy(db, "f32.badbnan", TSDB_FLOAT32, NULL, 0, &bad_band, &sid) == TSDB_ERR_INVALID);
    bad_band.band = -0.1;
    CHECK(tsdb_series_create_lossy(db, "f32.badbneg", TSDB_FLOAT32, NULL, 0, &bad_band, &sid) == TSDB_ERR_INVALID);
    tsdb_lossy bad_mix = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "f32.badmix", TSDB_FLOAT32, NULL, 0, &bad_mix, &sid) == TSDB_ERR_INVALID);

    /* Valid opt-in creates across all 4 modes */
    tsdb_lossy c_s10 = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy c_s2 = {.mode = TSDB_LOSSY_STEP2, .exp = 4, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy c_man = {.mode = TSDB_LOSSY_MANTISSA, .exp = 10, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy c_bnd = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid id_s10 = 0, id_s2 = 0, id_man = 0, id_bnd = 0;
    CHECK(tsdb_series_create_lossy(db, "s.s10", TSDB_FLOAT32, NULL, 0, &c_s10, &id_s10) == 0);
    CHECK(tsdb_series_create_lossy(db, "s.s2", TSDB_FLOAT32, NULL, 0, &c_s2, &id_s2) == 0);
    CHECK(tsdb_series_create_lossy(db, "s.man", TSDB_FLOAT64, NULL, 0, &c_man, &id_man) == 0);
    CHECK(tsdb_series_create_lossy(db, "s.bnd", TSDB_FLOAT64, NULL, 0, &c_bnd, &id_bnd) == 0);

    CHECK(file_exists(dir, "LOSSY"));
    CHECK(file_contains(dir, "META", "lossy"));

    /* Idempotent create retry succeeds; mismatched config fails */
    tsdb_sid again = 0;
    CHECK(tsdb_series_create_lossy(db, "s.bnd", TSDB_FLOAT64, NULL, 0, &c_bnd, &again) == 0);
    CHECK(again == id_bnd);
    tsdb_lossy c_bnd2 = {.mode = TSDB_LOSSY_BOUND, .band = 0.1, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "s.bnd", TSDB_FLOAT64, NULL, 0, &c_bnd2, &again) == TSDB_ERR_INVALID);
    /* Standard lookup/get of existing lossy series still succeeds */
    CHECK(tsdb_series_create(db, "s.bnd", TSDB_FLOAT64, NULL, &again) == 0 && again == id_bnd);

    CHECK(tsdb_close(db) == 0);

    /* Reopen and verify persistence */
    CHECK(tsdb_open(dir, &o, &db) == 0);
    tsdb_lossy got;
    CHECK(tsdb_series_lossy(db, id_s10, &got) == 0 && got.mode == TSDB_LOSSY_STEP10 && got.exp == 2);
    CHECK(tsdb_series_lossy(db, id_s2, &got) == 0 && got.mode == TSDB_LOSSY_STEP2 && got.exp == 4);
    CHECK(tsdb_series_lossy(db, id_man, &got) == 0 && got.mode == TSDB_LOSSY_MANTISSA && got.exp == 10);
    CHECK(tsdb_series_lossy(db, id_bnd, &got) == 0 && got.mode == TSDB_LOSSY_BOUND && got.band == 0.05);
    CHECK(tsdb_close(db) == 0);

    /* Torn tail: append 11 garbage bytes to LOSSY; writer open must cut it cleanly */
    char lp[1100];
    snprintf(lp, sizeof lp, "%s/LOSSY", dir);
    struct stat st0;
    CHECK(stat(lp, &st0) == 0 && st0.st_size == 4 * LOSSY_REC_SIZE);
    int fd = open(lp, O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    uint8_t junk[11] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};
    CHECK(write(fd, junk, sizeof junk) == (ssize_t)sizeof junk);
    close(fd);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_close(db) == 0);
    struct stat st1;
    CHECK(stat(lp, &st1) == 0 && st1.st_size == st0.st_size);

    /* S5 create-remnant recovery: use the REAL lossy_rec_pack encoder & seed so checksum is valid!
     * First prove a non-CREATE record for sid==4 with valid checksum is REFUSED (proving the S5 branch is what fires). */
    {
        uint8_t rem[LOSSY_REC_SIZE];
        quant_cfg rcfg = {.mode = QUANT_BOUND, .exp = 0, .band = 0.05};
        lossy_rec_pack(rem, (uint64_t)st0.st_size, 4, TSDB_LOSSY_TS_ALL, &rcfg, 0);
        fd = open(lp, O_WRONLY | O_APPEND);
        CHECK(fd >= 0);
        CHECK(write(fd, rem, LOSSY_REC_SIZE) == LOSSY_REC_SIZE);
        close(fd);
        CHECK(tsdb_open(dir, &o, &db) == TSDB_ERR_CORRUPT);

        /* Now overwrite that exact trailing record with LOSSY_REC_CREATE: S5 branch MUST accept & cut it! */
        lossy_rec_pack(rem, (uint64_t)st0.st_size, 4, TSDB_LOSSY_TS_ALL, &rcfg, LOSSY_REC_CREATE);
        fd = open(lp, O_RDWR);
        CHECK(fd >= 0);
        CHECK(pwrite(fd, rem, LOSSY_REC_SIZE, st0.st_size) == LOSSY_REC_SIZE);
        close(fd);
        CHECK(tsdb_open(dir, &o, &db) == 0);
        /* Subsequent plain create of id 4 must succeed and remain lossless (remnant was cut)! */
        tsdb_sid s4 = 0;
        CHECK(tsdb_series_create(db, "s.plain4", TSDB_FLOAT32, NULL, &s4) == 0);
        tsdb_lossy l4 = {0};
        CHECK(tsdb_series_lossy(db, s4, &l4) == 0 && l4.mode == TSDB_LOSSY_NONE);
        CHECK(tsdb_close(db) == 0);
        struct stat st2;
        CHECK(stat(lp, &st2) == 0 && st2.st_size == st0.st_size);
    }

    /* Corrupt checksum in first committed record must fail open with TSDB_ERR_CORRUPT */
    fd = open(lp, O_RDWR);
    CHECK(fd >= 0);
    uint8_t b0 = 0;
    CHECK(pread(fd, &b0, 1, 0) == 1);
    b0 ^= 0xff;
    CHECK(pwrite(fd, &b0, 1, 0) == 1);
    close(fd);
    CHECK(tsdb_open(dir, &o, &db) == TSDB_ERR_CORRUPT);
    /* Restore byte and verify open works again */
    fd = open(lp, O_RDWR);
    b0 ^= 0xff;
    CHECK(pwrite(fd, &b0, 1, 0) == 1);
    close(fd);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_close(db) == 0);

    /* M1: LOSSY exists without requires=lossy in META must be refused */
    char mp[1100];
    snprintf(mp, sizeof mp, "%s/META", dir);
    FILE *mf = fopen(mp, "rb");
    char mbuf[4096];
    size_t mn = fread(mbuf, 1, sizeof mbuf - 1, mf);
    fclose(mf);
    mbuf[mn] = '\0';
    char *req = strstr(mbuf, "requires=");
    CHECK(req != NULL);
    if (req) {
        char *nl = strchr(req, '\n');
        if (nl)
            memmove(req, nl + 1, strlen(nl + 1) + 1);
        else
            *req = '\0';
        mf = fopen(mp, "wb");
        fwrite(mbuf, 1, strlen(mbuf), mf);
        fclose(mf);
        CHECK(tsdb_open(dir, &o, &db) != 0);
    }
    rm_rf(dir);
    printf("  catalog, persistence, torn tail & corruption: ok\n");
}

/* 3. Write paths (small, large sorted, large unsorted, multi-series, replace, TSDB_WRITE_EXACT, flush W1). */
static void test_write_paths_and_exact(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_paths", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.wal_max_batch_rows = 256; /* low threshold so we exercise both small (WAL) and large (part) paths */
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_lossy cfg_s10 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL}; /* step=0.1, err<=0.05 */
    tsdb_lossy cfg_bnd = {.mode = TSDB_LOSSY_BOUND, .band = 0.25, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid s_s10 = 0, s_bnd = 0, s_exact = 0;
    CHECK(tsdb_series_create_lossy(db, "p.s10", TSDB_FLOAT32, NULL, 0, &cfg_s10, &s_s10) == 0);
    CHECK(tsdb_series_create_lossy(db, "p.bnd", TSDB_FLOAT64, NULL, 0, &cfg_bnd, &s_bnd) == 0);
    CHECK(tsdb_series_create(db, "p.exact", TSDB_FLOAT32, NULL, &s_exact) == 0);

    /* (a) Small batch (n=50 < 256) on STEP10: verify caller buffer NOT mutated */
    int64_t ts_sm[50];
    float v_sm[50], v_sm_orig[50];
    for (int i = 0; i < 50; i++) {
        ts_sm[i] = 1000 + i * 1000;
        v_sm[i] = 20.0f + 0.037f * (float)i;
        v_sm_orig[i] = v_sm[i];
    }
    CHECK(tsdb_insert_series(db, s_s10, ts_sm, v_sm, 50) == 0);
    CHECK(memcmp(v_sm, v_sm_orig, sizeof v_sm) == 0); /* caller buffer untouched */

    /* (b) TSDB_WRITE_EXACT on lossy series (small batch + flush + optimize -> never re-rounded, W1!) */
    int64_t ts_ex[4] = {100000, 101000, 102000, 103000};
    float v_ex[4] = {12.34567f, 45.67891f, -0.12345f, 99.9999f};
    tsdb_values vals_ex = {.type = TSDB_FLOAT32, .values = v_ex};
    CHECK(tsdb_insert_series_values_ex(db, s_s10, ts_ex, &vals_ex, 4, TSDB_WRITE_EXACT) == 0);
    CHECK(tsdb_flush(db) == 0);
    CHECK(tsdb_optimize(db) == 0);

    raw_cap cap = {0};
    CHECK(tsdb_query_raw(db, s_s10, 0, 200000, raw_cb_f32, &cap) == 0);
    CHECK(cap.n == 54);
    for (int i = 0; i < 50; i++) {
        double err = fabs(cap.v[i] - (double)v_sm_orig[i]);
        CHECK(err <= 0.05 + 1e-5);
    }
    for (int i = 0; i < 4; i++) {
        uint32_t want = 0;
        memcpy(&want, &v_ex[i], 4);
        CHECK(cap.bits[50 + i] == want); /* exact bit-for-bit after flush + optimize! */
    }
    raw_cap_free(&cap);

    /* (c) Large unsorted insert (> 256 rows) on BOUND float64 */
    const size_t N = 2000;
    int64_t *ts_lg = malloc(N * sizeof *ts_lg);
    double *v_lg = malloc(N * sizeof *v_lg);
    double *v_lg_orig = malloc(N * sizeof *v_lg_orig);
    for (size_t i = 0; i < N; i++) {
        /* write reversed so radix/sort path runs */
        size_t idx = N - 1 - i;
        ts_lg[i] = 1000000 + (int64_t)idx * 1000;
        v_lg[i] = 50.0 + 10.0 * sin((double)idx * 0.01) + 0.05 * cos((double)idx * 0.3);
        v_lg_orig[i] = v_lg[i];
    }
    tsdb_values vals_lg = {.type = TSDB_FLOAT64, .values = v_lg};
    CHECK(tsdb_insert_series_values(db, s_bnd, ts_lg, &vals_lg, N) == 0);
    CHECK(memcmp(v_lg, v_lg_orig, N * sizeof(double)) == 0); /* caller buffer untouched */

    CHECK(tsdb_query_values(db, s_bnd, 0, 10000000, NULL, raw_cb_vals, &cap) == 0);
    CHECK(cap.n == N);
    for (size_t i = 0; i < N; i++) {
        double orig = v_lg_orig[N - 1 - i];
        CHECK(fabs(cap.v[i] - orig) <= 0.25 + 1e-12);
    }
    /* Optimize and verify bit-for-bit preservation of already-quantized/smoothed values! */
    raw_cap cap2 = {0};
    CHECK(tsdb_optimize(db) == 0);
    CHECK(tsdb_query_values(db, s_bnd, 0, 10000000, NULL, raw_cb_vals, &cap2) == 0);
    CHECK(cap2.n == cap.n);
    for (size_t i = 0; i < cap.n; i++)
        CHECK(cap2.bits[i] == cap.bits[i]);
    raw_cap_free(&cap);
    raw_cap_free(&cap2);

    /* (d) tsdb_replace_range rounds by default; tsdb_replace_range_ex(EXACT) stays exact */
    int64_t rts[2] = {1000, 2000};
    float rv[2] = {7.1234f, 8.7654f};
    tsdb_values rvals = {.type = TSDB_FLOAT32, .values = rv};
    CHECK(tsdb_replace_range(db, s_s10, 1000, 3000, rts, &rvals, 2) == 0);
    CHECK(tsdb_query_raw(db, s_s10, 1000, 3000, raw_cb_f32, &cap) == 0);
    CHECK(cap.n == 2);
    CHECK(fabs(cap.v[0] - 7.1) < 1e-4 && fabs(cap.v[1] - 8.8) < 1e-4);
    raw_cap_free(&cap);

    CHECK(tsdb_replace_range_ex(db, s_s10, 1000, 3000, rts, &rvals, 2, TSDB_WRITE_EXACT) == 0);
    CHECK(tsdb_query_raw(db, s_s10, 1000, 3000, raw_cb_f32, &cap) == 0);
    CHECK(cap.n == 2);
    uint32_t w0, w1;
    memcpy(&w0, &rv[0], 4);
    memcpy(&w1, &rv[1], 4);
    CHECK(cap.bits[0] == w0 && cap.bits[1] == w1);
    raw_cap_free(&cap);

    free(ts_lg);
    free(v_lg);
    free(v_lg_orig);
    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    printf("  write paths, TSDB_WRITE_EXACT & W1 flush preservation: ok\n");
}

/* 4. Coarser & finer transitions + tsdb_series_lossy_bound + concurrent stress race. */
static atomic_bool race_stop;
typedef struct race_arg {
    tsdb *db;
    tsdb_sid sid;
    int tid;
    int64_t base_ts;
    int64_t *ts_log;
    float *orig_log;
    size_t n_log;
    size_t cap_log;
} race_arg;

static void *race_writer(void *varg)
{
    race_arg *a = varg;
    int64_t t = a->base_ts;
    while (!atomic_load_explicit(&race_stop, memory_order_relaxed) && a->n_log + 32 < a->cap_log) {
        size_t n = (a->tid & 1) ? 32 : 8;
        int64_t ts[32];
        float vals[32];
        for (size_t i = 0; i < n; i++) {
            /* Step by 20 ms per row so timestamps move well past wall-clock now and cross finer/coarser boundaries. */
            ts[i] = t;
            t += 20;
            vals[i] = 10.0f + 0.0137f * (float)(i + (a->n_log % 100));
            a->ts_log[a->n_log] = ts[i];
            a->orig_log[a->n_log] = vals[i];
            a->n_log++;
        }
        int rc = tsdb_insert_series(a->db, a->sid, ts, vals, n);
        if (rc != 0)
            break;
        usleep(200);
    }
    return NULL;
}

static void test_transitions_and_race(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_trans", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.wal_max_batch_rows = 24; /* triggers both small (8) and large (32) writers in race! */
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_sid s = 0;
    CHECK(tsdb_series_create(db, "t.hist", TSDB_FLOAT32, NULL, &s) == 0);

    /* Write exact row at t=1000 */
    int64_t t1 = 1000;
    float v1 = 1.23456f;
    CHECK(tsdb_insert_series(db, s, &t1, &v1, 1) == 0);

    /* Coarser change: NONE -> STEP10(1) from t=2000 */
    tsdb_lossy c1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = 2000};
    int64_t eff = 0;
    CHECK(tsdb_series_set_lossy(db, s, &c1, &eff) == 0 && eff == 2000);

    /* Write row at t=5000 (rounded to 0.1) */
    int64_t t2 = 5000;
    float v2 = 1.23456f;
    CHECK(tsdb_insert_series(db, s, &t2, &v2, 1) == 0);

    /* Finer change: STEP10(1) -> STEP10(3) asking for from_ts=3000; engine must push eff_from_ts > 5000! */
    tsdb_lossy c2 = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = 3000};
    CHECK(tsdb_series_set_lossy(db, s, &c2, &eff) == 0);
    CHECK(eff > 5000);

    /* Check history and range bounds */
    tsdb_lossy hist[8];
    size_t hcnt = 0;
    CHECK(tsdb_series_lossy_history(db, s, hist, 8, &hcnt) == 0 && hcnt == 2);
    CHECK(hist[0].from_ts == 2000 && hist[0].exp == 1);
    CHECK(hist[1].from_ts == eff && hist[1].exp == 3);

    double ma = 0, mr = 0;
    uint32_t fl = 0;
    /* [0, 2000): before first entry -> exact */
    CHECK(tsdb_series_lossy_bound(db, s, 0, 2000, &ma, &mr, &fl) == 0);
    CHECK(ma == 0.0 && mr == 0.0 && fl == 0);
    /* [2000, eff): STEP10(1) -> 0.05 */
    CHECK(tsdb_series_lossy_bound(db, s, 2000, eff, &ma, &mr, &fl) == 0);
    CHECK(fabs(ma - 0.05) < 1e-12 && fl == TSDB_LOSSY_F_ABS);
    /* [eff, eff+1000): STEP10(3) -> 0.0005 */
    CHECK(tsdb_series_lossy_bound(db, s, eff, eff + 1000, &ma, &mr, &fl) == 0);
    CHECK(fabs(ma - 0.0005) < 1e-12 && fl == TSDB_LOSSY_F_ABS);
    /* [0, eff+1000): spans both -> max is 0.05 */
    CHECK(tsdb_series_lossy_bound(db, s, 0, eff + 1000, &ma, &mr, &fl) == 0);
    CHECK(fabs(ma - 0.05) < 1e-12 && fl == TSDB_LOSSY_F_ABS);

    /* Concurrent race: 2 writers (small + large) stamping timestamps that advance across finer/coarser transitions */
    tsdb_sid sr = 0;
    tsdb_lossy c_init = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL}; /* step=1.0, err<=0.5 */
    CHECK(tsdb_series_create_lossy(db, "t.race", TSDB_FLOAT32, NULL, 0, &c_init, &sr) == 0);
    int64_t now_base = eng_now_ms(tsdb_test_engine(db, 0));
    atomic_store(&race_stop, false);
    race_arg args[2];
    pthread_t th[2];
    for (int i = 0; i < 2; i++) {
        /* Distinct timestamp parity (even vs odd ms) so writers never collide on the same timestamp,
         * while both continuously advance across every finer/coarser eff_from_ts boundary! */
        args[i] = (race_arg){db, sr, i, now_base + i, malloc(20000 * sizeof(int64_t)), malloc(20000 * sizeof(float)), 0,
                             20000};
        pthread_create(&th[i], NULL, race_writer, &args[i]);
    }
    /* Flip back and forth between coarser (step 1.0) and finer (step 0.01) while writers hammer DB */
    int64_t last_eff = INT64_MIN;
    for (int r = 0; r < 10; r++) {
        usleep(4000);
        tsdb_lossy c = (r % 2 == 0)
                           ? (tsdb_lossy){.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_NOW}
                           : (tsdb_lossy){.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = last_eff + 5000};
        int64_t ceff = 0;
        int rc = tsdb_series_set_lossy(db, sr, &c, &ceff);
        CHECK(rc == 0);
        if (ceff > last_eff)
            last_eff = ceff;
    }
    usleep(5000);
    atomic_store(&race_stop, true);
    for (int i = 0; i < 2; i++)
        pthread_join(th[i], NULL);

    /* Verify EVERY single written row obeys the documented bound at its timestamp, AND rows crossed fine regimes! */
    size_t fine_rows = 0, coarse_rows = 0;
    for (int i = 0; i < 2; i++) {
        CHECK(args[i].n_log > 0);
        int64_t lo = args[i].ts_log[0];
        int64_t hi = args[i].ts_log[args[i].n_log - 1] + 1;
        raw_cap cap = {0};
        CHECK(tsdb_query_raw(db, sr, lo, hi, raw_cb_f32, &cap) == 0);
        size_t violations = 0, matched = 0;
        size_t p = 0;
        for (size_t k = 0; k < args[i].n_log; k++) {
            while (p < cap.n && cap.ts[p] < args[i].ts_log[k])
                p++;
            if (p < cap.n && cap.ts[p] == args[i].ts_log[k]) {
                matched++;
                double ma_k = 0, mr_k = 0;
                uint32_t fl_k = 0;
                CHECK(tsdb_series_lossy_bound(db, sr, cap.ts[p], cap.ts[p] + 1, &ma_k, &mr_k, &fl_k) == 0);
                if (ma_k < 0.1)
                    fine_rows++;
                else
                    coarse_rows++;
                double err = fabs(cap.v[p] - (double)args[i].orig_log[k]);
                if (err > ma_k + 1e-4)
                    violations++;
            }
        }
        CHECK(matched == args[i].n_log);
        CHECK(violations == 0);
        raw_cap_free(&cap);
        free(args[i].ts_log);
        free(args[i].orig_log);
    }
    CHECK(fine_rows > 0 && coarse_rows > 0);

    /* 64-entry history cap, idempotent no-op, and INT64_MAX rejection */
    tsdb_sid smax = 0;
    tsdb_lossy bad_max = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = INT64_MAX};
    CHECK(tsdb_series_create_lossy(db, "t.maxts", TSDB_FLOAT32, NULL, 0, &bad_max, &smax) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_create(db, "t.hcap", TSDB_FLOAT32, NULL, &smax) == 0);
    CHECK(tsdb_series_set_lossy(db, smax, &bad_max, NULL) == TSDB_ERR_INVALID);
    for (int i = 0; i < TSDB_LOSSY_HISTORY_MAX; i++) {
        tsdb_lossy ci = {.mode = TSDB_LOSSY_BOUND, .band = 0.001 * (double)(i + 1), .from_ts = 1000 + i * 10};
        CHECK(tsdb_series_set_lossy(db, smax, &ci, NULL) == 0);
        /* Repeating the exact same setting is an idempotent no-op and does not burn a history slot */
        CHECK(tsdb_series_set_lossy(db, smax, &ci, NULL) == 0);
    }
    tsdb_lossy c65 = {.mode = TSDB_LOSSY_BOUND, .band = 1.0, .from_ts = 100000};
    CHECK(tsdb_series_set_lossy(db, smax, &c65, NULL) == TSDB_ERR_INVALID);

    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    printf("  transitions, history bounds & concurrent race: ok\n");
}

/* 5. Option B TSDB_LOSSY_BOUND compression & query bounds vs lossless twin. */
static void test_bound_compression_and_queries(const char *root)
{
    char dir_ex[1024], dir_lo[1024];
    snprintf(dir_ex, sizeof dir_ex, "%s/t_exact_twin", root);
    snprintf(dir_lo, sizeof dir_lo, "%s/t_bound_twin", root);
    rm_rf(dir_ex);
    rm_rf(dir_lo);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *db_ex = NULL, *db_lo = NULL;
    CHECK(tsdb_open(dir_ex, &o, &db_ex) == 0);
    CHECK(tsdb_open(dir_lo, &o, &db_lo) == 0);

    const double E = 0.05;
    tsdb_lossy cfg_b = {.mode = TSDB_LOSSY_BOUND, .band = E, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid s_ex = 0, s_lo = 0;
    CHECK(tsdb_series_create(db_ex, "tank.psi", TSDB_FLOAT32, NULL, &s_ex) == 0);
    CHECK(tsdb_series_create_lossy(db_lo, "tank.psi", TSDB_FLOAT32, NULL, 0, &cfg_b, &s_lo) == 0);

    const size_t N = 200000;
    int64_t *ts = malloc(N * sizeof *ts);
    float *vals = malloc(N * sizeof *vals);
    ds_state ds;
    ds_init(&ds, DS_TANK_PSI, 1, 1704067200000LL);
    for (size_t i = 0; i < N; i++)
        ds_next(&ds, &ts[i], &vals[i]);

    CHECK(tsdb_insert_series(db_ex, s_ex, ts, vals, N) == 0);
    CHECK(tsdb_insert_series(db_lo, s_lo, ts, vals, N) == 0);
    CHECK(tsdb_optimize(db_ex) == 0);
    CHECK(tsdb_optimize(db_lo) == 0);

    tsdb_stats st_ex, st_lo;
    CHECK(tsdb_get_stats(db_ex, &st_ex) == 0);
    CHECK(tsdb_get_stats(db_lo, &st_lo) == 0);
    tsdb_series_stat ss_ex = {0}, ss_lo = {0};
    size_t done_ex = 0, done_lo = 0;
    CHECK(tsdb_series_stats(db_ex, &s_ex, 1, 0, &ss_ex, &done_ex) == 0 && done_ex == 1);
    CHECK(tsdb_series_stats(db_lo, &s_lo, 1, 0, &ss_lo, &done_lo) == 0 && done_lo == 1);
    uint64_t vb_ex = ss_ex.value_bytes, vb_lo = ss_lo.value_bytes;
    /* Option B BOUND(0.05) on tank_psi: value bytes > 50x smaller, total bytes > 3x smaller! */
    CHECK(vb_lo > 0 && vb_lo * 50 < vb_ex);
    CHECK(st_lo.bytes * 3 < st_ex.bytes);

    /* Query checks: raw, agg, twa, spread, latest */
    raw_cap cap_ex = {0}, cap_lo = {0};
    int64_t t0 = ts[0], t1 = ts[N - 1] + 1;
    CHECK(tsdb_query_raw(db_ex, s_ex, t0, t1, raw_cb_f32, &cap_ex) == 0);
    CHECK(tsdb_query_raw(db_lo, s_lo, t0, t1, raw_cb_f32, &cap_lo) == 0);
    CHECK(cap_ex.n == N && cap_lo.n == N);
    double max_err = 0.0;
    for (size_t i = 0; i < N; i++) {
        double err = fabs(cap_lo.v[i] - cap_ex.v[i]);
        if (err > max_err)
            max_err = err;
    }
    CHECK(max_err <= E + 1e-5);
    raw_cap_free(&cap_ex);
    raw_cap_free(&cap_lo);

    tsdb_bucket *b_ex = NULL, *b_lo = NULL;
    size_t nb_ex = 0, nb_lo = 0;
    CHECK(tsdb_query_agg(db_ex, s_ex, t0, t1, 3600000, &b_ex, &nb_ex) == 0);
    CHECK(tsdb_query_agg(db_lo, s_lo, t0, t1, 3600000, &b_lo, &nb_lo) == 0);
    CHECK(nb_ex == nb_lo && nb_ex > 0);
    for (size_t i = 0; i < nb_ex; i++) {
        CHECK(b_ex[i].count == b_lo[i].count);
        CHECK(fabs(b_lo[i].min - b_ex[i].min) <= E + 1e-4);
        CHECK(fabs(b_lo[i].max - b_ex[i].max) <= E + 1e-4);
        double avg_ex = b_ex[i].sum / (double)b_ex[i].count;
        double avg_lo = b_lo[i].sum / (double)b_lo[i].count;
        CHECK(fabs(avg_lo - avg_ex) <= E + 1e-4);
    }
    free(b_ex);
    free(b_lo);

    tsdb_twa_bucket *tw_ex = NULL, *tw_lo = NULL;
    size_t ntw_ex = 0, ntw_lo = 0;
    CHECK(tsdb_query_twa(db_ex, s_ex, t0, t1, 3600000, TSDB_TWA_STEP, &tw_ex, &ntw_ex) == 0);
    CHECK(tsdb_query_twa(db_lo, s_lo, t0, t1, 3600000, TSDB_TWA_STEP, &tw_lo, &ntw_lo) == 0);
    CHECK(ntw_ex == ntw_lo && ntw_ex > 0);
    for (size_t i = 0; i < ntw_ex; i++)
        CHECK(fabs(tw_lo[i].twa - tw_ex[i].twa) <= E + 1e-4);
    free(tw_ex);
    free(tw_lo);

    tsdb_latest_result lv_ex, lv_lo;
    CHECK(tsdb_latest(db_ex, &s_ex, 1, NULL, &lv_ex) == 0);
    CHECK(tsdb_latest(db_lo, &s_lo, 1, NULL, &lv_lo) == 0);
    CHECK(lv_ex.status == 0 && lv_lo.status == 0 && lv_ex.kind == TSDB_LATEST_VALUE && lv_lo.kind == TSDB_LATEST_VALUE &&
          lv_ex.ts == lv_lo.ts);
    CHECK(fabs((double)lv_lo.v.f32 - (double)lv_ex.v.f32) <= E + 1e-5);

    free(ts);
    free(vals);
    CHECK(tsdb_close(db_ex) == 0);
    CHECK(tsdb_close(db_lo) == 0);
    rm_rf(dir_ex);
    rm_rf(dir_lo);
    printf("  Option B BOUND compression (values %.1fx smaller: %.2f vs %.2f b/v, total %.1fx, max_err=%.5f <= %.2f) & queries: ok\n",
           (double)vb_ex / (double)(vb_lo ? vb_lo : 1), 8.0 * (double)vb_lo / (double)N,
           8.0 * (double)vb_ex / (double)N,
           (double)st_ex.bytes / (double)(st_lo.bytes ? st_lo.bytes : 1), max_err, E);
}

/* 6. Follower reload and snapshot preservation of LOSSY. */
static void test_follower_and_snapshot(const char *root)
{
    char dir[1024], sdir[1024];
    snprintf(dir, sizeof dir, "%s/t_follow", root);
    snprintf(sdir, sizeof sdir, "%s/t_snap", root);
    rm_rf(dir);
    rm_rf(sdir);

    tsdb_options ow, of;
    tsdb_options_init(&ow);
    ow.fsync = 0;
    tsdb_options_init(&of);
    of.follow = 1;
    of.refresh_ms = 20;

    tsdb *w = NULL, *f = NULL;
    CHECK(tsdb_open(dir, &ow, &w) == 0);
    CHECK(tsdb_open(dir, &of, &f) == 0);

    tsdb_lossy cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid sid = 0;
    CHECK(tsdb_series_create_lossy(w, "fol.s", TSDB_FLOAT32, NULL, 0, &cfg, &sid) == 0);
    int64_t ts = 1000;
    float v = 3.14159f;
    CHECK(tsdb_insert_series(w, sid, &ts, &v, 1) == 0);
    CHECK(tsdb_flush(w) == 0);

    /* Wait for follower to pick up both the series and its LOSSY record */
    tsdb_lossy got = {0};
    bool ok = false;
    for (int i = 0; i < 100; i++) {
        tsdb_sid fsid = 0;
        if (tsdb_series_lookup(f, "fol.s", &fsid) == 0 && tsdb_series_lossy(f, fsid, &got) == 0 &&
            got.mode == TSDB_LOSSY_STEP10 && got.exp == 2) {
            ok = true;
            break;
        }
        usleep(20000);
    }
    CHECK(ok);

    /* Change setting on writer and confirm follower reloads it */
    tsdb_lossy cfg2 = {.mode = TSDB_LOSSY_BOUND, .band = 0.2, .from_ts = 5000};
    CHECK(tsdb_series_set_lossy(w, sid, &cfg2, NULL) == 0);
    ok = false;
    for (int i = 0; i < 100; i++) {
        if (tsdb_series_lossy(f, sid, &got) == 0 && got.mode == TSDB_LOSSY_BOUND && got.band == 0.2) {
            ok = true;
            break;
        }
        usleep(20000);
    }
    CHECK(ok);
    /* Rapid multi-create + set race against follower (regression test for MUST-FIX 1: reader never reports CORRUPT) */
    tsdb_sid last_sid = 0;
    for (int k = 0; k < 30; k++) {
        char nm[64];
        snprintf(nm, sizeof nm, "fol.burst.%d", k);
        tsdb_lossy cb = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
        CHECK(tsdb_series_create_lossy(w, nm, TSDB_FLOAT32, NULL, 0, &cb, &last_sid) == 0);
        tsdb_lossy cb2 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = 10000 + k};
        CHECK(tsdb_series_set_lossy(w, last_sid, &cb2, NULL) == 0);
    }
    CHECK(tsdb_flush(w) == 0);
    ok = false;
    for (int i = 0; i < 150; i++) {
        tsdb_sid fsid = 0;
        if (tsdb_series_lookup(f, "fol.burst.29", &fsid) == 0 && tsdb_series_lossy(f, fsid, &got) == 0 &&
            got.mode == TSDB_LOSSY_STEP10 && got.exp == 1) {
            ok = true;
            break;
        }
        usleep(20000);
    }
    CHECK(ok);
    tsdb_stats fst = {0};
    CHECK(tsdb_get_stats(f, &fst) == 0);
    CHECK(fst.follow_errors == 0);
    CHECK(tsdb_close(f) == 0);

    /* Backup cut the volume (bk_cut) and verify LOSSY + history survive in the cut */
    eng *e = tsdb_test_engine(w, 0);
    CHECK(e != NULL);
    if (e) {
        struct bk_cut_info bki;
        memset(&bki, 0, sizeof bki);
        int brc = bk_cut(e, dir, 1, &bki);
        CHECK(brc == 0);
        if (brc == 0) {
            CHECK(file_exists(bki.path, "LOSSY"));
            struct bk_cut_man man;
            memset(&man, 0, sizeof man);
            CHECK(bk_cut_verify(bki.path, &man) == 0);
            bool saw_lossy = false;
            for (size_t i = 0; i < man.nfiles; i++)
                if (strcmp(man.files[i].name, "LOSSY") == 0 && man.files[i].kind == BK_FILE_DICT)
                    saw_lossy = true;
            CHECK(saw_lossy);
            bk_cut_man_free(&man);
            tsdb_options oro;
            tsdb_options_init(&oro);
            oro.read_only = 1;
            tsdb *sdb = NULL;
            CHECK(tsdb_open(bki.path, &oro, &sdb) == 0);
            if (sdb) {
                tsdb_lossy sgot = {0};
                CHECK(tsdb_series_lossy(sdb, sid, &sgot) == 0 && sgot.mode == TSDB_LOSSY_BOUND && sgot.band == 0.2);
                size_t cnt = 0;
                CHECK(tsdb_series_lossy_history(sdb, sid, NULL, 0, &cnt) == 0 && cnt == 2);
                CHECK(tsdb_close(sdb) == 0);
            }
            bk_release(dir, 1);
        }
    }

    CHECK(tsdb_close(w) == 0);
    rm_rf(dir);
    rm_rf(sdir);
    printf("  follower reload & snapshot preservation: ok\n");
}

/* 7. Durability (fsync=1), fail-stop enforcement, replica MK_LOSSY apply, and CLI tier status check. */
static void test_durability_failstop_and_apply(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_dur", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_lossy cb = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid sid = 0;
    CHECK(tsdb_series_create_lossy(db, "dur.s", TSDB_FLOAT32, NULL, 0, &cb, &sid) == 0);
    int64_t ts = 1000;
    float v = 42.1234f;
    CHECK(tsdb_insert_series(db, sid, &ts, &v, 1) == 0);
    CHECK(tsdb_flush(db) == 0);

    /* Replica apply checks on eng: idempotent replay, mismatch refusal, gap refusal, unknown sid refusal */
    eng *e = tsdb_test_engine(db, 0);
    CHECK(e != NULL);
    if (e) {
        mk_lossy ml_same = {.series = TSDB_SID_LOCAL(sid),
                            .mode = TSDB_LOSSY_BOUND,
                            .exp = 0,
                            .rec_flags = LOSSY_REC_CREATE,
                            .from_ts = TSDB_LOSSY_TS_ALL,
                            .band = 0.05,
                            .record_off = 0};
        CHECK(lossy_apply_marker(e, &ml_same) == 0); /* identical replay ok */
        mk_lossy ml_diff = ml_same;
        ml_diff.band = 0.25;
        CHECK(lossy_apply_marker(e, &ml_diff) == TSDB_ERR_CORRUPT); /* mismatch refused */
        mk_lossy ml_gap = ml_same;
        ml_gap.record_off = 128;
        CHECK(lossy_apply_marker(e, &ml_gap) == TSDB_ERR_CORRUPT); /* gap refused */
        mk_lossy ml_unk = ml_same;
        ml_unk.series = 999;
        ml_unk.record_off = 32;
        CHECK(lossy_apply_marker(e, &ml_unk) == TSDB_ERR_CORRUPT); /* unknown series refused */
        /* Valid sequential apply at offset 32 */
        mk_lossy ml_next = {.series = TSDB_SID_LOCAL(sid),
                            .mode = TSDB_LOSSY_STEP10,
                            .exp = 1,
                            .rec_flags = 0,
                            .from_ts = 5000,
                            .band = 0.0,
                            .record_off = 32};
        CHECK(lossy_apply_marker(e, &ml_next) == 0);

        /* Fail-stop: once engine fails, lossy create and set must return TSDB_ERR_IO without writing LOSSY */
        uint64_t sz_before = lossy_file_size(e);
        /* Replicated leader guard (MUST-FIX 2): leader_open refuses lossy create/set cleanly with TSDB_ERR_INVALID */
        e->leader_open = true;
        uint32_t sl = 0;
        CHECK(eng_series_create_lossy(e, "dur.lead", TSDB_FLOAT32, 0, &cb, &sl) == TSDB_ERR_INVALID);
        tsdb_lossy cbl = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 9000};
        CHECK(eng_series_set_lossy(e, TSDB_SID_LOCAL(sid), &cbl, NULL) == TSDB_ERR_INVALID);
        e->leader_open = false;
        CHECK(lossy_file_size(e) == sz_before);

        eng_fail(e, "injected test failure", EIO);
        tsdb_sid s2 = 0;
        CHECK(tsdb_series_create_lossy(db, "dur.fail", TSDB_FLOAT32, NULL, 0, &cb, &s2) == TSDB_ERR_IO);
        tsdb_lossy cb2 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 10000};
        CHECK(tsdb_series_set_lossy(db, sid, &cb2, NULL) == TSDB_ERR_IO);
        CHECK(lossy_file_size(e) == sz_before);
    }
    CHECK(tsdb_close(db) == TSDB_ERR_IO); /* engine was failed via eng_fail */

    /* Reopen durably persisted DB and confirm both records intact */
    CHECK(tsdb_open(dir, &o, &db) == 0);
    tsdb_lossy got = {0};
    CHECK(tsdb_series_lossy(db, sid, &got) == 0 && got.mode == TSDB_LOSSY_STEP10 && got.exp == 1);
    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    printf("  durability (fsync=1), fail-stop & replica MK_LOSSY apply: ok\n");
}

#ifdef TSDB_EC
/* 8. Concurrent tier_add + first lossy create META edit serialization (regression for Round 2 MUST-FIX 1). */
struct tier_race_ctx {
    tsdb *db;
    const char *store_dir;
    int rc;
};

static void *tier_add_thread(void *v)
{
    struct tier_race_ctx *c = v;
    c->rc = tsdb_tier_add(c->db, c->store_dir, "ssd", TSDB_TIER_ALLOW_SHARED_DEV | TSDB_TIER_SINGLE_COPY);
    return NULL;
}

static void test_tier_meta_race(const char *root)
{
    for (int iter = 0; iter < 5; iter++) {
        char dir[1024], stdir[1024];
        snprintf(dir, sizeof dir, "%s/t_tmeta_%d", root, iter);
        snprintf(stdir, sizeof stdir, "%s/t_tstore_%d", root, iter);
        rm_rf(dir);
        rm_rf(stdir);
        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 0;
        tsdb *db = NULL;
        CHECK(tsdb_open(dir, &o, &db) == 0);

        struct tier_race_ctx tc = {db, stdir, -1};
        pthread_t th;
        pthread_create(&th, NULL, tier_add_thread, &tc);
        tsdb_lossy cb = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
        tsdb_sid sid = 0;
        int lrc = tsdb_series_create_lossy(db, "tr.s", TSDB_FLOAT32, NULL, 0, &cb, &sid);
        pthread_join(th, NULL);
        CHECK(tc.rc == 0 && lrc == 0);
        CHECK(file_contains(dir, "META", "lossy"));
        CHECK(file_contains(dir, "META", "db_id="));
        CHECK(tsdb_close(db) == 0);

        /* Reopen confirms neither db_id= nor requires=lossy was lost */
        CHECK(tsdb_open(dir, &o, &db) == 0);
        tsdb_lossy got = {0};
        CHECK(tsdb_series_lossy(db, sid, &got) == 0 && got.mode == TSDB_LOSSY_BOUND && got.band == 0.05);
        CHECK(tsdb_close(db) == 0);
        rm_rf(dir);
        rm_rf(stdir);
    }
    printf("  concurrent tier_add + lossy META edit serialization: ok\n");
}
#endif

int main(int argc, char **argv)
{
    const char *scratch = argc > 1 ? argv[1] : "/tmp";
    char root[512];
    snprintf(root, sizeof root, "%s/tsdb_test_lossy_%d", scratch, (int)getpid());
    mkdir(root, 0755);
    printf("test_lossy\n");
    test_default_lossless(root);
    test_catalog_and_recovery(root);
    test_write_paths_and_exact(root);
    test_transitions_and_race(root);
    test_bound_compression_and_queries(root);
    test_follower_and_snapshot(root);
    test_durability_failstop_and_apply(root);
#ifdef TSDB_EC
    test_tier_meta_race(root);
#endif
    rm_rf(root);
    if (failures) {
        fprintf(stderr, "test_lossy: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_lossy: ok\n");
    return 0;
}
