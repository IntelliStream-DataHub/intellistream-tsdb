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
#include "tsdb_calendar.h"
#include "../tools/datasets.h"
#include "../tools/dump.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

void tsdb_test_wal_state(tsdb *t, size_t *nwtail, uint64_t *removed, uint64_t *removed_synced);
static char SELF_EXE[PATH_MAX];
static char CRASHFS_SHIM[PATH_MAX + 32];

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
    char cmd[2048];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", path);
    int r = system(cmd);
    (void)r;
}

static bool file_exists(const char *dir, const char *name)
{
    char p[2048];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    struct stat st;
    return stat(p, &st) == 0;
}

static bool file_contains(const char *dir, const char *name, const char *needle)
{
    char p[2048];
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
    o.merge_threads = 0; /* test toggles e0->leader_open directly without concurrent merge_thread_main reads */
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
        /* leader_open without attached journal returns TSDB_ERR_UNAVAILABLE without creating LOSSY/META. */
        CHECK(tsdb_series_set_lossy(db, s1, &c_bad, NULL) == TSDB_ERR_UNAVAILABLE);
        tsdb_sid s_l = 0;
        CHECK(tsdb_series_create_lossy(db, "def.lead", TSDB_FLOAT32, NULL, 0, &c_bad, &s_l) == TSDB_ERR_UNAVAILABLE);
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
        if (db) {
            /* Subsequent plain create of id 4 must succeed and remain lossless (remnant was cut)! */
            tsdb_sid s4 = 0;
            CHECK(tsdb_series_create(db, "s.plain4", TSDB_FLOAT32, NULL, &s4) == 0);
            tsdb_lossy l4 = {0};
            CHECK(tsdb_series_lossy(db, s4, &l4) == 0 && l4.mode == TSDB_LOSSY_NONE);
            CHECK(tsdb_close(db) == 0);
            db = NULL;
        }
        struct stat st2;
        CHECK(stat(lp, &st2) == 0 && st2.st_size == st0.st_size);

        /* Multi-record torn create remnant: 2 valid create records for nseries (5) + 1 garbage aligned record -> cut whole. */
        int tfd = open(lp, O_WRONLY | O_APPEND);
        CHECK(tfd >= 0);
        uint8_t r1[LOSSY_REC_SIZE], r2[LOSSY_REC_SIZE], garb[LOSSY_REC_SIZE];
        quant_cfg qc1 = {.mode = QUANT_STEP10, .exp = 1, .band = 0.0};
        quant_cfg qc2 = {.mode = QUANT_STEP10, .exp = 0, .band = 0.0};
        lossy_rec_pack(r1, (uint64_t)st0.st_size, 5, TSDB_LOSSY_TS_ALL, &qc1, LOSSY_REC_CREATE);
        lossy_rec_pack(r2, (uint64_t)st0.st_size + LOSSY_REC_SIZE, 5, 50000, &qc2, LOSSY_REC_CREATE);
        memset(garb, 0xA5, sizeof garb);
        CHECK(write(tfd, r1, LOSSY_REC_SIZE) == LOSSY_REC_SIZE);
        CHECK(write(tfd, r2, LOSSY_REC_SIZE) == LOSSY_REC_SIZE);
        CHECK(write(tfd, garb, LOSSY_REC_SIZE) == LOSSY_REC_SIZE);
        close(tfd);
        CHECK(tsdb_open(dir, &o, &db) == 0);
        if (db) {
            CHECK(tsdb_close(db) == 0);
            db = NULL;
        }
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

    /* Write future-stamped row well past wall-clock now (rounded to 0.1) so W9 newest-row guard is exercised! */
    int64_t t_fut = eng_now_ms(tsdb_test_engine(db, 0)) + 10000000LL;
    float v2 = 1.23456f;
    CHECK(tsdb_insert_series(db, s, &t_fut, &v2, 1) == 0);

    /* Finer change: STEP10(1) -> STEP10(3) asking for from_ts=3000; engine must push eff_from_ts > t_fut! */
    tsdb_lossy c2 = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = 3000};
    CHECK(tsdb_series_set_lossy(db, s, &c2, &eff) == 0);
    CHECK(eff > t_fut);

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

    /* F1/F7 regression: no-flush create + small write -> follower lookup & WAL tail must report ±0.05 (never 0). */
    tsdb_sid nf_sid = 0;
    tsdb_lossy nf_cfg = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL}; /* ±0.05 */
    CHECK(tsdb_series_create_lossy(w, "fol.noflush", TSDB_FLOAT32, NULL, 0, &nf_cfg, &nf_sid) == 0);
    int64_t nf_ts = 20000;
    float nf_v = 7.777f;
    CHECK(tsdb_insert_series(w, nf_sid, &nf_ts, &nf_v, 1) == 0); /* NO flush! */
    /* Follower discovers series via lookup (eng_series_reload) and tails WAL row without any MANIFEST change */
    tsdb_sid f_nfsid = 0;
    CHECK(tsdb_series_lookup(f, "fol.noflush", &f_nfsid) == 0 && f_nfsid == nf_sid);
    tsdb_lossy nf_got = {0};
    CHECK(tsdb_series_lossy(f, f_nfsid, &nf_got) == 0 && nf_got.mode == TSDB_LOSSY_STEP10 && nf_got.exp == 1);
    double nf_ma = 0.0, nf_mr = 0.0;
    uint32_t nf_fl = 0;
    CHECK(tsdb_series_lossy_bound(f, f_nfsid, 0, 50000, &nf_ma, &nf_mr, &nf_fl) == 0);
    CHECK(nf_fl == TSDB_LOSSY_F_ABS && fabs(nf_ma - 0.05) < 1e-12);
    /* Wait for follower WAL tail to expose the small row and check query error bound */
    bool tailed = false;
    for (int i = 0; i < 100; i++) {
        tsdb_points pts = {0};
        if (tsdb_query_points(f, f_nfsid, 0, 50000, &pts) == 0) {
            if (pts.n == 1) {
                tsdb_query_stats fqs;
                tsdb_last_query_stats(&fqs);
                CHECK(fqs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(fqs.max_abs_error - 0.05) < 1e-12);
                tailed = true;
                tsdb_points_free(&pts);
                break;
            }
            tsdb_points_free(&pts);
        }
        usleep(20000);
    }
    CHECK(tailed);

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

    /* Follower ordering regression: opened before LOSSY exists (from_off == 0), then writer records a finer change
     * for A followed by a coarser change for B and a new lossy create C. Non-finer reload must defer ONLY A while
     * immediately applying B and C (never reporting B or C as exact), and full refresh must apply A with no dupes. */
    snprintf(dir, sizeof dir, "%s/t_follow_ord", root);
    rm_rf(dir);
    tsdb_options ow2, of2;
    tsdb_options_init(&ow2);
    ow2.fsync = 0;
    tsdb_options_init(&of2);
    of2.follow = 1;
    of2.refresh_ms = 60000; /* deterministic manual reload/refresh */
    tsdb *w2 = NULL, *f2 = NULL;
    CHECK(tsdb_open(dir, &ow2, &w2) == 0);
    CHECK(tsdb_open(dir, &of2, &f2) == 0); /* LOSSY does not exist yet: size == 0 */

    tsdb_sid sA = 0, sB = 0, sC = 0;
    tsdb_lossy cfgA0 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL}; /* ±0.5 */
    CHECK(tsdb_series_create_lossy(w2, "ord.A", TSDB_FLOAT32, NULL, 0, &cfgA0, &sA) == 0);
    CHECK(tsdb_series_create(w2, "ord.B", TSDB_FLOAT32, NULL, &sB) == 0);
    /* Write a row to A so A's finer change has a clear timestamp boundary */
    int64_t tA = 10000;
    float vA = 1.23f;
    CHECK(tsdb_insert_series(w2, sA, &tA, &vA, 1) == 0);
    /* A becomes finer (NONE), then B becomes coarser (STEP10(0)), then C is created lossy (STEP10(1)) */
    tsdb_lossy cfgA1 = {.mode = TSDB_LOSSY_NONE, .from_ts = TSDB_LOSSY_TS_NOW};
    CHECK(tsdb_series_set_lossy(w2, sA, &cfgA1, NULL) == 0);
    tsdb_lossy cfgB1 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_set_lossy(w2, sB, &cfgB1, NULL) == 0);
    tsdb_lossy cfgC0 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(w2, "ord.C", TSDB_FLOAT32, NULL, 0, &cfgC0, &sC) == 0);

    eng *fe2 = tsdb_test_engine(f2, 0);
    CHECK(fe2 != NULL);
    /* Non-finer reload from offset 0: A's create applied & A's finer deferred; B & C immediately applied! */
    CHECK(eng_series_reload(fe2) == 0);
    CHECK(lossy_has_deferred(fe2));
    CHECK(lossy_series_deferred(fe2, (uint32_t)sA));
    CHECK(!lossy_series_deferred(fe2, (uint32_t)sB));
    CHECK(!lossy_series_deferred(fe2, (uint32_t)sC));
    tsdb_lossy gA = {0}, gB = {0}, gC = {0};
    CHECK(tsdb_series_lossy(f2, sA, &gA) == 0 && gA.mode == TSDB_LOSSY_STEP10 && gA.exp == 0);
    CHECK(tsdb_series_lossy(f2, sB, &gB) == 0 && gB.mode == TSDB_LOSSY_STEP10 && gB.exp == 0);
    CHECK(tsdb_series_lossy(f2, sC, &gC) == 0 && gC.mode == TSDB_LOSSY_STEP10 && gC.exp == 1);

    /* Full refresh swaps the view and applies A's finer entry without duplicating B or C */
    CHECK(eng_refresh(fe2) == 0);
    CHECK(!lossy_has_deferred(fe2));
    CHECK(!lossy_series_deferred(fe2, (uint32_t)sA));
    CHECK(tsdb_series_lossy(f2, sA, &gA) == 0 && gA.mode == TSDB_LOSSY_NONE);
    size_t hA = 0, hB = 0, hC = 0;
    CHECK(tsdb_series_lossy_history(f2, sA, NULL, 0, &hA) == 0 && hA == 2);
    CHECK(tsdb_series_lossy_history(f2, sB, NULL, 0, &hB) == 0 && hB == 1);
    CHECK(tsdb_series_lossy_history(f2, sC, NULL, 0, &hC) == 0 && hC == 1);

    /* Corrupt a new record before a valid trailing record -> eng_series_reload must propagate CORRUPT (not swallow) */
    char lpath[1088];
    snprintf(lpath, sizeof lpath, "%s/LOSSY", dir);
    int lfd = open(lpath, O_RDWR);
    CHECK(lfd >= 0);
    if (lfd >= 0) {
        struct stat lst;
        CHECK(fstat(lfd, &lst) == 0);
        uint8_t bad[LOSSY_REC_SIZE], good[LOSSY_REC_SIZE];
        memset(bad, 0xAA, sizeof bad);
        quant_cfg qc = {.mode = QUANT_STEP10, .exp = -1};
        lossy_rec_pack(good, (uint64_t)lst.st_size + LOSSY_REC_SIZE, (uint32_t)sC, 999999999LL, &qc, 0);
        CHECK(pwrite(lfd, bad, sizeof bad, lst.st_size) == LOSSY_REC_SIZE);
        CHECK(pwrite(lfd, good, sizeof good, lst.st_size + LOSSY_REC_SIZE) == LOSSY_REC_SIZE);
        close(lfd);
        CHECK(eng_series_reload(fe2) == TSDB_ERR_CORRUPT);
    }

    CHECK(tsdb_close(f2) == 0);
    CHECK(tsdb_close(w2) == 0);
    rm_rf(dir);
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
    o.merge_threads = 0; /* test toggles e->leader_open directly without concurrent merge_thread_main reads */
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
        /* Replicated leader guard without journal: leader_open && !eng_jr returns TSDB_ERR_UNAVAILABLE. */
        e->leader_open = true;
        uint32_t sl = 0;
        CHECK(eng_series_create_lossy(e, "dur.lead", TSDB_FLOAT32, 0, &cb, &sl) == TSDB_ERR_UNAVAILABLE);
        tsdb_lossy cbl = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 9000};
        CHECK(eng_series_set_lossy(e, TSDB_SID_LOCAL(sid), &cbl, NULL) == TSDB_ERR_UNAVAILABLE);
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

/* 9. Track L4a: Query approximate-answer stats (ABI 9, A1-A4), W15 view isolation,
 *    multi-entry create history, set_lossy_multi (W13), and S5 MK_LOSSY_CREATE marker + replica apply. */
static int noop_vals_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts;
    (void)v;
    *(size_t *)ctx += n;
    return 0;
}

static void test_l4a_bounds_history_multi_and_s5(const char *root)
{
    char dir[1024], vol2[1024], rdir[1024];
    snprintf(dir, sizeof dir, "%s/t_l4a", root);
    snprintf(vol2, sizeof vol2, "%s/t_l4a_v2", root);
    snprintf(rdir, sizeof rdir, "%s/t_l4a_rep", root);
    rm_rf(dir);
    rm_rf(vol2);
    rm_rf(rdir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    uint32_t v2 = 0;
    CHECK(tsdb_volume_add(db, vol2, &v2) == 0 && v2 == 1);

    /* Exact series, absolute-bound series, relative-mantissa series, and multi-entry create history */
    tsdb_sid s_exact = 0, s_abs = 0, s_rel = 0, s_hist = 0, s_v2 = 0;
    CHECK(tsdb_series_create(db, "l4a.exact", TSDB_FLOAT64, NULL, &s_exact) == 0);
    tsdb_lossy c_abs = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "l4a.abs", TSDB_FLOAT64, NULL, 0, &c_abs, &s_abs) == 0);
    tsdb_lossy c_rel = {.mode = TSDB_LOSSY_MANTISSA, .exp = 10, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "l4a.rel", TSDB_FLOAT32, NULL, 0, &c_rel, &s_rel) == 0);
    CHECK(tsdb_series_create(db, "l4a.v2", TSDB_FLOAT64, vol2, &s_v2) == 0);

    tsdb_lossy h_in[2] = {
        {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL}, /* step 0.1 -> ±0.05 */
        {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 50000},             /* step 1.0 -> ±0.5 */
    };
    CHECK(tsdb_series_create_lossy_history(db, "l4a.hist", TSDB_FLOAT64, NULL, 0, h_in, 2, &s_hist) == 0);
    /* Idempotent retry with identical history succeeds; different history fails */
    tsdb_sid s_hist2 = 0;
    CHECK(tsdb_series_create_lossy_history(db, "l4a.hist", TSDB_FLOAT64, NULL, 0, h_in, 2, &s_hist2) == 0 &&
          s_hist2 == s_hist);
    CHECK(tsdb_series_create_lossy(db, "l4a.hist", TSDB_FLOAT64, NULL, 0, &h_in[0], &s_hist2) == TSDB_ERR_INVALID);
    tsdb_lossy h_got[4];
    size_t h_cnt = 0;
    CHECK(tsdb_series_lossy_history(db, s_hist, h_got, 4, &h_cnt) == 0 && h_cnt == 2);
    CHECK(h_got[0].exp == 1 && h_got[1].exp == 0 && h_got[1].from_ts == 50000);

    int64_t ts[10];
    double dv[10];
    float fv[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = 10000 + i * 10000; /* 10s .. 100s */
        dv[i] = 20.0 + i * 0.1234;
        fv[i] = 100.0f + i * 0.5f;
    }
    tsdb_values cv64 = {TSDB_FLOAT64, dv, NULL};
    tsdb_values cv32 = {TSDB_FLOAT32, fv, NULL};
    CHECK(tsdb_insert_series_values(db, s_exact, ts, &cv64, 10) == 0);
    CHECK(tsdb_insert_series_values(db, s_abs, ts, &cv64, 10) == 0);
    CHECK(tsdb_insert_series_values(db, s_rel, ts, &cv32, 10) == 0);
    CHECK(tsdb_insert_series_values(db, s_hist, ts, &cv64, 10) == 0);
    CHECK(tsdb_flush(db) == 0);

    /* ABI 9 query stats: exact -> 0, abs -> 0.05 / F_ABS, rel -> 2^-11 / F_REL */
    tsdb_query_stats qs;
    size_t got_n = 0;
    CHECK(tsdb_query_values(db, s_exact, 0, 200000, NULL, noop_vals_cb, &got_n) == 0 && got_n == 10);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == 0 && qs.max_abs_error == 0.0 && qs.max_rel_error == 0.0);

    got_n = 0;
    CHECK(tsdb_query_values(db, s_abs, 0, 200000, NULL, noop_vals_cb, &got_n) == 0 && got_n == 10);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(qs.max_abs_error - 0.05) < 1e-12 && qs.max_rel_error == 0.0);

    /* Agg, Spread, LTTB, TWA */
    tsdb_bucket *bk = NULL;
    size_t nbk = 0;
    CHECK(tsdb_query_agg(db, s_rel, 0, 200000, 0, &bk, &nbk) == 0 && nbk == 1);
    free(bk);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_REL && qs.max_abs_error == 0.0 &&
          fabs(qs.max_rel_error - ldexp(1.0, -11)) < 1e-12);

    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    tsdb_twa_opts topts = {.method = TSDB_TWA_STEP, .max_gap_ms = 0};
    /* A3: TWA over [60000, 70000) on s_hist carries in row at <=60000 (from_ts 50000 -> ±0.5) */
    CHECK(tsdb_query_twa(db, s_hist, 60000, 70000, 10000, &topts, &tb, &ntb) == 0 && ntb == 1);
    free(tb);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(qs.max_abs_error - 0.5) < 1e-12);

    /* A4d: local-calendar bucket & TWA edge probes touching coarser [50000..) must not leak ±0.5 into [0, 45000). */
    tsdb_group loc_g = {TSDB_DAY, 1, "Europe/Oslo"};
    CHECK(tsdb_query_group_local(db, s_hist, 0, 45000, &loc_g, NULL, &bk, &nbk) == 0 && nbk == 1);
    free(bk);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(qs.max_abs_error - 0.05) < 1e-12 && qs.max_rel_error == 0.0);
    CHECK(tsdb_query_twa_group_local(db, s_hist, 10000, 45000, &loc_g, &topts, &tb, &ntb) == 0 && ntb == 1);
    free(tb);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(qs.max_abs_error - 0.05) < 1e-12 && qs.max_rel_error == 0.0);
    /* A3: linear TWA over [10000, 45000) DOES interpolate to the closing reading at 50000 (±0.5). */
    tsdb_twa_opts topts_lin = {.method = TSDB_TWA_LINEAR, .max_gap_ms = 0};
    CHECK(tsdb_query_twa_group_local(db, s_hist, 10000, 45000, &loc_g, &topts_lin, &tb, &ntb) == 0 && ntb == 1);
    free(tb);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == TSDB_LOSSY_F_ABS && fabs(qs.max_abs_error - 0.5) < 1e-12 && qs.max_rel_error == 0.0);

    /* A1: multi-series folds max/OR across abs + rel + exact */
    tsdb_sid mids[3] = {s_exact, s_abs, s_rel};
    tsdb_multi_query mq = {.kind = TSDB_MULTI_BUCKETS, .start = 0, .end = 200000, .interval_ms = 0};
    tsdb_series_result *mres = NULL;
    CHECK(tsdb_query_multi_collect(db, &mq, mids, 3, NULL, &mres) == 0);
    tsdb_series_results_free(mres, 3);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == (TSDB_LOSSY_F_ABS | TSDB_LOSSY_F_REL));
    CHECK(fabs(qs.max_abs_error - 0.05) < 1e-12 && fabs(qs.max_rel_error - ldexp(1.0, -11)) < 1e-12);

    /* A2/A3/A4b: tsdb_latest reports combined bounds and empty call resets to 0 */
    tsdb_latest_result lres[3];
    CHECK(tsdb_latest(db, mids, 3, NULL, lres) == 0);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == (TSDB_LOSSY_F_ABS | TSDB_LOSSY_F_REL));
    CHECK(fabs(qs.max_abs_error - 0.05) < 1e-12 && fabs(qs.max_rel_error - ldexp(1.0, -11)) < 1e-12);
    CHECK(tsdb_latest(db, mids, 0, NULL, lres) == 0);
    tsdb_last_query_stats(&qs);
    CHECK(qs.lossy_flags == 0 && qs.max_abs_error == 0.0 && qs.max_rel_error == 0.0);

    /* W15: view isolation against late finer change */
    eng *e0 = tsdb_test_engine(db, 0);
    CHECK(e0 != NULL);
    uint64_t fseq_before = atomic_load(&e0->lossy_finer_seq);
    tsdb_lossy finer_none = {.mode = TSDB_LOSSY_NONE, .from_ts = TSDB_LOSSY_TS_NOW};
    int64_t eff_ft = 0;
    CHECK(tsdb_series_set_lossy(db, s_abs, &finer_none, &eff_ft) == 0);
    CHECK(atomic_load(&e0->lossy_finer_seq) > fseq_before);
    /* A snapshot taken BEFORE the finer change still sees ±0.05 past eff_ft; a fresh query at eff_ft+1000 sees exact */
    qstats qold = {0}, qnew = {0};
    cur_qstats = &qold;
    lossy_note_qstats(e0, TSDB_SID_LOCAL(s_abs), eff_ft, eff_ft + 1000, fseq_before);
    cur_qstats = &qnew;
    lossy_note_qstats(e0, TSDB_SID_LOCAL(s_abs), eff_ft, eff_ft + 1000, atomic_load(&e0->lossy_finer_seq));
    cur_qstats = NULL;
    CHECK(atomic_load(&qold.lossy_flags) == TSDB_LOSSY_F_ABS);
    CHECK(atomic_load(&qnew.lossy_flags) == 0);

    /* W13: tsdb_series_set_lossy_multi across volumes + duplicate/malformed rejection + PARTIAL *done */
    tsdb_lossy c_m = {.mode = TSDB_LOSSY_STEP10, .exp = -2, .from_ts = TSDB_LOSSY_TS_NOW};
    tsdb_sid dup_ids[2] = {s_exact, s_exact};
    CHECK(tsdb_series_set_lossy_multi(db, dup_ids, 2, &c_m, NULL, NULL) == TSDB_ERR_INVALID);
    /* Malformed id (0) after valid id must be refused BEFORE mutating s_exact, with *done == 0 */
    tsdb_sid bad_ids[2] = {s_exact, 0};
    size_t mdone = 99;
    CHECK(tsdb_series_set_lossy_multi(db, bad_ids, 2, &c_m, NULL, &mdone) == TSDB_ERR_INVALID && mdone == 0);
    tsdb_lossy g1 = {0}, g2 = {0};
    CHECK(tsdb_series_lossy(db, s_exact, &g1) == 0 && g1.mode == TSDB_LOSSY_NONE);
    /* Multi-volume PARTIAL: vol 0 batch succeeds, vol 1 unknown series fails -> TSDB_ERR_PARTIAL with *done == 1 */
    tsdb_sid part_ids[2] = {s_exact, TSDB_SID(v2, 99999)};
    int64_t part_fts[2] = {0, 0};
    mdone = 0;
    CHECK(tsdb_series_set_lossy_multi(db, part_ids, 2, &c_m, part_fts, &mdone) == TSDB_ERR_PARTIAL && mdone == 1);
    CHECK(tsdb_series_lossy(db, s_exact, &g1) == 0 && g1.mode == TSDB_LOSSY_STEP10 && g1.exp == -2);
    /* Full multi-volume batch succeeds */
    tsdb_lossy c_m2 = {.mode = TSDB_LOSSY_STEP10, .exp = -3, .from_ts = TSDB_LOSSY_TS_NOW};
    tsdb_sid multi_ids[2] = {s_exact, s_v2};
    int64_t multi_fts[2] = {0, 0};
    mdone = 0;
    CHECK(tsdb_series_set_lossy_multi(db, multi_ids, 2, &c_m2, multi_fts, &mdone) == 0 && mdone == 2);
    CHECK(tsdb_series_lossy(db, s_exact, &g1) == 0 && g1.mode == TSDB_LOSSY_STEP10 && g1.exp == -3);
    CHECK(tsdb_series_lossy(db, s_v2, &g2) == 0 && g2.mode == TSDB_LOSSY_STEP10 && g2.exp == -3);
    /* O(1) active_lossy_series counter tracks active lossy series accurately (s_rel, s_hist, s_exact active on vol 0) */
    CHECK(eng_lossy_series_count(e0) == 3);

    /* S5/S6: MK_LOSSY(MK_LOSSY_CREATE) single-marker encode/decode + replica apply + idempotent replay */
    uint8_t hbuf[2 * MK_LOSSY_HIST_ENTRY];
    mk_lossy_hist_put(hbuf, 0, TSDB_LOSSY_STEP10, -1, TSDB_LOSSY_TS_ALL, 0.0);
    mk_lossy_hist_put(hbuf, 1, TSDB_LOSSY_BOUND, 0, 50000, 0.25);
    mk m_in = {0};
    m_in.type = MK_LOSSY;
    m_in.flags = MK_LOSSY_CREATE;
    m_in.span = 1;
    m_in.u.lossy = (mk_lossy){
        .series = 0,
        .record_off = 0,
        .vtype = TSDB_FLOAT64,
        .sflags = 0,
        .name = "rep.lossy",
        .name_len = 9,
        .nhist = 2,
        .hist = hbuf,
    };
    uint8_t *enc = NULL;
    size_t elen = 0;
    CHECK(mk_encode(&m_in, &enc, &elen) == 0 && enc != NULL);
    mk m_out = {0};
    CHECK(mk_decode(enc, elen, &m_out) == 0);
    CHECK(m_out.type == MK_LOSSY && m_out.flags == MK_LOSSY_CREATE && m_out.u.lossy.nhist == 2 &&
          m_out.u.lossy.name_len == 9 && memcmp(m_out.u.lossy.name, "rep.lossy", 9) == 0);

    tsdb *rdb = NULL;
    CHECK(tsdb_open(rdir, &o, &rdb) == 0);
    eng *re = tsdb_test_engine(rdb, 0);
    CHECK(re != NULL);
    CHECK(lossy_apply_create_marker(re, &m_out.u.lossy) == 0);
    /* Idempotent second apply succeeds */
    CHECK(lossy_apply_create_marker(re, &m_out.u.lossy) == 0);
    tsdb_sid rsid = 0;
    CHECK(tsdb_series_lookup(rdb, "rep.lossy", &rsid) == 0 && TSDB_SID_LOCAL(rsid) == 0);
    tsdb_lossy rh[4];
    size_t rcnt = 0;
    CHECK(tsdb_series_lossy_history(rdb, rsid, rh, 4, &rcnt) == 0 && rcnt == 2);
    CHECK(rh[0].mode == TSDB_LOSSY_STEP10 && rh[0].exp == -1);
    CHECK(rh[1].mode == TSDB_LOSSY_BOUND && rh[1].from_ts == 50000 && fabs(rh[1].band - 0.25) < 1e-12);
    /* Diverged replay fails with CORRUPT */
    mk_lossy_hist_put(hbuf, 1, TSDB_LOSSY_BOUND, 0, 50000, 0.5);
    m_out.u.lossy.hist = hbuf;
    CHECK(lossy_apply_create_marker(re, &m_out.u.lossy) == TSDB_ERR_CORRUPT);
    free(enc);

    CHECK(tsdb_close(rdb) == 0);
    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    rm_rf(vol2);
    rm_rf(rdir);
    printf("  L4a query bounds (ABI 9), W15, multi-set & S5 create marker: ok\n");
}

/* 10. W11 wtail built without partition_classes when has_lossy is set (kills wtailnoclass). */
static void test_wtail_no_class(const char *root)
{
    char dir[1024];
    snprintf(dir, sizeof dir, "%s/t_wtail", root);
    rm_rf(dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_classes = 0; /* classes OFF */
    o.merge_threads = 0;
    o.fsync = 1;
    o.flush_interval_ms = 3600000;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    eng *e0 = tsdb_test_engine(db, 0);
    CHECK(e0 != NULL && !e0->cls_on);

    tsdb_sid s = 0;
    tsdb_lossy c = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "wt.lossy", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &c, &s) == 0);

    int64_t t_fut = eng_now_ms(e0) + 20000000LL;
    double val = 42.7;
    tsdb_values v = {.type = TSDB_FLOAT64, .values = &val};
    CHECK(tsdb_insert_series_values(db, s, &t_fut, &v, 1) == 0);
    CHECK(tsdb_flush(db) == 0);

    size_t nwtail = 0;
    uint64_t rem = 0, rem_sync = 0;
    tsdb_test_wal_state(db, &nwtail, &rem, &rem_sync);
    CHECK(nwtail >= 1);
    int64_t wmax = cls_test_wal_newest(e0, TSDB_SID_LOCAL(s));
    CHECK(wmax >= t_fut);

    CHECK(tsdb_close(db) == 0);
    rm_rf(dir);
    printf("  W11 wtail without partition_classes (kills wtailnoclass): ok\n");
}

/* 11. Export post-check when lossy history grows mid-export (kills exporthistonce). */
#ifdef TSDB_TEST_HOOKS
static void hook_grow_lossy(tsdb *db, tsdb_sid id)
{
    tsdb_lossy coarser = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 1700000050000LL};
    (void)tsdb_series_set_lossy(db, id, &coarser, NULL);
}
#endif

static void test_exporthistonce(const char *root)
{
#ifndef TSDB_TEST_HOOKS
    (void)root;
    printf("  export mid-stream history growth refusal: skipped (TSDB_TEST_HOOKS=0)\n");
    return;
#else
    char dir[1024], out[1024];
    snprintf(dir, sizeof dir, "%s/t_exhist", root);
    snprintf(out, sizeof out, "%s/t_exhist.dump", root);
    rm_rf(dir);
    unlink(out);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_sid s = 0;
    tsdb_lossy c = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "ex.s", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &c, &s) == 0);
    int64_t ts = 1700000000000LL;
    double d = 1.23;
    tsdb_values v = {.type = TSDB_FLOAT64, .values = &d};
    CHECK(tsdb_insert_series_values(db, s, &ts, &v, 1) == 0);

    dump_writer *dw = NULL;
    CHECK(dump_writer_open(out, true, 0, FORMAT_VERSION, TSDB_TS_MIN, TSDB_TS_MAX, &dw) == 0 && dw != NULL);
    if (dw) {
        dump_test_after_lossy_rec = hook_grow_lossy;
        int rc = dump_writer_export_db(dw, db, NULL, NULL, 0);
        dump_test_after_lossy_rec = NULL;
        CHECK(rc != 0); /* must fail because history grew mid-export (kills exporthistonce) */
        (void)dump_writer_close(dw, rc == 0, NULL, NULL, NULL);
    }

    CHECK(tsdb_close(db) == 0);
    unlink(out);
    rm_rf(dir);
    printf("  export mid-stream history growth refusal (kills exporthistonce): ok\n");
#endif
}

/* 12. crashfs power-loss sweep across META -> LOSSY -> SERIES (kills createseriesfirst & createorphankeep). */
static int crashfs_lossy_child(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    tsdb_sid s1 = 0, s2 = 0;
    tsdb_lossy c1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy c2 = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    if (tsdb_series_create_lossy(db, "cf.s1", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &c1, &s1) != 0) {
        tsdb_close(db);
        return 3;
    }
    if (tsdb_series_create_lossy(db, "cf.s2", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &c2, &s2) != 0) {
        tsdb_close(db);
        return 4;
    }
    if (tsdb_close(db) != 0)
        return 5;
    exit(0); /* run crashfs at-exit destructor */
}

static int crashfs_rules_child(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    uint64_t r1 = 0, r2 = 0;
    tsdb_lossy c1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy c2 = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_NOW};
    if (tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "cf.fut.", &c1, 0, &r1) != 0) {
        tsdb_close(db);
        return 3;
    }
    if (tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "cf.base", &c2, TSDB_LOSSY_RULE_EXISTING, &r2) != 0) {
        tsdb_close(db);
        return 4;
    }
    tsdb_sid s_fut = 0;
    if (tsdb_series_create(db, "cf.fut.s1", TSDB_FLOAT64, NULL, &s_fut) != 0) {
        tsdb_close(db);
        return 5;
    }
    if (tsdb_lossy_rule_drop(db, 0, r1) != 0) {
        tsdb_close(db);
        return 6;
    }
    if (tsdb_close(db) != 0)
        return 7;
    exit(0);
}

#ifndef __APPLE__
static int run_crashfs_child_flag(const char *dir, int warmup, int seed, const char *mut_name, const char *flag)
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
        if (mut_name && *mut_name)
            execl(SELF_EXE, "test_lossy", "--mutant", mut_name, flag, dir, (char *)NULL);
        else
            execl(SELF_EXE, "test_lossy", flag, dir, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid)
        return -1;
    if (WIFEXITED(st))
        return WEXITSTATUS(st);
    return 100 + WTERMSIG(st);
}

static int run_crashfs_child(const char *dir, int warmup, int seed, const char *mut_name)
{
    return run_crashfs_child_flag(dir, warmup, seed, mut_name, "--child");
}

static void test_crashfs_rules_sweep(const char *root)
{
    if (!CRASHFS_SHIM[0] || access(CRASHFS_SHIM, R_OK) != 0) {
        printf("  crashfs rules add/existing/create/drop sweep: skipped (%s not built)\n", CRASHFS_SHIM);
        return;
    }
    char cdir[1024];
    snprintf(cdir, sizeof cdir, "%s/t_crashfs_rules", root);
    int seen_0 = 0, seen_r1 = 0, seen_r2 = 0, seen_s1 = 0, seen_drop = 0, consec_ok = 0, steps = 0;
    for (int w = 0; w < 140; w++) {
        rm_rf(cdir);
        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 1;
        o.merge_threads = 0;
        tsdb *base = NULL;
        CHECK(tsdb_open(cdir, &o, &base) == 0);
        tsdb_sid bs = 0;
        CHECK(tsdb_series_create(base, "cf.base", TSDB_FLOAT64, NULL, &bs) == 0);
        CHECK(tsdb_close(base) == 0);

        int ex = run_crashfs_child_flag(cdir, w, 200 + w, NULL, "--child-rules");
        CHECK(ex == 0 || ex == 99);
        steps++;

        tsdb *rec = NULL;
        int orc = tsdb_open(cdir, &o, &rec);
        CHECK(orc == 0);
        if (orc == 0) {
            tsdb_lossy_rule rl[8];
            size_t nr = 0;
            CHECK(tsdb_lossy_rule_list(rec, 0, rl, 8, &nr) == 0);
            bool has_r1 = false, has_r2 = false;
            for (size_t i = 0; i < nr; i++) {
                if (rl[i].id == 1)
                    has_r1 = true;
                if (rl[i].id == 2)
                    has_r2 = true;
            }
            tsdb_sid b_id = 0, f_id = 0;
            CHECK(tsdb_series_lookup(rec, "cf.base", &b_id) == 0);
            tsdb_lossy bl = {0};
            CHECK(tsdb_series_lossy(rec, b_id, &bl) == 0);
            /* If r2 (EXISTING) is present, cf.base MUST carry BOUND(0.05); if absent, cf.base MUST be NONE. */
            if (has_r2)
                CHECK(bl.mode == TSDB_LOSSY_BOUND && fabs(bl.band - 0.05) < 1e-12);
            else
                CHECK(bl.mode == TSDB_LOSSY_NONE);
            int frc = tsdb_series_lookup(rec, "cf.fut.s1", &f_id);
            if (frc == 0) {
                /* cf.fut.s1 was created after r1 and before r1's drop, so it MUST carry STEP10(1). */
                tsdb_lossy fl = {0};
                CHECK(tsdb_series_lossy(rec, f_id, &fl) == 0);
                CHECK(fl.mode == TSDB_LOSSY_STEP10 && fl.exp == 1);
                if (!has_r1)
                    seen_drop++;
                else
                    seen_s1++;
            } else if (has_r2) {
                seen_r2++;
            } else if (has_r1) {
                seen_r1++;
            } else {
                seen_0++;
            }
            /* After r1 is dropped, a new cf.fut.after series MUST be lossless. */
            if (frc == 0 && !has_r1) {
                tsdb_sid aft = 0;
                tsdb_lossy al = {0};
                CHECK(tsdb_series_create(rec, "cf.fut.after", TSDB_FLOAT64, NULL, &aft) == 0);
                CHECK(tsdb_series_lossy(rec, aft, &al) == 0 && al.mode == TSDB_LOSSY_NONE);
            }
            CHECK(tsdb_close(rec) == 0);
        }
        if (ex == 0) {
            if (++consec_ok >= 4)
                break;
        } else {
            consec_ok = 0;
        }
    }
    CHECK(seen_drop > 0);
    rm_rf(cdir);
    printf("  crashfs rules add/existing/create/drop sweep (%d steps: none=%d r1=%d r2=%d s1=%d drop=%d): ok\n", steps,
           seen_0, seen_r1, seen_r2, seen_s1, seen_drop);
}

static void test_crashfs_create_sweep(const char *root, const char *mut_name)
{
    if (!CRASHFS_SHIM[0] || access(CRASHFS_SHIM, R_OK) != 0) {
        printf("  crashfs META->LOSSY->SERIES sweep: skipped (%s not built)\n", CRASHFS_SHIM);
        return;
    }
    char cdir[1024], lpath[1088];
    snprintf(cdir, sizeof cdir, "%s/t_crashfs", root);
    snprintf(lpath, sizeof lpath, "%s/LOSSY", cdir);

    int seen_none = 0, seen_s1_only = 0, seen_both = 0, consec_ok = 0, steps = 0;
    for (int w = 0; w < 120; w++) {
        rm_rf(cdir);
        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 1;
        o.merge_threads = 0;
        tsdb *base = NULL;
        CHECK(tsdb_open(cdir, &o, &base) == 0);
        tsdb_sid bs = 0;
        CHECK(tsdb_series_create(base, "cf.base", TSDB_FLOAT64, NULL, &bs) == 0);
        CHECK(tsdb_close(base) == 0);

        int ex = run_crashfs_child(cdir, w, 100 + w, mut_name);
        steps++;

        tsdb *db = NULL;
        int orc = tsdb_open(cdir, &o, &db);
        CHECK(orc == 0 && db != NULL);
        if (orc != 0 || !db)
            break;

        tsdb_sid id1 = 0, id2 = 0;
        bool has1 = tsdb_series_lookup(db, "cf.s1", &id1) == 0;
        bool has2 = tsdb_series_lookup(db, "cf.s2", &id2) == 0;
        if (has1) {
            tsdb_lossy got = {0};
            CHECK(tsdb_series_lossy(db, id1, &got) == 0 && got.mode == TSDB_LOSSY_STEP10 && got.exp == 1);
        }
        if (has2) {
            tsdb_lossy got = {0};
            CHECK(tsdb_series_lossy(db, id2, &got) == 0 && got.mode == TSDB_LOSSY_BOUND && fabs(got.band - 0.05) < 1e-12);
        }
        /* Verify any orphan create-remnant was truncated on reopen (kills createorphankeep). */
        int present = (has1 ? 1 : 0) + (has2 ? 1 : 0);
        struct stat lst;
        if (stat(lpath, &lst) == 0)
            CHECK((uint64_t)lst.st_size == (uint64_t)present * LOSSY_REC_SIZE);
        else
            CHECK(present == 0);

        /* Creating a plain series after recovery must always be lossless (never inherit an orphan LOSSY record). */
        tsdb_sid pa = 0;
        CHECK(tsdb_series_create(db, "cf.plain_after", TSDB_FLOAT64, NULL, &pa) == 0);
        tsdb_lossy gp = {0};
        CHECK(tsdb_series_lossy(db, pa, &gp) == 0 && gp.mode == TSDB_LOSSY_NONE);

        CHECK(tsdb_close(db) == 0);

        if (!has1 && !has2)
            seen_none++;
        else if (has1 && !has2)
            seen_s1_only++;
        else if (has1 && has2)
            seen_both++;

        if (ex == 0 && has1 && has2) {
            if (++consec_ok >= 3)
                break;
        } else {
            consec_ok = 0;
        }
    }
    CHECK(seen_none > 0 && seen_both > 0);
    rm_rf(cdir);
    printf("  crashfs META->LOSSY->SERIES sweep (%d steps: none=%d s1=%d both=%d): ok\n", steps, seen_none,
           seen_s1_only, seen_both);
}
#else
static void test_crashfs_create_sweep(const char *root, const char *mut_name)
{
    (void)root;
    (void)mut_name;
    printf("  crashfs META->LOSSY->SERIES sweep: skipped (Linux only)\n");
}
#endif

static void test_lossy_rules(const char *root)
{
    char d[1024], v1[1088];
    snprintf(d, sizeof d, "%s/t_rules", root);
    snprintf(v1, sizeof v1, "%s/t_rules_v1", root);
    rm_rf(d);
    rm_rf(v1);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;

    tsdb *db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    uint32_t v1_idx = 0;
    CHECK(tsdb_volume_add(db, v1, &v1_idx) == 0 && v1_idx == 1);

    /* 1. Default remains 100% lossless when no rule exists. */
    tsdb_sid pre_plain = 0, pre_temp = 0, pre_int = 0;
    CHECK(tsdb_series_create(db, "other/pre", TSDB_FLOAT64, NULL, &pre_plain) == 0);
    CHECK(tsdb_series_create(db, "temp/pre", TSDB_FLOAT64, NULL, &pre_temp) == 0);
    CHECK(tsdb_series_create(db, "temp/cnt", TSDB_INT64, NULL, &pre_int) == 0);
    tsdb_lossy cur = {0};
    CHECK(tsdb_series_lossy(db, pre_plain, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, pre_temp, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);

    /* 2. Validation: invalid selector, trailing backslash, non-zero pat for ALL, bad mode, bad flags. */
    tsdb_lossy step1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy step2 = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy f64only = {.mode = TSDB_LOSSY_STEP10, .exp = 12, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy bound05 = {.mode = TSDB_LOSSY_BOUND, .band = 0.05, .from_ts = TSDB_LOSSY_TS_ALL};
    uint64_t rid = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_ALL, "bad", &step1, 0, &rid) == TSDB_ERR_INVALID);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "", &step1, 0, &rid) == TSDB_ERR_INVALID);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_GLOB, "abc\\", &step1, 0, &rid) == TSDB_ERR_INVALID);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "x/", &step1, 0x99u, &rid) == TSDB_ERR_INVALID);

    /* 3. P2: volume 0 targets root ONLY (not volume 1). */
    uint64_t r_all = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_ALL, NULL, &step1, 0, &r_all) == 0 && r_all == 1);
    tsdb_sid v0_s = 0, v1_s = 0;
    CHECK(tsdb_series_create(db, "any/v0", TSDB_FLOAT64, NULL, &v0_s) == 0);
    CHECK(tsdb_series_create(db, "any/v1", TSDB_FLOAT64, v1, &v1_s) == 0);
    CHECK(tsdb_series_lossy(db, v0_s, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_series_lossy(db, v1_s, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    /* pre-existing series untouched by future-only rule */
    CHECK(tsdb_series_lossy(db, pre_plain, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);

    /* 4. Newest matching rule wins: prefix overrides all, glob overrides prefix, name overrides all. */
    uint64_t r_pref = 0, r_glob = 0, r_name = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "temp/", &step2, 0, &r_pref) == 0);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_GLOB, "temp/room?/sensor*", &bound05, 0, &r_glob) == 0);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "temp/exact", &f64only, 0, &r_name) == 0);

    tsdb_sid s_pref = 0, s_glob = 0, s_name = 0, s_f32_skip = 0, s_explicit = 0, s_int_skip = 0;
    CHECK(tsdb_series_create(db, "temp/other", TSDB_FLOAT64, NULL, &s_pref) == 0);
    CHECK(tsdb_series_create(db, "temp/room1/sensorA", TSDB_FLOAT64, NULL, &s_glob) == 0);
    CHECK(tsdb_series_create(db, "temp/exact", TSDB_FLOAT64, NULL, &s_name) == 0);
    CHECK(tsdb_series_create(db, "temp/cnt2", TSDB_INT64, NULL, &s_int_skip) == 0);
    /* Explicit create_lossy overrides matching rules. */
    tsdb_lossy exp_cfg = {.mode = TSDB_LOSSY_MANTISSA, .exp = 10, .from_ts = TSDB_LOSSY_TS_ALL};
    CHECK(tsdb_series_create_lossy(db, "temp/explicit", TSDB_FLOAT64, NULL, 0, &exp_cfg, &s_explicit) == 0);

    CHECK(tsdb_series_lossy(db, s_pref, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 2);
    CHECK(tsdb_series_lossy(db, s_glob, &cur) == 0 && cur.mode == TSDB_LOSSY_BOUND && fabs(cur.band - 0.05) < 1e-12);
    CHECK(tsdb_series_lossy(db, s_name, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 12);
    CHECK(tsdb_series_lossy(db, s_int_skip, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, s_explicit, &cur) == 0 && cur.mode == TSDB_LOSSY_MANTISSA && cur.exp == 10);

    /* P3: float32 skips f64-only rule (10^-12) and falls through to matching prefix rule (10^-2). */
    uint64_t r_f64g = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "temp/f32skip", &f64only, 0, &r_f64g) == 0);
    CHECK(tsdb_series_create(db, "temp/f32skip", TSDB_FLOAT32, NULL, &s_f32_skip) == 0);
    CHECK(tsdb_series_lossy(db, s_f32_skip, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 2);

    /* 5. P4: existing+future rule over prefix:temp/ MUST be refused because temp/explicit uses MANTISSA(10)
     *    (switching relative <-> absolute is finer!). */
    tsdb_lossy step1_t = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = 1000};
    uint64_t r_exist = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "temp/", &step1_t, TSDB_LOSSY_RULE_EXISTING, &r_exist) ==
          TSDB_ERR_INVALID);
    /* Existing+future rule matching temp/pre (lossless -> step10:1) and temp/cnt (int64, skipped by P3). */
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "temp/pre", &step1_t, TSDB_LOSSY_RULE_EXISTING, &r_exist) ==
          0);
    CHECK(tsdb_series_lossy(db, pre_temp, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1 &&
          cur.from_ts == 1000);
    CHECK(tsdb_series_lossy(db, pre_int, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    /* P4: finer existing+future rule MUST be refused! */
    tsdb_lossy finer_t = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = 2000};
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "temp/pre", &finer_t, TSDB_LOSSY_RULE_EXISTING, &rid) ==
          TSDB_ERR_INVALID);
    /* P4: non-increasing from_ts existing+future rule MUST be refused! */
    tsdb_lossy coarser_old = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = 500};
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "temp/pre", &coarser_old, TSDB_LOSSY_RULE_EXISTING, &rid) ==
          TSDB_ERR_INVALID);

    /* 6. List rules + verify write quantization works automatically on rule-created series. */
    size_t nrules = 0;
    CHECK(tsdb_lossy_rule_list(db, 0, NULL, 0, &nrules) == 0 && nrules == 6);
    tsdb_lossy_rule rlist[8];
    size_t got = 0;
    CHECK(tsdb_lossy_rule_list(db, 0, rlist, 8, &got) == 0 && got == 6);

    int64_t ts_w[4] = {1000, 2000, 3000, 4000};
    double vs_w[4] = {1.234, 2.345, 3.456, 4.567};
    tsdb_values cv = {.type = TSDB_FLOAT64, .values = vs_w};
    CHECK(tsdb_insert_series_values(db, s_pref, ts_w, &cv, 4) == 0);
    raw_cap cap_w = {0};
    CHECK(tsdb_query_values(db, s_pref, 0, 5000, NULL, raw_cb_vals, &cap_w) == 0 && cap_w.n == 4);
    tsdb_query_stats qst = {0};
    tsdb_last_query_stats(&qst);
    CHECK(qst.lossy_flags == TSDB_LOSSY_F_ABS && qst.max_abs_error > 0.0);
    for (size_t i = 0; i < cap_w.n; i++)
        CHECK(fabs(cap_w.v[i] - vs_w[i]) <= 0.05 + 1e-12);
    raw_cap_free(&cap_w);

    /* 7. Drop r_glob and r_pref: series created before drop keep rule; series created after do NOT. */
    CHECK(tsdb_lossy_rule_drop(db, 0, r_all) == 0);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_pref) == 0);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_glob) == 0);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_exist) == 0);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_all) == TSDB_ERR_NOTFOUND);

    tsdb_sid s_after_drop = 0;
    CHECK(tsdb_series_create(db, "temp/room2/sensorB", TSDB_FLOAT64, NULL, &s_after_drop) == 0);
    CHECK(tsdb_series_lossy(db, s_after_drop, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);

    /* 8. ALL_VOLUMES fan-out adds rule to both vol 0 and vol 1. */
    CHECK(tsdb_lossy_rule_add(db, TSDB_LOSSY_RULE_ALL_VOLUMES, TSDB_LOSSY_SEL_PREFIX, "fleet/", &step1, 0, NULL) == 0);
    tsdb_sid fv0 = 0, fv1 = 0;
    CHECK(tsdb_series_create(db, "fleet/a", TSDB_FLOAT64, NULL, &fv0) == 0);
    CHECK(tsdb_series_create(db, "fleet/b", TSDB_FLOAT64, v1, &fv1) == 0);
    CHECK(tsdb_series_lossy(db, fv0, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_series_lossy(db, fv1, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);

    /* 9. Reopen & verify exact derivation across rule-add, rule-drop, explicit create, and existing+future. */
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(tsdb_series_lossy(db, pre_plain, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, pre_temp, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_series_lossy(db, v0_s, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_series_lossy(db, v1_s, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, s_pref, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 2);
    CHECK(tsdb_series_lossy(db, s_glob, &cur) == 0 && cur.mode == TSDB_LOSSY_BOUND && fabs(cur.band - 0.05) < 1e-12);
    CHECK(tsdb_series_lossy(db, s_name, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 12);
    CHECK(tsdb_series_lossy(db, s_explicit, &cur) == 0 && cur.mode == TSDB_LOSSY_MANTISSA && cur.exp == 10);
    CHECK(tsdb_series_lossy(db, s_f32_skip, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 2);
    CHECK(tsdb_series_lossy(db, s_after_drop, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, fv0, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_series_lossy(db, fv1, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);

    /* 10. Follower / read-only open picks up a plain series created under an active rule (F3). */
    tsdb_options fro = o;
    fro.read_only = 1;
    fro.follow = 1;
    fro.refresh_ms = 50;
    tsdb *ro = NULL;
    CHECK(tsdb_open(d, &fro, &ro) == 0);
    tsdb_sid fv2 = 0;
    CHECK(tsdb_series_create(db, "fleet/live", TSDB_FLOAT64, NULL, &fv2) == 0);
    CHECK(tsdb_refresh(ro) == 0);
    tsdb_sid fv2_ro = 0;
    CHECK(tsdb_series_lookup(ro, "fleet/live", &fv2_ro) == 0);
    CHECK(tsdb_series_lossy(ro, fv2_ro, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_close(ro) == 0);

    /* 11. Marker encode/decode round-trip for MK_LOSSY_RULE and MK_LOSSY_RULE_DROP. */
    {
        mk m = {0};
        m.type = MK_LOSSY;
        m.flags = MK_LOSSY_RULE;
        m.span = 1;
        m.u.lossy = (mk_lossy){
            .series = 7,
            .mode = QUANT_BOUND,
            .exp = 0,
            .from_ts = TSDB_LOSSY_TS_ALL,
            .band = 0.25,
            .record_off = 64,
            .name = "sensors/temp/*",
            .name_len = 14,
            .rule_id = 3,
            .sel_kind = TSDB_LOSSY_SEL_GLOB,
            .rule_flags = TSDB_LOSSY_RULE_EXISTING,
        };
        uint8_t *enc = NULL;
        size_t elen = 0;
        CHECK(mk_encode(&m, &enc, &elen) == 0);
        mk dec = {0};
        CHECK(mk_decode(enc, elen, &dec) == 0);
        CHECK(dec.type == MK_LOSSY && dec.flags == MK_LOSSY_RULE);
        CHECK(dec.u.lossy.series == 7 && dec.u.lossy.rule_id == 3 && dec.u.lossy.sel_kind == TSDB_LOSSY_SEL_GLOB);
        CHECK(dec.u.lossy.rule_flags == TSDB_LOSSY_RULE_EXISTING && fabs(dec.u.lossy.band - 0.25) < 1e-12);
        CHECK(dec.u.lossy.name_len == 14 && memcmp(dec.u.lossy.name, "sensors/temp/*", 14) == 0);
        free(enc);

        mk md = {0};
        md.type = MK_LOSSY;
        md.flags = MK_LOSSY_RULE_DROP;
        md.span = 1;
        md.u.lossy = (mk_lossy){.series = 9, .rule_id = 3, .record_off = 128};
        CHECK(mk_encode(&md, &enc, &elen) == 0);
        CHECK(mk_decode(enc, elen, &dec) == 0);
        CHECK(dec.type == MK_LOSSY && dec.flags == MK_LOSSY_RULE_DROP);
        CHECK(dec.u.lossy.series == 9 && dec.u.lossy.rule_id == 3 && dec.u.lossy.record_off == 128);
        free(enc);
    }

    CHECK(tsdb_close(db) == 0);
    rm_rf(d);
    rm_rf(v1);
    printf("  lossy rules (selectors, P2-P4, drop end_id, reopen, follower F3, markers): ok\n");
}

static void test_lossy_rules_regressions(const char *root)
{
    char d[640];
    snprintf(d, sizeof d, "%s/rules_reg", root);
    rm_rf(d);
    mkdir(d, 0755);

    tsdb_options o = {0};
    tsdb *db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);

    tsdb_lossy none_cfg = {.mode = TSDB_LOSSY_NONE, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy step1 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy step0 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy cur;

    /* 0. Explicit NONE create with NO matching rule creates no LOSSY file. */
    tsdb_sid plain_none = 0;
    CHECK(tsdb_series_create_lossy(db, "plain/none", TSDB_FLOAT64, NULL, 0, &none_cfg, &plain_none) == 0);
    char lp[768];
    snprintf(lp, sizeof lp, "%s/LOSSY", d);
    struct stat lst;
    CHECK(stat(lp, &lst) != 0 && errno == ENOENT);

    /* 1. MUST-FIX 2: add rule at TS_ALL, drop it, create matching series, set_lossy at TS_ALL, reopen. */
    uint64_t r_drop = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "a/", &step1, 0, &r_drop) == 0);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_drop) == 0);
    tsdb_sid ax = 0;
    CHECK(tsdb_series_create(db, "a/x", TSDB_FLOAT64, NULL, &ax) == 0);
    CHECK(tsdb_series_lossy(db, ax, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_set_lossy(db, ax, &step1, NULL) == 0);
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(tsdb_series_lossy(db, ax, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);

    /* 2. MUST-FIX 5: explicit create_lossy(NONE) and create_lossy_history([NONE]) override a matching rule + reopen. */
    uint64_t r_ovr = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "ovr/", &step1, 0, &r_ovr) == 0);
    tsdb_sid o1 = 0, o2 = 0, o3 = 0;
    CHECK(tsdb_series_create_lossy(db, "ovr/single", TSDB_FLOAT64, NULL, 0, &none_cfg, &o1) == 0);
    CHECK(tsdb_series_create_lossy_history(db, "ovr/hist", TSDB_FLOAT64, NULL, 0, &none_cfg, 1, &o2) == 0);
    CHECK(tsdb_series_create(db, "ovr/plain", TSDB_FLOAT64, NULL, &o3) == 0);
    CHECK(tsdb_series_lossy(db, o1, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, o2, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, o3, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(tsdb_series_lossy(db, o1, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, o2, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_series_lossy(db, o3, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    /* Retry idempotency: explicit NONE on o1 succeeds; explicit NONE on lossy o3 fails. */
    tsdb_sid o1r = 0, o3r = 0;
    CHECK(tsdb_series_create_lossy(db, "ovr/single", TSDB_FLOAT64, NULL, 0, &none_cfg, &o1r) == 0 && o1r == o1);
    CHECK(tsdb_series_create_lossy(db, "ovr/plain", TSDB_FLOAT64, NULL, 0, &none_cfg, &o3r) == TSDB_ERR_INVALID);
    CHECK(tsdb_lossy_rule_drop(db, 0, r_ovr) == 0);

    /* 3. MUST-FIX 3: follower nonfiner sees finer series record, then new rule (+ EXISTING rule), then full refresh. */
    tsdb_sid dser = 0;
    CHECK(tsdb_series_create_lossy(db, "def/s", TSDB_FLOAT64, NULL, 0, &step1, &dser) == 0);
    tsdb_options fro = o;
    fro.read_only = 1;
    fro.follow = 1;
    fro.refresh_ms = 60000;
    tsdb *ro = NULL;
    CHECK(tsdb_open(d, &fro, &ro) == 0);
    eng *roe = tsdb_test_engine(ro, 0);
    CHECK(roe != NULL);

    tsdb_lossy finer_none = {.mode = TSDB_LOSSY_NONE, .exp = 0, .from_ts = TSDB_LOSSY_TS_NOW};
    int64_t eff1 = 0;
    CHECK(tsdb_series_set_lossy(db, dser, &finer_none, &eff1) == 0);
    tsdb_lossy ex_step0 = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = eff1 + 1000};
    uint64_t r_after_def = 0, r_ex_def = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "after/", &step1, 0, &r_after_def) == 0);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "def/s", &ex_step0, TSDB_LOSSY_RULE_EXISTING, &r_ex_def) ==
          0);
    /* Non-finer reload defers finer_none AND skips EXISTING apply on dser; installs r_after_def & r_ex_def. */
    CHECK(eng_series_reload(roe) == 0);
    CHECK(lossy_has_deferred(roe));
    CHECK(lossy_series_deferred(roe, (uint32_t)dser));
    /* Full refresh must NOT fail with "duplicate rule id" and must apply [step1@ALL, none@eff1, step0@eff1+1000]. */
    CHECK(eng_refresh(roe) == 0);
    tsdb_sid dser_ro = 0;
    CHECK(tsdb_series_lookup(ro, "def/s", &dser_ro) == 0);
    tsdb_lossy h[8];
    size_t hn = 0;
    CHECK(tsdb_series_lossy_history(ro, dser_ro, h, 8, &hn) == 0 && hn == 3);
    CHECK(h[0].mode == TSDB_LOSSY_STEP10 && h[0].exp == 1);
    CHECK(h[1].mode == TSDB_LOSSY_NONE && h[1].from_ts == eff1);
    CHECK(h[2].mode == TSDB_LOSSY_STEP10 && h[2].exp == 0 && h[2].from_ts == eff1 + 1000);
    CHECK(tsdb_close(ro) == 0);

    /* 4. MUST-FIX 4: new plain series + explicit set_lossy(NONE) arrive in same refresh under earlier rule. */
    ro = NULL;
    CHECK(tsdb_open(d, &fro, &ro) == 0);
    roe = tsdb_test_engine(ro, 0);
    tsdb_sid ns = 0;
    CHECK(tsdb_series_create(db, "after/combo", TSDB_FLOAT64, NULL, &ns) == 0);
    CHECK(tsdb_series_lossy(db, ns, &cur) == 0 && cur.mode == TSDB_LOSSY_STEP10 && cur.exp == 1);
    tsdb_lossy finer_2 = {.mode = TSDB_LOSSY_NONE, .exp = 0, .from_ts = TSDB_LOSSY_TS_NOW};
    int64_t eff2 = 0;
    CHECK(tsdb_series_set_lossy(db, ns, &finer_2, &eff2) == 0);
    CHECK(eng_series_reload(roe) == 0);
    CHECK(lossy_has_deferred(roe));
    CHECK(lossy_series_deferred(roe, (uint32_t)ns));
    CHECK(eng_refresh(roe) == 0);
    tsdb_sid ns_ro = 0;
    CHECK(tsdb_series_lookup(ro, "after/combo", &ns_ro) == 0);
    hn = 0;
    CHECK(tsdb_series_lossy_history(ro, ns_ro, h, 8, &hn) == 0 && hn == 2);
    CHECK(h[0].mode == TSDB_LOSSY_STEP10 && h[0].exp == 1);
    CHECK(h[1].mode == TSDB_LOSSY_NONE && h[1].from_ts == eff2);
    double max_abs = 0.0, max_rel = 0.0;
    uint32_t bflags = 0;
    CHECK(tsdb_series_lossy_bound(ro, ns_ro, 0, 1000, &max_abs, &max_rel, &bflags) == 0);
    CHECK(max_abs > 0.04 && max_abs < 0.06);
    CHECK(tsdb_close(ro) == 0);

    /* 5. Torn-tail recovery on truncated rule-add and rule-drop appends. */
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    CHECK(stat(lp, &lst) == 0);
    off_t good_sz = lst.st_size;
    int fd = open(lp, O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    uint8_t torn[20];
    memset(torn, 0xAB, sizeof torn);
    CHECK(write(fd, torn, sizeof torn) == (ssize_t)sizeof torn);
    close(fd);
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(stat(lp, &lst) == 0 && lst.st_size == good_sz);
    CHECK(tsdb_series_lossy(db, ns, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE && cur.from_ts == eff2);
    CHECK(tsdb_series_lossy(db, o1, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE);
    CHECK(tsdb_close(db) == 0);

    /* Also verify truncated 48-byte rule header (with LOSSY_REC_RULE flag set) is cut as torn tail. */
    db = NULL;
    fd = open(lp, O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    uint8_t torn_rule[LOSSY_REC_SIZE];
    memset(torn_rule, 0, sizeof torn_rule);
    uint16_t rfl = LOSSY_REC_RULE;
    memcpy(torn_rule + 18, &rfl, 2);
    CHECK(write(fd, torn_rule, sizeof torn_rule) == (ssize_t)sizeof torn_rule);
    close(fd);
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(stat(lp, &lst) == 0 && lst.st_size == good_sz);
    CHECK(tsdb_close(db) == 0);

    /* Verify mid-file corrupted rule record before a valid record returns TSDB_ERR_CORRUPT (never cut). */
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    uint64_t r_tail = 0, r_tail2 = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "tail/", &step0, 0, &r_tail) == 0);
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "tail2/", &step0, 0, &r_tail2) == 0);
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    fd = open(lp, O_RDWR);
    CHECK(fd >= 0);
    uint8_t byte = 0;
    CHECK(pread(fd, &byte, 1, good_sz) == 1);
    byte ^= 0xFF;
    CHECK(pwrite(fd, &byte, 1, good_sz) == 1);
    close(fd);
    CHECK(tsdb_open(d, &o, &db) == TSDB_ERR_CORRUPT);
    rm_rf(d);

    /* 6. Round 2 MUST-FIX 1: mode-NONE rule with future from_ts on a fresh volume (has_lossy == false) must still
     * apply to live plain creates so live history matches reopened history (no TSDB_ERR_CORRUPT). */
    snprintf(d, sizeof d, "%s/rules_none_fut", root);
    rm_rf(d);
    mkdir(d, 0755);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    int64_t fut = 4102444800000LL; /* 2100-01-01 */
    tsdb_lossy none_fut = {.mode = TSDB_LOSSY_NONE, .exp = 0, .from_ts = fut};
    uint64_t r_nf = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_ALL, NULL, &none_fut, 0, &r_nf) == 0);
    tsdb_sid nf_s = 0;
    CHECK(tsdb_series_create(db, "nf/x", TSDB_FLOAT64, NULL, &nf_s) == 0);
    CHECK(tsdb_series_lossy(db, nf_s, &cur) == 0 && cur.mode == TSDB_LOSSY_NONE && cur.from_ts == fut);
    tsdb_lossy before_fut = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = fut - 1000};
    CHECK(tsdb_series_set_lossy(db, nf_s, &before_fut, NULL) == TSDB_ERR_INVALID);
    tsdb_lossy after_fut = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = fut + 1000};
    CHECK(tsdb_series_set_lossy(db, nf_s, &after_fut, NULL) == 0);
    CHECK(tsdb_close(db) == 0);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    CHECK(tsdb_series_lossy_history(db, nf_s, h, 8, &hn) == 0 && hn == 2);
    CHECK(h[0].mode == TSDB_LOSSY_NONE && h[0].from_ts == fut);
    CHECK(h[1].mode == TSDB_LOSSY_STEP10 && h[1].exp == 1 && h[1].from_ts == fut + 1000);
    CHECK(tsdb_close(db) == 0);
    rm_rf(d);

    /* 7. Round 3 MUST-FIX: two-series EXISTING catch-up (s1 deferred before rule B, s2 gets rule B in nonfiner pass
     * then coarser C then finer D) must NOT re-apply rule B to s2 during full refresh. */
    snprintf(d, sizeof d, "%s/rules_ex_two", root);
    rm_rf(d);
    mkdir(d, 0755);
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    tsdb_lossy step3 = {.mode = TSDB_LOSSY_STEP10, .exp = 3, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid s1 = 0, s2 = 0;
    CHECK(tsdb_series_create_lossy(db, "ex2/s1", TSDB_FLOAT64, NULL, 0, &step1, &s1) == 0);
    CHECK(tsdb_series_create_lossy(db, "ex2/s2", TSDB_FLOAT64, NULL, 0, &step3, &s2) == 0);
    ro = NULL;
    CHECK(tsdb_open(d, &fro, &ro) == 0);
    roe = tsdb_test_engine(ro, 0);
    CHECK(roe != NULL);

    /* Record A: s1 -> NONE (finer). */
    tsdb_lossy r3_none = {.mode = TSDB_LOSSY_NONE, .exp = 0, .from_ts = TSDB_LOSSY_TS_NOW};
    int64_t t1 = 0;
    CHECK(tsdb_series_set_lossy(db, s1, &r3_none, &t1) == 0);
    /* Record B: EXISTING rule step10:1 from t2 matching both ex2/s1 and ex2/s2. */
    int64_t t2 = t1 + 1000;
    tsdb_lossy r3_rule = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = t2};
    uint64_t r_ex2 = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "ex2/", &r3_rule, TSDB_LOSSY_RULE_EXISTING, &r_ex2) == 0);
    /* Record C: s2 -> step10:0 at t3 > t2 (coarser). */
    int64_t t3 = t2 + 1000;
    tsdb_lossy r3_c = {.mode = TSDB_LOSSY_STEP10, .exp = 0, .from_ts = t3};
    CHECK(tsdb_series_set_lossy(db, s2, &r3_c, NULL) == 0);
    /* Record D: s2 -> step10:2 (finer). */
    tsdb_lossy r3_d = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_NOW};
    int64_t t4 = 0;
    CHECK(tsdb_series_set_lossy(db, s2, &r3_d, &t4) == 0);

    CHECK(eng_series_reload(roe) == 0);
    CHECK(lossy_has_deferred(roe));
    CHECK(lossy_series_deferred(roe, (uint32_t)s1));
    CHECK(lossy_series_deferred(roe, (uint32_t)s2));
    CHECK(eng_refresh(roe) == 0);
    CHECK(!lossy_has_deferred(roe));
    tsdb_sid s1_ro = 0, s2_ro = 0;
    CHECK(tsdb_series_lookup(ro, "ex2/s1", &s1_ro) == 0);
    CHECK(tsdb_series_lookup(ro, "ex2/s2", &s2_ro) == 0);
    CHECK(tsdb_series_lossy_history(ro, s1_ro, h, 8, &hn) == 0 && hn == 3);
    CHECK(h[0].mode == TSDB_LOSSY_STEP10 && h[0].exp == 1);
    CHECK(h[1].mode == TSDB_LOSSY_NONE && h[1].from_ts == t1);
    CHECK(h[2].mode == TSDB_LOSSY_STEP10 && h[2].exp == 1 && h[2].from_ts == t2);
    CHECK(tsdb_series_lossy_history(ro, s2_ro, h, 8, &hn) == 0 && hn == 4);
    CHECK(h[0].mode == TSDB_LOSSY_STEP10 && h[0].exp == 3);
    CHECK(h[1].mode == TSDB_LOSSY_STEP10 && h[1].exp == 1 && h[1].from_ts == t2);
    CHECK(h[2].mode == TSDB_LOSSY_STEP10 && h[2].exp == 0 && h[2].from_ts == t3);
    CHECK(h[3].mode == TSDB_LOSSY_STEP10 && h[3].exp == 2 && h[3].from_ts == t4);
    CHECK(tsdb_close(ro) == 0);
    CHECK(tsdb_close(db) == 0);

    rm_rf(d);
    printf("  lossy rules regressions (MUST-FIX 2-5, NONE rule, 2-series EXISTING, torn tail, mid-file corrupt): ok\n");
}

/* Phase E1: declared filter modes (DEADBAND / SWINGDOOR), requires=lossyfilter, M1 refusal,
 * volume_add stripping, lossy_is_finer, server never filters/rounds, A3 time-span bounds (filterrowsonly),
 * rules with filter modes, and crashfs sweep for META requires=lossyfilter -> LOSSY filter record. */
static int crashfs_filter_child(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_ms = 3600000;
    o.fsync = 1;
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 1;
    tsdb_lossy cfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 60000};
    tsdb_sid id = 0;
    if (tsdb_series_create_lossy(db, "flt.crash", TSDB_FLOAT64, NULL, 0, &cfg, &id) != 0)
        return 2;
    return tsdb_close(db) != 0 ? 3 : 0;
}

static void test_phase_e1_filters(const char *root)
{
    char d[640], v2[640];
    snprintf(d, sizeof d, "%s/e1_filters", root);
    snprintf(v2, sizeof v2, "%s/e1_filters_v2", root);
    rm_rf(d);
    rm_rf(v2);
    mkdir(d, 0755);

    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_ms = 3600000;
    o.fsync = 1;
    tsdb *db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);

    /* 1. Validation: reject negative max_gap_ms, non-zero exp, negative band, -0.0 band, non-zero max_gap on quant. */
    tsdb_sid bad_id = 0;
    tsdb_lossy bad[] = {
        {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = -1},
        {.mode = TSDB_LOSSY_DEADBAND, .exp = 1, .band = 0.5, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 0},
        {.mode = TSDB_LOSSY_DEADBAND, .band = -0.1, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 0},
        {.mode = TSDB_LOSSY_SWINGDOOR, .band = NAN, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 0},
        {.mode = TSDB_LOSSY_SWINGDOOR, .band = -0.0, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 0},
        {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 1000},
    };
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++)
        CHECK(tsdb_series_create_lossy(db, "e1.bad", TSDB_FLOAT64, NULL, 0, &bad[i], &bad_id) == TSDB_ERR_INVALID);

    /* 2. lossy_is_finer matrix for filter modes */
    quant_cfg q_none = {.mode = QUANT_NONE};
    quant_cfg q_s10 = {.mode = QUANT_STEP10, .exp = 2};
    quant_cfg q_db_u = {.mode = QUANT_DEADBAND, .band = 0.5, .max_gap_ms = 0};
    quant_cfg q_db_60 = {.mode = QUANT_DEADBAND, .band = 0.5, .max_gap_ms = 60000};
    quant_cfg q_db_30 = {.mode = QUANT_DEADBAND, .band = 0.5, .max_gap_ms = 30000};
    quant_cfg q_db_t = {.mode = QUANT_DEADBAND, .band = 0.1, .max_gap_ms = 60000};
    quant_cfg q_db_w = {.mode = QUANT_DEADBAND, .band = 1.0, .max_gap_ms = 60000};
    quant_cfg q_sd = {.mode = QUANT_SWINGDOOR, .band = 0.5, .max_gap_ms = 0};
    CHECK(!lossy_is_finer(TSDB_FLOAT64, &q_none, &q_db_u));
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_u, &q_none));
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_u, &q_db_60));   /* 0 (unbounded) -> positive = finer */
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_60, &q_db_30));  /* shrinking gap = finer */
    CHECK(!lossy_is_finer(TSDB_FLOAT64, &q_db_30, &q_db_60)); /* widening gap = coarser */
    CHECK(!lossy_is_finer(TSDB_FLOAT64, &q_db_30, &q_db_u));  /* positive -> unbounded = coarser */
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_60, &q_db_t));   /* shrinking band = finer */
    CHECK(!lossy_is_finer(TSDB_FLOAT64, &q_db_60, &q_db_w));  /* widening band = coarser */
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_u, &q_sd));      /* mode switch = finer */
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_db_u, &q_s10));     /* filter -> quant = finer */
    CHECK(lossy_is_finer(TSDB_FLOAT64, &q_s10, &q_db_u));     /* quant -> filter = finer */

    /* 3. Create exact store-on-change (band=0.0) and deadband/swingdoor series; server NEVER rounds or filters. */
    tsdb_lossy soc = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.0, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 60000};
    tsdb_lossy sd = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.25, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 5000};
    tsdb_sid s_soc = 0, s_sd = 0, s_a3 = 0;
    CHECK(tsdb_series_create_lossy(db, "e1.soc", TSDB_FLOAT64, NULL, 0, &soc, &s_soc) == 0);
    CHECK(tsdb_series_create_lossy(db, "e1.sd", TSDB_FLOAT64, NULL, 0, &sd, &s_sd) == 0);
    CHECK(file_contains(d, "META", "lossyfilter"));
    CHECK(file_contains(d, "META", "lossy"));

    /* volume_add drops per-volume lossy and lossyfilter words (M6). */
    uint32_t v2_idx = 0;
    CHECK(tsdb_volume_add(db, v2, &v2_idx) == 0 && v2_idx == 1);
    CHECK(!file_contains(v2, "META", "lossyfilter"));
    CHECK(!file_contains(v2, "META", "lossy"));

    /* Server stores exact duplicate values without filtering or rounding. */
    int64_t ts3[3] = {1000, 2000, 3000};
    double v3[3] = {1.23456789, 1.23456789, 1.23456789};
    tsdb_values cv3 = {.type = TSDB_FLOAT64, .values = v3, .valid = NULL};
    CHECK(tsdb_insert_series_values(db, s_soc, ts3, &cv3, 3) == 0);
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    CHECK(tsdb_query_agg(db, s_soc, 0, 10000, 0, &bk, &nb) == 0);
    CHECK(nb == 1 && bk[0].count == 3 && bk[0].min == v3[0] && bk[0].max == v3[0]);
    free(bk);
    tsdb_query_stats qst = {0};
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && qst.max_abs_error == 0.0);

    /* 4. A3 regression (caught by filterrowsonly mutant!):
     *    Write one row at ts=1000 to a plain series, then set DEADBAND ±0.5 starting at ts=5000 (AFTER last row!).
     *    Then query latest(end=10000), group/count([5000, 10000)), raw([5000, 10000)), lttb([5000, 10000)),
     *    and twa([5000, 10000)) — ALL MUST report TSDB_LOSSY_F_DEADBAND and max_abs_error == 0.5! */
    CHECK(tsdb_series_create(db, "e1.a3", TSDB_FLOAT64, NULL, &s_a3) == 0);
    int64_t t_old = 1000;
    double v_old = 10.0;
    tsdb_values cv_old = {.type = TSDB_FLOAT64, .values = &v_old, .valid = NULL};
    CHECK(tsdb_insert_series_values(db, s_a3, &t_old, &cv_old, 1) == 0);
    tsdb_lossy db_after = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .from_ts = 5000, .max_gap_ms = 60000};
    CHECK(tsdb_series_set_lossy(db, s_a3, &db_after, NULL) == 0);

    tsdb_latest_result lr;
    tsdb_latest_opts lo = {.end = 10000};
    CHECK(tsdb_latest(db, &s_a3, 1, &lo, &lr) == 0 && lr.kind == TSDB_LATEST_VALUE && lr.ts == 1000);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* group / count over empty post-filter range [5000, 10000) */
    CHECK(tsdb_query_agg(db, s_a3, 5000, 10000, 0, &bk, &nb) == 0 && nb == 0);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* twa over [5000, 10000) with carried-in reading at 1000 (before deadband at 5000) */
    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    tsdb_twa_opts to = {.method = TSDB_TWA_STEP, .max_gap_ms = 0};
    CHECK(tsdb_query_twa(db, s_a3, 5000, 10000, 0, &to, &tb, &ntb) == 0);
    free(tb);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* raw query over empty post-filter range [5000, 10000) */
    size_t raw_n = 0;
    CHECK(tsdb_query_values(db, s_a3, 5000, 10000, NULL, noop_vals_cb, &raw_n) == 0 && raw_n == 0);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* LTTB query over empty post-filter range [5000, 10000) (both empty-snapshot and flushed-part paths) */
    raw_n = 0;
    CHECK(tsdb_query_lttb_ex(db, s_a3, 5000, 10000, 10, NULL, noop_vals_cb, &raw_n) == 0 && raw_n == 0);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* trimmed multi-series query over empty post-filter range [5000, 10000) */
    int64_t mbounds[3] = {5000, 7500, 10000};
    tsdb_multi_query mq = {
        .kind = TSDB_MULTI_BUCKETS,
        .start = 5000,
        .end = 10000,
        .bounds = mbounds,
        .nbounds = 3,
        .trim = TSDB_MULTI_TRIM_LO | TSDB_MULTI_TRIM_HI,
    };
    tsdb_series_result *mres = NULL;
    CHECK(tsdb_query_multi_collect(db, &mq, &s_a3, 1, NULL, &mres) == 0);
    tsdb_series_results_free(mres, 1);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* Flush to parts and re-check raw, LTTB, and trimmed multi on empty post-filter range [5000, 10000). */
    CHECK(tsdb_flush(db) == 0);
    raw_n = 0;
    CHECK(tsdb_query_values(db, s_a3, 5000, 10000, NULL, noop_vals_cb, &raw_n) == 0 && raw_n == 0);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);
    raw_n = 0;
    CHECK(tsdb_query_lttb_ex(db, s_a3, 5000, 10000, 10, NULL, noop_vals_cb, &raw_n) == 0 && raw_n == 0);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);
    mres = NULL;
    CHECK(tsdb_query_multi_collect(db, &mq, &s_a3, 1, NULL, &mres) == 0);
    tsdb_series_results_free(mres, 1);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* latest returning NONE on a series with deadband below end */
    tsdb_sid s_empty_db = 0;
    CHECK(tsdb_series_create_lossy(db, "e1.empty_db", TSDB_FLOAT64, NULL, 0, &db_after, &s_empty_db) == 0);
    CHECK(tsdb_latest(db, &s_empty_db, 1, &lo, &lr) == 0 && lr.kind == TSDB_LATEST_NONE);
    tsdb_last_query_stats(&qst);
    CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) && fabs(qst.max_abs_error - 0.5) < 1e-12);

    /* SWINGDOOR rule + round-trip */
    tsdb_lossy sd_rule = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.125, .from_ts = TSDB_LOSSY_TS_ALL, .max_gap_ms = 12345};
    uint64_t srid = 0;
    CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "e1.sdrule/", &sd_rule, 0, &srid) == 0 && srid >= 1);
    tsdb_sid s_from_rule = 0;
    CHECK(tsdb_series_create(db, "e1.sdrule/a", TSDB_FLOAT64, NULL, &s_from_rule) == 0);
    tsdb_lossy got = {0};
    CHECK(tsdb_series_lossy(db, s_from_rule, &got) == 0);
    CHECK(got.mode == TSDB_LOSSY_SWINGDOOR && got.band == 0.125 && got.max_gap_ms == 12345);
    CHECK(tsdb_close(db) == 0);

    /* Reopen verifies 40-byte filter records + rule max_gap_ms survive restart. */
    db = NULL;
    CHECK(tsdb_open(d, &o, &db) == 0);
    tsdb_lossy_rule rlist[4];
    size_t rn = 0;
    CHECK(tsdb_lossy_rule_list(db, 0, rlist, 4, &rn) == 0 && rn == 1);
    CHECK(rlist[0].cfg.mode == TSDB_LOSSY_SWINGDOOR && rlist[0].cfg.band == 0.125 &&
          rlist[0].cfg.max_gap_ms == 12345);
    CHECK(tsdb_series_lossy(db, s_soc, &got) == 0);
    CHECK(got.mode == TSDB_LOSSY_DEADBAND && got.band == 0.0 && got.max_gap_ms == 60000);
    CHECK(tsdb_close(db) == 0);

    /* 5. M1: removing `lossyfilter` from META MUST refuse opening a volume with filter records (CORRUPT)! */
    {
        char mp[700];
        snprintf(mp, sizeof mp, "%s/META", d);
        FILE *f = fopen(mp, "r");
        CHECK(f != NULL);
        char buf[4096];
        size_t n = f ? fread(buf, 1, sizeof buf - 1, f) : 0;
        buf[n] = '\0';
        if (f)
            fclose(f);
        char *p = strstr(buf, ",lossyfilter");
        CHECK(p != NULL);
        if (p)
            memmove(p, p + strlen(",lossyfilter"), strlen(p + strlen(",lossyfilter")) + 1);
        f = fopen(mp, "w");
        CHECK(f != NULL);
        if (f) {
            fputs(buf, f);
            fclose(f);
        }
        tsdb *bad_db = NULL;
        CHECK(tsdb_open(d, &o, &bad_db) == TSDB_ERR_CORRUPT);
    }

    /* 6. M1 for filter RULES only (no series filter records): removing `lossyfilter` refuses open. */
    {
        char dr[640];
        snprintf(dr, sizeof dr, "%s/e1_flt_rule_m1", root);
        rm_rf(dr);
        mkdir(dr, 0755);
        CHECK(tsdb_open(dr, &o, &db) == 0);
        uint64_t r2 = 0;
        CHECK(tsdb_lossy_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "fr/", &sd_rule, 0, &r2) == 0);
        CHECK(file_contains(dr, "META", "lossyfilter"));
        CHECK(tsdb_close(db) == 0);
        char mp[700];
        snprintf(mp, sizeof mp, "%s/META", dr);
        FILE *f = fopen(mp, "r");
        CHECK(f != NULL);
        char buf[4096];
        size_t n = f ? fread(buf, 1, sizeof buf - 1, f) : 0;
        buf[n] = '\0';
        if (f)
            fclose(f);
        char *p = strstr(buf, ",lossyfilter");
        CHECK(p != NULL);
        if (p)
            memmove(p, p + strlen(",lossyfilter"), strlen(p + strlen(",lossyfilter")) + 1);
        f = fopen(mp, "w");
        CHECK(f != NULL);
        if (f) {
            fputs(buf, f);
            fclose(f);
        }
        tsdb *bad_db = NULL;
        CHECK(tsdb_open(dr, &o, &bad_db) == TSDB_ERR_CORRUPT);
        rm_rf(dr);
    }

#ifndef __APPLE__
    /* 7. crashfs sweep: META requires=lossyfilter -> LOSSY filter record */
    if (CRASHFS_SHIM[0] && access(CRASHFS_SHIM, R_OK) == 0 && !getenv("TSDB_LOSSY_MUTANT")) {
        char cf[640];
        snprintf(cf, sizeof cf, "%s/e1_crashfs", root);
        int seen_present = 0, consec_ok = 0;
        for (int w = 0; w < 80; w++) {
            rm_rf(cf);
            mkdir(cf, 0755);
            int st = run_crashfs_child_flag(cf, w, 400 + w, NULL, "--child-filter");
            (void)st;
            tsdb *rdb = NULL;
            CHECK(tsdb_open(cf, &o, &rdb) == 0);
            if (rdb) {
                tsdb_sid cid = 0;
                if (tsdb_series_lookup(rdb, "flt.crash", &cid) == 0) {
                    tsdb_lossy cgot = {0};
                    CHECK(tsdb_series_lossy(rdb, cid, &cgot) == 0);
                    CHECK(cgot.mode == TSDB_LOSSY_DEADBAND && cgot.band == 0.5 && cgot.max_gap_ms == 60000);
                    CHECK(file_contains(cf, "META", "lossyfilter"));
                    seen_present++;
                    consec_ok++;
                } else {
                    consec_ok = 0;
                }
                CHECK(tsdb_close(rdb) == 0);
            }
            rm_rf(cf);
            if (seen_present >= 2 && consec_ok >= 4)
                break;
        }
        CHECK(seen_present > 0);
    }
#endif

    rm_rf(d);
    rm_rf(v2);
    printf("  phase E1 filters (deadband/swingdoor, M1, A3, rules, crashfs): ok\n");
}

int main(int argc, char **argv)
{
    const char *scratch = "/tmp";
    const char *mut_name = NULL;
    const char *child_dir = NULL;
    const char *child_rules_dir = NULL;
    const char *child_filter_dir = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc)
            mut_name = argv[++i];
        else if (strcmp(argv[i], "--child") == 0 && i + 1 < argc)
            child_dir = argv[++i];
        else if (strcmp(argv[i], "--child-rules") == 0 && i + 1 < argc)
            child_rules_dir = argv[++i];
        else if (strcmp(argv[i], "--child-filter") == 0 && i + 1 < argc)
            child_filter_dir = argv[++i];
        else
            scratch = argv[i];
    }
    if (mut_name) {
#ifdef TSDB_TEST_HOOKS
        int m = lossy_mutant_parse(mut_name);
        if (m < 0) {
            fprintf(stderr, "test_lossy: unknown mutant %s\n", mut_name);
            return 2;
        }
        lossy_mutant_set(m);
        setenv("TSDB_LOSSY_MUTANT", mut_name, 1);
#else
        fprintf(stderr, "test_lossy: --mutant requires TSDB_TEST_HOOKS=1\n");
        return 2;
#endif
    }
    if (child_dir)
        return crashfs_lossy_child(child_dir);
    if (child_rules_dir)
        return crashfs_rules_child(child_rules_dir);
    if (child_filter_dir)
        return crashfs_filter_child(child_filter_dir);

    if (!realpath(argv[0], SELF_EXE))
        snprintf(SELF_EXE, sizeof SELF_EXE, "%s", argv[0]);
    const char *slash = strrchr(SELF_EXE, '/');
    snprintf(CRASHFS_SHIM, sizeof CRASHFS_SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF_EXE) : 1,
             slash ? SELF_EXE : ".");

    char root[512];
    snprintf(root, sizeof root, "%s/tsdb_test_lossy_%d", scratch, (int)getpid());
    mkdir(root, 0755);
    printf("test_lossy%s%s\n", mut_name ? " --mutant " : "", mut_name ? mut_name : "");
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
    test_l4a_bounds_history_multi_and_s5(root);
    test_lossy_rules(root);
    test_lossy_rules_regressions(root);
    test_phase_e1_filters(root);
    test_wtail_no_class(root);
    test_exporthistonce(root);
    test_crashfs_create_sweep(root, mut_name);
#ifndef __APPLE__
    if (!mut_name)
        test_crashfs_rules_sweep(root);
#endif
    rm_rf(root);
    if (failures) {
        fprintf(stderr, "test_lossy: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_lossy: ok\n");
    return 0;
}
