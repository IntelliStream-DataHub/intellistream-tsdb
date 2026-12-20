/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Phase D Milestone D2 tests: summary policy storage & rules, canonical summary
 * accumulator, bit-exact logical-view vs physical GT_SUMMARY oracle (hour-partition
 * DBs, all 4 types, nulls, DUP null@t0/val@t0/null@t1, UNIQUE_TS replaces,
 * tombstones, straddling retention cutoffs, every query kind), D5 alignment
 * refusal vs TSDB_QOPT_APPROXIMATE, stats checks, multi-thread invariance, and
 * planted mutant summarycrosspart.
 */
#include "internal.h"
#include "lossy.h"
#include "marker.h"
#include "summary.h"
#include "tsdb.h"
#include "tsdb_calendar.h"

#include <fcntl.h>
#include <fenv.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static char SELF_EXE[PATH_MAX];
static char CRASHFS_SHIM[PATH_MAX + 32];

static int g_fail = 0;
#define CHECK(c)                                                                           \
    do {                                                                                   \
        if (!(c)) {                                                                        \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);                   \
            g_fail++;                                                                      \
        }                                                                                  \
    } while (0)

#define OK(e)                                                                              \
    do {                                                                                   \
        int rc_ = (e);                                                                     \
        if (rc_ != 0) {                                                                    \
            fprintf(stderr, "FAIL %s:%d: %s returned %d\n", __FILE__, __LINE__, #e, rc_);  \
            g_fail++;                                                                      \
        }                                                                                  \
    } while (0)

static int64_t g_clock = 0;
static int64_t fake_clock(void *arg)
{
    (void)arg;
    return g_clock;
}

static void mk_scratch(char *out, size_t cap, const char *base, const char *tag)
{
    snprintf(out, cap, "%s/test_summary_%s_%ld", base, tag, (long)getpid());
    char cmd[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", out);
    int ignored = system(cmd);
    (void)ignored;
}

static void rm_scratch(const char *path)
{
    char cmd[1024];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", path);
    int ignored = system(cmd);
    (void)ignored;
}

/* Base UTC hour: 2026-01-10T00:00:00Z = 1768003200000 ms */
#define T0 1768003200000LL
#define MIN_MS 60000LL
#define HOUR_MS 3600000LL
#define DAY_MS 86400000LL

typedef struct raw_buf {
    int64_t *ts;
    uint64_t *bits;
    uint8_t *valid;
    size_t n, cap;
} raw_buf;

static void raw_buf_free(raw_buf *r)
{
    free(r->ts);
    free(r->bits);
    free(r->valid);
    memset(r, 0, sizeof *r);
}

static int raw_buf_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    raw_buf *r = ctx;
    if (r->n + n > r->cap) {
        size_t nc = r->cap ? r->cap * 2 : 64;
        while (nc < r->n + n)
            nc *= 2;
        r->ts = realloc(r->ts, nc * sizeof *r->ts);
        r->bits = realloc(r->bits, nc * sizeof *r->bits);
        r->valid = realloc(r->valid, nc);
        r->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        r->ts[r->n + i] = ts[i];
        bool ok = !v->valid || ((v->valid[i >> 3] >> (i & 7)) & 1);
        r->valid[r->n + i] = ok ? 1 : 0;
        uint64_t slot = 0;
        if (ok) {
            if (v->type == TSDB_FLOAT32) {
                uint32_t u;
                memcpy(&u, (const uint8_t *)v->values + i * 4, 4);
                slot = u;
            } else {
                memcpy(&slot, (const uint8_t *)v->values + i * 8, 8);
            }
        }
        r->bits[r->n + i] = slot;
    }
    r->n += n;
    return 0;
}

static bool raw_buf_eq(const raw_buf *a, const raw_buf *b)
{
    if (a->n != b->n)
        return false;
    for (size_t i = 0; i < a->n; i++) {
        if (a->ts[i] != b->ts[i] || a->valid[i] != b->valid[i])
            return false;
        if (a->valid[i] && a->bits[i] != b->bits[i])
            return false;
    }
    return true;
}

static bool dbl_bits_eq(double a, double b)
{
    if (isnan(a) && isnan(b))
        return true;
    uint64_t ua, ub;
    memcpy(&ua, &a, 8);
    memcpy(&ub, &b, 8);
    return ua == ub;
}

static bool buckets_eq(const tsdb_bucket *a, size_t na, const tsdb_bucket *b, size_t nb)
{
    if (na != nb)
        return false;
    for (size_t i = 0; i < na; i++) {
        if (a[i].start != b[i].start || a[i].count != b[i].count || a[i].isum != b[i].isum ||
            a[i].imin != b[i].imin || a[i].imax != b[i].imax || !dbl_bits_eq(a[i].sum, b[i].sum) ||
            !dbl_bits_eq(a[i].min, b[i].min) || !dbl_bits_eq(a[i].max, b[i].max))
            return false;
    }
    return true;
}

static bool spread_eq(const tsdb_spread_bucket *a, size_t na, const tsdb_spread_bucket *b, size_t nb)
{
    if (na != nb)
        return false;
    for (size_t i = 0; i < na; i++) {
        if (!buckets_eq(&a[i].b, 1, &b[i].b, 1) || !dbl_bits_eq(a[i].range, b[i].range) ||
            !dbl_bits_eq(a[i].var_pop, b[i].var_pop) || !dbl_bits_eq(a[i].var_samp, b[i].var_samp) ||
            !dbl_bits_eq(a[i].stddev_pop, b[i].stddev_pop) || !dbl_bits_eq(a[i].stddev_samp, b[i].stddev_samp))
            return false;
    }
    return true;
}

static bool twa_eq(const tsdb_twa_bucket *a, size_t na, const tsdb_twa_bucket *b, size_t nb)
{
    if (na != nb)
        return false;
    for (size_t i = 0; i < na; i++) {
        if (a[i].start != b[i].start || a[i].covered_ms != b[i].covered_ms || a[i].count != b[i].count ||
            !dbl_bits_eq(a[i].area, b[i].area) || !dbl_bits_eq(a[i].twa, b[i].twa))
            return false;
    }
    return true;
}

static void check_qstats_invariant(const tsdb_query_stats *qs, bool expect_summary, bool expect_approx)
{
    CHECK(qs->rows == qs->rows_decoded + qs->rows_from_stats + qs->memtable_rows);
    if (expect_summary) {
        CHECK((qs->lossy_flags & TSDB_LOSSY_F_SUMMARY) != 0);
        CHECK(qs->granules_from_summary > 0);
        CHECK(qs->rows_from_summary > 0);
        CHECK(qs->rows >= qs->rows_from_summary);
    }
    if (expect_approx)
        CHECK((qs->lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX) != 0);
    else
        CHECK((qs->lossy_flags & TSDB_LOSSY_F_SUMMARY_APPROX) == 0);
}

/* Writes a single-series physical part holding canonical GT_SUMMARY granules built from `sl`! */
static int write_physical_summary_part(eng *e, uint32_t local_sid, int type, int64_t part_key, const granule *gs,
                                       size_t ng)
{
    (void)type;
    part_writer pw;
    int rc = pw_begin(&pw, e, part_key, 1);
    if (rc)
        return rc;
    for (size_t i = 0; rc == 0 && i < ng; i++) {
        granule g = gs[i];
        g.series = local_sid;
        rc = pw_add_summary(&pw, &g);
    }
    if (rc) {
        pw_abort(&pw);
        return rc;
    }
    part *p = NULL;
    rc = pw_finish_pending(&pw, 0, 0, 0, &p);
    if (rc == 0) {
        part_ref(p);
        rc = parts_publish(e, &p, 1);
        part_unref(p);
    }
    return rc;
}

/* Test 1: Policy validation, rules, persistence, orthogonal combination with quantization, MK_LOSSY round-trip. */
static void test_policy_and_rules(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "pol");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS; /* hour-partition DB: 1-day interval MUST be refused! */
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid sf32, sf64, si64, scnt, sbool, sstate;
    OK(tsdb_series_create(db, "m.f32", TSDB_FLOAT32, NULL, &sf32));
    OK(tsdb_series_create(db, "m.f64", TSDB_FLOAT64, NULL, &sf64));
    OK(tsdb_series_create(db, "m.i64", TSDB_INT64, NULL, &si64));
    OK(tsdb_series_create(db, "m.cnt", TSDB_COUNTER, NULL, &scnt));
    OK(tsdb_series_create(db, "m.bool", TSDB_BOOL, NULL, &sbool));
    OK(tsdb_series_create(db, "m.state", TSDB_STATE, NULL, &sstate));

    /* Default series are 100% lossless / disabled. */
    tsdb_summary_policy p;
    OK(tsdb_series_summary(db, sf32, &p));
    CHECK(p.summarize_after_ms == 0 && p.interval_ms == 0);

    /* Reject unsupported types (bool, state). */
    tsdb_summary_policy good_hr = {3 * DAY_MS, HOUR_MS};
    CHECK(tsdb_series_set_summary(db, sbool, &good_hr) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sstate, &good_hr) == TSDB_ERR_INVALID);

    /* Reject invalid policy shapes. */
    tsdb_summary_policy bad_disable = {0, MIN_MS};
    tsdb_summary_policy bad_neg = {-DAY_MS, MIN_MS};
    tsdb_summary_policy bad_short_h = {2 * DAY_MS, MIN_MS};
    tsdb_summary_policy bad_tiny_iv = {3 * DAY_MS, 30000};
    tsdb_summary_policy bad_huge_iv = {3 * DAY_MS, 2 * DAY_MS};
    tsdb_summary_policy bad_nondiv_day = {3 * DAY_MS, 7 * MIN_MS};
    tsdb_summary_policy bad_cross_part = {3 * DAY_MS, DAY_MS}; /* 1d > 1h partition_ms! */
    tsdb_summary_policy bad_h_lt_iv = {3 * DAY_MS, HOUR_MS};
    CHECK(tsdb_series_set_summary(db, sf64, &bad_disable) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_neg) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_short_h) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_tiny_iv) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_huge_iv) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_nondiv_day) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, sf64, &bad_cross_part) == TSDB_ERR_INVALID); /* caught by summarycrosspart! */

    /* Test hook override for horizon < interval check. */
    atomic_store(&eng_test_summary_min_horizon_ms, 1000);
    bad_h_lt_iv.summarize_after_ms = 30 * MIN_MS;
    CHECK(tsdb_series_set_summary(db, sf64, &bad_h_lt_iv) == TSDB_ERR_INVALID);
    atomic_store(&eng_test_summary_min_horizon_ms, 0);

    /* Enable on all 4 supported types. */
    tsdb_summary_policy pol5m = {3 * DAY_MS, 5 * MIN_MS};
    OK(tsdb_series_set_summary(db, sf32, &pol5m));
    OK(tsdb_series_set_summary(db, sf64, &pol5m));
    OK(tsdb_series_set_summary(db, si64, &pol5m));
    OK(tsdb_series_set_summary(db, scnt, &pol5m));

    /* Updating summarize_after_ms with same interval_ms is allowed; changing interval_ms is refused. */
    tsdb_summary_policy pol5m_longer = {7 * DAY_MS, 5 * MIN_MS};
    tsdb_summary_policy pol15m = {7 * DAY_MS, 15 * MIN_MS};
    OK(tsdb_series_set_summary(db, sf64, &pol5m_longer));
    CHECK(tsdb_series_set_summary(db, sf64, &pol15m) == TSDB_ERR_INVALID);

    /* Disabling (0, 0) works; re-enabling with a different interval is refused; same interval succeeds. */
    tsdb_summary_policy off = {0, 0};
    OK(tsdb_series_set_summary(db, sf64, &off));
    OK(tsdb_series_summary(db, sf64, &p));
    CHECK(p.summarize_after_ms == 0 && p.interval_ms == 0);
    CHECK(tsdb_series_set_summary(db, sf64, &pol15m) == TSDB_ERR_INVALID);
    OK(tsdb_series_set_summary(db, sf64, &pol5m_longer));

    /* Orthogonal combination with quantization. */
    tsdb_lossy qcfg = {.mode = TSDB_LOSSY_STEP10, .exp = 2, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid sq;
    OK(tsdb_series_create_lossy(db, "m.quant_sum", TSDB_FLOAT64, NULL, 0, &qcfg, &sq));
    OK(tsdb_series_set_summary(db, sq, &pol5m));
    tsdb_lossy qout;
    OK(tsdb_series_lossy(db, sq, &qout));
    CHECK(qout.mode == TSDB_LOSSY_STEP10 && qout.exp == 2);
    OK(tsdb_series_summary(db, sq, &p));
    CHECK(p.summarize_after_ms == 3 * DAY_MS && p.interval_ms == 5 * MIN_MS);

    /* Rules: ALL / PREFIX / NAME / GLOB, EXISTING skipping bool/state, refusing conflict, drop, reopen. */
    uint64_t r_pref = 0, r_glob = 0, r_name = 0, r_all = 0;
    tsdb_summary_policy rpol = {4 * DAY_MS, 10 * MIN_MS};
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "rp.", &rpol, TSDB_LOSSY_RULE_EXISTING, &r_pref));
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_GLOB, "rg.*.temp", &rpol, 0, &r_glob));
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_NAME, "rn.one", &rpol, 0, &r_name));
    /* Existing conflict with sf64 (15m vs 10m) must fail. */
    CHECK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_ALL, NULL, &rpol, TSDB_LOSSY_RULE_EXISTING, &r_all) ==
          TSDB_ERR_INVALID);
    /* EXISTING rule on bool/state skips them cleanly. */
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "m.b", &rpol, TSDB_LOSSY_RULE_EXISTING, &r_all));

    tsdb_sid srp, srg, srn, srb;
    OK(tsdb_series_create(db, "rp.a", TSDB_FLOAT64, NULL, &srp));
    OK(tsdb_series_create(db, "rg.room1.temp", TSDB_FLOAT32, NULL, &srg));
    OK(tsdb_series_create(db, "rn.one", TSDB_INT64, NULL, &srn));
    OK(tsdb_series_create(db, "rp.bool", TSDB_BOOL, NULL, &srb));
    OK(tsdb_series_summary(db, srp, &p));
    CHECK(p.summarize_after_ms == 4 * DAY_MS && p.interval_ms == 10 * MIN_MS);
    OK(tsdb_series_summary(db, srg, &p));
    CHECK(p.summarize_after_ms == 4 * DAY_MS && p.interval_ms == 10 * MIN_MS);
    OK(tsdb_series_summary(db, srn, &p));
    CHECK(p.summarize_after_ms == 4 * DAY_MS && p.interval_ms == 10 * MIN_MS);
    OK(tsdb_series_summary(db, srb, &p));
    CHECK(p.summarize_after_ms == 0 && p.interval_ms == 0);

    /* List and drop rule. */
    tsdb_summary_rule rlist[16];
    size_t rcnt = 0;
    OK(tsdb_summary_rule_list(db, 0, rlist, 16, &rcnt));
    CHECK(rcnt == 4);
    OK(tsdb_summary_rule_drop(db, 0, r_pref));
    OK(tsdb_summary_rule_list(db, 0, rlist, 16, &rcnt));
    CHECK(rcnt == 3);
    tsdb_sid srp_after;
    OK(tsdb_series_create(db, "rp.after_drop", TSDB_FLOAT64, NULL, &srp_after));
    OK(tsdb_series_summary(db, srp_after, &p));
    CHECK(p.summarize_after_ms == 0 && p.interval_ms == 0);

    /* Reopen persistence check. */
    OK(tsdb_close(db));
    OK(tsdb_open(dir, &opt, &db));
    OK(tsdb_series_summary(db, sq, &p));
    CHECK(p.summarize_after_ms == 3 * DAY_MS && p.interval_ms == 5 * MIN_MS);
    OK(tsdb_series_lossy(db, sq, &qout));
    CHECK(qout.mode == TSDB_LOSSY_STEP10 && qout.exp == 2);
    OK(tsdb_series_summary(db, sf64, &p));
    CHECK(p.summarize_after_ms == 7 * DAY_MS && p.interval_ms == 5 * MIN_MS);
    OK(tsdb_summary_rule_list(db, 0, rlist, 16, &rcnt));
    CHECK(rcnt == 3);
    OK(tsdb_close(db));

    /* MK_LOSSY_SUMMARY marker encode/decode round-trip. */
    mk m = {0};
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy.series = 7;
    m.u.lossy.summarize_after_ms = 3 * DAY_MS;
    m.u.lossy.interval_ms = 5 * MIN_MS;
    m.u.lossy.record_off = 128;
    uint8_t *enc = NULL;
    size_t elen = 0;
    OK(mk_encode(&m, &enc, &elen));
    mk dec;
    OK(mk_decode(enc, elen, &dec));
    CHECK(dec.type == MK_LOSSY && dec.flags == MK_LOSSY_SUMMARY && dec.u.lossy.series == 7 &&
          dec.u.lossy.summarize_after_ms == 3 * DAY_MS && dec.u.lossy.interval_ms == 5 * MIN_MS);
    free(enc);

    m = (mk){0};
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_RULE | MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy.series = 3;
    m.u.lossy.rule_id = 9;
    m.u.lossy.sel_kind = TSDB_LOSSY_SEL_PREFIX;
    m.u.lossy.rule_flags = TSDB_LOSSY_RULE_EXISTING;
    m.u.lossy.name = "abc.";
    m.u.lossy.name_len = 4;
    m.u.lossy.summarize_after_ms = 4 * DAY_MS;
    m.u.lossy.interval_ms = 10 * MIN_MS;
    m.u.lossy.record_off = 256;
    OK(mk_encode(&m, &enc, &elen));
    OK(mk_decode(enc, elen, &dec));
    CHECK(dec.flags == (MK_LOSSY_RULE | MK_LOSSY_SUMMARY) && dec.u.lossy.rule_id == 9 &&
          dec.u.lossy.name_len == 4 && memcmp(dec.u.lossy.name, "abc.", 4) == 0);
    free(enc);

    m = (mk){0};
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_RULE_DROP | MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy.series = 5;
    m.u.lossy.rule_id = 9;
    m.u.lossy.record_off = 320;
    OK(mk_encode(&m, &enc, &elen));
    OK(mk_decode(enc, elen, &dec));
    CHECK(dec.flags == (MK_LOSSY_RULE_DROP | MK_LOSSY_SUMMARY) && dec.u.lossy.rule_id == 9 &&
          dec.u.lossy.series == 5);
    free(enc);

    rm_scratch(dir);
}

/* Test 2: Canonical accumulator under FE_UPWARD matches fp_nearest() bit-for-bit. */
static void test_acc_fp_isolation(void)
{
    int old_rm = fegetround();
    summary_acc a_near, a_up;
    summary_acc_init(&a_near, TSDB_FLOAT64);
    summary_acc_init(&a_up, TSDB_FLOAT64);
    int64_t t = T0;
    for (int i = 0; i < 100; i++) {
        double v = 0.1 * (double)(i + 1) + 1e-7 * (double)((i * 37) % 13);
        uint64_t bits;
        memcpy(&bits, &v, 8);
        fesetround(FE_TONEAREST);
        summary_acc_push(&a_near, t + i * 1000, bits);
        fesetround(FE_UPWARD);
        summary_acc_push(&a_up, t + i * 1000, bits);
    }
    granule gn, gu;
    fesetround(FE_TONEAREST);
    CHECK(summary_acc_finish(&a_near, &gn));
    fesetround(FE_UPWARD);
    CHECK(summary_acc_finish(&a_up, &gu));
    CHECK(fegetround() == FE_UPWARD);
    fesetround(old_rm);
    CHECK(granule_summary_valid(&gn) && granule_summary_valid(&gu));
    CHECK(memcmp(&gn, &gu, sizeof gn) == 0);
}

/* Helper to compare every query kind on logical-view DB (db_log) vs physical GT_SUMMARY DB (db_phys). */
static void compare_all_queries(tsdb *db_log, tsdb_sid s_log, tsdb *db_phys, tsdb_sid s_phys, int64_t qstart,
                                int64_t qend, int64_t aligned_iv, int64_t finer_iv, int64_t cut_end, int threads,
                                bool expect_summary, bool check_max_gap)
{
    tsdb_query_stats qs_log, qs_phys;

    /* 1. agg (single bucket) */
    tsdb_bucket *bl = NULL, *bp = NULL;
    size_t nbl = 0, nbp = 0;
    OK(tsdb_query_agg(db_log, s_log, qstart, qend, 0, &bl, &nbl));
    tsdb_last_query_stats(&qs_log);
    OK(tsdb_query_agg(db_phys, s_phys, qstart, qend, 0, &bp, &nbp));
    tsdb_last_query_stats(&qs_phys);
    CHECK(buckets_eq(bl, nbl, bp, nbp));
    check_qstats_invariant(&qs_log, expect_summary && nbl > 0, false);
    check_qstats_invariant(&qs_phys, expect_summary && nbp > 0, false);
    /* Logical summaries decode raw rows and must NOT double-count into rows_from_stats;
     * physical summaries read directly from GT_SUMMARY index stats. */
    if (expect_summary && nbl > 0) {
        CHECK(qs_log.rows_from_stats == 0);
        CHECK(qs_log.granules_from_stats == 0);
        CHECK(qs_log.rows_decoded >= qs_log.rows_from_summary);
        CHECK(qs_phys.rows_from_stats >= qs_phys.rows_from_summary);
        CHECK(qs_phys.granules_from_stats >= qs_phys.granules_from_summary);
    }
    free(bl);
    free(bp);

    /* 2. agg aligned interval (ASC & DESC & limit) */
    for (int desc = 0; desc <= 1; desc++) {
        for (size_t lim = 0; lim <= 2; lim += 2) {
            tsdb_query_opts qo = {desc ? TSDB_DESC : TSDB_ASC, lim, 0};
            OK(tsdb_query_agg_ex(db_log, s_log, qstart, qend, aligned_iv, &qo, &bl, &nbl));
            tsdb_last_query_stats(&qs_log);
            OK(tsdb_query_agg_ex(db_phys, s_phys, qstart, qend, aligned_iv, &qo, &bp, &nbp));
            tsdb_last_query_stats(&qs_phys);
            CHECK(buckets_eq(bl, nbl, bp, nbp));
            check_qstats_invariant(&qs_log, expect_summary && nbl > 0, false);
            free(bl);
            free(bp);
        }
    }

    /* 3. group (UTC HOUR) */
    tsdb_group grp = {TSDB_HOUR, 1, "UTC"};
    OK(tsdb_query_group(db_log, s_log, qstart, qend, &grp, &bl, &nbl));
    OK(tsdb_query_group(db_phys, s_phys, qstart, qend, &grp, &bp, &nbp));
    CHECK(buckets_eq(bl, nbl, bp, nbp));
    free(bl);
    free(bp);

    /* 4. bounds */
    if (qend - qstart > aligned_iv) {
        int64_t bounds[3] = {qstart, qstart + aligned_iv, qend};
        OK(tsdb_query_bounds(db_log, s_log, qstart, qend, bounds, 3, NULL, &bl, &nbl));
        OK(tsdb_query_bounds(db_phys, s_phys, qstart, qend, bounds, 3, NULL, &bp, &nbp));
    } else {
        int64_t bounds[2] = {qstart, qend};
        OK(tsdb_query_bounds(db_log, s_log, qstart, qend, bounds, 2, NULL, &bl, &nbl));
        OK(tsdb_query_bounds(db_phys, s_phys, qstart, qend, bounds, 2, NULL, &bp, &nbp));
    }
    CHECK(buckets_eq(bl, nbl, bp, nbp));
    free(bl);
    free(bp);

    /* 5. spread */
    tsdb_spread_bucket *sl = NULL, *sp = NULL;
    size_t nsl = 0, nsp = 0;
    OK(tsdb_query_spread(db_log, s_log, qstart, qend, aligned_iv, NULL, &sl, &nsl));
    tsdb_last_query_stats(&qs_log);
    OK(tsdb_query_spread(db_phys, s_phys, qstart, qend, aligned_iv, NULL, &sp, &nsp));
    CHECK(spread_eq(sl, nsl, sp, nsp));
    check_qstats_invariant(&qs_log, expect_summary && nsl > 0, false);
    free(sl);
    free(sp);

    /* 6. twa (STEP & LINEAR, no_stats 0 & 1, max_gap_ms 0 & large) */
    for (int meth = 0; meth <= 1; meth++) {
        for (int ns = 0; ns <= 1; ns++) {
            tsdb_twa_opts to = {meth ? TSDB_TWA_LINEAR : TSDB_TWA_STEP, 0, TSDB_ASC, 0, ns, 0};
            tsdb_twa_bucket *tl = NULL, *tp = NULL;
            size_t ntl = 0, ntp = 0;
            OK(tsdb_query_twa(db_log, s_log, qstart, qend, aligned_iv, &to, &tl, &ntl));
            tsdb_last_query_stats(&qs_log);
            OK(tsdb_query_twa(db_phys, s_phys, qstart, qend, aligned_iv, &to, &tp, &ntp));
            CHECK(twa_eq(tl, ntl, tp, ntp));
            check_qstats_invariant(&qs_log, expect_summary && ntl > 0, false);
            free(tl);
            free(tp);
        }
    }
    if (check_max_gap) {
        tsdb_twa_opts to_gap = {TSDB_TWA_STEP, 600000, TSDB_ASC, 0, 0, 0};
        tsdb_twa_bucket *tl = NULL, *tp = NULL;
        size_t ntl = 0, ntp = 0;
        int rl = tsdb_query_twa(db_log, s_log, qstart, qend, aligned_iv, &to_gap, &tl, &ntl);
        int rp = tsdb_query_twa(db_phys, s_phys, qstart, qend, aligned_iv, &to_gap, &tp, &ntp);
        CHECK(rl == rp);
        if (rl == 0)
            CHECK(twa_eq(tl, ntl, tp, ntp));
        free(tl);
        free(tp);
    }

    /* 7. values (ASC & DESC & limit) */
    for (int desc = 0; desc <= 1; desc++) {
        for (size_t lim = 0; lim <= 3; lim += 3) {
            tsdb_query_opts qo = {desc ? TSDB_DESC : TSDB_ASC, lim, 0};
            raw_buf rl = {0}, rp = {0};
            OK(tsdb_query_values(db_log, s_log, qstart, qend, &qo, raw_buf_cb, &rl));
            tsdb_last_query_stats(&qs_log);
            OK(tsdb_query_values(db_phys, s_phys, qstart, qend, &qo, raw_buf_cb, &rp));
            CHECK(raw_buf_eq(&rl, &rp));
            check_qstats_invariant(&qs_log, expect_summary && rl.n > 0, false);
            raw_buf_free(&rl);
            raw_buf_free(&rp);
        }
    }

    /* 8. lttb (small threshold & > total points, ASC & DESC & limit) */
    for (size_t thr = 3; thr <= 16; thr += 13) {
        for (int desc = 0; desc <= 1; desc++) {
            tsdb_query_opts qo = {desc ? TSDB_DESC : TSDB_ASC, desc ? 2 : 0, 0};
            raw_buf rl = {0}, rp = {0};
            OK(tsdb_query_lttb_ex(db_log, s_log, qstart, qend, thr, &qo, raw_buf_cb, &rl));
            tsdb_last_query_stats(&qs_log);
            OK(tsdb_query_lttb_ex(db_phys, s_phys, qstart, qend, thr, &qo, raw_buf_cb, &rp));
            CHECK(raw_buf_eq(&rl, &rp));
            check_qstats_invariant(&qs_log, expect_summary && rl.n > 0, false);
            raw_buf_free(&rl);
            raw_buf_free(&rp);
        }
    }

    /* 9. multi (BUCKETS, SPREAD, TWA, VALUES, LTTB) */
    tsdb_multi_opts mo = {.threads = threads};
    tsdb_series_result *mrl = NULL, *mrp = NULL;
    {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_BUCKETS, .start = qstart, .end = qend, .interval_ms = aligned_iv};
        OK(tsdb_query_multi_collect(db_log, &mq, &s_log, 1, &mo, &mrl));
        tsdb_last_query_stats(&qs_log);
        OK(tsdb_query_multi_collect(db_phys, &mq, &s_phys, 1, &mo, &mrp));
        CHECK(mrl[0].status == 0 && mrp[0].status == 0);
        CHECK(buckets_eq(mrl[0].buckets, mrl[0].n, mrp[0].buckets, mrp[0].n));
        check_qstats_invariant(&qs_log, expect_summary && mrl[0].n > 0, false);
        tsdb_series_results_free(mrl, 1);
        tsdb_series_results_free(mrp, 1);
    }
    {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_SPREAD, .start = qstart, .end = qend, .interval_ms = aligned_iv};
        OK(tsdb_query_multi_collect(db_log, &mq, &s_log, 1, &mo, &mrl));
        OK(tsdb_query_multi_collect(db_phys, &mq, &s_phys, 1, &mo, &mrp));
        CHECK(spread_eq(mrl[0].buckets, mrl[0].n, mrp[0].buckets, mrp[0].n));
        tsdb_series_results_free(mrl, 1);
        tsdb_series_results_free(mrp, 1);
    }
    {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_TWA, .start = qstart, .end = qend, .interval_ms = aligned_iv};
        OK(tsdb_query_multi_collect(db_log, &mq, &s_log, 1, &mo, &mrl));
        OK(tsdb_query_multi_collect(db_phys, &mq, &s_phys, 1, &mo, &mrp));
        CHECK(twa_eq(mrl[0].buckets, mrl[0].n, mrp[0].buckets, mrp[0].n));
        tsdb_series_results_free(mrl, 1);
        tsdb_series_results_free(mrp, 1);
    }
    {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_VALUES, .start = qstart, .end = qend};
        OK(tsdb_query_multi_collect(db_log, &mq, &s_log, 1, &mo, &mrl));
        OK(tsdb_query_multi_collect(db_phys, &mq, &s_phys, 1, &mo, &mrp));
        CHECK(mrl[0].status == 0 && mrp[0].status == 0 && mrl[0].n == mrp[0].n);
        if (mrl[0].n == mrp[0].n && mrl[0].n > 0) {
            CHECK(memcmp(mrl[0].ts, mrp[0].ts, mrl[0].n * sizeof(int64_t)) == 0);
            CHECK(mrl[0].values.type == mrp[0].values.type);
            size_t vw = (mrl[0].values.type == TSDB_FLOAT32) ? 4 : 8;
            for (size_t i = 0; i < mrl[0].n; i++) {
                bool vl = !mrl[0].values.valid || ((mrl[0].values.valid[i >> 3] >> (i & 7)) & 1);
                bool vp = !mrp[0].values.valid || ((mrp[0].values.valid[i >> 3] >> (i & 7)) & 1);
                CHECK(vl == vp);
                if (vl && vp)
                    CHECK(memcmp((const uint8_t *)mrl[0].values.values + i * vw,
                                 (const uint8_t *)mrp[0].values.values + i * vw, vw) == 0);
            }
        }
        tsdb_series_results_free(mrl, 1);
        tsdb_series_results_free(mrp, 1);
    }
    {
        tsdb_multi_query mq = {.kind = TSDB_MULTI_LTTB, .start = qstart, .end = qend, .threshold = 3};
        OK(tsdb_query_multi_collect(db_log, &mq, &s_log, 1, &mo, &mrl));
        tsdb_last_query_stats(&qs_log);
        OK(tsdb_query_multi_collect(db_phys, &mq, &s_phys, 1, &mo, &mrp));
        CHECK(mrl[0].status == 0 && mrp[0].status == 0 && mrl[0].n == mrp[0].n);
        if (mrl[0].n == mrp[0].n && mrl[0].n > 0) {
            CHECK(memcmp(mrl[0].ts, mrp[0].ts, mrl[0].n * sizeof(int64_t)) == 0);
            CHECK(mrl[0].values.type == mrp[0].values.type);
            size_t vw = (mrl[0].values.type == TSDB_FLOAT32) ? 4 : 8;
            for (size_t i = 0; i < mrl[0].n; i++)
                CHECK(memcmp((const uint8_t *)mrl[0].values.values + i * vw,
                             (const uint8_t *)mrp[0].values.values + i * vw, vw) == 0);
        }
        check_qstats_invariant(&qs_log, expect_summary && mrl[0].n > 0, false);
        tsdb_series_results_free(mrl, 1);
        tsdb_series_results_free(mrp, 1);
    }

    /* 10. latest (with_nulls 0 & 1, plus cut-summary end error) */
    for (int wn = 0; wn <= 1; wn++) {
        tsdb_latest_opts lo = {.end = qend, .with_nulls = wn, .threads = threads};
        tsdb_latest_result rl = {0}, rp = {0};
        OK(tsdb_latest(db_log, &s_log, 1, &lo, &rl));
        tsdb_last_query_stats(&qs_log);
        OK(tsdb_latest(db_phys, &s_phys, 1, &lo, &rp));
        CHECK(rl.status == rp.status && rl.kind == rp.kind && rl.ts == rp.ts);
        if (rl.kind == TSDB_LATEST_VALUE)
            CHECK(memcmp(&rl.v, &rp.v, 8) == 0);
        if (expect_summary && rl.kind != TSDB_LATEST_NONE)
            CHECK((qs_log.lossy_flags & TSDB_LOSSY_F_SUMMARY) != 0);
    }
    if (cut_end > 0) {
        tsdb_latest_opts lo = {.end = cut_end, .with_nulls = 0, .threads = threads};
        tsdb_latest_result rl = {0}, rp = {0};
        OK(tsdb_latest(db_log, &s_log, 1, &lo, &rl));
        OK(tsdb_latest(db_phys, &s_phys, 1, &lo, &rp));
        CHECK(rl.status == TSDB_ERR_INVALID && rp.status == TSDB_ERR_INVALID);
    }

    /* 11. D5 finer/unaligned refusal vs TSDB_QOPT_APPROXIMATE */
    if (expect_summary && finer_iv > 0) {
        CHECK(tsdb_query_agg(db_log, s_log, qstart, qend, finer_iv, &bl, &nbl) == TSDB_ERR_INVALID);
        CHECK(tsdb_query_agg(db_phys, s_phys, qstart, qend, finer_iv, &bp, &nbp) == TSDB_ERR_INVALID);
        tsdb_query_opts aq = {TSDB_ASC, 0, TSDB_QOPT_APPROXIMATE};
        OK(tsdb_query_agg_ex(db_log, s_log, qstart, qend, finer_iv, &aq, &bl, &nbl));
        tsdb_last_query_stats(&qs_log);
        OK(tsdb_query_agg_ex(db_phys, s_phys, qstart, qend, finer_iv, &aq, &bp, &nbp));
        tsdb_last_query_stats(&qs_phys);
        CHECK(buckets_eq(bl, nbl, bp, nbp));
        check_qstats_invariant(&qs_log, true, true);
        check_qstats_invariant(&qs_phys, true, true);
        free(bl);
        free(bp);

        tsdb_twa_opts ta_bad = {TSDB_TWA_STEP, 0, TSDB_ASC, 0, 0, 0};
        tsdb_twa_opts ta_ok = {TSDB_TWA_STEP, 0, TSDB_ASC, 0, 0, TSDB_QOPT_APPROXIMATE};
        tsdb_twa_bucket *tl = NULL, *tp = NULL;
        size_t ntl = 0, ntp = 0;
        CHECK(tsdb_query_twa(db_log, s_log, qstart, qend, finer_iv, &ta_bad, &tl, &ntl) == TSDB_ERR_INVALID);
        CHECK(tsdb_query_twa(db_phys, s_phys, qstart, qend, finer_iv, &ta_bad, &tp, &ntp) == TSDB_ERR_INVALID);
        OK(tsdb_query_twa(db_log, s_log, qstart, qend, finer_iv, &ta_ok, &tl, &ntl));
        tsdb_last_query_stats(&qs_log);
        OK(tsdb_query_twa(db_phys, s_phys, qstart, qend, finer_iv, &ta_ok, &tp, &ntp));
        CHECK(twa_eq(tl, ntl, tp, ntp));
        check_qstats_invariant(&qs_log, true, true);
        free(tl);
        free(tp);
    }
}

/* Test 3: Full bit-exact oracle across hour-partition DB, all 4 types, nulls, DUP null@t0/val@t0/null@t1,
 * UNIQUE_TS replaces, tombstones, straddling retention cutoff, and threads 1/2/4/8. */
static void test_oracle(const char *scratch)
{
    char dlog[512], dphys[512];
    mk_scratch(dlog, sizeof dlog, scratch, "olog");
    mk_scratch(dphys, sizeof dphys, scratch, "ophys");

    const int64_t iv = 5 * MIN_MS;
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    opt.query_threads = 4;
    opt.request_threads = 8;

    tsdb *db_log = NULL, *db_phys = NULL;
    OK(tsdb_open(dlog, &opt, &db_log));
    OK(tsdb_open(dphys, &opt, &db_phys));

    tsdb_summary_policy pol = {3 * DAY_MS, iv};

    /* Series 1: float64 with nulls, trailing null, replaces (UNIQUE_TS). */
    tsdb_sid f64_l, f64_p;
    OK(tsdb_series_create_ex(db_log, "s.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &f64_l));
    OK(tsdb_series_create_ex(db_phys, "s.f64", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &f64_p));
    OK(tsdb_series_set_summary(db_log, f64_l, &pol));
    OK(tsdb_series_set_summary(db_phys, f64_p, &pol));

    int64_t ts64[12];
    double v64[12];
    uint8_t valid64[2] = {0xff, 0x0f};
    /* Interval 0: [T0, T0 + 5m) with trailing null */
    for (int i = 0; i < 6; i++) {
        ts64[i] = T0 + i * 30000;
        v64[i] = 10.25 + i * 1.5;
    }
    valid64[0] &= ~(1u << 5); /* trailing null at row 5 */
    /* Interval 1: [T0 + 5m, T0 + 10m) */
    for (int i = 0; i < 6; i++) {
        ts64[6 + i] = T0 + iv + i * 30000;
        v64[6 + i] = -3.75 + i * 0.5;
    }
    tsdb_values vals64 = {TSDB_FLOAT64, v64, valid64};
    OK(tsdb_insert_series_values(db_log, f64_l, ts64, &vals64, 12));
    /* UNIQUE_TS replace of row 2 in interval 0 */
    int64_t rts = ts64[2];
    double rv = 99.5;
    tsdb_values rval = {TSDB_FLOAT64, &rv, NULL};
    OK(tsdb_insert_series_values(db_log, f64_l, &rts, &rval, 1));
    OK(tsdb_flush(db_log));

    /* Build canonical physical GT_SUMMARY granules for f64_p from logical snapshot. */
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(f64_l), 8, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(f64_l), TSDB_FLOAT64, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 2);
        granule gs[2] = {sl.e[0].g, sl.e[1].g};
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(f64_p), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(f64_p), T0), gs, 2));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }

    int thread_counts[] = {1, 2, 4, 8};
    for (size_t ti = 0; ti < 4; ti++)
        compare_all_queries(db_log, f64_l, db_phys, f64_p, T0, T0 + 2 * iv, iv, MIN_MS, T0 + 30000,
                            thread_counts[ti], true, true);

    /* Series 2: float32 with nulls & normal values. */
    tsdb_sid f32_l, f32_p;
    OK(tsdb_series_create(db_log, "s.f32", TSDB_FLOAT32, NULL, &f32_l));
    OK(tsdb_series_create(db_phys, "s.f32", TSDB_FLOAT32, NULL, &f32_p));
    OK(tsdb_series_set_summary(db_log, f32_l, &pol));
    OK(tsdb_series_set_summary(db_phys, f32_p, &pol));
    int64_t ts32[5] = {T0, T0 + 60000, T0 + 120000, T0 + 180000, T0 + 240000};
    float v32[5] = {1.5f, 0.0f, -2.25f, 4.75f, 3.0f};
    uint8_t val32[1] = {0x1d}; /* row 1 null */
    tsdb_values vals32 = {TSDB_FLOAT32, v32, val32};
    OK(tsdb_insert_series_values(db_log, f32_l, ts32, &vals32, 5));
    OK(tsdb_flush(db_log));
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(f32_l), 4, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(f32_l), TSDB_FLOAT32, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 1);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(f32_p), TSDB_FLOAT32,
                                       partition_of(ep, TSDB_SID_LOCAL(f32_p), T0), &sl.e[0].g, 1));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }
    compare_all_queries(db_log, f32_l, db_phys, f32_p, T0, T0 + iv, iv, MIN_MS, T0 + 60000, 4, true, true);

    /* Series 3: int64 with |v| > 2^53 (exact 128-bit sum & 64-bit end rows). */
    tsdb_sid i64_l, i64_p;
    OK(tsdb_series_create(db_log, "s.i64", TSDB_INT64, NULL, &i64_l));
    OK(tsdb_series_create(db_phys, "s.i64", TSDB_INT64, NULL, &i64_p));
    OK(tsdb_series_set_summary(db_log, i64_l, &pol));
    OK(tsdb_series_set_summary(db_phys, i64_p, &pol));
    int64_t tsi[4] = {T0, T0 + 60000, T0 + 120000, T0 + 180000};
    int64_t vi[4] = {(1LL << 55) + 1, (1LL << 55) + 2, -((1LL << 55) + 3), (1LL << 55) + 17};
    tsdb_values valsi = {TSDB_INT64, vi, NULL};
    OK(tsdb_insert_series_values(db_log, i64_l, tsi, &valsi, 4));
    OK(tsdb_flush(db_log));
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(i64_l), 8, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(i64_l), TSDB_INT64, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 1);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(i64_p), TSDB_INT64,
                                       partition_of(ep, TSDB_SID_LOCAL(i64_p), T0), &sl.e[0].g, 1));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }
    compare_all_queries(db_log, i64_l, db_phys, i64_p, T0, T0 + iv, iv, MIN_MS, T0 + 60000, 2, true, false);

    /* Series 4: counter with same-ms coalescing. */
    tsdb_sid cnt_l, cnt_p;
    OK(tsdb_series_create(db_log, "s.cnt", TSDB_COUNTER, NULL, &cnt_l));
    OK(tsdb_series_create(db_phys, "s.cnt", TSDB_COUNTER, NULL, &cnt_p));
    OK(tsdb_series_set_summary(db_log, cnt_l, &pol));
    OK(tsdb_series_set_summary(db_phys, cnt_p, &pol));
    OK(tsdb_counter_add(db_log, cnt_l, T0 + 1000, 5));
    OK(tsdb_counter_add(db_log, cnt_l, T0 + 1000, 7));
    OK(tsdb_counter_add(db_log, cnt_l, T0 + 120000, 11));
    OK(tsdb_flush(db_log));
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(cnt_l), 8, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(cnt_l), TSDB_COUNTER, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 1 && sl.e[0].g.count == 2);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(cnt_p), TSDB_COUNTER,
                                       partition_of(ep, TSDB_SID_LOCAL(cnt_p), T0), &sl.e[0].g, 1));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }
    compare_all_queries(db_log, cnt_l, db_phys, cnt_p, T0, T0 + iv, iv, MIN_MS, T0 + 120000, 4, true, false);

    /* Series 5: DUP-series latent D1 fix #1: (null@t0, val@t0, null@t1). */
    tsdb_sid dup_l, dup_p;
    OK(tsdb_series_create_ex(db_log, "s.dup", TSDB_FLOAT64, NULL, 0, &dup_l));
    OK(tsdb_series_create_ex(db_phys, "s.dup", TSDB_FLOAT64, NULL, 0, &dup_p));
    OK(tsdb_series_set_summary(db_log, dup_l, &pol));
    OK(tsdb_series_set_summary(db_phys, dup_p, &pol));
    int64_t tdup[3] = {T0, T0, T0 + 60000};
    double vdup[3] = {0.0, 42.5, 0.0};
    uint8_t valid_dup[1] = {0x02}; /* row 0 null, row 1 = 42.5, row 2 null */
    tsdb_values vals_dup = {TSDB_FLOAT64, vdup, valid_dup};
    OK(tsdb_insert_series_values(db_log, dup_l, tdup, &vals_dup, 3));
    OK(tsdb_flush(db_log));
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(dup_l), 8, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(dup_l), TSDB_FLOAT64, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 1 && (sl.e[0].g.tw_flags & (GT_FIRST_NULL | GT_LAST_NULL)) == (GT_FIRST_NULL | GT_LAST_NULL));
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(dup_p), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(dup_p), T0), &sl.e[0].g, 1));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }
    tsdb_latest_opts lopt = {.end = T0 + iv, .with_nulls = 0};
    tsdb_latest_result rl = {0}, rp = {0};
    OK(tsdb_latest(db_log, &dup_l, 1, &lopt, &rl));
    OK(tsdb_latest(db_phys, &dup_p, 1, &lopt, &rp));
    CHECK(rl.status == 0 && rl.kind == TSDB_LATEST_VALUE && rl.ts == T0 && rl.v.f64 == 42.5);
    CHECK(rp.status == 0 && rp.kind == TSDB_LATEST_VALUE && rp.ts == T0 && rp.v.f64 == 42.5);

    /* Series 6: all-null interval oracle. */
    tsdb_sid an_l, an_p;
    OK(tsdb_series_create(db_log, "s.allnull", TSDB_FLOAT64, NULL, &an_l));
    OK(tsdb_series_create(db_phys, "s.allnull", TSDB_FLOAT64, NULL, &an_p));
    OK(tsdb_series_set_summary(db_log, an_l, &pol));
    OK(tsdb_series_set_summary(db_phys, an_p, &pol));
    int64_t tan[3] = {T0, T0 + 60000, T0 + 120000};
    double van[3] = {0.0, 0.0, 0.0};
    uint8_t valid_an[1] = {0x00};
    tsdb_values vals_an = {TSDB_FLOAT64, van, valid_an};
    OK(tsdb_insert_series_values(db_log, an_l, tan, &vals_an, 3));
    OK(tsdb_flush(db_log));
    {
        eng *el = tsdb_test_engine(db_log, 0);
        eng *ep = tsdb_test_engine(db_phys, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(an_l), 8, T0, T0 + HOUR_MS, &sn));
        summary_list sl;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(an_l), TSDB_FLOAT64, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + HOUR_MS, true, &sl));
        CHECK(sl.n == 1 && sl.e[0].g.count == 3 && sl.e[0].g.nulls == 3);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(an_p), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(an_p), T0), &sl.e[0].g, 1));
        summary_list_free(&sl);
        snapshot_release(&sn);
    }
    compare_all_queries(db_log, an_l, db_phys, an_p, T0, T0 + iv, iv, MIN_MS, T0 + 60000, 4, true, false);

    /* Series 7: latest newer-null-hiding-lnn refusal on physical summary. */
    tsdb_sid ln_p;
    OK(tsdb_series_create_ex(db_phys, "s.lnnhide", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &ln_p));
    OK(tsdb_series_set_summary(db_phys, ln_p, &pol));
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double v0 = 1.0, v1 = 7.25;
        uint64_t b0, b1;
        memcpy(&b0, &v0, 8);
        memcpy(&b1, &v1, 8);
        summary_acc_push(&acc, T0, b0);
        summary_acc_push(&acc, T0 + 120000, b1);
        summary_acc_push(&acc, T0 + 180000, type_null(TSDB_FLOAT64));
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *ep = tsdb_test_engine(db_phys, 0);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(ln_p), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(ln_p), T0), &g, 1));
        /* A newer null in memtable replacing lnn at T0 + 120000 forces with_nulls=0 to search inside
         * (T0, T0 + 120000) where interior rows of the physical summary granule are unknown -> TSDB_ERR_INVALID. */
        int64_t tn = T0 + 120000;
        double vn = 0.0;
        uint8_t valid_n = 0;
        tsdb_values valsn = {TSDB_FLOAT64, &vn, &valid_n};
        OK(tsdb_insert_series_values(db_phys, ln_p, &tn, &valsn, 1));
        tsdb_latest_opts lo_ln = {.end = T0 + iv, .with_nulls = 0};
        tsdb_latest_result r_ln = {0};
        OK(tsdb_latest(db_phys, &ln_p, 1, &lo_ln, &r_ln));
        CHECK(r_ln.status == TSDB_ERR_INVALID);
    }

    /* Series 8: partial tombstone hitting a physical summary granule must be refused with TSDB_ERR_INVALID. */
    tsdb_sid pt_p;
    OK(tsdb_series_create_ex(db_phys, "s.parttomb", TSDB_FLOAT64, NULL, 0, &pt_p));
    OK(tsdb_series_set_summary(db_phys, pt_p, &pol));
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double v0 = 2.0, v1 = 5.0;
        uint64_t b0, b1;
        memcpy(&b0, &v0, 8);
        memcpy(&b1, &v1, 8);
        summary_acc_push(&acc, T0, b0);
        summary_acc_push(&acc, T0 + 180000, b1);
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *ep = tsdb_test_engine(db_phys, 0);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(pt_p), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(pt_p), T0), &g, 1));
        OK(tsdb_delete_range(db_phys, pt_p, T0 + 60000, T0 + 120000));
        tsdb_bucket *bk = NULL;
        size_t nb = 0;
        CHECK(tsdb_query_agg(db_phys, pt_p, T0, T0 + iv, iv, &bk, &nb) == TSDB_ERR_INVALID);
        free(bk);
        tsdb_latest_opts lo_pt = {.end = T0 + iv, .with_nulls = 0};
        tsdb_latest_result r_pt = {0};
        OK(tsdb_latest(db_phys, &pt_p, 1, &lo_pt, &r_pt));
        CHECK(r_pt.status == TSDB_ERR_INVALID);
    }

    /* Straddling retention cutoff: cutoff inside interval 0 keeps interval 0 WHOLE! */
    int64_t ret_lim = g_clock - (T0 + 90000); /* cutoff = T0 + 90000 (inside [T0, T0+5m)) */
    OK(tsdb_set_retention(db_log, f64_l, ret_lim));
    OK(tsdb_set_retention(db_phys, f64_p, ret_lim));
    compare_all_queries(db_log, f64_l, db_phys, f64_p, T0, T0 + 2 * iv, iv, MIN_MS, 0, 4, true, false);
    /* Whole-interval expiry: cutoff = T0 + iv expires interval 0 completely, keeps interval 1! */
    ret_lim = g_clock - (T0 + iv);
    OK(tsdb_set_retention(db_log, f64_l, ret_lim));
    OK(tsdb_set_retention(db_phys, f64_p, ret_lim));
    compare_all_queries(db_log, f64_l, db_phys, f64_p, T0, T0 + 2 * iv, iv, MIN_MS, 0, 4, true, false);
    /* Clear retention and verify whole-interval delete skips interval 0 on both DBs. */
    OK(tsdb_set_retention(db_log, f64_l, 0));
    OK(tsdb_set_retention(db_phys, f64_p, 0));
    OK(tsdb_delete_range(db_log, f64_l, T0, T0 + iv));
    OK(tsdb_delete_range(db_phys, f64_p, T0, T0 + iv));
    compare_all_queries(db_log, f64_l, db_phys, f64_p, T0, T0 + 2 * iv, iv, MIN_MS, 0, 4, true, false);

    OK(tsdb_close(db_log));
    OK(tsdb_close(db_phys));
    rm_scratch(dlog);
    rm_scratch(dphys);
}

/* MUST-FIX #1 & SHOULD-FIX #4: local-zone queries (group, spread, TWA) + flags validation + APPROXIMATE propagation. */
static void test_local_zone_and_flags(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "local");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid s;
    OK(tsdb_series_create(db, "m.loc", TSDB_FLOAT64, NULL, &s));
    tsdb_summary_policy pol = {3 * DAY_MS, 5 * MIN_MS};
    OK(tsdb_series_set_summary(db, s, &pol));

    /* Write rows spanning 2 hours (24 five-minute intervals, 4 rows per interval -> 1 row/min). */
    const size_t nrows = 120;
    int64_t ts[120];
    double v[120];
    for (size_t i = 0; i < nrows; i++) {
        ts[i] = T0 + (int64_t)i * MIN_MS;
        v[i] = 10.0 + (double)(i % 17);
    }
    tsdb_values vals = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db, s, ts, &vals, nrows));
    OK(tsdb_flush(db));

    tsdb_group g_utc = {TSDB_HOUR, 1, "UTC"};
    tsdb_group g_ny = {TSDB_HOUR, 1, "America/New_York"};
    tsdb_query_opts bad_qopt = {TSDB_ASC, 0, 1u << 15};
    tsdb_twa_opts bad_topt = {.flags = 1u << 15};
    tsdb_bucket *bu = NULL, *bn = NULL;
    size_t nbu = 0, nbn = 0;
    tsdb_twa_bucket *tu = NULL, *tn = NULL;
    size_t ntu = 0, ntn = 0;
    CHECK(tsdb_query_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_ny, &bad_qopt, &bn, &nbn) == TSDB_ERR_INVALID);
    CHECK(tsdb_query_twa_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_ny, &bad_topt, &tn, &ntn) == TSDB_ERR_INVALID);

    OK(tsdb_query_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_utc, NULL, &bu, &nbu));
    OK(tsdb_query_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_ny, NULL, &bn, &nbn));
    CHECK(nbu == 2 && nbn == 2);
    CHECK(buckets_eq(bu, nbu, bn, nbn));
    free(bu);
    free(bn);

    tsdb_spread_bucket *su = NULL, *sn = NULL;
    size_t nsu = 0, nsn = 0;
    OK(tsdb_query_spread_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_utc, NULL, &su, &nsu));
    OK(tsdb_query_spread_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_ny, NULL, &sn, &nsn));
    CHECK(nsu == 2 && nsn == 2);
    CHECK(spread_eq(su, nsu, sn, nsn));
    free(su);
    free(sn);

    tu = tn = NULL;
    ntu = ntn = 0;
    OK(tsdb_query_twa_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_utc, NULL, &tu, &ntu));
    OK(tsdb_query_twa_group_local(db, s, T0, T0 + 2 * HOUR_MS, &g_ny, NULL, &tn, &ntn));
    CHECK(ntu == 2 && ntn == 2);
    CHECK(twa_eq(tu, ntu, tn, ntn));
    free(tu);
    free(tn);

    /* Unaligned range with local zone: refused without APPROXIMATE, succeeds with APPROXIMATE and matches UTC. */
    tsdb_query_opts approx = {TSDB_ASC, 0, TSDB_QOPT_APPROXIMATE};
    int64_t qlo = T0 + 2 * MIN_MS, qhi = T0 + 2 * HOUR_MS;
    bu = bn = NULL;
    nbu = nbn = 0;
    CHECK(tsdb_query_group_local(db, s, qlo, qhi, &g_ny, NULL, &bn, &nbn) == TSDB_ERR_INVALID);
    OK(tsdb_query_group_local(db, s, qlo, qhi, &g_utc, &approx, &bu, &nbu));
    OK(tsdb_query_group_local(db, s, qlo, qhi, &g_ny, &approx, &bn, &nbn));
    CHECK(nbu == nbn && nbn == 2);
    CHECK(buckets_eq(bu, nbu, bn, nbn));
    free(bu);
    free(bn);

    /* Verify TSDB_ERR_STOPPED from caller callback is NOT swallowed when limit > 0. */
    typedef struct {
        size_t calls;
    } stop_ctx;
    int stop_cb(void *ctx, const int64_t *t, const tsdb_values *vals_, size_t n)
    {
        (void)t;
        (void)vals_;
        (void)n;
        ((stop_ctx *)ctx)->calls++;
        return 1;
    }
    stop_ctx sc = {0};
    tsdb_query_opts lim5 = {TSDB_ASC, 5, 0};
    CHECK(tsdb_query_values(db, s, T0, T0 + 2 * HOUR_MS, &lim5, stop_cb, &sc) == TSDB_ERR_STOPPED);
    CHECK(sc.calls == 1);

    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* MUST-FIX #2: export refuses a series with an active summary policy (or physical GT_SUMMARY granule). */
static void test_export_refuses_summary(const char *scratch, const char *argv0)
{
    char cli[1024];
    const char *slash = strrchr(argv0, '/');
    if (slash)
        snprintf(cli, sizeof cli, "%.*s/tsdb", (int)(slash - argv0), argv0);
    else
        snprintf(cli, sizeof cli, "./build/tsdb");
    if (access(cli, X_OK) != 0)
        return;

    char dir[512], out[528], err[528], cmd[2640];
    mk_scratch(dir, sizeof dir, scratch, "export");
    snprintf(out, sizeof out, "%s.tsdbdump", dir);
    snprintf(err, sizeof err, "%s.err", dir);
    unlink(out);
    unlink(err);
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid s;
    OK(tsdb_series_create(db, "m.expsum", TSDB_FLOAT64, NULL, &s));
    tsdb_summary_policy pol = {3 * DAY_MS, 5 * MIN_MS};
    OK(tsdb_series_set_summary(db, s, &pol));
    int64_t ts[3] = {T0, T0 + MIN_MS, T0 + 2 * MIN_MS};
    double v[3] = {1.0, 2.0, 3.0};
    tsdb_values vals = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db, s, ts, &vals, 3));
    OK(tsdb_close(db));

    snprintf(cmd, sizeof cmd, "'%s' '%s' export -o '%s' 2>'%s'", cli, dir, out, err);
    int rc = system(cmd);
    CHECK(rc != 0);
    CHECK(access(out, F_OK) != 0);

    FILE *ef = fopen(err, "r");
    CHECK(ef != NULL);
    if (ef) {
        char buf[512] = {0};
        size_t nr = fread(buf, 1, sizeof buf - 1, ef);
        (void)nr;
        fclose(ef);
        CHECK(strstr(buf, "uses age summaries") != NULL);
    }

    /* Also test when policy is disabled on a series that still holds a physical GT_SUMMARY granule. */
    OK(tsdb_open(dir, &opt, &db));
    tsdb_summary_policy off = {0, 0};
    OK(tsdb_series_set_summary(db, s, &off));
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double d0 = 9.0, d1 = 10.0;
        uint64_t b0, b1;
        memcpy(&b0, &d0, 8);
        memcpy(&b1, &d1, 8);
        summary_acc_push(&acc, T0 + 5 * MIN_MS, b0);
        summary_acc_push(&acc, T0 + 6 * MIN_MS, b1);
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *e = tsdb_test_engine(db, 0);
        OK(write_physical_summary_part(e, TSDB_SID_LOCAL(s), TSDB_FLOAT64,
                                       partition_of(e, TSDB_SID_LOCAL(s), T0 + 5 * MIN_MS), &g, 1));
    }
    OK(tsdb_close(db));
    unlink(out);
    unlink(err);
    rc = system(cmd);
    CHECK(rc != 0);
    CHECK(access(out, F_OK) != 0);

    unlink(out);
    unlink(err);
    rm_scratch(dir);
}

/* MUST-FIX #3: >6 interleaved raw/summary runs in a single part + multiple parts + memtable runs. */
static void test_many_interleaved_runs(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "interleave");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.granule_rows = 2;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid s;
    OK(tsdb_series_create(db, "m.il", TSDB_FLOAT64, NULL, &s));
    int64_t iv = 5 * MIN_MS;
    tsdb_summary_policy pol = {3 * DAY_MS, iv};
    OK(tsdb_series_set_summary(db, s, &pol));

    /* Write a single part with 10 alternating summary / raw granules (10 separate raw runs > initial cap!). */
    eng *e = tsdb_test_engine(db, 0);
    int64_t pk = partition_of(e, TSDB_SID_LOCAL(s), T0);
    part_writer pw;
    OK(pw_begin(&pw, e, pk, 1));
    uint64_t expect_rows = 0;
    double expect_sum = 0.0;
    for (int i = 0; i < 10; i++) {
        int64_t base = T0 + (int64_t)(2 * i) * iv;
        /* Summary granule at slot 2*i */
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double v0 = (double)(i * 10 + 1), v1 = (double)(i * 10 + 2);
        uint64_t b0, b1;
        memcpy(&b0, &v0, 8);
        memcpy(&b1, &v1, 8);
        summary_acc_push(&acc, base, b0);
        summary_acc_push(&acc, base + MIN_MS, b1);
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        g.series = TSDB_SID_LOCAL(s);
        OK(pw_add_summary(&pw, &g));
        expect_rows += 2;
        expect_sum += v0 + v1;

        /* Raw granule at slot 2*i + 1 (kept raw after raising horizon past T0!). */
        int64_t rbase = T0 + (int64_t)(2 * i + 1) * iv;
        int64_t rts[2] = {rbase, rbase + MIN_MS};
        double rvs[2] = {(double)(i * 10 + 3), (double)(i * 10 + 4)};
        OK(pw_add(&pw, TSDB_SID_LOCAL(s), TSDB_FLOAT64, rts, rvs, 2));
        expect_rows += 2;
        expect_sum += rvs[0] + rvs[1];
    }
    part *p = NULL;
    OK(pw_finish_pending(&pw, 0, 0, 0, &p));
    part_ref(p);
    OK(parts_publish(e, &p, 1));
    part_unref(p);

    /* Raise summarize_after_ms so raw granules stay raw and interleave directly with the 10 summary granules. */
    tsdb_summary_policy pol_hi = {15 * DAY_MS, iv};
    OK(tsdb_series_set_summary(db, s, &pol_hi));

    /* Also add 2 memtable rows and a second part with raw rows past the interleaved range. */
    int64_t m_ts[2] = {T0 + 21 * iv, T0 + 21 * iv + MIN_MS};
    double m_v[2] = {100.0, 200.0};
    tsdb_values mvals = {TSDB_FLOAT64, m_v, NULL};
    OK(tsdb_insert_series_values(db, s, m_ts, &mvals, 2));
    expect_rows += 2;
    expect_sum += 300.0;

    int64_t qend = T0 + 22 * iv;
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    OK(tsdb_query_agg(db, s, T0, qend, 0, &b, &nb));
    CHECK(nb == 1 && b[0].count == expect_rows && dbl_bits_eq(b[0].sum, expect_sum));
    free(b);

    raw_buf rb = {0};
    OK(tsdb_query_values(db, s, T0, qend, NULL, raw_buf_cb, &rb));
    CHECK(rb.n == expect_rows);
    raw_buf_free(&rb);

    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    OK(tsdb_query_twa(db, s, T0, qend, 0, NULL, &tb, &ntb));
    CHECK(ntb == 1 && tb[0].count == expect_rows);
    free(tb);

    raw_buf lb = {0};
    OK(tsdb_query_lttb(db, s, T0, qend, 8, raw_buf_cb, &lb));
    CHECK(lb.n > 0 && lb.n <= 8);
    raw_buf_free(&lb);

    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* MUST-FIX #4: raising summarize_after_ms past existing physical summaries must never double-count rows. */
static void test_raised_horizon_no_double_count(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "horizon");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid s;
    OK(tsdb_series_create(db, "m.hrz", TSDB_FLOAT64, NULL, &s));
    int64_t iv = 5 * MIN_MS;
    tsdb_summary_policy pol3d = {3 * DAY_MS, iv};
    OK(tsdb_series_set_summary(db, s, &pol3d));

    /* Interval 0 [T0, T0+5m): physical summary (rows at +0m=1, +2m=5, +4m=3). */
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double vs[3] = {1.0, 5.0, 3.0};
        for (int i = 0; i < 3; i++) {
            uint64_t bits;
            memcpy(&bits, &vs[i], 8);
            summary_acc_push(&acc, T0 + (int64_t)i * 2 * MIN_MS, bits);
        }
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *e = tsdb_test_engine(db, 0);
        OK(write_physical_summary_part(e, TSDB_SID_LOCAL(s), TSDB_FLOAT64,
                                       partition_of(e, TSDB_SID_LOCAL(s), T0), &g, 1));
    }
    /* Interval 1 [T0+5m, T0+10m): raw rows in a part (at +5m=10, +7m=50, +9m=30). */
    int64_t rts[3] = {T0 + 5 * MIN_MS, T0 + 7 * MIN_MS, T0 + 9 * MIN_MS};
    double rvs[3] = {10.0, 50.0, 30.0};
    tsdb_values rvals = {TSDB_FLOAT64, rvs, NULL};
    OK(tsdb_insert_series_values(db, s, rts, &rvals, 3));
    OK(tsdb_flush(db));

    /* Horizon = T0 + 10m (interval 0 is physical, interval 1 has raw rows below horizon, and we also add a
     * physical summary at interval 2 [T0+10m, T0+15m) so physical and logical ranges coexist). */
    g_clock = T0 + 10 * DAY_MS + 10 * MIN_MS;
    tsdb_summary_policy pol10d = {10 * DAY_MS, iv};
    OK(tsdb_series_set_summary(db, s, &pol10d));
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double vs[2] = {100.0, 200.0};
        for (int i = 0; i < 2; i++) {
            uint64_t bits;
            memcpy(&bits, &vs[i], 8);
            summary_acc_push(&acc, T0 + 10 * MIN_MS + (int64_t)i * 2 * MIN_MS, bits);
        }
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *e = tsdb_test_engine(db, 0);
        OK(write_physical_summary_part(e, TSDB_SID_LOCAL(s), TSDB_FLOAT64,
                                       partition_of(e, TSDB_SID_LOCAL(s), T0 + 10 * MIN_MS), &g, 1));
    }

    int64_t qend = T0 + 15 * MIN_MS;
    /* Raw: 2 endpoints (iv0) + 2 endpoints (iv1) + 2 endpoints (iv2) = 6 rows (NOT 9!). */
    raw_buf rb = {0};
    OK(tsdb_query_values(db, s, T0, qend, NULL, raw_buf_cb, &rb));
    CHECK(rb.n == 6);
    raw_buf_free(&rb);

    /* Agg: count == 8, sum == 1+5+3 + 10+50+30 + 100+200 = 399. */
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    OK(tsdb_query_agg(db, s, T0, qend, 0, &b, &nb));
    CHECK(nb == 1 && b[0].count == 8 && dbl_bits_eq(b[0].sum, 399.0));
    free(b);

    /* Spread: count == 8, sum == 399. */
    tsdb_spread_bucket *sb = NULL;
    size_t nsb = 0;
    OK(tsdb_query_spread(db, s, T0, qend, 0, NULL, &sb, &nsb));
    CHECK(nsb == 1 && sb[0].b.count == 8 && dbl_bits_eq(sb[0].b.sum, 399.0));
    free(sb);

    /* TWA: count == 8. */
    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    OK(tsdb_query_twa(db, s, T0, qend, 0, NULL, &tb, &ntb));
    CHECK(ntb == 1 && tb[0].count == 8);
    free(tb);

    /* LTTB: threshold=20 returns all summary LTTB points with NO duplicated raw rows from iv1. */
    raw_buf lb = {0};
    OK(tsdb_query_lttb(db, s, T0, qend, 20, raw_buf_cb, &lb));
    /* iv0: (1, 5, 3) -> 3 pts; iv1: (10, 50, 30) -> 3 pts; iv2: (100, 200) -> 2 pts => 8 total. */
    CHECK(lb.n == 8);
    raw_buf_free(&lb);

    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* MUST-FIX #5: TTL merge (tsdb_optimize) over a straddling retention cutoff keeps whole interval intact. */
static void test_ttl_merge_straddling_interval(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "ttlmerge");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    int64_t iv = 5 * MIN_MS;
    tsdb_summary_policy pol = {3 * DAY_MS, iv};
    tsdb_sid sl, sp;
    OK(tsdb_series_create(db, "m.ttl_log", TSDB_FLOAT64, NULL, &sl));
    OK(tsdb_series_create(db, "m.ttl_phys", TSDB_FLOAT64, NULL, &sp));
    OK(tsdb_series_set_summary(db, sl, &pol));
    OK(tsdb_series_set_summary(db, sp, &pol));

    /* Write 2 intervals in logical series across 2 flushed parts (so optimize actually merges them). */
    int64_t ts0[3] = {T0, T0 + MIN_MS, T0 + 2 * MIN_MS};
    double v0[3] = {1.0, 2.0, 3.0};
    tsdb_values vals0 = {TSDB_FLOAT64, v0, NULL};
    OK(tsdb_insert_series_values(db, sl, ts0, &vals0, 3));
    OK(tsdb_flush(db));
    int64_t ts1[2] = {T0 + 3 * MIN_MS, T0 + 5 * MIN_MS};
    double v1[2] = {4.0, 5.0};
    tsdb_values vals1 = {TSDB_FLOAT64, v1, NULL};
    OK(tsdb_insert_series_values(db, sl, ts1, &vals1, 2));
    OK(tsdb_flush(db));

    /* Physical summary series: interval 0 has ts_max = T0 + 2m < cutoff = T0 + 3m30s < iv_end = T0 + 5m! */
    {
        summary_acc acc;
        summary_acc_init(&acc, TSDB_FLOAT64);
        double pv[3] = {10.0, 20.0, 30.0};
        for (int i = 0; i < 3; i++) {
            uint64_t bits;
            memcpy(&bits, &pv[i], 8);
            summary_acc_push(&acc, T0 + (int64_t)i * MIN_MS, bits);
        }
        granule g;
        CHECK(summary_acc_finish(&acc, &g));
        eng *e = tsdb_test_engine(db, 0);
        OK(write_physical_summary_part(e, TSDB_SID_LOCAL(sp), TSDB_FLOAT64,
                                       partition_of(e, TSDB_SID_LOCAL(sp), T0), &g, 1));
    }
    int64_t pts1[1] = {T0 + 5 * MIN_MS};
    double pv1[1] = {50.0};
    tsdb_values pvals1 = {TSDB_FLOAT64, pv1, NULL};
    OK(tsdb_insert_series_values(db, sp, pts1, &pvals1, 1));
    OK(tsdb_flush(db));

    /* Set retention cutoff to T0 + 3m30s (straddling inside [T0, T0 + 5m)). */
    int64_t ret = g_clock - (T0 + 3 * MIN_MS + 30000);
    OK(tsdb_set_retention(db, sl, ret));
    OK(tsdb_set_retention(db, sp, ret));

    tsdb_bucket *bl0 = NULL, *bp0 = NULL, *bl1 = NULL, *bp1 = NULL;
    size_t nbl0 = 0, nbp0 = 0, nbl1 = 0, nbp1 = 0;
    OK(tsdb_query_agg(db, sl, T0, T0 + 2 * iv, iv, &bl0, &nbl0));
    OK(tsdb_query_agg(db, sp, T0, T0 + 2 * iv, iv, &bp0, &nbp0));
    CHECK(nbl0 == 2 && bl0[0].count == 4 && dbl_bits_eq(bl0[0].sum, 10.0));
    CHECK(nbp0 == 2 && bp0[0].count == 3 && dbl_bits_eq(bp0[0].sum, 60.0));

    OK(tsdb_optimize(db));

    OK(tsdb_query_agg(db, sl, T0, T0 + 2 * iv, iv, &bl1, &nbl1));
    OK(tsdb_query_agg(db, sp, T0, T0 + 2 * iv, iv, &bp1, &nbp1));
    CHECK(buckets_eq(bl0, nbl0, bl1, nbl1));
    CHECK(buckets_eq(bp0, nbp0, bp1, nbp1));
    free(bl0);
    free(bl1);
    free(bp0);
    free(bp1);

    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* MUST-FIX #6: unaligned [start, end) raw & LTTB strictly clip emitted points to [start, end) and match phys/log. */
static void test_unaligned_raw_and_lttb_clip(const char *scratch)
{
    char dlog[512], dphys[512];
    mk_scratch(dlog, sizeof dlog, scratch, "clip_l");
    mk_scratch(dphys, sizeof dphys, scratch, "clip_p");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db_l = NULL, *db_p = NULL;
    OK(tsdb_open(dlog, &opt, &db_l));
    OK(tsdb_open(dphys, &opt, &db_p));

    int64_t iv = 5 * MIN_MS;
    tsdb_summary_policy pol = {3 * DAY_MS, iv};
    tsdb_sid sl, sp;
    OK(tsdb_series_create(db_l, "m.clip", TSDB_FLOAT64, NULL, &sl));
    OK(tsdb_series_create(db_p, "m.clip", TSDB_FLOAT64, NULL, &sp));
    OK(tsdb_series_set_summary(db_l, sl, &pol));
    OK(tsdb_series_set_summary(db_p, sp, &pol));

    int64_t ts[4] = {T0, T0 + 1 * MIN_MS, T0 + 3 * MIN_MS, T0 + 4 * MIN_MS};
    double v[4] = {5.0, 1.0, 20.0, 6.0};
    tsdb_values vals = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db_l, sl, ts, &vals, 4));
    OK(tsdb_flush(db_l));
    {
        eng *el = tsdb_test_engine(db_l, 0);
        eng *ep = tsdb_test_engine(db_p, 0);
        snapshot sn;
        OK(snapshot_take(el, TSDB_SID_LOCAL(sl), 8, T0, T0 + iv, &sn));
        summary_list suml;
        OK(summary_list_build(el, NULL, TSDB_SID_LOCAL(sl), TSDB_FLOAT64, &sn, INT64_MIN,
                              T0 + 7 * DAY_MS, iv, T0, T0 + iv, true, &suml));
        CHECK(suml.n == 1);
        OK(write_physical_summary_part(ep, TSDB_SID_LOCAL(sp), TSDB_FLOAT64,
                                       partition_of(ep, TSDB_SID_LOCAL(sp), T0), &suml.e[0].g, 1));
        summary_list_free(&suml);
        snapshot_release(&sn);
    }

    int64_t qlo = T0 + 1 * MIN_MS, qhi = T0 + 3 * MIN_MS + 30000;
    raw_buf rl = {0}, rp = {0}, ll = {0}, lp = {0};
    OK(tsdb_query_values(db_l, sl, qlo, qhi, NULL, raw_buf_cb, &rl));
    OK(tsdb_query_values(db_p, sp, qlo, qhi, NULL, raw_buf_cb, &rp));
    CHECK(raw_buf_eq(&rl, &rp));
    for (size_t i = 0; i < rl.n; i++)
        CHECK(rl.ts[i] >= qlo && rl.ts[i] < qhi);

    OK(tsdb_query_lttb(db_l, sl, qlo, qhi, 10, raw_buf_cb, &ll));
    OK(tsdb_query_lttb(db_p, sp, qlo, qhi, 10, raw_buf_cb, &lp));
    CHECK(raw_buf_eq(&ll, &lp));
    for (size_t i = 0; i < ll.n; i++)
        CHECK(ll.ts[i] >= qlo && ll.ts[i] < qhi);
    CHECK(ll.n == 2); /* min at T0 + 80s and max at T0 + 160s both lie in [T0+60s, T0+210s) */

    raw_buf_free(&rl);
    raw_buf_free(&rp);
    raw_buf_free(&ll);
    raw_buf_free(&lp);
    OK(tsdb_close(db_l));
    OK(tsdb_close(db_p));
    rm_scratch(dlog);
    rm_scratch(dphys);
}

/* SHOULD-FIX #3 & #5: approximate anchor = iv_start (not g.ts_min), zero double-count across adjacent windows,
 * and per-series ltab isolation so non-summarized series keep using ltab. */
static void test_approx_anchor_and_ltab_isolation(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "approx");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    int64_t iv = 10 * MIN_MS;
    tsdb_summary_policy pol = {3 * DAY_MS, iv};
    tsdb_sid ss, sr;
    OK(tsdb_series_create(db, "m.sum", TSDB_FLOAT64, NULL, &ss));
    OK(tsdb_series_create(db, "m.raw", TSDB_FLOAT64, NULL, &sr));
    OK(tsdb_series_set_summary(db, ss, &pol));

    /* Interval [T0+10m, T0+20m) straddles 15m bucket boundary T0+15m, and its FIRST row is at T0+16m (> T0+15m)!
     * Under §7.4 approximate mode, it MUST be placed in bucket T0 (of iv_start = T0+10m), NOT bucket T0+15m. */
    int64_t ts[2] = {T0 + 16 * MIN_MS, T0 + 18 * MIN_MS};
    double v[2] = {4.0, 6.0};
    tsdb_values vals = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db, ss, ts, &vals, 2));
    OK(tsdb_flush(db));

    tsdb_query_opts approx = {TSDB_ASC, 0, TSDB_QOPT_APPROXIMATE};
    tsdb_bucket *b = NULL;
    size_t nb = 0;
    OK(tsdb_query_agg_ex(db, ss, T0, T0 + 30 * MIN_MS, 15 * MIN_MS, &approx, &b, &nb));
    CHECK(nb == 1 && b[0].start == T0 && b[0].count == 2 && dbl_bits_eq(b[0].sum, 10.0));
    free(b);

    /* Adjacent window [T0+15m, T0+30m) MUST NOT double-count interval [T0+10m, T0+20m)! */
    b = NULL;
    nb = 0;
    OK(tsdb_query_agg_ex(db, ss, T0 + 15 * MIN_MS, T0 + 30 * MIN_MS, 15 * MIN_MS, &approx, &b, &nb));
    CHECK(nb == 0);
    free(b);

    tsdb_twa_opts ta = {.flags = TSDB_QOPT_APPROXIMATE};
    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    OK(tsdb_query_twa(db, ss, T0, T0 + 30 * MIN_MS, 15 * MIN_MS, &ta, &tb, &ntb));
    CHECK(ntb == 1 && tb[0].start == T0 && tb[0].count == 2);
    free(tb);

    /* Non-summarized series in same volume should still be served by ltab fast path. */
    int64_t rt = T0 + 5 * DAY_MS;
    double rv = 77.0;
    tsdb_values rvals = {TSDB_FLOAT64, &rv, NULL};
    OK(tsdb_insert_series_values(db, sr, &rt, &rvals, 1));
    OK(tsdb_flush(db));
    eng *e = tsdb_test_engine(db, 0);
    tsdb_latest_opts lopt = {.end = INT64_MAX, .with_nulls = 0};
    tsdb_latest_result lr = {0};
    OK(tsdb_latest(db, &sr, 1, &lopt, &lr));
    CHECK(lr.status == 0 && lr.kind == TSDB_LATEST_VALUE && lr.v.f64 == 77.0);
    if (e->lt) {
        /* Second call hits warmed ltab entry directly (exact +1 increment verifies ltab fast path & accounting). */
        uint64_t before = atomic_load(&e->lt->st_table);
        OK(tsdb_latest(db, &sr, 1, &lopt, &lr));
        uint64_t after = atomic_load(&e->lt->st_table);
        CHECK(lr.status == 0 && lr.v.f64 == 77.0 && (after == before + 1));
    }

    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* SHOULD-FIX #10: torn tail in LOSSY, tsdb_requantize preserving summary policy/rules,
 * MK_LOSSY summary marker apply/replay, and read-only follower reload. */
static void test_torn_tail_requantize_replica_follower(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "dur");
    g_clock = T0 + 10 * DAY_MS;

    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.partition_ms = HOUR_MS;
    opt.clock_ms = fake_clock;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &opt, &db));

    tsdb_sid s;
    OK(tsdb_series_create(db, "m.dur", TSDB_FLOAT64, NULL, &s));
    tsdb_summary_policy pol = {3 * DAY_MS, 5 * MIN_MS};
    OK(tsdb_series_set_summary(db, s, &pol));
    uint64_t rid = 0;
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "rule.", &pol, 0, &rid));
    int64_t ts[2] = {T0, T0 + MIN_MS};
    double v[2] = {1.25, 2.75};
    tsdb_values vals = {TSDB_FLOAT64, v, NULL};
    OK(tsdb_insert_series_values(db, s, ts, &vals, 2));
    OK(tsdb_flush(db));
    OK(tsdb_close(db));

    /* Append a torn tail (7 junk bytes) to LOSSY and verify reopen recovers policy and rules cleanly. */
    char lpath[600];
    snprintf(lpath, sizeof lpath, "%s/LOSSY", dir);
    FILE *lf = fopen(lpath, "ab");
    CHECK(lf != NULL);
    if (lf) {
        static const uint8_t junk[7] = {0xde, 0xad, 0xbe, 0xef, 1, 2, 3};
        CHECK(fwrite(junk, 1, sizeof junk, lf) == sizeof junk);
        fclose(lf);
    }

    OK(tsdb_open(dir, &opt, &db));
    tsdb_summary_policy got = {0};
    OK(tsdb_series_summary(db, s, &got));
    CHECK(got.summarize_after_ms == 3 * DAY_MS && got.interval_ms == 5 * MIN_MS);
    tsdb_summary_rule rl[4];
    size_t nr = 0;
    OK(tsdb_summary_rule_list(db, 0, rl, 4, &nr));
    CHECK(nr == 1 && rl[0].id == rid);
    OK(tsdb_close(db));

    /* tsdb_requantize preserves summary policy and rules. */
    tsdb_lossy qspec = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_requant_stats rqst = {0};
    OK(tsdb_requantize(dir, "m.dur", &qspec, 0, NULL, NULL, &rqst));
    OK(tsdb_open(dir, &opt, &db));
    OK(tsdb_series_summary(db, s, &got));
    CHECK(got.summarize_after_ms == 3 * DAY_MS && got.interval_ms == 5 * MIN_MS);
    OK(tsdb_summary_rule_list(db, 0, rl, 4, &nr));
    CHECK(nr == 1 && rl[0].id == rid);

    /* Read-only follower open reloads summary policy & rules cleanly. */
    tsdb_options ro = opt;
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *fdb = NULL;
    OK(tsdb_open(dir, &ro, &fdb));
    tsdb_summary_policy fgot = {0};
    OK(tsdb_series_summary(fdb, s, &fgot));
    CHECK(fgot.summarize_after_ms == 3 * DAY_MS && fgot.interval_ms == 5 * MIN_MS);
    OK(tsdb_summary_rule_list(fdb, 0, rl, 4, &nr));
    CHECK(nr == 1 && rl[0].id == rid);
    OK(tsdb_close(fdb));
    OK(tsdb_close(db));

    /* Replica marker apply & idempotent replay (summary, summary rule, summary rule drop). */
    char rdir[512];
    mk_scratch(rdir, sizeof rdir, scratch, "rep");
    tsdb *rdb = NULL;
    OK(tsdb_open(rdir, &opt, &rdb));
    tsdb_sid rs;
    OK(tsdb_series_create(rdb, "m.rep", TSDB_FLOAT64, NULL, &rs));
    eng *re = tsdb_test_engine(rdb, 0);
    struct mk_lossy ml = {
        .series = TSDB_SID_LOCAL(rs),
        .record_off = 0,
        .summarize_after_ms = 3 * DAY_MS,
        .interval_ms = 5 * MIN_MS,
    };
    OK(lossy_apply_summary_marker(re, &ml));
    OK(lossy_apply_summary_marker(re, &ml)); /* idempotent replay */
    OK(tsdb_series_summary(rdb, rs, &got));
    CHECK(got.summarize_after_ms == 3 * DAY_MS && got.interval_ms == 5 * MIN_MS);

    struct mk_lossy mr = {
        .series = 1,
        .rule_id = 1,
        .sel_kind = TSDB_LOSSY_SEL_PREFIX,
        .name = "rr.",
        .name_len = 3,
        .record_off = re->lossy.size,
        .summarize_after_ms = 4 * DAY_MS,
        .interval_ms = 10 * MIN_MS,
    };
    OK(lossy_apply_summary_rule_marker(re, &mr));
    OK(lossy_apply_summary_rule_marker(re, &mr)); /* idempotent replay */
    OK(tsdb_summary_rule_list(rdb, 0, rl, 4, &nr));
    CHECK(nr == 1 && rl[0].id == 1);

    struct mk_lossy md = {
        .series = 1,
        .rule_id = 1,
        .record_off = re->lossy.size,
    };
    OK(lossy_apply_summary_rule_drop_marker(re, &md));
    OK(lossy_apply_summary_rule_drop_marker(re, &md)); /* idempotent replay */
    OK(tsdb_summary_rule_list(rdb, 0, rl, 4, &nr));
    CHECK(nr == 0);
    OK(tsdb_close(rdb));

    rm_scratch(rdir);
    rm_scratch(dir);
}

/* Regression for Round 2 MUST-FIX #1 (0/0 opt-out rule lock equivalence across live/reopen/replica)
 * and SHOULD-FIX #1/#2/#3 (bounded TWA, DESC raw limit, overlapping physical+late-raw interval). */
static void test_optout_rule_lock_and_overlap(const char *scratch)
{
    char dir[512], rdir[512];
    snprintf(dir, sizeof dir, "%s/tsdb-sum-optout-%d", scratch, (int)getpid());
    snprintf(rdir, sizeof rdir, "%s/tsdb-sum-optout-rep-%d", scratch, (int)getpid());
    rm_scratch(dir);
    rm_scratch(rdir);

    g_clock = 1704067200000LL + 10LL * 86400000LL;
    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_classes = 0;
    o.merge_threads = 0;
    o.clock_ms = fake_clock;

    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    tsdb_summary_policy p1m = {.summarize_after_ms = TSDB_SUMMARY_MIN_HORIZON_MS, .interval_ms = 60000};
    tsdb_summary_policy p0 = {.summarize_after_ms = 0, .interval_ms = 0};
    tsdb_summary_policy p1h = {.summarize_after_ms = TSDB_SUMMARY_MIN_HORIZON_MS, .interval_ms = 3600000};
    uint64_t r1 = 0, r2 = 0;
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_ALL, "", &p1m, 0, &r1));
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "foo/", &p0, 0, &r2));

    tsdb_sid s_foo = 0, s_bar = 0;
    OK(tsdb_series_create(db, "foo/x", TSDB_FLOAT64, NULL, &s_foo));
    OK(tsdb_series_create(db, "bar/y", TSDB_FLOAT64, NULL, &s_bar));

    tsdb_summary_policy got = {0};
    OK(tsdb_series_summary(db, s_foo, &got));
    CHECK(got.summarize_after_ms == 0 && got.interval_ms == 0);
    OK(tsdb_series_summary(db, s_bar, &got));
    CHECK(got.summarize_after_ms == p1m.summarize_after_ms && got.interval_ms == p1m.interval_ms);

    /* Explicitly disable bar/y (which was created under 1m rule): lock must remain 1m across reopen. */
    OK(tsdb_series_set_summary(db, s_bar, &p0));
    OK(tsdb_close(db));

    /* Copy DB to rdir (simulating snapshot/restarted replica with identical LOSSY) BEFORE leader sets foo/x to 1h. */
    char cmd[1200];
    snprintf(cmd, sizeof cmd, "cp -a '%s' '%s'", dir, rdir);
    CHECK(system(cmd) == 0);

    /* Reopen primary: foo/x (created under 0/0 opt-out rule) MUST accept 1h; bar/y MUST refuse 1h. */
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_set_summary(db, s_foo, &p1h));
    CHECK(tsdb_series_set_summary(db, s_bar, &p1h) == TSDB_ERR_INVALID);
    OK(tsdb_series_summary(db, s_foo, &got));
    CHECK(got.summarize_after_ms == p1h.summarize_after_ms && got.interval_ms == p1h.interval_ms);
    OK(tsdb_close(db));

    /* Reopen replica from copied LOSSY and apply the committed MK_LOSSY summary marker for foo/x -> 1h: must succeed! */
    tsdb *rdb = NULL;
    OK(tsdb_open(rdir, &o, &rdb));
    eng *re = tsdb_test_engine(rdb, 0);
    struct mk_lossy ml = {
        .series = TSDB_SID_LOCAL(s_foo),
        .record_off = re->lossy.size,
        .summarize_after_ms = p1h.summarize_after_ms,
        .interval_ms = p1h.interval_ms,
    };
    OK(lossy_apply_summary_marker(re, &ml));
    OK(lossy_apply_summary_marker(re, &ml)); /* idempotent replay */
    OK(tsdb_series_summary(rdb, s_foo, &got));
    CHECK(got.summarize_after_ms == p1h.summarize_after_ms && got.interval_ms == p1h.interval_ms);
    CHECK(tsdb_series_set_summary(rdb, s_bar, &p1h) == TSDB_ERR_INVALID);

    /* Overlapping physical summary [T0, T0+59s] + late raw rows [T0+10s, T0+20s] in same interval below horizon */
    tsdb_sid s_ov = 0;
    OK(tsdb_series_create(rdb, "foo/ov", TSDB_FLOAT64, NULL, &s_ov));
    int64_t t0 = 1704067200000LL;
    int64_t part0 = t0 / o.partition_ms;
    tsdb_summary_policy p1m_ov = {.summarize_after_ms = TSDB_SUMMARY_MIN_HORIZON_MS, .interval_ms = 60000};
    OK(tsdb_series_set_summary(rdb, s_ov, &p1m_ov));
    granule sg;
    memset(&sg, 0, sizeof sg);
    sg.series = TSDB_SID_LOCAL(s_ov);
    sg.count = 4;
    sg.ts_min = t0;
    sg.ts_max = t0 + 59000;
    sg.fmin = 1.0;
    sg.fmax = 4.0;
    sg.fsum = 10.0;
    sg.tw_first = 1.0;
    sg.tw_last = 4.0;
    sg.tw_step = 100000.0;
    sg.tw_lin = 100000.0;
    sg.tw_step_ms = 59000;
    sg.tw_lin_ms = 59000;
    sg.tw_gap = 20000;
    sg.tw_flags = GT_SUMMARY;
    memcpy(&sg.sum_first_bits, &sg.tw_first, 8);
    memcpy(&sg.sum_last_bits, &sg.tw_last, 8);
    part_writer pw;
    part *sp = NULL;
    OK(pw_begin(&pw, re, part0, 1));
    OK(pw_add_summary(&pw, &sg));
    OK(pw_finish_pending(&pw, 0, 0, 0, &sp));
    part_ref(sp);
    OK(parts_publish(re, &sp, 1));
    part_unref(sp);
    int64_t rts[3] = {t0 + 10000, t0 + 20000, g_clock - 1000};
    double rv[3] = {2.0, 3.0, 99.0};
    tsdb_values rvals = {.type = TSDB_FLOAT64, .values = rv};
    OK(tsdb_insert_series_values(rdb, s_ov, rts, &rvals, 3));
    OK(tsdb_flush(rdb));

    /* Raw values and LTTB must emit strictly monotonic timestamps even with overlapping entries */
    raw_buf rc_raw = {0};
    tsdb_query_opts qasc = {.order = TSDB_ASC, .limit = 0};
    OK(tsdb_query_values(rdb, s_ov, t0, g_clock, &qasc, raw_buf_cb, &rc_raw));
    CHECK(rc_raw.n >= 4);
    for (size_t i = 1; i < rc_raw.n; i++)
        CHECK(rc_raw.ts[i] >= rc_raw.ts[i - 1]);
    raw_buf_free(&rc_raw);

    raw_buf rc_lttb = {0};
    OK(tsdb_query_lttb_ex(rdb, s_ov, t0, g_clock, 10, &qasc, raw_buf_cb, &rc_lttb));
    CHECK(rc_lttb.n >= 3);
    for (size_t i = 1; i < rc_lttb.n; i++)
        CHECK(rc_lttb.ts[i] >= rc_lttb.ts[i - 1]);
    raw_buf_free(&rc_lttb);

    /* TWA refuses overlapping summary intervals cleanly instead of double-covering time */
    tsdb_twa_bucket *tb = NULL;
    size_t ntb = 0;
    tsdb_twa_opts tw = {.method = TSDB_TWA_STEP, .max_gap_ms = 0};
    CHECK(tsdb_query_twa(rdb, s_ov, t0, t0 + 60000, 60000, &tw, &tb, &ntb) == TSDB_ERR_INVALID);
    free(tb);

    /* DESC limit=1 probe above horizon with many granules verifies early stopping via rows_decoded bound. */
    {
        tsdb_sid s_desc = 0;
        OK(tsdb_series_create(rdb, "foo/desc_lim", TSDB_FLOAT64, NULL, &s_desc));
        OK(tsdb_series_set_summary(rdb, s_desc, &p1m_ov));
        /* Insert 1 row below horizon and 150,000 rows above horizon (>2 desc_window_rows windows of 65536) */
        int64_t old_t = t0;
        double old_v = 1.0;
        tsdb_values ov = {.type = TSDB_FLOAT64, .values = &old_v};
        OK(tsdb_insert_series_values(rdb, s_desc, &old_t, &ov, 1));
        size_t nbig = 150000;
        int64_t *bts = malloc(nbig * sizeof *bts);
        double *bv = malloc(nbig * sizeof *bv);
        CHECK(bts && bv);
        int64_t base_fresh = g_clock - 2LL * 86400000LL;
        for (size_t i = 0; i < nbig; i++) {
            bts[i] = base_fresh + (int64_t)i * 1000;
            bv[i] = (double)i;
        }
        tsdb_values bvals = {.type = TSDB_FLOAT64, .values = bv};
        OK(tsdb_insert_series_values(rdb, s_desc, bts, &bvals, nbig));
        OK(tsdb_flush(rdb));
        raw_buf rc_desc = {0};
        tsdb_query_opts qd1 = {.order = TSDB_DESC, .limit = 1};
        OK(tsdb_query_values(rdb, s_desc, t0, g_clock, &qd1, raw_buf_cb, &rc_desc));
        tsdb_query_stats qs = {0};
        tsdb_last_query_stats(&qs);
        CHECK(rc_desc.n == 1 && rc_desc.ts[0] == bts[nbig - 1]);
        CHECK(qs.rows_decoded < nbig); /* early stop: did not scan all 150,000 rows */
        raw_buf_free(&rc_desc);
        free(bts);
        free(bv);

        /* TWA & agg MAX_BUCKETS cap on summarized series: spanning >4M 1-minute buckets (>8 years) must return
         * TSDB_ERR_TOO_MANY_BUCKETS without allocating gigabytes. */
        tsdb_sid s_cap = 0;
        OK(tsdb_series_create(rdb, "foo/cap", TSDB_FLOAT64, NULL, &s_cap));
        OK(tsdb_series_set_summary(rdb, s_cap, &p1m_ov));
        int64_t cap_ts[2] = {0, g_clock - 1000}; /* ~54 years -> ~28M 1-minute buckets */
        double cap_v[2] = {10.0, 20.0};
        tsdb_values cap_vals = {.type = TSDB_FLOAT64, .values = cap_v};
        OK(tsdb_insert_series_values(rdb, s_cap, cap_ts, &cap_vals, 2));
        OK(tsdb_flush(rdb));
        tsdb_twa_bucket *ctb = NULL;
        size_t nctb = 0;
        CHECK(tsdb_query_twa(rdb, s_cap, 0, g_clock, 60000, &tw, &ctb, &nctb) == TSDB_ERR_TOO_MANY_BUCKETS);
        free(ctb);
        tsdb_bucket *cab = NULL;
        size_t ncab = 0;
        CHECK(tsdb_query_agg(rdb, s_cap, 0, g_clock, 60000, &cab, &ncab) == TSDB_ERR_TOO_MANY_BUCKETS);
        free(cab);

        /* Raw row falling inside a physical summary [ts_min, ts_max] with policy disabled must be refused by TWA
         * rather than moving c.p backward and double-counting area/covered_ms. */
        tsdb_sid s_rin = 0;
        OK(tsdb_series_create(rdb, "foo/raw_in_sum", TSDB_FLOAT64, NULL, &s_rin));
        OK(tsdb_series_set_summary(rdb, s_rin, &p1m_ov));
        {
            summary_acc a_rin;
            summary_acc_init(&a_rin, TSDB_FLOAT64);
            int64_t rts0[2] = {t0, t0 + 30000};
            double rv0[2] = {10.0, 20.0};
            uint64_t b0 = 0, b1 = 0;
            memcpy(&b0, &rv0[0], sizeof b0);
            memcpy(&b1, &rv0[1], sizeof b1);
            summary_acc_push(&a_rin, rts0[0], b0);
            summary_acc_push(&a_rin, rts0[1], b1);
            granule g_rin;
            CHECK(summary_acc_finish(&a_rin, &g_rin));
            eng *re = tsdb_test_engine(rdb, 0);
            int64_t pk = partition_of(re, TSDB_SID_LOCAL(s_rin), t0);
            OK(write_physical_summary_part(re, TSDB_SID_LOCAL(s_rin), TSDB_FLOAT64, pk, &g_rin, 1));
        }
        /* Disable summary policy so raw rows at t0 + 15000 stream as raw alongside the physical summary. */
        OK(tsdb_series_set_summary(rdb, s_rin, &p0));
        int64_t mid_t = t0 + 15000;
        double mid_v = 50.0;
        tsdb_values mid_vals = {.type = TSDB_FLOAT64, .values = &mid_v};
        OK(tsdb_insert_series_values(rdb, s_rin, &mid_t, &mid_vals, 1));
        OK(tsdb_flush(rdb));
        tb = NULL;
        ntb = 0;
        CHECK(tsdb_query_twa(rdb, s_rin, t0, t0 + 60000, 60000, &tw, &tb, &ntb) == TSDB_ERR_INVALID);
        free(tb);
    }

    OK(tsdb_close(rdb));
    rm_scratch(rdir);
    rm_scratch(dir);
}

/* Regression test: summary rules MUST apply identically to lossy-created (STEP10 and NONE) series live,
 * on a live follower, and after reopen (including locked_interval_ms). */
static void test_lossy_create_under_summary_rule(const char *scratch)
{
    char dir[512];
    mk_scratch(dir, sizeof dir, scratch, "lossy_create_sum_rule");
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = fake_clock;
    o.merge_threads = 0;
    g_clock = 1700000000000LL;

    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    tsdb_summary_policy p5m = {.summarize_after_ms = 3LL * 86400000LL, .interval_ms = 5LL * 60000LL};
    tsdb_summary_policy p1h = {.summarize_after_ms = 3LL * 86400000LL, .interval_ms = 3600000LL};
    uint64_t rid = 0;
    OK(tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "p.", &p5m, 0, &rid));

    tsdb_lossy lc_s10 = {.mode = TSDB_LOSSY_STEP10, .exp = 1, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_lossy lc_none = {.mode = TSDB_LOSSY_NONE, .from_ts = TSDB_LOSSY_TS_ALL};
    tsdb_sid s_step = 0, s_none = 0;
    OK(tsdb_series_create_lossy(db, "p.step", TSDB_FLOAT64, NULL, 0, &lc_s10, &s_step));
    OK(tsdb_series_create_lossy(db, "p.none", TSDB_FLOAT64, NULL, 0, &lc_none, &s_none));

    /* Live writer sees {3d, 5m} and locks interval to 5m on both STEP10 and NONE lossy creates. */
    tsdb_summary_policy got = {0};
    OK(tsdb_series_summary(db, s_step, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    OK(tsdb_series_summary(db, s_none, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    CHECK(tsdb_series_set_summary(db, s_step, &p1h) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, s_none, &p1h) == TSDB_ERR_INVALID);

    /* Live follower agrees before writer closes. */
    tsdb_options fo;
    tsdb_options_init(&fo);
    fo.read_only = 1;
    fo.clock_ms = fake_clock;
    tsdb *fdb = NULL;
    OK(tsdb_open(dir, &fo, &fdb));
    tsdb_sid fs_step = 0, fs_none = 0;
    OK(tsdb_series_lookup(fdb, "p.step", &fs_step));
    OK(tsdb_series_lookup(fdb, "p.none", &fs_none));
    OK(tsdb_series_summary(fdb, fs_step, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    OK(tsdb_series_summary(fdb, fs_none, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    OK(tsdb_close(fdb));

    OK(tsdb_close(db));

    /* Reopened writer agrees identically on both policy and interval lock. */
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "p.step", &s_step));
    OK(tsdb_series_lookup(db, "p.none", &s_none));
    OK(tsdb_series_summary(db, s_step, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    OK(tsdb_series_summary(db, s_none, &got));
    CHECK(got.summarize_after_ms == p5m.summarize_after_ms && got.interval_ms == p5m.interval_ms);
    CHECK(tsdb_series_set_summary(db, s_step, &p1h) == TSDB_ERR_INVALID);
    CHECK(tsdb_series_set_summary(db, s_none, &p1h) == TSDB_ERR_INVALID);
    OK(tsdb_close(db));
    rm_scratch(dir);
}

/* crashfs power-loss sweep over set_summary, summary_rule_add (future + EXISTING), and summary_rule_drop. */
static int crashfs_summary_child(const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.merge_threads = 0;
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    tsdb_sid s_base = 0, s_fut = 0;
    if (tsdb_series_lookup(db, "cf.base", &s_base) != 0) {
        tsdb_close(db);
        return 3;
    }
    tsdb_summary_policy p5m = {.summarize_after_ms = 3LL * 86400000LL, .interval_ms = 5LL * 60000LL};
    tsdb_summary_policy p4d = {.summarize_after_ms = 4LL * 86400000LL, .interval_ms = 5LL * 60000LL};
    if (tsdb_series_set_summary(db, s_base, &p5m) != 0) {
        tsdb_close(db);
        return 4;
    }
    uint64_t r1 = 0, r2 = 0;
    if (tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "cf.fut.", &p5m, 0, &r1) != 0) {
        tsdb_close(db);
        return 5;
    }
    if (tsdb_summary_rule_add(db, 0, TSDB_LOSSY_SEL_PREFIX, "cf.base", &p4d, TSDB_LOSSY_RULE_EXISTING, &r2) != 0) {
        tsdb_close(db);
        return 6;
    }
    if (tsdb_series_create(db, "cf.fut.s1", TSDB_FLOAT64, NULL, &s_fut) != 0) {
        tsdb_close(db);
        return 7;
    }
    if (tsdb_summary_rule_drop(db, 0, r1) != 0) {
        tsdb_close(db);
        return 8;
    }
    if (tsdb_close(db) != 0)
        return 9;
    exit(0);
}

#ifndef __APPLE__
static int run_crashfs_summary_child(const char *dir, int warmup, int seed)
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
        execl(SELF_EXE, "test_summary", "--child-summary", dir, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid)
        return -1;
    if (WIFEXITED(st))
        return WEXITSTATUS(st);
    return 100 + WTERMSIG(st);
}

static void test_crashfs_summary_sweep(const char *scratch)
{
    if (!CRASHFS_SHIM[0] || access(CRASHFS_SHIM, R_OK) != 0) {
        if (getenv("TSDB_REQUIRE_CRASHFS")) {
            fprintf(stderr, "FAIL %s:%d: TSDB_REQUIRE_CRASHFS set but %s missing\n", __FILE__, __LINE__, CRASHFS_SHIM);
            g_fail++;
        } else {
            printf("  crashfs summary sweep: skipped (%s not built)\n", CRASHFS_SHIM);
        }
        return;
    }
    char cdir[512];
    mk_scratch(cdir, sizeof cdir, scratch, "crashfs_sum");
    int seen_drop = 0, consec_ok = 0;
    for (int w = 0; w < 140; w++) {
        rm_scratch(cdir);
        tsdb_options o;
        tsdb_options_init(&o);
        o.fsync = 1;
        o.merge_threads = 0;
        tsdb *base = NULL;
        OK(tsdb_open(cdir, &o, &base));
        tsdb_sid bs = 0;
        OK(tsdb_series_create(base, "cf.base", TSDB_FLOAT64, NULL, &bs));
        OK(tsdb_close(base));

        int ex = run_crashfs_summary_child(cdir, w, 300 + w);
        CHECK(ex == 0 || ex == 99);

        tsdb *rec = NULL;
        int orc = tsdb_open(cdir, &o, &rec);
        CHECK(orc == 0);
        if (orc == 0) {
            tsdb_summary_rule rl[8];
            size_t nr = 0;
            OK(tsdb_summary_rule_list(rec, 0, rl, 8, &nr));
            bool has_r1 = false, has_r2 = false;
            for (size_t i = 0; i < nr; i++) {
                if (rl[i].id == 1)
                    has_r1 = true;
                if (rl[i].id == 2)
                    has_r2 = true;
            }
            tsdb_sid b_id = 0, f_id = 0;
            OK(tsdb_series_lookup(rec, "cf.base", &b_id));
            tsdb_summary_policy bp = {0};
            OK(tsdb_series_summary(rec, b_id, &bp));
            if (has_r2)
                CHECK(bp.summarize_after_ms == 4LL * 86400000LL && bp.interval_ms == 5LL * 60000LL);
            else
                CHECK(bp.interval_ms == 0 ||
                      (bp.summarize_after_ms == 3LL * 86400000LL && bp.interval_ms == 5LL * 60000LL));
            if (tsdb_series_lookup(rec, "cf.fut.s1", &f_id) == 0) {
                tsdb_summary_policy fp = {0};
                OK(tsdb_series_summary(rec, f_id, &fp));
                CHECK(fp.summarize_after_ms == 3LL * 86400000LL && fp.interval_ms == 5LL * 60000LL);
                if (!has_r1) {
                    seen_drop++;
                    tsdb_sid aft = 0;
                    tsdb_summary_policy ap = {0};
                    OK(tsdb_series_create(rec, "cf.fut.after", TSDB_FLOAT64, NULL, &aft));
                    OK(tsdb_series_summary(rec, aft, &ap));
                    CHECK(ap.summarize_after_ms == 0 && ap.interval_ms == 0);
                }
            }
            OK(tsdb_close(rec));
        }
        if (ex == 0) {
            if (++consec_ok >= 4)
                break;
        } else {
            consec_ok = 0;
        }
    }
    CHECK(seen_drop > 0);
    CHECK(consec_ok >= 4);
    rm_scratch(cdir);
}
#endif

int main(int argc, char **argv)
{
    const char *scratch = "/tmp";
    const char *mut = NULL;
    const char *child_dir = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            mut = argv[++i];
        } else if (strcmp(argv[i], "--child-summary") == 0 && i + 1 < argc) {
            child_dir = argv[++i];
        } else {
            scratch = argv[i];
        }
    }
    if (child_dir)
        return crashfs_summary_child(child_dir);
    if (!realpath(argv[0], SELF_EXE))
        snprintf(SELF_EXE, sizeof SELF_EXE, "%s", argv[0]);
    const char *slash = strrchr(SELF_EXE, '/');
    snprintf(CRASHFS_SHIM, sizeof CRASHFS_SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF_EXE) : 1,
             slash ? SELF_EXE : ".");
    if (mut) {
        int m = lossy_mutant_parse(mut);
        if (m < 0) {
            fprintf(stderr, "test_summary: unknown mutant %s\n", mut);
            return 2;
        }
        lossy_mutant_set(m);
    }

    test_acc_fp_isolation();
    test_policy_and_rules(scratch);
    test_oracle(scratch);
    test_local_zone_and_flags(scratch);
    test_export_refuses_summary(scratch, argv[0]);
    test_many_interleaved_runs(scratch);
    test_raised_horizon_no_double_count(scratch);
    test_ttl_merge_straddling_interval(scratch);
    test_unaligned_raw_and_lttb_clip(scratch);
    test_approx_anchor_and_ltab_isolation(scratch);
    test_torn_tail_requantize_replica_follower(scratch);
    test_optout_rule_lock_and_overlap(scratch);
    test_lossy_create_under_summary_rule(scratch);
#ifndef __APPLE__
    test_crashfs_summary_sweep(scratch);
#endif

    if (g_fail) {
        fprintf(stderr, "test_summary: %d failure(s)\n", g_fail);
        return 1;
    }
    printf("test_summary: ok\n");
    return 0;
}
