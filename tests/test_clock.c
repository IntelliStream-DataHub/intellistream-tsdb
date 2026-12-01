/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Unit tests for server/clockinfo.[ch] (v0.11.0 P4, p4-clock):
 *   - read-only adjtimex() via clockinfo_read()
 *   - TSDB_TEST_CLOCK_SKEW_MS gating on TSDB_CLUSTER_TEST
 *   - HBS_CLOCK wire encode/decode
 *   - peer clock-offset estimator: sign convention, RTT asymmetry bound, min-RTT selection over 60 s window,
 *     staleness/expiry, uint64_t timestamp wrap, ring-buffer wrap against brute-force oracle, large skew overflow safety
 *   - mutants: --mutant clocksign | clocknortt
 */
#define _GNU_SOURCE
#include "clockinfo.h"

#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NS_MS 1000000ull
#define NS_S  1000000000ull

static int g_fails = 0;

#define CHECK(cond, ...)                                                                           \
    do {                                                                                           \
        if (!(cond)) {                                                                             \
            fprintf(stderr, "FAIL %s:%d (%s): ", __FILE__, __LINE__, #cond);                       \
            fprintf(stderr, __VA_ARGS__);                                                          \
            fprintf(stderr, "\n");                                                                 \
            g_fails++;                                                                             \
        }                                                                                          \
    } while (0)

static void test_local_clockinfo(void)
{
    CHECK(clockinfo_read(NULL) == -1, "NULL out must return -1");
    struct clock_local_info ci;
    int rc = clockinfo_read(&ci);
#ifdef __APPLE__
    CHECK(rc == -1 && ci.available == 0, "macOS shim must report unavailable");
#else
    CHECK(rc == 0 && ci.available == 1, "Linux adjtimex(modes=0) must succeed (rc=%d avail=%d)", rc, ci.available);
    CHECK(ci.unsynchronized == 0 || ci.unsynchronized == 1, "unsynchronized must be 0 or 1 (%d)", ci.unsynchronized);
    CHECK(isfinite(ci.max_error_s) && ci.max_error_s >= 0.0, "max_error_s must be finite >= 0 (%.6f)", ci.max_error_s);
#endif
}

static void test_skew_env_gating(void)
{
#ifdef TSDB_TEST_HOOKS
    /* Without TSDB_CLUSTER_TEST, TSDB_TEST_CLOCK_SKEW_MS must be ignored. */
    unsetenv("TSDB_CLUSTER_TEST");
    setenv("TSDB_TEST_CLOCK_SKEW_MS", "5000", 1);
    clockinfo_test_reset();
    uint64_t t_no_ct = clockinfo_wall_ns();
    unsetenv("TSDB_TEST_CLOCK_SKEW_MS");
    clockinfo_test_reset();
    uint64_t t_base = clockinfo_wall_ns();
    int64_t diff_no_ct = (t_no_ct >= t_base) ? (int64_t)(t_no_ct - t_base) : -(int64_t)(t_base - t_no_ct);
    CHECK(llabs(diff_no_ct) < (int64_t)(500 * NS_MS),
          "TSDB_TEST_CLOCK_SKEW_MS must be ignored without TSDB_CLUSTER_TEST (diff=%" PRId64 " ns)", diff_no_ct);

    /* With TSDB_CLUSTER_TEST set, positive and negative skews apply. */
    setenv("TSDB_CLUSTER_TEST", "1", 1);
    setenv("TSDB_TEST_CLOCK_SKEW_MS", "1500", 1);
    clockinfo_test_reset();
    uint64_t t_pos = clockinfo_wall_ns();
    setenv("TSDB_TEST_CLOCK_SKEW_MS", "-2500", 1);
    clockinfo_test_reset();
    uint64_t t_neg = clockinfo_wall_ns();
    unsetenv("TSDB_TEST_CLOCK_SKEW_MS");
    unsetenv("TSDB_CLUSTER_TEST");
    clockinfo_test_reset();

    int64_t dpos = (t_pos >= t_base) ? (int64_t)(t_pos - t_base) : -(int64_t)(t_base - t_pos);
    int64_t dneg = (t_neg >= t_base) ? (int64_t)(t_neg - t_base) : -(int64_t)(t_base - t_neg);
    CHECK(dpos > (int64_t)(1200 * NS_MS) && dpos < (int64_t)(1800 * NS_MS),
          "positive skew +1500 ms not applied (dpos=%" PRId64 " ns)", dpos);
    CHECK(dneg < -(int64_t)(2200 * NS_MS) && dneg > -(int64_t)(2800 * NS_MS),
          "negative skew -2500 ms not applied (dneg=%" PRId64 " ns)", dneg);
#endif
}

static void test_hbs_wire(void)
{
    uint8_t buf[32];
    CHECK(clockinfo_hbs_encode(1, 2, NULL, sizeof buf) == -1, "NULL buf");
    CHECK(clockinfo_hbs_encode(1, 2, buf, HBS_CLOCK_PAYLOAD_LEN - 1) == -1, "short cap");
    uint64_t w = 1750000000123456789ull;
    uint64_t s = 0x1122334455667788ull;
    ssize_t n = clockinfo_hbs_encode(w, s, buf, sizeof buf);
    CHECK(n == (ssize_t)HBS_CLOCK_PAYLOAD_LEN, "encode len=%zd", n);
    struct hbs_clock dec = {0};
    CHECK(clockinfo_hbs_decode(buf, (size_t)n, &dec) == 0, "decode valid");
    CHECK(dec.wall_ns == w && dec.seq == s, "roundtrip mismatch");
    CHECK(clockinfo_hbs_decode(buf, HBS_CLOCK_PAYLOAD_LEN - 1, &dec) == -1, "reject truncated");
    CHECK(clockinfo_hbs_decode(buf, HBS_CLOCK_PAYLOAD_LEN + 1, &dec) == -1, "reject trailing");
    CHECK(clockinfo_hbs_decode(NULL, HBS_CLOCK_PAYLOAD_LEN, &dec) == -1, "reject NULL data");
}

static void test_sign_and_overflow(void)
{
    uint64_t base = 1750000000ull * NS_S;
    uint64_t rtt = 20 * NS_MS;

    /* Peer +1500 ms ahead, symmetric delay (d1 = 10 ms, d2 = 10 ms):
     * peer stamps at t=10ms -> base + 10ms + 1500ms; local receives at t=20ms -> base + 20ms. */
    int64_t off_pos = clock_est_offset_ns(base + 1510 * NS_MS, base + 20 * NS_MS, rtt);
    CHECK(off_pos == (int64_t)(1500 * NS_MS), "expected +1500 ms, got %" PRId64 " ns", off_pos);

    /* Peer -1500 ms behind, symmetric delay: */
    int64_t off_neg = clock_est_offset_ns(base - 1490 * NS_MS, base + 20 * NS_MS, rtt);
    CHECK(off_neg == -(int64_t)(1500 * NS_MS), "expected -1500 ms, got %" PRId64 " ns", off_neg);

    /* Large +-100 year skew without overflow (~3.15e18 ns < INT64_MAX ~9.22e18 ns). */
    uint64_t yr100 = 100ull * 365ull * 86400ull * NS_S;
    int64_t huge_pos = clock_est_offset_ns(base + yr100, base, 0);
    int64_t huge_neg = clock_est_offset_ns(base, base + yr100, 0);
    CHECK(huge_pos == (int64_t)yr100, "huge +100y skew wrong: %" PRId64, huge_pos);
    CHECK(huge_neg == -(int64_t)yr100, "huge -100y skew wrong: %" PRId64, huge_neg);

    /* Extreme clamping across uint64_t range (no signed overflow UB). */
    CHECK(clock_est_offset_ns(UINT64_MAX, 0, 1000) == INT64_MAX, "clamp +INT64_MAX");
    CHECK(clock_est_offset_ns(0, UINT64_MAX, 0) == INT64_MIN, "clamp -INT64_MIN");
    /* Carry across 2^64 when send + rtt/2 overflows uint64_t, but exact offset is small (+30). */
    int64_t carry_small = clock_est_offset_ns(UINT64_MAX - 10, UINT64_MAX - 20, 40);
    CHECK(carry_small == 30, "carry small exact +30, got %" PRId64, carry_small);
}

static void test_rtt_asymmetry_bound(void)
{
    static const int64_t true_offs[] = {0, (int64_t)(1500 * NS_MS), -(int64_t)(2500 * NS_MS),
                                        (int64_t)(500 * NS_S), -(int64_t)(500 * NS_S)};
    uint64_t base = 1750000000ull * NS_S;
    uint64_t rtt = 100 * NS_MS;

    for (size_t i = 0; i < sizeof true_offs / sizeof true_offs[0]; i++) {
        int64_t theta = true_offs[i];
        for (uint64_t d_fwd = 0; d_fwd <= rtt; d_fwd += 5 * NS_MS) {
            uint64_t d_rev = rtt - d_fwd;
            uint64_t send_wall = (uint64_t)((int64_t)(base + d_fwd) + theta);
            uint64_t recv_wall = base + d_fwd + d_rev;
            int64_t est = clock_est_offset_ns(send_wall, recv_wall, rtt);
            int64_t err = est - theta;
            CHECK(llabs(err) <= (int64_t)(rtt / 2),
                  "asymmetry bound violated: theta=%" PRId64 " d_fwd=%" PRIu64 " est=%" PRId64 " err=%" PRId64,
                  theta, d_fwd, est, err);
            if (d_fwd == d_rev)
                CHECK(err == 0, "symmetric RTT must yield zero error (got %" PRId64 ")", err);
        }
    }
}

static void test_min_rtt_and_expiry(void)
{
    struct clock_est e;
    clock_est_init(&e);
    int64_t off = 0;
    uint64_t rtt = 0;
    uint64_t base = 1750000000ull * NS_S;

    CHECK(clock_est_get(&e, 10 * NS_S, &off, &rtt) == 0, "empty estimator must return 0");

    /* t = 10 s: low RTT = 2 ms, accurate offset = +1500 ms. */
    clock_est_add(&e, base + 1501 * NS_MS, base + 2 * NS_MS, 2 * NS_MS, 10 * NS_S);
    CHECK(clock_est_get(&e, 10 * NS_S, &off, &rtt) == 1, "initial sample");
    CHECK(off == (int64_t)(1500 * NS_MS) && rtt == 2 * NS_MS, "initial off=%" PRId64 " rtt=%" PRIu64, off, rtt);

    /* t = 20 s: high RTT = 400 ms asymmetric spike (error +200 ms -> est +1700 ms).
     * Must STILL select the 2 ms sample from t = 10 s (catches clocknortt). */
    clock_est_add(&e, base + 1900 * NS_MS, base + 400 * NS_MS, 400 * NS_MS, 20 * NS_S);
    CHECK(clock_est_get(&e, 20 * NS_S, &off, &rtt) == 1, "min-RTT kept after spike");
    CHECK(off == (int64_t)(1500 * NS_MS) && rtt == 2 * NS_MS,
          "must retain min-RTT sample (+1500 ms, 2 ms), got off=%" PRId64 " rtt=%" PRIu64, off, rtt);

    /* t = 25 s: medium RTT = 10 ms (offset = +1505 ms). Still larger than 2 ms. */
    clock_est_add(&e, base + 1510 * NS_MS, base + 10 * NS_MS, 10 * NS_MS, 25 * NS_S);
    CHECK(clock_est_get(&e, 25 * NS_S, &off, &rtt) == 1 && off == (int64_t)(1500 * NS_MS) && rtt == 2 * NS_MS,
          "must still retain 2 ms sample");

    /* Exact boundary at t = 70 s (age of 2 ms sample == 60 s): still valid. */
    CHECK(clock_est_get(&e, 70 * NS_S, &off, &rtt) == 1 && rtt == 2 * NS_MS,
          "sample at exact 60 s age must still be valid");

    /* At t = 70 s + 1 ns: 2 ms sample expires; 10 ms sample (t=25 s) becomes best (NOT 400 ms from t=20 s!). */
    CHECK(clock_est_get(&e, 70 * NS_S + 1, &off, &rtt) == 1, "10 ms sample should take over");
    CHECK(off == (int64_t)(1505 * NS_MS) && rtt == 10 * NS_MS,
          "expected 10 ms sample (+1505 ms), got off=%" PRId64 " rtt=%" PRIu64, off, rtt);

    /* At t = 85 s + 1 ns: all samples expired (> 60 s). */
    CHECK(clock_est_get(&e, 85 * NS_S + 1, &off, &rtt) == 0, "all samples must be expired at 85 s + 1 ns");

    /* New even tighter RTT replaces existing sample immediately. */
    clock_est_add(&e, base + 1502 * NS_MS, base + 4 * NS_MS, 4 * NS_MS, 100 * NS_S);
    clock_est_add(&e, base + 1499 * NS_MS + 500000, base + 1 * NS_MS, 1 * NS_MS, 101 * NS_S);
    CHECK(clock_est_get(&e, 101 * NS_S, &off, &rtt) == 1 && rtt == 1 * NS_MS && off == (int64_t)(1499 * NS_MS),
          "tighter 1 ms sample must replace 4 ms sample (off=%" PRId64 " rtt=%" PRIu64 ")", off, rtt);
}

static void test_wrap_and_oracle(void)
{
    /* 1. uint64_t monotonic clock wraparound across UINT64_MAX -> 0. */
    struct clock_est e;
    clock_est_init(&e);
    uint64_t base = 1750000000ull * NS_S;
    uint64_t t0 = UINT64_MAX - 10 * NS_S;
    clock_est_add(&e, base + 505 * NS_MS, base + 10 * NS_MS, 10 * NS_MS, t0);

    int64_t off = 0;
    uint64_t rtt = 0;
    /* Forward by 20 s wraps past 0 -> still fresh. */
    uint64_t t_fwd = t0 + 20 * NS_S;
    CHECK(clock_est_get(&e, t_fwd, &off, &rtt) == 1 && off == (int64_t)(500 * NS_MS),
          "wraparound +20 s must stay fresh");
    /* Forward by 60 s + 1 ns across wrap -> expired. */
    uint64_t t_exp = t0 + 60 * NS_S + 1;
    CHECK(clock_est_get(&e, t_exp, &off, &rtt) == 0, "wraparound +60 s + 1 ns must expire");
    /* Backwards query (t0 - 1 s) -> rejected as stale. */
    CHECK(clock_est_get(&e, t0 - 1 * NS_S, &off, &rtt) == 0, "backwards query must return 0");

    /* 2. Ring-buffer wrap & stress against an exact brute-force oracle over 600 steps (300 s). */
    clock_est_init(&e);
    enum { NSTEPS = 600 };
    struct {
        uint64_t mono;
        uint64_t rtt;
        int64_t off;
    } hist[NSTEPS];

    uint64_t rng = 0x9e3779b97f4a7c15ull;
    for (int i = 0; i < NSTEPS; i++) {
        rng = rng * 6364136223846793005ull + 1442695040888963407ull;
        uint64_t now = (uint64_t)(i + 1) * (500 * NS_MS);
        uint64_t srtt = (1 + ((rng >> 32) % 200)) * NS_MS;
        int64_t skew = ((int64_t)((rng >> 16) % 2000) - 1000) * (int64_t)NS_MS;
        uint64_t send_w = (uint64_t)((int64_t)(base + srtt / 2) + skew);
        uint64_t recv_w = base + srtt;
        clock_est_add(&e, send_w, recv_w, srtt, now);
        hist[i].mono = now;
        hist[i].rtt = srtt;
        hist[i].off = skew;

        /* Exact oracle: minimum RTT in [now - 60 s, now]; ties broken by newest sample. */
        uint64_t best_rtt = UINT64_MAX;
        int64_t best_off = 0;
        for (int j = 0; j <= i; j++) {
            if (now - hist[j].mono > CLOCK_EST_WINDOW_NS)
                continue;
            if (hist[j].rtt <= best_rtt) {
                best_rtt = hist[j].rtt;
                best_off = hist[j].off;
            }
        }
        int ok = clock_est_get(&e, now, &off, &rtt);
        CHECK(ok == 1 && rtt == best_rtt && off == best_off,
              "oracle mismatch at step %d: got (ok=%d rtt=%" PRIu64 " off=%" PRId64 ") want (rtt=%" PRIu64
              " off=%" PRId64 ")",
              i, ok, rtt, off, best_rtt, best_off);
    }
}

int main(int argc, char **argv)
{
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            const char *m = argv[++i];
#ifdef TSDB_TEST_HOOKS
            if (strcmp(m, "clocksign") == 0)
                clockinfo_set_mutant(CLOCK_MUT_SIGN);
            else if (strcmp(m, "clocknortt") == 0)
                clockinfo_set_mutant(CLOCK_MUT_NORTT);
            else {
                fprintf(stderr, "test_clock: unknown mutant '%s'\n", m);
                return 2;
            }
#else
            (void)m;
            fprintf(stderr, "test_clock: built without TSDB_TEST_HOOKS\n");
            return 2;
#endif
        }
    }

    test_local_clockinfo();
    test_skew_env_gating();
    test_hbs_wire();
    test_sign_and_overflow();
    test_rtt_asymmetry_bound();
    test_min_rtt_and_expiry();
    test_wrap_and_oracle();

    if (g_fails > 0) {
        fprintf(stderr, "test_clock: FAILED (%d checks)\n", g_fails);
        return 1;
    }
    printf("test_clock: OK\n");
    return 0;
}
