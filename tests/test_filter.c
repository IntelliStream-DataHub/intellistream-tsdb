/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for client-side deadband / store-on-change and swinging-door filters
 * (client/tsdb_filter.c, client/tsdb_client.c):
 *   1. Exact bit-for-bit verification against all 10 vectors in tests/data/lossy_filter_vectors.json.
 *   2. Property tests (ramps, sines, steps, spikes, nulls, f32 & f64) checking reconstruction error
 *      and step/linear time-weighted average (TWA) bounds.
 *   3. Validation, reset, stats, and query-warning helper checks.
 *   4. End-to-end test against tsdbd (tsdbc_series_create_filtered, tsdbc_filter_declare,
 *      tsdbc_insert_series_filtered, tsdbc_query_twa, tsdbc_last_query_stats, tsdb_filter_query_warning).
 */
#define _GNU_SOURCE

#include "harness.h"
#include "tsdb_client.h"
#include "tsdb_filter.h"
#include "watchdog.h"

#include <ctype.h>
#include <errno.h>
#include <float.h>
#include <limits.h>
#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int failures;
#define CHECK(c)                                                                  \
    do {                                                                          \
        if (!(c)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c); \
            failures++;                                                           \
        }                                                                         \
    } while (0)

#define OK(expr)                                                                                     \
    do {                                                                                             \
        int rc_ = (expr);                                                                            \
        if (rc_ != 0) {                                                                              \
            fprintf(stderr, "%s:%d: %s -> %s (%d)\n", __FILE__, __LINE__, #expr, tsdbc_strerror(rc_), rc_); \
            failures++;                                                                              \
        }                                                                                            \
    } while (0)

static uint64_t xorshift64(uint64_t *st)
{
    uint64_t x = *st;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *st = x;
    return x;
}

static double rand_unit(uint64_t *st)
{
    return (double)(xorshift64(st) >> 11) * (1.0 / 9007199254740992.0);
}

static bool dbl_bits_equal(double a, double b)
{
    uint64_t ua = 0, ub = 0;
    memcpy(&ua, &a, sizeof ua);
    memcpy(&ub, &b, sizeof ub);
    return ua == ub;
}

static bool flt_bits_equal(float a, float b)
{
    uint32_t ua = 0, ub = 0;
    memcpy(&ua, &a, sizeof ua);
    memcpy(&ub, &b, sizeof ub);
    return ua == ub;
}

/* ------------------------------------------------------------------ minimal JSON loader for vectors */

typedef struct vec_pt {
    int64_t ts;
    double val;
    bool is_null;
} vec_pt;

typedef struct vec_case {
    char name[128];
    tsdb_lossy_mode mode;
    double band;
    int64_t max_gap_ms;
    vec_pt *input;
    size_t ninput;
    vec_pt *expected;
    size_t nexpected;
} vec_case;

static void json_skip_ws(const char **p)
{
    while (**p && isspace((unsigned char)**p))
        (*p)++;
}

static bool json_expect(const char **p, char ch)
{
    json_skip_ws(p);
    if (**p != ch)
        return false;
    (*p)++;
    return true;
}

static bool json_parse_string(const char **p, char *out, size_t cap)
{
    json_skip_ws(p);
    if (**p != '"')
        return false;
    (*p)++;
    size_t n = 0;
    while (**p && **p != '"') {
        char c = *(*p)++;
        if (c == '\\' && **p)
            c = *(*p)++;
        if (n + 1 < cap)
            out[n++] = c;
    }
    if (**p != '"')
        return false;
    (*p)++;
    out[n] = '\0';
    return true;
}

static bool json_parse_i64(const char **p, int64_t *out)
{
    json_skip_ws(p);
    char *end = NULL;
    errno = 0;
    long long v = strtoll(*p, &end, 10);
    if (end == *p || errno != 0)
        return false;
    *out = (int64_t)v;
    *p = end;
    return true;
}

static bool json_parse_f64_or_null(const char **p, double *out, bool *is_null)
{
    json_skip_ws(p);
    if (strncmp(*p, "null", 4) == 0) {
        *p += 4;
        *out = NAN;
        *is_null = true;
        return true;
    }
    char *end = NULL;
    errno = 0;
    double v = strtod(*p, &end);
    if (end == *p || errno != 0)
        return false;
    *out = v;
    *is_null = false;
    *p = end;
    return true;
}

static bool json_parse_pt_array(const char **p, vec_pt **arr_out, size_t *n_out)
{
    vec_pt *arr = NULL;
    size_t n = 0, cap = 0;
    if (!json_expect(p, '['))
        return false;
    json_skip_ws(p);
    if (**p == ']') {
        (*p)++;
        *arr_out = NULL;
        *n_out = 0;
        return true;
    }
    for (;;) {
        if (!json_expect(p, '{'))
            goto fail;
        vec_pt pt = {0};
        bool got_ts = false, got_val = false;
        for (;;) {
            char key[32];
            if (!json_parse_string(p, key, sizeof key))
                goto fail;
            if (!json_expect(p, ':'))
                goto fail;
            if (strcmp(key, "ts") == 0) {
                if (!json_parse_i64(p, &pt.ts))
                    goto fail;
                got_ts = true;
            } else if (strcmp(key, "val") == 0) {
                if (!json_parse_f64_or_null(p, &pt.val, &pt.is_null))
                    goto fail;
                got_val = true;
            } else {
                goto fail;
            }
            json_skip_ws(p);
            if (**p == ',') {
                (*p)++;
                continue;
            }
            if (**p == '}') {
                (*p)++;
                break;
            }
            goto fail;
        }
        if (!got_ts || !got_val)
            goto fail;
        if (n == cap) {
            size_t ncap = cap ? cap * 2 : 16;
            vec_pt *na = realloc(arr, ncap * sizeof *na);
            if (!na)
                goto fail;
            arr = na;
            cap = ncap;
        }
        arr[n++] = pt;
        json_skip_ws(p);
        if (**p == ',') {
            (*p)++;
            continue;
        }
        if (**p == ']') {
            (*p)++;
            break;
        }
        goto fail;
    }
    *arr_out = arr;
    *n_out = n;
    return true;
fail:
    free(arr);
    return false;
}

static char *read_entire_file(const char *path)
{
    FILE *fp = fopen(path, "rb");
    if (!fp)
        return NULL;
    if (fseek(fp, 0, SEEK_END) != 0) {
        fclose(fp);
        return NULL;
    }
    long sz = ftell(fp);
    if (sz < 0 || fseek(fp, 0, SEEK_SET) != 0) {
        fclose(fp);
        return NULL;
    }
    char *buf = malloc((size_t)sz + 1);
    if (!buf) {
        fclose(fp);
        return NULL;
    }
    size_t got = fread(buf, 1, (size_t)sz, fp);
    fclose(fp);
    if (got != (size_t)sz) {
        free(buf);
        return NULL;
    }
    buf[sz] = '\0';
    return buf;
}

static bool load_vectors(const char *path, vec_case **out, size_t *nout)
{
    char *text = read_entire_file(path);
    if (!text)
        return false;
    const char *p = text;
    vec_case *cases = NULL;
    size_t ncases = 0, cap = 0;

    if (!json_expect(&p, '{'))
        goto fail;
    for (;;) {
        char key[64];
        if (!json_parse_string(&p, key, sizeof key))
            goto fail;
        if (!json_expect(&p, ':'))
            goto fail;
        if (strcmp(key, "version") == 0) {
            int64_t ver = 0;
            if (!json_parse_i64(&p, &ver) || ver != 1)
                goto fail;
        } else if (strcmp(key, "vectors") == 0) {
            if (!json_expect(&p, '['))
                goto fail;
            for (;;) {
                if (!json_expect(&p, '{'))
                    goto fail;
                vec_case vc = {0};
                for (;;) {
                    char vkey[64];
                    if (!json_parse_string(&p, vkey, sizeof vkey))
                        goto fail;
                    if (!json_expect(&p, ':'))
                        goto fail;
                    if (strcmp(vkey, "name") == 0) {
                        if (!json_parse_string(&p, vc.name, sizeof vc.name))
                            goto fail;
                    } else if (strcmp(vkey, "mode") == 0) {
                        char mode[32];
                        if (!json_parse_string(&p, mode, sizeof mode))
                            goto fail;
                        if (strcmp(mode, "deadband") == 0)
                            vc.mode = TSDB_LOSSY_DEADBAND;
                        else if (strcmp(mode, "swingdoor") == 0)
                            vc.mode = TSDB_LOSSY_SWINGDOOR;
                        else
                            goto fail;
                    } else if (strcmp(vkey, "band") == 0) {
                        bool is_null = false;
                        if (!json_parse_f64_or_null(&p, &vc.band, &is_null) || is_null)
                            goto fail;
                    } else if (strcmp(vkey, "max_gap_ms") == 0) {
                        if (!json_parse_i64(&p, &vc.max_gap_ms))
                            goto fail;
                    } else if (strcmp(vkey, "input") == 0) {
                        if (!json_parse_pt_array(&p, &vc.input, &vc.ninput))
                            goto fail;
                    } else if (strcmp(vkey, "expected") == 0) {
                        if (!json_parse_pt_array(&p, &vc.expected, &vc.nexpected))
                            goto fail;
                    } else {
                        goto fail;
                    }
                    json_skip_ws(&p);
                    if (*p == ',') {
                        p++;
                        continue;
                    }
                    if (*p == '}') {
                        p++;
                        break;
                    }
                    goto fail;
                }
                if (ncases == cap) {
                    size_t ncap = cap ? cap * 2 : 16;
                    vec_case *nc = realloc(cases, ncap * sizeof *nc);
                    if (!nc) {
                        free(vc.input);
                        free(vc.expected);
                        goto fail;
                    }
                    cases = nc;
                    cap = ncap;
                }
                cases[ncases++] = vc;
                json_skip_ws(&p);
                if (*p == ',') {
                    p++;
                    continue;
                }
                if (*p == ']') {
                    p++;
                    break;
                }
                goto fail;
            }
        } else {
            goto fail;
        }
        json_skip_ws(&p);
        if (*p == ',') {
            p++;
            continue;
        }
        if (*p == '}') {
            p++;
            break;
        }
        goto fail;
    }

    free(text);
    *out = cases;
    *nout = ncases;
    return true;
fail:
    free(text);
    for (size_t i = 0; i < ncases; i++) {
        free(cases[i].input);
        free(cases[i].expected);
    }
    free(cases);
    return false;
}

/* ------------------------------------------------------------------ 1. canonical vectors */

static void test_canonical_vectors(void)
{
    vec_case *cases = NULL;
    size_t ncases = 0;
    const char *paths[] = {"tests/data/lossy_filter_vectors.json", "../tests/data/lossy_filter_vectors.json"};
    bool loaded = false;
    for (size_t i = 0; i < sizeof paths / sizeof paths[0]; i++) {
        if (load_vectors(paths[i], &cases, &ncases)) {
            loaded = true;
            break;
        }
    }
    CHECK(loaded);
    if (!loaded)
        return;
    CHECK(ncases == 10);

    for (size_t i = 0; i < ncases; i++) {
        const vec_case *vc = &cases[i];
        tsdb_filter_cfg cfg = {.mode = vc->mode, .band = vc->band, .max_gap_ms = vc->max_gap_ms};
        tsdb_filter f;
        CHECK(tsdb_filter_init(&f, &cfg) == 0);

        /* Streaming push + flush */
        size_t cap = vc->ninput + 2;
        tsdb_filter_point *got = calloc(cap, sizeof *got);
        CHECK(got != NULL);
        size_t ngot = 0;
        for (size_t j = 0; j < vc->ninput; j++) {
            tsdb_filter_point tmp[2];
            size_t k;
            if (vc->input[j].is_null)
                k = tsdb_filter_push_null(&f, vc->input[j].ts, tmp, 2);
            else
                k = tsdb_filter_push_f64(&f, vc->input[j].ts, vc->input[j].val, tmp, 2);
            CHECK(k <= 2);
            for (size_t m = 0; m < k; m++) {
                CHECK(ngot < cap);
                if (ngot < cap)
                    got[ngot++] = tmp[m];
            }
            tsdb_filter_stat st;
            tsdb_filter_stats(&f, &st);
            CHECK(st.emitted + st.dropped + (f.has_pend ? 1u : 0u) == st.seen);
        }
        {
            tsdb_filter_point tmp[2];
            size_t k = tsdb_filter_flush(&f, tmp, 2);
            CHECK(k <= 1);
            for (size_t m = 0; m < k; m++)
                got[ngot++] = tmp[m];
        }
        tsdb_filter_stat st;
        tsdb_filter_stats(&f, &st);
        CHECK(st.seen == vc->ninput);
        CHECK(st.emitted == ngot);
        CHECK(st.emitted + st.dropped == st.seen);

        if (ngot != vc->nexpected) {
            fprintf(stderr, "vector %s: got %zu points, expected %zu\n", vc->name, ngot, vc->nexpected);
            failures++;
        } else {
            for (size_t j = 0; j < ngot; j++) {
                if (got[j].ts != vc->expected[j].ts || got[j].is_null != vc->expected[j].is_null ||
                    (!got[j].is_null && !dbl_bits_equal(got[j].val, vc->expected[j].val))) {
                    fprintf(stderr,
                            "vector %s[%zu]: got (ts=%lld, null=%d, val=%.17g) expected (ts=%lld, null=%d, val=%.17g)\n",
                            vc->name, j, (long long)got[j].ts, got[j].is_null, got[j].val,
                            (long long)vc->expected[j].ts, vc->expected[j].is_null, vc->expected[j].val);
                    failures++;
                }
            }
        }
        free(got);

        /* Batch API must match streaming bit-for-bit */
        size_t n = vc->ninput;
        int64_t *in_ts = calloc(n ? n : 1, sizeof *in_ts);
        double *in_val = calloc(n ? n : 1, sizeof *in_val);
        uint8_t *in_valid = calloc((n + 7u) / 8u + 1, 1);
        int64_t *out_ts = calloc(n + 2, sizeof *out_ts);
        double *out_val = calloc(n + 2, sizeof *out_val);
        uint8_t *out_valid = calloc((n + 9u) / 8u + 1, 1);
        CHECK(in_ts && in_val && in_valid && out_ts && out_val && out_valid);
        for (size_t j = 0; j < n; j++) {
            in_ts[j] = vc->input[j].ts;
            in_val[j] = vc->input[j].val;
            if (!vc->input[j].is_null)
                in_valid[j >> 3] |= (uint8_t)(1u << (j & 7u));
        }
        tsdb_filter_reset(&f);
        size_t nb = 0;
        CHECK(tsdb_filter_batch_f64(&f, in_ts, in_val, in_valid, n, true, out_ts, out_val, out_valid, n + 1, &nb) == 0);
        CHECK(nb == vc->nexpected);
        if (nb == vc->nexpected) {
            for (size_t j = 0; j < nb; j++) {
                bool is_v = ((out_valid[j >> 3] >> (j & 7u)) & 1u) != 0;
                CHECK(out_ts[j] == vc->expected[j].ts);
                CHECK(is_v == !vc->expected[j].is_null);
                if (is_v)
                    CHECK(dbl_bits_equal(out_val[j], vc->expected[j].val));
            }
        }
        free(in_ts);
        free(in_val);
        free(in_valid);
        free(out_ts);
        free(out_val);
        free(out_valid);
    }

    for (size_t i = 0; i < ncases; i++) {
        free(cases[i].input);
        free(cases[i].expected);
    }
    free(cases);
    printf("PASS: test_canonical_vectors (10 vectors)\n");
}

/* ------------------------------------------------------------------ 2. property tests */

static double compute_twa(const int64_t *ts, const double *vals, size_t n, bool linear)
{
    if (n < 2)
        return n == 1 ? vals[0] : 0.0;
    double area = 0.0;
    double span = (double)(ts[n - 1] - ts[0]);
    for (size_t i = 0; i + 1 < n; i++) {
        double dt = (double)(ts[i + 1] - ts[i]);
        if (linear)
            area += 0.5 * (vals[i] + vals[i + 1]) * dt;
        else
            area += vals[i] * dt;
    }
    return area / span;
}

static void check_property_case(const char *label, tsdb_lossy_mode mode, double band, int64_t max_gap_ms,
                                const int64_t *ts, const double *vals, size_t n, bool test_f32)
{
    tsdb_filter_cfg cfg = {.mode = mode, .band = band, .max_gap_ms = max_gap_ms};
    tsdb_filter f;
    CHECK(tsdb_filter_init(&f, &cfg) == 0);

    int64_t *ots = malloc((n + 1) * sizeof *ots);
    double *ovals = malloc((n + 1) * sizeof *ovals);
    CHECK(ots && ovals);
    size_t nout = 0;
    CHECK(tsdb_filter_batch_f64(&f, ts, vals, NULL, n, true, ots, ovals, NULL, n + 1, &nout) == 0);
    CHECK(nout >= 1 && nout <= n);
    if (n >= 2) {
        CHECK(ots[0] == ts[0]);
        if (mode == TSDB_LOSSY_SWINGDOOR)
            CHECK(ots[nout - 1] == ts[n - 1]);
    }

    tsdb_filter_stat st;
    tsdb_filter_stats(&f, &st);
    CHECK(st.seen == n && st.emitted == nout && st.emitted + st.dropped == n);

    double tol = band + 1e-9 * (1.0 + fabs(band));
    bool linear = (mode == TSDB_LOSSY_SWINGDOOR);

    /* Every input sample (kept or dropped) must lie within +-band of step/linear reconstruction. */
    size_t seg = 0;
    for (size_t i = 0; i < n; i++) {
        while (seg + 1 < nout && ots[seg + 1] <= ts[i])
            seg++;
        double recon;
        if (ots[seg] == ts[i]) {
            recon = ovals[seg];
        } else if (!linear || seg + 1 >= nout) {
            recon = ovals[seg];
        } else {
            double dt = (double)(ots[seg + 1] - ots[seg]);
            double alpha = (double)(ts[i] - ots[seg]) / dt;
            recon = ovals[seg] + alpha * (ovals[seg + 1] - ovals[seg]);
        }
        double err = fabs(vals[i] - recon);
        if (err > tol) {
            fprintf(stderr, "property %s: i=%zu ts=%lld val=%.17g recon=%.17g err=%.17g > tol=%.17g\n", label, i,
                    (long long)ts[i], vals[i], recon, err, tol);
            failures++;
            break;
        }
    }

    /* Check max_gap_ms spacing if configured. */
    if (max_gap_ms > 0) {
        for (size_t j = 0; j + 1 < nout; j++) {
            int64_t gap = ots[j + 1] - ots[j];
            if (gap > max_gap_ms) {
                /* Only allowed when the two consecutive raw samples themselves are > max_gap_ms apart. */
                size_t k = 0;
                while (k < n && ts[k] != ots[j])
                    k++;
                CHECK(k + 1 < n && ts[k + 1] == ots[j + 1]);
            }
        }
    }

    /* Step/linear TWA of filtered vs unfiltered data must be within +-band. */
    if (n >= 2) {
        double twa_raw = compute_twa(ts, vals, n, linear);
        double twa_flt = compute_twa(ots, ovals, nout, linear);
        double derr = fabs(twa_raw - twa_flt);
        if (derr > tol) {
            fprintf(stderr, "property %s TWA: raw=%.17g flt=%.17g err=%.17g > tol=%.17g\n", label, twa_raw, twa_flt,
                    derr, tol);
            failures++;
        }
    }

    /* Verify f32 batch matches f64 batch bit-for-bit on f32-exact inputs. */
    if (test_f32) {
        float *fvals = malloc(n * sizeof *fvals);
        double *dvals = malloc(n * sizeof *dvals);
        int64_t *f_ots = malloc((n + 1) * sizeof *f_ots);
        float *f_ovals = malloc((n + 1) * sizeof *f_ovals);
        int64_t *d_ots = malloc((n + 1) * sizeof *d_ots);
        double *d_ovals = malloc((n + 1) * sizeof *d_ovals);
        CHECK(fvals && dvals && f_ots && f_ovals && d_ots && d_ovals);
        for (size_t i = 0; i < n; i++) {
            fvals[i] = (float)vals[i];
            dvals[i] = (double)fvals[i];
        }
        tsdb_filter ff, fd;
        CHECK(tsdb_filter_init(&ff, &cfg) == 0);
        CHECK(tsdb_filter_init(&fd, &cfg) == 0);
        size_t fnout = 0, dnout = 0;
        CHECK(tsdb_filter_batch_f32(&ff, ts, fvals, NULL, n, true, f_ots, f_ovals, NULL, n + 1, &fnout) == 0);
        CHECK(tsdb_filter_batch_f64(&fd, ts, dvals, NULL, n, true, d_ots, d_ovals, NULL, n + 1, &dnout) == 0);
        CHECK(fnout == dnout);
        if (fnout == dnout) {
            for (size_t j = 0; j < fnout; j++) {
                CHECK(f_ots[j] == d_ots[j]);
                CHECK(flt_bits_equal(f_ovals[j], (float)d_ovals[j]));
            }
        }
        free(fvals);
        free(dvals);
        free(f_ots);
        free(f_ovals);
        free(d_ots);
        free(d_ovals);
    }

    free(ots);
    free(ovals);
}

static void test_properties(void)
{
    uint64_t rng = 0x51a7f3c9d0b24681ull;
    const size_t n = 400;
    int64_t *ts = malloc(n * sizeof *ts);
    double *vals = malloc(n * sizeof *vals);
    CHECK(ts && vals);

    const tsdb_lossy_mode modes[2] = {TSDB_LOSSY_DEADBAND, TSDB_LOSSY_SWINGDOOR};
    const double bands[3] = {0.0, 0.25, 1.5};
    const int64_t gaps[2] = {0, 15000};

    for (int shape = 0; shape < 4; shape++) {
        for (size_t i = 0; i < n; i++) {
            ts[i] = (int64_t)i * 1000LL;
            if (shape == 0) {
                /* Linear ramp with small jitter */
                vals[i] = 10.0 + 0.05 * (double)i + (rand_unit(&rng) - 0.5) * 0.4;
            } else if (shape == 1) {
                /* Sine wave */
                vals[i] = 50.0 + 20.0 * sin((double)i * 0.08);
            } else if (shape == 2) {
                /* Step jumps with noise */
                double level = (i < 100) ? 0.0 : (i < 220) ? 25.0 : (i < 310) ? -10.0 : 5.0;
                vals[i] = level + (rand_unit(&rng) - 0.5) * 0.6;
            } else {
                /* Random walk with sharp spikes */
                double prev = (i == 0) ? 100.0 : vals[i - 1];
                vals[i] = prev + (rand_unit(&rng) - 0.5) * 0.8;
                if (i % 37 == 0)
                    vals[i] += (xorshift64(&rng) & 1) ? 18.0 : -15.0;
            }
        }
        for (size_t mi = 0; mi < 2; mi++) {
            for (size_t bi = 0; bi < 3; bi++) {
                for (size_t gi = 0; gi < 2; gi++) {
                    char label[64];
                    snprintf(label, sizeof label, "shape%d_%s_b%.2f_g%lld", shape,
                             modes[mi] == TSDB_LOSSY_DEADBAND ? "db" : "sd", bands[bi], (long long)gaps[gi]);
                    check_property_case(label, modes[mi], bands[bi], gaps[gi], ts, vals, n, true);
                }
            }
        }
    }

    /* -0.0f sign preservation and non-finite passthrough */
    {
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.0, .max_gap_ms = 0};
        tsdb_filter f;
        CHECK(tsdb_filter_init(&f, &cfg) == 0);
        int64_t rts[5] = {0, 1000, 2000, 3000, 4000};
        float rvals[5] = {1.0f, -0.0f, 0.0f, INFINITY, 1.0f};
        int64_t ots[6];
        float ovals[6];
        size_t nout = 0;
        CHECK(tsdb_filter_batch_f32(&f, rts, rvals, NULL, 5, true, ots, ovals, NULL, 6, &nout) == 0);
        CHECK(nout == 4);
        CHECK(ots[0] == 0 && flt_bits_equal(ovals[0], 1.0f));
        CHECK(ots[1] == 1000 && flt_bits_equal(ovals[1], -0.0f));
        CHECK(ots[2] == 3000 && isinf(ovals[2]) && ovals[2] > 0);
        CHECK(ots[3] == 4000 && flt_bits_equal(ovals[3], 1.0f));
    }

    /* Extreme finite values (val - a_val overflows to infinity) must not silently swallow points */
    {
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 1.0, .max_gap_ms = 0};
        tsdb_filter f;
        CHECK(tsdb_filter_init(&f, &cfg) == 0);
        int64_t ets[3] = {0, 1000, 2000};
        double evals[3] = {-DBL_MAX, DBL_MAX, 0.0};
        int64_t ots[4];
        double ovals[4];
        size_t nout = 0;
        CHECK(tsdb_filter_batch_f64(&f, ets, evals, NULL, 3, true, ots, ovals, NULL, 4, &nout) == 0);
        CHECK(nout == 3);
        CHECK(ots[0] == 0 && ovals[0] == -DBL_MAX);
        CHECK(ots[1] == 1000 && ovals[1] == DBL_MAX);
        CHECK(ots[2] == 2000 && ovals[2] == 0.0);
    }

    /* Validation, reset, and query warning helper */
    {
        tsdb_filter f;
        CHECK(tsdb_filter_init(NULL, NULL) == TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_NONE, .band = 0.0, .max_gap_ms = 0}) ==
              TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_BOUND, .band = 1.0, .max_gap_ms = 0}) ==
              TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_DEADBAND, .band = -0.1, .max_gap_ms = 0}) ==
              TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_DEADBAND, .band = NAN, .max_gap_ms = 0}) ==
              TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_SWINGDOOR, .band = INFINITY, .max_gap_ms = 0}) ==
              TSDB_ERR_INVALID);
        CHECK(tsdb_filter_init(&f, &(tsdb_filter_cfg){.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.5, .max_gap_ms = -1}) ==
              TSDB_ERR_INVALID);

        tsdb_query_stats qs = {0};
        char buf[256];
        CHECK(tsdb_filter_query_warning(NULL, buf, sizeof buf) == NULL);
        CHECK(buf[0] == '\0');
        qs.lossy_flags = TSDB_LOSSY_F_ABS;
        CHECK(tsdb_filter_query_warning(&qs, buf, sizeof buf) == NULL);
        qs.lossy_flags = TSDB_LOSSY_F_DEADBAND;
        const char *w1 = tsdb_filter_query_warning(&qs, buf, sizeof buf);
        CHECK(w1 == buf && strstr(w1, "deadband") != NULL && strstr(w1, "TWA") != NULL);
        qs.lossy_flags = TSDB_LOSSY_F_SWINGDOOR;
        const char *w2 = tsdb_filter_query_warning(&qs, NULL, 0);
        CHECK(w2 != NULL && strstr(w2, "swinging-door") != NULL && strstr(w2, "TWA") != NULL);
        qs.lossy_flags = TSDB_LOSSY_F_DEADBAND | TSDB_LOSSY_F_SWINGDOOR;
        const char *w3 = tsdb_filter_query_warning(&qs, buf, sizeof buf);
        CHECK(w3 == buf && strstr(w3, "deadband") != NULL && strstr(w3, "swinging-door") != NULL &&
              strstr(w3, "TWA") != NULL);
    }

    free(ts);
    free(vals);
    printf("PASS: test_properties (deadband + swingdoor, f32 + f64, validation, warnings)\n");
}

/* ------------------------------------------------------------------ 3. end-to-end against tsdbd */

typedef struct srv {
    pid_t pid;
    int port;
    char dir[PATH_MAX];
    char portfile[PATH_MAX];
} srv;

static void srv_start(srv *s, const char *dir)
{
    memset(s, 0, sizeof *s);
    snprintf(s->dir, sizeof s->dir, "%s", dir);
    mkdir(dir, 0755);
    th_portfile(s->portfile, sizeof s->portfile, dir);

    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    const char *io = getenv("TSDBD_IO");
    char follow[64];
    th_follow_me(follow, sizeof follow);

    pid_t pid = fork();
    if (pid == 0) {
        const char *argv[24];
        int i = 0;
        argv[i++] = "tsdbd";
        argv[i++] = "--dir";
        argv[i++] = dir;
        argv[i++] = "--port";
        argv[i++] = "0";
        argv[i++] = "--port-file";
        argv[i++] = s->portfile;
        argv[i++] = "--workers";
        argv[i++] = "2";
        argv[i++] = "--no-auth";
        argv[i++] = follow;
        if (io && *io) {
            argv[i++] = "--io";
            argv[i++] = io;
        }
        argv[i] = NULL;
        execv(bin, (char *const *)argv);
        perror("execv tsdbd");
        _exit(127);
    }
    if (pid < 0) {
        perror("fork");
        exit(2);
    }
    s->pid = pid;
    s->port = th_await(s->portfile, s->pid, 15000);
    if (s->port <= 0) {
        fprintf(stderr, "tsdbd failed to start (th_await=%d)\n", s->port);
        th_stop(s->pid, 3000, NULL);
        exit(2);
    }
}

static void srv_stop(srv *s)
{
    if (s->pid > 0) {
        int hung = 0;
        th_stop(s->pid, 10000, &hung);
        CHECK(!hung);
        s->pid = 0;
    }
}

typedef struct count_ctx {
    size_t count;
} count_ctx;

static int count_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts;
    (void)v;
    count_ctx *cc = ctx;
    cc->count += n;
    return 0;
}

static void test_e2e_tsdbd(const char *root)
{
    char dbdir[PATH_MAX];
    snprintf(dbdir, sizeof dbdir, "%s/db", root);
    srv s;
    srv_start(&s, dbdir);

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", s.port, &c));
    CHECK(c != NULL);

    /* 1. Deadband f64 end-to-end */
    {
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .max_gap_ms = 0};
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series_create_filtered(c, "flt.db.f64", TSDB_FLOAT64, NULL, 0, &cfg, &sid));
        tsdb_lossy got_l;
        OK(tsdbc_series_lossy(c, sid, &got_l));
        CHECK(got_l.mode == TSDB_LOSSY_DEADBAND && got_l.band == 0.5 && got_l.max_gap_ms == 0 &&
              got_l.from_ts == TSDB_LOSSY_TS_ALL);

        int64_t ts[10];
        double vals[10] = {20.0, 20.1, 20.3, 20.5, 20.8, 20.9, 21.0, 20.1, 20.2, 20.3};
        for (int i = 0; i < 10; i++)
            ts[i] = 100000 + (int64_t)i * 1000;

        tsdb_filter f;
        OK(tsdb_filter_init(&f, &cfg));
        tsdb_values v1 = {.type = TSDB_FLOAT64, .values = vals, .valid = NULL};
        tsdb_values v2 = {.type = TSDB_FLOAT64, .values = vals + 5, .valid = NULL};
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts, &v1, 5, false));
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts + 5, &v2, 5, true));
        OK(tsdbc_flush(c));

        tsdb_filter_stat fst;
        tsdb_filter_stats(&f, &fst);
        CHECK(fst.seen == 10 && fst.emitted == 3 && fst.dropped == 7);

        count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 200000, NULL, count_cb, &cc));
        CHECK(cc.count == 3);

        tsdb_query_stats qst;
        OK(tsdbc_last_query_stats(c, &qst));
        CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) != 0);
        char wbuf[256];
        const char *warn = tsdb_filter_query_warning(&qst, wbuf, sizeof wbuf);
        CHECK(warn != NULL && strstr(warn, "TWA") != NULL);

        tsdb_twa_opts topts = {.method = TSDB_TWA_STEP, .max_gap_ms = 0, .order = TSDB_ASC};
        tsdb_twa_bucket *tb = NULL;
        size_t ntb = 0;
        OK(tsdbc_query_twa(c, sid, 100000, 109000, 0, &topts, &tb, &ntb));
        CHECK(ntb == 1 && tb[0].covered_ms > 0);
        double raw_twa = compute_twa(ts, vals, 10, false);
        CHECK(fabs(tb[0].twa - raw_twa) <= 0.5 + 1e-6);
        free(tb);
    }

    /* 2. Swinging-door f32 end-to-end with chunked push + empty flush */
    {
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.25, .max_gap_ms = 0};
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series_create_filtered(c, "flt.sd.f32", TSDB_FLOAT32, NULL, 0, &cfg, &sid));

        int64_t ts[20];
        float vals[20];
        double dvals[20];
        for (int i = 0; i < 20; i++) {
            ts[i] = 200000 + (int64_t)i * 1000;
            vals[i] = (i < 10) ? (float)(10.0 + 2.0 * (double)i) : (float)(28.0 - 1.5 * (double)(i - 9));
            dvals[i] = (double)vals[i];
        }
        tsdb_filter f;
        OK(tsdb_filter_init(&f, &cfg));
        tsdb_values v1 = {.type = TSDB_FLOAT32, .values = vals, .valid = NULL};
        tsdb_values v2 = {.type = TSDB_FLOAT32, .values = vals + 10, .valid = NULL};
        tsdb_values vempty = {.type = TSDB_FLOAT32, .values = NULL, .valid = NULL};
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts, &v1, 10, false));
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts + 10, &v2, 10, false));
        CHECK(f.has_pend);
        OK(tsdbc_insert_series_filtered(c, sid, &f, NULL, &vempty, 0, true));
        CHECK(!f.has_pend);
        OK(tsdbc_flush(c));

        count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 300000, NULL, count_cb, &cc));
        CHECK(cc.count == 3); /* endpoints + elbow */

        tsdb_query_stats qst;
        OK(tsdbc_last_query_stats(c, &qst));
        CHECK((qst.lossy_flags & TSDB_LOSSY_F_SWINGDOOR) != 0);
        char wbuf[256];
        const char *warn = tsdb_filter_query_warning(&qst, wbuf, sizeof wbuf);
        CHECK(warn != NULL && strstr(warn, "TWA") != NULL);

        tsdb_twa_opts topts = {.method = TSDB_TWA_LINEAR, .max_gap_ms = 0, .order = TSDB_ASC};
        tsdb_twa_bucket *tb = NULL;
        size_t ntb = 0;
        OK(tsdbc_query_twa(c, sid, 200000, 219000, 0, &topts, &tb, &ntb));
        CHECK(ntb == 1 && tb[0].covered_ms > 0);
        double raw_twa = compute_twa(ts, dvals, 20, true);
        CHECK(fabs(tb[0].twa - raw_twa) <= 0.25 + 1e-4);
        free(tb);
    }

    /* 3. tsdbc_filter_declare on an existing lossless series + non-float rejection */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series_create(c, "flt.declared.later", TSDB_FLOAT64, NULL, &sid));
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 1.0, .max_gap_ms = 5000};
        int64_t eff = 0;
        OK(tsdbc_filter_declare(c, sid, &cfg, &eff));
        tsdb_lossy got_l;
        OK(tsdbc_series_lossy(c, sid, &got_l));
        CHECK(got_l.mode == TSDB_LOSSY_DEADBAND && got_l.band == 1.0 && got_l.max_gap_ms == 5000);

        tsdb_sid isid = TSDB_SID_NONE;
        CHECK(tsdbc_series_create_filtered(c, "flt.bad.int", TSDB_INT64, NULL, 0, &cfg, &isid) == TSDB_ERR_INVALID);
        tsdb_filter f;
        OK(tsdb_filter_init(&f, &cfg));
        int64_t its = 1000, iv = 42;
        tsdb_values vbad = {.type = TSDB_INT64, .values = &iv, .valid = NULL};
        CHECK(tsdbc_insert_series_filtered(c, sid, &f, &its, &vbad, 1, true) == TSDB_ERR_INVALID);
    }

    /* 4. Rollback on failed send + safe retry (including n == 0, flush == true) */
    {
        tsdb_filter_cfg cfg = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.25, .max_gap_ms = 0};
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series_create_filtered(c, "flt.retry.f64", TSDB_FLOAT64, NULL, 0, &cfg, &sid));

        tsdb_filter f;
        OK(tsdb_filter_init(&f, &cfg));
        int64_t ts[10];
        double vals[10];
        for (int i = 0; i < 10; i++) {
            ts[i] = 400000 + (int64_t)i * 1000;
            vals[i] = (i < 5) ? (10.0 + 2.0 * (double)i) : (18.0 - 1.5 * (double)(i - 4));
        }
        tsdb_values v1 = {.type = TSDB_FLOAT64, .values = vals, .valid = NULL};
        tsdb_values v2 = {.type = TSDB_FLOAT64, .values = vals + 5, .valid = NULL};
        tsdb_values vempty = {.type = TSDB_FLOAT64, .values = NULL, .valid = NULL};

        /* Batch 1 succeeds and leaves point 4 (elbow) pending. */
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts, &v1, 5, false));
        CHECK(f.has_pend && f.p_ts == ts[4]);
        tsdb_filter snap = f;

        /* Batch 2 fails against a bad sid (or closed conn): filter MUST roll back to snap. */
        tsdb_sid bad_sid = 0x7fffffffULL;
        CHECK(tsdbc_insert_series_filtered(c, bad_sid, &f, ts + 5, &v2, 5, false) != 0);
        CHECK(f.has_pend == snap.has_pend && f.p_ts == snap.p_ts && f.stat.seen == snap.stat.seen &&
              f.stat.emitted == snap.stat.emitted);

        /* Retry batch 2 on the real series succeeds. */
        OK(tsdbc_insert_series_filtered(c, sid, &f, ts + 5, &v2, 5, false));
        CHECK(f.has_pend && f.p_ts == ts[9]);

        /* Failed empty flush MUST keep has_pend set so retry flushes the final point. */
        CHECK(tsdbc_insert_series_filtered(c, bad_sid, &f, NULL, &vempty, 0, true) != 0);
        CHECK(f.has_pend && f.p_ts == ts[9]);

        OK(tsdbc_insert_series_filtered(c, sid, &f, NULL, &vempty, 0, true));
        CHECK(!f.has_pend);
        OK(tsdbc_flush(c));

        count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 500000, NULL, count_cb, &cc));
        CHECK(cc.count == 3); /* start, elbow, flushed end */
    }

    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_e2e_tsdbd\n");
}

int main(int argc, char **argv)
{
    th_watchdog("test_filter", 120);
    test_canonical_vectors();
    test_properties();

    const char *base = argc > 1 ? argv[1] : "/tmp";
    char root[PATH_MAX];
    snprintf(root, sizeof root, "%s/tsdb_test_filter_%d", base, (int)getpid());
    char rm[PATH_MAX + 32];
    snprintf(rm, sizeof rm, "rm -rf '%s'", root);
    if (system(rm) != 0) {
        /* ignore */
    }
    mkdir(root, 0755);
    test_e2e_tsdbd(root);
    if (system(rm) != 0) {
        /* ignore */
    }

    if (failures) {
        fprintf(stderr, "test_filter: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_filter: all passed\n");
    return 0;
}
