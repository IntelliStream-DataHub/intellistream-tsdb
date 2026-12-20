/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Track L0 measurement harness for lossy compression (docs/design-lossy.md §5.9, §9, §14).
 *
 *   lossy-bench --self-test
 *   lossy-bench --datasets [--n ROWS] [--reps 5] [--effort fast|merge]
 *   lossy-bench --hydraulic DIR [--reps 5] [--effort fast|merge]
 *   lossy-bench --dividing-probe
 *   lossy-bench --summary-entries
 *   lossy-bench --wal [--dir TMPDIR]
 *
 * No engine files are changed: every measurement runs through tsdb's real production
 * codecs (block_encode_ts, block_encode_vals, gix_encode, granule_twa, tsdb_insert).
 */
#include "../src/internal.h"
#include "common.h"
#include "datasets.h"
#include "quant_ref.h"

#include <dirent.h>
#include <fenv.h>
#include <math.h>
#include <sys/stat.h>
#include <unistd.h>

#define GR 8192

/* ---- helpers: encode ts + values in 8192-row granules with tsdb's real codecs ---- */

typedef struct enc_res {
    double ts_bits;   /* timestamp bits per original row */
    double val_bits;  /* value bits per original row */
    double tot_bits;  /* ts + val bits per original row */
    double enc_mvs;   /* encode speed (M orig vals/s) */
    double dec_mvs;   /* decode speed (M orig vals/s) */
    int top_kind;     /* dominant outer value block kind */
    int top_inner;    /* dominant inner kind (for BLK_F32_WIDE) */
    int top_scale;    /* dominant decimal scale index (-1 if none) */
    uint64_t dec_exc; /* total exceptions inside decimal blocks */
    size_t decimal_granules;
    size_t scale_counts[64];
    size_t granules;
    size_t kept_rows;
} enc_res;

static enc_res encode_series(int type, const int64_t *ts, const void *v, size_t n_kept, size_t n_orig, int effort,
                             bool verify_decode)
{
    enc_res r = {0};
    r.top_scale = -1;
    r.kept_rows = n_kept;
    if (n_kept == 0 || n_orig == 0)
        return r;

    size_t w = type_width(type);
    codec_ctx *cc = codec_new();
    cc->effort = effort;
    size_t tcap = block_bound(GR);
    size_t vcap = block_bound(GR);
    uint8_t *tblk = malloc(tcap + BLK_SLACK);
    uint8_t *vblk = malloc(vcap + BLK_SLACK);
    uint8_t *itmp = malloc(vcap + BLK_SLACK);
    int64_t *tout = verify_decode ? malloc(GR * sizeof(int64_t)) : NULL;
    uint8_t *vout = verify_decode ? malloc(GR * 8 + BLK_SLACK) : NULL;

    size_t ts_bytes = 0, val_bytes = 0;
    size_t kinds[BLK_KIND_MASK + 1] = {0}, inners[BLK_KIND_MASK + 1] = {0};
    double te = 0.0, td = 0.0;

    for (size_t g = 0; g < n_kept; g += GR) {
        size_t m = MIN((size_t)GR, n_kept - g);
        double t0 = now_s();
        size_t tlen = ts ? block_encode_ts(cc, 1, ts + g, m, tblk) : 0;
        size_t vlen = block_encode_vals(cc, 1, TSDB_VALUES_AUTO, type, (const uint8_t *)v + g * w, m, vblk);
        te += now_s() - t0;
        ts_bytes += tlen;
        val_bytes += vlen;
        r.granules++;

        qr_blk_info bi = qr_inspect_block(cc->dctx, vblk, vlen, itmp, vcap);
        kinds[bi.kind]++;
        inners[bi.inner_kind]++;
        if (bi.is_decimal) {
            r.decimal_granules++;
            r.dec_exc += bi.nexc;
            bool same_table = (type == TSDB_FLOAT32) == bi.scale_is_f32;
            if (same_table && bi.scale_idx >= 0 && bi.scale_idx < 64)
                r.scale_counts[bi.scale_idx]++;
        }

        if (verify_decode) {
            double d0 = now_s();
            if (ts && (block_decode_ts(cc, tblk, tlen, m, tout) != 0 || memcmp(tout, ts + g, m * 8) != 0)) {
                fprintf(stderr, "TS ROUND TRIP FAILED at granule %zu\n", g / GR);
                exit(1);
            }
            if (block_decode_vals(cc, type, vblk, vlen, m, vout) != 0 ||
                memcmp(vout, (const uint8_t *)v + g * w, m * w) != 0) {
                fprintf(stderr, "VAL ROUND TRIP FAILED at granule %zu\n", g / GR);
                exit(1);
            }
            td += now_s() - d0;
        }
    }

    int top_k = 0, top_i = 0, top_s = -1;
    size_t best_s = 0;
    for (int k = 0; k <= BLK_KIND_MASK; k++) {
        if (kinds[k] > kinds[top_k])
            top_k = k;
        if (inners[k] > inners[top_i])
            top_i = k;
    }
    for (int s = 0; s < 64; s++) {
        if (r.scale_counts[s] > best_s) {
            best_s = r.scale_counts[s];
            top_s = s;
        }
    }

    r.ts_bits = 8.0 * (double)ts_bytes / (double)n_orig;
    r.val_bits = 8.0 * (double)val_bytes / (double)n_orig;
    r.tot_bits = 8.0 * (double)(ts_bytes + val_bytes) / (double)n_orig;
    r.enc_mvs = te > 0.0 ? (double)n_orig / te / 1e6 : 0.0;
    r.dec_mvs = td > 0.0 ? (double)n_orig / td / 1e6 : 0.0;
    r.top_kind = top_k;
    r.top_inner = top_i;
    r.top_scale = top_s;

    free(tblk);
    free(vblk);
    free(itmp);
    free(tout);
    free(vout);
    codec_free(cc);
    return r;
}

static uint64_t lcg_next(uint64_t *s)
{
    *s += 0x9e3779b97f4a7c15ull;
    return ds_mix(*s);
}

static int cmp_f32(const void *a, const void *b)
{
    float x = *(const float *)a, y = *(const float *)b;
    return (x > y) - (x < y);
}

static int cmp_f64(const void *a, const void *b)
{
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

static void fill_summary_granule(granule *g, uint32_t series, int type, const int64_t *ts, const void *v, size_t n);

/* ---- 1. Self-test: Q2, Q4, Q5, Q6, Q7, deadband & swinging-door error bounds ---- */

static int run_self_test(void)
{
    printf("=== L0 self-test ===\n");
    int modes[4] = {FE_TONEAREST, FE_DOWNWARD, FE_UPWARD, FE_TOWARDZERO};
    size_t checks = 0;

    /* Float32: all 51 step scales + 22 mantissa widths */
    qr_spec f32_specs[80];
    size_t nf32 = 0;
    for (int e = -6; e <= 10; e++)
        f32_specs[nf32++] = (qr_spec){QR_STEP10, e};
    for (int e = -10; e <= 24; e++)
        if (e != 0)
            f32_specs[nf32++] = (qr_spec){QR_STEP2, e};
    for (int m = 1; m <= 22; m++)
        f32_specs[nf32++] = (qr_spec){QR_MANTISSA, m};

    size_t nv = GR;
    float *raw32 = malloc(nv * sizeof(float));
    float *q32 = malloc(nv * sizeof(float));
    float *q32_alt = malloc(nv * sizeof(float));
    float *sorted32 = malloc(nv * sizeof(float));
    float *qsorted32 = malloc(nv * sizeof(float));

    for (size_t si = 0; si < nf32; si++) {
        qr_spec sp = f32_specs[si];
        double step = qr_step_value(sp, TSDB_FLOAT32);
        int sc_idx = (sp.mode == QR_STEP10 || sp.mode == QR_STEP2) ? qr_f32_scale_idx(sp) : -1;
        int64_t max_k = sc_idx >= 0 ? qr_f32_max_k(sc_idx) : 0;

        /* Edge values first */
        size_t k = 0;
        uint32_t null_f32 = TSDB_NULL_F32_BITS;
        float null_v;
        memcpy(&null_v, &null_f32, 4);
        float edges[] = {
            0.0f, -0.0f, FLT_TRUE_MIN, -FLT_TRUE_MIN, FLT_MIN, -FLT_MIN,
            FLT_MAX, -FLT_MAX, INFINITY, -INFINITY, NAN, null_v,
            nextafterf(0.0f, 1.0f), nextafterf(0.0f, -1.0f),
            nextafterf(FLT_MAX, 0.0f), nextafterf(-FLT_MAX, 0.0f),
        };
        for (size_t j = 0; j < sizeof edges / sizeof *edges; j++)
            raw32[k++] = edges[j];
        if (sc_idx >= 0) {
            double half_s = 0.5 * step;
            float base_pts[] = {
                (float)half_s, (float)(-half_s), (float)(1.5 * step), (float)(-1.5 * step),
                (float)((double)max_k * step), (float)(-(double)max_k * step),
                (float)(((double)max_k + 0.5) * step), (float)(((double)max_k + 1.0) * step),
            };
            for (size_t j = 0; j < sizeof base_pts / sizeof *base_pts; j++) {
                float p = base_pts[j];
                raw32[k++] = p;
                for (int u = 1; u <= 3; u++) {
                    float up = p, dn = p;
                    for (int t = 0; t < u; t++) {
                        up = nextafterf(up, INFINITY);
                        dn = nextafterf(dn, -INFINITY);
                    }
                    raw32[k++] = up;
                    raw32[k++] = dn;
                }
            }
        }
        /* Zero-crossing sinusoid + ramp inside |k| limit for codec match */
        uint64_t rng = 0x123456789abcdef0ull + si;
        double amp = sc_idx >= 0 ? fmin((double)max_k * step * 0.25, 1e6) : 1000.0;
        if (amp < 1e-6)
            amp = 1e-6;
        for (; k < nv; k++) {
            double u = (double)(lcg_next(&rng) >> 11) / 9007199254740992.0;
            raw32[k] = (float)(amp * sin((double)k * 0.013) + (u - 0.5) * amp * 0.02);
        }

        qr_quant_f32(raw32, q32, nv, sp);
        qr_check_stats st = qr_verify_f32(raw32, q32, nv, sp);
        if (st.bound_violations || st.idemp_violations || st.negzero_violations || st.special_violations ||
            st.scale_exceptions) {
            char sb[64];
            fprintf(stderr, "FAIL f32 %s: bound=%zu idemp=%zu negzero=%zu special=%zu scale_exc=%zu\n",
                    qr_fmt(sp, sb), st.bound_violations, st.idemp_violations, st.negzero_violations,
                    st.special_violations, st.scale_exceptions);
            return 1;
        }

        /* Q2: rounding-mode invariance */
        for (int mi = 1; mi < 4; mi++) {
            fesetround(modes[mi]);
            qr_quant_f32(raw32, q32_alt, nv, sp);
            fesetround(FE_TONEAREST);
            if (memcmp(q32, q32_alt, nv * 4) != 0) {
                char sb[64];
                fprintf(stderr, "FAIL f32 %s: rounding mode %d leaked\n", qr_fmt(sp, sb), mi);
                return 1;
            }
        }

        /* Q4: monotonicity on finite values */
        size_t nf = 0;
        for (size_t i = 0; i < nv; i++)
            if (isfinite(raw32[i]))
                sorted32[nf++] = raw32[i];
        qsort(sorted32, nf, sizeof(float), cmp_f32);
        qr_quant_f32(sorted32, qsorted32, nf, sp);
        for (size_t i = 1; i < nf; i++) {
            if (qsorted32[i] < qsorted32[i - 1]) {
                char sb[64];
                fprintf(stderr, "FAIL f32 %s: monotonicity violated at %zu (%.9g -> %.9g vs %.9g -> %.9g)\n",
                        qr_fmt(sp, sb), i, sorted32[i - 1], qsorted32[i - 1], sorted32[i], qsorted32[i]);
                return 1;
            }
        }

        /* Q7: pure zero-crossing block inside |k| limit encodes with 0 decimal exceptions at fractional steps */
        if (sc_idx >= 0) {
            for (size_t i = 0; i < nv; i++) {
                double x = ((double)i - (double)nv * 0.5) / (double)nv;
                double a = fmin((double)max_k * step * 0.1, 1e4 * step);
                raw32[i] = (float)(a * sin(x * 20.0));
                if (i == 0)
                    raw32[i] = -0.0f;
            }
            qr_quant_f32(raw32, q32, nv, sp);
            qr_check_stats bst = qr_verify_f32(raw32, q32, nv, sp);
            if (bst.scale_exceptions != 0 || bst.negzero_violations != 0 || bst.over_limit != 0) {
                char sb[64];
                fprintf(stderr, "FAIL f32 %s zero-crossing block: scale_exc=%zu negzero=%zu over=%zu\n",
                        qr_fmt(sp, sb), bst.scale_exceptions, bst.negzero_violations, bst.over_limit);
                return 1;
            }
            enc_res er = encode_series(TSDB_FLOAT32, NULL, q32, nv, nv, CODEC_FAST, true);
            if (sp.exp >= 0 && (er.decimal_granules != er.granules || er.dec_exc != 0)) {
                char sb[64];
                fprintf(stderr, "FAIL f32 %s: dec_gr=%zu/%zu dec_exc=%" PRIu64 " (codec=%s)\n",
                        qr_fmt(sp, sb), er.decimal_granules, er.granules, er.dec_exc, qr_kind_name(er.top_kind));
                return 1;
            }
        }
        checks++;
    }

    /* Float64: all 62 step scales + 51 mantissa widths */
    qr_spec f64_specs[128];
    size_t nf64 = 0;
    for (int e = -6; e <= 15; e++)
        f64_specs[nf64++] = (qr_spec){QR_STEP10, e};
    for (int e = -10; e <= 30; e++)
        if (e != 0)
            f64_specs[nf64++] = (qr_spec){QR_STEP2, e};
    for (int m = 1; m <= 51; m++)
        f64_specs[nf64++] = (qr_spec){QR_MANTISSA, m};

    double *raw64 = malloc(nv * sizeof(double));
    double *q64 = malloc(nv * sizeof(double));
    double *q64_alt = malloc(nv * sizeof(double));
    double *sorted64 = malloc(nv * sizeof(double));
    double *qsorted64 = malloc(nv * sizeof(double));

    for (size_t si = 0; si < nf64; si++) {
        qr_spec sp = f64_specs[si];
        double step = qr_step_value(sp, TSDB_FLOAT64);
        int sc_idx = (sp.mode == QR_STEP10 || sp.mode == QR_STEP2) ? qr_f64_scale_idx(sp) : -1;
        int64_t max_k = sc_idx >= 0 ? qr_f64_max_k(sc_idx) : 0;

        size_t k = 0;
        uint64_t null_f64 = TSDB_NULL_F64_BITS;
        double null_v;
        memcpy(&null_v, &null_f64, 8);
        double edges[] = {
            0.0, -0.0, DBL_TRUE_MIN, -DBL_TRUE_MIN, DBL_MIN, -DBL_MIN,
            DBL_MAX, -DBL_MAX, INFINITY, -INFINITY, NAN, null_v,
            nextafter(0.0, 1.0), nextafter(0.0, -1.0),
            nextafter(DBL_MAX, 0.0), nextafter(-DBL_MAX, 0.0),
        };
        for (size_t j = 0; j < sizeof edges / sizeof *edges; j++)
            raw64[k++] = edges[j];
        if (sc_idx >= 0) {
            double half_s = 0.5 * step;
            double base_pts[] = {
                half_s, -half_s, 1.5 * step, -1.5 * step,
                (double)max_k * step, -(double)max_k * step,
                ((double)max_k + 0.5) * step, ((double)max_k + 1.0) * step,
            };
            for (size_t j = 0; j < sizeof base_pts / sizeof *base_pts; j++) {
                double p = base_pts[j];
                raw64[k++] = p;
                for (int u = 1; u <= 3; u++) {
                    double up = p, dn = p;
                    for (int t = 0; t < u; t++) {
                        up = nextafter(up, INFINITY);
                        dn = nextafter(dn, -INFINITY);
                    }
                    raw64[k++] = up;
                    raw64[k++] = dn;
                }
            }
        }
        uint64_t rng = 0xfedcba9876543210ull + si;
        double amp = sc_idx >= 0 ? fmin((double)max_k * step * 0.25, 1e9) : 1000.0;
        if (amp < 1e-12)
            amp = 1e-12;
        for (; k < nv; k++) {
            double u = (double)(lcg_next(&rng) >> 11) / 9007199254740992.0;
            raw64[k] = amp * sin((double)k * 0.013) + (u - 0.5) * amp * 0.02;
        }

        qr_quant_f64(raw64, q64, nv, sp);
        qr_check_stats st = qr_verify_f64(raw64, q64, nv, sp);
        if (st.bound_violations || st.idemp_violations || st.negzero_violations || st.special_violations ||
            st.scale_exceptions) {
            char sb[64];
            fprintf(stderr, "FAIL f64 %s: bound=%zu idemp=%zu negzero=%zu special=%zu scale_exc=%zu\n",
                    qr_fmt(sp, sb), st.bound_violations, st.idemp_violations, st.negzero_violations,
                    st.special_violations, st.scale_exceptions);
            return 1;
        }

        for (int mi = 1; mi < 4; mi++) {
            fesetround(modes[mi]);
            qr_quant_f64(raw64, q64_alt, nv, sp);
            fesetround(FE_TONEAREST);
            if (memcmp(q64, q64_alt, nv * 8) != 0) {
                char sb[64];
                fprintf(stderr, "FAIL f64 %s: rounding mode %d leaked\n", qr_fmt(sp, sb), mi);
                return 1;
            }
        }

        size_t nf = 0;
        for (size_t i = 0; i < nv; i++)
            if (isfinite(raw64[i]))
                sorted64[nf++] = raw64[i];
        qsort(sorted64, nf, sizeof(double), cmp_f64);
        qr_quant_f64(sorted64, qsorted64, nf, sp);
        for (size_t i = 1; i < nf; i++) {
            if (qsorted64[i] < qsorted64[i - 1]) {
                char sb[64];
                fprintf(stderr, "FAIL f64 %s: monotonicity violated at %zu\n", qr_fmt(sp, sb), i);
                return 1;
            }
        }

        if (sc_idx >= 0) {
            for (size_t i = 0; i < nv; i++) {
                double x = ((double)i - (double)nv * 0.5) / (double)nv;
                double a = fmin((double)max_k * step * 0.1, 1e4 * step);
                raw64[i] = a * sin(x * 20.0);
                if (i == 0)
                    raw64[i] = -0.0;
            }
            qr_quant_f64(raw64, q64, nv, sp);
            qr_check_stats bst = qr_verify_f64(raw64, q64, nv, sp);
            if (bst.scale_exceptions != 0 || bst.negzero_violations != 0 || bst.over_limit != 0) {
                char sb[64];
                fprintf(stderr, "FAIL f64 %s zero-crossing block: scale_exc=%zu negzero=%zu over=%zu\n",
                        qr_fmt(sp, sb), bst.scale_exceptions, bst.negzero_violations, bst.over_limit);
                return 1;
            }
            enc_res er = encode_series(TSDB_FLOAT64, NULL, q64, nv, nv, CODEC_FAST, true);
            if (sp.exp >= 0 && (er.decimal_granules != er.granules || er.dec_exc != 0)) {
                char sb[64];
                fprintf(stderr, "FAIL f64 %s: dec_gr=%zu/%zu dec_exc=%" PRIu64 " (codec=%s)\n",
                        qr_fmt(sp, sb), er.decimal_granules, er.granules, er.dec_exc, qr_kind_name(er.top_kind));
                return 1;
            }
        }
        checks++;
    }

    /* Deadband and swinging-door property check: every dropped reading lies within e */
    int64_t *ts = malloc(nv * sizeof(int64_t));
    int64_t *kts = malloc(nv * sizeof(int64_t));
    double *kv = malloc(nv * sizeof(double));
    ds_state dss;
    ds_init(&dss, DS_FLOW_RATE, 3, 1704067200000);
    for (size_t i = 0; i < nv; i++)
        ds_next_f64(&dss, &ts[i], &raw64[i]);
    double eb = 0.05;
    size_t kdb = qr_filter_deadband_f64(ts, raw64, nv, eb, 0, kts, kv);
    size_t ki = 0;
    for (size_t i = 0; i < nv; i++) {
        while (ki + 1 < kdb && kts[ki + 1] <= ts[i])
            ki++;
        if (fabs(raw64[i] - kv[ki]) > eb * (1.0 + 1e-12)) {
            fprintf(stderr, "FAIL deadband bound at %zu: |%.6g - %.6g| > %.6g\n", i, raw64[i], kv[ki], eb);
            return 1;
        }
    }
    size_t ksd = qr_filter_swingdoor_f64(ts, raw64, nv, eb, 0, kts, kv);
    ki = 0;
    for (size_t i = 0; i < nv; i++) {
        while (ki + 1 < ksd && kts[ki + 1] < ts[i])
            ki++;
        double recon;
        if (ts[i] == kts[ki]) {
            recon = kv[ki];
        } else if (ki + 1 < ksd && ts[i] == kts[ki + 1]) {
            recon = kv[ki + 1];
        } else {
            double frac = (double)(ts[i] - kts[ki]) / (double)(kts[ki + 1] - kts[ki]);
            recon = kv[ki] + frac * (kv[ki + 1] - kv[ki]);
        }
        if (fabs(raw64[i] - recon) > eb * (1.0 + 1e-9)) {
            fprintf(stderr, "FAIL swingdoor bound at %zu: |%.6g - %.6g| > %.6g\n", i, raw64[i], recon, eb);
            return 1;
        }
    }

    /* Summary-granule index encode/parse self-test (format 13 GT_SUMMARY) */
    {
        granule sgs[2];
        size_t sn = 128;
        int64_t sts[128];
        float sv32[128];
        double sv64[128];
        for (size_t i = 0; i < sn; i++) {
            sts[i] = 1704067200000LL + (int64_t)i * 1000;
            sv32[i] = (float)(20.0 + 0.1 * (double)i);
            sv64[i] = 20.0 + 0.1 * (double)i;
        }
        fill_summary_granule(&sgs[0], 0, TSDB_FLOAT32, sts, sv32, sn);
        fill_summary_granule(&sgs[1], 1, TSDB_FLOAT64, sts, sv64, sn);
        uint8_t *sbuf = NULL;
        size_t slen = 0;
        gix sparsed;
        if (gix_encode_parsed(sgs, 2, &sbuf, &slen, &sparsed) != 0) {
            fprintf(stderr, "FAIL summary-granule gix_encode_parsed\n");
            return 1;
        }
        free(sbuf);
    }

    printf("PASS: %zu quantizer specs (f32: %zu, f64: %zu) + rounding modes + monotonicity + zero-crossing codecs + "
           "deadband (%zu/%zu) + swingdoor (%zu/%zu) + summary-entries\n",
           checks, nf32, nf64, kdb, nv, ksd, nv);

    free(raw32);
    free(q32);
    free(q32_alt);
    free(sorted32);
    free(qsorted32);
    free(raw64);
    free(q64);
    free(q64_alt);
    free(sorted64);
    free(qsorted64);
    free(ts);
    free(kts);
    free(kv);
    return 0;
}

/* ---- 2. Synthetic datasets sweep (datasets.h, repeated --reps times) ---- */

static int run_datasets(size_t n, int reps, int effort)
{
    printf("\n=== Synthetic datasets (tools/datasets.h): N=%zu, reps=%d, effort=%s ===\n", n, reps,
           effort == CODEC_MERGE ? "merge" : "fast");

    int64_t *ts = malloc(n * sizeof(int64_t));
    float *f32 = malloc(n * sizeof(float));
    float *qf32 = malloc(n * sizeof(float));
    double *f64 = malloc(n * sizeof(double));
    double *qf64 = malloc(n * sizeof(double));
    int64_t *kts = malloc(n * sizeof(int64_t));
    double *kv64 = malloc(n * sizeof(double));
    float *kv32 = malloc(n * sizeof(float));
    if (!ts || !f32 || !qf32 || !f64 || !qf64 || !kts || !kv64 || !kv32) {
        fprintf(stderr, "lossy-bench: out of memory for N=%zu\n", n);
        exit(1);
    }

    const qr_spec step_specs[] = {
        {QR_NONE, 0}, {QR_STEP10, 0}, {QR_STEP10, 1}, {QR_STEP10, 2}, {QR_STEP10, 3}, {QR_STEP10, 4},
    };
    const char *step_hdr[] = {"lossless", "step=1", "step=1e-1", "step=1e-2", "step=1e-3", "step=1e-4"};
    const size_t nsteps = sizeof step_specs / sizeof *step_specs;

    const int mant_ws[] = {8, 10, 12, 14, 16, 18, 20};
    const size_t nmant = sizeof mant_ws / sizeof *mant_ws;

    for (int tpass = 0; tpass < 2; tpass++) {
        int type = tpass == 0 ? TSDB_FLOAT32 : TSDB_FLOAT64;
        const char *tname = tpass == 0 ? "float32" : "float64";

        /* Table A: Absolute steps 1, 1e-1 .. 1e-4 (value bits/value, mean over reps) */
        printf("\n#### Synthetic %s — absolute steps (value bits/value, mean of %d seeds)\n\n", tname, reps);
        printf("| dataset |");
        for (size_t s = 0; s < nsteps; s++)
            printf(" %s |", step_hdr[s]);
        printf(" sensible step (val b/v, codec, scale_exc) |\n");
        printf("|---|");
        for (size_t s = 0; s < nsteps; s++)
            printf("---:|");
        printf("---|\n");

        for (int k = 0; k < DS_KINDS; k++) {
            double sum_b[8] = {0};
            double def_b = 0.0, def_err = 0.0;
            size_t def_sexc = 0;
            int def_kind = 0;
            qr_spec def_sp = qr_default_for_ds(k);

            for (int r = 0; r < reps; r++) {
                ds_state st;
                ds_init(&st, (ds_kind)k, (uint32_t)(3 + r), 1704067200000);
                for (size_t i = 0; i < n; i++) {
                    ds_next_f64(&st, &ts[i], &f64[i]);
                    f32[i] = (float)f64[i];
                }
                for (size_t s = 0; s < nsteps; s++) {
                    if (type == TSDB_FLOAT32) {
                        qr_quant_f32(f32, qf32, n, step_specs[s]);
                        qr_check_stats cs = qr_verify_f32(f32, qf32, n, step_specs[s]);
                        if (cs.bound_violations || cs.scale_exceptions) {
                            fprintf(stderr, "check failed %s f32 step %zu\n", ds_info[k].name, s);
                            return 1;
                        }
                        sum_b[s] += encode_series(type, NULL, qf32, n, n, effort, r == 0).val_bits;
                    } else {
                        qr_quant_f64(f64, qf64, n, step_specs[s]);
                        qr_check_stats cs = qr_verify_f64(f64, qf64, n, step_specs[s]);
                        if (cs.bound_violations || cs.scale_exceptions) {
                            fprintf(stderr, "check failed %s f64 step %zu\n", ds_info[k].name, s);
                            return 1;
                        }
                        sum_b[s] += encode_series(type, NULL, qf64, n, n, effort, r == 0).val_bits;
                    }
                }
                /* Sensible default step */
                if (type == TSDB_FLOAT32) {
                    qr_quant_f32(f32, qf32, n, def_sp);
                    qr_check_stats cs = qr_verify_f32(f32, qf32, n, def_sp);
                    def_sexc += cs.scale_exceptions;
                    if (cs.max_abs_err > def_err)
                        def_err = cs.max_abs_err;
                    enc_res er = encode_series(type, NULL, qf32, n, n, effort, r == 0);
                    def_b += er.val_bits;
                    def_kind = er.top_kind;
                } else {
                    qr_quant_f64(f64, qf64, n, def_sp);
                    qr_check_stats cs = qr_verify_f64(f64, qf64, n, def_sp);
                    def_sexc += cs.scale_exceptions;
                    if (cs.max_abs_err > def_err)
                        def_err = cs.max_abs_err;
                    enc_res er = encode_series(type, NULL, qf64, n, n, effort, r == 0);
                    def_b += er.val_bits;
                    def_kind = er.top_kind;
                }
            }
            char sb[64];
            printf("| %s |", ds_info[k].name);
            for (size_t s = 0; s < nsteps; s++)
                printf(" %.2f |", sum_b[s] / reps);
            printf(" %s: **%.2f** (%s, exc=%zu, max_err=%.4g) |\n", qr_fmt(def_sp, sb), def_b / reps,
                   qr_kind_name(def_kind), def_sexc, def_err);
        }

        /* Table B: Mantissa widths 8..20 (value bits/value, mean over reps) */
        printf("\n#### Synthetic %s — mantissa bits kept (value bits/value, mean of %d seeds)\n\n", tname, reps);
        printf("| dataset | lossless |");
        for (size_t m = 0; m < nmant; m++)
            printf(" m=%d |", mant_ws[m]);
        printf(" codec @m=12 |\n|---|---:|");
        for (size_t m = 0; m < nmant; m++)
            printf("---:|");
        printf("---|\n");

        for (int k = 0; k < DS_KINDS; k++) {
            double base_b = 0.0, mb[16] = {0};
            int k12 = 0;
            for (int r = 0; r < reps; r++) {
                ds_state st;
                ds_init(&st, (ds_kind)k, (uint32_t)(3 + r), 1704067200000);
                for (size_t i = 0; i < n; i++) {
                    ds_next_f64(&st, &ts[i], &f64[i]);
                    f32[i] = (float)f64[i];
                }
                base_b += encode_series(type, NULL, type == TSDB_FLOAT32 ? (void *)f32 : (void *)f64, n, n, effort,
                                        false)
                              .val_bits;
                for (size_t m = 0; m < nmant; m++) {
                    qr_spec ms = {QR_MANTISSA, mant_ws[m]};
                    enc_res er;
                    if (type == TSDB_FLOAT32) {
                        qr_quant_f32(f32, qf32, n, ms);
                        qr_check_stats cs = qr_verify_f32(f32, qf32, n, ms);
                        if (cs.bound_violations) {
                            fprintf(stderr, "mantissa check failed %s f32 m=%d\n", ds_info[k].name, mant_ws[m]);
                            return 1;
                        }
                        er = encode_series(type, NULL, qf32, n, n, effort, r == 0);
                    } else {
                        qr_quant_f64(f64, qf64, n, ms);
                        qr_check_stats cs = qr_verify_f64(f64, qf64, n, ms);
                        if (cs.bound_violations) {
                            fprintf(stderr, "mantissa check failed %s f64 m=%d\n", ds_info[k].name, mant_ws[m]);
                            return 1;
                        }
                        er = encode_series(type, NULL, qf64, n, n, effort, r == 0);
                    }
                    mb[m] += er.val_bits;
                    if (mant_ws[m] == 12)
                        k12 = er.top_kind;
                }
            }
            printf("| %s | %.2f |", ds_info[k].name, base_b / reps);
            for (size_t m = 0; m < nmant; m++)
                printf(" %.2f |", mb[m] / reps);
            printf(" %s |\n", qr_kind_name(k12));
        }

        /* Table C: Side-by-side total (ts + val) bits/original-row: Lossless vs Quantize vs SOC vs Deadband vs SwingDoor */
        printf("\n#### Synthetic %s — side-by-side total bits/orig-row (ts + val) at sensible bound e = step/2 (mean of %d seeds)\n\n",
               tname, reps);
        printf("| dataset | clock | step (e) | lossless tot (ts+val) | quantize tot (ts+val) | store-on-change (kept%%, tot) | "
               "deadband e (kept%%, tot) | swingdoor e (kept%%, tot) |\n");
        printf("|---|---|---|---:|---:|---:|---:|---:|\n");

        for (int k = 0; k < DS_KINDS; k++) {
            qr_spec sp = qr_default_for_ds(k);
            double step = qr_step_value(sp, type);
            double eb = 0.5 * step;
            double b_ts = 0, b_val = 0, q_ts = 0, q_val = 0;
            double soc_k = 0, soc_tot = 0, db_k = 0, db_tot = 0, sd_k = 0, sd_tot = 0;

            for (int r = 0; r < reps; r++) {
                ds_state st;
                ds_init(&st, (ds_kind)k, (uint32_t)(3 + r), 1704067200000);
                for (size_t i = 0; i < n; i++) {
                    ds_next_f64(&st, &ts[i], &f64[i]);
                    f32[i] = (float)f64[i];
                }
                const void *raw_ptr = type == TSDB_FLOAT32 ? (void *)f32 : (void *)f64;
                enc_res eb0 = encode_series(type, ts, raw_ptr, n, n, effort, false);
                b_ts += eb0.ts_bits;
                b_val += eb0.val_bits;

                if (type == TSDB_FLOAT32) {
                    qr_quant_f32(f32, qf32, n, sp);
                    enc_res eq = encode_series(type, ts, qf32, n, n, effort, false);
                    q_ts += eq.ts_bits;
                    q_val += eq.val_bits;
                    for (size_t i = 0; i < n; i++)
                        f64[i] = (double)f32[i]; /* filter the same float32 values */
                } else {
                    qr_quant_f64(f64, qf64, n, sp);
                    enc_res eq = encode_series(type, ts, qf64, n, n, effort, false);
                    q_ts += eq.ts_bits;
                    q_val += eq.val_bits;
                }

                /* Store-on-change (e = 0) */
                size_t nk = qr_filter_deadband_f64(ts, f64, n, 0.0, 0, kts, kv64);
                const void *kptr = kv64;
                if (type == TSDB_FLOAT32) {
                    for (size_t i = 0; i < nk; i++)
                        kv32[i] = (float)kv64[i];
                    kptr = kv32;
                }
                soc_k += 100.0 * (double)nk / (double)n;
                soc_tot += encode_series(type, kts, kptr, nk, n, effort, false).tot_bits;

                /* Deadband (e = step/2) */
                nk = qr_filter_deadband_f64(ts, f64, n, eb, 0, kts, kv64);
                if (type == TSDB_FLOAT32) {
                    for (size_t i = 0; i < nk; i++)
                        kv32[i] = (float)kv64[i];
                }
                db_k += 100.0 * (double)nk / (double)n;
                db_tot += encode_series(type, kts, kptr, nk, n, effort, false).tot_bits;

                /* Swinging door (e = step/2) */
                nk = qr_filter_swingdoor_f64(ts, f64, n, eb, 0, kts, kv64);
                if (type == TSDB_FLOAT32) {
                    for (size_t i = 0; i < nk; i++)
                        kv32[i] = (float)kv64[i];
                }
                sd_k += 100.0 * (double)nk / (double)n;
                sd_tot += encode_series(type, kts, kptr, nk, n, effort, false).tot_bits;
            }
            char sb[64];
            double btot = (b_ts + b_val) / reps;
            double qtot = (q_ts + q_val) / reps;
            printf("| %s | %s | %s (±%.4g) | %.2f (%.2f+%.2f) | **%.2f** (%.2f+%.2f, %.2fx) | %.1f%%, %.2f (%.2fx) | "
                   "%.1f%%, %.2f (%.2fx) | %.1f%%, %.2f (%.2fx) |\n",
                   ds_info[k].name, ds_info[k].jitter_ms ? "jitter" : "regular", qr_fmt(sp, sb), eb,
                   btot, b_ts / reps, b_val / reps,
                   qtot, q_ts / reps, q_val / reps, qtot / btot,
                   soc_k / reps, soc_tot / reps, (soc_tot / reps) / btot,
                   db_k / reps, db_tot / reps, (db_tot / reps) / btot,
                   sd_k / reps, sd_tot / reps, (sd_tot / reps) / btot);
        }
    }

    free(ts);
    free(f32);
    free(qf32);
    free(f64);
    free(qf64);
    free(kts);
    free(kv64);
    free(kv32);
    return 0;
}

/* ---- 3. Hydraulic real sensor data sweep (17 sensors + 6 psi variants) ---- */

typedef struct hyd_sensor {
    const char *name;
    int hz;        /* sample rate */
    int src_dec;   /* source decimal places (e.g. 2 for PS1 -> 0.01 bar) */
    bool has_psi;
} hyd_sensor;

static const hyd_sensor hyd_sensors[] = {
    {"PS1", 100, 2, true},  {"PS2", 100, 3, true},  {"PS3", 100, 3, true},  {"PS4", 100, 3, true},
    {"PS5", 100, 3, true},  {"PS6", 100, 3, true},  {"EPS1", 100, 1, false},
    {"FS1", 10, 3, false},  {"FS2", 10, 3, false},
    {"TS1", 1, 3, false},   {"TS2", 1, 3, false},   {"TS3", 1, 3, false},   {"TS4", 1, 3, false},
    {"VS1", 1, 3, false},   {"CE", 1, 3, false},    {"CP", 1, 3, false},    {"SE", 1, 3, false},
};

static void measure_hyd_one(const char *dir, const char *base, const char *label, int type, int hz, int src_dec,
                            int reps, int effort)
{
    char path[512];
    snprintf(path, sizeof path, "%s/%s.%s", dir, base, type == TSDB_FLOAT32 ? "f32" : "f64");
    FILE *f = fopen(path, "rb");
    if (!f) {
        fprintf(stderr, "lossy-bench: missing hydraulic input file: %s\n", path);
        exit(1);
    }
    fseek(f, 0, SEEK_END);
    size_t w = type_width(type);
    size_t n = (size_t)ftell(f) / w;
    rewind(f);
    void *raw = malloc(n * w);
    if (!raw || fread(raw, w, n, f) != n) {
        fprintf(stderr, "short read: %s\n", path);
        fclose(f);
        free(raw);
        exit(1);
    }
    fclose(f);

    int64_t step_ms = 1000 / hz;
    int64_t *ts = malloc(n * sizeof(int64_t));
    for (size_t i = 0; i < n; i++)
        ts[i] = 1704067200000LL + (int64_t)i * step_ms;

    qr_spec q1 = {QR_STEP10, src_dec - 1}; /* 1 decimal fewer than source */
    qr_spec q2 = {QR_STEP10, src_dec - 2}; /* 2 decimals fewer than source */
    qr_spec qm = {QR_MANTISSA, 12};

    void *qv1 = malloc(n * w), *qv2 = malloc(n * w), *qvm = malloc(n * w);
    qr_check_stats c1, c2, cm;
    if (type == TSDB_FLOAT32) {
        qr_quant_f32((const float *)raw, (float *)qv1, n, q1);
        c1 = qr_verify_f32((const float *)raw, (const float *)qv1, n, q1);
        qr_quant_f32((const float *)raw, (float *)qv2, n, q2);
        c2 = qr_verify_f32((const float *)raw, (const float *)qv2, n, q2);
        qr_quant_f32((const float *)raw, (float *)qvm, n, qm);
        cm = qr_verify_f32((const float *)raw, (const float *)qvm, n, qm);
    } else {
        qr_quant_f64((const double *)raw, (double *)qv1, n, q1);
        c1 = qr_verify_f64((const double *)raw, (const double *)qv1, n, q1);
        qr_quant_f64((const double *)raw, (double *)qv2, n, q2);
        c2 = qr_verify_f64((const double *)raw, (const double *)qv2, n, q2);
        qr_quant_f64((const double *)raw, (double *)qvm, n, qm);
        cm = qr_verify_f64((const double *)raw, (const double *)qvm, n, qm);
    }
    if (c1.bound_violations || c1.scale_exceptions || c2.bound_violations || c2.scale_exceptions ||
        cm.bound_violations) {
        fprintf(stderr, "HYDRAULIC QUANT CHECK FAILED: %s %s\n", label, type == TSDB_FLOAT32 ? "f32" : "f64");
        exit(1);
    }

    /* Repeat encoding `reps` times and average bits (deterministic) and speed */
    double b0 = 0, b1 = 0, b2 = 0, bm = 0, t0 = 0, t1 = 0;
    int k1 = 0;
    for (int r = 0; r < reps; r++) {
        enc_res e0 = encode_series(type, ts, raw, n, n, effort, r == 0);
        enc_res e1 = encode_series(type, ts, qv1, n, n, effort, r == 0);
        enc_res e2 = encode_series(type, NULL, qv2, n, n, effort, r == 0);
        enc_res em = encode_series(type, NULL, qvm, n, n, effort, r == 0);
        b0 += e0.val_bits;
        t0 += e0.tot_bits;
        b1 += e1.val_bits;
        t1 += e1.tot_bits;
        b2 += e2.val_bits;
        bm += em.val_bits;
        k1 = e1.top_kind;
    }
    b0 /= reps;
    t0 /= reps;
    b1 /= reps;
    t1 /= reps;
    b2 /= reps;
    bm /= reps;

    /* Deadband / Store-on-change / Swinging door at 1-decimal-fewer bound e = step(q1)/2 */
    double *raw64 = malloc(n * sizeof(double));
    if (type == TSDB_FLOAT32) {
        const float *fp = (const float *)raw;
        for (size_t i = 0; i < n; i++)
            raw64[i] = (double)fp[i];
    } else {
        memcpy(raw64, raw, n * sizeof(double));
    }
    int64_t *kts = malloc(n * sizeof(int64_t));
    double *kv64 = malloc(n * sizeof(double));
    float *kv32 = type == TSDB_FLOAT32 ? malloc(n * sizeof(float)) : NULL;

    double eb = 0.5 * qr_step_value(q1, type);
    size_t nk_soc = qr_filter_deadband_f64(ts, raw64, n, 0.0, 0, kts, kv64);
    const void *kp = kv64;
    if (kv32) {
        for (size_t i = 0; i < nk_soc; i++)
            kv32[i] = (float)kv64[i];
        kp = kv32;
    }
    double soc_tot = encode_series(type, kts, kp, nk_soc, n, effort, false).tot_bits;

    size_t nk_db = qr_filter_deadband_f64(ts, raw64, n, eb, 0, kts, kv64);
    if (kv32) {
        for (size_t i = 0; i < nk_db; i++)
            kv32[i] = (float)kv64[i];
    }
    double db_tot = encode_series(type, kts, kp, nk_db, n, effort, false).tot_bits;

    size_t nk_sd = qr_filter_swingdoor_f64(ts, raw64, n, eb, 0, kts, kv64);
    if (kv32) {
        for (size_t i = 0; i < nk_sd; i++)
            kv32[i] = (float)kv64[i];
    }
    double sd_tot = encode_series(type, kts, kp, nk_sd, n, effort, false).tot_bits;

    char s1[64], s2[64];
    printf("| %s | %s | %zu | %.2f (%.2f) | %s: **%.2f** (%.2f, %s) | %s: **%.2f** | %.2f | %.1f%%, %.2f | "
           "%.1f%%, %.2f | %.1f%%, %.2f |\n",
           label, type == TSDB_FLOAT32 ? "f32" : "f64", n, b0, t0,
           qr_fmt(q1, s1), b1, t1, qr_kind_name(k1),
           qr_fmt(q2, s2), b2, bm,
           100.0 * (double)nk_soc / (double)n, soc_tot,
           100.0 * (double)nk_db / (double)n, db_tot,
           100.0 * (double)nk_sd / (double)n, sd_tot);
    fflush(stdout);

    free(raw);
    free(ts);
    free(qv1);
    free(qv2);
    free(qvm);
    free(raw64);
    free(kts);
    free(kv64);
    free(kv32);
}

static int run_hydraulic(const char *dir, int reps, int effort)
{
    printf("\n=== Real hydraulic rig data (%s): reps=%d, effort=%s ===\n\n", dir, reps,
           effort == CODEC_MERGE ? "merge" : "fast");
    printf("| series | type | values | lossless val (tot) | -1 dec val (tot, codec) | -2 dec val | m=12 val | "
           "SOC (kept%%, tot) | deadband -1d (kept%%, tot) | swingdoor -1d (kept%%, tot) |\n");
    printf("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");

    size_t ns = sizeof hyd_sensors / sizeof *hyd_sensors;
    for (size_t i = 0; i < ns; i++) {
        const hyd_sensor *h = &hyd_sensors[i];
        measure_hyd_one(dir, h->name, h->name, TSDB_FLOAT32, h->hz, h->src_dec, reps, effort);
        measure_hyd_one(dir, h->name, h->name, TSDB_FLOAT64, h->hz, h->src_dec, reps, effort);
        if (h->has_psi) {
            char bpsi[32], lpsi[32];
            snprintf(bpsi, sizeof bpsi, "%s_psi", h->name);
            snprintf(lpsi, sizeof lpsi, "%s psi", h->name);
            /* psi = bar * 14.50377 (~15x): 0.01 bar ~ 0.145 psi; -1 dec is 0.1 psi, -2 dec is 1 psi */
            measure_hyd_one(dir, bpsi, lpsi, TSDB_FLOAT32, h->hz, h->src_dec, reps, effort);
            measure_hyd_one(dir, bpsi, lpsi, TSDB_FLOAT64, h->hz, h->src_dec, reps, effort);
        }
    }
    return 0;
}

/* ---- 4. Dividing-step probe gate check (Open question O2) ----
 * Calls the decimal encoders directly (decimal_bp_encode / f64_decimal_encode) per granule to isolate
 * the scale picker from auto_pick's codec competition, and distinguishes:
 *   - HIT:       picker selected the dividing scale (all 8/8 granules)
 *   - GATE_MISS: deltas fit in 32-bit zigzag at the dividing scale (|dk| < 2^31), yet the picker rejected
 *                or stayed at e=0 because unscaled deltas at e=0 tripped the probe gate (best < 4.5 / 48)
 *   - WIDE_DK:   even at the dividing scale, |dk| >= 2^31 so the decimal codec cannot pack deltas < 48 bits
 * Also reports what AUTO chose when it picked a smaller non-decimal transform. */

static int run_dividing_probe(void)
{
    printf("\n=== Dividing-step probe gate check (O2, direct decimal_bp / f64_decimal picker) ===\n");
    const size_t n = GR * 8; /* 65536 values = 8 granules */
    float *f32 = malloc(n * sizeof(float));
    double *f64 = malloc(n * sizeof(double));
    size_t dcap = MAX(decimal_bp_bound(GR), f64_decimal_bound(GR)) + BLK_SLACK;
    uint8_t *dbuf = malloc(dcap);
    if (!f32 || !f64 || !dbuf) {
        fprintf(stderr, "lossy-bench: out of memory in dividing-probe\n");
        exit(1);
    }

    const char *prof_names[] = {"smooth(+-2k)", "medium(+-50k)", "large(+-2000k)", "walk(>2^31 u1)",
                                "wide-50%maxk", "uniform-full"};
    const int nprof = 6;

    qr_spec div_specs[16];
    int ndiv = 0;
    for (int p = 1; p <= 6; p++)
        div_specs[ndiv++] = (qr_spec){QR_STEP10, -p};
    for (int b = 1; b <= 10; b++)
        div_specs[ndiv++] = (qr_spec){QR_STEP2, -b};

    for (int tpass = 0; tpass < 2; tpass++) {
        int type = tpass == 0 ? TSDB_FLOAT32 : TSDB_FLOAT64;
        int neg_bin_off = type == TSDB_FLOAT32 ? QR_F32_NEG_BIN_OFF : QR_F64_NEG_BIN_OFF;
        int gate_misses = 0, wide_dk_misses = 0, total_cases = 0;
        printf("\n#### Dividing steps (%s, direct picker vs AUTO)\n\n", type == TSDB_FLOAT32 ? "float32" : "float64");
        printf("| step | idx | max_k |");
        for (int p = 0; p < nprof; p++)
            printf(" %s |", prof_names[p]);
        printf("\n|---|---:|---:|");
        for (int p = 0; p < nprof; p++)
            printf("---|");
        printf("\n");

        for (int di = 0; di < ndiv; di++) {
            qr_spec sp = div_specs[di];
            int want_idx = type == TSDB_FLOAT32 ? qr_f32_scale_idx(sp) : qr_f64_scale_idx(sp);
            int64_t max_k = type == TSDB_FLOAT32 ? qr_f32_max_k(want_idx) : qr_f64_max_k(want_idx);
            double step = qr_step_value(sp, type);
            char sb[64];
            printf("| %s | %d | %" PRId64 " |", qr_fmt(sp, sb), want_idx, max_k);

            for (int p = 0; p < nprof; p++) {
                uint64_t rng = 0x5555aaaa00000001ull + (uint64_t)di * 31 + (uint64_t)p;
                int64_t cur = 0, max_abs_dk = 0;
                for (size_t i = 0; i < n; i++) {
                    int64_t prev_k = cur, k = 0;
                    if (p == 0) {
                        int64_t d = (int64_t)((lcg_next(&rng) >> 32) % 5) - 2;
                        cur += d;
                        if (cur > max_k) cur = max_k;
                        if (cur < -max_k) cur = -max_k;
                        k = cur;
                    } else if (p == 1) {
                        int64_t lim = max_k < 50 ? max_k : 50;
                        int64_t d = (int64_t)((lcg_next(&rng) >> 32) % (uint64_t)(2 * lim + 1)) - lim;
                        cur += d;
                        if (cur > max_k) cur = max_k - lim;
                        if (cur < -max_k) cur = -max_k + lim;
                        k = cur;
                    } else if (p == 2) {
                        int64_t lim = max_k < 2000 ? max_k : 2000;
                        int64_t d = (int64_t)((lcg_next(&rng) >> 32) % (uint64_t)(2 * lim + 1)) - lim;
                        cur += d;
                        if (cur > max_k) cur = 0;
                        if (cur < -max_k) cur = 0;
                        k = cur;
                    } else if (p == 3) {
                        /* Multi-valued walk with occasional jumps crossing 2^31 in units of 1 while |dk| < 2^31 */
                        int64_t jump = (int64_t)(2147483648.0 / step) + 100;
                        int64_t cap = max_k < 1000000000LL ? max_k : 1000000000LL;
                        if (jump > cap)
                            jump = cap;
                        if (jump < 1)
                            jump = 1;
                        uint64_t r1 = lcg_next(&rng) >> 32;
                        if ((r1 & 7) == 0) {
                            int64_t sgn = ((r1 >> 3) & 1) ? 1 : -1;
                            if (cur + sgn * jump > max_k || cur + sgn * jump < -max_k)
                                sgn = -sgn;
                            cur += sgn * jump;
                        } else {
                            cur += (int64_t)((r1 >> 4) % 21) - 10;
                        }
                        if (cur > max_k) cur = max_k;
                        if (cur < -max_k) cur = -max_k;
                        k = cur;
                    } else if (p == 4) {
                        int64_t lim = max_k / 2;
                        if (lim < 1) lim = 1;
                        uint64_t r1 = lcg_next(&rng) >> 32;
                        if ((r1 & 7) == 0)
                            cur = ((r1 >> 3) & 1) ? lim : -lim;
                        else
                            cur += (int64_t)((r1 >> 4) % 5) - 2;
                        if (cur > max_k) cur = max_k;
                        if (cur < -max_k) cur = -max_k;
                        k = cur;
                    } else {
                        uint64_t span = (uint64_t)max_k * 2 + 1;
                        k = (int64_t)(lcg_next(&rng) % span) - max_k;
                    }
                    if (i > 0) {
                        int64_t ad = k >= prev_k ? (k - prev_k) : (prev_k - k);
                        if (ad > max_abs_dk)
                            max_abs_dk = ad;
                    }
                    if (type == TSDB_FLOAT32)
                        f32[i] = k == 0 ? 0.0f : (float)((double)k * step);
                    else
                        f64[i] = k == 0 ? 0.0 : (double)k * step;
                }
                /* Test direct decimal encoder (pure picker, no auto_pick competition) */
                size_t grs = 0, picker_hits = 0;
                for (size_t g = 0; g < n; g += GR) {
                    size_t m = MIN((size_t)GR, n - g);
                    grs++;
                    size_t dl = type == TSDB_FLOAT32 ? decimal_bp_encode(f32 + g, m, dbuf)
                                                     : f64_decimal_encode(f64 + g, m, dbuf);
                    if (dl > 0) {
                        int sc = type == TSDB_FLOAT32 ? (int)dbuf[0] : (int)(dbuf[0] & 0x3f);
                        if (sc == want_idx || (sp.mode == QR_STEP2 && sc >= want_idx && sc >= neg_bin_off))
                            picker_hits++;
                    }
                }
                enc_res er = encode_series(type, NULL, type == TSDB_FLOAT32 ? (void *)f32 : (void *)f64, n, n,
                                           CODEC_FAST, false);
                bool pk_hit = (picker_hits == grs);
                bool wide_dk = (max_abs_dk >= (1LL << 31));
                total_cases++;
                if (pk_hit) {
                    if (er.decimal_granules == er.granules)
                        printf(" HIT %.1fb (%zu/%zu) |", er.val_bits, picker_hits, grs);
                    else
                        printf(" HIT-OTHER %.1fb (%zu/%zu %s) |", er.val_bits, picker_hits, grs,
                               qr_kind_name(er.top_kind));
                } else if (wide_dk) {
                    wide_dk_misses++;
                    printf(" WIDE_DK %.1fb (%zu/%zu %s) |", er.val_bits, picker_hits, grs, qr_kind_name(er.top_kind));
                } else {
                    gate_misses++;
                    printf(" **GATE_MISS** %.1fb (%zu/%zu %s) |", er.val_bits, picker_hits, grs,
                           qr_kind_name(er.top_kind));
                }
            }
            printf("\n");
        }
        printf("\n%s direct picker summary: %d/%d GATE_MISS, %d/%d WIDE_DK (|dk|>=2^31 even at dividing scale)\n",
               type == TSDB_FLOAT32 ? "float32" : "float64", gate_misses, total_cases, wide_dk_misses, total_cases);
    }

    free(dbuf);
    free(f32);
    free(f64);
    return 0;
}

/* ---- 5. Summary entry size via real gix_encode (Open question O3) ---- */

static void fill_summary_granule(granule *g, uint32_t series, int type, const int64_t *ts, const void *v, size_t n)
{
    memset(g, 0, sizeof *g);
    g->series = series;
    g->count = (uint32_t)n;
    g->ts_min = ts[0];
    g->ts_max = ts[n - 1];
    /* Summary granule: off=0, ts_len=0, val_len=0, crc=0 (no row payload) */
    double fmin = INFINITY, fmax = -INFINITY, fsum = 0.0, mean = 0.0, m2 = 0.0;
    for (size_t i = 0; i < n; i++) {
        double x = type == TSDB_FLOAT32 ? (double)((const float *)v)[i] : ((const double *)v)[i];
        if (x < fmin) fmin = x;
        if (x > fmax) fmax = x;
        fsum += x;
        double d = x - mean;
        mean += d / (double)(i + 1);
        m2 += d * (x - mean);
    }
    g->fmin = fmin;
    g->fmax = fmax;
    g->fsum = fsum;
    g->fm2 = m2;
    granule_twa(type, ts, v, n, g);
    g->tw_flags |= GT_SUMMARY;
    size_t w = type_width(type);
    g->sum_first_bits = slot_get(v, w, 0);
    g->sum_last_bits = slot_get(v, w, n - 1);
}

static int run_summary_entries(void)
{
    printf("\n=== Summary granule entry size via gix_encode (O3) ===\n\n");
    printf("| scenario | type | series | entries | interval | rows/entry | stride B | total B/entry | break-even @9.3 b/r | break-even @4.5 b/r |\n");
    printf("|---|---|---:|---:|---|---:|---:|---:|---:|---:|\n");

    struct {
        const char *label;
        int kind;       /* -1 = mixed across 7 kinds */
        int type;
        uint32_t nser;
        uint32_t nint;  /* intervals per series */
        int64_t int_ms; /* interval duration */
        const char *iname;
    } cases[] = {
        {"single hdd_temp (regular)", DS_HDD_TEMP, TSDB_FLOAT32, 1, 2000, 3600000, "1h"},
        {"single cpu_temp (jitter)", DS_CPU_TEMP, TSDB_FLOAT32, 1, 2000, 3600000, "1h"},
        {"single flow_rate (jitter)", DS_FLOW_RATE, TSDB_FLOAT32, 1, 2000, 3600000, "1h"},
        {"single flow_rate f64", DS_FLOW_RATE, TSDB_FLOAT64, 1, 2000, 3600000, "1h"},
        {"single tank_psi f64", DS_TANK_PSI, TSDB_FLOAT64, 1, 2000, 3600000, "1h"},
        {"100 mixed series, 1h f32", -1, TSDB_FLOAT32, 100, 48, 3600000, "1h"},
        {"100 mixed series, 1h f64", -1, TSDB_FLOAT64, 100, 48, 3600000, "1h"},
        {"100 mixed series, 1m f32", -1, TSDB_FLOAT32, 100, 48, 60000, "1m"},
    };
    size_t nc = sizeof cases / sizeof *cases;
    const size_t max_rows = 4096;
    int64_t *ts = malloc(max_rows * sizeof(int64_t));
    float *v32 = malloc(max_rows * sizeof(float));
    double *v64 = malloc(max_rows * sizeof(double));

    for (size_t ci = 0; ci < nc; ci++) {
        size_t nent = (size_t)cases[ci].nser * cases[ci].nint;
        granule *gs = calloc(nent, sizeof *gs);
        size_t pos = 0;
        uint64_t total_rows = 0;

        for (uint32_t s = 0; s < cases[ci].nser; s++) {
            int dk = cases[ci].kind >= 0 ? cases[ci].kind : (int)(s % (DS_KINDS - 1));
            int64_t step_ms = ds_info[dk].step_ms;
            /* Rows per interval (cap at 3600 for 1 kHz vibration so test runs fast) */
            size_t rpi = (size_t)(cases[ci].int_ms / step_ms);
            if (rpi < 1) rpi = 1;
            if (rpi > 3600) rpi = 3600;
            ds_state st;
            ds_init(&st, (ds_kind)dk, s + 1, 1704067200000LL);
            for (uint32_t k = 0; k < cases[ci].nint; k++) {
                for (size_t i = 0; i < rpi; i++) {
                    ds_next_f64(&st, &ts[i], &v64[i]);
                    v32[i] = (float)v64[i];
                }
                fill_summary_granule(&gs[pos++], s, cases[ci].type, ts,
                                     cases[ci].type == TSDB_FLOAT32 ? (void *)v32 : (void *)v64, rpi);
                total_rows += rpi;
            }
        }
        uint8_t *buf = NULL;
        size_t len = 0;
        gix parsed;
        int rc = gix_encode_parsed(gs, pos, &buf, &len, &parsed);
        if (rc != 0) {
            fprintf(stderr, "gix_encode_parsed failed (%s): %d\n", cases[ci].label, rc);
            return 1;
        }
        double bpe = (double)len / (double)pos;
        double be_93 = bpe * 8.0 / 9.3;
        double be_45 = bpe * 8.0 / 4.5;
        printf("| %s | %s | %u | %zu | %s | %.0f | %u | **%.1f** | %.0f rows | %.0f rows |\n",
               cases[ci].label, cases[ci].type == TSDB_FLOAT32 ? "f32" : "f64", cases[ci].nser, pos,
               cases[ci].iname, (double)total_rows / (double)pos, parsed.stride, bpe, be_93, be_45);
        free(buf);
        free(gs);
    }

    free(ts);
    free(v32);
    free(v64);
    return 0;
}

/* ---- 6. Columnar WAL bytes per row (Open question O4) ---- */

static uint64_t sum_wal_bytes(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return 0;
    uint64_t total = 0;
    struct dirent *de;
    char path[1024];
    while ((de = readdir(d)) != NULL) {
        if (strncmp(de->d_name, "wal_", 4) != 0)
            continue;
        snprintf(path, sizeof path, "%s/%s", dir, de->d_name);
        struct stat st;
        if (stat(path, &st) == 0 && S_ISREG(st.st_mode))
            total += (uint64_t)st.st_size;
    }
    closedir(d);
    return total;
}

static void rm_rf_dir(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return;
    struct dirent *de;
    char path[1024];
    while ((de = readdir(d)) != NULL) {
        if (!strcmp(de->d_name, ".") || !strcmp(de->d_name, ".."))
            continue;
        snprintf(path, sizeof path, "%s/%s", dir, de->d_name);
        struct stat st;
        if (lstat(path, &st) == 0 && S_ISDIR(st.st_mode))
            rm_rf_dir(path);
        else
            unlink(path);
    }
    closedir(d);
    rmdir(dir);
}

static int run_wal_bench(const char *base_dir)
{
    bool created_base = (mkdir(base_dir, 0755) == 0);
    printf("\n=== Columnar WAL bytes per row (O4, zstd level -1 in src/memtable.c) ===\n\n");
    printf("| type | batch | rows | lossless WAL B/row | quantized WAL B/row | ratio | saved |\n");
    printf("|---|---:|---:|---:|---:|---:|---:|\n");

    const uint32_t nser = 100;
    const size_t total_rows = 500000; /* 5000 points per series across 100 mixed series */
    const size_t batches[] = {100, 1000};
    const int types[] = {TSDB_FLOAT32, TSDB_FLOAT64};

    for (size_t ti = 0; ti < 2; ti++) {
        int type = types[ti];
        for (size_t bi = 0; bi < 2; bi++) {
            size_t batch = batches[bi];
            double bpr[2] = {0.0, 0.0};
            for (int lossy = 0; lossy < 2; lossy++) {
                char dir[512];
                snprintf(dir, sizeof dir, "%s/wal_%s_b%zu_l%d", base_dir, type == TSDB_FLOAT32 ? "f32" : "f64", batch,
                         lossy);
                rm_rf_dir(dir);
                tsdb_options o;
                tsdb_options_init(&o);
                o.fsync = 0;
                o.buffer_rows = 2000000; /* keep everything in memtable so WAL is not flushed/deleted */
                o.flush_interval_ms = 600000;
                o.wal_max_batch_rows = 65536;
                tsdb *db = NULL;
                int rc = tsdb_open(dir, &o, &db);
                if (rc != 0) {
                    fprintf(stderr, "tsdb_open(%s): %s\n", dir, tsdb_strerror(rc));
                    return 1;
                }
                tsdb_sid *sids = calloc(nser, sizeof *sids);
                ds_state *ds = calloc(nser, sizeof *ds);
                qr_spec *qsp = calloc(nser, sizeof *qsp);
                for (uint32_t s = 0; s < nser; s++) {
                    ds_kind dk = (ds_kind)(s % (DS_KINDS - 1));
                    char name[64];
                    snprintf(name, sizeof name, "%s.%u", ds_info[dk].name, s);
                    rc = tsdb_series_create(db, name, (tsdb_type)type, NULL, &sids[s]);
                    if (rc != 0) {
                        fprintf(stderr, "series_create: %s\n", tsdb_strerror(rc));
                        return 1;
                    }
                    ds_init(&ds[s], dk, s, 1704067200000LL);
                    qsp[s] = qr_default_for_ds((int)dk);
                }
                tsdb_sid *sv = malloc(batch * sizeof *sv);
                int64_t *tv = malloc(batch * sizeof *tv);
                float *fv = malloc(batch * sizeof *fv);
                double *dv = malloc(batch * sizeof *dv);

                size_t sent = 0;
                uint32_t cur_s = 0;
                while (sent < total_rows) {
                    size_t m = MIN(batch, total_rows - sent);
                    for (size_t i = 0; i < m; i++) {
                        uint32_t s = cur_s;
                        cur_s = (cur_s + 1) % nser;
                        sv[i] = sids[s];
                        ds_next_f64(&ds[s], &tv[i], &dv[i]);
                        fv[i] = (float)dv[i];
                        if (lossy) {
                            if (type == TSDB_FLOAT32)
                                qr_quant_f32(&fv[i], &fv[i], 1, qsp[s]);
                            else
                                qr_quant_f64(&dv[i], &dv[i], 1, qsp[s]);
                        }
                    }
                    tsdb_values col = {(tsdb_type)type, type == TSDB_FLOAT32 ? (void *)fv : (void *)dv, NULL};
                    rc = tsdb_insert_values(db, sv, tv, &col, m);
                    if (rc != 0) {
                        fprintf(stderr, "insert_values: %s\n", tsdb_strerror(rc));
                        return 1;
                    }
                    sent += m;
                }
                uint64_t wb = sum_wal_bytes(dir);
                bpr[lossy] = (double)wb / (double)sent;
                tsdb_close(db);
                rm_rf_dir(dir);
                free(sids);
                free(ds);
                free(qsp);
                free(sv);
                free(tv);
                free(fv);
                free(dv);
            }
            printf("| %s | %zu | %zu | %.3f | **%.3f** | %.2fx | %.1f%% |\n",
                   type == TSDB_FLOAT32 ? "float32" : "float64", batch, total_rows, bpr[0], bpr[1],
                   bpr[1] / bpr[0], 100.0 * (1.0 - bpr[1] / bpr[0]));
        }
    }
    if (created_base)
        rmdir(base_dir);
    return 0;
}

int main(int argc, char **argv)
{
    bool do_self = false, do_ds = false, do_div = false, do_sum = false, do_wal = false;
    const char *hyd_dir = NULL, *wal_dir = "/tmp/tsdb-lossy-wal";
    size_t n = 1u << 19; /* 524,288 values per series (64 granules) */
    int reps = 5;
    int effort = CODEC_MERGE; /* match parts at rest (bench/hydraulic/run.sh uses --merge) */

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--self-test")) {
            do_self = true;
        } else if (!strcmp(argv[i], "--datasets")) {
            do_ds = true;
        } else if (!strcmp(argv[i], "--hydraulic") && i + 1 < argc) {
            hyd_dir = argv[++i];
        } else if (!strcmp(argv[i], "--dividing-probe")) {
            do_div = true;
        } else if (!strcmp(argv[i], "--summary-entries")) {
            do_sum = true;
        } else if (!strcmp(argv[i], "--wal")) {
            do_wal = true;
        } else if (!strcmp(argv[i], "--dir") && i + 1 < argc) {
            wal_dir = argv[++i];
        } else if (!strcmp(argv[i], "--n") && i + 1 < argc) {
            char *end = NULL;
            long long v = strtoll(argv[++i], &end, 10);
            if (!end || *end != '\0' || v <= 0) {
                fprintf(stderr, "lossy-bench: --n must be a positive integer\n");
                return 2;
            }
            n = (size_t)v;
        } else if (!strcmp(argv[i], "--reps") && i + 1 < argc) {
            char *end = NULL;
            long v = strtol(argv[++i], &end, 10);
            if (!end || *end != '\0' || v <= 0 || v > 1000) {
                fprintf(stderr, "lossy-bench: --reps must be in 1..1000\n");
                return 2;
            }
            reps = (int)v;
        } else if (!strcmp(argv[i], "--effort") && i + 1 < argc) {
            const char *e = argv[++i];
            if (!strcmp(e, "fast"))
                effort = CODEC_FAST;
            else if (!strcmp(e, "merge"))
                effort = CODEC_MERGE;
            else {
                fprintf(stderr, "lossy-bench: --effort wants fast or merge\n");
                return 2;
            }
        } else {
            fprintf(stderr,
                    "usage: lossy-bench [--self-test] [--datasets] [--hydraulic DIR] [--dividing-probe]\n"
                    "                   [--summary-entries] [--wal [--dir TMPDIR]]\n"
                    "                   [--n ROWS] [--reps N] [--effort fast|merge]\n");
            return 2;
        }
    }
    if (n == 0 || reps <= 0) {
        fprintf(stderr, "lossy-bench: --n and --reps must be positive\n");
        return 2;
    }
    if (!do_self && !do_ds && !hyd_dir && !do_div && !do_sum && !do_wal) {
        do_self = do_ds = do_div = do_sum = do_wal = true;
    }

    if (do_self && run_self_test() != 0)
        return 1;
    if (do_ds && run_datasets(n, reps, effort) != 0)
        return 1;
    if (hyd_dir && run_hydraulic(hyd_dir, reps, effort) != 0)
        return 1;
    if (do_div && run_dividing_probe() != 0)
        return 1;
    if (do_sum && run_summary_entries() != 0)
        return 1;
    if (do_wal && run_wal_bench(wal_dir) != 0)
        return 1;
    return 0;
}
