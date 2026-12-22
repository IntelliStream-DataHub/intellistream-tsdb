/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The codecs' floating-point arithmetic needs round-to-nearest.
 *
 * The decimal codecs find an integer k for a value v (llrint of v * 10^e) and keep k only when k / 10^e (or
 * k * 10^-e) gives v back bit for bit, so what a block holds depends on how the CPU rounds: the encoder
 * under FE_DOWNWARD stores other integers and other exceptions than under FE_TONEAREST, and the decoder under any
 * other mode returns values one ulp from what was written. A host application that sets the rounding mode (the engine
 * never does) would store blocks that later decode to other values, silently, or get other values from the same
 * block in the thread that calls the query than in the scheduler's helper threads, which keep the mode of the thread
 * that opened the database (the mode is per thread, and a new thread inherits its creator's).
 *
 * So every entry of the block layer that does such arithmetic (block_encode_f32, block_encode_vals,
 * block_decode_f32, block_decode_vals, and block_encode_ts, whose entropy estimates pick a transform) runs with round-to-nearest and
 * puts the caller's mode back:
 *
 *     fp_mode m = fp_nearest();  ...  fp_restore(m);
 *
 * On x86 that is the SSE control register (MXCSR: rounding, and flush-to-zero and denormals-are-zero, which a
 * -ffast-math host sets), which every scalar and vector double and float operation of x86-64 uses, and the x87
 * control word (rounding and precision), which long double uses (glibc's fegetround reads the x87 word only, which an
 * application that sets MXCSR itself leaves alone; fesetround sets both). Already at the defaults, the cost is one
 * STMXCSR and one FNSTCW; otherwise one LDMXCSR or FLDCW in and one out. Nested calls are as cheap. Only those control
 * bits are written, never the exception flags or masks, and the restore keeps flags the arithmetic raised, as if the
 * mode had not been changed.
 *
 * On arm64 (Linux and macOS) it is FPCR: rounding and flush-to-zero alike; elsewhere fegetround/fesetround (rounding
 * only).
 *
 * Beyond the block layer, the same holds for every place that computes stored or answered float arithmetic: the part
 * writer's granule statistics and TWA areas (pw_emit), the index's derived areas (gix_encode_parsed), a merge's copied
 * entries (pw_copy_load), the latest table's build (latest_build), a series' class decisions from its rate
 * (decide_fresh_ex, cls_flush_guard, cls_observe), the bucket, spread, TWA, LTTB and resampling queries (eng_query_group,
 * eng_query_spread, eng_query_first_last, eng_query_twa, eng_query_lttb, eng_query_resample; tsdb_query_multi and the bounds
 * forms reach them) and the value filter's comparisons, of every query that takes one (vfilter.c; src_no_match in query.c):
 * with denormals-are-zero a subnormal value would pass for 0. Each of those sets the mode itself, on the thread that
 * calls it; every thread the engine starts (tsdb_thread_create and tsdb_thread_create_attr, compat.h) starts at the
 * defaults. The scheduler's helper jobs (agg_worker, dense_worker,
 * twa_worker) and latest_build's threads RELY on that: they have no wrapper of their own, so a helper started any
 * other way would compute in the mode of the thread that opened the database (test_threads' cases with the database
 * opened in another mode catch it). For the flusher, the merges and anything added later it is defence in depth.
 * A host callback (LTTB's, a resampling's) runs in the host's mode again.
 *
 * Not covered, on purpose: the statistics' estimates (stats_tenant.c hll_estimate, stats_hot.c residency scaling) are
 * integers rounded from doubles, which a mode can move only at an exact half; and merge selection (merge.c, log1p) on
 * tsdb_optimize's thread, whose layout depends on timing anyway, and never on what is answered or stored per row.
 *
 * The code between the two calls must be in a function the compiler cannot inline into the caller (GCC does not
 * model the control register, and would move arithmetic across the writes): the block_* wrappers call a noinline body.
 */
#ifndef TSDB_FPMODE_H
#define TSDB_FPMODE_H

#if defined(__SSE2__)
#include <xmmintrin.h>
#define FP_RC_MASK 0x6000u
/* MXCSR bits that change results: rounding (13-14), flush-to-zero (15), denormals-are-zero (6). A host built with
 * -ffast-math sets FTZ and DAZ at startup (crtfastmath.o), which would turn subnormal values into zeros in sums. */
#define FP_CSR_MASK 0xe040u
/* x87 control word bits that change results: rounding (10-11) and precision (8-9); the default is nearest with a
 * 64-bit mantissa (0x300). Only int_variance (query.c) computes in long double, but glibc's fesetround sets this word
 * as well as MXCSR, so a host that called it would otherwise change those variances. */
#define FP_X87_MASK 0x0f00u
#define FP_X87_NEAR 0x0300u
typedef struct {
    unsigned csr;
    unsigned short cw;
} fp_mode;
static inline unsigned short fp_x87_get(void)
{
    unsigned short cw;
    __asm__ volatile("fnstcw %0" : "=m"(cw));
    return cw;
}
static inline void fp_x87_set(unsigned short cw) { __asm__ volatile("fldcw %0" : : "m"(cw)); }
static inline fp_mode fp_nearest(void)
{
    fp_mode m = {_mm_getcsr(), fp_x87_get()};
    if (m.csr & FP_CSR_MASK)
        _mm_setcsr(m.csr & ~FP_CSR_MASK);
    if ((m.cw & FP_X87_MASK) != FP_X87_NEAR)
        fp_x87_set((unsigned short)((m.cw & ~FP_X87_MASK) | FP_X87_NEAR));
    return m;
}
static inline void fp_restore(fp_mode m)
{
    if (m.csr & FP_CSR_MASK) /* the flags raised meanwhile stay */
        _mm_setcsr((_mm_getcsr() & ~FP_CSR_MASK) | (m.csr & FP_CSR_MASK));
    if ((m.cw & FP_X87_MASK) != FP_X87_NEAR) /* x87 flags are in the status word, which this leaves alone */
        fp_x87_set((unsigned short)((fp_x87_get() & ~FP_X87_MASK) | (m.cw & FP_X87_MASK)));
}
#elif defined(__aarch64__)
#include <stdint.h>
/* FPCR bits that change results: rounding (RMode, 22-23), flush-to-zero (FZ, 24), which a -ffast-math host sets
 * (crtfastmath.o) as on x86, and FEAT_AFP's input flush and alternate handling (FIZ, AH: 0-1, RES0 without it, so
 * clearing them writes nothing new). The exception flags are in FPSR, which neither call touches. */
#define FP_FPCR_MASK 0x01c00003ull
typedef uint64_t fp_mode;
static inline uint64_t fp_fpcr_get(void)
{
    uint64_t r;
    __asm__ volatile("mrs %0, fpcr" : "=r"(r));
    return r;
}
static inline void fp_fpcr_set(uint64_t r) { __asm__ volatile("msr fpcr, %0" : : "r"(r)); }
static inline fp_mode fp_nearest(void)
{
    uint64_t m = fp_fpcr_get();
    if (m & FP_FPCR_MASK)
        fp_fpcr_set(m & ~FP_FPCR_MASK);
    return m;
}
static inline void fp_restore(fp_mode m)
{
    if (m & FP_FPCR_MASK)
        fp_fpcr_set((fp_fpcr_get() & ~FP_FPCR_MASK) | (m & FP_FPCR_MASK));
}
#else
#include <fenv.h>
typedef int fp_mode;
static inline fp_mode fp_nearest(void)
{
    int m = fegetround();
    if (m != FE_TONEAREST)
        fesetround(FE_TONEAREST);
    return m;
}
static inline void fp_restore(fp_mode m)
{
    if (m != FE_TONEAREST)
        fesetround(m);
}
#endif

#endif
