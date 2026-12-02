/* SPDX-License-Identifier: AGPL-3.0-only */
/* Runtime CPU feature detection.
 *
 * The build targets -march=x86-64-v2 (SSE4.2 and SSSE3 are therefore guaranteed) and reaches
 * newer ISAs through runtime dispatch, so one release binary runs on the Ivy Bridge reference
 * host and, unchanged, on the Broadwell, Skylake, Zen 4 (Threadripper 7000) and Zen 5 (Ryzen
 * 9000) machines the code is also meant for -- picking up AVX2, AVX-512 and GFNI kernels on the
 * machines that have them.
 *
 * The ISO_CPU_DISABLE environment variable turns features off for testing: the unit tests use it
 * to run the scalar and SIMD kernels of gf256 and crc32c against each other in one process, and
 * the benchmarks use it to time each implementation separately.
 *
 *     ISO_CPU_DISABLE=avx2,ssse3 ./build/release/tests/unit
 *
 * A mask is closed over what each feature stands on: ssse3 takes sse4.1/4.2, AVX, AVX2 and
 * AVX-512 with it, so `ssse3` alone is the floor on every CPU, a Broadwell included.
 */
#ifndef ISO_COMMON_CPU_H
#define ISO_COMMON_CPU_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef enum {
	ISO_CPU_SSSE3 = 0,
	ISO_CPU_SSE41,
	ISO_CPU_SSE42,
	ISO_CPU_PCLMUL,
	ISO_CPU_AVX,
	ISO_CPU_AVX2,
	ISO_CPU_AVX512F,
	ISO_CPU_AVX512BW,
	ISO_CPU_AVX512VL,
	ISO_CPU_AVX512DQ,
	/* Galois Field New Instructions. VGF2P8AFFINEQB does a GF(2) 8x8 matrix-vector product per
	 * byte, which is a whole GF(2^8) multiply by a constant in one instruction -- the fastest
	 * way to run the erasure codec. Present on Ice Lake and later Intel, and on Zen 4/Zen 5. */
	ISO_CPU_GFNI,
	ISO_CPU_VPCLMULQDQ,
	ISO_CPU_BMI2,
	ISO_CPU_FEATURE_COUNT,
} iso_cpu_feature;

/* True when the CPU has the feature and it has not been masked out by ISO_CPU_DISABLE.
 * Detection runs once from a constructor, so this is a plain load. */
bool iso_cpu_has(iso_cpu_feature f);

/* Ignores ISO_CPU_DISABLE: what the silicon actually supports. */
bool iso_cpu_has_raw(iso_cpu_feature f);

const char *iso_cpu_feature_name(iso_cpu_feature f);

/* Mask features out at runtime. Tests use this to exercise fallback kernels; passing NULL or ""
 * clears the mask. Not thread-safe: call before starting workers. */
void iso_cpu_disable(const char *csv_list);

/* The rule apart from the reading: what survives of `raw` under `csv_list`, a mask closed over
 * the features' dependencies (masking ssse3 takes sse41, sse42, avx, avx2 and avx512 with it --
 * no CPU has the upper without the lower). Pure, so a test pins it on any host. */
void iso_cpu_mask(const bool raw[ISO_CPU_FEATURE_COUNT], const char *csv_list,
		  bool out[ISO_CPU_FEATURE_COUNT]);

/* Test seam: pretend the silicon is `raw` (NULL restores the detected one), mask cleared. Only
 * the kernel ladders may be asked while it is set; no kernel may be run. */
void iso_cpu_set_raw_for_test(const bool *raw);

/* Space-separated list of the enabled features, into `buf`. Returns `buf`. */
char *iso_cpu_describe(char *buf, size_t bufsize);

/* Brand string from CPUID leaves 0x80000002..4, e.g. "Intel(R) Xeon(R) CPU E5-2696 v2". */
const char *iso_cpu_brand(void);

/* Number of online CPUs: the machine's, whatever this process may run on. For a record of the
 * host (a benchmark's metadata), never for sizing anything -- that is iso_cpu_usable. */
unsigned iso_cpu_online(void);

/* Number of CPUs this process may run on: its affinity mask (`sched_getaffinity`), capped by the
 * online count. **What every `auto` sizes itself by** (plan 17i-0): a node started under
 * `taskset`, a cpuset or `docker --cpuset-cpus` sees the CPUs it was given, where `sysconf` sees
 * the machine -- two CPUs carrying twelve compute threads and a metadata thread, the fidelity
 * trap 19c-vi met. A CPU *quota* (a cgroup's cpu.max) is not a mask and is not seen; in such a
 * container the operator states the count. Read from the calling thread's mask, so call it
 * before any thread narrows its own. Never 0. */
unsigned iso_cpu_usable(void);

/* The rule, apart from the reading, so a test can pin it on any host: the mask's count capped by
 * the online count, the online count when the mask could not be read (`in_mask` 0), and never
 * below 1. */
unsigned iso_cpu_usable_of(unsigned in_mask, unsigned online);

/* The machine's physical memory in bytes (`sysconf`), 0 when it will not say. A cgroup's memory
 * limit is not seen, as a CPU quota is not by iso_cpu_usable: in such a container the operator
 * states the number any `auto` would have taken from this (plan 17i-k). */
uint64_t iso_mem_physical(void);

/* True when 512-bit kernels are expected to be a win on this part.
 *
 * On Skylake-SP and Cascade Lake, sustained 512-bit work drops the core (and its neighbours)
 * into a lower licence frequency, so a zmm kernel can be slower end-to-end than the ymm one in a
 * daemon that is also doing compression, hashing and network work on the same core. Ice Lake
 * onward and Zen 4/Zen 5 have no such penalty. Kernels that come in both widths consult this
 * rather than just asking whether AVX-512 exists; ISO_CPU_PREFER_512=1/0 overrides it, and
 * bench_gf256 reports both widths regardless so the choice can be checked with numbers. */
bool iso_cpu_prefer_512(void);

#endif /* ISO_COMMON_CPU_H */
