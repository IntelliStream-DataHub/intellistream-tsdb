/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/cpu.h"

#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#endif
#include <errno.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

#include "common/util.h"

static bool cpu_raw[ISO_CPU_FEATURE_COUNT];
static bool cpu_enabled[ISO_CPU_FEATURE_COUNT];
static char cpu_brand[49];

static const char *const feature_name[ISO_CPU_FEATURE_COUNT] = {
	"ssse3",  "sse41",    "sse42",    "pclmul", "avx",  "avx2",
	"avx512f", "avx512bw", "avx512vl", "avx512dq", "gfni", "vpclmulqdq",
	"bmi2",
};

ISO_STATIC_ASSERT(ISO_ARRAY_LEN(feature_name) == ISO_CPU_FEATURE_COUNT,
		  "feature name table must cover every feature");

static bool prefer_512 = true;

const char *iso_cpu_feature_name(iso_cpu_feature f)
{
	return (unsigned)f < ISO_CPU_FEATURE_COUNT ? feature_name[f] : "?";
}

bool iso_cpu_has(iso_cpu_feature f)
{
	return (unsigned)f < ISO_CPU_FEATURE_COUNT && cpu_enabled[f];
}

bool iso_cpu_has_raw(iso_cpu_feature f)
{
	return (unsigned)f < ISO_CPU_FEATURE_COUNT && cpu_raw[f];
}

#if defined(__x86_64__) || defined(__i386__)
/* AVX and above are only usable if the OS saves the wider register state on context switch,
 * which XGETBV reports. Checking CPUID alone is the classic way to crash on old hypervisors. */
static bool xcr0_supports(unsigned mask)
{
	unsigned eax, ecx;
	__asm__ __volatile__("xgetbv" : "=a"(eax), "=d"(ecx) : "c"(0));
	(void)ecx;
	return (eax & mask) == mask;
}

static void detect(void)
{
	unsigned eax, ebx, ecx, edx;

	if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx))
		return;

	cpu_raw[ISO_CPU_SSSE3] = (ecx & bit_SSSE3) != 0;
	cpu_raw[ISO_CPU_SSE41] = (ecx & bit_SSE4_1) != 0;
	cpu_raw[ISO_CPU_SSE42] = (ecx & bit_SSE4_2) != 0;
	cpu_raw[ISO_CPU_PCLMUL] = (ecx & bit_PCLMUL) != 0;

	bool osxsave = (ecx & bit_OSXSAVE) != 0;
	bool cpu_avx = (ecx & bit_AVX) != 0;
	/* XMM (bit 1) and YMM (bit 2) state saved by the OS. */
	bool ymm_ok = osxsave && xcr0_supports(0x6);
	cpu_raw[ISO_CPU_AVX] = cpu_avx && ymm_ok;

	if (__get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx)) {
		cpu_raw[ISO_CPU_AVX2] = ymm_ok && (ebx & bit_AVX2) != 0;
		cpu_raw[ISO_CPU_BMI2] = (ebx & bit_BMI2) != 0;

		/* opmask (5), ZMM hi256 (6) and hi16 ZMM (7) state on top of YMM. */
		bool zmm_ok = osxsave && xcr0_supports(0xe6);
		bool f = zmm_ok && (ebx & bit_AVX512F) != 0;
		cpu_raw[ISO_CPU_AVX512F] = f;
		cpu_raw[ISO_CPU_AVX512BW] = f && (ebx & bit_AVX512BW) != 0;
		cpu_raw[ISO_CPU_AVX512VL] = f && (ebx & bit_AVX512VL) != 0;
		cpu_raw[ISO_CPU_AVX512DQ] = f && (ebx & bit_AVX512DQ) != 0;

		/* GFNI and VPCLMULQDQ have both a VEX (ymm) and an EVEX (zmm) encoding; the
		 * feature bit covers the instruction, the register width comes from whether AVX2
		 * or AVX-512 is also present. Zen 4 and Zen 5 have all of these. */
		cpu_raw[ISO_CPU_GFNI] = (ecx & bit_GFNI) != 0;
		cpu_raw[ISO_CPU_VPCLMULQDQ] = (ecx & bit_VPCLMULQDQ) != 0;
	}

	unsigned regs[12];
	if (__get_cpuid_max(0x80000000u, NULL) >= 0x80000004u) {
		__get_cpuid(0x80000002u, &regs[0], &regs[1], &regs[2], &regs[3]);
		__get_cpuid(0x80000003u, &regs[4], &regs[5], &regs[6], &regs[7]);
		__get_cpuid(0x80000004u, &regs[8], &regs[9], &regs[10], &regs[11]);
		memcpy(cpu_brand, regs, 48);
		cpu_brand[48] = '\0';
		/* Intel right-aligns the string in its 48 bytes; the padding is nobody's. */
		size_t lead = strspn(cpu_brand, " ");
		memmove(cpu_brand, cpu_brand + lead, sizeof cpu_brand - lead);
	}
}
#else
static void detect(void)
{
}
#endif

/* The dependencies between features, which a mask must respect: no CPU has a feature without
 * the ones it is built on, so a mask that left (say) AVX2 on over a masked SSSE3 would name a
 * CPU that does not exist, and the kernel ladders -- which test one feature each -- would pick
 * the AVX2 kernel while the operator, and the unit tests, had asked for the SSE-less floor
 * (#360: ISO_CPU_DISABLE=ssse3 left the GF(256) AVX2 kernel live on a Broadwell; BLAKE3 was
 * already at its floor, hash.c ties its AVX2 to SSE4.1).
 *
 * The chain is the ISA ladder itself, each step true of every CPU that has the next:
 *     ssse3 -> sse41 -> sse42 -> avx -> avx2 -> avx512f -> avx512bw, avx512vl, avx512dq
 * (the first AVX CPU, Sandy Bridge, has SSE4.2; the first AVX2 one has AVX; AVX-512F is only
 * ever found with AVX2). Off the chain, by what the instruction needs of the CPU:
 *     gfni       -> ssse3   (it is also encoded in SSE, VEX and EVEX; the SSE form needs SSSE3's
 *                            floor, and the ladders pair it with avx2/avx512 for the wide forms)
 *     vpclmulqdq -> pclmul and avx   (it is the VEX/EVEX form of PCLMULQDQ)
 * and left alone, because nothing they stand on is a SIMD level:
 *     pclmul  (a CPUID bit of its own, SSE2 state only)
 *     bmi2    (general-purpose-register instructions; no kernel reads it, but a mask of the
 *              vector ISAs says nothing about it)
 * `raw` is what the silicon has, `out` receives what survives `csv_list`. Apart from the
 * reading of CPUID so that a test can pin the rule on any host (as iso_cpu_usable_of is). */
void iso_cpu_mask(const bool raw[ISO_CPU_FEATURE_COUNT], const char *csv_list,
		  bool out[ISO_CPU_FEATURE_COUNT])
{
	memcpy(out, raw, ISO_CPU_FEATURE_COUNT * sizeof out[0]);
	if (!csv_list || !*csv_list)
		return;

	/* The list is short and this runs once; a linear scan per token is fine. */
	const char *p = csv_list;
	while (*p) {
		while (*p == ',' || *p == ' ')
			p++;
		const char *start = p;
		while (*p && *p != ',' && *p != ' ')
			p++;
		size_t len = (size_t)(p - start);
		if (!len)
			continue;
		for (unsigned f = 0; f < ISO_CPU_FEATURE_COUNT; f++) {
			if (strlen(feature_name[f]) == len &&
			    strncasecmp(start, feature_name[f], len) == 0)
				out[f] = false;
		}
	}

	/* In dependency order: each line reads only what the lines above it have settled. */
	if (!out[ISO_CPU_SSSE3])
		out[ISO_CPU_SSE41] = out[ISO_CPU_GFNI] = false;
	if (!out[ISO_CPU_SSE41])
		out[ISO_CPU_SSE42] = false;
	if (!out[ISO_CPU_SSE42])
		out[ISO_CPU_AVX] = false;
	if (!out[ISO_CPU_AVX])
		out[ISO_CPU_AVX2] = out[ISO_CPU_VPCLMULQDQ] = false;
	if (!out[ISO_CPU_PCLMUL])
		out[ISO_CPU_VPCLMULQDQ] = false;
	if (!out[ISO_CPU_AVX2])
		out[ISO_CPU_AVX512F] = false;
	if (!out[ISO_CPU_AVX512F]) {
		out[ISO_CPU_AVX512BW] = false;
		out[ISO_CPU_AVX512VL] = false;
		out[ISO_CPU_AVX512DQ] = false;
	}
}

void iso_cpu_disable(const char *csv_list)
{
	iso_cpu_mask(cpu_raw, csv_list, cpu_enabled);
}

/* The seam for tests of what a mask does to the kernel ladders on a CPU this host is not: the
 * silicon is replaced by `raw` (NULL puts the detected one back) and the mask re-applied. A
 * ladder only lists kernels, it never runs them, so a test may ask what a Skylake-X would pick
 * from an Ivy Bridge -- but must put the real table back before running any kernel. */
void iso_cpu_set_raw_for_test(const bool *raw)
{
	static bool detected[ISO_CPU_FEATURE_COUNT];
	static bool saved;
	if (!saved) {
		memcpy(detected, cpu_raw, sizeof detected);
		saved = true;
	}
	memcpy(cpu_raw, raw ? raw : detected, sizeof cpu_raw);
	memcpy(cpu_enabled, cpu_raw, sizeof cpu_enabled);
}

char *iso_cpu_describe(char *buf, size_t bufsize)
{
	size_t n = 0;
	buf[0] = '\0';
	for (unsigned f = 0; f < ISO_CPU_FEATURE_COUNT; f++) {
		if (!cpu_enabled[f])
			continue;
		int k = snprintf(buf + n, bufsize - n, "%s%s", n ? " " : "", feature_name[f]);
		if (k < 0 || (size_t)k >= bufsize - n)
			break;
		n += (size_t)k;
	}
	return buf;
}

const char *iso_cpu_brand(void)
{
	return cpu_brand[0] ? cpu_brand : "unknown";
}

/* Skylake-SP / Cascade Lake (family 6, models 0x55) run 512-bit code at a reduced licence
 * frequency that also affects neighbouring cores, which can make a zmm kernel a net loss in a
 * daemon doing mixed work. Everything from Ice Lake on, and all of AMD's AVX-512 parts, are
 * fine. This is a heuristic, so ISO_CPU_PREFER_512 overrides it and bench_gf256 always reports
 * both widths. */
static bool detect_prefer_512(void)
{
	const char *env = getenv("ISO_CPU_PREFER_512");
	if (env && *env) {
		bool v;
		if (iso_parse_bool(env, &v))
			return v;
	}

#if defined(__x86_64__) || defined(__i386__)
	unsigned eax, ebx, ecx, edx;
	if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx))
		return true;

	unsigned family = (eax >> 8) & 0xf;
	unsigned model = (eax >> 4) & 0xf;
	if (family == 0xf)
		family += (eax >> 20) & 0xff;
	if (family == 6 || family == 0xf)
		model += ((eax >> 16) & 0xf) << 4;

	char vendor[13] = { 0 };
	unsigned v0 = 0, v1 = 0, v2 = 0, v3 = 0;
	if (!__get_cpuid(0, &v0, &v1, &v2, &v3))
		return true;
	/* The vendor string arrives in EBX, EDX, ECX -- in that order, not register order. */
	memcpy(vendor, &v1, 4);
	memcpy(vendor + 4, &v3, 4);
	memcpy(vendor + 8, &v2, 4);

	if (strcmp(vendor, "GenuineIntel") == 0 && family == 6 && model == 0x55)
		return false; /* Skylake-SP / Cascade Lake / Cooper Lake */
#endif
	return true;
}

bool iso_cpu_prefer_512(void)
{
	return prefer_512;
}

unsigned iso_cpu_online(void)
{
	long n = sysconf(_SC_NPROCESSORS_ONLN);
	return n > 0 ? (unsigned)n : 1u;
}

unsigned iso_cpu_usable_of(unsigned in_mask, unsigned online)
{
	if (!online)
		online = 1;
	if (!in_mask)
		return online;
	return in_mask < online ? in_mask : online;
}

uint64_t iso_mem_physical(void)
{
	long pages = sysconf(_SC_PHYS_PAGES);
	long size = sysconf(_SC_PAGESIZE);
	if (pages <= 0 || size <= 0)
		return 0;
	return (uint64_t)pages * (uint64_t)size;
}

unsigned iso_cpu_usable(void)
{
	/* A mask can name more CPUs than `cpu_set_t`'s fixed 1024, and the kernel refuses a buffer
	 * smaller than its own with EINVAL, so the buffer grows until it is taken. */
	unsigned in_mask = 0;
	for (size_t ncpus = 1024; ncpus <= (1u << 20); ncpus *= 2) {
		cpu_set_t *set = CPU_ALLOC(ncpus);
		if (!set)
			break;
		size_t bytes = CPU_ALLOC_SIZE(ncpus);
		CPU_ZERO_S(bytes, set);
		int rc = sched_getaffinity(0, bytes, set);
		int e = errno;
		if (rc == 0)
			in_mask = (unsigned)CPU_COUNT_S(bytes, set);
		CPU_FREE(set);
		if (rc == 0 || e != EINVAL)
			break;
	}
	return iso_cpu_usable_of(in_mask, iso_cpu_online());
}

__attribute__((constructor(101))) static void cpu_init(void)
{
	detect();
	iso_cpu_disable(getenv("ISO_CPU_DISABLE"));
	prefer_512 = detect_prefer_512();
}
