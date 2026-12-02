/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/crc32c.h"

#if defined(__x86_64__) || defined(__i386__)
#include <nmmintrin.h>
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/cpu.h"
#include "common/util.h"

/* ------------------------------------------------------------------ table kernel
 *
 * Slicing-by-8: eight bytes per iteration off eight 256-entry tables. The tables are generated
 * once from the reflected polynomial rather than checked in, which keeps the source honest about
 * where the constants come from and costs ~10 us at start-up.
 */

#define CRC32C_POLY_REFLECTED 0x82f63b78u

static uint32_t crc_table[8][256];

static void crc_table_init(void)
{
	for (unsigned n = 0; n < 256; n++) {
		uint32_t c = n;
		for (unsigned k = 0; k < 8; k++)
			c = (c & 1) ? (c >> 1) ^ CRC32C_POLY_REFLECTED : c >> 1;
		crc_table[0][n] = c;
	}
	for (unsigned n = 0; n < 256; n++) {
		uint32_t c = crc_table[0][n];
		for (unsigned k = 1; k < 8; k++) {
			c = crc_table[0][c & 0xff] ^ (c >> 8);
			crc_table[k][n] = c;
		}
	}
}

uint32_t iso_crc32c_sw(uint32_t crc, const void *buf, size_t len)
{
	const unsigned char *p = buf;
	crc = ~crc;

	while (len && ((uintptr_t)p & 7)) {
		crc = crc_table[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);
		len--;
	}

	while (len >= 8) {
		uint64_t v;
		memcpy(&v, p, sizeof v);
		v ^= crc;
		crc = crc_table[7][v & 0xff] ^ crc_table[6][(v >> 8) & 0xff] ^
		      crc_table[5][(v >> 16) & 0xff] ^ crc_table[4][(v >> 24) & 0xff] ^
		      crc_table[3][(v >> 32) & 0xff] ^ crc_table[2][(v >> 40) & 0xff] ^
		      crc_table[1][(v >> 48) & 0xff] ^ crc_table[0][(v >> 56) & 0xff];
		p += 8;
		len -= 8;
	}

	while (len--)
		crc = crc_table[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);

	return ~crc;
}

/* ------------------------------------------------------------------ SSE4.2 kernel
 *
 * -march=x86-64-v2 guarantees the crc32 instruction, so no target attribute is needed. This is a
 * straight serial chain: one crc32q per 8 bytes, ~3 cycle latency each. The three-way split that
 * uses PCLMULQDQ to recombine parallel chains is worth roughly 3x on long buffers, but our
 * buffers are 128-byte headers and 4 KiB pages where the setup would dominate; bench_crc32c
 * measures both sizes so the decision can be revisited with numbers.
 */
#if defined(__x86_64__) || defined(__i386__)
__attribute__((target("sse4.2")))
uint32_t iso_crc32c_hw(uint32_t crc, const void *buf, size_t len)
{
	const unsigned char *p = buf;
	uint64_t c = ~crc;

	while (len && ((uintptr_t)p & 7)) {
		c = _mm_crc32_u8((uint32_t)c, *p++);
		len--;
	}

	while (len >= 8) {
		uint64_t v;
		memcpy(&v, p, sizeof v);
		c = _mm_crc32_u64(c, v);
		p += 8;
		len -= 8;
	}

	if (len >= 4) {
		uint32_t v;
		memcpy(&v, p, sizeof v);
		c = _mm_crc32_u32((uint32_t)c, v);
		p += 4;
		len -= 4;
	}
	if (len >= 2) {
		uint16_t v;
		memcpy(&v, p, sizeof v);
		c = _mm_crc32_u16((uint32_t)c, v);
		p += 2;
		len -= 2;
	}
	if (len)
		c = _mm_crc32_u8((uint32_t)c, *p);

	return ~(uint32_t)c;
}
#else
uint32_t iso_crc32c_hw(uint32_t crc, const void *buf, size_t len)
{
	return iso_crc32c_sw(crc, buf, len);
}
#endif

/* ------------------------------------------------------------------ dispatch */

static uint32_t (*crc_impl)(uint32_t, const void *, size_t) = iso_crc32c_sw;
static const char *crc_impl_name = "table";

uint32_t iso_crc32c(uint32_t crc, const void *buf, size_t len)
{
	return crc_impl(crc, buf, len);
}

const char *iso_crc32c_impl(void)
{
	return crc_impl_name;
}

void iso_crc32c_use(const iso_crc32c_kernel *k)
{
	crc_impl = k ? k->fn : iso_crc32c_sw;
	crc_impl_name = k ? k->name : "table";
}

size_t iso_crc32c_ladder(iso_crc32c_kernel *out)
{
	const iso_crc32c_kernel all[] = {
		{ "sse42", iso_crc32c_hw, iso_cpu_has(ISO_CPU_SSE42) },
		{ "table", iso_crc32c_sw, true },
	};
	ISO_STATIC_ASSERT(ISO_ARRAY_LEN(all) == ISO_CRC32C_MAX_KERNELS,
			  "the ladder and ISO_CRC32C_MAX_KERNELS disagree");
	size_t n = 0;
	for (size_t i = 0; i < ISO_ARRAY_LEN(all); i++)
		if (all[i].available)
			out[n++] = all[i];
	return n;
}

/* ------------------------------------------------------------------ the check (section 26k) */

#define CRC_CHECK_SHORT 257
#define CRC_CHECK_LONG (64u * 1024u + 3u)

/* RFC 3720 appendix B.4, and the check value every CRC catalogue gives for "123456789". */
static bool crc_known_answers(const iso_crc32c_kernel *k, iso_kcheck *out)
{
	uint8_t v[32];
	struct {
		const char *what;
		uint32_t want;
	} cases[5] = { { "32 bytes of zero", 0x8a9136aau },
		       { "32 bytes of 0xff", 0x62a8ab43u },
		       { "32 ascending bytes", 0x46dd794eu },
		       { "32 descending bytes", 0x113fdb5cu },
		       { "\"123456789\"", 0xe3069283u } };
	for (unsigned i = 0; i < ISO_ARRAY_LEN(cases); i++) {
		size_t len = 32;
		for (unsigned j = 0; j < 32; j++)
			v[j] = i == 0 ? 0 : i == 1 ? 0xff : i == 2 ? (uint8_t)j : (uint8_t)(31 - j);
		if (i == 4) {
			memcpy(v, "123456789", 9);
			len = 9;
		}
		uint32_t got = k->fn(0, v, len);
		if (got != cases[i].want) {
			if (!out->why[0])
				snprintf(out->why, sizeof out->why,
					 "the %s crc32c kernel gives 0x%08x for %s, and RFC 3720 "
					 "says 0x%08x",
					 k->name, got, cases[i].what, cases[i].want);
			return false;
		}
	}
	return true;
}

static bool crc_disagrees(const iso_crc32c_kernel *k, const iso_crc32c_kernel *ref, uint32_t got,
			  uint32_t want, size_t len, size_t off, iso_kcheck *out)
{
	if (got == want)
		return false;
	if (!out->why[0])
		snprintf(out->why, sizeof out->why,
			 "the %s crc32c kernel disagrees with the %s one: %zu bytes at offset %zu give "
			 "0x%08x and not 0x%08x",
			 k->name, ref->name, len, off, got, want);
	return true;
}

static bool crc_check_kernel(const iso_crc32c_kernel *k, const iso_crc32c_kernel *ref,
			     const uint8_t *buf, iso_kcheck *out)
{
	if (!crc_known_answers(k, out))
		return false;
	for (size_t off = 0; off < 8; off++)
		for (size_t len = 0; len <= CRC_CHECK_SHORT; len++)
			if (crc_disagrees(k, ref, k->fn(0, buf + off, len), ref->fn(0, buf + off, len),
					  len, off, out))
				return false;
	if (crc_disagrees(k, ref, k->fn(0, buf + 5, CRC_CHECK_LONG),
			  ref->fn(0, buf + 5, CRC_CHECK_LONG), CRC_CHECK_LONG, 5, out))
		return false;
	/* A running CRC, carried across a split that leaves the second call unaligned. */
	uint32_t whole = ref->fn(0, buf, 4099);
	uint32_t split = k->fn(k->fn(0, buf, 1027), buf + 1027, 4099 - 1027);
	return !crc_disagrees(k, ref, split, whole, 4099, 1027, out);
}

void iso_crc32c_check(const iso_crc32c_kernel *k, size_t n, iso_kcheck *out)
{
	uint64_t t0 = iso_now_ns();
	memset(out, 0, sizeof *out);
	static const iso_crc32c_kernel table = { "table", iso_crc32c_sw, true };
	/* The last entry is the reference, as the ladder puts the table last. */
	const iso_crc32c_kernel *ref = n ? &k[n - 1] : &table;
	iso_strlcpy(out->family, "crc32c", sizeof out->family);
	iso_strlcpy(out->reference, ref->name, sizeof out->reference);
	iso_strlcpy(out->preferred, n ? k[0].name : ref->name, sizeof out->preferred);
	out->chosen_index = n ? (unsigned)(n - 1) : 0;

	if (!crc_known_answers(ref, out)) {
		/* Nothing can be held to a reference that is itself wrong. */
		out->reference_failed = true;
		iso_strlcpy(out->failed[out->n_failed++], ref->name, sizeof out->failed[0]);
	} else {
		uint8_t *buf = iso_xmalloc(CRC_CHECK_LONG + 64);
		uint64_t seed = 0x2545f4914f6cdd1dull;
		for (size_t i = 0; i < CRC_CHECK_LONG + 64; i++) {
			seed ^= seed << 13;
			seed ^= seed >> 7;
			seed ^= seed << 17;
			buf[i] = (uint8_t)(seed >> 24);
		}
		for (size_t i = 0; i + 1 < n; i++) {
			out->n_checked++;
			if (crc_check_kernel(&k[i], ref, buf, out)) {
				out->chosen_index = (unsigned)i;
				break;
			}
			if (out->n_failed < ISO_KCHECK_MAX)
				iso_strlcpy(out->failed[out->n_failed++], k[i].name,
					    sizeof out->failed[0]);
		}
		free(buf);
	}
	if (n && out->chosen_index == n - 1)
		out->n_checked++; /* the reference, held to its published answers */
	iso_strlcpy(out->chosen, n ? k[out->chosen_index].name : ref->name, sizeof out->chosen);
	out->ns = iso_now_ns() - t0;
}

/* Priority 200 runs after cpu.c's constructor(101): GCC calls prioritised constructors in
 * increasing order, and all of them before unprioritised ones. The top of the ladder, unchecked,
 * as gf256's constructor does: `isod` checks before it serves. */
__attribute__((constructor(200))) static void crc32c_init(void)
{
	crc_table_init();
	iso_crc32c_kernel ladder[ISO_CRC32C_MAX_KERNELS];
	iso_crc32c_use(iso_crc32c_ladder(ladder) ? &ladder[0] : NULL);
}
