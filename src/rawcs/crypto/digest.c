/* SPDX-License-Identifier: AGPL-3.0-only */
#include "crypto/digest.h"

#include <stdio.h>
#include <string.h>

#include "common/crc32c.h"
#include "common/log.h"
#include "common/util.h"

/* ------------------------------------------------------------------ the table
 *
 * One place that knows an algorithm's names and its length, so a caller cannot get the three out
 * of step. ISO_DIGEST_NONE is deliberately in it, with nulls, rather than being a hole the lookups
 * have to index around.
 */
static const struct {
	const char *name;   /* x-amz-sdk-checksum-algorithm */
	const char *suffix; /* the x-amz-checksum-<suffix> header, when there is one */
	unsigned len;
} ALGS[ISO_DIGEST_MAX] = {
	[ISO_DIGEST_NONE] = { NULL, NULL, 0 },
	[ISO_DIGEST_CRC32] = { "CRC32", "crc32", 4 },
	[ISO_DIGEST_CRC32C] = { "CRC32C", "crc32c", 4 },
	[ISO_DIGEST_SHA1] = { "SHA1", "sha1", 20 },
	[ISO_DIGEST_SHA256] = { "SHA256", "sha256", 32 },
	[ISO_DIGEST_MD5] = { "MD5", NULL, 16 },
	[ISO_DIGEST_CRC64NVME] = { "CRC64NVME", "crc64nvme", 8 },
};

const char *iso_digest_name(iso_digest_alg alg)
{
	return alg > ISO_DIGEST_NONE && alg < ISO_DIGEST_MAX ? ALGS[alg].name : NULL;
}

const char *iso_digest_suffix(iso_digest_alg alg)
{
	return alg > ISO_DIGEST_NONE && alg < ISO_DIGEST_MAX ? ALGS[alg].suffix : NULL;
}

unsigned iso_digest_len(iso_digest_alg alg)
{
	return alg > ISO_DIGEST_NONE && alg < ISO_DIGEST_MAX ? ALGS[alg].len : 0;
}

static bool name_is(const char *s, size_t n, const char *want)
{
	size_t w = strlen(want);
	if (n != w)
		return false;
	for (size_t i = 0; i < n; i++) {
		char a = s[i], b = want[i];
		if (a >= 'A' && a <= 'Z')
			a = (char)(a - 'A' + 'a');
		if (b >= 'A' && b <= 'Z')
			b = (char)(b - 'A' + 'a');
		if (a != b)
			return false;
	}
	return true;
}

iso_digest_alg iso_digest_by_name(const char *name, size_t len)
{
	for (int a = ISO_DIGEST_NONE + 1; a < ISO_DIGEST_MAX; a++) {
		if (ALGS[a].name && name_is(name, len, ALGS[a].name))
			return (iso_digest_alg)a;
		if (ALGS[a].suffix && name_is(name, len, ALGS[a].suffix))
			return (iso_digest_alg)a;
	}
	return ISO_DIGEST_NONE;
}

/* ------------------------------------------------------------------ CRC-32/ISO-HDLC
 *
 * The reflected IEEE 802.3 polynomial, 0xEDB88320, which is what `x-amz-checksum-crc32` means and
 * what zlib's `crc32()` computes. The table is built once rather than written out: 256 entries of
 * hex in a source file is 256 chances to typo one, and the test has the published vectors.
 *
 * **Built at start, never on first use** (plan 17i-0). It used to be built by whichever call came
 * first, behind a plain flag, which is a data race the moment two threads can digest a body --
 * ThreadSanitizer reported it in the checksum tests (5a-i-g) -- and a torn read of a table half
 * written is a wrong checksum refused as BadDigest. `digest_tables_init` below runs before
 * `main`, as crc32c's and gf256's tables do, so every thread only ever reads.
 */
static uint32_t CRC32_TAB[256];

static void crc32_build(void)
{
	for (unsigned i = 0; i < 256; i++) {
		uint32_t c = i;
		for (unsigned k = 0; k < 8; k++)
			c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
		CRC32_TAB[i] = c;
	}
}

static uint32_t crc32_update(uint32_t crc, const uint8_t *p, size_t n)
{
	crc = ~crc;
	for (size_t i = 0; i < n; i++)
		crc = CRC32_TAB[(crc ^ p[i]) & 0xFF] ^ (crc >> 8);
	return ~crc;
}

/* ------------------------------------------------------------------ CRC-64/NVME
 *
 * `x-amz-checksum-crc64nvme`, which is what an SDK sends when the caller picked no algorithm
 * (section 10c-i). Rocksoft parameters: polynomial 0xad93d23594c93659, initial value and final
 * xor all ones, reflected in and out -- so the table is built from the reversed polynomial below
 * and the loop is the same shape as CRC-32's.
 *
 * It is **not** CRC-64/XZ (0x42f0e1eba9ea3693) and **not** CRC-64/Redis (0xad93d23594c935a9, one
 * nibble away). All three answer to "crc64", all three pass a test written against themselves,
 * and only one of them agrees with an S3 client -- the same trap
 * `crc32_and_crc32c_are_not_the_same_function` exists for, one algorithm along. The vectors in
 * the test come from AWS's own CRT rather than from here.
 */
#define CRC64_POLY_REFLECTED 0x9a6c9329ac4bc9b5ull

static uint64_t CRC64_TAB[256];

static void crc64_build(void)
{
	for (unsigned i = 0; i < 256; i++) {
		uint64_t c = i;
		for (unsigned k = 0; k < 8; k++)
			c = (c & 1) ? (CRC64_POLY_REFLECTED ^ (c >> 1)) : (c >> 1);
		CRC64_TAB[i] = c;
	}
}

static uint64_t crc64_update(uint64_t crc, const uint8_t *p, size_t n)
{
	crc = ~crc;
	for (size_t i = 0; i < n; i++)
		crc = CRC64_TAB[(crc ^ p[i]) & 0xFF] ^ (crc >> 8);
	return ~crc;
}

/* Both tables, before `main` and so before any thread exists. Priority 200, beside crc32c's own:
 * nothing here depends on cpu.c's detection, and nothing that runs at start digests a body. */
__attribute__((constructor(200))) static void digest_tables_init(void)
{
	crc32_build();
	crc64_build();
}

/* ------------------------------------------------------------------ MD5 (RFC 1321)
 *
 * Here because `Content-MD5` is what a decade of S3 tooling sends. It is not used to authenticate
 * anything and must not be: a client and this gateway agreeing that a transfer arrived intact is
 * the whole of what it is for.
 */
static const uint32_t MD5_K[64] = {
	0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
	0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
	0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
	0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
	0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
	0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
	0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
	0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
	0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
	0xeb86d391,
};
static const unsigned MD5_S[64] = { 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
				    5, 9,  14, 20, 5, 9,  14, 20, 5, 9,  14, 20, 5, 9,  14, 20,
				    4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
				    6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21 };

static uint32_t rotl32(uint32_t v, unsigned n) { return (v << n) | (v >> (32 - n)); }
static uint32_t rotr32(uint32_t v, unsigned n) { return (v >> n) | (v << (32 - n)); }

static uint32_t le32(const uint8_t *p)
{
	return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
	       ((uint32_t)p[3] << 24);
}
static uint32_t be32(const uint8_t *p)
{
	return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) |
	       (uint32_t)p[3];
}

static void md5_block(uint32_t *h, const uint8_t *p)
{
	uint32_t m[16];
	for (unsigned i = 0; i < 16; i++)
		m[i] = le32(p + i * 4);
	uint32_t a = h[0], b = h[1], c = h[2], d = h[3];
	for (unsigned i = 0; i < 64; i++) {
		uint32_t f;
		unsigned g;
		if (i < 16) {
			f = (b & c) | (~b & d);
			g = i;
		} else if (i < 32) {
			f = (d & b) | (~d & c);
			g = (5 * i + 1) % 16;
		} else if (i < 48) {
			f = b ^ c ^ d;
			g = (3 * i + 5) % 16;
		} else {
			f = c ^ (b | ~d);
			g = (7 * i) % 16;
		}
		f += a + MD5_K[i] + m[g];
		a = d;
		d = c;
		c = b;
		b += rotl32(f, MD5_S[i]);
	}
	h[0] += a;
	h[1] += b;
	h[2] += c;
	h[3] += d;
}

/* ------------------------------------------------------------------ SHA-1 (FIPS 180-4) */

static void sha1_block(uint32_t *h, const uint8_t *p)
{
	uint32_t w[80];
	for (unsigned i = 0; i < 16; i++)
		w[i] = be32(p + i * 4);
	for (unsigned i = 16; i < 80; i++)
		w[i] = rotl32(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);

	uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];
	for (unsigned i = 0; i < 80; i++) {
		uint32_t f, k;
		if (i < 20) {
			f = (b & c) | (~b & d);
			k = 0x5A827999;
		} else if (i < 40) {
			f = b ^ c ^ d;
			k = 0x6ED9EBA1;
		} else if (i < 60) {
			f = (b & c) | (b & d) | (c & d);
			k = 0x8F1BBCDC;
		} else {
			f = b ^ c ^ d;
			k = 0xCA62C1D6;
		}
		uint32_t t = rotl32(a, 5) + f + e + k + w[i];
		e = d;
		d = c;
		c = rotl32(b, 30);
		b = a;
		a = t;
	}
	h[0] += a;
	h[1] += b;
	h[2] += c;
	h[3] += d;
	h[4] += e;
}

/* ------------------------------------------------------------------ SHA-256 (FIPS 180-4) */

static const uint32_t SHA256_K[64] = {
	0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
	0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
	0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
	0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
	0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
	0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
	0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
	0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
	0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
	0xc67178f2,
};

static void sha256_block(uint32_t *h, const uint8_t *p)
{
	uint32_t w[64];
	for (unsigned i = 0; i < 16; i++)
		w[i] = be32(p + i * 4);
	for (unsigned i = 16; i < 64; i++) {
		uint32_t s0 = rotr32(w[i - 15], 7) ^ rotr32(w[i - 15], 18) ^ (w[i - 15] >> 3);
		uint32_t s1 = rotr32(w[i - 2], 17) ^ rotr32(w[i - 2], 19) ^ (w[i - 2] >> 10);
		w[i] = w[i - 16] + s0 + w[i - 7] + s1;
	}

	uint32_t a = h[0], b = h[1], c = h[2], d = h[3];
	uint32_t e = h[4], f = h[5], g = h[6], hh = h[7];
	for (unsigned i = 0; i < 64; i++) {
		uint32_t s1 = rotr32(e, 6) ^ rotr32(e, 11) ^ rotr32(e, 25);
		uint32_t ch = (e & f) ^ (~e & g);
		uint32_t t1 = hh + s1 + ch + SHA256_K[i] + w[i];
		uint32_t s0 = rotr32(a, 2) ^ rotr32(a, 13) ^ rotr32(a, 22);
		uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
		uint32_t t2 = s0 + maj;
		hh = g;
		g = f;
		f = e;
		e = d + t1;
		d = c;
		c = b;
		b = a;
		a = t1 + t2;
	}
	h[0] += a;
	h[1] += b;
	h[2] += c;
	h[3] += d;
	h[4] += e;
	h[5] += f;
	h[6] += g;
	h[7] += hh;
}

/* ------------------------------------------------------------------ the streaming interface */

static void compress_block(iso_digest *d, const uint8_t *p)
{
	switch (d->alg) {
	case ISO_DIGEST_MD5: md5_block(d->h, p); break;
	case ISO_DIGEST_SHA1: sha1_block(d->h, p); break;
	case ISO_DIGEST_SHA256: sha256_block(d->h, p); break;
	default: break;
	}
}

void iso_digest_init(iso_digest *d, iso_digest_alg alg)
{
	memset(d, 0, sizeof *d);
	d->alg = alg;
	switch (alg) {
	case ISO_DIGEST_MD5:
		d->h[0] = 0x67452301;
		d->h[1] = 0xefcdab89;
		d->h[2] = 0x98badcfe;
		d->h[3] = 0x10325476;
		break;
	case ISO_DIGEST_SHA1:
		d->h[0] = 0x67452301;
		d->h[1] = 0xEFCDAB89;
		d->h[2] = 0x98BADCFE;
		d->h[3] = 0x10325476;
		d->h[4] = 0xC3D2E1F0;
		break;
	case ISO_DIGEST_SHA256:
		d->h[0] = 0x6a09e667;
		d->h[1] = 0xbb67ae85;
		d->h[2] = 0x3c6ef372;
		d->h[3] = 0xa54ff53a;
		d->h[4] = 0x510e527f;
		d->h[5] = 0x9b05688c;
		d->h[6] = 0x1f83d9ab;
		d->h[7] = 0x5be0cd19;
		break;
	default:
		break;
	}
}

void iso_digest_update(iso_digest *d, const void *buf, size_t len)
{
	const uint8_t *p = buf;
	d->len += len;

	if (d->alg == ISO_DIGEST_CRC32) {
		d->crc = crc32_update(d->crc, p, len);
		return;
	}
	if (d->alg == ISO_DIGEST_CRC32C) {
		d->crc = iso_crc32c(d->crc, p, len);
		return;
	}
	if (d->alg == ISO_DIGEST_CRC64NVME) {
		d->crc64 = crc64_update(d->crc64, p, len);
		return;
	}
	if (d->alg == ISO_DIGEST_NONE || d->alg >= ISO_DIGEST_MAX)
		return;

	/* Finish the partial block first, then whole blocks straight from the caller's buffer,
	 * then keep whatever is left over. */
	if (d->used) {
		unsigned want = 64 - d->used;
		unsigned take = len < want ? (unsigned)len : want;
		memcpy(d->block + d->used, p, take);
		d->used += take;
		p += take;
		len -= take;
		if (d->used < 64)
			return;
		compress_block(d, d->block);
		d->used = 0;
	}
	while (len >= 64) {
		compress_block(d, p);
		p += 64;
		len -= 64;
	}
	if (len) {
		memcpy(d->block, p, len);
		d->used = (unsigned)len;
	}
}

void iso_digest_final(iso_digest *d, uint8_t *out)
{
	if (d->alg == ISO_DIGEST_CRC32 || d->alg == ISO_DIGEST_CRC32C) {
		/* Big-endian, which is how S3 spells a checksum before base64 -- the same order a
		 * person reads the hex in. */
		out[0] = (uint8_t)(d->crc >> 24);
		out[1] = (uint8_t)(d->crc >> 16);
		out[2] = (uint8_t)(d->crc >> 8);
		out[3] = (uint8_t)d->crc;
		return;
	}
	if (d->alg == ISO_DIGEST_CRC64NVME) {
		for (unsigned i = 0; i < 8; i++)
			out[i] = (uint8_t)(d->crc64 >> (56 - 8 * i));
		return;
	}
	if (d->alg == ISO_DIGEST_NONE || d->alg >= ISO_DIGEST_MAX)
		return;

	/* One 0x80 byte, zeros, then the length in bits -- little-endian for MD5, big-endian for
	 * both SHA functions, which is the only place the three padding rules differ. */
	uint64_t bits = d->len * 8;
	uint8_t pad[128];
	memset(pad, 0, sizeof pad);
	pad[0] = 0x80;
	unsigned rest = (unsigned)(d->len % 64);
	unsigned padlen = rest < 56 ? 56 - rest : 120 - rest;
	iso_digest_update(d, pad, padlen);

	uint8_t tail[8];
	if (d->alg == ISO_DIGEST_MD5)
		for (unsigned i = 0; i < 8; i++)
			tail[i] = (uint8_t)(bits >> (8 * i));
	else
		for (unsigned i = 0; i < 8; i++)
			tail[i] = (uint8_t)(bits >> (56 - 8 * i));
	iso_digest_update(d, tail, 8);

	unsigned words = d->alg == ISO_DIGEST_MD5 ? 4 : d->alg == ISO_DIGEST_SHA1 ? 5 : 8;
	for (unsigned i = 0; i < words; i++) {
		if (d->alg == ISO_DIGEST_MD5) {
			out[i * 4 + 0] = (uint8_t)d->h[i];
			out[i * 4 + 1] = (uint8_t)(d->h[i] >> 8);
			out[i * 4 + 2] = (uint8_t)(d->h[i] >> 16);
			out[i * 4 + 3] = (uint8_t)(d->h[i] >> 24);
		} else {
			out[i * 4 + 0] = (uint8_t)(d->h[i] >> 24);
			out[i * 4 + 1] = (uint8_t)(d->h[i] >> 16);
			out[i * 4 + 2] = (uint8_t)(d->h[i] >> 8);
			out[i * 4 + 3] = (uint8_t)d->h[i];
		}
	}
}

void iso_digest_buf(iso_digest_alg alg, const void *buf, size_t len, uint8_t *out)
{
	iso_digest d;
	iso_digest_init(&d, alg);
	iso_digest_update(&d, buf, len);
	iso_digest_final(&d, out);
}

/* ------------------------------------------------------------------ combining CRCs (plan 10c-vii)
 *
 * The method is zlib's `crc32_combine`, generalised to the three widths S3 uses. A reflected CRC
 * is a polynomial over GF(2) held with x^0 in the top bit, and appending B to A multiplies A's
 * remainder by x^(8|B|) modulo P before adding B's:
 *
 *	crc(A||B) = (crc(A) * x^(8|B|) mod P) xor crc(B)
 *
 * The all-ones initial value and final xor that all three CRCs use cancel out of that identity,
 * which is why zlib's form serves CRC-32C and CRC-64/NVME unchanged; a CRC whose init and xorout
 * differed would not combine this simply, and none of S3's does. x^(8|B|) is the product of
 * x^(2^k) over the set bits k of 8|B|, so a table of x^(2^k) by repeated squaring covers any
 * 64-bit length. zlib keeps 32 entries and indexes them modulo 32, which relies on a property of
 * the CRC-32 polynomial; the full 67 here assume nothing of P.
 */

bool iso_digest_combinable(iso_digest_alg alg)
{
	return alg == ISO_DIGEST_CRC32 || alg == ISO_DIGEST_CRC32C || alg == ISO_DIGEST_CRC64NVME;
}

/*
 * crc_mulmod
 *		a * b mod P, both reflected, for a CRC of `top`'s width (top = x^0 = the top bit).
 *
 * `a` is a power of x here and never zero, but a zero would loop for ever below, so it is
 * answered first rather than trusted.
 */
static uint64_t crc_mulmod(uint64_t a, uint64_t b, uint64_t poly, uint64_t top)
{
	if (!a)
		return 0;
	uint64_t m = top, p = 0;
	for (;;) {
		if (a & m) {
			p ^= b;
			if ((a & (m - 1)) == 0)
				break;
		}
		m >>= 1;
		b = (b & 1) ? (b >> 1) ^ poly : b >> 1;
	}
	return p;
}

void iso_crc_combine_init(iso_crc_combiner *c, iso_digest_alg alg)
{
	memset(c, 0, sizeof *c);
	c->alg = alg;
	switch (alg) {
	case ISO_DIGEST_CRC32: c->width = 32; c->poly = 0xEDB88320u; break;
	case ISO_DIGEST_CRC32C: c->width = 32; c->poly = 0x82F63B78u; break;
	case ISO_DIGEST_CRC64NVME: c->width = 64; c->poly = CRC64_POLY_REFLECTED; break;
	default: ISO_ASSERT(!"a combiner for an algorithm that does not combine"); return;
	}
	uint64_t top = 1ull << (c->width - 1);
	c->pow[0] = top >> 1; /* x^1 */
	for (unsigned k = 1; k < ISO_CRC_POW_MAX; k++)
		c->pow[k] = crc_mulmod(c->pow[k - 1], c->pow[k - 1], c->poly, top);
}

/* x^(8 * len) mod P, from the table: the product of x^(2^(k+3)) over the set bits k of len. */
static uint64_t crc_shift(const iso_crc_combiner *c, uint64_t len)
{
	uint64_t top = 1ull << (c->width - 1);
	uint64_t p = top; /* x^0 */
	for (unsigned k = 0; len; k++, len >>= 1)
		if (len & 1)
			p = crc_mulmod(c->pow[k + 3], p, c->poly, top);
	return p;
}

void iso_crc_combine_add(iso_crc_combiner *c, const uint8_t *crc, uint64_t len)
{
	unsigned n = c->width / 8;
	uint64_t v = 0;
	for (unsigned i = 0; i < n; i++)
		v = (v << 8) | crc[i];
	if (!c->have_last || c->last_len != len) {
		c->last_shift = crc_shift(c, len);
		c->last_len = len;
		c->have_last = true;
	}
	uint64_t top = 1ull << (c->width - 1);
	c->crc = crc_mulmod(c->last_shift, c->crc, c->poly, top) ^ v;
	c->len += len;
}

void iso_crc_combine_final(const iso_crc_combiner *c, uint8_t *out)
{
	unsigned n = c->width / 8;
	for (unsigned i = 0; i < n; i++)
		out[i] = (uint8_t)(c->crc >> (8 * (n - 1 - i)));
}

/* ------------------------------------------------------------------ HMAC, and SigV4's key */

void iso_hmac_sha256(const void *key, size_t key_len, const void *data, size_t len,
		     uint8_t out[ISO_HMAC_SHA256_LEN])
{
	/* RFC 2104. The case that catches implementations is a key longer than the block: it is
	 * *hashed* first, not truncated, and a version that truncates agrees with nobody. */
	uint8_t k[64];
	memset(k, 0, sizeof k);
	if (key_len > sizeof k)
		iso_digest_buf(ISO_DIGEST_SHA256, key, key_len, k);
	else
		memcpy(k, key, key_len);

	uint8_t pad[64];
	for (unsigned i = 0; i < sizeof k; i++)
		pad[i] = k[i] ^ 0x36;
	iso_digest d;
	iso_digest_init(&d, ISO_DIGEST_SHA256);
	iso_digest_update(&d, pad, sizeof pad);
	iso_digest_update(&d, data, len);
	uint8_t inner[ISO_HMAC_SHA256_LEN];
	iso_digest_final(&d, inner);

	for (unsigned i = 0; i < sizeof k; i++)
		pad[i] = k[i] ^ 0x5c;
	iso_digest_init(&d, ISO_DIGEST_SHA256);
	iso_digest_update(&d, pad, sizeof pad);
	iso_digest_update(&d, inner, sizeof inner);
	iso_digest_final(&d, out);

	/* The key is somebody's credential and this frame is about to be reused. */
	memset(k, 0, sizeof k);
	memset(pad, 0, sizeof pad);
	memset(inner, 0, sizeof inner);
}

void iso_sigv4_signing_key(const char *secret, const char *date, const char *region,
			   const char *service, uint8_t out[ISO_HMAC_SHA256_LEN])
{
	char first[8 + 128];
	int n = snprintf(first, sizeof first, "AWS4%s", secret);
	uint8_t k[ISO_HMAC_SHA256_LEN];
	iso_hmac_sha256(first, (size_t)n, date, strlen(date), k);
	iso_hmac_sha256(k, sizeof k, region, strlen(region), k);
	iso_hmac_sha256(k, sizeof k, service, strlen(service), k);
	iso_hmac_sha256(k, sizeof k, "aws4_request", 12, out);
	memset(first, 0, sizeof first);
	memset(k, 0, sizeof k);
}

/* ------------------------------------------------------------------ base64 */

static const char B64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

static int b64_value(char c)
{
	if (c >= 'A' && c <= 'Z')
		return c - 'A';
	if (c >= 'a' && c <= 'z')
		return c - 'a' + 26;
	if (c >= '0' && c <= '9')
		return c - '0' + 52;
	if (c == '+')
		return 62;
	if (c == '/')
		return 63;
	return -1;
}

bool iso_base64_decode(const char *text, size_t len, uint8_t *out, size_t cap, size_t *out_len)
{
	*out_len = 0;
	if (len == 0 || len % 4)
		return false;

	/* The padding, judged before anything is decoded: it is only ever the last one or two
	 * characters, and `A=A=` is not a shorter encoding of anything. */
	size_t pad = 0;
	if (text[len - 1] == '=')
		pad = text[len - 2] == '=' ? 2 : 1;
	if (len / 4 * 3 - pad > cap)
		return false;

	for (size_t i = 0; i < len; i += 4) {
		int v[4];
		for (unsigned k = 0; k < 4; k++) {
			char c = text[i + k];
			bool last_group = i + 4 == len;
			if (c == '=') {
				/* Only in the final group, and only in the last one or two slots. */
				if (!last_group || k < 2 || (k == 2 && pad != 2) ||
				    (k == 3 && pad == 0))
					return false;
				v[k] = 0;
				continue;
			}
			if (last_group && ((k == 2 && pad == 2) || (k == 3 && pad >= 1)))
				return false; /* padding was promised here and is not there */
			v[k] = b64_value(c);
			if (v[k] < 0)
				return false;
		}
		uint32_t triple = ((uint32_t)v[0] << 18) | ((uint32_t)v[1] << 12) |
				  ((uint32_t)v[2] << 6) | (uint32_t)v[3];
		unsigned n = 3 - (i + 4 == len ? (unsigned)pad : 0);
		for (unsigned k = 0; k < n; k++)
			out[(*out_len)++] = (uint8_t)(triple >> (16 - 8 * k));
	}
	return true;
}

bool iso_base64_encode(const void *buf, size_t len, char *out, size_t cap)
{
	if (cap < ISO_BASE64_ENCODED_LEN(len))
		return false;
	const uint8_t *p = buf;
	size_t o = 0;
	for (size_t i = 0; i < len; i += 3) {
		unsigned have = len - i < 3 ? (unsigned)(len - i) : 3;
		uint32_t triple = (uint32_t)p[i] << 16;
		if (have > 1)
			triple |= (uint32_t)p[i + 1] << 8;
		if (have > 2)
			triple |= p[i + 2];
		out[o++] = B64[(triple >> 18) & 0x3F];
		out[o++] = B64[(triple >> 12) & 0x3F];
		out[o++] = have > 1 ? B64[(triple >> 6) & 0x3F] : '=';
		out[o++] = have > 2 ? B64[triple & 0x3F] : '=';
	}
	out[o] = '\0';
	return true;
}
