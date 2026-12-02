/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/rng.h"

#include <string.h>

#include "common/util.h"

static inline uint64_t rotl(uint64_t x, int k)
{
	return (x << k) | (x >> (64 - k));
}

/* SplitMix64: turns a single value into well-mixed state so that consecutive seeds (0, 1, 2)
 * produce unrelated streams. */
static uint64_t splitmix64(uint64_t *state)
{
	uint64_t z = (*state += 0x9e3779b97f4a7c15ULL);
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
	z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
	return z ^ (z >> 31);
}

void iso_rng_seed(iso_rng *r, uint64_t seed)
{
	uint64_t sm = seed;
	for (int i = 0; i < 4; i++)
		r->s[i] = splitmix64(&sm);
	/* An all-zero state is a fixed point of xoshiro; splitmix64 never produces it from four
	 * draws, but the invariant is cheap to guarantee. */
	if (!(r->s[0] | r->s[1] | r->s[2] | r->s[3]))
		r->s[0] = 0x9e3779b97f4a7c15ULL;
}

void iso_rng_seed_bytes(iso_rng *r, const void *buf, size_t len)
{
	/* Fold the input into a single value with FNV-1a, then expand through SplitMix64. Callers
	 * that need the full entropy of a 32-byte digest pass the digest here; folding is fine
	 * because placement only needs reproducibility and a good spread, not collision
	 * resistance. */
	const unsigned char *p = buf;
	uint64_t h = 0xcbf29ce484222325ULL;
	for (size_t i = 0; i < len; i++) {
		h ^= p[i];
		h *= 0x100000001b3ULL;
	}
	iso_rng_seed(r, h);
}

void iso_rng_seed_random(iso_rng *r)
{
	iso_random_bytes(r->s, sizeof r->s);
	if (!(r->s[0] | r->s[1] | r->s[2] | r->s[3]))
		r->s[0] = 0x9e3779b97f4a7c15ULL;
}

uint64_t iso_rng_u64(iso_rng *r)
{
	uint64_t *s = r->s;
	const uint64_t result = rotl(s[1] * 5, 7) * 9;
	const uint64_t t = s[1] << 17;

	s[2] ^= s[0];
	s[3] ^= s[1];
	s[1] ^= s[2];
	s[0] ^= s[3];
	s[2] ^= t;
	s[3] = rotl(s[3], 45);

	return result;
}

uint64_t iso_rng_below(iso_rng *r, uint64_t n)
{
	if (n <= 1)
		return 0;

	/* Lemire: multiply into the high half and reject the short interval that would bias the
	 * result. The rejection branch is taken with probability < n/2^64. */
	__uint128_t m = (__uint128_t)iso_rng_u64(r) * (__uint128_t)n;
	uint64_t low = (uint64_t)m;
	if (low < n) {
		uint64_t threshold = (uint64_t)(-n) % n;
		while (low < threshold) {
			m = (__uint128_t)iso_rng_u64(r) * (__uint128_t)n;
			low = (uint64_t)m;
		}
	}
	return (uint64_t)(m >> 64);
}

double iso_rng_double(iso_rng *r)
{
	/* Top 53 bits scaled to [0,1): the standard construction for IEEE doubles. */
	return (double)(iso_rng_u64(r) >> 11) * 0x1.0p-53;
}

void iso_rng_fill(iso_rng *r, void *buf, size_t len)
{
	unsigned char *p = buf;
	while (len >= 8) {
		uint64_t v = iso_rng_u64(r);
		memcpy(p, &v, 8);
		p += 8;
		len -= 8;
	}
	if (len) {
		uint64_t v = iso_rng_u64(r);
		memcpy(p, &v, len);
	}
}

uint64_t iso_rng_jitter(iso_rng *r, uint64_t base, double jitter)
{
	if (jitter <= 0.0)
		return base;
	double factor = 1.0 + jitter * (2.0 * iso_rng_double(r) - 1.0);
	if (factor < 0.0)
		factor = 0.0;
	return (uint64_t)((double)base * factor);
}

void iso_rng_shuffle(iso_rng *r, void *base, size_t n, size_t size)
{
	unsigned char *a = base;
	unsigned char tmp[64];
	for (size_t i = n; i > 1; i--) {
		size_t j = (size_t)iso_rng_below(r, i);
		if (j == i - 1)
			continue;
		unsigned char *x = a + (i - 1) * size, *y = a + j * size;
		size_t left = size;
		while (left) {
			size_t chunk = ISO_MIN(left, sizeof tmp);
			memcpy(tmp, x, chunk);
			memcpy(x, y, chunk);
			memcpy(y, tmp, chunk);
			x += chunk;
			y += chunk;
			left -= chunk;
		}
	}
}

void iso_rng_jump(iso_rng *r)
{
	static const uint64_t JUMP[] = { 0x180ec6d33cfd0abaULL, 0xd5a61266f0c9392cULL,
					 0xa9582618e03fc9aaULL, 0x39abdc4529b1661cULL };
	uint64_t s0 = 0, s1 = 0, s2 = 0, s3 = 0;
	for (size_t i = 0; i < ISO_ARRAY_LEN(JUMP); i++) {
		for (int b = 0; b < 64; b++) {
			if (JUMP[i] & (1ULL << b)) {
				s0 ^= r->s[0];
				s1 ^= r->s[1];
				s2 ^= r->s[2];
				s3 ^= r->s[3];
			}
			(void)iso_rng_u64(r);
		}
	}
	r->s[0] = s0;
	r->s[1] = s1;
	r->s[2] = s2;
	r->s[3] = s3;
}
