/* SPDX-License-Identifier: AGPL-3.0-only */
/* xoshiro256** -- fast, non-cryptographic, deterministically seedable.
 *
 * Two uses in the daemon, and the difference matters:
 *
 *   - Placement (section 8) seeds a generator from blake3(version_id||seg) so that every node
 *     computing a placement for the same segment reaches the same answer. That reproducibility is
 *     load-bearing, so the algorithm and the seeding must never change silently.
 *   - Jitter (discovery intervals, election timeouts, retry backoff) where only the distribution
 *     matters.
 *
 * For nonces, session keys and uuids use iso_random_bytes() instead: this generator's state is
 * recoverable from its output.
 */
#ifndef ISO_COMMON_RNG_H
#define ISO_COMMON_RNG_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
	uint64_t s[4];
} iso_rng;

/* Seed from a single 64-bit value through SplitMix64, so even seed 0 or 1 gives good state. */
void iso_rng_seed(iso_rng *r, uint64_t seed);

/* Seed from arbitrary bytes (e.g. a 32-byte blake3 digest). */
void iso_rng_seed_bytes(iso_rng *r, const void *buf, size_t len);

/* Seed from the kernel CSPRNG, for jitter that should differ between processes. */
void iso_rng_seed_random(iso_rng *r);

uint64_t iso_rng_u64(iso_rng *r);

/* Uniform in [0, n) without modulo bias (Lemire's multiply-shift rejection method). n must be
 * greater than 0. */
uint64_t iso_rng_below(iso_rng *r, uint64_t n);

/* Uniform in [lo, hi], inclusive. */
static inline uint64_t iso_rng_range(iso_rng *r, uint64_t lo, uint64_t hi)
{
	return lo + iso_rng_below(r, hi - lo + 1);
}

/* Uniform in [0, 1) with 53 bits of resolution. */
double iso_rng_double(iso_rng *r);

/* True with probability `p`. */
static inline bool iso_rng_chance(iso_rng *r, double p)
{
	return iso_rng_double(r) < p;
}

void iso_rng_fill(iso_rng *r, void *buf, size_t len);

/* `base` scaled by a factor uniformly drawn from [1-jitter, 1+jitter]. Used for the 2 s +-20 %
 * discovery interval and randomised election timeouts. */
uint64_t iso_rng_jitter(iso_rng *r, uint64_t base, double jitter);

/* Fisher-Yates shuffle of `n` elements of `size` bytes. */
void iso_rng_shuffle(iso_rng *r, void *base, size_t n, size_t size);

/* Advance the state by 2^128 calls: gives a non-overlapping stream for another thread. */
void iso_rng_jump(iso_rng *r);

#endif /* ISO_COMMON_RNG_H */
