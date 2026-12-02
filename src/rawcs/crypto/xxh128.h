/* SPDX-License-Identifier: AGPL-3.0-only */
/* XXH128: the check a GET makes of each segment it serves (PLAN 17i-6a).
 *
 * BLAKE3 stays what it is everywhere else -- the ETag, the content address, the chunk record's
 * digest, the scrub's check, the MAC (crypto/hash.h). This is a second digest of exactly the same
 * bytes as a segment's BLAKE3 (the segment's stored bytes, before coding), recorded beside it in the
 * manifest, for one job: telling a GET whether the segment it assembled is the one that was
 * written, at a fraction of BLAKE3's cost on this hardware. The user's decision, made with the
 * numbers in hand: a random corruption gets past it with probability 2^-128 per corrupted segment,
 * and it is NOT collision-resistant -- someone who can write chunk files but not the metadata can
 * forge a segment it accepts. The scrub's BLAKE3 of every record still finds that.
 *
 * The vendored library is xxHash 0.8.3 (third_party/xxhash, BSD-2, unmodified); XXH3 and XXH128
 * output has been frozen since 0.8.0 and is the same on every platform and every SIMD path, which
 * is what lets a digest written by one node be checked by another. It is built for the baseline
 * the whole tree is (`-march=x86-64-v2`), which is the SSE2 kernel; there is no runtime dispatch,
 * because this host has no AVX2 and the release binary must run where it is copied.
 *
 * Stored in the canonical form xxHash defines: the high 64 bits then the low 64, each big-endian.
 * All zero means "not recorded" wherever a digest is stored (manifest.h says why that is safe).
 */
#ifndef ISO_CRYPTO_XXH128_H
#define ISO_CRYPTO_XXH128_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define ISO_XXH128_LEN 16

typedef struct {
	uint8_t b[ISO_XXH128_LEN];
} iso_xxh128;

/* One-shot, seed 0. */
void iso_xxh128_buf(iso_xxh128 *out, const void *buf, size_t len);

/* The same digest of the bytes of `n` buffers laid end to end, without laying them end to end:
 * XXH3's streaming state, which by xxHash's definition gives exactly what the one-shot gives over
 * the concatenation, wherever the cuts fall (PLAN 17i-6a (c): a segment checked over its shards
 * where they arrived). A buffer of length zero adds nothing; `n` zero is the digest of nothing. */
void iso_xxh128_pieces(iso_xxh128 *out, const void *const *bufs, const size_t *lens, unsigned n);

static inline bool iso_xxh128_eq(const iso_xxh128 *a, const iso_xxh128 *b)
{
	return __builtin_memcmp(a->b, b->b, ISO_XXH128_LEN) == 0;
}

/* Whether nothing was recorded. */
static inline bool iso_xxh128_is_zero(const iso_xxh128 *x)
{
	uint64_t a, b;
	__builtin_memcpy(&a, x->b, sizeof a);
	__builtin_memcpy(&b, x->b + 8, sizeof b);
	return (a | b) == 0;
}

#endif /* ISO_CRYPTO_XXH128_H */
