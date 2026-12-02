/* SPDX-License-Identifier: AGPL-3.0-only */
/* BLAKE3 wrapper.
 *
 * BLAKE3 is the integrity backbone of the store, in four distinct roles:
 *
 *   - per-chunk: the full digest of every shard payload sits in its chunk record header, so a
 *     device can detect its own bitrot during scrub without asking anyone.
 *   - per-shard, in the manifest: `shard_hash64`, the first 8 bytes of the shard digest. It names
 *     *which* shard is bad, so a reader repairs by decoding once instead of trying every
 *     C(k+m, k) combination (section 9a).
 *   - per-segment and per-object: the end-to-end guarantee handed to the client as the ETag.
 *   - keyed, as a MAC: frame authentication and the cluster handshake (section 4).
 *
 * Everything here delegates to the official implementation in third_party/blake3, which selects
 * an SSE2/SSE4.1/AVX2/AVX-512 kernel at runtime.
 */
#ifndef ISO_CRYPTO_HASH_H
#define ISO_CRYPTO_HASH_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "blake3/blake3.h"
#include "common/kcheck.h"

#define ISO_HASH_LEN 32
#define ISO_HASH_HEX_LEN 65 /* 64 characters plus NUL */
#define ISO_HASH_KEY_LEN 32

typedef struct {
	uint8_t b[ISO_HASH_LEN];
} iso_hash;

typedef struct {
	blake3_hasher h;
} iso_hasher;

/* ------------------------------------------------------------------ one-shot */

void iso_hash_buf(iso_hash *out, const void *buf, size_t len);

/* First 8 bytes of the digest as a little-endian u64: the manifest's `shard_hash64`. */
uint64_t iso_hash_64(const void *buf, size_t len);

/* Same reduction applied to a digest already computed, so a shard's full hash and its 64-bit
 * form always agree. */
static inline uint64_t iso_hash_to_64(const iso_hash *h)
{
	uint64_t v;
	__builtin_memcpy(&v, h->b, sizeof v);
	return v;
}

/* First 4 bytes of the digest as a u32: the manifest's per-shard locator. It only has to say
 * *which* shard is bad, not prove integrity -- the full blake3 in the chunk record and per segment
 * does that -- so four bytes (a ~1-in-4e9 false match) is enough, and it halves the largest
 * reducible part of a manifest. */
uint32_t iso_hash_32(const void *buf, size_t len);

static inline uint32_t iso_hash_to_32(const iso_hash *h)
{
	uint32_t v;
	__builtin_memcpy(&v, h->b, sizeof v);
	return v;
}

/* ------------------------------------------------------------------ streaming
 *
 * The gateway hashes an object as its bytes arrive, before it knows the total length.
 */

void iso_hasher_init(iso_hasher *st);
void iso_hasher_init_keyed(iso_hasher *st, const uint8_t key[ISO_HASH_KEY_LEN]);
void iso_hasher_update(iso_hasher *st, const void *buf, size_t len);
void iso_hasher_final(iso_hasher *st, iso_hash *out);

/* Extendable output, for deriving more than 32 bytes of key material. */
void iso_hasher_final_xof(iso_hasher *st, void *out, size_t outlen);

/* ------------------------------------------------------------------ keyed / derived */

/* Keyed hash (a MAC). Used for the per-frame MAC and the discovery packet MAC. */
void iso_hash_keyed(iso_hash *out, const uint8_t key[ISO_HASH_KEY_LEN], const void *buf,
		    size_t len);

/* Truncated MAC for the 16-byte `mac` field of the frame header. */
void iso_hash_mac16(uint8_t out[16], const uint8_t key[ISO_HASH_KEY_LEN], const void *hdr,
		    size_t hdrlen, const void *payload, size_t paylen);

/* Verify a 16-byte MAC in constant time. */
bool iso_hash_mac16_verify(const uint8_t mac[16], const uint8_t key[ISO_HASH_KEY_LEN],
			   const void *hdr, size_t hdrlen, const void *payload, size_t paylen);

/* Derive a subkey from a shared secret and a context string. The context must be a hard-coded,
 * globally unique string -- that is what keeps derived keys from colliding across uses. This is
 * how the session key is built from the cluster secret (section 4). */
void iso_hash_derive_key(void *out, size_t outlen, const char *context,
			 const void *key_material, size_t key_len);

/* ------------------------------------------------------------------ helpers */

static inline bool iso_hash_eq(const iso_hash *a, const iso_hash *b)
{
	return __builtin_memcmp(a->b, b->b, ISO_HASH_LEN) == 0;
}

/* Lowercase hex; `out` needs ISO_HASH_HEX_LEN bytes. Returns `out`. This is the ETag format. */
char *iso_hash_hex(char *out, const iso_hash *h);
bool iso_hash_parse_hex(iso_hash *h, const char *hex);

/* First 8 hex characters, for log lines. `out` needs 9 bytes. */
char *iso_hash_short(char *out, const iso_hash *h);

/* ------------------------------------------------------------------ the check where it runs
 *
 * Section 26k, #181. The vendored library picks its kernels with a dispatcher of its own, from a
 * feature mask it detects once (`g_cpu_features` in blake3_dispatch.c, which upstream makes
 * settable under BLAKE3_TESTING; the Makefile defines that for that one file). A level here is
 * such a mask: under it the dispatcher runs that level's kernels and nothing wider. Each level is
 * checked against the official vectors, the portable level first because it is the reference, and
 * the dispatcher is left at the widest that agreed. */

typedef struct {
	const char *name;
	int features; /* the dispatcher's mask this level runs under */
	bool available;
	/* `len` bytes of `in` into `outlen` bytes of extended output: plain when `key` and `context`
	 * are both NULL, keyed with `key`, or derived with `context`. The library's own for every
	 * real level; the check sets the dispatcher's mask to `features` around it. */
	void (*fn)(const uint8_t *key, const char *context, const void *in, size_t len,
		   uint8_t *out, size_t outlen);
} iso_hash_kernel;

#define ISO_HASH_MAX_KERNELS 5

/* The levels this CPU can run -- the library's detection, narrowed by ISO_CPU_DISABLE -- widest
 * first, the portable one last. Returns how many. */
size_t iso_hash_ladder(iso_hash_kernel *out);

/* The official vectors (tests/data/blake3_test_vectors.json, as src/crypto/blake3_vectors.h), all
 * 35 lengths in all three modes to 131 bytes of output: through `k[n-1]` first -- the reference,
 * which the ladder makes the portable level -- which sets `reference_failed` when it disagrees
 * with them and checks nothing else, then `k[0..n-1)` in order, stopping at the first that
 * agrees. `chosen_index` is `n - 1`, the reference, when none does. Leaves the dispatcher's mask
 * as it found it. */
void iso_hash_check(const iso_hash_kernel *k, size_t n, iso_kcheck *out);

/* Run the library under `k`'s mask from now on; NULL is the portable level. Before any thread. */
void iso_hash_use(const iso_hash_kernel *k);

/* The level the library runs at: the name `iso_hash_use` was given, or "detected" before it was
 * ever called. */
const char *iso_hash_impl(void);

#endif /* ISO_CRYPTO_HASH_H */
