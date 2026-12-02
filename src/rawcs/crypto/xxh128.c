/* SPDX-License-Identifier: AGPL-3.0-only */
#include "crypto/xxh128.h"

#include "common/util.h"

/* Inline all xxHash symbols as static (matching server/plcheck.h): tsdb vendors server/xxhash/xxhash.h
 * header-only with no separate xxhash.c, so libtsdb.so must not emit external XXH3_* references. */
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wundef"
#define XXH_INLINE_ALL
#define XXH_STATIC_LINKING_ONLY
#include "xxhash/xxhash.h"
#pragma GCC diagnostic pop

ISO_STATIC_ASSERT(sizeof(XXH128_canonical_t) == ISO_XXH128_LEN,
		  "the canonical XXH128 is sixteen bytes");

void iso_xxh128_buf(iso_xxh128 *out, const void *buf, size_t len)
{
	XXH128_canonical_t c;
	XXH128_canonicalFromHash(&c, XXH3_128bits(buf, len));
	__builtin_memcpy(out->b, c.digest, ISO_XXH128_LEN);
}

void iso_xxh128_pieces(iso_xxh128 *out, const void *const *bufs, const size_t *lens, unsigned n)
{
	XXH3_state_t st;
	XXH3_INITSTATE(&st);
	XXH3_128bits_reset(&st);
	for (unsigned i = 0; i < n; i++)
		if (lens[i])
			XXH3_128bits_update(&st, bufs[i], lens[i]);
	XXH128_canonical_t c;
	XXH128_canonicalFromHash(&c, XXH3_128bits_digest(&st));
	__builtin_memcpy(out->b, c.digest, ISO_XXH128_LEN);
}
