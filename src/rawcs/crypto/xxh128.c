/* SPDX-License-Identifier: AGPL-3.0-only */
#include "crypto/xxh128.h"

#include "common/util.h"

/* The declarations only: the definitions are third_party/xxhash/xxhash.c, built like the rest of
 * third_party. The header is not written to this tree's warning set, so it is read with -Wundef
 * quiet: it tests macros a build is not required to define. */
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wundef"
/* For XXH3_state_t's definition, so a state lives on the stack rather than behind a malloc a
 * segment; the library is built with the same header, so the layout is the one it was built for. */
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
