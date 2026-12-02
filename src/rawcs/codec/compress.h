/* SPDX-License-Identifier: AGPL-3.0-only */
/* Compression, applied per segment before erasure coding.
 *
 * Order matters: compress, then hash, then encode. The manifest records the *compressed* size and
 * the compressed segment's digest, so a reader verifies before it decompresses and never feeds
 * corrupt bytes to a decoder. Erasure coding a compressed segment also means k is chosen from the
 * compressed size (section 1), which is why small compressible objects collapse to a mirror.
 *
 * Codec ids are persisted in chunk record headers and manifests: never renumber them.
 */
#ifndef ISO_CODEC_COMPRESS_H
#define ISO_CODEC_COMPRESS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#include "common/util.h"

typedef enum {
	ISO_COMPRESS_NONE = 0,
	ISO_COMPRESS_LZ4 = 1,
	ISO_COMPRESS_LZ4HC = 2,
	ISO_COMPRESS_ZSTD = 3,
	ISO_COMPRESS_MAX = 4,
} iso_compress_codec;

/* Pool default is zstd level 3 (section 15). */
#define ISO_COMPRESS_DEFAULT_CODEC ISO_COMPRESS_ZSTD
#define ISO_COMPRESS_DEFAULT_LEVEL 3

/* A segment is stored raw unless compression saves at least this fraction of it. Spending CPU on
 * decompression to recover 3 % of the space is a bad trade, and storing raw also keeps a
 * pathological expansion from ever reaching the disk. */
#define ISO_COMPRESS_MIN_GAIN_PCT 6

const char *iso_compress_name(iso_compress_codec c);

/* Parse "none", "lz4", "lz4hc", "zstd", "zstd-9", "lz4hc-12": the form used by the pool config
 * and the `x-iso-compression` request header. `*level` is set to the codec default when the
 * string carries no explicit level. */
bool iso_compress_parse(const char *s, iso_compress_codec *codec, int *level);

/* Clamp a level into the codec's valid range. */
int iso_compress_clamp_level(iso_compress_codec c, int level);

/* Is `level` one this codec can be stored with? The record keeps a level in a signed byte, and
 * `iso_compress_level_range` reports the codec's range already cut to that byte -- the range
 * `iso_compress_parse` also judges by -- so this is the check a raw POOL_CREATE, POOL_SET,
 * BUCKET_CREATE or BUCKET_SET must pass too, to keep a level the byte cannot hold from being stored
 * as another one (#210). NONE's only level is 0; a codec this build lacks has none. */
bool iso_compress_level_ok(iso_compress_codec c, int level);

/* The words for a level `iso_compress_level_ok` refused: the codec, the level, the range and what
 * to send instead. Always NUL-terminated within `whysize`. */
void iso_compress_level_why(iso_compress_codec c, int level, char *why, size_t whysize);

/* Worst-case output size for `srclen` bytes, so callers can size one buffer up front. */
size_t iso_compress_bound(iso_compress_codec c, size_t srclen);

/* Compress into `dst`.
 *
 * Returns the compressed length on success; 0 when the data did not compress well enough to be
 * worth it (the caller stores the input raw with codec ISO_COMPRESS_NONE); or a negative iso_err.
 * Passing ISO_COMPRESS_NONE always returns 0, so the "should I bother" decision has one shape.
 */
ssize_t iso_compress(iso_compress_codec c, int level, const void *src, size_t srclen, void *dst,
		     size_t dstcap);

/* Decompress exactly `dstlen` bytes -- the uncompressed size is always known from the manifest or
 * the chunk record header, so no framing or size prefix is stored.
 *
 * Returns ISO_OK, ISO_ERR_CORRUPT when the input does not decode to exactly `dstlen` bytes, or
 * ISO_ERR_INVAL for an unknown codec. Truncated and corrupt input is rejected, never partially
 * accepted: this is the last line of defence before bytes reach a client.
 */
iso_err iso_decompress(iso_compress_codec c, const void *src, size_t srclen, void *dst,
		       size_t dstlen);

/* True when the codec id is one this build understands. Guards data read from disk. */
static inline bool iso_compress_valid(unsigned c)
{
	return c < ISO_COMPRESS_MAX;
}

/* Level ranges, for config validation and for bench_compress: the codec's own, cut to the signed
 * byte every record keeps a level in (#210) -- lz4's acceleration to 127, zstd's fast levels to
 * -128. */
void iso_compress_level_range(iso_compress_codec c, int *min, int *max, int *dflt);

#endif /* ISO_CODEC_COMPRESS_H */
