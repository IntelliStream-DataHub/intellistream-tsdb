/* SPDX-License-Identifier: AGPL-3.0-only */
/* Hex encoding. Used for ETags, chunk ids in logs, uuids and the cluster key file. */
#ifndef ISO_COMMON_HEX_H
#define ISO_COMMON_HEX_H

#include <stdbool.h>
#include <stddef.h>
#include <sys/types.h>

/* Encode `len` bytes as 2*len lowercase hex digits plus a NUL. `out` needs 2*len+1 bytes.
 * Returns `out`. */
char *iso_hex_encode(char *out, size_t outsize, const void *buf, size_t len);

/* Decode up to `outsize` bytes from `hex` (which may be upper or lower case, and may be shorter
 * than 2*outsize). Returns the number of bytes written, or -1 on a non-hex digit or an odd
 * length. */
ssize_t iso_hex_decode(void *out, size_t outsize, const char *hex);

/* Decode exactly `outsize` bytes; returns false unless `hex` is exactly 2*outsize valid digits. */
bool iso_hex_decode_exact(void *out, size_t outsize, const char *hex);

/* Buffer size needed to hold the hex form of `n` bytes, including the NUL. */
#define ISO_HEX_SIZE(n) ((n) * 2 + 1)

#endif /* ISO_COMMON_HEX_H */
