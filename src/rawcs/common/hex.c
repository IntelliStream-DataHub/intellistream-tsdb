/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/hex.h"

#include <string.h>
#include <sys/types.h>

#include "common/util.h"

static const char hex_digits[] = "0123456789abcdef";

char *iso_hex_encode(char *out, size_t outsize, const void *buf, size_t len)
{
	const unsigned char *p = buf;
	size_t n = 0;
	for (size_t i = 0; i < len && n + 2 < outsize; i++) {
		out[n++] = hex_digits[p[i] >> 4];
		out[n++] = hex_digits[p[i] & 0x0f];
	}
	if (outsize)
		out[n] = '\0';
	return out;
}

static int hex_val(char c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	return -1;
}

ssize_t iso_hex_decode(void *out, size_t outsize, const char *hex)
{
	unsigned char *o = out;
	size_t len = strlen(hex);
	if (len % 2)
		return -1;
	if (len / 2 > outsize)
		len = outsize * 2;

	for (size_t i = 0; i < len; i += 2) {
		int hi = hex_val(hex[i]), lo = hex_val(hex[i + 1]);
		if (hi < 0 || lo < 0)
			return -1;
		o[i / 2] = (unsigned char)((hi << 4) | lo);
	}
	return (ssize_t)(len / 2);
}

bool iso_hex_decode_exact(void *out, size_t outsize, const char *hex)
{
	if (strlen(hex) != outsize * 2)
		return false;
	return iso_hex_decode(out, outsize, hex) == (ssize_t)outsize;
}
