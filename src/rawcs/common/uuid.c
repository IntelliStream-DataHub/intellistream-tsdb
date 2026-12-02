/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/uuid.h"

#include <stdio.h>

#include "common/hex.h"
#include "common/util.h"

void iso_uuid_generate(iso_uuid *u)
{
	iso_random_bytes(u->b, ISO_UUID_LEN);
	u->b[6] = (uint8_t)((u->b[6] & 0x0f) | 0x40); /* version 4 */
	u->b[8] = (uint8_t)((u->b[8] & 0x3f) | 0x80); /* variant 1 */
}

char *iso_uuid_format(char *out, const iso_uuid *u)
{
	const uint8_t *b = u->b;
	snprintf(out, ISO_UUID_STR_LEN,
		 "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x", b[0], b[1],
		 b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14],
		 b[15]);
	return out;
}

bool iso_uuid_parse(iso_uuid *u, const char *s)
{
	if (*s == '{')
		s++;

	/* Strip the dashes into a flat 32-character buffer, rejecting anything that is not in the
	 * canonical 8-4-4-4-12 shape. */
	static const int group[] = { 8, 4, 4, 4, 12 };
	char flat[33];
	size_t n = 0;

	for (size_t g = 0; g < ISO_ARRAY_LEN(group); g++) {
		for (int i = 0; i < group[g]; i++) {
			if (!*s)
				return false;
			flat[n++] = *s++;
		}
		if (g + 1 < ISO_ARRAY_LEN(group)) {
			if (*s++ != '-')
				return false;
		}
	}
	flat[n] = '\0';

	if (*s == '}')
		s++;
	if (*s)
		return false;

	return iso_hex_decode_exact(u->b, ISO_UUID_LEN, flat);
}

uint64_t iso_uuid_hash(const iso_uuid *u)
{
	/* The bytes are already uniformly random, so folding the two halves is enough. */
	uint64_t hi = iso_get_u64le(u->b);
	uint64_t lo = iso_get_u64le(u->b + 8);
	uint64_t h = hi ^ (lo * 0x9e3779b97f4a7c15ULL);
	h ^= h >> 33;
	h *= 0xff51afd7ed558ccdULL;
	h ^= h >> 33;
	return h;
}

char *iso_uuid_short(char *out, const iso_uuid *u)
{
	iso_hex_encode(out, 9, u->b, 4);
	return out;
}
