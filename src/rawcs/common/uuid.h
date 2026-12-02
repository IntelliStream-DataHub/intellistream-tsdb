/* SPDX-License-Identifier: AGPL-3.0-only */
/* RFC 4122 version 4 UUIDs, used for cluster, node and device identity.
 *
 * These are stable identity: a device's uuid lives in its superblock and survives the device
 * being moved to another node, which is what makes "the same disk came back" detectable.
 * Dense small integers (node_no, dev_no) are assigned by the metadata service for use in
 * manifests, where 16 bytes per shard would be far too much.
 */
#ifndef ISO_COMMON_UUID_H
#define ISO_COMMON_UUID_H

#include <stdbool.h>
#include <stdint.h>
#include <string.h>

#define ISO_UUID_LEN 16
#define ISO_UUID_STR_LEN 37 /* 36 characters plus NUL */

typedef struct {
	uint8_t b[ISO_UUID_LEN];
} iso_uuid;

/* Random (version 4) uuid from the kernel CSPRNG. */
void iso_uuid_generate(iso_uuid *u);

/* Format as 8-4-4-4-12 lowercase hex. `out` needs ISO_UUID_STR_LEN bytes. Returns `out`. */
char *iso_uuid_format(char *out, const iso_uuid *u);

/* Parse the canonical form, with or without surrounding braces. */
bool iso_uuid_parse(iso_uuid *u, const char *s);

static inline bool iso_uuid_eq(const iso_uuid *a, const iso_uuid *b)
{
	return memcmp(a->b, b->b, ISO_UUID_LEN) == 0;
}

static inline int iso_uuid_cmp(const iso_uuid *a, const iso_uuid *b)
{
	return memcmp(a->b, b->b, ISO_UUID_LEN);
}

static inline bool iso_uuid_is_nil(const iso_uuid *u)
{
	for (int i = 0; i < ISO_UUID_LEN; i++)
		if (u->b[i])
			return false;
	return true;
}

static inline void iso_uuid_clear(iso_uuid *u)
{
	memset(u->b, 0, ISO_UUID_LEN);
}

/* A 64-bit digest of the uuid, for hash tables and log lines. */
uint64_t iso_uuid_hash(const iso_uuid *u);

/* The first 8 hex characters, enough to identify a node in a log line. `out` needs 9 bytes. */
char *iso_uuid_short(char *out, const iso_uuid *u);

#endif /* ISO_COMMON_UUID_H */
