/* SPDX-License-Identifier: AGPL-3.0-only */
/* Open-addressing hash map with byte-slice keys.
 *
 * General-purpose map for control-plane structures (peer caches, name lookups, job tables). It
 * is deliberately *not* the chunkstore index: that one stores 24-byte entries with no key
 * indirection and is tuned for ~150 MiB working sets, so it gets its own implementation in
 * src/chunkstore/cs_index.
 *
 * Linear probing with backward-shift deletion (no tombstones), growth at 75 % load. Not
 * thread-safe.
 */
#ifndef ISO_COMMON_HASHMAP_H
#define ISO_COMMON_HASHMAP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct {
	uint64_t hash;   /* 0 marks an empty slot; real hashes are forced non-zero */
	uint32_t keylen;
	void *key;       /* owned copy of the key bytes */
	void *value;
} iso_hmap_slot;

typedef struct {
	iso_hmap_slot *slots;
	size_t cap;   /* always a power of two */
	size_t count;
} iso_hmap;

/* `hint` is the expected number of entries; 0 selects a small default. */
void iso_hmap_init(iso_hmap *m, size_t hint);

/* Frees the key copies and the slot array. Values are not owned and are left alone; call
 * iso_hmap_foreach first if they need releasing. */
void iso_hmap_destroy(iso_hmap *m);

/* Removes every entry but keeps the slot array. */
void iso_hmap_clear(iso_hmap *m);

/* Returns the stored value, or NULL when absent. A NULL value is indistinguishable from an
 * absent key: use iso_hmap_contains when a NULL value is meaningful. */
void *iso_hmap_get(const iso_hmap *m, const void *key, size_t keylen);
bool iso_hmap_contains(const iso_hmap *m, const void *key, size_t keylen);

/* Inserts or replaces. The key bytes are copied. Returns the previous value, or NULL. */
void *iso_hmap_put(iso_hmap *m, const void *key, size_t keylen, void *value);

/* Removes the entry; returns its value, or NULL when absent. */
void *iso_hmap_del(iso_hmap *m, const void *key, size_t keylen);

static inline size_t iso_hmap_count(const iso_hmap *m)
{
	return m->count;
}

/* Iteration. `*iter` starts at 0 and is opaque; the map must not be modified during a walk.
 *
 *     size_t it = 0;
 *     const void *k; size_t klen; void *v;
 *     while (iso_hmap_next(m, &it, &k, &klen, &v)) { ... }
 */
bool iso_hmap_next(const iso_hmap *m, size_t *iter, const void **key, size_t *keylen,
		   void **value);

/* Convenience wrappers for the common NUL-terminated-string and u64 key shapes. */
void *iso_hmap_get_str(const iso_hmap *m, const char *key);
void *iso_hmap_put_str(iso_hmap *m, const char *key, void *value);
void *iso_hmap_del_str(iso_hmap *m, const char *key);

void *iso_hmap_get_u64(const iso_hmap *m, uint64_t key);
void *iso_hmap_put_u64(iso_hmap *m, uint64_t key, void *value);
void *iso_hmap_del_u64(iso_hmap *m, uint64_t key);

/* The hash the map uses (a 64-bit FNV-1a variant with a final avalanche). Exposed so other
 * structures can share it. */
uint64_t iso_hash_bytes(const void *buf, size_t len);
uint64_t iso_hash_u64(uint64_t v);

#endif /* ISO_COMMON_HASHMAP_H */
