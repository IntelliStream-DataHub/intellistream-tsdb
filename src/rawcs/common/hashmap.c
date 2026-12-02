/* SPDX-License-Identifier: AGPL-3.0-only */
#include "common/hashmap.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"
#include "common/util.h"

#define HMAP_MIN_CAP 16
#define HMAP_MAX_LOAD_NUM 3 /* grow when count * 4 >= cap * 3 */
#define HMAP_MAX_LOAD_DEN 4

uint64_t iso_hash_u64(uint64_t v)
{
	/* splitmix64 finaliser: good avalanche, three instructions of latency. */
	v ^= v >> 30;
	v *= 0xbf58476d1ce4e5b9ULL;
	v ^= v >> 27;
	v *= 0x94d049bb133111ebULL;
	v ^= v >> 31;
	return v;
}

uint64_t iso_hash_bytes(const void *buf, size_t len)
{
	const unsigned char *p = buf;
	uint64_t h = 0xcbf29ce484222325ULL;

	/* FNV-1a over 8-byte words, then the tail. The final mix matters: plain FNV-1a leaves
	 * structure in the low bits, which linear probing would turn into clustering. */
	while (len >= 8) {
		uint64_t v;
		memcpy(&v, p, sizeof v);
		h ^= v;
		h *= 0x100000001b3ULL;
		p += 8;
		len -= 8;
	}
	while (len--) {
		h ^= *p++;
		h *= 0x100000001b3ULL;
	}
	return iso_hash_u64(h);
}

/* Slot 0 means empty, so a hash that lands on 0 is nudged. */
static inline uint64_t nonzero_hash(uint64_t h)
{
	return h ? h : 1;
}

void iso_hmap_init(iso_hmap *m, size_t hint)
{
	size_t cap = HMAP_MIN_CAP;
	/* Size for `hint` entries at the target load factor without a rehash on the way in. */
	while (hint * HMAP_MAX_LOAD_DEN >= cap * HMAP_MAX_LOAD_NUM)
		cap *= 2;

	m->slots = iso_xcalloc(cap, sizeof *m->slots);
	m->cap = cap;
	m->count = 0;
}

void iso_hmap_destroy(iso_hmap *m)
{
	if (!m->slots)
		return;
	for (size_t i = 0; i < m->cap; i++)
		free(m->slots[i].key);
	free(m->slots);
	m->slots = NULL;
	m->cap = m->count = 0;
}

void iso_hmap_clear(iso_hmap *m)
{
	for (size_t i = 0; i < m->cap; i++) {
		free(m->slots[i].key);
		m->slots[i].key = NULL;
		m->slots[i].hash = 0;
	}
	m->count = 0;
}

/* Index of the slot holding `key`, or of the first empty slot on the probe path. */
static size_t probe(const iso_hmap *m, uint64_t hash, const void *key, size_t keylen, bool *found)
{
	size_t mask = m->cap - 1;
	size_t i = (size_t)hash & mask;

	for (;;) {
		const iso_hmap_slot *s = &m->slots[i];
		if (s->hash == 0) {
			*found = false;
			return i;
		}
		if (s->hash == hash && s->keylen == keylen &&
		    memcmp(s->key, key, keylen) == 0) {
			*found = true;
			return i;
		}
		i = (i + 1) & mask;
	}
}

static void hmap_grow(iso_hmap *m)
{
	size_t old_cap = m->cap;
	iso_hmap_slot *old = m->slots;

	m->cap = old_cap * 2;
	m->slots = iso_xcalloc(m->cap, sizeof *m->slots);
	m->count = 0;

	for (size_t i = 0; i < old_cap; i++) {
		if (!old[i].hash)
			continue;
		bool found;
		size_t j = probe(m, old[i].hash, old[i].key, old[i].keylen, &found);
		m->slots[j] = old[i]; /* moves ownership of the key copy */
		m->count++;
	}
	free(old);
}

void *iso_hmap_get(const iso_hmap *m, const void *key, size_t keylen)
{
	if (!m->count)
		return NULL;
	bool found;
	size_t i = probe(m, nonzero_hash(iso_hash_bytes(key, keylen)), key, keylen, &found);
	return found ? m->slots[i].value : NULL;
}

bool iso_hmap_contains(const iso_hmap *m, const void *key, size_t keylen)
{
	if (!m->count)
		return false;
	bool found;
	probe(m, nonzero_hash(iso_hash_bytes(key, keylen)), key, keylen, &found);
	return found;
}

void *iso_hmap_put(iso_hmap *m, const void *key, size_t keylen, void *value)
{
	ISO_ASSERT(keylen <= UINT32_MAX);

	if ((m->count + 1) * HMAP_MAX_LOAD_DEN >= m->cap * HMAP_MAX_LOAD_NUM)
		hmap_grow(m);

	uint64_t hash = nonzero_hash(iso_hash_bytes(key, keylen));
	bool found;
	size_t i = probe(m, hash, key, keylen, &found);

	if (found) {
		void *prev = m->slots[i].value;
		m->slots[i].value = value;
		return prev;
	}

	m->slots[i].hash = hash;
	m->slots[i].keylen = (uint32_t)keylen;
	m->slots[i].key = iso_xmemdup(key, keylen);
	m->slots[i].value = value;
	m->count++;
	return NULL;
}

void *iso_hmap_del(iso_hmap *m, const void *key, size_t keylen)
{
	if (!m->count)
		return NULL;

	bool found;
	size_t i = probe(m, nonzero_hash(iso_hash_bytes(key, keylen)), key, keylen, &found);
	if (!found)
		return NULL;

	void *value = m->slots[i].value;
	free(m->slots[i].key);
	m->slots[i].hash = 0;
	m->slots[i].key = NULL;
	m->count--;

	/* Backward-shift deletion: walk forward from the hole and pull back any entry whose ideal
	 * slot is at or before the hole. This keeps probe chains contiguous without tombstones,
	 * so lookups stay fast in a map that sees many deletes. */
	size_t mask = m->cap - 1;
	size_t hole = i;
	size_t j = (i + 1) & mask;
	while (m->slots[j].hash) {
		size_t ideal = (size_t)m->slots[j].hash & mask;
		/* Is `ideal` within the cyclic range (hole, j]? If not, the entry may move back. */
		size_t dist_from_hole = (j - hole) & mask;
		size_t dist_ideal = (j - ideal) & mask;
		if (dist_ideal >= dist_from_hole) {
			m->slots[hole] = m->slots[j];
			m->slots[j].hash = 0;
			m->slots[j].key = NULL;
			hole = j;
		}
		j = (j + 1) & mask;
	}
	return value;
}

bool iso_hmap_next(const iso_hmap *m, size_t *iter, const void **key, size_t *keylen, void **value)
{
	for (size_t i = *iter; i < m->cap; i++) {
		if (!m->slots[i].hash)
			continue;
		if (key)
			*key = m->slots[i].key;
		if (keylen)
			*keylen = m->slots[i].keylen;
		if (value)
			*value = m->slots[i].value;
		*iter = i + 1;
		return true;
	}
	*iter = m->cap;
	return false;
}

/* ------------------------------------------------------------------ key-shape wrappers */

void *iso_hmap_get_str(const iso_hmap *m, const char *key)
{
	return iso_hmap_get(m, key, strlen(key));
}

void *iso_hmap_put_str(iso_hmap *m, const char *key, void *value)
{
	return iso_hmap_put(m, key, strlen(key), value);
}

void *iso_hmap_del_str(iso_hmap *m, const char *key)
{
	return iso_hmap_del(m, key, strlen(key));
}

void *iso_hmap_get_u64(const iso_hmap *m, uint64_t key)
{
	return iso_hmap_get(m, &key, sizeof key);
}

void *iso_hmap_put_u64(iso_hmap *m, uint64_t key, void *value)
{
	return iso_hmap_put(m, &key, sizeof key, value);
}

void *iso_hmap_del_u64(iso_hmap *m, uint64_t key)
{
	return iso_hmap_del(m, &key, sizeof key);
}
