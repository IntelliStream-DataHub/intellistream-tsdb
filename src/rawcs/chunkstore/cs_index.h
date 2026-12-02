/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_index.h
 *	  The in-memory chunk index: chunk id -> where its record lives.
 *
 * NOTES
 *	  This is the one structure whose size scales with the device, so its per-entry cost is the
 *	  design constraint (plan section 3). Each slot is 24 bytes -- the 16-byte chunk id, the low
 *	  32 bits of the block number and a 4-byte length -- with no pointer, no key indirection and
 *	  no separate allocation. At a 70 % load factor that is about 34 bytes per chunk, so a 4 TB
 *	  device holding 1 MiB shards costs roughly 150 MiB of RAM. Storing the id by reference
 *	  instead would add eight bytes and a cache miss per lookup, for nothing.
 *
 *	  A block number is a u64 at the interface. What the table holds depends on how it was made:
 *	  a narrow index (cs_index_init) holds 32 bits, which reaches 16 TiB at a 4 KiB block; a wide
 *	  one (cs_index_init_wide, for a device with CS_FEAT_INCOMPAT_INDEX64, plan #422-b) carries a
 *	  side array of one byte per slot, the block's bits 32-39, and reaches CS_INDEX_WIDE_BLOCKS.
 *	  The side array rather than a 32-byte slot so that a device that never passes 16 TiB costs
 *	  exactly what it did, and one that does pays 25 bytes a slot, not 32. cs_index_put refuses a
 *	  block the table cannot hold; it never truncates one (#422: a truncated block reads as
 *	  another record).
 *
 *	  Open addressing with linear probing. Deletion uses backward shift rather than tombstones,
 *	  so a device that churns does not accumulate probe-chain debris. Each table hashes with a
 *	  seed of its own, so the slot order one table lists its entries in (a checkpoint) is a random
 *	  order to the table that loads it; with one hash for every table that order snowploughed one
 *	  cluster and a 9.2 M-entry reload took 544 s instead of half a second (#782, plan 2x-ix1).
 *	  The generic iso_hmap is not used here: it stores an owned key pointer per entry, which is
 *	  exactly the eight bytes and the indirection this cannot afford.
 *
 *	  Not thread-safe. The device's own lock covers it.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_INDEX_H
#define ISO_CHUNKSTORE_CS_INDEX_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_format.h"

/* An empty slot is one whose id is all zero. A chunk id of zero is not a legal id -- the metadata
 * service never issues version_id 0 -- so no sentinel field is needed. */
typedef struct {
	uint64_t id_hi;
	uint64_t id_lo;
	uint32_t blk; /* the block's low 32 bits; a wide index keeps bits 32-39 in `hi` */
	uint32_t len;
} cs_index_slot;

ISO_STATIC_ASSERT(sizeof(cs_index_slot) == 24, "index slot must stay 24 bytes");

/* Grow at 70 %: linear probing degrades sharply past about 75 %, and the extra memory at 70 % is
 * cheaper than the probe chains at 80 %. A put grows the table when the count after it would
 * reach NUM/DEN of the capacity, and cs_index_init sizes for a hint by the same rule. Here, not
 * in cs_index.c, so that bench_bigdrive's model of a full drive's index (plan 2x-bd1) prices the
 * product's rule rather than a copy of it. */
#define CS_INDEX_LOAD_NUM 7
#define CS_INDEX_LOAD_DEN 10

/* The blocks a wide index can name: 2^40, 4 PiB at a 4 KiB block. */
#define CS_INDEX_WIDE_BLOCKS ((uint64_t)1 << 40)

/* One entry as a walk of the table returns it: the block whole, whatever the table holds. */
typedef struct {
	uint64_t id_hi;
	uint64_t id_lo;
	uint64_t blk;
	uint32_t len;
} cs_index_item;

typedef struct {
	cs_index_slot *slots;
	/* NULL for a narrow index. A wide one's bits 32-39 of each slot's block, `cap` bytes,
	 * indexed and moved with `slots`. */
	uint8_t *hi;
	size_t cap;    /* always a power of two */
	size_t count;
	size_t max_slots;       /* growth stops here; puts then fail rather than swapping */
	uint64_t generation_seed; /* bumped on every resize, so a fuzzy walk can detect one */
	/* Mixed into every slot hash. Drawn once at init, kept by a grow, a reserve and a clear
	 * (each keeps every entry findable), and different for every table this process or an
	 * earlier one made, so no two tables order the same ids alike (#782). Under the
	 * device's lock like the rest. */
	uint64_t hash_seed;
	uint64_t changes; /* every put, delete and clear: what a walk's answer stands on (#317) */
	/* Times the table moved its entries into a larger one, a grow or a reserve: diagnostic,
	 * and what shows that an open sized its table once (plan 2x-ix1). */
	uint64_t resizes;
} cs_index;

/* `hint` is the expected number of chunks; 0 picks a small default. `max_bytes` caps the table's
 * memory -- the `max_index_bytes` device option, which exists so a device that is filling with
 * tiny chunks refuses writes instead of pushing the node into swap. 0 means no cap. */
void cs_index_init(cs_index *ix, size_t hint, uint64_t max_bytes);
/* The same for a table that holds blocks up to CS_INDEX_WIDE_BLOCKS, at 25 bytes a slot. */
void cs_index_init_wide(cs_index *ix, size_t hint, uint64_t max_bytes);
/* cs_index_init with the hash seed given rather than drawn: for tests that need a reproducible
 * slot order. */
void cs_index_init_seeded(cs_index *ix, size_t hint, uint64_t max_bytes, uint64_t seed);
/* Grow the table so `n` entries fit without a further grow; false if it cannot (the definition
 * says when). */
bool cs_index_reserve(cs_index *ix, size_t n);
void cs_index_destroy(cs_index *ix);
void cs_index_clear(cs_index *ix);

/* Insert or replace. Returns:
 *   ISO_OK          inserted or updated
 *   ISO_ERR_FULL    the table is at its memory cap and this id is new
 *   ISO_ERR_RANGE   `blk` is past what the table can hold (cs_index_reaches); nothing changed
 */
iso_err cs_index_put(cs_index *ix, const cs_chunk_id *id, uint64_t blk, uint32_t len);

/* Look up. Returns false when absent; `blk` and `len` may be NULL. */
bool cs_index_get(const cs_index *ix, const cs_chunk_id *id, uint64_t *blk, uint32_t *len);

/* Remove. Returns false when absent. */
bool cs_index_del(cs_index *ix, const cs_chunk_id *id);

static inline size_t cs_index_count(const cs_index *ix)
{
	return ix->count;
}

/* True when the table can hold block `blk`: below 2^32 for a narrow table, below
 * CS_INDEX_WIDE_BLOCKS for a wide one. */
static inline bool cs_index_reaches(const cs_index *ix, uint64_t blk)
{
	return blk < (ix->hi ? CS_INDEX_WIDE_BLOCKS : (uint64_t)1 << 32);
}

/* Bytes one slot costs: the slot, and a wide table's byte of high bits. */
static inline size_t cs_index_slot_bytes(const cs_index *ix)
{
	return sizeof(cs_index_slot) + (ix->hi ? 1u : 0u);
}

/* Bytes the table currently occupies. */
static inline uint64_t cs_index_bytes(const cs_index *ix)
{
	return (uint64_t)ix->cap * cs_index_slot_bytes(ix);
}

/* ------------------------------------------------------------------ iteration
 *
 * Checkpoints are fuzzy: the index is walked in batches while writes continue. That works because
 * entries never move except on a resize, so a walk that records its position by slot number stays
 * valid as long as the table has not grown. `cs_index_generation` changes on every resize, and a
 * checkpoint that sees it change restarts -- which is cheap and far simpler than trying to make
 * the resize incremental.
 */
typedef struct {
	size_t slot;
	uint64_t generation;
} cs_index_iter;

uint64_t cs_index_generation(const cs_index *ix);

static inline void cs_index_iter_init(cs_index_iter *it, const cs_index *ix)
{
	it->slot = 0;
	it->generation = cs_index_generation(ix);
}

/* Fills up to `max` entries, returns how many. Returns 0 at the end of the table. */
size_t cs_index_iter_next(const cs_index *ix, cs_index_iter *it, cs_index_item *out, size_t max);

/* True when the table has been resized since the iterator was created, so a fuzzy walk must
 * start again. */
bool cs_index_iter_stale(const cs_index *ix, const cs_index_iter *it);

/* ------------------------------------------------------------------ helpers */

static inline uint64_t cs_id_hi(const cs_chunk_id *id)
{
	return iso_get_u64le(id->b);
}

static inline uint64_t cs_id_lo(const cs_chunk_id *id)
{
	return iso_get_u64le(id->b + 8);
}

static inline void cs_id_from_parts(cs_chunk_id *id, uint64_t hi, uint64_t lo)
{
	iso_put_u64le(id->b, hi);
	iso_put_u64le(id->b + 8, lo);
}

/* Build the chunk id the metadata service assigns: {version_id, seg, shard, reserved}. */
static inline void cs_id_make(cs_chunk_id *id, uint64_t version_id, uint32_t seg, uint16_t shard)
{
	iso_put_u64le(id->b, version_id);
	iso_put_u32le(id->b + 8, seg);
	iso_put_u16le(id->b + 12, shard);
	iso_put_u16le(id->b + 14, 0);
}

#endif /* ISO_CHUNKSTORE_CS_INDEX_H */
