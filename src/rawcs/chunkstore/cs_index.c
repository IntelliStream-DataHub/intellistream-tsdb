/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_index.c
 *	  The in-memory chunk index: an open-addressing table, chunk id -> (block, length).
 *
 * INTERFACE ROUTINES
 *		cs_index_init		- make an empty narrow (32-bit block) table sized for a hint,
 *					  under a memory cap
 *		cs_index_init_wide	- the same with 40-bit blocks (plan #422-b)
 *		cs_index_destroy	- free the table
 *		cs_index_clear		- empty it in place, keeping its size
 *		cs_index_put		- insert or replace one id; grows the table at 70 %
 *		cs_index_get		- look one id up
 *		cs_index_del		- remove one id, by backward shift
 *		cs_index_generation	- the value a walk compares to see whether the table moved
 *		cs_index_iter_stale	- whether a walk's table has been resized since it began
 *		cs_index_iter_next	- the next batch of entries, in slot order
 *
 * NOTES
 *	  The layout and its cost per entry are in cs_index.h. Linear probing over a
 *	  power-of-two table, with the slot taken from a mix of both halves of the id
 *	  (the id's low bits are a segment and shard index and cluster by themselves)
 *	  and of a seed the table drew at init. The seed is what lets one table be
 *	  filled in another's slot order, as the open loads a checkpoint: with one hash
 *	  for all, that order clustered and a 9.2 M-entry load took 544 s (#782).
 *	  A delete shifts the entries after it back rather than leaving a tombstone, so
 *	  a device that churns keeps its probe chains as short as a fresh fill's.
 *
 *	  The table grows by doubling when a put would take it to 70 % full; the old
 *	  slots are rehashed in slot order, which is safe because each old slot splits
 *	  into two of the new table. A grow that cannot allocate, or that would pass
 *	  `max_slots`, refuses the put (ISO_ERR_FULL) instead of aborting the daemon.
 *
 *	  Iteration is in slot order and resumes by slot number. A resize moves every
 *	  entry, so it changes the generation, and a walk that spans one can tell
 *	  (cs_index_iter_stale).
 *
 *	  A wide table (plan #422-b) keeps a block's bits 32-39 in `hi`, a byte array parallel to
 *	  `slots`. Every place a slot moves -- the resize's rehash and the delete's backward shift --
 *	  moves its byte with it, and an empty slot's byte is 0, so a slot written later starts from
 *	  a clean byte. See cs_index.h for why the table looks the way it does.
 *
 *	  Not thread-safe: the device's lock covers every call (chunkstore README).
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_index.h"

#include <stdatomic.h>

#include <stdlib.h>
#include <string.h>

#include <unistd.h>

#include "common/clock.h"
#include "common/hashmap.h"
#include "common/log.h"

#define CS_INDEX_MIN_CAP 64

/* Process-wide, so two indexes never share a generation seed: a device on one thread and a
 * device on another both take from it, hence atomic. */
static _Atomic uint64_t index_generation_counter;

static inline bool slot_empty(const cs_index_slot *s)
{
	return s->id_hi == 0 && s->id_lo == 0;
}

/* Process-wide, so two tables made in one process, in the same nanosecond, still draw two seeds. */
static _Atomic uint64_t index_seed_counter;

/* The id is assigned by the metadata service and its low bits are a segment and shard index, so
 * the raw value clusters badly. Mixing both halves is what keeps linear probing linear.
 *
 * The table's seed is mixed in before the finaliser, whose avalanche makes the slot orders of two
 * seeds unrelated. Without it every table ordered ids alike, and a list in one table's slot
 * order -- a checkpoint -- put into a smaller one arrived as ascending sweeps over it: once the
 * old table was over half full each sweep outran the free slots, every put landed at the end of
 * one growing cluster, and a 9.2 M-entry open spent 544 s in the load (#782). */
static inline uint64_t slot_hash(uint64_t seed, uint64_t hi, uint64_t lo)
{
	return iso_hash_u64(hi ^ seed ^ (lo * 0x9e3779b97f4a7c15ULL));
}

/*
 * index_new_seed
 *		A seed no other table has, in this process or in an earlier life of it.
 *
 * The table that wrote a checkpoint and the one that loads it are usually the same device's, in
 * two lives of one daemon that made its tables in the same order, so a counter alone would hand
 * them the same seed. The monotonic clock's nanoseconds and the pid tell the lives apart; the
 * counter tells apart two tables made in one nanosecond. Not iso_random_bytes: the seed is no
 * secret, and the debug build feeds that function known bytes for the tests of nonces, which a
 * draw here would shift.
 */
static uint64_t index_new_seed(void)
{
	uint64_t n = atomic_fetch_add(&index_seed_counter, 1) + 1;
	return iso_hash_u64(iso_now_ns() ^ ((uint64_t)getpid() << 40) ^
			    (n * 0xbf58476d1ce4e5b9ULL));
}

/*
 * index_init
 *		Size and allocate a table for `hint` entries, capped at `max_bytes` of slots (0: no cap),
 *		with the byte array of high bits when `wide`, hashing with `seed`.
 */
static void index_init(cs_index *ix, size_t hint, uint64_t max_bytes, bool wide, uint64_t seed)
{
	memset(ix, 0, sizeof *ix);
	ix->hash_seed = seed;
	size_t slot_bytes = sizeof(cs_index_slot) + (wide ? 1u : 0u);

	size_t cap = CS_INDEX_MIN_CAP;
	while (hint * CS_INDEX_LOAD_DEN >= cap * CS_INDEX_LOAD_NUM) {
		if (cap > SIZE_MAX / 2)
			break;
		cap *= 2;
	}

	ix->max_slots = SIZE_MAX;
	if (max_bytes) {
		/* The cap has to be rounded *down* to a power of two, not merely clamped: the
		 * probe loop indexes with `& (cap - 1)`, which only covers the whole table when
		 * the capacity is a power of two. A cap of 64 KiB divides to 2730 slots, and a
		 * table sized 2730 with a mask of 2729 leaves slots unreachable -- so a full
		 * table has no findable empty slot and the probe loop never terminates. */
		size_t limit = (size_t)(max_bytes / slot_bytes);
		if (limit < CS_INDEX_MIN_CAP)
			limit = CS_INDEX_MIN_CAP;
		ix->max_slots = (size_t)1 << iso_ilog2((uint64_t)limit);
		if (cap > ix->max_slots)
			cap = ix->max_slots;
	}

	ix->slots = iso_xcalloc(cap, sizeof *ix->slots);
	if (wide)
		ix->hi = iso_xcalloc(cap, 1);
	ix->cap = cap;
	ix->generation_seed = atomic_fetch_add(&index_generation_counter, 1) + 1;
}

/*
 * cs_index_init
 *		A table whose blocks are below 2^32: every device without CS_FEAT_INCOMPAT_INDEX64, and
 *		the id sets that hold no block at all.
 *
 * `hint` is the expected number of entries (0: a small default); `max_bytes` caps the table's
 * memory, 0 for none. The table hashes with a seed of its own (index_new_seed). Aborts only when
 * the first allocation fails, as iso_xcalloc does; growth later refuses instead (index_grow).
 */
void cs_index_init(cs_index *ix, size_t hint, uint64_t max_bytes)
{
	index_init(ix, hint, max_bytes, false, index_new_seed());
}

/*
 * cs_index_init_seeded
 *		cs_index_init with the seed given, so a test can fix a table's slot order.
 */
void cs_index_init_seeded(cs_index *ix, size_t hint, uint64_t max_bytes, uint64_t seed)
{
	index_init(ix, hint, max_bytes, false, seed);
}

/*
 * cs_index_init_wide
 *		A table whose blocks reach CS_INDEX_WIDE_BLOCKS: a device with CS_FEAT_INCOMPAT_INDEX64.
 *
 * As cs_index_init, at 25 bytes a slot rather than 24; `max_bytes` counts both.
 */
void cs_index_init_wide(cs_index *ix, size_t hint, uint64_t max_bytes)
{
	index_init(ix, hint, max_bytes, true, index_new_seed());
}

void cs_index_destroy(cs_index *ix)
{
	free(ix->slots);
	free(ix->hi);
	memset(ix, 0, sizeof *ix);
}

void cs_index_clear(cs_index *ix)
{
	memset(ix->slots, 0, ix->cap * sizeof *ix->slots);
	if (ix->hi)
		memset(ix->hi, 0, ix->cap);
	ix->count = 0;
	ix->changes++;
}

/* The block slot `i` names, whole. */
static inline uint64_t slot_block(const cs_index *ix, size_t i)
{
	uint64_t blk = ix->slots[i].blk;
	if (ix->hi)
		blk |= (uint64_t)ix->hi[i] << 32;
	return blk;
}

/* Store `blk` in slot `i`; the caller has checked cs_index_reaches. */
static inline void slot_set_block(cs_index *ix, size_t i, uint64_t blk)
{
	ix->slots[i].blk = (uint32_t)blk;
	if (ix->hi)
		ix->hi[i] = (uint8_t)(blk >> 32);
}

/* Index of the slot holding this id, or of the first empty slot on its probe path. */
static size_t probe(const cs_index_slot *slots, size_t cap, uint64_t seed, uint64_t hi,
		    uint64_t lo, bool *found)
{
	size_t mask = cap - 1;
	size_t i = (size_t)slot_hash(seed, hi, lo) & mask;

	for (;;) {
		const cs_index_slot *s = &slots[i];
		if (slot_empty(s)) {
			*found = false;
			return i;
		}
		if (s->id_hi == hi && s->id_lo == lo) {
			*found = true;
			return i;
		}
		i = (i + 1) & mask;
	}
}

/*
 * index_resize
 *		Move every entry into a new table of `new_cap` slots (a larger power of two).
 *
 * Returns false, with the table as it was, when the allocation fails. Changes the generation.
 */
static bool index_resize(cs_index *ix, size_t new_cap)
{
	/* Every size is a power of two, which the probe mask depends on. */
	ISO_DASSERT(iso_is_pow2(new_cap) && new_cap > ix->cap);

	cs_index_slot *slots = calloc(new_cap, sizeof *slots);
	uint8_t *hi = ix->hi ? calloc(new_cap, 1) : NULL;
	if (!slots || (ix->hi && !hi)) {
		/* A device that cannot grow its index refuses writes; it does not abort the daemon,
		 * because the other devices on this node are still perfectly usable. */
		LOG_WARN("chunkstore index: cannot grow to %zu slots (%zu MiB)", new_cap,
			 new_cap * cs_index_slot_bytes(ix) / (size_t)ISO_MIB);
		free(slots);
		free(hi);
		return false;
	}

	for (size_t i = 0; i < ix->cap; i++) {
		if (slot_empty(&ix->slots[i]))
			continue;
		bool found;
		size_t j = probe(slots, new_cap, ix->hash_seed, ix->slots[i].id_hi,
				 ix->slots[i].id_lo, &found);
		slots[j] = ix->slots[i];
		if (hi)
			hi[j] = ix->hi[i];
	}

	free(ix->slots);
	free(ix->hi);
	ix->slots = slots;
	ix->hi = hi;
	ix->cap = new_cap;
	/* A resize moves entries, which invalidates any fuzzy checkpoint walk in progress. */
	ix->generation_seed = atomic_fetch_add(&index_generation_counter, 1) + 1;
	ix->resizes++;
	return true;
}

static bool index_grow(cs_index *ix)
{
	if (ix->cap >= ix->max_slots)
		return false;
	if (ix->cap > SIZE_MAX / (2 * cs_index_slot_bytes(ix)))
		return false;

	size_t new_cap = ISO_MIN(ix->cap * 2, ix->max_slots);
	if (new_cap <= ix->cap)
		return false;
	return index_resize(ix, new_cap);
}

/*
 * cs_index_reserve
 *		Grow the table, if it must, so that `n` entries fit without a further grow.
 *
 * For a caller that knows how many entries are coming -- the open, from the checkpoint's count:
 * one allocation and one move of what the table already holds, where the puts would have doubled
 * it log2(n / 64) times and moved every entry about once more. Never shrinks the table; keeps
 * every entry and the seed; stops at `max_slots`, past which the puts are refused as they would
 * have been. Returns true when the table now holds `n` entries without a grow, false when it
 * cannot: the cap, or an allocation that failed, which is logged as a grow's is and leaves the
 * table as it was, so the puts after it grow it as they would have. Changes the generation when
 * it moves the entries.
 */
bool cs_index_reserve(cs_index *ix, size_t n)
{
	/* Past this `n * CS_INDEX_LOAD_DEN` would wrap; no table that large can be allocated. */
	if (n > SIZE_MAX / (2 * CS_INDEX_LOAD_DEN * cs_index_slot_bytes(ix)))
		return false;
	/*
	 * No clamp is needed after the doubling: the table is a power of two no larger than
	 * `max_slots`, which is either a power of two too (cs_index_init rounds a memory cap down to
	 * one) or SIZE_MAX, so the loop stops at max_slots exactly and never passes it. The guard
	 * above keeps `cap * 2` from wrapping before the load test is met.
	 */
	size_t cap = ix->cap;
	while (n * CS_INDEX_LOAD_DEN >= cap * CS_INDEX_LOAD_NUM && cap < ix->max_slots)
		cap *= 2;
	if (cap > ix->cap && !index_resize(ix, cap))
		return false;
	return n * CS_INDEX_LOAD_DEN < ix->cap * CS_INDEX_LOAD_NUM;
}

iso_err cs_index_put(cs_index *ix, const cs_chunk_id *id, uint64_t blk, uint32_t len)
{
	uint64_t hi = cs_id_hi(id), lo = cs_id_lo(id);

	/* An all-zero id is the empty-slot marker, so it cannot be stored. The metadata service
	 * never issues one; a caller that manages to is a bug worth catching loudly. */
	if (hi == 0 && lo == 0)
		return ISO_ERR_INVAL;
	/* Refused, never truncated: a block held modulo the table's reach reads back as another
	 * record (#422). */
	if (!cs_index_reaches(ix, blk))
		return ISO_ERR_RANGE;

	bool found;
	size_t i = probe(ix->slots, ix->cap, ix->hash_seed, hi, lo, &found);

	if (found) {
		slot_set_block(ix, i, blk);
		ix->slots[i].len = len;
		ix->changes++;
		return ISO_OK;
	}

	if ((ix->count + 1) * CS_INDEX_LOAD_DEN >= ix->cap * CS_INDEX_LOAD_NUM) {
		if (!index_grow(ix))
			return ISO_ERR_FULL;
		i = probe(ix->slots, ix->cap, ix->hash_seed, hi, lo, &found);
	}

	ix->slots[i].id_hi = hi;
	ix->slots[i].id_lo = lo;
	slot_set_block(ix, i, blk);
	ix->slots[i].len = len;
	ix->count++;
	ix->changes++;
	return ISO_OK;
}

bool cs_index_get(const cs_index *ix, const cs_chunk_id *id, uint64_t *blk, uint32_t *len)
{
	uint64_t hi = cs_id_hi(id), lo = cs_id_lo(id);
	if ((hi == 0 && lo == 0) || ix->count == 0)
		return false;

	bool found;
	size_t i = probe(ix->slots, ix->cap, ix->hash_seed, hi, lo, &found);
	if (!found)
		return false;

	if (blk)
		*blk = slot_block(ix, i);
	if (len)
		*len = ix->slots[i].len;
	return true;
}

bool cs_index_del(cs_index *ix, const cs_chunk_id *id)
{
	uint64_t hi = cs_id_hi(id), lo = cs_id_lo(id);
	if ((hi == 0 && lo == 0) || ix->count == 0)
		return false;

	bool found;
	size_t i = probe(ix->slots, ix->cap, ix->hash_seed, hi, lo, &found);
	if (!found)
		return false;

	memset(&ix->slots[i], 0, sizeof ix->slots[i]);
	if (ix->hi)
		ix->hi[i] = 0;
	ix->count--;
	ix->changes++;

	/* Backward-shift deletion. Tombstones would be simpler, but a device that churns -- and
	 * every device does, through GC and overwrite -- would accumulate them until lookups
	 * degraded to a scan, and there is nowhere to run a compaction pass from. */
	size_t mask = ix->cap - 1;
	size_t hole = i;
	size_t j = (i + 1) & mask;

	while (!slot_empty(&ix->slots[j])) {
		size_t ideal =
			(size_t)slot_hash(ix->hash_seed, ix->slots[j].id_hi, ix->slots[j].id_lo) &
			mask;
		size_t dist_from_hole = (j - hole) & mask;
		size_t dist_ideal = (j - ideal) & mask;

		if (dist_ideal >= dist_from_hole) {
			ix->slots[hole] = ix->slots[j];
			memset(&ix->slots[j], 0, sizeof ix->slots[j]);
			if (ix->hi) {
				ix->hi[hole] = ix->hi[j];
				ix->hi[j] = 0;
			}
			hole = j;
		}
		j = (j + 1) & mask;
	}
	return true;
}

/* ------------------------------------------------------------------ iteration */

uint64_t cs_index_generation(const cs_index *ix)
{
	return ix->generation_seed;
}

bool cs_index_iter_stale(const cs_index *ix, const cs_index_iter *it)
{
	return ix->generation_seed != it->generation;
}

size_t cs_index_iter_next(const cs_index *ix, cs_index_iter *it, cs_index_item *out, size_t max)
{
	size_t n = 0;
	while (it->slot < ix->cap && n < max) {
		size_t i = it->slot++;
		const cs_index_slot *s = &ix->slots[i];
		if (slot_empty(s))
			continue;
		out[n].id_hi = s->id_hi;
		out[n].id_lo = s->id_lo;
		out[n].blk = slot_block(ix, i);
		out[n].len = s->len;
		n++;
	}
	return n;
}
