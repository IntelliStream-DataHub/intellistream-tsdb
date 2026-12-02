/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_trash.c
 *	  The trash: an orphan sweep's deletes, delayed (plan 28z-v, P1-11).
 *
 * INTERFACE ROUTINES
 *		cs_trash_init		- set up an empty table for a device being opened
 *		cs_trash_free		- release the table of a device being closed
 *		cs_trash_clear		- drop every entry (a full scan rebuilds the index)
 *		cs_trash_mark_restore	- count a restore: the sweep was wrong, hold the rest
 *		cs_trash_forget		- drop the entry of an id whose record is changing
 *		cs_trash_moved		- follow the collector's relocation of a trashed chunk
 *		cs_trash_has		- whether an id is trashed at the record the index names
 *		cs_trash_told		- whether the scrub reported a trashed record damaged already
 *		cs_trash_note_told	- remember that the scrub reported a trashed record damaged
 *		cs_trash_save		- copy the table into a checkpoint payload's tail
 *		cs_trash_load		- add one entry from a checkpoint payload
 *		cs_trash_prune		- after replay, drop entries the index disagrees with
 *		cs_trash_add_locked	- trash a sweep's ids, each at the block it listed
 *		cs_trash_walk_locked	- the collector's bounded walk: prune, count what is due
 *		cs_trash_ask_locked	- the due entries a leader is asked about, from its own cursor
 *		cs_trash_is_due		- whether an id's entry is at a block and due
 *
 * NOTES
 *	  The sweep decides a chunk is an orphan from one missing index row. When that row went
 *	  missing for a reason the sweep cannot see -- a restored store, a dropped page, a bug --
 *	  the delete is the loss, and nothing undoes it. So a sweep's delete is a trash entry
 *	  instead: the chunk stays where it is, indexed and readable, its space used, until the
 *	  grace has gone by and the metadata leader, asked again then, confirms it (plan 28z-vii:
 *	  its own store and one follower's both judge it an orphan; cs_trash_decide in cs_dev.c);
 *	  the collector thread only counts what is due. A read of it in the meantime, or either
 *	  witness saying live, is the proof that the sweep was wrong, and rewrites it
 *	  (cs_trash_restore).
 *
 *	  The rule that keeps the table from ever deleting something live: an entry holds only
 *	  while the index names the very record it was made for. Any newer record of the id -- a
 *	  put, a repair, a restore -- and its delete drop the entry as they change the index
 *	  (cs_trash_forget, called from each of those places), and the collector's relocation
 *	  moves the entry with the chunk (cs_trash_moved). What the checkpoint brings back is
 *	  checked against the replayed index (cs_trash_prune). So every way of losing an entry
 *	  leaves its chunk present: the failures all fall on the side of keeping.
 *
 *	  A trashed chunk that rots is reported by the scrub once an entry, not every pass
 *	  (#547): the leader trashes what a damage report names when no object owns it, and a
 *	  chunk that stays indexed is one the scrub walks. `trash_told` remembers, in memory and
 *	  slot for slot, the entries whose record the scrub has reported; it goes with the entry,
 *	  so a newer record of the id is reported again. Not "the scrub skips the trash": a live
 *	  chunk a wrong sweep trashed is saved, when it rots, by exactly that one report -- the
 *	  leader finds it placed and repairs it, and the repair's record ends the entry.
 *
 *	  Locking: every function but cs_trash_init and cs_trash_free runs with dev->lock held;
 *	  those two run while the device is built or torn down, when nothing else can reach it.
 *	  Nothing here does I/O: the table is made durable by the checkpoint (cs_ckpt.c), whose
 *	  payload's tail it is.
 *
 *-------------------------------------------------------------------------
 */

#include "chunkstore/cs_internal.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"

/*
 * cs_trash_init
 *		Set up an empty trash for a device being opened.
 *
 * No lock: nothing else can reach the device yet. Allocates nothing; the table grows on its
 * first add.
 */
void cs_trash_init(cs_device *dev)
{
	dev->trash = NULL;
	dev->trash_told = NULL;
	dev->n_trash = 0;
	dev->trash_cap = 0;
	dev->trash_bytes = 0;
	dev->trash_gen = 0;
	dev->trash_saved_gen = 0;
	dev->trash_next_ns = UINT64_MAX;
	dev->trash_ckpt_at_ns = 0;
	dev->trash_cycle_min = UINT64_MAX;
	dev->trash_cycle_due = 0;
	dev->trash_due = 0;
	dev->trash_cursor = 0;
	dev->trash_ask_cursor = 0;
	dev->trash_walk = CS_TRASH_WALK;
	dev->trash_restored_saved = 0;
	dev->trash_mark_save_ns = CS_TRASH_MARK_SAVE_NS;
	cs_index_init(&dev->trash_ix, 0, 0);
}

/*
 * cs_trash_free
 *		Release the table and its index, for a device being closed.
 *
 * No lock: nothing else can reach the device any more. The entries are not saved here; what
 * the last checkpoint holds is what a reopen brings back.
 */
void cs_trash_free(cs_device *dev)
{
	free(dev->trash);
	free(dev->trash_told);
	dev->trash = NULL;
	dev->trash_told = NULL;
	dev->n_trash = dev->trash_cap = 0;
	cs_index_destroy(&dev->trash_ix);
}

/*
 * cs_trash_clear
 *		Drop every entry and the restore mark.
 *
 * Caller holds dev->lock. A full scan's index starts empty, and so does what it trashed: the
 * chunks stay, live, and the next sweep finds any orphan among them again.
 */
void cs_trash_clear(cs_device *dev)
{
	if (dev->n_trash)
		dev->trash_gen++;
	dev->n_trash = 0;
	dev->stats.trash_restored = 0;
	dev->trash_bytes = 0;
	dev->trash_next_ns = UINT64_MAX;
	dev->trash_cycle_min = UINT64_MAX;
	dev->trash_cycle_due = 0;
	dev->trash_due = 0;
	dev->trash_cursor = 0;
	dev->trash_ask_cursor = 0;
	cs_index_clear(&dev->trash_ix);
}

/*
 * cs_trash_mark_restore
 *		Count that a read or a writer restored a trashed chunk (its entry already dropped).
 *
 * Caller holds dev->lock. The sweep that trashed it was wrong, so the mark holds the expiry of
 * every entry left -- unless none is left, when there is nothing to hold. The mark is saved
 * by a checkpoint taken sooner than the table's own (CS_TRASH_MARK_SAVE_NS).
 */
void cs_trash_mark_restore(cs_device *dev)
{
	if (dev->n_trash)
		dev->stats.trash_restored++;
}

static void entry_id(const cs_trash_entry64 *e, cs_chunk_id *id)
{
	cs_id_from_parts(id, e->id_hi, e->id_lo);
}

/* Slot `slot` leaves the table: the last entry takes its place. A slot behind the walk's cursor
 * takes an entry the cycle may not have seen, so its expiry joins the cycle's: the cycle's end
 * then starts the next at once rather than sleeping past it. */
static void drop_slot(cs_device *dev, uint32_t slot)
{
	cs_chunk_id id;
	entry_id(&dev->trash[slot], &id);
	dev->trash_bytes -= ISO_MIN(dev->trash_bytes, (uint64_t)dev->trash[slot].len);
	cs_index_del(&dev->trash_ix, &id);
	uint32_t last = dev->n_trash - 1;
	if (slot != last) {
		dev->trash[slot] = dev->trash[last];
		dev->trash_told[slot] = dev->trash_told[last];
		cs_chunk_id moved;
		entry_id(&dev->trash[slot], &moved);
		(void)cs_index_put(&dev->trash_ix, &moved, 0, slot);
		if (slot < dev->trash_cursor && dev->trash[slot].expires_ns < dev->trash_cycle_min)
			dev->trash_cycle_min = dev->trash[slot].expires_ns;
	}
	dev->n_trash = last;
	dev->trash_gen++;
	if (!last) {
		dev->stats.trash_restored = 0; /* nothing left that a wrong sweep trashed */
		dev->trash_due = 0;
	}
}

/* Add `e` (its id not in the table). False when memory or the index refuses it, which leaves the
 * chunk untrashed -- live -- and is said by the caller. */
static bool add_entry(cs_device *dev, const cs_trash_entry64 *e)
{
	if (dev->n_trash == UINT32_MAX)
		return false;
	if (dev->n_trash == dev->trash_cap) {
		uint32_t cap = dev->trash_cap ? dev->trash_cap * 2 : 64;
		if (cap < dev->trash_cap)
			cap = UINT32_MAX;
		/* The marks first: a table that then fails to grow keeps marks longer than it,
		 * which the next growth reuses. */
		uint8_t *told = realloc(dev->trash_told, cap);
		if (!told)
			return false;
		dev->trash_told = told;
		cs_trash_entry64 *grown = realloc(dev->trash, (size_t)cap * sizeof *grown);
		if (!grown)
			return false;
		dev->trash = grown;
		dev->trash_cap = cap;
	}
	cs_chunk_id id;
	entry_id(e, &id);
	if (cs_index_put(&dev->trash_ix, &id, 0, dev->n_trash) != ISO_OK)
		return false;
	dev->trash_told[dev->n_trash] = 0;
	dev->trash[dev->n_trash++] = *e;
	dev->trash_bytes += e->len;
	if (e->expires_ns < dev->trash_next_ns)
		dev->trash_next_ns = e->expires_ns;
	dev->trash_gen++;
	return true;
}

/* The slot of `id`, or UINT32_MAX. */
static uint32_t find_slot(const cs_device *dev, const cs_chunk_id *id)
{
	if (!dev->n_trash)
		return UINT32_MAX;
	uint32_t slot;
	if (!cs_index_get(&dev->trash_ix, id, NULL, &slot) || slot >= dev->n_trash)
		return UINT32_MAX;
	return slot;
}

/*
 * cs_trash_forget
 *		Drop `id`'s entry: its index entry is about to change other than by a relocation.
 *
 * Caller holds dev->lock. A trashed copy is no longer the chunk once a newer record or a
 * delete replaces it, so the entry must not outlive the record it was made for. One lookup
 * when nothing is trashed.
 */
void cs_trash_forget(cs_device *dev, const cs_chunk_id *id)
{
	uint32_t slot = find_slot(dev, id);
	if (slot != UINT32_MAX)
		drop_slot(dev, slot);
}

/*
 * cs_trash_moved
 *		The collector moved `id` from `old_blk` to `new_blk`: the entry follows it.
 *
 * Caller holds dev->lock. An entry that named the old copy names the new one, so the chunk
 * stays trashed and its space stays used; one that named another record is dropped.
 */
void cs_trash_moved(cs_device *dev, const cs_chunk_id *id, uint64_t old_blk, uint64_t new_blk)
{
	uint32_t slot = find_slot(dev, id);
	if (slot == UINT32_MAX)
		return;
	if (dev->trash[slot].blk != old_blk) {
		drop_slot(dev, slot); /* it named some other record: not this chunk's */
		return;
	}
	dev->trash[slot].blk = new_blk;
	dev->trash_gen++;
}

/*
 * cs_trash_has
 *		Whether `id` is trashed at `blk`, the record the index names.
 *
 * Caller holds dev->lock.
 */
bool cs_trash_has(const cs_device *dev, const cs_chunk_id *id, uint64_t blk)
{
	uint32_t slot = find_slot(dev, id);
	return slot != UINT32_MAX && dev->trash[slot].blk == blk;
}

/*
 * cs_trash_told
 *		Whether `id` is trashed at `blk` and the scrub has reported that record damaged.
 *
 * Caller holds dev->lock. The scrub passes over such a record (#547): its one report has
 * gone to the leader, which trashed it because nothing owns it.
 */
bool cs_trash_told(const cs_device *dev, const cs_chunk_id *id, uint64_t blk)
{
	uint32_t slot = find_slot(dev, id);
	return slot != UINT32_MAX && dev->trash[slot].blk == blk && dev->trash_told[slot];
}

/*
 * cs_trash_note_told
 *		The scrub reported `id`'s record at `blk` damaged: remember it, if that record is
 *		trashed.
 *
 * Caller holds dev->lock. A record not trashed is not remembered: its report is the leader's
 * only news of damage it may yet repair, and is made every pass (#292). The mark lives as long
 * as the entry.
 *
 * XXX a lost report of a live chunk wrongly trashed (a leader change as it was sent) leaves the
 * chunk silent until the device is next mounted: a wrong sweep, rot and a lost report together.
 */
void cs_trash_note_told(cs_device *dev, const cs_chunk_id *id, uint64_t blk)
{
	uint32_t slot = find_slot(dev, id);
	if (slot != UINT32_MAX && dev->trash[slot].blk == blk)
		dev->trash_told[slot] = 1;
}

/*
 * cs_trash_save
 *		Copy at most `max` entries to `out`, the checkpoint payload's tail; returns how many.
 *
 * Each is a cs_trash_entry64 on a device with CS_FEAT_INCOMPAT_INDEX64 and a cs_trash_entry on
 * any other (cs_geom_trash_entry_bytes). Caller holds dev->lock. What does not fit is left out: its chunk stays live after a crash,
 * and the caller counts the table unsaved.
 */
uint32_t cs_trash_save(const cs_device *dev, void *out, uint32_t max)
{
	uint32_t n = ISO_MIN(max, dev->n_trash);
	if (dev->geom.index64) {
		if (n)
			memcpy(out, dev->trash, (size_t)n * sizeof(cs_trash_entry64));
		return n;
	}
	/* A narrow device's entries are 40 bytes, its blocks below 2^32 (its index holds no
	 * other), so the narrowing loses nothing. */
	for (uint32_t i = 0; i < n; i++) {
		const cs_trash_entry64 *w = &dev->trash[i];
		cs_trash_entry e = {
			.id_hi = w->id_hi,
			.id_lo = w->id_lo,
			.blk = (uint32_t)w->blk,
			.len = w->len,
			.expires_ns = w->expires_ns,
			.trashed_ns = w->trashed_ns,
		};
		memcpy((uint8_t *)out + (size_t)i * sizeof e, &e, sizeof e);
	}
	return n;
}

/*
 * cs_trash_load
 *		Add one entry from a checkpoint payload; cs_trash_prune checks it after replay.
 *
 * Caller holds dev->lock. A duplicate keeps the first; out of memory leaves the chunk live
 * (logged), which only delays its delete to the next sweep.
 */
void cs_trash_load(cs_device *dev, const cs_trash_entry64 *e)
{
	cs_chunk_id id;
	entry_id(e, &id);
	if (find_slot(dev, &id) != UINT32_MAX)
		return; /* a duplicate in the payload: the first holds */
	if (!add_entry(dev, e))
		LOG_WARN("chunkstore: out of memory loading the trash; a trashed chunk stays live "
			 "and the next orphan sweep finds it again");
}

/*
 * cs_trash_prune
 *		After replay, drop every entry whose id the index lacks or names at another block.
 *
 * Caller holds dev->lock. Sets the next expiry and restarts the walk.
 */
void cs_trash_prune(cs_device *dev)
{
	uint32_t i = 0;
	uint64_t next = UINT64_MAX;
	while (i < dev->n_trash) {
		const cs_trash_entry64 *e = &dev->trash[i];
		cs_chunk_id id;
		entry_id(e, &id);
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &id, &blk, &len) || blk != e->blk) {
			drop_slot(dev, i); /* the last moved into slot i: look at it again */
			continue;
		}
		if (e->expires_ns < next)
			next = e->expires_ns;
		i++;
	}
	dev->trash_next_ns = next;
	dev->trash_cursor = 0;
	dev->trash_cycle_min = UINT64_MAX;
	dev->trash_cycle_due = 0;
}

/* --------------------------------------------------------------- the operations, under the lock */

/*
 * cs_trash_add_locked
 *		Trash each of `ids` whose index still names `blocks[i]`, expiring at now + grace.
 *
 * Caller holds dev->lock. Returns how many were added; counts in `*moved` the ids the index
 * names elsewhere (a copy written since the sweep's listing, #343: the chunk, not an orphan).
 * An id gone already or trashed already is skipped (its first expiry holds). Out of memory
 * stops early, leaving the rest live. Nothing is durable on return: the next checkpoint saves
 * the entries, and a crash before it leaves the chunks live.
 */
size_t cs_trash_add_locked(cs_device *dev, const cs_chunk_id *ids, const uint64_t *blocks,
			   size_t n, uint64_t now_ns, uint64_t grace_ns, size_t *moved)
{
	size_t trashed = 0;
	uint64_t expires = now_ns + grace_ns < now_ns ? UINT64_MAX : now_ns + grace_ns;
	for (size_t i = 0; i < n; i++) {
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &ids[i], &blk, &len))
			continue; /* gone already */
		if (blk != blocks[i]) {
			if (moved)
				(*moved)++; /* a copy written since the listing: the chunk, not an orphan */
			continue;
		}
		if (find_slot(dev, &ids[i]) != UINT32_MAX)
			continue; /* trashed already: its first expiry holds */
		cs_trash_entry64 e = {
			.id_hi = cs_id_hi(&ids[i]),
			.id_lo = cs_id_lo(&ids[i]),
			.blk = blk,
			.len = len,
			.expires_ns = expires,
			.trashed_ns = now_ns,
		};
		if (!add_entry(dev, &e)) {
			LOG_WARN("chunkstore: out of memory trashing a chunk; it stays live and the next "
				 "orphan sweep finds it again");
			break;
		}
		trashed++;
	}
	return trashed;
}

/*
 * cs_trash_walk_locked
 *		The collector's step over the table: a walk of at most trash_walk entries from
 *		trash_cursor that drops every entry the index disagrees with and counts the due ones.
 *
 * Caller holds dev->lock. Frees nothing (plan 28z-vii): a due entry waits for the metadata
 * leader's confirmation (cs_trash_decide). The count a whole cycle saw is what the device
 * reports (trash_due), so the leader knows to ask; part way through a cycle the larger of it and
 * the last cycle's. When a cycle ends, the next starts at the earliest expiry it saw -- at once
 * if that is past but nothing was due (an entry moved behind the cursor), and not before
 * CS_TRASH_RECOUNT_NS when due entries wait: they may wait for days (a held sweep, an older
 * leader), and walking them every wake would hold the device lock for nothing. That minute is
 * for waiting entries only: a confirmed free that leaves nothing counted while entries remain
 * (free_confirmed in cs_dev.c) asks for a walk at the next wake, so an entry not yet due at this
 * walk is counted when it comes due rather than a minute later (#2027).
 */
void cs_trash_walk_locked(cs_device *dev, uint64_t now_ns)
{
	if (dev->trash_cursor >= dev->n_trash) { /* a cycle starts */
		dev->trash_cursor = 0;
		dev->trash_cycle_min = UINT64_MAX;
		dev->trash_cycle_due = 0;
	}
	uint32_t looked = 0;
	uint32_t i = dev->trash_cursor;
	while (i < dev->n_trash && looked < dev->trash_walk) {
		looked++;
		const cs_trash_entry64 *e = &dev->trash[i];
		cs_chunk_id id;
		entry_id(e, &id);
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &id, &blk, &len) || blk != e->blk) {
			drop_slot(dev, i); /* not the chunk any more: never deleted for this entry */
			continue;
		}
		if (e->expires_ns < dev->trash_cycle_min)
			dev->trash_cycle_min = e->expires_ns;
		if (e->expires_ns <= now_ns)
			dev->trash_cycle_due++;
		i++;
	}
	dev->trash_cursor = i;
	if (i < dev->n_trash) {
		dev->trash_due = ISO_MAX(dev->trash_due, dev->trash_cycle_due);
		dev->trash_next_ns = now_ns;
		return;
	}
	dev->trash_due = dev->trash_cycle_due;
	if (dev->trash_cycle_min > now_ns)
		dev->trash_next_ns = dev->trash_cycle_min;
	else if (dev->trash_cycle_due == 0)
		dev->trash_next_ns = now_ns;
	else
		dev->trash_next_ns = now_ns + CS_TRASH_RECOUNT_NS;
}

/*
 * cs_trash_ask_locked
 *		Up to `max` entries due at `now_ns` (plan 28z-vii), from a wrapping walk of at most
 *		trash_walk slots that starts where the last ask stopped.
 *
 * Caller holds dev->lock. Changes nothing but the ask's own cursor: an entry the index
 * disagrees with is skipped, not dropped (the collector's walk drops it), so the leader is
 * asked only about the record each entry was made for. Not the collector's cursor: entries a
 * leader keeps round after round (young to it, a follower behind) would fill every answer from
 * the same place and starve the rest.
 */
size_t cs_trash_ask_locked(cs_device *dev, uint64_t now_ns, cs_trash_due_entry *out, size_t max)
{
	uint32_t total = dev->n_trash;
	if (!total || !max)
		return 0;
	uint32_t i = dev->trash_ask_cursor < total ? dev->trash_ask_cursor : 0;
	uint32_t walk = ISO_MIN(dev->trash_walk, total);
	size_t n = 0;
	for (uint32_t looked = 0; looked < walk && n < max; looked++) {
		const cs_trash_entry64 *e = &dev->trash[i];
		if (++i == total)
			i = 0;
		if (e->expires_ns > now_ns)
			continue;
		cs_chunk_id id;
		entry_id(e, &id);
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &id, &blk, &len) || blk != e->blk)
			continue;
		out[n].id = id;
		out[n].blk = e->blk;
		out[n].len = e->len;
		out[n].trashed_ns = e->trashed_ns;
		n++;
	}
	dev->trash_ask_cursor = i;
	return n;
}

/*
 * cs_trash_is_due
 *		Whether `id` is trashed at `blk` and its grace is over at `now_ns`.
 *
 * Caller holds dev->lock, and checks that the index names `blk` (an entry outlives no record,
 * but the caller is about to delete by id).
 */
bool cs_trash_is_due(const cs_device *dev, const cs_chunk_id *id, uint64_t blk, uint64_t now_ns)
{
	uint32_t slot = find_slot(dev, id);
	return slot != UINT32_MAX && dev->trash[slot].blk == blk &&
	       dev->trash[slot].expires_ns <= now_ns;
}
