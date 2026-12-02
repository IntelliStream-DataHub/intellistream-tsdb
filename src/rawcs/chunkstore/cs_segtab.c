/* SPDX-License-Identifier: AGPL-3.0-only */
#include "chunkstore/cs_segtab.h"

#include <stdlib.h>
#include <string.h>

#include "chunkstore/cs_format.h"
#include "common/log.h"

/* GC needs somewhere to copy live records to before it can free anything, so a device that has
 * run completely out of free segments cannot be collected at all. The reserve is what keeps that
 * from happening: puts are refused while these remain, GC still runs. */
#define CS_GC_RESERVE_MIN 4
#define CS_GC_RESERVE_PCT 2
/* A reserve larger than the put line's share, so tombstones of deletes spread over every segment
 * fit in it before any segment is worth collecting (CS_GC_PUTLINE_GAIN_DIV's NOTE). */
_Static_assert(CS_GC_RESERVE_PCT * CS_GC_PUTLINE_GAIN_DIV > 100,
	       "the reserve must hold more than a sixty-fourth of the device in tombstones");

/* Collect early enough that the reserve is never actually needed in steady state. */
#define CS_GC_TRIGGER_MIN 8
#define CS_GC_TRIGGER_PCT 5

/* Where the rotating allocator last stopped. Kept outside the table so a reset does not restart
 * the sweep at zero and re-concentrate wear on the low segments. */
static uint64_t alloc_cursor_of(const cs_segtab *t)
{
	/* Derived from the running totals rather than stored: any starting point is correct, and
	 * this one moves as the device fills without needing its own field in the checkpoint. */
	return t->count ? (t->data_segments + t->ckpt_segments) % t->count : 0;
}

void cs_segtab_init(cs_segtab *t, const cs_geom *g)
{
	memset(t, 0, sizeof *t);
	t->count = g->segment_count;
	t->segment_blocks = g->segment_blocks;
	t->block_size = g->block_size;
	t->seg = iso_xcalloc(t->count ? t->count : 1, sizeof *t->seg);
	t->free_segments = t->count;
}

/*
 * cs_segtab_attach_zones
 *		Give the allocator a host-managed device's zone table, segment 0 starting at byte `off0`.
 *
 * Segment `s` is then zone `zone0 + s`, zone0 being the zone at `off0`. Returns false, and leaves
 * the table detached (the allocator orders as without one), unless segment 0 starts a zone and
 * every segment has its zone in the table: a misaligned segment would be judged by the zone
 * holding its first byte only, and one past the table would read another's answer. The caller
 * has checked that a segment is exactly one zone, and says so in the log on false. Called at
 * open, before anything is allocated; `zones` is not owned and must outlive the segment table.
 */
bool cs_segtab_attach_zones(cs_segtab *t, cs_zonetab *zones, uint64_t off0)
{
	t->zones = NULL;
	t->zone0 = 0;
	if (!zones || zones->count == 0 || zones->zone_bytes == 0 || off0 % zones->zone_bytes != 0)
		return false;
	uint64_t zone0 = cs_zonetab_zone_of(zones, off0);
	if (zone0 > zones->count || t->count > zones->count - zone0)
		return false;
	t->zones = zones;
	t->zone0 = zone0;
	return true;
}

void cs_segtab_destroy(cs_segtab *t)
{
	free(t->seg);
	memset(t, 0, sizeof *t);
}

void cs_segtab_reset(cs_segtab *t)
{
	/* This also clears the quarantine flags, and that is deliberate: a reset is a rebuild from a
	 * device scan, which happens only when both checkpoint roots are gone. The scan can see what
	 * each segment holds but not which regions were retired, so the honest result is a device
	 * that has forgotten and will re-learn by probing -- rather than one that keeps a list it
	 * can no longer justify. */
	memset(t->seg, 0, t->count * sizeof *t->seg);
	t->free_segments = t->count;
	t->data_segments = 0;
	t->ckpt_segments = 0;
	t->total_live_bytes = 0;
	t->used_blocks = 0;
	t->quarantined = 0;
	t->quarantined_free = 0;
	t->held = 0;
	t->held_free = 0;
	t->gen++;
}

void cs_segtab_set_quarantined(cs_segtab *t, uint64_t seg_no, bool on)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s)
		return;

	bool was = (s->flags & CS_SEG_F_QUARANTINED) != 0;
	if (was == on)
		return;
	/* A parole may clear what a probe retired; what the drive retired is not the probe's. */
	if (!on && (s->flags & CS_SEG_F_ZONE_BAD))
		return;

	if (on)
		s->flags |= CS_SEG_F_QUARANTINED;
	else
		s->flags &= (uint16_t)~CS_SEG_F_QUARANTINED;

	t->quarantined += on ? 1 : -1;
	if (s->seg_type == CS_SEG_FREE)
		t->quarantined_free += on ? 1 : -1;
	if (s->flags & CS_SEG_F_ZONE_HELD)
		t->held_free += on ? -1 : 1;
	t->gen++;
}

/*
 * cs_segtab_set_held
 *		Hold a FREE slot's zone, or let it go (plan 3b-4-z5).
 *
 * A held slot stays FREE, and comes off the allocatable count the put reserve goes by: counted, it
 * would admit a put that then finds no candidate. Holding anything but a FREE slot does nothing,
 * since only a FREE slot's zone can be reset behind the store's back. Caller holds the device lock.
 */
void cs_segtab_set_held(cs_segtab *t, uint64_t seg_no, bool on)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s || s->seg_type != CS_SEG_FREE || on == ((s->flags & CS_SEG_F_ZONE_HELD) != 0))
		return;
	if (on)
		s->flags |= CS_SEG_F_ZONE_HELD;
	else
		s->flags &= (uint16_t)~CS_SEG_F_ZONE_HELD;
	t->held += on ? 1 : -1;
	if (!(s->flags & CS_SEG_F_QUARANTINED))
		t->held_free += on ? 1 : -1;
	t->gen++;
}

/*
 * cs_segtab_free_seg
 *		Free a segment the store owned, remembering its incarnation.
 *
 * Every free of a named segment comes through here, so the reset gate never meets a FREE slot that
 * forgot what it held: the incarnation reaches the platter with the next root.
 */
void cs_segtab_free_seg(cs_segtab *t, uint64_t seg_no)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s)
		return;
	uint64_t seq = s->seg_seq;
	cs_segtab_set_type(t, seg_no, CS_SEG_FREE, 0);
	s->freed_seq = seq;
}

/*
 * cs_segtab_load_free
 *		Take a FREE slot's fields from a checkpoint's entry.
 */
void cs_segtab_load_free(cs_segtab *t, uint64_t seg_no, uint64_t freed_seq, bool held)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s || s->seg_type != CS_SEG_FREE)
		return;
	s->freed_seq = freed_seq;
	cs_segtab_set_held(t, seg_no, held);
}

void cs_segtab_set_type(cs_segtab *t, uint64_t seg_no, cs_seg_type type, uint64_t seg_seq)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s)
		return;

	/* Take the old type out of the counts before putting the new one in, so the totals stay
	 * correct however many times a segment changes hands. */
	switch ((cs_seg_type)s->seg_type) {
	case CS_SEG_FREE:
		t->free_segments--;
		/* Taken: from here the zone may hold anything, and only a reset makes it EMPTY again
		 * (plan 3b-4-z7a). A hold ends with the FREE state it was a state of: replay can
		 * walk into a held slot, whose records then have a name, and the release adopts one
		 * (plan 3b-4-z5). */
		if (type != CS_SEG_FREE) {
			if (t->zones)
				cs_zonetab_note_used(t->zones, t->zone0 + seg_no);
			cs_segtab_set_held(t, seg_no, false);
		}
		break;
	case CS_SEG_DATA:
		t->data_segments--;
		break;
	case CS_SEG_CKPT:
		t->ckpt_segments--;
		break;
	case CS_SEG_TYPE_MAX:
		break;
	}

	/* A retired segment counts against the allocatable pool only while it is free, and it moves
	 * in and out of free as GC evacuates it. */
	if (s->flags & CS_SEG_F_QUARANTINED) {
		if (s->seg_type == CS_SEG_FREE && type != CS_SEG_FREE)
			t->quarantined_free--;
		else if (s->seg_type != CS_SEG_FREE && type == CS_SEG_FREE)
			t->quarantined_free++;
	}

	s->seg_type = (uint8_t)type;
	s->seg_seq = seg_seq;
	t->gen++;

	switch (type) {
	case CS_SEG_FREE:
		/* Freeing discards the accounting with the data. */
		t->total_live_bytes -= ISO_MIN(t->total_live_bytes, s->live_bytes);
		t->used_blocks -= ISO_MIN(t->used_blocks, (uint64_t)s->used_blocks);
		s->live_bytes = 0;
		s->live_blocks = 0;
		s->live_recs = 0;
		s->used_blocks = 0;
		s->flags &= (uint16_t)~CS_SEG_F_ADOPTED;
		t->free_segments++;
		break;
	case CS_SEG_DATA:
		t->data_segments++;
		break;
	case CS_SEG_CKPT:
		t->ckpt_segments++;
		break;
	case CS_SEG_TYPE_MAX:
		break;
	}
}

void cs_segtab_add_live(cs_segtab *t, uint64_t seg_no, int64_t delta)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	/* A zero-length record is never stored (`store_chunk` refuses one, ISO_ERR_INVAL), so a zero
	 * delta is no record and counts neither a block nor a record (review R8). */
	if (!s || delta == 0)
		return;

	uint64_t len = delta > 0 ? (uint64_t)delta : (uint64_t)(-delta);
	uint64_t blocks = cs_rec_blocks((uint32_t)ISO_MIN(len, (uint64_t)UINT32_MAX), t->block_size);
	if (delta > 0) {
		s->live_bytes += len;
		s->live_blocks += blocks;
		s->live_recs++;
		t->total_live_bytes += len;
		return;
	}

	/* Only a drop can make a segment worth collecting: what a put adds raises its copy's cost. */
	t->gen++;

	/* Saturate rather than wrap. An accounting bug should present as a segment that never gets
	 * collected, not as a device reporting sixteen exabytes free. */
	uint64_t sub = len;
	if (sub > s->live_bytes) {
		LOG_WARN("chunkstore: segment %llu live byte underflow (%llu live, subtracting %llu)",
			 (unsigned long long)seg_no, (unsigned long long)s->live_bytes,
			 (unsigned long long)sub);
		sub = s->live_bytes;
	}
	s->live_bytes -= sub;
	s->live_blocks -= ISO_MIN(s->live_blocks, blocks);
	s->live_recs -= ISO_MIN(s->live_recs, 1u);
	t->total_live_bytes -= ISO_MIN(t->total_live_bytes, sub);
}

void cs_segtab_add_live_bulk(cs_segtab *t, uint64_t seg_no, uint64_t bytes, uint64_t blocks,
			     uint64_t recs)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s)
		return;
	s->live_bytes += bytes;
	s->live_blocks += blocks;
	s->live_recs += recs;
	t->total_live_bytes += bytes;
	t->gen++; /* a load's count: the table is not the one any scan saw */
}

void cs_segtab_set_used(cs_segtab *t, uint64_t seg_no, uint32_t used_blocks)
{
	cs_segtab_slot *s = cs_segtab_at(t, seg_no);
	if (!s)
		return;
	if (used_blocks > t->segment_blocks)
		used_blocks = (uint32_t)t->segment_blocks;
	/* No `gen` bump (review R6): only the head's count grows, at every append, and the head is
	 * never a victim; a segment first counted used is one just opened, which set_type bumped. */

	t->used_blocks -= ISO_MIN(t->used_blocks, (uint64_t)s->used_blocks);
	s->used_blocks = used_blocks;
	t->used_blocks += used_blocks;
}

/* ------------------------------------------------------------------ allocation */

/*
 * alloc_any
 *		The first FREE segment from the rotating cursor that is not retired, and is clean when
 *		`clean` is asked, in a zone the drive calls EMPTY when `empty` is, and not the one held
 *		for the log's next roll unless `take_ahead` is.
 */
static bool alloc_any(cs_segtab *t, uint64_t *seg_no, bool clean, bool empty, bool take_ahead)
{
	if (cs_segtab_allocatable(t) == 0)
		return false;
	if (empty && !t->zones)
		return false;

	uint64_t start = alloc_cursor_of(t);
	for (uint64_t i = 0; i < t->count; i++) {
		uint64_t s = (start + i) % t->count;
		if (t->seg[s].seg_type != CS_SEG_FREE)
			continue;
		if (t->seg[s].flags & CS_SEG_F_ZONE_HELD)
			continue;
		if (empty && !cs_zonetab_empty(t->zones, t->zone0 + s))
			continue;
		/* A segment retired whole is never handed out again. One that merely contains a
		 * retired extent still is: the append path steps around the hole, which is the
		 * whole point of retiring 128 KiB instead of 256 MiB. */
		if (t->seg[s].flags & CS_SEG_F_QUARANTINED)
			continue;
		if (clean && (t->seg[s].flags & CS_SEG_F_WEAK))
			continue;
		if (!take_ahead && t->has_ahead && s == t->ahead)
			continue;
		*seg_no = s;
		return true;
	}
	return false;
}

bool cs_segtab_alloc_clean(cs_segtab *t, uint64_t *seg_no)
{
	/* A device with no unblemished segment left still has to be able to checkpoint, so this
	 * falls back rather than failing: a checkpoint on a segment with a hole is worse than one
	 * on a clean segment and far better than none. An EMPTY zone outranks a clean one (plan
	 * 3b-4-z7a): a hole costs the checkpoint some room, a zone that is not EMPTY may cost a
	 * later look at the device what it holds. The segment held for the log's next roll comes
	 * last within each of the two (plan 3b z0), as in cs_segtab_alloc, which says why. */
	return alloc_any(t, seg_no, true, true, false) || alloc_any(t, seg_no, false, true, false) ||
	       alloc_any(t, seg_no, false, true, true) || alloc_any(t, seg_no, true, false, false) ||
	       alloc_any(t, seg_no, false, false, false) || alloc_any(t, seg_no, false, false, true);
}

/*
 * cs_segtab_alloc_empty
 *		A FREE segment in a zone the drive calls EMPTY, or false: never any other.
 *
 * For the fresh head an open takes when the head zone's write pointer stands above the head (plan
 * 3b-4-z6a): a FREE zone that is not EMPTY may be the one an earlier such open abandoned, or a
 * fresh head whose bridge root a cut lost, and opening a segment resets its zone. False off a
 * device with no zone table. Caller holds what protects the table (the open path).
 *
 * NOTE: never the segment held for the log's next roll (plan 3b z0). Its header has moved its
 * zone's pointer without the zone table noting it, so the table's EMPTY is stale for that zone
 * alone, and this function's promise is what the drive says. The open path runs before anything
 * is opened ahead, so nothing is held there; the refusal is what keeps the promise true for any
 * later caller.
 */
bool cs_segtab_alloc_empty(cs_segtab *t, uint64_t *seg_no)
{
	return alloc_any(t, seg_no, false, true, false);
}

bool cs_segtab_alloc(cs_segtab *t, uint64_t *seg_no)
{
	/* A zone the drive calls EMPTY first (plan 3b-4-z7a). A FREE zone that is not EMPTY may hold
	 * what a later look at the device still needs -- the zone a cut left a head in, #398 -- and
	 * opening a segment resets its zone, so it is taken only when no EMPTY zone is left.
	 *
	 * The segment held for the log's next roll (plan 3b z0) comes last among the EMPTY zones
	 * and before every zone that is not: taking it costs that roll a flush under the device
	 * lock and nothing else, since its zone holds only the orphan header cs_open_ahead wrote
	 * after resetting it, while a zone that is not EMPTY may hold the only copy of records.
	 * Its header is written without the zone table noting the zone used, so the table goes on
	 * calling it EMPTY and the second pass finds it; the last pass is for a held zone the
	 * table no longer calls EMPTY. With no zone table only the two passes that ask nothing of
	 * the zones run, and the held segment is the last resort. */
	if (alloc_any(t, seg_no, false, true, false) || alloc_any(t, seg_no, false, true, true) ||
	    alloc_any(t, seg_no, false, false, false) || alloc_any(t, seg_no, false, false, true))
		return true;
	if (cs_segtab_allocatable(t) == 0)
		return false;

	/* The count said there was one and the scan disagreed: the totals have drifted. Rebuild
	 * them rather than returning a wrong answer. */
	LOG_WARN("chunkstore: segment table reported %llu free (%llu retired) but none found; "
		 "recounting",
		 (unsigned long long)t->free_segments, (unsigned long long)t->quarantined_free);
	cs_segtab_recount(t);
	return false;
}

/*
 * cs_segtab_alloc_ahead
 *		The segment to open ahead of the log's next roll (cs_open_ahead, plan 3b z0), or false
 *		when none should be opened yet.
 *
 * With a zone table, only a zone the drive calls EMPTY (#1257). Opening a segment resets its
 * zone, and a FREE zone that is not EMPTY may hold the only copy of records (#398), so it is reset
 * only when nothing else is left. That is for the roll that needs a segment to find out, not for
 * one a roll ahead of it: a collection may release a zone in between, and a release leaves the
 * zone EMPTY, so cs_segtab_alloc can still spare the other one. No ahead is open when this is
 * called, so nothing is held: `take_ahead` keeps a stale mark from hiding the last EMPTY zone. With
 * no zone table no zone is special, and this is cs_segtab_alloc. Caller holds dev->lock; the
 * segment is not taken, as with the allocators above.
 */
bool cs_segtab_alloc_ahead(cs_segtab *t, uint64_t *seg_no)
{
	if (!t->zones)
		return cs_segtab_alloc(t, seg_no);
	return alloc_any(t, seg_no, false, true, true);
}

/* Segments that still exist as far as the allocator is concerned. Retired regions are not capacity
 * the device has, so every proportion is taken against this rather than against the raw count. */
static uint64_t usable_count(const cs_segtab *t)
{
	return t->count > t->quarantined ? t->count - t->quarantined : 0;
}

uint64_t cs_segtab_reserve(const cs_segtab *t)
{
	uint64_t usable = usable_count(t);
	uint64_t pct = usable * CS_GC_RESERVE_PCT / 100;
	uint64_t want = ISO_MAX(pct, (uint64_t)CS_GC_RESERVE_MIN);

	/* The reserve must never swallow the device. A flat four segments is right for a 4 TB
	 * disk with sixteen thousand of them, and fatal for a small one: the VM tier's 2 GiB
	 * devices hold eight 256 MiB segments, so reserving four would leave half the device
	 * unwritable, and a device with only four segments could not accept a single chunk.
	 *
	 * A quarter of the device is the ceiling, and one segment is the floor -- GC needs
	 * somewhere to evacuate into, and one is enough for that. */
	uint64_t ceiling = ISO_MAX(usable / 4, 1ULL);
	return ISO_MIN(want, ceiling);
}

static uint64_t gc_trigger(const cs_segtab *t)
{
	uint64_t usable = usable_count(t);
	uint64_t pct = usable * CS_GC_TRIGGER_PCT / 100;
	uint64_t want = ISO_MAX(pct, (uint64_t)CS_GC_TRIGGER_MIN);

	/* The trigger has to leave *headroom*, not merely sit above the reserve. At reserve + 1 the
	 * two conditions coincide: the first moment collection is requested is also the first
	 * moment puts are refused, so the device would bounce in and out of full on every cycle
	 * instead of collecting quietly in the background. reserve + 2 is the minimum that leaves a
	 * state where GC is running and writes still succeed. */
	uint64_t floor = cs_segtab_reserve(t) + 2;
	uint64_t ceiling = ISO_MAX(usable / 2, floor);
	return ISO_CLAMP(want, floor, ceiling);
}

bool cs_segtab_should_gc(const cs_segtab *t)
{
	return cs_segtab_allocatable(t) < gc_trigger(t);
}

bool cs_segtab_is_full(const cs_segtab *t)
{
	return cs_segtab_allocatable(t) <= cs_segtab_reserve(t);
}

/* The blocks the copies of a segment's live records take of the segments they go into, and the
 * room a segment holds for records (every block but its header and its close record's). */
static uint64_t gc_take(const cs_segtab *t, const cs_segtab_slot *e, uint64_t *room_out)
{
	uint64_t room = t->segment_blocks - 1 - CS_SEGCLOSE_RESERVE_BLOCKS;
	*room_out = room;
	/* What the copies take: their blocks, and at the end of each segment they fill the blocks
	 * the next record does not fit in -- a record's blocks less one, on the average. A segment
	 * of fifteen 129-block records (512 KiB shards in 8 MiB) leaves 112 blocks at its end, and
	 * its copies leave as many at theirs: by its blocks alone it would look 5% dead and be taken
	 * at the put line, to give back nothing, again and again. */
	uint64_t take = e->live_blocks;
	if (e->live_recs && e->live_blocks > e->live_recs)
		take += (e->live_blocks - e->live_recs) * e->live_blocks / (e->live_recs * room);
	return take;
}

bool cs_segtab_gc_worth(const cs_segtab *t, uint64_t seg_no, bool at_put_line)
{
	if (seg_no >= t->count || t->segment_blocks <= 1 + CS_SEGCLOSE_RESERVE_BLOCKS)
		return false;
	uint64_t room;
	uint64_t take = gc_take(t, &t->seg[seg_no], &room);
	if (take >= room)
		return false;
	uint64_t gain = room - take;
	if (!at_put_line)
		return gain * CS_GC_GAIN_DIV >= room;
	/* With nothing free, or one and deletes kept for want of room, any gain (review R8): only a
	 * collection makes room there -- the open's after a crash took the last segment (#317), or a
	 * head full of tombstones that may not roll into the collector's last -- and a kept delete
	 * drops no live count, so no segment would ever reach a sixty-fourth by its tombstones. */
	uint64_t allocatable = cs_segtab_allocatable(t);
	if (allocatable == 0 || (allocatable == 1 && t->deletes_waiting))
		return true;
	/* Otherwise a smaller share than below the line, but never any share at all (#609): a
	 * device full of live data with one delete at a time gives back a record a collection, and
	 * taking that copied a whole segment for each put it let in -- 4 KiB puts at 133 ms each. */
	return gain * CS_GC_PUTLINE_GAIN_DIV >= room;
}

void cs_segtab_set_deletes_waiting(cs_segtab *t, bool waiting)
{
	if (t->deletes_waiting == waiting)
		return;
	t->deletes_waiting = waiting;
	t->gen++;
}

bool cs_segtab_gc_victim(const cs_segtab *t, uint64_t head_seg, uint64_t *seg_no)
{
	return cs_segtab_gc_victim_below(t, head_seg, UINT64_MAX, seg_no);
}

bool cs_segtab_gc_victim_below(const cs_segtab *t, uint64_t head_seg, uint64_t below_seq,
			       uint64_t *seg_no)
{
	uint64_t best = UINT64_MAX;
	uint64_t best_take = UINT64_MAX, best_live = UINT64_MAX;
	bool best_retired = false;
	bool at_put_line = cs_segtab_is_full(t);
	bool small = t->segment_blocks <= 1 + CS_SEGCLOSE_RESERVE_BLOCKS;

	for (uint64_t s = 0; s < t->count; s++) {
		if (s == head_seg)
			continue; /* still being appended to */
		if (t->seg[s].seg_type != CS_SEG_DATA || (t->seg[s].flags & CS_SEG_F_GC_PASS))
			continue; /* not data, or data the collector holds or has deferred (#213) */
		if (t->seg[s].used_blocks == 0)
			continue;
		if (t->seg[s].seg_seq >= below_seq)
			continue;

		/* A retired region is collected before anything else, however much live data it
		 * holds. The ordinary choice is about cost -- the cheapest segment to empty -- but a
		 * quarantined one is about risk: its data is sitting on media a probe found weak, and
		 * leaving it there to save a copy is the wrong trade. */
		bool retired = (t->seg[s].flags & (CS_SEG_F_QUARANTINED | CS_SEG_F_WEAK |
						   CS_SEG_F_ADOPTED)) != 0;
		if (best_retired && !retired)
			continue;
		if (!retired && !cs_segtab_gc_worth(t, s, at_put_line))
			continue; /* its copy would give back too little (#340) */

		/* The cheapest by what its copies take, the measure its worth was judged by: by its
		 * bytes, a segment of small padded records was taken before one that gives back more
		 * (review R7). Its bytes break a tie. */
		uint64_t room, take = small ? 0 : gc_take(t, &t->seg[s], &room);
		if ((retired && !best_retired) || take < best_take ||
		    (take == best_take && t->seg[s].live_bytes < best_live)) {
			best_take = take;
			best_live = t->seg[s].live_bytes;
			best = s;
			best_retired = retired;
		}
	}

	if (best == UINT64_MAX)
		return false;
	*seg_no = best;
	return true;
}

bool cs_segtab_gc_worth_passed(const cs_segtab *t, uint64_t head_seg)
{
	bool at_put_line = cs_segtab_is_full(t);
	for (uint64_t s = 0; s < t->count; s++)
		if (s != head_seg && t->seg[s].seg_type == CS_SEG_DATA &&
		    (t->seg[s].flags & CS_SEG_F_GC_WAITING) &&
		    !(t->seg[s].flags & CS_SEG_F_ZONE_BAD) && t->seg[s].used_blocks &&
		    cs_segtab_gc_worth(t, s, at_put_line))
			return true;
	return false;
}

bool cs_segtab_half_live(const cs_segtab *t, uint64_t seg_no)
{
	if (seg_no >= t->count)
		return false;
	const cs_segtab_slot *e = &t->seg[seg_no];
	return e->live_bytes * 2 <= (uint64_t)e->used_blocks * t->block_size;
}

bool cs_segtab_host_victim(const cs_segtab *t, uint64_t head_seg, uint64_t *seg_no)
{
	return cs_segtab_host_victim_below(t, head_seg, UINT64_MAX, seg_no);
}

bool cs_segtab_host_victim_below(const cs_segtab *t, uint64_t head_seg, uint64_t below_seq,
				 uint64_t *seg_no)
{
	uint64_t best = UINT64_MAX, best_dead = 0;
	for (uint64_t s = 0; s < t->count; s++) {
		const cs_segtab_slot *e = &t->seg[s];
		if (s == head_seg || e->seg_type != CS_SEG_DATA || (e->flags & CS_SEG_F_GC_PASS) ||
		    e->used_blocks == 0 || e->seg_seq >= below_seq)
			continue; /* (#213: not one the collector holds or has deferred) */
		if (!cs_segtab_half_live(t, s) || !cs_segtab_gc_worth(t, s, false))
			continue; /* half live by its bytes can be wholly live by its blocks (#340) */
		uint64_t used = (uint64_t)e->used_blocks * t->block_size;
		uint64_t dead = used - e->live_bytes;
		if (best == UINT64_MAX || dead > best_dead) {
			best = s;
			best_dead = dead;
		}
	}
	if (best == UINT64_MAX)
		return false;
	if (seg_no)
		*seg_no = best;
	return true;
}

/* ------------------------------------------------------------------ accounting */

uint64_t cs_segtab_capacity_bytes(const cs_segtab *t)
{
	/* Every segment loses its header block, so capacity is not simply size times count. A
	 * retired region is subtracted outright: it is space this device no longer has, and
	 * reporting it would have the cluster keep placing against capacity that is gone. */
	return usable_count(t) * (t->segment_blocks - 1) * (uint64_t)t->block_size;
}

uint64_t cs_segtab_free_bytes(const cs_segtab *t)
{
	uint64_t allocatable = cs_segtab_allocatable(t);
	uint64_t usable = allocatable > cs_segtab_reserve(t) ? allocatable - cs_segtab_reserve(t) : 0;
	uint64_t whole = usable * (t->segment_blocks - 1) * (uint64_t)t->block_size;

	/* Space in partly-used DATA segments is only reachable through GC, so it is not counted as
	 * free: reporting it would let a client believe a put will succeed when it will not. */
	return whole;
}

double cs_segtab_utilisation(const cs_segtab *t)
{
	uint64_t stored = t->used_blocks * (uint64_t)t->block_size;
	if (stored == 0)
		return 1.0;
	return (double)t->total_live_bytes / (double)stored;
}

void cs_segtab_recount(cs_segtab *t)
{
	t->free_segments = t->data_segments = t->ckpt_segments = 0;
	t->total_live_bytes = t->used_blocks = 0;
	t->quarantined = t->quarantined_free = 0;
	t->held = t->held_free = 0;
	t->gen++;

	for (uint64_t s = 0; s < t->count; s++) {
		if (t->seg[s].flags & CS_SEG_F_QUARANTINED) {
			t->quarantined++;
			if (t->seg[s].seg_type == CS_SEG_FREE)
				t->quarantined_free++;
		}
		if (t->seg[s].flags & CS_SEG_F_ZONE_HELD) {
			t->held++;
			if (!(t->seg[s].flags & CS_SEG_F_QUARANTINED))
				t->held_free++;
		}
		switch ((cs_seg_type)t->seg[s].seg_type) {
		case CS_SEG_FREE:
			t->free_segments++;
			break;
		case CS_SEG_DATA:
			t->data_segments++;
			break;
		case CS_SEG_CKPT:
			t->ckpt_segments++;
			break;
		case CS_SEG_TYPE_MAX:
			break;
		}
		if (t->seg[s].seg_type != CS_SEG_FREE) {
			t->total_live_bytes += t->seg[s].live_bytes;
			t->used_blocks += t->seg[s].used_blocks;
		}
	}
}
