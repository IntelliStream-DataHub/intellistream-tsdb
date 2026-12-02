/* SPDX-License-Identifier: AGPL-3.0-only */
/* The segment table: what each segment holds and how much of it is still live.
 *
 * One entry per segment, 24 bytes, so a 4 TB device with 256 MiB segments costs 16384 entries --
 * under 400 KiB. That is small enough to keep entirely in memory, to write whole into a
 * checkpoint, and to scan linearly when GC picks a victim, which is why the design has no
 * free-space bitmap at all.
 *
 * `live_bytes` is the accounting that drives everything else: GC chooses the closed segment with
 * the least live data, and the device reports free space from the total. It is maintained
 * incrementally as chunks are written and deleted, and recomputed from scratch during recovery,
 * so a discrepancy between the two is a bug the recovery tests are meant to surface.
 *
 * Not thread-safe; the device lock covers it.
 */
#ifndef ISO_CHUNKSTORE_CS_SEGTAB_H
#define ISO_CHUNKSTORE_CS_SEGTAB_H

#include <stdbool.h>
#include <stdint.h>

#include "chunkstore/cs_validate.h"
#include "chunkstore/cs_zonetab.h"

/* A retired weak region (plan section 3). Kept apart from `seg_type` on purpose: a quarantined
 * segment passes through FREE, DATA and back as its contents are evacuated, and the retirement has
 * to outlive every one of those transitions -- a segment freed by GC must not then be handed
 * straight back out by the allocator. */
#define CS_SEG_F_QUARANTINED 0x1u

/* This segment contains a retired extent. Not the same fact: the allocator may still hand it out,
 * because the append path steps around the hole. It exists so collection can prefer it -- the live
 * records sitting on media a probe found weak are the first thing worth moving, and until they
 * move, the hole in this segment's header cannot take effect either. */
#define CS_SEG_F_WEAK 0x2u

/* The collector left this segment alone (#213): its live count did not reach zero once everything
 * the index names in it had been moved, so the count and the index disagree, and freeing it could
 * destroy records only a full scan would find. Never chosen as a victim again while set -- a
 * retired region is chosen first whatever it holds, and the cheapest segment every time, so one
 * that is never freed would be the only one the collector ever looked at. In memory only: the
 * checkpoint does not carry flags, so a restart tries the segment again and says so again. */
#define CS_SEG_F_GC_HELD 0x4u

/* The collector was stopped by a read of this segment the disk refused, and passes it over until
 * the device's read-error window has gone by (review of #213): chosen again on the next tick, one
 * bad sector would be read twice a tick -- the walk, then the evacuation -- and fail-stop the
 * device by itself in four. In memory only; cleared, for every segment at once, when the window
 * ends. */
#define CS_SEG_F_GC_DEFERRED 0x8u

/* The drive calls this segment's zone READONLY or OFFLINE, so its reset is refused and it is out of
 * service for good (cs_zonebad.c). Always with CS_SEG_F_QUARANTINED, which keeps it from the
 * allocator and out of the capacity. In memory only: the drive keeps the condition, and every open
 * reads it again. */
#define CS_SEG_F_ZONE_BAD 0x80u

/* And of those, the OFFLINE ones: nothing in the zone can be read at all. */
#define CS_SEG_F_ZONE_DEAD 0x100u

/* Newly marked: the sweep of the index that this asks for has yet to run. Set and cleared inside
 * one call of cs_zonebad.c. */
#define CS_SEG_F_ZONE_NEW 0x200u

/* What the collector has decided about, as against what the drive has. */
#define CS_SEG_F_GC_WAITING (CS_SEG_F_GC_HELD | CS_SEG_F_GC_DEFERRED)

/* What every victim chooser passes over: a segment the collector holds, or has deferred, or one
 * whose reset the drive refuses. One mask, so a chooser added later skips them with one condition.
 * NOTE: a zone-bad segment is quarantined too, which alone makes it the *first* victim; only this
 * mask keeps it from being chosen. */
#define CS_SEG_F_GC_PASS (CS_SEG_F_GC_WAITING | CS_SEG_F_ZONE_BAD)

/* The reset gate holds this FREE segment's zone (plan 3b-4-z5): it may hold records nothing else
 * names, so it is never allocated. Persisted, unlike the two above, in the checkpoint's `held`, and
 * gone when the slot leaves FREE or the gate resets the zone. */
#define CS_SEG_F_ZONE_HELD 0x10u

/* A read of this held zone failed, so its release waits for the next scrub pass rather than reading
 * it again at once. In memory only. */
#define CS_SEG_F_ZONE_STUCK 0x20u

/* The release of a held zone adopted this DATA segment: the collector takes it first, a zone with a
 * bad header being media to get records off, as a retired one is. Not CS_SEG_F_WEAK, which says the
 * quarantine lists a hole here and outlives the incarnation. In memory only, and gone with the
 * incarnation; a restart leaves an ordinary segment for the collector's ordinary choice. */
#define CS_SEG_F_ADOPTED 0x40u

/* NOTE: every CS_SEG_F_* is its own bit. The zone-gone-bad bits (plan 3b-4-z7b) and the reset gate's
 * (plan 3b-4-z5) were built apart and once shared 0x10-0x40, which made every held zone read as
 * retired, and its release never come; `flags` is 16 bits wide for them all. */
_Static_assert(((CS_SEG_F_QUARANTINED | CS_SEG_F_WEAK | CS_SEG_F_GC_HELD | CS_SEG_F_GC_DEFERRED) &
		(CS_SEG_F_ZONE_BAD | CS_SEG_F_ZONE_DEAD | CS_SEG_F_ZONE_NEW | CS_SEG_F_ZONE_HELD |
		 CS_SEG_F_ZONE_STUCK | CS_SEG_F_ADOPTED)) == 0 &&
		       ((CS_SEG_F_ZONE_BAD | CS_SEG_F_ZONE_DEAD | CS_SEG_F_ZONE_NEW) &
			(CS_SEG_F_ZONE_HELD | CS_SEG_F_ZONE_STUCK | CS_SEG_F_ADOPTED)) == 0 &&
		       (CS_SEG_F_ZONE_BAD | CS_SEG_F_ZONE_DEAD | CS_SEG_F_ZONE_NEW) <= 0xffffu,
	       "two CS_SEG_F_* flags share a bit, or one does not fit in cs_segtab_slot.flags");

typedef struct {
	uint64_t seg_seq;     /* incarnation; bumped every time the segment is opened */
	uint64_t live_bytes;  /* payload bytes still referenced by the index */
	/* The blocks those live records take, header and padding included: what copying them out
	 * costs the log in room (#340). In memory only -- the checkpoint's table carries bytes, and
	 * a load counts these from the index it loads. A record of 3,000 bytes takes a 4 KiB block,
	 * so a segment of them that is wholly live is a quarter dead by its bytes and not at all by
	 * its blocks. */
	uint64_t live_blocks;
	uint64_t live_recs; /* and how many records they are: a copy's waste at a segment's end */
	uint32_t used_blocks; /* blocks consumed, including the header block */
	uint8_t seg_type;     /* cs_seg_type */
	uint16_t flags;       /* CS_SEG_F_* */
	/* On a FREE slot the last incarnation the store freed here, 0 for none: what the reset gate
	 * compares a header with. Apart from `seg_seq`, which every reader takes for a live
	 * incarnation; a checkpoint's entry holds it in `seg_seq` (cs_ckpt.c). */
	uint64_t freed_seq;
} cs_segtab_slot;

typedef struct {
	cs_segtab_slot *seg;
	uint64_t count;
	uint64_t segment_blocks;
	uint32_t block_size;

	/* Running totals, so the common questions do not need a scan. */
	uint64_t free_segments;
	uint64_t data_segments;
	uint64_t ckpt_segments;
	uint64_t total_live_bytes;
	uint64_t used_blocks;

	/* Quarantined segments, and how many of those are also FREE. The second is what separates
	 * "free" from "allocatable": without it the allocator's scan would find nothing while the
	 * count insisted there was something, which is how a healthy device reports itself corrupt. */
	uint64_t quarantined;
	uint64_t quarantined_free;

	/* Zones the reset gate holds, and those of them not also retired whole: the second is what
	 * comes off the allocatable count, a segment both held and retired being off it once. */
	uint64_t held;
	uint64_t held_free;

	/* Bumped by every change that can make a segment a victim the collector's last scan did not
	 * find (#340, review R6): a live count that drops, a segment's type (which is also how the
	 * head and the put line move), its quarantine or weak flag, a deferral ending, a load or a
	 * reset. A scan that found none is not run again while this is unchanged (`gc_begin`). A
	 * change it misses delays a collection by at most CS_GC_NONE_RECHECK_NS, and nothing else.
	 * Written and read under the device lock, as the rest of the table. */
	uint64_t gen;

	/* The device's zone table on a host-managed device, NULL elsewhere (plan 3b-4-z7a): segment
	 * `s` is zone `zone0 + s`. Not owned; the device frees it after the segment table. The
	 * allocator takes a zone it calls EMPTY before any other, and taking a FREE segment marks its
	 * zone used. Survives cs_segtab_reset, as the zones do a rebuild. */
	cs_zonetab *zones;
	uint64_t zone0;

	/* Whether deletes wait for room to write their tombstones (the device's dels_kept), as the
	 * collector last saw it before choosing a victim (#609, review R8): with one segment
	 * free or none, such a device takes a victim for any gain (cs_segtab_gc_worth). Set through
	 * cs_segtab_set_deletes_waiting, which counts a change in `gen`, under the device lock. */
	bool deletes_waiting;
	/* The segment the log has opened ahead of need (plan 3b z0), still FREE here: the allocator
	 * hands it out only after every other EMPTY zone (with no zone table, every other FREE
	 * segment), so a checkpoint does not take the header the next roll would use, but before a
	 * zone that is not EMPTY, which may hold the only copy of records (#398). Not persisted; set
	 * and cleared by cs_log.c under the device lock. */
	bool has_ahead;
	uint64_t ahead;
} cs_segtab;

/* Records whether deletes wait for room, bumping `gen` when that changes: a scan that found no
 * victim without them is not the answer with them. */
void cs_segtab_set_deletes_waiting(cs_segtab *t, bool waiting);

void cs_segtab_init(cs_segtab *t, const cs_geom *g);
/* Attach a host-managed device's zone table; false (left detached) if it does not fit. */
bool cs_segtab_attach_zones(cs_segtab *t, cs_zonetab *zones, uint64_t off0);
void cs_segtab_destroy(cs_segtab *t);

/* Reset every segment to FREE, for a fresh format or a full rebuild. */
void cs_segtab_reset(cs_segtab *t);

static inline cs_segtab_slot *cs_segtab_at(cs_segtab *t, uint64_t seg_no)
{
	return seg_no < t->count ? &t->seg[seg_no] : NULL;
}

/* Change a segment's type, keeping the running counts correct. */
void cs_segtab_set_type(cs_segtab *t, uint64_t seg_no, cs_seg_type type, uint64_t seg_seq);

/* Free a segment the store owned, remembering its incarnation. */
void cs_segtab_free_seg(cs_segtab *t, uint64_t seg_no);

/* A FREE slot as a checkpoint's entry gives it: last freed incarnation and hold. */
void cs_segtab_load_free(cs_segtab *t, uint64_t seg_no, uint64_t freed_seq, bool held);

/* Hold a FREE slot's zone, or let it go. */
void cs_segtab_set_held(cs_segtab *t, uint64_t seg_no, bool on);

/* Adjust a segment's live byte count by ONE RECORD: `delta` is that record's payload length,
 * negative when it stops being live, and the segment's live blocks move by the blocks the record
 * takes (cs_rec_blocks). Both counts saturate at zero rather than wrapping, because an accounting
 * bug should show up as a segment that never gets collected rather than as a 16-exabyte
 * free-space figure. A count that is not one record's -- a checkpoint's table -- goes through
 * cs_segtab_add_live_bulk. */
void cs_segtab_add_live(cs_segtab *t, uint64_t seg_no, int64_t delta);

/* A checkpoint's load (#340): `bytes` live in the segment, as its table says, and the `blocks`
 * and `recs` of the live records there, counted from the index it loads -- any may be 0. */
void cs_segtab_add_live_bulk(cs_segtab *t, uint64_t seg_no, uint64_t bytes, uint64_t blocks,
			     uint64_t recs);

void cs_segtab_set_used(cs_segtab *t, uint64_t seg_no, uint32_t used_blocks);

/* ------------------------------------------------------------------ allocation
 *
 * Segments are handed out in a rotating sweep from the last one allocated, rather than always
 * from the front. Two reasons: it spreads erase load across the device instead of concentrating
 * it on the low addresses, and after GC frees a segment the allocator does not immediately reuse
 * it, which leaves a little time for a stale reader to notice.
 */

/* Next free segment, or false when the device is full. Never returns a quarantined one.
 *
 * `clean` asks for a segment with no retired extent anywhere in it. The record path does not need
 * that -- it steps around holes -- but anything written as one contiguous run does, because a run
 * cannot step around anything. The checkpoint payload is the case: it is read back as one extent
 * at mount, and putting it across media a probe found weak would be putting the recovery data on
 * the one part of the disk we have decided not to trust. */
bool cs_segtab_alloc(cs_segtab *t, uint64_t *seg_no);
bool cs_segtab_alloc_clean(cs_segtab *t, uint64_t *seg_no);
/* Only a FREE segment whose zone the drive calls EMPTY; false when none (plan 3b-4-z6a). */
bool cs_segtab_alloc_empty(cs_segtab *t, uint64_t *seg_no);
bool cs_segtab_alloc_ahead(cs_segtab *t, uint64_t *seg_no);

/* Retire a segment, or return it to service. A retired segment keeps whatever it holds -- GC moves
 * it out -- but is never allocated again while the flag is set. */
void cs_segtab_set_quarantined(cs_segtab *t, uint64_t seg_no, bool on);

static inline bool cs_segtab_quarantined(const cs_segtab *t, uint64_t seg_no)
{
	return seg_no < t->count && (t->seg[seg_no].flags & CS_SEG_F_QUARANTINED) != 0;
}

/* Mark, or unmark, a segment as holding a retired extent. */
static inline void cs_segtab_set_weak(cs_segtab *t, uint64_t seg_no, bool on)
{
	if (seg_no >= t->count)
		return;
	if (on)
		t->seg[seg_no].flags |= CS_SEG_F_WEAK;
	else
		t->seg[seg_no].flags &= (uint16_t)~CS_SEG_F_WEAK;
	t->gen++; /* a retired segment is a victim whatever it holds */
}

/* Free segments that may actually be written: free, less those retired. Every question about
 * whether there is room is asked of this rather than of `free_segments`. */
static inline uint64_t cs_segtab_allocatable(const cs_segtab *t)
{
	uint64_t off = t->quarantined_free + t->held_free;
	return t->free_segments > off ? t->free_segments - off : 0;
}

/* Segments that must stay free so GC always has somewhere to copy live data to. Without a
 * reserve, a full device cannot be collected: GC would need a free segment to make one. */
uint64_t cs_segtab_reserve(const cs_segtab *t);

/* True when free segments have fallen to the point where GC should run. */
bool cs_segtab_should_gc(const cs_segtab *t);

/* True when a put must be refused: only the GC reserve is left. */
bool cs_segtab_is_full(const cs_segtab *t);

/* ------------------------------------------------------------------ garbage collection */

/* The closed DATA segment whose copies take the fewest blocks (its live bytes break a tie), which
 * is the cheapest to evacuate.
 * Returns false when no segment is worth collecting. `head_seg` is excluded because it is still
 * being appended to.
 *
 * **Worth collecting** (#340): emptying a segment gives the log one segment back and its copies
 * take its live blocks of another -- and the ends of the segments they fill where the next record
 * does not fit -- so one whose copies would take more than seven eighths of a segment gives back
 * less than an eighth for a segment's copy, and is passed over -- a device
 * whose segments are all that live is full of live data, and collecting it would copy a segment
 * to free one for as long as it sat below its line. At the put line (cs_segtab_is_full), where
 * puts are refused, a sixty-fourth is enough: an eighth of the device is not left unusable to save
 * the disk's time. But not any gain at all (#609): with one delete at a time, a collection
 * there gave back one record and copied a segment for it, for every put it let in. A retired
 * segment is taken whatever it holds (risk, not cost). */
bool cs_segtab_gc_victim(const cs_segtab *t, uint64_t head_seg, uint64_t *seg_no);

/* Whether a segment the victim choice passes over for now -- held or deferred by the collector
 * (CS_SEG_F_GC_PASS, #213) -- would be worth collecting: a device with one is not full of live data,
 * only waiting (review R5). */
bool cs_segtab_gc_worth_passed(const cs_segtab *t, uint64_t head_seg);

/* That test for one segment: whether emptying it gives back enough to be worth its copy, the
 * line it is held to being the put line's when `at_put_line`. At the put line, a device with no
 * segment free, or with one and deletes waiting for room, takes any gain (#609, review R8):
 * nothing but a collection can make room there, and a delete whose tombstone is kept drops no live
 * count, so waiting for a sixty-fourth could wait for ever. */
bool cs_segtab_gc_worth(const cs_segtab *t, uint64_t seg_no, bool at_put_line);

/* The share of a segment a collection must give back below the put line: 1/CS_GC_GAIN_DIV. */
#define CS_GC_GAIN_DIV 8u

/* The share it must give back at the put line: 1/CS_GC_PUTLINE_GAIN_DIV (#609). A collection
 * there copies at most 63 blocks for each block it gives back, and at most a sixty-fourth of each
 * segment is left unreclaimed while puts are refused.
 *
 * NOTE: deletes at the put line write their tombstones into the head and, while more than one
 * segment is free, into the reserve; a segment reaches its sixty-fourth only by tombstones written.
 * The reserve (CS_GC_RESERVE_PCT of the device, cs_segtab.c) is larger than a sixty-fourth of it, so on a large
 * device a collection becomes worth it before the reserve runs out even with deletes spread over
 * every segment; on a small one, and whenever the tombstones do run out, the deletes kept for room
 * make any gain enough (cs_segtab_gc_worth). Plan 4130, #609. */
#define CS_GC_PUTLINE_GAIN_DIV 64u

/* The segment worth collecting for the host filesystem's sake (#206): the closed data segment with
 * the most dead bytes among those at most half live, so its live part fits in the host reserve and
 * emptying it gives the filesystem at least half a segment back. False when every closed segment
 * is more than half live -- copying live data to free a little would churn without end. `seg_no`
 * may be NULL to ask only whether there is one. */
bool cs_segtab_host_victim(const cs_segtab *t, uint64_t head_seg, uint64_t *seg_no);

/* Whether a segment is at most half live: worth collecting, since emptying it gives back at least
 * half of what it uses. */
bool cs_segtab_half_live(const cs_segtab *t, uint64_t seg_no);

/* The two choices above among segments opened before incarnation `below_seq` only: those a
 * checkpoint's replay does not walk through (#214). */
bool cs_segtab_gc_victim_below(const cs_segtab *t, uint64_t head_seg, uint64_t below_seq,
			       uint64_t *seg_no);
bool cs_segtab_host_victim_below(const cs_segtab *t, uint64_t head_seg, uint64_t below_seq,
				 uint64_t *seg_no);

/* ------------------------------------------------------------------ accounting */

/* Bytes that could still be written, ignoring per-record overhead. */
uint64_t cs_segtab_free_bytes(const cs_segtab *t);
uint64_t cs_segtab_capacity_bytes(const cs_segtab *t);

/* Fraction of stored bytes that are still referenced, 0..1. A low value means GC has work. */
double cs_segtab_utilisation(const cs_segtab *t);

/* Recompute every running total from the per-segment entries. Used after recovery, and by the
 * tests to prove the incremental accounting has not drifted. */
void cs_segtab_recount(cs_segtab *t);

#endif /* ISO_CHUNKSTORE_CS_SEGTAB_H */
