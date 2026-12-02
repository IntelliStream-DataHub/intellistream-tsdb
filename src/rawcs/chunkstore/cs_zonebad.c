/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_zonebad.c
 *	  What the store reads of a host-managed zone, and the zones the drive gave up on.
 *
 * INTERFACE ROUTINES
 *		cs_zone_read_end		- the block below which a segment's zone may be read
 *		cs_zone_nothing_to_read	- would the table alone say a walk of a segment finds nothing
 *		cs_zone_has_pointer		- does a segment's zone answer for a write pointer
 *		cs_zones_bad_open		- quarantine every READONLY and OFFLINE zone, at open
 *		cs_zone_gave_up			- does the table call a segment's zone READONLY or OFFLINE
 *		cs_zone_read_failed		- a read failed: did the drive take the zone away
 *		cs_zone_write_failed	- a write or reset failed and the table was re-reported
 *		cs_zone_reports_take	- the next chunk a bad zone owes the scrub's bad path
 *
 * NOTES
 *	  Reads (plan 3b-4-z7b). A drive may refuse a read at or above a zone's write pointer, or
 *	  answer zeroes, or answer what an earlier life of the zone left there (URSWRZ). So a walker
 *	  never issues one: it asks cs_zone_read_end, which answers from the zone table. Nothing above
 *	  that block was written in the zone's life, so "nothing there" is the end of the walk, as
 *	  the end of the log is, and no read error is counted. A zone the table holds EMPTY needs no
 *	  question to the drive -- it can only stop being EMPTY by being allocated, which marks it
 *	  used. Nor does any zone on the open path, before the first write since the table was
 *	  loaded. After that a used zone's pointer in the table is only a lower bound, the table
 *	  not being kept current on every write, so such a zone is re-reported first; if that fails
 *	  the lower bound stands. A rebuild of a 74k-zone drive used to ask the drive once per
 *	  segment for what the open had just read.
 *
 *	  Conditions. ZBC gives a zone two states from which it does not come back without the
 *	  drive's or an operator's help: READONLY, whose bytes still read and which takes neither a
 *	  write nor a reset, and OFFLINE, which does nothing at all. The drive keeps both across a
 *	  power cycle, and so the store persists neither: every open reads them again in cs_zonetab_load
 *	  and cs_zones_bad_open applies them, and the flags (CS_SEG_F_ZONE_BAD, CS_SEG_F_ZONE_DEAD) stay
 *	  in memory, as CS_SEG_F_GC_HELD does. A segment so marked:
 *
 *	  - is never allocated: the segment table's quarantine flag, and with it the capacity it
 *	    subtracts, holds it out whatever its type;
 *	  - is never a victim, and never reset: the flags are in CS_SEG_F_GC_PASS, because the
 *	    quarantine flag alone would make it the collector's *first* choice (a retired region is
 *	    collected ahead of everything), and the reset that frees a victim is what the drive
 *	    refuses;
 *	  - is not walked by the scrub. Its chunks are reported instead, once each.
 *
 *	  An OFFLINE zone's chunks leave the index at once: nothing can read them, and an index entry
 *	  would only turn every GET into a refused I/O that counts toward a fail-stop. A READONLY
 *	  zone's stay, and are served, until the leader has placed a new copy (CHUNK_REPAIR writes a
 *	  fresh record at the head, which moves the index entry out of the zone).
 *
 *	  Reports. Finding a bad zone and reporting its chunks happen on different threads: the open
 *	  or a reader finds it, and only the scrub holds an `on_bad`. So a sweep of the index queues
 *	  the zone's chunks on the device (`zone_reports`) and cs_scrub_step hands them on, as many as
 *	  its caller has room for (`bad_room`): a zone holds up to tens of thousands of chunks and the
 *	  storage server's queue 256, and a report it drops is gone.
 *
 *	  What survives a crash. The queue does not. A checkpoint may carry an OFFLINE zone's drop and
 *	  the crash take the queue, and then no record on the device names those chunks. And a zone
 *	  that went OFFLINE after the last checkpoint may hold records the walk could not read at all,
 *	  or even the next segment of the log. So every sight of an OFFLINE zone also asks the cluster
 *	  to reconcile the device (`stats.log_reconcile`), which names every chunk placed here that it
 *	  no longer holds and rebuilds it. That costs one walk per open while such a zone exists, and
 *	  it is why a report lost to a crash loses nothing: the reports are only the fast road. The
 *	  leader runs one walk per open, though, so a zone gone OFFLINE at run time after that walk
 *	  has only the reports until the next open, and those need a scrub running to drain them
 *	  (XXX #1408). A READONLY zone's chunks are still on the media and in the index, so a lost
 *	  report there costs only the wait until the next open reports them again.
 *
 *	  What the walk cannot reach. A dead zone ends the log's walk at the close before it, so the
 *	  cost of one is not its chunks alone: everything written past the last checkpoint leaves
 *	  this device's index, in healthy zones behind it too, up to the checkpoint interval. That is
 *	  the reconcile's as well (XXX #1407, a walk that finds the log's continuation).
 *
 *	  The head. An open that finds the head's zone bad moves the log to a fresh zone by
 *	  cs_reconcile_head's bridge, the same road a torn zone takes; a walk ends at the root's head
 *	  when the zone is OFFLINE, because cs_zone_read_end leaves it nothing to read, and the
 *	  bridge is followed from that exact block at every later open. A READONLY zone's pointer
 *	  bounds nothing, so a walk reads it until a read fails or a record does not follow, and on a
 *	  drive that refuses reads above the pointer it no longer vouches for, a failed read is that
 *	  walk's end, not damage and not a read error: a full checkpoint then replaces the bridge,
 *	  so no later open reads the zone. This is the one walk a pointer does not bound.
 *
 *	  A zone that turns bad under a running head costs the write that found it, not the device.
 *	  A failed append, padding record or SEGCLOSE re-reports the zone (head_zone_gave_up, in
 *	  cs_log.c), and if the drive took it the zone is retired and only that write fails; the
 *	  next append moves the head, by a fresh segment and a full checkpoint (head_leave_bad_zone,
 *	  which says why neither a roll nor a bridge can). Only a failed flush says nothing of
 *	  which zone it was, and still fail-stops.
 *
 *	  Left out: deciding whether to reset a zone the drive does not call EMPTY is z5's gate, and
 *	  weak media inside a NORMAL zone is z9's.
 *
 *	  Locks. Everything here runs on the open path, single-threaded, or under dev->lock.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_internal.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"

/* How many index entries the sweep looks at between checks of what it found. */
#define ZONE_SWEEP_BATCH 256

/*
 * cs_zone_of_seg
 *		The sequential zone of `seg_no` as the table has it, or NULL.
 *
 * NULL off a device whose table is not attached (not host-managed, no report, or a layout where a
 * segment is not exactly a zone), past the table, and for a conventional zone, which has no
 * pointer to bound anything. *zone_out is set only on a hit.
 */
static cs_io_zone *cs_zone_of_seg(cs_device *dev, uint64_t seg_no, uint64_t *zone_out)
{
	cs_zonetab *t = dev->segtab.zones;
	if (!t)
		return NULL;
	uint64_t zone = dev->segtab.zone0 + seg_no;
	if (zone >= t->count || t->zone[zone].conventional)
		return NULL;
	*zone_out = zone;
	return &t->zone[zone];
}

/*
 * cs_zone_read_end
 *		The block of segment `seg_no` at which reading must stop: its end, or lower where the
 *		zone says so. Equal to the segment's first block when nothing there can be read.
 *
 * Asks the drive only for a zone the table does not hold EMPTY, and on the open path not at all:
 * nothing has been written since the table was loaded, so the walks of an open, which call this
 * for every record, cost no ioctl. An OFFLINE zone answers its first block, so it is never read.
 * ZBC leaves the pointer of a READONLY zone undefined, so it bounds nothing and the store's own
 * valid end (`used_blocks`, the SEGCLOSE) is what stops the walk, or a read that fails
 * (stopped_at, in cs_log.c). Without an attached table it asks the drive for the pointer
 * as it always did. Open path, or dev->lock held.
 */
uint64_t cs_zone_read_end(cs_device *dev, uint64_t seg_no)
{
	const cs_geom *g = &dev->geom;
	const uint64_t bs = g->block_size;
	const uint64_t first = cs_geom_seg_first_block(g, seg_no);
	uint64_t end = cs_geom_seg_end_block(g, seg_no), wp = 0;

	if (!dev->segtab.zones) {
		if (cs_io_zone_wp(dev->io, cs_geom_block_off(g, first), &wp) == ISO_OK &&
		    wp / bs < end)
			end = wp / bs;
		return end;
	}

	uint64_t zone = 0;
	const cs_io_zone *z = cs_zone_of_seg(dev, seg_no, &zone);
	if (!z)
		return end;
	if (dev->zones_watched && !cs_zonetab_empty(dev->segtab.zones, zone))
		(void)cs_zonetab_reread(dev->segtab.zones, dev->io, zone);
	if (z->cond == CS_ZONE_COND_OFFLINE)
		return first;
	if (z->cond != CS_ZONE_COND_READONLY && z->wp / bs < end)
		end = z->wp / bs;
	return end;
}

/*
 * cs_zone_nothing_to_read
 *		True when the table alone says a walk of `seg_no` would find nothing: its zone is OFFLINE,
 *		or EMPTY since its last reset. Never asks the drive, so a run-time reader that only wants
 *		a header it knows is there pays nothing for asking. False off an attached table.
 */
bool cs_zone_nothing_to_read(cs_device *dev, uint64_t seg_no)
{
	uint64_t zone = 0;
	const cs_io_zone *z = cs_zone_of_seg(dev, seg_no, &zone);
	return z && (z->cond == CS_ZONE_COND_OFFLINE || cs_zonetab_empty(dev->segtab.zones, zone));
}

/*
 * cs_zone_has_pointer
 *		Whether the zone of `seg_no` has a write pointer the drive answers for: a sequential
 *		zone's, where nothing at or above it was written in the zone's life.
 *
 * Off an attached table it asks the drive, which on a drive-managed or conventional device says
 * no. Open path, or dev->lock held.
 */
bool cs_zone_has_pointer(cs_device *dev, uint64_t seg_no)
{
	if (dev->segtab.zones) {
		uint64_t zone;
		return cs_zone_of_seg(dev, seg_no, &zone) != NULL;
	}
	uint64_t wp;
	return cs_io_zone_wp(dev->io,
			     cs_geom_block_off(&dev->geom, cs_geom_seg_first_block(&dev->geom, seg_no)),
			     &wp) == ISO_OK;
}

/*
 * zone_mark
 *		Retire `seg_no`, whose zone the table calls READONLY or OFFLINE. False when it was so
 *		retired already and the sweep has nothing new to do.
 *
 * A READONLY zone that later goes OFFLINE is marked again: its chunks, which stayed in the index,
 * have to leave it now. The chunks themselves are the sweep's (`zone_sweep`), which every caller
 * runs next, off CS_SEG_F_ZONE_NEW.
 */
static bool zone_mark(cs_device *dev, uint64_t seg_no, const cs_io_zone *z)
{
	cs_segtab_slot *s = &dev->segtab.seg[seg_no];
	bool offline = z->cond == CS_ZONE_COND_OFFLINE;
	uint16_t want = (uint16_t)(CS_SEG_F_ZONE_BAD | (offline ? CS_SEG_F_ZONE_DEAD : 0));
	if ((s->flags & want) == want)
		return false;

	if (!(s->flags & CS_SEG_F_ZONE_BAD))
		dev->stats.zones_bad++;
	s->flags |= want | CS_SEG_F_ZONE_NEW;
	cs_segtab_set_quarantined(&dev->segtab, seg_no, true);
	/* The file's NOTES, "What survives a crash": the reports are the fast road, this the sure
	 * one. Asked of every OFFLINE zone, FREE ones too: a segment the log rolled into after the
	 * last checkpoint is FREE in the table this open loaded. */
	if (offline)
		dev->stats.log_reconcile = 1;

	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: the drive calls segment %llu's zone %s. The segment is retired; %s "
		 "the cluster rebuilds them from the other shards. Check the drive's health: a drive "
		 "that keeps losing zones should be replaced (`isopool remove` of the device)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)seg_no,
		 offline ? "OFFLINE" : "READONLY",
		 offline ? "its chunks are out of the index and"
			 : "its chunks are served until");
	return true;
}

/*
 * zone_report_push
 *		Queue a chunk for the scrub's bad path. Grows the queue; memory is the store's usual
 *		iso_xrealloc, and the queue is at most the index of the zones gone bad.
 */
static void zone_report_push(cs_device *dev, const cs_chunk_id *id, uint64_t blk)
{
	if (dev->zone_reports_n == dev->zone_reports_cap) {
		dev->zone_reports_cap = dev->zone_reports_cap ? dev->zone_reports_cap * 2 : 64;
		dev->zone_reports = iso_xrealloc(dev->zone_reports,
						 dev->zone_reports_cap * sizeof *dev->zone_reports);
	}
	dev->zone_reports[dev->zone_reports_n].id = *id;
	dev->zone_reports[dev->zone_reports_n].block = blk;
	dev->zone_reports_n++;
}

/*
 * zone_sweep
 *		Every chunk the index holds in a segment marked CS_SEG_F_ZONE_NEW: queued for a report,
 *		and out of the index with its live count if the zone is OFFLINE. Clears the mark.
 *
 * Walks the whole index, because a segment's records cannot be read to find them. Rare, and at
 * most tens of millions of 24-byte slots. The drops wait until the walk has ended: `cs_index_del`
 * may move slots under a walk by slot number.
 *
 * NOTE: at run time this holds dev->lock across that walk, which stalls the device's readers for
 * as long as it takes. Accepted: a zone going OFFLINE under load is a rare event on a dying drive,
 * and the alternative -- a fuzzy walk that gives the lock back -- would leave an interval where
 * a chunk is neither readable nor reported.
 */
static void zone_sweep(cs_device *dev)
{
	cs_index_item batch[ZONE_SWEEP_BATCH];
	cs_index_iter it;
	cs_index_item *dead = NULL;
	size_t n_dead = 0, cap_dead = 0, n;

	cs_index_iter_init(&it, &dev->index);
	while ((n = cs_index_iter_next(&dev->index, &it, batch, ZONE_SWEEP_BATCH)) != 0) {
		for (size_t i = 0; i < n; i++) {
			uint64_t seg;
			if (!cs_geom_seg_of_block(&dev->geom, batch[i].blk, &seg) ||
			    !(dev->segtab.seg[seg].flags & CS_SEG_F_ZONE_NEW))
				continue;
			cs_chunk_id id;
			cs_id_from_parts(&id, batch[i].id_hi, batch[i].id_lo);
			zone_report_push(dev, &id, batch[i].blk);
			if (!(dev->segtab.seg[seg].flags & CS_SEG_F_ZONE_DEAD))
				continue;
			if (n_dead == cap_dead) {
				cap_dead = cap_dead ? cap_dead * 2 : 64;
				dead = iso_xrealloc(dead, cap_dead * sizeof *dead);
			}
			dead[n_dead++] = batch[i];
		}
	}

	for (size_t i = 0; i < n_dead; i++) {
		uint64_t seg;
		if (cs_geom_seg_of_block(&dev->geom, dead[i].blk, &seg))
			cs_segtab_add_live(&dev->segtab, seg, -(int64_t)dead[i].len);
		cs_chunk_id id;
		cs_id_from_parts(&id, dead[i].id_hi, dead[i].id_lo);
		cs_trash_forget(dev, &id);
		cs_index_del(&dev->index, &id);
	}
	free(dead);

	for (uint64_t s = 0; s < dev->segtab.count; s++)
		dev->segtab.seg[s].flags &= (uint16_t)~CS_SEG_F_ZONE_NEW;
}

/*
 * cs_zones_bad_open
 *		Retire every zone the table calls READONLY or OFFLINE. The file's NOTES have what that
 *		means.
 *
 * Called once on the open path, after the index is built and before anything is written: the
 * head, the first thing an open may write, must not land in such a zone. From here on a zone found
 * bad is quarantined at once (cs_zone_read_failed); before, a failed read of the walk only updates
 * the table, because the index is not finished and this pass will see the zone anyway. No I/O.
 */
void cs_zones_bad_open(cs_device *dev)
{
	cs_zonetab *t = dev->segtab.zones;
	dev->zones_watched = true;
	if (!t)
		return;
	bool any = false;
	for (uint64_t seg = 0; seg < dev->geom.segment_count; seg++) {
		uint64_t zone = 0;
		const cs_io_zone *z = cs_zone_of_seg(dev, seg, &zone);
		if (z && cs_zonetab_bad(t, zone))
			any |= zone_mark(dev, seg, z);
	}
	if (any)
		zone_sweep(dev);
}

/*
 * zone_found_bad
 *		The table was just re-reported for `seg_no`: retire the zone if it is bad now.
 */
static void zone_found_bad(cs_device *dev, uint64_t seg_no)
{
	uint64_t zone = 0;
	const cs_io_zone *z = cs_zone_of_seg(dev, seg_no, &zone);
	if (z && dev->zones_watched && cs_zonetab_bad(dev->segtab.zones, zone) &&
	    zone_mark(dev, seg_no, z))
		zone_sweep(dev);
}

/*
 * cs_zone_read_failed
 *		A read at byte `off` failed: re-report its zone, and retire it if the drive took it away.
 *
 * Returns true when the zone explains the failure: the error is the zone's, not one more strike
 * against the drive, and the caller records nothing. That is an OFFLINE zone, always, and a
 * READONLY zone while the open walks it: ZBC leaves such a zone's pointer undefined, so a walk
 * cannot tell where its records end, and a drive that refuses reads above that pointer is
 * answering the walk's own overshoot (#1405). False for everything else: once the zones are
 * applied a READONLY zone's bytes read, so a failed read there is a place for the defect map like
 * any other, though no strike, the zone being quarantined by then (read_error_counts). Costs a
 * one-zone report per failed read. Open path, or dev->lock held; it may drop chunks from the
 * index, so a caller must look its chunk up again after it, as every caller of
 * cs_note_read_error already must once it gives the lock back.
 */
bool cs_zone_read_failed(cs_device *dev, uint64_t off)
{
	uint64_t seg = 0, zone = 0;
	if (!cs_geom_seg_of_block(&dev->geom, off / dev->geom.block_size, &seg))
		return false;
	const cs_io_zone *z = cs_zone_of_seg(dev, seg, &zone);
	if (!z)
		return false;
	if (dev->segtab.seg[seg].flags & CS_SEG_F_ZONE_DEAD)
		return true;
	if (cs_zonetab_reread(dev->segtab.zones, dev->io, zone) != ISO_OK)
		return false;
	zone_found_bad(dev, seg);
	return z->cond == CS_ZONE_COND_OFFLINE ||
	       (z->cond == CS_ZONE_COND_READONLY && !dev->zones_watched);
}

/*
 * cs_zone_gave_up
 *		Does the table call `seg_no`'s zone READONLY or OFFLINE?
 *
 * Asks the table, not the segment's flags, so the open's walks can ask before cs_zones_bad_open has
 * set them. False off a device with no table. No I/O.
 */
bool cs_zone_gave_up(cs_device *dev, uint64_t seg_no)
{
	uint64_t zone = 0;
	return cs_zone_of_seg(dev, seg_no, &zone) && cs_zonetab_bad(dev->segtab.zones, zone);
}

/*
 * cs_zone_write_failed
 *		The table was re-reported after a write or reset failed at byte `off`: the same, for
 *		the condition that may explain it. dev->lock held, or the open path.
 */
void cs_zone_write_failed(cs_device *dev, uint64_t off)
{
	uint64_t seg = 0;
	if (cs_geom_seg_of_block(&dev->geom, off / dev->geom.block_size, &seg))
		zone_found_bad(dev, seg);
}

/*
 * cs_zone_reports_take
 *		The next chunk a bad zone owes a report, or false when none is left. Oldest first, so a
 *		report given back by a full queue costs nothing. Caller holds dev->lock; cs_scrub_step
 *		is the one caller.
 */
bool cs_zone_reports_take(cs_device *dev, cs_zone_report *out)
{
	if (dev->zone_reports_at == dev->zone_reports_n) {
		dev->zone_reports_at = dev->zone_reports_n = 0;
		return false;
	}
	*out = dev->zone_reports[dev->zone_reports_at++];
	return true;
}
