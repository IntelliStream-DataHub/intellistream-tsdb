/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_reconcile.c
 *	  The log's head reconciled with its zone's write pointer at open (plan 3b-4-z6a, #398).
 *
 * INTERFACE ROUTINES
 *		cs_reconcile_head		- after replay: go on at the head, in a fresh zone, or refuse
 *		cs_bridge_bit_clear		- drop CS_FEAT_INCOMPAT_BRIDGE once no root slot holds a bridge
 *
 * NOTES
 *	  A host-managed zone takes writes only at its write pointer. After a power cut the head the
 *	  log's walk ends at can sit below the pointer of its zone: #398 (a roll's SEGCLOSE landed and
 *	  its successor's header did not, so replay ends at the close), a torn tail (a record's header
 *	  landed and its payload did not, so the record reaches above the pointer, or on a 512e drive
 *	  the header itself is torn mid-block), or a damage stop. The first append is then a write below the pointer, the
 *	  drive refuses it, and the device fail-stops after every open. Nothing looked at the pointer
 *	  after replay before this file.
 *
 *	  cs_reconcile_head compares the head zone's pointer, as the zone table read it at open
 *	  (cs_zonetab, nothing has been written since), with `head_next_block`:
 *
 *	  - in a zone the drive gave up on (cs_zonebad.c): whatever the pointer says, which ZBC leaves
 *	    undefined there, the log goes on in a fresh head behind a bridge, as for "above" below. An
 *	    OFFLINE zone is not read, so the walk ends at the root's head and the bridge names that
 *	    block. A READONLY zone is read until a read fails or a record does not follow; a failed
 *	    read is no damage stop there (stopped_at, in cs_log.c), since nothing can be written over
 *	    what lies past it, and the root is then a full checkpoint when one has room, because a
 *	    bridge from a block a refusal chose may not be the block the next walk ends at;
 *	  - equal: nothing to do;
 *	  - above: the walk's end is never written at or over. When the walk stopped at a damaged
 *	    record -- a header or a payload that failed, its read or its check -- the record lies
 *	    wholly below the pointer (the walk reads none that reaches above it), so it is damage, not
 *	    a tear, and the device opens read-only, asks the cluster to reconcile it, and resets
 *	    nothing (z6b will hold the zone; review of z16, R1 and R3). Otherwise the log
 *	    goes on in a fresh head taken from a zone the drive calls EMPTY -- never another FREE
 *	    zone, which may be one an earlier open abandoned, or whose bridge a cut lost; with none,
 *	    read-only. The fresh head's header is written and flushed, and then the bridge root: the
 *	    epoch root (cs_ckpt_write_epoch) with one more entry in its bridge list, saying the walk
 *	    that ends in segment S, incarnation Q, at block B goes on at the fresh head. Replay follows
 *	    it (replay_bridge in cs_log.c) only on that exact end. The abandoned zone stays an
 *	    ordinary DATA segment whose `used_blocks` is the walk's end, so scrub and GC, which walk
 *	    `used_blocks`, never reach the torn record; GC collects it as any other. With the list
 *	    full the open writes a full checkpoint instead, whose root starts replay past them all;
 *	  - below: when the walk ended in the loaded root's own head zone and the pointer is under the
 *	    root's head, the drive lost blocks a flush had made durable (#214 keeps them from being
 *	    collected): fail-stop, naming how many; reads go on. Any other pointer below the head
 *	    means the walk read records above the pointer (z7b owns such stale reads): fail-stop too.
 *
 *	  Sequences: the repair spends one (a torn header on the platter may carry the next one), and
 *	  the bridge records the fresh head's first, so replay that follows it takes the same; on HM
 *	  the #396 fallback no longer gives the close's sequence back (cs_replay). No two records on
 *	  the media share a sequence, and a full scan's index is replay's.
 *
 *	  The marker. An older build's root check does not refuse a root it cannot read: it treats the
 *	  slot as empty, loads the other root, and then writes its own epoch root over the bridge's.
 *	  The superblock check does refuse an unknown incompat bit, so a bridge is guarded by
 *	  CS_FEAT_INCOMPAT_BRIDGE: set before the first bridge root (the backup superblock, a flush,
 *	  block 0, a flush, as `cs_tool upgrade` orders it), cleared by cs_bridge_bit_clear once
 *	  neither root slot holds a bridge -- after the second full checkpoint since the last bridge,
 *	  one not being enough: an older build that found the newest root torn would fall back to the
 *	  bridged one -- in the reverse order, block 0 first.
 *
 *	  Crash lens, in the order of the writes. A cut while the bit is set: no bridge yet, and the
 *	  next open does it all again. A cut after the fresh head's header and before the bridge root:
 *	  a zone with a header and nothing else, FREE and not EMPTY; the next open walks to the same
 *	  end and bridges into another EMPTY zone, and the orphan's incarnation, above every root's
 *	  count, gives a full scan no record to order. A cut inside the bridge root's write leaves the
 *	  other slot live: as before it. A cut after the root and before the first record: replay
 *	  follows the bridge into an empty head, whose pointer equals the head.
 *
 *	  With no root at all -- both slots cleared by the collector, or by a checkpoint refused for
 *	  room (cs_ckpt_unroot_write); a format writes root 1 -- the open rebuilt its index by a full
 *	  scan and there is no head to hold against a pointer: nothing vouches for a flush. A drive
 *	  that lied about the flush the collector took before freeing a victim keeps the free (a zone
 *	  reset, or on any other device the zeroed header that makes a scan skip the segment) and
 *	  loses the copies, and no record left on the device names those chunks. Such an open, of any
 *	  kind of device, goes
 *	  on as the scan left it, writable, and asks the cluster to reconcile the device, which names
 *	  every chunk placed here that it no longer holds and rebuilds it from the other shards
 *	  (rootless_scan; #1277, USER 2026-11-01: report and reconcile, never a silent loss, no
 *	  fail-stop and no full-device rebuild). With a root the same lie is cs_gc_intent.c's.
 *
 *	  Runs on the open path only, before the device is handed to any loop; no lock is taken.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_internal.h"

#include <stdio.h>
#include <string.h>

#include "common/log.h"

/*
 * sb_write
 *		Write `sb` (sealed here) to the backup copy and block 0, in the order `backup_first` says,
 *		flushing after each; dev->sb takes it once both are down.
 *
 * Fail-stops the device on any error and returns it: a superblock half written is one copy old
 * and one new, and which the next open reads first is the order's to decide, never chance.
 */
static iso_err sb_write(cs_device *dev, cs_superblock *sb, bool backup_first, const char *what)
{
	const uint32_t bs = dev->geom.block_size;
	uint64_t backup = sb->sb_backup_block ? sb->sb_backup_block : dev->geom.total_blocks - 1;
	uint64_t order[2] = { backup_first ? backup : 0, backup_first ? 0 : backup };
	cs_sb_seal(sb);
	iso_err rc = cs_iobuf_reserve(dev, bs);
	if (rc != ISO_OK)
		return rc;
	for (unsigned i = 0; i < 2 && rc == ISO_OK; i++) {
		memset(dev->iobuf, 0, bs);
		memcpy(dev->iobuf, sb, sizeof *sb);
		rc = cs_io_write(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, order[i]));
		if (rc == ISO_OK)
			rc = cs_io_flush(dev->io);
	}
	if (rc != ISO_OK) {
		cs_fail(dev, rc, what);
		return rc;
	}
	dev->sb = *sb;
	return ISO_OK;
}

/*
 * bridge_bit_set
 *		Make CS_FEAT_INCOMPAT_BRIDGE durable before the first bridge root is written.
 *
 * The backup copy first, then block 0: a cut between them leaves block 0 without the bit and no
 * bridge yet, which is the device as it was. Nothing on a device that already has it.
 */
static iso_err bridge_bit_set(cs_device *dev)
{
	if (dev->sb.feature_incompat & CS_FEAT_INCOMPAT_BRIDGE)
		return ISO_OK;
	cs_superblock sb = dev->sb;
	sb.feature_incompat |= CS_FEAT_INCOMPAT_BRIDGE;
	return sb_write(dev, &sb, true, "setting the superblock's bridge bit");
}

/*
 * cs_bridge_bit_clear
 *		Drop CS_FEAT_INCOMPAT_BRIDGE once neither root slot holds a root with a bridge.
 *
 * Called after every full checkpoint (cs_ckpt_write). Block 0 first, then the backup: a cut
 * between them leaves the backup with the bit, which only an open that reads the backup sees, and
 * it refuses an older build no more than it should. Fail-stops on a write error and returns it;
 * ISO_OK with nothing written when the bit is clear or a slot still holds a bridge.
 */
iso_err cs_bridge_bit_clear(cs_device *dev)
{
	if (!(dev->sb.feature_incompat & CS_FEAT_INCOMPAT_BRIDGE) || dev->slot_bridged[0] ||
	    dev->slot_bridged[1])
		return ISO_OK;
	cs_superblock sb = dev->sb;
	sb.feature_incompat &= ~CS_FEAT_INCOMPAT_BRIDGE;
	return sb_write(dev, &sb, false, "clearing the superblock's bridge bit");
}

/*
 * cs_held_bit_set
 *		Make CS_FEAT_INCOMPAT_HELD durable before a root that holds a zone is written.
 *
 * As bridge_bit_set, and for the same cut. Caller holds dev->lock. Fail-stops on a write error.
 */
iso_err cs_held_bit_set(cs_device *dev)
{
	if (dev->sb.feature_incompat & CS_FEAT_INCOMPAT_HELD)
		return ISO_OK;
	cs_superblock sb = dev->sb;
	sb.feature_incompat |= CS_FEAT_INCOMPAT_HELD;
	return sb_write(dev, &sb, true, "setting the superblock's held-zone bit");
}

/*
 * cs_held_bit_clear
 *		Drop CS_FEAT_INCOMPAT_HELD once neither root slot holds a zone.
 *
 * As cs_bridge_bit_clear: called after every full checkpoint, so the second one after the last
 * release clears it, an older build that found the newest root torn falling back to the other. A
 * cut between the two writes leaves the bit over a root that holds nothing, which only refuses a
 * downgrade. Caller holds dev->lock. Fail-stops on a write error and returns it.
 */
iso_err cs_held_bit_clear(cs_device *dev)
{
	if (!(dev->sb.feature_incompat & CS_FEAT_INCOMPAT_HELD) || dev->slot_held[0] ||
	    dev->slot_held[1])
		return ISO_OK;
	cs_superblock sb = dev->sb;
	sb.feature_incompat &= ~CS_FEAT_INCOMPAT_HELD;
	return sb_write(dev, &sb, false, "clearing the superblock's held-zone bit");
}

/*
 * head_refuse
 *		Leave the device read-only (or, with `fail`, fail-stopped) with `why` as its health
 *		reason, and say so once. Reads are served either way.
 */
static void head_refuse(cs_device *dev, cs_head_refusal why, bool fail, const char *text)
{
	char uuid[ISO_UUID_STR_LEN];
	dev->stats.head_refused = (uint8_t)why;
	LOG_ERR("chunkstore %s: %s", iso_uuid_format(uuid, &dev->geom.dev_uuid), text);
	if (fail)
		cs_fail(dev, ISO_ERR_CORRUPT, text);
	else
		dev->read_only = true;
}

/*
 * fresh_head
 *		Go on in a fresh head after the walk's end at (S, Q, B): an EMPTY zone, its header
 *		flushed, then the bridge root (or a full checkpoint when the list is full).
 *
 * Returns ISO_OK with the device read-only when no zone is EMPTY, or the list is full and no
 * full checkpoint would find room (CS_HEAD_NO_EMPTY_ZONE either way); any write error has fail-stopped
 * the device and is returned. On ISO_OK and writable, the head is the fresh one, durable with the
 * bridge, and the open's epoch is durable too (`epoch_pending` cleared).
 */
static iso_err fresh_head(cs_device *dev, uint64_t wp, bool bad)
{
	const uint64_t s = dev->head_seg, q = dev->head_seg_seq, b = dev->head_next_block;
	/* A bridge is followed only from the block a walk ends at, and a walk a refused read ended
	 * may end elsewhere next time: past the bridge if the read clears, which is a damage stop
	 * on a device that had nothing wrong with its log (review of z6a, G1 and G8). A full
	 * checkpoint leaves no walk to end, and the zone is never read again. */
	bool full = dev->n_bridge == CS_BRIDGE_MAX ||
		    (dev->walk_cut_in_bad_zone && cs_ckpt_room_for(dev, 1));
	char why[160];
	if (bad)
		snprintf(why, sizeof why,
			 "the drive will take no more writes in the zone holding its log's head "
			 "(segment %llu, whose log ends at block %llu)",
			 (unsigned long long)s, (unsigned long long)b);
	else
		snprintf(why, sizeof why,
			 "the write pointer of the zone holding its log's head (segment %llu) stands "
			 "at byte %llu, above the head at block %llu, which a power cut leaves",
			 (unsigned long long)s, (unsigned long long)wp, (unsigned long long)b);
	/* A full list is emptied by a full checkpoint, which needs free segments of its own beside
	 * the fresh head. Asked before the zone is taken: a fresh head whose checkpoint is then
	 * refused for room failed the open -- not even reads served -- and left one more orphan
	 * header in an EMPTY zone at every restart (review of z6a, F3). */
	if (full && !cs_ckpt_room_for(dev, 1)) {
		char text[512];
		snprintf(text, sizeof text,
			 "%s; the log "
			 "goes on in a fresh zone only behind a full checkpoint now, and the device has "
			 "too few free segments for one. It opens read-only, serving every chunk it "
			 "holds; nothing can free a segment on a read-only device, so a restart finds "
			 "the same. Drain it (`isopool remove` of the device) and format it again "
			 "(`isod device init`)",
			 why);
		head_refuse(dev, CS_HEAD_NO_EMPTY_ZONE, false, text);
		return ISO_OK;
	}
	uint64_t fresh;
	if (!cs_segtab_alloc_empty(&dev->segtab, &fresh)) {
		char text[512];
		snprintf(text, sizeof text,
			 "%s; the log "
			 "goes on in a fresh zone, and no zone is EMPTY. It opens read-only, serving "
			 "every chunk it holds; nothing can free a zone on a read-only device, so a "
			 "restart finds the same. Drain it (`isopool remove` of the device) and format "
			 "it again (`isod device init`)",
			 why);
		head_refuse(dev, CS_HEAD_NO_EMPTY_ZONE, false, text);
		return ISO_OK;
	}
	iso_err rc = full ? ISO_OK : bridge_bit_set(dev);
	if (rc != ISO_OK)
		return rc;

	/* One sequence spent past the walk's end: the torn header on the platter may carry it. Set
	 * before the header, whose `first_wseq` is the fresh head's first record's. */
	const uint64_t w = dev->next_wseq + 1;
	dev->next_wseq = w;
	dev->durable_wseq = w - 1;
	uint64_t seq = 0;
	/* NOTE: the gate cannot hold this one: its zone is EMPTY by the report this very open took. */
	rc = cs_open_segment(dev, fresh, CS_SEG_DATA, &seq);
	if (rc == ISO_OK) {
		rc = cs_io_flush(dev->io);
		if (rc != ISO_OK)
			cs_fail(dev, rc, "flushing the header of the fresh head past a torn zone");
	}
	if (rc != ISO_OK)
		return rc;
	dev->head_seg = fresh;
	dev->head_seg_seq = seq;
	dev->head_next_block = cs_geom_seg_first_block(&dev->geom, fresh) + 1;
	dev->head_synced_seq = seq;
	dev->head_synced_block = dev->head_next_block;
	dev->stats.head_bridges++;

	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: %s; the log goes on in segment %llu, and segment %llu keeps what it "
		 "holds until it is collected or, in a zone the drive gave up on, re-placed",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), why, (unsigned long long)fresh,
		 (unsigned long long)s);

	if (full) {
		/* A full checkpoint starts replay at the fresh head, past every bridge. */
		return cs_ckpt_write(dev);
	}
	dev->bridge[dev->n_bridge++] = (cs_bridge_entry){
		.seg_no = s,
		.seg_seq = q,
		.end_block = b,
		.next_seg_no = fresh,
		.next_seg_seq = seq,
		.next_wseq = w,
	};
	rc = cs_ckpt_write_epoch(dev);
	if (rc != ISO_OK)
		return rc;
	/* The root carries this open's epoch too. */
	dev->epoch_pending = false;
	return ISO_OK;
}

/*
 * bridge_missed
 *		A bridge of the loaded root that names the segment and incarnation the walk ended in
 *		but another block, or NULL.
 *
 * replay_bridge follows a bridge only on the exact block, so a walk that ends in its segment
 * anywhere else -- short of it after rot of a record the bridging open read, or past it -- never
 * reached the fresh head the bridge leads to, whose chunks are then out of the index. Going on
 * from that end, in the old zone or a fresh head of its own, would write over the bridge's word
 * with the same sequences the fresh head's records carry, and leave its zone FREE (review of
 * z6a, round 2, G1): it is a damage stop instead, and it asks the cluster to reconcile the device
 * (`stats.log_reconcile`), whether or not the walk did (review of z16, R2).
 */
static const cs_bridge_entry *bridge_missed(const cs_device *dev)
{
	if (!(dev->sb.feature_incompat & CS_FEAT_INCOMPAT_BRIDGE))
		return NULL;
	for (uint32_t i = 0; i < dev->n_bridge; i++) {
		const cs_bridge_entry *b = &dev->bridge[i];
		if (b->seg_no == dev->head_seg && b->seg_seq == dev->head_seg_seq &&
		    b->end_block != dev->head_next_block)
			return b;
	}
	return NULL;
}

/*
 * rootless_scan
 *		An open that found no checkpoint root and rebuilt its index by a full scan: ask the
 *		cluster to reconcile the device (#1277, #1280).
 *
 * Every such open asks, whether or not anything went: the device cannot tell. The loss it cannot
 * see is a collection run with no root live (the collector's unroot, or an invalidation for room,
 * cs_gc.c) on a drive that acknowledged the flush of the copies and then lost them in a power cut
 * while keeping the free of the victim -- a zone reset, or on any other device the zeroed header
 * release_segment writes so a scan skips the segment: the originals are out of the scan's reach,
 * the copies are on no record, and the scan builds a sound index without them (measured: 1 chunk
 * of N/4 + K acknowledged on a host-managed device, 10 of 514 on a conventional one; the tests
 * cs_zoned_a_collection_under_an_invalidated_root_loses_no_acknowledged_chunk_silently and
 * cs_zoned_a_conventional_collection_under_an_invalidated_root_loses_no_acknowledged_chunk_silently). The
 * metadata leader's reconcile walks what it placed on the device against what the device answers
 * and rebuilds each missing chunk from the other shards; a device with nothing missing costs one
 * walk. The open stays writable: the index it built is sound for what it holds, and a fail-stop
 * would turn a double fault the cluster repairs at once into a full-device rebuild (USER
 * 2026-11-01). A fresh device never comes here (a format writes root 1), so neither does a new
 * pool's first start.
 *
 * NOTE: this asks of a conventional device too. The first build asked only of a host-managed one,
 * on the premise that a conventional collector erases no victim; it zeroes the victim's header
 * (cs_gc.c release_segment), so the scan misses the originals there as well (#1280, review
 * round 3 of z16). Do not put a device-type condition back.
 */
static void rootless_scan(cs_device *dev)
{
	dev->stats.log_reconcile = 1;
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: opened by a full scan with no checkpoint root, so nothing says what "
		 "its drive had flushed. If the drive lost a flush the collector relied on before "
		 "freeing a segment, the chunks it had moved out of that segment are on no record of "
		 "this device; it stays writable and the cluster reconciles it, rebuilding from the other "
		 "shards every chunk placed here that it no longer holds (`isopool status` shows the "
		 "reconcile job)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid));
}

/*
 * cs_reconcile_head
 *		After replay from a root, on a host-managed device with a zone table: the head against
 *		its zone's write pointer (the file's NOTES).
 *
 * Returns ISO_OK when the open goes on -- writable at the head, writable at a fresh head, or
 * read-only with `stats.head_refused` saying why. A write error fail-stops the device and is
 * returned; so is a pointer below the head (CS_HEAD_LOST_FLUSHED, CS_HEAD_ABOVE_POINTER), after
 * which reads are served. After a rebuild on any device (no root: the open takes a fresh head
 * anyway) it only asks the cluster to reconcile the device (rootless_scan), whatever the open's
 * state. Nothing else on a read-only or failed open, off a host-managed device, or when
 * the head is not a DATA segment (the open opens one). Open path only.
 */
iso_err cs_reconcile_head(cs_device *dev)
{
	if (!dev->have_root_loaded)
		rootless_scan(dev);
	if (dev->read_only || dev->failed || !dev->have_root_loaded || !dev->segtab.zones ||
	    !cs_geom_seg_ok(&dev->geom, dev->head_seg) ||
	    dev->segtab.seg[dev->head_seg].seg_type != CS_SEG_DATA)
		return ISO_OK;
	uint64_t zone = dev->segtab.zone0 + dev->head_seg;
	if (zone >= dev->zones.count || dev->zones.zone[zone].conventional)
		return ISO_OK;

	const uint32_t bs = dev->geom.block_size;
	const uint64_t wp = dev->zones.zone[zone].wp;
	const uint64_t head = cs_geom_block_off(&dev->geom, dev->head_next_block);

	char text[512];
	/* A READONLY or OFFLINE zone takes no more writes, wherever its pointer is -- which ZBC leaves
	 * undefined there, so nothing below is measured against it. */
	const bool bad = (dev->segtab.seg[dev->head_seg].flags & CS_SEG_F_ZONE_BAD) != 0;
	if (!bad && wp < head) {
		const cs_ckpt_root *r = &dev->root_loaded;
		uint64_t wp_block = (wp + bs - 1) / bs;
		if (dev->head_seg == r->head_seg_no && dev->head_seg_seq == r->head_seg_seq &&
		    wp_block < r->head_next_block) {
			dev->stats.head_lost_blocks = r->head_next_block - wp_block;
			snprintf(text, sizeof text,
				 "the drive lost %llu flushed blocks: the write pointer of segment "
				 "%llu's zone stands at byte %llu, below block %llu, to which the log was "
				 "flushed when its checkpoint was written. It is fail-stopped, serving "
				 "reads; replace the drive and let the cluster rebuild what it held",
				 (unsigned long long)dev->stats.head_lost_blocks,
				 (unsigned long long)dev->head_seg, (unsigned long long)wp,
				 (unsigned long long)r->head_next_block);
			head_refuse(dev, CS_HEAD_LOST_FLUSHED, true, text);
		} else {
			/* The walkers stop at the pointer (cs_zone_read_end), so only a root that
			 * names a head above it brings a device here; still no place to write. */
			snprintf(text, sizeof text,
				 "its log's walk read records up to block %llu of segment %llu, above "
				 "its zone's write pointer at byte %llu, where nothing was written in the "
				 "zone's life. It is fail-stopped, serving reads; run `cs_tool rebuild` "
				 "on it with its node stopped",
				 (unsigned long long)dev->head_next_block,
				 (unsigned long long)dev->head_seg, (unsigned long long)wp);
			head_refuse(dev, CS_HEAD_ABOVE_POINTER, true, text);
		}
		return dev->fail_reason ? dev->fail_reason : ISO_ERR_CORRUPT;
	}

	const cs_bridge_entry *missed = bridge_missed(dev);
	if (missed) {
		snprintf(text, sizeof text,
			 "its log's walk ended at block %llu of segment %llu, but a bridge says an "
			 "earlier open walked that segment to block %llu and went on in segment %llu: "
			 "what lies between, and every chunk past the bridge, is not in its index. It "
			 "opens read-only, serving every chunk it indexed, and resets nothing; run "
			 "`isopool scrub` so the cluster rebuilds what it is missing, then drain and "
			 "reformat the device",
			 (unsigned long long)dev->head_next_block, (unsigned long long)dev->head_seg,
			 (unsigned long long)missed->end_block, (unsigned long long)missed->next_seg_no);
		head_refuse(dev, CS_HEAD_DAMAGE_STOP, false, text);
		/* The walk may have asked for the reconcile already (a stop, or a lost write past
		 * its end), but not when the record that rotted was the last before the bridge:
		 * nothing of the old segment lies past it, so the walk ended quietly. The bridge
		 * alone says chunks are missing, so it asks here (review of z16, R2). */
		dev->stats.log_reconcile = 1;
		return ISO_OK;
	}
	if (!bad && wp == head)
		return ISO_OK;

	/*
	 * A damage stop is never a torn tail. The walk reads no record that reaches above the
	 * pointer, and written_end (cs_log.c) floors a pointer that stands inside a block to that
	 * block, so the block the walk stopped in lies wholly below the pointer -- and a zone keeps a
	 * prefix of what it was given, so it was kept whole: a header or payload there that will not
	 * read or validate is rot or a read error. Calling it torn dropped the device's signal for an
	 * acknowledged record and, for a read error that later cleared, bridged from a block the next
	 * open's walk goes past (review of z6a, round 2, G1 and G8). A header torn mid-block on 512e
	 * is never read at all: the walk ends quietly at the floored pointer, and the log goes on
	 * in a fresh head. (An arm for it here could not run: review of z16, R3.)
	 */
	uint64_t stop = dev->stats.log_damage_stop_block;
	if (stop) {
		snprintf(text, sizeof text,
			 "its log's walk stopped at a damaged record at block %llu, below its "
			 "zone's write pointer at byte %llu: what lies from there to the pointer "
			 "is not in its index. It opens read-only, serving every chunk it "
			 "indexed, and resets nothing. If the damage was a read error that does "
			 "not recur, the next restart opens it writable; otherwise run `isopool "
			 "scrub` so the cluster rebuilds what lay past the damage, then drain and "
			 "reformat the device",
			 (unsigned long long)stop, (unsigned long long)wp);
		head_refuse(dev, CS_HEAD_DAMAGE_STOP, false, text);
		return ISO_OK;
	}
	return fresh_head(dev, wp, bad);
}
