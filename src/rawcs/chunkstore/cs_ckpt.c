/* SPDX-License-Identifier: AGPL-3.0-only */
/* Checkpoints: a snapshot of the index and segment table, so a mount replays a bounded amount of
 * log rather than the whole device.
 *
 * The write order is what makes this crash-safe, and it is the only interesting thing here:
 *
 *   1. write the payload into fresh CKPT segments and flush it
 *   2. write the root into whichever of blocks 1 and 2 is *not* the live one, and flush that
 *   3. only then free the segments the previous checkpoint used
 *
 * A crash at any point leaves the previous checkpoint entirely intact, because nothing it depends
 * on is touched until the new root is durable. The two root slots alternate so a torn root write
 * destroys at most the one being replaced; the reader takes the higher `ckpt_seq` whose crc
 * validates, so a half-written root is simply ignored.
 *
 * The snapshot is *fuzzy*: the index is walked in batches while puts continue, so the payload may
 * contain entries written after the walk started and miss others. That is sound because the root
 * also records where the log had reached, and replay from that point reapplies everything --
 * including anything the walk saw early. A checkpoint is an optimisation for mount time, never
 * the authority on what the device holds; the log is.
 */
#include "chunkstore/cs_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/log.h"

/* The payload is a header-free concatenation: segment table first (its length is known from the
 * geometry), then index entries, then the quarantine list. All three are fixed-size records, so no
 * framing is needed.
 *
 * The quarantine goes last so that a root written by a build that has one is still read correctly
 * by a build that does not: an older reader stops after the index and never sees the tail. */

static uint64_t payload_bytes(const cs_device *dev, uint64_t n_index, uint64_t n_quarantine,
			      uint64_t n_trash)
{
	/* The defect map last of all (plan 28x): a head and its entries, after the quarantine list and
	 * the trash (segtab, index, quarantine, trash, defects), so a build that knows those and not the
	 * map stops before it. */
	uint64_t defects = dev->defects.n
				   ? sizeof(cs_defect_head) + dev->defects.n * sizeof(cs_defect_entry)
				   : 0;
	return dev->segtab.count * sizeof(cs_segtab_entry) +
	       n_index * cs_geom_index_entry_bytes(&dev->geom) +
	       n_quarantine * sizeof(cs_quarantine_entry) +
	       n_trash * cs_geom_trash_entry_bytes(&dev->geom) + defects;
}

/*
 * put_index_entry
 *		Write `e` at `out` in this device's checkpoint layout; returns the bytes written.
 *
 * A cs_index_entry64 on a device with CS_FEAT_INCOMPAT_INDEX64 (plan #422-b), else a
 * cs_index_entry, whose 32-bit block holds every block a narrow index can (cs_index_reaches).
 */
static size_t put_index_entry(const cs_device *dev, uint8_t *out, const cs_index_item *e)
{
	if (dev->geom.index64) {
		cs_index_entry64 w = { .id_hi = e->id_hi, .id_lo = e->id_lo, .blk = e->blk,
				       .len = e->len };
		memcpy(out, &w, sizeof w);
		return sizeof w;
	}
	ISO_DASSERT(e->blk <= CS_MAX_TOTAL_BLOCKS);
	cs_index_entry n = { .id_hi = e->id_hi, .id_lo = e->id_lo, .blk = (uint32_t)e->blk,
			     .len = e->len };
	memcpy(out, &n, sizeof n);
	return sizeof n;
}

/* ------------------------------------------------------------------ writing */

/* A payload spans as many segments as it needs (P1-01; it was held to one, which a full HDD
 * outgrows at about 11 M chunks of 256 MiB segments). Each segment carries a run of it in the
 * blocks after its header, and one that takes more than one segment starts with the list of them
 * -- a u64 segment number each, in payload order, the first naming its own segment -- so the root
 * still names one block and the loader reads the list before the rest. The crc covers the whole
 * concatenation, the list included. A payload of one segment has no list and is byte for byte
 * the one-run payload of a build from before, which still reads it. That build reads a longer one
 * as one run from the root's block, fails its crc and scans every segment -- never wrong, but
 * hours on a full HDD. It does so only because the root names the lowest of the segments (see the
 * sort below): from a higher one the run would end past the device, that build would refuse the
 * root as corrupt and load the other, a payload whose segments this one gave back. */
/* The most segments one checkpoint may take (cs_ckpt_max_segs), or fewer, by the test seam. */
static uint64_t ckpt_max_segs(const cs_device *dev)
{
	uint64_t cap = cs_ckpt_max_segs(dev->geom.segment_blocks - 1, dev->geom.block_size);
	return dev->ckpt_max_segs ? ISO_MIN(dev->ckpt_max_segs, cap) : cap;
}

/* A checkpoint whose payload needs more segments than one may take. Known from the counts alone,
 * so it is refused before a byte is allocated or written, whoever asks. Only the collector's was
 * refused so before: the flush's, the close's and the quarantine's copied and wrote the whole
 * payload and then threw it away -- the flush's on every flush past the bound, because only a
 * checkpoint that lands resets the trigger. The trigger is backed off here as if one had landed,
 * so the next try is an interval of writes later. The refusal is said once, and by cs_stat
 * (`ckpt_too_big`, a health ERR) until a checkpoint lands. */
static iso_err ckpt_too_big(cs_device *dev, uint64_t need_segs, uint64_t n_index)
{
	dev->bytes_since_ckpt = 0;
	if (!dev->ckpt_too_big) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_ERR("chunkstore %s: a checkpoint of its %llu chunks needs %llu segments and may "
			"take at most %llu, so none is written: every open replays the log written "
			"since the last one, or scans every segment. Move its data off and format it "
			"again with larger segments (`isod device init --segment-bytes`)",
			iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)n_index,
			(unsigned long long)need_segs, (unsigned long long)ckpt_max_segs(dev));
	}
	dev->ckpt_too_big = true;
	return ISO_ERR_TOOBIG;
}

/* The payload buffer is the size of the index -- 24 bytes a chunk, about a gigabyte on a full
 * 14 TB drive -- held beside the index itself while it is written. A host short of that much
 * refuses this checkpoint instead of aborting the process (iso_aligned_alloc does): nothing is
 * allocated or written yet, the previous checkpoint stands, and the trigger is backed off so the
 * next try is an interval of writes later. Said once per run of refusals. */
static uint8_t *ckpt_payload_alloc(cs_device *dev, uint32_t bs, uint64_t blocks)
{
	void *p = NULL;
	if (!dev->ckpt_alloc_fail && blocks <= SIZE_MAX / bs &&
	    posix_memalign(&p, bs, (size_t)blocks * bs) == 0)
		return p;
	dev->bytes_since_ckpt = 0;
	if (!dev->ckpt_nomem) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: no memory for a checkpoint of %llu blocks, so none is written "
			 "now and the next open replays more log; give the node more memory or run fewer "
			 "devices on it",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)blocks);
	}
	dev->ckpt_nomem = true;
	return NULL;
}

static int ckpt_seg_cmp(const void *a, const void *b)
{
	uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

/* The minimum room a checkpoint of `need` segments needs, given the `have` the live one holds and
 * gives back once the new root is down: all `need` at once, out of the reserve if need be; and the
 * segments it keeps beyond those it gives back -- a first checkpoint's all, a grown one's growth --
 * leave the reserve whole, and for the collector a segment for puts besides (review of 28h-a: a
 * checkpoint growing by one segment was charged as a first one). */
uint64_t cs_ckpt_room_needed(uint64_t need, uint64_t have, uint64_t reserve, bool for_gc)
{
	if (have >= need)
		return need;
	uint64_t keep = need - have + reserve + (for_gc ? 1 : 0);
	return ISO_MAX(keep, need);
}

/* A checkpoint of the index as it stands could not be written for its size (P1-01): known from
 * the counts, so cs_stat says it from the open on, not only after the first refusal. */
bool cs_ckpt_too_big_now(const cs_device *dev)
{
	uint64_t blocks = ISO_DIV_UP(payload_bytes(dev, cs_index_count(&dev->index),
						   dev->n_quarantine, 0),
				     (uint64_t)dev->geom.block_size);
	uint64_t list_blocks;
	return cs_ckpt_segs_for(blocks ? blocks : 1, dev->geom.segment_blocks - 1,
				dev->geom.block_size, &list_blocks) > ckpt_max_segs(dev);
}

/*
 * cs_ckpt_room_for
 *		Whether a full checkpoint of the index as it stands could be written once `spend` more
 *		free segments are taken first.
 *
 * The same test ckpt_prepare makes before it writes a byte (its size against the most a checkpoint
 * may take, its segments against the free ones), asked ahead of a step that must not be taken
 * unless the checkpoint behind it can follow: cs_reconcile.c's fresh head on a full bridge list,
 * which would otherwise write its header into an EMPTY zone and then fail the open on the
 * checkpoint's ISO_ERR_FULL (review of z6a, F3). Both size the payload by payload_bytes, the
 * defect map included. The trash is left out, as ckpt_prepare fits it only into room the rest
 * leaves. Caller holds the device lock or is the open.
 */
bool cs_ckpt_room_for(const cs_device *dev, uint64_t spend)
{
	if (cs_ckpt_too_big_now(dev))
		return false;
	uint64_t blocks = ISO_DIV_UP(payload_bytes(dev, cs_index_count(&dev->index),
						   dev->n_quarantine, 0),
				     (uint64_t)dev->geom.block_size);
	uint64_t list_blocks;
	uint64_t need = cs_ckpt_segs_for(blocks ? blocks : 1, dev->geom.segment_blocks - 1,
					 dev->geom.block_size, &list_blocks);
	uint64_t have = cs_segtab_allocatable(&dev->segtab);
	return have >= spend &&
	       have - spend >= cs_ckpt_room_needed(need, dev->ckpt_seg_count,
						   cs_segtab_reserve(&dev->segtab), false);
}

static bool ckpt_seg_listed(const uint64_t *segs, uint64_t n, uint64_t seg)
{
	for (uint64_t i = 0; i < n; i++)
		if (segs[i] == seg)
			return true;
	return false;
}

/*
 * ckpt_retire_seg
 *		Give back a segment of a payload no durable root names any more.
 *
 * Caller holds dev->lock and has made the root that superseded (or cleared) the payload durable,
 * so nothing reads the segment again. On a host-managed device its zone is reset here as well, as
 * the collector resets what it releases, so the zone table calls it EMPTY and the allocator does
 * not count a retired checkpoint among the zones it cannot explain (plan 3b-4-z7a, review F1).
 * The reset at cs_open_segment stays the safety net. A reset the drive refuses fail-stops the
 * device, as the collector's does: the zone is marked free and cannot be written. `reset` false
 * only gives the segment back (after such a failure, for the rest of the payload).
 */
static iso_err ckpt_retire_seg(cs_device *dev, uint64_t seg, bool reset)
{
	cs_segtab_free_seg(&dev->segtab, seg);
	if (!reset || dev->io->zoned != CS_ZONED_HOST_MANAGED)
		return ISO_OK;
	/* A hold is no failure of the checkpoint: the zone is out of the pool, and the release's. */
	iso_err rc = cs_zone_reset(dev, seg, CS_ZRESET_CKPT);
	return rc == ISO_ERR_BUSY ? ISO_OK : rc;
}

/*
 * ckpt_give_back
 *		Give back what a checkpoint took and did not land: the previous one is untouched.
 *
 * Caller holds dev->lock. `segs` holds every segment picked, opened or not, and is freed here.
 *
 * XXX: a picked segment never opened goes back still marked used in the zone table, though its
 * zone is EMPTY: a stale answer on the safe side, which the next reset or re-report clears. The
 * reset gate's sweep (cs_zreset.c), which looks at FREE zones the table does not call EMPTY, finds
 * such a zone's pointer at its start and resets it; it never holds one.
 */
static void ckpt_give_back(cs_device *dev, uint64_t *segs, uint64_t n)
{
	for (uint64_t i = 0; i < n; i++)
		cs_segtab_free_seg(&dev->segtab, segs[i]);
	free(segs);
}

iso_err cs_ckpt_write(cs_device *dev)
{
	return cs_ckpt_write_ex(dev, false);
}

/* The three holds of a checkpoint in one, its flushes made under the lock: every caller but the
 * collector's begin, which lets the device go for them (#341). A flight of the collector's is
 * waited out first: its root, landing after this one's, would take the device back to before it. */
static iso_err ckpt_prepare(cs_device *dev, bool for_gc, bool after_read_fail, cs_ckpt_flight *f);

iso_err cs_ckpt_write_ex(cs_device *dev, bool for_gc)
{
	while (dev->ckpt_inflight)
		cs_dev_cond_wait(dev, &dev->ckpt_cv);
	cs_ckpt_flight f;
	iso_err rc = cs_ckpt_prepare(dev, for_gc, &f);
	if (rc == ISO_OK)
		rc = cs_ckpt_root_write(dev, &f, cs_io_flush(dev->io));
	if (rc == ISO_OK)
		rc = cs_ckpt_land(dev, &f, cs_io_flush(dev->io));
	return rc;
}

/* The end of a flight, landed or not: a failed one gives its payload's segments back (and frees
 * their list); a landed one has handed the list to the device. */
static void flight_end(cs_device *dev, cs_ckpt_flight *f, bool give_back)
{
	if (give_back) {
		ckpt_give_back(dev, f->segs, f->n_segs);
		if (f->defects_were_dirty)
			dev->defects_dirty = true; /* the save did not land (see the prepare) */
	}
	f->segs = NULL;
	f->n_segs = 0;
	dev->ckpt_inflight = false;
	dev->ckpt_owed = 0;
	pthread_cond_broadcast(&dev->ckpt_cv);
}

iso_err cs_ckpt_prepare(cs_device *dev, bool for_gc, cs_ckpt_flight *f)
{
	return ckpt_prepare(dev, for_gc, false, f);
}

/* The same on a device the read-error rate fail-stopped (plan 28x), which every other checkpoint
 * refuses: its writes never failed, and the checkpoint is what keeps the defect map an operator
 * will export. All three holds in one, the lock never let go. */
iso_err cs_ckpt_write_after_read_fail(cs_device *dev)
{
	while (dev->ckpt_inflight)
		cs_dev_cond_wait(dev, &dev->ckpt_cv);
	cs_ckpt_flight f;
	iso_err rc = ckpt_prepare(dev, false, true, &f);
	if (rc == ISO_OK)
		rc = cs_ckpt_root_write(dev, &f, cs_io_flush(dev->io));
	if (rc == ISO_OK)
		rc = cs_ckpt_land(dev, &f, cs_io_flush(dev->io));
	return rc;
}

/* `after_read_fail` lets a device the read-error rate fail-stopped (and no other failure) write:
 * only the caller that says so gets past the check with it. The flight remembers it, for the root's
 * write. */
static iso_err ckpt_prepare(cs_device *dev, bool for_gc, bool after_read_fail, cs_ckpt_flight *f)
{
	memset(f, 0, sizeof *f);
	f->after_read_fail = after_read_fail;
	bool may = !dev->failed || (after_read_fail && dev->failed_by_reads);
	if (dev->read_only || !may)
		return dev->failed ? dev->fail_reason : ISO_ERR_PERM;
	/* The root records where replay starts, so there must be a head to start from: a device
	 * that opened without one (review of #206) opens it now or writes no checkpoint. */
	iso_err hrc = cs_open_head(dev);
	if (hrc != ISO_OK)
		return hrc;
	/* The collector lets the device go before this root is down (#341): a write in the gap
	 * would find the open's epoch not yet durable and write a root of its own, copying the
	 * checkpoint whose payload this one frees. So the epoch goes first. */
	if (for_gc && (hrc = cs_epoch_ready(dev)) != ISO_OK)
		return hrc;

	const uint32_t bs = dev->geom.block_size;

	/* Snapshot the index into memory first. It is 24 bytes an entry, the same as on disk, and
	 * holding it briefly is far simpler than streaming a structure that other threads are
	 * still modifying. */
	uint64_t n_index = cs_index_count(&dev->index);
	uint64_t n_quarantine = dev->n_quarantine;
	uint64_t n_trash_all = dev->n_trash;
	uint64_t trash_gen = dev->trash_gen;
	uint64_t restored = dev->stats.trash_restored;
	uint64_t seg_blocks = dev->geom.segment_blocks - 1; /* the header block is not payload */
	/* The trash never costs the checkpoint itself: it fills only the room left in the segments
	 * the index and the rest need (P1-01 sizes those), and what of the table does not fit is
	 * left out. Left out, an entry is as one a crash lost -- its chunk stays live and the next
	 * sweep finds it again -- and the table counts as unsaved, so the next save tries again. A
	 * device short of segments is never refused a checkpoint for its trash. */
	uint64_t untrashed = payload_bytes(dev, n_index, n_quarantine, 0);
	uint64_t untrashed_blocks = ISO_DIV_UP(untrashed, (uint64_t)bs);
	uint64_t list_blocks;
	uint64_t untrashed_segs = cs_ckpt_segs_for(untrashed_blocks ? untrashed_blocks : 1,
						   seg_blocks, bs, &list_blocks);
	uint64_t room = (untrashed_segs * seg_blocks - list_blocks) * (uint64_t)bs;
	uint64_t n_trash = n_trash_all;
	uint64_t trash_entry = cs_geom_trash_entry_bytes(&dev->geom);
	if (untrashed + n_trash * trash_entry > room)
		n_trash = untrashed < room ? (room - untrashed) / trash_entry : 0;
	uint64_t bytes = payload_bytes(dev, n_index, n_quarantine, n_trash);
	uint64_t blocks = ISO_DIV_UP(bytes, (uint64_t)bs);
	if (blocks == 0)
		blocks = 1;

	uint64_t need_segs = cs_ckpt_segs_for(blocks, seg_blocks, bs, &list_blocks);

	/* Known before a byte is written, so a collector that asks every tick, and a flush that asks
	 * when the trigger is due, cost nothing for it. */
	if (need_segs > ckpt_max_segs(dev))
		return ckpt_too_big(dev, need_segs, n_index);

	/* Checkpoint segments come out of the same pool as data, so a device with no room for one
	 * simply keeps the previous checkpoint and replays more log at the next mount. That is a
	 * slower mount, not a failure.
	 *
	 * The room it needs depends on what it leaves behind. One that replaces a checkpoint holding
	 * as many segments gives them back as soon as its root is down, so the device has as many
	 * free after it as before: it needs only the segments it writes, out of the reserve if need
	 * be (review of #206 -- held to the reserve, the collector's checkpoint could never be
	 * written on a device whose GC line sits just above the reserve, about twelve segments or
	 * fewer, and every collection there took the device off replay). One that replaces none -- a
	 * fresh device's first, the format having written no payload -- keeps its segments for good,
	 * so it leaves the reserve; one that grows keeps its growth, so that leaves it; and the
	 * collector's leaves a segment for puts beside them, or it would refuse the very writes it is
	 * collecting for (a 64 MiB unit-test device of four segments did, 400 PUTs in 2,200). */
	if (cs_segtab_allocatable(&dev->segtab) <
	    cs_ckpt_room_needed(need_segs, dev->ckpt_seg_count, cs_segtab_reserve(&dev->segtab),
				for_gc)) {
		LOG_DEBUG("chunkstore: too few free segments (%llu) to write a checkpoint needing "
			  "%llu; deferring",
			  (unsigned long long)dev->segtab.free_segments,
			  (unsigned long long)need_segs);
		return ISO_ERR_FULL;
	}

	/* The list first, then the payload: one buffer, written in runs of a segment each. */
	uint64_t total = blocks + list_blocks;
	uint8_t *buf = ckpt_payload_alloc(dev, bs, total);
	if (!buf)
		return ISO_ERR_NOMEM;
	memset(buf, 0, (size_t)total * bs);
	uint8_t *payload = buf + (size_t)list_blocks * bs;

	size_t off = 0;
	for (uint64_t s = 0; s < dev->segtab.count; s++) {
		const cs_segtab_slot *sl = &dev->segtab.seg[s];
		bool free_seg = sl->seg_type == CS_SEG_FREE;
		/* A FREE slot's `seg_seq` carries the last freed incarnation (plan 3b-4-z5). */
		cs_segtab_entry e = {
			.seg_seq = free_seg ? sl->freed_seq : sl->seg_seq,
			.live_bytes = sl->live_bytes,
			.used_blocks = sl->used_blocks,
			.seg_type = sl->seg_type,
			.held = (sl->flags & CS_SEG_F_ZONE_HELD) != 0,
		};
		memcpy(payload + off, &e, sizeof e);
		off += sizeof e;
	}

	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	cs_index_item batch[256];
	uint64_t written_entries = 0;
	size_t n;
	while ((n = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < n && written_entries < n_index; i++) {
			off += put_index_entry(dev, payload + off, &batch[i]);
			written_entries++;
		}
	}

	/* The index walk is fuzzy and may write fewer entries than it counted; the quarantine list
	 * is written where the loader will look for it rather than where the count said it would
	 * land. */
	off = dev->segtab.count * sizeof(cs_segtab_entry) +
	      (size_t)(written_entries * cs_geom_index_entry_bytes(&dev->geom));
	uint32_t written_quarantine = cs_quarantine_save(dev, payload + off, (uint32_t)n_quarantine);
	/* The trash after it (plan 28z-v), where an older build stops reading: it sees none. */
	off += (size_t)written_quarantine * sizeof(cs_quarantine_entry);
	uint32_t written_trash = cs_trash_save(dev, payload + off, (uint32_t)n_trash);
	off += (size_t)(written_trash * cs_geom_trash_entry_bytes(&dev->geom));

	/* The defect map last, where the loader looks: straight after the trash entries written. */
	uint32_t written_defects = 0;
	if (dev->defects.n) {
		cs_defect_head dh;
		memset(&dh, 0, sizeof dh);
		memcpy(dh.magic, CS_DEFECT_MAGIC, sizeof dh.magic);
		dh.version = CS_DEFECT_VERSION;
		cs_identity_to_head(&dev->defects_learned, &dh);
		dh.sector = dev->defects.sector;
		dh.dev_bytes = dev->defects.dev_bytes;
		dh.n = dev->defects.n;
		dh.coalesced = dev->defects.coalesced;
		memcpy(payload + off, &dh, sizeof dh);
		off += sizeof dh;
		memcpy(payload + off, dev->defects.e, (size_t)dh.n * sizeof(cs_defect_entry));
		written_defects = dh.n;
	}

	/* Its segments, every one before a byte is written: the list at the head names them all.
	 * Only picked here, each marked so that the allocator, which marks nothing, moves on from it:
	 * opening them all first held n + 2 zones open at once with the head and the segment opened
	 * ahead of need, past what a ZBC drive keeps open, and n grows with the index (plan
	 * 3b-4-z10). The marks are this function's own: it holds dev->lock until the last payload
	 * block is written. */
	uint64_t *segs = iso_xcalloc((size_t)need_segs, sizeof *segs);
	uint64_t n_segs = 0;
	iso_err rc = ISO_OK;
	while (n_segs < need_segs) {
		uint64_t seg;
		/* Each run is written as one and read back as one, so it cannot step around a
		 * retired extent the way records can. It goes on a segment with no weak media in it
		 * wherever one exists. */
		if (!cs_segtab_alloc_clean(&dev->segtab, &seg)) {
			rc = ISO_ERR_FULL;
			break;
		}
		/*
		 * The gate looks at the zone now, while it is only picked, not at the open below: a
		 * zone that may hold records is held there (plan 3b-4-z5), and the next round takes
		 * another, which the open cannot do once the list at the head names this one. The
		 * reset leaves the zone EMPTY, and nothing writes to it before its open, dev->lock
		 * being held throughout, so the open's own reset finds nothing to hold.
		 *
		 * XXX: so that open asks the drive for the pointer and resets the zone a second time,
		 * one more zone report and RESET WRITE POINTER per payload segment, under dev->lock on
		 * the put path. Not measured on a real or emulated SMR drive yet (AP51 review R-3,
		 * plan 3b-4-z10); skipping a reset where the pointer stands at the zone's start would
		 * also drop it from every EMPTY zone's open, so it waits for that measurement.
		 */
		if (dev->io->zoned == CS_ZONED_HOST_MANAGED) {
			rc = cs_zone_reset(dev, seg, CS_ZRESET_OPEN);
			if (rc == ISO_ERR_BUSY) {
				rc = ISO_OK;
				continue;
			}
			if (rc != ISO_OK)
				break;
		}
		cs_segtab_set_type(&dev->segtab, seg, CS_SEG_CKPT, 0);
		segs[n_segs++] = seg;
	}
	/* Lowest first, so a build from before -- which reads the payload as one run from the root's
	 * block -- finds that run inside the device: n distinct segments, the lowest at most
	 * count - n, end at most one block past the segment area's last minus n. Its validator then
	 * accepts the root, the crc fails and it scans. The allocator rotates, so the first taken can
	 * be the device's last, and a root naming it was refused by that validator, which then
	 * loaded the other root: a stale index whose payload segments this one's landing gave back
	 * (review of 28h-a). */
	if (rc == ISO_OK && n_segs > 1)
		qsort(segs, (size_t)n_segs, sizeof *segs, ckpt_seg_cmp);
	if (rc == ISO_OK && need_segs > 1)
		memcpy(buf, segs, (size_t)need_segs * sizeof *segs);
	uint32_t crc = rc == ISO_OK ? iso_crc32c(0, buf, (size_t)total * bs) : 0;
	uint64_t first_block = cs_geom_seg_first_block(&dev->geom, n_segs ? segs[0] : 0) + 1;

	/* One zone at a time: a segment's header, then its payload, and only then the next header,
	 * so a checkpoint adds one zone to the head's however large the index is. A cut anywhere in
	 * here leaves the previous root over segments that are FREE to the next open, whether their
	 * headers were written or not; nothing names them until the root (#376: a free comes after
	 * that root is flushed, at the land). */
	uint64_t remaining = total;
	for (uint64_t i = 0; i < n_segs && rc == ISO_OK; i++) {
		uint64_t base = cs_geom_seg_first_block(&dev->geom, segs[i]) + 1;
		uint64_t take = ISO_MIN(remaining, seg_blocks);
		/* FREE again for the open: its reset calls the zone EMPTY, and only the step from
		 * FREE to taken takes that back. Skipped, a payload given back below would leave a
		 * written zone looking EMPTY to the allocator. */
		cs_segtab_set_type(&dev->segtab, segs[i], CS_SEG_FREE, 0);
		rc = cs_open_segment(dev, segs[i], CS_SEG_CKPT, NULL);
		if (rc != ISO_OK)
			break;
		rc = cs_io_write(dev->io, buf + (size_t)(i * seg_blocks) * bs, (size_t)take * bs,
				 cs_geom_block_off(&dev->geom, base));
		cs_zone_left(dev);
		if (rc != ISO_OK) {
			/* Refused for room (#206), or by a zone the drive gave up on since this
			 * checkpoint took it, the segments go back below and the previous checkpoint
			 * stands. Re-reported to learn which; a retired zone is not handed out again,
			 * so the next checkpoint goes elsewhere. */
			cs_zone_after_failed_write(dev, cs_geom_block_off(&dev->geom, base));
			if (!(dev->segtab.seg[segs[i]].flags & CS_SEG_F_ZONE_BAD) &&
			    !cs_host_refused(dev, rc, base, (uint64_t)take * bs,
					     "writing a checkpoint payload"))
				cs_fail(dev, rc, "writing a checkpoint payload");
			break;
		}
		cs_segtab_set_used(&dev->segtab, segs[i], (uint32_t)(take + 1));
		remaining -= take;
	}
	/* cs_ckpt_segs_for sized the segments to the list and payload together: a shortfall would
	 * drop the payload's tail under a crc and a root that cover it (review of 28h-a). */
	if (rc == ISO_OK)
		ISO_ASSERT(remaining == 0);

	iso_aligned_free(buf);

	/* The bit before the root that needs it (plan 3b-4-z5): the payload just written is not read
	 * until a root names it, and a cut after this leaves the bit over the older root, which only
	 * refuses a downgrade until the next checkpoint clears it. */
	uint16_t held_zones = (uint16_t)ISO_MIN(dev->segtab.held, (uint64_t)UINT16_MAX);
	if (rc == ISO_OK && held_zones)
		rc = cs_held_bit_set(dev);
	if (rc != ISO_OK) {
		ckpt_give_back(dev, segs, n_segs);
		return rc;
	}

	/* Every field of the root fixed here, with the payload: the state it is of. What the device
	 * takes once it is let go is in the log past this head, and replay reapplies it. The sequence
	 * and the slot are the root's hold's (cs_ckpt_root_write). */
	cs_ckpt_root root;
	memset(&root, 0, sizeof root);
	cs_magic_set(root.magic, CS_CKPT_MAGIC, 8);
	root.hdr_version = CS_FORMAT_VERSION;
	root.held_zones = held_zones;
	root.block_size = bs;
	root.wseq_next = dev->next_wseq;
	root.head_seg_no = dev->head_seg;
	root.head_seg_seq = dev->head_seg_seq;
	root.head_next_block = dev->head_next_block;
	root.ckpt_first_block = first_block;
	root.ckpt_blocks = total;
	root.ckpt_crc = crc;
	root.ckpt_seg_count = (uint32_t)n_segs;
	root.n_index_entries = written_entries;
	root.n_quarantine = written_quarantine;
	root.n_trash = written_trash;
	root.trash_restored = restored;
	root.n_defects = written_defects;
	root.n_segments = dev->segtab.count;
	root.live_bytes = dev->segtab.total_live_bytes;
	root.used_blocks = dev->segtab.used_blocks;
	root.scrub_seg_no = dev->scrub_seg;
	root.scrub_block = dev->scrub_block;
	root.scrub_pass = dev->scrub_pass;
	root.scrub_last_pass_ns = dev->scrub_last_pass_ns;
	root.scrub_since_ns = dev->scrub_since_ns;
	root.next_seg_seq = dev->next_seg_seq;
	root.dev_uuid = dev->geom.dev_uuid;
	/* This open's epoch, as the highest taken and as the floor at the head: every record past
	 * the head is this open's or a later one's (17i-6b-iii). 0 on a device without epochs. */
	root.epoch = dev->epoch;
	root.head_epoch = dev->epoch;
	f->root = root;
	f->segs = segs;
	f->n_segs = n_segs;
	f->since = dev->bytes_since_ckpt;
	f->trash_gen = trash_gen;
	f->restored = restored;
	f->trash_whole = written_trash == n_trash_all;
	/* The map the payload holds is the map this checkpoint saves: clean from here, so a sighting
	 * in the collector's gap (the lock is let go between the prepare and the land, #341) marks
	 * it dirty again and is saved by the next checkpoint, not taken for saved by this one's land.
	 * A flight that fails gives it back dirty (flight_end). */
	f->defects_were_dirty = dev->defects_dirty;
	dev->defects_dirty = false;
	dev->ckpt_inflight = true;
	/* What comes back whichever way the flight ends: the old payload's segments at the land (those
	 * still its own, as the land counts them), these if it fails. Counted free for puts in the
	 * collector's gaps (review R1); a put taken on them writes to the head or a FREE segment, never
	 * to either payload, so a crash in a gap reopens on the old root with the new payload's
	 * segments unlisted -- free again. */
	uint64_t old_held = 0;
	for (uint32_t i = 0; i < dev->ckpt_seg_count; i++)
		old_held += dev->ckpt_segs[i] < dev->segtab.count &&
			    dev->segtab.seg[dev->ckpt_segs[i]].seg_type == CS_SEG_CKPT;
	dev->ckpt_owed = ISO_MIN(old_held, n_segs);
	return ISO_OK;
}

iso_err cs_ckpt_root_write(cs_device *dev, cs_ckpt_flight *f, iso_err frc)
{
	/* The payload must be durable before any root points at it. */
	if (frc != ISO_OK) {
		cs_fail(dev, frc, "flushing a checkpoint payload");
		flight_end(dev, f, true);
		return frc;
	}
	/* Fail-stopped or made read-only while the collector let the device go: nothing more. */
	if (dev->read_only ||
	    (dev->failed && !(f->after_read_fail && dev->failed_by_reads))) {
		flight_end(dev, f, true);
		return dev->failed ? dev->fail_reason : ISO_ERR_PERM;
	}
	const uint32_t bs = dev->geom.block_size;
	f->root.ckpt_seq = ++dev->ckpt_seq;
	f->root.created_ns = iso_realtime_ns();
	cs_ckpt_root_seal(&f->root);

	/* Alternate slots: whichever the live checkpoint is not. A torn write then damages only
	 * the slot being replaced, and the reader falls back to the other. */
	uint64_t slot = (dev->ckpt_seq % 2 == 1) ? dev->sb.ckpt_root_a_block
						 : dev->sb.ckpt_root_b_block;

	iso_err rc = cs_iobuf_reserve(dev, bs);
	if (rc != ISO_OK) {
		flight_end(dev, f, true);
		dev->ckpt_seq--;
		return rc;
	}
	memset(dev->iobuf, 0, bs);
	memcpy(dev->iobuf, &f->root, sizeof f->root);

	rc = cs_io_write(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, slot));
	/* A root refused for room (#206) -- an overwrite, so only on a copy-on-write filesystem --
	 * is the slot being replaced, never the live one: the reader falls back to the other. Kept,
	 * not released: the slot is the reserved area's, and was allocated at format. */
	bool refused = rc != ISO_OK && cs_host_refused(dev, rc, slot, 0, "writing a checkpoint root");
	if (rc != ISO_OK) {
		if (!refused)
			cs_fail(dev, rc, "writing a checkpoint root");
		flight_end(dev, f, true);
		dev->ckpt_seq--;
	}
	return rc;
}

/*
 * cs_ckpt_land
 *		Move the device onto the checkpoint whose root cs_ckpt_root_write wrote, once that root's
 *		flush has returned `frc`.
 *
 * Caller holds dev->lock, and the flight is the one cs_ckpt_prepare began. A failed flush
 * fail-stops the device, gives the payload's segments back and leaves the old checkpoint standing.
 * Otherwise the new root is durable and everything here follows it: the old payload's segments are
 * retired, the bridge list is emptied (plan 3b-4-z6a) and, once neither root slot holds a bridge,
 * the superblock's bridge bit is cleared. NOTE: that clear is the one error returned after the
 * root has landed. It has fail-stopped the device (cs_bridge_bit_clear), nothing is undone -- no
 * ckpt_seq step back, no give-back -- and the flight still ends, so no waiter is left behind
 * ckpt_inflight (#1275). Ends the flight on every path.
 */
iso_err cs_ckpt_land(cs_device *dev, cs_ckpt_flight *f, iso_err frc)
{
	if (frc != ISO_OK) {
		cs_fail(dev, frc, "writing a checkpoint root");
		flight_end(dev, f, true);
		dev->ckpt_seq--;
		return frc;
	}
	const cs_ckpt_root root = f->root;
	uint64_t *segs = f->segs;
	uint64_t n_segs = f->n_segs;

	/* The new root is durable, so the segments the old checkpoint used can go back. Doing this
	 * any earlier would leave a window where a crash loses both checkpoints. A failed zone reset
	 * has fail-stopped the device; the checkpoint itself is down, so the bookkeeping below still
	 * follows it. */
	iso_err zrc = ISO_OK;
	for (uint32_t i = 0; i < dev->ckpt_seg_count; i++) {
		uint64_t old_seg = dev->ckpt_segs[i];
		/* Only what is still the old payload's: a segment the table calls something else is
		 * somebody's, and giving it back would free live data (#222); nor one the new payload
		 * took -- which cannot happen today (the new one's come from FREE segments only, and the
		 * old one's stay CKPT until here), kept so an allocator that someday reuses one cannot
		 * free the live payload. */
		if (old_seg < dev->segtab.count &&
		    dev->segtab.seg[old_seg].seg_type == CS_SEG_CKPT &&
		    !ckpt_seg_listed(segs, n_segs, old_seg)) {
			iso_err r = ckpt_retire_seg(dev, old_seg, zrc == ISO_OK);
			if (zrc == ISO_OK)
				zrc = r;
		}
	}

	free(dev->ckpt_segs);
	dev->ckpt_first_block = root.ckpt_first_block;
	dev->ckpt_blocks = root.ckpt_blocks;
	dev->ckpt_segs = segs;
	dev->ckpt_seg_count = (uint32_t)n_segs;
	/* What was written while the device was let go is owed to the next checkpoint. */
	dev->bytes_since_ckpt -= ISO_MIN(dev->bytes_since_ckpt, f->since);
	dev->ckpt_too_big = false;
	dev->ckpt_nomem = false;
	dev->ckpt_live = true;
	dev->ckpt_head_seq = root.head_seg_seq;
	dev->stats.checkpoints++;
	cs_gc_intent_retire(dev); /* what the two roots now on the device cannot name */
	if (f->trash_whole)
		dev->trash_saved_gen = f->trash_gen; /* the table as it was is durable */
	dev->trash_restored_saved = f->restored;
	/* The root carries this open's epoch, so it is durable now if it was not. */
	dev->epoch_pending = false;
	/* And no bridge (plan 3b-4-z6a): replay from it starts past them all. Once the other slot
	 * holds none either, the superblock's bridge bit goes. The slot is the one this flight's root
	 * went to (root.ckpt_seq), not dev->ckpt_seq read after the lock was let go. The flight ends
	 * whatever the bit's write does: the root has landed, and a failed write has fail-stopped
	 * the device (cs_bridge_bit_clear), so a waiter must not be left behind ckpt_inflight. */
	dev->n_bridge = 0;
	dev->slot_bridged[root.ckpt_seq % 2 == 1 ? 0 : 1] = false;
	dev->slot_held[root.ckpt_seq % 2 == 1 ? 0 : 1] = root.held_zones != 0;
	iso_err brc = cs_bridge_bit_clear(dev);
	if (brc == ISO_OK)
		brc = cs_held_bit_clear(dev);
	flight_end(dev, f, false);
	if (brc != ISO_OK)
		return brc;

	LOG_DEBUG("chunkstore checkpoint %llu: %llu index entries in %llu blocks, head segment "
		  "%llu block %llu",
		  (unsigned long long)root.ckpt_seq, (unsigned long long)root.n_index_entries,
		  (unsigned long long)root.ckpt_blocks, (unsigned long long)root.head_seg_no,
		  (unsigned long long)root.head_next_block);
	return ISO_OK;
}


iso_err cs_ckpt_write_epoch(cs_device *dev)
{
	if (dev->read_only || dev->failed)
		return dev->failed ? dev->fail_reason : ISO_ERR_PERM;
	const uint32_t bs = dev->geom.block_size;

	/* The loaded root again -- its payload, its head and the floor there -- so replay from it
	 * walks what it walked, with the new epoch the next open counts from. Into the slot the live
	 * root is not in, as every root goes: a torn write leaves the live one. The payload is still
	 * the live checkpoint's and is freed by the next checkpoint once its own root is down. */
	cs_ckpt_root root = dev->root_loaded;
	root.ckpt_seq = dev->ckpt_seq + 1;
	root.created_ns = iso_realtime_ns();
	root.epoch = dev->epoch;
	/* The scrub clock this open set when the loaded root held none (plan 28-ck3 b): this root is
	 * the first the open makes durable, and a crash before the next checkpoint would otherwise
	 * leave 0 there, so the next open would start the clock again -- every crash a reset. */
	root.scrub_since_ns = dev->scrub_since_ns;
	/* The bridges as they stand now, the loaded ones and any this open added (plan 3b-4-z6a),
	 * and the incarnation count past the fresh head a bridge leads into, as replay that follows
	 * it raises it too. */
	root.n_bridge = dev->n_bridge;
	memcpy(root.bridge, dev->bridge, sizeof root.bridge);
	root.next_seg_seq = ISO_MAX(root.next_seg_seq, dev->next_seg_seq);
	cs_ckpt_root_seal(&root);
	uint64_t slot = (root.ckpt_seq % 2 == 1) ? dev->sb.ckpt_root_a_block
						 : dev->sb.ckpt_root_b_block;

	iso_err rc = cs_iobuf_reserve(dev, bs);
	if (rc != ISO_OK)
		return rc;
	memset(dev->iobuf, 0, bs);
	memcpy(dev->iobuf, &root, sizeof root);
	rc = cs_io_write(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, slot));
	bool refused = rc != ISO_OK &&
		       cs_host_refused(dev, rc, slot, 0, "writing the root that holds an open's epoch");
	if (rc == ISO_OK)
		rc = cs_io_flush(dev->io);
	if (rc != ISO_OK) {
		if (!refused)
			cs_fail(dev, rc, "writing the root that holds an open's record epoch");
		return rc;
	}
	dev->ckpt_seq = root.ckpt_seq;
	dev->slot_bridged[root.ckpt_seq % 2 == 1 ? 0 : 1] = root.n_bridge > 0;
	/* This root names all that the one before it named, so an intent counts from it, not past
	 * it (#1306): both slots can name a victim now. */
	for (uint32_t i = 0; i < dev->gci_n; i++)
		dev->gci_root[i] = root.ckpt_seq;
	dev->slot_held[root.ckpt_seq % 2 == 1 ? 0 : 1] = root.held_zones != 0;
	return ISO_OK;
}

iso_err cs_ckpt_invalidate(cs_device *dev)
{
	return cs_ckpt_invalidate_for(dev, "no checkpoint could be written before collecting a "
					   "segment written since the last one");
}

iso_err cs_ckpt_invalidate_for(cs_device *dev, const char *why)
{
	iso_err rc = cs_ckpt_unroot_write(dev);
	if (rc != ISO_OK)
		return rc;
	rc = cs_ckpt_unroot_live(dev, cs_io_flush(dev->io));
	if (rc != ISO_OK)
		return rc;
	return cs_ckpt_unroot_land(dev, cs_io_flush(dev->io), why);
}

/* The root slot checkpoint `seq` lives in: root A when `seq` is odd (the format's is 1), as
 * cs_ckpt_write and cs_ckpt_write_epoch alternate them. */
static uint64_t root_slot_of(const cs_device *dev, uint64_t seq)
{
	return seq % 2 == 1 ? dev->sb.ckpt_root_a_block : dev->sb.ckpt_root_b_block;
}

static uint64_t root_slot_other(const cs_device *dev, uint64_t block)
{
	return block == dev->sb.ckpt_root_a_block ? dev->sb.ckpt_root_b_block
						  : dev->sb.ckpt_root_a_block;
}

/*
 * zero_root
 *		Write the root slot at `block` as the format left it, every byte zero.
 *
 * Not flushed: the caller orders it against the other slot's with a flush. A failed write
 * fail-stops the device unless the filesystem refused it for room (#206), which cs_host_refused
 * counts; either way the error is returned and the slot may hold the old root or the zeros.
 */
static iso_err zero_root(cs_device *dev, uint64_t block, const char *what)
{
	const uint32_t bs = dev->geom.block_size;
	iso_err rc = cs_iobuf_reserve(dev, bs);
	if (rc != ISO_OK)
		return rc;
	memset(dev->iobuf, 0, bs);
	rc = cs_io_write(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, block));
	if (rc != ISO_OK && !cs_host_refused(dev, rc, block, 0, what))
		cs_fail(dev, rc, what);
	return rc;
}

/* The unroot is over, landed or not: a checkpoint waiting on it may go. */
static void unroot_end(cs_device *dev)
{
	dev->ckpt_inflight = false;
	pthread_cond_broadcast(&dev->ckpt_cv);
}

/*
 * cs_ckpt_unroot_write
 *		The first write of taking the device off replay: the open's epoch made durable, then
 *		the stale root -- the one the live root replaced -- written zero.
 *
 * NOTE: the two roots go down in two writes with a flush between them (#423), the stale root's
 * first. The collector has freed segments in the stale root's walk since it stopped being live,
 * and its payload's segments were given back when the live root landed; if those have not been
 * written since, its crc still holds, and an open that found it alone would replay a broken walk
 * and lose every record past the first freed segment. An order between two writes holds against a
 * write that fails, not against a power cut, which can keep the second and lose the first; only a
 * flush between them makes a cut leave the live root standing (the stale one zero or not) or
 * both zero, never the stale one alone.
 *
 * Sets `ckpt_inflight` on success, so that no root goes down until cs_ckpt_unroot_land: one
 * landing in a gap would be cleared by nothing, and the land gives back the payload the device
 * stands on. The caller flushes and hands the result to cs_ckpt_unroot_live. On a failed write
 * nothing is in flight and the device stays on replay, fail-stopped unless the filesystem refused
 * the write for room. The device lock must be held.
 */
iso_err cs_ckpt_unroot_write(cs_device *dev)
{
	/* The open's epoch first (17i-6b-iii): the root that would make it durable copies the
	 * loaded one, which must never be written again once the roots are gone -- the collector
	 * frees segments in its walk. */
	iso_err rc = cs_epoch_ready(dev);
	if (rc != ISO_OK)
		return rc;
	/* And a record of that epoch in the log before the roots go, so the scan that follows does
	 * not walk a segment a crash left past where this open's replay ended (plan 3b-9, #1132).
	 * The flush after the stale root's zero covers it before the live root goes, so no cut
	 * leaves the device off replay without it. With no room for it (a collection holding the
	 * last block) the unroot goes on without. XXX: the scan may then walk such a segment, as
	 * in plan 3b-9's last row (both roots rot): its records were never acknowledged, but a
	 * delete among them can hide an acknowledged older chunk that replay kept, which only
	 * the cluster's reconcile brings back. No test reaches this arm (a full device at an
	 * unroot of an open that wrote nothing). */
	rc = cs_log_mark_epoch(dev);
	if (rc != ISO_OK && rc != ISO_ERR_FULL)
		return rc;
	rc = zero_root(dev, root_slot_other(dev, root_slot_of(dev, dev->ckpt_seq)),
		       "clearing the stale checkpoint root");
	if (rc == ISO_OK)
		dev->ckpt_inflight = true;
	return rc;
}

/*
 * cs_ckpt_unroot_live
 *		The second write of taking the device off replay: the live root written zero, once the
 *		flush after the stale root's (`frc` its result) has made that one durable.
 *
 * A failed flush fail-stops the device: either root may still stand, and nothing is given back.
 * A device made read-only in the stale root's gap writes nothing more -- the collector's rule
 * (gc_checkpoint) -- so the live root is not written: ISO_ERR_PERM, the flight ended, the device
 * still on replay over the live root and its payload, which a later open replays as before (the
 * stale root's zero is durable and harmless). A device another thread fail-stopped in the gap
 * writes nothing more either: its fail reason is returned, the flight ended. A failed write
 * leaves the live root standing over the payload it names -- still the device's, and still
 * replayable -- fail-stopped unless the filesystem refused the write for room. Either
 * failure ends the flight (`ckpt_inflight` cleared, waiters woken). On success the caller flushes
 * and hands the result to cs_ckpt_unroot_land. The device lock must be held; it may have been let
 * go since cs_ckpt_unroot_write, during which `ckpt_inflight` kept every root from going down, so
 * `ckpt_seq` still names the live slot.
 */
iso_err cs_ckpt_unroot_live(cs_device *dev, iso_err frc)
{
	if (frc != ISO_OK) {
		unroot_end(dev);
		cs_fail(dev, frc, "flushing the cleared stale checkpoint root");
		return frc;
	}
	if (dev->failed) {
		unroot_end(dev);
		return dev->fail_reason;
	}
	if (dev->read_only) {
		unroot_end(dev);
		return ISO_ERR_PERM;
	}
	iso_err rc = zero_root(dev, root_slot_of(dev, dev->ckpt_seq),
			       "clearing the live checkpoint root");
	if (rc != ISO_OK)
		unroot_end(dev);
	return rc;
}

/*
 * cs_ckpt_unroot_land
 *		The end of taking the device off replay: the flush after the live root's zero (`frc` its
 *		result) has made both roots zero, so the payload no root names is given back.
 *
 * Ends the flight first whatever `frc` says (`ckpt_inflight` cleared, waiters woken), so a root
 * may go down again. A failed flush fail-stops the device and returns `frc`: either root, or
 * both, may still stand, so `ckpt_live` stays set and the payload's segments stay the device's.
 * On success `ckpt_live` is cleared, the payload's CS_SEG_CKPT segments are marked free in the
 * segment table and forgotten, the INFO line names `why`, and ISO_OK is returned: an open before
 * the next checkpoint scans every segment. A device made read-only or fail-stopped since the live
 * root's write lands all the same, for both zeros are on the platter. The device lock must be
 * held.
 */
iso_err cs_ckpt_unroot_land(cs_device *dev, iso_err frc, const char *why)
{
	unroot_end(dev);
	/* A failed flush may have left either root, or both: the device writes nothing more, and
	 * nothing it stands on is given back. */
	if (frc != ISO_OK) {
		cs_fail(dev, frc, "flushing a cleared checkpoint root");
		return frc;
	}
	/* Both roots are zero on the platter, made read-only meanwhile or not: the next open scans. */
	dev->ckpt_live = false;
	/* No root names the payload now, so its segments are the device's again -- on a small
	 * device, one of the few it has. The next checkpoint then replaces none. */
	if (dev->ckpt_seg_count > 0) {
		iso_err zrc = ISO_OK;
		for (uint32_t i = 0; i < dev->ckpt_seg_count; i++)
			if (dev->ckpt_segs[i] < dev->segtab.count &&
			    dev->segtab.seg[dev->ckpt_segs[i]].seg_type == CS_SEG_CKPT) {
				iso_err r = ckpt_retire_seg(dev, dev->ckpt_segs[i], zrc == ISO_OK);
				if (zrc == ISO_OK)
					zrc = r;
			}
		free(dev->ckpt_segs);
		dev->ckpt_segs = NULL;
		dev->ckpt_seg_count = 0;
		dev->ckpt_first_block = 0;
		dev->ckpt_blocks = 0;
	}
	char uuid[ISO_UUID_STR_LEN];
	LOG_INFO("chunkstore %s: %s, so the device is off replay until the next checkpoint: an open "
		 "before then scans every segment",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), why);
	return ISO_OK;
}

/*
 * cs_ckpt_clear_unloaded
 *		Zero both checkpoint roots after an open whose newest root's payload failed and which
 *		scanned instead (#553): the slot not holding that root first, a flush, then that root's
 *		slot, a flush.
 *
 * Neither root is one the device stands on: the scan replaced them, and the collector keeps no
 * walk of theirs clear. Left on the platter, the older one -- its payload given back when the
 * newer landed, its walk broken by every collection since -- outranked the first checkpoint after
 * the scan, and the newer one could load once its payload read again. The order is the unroot's
 * (#423): a power cut between the flushes leaves the newer root, whose payload failed and fails
 * again, or nothing; never the older one alone. After a root slot that could not be read
 * (#593), the readable root goes first, for the unreadable slot may hold the newer root:
 * a cut between leaves only that slot, which the next open cannot read either and scans past.
 * XXX: should it read again there and hold the stale root -- a read error that heals and a cut
 * in this one window -- that root loads. The other order loses on a cut alone whenever the
 * readable root is the stale one.
 *
 * Called by cs_open after cs_rebuild, before anything is written or freed, on a writable open
 * only (a read-only one writes nothing, so no collection breaks a walk). ISO_OK at once when the
 * load fell back on nothing. Any failure -- a write refused for room included, since a device
 * that wrote on would stand on roots it cannot clear -- fail-stops the device, which then serves
 * reads; the slot that failed may hold either. The device lock is not needed: the device is not
 * yet shared.
 */
iso_err cs_ckpt_clear_unloaded(cs_device *dev)
{
	if (!dev->roots_unloaded || dev->read_only)
		return ISO_OK;
	uint64_t slots[2] = { root_slot_other(dev, dev->roots_unloaded), dev->roots_unloaded };
	static const char *const what[2] = {
		"clearing the older checkpoint root after a full scan replaced its checkpoint",
		"clearing the checkpoint root whose payload or block failed after a full scan "
		"replaced it",
	};
	for (unsigned i = 0; i < 2; i++) {
		const char *at = what[i];
		iso_err rc = zero_root(dev, slots[i], at);
		if (rc == ISO_OK) {
			at = "flushing a cleared checkpoint root after a full scan";
			rc = cs_io_flush(dev->io);
		}
		if (rc != ISO_OK) {
			/* A write refused for room too: zero_root counted it but left the device
			 * writing. */
			cs_fail(dev, rc, at);
			return rc;
		}
	}
	dev->roots_unloaded = 0;
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: cleared both checkpoint roots, which the full scan replaced, so "
		 "that neither can be replayed over segments collected from now on; the next "
		 "checkpoint puts the device back on replay",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid));
	return ISO_OK;
}

/* ------------------------------------------------------------------ loading */

/* `blank`: the slot read back as the format left it, every byte zero -- never written since, as
 * opposed to a root that does not validate or a block that could not be read. `unread`: the block
 * could not be read at all, so what it holds is unknown -- the newer root among them. */
static iso_err read_root(cs_device *dev, uint64_t block, cs_ckpt_root *out, bool *blank,
			 bool *unread)
{
	*blank = false;
	*unread = true;
	iso_err rc = cs_iobuf_reserve(dev, dev->geom.block_size);
	if (rc != ISO_OK)
		return rc;
	rc = cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
			cs_geom_block_off(&dev->geom, block));
	if (rc != ISO_OK)
		return rc;
	*unread = false;
	memcpy(out, dev->iobuf, sizeof *out);
	*blank = true;
	for (uint32_t i = 0; i < dev->geom.block_size && *blank; i++)
		*blank = dev->iobuf[i] == 0;
	return cs_validate_ckpt_root(out, &dev->geom);
}

/* Read a root's payload into `buf` (`ckpt_blocks` blocks) and its segments into `*segs_out`, in
 * payload order. One segment's is one run from `ckpt_first_block`, as it always was. A longer one
 * is a run in each segment its list names, the list at the head of the first: read first, and every
 * entry checked before a block is read on its word -- in range, named once, the first the segment
 * the root names. A list that fails that sets `*listed` false; the crc, checked by the caller once
 * every run is in, settles the rest. */
static iso_err ckpt_read_payload(cs_device *dev, const cs_ckpt_root *root, uint8_t *buf,
				 uint64_t **segs_out, bool *listed)
{
	const cs_geom *g = &dev->geom;
	const uint32_t bs = g->block_size;
	uint64_t n = root->ckpt_seg_count;
	uint64_t seg_blocks = g->segment_blocks - 1;
	uint64_t first;
	*listed = true;
	if (n == 0 || root->ckpt_blocks == 0)
		return cs_io_read(dev->io, buf, (size_t)root->ckpt_blocks * bs,
				  cs_geom_block_off(g, root->ckpt_first_block));
	if (!cs_geom_seg_of_block(g, root->ckpt_first_block, &first)) {
		*listed = false;
		return ISO_OK;
	}
	uint64_t *segs = iso_xcalloc((size_t)n, sizeof *segs);
	*segs_out = segs;
	segs[0] = first;
	uint64_t take = ISO_MIN(root->ckpt_blocks, n == 1 ? root->ckpt_blocks : seg_blocks);
	iso_err rc = cs_io_read(dev->io, buf, (size_t)take * bs,
				cs_geom_block_off(g, root->ckpt_first_block));
	if (rc != ISO_OK || n == 1)
		return rc;

	memcpy(segs, buf, (size_t)n * sizeof *segs);
	uint8_t *seen = iso_xcalloc((size_t)ISO_DIV_UP(dev->segtab.count, 8), 1);
	for (uint64_t i = 0; i < n && *listed; i++) {
		uint64_t s = segs[i];
		if (s >= dev->segtab.count || (seen[s / 8] & (1u << (s % 8))) || (i == 0 && s != first))
			*listed = false;
		else
			seen[s / 8] |= (uint8_t)(1u << (s % 8));
	}
	free(seen);
	for (uint64_t i = 1; i < n && *listed && rc == ISO_OK; i++) {
		uint64_t before = i * seg_blocks;
		if (before >= root->ckpt_blocks) { /* the validator's bound; never on its word alone */
			*listed = false;
			break;
		}
		take = ISO_MIN(root->ckpt_blocks - before, seg_blocks);
		rc = cs_io_read(dev->io, buf + (size_t)before * bs, (size_t)take * bs,
				cs_geom_block_off(g, cs_geom_seg_first_block(g, segs[i]) + 1));
	}
	return rc;
}

/* A loaded map, held against the drive it is on now (plan 28x), before replay adds what this open
 * meets. One learned on another drive -- a store copied block for block onto this one -- says
 * nothing about this platter: a writable open starts this drive's own, and says so; a read-only
 * one keeps it, for the export to refuse. Only on proof: a drive that cannot say who it is (no
 * wwn or serial now, where the map has them) keeps its map, and the export refuses it unforced. */
static void defects_adopt(cs_device *dev)
{
	char why[256] = "", uuid[ISO_UUID_STR_LEN];
	if (!cs_identity_same(&dev->defects_learned, &dev->ident, why, sizeof why)) {
		if (dev->read_only)
			return;
		LOG_WARN("opened device %s: its defect map of %u extents belongs to another drive (%s); "
			 "it is set aside and this drive's defects are observed from now",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), dev->defects.n, why);
		/* The loaded map owns its extent array; init only zeroes the struct, so the array
		 * is freed first or the set-aside leaks it (the debug unit suite, run on one test,
		 * reports it). */
		cs_defect_map_free(&dev->defects);
		cs_defect_map_init(&dev->defects,
				   dev->ident.physical ? dev->ident.physical : dev->geom.block_size,
				   dev->ident.size);
		dev->defects_learned = dev->ident;
		dev->defects_dirty = true;
		return;
	}
	if (!cs_identity_confirms(&dev->defects_learned, &dev->ident, why, sizeof why))
		LOG_WARN("opened device %s: its defect map of %u extents is kept, but this device "
			 "cannot be shown to be the drive it was learned on (%s); an export refuses it "
			 "unless forced",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), dev->defects.n, why);
	/* A file can grow; what lies past its size at the last checkpoint is still on the map's
	 * device. */
	if (!dev->ident.block_device && dev->ident.size > dev->defects.dev_bytes)
		dev->defects.dev_bytes = dev->ident.size;
}

iso_err cs_ckpt_load(cs_device *dev, char *err, size_t errsize)
{
	cs_ckpt_root a, b;
	bool blank_a, blank_b, unread_a, unread_b;
	bool have_a = read_root(dev, dev->sb.ckpt_root_a_block, &a, &blank_a, &unread_a) == ISO_OK;
	bool have_b = read_root(dev, dev->sb.ckpt_root_b_block, &b, &blank_b, &unread_b) == ISO_OK;

	/* Which slots hold a bridge (plan 3b-4-z6a), whatever this open goes on to load: the
	 * superblock's bridge bit may be cleared only once neither does. An unreadable slot holds
	 * none an older build could follow. */
	dev->slot_bridged[0] = have_a && a.n_bridge > 0;
	dev->slot_bridged[1] = have_b && b.n_bridge > 0;
	dev->slot_held[0] = have_a && a.held_zones != 0;
	dev->slot_held[1] = have_b && b.held_zones != 0;

	const cs_ckpt_root *root = NULL;
	if (have_a && have_b)
		root = (a.ckpt_seq >= b.ckpt_seq) ? &a : &b;
	else if (have_a)
		root = &a;
	else if (have_b)
		root = &b;

	if (!root) {
		/* Not an error yet: a freshly formatted device has neither. The caller decides
		 * whether to rebuild. A slot that could not be read may read again at a later open
		 * and hold a root that outranks the scan's first checkpoint (#553, #593), so
		 * both slots are cleared before the open writes; the unreadable one last (A when
		 * both are), though with no root readable here the order guards nothing.
		 * XXX: the epoch an unreadable slot holds is unknown, so no floor is carried past it
		 * (#227): the scan counts only the records it meets. */
		if (unread_a || unread_b)
			dev->roots_unloaded = unread_a ? dev->sb.ckpt_root_a_block
						       : dev->sb.ckpt_root_b_block;
		return ISO_ERR_NOTFOUND;
	}

	/* The other slot holds no root, yet was written since the format (review of 17i-6b-iv,
	 * #227): the root lost there may be the newer one, which the open after this root wrote to
	 * make its epoch durable -- each open writes it into the slot the root it loaded is not in.
	 * When nothing that open wrote is in replay's reach (its first write rolled the head and the
	 * segment-close was lost, so all of it lies in a segment stranded whole), its epoch was in
	 * that root alone, and counting from this one would give the open after it the same epoch:
	 * two opens' records that no order can tell apart, and #223's floor and #226's order both
	 * stand on there being none. So the count starts past the epoch the lost root can have held,
	 * one past this one's. A blank slot (the format's zeros) lost nothing; an unreadable one is
	 * not loaded past at all (below). */
	bool lost = root == &a ? !have_b && !blank_b : !have_a && !blank_a;

	/*
	 * The other slot could not be read (#593): it may hold the live root, flushed and then
	 * gone bad, and this one the stale root -- whose payload was given back when the live one
	 * landed and whose walk the collector has since freed segments in, so replaying it loses
	 * every chunk moved out of them (#423's loss, reached by a read error instead of a cut). A
	 * root that does not validate is a torn write of the newer root, which the collector never
	 * acted on, and is loaded past as above; one that cannot be read may be either, so the open
	 * takes the full scan, which needs no root. Both roots are cleared before the open writes,
	 * the readable one first, as after a payload fallback (cs_ckpt_clear_unloaded, #553): the
	 * unreadable slot may read again at a later open.
	 *
	 * XXX: a live root that rots in place yet still reads -- its crc fails -- is taken for a torn
	 * write and the stale root loads. A torn root on a disk that answers a torn sector with a
	 * medium error (the common case) takes the scan here instead.
	 */
	if (root == &a ? unread_b : unread_a) {
		uint64_t bad = root == &a ? dev->sb.ckpt_root_b_block : dev->sb.ckpt_root_a_block;
		dev->roots_unloaded = bad;
		/* The count past the slot that would not read (#227) holds here too: the scan that
		 * follows resets epoch_max and may meet no record of the open whose root is there. */
		dev->epoch_floor = root->epoch < UINT32_MAX ? root->epoch + 1 : root->epoch;
		LOG_WARN("chunkstore: checkpoint root %c could not be read; checkpoint %llu in the other "
			 "slot may be the stale one, so the open falls back to a full scan",
			 bad == dev->sb.ckpt_root_a_block ? 'A' : 'B',
			 (unsigned long long)root->ckpt_seq);
		if (err)
			snprintf(err, errsize, "checkpoint root %c unreadable",
				 bad == dev->sb.ckpt_root_a_block ? 'A' : 'B');
		return ISO_ERR_NOTFOUND;
	}

	/* Load the payload. Every entry is validated before it goes into the index, because a
	 * checkpoint is as untrusted as the log it summarises -- an out-of-range block here would
	 * be followed by a later read (plan section 0b). */
	const uint32_t bs = dev->geom.block_size;
	size_t all = (size_t)root->ckpt_blocks * bs;
	uint8_t *buf = iso_aligned_alloc(bs, all ? all : bs);
	uint64_t *segs = NULL;
	bool listed = true;
	iso_err rc = ckpt_read_payload(dev, root, buf, &segs, &listed);
	uint64_t n_segs = segs ? root->ckpt_seg_count : 0;
	/* NOTE: on either fallback below both root headers stay valid on the platter, the newer
	 * naming the payload that failed and the older one a payload given back when the newer
	 * landed -- and after the scan nothing protects either one's walk from the collector
	 * (ckpt_live is false). The open clears both before it writes (cs_ckpt_clear_unloaded,
	 * #553): left, the older outranked the scan's first checkpoint (ckpt_seq restarted at 0)
	 * and the next open replayed its broken walk, and a payload unreadable only for the moment
	 * would load at a later open over a walk the collector had freed segments in. */
	if (rc != ISO_OK) {
		iso_aligned_free(buf);
		free(segs);
		dev->roots_unloaded = root == &a ? dev->sb.ckpt_root_a_block : dev->sb.ckpt_root_b_block;
		if (err)
			snprintf(err, errsize, "checkpoint payload unreadable: %s", iso_strerr(rc));
		return ISO_ERR_NOTFOUND; /* fall back to a rebuild */
	}

	if (!listed || iso_crc32c(0, buf, all) != root->ckpt_crc) {
		iso_aligned_free(buf);
		free(segs);
		dev->roots_unloaded = root == &a ? dev->sb.ckpt_root_a_block : dev->sb.ckpt_root_b_block;
		LOG_WARN("chunkstore: checkpoint %llu payload %s; falling back to a full scan",
			 (unsigned long long)root->ckpt_seq,
			 listed ? "fails its checksum" : "lists segments it cannot hold");
		return ISO_ERR_NOTFOUND;
	}

	/* The payload proper starts after its list. */
	size_t list_bytes = (size_t)cs_ckpt_list_blocks(n_segs, bs) * bs;
	uint8_t *payload = buf + list_bytes;
	size_t bytes = all - list_bytes;
	size_t off = 0;
	uint64_t rejected = 0;

	for (uint64_t s = 0; s < root->n_segments && s < dev->segtab.count; s++) {
		cs_segtab_entry e;
		memcpy(&e, payload + off, sizeof e);
		off += sizeof e;

		if (cs_validate_segtab_entry(&e, &dev->geom, s) != ISO_OK) {
			rejected++;
			continue;
		}
		bool free_seg = e.seg_type == CS_SEG_FREE;
		cs_segtab_set_type(&dev->segtab, s, (cs_seg_type)e.seg_type,
				   free_seg ? 0 : e.seg_seq);
		if (free_seg)
			cs_segtab_load_free(&dev->segtab, s, e.seg_seq, e.held != 0);
		cs_segtab_set_used(&dev->segtab, s, e.used_blocks);
		cs_segtab_add_live_bulk(&dev->segtab, s, e.live_bytes, 0, 0);
	}

	/* Size the table for the entries before putting them (plan 2x-ix1 b2): one allocation where
	 * a table that starts at 64 slots doubles 26 times on the way to 82 M entries, moving every
	 * entry about once more. The root's count is as untrusted as the rest, but it is bounded
	 * already: cs_validate_ckpt_root refused a root whose entries, segment table, quarantine and
	 * list do not fit the payload it points at, which this read. The reserve stops at the
	 * index's memory cap, and one that fails leaves the puts to grow the table as before. */
	uint64_t index_started_ns = iso_now_ns();
	(void)cs_index_reserve(&dev->index, (size_t)root->n_index_entries);

	/* The layout is the superblock's word, never the root's (plan #422-b). */
	const size_t entry_bytes = (size_t)cs_geom_index_entry_bytes(&dev->geom);
	for (uint64_t i = 0; i < root->n_index_entries; i++) {
		if (off + entry_bytes > bytes)
			break;
		cs_index_item e;
		if (dev->geom.index64) {
			cs_index_entry64 w;
			memcpy(&w, payload + off, sizeof w);
			e = (cs_index_item){ .id_hi = w.id_hi, .id_lo = w.id_lo, .blk = w.blk,
					     .len = w.len };
		} else {
			cs_index_entry n;
			memcpy(&n, payload + off, sizeof n);
			e = (cs_index_item){ .id_hi = n.id_hi, .id_lo = n.id_lo, .blk = n.blk,
					     .len = n.len };
		}
		off += entry_bytes;

		if (cs_validate_index_entry(&e, &dev->geom) != ISO_OK) {
			rejected++;
			continue;
		}
		cs_chunk_id id;
		cs_id_from_parts(&id, e.id_hi, e.id_lo);
		cs_index_put(&dev->index, &id, e.blk, e.len);
		/* The table carries each segment's live bytes, not the blocks and records they are
		 * (#340): those are counted here, a record at a time, as a put counts them. */
		uint64_t seg;
		if (cs_geom_seg_of_block(&dev->geom, e.blk, &seg))
			cs_segtab_add_live_bulk(&dev->segtab, seg, 0,
						cs_rec_blocks(e.len, dev->geom.block_size), 1);
	}

	dev->open_load_index_ns = iso_now_ns() - index_started_ns;
	dev->open_load_entries = cs_index_count(&dev->index);

	/* The retired regions, which must be loaded before the allocator runs: a device that came up
	 * having forgotten them would place chunks straight back onto the weak media. */
	cs_quarantine_clear(dev);
	for (uint64_t i = 0; i < root->n_quarantine; i++) {
		if (off + sizeof(cs_quarantine_entry) > bytes)
			break;
		cs_quarantine_entry e;
		memcpy(&e, payload + off, sizeof e);
		off += sizeof e;
		cs_quarantine_load(dev, &e);
	}

	/* The trash (plan 28z-v), checked against the index once replay has run (cs_trash_prune). */
	cs_trash_clear(dev);
	const size_t trash_bytes = (size_t)cs_geom_trash_entry_bytes(&dev->geom);
	for (uint64_t i = 0; i < root->n_trash; i++) {
		if (off + trash_bytes > bytes)
			break;
		cs_trash_entry64 e;
		if (dev->geom.index64) {
			memcpy(&e, payload + off, sizeof e);
		} else {
			cs_trash_entry n;
			memcpy(&n, payload + off, sizeof n);
			e = (cs_trash_entry64){ .id_hi = n.id_hi, .id_lo = n.id_lo, .blk = n.blk,
						.len = n.len, .expires_ns = n.expires_ns,
						.trashed_ns = n.trashed_ns };
		}
		off += trash_bytes;
		cs_trash_load(dev, &e);
	}
	/* The restore mark: it holds the expiry across a restart (cs_trash_prune clears it if the
	 * table it held comes out empty). */
	dev->stats.trash_restored = dev->n_trash ? root->trash_restored : 0;

	/* The defect map (plan 28x). Rendered into dm tables later, so it is checked before it is
	 * believed, and a map that does not check is dropped -- the device still opens, and the map
	 * is observed again. */
	cs_defect_map_clear(&dev->defects);
	dev->defects_learned = dev->ident;
	if (root->n_defects) {
		char why[256] = "";
		iso_err drc = ISO_ERR_CORRUPT;
		uint64_t need = sizeof(cs_defect_head) + (uint64_t)root->n_defects * sizeof(cs_defect_entry);
		if (root->n_defects > CS_MAX_DEFECTS)
			snprintf(why, sizeof why, "the root counts %u extents, more than %u",
				 root->n_defects, CS_MAX_DEFECTS);
		else if (off > bytes || bytes - off < need)
			snprintf(why, sizeof why, "the payload ends before its %u extents", root->n_defects);
		else {
			cs_defect_head dh;
			memcpy(&dh, payload + off, sizeof dh);
			cs_defect_entry *de = iso_xcalloc(root->n_defects, sizeof *de);
			memcpy(de, payload + off + sizeof dh, (size_t)root->n_defects * sizeof *de);
			drc = cs_defect_load(&dev->defects, &dh, de, root->n_defects, why, sizeof why);
			free(de);
			if (drc == ISO_OK) {
				cs_identity_from_head(&dh, &dev->defects_learned);
				defects_adopt(dev);
			}
		}
		if (drc != ISO_OK) {
			char uuid[ISO_UUID_STR_LEN];
			LOG_WARN("chunkstore %s: the checkpoint's defect map is dropped (%s); the device "
				 "opens without it and observes its defects again",
				 iso_uuid_format(uuid, &dev->geom.dev_uuid), why);
			cs_defect_map_clear(&dev->defects);
			dev->defects.sector = dev->ident.physical ? dev->ident.physical
								  : dev->geom.block_size;
			dev->defects.dev_bytes = dev->ident.size;
		}
	}

	iso_aligned_free(buf);

	/* The payload's own segments (#222, plan 26t). The segment table in the payload was taken
	 * before they were allocated, so it calls them free -- and calls the previous checkpoint's
	 * segments CKPT, though this root's write gave them back as soon as it was down. Left as
	 * loaded, the live payload's segment could be handed to the log, and the next checkpoint,
	 * giving back what it took for the old payload's segment, would free one holding live chunks;
	 * and the previous payload's segment was never given back at all. */
	for (uint64_t s = 0; s < dev->segtab.count; s++)
		if (dev->segtab.seg[s].seg_type == CS_SEG_CKPT)
			cs_segtab_free_seg(&dev->segtab, s);
	for (uint64_t i = 0; i < n_segs; i++) {
		uint64_t s = segs[i];
		/* Its incarnation from its header, which the write stamped; the blocks it holds, the
		 * header's and the payload's, as the write recorded them. */
		uint64_t seq = 0, first = cs_geom_seg_first_block(&dev->geom, s);
		if (cs_iobuf_reserve(dev, bs) == ISO_OK &&
		    cs_io_read(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, first)) == ISO_OK) {
			cs_seg_header sh;
			memcpy(&sh, dev->iobuf, sizeof sh);
			if (cs_validate_seg_header(&sh, &dev->geom, s) == ISO_OK &&
			    sh.seg_type == CS_SEG_CKPT)
				seq = sh.seg_seq;
		}
		uint64_t before = i * (dev->geom.segment_blocks - 1);
		uint64_t held = root->ckpt_blocks > before ? root->ckpt_blocks - before : 0;
		held = ISO_MIN(held, dev->geom.segment_blocks - 1);
		cs_segtab_set_type(&dev->segtab, s, CS_SEG_CKPT, seq);
		cs_segtab_set_used(&dev->segtab, s, (uint32_t)(held + 1));
	}

	if (rejected)
		LOG_WARN("chunkstore: discarded %llu corrupt entries from checkpoint %llu; the log "
			 "replay that follows will restore anything still recorded there",
			 (unsigned long long)rejected, (unsigned long long)root->ckpt_seq);

	dev->ckpt_seq = root->ckpt_seq;
	dev->ckpt_live = true;
	dev->ckpt_head_seq = root->head_seg_seq;
	/* Replay's floor starts at the epoch of the open whose writes end at the head, and the
	 * open's own epoch is counted from the highest any open had taken (17i-6b-iii). The root is
	 * kept: the root that makes the open's epoch durable is this one again. */
	dev->walk_floor = root->head_epoch;
	dev->epoch_max = lost && root->epoch < UINT32_MAX ? root->epoch + 1 : root->epoch;
	if (lost) {
		char uuid[ISO_UUID_STR_LEN];
		bool counts = !dev->read_only && (dev->sb.feature_incompat & CS_FEAT_INCOMPAT_EPOCH);
		LOG_WARN("chunkstore %s: checkpoint root %c does not validate (a root write a crash "
			 "tore, or one that rotted); loaded checkpoint %llu from root %c%s",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), root == &a ? 'B' : 'A',
			 (unsigned long long)root->ckpt_seq, root == &a ? 'A' : 'B',
			 counts ? ", and this open's record epoch is counted past the one the lost root "
				  "can have held"
				: "");
	}
	dev->epoch_cap = root->epoch > UINT32_MAX - 2 ? UINT32_MAX : root->epoch + 2;
	dev->root_loaded = *root;
	dev->have_root_loaded = true;
	dev->n_bridge = root->n_bridge;
	memcpy(dev->bridge, root->bridge, sizeof dev->bridge);
	dev->next_wseq = root->wseq_next;
	dev->durable_wseq = root->wseq_next ? root->wseq_next - 1 : 0;
	dev->head_seg = root->head_seg_no;
	dev->head_seg_seq = root->head_seg_seq;
	dev->head_next_block = root->head_next_block;
	dev->next_seg_seq = ISO_MAX(root->next_seg_seq, root->head_seg_seq + 1);
	dev->ckpt_first_block = root->ckpt_first_block;
	dev->ckpt_blocks = root->ckpt_blocks;
	free(dev->ckpt_segs);
	dev->ckpt_segs = segs;
	dev->ckpt_seg_count = (uint32_t)n_segs;
	dev->scrub_seg = root->scrub_seg_no;
	dev->scrub_block = root->scrub_block;
	dev->scrub_pass = root->scrub_pass;
	dev->scrub_last_pass_ns = root->scrub_last_pass_ns;
	dev->scrub_since_ns = root->scrub_since_ns;

	cs_segtab_recount(&dev->segtab);

	LOG_DEBUG("chunkstore: loaded checkpoint %llu (%llu chunks), replaying from segment %llu "
		  "block %llu",
		  (unsigned long long)root->ckpt_seq,
		  (unsigned long long)cs_index_count(&dev->index),
		  (unsigned long long)dev->head_seg, (unsigned long long)dev->head_next_block);
	return ISO_OK;
}

static int wrapped_by_blk(const void *a, const void *b)
{
	const cs_index_item *x = a, *y = b;
	return (x->blk > y->blk) - (x->blk < y->blk);
}

/*
 * cs_ckpt_drop_wrapped
 *		Drop the entries a checkpoint loaded that an older build wrapped past 2^32 blocks (#422).
 *
 * For a device past CS_MAX_TOTAL_BLOCKS (cs_open has opened it read-only), between cs_ckpt_load and
 * cs_replay. The build that wrote such a device indexed a record at block B >= 2^32 as B mod 2^32,
 * and its next checkpoint saved that number, which cs_validate_index_entry cannot tell from a real
 * one: it is in range. Replay and the full scan meet records at their true 64-bit blocks and leave
 * those past the line out (apply_chunk), but replay starts after the checkpoint, so it never meets
 * the records the checkpoint's wrapped entries stand for. Left in, such an entry made cs_exists and
 * the chunk count claim a chunk the device cannot serve -- so the cluster would not rebuild it
 * elsewhere -- and its GET read whatever record lies at the wrapped block.
 *
 * Only an entry below total_blocks - 2^32 can be a wrapped one, since B is below total_blocks;
 * every other entry is left alone without a read (at 20 TB of 4 KiB blocks, those in the first 12%
 * of the drive are checked; at 32 TiB and past it, all are). Each one checked has its record's
 * header read, in block order so that a disk reads forward, and is kept only when the header is a
 * chunk record of the entry's id and length. One that is not -- a wrapped entry, or a header that
 * cannot be read or does not validate -- is dropped and counted in stats.records_past_index:
 * dropping is the side that cannot lose data, since the chunk is then rebuilt from the other shards
 * rather than believed present. The segment table's live bytes are not touched; the older build
 * credited them to the segment the record is really in, and on a read-only device nothing frees it.
 * A trash entry of the same block goes at cs_trash_prune, which runs after replay.
 *
 * Reads only: nothing is written. Runs at open, before the device is shared, so no lock is taken.
 * Returns how many entries it dropped.
 */
uint64_t cs_ckpt_drop_wrapped(cs_device *dev)
{
	const uint64_t index_blocks = CS_MAX_TOTAL_BLOCKS + 1; /* 2^32: where the old build wrapped */
	if (dev->geom.total_blocks <= index_blocks)
		return 0;
	uint64_t below = dev->geom.total_blocks - index_blocks;

	/* The suspects, sorted by block. Read in table order instead, each read is a seek on a disk:
	 * a few hundred a second, days for the millions of chunks such a drive holds. */
	size_t n = 0, cap = 0;
	cs_index_item *sus = NULL;
	cs_index_item batch[256];
	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	size_t got;
	while ((got = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < got; i++) {
			if (batch[i].blk >= below)
				continue;
			if (n == cap) {
				cap = cap ? cap * 2 : 1024;
				sus = iso_xrealloc(sus, cap * sizeof *sus);
			}
			sus[n++] = batch[i];
		}
	}
	if (n)
		qsort(sus, n, sizeof *sus, wrapped_by_blk);

	uint64_t dropped = 0;
	for (size_t i = 0; i < n; i++) {
		cs_chunk_id id;
		cs_id_from_parts(&id, sus[i].id_hi, sus[i].id_lo);
		cs_rec_header h;
		if (cs_read_rec_header(dev, sus[i].blk, &h, 0) == ISO_OK && h.rec_type == CS_REC_CHUNK &&
		    cs_chunk_id_eq(&h.id, &id) && h.payload_len == sus[i].len)
			continue;
		cs_trash_forget(dev, &id);
		cs_index_del(&dev->index, &id);
		dropped++;
	}
	free(sus);

	dev->stats.records_past_index += dropped;
	if (dropped)
		LOG_ERR("chunkstore: %llu of the %zu chunks this device's checkpoint names below block "
			"%llu do not match the record at their block: an older build indexed them past "
			"2^32 blocks. They are left out, and the cluster rebuilds them from the other "
			"shards (#422)",
			(unsigned long long)dropped, n, (unsigned long long)below);
	return dropped;
}
