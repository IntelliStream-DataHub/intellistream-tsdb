/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_gc_intent.c
 *	  The collector's intent list: what a collection under a live root may have freed, kept where
 *	  a drive that lied about a flush does not lose it with the copies (plan 3b-4-z6a, #1281).
 *
 * INTERFACE ROUTINES
 *		cs_gc_intent_load		- at open: the newest list that validates
 *		cs_gc_intent_listed		- whether a victim is in the list
 *		cs_gc_intent_write		- add a victim and write the list; the caller flushes
 *		cs_gc_intent_pin		- a listed victim's collection is starting
 *		cs_gc_intent_retire		- a root landed: drop what no root on the device can name
 *		cs_gc_intent_check		- at open: chunks a listed victim no longer holds leave the index
 *
 * NOTES
 *	  A live root's index goes on naming a victim's chunks while the collector moves them. The
 *	  moves are records past the root's head, and the free of the victim -- a zone reset, or a
 *	  zeroed header and punched blocks -- is not in the log at all. A drive that says a flush landed
 *	  when it did not can keep the free and lose those records: the head is cut back to the root's,
 *	  so the pointer agrees with the root, replay ends cleanly, and the root's index lists chunks
 *	  that are gone. The open has nothing to go by, and the leader's reconcile asks CHUNK_HAVE,
 *	  which answers from that index, so it does not name them either. (With no root the index comes
 *	  from a scan, and rootless_scan in cs_reconcile.c asks the reconcile that names them.)
 *
 *	  So every collection under a live root is recorded before it starts, somewhere the lie does
 *	  not reach by construction: not the log (the lost part) and not the root (a collector frees
 *	  many victims under one root, and a root has 44 bytes to spare), but a list in blocks 3 and 4
 *	  of the reserved area, a conventional zone on a host-managed drive, written alternately as the
 *	  roots are. A torn write leaves the list before it, and the collection whose entry tore has
 *	  not started: the entry is flushed before its first copy.
 *
 *	  Retiring. Every list written holds all that is still exposed, so the durable list is never
 *	  smaller than the one in memory, and an entry can go from memory the moment it is no longer
 *	  needed, with no write. It is needed until no root on the device can name the victim's chunks:
 *	  the root that landed after the free does not, but the slot beside it still holds the one
 *	  before, and an open falls back to that if the newest is torn or rots. So an entry leaves at
 *	  the second root after it, the rule the bridge bit follows for the same reason. The running
 *	  collection's entry stays whatever lands, since its later copies lie past that root too. An
 *	  epoch root is not such a root: it writes the live payload again under a higher seq, so it
 *	  names what the one before names, and every entry counts from it (cs_ckpt_write_epoch,
 *	  #1306).
 *
 *	  The check. An entry whose segment is still a DATA segment of that incarnation -- which is
 *	  every freed one, for replay does not act on a free record: the segment is collected again --
 *	  is asked about, and the question is per chunk, not per segment: is the record each index entry
 *	  into it names still there? Above a zone's pointer it is not. Below it the pointer proves
 *	  nothing by itself: a reset zone is EMPTY, so the allocator hands it out, and the collector's
 *	  own copies on a nearly full disk roll the head into it, past the old records, under the same
 *	  root. The table the root gave the open still says DATA at the old incarnation, for the walk
 *	  ends at the root's head, before the new header (#1305). So with the pointer above the
 *	  segment's start its header is read once per candidate: this incarnation's, and the pointer
 *	  answers for each record with no more reads; another's, and every entry into it is gone;
 *	  neither, and each record's own header says, so a segment header that rotted drops nothing.
 *	  That is the read a conventional device always takes, for a collected segment there may have
 *	  lost its header and kept its blocks, and a discard can land without the header's write. Every
 *	  read of a zone is below its pointer, so a drive that refuses reads above it (the walk's
 *	  trouble, #1330) is asked nothing it refuses. A record that is gone leaves the index as
 *	  drop_damaged has it, so
 *	  CHUNK_HAVE names it, and `log_reconcile` asks the leader to rebuild it. A read that fails is
 *	  not a loss: the entry stays, as it would for a read. An honest cut reports nothing: replay has
 *	  moved the index to the copies, or the victim is whole.
 *
 *	  The drop is not logged. The entries stay in the list until a root without those chunks lands,
 *	  so a cut before that finds and drops them again; the check is idempotent, and since it asks
 *	  only what a record on the device answers, a stale list -- an older build's, or one that
 *	  outlived its root -- costs a look and cannot make a false report.
 *
 *	  XXX The list shares the drive's cache with what it protects. A drive that loses this write
 *	  too and keeps the later reset stays silent. The write lands a whole collection before the
 *	  reset, not in the burst the last flush lied about, so this narrows the lie and does not end
 *	  it. Holding every DATA segment's used end against its zone's pointer at open would close it on
 *	  zoned drives with no I/O (z7b's readers of the zone table).
 *
 *	  XXX The reconcile is asked once per open. A cut after the drop and after the root that
 *	  retires the entry, before the leader's job ends, leaves nobody asking; rootless_scan has the
 *	  same gap.
 *
 *	  The list is written under the device lock by the collector alone (`gc_lock`), and its flush
 *	  is the collector's, with the device let go (gc_intent_ensure). The load and the check run on
 *	  the open path, before the device is handed to any loop.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_internal.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"

/* The block of `gen`'s slot. */
static uint64_t slot_block(uint64_t gen)
{
	return gen % 2 == 1 ? CS_GC_INTENT_A_BLOCK : CS_GC_INTENT_B_BLOCK;
}

/*
 * read_slot
 *		Read one slot into `out`. True when it holds a list of this device.
 *
 * Sets `*read_failed` on a read that failed; a slot of zeroes or of anything else that does not
 * validate is only not a list: the two blocks are unwritten on a device that never collected, and
 * hold the list of a format before this one on a device formatted over.
 */
static bool read_slot(cs_device *dev, uint64_t block, cs_gc_intent *out, bool *read_failed)
{
	if (cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK)
		return false;
	uint64_t off = cs_geom_block_off(&dev->geom, block);
	iso_err rc = cs_io_read(dev->io, dev->iobuf, dev->geom.block_size, off);
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, rc, "reading the collector's intent list", off,
				   dev->geom.block_size, 0);
		*read_failed = true;
		return false;
	}
	memcpy(out, dev->iobuf, sizeof *out);
	return cs_magic_eq(out->magic, CS_GC_INTENT_MAGIC, 8) &&
	       out->crc32c == iso_crc32c_hdr(out, sizeof *out) &&
	       memcmp(&out->dev_uuid, &dev->geom.dev_uuid, sizeof out->dev_uuid) == 0 &&
	       out->n <= CS_GC_INTENT_MAX;
}

/*
 * cs_gc_intent_load
 *		Take the newest list that validates into `gci`, and its generation into `gci_gen`.
 *
 * Every open does this, a read-only one and one that skips replay too: a writer that started the
 * generations again could lose to a stale list in the other slot. An open with no root keeps no
 * entries (rootless_scan covers it) but keeps the generation. A slot that cannot be read leaves
 * the question open, and the open asks for a reconcile. Open path; no lock.
 */
void cs_gc_intent_load(cs_device *dev)
{
	cs_gc_intent *lists = iso_xmalloc(2 * sizeof *lists);
	bool read_failed = false;
	bool have_a = read_slot(dev, CS_GC_INTENT_A_BLOCK, &lists[0], &read_failed);
	bool have_b = read_slot(dev, CS_GC_INTENT_B_BLOCK, &lists[1], &read_failed);
	const cs_gc_intent *best = NULL;
	if (have_a)
		best = &lists[0];
	if (have_b && (!best || lists[1].gen > best->gen))
		best = &lists[1];

	dev->gci_n = 0;
	dev->gci_gen = best ? best->gen : 0;
	dev->gci_pinned = false;
	if (best && dev->have_root_loaded) {
		dev->gci_n = best->n;
		memcpy(dev->gci, best->entry, best->n * sizeof *best->entry);
		for (uint32_t i = 0; i < best->n; i++)
			dev->gci_root[i] = dev->ckpt_seq;
	}
	if (read_failed && dev->have_root_loaded) {
		LOG_WARN("chunkstore: the collector's intent list could not be read; the cluster "
			 "reconciles this device in case a collection lost chunks");
		dev->stats.log_reconcile = 1;
	}
	free(lists);
}

/* Whether `seg`, incarnation `seg_seq`, is in the list. Device lock. */
bool cs_gc_intent_listed(const cs_device *dev, uint64_t seg, uint64_t seg_seq)
{
	for (uint32_t i = 0; i < dev->gci_n; i++)
		if (dev->gci[i].seg_no == seg && dev->gci[i].seg_seq == seg_seq)
			return true;
	return false;
}

/*
 * cs_gc_intent_write
 *		Add a victim and write the list to the slot the next generation names.
 *
 * NOT durable on return: the caller flushes, with the device let go (gc_intent_ensure), before the
 * collection copies anything. `gci` must have room. Returns ISO_ERR_FULL, with the entry not added,
 * when the filesystem under an image file refused the write (cs_host_refused); any other failure
 * fail-stops the device and is returned. The device lock must be held.
 */
iso_err cs_gc_intent_write(cs_device *dev, uint64_t seg, uint64_t seg_seq)
{
	const uint32_t bs = dev->geom.block_size;
	iso_err rc = cs_iobuf_reserve(dev, bs);
	if (rc != ISO_OK)
		return rc;

	cs_gc_intent *l = iso_xcalloc(1, sizeof *l);
	cs_magic_set(l->magic, CS_GC_INTENT_MAGIC, 8);
	l->gen = dev->gci_gen + 1;
	l->dev_uuid = dev->geom.dev_uuid;
	memcpy(l->entry, dev->gci, dev->gci_n * sizeof *dev->gci);
	l->entry[dev->gci_n] = (cs_gc_intent_entry){ .seg_no = seg, .seg_seq = seg_seq };
	l->n = dev->gci_n + 1;
	cs_gc_intent_seal(l);
	memset(dev->iobuf, 0, bs);
	memcpy(dev->iobuf, l, sizeof *l);
	uint64_t block = slot_block(l->gen);
	uint64_t gen = l->gen;
	free(l);

	rc = cs_io_write(dev->io, dev->iobuf, bs, cs_geom_block_off(&dev->geom, block));
	if (rc != ISO_OK) {
		if (cs_host_refused(dev, rc, block, bs, "writing the collector's intent list"))
			return ISO_ERR_FULL;
		cs_fail(dev, rc, "writing the collector's intent list");
		return rc;
	}
	dev->gci_gen = gen;
	dev->gci[dev->gci_n] = (cs_gc_intent_entry){ .seg_no = seg, .seg_seq = seg_seq };
	dev->gci_root[dev->gci_n] = dev->ckpt_seq;
	dev->gci_n++;
	dev->stats.gc_intents++;
	return ISO_OK;
}

/*
 * cs_gc_intent_pin
 *		The collection of the listed `seg`, incarnation `seg_seq`, is starting: its entry stays
 *		whatever root lands, until gc_end, and counts from this root.
 *
 * Before the list's flush, for roots can land inside that fsync, and on a victim already listed
 * too, whose stamp is of a collection that was dropped. Device lock.
 */
void cs_gc_intent_pin(cs_device *dev, uint64_t seg, uint64_t seg_seq)
{
	dev->gci_pin = (cs_gc_intent_entry){ .seg_no = seg, .seg_seq = seg_seq };
	dev->gci_pinned = true;
	for (uint32_t i = 0; i < dev->gci_n; i++)
		if (dev->gci[i].seg_no == seg && dev->gci[i].seg_seq == seg_seq)
			dev->gci_root[i] = dev->ckpt_seq;
}

/*
 * cs_gc_intent_retire
 *		A root landed: drop from `gci` what neither root on the device can name.
 *
 * An entry last needed under root S goes when S + 2 lands: the slots then hold S + 1 and S + 2, and
 * neither names the victim (the file's NOTES). The running collection's entry stays and is moved up
 * to this root.
 * Writes nothing: the durable list stays the larger until the next write. Device lock held.
 */
void cs_gc_intent_retire(cs_device *dev)
{
	uint32_t kept = 0;
	for (uint32_t i = 0; i < dev->gci_n; i++) {
		bool running = dev->gci_pinned && dev->gci[i].seg_no == dev->gci_pin.seg_no &&
			       dev->gci[i].seg_seq == dev->gci_pin.seg_seq;
		if (!running && dev->gci_root[i] + 1 < dev->ckpt_seq)
			continue;
		dev->gci[kept] = dev->gci[i];
		dev->gci_root[kept] = running ? dev->ckpt_seq : dev->gci_root[i];
		kept++;
	}
	dev->gci_n = kept;
}

/* An index entry into a candidate, as the check reads it. */
typedef struct {
	cs_chunk_id id;
	uint64_t blk;
	uint64_t seg;
	uint32_t len;
} named_rec;

static int named_cmp(const void *a, const void *b)
{
	uint64_t x = ((const named_rec *)a)->blk, y = ((const named_rec *)b)->blk;
	return x < y ? -1 : x > y;
}

typedef enum { REC_THERE, REC_GONE, REC_UNREAD } rec_verdict;

/* Whether `seg` lies in a sequential zone, whose pointer goes in `*wp` (a byte offset). */
static bool seg_pointer(const cs_device *dev, uint64_t seg, uint64_t *wp)
{
	if (!dev->segtab.zones)
		return false;
	uint64_t zone = dev->segtab.zone0 + seg;
	if (zone >= dev->zones.count || dev->zones.zone[zone].conventional)
		return false;
	*wp = dev->zones.zone[zone].wp;
	return true;
}

/*
 * seg_header_says
 *		What candidate `seg`'s own header says of incarnation `seg_seq`, in a zone: REC_THERE
 *		when it is that incarnation's, REC_GONE when it is another's, and REC_UNREAD when it
 *		says nothing, and the record's header must (rec_there).
 *
 * The one read of a candidate, the file's NOTES; none on a device or in a segment with no pointer,
 * nor at a pointer at the segment's start, which the records' ends are above in any case. A failed
 * read is noted and is REC_UNREAD, like a header that does not validate: neither shows the
 * segment was reused. Open path; no lock.
 */
static rec_verdict seg_header_says(cs_device *dev, uint64_t seg, uint64_t seg_seq)
{
	const uint32_t bs = dev->geom.block_size;
	uint64_t wp, off = cs_geom_block_off(&dev->geom, cs_geom_seg_first_block(&dev->geom, seg));
	if (!seg_pointer(dev, seg, &wp) || wp <= off || cs_iobuf_reserve(dev, bs) != ISO_OK)
		return REC_UNREAD;
	iso_err rc = cs_io_read(dev->io, dev->iobuf, bs, off);
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, rc, "reading a segment a collection may have freed", off,
				   bs, 0);
		return REC_UNREAD;
	}
	cs_seg_header sh;
	memcpy(&sh, dev->iobuf, sizeof sh);
	if (cs_validate_seg_header(&sh, &dev->geom, seg) != ISO_OK)
		return REC_UNREAD;
	return sh.seg_seq == seg_seq ? REC_THERE : REC_GONE;
}

/*
 * rec_there
 *		Whether the record an index entry names is on the device, without reading its payload:
 *		a free takes the whole of a record or none of it.
 *
 * In a zone, a record above the pointer is gone, and below it `hdr`, seg_header_says' answer for
 * the segment, decides with no read of its own unless it had none. Otherwise the record's block is
 * read, and a block that fails to be read is REC_UNREAD, never REC_GONE: the drive may give it back.
 */
static rec_verdict rec_there(cs_device *dev, const named_rec *r, uint64_t seg_seq, rec_verdict hdr)
{
	const uint32_t bs = dev->geom.block_size;
	uint64_t wp;
	if (seg_pointer(dev, r->seg, &wp)) {
		uint64_t end = cs_geom_block_off(&dev->geom, r->blk) +
			       cs_rec_blocks(r->len, bs) * (uint64_t)bs;
		if (wp < end)
			return REC_GONE;
		if (hdr != REC_UNREAD)
			return hdr;
	}
	if (cs_iobuf_reserve(dev, bs) != ISO_OK)
		return REC_UNREAD;
	uint64_t off = cs_geom_block_off(&dev->geom, r->blk);
	iso_err rc = cs_io_read(dev->io, dev->iobuf, bs, off);
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, rc, "reading a record a collection may have freed", off, bs,
				   0);
		return REC_UNREAD;
	}
	cs_rec_header h;
	if (cs_parse_rec_header(dev, r->blk, dev->iobuf, &h, seg_seq) != ISO_OK ||
	    h.rec_type != CS_REC_CHUNK || !cs_chunk_id_eq(&h.id, &r->id) || h.payload_len != r->len)
		return REC_GONE;
	return REC_THERE;
}

/*
 * cs_gc_intent_check
 *		Take out of the index every chunk a listed collection freed and the drive lost the copy
 *		of, and ask the cluster to reconcile the device (the file's NOTES).
 *
 * On every kind of device, after replay and the head's reconcile, before the open frees or collects
 * anything; a no-op with no root, no list, or a failed device. The device stays as it was, writable
 * or read-only: this only reads, and what it changes is in memory, which a later root makes
 * durable. Sets `stats.gc_intent_lost` and `stats.log_reconcile`. Open path; no lock.
 */
void cs_gc_intent_check(cs_device *dev)
{
	if (!dev->gci_n || !dev->have_root_loaded || dev->failed)
		return;

	/* The incarnation of each candidate, by segment; 0 is none, for the first incarnation of a
	 * device is drawn above CS_FIRST_SEG_SEQ_FLOOR. */
	uint64_t count = dev->segtab.count;
	uint64_t *cand = iso_xcalloc((size_t)(count ? count : 1), sizeof *cand);
	bool any = false;
	for (uint32_t i = 0; i < dev->gci_n; i++) {
		uint64_t seg = dev->gci[i].seg_no;
		if (seg >= count || dev->segtab.seg[seg].seg_type != CS_SEG_DATA ||
		    dev->segtab.seg[seg].seg_seq != dev->gci[i].seg_seq)
			continue;
		cand[seg] = dev->gci[i].seg_seq;
		any = true;
	}

	named_rec *recs = NULL;
	size_t n = 0, cap = 0;
	if (any) {
		cs_index_iter it;
		cs_index_iter_init(&it, &dev->index);
		cs_index_item batch[128];
		size_t got;
		while ((got = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
			for (size_t i = 0; i < got; i++) {
				uint64_t seg;
				if (!cs_geom_seg_of_block(&dev->geom, batch[i].blk, &seg) ||
				    seg >= count || !cand[seg])
					continue;
				if (n == cap) {
					cap = cap ? cap * 2 : 256;
					recs = iso_xrealloc(recs, cap * sizeof *recs);
				}
				cs_id_from_parts(&recs[n].id, batch[i].id_hi, batch[i].id_lo);
				recs[n].blk = batch[i].blk;
				recs[n].seg = seg;
				recs[n].len = batch[i].len;
				n++;
			}
		}
	}

	/* In block order, so a segment is read once across rather than seeked over. */
	if (n)
		qsort(recs, n, sizeof *recs, named_cmp);
	uint64_t lost = 0, unread = 0, segs = 0, first_seg = 0;
	rec_verdict hdr = REC_UNREAD;
	bool seg_named = false;
	for (size_t i = 0; i < n; i++) {
		if (i == 0 || recs[i].seg != recs[i - 1].seg) {
			hdr = seg_header_says(dev, recs[i].seg, cand[recs[i].seg]);
			seg_named = false;
		}
		rec_verdict v = rec_there(dev, &recs[i], cand[recs[i].seg], hdr);
		if (v == REC_UNREAD)
			unread++;
		if (v != REC_THERE && !seg_named) {
			seg_named = true;
			first_seg = segs++ ? first_seg : recs[i].seg;
		}
		if (v != REC_GONE)
			continue;
		cs_trash_forget(dev, &recs[i].id);
		cs_index_del(&dev->index, &recs[i].id);
		cs_segtab_add_live(&dev->segtab, recs[i].seg, -(int64_t)recs[i].len);
		lost++;
	}
	free(recs);
	free(cand);

	if (!lost && !unread)
		return;
	dev->stats.gc_intent_lost = lost;
	dev->stats.log_reconcile = 1;
	char uuid[ISO_UUID_STR_LEN];
	iso_uuid_format(uuid, &dev->geom.dev_uuid);
	if (lost)
		LOG_WARN("chunkstore %s: a collection left %llu chunks gone and %llu unreadable in "
			 "%llu segments, the first segment %llu: the drive kept a free whose copies it "
			 "had reported flushed, which is a drive that lies about its cache. The gone "
			 "ones left the index, and the cluster reconciles the device, rebuilding them "
			 "from parity (`isopool status` shows the job). If this repeats, replace the "
			 "drive or turn its write cache off (#1281)",
			 uuid, (unsigned long long)lost, (unsigned long long)unread,
			 (unsigned long long)segs, (unsigned long long)first_seg);
	else
		LOG_WARN("chunkstore %s: %llu chunks in %llu segments, the first segment %llu, could "
			 "not be read to learn whether a collection lost them. They stay in the index, "
			 "and the cluster reconciles the device (`isopool status` shows the job). If "
			 "the reads go on failing, check the drive (#1281)",
			 uuid, (unsigned long long)unread, (unsigned long long)segs,
			 (unsigned long long)first_seg);
}
