/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_gc.c
 *	  Garbage collection: reclaiming segments whose records are mostly dead.
 *
 * INTERFACE ROUTINES
 *		cs_gc_step			- one bounded step of a collection, or its begin
 *		cs_gc_run			- step until one collection ends
 *		cs_gc_init			- make the collector's locks, at a device's open
 *		cs_gc_fini			- stop and free them, at its close
 *		cs_gc_start			- start the collector's own thread
 *		cs_gc_stop			- stop it
 *		cs_gc_kick			- wake it to look for a victim now
 *		cs_unnamed_may_free	- whether the device may free segments bare
 *		cs_free_unnamed		- free the data segments that hold nothing named
 *
 * NOTES
 *	  An append-only log never overwrites, so space comes back only by evacuating a whole
 *	  segment. The victim is the closed segment with the least live data, because that is the
 *	  cheapest to empty: collecting a segment that is 5% live copies 5% of it and frees 100%.
 *
 *	  The evacuation goes through the ordinary append path rather than a special one. That
 *	  matters for crash safety: a copied record is an ordinary record with a fresh write
 *	  sequence, so a crash halfway through leaves the log consistent and the *original*
 *	  segment still intact -- the free happens last, and only after the copies are durable.
 *	  Collecting is therefore always safe to interrupt, and always safe to repeat.
 *
 *	  What makes it correct is the order:
 *
 *	    1. copy every live record out through cs_log_append
 *	    2. fsync, so the copies are durable
 *	    3. append a SEGFREE record naming the segment, and fsync again
 *	    4. only then rewrite the header to FREE and discard the blocks
 *
 *	  A crash before step 3 leaves duplicate copies of some records; the index points at the
 *	  newest, and the old segment is collected again later. A crash after step 3 but before
 *	  step 4 leaves a segment marked free in the log but not on the platter, which replay
 *	  resolves. Neither loses data, which is the only property that matters.
 *
 *	  And step 1 has to be *every* live record (#213). The walk that finds them goes from
 *	  header to header and ends at the first one that does not validate -- the end of what was
 *	  written, or a header that rotted -- and it used to be all there was: whatever lay behind
 *	  a damaged header, or behind a retired extent the walk did not step over, was freed with
 *	  the segment while the index still named it. So the walk steps over the extents the
 *	  segment's own header names, as the writer did; a walk that ends short of the segment's
 *	  end, or leaves its live count above zero, is followed by a sweep of the index for every
 *	  record it still names in the victim; and a segment whose count is still not zero after
 *	  that is left alone, said, and never chosen again.
 *
 *	  And none of that may loop (review of #213). A record the disk refuses to read stops the
 *	  collection with the segment kept, and the chooser would hand the same segment back on
 *	  the next tick -- the cheapest, or the weak one -- to be read, swept and refused again:
 *	  one bad sector would fail-stop the device by itself in four ticks. So such a segment is
 *	  passed over for a read-error window, and the collector moves on to the others.
 *
 *	  And before step 1, under a live root, step 0 (#1281): the victim goes in the intent list,
 *	  flushed, because the root goes on naming its chunks for as long as it is live. A drive
 *	  that says a flush landed when it did not keeps the free and loses the copies and the free
 *	  record, all past the root's head; the list is how the next open knows to look
 *	  (cs_gc_intent.c).
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_internal.h"
#include "chunkstore/cs_subtab.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common/clock.h"
#include "common/hex.h"
#include "common/log.h"

/* ------------------------------------------------------------------ the batch (plan 28m)
 *
 * A collection is walked, read and copied a batch at a time: the walk's headers read without the
 * device lock (scan_headers), a hold that asks the index which of them are live and plans the
 * batch (walk_batch, sweep_batch), the batch's records read and checked without the lock
 * (batch_fetch, batch_check), and a hold that copies them (batch_copy). No read of the victim is
 * made in a hold of the walk (#562), with two exceptions recorded where they are made: on a
 * host-managed drive the finish's zone reset reads the victim's header again under the lock
 * (zone_decide, XXX #2048), and noting a refused read may read block 0 under it to tell a pulled
 * drive from a failing one (cs_dev_still_there, XXX F7, plan 28-rcv2 j). The batch's records and bytes are the stepping collector's own
 * (`gc_lock`), and so is the victim -- only the collector frees it -- so nothing it reads outside
 * the lock can change under it; what it reads them for -- the index -- can, and is asked under
 * the lock after every read. */

/* Room for one more record of `padded` bytes in the batch: grown, doubling, to what a batch takes --
 * a batch's bytes and one record past them, a few MiB -- and kept until the collection ends. Under
 * the plan hold (batch_plan); `gc_lock` makes it the caller's. */
static uint8_t *batch_room(cs_device *dev, size_t padded)
{
	cs_gc_state *g = &dev->gc;
	if (g->n_recs == g->cap_recs) {
		g->cap_recs = g->cap_recs ? g->cap_recs * 2 : 64;
		g->recs = iso_xrealloc(g->recs, g->cap_recs * sizeof *g->recs);
	}
	if (g->buf_used + padded > g->buf_bytes) {
		size_t bs = dev->geom.block_size;
		size_t want = ISO_MAX(g->buf_bytes * 2, ISO_MAX(g->buf_used + padded, (size_t)1 << 20));
		want = ISO_ALIGN_UP(want, bs);
		uint8_t *buf = iso_aligned_alloc(bs, want);
		if (g->buf_used)
			memcpy(buf, g->buf, g->buf_used);
		iso_aligned_free(g->buf);
		g->buf = buf;
		g->buf_bytes = want;
	}
	return g->buf + g->buf_used;
}

/* How long a victim a refused read stopped is passed over when the device forgives read errors
 * never (a window of 0): the default window. */
#define GC_DEFER_FALLBACK_NS (600ull * ISO_NS_PER_SEC)

/* Pass `victim` over until the device's read-error window has gone by (review of #213): a retry
 * then adds at most one attempt's errors -- the walk's and the evacuation's -- to any window, so
 * the collector alone cannot fail-stop a device for one bad sector, and the other segments are
 * collected meanwhile. Every deferral ends together, a window after the latest. Returns the
 * wait. */
static uint64_t defer_victim(cs_device *dev, uint64_t victim)
{
	uint64_t wait_ns = dev->read_error_window_ns ? dev->read_error_window_ns
						     : GC_DEFER_FALLBACK_NS;
	dev->segtab.seg[victim].flags |= CS_SEG_F_GC_DEFERRED;
	dev->gc_deferred_until_ns = iso_now_ns() + wait_ns;
	return wait_ns;
}

/* The deferrals whose window has gone by end, all of them at once. */
static void end_deferrals(cs_device *dev)
{
	if (!dev->gc_deferred_until_ns || iso_now_ns() < dev->gc_deferred_until_ns)
		return;
	for (uint64_t s = 0; s < dev->segtab.count; s++)
		dev->segtab.seg[s].flags &= (uint16_t)~CS_SEG_F_GC_DEFERRED;
	dev->gc_deferred_until_ns = 0;
	dev->segtab.gen++; /* the segments passed over are victims again */
}

/* A live record the collector will not copy forward, because a read would not serve it either: its
 * header does not validate, names another chunk or length than the index, or its payload fails its
 * digest. It leaves the index -- the bytes are gone from this device either way, the cluster
 * rebuilds the shard from parity when it is read or verified, and a pointer into a segment about to
 * be freed would be worse -- and is counted as the corrupt read it is. */
static void drop_damaged(cs_device *dev, uint64_t victim, const cs_chunk_id *id, uint64_t block,
			 uint32_t len, const char *what)
{
	char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
	LOG_WARN("chunkstore gc: chunk %s at block %llu of segment %llu %s; it is not copied "
		 "forward and leaves the index, to be rebuilt from parity",
		 iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN),
		 (unsigned long long)block, (unsigned long long)victim, what);
	dev->stats.corrupt_reads++;
	dev->stats.gc_damaged++;
	cs_trash_forget(dev, id);
	cs_index_del(&dev->index, id);
	cs_segtab_add_live(&dev->segtab, victim, -(int64_t)len);
}

/*
 * gc_io_done
 *		Count a read of the victim made without the device lock, for the read rate.
 *
 * The rate is the device's and is written under its lock, so what the scan and the fetch read is
 * summed here, in the collector's own state, and noted at the next hold (hold_take), as the
 * scrub notes its reads.
 */
static void gc_io_done(cs_gc_state *g, size_t bytes, uint64_t took)
{
	g->io_bytes += bytes;
	g->io_ns += took;
}

/*
 * scan_holes
 *		Read the victim's segment header without the device lock, for the holes it names.
 *
 * Called by the walk's first scan, `gc_lock` held and `dev->lock` not. The extents of the victim
 * punched as quarantined (#213) are named in its header, and the walk steps over them. The read
 * was made in the begin's hold until a census of an HDD-like run (every read 1 ms more) found it
 * the one read of the disk left in any hold of the collector's: one seek a collection, which a
 * get on the device waited out (#562). `holes` is the collector's alone -- only the scan reads
 * it -- so it is written here, under `gc_lock`.
 *
 * The list read here is no staler than the one the begin read: that one too served the whole
 * walk, many holds after it was read. A header torn by a quarantine rewriting it meanwhile does
 * not validate, and a header the disk refuses (`holes_rc`, noted in the plan hold after) or one
 * of another incarnation is no holes, as in the begin: the walk then reads a punched extent as a
 * header that does not validate, ends there, and the index sweep copies what lies behind it. A
 * victim whose zone the table called OFFLINE or EMPTY at the begin (`holes_none`) is no holes,
 * unread, as cs_seg_holes_read answers it.
 */
static void scan_holes(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint32_t bs = dev->geom.block_size;
	uint64_t off = cs_geom_block_off(&dev->geom, cs_geom_seg_first_block(&dev->geom, g->victim));
	uint64_t took = 0;

	g->holes_read = true;
	memset(&g->holes, 0, sizeof g->holes);
	if (g->holes_none)
		return;
	iso_err rc = cs_io_read_from(dev->io, CS_IO_GC, g->hdr_buf, bs, off, &took);
	if (rc != ISO_OK) {
		g->holes_rc = rc;
		g->holes_refused_ns = took;
		return;
	}
	gc_io_done(g, bs, took);
	(void)cs_seg_holes_parse(dev, g->victim, g->victim_seq, g->hdr_buf, &g->holes);
}

/*
 * scan_headers
 *		Read the walk's next headers without the device lock, for the plan hold to take.
 *
 * `gc_lock` is held and `dev->lock` is not (#562: a read of the victim under the lock held every
 * get on the device for as long as the disk took, 205 ms on AP28's gate). From the walk's
 * cursor, a header a record -- one block each into the scan's own buffer, the victim's holes
 * stepped over -- until `gc_batch_records` headers, `gc_hold_ns` of reading, or the walk's end:
 * the segment's, a header that does not validate, or one the disk refuses, which `scan_ended` and
 * `scan_rc` say, and a refusal `refused` too, for walk_batch to note. Nothing of the walk's own
 * state moves here; walk_batch moves it under the lock.
 *
 * What is read cannot change under the read: the victim is a closed segment and only the
 * collector, which holds `gc_lock`, frees it (plan 28m, cg2 addendum). Whether each record is
 * still live is the index's to say, under the lock, after the read.
 */
static void scan_headers(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint32_t bs = dev->geom.block_size;
	uint64_t end = cs_geom_seg_end_block(&dev->geom, g->victim);
	uint64_t at = g->cursor;
	uint64_t began = iso_now_ns();

	g->n_scan = 0;
	g->scan_ended = false;
	g->scan_rc = ISO_OK;
	if (!g->hdr_buf)
		g->hdr_buf = iso_aligned_alloc(bs, bs);
	if (!g->holes_read) {
		scan_holes(dev);
		at = cs_holes_skip(&g->holes, at);
	}
	for (;;) {
		if (at >= end) {
			g->scan_ended = true;
			break;
		}
		/* A block the disk refused once is not asked again in this collection: a failing
		 * sector's error recovery can take seconds, and its note is made or due already. */
		if (g->refused && at == g->refused_at) {
			g->scan_ended = true;
			g->scan_rc = g->refused_rc;
			break;
		}
		/* The batch's bounds, as a hold's were: after one header at least, so every scan
		 * moves the walk on however they are set. */
		if (g->n_scan && (g->n_scan >= dev->gc_batch_records ||
				  iso_now_ns() - began >= dev->gc_hold_ns))
			break;
		uint64_t took = 0;
		iso_err rc = cs_io_read_from(dev->io, CS_IO_GC, g->hdr_buf, bs,
					     cs_geom_block_off(&dev->geom, at), &took);
		cs_rec_header h;
		if (rc == ISO_OK) {
			gc_io_done(g, bs, took);
			rc = cs_parse_rec_header(dev, at, g->hdr_buf, &h, g->victim_seq);
		} else {
			g->refused = true;
			g->refused_unnoted = true;
			g->refused_at = at;
			g->refused_rc = rc;
			g->refused_ns = took;
		}
		if (rc != ISO_OK) {
			g->scan_ended = true;
			g->scan_rc = rc;
			break;
		}
		if (g->n_scan == g->cap_scan) {
			g->cap_scan = g->cap_scan ? g->cap_scan * 2 : 64;
			g->scan = iso_xrealloc(g->scan, g->cap_scan * sizeof *g->scan);
		}
		cs_gc_seen *s = &g->scan[g->n_scan++];
		s->id = h.id;
		s->block = at;
		s->payload_len = h.payload_len;
		s->rec_type = h.rec_type;
		at = cs_holes_skip(&g->holes, at + cs_rec_blocks(h.payload_len, bs));
		s->next = at;
	}
	g->scan_end_at = at;
}

/* Give the record the index names at `block` for `id`, `len` bytes, its place in the batch, to be
 * read outside the lock (batch_fetch). What is read is what a read would serve: the record at the
 * block the index names, at the index's length -- so the length is bounded first, a record no
 * longer than a chunk can be, inside the victim, and an entry no record could match is dropped as
 * damage. The device lock must be held. */
static void batch_plan(cs_device *dev, const cs_chunk_id *id, uint64_t block, uint32_t len)
{
	cs_gc_state *g = &dev->gc;
	uint64_t blocks = cs_rec_blocks(len, dev->geom.block_size);
	if (len == 0 || len > dev->geom.max_chunk_bytes ||
	    block + blocks > cs_geom_seg_end_block(&dev->geom, g->victim)) {
		drop_damaged(dev, g->victim, id, block, len,
			     "has an index entry no record there could match");
		return;
	}
	size_t padded = (size_t)blocks * dev->geom.block_size;
	(void)batch_room(dev, padded);
	cs_gc_rec *r = &g->recs[g->n_recs++];
	memset(r, 0, sizeof *r);
	r->id = *id;
	r->block = block;
	r->len = len;
	r->off = g->buf_used;
	g->buf_used += padded;
}

/*
 * batch_fetch
 *		Read every record of the batch into it, without the device lock.
 *
 * `gc_lock` is held and `dev->lock` is not. Returns ISO_OK, or the error of the first read the
 * disk refused, which `fetch_rc` and `fetch_failed` keep for the hold after it to report
 * (batch_refused); the records after it are not read. A record the index stops naming while it
 * is read is passed over by batch_copy, which asks again under the lock.
 */
static iso_err batch_fetch(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	g->fetch_rc = ISO_OK;
	for (size_t i = 0; i < g->n_recs; i++) {
		const cs_gc_rec *r = &g->recs[i];
		size_t padded = (size_t)cs_rec_blocks(r->len, dev->geom.block_size) *
				dev->geom.block_size;
		uint64_t took = 0;
		iso_err rc = cs_io_read_from(dev->io, CS_IO_GC, g->buf + r->off, padded,
					     cs_geom_block_off(&dev->geom, r->block), &took);
		if (rc != ISO_OK) {
			g->fetch_rc = rc;
			g->fetch_failed = i;
			g->fetch_refused_ns = took;
			return rc;
		}
		gc_io_done(g, padded, took);
	}
	return ISO_OK;
}

/* Report the read batch_fetch found refused, now that the device lock is held: counted, noted,
 * and the victim passed over for a read-error window. Leaving the record behind would lose it, so
 * the collection ends with the segment kept. Returns the read's error. */
static iso_err batch_refused(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	const cs_gc_rec *r = &g->recs[g->fetch_failed];
	size_t padded = (size_t)cs_rec_blocks(r->len, dev->geom.block_size) * dev->geom.block_size;
	dev->stats.io_errors++;
	cs_note_read_error(dev, g->fetch_rc, "reading a record to collect",
			   cs_geom_block_off(&dev->geom, r->block), padded, g->fetch_refused_ns);
	uint64_t wait_ns = defer_victim(dev, g->victim);
	LOG_WARN("chunkstore gc: the record at block %llu could not be read (%s); "
		 "abandoning the collection of segment %llu so nothing is lost, "
		 "and collecting others for the next %llu s",
		 (unsigned long long)r->block, iso_strerr(g->fetch_rc), (unsigned long long)g->victim,
		 (unsigned long long)(wait_ns / ISO_NS_PER_SEC));
	return g->fetch_rc;
}

/* The plan hold of the walk: the headers the scan read, in order, each one the index still names
 * at its block given its place in the batch, until the batch has its bytes; the walk's cursor
 * moved past the last header taken, and the walk ended where the scan did, if every header was
 * taken. A header the disk refused is counted here, where the lock lets it be; the walk ends there
 * as at a header that does not validate, and the index sweep answers for what lies behind it.
 *
 * The walk steps over the retired extents the segment's own header names, at its first record and
 * after every one, exactly as replay and the rebuild do (#213): when a record ends where such an
 * extent begins the writer wrote nothing there, and a walk that looked for a header in it found
 * none and stopped with every record behind it still live. Not the in-memory list, which names
 * extents retired after the segment was opened, where records do lie.
 *
 * Live means the index still points at *this* copy: a record whose id has since been rewritten
 * elsewhere is dead even though it looks intact. The walk ends at the segment's end, or at the
 * first header that does not validate -- the end of what was written, damage, or a hole its header
 * could not name -- and does not resynchronise past it: replay and the rebuild do not either, and a
 * scan for the next header that validates would trust a payload that happens to hold one. The
 * device lock must be held. */
static void walk_batch(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	size_t i = 0;
	if (g->holes_rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, g->holes_rc, "reading a segment header",
				   cs_geom_block_off(&dev->geom,
						     cs_geom_seg_first_block(&dev->geom, g->victim)),
				   dev->geom.block_size, g->holes_refused_ns);
		g->holes_rc = ISO_OK;
	}
	/* Noted in the hold after the read, whether or not this batch reaches the block: one cut by
	 * its bytes first leaves it to a later scan, which ends there without reading it again
	 * (scan_headers). NOTE: a plan hold that finds the collection lost (gc_still) drops either
	 * refusal unnoted -- this record header's and the victim's own header's above (`holes_rc`)
	 * -- with the rest of the collection: the device has failed, or this is a bug gc_still
	 * reports, and the next collection of the victim reads the block again. */
	if (g->refused_unnoted) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, g->refused_rc, "reading a record header",
				   cs_geom_block_off(&dev->geom, g->refused_at), dev->geom.block_size,
				   g->refused_ns);
		g->refused_unnoted = false;
	}
	for (; i < g->n_scan; i++) {
		if (i && g->buf_used >= dev->gc_batch_bytes)
			break;
		const cs_gc_seen *s = &g->scan[i];
		uint64_t blk;
		uint32_t len;
		g->cursor = s->next;
		if (s->rec_type == CS_REC_CHUNK && cs_index_get(&dev->index, &s->id, &blk, &len) &&
		    blk == s->block)
			batch_plan(dev, &s->id, s->block, len); /* the index's length, as a GET's */
	}
	if (i == g->n_scan && g->scan_ended) {
		g->walked = true;
		g->walked_to = g->scan_end_at;
		g->stopped_by = g->scan_rc;
	}
	g->n_scan = 0;
}

/* The plan hold of the index sweep's records (#213), as the walk's: each one the index still names
 * where the sweep found it, until the batch has its records or its bytes. The device lock must be
 * held. */
static void sweep_batch(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint32_t walked = 0;
	while (g->sweep_at < g->sweep_n &&
	       !(walked && (walked >= dev->gc_batch_records || g->buf_used >= dev->gc_batch_bytes))) {
		const cs_gc_rec *r = &g->sweep[g->sweep_at++];
		walked++;
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &r->id, &blk, &len) || blk != r->block)
			continue;
		batch_plan(dev, &r->id, r->block, len);
	}
}

/* With the lock let go: what each record of the batch is. What is copied is what a read would
 * serve -- a header that validates and names the same chunk and length as the index, and a payload
 * that matches its digest; copying a corrupt record forward would launder it into a fresh checksum
 * and hide the damage for ever. The header is not held to the victim's incarnation, as a read's is
 * not: an index entry the old collector left pointing at a record of an earlier life of the segment
 * (#213, on a device that ran it) is still served while its bytes verify, and is moved rather than
 * lost. Reads only the batch, which is the caller's, and the device's geometry, which never
 * changes. */
static void batch_check(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	for (size_t i = 0; i < g->n_recs; i++) {
		cs_gc_rec *r = &g->recs[i];
		const uint8_t *rec = g->buf + r->off;
		if (cs_parse_rec_header(dev, r->block, rec, &r->hdr, 0) != ISO_OK) {
			r->verdict = CS_GC_REC_HDR_BAD;
			continue;
		}
		if (!cs_chunk_id_eq(&r->hdr.id, &r->id) || r->hdr.payload_len != r->len ||
		    r->hdr.rec_type != CS_REC_CHUNK) {
			r->verdict = CS_GC_REC_NOT_IT;
			continue;
		}
		iso_hash got;
		iso_hash_buf(&got, rec + CS_REC_HDR_SIZE, r->len);
		r->verdict = memcmp(got.b, r->hdr.hash, ISO_HASH_LEN) == 0 ? CS_GC_REC_COPY
									  : CS_GC_REC_DIGEST;
	}
}

/* The append hold: each record of the batch copied through the normal append path, or dropped as
 * damaged -- **but only one the index still names at the block it was read from.** Between the read
 * hold and this one the lock was let go, and a delete, an overwrite or a repair may have moved the
 * chunk: that one wins, and the record is passed over (its count left with whoever moved it). A
 * copy made anyway would resurrect a deleted chunk -- its tombstone is behind the copy in the log
 * -- or put back the bytes an overwrite replaced.
 *
 * `collecting` is set for the appends of this hold only, so the last free segment is the
 * collector's (#317, plan 28i) and no other writer ever sees it set. ISO_OK once every record is
 * moved, dropped or passed over; an append that fails stops it with that error: the copies made
 * are in the index, and the victim stays. The device lock must be held. */
static iso_err batch_copy(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	iso_err rc = ISO_OK;
	for (size_t i = 0; i < g->n_recs && rc == ISO_OK; i++) {
		const cs_gc_rec *r = &g->recs[i];
		uint64_t blk;
		if (!cs_index_get(&dev->index, &r->id, &blk, NULL) || blk != r->block) {
			dev->stats.gc_raced++;
			continue;
		}
		if (r->verdict != CS_GC_REC_COPY) {
			drop_damaged(dev, g->victim, &r->id, r->block, r->len,
				     r->verdict == CS_GC_REC_HDR_BAD ? "has a header that does not validate"
				     : r->verdict == CS_GC_REC_NOT_IT
					     ? "is not the record its index entry names"
					     : "failed its digest");
			continue;
		}

		/* The record's sub-block table moves with it (plan 2055 mf13): `cs_log_append`
		 * pads with zeroes, and a chunk moved without its table would read every later range
		 * whole. Copied only once it parses -- it was proven against the hash when written,
		 * and every reader proves it again -- and otherwise the flag is dropped with it. */
		cs_rec_header dst = r->hdr;
		const uint8_t *body = g->buf + r->off + CS_REC_HDR_SIZE;
		size_t tail_len = 0;
		if (dst.flags & CS_REC_FLAG_SUBTAB) {
			size_t avail = (size_t)cs_rec_blocks(r->len, dev->geom.block_size) *
					       dev->geom.block_size -
				       CS_REC_HDR_SIZE - r->len;
			unsigned shift;
			uint32_t count;
			if (cs_subtab_parse(body + r->len, avail, r->len, &shift, &count))
				tail_len = cs_subtab_size(r->len, shift);
			else
				dst.flags &= (uint8_t)~CS_REC_FLAG_SUBTAB;
		}
		uint64_t new_block;
		dev->collecting = true;
		rc = cs_log_append_tail(dev, &dst, body, r->len, body + r->len, tail_len, &new_block);
		dev->collecting = false;
		if (rc != ISO_OK)
			break;

		/* A copy at a block the index cannot name (#422; 2^40 on a device with
		 * CS_FEAT_INCOMPAT_INDEX64, plan #422-b): unreachable once the format refuses such a
		 * device and cs_open opens an older build's read-only, and loud if not. Before the
		 * accounting moves, so the victim keeps its live bytes and is not freed with the
		 * chunk still named in it. */
		if (!cs_index_reaches(&dev->index, new_block) ||
		    !cs_index_reaches(&dev->index, r->block)) {
			cs_fail(dev, ISO_ERR_RANGE, "moving a chunk past the blocks its index can name");
			rc = ISO_ERR_RANGE;
			break;
		}

		/* Point the index at the copy and move the accounting with it -- and a trashed
		 * chunk's entry, which stays trashed (plan 28z-v). */
		cs_trash_moved(dev, &r->id, r->block, new_block);
		cs_index_put(&dev->index, &r->id, new_block, r->len);
		cs_segtab_add_live(&dev->segtab, g->victim, -(int64_t)r->len);
		uint64_t new_seg;
		if (cs_geom_seg_of_block(&dev->geom, new_block, &new_seg))
			cs_segtab_add_live(&dev->segtab, new_seg, (int64_t)r->len);
		g->copied++;
		g->copied_bytes += r->len;
	}
	g->n_recs = 0;
	g->buf_used = 0;
	return rc;
}

/* The rare path (#213): every record the index still names inside the victim, read off the index
 * rather than the segment -- one pass over the whole table, in one hold, which is why it is taken
 * only when the walk did not account for the segment. Its records are then read and copied a batch
 * at a time, as the walk's are. */
static void sweep_index(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint64_t first = cs_geom_seg_first_block(&dev->geom, g->victim);
	uint64_t end = cs_geom_seg_end_block(&dev->geom, g->victim);
	size_t cap = 0;
	free(g->sweep);
	g->sweep = NULL;
	g->sweep_n = g->sweep_at = 0;

	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	cs_index_item batch[128];
	size_t got;
	while ((got = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < got; i++) {
			/* The header block too: no record is ever there, and an entry naming it is
			 * damage to be dropped rather than a pointer left into a freed segment. */
			if (batch[i].blk < first || batch[i].blk >= end)
				continue;
			if (g->sweep_n == cap) {
				cap = cap ? cap * 2 : 64;
				g->sweep = iso_xrealloc(g->sweep, cap * sizeof *g->sweep);
			}
			cs_gc_rec *r = &g->sweep[g->sweep_n++];
			memset(r, 0, sizeof *r);
			cs_id_from_parts(&r->id, batch[i].id_hi, batch[i].id_lo);
			r->block = batch[i].blk;
			r->len = batch[i].len;
		}
	}
}

/* A segment nothing live is in any more goes back to the allocator: its header zeroed, so a later
 * rebuild does not walk into it, then its blocks discarded, so the drive can reuse the space. The
 * collector's last step, and the whole of a free that copies nothing (cs_free_unnamed). A write
 * that fails fail-stops the device and is returned. */
static iso_err release_segment(cs_device *dev, uint64_t victim)
{
	/* On a host-managed device the header write is both illegal and unnecessary: the zone
	 * reset that follows erases the zone and rewinds its write pointer, so it replaces the
	 * zeroing rather than following it (plan section 3a). Doing it anyway would be rejected by
	 * the drive and would fail-stop a perfectly healthy device. */
	uint64_t vfirst = cs_geom_seg_first_block(&dev->geom, victim);

	if (dev->io->zoned != CS_ZONED_HOST_MANAGED) {
		iso_err rc = cs_iobuf_reserve(dev, dev->geom.block_size);
		if (rc != ISO_OK)
			return rc;
		memset(dev->iobuf, 0, dev->geom.block_size);
		rc = cs_io_write(dev->io, dev->iobuf, dev->geom.block_size,
				 cs_geom_block_off(&dev->geom, vfirst));
		/* A filesystem that refuses even an overwrite (copy-on-write, #206) has the header
		 * released instead, which reads as the zeroes this was writing; the segment-free
		 * record, where there is one, is what replay goes by either way. */
		if (rc != ISO_OK && cs_host_refused(dev, rc, vfirst, dev->geom.block_size,
						    "clearing a collected segment header"))
			rc = ISO_OK;
		if (rc != ISO_OK) {
			cs_fail(dev, rc, "clearing a collected segment header");
			return rc;
		}
	}

	/* The free clears the adoption, which the gate still needs. */
	const cs_segtab_slot *vs = &dev->segtab.seg[victim];
	const uint32_t adopted_used = (vs->flags & CS_SEG_F_ADOPTED) ? vs->used_blocks : 0;
	cs_segtab_free_seg(&dev->segtab, victim);
	cs_seg_drain_readers(dev, victim);

	/* On a host-managed device the reset is the only way the zone becomes writable again, and
	 * it goes through the gate like every other: a failure there is a device failure, and a
	 * hold is none, the zone being out of the pool. A victim adopted from behind a rotted header
	 * comes here with nothing named in it, and the gate resets it on what the adoption walked
	 * (#1389). Every caller flushed the copies before this (#376). */
	if (dev->io->zoned == CS_ZONED_HOST_MANAGED) {
		iso_err rrc = cs_zone_reset_freed(dev, victim, CS_ZRESET_COLLECT, adopted_used);
		return rrc == ISO_ERR_BUSY ? ISO_OK : rrc;
	}

	/* Best effort on a conventional device: one without discard is not broken, it just does not
	 * benefit. A preallocated file keeps its blocks (#206): punching them would make it sparse
	 * again, and its writes could then meet a full filesystem after all. */
	iso_err drc = ISO_ERR_UNSUPPORTED;
	if (!(dev->keep_blocks && dev->io->zoned == CS_ZONED_NONE))
		drc = cs_io_discard(dev->io, cs_geom_block_off(&dev->geom, vfirst),
				    dev->geom.segment_blocks * (uint64_t)dev->geom.block_size);
	if (drc != ISO_OK && drc != ISO_ERR_UNSUPPORTED)
		LOG_DEBUG("chunkstore gc: discard of segment %llu failed: %s",
			  (unsigned long long)victim, iso_strerr(drc));
	return ISO_OK;
}

/* The order cs_free_unnamed frees in: the oldest incarnation first. A tombstone can only have
 * deleted a record written before it, so freeing the oldest of the empty segments first leaves a
 * tombstone whose chunk survives in an older segment -- one that comes back at the next scan, for
 * the orphan sweep -- only where a segment that still holds a live chunk is older than it. */
typedef struct {
	uint64_t seq;
	uint64_t seg;
} unnamed_seg;

static int unnamed_cmp(const void *a, const void *b)
{
	const unnamed_seg *x = a, *y = b;
	return x->seq < y->seq ? -1 : x->seq > y->seq ? 1 : 0;
}

/* Whether cs_free_unnamed should free one more. While the filesystem is full (#374), every one it
 * can: `host_full` changes only at a measurement, never inside the walk -- so how many is
 * unnamed_more's, on the room itself (#377). */
static bool unnamed_wanted(const cs_device *dev, cs_unnamed_want want)
{
	switch (want) {
	case CS_UNNAMED_LINE:
		return cs_segtab_should_gc(&dev->segtab);
	case CS_UNNAMED_HOST:
	case CS_UNNAMED_UNROOT:
		return dev->host_full;
	case CS_UNNAMED_HEAD:
	default:
		return cs_segtab_allocatable(&dev->segtab) == 0;
	}
}

/* Whether cs_free_unnamed frees the next segment of its order, `safe` when every data segment
 * that stays is newer than it. While the filesystem is full (#377), a segment past the safe ones
 * may hold the tombstone of a chunk whose record an older segment that stays still holds; freed,
 * that chunk comes back at the next scan, until the orphan sweep finds it. So those go only while
 * the room is short of ending host-full, probed afresh: each free's punch shows in it. */
static bool unnamed_more(cs_device *dev, cs_unnamed_want want, bool safe)
{
	if (!unnamed_wanted(dev, want))
		return false;
	if (safe || (want != CS_UNNAMED_HOST && want != CS_UNNAMED_UNROOT))
		return true;
	return cs_host_room_short(dev);
}

/* What a call of cs_free_unnamed that freed nothing went by (review of 28i, L5): the index (its
 * every put and delete counted), the deletes waiting, and the deferrals. While none of it has moved,
 * a walk would free nothing again. The head is not in it: a device with none cannot move it, and
 * one with a head goes on from here to the collector's victims, a segment the head left among them.
 * Nor is `kept`: the open's call, which counts no delete as waiting, is made with none waiting,
 * when its answer is the collector's. What this misses can only put a free off, never make one.
 * And whether the room last seen would end host-full (#377): a walk that stopped for room walks
 * again once the room is short again, as another device on the filesystem takes it.
 *
 * XXX the room word is taken after every walk that freed nothing, also one that had no candidate
 * and never asked the room, so a host-full device with deletes waiting walks its segment table
 * again, to free nothing, each time a reading moves `host_avail` across the line out. That is a
 * cost bounded by the measurement rate, not a loop, and no test can see it (review round 2, G3).
 * Keying the room word only on a walk that stopped for room would remove it. */
static void unnamed_key(const cs_device *dev, uint64_t key[CS_UNNAMED_KEY])
{
	key[0] = dev->index.changes;
	key[1] = dev->n_dels_kept;
	key[2] = dev->gc_deferred_until_ns;
	key[3] = dev->host_short_seen && dev->host_avail >= cs_host_line_out(dev);
}

bool cs_unnamed_may_free(const cs_device *dev)
{
	if (!dev->unnamed_none)
		return true;
	uint64_t key[CS_UNNAMED_KEY];
	unnamed_key(dev, key);
	return memcmp(key, dev->unnamed_none_key, sizeof key) != 0;
}

uint64_t cs_free_unnamed(cs_device *dev, bool kept, cs_unnamed_want want)
{
	/* And never on an index short of what the platter holds: a segment it names nothing in may
	 * hold a live chunk it could not take. On replay only to give the checkpoint up for what the
	 * walk finds (#375), and not while a checkpoint is in flight: its root, landing after the
	 * free, would name the freed segments' chunks again. */
	bool unroot = want == CS_UNNAMED_UNROOT && dev->ckpt_live;
	if ((dev->ckpt_live && (!unroot || dev->ckpt_inflight)) || dev->read_only || dev->failed ||
	    dev->index_short || !unnamed_wanted(dev, want) || !cs_unnamed_may_free(dev))
		return 0;
	dev->unnamed_walks++;

	/* What waits for its delete, as a set: up to CS_DELETES_KEPT_MAX ids, looked up once an
	 * index entry. */
	cs_index waiting;
	bool have_waiting = kept && dev->n_dels_kept;
	if (have_waiting) {
		cs_index_init(&waiting, dev->n_dels_kept, 0);
		for (uint32_t i = 0; i < dev->n_dels_kept; i++)
			(void)cs_index_put(&waiting, &dev->dels_kept[i], 0, 0);
	}

	/* The chunks the index names in each segment, but those waiting for their delete, and the
	 * bytes of those that wait. An entry outside every segment names none. */
	uint64_t count = dev->segtab.count;
	uint64_t *named = iso_xcalloc((size_t)(count ? count : 1), sizeof *named);
	uint64_t *waits = iso_xcalloc((size_t)(count ? count : 1), sizeof *waits);
	uint64_t *wait_bytes = iso_xcalloc((size_t)(count ? count : 1), sizeof *wait_bytes);
	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	cs_index_item batch[128];
	size_t got;
	while ((got = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < got; i++) {
			uint64_t seg;
			if (!cs_geom_seg_of_block(&dev->geom, batch[i].blk, &seg) || seg >= count)
				continue;
			cs_chunk_id id;
			cs_id_from_parts(&id, batch[i].id_hi, batch[i].id_lo);
			if (have_waiting && cs_index_get(&waiting, &id, NULL, NULL)) {
				waits[seg]++;
				wait_bytes[seg] += batch[i].len;
			} else {
				named[seg]++;
			}
		}
	}

	/* A segment goes only when the index and its live count agree that nothing in it is live
	 * -- nothing named, and no byte counted but those whose delete waits (review of 28i, H1).
	 * The two disagree when the index is what is short: one loaded from a checkpoint into a
	 * smaller `max_index_bytes`, or past an entry the load rejected, names nothing in a segment
	 * whose count, loaded with it, still holds the chunk -- the segment the collector holds
	 * (#213). Nor one the collector holds or has deferred, which every victim chooser passes
	 * over (CS_SEG_F_GC_PASS). */
	unnamed_seg *order = iso_xmalloc((size_t)(count ? count : 1) * sizeof *order);
	uint64_t n = 0, kept_seq = UINT64_MAX;
	for (uint64_t s = 0; s < count; s++) {
		const cs_segtab_slot *e = &dev->segtab.seg[s];
		if (e->seg_type != CS_SEG_DATA)
			continue;
		if (s == dev->head_seg || named[s] || e->live_bytes != wait_bytes[s] ||
		    (e->flags & CS_SEG_F_GC_PASS)) {
			kept_seq = ISO_MIN(kept_seq, e->seg_seq);
			continue;
		}
		order[n++] = (unnamed_seg){ .seq = e->seg_seq, .seg = s };
	}
	qsort(order, (size_t)n, sizeof *order, unnamed_cmp);
	/* The safe ones (#377): those older than every data segment that stays, the oldest of the
	 * order. Whatever record one of their tombstones deleted is older still, so in the order
	 * too, and goes before it -- the walk stops at its first failure, never past a gap. */
	uint64_t safe = 0;
	while (safe < n && order[safe].seq < kept_seq)
		safe++;
	/* Nothing is given up, and nothing flushed, for a walk whose first free would not be made.
	 * On replay that first free asks the room whatever its order (review of #375, F1): the
	 * checkpoint's cost -- the next open scans every segment -- is paid only for room the
	 * device still lacks, never for a host-full answer a measurement has yet to turn over
	 * after another device on the filesystem gave the room back. */
	if (n > 0 && !unnamed_more(dev, want, safe > 0 && !unroot))
		n = 0;

	/* Nothing is copied out of what goes here, but what was copied *from* it may not be on the
	 * platter yet (#376): a collection the filesystem refused part way leaves its victim's live
	 * chunks named at copies no flush has covered, and the victim is one of these as soon as the
	 * rest of it waits for deletes; an overwrite or a repair takes a chunk's count off its old
	 * segment before its group commit's flush. A zeroed header and punched blocks can reach the
	 * platter before those copies do -- a journalled punch, a delayed allocation -- and a power
	 * cut would keep the free and lose them. So the copies first, as gc_finish has them: one
	 * flush before the first free, and none when there is nothing to free. Under the device lock,
	 * as the invalidate's: a rare path, whose callers (the open, a collection's start, a refused
	 * one) have no collection to let go of. A flush that fails fail-stops the device, and nothing
	 * goes.
	 *
	 * On replay (#375) the device is taken off it first, by cs_ckpt_invalidate_for: the stale root
	 * written zero, a flush, the live root written zero, a flush (#423) -- the second of which is
	 * also the flush before the first free. The open replays from a root, and a segment freed in
	 * its walk would end the walk there and lose every record after it, while one older than its
	 * head would leave its index naming chunks that are gone; so both roots are zero on the
	 * platter before anything goes. A power cut before the second flush leaves the live root (the
	 * stale one zero or not) and every segment; after it, the open scans. The sequence is that
	 * function's and not copied here: a copy of the one-flush order it replaced never zeroed the
	 * live root at all once #423 split it (#625). Nothing is given up for a walk that
	 * found nothing, and a root the filesystem refuses to clear (copy-on-write, #206), a failed
	 * flush or a failed write frees nothing. Both flushes carry all the device appended since its
	 * last one, under the device lock (review F7): accepted, as for the off-replay flush, for a
	 * path taken once per host-full episode on replay -- the device is then off replay, and every
	 * later walk is the off-replay one. The lock is held throughout, so neither gap can see the
	 * device made read-only or fail-stopped by another thread. */
	if (n > 0 && unroot) {
		if (cs_ckpt_invalidate_for(dev, "the filesystem holding it is full and only segments of "
						"chunks whose deletes wait for room can be freed, which "
						"only a scan can follow (#375)") != ISO_OK)
			n = 0;
	} else if (n > 0) {
		iso_err frc = cs_io_flush(dev->io);
		if (frc != ISO_OK) {
			cs_fail(dev, frc, "flushing the device before freeing segments without a copy");
			n = 0;
		}
	}

	uint64_t freed = 0, dropped = 0;
	for (uint64_t k = 0; k < n && (k == 0 || unnamed_more(dev, want, k < safe)); k++) {
		uint64_t seg = order[k].seg;
		if (release_segment(dev, seg) != ISO_OK)
			break;
		freed++;
		dev->stats.segments_freed_bare++;
		if (!waits[seg])
			continue;
		/* Its chunks are gone with it, each one a delete that was waiting: done, both. */
		uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
		uint64_t end = cs_geom_seg_end_block(&dev->geom, seg);
		for (uint32_t i = 0; i < dev->n_dels_kept; i++) {
			uint64_t blk;
			if (!cs_index_get(&dev->index, &dev->dels_kept[i], &blk, NULL) || blk < first ||
			    blk >= end)
				continue;
			cs_trash_forget(dev, &dev->dels_kept[i]);
			cs_index_del(&dev->index, &dev->dels_kept[i]); /* (the free took its count) */
			dev->stats.deletes++;
			dropped++;
			dev->dels_kept[i] = dev->dels_kept[--dev->n_dels_kept];
			i--;
		}
	}
	/* And a delete kept twice -- asked again while it waited -- whose chunk has just gone with its
	 * segment: done too, or it would wait for a chunk the device no longer holds (review of
	 * 28i, L1). */
	for (uint32_t i = 0; dropped && i < dev->n_dels_kept; i++) {
		if (cs_index_get(&dev->index, &dev->dels_kept[i], NULL, NULL))
			continue;
		dev->dels_kept[i] = dev->dels_kept[--dev->n_dels_kept];
		i--;
	}
	free(order);
	free(named);
	free(waits);
	free(wait_bytes);
	if (have_waiting)
		cs_index_destroy(&waiting);

	/* Taken after the walk: one that freed nothing moved nothing it went by but the room its
	 * probe noted. */
	dev->unnamed_none = !freed;
	if (dev->unnamed_none) {
		uint64_t key[CS_UNNAMED_KEY];
		unnamed_key(dev, key);
		memcpy(dev->unnamed_none_key, key, sizeof key);
	}
	if (freed) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: freed %llu segments no live chunk is in%s, without copying "
			 "anything: %llu of %llu segments free (#317)",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)freed,
			 dropped ? ", but chunks waiting for their delete, which are gone with them" : "",
			 (unsigned long long)cs_segtab_allocatable(&dev->segtab),
			 (unsigned long long)count);
	}
	return freed;
}

/* ------------------------------------------------------------------ a collection, step by step */

/* The collection ends, whichever way: its buffers go, and the next step begins another. What it
 * copied stays copied -- the index names the copies -- and a victim it did not free stays a data
 * segment holding what was not, as a crash between two batches would leave it. */
static void gc_end(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	free(g->recs);
	free(g->sweep);
	free(g->scan);
	iso_aligned_free(g->buf);
	iso_aligned_free(g->hdr_buf);
	memset(g, 0, sizeof *g);
	dev->collecting = false;
	dev->gci_pinned = false; /* its entry goes with the roots now, like any finished one's */
}

/* What reclaim does on a full filesystem (#374): free, without copying anything or writing any
 * record, every segment no live chunk is in -- or none but chunks whose delete waits for room to
 * write its tombstone -- for a free that needs room it has not freed yet never comes. A collected
 * victim's copies, its segment-free record and a checkpoint are all appends, and the filesystem
 * refuses each of them alike; zeroing a header the file already holds, and handing its blocks back,
 * it never refuses. Only off replay (cs_free_unnamed): the next open scans -- or, with
 * CS_UNNAMED_UNROOT, on replay too, the device then taken off it first (#375). Whether it freed
 * any, and the bytes in `*freed_bytes`. The device lock must be held. */
static bool host_free_bare(cs_device *dev, uint64_t *freed_bytes, cs_unnamed_want want)
{
	uint64_t used_before = dev->segtab.used_blocks;
	if (!cs_free_unnamed(dev, true, want))
		return false;
	if (freed_bytes)
		*freed_bytes = (used_before - dev->segtab.used_blocks) * (uint64_t)dev->geom.block_size;
	return true;
}

/* A collection the filesystem refused room for (#374): its copies, or its segment-free record.
 * Six devices on one filesystem each measure the whole of its room, so the reserve each believes it
 * keeps for collection is the others' too, and their tombstones can eat it; then every victim's
 * copy or free record is refused, the victims stay, and nothing is ever freed -- though wholly
 * dead segments stand by. So the device comes off replay -- the #214 trade: an open before the
 * next checkpoint scans, and a deleted chunk may come back until the orphan sweep, never a live
 * one lost -- and frees bare what it can. ISO_OK when it freed something (the collection counted
 * as one), else `rc`; `*long_hold` when the index was walked. The device lock must be held, and
 * the collection already ended. */
static iso_err gc_refused(cs_device *dev, iso_err rc, uint64_t *freed_bytes, bool *long_hold)
{
	if (rc != ISO_ERR_FULL || !dev->host_full || dev->failed || dev->read_only)
		return rc;
	if (dev->ckpt_live && cs_ckpt_invalidate_for(dev, "the filesystem holding it refused room "
							  "for what collecting a segment writes "
							  "(#374)") != ISO_OK)
		return rc;
	*long_hold = true;
	if (host_free_bare(dev, freed_bytes, CS_UNNAMED_HOST))
		return ISO_OK;
	return dev->failed ? dev->fail_reason : rc; /* (a failed flush before the free, #376) */
}

/* A device below its line whose every segment is too live to be worth a copy (#340), said once as
 * it starts and once as it ends: the collector asks again at every kick, and finding the same
 * answer is not news. The device lock must be held. */
static void live_full_say(cs_device *dev, bool full)
{
	if (full == dev->gc_live_full)
		return;
	dev->gc_live_full = full;
	char uuid[ISO_UUID_STR_LEN];
	iso_uuid_format(uuid, &dev->geom.dev_uuid);
	if (full)
		LOG_WARN("chunkstore %s: below its collection line and full of live data -- no segment "
			 "would give back an eighth of itself for its copy -- so nothing is collected; "
			 "it takes puts up to its put line. Delete data or add devices to make room",
			 uuid);
	else
		LOG_INFO("chunkstore %s: a segment is worth collecting again", uuid);
}

static uint64_t hold_take(cs_device *dev, bool first);
static void hold_give(cs_device *dev, uint64_t from);
static void hold_give_long(cs_device *dev, uint64_t from);

/*
 * gc_ckpt_reopen_ahead
 *		Open the log's next segment ahead of need again once the begin's checkpoint has
 *		landed, and have its header flushed with the device let go (plan 3b z0).
 *
 * A checkpoint is the one writer in the begin that takes the segment held for the next roll: the
 * clean allocator hands it out last, so it does when it is the last free segment, the reserve,
 * which is exactly where a small device's collection starts. The old payload's segments come back
 * only at the land, so nothing could be opened ahead before the second flush; left to the copies,
 * the collector's first roll opened one fresh and flushed it with the device held -- 208 ms in
 * the tier-2 collector pair's checkpoint scenario, 2 of 2 runs. Nothing else in the begin drops
 * the ahead (cs_open_segment is the only place it is dropped, and only a checkpoint or a test's
 * roll reaches it here); a put's roll between the holds uses it and opens the next, covered by the
 * group commit as any other.
 *
 * Entered and left with a hold open at `*from`, as gc_checkpoint is (a different one when it
 * flushed). Does nothing when an ahead is already open or none can be (no free segment left; a
 * failed header write has fail-stopped the device, whose reason is returned). A failed flush
 * fail-stops the device. The flush is counted (cs_flush_begin under the lock), so it covers the
 * header for the roll that uses it.
 */
static iso_err gc_ckpt_reopen_ahead(cs_device *dev, uint64_t *from)
{
	if (dev->ahead_valid)
		return ISO_OK;
	cs_open_ahead(dev);
	if (!dev->ahead_valid)
		return dev->failed ? dev->fail_reason : ISO_OK;
	uint64_t gen = cs_flush_begin(dev);
	hold_give(dev, *from);
	iso_err rc = cs_io_flush(dev->io);
	*from = hold_take(dev, false);
	cs_flush_end(dev, gen, rc);
	if (rc != ISO_OK) {
		cs_fail(dev, rc, "flushing the header of a segment opened ahead for the collector");
		return rc;
	}
	return ISO_OK;
}

/* The begin's checkpoint (#341): its payload written and every field of its root fixed in the
 * begin's hold, then the device let go for each of its two flushes, the root written in the hold
 * between them -- where it was one hold with both flushes in it, every put, read and tick of the
 * device waiting out two fsyncs. Entered with a hold open at `*from` and left with one open there
 * (a different one when the checkpoint got as far as its first flush). `gc_test_ckpt` is called
 * with the lock let go before each flush. */
static iso_err gc_checkpoint(cs_device *dev, uint64_t *from)
{
	cs_ckpt_flight f;
	iso_err rc = cs_ckpt_prepare(dev, true, &f);
	if (rc != ISO_OK)
		return rc;
	for (int stage = 0;; stage++) {
		/* Counted (plan 3b z0): begun here, under the lock, so it covers an ahead segment's
		 * header written before it, as gc_flush_let_go's does. */
		uint64_t gen = cs_flush_begin(dev);
		/* The first hold is the index's size; the second is a root block's. */
		if (stage == 0)
			hold_give_long(dev, *from);
		else
			hold_give(dev, *from);
		if (dev->gc_test_ckpt)
			dev->gc_test_ckpt(dev, dev->gc_test_user, stage);
		iso_err frc = cs_io_flush(dev->io);
		*from = hold_take(dev, false);
		cs_flush_end(dev, gen, frc);
		if (stage == 1) {
			rc = cs_ckpt_land(dev, &f, frc);
			return rc == ISO_OK ? gc_ckpt_reopen_ahead(dev, from) : rc;
		}
		rc = cs_ckpt_root_write(dev, &f, frc);
		if (rc != ISO_OK)
			return rc;
	}
}

/* The begin's way off replay when no checkpoint can be written (#341): the stale root written zero
 * in the begin's hold, the device let go for its flush, the live root written zero in the hold
 * after, let go again for that one's flush -- a hold with a flush in it was every put, read and
 * tick of the device waiting out an fsync -- and the device taken off replay in the last hold. The
 * flush between the two roots keeps a power cut from leaving the stale root alone (#423).
 * Entered and left as gc_checkpoint is; `gc_test_ckpt` is called in the stale root's gap with
 * stage 2 and in the live root's with stage 3. */
static iso_err gc_unroot(cs_device *dev, uint64_t *from)
{
	iso_err rc = cs_ckpt_unroot_write(dev);
	if (rc != ISO_OK)
		return rc;
	for (int stage = 2;; stage++) {
		uint64_t gen = cs_flush_begin(dev); /* counted, as gc_checkpoint's (plan 3b z0) */
		if (stage == 2)
			hold_give_long(dev, *from);
		else
			hold_give(dev, *from);
		if (dev->gc_test_ckpt)
			dev->gc_test_ckpt(dev, dev->gc_test_user, stage);
		iso_err frc = cs_io_flush(dev->io);
		*from = hold_take(dev, false);
		cs_flush_end(dev, gen, frc);
		if (stage == 3)
			return cs_ckpt_unroot_land(dev, frc,
						   "no checkpoint could be written before collecting a "
						   "segment written since the last one");
		rc = cs_ckpt_unroot_live(dev, frc);
		if (rc != ISO_OK)
			return rc;
	}
}

/*
 * gc_intent_ensure
 *		Have `victim` in the durable intent list before its collection copies or frees anything,
 *		when a root is live (plan 3b-4-z6a, #1281).
 *
 * Called at the begin, and again at the finish for the collection that began with no root and
 * found one landed under it. The list is written in this hold and the device let go for its flush,
 * as gc_checkpoint has it (#341): one write and one flush on a collection's first call, nothing on
 * a later one. A full list takes a checkpoint first, two if the entries are all this root's (the
 * older slot's root may need them until a second lands), and one the device cannot write takes it
 * off replay (#214), where nothing needs the list; so does a list still full after both, and a
 * write the filesystem refuses for room (#374), since a list in a hole of an old image is the one
 * write here that can need any. A device read-only by then writes nothing: ISO_ERR_PERM.
 *
 * Entered with a hold open at `*from` and left with one open there, a different one when anything
 * was written. The caller re-checks what it holds, since the device may have been let go. A failed
 * flush fail-stops the device and is returned; so is a failed write. `gc_test_ckpt` is called with
 * the lock let go with stage 4. On the collector's thread, `gc_lock` held.
 */
static iso_err gc_intent_ensure(cs_device *dev, uint64_t victim, uint64_t seq, uint64_t *from)
{
	if (cs_gc_intent_listed(dev, victim, seq)) {
		cs_gc_intent_pin(dev, victim, seq);
		return ISO_OK;
	}
	for (int i = 0; i < 2 && dev->gci_n == CS_GC_INTENT_MAX && dev->ckpt_live; i++) {
		iso_err rc = gc_checkpoint(dev, from);
		if (dev->read_only && !dev->failed)
			return ISO_ERR_PERM;
		if (rc != ISO_OK && !dev->failed)
			rc = gc_unroot(dev, from);
		if (rc != ISO_OK)
			return rc;
	}
	/* With no root, on entry or from the checkpoints above, nothing needs the list. */
	if (!dev->ckpt_live)
		return ISO_OK;
	/* Two landings retire all but an entry stamped in a flight that rolled back, whose stamp is
	 * a root above any on the device (#1329). */
	if (dev->gci_n == CS_GC_INTENT_MAX)
		return gc_unroot(dev, from);
	/* Let go by the checkpoints, or read-only when the finish came here. */
	if (dev->failed)
		return dev->fail_reason;
	if (dev->read_only)
		return ISO_ERR_PERM;
	iso_err rc = cs_gc_intent_write(dev, victim, seq);
	if (rc == ISO_ERR_FULL && !dev->failed)
		return gc_unroot(dev, from);
	if (rc != ISO_OK)
		return rc;
	cs_gc_intent_pin(dev, victim, seq);
	/* Counted, as every flush made with the device let go: a sync beside this one must not
	 * take its own OK as proof if this one fails (#843, #1258). The pin goes first, before
	 * anything lets the device go (#1306). */
	uint64_t gen = cs_flush_begin(dev);
	hold_give(dev, *from);
	if (dev->gc_test_ckpt)
		dev->gc_test_ckpt(dev, dev->gc_test_user, 4);
	rc = cs_io_flush(dev->io);
	*from = hold_take(dev, false);
	cs_flush_end(dev, gen, rc);
	if (rc != ISO_OK) {
		cs_fail(dev, rc, "flushing a collection's intent");
		return rc;
	}
	return ISO_OK;
}

/* The victim chosen at the begin, after the device was let go: still the data segment it was --
 * only the collector frees one -- or a bug, and nothing is collected. */
static iso_err gc_victim_kept(cs_device *dev, uint64_t victim, uint64_t chosen_seq)
{
	if (dev->segtab.seg[victim].seg_type == CS_SEG_DATA &&
	    dev->segtab.seg[victim].seg_seq == chosen_seq && victim != dev->head_seg)
		return ISO_OK;
	LOG_ERR("chunkstore gc: segment %llu changed while the collector's checkpoint let the "
		"device go; nothing is collected. This is a bug: report it with this line",
		(unsigned long long)victim);
	return ISO_ERR_INTERNAL;
}

/* No victim (#375): a host-full device whose deletes wait may still be on replay, where its first
 * bare free (gc_begin's, off replay) did not run, and a segment holding nothing but those chunks
 * counts as live to every victim chooser. So the walk runs there too, and the checkpoint is given
 * up only for a segment it finds to free. ISO_OK when it freed one (a collection), the device's
 * failure when its flush failed, else ISO_ERR_NOTFOUND. The device lock must be held. */
static iso_err gc_none(cs_device *dev, uint64_t *freed_bytes)
{
	if (dev->host_full && dev->ckpt_live && dev->n_dels_kept &&
	    host_free_bare(dev, freed_bytes, CS_UNNAMED_UNROOT))
		return ISO_OK;
	return dev->failed ? dev->fail_reason : ISO_ERR_NOTFOUND;
}

/* The start of a collection, in one hold but for the checkpoint a victim in the replay walk needs
 * first (gc_checkpoint, #341): what a call of the collector decided before its walk when it was one
 * hold (#317, #214, #206). ISO_OK with `*done` false when a victim was chosen; otherwise the
 * collection is over -- a bare free, or nothing to do -- and `*done` is set. The device lock must
 * be held, by the hold open at `*from`. */
static iso_err gc_begin(cs_device *dev, bool *done, uint64_t *freed_bytes, uint64_t *from)
{
	*done = true;
	end_deferrals(dev); /* before a victim is chosen, so one whose window has passed can be */

	if (dev->failed)
		return dev->fail_reason;
	if (dev->read_only)
		return ISO_ERR_PERM;

	/* Nothing free (#317, plan 28i): off replay, a segment no live chunk is in -- or none but
	 * chunks waiting for their delete -- goes back without a copy, which needs no room
	 * (cs_free_unnamed). A device that also has no head has nowhere to copy to at all, and stops
	 * there. */
	if (cs_segtab_allocatable(&dev->segtab) == 0) {
		uint64_t used_before = dev->segtab.used_blocks;
		if (cs_free_unnamed(dev, true, CS_UNNAMED_HEAD)) {
			if (freed_bytes)
				*freed_bytes = (used_before - dev->segtab.used_blocks) *
					       (uint64_t)dev->geom.block_size;
			return ISO_OK;
		}
		if (dev->failed) /* its flush before the free (#376) */
			return dev->fail_reason;
		if (!cs_geom_seg_ok(&dev->geom, dev->head_seg) ||
		    dev->segtab.seg[dev->head_seg].seg_type != CS_SEG_DATA)
			return ISO_ERR_FULL;
	}

	/* A full filesystem off replay frees bare first (#374): a victim's copies and its free record
	 * would be refused, and what needs neither goes back now. */
	if (host_free_bare(dev, freed_bytes, CS_UNNAMED_HOST))
		return ISO_OK;
	if (dev->failed) /* its flush before the free (#376) */
		return dev->fail_reason;

	/* For the host filesystem's sake (#206) when that is the only reason to collect: a device
	 * that is host-full and above its own GC line takes only a segment at most half live, the
	 * one with the most dead bytes, so what it copies fits in the host reserve and what it frees
	 * is worth the copy. Below its own line, or asked directly, the cheapest segment as ever. */
	uint64_t victim;
	bool for_host = dev->host_full && !cs_segtab_should_gc(&dev->segtab);
	if (for_host) {
		/* Not once the room would end host-full (#377): the collection is for the host's
		 * sake only, and off replay it would free a segment the bare free kept for its
		 * tombstones. */
		if (!cs_host_room_short(dev) ||
		    !cs_segtab_host_victim(&dev->segtab, dev->head_seg, &victim))
			return gc_none(dev, freed_bytes);
	} else {
		/* The same table gives the same answer (review R6): a device full of live data is
		 * asked at every kick, and each scan is the whole table under the device lock. What
		 * it said then still holds, so live_full_say is not asked either. Deletes kept since
		 * change the answer at the put line (review R8), so they count as a change. */
		cs_segtab_set_deletes_waiting(&dev->segtab, dev->n_dels_kept != 0);
		if (dev->gc_none_ns && dev->gc_none_gen == dev->segtab.gen &&
		    iso_now_ns() - dev->gc_none_ns < dev->gc_none_recheck_ns) {
			dev->stats.gc_scans_skipped++;
			return gc_none(dev, freed_bytes);
		}
		bool found = cs_segtab_gc_victim(&dev->segtab, dev->head_seg, &victim);
		/* Not full of live data while a segment worth collecting is only held or deferred: the
		 * fix is to wait, not to delete data (review R5). */
		live_full_say(dev, !found && cs_segtab_should_gc(&dev->segtab) &&
					   !cs_segtab_gc_worth_passed(&dev->segtab, dev->head_seg));
		if (!found) {
			dev->gc_none_gen = dev->segtab.gen;
			dev->gc_none_ns = iso_now_ns();
			return gc_none(dev, freed_bytes);
		}
	}

	/* Never free a segment the live checkpoint's replay walks through (#214, plan 26s). Replay
	 * starts where the checkpoint left the head and follows the segment-close chain; a segment
	 * opened since then and freed here -- header zeroed, blocks discarded -- ends that walk, and
	 * a crash before the next checkpoint loses every record after it: live chunks gone, deleted
	 * ones back. So a checkpoint goes first, which moves the walk's start to the current head.
	 * When one cannot be written, a segment older than the walk may go instead -- but only one
	 * worth collecting, at most half live: taking whatever is older, the first build copied
	 * wholly live segments while dead ones in the walk waited, and gave nothing back (review of
	 * #206). When there is none, the device comes off replay -- a crash before the next
	 * checkpoint then costs a full scan, which keeps every live chunk -- until a flush's or a
	 * close's checkpoint puts it back, and the victim goes as chosen.
	 *
	 * Decided here, at the start, though the free comes many holds later (plan 28m): a
	 * checkpoint only ever moves the walk's start on, to a head opened after every data segment,
	 * so a victim outside the walk now is outside it at its free. */
	if (dev->ckpt_live && dev->segtab.seg[victim].seg_seq >= dev->ckpt_head_seq) {
		uint64_t chosen_seq = dev->segtab.seg[victim].seg_seq;
		iso_err crc = gc_checkpoint(dev, from);
		/* Let go meanwhile: a device made read-only writes nothing more, and the victim is
		 * still the data segment chosen -- only the collector frees one -- and held to it. */
		if (dev->read_only && !dev->failed)
			return ISO_ERR_PERM;
		iso_err vrc = gc_victim_kept(dev, victim, chosen_seq);
		if (vrc != ISO_OK)
			return vrc;
		if (crc != ISO_OK && !dev->failed) {
			uint64_t older;
			bool have = for_host ? cs_segtab_host_victim_below(&dev->segtab, dev->head_seg,
									    dev->ckpt_head_seq, &older)
					     : cs_segtab_gc_victim_below(&dev->segtab, dev->head_seg,
									  dev->ckpt_head_seq, &older);
			if (have && cs_segtab_half_live(&dev->segtab, older)) {
				victim = older;
			} else {
				crc = gc_unroot(dev, from);
				if (crc != ISO_OK)
					return crc;
				if (dev->read_only && !dev->failed)
					return ISO_ERR_PERM;
				vrc = gc_victim_kept(dev, victim, chosen_seq);
				if (vrc != ISO_OK)
					return vrc;
				/* And on a full filesystem, the victim's copies would meet the same
				 * refusal as the checkpoint: off replay now, what needs no room goes
				 * back first (#374). */
				if (host_free_bare(dev, freed_bytes, CS_UNNAMED_HOST))
					return ISO_OK;
			}
		}
		if (dev->failed)
			return dev->fail_reason;
	}

	/* Step 0 (#1281): after the checkpoint or the unroot above, whichever branch ran, for
	 * the copies lie past a root just taken as much as past an old one. */
	uint64_t victim_seq = dev->segtab.seg[victim].seg_seq;
	iso_err irc = gc_intent_ensure(dev, victim, victim_seq, from);
	if (irc != ISO_OK)
		return irc;
	if (dev->read_only && !dev->failed)
		return ISO_ERR_PERM;
	irc = gc_victim_kept(dev, victim, victim_seq);
	if (irc != ISO_OK)
		return irc;

	cs_gc_state *g = &dev->gc;
	memset(g, 0, sizeof *g);
	g->active = true;
	g->phase = CS_GC_WALK;
	g->victim = victim;
	g->victim_seq = dev->segtab.seg[victim].seg_seq;
	g->live_before = dev->segtab.seg[victim].live_bytes;
	g->used_blocks = dev->segtab.seg[victim].used_blocks;
	uint64_t first = cs_geom_seg_first_block(&dev->geom, victim);
	g->used_end = first + g->used_blocks;
	/* The victim's holes are named in its header, which the walk's first scan reads with the
	 * device let go (scan_holes) and steps the cursor over: read here, in the begin's hold, it
	 * was the one read of the disk left in any hold of the collector's (#562). Whether there is
	 * a header to read is the zone table's to say, as it says for cs_seg_holes_read, which the
	 * begin called until then: an OFFLINE zone has none and its drive refuses the read, an EMPTY
	 * one holds only what a reset left. The table is read here, under the lock, since only the
	 * lock keeps it; it never asks the drive. */
	g->holes_none = cs_zone_nothing_to_read(dev, victim);
	g->cursor = first + 1;
	*done = false;
	return ISO_OK;
}

/* The walk accounts for the segment when it read every record and its copies took the live count
 * to zero; on a sound segment it always does, and the free follows. When it did not, the index is
 * swept for the rest (#213). The device lock must be held. */
static void gc_after_walk(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint64_t left = dev->segtab.seg[g->victim].live_bytes;
	if (g->walked_to >= g->used_end && !left) {
		g->phase = CS_GC_FINISH;
		return;
	}
	char what[96];
	if (g->walked_to < g->used_end)
		snprintf(what, sizeof what, "stopped at block %llu of %llu (%s)",
			 (unsigned long long)g->walked_to, (unsigned long long)g->used_end,
			 g->stopped_by == ISO_ERR_CORRUPT    ? "a damaged record header"
			 : g->stopped_by == ISO_ERR_NOTFOUND ? "no record where one should be"
							     : iso_strerr(g->stopped_by));
	else
		snprintf(what, sizeof what, "read every record");
	LOG_WARN("chunkstore gc: the walk of segment %llu %s and left %llu bytes counted "
		 "live; sweeping the index for the records it still names there",
		 (unsigned long long)g->victim, what, (unsigned long long)left);
	dev->stats.gc_index_sweeps++;
	sweep_index(dev);
	g->phase = CS_GC_SWEEP;
}

/* Everything the index named in the segment has now been moved or dropped. A count still above
 * zero disagrees with the index, and one of the two is wrong: if it is the index, those records are
 * still on the platter and only a full scan could bring them back. So the segment is kept, and
 * never chosen again on this mount. The device lock must be held. */
static iso_err gc_after_sweep(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	uint64_t left = dev->segtab.seg[g->victim].live_bytes;
	if (!left) {
		g->phase = CS_GC_FINISH;
		return ISO_OK;
	}
	char uuid[ISO_UUID_STR_LEN];
	dev->segtab.seg[g->victim].flags |= CS_SEG_F_GC_HELD;
	dev->stats.gc_held_segments++;
	dev->stats.gc_held_seg = g->victim;
	dev->stats.gc_held_bytes = left;
	LOG_ERR("chunkstore %s: the collector left segment %llu alone: %llu "
		"bytes of it are counted live and the index names nothing more in "
		"it, so freeing it could destroy records only a full scan would "
		"find. If the index is what is wrong, chunks in it read as missing "
		"on this device: run `isopool scrub` so the cluster rebuilds "
		"them from parity. The device goes on working; the segment's space "
		"comes back when, after that, the node is stopped and `cs_tool "
		"rebuild` recounts the device from a full scan",
		iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)g->victim,
		(unsigned long long)left);
	return ISO_ERR_CORRUPT;
}

/* The log's record of the reclamation: the segment's number and incarnation, so a replay after a
 * crash knows its contents are gone even if the header rewrite never landed. */
static iso_err gc_log_segfree(cs_device *dev)
{
	cs_gc_state *g = &dev->gc;
	cs_segfree_payload freed = { .freed_seg_no = g->victim, .freed_seg_seq = g->victim_seq };
	cs_rec_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.rec_type = CS_REC_SEGFREE;
	hdr.codec = ISO_COMPRESS_NONE;
	hdr.uncompressed_len = sizeof freed;
	hdr.written_ns = cs_clock_ns();
	iso_hash h;
	iso_hash_buf(&h, &freed, sizeof freed);
	memcpy(hdr.hash, h.b, ISO_HASH_LEN);

	dev->collecting = true; /* the one writer a roll lets into the last free segment (#317) */
	iso_err rc = cs_log_append(dev, &hdr, &freed, sizeof freed, NULL);
	dev->collecting = false;
	return rc;
}

static iso_err gc_still(cs_device *dev);

/* The end of a collection: the copies on the platter, the free recorded in the log and on the
 * platter, and the segment given back -- **in three holds, the flushes between them with the
 * device let go** (review of 28m, F1). The first flush writes back every copy the collection made
 * and nothing else has flushed yet -- 77 MB of a 30%-live 256 MiB victim, half a second of a
 * drive -- and the second the segment-free record; held across them, every put, read and tick of
 * the device waited out two fsyncs, which is the stall this record is about, back at the end. A
 * flush is what `cs_sync` does without `dev->lock` (plan 20c), so this is no new kind of thing:
 * only writes that landed before it began are covered by it, and those are the only ones the
 * order needs -- the copies before the free record, the free record before the header it voids.
 *
 * Entered with a hold open at `*from` and returns with one open at `*from` (a different one), so
 * the caller's bookkeeping is the same whichever way this ends. `gc_test_finish` is called with
 * the lock let go at the three points a crash can fall between: before the first flush (copies
 * written, not flushed), between the free record and its flush, and after it, before the header
 * is voided. */
/* One flush of the finish, with the device let go: the hold ends, the seam (if any) runs, the
 * flush is made, and a new hold begins -- in which a failed flush fail-stops the device and the
 * collection is checked to still be the one that was left. */
static iso_err gc_flush_let_go(cs_device *dev, uint64_t *from, int stage, const char *what)
{
	uint64_t gen = cs_flush_begin(dev); /* it covers an ahead segment's header (plan 3b z0) */
	hold_give(dev, *from);
	if (dev->gc_test_finish)
		dev->gc_test_finish(dev, dev->gc_test_user, stage);
	iso_err rc = cs_io_flush(dev->io);
	*from = hold_take(dev, false);
	cs_flush_end(dev, gen, rc);
	if (rc != ISO_OK) {
		cs_fail(dev, rc, what);
		return rc;
	}
	return gc_still(dev);
}

static iso_err gc_finish(cs_device *dev, uint64_t *from, uint64_t *freed_bytes)
{
	cs_gc_state *g = &dev->gc;

	/* A collection that began with no root and found one landed under it (#1281). The
	 * step looked at the victim in this hold (gc_still); the ensure may let the device go. */
	iso_err rc = gc_intent_ensure(dev, g->victim, g->victim_seq, from);
	if (rc == ISO_OK)
		rc = gc_still(dev);
	if (rc != ISO_OK)
		return rc;

	/* The copies must be on the platter before the original is declared free. */
	rc = gc_flush_let_go(dev, from, 0, "flushing evacuated records");
	if (rc != ISO_OK)
		return rc;

	/* Record the reclamation in the log, and have it on the platter before the header it voids is
	 * rewritten. */
	rc = gc_log_segfree(dev);
	if (rc != ISO_OK)
		return rc;
	rc = gc_flush_let_go(dev, from, 1, "flushing a segment-free record");
	if (rc != ISO_OK)
		return rc;

	if (dev->gc_test_finish) {
		hold_give(dev, *from);
		dev->gc_test_finish(dev, dev->gc_test_user, 2);
		*from = hold_take(dev, false);
		rc = gc_still(dev);
		if (rc != ISO_OK)
			return rc;
	}

	rc = release_segment(dev, g->victim);
	if (rc != ISO_OK)
		return rc;

	uint64_t reclaimed = g->used_blocks * (uint64_t)dev->geom.block_size;
	dev->stats.gc_runs++;
	dev->stats.gc_bytes_moved += g->copied_bytes;
	dev->stats.gc_segments_freed++;
	if (freed_bytes)
		*freed_bytes = reclaimed;

	LOG_DEBUG("chunkstore gc: freed segment %llu, moved %zu records (%llu bytes) that were "
		  "%llu bytes live, reclaimed %llu bytes",
		  (unsigned long long)g->victim, g->copied, (unsigned long long)g->copied_bytes,
		  (unsigned long long)g->live_before, (unsigned long long)reclaimed);
	return ISO_OK;
}

/* A hold of the collector's, timed for `gc_holds` and `gc_hold_max_ns`: the first of a step taken
 * as anyone's, the others after whoever is already waiting (17i-6b's hand-over), so a request on
 * the device waits for one hold at most. */
static uint64_t hold_take(cs_device *dev, bool first)
{
	if (first)
		cs_dev_lock(dev);
	else
		(void)cs_dev_lock_after_waiters(dev, CS_HANDOFF_MAX_NS);
	cs_gc_state *g = &dev->gc;
	if (g->io_bytes) {
		iso_rate_note_busy(&dev->io->read_rate, g->io_bytes, g->io_ns, iso_now_ns());
		g->io_bytes = g->io_ns = 0;
	}
	return iso_now_ns();
}

/*
 * hold_give
 *		End an ordinary hold begun at `from`: count it, raise the maxima, let the device go.
 *
 * `gc_hold_max_ns` is the whole hold, and the one the stall bounds hold the collector to.
 * `gc_hold_rest_max_ns` was the hold less its longest read of the victim and
 * `gc_hold_read_max_ns` that read (#562), a diagnosis of the holds a slow read made long. No
 * hold reads the victim since the reads left it (scan_holes, scan_headers, batch_fetch), so the
 * rest is the hold and the read stays 0; the series stay, at 0, for what reads them. NOTE: a read
 * put back in a hold shows only in `gc_hold_max_ns`, which the #562 tests bound.
 */
static void hold_give(cs_device *dev, uint64_t from)
{
	uint64_t held = iso_now_ns() - from;
	dev->stats.gc_holds++;
	if (held > dev->stats.gc_hold_max_ns)
		dev->stats.gc_hold_max_ns = held;
	if (held > dev->stats.gc_hold_rest_max_ns)
		dev->stats.gc_hold_rest_max_ns = held;
	cs_dev_unlock(dev);
}

/* The same for the two holds that can be the size of the index and not a batch: the begin (a
 * checkpoint of the whole index before a victim in the replay walk, #214, or the unnamed-chunk
 * walk, 28i) and the index sweep (#213). One that took no longer than a batch's hold may (twice
 * its bound) is an ordinary hold; a longer one is counted apart, so that `gc_hold_max_ns` is the
 * longest of the holds the bound is about and what is not bounded is seen for what it is. */
static void hold_give_long(cs_device *dev, uint64_t from)
{
	uint64_t held = iso_now_ns() - from;
	if (held <= 2 * dev->gc_hold_ns) {
		hold_give(dev, from);
		return;
	}
	dev->stats.gc_long_holds++;
	if (held > dev->stats.gc_long_hold_max_ns)
		dev->stats.gc_long_hold_max_ns = held;
	cs_dev_unlock(dev);
}

/* Whether the collection can go on: a device that fail-stopped between two holds writes nothing
 * again. The victim cannot have changed -- only the collector frees a data segment -- and is held
 * to that. The device lock must be held. */
static iso_err gc_still(cs_device *dev)
{
	const cs_gc_state *g = &dev->gc;
	if (dev->failed)
		return dev->fail_reason;
	/* A check, not an assertion: a collection that has lost its victim would copy and then free
	 * the wrong segment, and a release build has no assertion to stop it. */
	if (dev->segtab.seg[g->victim].seg_type != CS_SEG_DATA ||
	    dev->segtab.seg[g->victim].seg_seq != g->victim_seq || g->victim == dev->head_seg) {
		LOG_ERR("chunkstore gc: segment %llu is no longer the one the collection began on "
			"(a data segment of incarnation %llu, not the head); the collection is dropped "
			"and nothing is freed. This is a bug: report it with this line",
			(unsigned long long)g->victim, (unsigned long long)g->victim_seq);
		return ISO_ERR_INTERNAL;
	}
	return ISO_OK;
}

/* One step, `gc_lock` held. */
static iso_err gc_step_locked(cs_device *dev, bool *done, uint64_t *freed_bytes)
{
	cs_gc_state *g = &dev->gc;
	*done = false;
	if (freed_bytes)
		*freed_bytes = 0;

	if (!g->active) {
		uint64_t from = hold_take(dev, true);
		iso_err rc = gc_begin(dev, done, freed_bytes, &from);
		hold_give_long(dev, from);
		return rc;
	}

	/* The walk's headers are read before its hold, not in it (#562). The phase and the walk's
	 * state are written under both locks, so `gc_lock` alone may read them. */
	if (g->phase == CS_GC_WALK && !g->walked) {
		scan_headers(dev);
		if (dev->gc_test_scanned)
			dev->gc_test_scanned(dev, dev->gc_test_user);
	}

	uint64_t from = hold_take(dev, false);
	iso_err rc = gc_still(dev);
	if (rc == ISO_OK && g->phase == CS_GC_WALK && g->walked) {
		gc_after_walk(dev);
		if (g->phase == CS_GC_SWEEP) {
			/* The sweep was this hold's work. */
			hold_give_long(dev, from);
			return ISO_OK;
		}
	}
	if (rc == ISO_OK && g->phase == CS_GC_SWEEP && g->sweep_at == g->sweep_n)
		rc = gc_after_sweep(dev);
	bool long_hold = false;
	if (rc == ISO_OK && g->phase == CS_GC_FINISH) {
		rc = gc_finish(dev, &from, freed_bytes);
		gc_end(dev);
		if (rc != ISO_OK)
			rc = gc_refused(dev, rc, freed_bytes, &long_hold);
		long_hold ? hold_give_long(dev, from) : hold_give(dev, from);
		*done = true;
		return rc;
	}
	if (rc == ISO_OK && g->phase == CS_GC_WALK)
		walk_batch(dev);
	else if (rc == ISO_OK)
		sweep_batch(dev);
	if (rc != ISO_OK || !g->n_recs) {
		if (rc != ISO_OK) {
			gc_end(dev);
			*done = true;
		}
		hold_give(dev, from);
		return rc;
	}
	hold_give(dev, from);

	/* The records are read and checked with the lock let go; whether each is still the one
	 * the index names is asked again in the copy's hold. */
	iso_err fetched = batch_fetch(dev);
	if (fetched == ISO_OK)
		batch_check(dev);
	if (dev->gc_test_between)
		dev->gc_test_between(dev, dev->gc_test_user);

	from = hold_take(dev, false);
	rc = gc_still(dev);
	if (rc == ISO_OK && fetched != ISO_OK) {
		rc = batch_refused(dev);
		gc_end(dev);
		*done = true;
		hold_give(dev, from);
		return rc;
	}
	if (rc == ISO_OK)
		rc = batch_copy(dev);
	if (rc != ISO_OK) {
		gc_end(dev);
		*done = true;
		rc = gc_refused(dev, rc, freed_bytes, &long_hold);
	}
	long_hold ? hold_give_long(dev, from) : hold_give(dev, from);
	return rc;
}

iso_err cs_gc_step(cs_device *dev, bool *done, uint64_t *freed_bytes)
{
	pthread_mutex_lock(&dev->gc_lock);
	iso_err rc = gc_step_locked(dev, done, freed_bytes);
	pthread_mutex_unlock(&dev->gc_lock);
	return rc;
}

iso_err cs_gc_run(cs_device *dev, uint64_t *freed_bytes)
{
	pthread_mutex_lock(&dev->gc_lock);
	bool done = false;
	iso_err rc;
	do
		rc = gc_step_locked(dev, &done, freed_bytes);
	while (!done);
	pthread_mutex_unlock(&dev->gc_lock);
	return rc;
}

/* ------------------------------------------------------------------ the collector's thread */

/* How long the collector sleeps unkicked, unless its options say, before it asks the device whether
 * it needs it. */
#define CS_GC_IDLE_NS (1000ull * 1000000ull)

/* One collection to its end, between the steps of which a stop ends it where it is. On the
 * collector's thread. Returns whether it ended (and so `*rc`, `*freed` say how). */
static bool gc_collect_one(cs_device *dev, iso_err *rc, uint64_t *freed)
{
	pthread_mutex_lock(&dev->gc_lock);
	bool done = false;
	do
		*rc = gc_step_locked(dev, &done, freed);
	while (!done && !atomic_load(&dev->gc_stop));
	pthread_mutex_unlock(&dev->gc_lock);
	return done;
}

static void *gc_thread(void *arg)
{
	cs_device *dev = arg;
	iso_log_set_thread_name("gc");
	for (;;) {
		pthread_mutex_lock(&dev->gc_wake);
		if (!dev->gc_kicked && !atomic_load(&dev->gc_stop)) {
			struct timespec until;
			clock_gettime(CLOCK_MONOTONIC, &until);
			uint64_t ns = (uint64_t)until.tv_nsec +
				      (dev->gc_opts.idle_ns ? dev->gc_opts.idle_ns : CS_GC_IDLE_NS);
			until.tv_sec += (time_t)(ns / ISO_NS_PER_SEC);
			until.tv_nsec = (long)(ns % ISO_NS_PER_SEC);
			while (!dev->gc_kicked && !atomic_load(&dev->gc_stop) &&
			       pthread_cond_timedwait(&dev->gc_wake_cv, &dev->gc_wake, &until) == 0)
				;
		}
		dev->gc_kicked = false;
		cs_gc_opts opts = dev->gc_opts;
		pthread_mutex_unlock(&dev->gc_wake);
		if (atomic_load(&dev->gc_stop))
			break;

		/* The trash (plan 28z-v) is the collector's, not the scrubber's: a node may run with
		 * the scrub off, and what is due must still be counted, for the leader to confirm
		 * (plan 28z-vii: the step frees nothing). A few bounded steps a wake while a walk is
		 * part done; nothing trashed is one test. */
		for (unsigned k = 0; k < CS_TRASH_STEPS && !atomic_load(&dev->gc_stop); k++) {
			bool again = false;
			if (cs_trash_step(dev, cs_clock_ns(), CS_TRASH_SAVE_NS, &again) !=
				    ISO_OK ||
			    !again)
				break;
		}

		if (!cs_gc_needed(dev))
			continue;
		iso_err rc = ISO_OK;
		uint64_t freed = 0;
		if (gc_collect_one(dev, &rc, &freed) && opts.on_done)
			opts.on_done(opts.user, rc, freed);
	}
	return NULL;
}

void cs_gc_init(cs_device *dev)
{
	pthread_mutex_init(&dev->gc_lock, NULL);
	pthread_mutex_init(&dev->gc_wake, NULL);
	pthread_condattr_t ca;
	pthread_condattr_init(&ca);
	pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
	pthread_cond_init(&dev->gc_wake_cv, &ca);
	pthread_condattr_destroy(&ca);
	atomic_init(&dev->gc_stop, false);
}

void cs_gc_fini(cs_device *dev)
{
	cs_gc_stop(dev);
	/* No collector can step any more: what a stepping caller left half done goes. */
	pthread_mutex_lock(&dev->gc_lock);
	cs_dev_lock(dev);
	gc_end(dev);
	cs_dev_unlock(dev);
	pthread_mutex_unlock(&dev->gc_lock);
	pthread_mutex_destroy(&dev->gc_lock);
	pthread_mutex_destroy(&dev->gc_wake);
	pthread_cond_destroy(&dev->gc_wake_cv);
}

iso_err cs_gc_start(cs_device *dev, const cs_gc_opts *opts)
{
	pthread_mutex_lock(&dev->gc_wake);
	if (dev->gc_running) {
		pthread_mutex_unlock(&dev->gc_wake);
		return ISO_ERR_BUSY;
	}
	if (opts)
		dev->gc_opts = *opts;
	else
		memset(&dev->gc_opts, 0, sizeof dev->gc_opts);
	dev->gc_kicked = false;
	atomic_store(&dev->gc_stop, false);
	int e = pthread_create(&dev->gc_tid, NULL, gc_thread, dev);
	dev->gc_running = e == 0;
	pthread_mutex_unlock(&dev->gc_wake);
	if (e) {
		errno = e; /* pthread_create says why in its result, the caller's log in errno */
		return ISO_ERR_INTERNAL;
	}
	if (opts && opts->thread_name[0])
		(void)pthread_setname_np(dev->gc_tid, opts->thread_name); /* a name, not a reason
									    to fail */
	return ISO_OK;
}

void cs_gc_stop(cs_device *dev)
{
	pthread_mutex_lock(&dev->gc_wake);
	bool running = dev->gc_running;
	if (running) {
		atomic_store(&dev->gc_stop, true);
		pthread_cond_signal(&dev->gc_wake_cv);
	}
	pthread_mutex_unlock(&dev->gc_wake);
	if (!running)
		return;
	pthread_join(dev->gc_tid, NULL);
	pthread_mutex_lock(&dev->gc_wake);
	dev->gc_running = false;
	pthread_mutex_unlock(&dev->gc_wake);
}

void cs_gc_kick(cs_device *dev)
{
	pthread_mutex_lock(&dev->gc_wake);
	dev->gc_kicked = true;
	pthread_cond_signal(&dev->gc_wake_cv);
	pthread_mutex_unlock(&dev->gc_wake);
}
