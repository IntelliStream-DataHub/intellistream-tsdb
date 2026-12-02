/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_zreset.c
 *	  The reset gate: the one place a host-managed zone is reset, and what holds a zone instead.
 *
 * INTERFACE ROUTINES
 *		cs_zone_reset			- reset a FREE segment's zone, or hold it
 *		cs_zone_reset_freed		- the same, of a freed segment the release adopted
 *		cs_zone_reset_format	- a format's reset, of a device nothing has opened
 *		cs_zone_hold_scanned	- the full scan met a header it cannot take
 *		cs_zone_maintain		- one bounded step of sweep and release, the scrub's
 *		cs_zone_rebuild			- a scan, every release it allows and a root: `cs_tool rebuild`
 *		cs_zone_release_free	- free the release's state
 *
 * NOTES
 *	  On a host-managed drive a reset is the one write that destroys what is already on the
 *	  platter, all of a zone at once. A conventional device overwrites a stale segment one block
 *	  at a time; a zone goes whole, so a FREE slot the store is wrong about costs every record
 *	  behind its pointer (plan 3b-4-z5, R3). The wrong slot is not exotic: a full scan skips a
 *	  segment whose header will not read or validate, and the slot comes up FREE however many
 *	  records lie behind it.
 *
 *	  So every reset asks here, and the answer comes from the zone itself up to its write pointer
 *	  and from what the segment table persisted:
 *
 *	    reset     the zone holds at most its header (an orphan successor, a failed roll, or
 *	              nothing, where the reset does nothing, as it always did); or a
 *	              CKPT header, which on a FREE slot no live root names, since the live payload's
 *	              segments are CKPT in the table; or a DATA header of the incarnation the store
 *	              freed there (`freed_seq`: a collection whose reset a cut lost).
 *	    hold      the header will not read or validate; or it is a DATA header of an incarnation
 *	              the durable state did not free.
 *
 *	  The gate reads the header block and no more, because it runs inside cs_open_segment under
 *	  the device lock, on the put path. A slot with no freed incarnation, FREE only by a scan's
 *	  word or an older checkpoint's, over a valid DATA header therefore holds too: whether a
 *	  record of it still counts takes a walk of the zone, which is the release's. That is how a
 *	  device of the older format comes through, whose lost-reset zones cannot be told from live
 *	  ones by their slots: held at first touch, reset by the release when nothing in them counts.
 *
 *	  A held zone stays FREE, is never allocated and is never a victim. Its slot leaves the
 *	  allocatable count, so the put reserve does not admit a put that would find no candidate, and
 *	  an open that meets one takes ISO_ERR_BUSY and asks the allocator again: only "no candidate"
 *	  is a full device. The hold is written with the next root's segment table, and because an
 *	  older build would reset the zone, the root needs CS_FEAT_INCOMPAT_HELD first (cs_ckpt.c).
 *	  The holds the scan decides are made in the scan, so the first root carries them.
 *
 *	  The release, one zone at a time, on the scrub's thread and out of its byte budget:
 *
 *	    CENSUS   a header that will not validate no longer says whose records these are, and
 *	             nothing a record carries is keyed: a chunk's payload at a block boundary can
 *	             hold what parses as a record, with any incarnation it likes, which a client can
 *	             write and an image of one of our own devices stored as an object does. So the
 *	             zone is walked once for its incarnation alone, counting the blocks of every
 *	             record whose hash verifies, per incarnation, and stepping a block at a time past
 *	             anything else. A record that verifies is stepped over whole, so what a real
 *	             record's payload holds is met only where damage took that record's header, and
 *	             the real incarnation covers the rest of the zone. The incarnation with more than
 *	             half of the blocks counted is the zone's. Skipped when the header validates.
 *	    PARSE    walk the zone up to its pointer as that incarnation's alone. A block that is no
 *	             record of it is stepped over one at a time, because a rotted header took the
 *	             list of holes the walk would otherwise step by, and so is a record whose hash
 *	             fails, whose length is one more thing not to believe.
 *	    FILTER   a record counts only where a scan would index it: the newest (epoch, wseq) wins,
 *	             so a record no newer than the one the index names is dropped.
 *	    TOMBS    the records left are looked for in every tombstone still in the log, or the
 *	             release would bring back a chunk deleted since. A tombstone the collector has
 *	             taken is gone, and the chunk comes back as it does after any full scan, for the
 *	             orphan sweep. Skipped when nothing is left.
 *	    APPLY    nothing counts: flush (what superseded these records may be unflushed, #376), and
 *	             reset. Something counts: adopt the zone, as a DATA segment of that incarnation
 *	             with its records indexed and CS_SEG_F_ADOPTED, so the collector takes it first.
 *	             It then evacuates it as any victim, and its reset at the free goes through though
 *	             the header still does not validate, while the zone's pointer stands where the
 *	             walk ended (cs_zone_reset_freed, #1389): holding it again would take a
 *	             zone per adoption out of the pool until the next pass, and a scan that adopted
 *	             many ran the device out of room for its close's checkpoint. After a restart the
 *	             flag is gone, the free holds it once more, and the next release finds nothing
 *	             that counts.
 *
 *	  The zone stays held, and is tried again next scrub pass, whenever the walk could not say
 *	  what it holds: what was unknown once may read later, and the cost of waiting is one zone.
 *	  That is a block that will not read; a census with no majority; a second incarnation in a
 *	  zone in which nothing counts, unless the winner is the incarnation the store freed there,
 *	  which says every record of it is accounted for (the second reset of an adopted zone); that
 *	  includes verified records past the caps, which weigh in the census though they cannot win
 *	  it, since a scan with no header left to read leaves caps that prove nothing. And a zone with
 *	  a record that ranks above where the log stands: see Order, below.
 *
 *	  Order. A record behind a rotted header is not parsed by the scan, so the scan's next_wseq and
 *	  epoch_max can stand below it, and a write made before the release would lose to the older
 *	  record it replaced (rec_after). So a scan that holds a zone starts the log clear above
 *	  anything those zones can carry (cs_rebuild, scan_step_past_held). adopt_zone cannot do the
 *	  same: the live head's sequence must stay contiguous, a gap ending replay. The holds no scan
 *	  made come from a root that names the slot FREE, whose records are older than that root, so
 *	  a record above the log's position is out of any order the store can keep: the zone stays
 *	  held until `cs_tool rebuild`, whose scan makes room above it. A segment the scan frees past a
 *	  rewind (#1132) keeps its incarnation as `freed_seq`, so the gate resets it and never asks the
 *	  release (#1587).
 *
 *	  XXX #1588: the assumption above fails for #1132's shape after a replay. A root names S FREE,
 *	  S was opened after that root and took records, and a cut lost the close that led the log
 *	  into it; replay ends before S, nothing in S was acknowledged, and the reopened log runs at
 *	  a higher epoch, so the gate holds S and this release adopts records of an older epoch
 *	  that rank below the log. The tests are cs_zoned_a_replayed_rewind_*, KNOWN FAILING.
 *
 *	  XXX #1393: the collector's copy takes a fresh sequence, so an older record it moves
 *	  while the newer one sits in a held zone outranks that newer one in FILTER. The options are in
 *	  the plan (3b-4-z5) and the decision is the user's; the test is
 *	  cs_zoned_collector_copy_does_not_outrank_a_held_record, KNOWN FAILING.
 *
 *	  XXX TOMBS costs one header read per record of every DATA segment, per zone with a record
 *	  left, one zone at a time (review of z5, M3). Never measured on a disk: tier 2 runs on tmpfs.
 *
 *	  Concurrency. cs_zone_reset runs under dev->lock. cs_zone_maintain is entered without it, by
 *	  one thread at a time (the scrub's, or `cs_tool rebuild`), and takes it around every look at
 *	  shared state, never across a read (plan 28p). `dev->zmaint` is that thread's alone.
 *
 *	  Crash lens (#376). A hold decided is in memory: a cut re-decides from the same bytes. A hold
 *	  in a root survives. A reset runs after what freed the slot is durable: the collector's copies
 *	  and SEGFREE, a retiring checkpoint's root, a release's flush. A cut before the root that
 *	  carries `freed_seq` brings the slot back as DATA, so the gate is never asked. An adoption
 *	  writes nothing; a cut before the next root leaves the zone held, or re-held by the scan.
 *
 *	  Not here: the file-only discards in cs_host_refused and roll_into, under `dev->on_file`,
 *	  which is never true on a zoned device; the backends' own forwarding of a discard.
 *
 *	  NOTE: CENSUS decides by weight, not by proof, since no byte of a record is keyed. A client
 *	  can reach PARSE only by naming the incarnation the census chose, which it must guess, or by
 *	  covering most of the zone's verified blocks, which takes damage to most of the real record
 *	  headers with their payloads left whole. Past that a forged record is indexed like any other,
 *	  under whatever id it names, with a rank that must clear the caps and the record it replaces;
 *	  find_successor's walk past damage takes the same risk. What CENSUS rules out is what a
 *	  forged incarnation used to do: take the walk from the real records, which then read as no
 *	  records, and have them reset. A forged sequence past what the device can have drawn cannot
 *	  win the census (`seg_seq_cap`), so it cannot lift next_seg_seq either; at worst it keeps a
 *	  zone with nothing else in it held.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/log.h"

typedef enum { ZONE_RESET, ZONE_HOLD } zone_verdict;

/* One record of a zone being released. */
typedef struct {
	cs_chunk_id id;
	uint64_t block;   /* of the record's header */
	uint64_t wseq;
	uint32_t epoch;
	uint32_t len;     /* payload bytes */
	uint64_t old_blk; /* the older record the index named when filtered; 0 for none */
	bool dead;        /* a newer record or a tombstone beat it */
} zm_rec;

typedef enum { ZM_IDLE, ZM_CENSUS, ZM_PARSE, ZM_FILTER, ZM_TOMBS, ZM_APPLY } zm_phase;

/* How many incarnations the census keeps count of: a real zone has one, and only what lies in
 * payloads adds others. Past this the least counted gives way (census_tally). */
#define ZM_CENSUS_SEQS 8

/* The blocks of verified records one incarnation covers in the zone being released. */
typedef struct {
	uint64_t seq;
	uint64_t blocks;
} zm_tally;

/* The sweep's and the release's state: one thread's, see NOTES. */
struct cs_zmaint {
	zm_phase phase;
	uint64_t sweep_next; /* the segment the sweep looks at next */
	uint64_t sweep_gen;  /* segtab.gen of a look that found nothing; +1 so 0 means "none yet" */
	uint64_t pass;       /* the scrub pass a stuck flag belongs to */

	/* The zone being released. */
	uint64_t seg;
	uint64_t seq;       /* its incarnation; 0 until the header or the census says */
	uint64_t freed_seq; /* the slot's `freed_seq`, which cannot move while it is held */
	uint64_t start;     /* the first block either walk looks at */
	uint64_t at, end;   /* the walk's next block, and the block of the zone's pointer */
	uint64_t seq_cap;   /* no record past this sequence is one of this log */
	uint32_t epoch_cap; /* nor past this epoch */
	uint64_t seg_seq_cap; /* no incarnation past this is one the device has drawn */
	cs_holes holes;
	bool unread;        /* a read of the zone or of a named record failed */

	zm_tally census[ZM_CENSUS_SEQS];
	unsigned n_census;
	uint64_t census_blocks; /* of every record that verified, past the caps too */
	bool mixed;         /* the census met an incarnation besides `seq` */
	bool unsure;        /* and `seq` does not have the majority */

	/* The highest rank of a record the parse took, and whether it met any. */
	uint64_t top_wseq;
	uint32_t top_epoch;

	zm_rec *recs;       /* the zone's newest record of each id */
	size_t n, cap;
	cs_index ids;       /* id -> index into recs + 1, in `blk` */
	bool ids_live;
	size_t filter_next;

	/* The tombstone walk's place: `walk_seg` is the next segment to start. */
	uint64_t walk_seg;
	uint64_t walk_seq, walk_at, walk_end;
	cs_holes walk_holes;
};

static const char *const reset_what[CS_ZRESET_WHY_MAX] = {
	[CS_ZRESET_OPEN] = "resetting a zone before opening it",
	[CS_ZRESET_COLLECT] = "resetting a collected zone",
	[CS_ZRESET_CKPT] = "resetting the zone of a retired checkpoint",
	[CS_ZRESET_SWEEP] = "resetting a free zone the sweep found written",
	[CS_ZRESET_RELEASE] = "resetting a released zone",
};

/* Which of two records came later: the order every walk of the log goes by (cs_log.c). */
static bool rec_after(uint32_t epoch_a, uint64_t wseq_a, uint32_t epoch_b, uint64_t wseq_b)
{
	return epoch_a != epoch_b ? epoch_a > epoch_b : wseq_a > wseq_b;
}

static uint64_t seg_off(const cs_device *dev, uint64_t seg)
{
	return cs_geom_block_off(&dev->geom, cs_geom_seg_first_block(&dev->geom, seg));
}

/*
 * zone_pointer
 *		The zone's write pointer, as a byte offset, or the segment's end on a backend that keeps
 *		none, so a question about the zone's content reads all of it.
 */
static iso_err zone_pointer(cs_device *dev, uint64_t seg, uint64_t *wp)
{
	iso_err rc = cs_io_zone_wp(dev->io, seg_off(dev, seg), wp);
	if (rc == ISO_ERR_UNSUPPORTED) {
		*wp = seg_off(dev, seg) + dev->geom.segment_blocks * (uint64_t)dev->geom.block_size;
		return ISO_OK;
	}
	return rc;
}

/*
 * zone_decide
 *		The gate's table (NOTES) for the zone of `seg`, whose slot reads as `slot`.
 *
 * Reads the header block into this thread's buffer, never dev->iobuf, which cs_open_segment holds
 * a header in. `bg` says the caller has let the device lock go, so the read takes the maintenance
 * slot. `*why` says why a hold is one. Reads no shared state but what never changes.
 */
static zone_verdict zone_decide(cs_device *dev, uint64_t seg, const cs_segtab_slot *slot, bool bg,
				uint64_t adopted_wp, const char **why)
{
	const uint32_t bs = dev->geom.block_size;
	const uint64_t start = seg_off(dev, seg);
	uint64_t wp = 0;

	if (zone_pointer(dev, seg, &wp) != ISO_OK) {
		*why = "its write pointer cannot be read";
		return ZONE_HOLD;
	}
	if (wp <= start + bs)
		return ZONE_RESET; /* a header at most: nothing was ever appended behind it */

	uint8_t *hb = cs_thread_buf(bs, bs);
	iso_err rc = bg ? cs_io_read_from(dev->io, CS_IO_BG, hb, bs, start, NULL)
			: cs_io_read(dev->io, hb, bs, start);
	if (rc != ISO_OK) {
		*why = "its header will not read";
		return ZONE_HOLD;
	}
	cs_seg_header sh;
	memcpy(&sh, hb, sizeof sh);
	if (cs_validate_seg_header(&sh, &dev->geom, seg) != ISO_OK) {
		/*
		 * The release adopted this zone in this incarnation, every record up to its pointer
		 * walked and the ones that counted indexed, and the collector has moved those out and
		 * flushed the copies: nothing behind the rotted header is left to keep (NOTES, APPLY).
		 * Only while the pointer stands where the walk ended: a block it never covered is held.
		 */
		if (adopted_wp != 0 && wp == adopted_wp)
			return ZONE_RESET;
		*why = "its header does not validate";
		return ZONE_HOLD;
	}
	if (sh.seg_type == CS_SEG_CKPT)
		return ZONE_RESET; /* the slot is FREE, so no live root names it (NOTES) */
	if (slot->freed_seq != 0 && sh.seg_seq == slot->freed_seq)
		return ZONE_RESET;
	*why = "its header is of an incarnation nothing freed";
	return ZONE_HOLD;
}

/*
 * zone_apply
 *		Carry out a verdict on the FREE slot `seg`. Caller holds dev->lock.
 *
 * A reset leaves the slot's hold gone and the last freed incarnation in
 * place: a cut can lose the reset but not the root after it, and the header it finds then is the
 * one that incarnation says may go. Returns ISO_OK for a reset, ISO_ERR_BUSY for a hold (the slot is
 * marked before it returns), and a reset's error, which has fail-stopped the device; on a device
 * already stopped or read-only, the error any write gets, and nothing is reset or marked.
 */
static iso_err zone_apply(cs_device *dev, uint64_t seg, cs_zreset_why w, zone_verdict v,
			  const char *why)
{
	cs_segtab_slot *sl = &dev->segtab.seg[seg];
	const uint64_t off = seg_off(dev, seg);

	/*
	 * No check before this one reaches the reset: a put's failed flush fail-stops the device from
	 * another thread at any moment before the lock came here. A flush after a failed flush proves
	 * nothing (#376), so what superseded these records may never reach the platter.
	 */
	if (v == ZONE_RESET && dev->failed)
		return dev->fail_reason;
	if (v == ZONE_RESET && dev->read_only)
		return ISO_ERR_PERM;
	/*
	 * A zone the drive gave up on, READONLY or OFFLINE (plan 3b-4-z7b, cs_zonebad.c), is retired
	 * whole and never handed out again, so there is nothing to reset it for, and the drive would
	 * refuse the reset. Nor is it held: a hold is for the release to settle, and the release
	 * resetting this zone would meet that refusal. Out of the pool, as a hold is.
	 */
	if (sl->flags & CS_SEG_F_ZONE_BAD)
		return ISO_ERR_BUSY;
	if (v == ZONE_HOLD) {
		if (!(sl->flags & CS_SEG_F_ZONE_HELD))
			LOG_WARN("chunkstore: holding the zone of free segment %llu: %s, so it may "
				 "hold records. The scrub releases it, or `cs_tool rebuild`",
				 (unsigned long long)seg, why);
		cs_segtab_set_held(&dev->segtab, seg, true);
		return ISO_ERR_BUSY;
	}
	cs_seg_drain_readers(dev, seg);
	iso_err rc = cs_io_discard(dev->io, off,
				   dev->geom.segment_blocks * (uint64_t)dev->geom.block_size);
	cs_zone_after_reset(dev, off, rc);
	/* The refusal may be how the store learns the zone went bad since the open: the re-report
	 * above has retired it, nothing was written to it since its records were moved out or
	 * flushed, so it is out of the pool and the device has not failed (plan 3b-4-z7b). */
	if (rc != ISO_OK && (sl->flags & CS_SEG_F_ZONE_BAD))
		return ISO_ERR_BUSY;
	if (rc != ISO_OK) {
		cs_fail(dev, rc, reset_what[w]);
		return rc;
	}
	cs_segtab_set_held(&dev->segtab, seg, false);
	return ISO_OK;
}

/*
 * cs_zone_reset
 *		Reset the zone of FREE segment `seg`, or hold it, whichever its content says.
 *
 * Caller holds dev->lock, and every reset of a zone on a host-managed device comes through here
 * (a grep in the harness self-test holds it to that). `why` names the caller in a failure's text.
 * Returns ISO_OK when the zone is EMPTY now, ISO_ERR_BUSY for a hold, marked in the slot before it
 * returns, and a failed reset's error, which has fail-stopped the device as it always did. Reads
 * one block at most. A reset is on the drive when this returns and not yet durable: a cut can lose
 * it, and that is what `freed_seq` is for.
 */
iso_err cs_zone_reset(cs_device *dev, uint64_t seg, cs_zreset_why why)
{
	return cs_zone_reset_freed(dev, seg, why, 0);
}

/*
 * cs_zone_reset_freed
 *		cs_zone_reset, of a segment just freed that the release adopted (adopted_used nonzero).
 *
 * Caller holds dev->lock, has freed the slot, and has flushed every copy of what was live in it
 * (#376). `adopted_used` is the slot's used_blocks before the free, taken only while it carried
 * CS_SEG_F_ADOPTED: the extent the release walked, which adopt_zone set and nothing appends to.
 * Such a zone is reset though its header does not validate, when the write pointer stands at the
 * end of that extent, so the free does not hold it again and leave it for the next scrub pass
 * (#1389). A cut after the reset and before the next root leaves a root that names the
 * slot FREE and held and a zone the drive calls EMPTY, which the next release resets on its
 * pointer alone. Returns as cs_zone_reset.
 */
iso_err cs_zone_reset_freed(cs_device *dev, uint64_t seg, cs_zreset_why why, uint32_t adopted_used)
{
	const char *hold_why = "";
	const uint64_t adopted_wp =
		adopted_used == 0 ? 0
				  : cs_geom_block_off(&dev->geom,
						      cs_geom_seg_first_block(&dev->geom, seg) + adopted_used);
	/* A retired zone's header is not read: an OFFLINE zone refuses it (zone_apply says why). */
	if (dev->segtab.seg[seg].flags & CS_SEG_F_ZONE_BAD)
		return ISO_ERR_BUSY;
	zone_verdict v = zone_decide(dev, seg, &dev->segtab.seg[seg], false, adopted_wp, &hold_why);
	return zone_apply(dev, seg, why, v, hold_why);
}

/*
 * cs_zone_reset_format
 *		Reset segment `seg`'s zone for a format.
 *
 * Unconditional: a format is the operator's decision, already guarded by O_EXCL and `--force`
 * (z4), and there is no device yet to decide with. Returns the drive's answer.
 */
iso_err cs_zone_reset_format(cs_io *io, const cs_geom *g, uint64_t seg)
{
	return cs_io_discard(io, cs_geom_block_off(g, cs_geom_seg_first_block(g, seg)),
			     g->segment_blocks * (uint64_t)g->block_size);
}

/*
 * cs_zone_hold_scanned
 *		The full scan met a header it cannot take in segment `seg`: hold the zone, if anything
 *		lies behind that header.
 *
 * The scan makes this hold rather than the first open to reach the zone, so the first root says
 * so. `what` is how the header failed. A zone at or below one block is left to the gate, which
 * resets it. Does nothing off a host-managed device. Caller owns the device (the open or the tool).
 *
 * Returns whether the zone is answered for: held (or retired whole, which is out of the pool as a
 * hold is), or holding nothing behind its header. Such a zone is no segment a head could take for
 * free, so the scan's read stops for a refused header, which guard against exactly that, need not
 * fire for it (scan_refused_seg_header, plan 17i-6b-ix *Zones*). False only off a host-managed
 * device: on one a hold is always marked, on a stopped or read-only device too (zone_apply refuses
 * a reset there, never a hold, which writes nothing) and when the pointer will not read (nothing
 * then says the zone is empty), so on a host-managed device this is always true (AP48 review r4).
 */
bool cs_zone_hold_scanned(cs_device *dev, uint64_t seg, const char *what)
{
	if (dev->io->zoned != CS_ZONED_HOST_MANAGED)
		return false;
	uint64_t wp = 0;
	iso_err rc = zone_pointer(dev, seg, &wp);
	if (rc == ISO_OK && wp <= seg_off(dev, seg) + dev->geom.block_size)
		return true;
	char why[64];
	snprintf(why, sizeof why, "its header %s", what);
	return zone_apply(dev, seg, CS_ZRESET_SWEEP, ZONE_HOLD, why) == ISO_ERR_BUSY;
}

/* The release is over, however it went: back to looking for work. */
static void release_end(cs_zmaint *m)
{
	free(m->recs);
	m->recs = NULL;
	m->n = m->cap = 0;
	if (m->ids_live)
		cs_index_destroy(&m->ids);
	m->ids_live = false;
	m->phase = ZM_IDLE;
}

/* The tombstone's id `i`, packed as the record's payload holds it. */
static cs_chunk_id payload_id(const uint8_t *payload, uint32_t i)
{
	cs_chunk_id id;
	memcpy(id.b, payload + (size_t)i * CS_CHUNK_ID_LEN, CS_CHUNK_ID_LEN);
	return id;
}

/* The record the walk of the zone met, or NULL: the slot `ids` gives `id`. */
static zm_rec *rec_of(cs_zmaint *m, const cs_chunk_id *id)
{
	uint64_t pos;
	uint32_t unused;
	return cs_index_get(&m->ids, id, &pos, &unused) ? &m->recs[pos - 1] : NULL;
}

/* A chunk record of the zone: later in the zone is newer, so it takes an earlier one's place. */
static void rec_add(cs_zmaint *m, const cs_rec_header *h, uint64_t block)
{
	zm_rec *r = rec_of(m, &h->id);
	if (!r) {
		/*
		 * The two tests are one, recs being NULL only at cap 0, but the analyzer
		 * cannot see that across release_end.
		 */
		if (!m->recs || m->n == m->cap) {
			m->cap = m->cap ? m->cap * 2 : 64;
			m->recs = iso_xrealloc(m->recs, m->cap * sizeof *m->recs);
		}
		r = &m->recs[m->n++];
		(void)cs_index_put(&m->ids, &h->id, (uint32_t)m->n, 0);
	}
	*r = (zm_rec){ .id = h->id, .block = block, .wseq = h->wseq, .epoch = h->epoch,
		       .len = h->payload_len };
}

/*
 * record_payload
 *		Read record `h` at `at`, padded, into this thread's buffer, and check its hash.
 *
 * Returns the buffer, or NULL with `*unread` set on a refused read; a hash that fails is a NULL
 * alone, a record to step over, as the scan does. `*read` adds what was read.
 */
static const uint8_t *record_payload(cs_device *dev, const cs_rec_header *h, uint64_t at,
				     bool *unread, uint64_t *read)
{
	const uint32_t bs = dev->geom.block_size;
	size_t padded = (size_t)cs_rec_blocks(h->payload_len, bs) * bs;
	uint8_t *buf = cs_thread_buf(padded, bs);
	*read += padded;
	if (cs_io_read_from(dev->io, CS_IO_BG, buf, padded, cs_geom_block_off(&dev->geom, at),
			    NULL) != ISO_OK) {
		*unread = true;
		return NULL;
	}
	iso_hash got;
	iso_hash_buf(&got, buf + CS_REC_HDR_SIZE, h->payload_len);
	return memcmp(got.b, h->hash, ISO_HASH_LEN) == 0 ? buf + CS_REC_HDR_SIZE : NULL;
}

/*
 * census_tally
 *		Count `blocks` of verified records for incarnation `seq`.
 *
 * A full table gives its least counted place up, so bytes that name many incarnations cannot crowd
 * out the real one, which the walk goes on meeting. `census_blocks` keeps the evicted count.
 */
static void census_tally(cs_zmaint *m, uint64_t seq, uint64_t blocks)
{
	zm_tally *least = NULL;
	m->census_blocks += blocks;
	for (unsigned i = 0; i < m->n_census; i++) {
		if (m->census[i].seq == seq) {
			m->census[i].blocks += blocks;
			return;
		}
		if (!least || m->census[i].blocks < least->blocks)
			least = &m->census[i];
	}
	if (m->n_census < ZM_CENSUS_SEQS)
		least = &m->census[m->n_census++];
	*least = (zm_tally){ .seq = seq, .blocks = blocks };
}

/*
 * census_end
 *		Name the zone's incarnation and start the walk that goes by it.
 *
 * A zone in which nothing verified has no incarnation and needs no walk. One in which all that
 * verified lies past the caps has none either, and is not empty: census_step says why.
 */
static void census_end(cs_zmaint *m)
{
	const zm_tally *top = NULL;
	for (unsigned i = 0; i < m->n_census; i++)
		if (!top || m->census[i].blocks > top->blocks)
			top = &m->census[i];
	m->phase = ZM_PARSE;
	m->at = m->start;
	if (!top) {
		m->at = m->end;
		m->unsure = m->census_blocks > 0;
		return;
	}
	m->seq = top->seq;
	m->mixed = top->blocks != m->census_blocks;
	m->unsure = top->blocks <= m->census_blocks / 2;
}

/*
 * census_step
 *		One block or one record of the walk that finds whose records these are (NOTES, CENSUS).
 *
 * Device lock not held. Only a chunk or a tombstone counts, because only those carry a hash that
 * says the bytes are what the header claims; a record that does not verify takes one block, so
 * its length, which anyone could have written, skips nothing. Returns bytes read.
 */
static uint64_t census_step(cs_device *dev, cs_zmaint *m)
{
	const uint32_t bs = dev->geom.block_size;
	if (m->at >= m->end) {
		census_end(m);
		return 0;
	}
	const uint64_t at = m->at;
	uint64_t read = bs;
	uint8_t *hb = cs_thread_buf(bs, bs);
	cs_rec_header h;
	m->at = cs_holes_skip(&m->holes, at + 1);
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, at), NULL) !=
	    ISO_OK) {
		m->unread = true;
		return read;
	}
	if (cs_parse_rec_header(dev, at, hb, &h, 0) != ISO_OK || h.seg_seq == 0 ||
	    (h.rec_type != CS_REC_CHUNK && h.rec_type != CS_REC_TOMB))
		return read;
	uint64_t blocks = cs_rec_blocks(h.payload_len, bs);
	if (at + blocks > m->end || !record_payload(dev, &h, at, &m->unread, &read))
		return read;
	/*
	 * A record past the caps cannot name the zone, and it still weighs against whatever does:
	 * the caps are only as good as the headers the scan could read. If none was left the count
	 * stands at a fresh draw, possibly below every real record here, and "nothing verified"
	 * would reset them. Refused records can hold a zone; they can never release one.
	 */
	if (h.seg_seq > m->seg_seq_cap || h.epoch > m->epoch_cap || h.wseq > m->seq_cap)
		m->census_blocks += blocks;
	else
		census_tally(m, h.seg_seq, blocks);
	m->at = cs_holes_skip(&m->holes, at + blocks);
	return read;
}

/*
 * parse_step
 *		One block or one record of the walk of the zone being released (NOTES, PARSE).
 *
 * Device lock not held. A tombstone in the zone itself kills what the walk met before it; a later
 * record of the same id replaces that, so the zone's own order comes out right. Returns bytes read.
 */
static uint64_t parse_step(cs_device *dev, cs_zmaint *m)
{
	const uint32_t bs = dev->geom.block_size;
	if (m->at >= m->end) {
		m->phase = ZM_FILTER;
		m->filter_next = 0;
		return 0;
	}
	const uint64_t at = m->at;
	uint64_t read = bs;
	uint8_t *hb = cs_thread_buf(bs, bs);
	cs_rec_header h;
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, at), NULL) !=
	    ISO_OK) {
		m->unread = true;
		m->at = cs_holes_skip(&m->holes, at + 1);
		return read;
	}
	if (cs_parse_rec_header(dev, at, hb, &h, m->seq) != ISO_OK || h.epoch > m->epoch_cap ||
	    h.wseq > m->seq_cap) {
		m->at = cs_holes_skip(&m->holes, at + 1);
		return read;
	}
	uint64_t blocks = cs_rec_blocks(h.payload_len, bs);
	m->at = cs_holes_skip(&m->holes, at + blocks);
	/* A record past the pointer is one the zone never finished: its tail reads as nothing. */
	if (at + blocks > m->end || (h.rec_type != CS_REC_CHUNK && h.rec_type != CS_REC_TOMB))
		return read;

	const uint8_t *payload = record_payload(dev, &h, at, &m->unread, &read);
	if (!payload) {
		m->at = cs_holes_skip(&m->holes, at + 1);
		return read;
	}
	if (rec_after(h.epoch, h.wseq, m->top_epoch, m->top_wseq)) {
		m->top_epoch = h.epoch;
		m->top_wseq = h.wseq;
	}
	if (h.rec_type == CS_REC_CHUNK) {
		rec_add(m, &h, at);
		return read;
	}
	uint32_t n = cs_tomb_id_count(h.payload_len);
	for (uint32_t i = 0; i < n; i++) {
		cs_chunk_id id = payload_id(payload, i);
		zm_rec *r = rec_of(m, &id);
		if (r)
			r->dead = true;
	}
	return read;
}

/*
 * filter_step
 *		Hold the next record of the zone against the one the index names (NOTES, FILTER).
 *
 * Takes the device lock for the lookup and reads with it let go. A named record that will not read
 * leaves the verdict unknown, so the zone stays held; one that reads as nothing is no rival, and
 * the zone's record replaces it. Returns bytes read.
 */
static uint64_t filter_step(cs_device *dev, cs_zmaint *m)
{
	const uint32_t bs = dev->geom.block_size;
	if (m->filter_next >= m->n) {
		m->phase = ZM_TOMBS;
		m->walk_seg = 0;
		m->walk_at = m->walk_end = 0;
		return 0;
	}
	zm_rec *r = &m->recs[m->filter_next++];
	if (r->dead)
		return 0;
	uint64_t blk;
	uint32_t len;
	cs_dev_lock(dev);
	bool named = cs_index_get(&dev->index, &r->id, &blk, &len);
	cs_dev_unlock(dev);
	if (!named)
		return 0;
	uint8_t *hb = cs_thread_buf(bs, bs);
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, blk), NULL) !=
	    ISO_OK) {
		m->unread = true;
		return bs;
	}
	cs_rec_header o;
	/*
	 * The lookup and the read are in separate holds, so the block can have been reused since: a
	 * record of another id is no rival, as a cs_get would refuse it, and adopt_zone looks again.
	 */
	if (cs_parse_rec_header(dev, blk, hb, &o, 0) != ISO_OK ||
	    memcmp(&o.id, &r->id, sizeof o.id) != 0 ||
	    rec_after(r->epoch, r->wseq, o.epoch, o.wseq))
		r->old_blk = blk;
	else
		r->dead = true;
	return bs;
}

/* Whether any record of the zone still counts. */
static bool any_live(const cs_zmaint *m)
{
	for (size_t i = 0; i < m->n; i++)
		if (!m->recs[i].dead)
			return true;
	return false;
}

/*
 * walk_next_segment
 *		Start the tombstone walk on the next DATA segment; false when none is left.
 *
 * Bounded by what the store knows was written there, which every append keeps up to date on the
 * head too. The holes are the segment's own header's: one that will not read gives none, and the
 * walk then breaks at the first hole, which tomb_step allows for.
 */
static bool walk_next_segment(cs_device *dev, cs_zmaint *m, uint64_t *read)
{
	const uint32_t bs = dev->geom.block_size;
	uint64_t seg = UINT64_MAX;

	cs_dev_lock(dev);
	for (uint64_t s = m->walk_seg; s < dev->segtab.count; s++) {
		const cs_segtab_slot *sl = &dev->segtab.seg[s];
		if (s == m->seg || sl->seg_type != CS_SEG_DATA)
			continue;
		seg = s;
		m->walk_seq = sl->seg_seq;
		m->walk_end = cs_geom_seg_first_block(&dev->geom, s) + sl->used_blocks;
		break;
	}
	cs_dev_unlock(dev);
	if (seg == UINT64_MAX)
		return false;

	m->walk_seg = seg + 1;
	const uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
	uint8_t *hb = cs_thread_buf(bs, bs);
	*read += bs;
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, first), NULL) !=
		    ISO_OK ||
	    !cs_seg_holes_parse(dev, seg, m->walk_seq, hb, &m->walk_holes))
		memset(&m->walk_holes, 0, sizeof m->walk_holes);
	m->walk_at = cs_holes_skip(&m->walk_holes, first + 1);
	return true;
}

/*
 * tomb_step
 *		One record of the walk of the log's tombstones (NOTES, TOMBS).
 *
 * A segment whose walk breaks is given up, not the release, and so is a tombstone that will not
 * read: a tombstone missed is a chunk back for the orphan sweep, as after any full scan, while one
 * bad block in the log counting as unread would hold every zone for ever. A collection may also
 * have freed the segment since. A held zone's own tombstones are not walked here (no DATA slot
 * names it): they count against that zone's records and never against the index.
 * Device lock not held but in walk_next_segment. Returns bytes read.
 */
static uint64_t tomb_step(cs_device *dev, cs_zmaint *m)
{
	const uint32_t bs = dev->geom.block_size;
	uint64_t read = 0;
	if (!any_live(m)) {
		m->phase = ZM_APPLY;
		return 0;
	}
	if (m->walk_at >= m->walk_end) {
		if (!walk_next_segment(dev, m, &read))
			m->phase = ZM_APPLY;
		return read;
	}
	const uint64_t at = m->walk_at;
	uint8_t *hb = cs_thread_buf(bs, bs);
	cs_rec_header h;
	read += bs;
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, at), NULL) !=
		    ISO_OK ||
	    cs_parse_rec_header(dev, at, hb, &h, m->walk_seq) != ISO_OK) {
		m->walk_at = m->walk_end;
		return read;
	}
	m->walk_at = cs_holes_skip(&m->walk_holes, at + cs_rec_blocks(h.payload_len, bs));
	if (h.rec_type != CS_REC_TOMB)
		return read;
	bool ignored = false;
	const uint8_t *payload = record_payload(dev, &h, at, &ignored, &read);
	if (!payload)
		return read;
	uint32_t n = cs_tomb_id_count(h.payload_len);
	for (uint32_t i = 0; i < n; i++) {
		cs_chunk_id id = payload_id(payload, i);
		zm_rec *r = rec_of(m, &id);
		if (r && rec_after(h.epoch, h.wseq, r->epoch, r->wseq))
			r->dead = true;
	}
	return read;
}

/*
 * adopt_zone
 *		Make the held zone a DATA segment of its incarnation, its counted records indexed.
 *
 * Caller holds dev->lock. A record the index moved past since its filter is left out: an entry that
 * is not the one the filter read was written later, and an entry gone was deleted. Nothing is
 * written, so a cut before the next root leaves the zone as it was. Marked CS_SEG_F_ADOPTED, so the
 * collector takes it before anything else.
 */
static void adopt_zone(cs_device *dev, cs_zmaint *m)
{
	const uint64_t first = cs_geom_seg_first_block(&dev->geom, m->seg);
	uint64_t taken = 0;

	cs_segtab_set_type(&dev->segtab, m->seg, CS_SEG_DATA, m->seq);
	cs_segtab_set_used(&dev->segtab, m->seg, (uint32_t)(m->end - first));
	dev->segtab.seg[m->seg].flags |= CS_SEG_F_ADOPTED;
	if (m->seq >= dev->next_seg_seq && m->seq < UINT64_MAX)
		dev->next_seg_seq = m->seq + 1;
	for (size_t i = 0; i < m->n; i++) {
		const zm_rec *r = &m->recs[i];
		uint64_t blk = 0;
		uint32_t len;
		bool named = cs_index_get(&dev->index, &r->id, &blk, &len);
		if (r->dead || named != (r->old_blk != 0) || (named && blk != r->old_blk))
			continue;
		cs_rec_header h;
		memset(&h, 0, sizeof h);
		h.id = r->id;
		h.payload_len = r->len;
		cs_apply_chunk(dev, &h, r->block, m->seg);
		taken++;
	}
	LOG_WARN("chunkstore: released the held zone of segment %llu: %llu records of incarnation "
		 "%llu indexed from behind its header, for the collector to move",
		 (unsigned long long)m->seg, (unsigned long long)taken, (unsigned long long)m->seq);
}

/* Leave the held zone for the next scrub pass. Caller holds dev->lock. */
static void zone_stuck(cs_device *dev, uint64_t seg, const char *why)
{
	dev->segtab.seg[seg].flags |= CS_SEG_F_ZONE_STUCK;
	LOG_WARN("chunkstore: the held zone of segment %llu stays held: %s", (unsigned long long)seg,
		 why);
}

/*
 * apply_step
 *		End the release of the zone (NOTES, APPLY).
 *
 * Takes the device lock itself and lets it go for the flush. The zone cannot have changed hands:
 * a held slot is never allocated. It can have stopped being held, by a quarantine's or a replay's
 * doing at a test's seam; then there is nothing to do. A device stopped or read-only since
 * pick_work looked gets nothing done to it, adoption included, and the hold stands for its next
 * life. A failed flush fail-stops the device, and the zone stays held. A zone the drive retired
 * whole and nothing in which counts loses its hold without a reset (#1448).
 */
static void apply_step(cs_device *dev, cs_zmaint *m)
{
	if (dev->zone_test_seam)
		dev->zone_test_seam(dev, dev->zone_test_user, 1, m->seg);
	const bool keep = any_live(m);
	const bool two_lives = m->unsure || (!keep && m->mixed && m->seq != m->freed_seq);
	iso_err frc = ISO_OK;
	if (!keep && !m->unread && !two_lives)
		frc = cs_io_flush(dev->io);

	cs_dev_lock(dev);
	cs_segtab_slot *sl = &dev->segtab.seg[m->seg];
	if (dev->failed || dev->read_only || sl->seg_type != CS_SEG_FREE ||
	    !(sl->flags & CS_SEG_F_ZONE_HELD)) {
		cs_dev_unlock(dev);
		release_end(m);
		return;
	}
	if (m->unread) {
		zone_stuck(dev, m->seg, "a read of it failed; tried again next scrub pass");
	} else if (two_lives) {
		zone_stuck(dev, m->seg,
			   "its records name more than one incarnation, or one past what the store "
			   "has drawn, and its header cannot say whose it is; tried again next scrub "
			   "pass");
	} else if (frc != ISO_OK) {
		cs_fail(dev, frc, "the flush before resetting a released zone");
	} else if (keep && rec_after(m->top_epoch, m->top_wseq + 1, dev->epoch, dev->next_wseq)) {
		zone_stuck(dev, m->seg,
			   "it holds records above where the log stands, which only a scan can put "
			   "in order: stop the node and run `cs_tool rebuild` on the device");
	} else if (keep) {
		adopt_zone(dev, m);
	} else {
		iso_err rc = zone_apply(dev, m->seg, CS_ZRESET_RELEASE, ZONE_RESET, "");
		if (rc == ISO_OK) {
			LOG_INFO("chunkstore: released the held zone of segment %llu: nothing in it "
				 "counts", (unsigned long long)m->seg);
		} else if (rc == ISO_ERR_BUSY && (sl->flags & CS_SEG_F_ZONE_BAD)) {
			/*
			 * Retired whole, before this release or by the refusal of its reset: the
			 * gate never resets such a zone, and nothing in it counts, so the hold has
			 * nothing left to keep. Kept, it is neither reset nor stuck, and pick_work
			 * takes the same slot first again at once, reads it again, and every held
			 * zone after it waits for ever; cs_zone_rebuild never returns (#1448). The
			 * quarantine keeps it out of the pool; should it ever lift, the allocator's
			 * reset goes through the gate, which reads the zone again.
			 */
			cs_segtab_set_held(&dev->segtab, m->seg, false);
			LOG_INFO("chunkstore: released the held zone of segment %llu: nothing in it "
				 "counts, and the drive has retired it, so it stays as it is",
				 (unsigned long long)m->seg);
		}
	}
	cs_dev_unlock(dev);
	release_end(m);
}

/*
 * release_begin
 *		Start the release of held segment `seg`. Caller holds dev->lock and keeps it across
 *		this, which reads nothing.
 */
static void release_begin(cs_device *dev, cs_zmaint *m, uint64_t seg)
{
	m->seg = seg;
	m->seq = 0;
	m->freed_seq = dev->segtab.seg[seg].freed_seq;
	m->unread = false;
	m->n_census = 0;
	m->census_blocks = 0;
	m->mixed = m->unsure = false;
	m->top_wseq = 0;
	m->top_epoch = 0;
	m->seg_seq_cap = dev->next_seg_seq > UINT64_MAX - 1 - dev->geom.segment_count
				 ? UINT64_MAX - 1
				 : dev->next_seg_seq + dev->geom.segment_count;
	m->epoch_cap = dev->epoch_max > UINT32_MAX - CS_SCAN_EPOCH_REACH
			       ? UINT32_MAX
			       : dev->epoch_max + CS_SCAN_EPOCH_REACH;
	m->seq_cap = dev->next_wseq > UINT64_MAX - CS_SCAN_WSEQ_REACH
			     ? UINT64_MAX
			     : dev->next_wseq + CS_SCAN_WSEQ_REACH;
	if (!cs_quarantine_holes(dev, seg, &m->holes))
		memset(&m->holes, 0, sizeof m->holes);
	cs_index_init(&m->ids, 0, 0);
	m->ids_live = true;
	m->phase = ZM_PARSE;
}

/*
 * release_header
 *		What the zone's header can still say, and where its pointer stands, with the device
 *		lock let go. A header that validates gives the walk its incarnation and holes.
 */
static uint64_t release_header(cs_device *dev, cs_zmaint *m)
{
	const uint32_t bs = dev->geom.block_size;
	const uint64_t first = cs_geom_seg_first_block(&dev->geom, m->seg);
	uint64_t wp = 0;
	m->end = cs_geom_seg_end_block(&dev->geom, m->seg);
	if (zone_pointer(dev, m->seg, &wp) != ISO_OK)
		m->unread = true;
	else if (wp / bs < m->end)
		m->end = wp / bs;

	uint8_t *hb = cs_thread_buf(bs, bs);
	if (cs_io_read_from(dev->io, CS_IO_BG, hb, bs, cs_geom_block_off(&dev->geom, first), NULL) ==
	    ISO_OK) {
		cs_seg_header sh;
		memcpy(&sh, hb, sizeof sh);
		if (cs_validate_seg_header(&sh, &dev->geom, m->seg) == ISO_OK &&
		    sh.seg_type == CS_SEG_DATA) {
			m->seq = sh.seg_seq;
			cs_holes_from_header(&m->holes, &sh, &dev->geom, m->seg);
		}
	}
	m->start = m->at = cs_holes_skip(&m->holes, first + 1);
	if (m->seq == 0)
		m->phase = ZM_CENSUS;
	return bs;
}

/*
 * sweep_find
 *		The next FREE zone that is not EMPTY and is not held, from the sweep's cursor; false when
 *		a whole look finds none, and no change to the table is worth another. Caller holds
 *		dev->lock.
 */
static bool sweep_find(cs_device *dev, cs_zmaint *m, uint64_t *seg)
{
	cs_segtab *t = &dev->segtab;
	if (t->count == 0 || !t->zones || m->sweep_gen == t->gen + 1)
		return false;
	for (uint64_t i = 0; i < t->count; i++) {
		uint64_t s = (m->sweep_next + i) % t->count;
		if (t->seg[s].seg_type != CS_SEG_FREE ||
		    (t->seg[s].flags & (CS_SEG_F_ZONE_HELD | CS_SEG_F_QUARANTINED)) ||
		    cs_zonetab_empty(t->zones, t->zone0 + s))
			continue;
		m->sweep_next = (s + 1) % t->count;
		*seg = s;
		return true;
	}
	m->sweep_gen = t->gen + 1;
	return false;
}

/*
 * sweep_one
 *		Put the zone of FREE segment `seg` to the gate. Entered with dev->lock held and returns
 *		with it held; the header is read with it let go, as the scrub reads (plan 28p).
 *
 * The slot is looked at again after the read: taken, or freed again since, the verdict is stale and
 * is dropped; the sweep comes round again.
 */
static void sweep_one(cs_device *dev, uint64_t seg)
{
	cs_segtab_slot snap = dev->segtab.seg[seg];
	const char *why = "";
	cs_dev_unlock(dev);
	zone_verdict v = zone_decide(dev, seg, &snap, true, 0, &why);
	if (dev->zone_test_seam)
		dev->zone_test_seam(dev, dev->zone_test_user, 0, seg);
	cs_dev_lock(dev);
	const cs_segtab_slot *sl = &dev->segtab.seg[seg];
	if (sl->seg_type != CS_SEG_FREE || sl->freed_seq != snap.freed_seq ||
	    (sl->flags & CS_SEG_F_ZONE_HELD))
		return;
	(void)zone_apply(dev, seg, CS_ZRESET_SWEEP, v, why);
}

/*
 * pick_work
 *		Find the next thing to do: a zone to sweep, which is done here, or a held zone to
 *		release, which is begun. Returns false when there is neither.
 *
 * A zone left stuck by a failed read waits for the next scrub pass, or it would be read again at
 * once and for ever. Takes and lets go dev->lock. `*read` adds what was read.
 */
static bool pick_work(cs_device *dev, cs_zmaint *m, uint64_t *read)
{
	bool found = false;
	cs_dev_lock(dev);
	if (dev->failed || dev->read_only) {
		cs_dev_unlock(dev);
		return false;
	}
	if (m->pass != dev->scrub_pass) {
		m->pass = dev->scrub_pass;
		for (uint64_t s = 0; s < dev->segtab.count; s++)
			dev->segtab.seg[s].flags &= (uint16_t)~CS_SEG_F_ZONE_STUCK;
	}
	uint64_t seg = 0;
	if (sweep_find(dev, m, &seg)) {
		sweep_one(dev, seg);
		*read += dev->geom.block_size;
		found = true;
	} else if (dev->segtab.held != 0) {
		for (uint64_t s = 0; s < dev->segtab.count && !found; s++) {
			uint16_t f = dev->segtab.seg[s].flags;
			/*
			 * A slot retired whole is released like any other: the retirement says the
			 * slot takes no new writes and may never lift, the hold says what is
			 * behind it is unknown, and only this can settle that (#1395).
			 */
			if ((f & CS_SEG_F_ZONE_HELD) && !(f & CS_SEG_F_ZONE_STUCK)) {
				release_begin(dev, m, s);
				found = true;
			}
		}
		if (found) {
			cs_dev_unlock(dev);
			*read += release_header(dev, m);
			return true;
		}
	}
	cs_dev_unlock(dev);
	return found;
}

/*
 * cs_zone_maintain
 *		One bounded step of the sweep and the release of held zones, up to about `budget_bytes`
 *		of reads.
 *
 * On the scrub's thread, or `cs_tool rebuild`'s; device lock not held, on entry or exit. Does
 * nothing off a host-managed device. Returns the bytes read, so the scrub spends them.
 */
uint64_t cs_zone_maintain(cs_device *dev, uint64_t budget_bytes)
{
	if (dev->io->zoned != CS_ZONED_HOST_MANAGED)
		return 0;
	if (!dev->zmaint)
		dev->zmaint = iso_xcalloc(1, sizeof *dev->zmaint);

	cs_zmaint *m = dev->zmaint;
	uint64_t done = 0;
	while (done < budget_bytes) {
		switch (m->phase) {
		case ZM_IDLE:
			if (!pick_work(dev, m, &done))
				return done;
			break;
		case ZM_CENSUS:
			done += census_step(dev, m);
			break;
		case ZM_PARSE:
			done += parse_step(dev, m);
			break;
		case ZM_FILTER:
			done += filter_step(dev, m);
			break;
		case ZM_TOMBS:
			done += tomb_step(dev, m);
			break;
		case ZM_APPLY:
			apply_step(dev, m);
			break;
		}
	}
	return done;
}

/*
 * cs_zone_rebuild
 *		A full scan, then the release of every held zone that can be and a sweep of the rest,
 *		then a root.
 *
 * `cs_tool rebuild`, which runs no scrub. A zone adopted here is a DATA segment for the next
 * collection; it is released all the same, its records indexed. Device lock not held. `*held` says
 * how many zones stay held, those NOTES says a walk could not decide; each is in the root and the
 * next scrub tries it again. Returns a failed scan's or checkpoint's error, the scan's `err` text
 * set as cs_rebuild sets it. What it did is durable with the root when it returns ISO_OK.
 *
 * A device read-only when the scan ends -- the scan's read stop (cs_stats.log_read_stop, #1235),
 * or the open's -- gets no release and no root: ISO_ERR_PERM, nothing written, so an index that
 * may lack an acknowledged chunk is never made the device's own (the caller says why).
 */
iso_err cs_zone_rebuild(cs_device *dev, uint64_t *held, char *err, size_t errsize)
{
	*held = 0;
	iso_err rc = cs_rebuild(dev, err, errsize);
	if (rc != ISO_OK)
		return rc;
	if (dev->read_only)
		return ISO_ERR_PERM;
	(void)cs_zone_maintain(dev, UINT64_MAX);
	*held = dev->segtab.held;
	return cs_checkpoint(dev);
}

/* Free what the release holds. The scrub has stopped, so nothing else reads it. */
void cs_zone_release_free(cs_device *dev)
{
	if (!dev->zmaint)
		return;
	release_end(dev->zmaint);
	free(dev->zmaint);
	dev->zmaint = NULL;
}
