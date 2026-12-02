/* SPDX-License-Identifier: AGPL-3.0-only */
/* Scrub: finding bitrot before a reader does.
 *
 * A drive that suffers bit decay does not report an error -- it returns the block it has, and only
 * the digest stored beside the record notices that the block is not the one that was written. If
 * nothing ever reads a shard, that damage sits there until the day it is needed, which is
 * generally the day another shard has already been lost. Scrub is what turns "we will find out
 * when someone reads it" into "we find out within a pass".
 *
 * Three properties matter more than speed:
 *
 *   Rate limiting. A scrub competes with client IO for the same spindle. The default 32 MiB/s
 *   takes a day and a half to walk 4 TB, which is the right trade: fast enough that damage is
 *   found long before a second failure is likely, slow enough to be invisible.
 *
 *   A persisted cursor. The pass is far longer than the interval between restarts, so a scrub
 *   that began again from the start on every mount would never finish one. The position lives in
 *   the checkpoint root.
 *
 *   Bounded, synchronous steps. cs_scrub_step does a fixed amount of work and returns, so the
 *   caller decides when scrubbing happens and the tests can drive it deterministically instead of
 *   waiting on a background thread. The amount is bytes, and also time when the caller sets
 *   step_max_ns (the background thread does: CS_SCRUB_STEP_MAX_NS): a step stops at whichever
 *   comes first, after at least one record. The bytes alone are not a bound on a failing disk,
 *   whose every read may take a second or more: a step of 12.8 MiB there held the thread for a
 *   minute, and the slow-region probe and the defect save that share the thread waited it out,
 *   so a dying disk retired one extent a minute (#519).
 *
 *   One turn of the thread is cs_scrub_tick: the step, the probe, the parole, the defect save,
 *   then a rest of one tick -- except after a step its time bound cut, which is followed at once
 *   by the next. A disk that met the bound could not verify what the rate allows, and a rest
 *   there would cut its scrub to 400 ms of reading in every 600, where before the bound it read
 *   almost without a break; the scrub's latency is how long a latent error waits to be found.
 *   The rate still caps the scrub, since only a disk slower than the rate meets the bound.
 *
 * What it reports, and how often: only records the index names (a dead one is never read, plan
 * 28p), and a damaged one every pass until a repair writes a new record, since a report dropped
 * on its way must be made again (#292) -- except a record in the trash (cs_trash.c), reported
 * once an entry and then passed over unread (#547): the leader trashes a damaged chunk that no
 * object owns, and reporting it every pass for the week its entry lasts told nobody anything.
 */
#include "chunkstore/cs_internal.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/hex.h"
#include "common/log.h"

#define CS_SCRUB_DEFAULT_RATE (32ULL * ISO_MIB)

/* How often the background thread wakes. Short enough that the rate is smooth, long enough that
 * an idle scrub costs nothing measurable. */
#define CS_SCRUB_TICK_MS 200
/* The longest the background thread lets one step run before the probe, the parole and the
 * defect save that share its thread get their turn (#519): the two ticks' worth of time that
 * cs_scrub_budget lets the bytes cover, so a disk that verifies at the rate or faster never meets
 * it. A slower disk does, and cs_scrub_tick then skips the rest so the bound costs it no scrub
 * throughput. */
#define CS_SCRUB_STEP_MAX_NS (2ull * CS_SCRUB_TICK_MS * ISO_NS_PER_MS)

void cs_scrub_opts_defaults(cs_scrub_opts *o)
{
	memset(o, 0, sizeof *o);
	o->rate_bytes_per_sec = CS_SCRUB_DEFAULT_RATE;
}

/*
 * The step's read window (review F1 of plan 28w W7, #1240). Since W7 the scrub reads the
 * disk through O_DIRECT, so the kernel's readahead no longer gathers its reads: a device of 4 KiB
 * records was walked one QD1 command for each header and one more for each body, 4.2 MiB/s on
 * olav4's xfs where the buffered walk had made 109 MiB/s -- an eighth of the 32 MiB/s budget, and
 * a 14 TB pass of 39 days instead of 5, every day of it a latent error left unfound. A window is
 * one medium read of up to CS_SCRUB_WINDOW_BYTES from the record the cursor is on; the records
 * that lie wholly inside it are parsed and digested from its bytes, with no command of their own.
 *
 * The window ends at the first of: the segment's `limit` (past it the head segment may still be
 * appended to, and unwritten blocks would read as damage), the next retired extent (media known
 * bad is never read again), and the step's budget left (a step reads what it accounts for). It
 * lives for one step and is freed when the step returns: the step's waits between records are
 * short, but a window kept across the thread's sleeps would answer for a disk as it was, which is
 * what W7 took the cache away from the scrub to stop. Its bytes are of one incarnation of one
 * segment, tagged so, and believed only while scrub_place_holds says the place still holds that
 * incarnation, as every read here is.
 *
 * A window the disk refuses is not counted against the device: the range is walked again a record
 * at a time, as before the window, so each unreadable record is found, reported and counted
 * exactly as it was (the drive's error recovery for one bad spot is not paid for twice in a
 * window: no window is tried again below `refused_until`). The backend's own read_errors counter
 * does see the refused window, as it sees scrub_resync's refused batch.
 *
 * The step's budget is charged with the bytes it asks of the disk, when it asks for them (but for
 * a refused window's, which are not counted, as said above): a
 * window's whole span, dead records' bodies and all, and nothing more for the records digested
 * from it. A step whose budget the window spent still digests what the window holds before it
 * stops, since that is read and paid for. A live record that runs past the bytes held is
 * completed by a read of the rest alone, not read again whole; and after a record larger than
 * a window the next CS_SCRUB_ALONE_AFTER_BIG headers are read by themselves
 * (dev->scrub_header_alone), as before the window, since a window there would hold little more
 * than that record's head. Not just the next one: a device writes a small record between large
 * ones (a test device of 1 MiB chunks made three reads a record so), and a window read after
 * each small one held the next large one's head and no more. Charged a block a
 * record whatever it read, a window over the default pool's 1 MiB shards read twice the bytes
 * of a live shard and 65 times the bytes of a dead one, 87 times what it charged, and the
 * 32 MiB/s budget that keeps the scrub off a busy disk bounded nothing (review G4).
 *
 * XXX A window over dead records smaller than itself still reads their bodies, charged now, so
 * a segment of dead 256 KiB records awaiting collection costs its full size of the budget where
 * a walk of headers alone cost a block a record; collection is what keeps such segments few.
 */
#define CS_SCRUB_WINDOW_BYTES ((uint64_t)1 * ISO_MIB)
#define CS_SCRUB_ALONE_AFTER_BIG 8

typedef struct {
	uint8_t *buf;           /* CS_SCRUB_WINDOW_BYTES, block-aligned; NULL until first needed */
	uint64_t seg;           /* the segment, and its incarnation, the bytes are of */
	uint64_t seg_seq;
	uint64_t first;         /* the first block held */
	uint64_t n;             /* blocks held; 0 when it holds nothing */
	/* Below `refused_until` of `refused_seg`'s incarnation `refused_seq` a window was refused. */
	uint64_t refused_seg, refused_seq, refused_until;
} scrub_window;

/* The window's bytes for blocks [at, at + blocks) of `seg`'s incarnation `seg_seq`, or NULL when
 * it does not hold all of them. */
static uint8_t *window_at(const scrub_window *w, uint32_t bs, uint64_t seg, uint64_t seg_seq,
			  uint64_t at, uint64_t blocks)
{
	if (w->n == 0 || w->seg != seg || w->seg_seq != seg_seq || at < w->first ||
	    at + blocks > w->first + w->n)
		return NULL;
	return w->buf + (at - w->first) * bs;
}

/* Under the lock: how many blocks a window read from `at` may cover, below `limit`, before the
 * next retired extent and within `budget_left` bytes; 0 when the record is better read alone (a
 * window of one block is the header's own read, and below a refused window every read is
 * alone). */
static uint64_t window_span(const cs_device *dev, const scrub_window *w, uint64_t seg,
			    uint64_t seg_seq, uint64_t at, uint64_t limit, uint64_t budget_left)
{
	uint32_t bs = dev->geom.block_size;
	if (w->refused_seg == seg && w->refused_seq == seg_seq && at < w->refused_until)
		return 0;
	uint64_t n = CS_SCRUB_WINDOW_BYTES / bs;
	if (n > budget_left / bs)
		n = budget_left / bs;
	if (n > limit - at)
		n = limit - at;
	for (unsigned i = 0; i < dev->scrub_holes.n; i++) /* never into a retired extent */
		if (dev->scrub_holes.run[i].first > at && dev->scrub_holes.run[i].first - at < n)
			n = dev->scrub_holes.run[i].first - at;
	return n > 1 ? n : 0;
}

/* Move the cursor to the start of the next segment, wrapping and counting a completed pass. */
static void advance_segment(cs_device *dev)
{
	dev->scrub_seg++;
	if (dev->scrub_seg >= dev->geom.segment_count) {
		dev->scrub_seg = 0;
		dev->scrub_pass++;
		dev->scrub_last_pass_ns = iso_realtime_ns();
		LOG_DEBUG("chunkstore scrub: completed pass %llu",
			  (unsigned long long)dev->scrub_pass);
	}
	dev->scrub_block = 0;
	dev->scrub_seg_seq = 0;
	dev->scrub_resync = false;
}

/* How much one look past a damaged header reads at a time (#212). */
#define CS_SCRUB_RESYNC_BYTES ISO_MIB

/* What one record leaves to do once the lock is let go. */
typedef struct {
	enum { SCRUB_NOTHING, SCRUB_HASH, SCRUB_REPORT } what;
	cs_chunk_id id;
	uint64_t block;
	iso_err why;            /* SCRUB_REPORT: what to tell `on_bad` */
	const uint8_t *payload; /* SCRUB_HASH: in this thread's own buffer */
	uint32_t payload_len;
	uint8_t hash[ISO_HASH_LEN];
} scrub_todo;

/* Under the lock: put the cursor on the next record worth reading, stepping over segments with
 * nothing to walk. Returns false when this step is over -- every segment looked at, the pass the
 * step began in finished (`pass`), or a cursor that does not resolve -- and otherwise leaves `*at`,
 * `*limit` and `*seg_seq` describing it; or, with `*need_holes` set, says that the segment's own
 * header has to be read first, for the holes it names (#213), which the caller does with the lock
 * let go (plan 28p). */
static bool scrub_position(cs_device *dev, uint64_t pass, uint64_t *segments_examined,
			   uint64_t *at, uint64_t *limit, uint64_t *seg_seq, bool *need_holes)
{
	*need_holes = false;
	while (*segments_examined <= dev->geom.segment_count) {
		/* A step ends where a pass does. One that went on round the device walked the
		 * segments it began in a second time -- on a device whose records all lie in one
		 * segment, the head now among them, every record twice in a step -- and what a
		 * caller counted as a pass's findings held the next pass's too. */
		if (dev->scrub_pass != pass)
			return false;
		uint64_t seg = dev->scrub_seg;
		if (!cs_geom_seg_ok(&dev->geom, seg)) {
			dev->scrub_seg = 0;
			dev->scrub_block = 0;
			dev->scrub_seg_seq = 0;
			dev->scrub_resync = false;
			return false;
		}

		/* Data segments are walked, the head too, to its last synced record (#394). It used
		 * to be skipped as still being appended to, and was walked only once closed -- which
		 * on a device written slowly is weeks, and on one written no more is never: rot in
		 * the records it holds was found only by a reader. An append is written before the
		 * head moves past it, so nothing below the synced bound is half-written, and nothing
		 * there is written again in place (a torn append is retried at the head, above it). */
		const cs_segtab_slot *slot = &dev->segtab.seg[seg];
		if (slot->seg_type != CS_SEG_DATA || slot->used_blocks <= 1 ||
		    (slot->flags & CS_SEG_F_ZONE_BAD)) {
			advance_segment(dev);
			(*segments_examined)++;
			continue;
		}

		/* The lock was let go after the last record, and GC may have collected this segment
		 * since and the allocator reopened it: then the cursor is a block number from the
		 * previous incarnation -- likely the middle of some new record's payload, where a
		 * header read finds nothing -- and the new records are walked from the start. */
		if (dev->scrub_block && dev->scrub_seg_seq && dev->scrub_seg_seq != slot->seg_seq) {
			dev->scrub_block = 0;
			dev->scrub_resync = false;
		}

		/* The extents the segment's own header names are stepped over, as its writer
		 * and replay step over them (#213): a record that ends where one begins has
		 * nothing after it until the extent's end, and a walk that looked for a header
		 * there found none and went on to the next segment with every record behind the
		 * hole unread. Read once an incarnation. */
		uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
		*limit = first + slot->used_blocks;
		if (seg == dev->head_seg) {
			uint64_t synced = dev->head_synced_seq == slot->seg_seq ? dev->head_synced_block
										: first + 1;
			if (synced < *limit)
				*limit = synced;
		}
		if (dev->scrub_holes_seq != slot->seg_seq) {
			*need_holes = true;
			*seg_seq = slot->seg_seq;
			return true;
		}
		*at = cs_holes_skip(&dev->scrub_holes,
				    dev->scrub_block ? dev->scrub_block : first + 1);
		if (*at < first + 1 || *at >= *limit) {
			advance_segment(dev);
			(*segments_examined)++;
			continue;
		}
		dev->scrub_seg_seq = slot->seg_seq;
		*seg_seq = slot->seg_seq;
		return true;
	}
	return false;
}

/* Whether the place a record was read from still holds what it held when the read began (plan
 * 28p): the same incarnation of a data segment, the head's below its synced bound included
 * (#394), where nothing is rewritten in place. With the lock let go for the read, a
 * collection may have freed the segment -- its blocks discarded -- and the allocator opened it
 * again; then what was read belongs to nobody and finds nothing, and the walk takes the new
 * incarnation from its start. A record is never rewritten in place within an incarnation, so
 * nothing narrower can change under a read. */
static bool scrub_place_holds(const cs_device *dev, uint64_t seg, uint64_t seg_seq)
{
	if (!cs_geom_seg_ok(&dev->geom, seg))
		return false;
	const cs_segtab_slot *slot = &dev->segtab.seg[seg];
	return slot->seg_type == CS_SEG_DATA && slot->seg_seq == seg_seq;
}

/* Whether the index still names the chunk's copy at `at` (plan 28p). One it does not is dead --
 * deleted, written again elsewhere, rebuilt after a CHUNK_BAD -- and nothing will ever serve it:
 * its payload is not read. Reading a dead record's bad sectors again every pass is what made one
 * bad patch on run9's sdc cost its node a burst of stalls every three minutes (#327). */
static bool scrub_names(const cs_device *dev, const cs_chunk_id *id, uint64_t at)
{
	uint64_t blk = 0;
	return cs_index_get(&dev->index, id, &blk, NULL) && blk == at;
}

/* A read the drive refused, counted with the lock held: the drive's fact whatever the place now
 * holds. */
static void scrub_read_error(cs_device *dev, iso_err rc, const char *what, uint64_t off,
			     uint64_t bytes, uint64_t took_ns)
{
	dev->stats.io_errors++;
	cs_note_read_error(dev, rc, what, off, bytes, took_ns);
}

/* One look past a header that did not validate (#212), with the cursor placed at `at` of `seg`'s
 * incarnation `seg_seq`, below `limit`: a read of up to CS_SCRUB_RESYNC_BYTES, with the lock let go
 * as every read here, for the first block that holds a chunk's record the index names at that very
 * block. The walk goes on from there as from any record. A header that merely validates is not
 * enough -- a payload is the client's bytes and may hold one -- but no payload lies where the index
 * says a record of this incarnation begins, so a payload can neither be taken for a record nor send
 * the walk past one. What lies between is the damaged record, its dead neighbours and what is not a
 * chunk: nothing a scrub verifies, and nothing it reports, since a damaged header met here cannot
 * be told from a payload. Called and returns with the lock held; returns the bytes it read. */
static uint64_t scrub_resync(cs_device *dev, uint64_t seg, uint64_t seg_seq, uint64_t at,
			     uint64_t limit, uint64_t *segments_examined)
{
	enum { CANDIDATES = 32 };
	uint32_t bs = dev->geom.block_size;
	uint64_t n = ISO_MAX(1, CS_SCRUB_RESYNC_BYTES / bs);
	if (n > limit - at)
		n = limit - at;
	for (unsigned i = 0; i < dev->scrub_holes.n; i++) /* never into a retired extent */
		if (dev->scrub_holes.run[i].first > at && dev->scrub_holes.run[i].first - at < n)
			n = dev->scrub_holes.run[i].first - at;
	uint64_t off = cs_geom_block_off(&dev->geom, at);
	cs_dev_unlock(dev);

	uint8_t *buf = cs_thread_buf((size_t)(n * bs), bs);
	uint64_t took = 0;
	iso_err rc = cs_io_read_medium_from(dev->io, CS_IO_BG, buf, (size_t)(n * bs), off, &took);
	uint64_t cblk[CANDIDATES];
	cs_chunk_id cid[CANDIDATES];
	unsigned nc = 0;
	uint64_t looked = n;
	for (uint64_t i = 0; i < n; i++) {
		/* A refused batch is read again a block at a time, so one bad sector does not hide
		 * the records before it -- up to the first block that will not read. The rest of
		 * that block's extent is stepped over unread, and the next look starts at the
		 * extent's end: a patch of bad media costs about two refused reads an extent, not
		 * one a block. Each refused read can cost a drive seconds of error recovery, with
		 * client reads queued behind it, and a look that read every block of a 7 MiB patch
		 * spent 1791 of them a pass. A record whose header lies in the extent's unread
		 * rest goes unverified this pass, as one on the bad blocks does. */
		if (rc != ISO_OK && cs_io_read_medium_from(dev->io, CS_IO_BG, buf + i * bs, bs,
							   off + i * bs, &took) != ISO_OK) {
			uint64_t grid = dev->geom.first_segment_block;
			uint64_t unit = dev->extent_blocks ? dev->extent_blocks : 1;
			looked = grid + ((at + i - grid) / unit + 1) * unit - at;
			break;
		}
		cs_rec_header h;
		if (cs_parse_rec_header(dev, at + i, buf + i * bs, &h, seg_seq) != ISO_OK ||
		    h.rec_type != CS_REC_CHUNK)
			continue;
		cblk[nc] = at + i;
		cid[nc] = h.id;
		if (++nc == CANDIDATES) {
			looked = i + 1;
			break;
		}
	}

	cs_dev_lock(dev);
	if (rc != ISO_OK) {
		/* One patch of bad media is one read error toward failing the device, however many
		 * batches of it the disk refuses: counted once a look, and not at all when the
		 * header's own read counted it. Counting each batch failed a device in one pass
		 * over a 7 MiB patch (1 + 7 = read_errors_to_fail), where the walk before the look
		 * counted one, and the cluster rebuilt the whole device instead of the patch. */
		if (dev->scrub_resync_counted) {
			dev->stats.io_errors++;
		} else {
			scrub_read_error(dev, rc, "looking past a damaged record header", off,
					 n * bs, took);
			dev->scrub_resync_counted = true;
		}
	} else
		iso_rate_note_busy(&dev->io->read_rate, n * bs, took, iso_now_ns());
	if (!scrub_place_holds(dev, seg, seg_seq)) {
		(*segments_examined)++;
		return n * bs;
	}
	for (unsigned i = 0; i < nc; i++) {
		if (!scrub_names(dev, &cid[i], cblk[i]))
			continue;
		LOG_DEBUG("chunkstore scrub: resumed segment %llu at block %llu, past a header that "
			  "did not validate",
			  (unsigned long long)seg, (unsigned long long)cblk[i]);
		dev->scrub_block = cblk[i];
		dev->scrub_resync = false;
		return n * bs;
	}
	if (at + looked >= limit) {
		advance_segment(dev);
		(*segments_examined)++;
	} else {
		dev->scrub_block = at + looked;
	}
	return n * bs;
}

uint64_t cs_scrub_budget(uint64_t rate, uint64_t elapsed_ns, uint32_t block_size)
{
	/* Whatever the rate allows for the time elapsed, but never more than two ticks' worth
	 * (plan 28y-c, c-h): a machine that delays the thread -- a stall, a stop, a suspend -- does
	 * not then let it read the whole gap back to back. */
	uint64_t cap = 2 * CS_SCRUB_TICK_MS * ISO_NS_PER_MS;
	if (elapsed_ns > cap)
		elapsed_ns = cap;
	uint64_t budget = rate ? (uint64_t)((double)rate * (double)elapsed_ns /
					    (double)ISO_NS_PER_SEC)
			       : (uint64_t)16 * ISO_MIB;
	return budget ? budget : block_size;
}

/*
 * scrub_zone_reports
 *		Hand on what the zones the drive gave up on owe the bad path (cs_zonebad.c): as many as
 *		the caller has room for, the rest at a later step.
 *
 * Entered and left with dev->lock held; let go around each report, as `on_bad` asks. `why` is
 * ISO_ERR_IO, the same as a read the drive refused. Without an `on_bad` the queue stays: a step
 * that cannot report must not eat the reports.
 */
static void scrub_zone_reports(cs_device *dev, const cs_scrub_opts *opts)
{
	if (!opts->on_bad)
		return;
	unsigned room = opts->bad_room ? opts->bad_room(opts->user) : UINT_MAX;
	cs_zone_report r;
	while (room-- > 0 && cs_zone_reports_take(dev, &r)) {
		dev->scrub_bad_chunks++;
		cs_dev_unlock(dev);
		opts->on_bad(opts->user, &r.id, r.block, ISO_ERR_IO);
		cs_dev_lock(dev);
	}
}

/*
 * scrub_step
 *		cs_scrub_step, and whether its time bound ended it.
 *
 * `*cut`, when not NULL, is set true when the step stopped on opts->step_max_ns with bytes of
 * its budget left: the disk could not verify the budget inside the bound. Anything else that
 * ends a step (the budget spent, the pass ended, nothing left to examine, a failed device)
 * leaves it false.
 */
static iso_err scrub_step(cs_device *dev, const cs_scrub_opts *opts, uint64_t budget_bytes,
			  uint64_t *verified, bool *cut)
{
	cs_scrub_opts defaults;
	if (!opts) {
		cs_scrub_opts_defaults(&defaults);
		opts = &defaults;
	}
	if (verified)
		*verified = 0;
	if (cut)
		*cut = false;

	/* On a host-managed device the same turn looks at the zones nothing else will: the FREE ones
	 * that are not EMPTY, and the held ones, out of the same byte budget (plan 3b-4-z5). */
	uint64_t done = cs_zone_maintain(dev, budget_bytes);
	/* Bound the sweep over empty segments too: a device that is mostly free would otherwise
	 * spin through every segment in one call looking for something to verify. */
	uint64_t segments_examined = 0;
	/* What the last record's digest found, counted at the next hold. */
	uint64_t add_chunks = 0, add_bad = 0;
	/* When the step began, for opts->step_max_ns (#519), and whether the walk has turned once:
	 * a step always takes one turn, so a bound shorter than one read still moves the cursor. */
	uint64_t started = iso_now_ns();
	bool turned = false;
	/* A digest failure reported with the lock let go, marked told at the next hold (#547). */
	cs_chunk_id told_id;
	uint64_t told_blk = 0;
	bool told_pending = false;
	scrub_window win = { 0 };

	/* No read under the lock (plan 28p, #327). A hold places the cursor, or accounts for a read
	 * and moves it on; the header and the record are read between holds, into this thread's own
	 * buffer, and believed only if the place still holds what it held when the read began.
	 * Holding the lock across a read -- as one record a hold did since 17i-6b -- made a reader
	 * wait for one read at most, and one read on a failing disk is seconds: run9's olav3 waited
	 * 5-23 s at a time on its home loop, which takes this lock every tick. The digest and the
	 * report run with the lock let go, as before. */
	cs_dev_lock(dev);
	scrub_zone_reports(dev, opts);
	uint64_t pass = dev->scrub_pass;
	for (;;) {
		dev->scrub_chunks += add_chunks;
		dev->scrub_bad_chunks += add_bad;
		dev->stats.corrupt_reads += add_bad;
		add_chunks = add_bad = 0;
		if (told_pending) {
			cs_trash_note_told(dev, &told_id, told_blk);
			told_pending = false;
		}

		/* A fail-stopped device is not walked: it is reported DOWN and rebuilt elsewhere, and
		 * every read of a dying disk is one more chance to stall whoever waits on it -- run9's
		 * scrub went on reading sdc burst after burst, OUT and all (plan 28p). */
		if (dev->failed)
			break;

		/* A spent budget ends the step, unless the cursor is on a record the window holds:
		 * those bytes are read and charged, and are digested before the step lets them go. */
		uint64_t at = 0, limit = 0, seg_seq = 0;
		bool need_holes = false;
		/* The bytes pace the scrub; the time bounds the step (#519). On a disk whose every
		 * read takes a second, a budget of a few MiB is a minute of reads, and this is the
		 * device's maintenance thread: the probe and the parole that run after the step --
		 * the only things that retire a slow region -- waited for every minute of it, so a
		 * slow disk retired one region a minute. A bound past is a spent budget: no read
		 * starts after it, and the records the window already holds are digested -- memory,
		 * not disk -- rather than let go and read again by the next step, which on the slow
		 * disk the bound is for would buy one record a window read (#1240). The check cannot
		 * cut a read in flight, and a held record that runs past the window is completed by
		 * one read, so a step overruns the bound by at most one read. */
		bool timed_out = turned && opts->step_max_ns &&
				 iso_now_ns() - started >= opts->step_max_ns;
		turned = true;
		bool spent = timed_out || done >= budget_bytes;
		if (spent && (dev->scrub_resync || win.n == 0 || dev->scrub_seg != win.seg ||
			      dev->scrub_block < win.first || dev->scrub_block >= win.first + win.n)) {
			if (timed_out && cut)
				*cut = done < budget_bytes;
			break;
		}
		if (!scrub_position(dev, pass, &segments_examined, &at, &limit, &seg_seq,
				    &need_holes))
			break;
		uint64_t seg = dev->scrub_seg;
		uint32_t bs = dev->geom.block_size;
		uint8_t *hb;
		uint64_t took = 0;
		if (spent && (need_holes ||
			      !window_at(&win, dev->geom.block_size, seg, seg_seq, at, 1))) {
			if (timed_out && cut)
				*cut = done < budget_bytes;
			break;
		}

		if (need_holes) {
			/* The segment's own header, for its holes: read once an incarnation, and with
			 * the lock let go like every other read here. */
			uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
			cs_dev_unlock(dev);
			hb = cs_thread_buf(bs, bs);
			iso_err src = cs_io_read_medium_from(dev->io, CS_IO_BG, hb, bs,
							     cs_geom_block_off(&dev->geom, first),
							     &took);
			cs_dev_lock(dev);
			if (src != ISO_OK)
				scrub_read_error(dev, src, "reading a segment header",
						 cs_geom_block_off(&dev->geom, first), bs, took);
			if (!scrub_place_holds(dev, seg, seg_seq)) {
				segments_examined++;
				continue;
			}
			/* A header that will not read or validate names no holes: the quarantine
			 * list's are taken, as replay, the listing and a head whose header will not
			 * read take them (#220). With none, the walk and a look past damage read
			 * straight into a retired extent -- media already known bad. */
			if ((src != ISO_OK ||
			     !cs_seg_holes_parse(dev, seg, seg_seq, hb, &dev->scrub_holes)) &&
			    !cs_quarantine_holes(dev, seg, &dev->scrub_holes))
				memset(&dev->scrub_holes, 0, sizeof dev->scrub_holes);
			dev->scrub_holes_seq = seg_seq;
			continue;
		}

		if (dev->scrub_resync) {
			done += scrub_resync(dev, seg, seg_seq, at, limit, &segments_examined);
			continue;
		}

		uint64_t off = cs_geom_block_off(&dev->geom, at);
		/* The header from the window when it holds it, else from a window read from here,
		 * else (a window refused, no room for one, or a record before it larger than one)
		 * from a read of its block alone -- into the window's buffer too, so that a record
		 * completed past it keeps its head. `held` is how many blocks from `at` the bytes
		 * at `hb` hold, read since the place was last seen to hold (0 when the read failed).
		 * `asked` is what the disk was asked for, but for a refused window: the budget's charge. */
		hb = window_at(&win, bs, seg, seg_seq, at, 1);
		uint64_t span = hb || dev->scrub_header_alone
					? 0
					: window_span(dev, &win, seg, seg_seq, at, limit,
						      budget_bytes - done);
		uint64_t held = hb ? win.first + win.n - at : 0;
		uint64_t asked = 0;
		iso_err irc = ISO_OK;
		cs_dev_unlock(dev);

		if (!hb && !win.buf)
			win.buf = iso_aligned_alloc(bs, CS_SCRUB_WINDOW_BYTES);
		if (span) {
			irc = cs_io_read_medium_from(dev->io, CS_IO_BG, win.buf, (size_t)(span * bs),
						     off, &took);
			win.seg = seg;
			win.seg_seq = seg_seq;
			win.first = at;
			win.n = irc == ISO_OK ? span : 0;
			if (irc == ISO_OK) {
				hb = win.buf;
				held = span;
				asked = span * bs;
			} else {
				/* Not charged, as it is not counted: the records under it are read
				 * and charged one at a time, and a step that ended on a refused
				 * window's charge would leave the next step to try it again. */
				win.refused_seg = seg;
				win.refused_seq = seg_seq;
				win.refused_until = at + span;
			}
		}
		if (!hb) {
			/* A one-block window. */
			irc = cs_io_read_medium_from(dev->io, CS_IO_BG, win.buf, bs, off, &took);
			asked += bs;
			win.seg = seg;
			win.seg_seq = seg_seq;
			win.first = at;
			win.n = irc == ISO_OK ? 1 : 0;
			hb = win.buf;
			held = win.n;
		}
		cs_rec_header h;
		memset(&h, 0, sizeof h);
		iso_err hrc = irc == ISO_OK ? cs_parse_rec_header(dev, at, hb, &h, seg_seq) : irc;

		cs_dev_lock(dev);
		done += asked;
		if (irc != ISO_OK)
			scrub_read_error(dev, irc, "reading a record header", off, bs, took);
		else if (asked)
			iso_rate_note_busy(&dev->io->read_rate, held * bs, took, iso_now_ns());
		if (!scrub_place_holds(dev, seg, seg_seq)) {
			segments_examined++; /* progress, however often the segment is taken */
			continue;
		}

		scrub_todo todo = { .what = SCRUB_NOTHING };
		if (hrc != ISO_OK) {
			/* A header that will not validate, below where the segment's records end:
			 * damage, or a cursor that is no longer a record. The walk used to end the
			 * segment there, and every record behind it went unscrubbed until the
			 * segment was collected (#212); it looks past it instead, for the next
			 * record the index names (scrub_resync), and never reads this block again. */
			if (hrc == ISO_ERR_CORRUPT) {
				dev->stats.corrupt_reads++;
				/* Reported once if it is trashed, as a payload is (below). */
				if (!cs_trash_told(dev, &h.id, at))
					todo = (scrub_todo){ .what = SCRUB_REPORT, .id = h.id,
							     .block = at, .why = ISO_ERR_CORRUPT };
				cs_trash_note_told(dev, &h.id, at);
			}
			if (at + 1 >= limit) {
				advance_segment(dev);
				segments_examined++;
			} else {
				dev->scrub_block = at + 1;
				dev->scrub_resync = true;
				dev->scrub_resync_counted = irc != ISO_OK;
			}
		} else {
			uint64_t blocks = cs_rec_blocks(h.payload_len, bs);
			size_t padded = (size_t)blocks * bs;
			if (padded > CS_SCRUB_WINDOW_BYTES)
				dev->scrub_header_alone = CS_SCRUB_ALONE_AFTER_BIG;
			else if (dev->scrub_header_alone)
				dev->scrub_header_alone--;

			/* A trashed record already reported damaged is passed over unread (#547):
			 * the leader trashed it because nothing owns it, and reading and reporting
			 * it again every pass, for the week its entry lasts, told nobody anything.
			 * A record trashed and not yet reported is read, so a live chunk a wrong
			 * sweep trashed that rots is still reported once, and repaired (cs_trash.c). */
			if (h.rec_type == CS_REC_CHUNK && scrub_names(dev, &h.id, at) &&
			    !cs_trash_told(dev, &h.id, at)) {
				/* A record wholly inside what the header's read brought in is
				 * digested from those bytes: the lock has been held since the place
				 * was seen to hold, so they are still its bytes. Any other is
				 * completed by a read of the blocks past them alone, into this
				 * thread's buffer after a copy of the ones held (the window's
				 * buffer, never this one, so the copy has a source), not the
				 * device's: the digest is taken after the lock is let go, and the
				 * next holder reuses `iobuf`. */
				bool whole = blocks <= held;
				uint8_t *rec = hb;
				uint64_t rest_off = off + held * bs;
				size_t rest = whole ? 0 : padded - (size_t)(held * bs);
				if (!whole) {
					cs_dev_unlock(dev);
					rec = cs_thread_buf(padded, bs);
					memcpy(rec, hb, (size_t)(held * bs));
					irc = cs_io_read_medium_from(dev->io, CS_IO_BG,
								     rec + held * bs, rest, rest_off,
								     &took);
					cs_dev_lock(dev);
					done += rest;
					if (irc == ISO_OK)
						iso_rate_note_busy(&dev->io->read_rate, rest, took,
								   iso_now_ns());
				}
				if (!scrub_place_holds(dev, seg, seg_seq)) {
					if (irc != ISO_OK)
						scrub_read_error(dev, irc, "scrubbing a chunk",
								 rest_off, rest, took);
					segments_examined++;
					continue;
				}
				if (irc != ISO_OK) {
					/* The block could not be read at all: a hard error the drive
					 * did report. Worth the same treatment as a bad digest. */
					scrub_read_error(dev, irc, "scrubbing a chunk", rest_off, rest,
							 took);
					dev->scrub_bad_chunks++;
					todo = (scrub_todo){ .what = SCRUB_REPORT, .id = h.id,
							     .block = at, .why = irc };
					cs_trash_note_told(dev, &h.id, at);
				} else {
					todo = (scrub_todo){ .what = SCRUB_HASH, .id = h.id,
							     .block = at,
							     .payload = rec + CS_REC_HDR_SIZE,
							     .payload_len = h.payload_len };
					memcpy(todo.hash, h.hash, ISO_HASH_LEN);
				}
			}

			/* The bytes verified are the ones digested: a dead record, a tombstone, a
			 * chunk the index no longer names verified nothing, and a status that counted
			 * their bodies would say a pass has checked what it stepped over. The step's
			 * budget was charged above with the reading it did. */
			bool read_body = h.rec_type == CS_REC_CHUNK && todo.what != SCRUB_NOTHING;
			dev->scrub_bytes += read_body ? padded : 0;
			at += blocks; /* a hole is stepped over when the cursor is next placed */
			if (at >= limit) {
				advance_segment(dev);
				segments_examined++;
			} else {
				/* Exactly where to resume, whether that is the next record of this
				 * step or the first of the next one. */
				dev->scrub_block = at;
			}
		}
		cs_dev_unlock(dev);

		if (todo.what == SCRUB_HASH) {
			iso_hash got;
			iso_hash_buf(&got, todo.payload, todo.payload_len);
			add_chunks = 1;
			if (memcmp(got.b, todo.hash, ISO_HASH_LEN) != 0) {
				add_bad = 1;
				char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
				LOG_WARN("chunkstore scrub: chunk %s at block %llu failed its digest; "
					 "reporting it so the shard can be rebuilt from parity",
					 iso_hex_encode(idhex, sizeof idhex, todo.id.b,
							CS_CHUNK_ID_LEN),
					 (unsigned long long)todo.block);
				todo = (scrub_todo){ .what = SCRUB_REPORT, .id = todo.id,
						     .block = todo.block, .why = ISO_ERR_CORRUPT };
				told_id = todo.id;
				told_blk = todo.block;
				told_pending = true;
			}
		}
		if (todo.what == SCRUB_REPORT && opts->on_bad)
			opts->on_bad(opts->user, &todo.id, todo.block, todo.why);

		/* Whether its waiters had the lock first or it waited out its bound, the step goes
		 * on: the answer is for the tests (#233). */
		(void)cs_dev_lock_after_waiters(dev, CS_HANDOFF_MAX_NS);
	}
	cs_dev_unlock(dev);
	iso_aligned_free(win.buf);

	if (verified)
		*verified = done;
	return ISO_OK;
}

iso_err cs_scrub_step(cs_device *dev, const cs_scrub_opts *opts, uint64_t budget_bytes,
		      uint64_t *verified)
{
	return scrub_step(dev, opts, budget_bytes, verified, NULL);
}

/* ------------------------------------------------------------------ background thread */

/*
 * cs_scrub_tick
 *		One turn of the device's maintenance thread: a scrub step, a probe, a parole and a
 *		defect save. Returns the ns to rest before the next turn.
 *
 * `elapsed_ns` is the time since the previous turn began; with the device's scrub rate it sets
 * the step's bytes (cs_scrub_budget). The step is bounded in time as well, by the device's
 * scrub_opts.step_max_ns or, when that is 0, CS_SCRUB_STEP_MAX_NS, so the probe and the parole
 * get their turn however slow the reads are (#519). The rest is one tick, or 0 when the step's
 * time bound cut it short of its bytes: see the file header for why.
 *
 * Takes and lets go of the device lock: call with it not held. `*verified`, when not NULL, is
 * set to the bytes the step examined. Runs on the scrub thread, or a test's in its place.
 */
uint64_t cs_scrub_tick(cs_device *dev, uint64_t elapsed_ns, uint64_t *verified)
{
	cs_dev_lock(dev);
	uint64_t rate = dev->scrub_rate;
	cs_scrub_opts opts = dev->scrub_opts;
	cs_dev_unlock(dev);

	uint64_t budget = cs_scrub_budget(rate, elapsed_ns, dev->geom.block_size);
	if (!opts.step_max_ns)
		opts.step_max_ns = CS_SCRUB_STEP_MAX_NS;
	bool cut = false;
	scrub_step(dev, &opts, budget, verified, &cut);

	/* This thread is the device's maintenance thread, not only its scrubber, and the probe
	 * belongs here for the same reason the scrub does: it is the one place that can read a
	 * block when nothing else is asking the disk for anything, which is the only condition
	 * under which "slow" means the media rather than the queue.
	 *
	 * One region a tick. A device that has just been through a bad patch may have a table full
	 * of candidates, and probing them all at once would be exactly the burst of extra reads a
	 * struggling disk does not need. */
	cs_probe_step(dev, 1, NULL);

	/* And one region off the quarantine list, if any has waited out its month. Almost always
	 * this walks a list that is empty and returns. */
	cs_parole_step(dev, 1, NULL);

	/* And a defect map that grew, checkpointed once a minute at most (plan 28x): a device that
	 * only serves reads writes no checkpoint of its own. */
	cs_defect_save_due(dev, iso_now_ns());

	return cut ? 0 : CS_SCRUB_TICK_MS * ISO_NS_PER_MS;
}

static void *scrub_thread(void *arg)
{
	cs_device *dev = arg;
	iso_log_set_thread_name("scrub");

	uint64_t last = iso_now_ns();

	while (true) {
		cs_dev_lock(dev);
		bool stop = dev->scrub_stop;
		cs_dev_unlock(dev);

		if (stop)
			break;

		uint64_t now = iso_now_ns();
		uint64_t elapsed = now - last;
		last = now;

		uint64_t rest = cs_scrub_tick(dev, elapsed, NULL);
		if (rest)
			iso_sleep_ns(rest);
	}

	return NULL;
}

iso_err cs_scrub_start(cs_device *dev, const cs_scrub_opts *opts)
{
	cs_scrub_opts defaults;
	if (!opts) {
		cs_scrub_opts_defaults(&defaults);
		opts = &defaults;
	}

	cs_dev_lock(dev);
	if (dev->scrub_running) {
		cs_dev_unlock(dev);
		return ISO_ERR_BUSY;
	}
	dev->scrub_opts = *opts;
	dev->scrub_rate = opts->rate_bytes_per_sec;
	dev->scrub_stop = false;
	dev->scrub_running = true;
	cs_dev_unlock(dev);

	if (pthread_create(&dev->scrub_tid, NULL, scrub_thread, dev) != 0) {
		cs_dev_lock(dev);
		dev->scrub_running = false;
		cs_dev_unlock(dev);
		return ISO_ERR_INTERNAL;
	}
	if (opts->thread_name[0])
		(void)pthread_setname_np(dev->scrub_tid, opts->thread_name); /* a name, not a reason
									       to fail */
	return ISO_OK;
}

void cs_scrub_stop(cs_device *dev)
{
	cs_dev_lock(dev);
	if (!dev->scrub_running) {
		cs_dev_unlock(dev);
		return;
	}
	dev->scrub_stop = true;
	cs_dev_unlock(dev);

	pthread_join(dev->scrub_tid, NULL);

	cs_dev_lock(dev);
	dev->scrub_running = false;
	cs_dev_unlock(dev);
}

void cs_scrub_set_rate(cs_device *dev, uint64_t bytes_per_sec)
{
	cs_dev_lock(dev);
	dev->scrub_rate = bytes_per_sec;
	dev->scrub_opts.rate_bytes_per_sec = bytes_per_sec;
	cs_dev_unlock(dev);
}

/* The status, with the device lock held; and kept for cs_scrub_get_status_nowait. */
static void scrub_status_fill(cs_device *dev, cs_scrub_status *out)
{
	memset(out, 0, sizeof *out);
	out->running = dev->scrub_running;
	out->pass = dev->scrub_pass;
	out->last_pass_ns = dev->scrub_last_pass_ns;
	out->since_ns = dev->scrub_since_ns;
	out->cursor_seg = dev->scrub_seg;
	out->progress = dev->geom.segment_count
				? (double)dev->scrub_seg / (double)dev->geom.segment_count
				: 0.0;
	out->bytes_verified = dev->scrub_bytes;
	out->chunks_verified = dev->scrub_chunks;
	out->bad_chunks = dev->scrub_bad_chunks;
	out->rate_bytes_per_sec = dev->scrub_rate;

	pthread_mutex_lock(&dev->stat_lock);
	dev->scrub_status_last = *out;
	pthread_mutex_unlock(&dev->stat_lock);
}

void cs_scrub_get_status(cs_device *dev, cs_scrub_status *out)
{
	cs_dev_lock(dev);
	scrub_status_fill(dev, out);
	cs_dev_unlock(dev);
}

bool cs_scrub_get_status_nowait(cs_device *dev, cs_scrub_status *out)
{
	if (cs_dev_trylock(dev)) {
		scrub_status_fill(dev, out);
		cs_dev_unlock(dev);
		return true;
	}
	pthread_mutex_lock(&dev->stat_lock);
	*out = dev->scrub_status_last;
	pthread_mutex_unlock(&dev->stat_lock);
	return false;
}
