/* SPDX-License-Identifier: AGPL-3.0-only */
/* Retiring weak regions instead of disks (plan section 3).
 *
 * The reference disk for this project has 36 reassigned sectors, all of them from its original
 * format, 1009 delayed-ECC read corrections over 2.9 petabytes, and four sectors its own firmware
 * repaired by rewriting them in place. It is in perfect health and has been for 30,000 hours. Any
 * policy that treats a weak sector as a dying drive would have condemned it years ago and rebuilt
 * fourteen terabytes across the network to avoid a few kilobytes of platter.
 *
 * So the unit of retirement is a 128 KiB extent. Not the 256 MiB segment: eight scattered weak
 * sectors would have cost that disk 2 GiB to protect 32 KiB of platter, and a disk that collects a
 * few dozen weak sectors a year -- an ordinary one -- would shed capacity in gigabyte steps.
 *
 * A hole finer than a segment is expressible because a walk over records is told where to step. The
 * segment header names the retired extents inside it, the append path skips them, and replay reads
 * the same list back and skips exactly the same blocks. Nothing is written into the gap to mark it,
 * which is the point: a padding record's header would have to sit on the first block of the hole,
 * and a block that goes from slow to unreadable would then end replay early and lose the rest of
 * the segment.
 *
 * What this file owns is the list -- adding to it, taking things off it, stamping it into headers,
 * and keeping it durable. The judgement about *which* extents belong on it is the maintenance
 * thread's, and it arrives here as a decision already made.
 */
#include "chunkstore/cs_internal.h"

#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/log.h"

/* The extent `block` falls in, on this device's grid. */
static uint64_t extent_of(const cs_device *dev, uint64_t block)
{
	uint64_t first = dev->geom.first_segment_block;
	uint64_t blocks = dev->extent_blocks ? dev->extent_blocks : 1;
	/* Measured from the first segment block, so the grid lines up with segment boundaries
	 * whatever the reserved area's size -- an extent that straddled two segments could not be
	 * named in either one's header. */
	return first + ((block - first) / blocks) * blocks;
}

static cs_quarantine_entry *find(cs_device *dev, uint64_t first_block)
{
	for (uint32_t i = 0; i < dev->n_quarantine; i++)
		if (dev->quarantine[i].first_block == first_block)
			return &dev->quarantine[i];
	return NULL;
}

/* The entry covering `block`, if any. */
static cs_quarantine_entry *covering(cs_device *dev, uint64_t block)
{
	for (uint32_t i = 0; i < dev->n_quarantine; i++) {
		const cs_quarantine_entry *e = &dev->quarantine[i];
		if (block >= e->first_block && block < e->first_block + e->n_blocks)
			return &dev->quarantine[i];
	}
	return NULL;
}

bool cs_quarantine_covers_locked(const cs_device *dev, uint64_t block, uint64_t nblocks)
{
	uint64_t seg;
	if (cs_geom_seg_of_block(&dev->geom, block, &seg) &&
	    cs_segtab_quarantined(&dev->segtab, seg))
		return true;
	for (uint32_t i = 0; i < dev->n_quarantine; i++) {
		const cs_quarantine_entry *e = &dev->quarantine[i];
		if (block < e->first_block + e->n_blocks && e->first_block < block + nblocks)
			return true;
	}
	return false;
}

/* Blocks retired on this device, which is what capacity and the health thresholds count.
 *
 * Extents inside a segment that was retired whole are not counted: that segment's capacity has
 * already gone in one piece, and counting them again would subtract the same bytes twice. */
uint64_t cs_quarantine_blocks(const cs_device *dev)
{
	uint64_t n = 0;
	for (uint32_t i = 0; i < dev->n_quarantine; i++) {
		uint64_t seg;
		if (cs_geom_seg_of_block(&dev->geom, dev->quarantine[i].first_block, &seg) &&
		    cs_segtab_quarantined(&dev->segtab, seg))
			continue;
		n += dev->quarantine[i].n_blocks;
	}
	return n;
}

static cs_quarantine_entry *append_entry(cs_device *dev)
{
	if (dev->n_quarantine == dev->quarantine_cap) {
		uint32_t cap = dev->quarantine_cap ? dev->quarantine_cap * 2 : 8;
		if (cap > CS_MAX_QUARANTINE)
			cap = CS_MAX_QUARANTINE;
		dev->quarantine = iso_xrealloc(dev->quarantine, (size_t)cap * sizeof *dev->quarantine);
		dev->quarantine_cap = cap;
	}
	cs_quarantine_entry *e = &dev->quarantine[dev->n_quarantine++];
	memset(e, 0, sizeof *e);
	return e;
}

/* How much of the device is retired, for the log line that tells an operator whether one extent is
 * an incident or a pattern. */
static double retired_pct(const cs_device *dev)
{
	uint64_t total = dev->segtab.count * dev->geom.segment_blocks;
	if (!total)
		return 0.0;
	return 100.0 * (double)cs_quarantine_blocks(dev) / (double)total;
}

/*
 * retired_roll
 *		Age the hourly retirement buckets to the hour of `now_ns`.
 *
 * Empties every bucket for an hour that has passed since the newest one counted, all of them when
 * a day or more has. A `now_ns` in an hour before the newest -- which the monotonic clock never
 * gives, but a caller's own might -- counts as the newest hour rather than reaching back into a
 * bucket that may already hold another hour. Device lock held.
 */
static void retired_roll(cs_device *dev, uint64_t now_ns)
{
	uint64_t hour = now_ns / CS_RETIRED_HOUR_NS;
	if (hour <= dev->retired_hour_at)
		return;
	uint64_t gone = hour - dev->retired_hour_at;
	if (gone >= CS_RETIRED_HOURS)
		memset(dev->retired_hour, 0, sizeof dev->retired_hour);
	else
		for (uint64_t h = dev->retired_hour_at + 1; h <= hour; h++)
			dev->retired_hour[h % CS_RETIRED_HOURS] = 0;
	dev->retired_hour_at = hour;
}

/*
 * cs_retired_note
 *		Count one new retirement at `now_ns` (plan 28h, P1m-22).
 *
 * Called for an entry cs_quarantine_block appended, never for one learned from a segment header
 * or a checkpoint: those were retired before, and a list re-learned after a lost checkpoint would
 * otherwise read as a whole list retired this hour. Device lock held.
 */
void cs_retired_note(cs_device *dev, uint64_t now_ns)
{
	retired_roll(dev, now_ns);
	uint32_t *b = &dev->retired_hour[dev->retired_hour_at % CS_RETIRED_HOURS];
	if (*b < UINT32_MAX)
		(*b)++;
}

/*
 * cs_retired_day
 *		New retirements in the CS_RETIRED_HOURS ending at `now_ns` (plan 28h, P1m-22).
 *
 * The rate the node judges a shedding disk by: a day rather than bytes read, since a quiet device
 * that has read a few GB would be judged on a tiny denominator. Hourly buckets, so the day ends
 * within an hour of a burst's last retirement plus 23. Device lock held; ages the buckets.
 */
uint32_t cs_retired_day(cs_device *dev, uint64_t now_ns)
{
	retired_roll(dev, now_ns);
	uint64_t sum = 0;
	for (unsigned i = 0; i < CS_RETIRED_HOURS; i++)
		sum += dev->retired_hour[i];
	return sum > UINT32_MAX ? UINT32_MAX : (uint32_t)sum;
}

/*
 * cs_shedding_restart
 *		Start the device's shedding figures again: the day's retirements and the refused count.
 *
 * Its node calls this while the cluster holds a verdict on the device and again when the verdict is
 * lifted (plan 28h, 4098, review F1, #575). The verdict has taken the judgement over, so what the
 * node counted before it is spent, and the operator's readmission (`isopool online devN`) finds a
 * device its node judges afresh -- as #284's readmission starts the leader's damage day again.
 * Without it the figures that took the device out took it out again on the first report after the
 * readmission: a refused spot never decays while the device is open, and a day of retirements
 * stays past the line for up to a day. The retirement list itself is untouched; it is what keeps
 * the spots out of use. Takes the device lock, then `stat_lock`, as stat_fill does.
 */
void cs_shedding_restart(cs_device *dev)
{
	cs_dev_lock(dev);
	memset(dev->retired_hour, 0, sizeof dev->retired_hour);
	dev->stats.quarantine_refused = 0;
	/*
	 * And the figures cs_stat_nowait answers while the lock is busy (#575). A node's tick and
	 * its reports never wait on the device (plan 28p), and a slow disk under load holds its lock
	 * for most of every second: until a look gets the lock, they read the figures of the last
	 * look, which still had the day that earned the verdict -- and a report built from them after
	 * the readmission asks for a second one.
	 */
	pthread_mutex_lock(&dev->stat_lock);
	dev->stat_last.retired_day = 0;
	dev->stat_last.quarantine_refused = 0;
	pthread_mutex_unlock(&dev->stat_lock);
	cs_dev_unlock(dev);
}

/* Make a change to the list durable now, rather than at whatever checkpoint comes next.
 *
 * Every one of these decisions is rare -- a region retired, a parole passed or failed -- and every
 * one of them is worth remembering across a power loss. A quarantine a crash forgets is a region
 * the allocator starts placing on again; a strike a crash forgets is a region re-probed a month
 * early, forever, on a machine that keeps crashing.
 *
 * A device that cannot checkpoint for room keeps the change in memory and marks its defect state
 * dirty, so the minute's defect save (cs_defect_save_due) writes the checkpoint again until one
 * lands. That is a smaller problem than refusing the change, and it is why this does not return
 * anything. A device whose checkpoint write is refused any other way is fail-stopped by the
 * refusal, and the change goes with it. */
static void checkpoint_now(cs_device *dev, const char *what, uint64_t first_block)
{
	if (dev->read_only || dev->failed)
		return;

	iso_err rc = cs_ckpt_write(dev);
	if (rc == ISO_OK)
		return;
	/* Not left to whatever checkpoint comes next, which nothing schedules (E1: every
	 * retirement's checkpoint failed and a restart dropped them all, #1873): the defect
	 * state's save tries the checkpoint again each minute until one lands, and that save is a
	 * whole checkpoint, the list included. Its own WARN names the fix for a full device. */
	dev->defects_dirty = true;
	if (rc == ISO_ERR_FULL || rc == ISO_ERR_TOOBIG)
		return;

	/* Any other refusal of a checkpoint write or flush fail-stops the device (cs_ckpt.c: only a
	 * write refused for room is the host's), and the defect save skips a device that is failed
	 * for anything but its reads: there is no retry to promise then (review F6). The change goes
	 * with the device, whose chunks the rebuild places elsewhere. */
	char uuid[ISO_UUID_STR_LEN];
	if (dev->failed) {
		LOG_WARN("chunkstore %s: could not checkpoint %s of the extent at block %llu (%s); "
			 "the device is fail-stopped by it, so the change is lost with the device and "
			 "the rebuild re-places its chunks", iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 what, (unsigned long long)first_block, iso_strerr(rc));
		return;
	}
	LOG_WARN("chunkstore %s: could not checkpoint %s of the extent at block %llu (%s); it holds "
		 "in memory and the checkpoint is tried again each minute until one lands",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), what, (unsigned long long)first_block,
		 iso_strerr(rc));
}

iso_err cs_quarantine_block(cs_device *dev, uint64_t block, cs_quarantine_reason why)
{
	if (why <= 0 || why >= CS_QUARANTINE_REASON_MAX)
		return ISO_ERR_INVAL;

	cs_dev_lock(dev);
	iso_err rc = ISO_OK;

	/* An extent that would not read, on a drive that may no longer be there (plan 28-rcv2 j):
	 * a missing drive's refusals retire nothing. Slowness is measured on reads that worked. */
	if (why == CS_QUARANTINE_IO_ERROR && !cs_dev_still_there(dev)) {
		rc = ISO_ERR_IO;
		goto out;
	}

	uint64_t seg;
	if (!cs_geom_seg_of_block(&dev->geom, block, &seg)) {
		/* The reserved area at the front of the device: the superblock and the checkpoint
		 * roots. There is no extent to retire and nowhere else to put them, so this is a
		 * device to replace rather than a region to quarantine. */
		rc = ISO_ERR_RANGE;
		goto out;
	}

	uint64_t first = extent_of(dev, block);
	if (covering(dev, block)) {
		/* Already retired. Re-reporting the same weak media is the normal case -- a scrub
		 * pass and a client read can both trip over it -- and must not accumulate entries. */
		goto out;
	}

	if (dev->n_quarantine >= CS_MAX_QUARANTINE) {
		/* The cap is the line (plan 28h, P1m-22): a weak spot the list cannot take is
		 * neither retired nor ignored. Counted, its node reports the device DOWN, and the
		 * leader takes it out. Logged on the first refusal and on powers of two, so a disk
		 * failing everywhere does not fill the log with one line per spot. */
		dev->stats.quarantine_refused++;
		if ((dev->stats.quarantine_refused & (dev->stats.quarantine_refused - 1)) == 0) {
			char uuid[ISO_UUID_STR_LEN];
			LOG_ERR("chunkstore %s: %u extents already retired, all the list holds, and a "
				"weak spot refused (%llu so far); this disk is shedding media and is "
				"reported DOWN to be rebuilt off. Replace it",
				iso_uuid_format(uuid, &dev->geom.dev_uuid), dev->n_quarantine,
				(unsigned long long)dev->stats.quarantine_refused);
		}
		rc = ISO_ERR_FULL;
		/* Seen by the node at its next tick however busy the lock stays (#1333). */
		cs_stat_publish(dev);
		goto out;
	}

	cs_quarantine_entry *e = append_entry(dev);
	e->first_block = first;
	e->n_blocks = dev->extent_blocks;
	e->block = block;
	e->since_ns = iso_realtime_ns();
	e->probed_ns = 0;
	e->strikes = 0;
	e->reason = (uint8_t)why;
	cs_retired_note(dev, iso_now_ns());

	char uuid[ISO_UUID_STR_LEN];
	char retired[32];
	LOG_WARN("chunkstore %s: retiring the %s at block %llu in region %llu (%s); nothing will be "
		 "placed there again, anything on it moves out with the next collection, and it is "
		 "re-probed in a month. %s retired (%.5f%%)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid),
		 iso_fmt_bytes(retired, sizeof retired,
			       (uint64_t)dev->extent_blocks * dev->geom.block_size),
		 (unsigned long long)first, (unsigned long long)seg,
		 why == CS_QUARANTINE_SLOW ? "still slow when nothing else was running" : "unreadable",
		 iso_fmt_bytes(retired, sizeof retired,
			       cs_quarantine_blocks(dev) * dev->geom.block_size),
		 retired_pct(dev));

	/* A segment with more holes than its header can name is retired whole. That is the honest
	 * fallback -- the header is what a walk reads, so a hole it cannot name is a hole nothing
	 * would step over -- and fourteen weak extents in one segment is a signal in its own right. */
	/* Collection should reach this segment before it reaches a cheaper one: whatever is live on
	 * the weak extent is what wants moving, and until it moves the hole cannot take effect --
	 * this segment's header was stamped before the extent was suspect. */
	cs_segtab_set_weak(&dev->segtab, seg, true);

	cs_holes holes;
	if (!cs_quarantine_holes(dev, seg, &holes)) {
		LOG_WARN("chunkstore %s: region %llu now has more weak extents than a segment header "
			 "can name; retiring the whole region",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)seg);
		cs_segtab_set_quarantined(&dev->segtab, seg, true);
	}

	/* The segment being appended to had its header stamped before this extent was suspect, so a
	 * walk over it would not step where the append path now would. Roll to a fresh segment,
	 * whose header names the hole; the abandoned tail comes back at the next collection, when
	 * this segment is reopened with the hole in *its* header.
	 *
	 * A device with nowhere to roll to keeps writing here. That is deliberate: the writes are
	 * slow, not failing, and refusing every write to a device that still has capacity would
	 * turn a weak sector into an outage. */
	if (dev->head_seg == seg && !dev->read_only && !dev->failed) {
		iso_err roll = cs_roll_segment(dev, 1);
		if (roll != ISO_OK)
			LOG_WARN("chunkstore %s: the weak extent is in the region being written to "
				 "and there is nowhere to move the log to (%s); appends continue "
				 "there until collection frees it",
				 iso_uuid_format(uuid, &dev->geom.dev_uuid), iso_strerr(roll));
	}

	checkpoint_now(dev, "the retirement", first);
	/* The day's count the node judges the disk by, current at its next tick even when every
	 * look it takes finds the lock busy: a slow disk's queued reads held it for minutes, and
	 * 28 retirements against a line of 2 went unjudged (#1333). */
	cs_stat_publish(dev);

out:
	cs_dev_unlock(dev);
	return rc;
}

iso_err cs_quarantine_release(cs_device *dev, uint64_t first_block)
{
	cs_dev_lock(dev);
	iso_err rc = ISO_OK;

	cs_quarantine_entry *e = find(dev, first_block);
	if (!e) {
		rc = ISO_ERR_NOTFOUND;
		goto out;
	}

	uint64_t now = iso_realtime_ns();
	uint64_t held_ns = now > e->since_ns ? now - e->since_ns : 0;
	uint32_t strikes = e->strikes;

	/* The drive moved what was weak here to a spare: the defects seen in the region stay on the
	 * map as history, healed, and leave its count (plan 28x). */
	if (cs_defect_heal(&dev->defects, cs_geom_block_off(&dev->geom, e->first_block),
			   (uint64_t)e->n_blocks * dev->geom.block_size))
		dev->defects_dirty = true;

	/* Order preserved: the list is small, and "newest last" is what an operator reads. */
	uint32_t idx = (uint32_t)(e - dev->quarantine);
	memmove(&dev->quarantine[idx], &dev->quarantine[idx + 1],
		(size_t)(dev->n_quarantine - idx - 1) * sizeof *dev->quarantine);
	dev->n_quarantine--;

	/* A segment retired whole because it had too many holes may now be nameable again, and one
	 * with no weak extents left is no longer worth collecting ahead of its neighbours. */
	uint64_t seg;
	if (cs_geom_seg_of_block(&dev->geom, first_block, &seg)) {
		cs_holes holes;
		if (cs_quarantine_holes(dev, seg, &holes))
			cs_segtab_set_quarantined(&dev->segtab, seg, false);
		cs_segtab_set_weak(&dev->segtab, seg, holes.n != 0);
	}

	char uuid[ISO_UUID_STR_LEN];
	LOG_INFO("chunkstore %s: the extent at block %llu is back in service after %llu days and "
		 "%u failed re-probes; the drive has replaced the media behind it",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)first_block,
		 (unsigned long long)(held_ns / (86400ULL * ISO_NS_PER_SEC)), strikes);

	checkpoint_now(dev, "the return to service", first_block);

out:
	cs_dev_unlock(dev);
	return rc;
}

iso_err cs_quarantine_strike(cs_device *dev, uint64_t first_block)
{
	cs_dev_lock(dev);
	iso_err rc = ISO_OK;

	cs_quarantine_entry *e = find(dev, first_block);
	if (!e) {
		rc = ISO_ERR_NOTFOUND;
		goto out;
	}

	e->strikes++;
	e->probed_ns = iso_realtime_ns();

	char uuid[ISO_UUID_STR_LEN];
	LOG_DEBUG("chunkstore %s: the extent at block %llu is still weak on its %u re-probe; it "
		  "stays retired for another month",
		  iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)first_block,
		  e->strikes);

	/* The strike is what paces the next parole, so it goes to the platter with the rest of the
	 * entry. Without it a machine that keeps restarting re-probes the same extent forever. */
	checkpoint_now(dev, "a failed re-probe", first_block);

out:
	cs_dev_unlock(dev);
	return rc;
}

/* ------------------------------------------------------------------ holes, as a walk sees them */

bool cs_quarantine_holes(const cs_device *dev, uint64_t seg_no, cs_holes *out)
{
	memset(out, 0, sizeof *out);

	uint64_t first = cs_geom_seg_first_block(&dev->geom, seg_no);
	uint64_t end = cs_geom_seg_end_block(&dev->geom, seg_no);

	/* Collected in ascending order, and adjacent extents merged into one run: two neighbours
	 * are one hole to step over, and merging is what keeps a header's fourteen slots counting
	 * defects rather than extents. */
	for (uint64_t at = first; at < end;) {
		const cs_quarantine_entry *e = NULL;
		for (uint32_t i = 0; i < dev->n_quarantine; i++) {
			const cs_quarantine_entry *q = &dev->quarantine[i];
			if (q->first_block < at || q->first_block >= end)
				continue;
			if (!e || q->first_block < e->first_block)
				e = q;
		}
		if (!e)
			break;

		uint64_t run_first = e->first_block;
		uint64_t run_end = e->first_block + e->n_blocks;
		for (bool grew = true; grew;) {
			grew = false;
			for (uint32_t i = 0; i < dev->n_quarantine; i++) {
				const cs_quarantine_entry *q = &dev->quarantine[i];
				if (q->first_block != run_end)
					continue;
				run_end = q->first_block + q->n_blocks;
				grew = true;
			}
		}

		if (out->n >= CS_SEG_MAX_HOLES)
			return false;
		out->run[out->n].first = run_first;
		out->run[out->n].end = run_end > end ? end : run_end;
		out->n++;
		at = run_end;
	}
	return true;
}

void cs_quarantine_stamp(const cs_device *dev, uint64_t seg_no, cs_seg_header *h)
{
	h->extent_blocks = (uint16_t)dev->extent_blocks;
	h->n_holes = 0;

	cs_holes holes;
	if (!cs_quarantine_holes(dev, seg_no, &holes))
		return; /* retired whole instead; the header names none */

	uint64_t first = cs_geom_seg_first_block(&dev->geom, seg_no);
	uint64_t unit = dev->extent_blocks ? dev->extent_blocks : 1;
	for (unsigned i = 0; i < holes.n && i < CS_SEG_MAX_HOLES; i++) {
		uint64_t idx = (holes.run[i].first - first) / unit;
		uint64_t count = (holes.run[i].end - holes.run[i].first + unit - 1) / unit;
		/* A run that fills the segment cannot be counted in sixteen bits, and does not need
		 * to be: a segment that far gone is retired whole, and the header names nothing. */
		if (idx > 65535 || count == 0 || count > 65535)
			continue;
		h->holes[i].first = (uint16_t)idx;
		h->holes[i].count = (uint16_t)count;
		h->n_holes++;
	}
}

void cs_holes_from_header(cs_holes *out, const cs_seg_header *h, const cs_geom *g, uint64_t seg_no)
{
	memset(out, 0, sizeof *out);

	uint64_t unit = h->extent_blocks;
	if (!unit || unit > g->segment_blocks)
		return; /* a header from before this existed, or a corrupt one: no holes */

	uint64_t first = cs_geom_seg_first_block(g, seg_no);
	uint64_t end = cs_geom_seg_end_block(g, seg_no);

	for (unsigned i = 0; i < h->n_holes && i < CS_SEG_MAX_HOLES; i++) {
		uint64_t run_first = first + (uint64_t)h->holes[i].first * unit;
		uint64_t run_end = run_first + (uint64_t)h->holes[i].count * unit;
		/* A header is untrusted input like everything else on the platter: a run that
		 * leaves its own segment is dropped rather than followed (plan section 0b). */
		if (run_first < first || run_first >= end || run_end <= run_first || run_end > end)
			continue;
		out->run[out->n].first = run_first;
		out->run[out->n].end = run_end;
		out->n++;
	}
}

bool cs_seg_holes_parse(const cs_device *dev, uint64_t seg_no, uint64_t seg_seq, const void *blk,
			cs_holes *out)
{
	memset(out, 0, sizeof *out);
	cs_seg_header sh;
	memcpy(&sh, blk, sizeof sh);
	/* A header of another incarnation names another life's holes: none is better than those. */
	if (cs_validate_seg_header(&sh, &dev->geom, seg_no) != ISO_OK || sh.seg_seq != seg_seq)
		return false;
	cs_holes_from_header(out, &sh, &dev->geom, seg_no);
	return true;
}

bool cs_seg_holes_read(cs_device *dev, uint64_t seg_no, uint64_t seg_seq, cs_holes *out)
{
	memset(out, 0, sizeof *out);
	if (!cs_geom_seg_ok(&dev->geom, seg_no) ||
	    cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK)
		return false;
	uint64_t first = cs_geom_seg_first_block(&dev->geom, seg_no);
	/* An unwritten or OFFLINE zone has no header to read, and a drive may refuse the read. */
	if (cs_zone_nothing_to_read(dev, seg_no))
		return false;
	iso_err rc = cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
				cs_geom_block_off(&dev->geom, first));
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, rc, "reading a segment header",
				   cs_geom_block_off(&dev->geom, first), dev->geom.block_size, 0);
		return false;
	}
	return cs_seg_holes_parse(dev, seg_no, seg_seq, dev->iobuf, out);
}

void cs_quarantine_learn(cs_device *dev, const cs_seg_header *h, uint64_t seg_no)
{
	cs_holes holes;
	cs_holes_from_header(&holes, h, &dev->geom, seg_no);

	uint64_t unit = h->extent_blocks ? h->extent_blocks : dev->extent_blocks;
	for (unsigned i = 0; i < holes.n; i++) {
		for (uint64_t at = holes.run[i].first; at < holes.run[i].end; at += unit) {
			if (dev->n_quarantine >= CS_MAX_QUARANTINE || covering(dev, at))
				continue;
			cs_quarantine_entry *e = append_entry(dev);
			e->first_block = at;
			e->n_blocks = (uint32_t)unit;
			e->block = at;
			/* The header records that the extent was retired, not when or why. Dating
			 * it now is the honest answer and costs one extra month of parole. */
			e->since_ns = iso_realtime_ns();
			e->reason = CS_QUARANTINE_SLOW;
		}
	}
}

size_t cs_quarantine_list(cs_device *dev, cs_quarantine_info *out, size_t max)
{
	cs_dev_lock(dev);

	size_t n = 0;
	for (uint32_t i = 0; i < dev->n_quarantine && n < max; i++) {
		const cs_quarantine_entry *e = &dev->quarantine[i];

		memset(&out[n], 0, sizeof out[n]);
		out[n].first_block = e->first_block;
		out[n].blocks = e->n_blocks;
		out[n].bytes = (uint64_t)e->n_blocks * dev->geom.block_size;
		out[n].worst_block = e->block;
		out[n].since_ns = e->since_ns;
		out[n].probed_ns = e->probed_ns;
		out[n].strikes = e->strikes;
		out[n].reason = e->reason;
		(void)cs_geom_seg_of_block(&dev->geom, e->first_block, &out[n].seg_no);

		/* Settled means the walk over this segment already steps around the extent, so
		 * nothing live can be sitting on it: either the segment holds nothing at all, or it
		 * was opened after the extent was retired and its header names the hole. Parole
		 * writes, so this is the question it has to ask first. */
		const cs_segtab_slot *sl = cs_segtab_at(&dev->segtab, out[n].seg_no);
		bool free_seg = sl && sl->seg_type == CS_SEG_FREE;
		cs_holes holes;
		bool named = false;
		if (!free_seg && dev->head_seg == out[n].seg_no)
			named = cs_holes_hit(&dev->head_holes, e->first_block, e->n_blocks);
		else if (!free_seg && cs_quarantine_holes(dev, out[n].seg_no, &holes))
			named = false; /* a closed segment's header was stamped before this */
		out[n].settled = free_seg || named;
		n++;
	}

	cs_dev_unlock(dev);
	return n;
}

size_t cs_quarantine_count(cs_device *dev)
{
	cs_dev_lock(dev);
	size_t n = dev->n_quarantine;
	cs_dev_unlock(dev);
	return n;
}

bool cs_quarantined(cs_device *dev, uint64_t block)
{
	cs_dev_lock(dev);
	uint64_t seg;
	bool yes = covering(dev, block) != NULL ||
		   (cs_geom_seg_of_block(&dev->geom, block, &seg) &&
		    cs_segtab_quarantined(&dev->segtab, seg));
	cs_dev_unlock(dev);
	return yes;
}

/* ------------------------------------------------------------------ suspicion
 *
 * The gap between "this was slow" and "this region is weak" is where every mistake in this area
 * lives. A drive that is busy is slow; a drive behind a saturated queue is slow; a drive whose
 * firmware is doing its own background scan is slow. None of those is a sector worth retiring, and
 * all of them look identical from one timed operation.
 *
 * So a slow operation records a *candidate* and nothing more. What settles it is re-reading the
 * same block when nothing else is asking the disk for anything, which is a question only the
 * maintenance thread is in a position to ask.
 */

void cs_note_slow_region(cs_device *dev, uint64_t block, uint64_t took_ns)
{
	uint64_t seg;
	if (!cs_geom_seg_of_block(&dev->geom, block, &seg))
		return;

	uint64_t now = iso_now_ns();

	for (uint32_t i = 0; i < dev->n_slow; i++) {
		if (dev->slow[i].seg_no != seg)
			continue;
		dev->slow[i].slow_ops++;
		dev->slow[i].last_ns = now;
		/* Follow the worst block: it is the one a probe should re-read, and within a region
		 * the slowest operation is the best guess at where the weak media is. */
		if (took_ns > dev->slow[i].worst_ns) {
			dev->slow[i].worst_ns = took_ns;
			dev->slow[i].block = block;
		}
		return;
	}

	cs_slow_region *e;
	if (dev->n_slow < CS_SLOW_CANDIDATES) {
		e = &dev->slow[dev->n_slow++];
	} else {
		/* Full: displace the least suspicious. A region hit once three hours ago is worth
		 * less than the one being hit now, and keeping the oldest would let a device that
		 * was briefly busy at boot crowd out everything learned since. */
		e = NULL;
		for (uint32_t i = 0; i < dev->n_slow; i++)
			if (!dev->slow[i].bad_blocks && (!e || dev->slow[i].slow_ops < e->slow_ops))
				e = &dev->slow[i];
		/* Nothing here is less suspicious than a first sighting; a read that failed is
		 * always more suspicious than one that was slow (plan 28h). */
		if (!e || e->slow_ops > 1)
			return;
	}

	memset(e, 0, sizeof *e);
	e->seg_no = seg;
	e->block = block;
	e->slow_ops = 1;
	e->worst_ns = took_ns;
	e->first_ns = now;
	e->last_ns = now;
}

bool cs_note_unreadable_region(cs_device *dev, uint64_t block, uint64_t nblocks)
{
	uint64_t seg;
	if (!nblocks || !cs_geom_seg_of_block(&dev->geom, block, &seg))
		return false;

	/* One segment, and no more of it than CS_UNREADABLE_EXTENTS extents from the one the read
	 * started in: a record never crosses a segment, and the probe reads each extent once. */
	uint64_t end = block + nblocks;
	uint64_t seg_end = cs_geom_seg_end_block(&dev->geom, seg);
	uint64_t reach = extent_of(dev, block) +
			 (uint64_t)CS_UNREADABLE_EXTENTS * (dev->extent_blocks ? dev->extent_blocks : 1);
	if (end > seg_end)
		end = seg_end;
	if (end > reach)
		end = reach;

	/* Retired already, every extent of it: the failure is explained and there is nothing left
	 * for a probe to find. */
	if (cs_segtab_quarantined(&dev->segtab, seg))
		return true;
	uint64_t eb = dev->extent_blocks ? dev->extent_blocks : 1;
	bool open = false;
	for (uint64_t x = extent_of(dev, block); x < end && !open; x += eb)
		open = !covering(dev, x > block ? x : block);
	if (!open)
		return true;

	uint64_t now = iso_now_ns();
	cs_slow_region *e = NULL;
	cs_slow_region *pending = NULL;
	for (uint32_t i = 0; i < dev->n_slow; i++) {
		cs_slow_region *s = &dev->slow[i];
		if (s->seg_no != seg)
			continue;
		if (!s->bad_blocks) {
			/* Only slow so far: the failed read makes it a failed range. A segment
			 * never holds a slow-only candidate beside a failed one. */
			e = s;
			break;
		}
		/* A failed range of the segment already waits for the probe. It takes this one in
		 * when the probe can read both as one range, within CS_UNREADABLE_EXTENTS extents;
		 * one further away is a candidate of its own. Grown defects cluster, so three spots
		 * in one segment is the normal shape of a weak drive, and a spot left out here is
		 * never read again: the repair has moved its chunk away (plan 28h, W1). */
		uint64_t s_end = s->bad_block + s->bad_blocks;
		uint64_t lo = s->bad_block < block ? s->bad_block : block;
		uint64_t hi = s_end > end ? s_end : end;
		if (hi <= extent_of(dev, lo) + (uint64_t)CS_UNREADABLE_EXTENTS * eb) {
			s->bad_block = lo;
			s->bad_blocks = (uint32_t)(hi - lo);
			s->last_ns = now;
			return true;
		}
		pending = s;
	}
	if (!e && dev->n_slow < CS_SLOW_CANDIDATES) {
		e = &dev->slow[dev->n_slow++];
		memset(e, 0, sizeof *e);
		e->seg_no = seg;
		e->block = block;
		e->first_ns = now;
	} else if (!e) {
		/* Full: a slow-only candidate makes room, the least suspicious first. */
		for (uint32_t i = 0; i < dev->n_slow; i++)
			if (!dev->slow[i].bad_blocks && (!e || dev->slow[i].slow_ops < e->slow_ops))
				e = &dev->slow[i];
		if (!e && pending) {
			/* Every slot holds a failed range, one of them this segment's: the place is
			 * named, so its error counts once (W2). XXX: the spot itself is not probed
			 * unless it fails again once a slot is free (W4, #352). */
			pending->last_ns = now;
			return true;
		}
		if (!e)
			return false;
		memset(e, 0, sizeof *e);
		e->seg_no = seg;
		e->block = block;
		e->first_ns = now;
	}
	e->bad_block = block;
	e->bad_blocks = (uint32_t)(end - block);
	e->last_ns = now;
	return true;
}

size_t cs_slow_regions(cs_device *dev, cs_slow_region *out, size_t max)
{
	cs_dev_lock(dev);
	size_t n = dev->n_slow < max ? dev->n_slow : max;
	if (n)
		memcpy(out, dev->slow, n * sizeof *out);
	cs_dev_unlock(dev);
	return n;
}

static void forget_candidate(cs_device *dev, uint32_t idx)
{
	if (idx >= dev->n_slow)
		return;
	dev->slow[idx] = dev->slow[--dev->n_slow];
}

/* Re-read one block and say how many of the reads were slow. A read that fails outright is worse
 * than slow and says so, which is what separates a weak sector from an unreadable one. */
static unsigned probe_block(cs_device *dev, uint64_t block, unsigned reads, uint64_t threshold,
			    bool *unreadable, uint64_t *worst_ns)
{
	*unreadable = false;
	*worst_ns = 0;

	/* With the lock let go, into this thread's own buffer (plan 28p, #327): these are reads of a
	 * region suspected of being slow, the slowest reads there are, and nothing else may wait for
	 * them. Only their time and whether they came back are asked; the bytes are nobody's. */
	uint8_t *buf = cs_thread_buf(dev->geom.block_size, dev->geom.block_size);
	unsigned slow = 0;
	for (unsigned i = 0; i < reads; i++) {
		uint64_t took = 0;
		iso_err rc = cs_io_read_medium_from(dev->io, CS_IO_BG, buf, dev->geom.block_size,
						    cs_geom_block_off(&dev->geom, block), &took);

		if (rc != ISO_OK) {
			/* Deliberately not counted toward the device's read-error rate. That rate
			 * asks whether the disk is failing; this read is evidence about a region we
			 * went looking for, and letting a probe fail-stop the device would mean the
			 * act of investigating a weak sector took the disk out. */
			*unreadable = true;
			return slow;
		}

		if (took > *worst_ns)
			*worst_ns = took;
		if (took >= threshold)
			slow++;
	}
	return slow;
}

/* Re-read a failed range an extent at a time, with the lock let go, and retire every extent whose
 * piece fails again (plan 28h, W1). Returns how many it retired. One read each: the first failure
 * was the drive's own answer after its retries, and a second is the confirmation; a piece that
 * reads clean now was remapped or was a passing fault, and costs nothing. */
static unsigned probe_range(cs_device *dev, uint64_t first, uint64_t n)
{
	uint64_t eb = dev->extent_blocks ? dev->extent_blocks : 1;
	uint64_t bs = dev->geom.block_size;
	unsigned condemned = 0;
	for (uint64_t x = extent_of(dev, first); x < first + n; x += eb) {
		uint64_t from = x > first ? x : first;
		uint64_t to = x + eb < first + n ? x + eb : first + n;
		if (cs_quarantined(dev, from))
			continue;
		uint8_t *buf = cs_thread_buf((size_t)((to - from) * bs), (size_t)bs);
		uint64_t took = 0;
		/* Not counted toward the read-error rate, as probe_block's are not. */
		iso_err rc = cs_io_read_medium_from(dev->io, CS_IO_BG, buf,
						    (size_t)((to - from) * bs),
						    cs_geom_block_off(&dev->geom, from), &took);
		if (rc != ISO_OK && cs_quarantine_block(dev, from, CS_QUARANTINE_IO_ERROR) == ISO_OK)
			condemned++;
	}
	return condemned;
}

/* Re-read a slow-only candidate's worst block `reads` times and retire its extent on a majority of
 * slow reads, or on one that fails. Returns 1 when it retired the extent. */
static unsigned probe_slow(cs_device *dev, uint64_t seg_no, uint64_t block, unsigned reads,
			   uint64_t threshold)
{
	bool unreadable = false;
	uint64_t worst = 0;
	unsigned slow = probe_block(dev, block, reads, threshold, &unreadable, &worst);

	/* A majority, not any one of them. A single unlucky probe -- the drive servicing a client
	 * read, its own firmware doing a background scan -- must not cost 256 MiB. */
	bool weak = unreadable || slow * 2 > reads;

	char uuid[ISO_UUID_STR_LEN];
	if (!weak) {
		LOG_DEBUG("chunkstore %s: region %llu re-read clean (%u of %u slow, worst %llu ms); "
			  "it was a busy queue, not the media",
			  iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)seg_no,
			  slow, reads, (unsigned long long)(worst / 1000000ull));
		/* A clean region's extents that were only ever slow were the queue's too, and are
		 * healed: no export skips them and no rate counts them (plan 28x, after review). */
		cs_dev_lock(dev);
		if (cs_defect_heal_slow(&dev->defects,
					cs_geom_block_off(&dev->geom,
							  cs_geom_seg_first_block(&dev->geom, seg_no)),
					(uint64_t)dev->geom.segment_blocks * dev->geom.block_size))
			dev->defects_dirty = true;
		cs_dev_unlock(dev);
		return 0;
	}
	return cs_quarantine_block(dev, block,
				   unreadable ? CS_QUARANTINE_IO_ERROR : CS_QUARANTINE_SLOW) == ISO_OK;
}

iso_err cs_probe_step(cs_device *dev, unsigned max_regions, unsigned *retired)
{
	if (retired)
		*retired = 0;
	if (!max_regions)
		return ISO_OK;

	/* Collect the candidates worth testing under the lock, then let go of it: the probe reads
	 * are the slow part by definition, and holding the device lock across five of them would
	 * stall every client on exactly the disk that is already struggling. */
	struct {
		uint64_t seg_no;
		uint64_t block;
		uint64_t bad_block;
		uint32_t bad_blocks;
		uint32_t slow_ops;
	} due[CS_SLOW_CANDIDATES];
	unsigned n_due = 0;

	cs_dev_lock(dev);
	unsigned reads = dev->slow_probe_reads;
	unsigned after = dev->slow_probe_after;
	uint64_t threshold = dev->slow_io_ns;
	/* A slow-only candidate needs the slow-probe settings; one whose read failed needs only a
	 * device that still reads (plan 28h, W1). */
	bool usable = !dev->failed;
	bool slow_usable = usable && after && reads && threshold;

	if (usable) {
		for (uint32_t i = 0; i < dev->n_slow && n_due < max_regions; i++) {
			if (!dev->slow[i].bad_blocks &&
			    (!slow_usable || dev->slow[i].slow_ops < after))
				continue;
			/* Already retired: the candidate has done its job and only takes up a
			 * slot. The question is about the block, not its segment -- a segment with
			 * one retired extent is still in service, and a different weak extent in it
			 * is still worth probing. */
			if ((!dev->slow[i].bad_blocks && covering(dev, dev->slow[i].block)) ||
			    cs_segtab_quarantined(&dev->segtab, dev->slow[i].seg_no)) {
				forget_candidate(dev, i--);
				continue;
			}
			due[n_due].seg_no = dev->slow[i].seg_no;
			due[n_due].block = dev->slow[i].block;
			due[n_due].bad_block = dev->slow[i].bad_block;
			due[n_due].bad_blocks = dev->slow[i].bad_blocks;
			due[n_due].slow_ops = dev->slow[i].slow_ops;
			n_due++;
		}
	}
	cs_dev_unlock(dev);

	if (!usable || !n_due)
		return ISO_OK;

	unsigned condemned = 0;
	for (unsigned i = 0; i < n_due; i++) {
		unsigned here = due[i].bad_blocks
					? probe_range(dev, due[i].bad_block, due[i].bad_blocks)
					: probe_slow(dev, due[i].seg_no, due[i].block, reads, threshold);
		/* A failed range keeps the slow history the entry had before the read failed. When
		 * the range reads clean the region is judged on its slow reads too, so what was only
		 * ever slow there is healed as a clean region heals it; a range just retired leaves
		 * the region's slow extents as they are (plan 28x review 6, plan 28h). */
		if (due[i].bad_blocks && !here && slow_usable && due[i].slow_ops >= after)
			here = probe_slow(dev, due[i].seg_no, due[i].block, reads, threshold);
		condemned += here;

		/* Either way the suspicion has been answered and the slot is free for the next one.
		 * A weak region is now on the quarantine list; a clean one has been cleared, and if
		 * it is genuinely weak it will be recorded again by the next slow operation. The
		 * slot forgotten is the one probed, not the first of its segment: a segment can hold
		 * several failed ranges, and one named or widened while the lock was let go has not
		 * been answered (its retired extents are skipped when it is). */
		cs_dev_lock(dev);
		for (uint32_t j = 0; j < dev->n_slow; j++) {
			const cs_slow_region *s = &dev->slow[j];
			if (s->seg_no == due[i].seg_no && s->bad_blocks == due[i].bad_blocks &&
			    (!s->bad_blocks || s->bad_block == due[i].bad_block)) {
				forget_candidate(dev, j);
				break;
			}
		}
		cs_dev_unlock(dev);
	}

	if (retired)
		*retired = condemned;
	return ISO_OK;
}

/* ------------------------------------------------------------------ parole
 *
 * The reference disk has 36 reassigned sectors and is in perfect health, because a drive that finds
 * weak media moves the LBA to a spare and carries on. That is invisible from up here -- there is no
 * notification, and the SMART counter that reflects it moves for other reasons too -- so a region
 * retired six weeks ago may well be sitting on good media now, and the only way to know is to write
 * to it and read it back.
 *
 * Which is safe precisely because the region is empty: collection has already moved its records out
 * before parole will look at it, so the write destroys nothing. It is also the same repair the
 * drive's own background scan performs -- the reference disk logs four sectors "Recovered via
 * rewrite in-place" -- offered deliberately at the one moment it costs nothing.
 */

/* Blocks sampled across a region. Enough that a region with one bad spot is unlikely to pass by
 * being sampled around it, few enough that a parole is a handful of IOs rather than a scan of
 * 256 MiB. The block that caused the retirement is always tested on top of these. */
#define CS_PAROLE_SAMPLE 8u

/* A pattern that is recognisably not data and, deliberately, not any of the format's magic
 * numbers: a rebuild scanning a device mid-parole must see a segment that fails validation rather
 * than one it believes. */
static void parole_pattern(uint8_t *buf, size_t len, uint64_t block)
{
	for (size_t off = 0; off + 16 <= len; off += 16) {
		memcpy(buf + off, "ISOPAROLE_______", 16);
		for (unsigned b = 0; b < 8; b++)
			buf[off + 8 + b] = (uint8_t)(block >> (8 * b));
	}
}

/*
 * parole_block
 *		Test one block: write the pattern (when writing is allowed), read it back, and judge it
 *		on both time and content.
 *
 * Returns false the moment the block fails either. Called without `dev->lock`. A failed flush is
 * not the block's verdict but the device's (#518): the drive may have dropped its cache, and with
 * it every put written since the last flush that succeeded, so the device is fail-stopped as every
 * other failed flush of it does, `*flush_failed` is set, and the caller stops. Under O_DIRECT
 * nothing is left dirty for the next cs_sync to find, which without the fail-stop answered OK and
 * acknowledged those puts.
 */
static bool parole_block(cs_device *dev, uint64_t block, bool may_write, uint64_t threshold,
			 uint64_t *worst_ns, bool *flush_failed)
{
	/* Without the device lock, into this thread's own buffer (plan 28p, #327): the extent is
	 * retired, so nothing else writes it -- a segment opened over it names it a hole -- and only
	 * this thread releases it. The flush is the device's flush, under its own lock. */
	const uint32_t bs = dev->geom.block_size;
	uint8_t *buf = cs_thread_buf(bs, bs);
	uint64_t off = cs_geom_block_off(&dev->geom, block);

	if (may_write) {
		parole_pattern(buf, bs, block);
		uint64_t began = iso_now_ns();
		iso_err rc = cs_io_write_from(dev->io, CS_IO_BG, buf, bs, off);
		uint64_t took = iso_now_ns() - began;
		if (rc != ISO_OK)
			return false;
		if (took > *worst_ns)
			*worst_ns = took;
		if (took >= threshold)
			return false;
		pthread_mutex_lock(&dev->flush_lock);
		rc = cs_io_flush(dev->io);
		if (rc != ISO_OK) {
			/* Failed before `flush_lock` is let go (taken before `lock`, as cs_sync takes
			 * them): a cs_sync waiting on it then finds the device failed. Let go first,
			 * that sync's own flush could succeed on a drive that dropped the puts and
			 * raise `durable_wseq` over them. */
			cs_dev_lock(dev);
			cs_fail(dev, rc, "flushing the device after a retired extent's test write");
			cs_dev_unlock(dev);
			pthread_mutex_unlock(&dev->flush_lock);
			*flush_failed = true;
			return false;
		}
		pthread_mutex_unlock(&dev->flush_lock);
	}

	memset(buf, 0, bs);
	uint64_t took = 0;
	iso_err rc = cs_io_read_medium_from(dev->io, CS_IO_BG, buf, bs, off, &took);
	if (rc != ISO_OK)
		return false;
	if (took > *worst_ns)
		*worst_ns = took;
	if (took >= threshold)
		return false;

	if (may_write) {
		/* Bytes as well as speed. A sector that reads quickly and wrongly is worse than one
		 * that reads slowly, and this is the only place the store can check a region's media
		 * directly rather than through a record's digest. */
		uint8_t want[64];
		parole_pattern(want, sizeof want, block);
		for (size_t at = 0; at + sizeof want <= bs; at += sizeof want)
			if (memcmp(buf + at, want, sizeof want) != 0)
				return false;
	}
	return true;
}

/* Where to sample. The block whose slowness retired the extent first, then a spread across the
 * rest of it -- and never the segment's header block, which a rebuild reads and which parole must
 * not leave something in that looks like a header.
 *
 * An extent is 32 blocks at the default size, so a spread of eight covers a quarter of it. That is
 * a far denser test than the segment-sized version managed, which is the other thing a smaller
 * region buys: the whole of it can actually be checked. */
static unsigned parole_sample(const cs_device *dev, const cs_quarantine_entry *e, uint64_t *out)
{
	uint64_t seg;
	if (!cs_geom_seg_of_block(&dev->geom, e->first_block, &seg))
		return 0;

	uint64_t hdr = cs_geom_seg_first_block(&dev->geom, seg);
	uint64_t first = e->first_block > hdr ? e->first_block : hdr + 1;
	uint64_t end = e->first_block + e->n_blocks;
	if (end <= first)
		return 0;

	unsigned n = 0;
	if (e->block >= first && e->block < end)
		out[n++] = e->block;

	uint64_t span = end - first;
	for (unsigned i = 0; i < CS_PAROLE_SAMPLE; i++) {
		uint64_t b = first + (span * i) / CS_PAROLE_SAMPLE;
		if (n && b == out[0])
			continue;
		out[n++] = b;
	}
	return n;
}

/*
 * cs_parole_step
 *		Re-test up to `max_regions` retired regions that have waited out `quarantine_retest_ns`.
 *
 * Writes a pattern across a spread of each region's blocks, flushes, reads it back, and times it.
 * Full speed and correct bytes put the region back in service; a slow or wrong block is a strike
 * and another retest period. Only regions that collection has already emptied are tested, because
 * the test writes -- which is also what makes it safe, and what makes it the same rewrite the
 * drive's own background scan uses to repair a weak sector, offered at the one moment it costs
 * nothing. On a read-only, failed or host-managed device the test only reads.
 *
 * A failed flush is not a region's verdict but the device's (#518): the device is fail-stopped
 * (cs_fail, as every other failed flush of it), the region gets no strike, and the step tests no
 * more regions. The step still returns ISO_OK -- the failure is the device's state, which the
 * caller sees through cs_failed -- and `*released` counts the regions that came back before it.
 *
 * Called without `dev->lock` (it takes it, and `flush_lock` before it, itself). Bounded and
 * synchronous like the probe and scrub steps: the maintenance thread calls it on their timer, and
 * a test calls it directly. Writes the quarantine table to the platter (a checkpoint) when a
 * region comes back, takes a strike, or carried a stamp ahead of the clock (re-stamped).
 */
iso_err cs_parole_step(cs_device *dev, unsigned max_regions, unsigned *released)
{
	if (released)
		*released = 0;
	if (!max_regions)
		return ISO_OK;

	cs_quarantine_entry due[CS_SLOW_CANDIDATES];
	unsigned n_due = 0;
	bool may_write;

	cs_dev_lock(dev);
	uint64_t retest = dev->quarantine_retest_ns;
	uint64_t now = iso_realtime_ns();

	/* Writing is what makes this a rewrite rather than a re-read. It is off on a read-only or
	 * failed device for the obvious reason, and on a host-managed device because a free zone
	 * accepts writes only at its write pointer -- a parole write there would be refused by the
	 * drive and would fail-stop a device that is in fact healthy (plan section 3a). */
	may_write = !dev->read_only && !dev->failed && dev->io->zoned != CS_ZONED_HOST_MANAGED;

	/* Not on a fail-stopped device (plan 28p): it is being rebuilt elsewhere, and re-testing
	 * its media gives back nothing it will use. */
	uint64_t threshold = dev->slow_io_ns;
	uint32_t restamped = 0;
	uint64_t restamp_block = 0, restamp_ahead = 0;
	if (retest && threshold && !dev->failed) {
		for (uint32_t i = 0; i < dev->n_quarantine && n_due < max_regions; i++) {
			cs_quarantine_entry *e = &dev->quarantine[i];

			/* A stamp ahead of the clock is an age nobody knows, not a wait until that
			 * date (plan 28y-c, c-f): a clock that was ahead when the extent was retired
			 * -- a rebuild before NTP set it -- would keep it out for as long as the
			 * clock was wrong, years perhaps. It is re-stamped now, so it costs at most
			 * one retest period, and the new stamp goes to the platter. */
			uint64_t last = e->probed_ns ? e->probed_ns : e->since_ns;
			if (now < last) {
				e->probed_ns = now;
				if (!restamped++) {
					restamp_block = e->first_block;
					restamp_ahead = last - now;
				}
				continue;
			}

			/* Parole writes, so it only ever looks at an extent nothing live can be
			 * sitting on: one whose segment holds nothing at all, or one the segment's
			 * current incarnation was opened knowing about, whose header names the hole
			 * and whose walk therefore steps around it. */
			uint64_t seg;
			if (!cs_geom_seg_of_block(&dev->geom, e->first_block, &seg))
				continue;
			const cs_segtab_slot *sl = cs_segtab_at(&dev->segtab, seg);
			bool free_seg = sl && sl->seg_type == CS_SEG_FREE;
			bool named = dev->head_seg == seg &&
				     cs_holes_hit(&dev->head_holes, e->first_block, e->n_blocks);
			if (!free_seg && !named)
				continue;

			if (now - last < retest)
				continue;

			due[n_due++] = *e;
		}
	}
	if (restamped) {
		char uuid[ISO_UUID_STR_LEN], ahead[32];
		LOG_WARN("chunkstore %s: %u retired extent(s) carried a stamp ahead of this node's "
			 "clock (the first, at block %llu, by %s); each now waits one retest period "
			 "from today instead. A clock that was ahead when they were retired does "
			 "this: check that chronyd runs and `chronyc tracking` shows it synchronised",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), restamped,
			 (unsigned long long)restamp_block,
			 iso_fmt_duration(ahead, sizeof ahead, restamp_ahead));
		checkpoint_now(dev, "a retired extent's stamp ahead of the clock", restamp_block);
	}
	cs_dev_unlock(dev);

	unsigned back = 0;
	bool flush_failed = false;
	for (unsigned i = 0; i < n_due && !flush_failed; i++) {
		uint64_t blocks[CS_PAROLE_SAMPLE + 1];
		uint64_t worst = 0;
		bool passed = true;

		cs_dev_lock(dev);
		unsigned n = parole_sample(dev, &due[i], blocks);
		cs_dev_unlock(dev);
		for (unsigned b = 0; b < n && passed; b++)
			passed = parole_block(dev, blocks[b], may_write, threshold, &worst,
					      &flush_failed);

		/* A failed flush judged the device, not the extent: no strike, and nothing more
		 * written to a device that is fail-stopped now. */
		if (n == 0 || flush_failed)
			continue;

		if (passed) {
			if (cs_quarantine_release(dev, due[i].first_block) == ISO_OK)
				back++;
		} else {
			cs_quarantine_strike(dev, due[i].first_block);
		}
	}

	if (released)
		*released = back;
	return ISO_OK;
}

/* ------------------------------------------------------------------ persistence */

void cs_quarantine_load(cs_device *dev, const cs_quarantine_entry *e)
{
	/* A checkpoint is as untrusted as the log it summarises (plan section 0b), and every field
	 * here is followed by a read and a write: parole writes a pattern across the extent, and
	 * the walks step over it. An entry that named blocks outside its own segment would have
	 * parole write over live data, and one whose extent left the device would read off the end.
	 */
	uint64_t seg, of;
	if (e->n_blocks == 0 || e->n_blocks > dev->geom.segment_blocks)
		return;
	if (!cs_geom_block_ok(&dev->geom, e->first_block) ||
	    !cs_geom_block_ok(&dev->geom, e->first_block + e->n_blocks - 1))
		return;
	if (!cs_geom_seg_of_block(&dev->geom, e->first_block, &seg))
		return;
	if (!cs_geom_seg_of_block(&dev->geom, e->first_block + e->n_blocks - 1, &of) || of != seg)
		return;
	if (e->reason == 0 || e->reason >= CS_QUARANTINE_REASON_MAX)
		return;
	/* The block that caused it is only ever probed, but it is probed *first*, so it is held to
	 * the same bound as the extent it claims to be in. */
	if (e->block < e->first_block || e->block >= e->first_block + e->n_blocks)
		return;
	if (dev->n_quarantine >= CS_MAX_QUARANTINE)
		return;
	if (find(dev, e->first_block))
		return;

	*append_entry(dev) = *e;
	cs_segtab_set_weak(&dev->segtab, seg, true);

	/* A segment whose holes no longer fit a header is retired whole, exactly as it would be if
	 * the last of them had just been found. */
	cs_holes holes;
	if (!cs_quarantine_holes(dev, seg, &holes))
		cs_segtab_set_quarantined(&dev->segtab, seg, true);
}

uint32_t cs_quarantine_save(const cs_device *dev, void *out, uint32_t max)
{
	uint32_t n = dev->n_quarantine < max ? dev->n_quarantine : max;
	if (n)
		memcpy(out, dev->quarantine, (size_t)n * sizeof *dev->quarantine);
	return n;
}

void cs_quarantine_clear(cs_device *dev)
{
	for (uint32_t i = 0; i < dev->n_quarantine; i++) {
		uint64_t seg;
		if (cs_geom_seg_of_block(&dev->geom, dev->quarantine[i].first_block, &seg)) {
			cs_segtab_set_quarantined(&dev->segtab, seg, false);
			cs_segtab_set_weak(&dev->segtab, seg, false);
		}
	}
	dev->n_quarantine = 0;
}
