/* SPDX-License-Identifier: AGPL-3.0-only */
/* The append path and the replay that reconstructs it.
 *
 * Every write the chunkstore makes goes through cs_log_append: chunk payloads, tombstones, the
 * records that close a segment and the ones that free it. Keeping them in one path is what makes
 * the log a single ordered sequence that replay can follow, and what makes `wseq` meaningful --
 * a strictly increasing number with no gaps, so a gap found during replay is unambiguously the
 * point where the machine stopped.
 */
#include "chunkstore/cs_internal.h"

#include <inttypes.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/clock.h"
#include "common/log.h"
#include "common/hex.h"

void cs_dev_lock(cs_device *dev)
{
	if (cs_dev_trylock(dev))
		return;

	atomic_fetch_add_explicit(&dev->lock_waiting, 1, memory_order_relaxed);
	uint64_t began = iso_now_ns();
	pthread_mutex_lock(&dev->lock);
	atomic_store_explicit(&dev->lock_held, true, memory_order_relaxed);
	uint64_t waited = iso_now_ns() - began;
	atomic_fetch_sub_explicit(&dev->lock_waiting, 1, memory_order_relaxed);
	atomic_fetch_add_explicit(&dev->lock_served, 1, memory_order_relaxed);

	dev->stats.lock_waits++;
	dev->stats.lock_wait_ns += waited;
	if (waited > dev->stats.lock_wait_max_ns)
		dev->stats.lock_wait_max_ns = waited;
}

bool cs_dev_lock_after_waiters(cs_device *dev, uint64_t max_ns)
{
	/* Served first, then waiting: a waiter counted in `waiting` ends its wait after this load of
	 * `served`, so `target` is reachable by the waiters counted and never overshoots. */
	uint64_t served = atomic_load_explicit(&dev->lock_served, memory_order_relaxed);
	uint32_t waiting = atomic_load_explicit(&dev->lock_waiting, memory_order_relaxed);
	bool all_served = true;
	if (waiting) {
		uint64_t target = served + waiting;
		uint64_t deadline = iso_now_ns() + max_ns;
		while (atomic_load_explicit(&dev->lock_served, memory_order_relaxed) < target) {
			if (iso_now_ns() >= deadline) {
				all_served = false;
				break;
			}
			sched_yield();
		}
	}
	cs_dev_lock(dev);
	return all_served;
}

/* ------------------------------------------------------------------ the per-thread read buffer */

typedef struct {
	uint8_t *buf;
	size_t bytes;
	size_t align;
} thread_buf;

static pthread_key_t thread_buf_key;
static pthread_once_t thread_buf_once = PTHREAD_ONCE_INIT;
/* The thread's own, cached here so the hot path is a TLS load; the key is only for the
 * destructor, which is how a client loop's buffer goes when its loop does. */
static __thread thread_buf *thread_buf_mine;

static void thread_buf_free(void *p)
{
	thread_buf *t = p;
	iso_aligned_free(t->buf);
	free(t);
	thread_buf_mine = NULL;
}

static void thread_buf_key_make(void)
{
	ISO_ASSERT(pthread_key_create(&thread_buf_key, thread_buf_free) == 0);
}

uint8_t *cs_thread_buf(size_t bytes, size_t align)
{
	thread_buf *t = thread_buf_mine;
	if (!t) {
		ISO_ASSERT(pthread_once(&thread_buf_once, thread_buf_key_make) == 0);
		t = iso_xcalloc(1, sizeof *t);
		ISO_ASSERT(pthread_setspecific(thread_buf_key, t) == 0);
		thread_buf_mine = t;
	}

	size_t need = ISO_ALIGN_UP(bytes, align);
	if (t->bytes < need || t->align < align) {
		/* Never smaller than what this thread already had: a loop that serves 2 MiB shards
		 * and 4 KiB ones alternately would otherwise reallocate on every other read. */
		size_t size = need > t->bytes ? need : ISO_ALIGN_UP(t->bytes, align);
		iso_aligned_free(t->buf);
		t->buf = iso_aligned_alloc(align, size);
		t->bytes = size;
		t->align = align;
	}
	return t->buf;
}

iso_err cs_iobuf_reserve(cs_device *dev, size_t bytes)
{
	size_t need = ISO_ALIGN_UP(bytes, (size_t)dev->geom.block_size);
	if (dev->iobuf_bytes >= need)
		return ISO_OK;

	uint8_t *buf = iso_aligned_alloc(dev->geom.block_size, need);
	iso_aligned_free(dev->iobuf);
	dev->iobuf = buf;
	dev->iobuf_bytes = need;
	return ISO_OK;
}

/*
 * cs_fail
 *		Fail-stop the device: no write is accepted from now on, reads go on.
 *
 * Idempotent; the first reason is kept. Called with the device lock held by most callers and
 * without it by a few on the open and close paths; it takes only `stat_lock`, in the order
 * stat_fill takes it (`lock`, then `stat_lock`). Besides the device's own bit it sets the one in
 * the figures cs_stat_nowait answers while the lock is busy (#1411): the node takes a failed
 * device DOWN and says DEVICE_FAILED from those figures, and a slow disk's queued client reads
 * hold the lock across each read (17i-6b), so without this a device that fail-stopped while they
 * queued was reported UP for as long as they kept the lock -- the hole #1333 closed for a
 * retirement. Only the bit is set, not a full stat_fill: a caller on the open path may come here
 * before the segment table and the backend stat_fill reads are whole.
 */
void cs_fail(cs_device *dev, iso_err reason, const char *what)
{
	if (dev->failed)
		return; /* keep the first reason: it is the one that explains the rest */

	dev->failed = true;
	dev->fail_reason = reason;
	dev->stats.failed = true;
	pthread_mutex_lock(&dev->stat_lock);
	dev->stat_last.failed = true;
	/* The probe's verdict rides with the fail-stop: a reader that cannot take the device lock
	 * reads stat_last, and a missing disk must not read there as a failed one (28-lc1 item 3). */
	dev->stat_last.failed_absent = dev->stats.failed_absent;
	pthread_mutex_unlock(&dev->stat_lock);
	/* A refused write is what a drive out of spares does, and what a drive pulled from its bus
	 * does first, before anything reads it (P3-06). Which it was is the probe's to say, unless
	 * already said: the probe and cs_dev_still_there (plan 28-rcv2 j) set failed_absent before
	 * they call here, so only a cause not yet judged is left pending.
	 * NOTE: a fail-stop by the read-error rate is judged already. cs_note_read_error read
	 * block 0 afresh at the trip (cs_dev_still_there, its remembered second cleared), and this
	 * device's own superblock answered: that is the media failing, the verdict the probe
	 * would give. Left
	 * pending, a dying drive that then dropped off its bus -- the usual end of one -- was
	 * relabelled missing by the probe's two failed reads and reopened in place when it came
	 * back, served again with its error window reset, and its old handle, which still writes
	 * its defect map's roots, stayed writable beside the new one (AP47 review R7-1). */
	atomic_store_explicit(&dev->verdict_pending,
			      !dev->stats.failed_absent && !dev->failed_by_reads,
			      memory_order_relaxed);

	char uuid[ISO_UUID_STR_LEN];
	LOG_ERR("chunkstore %s: %s failed with %s; the device is now fail-stop and will be "
		"reported DOWN. Reads continue from what is already on it.",
		iso_uuid_format(uuid, &dev->geom.dev_uuid), what, iso_strerr(reason));
}

/* ------------------------------------------------------------------ the host filesystem (#206) */

uint64_t cs_host_reserve(const cs_device *dev)
{
	return dev->geom.segment_blocks * (uint64_t)dev->geom.block_size;
}

uint64_t cs_host_line(const cs_device *dev)
{
	return ISO_MIN(cs_host_reserve(dev), dev->host_grow);
}

/* The room at which a measurement takes a host-full device out again: twice the reserve, one
 * reserve beyond the line so a filesystem sitting on it does not turn the device's answer over at
 * every measurement -- or, when the file has less than a reserve still to allocate, a reserve
 * beyond that. */
static uint64_t host_line_out(const cs_device *dev)
{
	return ISO_MIN(2 * cs_host_reserve(dev), dev->host_grow + cs_host_reserve(dev));
}

/*
 * cs_host_line_out
 *		The room at which a measurement takes a host-full device out again.
 *
 * Twice the reserve, or one reserve past what the file has left to allocate (`host_grow`, as last
 * read by a measurement or a cs_host_room_short probe). The device lock must be held.
 */
uint64_t cs_host_line_out(const cs_device *dev)
{
	return host_line_out(dev);
}

/*
 * cs_host_room_short
 *		Whether the filesystem is still short of the room that ends host-full, probed now.
 *
 * Asked inside a bare free's walk after each segment past the safe ones, and before a collection
 * for the host's sake (#377): `host_full` itself changes only at a measurement, and not within
 * CS_HOST_RETRY_NS of a refused write -- which every such free follows -- so it cannot say when
 * enough has been given back. Answers true (go on, as before #377) when the room cannot be
 * measured, and while no probe or measurement of this episode has seen the room short: then the
 * refusal was one the free space does not show, and freeing shows nothing either. The reading
 * is the room's, as a measurement's (`host_avail`, `host_total`, `host_grow`, `host_written`
 * zeroed): each punch of a free raises both what the filesystem has free and what the file has
 * left to allocate, and the line out is taken from the fresh pair (review F2) -- from a stale
 * `host_grow`, a file with less than a reserve of holes stops a reserve short and stays
 * host-full a round longer. Sets `host_short_seen`, and nothing else. The device lock must be
 * held.
 *
 * NOTE a punch shows in the room at once on a filesystem that overwrites in place (ext4, xfs,
 * tmpfs). A copy-on-write one (btrfs, ZFS) gives punched blocks back only at its transaction's
 * commit, so the probe stays short through the walk and every candidate goes, as before #377:
 * the resurrection #377 closes stays open there, never worse than before.
 *
 * NOTE `host_short_seen` is sticky within an episode: only a measurement that ends host-full
 * clears it, and a refusal while host-full does not open a new episode. So an episode that starts
 * short of room and then meets a refusal the free space does not show (EDQUOT, room another
 * device or an operator gave back meanwhile) frees only the safe prefix and keeps the host's
 * collection off. It heals within one CS_HOST_RETRY_NS: puts are refused while host-full, so
 * no refusal renews the episode, the measurement then ends it, and the next refusal opens a fresh one that frees every
 * candidate. A retry interval is its whole cost (review round 2, G6).
 */
bool cs_host_room_short(cs_device *dev)
{
	uint64_t avail = 0, total = 0, grow = 0;
	if (cs_io_room(dev->io, &avail, &total, &grow) != ISO_OK)
		return true;
	dev->host_avail = avail;
	dev->host_total = total;
	dev->host_grow = grow;
	dev->host_written = 0;
	if (avail < host_line_out(dev)) {
		dev->host_short_seen = true;
		return true;
	}
	return !dev->host_short_seen;
}

static void host_enter(cs_device *dev, const char *what)
{
	dev->host_full = true;
	char uuid[ISO_UUID_STR_LEN], avail[32], line[32], out[32];
	iso_uuid_format(uuid, &dev->geom.dev_uuid);
	iso_fmt_bytes(out, sizeof out, host_line_out(dev));
	if (what)
		LOG_WARN("chunkstore %s: the filesystem holding this device refused a write (%s): it "
			 "is full. New chunks are refused until it has %s free again; reads, deletes "
			 "and collection go on, and nothing already written is lost",
			 uuid, what, out);
	else
		LOG_WARN("chunkstore %s: the filesystem holding this device has %s free, under the "
			 "%s it keeps for deletes and collection. New chunks are refused until it has "
			 "%s; reads, deletes and collection go on",
			 uuid, iso_fmt_bytes(avail, sizeof avail, dev->host_avail),
			 iso_fmt_bytes(line, sizeof line, cs_host_line(dev)), out);
}

/*
 * cs_zone_after_reset
 *		Keep the zone table true after a reset of the zone holding `off`.
 *
 * A reset the drive acknowledged leaves the zone EMPTY; one that failed leaves its pointer
 * unknown, so the zone is re-reported and stays out of the EMPTY pool until a reset succeeds.
 * The re-report's own failure is only logged: the caller is already failing on the reset.
 */
void cs_zone_after_reset(cs_device *dev, uint64_t off, iso_err rc)
{
	if (dev->zones.count == 0)
		return;
	uint64_t zone = cs_zonetab_zone_of(&dev->zones, off);
	if (rc == ISO_OK) {
		cs_zonetab_note_reset(&dev->zones, zone);
		return;
	}
	cs_zone_after_failed_write(dev, off);
}

/*
 * cs_zone_after_failed_write
 *		Re-report the zone holding `off` after a write or reset there failed: the drive may have
 *		taken part of it, and the table must not go on calling the zone EMPTY.
 */
void cs_zone_after_failed_write(cs_device *dev, uint64_t off)
{
	if (dev->zones.count == 0)
		return;
	iso_err rc = cs_zonetab_refresh(&dev->zones, dev->io, cs_zonetab_zone_of(&dev->zones, off));
	if (rc != ISO_OK)
		LOG_DEBUG("chunkstore: re-reporting the zone at byte %llu after a failed write: %s",
			  (unsigned long long)off, iso_strerr(rc));
	else
		cs_zone_write_failed(dev, off);
}

bool cs_host_refused(cs_device *dev, iso_err rc, uint64_t block, uint64_t len, const char *what)
{
	if (rc != ISO_ERR_FULL) {
		/* A write the drive refused: the bytes it covered go on the defect map (plan 28x)
		 * before the caller fail-stops on it -- unless the drive is gone from its path, whose
		 * refusals say nothing of its medium (plan 28-rcv2 j). A root slot's write names no
		 * length; its block is what it covered. */
		if (rc == ISO_ERR_IO && block && cs_dev_still_there(dev))
			cs_defect_note(dev, CS_DEFECT_WRITE_FAILED, cs_geom_block_off(&dev->geom, block),
				       len ? len : dev->geom.block_size, 0);
		return false;
	}
	uint64_t now = iso_now_ns();
	dev->stats.host_nospc++;
	dev->host_refused_ns = now ? now : 1;
	/* What a partial write allocated goes back, and the range reads as zeroes again -- what it
	 * read before the attempt, so even a crash before the next append finds no torn header
	 * there. Only on a file: a block device's discard may be a zone reset, and a preallocated
	 * file keeps its blocks by definition. Best effort, like the collector's: the head has not
	 * moved, so the next append overwrites the range whatever it holds. */
	if (len && dev->on_file && !dev->keep_blocks) {
		iso_err drc = cs_io_discard(dev->io, cs_geom_block_off(&dev->geom, block), len);
		if (drc != ISO_OK && drc != ISO_ERR_UNSUPPORTED)
			LOG_DEBUG("chunkstore: releasing %llu bytes a refused write covered failed: %s",
				  (unsigned long long)len, iso_strerr(drc));
	}
	if (!dev->host_full)
		host_enter(dev, what);
	return true;
}

void cs_host_measure(cs_device *dev, uint64_t now_ns)
{
	uint64_t avail = 0, total = 0, grow = 0;
	bool known = cs_io_room(dev->io, &avail, &total, &grow) == ISO_OK;
	dev->host_written = 0;
	if (known) {
		dev->host_avail = avail;
		dev->host_total = total;
		dev->host_grow = grow;
	}
	if (!dev->host_full) {
		if (known && avail < cs_host_line(dev))
			host_enter(dev, NULL);
		if (dev->host_full)
			dev->host_short_seen = true; /* (under the line is under the line out) */
		return;
	}
	if (known && avail < host_line_out(dev))
		dev->host_short_seen = true;
	/* Out again only at `host_line_out`, so a filesystem sitting on the line does not turn a
	 * device's answer over at every measurement; and not within CS_HOST_RETRY_NS of a refused
	 * write, for a refusal the measurement cannot see. A device whose room cannot be measured at
	 * all -- a thin volume answering ENOSPC -- is tried again on the interval alone. */
	if (known && avail < host_line_out(dev))
		return;
	if (dev->host_refused_ns && now_ns >= dev->host_refused_ns &&
	    now_ns - dev->host_refused_ns < CS_HOST_RETRY_NS)
		return;
	dev->host_full = false;
	dev->host_short_seen = false;
	char uuid[ISO_UUID_STR_LEN], text[32];
	if (known)
		LOG_INFO("chunkstore %s: the filesystem holding this device has %s free again; new "
			 "chunks are taken",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 iso_fmt_bytes(text, sizeof text, avail));
	else
		LOG_INFO("chunkstore %s: no write refused for %llu s; new chunks are taken again",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 (unsigned long long)(CS_HOST_RETRY_NS / 1000000000ull));
}

void cs_note_latency(cs_device *dev, uint64_t started_ns, uint64_t block, uint64_t bytes,
		     const char *what)
{
	if (!dev->slow_io_ns || !started_ns)
		return;
	uint64_t took = iso_now_ns() - started_ns;
	if (took < dev->slow_io_ns)
		return;

	dev->stats.slow_ios++;
	if (took > dev->stats.slow_io_worst_ns)
		dev->stats.slow_io_worst_ns = took;

	/* Which region was slow, so the maintenance thread has somewhere to point a probe. This is
	 * the only thing that turns "the disk was slow" into a place worth testing. */
	if (block)
		cs_note_slow_region(dev, block, took);
	/* And the bytes it was slow on, for the operator and the export (plan 28x). A caller whose
	 * operation failed passes no bytes: its error put the range on the map already, and one
	 * read is one sighting. */
	if (block && bytes)
		cs_defect_note(dev, CS_DEFECT_SLOW, cs_geom_block_off(&dev->geom, block), bytes, took);
	/* Logged rarely, not per operation: a device that is uniformly slow would otherwise fill
	 * the log with the same line. The count is what a reader should watch; the node turns a
	 * rise in it into one event (step 5i). */
	if ((dev->stats.slow_ios & (dev->stats.slow_ios - 1)) == 0) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: %s took %llu ms; that is %llu slow operations so far",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), what,
			 (unsigned long long)(took / 1000000ull),
			 (unsigned long long)dev->stats.slow_ios);
	}
}

/* Whether a read error at [first, first + n) counts toward the fail-stop (plan 28h, W2), and the
 * place remembered when it does. The window has just been rolled if it was due. */
static bool read_error_counts(cs_device *dev, uint64_t first, uint64_t n, bool nominated)
{
	uint64_t seg;
	/* What the ledger cannot explain counts: a range with no place, one the probe table had no
	 * room for, and anything once the retirement list is full and can retire nothing more. */
	if (!n || !nominated || !cs_geom_seg_of_block(&dev->geom, first, &seg) ||
	    dev->n_quarantine >= CS_MAX_QUARANTINE)
		return true;
	/* A known weak spot read again: the drive has said nothing new. */
	if (cs_quarantine_covers_locked(dev, first, n))
		return false;
	for (uint32_t i = 0; i < dev->n_err_places; i++)
		if (dev->err_places[i] == seg)
			return false;
	if (dev->n_err_places < CS_ERROR_PLACES)
		dev->err_places[dev->n_err_places++] = seg;
	return true;
}

void cs_note_read_error(cs_device *dev, iso_err reason, const char *what, uint64_t off,
			uint64_t bytes, uint64_t took_ns)
{
	/* A drive pulled from its bus refuses every read with the EIO a bad sector gives (E1, plan
	 * 28-rcv2 j): before the error becomes a defect extent, a nominated region, a retired zone
	 * or a count toward the fail-stop, the device must still answer as itself. One that does
	 * not is fail-stopped as absent there, and nothing is recorded against its medium. Asked
	 * before the zone question below, so a pulled zoned drive has no zone retired either. */
	if (!cs_dev_still_there(dev))
		return;

	/* A zone the drive took away is one zone, not a failing drive: retired whole, its reads
	 * stop, and this one is no strike against the device (plan 3b-4-z7b). */
	if (cs_zone_read_failed(dev, off))
		return;

	/* Where, before whether it counts: the map is the drive's history and is kept whatever the
	 * fail-stop rule is set to (plan 28x). */
	cs_defect_note(dev, CS_DEFECT_UNREADABLE, off, bytes, took_ns);

	uint64_t bs = dev->geom.block_size;
	uint64_t first = off / bs;
	uint64_t n = bytes ? (off + bytes + bs - 1) / bs - first : 0;

	/* The place first, whether or not it counts: an EIO is evidence the probe should test, and on
	 * cold data -- what only the scrub reads -- nothing else would ever name it (W1). */
	bool nominated = n && cs_note_unreadable_region(dev, first, n);

	if (!dev->read_errors_to_fail)
		return;

	/* A tumbling window: the question is whether errors are arriving faster than a healthy
	 * disk's, and a sliding window would cost a timestamp per error to answer it no better. */
	uint64_t now = iso_now_ns();
	if (dev->read_error_window_ns &&
	    (now < dev->read_error_window_start_ns ||
	     now - dev->read_error_window_start_ns >= dev->read_error_window_ns)) {
		dev->read_error_window_start_ns = now;
		dev->read_errors = 0;
		dev->n_err_places = 0;
	}
	if (!read_error_counts(dev, first, n, nominated))
		return;
	dev->read_errors++;
	if (dev->read_errors >= dev->read_errors_to_fail) {
		/* Asked afresh, not from the second cs_dev_still_there remembers: this fail-stop is
		 * judged a media failure as it is given (cs_fail), so the superblock must answer now.
		 * A drive pulled under load can fail reads in many segments inside the second after
		 * a real bad sector's check answered; that drive is absent, and is fail-stopped so
		 * here, to be reopened when it comes back (AP47 review R7-1). One read of block 0,
		 * at the trip only: a device already fail-stopped is not asked again. */
		if (!dev->failed) {
			dev->sb_seen_ns = 0;
			if (!cs_dev_still_there(dev))
				return;
			dev->failed_by_reads = true;
			/* Saved at the unlock that ends this hold (cs_dev_unlock): the extents that
			 * tripped the fail-stop are the ones a crash right after it must not lose. */
			dev->defects_save_now = true;
		}
		cs_fail(dev, reason, what);
	}
}

/* ------------------------------------------------------------------ the defect map (plan 28x) */

void cs_defect_note(cs_device *dev, cs_defect_reason why, uint64_t off, uint64_t bytes,
		    uint64_t took_ns)
{
	cs_defect_added a = cs_defect_add(&dev->defects, off, bytes, why, iso_realtime_ns(), took_ns);
	/* A hit -- a place already known, read bad again -- changes counters a regular checkpoint
	 * carries soon enough: re-reading a known bad spot must not write the whole checkpoint again
	 * every minute (review of 28x). */
	if (a == CS_DEFECT_IGNORED || a == CS_DEFECT_AGAIN)
		return;
	dev->defects_dirty = true;
	dev->defects_new++;
	if (a != CS_DEFECT_NEW)
		return;
	/* One line per doubling, like the slow count: the node turns the count into events, and a
	 * drive shedding media would otherwise fill the log with the same sentence. */
	if ((dev->defects_new & (dev->defects_new - 1)) == 0) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: %llu bytes at byte %llu were %s; the device's defect map holds "
			 "%u extents (%llu places new or worse since it opened). Worked around: the "
			 "cluster reads such data from parity",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)bytes,
			 (unsigned long long)off, cs_defect_reason_name(why), dev->defects.n,
			 (unsigned long long)dev->defects_new);
	}
}

void cs_defect_save_locked(cs_device *dev, uint64_t now_ns, bool paced)
{
	if (!dev->defects_dirty || dev->read_only || !dev->open_done)
		return;
	if (paced && dev->defects_saved_ns) {
		uint64_t wait = CS_DEFECT_SAVE_NS;
		if (dev->defects_save_took_ns > wait / CS_DEFECT_SAVE_DUTY)
			wait = dev->defects_save_took_ns * CS_DEFECT_SAVE_DUTY;
		if (now_ns - dev->defects_saved_ns < wait)
			return;
	}
	if (dev->failed && !dev->failed_by_reads)
		return;
	/* Paced from the attempt, not the success: a device too full to checkpoint would otherwise
	 * try on every tick. A failure leaves the map dirty for the next attempt or the close. */
	dev->defects_saved_ns = now_ns ? now_ns : 1;
	uint64_t t0 = iso_now_ns();
	iso_err rc = dev->failed ? cs_ckpt_write_after_read_fail(dev) : cs_ckpt_write(dev);
	dev->defects_save_took_ns = iso_now_ns() - t0;
	if (rc == ISO_OK) {
		dev->defects_save_warned = false;
		return;
	}
	/* Once until a save succeeds: the retry is every minute, and the log line is the same. */
	if (dev->defects_save_warned)
		return;
	dev->defects_save_warned = true;
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: could not checkpoint the defect map (%s); its %u extents hold in "
		 "memory and are tried again each minute%s",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), iso_strerr(rc), dev->defects.n,
		 rc == ISO_ERR_FULL ? ": free space on the device (delete data or let the collector run)"
		 : rc == ISO_ERR_TOOBIG ? ": the checkpoint no longer fits one segment"
					: "");
}

void cs_defect_save_failstop(cs_device *dev)
{
	/* Not before the open is done: replay may meet the errors, and the save waits for the first
	 * unlock after it. */
	if (!dev->open_done)
		return;
	dev->defects_save_now = false;
	cs_defect_save_locked(dev, iso_now_ns(), false);
}

void cs_defect_save_due(cs_device *dev, uint64_t now_ns)
{
	cs_dev_lock(dev);
	cs_defect_save_locked(dev, now_ns, true);
	cs_dev_unlock(dev);
}

/* ------------------------------------------------------------------ segments */

/*
 * cs_zone_appending
 *		One more zone is being appended to: count it, and keep the peak.
 *
 * Caller holds dev->lock, or is the open, which nothing else can reach yet. `zones_open` is what
 * the store itself is writing at, the figure that means the same on a real drive and under the
 * wrap (plan 3b-4-z10); the drive may hold more open, the zones the store left behind it.
 */
void cs_zone_appending(cs_device *dev)
{
	dev->zones_open++;
	if (dev->zones_open > dev->stats.zones_open_peak)
		dev->stats.zones_open_peak = dev->zones_open;
}

/*
 * cs_zone_left
 *		The store has stopped appending to one zone.
 *
 * Caller holds dev->lock. Saturates at 0 rather than asserting: this is a gauge, and a count gone
 * wrong must not stop a device that is writing its data correctly.
 */
void cs_zone_left(cs_device *dev)
{
	if (dev->zones_open > 0)
		dev->zones_open--;
}

/*
 * seg_write_header
 *		Write a fresh header for segment `seg_no`, resetting its zone first on a host-managed
 *		device, and leave the segment table alone.
 *
 * Takes the next segment sequence. On success `*out` is the header as written. A failed reset
 * or write fail-stops the device (a host's refusal of the header, #206, does not); either way
 * the segment is still FREE in the table, so nothing is left to undo. Caller holds dev->lock.
 */
static iso_err seg_write_header(cs_device *dev, uint64_t seg_no, cs_seg_type type,
				cs_seg_header *out)
{
	cs_seg_drain_readers(dev, seg_no);
	uint64_t seq = dev->next_seg_seq++;

	cs_seg_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_SEG_MAGIC, 8);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.seg_type = (uint8_t)type;
	hdr.epoch = dev->epoch;
	hdr.seg_no = seg_no;
	hdr.seg_seq = seq;
	hdr.first_wseq = dev->next_wseq;
	hdr.opened_ns = iso_realtime_ns();
	hdr.dev_uuid = dev->geom.dev_uuid;

	/* The retired extents inside this segment, written down where every walk over it will look
	 * (plan section 3). Stamped now and never changed: the header is what replay and the
	 * rebuild scan read to know where the records are, so an extent retired after this moment
	 * cannot take effect here -- it rolls the log instead, and lands in this segment's header
	 * the next time the segment is opened. */
	cs_quarantine_stamp(dev, seg_no, &hdr);
	cs_seg_hdr_seal(&hdr);

	iso_err rc = cs_iobuf_reserve(dev, dev->geom.block_size);
	if (rc != ISO_OK)
		return rc;

	memset(dev->iobuf, 0, dev->geom.block_size);
	memcpy(dev->iobuf, &hdr, sizeof hdr);

	uint64_t first = cs_geom_seg_first_block(&dev->geom, seg_no);

	/* On a host-managed device the zone has to be reset before anything can be written to it:
	 * a sequential zone accepts writes only at its write pointer, and a segment that has been
	 * used before has its pointer somewhere in the middle (plan section 3a).
	 *
	 * This reset is the one correctness relies on. Segments go back to the free pool from
	 * several places -- garbage collection, a checkpoint retiring the one before it, an error
	 * path returning what it had just taken -- and asking at the one place a segment is opened
	 * cannot be forgotten and makes a crash between "released" and "reopened" harmless. It is
	 * also the one reset that may meet a zone nobody looked at, so the gate looks first: a zone
	 * that may hold records answers ISO_ERR_BUSY, marked held, and the caller asks the allocator
	 * for another (plan 3b-4-z5). */
	if (dev->io->zoned == CS_ZONED_HOST_MANAGED) {
		rc = cs_zone_reset(dev, seg_no, CS_ZRESET_OPEN);
		if (rc != ISO_OK)
			return rc;
	}

	rc = cs_io_write(dev->io, dev->iobuf, dev->geom.block_size,
			 cs_geom_block_off(&dev->geom, first));
	if (rc != ISO_OK) {
		/* The segment is still FREE in the table (it is marked below), so a refused header
		 * leaves nothing to undo -- but its zone may have taken part of it, and must not be
		 * offered as EMPTY again on the table's word. */
		cs_zone_after_failed_write(dev, cs_geom_block_off(&dev->geom, first));
		if (!(dev->segtab.seg[seg_no].flags & CS_SEG_F_ZONE_BAD) &&
		    !cs_host_refused(dev, rc, first, dev->geom.block_size, "a segment header"))
			cs_fail(dev, rc, "writing a segment header");
		return rc;
	}
	*out = hdr;
	return ISO_OK;
}

/*
 * seg_mark_open
 *		Record in the table and at the head a segment whose header `hdr` is on the device.
 *
 * `count` says whether the segment's zone is new to `zones_open`: false for the segment opened
 * ahead, which cs_open_ahead counted when it wrote the header, so the roll that takes it does not
 * count one zone twice.
 */
static void seg_mark_open(cs_device *dev, uint64_t seg_no, const cs_seg_header *hdr, bool count)
{
	cs_segtab_set_type(&dev->segtab, seg_no, (cs_seg_type)hdr->seg_type, hdr->seg_seq);
	cs_segtab_set_used(&dev->segtab, seg_no, 1); /* the header block */
	if (count)
		cs_zone_appending(dev);

	/* The append path consults these on every record, so they are kept beside the head rather
	 * than rebuilt each time -- and they are read back from the header that was written, so
	 * what the writer steps over is exactly what a reader will. */
	if (hdr->seg_type == CS_SEG_DATA)
		cs_holes_from_header(&dev->head_holes, hdr, &dev->geom, seg_no);
}

/*
 * cs_drop_ahead
 *		Forget the segment opened ahead of need. Its header stays on the device, an orphan
 *		nothing names, until the segment's next open resets its zone or overwrites the block.
 *		The store will not append to it, so it leaves `zones_open`. Caller holds dev->lock.
 */
void cs_drop_ahead(cs_device *dev)
{
	if (dev->ahead_valid) {
		dev->stats.ahead_drops++;
		cs_zone_left(dev);
	}
	dev->ahead_valid = false;
	dev->segtab.has_ahead = false;
}

/*
 * cs_open_segment
 *		Open segment `seg_no` as a segment of `type`: write its header, then mark it.
 *
 * Caller holds dev->lock. ISO_ERR_RANGE for a segment the geometry does not have; otherwise as
 * seg_write_header. On success the segment is `type` in the table with its header block used,
 * a data segment's holes are the head's, and `*seg_seq_out` (if given) is its sequence.
 *
 * The segment's zone counts as open from here (cs_zone_appending, `zones_open`), and each caller
 * says when it stops: the head's when the roll past it lands, a checkpoint's when its payload is
 * down. The one other place a zone starts to count is cs_open_ahead, whose segment the roll then
 * takes without counting it again (seg_mark_open). On an error nothing is counted and the segment
 * is left FREE.
 */
iso_err cs_open_segment(cs_device *dev, uint64_t seg_no, cs_seg_type type, uint64_t *seg_seq_out)
{
	if (!cs_geom_seg_ok(&dev->geom, seg_no))
		return ISO_ERR_RANGE;

	/* The one place a segment's header is rewritten, so the one place an ahead segment can stop
	 * being what its header says: whoever opens it now -- a checkpoint that took the last free
	 * segment, a test's roll -- takes it, and the next roll opens another. */
	if (dev->ahead_valid && dev->ahead_seg == seg_no)
		cs_drop_ahead(dev);

	cs_seg_header hdr;
	iso_err rc = seg_write_header(dev, seg_no, type, &hdr);
	if (rc != ISO_OK)
		return rc;
	seg_mark_open(dev, seg_no, &hdr, true);
	if (seg_seq_out)
		*seg_seq_out = hdr.seg_seq;
	return ISO_OK;
}

/*
 * cs_open_ahead
 *		Open the log's next segment ahead of need: write its header and hold it, still FREE,
 *		for the next roll (plan 3b z0).
 *
 * A roll must not write the SEGCLOSE naming a successor before that successor's header is on
 * the platter (#398). Opened here, the header is covered by whichever counted flush begins next
 * -- normally the group commit's, which holds no device lock -- so the roll that uses it writes
 * its close at once instead of flushing with every put, read and collector hold of the device
 * waiting. Called after every roll and by cs_sync before its flush; does nothing when one is
 * already open, when the device cannot write, with no free segment at all, or on a device with a
 * zone table when no EMPTY zone is left (below). The last free segment, the collector's reserve
 * (#317), is opened ahead too: the collector is the one roll that may take it, from inside a hold
 * of the device, where a flush is the stall this is here to avoid (the tier-2 collector pair held
 * 207 ms when it was left out). Holding it keeps nothing from anyone -- it still counts as
 * allocatable, and the allocator hands it out when it is the last one, dropping the ahead
 * (cs_open_segment). A failed header write fail-stops the device as any open's does; a refused one
 * (#206) leaves none open. Caller holds dev->lock.
 *
 * NOTE: a zone that is not EMPTY is never opened ahead (#1257). Opening one resets it, it may
 * hold the only copy of records (#398), and nothing needs it yet: an EMPTY zone may appear before
 * the next roll, which then spares it. The cost is that roll's flush, under `lock` and so inside a
 * collector's hold if the collector is rolling: the stall above, paid only on a drive whose
 * every FREE zone is not EMPTY. A collection and a retiring checkpoint reset what they release, so
 * such zones are the few a power cut or an error path left, not the free pool.
 */
void cs_open_ahead(cs_device *dev)
{
	if (dev->ahead_valid || dev->failed || dev->read_only || dev->epoch_pending ||
	    !cs_geom_seg_ok(&dev->geom, dev->head_seg) ||
	    dev->segtab.seg[dev->head_seg].seg_type != CS_SEG_DATA ||
	    cs_segtab_allocatable(&dev->segtab) == 0)
		return;
	uint64_t seg;
	if (!cs_segtab_alloc_ahead(&dev->segtab, &seg))
		return;
	/* NOTE: the zone table is not told the header moved this zone's pointer (plan 3b-4-z7a).
	 * Held, the segment stays out of the allocator's first EMPTY pass by `take_ahead` alone and
	 * is found by its second, before any zone that is not EMPTY; dropped, its zone may be taken
	 * first as EMPTY. Neither costs anything: seg_write_header resets the zone of every segment
	 * it opens, and the orphan header there is named by nothing. */
	if (seg_write_header(dev, seg, CS_SEG_DATA, &dev->ahead_hdr) != ISO_OK)
		return;
	/* Its zone is open on the drive from this header on, though nothing is appended to it
	 * until the roll takes it (plan 3b-4-z10): counted now, so a checkpoint's payload segment
	 * written meanwhile is the third zone in the peak, as a drive's own count would say. */
	cs_zone_appending(dev);
	dev->ahead_valid = true;
	dev->ahead_seg = seg;
	dev->ahead_gen = dev->flush_gen;
	dev->segtab.has_ahead = true;
	dev->segtab.ahead = seg;
}

/*
 * ahead_still_good
 *		Whether the ahead segment can still take the head as its header stands: FREE, not
 *		retired whole, and stamped with the holes the quarantine would stamp now. An extent
 *		retired in it since leaves it to a fresh open, as it leaves the head to a roll.
 */
static bool ahead_still_good(cs_device *dev)
{
	const cs_segtab_slot *s = &dev->segtab.seg[dev->ahead_seg];
	if (s->seg_type != CS_SEG_FREE || (s->flags & CS_SEG_F_QUARANTINED))
		return false;
	cs_seg_header now;
	memset(&now, 0, sizeof now);
	cs_quarantine_stamp(dev, dev->ahead_seg, &now);
	return now.extent_blocks == dev->ahead_hdr.extent_blocks &&
	       now.n_holes == dev->ahead_hdr.n_holes &&
	       memcmp(now.holes, dev->ahead_hdr.holes, sizeof now.holes) == 0;
}

/*
 * head_zone_gave_up
 *		A write at `block` of the log's head failed: re-report the zone, and say whether the
 *		drive has given it up, which explains the failure.
 *
 * True leaves the zone retired (cs_zonebad.c) and the device up: the caller's write fails alone,
 * and the next cs_log_append moves the head out. False is any other failure, which is the caller's
 * as it always was. Caller holds dev->lock.
 */
static bool head_zone_gave_up(cs_device *dev, uint64_t block)
{
	cs_zone_after_failed_write(dev, cs_geom_block_off(&dev->geom, block));
	return (dev->segtab.seg[dev->head_seg].flags & CS_SEG_F_ZONE_BAD) != 0;
}

/* Reach a record over a retired extent, by writing a padding record whose payload spans it.
 *
 * Only the header block is written. The payload is never read by anything -- replay steps over it
 * by length and the scan does the same -- so writing it would mean writing across the very media
 * this is here to avoid. The header itself lands at `at`, which the caller has already stepped out
 * of any hole, so it is on media nothing has complained about.
 *
 * This is the half of the walk that cannot be derived. A pointer inside a hole is stepped over by
 * writer and reader alike from the same list; a record that *straddles* one has to be announced,
 * because a reader does not know how long the next record was going to be until it reads a header
 * that would not be there. */
static iso_err write_pad(cs_device *dev, uint64_t at, uint64_t blocks)
{
	if (blocks < 1)
		return ISO_ERR_INVAL;

	cs_rec_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.rec_type = CS_REC_NOP;
	hdr.codec = ISO_COMPRESS_NONE;
	hdr.payload_len = (uint32_t)(blocks * dev->geom.block_size - CS_REC_HDR_SIZE);
	hdr.uncompressed_len = hdr.payload_len;
	hdr.wseq = dev->next_wseq;
	hdr.seg_seq = dev->head_seg_seq;
	hdr.epoch = dev->epoch;
	hdr.written_ns = cs_clock_ns();
	cs_rec_hdr_seal(&hdr);

	iso_err rc = cs_iobuf_reserve(dev, dev->geom.block_size);
	if (rc != ISO_OK)
		return rc;
	memset(dev->iobuf, 0, dev->geom.block_size);
	memcpy(dev->iobuf, &hdr, sizeof hdr);

	rc = cs_io_write(dev->io, dev->iobuf, dev->geom.block_size,
			 cs_geom_block_off(&dev->geom, at));
	if (rc != ISO_OK) {
		if (!head_zone_gave_up(dev, at) &&
		    !cs_host_refused(dev, rc, at, dev->geom.block_size, "a padding record"))
			cs_fail(dev, rc, "writing a padding record over a retired extent");
		return rc;
	}

	dev->next_wseq++;
	return ISO_OK;
}

static iso_err open_head(cs_device *dev, bool at_open)
{
	if (cs_geom_seg_ok(&dev->geom, dev->head_seg) &&
	    dev->segtab.seg[dev->head_seg].seg_type == CS_SEG_DATA)
		return ISO_OK;
	/* The last free segment is the collector's, and the open's (review of 28i, L2): a delete's
	 * tombstone, the first write of a device that opened without a head, a checkpoint, would
	 * take it and give nothing back, as a roll there would (cs_roll_segment). Refused, a delete
	 * is kept; the collector opens the head when it copies into it. */
	uint64_t head, seq = 0;
	iso_err rc;
	/* At open a clean segment if there is one: a segment whose header the rebuild's scan could
	 * not read is free and weak (scan_refused_seg_header), and is the last place to write first.
	 * A later roll takes it in its turn, the reconcile having been asked for by then. Each round
	 * the gate holds a zone (ISO_ERR_BUSY) takes one off the count, so the rule above is asked
	 * again and the loop ends. */
	do {
		if (!at_open && !dev->collecting && cs_segtab_allocatable(&dev->segtab) <= 1)
			return ISO_ERR_FULL;
		if (!(at_open ? cs_segtab_alloc_clean(&dev->segtab, &head)
			      : cs_segtab_alloc(&dev->segtab, &head)))
			return ISO_ERR_FULL;
		rc = cs_open_segment(dev, head, CS_SEG_DATA, &seq);
	} while (rc == ISO_ERR_BUSY);
	if (rc != ISO_OK)
		return rc;
	dev->head_seg = head;
	dev->head_seg_seq = seq;
	dev->head_next_block = cs_geom_seg_first_block(&dev->geom, head) + 1;
	return ISO_OK;
}

iso_err cs_open_head(cs_device *dev)
{
	return open_head(dev, false);
}

iso_err cs_open_head_at_open(cs_device *dev)
{
	return open_head(dev, true);
}

iso_err cs_epoch_ready(cs_device *dev)
{
	if (!dev->epoch_pending)
		return ISO_OK;
	iso_err rc;
	if (dev->have_root_loaded) {
		rc = cs_ckpt_write_epoch(dev);
	} else {
		/* After a full scan there is no root to copy, and the head is a fresh segment whose
		 * header carries the epoch. Flushed before any record goes after it: a crash before
		 * the first sync could otherwise lose the header and land records behind it, and the
		 * next scan would take this epoch and this incarnation again, for this segment. */
		rc = cs_open_head(dev);
		if (rc == ISO_OK) {
			rc = cs_io_flush(dev->io);
			if (rc != ISO_OK)
				cs_fail(dev, rc, "flushing the log head's header, which carries the "
						 "open's record epoch");
		}
	}
	if (rc == ISO_OK)
		dev->epoch_pending = false;
	return rc;
}

/*
 * cs_test_cut_at_parse
 *		Read an ISO_TEST_ZONED_CUT_AT value: "roll" or "mid-record".
 *
 * NULL and "" are CS_TEST_CUT_NONE. Anything else is false with *out left NONE. Built in every
 * build so the unit suite checks it wherever it runs; only a debug build reads the variable.
 */
bool cs_test_cut_at_parse(const char *s, cs_test_cut_at *out)
{
	*out = CS_TEST_CUT_NONE;
	if (!s || !*s)
		return true;
	if (strcmp(s, "roll") == 0)
		*out = CS_TEST_CUT_ROLL;
	else if (strcmp(s, "mid-record") == 0)
		*out = CS_TEST_CUT_MID_RECORD;
	else
		return false;
	return true;
}

/*
 * cs_test_cut_at_env
 *		Where this process kills itself, from ISO_TEST_ZONED_CUT_AT (debug builds only).
 *
 * Sets `*out` to CS_TEST_CUT_NONE in a release build whatever the environment holds. A value it
 * cannot read is ISO_ERR_INVAL, with `err` naming the variable and the values it takes, and the
 * caller refuses the open: ignored, the node would run without the kill and a scenario that
 * relies on it could pass for the wrong reason (review of z2, minor 4), the same rule the seam's
 * own parser follows.
 */
iso_err cs_test_cut_at_env(cs_test_cut_at *out, char *err, size_t errsize)
{
	*out = CS_TEST_CUT_NONE;
#ifdef ISO_DEBUG
	const char *v = getenv(ISO_TEST_ZONED_CUT_AT_ENV);
	if (!cs_test_cut_at_parse(v, out)) {
		*out = CS_TEST_CUT_NONE;
		if (err && errsize)
			snprintf(err, errsize,
				 "%s=\"%s\" is not a place to kill this node at; set it to `roll` or "
				 "`mid-record`, or unset it", ISO_TEST_ZONED_CUT_AT_ENV, v);
		return ISO_ERR_INVAL;
	}
#else
	(void)err;
	(void)errsize;
#endif
	return ISO_OK;
}

/*
 * test_cut_here
 *		Kill the process if ISO_TEST_ZONED_CUT_AT names this point (debug builds only).
 *
 * Logs, before the kill, the device and the two byte offsets a cut needs: the end of what the
 * scenario means to keep and the start of what it means to lose. At a roll they are the end of
 * the SEGCLOSE and the successor's header; mid-record, the record's start and its end, so a
 * cut that keeps a pointer strictly between them tears it. SIGKILL, not exit: nothing may
 * flush on the way out, or the wrap's `flushed` pointers move and the cut has nothing to choose
 * from. The log line is a write(2) of its own, so it is out before the signal.
 */
static void test_cut_here(cs_device *dev, cs_test_cut_at at, uint64_t keep_end, uint64_t lose_from)
{
#ifdef ISO_DEBUG
	if (dev->test_cut_at != at)
		return;
	char uuid[ISO_UUID_STR_LEN];
	LOG_ERR("%s=%s: killing this node on chunkstore %s: keep_end=%" PRIu64 " lose_from=%" PRIu64
		" (byte offsets on the device)",
		ISO_TEST_ZONED_CUT_AT_ENV, at == CS_TEST_CUT_ROLL ? "roll" : "mid-record",
		iso_uuid_format(uuid, &dev->geom.dev_uuid), keep_end, lose_from);
	raise(SIGKILL);
#else
	(void)dev;
	(void)at;
	(void)keep_end;
	(void)lose_from;
#endif
}

/* Move the head to a fresh segment, leaving a SEGCLOSE behind so replay can follow the chain.
 * Declared in cs_internal.h: the quarantine calls it to get the head off a region it is retiring. */
static iso_err roll_into(cs_device *dev, uint64_t need_blocks, uint64_t next_seg);

/*
 * roll_give_back
 *		Undo a roll that opened its successor and could not chain the old head to it.
 *
 * Nothing names `next_seg`: the old segment's SEGCLOSE has not landed. The segment goes back to
 * FREE and the head takes back its own retired extents, which opening a data segment replaced.
 * The successor's header stays on the device until the next open of that segment overwrites it
 * (on a host-managed device, after resetting the zone); on a file it is released first, as any
 * refused write's range is. The store stops appending to it (cs_zone_left): it was counted
 * when it was opened, ahead or here. Caller holds dev->lock.
 */
static void roll_give_back(cs_device *dev, uint64_t next_seg, const cs_holes *old_holes)
{
	uint64_t nfirst = cs_geom_seg_first_block(&dev->geom, next_seg);
	cs_segtab_free_seg(&dev->segtab, next_seg);
	cs_seg_drain_readers(dev, next_seg);
	cs_zone_left(dev);
	dev->head_holes = *old_holes;
	if (dev->on_file && !dev->keep_blocks)
		(void)cs_io_discard(dev->io, cs_geom_block_off(&dev->geom, nfirst),
				    dev->geom.block_size);
}

/*
 * cs_roll_segment
 *		Move the head to a fresh segment, leaving a SEGCLOSE behind so replay can follow the
 *		chain.
 *
 * The order, which is what lets a crash at any step leave a log replay can walk:
 *   1. have the successor's header written: normally it already is, by cs_open_ahead after the
 *      previous roll or in cs_sync; otherwise open one now (reset its zone on a host-managed
 *      device, write its header);
 *   2. have that header on the platter before anything names it (#398, plan 3b z0): an ahead
 *      segment is covered once a counted flush that began after its header was written has
 *      answered OK (`flush_ok_gen > ahead_gen`), as the group commit's normally has; only an
 *      uncovered or a freshly opened one is flushed here, with dev->lock held;
 *   3. write the old segment's SEGCLOSE naming the successor;
 *   4. move the head, and open the next segment ahead (cs_open_ahead).
 * Nothing is flushed after 3: the close is made durable by the next flush, as every record is.
 * An ahead segment that no longer matches its header (an extent retired since) is dropped and a
 * fresh one taken.
 *
 * Caller holds dev->lock. Declared in cs_internal.h: the quarantine calls it to get the head off
 * a region it is retiring. `need_blocks` is the record the caller wants room for.
 *
 * Returns ISO_OK with the head at the successor's first block after its header. ISO_ERR_FULL
 * when only the collector's segment is left, or none, and ISO_ERR_TOOBIG when the record could
 * not fit a whole segment beside its own SEGCLOSE, both with nothing changed. A failed header
 * write or a failed flush at 2 fail-stops the device (a host's refusal of the header, #206, does
 * not); a failed or refused SEGCLOSE gives the successor back. On every error the old head stays
 * the head and nothing in the log names the successor.
 */
iso_err cs_roll_segment(cs_device *dev, uint64_t need_blocks)
{
	/* A segment-close is a record of this open's: its epoch durable first (17i-6b-iii). */
	iso_err erc = cs_epoch_ready(dev);
	if (erc != ISO_OK)
		return erc;

	/* The last free segment is the collector's (#317, plan 28i): what it copies there it frees
	 * the victim for, where a tombstone, a padding record or the quarantine moving the head
	 * gives nothing back -- and a crash with nothing free leaves the next open no head unless it
	 * can free one. A delete refused here is kept, as one refused for room is (#206); a put
	 * never gets here, held to the reserve before it is written. The allocator's own count,
	 * even with a collection midway (plan 28m): the segment its copies took is shared with
	 * every writer since, and the copies still to come may need this one. */
	uint64_t next_seg;
	iso_err rc;
	/* A zone the gate holds (ISO_ERR_BUSY) is off the count, so the rule is asked again. The
	 * ahead segment never answers BUSY: its header is written, its zone through the gate when
	 * cs_open_ahead opened it, so only a segment the allocator hands out here can be held. */
	do {
		if (!dev->collecting && cs_segtab_allocatable(&dev->segtab) <= 1)
			return ISO_ERR_FULL;
		if (dev->ahead_valid && ahead_still_good(dev))
			next_seg = dev->ahead_seg;
		else {
			cs_drop_ahead(dev);
			if (!cs_segtab_alloc(&dev->segtab, &next_seg))
				return ISO_ERR_FULL;
		}
		rc = roll_into(dev, need_blocks, next_seg);
	} while (rc == ISO_ERR_BUSY);
	return rc;
}

/*
 * cs_roll_segment_to
 *		Move the head of the log into segment `seg_no`, as cs_roll_segment would had the
 *		allocator chosen it.
 *
 * NOTE: a seam for tests, which need the head at a given place on the device without filling
 * everything before it -- past 16 TiB, for #422 -- and nothing else calls it. The segment must be
 * FREE and not retired whole; ISO_ERR_INVAL otherwise, with nothing changed. The device lock must
 * be held, and the device must have a head.
 */
iso_err cs_roll_segment_to(cs_device *dev, uint64_t seg_no)
{
	iso_err erc = cs_epoch_ready(dev);
	if (erc != ISO_OK)
		return erc;
	if (!cs_geom_seg_ok(&dev->geom, seg_no) || seg_no == dev->head_seg ||
	    dev->segtab.seg[seg_no].seg_type != CS_SEG_FREE ||
	    (dev->segtab.seg[seg_no].flags & CS_SEG_F_QUARANTINED))
		return ISO_ERR_INVAL;
	return roll_into(dev, 1, seg_no);
}

/*
 * cs_head_past_block
 *		Move the head of the log into the first FREE segment whose first block is at or past
 *		`line`, so the next records land past it.
 *
 * NOTE: a seam for tests, as cs_roll_segment_to is: isod's ISO_TEST_CS_HEAD_PAST_BLOCK (debug
 * builds only) calls it at start, so a tier-2 scenario writes chunks past block 2^32 of a 20 TB
 * device without filling 16 TiB first (plan #422-b, review R2). The allocator's own choices are
 * untouched: once that segment fills, the head goes where it would have. Takes and drops the
 * device lock. Returns ISO_OK with *seg_no and *first_blk set; ISO_ERR_NOTFOUND, with nothing
 * changed, when no segment past the line is FREE (a device too small to reach it, or one whose
 * segments past it are all in use); or cs_roll_segment_to's error.
 */
iso_err cs_head_past_block(cs_device *dev, uint64_t line, uint64_t *seg_no, uint64_t *first_blk)
{
	iso_err rc = ISO_ERR_NOTFOUND;
	cs_dev_lock(dev);
	for (uint64_t s = 0; s < dev->geom.segment_count; s++) {
		uint64_t first = cs_geom_seg_first_block(&dev->geom, s);
		if (first < line || s == dev->head_seg ||
		    dev->segtab.seg[s].seg_type != CS_SEG_FREE ||
		    (dev->segtab.seg[s].flags & CS_SEG_F_QUARANTINED))
			continue;
		rc = cs_roll_segment_to(dev, s);
		if (rc == ISO_OK) {
			*seg_no = s;
			*first_blk = first;
		}
		break;
	}
	cs_dev_unlock(dev);
	return rc;
}

/* The roll itself, into `next_seg`, which the caller has chosen and found FREE. */
static iso_err roll_into(cs_device *dev, uint64_t need_blocks, uint64_t next_seg)
{
	/* The new segment must hold the record *and* its own eventual SEGCLOSE, or rolling into it
	 * achieves nothing. */
	if (need_blocks + 1 + CS_SEGCLOSE_RESERVE_BLOCKS > dev->geom.segment_blocks)
		return ISO_ERR_TOOBIG;

	uint64_t old_seg = dev->head_seg;
	uint64_t old_used = dev->head_next_block - cs_geom_seg_first_block(&dev->geom, old_seg);

	/* Open the new segment first: if that fails, the old head is still intact and usable. The
	 * head's retired extents are kept aside, because opening a data segment replaces them with
	 * the new segment's, and the head has not moved until the close below has landed. */
	cs_holes old_holes = dev->head_holes;
	uint64_t new_seq = 0;
	iso_err rc = ISO_OK;
	bool covered = false;
	if (dev->ahead_valid && dev->ahead_seg == next_seg && ahead_still_good(dev)) {
		/* Opened ahead of need: its header is on the device already, and on the platter once
		 * a counted flush that began after it was written has answered OK. */
		covered = dev->flush_ok_gen > dev->ahead_gen;
		new_seq = dev->ahead_hdr.seg_seq;
		seg_mark_open(dev, next_seg, &dev->ahead_hdr, false);
		dev->ahead_valid = false; /* used, not dropped: no ahead_drops, still counted */
		dev->segtab.has_ahead = false;
		dev->stats.rolls_ahead++;
		if (!covered)
			dev->stats.roll_flushes_uncovered++;
	} else {
		rc = cs_open_segment(dev, next_seg, CS_SEG_DATA, &new_seq);
		if (rc != ISO_OK)
			return rc;
	}

	/* The successor's header goes to the platter before the close that names it is written
	 * (#398). A drive's volatile cache destages in any order, and a host-managed drive keeps of
	 * each zone a prefix of its own writes, so a power cut used to be able to keep the close and
	 * lose the header: replay then followed the close to a zone with nothing in it, put the head
	 * at the close's block, below the old zone's write pointer, and the first append of every
	 * later open was refused. After this flush the close cannot land without the header. A cut
	 * between the two leaves the successor an orphan holding its header alone, which nothing
	 * names; the next open of that segment resets its zone (or overwrites the block) as it opens
	 * any free segment.
	 *
	 * Taken on every device, so the roll has one order, but only when no flush has covered the
	 * header yet: the segment is normally opened ahead of need (cs_open_ahead) and the group
	 * commit's flush, which holds no device lock, puts its header down long before this roll.
	 * The flush here is under the device lock, so every put, read and collector hold of the
	 * device waits it out -- 200 ms of hold in the collector's tier-2 pair (plan 3b z0). It is
	 * left to a roll that comes before any flush since the last one, or one whose ahead segment
	 * was taken. A failed flush fail-stops the device, as every failed flush does, and the roll
	 * is undone as a refused close's is.
	 *
	 * NOTE: this is enough only on a drive that honours a flush. One that acknowledges it and
	 * keeps nothing can still lose the header, and a torn record at the end of the head leaves
	 * the head below the pointer the same way; reconciling the head with the write pointer at
	 * open (plan 3b z6a) is what covers both.
	 *
	 * XXX So is one case of the overlap rule (cs_flush_end). This flush is made under `lock`
	 * and cannot wait, as cs_sync does, for a collector flush in flight beside it: should that
	 * one have failed, the drive may have dropped the header and this flush still answer OK.
	 * The close is then written over a header the platter may not hold -- but the collector
	 * fail-stops the device when it retakes `lock`, and cs_sync waits for that before it
	 * acknowledges anything, so no put written past this close is ever acknowledged. What the
	 * platter keeps of a drive that dropped its cache is z6a's reconcile to make whole (plan
	 * 3b-4-z0d). A covered roll is not exposed: `flush_ok_gen` is raised only once no flush
	 * beside the one that proved the header failed. */
	if (!covered) {
		dev->stats.roll_flushes++;
		uint64_t gen = cs_flush_begin(dev);
		rc = cs_io_flush(dev->io);
		cs_flush_end(dev, gen, rc);
	}
	if (rc != ISO_OK) {
		cs_fail(dev, rc, "flushing a new log segment's header before closing the segment "
				 "it follows");
		roll_give_back(dev, next_seg, &old_holes);
		return rc;
	}

	/* Then close the old one, naming its successor. A SEGCLOSE that never lands leaves replay
	 * to stop at the end of the old segment, which loses only records written after this
	 * point -- none, because the head has not moved yet. */
	uint64_t seg_end = cs_geom_seg_end_block(&dev->geom, old_seg);
	if (dev->head_next_block < seg_end) {
		cs_segclose_payload close = { .next_seg_no = next_seg, .next_seg_seq = new_seq };

		cs_rec_header hdr;
		memset(&hdr, 0, sizeof hdr);
		cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
		hdr.hdr_version = CS_FORMAT_VERSION;
		hdr.rec_type = CS_REC_SEGCLOSE;
		hdr.payload_len = sizeof close;
		hdr.uncompressed_len = sizeof close;
		hdr.codec = ISO_COMPRESS_NONE;
		/* Taken only once the record is on the device, as the append takes its own: a close
		 * that never landed must not leave a gap, or replay would stop at it and lose every
		 * record written after (#206 -- a refused write used to fail-stop the device first,
		 * which hid it). */
		hdr.wseq = dev->next_wseq;
		hdr.seg_seq = dev->head_seg_seq;
		hdr.epoch = dev->epoch;
		hdr.written_ns = cs_clock_ns();
		cs_rec_hdr_seal(&hdr);

		size_t total = CS_REC_HDR_SIZE + sizeof close;
		size_t padded = ISO_ALIGN_UP(total, (size_t)dev->geom.block_size);
		rc = cs_iobuf_reserve(dev, padded);
		if (rc == ISO_OK) {
			memset(dev->iobuf, 0, padded);
			memcpy(dev->iobuf, &hdr, sizeof hdr);
			memcpy(dev->iobuf + CS_REC_HDR_SIZE, &close, sizeof close);
			rc = cs_io_write(dev->io, dev->iobuf, padded,
					 cs_geom_block_off(&dev->geom, dev->head_next_block));
			if (rc != ISO_OK && !head_zone_gave_up(dev, dev->head_next_block) &&
			    !cs_host_refused(dev, rc, dev->head_next_block, padded,
					     "a segment-close record"))
				cs_fail(dev, rc, "writing a segment-close record");
		}
		if (rc != ISO_OK) {
			roll_give_back(dev, next_seg, &old_holes);
			return rc;
		}
		dev->next_wseq++;
		old_used += padded / dev->geom.block_size;
		/* The close has landed, unflushed, and the successor's header is flushed by now
		 * (the flush above, or the group commit's before it). A cut here on a drive that
		 * honours a flush can lose only the close, which leaves the header an orphan. The
		 * #398 shape, the close kept and the header lost, takes a drive whose flushes lie,
		 * so the scenario that cuts it runs the node on one (ISO_TEST_ZONED_FLUSHES_LIE,
		 * #1304). The offsets logged are the end of the close and the start of the header,
		 * as the seam promises; what a cut may lose of them is the wrap's `flushed`
		 * pointers' to say. */
		uint64_t close_at = cs_geom_block_off(&dev->geom, dev->head_next_block);
		test_cut_here(dev, CS_TEST_CUT_ROLL, close_at + padded,
			      cs_geom_block_off(&dev->geom,
						cs_geom_seg_first_block(&dev->geom, next_seg)));
	}

	cs_segtab_set_used(&dev->segtab, old_seg, (uint32_t)old_used);
	cs_zone_left(dev); /* the old head's: its close is down, or it was full */

	dev->head_seg = next_seg;
	dev->head_seg_seq = new_seq;
	dev->head_next_block = cs_geom_seg_first_block(&dev->geom, next_seg) + 1;
	if (dev->gc.active)
		dev->gc.taken++; /* by anyone: the copies go on in it (plan 28m) */
	/* And the one after it, so the next roll finds its header flushed by then. */
	cs_open_ahead(dev);
	return ISO_OK;
}

/*
 * head_leave_bad_zone
 *		Move the head out of a zone the drive gave up on, running; or pay the root an earlier
 *		call owes (`head_root_owed`).
 *
 * A roll cannot do this. Its SEGCLOSE is what leads a walk to the next segment, and it would have
 * to land in the zone that takes no write. A bridge cannot either: it is followed only from the
 * exact block a walk ends at, and a later walk ends wherever the drive lets it, at the close before
 * the zone when the zone is OFFLINE and the head's segment is not the root's, or at the last record
 * a power cut kept of what no flush covered. So the move is a fresh segment and a full checkpoint,
 * whose root starts replay in that segment and needs nothing of the bad zone, and no record lands
 * past the fresh header until the root is down: nothing else leads to it, so a record there would be
 * acknowledged and then lost by the first crash. A cut before the root leaves an orphan header
 * and the log as it was, and the next open does what it does with a bad head
 * (cs_reconcile_head). The checkpoint's own flush covers what the old zone took and no sync had.
 *
 * The fresh zone comes from the ordinary allocator, as a roll's does: on a running device a FREE
 * zone is the log's to reset, which the open cannot say of one (the reason cs_reconcile.c takes
 * only EMPTY ones).
 *
 * Returns ISO_OK with the head moved and rooted. ISO_ERR_BUSY only while the collector's
 * checkpoint is in flight, with nothing done: its land must come first, and waiting for it here
 * would give up dev->lock under a caller that holds its own view of the index; the record is
 * refused and the next one tries again. A zone the reset gate holds never makes this BUSY: the
 * next segment is taken instead. The error of a checkpoint that failed, with the root still owed and
 * the next write paying it. With no room for the checkpoint the device is fail-stopped, reads
 * served: no write of any kind can go down, so nothing could ever free the room.
 *
 * Caller holds dev->lock, which is never given up; the caller's record has not been touched and
 * dev->iobuf has not been filled for it.
 */
static iso_err head_leave_bad_zone(cs_device *dev)
{
	if (dev->ckpt_inflight)
		return ISO_ERR_BUSY;
	if (!dev->head_root_owed) {
		uint64_t from = dev->head_seg, next, seq = 0;
		iso_err rc;
		/*
		 * A zone the reset gate holds (ISO_ERR_BUSY, plan 3b-4-z5) is marked held and off the
		 * count before the open returns, so the room is asked again and the loop ends, as
		 * open_head's and the roll's do. Returned instead, each refused put would hold one more
		 * zone and the head would stay in the bad one (#1482).
		 *
		 * XXX: with only held zones left this fail-stops the device, where the scrub's release
		 * could later give the room back; open_head answers ISO_ERR_FULL there instead (#1522,
		 * KNOWN FAILING cs_zoned_head_move_with_only_held_zones_left_keeps_the_device).
		 */
		do {
			if (!cs_ckpt_room_for(dev, 1) || !cs_segtab_alloc(&dev->segtab, &next)) {
				cs_fail(dev, ISO_ERR_FULL,
					"moving the log's head out of a zone the drive gave up on, which "
					"takes a free segment and room for a full checkpoint,");
				return dev->fail_reason;
			}
			rc = cs_open_segment(dev, next, CS_SEG_DATA, &seq);
		} while (rc == ISO_ERR_BUSY);
		if (rc != ISO_OK)
			return rc;
		/* The old head takes no more appends: it leaves zones_open here, before the checkpoint
		 * below opens its payload, or the count and its peak would read one zone too many for
		 * the rest of the device's life (#1481). A roll does the same for the head it leaves. */
		cs_zone_left(dev);
		dev->head_seg = next;
		dev->head_seg_seq = seq;
		dev->head_next_block = cs_geom_seg_first_block(&dev->geom, next) + 1;
		dev->head_root_owed = true;
		dev->stats.head_bridges++;
		if (dev->gc.active)
			dev->gc.taken++; /* as a roll counts it (plan 28m) */
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: the drive will take no more writes in the zone holding its "
			 "log's head (segment %llu); the log goes on in segment %llu behind a full "
			 "checkpoint, and segment %llu keeps what it holds until it is re-placed",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)from,
			 (unsigned long long)next, (unsigned long long)from);
	}
	iso_err rc = cs_ckpt_write(dev);
	if (rc == ISO_OK)
		dev->head_root_owed = false;
	return rc;
}

iso_err cs_log_append(cs_device *dev, cs_rec_header *hdr, const void *payload,
		      uint32_t payload_len, uint64_t *block)
{
	return cs_log_append_tail(dev, hdr, payload, payload_len, NULL, 0, block);
}

/*
 * cs_log_append_tail
 *		Append one record whose padding carries `tail` right after its payload.
 *
 * The tail rides in the zeroes the record is padded with anyway, so the record's extent is
 * still `cs_rec_blocks(payload_len)` and it is still one write, with no new ordering and no new
 * flush (plan 2055 mf13). A power cut can still tear a write of several blocks; what holds, as
 * before, is that a torn record fails its header or its digest, and a table in a torn tail
 * cannot prove anything either: it must reduce to the header's digest, which a torn payload
 * does not hash to. Caller holds dev->lock, as for cs_log_append.
 */
static iso_err log_append_impl(cs_device *dev, cs_rec_header *hdr, const void *payload,
			       uint32_t payload_len, const void *tail, size_t tail_len,
			       uint8_t *framed, uint64_t *block)
{
	if (dev->failed)
		return dev->fail_reason;
	if (dev->read_only)
		return ISO_ERR_PERM;
	/* With a collection midway and nothing free, the head's room is the collection's (plan
	 * 28m): what it has still to copy goes there and there is nowhere left to roll, so a record
	 * of anyone else's -- a tombstone; the put line already refuses a put -- could take room the
	 * copies need, and leave the victim unfreeable on a full device. One hold kept every writer
	 * out; refused here, a delete is kept until there is room (#206), as at a roll. */
	if (!dev->collecting && dev->gc.active && cs_segtab_allocatable(&dev->segtab) == 0)
		return ISO_ERR_FULL;
	/* No record of this open's goes down before its epoch is durable (17i-6b-iii): a device
	 * whose filesystem refused that at open (#206) writes it with its first write, or refuses
	 * the write. */
	iso_err hrc = cs_epoch_ready(dev);
	if (hrc != ISO_OK)
		return hrc;
	/* A device that opened with no head -- its filesystem refused the header (review of #206)
	 * -- opens it with its first write. */
	hrc = cs_open_head(dev);
	if (hrc != ISO_OK)
		return hrc;
	/* Asked here, not where a write fails: a read can be what retires the head's zone, and then
	 * no write need ever be refused. */
	if (dev->head_root_owed || (dev->segtab.seg[dev->head_seg].flags & CS_SEG_F_ZONE_BAD)) {
		hrc = head_leave_bad_zone(dev);
		if (hrc != ISO_OK)
			return hrc;
	}

	uint64_t need = cs_rec_blocks(payload_len, dev->geom.block_size);

	/* Place the record: step over any retired extent it would land on or run into, and roll to
	 * a fresh segment when what is left will not hold it. The two interact -- a skip can push
	 * the pointer past the end of the segment, and a roll lands in a segment with holes of its
	 * own -- so they are decided together rather than one before the other.
	 *
	 * The rule replay uses in reverse: the next record starts at the write pointer unless that
	 * block is inside a hole, in which case it starts at the end of the run; and a record that
	 * would straddle a hole starts after it, since a record is contiguous. Nothing is written
	 * into the gap to mark it. A padding record would need its header on the first block of the
	 * hole, which is the one block on this device we have decided not to trust.
	 */
	for (unsigned guard = 0; guard < 64; guard++) {
		uint64_t seg_first = cs_geom_seg_first_block(&dev->geom, dev->head_seg);
		uint64_t seg_end = cs_geom_seg_end_block(&dev->geom, dev->head_seg);

		/* One: the write pointer is inside a retired extent. Step out of it. Every reader
		 * applies the same rule to the same list, so nothing has to be written down. */
		uint64_t at = cs_holes_skip(&dev->head_holes, dev->head_next_block);
		if (at != dev->head_next_block && at <= seg_end) {
			dev->head_next_block = at;
			cs_segtab_set_used(&dev->segtab, dev->head_seg, (uint32_t)(at - seg_first));
		}

		/* Keep the last block of the segment free for the SEGCLOSE that names the next one.
		 *
		 * Without this reservation a segment that fills *exactly* has nowhere to put its
		 * SEGCLOSE, the chain to the following segment is never written, and replay stops at
		 * the end of that segment -- silently losing every record after it. It is not a rare
		 * case either: it happens whenever the record size divides the segment evenly. */
		if (dev->head_next_block + need > seg_end - CS_SEGCLOSE_RESERVE_BLOCKS) {
			iso_err rc = cs_roll_segment(dev, need);
			if (rc != ISO_OK)
				return rc;
			continue;
		}

		/* Two: the record would straddle a retired extent. The pointer is on good media, so
		 * a padding record can be put here to reach over the hole -- and it has to be, or a
		 * reader walking forward would look for the next record in the gap the writer
		 * jumped, find nothing, and stop with every record after it still on the disk. */
		uint64_t past = cs_holes_straddled(&dev->head_holes, dev->head_next_block, need);
		if (!past)
			break;

		uint64_t pad = past - dev->head_next_block;
		if (dev->head_next_block + pad > seg_end - CS_SEGCLOSE_RESERVE_BLOCKS) {
			iso_err rc = cs_roll_segment(dev, need);
			if (rc != ISO_OK)
				return rc;
			continue;
		}

		iso_err rc = write_pad(dev, dev->head_next_block, pad);
		if (rc != ISO_OK)
			return rc;
		dev->head_next_block += pad;
		dev->bytes_since_ckpt += pad * dev->geom.block_size;
		cs_segtab_set_used(&dev->segtab, dev->head_seg,
				   (uint32_t)(dev->head_next_block - seg_first));
	}

	uint64_t at = dev->head_next_block;

	hdr->wseq = dev->next_wseq;
	hdr->seg_seq = dev->head_seg_seq;
	hdr->epoch = dev->epoch;
	hdr->payload_len = payload_len;
	cs_rec_hdr_seal(hdr);

	size_t padded = (size_t)need * dev->geom.block_size;
	uint8_t *wbuf = framed;
	if (!wbuf) {
		iso_err rc = cs_iobuf_reserve(dev, padded);
		if (rc != ISO_OK)
			return rc;
		wbuf = dev->iobuf;
	}

	/* Zero only the padding bytes not overwritten by hdr/payload/tail so no prior chunk bytes
	 * leak into on-disk padding without paying a full-payload memset pass. */
	if (sizeof *hdr < CS_REC_HDR_SIZE)
		memset(wbuf + sizeof *hdr, 0, CS_REC_HDR_SIZE - sizeof *hdr);
	memcpy(wbuf, hdr, sizeof *hdr);
	if (!framed && payload_len)
		memcpy(wbuf + CS_REC_HDR_SIZE, payload, payload_len);
	if (!framed && tail_len) {
		ISO_ASSERT(CS_REC_HDR_SIZE + (size_t)payload_len + tail_len <= padded);
		memcpy(wbuf + CS_REC_HDR_SIZE + payload_len, tail, tail_len);
	}
	size_t used_end = CS_REC_HDR_SIZE + (size_t)payload_len + (framed ? 0 : tail_len);
	if (used_end < padded)
		memset(wbuf + used_end, 0, padded - used_end);

	iso_err rc = cs_io_write(dev->io, wbuf, padded, cs_geom_block_off(&dev->geom, at));
	if (rc != ISO_OK) {
		/* A zone the drive gave up on under the head costs this write and not the device:
		 * the re-report retires it, and the next append leaves it (head_leave_bad_zone).
		 * Otherwise a full filesystem took what it could of the record and refused the rest
		 * (#206). The head and the sequence stay where they were, so the next append
		 * overwrites the torn record at the same block with the same `wseq` -- what it does
		 * after a restart, where replay ends the valid prefix at a torn record. */
		if (!head_zone_gave_up(dev, at) &&
		    !cs_host_refused(dev, rc, at, padded, "appending a record"))
			cs_fail(dev, rc, "appending a record");
		return rc;
	}

	/* Only now is the sequence consumed: a failed write leaves no gap behind it. */
	dev->next_wseq++;
	dev->epoch_marked = true;
	dev->head_next_block += need;
	dev->bytes_since_ckpt += padded;
	dev->stats.bytes_written += padded;
	dev->host_written += padded;

	uint64_t used = dev->head_next_block - cs_geom_seg_first_block(&dev->geom, dev->head_seg);
	cs_segtab_set_used(&dev->segtab, dev->head_seg, (uint32_t)used);

	if (block)
		*block = at;
	/* The record is written, not flushed, and its put not yet acknowledged: a cut here can
	 * tear it at any sector, which is what replay must find and stop at. */
	if (hdr->rec_type == CS_REC_CHUNK)
		test_cut_here(dev, CS_TEST_CUT_MID_RECORD, cs_geom_block_off(&dev->geom, at),
			      cs_geom_block_off(&dev->geom, at) + padded);
	return ISO_OK;
}

iso_err cs_log_append_tail(cs_device *dev, cs_rec_header *hdr, const void *payload,
			   uint32_t payload_len, const void *tail, size_t tail_len,
			   uint64_t *block)
{
	return log_append_impl(dev, hdr, payload, payload_len, tail, tail_len, NULL, block);
}

iso_err cs_log_append_framed(cs_device *dev, cs_rec_header *hdr, uint8_t *frame,
			     uint32_t payload_len, uint64_t *block)
{
	return log_append_impl(dev, hdr, NULL, payload_len, NULL, 0, frame, block);
}

/*
 * cs_log_mark_epoch
 *		Put one record of this open's epoch in the log, unless one is there already.
 *
 * The scan's rule for a segment past a rewind (plan 3b-9, #1132) needs a mark of the open that
 * rewound the log, below the segment it left behind: a record of its epoch at a lower sequence.
 * Any record this open appends is one; an open that has written nothing and is about to take the
 * device off replay (cs_ckpt_unroot_write) writes this one, a one-block NOP, so the scan that
 * follows reads the log as the replay did. Nothing at all on a device without record epochs.
 *
 * Caller holds dev->lock; the open's epoch must be durable (cs_epoch_ready). Not flushed: the
 * unroot's own flush covers it. Returns what cs_log_append returns, ISO_ERR_FULL among it (no
 * room for even one block while a collection holds the last of it); the caller decides whether
 * to go on without the mark.
 */
iso_err cs_log_mark_epoch(cs_device *dev)
{
	if (!dev->epochs || dev->epoch_marked)
		return ISO_OK;
	cs_rec_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.rec_type = CS_REC_NOP;
	hdr.codec = ISO_COMPRESS_NONE;
	hdr.written_ns = cs_clock_ns();
	uint64_t block = 0;
	return cs_log_append(dev, &hdr, NULL, 0, &block);
}

/* The validating half, over bytes somebody has already read. A record's header is the first
 * CS_REC_HDR_SIZE bytes of its first block, so a caller that has read the record has read the
 * header too and has no business reading it again (task #90). */
iso_err cs_parse_rec_header(cs_device *dev, uint64_t block, const void *blockbuf,
			    cs_rec_header *out, uint64_t expect_seg_seq)
{
	uint64_t seg_no;
	if (!cs_geom_seg_of_block(&dev->geom, block, &seg_no))
		return ISO_ERR_RANGE;
	memcpy(out, blockbuf, sizeof *out);
	return cs_validate_rec_header(out, &dev->geom, seg_no, block, expect_seg_seq);
}

iso_err cs_read_rec_header(cs_device *dev, uint64_t block, cs_rec_header *out,
			   uint64_t expect_seg_seq)
{
	uint64_t seg_no;
	if (!cs_geom_seg_of_block(&dev->geom, block, &seg_no))
		return ISO_ERR_RANGE;

	iso_err rc = cs_iobuf_reserve(dev, dev->geom.block_size);
	if (rc != ISO_OK)
		return rc;

	rc = cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
			cs_geom_block_off(&dev->geom, block));
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		cs_note_read_error(dev, rc, "reading a record header",
				   cs_geom_block_off(&dev->geom, block), dev->geom.block_size, 0);
		return rc;
	}

	return cs_parse_rec_header(dev, block, dev->iobuf, out, expect_seg_seq);
}

/* ------------------------------------------------------------------ replay
 *
 * Follows the log from where the checkpoint left off, applying each record to the in-memory state
 * exactly as the original write did. Two rules make this safe:
 *
 *   - `wseq` must be exactly one more than the last record accepted. A gap means the records
 *     after it were never durable, whatever they look like now.
 *   - `seg_seq` must match the segment's incarnation. A record from a previous life of a recycled
 *     segment has a perfectly valid crc; the sequence is the only thing that tells them apart.
 *
 * The longest valid prefix wins, and everything after it is discarded.
 */

static void drop_chunk(cs_device *dev, const cs_chunk_id *id, uint64_t blk, uint32_t len);

/*
 * cs_apply_chunk
 *		Index a chunk record that replay, the full scan or the release of a held zone met at
 *		`block` of segment `seg_no`.
 *
 * A record at a block the index cannot name -- on a narrow device an older build formatted past
 * CS_MAX_TOTAL_BLOCKS, which cs_open has opened read-only -- is left out and counted (#422), and an
 * older entry of the same id goes with it: the device's newest copy of that chunk is one it cannot
 * address, so it serves none rather than an older one. Indexing it modulo 2^32 instead pointed the
 * entry at another record, which a GET reported CORRUPT and the collector then dropped.
 */
void cs_apply_chunk(cs_device *dev, const cs_rec_header *h, uint64_t block, uint64_t seg_no)
{
	uint64_t old_blk;
	uint32_t old_len;
	if (!cs_index_reaches(&dev->index, block)) {
		dev->stats.records_past_index++;
		if (cs_index_get(&dev->index, &h->id, &old_blk, &old_len))
			drop_chunk(dev, &h->id, old_blk, old_len);
		return;
	}

	/* An overwrite in the log means the older copy is no longer live. */
	if (cs_index_get(&dev->index, &h->id, &old_blk, &old_len)) {
		uint64_t old_seg;
		if (cs_geom_seg_of_block(&dev->geom, old_blk, &old_seg))
			cs_segtab_add_live(&dev->segtab, old_seg, -(int64_t)old_len);
	}

	cs_trash_forget(dev, &h->id); /* a newer record of a trashed id is the chunk (plan 28z-v) */
	if (cs_index_put(&dev->index, &h->id, block, h->payload_len) == ISO_OK)
		cs_segtab_add_live(&dev->segtab, seg_no, (int64_t)h->payload_len);
	else
		dev->index_short = true; /* (#317: cs_free_unnamed then frees nothing) */
}

/* Chunk `id`, which the index holds at `blk`, `len` bytes, is deleted. */
static void drop_chunk(cs_device *dev, const cs_chunk_id *id, uint64_t blk, uint32_t len)
{
	uint64_t seg;
	if (cs_geom_seg_of_block(&dev->geom, blk, &seg))
		cs_segtab_add_live(&dev->segtab, seg, -(int64_t)len);
	cs_trash_forget(dev, id);
	cs_index_del(&dev->index, id);
}

/* The `i`th id of a tombstone's payload. The count comes from the length, never from a field in
 * the payload (cs_tomb_id_count). */
static cs_chunk_id tomb_id(const uint8_t *payload, uint32_t i)
{
	cs_chunk_id id;
	memcpy(id.b, payload + (size_t)i * CS_CHUNK_ID_LEN, CS_CHUNK_ID_LEN);
	return id;
}

static void apply_tomb(cs_device *dev, const cs_rec_header *h, const uint8_t *payload)
{
	uint32_t n = cs_tomb_id_count(h->payload_len);
	for (uint32_t i = 0; i < n; i++) {
		cs_chunk_id id = tomb_id(payload, i);
		uint64_t blk;
		uint32_t len;
		if (cs_index_get(&dev->index, &id, &blk, &len))
			drop_chunk(dev, &id, blk, len);
	}
}

/* ------------------------------------------------------------------ past damage (#221)
 *
 * A header that does not validate is not always the end of the log (plan 17i-6b-ii), and what the
 * block holds says which it may be. No magic, or a record of another incarnation, is what an
 * unwritten block, a reused segment or a block a power cut never reached holds: the end, and
 * nothing past it is read. A record of this incarnation whose sequence is not the next was left
 * there before the head last moved: the end too. But the magic with a crc or a field wrong, or a
 * header the disk will not read, is damage of a length nobody can read -- no write leaves the first
 * behind, since a header lies inside the first sector of its block and a sector is written whole or
 * not at all -- and a payload that fails its digest behind a sound header is damage of a known
 * length, or the ordinary torn tail.
 *
 * Neither is decided at the damaged record. The walk asks whether the log goes on past it, and goes
 * on if it does; if it does not, the log ends there, where it always ended. It used to end at the
 * first of them whatever followed, and everything synced behind one rotted record was lost to the
 * index at the next unclean open, its head put where the next writes would go over it. */

typedef enum {
	PAST_FOUND,    /* the successor: the walk goes on there */
	PAST_NOTHING,  /* nothing in the window is a record of this incarnation */
	PAST_SEQUENCE, /* the first that is carries a sequence the damaged span cannot explain */
	PAST_UNREAD,   /* a block in the window would not read before any record was found */
	PAST_STALE,    /* the first that is carries an epoch below the walk's (17i-6b-iii) */
} past_result;

/* Where anything written in segment `seg_no` ends at the latest: the segment's end, or a zone's
 * write pointer, above which nothing was written in the zone's life and a drive may refuse to read
 * or answer bytes nobody wrote. */
static uint64_t written_end(cs_device *dev, uint64_t seg_no)
{
	return cs_zone_read_end(dev, seg_no);
}

/*
 * zone_witness
 *		Whether a zone's write pointer says block `block` of segment `seg_no` was written:
 *		the pointer stands inside the segment and the block is below it (#1561; plan
 *		17i-6b-ix, *Zones*). The rebuild's scan asks it; replay needs none (replay_refused_end).
 *
 * A reset rewinds the pointer and every write moves it, so every block under it was written in the
 * zone's present life. A segment shares that life with its incarnation only once the incarnation's
 * header has read: the zone is reset when the segment is opened, and the header is the first write
 * after the reset, so a header of this incarnation says the reset landed. Without it the pointer
 * may be an older life's (#1567, replay_past_seg_header). A pointer at the segment's end
 * says nothing: a conventional zone answers its end (cs_io_zone_wp), as does a full zone, and the
 * drive tells no more, so such a segment is judged like one on a conventional drive. A device with
 * no zones answers ISO_ERR_UNSUPPORTED and an OFFLINE zone ISO_ERR_IO; written_end then answers the
 * segment's end, and this false. FINISH, which moves a pointer over blocks never written, has no
 * caller in the store.
 *
 * A zone the drive gave up on (READONLY or OFFLINE, cs_zone_gave_up) is no witness: ZBC leaves a
 * READONLY zone's pointer undefined, though the emulation (cs_io_zoned.c) answers one, and a
 * refused read in such a zone ends the walk quietly instead (#1405, stopped_at's gave-up
 * arm). Asked here, where the scan asks, since main's z7b and this rule met in the AP48 merge.
 * XXX no test kills dropping it (AP48 merge, mutant g over every cs_zoned_ test): the walk's
 * gave-up arm ends the walk before a witness is asked in every shape the emulator stages, so it
 * is a second guard today.
 *
 * NOTE: every walk that hands this a block cuts its reads at written_end (find_successor_noted,
 * written_past), so the block is always below a pointer inside the segment
 * and `block < written` never decides alone today; it starts to matter if a walk ever reads past
 * the pointer.
 */
static bool zone_witness(cs_device *dev, uint64_t seg_no, uint64_t block)
{
	if (cs_zone_gave_up(dev, seg_no))
		return false;
	const uint64_t written = written_end(dev, seg_no);
	return written < cs_geom_seg_end_block(&dev->geom, seg_no) && block < written;
}

/* Is the block at `p`, whose bytes are `buf`, a record of incarnation `seg_seq`: the candidate. */
static bool candidate_at(const cs_device *dev, const uint8_t *buf, uint64_t seg_no, uint64_t seg_seq,
			 uint64_t p, uint64_t *wseq, uint32_t *epoch)
{
	cs_rec_header h;
	memcpy(&h, buf, sizeof h);
	if (cs_validate_rec_header(&h, &dev->geom, seg_no, p, seg_seq) != ISO_OK)
		return false;
	*wseq = h.wseq;
	*epoch = h.epoch;
	return true;
}

/* Where the log goes on past a damaged record whose length nobody can read, if it does. `damaged`
 * is the block the record with sequence `expect_lo`..`expect_hi` started at -- one value for
 * replay; the rebuild knows a segment's first record's only to within one -- and the successor can
 * start at any block after it.
 *
 * The successor is the **first** block in the window whose header validates as a record of
 * `seg_seq`, and only if its sequence says at least one record lay in the damaged span and no more
 * than fit there -- every record has a header block of its own. The first and not any: a damaged
 * record's payload may hold something shaped like a header, and holding the first one to the
 * incarnation and to the span is what keeps a payload from being taken for the next record. The
 * window ends one maximal record past the damaged block (past any hole that record would have run
 * into), at the segment's end and at a zone's write pointer. Holes are stepped over and never read.
 * Reads are at most a MiB; a refused one is read again a block at a time, so a successor in front
 * of a bad block is still found, and the scan ends at the first block that will not read -- what
 * lies beyond it cannot be told from the payload of a record whose header that block was. The
 * refusal is noted once, as the one read error it is.
 *
 * A candidate whose epoch is above `cap`, or whose sequence is above `seq_cap`, is not a record of
 * this log, whatever else it says, and is passed over: the window goes on to the next. `seq_cap` is
 * the full scan's (17i-6b-v, #228); replay passes UINT64_MAX, since its window already takes no
 * sequence the damaged span does not explain.
 *
 * `note` false is the look past the end of the log (P1m-13): a refused read there ends the scan
 * all the same, but is not noted against the device -- the block lies past the log, where no data
 * the log knows of is, and a strict device would otherwise fail over a bad sector in free space.
 * The one block that refused still goes on the defect map, which counts toward no fail-stop and is
 * what health reads (USER 2026-11-01). */
static past_result find_successor_noted(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
					const cs_holes *holes, uint64_t damaged, uint64_t expect_lo,
					uint64_t expect_hi, uint32_t floor, uint32_t cap,
					uint64_t seq_cap, bool note, uint64_t *at_out,
					uint64_t *wseq_out)
{
	const cs_geom *g = &dev->geom;
	const uint64_t bs = g->block_size;
	uint64_t limit = cs_holes_skip(holes, damaged + cs_rec_blocks(g->max_chunk_bytes,
								     g->block_size)) + 1;
	uint64_t end = written_end(dev, seg_no);
	if (limit > end)
		limit = end;

	const uint64_t batch = ISO_MAX(1, ISO_MIB / bs);
	if (cs_iobuf_reserve(dev, (size_t)(batch * bs)) != ISO_OK)
		return PAST_UNREAD;

	for (uint64_t p = cs_holes_skip(holes, damaged + 1); p < limit; p = cs_holes_skip(holes, p)) {
		uint64_t n = ISO_MIN(batch, limit - p);
		for (unsigned i = 0; i < holes->n; i++)
			if (holes->run[i].first > p && holes->run[i].first - p < n)
				n = holes->run[i].first - p;

		iso_err rc = cs_io_read(dev->io, dev->iobuf, (size_t)(n * bs), cs_geom_block_off(g, p));
		if (rc != ISO_OK && note)
			cs_note_read_error(dev, rc, "reading past a damaged record",
					   cs_geom_block_off(g, p), n * bs, 0);
		for (uint64_t i = 0; i < n; i++) {
			uint8_t *blk = dev->iobuf + i * bs;
			if (rc != ISO_OK &&
			    cs_io_read(dev->io, blk, (size_t)bs, cs_geom_block_off(g, p + i)) != ISO_OK) {
				/* Past the end of the log the batch's refusal was not noted; the one
				 * block that refused goes on the defect map all the same, where health
				 * sees it, without counting toward the fail-stop (USER 2026-11-01). */
				if (!note)
					cs_defect_note(dev, CS_DEFECT_UNREADABLE,
						       cs_geom_block_off(g, p + i), bs, 0);
				*at_out = p + i;
				return PAST_UNREAD;
			}
			uint64_t w = 0;
			uint32_t e = 0;
			/* Above the highest epoch any open could have written here, or a sequence
			 * past the reach of every segment header (the scan's, 17i-6b-v): not a record
			 * of this log, whatever else it says -- passed over, as one of another
			 * incarnation is. */
			if (!candidate_at(dev, blk, seg_no, seg_seq, p + i, &w, &e) || e > cap ||
			    w > seq_cap)
				continue;
			*at_out = p + i;
			*wseq_out = w;
			if (w < expect_lo + 1 || w > expect_hi + (p + i - damaged))
				return PAST_SEQUENCE;
			/* Written before the head last moved back over it, by an open before the one
			 * the walk has reached: nothing of the damaged record's, nor after it. */
			if (e < floor)
				return PAST_STALE;
			return PAST_FOUND;
		}
		p += n;
	}
	return PAST_NOTHING;
}

/* find_successor_noted for the walks past damage, whose refused reads are noted. */
static past_result find_successor(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
				  const cs_holes *holes, uint64_t damaged, uint64_t expect_lo,
				  uint64_t expect_hi, uint32_t floor, uint32_t cap, uint64_t seq_cap,
				  uint64_t *at_out, uint64_t *wseq_out)
{
	return find_successor_noted(dev, seg_no, seg_seq, holes, damaged, expect_lo, expect_hi,
				    floor, cap, seq_cap, true, at_out, wseq_out);
}

/*
 * written_past
 *		Whether anything of incarnation `seg_seq` lies past block `refused` of segment
 *		`seg_no`, a block the disk would not read: whether that block is inside the log's
 *		written space (USER 2026-11-01, plan 17i-6b-viii).
 *
 * A conventional drive keeps no write pointer, so the only witness that a block was written is a
 * record written after it. Replay's window is one maximal record past the refused block, at most to
 * the segment's written end, holes stepped over: a record the refused block began, or one it ended,
 * has its successor's header in reach. With `to_end` the look goes on to the written end: the
 * scan's, for a run of refused blocks wider than one record hides every witness from that window
 * (#1560), and a stop in a scan is rare, the look is bounded by one segment and the scan is
 * reading the disk already. Each refused block costs one more refused read, bounded the same way.
 * Further refused blocks are passed, not taken for the end, and are not noted: this look only
 * classifies, the walk goes nowhere it finds.
 *
 * Any header that validates as a record of the incarnation and is not above `cap` (replay's
 * `dev->epoch_cap`; the scan's own, since a scan has loaded no root) counts, whatever its sequence
 * or epoch. A record below the walk's floor was written before the
 * head last moved back over it, but written all the same, and the refused block in front of it may
 * be one the log reached since; a header a damaged payload holds by chance is still bytes written
 * at that block. Both err to the read-only side, which never costs a chunk. It costs a restart
 * when the refusal clears; when it persists, with such a record past it, the device is read-only at
 * every open and leaves service by `isopool offline -f` (review r2 R2) -- the price of never
 * writing over a block that may hold a record the log reached. Unable to reserve the buffer, it
 * answers true for the same reason. Nothing past the refused block in its own segment, the caller
 * asks rolled_past whether the log went on in another.
 */
static bool written_past(cs_device *dev, uint64_t seg_no, uint64_t seg_seq, const cs_holes *holes,
			 uint64_t refused, uint32_t cap, bool to_end)
{
	const cs_geom *g = &dev->geom;
	const uint64_t bs = g->block_size;
	uint64_t limit = cs_holes_skip(holes, refused + cs_rec_blocks(g->max_chunk_bytes, bs)) + 1;
	uint64_t end = written_end(dev, seg_no);
	if (limit > end || to_end)
		limit = end;

	const uint64_t batch = ISO_MAX(1, ISO_MIB / bs);
	if (cs_iobuf_reserve(dev, (size_t)(batch * bs)) != ISO_OK)
		return true;

	for (uint64_t p = cs_holes_skip(holes, refused + 1); p < limit; p = cs_holes_skip(holes, p)) {
		uint64_t n = ISO_MIN(batch, limit - p);
		for (unsigned i = 0; i < holes->n; i++)
			if (holes->run[i].first > p && holes->run[i].first - p < n)
				n = holes->run[i].first - p;

		iso_err rc = cs_io_read(dev->io, dev->iobuf, (size_t)(n * bs), cs_geom_block_off(g, p));
		for (uint64_t i = 0; i < n; i++) {
			uint8_t *blk = dev->iobuf + i * bs;
			if (rc != ISO_OK &&
			    cs_io_read(dev->io, blk, (size_t)bs, cs_geom_block_off(g, p + i)) != ISO_OK)
				continue;
			uint64_t w = 0;
			uint32_t e = 0;
			if (candidate_at(dev, blk, seg_no, seg_seq, p + i, &w, &e) && e <= cap)
				return true;
		}
		p += n;
	}
	return false;
}

/*
 * rolled_past
 *		Whether the log went on in another segment after block `refused` of segment `seg_no`,
 *		a block the disk would not read with nothing of the log found past it in its own
 *		segment (review r2 R1, #1236, plan 17i-6b-viii).
 *
 * A roll writes the successor's header and then the SEGCLOSE that names it, at the head, once the
 * next record no longer fits before the segment's last block. A refused SEGCLOSE -- or a refused
 * last record with the close behind it -- thus lies within a record or two of the segment's
 * written end, and the look inside the segment finds nothing past it, since nothing of the log
 * follows a close in its own segment. The log went on all the same, in the segment the close named,
 * whose name nobody can now read, and every record there may be synced and acknowledged. Taken for
 * space past the log, the head would go to the refused block and those records would be lost to
 * the index and, after the next checkpoint, for good.
 *
 * So, only for a refused block that near the written end, the look goes to the segment headers,
 * and from a header in range to the records behind it. A header alone proves nothing since the
 * successor is opened ahead of need (cs_open_ahead, #1241): the one the roll takes was written after
 * the head reached this segment, at any sequence from there to the close's, and is not written
 * again; and one no roll took stays on the disk, in range at any sync, until its segment is reused.
 * So the witness is a record: of the incarnation of a header opened for data, with an epoch replay
 * would take (replay_epoch_ok's rule: the open that rolled wrote the records walked so far, or a
 * later one did) and a sequence past the close's, which is `lo` at the least -- the sequence the
 * record at `first` would carry -- and at the most `lo` plus one per block between `first` and the
 * written end. The header's `first_wseq` only keeps the look from reading a record of every segment
 * on the device: it lies from the first sequence this segment can have held, `lo` less one per
 * block before `first`, to that same upper end. Nothing of the incarnation behind a header in
 * range, no roll used it, and nothing was acknowledged there: a successor whose first record never
 * landed is as free as an ahead one. A header or a first record that will not read is a witness all
 * the same -- it may be the successor's; the read-only side never costs a chunk, and costs a restart
 * when the read clears or, while it persists, the device's service until `isopool offline -f` (as
 * written_past's) -- and goes on the defect map without counting toward the fail-stop. A segment
 * retired in the loaded root is skipped: the allocator never
 * handed it out since. So is one a zone's write pointer says was never written. The segment table
 * is not asked which segments are free: the collector can free a segment and a roll reuse it before
 * a checkpoint records either (#376), so the successor can be one the root lists as data.
 *
 * NOTE: one header read per segment, stopping at the first witness, and up to a MiB more for each
 * header in range, of which an open meets two or three. With no successor -- a bad
 * block in never-written space near the end of the head segment -- that is a read of every
 * segment's first block on this open: about 210,000 for 14 TB of 64 MiB segments, ten minutes to
 * half an hour on an HDD (the cost 17i-6b-ii weighed for a damaged SEGCLOSE). The append that
 * follows goes over the refused block, so the next open does not pay it again.
 */
static bool rolled_past(cs_device *dev, uint64_t seg_no, const cs_holes *holes, uint64_t refused,
			uint64_t first, uint64_t lo)
{
	const cs_geom *g = &dev->geom;
	const uint64_t maxrec = cs_rec_blocks(g->max_chunk_bytes, g->block_size);
	const uint64_t end = written_end(dev, seg_no);
	/* A close lies within one record and the reserved block of the end, and the record it
	 * follows within one more. Holes the writer stepped over count as in the look's window. */
	if (cs_holes_skip(holes, refused + 2 * maxrec + CS_SEGCLOSE_RESERVE_BLOCKS) < end)
		return false;
	const uint64_t hi = lo + (end > first ? end - first : 0);
	const uint64_t here = cs_geom_seg_first_block(g, seg_no);
	const uint64_t before = first > here ? first - here : 0;
	const uint64_t hdr_lo = lo > before ? lo - before : 0;
	if (cs_iobuf_reserve(dev, (size_t)g->block_size) != ISO_OK)
		return true;

	for (uint64_t i = 1; i < g->segment_count; i++) {
		uint64_t s = (seg_no + i) % g->segment_count;
		uint64_t sfirst = cs_geom_seg_first_block(g, s);
		if (cs_segtab_quarantined(&dev->segtab, s) || written_end(dev, s) <= sfirst)
			continue;
		uint64_t off = cs_geom_block_off(g, sfirst);
		if (cs_io_read(dev->io, dev->iobuf, (size_t)g->block_size, off) != ISO_OK) {
			cs_defect_note(dev, CS_DEFECT_UNREADABLE, off, g->block_size, 0);
			return true;
		}
		cs_seg_header sh;
		memcpy(&sh, dev->iobuf, sizeof sh);
		if (cs_validate_seg_header(&sh, g, s) != ISO_OK || sh.seg_type != CS_SEG_DATA ||
		    sh.first_wseq < hdr_lo || sh.first_wseq > hi || sh.epoch < dev->walk_floor ||
		    sh.epoch > dev->epoch_cap)
			continue;
		/* From the header's own block: `lo` is the close's sequence at the least, so its
		 * first record carries `lo + 1` or more, as find_successor_noted counts one record
		 * in the span from `damaged`. A refused read ends that look as a witness, noted as
		 * this function notes a refused header; the look may reserve the buffer anew, and
		 * nothing of the header is read from it after this. */
		cs_holes nholes;
		cs_holes_from_header(&nholes, &sh, g, s);
		uint64_t cand = 0, wseq = 0;
		past_result r = find_successor_noted(dev, s, sh.seg_seq, &nholes, sfirst, lo, hi + 1,
						     dev->walk_floor, dev->epoch_cap, UINT64_MAX,
						     false, &cand, &wseq);
		if (r != PAST_FOUND && r != PAST_UNREAD)
			continue;
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: replay: block %llu of segment %llu would not read, and the log "
			 "went on after it in segment %llu (%s at block %llu): the block may be the "
			 "close that names that segment, so it is inside the log's written space",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)refused,
			 (unsigned long long)seg_no, (unsigned long long)s,
			 r == PAST_FOUND ? "a record of it" : "a block of it that would not read",
			 (unsigned long long)cand);
		return true;
	}
	return false;
}

/* What a damaged record was, in words, from what reading it answered. */
static const char *damage_what(iso_err rc, bool payload)
{
	bool invalid = rc == ISO_ERR_CORRUPT || rc == ISO_ERR_UNSUPPORTED;
	if (payload)
		return invalid ? "a payload that fails its digest" : "a payload the disk would not read";
	return invalid ? "a record header that does not validate" : "a record header the disk would "
								    "not read";
}

/* Whether a read answered that the disk would not read, rather than with bytes that do or do not
 * validate. Only such an answer can change at the next open. */
static bool read_refused(iso_err rc)
{
	return rc != ISO_OK && rc != ISO_ERR_NOTFOUND && rc != ISO_ERR_CORRUPT &&
	       rc != ISO_ERR_UNSUPPORTED;
}

/*
 * replay_read_stop
 *		Replay's walk ended where the disk would not read (#1233, plan 17i-6b-viii).
 *
 * A conventional drive has no write pointer to tell a block that was never written from one that
 * holds an acknowledged record and did not read this time. A head put at the stop would take the
 * next append over that record, and a read that clears by the next open would find the record
 * already gone. So the open is made read-only at the end of replay (cs_replay), before anything is
 * written: nothing goes over the block, no checkpoint makes the shortened log the one the next open
 * starts from, and that open walks the same blocks again. A device whose read keeps failing stays
 * read-only at every open, which the log at the end of replay says, with the way out.
 *
 * NOTE: only where `seg_no`'s zone has no write pointer. Where it has one, the stop itself already
 * leaves the open read-only: the walk read no record above the pointer, so the damage is rot or a
 * read error, and cs_reconcile_head refuses the head for it (CS_HEAD_DAMAGE_STOP), with its own
 * checks of the pointer against the head. Setting the read-only flag here first would make that
 * function return early and skip them (the merge of #1233 with plan 3b-4-z6a).
 *
 * NOTE: only for a refusal inside written space (USER 2026-11-01): the payload of a record whose
 * header read, or a block with a record of the log past it. A refusal past the log's last record
 * is replay_refused_end's other branch.
 */
static void replay_read_stop(cs_device *dev, uint64_t seg_no)
{
	if (cs_zone_has_pointer(dev, seg_no))
		return;
	dev->stats.log_read_stop = true;
}

/*
 * replay_refused_end
 *		Replay's walk ended at a stop that rests on a read the disk refused at block `refused`
 *		of segment `seg_no`; `inside` says whether the block lies inside the log's written
 *		space (a record of the log past it, written_past).
 *
 * Inside, a read stop (replay_read_stop). Outside, the block lies past the log's last record, where
 * nothing the log knows of was written, and the device stays writable (USER 2026-11-01, plan
 * 17i-6b-viii): a latent bad sector in free space must not take a disk out of service at every
 * open, and the next append goes over the block, which is what makes a drive remap it. The read
 * that refused is already on the defect map, where health sees it; the stop the caller said asks
 * for the reconcile.
 *
 * NOTE: a conventional drive cannot tell that block from the header of an acknowledged last record
 * whose read failed this once -- the log looks the same either way. Taken for free space, that
 * record's chunk is lost on this device when the append goes over it; the reconcile the stop asked
 * for rebuilds it from parity. That is the cost the user accepted for writable devices.
 *
 * A zone with a write pointer never reaches the other branch (plan 17i-6b-ix, *Zones*): its
 * refusals are all inside (written_past_look), the walk having read nothing above the pointer, and
 * replay_read_stop leaves the read-only open to cs_reconcile_head, whose damage stop
 * (CS_HEAD_DAMAGE_STOP, plan 3b-4-z6a) opens the device read-only for a stop below the pointer and
 * writable again once the read clears. That covers what #1563 asked of a pointer here -- a
 * refused last record under the pointer is a read stop, not free space a checkpoint makes the
 * device's own -- so replay asks no pointer of its own: the zone_witness this function once asked
 * could only answer false on any device (the AP48 merge; the scan still asks it, scan_refused_end).
 */
static void replay_refused_end(cs_device *dev, uint64_t seg_no, uint64_t refused, bool inside)
{
	if (inside) {
		replay_read_stop(dev, seg_no);
		return;
	}
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: replay: block %llu of segment %llu would not read, and no record of "
		 "the log lies past it: it is taken for space past the log's last record and the "
		 "device stays writable, its next append going over the block (a drive remaps a "
		 "sector it cannot read when it is written). The block is on the defect map "
		 "(`cs_tool defects`); if the drive keeps refusing reads, replace it",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)refused,
		 (unsigned long long)seg_no);
}

/* Whether written space lies past a refused block, from a look ahead that started at `first` --
 * the block whose record would carry sequence `lo` -- and ended `r` at block `cand`: a record of
 * the log found there (one out of sequence or of an earlier open); or, past a block that would not
 * read, one written_past finds; or, the look finding nothing more in the segment, a segment the
 * log rolled into after the last refused block (rolled_past: `cand` past a refusal, else `first`,
 * which the caller's own read refused). */
static bool written_past_look(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
			      const cs_holes *holes, past_result r, uint64_t first, uint64_t cand,
			      uint64_t lo)
{
	/* NOTE: a zone with a write pointer needs no look: the stop already makes cs_reconcile_head
	 * refuse the head (replay_read_stop's NOTE), and a look into other zones would read above
	 * their pointers. Inside, so replay_refused_end says nothing of staying writable. */
	if (cs_zone_has_pointer(dev, seg_no))
		return true;
	if (r == PAST_SEQUENCE || r == PAST_STALE)
		return true;
	if (r == PAST_UNREAD &&
	    written_past(dev, seg_no, seg_seq, holes, cand, dev->epoch_cap, false))
		return true;
	if (r != PAST_UNREAD && r != PAST_NOTHING)
		return false;
	return rolled_past(dev, seg_no, holes, r == PAST_UNREAD ? cand : first, first, lo);
}

/* The walk steps over `records` damaged records at `damaged` and goes on at `resumed`: counted, kept
 * for the health reason the node builds from them, and said. */
static void stepped_over(cs_device *dev, const char *walk, uint64_t seg_no, uint64_t damaged,
			 const char *what, uint64_t records, uint64_t resumed, uint64_t wseq)
{
	dev->stats.log_damaged += records;
	dev->stats.corrupt_reads += records;
	dev->stats.log_damaged_block = damaged;
	dev->stats.log_reconcile = 1;

	/* NOTE: not the scrub. The device's scrub walks its own index, and a chunk in a record the
	 * walk stepped over is not in it, so only the metadata's side can name what went: the
	 * leader's reconcile of the device, which `log_reconcile` asks for (plan 17i-6b-ii, d7
	 * item 4). */
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: %s stepped over %llu damaged record%s at block %llu of segment %llu "
		 "(%s) and went on at block %llu, sequence %llu. The chunks in %s are missing on this "
		 "device; the cluster reconciles it, rebuilding from parity every chunk placed here "
		 "that it no longer holds (`isopool status` shows the reconcile job)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), walk, (unsigned long long)records,
		 records == 1 ? "" : "s", (unsigned long long)damaged, (unsigned long long)seg_no,
		 what, (unsigned long long)resumed, (unsigned long long)wseq,
		 records == 1 ? "it" : "them");
}

/* The walk ends at a damaged record it could not step over. Never for a payload that failed behind a
 * sound header with nothing after it but the end of the log in a zone without a write pointer: that
 * is the ordinary torn tail, and the walk always ended there without a word. In a zone with one the
 * record lies below the pointer and the failure is damage (replay_past_payload). */
static void stopped_at(cs_device *dev, bool rebuild, uint64_t seg_no, uint64_t damaged,
		       const char *what, past_result why, uint64_t cand, uint64_t cand_wseq)
{
	char uuid[ISO_UUID_STR_LEN], past[160];
	dev->stats.log_reconcile = 1;

	/* A damage stop keeps the device from writing over what lies past the stop, and a zone the
	 * drive gave up on takes no write. Its pointer being undefined, the walk has no way to tell
	 * a refused read above the last record from damage below it either: either way this is as
	 * far as the log can be known, and the cluster's reconcile answers for the rest. Read-only
	 * for good was the price of the other answer, a clean close included (#1405). */
	if (cs_zone_gave_up(dev, seg_no)) {
		dev->walk_cut_in_bad_zone = true;
		LOG_WARN("chunkstore %s: %s ended at block %llu of segment %llu (%s), in a zone the "
			 "drive gave up on, whose write pointer says nothing. Anything written after "
			 "it is not in this device's index; the cluster reconciles the device, "
			 "rebuilding from parity every chunk placed here that it no longer holds "
			 "(`isopool status` shows the reconcile job)",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 rebuild ? "the rebuild's scan" : "replay", (unsigned long long)damaged,
			 (unsigned long long)seg_no, what);
		return;
	}
	/* The first read stop's block is kept: a full scan goes on to the next segment, and the
	 * line that makes the open read-only must name a block that would not read, not one a
	 * later segment's digest failed at. */
	if (!dev->stats.log_read_stop)
		dev->stats.log_damage_stop_block = damaged;

	if (why == PAST_SEQUENCE)
		snprintf(past, sizeof past,
			 "the first record past it, at block %llu, carries sequence %llu, which does "
			 "not follow it",
			 (unsigned long long)cand, (unsigned long long)cand_wseq);
	else if (why == PAST_STALE)
		snprintf(past, sizeof past,
			 "the first record past it, at block %llu, was written by an earlier open of "
			 "the device than the records before it",
			 (unsigned long long)cand);
	else if (why == PAST_UNREAD)
		snprintf(past, sizeof past,
			 "block %llu past it would not read, before any record was found",
			 (unsigned long long)cand);
	else
		snprintf(past, sizeof past, "%s",
			 "nothing past it within a record's reach is a record of this segment");
	LOG_WARN("chunkstore %s: %s ended at a damaged record at block %llu of segment %llu (%s): "
		 "%s. Anything written after it in %s is not in this device's index; the cluster "
		 "reconciles the device, rebuilding from parity every chunk placed here that it no "
		 "longer holds, here once the device takes writes (`isopool status` shows the "
		 "reconcile job)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), rebuild ? "the rebuild's scan" : "replay",
		 (unsigned long long)damaged, (unsigned long long)seg_no, what, past,
		 rebuild ? "that segment" : "the log");
}

/* A record replay may take, by its epoch (17i-6b-iii, #223): not below the floor the walk has
 * reached -- written before the head last moved back over it -- and not above the highest any
 * open could have written past the loaded root's head. */
static bool replay_epoch_ok(const cs_device *dev, uint32_t epoch)
{
	return epoch >= dev->walk_floor && epoch <= dev->epoch_cap;
}

/* Replay's step past a damaged header at `damaged`, the record that should have carried
 * `dev->next_wseq`: on to its successor if there is one, `*at` and the sequence moving there, or
 * false, and the log ends at the damaged record, said as a stop. `io_error`: the header's read
 * failed rather than its bytes. A stop that rests on a read the disk refused -- that one, or one in
 * the window past it -- leaves the open read-only (replay_read_stop) when a record of the log lies
 * past the refused block: the record may be whole and acknowledged, and only a later open's read
 * can say. With nothing past it the block is taken for space past the log's last record and the
 * device stays writable (replay_refused_end, USER 2026-11-01). */
static bool replay_past(cs_device *dev, uint64_t seg_no, uint64_t seg_seq, const cs_holes *holes,
			uint64_t damaged, const char *what, bool io_error, uint64_t *at)
{
	uint64_t next = 0, wseq = 0;
	/* No cap on the sequence: the window takes none the damaged span does not explain. */
	past_result r = find_successor(dev, seg_no, seg_seq, holes, damaged, dev->next_wseq,
				       dev->next_wseq, dev->walk_floor, dev->epoch_cap, UINT64_MAX,
				       &next, &wseq);
	if (r == PAST_FOUND) {
		stepped_over(dev, "replay", seg_no, damaged, what, wseq - dev->next_wseq, next, wseq);
		dev->next_wseq = wseq;
		*at = next;
		return true;
	}
	stopped_at(dev, false, seg_no, damaged, what, r, next, wseq);
	if (io_error || r == PAST_UNREAD)
		replay_refused_end(dev, seg_no, r == PAST_UNREAD ? next : damaged,
				   written_past_look(dev, seg_no, seg_seq, holes, r, damaged, next,
						     dev->next_wseq));
	return false;
}

/* Replay's step past a record at `damaged` whose payload failed, its read or its digest, behind a
 * sound header. Its length is known, so the log, if it goes on, goes on at `past` -- the next block after it the writer
 * would use -- with the next sequence, and nowhere else: nothing between is looked at, so the
 * payload of the record is never read for a header, and nothing beyond is, so a record an earlier
 * crash stranded further on is not taken for the successor of a torn one (found in the review of
 * this step). What `past` holds decides it. A record with the next sequence: the successor, and
 * the walk goes on. No record, or one of this incarnation out of sequence: the ordinary torn tail
 * -- the header of the last record landed and the rest did not -- and the log ends at it without a
 * word, as it always did. A header that is damaged too: the rule for a damaged header from there,
 * its sequence the next, and the log ends at the payload, said as a stop, if that finds nothing.
 *
 * NOTE: where the zone has a write pointer, a payload that fails -- its read or its digest -- ends
 * the log as a stop, never quietly. The record lies wholly below the pointer (replay_segment ends
 * the walk without a read at one that reaches above it), and a zone keeps a prefix of what it was
 * given, so the drive kept the record whole: a failure there is rot or a read error, not a tear.
 * Called a tear, a payload whose digest failed was dropped from the index without a word and the
 * open bridged over it, so an acknowledged chunk was lost on a device that went on taking writes,
 * where before the bridge the first append fail-stopped it (review of z16, R1, #1278). And a
 * read error that does not recur would move the next open's walk past where this one ended --
 * past the block a bridge written now would name, which that open then could not follow, leaving
 * every chunk acknowledged into the fresh head out of its index (review of z6a, round 2, G1). The
 * stop leaves this open read-only and asks the cluster to reconcile (cs_reconcile_head); a read
 * error that clears lets the next one go on writable. Without a pointer the quiet end is for a
 * payload that READ and failed its digest (`io_error` false). One the disk would not read
 * (`io_error`) with no successor at `past` is a stop and leaves the open read-only
 * (replay_read_stop, #1233): a torn write leaves bytes, not a refused read, so the record may be
 * whole and acknowledged behind an error that clears, and a head put here would take the next
 * append over it. A stop past it that rests on a refused read at `past` or beyond is a read
 * stop only when a record of the log lies past the refused block; otherwise the block is taken
 * for space past the log's last record (replay_refused_end, USER 2026-11-01). */
static bool replay_past_payload(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
				const cs_holes *holes, uint64_t damaged, uint64_t past,
				const char *what, bool io_error, uint64_t *at)
{
	const uint64_t next = dev->next_wseq;
	cs_rec_header h;
	iso_err rc = ISO_ERR_NOTFOUND;
	if (past < written_end(dev, seg_no))
		rc = cs_read_rec_header(dev, past, &h, seg_seq);
	/* The next sequence and an epoch no lower than the torn record's, whose sound header put the
	 * floor at its own (17i-6b-iii): a record an earlier crash stranded where the torn one ends
	 * can carry the very sequence its successor would, and only its epoch says it is older. */
	if (rc == ISO_OK && h.wseq == next + 1 && replay_epoch_ok(dev, h.epoch)) {
		stepped_over(dev, "replay", seg_no, damaged, what, 1, past, h.wseq);
		dev->next_wseq = h.wseq;
		*at = past;
		return true;
	}
	if (rc == ISO_OK || rc == ISO_ERR_NOTFOUND) {
		if (cs_zone_has_pointer(dev, seg_no) || io_error) {
			stopped_at(dev, false, seg_no, damaged, what, PAST_NOTHING, 0, 0);
			if (io_error)
				replay_read_stop(dev, seg_no);
			return false;
		}
		LOG_DEBUG("chunkstore replay: torn payload at block %llu, ending the valid prefix",
			  (unsigned long long)damaged);
		return false;
	}

	uint64_t cand = 0, wseq = 0;
	past_result r = find_successor(dev, seg_no, seg_seq, holes, past, next + 1, next + 1,
				       dev->walk_floor, dev->epoch_cap, UINT64_MAX, &cand, &wseq);
	if (r == PAST_FOUND) {
		stepped_over(dev, "replay", seg_no, damaged, what, wseq - next, cand, wseq);
		dev->next_wseq = wseq;
		*at = cand;
		return true;
	}
	stopped_at(dev, false, seg_no, damaged, what, r, cand, wseq);
	/* The refused payload is inside written space whatever lies past it: its own header, which
	 * read, says the record spans those blocks. A refusal at `past` or beyond is inside only with a
	 * record of the log past it. */
	if (io_error)
		replay_read_stop(dev, seg_no);
	else if (read_refused(rc) || r == PAST_UNREAD)
		replay_refused_end(dev, seg_no, r == PAST_UNREAD ? cand : past,
				   written_past_look(dev, seg_no, seg_seq, holes, r, past, cand,
						     next + 1));
	return false;
}

/*
 * replay_saw_lost
 *		Replay's look past the end of the log at block `lost` of segment `seg_no` (P1m-13).
 *
 * A header that reads NOTFOUND -- no record, or another incarnation's -- ends the log. That is right
 * after a power cut, and wrong for a drive that acknowledged a flush and then lost one write out
 * of it (a lying cache): every record after the lost one in the segment was acknowledged, and the
 * head left behind them goes over them at the next append. So the end looks one maximal record
 * further, as the look past damage does (#221), and when a record of this incarnation with the
 * sequence the span explains is there, says so and asks for a reconcile (`log_reconcile`), noting
 * the block the log ended at in `log_lost_write`.
 *
 * NOTE: what it sees is not taken. A power cut that landed a later unsynced write and lost an
 * earlier one leaves the same blocks, and the later write may be a tombstone nobody was told of:
 * applying it deletes a synced chunk (#223). So the log ends at `lost` as before, nothing is
 * counted as damage, and the leader's reconcile rebuilds what the dropped records held; a dropped
 * tombstone's chunk is an orphan the sweep collects. An ordinary crash that reordered two writes
 * thus costs a reconcile that finds nothing missing.
 *
 * Anything else -- nothing, another sequence, an earlier open's record -- is the ordinary end, as
 * quiet as it always was; so is a block that will not read, which is not counted toward the
 * fail-stop but goes on the defect map (see find_successor_noted). Not looked for on a device
 * already failed. Costs one read of at most
 * `max_chunk_bytes` at the end of every replay.
 *
 * NOTE: the window starts at the first open after a format, too, where the format emptied the
 * first record's block and left the earlier format's records past it. Those carry the earlier
 * log's incarnations, which a format never starts this one at (cs_format_first_seg_seq), so they
 * are not candidates. When every format started at incarnation 1, the earlier log's second record
 * was one, and the first start after a reformat said a write was lost on every device that held
 * an earlier format (#703). A device formatted before that still can.
 *
 * XXX: a lost SEGCLOSE is not seen: nothing follows it in its segment, and the segment it named is
 * unknown (the 17i-6b-ii addendum's option (d) would find it).
 */
static void replay_saw_lost(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
			    const cs_holes *holes, uint64_t lost)
{
	if (cs_failed(dev))
		return;
	uint64_t next = 0, wseq = 0;
	past_result r = find_successor_noted(dev, seg_no, seg_seq, holes, lost, dev->next_wseq,
					     dev->next_wseq, dev->walk_floor, dev->epoch_cap,
					     UINT64_MAX, false, &next, &wseq);
	if (r != PAST_FOUND)
		return;
	dev->stats.log_reconcile = 1;
	dev->stats.log_lost_write = lost;

	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: replay ended at block %llu of segment %llu, where no record is, yet "
		 "a record of this log with the next sequence (%llu) lies at block %llu past it: the "
		 "drive lost a write it acknowledged, or a power cut landed a later write before an "
		 "earlier one. What lies past the end is not taken; the cluster reconciles the "
		 "device, rebuilding from parity every chunk placed here that it no longer holds "
		 "(`isopool status` shows the reconcile job)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)lost,
		 (unsigned long long)seg_no, (unsigned long long)wseq, (unsigned long long)next);
}

/* What the header of the segment a SEGCLOSE names answered, in words. */
static const char *seg_header_what(iso_err rc)
{
	if (rc == ISO_ERR_NOTFOUND)
		return "a header of another incarnation";
	if (rc == ISO_ERR_CORRUPT || rc == ISO_ERR_UNSUPPORTED)
		return "a header that does not validate";
	return "a header the disk would not read";
}

/*
 * rewrite_seg_header
 *		Write back a header in place of the one a roll wrote at `seg_no` and a cut lost or
 *		rot spoiled: incarnation `seq`, the close's epoch `epoch`, `first_wseq` the close's
 *		sequence (plan 3b-9, #1131).
 *
 * Replay has gone on past the header (replay_past_seg_header) and the head will stay in this
 * segment or pass through it; a scan reads a segment by its header, so without this every record
 * the open appends here -- acknowledged ones too -- is one an open by scan never walks. The header
 * is the roll's incarnation under the close's epoch, not this open's, because the scan's floor in
 * the segment starts at its header's and would refuse the records already here; the holes are the
 * quarantine list's, which replay walked by. It is not the roll's header field for field: under
 * plan 3b z0 the roll moved into a header written ahead of need, whose `first_wseq` is that of the
 * moment it was written, up to a segment's worth of records before the close. The close's sequence
 * is the one replay knows, and the scan's window for a segment's first record, from `first_wseq`
 * to the highest sequence it has taken (cs_rebuild), holds the record after it either way. Not
 * flushed: written before anything the open appends, so the flush that acknowledges any of it
 * covers it, and a cut before that leaves what this open found, which the next does the same with.
 *
 * NOTE: duplicates cs_open_segment's header fields rather than sharing them, to leave that
 * function alone while plan 3b's z0 rewrites it. Nothing on a read-only open; nothing on a
 * host-managed zone either, which takes no write below its pointer -- there the cut cannot leave
 * this shape (a zone keeps a prefix), only damage can, and the reconcile replay asked for
 * rebuilds what the drive lost. A refused or failed write is handled as cs_open_segment's is.
 * Caller holds dev->lock, during the open's replay.
 */
static void rewrite_seg_header(cs_device *dev, uint64_t seg_no, uint64_t seq, uint32_t epoch,
			       uint64_t first_wseq)
{
	if (dev->read_only || dev->io->zoned == CS_ZONED_HOST_MANAGED)
		return;
	cs_seg_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_SEG_MAGIC, 8);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.seg_type = (uint8_t)CS_SEG_DATA;
	hdr.epoch = epoch;
	hdr.seg_no = seg_no;
	hdr.seg_seq = seq;
	hdr.first_wseq = first_wseq;
	hdr.opened_ns = iso_realtime_ns();
	hdr.dev_uuid = dev->geom.dev_uuid;
	cs_quarantine_stamp(dev, seg_no, &hdr);
	cs_seg_hdr_seal(&hdr);
	if (cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK)
		return;
	memset(dev->iobuf, 0, dev->geom.block_size);
	memcpy(dev->iobuf, &hdr, sizeof hdr);
	uint64_t first = cs_geom_seg_first_block(&dev->geom, seg_no);
	iso_err rc = cs_io_write(dev->io, dev->iobuf, dev->geom.block_size,
				 cs_geom_block_off(&dev->geom, first));
	if (rc != ISO_OK && !cs_host_refused(dev, rc, first, dev->geom.block_size,
					     "a segment header replay went past"))
		cs_fail(dev, rc, "writing back a segment header replay went past");
}

/* The segment `next_seg` that the SEGCLOSE at `close_block` of `seg_no` names has a header that
 * would not read, did not validate, or is another incarnation's (#396): `why`. Replay used to end
 * the chain there without moving the head, so the head stayed where the loaded root had put it --
 * behind every record the walk had just indexed -- and the next appends went over them. The header
 * is damage like any other: the log goes on at the first record of `next_seq` past it, if one with
 * the sequence after the close's lies within a record's reach, the segment's holes the quarantine
 * list's as for a head whose header will not read (#220), and `*at`, `*holes` and the sequence move
 * there. Otherwise false, and the log ends at the close: quietly when nothing of the incarnation
 * lies past the header -- the successor never began; a power cut can land the close and not the
 * header written before it, the roll flushes neither -- and said as a stop when something does. */
static bool replay_past_seg_header(cs_device *dev, uint64_t seg_no, uint64_t close_block,
				   uint64_t next_seg, uint64_t next_seq, iso_err why,
				   cs_holes *holes, uint64_t *at)
{
	if (!cs_quarantine_holes(dev, next_seg, holes))
		memset(holes, 0, sizeof *holes);
	const uint64_t nfirst = cs_geom_seg_first_block(&dev->geom, next_seg);
	const uint64_t want = dev->next_wseq; /* the first record's: the close's plus one */
	uint64_t cand = 0, wseq = 0;
	past_result r = find_successor(dev, next_seg, next_seq, holes, nfirst, want - 1, want - 1,
				       dev->walk_floor, dev->epoch_cap, UINT64_MAX, &cand, &wseq);
	char uuid[ISO_UUID_STR_LEN];
	iso_uuid_format(uuid, &dev->geom.dev_uuid);
	if (r == PAST_NOTHING) {
		/* The ordinary shape of a power cut in a roll, said as quietly as a torn tail. */
		LOG_INFO("chunkstore %s: replay: segment %llu, which the close at block %llu of segment "
			 "%llu names, has %s and no record of its own after it; the log ends at the "
			 "close, as it does when a power cut lands the close and not the header written "
			 "before it",
			 uuid, (unsigned long long)next_seg, (unsigned long long)close_block,
			 (unsigned long long)seg_no, seg_header_what(why));
		return false;
	}
	if (r != PAST_FOUND) {
		/* Something of the segment's incarnation is there and cannot be reached: a stop. */
		stopped_at(dev, false, next_seg, nfirst, seg_header_what(why), r, cand, wseq);
		/* The log ends at the close and the head goes over it: a block of the segment that
		 * would not read may hold its first records (replay_read_stop) when a record of the
		 * incarnation lies past it, and is free space when none does (replay_refused_end).
		 * The zone's pointer is not asked as a witness here: with the header not this
		 * incarnation's, it may be an older life's (#1567). On a drive with pointers
		 * the stop is cs_reconcile_head's damage stop all the same (replay_refused_end). */
		if (r == PAST_UNREAD)
			replay_refused_end(dev, next_seg, cand,
					   written_past_look(dev, next_seg, next_seq, holes, r,
							     nfirst, cand, want));
		return false;
	}
	uint64_t records = wseq - want; /* damaged ones between the header and the record found */
	dev->stats.log_damaged += records + 1;
	dev->stats.corrupt_reads += records + 1;
	dev->stats.log_damaged_block = nfirst;
	dev->stats.log_reconcile = 1;
	LOG_WARN("chunkstore %s: replay: segment %llu, which the close at block %llu of segment %llu "
		 "names, has %s; replay went on at block %llu, sequence %llu, past %llu damaged "
		 "record%s after it. Any chunk in those is missing on this device; the cluster "
		 "reconciles it (`isopool status` shows the reconcile job)",
		 uuid, (unsigned long long)next_seg, (unsigned long long)close_block,
		 (unsigned long long)seg_no, seg_header_what(why), (unsigned long long)cand,
		 (unsigned long long)wseq, (unsigned long long)records, records == 1 ? "" : "s");
	/* The close was the last record replay applied, so the floor is its epoch. */
	rewrite_seg_header(dev, next_seg, next_seq, dev->walk_floor, want - 1);
	dev->next_wseq = wseq;
	*at = cand;
	return true;
}

size_t cs_replay_window_bytes = 4 * ISO_MIB;

/*
 * The replay window (plan 3b-4-z8-a): the blocks of the segment being walked that one read
 * brought in, so a header and its payload cost no request of their own.
 *
 * Without it each chunk or tombstone record cost two reads, one after the other: its header's
 * block, then the whole record again to verify the payload's digest. A buffered descriptor hid
 * that behind the kernel's readahead; a host-managed drive is opened O_DIRECT (plan 3b-4-z8),
 * where nothing reads ahead, so each was a request at queue depth 1, and a 4 GiB tail of 4 KiB
 * objects (~1M reads, a missed revolution each) could outlast the OUT window on one drive.
 *
 * The buffer is the walk's own, not dev->iobuf: cs_read_rec_header, find_successor and
 * cs_iobuf_reserve reuse and reallocate that one under the walk. All fields are the walking
 * thread's, under dev->lock for the whole open.
 */
typedef struct {
	uint8_t *buf;	 /* block-aligned, `cap` blocks; NULL until the first fill */
	uint64_t cap;	 /* blocks the buffer holds */
	uint64_t first; /* the first block held */
	uint64_t n;	 /* blocks held from `first`; 0: nothing */
	bool off;	 /* a fill failed: per-record reads for the rest of the segment */
} replay_window;

static void window_init(replay_window *w, const cs_device *dev)
{
	uint64_t bs = dev->geom.block_size;
	memset(w, 0, sizeof *w);
	w->cap = ISO_MAX(1, cs_replay_window_bytes / bs);
}

static void window_free(replay_window *w)
{
	iso_aligned_free(w->buf);
	w->buf = NULL;
	w->n = 0;
}

/*
 * window_at
 *		The bytes of blocks [at, at + blocks) of segment `seg_no`, from the window, filling it
 *		from `at` when they are not all in it; NULL when the caller must read them itself.
 *
 * NULL for a record larger than the window, for one whose blocks a fill cannot reach -- it runs
 * past `seg_end` (the segment's written end) or into a hole, which only a torn or damaged record
 * does -- and once a fill has failed. The caller's own reads then judge the record exactly as
 * replay did before the window, so the damage handling (#221), its counters and its words do not
 * depend on it. A failed fill is deliberately not noted as a read error: when the block still
 * refuses, the per-record read that follows finds it and notes it, once. Windowing stays off
 * for the rest of the segment, so a bad block ahead costs one failed fill and not one per record.
 * NOTE: a fill that fails once and whose record reads then succeed -- a transient error, or one
 * in the free space past the log's end on a device that is not zoned -- is counted by the backend
 * alone, in the stats' read_errors (the READ column an operator watches for a drive starting to
 * flake), and not in dev->read_errors or on the defect map, where every replay read went before
 * the window. The fill cannot say which of its blocks failed, and noting it would fail a strict
 * device over free space or set aside a place that reads (#1287, accepted in plan
 * 3b-4-z8-a; test defect_map_a_replay_window_s_failed_fill_is_counted_but_not_damage).
 *
 * The pointer is valid until the next call. A fill never reads at or above `seg_end`, and stops
 * at the first hole starting inside it: holes are never read, as in find_successor.
 */
static const uint8_t *window_at(replay_window *w, cs_device *dev, uint64_t at, uint64_t blocks,
				uint64_t seg_end, const cs_holes *holes)
{
	const uint64_t bs = dev->geom.block_size;
	if (w->n && at >= w->first && at + blocks <= w->first + w->n)
		return w->buf + (at - w->first) * bs;
	if (w->off || blocks > w->cap || at >= seg_end)
		return NULL;

	uint64_t n = ISO_MIN(w->cap, seg_end - at);
	for (unsigned i = 0; i < holes->n; i++)
		if (holes->run[i].first > at && holes->run[i].first - at < n)
			n = holes->run[i].first - at;
	if (blocks > n)
		return NULL;

	if (!w->buf)
		w->buf = iso_aligned_alloc(bs, (size_t)(w->cap * bs));
	w->n = 0;
	if (cs_io_read(dev->io, w->buf, (size_t)(n * bs), cs_geom_block_off(&dev->geom, at)) !=
	    ISO_OK) {
		w->off = true;
		return NULL;
	}
	w->first = at;
	w->n = n;
	return w->buf;
}

/* Replay one segment from `start_block`. Returns the block after the last valid record, and sets
 * `*next_seg`/`*next_seq`, and `*close_block` to the SEGCLOSE's own block, when the segment ended
 * with one.
 *
 * Headers and payloads are read through the replay window above, a few MiB at a time; a record
 * the window cannot serve is read on its own, as every record once was. */
static iso_err replay_segment(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
			      uint64_t start_block, const cs_holes *holes, uint64_t *end_block,
			      bool *chained, uint64_t *next_seg, uint64_t *next_seq,
			      uint64_t *close_block)
{
	/* Nothing above a zone's write pointer was written in the zone's life. A reformat resets
	 * every zone and leaves the bytes of the last life above the pointers, whose records carry
	 * the same first incarnation and sequence a fresh log starts with: walked, they were indexed
	 * as chunks, and their close sent the head to a block below the pointer, where the drive
	 * refuses every write. */
	uint64_t seg_end = written_end(dev, seg_no);
	uint64_t at = cs_holes_skip(holes, start_block);
	*chained = false;

	replay_window win;
	window_init(&win, dev);

	while (at < seg_end) {
		cs_rec_header h;
		iso_err rc;
		/* The header's block, from the window or read alone; what a segment close's payload
		 * is taken from below. */
		const uint8_t *hblk = window_at(&win, dev, at, 1, seg_end, holes);
		if (hblk) {
			rc = cs_parse_rec_header(dev, at, hblk, &h, seg_seq);
		} else {
			rc = cs_read_rec_header(dev, at, &h, seg_seq);
			hblk = dev->iobuf;
		}
		if (rc == ISO_ERR_NOTFOUND) {
			/* No record here, or one of another incarnation: the end, even where a drive
			 * lost this one write and kept the ones after it -- which is said (P1m-13). */
			replay_saw_lost(dev, seg_no, seg_seq, holes, at);
			break;
		}
		if (rc != ISO_OK) {
			/* Damage, of a length nobody can read: the walk goes on only if the log
			 * does (#221). */
			win.n = 0;
			if (replay_past(dev, seg_no, seg_seq, holes, at, damage_what(rc, false),
					read_refused(rc), &at))
				continue;
			break;
		}

		/* The sequence must be contiguous. A record with another wseq was left here before
		 * the head last moved, so it is not durable either. */
		if (h.wseq != dev->next_wseq)
			break;
		/* And of the open the walk has reached or a later one (17i-6b-iii, #223). A record
		 * with the right sequence can still have been left here before the head last moved:
		 * a crash lost the record before it and the next open wrote over that one's place,
		 * as long as it was, with the same sequence. It is older than the records it
		 * follows, and the end, as a gap is. So is one above any epoch an open could have
		 * written past the root's head: not a record of this log. */
		if (!replay_epoch_ok(dev, h.epoch))
			break;
		dev->walk_floor = h.epoch;
		if (h.epoch > dev->epoch_max)
			dev->epoch_max = h.epoch;

		uint64_t blocks = cs_rec_blocks(h.payload_len, dev->geom.block_size);
		uint64_t past = cs_holes_skip(holes, at + blocks);

		if ((h.rec_type == CS_REC_CHUNK || h.rec_type == CS_REC_TOMB) && at + blocks > seg_end)
			break; /* torn by the pointer: see below */
		if (h.rec_type == CS_REC_CHUNK || h.rec_type == CS_REC_TOMB) {
			/*
			 * A record that reaches above its zone's write pointer (the check above) is
			 * a torn tail by the pointer alone, and is not read: what a read above a
			 * pointer returns is the drive's choice -- zeroes, stale bytes or an error
			 * -- and the walk's end must not depend on which, or on whether a read
			 * failed this time (review of z6a, round 2, G1).
			 *
			 * Verify the payload before trusting it: a torn write leaves a valid header
			 * in front of an incomplete payload, and the digest is what catches it -- as
			 * it catches a tombstone whose ids rotted, which would delete the wrong
			 * chunks. Either one may be a record the log goes on past (#221). */
			iso_err prc = ISO_OK;
			const uint8_t *rec = window_at(&win, dev, at, blocks, seg_end, holes);
			if (!rec) {
				size_t padded = (size_t)blocks * dev->geom.block_size;
				if (cs_iobuf_reserve(dev, padded) != ISO_OK)
					break;
				prc = cs_io_read(dev->io, dev->iobuf, padded,
						 cs_geom_block_off(&dev->geom, at));
				if (prc != ISO_OK)
					cs_note_read_error(dev, prc, "reading a record during replay",
							   cs_geom_block_off(&dev->geom, at), padded, 0);
				rec = dev->iobuf;
			}
			if (prc == ISO_OK) {
				iso_hash got;
				iso_hash_buf(&got, rec + CS_REC_HDR_SIZE, h.payload_len);
				if (memcmp(got.b, h.hash, ISO_HASH_LEN) != 0)
					prc = ISO_ERR_CORRUPT;
			}
			if (prc != ISO_OK) {
				win.n = 0;
				if (replay_past_payload(dev, seg_no, seg_seq, holes, at, past,
							damage_what(prc, true), read_refused(prc),
							&at))
					continue;
				break;
			}
			if (h.rec_type == CS_REC_CHUNK)
				cs_apply_chunk(dev, &h, at, seg_no);
			else
				apply_tomb(dev, &h, rec + CS_REC_HDR_SIZE);
		} else if (h.rec_type == CS_REC_SEGCLOSE) {
			/* Its payload is in the block the header was read from -- a header and 64
			 * bytes fit the smallest block -- so it is not read again: a header that read
			 * is a payload that read. */
			ISO_STATIC_ASSERT(CS_REC_HDR_SIZE + sizeof(cs_segclose_payload) <=
						  CS_MIN_BLOCK_SIZE,
					  "a segment-close record must fit one block");
			cs_segclose_payload close;
			memcpy(&close, hblk + CS_REC_HDR_SIZE, sizeof close);

			dev->next_wseq = h.wseq + 1;
			*close_block = at;
			at = past;

			if (cs_geom_seg_ok(&dev->geom, close.next_seg_no)) {
				*chained = true;
				*next_seg = close.next_seg_no;
				*next_seq = close.next_seg_seq;
			}
			break;
		}

		dev->next_wseq = h.wseq + 1;
		/* The same step the writer took. In practice the skip finds nothing here: a record
		 * never overlaps a hole, and one that would have straddled a hole was preceded by a
		 * padding record that already reaches over it. It is applied anyway because it is
		 * the rule -- the writer applies it at exactly this point, and a walk that stopped
		 * agreeing with the writer about where records are would not fail loudly, it would
		 * quietly report the rest of the segment as empty. */
		at = past;
	}

	window_free(&win);
	*end_block = at;
	return ISO_OK;
}

/*
 * bridge_past_header
 *		The header of the fresh head a bridge names would not read or validate (`why`): where
 *		the log goes on past it, as replay_past_seg_header does for a SEGCLOSE's successor.
 *
 * The bridge root was written only after that header was flushed (cs_reconcile.c's fresh_head),
 * so a header that will not read now is damage the header took since -- a rotten sector -- and
 * records acknowledged after the bridge may lie behind it, each with its own CRC, sequence and
 * incarnation. Falling through to "the walk ends at the torn zone" here took a second fresh head
 * and left every one of them out of the index, the zone they were in FREE (review of z6a, F2).
 *
 * PAST_FOUND: `*nat`, `*wseq` and `*nholes` are the first record's past the header, which the walk
 * goes on at. PAST_NOTHING: nothing of the incarnation lies past the header, so nothing was
 * written there after the bridge and the caller may try an older entry or end the walk at the
 * bridge's end -- a fresh head taken then loses nothing. Anything else: something of the
 * incarnation is there and cannot be reached; the walk's stop is recorded at the header, which
 * leaves the open read-only (CS_HEAD_DAMAGE_STOP) instead of bridging over it.
 */
static past_result bridge_past_header(cs_device *dev, const cs_bridge_entry *b, iso_err why,
				      cs_holes *nholes, uint64_t *nat, uint64_t *wseq)
{
	if (!cs_quarantine_holes(dev, b->next_seg_no, nholes))
		memset(nholes, 0, sizeof *nholes);
	const uint64_t nfirst = cs_geom_seg_first_block(&dev->geom, b->next_seg_no);
	const uint64_t want = b->next_wseq;
	uint64_t cand = 0, found = 0;
	past_result r = find_successor(dev, b->next_seg_no, b->next_seg_seq, nholes, nfirst,
				       want - 1, want - 1, dev->walk_floor, dev->epoch_cap,
				       UINT64_MAX, &cand, &found);
	if (r == PAST_NOTHING)
		return r;
	if (r != PAST_FOUND) {
		stopped_at(dev, false, b->next_seg_no, nfirst, seg_header_what(why), r, cand, found);
		return r;
	}
	uint64_t records = found - want;
	dev->stats.log_damaged += records + 1;
	dev->stats.corrupt_reads += records + 1;
	dev->stats.log_damaged_block = nfirst;
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: replay: segment %llu, the fresh head a bridge from block %llu of "
		 "segment %llu names, has %s; replay went on at block %llu, sequence %llu, past %llu "
		 "damaged record%s after it. Any chunk in those reads as missing on this device "
		 "until the cluster rebuilds it from parity: run `isopool scrub`",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)b->next_seg_no,
		 (unsigned long long)b->end_block, (unsigned long long)b->seg_no,
		 seg_header_what(why), (unsigned long long)cand, (unsigned long long)found,
		 (unsigned long long)records, records == 1 ? "" : "s");
	*nat = cand;
	*wseq = found;
	return r;
}

/*
 * replay_bridge
 *		Whether the walk that ended in `seg_no`, incarnation `seg_seq`, at `end` goes on across a
 *		bridge of the loaded root (plan 3b-4-z6a), and where.
 *
 * Only on a device with CS_FEAT_INCOMPAT_BRIDGE, only on an exact match of segment, incarnation
 * and block -- a walk that ends anywhere else in the segment reached something the open that
 * wrote the bridge did not, and goes no further -- and only into a header that validates with the
 * incarnation the bridge names, as a SEGCLOSE's successor is checked; a header that will not read
 * or validate is walked past (bridge_past_header). The newest matching entry that leads somewhere
 * wins: an open that found nothing past its fresh head's header adds another for the same end. A
 * stop recorded past such a header returns false and leaves the open read-only. On true fills the successor, its incarnation, its holes, the sequence its first
 * record carries and its first record's block.
 */
static bool replay_bridge(cs_device *dev, uint64_t seg_no, uint64_t seg_seq, uint64_t end,
			  uint64_t *next_seg, uint64_t *next_seq, cs_holes *nholes, uint64_t *wseq,
			  uint64_t *nat)
{
	if (!(dev->sb.feature_incompat & CS_FEAT_INCOMPAT_BRIDGE))
		return false;
	for (uint32_t i = dev->n_bridge; i-- > 0;) {
		const cs_bridge_entry *b = &dev->bridge[i];
		if (b->seg_no != seg_no || b->seg_seq != seg_seq || b->end_block != end)
			continue;
		uint64_t nfirst = cs_geom_seg_first_block(&dev->geom, b->next_seg_no);
		if (cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK)
			return false;
		/* Nothing written in that zone reads as a header that is not there: the read a
		 * drive would refuse is not made, and a zone gone OFFLINE ends the walk the same. */
		iso_err rc = written_end(dev, b->next_seg_no) <= nfirst
				     ? ISO_ERR_NOTFOUND
				     : cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
						  cs_geom_block_off(&dev->geom, nfirst));
		cs_seg_header sh;
		if (rc == ISO_ERR_NOTFOUND) {
			/* (the walk past a header, below, finds nothing in an unwritten zone) */
		} else if (rc != ISO_OK) {
			cs_note_read_error(dev, rc, "reading the header a bridge leads to during replay",
					   cs_geom_block_off(&dev->geom, nfirst), dev->geom.block_size,
					   0);
		} else {
			memcpy(&sh, dev->iobuf, sizeof sh);
			rc = cs_validate_seg_header(&sh, &dev->geom, b->next_seg_no);
			/* A header that validates as another incarnation is a zone reset and written
			 * again since the bridge (GC freed it once a full checkpoint dropped the
			 * entry): a reset erased all the bridge led to, so there is nothing to walk
			 * past and the entry is spent. */
			if (rc == ISO_OK && sh.seg_seq != b->next_seg_seq)
				continue;
		}
		if (rc == ISO_OK) {
			cs_holes_from_header(nholes, &sh, &dev->geom, b->next_seg_no);
			*wseq = b->next_wseq;
			*nat = nfirst + 1;
		} else {
			past_result r = bridge_past_header(dev, b, rc, nholes, nat, wseq);
			if (r == PAST_NOTHING)
				continue;
			if (r != PAST_FOUND)
				return false;
		}
		*next_seg = b->next_seg_no;
		*next_seq = b->next_seg_seq;
		return true;
	}
	return false;
}

/*
 * follow_bridge
 *		Go on into the successor a bridge named (replay_bridge found it): the walk's segment,
 *		incarnation, holes and block become the successor's, and the sequence the bridge spent.
 *
 * A damage stop the walk recorded before it is behind the bridge: the open that wrote the bridge
 * judged it a torn tail, with nothing written past it, so nothing past it is missing.
 */
static void follow_bridge(cs_device *dev, uint64_t bseg, uint64_t bseq, const cs_holes *bholes,
			  uint64_t bwseq, uint64_t bat, uint64_t *seg, uint64_t *seq, cs_holes *holes,
			  uint64_t *at)
{
	char uuid[ISO_UUID_STR_LEN];
	LOG_DEBUG("chunkstore %s replay: bridge from segment %llu to segment %llu",
		  iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)*seg,
		  (unsigned long long)bseg);
	if (bwseq > dev->next_wseq)
		dev->next_wseq = bwseq;
	dev->stats.log_damage_stop_block = 0;
	cs_segtab_set_type(&dev->segtab, bseg, CS_SEG_DATA, bseq);
	*holes = *bholes;
	*seg = bseg;
	*seq = bseq;
	*at = bat;
	if (bseq >= dev->next_seg_seq)
		dev->next_seg_seq = bseq + 1;
}

iso_err cs_replay(cs_device *dev, char *err, size_t errsize)
{
	uint64_t seg = dev->head_seg;
	uint64_t seq = dev->head_seg_seq;
	uint64_t at = dev->head_next_block;
	uint64_t segments = 0;

	/* The head is a data segment by definition. A checkpoint written before any data reached
	 * the device records no segment table at all, so say so explicitly rather than leaving the
	 * head marked free -- which would let the allocator hand it out again. */
	if (cs_geom_seg_ok(&dev->geom, seg) && dev->segtab.seg[seg].seg_type != CS_SEG_DATA)
		cs_segtab_set_type(&dev->segtab, seg, CS_SEG_DATA, seq);

	/* The head's holes are its own header's, as every other segment's are below (#220, found in
	 * the review of #213): the header is what its writer stepped over. The quarantine list the
	 * checkpoint just restored is what the header was stamped from, but it also names an extent
	 * retired since, which takes effect here only if the log could not roll off it -- and then
	 * records lie on it. The list only when the header cannot be read or does not validate, as
	 * it was before. */
	cs_holes holes;
	if (!cs_geom_seg_ok(&dev->geom, seg) || !cs_seg_holes_read(dev, seg, seq, &holes)) {
		if (!cs_quarantine_holes(dev, seg, &holes))
			memset(&holes, 0, sizeof holes);
	}

	for (;;) {
		/* A segment whose header does not match what we expect ends the chain. */
		uint64_t end = at;
		bool chained = false;
		uint64_t next_seg = 0, next_seq = 0, close_block = 0;

		iso_err rc = replay_segment(dev, seg, seq, at, &holes, &end, &chained, &next_seg,
					    &next_seq, &close_block);
		if (rc != ISO_OK) {
			if (err)
				snprintf(err, errsize, "replay failed in segment %llu: %s",
					 (unsigned long long)seg, iso_strerr(rc));
			return rc;
		}
		segments++;

		uint64_t used = end - cs_geom_seg_first_block(&dev->geom, seg);
		cs_segtab_set_used(&dev->segtab, seg, (uint32_t)used);

		cs_holes bholes;
		uint64_t bseg, bseq, bwseq, bat;
		if (!chained && replay_bridge(dev, seg, seq, end, &bseg, &bseq, &bholes, &bwseq, &bat)) {
			/* The open that found this zone's pointer above where the walk ends went on in
			 * a fresh zone (plan 3b-4-z6a), its first record at the sequence it spent past
			 * a torn header that may carry the one the walk would take next. */
			follow_bridge(dev, bseg, bseq, &bholes, bwseq, bat, &seg, &seq, &holes, &at);
			if (segments > dev->geom.segment_count)
				goto loops;
			continue;
		}

		if (!chained) {
			dev->head_seg = seg;
			dev->head_seg_seq = seq;
			dev->head_next_block = end;
			/* And the writer steps over the same holes from here on. Only opening a
			 * segment used to set them, so after a reopen the head had none: appends
			 * went straight across a retired extent, and one that straddled it was a
			 * record the next replay -- which does step over it -- could not reach,
			 * with everything synced after it (#220). */
			dev->head_holes = holes;
			break;
		}

		/* Follow the chain, but only into a segment whose header agrees it is the one the
		 * SEGCLOSE named -- otherwise a stale SEGCLOSE could send replay into live data. */
		cs_seg_header sh;
		iso_err hrc = cs_iobuf_reserve(dev, dev->geom.block_size);
		if (hrc != ISO_OK) {
			if (err)
				snprintf(err, errsize, "replay could not follow segment %llu: %s",
					 (unsigned long long)seg, iso_strerr(hrc));
			return hrc;
		}
		uint64_t nfirst = cs_geom_seg_first_block(&dev->geom, next_seg);
		uint64_t nat = nfirst + 1;
		/* A close whose successor's zone is still at its start: the roll wrote the close and
		 * not the header, as a power cut leaves it. There is nothing to read, and a drive
		 * would refuse the read and count it (#1396). An OFFLINE zone answers the same:
		 * what the log wrote there is the reconcile's (cs_zonebad.c). */
		hrc = written_end(dev, next_seg) <= nfirst
			      ? ISO_ERR_NOTFOUND
			      : cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
					   cs_geom_block_off(&dev->geom, nfirst));
		if (hrc == ISO_ERR_NOTFOUND) {
			/* (replay_past_seg_header below ends the log at the close, quietly) */
		} else if (hrc != ISO_OK) {
			cs_note_read_error(dev, hrc, "reading a segment header during replay",
					   cs_geom_block_off(&dev->geom, nfirst), dev->geom.block_size, 0);
		} else {
			memcpy(&sh, dev->iobuf, sizeof sh);
			hrc = cs_validate_seg_header(&sh, &dev->geom, next_seg);
			/* The roll stamps the successor's header and the close that names it
			 * from one dev->epoch, and the close is the last record applied, so its
			 * epoch is the walk's floor. A header of the named sequence and another
			 * epoch is an earlier incarnation's: a #1132 cut stranded the segment at
			 * that sequence, a later open rolled into it again at the same sequence,
			 * and a #1131 cut kept the new close and lost the new header. Taken as
			 * valid, the head would stay under a header the scan's rewind rule skips,
			 * and every record appended there would be outside what a scan walks
			 * (#1371, plan 3b-9). The header's first_wseq cannot tell the two
			 * apart: the later close reuses the lost close's sequence. */
			if (hrc == ISO_OK &&
			    (sh.seg_seq != next_seq || sh.epoch != dev->walk_floor))
				hrc = ISO_ERR_NOTFOUND;
		}
		cs_holes nholes;
		if (hrc == ISO_OK) {
			/* From here the holes come from the segment's own header, which is the copy
			 * a rebuild would use too -- so the walk is the same with a checkpoint or
			 * without. */
			cs_holes_from_header(&nholes, &sh, &dev->geom, next_seg);
		} else if (!replay_past_seg_header(dev, seg, close_block, next_seg, next_seq, hrc,
						   &nholes, &nat)) {
			if (replay_bridge(dev, seg, seq, close_block, &bseg, &bseq, &bholes, &bwseq,
					  &bat)) {
				/* #398 after its repair: the successor's header was lost, and the
				 * open that found the pointer above the close went on in a fresh
				 * zone. The lost successor's incarnation stays spent. */
				cs_segtab_set_used(&dev->segtab, seg,
						   (uint32_t)(close_block -
							      cs_geom_seg_first_block(&dev->geom,
										      seg)));
				if (next_seq >= dev->next_seg_seq)
					dev->next_seg_seq = next_seq + 1;
				follow_bridge(dev, bseg, bseq, &bholes, bwseq, bat, &seg, &seq,
					      &holes, &at);
				if (segments > dev->geom.segment_count)
					goto loops;
				continue;
			}
			/* The log ends at the close, and the next record takes its place and its
			 * sequence -- never the loaded root's head, behind what was just indexed. The
			 * successor's incarnation is spent, so no later one reuses its number. */
			dev->head_seg = seg;
			dev->head_seg_seq = seq;
			dev->head_next_block = close_block;
			dev->head_holes = holes;
			/* The next record takes the close's sequence -- except on a host-managed
			 * zone, where the close stays on the platter under the pointer and is never
			 * written over: the head is moved to a fresh zone (cs_reconcile_head), and
			 * two records on the media must never share a sequence, or a full scan's
			 * index would differ from replay's (plan 3b-4-z6a). */
			if (dev->io->zoned != CS_ZONED_HOST_MANAGED)
				dev->next_wseq--;
			cs_segtab_set_used(&dev->segtab, seg,
					   (uint32_t)(close_block -
						      cs_geom_seg_first_block(&dev->geom, seg)));
			if (next_seq >= dev->next_seg_seq)
				dev->next_seg_seq = next_seq + 1;
			break;
		}

		cs_segtab_set_type(&dev->segtab, next_seg, CS_SEG_DATA, next_seq);
		holes = nholes;
		seg = next_seg;
		seq = next_seq;
		at = nat;

		if (seq >= dev->next_seg_seq)
			dev->next_seg_seq = seq + 1;
		if (segments > dev->geom.segment_count)
			goto loops;
	}

	dev->durable_wseq = dev->next_wseq ? dev->next_wseq - 1 : 0;
	cs_segtab_recount(&dev->segtab);
	dev->open_replay_segments = segments;

	/* Before cs_open writes anything -- the epoch, the head's header, a checkpoint -- all of which
	 * a read-only open skips (replay_read_stop). */
	if (dev->stats.log_read_stop && !dev->read_only) {
		char uuid[ISO_UUID_STR_LEN];
		dev->read_only = true;
		LOG_ERR("chunkstore %s: replay ended where the disk would not read (block %llu), so "
			"it cannot tell whether an acknowledged record is there; the device opens "
			"read-only, serving what it holds and taking no writes, so nothing goes over "
			"it. Restart the node to walk the log again: a read that succeeds then opens it "
			"for writing with nothing lost. If it fails at every start, give the device up: "
			"stop the node, run `isopool offline -f <dev>` once `isopool status` shows it "
			"DOWN, and start the node, so the cluster rebuilds what it held on other "
			"devices; then replace or format the disk (#1233)",
			iso_uuid_format(uuid, &dev->geom.dev_uuid),
			(unsigned long long)dev->stats.log_damage_stop_block);
	}

	LOG_DEBUG("chunkstore replay: %llu segments, head now segment %llu block %llu, wseq %llu",
		  (unsigned long long)segments, (unsigned long long)dev->head_seg,
		  (unsigned long long)dev->head_next_block, (unsigned long long)dev->next_wseq);
	return ISO_OK;

loops:
	/* A cycle in the chain, of closes or of bridges: refuse to loop forever on a corrupt
	 * device. */
	if (err)
		snprintf(err, errsize,
			 "segment chain loops after %llu segments; "
			 "run `cs_tool rebuild` to reconstruct from a full scan",
			 (unsigned long long)segments);
	return ISO_ERR_CORRUPT;
}

/* ------------------------------------------------------------------ full rebuild
 *
 * When both checkpoint roots are unreadable -- or the collector took the device off replay (#214,
 * plan 26s) -- there is nothing to replay *from*, so every segment is scanned instead.
 *
 * The scan reads the data segments in the order they were opened (`seg_seq`), each record once, and
 * applies each one where it falls in the order the device wrote them: by the epoch of the open that
 * wrote it, then by the place of its segment in the walk, then by its place in the segment
 * (17i-6b-iv, #226). Within one open that is the order of its writes -- it appends to one segment
 * at a time, each a higher incarnation than the last, and the collector's copies are ordinary
 * appends at the head -- and every open writes under a higher epoch than every open before it. So
 * the newest record of a chunk wins, and a delete holds unless a later put of the same id follows
 * it: the scan ends where replay would have. (The first scan went by segment number and applied
 * chunks only, which could keep an older copy, and brought back every deleted chunk whose record
 * survived. The second went by segment: a segment an earlier crash stranded whole -- its
 * segment-close lost, its incarnation taken again by the next open, or simply higher than the head
 * the next open continued in place -- was applied after the later open's records, and its
 * tombstone deleted a chunk put again since and acknowledged, #226.)
 *
 * Within a segment the walk takes records only at or above the epoch it has reached, from the
 * segment header's up (17i-6b-iii, #223): a record below it was stranded there by an earlier crash
 * and the writes since end where it lies. And none more than CS_SCAN_EPOCH_REACH past the highest
 * epoch any segment header holds, nor with a sequence more than CS_SCAN_WSEQ_REACH past the highest
 * `first_wseq` one holds (17i-6b-v, #228), which is the end too. On a device without epochs every
 * record is of epoch 0, the order is the walk's, and it scans exactly as before -- #226 included.
 *
 * What it cannot do is apply a tombstone the collector has already freed: a delete whose
 * tombstone's segment was collected while the deleted chunk's record survives elsewhere comes back.
 * That is why the metadata service runs orphan GC: a chunk nothing references is removed there, so
 * a resurrection costs space until the next sweep rather than returning deleted data to a client.
 */

typedef struct {
	uint64_t seq;
	uint64_t seg;
	uint32_t epoch; /* its header's: no record the walk takes there is older */
} rebuild_seg;

/*
 * seg_holds_its_record
 *		Whether segment `seg_no`, of incarnation `seg_seq`, holds a record of its own: the first
 *		block past its header and its holes validates as a record of that incarnation.
 *
 * The rebuild's rewind rule (plan 3b-9) counts, and says, only such a segment as one a cut left
 * past a rewind. A segment opened ahead of need (plan 3b z0) by an open that never rolled into
 * it holds its header alone; when a later open went on writing in the segment before it, the
 * rule frees it all the same, which loses nothing, but saying a power cut left it would be false
 * at every such scan of a healthy log (#1527). A block past the segment's end or at or past a
 * zone's write pointer, a read that fails, and a block that holds a record of an earlier
 * incarnation (stale bytes a release left) all say no.
 *
 * Uses dev->iobuf. Rebuild path; no lock beyond the open's.
 *
 * XXX: a segment a cut did leave whose first record rotted is not counted either. It is freed
 * the same; only the warning's count is short.
 */
static bool seg_holds_its_record(cs_device *dev, uint64_t seg_no, uint64_t seg_seq)
{
	const cs_geom *g = &dev->geom;
	uint64_t first = cs_geom_seg_first_block(g, seg_no);
	if (cs_iobuf_reserve(dev, g->block_size) != ISO_OK ||
	    cs_io_read(dev->io, dev->iobuf, g->block_size, cs_geom_block_off(g, first)) != ISO_OK)
		return false;
	cs_seg_header sh;
	memcpy(&sh, dev->iobuf, sizeof sh);
	cs_holes holes;
	cs_holes_from_header(&holes, &sh, g, seg_no);
	uint64_t at = cs_holes_skip(&holes, first + 1);
	if (at >= cs_geom_seg_end_block(g, seg_no))
		return false;
	uint64_t wp = 0;
	if (cs_io_zone_wp(dev->io, cs_geom_block_off(g, first), &wp) == ISO_OK &&
	    wp / g->block_size <= at)
		return false;
	if (cs_io_read(dev->io, dev->iobuf, g->block_size, cs_geom_block_off(g, at)) != ISO_OK)
		return false;
	cs_rec_header h;
	memcpy(&h, dev->iobuf, sizeof h);
	return cs_validate_rec_header(&h, g, seg_no, at, seg_seq) == ISO_OK;
}

static int rebuild_seg_cmp(const void *a, const void *b)
{
	const rebuild_seg *x = a, *y = b;
	if (x->seq != y->seq)
		return x->seq < y->seq ? -1 : 1;
	return x->seg < y->seg ? -1 : x->seg > y->seg ? 1 : 0;
}

/* Where along a segment's walk the epoch of the records it took rose: a record from `block` on, up
 * to the next run's, carries `epoch`. One a segment, almost always. */
typedef struct {
	uint64_t block;
	uint32_t epoch;
} scan_run;

/* The scan's order (17i-6b-iv). Each record is applied by "the newest wins" rather than in the
 * order the walk meets it, so the walk keeps reading the device as it always did -- segment by
 * segment, each block once -- and only what it must compare is kept: the epoch of each indexed
 * record, found from its block, and of a tombstone a record walked later could be older than.
 *
 * Only the epochs are compared. A record the walk met before the one in hand lies at an earlier
 * place in the order, so of two of the same epoch the one in hand is the later; and in the segment
 * being walked no earlier record carries a higher epoch than the one in hand, which the walk's
 * floor sees to. */
typedef struct {
	uint32_t *place;     /* by segment number: its place in the walk */
	uint32_t *later_min; /* by place: the lowest header epoch of the segments walked after it */
	uint64_t *first_run; /* by place: its first run; one more place, the end of the last */
	scan_run *runs;
	uint64_t n_runs, cap_runs;
	uint64_t cur; /* the place of the segment being walked */
	/* A tombstone a segment walked later may hold an older record of: its id and the highest
	 * epoch it was deleted under (`blk`). Kept only while one could follow -- none on a device
	 * whose opens never left a segment out of order. */
	cs_index tombs;
	uint64_t reordered; /* records applied otherwise than in the walk's order */
} scan_order;

static void scan_order_init(scan_order *so, const cs_device *dev, const rebuild_seg *order,
			    uint64_t n)
{
	memset(so, 0, sizeof *so);
	uint64_t segs = dev->geom.segment_count ? dev->geom.segment_count : 1;
	so->place = iso_xcalloc((size_t)segs, sizeof *so->place);
	so->later_min = iso_xmalloc((size_t)(n ? n : 1) * sizeof *so->later_min);
	so->first_run = iso_xcalloc((size_t)n + 1, sizeof *so->first_run);
	so->cap_runs = n + 1;
	so->runs = iso_xmalloc((size_t)so->cap_runs * sizeof *so->runs);
	uint32_t later = UINT32_MAX;
	for (uint64_t i = n; i-- > 0;) {
		so->place[order[i].seg] = (uint32_t)i;
		so->later_min[i] = later;
		if (order[i].epoch < later)
			later = order[i].epoch;
	}
	cs_index_init(&so->tombs, 0, 0);
}

static void scan_order_free(scan_order *so)
{
	free(so->place);
	free(so->later_min);
	free(so->first_run);
	free(so->runs);
	cs_index_destroy(&so->tombs);
}

/* The walk of the segment at place `p` begins. */
static void scan_segment(scan_order *so, uint64_t p)
{
	so->cur = p;
	so->first_run[p] = so->first_run[p + 1] = so->n_runs;
}

/* The walk took a record of `epoch` at `block` of the segment at place `cur`. */
static void scan_took(scan_order *so, uint64_t block, uint32_t epoch)
{
	if (so->n_runs > so->first_run[so->cur] && so->runs[so->n_runs - 1].epoch == epoch)
		return;
	if (so->n_runs == so->cap_runs) {
		so->cap_runs *= 2;
		so->runs = iso_xrealloc(so->runs, (size_t)so->cap_runs * sizeof *so->runs);
	}
	so->runs[so->n_runs++] = (scan_run){ .block = block, .epoch = epoch };
	so->first_run[so->cur + 1] = so->n_runs;
}

/* Whether a record of `epoch` in the segment being walked comes after the record the index holds
 * at `blk` -- which the walk took, in this segment or one walked before it. */
static bool scan_follows(const cs_device *dev, const scan_order *so, uint32_t epoch, uint64_t blk)
{
	uint64_t seg = 0;
	(void)cs_geom_seg_of_block(&dev->geom, blk, &seg);
	uint64_t p = so->place[seg];
	/* The epoch of the run the block lies in: the last that starts at or before it. */
	uint64_t lo = so->first_run[p], hi = so->first_run[p + 1];
	while (hi - lo > 1) {
		uint64_t mid = lo + (hi - lo) / 2;
		if (so->runs[mid].block <= blk)
			lo = mid;
		else
			hi = mid;
	}
	return epoch >= so->runs[lo].epoch;
}

/* Whether a tombstone of `id` that `so` remembers comes after a record of `epoch` in the segment
 * being walked. */
static bool scan_tomb_follows(const scan_order *so, const cs_chunk_id *id, uint32_t epoch)
{
	uint64_t te;
	uint32_t unused;
	return cs_index_get(&so->tombs, id, &te, &unused) && te > epoch;
}

/* A chunk record the scan took, applied unless a record it already applied for the same id comes
 * after it: a put of an open since, or a delete. */
static void scan_chunk(cs_device *dev, scan_order *so, const cs_rec_header *h, uint64_t block,
		       uint64_t seg_no)
{
	uint64_t blk;
	uint32_t len;
	bool older = cs_index_get(&dev->index, &h->id, &blk, &len)
			     ? !scan_follows(dev, so, h->epoch, blk)
			     : scan_tomb_follows(so, &h->id, h->epoch);
	if (older) {
		so->reordered++;
		return;
	}
	cs_apply_chunk(dev, h, block, seg_no);
}

/* A tombstone the scan took: each id it names is deleted unless the index holds it from a record
 * that comes after the tombstone. Remembered, when a segment still to walk may hold a record older
 * than it -- its epoch above the lowest header epoch among them -- so that record, a put, is not
 * applied after it. */
static void scan_tomb(cs_device *dev, scan_order *so, const cs_rec_header *h,
		      const uint8_t *payload)
{
	uint32_t n = cs_tomb_id_count(h->payload_len);
	bool remember = h->epoch > so->later_min[so->cur], reordered = false;
	for (uint32_t i = 0; i < n; i++) {
		cs_chunk_id id = tomb_id(payload, i);
		uint64_t blk;
		uint32_t len;
		if (cs_index_get(&dev->index, &id, &blk, &len)) {
			if (!scan_follows(dev, so, h->epoch, blk)) {
				/* Put again by a later open: this delete came before it, and that put
				 * outranks anything this tombstone would. */
				reordered = true;
				continue;
			}
			drop_chunk(dev, &id, blk, len);
		}
		/* A put that fails is a map that could not grow, which the index says as it fails
		 * (index_grow) -- as a put into the device's own index during the scan is. */
		uint64_t te;
		uint32_t unused;
		if (remember && (!cs_index_get(&so->tombs, &id, &te, &unused) || h->epoch > te))
			(void)cs_index_put(&so->tombs, &id, h->epoch, 0);
	}
	/* Counted a record, as a chunk record is, however many of its ids were put again since. */
	so->reordered += reordered;
}

/*
 * scan_step_past_held
 *		Start the log above anything the zones this scan held can carry (plan 3b-4-z5,
 *		#1390).
 *
 * The scan raises next_wseq and epoch_max from the records it parses, and a held zone's it does not
 * parse. Written from there, a new record would rank below the older one the release finds behind
 * the rotted header, and take that one's rank again (#223, #226). So the jump is made here, before
 * anything is written; the release comes too late, and the live head's sequence must not have a gap
 * in it. Safe because a scan leaves no head: the next record is in a fresh segment, whose header
 * carries both numbers, so the next scan's caps (seq_cap, cap) rise with them.
 *
 * Every record is at least a block, a segment at most CS_SCAN_WSEQ_REACH blocks and every held zone
 * may lie past the last header the scan read, so `held + 1` reaches hold the sequence, and the
 * segment count the incarnations those zones took: a head opened from a lower count would repeat
 * one. The epoch has
 * CS_SCAN_EPOCH_REACH, by that constant's own argument, and a scan that holds a zone costs a
 * 256th of a device's epochs, which ends in the open's own refusal. `cs_tool rebuild` scans an open
 * device, whose epoch is taken already and goes into the root: it moves with the count.
 */
static void scan_step_past_held(cs_device *dev)
{
	if (dev->segtab.held == 0)
		return;
	const uint64_t reach = (dev->segtab.held + 1) * CS_SCAN_WSEQ_REACH;
	dev->next_wseq = dev->next_wseq > UINT64_MAX - reach ? UINT64_MAX : dev->next_wseq + reach;
	dev->next_seg_seq += dev->geom.segment_count;
	if (!(dev->sb.feature_incompat & CS_FEAT_INCOMPAT_EPOCH))
		return; /* every record's is 0, so the sequence alone orders them */
	dev->epoch_max = dev->epoch_max > UINT32_MAX - CS_SCAN_EPOCH_REACH
				 ? UINT32_MAX
				 : dev->epoch_max + CS_SCAN_EPOCH_REACH;
	if (dev->epoch != 0 && dev->epoch < dev->epoch_max)
		dev->epoch = dev->epoch_max;
}

/*
 * scan_read_stop
 *		The rebuild's scan ended a segment at a record whose payload the disk would not read
 *		(#1235, plan 17i-6b-ix).
 *
 * The record at `block` of segment `seg_no` (chunk `id`, or a tombstone, by `rec_type`) had a
 * header that read and validated, and nothing of the segment's incarnation follows it. A payload
 * that READ and failed its digest there is the ordinary torn tail and stays quiet; this one did not
 * read, and a torn write leaves bytes, not a refused read, so the record may be whole and
 * acknowledged behind an error that clears by the next open. It is the case of replay's refused
 * last payload (replay_past_payload, #1233), and it gets the same answer:
 *
 *	- a stop (stopped_at): its block in `log_damage_stop_block`, and the reconcile asked for, so
 *	  the cluster counts every chunk placed here that the index does not hold, this one among
 *	  them, named in the warning below, and files it for repair. The repair lands only once the
 *	  device takes writes again, or the device is given up on (#1250);
 *	- a read stop (`log_read_stop`), which cs_rebuild turns into a read-only open before cs_open
 *	  writes anything.
 *
 * The scan puts no head in the segment (cs_rebuild opens appending in a fresh one), so nothing
 * would be written over the block at once. What the read-only open prevents is the shortened
 * index becoming the device's own: a writable open checkpoints it -- every later open then loads
 * that root and never walks the segment again -- and the collector, seeing the record's blocks
 * dead, frees the segment and writes over them. Read-only, the open writes nothing and clears no
 * root (cs_ckpt_clear_unloaded skips a read-only device), so the next open finds what this one
 * found: no root, and it scans again, or a root whose payload this open could not load, which is as
 * sound to replay from as it was, since nothing has been written or collected since (review r5
 * R5-3). Either way a read that succeeds then indexes the chunk with nothing lost. Not counted in
 * `log_damaged`, as replay's stop at the end of the log is not: nothing past it was stepped over.
 */
static void scan_read_stop(cs_device *dev, uint64_t seg_no, uint64_t block, const char *what,
			   const cs_chunk_id *id, uint8_t rec_type)
{
	char uuid[ISO_UUID_STR_LEN], idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
	stopped_at(dev, true, seg_no, block, what, PAST_NOTHING, 0, 0);
	dev->stats.log_read_stop = true;
	LOG_WARN("chunkstore %s: the rebuild's scan could not read the payload of the last record of "
		 "segment %llu, %s %s at block %llu; the device opens read-only so that the shortened "
		 "index is not made permanent, and the cluster's reconcile counts the chunk missing. "
		 "Its repair lands once a later open reads the sector and the device takes writes "
		 "again, or the device is given up on: the line that ends the scan says how "
		 "(#1235)",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)seg_no,
		 rec_type == CS_REC_TOMB ? "the tombstone" : "chunk",
		 rec_type == CS_REC_TOMB ? "record"
					 : iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN),
		 (unsigned long long)block);
}

/*
 * scan_refused_end
 *		A segment's walk stopped, said by stopped_at, where the disk would not read block
 *		`refused`: the header it stopped at, or a block of the look past it, which ended `r`.
 *
 * The rule of replay_refused_end (USER 2026-11-01), which the scan follows too (USER 2026-11-02,
 * review F3, plan 17i-6b-ix). With a record of the incarnation past the block, the block is inside
 * written space and may hold a whole acknowledged record: a read stop. With none, it is taken for
 * space past the segment's last record and the device stays writable: a scan walks to the end of
 * what every written segment holds and looks past it, into a tail nobody wrote, so anything stricter
 * takes a disk out of service at every open that scans for one bad sector in such a tail. The block
 * is on the defect map, the reconcile is asked for, and the repair lands on this device because it
 * takes writes.
 *
 * The look goes to the segment's written end (written_past's `to_end`), so a run of refused blocks
 * does not hide the records behind it (#1560). And a zone's write pointer inside the segment
 * is a witness of its own: every block under it was written, so the reason for staying writable,
 * that nothing can tell, does not hold there (#1561). A pointer at the segment's end says
 * nothing a conventional drive does not, since a conventional zone answers its end, so such a zone
 * takes the look like any other segment (zone_witness). Replay needs no witness: on a drive with
 * pointers its refusals are inside and cs_reconcile_head's damage stop decides (replay_refused_end,
 * #1563).
 *
 * Two things differ from replay. A scan puts no head in the segment, so nothing goes over the block
 * at once; a record there is left out of the index, the checkpoint makes that the device's own, and
 * the block stays until the collector frees the segment. And rolled_past is not asked. Its reason
 * is the records of the segment a refused close named, which replay reaches only through that
 * close (#1236); the scan walks every data segment and needs no chain. A close holds no chunk,
 * and the walk goes on past one, so asking would hold a disk read-only for a sector in a close or
 * in the never-written tail behind it, at one header read per segment for every such stop.
 *
 * NOTE: the cost the user accepted. The block cannot be told from the header of an acknowledged
 * record that failed to read this once, and through the page cache one bad sector fails its whole
 * folio, so every record whose header lies in that folio is left out when nothing is past it, not
 * only the last: tier 2 met two (plan 17i-6b-ix). The reconcile counts them and the repair rebuilds
 * them. `cap` is the scan's epoch cap: `dev->epoch_cap` is a loaded root's, 0 here.
 */
static void scan_refused_end(cs_device *dev, uint64_t seg_no, uint64_t seg_seq,
			     const cs_holes *holes, past_result r, uint64_t refused, uint32_t cap)
{
	/* NOTE: the block being under the pointer always holds where it is asked, the walk and the
	 * window both being cut to the written end; zone_witness asks it all the same so the rule
	 * reads as stated rather than as its callers make it hold (review round 4, M6). */
	if (r == PAST_SEQUENCE || r == PAST_STALE || zone_witness(dev, seg_no, refused) ||
	    (r == PAST_UNREAD && written_past(dev, seg_no, seg_seq, holes, refused, cap, true))) {
		dev->stats.log_read_stop = true;
		return;
	}
	char uuid[ISO_UUID_STR_LEN];
	LOG_WARN("chunkstore %s: the rebuild's scan could not read block %llu of segment %llu and no "
		 "record of the segment lies past it: it is taken for space past the segment's last "
		 "record and the device stays writable, the cluster repairing here anything it held. "
		 "The block is on the defect map (`cs_tool defects`); if the drive keeps refusing "
		 "reads, replace it",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)refused,
		 (unsigned long long)seg_no);
}

/*
 * How many refused segment headers one rebuild's scan takes for bad sectors (#1255, plan
 * 17i-6b-ix). The rule of scan_refused_seg_header is for one bad sector nobody may have written. A
 * header is one block in tens of thousands, so two sectors landing on two headers is not chance: it
 * is a failing surface, or a disk refusing reads and taking writes. Left writable, such a device
 * comes up empty, writes a head into a segment it took for free and saves the empty index, and a
 * disk that reads again afterwards holds nothing. Read-only never costs a chunk, and a scan runs
 * only on a device with no root to load, so the stricter side is the one to err to.
 *
 * NOTE: "the pass found no segments" is no substitute. A new device with one bad header finds none
 * either and has no root; read-only for it would be the outcome the user refused in F3.
 */
#define CS_SCAN_REFUSED_HEADERS 1

/*
 * scan_refused_seg_header
 *		The first read of segment `seg_no`, its header at block `first`, was refused
 *		(#1253, plan 17i-6b-ix); `rc` is that read's answer.
 *
 * The scan cannot say what the segment holds. The header is what names its incarnation, and with no
 * root nothing else says whether the segment was ever written: it may be free space, or hold
 * acknowledged records that go unindexed here. So it is said and the reconcile asked for, which
 * names what the device no longer holds whatever the segment was; the stop block is the first
 * such segment's when nothing else has stopped.
 *
 * The block goes on the defect map, where health sees it, but does not count toward the
 * fail-stop: most of what this pass reads holds nothing, and a strict device would fail over a bad
 * sector in free space, as at the look past the end of the log (find_successor_noted's `note`).
 * The segment stays free and is marked weak, so that the open's head takes a clean one
 * (open_head): writing the head's header there would destroy what a read that clears could
 * still show.
 *
 * NOTE: not a read stop, by the rule of scan_refused_end. This pass reads the first block of every
 * segment, so a read stop here would hold a disk read-only at every open for one bad sector at any
 * segment's start, written or not. And nothing can witness written space behind the header: a
 * record counts only under the incarnation the header held, and a free segment keeps the records
 * of its earlier lives. The segment's records are therefore the reconcile's to count and the
 * repair's to rebuild (USER 2026-11-02, plan 17i-6b-ix). cs_rebuild bounds this: past
 * CS_SCAN_REFUSED_HEADERS the refusals are not one bad sector and the open is read-only.
 *
 * A zone says what a conventional drive cannot. With its write pointer at its start it was never
 * written: a refused read is a read of nothing, not a fault, and this returns false. With the
 * pointer inside the segment the header was written, and the records behind it with it: the
 * zone is held (`held`, cs_zone_hold_scanned), see the NOTE in the body. Only a host-managed
 * drive has a pointer here (cs_io_zone_wp, #1283), and on one the hold always answers, so no
 * drive reaches the read stop below the hold today. Returns whether the header counts as refused.
 */
static bool scan_refused_seg_header(cs_device *dev, uint64_t seg_no, uint64_t first, bool held)
{
	const uint64_t off = cs_geom_block_off(&dev->geom, first);
	uint64_t wp = 0;
	if (cs_io_zone_wp(dev->io, off, &wp) == ISO_OK && wp <= off)
		return false;
	/* NOTE: the zone hold of plan 3b-4-z5 answers on a host-managed drive (NEW DECISION of the
	 * AP48 merge, plan 17i-6b-ix *Zones*). A held zone is out of the pool until the release
	 * settles it, and the first root records the hold, so no head can be written over what the
	 * header hid: the danger both read stops below guard against is gone, and a read-only
	 * open would only stop the release that moves what does read. The block is still said and
	 * the reconcile asked for, the records behind it being unindexed until then. */
	if (held) {
		cs_defect_note(dev, CS_DEFECT_UNREADABLE, off, dev->geom.block_size, 0);
		dev->stats.log_reconcile = 1;
		return false;
	}
	/*
	 * XXX a second guard that no drive reaches today (AP48 review r4 R4-5, mutant C equivalent):
	 * a zone_witness needs a pointer inside the segment, which only a host-managed drive answers
	 * (a host-aware one's pointer bounds nothing, #1283, and the zone table is loaded only for a
	 * host-managed one), and on a host-managed drive cs_zone_hold_scanned always holds: a hold
	 * is marked even on a read-only or stopped open and when the pointer will not read, and a
	 * zone the drive gave up on is out of the pool as a hold is. Kept so that a hold that may
	 * ever be refused falls to the cautious side, a read stop (#1561, as scan_refused_end),
	 * rather than to a writable open that may put a head over what the header hid.
	 * cs_zoned_rebuild_scan_refused_segment_header_on_a_read_only_open_is_held_1561 pins the
	 * hold on the read-only side.
	 */
	if (zone_witness(dev, seg_no, first))
		dev->stats.log_read_stop = true;
	cs_defect_note(dev, CS_DEFECT_UNREADABLE, off, dev->geom.block_size, 0);
	cs_segtab_set_weak(&dev->segtab, seg_no, true);
	if (!dev->stats.log_damage_stop_block)
		dev->stats.log_damage_stop_block = first;
	dev->stats.log_reconcile = 1;
	return true;
}

/*
 * scan_header_lost
 *		The scan's second read of segment `seg_no`'s header, at block `first`, was refused,
 *		after the first pass read it (#1253, plan 17i-6b-ix).
 *
 * Unlike scan_refused_seg_header this block is known: it read a moment ago as a data segment's
 * header, so the segment is written space and its records go unread. That is a read stop under
 * any reading of the rule: the next open's scan may read them all. An earlier read stop keeps its
 * block, as in stopped_at: the line that makes the open read-only names the first (#1562).
 */
static void scan_header_lost(cs_device *dev, uint64_t seg_no, uint64_t first)
{
	char uuid[ISO_UUID_STR_LEN];
	if (!dev->stats.log_read_stop)
		dev->stats.log_damage_stop_block = first;
	dev->stats.log_reconcile = 1;
	dev->stats.log_read_stop = true;
	LOG_WARN("chunkstore %s: the rebuild's scan read the header of data segment %llu, then the "
		 "disk would not read it again, so none of the segment's records were scanned",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), (unsigned long long)seg_no);
}

/*
 * cs_rebuild
 *		Rebuild the index and the segment table from a full scan of every segment.
 *
 * Called by cs_open, alone, when neither checkpoint root is usable (both lost, or the collector
 * took the device off replay, #214). Ignores the checkpoint entirely; may bring back a deleted
 * chunk whose tombstone was collected, which orphan collection removes. Leaves no head: the open
 * starts appending in a fresh segment. Writes nothing. Returns ISO_OK, or ISO_ERR_NOMEM when the
 * read buffer cannot grow (the open fails).
 *
 * What the scan met is in dev->stats: records stepped over (`log_damaged`), a stop
 * (`log_damage_stop_block`), the reconcile either asks for (`log_reconcile`). A segment that ends
 * at a read the disk refused inside written space -- a last payload (scan_read_stop), or a header
 * or a block of the look past a damaged header with a record past it (scan_refused_end) -- also
 * sets `log_read_stop` and makes the open read-only before it writes anything (#1235). Such a
 * block with no record past it is a stop that stays writable, and so is a segment header that
 * would not read (scan_refused_seg_header), unless the first pass had read it (scan_header_lost).
 */
iso_err cs_rebuild(cs_device *dev, char *err, size_t errsize)
{
	(void)err;
	(void)errsize;

	LOG_WARN("chunkstore: no checkpoint to replay from; rebuilding from a full scan of %llu "
		 "segments. A deleted chunk whose tombstone was collected may reappear and will be "
		 "removed by orphan collection.",
		 (unsigned long long)dev->geom.segment_count);

	cs_index_clear(&dev->index);
	cs_trash_clear(dev);
	cs_segtab_reset(&dev->segtab);
	dev->next_wseq = 0;
	/* Counted on from a fresh draw, not from 1 (#702): a scan that finds no data
	 * segment's header -- both roots and segment 0's header lost -- opens the next segment at
	 * where it starts, and 1 is the incarnation every format before #700's fix began its
	 * log at, so an earlier format's records past that segment's emptied blocks would check out
	 * as this log's. The draw is above all of those; a header the scan meets above it lifts it
	 * as before. */
	dev->next_seg_seq = cs_format_first_seg_seq();
	/* What this scan meets replaces what the open's replay met, if one ran: it is this walk's
	 * index the device serves from now on. */
	dev->stats.log_damaged = 0;
	dev->stats.log_damaged_block = 0;
	dev->stats.log_damage_stop_block = 0;
	/* The open's next epoch is counted from the highest any segment header holds, a checkpoint
	 * segment's too (17i-6b-iii), and from every record the scan takes (17i-6b-iv): the scan
	 * orders records by their epochs, so the open after it must write under one above all of
	 * them -- an open that continued the head in place and crashed before it rolled or
	 * checkpointed wrote an epoch no header holds. The records' are bounded by the headers', which
	 * only the device writes, at a place nothing else is: bytes that look like a record with a
	 * huge epoch, stale past where a segment's writing ended, would otherwise push the count to
	 * its end. */
	dev->epoch_max = 0;
	/* And the sequence it writes from is one past the highest any record it takes carries, which
	 * is bounded the same way (17i-6b-v, #228): by the highest `first_wseq` a segment header
	 * holds. */
	uint64_t seq_hdr = 0;

	/* Every data segment's header, then the segments in the order they were opened. */
	rebuild_seg *order = iso_xmalloc((dev->geom.segment_count ? dev->geom.segment_count : 1) *
					 sizeof *order);
	uint64_t records = 0, tombs = 0, segments = 0;
	uint64_t refused_headers = 0, refused_first = 0;

	for (uint64_t seg = 0; seg < dev->geom.segment_count; seg++) {
		uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);

		/* A zone EMPTY since its last reset, or gone OFFLINE, holds no header of this store,
		 * whatever block 0 answers: a drive may refuse the read and count it against the
		 * device, or answer the header of the zone's last life, which would validate
		 * (#1396, #1397). */
		if (written_end(dev, seg) <= first)
			continue;
		if (cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK) {
			free(order);
			return ISO_ERR_NOMEM;
		}
		/* A zone behind a header this scan cannot take is held, not left FREE: nothing below
		 * says what it holds, and the first root must say so, not the first allocation that
		 * reaches it (plan 3b-4-z5). */
		if (cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
			       cs_geom_block_off(&dev->geom, first)) != ISO_OK) {
			const bool held = cs_zone_hold_scanned(dev, seg, "does not read");
			if (scan_refused_seg_header(dev, seg, first, held) && !refused_headers++)
				refused_first = seg;
			continue;
		}

		cs_seg_header sh;
		memcpy(&sh, dev->iobuf, sizeof sh);
		if (cs_validate_seg_header(&sh, &dev->geom, seg) != ISO_OK) {
			cs_zone_hold_scanned(dev, seg, "does not validate");
			continue;
		}
		if (sh.epoch > dev->epoch_max)
			dev->epoch_max = sh.epoch;
		if (sh.first_wseq > seq_hdr)
			seq_hdr = sh.first_wseq;
		/* A rebuild has no checkpoint, so the headers are the only surviving record of what
		 * was retired: taking their holes back means a device that lost its roots, or the
		 * payload of its newest checkpoint, comes up still knowing which media not to trust.
		 * Every header that validates is learned from, whatever its type (#601): a
		 * checkpoint segment's header was stamped by cs_open_segment like a data segment's,
		 * and before this only data headers were read, so holes stamped into a checkpoint
		 * segment were forgotten. A data-typed header of a segment freed since was learned
		 * from before too; a checkpoint-typed one is new.
		 *
		 * NOTE: a stale header may name an extent paroled since, which is then retired again.
		 * The cost is space, never data: holes are segment-local, and a header that still
		 * says CS_SEG_CKPT is on a segment that is no data segment now (reusing it as one
		 * writes a data header over it), so no walk below steps around them.
		 *
		 * XXX: an extent retired after its segment's header was stamped lives only in the
		 * checkpoint until that segment is next opened, and the holes of a segment whose
		 * header cannot be read are lost with it; both are forgotten here (a KNOWN FAILING
		 * test in test_cs_quarantine.c). The weak media is allocated again, which is a later
		 * read error the erasure code answers, not a lost chunk. Learning stops at
		 * CS_MAX_QUARANTINE entries, which a device with many holed segments can reach. */
		cs_quarantine_learn(dev, &sh, seg);
		/* A checkpoint's incarnation comes off the same count, and may be the only one left
		 * to read: with every DATA header rotted next_seg_seq would stay at the draw above,
		 * which can lie below what the held zones carry, and the release's cap would then
		 * refuse their records (plan 3b-4-z5). The counter is one for both types
		 * (cs_open_segment), so a data segment opened at a checkpoint's incarnation would
		 * also be a second segment of one incarnation (#901). */
		if (sh.seg_seq >= dev->next_seg_seq)
			dev->next_seg_seq = sh.seg_seq + 1;
		if (sh.seg_type != CS_SEG_DATA)
			continue;

		order[segments].seq = sh.seg_seq;
		order[segments].seg = seg;
		order[segments].epoch = sh.epoch;
		segments++;
		cs_segtab_set_type(&dev->segtab, seg, CS_SEG_DATA, sh.seg_seq);
	}
	/* Before the second pass, so that a later stop keeps this one's block, the first refused. */
	if (refused_headers > CS_SCAN_REFUSED_HEADERS)
		dev->stats.log_read_stop = true;
	/* One line for a whole pass: a dying disk would otherwise give one per segment. */
	if (refused_headers) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: the rebuild's scan could not read the header of %llu segment%s, "
			 "the first segment %llu, and cannot tell whether %s records. %s",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 (unsigned long long)refused_headers, refused_headers == 1 ? "" : "s",
			 (unsigned long long)refused_first,
			 refused_headers == 1 ? "it holds" : "they hold",
			 dev->stats.log_read_stop
				 ? "Any it holds are not in this device's index"
				 : "Any it holds are not in this device's index; the cluster "
				   "reconciles the device, rebuilding from parity every chunk placed "
				   "here that it no longer holds (`isopool status` shows the "
				   "reconcile job)");
	}
	qsort(order, (size_t)segments, sizeof *order, rebuild_seg_cmp);

	/* No record past this epoch is one of this log (CS_SCAN_EPOCH_REACH). */
	const uint32_t cap = dev->epoch_max > UINT32_MAX - CS_SCAN_EPOCH_REACH
				     ? UINT32_MAX
				     : dev->epoch_max + CS_SCAN_EPOCH_REACH;
	/* Nor past this sequence (CS_SCAN_WSEQ_REACH). Saturated: a header near the end of the
	 * sequence space, which only an older build's scan that took such bytes can have written,
	 * leaves every sequence taken, as before, rather than the cap wrapped and every record
	 * refused. */
	const uint64_t seq_cap = seq_hdr > UINT64_MAX - CS_SCAN_WSEQ_REACH
					 ? UINT64_MAX
					 : seq_hdr + CS_SCAN_WSEQ_REACH;
	scan_order so;
	scan_order_init(&so, dev, order, segments);

	/* The rewind rule (plan 3b-9, #1132): `below` is the highest epoch a walked segment of a
	 * lower sequence holds, its header's or a record's; `here` the same over the walked
	 * segments of sequence `here_seq`, folded into `below` when the sequence moves on. */
	uint32_t below = 0, here = 0;
	uint64_t here_seq = 0, rewound = 0;
	/* From the superblock: the open sets dev->epochs only after the rebuild. */
	const bool epochs = (dev->sb.feature_incompat & CS_FEAT_INCOMPAT_EPOCH) != 0;

	for (uint64_t i = 0; i < segments; i++) {
		uint64_t seg = order[i].seg, seq = order[i].seq;
		uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
		scan_segment(&so, i);

		if (i == 0 || seq != here_seq) {
			below = ISO_MAX(below, here);
			here = 0;
			here_seq = seq;
		}
		/* A segment opened before an open that went on writing at a lower sequence lies past
		 * where that open's replay ended -- a cut lost the close that led to it -- and so
		 * nothing in it was acknowledged: replay never reaches it, and neither does the scan.
		 * In a log no cut rewound, a segment opened later has a higher sequence and an epoch
		 * no lower, so of the segments that hold records it takes none there. It does take
		 * a segment an earlier open opened ahead of need (plan 3b z0) and never rolled into,
		 * when a later open went on in the segment before it: that one is freed too, but it
		 * holds only its header, so it is not counted as one a cut left (#1527). Off without
		 * record epochs (all 0), XXX: there the scan takes such a segment, as #226 did.
		 *
		 * Freed as a collection frees, its incarnation kept as `freed_seq`, so on a
		 * host-managed drive the reset gate resets the zone the next time the allocator
		 * reaches it. Freed without it, the gate held the zone as one nothing freed and the
		 * scrub's release indexed the records this rule had just discarded (#1587). */
		if (epochs && order[i].epoch < below) {
			cs_segtab_free_seg(&dev->segtab, seg);
			if (seg_holds_its_record(dev, seg, seq))
				rewound++;
			continue;
		}

		/* The holes the writer stepped over, from the segment's own header, so the walk below
		 * steps over exactly those instead of stopping at the first one. */
		cs_seg_header sh;
		if (cs_iobuf_reserve(dev, dev->geom.block_size) != ISO_OK ||
		    cs_io_read(dev->io, dev->iobuf, dev->geom.block_size,
			       cs_geom_block_off(&dev->geom, first)) != ISO_OK) {
			scan_header_lost(dev, seg, first);
			continue;
		}
		memcpy(&sh, dev->iobuf, sizeof sh);
		cs_holes holes;
		cs_holes_from_header(&holes, &sh, &dev->geom, seg);

		uint64_t at = cs_holes_skip(&holes, first + 1);
		uint64_t used = 1;

		/* On a zoned device the scan stops at the zone's write pointer rather than at the
		 * end of the zone. Everything past it has never been written, and a drive returns
		 * undefined bytes there -- walking past is how a rebuild invents records out of
		 * whatever the previous owner of those tracks left behind (plan section 3a). */
		uint64_t seg_end = written_end(dev, seg);

		/* The sequence the next record should carry, to within one at a segment's first: a
		 * roll opens the new segment before the SEGCLOSE that names it takes the sequence, so
		 * a segment's first record carries `first_wseq + 1` -- except the device's first
		 * segment's, and a head opened at mount, which carry `first_wseq`. Asked only past
		 * damage (#221): the scan otherwise takes every record of the incarnation it meets.
		 *
		 * A segment opened ahead of need (plan 3b z0) carries the sequence of the moment its
		 * header was written, and its first record the one after the SEGCLOSE that named it,
		 * which may be a segment's worth of records later. Every record of a segment opened
		 * earlier was written earlier, so the highest the scan has taken so far, which
		 * `next_wseq` is one past, bounds it too: without that a damaged first record ended
		 * the scan of every such segment, its successor's sequence outside the window. */
		uint64_t expect_lo = sh.first_wseq, expect_hi = sh.first_wseq + 1;
		if (dev->next_wseq > expect_hi)
			expect_hi = dev->next_wseq;

		/* The scan's floor in this segment, replay's rule without a running sequence
		 * (17i-6b-iii, #223): from the epoch of the open that opened this incarnation, and up
		 * to every record's it takes. A record below it was left here before the head last
		 * moved back over it -- a first crash stranded it, and the writes since end where it
		 * lies -- and is the end of what was written here, as no record is. So is one above
		 * the cap, or with a sequence past `seq_cap`: not a record of this log. Not counted: a
		 * torn record either follows is the ordinary torn tail. */
		uint32_t floor = sh.epoch;

		/* A record whose payload failed is stepped over by its length, as it always was, and
		 * counted as damaged once the scan meets anything after it but the end of what was
		 * written: at the end of the head segment it is the ordinary torn tail, which replay
		 * does not count either. A record an earlier crash stranded where a torn tail ends is
		 * the end too, by its epoch, so that torn tail is not counted either (it was, an
		 * accepted false alarm, until 17i-6b-iii). One the same open wrote after it is
		 * "anything": replay wants the next sequence there, the scan any. */
		const char *torn_what = NULL;
		uint64_t torn_at = 0, torn_wseq = 0;
		iso_err torn_rc = ISO_OK;
		cs_chunk_id torn_id;
		uint8_t torn_type = 0;
		memset(&torn_id, 0, sizeof torn_id);

		while (at < seg_end) {
			cs_rec_header h;
			iso_err rc = cs_read_rec_header(dev, at, &h, seq);
			if (rc == ISO_ERR_NOTFOUND)
				break; /* the end of what this incarnation wrote */
			if (rc == ISO_OK && (h.epoch < floor || h.epoch > cap || h.wseq > seq_cap))
				break; /* left here before the head last moved back: the end too */
			if (rc == ISO_OK && torn_what) {
				stepped_over(dev, "the rebuild's scan", seg, torn_at, torn_what, 1, at,
					     torn_wseq + 1);
				torn_what = NULL;
			}
			if (rc != ISO_OK) {
				/* A damaged header used to end the segment's scan, and everything
				 * behind it was lost to the rebuild (#221): the scan goes on past
				 * it by replay's rule, or ends there. */
				const char *what = damage_what(rc, false);
				uint64_t next = 0, wseq = 0;
				past_result r = find_successor(dev, seg, seq, &holes, at,
							       expect_lo, expect_hi, floor, cap,
							       seq_cap, &next, &wseq);
				/* A pending payload the disk refused is only stepped over if the log
				 * goes on past this header: with a stop here it is the last record
				 * of the segment after all, and the arm after the walk answers for
				 * it (#1254, replay_past_payload's `io_error`). */
				if (torn_what && (r == PAST_FOUND || !read_refused(torn_rc))) {
					stepped_over(dev, "the rebuild's scan", seg, torn_at, torn_what,
						     1, at, torn_wseq + 1);
					torn_what = NULL;
				}
				if (r != PAST_FOUND) {
					stopped_at(dev, true, seg, at, what, r, next, wseq);
					/* A stop where the disk would not read -- this header,
					 * or a block of the window past it -- is a read stop
					 * only inside written space (scan_refused_end). A node
					 * reads through the page cache, so a bad sector in a
					 * last payload usually fails the folio its record's
					 * header is in, and that shape ends here, not in the
					 * payload arm below (tier 2 found it). A refused payload
					 * pending is inside written space whatever lies past
					 * it, and that arm answers for it, naming its block. */
					if (!torn_what && (read_refused(rc) || r == PAST_UNREAD))
						scan_refused_end(dev, seg, seq, &holes, r,
								 r == PAST_UNREAD ? next : at, cap);
					break;
				}
				stepped_over(dev, "the rebuild's scan", seg, at, what,
					     wseq > expect_hi ? wseq - expect_hi : 1, next, wseq);
				at = next;
				used = at - first;
				continue;
			}

			uint64_t blocks = cs_rec_blocks(h.payload_len, dev->geom.block_size);
			floor = h.epoch;
			scan_took(&so, at, h.epoch);
			if (h.epoch > dev->epoch_max)
				dev->epoch_max = h.epoch;
			if (h.wseq >= dev->next_wseq)
				dev->next_wseq = h.wseq + 1;
			expect_lo = expect_hi = h.wseq + 1;
			uint64_t past = cs_holes_skip(&holes, at + blocks);

			if (h.rec_type == CS_REC_CHUNK || h.rec_type == CS_REC_TOMB) {
				/* Only a record whose payload verifies is applied, a chunk or a
				 * tombstone. */
				size_t padded = (size_t)blocks * dev->geom.block_size;
				iso_err prc = cs_iobuf_reserve(dev, padded);
				if (prc == ISO_OK) {
					prc = cs_io_read(dev->io, dev->iobuf, padded,
							 cs_geom_block_off(&dev->geom, at));
					if (prc != ISO_OK)
						cs_note_read_error(dev, prc,
								   "reading a record during a rebuild",
								   cs_geom_block_off(&dev->geom, at),
								   padded, 0);
				}
				if (prc == ISO_OK) {
					iso_hash got;
					iso_hash_buf(&got, dev->iobuf + CS_REC_HDR_SIZE, h.payload_len);
					if (memcmp(got.b, h.hash, ISO_HASH_LEN) != 0)
						prc = ISO_ERR_CORRUPT;
				}
				if (prc != ISO_OK) {
					torn_what = damage_what(prc, true);
					torn_at = at;
					torn_wseq = h.wseq;
					torn_rc = prc;
					torn_id = h.id;
					torn_type = h.rec_type;
				} else if (h.rec_type == CS_REC_CHUNK) {
					scan_chunk(dev, &so, &h, at, seg);
					records++;
				} else {
					scan_tomb(dev, &so, &h, dev->iobuf + CS_REC_HDR_SIZE);
					tombs++;
				}
			}

			at = past;
			used = at - first;
			/* A close is the last record of its incarnation: what lies past it is what the
			 * segment held before this incarnation opened it -- on a device formatted
			 * before #700's fix, possibly an earlier format's records of this very
			 * incarnation, which the open moved its head off (#701) and replay never
			 * walks, as it follows the close. */
			if (h.rec_type == CS_REC_SEGCLOSE)
				break;
		}
		here = ISO_MAX(here, floor);

		/* A record still pending here ended the segment, however the walk ended: the end of
		 * what was written, a record left before the head last moved back, or the segment's
		 * end (or a zone's write pointer). A payload that read and failed its digest is the
		 * torn tail, quiet; one the disk refused is a stop and a read stop (scan_read_stop). */
		if (torn_what && read_refused(torn_rc))
			scan_read_stop(dev, seg, torn_at, torn_what, &torn_id, torn_type);

		cs_segtab_set_used(&dev->segtab, seg, (uint32_t)used);
	}
	free(order);
	uint64_t reordered = so.reordered;
	scan_order_free(&so);

	cs_segtab_recount(&dev->segtab);
	scan_step_past_held(dev);
	dev->durable_wseq = dev->next_wseq ? dev->next_wseq - 1 : 0;

	/* No head: the scanned segments may hold records this pass did not accept, and writing
	 * after them would interleave two orderings, so appending starts in a fresh segment --
	 * which the open finds and opens, or, when every segment holds data, does without: a
	 * read-only open as it would anyway, and a writable one first freeing what nothing live is
	 * in and otherwise opening full, with the reason (#317; it was refused, #58). Deciding that
	 * here refused every open of a full device whose roots were lost, with no message, and left
	 * it uninspectable. */
	dev->head_seg = UINT64_MAX;
	dev->head_next_block = 0;
	/* A rebuild runs on an open device too. The table it rebuilt names no ahead segment, so the
	 * ahead is dropped with the head: neither is appended to until the next head is opened. */
	cs_drop_ahead(dev);
	dev->zones_open = 0;
	/* No checkpoint, so no replay walk for the collector to keep clear of (#214). */
	dev->ckpt_live = false;

	LOG_WARN("chunkstore rebuild: %llu chunks from %llu segments, %llu tombstones applied; %llu "
		 "chunks held",
		 (unsigned long long)records, (unsigned long long)segments, (unsigned long long)tombs,
		 (unsigned long long)cs_index_count(&dev->index));
	if (rewound)
		LOG_WARN("chunkstore rebuild: %llu segment%s left past where a later open of the "
			 "device went on writing -- a power cut lost the close that led to %s -- %s not "
			 "walked: nothing in %s was acknowledged, and the replay before this scan did "
			 "not read %s either (plan 3b-9)",
			 (unsigned long long)rewound, rewound == 1 ? "" : "s",
			 rewound == 1 ? "it" : "them", rewound == 1 ? "was" : "were",
			 rewound == 1 ? "it" : "them", rewound == 1 ? "it" : "them");
	if (reordered)
		LOG_WARN("chunkstore rebuild: %llu records of the same chunks as records the scan had "
			 "already met were written before them, by an earlier open of the device -- in "
			 "a segment a crash stranded whole -- and were applied before them, by the epoch "
			 "of the open that wrote each (#226)",
			 (unsigned long long)reordered);

	/* Before cs_open writes anything -- the epoch, the fresh head's header, the freeing of
	 * unnamed segments, a checkpoint -- all of which a read-only open skips (scan_read_stop). */
	if (dev->stats.log_read_stop && !dev->read_only) {
		char uuid[ISO_UUID_STR_LEN];
		dev->read_only = true;
		LOG_ERR("chunkstore %s: the rebuild's scan met a block the disk would not read "
			"(block %llu) where it cannot tell whether an acknowledged chunk is; the "
			"device opens read-only, serving what it holds and taking no writes, so its "
			"shortened index is not saved. Restart the node to scan again: a read that "
			"succeeds then opens it for writing with nothing lost, and the cluster's "
			"repair, which a read-only device refuses, lands. If it fails at every start, "
			"give the device up: stop the node, run `isopool offline -f <dev>` once "
			"`isopool status` shows it DOWN, and start the node, so the cluster rebuilds "
			"what it held on other devices; then replace or format the disk (#1235)",
			iso_uuid_format(uuid, &dev->geom.dev_uuid),
			(unsigned long long)dev->stats.log_damage_stop_block);
	}
	return ISO_OK;
}
