/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_uring.c
 *	  The io_uring backend of cs_io: the same device, issued through a ring
 *	  instead of pread and pwrite.
 *
 * INTERFACE ROUTINES
 *		cs_io_uring_opts_defaults	- the options a caller starts from
 *		cs_io_uring_open			- open a device through a ring of its own
 *
 * NOTES
 *	  What it is for, and what it is not. The vtable is synchronous -- one
 *	  read, one write, one answer -- so this does not make the chunkstore
 *	  concurrent; it submits one operation and waits for its completion. What
 *	  it buys is the per-operation cost: a registered file descriptor skips
 *	  the fd table lookup, a registered buffer skips the page pinning, and
 *	  with SQPOLL there is no syscall in the common case at all. Whether that
 *	  is worth anything on this workload is a question for bench_chunkstore
 *	  rather than for an argument, which is why both backends exist behind one
 *	  interface (plan section 13a). No daemon path opens this backend today:
 *	  cs_open's default is CS_IO_SYNC, and only bench_chunkstore and the unit
 *	  tests ask for CS_IO_URING.
 *
 *	  The concurrency lives a level up. When the network workers arrive each
 *	  will own a ring and issue its own device IO on it, which is what
 *	  IORING_SETUP_SINGLE_ISSUER and DEFER_TASKRUN are for -- they let the
 *	  kernel skip the interrupt-context work that makes a shared ring
 *	  expensive. A ring shared between threads cannot use them, so
 *	  `single_issuer` is an option and not the default: the honest
 *	  configuration for a ring that several threads reach through one device
 *	  handle is a mutex and no promises. The mutex is not a design decision so
 *	  much as an acknowledgement that the synchronous interface leaves nothing
 *	  else to do.
 *
 *	  Registered buffers need the buffer to be registered, and the chunkstore
 *	  hands us whatever it allocated. So a fixed-buffer request copies through
 *	  a bounce buffer that is registered, which trades a memcpy for the
 *	  pinning the kernel would otherwise do per operation. On a 4 KiB block
 *	  that is a plausible trade and on a 16 MiB chunk it plainly is not, so the
 *	  bounce is used only up to its own size and anything larger falls back to
 *	  an ordinary read or write.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_io_uring.h"

#ifdef TSDB_RAWCS_NO_URING

#include <stdio.h>
#include <string.h>

#ifdef ISO_DEBUG
int (*cs_io_uring_seam)(cs_io_uring_seam_point at, int res);

unsigned cs_io_uring_held(cs_io *base)
{
	(void)base;
	return 0;
}
#endif

void cs_io_uring_opts_defaults(cs_io_uring_opts *o)
{
	memset(o, 0, sizeof *o);
	o->direct = true;
	o->block_size = CS_DEFAULT_BLOCK_SIZE;
	o->queue_depth = 64;
	o->bounce_bytes = 0;
}

cs_io *cs_io_uring_open(const char *path, const cs_io_uring_opts *opts, char *err, size_t errsize)
{
	(void)path;
	(void)opts;
	if (err && errsize)
		snprintf(err, errsize, "rawcs io_uring backend disabled");
	return NULL;
}

#else /* !TSDB_RAWCS_NO_URING */

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/uio.h>
#include <unistd.h>

#include <liburing.h>

#include "chunkstore/cs_io_dev.h"
#include "common/clock.h"
#include "common/log.h"
#include "common/util.h"

typedef struct {
	cs_io base;
	cs_io_dev dev;
	/* O_DIRECT, for read_medium (#355), or -1: see cs_io_dev_medium_open. Read with pread, not
	 * through the ring: only the scrub and the probes use it, from their own threads, and a
	 * second registered file would buy them nothing. */
	int medium_fd;

	struct io_uring ring;
	bool ring_ready;

	/* One ring, and the interface it is behind is synchronous, so submissions have to be
	 * serialised. Skipped entirely when the caller promises a single thread. */
	pthread_mutex_t lock;
	bool locked;

	bool fixed_file; /* the fd is registered as index 0 */

	uint8_t *bounce; /* registered, or NULL */
	size_t bounce_bytes;

	/* The tag the last operation was submitted with; the next SQE carries one more in its
	 * user_data, and its completion must carry it back (#574). Under `lock`. */
	uint64_t seq;

	/* The ring's state no longer matches the wrapper's -- a submission or a wait that could
	 * not be made to succeed, a completion for another operation, or one too many -- so
	 * every later operation is refused with ISO_ERR_IO without touching it (#574). Under
	 * `lock`; set once, never cleared. */
	bool broken;

	char path[256]; /* for messages only */
} uring_io;

void cs_io_uring_opts_defaults(cs_io_uring_opts *o)
{
	memset(o, 0, sizeof *o);
	o->direct = true;
	o->block_size = CS_DEFAULT_BLOCK_SIZE;
	o->queue_depth = 64;
	o->bounce_bytes = 0; /* measured to cost more than it saves; see the header */
}

/* ------------------------------------------------------------------ submission */

/*
 * How the ring is kept in step with the one operation it carries (#574).
 *
 * The vtable is synchronous, so the ring holds at most one operation: one SQE goes in, one CQE
 * comes out, and the wrapper hands the CQE's result to the caller as that operation's answer.
 * Everything below protects that pairing, because the ring itself does not: a CQE carries only
 * the user_data its SQE was given, and a wrapper that does not look at it takes whatever
 * completion comes next as the answer to whatever it is waiting for.
 *
 * The pairing broke here before. io_uring_submit and io_uring_wait_cqe can fail without the
 * operation having failed -- a submit refused with -EAGAIN or -EBUSY leaves its SQE in the ring
 * for the next submit (liburing has already published it), and a wait interrupted by a signal,
 * a ptrace attach or a SIGSTOP/SIGCONT returns -EINTR while the operation is still in flight.
 * uring_transfer answered both by preparing the operation again. The second SQE then went in
 * beside the first, the operation ran twice, and the extra completion stayed in the ring to be
 * taken by the next operation's wait: from then on every read, write and fsync was answered
 * with its predecessor's result, so a read could return before its data had landed and an
 * fsync could report success before it ran. That is the corruption #574's run logged before it
 * was stopped (a collector's walk that found no record where one should be, a chunk that
 * failed its digest, and a write "failed" with a result that belonged to something else).
 *
 * So now: a failed submit is retried as a submit, a failed wait as a wait, and an operation is
 * prepared again only after its own completion has been taken -- which is when a result of
 * -EAGAIN or -EINTR in the CQE means it did not run. Every SQE is tagged with a sequence number
 * and its CQE must carry it back; after each operation the ring must be empty. If either check
 * fails, or a submit or wait cannot be made to succeed, the ring is marked broken: its state no
 * longer matches the wrapper's, nothing it answers can be trusted, and every later operation is
 * refused with ISO_ERR_IO, which fail-stops the device at its next write (cs_log.c). Refusing
 * is the safe answer and spinning is not: a retry that cannot make progress is bounded
 * (URING_TRANSIENT_TRIES) rather than repeated for as long as the kernel says "again".
 */

/* How often a transient refusal (a submit refused with -EAGAIN or -EBUSY, a completion with
 * -EAGAIN or -EINTR) is retried before the operation is failed. The waits between tries double
 * from 1 us to a 10 ms ceiling, so all of them together take about half a second -- long enough
 * for a moment's memory pressure to pass, short enough that a device which can no longer
 * complete IO is failed rather than left looking alive. */
#define URING_TRANSIENT_TRIES 64

/* How long ring_reap waits for the completion of an operation a broken ring still holds, before
 * it stops the process. An operation the kernel has been asked to cancel completes at once if it
 * has not started; one that has started is a single read or write of at most one transfer, so
 * a second is generous for any device that still answers at all. */
#define URING_REAP_NS (1000ull * 1000 * 1000)

#ifdef ISO_DEBUG
int (*cs_io_uring_seam)(cs_io_uring_seam_point at, int res);
#define SEAM(at, res) (cs_io_uring_seam ? cs_io_uring_seam((at), (res)) : (res))
#else
#define SEAM(at, res) (res)
#endif

static void ring_lock(uring_io *io)
{
	if (io->locked)
		pthread_mutex_lock(&io->lock);
}

static void ring_unlock(uring_io *io)
{
	if (io->locked)
		pthread_mutex_unlock(&io->lock);
}

/*
 * transient_retry
 *		Whether a transient refusal may be tried again, sleeping first.
 *
 * Counts the try in *tries; returns false once URING_TRANSIENT_TRIES have been made, and the
 * caller then fails the operation.
 */
static bool transient_retry(unsigned *tries)
{
	if (++*tries >= URING_TRANSIENT_TRIES)
		return false;
	unsigned shift = *tries < 14 ? *tries : 14;
	uint64_t ns = ISO_MIN((uint64_t)1000 << shift, (uint64_t)10 * 1000 * 1000);
	iso_sleep_ns(ns);
	return true;
}

/*
 * ring_break
 *		Mark the ring broken, say why once, and return the error for the operation.
 *
 * Caller holds the ring lock. Every later operation is refused (ring_refused).
 */
static int ring_break(uring_io *io, const char *why, int err)
{
	if (!io->broken)
		LOG_ERR("chunkstore: %s: the io_uring ring of this device %s (%s); every later read "
			"and write of it is refused, so the device fail-stops. Restart the node to "
			"open it with a new ring, and report this (#574)",
			io->path, why, strerror(err > 0 ? err : -err));
	io->broken = true;
	return err < 0 ? err : -err;
}

/*
 * ring_run
 *		Submit the one SQE the caller prepared and wait for its completion.
 *
 * Caller holds the ring lock and has taken `sqe` from io_uring_get_sqe and prepared it; nothing
 * else may be in the ring. Returns 0 with the completion's result in *res (a byte count, zero
 * for a sync, or a negative errno the operation itself failed with -- -EAGAIN and -EINTR there
 * mean it did not run and may be prepared again). Returns a negative errno when no completion
 * for this operation could be had; the ring is then broken (ring_break), and the operation may
 * still be in the submission queue (when the submit could not be made), but never in flight:
 * once it was submitted, the ring does not return before ring_reap has taken it back.
 *
 * NOTE: an operation submitted and not yet completed owns its buffer -- the caller's own
 * unless it fit the bounce buffer, and bounce_bytes is 0 by default -- and the caller frees or
 * reuses that buffer as soon as ISO_ERR_IO comes back. Every break after the submit therefore
 * goes through ring_reap: a wait that fails outright, a wait that says "again" or gives no
 * completion URING_TRANSIENT_TRIES times, and a completion that answers another operation.
 */
/*
 * ring_reap
 *		Take back the completion of an operation a broken ring still holds, or stop the process.
 *
 * Caller holds the ring lock and has just broken the ring (ring_break) with the operation tagged
 * `tag` submitted and its completion not taken. Until that completion is seen the kernel owns
 * the operation's buffer, and the caller is about to return ISO_ERR_IO and free or reuse it: a
 * read finishing later would land in reused memory, a write would put whatever the buffer then
 * holds on the device at the old offset. So the operation is cancelled by its tag and both its
 * own completion and the cancel's are waited for, URING_REAP_NS at most; any other completion
 * found on the way is discarded, since nothing waits for it in a broken ring. If the operation's
 * completion cannot be had the process is aborted: a store must not go on while the kernel may
 * still write through a buffer it has handed back, and a restart opens a new ring. The seam is
 * not consulted -- this is where a seam-injected failure leads, and it must see the real ring.
 */
static void ring_reap(uring_io *io, uint64_t tag)
{
	uint64_t until = iso_now_ns() + URING_REAP_NS;
	bool ours = false, cancelled = true;

	/* Tag 0 is never an operation's (ring_run counts from 1), so it marks the cancel. */
	struct io_uring_sqe *sqe = io_uring_get_sqe(&io->ring);
	if (sqe) {
		io_uring_prep_cancel64(sqe, tag, 0);
		io_uring_sqe_set_data64(sqe, 0);
		cancelled = io_uring_submit(&io->ring) != 1;
	}
	while (!(ours && cancelled) && iso_now_ns() < until) {
		struct io_uring_cqe *cqe = NULL;
		struct __kernel_timespec ts = { .tv_sec = 0, .tv_nsec = 10 * 1000 * 1000 };
		if (io_uring_wait_cqe_timeout(&io->ring, &cqe, &ts) != 0 || !cqe)
			continue; /* -ETIME, -EINTR: look again until the deadline */
		if (cqe->user_data == tag)
			ours = true;
		else if (cqe->user_data == 0)
			cancelled = true;
		io_uring_cqe_seen(&io->ring, cqe);
	}
	if (ours)
		return;
	LOG_ERR("chunkstore: %s: an operation of a broken io_uring ring did not complete within "
		"%llu ms of its cancel, so the kernel may still read or write a buffer the store "
		"is about to reuse; stopping the process rather than risk it. Check the device "
		"and the kernel log, then restart the node (#574)",
		io->path, (unsigned long long)(URING_REAP_NS / 1000000));
	abort();
}

static int ring_run(uring_io *io, struct io_uring_sqe *sqe, int *res)
{
	uint64_t tag = ++io->seq;
	io_uring_sqe_set_data64(sqe, tag);

	/* A submit that fails took nothing: the SQE is still in the ring, so it is the submit that
	 * is tried again, never the preparation. */
	unsigned tries = 0;
	for (;;) {
		int r = SEAM(CS_URING_SEAM_SUBMIT, 0);
		if (r == 0)
			r = io_uring_submit(&io->ring);
		if (r > 0 && io_uring_sq_ready(&io->ring) == 0)
			break;
		if (r >= 0 || r == -EAGAIN || r == -EBUSY || r == -EINTR) {
			if (transient_retry(&tries))
				continue;
			return ring_break(io, "refused a submission every time it was tried",
					  r < 0 ? r : -EAGAIN);
		}
		return ring_break(io, "refused a submission", r);
	}

	/* The operation is in flight from here on, whatever the wait says. An -EINTR is a signal
	 * (or a ptrace stop, or SIGSTOP and SIGCONT) that came while the thread slept: waiting
	 * again is the answer, and it is not a spin, since each one took a signal to happen. */
	struct io_uring_cqe *cqe = NULL;
	tries = 0;
	for (;;) {
		int r = SEAM(CS_URING_SEAM_WAIT, 0);
		if (r > 0)
			r = 0; /* the seam's "returned 0 with no completion" */
		else if (r == 0)
			r = io_uring_wait_cqe(&io->ring, &cqe);
		if (r == 0 && cqe)
			break;
		if (r == -EINTR)
			continue;
		if (r == 0 || r == -EAGAIN || r == -EBUSY) {
			if (transient_retry(&tries))
				continue;
			r = ring_break(io, "gave no completion for an operation in flight",
				       r < 0 ? r : -EAGAIN);
		} else {
			r = ring_break(io, "failed a wait for an operation in flight", r);
		}
		ring_reap(io, tag);
		return r;
	}

	if (cqe->user_data != tag) {
		io_uring_cqe_seen(&io->ring, cqe);
		int r = ring_break(io, "answered an operation with another one's completion", -EIO);
		ring_reap(io, tag);
		return r;
	}
	*res = SEAM(CS_URING_SEAM_RESULT, cqe->res);
	io_uring_cqe_seen(&io->ring, cqe);
	if (io_uring_cq_ready(&io->ring) != 0 || io_uring_sq_ready(&io->ring) != 0)
		return ring_break(io, "held more than the one operation it was given", -EIO);
	return 0;
}

/*
 * one_transfer
 *		One read or write, possibly partial, through the ring.
 *
 * Caller holds the ring lock. Returns what ring_run does, with the operation's result in *res.
 */
static int one_transfer(uring_io *io, bool write, void *buf, size_t len, uint64_t off, int *res)
{
	struct io_uring_sqe *sqe = io_uring_get_sqe(&io->ring);
	if (!sqe)
		return ring_break(io, "had no room for an operation it should have held", -ENOBUFS);

	bool fixed = io->bounce && len <= io->bounce_bytes;
	void *target = fixed ? io->bounce : buf;

	if (fixed && write)
		memcpy(io->bounce, buf, len);

	if (fixed) {
		if (write)
			io_uring_prep_write_fixed(sqe, 0, target, (unsigned)len, off, 0);
		else
			io_uring_prep_read_fixed(sqe, 0, target, (unsigned)len, off, 0);
	} else {
		if (write)
			io_uring_prep_write(sqe, 0, target, (unsigned)len, off);
		else
			io_uring_prep_read(sqe, 0, target, (unsigned)len, off);
	}
	if (io->fixed_file)
		sqe->flags |= IOSQE_FIXED_FILE;
	else
		sqe->fd = io->dev.fd;

	int r = ring_run(io, sqe, res);
	if (r == 0 && fixed && !write && *res > 0)
		memcpy(buf, io->bounce, (size_t)*res);
	return r;
}

/*
 * uring_transfer
 *		Read or write all of [off, off + len), looping over short transfers.
 *
 * Returns ISO_OK, ISO_ERR_FULL when the filesystem under a file-backed device has no room
 * (#206), or ISO_ERR_IO -- which the chunkstore takes as the disk's failure -- for anything else,
 * including a ring that has broken (#574). Takes and drops the ring lock.
 */
static iso_err uring_transfer(cs_io *base, bool write, void *buf, size_t len, uint64_t off)
{
	uring_io *io = (uring_io *)base;
	uint8_t *p = buf;
	size_t done = 0;
	unsigned tries = 0;
	iso_err rc = ISO_OK;

	ring_lock(io);
	if (io->broken) {
		CS_IO_ERR(base, write);
		rc = ISO_ERR_IO;
		goto out;
	}
	while (done < len) {
		int res = 0;
		if (one_transfer(io, write, p + done, len - done, off + done, &res) != 0) {
			CS_IO_ERR(base, write);
			rc = ISO_ERR_IO;
			goto out;
		}
		if (res < 0) {
			/* Its own completion says it did not run, so preparing it again cannot
			 * issue it twice; bounded, so a result that never changes fails the
			 * operation rather than spinning on it. */
			if (res == -EINTR || res == -EAGAIN) {
				if (transient_retry(&tries))
					continue;
				CS_IO_ERR(base, write);
				rc = ISO_ERR_IO;
				goto out;
			}
			rc = iso_err_from_errno(-res);
			/* A full filesystem is not a failing disk (#206; cs_io_sync.c says why). */
			if (rc != ISO_ERR_FULL)
				CS_IO_ERR(base, write);
			goto out;
		}
		if (res == 0) {
			/* Past the end of the device. A caller bug rather than a transient
			 * condition, and returning short would let it go unnoticed. */
			CS_IO_ERR(base, write);
			rc = ISO_ERR_IO;
			goto out;
		}
		done += (size_t)res;
		tries = 0;
	}

	if (write) {
		CS_IO_COUNT(base->writes, 1);
		CS_IO_COUNT(base->bytes_written, len);
	} else {
		CS_IO_COUNT(base->reads, 1);
		CS_IO_COUNT(base->bytes_read, len);
	}

out:
	ring_unlock(io);
	return rc;
}

static iso_err uring_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return uring_transfer(base, false, buf, len, off);
}

static iso_err uring_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	iso_err rc = cs_io_dev_medium_read(base, ((uring_io *)base)->medium_fd, buf, len, off);
	return rc == ISO_ERR_UNSUPPORTED ? uring_read(base, buf, len, off) : rc;
}

static iso_err uring_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	if (base->read_only)
		return ISO_ERR_PERM;
	/* The buffer is not written to on the write path; the cast is to share one function. */
	return uring_transfer(base, true, (void *)(uintptr_t)buf, len, off);
}

/*
 * uring_flush
 *		fdatasync the device through the ring.
 *
 * Returns ISO_OK once the kernel says everything written before the call is durable, and an
 * error -- counted as a write error -- otherwise, including a broken ring (#574). Takes and
 * drops the ring lock.
 */
static iso_err uring_flush(cs_io *base)
{
	uring_io *io = (uring_io *)base;
	if (base->read_only)
		return ISO_OK;

	ring_lock(io);
	int res = -EIO;
	unsigned tries = 0;
	for (;;) {
		if (io->broken)
			break;
		struct io_uring_sqe *sqe = io_uring_get_sqe(&io->ring);
		if (!sqe) {
			ring_break(io, "had no room for an operation it should have held", -ENOBUFS);
			break;
		}
		io_uring_prep_fsync(sqe, 0, IORING_FSYNC_DATASYNC);
		if (io->fixed_file)
			sqe->flags |= IOSQE_FIXED_FILE;
		else
			sqe->fd = io->dev.fd;
		if (ring_run(io, sqe, &res) != 0) {
			res = -EIO;
			break;
		}
		/* An fsync whose own completion says it did not run is issued again; nothing
		 * before it is acknowledged as durable until one has. */
		if (res != -EINTR && res != -EAGAIN)
			break;
		if (!transient_retry(&tries)) {
			res = -EIO;
			break;
		}
	}
	ring_unlock(io);

	if (res < 0) {
		CS_IO_ERR(base, true);
		return iso_err_from_errno(-res);
	}
	CS_IO_COUNT(base->flushes, 1);
	return ISO_OK;
}

static iso_err uring_discard(cs_io *base, uint64_t off, uint64_t len)
{
	uring_io *io = (uring_io *)base;
	if (base->read_only)
		return ISO_ERR_PERM;
	/* Zone resets and discards are ioctls; there is no ring operation for them, and putting
	 * one there would buy nothing -- they happen once per segment, not once per block. */
	return cs_io_dev_discard(&io->dev, off, len);
}

static iso_err uring_report_zones(cs_io *base, uint64_t zone, cs_io_zone *out, size_t n,
				  size_t *got)
{
	return cs_io_dev_report_zones(&((uring_io *)base)->dev, zone, out, n, got);
}

static iso_err uring_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	return cs_io_dev_zone_wp(&((uring_io *)base)->dev, off, wp);
}

static iso_err uring_room(cs_io *base, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	/* A statfs, not a ring operation: it is asked once a tick, not once a block. */
	return cs_io_dev_room(&((uring_io *)base)->dev, avail, total, grow);
}

static uint64_t uring_size(cs_io *base)
{
	return ((uring_io *)base)->dev.size;
}

static void uring_close(cs_io *base)
{
	uring_io *io = (uring_io *)base;

	if (io->ring_ready) {
		if (io->bounce)
			io_uring_unregister_buffers(&io->ring);
		if (io->fixed_file)
			io_uring_unregister_files(&io->ring);
		io_uring_queue_exit(&io->ring);
	}
	if (io->locked)
		pthread_mutex_destroy(&io->lock);
	if (io->bounce)
		iso_aligned_free(io->bounce);
	if (io->dev.fd >= 0) {
		/* After the close's checkpoint, which flushed itself: nothing new is made durable
		 * here, but a failure means something was not, and is said (#438, minor 65). */
		if (!base->read_only && fdatasync(io->dev.fd) != 0)
			LOG_ERR("chunkstore: the last fdatasync of a device as it closed failed: %s; "
				"what it wrote since its last checkpoint may not be on it. Check the "
				"disk",
				strerror(errno));
		close(io->dev.fd);
	}
	if (io->medium_fd >= 0)
		close(io->medium_fd);
	free(io);
}

#ifdef ISO_DEBUG
/*
 * cs_io_uring_held
 *		What the ring holds untaken: its ready submissions plus its ready completions.
 *
 * Debug builds only, for the tests of #574. Takes and drops the ring lock.
 */
unsigned cs_io_uring_held(cs_io *base)
{
	uring_io *io = (uring_io *)base;
	ring_lock(io);
	unsigned n = io_uring_sq_ready(&io->ring) + io_uring_cq_ready(&io->ring);
	ring_unlock(io);
	return n;
}
#endif

static const cs_io_ops uring_ops = {
	.name = "uring",
	.read = uring_read,
	.read_medium = uring_read_medium,
	.write = uring_write,
	.flush = uring_flush,
	.discard = uring_discard,
	.zone_wp = uring_zone_wp,
	.report_zones = uring_report_zones,
	.room = uring_room,
	.size = uring_size,
	.close = uring_close,
};

/* ------------------------------------------------------------------ open */

cs_io *cs_io_uring_open(const char *path, const cs_io_uring_opts *opts, char *err, size_t errsize)
{
	cs_io_uring_opts defaults;
	if (!opts) {
		cs_io_uring_opts_defaults(&defaults);
		opts = &defaults;
	}

	cs_io_dev dev;
	if (cs_io_dev_open(path, opts->read_only, opts->direct, opts->create, opts->size, &dev,
			   err, errsize) != ISO_OK)
		return NULL;

	uring_io *io = iso_xcalloc(1, sizeof *io);
	io->dev = dev;
	iso_strlcpy(io->path, path, sizeof io->path);
	io->medium_fd = cs_io_dev_medium_open(dev.fd, path);
	io->base.ops = &uring_ops;
	io->base.read_only = opts->read_only;
	io->base.block_size = opts->block_size ? opts->block_size : CS_DEFAULT_BLOCK_SIZE;
	io->base.zoned = dev.zoned;
	io->base.zone_bytes = dev.zone_bytes;
	io->base.conventional_zones = dev.conventional_zones;
	io->base.max_open_zones = dev.max_open_zones;
	io->base.zone_capacity = dev.zone_capacity;
	io->base.max_active_zones = dev.max_active_zones;

#define BAIL(...)                                            \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		uring_close(&io->base);                      \
		return NULL;                                 \
	} while (0)

	unsigned depth = opts->queue_depth ? opts->queue_depth : 64;

	struct io_uring_params params;
	memset(&params, 0, sizeof params);
	if (opts->single_issuer) {
		/* Only when the caller promises one thread. DEFER_TASKRUN in particular makes the
		 * kernel run completion work in the submitting task, which is a large win and an
		 * outright bug if a second thread submits. */
		params.flags = IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
			       IORING_SETUP_COOP_TASKRUN;
	}

	int r = io_uring_queue_init_params(depth, &io->ring, &params);
	if (r < 0 && opts->single_issuer) {
		/* Older kernels have neither flag. The backend still works without them. */
		memset(&params, 0, sizeof params);
		r = io_uring_queue_init_params(depth, &io->ring, &params);
	}
	if (r < 0)
		BAIL("%s: io_uring_queue_init: %s", path, strerror(-r));
	io->ring_ready = true;

	if (!opts->single_issuer) {
		pthread_mutex_init(&io->lock, NULL);
		io->locked = true;
	}

	/* Registering the file lets every SQE name it by index instead of by descriptor, which is
	 * the difference between a lookup in the fd table per operation and none. */
	r = io_uring_register_files(&io->ring, &io->dev.fd, 1);
	if (r == 0)
		io->fixed_file = true;
	else
		LOG_DEBUG("chunkstore: %s: io_uring_register_files: %s (continuing without)", path,
			  strerror(-r));

	if (opts->bounce_bytes) {
		size_t bytes = ISO_ALIGN_UP(opts->bounce_bytes, (size_t)io->base.block_size);
		io->bounce = iso_aligned_alloc(io->base.block_size, bytes);
		memset(io->bounce, 0, bytes);

		struct iovec iov = { .iov_base = io->bounce, .iov_len = bytes };
		r = io_uring_register_buffers(&io->ring, &iov, 1);
		if (r == 0) {
			io->bounce_bytes = bytes;
		} else {
			LOG_DEBUG("chunkstore: %s: io_uring_register_buffers: %s (continuing "
				  "without)",
				  path, strerror(-r));
			iso_aligned_free(io->bounce);
			io->bounce = NULL;
		}
	}

#undef BAIL
	return &io->base;
}
#endif /* !TSDB_RAWCS_NO_URING */
