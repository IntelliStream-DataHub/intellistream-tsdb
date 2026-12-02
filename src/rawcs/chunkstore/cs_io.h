/* SPDX-License-Identifier: AGPL-3.0-only */
/* Block device IO behind a vtable.
 *
 * Two implementations exist, and the split is deliberate (plan section 3):
 *
 *   cs_io_sync    plain pread/pwrite. Used by mount-time recovery scans, by cs_tool and by the
 *                 unit tests -- code that runs once, or outside a worker, and gains nothing from
 *                 a ring.
 *   cs_io_uring   the production path: registered files and buffers, fixed reads and writes,
 *                 datasync SQEs, issued on the calling worker's own ring (M1, later in this
 *                 milestone).
 *
 * The vtable also makes fault injection possible without threading a flag through every call
 * site: cs_io_fault wraps another backend and can fail a write, tear it, or fail a read, which is
 * how the crash-consistency tests reach the code paths that matter.
 *
 * All offsets and lengths are in bytes and must be block-aligned; the chunkstore never issues an
 * unaligned IO, because O_DIRECT would reject it.
 */
#ifndef ISO_CHUNKSTORE_CS_IO_H
#define ISO_CHUNKSTORE_CS_IO_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_format.h"
#include "common/clock.h"
#include "common/rate.h"
#include "common/util.h"

typedef struct cs_io cs_io;

/* Count on, and read, one of `cs_io`'s counters: relaxed, since a statistic orders nothing. */
#define CS_IO_COUNT(field, n) atomic_fetch_add_explicit(&(field), (uint64_t)(n), memory_order_relaxed)
#define CS_IO_COUNTED(field) atomic_load_explicit(&(field), memory_order_relaxed)
/* One refused operation of a backend `io`, a write when `w` (plan 27m, 12). */
#define CS_IO_ERR(io, w)                                                   \
	do {                                                               \
		CS_IO_COUNT((io)->io_errors, 1);                           \
		if (w)                                                     \
			CS_IO_COUNT((io)->write_errors, 1);                \
		else                                                       \
			CS_IO_COUNT((io)->read_errors, 1);                 \
	} while (0)

/* How a device handles overlapping tracks (plan section 3a). */
typedef enum {
	CS_ZONED_NONE = 0,        /* a conventional drive, or drive-managed SMR pretending to be one */
	CS_ZONED_HOST_AWARE,      /* exposes zones but still accepts random writes */
	CS_ZONED_HOST_MANAGED,    /* rejects any write that is not at a zone's write pointer */
} cs_zoned_model;

const char *cs_zoned_model_name(cs_zoned_model m);

/* A zone's condition as REPORT ZONES gives it (ZBC's ZC1..ZC7, in the kernel's numbering, so
 * BLK_ZONE_COND_* maps across unchanged). Only EMPTY is acted on today (plan 3b-4-z7a): the
 * allocator takes such a zone first. READONLY and OFFLINE are z7b's. */
typedef enum {
	CS_ZONE_COND_NOT_WP = 0x0, /* conventional: no write pointer */
	CS_ZONE_COND_EMPTY = 0x1,
	CS_ZONE_COND_IMP_OPEN = 0x2,
	CS_ZONE_COND_EXP_OPEN = 0x3,
	CS_ZONE_COND_CLOSED = 0x4,
	CS_ZONE_COND_READONLY = 0xd,
	CS_ZONE_COND_FULL = 0xe,
	CS_ZONE_COND_OFFLINE = 0xf,
} cs_zone_cond;

/* One zone as the device reported it. Every field is in bytes from the device's start (`len`,
 * `capacity`: bytes). */
typedef struct {
	uint64_t start;
	uint64_t len;      /* the zone's size: zone_bytes, or less for a runt last zone */
	uint64_t capacity; /* how much of it can be written; `len` when the drive does not say */
	uint64_t wp;       /* the write pointer; a conventional zone's end, as `zone_wp` answers */
	bool conventional;
	uint8_t cond; /* cs_zone_cond */
} cs_io_zone;


typedef struct {
	const char *name;

	/* Return ISO_OK, or a negative iso_err. A short read or write is an error, never a
	 * partial success: the caller has no sensible way to resume one. */
	iso_err (*read)(cs_io *io, void *buf, size_t len, uint64_t off);
	iso_err (*write)(cs_io *io, const void *buf, size_t len, uint64_t off);

	/* A read whose bytes must come from the medium, not from the kernel's page cache: the
	 * scrub's, the quarantine probe's and the liveness probe's, each of which exists to ask
	 * the disk (#355, plan 28w W7). A node opens its devices buffered, so an ordinary read of
	 * anything written or read in the last minutes is answered from memory, and a scrub of a
	 * freshly filled disk, or a probe re-reading a weak block five times, learns nothing about
	 * the platter. The kernel backends make this read through a second, O_DIRECT descriptor of
	 * the same file (which first writes back any dirty pages of the range, so what it reads is
	 * what the device now holds); a backend opened O_DIRECT, or one on a filesystem that
	 * refuses O_DIRECT (tmpfs, whose medium IS the memory), reads as `read` does. A wrapper
	 * passes it to the backend it wraps. NULL means the same as `read`, which is right for a
	 * backend that has no cache between it and its medium. `buf`, `off` and `len` are
	 * multiples of the device's block size, as every read of a chunkstore device is; one that
	 * is not is read through the cache. */
	iso_err (*read_medium)(cs_io *io, void *buf, size_t len, uint64_t off);

	/* fdatasync: the data must be durable, the inode timestamps need not be. */
	iso_err (*flush)(cs_io *io);

	/* Release a range so the device can reuse it.
	 *
	 * On a zoned device this is a zone reset, which is not merely an optimisation: it is the
	 * only way to make a sequential zone writable again, and it also erases the zone, so the
	 * caller must not additionally zero anything inside it. On a conventional device it is
	 * BLKDISCARD, and on a file a hole punch. A device that supports none of these returns
	 * ISO_ERR_UNSUPPORTED and the caller carries on. */
	iso_err (*discard)(cs_io *io, uint64_t off, uint64_t len);

	/* The write pointer of the zone holding `off`, as a byte offset from the start of the
	 * device. ISO_ERR_UNSUPPORTED on a device without zones.
	 *
	 * A full scan of a sequential zone has to stop here rather than at the end of the zone:
	 * everything past the pointer has never been written, and on a drive that returns
	 * undefined bytes for it, walking past is how a rebuild invents records. */
	iso_err (*zone_wp)(cs_io *io, uint64_t off, uint64_t *wp);

	/* Zones `zone`, `zone + 1`, ... (numbered from the device's start in `zone_bytes` steps) into
	 * `out`, at most `n` of them; `*got` is how many were answered, which may be fewer, as
	 * BLKREPORTZONE's may, and is 0 only past the last zone. ISO_ERR_UNSUPPORTED on a device
	 * without zones; NULL is the same answer. cs_io_report_zones_all loops over this. */
	iso_err (*report_zones)(cs_io *io, uint64_t zone, cs_io_zone *out, size_t n, size_t *got);

	/* The underlying file descriptor, or -1 for a backend that has none.
	 *
	 * Exposed for one caller and stated narrowly because of it: isokv maps a region of a
	 * metadata vdev read-only, and a mapping needs a descriptor (plan section 23, 94-b). It is
	 * for mapping, not for reading or writing behind this interface's back -- a wrapper that
	 * tears or delays a write would be bypassed by anyone who did. The one other caller is the
	 * zoned wrap, which reopens the pread backend's own descriptor O_DIRECT to read a reset's
	 * pre-image (#552), and only when that backend is its inner, with nothing between. */
	int (*fd)(cs_io *io);

	/* What the filesystem holding a file-backed device has free for it, and its size, in bytes
	 * (`fstatvfs`: an unprivileged writer's room, the root reserve in neither figure). A block
	 * device has no filesystem under it and answers ISO_ERR_UNSUPPORTED, as does a backend that
	 * cannot say; NULL is the same answer (#206).
	 *
	 * A sparse file takes the host's space as it fills, so this is the room a device's writes
	 * still have, which no figure of the device's own can tell: its segments may be free while
	 * the filesystem under them is not.
	 *
	 * `grow` is the part of the file not yet allocated (its size less what `st_blocks` says it
	 * holds): the most its writes can still take from that filesystem. A file allocated whole --
	 * `--preallocate`, or `fallocate` by an operator -- answers 0, and on a filesystem that
	 * overwrites in place its writes need no room at all. */
	iso_err (*room)(cs_io *io, uint64_t *avail, uint64_t *total, uint64_t *grow);

	uint64_t (*size)(cs_io *io);
	void (*close)(cs_io *io);
} cs_io_ops;

struct cs_io {
	const cs_io_ops *ops;
	uint32_t block_size;
	bool read_only;

	/* Set when the backend is a zoned block device, so callers know that `discard` resets and
	 * that writes must be at a write pointer.
	 *
	 * `conventional_zones` are the randomly writable ones at the front. The reserved area --
	 * the superblock and the two alternating checkpoint roots -- is rewritten in place and can
	 * only live there (plan section 3a). */
	cs_zoned_model zoned;
	uint64_t zone_bytes;
	uint64_t conventional_zones;
	uint32_t max_open_zones;

	/* What the drive reports of its zones besides their size (plan 3b, z1b), and what the
	 * format and the open refuse (cs_zoned_geometry_check, plan 3b-4-z4). The zoned wrapper
	 * fills them, and a kernel device's open reads them from sysfs and the first sequential
	 * zone. `max_active_zones` is the most zones that may hold data without being full (0: no
	 * limit); `zone_capacity` is how much of a sequential zone is writable, in bytes (0: not
	 * known, taken as all of it, `zone_bytes`). */
	uint32_t max_active_zones;
	uint64_t zone_capacity;

	/* Counters, for tests and for the device metrics.
	 *
	 * **Atomic, because the flush is not under the device lock** (#105, plan 17i-0). `cs_sync`
	 * flushes holding only `flush_lock`, so the storage flush thread counts `flushes` and
	 * `io_errors` while the loop reads them in `cs_stat` under `dev->lock` -- and while a GC,
	 * holding `dev->lock` but not `flush_lock`, counts a flush of its own. A plain counter there
	 * was a data race ThreadSanitizer reported on every storage node, and two flushes counting
	 * at once lost one. Every access is a single atomic operation; nothing is ordered by them,
	 * so the backends count through CS_IO_COUNT, relaxed: the same `lock add` on x86 as a
	 * sequentially consistent one, and under ThreadSanitizer no synchronisation on the counter
	 * -- which, sequentially consistent, made every device read a sync point between every
	 * thread doing I/O and doubled the time of a daemon test in that build. */
	_Atomic uint64_t reads;
	_Atomic uint64_t writes;
	_Atomic uint64_t flushes;
	_Atomic uint64_t bytes_read;
	_Atomic uint64_t bytes_written;
	_Atomic uint64_t io_errors;
	/* The same refusals by direction (plan 27m, 12; M16-2), so `isopool status` prints zpool's
	 * READ and WRITE: a flush and a discard are writes. `io_errors` stays their total, which is
	 * what every reader before the split reads. Counted together, by CS_IO_ERR. */
	_Atomic uint64_t read_errors;
	_Atomic uint64_t write_errors;

	/* What this device turns out to be able to do (plan section 15a). Capacity, not load: the
	 * read wrapper is synchronous and runs under the device lock, so the busy spans it measures
	 * cannot overlap. `read_rate` is written under the device lock. `write_rate` is what a flush made durable
	 * (plan 28-rcv2 k, #1874): a write returns once a cache holds it -- the page cache on a
	 * file, the drive's or the HBA's volatile cache under O_DIRECT (E1 read 1.6-2.9 GB/s off
	 * HDDs that took ~75 MB/s) -- so timing the write measured the cache. Each successful write
	 * adds its bytes to the epoch (`epoch_bytes`, from `epoch_start_ns`, the first such write's
	 * start); a flush takes the epoch when it begins -- every write it holds completed before, so
	 * the flush covers them -- and when it ends notes epoch_bytes / (end - start), where start is
	 * epoch_start_ns but never earlier than `epoch_charged_ns`, the end of the last flush that
	 * noted a sample when this one took its epoch. All those bytes reached stable media inside
	 * that span, so the sample is a lower bound of what the device sustains -- but for one
	 * thing (#1859): a write whose bytes reach the device before a flush is issued, but
	 * whose epoch add comes after that flush's take, is made durable by that flush and counted
	 * in the next one's sample, after the clip. The bytes move between neighbouring samples
	 * and the time does not, so inside a one-second bucket of iso_rate they cancel but for the
	 * bucket's edges: a bucket overstates by at most the bytes in flight at its first take, one
	 * write per writing thread (one MiB a second, 2%, at a disk's rate under a rebuild's
	 * CHUNK_PUTs). A floor that never overstates would have to go back to the take, and that is
	 * the double charge below. The clip is what
	 * keeps the bound tight: a write landing during flush N opens epoch N+1 inside N's span, and
	 * without it back-to-back flushes -- the sync thread under a rebuild's CHUNK_PUTs -- charged
	 * that stretch to both, reading as low as half the drive's rate (review F1). Spans of
	 * flushes taken one after another tile; flushes that overlap (a checkpoint's during the sync
	 * thread's) share a floor and charge their overlap twice, which only understates. The floor
	 * is the one read at the take, never a later end: an earlier-taken flush that ends last would
	 * otherwise be clipped short and overstate. Flushes run under flush_lock or the device lock
	 * and writes under the device lock, so the epoch, `epoch_charged_ns` and `write_rate` are
	 * guarded by `epoch_lock`, a spinlock held for a few stores; read the rate through
	 * cs_io_write_rate. */
	iso_rate read_rate;
	iso_rate write_rate;
	_Atomic bool epoch_lock;
	uint64_t epoch_bytes;	   /* written since the last flush took its epoch */
	uint64_t epoch_start_ns;   /* iso_now_ns() at the first of them began */
	uint64_t epoch_charged_ns; /* end of the last flush that noted a sample; 0 before one */

	/* When the operation outstanding in each slot began, on iso_now_ns(); 0 when none is (plan
	 * 28p, #327). A slot is one thread's at a time: CS_IO_FG the reads and writes made under the
	 * device lock (cs_io_read, cs_io_write), CS_IO_BG the maintenance thread's (the scrub's, the
	 * quarantine's), CS_IO_PROBE the liveness probe's, CS_IO_GC the collector's reads of its
	 * victim, made without the device lock (plan 28m, #562), and the CS_IO_FLUSHES slots from
	 * CS_IO_FLUSH the flushes -- several, each claimed whole by the flush that stamps it,
	 * because flushes DO overlap (the storage flush thread holds only flush_lock, a log append,
	 * a checkpoint and a collection hold only the device lock) and a slot two of them wrote
	 * would show the stuck one as idle the moment the other ended. So a read stuck in the
	 * drive's error recovery, or an fdatasync that never returns, shows here, from any thread,
	 * while it is stuck, and the node reports the device rather than waiting on it
	 * (cs_busy_ns). */
	_Atomic uint64_t since[8];
};

enum { CS_IO_FG = 0, CS_IO_BG, CS_IO_PROBE, CS_IO_GC, CS_IO_FLUSH, CS_IO_FLUSHES = 4,
       CS_IO_SLOTS = CS_IO_FLUSH + CS_IO_FLUSHES };
_Static_assert(CS_IO_SLOTS == 8, "cs_io.since has a slot for each");

static inline void cs_io_begin(cs_io *io, unsigned slot, uint64_t now)
{
	atomic_store_explicit(&io->since[slot], now ? now : 1, memory_order_relaxed);
}

static inline void cs_io_end(cs_io *io, unsigned slot)
{
	atomic_store_explicit(&io->since[slot], 0, memory_order_relaxed);
}

/* How long the oldest operation outstanding on `io` has been, at `now`; 0 when none is. */
static inline uint64_t cs_io_busy_ns(cs_io *io, uint64_t now)
{
	uint64_t oldest = 0;
	for (unsigned i = 0; i < CS_IO_SLOTS; i++) {
		uint64_t t = atomic_load_explicit(&io->since[i], memory_order_relaxed);
		if (t && (!oldest || t < oldest))
			oldest = t;
	}
	return oldest && now > oldest ? now - oldest : 0;
}

static inline iso_err cs_io_read(cs_io *io, void *buf, size_t len, uint64_t off)
{
	uint64_t t0 = iso_now_ns();
	cs_io_begin(io, CS_IO_FG, t0);
	iso_err rc = io->ops->read(io, buf, len, off);
	cs_io_end(io, CS_IO_FG);
	if (rc == ISO_OK) {
		uint64_t t1 = iso_now_ns();
		iso_rate_note_busy(&io->read_rate, len, t1 - t0, t1);
	}
	return rc;
}

static inline void cs_io_epoch_lock(cs_io *io)
{
	while (atomic_exchange_explicit(&io->epoch_lock, true, memory_order_acquire))
		;
}

static inline void cs_io_epoch_unlock(cs_io *io)
{
	atomic_store_explicit(&io->epoch_lock, false, memory_order_release);
}

/* A write that landed, begun at `t0`, joins the epoch the next flush makes durable. */
static inline void cs_io_epoch_add(cs_io *io, size_t len, uint64_t t0)
{
	cs_io_epoch_lock(io);
	if (!io->epoch_bytes)
		io->epoch_start_ns = t0;
	io->epoch_bytes += len;
	cs_io_epoch_unlock(io);
}

/* The write rate in force (iso_rate_peak) and how many samples it rests on, read under the epoch
 * lock, from any thread. */
static inline void cs_io_write_rate(cs_io *io, uint64_t *peak, uint64_t *samples)
{
	cs_io_epoch_lock(io);
	*peak = iso_rate_peak(&io->write_rate);
	*samples = io->write_rate.samples;
	cs_io_epoch_unlock(io);
}

/* No rate noted here: the write's return says only that a cache holds the bytes (see
 * `write_rate`). The flush that makes them durable notes it. */
static inline iso_err cs_io_write(cs_io *io, const void *buf, size_t len, uint64_t off)
{
	uint64_t t0 = iso_now_ns();
	cs_io_begin(io, CS_IO_FG, t0);
	iso_err rc = io->ops->write(io, buf, len, off);
	cs_io_end(io, CS_IO_FG);
	if (rc == ISO_OK)
		cs_io_epoch_add(io, len, t0);
	return rc;
}

/* A read or write by a thread that does not hold the device lock (plan 28p): its own slot, and no
 * rate noted -- the rates are written under the lock, and these spans may overlap one that is.
 * `*took_ns`, when asked for, is how long it took, for a caller that notes it once it has the lock
 * back. */
static inline iso_err cs_io_read_from(cs_io *io, unsigned slot, void *buf, size_t len,
				      uint64_t off, uint64_t *took_ns)
{
	uint64_t t0 = iso_now_ns();
	cs_io_begin(io, slot, t0);
	iso_err rc = io->ops->read(io, buf, len, off);
	cs_io_end(io, slot);
	if (took_ns)
		*took_ns = iso_now_ns() - t0;
	return rc;
}

/* A wrapper's read of the backend it wraps: through its ops, not cs_io_read, because the rate and
 * the slot are the outer backend's (plan 28p), and through `read_medium` when `medium` is set and
 * the inner has one, so a medium read stays one all the way down (#355). */
static inline iso_err cs_io_inner_read(cs_io *inner, bool medium, void *buf, size_t len,
				       uint64_t off)
{
	if (medium && inner->ops->read_medium)
		return inner->ops->read_medium(inner, buf, len, off);
	return inner->ops->read(inner, buf, len, off);
}

/* As cs_io_read_from, through the backend's `read_medium`: the bytes come from the device, not
 * the page cache (#355). For the reads that exist to test the medium -- a scrub, a probe. */
static inline iso_err cs_io_read_medium_from(cs_io *io, unsigned slot, void *buf, size_t len,
					     uint64_t off, uint64_t *took_ns)
{
	uint64_t t0 = iso_now_ns();
	cs_io_begin(io, slot, t0);
	iso_err rc = io->ops->read_medium ? io->ops->read_medium(io, buf, len, off)
					  : io->ops->read(io, buf, len, off);
	cs_io_end(io, slot);
	if (took_ns)
		*took_ns = iso_now_ns() - t0;
	return rc;
}

static inline iso_err cs_io_write_from(cs_io *io, unsigned slot, const void *buf, size_t len,
				       uint64_t off)
{
	uint64_t t0 = iso_now_ns();
	cs_io_begin(io, slot, t0);
	iso_err rc = io->ops->write(io, buf, len, off);
	cs_io_end(io, slot);
	if (rc == ISO_OK)
		cs_io_epoch_add(io, len, t0);
	return rc;
}

static inline iso_err cs_io_flush(cs_io *io)
{
	/* Claim a flush slot whole: a compare-and-swap from idle, so two overlapping flushes never
	 * share one and the end of the quick one cannot hide the stuck one. Past CS_IO_FLUSHES
	 * flushes at once -- the flush thread, a log append, a checkpoint and a collection are the
	 * most there are -- the extra goes unstamped, which only under-reports. */
	uint64_t now = iso_now_ns();
	unsigned slot = CS_IO_SLOTS;
	for (unsigned i = CS_IO_FLUSH; i < CS_IO_SLOTS; i++) {
		uint64_t idle = 0;
		if (atomic_compare_exchange_strong_explicit(&io->since[i], &idle, now ? now : 1,
							   memory_order_relaxed,
							   memory_order_relaxed)) {
			slot = i;
			break;
		}
	}
	/* The epoch is taken before the flush is issued: every write in it has returned, so this
	 * flush covers it. A write that lands meanwhile opens the next epoch, for the next flush --
	 * this one may or may not hold it, and charging it here could only overstate the rate. */
	cs_io_epoch_lock(io);
	uint64_t bytes = io->epoch_bytes, since = io->epoch_start_ns;
	if (since < io->epoch_charged_ns)
		since = io->epoch_charged_ns;
	io->epoch_bytes = 0;
	cs_io_epoch_unlock(io);
	iso_err rc = io->ops->flush(io);
	if (slot < CS_IO_SLOTS)
		cs_io_end(io, slot);
	/* A refused flush made nothing durable: no sample, and its bytes are not handed on (the
	 * device fail-stops on it). */
	if (rc == ISO_OK && bytes) {
		uint64_t end = iso_now_ns();
		cs_io_epoch_lock(io);
		iso_rate_note_busy(&io->write_rate, bytes, end > since ? end - since : 0, end);
		/* Only a noted span moves the floor: a flush with nothing in its epoch, or a refused
		 * one, charged no time, so what it drained of the next epoch's writes stays charged
		 * to that epoch. */
		if (end > io->epoch_charged_ns)
			io->epoch_charged_ns = end;
		cs_io_epoch_unlock(io);
	}
	return rc;
}

static inline iso_err cs_io_discard(cs_io *io, uint64_t off, uint64_t len)
{
	return io->ops->discard(io, off, len);
}

/* The descriptor to map, or -1. See the `fd` op: this is for `mmap` and nothing else. */
static inline int cs_io_fd(cs_io *io)
{
	return io->ops->fd ? io->ops->fd(io) : -1;
}

/* The host filesystem's room for a file-backed device (the `room` op), or ISO_ERR_UNSUPPORTED. */
static inline iso_err cs_io_room(cs_io *io, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	if (!io->ops->room)
		return ISO_ERR_UNSUPPORTED;
	return io->ops->room(io, avail, total, grow);
}

static inline uint64_t cs_io_size(cs_io *io)
{
	return io->ops->size(io);
}

/* What the device says its block is, or 0 when it does not say (a plain file). A caller sizing a
 * region before a format needs this, because the format picks the same number. */
static inline uint32_t cs_io_block_size(cs_io *io)
{
	return io->block_size;
}

/*
 * The write pointer of the zone holding `off`, or ISO_ERR_UNSUPPORTED.
 *
 * Asked only of a host-managed drive. A host-aware one is laid out conventional and written at
 * random (plan 3b-4-z4, R13), and ZBC leaves a sequential-write-preferred zone's pointer invalid
 * once it is written out of order, so its pointer bounds nothing a store wrote: a scan cut at it
 * would drop acknowledged records (#1283). The backends refuse it too (cs_io_dev_zone_wp);
 * this keeps every caller and every wrapper on the one rule.
 */
static inline iso_err cs_io_zone_wp(cs_io *io, uint64_t off, uint64_t *wp)
{
	if (io->zoned != CS_ZONED_HOST_MANAGED || !io->ops->zone_wp)
		return ISO_ERR_UNSUPPORTED;
	return io->ops->zone_wp(io, off, wp);
}

static inline iso_err cs_io_report_zones(cs_io *io, uint64_t zone, cs_io_zone *out, size_t n,
					 size_t *got)
{
	*got = 0;
	if (!io->ops->report_zones)
		return ISO_ERR_UNSUPPORTED;
	return io->ops->report_zones(io, zone, out, n, got);
}

/* How many zones REPORT ZONES is asked for at once: one ioctl per 4096, so a 74k-zone drive is
 * read in 18 calls at open (plan 3b-4-z7a). */
#define CS_IO_REPORT_BATCH 4096

uint64_t cs_io_zone_bound(cs_io *io);
iso_err cs_io_report_zones_all(cs_io *io, cs_io_zone *out, uint64_t max, uint64_t *answered);

void cs_io_close(cs_io *io);

/* ------------------------------------------------------------------ synchronous backend */

typedef struct {
	bool read_only;
	bool direct;       /* O_DIRECT asked for; a host-managed drive is direct regardless */
	bool create;       /* create the file if absent (tests and the VM tier) */
	uint64_t size;     /* when creating: the size to give the file */
	uint32_t block_size;
	/*
	 * Claim a block device exclusively (O_EXCL) for as long as it is open, as mkfs does. The
	 * kernel refuses the claim while the device is mounted, a swap device, a member a RAID,
	 * LVM or device-mapper set holds, or claimed by another program, and refuses those to
	 * others while it holds it. Every init sets it. A read-write open of a block device is
	 * claimed on the descriptor it keeps anyway (cs_io_open_flags, #491), so a running node
	 * holds its devices the same way and this flag adds a second claim only to a read-only
	 * open (a dry run, `isod check`). A plain file has no claim and ignores it.
	 */
	bool exclusive;
} cs_io_sync_opts;

void cs_io_sync_opts_defaults(cs_io_sync_opts *o);

/* Open a path as a device. Returns NULL and fills `err` on failure; a block device another
 * holds, when `exclusive` is asked for, is such a failure and its message says what to look at. */
cs_io *cs_io_sync_open(const char *path, const cs_io_sync_opts *opts, char *err, size_t errsize);

/* What the device says about its own geometry, so `isod device init` can choose a block size
 * instead of asking the operator to (section 0a).
 *
 * `logical` is the smallest addressable unit and the alignment O_DIRECT demands; `physical` is
 * the unit the drive actually reads and writes internally. Writing below the physical sector
 * makes the drive do a read-modify-write, which is precisely the amplification an append-only log
 * exists to avoid, so the block size is chosen from `physical`. Devices reporting a 64 KiB or
 * larger native sector are now shipping, and the format supports up to 128 KiB.
 *
 * A plain file reports the filesystem's block size, which is fine: the tests and the VM tier run
 * on files. */
typedef struct {
	uint32_t logical_sector;
	uint32_t physical_sector;
	uint64_t size;
	bool is_block_device;
	bool rotational;

	/* Zoned geometry. Meaningful only when `zoned` is not CS_ZONED_NONE.
	 *
	 * `conventional_zones` is the count at the front of the device that accept random writes;
	 * the reserved area (superblock and the two alternating checkpoint roots) has to live
	 * there, because those blocks are rewritten in place and a sequential zone forbids it. A
	 * host-managed drive reporting zero of them cannot hold this metadata at all. */
	cs_zoned_model zoned;
	uint64_t zone_bytes;
	uint64_t zone_count;
	uint64_t conventional_zones;
	uint32_t max_open_zones;
	uint64_t zone_capacity;      /* as in cs_io; 0 when not known */
	uint32_t max_active_zones;   /* as in cs_io; 0 for no limit */
} cs_io_probe_info;

/* Look at a device or file without writing to it or claiming it (cs_io_sync.c). */
iso_err cs_io_probe(const char *path, cs_io_probe_info *out, char *err, size_t errsize);

/* Refuse a host-managed drive for a metadata vdev, from its probe, and word the warning for a
 * host-aware one into `warn` (cs_io_sync.c). */
iso_err cs_io_metadata_zoned_check(const char *path, const cs_io_probe_info *zp, char *err,
				   size_t errsize, char *warn, size_t warnsize);

/* The warning for a host-managed drive whose kernel may reorder its zone writes (cs_io_sync.c). */
bool cs_io_hm_order_warning(const char *path, const char *qdir, const char *release, char *out,
			    size_t outsize);

/* The warning for a drive shingled behind a conventional face, for `isod device init`
 * (cs_io_sync.c). */
bool cs_io_drive_managed_warning(const char *path, char *out, size_t outsize);

/* Whether sysfs says a device number's medium spins: 1, 0, or -1 unknown (sysfs_root NULL = /sys). */
int cs_io_devnum_rotational(const char *sysfs_root, unsigned maj, unsigned min);

/* True only when the device under `path` -- the node itself, or a file's filesystem -- is known to
 * spin; unknown is false. */
bool cs_io_path_is_rotational(const char *path, const char *sysfs_root);

/* The block size to format with, given what the device reports: the physical sector, clamped into
 * the range the format supports and rounded up to a power of two. */
uint32_t cs_io_pick_block_size(const cs_io_probe_info *info);

/* ------------------------------------------------------------------ fault injection
 *
 * Wraps another backend. Compiled into every build, so the release suite runs the same fault
 * tests as the debug one, and constructed only by a test wrapping a device's backend by hand: no
 * configuration and no path in the daemon makes one.
 */
typedef enum {
	CS_FAULT_NONE = 0,
	CS_FAULT_WRITE_EIO,   /* the write fails outright */
	CS_FAULT_WRITE_TEAR,  /* only the first `tear_bytes` land, then the write "fails" */
	CS_FAULT_WRITE_LOST,  /* the write reports success but never reaches the platter */
	CS_FAULT_READ_EIO,
	CS_FAULT_READ_CORRUPT, /* the read succeeds but a byte comes back wrong */
	/* The read succeeds after `delay_ns`. A weak sector the firmware retries is slow, not
	 * broken, and it is the *only* symptom the quarantine acts on -- so without this the code
	 * that decides "slow enough to retire a region" could only be tested by making a real disk
	 * take a real second, which no test suite can do. */
	CS_FAULT_READ_SLOW,
	/* The discard fails; on a zoned device that is a zone reset. Once, or with `repeat` every
	 * discard while armed (#1239: it used to fail every one, one-shot or not). */
	CS_FAULT_DISCARD_EIO,
	/* The flush fails. The one fault the durability promise turns on (plan 20c, 92-b): a node
	 * that answers CHUNK_PUT once a flush has covered it has to answer *this* with the flush's
	 * error, because a write whose device would not keep it is not a write that happened. */
	CS_FAULT_FLUSH_EIO,
	/* The flush succeeds after `delay_ns`. A flush is milliseconds on a real disk and next to
	 * nothing on the page cache a test runs on, and the window this opens -- a write whose flush
	 * is still running -- is where a node that stops has to answer it before its transport goes
	 * (#191, plan 17i-0 d). Every flush while armed, `repeat` or not. */
	CS_FAULT_FLUSH_SLOW,
	/* The filesystem under a file-backed device is full (#206): the first `tear_bytes` land, as a
	 * short write does when ENOSPC strikes part way, and the write fails with ISO_ERR_FULL -- the
	 * code ENOSPC and EDQUOT map to. With `repeat`, every write until the fault is disarmed: a
	 * filesystem stays full until something frees it. */
	CS_FAULT_WRITE_NOSPC,
} cs_fault_kind;

typedef struct {
	cs_fault_kind kind;
	uint64_t after_writes; /* trigger once this many writes have been issued */
	uint64_t after_reads;
	size_t tear_bytes;
	uint64_t delay_ns;     /* CS_FAULT_READ_SLOW, CS_FAULT_FLUSH_SLOW: how long it takes */
	bool repeat;           /* keep faulting after the first trigger */
	/* A read fault only where a read overlaps [read_off, read_off + read_len): one weak spot on
	 * an otherwise good disk, which is what a place-by-place rule (plan 28h, #350) is about. 0
	 * means every read. */
	uint64_t read_off;
	uint64_t read_len;
	/* CS_FAULT_DISCARD_EIO only for a discard at or past this byte: a drive that resets its first
	 * zones and refuses a later one. 0 means every discard. */
	uint64_t discard_from;
	/* CS_FAULT_WRITE_NOSPC as a filesystem that overwrites in place refuses (#374): only a write
	 * that reaches a hole of the file under it -- room it has not allocated yet -- is refused; one
	 * over blocks the file already holds lands, as it does on ext4, xfs and tmpfs. Needs an inner
	 * backend with a descriptor. */
	bool nospc_holes_only;

	/* The `room` the wrapper answers, whatever the fault, when `room_set`: a host filesystem
	 * with `room_avail` of `room_total` bytes free, so a test can put a device beside a full
	 * filesystem without making one. Unset, the inner backend answers. */
	bool room_set;
	uint64_t room_avail;
	uint64_t room_total;
	/* And with `room_grow_set`, a file of which `room_grow` bytes are not yet allocated; unset,
	 * the inner backend's file says. */
	bool room_grow_set;
	uint64_t room_grow;
	/* A write pointer that will not be reported, whatever `kind` says: the one question a zone
	 * gate cannot answer from the platter (plan 3b-4-z5). */
	bool zone_wp_eio;

	/* `room` answers ISO_ERR_UNSUPPORTED, as a block device does: a device whose filesystem
	 * cannot be measured, for the case of a refusal nothing can see coming (a thin volume). */
	bool room_none;
	/* A power cut's worst shape for one range (#375): what a write into [undo_off, undo_off +
	 * undo_len) replaced is kept until a flush covers the write, and cs_io_fault_cut puts it
	 * back -- every write outside the range, flushed or not, stays, as a cut that kept them and
	 * lost these would leave the platter. Discards are not undone. 0 keeps nothing. */
	uint64_t undo_off;
	uint64_t undo_len;
	/* With `room_set`, each discard that lands adds its length to `room_avail` (and, with
	 * `room_grow_set`, to `room_grow`): a filesystem whose punched blocks are free again at once,
	 * as on ext4, xfs and tmpfs (#377). */
	bool room_discard_adds;
} cs_fault_spec;

/* Takes ownership of `inner`: closing the wrapper closes it. */
cs_io *cs_io_fault_wrap(cs_io *inner, const cs_fault_spec *spec);

/* ------------------------------------------------------------------ zoned simulation
 *
 * Wraps another backend and enforces host-managed SMR rules on it: a sequential zone accepts
 * writes only at its write pointer, refuses a rewrite, and becomes writable again only through a
 * zone reset (plan 3a). It also models what a drive keeps across a crash (plan 3b, z1a): a process
 * that dies keeps everything it wrote (the drive's cache survives), and a power cut keeps what was
 * flushed and, of the rest, whatever the cut chosen says. cs_io_zoned.c's header has the design.
 */

/* What a read above a sequential zone's write pointer returns. ZBC leaves it to the drive. */
typedef enum {
	CS_ZONED_READ_ZEROES = 0, /* zeroes: the common drive, and the default */
	CS_ZONED_READ_STALE,      /* what the media holds: a reset leaves the old bytes there */
	CS_ZONED_READ_ERROR,      /* refused, as with URSWRZ off; counted as a violation */
} cs_zoned_reads;

/* Where the randomly writable (conventional) zones lie (plan 3b, z1b). Real drives differ: most
 * host-managed ones put them at the front, some at both ends, a few have none, and nothing in
 * ZBC forbids the middle. */
typedef enum {
	CS_ZONED_LAYOUT_FRONT = 0,  /* `conventional_zones` at the front: today's, and the default */
	CS_ZONED_LAYOUT_FRONT_BACK, /* `conventional_zones` at the front, `conventional_back` at the end */
	CS_ZONED_LAYOUT_NONE,       /* every zone sequential */
	CS_ZONED_LAYOUT_INTERLEAVED /* runs of `conventional_zones`, one every `conventional_stride` zones */
} cs_zoned_layout;

/* Which rules on open and active zones the wrapper enforces. */
typedef enum {
	CS_ZONED_LIMITS_NONE = 0, /* the counts are kept and reported, nothing is refused or closed */
	CS_ZONED_LIMITS_ZBC,      /* past max_open_zones the least recently written open zone is closed */
	CS_ZONED_LIMITS_ZNS       /* ZBC's rule, and a write making one zone too many active is refused */
} cs_zoned_limits;

typedef struct {
	uint64_t zone_bytes;         /* 0 selects 64 MiB */
	uint64_t conventional_zones; /* randomly writable; see `layout`; 0 selects 1 (not NONE) */
	cs_zoned_model model;        /* CS_ZONED_NONE selects host-managed */
	uint32_t max_open_zones;     /* enforced as `limits` says; 0 selects 128 */

	/* The zone layout. `conventional_back` is the count at the end for FRONT_BACK (0 selects 1);
	 * `conventional_stride` the distance between runs for INTERLEAVED (0 selects 4, and it must
	 * exceed `conventional_zones`). The layout is part of the drive's state: a state made with
	 * another is refused at the wrap. */
	cs_zoned_layout layout;
	uint64_t conventional_back;
	uint64_t conventional_stride;

	/* How much of a sequential zone can be written, in bytes: 0 selects all of it. A zone whose
	 * capacity is below its size is full once its pointer reaches the capacity, and a write past
	 * it is refused. Part of the state like the layout. A last zone shorter than `zone_bytes`
	 * (the image is not a whole number of zones) is a runt: its capacity is the lesser of this
	 * and its length. */
	uint64_t zone_capacity;

	/* The open and active zone rules (plan 3b, z1b), with `max_open_zones` and `max_active_zones`
	 * (0: no active limit; ZBC has none). */
	cs_zoned_limits limits;
	uint32_t max_active_zones;

	/* The pessimistic drives: STALE shows whether a scan stops because it respects the write
	 * pointer or because the data happened to be gone; ERROR shows every read that strays above
	 * it, as a violation. */
	cs_zoned_reads reads_above_wp;

	/* Where the drive's state lives between one wrap and the next: the write pointers and, beside
	 * it in `<state_path>.log`, every write and reset since the last flush, which is what a
	 * power cut chooses from. Both are updated as each write is made, so a process killed
	 * without closing reopens where it was. NULL means the pointers start at zero, nothing
	 * survives the wrap, and no cut can be made: only right for a fresh image. */
	const char *state_path;

	/* The unit a cut keeps or loses within one write, in bytes: the drive's atomic write unit.
	 * 0 selects the inner backend's block size (a 4Kn drive); 512 models a 512e drive, whose
	 * cut can tear a 4096-byte block. */
	uint32_t cut_sector;

	/* Called at the start of every flush, before anything is made durable, on the thread that
	 * flushes and without the wrapper's lock, so it may call cs_io_zoned_zone_info and
	 * cs_io_zoned_cut: a cut made there loses whatever that flush would have made durable,
	 * which is how a test cuts the power at a chosen point of the store's own sequence. */
	void (*before_flush)(cs_io *io, void *arg);
	void *before_flush_arg;

	/* Called before every write, on the writer's thread and without the wrapper's lock, so it may
	 * call cs_io_zoned_set_condition: a zone can go bad between two writes the store makes
	 * back to back, where a test has no other way in. */
	void (*before_write)(cs_io *io, void *arg, uint64_t off);
	void *before_write_arg;

	/* A drive that acknowledges a flush and makes nothing durable, as one whose cache ignores
	 * SYNCHRONIZE CACHE does: every write and reset since the wrap stays a cut's to choose. A
	 * NAMED cut over it pins a crash shape whatever order the store flushes in (#398's pin). */
	bool flushes_lie;

	/* Where to count violations: refused writes and resets, reads above the pointer under ERROR,
	 * and a second write in flight to one sequential zone (the write is not refused; see
	 * cs_io_zoned.c). A READONLY or OFFLINE zone's failures are not violations; they are in
	 * cs_io_zoned_stats. The wrapper's own counter dies with it, and the interesting
	 * violations are the ones a device commits on its way out -- the checkpoint cs_close writes
	 * is exactly the kind of thing that gets a rule wrong. A counter the caller owns outlives
	 * the device that broke the rule. */
	uint64_t *violations;

	/* The most zones one REPORT ZONES answers; 0 answers all that are asked. A kernel may answer
	 * fewer than asked, and a caller that took a short answer for the end would build half a
	 * zone table (plan 3b-4-z7a). */
	size_t report_max;
} cs_io_zoned_opts;

/* Takes ownership of `inner`. NULL, with `inner` closed and the reason logged, when the state at
 * `state_path` cannot be opened or was made with a different geometry. */
cs_io *cs_io_zoned_wrap(cs_io *inner, const cs_io_zoned_opts *opts);

/* How many operations this wrapper has refused -- writes, resets, and reads above a pointer under
 * CS_ZONED_READ_ERROR -- so a test can tell "nothing went wrong" from "nothing was attempted". */
uint64_t cs_io_zoned_violations(const cs_io *io);
uint64_t cs_io_zoned_reports(cs_io *io);

/* How a power cut treats the writes and resets since the last flush. */
typedef enum {
	CS_ZONED_CUT_ALL_LOST = 1,    /* every one is lost */
	CS_ZONED_CUT_PER_ZONE_PREFIX, /* each zone keeps a prefix of its own, drawn from the seed */
	CS_ZONED_CUT_NAMED,           /* each zone keeps up to the pointer the test names */
} cs_zoned_cut_mode;

/* A NAMED pointer that keeps every write and reset of its zone. */
#define CS_ZONED_CUT_KEEP UINT64_MAX

typedef struct {
	cs_zoned_cut_mode mode;
	uint64_t seed; /* PER_ZONE_PREFIX */

	/* NAMED: per zone, from zone 0, the bytes from the zone's start that survive; zones past
	 * `named_count` keep everything. A conventional zone may only be named CS_ZONED_CUT_KEEP. */
	const uint64_t *named;
	size_t named_count;
} cs_zoned_cut;

/* A zone's state, as ZBC names them. Derived from its pointer and the open set: a zone with a
 * pointer of 0 is EMPTY, one at its capacity is FULL, and one in between is IMPLICIT_OPEN while
 * written and CLOSED after the open limit closed it or the drive was wrapped again. */
typedef enum {
	CS_ZSTATE_NOT_WP = 0, /* a conventional zone: no pointer, no state */
	CS_ZSTATE_EMPTY,
	CS_ZSTATE_IMPLICIT_OPEN,
	CS_ZSTATE_CLOSED,
	CS_ZSTATE_FULL,
} cs_zoned_state;

/* A zone's condition, which the drive sets and a host only reads. OFFLINE and READONLY are
 * injected by a test (cs_io_zoned_set_condition); the drive keeps them across a power cycle. */
typedef enum {
	CS_ZCOND_NORMAL = 0,
	CS_ZCOND_READONLY, /* reads work; writes, resets and finish are refused */
	CS_ZCOND_OFFLINE,  /* nothing works, and the pointer is unknown */
} cs_zoned_cond;

/* One zone as the wrapper sees it now. */
typedef struct {
	bool conventional;
	uint64_t written; /* the write pointer, bytes from the zone's start; a conventional zone's size */
	uint64_t flushed; /* the pointer if every event since the last flush were lost */
	uint64_t events;  /* writes, resets and finishes made to it since the last flush */
	uint64_t length;   /* the zone's size in bytes: `zone_bytes`, or less for a runt last zone */
	uint64_t capacity; /* of it, how much can be written; a conventional zone's length */
	cs_zoned_state state;
	cs_zoned_cond cond;
} cs_zoned_zone_info;

iso_err cs_io_zoned_zone_info(cs_io *io, uint64_t zone, cs_zoned_zone_info *out);

/*
 * What the open and active rules have done so far (plan 3b, z1b): the emulator's view, for tests.
 * The store keeps its own count, cs_stats.zones_open_peak (plan 3b-4-z10).
 */
typedef struct {
	uint32_t open_now, open_peak;     /* implicitly open sequential zones */
	uint32_t active_now, active_peak; /* open and closed zones that hold data and are not full */
	uint64_t implicit_closes;         /* open zones closed to stay within max_open_zones */
	uint64_t active_refused;          /* writes refused for want of an active zone (ZNS) */
	uint64_t condition_refused;       /* operations refused because the zone is READONLY or OFFLINE */
	uint64_t preimage_direct_bytes;   /* reset pre-image bytes read O_DIRECT, not through the inner (#552) */
	bool preimage_fd_direct;          /* the descriptor those come through is open O_DIRECT now (#552) */
} cs_zoned_stats;

void cs_io_zoned_stats(cs_io *io, cs_zoned_stats *out);

/* Inject a condition into a zone (any zone), persistent across wraps of the same state. */
iso_err cs_io_zoned_set_condition(cs_io *io, uint64_t zone, cs_zoned_cond cond);
/* From now on a report gives a READONLY or OFFLINE zone's pointer where it stood, not 0. */
void cs_io_zoned_keep_bad_pointers(cs_io *io);

/* FINISH ZONE: move a sequential zone's pointer to its capacity, making it full. */
iso_err cs_io_zoned_finish(cs_io *io, uint64_t zone);
iso_err cs_io_zoned_cut(cs_io *io, const cs_zoned_cut *cut, char *err, size_t errsize);
iso_err cs_io_zoned_cut_path(const char *state_path, const cs_zoned_cut *cut, char *err,
			     size_t errsize);

/* **Debug builds only**: which devices are opened as simulated host-managed SMR drives, a
 * `;`-separated list of `<path-glob>=<zone_mib>:<conv>:<max_open>:zeroes|stale|error` (plan 3b-4,
 * z2; cs_zoned_seam.c has the design). A chunk device it names is opened and formatted through
 * cs_io_zoned_wrap with its state in `<path>.zones`; a metadata vdev it names sees only the probe's
 * answer change. A <conv> of 0 is reported as 0 by the probe and taken as the wrap's default of 1
 * by the wrap. A release build does not read it. */
#define ISO_TEST_ZONED_DEVS_ENV "ISO_TEST_ZONED_DEVS"

/* Debug builds only: any value makes every device the seam wraps in this process a drive whose
 * flushes lie (cs_io_zoned_opts.flushes_lie), so a `cs_tool zoned-cut` of the dead node can take
 * back what a flush acknowledged. Nothing else models a drive that keeps a reset and loses the
 * flushed copies written before it (#1305). */
#define ISO_TEST_ZONED_FLUSHES_LIE_ENV "ISO_TEST_ZONED_FLUSHES_LIE"

/* One device's entry: the wrap's options, whose state_path points at `state`. */
typedef struct {
	cs_io_zoned_opts opts;
	char state[1024]; /* <path>.zones */
} cs_zoned_seam;

const char *cs_zoned_seam_spec(void);
iso_err cs_zoned_seam_match(const char *spec, const char *path, cs_zoned_seam *out,
			    bool *matched, char *err, size_t errsize);
bool cs_zoned_seam_probe(const char *path, cs_io_probe_info *info);

/* Change the fault while the device is open, so a test can arm one at a chosen moment. */
void cs_io_fault_arm(cs_io *io, const cs_fault_spec *spec);

/* The power cut of the spec's undo range: every write into it that no flush has covered since is
 * undone, newest first. The device must not be writing meanwhile. */
void cs_io_fault_cut(cs_io *io);

/* True once the fault has fired at least once. Safe from any thread: a flush fires on the
 * device's flush thread, and a test watches for it from the loop's. */
bool cs_io_fault_fired(const cs_io *io);

/* ------------------------------------------------------------------ a conventional drive's power cut
 *
 * Wraps another backend and models what a conventional drive keeps across a power cut (plan 13e):
 * what a successful flush covered, and of every write and discard since, whatever the cut chosen
 * says -- each kept, lost, or (a write) torn at the drive's atomic unit. The conventional drive's
 * version of the zoned wrapper's crash model above, kept in memory and applied in the test's own
 * process, so a unit test can cut the power at any flush of the store's sequence and reopen the
 * device on the bytes a drive could have kept. cs_io_cut.c's header has the design. Compiled into
 * every build and constructed only by a test, as cs_io_fault is.
 */
typedef struct {
	/* The unit a cut keeps or loses within one write, in bytes: 0 selects the inner backend's
	 * block size (a 4Kn drive), 512 models a 512e drive. A power of two at most the block size. */
	uint32_t cut_sector;

	/* A drive that acknowledges a flush and makes nothing durable: every event since the wrap
	 * stays a cut's to choose. */
	bool flushes_lie;

	/* Called at the start of every flush, before it notes what it covers, on the thread that
	 * flushes and without the wrapper's lock: a cut made here loses what this flush would have
	 * made durable, and the flush fails. Some of the store's flushes run under the device lock,
	 * so the hook must not call into the store. */
	void (*before_flush)(cs_io *io, void *arg);
	/* Called once the flush has noted what it covers and before the inner flush: a write made
	 * here lands while the flush runs and is not covered by it. The same thread, no lock. A
	 * flush on a drive already cut (by `before_flush` too) fails at once without calling it. */
	void (*in_flush)(cs_io *io, void *arg);
	void *hook_arg;
} cs_io_cut_opts;

/* How a cut treats the writes and discards since the last flush. */
typedef enum {
	CS_CUT_ALL_LOST = 1, /* every one is lost */
	CS_CUT_SUBSET,       /* each is kept, lost or torn, drawn from `seed` */
	CS_CUT_NAMED,        /* the events `keep` lists are kept, the rest lost */
} cs_cut_mode;

typedef struct {
	cs_cut_mode mode;
	uint64_t seed; /* SUBSET */
	/* NAMED: indices into the events since the last flush, oldest 0, of the ones kept whole. */
	const uint64_t *keep;
	size_t keep_count;
} cs_cut;

/* What a cut did, for a test to assert it reached the shape it claims. */
typedef struct {
	uint64_t events; /* writes and discards it chose from */
	uint64_t kept, lost, torn;
	uint64_t discards_lost; /* of the lost, discards: old bytes brought back */
} cs_cut_result;

/* Takes ownership of `inner`; `opts` may be NULL. */
cs_io *cs_io_cut_wrap(cs_io *inner, const cs_io_cut_opts *opts);

/* Cut the power now. ISO_ERR_BUSY when already cut, ISO_ERR_INVAL for a bad NAMED index; an
 * inner read's or write's error otherwise, with the device off then. `res` may be NULL. */
iso_err cs_io_cut_now(cs_io *io, const cs_cut *cut, cs_cut_result *res);

/* The writes and discards a cut would choose from now. */
uint64_t cs_io_cut_pending(cs_io *io);

/* True once cut. */
bool cs_io_cut_is_off(cs_io *io);

/* ------------------------------------------------------------------ a slow disk, armed from outside
 *
 * Wraps another backend and makes each of its reads take a delay that a control file says, read
 * again at most every CS_IO_SLOW_LOOK_NS: while `control` holds a line `<name> <ms>`, every read
 * waits `ms` milliseconds (1 to 60000) before it is made; with no such line, or no file, a read is
 * the inner backend's alone. Writes, flushes and the rest go straight through. Three words take
 * the place of the number: `eio-writes` refuses every write and flush, `eio-all` every read too
 * (a drive pulled from its bus), and `wcache-<MB/s>` makes each flush wait for the bytes written
 * since the one before at that rate (a drive with a volatile write cache, plan 28-rcv2 k).
 *
 * It is a drive in its error recovery seen from above, for a test that has to start a node on a
 * healthy device and slow it down later -- a tier-2 node, through a debug build's seam (storage
 * server.h, ISO_TEST_SLOW_READ_FILE), which no fault armed in a unit test can reach (plan 28p,
 * #327). Reads from several threads at once each wait their own delay, as reads queued on a
 * device each wait for it. Not mappable, as the fault wrapper is not: a read through a mapping
 * would pass the delay by. `name` is how the control file names this device, its path for a
 * node. Takes ownership of `inner`. */
#define CS_IO_SLOW_LOOK_NS (100ull * 1000000ull)
cs_io *cs_io_slow_file_wrap(cs_io *inner, const char *control, const char *name);
/* Whether `control` holds a line `<name> gone` now: the device the line names is pulled, as the
 * wrapper serves it, and a node's look for it finds nothing at its path (storage, plan 28h, 4085,
 * item 7). */
bool cs_io_slow_file_gone(const char *control, const char *name);

#endif /* ISO_CHUNKSTORE_CS_IO_H */
