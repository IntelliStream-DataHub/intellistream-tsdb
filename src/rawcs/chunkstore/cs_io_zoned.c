/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_zoned.c
 *	  A simulated host-managed SMR drive over any other backend: its write rules, and
 *	  what it keeps across a process kill and across a power cut.
 *
 * INTERFACE ROUTINES
 *		cs_io_zoned_wrap		- wrap a backend so it obeys zone write pointers
 *		cs_io_zoned_violations	- how many operations the wrapper has refused
 *		cs_io_zoned_zone_info	- one zone's pointers and its events since the last flush
 *		cs_io_zoned_cut			- cut the power now; the next wrap applies the cut
 *		cs_io_zoned_cut_path	- the same for the state a dead process left behind
 *		cs_io_zoned_stats		- open and active zones, and what the limits refused or closed
 *		cs_io_zoned_set_condition	- turn a zone READONLY or OFFLINE
 *		cs_io_zoned_keep_bad_pointers	- report a bad zone's pointer where it stood
 *		cs_io_zoned_finish		- FINISH ZONE: move a pointer to the zone's capacity
 *
 * NOTES
 *	  A shingled drive overlaps its tracks, so writing one destroys the next. The
 *	  host-managed model exposes that directly: each sequential zone has a write
 *	  pointer, the drive rejects any write that is not at it, and the only way to make
 *	  the zone writable again is a reset that also erases it (plan 3a). This wrapper
 *	  applies those rules to a file, so every place that would break them -- a header
 *	  zeroed here, a checkpoint root rewritten there, all of which work perfectly on a
 *	  conventional drive -- is caught on every test run. A kernel zoned device handed to
 *	  the unit suite (ISO_TEST_ZONED_DEV), and the VM and fleet tiers of plan 3b, are
 *	  what confirm that these rules are the ones a drive enforces.
 *
 *	  The rules. A write to a sequential zone must start at its pointer and may not
 *	  cross into the next zone; a refused write moves nothing and is counted as a
 *	  violation. A reset covers whole zones; a partial one is refused for the same
 *	  reason, since accepting it would hide a caller that thinks in blocks where it
 *	  has to think in zones. A reset from byte 0 to the device's size is the whole-
 *	  device reset (the only range the kernel turns into RESET ALL): it resets every
 *	  sequential zone and leaves the conventional ones alone. A read above a pointer
 *	  returns zeroes, the media's stale bytes, or an error, as `reads_above_wp` says:
 *	  ZBC leaves it to the drive, and code that reads past the pointer must not appear
 *	  to work.
 *
 *	  The crash model (plan 3b, z1a). A drive has a volatile cache: a write it has
 *	  acknowledged survives a power cut only once a flush has covered it, and what a
 *	  cut keeps of the rest is up to the drive. Within a zone a shingled drive destages
 *	  in LBA order, so a zone keeps a prefix of what it was given; across zones there
 *	  is no order at all, which is how #398's shape -- the old zone's close kept, the
 *	  new zone's header lost -- arises. So the wrapper keeps, per zone, two pointers:
 *	  `written`, where the zone is now, and `flushed`, where it would be if every write
 *	  and reset since the last flush were lost. A pointer counts as flushed only after
 *	  the inner backend's flush has succeeded, and only for what was written before that
 *	  flush began.
 *
 *	  Two kinds of crash differ in what they keep. A process kill (kill -9, the node's
 *	  own abort) loses nothing the drive was given: the pointers and the event log live
 *	  in a MAP_SHARED sidecar and a journal beside the image, updated with every write,
 *	  so a wrapper that reopens them after the kill starts at `written`. A power cut is
 *	  only ever made on purpose, through cs_io_zoned_cut: it powers the wrapper off (no
 *	  later write, reset or flush lands) and records the cut in the sidecar; the next
 *	  wrap of the same state applies it before anything else sees the device. Applying
 *	  at the next open, not at once, is what lets a harness cut the files of a process
 *	  that has already died (cs_io_zoned_cut_path; plan 3b's tier-2 seam, z2).
 *
 *	  The journal holds every write and reset since the last flush, in order, so a cut
 *	  can choose any prefix of each zone's events:
 *	    - a sequential write: its place only. Sequential writes never overwrite, so the
 *	      bytes are in the image already; a cut only decides how much the pointer covers.
 *	    - a reset: the zone's contents up to its pointer before the reset. A cut that
 *	      loses the reset brings the zone's old life back, bytes and pointer, which the
 *	      fleet's emulator (rublk: an unsynced ftruncate) can do and a drive may.
 *	    - a conventional write: the bytes it replaced and the bytes it wrote. Undoing every
 *	      one in reverse and redoing the kept ones in order gives each sector either its
 *	      old or its new contents, never anything else, which is all a drive promises.
 *	  The cut modes: ALL_LOST keeps nothing since the flush; PER_ZONE_PREFIX keeps, per
 *	  zone independently, a prefix drawn from the seed, torn at the cut unit within a
 *	  write, and a seeded subset of the conventional writes, torn by sector; NAMED keeps
 *	  per zone the pointer the test names (the longest prefix of events that yields it)
 *	  and every conventional write. NAMED pins a shape exactly, and it models a drive
 *	  that does not honour a flush's order: #398's pin cuts through a flush that the
 *	  roll would have made (z0), and stays red until the head is reconciled with the
 *	  pointer (z6a). Above a surviving pointer the bytes are whatever the image holds:
 *	  the lost writes' bytes or a restored old life, read as the read mode says; under
 *	  STALE, after a kept reset, its pre-image, since a lost write never reached the
 *	  media and a reset does not erase it.
 *
 *	  The journal is the record, the pointers follow it (plan 3b, z2). A write and a
 *	  reset commit their event before the pointer moves, a reset discards the inner
 *	  zone only after both, and every open sets the pointers from the flushed ones and
 *	  the events since, so a process killed between any two of those steps reopens on
 *	  one side of the event or the other, never at a pointer over bytes that are gone.
 *	  A flush that retires a prefix of the journal compacts it once the retired part is
 *	  the larger, so a device written while it flushes keeps a bounded journal; the
 *	  move is announced in one header word first, and an open finishes one a kill cut
 *	  short. A live wrapper holds an exclusive flock on the sidecar, so a cut by path or
 *	  a second wrap is refused (ISO_ERR_BUSY) until the process holding it has exited.
 *	  An event whose place lies outside what its kind may touch is damage, refused at
 *	  the open and by a cut as ISO_ERR_CORRUPT.
 *
 *	  Concurrency. The device's loop writes while its flush threads flush, so every
 *	  field of the zone state is under `lock`. A write, a reset and a read hold it
 *	  across the inner call, so each is atomic with its pointer check. That also hides
 *	  a host that has two writes in flight to one zone, because the second just waits
 *	  for the lock; so the write path counts writes in flight per sequential zone,
 *	  atomically and before it takes the lock, and a second one is a violation (it is
 *	  not refused: the count is the finding, and a kernel queue may reorder such
 *	  writes). A flush snapshots the pointers and the event count under the lock,
 *	  flushes the inner backend without it, and retires only what it snapshotted, and
 *	  only if no later flush has retired more already.
 *
 *	  A reset's pre-image is read through a descriptor of its own (#552). The copy is a
 *	  zone's worth of bytes made under the lock, and the reset that makes it is the
 *	  collector's, inside its hold of the device, so its cost is the hold's. A drive
 *	  copies nothing: the cost is the emulator's alone and must not be what a scenario
 *	  measures. Through the inner backend the copy is buffered, and on the tier-2 delay
 *	  disk (no readahead, every read held 2 ms) a buffered read fetches one page per
 *	  I/O: 8 MiB took 6.5 s. So the wrap reopens the inner's file O_DIRECT, read only,
 *	  and reads an aligned pre-image through it in 1 MiB requests; a pre-image that is
 *	  not aligned, or a read the descriptor refuses, goes through the inner as before.
 *	  It is done only over the pread backend itself: a wrapper between this one and the
 *	  file (a fault or a delay injected by a test) would be bypassed by a read behind
 *	  it. The bytes are the same either way: the lock serialises every inner I/O, and
 *	  the kernel writes back the range's dirty pages before a direct read of it.
 *	  stats.preimage_direct_bytes counts what came the direct way.
 *
 *	  The zone rules (plan 3b, z1b). The geometry is part of the state beside the image
 *	  and a wrap with another is refused: the zone size, the writable capacity of a
 *	  sequential zone (at most its size), and which zones are conventional. The layout
 *	  is conventional zones at the front (the default), at both ends, none, or runs of
 *	  them among the sequential ones. A device that is not a whole number of zones has
 *	  a runt last zone, and every offset past the device's end is refused, not waved
 *	  through. A reset aimed at a conventional zone is refused as a violation, as a
 *	  drive refuses it; only the whole-device reset covers them, and skips them.
 *
 *	  A zone's state is derived, not stored: a pointer of 0 is EMPTY, one at the zone's
 *	  capacity is FULL, anything else is IMPLICIT_OPEN while it is in the open set and
 *	  CLOSED when it is not. The open set is the wrapper's memory only, since a drive
 *	  that is reset or power cycled closes every zone: a wrap starts with none open.
 *	  The limits are chosen by the options. NONE counts open and active zones and
 *	  enforces nothing. ZBC keeps at most `max_open_zones` open: writing a zone that is
 *	  not open closes the one written longest ago (an implicit close, counted) and
 *	  refuses nothing. ZNS adds `max_active_zones`, the zones holding data that are not
 *	  full, open or closed: a write that would make one more zone active is refused as
 *	  a violation, since nothing can be closed to make room; only finishing or
 *	  resetting a zone does. FINISH moves a pointer to the capacity, journaled like a
 *	  write so that a cut may lose it.
 *
 *	  A zone's condition, NORMAL, READONLY or OFFLINE, is the drive's, injected by a
 *	  test and kept in the state across wraps. READONLY refuses writes, resets and
 *	  finish, and OFFLINE refuses those and reads and the pointer's report. These are
 *	  I/O errors counted apart (stats.condition_refused), not violations: a drive that
 *	  fails a zone under the host breaks no rule of the host's. A whole-device reset
 *	  skips such zones; a reset that names one fails.
 *
 *	  What is deliberately left out. Writes reordered or torn within a zone by anything
 *	  but a cut; explicit open and close commands (a zone is only ever opened by a
 *	  write); a zone append; and ZNS's finish-at-limit behaviours. The wrapper keeps no
 *	  pointer for a conventional zone, so a NAMED cut cannot name one. The store learns
 *	  only the front run of conventional zones from base.conventional_zones, as it
 *	  would from a kernel device (cs_io_sync.c counts nothing else); z11 widens both.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_io.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/log.h"

/* ------------------------------------------------------------------ the state beside the image */

#define ZSTATE_MAGIC 0x333050575A4F5349ull /* "ISOZWP03" */
#define ZEVENT_MAGIC 0x5645575Au           /* "ZWEV" */

/*
 * The sidecar: this header, then `written`, `flushed`, `named` and `flags`, one uint64_t per zone each.
 * It is mapped MAP_SHARED, so every store into it is in the page cache at once and outlives the
 * process; it is msync'd at every flush that retires events, and whenever a cut is recorded.
 * Every field is under the wrapper's lock while a wrapper has it open.
 */
typedef struct {
	uint64_t magic;
	uint64_t zones;        /* geometry: a reopen with another is refused */
	uint64_t zone_bytes;
	uint64_t conventional; /* how many zones are conventional, wherever they lie */
	uint64_t sector;     /* the cut unit, in bytes, of the wrapper that last opened it */
	uint64_t ev_total;   /* events ever committed to the journal */
	uint64_t ev_retired; /* of those, how many a flush has made durable */
	uint64_t log_start;  /* journal bytes: [log_start, log_end) hold the unretired events */
	uint64_t log_end;
	uint64_t cut_mode; /* a cut waiting for the next wrap (cs_zoned_cut_mode), or 0 */
	uint64_t cut_seed;
	/* A compaction under way (journal_compact): 1 + the length of the live events it has
	 * copied to the journal's front, or 0. One word, so a kill sees it set or not. */
	uint64_t compact;
	/* Writes, reads and resets the wrap refused (violation()), over every wrapper that has
	 * opened this sidecar since it was made; a cut leaves it alone. It is in the mapping, so a
	 * process killed by SIGKILL, which never logs its storage's count at close, keeps it here:
	 * the tier-2 teardown reads it at this offset (ZONED_VIOLATIONS_AT in
	 * tests/tier2/harness/zoned.py). Older sidecars held 0 in this spare word. */
	uint64_t violations;
	uint64_t capacity;   /* a sequential zone's writable bytes; geometry, like zone_bytes */
	uint64_t layout_sig; /* a hash of which zones are conventional; geometry too */
	uint64_t spare[1];
} zstate_hdr;

ISO_STATIC_ASSERT(offsetof(zstate_hdr, violations) == 96,
		  "tests/tier2/harness/zoned.py reads the violation count at byte 96");
ISO_STATIC_ASSERT(sizeof(zstate_hdr) == 128, "the sidecar's header is 16 words");

/* Bits of a zone's `flags` word. The condition is the drive's and survives a wrap; the
 * conventional bit is the layout, which the wrapper writes at every wrap and checks by hash. */
#define ZF_CONV 1ull
#define ZF_COND_SHIFT 8
#define ZF_COND_MASK 3ull

enum { EV_SEQ_WRITE = 1, EV_SEQ_RESET = 2, EV_CONV_WRITE = 3, EV_SEQ_FINISH = 4 };

/*
 * One event in the journal, followed by its bytes: none for a sequential write or a finish (a
 * finish is `off` = the old pointer, `len` = the gap it closed); for a reset the zone's contents
 * before it (`len` bytes: its pointer then); for a conventional write the bytes it replaced and
 * then the bytes it wrote (`len` each).
 */
typedef struct {
	uint32_t magic;
	uint32_t kind;
	uint64_t zone;
	uint64_t off; /* absolute: the write's offset, or the reset zone's start */
	uint64_t len;
} zevent;

/* An event read back, with where its bytes start in the journal. */
typedef struct {
	zevent e;
	uint64_t data_at;
} zev;

/* The state, mapped from the sidecar, or held in memory when the wrapper has no state_path. */
typedef struct {
	zstate_hdr *hdr;
	uint64_t *written; /* per zone, bytes from its start; a conventional zone's stays 0 */
	uint64_t *flushed;
	uint64_t *named; /* a recorded NAMED cut's pointers */
	uint64_t *flags; /* per zone: ZF_CONV, and the condition in bits ZF_COND_SHIFT.. */
	void *map;       /* the whole sidecar mapping, or NULL when in memory */
	size_t map_bytes;
	int fd;  /* the sidecar, or -1 */
	int jfd; /* the journal, or -1: then nothing is journaled and no cut can be made */
} zstate;

typedef struct {
	cs_io base;
	cs_io *inner;
	int prefd; /* the inner's file reopened O_DIRECT, read only, for pre-images; -1 for none */

	uint64_t bytes;      /* the device's size; the last zone is shorter if it is not a whole number */
	uint64_t zone_bytes;
	uint64_t conventional; /* the conventional zones, wherever they lie */
	uint64_t zones;
	uint64_t capacity; /* a sequential zone's writable bytes, at most zone_bytes */
	uint8_t *convmap;  /* per zone, 1 if conventional; fixed at the wrap, so read without the lock */
	uint64_t sector; /* the cut unit */
	cs_zoned_reads reads;
	cs_zoned_limits limits;
	uint32_t max_open;
	uint32_t max_active; /* 0: none */

	void (*before_flush)(cs_io *io, void *arg);
	void *before_flush_arg;
	void (*before_write)(cs_io *io, void *arg, uint64_t off);
	void *before_write_arg;
	bool flushes_lie;

	pthread_mutex_t lock; /* protects st (mapping and journal), off, and the open-zone state */
	zstate st;
	bool off; /* powered off by a cut: nothing lands until the next wrap */

	/*
	 * The open and active zones. None of it is persisted: a drive that is powered or reset
	 * again closes every zone, so a wrap starts with none open. The active zones follow from the
	 * pointers and conditions, and are recounted at the wrap. All under `lock`.
	 */
	bool *open;    /* per zone: implicitly open */
	uint64_t *use; /* per zone: the write count when it was last written, for the LRU */
	uint64_t clock;
	cs_zoned_stats stats;

	/*
	 * Writes in flight per sequential zone, counted before the lock is taken: the lock is held
	 * across the inner write, so a second write to the zone would otherwise just wait and never
	 * be seen. Atomic; not under `lock`.
	 */
	uint32_t *inflight;

	/* Journal bytes every compaction since the wrap moved the events by, in total: a flush
	 * whose snapshot of log_end predates one shifts it by the difference. */
	uint64_t compacted;
	uint64_t violations; /* atomic, since the in-flight watch counts before the lock */
	uint64_t *external;  /* the caller's counter, which outlives this wrapper; atomic */
	size_t report_max;   /* the most zones one report answers, 0 for no cap; fixed at wrap */
	uint64_t reports;    /* report calls answered; under `lock` */
	bool keep_bad_pointers; /* a report gives a bad zone's true pointer; under `lock` */
} zoned_io;

/*
 * violation
 *		Count one request a host-managed drive refuses, and say which rule it broke.
 *
 * Needs no lock (the in-flight watch calls it without z->lock, so every count is atomic). The
 * count goes to this wrapper, to the caller's counter (the storage's,
 * which /admin/status shows and which is logged at close) and to the sidecar's header, where it
 * outlives a process killed without a close. The WARN is limited by count rather than by time --
 * the first eight, then each power of two -- so a store that keeps writing at a wrong place
 * cannot flood the log, and the line a test is pointed at is always there for the first ones.
 */
__attribute__((format(printf, 2, 3))) static void violation(zoned_io *z, const char *fmt, ...)
{
	/* Atomic: the in-flight watch counts a second writer before it takes the lock, so this
	 * runs with and without z->lock. The header's word is in the mapping, and an aligned
	 * 64-bit add is atomic there too. */
	uint64_t n = __atomic_add_fetch(&z->violations, 1, __ATOMIC_RELAXED);
	__atomic_fetch_add(&z->st.hdr->violations, 1, __ATOMIC_RELAXED);
	if (z->external)
		__atomic_fetch_add(z->external, 1, __ATOMIC_RELAXED);
	if (n <= 8 || (n & (n - 1)) == 0) {
		char what[256];
		va_list ap;
		va_start(ap, fmt);
		vsnprintf(what, sizeof what, fmt, ap);
		va_end(ap);
		LOG_WARN("zoned: refused %s, as a host-managed drive does (refusal %llu by this "
			 "wrap; further ones are logged at each power of two)",
			 what, (unsigned long long)n);
	}
}

static uint64_t zone_of(const zoned_io *z, uint64_t off)
{
	return off / z->zone_bytes;
}

static bool st_conv(const zstate *st, uint64_t zone)
{
	return (st->flags[zone] & ZF_CONV) != 0;
}

static cs_zoned_cond st_cond(const zstate *st, uint64_t zone)
{
	return (cs_zoned_cond)((st->flags[zone] >> ZF_COND_SHIFT) & ZF_COND_MASK);
}

static bool sequential(const zoned_io *z, uint64_t zone)
{
	return zone < z->zones && !z->convmap[zone];
}

/* The zone's size: the last one is a runt when the device is not a whole number of zones. */
static uint64_t zone_len(const zoned_io *z, uint64_t zone)
{
	return ISO_MIN(z->zone_bytes, z->bytes - zone * z->zone_bytes);
}

/* How much of a sequential zone can be written. */
static uint64_t zone_cap(const zoned_io *z, uint64_t zone)
{
	return ISO_MIN(z->capacity, zone_len(z, zone));
}

static bool journaling(const zoned_io *z)
{
	return z->st.jfd >= 0;
}

static uint64_t ev_data_bytes(const zevent *e)
{
	if (e->kind == EV_CONV_WRITE)
		return 2 * e->len;
	return e->kind == EV_SEQ_RESET ? e->len : 0; /* a write and a finish carry no bytes */
}

/* Deterministic draws for a cut: the same seed cuts the same way on every run and every host. */
static uint64_t mix(uint64_t seed, uint64_t a, uint64_t b)
{
	uint64_t x = seed ^ (a * 0x9E3779B97F4A7C15ull) ^ (b * 0xC2B2AE3D27D4EB4Full);
	x ^= x >> 30;
	x *= 0xBF58476D1CE4E5B9ull;
	x ^= x >> 27;
	x *= 0x94D049BB133111EBull;
	return x ^ (x >> 31);
}

static iso_err pwrite_all(int fd, const void *buf, size_t len, uint64_t off)
{
	const uint8_t *p = buf;
	while (len > 0) {
		ssize_t n = pwrite(fd, p, len, (off_t)off);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return ISO_ERR_IO;
		p += n;
		len -= (size_t)n;
		off += (uint64_t)n;
	}
	return ISO_OK;
}

static iso_err pread_all(int fd, void *buf, size_t len, uint64_t off)
{
	uint8_t *p = buf;
	while (len > 0) {
		ssize_t n = pread(fd, p, len, (off_t)off);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return ISO_ERR_IO;
		p += n;
		len -= (size_t)n;
		off += (uint64_t)n;
	}
	return ISO_OK;
}

/* The bytes moved through memory at once when copying a zone's contents to or from the journal. */
#define ZCOPY_BYTES (1u << 20)

/*
 * inner_patch
 *		Write `len` bytes at `off` of the inner backend, at any alignment.
 *
 * A cut restores sectors that need not be whole blocks of the inner backend (a 512e model tears
 * a 4096-byte block), and the inner may be opened O_DIRECT, so this reads the whole blocks around
 * the range, patches them and writes them back.
 */
static iso_err inner_patch(zoned_io *z, uint64_t off, const void *data, size_t len)
{
	uint64_t bs = z->inner->block_size ? z->inner->block_size : 512;
	uint64_t a = ISO_ALIGN_DOWN(off, bs);
	uint64_t e = ISO_ALIGN_UP(off + len, bs);
	size_t n = (size_t)(e - a);
	uint8_t *buf = iso_aligned_alloc(4096, ISO_ALIGN_UP(n, 4096));
	iso_err rc = z->inner->ops->read(z->inner, buf, n, a);
	if (rc == ISO_OK) {
		memcpy(buf + (off - a), data, len);
		rc = cs_io_write(z->inner, buf, n, a);
	}
	iso_aligned_free(buf);
	return rc;
}

/*
 * preimage_fd_open
 *		Reopen the inner backend's file O_DIRECT and read only, for reading reset pre-images.
 *
 * Returns the descriptor, or -1 when there is none to be had: an inner that is not the pread
 * backend itself (a read behind a wrapper would bypass it; see the cs_io `fd` op), one without
 * a descriptor, or a file the kernel will not open O_DIRECT. -1 is not an error; the pre-images
 * then go through the inner. The caller owns the descriptor and closes it.
 */
static int preimage_fd_open(cs_io *inner)
{
	if (strcmp(inner->ops->name, "sync") != 0 || !inner->ops->fd)
		return -1;
	int fd = inner->ops->fd(inner);
	if (fd < 0)
		return -1;
	/* By the descriptor, not by a path: the path may since name another file, and the image
	 * may be unlinked already. Read only and without O_EXCL, so a block device the inner holds
	 * exclusively is not refused. */
	char p[64];
	snprintf(p, sizeof p, "/proc/self/fd/%d", fd);
	return open(p, O_RDONLY | O_DIRECT | O_CLOEXEC);
}

/*
 * preimage_read
 *		Read `n` bytes of the inner backend at `off`: directly when `reset` and it can.
 *
 * Caller holds z->lock, which is what keeps the direct read from racing an inner write. Only a
 * reset's pre-image is read directly (#552): a conventional write's is a few blocks, often not
 * aligned. A direct read that fails or comes back short is not an error: the inner reads it
 * again, and its answer is the one returned.
 */
static iso_err preimage_read(zoned_io *z, uint8_t *buf, size_t n, uint64_t off, bool reset)
{
	if (reset && z->prefd >= 0 && (off % 4096) == 0 && (n % 4096) == 0) {
		ssize_t got = pread(z->prefd, buf, n, (off_t)off);
		if (got == (ssize_t)n) {
			z->stats.preimage_direct_bytes += n;
			return ISO_OK;
		}
	}
	return z->inner->ops->read(z->inner, buf, n, off);
}

/*
 * journal_copy_in
 *		Copy `len` bytes of the inner backend at `off` into the journal at `at`.
 *
 * Caller holds z->lock. `reset` says the bytes are a reset's pre-image, which preimage_read
 * may read directly.
 */
static iso_err journal_copy_in(zoned_io *z, uint64_t at, uint64_t off, uint64_t len, bool reset)
{
	uint8_t *buf = iso_aligned_alloc(4096, ZCOPY_BYTES);
	iso_err rc = ISO_OK;
	for (uint64_t done = 0; rc == ISO_OK && done < len;) {
		size_t n = (size_t)ISO_MIN(len - done, (uint64_t)ZCOPY_BYTES);
		rc = preimage_read(z, buf, n, off + done, reset);
		if (rc == ISO_OK)
			rc = pwrite_all(z->st.jfd, buf, n, at + done);
		done += n;
	}
	iso_aligned_free(buf);
	return rc;
}

/* Copy `len` bytes of the journal at `at` back into the inner backend at `off`. */
static iso_err journal_copy_out(zoned_io *z, uint64_t at, uint64_t off, uint64_t len)
{
	uint8_t *buf = iso_xmalloc(ZCOPY_BYTES);
	iso_err rc = ISO_OK;
	for (uint64_t done = 0; rc == ISO_OK && done < len;) {
		size_t n = (size_t)ISO_MIN(len - done, (uint64_t)ZCOPY_BYTES);
		rc = pread_all(z->st.jfd, buf, n, at + done);
		if (rc == ISO_OK)
			rc = inner_patch(z, off + done, buf, n);
		done += n;
	}
	free(buf);
	return rc;
}

/*
 * journal_put
 *		Write one event and its bytes at the journal's end, without committing it.
 *
 * Caller holds z->lock. `pre` (the bytes a conventional write replaces, or a reset zone's
 * contents) is copied from the inner backend at `pre_off`; `payload` follows it. The event counts
 * only once the caller has made the change it describes and set log_end to `*end`: an event
 * written for a change that then failed is overwritten by the next one.
 */
static iso_err journal_put(zoned_io *z, const zevent *e, uint64_t pre_off, const void *payload,
			   uint64_t *end)
{
	uint64_t at = z->st.hdr->log_end;
	iso_err rc = pwrite_all(z->st.jfd, e, sizeof *e, at);
	at += sizeof *e;
	if (rc == ISO_OK && (e->kind == EV_SEQ_RESET || e->kind == EV_CONV_WRITE)) {
		rc = journal_copy_in(z, at, pre_off, e->len, e->kind == EV_SEQ_RESET);
		at += e->len;
	}
	if (rc == ISO_OK && e->kind == EV_CONV_WRITE) {
		rc = pwrite_all(z->st.jfd, payload, (size_t)e->len, at);
		at += e->len;
	}
	*end = at;
	return rc;
}

/* Commit the event journal_put wrote. Caller holds z->lock. */
static void journal_commit(zoned_io *z, uint64_t end)
{
	z->st.hdr->log_end = end;
	z->st.hdr->ev_total++;
}

/*
 * journal_compact_finish
 *		Make the live events journal_compact copied to the front the journal's range.
 *
 * Idempotent: a kill anywhere in it leaves `compact` set, and the next open (state_open) calls it
 * again with the same answer.
 */
static void journal_compact_finish(zstate *st)
{
	uint64_t live = st->hdr->compact - 1;
	st->hdr->log_start = 0;
	st->hdr->log_end = live;
	st->hdr->compact = 0;
	/* The bytes past the live events are dead; a kill before the truncate only wastes them. */
	if (ftruncate(st->jfd, (off_t)live) != 0)
		LOG_WARN("zoned: shrinking the journal: %s", strerror(errno));
}

/*
 * journal_compact
 *		Move the unretired events to the journal's front once the retired part is the larger.
 *
 * Caller holds the wrapper's lock. A flush retires a prefix of the journal, and on a device that
 * is written while it flushes the rest is never empty, so without this the file only grows -- by
 * a zone per reset's pre-image and two copies of every conventional write, on the tmpfs a tier-2
 * image lives on (review of z1a). Compacting only when the dead part is at least the live one
 * keeps the file within twice what the unretired events need, at a copy of at most that much.
 *
 * The order is what makes a kill harmless. The live events are copied to [0, live), which does
 * not overlap [log_start, log_end) because log_start >= live, so a kill during the copy leaves
 * the range the header names whole. Then one word, `compact`, says the copy is done, and only
 * then do log_start and log_end move: a kill between those two stores would otherwise name a
 * range from the copy to the old end, over dead bytes. A failed copy leaves the journal as it was.
 *
 * Returns how far the events moved toward the front (0 when they did not), which a flush whose
 * snapshot of log_end was taken before the move subtracts from it.
 */
static uint64_t journal_compact(zstate *st)
{
	uint64_t from = st->hdr->log_start;
	uint64_t live = st->hdr->log_end - from;
	if (from == 0 || from < live)
		return 0;
	uint8_t *buf = iso_xmalloc(ZCOPY_BYTES);
	iso_err rc = ISO_OK;
	for (uint64_t done = 0; rc == ISO_OK && done < live;) {
		size_t n = (size_t)ISO_MIN(live - done, (uint64_t)ZCOPY_BYTES);
		rc = pread_all(st->jfd, buf, n, from + done);
		if (rc == ISO_OK)
			rc = pwrite_all(st->jfd, buf, n, done);
		done += n;
	}
	free(buf);
	if (rc != ISO_OK) {
		LOG_WARN("zoned: compacting the journal: %s; it stays as it is", iso_strerr(rc));
		return 0;
	}
	st->hdr->compact = live + 1;
	journal_compact_finish(st);
	return from;
}

/*
 * event_in_bounds
 *		Whether an event names a place its kind may touch.
 *
 * A sequential write lies inside its zone; a reset starts at its zone's start and its pre-image
 * is at most a zone; a conventional write lies inside conventional zones, wherever the layout put
 * them. Each bound is
 * checked by subtraction so a damaged length cannot wrap it, and bounding `len` by a zone also
 * bounds ev_data_bytes(), which events_load adds to a journal offset.
 */
static bool event_in_bounds(const zstate *st, const zevent *e)
{
	const zstate_hdr *h = st->hdr;
	uint64_t zb = h->zone_bytes;
	if (e->kind == EV_CONV_WRITE) {
		/* The conventional zones lie wherever the layout put them, so each zone the write
		 * touches is looked up; the walk is at most as long as the device has zones. */
		uint64_t dev = h->zones * zb;
		if (e->len == 0 || e->off >= dev || e->len > dev - e->off)
			return false;
		for (uint64_t zn = e->off / zb; zn <= (e->off + e->len - 1) / zb; zn++)
			if (!st_conv(st, zn))
				return false;
		return true;
	}
	if (e->zone >= h->zones || st_conv(st, e->zone))
		return false;
	uint64_t zs = e->zone * zb;
	if (e->kind == EV_SEQ_RESET)
		return e->off == zs && e->len <= zb;
	return e->len > 0 && e->off >= zs && e->off - zs < zb && e->len <= zb - (e->off - zs);
}

/*
 * events_load
 *		Read the unretired events of a journal, in order.
 *
 * Returns ISO_ERR_CORRUPT if an event in [log_start, log_end) is not one this file writes, which
 * means the sidecar and the journal are not each other's, or names a place outside what its
 * kind may touch (event_in_bounds): a cut would follow it into another zone's bytes. `*out` is
 * the caller's to free.
 */
static iso_err events_load(const zstate *st, zev **out, size_t *count)
{
	size_t n = 0, cap = 16;
	zev *ev = iso_xmalloc(cap * sizeof *ev);
	uint64_t at = st->hdr->log_start;
	while (at < st->hdr->log_end) {
		zev v;
		if (pread_all(st->jfd, &v.e, sizeof v.e, at) != ISO_OK || v.e.magic != ZEVENT_MAGIC ||
		    v.e.kind < EV_SEQ_WRITE || v.e.kind > EV_SEQ_FINISH ||
		    !event_in_bounds(st, &v.e)) {
			free(ev);
			return ISO_ERR_CORRUPT;
		}
		v.data_at = at + sizeof v.e;
		at = v.data_at + ev_data_bytes(&v.e);
		if (n == cap) {
			cap *= 2;
			ev = iso_xrealloc(ev, cap * sizeof *ev);
		}
		ev[n++] = v;
	}
	if (at != st->hdr->log_end) {
		free(ev);
		return ISO_ERR_CORRUPT;
	}
	*out = ev;
	*count = n;
	return ISO_OK;
}

/* ------------------------------------------------------------------ opening and closing the state */

/*
 * The most zones a sidecar can describe: more, and state_bytes() would wrap. A header naming
 * more is corrupt, and so is one naming none (a wrap always has at least one zone); without
 * this, a damaged count whose wrapped size happened to equal the file's would be mapped and
 * indexed far past its end.
 */
#define ZSTATE_MAX_ZONES ((SIZE_MAX - sizeof(zstate_hdr)) / (4 * sizeof(uint64_t)))

static size_t state_bytes(uint64_t zones)
{
	return sizeof(zstate_hdr) + 4 * (size_t)zones * sizeof(uint64_t);
}

static void state_point(zstate *st, uint64_t zones)
{
	uint64_t *arrays = (uint64_t *)(void *)(st->hdr + 1);
	st->written = arrays;
	st->flushed = arrays + zones;
	st->named = arrays + 2 * zones;
	st->flags = arrays + 3 * zones;
}

static void state_close(zstate *st)
{
	if (st->map)
		munmap(st->map, st->map_bytes);
	else
		free(st->hdr);
	if (st->fd >= 0)
		close(st->fd);
	if (st->jfd >= 0)
		close(st->jfd);
	memset(st, 0, sizeof *st);
	st->fd = st->jfd = -1;
}

/* An in-memory state, for a wrapper with no state_path. */
static void state_memory(zstate *st, const zstate_hdr *geometry)
{
	memset(st, 0, sizeof *st);
	st->fd = st->jfd = -1;
	st->hdr = iso_xcalloc(1, state_bytes(geometry->zones));
	*st->hdr = *geometry;
	state_point(st, geometry->zones);
}

/*
 * state_open
 *		Map the sidecar at `path` and open its journal `<path>.log`.
 *
 * With `want`, a missing or empty sidecar is made with that geometry, and one made with another
 * geometry is refused; without it (cs_io_zoned_cut_path) the sidecar must exist and its own
 * geometry is taken. On failure `err` says what to do and nothing is left open.
 *
 * The sidecar is locked (flock, exclusive) for as long as it is open, and one held elsewhere is
 * ISO_ERR_BUSY: a cut recorded under a live wrapper would be overwritten by its next store into
 * the mapping, and a second wrap would apply a cut, or move pointers, under the first. The lock
 * goes with the descriptor, so a killed process releases it as it is reaped, which is the moment
 * a harness may cut its files (plan 3b, z2).
 */
static iso_err state_open(const char *path, const zstate_hdr *want, zstate *st, char *err,
			  size_t errsize)
{
	memset(st, 0, sizeof *st);
	st->fd = st->jfd = -1;

	st->fd = open(path, want ? O_RDWR | O_CREAT | O_CLOEXEC : O_RDWR | O_CLOEXEC, 0644);
	if (st->fd < 0) {
		snprintf(err, errsize, "%s: %s", path, strerror(errno));
		return ISO_ERR_IO;
	}
	if (flock(st->fd, LOCK_EX | LOCK_NB) != 0) {
		int e = errno;
		if (e == EWOULDBLOCK)
			snprintf(err, errsize, "%s is in use by a zoned wrapper still open, in this "
				 "process or another: close it, or wait for the process holding it "
				 "to exit, before cutting or wrapping it again", path);
		else
			snprintf(err, errsize, "%s: flock: %s", path, strerror(e));
		state_close(st);
		return e == EWOULDBLOCK ? ISO_ERR_BUSY : ISO_ERR_IO;
	}
	struct stat sb;
	if (fstat(st->fd, &sb) != 0) {
		snprintf(err, errsize, "%s: %s", path, strerror(errno));
		state_close(st);
		return ISO_ERR_IO;
	}
	bool fresh = sb.st_size == 0 && want;
	if (fresh && ftruncate(st->fd, (off_t)state_bytes(want->zones)) != 0) {
		snprintf(err, errsize, "%s: %s", path, strerror(errno));
		state_close(st);
		return ISO_ERR_IO;
	}
	zstate_hdr h;
	/*
	 * A file shorter than the header is refused before it is read: pread_all would refuse it
	 * too, but saying so here also bounds the size compared with state_bytes() below away from
	 * zero, which the static analyzer cannot otherwise see (an mmap of length 0).
	 */
	if (!fresh && ((uint64_t)sb.st_size < sizeof h ||
		       pread_all(st->fd, &h, sizeof h, 0) != ISO_OK)) {
		snprintf(err, errsize, "%s is not a zoned wrapper's state: remove it, and %s.log, "
			 "to start the drive empty", path, path);
		state_close(st);
		return ISO_ERR_CORRUPT;
	}
	if (fresh)
		h = *want;
	if (h.magic != ZSTATE_MAGIC || h.zones == 0 || h.zones > ZSTATE_MAX_ZONES ||
	    (!fresh && (uint64_t)sb.st_size != state_bytes(h.zones))) {
		snprintf(err, errsize, "%s is not a zoned wrapper's state: remove it, and %s.log, "
			 "to start the drive empty", path, path);
		state_close(st);
		return ISO_ERR_CORRUPT;
	}
	if (want && (h.zones != want->zones || h.zone_bytes != want->zone_bytes ||
		     h.conventional != want->conventional || h.capacity != want->capacity ||
		     h.layout_sig != want->layout_sig)) {
		snprintf(err, errsize, "%s was made for %llu zones of %llu bytes (%llu writable), "
			 "%llu conventional, not %llu of %llu (%llu), %llu, or in another layout: "
			 "wrap the image with the geometry it was made with, or remove %s and "
			 "%s.log to start the drive empty",
			 path, (unsigned long long)h.zones, (unsigned long long)h.zone_bytes,
			 (unsigned long long)h.capacity, (unsigned long long)h.conventional,
			 (unsigned long long)want->zones, (unsigned long long)want->zone_bytes,
			 (unsigned long long)want->capacity,
			 (unsigned long long)want->conventional, path, path);
		state_close(st);
		return ISO_ERR_INVAL;
	}

	st->map_bytes = state_bytes(h.zones);
	st->map = mmap(NULL, st->map_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, st->fd, 0);
	if (st->map == MAP_FAILED) {
		st->map = NULL;
		snprintf(err, errsize, "%s: mmap: %s", path, strerror(errno));
		state_close(st);
		return ISO_ERR_IO;
	}
	st->hdr = st->map;
	if (fresh)
		*st->hdr = *want;
	state_point(st, h.zones);

	char jpath[4096];
	snprintf(jpath, sizeof jpath, "%s.log", path);
	st->jfd = open(jpath, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
	if (st->jfd < 0) {
		snprintf(err, errsize, "%s: %s", jpath, strerror(errno));
		state_close(st);
		return ISO_ERR_IO;
	}
	if (st->hdr->compact)
		journal_compact_finish(st); /* a process killed inside journal_compact */
	return ISO_OK;
}

/* ------------------------------------------------------------------ what a cut keeps */

/* Where a zone's pointer is after the first `k` of its events (`idx` indexes `ev`). */
static uint64_t pointer_after(const zstate *st, uint64_t zone, const zev *ev, const size_t *idx,
			      size_t k)
{
	uint64_t ptr = st->flushed[zone];
	for (size_t i = 0; i < k; i++) {
		const zevent *e = &ev[idx[i]].e;
		uint64_t zs = zone * st->hdr->zone_bytes;
		ptr = e->kind == EV_SEQ_RESET ? 0 : e->off + e->len - zs;
	}
	return ptr;
}

/*
 * prefix_for
 *		The longest prefix of a zone's events that leaves its pointer at `target`.
 *
 * The prefix is `*k` whole events and then `*t` cut units of event `*k`, which is then a write.
 * Returns false if no prefix leaves the pointer there: not at an event boundary, and not at a
 * cut unit inside a write.
 */
static bool prefix_for(const zstate *st, uint64_t zone, const zev *ev, const size_t *idx, size_t m,
		       uint64_t target, size_t *k, uint64_t *t)
{
	uint64_t zs = zone * st->hdr->zone_bytes;
	uint64_t sector = st->hdr->sector;
	for (size_t i = m + 1; i-- > 0;) {
		if (pointer_after(st, zone, ev, idx, i) == target) {
			*k = i;
			*t = 0;
			return true;
		}
		if (i == 0)
			break;
		const zevent *e = &ev[idx[i - 1]].e;
		if (e->kind != EV_SEQ_WRITE)
			continue;
		uint64_t from = e->off - zs;
		if (target > from && target < from + e->len && (target - from) % sector == 0) {
			*k = i - 1;
			*t = (target - from) / sector;
			return true;
		}
	}
	return false;
}

/* The indices of `zone`'s events in `ev`, in order; the caller frees them. */
static size_t zone_events(const zev *ev, size_t n, uint64_t zone, size_t **idx)
{
	size_t m = 0;
	*idx = iso_xmalloc((n ? n : 1) * sizeof **idx);
	for (size_t i = 0; i < n; i++)
		if (ev[i].e.kind != EV_CONV_WRITE && ev[i].e.zone == zone)
			(*idx)[m++] = i;
	return m;
}

/*
 * cut_record
 *		Check a cut against the state's events and record it for the next wrap.
 *
 * NAMED pointers are resolved here, so a pointer no prefix of events can produce is refused
 * (ISO_ERR_INVAL, `err` naming the zone) while the test that named it is still running, not at
 * some later open. The mode is stored last and the sidecar msync'd, so the record is whole
 * before it counts.
 */
static iso_err cut_record(zstate *st, const cs_zoned_cut *cut, char *err, size_t errsize)
{
	if (!cut || cut->mode < CS_ZONED_CUT_ALL_LOST || cut->mode > CS_ZONED_CUT_NAMED) {
		snprintf(err, errsize, "no such cut mode");
		return ISO_ERR_INVAL;
	}
	if (st->hdr->cut_mode) {
		snprintf(err, errsize, "a cut is already recorded; wrap the image to apply it first");
		return ISO_ERR_INVAL;
	}
	uint64_t zones = st->hdr->zones;
	if (cut->mode == CS_ZONED_CUT_NAMED && cut->named_count > zones) {
		snprintf(err, errsize, "%zu zones named; the drive has %llu", cut->named_count,
			 (unsigned long long)zones);
		return ISO_ERR_INVAL;
	}

	zev *ev = NULL;
	size_t n = 0;
	iso_err rc = events_load(st, &ev, &n);
	if (rc != ISO_OK) {
		snprintf(err, errsize, "the journal does not match the state; remove both to start "
			 "the drive empty");
		return rc;
	}
	for (uint64_t zone = 0; zone < zones; zone++) {
		uint64_t want = CS_ZONED_CUT_KEEP;
		if (cut->mode == CS_ZONED_CUT_NAMED && zone < cut->named_count)
			want = cut->named[zone];
		st->named[zone] = want;
		if (want == CS_ZONED_CUT_KEEP)
			continue;
		if (st_conv(st, zone)) {
			snprintf(err, errsize, "zone %llu is conventional: it has no pointer to "
				 "name; name it CS_ZONED_CUT_KEEP", (unsigned long long)zone);
			rc = ISO_ERR_INVAL;
			break;
		}
		size_t *idx;
		size_t m = zone_events(ev, n, zone, &idx);
		size_t k;
		uint64_t t;
		bool ok = prefix_for(st, zone, ev, idx, m, want, &k, &t);
		free(idx);
		if (!ok) {
			snprintf(err, errsize, "zone %llu cannot be cut to %llu: no prefix of its "
				 "%zu events since the last flush leaves its pointer there "
				 "(flushed %llu, written %llu, cut unit %llu)",
				 (unsigned long long)zone, (unsigned long long)want, m,
				 (unsigned long long)st->flushed[zone],
				 (unsigned long long)st->written[zone],
				 (unsigned long long)st->hdr->sector);
			rc = ISO_ERR_INVAL;
			break;
		}
	}
	free(ev);
	if (rc != ISO_OK)
		return rc;
	st->hdr->cut_seed = cut->seed;
	st->hdr->cut_mode = (uint64_t)cut->mode;
	if (st->map && msync(st->map, st->map_bytes, MS_SYNC) != 0) {
		snprintf(err, errsize, "msync: %s", strerror(errno));
		return ISO_ERR_IO;
	}
	return ISO_OK;
}

/* Redo what a cut keeps of conventional write `i`: all of it, none, or a seeded subset of its
 * cut units. */
static iso_err conv_redo(zoned_io *z, const zev *v, size_t i, uint64_t mode, uint64_t seed,
			 uint64_t sector)
{
	const zevent *e = &v->e;
	enum { KEEP, DROP, TEAR } fate = KEEP;
	if (mode == CS_ZONED_CUT_ALL_LOST)
		fate = DROP;
	else if (mode == CS_ZONED_CUT_PER_ZONE_PREFIX)
		fate = (int)(mix(seed, i, 1) % 3);
	if (fate == DROP)
		return ISO_OK;

	uint8_t *data = iso_xmalloc((size_t)e->len);
	iso_err rc = pread_all(z->st.jfd, data, (size_t)e->len, v->data_at + e->len);
	for (uint64_t at = 0; rc == ISO_OK && at < e->len; at += sector) {
		uint64_t n = ISO_MIN(sector, e->len - at);
		if (fate == KEEP || (mix(seed, i, 2 + at / sector) & 1))
			rc = inner_patch(z, e->off + at, data + at, (size_t)n);
	}
	free(data);
	return rc;
}

/*
 * cut_apply
 *		Make the drive what the recorded cut leaves of it. Called by the wrap, before any I/O.
 *
 * Conventional writes: all undone, newest first, then the kept ones redone in order. Each
 * sequential zone: its pointer set to the kept prefix's, and if a reset is among the lost events
 * the zone's contents before the first lost one are put back (the old life). Then the inner
 * backend is flushed, and only then are the pointers stored, the journal emptied and the cut
 * cleared: what the cut left is on the inner backend's media before the state says it happened.
 *
 * NOTE: a process that dies inside this function leaves the cut recorded and the journal whole;
 * the conventional undo and redo and the restores are idempotent, so the next wrap applies the
 * same cut again. A death between storing the pointers and clearing the cut is not covered: the
 * window is a few stores into the mapping, and the process here is a test, not a drive.
 */
static iso_err cut_apply(zoned_io *z, char *err, size_t errsize)
{
	zstate *st = &z->st;
	uint64_t mode = st->hdr->cut_mode, seed = st->hdr->cut_seed;
	uint64_t sector = st->hdr->sector; /* the model of the drive that took the writes */
	zev *ev = NULL;
	size_t n = 0;
	iso_err rc = events_load(st, &ev, &n);
	if (rc != ISO_OK) {
		snprintf(err, errsize, "the journal does not match the state; remove both to start "
			 "the drive empty");
		return rc;
	}

	for (size_t i = n; rc == ISO_OK && i-- > 0;)
		if (ev[i].e.kind == EV_CONV_WRITE)
			rc = journal_copy_out(z, ev[i].data_at, ev[i].e.off, ev[i].e.len);
	for (size_t i = 0; rc == ISO_OK && i < n; i++)
		if (ev[i].e.kind == EV_CONV_WRITE)
			rc = conv_redo(z, &ev[i], i, mode, seed, sector);

	uint64_t *ptr = iso_xcalloc((size_t)z->zones, sizeof *ptr);
	for (uint64_t zone = 0; rc == ISO_OK && zone < z->zones; zone++) {
		if (!sequential(z, zone))
			continue;
		size_t *idx;
		size_t m = zone_events(ev, n, zone, &idx);
		size_t k = m;
		uint64_t t = 0;
		if (mode == CS_ZONED_CUT_ALL_LOST) {
			k = 0;
		} else if (mode == CS_ZONED_CUT_PER_ZONE_PREFIX) {
			k = (size_t)(mix(seed, zone, 0) % (m + 1));
			if (k < m && ev[idx[k]].e.kind == EV_SEQ_WRITE) {
				uint64_t units = (ev[idx[k]].e.len + sector - 1) / sector;
				t = mix(seed, zone, 1) % units;
			}
		} else if (st->named[zone] != CS_ZONED_CUT_KEEP &&
			   !prefix_for(st, zone, ev, idx, m, st->named[zone], &k, &t)) {
			snprintf(err, errsize, "the recorded cut of zone %llu no longer matches its "
				 "journal", (unsigned long long)zone);
			rc = ISO_ERR_CORRUPT;
		}

		uint64_t zs = zone * z->zone_bytes;
		ptr[zone] = pointer_after(st, zone, ev, idx, k);
		if (t > 0)
			ptr[zone] = ev[idx[k]].e.off - zs +
				    ISO_MIN(t * sector, ev[idx[k]].e.len);

		/* The first lost reset holds the zone as it was just before it, which is what the
		 * kept prefix left: event k is a write when part of it is kept, so it can be the
		 * first lost one only when it is whole lost. */
		for (size_t j = k; rc == ISO_OK && j < m; j++) {
			if (ev[idx[j]].e.kind == EV_SEQ_RESET) {
				rc = journal_copy_out(z, ev[idx[j]].data_at, zs, ev[idx[j]].e.len);
				break;
			}
		}
		/*
		 * Under STALE, above the kept pointer: a reset leaves the media as it was and a lost
		 * write never reached it, so after the last kept reset the bytes there are that
		 * reset's pre-image, not the lost writes' (review of z1a, F1). Without this a read
		 * above the pointer saw the lost writes and hid the freed-incarnation class -- a
		 * header of the zone's old life read above the pointer -- that z5 guards against.
		 * Above the pre-image the media's older bytes are not known; the image keeps what
		 * it holds.
		 */
		for (size_t j = k; rc == ISO_OK && z->reads == CS_ZONED_READ_STALE && j-- > 0;) {
			const zev *r = &ev[idx[j]];
			if (r->e.kind != EV_SEQ_RESET)
				continue;
			if (r->e.len > ptr[zone])
				rc = journal_copy_out(z, r->data_at + ptr[zone], zs + ptr[zone],
						      r->e.len - ptr[zone]);
			break;
		}
		free(idx);
	}
	free(ev);

	if (rc == ISO_OK)
		rc = cs_io_flush(z->inner);
	if (rc != ISO_OK) {
		if (!*err)
			snprintf(err, errsize, "applying the recorded cut: %s", iso_strerr(rc));
		free(ptr);
		return rc;
	}
	for (uint64_t zone = 0; zone < z->zones; zone++)
		if (sequential(z, zone))
			st->written[zone] = st->flushed[zone] = ptr[zone];
	free(ptr);
	st->hdr->ev_retired = st->hdr->ev_total;
	st->hdr->log_start = st->hdr->log_end = 0;
	if (ftruncate(st->jfd, 0) != 0)
		LOG_WARN("zoned: emptying the journal after a cut: %s", strerror(errno));
	st->hdr->cut_mode = 0;
	if (msync(st->map, st->map_bytes, MS_SYNC) != 0)
		LOG_WARN("zoned: msync after a cut: %s", strerror(errno));
	return ISO_OK;
}

/* ------------------------------------------------------------------ the backend */

/* ------------------------------------------------------------------ zone conditions and limits */

/*
 * cond_refuses
 *		Whether a zone's condition refuses a read, or a write, of [off, off+len).
 *
 * Caller holds z->lock. OFFLINE refuses both; READONLY refuses writes. Counted in
 * stats.condition_refused and not as a violation: a drive that turns a zone read-only under the
 * host breaks no rule of the host's, and the first write to find out must fail without failing a
 * test that asserts zero violations.
 */
static bool cond_refuses(zoned_io *z, uint64_t off, size_t len, bool write)
{
	if (len == 0)
		return false;
	uint64_t last = ISO_MIN(zone_of(z, off + len - 1), z->zones - 1);
	for (uint64_t zone = zone_of(z, off); zone <= last; zone++) {
		cs_zoned_cond c = st_cond(&z->st, zone);
		if (c == CS_ZCOND_OFFLINE || (write && c == CS_ZCOND_READONLY)) {
			z->stats.condition_refused++;
			return true;
		}
	}
	return false;
}

/* Whether a zone holds data and is not full, and can be written: ZNS's "active". */
static bool counts_active(const zoned_io *z, uint64_t zone)
{
	uint64_t wp = z->st.written[zone];
	return sequential(z, zone) && st_cond(&z->st, zone) == CS_ZCOND_NORMAL && wp > 0 &&
	       wp < zone_cap(z, zone);
}

static void open_drop(zoned_io *z, uint64_t zone)
{
	if (z->open[zone]) {
		z->open[zone] = false;
		z->stats.open_now--;
	}
}

/*
 * active_recount
 *		Count the active zones afresh from the pointers and conditions, and close any open
 *		zone that is not one. Caller holds z->lock, or is the wrap.
 *
 * Open zones are a subset of the active ones: a zone that is empty, full, read-only or offline
 * is not open on a drive either.
 */
static void active_recount(zoned_io *z)
{
	uint32_t n = 0;
	for (uint64_t zone = 0; zone < z->zones; zone++) {
		if (counts_active(z, zone))
			n++;
		else
			open_drop(z, zone);
	}
	z->stats.active_now = n;
	z->stats.active_peak = ISO_MAX(z->stats.active_peak, n);
}

/* ZBC's implicit close: the open zone written longest ago goes closed. Caller holds z->lock. */
static void close_lru(zoned_io *z)
{
	uint64_t victim = z->zones;
	for (uint64_t zone = 0; zone < z->zones; zone++)
		if (z->open[zone] && (victim == z->zones || z->use[zone] < z->use[victim]))
			victim = zone;
	if (victim < z->zones) {
		open_drop(z, victim);
		z->stats.implicit_closes++;
	}
}

/*
 * note_write
 *		Account for a sequential write that moved a zone's pointer from `old` to `new`.
 *
 * Caller holds z->lock and has made the write. A zone that is still partly written is open
 * after it (opening it closes the least recently written open zone if the limit says so); a zone
 * the write filled is not. Only called after the write succeeded, so a refused or failed write
 * closes nothing.
 */
static void note_write(zoned_io *z, uint64_t zone, uint64_t old, uint64_t new)
{
	uint64_t cap = zone_cap(z, zone);
	bool was = old > 0 && old < cap, is = new > 0 && new < cap;
	if (!was && is) {
		z->stats.active_now++;
		z->stats.active_peak = ISO_MAX(z->stats.active_peak, z->stats.active_now);
	} else if (was && !is) {
		z->stats.active_now--;
	}
	if (!is) {
		open_drop(z, zone);
		return;
	}
	if (!z->open[zone]) {
		if (z->limits != CS_ZONED_LIMITS_NONE && z->stats.open_now >= z->max_open)
			close_lru(z);
		z->open[zone] = true;
		z->stats.open_now++;
		z->stats.open_peak = ISO_MAX(z->stats.open_peak, z->stats.open_now);
	}
	z->use[zone] = ++z->clock;
}

/*
 * zoned_read
 *		Read through to the inner backend, answering above a write pointer as `reads` says.
 *
 * ISO_ERR_IO once the power is cut, and, under CS_ZONED_READ_ERROR, for a read that reaches
 * above a sequential zone's pointer (counted as a violation, as a drive with URSWRZ off would
 * refuse it). Takes z->lock and holds it across the inner read, so a write or a reset cannot
 * move the pointer between the read and the zeroing that depends on it.
 */
/* A read of the emulated drive, through the inner's cache or (`medium`, #355) its medium. */
static iso_err zoned_read_how(cs_io *base, void *buf, size_t len, uint64_t off, bool medium)
{
	zoned_io *z = (zoned_io *)base;
	iso_err rc = ISO_OK;

	pthread_mutex_lock(&z->lock);
	if (z->off) {
		rc = ISO_ERR_IO;
		goto out;
	}
	if (cond_refuses(z, off, len, false)) {
		rc = ISO_ERR_IO;
		CS_IO_ERR(base, false);
		goto out;
	}

	if (z->reads == CS_ZONED_READ_ERROR) {
		for (size_t done = 0; done < len;) {
			uint64_t at = off + done;
			uint64_t zone = zone_of(z, at);
			size_t span = (size_t)ISO_MIN((uint64_t)(len - done),
						      (zone + 1) * z->zone_bytes - at);
			if (sequential(z, zone) &&
			    at + span > zone * z->zone_bytes + z->st.written[zone]) {
				/* URSWRZ off: the drive refuses rather than answer. */
				violation(z, "a read of %zu bytes at %llu above zone %llu's write "
					  "pointer (reads above it are errors on this drive)",
					  len, (unsigned long long)off, (unsigned long long)zone);
				rc = ISO_ERR_IO;
				CS_IO_ERR(base, false);
				goto out;
			}
			done += span;
		}
	}

	rc = cs_io_inner_read(z->inner, medium, buf, len, off);
	if (rc != ISO_OK) {
		CS_IO_ERR(base, false);
		goto out;
	}

	/* Zero whatever lies above a write pointer, unless the pessimistic drive is being
	 * modelled. ZBC leaves those bytes unspecified; a caller that reads past the pointer and
	 * finds what was written before the zone was reset is working by accident either way. */
	if (z->reads == CS_ZONED_READ_ZEROES) {
		uint8_t *p = buf;
		for (size_t done = 0; done < len;) {
			uint64_t at = off + done;
			uint64_t zone = zone_of(z, at);
			size_t span = (size_t)ISO_MIN((uint64_t)(len - done),
						      (zone + 1) * z->zone_bytes - at);
			if (sequential(z, zone)) {
				uint64_t valid = zone * z->zone_bytes + z->st.written[zone];
				if (at >= valid) {
					memset(p + done, 0, span);
				} else if (at + span > valid) {
					size_t keep = (size_t)(valid - at);
					memset(p + done + keep, 0, span - keep);
				}
			}
			done += span;
		}
	}

	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
out:
	pthread_mutex_unlock(&z->lock);
	return rc;
}

static iso_err zoned_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return zoned_read_how(base, buf, len, off, false);
}

static iso_err zoned_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return zoned_read_how(base, buf, len, off, true);
}

/*
 * zoned_write_locked
 *		Write at a sequential zone's pointer, or anywhere in a conventional zone.
 *
 * Refused with a violation, nothing moved: a sequential write not at the pointer, one past the
 * zone's capacity (so any write to a full zone), one that starts in a conventional zone and
 * reaches a sequential one, one past the device's end (ISO_ERR_RANGE), and, with ZNS limits, one
 * that would make a zone active when `max_active_zones` are. Refused without one, ISO_ERR_IO: any
 * write with the power cut, and one touching a READONLY or OFFLINE zone. Takes z->lock and holds
 * it across the inner write, so the pointer, the journal and the bytes move together as one
 * drive's command would. The order is journal record, inner write, journal commit, pointer: the
 * journal is never behind the pointer, so a cut naming the pointer zone_info() reported always
 * finds a prefix of events that ends there.
 */
static iso_err zoned_write_locked(zoned_io *z, const void *buf, size_t len, uint64_t off)
{
	cs_io *base = &z->base;
	uint64_t zone = zone_of(z, off);
	bool seq = sequential(z, zone);
	iso_err rc = ISO_OK;

	pthread_mutex_lock(&z->lock);
	if (z->off) {
		/* The power is off: nothing lands, and nothing the store does on its way out is
		 * counted against it -- a drive that is gone breaks no rule. */
		rc = ISO_ERR_IO;
		goto out;
	}
	if (off > z->bytes || len > z->bytes - off) {
		/* The inner file would grow, and a real drive has an end. */
		violation(z, "a write of %zu bytes at %llu, past the end of the device", len,
			  (unsigned long long)off);
		CS_IO_ERR(base, true);
		rc = ISO_ERR_RANGE;
		goto out;
	}
	if (cond_refuses(z, off, len, true)) {
		CS_IO_ERR(base, true);
		rc = ISO_ERR_IO;
		goto out;
	}

	if (seq) {
		uint64_t zone_start = zone * z->zone_bytes;
		uint64_t wp = z->st.written[zone];
		uint64_t want = zone_start + wp;
		uint64_t cap = zone_cap(z, zone);

		if (off != want) {
			violation(z, "a write of %zu bytes at %llu: zone %llu's write pointer is "
				  "at %llu", len, (unsigned long long)off,
				  (unsigned long long)zone, (unsigned long long)want);
			CS_IO_ERR(base, true);
			rc = ISO_ERR_IO;
			goto out;
		}
		if (off + len > zone_start + cap) {
			/* A write may not span zones, nor pass the capacity: each zone has its own
			 * pointer, and a drive would reject the part that lands past it. */
			violation(z, "a write of %zu bytes at %llu across the end of zone %llu's "
				  "writable capacity", len, (unsigned long long)off,
				  (unsigned long long)zone);
			CS_IO_ERR(base, true);
			rc = ISO_ERR_IO;
			goto out;
		}
		if (z->limits == CS_ZONED_LIMITS_ZNS && z->max_active > 0 && len > 0 && wp == 0 &&
		    wp + len < cap && z->stats.active_now >= z->max_active) {
			/* ZNS refuses what ZBC would have closed a zone for: nothing is closed, the
			 * host must finish or reset a zone first. */
			z->stats.active_refused++;
			violation(z, "a write of %zu bytes at %llu opening zone %llu with %u zones already "
				  "active (ZNS closes none for the host)", len,
				  (unsigned long long)off, (unsigned long long)zone,
				  z->max_active);
			CS_IO_ERR(base, true);
			LOG_DEBUG("zoned: refused a write opening zone %llu; %u zones are active",
				  (unsigned long long)zone, (unsigned)z->stats.active_now);
			rc = ISO_ERR_IO;
			goto out;
		}
	} else if (len > 0) {
		/* Every zone the write touches, not only the last: with conventional zones on
		 * both sides of a sequential one (an interleaved layout) the ends are fine and
		 * the middle is not, and a drive refuses the command whole. */
		for (uint64_t zn = zone + 1, last = zone_of(z, off + len - 1); zn <= last; zn++) {
			if (sequential(z, zn)) {
				violation(z, "a write of %zu bytes at %llu across sequential zone %llu, between "
					  "conventional zones", len, (unsigned long long)off,
					  (unsigned long long)zn);
				CS_IO_ERR(base, true);
				rc = ISO_ERR_IO;
				goto out;
			}
		}
	}

	uint64_t end = 0;
	if (journaling(z)) {
		zevent e = { .magic = ZEVENT_MAGIC, .kind = seq ? EV_SEQ_WRITE : EV_CONV_WRITE,
			     .zone = zone, .off = off, .len = len };
		rc = journal_put(z, &e, off, buf, &end);
		if (rc != ISO_OK) {
			CS_IO_ERR(base, true);
			goto out;
		}
	}

	rc = cs_io_write(z->inner, buf, len, off);
	if (rc != ISO_OK) {
		CS_IO_ERR(base, true);
		goto out;
	}

	/*
	 * NOTE: a process killed before the commit has written the bytes and recorded nothing, and
	 * reopens with the write lost (the bytes lie above the pointer); one killed between the
	 * commit and the pointer reopens with it made, since the open sets the pointer from the
	 * journal (pointers_from_journal). A drive may do either with a write it never
	 * acknowledged. The pointer moves last so that it is never ahead of the journal: a pointer
	 * the journal cannot reach would be dropped by any cut, and refused by a NAMED one
	 * (review F2).
	 */
	if (journaling(z))
		journal_commit(z, end);
	else
		z->st.hdr->ev_total++;
	if (seq) {
		uint64_t old = z->st.written[zone];
		z->st.written[zone] = old + len;
		note_write(z, zone, old, old + len);
	}

	CS_IO_COUNT(base->writes, 1);
	CS_IO_COUNT(base->bytes_written, len);
out:
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * zoned_write
 *		The in-flight watch around zoned_write_locked.
 *
 * A second write to a sequential zone while one is still in flight is a violation, counted at
 * once and before the lock is taken: a real queue may reorder two writes outstanding to one zone,
 * so a host that has any is relying on luck. The store keeps one per zone by writing under its
 * device lock; this is what would notice if it stopped. The second write itself is not refused
 * (it waits for the lock, and succeeds if it is then at the pointer): the count is the finding.
 */
static iso_err zoned_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	zoned_io *z = (zoned_io *)base;
	if (base->read_only)
		return ISO_ERR_PERM;
	if (z->before_write)
		z->before_write(base, z->before_write_arg, off);

	uint64_t zone = zone_of(z, off);
	bool watched = sequential(z, zone);
	if (watched && __atomic_fetch_add(&z->inflight[zone], 1, __ATOMIC_ACQ_REL) != 0)
		violation(z, "a write of %zu bytes at %llu while another is in flight to zone %llu",
			  len, (unsigned long long)off, (unsigned long long)zone);
	iso_err rc = zoned_write_locked(z, buf, len, off);
	if (watched)
		__atomic_fetch_sub(&z->inflight[zone], 1, __ATOMIC_ACQ_REL);
	return rc;
}

/*
 * zoned_flush
 *		Flush the inner backend, then count as flushed what was written before it began.
 *
 * The pointers and the event count are snapshotted under the lock first, and only that snapshot
 * is retired after the inner flush succeeds: a write that completes while the flush runs may or
 * may not be on the media, so it stays in the journal for a cut to choose. With several flush
 * threads, a flush whose snapshot is older than what another already retired retires nothing.
 * A failed inner flush retires nothing either: the pointer counts as flushed only once the bytes
 * under it are. A cut made while the flush runs, or by before_flush, makes the flush fail. A
 * drive whose flushes lie answers ISO_OK and retires nothing.
 */
static iso_err zoned_flush(cs_io *base)
{
	zoned_io *z = (zoned_io *)base;
	CS_IO_COUNT(base->flushes, 1);

	if (z->before_flush)
		z->before_flush(base, z->before_flush_arg);

	pthread_mutex_lock(&z->lock);
	if (z->off || z->flushes_lie) {
		pthread_mutex_unlock(&z->lock);
		return z->off ? ISO_ERR_IO : ISO_OK;
	}
	uint64_t *snap = iso_xmalloc((size_t)z->zones * sizeof *snap);
	memcpy(snap, z->st.written, (size_t)z->zones * sizeof *snap);
	uint64_t snap_ev = z->st.hdr->ev_total;
	uint64_t snap_end = z->st.hdr->log_end;
	uint64_t snap_compacted = z->compacted;
	pthread_mutex_unlock(&z->lock);

	iso_err rc = cs_io_flush(z->inner);

	pthread_mutex_lock(&z->lock);
	if (z->off) {
		rc = ISO_ERR_IO;
	} else if (rc == ISO_OK && snap_ev > z->st.hdr->ev_retired) {
		memcpy(z->st.flushed, snap, (size_t)z->zones * sizeof *snap);
		z->st.hdr->ev_retired = snap_ev;
		/*
		 * Another flush retired an older snapshot while this one ran, and its compaction moved
		 * the events toward the front: this snapshot's end moved with them. Only an older
		 * snapshot can have compacted meanwhile (a newer one retires this one's events and
		 * makes this retire nothing), so the end is never ahead of the compaction's start.
		 */
		z->st.hdr->log_start = snap_end - (z->compacted - snap_compacted);
		/* With nothing left to cut this empties the journal; otherwise it bounds it. */
		if (journaling(z))
			z->compacted += journal_compact(&z->st);
		if (z->st.map && msync(z->st.map, z->st.map_bytes, MS_SYNC) != 0)
			LOG_WARN("zoned: msync: %s", strerror(errno));
	}
	pthread_mutex_unlock(&z->lock);
	free(snap);
	return rc;
}

/*
 * reset_zone
 *		Reset one sequential zone. Caller holds z->lock.
 *
 * The zone's contents up to its pointer go to the journal and the reset is committed there, then
 * the pointer rewinds, and only then is the inner backend discarded (unless the drive keeps stale
 * bytes). Discarding last is what makes a kill at any point harmless: until the discard the old
 * bytes are still in the image, and once it is made the journal already holds them, so a later
 * cut that loses the reset brings the old life back either way, and the open sets the pointer
 * from the journal (pointers_from_journal), so a kill between the commit and the rewind reopens
 * with the reset made. The old order -- discard, rewind, commit -- left a kill after the discard
 * reopening at the old pointer over a discarded zone (z1a's XXX, review F2).
 *
 * A failed discard undoes the rest, journal first: the zone is as it was, and a kill inside the
 * undo reopens on one side of the reset or the other, as the journal says.
 * Then the zone is neither open nor active, which is the accounting of the drive's limits: it is
 * done last, after the discard has succeeded, so the undo has nothing of it to take back.
 */
static iso_err reset_zone(zoned_io *z, uint64_t zone)
{
	uint64_t zs = zone * z->zone_bytes;
	uint64_t was = z->st.written[zone];
	uint64_t start = z->st.hdr->log_end;
	bool was_active = counts_active(z, zone); /* before the rewind empties it */
	iso_err rc = ISO_OK;
	if (journaling(z)) {
		uint64_t end = 0;
		zevent e = { .magic = ZEVENT_MAGIC, .kind = EV_SEQ_RESET, .zone = zone, .off = zs,
			     .len = was };
		rc = journal_put(z, &e, zs, NULL, &end);
		if (rc != ISO_OK)
			return rc;
		journal_commit(z, end);
	} else {
		z->st.hdr->ev_total++;
	}
	z->st.written[zone] = 0;

	if (z->reads != CS_ZONED_READ_STALE) {
		/* Pass it down so the space is actually released; a backend that cannot is not
		 * broken. */
		rc = cs_io_discard(z->inner, zs, zone_len(z, zone));
		if (rc == ISO_ERR_UNSUPPORTED)
			rc = ISO_OK;
		if (rc != ISO_OK) {
			if (journaling(z))
				z->st.hdr->log_end = start;
			z->st.hdr->ev_total--;
			z->st.written[zone] = was;
			return rc;
		}
	}
	/* The limits' accounting follows the rewind and is done only once the discard has held. */
	if (was_active)
		z->stats.active_now--;
	open_drop(z, zone);
	return ISO_OK;
}

/*
 * zoned_discard
 *		On a zoned device a discard is a zone reset: it rewinds the pointer and erases the zone.
 *
 * Byte 0 to the device's end is the one range the kernel turns into RESET ALL: it resets every
 * sequential zone that is not READONLY or OFFLINE, and is not refused for covering the
 * conventional ones. Any other range must be whole zones (the last zone's end is the device's)
 * and is validated before anything moves: a range off the zone grid, or covering a conventional
 * zone as a drive refuses it, is a violation (ISO_ERR_INVAL); one past the device's end ISO_ERR_RANGE;
 * one covering a READONLY or OFFLINE zone ISO_ERR_IO, counted as a condition refusal. Takes the
 * lock; ISO_ERR_IO with the power cut.
 */
static iso_err zoned_discard(cs_io *base, uint64_t off, uint64_t len)
{
	zoned_io *z = (zoned_io *)base;
	if (base->read_only)
		return ISO_ERR_PERM;

	iso_err rc = ISO_OK;
	pthread_mutex_lock(&z->lock);
	if (z->off) {
		rc = ISO_ERR_IO;
		goto out;
	}

	bool whole = off == 0 && len > 0 && (len == z->bytes || len == z->zones * z->zone_bytes);
	if (whole) {
		for (uint64_t zone = 0; rc == ISO_OK && zone < z->zones; zone++)
			if (sequential(z, zone) && st_cond(&z->st, zone) == CS_ZCOND_NORMAL)
				rc = reset_zone(z, zone);
		goto out;
	}

	if (off > z->bytes || len > z->bytes - off) {
		/* Before `off + len` is formed: a sum that wraps would look like a small, aligned
		 * end and a reset that does nothing is the one answer a reset must not give. */
		rc = ISO_ERR_RANGE;
		goto out;
	}
	uint64_t end = off + len;
	if (len == 0 || off % z->zone_bytes != 0 ||
	    (end % z->zone_bytes != 0 && end != z->bytes)) {
		/* Not something the hardware offers, so accepting it would hide a caller that
		 * thinks in blocks where it has to think in zones. */
		violation(z, "a reset of %llu bytes at %llu, which is not whole zones",
			  (unsigned long long)len, (unsigned long long)off);
		rc = ISO_ERR_INVAL;
		goto out;
	}
	uint64_t first = zone_of(z, off);
	uint64_t last = zone_of(z, end - 1);
	for (uint64_t zone = first; zone <= last; zone++) {
		if (!sequential(z, zone)) {
			violation(z, "a reset of conventional zone %llu", (unsigned long long)zone);
			LOG_DEBUG("zoned: refused a reset of conventional zone %llu",
				  (unsigned long long)zone);
			rc = ISO_ERR_INVAL;
			goto out;
		}
		if (st_cond(&z->st, zone) != CS_ZCOND_NORMAL) {
			z->stats.condition_refused++;
			rc = ISO_ERR_IO;
			goto out;
		}
	}
	for (uint64_t zone = first; rc == ISO_OK && zone <= last; zone++)
		rc = reset_zone(z, zone);
out:
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * zoned_zone_wp
 *		Where the zone holding `off` is writable from: its pointer, absolute.
 *
 * A full zone answers its capacity end. A conventional zone has no pointer and answers its end,
 * which is what a scan wants. ISO_ERR_RANGE past the last zone; ISO_ERR_IO for an OFFLINE zone,
 * whose pointer the drive does not know, and with the power cut.
 */
static iso_err zoned_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	zoned_io *z = (zoned_io *)base;
	uint64_t zone = zone_of(z, off);
	if (zone >= z->zones)
		return ISO_ERR_RANGE;

	pthread_mutex_lock(&z->lock);
	iso_err rc = z->off ? ISO_ERR_IO : ISO_OK;
	if (rc == ISO_OK && st_cond(&z->st, zone) == CS_ZCOND_OFFLINE) {
		z->stats.condition_refused++;
		rc = ISO_ERR_IO;
	}
	*wp = zone * z->zone_bytes + (sequential(z, zone) ? z->st.written[zone] : zone_len(z, zone));
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * zoned_report_zones
 *		REPORT ZONES from the written pointers: what a drive would answer now.
 *
 * The wrap keeps no conditions beyond its pointers, so a sequential zone is EMPTY at its start,
 * FULL at its end and IMP_OPEN between (z1b's zone states refine this). Answers at most
 * `report_max` zones per call when the test set it, so the caller's loop over short answers is
 * exercised. A powered-off wrap answers ISO_ERR_IO, as every other call does.
 */
static iso_err zoned_report_zones(cs_io *base, uint64_t zone, cs_io_zone *out, size_t n,
				  size_t *got)
{
	zoned_io *z = (zoned_io *)base;
	*got = 0;
	if (z->report_max && n > z->report_max)
		n = z->report_max;

	pthread_mutex_lock(&z->lock);
	iso_err rc = z->off ? ISO_ERR_IO : ISO_OK;
	for (size_t i = 0; rc == ISO_OK && i < n && zone + i < z->zones; i++) {
		uint64_t zn = zone + i;
		cs_io_zone *e = &out[i];
		e->start = zn * z->zone_bytes;
		e->len = e->capacity = z->zone_bytes;
		e->conventional = !sequential(z, zn);
		if (e->conventional) {
			e->wp = e->start + e->len;
			e->cond = CS_ZONE_COND_NOT_WP;
		} else {
			uint64_t w = z->st.written[zn];
			e->wp = e->start + w;
			e->cond = w == 0		  ? CS_ZONE_COND_EMPTY
				  : w >= z->zone_bytes ? CS_ZONE_COND_FULL
						       : CS_ZONE_COND_IMP_OPEN;
			/* A zone's condition outranks its pointer, which ZBC leaves undefined there.
			 * null_blk answers all ones; this answers 0, the undefined answer that would
			 * do harm if the store used it: every walk of the zone would end at once.
			 * cs_io_zoned_keep_bad_pointers keeps the true one instead, the undefined
			 * answer that looks most like a working zone's. */
			cs_zoned_cond c = st_cond(&z->st, zn);
			if (c != CS_ZCOND_NORMAL) {
				e->cond = c == CS_ZCOND_OFFLINE ? CS_ZONE_COND_OFFLINE
								: CS_ZONE_COND_READONLY;
				if (!z->keep_bad_pointers)
					e->wp = 0;
			}
		}
		*got = i + 1;
	}
	if (rc == ISO_OK)
		z->reports++;
	pthread_mutex_unlock(&z->lock);
	return rc;
}

static uint64_t zoned_size(cs_io *base)
{
	return cs_io_size(((zoned_io *)base)->inner);
}

/* Closing is not a flush: a drive whose host closes it keeps its cache, so what is unflushed stays
 * in the journal for a later cut, and the pointers are already in the sidecar. */
static void zoned_close(cs_io *base)
{
	zoned_io *z = (zoned_io *)base;
	state_close(&z->st);
	if (z->prefd >= 0)
		close(z->prefd);
	cs_io_close(z->inner);
	pthread_mutex_destroy(&z->lock);
	free(z->convmap);
	free(z->open);
	free(z->use);
	free(z->inflight);
	free(z);
}

/* `.fd` is left unset on purpose: a zoned device's writes must go to a write pointer, which a
 * mapping cannot honour. */
static const cs_io_ops zoned_ops = {
	.name = "zoned",
	.read = zoned_read,
	.read_medium = zoned_read_medium,
	.write = zoned_write,
	.flush = zoned_flush,
	.discard = zoned_discard,
	.zone_wp = zoned_zone_wp,
	.report_zones = zoned_report_zones,
	.size = zoned_size,
	.close = zoned_close,
};

/* A hash of the layout and capacity, so a state made for another is refused at the wrap. */
static uint64_t layout_hash(const uint8_t *conv, uint64_t zones, uint64_t capacity)
{
	uint64_t h = 0xCBF29CE484222325ull ^ capacity;
	for (uint64_t zone = 0; zone < zones; zone++)
		h = (h ^ (conv[zone] ? 0x9Eu : 0x31u)) * 0x100000001B3ull;
	return h;
}

/*
 * layout_build
 *		Mark which zones are conventional, as `opts` says. Returns the reason for refusing
 *		the options, or NULL.
 */
static const char *layout_build(const cs_io_zoned_opts *opts, uint64_t zones, uint8_t *conv)
{
	uint64_t run = opts->conventional_zones ? opts->conventional_zones : 1;
	uint64_t back = opts->conventional_back ? opts->conventional_back : 1;
	uint64_t stride = opts->conventional_stride ? opts->conventional_stride : 4;

	switch (opts->layout) {
	case CS_ZONED_LAYOUT_FRONT:
		for (uint64_t zone = 0; zone < ISO_MIN(run, zones); zone++)
			conv[zone] = 1;
		return NULL;
	case CS_ZONED_LAYOUT_FRONT_BACK:
		for (uint64_t zone = 0; zone < ISO_MIN(run, zones); zone++)
			conv[zone] = 1;
		for (uint64_t zone = 0; zone < ISO_MIN(back, zones); zone++)
			conv[zones - 1 - zone] = 1;
		if (run >= zones || back >= zones - run)
			return "conventional_zones + conventional_back cover every zone, so no zone "
			       "is sequential: lower them or use a bigger image";
		return NULL;
	case CS_ZONED_LAYOUT_NONE:
		return NULL;
	case CS_ZONED_LAYOUT_INTERLEAVED:
		if (stride <= run)
			return "conventional_stride must exceed conventional_zones, or no zone is "
			       "sequential";
		for (uint64_t zone = 0; zone < zones; zone++)
			conv[zone] = zone % stride < run;
		return NULL;
	}
	return "no such zone layout";
}

/*
 * pointers_from_journal
 *		Set each sequential zone's written pointer from its flushed one and the events since.
 *
 * Called by the wrap, after any cut is applied and before any I/O. The journal is the record of
 * what the drive was given: a write and a reset each commit their event before the store that
 * moves the pointer, so a process killed between the two left a pointer one event behind, and
 * this puts it where the event says (a write made, a reset made). It also refuses a damaged
 * journal at the open, as ISO_ERR_CORRUPT, rather than at a later cut.
 */
static iso_err pointers_from_journal(zoned_io *z, char *err, size_t errsize)
{
	zev *ev = NULL;
	size_t n = 0;
	iso_err rc = events_load(&z->st, &ev, &n);
	if (rc != ISO_OK) {
		snprintf(err, errsize, "the journal does not match the state; remove both to start "
			 "the drive empty");
		return rc;
	}
	for (uint64_t zone = z->conventional; zone < z->zones; zone++)
		z->st.written[zone] = z->st.flushed[zone];
	for (size_t i = 0; i < n; i++) {
		const zevent *e = &ev[i].e;
		if (e->kind == EV_CONV_WRITE)
			continue;
		z->st.written[e->zone] =
			e->kind == EV_SEQ_RESET ? 0 : e->off + e->len - e->zone * z->zone_bytes;
	}
	free(ev);
	return ISO_OK;
}

/*
 * cs_io_zoned_wrap
 *		Wrap `inner` as a host-managed drive; see cs_io.h for the options.
 *
 * Takes ownership of `inner`. With a state_path, the drive's state is opened beside the image (or
 * made, for a fresh one), and a cut recorded there is applied before this returns. Returns NULL,
 * `inner` closed and the reason logged naming what to do, if the options are not a drive (a
 * capacity over the zone size, an interleaving with no sequential zone), the state cannot be
 * opened or was made for another geometry, layout or capacity, or holds a cut that cannot be
 * applied (on a read-only inner, say). Every zone starts closed, as after a drive reset, whatever
 * was open when the state was last used.
 */
cs_io *cs_io_zoned_wrap(cs_io *inner, const cs_io_zoned_opts *opts)
{
	cs_io_zoned_opts defaults = { 0 };
	if (!opts)
		opts = &defaults;

	uint64_t zone_bytes = opts->zone_bytes ? opts->zone_bytes : 64ull * ISO_MIB;
	uint64_t bytes = cs_io_size(inner);
	uint64_t zones = ISO_MAX((bytes + zone_bytes - 1) / zone_bytes, 1);
	uint64_t capacity = opts->zone_capacity ? opts->zone_capacity : zone_bytes;
	uint8_t *conv = iso_xcalloc((size_t)zones, 1);
	const char *bad = NULL;
	if (capacity > zone_bytes)
		bad = "zone_capacity is above zone_bytes: a zone cannot hold more than its size";
	else if (opts->limits > CS_ZONED_LIMITS_ZNS)
		bad = "no such limits mode";
	else
		bad = layout_build(opts, zones, conv);
	if (bad) {
		LOG_ERR("zoned: %s", bad);
		free(conv);
		cs_io_close(inner);
		return NULL;
	}
	uint64_t nconv = 0, front = 0;
	for (uint64_t zone = 0; zone < zones; zone++)
		nconv += conv[zone];
	while (front < zones && conv[front])
		front++;

	zoned_io *z = iso_xcalloc(1, sizeof *z);
	z->base.ops = &zoned_ops;
	z->base.block_size = inner->block_size;
	z->base.read_only = inner->read_only;
	z->inner = inner;
	z->prefd = preimage_fd_open(inner);
	pthread_mutex_init(&z->lock, NULL);

	z->bytes = bytes;
	z->zone_bytes = zone_bytes;
	z->zones = zones;
	z->capacity = capacity;
	z->convmap = conv;
	z->conventional = nconv;
	z->sector = opts->cut_sector ? opts->cut_sector
				     : (inner->block_size ? inner->block_size : 4096);
	z->reads = opts->reads_above_wp;
	z->limits = opts->limits;
	z->max_open = opts->max_open_zones ? opts->max_open_zones : 128;
	z->max_active = opts->max_active_zones;
	z->before_flush = opts->before_flush;
	z->before_flush_arg = opts->before_flush_arg;
	z->before_write = opts->before_write;
	z->before_write_arg = opts->before_write_arg;
	z->flushes_lie = opts->flushes_lie;
	z->open = iso_xcalloc((size_t)zones, sizeof *z->open);
	z->use = iso_xcalloc((size_t)zones, sizeof *z->use);
	z->inflight = iso_xcalloc((size_t)zones, sizeof *z->inflight);

	z->base.zoned = opts->model != CS_ZONED_NONE ? opts->model : CS_ZONED_HOST_MANAGED;
	z->base.zone_bytes = zone_bytes;
	/* What a kernel device would report: the run at the front, which is all the store counts
	 * (cs_io_sync.c's count_conventional_zones; z11 widens both). */
	z->base.conventional_zones = front;
	z->base.max_open_zones = z->max_open;
	z->base.max_active_zones = z->max_active;
	z->base.zone_capacity = capacity == zone_bytes ? 0 : capacity;
	z->external = opts->violations;
	z->report_max = opts->report_max;

	zstate_hdr geometry = { .magic = ZSTATE_MAGIC, .zones = zones, .zone_bytes = zone_bytes,
				.conventional = nconv, .sector = z->sector, .capacity = capacity,
				.layout_sig = layout_hash(conv, zones, capacity) };
	char err[1024] = "";
	iso_err rc = ISO_OK;
	if (!opts->state_path)
		state_memory(&z->st, &geometry);
	else
		rc = state_open(opts->state_path, &geometry, &z->st, err, sizeof err);
	if (rc == ISO_OK) {
		/* The layout is checked by hash above, so this only writes what a fresh state
		 * lacks; the conditions in the same words are the drive's and are kept. */
		for (uint64_t zone = 0; zone < zones; zone++)
			z->st.flags[zone] = (z->st.flags[zone] & ~ZF_CONV) | (conv[zone] ? ZF_CONV : 0);
		if (opts->state_path && z->st.hdr->cut_mode) {
			if (inner->read_only) {
				snprintf(err, sizeof err, "%s holds a power cut not yet applied, which "
					 "needs a writable image: wrap it writable once",
					 opts->state_path);
				rc = ISO_ERR_PERM;
			} else {
				rc = cut_apply(z, err, sizeof err);
			}
		}
	}
	if (rc == ISO_OK)
		rc = pointers_from_journal(z, err, sizeof err);
	if (rc != ISO_OK) {
		LOG_ERR("zoned: %s", err);
		zoned_close(&z->base);
		return NULL;
	}
	if (opts->state_path)
		/* The cut unit is the model's, and a later reopen may model another drive. */
		z->st.hdr->sector = z->sector;
	active_recount(z);
	return &z->base;
}

/* How many operations the wrapper has refused, plus the ones the in-flight watch counted. */
uint64_t cs_io_zoned_violations(const cs_io *base)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	return __atomic_load_n(&((const zoned_io *)base)->violations, __ATOMIC_RELAXED);
}

/*
 * cs_io_zoned_reports
 *		How many report_zones calls the wrap has answered: a test's count of REPORT ZONES.
 */
uint64_t cs_io_zoned_reports(cs_io *base)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	pthread_mutex_lock(&z->lock);
	uint64_t n = z->reports;
	pthread_mutex_unlock(&z->lock);
	return n;
}

/*
 * cs_io_zoned_zone_info
 *		One zone's pointers, state, condition and count of events since the last flush.
 *
 * ISO_ERR_RANGE past the last zone. Without a state_path no events are journaled, so `events`
 * is 0. Takes the wrapper's lock; safe from before_flush.
 */
iso_err cs_io_zoned_zone_info(cs_io *base, uint64_t zone, cs_zoned_zone_info *out)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	if (zone >= z->zones)
		return ISO_ERR_RANGE;

	memset(out, 0, sizeof *out);
	pthread_mutex_lock(&z->lock);
	iso_err rc = ISO_OK;
	out->conventional = !sequential(z, zone);
	out->length = zone_len(z, zone);
	out->capacity = out->conventional ? out->length : zone_cap(z, zone);
	out->written = out->conventional ? out->length : z->st.written[zone];
	out->flushed = out->conventional ? out->length : z->st.flushed[zone];
	out->cond = st_cond(&z->st, zone);
	if (out->conventional) {
		out->state = CS_ZSTATE_NOT_WP;
	} else if (out->written == 0) {
		out->state = CS_ZSTATE_EMPTY;
	} else if (out->written >= out->capacity) {
		out->state = CS_ZSTATE_FULL;
	} else {
		out->state = z->open[zone] ? CS_ZSTATE_IMPLICIT_OPEN : CS_ZSTATE_CLOSED;
	}
	if (journaling(z)) {
		zev *ev = NULL;
		size_t n = 0;
		rc = events_load(&z->st, &ev, &n);
		for (size_t i = 0; rc == ISO_OK && i < n; i++)
			if (ev[i].e.kind != EV_CONV_WRITE ? ev[i].e.zone == zone
							   : zone_of(z, ev[i].e.off) == zone)
				out->events++;
		free(ev);
	}
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * cs_io_zoned_stats
 *		The counts of open and active zones, of what the rules have refused or closed, and of
 *		the pre-image reads that went direct.
 *
 * preimage_fd_direct asks the kernel about the descriptor itself, so a test sees a reopen that
 * lost O_DIRECT, which would bring back the page-per-I/O copy of #552 while still counting its
 * bytes as read through the wrap's own descriptor.
 */
void cs_io_zoned_stats(cs_io *base, cs_zoned_stats *out)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	pthread_mutex_lock(&z->lock);
	*out = z->stats;
	int fl = z->prefd >= 0 ? fcntl(z->prefd, F_GETFL) : -1;
	out->preimage_fd_direct = fl >= 0 && (fl & O_DIRECT);
	pthread_mutex_unlock(&z->lock);
}

/*
 * cs_io_zoned_keep_bad_pointers
 *		From now on a report gives a READONLY or OFFLINE zone's pointer where it stood.
 *
 * ZBC leaves that pointer undefined, so a drive may answer anything, and the true value is the
 * answer that looks most like a working zone's. Lasts as long as this wrapper; a test's knob, not
 * in the state.
 */
void cs_io_zoned_keep_bad_pointers(cs_io *base)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	pthread_mutex_lock(&z->lock);
	z->keep_bad_pointers = true;
	pthread_mutex_unlock(&z->lock);
}

/*
 * cs_io_zoned_set_condition
 *		Turn a zone READONLY or OFFLINE, or back to NORMAL.
 *
 * Any zone, conventional or not. The condition is the drive's, so it is stored in the state and a
 * later wrap finds it. An OFFLINE or READONLY zone is no longer active or open, and a pointer it
 * had is kept for when it is made NORMAL again (a test's way of repairing the drive). ISO_ERR_RANGE
 * past the last zone, ISO_ERR_INVAL for no such condition, ISO_ERR_IO with the power cut,
 * ISO_ERR_BUSY, nothing changed, for a NORMAL that would leave more than max_active_zones zones
 * active under ZNS limits (the slot the zone gave up was taken meanwhile).
 */
iso_err cs_io_zoned_set_condition(cs_io *base, uint64_t zone, cs_zoned_cond cond)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	if (zone >= z->zones)
		return ISO_ERR_RANGE;
	if (cond < CS_ZCOND_NORMAL || cond > CS_ZCOND_OFFLINE)
		return ISO_ERR_INVAL;

	pthread_mutex_lock(&z->lock);
	iso_err rc = ISO_OK;
	if (z->off) {
		rc = ISO_ERR_IO;
	} else {
		uint64_t old = z->st.flags[zone];
		z->st.flags[zone] = (old & ~(ZF_COND_MASK << ZF_COND_SHIFT)) |
				    ((uint64_t)cond << ZF_COND_SHIFT);
		uint32_t n = 0;
		for (uint64_t zn = 0; zn < z->zones; zn++)
			n += counts_active(z, zn);
		if (z->limits == CS_ZONED_LIMITS_ZNS && z->max_active > 0 && n > z->max_active &&
		    n > z->stats.active_now) {
			/* Repairing a zone that holds data would make one zone too many active,
			 * the state no write can reach: a test has to finish or reset another
			 * zone first. */
			z->st.flags[zone] = old;
			rc = ISO_ERR_BUSY;
		} else {
			active_recount(z);
		}
	}
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * cs_io_zoned_finish
 *		FINISH ZONE: move a sequential zone's pointer to its capacity, so it is full.
 *
 * The gap between the old pointer and the capacity reads as zeroes afterwards, or as what the
 * media held under STALE reads; either way the host never wrote it. A zone that is full already is
 * left alone. The finish is journaled like a write, so a power cut that comes before a flush may
 * lose it (the pointer goes back). ISO_ERR_INVAL, counted as a violation, for a conventional
 * zone; ISO_ERR_IO for a READONLY or OFFLINE zone (a condition refusal) or the power cut;
 * ISO_ERR_RANGE past the last zone.
 *
 * NOTE: plan 3b's z10 forbids FINISH on a host-managed SMR drive, because it moves the pointer
 * of a zone that holds stale bytes to the zone's end and the walkers then read them (#397). It is
 * here so the tests that hold the store to that have a drive that allows it.
 */
iso_err cs_io_zoned_finish(cs_io *base, uint64_t zone)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	if (zone >= z->zones)
		return ISO_ERR_RANGE;
	if (base->read_only)
		return ISO_ERR_PERM;

	iso_err rc = ISO_OK;
	pthread_mutex_lock(&z->lock);
	if (z->off) {
		rc = ISO_ERR_IO;
		goto out;
	}
	if (!sequential(z, zone)) {
		violation(z, "a finish of conventional zone %llu", (unsigned long long)zone);
		rc = ISO_ERR_INVAL;
		goto out;
	}
	if (st_cond(&z->st, zone) != CS_ZCOND_NORMAL) {
		z->stats.condition_refused++;
		rc = ISO_ERR_IO;
		goto out;
	}

	uint64_t zs = zone * z->zone_bytes;
	uint64_t wp = z->st.written[zone], cap = zone_cap(z, zone);
	if (wp >= cap)
		goto out;
	uint64_t end = 0;
	if (journaling(z)) {
		zevent e = { .magic = ZEVENT_MAGIC, .kind = EV_SEQ_FINISH, .zone = zone,
			     .off = zs + wp, .len = cap - wp };
		rc = journal_put(z, &e, 0, NULL, &end);
		if (rc != ISO_OK)
			goto out;
	}
	if (z->reads != CS_ZONED_READ_STALE) {
		/* The inner image may hold bytes of a lost write above the pointer; the drive's
		 * finished zone does not. */
		uint8_t *zeros = iso_aligned_alloc(4096, ZCOPY_BYTES);
		memset(zeros, 0, ZCOPY_BYTES);
		for (uint64_t done = 0; rc == ISO_OK && done < cap - wp;) {
			size_t n = (size_t)ISO_MIN(cap - wp - done, (uint64_t)ZCOPY_BYTES);
			rc = inner_patch(z, zs + wp + done, zeros, n);
			done += n;
		}
		iso_aligned_free(zeros);
		if (rc != ISO_OK)
			goto out;
	}
	if (journaling(z))
		journal_commit(z, end);
	else
		z->st.hdr->ev_total++;
	z->st.written[zone] = cap;
	note_write(z, zone, wp, cap);
out:
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * cs_io_zoned_cut
 *		Cut the drive's power now. The next wrap of the same state applies `cut`.
 *
 * From here on every read, write, reset and flush of this wrapper fails with ISO_ERR_IO, and
 * none of them counts as a violation; close it (cs_abandon, cs_io_close) as a dead drive's host
 * would. ISO_ERR_INVAL, with `err` saying why and the drive left running, for a wrapper without a
 * state_path, a second cut, or a NAMED pointer no prefix of the zone's events produces. Safe from
 * before_flush and from any thread.
 */
iso_err cs_io_zoned_cut(cs_io *base, const cs_zoned_cut *cut, char *err, size_t errsize)
{
	ISO_ASSERT(base->ops == &zoned_ops);
	zoned_io *z = (zoned_io *)base;
	iso_err rc;

	pthread_mutex_lock(&z->lock);
	if (!journaling(z)) {
		snprintf(err, errsize, "a cut needs the drive's state on disk: wrap with a state_path");
		rc = ISO_ERR_INVAL;
	} else if (z->off) {
		snprintf(err, errsize, "the power is already cut");
		rc = ISO_ERR_INVAL;
	} else {
		rc = cut_record(&z->st, cut, err, errsize);
		if (rc == ISO_OK)
			z->off = true;
	}
	pthread_mutex_unlock(&z->lock);
	return rc;
}

/*
 * cs_io_zoned_cut_path
 *		Record a power cut in the state a wrapper left at `state_path`.
 *
 * For a process that died with the drive open: it kept everything it wrote, and this decides what
 * the power cut that came with it keeps. No wrapper may have the state open: one that does holds
 * its lock, and the answer is ISO_ERR_BUSY. Errors as cs_io_zoned_cut's, plus ISO_ERR_IO, or
 * ISO_ERR_CORRUPT when the state or its journal cannot be read (a cut over a damaged journal
 * would only be refused at the next open, by then far from the test that made it).
 */
iso_err cs_io_zoned_cut_path(const char *state_path, const cs_zoned_cut *cut, char *err,
			     size_t errsize)
{
	zstate st;
	iso_err rc = state_open(state_path, NULL, &st, err, errsize);
	if (rc != ISO_OK)
		return rc;
	zev *ev = NULL;
	size_t n = 0;
	rc = events_load(&st, &ev, &n);
	free(ev);
	if (rc != ISO_OK)
		snprintf(err, errsize, "%s: the journal does not match the state; remove both to "
			 "start the drive empty", state_path);
	else
		rc = cut_record(&st, cut, err, errsize);
	state_close(&st);
	return rc;
}
