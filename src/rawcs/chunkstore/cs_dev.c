/* SPDX-License-Identifier: AGPL-3.0-only */
/* Device lifecycle and the chunk operations themselves. */
#include "chunkstore/cs_internal.h"
#include "chunkstore/cs_disksig.h"
#include "chunkstore/cs_io_uring.h"
#include "chunkstore/cs_sig.h"
#include "chunkstore/cs_subtab.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#include "common/clock.h"
#include "common/hex.h"
#include "common/log.h"

/* ------------------------------------------------------------------ options */

void cs_format_opts_defaults(cs_format_opts *o)
{
	memset(o, 0, sizeof *o);
	o->segment_bytes = CS_DEFAULT_SEGMENT_BYTES;
}

/*
 * cs_segment_bytes_for_chunk
 *		The smallest segment whose largest chunk is at least `chunk_bytes`.
 *
 * A segment of B blocks keeps one block for its SEGCLOSE record and one for its header, and a
 * record carries a CS_REC_HDR_SIZE header, so its largest chunk is
 * (B - 1 - CS_SEGCLOSE_RESERVE_BLOCKS) * block_size - CS_REC_HDR_SIZE (cs_format computes it
 * the same way). Pure; the answer is a multiple of `block_size`, not a power of two.
 */
uint64_t cs_segment_bytes_for_chunk(uint32_t chunk_bytes, uint32_t block_size)
{
	uint64_t payload_blocks = ISO_DIV_UP((uint64_t)chunk_bytes + CS_REC_HDR_SIZE, block_size);

	return (payload_blocks + 1 + CS_SEGCLOSE_RESERVE_BLOCKS) * block_size;
}

void cs_open_opts_defaults(cs_open_opts *o)
{
	memset(o, 0, sizeof *o);
	o->direct = true;
	o->read_errors_to_fail = 8;
	o->read_error_window_ns = 600ull * 1000000000ull; /* eight in ten minutes is a dying disk */
	o->slow_io_ns = 1000000000ull; /* a second for one chunk is a sick drive, not a busy one */
	o->extent_bytes = CS_DEFAULT_EXTENT_BYTES;
	o->slow_probe_after = 2;       /* one slow operation is a busy queue, not a sector */
	o->slow_probe_reads = 5;
	o->quarantine_retest_ns = 30ULL * 86400 * 1000000000ull; /* a month */
}

/* ------------------------------------------------------------------ probe */

/* Whether a checkpoint root validates in either slot of the device whose superblock is `sb`, read
 * through `io` into `buf` (CS_MAX_BLOCK_SIZE bytes): what an open's cs_ckpt_load would find, read
 * without opening anything for writing. */
static bool probe_rooted(cs_io *io, const cs_superblock *sb, uint64_t size, uint8_t *buf)
{
	cs_geom g;
	if (cs_geom_from_sb(&g, sb, size, NULL, 0) != ISO_OK || g.block_size > CS_MAX_BLOCK_SIZE)
		return false;
	const uint64_t slots[2] = { sb->ckpt_root_a_block, sb->ckpt_root_b_block };
	for (unsigned i = 0; i < 2; i++) {
		if (cs_io_read(io, buf, g.block_size, cs_geom_block_off(&g, slots[i])) != ISO_OK)
			continue;
		cs_ckpt_root r;
		memcpy(&r, buf, sizeof r);
		if (cs_validate_ckpt_root(&r, &g) == ISO_OK)
			return true;
	}
	return false;
}

/*
 * sb_backup_try
 *		Whether block `blk` of a `bs`-byte block size holds a whole superblock that is its own
 *		backup copy, read through `io` into `buf` (CS_MAX_BLOCK_SIZE bytes); the copy in `*out`.
 *
 * A copy is taken only if it passes every check block 0 would, carries the block size it was
 * read at, and names the very block it was read from as its backup (0, written by builds from
 * before the field, means the last block). A stray superblock elsewhere on the disk -- an older
 * format's, at another block size -- names some other block and is not taken.
 */
static bool sb_backup_try(cs_io *io, uint64_t size, uint32_t bs, uint64_t blk, uint8_t *buf,
			  cs_superblock *out)
{
	if (!cs_block_size_ok(bs) || blk == 0 || blk >= size / bs)
		return false;
	if (cs_io_read(io, buf, bs, blk * bs) != ISO_OK)
		return false;
	cs_superblock sb;
	memcpy(&sb, buf, sizeof sb);
	cs_geom g;
	if (cs_geom_from_sb(&g, &sb, size, NULL, 0) != ISO_OK || sb.block_size != bs)
		return false;
	if ((sb.sb_backup_block ? sb.sb_backup_block : g.total_blocks - 1) != blk)
		return false;
	*out = sb;
	return true;
}

/*
 * sb_read
 *		Read a device's superblock into `*out`: block 0's, or the backup copy's when block 0
 *		cannot be read or carries our magic and fails its own checks (#595).
 *
 * Returns ISO_OK with `*out` passing cs_geom_from_sb and `*from_backup` saying which copy it is.
 * On a failure `*out` holds block 0's bytes (zeros if it could not be read), so a caller that
 * only asks whether a disk is ours can still look at its magic, and the error names what each
 * copy failed. A block 0 whose magic is not ours, or that is ours but from a format version or
 * with features this build does not have, is returned as it is: a wiped or foreign disk must not
 * be brought back from a copy at its end, and a backup cannot make an unknown format known.
 *
 * The backup is not found through block 0's fields, which are what failed, though they are tried
 * first when its magic was ours. For each block size a format can choose, the candidate is the
 * last block of the device (a format's total_blocks is always device_size / block_size), or, on
 * a host-managed device, the block before the first segment, which the zone report gives.
 * `buf` is CS_MAX_BLOCK_SIZE bytes, aligned; its contents are undefined on return.
 */
static iso_err sb_read(cs_io *io, uint64_t size, uint8_t *buf, cs_superblock *out,
		       bool *from_backup, char *err, size_t errsize)
{
	char err0[256] = "";
	*from_backup = false;
	memset(out, 0, sizeof *out);

	size_t want = (size_t)ISO_MIN((uint64_t)CS_MAX_BLOCK_SIZE, size);
	iso_err rc = cs_io_read(io, buf, want, 0);
	bool ours = false;
	if (rc == ISO_OK) {
		memcpy(out, buf, sizeof *out);
		ours = cs_magic_eq(out->magic, CS_SB_MAGIC, 8);
		cs_geom g;
		rc = cs_geom_from_sb(&g, out, size, err0, sizeof err0);
		if (rc != ISO_ERR_CORRUPT || !ours) {
			if (rc != ISO_OK && err)
				snprintf(err, errsize, "%s", err0);
			return rc;
		}
	} else {
		snprintf(err0, sizeof err0, "block 0 cannot be read: %s", iso_strerr(rc));
	}

	cs_superblock hint = *out;
	cs_superblock backup;
	bool found = false;
	if (ours) {
		uint64_t hblk = hint.sb_backup_block;
		if (!hblk && cs_block_size_ok(hint.block_size))
			hblk = size / hint.block_size - 1;
		found = sb_backup_try(io, size, hint.block_size, hblk, buf, &backup);
	}
	bool zoned = io->zoned == CS_ZONED_HOST_MANAGED;
	for (uint32_t bs = CS_MIN_BLOCK_SIZE; !found && bs <= CS_MAX_BLOCK_SIZE; bs <<= 1) {
		uint64_t end = zoned ? io->conventional_zones * io->zone_bytes : size;
		found = sb_backup_try(io, size, bs, end / bs - 1, buf, &backup);
	}
	if (!found) {
		if (err)
			snprintf(err, errsize,
				 "%s; the backup copy of the superblock was looked for at the end of "
				 "the %s and no whole copy is there either",
				 err0, zoned ? "conventional zones" : "device");
		return rc == ISO_OK ? ISO_ERR_CORRUPT : rc;
	}
	*out = backup;
	*from_backup = true;
	return ISO_OK;
}

iso_err cs_probe(const char *path, cs_probe_info *out, char *err, size_t errsize)
{
	memset(out, 0, sizeof *out);

	cs_io_probe_info info;
	iso_err rc = cs_io_probe(path, &info, err, errsize);
	if (rc != ISO_OK)
		return rc;

	out->device_size = info.size;
	out->physical_sector = info.physical_sector;
	out->logical_sector = info.logical_sector;
	out->is_block_device = info.is_block_device;
	out->rotational = info.rotational;

	cs_io_sync_opts io_opts;
	cs_io_sync_opts_defaults(&io_opts);
	io_opts.read_only = true;
	/* Reading one block; alignment is not worth the failure modes. A host-managed drive is read
	 * O_DIRECT all the same (cs_io_dev_open), into the aligned buffer below. */
	io_opts.direct = false;

	cs_io *io = cs_io_sync_open(path, &io_opts, err, errsize);
	if (!io)
		return ISO_ERR_IO;

	/* The superblock lives in the first block, but the block size is only known from the
	 * superblock itself -- so read the largest block we support and take the header from the
	 * front of it. */
	uint8_t *buf = iso_aligned_alloc(CS_MAX_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);
	cs_superblock sb;
	bool from_backup = false;
	/* The same read as the open's, backup and all, so what a probe says is what an open finds;
	 * a superblock whose crc holds but whose geometry does not is still "formatted" here, as it
	 * always was, for the open to refuse with its reason. */
	if (sb_read(io, info.size, buf, &sb, &from_backup, NULL, 0) == ISO_OK || cs_sb_valid(&sb)) {
		out->formatted = true;
		out->sb = sb;
		out->sb_from_backup = from_backup;
		out->rooted = probe_rooted(io, &sb, info.size, buf);
	}

	iso_aligned_free(buf);
	cs_io_close(io);
	return ISO_OK;
}

/* ------------------------------------------------------------------ format */

/* Allocate the whole of a file-backed device now (#206, `isod device init --preallocate`), so its
 * writes never meet a full filesystem on one that overwrites in place. Refused, with what it needs
 * and what there is, before a byte is allocated: a filesystem that cannot hold the file would
 * otherwise fill part way and leave the device half-allocated and the filesystem full. */
static iso_err preallocate(cs_io *io, uint64_t size, char *err, size_t errsize)
{
	int fd = cs_io_fd(io);
	uint64_t avail = 0, total = 0, grow = 0;
	if (fd < 0 || cs_io_room(io, &avail, &total, &grow) != ISO_OK) {
		if (err)
			snprintf(err, errsize,
				 "--preallocate is for a device that is a file; this one is not, and "
				 "has nothing to allocate");
		return ISO_ERR_UNSUPPORTED;
	}
	struct stat st;
	if (fstat(fd, &st) != 0) {
		int e = errno;
		if (err)
			snprintf(err, errsize, "fstat: %s", strerror(e));
		return iso_err_from_errno(e);
	}
	uint64_t have = (uint64_t)st.st_blocks * 512u;
	uint64_t need = size > have ? size - have : 0;
	if (need > avail) {
		char n[32], a[32];
		if (err)
			snprintf(err, errsize,
				 "preallocating it needs %s more and the filesystem holding it has %s "
				 "free. Free space there, make the device smaller, or leave out "
				 "--preallocate: a sparse device takes space as it fills, and refuses "
				 "writes as full when its filesystem is",
				 iso_fmt_bytes(n, sizeof n, need), iso_fmt_bytes(a, sizeof a, avail));
		return ISO_ERR_FULL;
	}
	if (fallocate(fd, 0, 0, (off_t)size) != 0) {
		int e = errno;
		if (err && e == EOPNOTSUPP)
			snprintf(err, errsize,
				 "the filesystem holding it cannot preallocate a file (%s); leave out "
				 "--preallocate",
				 strerror(e));
		else if (err)
			snprintf(err, errsize, "preallocating it failed: %s", strerror(e));
		return e == EOPNOTSUPP ? ISO_ERR_UNSUPPORTED : iso_err_from_errno(e);
	}
	return ISO_OK;
}

/*
 * cs_format_first_seg_seq
 *		The incarnation a new format's log starts at (#700).
 *
 * Drawn from the kernel's CSPRNG into [CS_FIRST_SEG_SEQ_FLOOR, CS_FIRST_SEG_SEQ_FLOOR +
 * CS_FIRST_SEG_SEQ_SPAN), and never from the device uuid: a caller may hand format the uuid the
 * device had before, and the new log must still not share an incarnation with the old one.
 * cs_format_io stamps it on segment 0's header and the first root; every segment opened after
 * counts on from it. See the segment header's comment in cs_format.h for why: it is what keeps an
 * earlier format's records, which lie past the blocks a format empties, out of this log.
 */
#ifdef ISO_DEBUG
/* Set by a test that needs a device formatted the way builds before the fix did it, at
 * incarnation 1; relaxed, as nothing is ordered by it. */
static _Atomic bool test_legacy_first_seg_seq;

/*
 * playing_legacy_build
 *		Whether this process formats and writes chunk devices as a build before #700's fix did:
 *		set by cs_test_set_legacy_first_seg_seq, or by ISO_TEST_LEGACY_FIRST_SEG_SEQ in the
 *		environment (debug builds only).
 *
 * The variable is how tier 2 makes such a device (`isod device init` under it) and writes it as
 * that build would (a node started under it), then starts the node without it: the upgrade, which
 * must move the head off incarnation 1 (#701). Says so once at WARN, which the scenario asks for,
 * so that a release daemon, which reads no such variable, fails it rather than passing vacuously.
 */
static bool playing_legacy_build(void)
{
	static _Atomic bool said;

	if (atomic_load_explicit(&test_legacy_first_seg_seq, memory_order_relaxed))
		return true;
	const char *e = getenv("ISO_TEST_LEGACY_FIRST_SEG_SEQ");
	if (!e || !*e || *e == '0')
		return false;
	if (!atomic_exchange_explicit(&said, true, memory_order_relaxed))
		LOG_WARN("ISO_TEST_LEGACY_FIRST_SEG_SEQ is set: this process formats chunk devices at "
			 "incarnation 1 and moves no log's head off it, as builds before #700's fix "
			 "did (a test seam)");
	return true;
}
#endif

uint64_t cs_format_first_seg_seq(void)
{
#ifdef ISO_DEBUG
	if (playing_legacy_build())
		return 1;
#endif
	uint64_t r = 0;
	iso_random_bytes(&r, sizeof r);
	return CS_FIRST_SEG_SEQ_FLOOR + (r & (CS_FIRST_SEG_SEQ_SPAN - 1));
}

/*
 * cs_test_set_legacy_first_seg_seq
 *		Make every format in this process start its log at incarnation 1, as every format did
 *		before #700 was fixed (debug builds only; a no-op in others).
 *
 * NOTE: a seam for tests, which need a device of a build before the fix -- one whose log a later
 * format's can share incarnations with -- and nothing else calls it. It also moves the draw
 * cs_rebuild and a writable open start from to 1, and keeps an open from moving the head off
 * incarnation 1 (cs_leave_legacy_incarnations): the process writes devices as those builds did.
 */
void cs_test_set_legacy_first_seg_seq(bool on)
{
#ifdef ISO_DEBUG
	atomic_store_explicit(&test_legacy_first_seg_seq, on, memory_order_relaxed);
#else
	(void)on;
#endif
}

/*
 * cs_zoned_geometry_check
 *		Refuse a host-managed device whose zones this build cannot use (plan 3b-4-z4, R7).
 *
 * A segment is a whole zone and its records run to the zone's end, so a sequential zone whose
 * writable capacity is below its size (a ZNS drive, or null_blk's zone_capacity) would have its
 * last records refused at the capacity. A drive with an active-zone limit refuses a write that
 * would make one zone too many active, and the store leaves every zone it stops writing part
 * full, so it would need a FINISH of each, which the store does not issue (plan 3b-4-z10); ZNS is
 * out of scope (plan 3b-6). Both are refused with ISO_ERR_UNSUPPORTED and the words in `err`, at
 * the format before anything is written and at every open, so a drive formatted by an older build
 * stops at its next start instead of at a write deep in a zone (cs_open_io asks only of a writable
 * open: a read-only one writes nothing). A device that is not host-managed, and a capacity of 0
 * (not known), pass. A runt last zone is not looked at: the format counts only whole zones, so it
 * is never a segment.
 */
iso_err cs_zoned_geometry_check(const cs_io *io, char *err, size_t errsize)
{
	if (io->zoned != CS_ZONED_HOST_MANAGED)
		return ISO_OK;
	if (io->zone_capacity && io->zone_capacity != io->zone_bytes) {
		if (err)
			snprintf(err, errsize,
				 "this host-managed device's zones can be written for %llu of their "
				 "%llu bytes (its zone capacity is below its zone size). A segment "
				 "here is a whole zone, so such a drive is not supported: use a drive "
				 "whose zone capacity is its zone size.",
				 (unsigned long long)io->zone_capacity,
				 (unsigned long long)io->zone_bytes);
		return ISO_ERR_UNSUPPORTED;
	}
	if (io->max_active_zones) {
		if (err)
			snprintf(err, errsize,
				 "this host-managed device allows only %u active zones "
				 "(queue/max_active_zones). The store leaves every zone it stops writing "
				 "part full, active on such a drive, so a write would fail once the limit "
				 "is reached: use a drive that reports max_active_zones 0.",
				 io->max_active_zones);
		return ISO_ERR_UNSUPPORTED;
	}
	return ISO_OK;
}

/*
 * cs_leave_legacy_incarnations
 *		Move the head of a log a format before #700's fix began at incarnation 1 into a
 *		fresh segment at a drawn incarnation, so nothing this build writes shares an
 *		incarnation with what an earlier format left on the device (#701).
 *
 * Called by cs_open once replay has found the log's end and the open's epoch is durable, before
 * the device is published to any caller and before any of its threads starts, so nothing else
 * can reach `dev` and no lock is taken (cs_open_io takes none until it returns); on a writable
 * open that replayed; a no-op on a
 * device whose head is at or above CS_FIRST_SEG_SEQ_FLOOR, which is every device this build
 * formatted and every one this function has already moved. cs_open has raised `next_seg_seq` to a
 * draw before, so the roll opens the successor there and every segment after counts on from it.
 *
 * Why the head must move and raising `next_seg_seq` is not enough: the head keeps taking records
 * at its own incarnation, and past its end lie the earlier format's records of that same
 * incarnation, so a log of the earlier one's shape reaches its next record and replay takes it.
 * The SEGCLOSE the roll leaves ends the old head where this log's records end, and replay follows
 * the incarnation it names, so the residue behind the close is never walked again (and the full
 * scan stops at a close too, cs_rebuild). What lay past the end before this open -- the one
 * record replay may already have taken this time if it matched -- nothing can tell apart.
 *
 * What a power cut at each step leaves (nothing here is durable until the flush at the end, and
 * the drive may keep any subset of the two writes):
 *	- neither landed: the head is where it was; the next open moves it again, at a new draw.
 *	- the successor's header alone: an orphan header in a segment the root and the chain call
 *	  free; no record was synced under it, and the next open of that segment writes over it.
 *	- the close alone: replay ends the log at the close (the successor's incarnation is spent,
 *	  cs_replay), so the head is the old one again and the next open moves it again.
 *	- both: replay follows the close into the new head, and the next open does nothing.
 * The records of this log are untouched in every case: the close goes after the last of them.
 *
 * Costs the rest of the old head's segment until the collector takes it, once per device. On a
 * device with no segment to spare (ISO_ERR_FULL, the collector's reserve) the head stays where it
 * is, said in a warning, until it fills and rolls into a segment at the drawn incarnation; any
 * other failure has fail-stopped the device and is said by cs_fail.
 *
 * NOTE: a legacy device that opens by a full scan (both roots lost, cs_rebuild) gets no roll:
 * the rebuild leaves no head (head_seg is UINT64_MAX until the first write opens one at the
 * lifted `next_seg_seq`), so the first test below returns. Its old head segment is then never
 * closed, and a later full scan walks past this log's end into that segment's same-incarnation
 * residue again. That is no new harm -- the first scan indexed it already -- and the case is in
 * plan 17i-6b-vii's Open paragraph. XXX: the head's type test is defensive and no test opens a
 * legacy device whose head is anything but a DATA segment; a checkpoint or index segment must
 * not be rolled as if it were one.
 */
static void cs_leave_legacy_incarnations(cs_device *dev)
{
	if (!cs_geom_seg_ok(&dev->geom, dev->head_seg) ||
	    dev->segtab.seg[dev->head_seg].seg_type != CS_SEG_DATA ||
	    dev->head_seg_seq >= CS_FIRST_SEG_SEQ_FLOOR)
		return;
#ifdef ISO_DEBUG
	/* A process playing a build before the fix (cs_test_set_legacy_first_seg_seq) writes the
	 * device as that build did. */
	if (playing_legacy_build())
		return;
#endif

	char uuid[ISO_UUID_STR_LEN];
	iso_uuid_format(uuid, &dev->geom.dev_uuid);
	uint64_t old_seg = dev->head_seg, old_seq = dev->head_seg_seq;
	iso_err rc = cs_roll_segment(dev, 1);
	if (rc == ISO_OK)
		rc = cs_io_flush(dev->io);
	if (rc != ISO_OK) {
		if (rc == ISO_ERR_FULL && !dev->failed)
			LOG_WARN("chunkstore %s: this device was formatted before a format started its "
				 "log at an incarnation of its own (#701), and no segment is free "
				 "to move its log's head into, so the head keeps incarnation %llu until it "
				 "fills; until then a record an earlier format left past its end can be "
				 "taken as this device's. Free space on the device (delete data or let the "
				 "collector run) and restart its node, or drain it and format it again",
				 uuid, (unsigned long long)old_seq);
		else if (!dev->failed)
			cs_fail(dev, rc, "flushing the move of the log's head off an earlier format's "
					 "incarnations");
		return;
	}
	dev->legacy_head_rolls++;
	LOG_INFO("chunkstore %s: this device was formatted before a format started its log at an "
		 "incarnation of its own (#701); its log's head moved from segment %llu "
		 "(incarnation %llu) to segment %llu (incarnation %llu), so nothing written from now on "
		 "shares an incarnation with what an earlier format left on it",
		 uuid, (unsigned long long)old_seg, (unsigned long long)old_seq,
		 (unsigned long long)dev->head_seg, (unsigned long long)dev->head_seg_seq);
}

/* Format a device that is already open.
 *
 * Split out of cs_format so that a wrapper -- the zoned simulator, fault injection -- can be
 * formatted through. `io` is borrowed; the caller closes it.
 *
 * Refuses, with ISO_ERR_EXISTS and the refusal in `err`, a device holding a metadata vdev or
 * anything foreign (a file system, LVM, ZFS, RAID, LUKS, swap, a partition table), a chunk
 * device whose block 0 does not check out while another copy of it is found, or one the scan
 * could not read where a signature may sit, unless `opts->force`; a chunk device whose block 0
 * checks out is cs_format's to refuse. Before the first write it
 * zeroes every other signature the scan found, as mkfs does, so nothing takes the disk for what
 * it was.
 * With `opts->check_only` it makes every refusal and returns before writing anything.
 */
/*
 * format_skips_zone
 *		A format's reset of segment `seg`, at byte `off`, failed: may the format go on without it?
 *
 * Yes when the drive calls the zone READONLY or OFFLINE, and it is not the first segment: such a
 * zone refuses a reset for good, and one lost zone in 74k must not cost the whole drive its way back
 * into service. Nothing has to be written there: the first open reads the condition and retires
 * the zone (cs_zones_bad_open). The log starts in the first segment, so that one is refused, and
 * the reason goes into `why` (`whysize` bytes, the caller's): the format's error says it, where it
 * would otherwise say only that a write failed. False for anything else, and the format fails as
 * it always did.
 */
static bool format_skips_zone(cs_io *io, uint64_t seg, uint64_t off, char *why, size_t whysize)
{
	uint64_t zone = off / io->zone_bytes;
	cs_io_zone z;
	size_t got = 0;
	if (cs_io_report_zones(io, zone, &z, 1, &got) != ISO_OK || got != 1 ||
	    (z.cond != CS_ZONE_COND_READONLY && z.cond != CS_ZONE_COND_OFFLINE))
		return false;
	const char *cond = z.cond == CS_ZONE_COND_OFFLINE ? "OFFLINE" : "READONLY";
	if (seg == 0) {
		snprintf(why, whysize,
			 "the drive calls zone %llu %s, and the log has to start in that zone, the "
			 "first segment's: this drive cannot be formatted. Replace it",
			 (unsigned long long)zone, cond);
		return false;
	}
	LOG_WARN("the drive calls zone %llu %s: formatting around it, and the device will not use it",
		 (unsigned long long)zone, cond);
	return true;
}

iso_err cs_format_io(cs_io *io, const cs_format_opts *opts, char *err, size_t errsize)
{
	cs_format_opts defaults;
	if (!opts) {
		cs_format_opts_defaults(&defaults);
		opts = &defaults;
	}

#define BAIL(rc, ...)                                        \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		return (rc);                                 \
	} while (0)

	uint32_t block_size = opts->block_size ? opts->block_size : io->block_size;
	if (!cs_block_size_ok(block_size))
		BAIL(ISO_ERR_INVAL, "block size %u is not a power of two between %u and %u",
		     block_size, CS_MIN_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);

	/* What the device holds already (#408, #409, plan 28h). Each init used to look only for
	 * its own kind, so a metadata vdev or a mounted file system was erased without a word. */
	cs_disksig_list found;
	iso_err src = cs_disksig_scan(io, &found);
	if (src != ISO_OK)
		BAIL(src, "reading what the device already holds: %s", iso_strerr(src));
	src = cs_disksig_refusal(&found, CS_DISKSIG_CHUNK, opts->force, opts->path, err, errsize);
	if (src != ISO_OK)
		return src;

	uint64_t device_size = cs_io_size(io);
	uint64_t total_blocks = device_size / block_size;

	/* Before anything else is decided (#422): a block the index cannot name would be indexed
	 * modulo 2^32 and read as another record, and every chunk written past 16 TiB at 4 KiB would
	 * be lost. The zoned and the segment checks below would only give a drive this large a
	 * message about something else. With 64-bit block numbers (plan #422-b) the line is 2^40
	 * blocks, 4 PiB at 4 KiB. */
	bool index64 = opts->index64 ||
		       (opts->index64_past_index && total_blocks > CS_MAX_TOTAL_BLOCKS);
	const char *hint = opts->past_index_hint ? opts->past_index_hint : "";
	const char *hint_sep = *hint ? " " : "";
	if (index64 && total_blocks > CS_MAX_TOTAL_BLOCKS_INDEX64)
		BAIL(ISO_ERR_TOOBIG,
		     "the device is %llu bytes (%.2f TiB), which at a %u-byte block is %llu blocks; "
		     "a chunk's address holds at most %llu (%.0f TiB at this block). Format it with "
		     "a larger block (`isod device init --block-size %u`), or use a partition of it.",
		     (unsigned long long)device_size, (double)device_size / (double)(1ULL << 40),
		     block_size, (unsigned long long)total_blocks,
		     (unsigned long long)CS_MAX_TOTAL_BLOCKS_INDEX64,
		     (double)CS_MAX_TOTAL_BLOCKS_INDEX64 * block_size / (double)(1ULL << 40),
		     block_size * 2 <= CS_MAX_BLOCK_SIZE ? block_size * 2 : CS_MAX_BLOCK_SIZE);
	if (!index64 && total_blocks > CS_MAX_TOTAL_BLOCKS && !opts->past_index_for_tests) {
		uint32_t fits = cs_block_size_reaching(device_size, block_size);
		if (fits == 0)
			BAIL(ISO_ERR_TOOBIG,
			     "the device is %llu bytes (%.2f TiB), more than this build can address at "
			     "any block size: a chunk's address is %llu blocks of at most %u bytes "
			     "(%.0f TiB). Use a smaller device, or a partition of this one.%s%s",
			     (unsigned long long)device_size, (double)device_size / (double)(1ULL << 40),
			     (unsigned long long)CS_MAX_TOTAL_BLOCKS, CS_MAX_BLOCK_SIZE,
			     (double)CS_MAX_TOTAL_BLOCKS * CS_MAX_BLOCK_SIZE / (double)(1ULL << 40),
			     hint_sep, hint);
		BAIL(ISO_ERR_TOOBIG,
		     "the device is %llu bytes (%.2f TiB), which at a %u-byte block is %llu blocks; a "
		     "chunk's address holds at most %llu (%.2f TiB at this block), so every chunk "
		     "written past that point would be lost. Format it with a larger block: `isod "
		     "device init --block-size %u` (or larger).%s%s",
		     (unsigned long long)device_size, (double)device_size / (double)(1ULL << 40),
		     block_size, (unsigned long long)total_blocks,
		     (unsigned long long)CS_MAX_TOTAL_BLOCKS,
		     (double)CS_MAX_TOTAL_BLOCKS * block_size / (double)(1ULL << 40), fits, hint_sep,
		     hint);
	}

	/* A host-managed device dictates the geometry rather than accepting one: a segment is a
	 * zone, and the reserved area -- which is rewritten in place on every checkpoint -- can
	 * only live in a conventional zone (plan section 3a). A host-aware device still accepts
	 * random writes, so it is formatted like a conventional one. */
	bool zoned = io->zoned == CS_ZONED_HOST_MANAGED;
	uint64_t first_seg;
	uint64_t segment_blocks;
	uint64_t reserved_blocks = cs_first_segment_block(block_size);

	if (zoned) {
		if (io->zone_bytes == 0)
			BAIL(ISO_ERR_UNSUPPORTED,
			     "%s reports host-managed zones but no zone size", "the device");
		if (io->zone_bytes % block_size != 0)
			BAIL(ISO_ERR_UNSUPPORTED,
			     "zone size %llu is not a multiple of the %u-byte block",
			     (unsigned long long)io->zone_bytes, block_size);

		uint64_t conv_bytes = io->conventional_zones * io->zone_bytes;
		if (conv_bytes < reserved_blocks * block_size)
			BAIL(ISO_ERR_UNSUPPORTED,
			     "this host-managed device has %llu conventional zones (%llu bytes), "
			     "and the reserved area needs %llu. The superblock and the two "
			     "alternating checkpoint roots are rewritten in place, which a "
			     "sequential zone forbids, so a drive without conventional zones "
			     "cannot hold this metadata: use it behind a device of the `metadata` "
			     "class instead.",
			     (unsigned long long)io->conventional_zones,
			     (unsigned long long)conv_bytes,
			     (unsigned long long)(reserved_blocks * block_size));

		iso_err grc = cs_zoned_geometry_check(io, err, errsize);
		if (grc != ISO_OK)
			return grc;

		first_seg = conv_bytes / block_size;
		segment_blocks = io->zone_bytes / block_size;
	} else {
		uint64_t segment_bytes = opts->segment_bytes ? opts->segment_bytes
							     : CS_DEFAULT_SEGMENT_BYTES;
		segment_blocks = ISO_MAX(segment_bytes / block_size, 2ULL);
		first_seg = reserved_blocks;
	}

	if (total_blocks <= first_seg)
		BAIL(ISO_ERR_TOOBIG,
		     "the device is %llu bytes, too small to hold even the %llu-byte reserved area "
		     "at a %u-byte block.",
		     (unsigned long long)device_size,
		     (unsigned long long)(first_seg * block_size), block_size);

	uint64_t segment_count = (total_blocks - first_seg) / segment_blocks;
	if (segment_count < CS_MIN_SEGMENTS && !zoned) {
		/* Rather than refuse a small device outright, shrink the segments to fit: the test
		 * tiers use 512 MiB files, and a 256 MiB segment would leave one usable segment.
		 * Not available on a zoned device, where the drive decides the segment size. */
		segment_blocks = ISO_MAX((total_blocks - first_seg) / CS_MIN_SEGMENTS, 2ULL);
		segment_count = (total_blocks - first_seg) / segment_blocks;
	}
	/* The segment table counts a segment's blocks in 32 bits (CS_MAX_SEGMENT_BLOCKS). */
	if (segment_blocks > CS_MAX_SEGMENT_BLOCKS)
		BAIL(ISO_ERR_INVAL,
		     "a %s of %llu bytes is %llu blocks of %u bytes, more than the %llu a segment can "
		     "count: %s",
		     zoned ? "zone" : "segment", (unsigned long long)(segment_blocks * block_size),
		     (unsigned long long)segment_blocks, block_size,
		     (unsigned long long)CS_MAX_SEGMENT_BLOCKS,
		     zoned ? "format it with a larger block size"
			   : "format it with a smaller segment_bytes, or a larger block size");
	if (segment_count < CS_MIN_SEGMENTS)
		BAIL(ISO_ERR_TOOBIG,
		     "the device is %llu bytes, which holds only %llu segments; at least %d are "
		     "needed. Use a device of at least %llu bytes.",
		     (unsigned long long)device_size, (unsigned long long)segment_count,
		     CS_MIN_SEGMENTS,
		     (unsigned long long)((first_seg + (uint64_t)CS_MIN_SEGMENTS * segment_blocks) *
					  block_size));

	/* Its fullest index -- a chunk in every block -- must checkpoint (P1-01), or every open of the
	 * full device would replay or scan for hours. Its payload spans the segments it needs; the
	 * list naming them has to fit in the first, which only a device of very many very small
	 * segments outgrows. */
	{
		uint64_t worst = segment_count * sizeof(cs_segtab_entry) +
				 segment_count * (segment_blocks - 1) *
					 (index64 ? sizeof(cs_index_entry64)
							: sizeof(cs_index_entry)) +
				 (uint64_t)CS_MAX_QUARANTINE * sizeof(cs_quarantine_entry) +
				 /* the defect map (plan 28x): a head and its fullest table, 196,736 bytes */
				 sizeof(cs_defect_head) + (uint64_t)CS_MAX_DEFECTS * sizeof(cs_defect_entry);
		uint64_t list_blocks;
		uint64_t need = cs_ckpt_segs_for(ISO_DIV_UP(worst, block_size), segment_blocks - 1,
						 block_size, &list_blocks);
		uint64_t cap = cs_ckpt_max_segs(segment_blocks - 1, block_size);
		if (need > cap)
			BAIL(ISO_ERR_INVAL,
			     "%llu segments of %llu bytes: a full device's checkpoint would need %llu "
			     "of them, more than the %llu one can list, so a full device could not "
			     "checkpoint and every open would replay or scan it for hours. Format it "
			     "with larger segments (`isod device init --segment-bytes`).",
			     (unsigned long long)segment_count,
			     (unsigned long long)(segment_blocks * block_size),
			     (unsigned long long)need, (unsigned long long)cap);
	}

	uint32_t max_chunk = opts->max_chunk_bytes;
	uint64_t seg_capacity =
		cs_payload_capacity(segment_blocks - 1 - CS_SEGCLOSE_RESERVE_BLOCKS, block_size);
	if (max_chunk == 0)
		max_chunk = (uint32_t)ISO_MIN(seg_capacity, (uint64_t)16 * ISO_MIB);
	if (max_chunk > seg_capacity)
		BAIL(ISO_ERR_INVAL,
		     "max_chunk_bytes %u does not fit in a segment (%llu bytes of payload)",
		     max_chunk, (unsigned long long)seg_capacity);
	/* The floor is checked on the layout as it has come out, after a small device has had its
	 * segments shrunk to fit and a zoned one has taken the drive's zone: the operator's
	 * --segment-bytes is not what decides, and refusing on it would pass a 64 MiB file whose
	 * segments were quietly cut to 16 KiB. */
	if (opts->min_chunk_bytes && max_chunk < opts->min_chunk_bytes) {
		unsigned long long want =
			cs_segment_bytes_for_chunk(opts->min_chunk_bytes, block_size);
		char fix[256];
		if (zoned)
			snprintf(fix, sizeof fix, "Use a device whose zones are at least %llu bytes",
				 want);
		else if (first_seg * block_size + (uint64_t)CS_MIN_SEGMENTS * want > device_size)
			/* A smaller segment would only be cut again to fit, and refused again with
			 * the same advice, so the fix is a bigger device, not the option. */
			snprintf(fix, sizeof fix,
				 "This device is too small for segments that big: use a device of at "
				 "least %llu bytes (the reserved area and %d segments of %llu bytes)",
				 (unsigned long long)(first_seg * block_size +
						      (uint64_t)CS_MIN_SEGMENTS * want),
				 CS_MIN_SEGMENTS, want);
		else
			snprintf(fix, sizeof fix,
				 "Format with --segment-bytes %llu or more (the device must hold at "
				 "least %d such segments)",
				 want, CS_MIN_SEGMENTS);
		BAIL(ISO_ERR_INVAL,
		     "%s of %llu bytes at a %u-byte block give a largest chunk of %u bytes, but a "
		     "pool's shard can be %u bytes, and a write bigger than the largest chunk is "
		     "refused (a client sees 503 SlowDown). %s, or pass --allow-small-chunks and "
		     "give every pool a segment_size over k that fits.",
		     zoned ? "a zone" : "a segment",
		     (unsigned long long)(segment_blocks * block_size), block_size, max_chunk,
		     opts->min_chunk_bytes, fix);
	}

	/* The backup superblock normally goes in the last block of the device, as far from block 0
	 * as it can get. On a host-managed device that block is in a sequential zone and cannot be
	 * written out of order, so it goes at the end of the conventional area instead -- still as
	 * far from block 0 as the rules allow. Its location is recorded, so a reader never has to
	 * guess. */
	uint64_t backup_block = zoned ? first_seg - 1 : total_blocks - 1;

	cs_superblock sb;
	memset(&sb, 0, sizeof sb);
	cs_magic_set(sb.magic, CS_SB_MAGIC, 8);
	sb.format_version = CS_FORMAT_VERSION;
	sb.block_size = block_size;
	sb.dev_uuid = opts->dev_uuid;
	if (iso_uuid_is_nil(&sb.dev_uuid))
		iso_uuid_generate(&sb.dev_uuid);
	sb.cluster_uuid = opts->cluster_uuid;
	sb.node_uuid = opts->node_uuid;
	sb.created_ns = iso_realtime_ns();
	sb.device_size = device_size;
	sb.total_blocks = total_blocks;
	sb.segment_blocks = segment_blocks;
	sb.first_segment_block = first_seg;
	sb.segment_count = segment_count;
	sb.ckpt_root_a_block = CS_CKPT_ROOT_A_BLOCK;
	sb.ckpt_root_b_block = CS_CKPT_ROOT_B_BLOCK;
	sb.sb_backup_block = backup_block;
	sb.zoned_model = (uint8_t)io->zoned;
	sb.max_chunk_bytes = max_chunk;
	/* Records carry the epoch of the open that wrote them (17i-6b-iii): from the start, on every
	 * device formatted from now on. */
	sb.feature_incompat |= CS_FEAT_INCOMPAT_EPOCH;
	if (index64)
		sb.feature_incompat |= CS_FEAT_INCOMPAT_INDEX64;
	if (opts->label)
		iso_strlcpy((char *)sb.label, opts->label, sizeof sb.label);
	if (opts->preallocate && !opts->check_only) {
		iso_err prc = preallocate(io, device_size, err, errsize);
		if (prc != ISO_OK)
			return prc;
		sb.feature_compat |= CS_FEAT_COMPAT_PREALLOCATED;
	}
	cs_sb_seal(&sb);

	/* Validate what we just built before writing it: if the geometry is wrong, the device
	 * would fail to open afterwards and the reason would be far less obvious. */
	cs_geom g;
	iso_err rc = cs_geom_from_sb(&g, &sb, device_size, err, errsize);
	if (rc != ISO_OK)
		return rc;
	if (opts->check_only)
		return ISO_OK;

	/* Zero what the scan found -- the other kind's label, a file system's magic, a partition
	 * table and its backup -- before writing ours, so blkid, a udev rule or an auto-mounter
	 * never takes the disk for what it held. A crash between this and the superblock leaves a
	 * blank disk, which the operator asked to erase. A chunk device already here is left to the
	 * writes below, which replace its superblock as they always have: zeroing it first would
	 * open a window in which a torn reformat leaves neither. NOTE: not on a host-managed
	 * device, whose sequential zones cannot be rewritten in place; the zone resets below empty
	 * those, and a signature in the conventional zones outside our blocks stays (an earlier
	 * format's backup superblock there is zeroed below, #631). */
	if (!zoned && found.n) {
		rc = cs_disksig_wipe(io, &found, CS_DISKSIG_CHUNK);
		if (rc != ISO_OK)
			BAIL(rc, "erasing what the device held: %s", iso_strerr(rc));
	}

	uint8_t *blk = iso_aligned_alloc(block_size, block_size);

	/*
	 * Block 0 goes zero first, flushed, and gets the new superblock last (#595). The open
	 * falls back to the backup copy when block 0 carries our magic but fails its crc, so a cut
	 * part way through a format over an older one must never leave a torn block 0 beside the
	 * OLD incarnation's backup: that would open the old identity over a half-erased disk. With
	 * this order a cut before the last write leaves a block 0 whose magic is not ours, which is
	 * refused as before, and a torn last write sits beside the new backup, already flushed.
	 */
	memset(blk, 0, block_size);
	rc = cs_io_write(io, blk, block_size, 0);
	if (rc == ISO_OK)
		rc = cs_io_flush(io);

	/*
	 * On a host-managed device, zero every place the open looks for a backup superblock: the
	 * last block of the conventional zones at each block size a format can choose (sb_read).
	 * An earlier format at another block size left its whole copy at one of them, which no zone
	 * reset reaches and which cs_sig_wipe and cs_disksig, looking only at the device's end, do
	 * not see; with block 0 and the new copy both failing, the open took that copy and wrote
	 * the earlier format's identity back to block 0 (#631). The first CS_MIN_BLOCK_SIZE bytes
	 * hold the whole superblock; a full block_size written at a smaller block size's place
	 * would run into the first sequential zone. Nothing is live yet, the roots and the backup
	 * written below overwrite whatever these share with them, and the flush before block 0 puts
	 * these on the platter first. A conventional device needs none of this: cs_format's
	 * cs_sig_wipe has zeroed every block size's place at the device's end.
	 */
	if (zoned) {
		uint64_t conv_end = first_seg * block_size;
		for (uint32_t bs = CS_MIN_BLOCK_SIZE; rc == ISO_OK && bs <= CS_MAX_BLOCK_SIZE;
		     bs <<= 1) {
			/* At one block size's place or none, the candidate is block 0, zeroed above. */
			if (conv_end / bs >= 2)
				rc = cs_io_write(io, blk, CS_MIN_BLOCK_SIZE, (conv_end / bs - 1) * bs);
		}
	}

	/* Zero both checkpoint roots, so a freshly formatted device is unambiguously fresh rather
	 * than carrying whatever the previous owner left in those blocks. */
	if (rc == ISO_OK) {
		rc = cs_io_write(io, blk, block_size, (uint64_t)CS_CKPT_ROOT_A_BLOCK * block_size);
		if (rc == ISO_OK)
			rc = cs_io_write(io, blk, block_size,
					 (uint64_t)CS_CKPT_ROOT_B_BLOCK * block_size);
	}

	/* Empty every segment.
	 *
	 * On a conventional device that means zeroing the header block and the block after it,
	 * where the segment's first record would sit. Neither is what keeps the previous format's
	 * records out -- they lie past these two blocks, every one valid -- the new log's first
	 * incarnation is (`first_seq` below, #700); zeroing them still makes a segment of
	 * the previous format unopenable as one of this, and keeps the first open's walk from
	 * meeting a full record at the head.
	 *
	 * On a host-managed device it is a zone reset instead, which is both the only legal way to
	 * make the zone writable and a stronger guarantee -- the zone is erased and its write
	 * pointer rewound, so there is nothing left to walk into (plan section 3a). */
	char why[256] = ""; /* a refusal format_skips_zone gives, said in place of rc's text */
	if (rc == ISO_OK) {
		memset(blk, 0, block_size);
		for (uint64_t seg = 0; seg < segment_count && rc == ISO_OK; seg++) {
			uint64_t first = cs_geom_seg_first_block(&g, seg);

			if (zoned) {
				rc = cs_zone_reset_format(io, &g, seg);
				if (rc != ISO_OK &&
				    format_skips_zone(io, seg, first * block_size, why, sizeof why))
					rc = ISO_OK;
				continue;
			}

			rc = cs_io_write(io, blk, block_size, cs_geom_block_off(&g, first));
			if (rc == ISO_OK)
				rc = cs_io_write(io, blk, block_size,
						 cs_geom_block_off(&g, first + 1));
		}
	}

	/* Open the first segment and write an initial checkpoint root.
	 *
	 * Without this a freshly formatted device has no checkpoint at all, and the first open
	 * falls back to cs_rebuild -- a full scan, which can bring back a deleted chunk whose
	 * tombstone has been collected. Leaving a valid root here means the ordinary path is always
	 * replay, and the scan is reserved for the cases it exists for: both roots genuinely
	 * unreadable, or a device the collector took off replay (#214). */
	const uint64_t first_seq = cs_format_first_seg_seq();
	if (rc == ISO_OK) {
		cs_seg_header seg;
		memset(&seg, 0, sizeof seg);
		cs_magic_set(seg.magic, CS_SEG_MAGIC, 8);
		seg.hdr_version = CS_FORMAT_VERSION;
		seg.seg_type = CS_SEG_DATA;
		seg.seg_no = 0;
		seg.seg_seq = first_seq;
		seg.first_wseq = 0;
		seg.opened_ns = sb.created_ns;
		seg.dev_uuid = sb.dev_uuid;
		cs_seg_hdr_seal(&seg);

		memset(blk, 0, block_size);
		memcpy(blk, &seg, sizeof seg);
		rc = cs_io_write(io, blk, block_size,
				 cs_geom_block_off(&g, cs_geom_seg_first_block(&g, 0)));
	}

	if (rc == ISO_OK) {
		cs_ckpt_root root;
		memset(&root, 0, sizeof root);
		cs_magic_set(root.magic, CS_CKPT_MAGIC, 8);
		root.hdr_version = CS_FORMAT_VERSION;
		root.block_size = block_size;
		root.ckpt_seq = 1;
		root.created_ns = sb.created_ns;
		root.wseq_next = 0;
		root.head_seg_no = 0;
		root.head_seg_seq = first_seq;
		root.head_next_block = cs_geom_seg_first_block(&g, 0) + 1;
		root.next_seg_seq = first_seq + 1;
		root.dev_uuid = sb.dev_uuid;
		cs_ckpt_root_seal(&root);

		memset(blk, 0, block_size);
		memcpy(blk, &root, sizeof root);
		rc = cs_io_write(io, blk, block_size,
				 (uint64_t)sb.ckpt_root_a_block * block_size);
	}

	/* The backup, with everything above, is on the platter before block 0 is written. */
	if (rc == ISO_OK) {
		memset(blk, 0, block_size);
		memcpy(blk, &sb, sizeof sb);
		rc = cs_io_write(io, blk, block_size, backup_block * block_size);
	}
	if (rc == ISO_OK)
		rc = cs_io_flush(io);
	if (rc == ISO_OK)
		rc = cs_io_write(io, blk, block_size, 0);
	if (rc == ISO_OK)
		rc = cs_io_flush(io);

	iso_aligned_free(blk);

	if (rc != ISO_OK && why[0])
		BAIL(rc, "%s", why);
	if (rc != ISO_OK)
		BAIL(rc, "writing the new format failed: %s", iso_strerr(rc));

	char uuid[ISO_UUID_STR_LEN];
	LOG_INFO("formatted device %s: %llu %s of %llu blocks, %u-byte blocks, max chunk %u bytes%s",
		 iso_uuid_format(uuid, &sb.dev_uuid), (unsigned long long)segment_count,
		 zoned ? "zones" : "segments", (unsigned long long)segment_blocks, block_size,
		 max_chunk, zoned ? " (host-managed)" : "");

#undef BAIL
	return ISO_OK;
}

/*
 * format_guard
 *	  Whether `io` may be formatted, as far as this cluster's map and the device's own
 *	  superblock say: ISO_OK, or the refusal with its reason in `err`.
 *
 *	  What the device holds that is not ours (a file system, a partition table, the other
 *	  kind of device) is cs_format_io's to refuse, through the one scanner (cs_disksig); this
 *	  asks only what that scanner cannot, and only about a superblock of ours:
 *	  - a device whose block 0 is a valid superblock is refused without opts->force, and under
 *	    it a device of this cluster is put to opts->ask, because only the map knows whether
 *	    shards are still on it (plan 28h, 4086, P1-26);
 *	  - a device whose block 0 is damaged or written over is still one of ours when a backup
 *	    superblock says so (cs_sig_superblocks), and under --force each backup of this cluster is
 *	    put to opts->ask as well.  Without --force the scanner's refusal is the answer.
 *
 *	  Nothing is written.  A device that cannot be read is refused: one cannot show it holds
 *	  nothing.
 */
static iso_err format_guard(cs_io *io, const char *path, const cs_format_opts *opts, char *err,
			    size_t errsize)
{
#define BAIL(rc, ...)                                        \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		return (rc);                                 \
	} while (0)

	uint8_t *buf = iso_aligned_alloc(CS_MAX_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);
	size_t want = (size_t)ISO_MIN((uint64_t)CS_MAX_BLOCK_SIZE, cs_io_size(io));
	cs_superblock sb;
	iso_err rc = cs_io_read(io, buf, want, 0);
	memcpy(&sb, buf, sizeof sb);
	iso_aligned_free(buf);
	if (rc != ISO_OK)
		BAIL(rc, "%s cannot be read to see what it holds (%s); nothing was written", path,
		     iso_strerr(rc));

	if (cs_sb_valid(&sb)) {
		/* Getting this wrong destroys every chunk on it, so the message names what is there
		 * and what to do (plan section 0a). */
		if (!opts->force) {
			char dev[ISO_UUID_STR_LEN], clus[ISO_UUID_STR_LEN];
			BAIL(ISO_ERR_EXISTS,
			     "%s already holds an IntelliStream device (device %s, cluster %s). "
			     "Nothing imports a device with what it holds: put it back in a node of "
			     "cluster %s to keep its data, or run `isod device init --force %s` to "
			     "erase it and everything on it for this node.",
			     path, iso_uuid_format(dev, &sb.dev_uuid),
			     iso_uuid_format(clus, &sb.cluster_uuid), clus, path);
		}
		/* One of this cluster's own: only the map knows whether shards are still on it. */
		if (opts->ask && iso_uuid_eq(&sb.cluster_uuid, &opts->cluster_uuid)) {
			char inner[768] = "";
			rc = opts->ask(opts->ask_arg, &sb, inner, sizeof inner);
			if (rc != ISO_OK)
				BAIL(rc, "%s: %s", path, inner);
		}
		return ISO_OK;
	}

	/*
	 * NOTE: a device of this cluster whose first block was zeroed, or made into a filesystem,
	 * is still one: its backup superblock says which, and the map may still count it.  The
	 * moment an operator reaches for --force is the moment the front is gone, so the map is
	 * asked about it exactly as about an intact one.
	 */
	if (opts->force && opts->ask) {
		cs_superblock sbs[CS_SIG_SB_MAX];
		uint64_t where[CS_SIG_SB_MAX];
		unsigned n = 0;
		rc = cs_sig_superblocks(io, sbs, where, &n);
		if (rc != ISO_OK)
			BAIL(rc, "%s cannot be read to see what it holds (%s); nothing was written",
			     path, iso_strerr(rc));
		/* What the front became, in the one scanner's words, for the refusal. */
		char what[256] = "";
		bool described = false;
		for (unsigned i = 0; i < n; i++) {
			if (!iso_uuid_eq(&sbs[i].cluster_uuid, &opts->cluster_uuid))
				continue;
			if (!described) {
				cs_disksig_list held;
				if (cs_disksig_scan(io, &held) == ISO_OK)
					cs_disksig_describe(&held, CS_DISKSIG_CHUNK, what, sizeof what);
				described = true;
			}
			char inner[768] = "";
			rc = opts->ask(opts->ask_arg, &sbs[i], inner, sizeof inner);
			if (rc != ISO_OK) {
				if (what[0])
					BAIL(rc,
					     "%s holds %s, and the backup superblock at byte %llu is "
					     "this cluster's: %s",
					     path, what, (unsigned long long)where[i], inner);
				BAIL(rc,
				     "%s: its first block no longer checks out, and the backup "
				     "superblock at byte %llu is this cluster's: %s",
				     path, (unsigned long long)where[i], inner);
			}
		}
	}
	return ISO_OK;
#undef BAIL
}

iso_err cs_format(const char *path, const cs_format_opts *opts, char *err, size_t errsize)
{
	cs_format_opts defaults;
	if (!opts) {
		cs_format_opts_defaults(&defaults);
		opts = &defaults;
	}

#define BAIL(rc, ...)                                        \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		return (rc);                                 \
	} while (0)

	/* What the device reports of itself, for the block size only: a look by name, decided on
	 * before the one open below and never trusted for what the device holds. */
	cs_io_probe_info info;
	iso_err rc = cs_io_probe(path, &info, err, errsize);
	if (rc != ISO_OK)
		return rc;

	/* Choose the block size from what the device reports, so an operator never has to. */
	uint32_t block_size = opts->block_size;
	if (block_size == 0) {
		block_size = cs_io_pick_block_size(&info);
		if (block_size == 0)
			BAIL(ISO_ERR_UNSUPPORTED,
			     "%s reports a %u-byte physical sector, which is larger than the %u-byte "
			     "maximum block this build supports.",
			     path, info.physical_sector, CS_MAX_BLOCK_SIZE);
	}

	cs_io_sync_opts io_opts;
	cs_io_sync_opts_defaults(&io_opts);
	io_opts.block_size = block_size;
	/* Formatting is a handful of writes; alignment adds nothing. A host-managed drive is written
	 * O_DIRECT all the same (cs_io_dev_open), so its segment-0 header reaches the drive in order
	 * (plan 3b-4-z8). */
	io_opts.direct = false;
	/* Held exclusively from here to the close: a mounted or otherwise held disk is refused,
	 * with or without --force, and nothing mounts it while it is being written (#409). */
	io_opts.exclusive = true;
	io_opts.read_only = opts->check_only;
	cs_io *io = cs_io_sync_open(path, &io_opts, err, errsize);
	if (!io)
		return ISO_ERR_IO;

	/* A debug build's ISO_TEST_ZONED_DEVS: a device it names is formatted through the same
	 * wrap storage opens it with, so the format resets the zones and makes the wrap's state
	 * beside the image (plan 3b-4, z2). cs_zoned_seam_spec is NULL in a release build. The
	 * wrap goes on before anything is read, so the guard, the dry run and the wipe below see
	 * the device as a host-managed drive would show it. */
	cs_zoned_seam seam;
	bool zoned = false;
	rc = cs_zoned_seam_match(cs_zoned_seam_spec(), path, &seam, &zoned, err, errsize);
	if (rc != ISO_OK) {
		cs_io_close(io);
		return rc;
	}
	if (zoned) {
		io = cs_io_zoned_wrap(io, &seam.opts);
		if (!io)
			BAIL(ISO_ERR_IO,
			     "%s: its zoned state %s cannot be opened or was made with another "
			     "geometry; the log says which (remove it to format afresh)",
			     path, seam.state);
	}

	/* Everything from here is read through `io`, the descriptor the format writes through, so
	 * what was looked at is what is erased. */
	rc = format_guard(io, path, opts, err, errsize);
	if (rc != ISO_OK) {
		cs_io_close(io);
		return rc;
	}

	/* Every refusal is made before the first write: a dry run of the format over the same
	 * descriptor, which reads what the device holds through the one scanner (cs_disksig) and
	 * refuses what an init was not asked to erase (#408, #409). */
	cs_format_opts with_block = *opts;
	with_block.block_size = block_size;
	with_block.path = path;
	char inner[1024] = "";
	if (!opts->check_only) {
		with_block.check_only = true;
		rc = cs_format_io(io, &with_block, inner, sizeof inner);
		with_block.check_only = false;
		if (rc != ISO_OK) {
			cs_io_close(io);
			if (rc == ISO_ERR_EXISTS)
				BAIL(rc, "%s", inner);
			BAIL(rc, "%s: %s", path, inner);
		}

		/* Allowed: nothing a probe recognises may outlive it, or the old format answers for
		 * the device later (#485: a vdev opens from the two back labels a chunk format
		 * left). The format's own wipe of what the scan found follows in cs_format_io; this
		 * one also takes the old backup superblock before the front is rewritten, so a
		 * crash between leaves the old device whole rather than two that disagree. A
		 * host-managed device could take none, since a sequential zone refuses a write
		 * behind its pointer; the format resets every zone, and cs_format_io zeroes the
		 * backup places at the end of the conventional zones, which no reset reaches (#631). */
		unsigned wiped = 0;
		rc = ISO_OK;
		if (io->zoned != CS_ZONED_HOST_MANAGED)
			rc = cs_sig_wipe(io, CS_SIG_VDEV | CS_SIG_CHUNK_BACKUP, &wiped);
		if (rc != ISO_OK) {
			cs_io_close(io);
			BAIL(rc, "%s: cannot erase what it held before (%s); it is not formatted",
			     path, iso_strerr(rc));
		}
		if (wiped)
			LOG_INFO("%s: erased %u signature%s of what it held before", path, wiped,
				 wiped == 1 ? "" : "s");
	}

	/*
	 * The path goes in front of the message and cs_format_io writes the rest straight into the
	 * caller's buffer, so the caller's size is the only limit. A fixed inner buffer here once cut
	 * the past-2^32-blocks refusal in half: it carries the caller's past_index_hint, and the
	 * fixes the operator needs are at its end (plan #422-b).
	 */
	size_t n = 0;
	if (err && errsize) {
		int w = snprintf(err, errsize, "%s: ", path);
		n = w < 0 ? 0 : ((size_t)w >= errsize ? errsize - 1 : (size_t)w);
	}
	rc = cs_format_io(io, &with_block, err ? err + n : NULL, err ? errsize - n : 0);
	cs_io_close(io);

	/* A refusal over what the disk holds names the path itself, with its override, so the
	 * prefix goes. */
	if (rc == ISO_ERR_EXISTS && err && n)
		memmove(err, err + n, strlen(err + n) + 1);
	if (rc != ISO_OK)
		return rc;
	if (err && errsize)
		err[0] = '\0';

#undef BAIL
	return ISO_OK;
}

/* ------------------------------------------------------------------ upgrade */

iso_err cs_upgrade_io(cs_io *io, bool *changed, char *err, size_t errsize)
{
	*changed = false;
	uint64_t device_size = cs_io_size(io);
	uint8_t *buf = iso_aligned_alloc(CS_MAX_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);
	size_t want = (size_t)ISO_MIN((uint64_t)CS_MAX_BLOCK_SIZE, device_size);
	iso_err rc = cs_io_read(io, buf, want, 0);
	if (rc != ISO_OK) {
		if (err)
			snprintf(err, errsize, "cannot read the superblock: %s", iso_strerr(rc));
		iso_aligned_free(buf);
		return rc;
	}
	cs_superblock sb;
	memcpy(&sb, buf, sizeof sb);
	/* Everything an open would check of it, so a device this build cannot open is not changed
	 * either -- a damaged or foreign one is refused with the open's words. */
	cs_geom g;
	rc = cs_geom_from_sb(&g, &sb, device_size, err, errsize);
	if (rc != ISO_OK || (sb.feature_incompat & CS_FEAT_INCOMPAT_EPOCH)) {
		iso_aligned_free(buf);
		return rc;
	}

	/* Where the backup copy is: recorded since host-managed devices were (0dda3d65), and before
	 * that the last block, where every format put it -- a superblock from then holds 0 here.
	 * Anywhere else is not a place a format puts it, and nothing is written there: the field is
	 * the device's, as untrusted as any (section 0b), and block 1 or a segment is not ours to
	 * overwrite. */
	uint64_t backup = sb.sb_backup_block ? sb.sb_backup_block : g.total_blocks - 1;
	if (backup != g.total_blocks - 1 &&
	    (backup <= CS_CKPT_ROOT_B_BLOCK || backup >= g.first_segment_block)) {
		if (err)
			snprintf(err, errsize,
				 "the superblock puts its backup copy at block %llu, which is neither the "
				 "device's last block nor in its reserved area: it is damaged, and nothing "
				 "was changed",
				 (unsigned long long)backup);
		iso_aligned_free(buf);
		return ISO_ERR_CORRUPT;
	}

	sb.feature_incompat |= CS_FEAT_INCOMPAT_EPOCH;
	cs_sb_seal(&sb);
	const uint32_t bs = sb.block_size;
	memset(buf, 0, bs);
	memcpy(buf, &sb, sizeof sb);
	/* The backup first: a crash before block 0 lands leaves block 0 as it was -- a device with
	 * no epochs, which the command is run on again -- never block 0 changed and its backup not. */
	rc = cs_io_write(io, buf, bs, backup * bs);
	if (rc == ISO_OK)
		rc = cs_io_flush(io);
	if (rc == ISO_OK)
		rc = cs_io_write(io, buf, bs, 0);
	if (rc == ISO_OK)
		rc = cs_io_flush(io);
	iso_aligned_free(buf);
	if (rc != ISO_OK) {
		if (err)
			snprintf(err, errsize,
				 "writing the superblock failed: %s. Block 0 is as it was until it "
				 "lands; run the upgrade again",
				 iso_strerr(rc));
		return rc;
	}
	*changed = true;
	return ISO_OK;
}

iso_err cs_upgrade(const char *path, bool *changed, char *err, size_t errsize)
{
	*changed = false;
	cs_io_sync_opts io_opts;
	cs_io_sync_opts_defaults(&io_opts);
	/* Four writes; alignment adds nothing. A host-managed drive is written O_DIRECT all the same
	 * (cs_io_dev_open, plan 3b-4-z8). */
	io_opts.direct = false;
	cs_io *io = cs_io_sync_open(path, &io_opts, err, errsize);
	if (!io)
		return ISO_ERR_IO;
	char inner[512] = "";
	iso_err rc = cs_upgrade_io(io, changed, inner, sizeof inner);
	cs_io_close(io);
	if (rc != ISO_OK && err)
		snprintf(err, errsize, "%s: %s", path, inner);
	return rc;
}

/* ------------------------------------------------------------------ open and close */

iso_err cs_open(const char *path, const cs_open_opts *opts, cs_device **out, char *err,
		size_t errsize)
{
	cs_open_opts defaults;
	if (!opts) {
		cs_open_opts_defaults(&defaults);
		opts = &defaults;
	}
	*out = NULL;

	cs_io *io;
	if (opts->backend == CS_IO_URING) {
		cs_io_uring_opts io_opts;
		cs_io_uring_opts_defaults(&io_opts);
		io_opts.read_only = opts->read_only;
		io_opts.direct = opts->direct;
		io = cs_io_uring_open(path, &io_opts, err, errsize);
	} else {
		cs_io_sync_opts io_opts;
		cs_io_sync_opts_defaults(&io_opts);
		io_opts.read_only = opts->read_only;
		io_opts.direct = opts->direct;
		io = cs_io_sync_open(path, &io_opts, err, errsize);
	}
	if (!io)
		return ISO_ERR_IO;

	iso_err rc = cs_open_io(io, opts, out, err, errsize);
	if (rc != ISO_OK && err && errsize) {
		/* Every message from here down describes the device; naming the path in front of
		 * it is what turns it into something an operator can act on. */
		char inner[512];
		iso_strlcpy(inner, err, sizeof inner);
		snprintf(err, errsize, "%s: %s", path, inner);
	}
	return rc;
}

iso_err cs_open_io(cs_io *io, const cs_open_opts *opts, cs_device **out, char *err, size_t errsize)
{
	const uint64_t open_started_ns = iso_now_ns();
	cs_open_opts defaults;
	if (!opts) {
		cs_open_opts_defaults(&defaults);
		opts = &defaults;
	}
	*out = NULL;

/* Sets `rc` as well as the message: an earlier version took the code as a parameter and then
 * ignored it, so every open failure surfaced as ISO_ERR_INTERNAL and the caller could not tell a
 * foreign cluster from a corrupt superblock. */
#define BAIL(code, ...)                                      \
	do {                                                 \
		rc = (code);                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		goto fail;                                   \
	} while (0)

	iso_err rc = ISO_OK;
	cs_device *dev = iso_xcalloc(1, sizeof *dev);
	pthread_mutex_init(&dev->lock, NULL);
	pthread_mutex_init(&dev->flush_lock, NULL);
	cs_gc_init(dev);
	dev->gc_batch_records = opts->gc_batch_records ? opts->gc_batch_records : CS_GC_BATCH_RECORDS;
	dev->gc_batch_bytes = opts->gc_batch_bytes ? opts->gc_batch_bytes : CS_GC_BATCH_BYTES;
	dev->gc_hold_ns = opts->gc_hold_ns ? opts->gc_hold_ns : CS_GC_HOLD_NS;
	dev->gc_none_recheck_ns = CS_GC_NONE_RECHECK_NS;
	pthread_mutex_init(&dev->stat_lock, NULL);
	pthread_cond_init(&dev->ckpt_cv, NULL);
	pthread_cond_init(&dev->flush_cv, NULL);
	dev->read_only = opts->read_only;
	dev->read_errors_to_fail = opts->read_errors_to_fail;
	dev->read_error_window_ns = opts->read_error_window_ns;
	dev->read_error_window_start_ns = iso_now_ns();
	dev->slow_io_ns = opts->slow_io_ns;
	dev->slow_probe_after = opts->slow_probe_after;
	dev->slow_probe_reads = opts->slow_probe_reads;
	dev->quarantine_retest_ns = opts->quarantine_retest_ns;
	dev->io = io;
	do
		iso_random_bytes(&dev->open_id, sizeof dev->open_id);
	while (dev->open_id == 0);

	/* Read the superblock, from block 0 or from its backup copy (sb_read). */
	uint64_t device_size = cs_io_size(dev->io);
	uint8_t *sbbuf = iso_aligned_alloc(CS_MAX_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);
	rc = sb_read(dev->io, device_size, sbbuf, &dev->sb, &dev->sb_from_backup, err, errsize);
	iso_aligned_free(sbbuf);
	if (rc != ISO_OK)
		goto fail;

	rc = cs_geom_from_sb(&dev->geom, &dev->sb, device_size, err, errsize);
	if (rc == ISO_OK) {
		/* The retirement grid, once the geometry it has to fit is known. A size the geometry
		 * cannot express -- not a power-of-two multiple of the block, or so fine that a
		 * segment holds more extents than a header can index -- falls back to the default
		 * rather than refusing to open a device over a tuning knob. */
		uint64_t ext = opts->extent_bytes ? opts->extent_bytes : CS_DEFAULT_EXTENT_BYTES;
		if (!cs_extent_bytes_ok(ext, dev->geom.block_size, dev->geom.segment_blocks)) {
			LOG_WARN("chunkstore: a %llu-byte retirement extent does not fit a %u-byte "
				 "block and a %llu-block segment; using %llu",
				 (unsigned long long)ext, dev->geom.block_size,
				 (unsigned long long)dev->geom.segment_blocks,
				 (unsigned long long)CS_DEFAULT_EXTENT_BYTES);
			ext = CS_DEFAULT_EXTENT_BYTES;
		}
		if (!cs_extent_bytes_ok(ext, dev->geom.block_size, dev->geom.segment_blocks))
			ext = dev->geom.block_size; /* a segment too small even for the default */
		dev->extent_blocks = (uint32_t)(ext / dev->geom.block_size);
	}
	if (rc != ISO_OK)
		goto fail;

	/* An older build formatted this device with more blocks than the index can name (#422). It
	 * opens read-only, whatever was asked: a write past the line would be indexed modulo 2^32,
	 * and the collector would then drop the entry of the record it lands on. Nothing is written
	 * at all -- no epoch, no head, no collection -- and the load below leaves every record past
	 * the line out of the index, so what it serves is right and the rest is rebuilt from parity
	 * elsewhere: replay and the scan skip such a record (apply_chunk), and an entry the older
	 * build's checkpoint saved wrapped is found by its header and dropped (cs_ckpt_drop_wrapped). Refusing the open instead would take the part below 16 TiB
	 * offline with the rest. */
	if (!cs_geom_index_reaches(&dev->geom) && !opts->past_index_writable_for_tests) {
		char uuid[ISO_UUID_STR_LEN];
		dev->past_index = true;
		dev->read_only = true;
		LOG_ERR("chunkstore %s: this device has %llu blocks of %u bytes, more than the %llu a "
			"chunk's address can name, so it was formatted by an older build and every chunk "
			"written past %.2f TiB is lost to it. It opens read-only, serving the chunks below "
			"that line. Move its data off (mark it OUT and let the cluster rebuild), then "
			"format it again with `isod device init --force --block-size %u` (#422)",
			iso_uuid_format(uuid, &dev->geom.dev_uuid),
			(unsigned long long)dev->geom.total_blocks, dev->geom.block_size,
			(unsigned long long)CS_MAX_TOTAL_BLOCKS,
			(double)CS_MAX_TOTAL_BLOCKS * dev->geom.block_size / (double)(1ULL << 40),
			cs_block_size_reaching(dev->geom.total_blocks * (uint64_t)dev->geom.block_size,
					       dev->geom.block_size));
	}

	/* A device belonging to another cluster is refused rather than adopted silently: two
	 * clusters writing to one disk would corrupt both. */
	if (!iso_uuid_is_nil(&opts->cluster_uuid) &&
	    !iso_uuid_eq(&opts->cluster_uuid, &dev->geom.cluster_uuid)) {
		char have[ISO_UUID_STR_LEN], want_s[ISO_UUID_STR_LEN];
		BAIL(ISO_ERR_PERM,
		     "it belongs to cluster %s, but this node is in cluster %s. Put it back in a "
		     "node of cluster %s to keep its data, or erase it for this one with "
		     "`isod device init --force` on its path, which destroys everything on it.",
		     iso_uuid_format(have, &dev->geom.cluster_uuid),
		     iso_uuid_format(want_s, &opts->cluster_uuid), have);
	}

	/* The model the store was formatted for against the one the device has now, after any
	 * wrap (the seam's simulated drive is host-managed over a plain file; plan 3b-4-z4).
	 * Only a writable open is refused: the harm is in what an open writes (a discard that
	 * resets no zone, a write inside a sequential zone). A read-only open frees nothing and
	 * takes no head, and a diagnostic tool must still read a drive that now reads
	 * differently; tier 2's `cs_tool ls` reads the seam's images raw, under a live node. */
	bool hm_store = dev->sb.zoned_model == CS_ZONED_HOST_MANAGED;
	bool hm_drive = dev->io->zoned == CS_ZONED_HOST_MANAGED;
	if (!opts->read_only && hm_store != hm_drive)
		BAIL(ISO_ERR_PERM,
		     "it was formatted on a %s device and this one reads as %s. A store opens only "
		     "on the kind of drive it was formatted on (on a host-managed drive its segments "
		     "are the zones): check that the path names that drive and that nothing in front "
		     "of it, such as a device-mapper target, hides or adds zones, or erase it with "
		     "`isod device init --force <path>`.",
		     cs_zoned_model_name((cs_zoned_model)dev->sb.zoned_model),
		     cs_zoned_model_name(dev->io->zoned));

	/* The geometry as well, for the same reason: what a short zone capacity or an active-zone
	 * limit breaks is a write, and a read-only open makes none (z4 review F3). */
	if (!opts->read_only) {
		rc = cs_zoned_geometry_check(dev->io, err, errsize);
		if (rc != ISO_OK)
			goto fail;
	}

	dev->io->block_size = dev->geom.block_size;

	/*
	 * Block 0 failed and the backup copy passed every check it would have (sb_read). A
	 * writable open puts the copy back at block 0 -- a drive remaps a bad sector when it is
	 * written -- and flushes, so the next open reads block 0 again. A failed rewrite does not
	 * fail the open: the backup is still whole, and the next open falls back to it again. The
	 * flag stays set for this open's life either way, for health to report (#595).
	 */
	if (dev->sb_from_backup) {
		char uuid[ISO_UUID_STR_LEN];
		iso_err wrc = ISO_OK;
		if (!dev->read_only) {
			uint8_t *blk = iso_aligned_alloc(dev->geom.block_size, dev->geom.block_size);
			memset(blk, 0, dev->geom.block_size);
			memcpy(blk, &dev->sb, sizeof dev->sb);
			wrc = cs_io_write(dev->io, blk, dev->geom.block_size, 0);
			if (wrc == ISO_OK)
				wrc = cs_io_flush(dev->io);
			iso_aligned_free(blk);
		}
		LOG_WARN("chunkstore %s: block 0 of this device failed (its superblock could not be "
			 "read or did not check out), so it opened from the backup copy in block %llu, "
			 "and nothing on it is lost. %s Check the drive's health (`smartctl -a` on "
			 "it); replace it if it keeps failing (#595)",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid),
			 (unsigned long long)(dev->sb.sb_backup_block ? dev->sb.sb_backup_block
								 : dev->geom.total_blocks - 1),
			 dev->read_only	    ? "It opened read-only, so block 0 was left as it is."
			 : wrc == ISO_OK ? "Block 0 was written again from the copy."
					 : "Writing block 0 again from the copy failed too; the next "
					   "open will use the copy again.");
	}

	/* The drive this is, and the map of what it was seen to get wrong (plan 28x): its sector is
	 * the device's physical one -- a 512e drive's 512-byte LBA sits in a 4 KiB sector -- and a
	 * file, which has none, uses the block every I/O here is aligned to. The checkpoint's map,
	 * if any, replaces it below. */
	(void)cs_identity_of_fd(cs_io_fd(dev->io), &dev->ident);
	if (!dev->ident.size)
		dev->ident.size = device_size;
	cs_defect_map_init(&dev->defects,
			   dev->ident.physical ? dev->ident.physical : dev->geom.block_size,
			   dev->ident.size);
	dev->defects_learned = dev->ident;

	if (dev->geom.index64)
		cs_index_init_wide(&dev->index, 0, opts->max_index_bytes);
	else
		cs_index_init(&dev->index, 0, opts->max_index_bytes);
	cs_trash_init(dev);
	cs_segtab_init(&dev->segtab, &dev->geom);
	dev->seg_readers = calloc(dev->segtab.count ? dev->segtab.count : 1,
				  sizeof(*dev->seg_readers));
	if (!dev->seg_readers)
		BAIL(ISO_ERR_NOMEM, "out of memory for segment reader pins");
	dev->next_seg_seq = 1;

	/* The zone table, before the checkpoint load or a rebuild, either of which may allocate a
	 * head (plan 3b-4-z7a). On a host-managed device a segment is a zone exactly, so segment 0's
	 * zone numbers the rest; on any other the table is empty and the allocator unchanged. */
	rc = cs_zonetab_load(&dev->zones, dev->io);
	if (rc != ISO_OK && opts->read_only) {
		/* The allocator is the table's only reader and a read-only open never runs it, so a
		 * drive that cannot report its zones can still be read to salvage what it holds
		 * (review F2). The load left the table empty. */
		LOG_WARN("chunkstore: opening read-only without the drive's zone table: REPORT ZONES "
			 "failed (%s); nothing is allocated on a read-only open, so its data can be copied off",
			 iso_strerr(rc));
		rc = ISO_OK;
	}
	if (rc == ISO_ERR_CORRUPT)
		BAIL(rc,
		     "the drive's zone report (REPORT ZONES) disagrees with its layout: a zone was "
		     "answered out of place. The kernel and the drive disagree on the zone size; check "
		     "the kernel log and the drive's firmware, or open it read-only to copy its data.");
	if (rc != ISO_OK)
		BAIL(rc,
		     "cannot read the drive's zones (REPORT ZONES): %s. A host-managed drive that cannot "
		     "report them cannot be written safely; check the drive's cabling and the kernel "
		     "log, open it read-only to copy its data, and replace the drive if it persists.",
		     iso_strerr(rc));
	if (dev->zones.count) {
		uint64_t seg_bytes = dev->geom.segment_blocks * (uint64_t)dev->geom.block_size;
		uint64_t off0 =
			cs_geom_block_off(&dev->geom, cs_geom_seg_first_block(&dev->geom, 0));
		/* On a host-managed device made by this store both hold; when one does not, the
		 * allocator orders as it did before the table, and an operator must be able to see
		 * why (review F3). */
		if (seg_bytes != dev->zones.zone_bytes ||
		    !cs_segtab_attach_zones(&dev->segtab, &dev->zones, off0))
			LOG_WARN("chunkstore: the zone table is not used: a segment is %llu bytes from "
				 "byte %llu, the drive's %llu zones are %llu bytes each; zones the drive "
				 "does not call EMPTY are not passed over",
				 (unsigned long long)seg_bytes, (unsigned long long)off0,
				 (unsigned long long)dev->zones.count,
				 (unsigned long long)dev->zones.zone_bytes);
	}

	rc = cs_iobuf_reserve(dev, dev->geom.block_size);
	if (rc != ISO_OK)
		goto fail;

	/* Load the newer usable checkpoint; fall back to a full scan when neither is readable. */
	uint64_t phase_ns = iso_now_ns();
	rc = cs_ckpt_load(dev, err, errsize);
	dev->open_load_ns = iso_now_ns() - phase_ns;
	if (rc == ISO_ERR_NOTFOUND) {
		/* A device with no checkpoint at all is either freshly formatted or has lost both
		 * roots. Telling them apart is worth the scan: a fresh device finds nothing and
		 * costs one read per segment. */
		rc = cs_rebuild(dev, err, errsize);
		if (rc != ISO_OK)
			goto fail;
		/* Past the epoch an unreadable root slot can hold (#227, #593): the scan
		 * counts only what it met. */
		if (dev->epoch_max < dev->epoch_floor)
			dev->epoch_max = dev->epoch_floor;
		/* Roots whose payload failed stay valid on the platter until cleared, and the scan
		 * keeps no walk of theirs clear (#553): cleared before the free below or any write.
		 * One that will not clear fail-stops the device, which opens serving reads. */
		(void)cs_ckpt_clear_unloaded(dev);
	} else if (rc != ISO_OK) {
		goto fail;
	} else {
		/* Before replay, which may index a newer record of an id the checkpoint wrapped. */
		if (dev->past_index)
			(void)cs_ckpt_drop_wrapped(dev);
		if (!opts->no_replay) {
			uint64_t wseq_before = dev->next_wseq;
			phase_ns = iso_now_ns();
			rc = cs_replay(dev, err, errsize);
			dev->open_replay_ns = iso_now_ns() - phase_ns;
			dev->open_replay_records = dev->next_wseq - wseq_before;
		}
		if (rc != ISO_OK)
			goto fail;
	}
	/* A device formatted before #700's fix counts its incarnations on from 1, over
	 * whatever an earlier format left (#701): from here every segment this open opens --
	 * a head after a rebuild, a roll, a checkpoint's -- counts on from a fresh draw instead. The
	 * head itself is moved off its incarnation once the epoch is durable, further down. Not on a
	 * walk that stopped at the root (`no_replay`): its head is not the log's end. */
	if (!dev->read_only && !opts->no_replay && dev->next_seg_seq < CS_FIRST_SEG_SEQ_FLOOR)
		dev->next_seg_seq = ISO_MAX(dev->next_seg_seq, cs_format_first_seg_seq());

	/* The SCRUB_OVERDUE clock of a device whose root has none (plan 28-ck3 b): one formatted
	 * here (cs_rebuild found no root), or written last by a build before the field. Before the
	 * epoch's root below (cs_ckpt_write_epoch), which carries it to the platter at this open.
	 * NOTE: a device with no root to copy, or without epochs, writes no root at open, so its
	 * stamp lands with its first checkpoint; a crash before that sets it again at the next open,
	 * later -- the clock of a device that has not yet checkpointed, never one that has.
	 * XXX: a node whose clock is behind at this open (a boot before NTP) stamps the past, and
	 * the device then reads as long overdue until its first pass ends; health has no way to tell
	 * that stamp from an honest old one. Erring that way warns; the other way would hide.
	 * Plan 28y 8c's clock fence (ck2) is not consulted here; a follow-up could leave the stamp
	 * unset while the node's clock is fenced (review F7 of stage AP36, plan 28-ck3 b).
	 * A stamp AHEAD of this clock was written while the clock was ahead (a boot before NTP, then
	 * a step back). Health counts one further ahead than its allowance as no stamp and falls
	 * back to the node's start, which every restart moves (#730); kept, the stamp would
	 * keep that reset until real time passed it, months perhaps. So this open takes it back to
	 * now: only this device's own node ever wrote it, and moving it earlier only ever makes the
	 * device read older -- the erring that warns. */
	uint64_t open_ns = iso_realtime_ns();
	if (!dev->scrub_since_ns || dev->scrub_since_ns > open_ns)
		dev->scrub_since_ns = open_ns;
	/* Before anything is written, the head above all, and before the trash is held against an
	 * index this may shrink (plan 3b-4-z7b). */
	cs_zones_bad_open(dev);
	/* The checkpoint's trash against the index its replay left (plan 28z-v): an entry whose id
	 * is gone or names another record is not acted on, ever. */
	cs_trash_prune(dev);
	dev->trash_saved_gen = dev->trash_gen; /* what was loaded is what is saved */
	dev->trash_restored_saved = dev->stats.trash_restored;
	/* What the open walked to is on the platter: the head's records are the scrub's from here. */
	dev->head_synced_seq = dev->head_seg_seq;
	dev->head_synced_block = dev->head_next_block;

	/* This open's record epoch (17i-6b-iii, #223), on a device that has them: one more than the
	 * highest it holds -- the root's, or what the walk met -- taken before anything is written,
	 * the head's header below included, and made durable before the first record (further
	 * down). A device formatted before them, and a read-only open, take none: their writes, if
	 * any, carry 0, as every record before them did. */
	dev->epochs = (dev->sb.feature_incompat & CS_FEAT_INCOMPAT_EPOCH) != 0;
	if (dev->epochs && !dev->read_only) {
		if (dev->epoch_max == UINT32_MAX)
			BAIL(ISO_ERR_RANGE,
			     "its opens have taken every record epoch a record can carry (%u): it can "
			     "no longer be opened for writing. Open it read-only to drain it, then "
			     "format it again",
			     UINT32_MAX);
		dev->epoch = dev->epoch_max + 1;
		dev->epoch_pending = true;
	} else if (!dev->read_only) {
		/* Said at every writable open, and on the health page while it lasts (review of
		 * 17i-6b-iii, M1): the device keeps #223 and #226 until the operator turns epochs on,
		 * and only the operator can, because it is the step after which an older isod cannot
		 * open it. */
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: this device was formatted before records carried the epoch of "
			 "the open that wrote them, so after a crash a record an earlier crash stranded can "
			 "be taken for a later one and delete an acknowledged chunk (#223), and a full scan "
			 "can apply a segment a crash stranded whole after the writes since (#226). Stop "
			 "its node and run `cs_tool upgrade` on it to turn them on; an isod older than "
			 "this one then refuses the device",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid));
	}

	/* The head against its zone's write pointer (plan 3b-4-z6a, #398): after the epoch is
	 * taken, so a fresh head's header carries it and the bridge root makes it durable, and
	 * before anything is appended. It may leave the device read-only, which the steps below
	 * then honour. */
	cs_gc_intent_load(dev);
	if (!opts->no_replay) {
		rc = cs_reconcile_head(dev);
		if (rc != ISO_OK && !dev->failed)
			BAIL(rc, "reconciling the log's head with its zone's write pointer failed: %s",
			     iso_strerr(rc));
		/* What a collection under this root freed and the drive lost the copies of
		 * (#1281): before anything is freed or collected, on any kind of device. */
		cs_gc_intent_check(dev);
	}
	/* A head the walk found goes on being appended to, and no cs_open_segment said so. Here and
	 * not before the reconcile: a torn head's zone is abandoned there, and the fresh one has
	 * counted itself. A device that opens read-only or fail-stopped appends to nothing. Any head
	 * here is DATA: a root is written after cs_open_head saw to that, and the walk names only
	 * segments it read as DATA. With no head the open below takes one, which counts itself. No
	 * segment is open ahead yet, which would count itself and not the head: only a roll or a
	 * flush opens one (cs_open_ahead), and the open has made neither before this point. */
	if (dev->zones_open == 0 && !dev->read_only && !dev->failed &&
	    cs_geom_seg_ok(&dev->geom, dev->head_seg))
		cs_zone_appending(dev);

	dev->keep_blocks = (dev->sb.feature_compat & CS_FEAT_COMPAT_PREALLOCATED) != 0;
	if (!dev->read_only) {
		char why[256];
		if (cs_test_cut_at_env(&dev->test_cut_at, why, sizeof why) != ISO_OK)
			BAIL(ISO_ERR_INVAL, "%s", why);
	}
	/* The filesystem under a file (#206): known from the start, so the first put is measured
	 * against it rather than against nothing -- and before the head below is opened, so that a
	 * header its filesystem refuses is released as any refused write is. */
	uint64_t room_avail, room_total, room_grow;
	dev->on_file = cs_io_room(dev->io, &room_avail, &room_total, &room_grow) == ISO_OK;
	if (dev->on_file)
		cs_host_measure(dev, iso_now_ns());

	/* The head must be a real, open segment before anything can be appended. A rebuild leaves
	 * none -- after losing both roots, or after the collector took the device off replay
	 * (#214) -- and its header is then the open's first write. When the filesystem refuses it
	 * (review of #206) the device opens host-full with no head: it serves what it holds, and
	 * the first append opens the head once there is room (cs_open_head). Refusing the open
	 * instead would report the device missing, and then DOWN, for a full filesystem. */
	if (!cs_geom_seg_ok(&dev->geom, dev->head_seg) ||
	    dev->segtab.seg[dev->head_seg].seg_type != CS_SEG_DATA) {
		if (dev->read_only || dev->failed) {
			/* Nothing to append to, but reads work, which is what read-only wants -- and
			 * all a device fail-stopped at open (cs_ckpt_clear_unloaded) can give. */
		} else {
			/* Told apart by whether the filesystem refused a write: a device with no
			 * segment free opens with no head and says why (#317; it was refused, #58),
			 * whatever its filesystem has. */
			/* After a full scan below the collector's line -- every crash of a small
			 * device off replay finds it at the put line -- the segments no live chunk
			 * is in go back first, as the collector's first passes would free them, but
			 * without a copy (#317, plan 28i): the head below must not take the last free
			 * segment while dead ones stand by. Off replay only (cs_free_unnamed). */
			(void)cs_free_unnamed(dev, false, CS_UNNAMED_LINE);
			uint64_t nospc = dev->stats.host_nospc;
			rc = cs_open_head_at_open(dev);
			if (rc == ISO_ERR_FULL && dev->stats.host_nospc > nospc && !dev->failed) {
				char uuid[ISO_UUID_STR_LEN];
				LOG_WARN("chunkstore %s: the filesystem holding this device refused the "
					 "header of its log's head; it opens refusing new chunks, and "
					 "opens the head with its first write once there is room",
					 iso_uuid_format(uuid, &dev->geom.dev_uuid));
			} else if (rc == ISO_ERR_FULL) {
				/* Nothing free, and every segment holds a chunk the index names: there
				 * is nothing to copy into and nothing to free. Refusing the open stopped
				 * the node (#317); it opens as the host-full device does instead, with
				 * no head -- serving every chunk it holds, refusing new ones, keeping
				 * deletes -- and the collector frees a segment once every chunk named in
				 * it waits for its delete (cs_gc_run). */
				if (!dev->failed) {
					char uuid[ISO_UUID_STR_LEN];
					LOG_ERR("chunkstore %s: every one of its %llu segments holds a "
						"live chunk and none is free, so its log has nowhere to open "
						"its head. It opens serving every chunk it holds and refusing "
						"new ones; deletes wait, and a segment whose every live chunk "
						"has been deleted is freed, after which the device takes "
						"writes again by itself. Delete objects, or run `isopool "
						"sweep` on it for the chunks no object refers to (#317)",
						iso_uuid_format(uuid, &dev->geom.dev_uuid),
						(unsigned long long)dev->segtab.count);
				}
			} else if (rc != ISO_OK) {
				BAIL(rc, "opening the log's head failed: %s", iso_strerr(rc));
			}
		}
	}

	/* The epoch durable, before anything else is written: a root that copies the loaded one
	 * with it, or after a full scan the head's header, flushed -- unless the walk fail-stopped
	 * the device (a read error past its limit), which writes nothing again, or the reconcile
	 * opened it read-only (cs_reconcile_head), which writes nothing this open. Refused for room by the
	 * filesystem under a file (#206, an overwrite of a root slot, so a copy-on-write one), the
	 * device opens as it does when its head's header is refused, and its first write to the log
	 * tries again first. Any other failure has fail-stopped the device (cs_fail said so) and it
	 * opens so (review of 17i-6b-iii, L2): it serves what it holds and is reported DOWN, as a
	 * device whose first write fails always was -- refusing the open would leave nothing on it
	 * readable for one root slot that will not write. Either way the epoch stays pending, so no
	 * record goes down before it is durable (cs_epoch_ready, the door before the log). */
	if (dev->epoch_pending && !dev->failed && !dev->read_only) {
		uint64_t nospc = dev->stats.host_nospc;
		rc = cs_epoch_ready(dev);
		if (rc == ISO_ERR_FULL && dev->stats.host_nospc > nospc && !dev->failed) {
			char uuid[ISO_UUID_STR_LEN];
			LOG_WARN("chunkstore %s: the filesystem holding this device refused the write "
				 "that holds this open's record epoch; it opens refusing new chunks, and "
				 "writes it with its first write once there is room",
				 iso_uuid_format(uuid, &dev->geom.dev_uuid));
		}
	}

	if (!dev->read_only && !dev->failed && !opts->no_replay)
		cs_leave_legacy_incarnations(dev);

	/* A head that took the last free segment leaves the next crash's open none (#317, plan 28i):
	 * the collector copies the segment with the fewest live bytes into the fresh head and frees
	 * it before anything is served, which one run does unless every segment is nearly all live.
	 * A victim it holds instead (#213 -- an index a checkpoint loaded short) or cannot read is
	 * left to the ticks, which go on to the next with a head to copy into: a device with a head
	 * opens after a crash whatever it has free. */
	if (!dev->read_only && !dev->failed && cs_geom_seg_ok(&dev->geom, dev->head_seg) &&
	    dev->segtab.seg[dev->head_seg].seg_type == CS_SEG_DATA &&
	    cs_segtab_allocatable(&dev->segtab) == 0)
		(void)cs_gc_run(dev, NULL);

	/* How it opened, and how long that took: from a checkpoint (and of how many segments, P1-01)
	 * or by a full scan. The tier-2 scenarios read the counts before it, so it goes last. */
	char uuid[ISO_UUID_STR_LEN], cap[32], how[96];
	if (dev->have_root_loaded && dev->root_loaded.ckpt_seg_count == 0)
		snprintf(how, sizeof how, "from checkpoint %llu, of an empty index",
			 (unsigned long long)dev->root_loaded.ckpt_seq);
	else if (dev->have_root_loaded)
		snprintf(how, sizeof how, "from checkpoint %llu of %u segment%s",
			 (unsigned long long)dev->root_loaded.ckpt_seq, dev->root_loaded.ckpt_seg_count,
			 dev->root_loaded.ckpt_seg_count == 1 ? "" : "s");
	else
		snprintf(how, sizeof how, "by a full scan");
	/* The phases after the total, which the tier-2 scenarios' patterns end before. */
	/* 256: every field at its widest needs about 212. */
	char phases[256] = "";
	if (dev->have_root_loaded)
		snprintf(phases, sizeof phases,
			 "; loaded %llu entries in %llu ms (%llu ms of it into the index), replayed "
			 "%llu log records over %llu segments in %llu ms",
			 (unsigned long long)dev->open_load_entries,
			 (unsigned long long)(dev->open_load_ns / 1000000),
			 (unsigned long long)(dev->open_load_index_ns / 1000000),
			 (unsigned long long)dev->open_replay_records,
			 (unsigned long long)dev->open_replay_segments,
			 (unsigned long long)(dev->open_replay_ns / 1000000));
	LOG_INFO("opened device %s: %s capacity, %llu chunks, %llu of %llu segments free; opened %s "
		 "in %llu ms%s",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid),
		 iso_fmt_bytes(cap, sizeof cap, cs_segtab_capacity_bytes(&dev->segtab)),
		 (unsigned long long)cs_index_count(&dev->index),
		 (unsigned long long)dev->segtab.free_segments,
		 (unsigned long long)dev->segtab.count, how,
		 (unsigned long long)((iso_now_ns() - open_started_ns) / 1000000), phases);

	dev->open_done = true;

	/* The figures cs_stat_nowait answers until the first cs_stat under the lock (plan 28p): a
	 * device's capacity is never reported as nothing for want of one. */
	cs_stats first;
	cs_stat(dev, &first);
	cs_scrub_status first_scrub;
	cs_scrub_get_status(dev, &first_scrub);

	*out = dev;
	return ISO_OK;

fail:
	if (dev) {
		cs_index_destroy(&dev->index);
		cs_trash_free(dev);
		cs_segtab_destroy(&dev->segtab);
		free(dev->seg_readers);
		free(dev->zone_reports);
		dev->zone_reports = NULL;
		cs_zonetab_destroy(&dev->zones);
		free(dev->quarantine);
		free(dev->ckpt_segs);
		cs_defect_map_free(&dev->defects);
		iso_aligned_free(dev->iobuf);
		cs_gc_fini(dev);
		cs_io_close(dev->io);
		pthread_mutex_destroy(&dev->lock);
		pthread_mutex_destroy(&dev->flush_lock);
		pthread_mutex_destroy(&dev->stat_lock);
		pthread_cond_destroy(&dev->ckpt_cv);
	pthread_cond_destroy(&dev->flush_cv);
		free(dev);
	}
	return rc == ISO_OK ? ISO_ERR_INTERNAL : rc;
#undef BAIL
}

/* The deletes kept for want of room (review of #206), defined beside cs_delete. */
static void write_kept_deletes(cs_device *dev);
static void unkeep_delete(cs_device *dev, const cs_chunk_id *id);
static bool delete_kept(const cs_device *dev, const cs_chunk_id *id);

void cs_abandon(cs_device *dev)
{
	if (!dev)
		return;

	/* The scrub thread and the collector's hold the device lock and read through the same io
	 * backend, so they have to be gone before anything is freed. The collector's goes wherever
	 * it was, between two of its steps: a process killed mid-collection. */
	cs_scrub_stop(dev);
	cs_zone_release_free(dev);
	cs_gc_fini(dev);

	/* Deliberately no flush and no checkpoint: whatever reached the platter is all there is,
	 * which is exactly what a power loss leaves -- and the deletes kept for want of room go with
	 * the process, as they would. */
	cs_index_destroy(&dev->index);
	cs_trash_free(dev);
	if (dev->seg_readers) {
		for (uint64_t s = 0; s < dev->segtab.count; s++)
			cs_seg_drain_readers(dev, s);
		free(dev->seg_readers);
		dev->seg_readers = NULL;
	}
	cs_segtab_destroy(&dev->segtab);
	free(dev->zone_reports);
	dev->zone_reports = NULL;
	cs_zonetab_destroy(&dev->zones);
	free(dev->dels_kept);
	free(dev->quarantine);
	free(dev->ckpt_segs);
	/*
	 * The defect map owns a heap array that grows with the first defect noted, so an abandoned
	 * device that had noted one (a host-refused write, say) leaked it; cs_close already frees it.
	 */
	cs_defect_map_free(&dev->defects);
	iso_aligned_free(dev->iobuf);
	cs_io_close(dev->io);
	pthread_mutex_destroy(&dev->lock);
	pthread_mutex_destroy(&dev->flush_lock);
	pthread_mutex_destroy(&dev->stat_lock);
	pthread_cond_destroy(&dev->ckpt_cv);
	pthread_cond_destroy(&dev->flush_cv);
	free(dev);
}

iso_err cs_close(cs_device *dev)
{
	if (!dev)
		return ISO_OK;

	/* The scrub thread and the collector's hold the device lock and read through the same io
	 * backend, so they have to be gone before anything is freed. A collection the collector
	 * had half done stays so: its copies are in the checkpoint below, its victim still a data
	 * segment holding what was not copied, and the next mount's collector chooses afresh. */
	cs_scrub_stop(dev);
	cs_zone_release_free(dev);
	cs_gc_fini(dev);

	iso_err rc = ISO_OK;
	cs_dev_lock(dev);
	if (!dev->read_only && !dev->failed) {
		/* The deletes kept for want of room, if there is room now: the last chance before
		 * they are left to the orphan sweep. */
		write_kept_deletes(dev);
		/* **A checkpoint claims only what a flush made durable** (#438, minor 65). The
		 * checkpoint below names every chunk the index holds as on the platter; after a flush
		 * that failed, some of them may be in a write cache that will not keep them, and a
		 * root naming them would let the next open skip the replay that finds them missing.
		 * So a failed flush writes no checkpoint, fail-stops the device as every failed sync
		 * does, and the next open replays the log from the last root that was true. */
		rc = cs_io_flush(dev->io);
		if (rc != ISO_OK) {
			cs_fail(dev, rc, "the flush at close (so no checkpoint was written; the next "
					 "open replays the log)");
		} else {
			rc = cs_ckpt_write(dev);
			/* A checkpoint refused without failing the device -- no free segment for
			 * it, the host filesystem full (#206), more segments than a checkpoint may
			 * take, no memory -- is deferred, not lost: the flush above made the log
			 * durable and the next open replays it from the root before. That is a
			 * slower start, not a failed close, and a healthy full disk must not
			 * close as a broken one (review of minor 65, B2). Every write error the
			 * checkpoint met has failed the device, which is what this tells apart. */
			if (rc != ISO_OK && !dev->failed) {
				LOG_INFO("chunkstore: no checkpoint at close (%s), so the next open "
					 "replays the log written since the last one",
					 iso_strerr(rc));
				rc = ISO_OK;
			}
		}
	} else {
		/* A device the read-error rate fail-stopped still keeps its defect map (plan 28x). */
		cs_defect_save_locked(dev, iso_now_ns(), false);
		if (dev->failed)
			rc = dev->fail_reason;
	}
	cs_dev_unlock(dev);

	cs_index_destroy(&dev->index);
	cs_trash_free(dev);
	if (dev->seg_readers) {
		for (uint64_t s = 0; s < dev->segtab.count; s++)
			cs_seg_drain_readers(dev, s);
		free(dev->seg_readers);
		dev->seg_readers = NULL;
	}
	cs_segtab_destroy(&dev->segtab);
	free(dev->zone_reports);
	dev->zone_reports = NULL;
	cs_zonetab_destroy(&dev->zones);
	free(dev->dels_kept);
	free(dev->quarantine);
	free(dev->ckpt_segs);
	cs_defect_map_free(&dev->defects);
	iso_aligned_free(dev->iobuf);
	cs_io_close(dev->io);
	pthread_mutex_destroy(&dev->lock);
	pthread_mutex_destroy(&dev->flush_lock);
	pthread_mutex_destroy(&dev->stat_lock);
	pthread_cond_destroy(&dev->ckpt_cv);
	pthread_cond_destroy(&dev->flush_cv);
	free(dev);
	return rc;
}

/* ------------------------------------------------------------------ chunk operations */

/* What a store_chunk writes: a put refuses an id the device has; a repair and a restore (of a
 * trashed chunk, plan 28z-v) write a new record over it, and are counted apart. A retable (plan
 * mf13) is a repair of a record whose sub-block table rotted, written only over the record the
 * read that found the rot read (`expect_blk`, compared under the lock): see cs_retable. */
enum {
	STORE_PUT = 0,
	STORE_REPAIR = 1,
	STORE_RESTORE = 2,
	STORE_RETABLE = 3,
	STORE_REPAIR_NOSUBTAB = 4,
	STORE_REPAIR_NOSUBTAB_FRAMED = 5,
	STORE_SYSTEM = 6, /* a small record of the embedder: written past the host and put-line refusals */
	STORE_CATALOG = 7, /* a part of the embedder's catalog: written past the put line only (the host's refusal stands) */
};

static iso_err store_chunk(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
			   const iso_hash *hash, iso_compress_codec codec, int level, uint32_t ulen,
			   int kind, uint64_t expect_blk, uint64_t *wseq)
{
	bool repair = kind != STORE_PUT;
	bool framed = kind == STORE_REPAIR_NOSUBTAB_FRAMED;
	const void *payload = framed ? (const uint8_t *)buf + CS_REC_HDR_SIZE : buf;
	if (cs_chunk_id_is_zero(id))
		return ISO_ERR_INVAL;
	if (len == 0)
		return ISO_ERR_INVAL;
	if (len > dev->geom.max_chunk_bytes || (kind == STORE_SYSTEM && len > CS_SYSTEM_MAX))
		return ISO_ERR_TOOBIG;
	if (!iso_compress_valid(codec))
		return ISO_ERR_INVAL;

	iso_hash computed;
	if (!hash) {
		iso_hash_buf(&computed, payload, len);
		hash = &computed;
	}

	/* The sub-block table (plan 2055 mf13), built before the lock is taken: it is a BLAKE3
	 * pass over the whole payload, and held across one the lock keeps every reader of the
	 * device waiting (get_record says what that cost). Built from the caller's buffer, which
	 * is what the record is written from. Its root must be `hash`, or the write is refused
	 * below: the pass proves the bytes, and is the price of the narrow read (plan mf13, F3). */
	uint8_t *tab = NULL;
	size_t tab_len = 0;
	bool unproven = false;
	if (kind != STORE_REPAIR_NOSUBTAB && kind != STORE_REPAIR_NOSUBTAB_FRAMED) {
		unsigned shift = cs_subtab_shift(len, dev->geom.block_size);
		if (shift) {
			tab = iso_xmalloc(cs_subtab_size(len, shift));
			tab_len = cs_subtab_build(payload, len, shift, hash, tab);
			unproven = tab_len == 0;
		} else if (len > (1u << CS_SUBTAB_MIN_SHIFT) && hash != &computed) {
			iso_hash got;
			iso_hash_buf(&got, payload, len);
			unproven = !iso_hash_eq(&got, hash);
		}
	}

	cs_dev_lock(dev);
	iso_err rc;
	uint64_t started_ns = iso_now_ns();
	/* Where the operation touched the platter, so a slow one can name the region it suspects.
	 * Zero until it reaches a block: an operation refused before that has no region to blame. */
	uint64_t at_block = 0;

	/* The bytes do not hash to the digest the writer sent. Written, the record would fail
	 * every whole read from the moment it is acked, one erasure of the segment's redundancy
	 * gone until a scrub or a GET found it. Refused instead (USER 2026-10-26, the review of
	 * mf13, F4): nothing is written, an existing record of the id is left as it was, and the
	 * writer is told CORRUPT -- a gateway sends the shard once more, which heals a fault on the
	 * way here, and counts it failed if the second copy is no better. Asked before anything
	 * else, the device's own state included: a refusal is the sender's fault, whatever the
	 * device. A payload of one sub-block or less is not proven here; its first whole read is
	 * still what checks it (plan mf13). Counted under the lock, where the
	 * other counters of this function are. */
	if (unproven) {
		char hx[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
		dev->stats.subtab_unproven++;
		LOG_ERR("chunkstore: a write of chunk %s (%u bytes) is refused: its bytes do not hash "
			"to the digest the writer sent, so they were damaged on the way here or the "
			"writer's digest is wrong. A gateway sends the shard again; if this repeats "
			"for one writer, look at its memory and at the network path to this node",
			iso_hex_encode(hx, sizeof hx, id->b, CS_CHUNK_ID_LEN), len);
		rc = ISO_ERR_CORRUPT;
		goto out;
	}

	if (dev->failed) {
		rc = dev->fail_reason;
		goto out;
	}
	if (dev->read_only) {
		rc = ISO_ERR_PERM;
		goto out;
	}

	/* A retable writes over the record its read verified, or over nothing. A delete since that
	 * read (an S3 DELETE racing a ranged GET of the object) would be undone by a new record --
	 * the chunk indexed again, a delete kept for room dropped -- and a newer record needs no
	 * rewrite. A trashed one is left to cs_trash_restore: this write would end its entry
	 * without the restore mark that holds the rest of the sweep (the review of mf13, F1, F2).
	 * A delete kept for room leaves the index naming the old record, so it is asked for by
	 * name (#707). Not ISO_OK, so `out:` keeps any kept delete. */
	if (kind == STORE_RETABLE) {
		uint64_t now_blk;
		uint32_t now_len;
		if (!cs_index_get(&dev->index, id, &now_blk, &now_len) || now_blk != expect_blk ||
		    (dev->n_trash && cs_trash_has(dev, id, now_blk)) ||
		    (dev->n_dels_kept && delete_kept(dev, id))) {
			rc = ISO_ERR_AGAIN;
			goto out;
		}
	}

	/* Idempotence on content. A retried CHUNK_PUT is the common case -- a gateway that did not
	 * see an ack resends -- and rewriting the payload would cost a whole record for nothing.
	 * The same id with *different* content is refused instead of overwritten: chunk ids are
	 * content addresses in all but name, so two payloads under one id means something upstream
	 * is broken and silently accepting the second would hide it. */
	uint64_t existing_blk;
	uint32_t existing_len;
	/* A put of an id a sweep trashed (plan 28z-v): a writer -- a rebuild, a readmission -- is
	 * placing the chunk, so it is no orphan. Written anew as a restore, whose new record ends the
	 * entry for good, never taken as a duplicate that would leave the entry to expire. */
	if (!repair && dev->n_trash && cs_index_get(&dev->index, id, &existing_blk, &existing_len) &&
	    cs_trash_has(dev, id, existing_blk)) {
		kind = STORE_RESTORE;
		repair = true;
	}
	if (!repair && cs_index_get(&dev->index, id, &existing_blk, &existing_len)) {
		cs_rec_header old;
		at_block = existing_blk;
		if (cs_read_rec_header(dev, existing_blk, &old, 0) == ISO_OK) {
			if (memcmp(old.hash, hash->b, ISO_HASH_LEN) == 0) {
				dev->stats.put_duplicates++;
				/* The record that holds these bytes is the one already there, and
				 * it is what a durability check has to cover. */
				if (wseq)
					*wseq = old.wseq;
				rc = ISO_OK;
				goto out;
			}
			rc = ISO_ERR_EXISTS;
			goto out;
		}
		/* The existing record is unreadable: overwriting it is a repair, not a conflict. */
	}

	/* The filesystem under a file, before the device's own room (#206). Asked again here when
	 * the last measurement was near the line -- within CS_HOST_NEAR of it, where devices sharing
	 * the filesystem eat each other's room between ticks -- or when what has been appended since
	 * it, and this record, would reach the line by it. Far from the line a put costs nothing
	 * more; near it, a statfs; and a file allocated whole, whose line is 0, never asks. */
	if (dev->on_file && !dev->host_full) {
		uint64_t need = (uint64_t)cs_rec_blocks(len, dev->geom.block_size) *
				dev->geom.block_size;
		uint64_t line = cs_host_line(dev);
		if (line && (dev->host_avail < CS_HOST_NEAR * line ||
			     dev->host_written + need + line > dev->host_avail))
			cs_host_measure(dev, iso_now_ns());
	}
	if (dev->host_full && kind != STORE_SYSTEM) {
		dev->stats.host_refused++;
		rc = ISO_ERR_FULL;
		goto out;
	}

	/* The put line: the reserve, the victim of a collection midway counted free (plan 28m). */
	if (kind != STORE_SYSTEM && kind != STORE_CATALOG &&
	    cs_free_for_puts(dev) <= cs_segtab_reserve(&dev->segtab)) {
		rc = ISO_ERR_FULL;
		goto out;
	}

	cs_rec_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.rec_type = CS_REC_CHUNK;
	hdr.codec = (uint8_t)codec;
	hdr.codec_level = (int8_t)ISO_CLAMP(level, -128, 127);
	hdr.uncompressed_len = codec == ISO_COMPRESS_NONE ? len : (ulen ? ulen : len);
	hdr.id = *id;
	memcpy(hdr.hash, hash->b, ISO_HASH_LEN);
	hdr.written_ns = cs_clock_ns();
	if (tab_len)
		hdr.flags |= CS_REC_FLAG_SUBTAB;

	uint64_t block;
	if (framed)
		rc = cs_log_append_framed(dev, &hdr, (uint8_t *)(uintptr_t)buf, len, &block);
	else
		rc = cs_log_append_tail(dev, &hdr, payload, len, tab, tab_len, &block);
	if (rc != ISO_OK)
		goto out;
	at_block = block;

	/* A block the index cannot name (#422): past 2^32 on a narrow device, past 2^40 on one with
	 * CS_FEAT_INCOMPAT_INDEX64 (plan #422-b). Unreachable: the format refuses such a device and
	 * cs_open opens an older build's read-only. Loud if not -- a cast here indexed the chunk at
	 * another record's block -- and before any accounting moves, so nothing the index holds is
	 * touched. The record is on the device, unindexed, which replay skips the same way. */
	if (!cs_index_reaches(&dev->index, block)) {
		cs_fail(dev, ISO_ERR_RANGE, "indexing a chunk past the blocks its index can name");
		rc = ISO_ERR_RANGE;
		goto out;
	}

	/* The index only changes once the record is on the device, so a failed write leaves no
	 * entry pointing at nothing. */
	uint64_t old_blk;
	uint32_t old_len;
	if (cs_index_get(&dev->index, id, &old_blk, &old_len)) {
		uint64_t old_seg;
		if (cs_geom_seg_of_block(&dev->geom, old_blk, &old_seg))
			cs_segtab_add_live(&dev->segtab, old_seg, -(int64_t)old_len);
	}

	cs_trash_forget(dev, id); /* a newer record: a trashed copy is not the chunk any more */
	rc = cs_index_put(&dev->index, id, block, len);
	if (rc != ISO_OK) {
		/* The record is on the device but the index is at its memory cap. The chunk is not
		 * visible, and replay after a restart would make it so -- which is why the cap is a
		 * configuration limit rather than a hard one, and why the message says so. */
		LOG_WARN("chunkstore: index is at its %llu-byte limit; refusing new chunks. "
			 "Raise device.max_index_bytes or reduce the chunk count on this device.",
			 (unsigned long long)cs_index_bytes(&dev->index));
		goto out;
	}

	uint64_t seg;
	if (cs_geom_seg_of_block(&dev->geom, block, &seg))
		cs_segtab_add_live(&dev->segtab, seg, (int64_t)len);

	dev->stats.puts++;
	if (kind == STORE_REPAIR || kind == STORE_REPAIR_NOSUBTAB ||
	    kind == STORE_REPAIR_NOSUBTAB_FRAMED || kind == STORE_RETABLE || kind == STORE_SYSTEM ||
	    kind == STORE_CATALOG)
		dev->stats.repairs++;
	else if (kind == STORE_RESTORE)
		cs_trash_mark_restore(dev);
	/* `cs_log_append` stamped the header with the sequence it consumed; read under the same
	 * lock, it is this record's and no other writer's. */
	if (wseq)
		*wseq = hdr.wseq;

out:
	/* The put came after any delete of this id still waiting for room (review of #206). */
	if (rc == ISO_OK && dev->n_dels_kept)
		unkeep_delete(dev, id);
	if (at_block) {
		uint64_t now = iso_now_ns();
		cs_lat_note(&dev->lat_write, now - started_ns, now);
	}
	cs_note_latency(dev, started_ns, at_block,
			rc == ISO_OK ? cs_rec_blocks(len, dev->geom.block_size) * dev->geom.block_size
				     : 0,
			repair ? "repairing a chunk" : "writing a chunk");
	cs_dev_unlock(dev);
	free(tab);
	return rc;
}

iso_err cs_put(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
	       const iso_hash *hash, iso_compress_codec codec, int level, uint32_t ulen,
	       uint64_t *wseq)
{
	return store_chunk(dev, id, buf, len, hash, codec, level, ulen, STORE_PUT, 0, wseq);
}

iso_err cs_repair(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
		  const iso_hash *hash, iso_compress_codec codec, int level, uint32_t ulen,
		  uint64_t *wseq)
{
	return store_chunk(dev, id, buf, len, hash, codec, level, ulen, STORE_REPAIR, 0, wseq);
}

iso_err cs_repair_system(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len, uint64_t *wseq)
{
	return store_chunk(dev, id, buf, len, NULL, ISO_COMPRESS_NONE, 0, len, STORE_SYSTEM, 0, wseq);
}

iso_err cs_repair_catalog(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len, uint64_t *wseq)
{
	return store_chunk(dev, id, buf, len, NULL, ISO_COMPRESS_NONE, 0, len, STORE_CATALOG, 0, wseq);
}

iso_err cs_repair_nosubtab(cs_device *dev, const cs_chunk_id *id, const void *buf, uint32_t len,
			   const iso_hash *hash, uint64_t *wseq)
{
	return store_chunk(dev, id, buf, len, hash, ISO_COMPRESS_NONE, 0, len,
			   STORE_REPAIR_NOSUBTAB, 0, wseq);
}

iso_err cs_repair_nosubtab_framed(cs_device *dev, const cs_chunk_id *id, uint8_t *frame,
				  uint32_t len, const iso_hash *hash, uint64_t *wseq)
{
	return store_chunk(dev, id, frame, len, hash, ISO_COMPRESS_NONE, 0, len,
			   STORE_REPAIR_NOSUBTAB_FRAMED, 0, wseq);
}

/* `view` NULL: the payload copied into `buf`, which holds `*len`. Otherwise `*view` is pointed at
 * the payload where it was read, and `buf` and `len` are not used (cs_get_view). */
static iso_err get_record(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len,
			  cs_chunk_info *info, bool verify, const uint8_t **view)
{
	/* Held for the lookup and the read, and let go before the digest (plan 17i-6b). Held across
	 * the BLAKE3 and the copy as it used to be, a 512 KiB shard kept every other reader of the
	 * device asleep for ~0.77 ms, and at GET 1 MiB c32 46% of reads found it held: each client
	 * loop spent 13.6% of its time waiting here.
	 *
	 * Why the read itself stays under it: the record is then copied out while the index names
	 * it, so the bytes in this thread's buffer are the chunk as it was at that instant, and
	 * nothing that happens once the lock is let go -- GC moving the chunk and freeing the
	 * segment, the segment reopened over it, a tombstone, a repair writing a better copy -- can
	 * reach them. The answer is taken at the read, exactly as it was taken at the lock before,
	 * so it needs no re-check afterwards, and a digest mismatch is still rot in the record that
	 * was live rather than a race with any of those. The read also stays serialised with every
	 * other one on the device, which `read_rate` (a capacity, measured over busy spans that must
	 * not overlap) depends on; how deep a real disk's queue should be is 20h's question. */
	cs_dev_lock(dev);
	iso_err rc;
	uint64_t started_ns = iso_now_ns();

	uint64_t blk;

	uint32_t stored_len;
	if (!cs_index_get(&dev->index, id, &blk, &stored_len)) {
		cs_note_latency(dev, started_ns, 0, 0, "reading a chunk");
		cs_dev_unlock(dev);
		return ISO_ERR_NOTFOUND;
	}

	/* Whether a sweep trashed it (plan 28z-v): told to the caller, which decides what a read
	 * of it means. One test when nothing is trashed. */
	bool trashed = dev->n_trash && cs_trash_has(dev, id, blk);

	if (!view && *len < stored_len) {
		*len = stored_len;
		cs_note_latency(dev, started_ns, blk, 0, "reading a chunk");
		cs_dev_unlock(dev);
		return ISO_ERR_RANGE;
	}

	/* One read, not two. The header is the first bytes of the record's first block and the
	 * record read starts at that same block, so reading the header separately fetched bytes
	 * this read fetches anyway -- 2 preads where 1 does, on every chunk the cluster serves
	 * (task #90, section 10d).
	 *
	 * The length comes from the index, which is in memory and costs no IO. If the index is
	 * wrong the read is the wrong size, and the cross-check below is what catches that -- the
	 * same check, against the same two things, as when this was two reads. */
	uint64_t blocks = cs_rec_blocks(stored_len, dev->geom.block_size);
	size_t padded = (size_t)blocks * dev->geom.block_size;
	uint8_t *rec = cs_thread_buf(padded, dev->geom.block_size);

	rc = cs_io_read(dev->io, rec, padded, cs_geom_block_off(&dev->geom, blk));
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		/* Refused: the cluster reads this chunk from parity instead (plan 28x). */
		dev->stats.parity_reads++;
		cs_note_read_error(dev, rc, "reading a chunk", cs_geom_block_off(&dev->geom, blk),
				   padded, started_ns ? iso_now_ns() - started_ns : 0);
		/* Where the record lies, for the report a refused read makes (plan 9-5d-d7): the
		 * storage node names the block to the leader, and nothing else here is known. */
		if (info) {
			memset(info, 0, sizeof *info);
			info->block = blk;
		}
	}
	/* The read is what the drive did; the digest below is this machine's CPU, and a slow one
	 * must not be taken for a weak sector. */
	uint64_t read_done = iso_now_ns();
	cs_lat_note(&dev->lat_read, read_done - started_ns, read_done);
	/*
	 * Judged against the read's own size: under an absolute line one healthy disk's 2 MiB shard
	 * read would mark the device for CS_READ_SLOW_HOLD_NS, and a marked device's own GETs past
	 * its worker's bound are refused (review F1 of plan 28-d15-3a).
	 */
	if (read_done - started_ns >= cs_read_slow_line_ns(padded))
		atomic_store_explicit(&dev->read_slow_at, read_done, memory_order_relaxed);
	cs_note_latency(dev, started_ns, blk, rc == ISO_OK ? padded : 0, "reading a chunk");
	cs_dev_unlock(dev);
	if (rc != ISO_OK)
		return rc;

	/* From here the bytes are this thread's alone. */
	bool corrupt = false;
	uint32_t served = 0;
	cs_rec_header hdr;
	rc = cs_parse_rec_header(dev, blk, rec, &hdr, 0);
	if (rc != ISO_OK) {
		/* A header that does not validate is corruption; a read the disk refused was
		 * counted as such by the read itself, and is not. */
		corrupt = rc == ISO_ERR_CORRUPT;
	} else if (!cs_chunk_id_eq(&hdr.id, id) || hdr.payload_len != stored_len) {
		/* The index and the record disagree: the index is stale or the record is not the
		 * one it names. Either way this is corruption, not a miss. */
		corrupt = true;
		rc = ISO_ERR_CORRUPT;
	} else {
		/* Verify before returning. This is the bottom layer of the three checksums in
		 * section 9a, and the only one that can catch bitrot in a payload the reader has not
		 * seen before -- unless the reader checks the bytes end to end itself, and has said
		 * so (`cs_get_info_unverified`, PLAN 17i-6a (b)). */
		bool rotten = false;
		if (verify) {
			iso_hash got;
			iso_hash_buf(&got, rec + CS_REC_HDR_SIZE, hdr.payload_len);
			rotten = memcmp(got.b, hdr.hash, ISO_HASH_LEN) != 0;
		}
		if (rotten) {
			char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
			LOG_WARN("chunkstore: chunk %s at block %" PRIu64 " failed its digest; reporting it "
				 "corrupt so the reader can rebuild it from parity",
				 iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN), blk);
			corrupt = true;
			rc = ISO_ERR_CORRUPT;
		} else {
			if (view) {
				*view = rec + CS_REC_HDR_SIZE;
			} else {
				memcpy(buf, rec + CS_REC_HDR_SIZE, hdr.payload_len);
				*len = hdr.payload_len;
			}
			served = hdr.payload_len;
			if (info) {
				memset(info, 0, sizeof *info);
				info->len = hdr.payload_len;
				info->ulen = hdr.uncompressed_len;
				info->codec = hdr.codec;
				info->level = hdr.codec_level;
				memcpy(info->hash.b, hdr.hash, ISO_HASH_LEN);
				info->written_ns = hdr.written_ns;
				info->block = blk;
				info->wseq = hdr.wseq;
				info->trashed = trashed;
			}
		}
	}

	/* What the outcome decides. A served read is counted without the lock: taking it back only
	 * to add to a counter would make this reader wait out whatever read holds it now. Damage is
	 * rare, and is counted under it with the rest of the device's corruption. */
	if (rc == ISO_OK) {
		atomic_fetch_add_explicit(&dev->gets_served, 1, memory_order_relaxed);
		atomic_fetch_add_explicit(&dev->bytes_served, served, memory_order_relaxed);
	} else if (corrupt) {
		cs_dev_lock(dev);
		dev->stats.corrupt_reads++;
		cs_dev_unlock(dev);
	}
	return rc;
}

iso_err cs_get_info(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len,
		    cs_chunk_info *info)
{
	return get_record(dev, id, buf, len, info, true, NULL);
}

iso_err cs_get_info_unverified(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len,
			       cs_chunk_info *info)
{
	return get_record(dev, id, buf, len, info, false, NULL);
}

iso_err cs_get_view(cs_device *dev, const cs_chunk_id *id, bool verify, const uint8_t **payload,
		    cs_chunk_info *info)
{
	ISO_ASSERT(payload && info);
	*payload = NULL;
	return get_record(dev, id, NULL, NULL, info, verify, payload);
}

/* One piece of a ranged read: blocks [from, to) of the record at `blk` into `rec` at their own
 * offsets. Caller holds dev->lock. A refusal is accounted as get_record accounts one. */
static iso_err range_read_blocks(cs_device *dev, uint64_t blk, uint8_t *rec, uint64_t from,
				 uint64_t to, uint64_t started_ns, uint64_t *bytes,
				 cs_chunk_info *info)
{
	if (from >= to)
		return ISO_OK;
	uint32_t bs = dev->geom.block_size;
	size_t n = (size_t)(to - from) * bs;
	uint64_t at = cs_geom_block_off(&dev->geom, blk) + from * bs;
	iso_err rc = cs_io_read(dev->io, rec + from * bs, n, at);
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		dev->stats.parity_reads++;
		cs_note_read_error(dev, rc, "reading a chunk", at, n,
				   started_ns ? iso_now_ns() - started_ns : 0);
		memset(info, 0, sizeof *info);
		info->block = blk;
		return rc;
	}
	*bytes += n;
	return ISO_OK;
}

/*
 * cs_get_range_view
 *		Payload bytes [off, off + len) of a chunk, verified, reading only the blocks they need.
 *
 * On ISO_OK `*view` points at payload byte `off` in this thread's read buffer, valid until the
 * thread's next chunk store read, and `info` is filled as cs_get_view fills it (`info->len` is
 * the whole payload's length, `info->hash` the whole payload's digest). ISO_ERR_RANGE when the
 * range is past the payload, with `info->len` set to its length; ISO_ERR_NOTFOUND, ISO_ERR_IO
 * and ISO_ERR_CORRUPT as cs_get_view. Takes and drops dev->lock; call it without it.
 *
 * A record with a sub-block table (plan 2055 mf13, cs_subtab.c) is read as its header block,
 * its last block -- where the table is -- and the blocks holding the sub-blocks the range
 * covers, all under the lock as get_record reads, so the image is the record as the index named
 * it at one instant. The table must reduce to the header's hash and each covering sub-block must
 * be the table's (cs_subtab_check): the bytes served are then exactly as proven as a whole read
 * would have proven them. Anything else is read whole by get_record with the full verify:
 * a record without a table (counted `range_whole`, not damage), and a range whose check failed
 * (`range_fallbacks`), whose whole read then decides -- CORRUPT and the usual damage path when
 * the payload is wrong; the payload served when only the table is (`subtab_bad`), with
 * `info->retable` set so that the caller, once it has answered, has cs_retable write the record
 * again with a good table and the next range is narrow again. Nothing is written here: a write
 * would make the reader wait on it, and the bytes served are in this thread's read buffer.
 * `info->retable` is never set for a trashed record, whose cs_trash_restore rewrites it.
 *
 * NOTE: a ranged read no longer reads the bytes outside its range, so it no longer finds rot
 * there; the scrub and the whole reads do (src/chunkstore/README).
 */
iso_err cs_get_range_view(cs_device *dev, const cs_chunk_id *id, uint32_t off, uint32_t len,
			  const uint8_t **view, cs_chunk_info *info)
{
	ISO_ASSERT(view && info);
	*view = NULL;
	uint32_t bs = dev->geom.block_size;
	const uint8_t *p = NULL;
	iso_err rc;
	char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];

	cs_dev_lock(dev);
	uint64_t started_ns = iso_now_ns();
	uint64_t blk;
	uint32_t stored_len;
	if (!cs_index_get(&dev->index, id, &blk, &stored_len)) {
		cs_note_latency(dev, started_ns, 0, 0, "reading a chunk");
		cs_dev_unlock(dev);
		return ISO_ERR_NOTFOUND;
	}
	/* 64-bit: both are a client's u32s, and their sum is not. */
	if ((uint64_t)off + len > stored_len) {
		cs_note_latency(dev, started_ns, blk, 0, "reading a chunk");
		cs_dev_unlock(dev);
		memset(info, 0, sizeof *info);
		info->len = stored_len;
		return ISO_ERR_RANGE;
	}
	uint64_t blocks = cs_rec_blocks(stored_len, bs);
	/* Three blocks or fewer: the header and the last are read anyway, so a range saves at
	 * most one block, not worth a second and third pread. A range of half the payload or
	 * more saves at most half the bytes and costs three preads for one; measured on a 1 MiB
	 * shard under O_DIRECT, the whole MiB by the table took half again as long as one whole
	 * read, and its hashing is the same. An empty range has nothing to check a table
	 * against. All are read whole as before. */
	if (len == 0 || blocks <= 3 || (uint64_t)len * 2 >= stored_len) {
		dev->stats.range_whole++;
		cs_dev_unlock(dev);
		goto whole;
	}

	size_t padded = (size_t)blocks * bs;
	uint8_t *rec = cs_thread_buf(padded, bs);
	uint64_t bytes = 0;
	rc = range_read_blocks(dev, blk, rec, 0, 1, started_ns, &bytes, info);
	if (rc == ISO_OK)
		rc = range_read_blocks(dev, blk, rec, blocks - 1, blocks, started_ns, &bytes, info);

	/* The header and the table decide, here under the lock, which other blocks are read. A
	 * header that does not validate or does not name this chunk is left to the whole read,
	 * which reports it exactly as it always has. */
	cs_rec_header hdr;
	unsigned shift = 0;
	uint32_t count = 0;
	const uint8_t *tail = rec + CS_REC_HDR_SIZE + stored_len;
	bool flagged = rc == ISO_OK && cs_parse_rec_header(dev, blk, rec, &hdr, 0) == ISO_OK &&
		       cs_chunk_id_eq(&hdr.id, id) && hdr.payload_len == stored_len &&
		       (hdr.flags & CS_REC_FLAG_SUBTAB);
	size_t tail_avail = padded - CS_REC_HDR_SIZE - stored_len;
	bool table = flagged && cs_subtab_parse(tail, tail_avail, stored_len, &shift, &count);
	/* Flagged, its magic there, and refused: a table rot reached (its crc or a field), which
	 * the whole read below tells from a damaged record. Flagged with no magic is a record a
	 * build before mf13 moved, header and all, without its padding: no table, not damage. */
	bool damaged = flagged && !table && tail_avail >= 4 && memcmp(tail, CS_SUBTAB_MAGIC, 4) == 0;
	if (table) {
		uint64_t first = ((uint64_t)off >> shift) << shift;
		uint64_t end = ((((uint64_t)off + len - 1) >> shift) + 1) << shift;
		if (end > stored_len)
			end = stored_len;
		uint64_t b0 = (CS_REC_HDR_SIZE + first) / bs;
		uint64_t b1 = (CS_REC_HDR_SIZE + end + bs - 1) / bs;
		rc = range_read_blocks(dev, blk, rec, ISO_MAX(b0, 1), ISO_MIN(b1, blocks - 1),
				       started_ns, &bytes, info);
		dev->stats.range_reads++;
	} else if (damaged) {
		/* A read as well as a fallback, as a failed check is: the table series on /metrics
		 * is reads less fallbacks, and a counter must never go down. */
		dev->stats.range_reads++;
		dev->stats.range_fallbacks++;
	} else if (rc == ISO_OK) {
		dev->stats.range_whole++;
	}
	bool trashed = dev->n_trash && cs_trash_has(dev, id, blk);
	uint64_t read_done = iso_now_ns();
	if (rc == ISO_OK)
		cs_lat_note(&dev->lat_read, read_done - started_ns, read_done);
	cs_note_latency(dev, started_ns, blk, bytes, "reading a chunk");
	cs_dev_unlock(dev);
	if (rc != ISO_OK)
		return rc;
	cs_subtab_verdict v = CS_SUBTAB_TABLE_BAD;
	if (damaged)
		goto fallback;
	if (!table)
		goto whole;

	/* From here the bytes are this thread's alone. */
	iso_hash want;
	memcpy(want.b, hdr.hash, ISO_HASH_LEN);
	v = cs_subtab_check(tail, count, shift, rec + CS_REC_HDR_SIZE, stored_len, &want, off,
			    len);
	if (v == CS_SUBTAB_OK) {
		*view = rec + CS_REC_HDR_SIZE + off;
		memset(info, 0, sizeof *info);
		info->len = hdr.payload_len;
		info->ulen = hdr.uncompressed_len;
		info->codec = hdr.codec;
		info->level = hdr.codec_level;
		info->hash = want;
		info->written_ns = hdr.written_ns;
		info->block = blk;
		info->wseq = hdr.wseq;
		info->trashed = trashed;
		atomic_fetch_add_explicit(&dev->gets_served, 1, memory_order_relaxed);
		atomic_fetch_add_explicit(&dev->bytes_served, len, memory_order_relaxed);
		return ISO_OK;
	}

	cs_dev_lock(dev);
	dev->stats.range_fallbacks++;
	cs_dev_unlock(dev);

fallback:
	/* The table and the bytes disagree, or the table is damaged. Which one is wrong is not
	 * known from here, and nothing is served on the table's word: the whole record is read
	 * again and verified whole. */
	LOG_WARN("chunkstore: chunk %s at block %llu failed its %s check on a ranged read; reading "
		 "it whole to tell a damaged record from a damaged table",
		 iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN), (unsigned long long)blk,
		 v == CS_SUBTAB_TABLE_BAD ? "sub-block table" : "sub-block");
	rc = get_record(dev, id, NULL, NULL, info, true, &p);
	if (rc != ISO_OK)
		return rc;
	if (v == CS_SUBTAB_TABLE_BAD) {
		/* The payload is right and its table is not. The rewrite is the caller's, after it
		 * has answered (cs_retable), so that no reader waits on a write. A trashed record is
		 * rewritten by cs_trash_restore, with a fresh table and the restore mark; a retable
		 * would end its entry without that mark (the review of mf13, F1). */
		cs_dev_lock(dev);
		dev->stats.subtab_bad++;
		cs_dev_unlock(dev);
		info->retable = !info->trashed;
	}
	goto served;

whole:
	rc = get_record(dev, id, NULL, NULL, info, true, &p);
	if (rc != ISO_OK)
		return rc;
served:
	/* The index may have named another copy by the time the whole read took the lock. */
	if ((uint64_t)off + len > info->len)
		return ISO_ERR_RANGE;
	*view = p + off;
	return ISO_OK;
}

iso_err cs_read_range_view_direct(cs_device *dev, const cs_chunk_id *id, uint32_t off,
				  uint32_t len, const uint8_t **view_out, cs_chunk_info *info)
{
	ISO_ASSERT(dev && id && view_out && info);
	*view_out = NULL;
	uint32_t bs = dev->geom.block_size;
	uint64_t blk = 0;
	uint32_t stored_len = 0;
	uint64_t seg = 0;

	cs_dev_lock(dev);
	if (!cs_index_get(&dev->index, id, &blk, &stored_len)) {
		cs_dev_unlock(dev);
		return ISO_ERR_NOTFOUND;
	}
	if ((uint64_t)off + len > stored_len) {
		cs_dev_unlock(dev);
		memset(info, 0, sizeof *info);
		info->len = stored_len;
		info->block = blk;
		return ISO_ERR_RANGE;
	}
	bool pinned = false;
	if (dev->seg_readers && cs_geom_seg_of_block(&dev->geom, blk, &seg) &&
	    seg < dev->segtab.count) {
		atomic_fetch_add_explicit(&dev->seg_readers[seg], 1, memory_order_acq_rel);
		pinned = true;
	}
	cs_dev_unlock(dev);

	iso_err rc = ISO_OK;
	const uint8_t *vptr = NULL;
	if (len > 0) {
		uint64_t byte_off = cs_geom_block_off(&dev->geom, blk) + CS_REC_HDR_SIZE + off;
		uint64_t align_mask = (uint64_t)bs - 1;
		uint64_t align_start = byte_off & ~align_mask;
		uint64_t align_end = (byte_off + len + align_mask) & ~align_mask;
		size_t align_len = (size_t)(align_end - align_start);
		uint8_t *buf = cs_thread_buf(align_len, bs);
		if (!buf) {
			rc = ISO_ERR_NOMEM;
		} else {
			rc = dev->io->ops->read(dev->io, buf, align_len, align_start);
			if (rc == ISO_OK)
				vptr = buf + (byte_off - align_start);
		}
	}

	if (pinned)
		atomic_fetch_sub_explicit(&dev->seg_readers[seg], 1, memory_order_release);

	if (rc == ISO_OK) {
		*view_out = vptr;
		memset(info, 0, sizeof *info);
		info->len = stored_len;
		info->block = blk;
		atomic_fetch_add_explicit(&dev->gets_served, 1, memory_order_relaxed);
		atomic_fetch_add_explicit(&dev->bytes_served, len, memory_order_relaxed);
	}
	return rc;
}

iso_err cs_read_range_direct(cs_device *dev, const cs_chunk_id *id, uint32_t off, uint32_t len,
			     void *dst, cs_chunk_info *info)
{
	const uint8_t *v = NULL;
	iso_err rc = cs_read_range_view_direct(dev, id, off, len, &v, info);
	if (rc == ISO_OK && len > 0)
		memcpy(dst, v, len);
	return rc;
}

/*
 * cs_retable
 *		Write a chunk anew with a good sub-block table, after a ranged read found its table bad.
 *
 * `block` is `info->block` from the cs_get_range_view that set `info->retable`. The record is
 * read whole and verified again into a buffer of its own, and written as a repair only if the
 * index still names `block`, no sweep has trashed it and no delete of it waits for room to write
 * its tombstone (#707) -- compared under dev->lock in store_chunk, in the same hold that
 * indexes the new record. A delete, a newer write or a collection since the read leaves the
 * device as it is: the rewrite would otherwise index a deleted chunk again and drop a delete kept
 * for room (the review of mf13, F2). Returns ISO_OK when the record
 * was rewritten or there was nothing to rewrite; any other error is the read's or the write's,
 * logged here, and costs nothing but narrowness: the next ranged read falls back and asks again.
 * Takes and drops dev->lock; call it without it, from the thread that read, after the bytes the
 * range view served are no longer needed (it reads through the same thread buffer). Nothing is
 * synced: the old record stays readable until a collection, which flushes before it frees.
 */
iso_err cs_retable(cs_device *dev, const cs_chunk_id *id, uint64_t block)
{
	/* The length only. Whether the index still names `block` is store_chunk's question, under
	 * the lock, where the answer cannot change before the new record is indexed; a retable is
	 * rare enough that a read wasted on a moved record costs nothing. */
	cs_dev_lock(dev);
	uint64_t blk;
	uint32_t len = 0;
	bool there = cs_index_get(&dev->index, id, &blk, &len);
	cs_dev_unlock(dev);
	if (!there)
		return ISO_OK;
	uint32_t got = len;
	uint8_t *buf = iso_xmalloc(len ? len : 1);
	cs_chunk_info info;
	memset(&info, 0, sizeof info);
	iso_err rc = get_record(dev, id, buf, &got, &info, true, NULL);
	if (rc == ISO_OK)
		rc = store_chunk(dev, id, buf, got, &info.hash, (iso_compress_codec)info.codec,
				 info.level, info.ulen, STORE_RETABLE, block, NULL);
	free(buf);
	/* Moved, deleted or trashed meanwhile, or written anew at another length (the read's
	 * ISO_ERR_RANGE): nothing to rewrite. */
	if (rc == ISO_ERR_AGAIN || rc == ISO_ERR_NOTFOUND || rc == ISO_ERR_RANGE)
		return ISO_OK;
	if (rc != ISO_OK) {
		char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
		LOG_WARN("chunkstore: chunk %s keeps its damaged sub-block table: rewriting it failed "
			 "(%s); its ranged reads are read whole until it is rewritten",
			 iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN), iso_strerr(rc));
	}
	return rc;
}

iso_err cs_get(cs_device *dev, const cs_chunk_id *id, void *buf, uint32_t *len)
{
	return cs_get_info(dev, id, buf, len, NULL);
}

iso_err cs_stat_chunk(cs_device *dev, const cs_chunk_id *id, cs_chunk_info *out)
{
	cs_dev_lock(dev);
	iso_err rc;

	uint64_t blk;

	uint32_t len;
	if (!cs_index_get(&dev->index, id, &blk, &len)) {
		rc = ISO_ERR_NOTFOUND;
		goto done;
	}

	cs_rec_header hdr;
	rc = cs_read_rec_header(dev, blk, &hdr, 0);
	if (rc != ISO_OK)
		goto done;

	memset(out, 0, sizeof *out);
	out->len = hdr.payload_len;
	out->ulen = hdr.uncompressed_len;
	out->codec = hdr.codec;
	out->level = hdr.codec_level;
	memcpy(out->hash.b, hdr.hash, ISO_HASH_LEN);
	out->written_ns = hdr.written_ns;
	out->block = blk;
	out->wseq = hdr.wseq;
	out->trashed = dev->n_trash && cs_trash_has(dev, id, blk);
	rc = ISO_OK;

done:
	cs_dev_unlock(dev);
	return rc;
}

bool cs_exists(cs_device *dev, const cs_chunk_id *id)
{
	cs_dev_lock(dev);
	bool found = cs_index_get(&dev->index, id, NULL, NULL);
	cs_dev_unlock(dev);
	return found;
}

/* Append one tombstone covering `n` ids, and drop them from the index. */
static iso_err write_tomb(cs_device *dev, const cs_chunk_id *ids, uint32_t n, size_t *removed)
{
	if (n == 0)
		return ISO_OK;

	uint32_t payload_len = n * CS_CHUNK_ID_LEN;
	iso_err rc = cs_iobuf_reserve(dev, CS_REC_HDR_SIZE + payload_len);
	if (rc != ISO_OK)
		return rc;

	/* Build the payload separately from the log buffer, since cs_log_append owns that. */
	uint8_t *payload = iso_xmalloc(payload_len);
	for (uint32_t i = 0; i < n; i++)
		memcpy(payload + (size_t)i * CS_CHUNK_ID_LEN, ids[i].b, CS_CHUNK_ID_LEN);

	cs_rec_header hdr;
	memset(&hdr, 0, sizeof hdr);
	cs_magic_set(hdr.magic, CS_REC_MAGIC, 4);
	hdr.hdr_version = CS_FORMAT_VERSION;
	hdr.rec_type = CS_REC_TOMB;
	hdr.codec = ISO_COMPRESS_NONE;
	hdr.uncompressed_len = payload_len;
	hdr.written_ns = cs_clock_ns();
	iso_hash h;
	iso_hash_buf(&h, payload, payload_len);
	memcpy(hdr.hash, h.b, ISO_HASH_LEN);

	rc = cs_log_append(dev, &hdr, payload, payload_len, NULL);
	free(payload);
	if (rc != ISO_OK)
		return rc;

	/* The index changes only after the tombstone is on the device, so a crash between the two
	 * leaves the chunk present rather than lost. */
	for (uint32_t i = 0; i < n; i++) {
		uint64_t blk;
		uint32_t len;
		if (!cs_index_get(&dev->index, &ids[i], &blk, &len))
			continue;
		uint64_t seg;
		if (cs_geom_seg_of_block(&dev->geom, blk, &seg))
			cs_segtab_add_live(&dev->segtab, seg, -(int64_t)len);
		cs_trash_forget(dev, &ids[i]);
		cs_index_del(&dev->index, &ids[i]);
		dev->stats.deletes++;
		if (removed)
			(*removed)++;
	}
	return ISO_OK;
}

/* Keep deletes whose tombstone was refused for room, to be written once there is (cs.h,
 * cs_host_check). Only ids the device still holds; past CS_DELETES_KEPT_MAX they are counted and
 * left to the orphan sweep, said once per episode. */
static void keep_deletes(cs_device *dev, const cs_chunk_id *ids, size_t n)
{
	for (size_t i = 0; i < n; i++) {
		if (!cs_index_get(&dev->index, &ids[i], NULL, NULL))
			continue;
		if (dev->n_dels_kept == CS_DELETES_KEPT_MAX) {
			/* Said at the first and then at every power of two, as slow operations are:
			 * the count is what to watch, not a line per delete. */
			uint64_t unkept = ++dev->stats.deletes_unkept;
			if ((unkept & (unkept - 1)) == 0) {
				char uuid[ISO_UUID_STR_LEN];
				LOG_WARN("chunkstore %s: %u deletes already wait for room to write their "
					 "tombstones, so %llu more were left to the orphan sweep, which "
					 "removes their chunks a day after their objects went. Free space "
					 "on the filesystem holding this device",
					 iso_uuid_format(uuid, &dev->geom.dev_uuid), CS_DELETES_KEPT_MAX,
					 (unsigned long long)unkept);
			}
			continue;
		}
		if (dev->n_dels_kept == dev->dels_kept_cap) {
			uint32_t cap = dev->dels_kept_cap ? dev->dels_kept_cap * 2 : 64;
			if (cap > CS_DELETES_KEPT_MAX)
				cap = CS_DELETES_KEPT_MAX;
			dev->dels_kept = iso_xrealloc(dev->dels_kept, (size_t)cap * sizeof *dev->dels_kept);
			dev->dels_kept_cap = cap;
		}
		dev->dels_kept[dev->n_dels_kept++] = ids[i];
		dev->stats.deletes_deferred++;
	}
}

/* Whether a delete of `id` waits for room to write its tombstone. Caller holds dev->lock. */
static bool delete_kept(const cs_device *dev, const cs_chunk_id *id)
{
	for (uint32_t i = 0; i < dev->n_dels_kept; i++)
		if (memcmp(dev->dels_kept[i].b, id->b, CS_CHUNK_ID_LEN) == 0)
			return true;
	return false;
}

/* A put of an id whose delete is kept: the put came after the delete, so the delete is done with
 * -- applied now, it would remove the chunk just written. */
static void unkeep_delete(cs_device *dev, const cs_chunk_id *id)
{
	for (uint32_t i = 0; i < dev->n_dels_kept; i++) {
		if (memcmp(dev->dels_kept[i].b, id->b, CS_CHUNK_ID_LEN) != 0)
			continue;
		dev->dels_kept[i] = dev->dels_kept[--dev->n_dels_kept];
		i--;
	}
}

/* Write the tombstones of the deletes kept, as many as there is room for. On a file, only when the
 * last measurement shows room for them and a segment header beside them: a filesystem still full
 * would refuse them again, and each refusal is a write. Those it cannot write stay kept. */
static void write_kept_deletes(cs_device *dev)
{
	if (!dev->n_dels_kept || dev->failed || dev->read_only)
		return;
	uint32_t bs = dev->geom.block_size;
	uint32_t per = cs_tomb_capacity(bs);
	uint64_t need = ((uint64_t)ISO_DIV_UP(dev->n_dels_kept, per) + 1) * bs;
	if (dev->on_file && dev->host_avail < need)
		return;
	uint32_t done = 0;
	size_t removed = 0;
	while (done < dev->n_dels_kept) {
		uint32_t take = ISO_MIN(per, dev->n_dels_kept - done);
		if (write_tomb(dev, dev->dels_kept + done, take, &removed) != ISO_OK)
			break;
		done += take;
	}
	if (!done)
		return;
	memmove(dev->dels_kept, dev->dels_kept + done,
		(size_t)(dev->n_dels_kept - done) * sizeof *dev->dels_kept);
	dev->n_dels_kept -= done;
	char uuid[ISO_UUID_STR_LEN];
	LOG_INFO("chunkstore %s: wrote %u deletes that waited for room (%zu chunks removed); %u "
		 "still wait",
		 iso_uuid_format(uuid, &dev->geom.dev_uuid), done, removed, dev->n_dels_kept);
}

iso_err cs_delete(cs_device *dev, const cs_chunk_id *id)
{
	cs_dev_lock(dev);
	iso_err rc;

	if (dev->failed) {
		rc = dev->fail_reason;
	} else if (dev->read_only) {
		rc = ISO_ERR_PERM;
	} else if (!cs_index_get(&dev->index, id, NULL, NULL)) {
		rc = ISO_ERR_NOTFOUND;
	} else {
		rc = write_tomb(dev, id, 1, NULL);
		/* No room for the tombstone: kept to be written once there is (review of #206). A
		 * delete asked again and written now waits no more: one left kept would keep the
		 * collector taking any gain at the put line (cs_segtab_gc_worth, #609). */
		if (rc == ISO_ERR_FULL && !dev->failed)
			keep_deletes(dev, id, 1);
		else if (rc == ISO_OK && dev->n_dels_kept)
			unkeep_delete(dev, id);
	}

	cs_dev_unlock(dev);
	return rc;
}

iso_err cs_delete_batch(cs_device *dev, const cs_chunk_id *ids, size_t n, size_t *removed)
{
	if (removed)
		*removed = 0;

	cs_dev_lock(dev);
	iso_err rc = ISO_OK;

	if (dev->failed)
		rc = dev->fail_reason;
	else if (dev->read_only)
		rc = ISO_ERR_PERM;

	if (rc == ISO_OK) {
		/* One tombstone per block's worth of ids, so a batch of ten thousand deletes costs
		 * a few records rather than ten thousand. */
		uint32_t per_record = cs_tomb_capacity(dev->geom.block_size);
		size_t done = 0;
		while (done < n && rc == ISO_OK) {
			uint32_t take = (uint32_t)ISO_MIN((size_t)per_record, n - done);
			rc = write_tomb(dev, ids + done, take, removed);
			if (rc == ISO_OK)
				done += take;
		}
		/* What had no room is kept, as `cs_delete` keeps it (review of #206). */
		if (rc == ISO_ERR_FULL && !dev->failed)
			keep_deletes(dev, ids + done, n - done);
	}

	cs_dev_unlock(dev);
	return rc;
}

/* ------------------------------------------------------------------ the chunk store's clock */

#ifdef ISO_DEBUG
/* How far behind the system's clock every device in this process reads its own: a test's, set
 * before the devices take writes; relaxed, as nothing is ordered by it. */
static _Atomic uint64_t test_clock_behind_ns;
#endif

/*
 * cs_clock_ns
 *		The wall clock a chunk's age is stamped and read on, in nanoseconds.
 *
 * One clock for both ends of an age: a record's `written_ns`, a trash entry's `trashed_ns` and
 * the `now` each is measured to on this node all come from here, so that an age is the device's
 * own whoever asks (plan 28z-vii addendum). The system's realtime clock, less a debug build's
 * test offset; never below 0.
 */
uint64_t cs_clock_ns(void)
{
	uint64_t now = iso_realtime_ns();
#ifdef ISO_DEBUG
	uint64_t behind = atomic_load_explicit(&test_clock_behind_ns, memory_order_relaxed);
	now = now > behind ? now - behind : 0;
#endif
	return now;
}

/*
 * cs_test_set_clock_behind
 *		Move this process's chunk store clock `ns` behind the system's (debug builds only).
 */
void cs_test_set_clock_behind(uint64_t ns)
{
#ifdef ISO_DEBUG
	atomic_store_explicit(&test_clock_behind_ns, ns, memory_order_relaxed);
#else
	(void)ns;
#endif
}

/* ------------------------------------------------------------------ the trash (plan 28z-v) */

iso_err cs_trash(cs_device *dev, const cs_chunk_id *ids, const uint64_t *blocks, size_t n,
		 uint64_t grace_ns, size_t *trashed, size_t *moved)
{
	if (trashed)
		*trashed = 0;
	if (moved)
		*moved = 0;
	cs_dev_lock(dev);
	iso_err rc = ISO_OK;
	if (dev->failed) {
		rc = dev->fail_reason;
	} else if (dev->read_only) {
		rc = ISO_ERR_PERM;
	} else {
		size_t t = cs_trash_add_locked(dev, ids, blocks, n, cs_clock_ns(), grace_ns, moved);
		if (trashed)
			*trashed = t;
	}
	cs_dev_unlock(dev);
	return rc;
}

bool cs_trashed(cs_device *dev, const cs_chunk_id *id)
{
	cs_dev_lock(dev);
	uint64_t blk;
	uint32_t len;
	bool t = dev->n_trash && cs_index_get(&dev->index, id, &blk, &len) &&
		 cs_trash_has(dev, id, blk);
	cs_dev_unlock(dev);
	return t;
}

/* The fallback of a restore whose rewrite did not happen: the entry goes, and a checkpoint
 * without it is written now. Until one is durable the entry is gone from memory only -- nothing
 * expires it in this mount -- and the maintenance thread keeps trying to save the table; the
 * residual window is a crash before any checkpoint lands, which brings the entry back.
 * NOTE: written even while the filesystem is full (the refused rewrite has usually just set
 * host_full): it keeps a chunk a read proved live and the mark that holds the rest of its sweep,
 * which is worth the host reserve; it happens once per wrong sweep read, not on a timer. */
static iso_err restore_by_checkpoint(cs_device *dev, const cs_chunk_id *id, iso_err why)
{
	cs_dev_lock(dev);
	cs_trash_forget(dev, id);
	cs_trash_mark_restore(dev); /* the checkpoint carries the mark */
	iso_err rc = dev->read_only ? ISO_ERR_PERM : cs_ckpt_write(dev);
	cs_dev_unlock(dev);
	char idhex[ISO_HEX_SIZE(CS_CHUNK_ID_LEN)];
	LOG_WARN("chunkstore: a trashed chunk %s was read but could not be rewritten (%s); its entry "
		 "is dropped %s",
		 iso_hex_encode(idhex, sizeof idhex, id->b, CS_CHUNK_ID_LEN), iso_strerr(why),
		 rc == ISO_OK ? "and a checkpoint without it is durable"
			      : "in memory only, the checkpoint failing too: run `isopool sweep -u` "
				"for the device once it has room");
	return rc;
}

iso_err cs_trash_restore(cs_device *dev, const cs_chunk_id *id, bool *was)
{
	*was = false;
	cs_dev_lock(dev);
	uint64_t blk;
	uint32_t len;
	bool trashed = dev->n_trash && cs_index_get(&dev->index, id, &blk, &len) &&
		       cs_trash_has(dev, id, blk);
	cs_dev_unlock(dev);
	if (!trashed)
		return ISO_OK;
	*was = true;

	/* The record's bytes as they lie, its codec and digest kept: a new record of the same chunk,
	 * which moves the index and so ends the entry (store_chunk's cs_trash_forget). */
	uint8_t *buf = iso_xmalloc(len ? len : 1);
	uint32_t got = len;
	cs_chunk_info info;
	memset(&info, 0, sizeof info);
	iso_err rc = get_record(dev, id, buf, &got, &info, true, NULL);
	uint64_t wseq = 0;
	if (rc == ISO_OK)
		rc = store_chunk(dev, id, buf, got, &info.hash, (iso_compress_codec)info.codec,
				 info.level, info.ulen, STORE_RESTORE, 0, &wseq);
	free(buf);
	if (rc == ISO_OK) {
		uint64_t durable = 0;
		rc = cs_sync(dev, &durable);
		if (rc == ISO_OK && durable < wseq)
			rc = ISO_ERR_IO;
	}
	if (rc == ISO_ERR_NOTFOUND)
		return ISO_OK; /* deleted meanwhile: nothing left to keep */
	if (rc != ISO_OK)
		return restore_by_checkpoint(dev, id, rc);
	return ISO_OK;
}

iso_err cs_untrash(cs_device *dev, size_t *dropped)
{
	cs_dev_lock(dev);
	if (dropped)
		*dropped = dev->n_trash;
	cs_trash_clear(dev);
	iso_err rc;
	if (dev->failed)
		rc = dev->fail_reason;
	else if (dev->read_only)
		rc = ISO_ERR_PERM;
	else
		rc = cs_ckpt_write(dev);
	/* Twice: the roots alternate, and the other slot still holds the entries until it is
	 * written over. Even while the filesystem is full: the operator asked to keep every chunk a
	 * sweep left here, and the table is already empty in memory, so nothing expires meanwhile
	 * and a refusal is answered (ISO_ERR_FULL) for `-u` to be asked again once there is room. */
	if (rc == ISO_OK)
		rc = cs_ckpt_write(dev);
	cs_dev_unlock(dev);
	return rc;
}

iso_err cs_trash_due(cs_device *dev, uint64_t now_ns, cs_trash_due_entry *out, size_t max,
		     size_t *n, bool *held)
{
	*n = 0;
	if (held)
		*held = false;
	cs_dev_lock(dev);
	iso_err rc = ISO_OK;
	if (dev->failed)
		rc = dev->fail_reason;
	else if (dev->read_only)
		rc = ISO_ERR_PERM;
	else if (dev->stats.trash_restored != 0) {
		if (held)
			*held = true;
	} else
		*n = cs_trash_ask_locked(dev, now_ns, out, max);
	cs_dev_unlock(dev);
	return rc;
}

/* Delete `n` confirmed ids as one tombstone, the device lock held. A tombstone the filesystem has
 * no room for keeps the deletes for later, as any delete (cs_host_check): confirmed, they owe
 * nothing more to the leader. */
static iso_err free_confirmed(cs_device *dev, const cs_chunk_id *ids, size_t n, size_t *freed)
{
	size_t removed = 0;
	iso_err rc = write_tomb(dev, ids, (uint32_t)n, &removed);
	if (rc == ISO_ERR_FULL && !dev->failed) {
		for (size_t i = 0; i < n; i++)
			cs_trash_forget(dev, &ids[i]);
		keep_deletes(dev, ids, n);
		rc = ISO_OK;
	}
	dev->stats.trash_expired += removed;
	dev->trash_due -= ISO_MIN(dev->trash_due, (uint64_t)removed);
	/* The walk that counted these ended its cycle with its recount a minute off
	 * (CS_TRASH_RECOUNT_NS), and an entry not yet due then -- a second batch of the same sweep,
	 * its young re-check's -- is counted by nothing before it: with trash_due at 0 the report
	 * says nothing is due and no leader asks, so the entry waits out the minute (#2027). So a
	 * free that leaves nothing counted and entries still held walks again at the next wake,
	 * which starts the next cycle at the earliest expiry. The walk frees nothing, so walking
	 * sooner can only count sooner; the minute stays for entries that are due and wait. */
	if (removed && !dev->trash_due && dev->n_trash)
		dev->trash_next_ns = 0;
	*freed += removed;
	return rc;
}

iso_err cs_trash_decide(cs_device *dev, uint64_t now_ns, const cs_trash_verdict *v, size_t n,
			size_t *freed, size_t *restored)
{
	size_t f = 0, r = 0;
	iso_err rc = ISO_OK;
	/* Restores first: a witness that says live proves the sweep wrong, and the mark the
	 * restore sets then holds every FREE below, this call's included. */
	for (size_t i = 0; i < n; i++) {
		if (v[i].verdict != CS_TRASH_RESTORE)
			continue;
		bool was = false;
		iso_err e = cs_trash_restore(dev, &v[i].id, &was);
		if (e != ISO_OK && rc == ISO_OK)
			rc = e;
		r += was;
	}

	cs_dev_lock(dev);
	if (dev->failed) {
		if (rc == ISO_OK)
			rc = dev->fail_reason;
	} else if (dev->read_only) {
		if (rc == ISO_OK)
			rc = ISO_ERR_PERM;
	} else if (dev->stats.trash_restored == 0) {
		uint32_t cap = cs_tomb_capacity(dev->geom.block_size);
		cs_chunk_id *ids = iso_xmalloc((size_t)ISO_MAX(cap, 1u) * sizeof *ids);
		size_t k = 0;
		for (size_t i = 0; i < n && rc == ISO_OK; i++) {
			if (v[i].verdict != CS_TRASH_FREE)
				continue;
			/* Each check under this one hold, with the delete: a copy written in between
			 * would otherwise be the one deleted. */
			uint64_t blk;
			uint32_t len;
			if (!cs_index_get(&dev->index, &v[i].id, &blk, &len) || blk != v[i].blk ||
			    !cs_trash_is_due(dev, &v[i].id, blk, now_ns))
				continue;
			bool dup = false; /* an id named twice is deleted once */
			for (size_t j = 0; j < k && !dup; j++)
				dup = memcmp(ids[j].b, v[i].id.b, CS_CHUNK_ID_LEN) == 0;
			if (dup)
				continue;
			ids[k++] = v[i].id;
			if (k == cap) {
				rc = free_confirmed(dev, ids, k, &f);
				k = 0;
			}
		}
		if (k && rc == ISO_OK)
			rc = free_confirmed(dev, ids, k, &f);
		free(ids);
	}
	cs_dev_unlock(dev);
	if (freed)
		*freed = f;
	if (restored)
		*restored = r;
	return rc;
}

iso_err cs_trash_step(cs_device *dev, uint64_t now_ns, uint64_t save_every_ns, bool *again)
{
	if (again)
		*again = false;
	cs_dev_lock(dev);
	if (dev->failed || dev->read_only) {
		cs_dev_unlock(dev);
		return ISO_OK;
	}
	iso_err rc = ISO_OK;
	/* The walk frees nothing (plan 28z-vii): a due entry waits for the leader's confirmation,
	 * cs_trash_decide. A restore mark holds even the count: a device the mark holds reports
	 * nothing due, so no leader asks. */
	bool held = dev->stats.trash_restored != 0;
	if (dev->n_trash && !held && now_ns >= dev->trash_next_ns)
		cs_trash_walk_locked(dev, now_ns);
	uint64_t mono = iso_now_ns();
	/* A mark never changes without the table: a restore forgets its entry under the same hold,
	 * and an emptied table zeroes it. So the table's generation says when to save; an unsaved
	 * mark only makes the wait the short one. */
	bool mark = dev->stats.trash_restored != dev->trash_restored_saved;
	uint64_t every = mark ? ISO_MIN(save_every_ns, dev->trash_mark_save_ns) : save_every_ns;
	/* Not while the filesystem under the device is full (#206, as cs_sync's checkpoint): its
	 * reserve is for tombstones and the collector. A save lost there only loses entries, whose
	 * chunks then stay live -- except an unsaved restore mark's, which a crash would turn into
	 * the expiry of the rest of a sweep proven wrong; that one save is worth the reserve. */
	bool save = dev->trash_gen != dev->trash_saved_gen && (!dev->host_full || mark) &&
		    (dev->trash_ckpt_at_ns == 0 || mono - dev->trash_ckpt_at_ns >= every);
	if (save) {
		dev->trash_ckpt_at_ns = mono;
		(void)cs_ckpt_write(dev); /* (it moves trash_saved_gen; a failure is tried again) */
	}
	if (again)
		*again = rc == ISO_OK && !dev->failed && dev->n_trash && !held &&
			 now_ns >= dev->trash_next_ns;
	cs_dev_unlock(dev);
	return rc;
}

iso_err cs_sync_to(cs_device *dev, uint64_t target_wseq, uint64_t *durable_wseq)
{
	/* Group-commit fast path: if another concurrent flush has already made target_wseq durable
	 * (durable_wseq is only raised after a flush succeeds with all overlapping flushes clean),
	 * avoid acquiring flush_lock and issuing a redundant fdatasync. */
	if (target_wseq > 0) {
		cs_dev_lock(dev);
		if (dev->failed) {
			iso_err frc = dev->fail_reason;
			cs_dev_unlock(dev);
			return frc;
		}
		if (!dev->flush_broken && dev->durable_wseq >= target_wseq) {
			if (durable_wseq)
				*durable_wseq = dev->durable_wseq;
			cs_dev_unlock(dev);
			return ISO_OK;
		}
		cs_dev_unlock(dev);
	}

	/* The flush holds no `dev->lock` (plan 20c, 92-b). Held as it used to be, every put to
	 * this device would wait out every flush -- on the loop, once flushes become regular --
	 * which is the stall 17c is about, made worse. So: note what this flush will cover, let go,
	 * flush, take the lock back to record it.
	 *
	 * **A write that lands during the flush is not covered by it.** `want` is read before the
	 * flush starts and `durable_wseq` is raised only to that, never to whatever `next_wseq` has
	 * become by the end. That is the conservative direction and callers depend on it: a put
	 * that arrives mid-flush has to wait for the next one, and one that took this flush's word
	 * for it would be acknowledging what the device was never asked to keep. */
	pthread_mutex_lock(&dev->flush_lock);

	cs_dev_lock(dev);
	if (target_wseq > 0 && !dev->failed && !dev->flush_broken &&
	    dev->durable_wseq >= target_wseq) {
		if (durable_wseq)
			*durable_wseq = dev->durable_wseq;
		cs_dev_unlock(dev);
		pthread_mutex_unlock(&dev->flush_lock);
		return ISO_OK;
	}
	/* The log's next segment is opened now if it is not yet, so this flush covers its header
	 * and the roll that moves into it need not flush under the lock (plan 3b z0). */
	cs_open_ahead(dev);
	iso_err rc = ISO_OK;
	bool flushing = false;
	uint64_t want = 0, want_block = 0, want_seq = 0, gen = 0;
	if (dev->failed) {
		rc = dev->fail_reason;
	} else if (!dev->read_only) {
		flushing = true;
		want = dev->next_wseq ? dev->next_wseq - 1 : 0;
		/* And where those records end in the head: an append is written before the head
		 * moves past it, so every record below this block is in the flush. */
		want_block = dev->head_next_block;
		want_seq = dev->head_seg_seq;
		gen = cs_flush_begin(dev);
	}
	cs_dev_unlock(dev);

	if (flushing)
		rc = cs_io_flush(dev->io);

	cs_dev_lock(dev);
	/*
	 * A flush that answered OK is not proof while another that ran beside it may have failed.
	 * Flushes run without flush_lock too (a segment roll and a checkpoint under `lock`, the
	 * collector's with the device let go), so one may have failed while this one ran: the drive
	 * dropped what its cache held, and this flush, finding nothing dirty, still answers OK --
	 * under O_DIRECT because the cache is already empty, on the page cache because a writeback
	 * error is reported once per open file, to whichever fdatasync comes first. Raising
	 * `durable_wseq` then would acknowledge a put the device may not hold (#517).
	 *
	 * A failure under `lock` has fail-stopped the device by now. One the collector met with the
	 * device let go is not recorded until its thread retakes `lock`, which it does after the
	 * waiters (cs_dev_lock_after_waiters) -- this thread among them -- so `dev->failed` alone
	 * came too late for it (#843). Its flush is still counted in flight, though, and
	 * `flush_ok_gen` reaches this flush's generation only once every flush beside it has ended
	 * and none failed (cs_flush_end). So wait for that: at most one collector flush, which
	 * began before this one ended; the collector begins no other before it has retaken `lock`
	 * and ended this one, and a flush under `lock` begins and ends in one hold. The wait lets
	 * `lock` go, so the collector's relock is not held up by it.
	 *
	 * NOTE: the wait is cs_dev_cond_wait, never a raw pthread_cond_wait. The collector's
	 * cs_dev_unlock that ends its flush clears `lock_held`, and this thread then holds `lock`
	 * for the rest of cs_sync -- a checkpoint's two flushes among it -- so a raw wait left the
	 * device unmarked for that whole hold and every client loop read it inline and slept on the
	 * lock (#1032, plan 28-d15-3a).
	 */
	if (flushing) {
		cs_flush_end(dev, gen, rc);
		while (rc == ISO_OK && dev->flush_ok_gen < gen && !dev->failed &&
		       !dev->flush_broken) {
			dev->stats.sync_overlap_waits++;
			cs_dev_cond_wait(dev, &dev->flush_cv);
		}
	}
	if (flushing && rc == ISO_OK && (dev->failed || dev->flush_broken)) {
		/* A failed counted flush fail-stops the device in the hold that ends it, so
		 * `flush_broken` without `failed` is only a caller that broke that rule. */
		if (!dev->failed)
			cs_fail(dev, ISO_ERR_IO, "a flush made beside the group commit's failed");
		rc = dev->fail_reason;
	} else if (flushing) {
		if (rc != ISO_OK)
			cs_fail(dev, rc, "flushing the device");
		else {
			if (want > dev->durable_wseq)
				dev->durable_wseq = want; /* it may only ever rise */
			/* One flush at a time (flush_lock), so the bound moves forward only. */
			if (want_seq != dev->head_synced_seq || want_block > dev->head_synced_block) {
				dev->head_synced_seq = want_seq;
				dev->head_synced_block = want_block;
			}
		}
	}

	if (durable_wseq)
		*durable_wseq = dev->durable_wseq;

	/* Checkpoint on the way past, so the interval is honoured without a separate timer. Not
	 * while the filesystem under the device is full (#206): the host reserve is for tombstones
	 * and the collector, and this checkpoint is only to shorten the next mount's replay. Nor
	 * while the collector's is in flight (#341): the next sync takes it, rather than this one
	 * waiting out a checkpoint's two flushes with every acknowledgement behind it. */
	if (rc == ISO_OK && !dev->read_only && !dev->host_full && !dev->ckpt_inflight &&
	    dev->bytes_since_ckpt >= CS_CKPT_INTERVAL_BYTES)
		cs_ckpt_write(dev);
	else if (rc == ISO_OK && dev->defects_dirty && !dev->host_full && !dev->ckpt_inflight)
		cs_defect_save_locked(dev, iso_now_ns(), true);

	cs_dev_unlock(dev);
	pthread_mutex_unlock(&dev->flush_lock);
	return rc;
}

iso_err cs_sync(cs_device *dev, uint64_t *durable_wseq)
{
	return cs_sync_to(dev, 0, durable_wseq);
}

/* ------------------------------------------------------------------ iteration and stats */

uint64_t cs_iterate(cs_device *dev, cs_iter_fn fn, void *user)
{
	cs_dev_lock(dev);

	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	cs_index_item batch[128];
	uint64_t visited = 0;
	bool go = true;
	size_t n;

	while (go && (n = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < n && go; i++) {
			cs_chunk_id id;
			cs_id_from_parts(&id, batch[i].id_hi, batch[i].id_lo);

			cs_chunk_info info;
			memset(&info, 0, sizeof info);
			info.len = batch[i].len;
			info.block = batch[i].blk;

			cs_rec_header hdr;
			if (cs_read_rec_header(dev, batch[i].blk, &hdr, 0) == ISO_OK) {
				info.ulen = hdr.uncompressed_len;
				info.codec = hdr.codec;
				info.level = hdr.codec_level;
				memcpy(info.hash.b, hdr.hash, ISO_HASH_LEN);
				info.written_ns = hdr.written_ns;
				info.wseq = hdr.wseq;
			}

			visited++;
			go = fn(user, &id, &info);
		}
	}

	cs_dev_unlock(dev);
	return visited;
}

/* cs_iterate without the header read: the id, the stored length and the block, all from the index in memory. A caller
 * that needs more asks for it where it needs it (a header read is a random read: one per chunk is hours on a disk of
 * a few million). */
uint64_t cs_iterate_index(cs_device *dev, cs_iter_fn fn, void *user)
{
	cs_dev_lock(dev);

	cs_index_iter it;
	cs_index_iter_init(&it, &dev->index);
	cs_index_item batch[128];
	uint64_t visited = 0;
	bool go = true;
	size_t n;

	while (go && (n = cs_index_iter_next(&dev->index, &it, batch, ISO_ARRAY_LEN(batch))) > 0) {
		for (size_t i = 0; i < n && go; i++) {
			cs_chunk_id id;
			cs_id_from_parts(&id, batch[i].id_hi, batch[i].id_lo);

			cs_chunk_info info;
			memset(&info, 0, sizeof info);
			info.len = batch[i].len;
			info.block = batch[i].blk;

			visited++;
			go = fn(user, &id, &info);
		}
	}

	cs_dev_unlock(dev);
	return visited;
}

iso_err cs_list(cs_device *dev, uint64_t after_block, cs_list_entry *out, unsigned max,
		unsigned *n_out, uint64_t *next_block, bool *more)
{
	unsigned n = 0;
	if (n_out)
		*n_out = 0;
	if (more)
		*more = false;
	if (next_block)
		*next_block = after_block;
	if (!max)
		return ISO_OK;

	cs_dev_lock(dev);

	/* The cursor crosses a network and outlives a leader, so it is checked against the geometry
	 * rather than trusted (plan section 0b). Two ways it can fail to resolve, and they are not
	 * the same answer: past the end of the device is the walk being over, while a block in the
	 * reserved area at the front -- where no record lives -- is a cursor from nowhere, and
	 * starting at the beginning is the only thing that cannot silently skip a chunk. */
	if (after_block >= dev->geom.total_blocks) {
		cs_dev_unlock(dev);
		return ISO_OK;
	}

	uint64_t seg = 0;
	uint64_t at = 0;
	if (after_block && cs_geom_seg_of_block(&dev->geom, after_block, &seg))
		at = after_block;

	uint64_t cursor = at;
	bool exhausted = true;

	for (; seg < dev->geom.segment_count; seg++) {
		const cs_segtab_slot *slot = &dev->segtab.seg[seg];
		uint64_t first = cs_geom_seg_first_block(&dev->geom, seg);
		uint64_t limit = first + slot->used_blocks;

		/* The header block holds no records, and a segment holding nothing is skipped whole:
		 * a mostly-empty device is walked in a few microseconds rather than block by block.
		 * So is an OFFLINE zone, which holds nothing that can be read (cs_zonebad.c). */
		if (slot->seg_type != CS_SEG_DATA || slot->used_blocks <= 1 ||
		    (slot->flags & CS_SEG_F_ZONE_DEAD)) {
			at = 0;
			continue;
		}

		/* The same holes the writer stepped over. Without this the walk stops at the first
		 * retired extent and every record behind it looks like it is not there -- which to
		 * orphan collection would mean the chunks are gone, not that it could not see them.
		 * The segment's own header names them, as the collector, the scrub and replay read
		 * them (#213, #220): the in-memory list also names an extent retired after the
		 * segment was written, which the writer did not step over and records lie on, and a
		 * walk that skipped it landed inside a record's payload and stopped short of the
		 * segment's end (#395). The list only when the header cannot say. */
		cs_holes holes;
		if (!cs_seg_holes_read(dev, seg, slot->seg_seq, &holes) &&
		    !cs_quarantine_holes(dev, seg, &holes))
			memset(&holes, 0, sizeof holes);
		if (at < first + 1 || at >= limit)
			at = first + 1;
		at = cs_holes_skip(&holes, at);

		while (at < limit) {
			if (n == max) {
				/* Out of room. The cursor is where the next page starts, and it is
				 * this record rather than the one after it -- a page boundary must
				 * not be able to skip a chunk. */
				cursor = at;
				exhausted = false;
				goto done;
			}

			cs_rec_header h;
			if (cs_read_rec_header(dev, at, &h, slot->seg_seq) != ISO_OK)
				break; /* the tail of a partly-filled segment, or damage */

			uint64_t blocks = cs_rec_blocks(h.payload_len, dev->geom.block_size);

			if (h.rec_type == CS_REC_CHUNK) {
				/* Live means the index points at *this* copy. The superseded record
				 * of a repaired chunk carries the same id, and listing it would have
				 * the caller delete an id whose live copy is elsewhere. */
				uint64_t blk;
				uint32_t len;
				if (cs_index_get(&dev->index, &h.id, &blk, &len) && blk == at &&
				    !cs_trash_has(dev, &h.id, blk)) {
					out[n].id = h.id;
					out[n].block = at;
					out[n].written_ns = h.written_ns;
					out[n].len = h.payload_len;
					n++;
				}
			}

			at = cs_holes_skip(&holes, at + blocks);
			cursor = at;
		}
		at = 0;
	}

done:
	cs_dev_unlock(dev);

	if (n_out)
		*n_out = n;
	if (next_block)
		*next_block = cursor;
	if (more)
		*more = !exhausted;
	return ISO_OK;
}

/* The figures, with the device lock held; and kept for cs_stat_nowait. */
static void stat_fill(cs_device *dev, cs_stats *out)
{
	*out = dev->stats;
	out->verdict_pending = atomic_load_explicit(&dev->verdict_pending, memory_order_relaxed);
	out->gets += atomic_load_explicit(&dev->gets_served, memory_order_relaxed);
	out->bytes_read += atomic_load_explicit(&dev->bytes_served, memory_order_relaxed);
	out->dev_uuid = dev->geom.dev_uuid;
	out->block_size = dev->geom.block_size;
	/* No guard: an open device always has its backend, which is why the line further down
	 * reads `dev->io->io_errors` without one either. Adding a check here taught the analyser
	 * that NULL was possible and it went looking -- correctly -- for the places that assume it
	 * is not. Two answers to one question is the thing worth avoiding. */
	out->read_bytes_per_sec = iso_rate_peak(&dev->io->read_rate);
	uint64_t wsamples = 0;
	cs_io_write_rate(dev->io, &out->write_bytes_per_sec, &wsamples);
	out->rate_samples = dev->io->read_rate.samples + wsamples;
	/* Capacity is what the device can still hold: whole segments retired come out in
	 * cs_segtab_capacity_bytes, and the extents retired inside the rest come out here. */
	uint64_t cap = cs_segtab_capacity_bytes(&dev->segtab);
	uint64_t retired = cs_quarantine_blocks(dev) * (uint64_t)dev->geom.block_size;
	out->total_bytes = cap > retired ? cap - retired : 0;
	out->live_bytes = dev->segtab.total_live_bytes;
	out->free_bytes = cs_segtab_free_bytes(&dev->segtab);
	out->chunks = cs_index_count(&dev->index);
	out->past_index = dev->past_index;
	out->sb_from_backup = dev->sb_from_backup;
	out->trash_chunks = dev->n_trash;
	out->trash_bytes = dev->trash_bytes;
	out->trash_due = dev->stats.trash_restored ? 0 : ISO_MIN(dev->trash_due, (uint64_t)dev->n_trash);
	out->index_bytes = cs_index_bytes(&dev->index);
	out->segments = dev->segtab.count;
	/* Free means writable, so a retired region does not count as free however empty it is. */
	out->segments_free = cs_segtab_allocatable(&dev->segtab);
	out->zones_held = dev->segtab.held;
	out->segments_data = dev->segtab.data_segments;
	out->segments_quarantined = dev->segtab.quarantined;
	out->regions_quarantined = dev->n_quarantine;
	out->retired_day = cs_retired_day(dev, iso_now_ns());
	out->quarantine_full = dev->n_quarantine >= CS_MAX_QUARANTINE;
	/* Bytes, not segments: retiring 128 KiB and retiring a 256 MiB segment are different facts
	 * and the health thresholds are built on this one. A segment retired whole counts its whole
	 * capacity, and the extents inside it are not counted twice. */
	uint64_t whole = dev->segtab.quarantined * (dev->geom.segment_blocks - 1);
	out->quarantined_bytes = whole * (uint64_t)dev->geom.block_size + retired;
	/* The defect map and the rest of what an operator reads beside it (plan 28x). */
	cs_defect_totals dt;
	cs_defect_totals_of(&dev->defects, &dt);
	out->defects = dt.extents;
	out->defect_bytes = dt.bytes;
	out->defects_unreadable = dt.by_reason[CS_DEFECT_UNREADABLE];
	out->defects_write_failed = dt.by_reason[CS_DEFECT_WRITE_FAILED];
	out->defects_slow = dt.by_reason[CS_DEFECT_SLOW];
	out->defects_healed = dt.healed;
	out->defects_coalesced = dev->defects.coalesced;
	out->defect_last_ns = dt.last_ns;
	out->defects_new = dev->defects_new;
	out->defects_day = cs_defect_day(&dev->defects, iso_realtime_ns());
	out->defect_sector = dev->defects.sector;
	out->slow_candidates = dev->n_slow;
	uint64_t strikes = 0;
	for (uint32_t q = 0; q < dev->n_quarantine; q++)
		strikes += dev->quarantine[q].strikes;
	out->quarantine_strikes = strikes;
	uint64_t lat_now = iso_now_ns();
	uint64_t rp = cs_lat_quantile_us(&dev->lat_read, 0.99, lat_now);
	uint64_t wp = cs_lat_quantile_us(&dev->lat_write, 0.99, lat_now);
	out->read_p99_us = rp > UINT32_MAX ? UINT32_MAX : (uint32_t)rp;
	out->write_p99_us = wp > UINT32_MAX ? UINT32_MAX : (uint32_t)wp;
	uint64_t rn = cs_lat_count(&dev->lat_read, lat_now);
	uint64_t wn = cs_lat_count(&dev->lat_write, lat_now);
	out->read_samples = rn > UINT32_MAX ? UINT32_MAX : (uint32_t)rn;
	out->write_samples = wn > UINT32_MAX ? UINT32_MAX : (uint32_t)wn;
	out->zoned_model = dev->sb.zoned_model;
	out->utilisation = cs_segtab_utilisation(&dev->segtab);
	out->wseq_next = dev->next_wseq;
	out->wseq_durable = dev->durable_wseq;
	out->host_known = dev->on_file;
	out->host_full = dev->host_full;
	out->host_preallocated = dev->keep_blocks;
	out->record_epochs = dev->epochs;
	out->host_avail_bytes = dev->on_file ? dev->host_avail : 0;
	out->host_total_bytes = dev->on_file ? dev->host_total : 0;
	out->host_reserve_bytes = dev->on_file ? cs_host_reserve(dev) : 0;
	out->deletes_waiting = dev->n_dels_kept;
	/* Writable, with no head and nothing free (#317): no record can be written until the
	 * collector frees a segment whose every chunk waits for its delete. */
	out->log_full = !dev->read_only && !dev->failed &&
			!(cs_geom_seg_ok(&dev->geom, dev->head_seg) &&
			  dev->segtab.seg[dev->head_seg].seg_type == CS_SEG_DATA) &&
			cs_segtab_allocatable(&dev->segtab) == 0;
	out->ckpt_too_big = dev->ckpt_too_big || cs_ckpt_too_big_now(dev);
	out->gc_live_full = dev->gc_live_full && cs_segtab_should_gc(&dev->segtab);
	out->host_grow_bytes = dev->on_file ? dev->host_grow : 0;
	out->host_line_bytes = dev->on_file ? cs_host_line(dev) : 0;
	/* What the device can still take, its filesystem counted (review of #206). Its holes --
	 * the part of the file not yet allocated, in free space but for a closed segment's unused
	 * tail -- need room from the filesystem, and get what it has above the line; the free space
	 * already allocated needs none. A sparse file is almost all hole, and gets the room above
	 * its reserve; one allocated whole keeps its own free figure. */
	out->host_room_bytes = out->free_bytes;
	if (dev->on_file) {
		uint64_t holes = ISO_MIN(dev->host_grow, out->free_bytes);
		uint64_t above = dev->host_avail > out->host_line_bytes
					 ? dev->host_avail - out->host_line_bytes
					 : 0;
		out->host_room_bytes = out->free_bytes - holes + ISO_MIN(holes, above);
	}
	out->device_reads = CS_IO_COUNTED(dev->io->reads);
	out->device_bytes_read = CS_IO_COUNTED(dev->io->bytes_read);
	out->device_writes = CS_IO_COUNTED(dev->io->writes);
	out->device_flushes = CS_IO_COUNTED(dev->io->flushes);
	out->io_errors = CS_IO_COUNTED(dev->io->io_errors);
	out->read_errors = CS_IO_COUNTED(dev->io->read_errors);
	out->write_errors = CS_IO_COUNTED(dev->io->write_errors);
	out->failed = dev->failed;

	pthread_mutex_lock(&dev->stat_lock);
	dev->stat_last = *out;
	pthread_mutex_unlock(&dev->stat_lock);
}

/*
 * cs_stat_publish
 *		Refresh the figures cs_stat_nowait answers while the device lock is busy (#1333).
 *
 * Device lock held, on any thread. Called where a figure the node takes the whole disk out by
 * rises -- a region retired, a weak spot the full list refused -- so those figures are current
 * however long the lock stays busy. A region back in service is not published: a stale figure
 * there is one too high for at most as long as the lock stays busy, and the next look lowers it. A look that wins the trylock
 * refreshes everything; this is for the device whose every look loses it: a client read holds
 * the lock across the read (get_record), so on a disk whose every read takes a second, with GETs
 * queued on it, the node's tick and heartbeat found it held for minutes on end and judged a day
 * of retirements as it stood before the first of them -- 28 retired against a line of 2 and no
 * verdict, the AP41 review's tier-2 red. Retirements are rare and the list is capped, so a full
 * stat_fill here costs nothing measurable; it does no I/O.
 */
void cs_stat_publish(cs_device *dev)
{
	cs_stats st;
	stat_fill(dev, &st);
}

size_t cs_defects_get(cs_device *dev, cs_defects_info *info, cs_defect_entry *out, size_t max)
{
	cs_dev_lock(dev);
	if (info) {
		info->sector = dev->defects.sector;
		info->n = dev->defects.n;
		info->coalesced = dev->defects.coalesced;
		info->learned = dev->defects_learned;
		info->now = dev->ident;
	}
	size_t n = 0;
	if (out)
		for (; n < max && n < dev->defects.n; n++)
			out[n] = dev->defects.e[n];
	cs_dev_unlock(dev);
	return n;
}

iso_err cs_defects_doc(cs_device *dev, const char *device, bool nowait, cs_defect_doc *doc)
{
	memset(doc, 0, sizeof *doc);
	if (nowait) {
		if (!cs_dev_trylock(dev))
			return ISO_ERR_BUSY;
	} else {
		cs_dev_lock(dev);
	}
	doc->device = device;
	doc->now = dev->ident;
	doc->learned = dev->defects_learned;
	doc->sector = dev->defects.sector;
	doc->coalesced = dev->defects.coalesced;
	cs_defect_entry *e = iso_xcalloc(dev->defects.n ? dev->defects.n : 1, sizeof *e);
	if (dev->defects.n)
		memcpy(e, dev->defects.e, (size_t)dev->defects.n * sizeof *e);
	doc->e = e;
	doc->n = dev->defects.n;
	cs_defect_span *r = iso_xcalloc(dev->n_quarantine ? dev->n_quarantine : 1, sizeof *r);
	for (uint32_t i = 0; i < dev->n_quarantine; i++) {
		const cs_quarantine_entry *q = &dev->quarantine[i];
		r[i].offset = cs_geom_block_off(&dev->geom, q->first_block);
		r[i].length = (uint64_t)q->n_blocks * dev->geom.block_size;
		r[i].reason = q->reason;
		r[i].since_ns = q->since_ns;
		r[i].strikes = q->strikes;
	}
	doc->retired = r;
	doc->n_retired = dev->n_quarantine;
	cs_dev_unlock(dev);
	return ISO_OK;
}

void cs_defects_doc_free(cs_defect_doc *doc)
{
	free((void *)doc->e);
	free((void *)doc->retired);
	doc->e = NULL;
	doc->retired = NULL;
	doc->n = doc->n_retired = 0;
}

void cs_stat(cs_device *dev, cs_stats *out)
{
	cs_dev_lock(dev);
	stat_fill(dev, out);
	cs_dev_unlock(dev);
}

bool cs_stat_nowait(cs_device *dev, cs_stats *out)
{
	/* A plain trylock, not cs_dev_lock: nothing waits here, so there is no wait to count. */
	if (cs_dev_trylock(dev)) {
		stat_fill(dev, out);
		cs_dev_unlock(dev);
		return true;
	}
	pthread_mutex_lock(&dev->stat_lock);
	*out = dev->stat_last;
	pthread_mutex_unlock(&dev->stat_lock);
	return false;
}

uint64_t cs_busy_ns(cs_device *dev, uint64_t now)
{
	return cs_io_busy_ns(dev->io, now);
}

/*
 * cs_read_would_wait
 *		What a client read of `dev` begun at `now` would meet: CS_READ_NOW, CS_READ_CONTENDED
 *		or CS_READ_SLOW.
 *
 * CS_READ_SLOW when any operation on the drive -- a read or write under the lock, a background
 * read, the probe's, the collector's read of its victim (made without the lock, #562), a flush --
 * has been outstanding CS_READ_SLOW_NS or longer (the drive is in a
 * slow patch now), or when a chunk read took its cs_read_slow_line_ns within the last
 * CS_READ_SLOW_HOLD_NS (a device that has just been slow is taken to be slow still). Otherwise CS_READ_CONTENDED when a
 * thread holds the device lock, whatever it holds it for: the read would queue behind all of it
 * (`lock_held`). Otherwise CS_READ_NOW.
 *
 * Lock-free and wait-free, from any thread: a client loop asks it before every read its own
 * gateway sends (plan 28-d15-3a). That costs a clock read and ten relaxed loads -- the eight
 * cs_io slots, the slow mark and `lock_held` -- on every such read. It cannot foresee the first
 * slow read of a device that has just turned slow, the onset: until that read has been
 * outstanding CS_READ_SLOW_NS nothing says the drive is slow, and a read that began on an idle
 * device holds nobody's lock but its own reader's.
 */
cs_read_wait cs_read_would_wait(cs_device *dev, uint64_t now)
{
	if (cs_io_busy_ns(dev->io, now) >= CS_READ_SLOW_NS)
		return CS_READ_SLOW;
	uint64_t at = atomic_load_explicit(&dev->read_slow_at, memory_order_relaxed);
	/*
	 * The mark may be written by a reader whose clock read came after the caller's. Such a mark
	 * is not counted: `now >= at` says so in words, though `now - at` would wrap past the hold
	 * without it, so the guard changes nothing (review M5).
	 *
	 * XXX: arguably it should count. A slow read that ended between the caller's clock read and
	 * this load is the freshest evidence there is that the drive is slow, and this read is let
	 * inline beside it. The window is one clock read wide, and the caller's next read sees the
	 * mark in force, so it is left as it is.
	 */
	if (at && now >= at && now - at < CS_READ_SLOW_HOLD_NS)
		return CS_READ_SLOW;
	if (atomic_load_explicit(&dev->lock_held, memory_order_relaxed))
		return CS_READ_CONTENDED;
	return CS_READ_NOW;
}

bool cs_failed(const cs_device *dev)
{
	return dev->failed;
}

#define CS_PROBE_FAILURES_TO_FAIL 2u

iso_err cs_probe_alive(cs_device *dev)
{
	/* The read with the lock let go, into this thread's own buffer (plan 28p, #327): a probe of
	 * a drive stuck in its error recovery waits for the drive, and nothing else waits for the
	 * probe. The geometry it reads by never changes while the device is open. */
	uint8_t *blk = cs_thread_buf(dev->geom.block_size, dev->geom.block_size);
	iso_err rc = cs_io_read_medium_from(dev->io, CS_IO_PROBE, blk, dev->geom.block_size, 0,
					    NULL);
	cs_dev_lock(dev);
	/* What this probe may still decide: a device not fail-stopped, or one whose fail-stop waits
	 * for the probe's verdict (plan 28-lc1 item 3, P3-06). A fail-stop already judged keeps its
	 * cause; the probe only counts. */
	bool pending = atomic_load_explicit(&dev->verdict_pending, memory_order_relaxed);
	bool judging = !dev->failed || pending;
	char uuid[ISO_UUID_STR_LEN];
	if (rc != ISO_OK) {
		dev->stats.io_errors++;
		dev->stats.probe_failures++;
		/* Twice running, not once: a single refused read is what a retried sector looks
		 * like too, and the second probe is three seconds away. */
		if (++dev->probe_failures_run >= CS_PROBE_FAILURES_TO_FAIL) {
			if (judging) {
				dev->stats.failed_absent = true;
				atomic_store_explicit(&dev->verdict_pending, false, memory_order_relaxed);
			}
			cs_fail(dev, rc, "reading the superblock to see whether the device is there");
			if (pending)
				LOG_WARN("chunkstore %s: the device that refused a write does not answer "
					 "at its path either: it is missing, not refusing data, and is "
					 "reported DOWN, not failed",
					 iso_uuid_format(uuid, &dev->geom.dev_uuid));
		}
		cs_dev_unlock(dev);
		return rc;
	}
	cs_superblock sb;
	memcpy(&sb, blk, sizeof sb);
	if (!cs_sb_valid(&sb) || !iso_uuid_eq(&sb.dev_uuid, &dev->geom.dev_uuid)) {
		/* The block read, and it is not this device's: whatever is on the path now, the
		 * index and the segment table describe something else. */
		dev->stats.probe_failures++;
		if (judging) {
			dev->stats.failed_absent = true;
			atomic_store_explicit(&dev->verdict_pending, false, memory_order_relaxed);
		}
		cs_fail(dev, ISO_ERR_CORRUPT,
			"the device at this path no longer answers with its own superblock: another "
			"drive, or a drive rewritten underneath; checking it is there");
		cs_dev_unlock(dev);
		return ISO_ERR_CORRUPT;
	}
	dev->probe_failures_run = 0;
	if (pending) {
		/* There, and itself: the write it refused was refused by the media. */
		atomic_store_explicit(&dev->verdict_pending, false, memory_order_relaxed);
		LOG_WARN("chunkstore %s: the device that refused a write answers at its path as "
			 "itself, so the media refused it: it is reported failed",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid));
	}
	cs_dev_unlock(dev);
	return ISO_OK;
}

bool cs_verdict_pending(const cs_device *dev)
{
	return atomic_load_explicit(&dev->verdict_pending, memory_order_relaxed);
}

/*
 * cs_dev_still_there
 *		Tell a device that is gone from one whose medium refused an I/O (plan 28-rcv2 j,
 *		#1873).
 *
 * Called with dev->lock held, from where an I/O error is about to be recorded against the
 * medium: a read error (cs_note_read_error), a refused write's defect extent (cs_host_refused)
 * and an unreadable extent's retirement (cs_quarantine_block). Returns true when the device read
 * its own superblock back, now or within the last CS_STILL_THERE_NS: the error is the medium's,
 * and the caller records it as before. Returns false when it did not -- block 0 refused, or
 * another device's superblock (or none) at the path -- having fail-stopped the device as absent
 * (stats.failed_absent, unless it had already failed for another reason): the caller records
 * nothing against the medium. Also false, without a read, for a device already found absent.
 *
 * The errno cannot tell the two apart: a pulled SAS drive fails its in-flight commands with
 * EIO as a bad sector does, and the backends map both to ISO_ERR_IO. Block 0 can: a drive with
 * a weak sector elsewhere still reads it as itself. The read goes through the CS_IO_FG slot,
 * which is the lock holder's, into a buffer of its own -- the caller may still hold the thread's
 * buffer (cs_thread_buf) with the bytes it read -- and notes no read rate.
 *
 * NOTE: a single refused read of block 0 decides here, where the probe (cs_probe_alive) waits
 * for two three seconds apart. The cost of being wrong is a fail-stop judged absent (DOWN, not
 * FAILED), which plan 28-lc1's reopen in place takes back once the device answers as itself
 * again; the cost of the other answer was E1's: a pulled drive's errors written into its defect
 * map and its retirement list, and CHUNK_BAD for chunks that were never bad.
 *
 * XXX (review F7): two cases this answer gets wrong, recorded rather than fixed. A drive whose
 * block 0 itself has gone bad is reported missing (DOWN) and never FAILED, and lc1's reopen in
 * place reads the same block, so it stays DOWN with a message to re-seat it. And the read runs
 * under dev->lock: on a dying (not pulled) drive, each error more than CS_STILL_THERE_NS after
 * the last good superblock read adds one more command timeout under the lock. Plan 28-rcv2 j.
 */
bool cs_dev_still_there(cs_device *dev)
{
	if (dev->failed && dev->stats.failed_absent)
		return false;
	uint64_t now = iso_now_ns();
	if (dev->sb_seen_ns && now - dev->sb_seen_ns < CS_STILL_THERE_NS)
		return true;

	uint32_t bs = dev->geom.block_size;
	uint8_t *blk = iso_aligned_alloc(bs, bs);
	iso_err rc = cs_io_read_from(dev->io, CS_IO_FG, blk, bs, 0, NULL);
	cs_superblock sb;
	memcpy(&sb, blk, sizeof sb);
	iso_aligned_free(blk);
	if (rc == ISO_OK && cs_sb_valid(&sb) && iso_uuid_eq(&sb.dev_uuid, &dev->geom.dev_uuid)) {
		dev->sb_seen_ns = now ? now : 1;
		return true;
	}

	dev->stats.probe_failures++;
	dev->stats.failed_absent |= !dev->failed; /* the first cause decides, as in the probe */
	bool first = !dev->failed;
	cs_fail(dev, rc != ISO_OK ? rc : ISO_ERR_CORRUPT,
		"reading the superblock after an I/O error, to tell a bad sector from a drive "
		"missing from its path,");
	if (first) {
		char uuid[ISO_UUID_STR_LEN];
		LOG_WARN("chunkstore %s: after an I/O error the device does not answer with its own "
			 "superblock: it is missing from its path, or another drive is there. Its "
			 "errors are not recorded as defects of its medium. Re-seat the drive, or "
			 "replace it",
			 iso_uuid_format(uuid, &dev->geom.dev_uuid));
	}
	return false;
}

const iso_uuid *cs_dev_uuid(const cs_device *dev)
{
	return &dev->geom.dev_uuid;
}

uint64_t cs_dev_open_id(const cs_device *dev)
{
	return dev->open_id;
}

uint32_t cs_block_size(const cs_device *dev)
{
	return dev->geom.block_size;
}

uint32_t cs_max_chunk_bytes(const cs_device *dev)
{
	return dev->geom.max_chunk_bytes;
}

cs_io *cs_dev_io(cs_device *dev)
{
	return dev->io;
}

/* The device lock held. A fail-stopped device takes no writes, a collection's copies among them, so
 * it needs none (plan 28p). */
static bool gc_needed_locked(cs_device *dev)
{
	if (dev->failed)
		return false;
	/* And on a full filesystem, deletes waiting for room whose chunks a bare free could take
	 * (#374): a segment holding nothing else counts as live, so no victim chooser takes it, and
	 * the room its tombstones wait for may be what only its free gives back. On replay too
	 * (#375): the walk that finds such a segment gives the checkpoint up for it. Not on an index
	 * short of the platter, where the walk frees nothing and would leave no memo to stop the
	 * next pass; nor, for the same reason, on replay while a checkpoint is in flight (review of
	 * #375, F5) -- its land changes nothing this asks, so the next kick asks again. A host victim
	 * only while the room is short of ending host-full (#377): a probe of the room (an fstatvfs
	 * and an fstat) at each kick of a host-full device that has one, cheap beside the walk or the
	 * collection it may spare (review F7b). */
	return cs_segtab_should_gc(&dev->segtab) ||
	       (dev->host_full && !dev->read_only &&
		((cs_segtab_host_victim(&dev->segtab, dev->head_seg, NULL) && cs_host_room_short(dev)) ||
		 (dev->n_dels_kept && !dev->index_short && !(dev->ckpt_live && dev->ckpt_inflight) &&
		  cs_unnamed_may_free(dev))));
}

bool cs_gc_needed(cs_device *dev)
{
	cs_dev_lock(dev);
	bool need = gc_needed_locked(dev);
	cs_dev_unlock(dev);
	return need;
}

bool cs_gc_needed_nowait(cs_device *dev)
{
	if (!cs_dev_trylock(dev))
		return false;
	bool need = gc_needed_locked(dev);
	cs_dev_unlock(dev);
	return need;
}

static void host_check_locked(cs_device *dev)
{
	if (!dev->failed) {
		cs_host_measure(dev, iso_now_ns());
		write_kept_deletes(dev);
	}
}

void cs_host_check(cs_device *dev)
{
	cs_dev_lock(dev);
	host_check_locked(dev);
	cs_dev_unlock(dev);
}

bool cs_host_check_nowait(cs_device *dev)
{
	if (!cs_dev_trylock(dev))
		return false;
	host_check_locked(dev);
	cs_dev_unlock(dev);
	return true;
}

iso_err cs_checkpoint(cs_device *dev)
{
	cs_dev_lock(dev);
	iso_err rc = dev->read_only ? ISO_ERR_PERM : cs_ckpt_write(dev);
	cs_dev_unlock(dev);
	return rc;
}
