/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_sync.c
 *	  The pread/pwrite backend of a chunkstore device, the device open and
 *	  probe both backends share, and the two test wrappers.
 *
 * INTERFACE ROUTINES
 *		cs_io_sync_open				- open a file or block device as a cs_io
 *		cs_io_dev_open				- the open both backends share (cs_io_dev.h)
 *		cs_io_open_flags			- its open(2) flags: O_EXCL to write a block device, O_DIRECT on a host-managed one
 *		cs_io_dev_may_open_buffered	- whether a refused O_DIRECT open may be tried buffered
 *		cs_io_dev_host_managed_misopened - refuse a buffered or unclaimed descriptor on one
 *		cs_io_dev_stat_model		- the zoned model of what a stat describes
 *		cs_io_dev_medium_open		- the O_DIRECT descriptor a scrub and probe read through
 *		cs_io_dev_medium_read		- read a range through it, or say to read it buffered
 *		cs_io_dev_medium_err		- what a failed direct pread makes of the read
 *		cs_io_probe					- what a device is, without formatting it
 *		cs_io_sysfs_zoned			- a block device's zoned model, by device number
 *		cs_io_sysfs_zoned_for_path	- the same, for the device a path names
 *		cs_io_zone_survey_report	- conventional zones and capacity from a zone report
 *		cs_io_sysfs_queue_read		- one attribute of a queue directory
 *		cs_io_metadata_zoned_check	- refuse a host-managed drive for metadata
 *		cs_io_hm_order_warning		- warn of a kernel that may reorder zone writes
 *		cs_io_drive_managed_warning	- warn of a drive shingled behind the host's back
 *		cs_io_sysfs_zoned_cap_warning - the same, by device number
 *		cs_io_pick_block_size		- the block size a probed device formats with
 *		cs_io_dev_discard			- discard, or reset the zones of, a byte range
 *		cs_io_dev_room				- free, total and growable bytes of a device
 *		cs_zoned_model_name			- a zoned model's name, for messages
 *		cs_io_close					- close any backend
 *		cs_io_fault_wrap			- fail a chosen read or write (tests)
 *		cs_io_slow_file_wrap		- slow or fail a device from a control file
 *
 * NOTES
 *	  A device is a regular file or a block device. cs_io_dev_open opens it,
 *	  sizes it and, for a block device, reads its zoned model from sysfs by
 *	  its device number (st_rdev), never by the name it was opened under, so
 *	  a by-id link, a /dev/mapper name or a partition reads as the drive it
 *	  is (plan 3b-4-z4, R4). The io_uring backend (cs_io_uring.c) opens
 *	  through the same function, so the two cannot disagree on what a device
 *	  is. What only a kernel zoned device reaches -- zone reports, write
 *	  pointers, zone resets -- is in cs_io_blkzone.c, the one file the
 *	  coverage floor exempts; everything a fake sysfs tree or a struct can
 *	  exercise stays here, under the floor.
 *
 *	  A host-managed drive is opened O_DIRECT by every caller, read-only
 *	  ones included, whatever `direct` asked, and an open that cannot be
 *	  direct is refused, never retried buffered (plan 3b-4-z8, R5): a
 *	  sequential zone takes a write only at its pointer, and writeback
 *	  promises no order. The rule is here, in the one open every backend and
 *	  tool shares, so that no caller can forget it; every other device opens
 *	  as its caller asks (#355 decides those).
 *
 *	  The sync backend keeps no state beyond its descriptor: every read and
 *	  write is one pread or pwrite at the caller's offset, a flush is one
 *	  fdatasync, and nothing is cached or reordered. The callers serialize
 *	  as they need (cs_dev.c holds the device lock); the backend itself
 *	  takes no lock. Durability is the flush's: a write that returned is in
 *	  the kernel, and on the platter only after a flush that returned OK.
 *
 *	  NOTE "One write in flight per zone" on a host-managed drive rests on
 *	  that: the store issues every write inside a cs_dev call holding
 *	  dev->lock, and this backend's pwrite returns only once an O_DIRECT
 *	  write has completed, so the next write starts after the last one
 *	  moved the pointer. The one write the store makes without dev->lock,
 *	  parole's rewrite of a quarantined region (cs_quarantine.c, plan 28p,
 *	  #327), is kept off a host-managed drive by its own `may_write`, which
 *	  refuses CS_ZONED_HOST_MANAGED; a change there would break this rule.
 *	  The ring backend (cs_io_uring.c) is chosen by no caller in
 *	  production; one that queued several writes to a zone would need the
 *	  zone write plug's ordering, or z8's per-zone sequencer, first.
 *
 *	  The buffered open this replaced was wrong, not only slow: a guest
 *	  trace of a fail-stopped soak shows two threads (the device's sync
 *	  thread and a GC thread, each flushing) writing back one zone's dirty
 *	  pages, the higher page queued first, and the 6.12 zone write plug
 *	  failing it with EIO before it became a request (plan 3b-4-z8).
 *
 *	  XXX The price, measured on the VM tier over rublk (bench/baselines/
 *	  3b-4-z8): a write now holds dev->lock until the drive has it, so PUT
 *	  4 KiB at c=32 runs at 0.29x the buffered rate, 1 MiB at c=1 at 0.60x,
 *	  and reads queue behind writes: under a concurrent 16 MiB PUT load GET
 *	  falls to 0.40x (831 -> 331 ops/s) with p50 3.3x (3.6 -> 12.0 ms),
 *	  under a 1 MiB load to 0.67x, and GET p99 under either is 1.6-1.8x.
 *	  The fix shape is a per-zone sequencer: a write takes its offset and
 *	  the pointer's advance under dev->lock, drops the lock across the
 *	  pwrite, and the sequencer issues a zone's writes in offset order, one
 *	  at a time, so reads and other zones' writes no longer queue behind
 *	  the drive. Not built: a conventional (CMR) device is unchanged, and a
 *	  host-managed drive trades this throughput for not fail-stopping.
 *
 *	  The fault and slow-file wrappers stand between a device and its
 *	  backend in the unit suite and tier 2. They reach the inner backend
 *	  through its ops, not cs_io_read/cs_io_write, so that the rate and
 *	  slot bookkeeping is the outer backend's alone.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_io.h"

#include "chunkstore/cs_io_dev.h"
#include "chunkstore/cs_wcache.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <limits.h>
#include <linux/falloc.h>
#include <linux/blkzoned.h>
#include <linux/fs.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/sysmacros.h>
#include <sys/utsname.h>
#include <limits.h>
#include <unistd.h>

#include "common/clock.h"
#include "common/log.h"

void cs_io_close(cs_io *io)
{
	if (io)
		io->ops->close(io);
}

/*
 * cs_io_zone_bound
 *		The most zones `io` can have: its size in zone_bytes steps, a runt last zone included.
 *		0 on a device without zones.
 */
uint64_t cs_io_zone_bound(cs_io *io)
{
	if (io->zoned == CS_ZONED_NONE || io->zone_bytes == 0)
		return 0;
	uint64_t size = cs_io_size(io);
	return size / io->zone_bytes + (size % io->zone_bytes != 0);
}

/*
 * cs_io_report_zones_all
 *		Every zone from zone 0 into `out`, which holds `max`, by repeated report_zones calls.
 *
 * `*answered` is how many zones the device gave before it said there were no more (a report of 0
 * zones) or `max` was reached: a backend may answer fewer than asked, so a short answer is not the
 * end, only an empty one is. A zone answered out of place -- its start not where its number puts
 * it -- is ISO_ERR_CORRUPT, since every reader indexes the table by zone number. Any other error
 * is the backend's, and `out` is then only partly filled.
 */
iso_err cs_io_report_zones_all(cs_io *io, cs_io_zone *out, uint64_t max, uint64_t *answered)
{
	*answered = 0;
	while (*answered < max) {
		size_t want = (size_t)ISO_MIN(max - *answered, (uint64_t)CS_IO_REPORT_BATCH);
		size_t got = 0;
		iso_err rc = cs_io_report_zones(io, *answered, out + *answered, want, &got);
		if (rc != ISO_OK)
			return rc;
		if (got == 0)
			break;
		got = ISO_MIN(got, want);
		for (size_t i = 0; i < got; i++)
			if (out[*answered + i].start != (*answered + i) * io->zone_bytes)
				return ISO_ERR_CORRUPT;
		*answered += got;
	}
	return ISO_OK;
}

/* ------------------------------------------------------------------ synchronous backend */

typedef struct {
	cs_io base;
	int fd;
	uint64_t size;
	bool is_block_device;
	int claim_fd; /* the O_EXCL claim on a block device, or -1; held until close */
	int medium_fd; /* O_DIRECT, for read_medium (#355), or -1: see cs_io_dev_medium_open */
} sync_io;

void cs_io_sync_opts_defaults(cs_io_sync_opts *o)
{
	memset(o, 0, sizeof *o);
	o->direct = true;
	o->block_size = CS_DEFAULT_BLOCK_SIZE;
}

static iso_err sync_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	sync_io *io = (sync_io *)base;
	uint8_t *p = buf;
	size_t done = 0;

	while (done < len) {
		ssize_t n = pread(io->fd, p + done, len - done, (off_t)(off + done));
		if (n < 0) {
			if (errno == EINTR)
				continue;
			CS_IO_ERR(base, false);
			return iso_err_from_errno(errno);
		}
		if (n == 0) {
			/* Reading past the end of the device is a caller bug, not a transient
			 * condition; returning short would let it go unnoticed. */
			CS_IO_ERR(base, false);
			return ISO_ERR_IO;
		}
		done += (size_t)n;
	}

	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
	return ISO_OK;
}

static iso_err sync_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	iso_err rc = cs_io_dev_medium_read(base, ((sync_io *)base)->medium_fd, buf, len, off);
	return rc == ISO_ERR_UNSUPPORTED ? sync_read(base, buf, len, off) : rc;
}

static iso_err sync_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	sync_io *io = (sync_io *)base;
	if (base->read_only)
		return ISO_ERR_PERM;

	/* One loop for the whole tree, in `iso_pwrite_full`: the arithmetic here was always right,
	 * but two copies of it elsewhere had drifted, so there is now one. */
	int e = iso_pwrite_full(io->fd, buf, len, off);
	if (e != 0) {
		iso_err rc = iso_err_from_errno(e);
		/* A filesystem out of room (ENOSPC, EDQUOT: ISO_ERR_FULL) refused the write with nothing
		 * wrong with the medium (#206). The device counts that as `host_nospc`; counted here
		 * it would read, in the device report and the admin page, as a disk returning errors. */
		if (rc != ISO_ERR_FULL)
			CS_IO_ERR(base, true);
		return rc;
	}

	CS_IO_COUNT(base->writes, 1);
	CS_IO_COUNT(base->bytes_written, len);
	return ISO_OK;
}

static iso_err sync_flush(cs_io *base)
{
	sync_io *io = (sync_io *)base;
	if (base->read_only)
		return ISO_OK;

	while (fdatasync(io->fd) != 0) {
		if (errno == EINTR)
			continue;
		CS_IO_ERR(base, true);
		return iso_err_from_errno(errno);
	}
	CS_IO_COUNT(base->flushes, 1);
	return ISO_OK;
}

const char *cs_zoned_model_name(cs_zoned_model m)
{
	switch (m) {
	case CS_ZONED_NONE:
		return "conventional";
	case CS_ZONED_HOST_AWARE:
		return "host-aware";
	case CS_ZONED_HOST_MANAGED:
		return "host-managed";
	}
	return "?";
}

/*
 * The root the sysfs lookups below start from. Only a unit test changes it, to a fake tree in its
 * temporary directory, and it does so before any device is opened.
 */
const char *cs_io_sysfs_root = "/sys";

/*
 * When set, called on a copy of the stat (fd -1, before the open) or fstat (the descriptor, after
 * it) that cs_io_dev_open reads `path`'s zoned model from, and free to change that copy's mode and
 * device number. NULL in every program; a unit test sets it, before any device is opened and only
 * for its own call, so that a regular file reads as a block device whose number a fake sysfs tree
 * calls host-managed. It changes only what the model is read from, never the reading itself, so
 * the stat, S_ISBLK and sysfs lookups the open makes all run in the suite, and a mutant of either
 * reading is seen there (plan 3b-4-z8, round-2 review R2). The descriptor's size, its block-device
 * flag and its geometry come from the real fstat, or a test image would be driven as a drive.
 * Release builds keep it so the gate's release suite runs the tests that need it.
 */
void (*cs_io_dev_stat_hook)(const char *path, int fd, struct stat *st);

/*
 * cs_io_dev_stat_model
 *		The zoned model of what `st` describes, and its sysfs queue directory in `qdir`.
 *
 * CS_ZONED_NONE, and `qdir` left as it was, for anything that is not a block device: a file is
 * never zoned. A block device is looked up by its device number (cs_io_sysfs_zoned). Reads sysfs
 * only; holds no lock.
 */
cs_zoned_model cs_io_dev_stat_model(const struct stat *st, char *qdir, size_t qdirsize)
{
	if (!S_ISBLK(st->st_mode))
		return CS_ZONED_NONE;
	return cs_io_sysfs_zoned(st->st_rdev, qdir, qdirsize);
}

/* The zoned model cs_io_dev_open reads for `path` from `st`, through the test's hook when set. */
static cs_zoned_model dev_open_model(const char *path, int fd, const struct stat *st, char *qdir,
				     size_t qdirsize)
{
	struct stat seen = *st;
	if (cs_io_dev_stat_hook)
		cs_io_dev_stat_hook(path, fd, &seen);
	return cs_io_dev_stat_model(&seen, qdir, qdirsize);
}

/*
 * cs_io_sysfs_queue_read
 *		Read one line of the sysfs queue attribute `attr` in the queue directory `qdir` (as
 *		cs_io_sysfs_zoned found it) into `out`, without its newline.
 *
 * False when the attribute cannot be opened or read; `out` is then not a string to use.
 */
bool cs_io_sysfs_queue_read(const char *qdir, const char *attr, char *out, size_t outsize)
{
	char path[PATH_MAX + 64];
	snprintf(path, sizeof path, "%s/%s", qdir, attr);
	FILE *f = fopen(path, "re");
	if (!f)
		return false;
	bool ok = fgets(out, (int)outsize, f) != NULL;
	fclose(f);
	if (ok) {
		char *nl = strchr(out, '\n');
		if (nl)
			*nl = '\0';
	}
	return ok;
}

/*
 * cs_io_sysfs_zoned
 *		The zoned model of the block device numbered `rdev`, and the sysfs queue directory its
 *		zone attributes are read from.
 *
 * The device is found by its number, not by the name it was opened under (plan 3b-4-z4, R4):
 * `<root>/dev/block/M:m` is a link into the device tree whatever the path was -- a by-id or by-path
 * link, a `/dev/mapper` name, a partition -- where `/sys/block/<basename>` exists only for a
 * kernel name like `sdb`, and a drive opened by its by-id link read as conventional, so its
 * discard was a BLKDISCARD and not a zone reset. The link is resolved before anything is taken
 * off it: its `..` is `<root>/dev`, not the parent device. A partition has no queue of its own;
 * its directory holds a `partition` file and its parent's `queue/` is the drive's.
 *
 * Writes the queue directory into `qdir` and returns the model. CS_ZONED_NONE when there is no
 * such directory or no `zoned` attribute (a kernel that predates zoned devices, a device that is
 * not a block device), with `qdir` then the empty string.
 */
cs_zoned_model cs_io_sysfs_zoned(dev_t rdev, char *qdir, size_t qdirsize)
{
	char link[PATH_MAX];
	char dir[PATH_MAX];
	char probe[PATH_MAX + 16];

	qdir[0] = '\0';
	snprintf(link, sizeof link, "%s/dev/block/%u:%u", cs_io_sysfs_root, major(rdev),
		 minor(rdev));
	if (!realpath(link, dir))
		return CS_ZONED_NONE;

	snprintf(probe, sizeof probe, "%s/partition", dir);
	if (access(probe, F_OK) == 0) {
		char *slash = strrchr(dir, '/');
		if (!slash || slash == dir)
			return CS_ZONED_NONE;
		*slash = '\0';
	}
	snprintf(qdir, qdirsize, "%s/queue", dir);

	char model[32];
	if (!cs_io_sysfs_queue_read(qdir, "zoned", model, sizeof model)) {
		qdir[0] = '\0';
		return CS_ZONED_NONE;
	}
	if (strcmp(model, "host-managed") == 0)
		return CS_ZONED_HOST_MANAGED;
	if (strcmp(model, "host-aware") == 0)
		return CS_ZONED_HOST_AWARE;
	return CS_ZONED_NONE;
}

/*
 * cs_io_sysfs_zoned_for_path
 *		cs_io_sysfs_zoned for the device `path` names, following every link to it, and that
 *		device's number in `*rdev`.
 *
 * What cs_io_dev_open and cs_io_probe ask of the name they were given, so the lookup by number
 * is reached from a name in a unit test: a block node made with mknod under a by-id link stands
 * for the drive, which no test may open (plan 3b-4-z4, R4; z4 review F1). Anything that is not a
 * block device -- a file, a character device, a path that does not exist -- is CS_ZONED_NONE
 * with `*rdev` 0 and `qdir` empty. Opens nothing. The caller that holds the device open compares
 * `*rdev` with its descriptor's st_rdev: the name may have been pointed elsewhere between its open
 * and this stat, and then the answer is not the open device's.
 */
cs_zoned_model cs_io_sysfs_zoned_for_path(const char *path, dev_t *rdev, char *qdir,
					  size_t qdirsize)
{
	struct stat st;

	*rdev = 0;
	qdir[0] = '\0';
	if (stat(path, &st) != 0 || !S_ISBLK(st.st_mode))
		return CS_ZONED_NONE;
	*rdev = st.st_rdev;
	return cs_io_sysfs_zoned(st.st_rdev, qdir, qdirsize);
}

/*
 * kernel_below
 *		True when the kernel release `release` ("6.12.0-55.el10.x86_64") is below `major`.`minor`,
 *		or does not begin with two numbers: a release that cannot be read counts as old, since
 *		all that rides on the answer is a warning.
 */
static bool kernel_below(const char *release, unsigned long major, unsigned long minor)
{
	char *end;
	errno = 0;
	unsigned long got_major = strtoul(release, &end, 10);
	if (end == release || *end != '.' || errno)
		return true;
	const char *rest = end + 1;
	unsigned long got_minor = strtoul(rest, &end, 10);
	if (end == rest || errno)
		return true;
	return got_major < major || (got_major == major && got_minor < minor);
}

/*
 * cs_io_hm_order_warning
 *		Whether a host-managed drive's writes may reach its zones out of order under this
 *		kernel, and if so the warning, naming the drive, the kernel, its scheduler and the fix.
 *
 * Before 6.10 the block layer kept writes to a sequential zone in order only under the
 * mq-deadline scheduler (its zone write locking); 6.10 plugs zone writes in the block layer
 * itself, for every scheduler (plan 3b-4-z4, R5). A write that reaches a zone off its pointer is
 * refused by the drive. EL kernels carry block-layer work back under old numbers, so the version
 * can be wrong either way: this only warns, and z8's O_DIRECT with one write in flight per zone is
 * the protection. `qdir` is the queue directory cs_io_sysfs_zoned found; its `scheduler` names the
 * one in use in brackets ("[mq-deadline] kyber none"), or alone when the queue has no choice.
 * `release` is the kernel's, or NULL for this one's (uname). Returns true with the warning in
 * `out` when the kernel is below 6.10 and the scheduler is not mq-deadline (or cannot be read);
 * false, with `out` untouched, otherwise. Reads two sysfs-sized values; holds no lock.
 */
bool cs_io_hm_order_warning(const char *path, const char *qdir, const char *release, char *out,
			    size_t outsize)
{
	struct utsname uts;
	if (!release) {
		if (uname(&uts) != 0)
			return false;
		release = uts.release;
	}
	if (!kernel_below(release, 6, 10))
		return false;

	char line[256];
	char sched[64] = "unknown";
	if (cs_io_sysfs_queue_read(qdir, "scheduler", line, sizeof line)) {
		const char *lb = strchr(line, '[');
		const char *rb = lb ? strchr(lb, ']') : NULL;
		const char *from = lb && rb ? lb + 1 : line;
		size_t len = lb && rb ? (size_t)(rb - from) : strcspn(line, " \t");
		if (len >= sizeof sched)
			len = sizeof sched - 1;
		if (len) {
			memcpy(sched, from, len);
			sched[len] = '\0';
		}
	}
	if (strcmp(sched, "mq-deadline") == 0)
		return false;
	snprintf(out, outsize,
		 "%s is a host-managed drive on kernel %s with the I/O scheduler %s. Kernels before "
		 "6.10 keep the writes to a sequential zone in order only under mq-deadline, and a "
		 "write that reaches a zone out of order is refused by the drive: set mq-deadline "
		 "(`echo mq-deadline > %s/scheduler`, or a udev rule that does it at boot), or run a "
		 "6.10 or later kernel. A kernel that carries zone write plugging back under an older "
		 "number is safe as it is; this is a warning, not a refusal.",
		 path, release, sched, qdir);
	return true;
}

/*
 * cs_io_sysfs_zoned_cap_warning
 *		The warning for the conventional-looking block device numbered `rdev` when the drive says
 *		it is shingled underneath (plan 3b-4-z4, R13), or false.
 *
 * A host-aware drive is shown as `queue/zoned = none` since 6.9, and a drive-managed one always
 * was: both take random writes and rewrite whole bands behind the host's back, so a chunk write
 * can stall for seconds. The drive says so in VPD page B1h's ZONED field, which sd.c decodes at
 * every scan into the SCSI disk's `zoned_cap` attribute (`(page[8] >> 4) & 3`: host-aware,
 * drive-managed, or none); that attribute is read here, under the drive's directory, rather than
 * the page by an SG_IO of our own. A kernel before 6.9 (EL9's 5.14) still shows a host-aware drive
 * as `queue/zoned = host-aware`; the format lays it out as conventional all the same (only a
 * host-managed drive's segments are zones), so it is warned about from that word alone, with no
 * zoned_cap needed (z4 review F6). A host-managed device, one sysfs does not know, one that is
 * not a SCSI disk (NVMe, virtio) or whose kernel lacks the attribute is not warned about. On true
 * `out` holds the warning, naming `path`, what the drive said and what to use instead.
 */
bool cs_io_sysfs_zoned_cap_warning(dev_t rdev, const char *path, char *out, size_t outsize)
{
	char qdir[PATH_MAX];
	cs_zoned_model model = cs_io_sysfs_zoned(rdev, qdir, sizeof qdir);
	if (model == CS_ZONED_HOST_AWARE) {
		snprintf(out, outsize,
			 "%s is a host-aware shingled (SMR) drive (the kernel's queue/zoned says "
			 "host-aware). avoid: drive-managed-style latency cliffs under random writes "
			 "-- the drive rewrites whole bands behind the host's back, so a write can "
			 "stall for seconds. It is formatted as a conventional drive; use a "
			 "conventional (CMR) drive, or a host-managed one, instead.",
			 path);
		return true;
	}
	if (model != CS_ZONED_NONE || !qdir[0])
		return false;

	/* The drive's directory is the queue directory's parent; its SCSI disk is the one entry
	 * under device/scsi_disk/, named for its H:C:T:L. */
	char sd[PATH_MAX + 32];
	snprintf(sd, sizeof sd, "%.*s/device/scsi_disk", (int)(strlen(qdir) - strlen("/queue")),
		 qdir);
	DIR *d = opendir(sd);
	if (!d)
		return false;
	char cap[64] = "";
	bool found = false;
	struct dirent *e;
	while (!found && (e = readdir(d)) != NULL) {
		if (e->d_name[0] == '.')
			continue;
		char disk[PATH_MAX + 320];
		snprintf(disk, sizeof disk, "%s/%s", sd, e->d_name);
		found = cs_io_sysfs_queue_read(disk, "zoned_cap", cap, sizeof cap);
	}
	closedir(d);
	if (!found || (strcmp(cap, "host-aware") != 0 && strcmp(cap, "drive-managed") != 0))
		return false;
	snprintf(out, outsize,
		 "%s reports itself a %s shingled (SMR) drive (VPD page B1h) and the kernel "
		 "presents it as conventional. avoid: drive-managed-style latency cliffs under "
		 "random writes -- the drive rewrites whole bands behind the host's back, so a write "
		 "can stall for seconds. It is formatted as a conventional drive; use a conventional "
		 "(CMR) drive, or a host-managed one, instead.",
		 path, cap);
	return true;
}

/*
 * cs_io_drive_managed_warning
 *		cs_io_sysfs_zoned_cap_warning for the device at `path`: false for anything that is not a
 *		block device (a file, a path that does not exist), so `isod device init` may ask of any
 *		path it is given. Opens nothing; follows a link to the device it names.
 */
bool cs_io_drive_managed_warning(const char *path, char *out, size_t outsize)
{
	struct stat st;
	if (stat(path, &st) != 0 || !S_ISBLK(st.st_mode))
		return false;
	return cs_io_sysfs_zoned_cap_warning(st.st_rdev, path, out, outsize);
}

/* One `queue/rotational` file: 1 or 0 when it holds exactly that (and a newline), else -1. */
static int rotational_file(const char *path)
{
	FILE *f = fopen(path, "re");
	if (!f)
		return -1;
	char buf[8] = "";
	bool ok = fgets(buf, (int)sizeof buf, f) != NULL;
	fclose(f);
	if (!ok)
		return -1;
	if (strcmp(buf, "1\n") == 0 || strcmp(buf, "1") == 0)
		return 1;
	if (strcmp(buf, "0\n") == 0 || strcmp(buf, "0") == 0)
		return 0;
	return -1;
}

/*
 * cs_io_devnum_rotational
 *		Whether sysfs says the device numbered maj:min spins: 1 it does, 0 it does not, -1 unknown.
 *
 * Reads <sysfs_root>/dev/block/maj:min/queue/rotational (sysfs_root NULL is "/sys"). A partition
 * has no queue of its own; its entry there is a symlink into its disk's directory, so the disk's
 * queue is "../queue" from it, and that path is handed to the kernel as it is -- the ".." is
 * resolved after the symlink, which is the point, so it must never be shortened as a string. A
 * device-mapper or md device has a queue of its own and answers for itself. Anything else -- no
 * entry (the anonymous 0:N device of tmpfs, overlayfs or a btrfs subvolume), no such file, or a
 * value other than 0 or 1 -- is unknown. Touches nothing but the files it reads.
 */
int cs_io_devnum_rotational(const char *sysfs_root, unsigned maj, unsigned min)
{
	if (!sysfs_root)
		sysfs_root = "/sys";
	char path[PATH_MAX];
	snprintf(path, sizeof path, "%s/dev/block/%u:%u/queue/rotational", sysfs_root, maj, min);
	int r = rotational_file(path);
	if (r >= 0)
		return r;
	snprintf(path, sizeof path, "%s/dev/block/%u:%u/../queue/rotational", sysfs_root, maj, min);
	return rotational_file(path);
}

/*
 * cs_io_path_is_rotational
 *		True only when the medium under `path` is known to spin.
 *
 * `path` is a block device -- its own number is asked -- or a file, whose filesystem's device is
 * asked. stat(), not lstat(): an operator names a disk by its /dev/disk/by-id link. Unknown is
 * false, so a caller that warns on true stays quiet on tmpfs and in a VM guest's overlay, where
 * nothing is known. Advisory only; sysfs_root as cs_io_devnum_rotational.
 */
bool cs_io_path_is_rotational(const char *path, const char *sysfs_root)
{
	struct stat st;
	if (!path || stat(path, &st) != 0)
		return false;
	dev_t d = S_ISBLK(st.st_mode) ? st.st_rdev : st.st_dev;
	return cs_io_devnum_rotational(sysfs_root, major(d), minor(d)) == 1;
}

iso_err cs_io_dev_discard(const cs_io_dev *d, uint64_t off, uint64_t len)
{
	/* On a host-managed device this is a zone reset, the only way to make a sequential zone
	 * writable again (cs_io_blkzone.c). A host-aware drive is laid out conventional, so a segment
	 * is not a zone and a reset of the zones a range covers could take another segment's records
	 * with it: it gets the discard every conventional device gets (#1283). */
	if (d->is_block_device && d->zoned == CS_ZONED_HOST_MANAGED)
		return cs_io_blkzone_reset(d->fd, off, len);

	if (d->is_block_device) {
		uint64_t range[2] = { off, len };
		if (ioctl(d->fd, BLKDISCARD, &range) == 0)
			return ISO_OK;
		/* Not every device supports discard, and a device that does not is not broken. */
		if (errno == EOPNOTSUPP || errno == ENOTTY)
			return ISO_ERR_UNSUPPORTED;
		return iso_err_from_errno(errno);
	}

	/* On a file, punching a hole both frees the space and reads back as zeroes, which is what
	 * a discarded segment should look like. */
	if (fallocate(d->fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, (off_t)off,
		      (off_t)len) == 0)
		return ISO_OK;
	if (errno == EOPNOTSUPP)
		return ISO_ERR_UNSUPPORTED;
	return iso_err_from_errno(errno);
}

iso_err cs_io_dev_room(const cs_io_dev *d, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	*avail = *total = *grow = 0;
	if (d->is_block_device || d->fd < 0)
		return ISO_ERR_UNSUPPORTED;
	struct statvfs v;
	struct stat st;
	if (fstatvfs(d->fd, &v) != 0 || fstat(d->fd, &st) != 0)
		return iso_err_from_errno(errno);
	/* What the file does not hold yet: its holes. `st_blocks` counts 512-byte units whatever the
	 * filesystem's block, and can exceed the size (metadata, blocks past the end), hence the
	 * floor at 0. */
	uint64_t held = (uint64_t)st.st_blocks * 512u;
	*grow = (uint64_t)st.st_size > held ? (uint64_t)st.st_size - held : 0;
	/* As `df` counts it (#183): what an unprivileged writer may take, and the size without the
	 * root reserve, which nobody but root can write into either. */
	uint64_t reserve = v.f_bfree > v.f_bavail ? (uint64_t)(v.f_bfree - v.f_bavail) : 0;
	uint64_t blocks = (uint64_t)v.f_blocks > reserve ? (uint64_t)v.f_blocks - reserve : 0;
	*avail = (uint64_t)v.f_bavail * (uint64_t)v.f_frsize;
	*total = blocks * (uint64_t)v.f_frsize;
	return ISO_OK;
}

/*
 * cs_io_zone_from_blk
 *		One kernel zone descriptor, in sectors, as a cs_io_zone, in bytes.
 *
 * Split from the ioctl so the unit suite can feed it hand-built descriptors: no zoned block
 * device exists on the hosts that run it. A conventional zone's pointer is its end, as zone_wp
 * answers; a capacity the kernel does not vouch for (no BLK_ZONE_REP_CAPACITY, before 5.9) is the
 * zone's length, which is what such a drive has.
 */
void cs_io_zone_from_blk(const struct blk_zone *b, bool has_capacity, cs_io_zone *out)
{
	out->start = b->start * 512;
	out->len = b->len * 512;
	out->capacity = (has_capacity ? b->capacity : b->len) * 512;
	out->conventional = b->type == BLK_ZONE_TYPE_CONVENTIONAL;
	out->wp = out->conventional ? out->start + out->len : b->wp * 512;
	out->cond = out->conventional ? CS_ZONE_COND_NOT_WP : b->cond;
}

/*
 * cs_io_zone_survey_report
 *		Take one BLKREPORTZONE answer into a survey of the conventional zones at the front of
 *		a drive and the capacity of the first sequential zone behind them.
 *
 * Returns true when the survey is complete: a sequential zone was met, and `*capacity` is its
 * writable bytes (its length when the kernel does not fill the field: BLK_ZONE_REP_CAPACITY,
 * Linux 5.9 and later). Otherwise every zone of the report was conventional, `*conventional`
 * has grown by their number and `*next_sector` is where the next report starts. The caller
 * zeroes all three before the first report. Split from cs_io_blkzone.c's ioctl loop so the unit
 * suite decides it over built reports (z4 review F4).
 *
 * NOTE: the caller stops on a failed or empty report with `*capacity` still 0, which
 * cs_zoned_geometry_check reads as "not known" and passes -- this check fails open. At a store's
 * open that costs nothing: the zone table cs_zonetab_load reads next asks the same reports and
 * a failed one fails the open (plan 3b-4, z7a). At the format nothing else refuses such a drive.
 *
 * XXX: one zone stands for all of them. A drive whose later zones have a smaller capacity passes;
 * the zone table holds every zone's capacity but nothing compares it yet (z4 review F4).
 */
bool cs_io_zone_survey_report(const struct blk_zone_report *rep, uint64_t *conventional,
			      uint64_t *capacity, uint64_t *next_sector)
{
	bool has_capacity = (rep->flags & BLK_ZONE_REP_CAPACITY) != 0;

	for (unsigned i = 0; i < rep->nr_zones; i++) {
		const struct blk_zone *z = &rep->zones[i];
		if (z->type != BLK_ZONE_TYPE_CONVENTIONAL) {
			*capacity = (has_capacity ? z->capacity : z->len) * 512;
			return true;
		}
		(*conventional)++;
		*next_sector = z->start + z->len;
	}
	return false;
}

static iso_err sync_report_zones(cs_io *base, uint64_t zone, cs_io_zone *out, size_t n,
				 size_t *got)
{
	sync_io *io = (sync_io *)base;
	cs_io_dev d = { .fd = io->fd,
			.size = io->size,
			.is_block_device = io->is_block_device,
			.zoned = base->zoned,
			.zone_bytes = base->zone_bytes };
	return cs_io_dev_report_zones(&d, zone, out, n, got);
}

static iso_err sync_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	sync_io *io = (sync_io *)base;
	cs_io_dev d = { .fd = io->fd,
			.size = io->size,
			.is_block_device = io->is_block_device,
			.zoned = base->zoned,
			.zone_bytes = base->zone_bytes };
	return cs_io_dev_zone_wp(&d, off, wp);
}

static iso_err sync_discard(cs_io *base, uint64_t off, uint64_t len)
{
	sync_io *io = (sync_io *)base;
	if (base->read_only)
		return ISO_ERR_PERM;

	cs_io_dev d = { .fd = io->fd,
			.size = io->size,
			.is_block_device = io->is_block_device,
			.zoned = base->zoned,
			.zone_bytes = base->zone_bytes };
	return cs_io_dev_discard(&d, off, len);
}

static iso_err sync_room(cs_io *base, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	sync_io *io = (sync_io *)base;
	cs_io_dev d = { .fd = io->fd, .size = io->size, .is_block_device = io->is_block_device };
	return cs_io_dev_room(&d, avail, total, grow);
}

static uint64_t sync_size(cs_io *base)
{
	return ((sync_io *)base)->size;
}

static void sync_close(cs_io *base)
{
	sync_io *io = (sync_io *)base;
	if (io->fd >= 0) {
		/* After the close's checkpoint, which flushed itself: nothing new is made durable
		 * here, but a failure means something was not, and is said (#438, minor 65). */
		if (!base->read_only && fdatasync(io->fd) != 0)
			LOG_ERR("chunkstore: the last fdatasync of a device as it closed failed: %s; "
				"what it wrote since its last checkpoint may not be on it. Check the "
				"disk",
				strerror(errno));
		close(io->fd);
	}
	if (io->claim_fd >= 0)
		close(io->claim_fd);
	if (io->medium_fd >= 0)
		close(io->medium_fd);
	free(io);
}

static int sync_fd(cs_io *base)
{
	return ((sync_io *)base)->fd;
}

static const cs_io_ops sync_ops = {
	.name = "sync",
	.fd = sync_fd,
	.read = sync_read,
	.read_medium = sync_read_medium,
	.write = sync_write,
	.flush = sync_flush,
	.discard = sync_discard,
	.zone_wp = sync_zone_wp,
	.report_zones = sync_report_zones,
	.room = sync_room,
	.size = sync_size,
	.close = sync_close,
};

/*
 * cs_io_open_flags
 *		The open(2) flags cs_io_dev_open uses. `is_blk` is whether the path is a block device and
 *		`host_managed` whether it is a host-managed one, both read by name before the open.
 *
 * A block device opened read-write is opened O_EXCL (plan 28h, 4086, P1-26; #409, #491): the
 * kernel then refuses, with EBUSY, a device that is mounted, claimed by LVM, md or device-mapper,
 * or open read-write by a running isod, whose own opens take the same claim. A claim belongs to
 * one open file, so a second read-write open of a device in one process is refused too: every
 * caller opens a device once for its lifetime. Read-only opens take no claim and are never
 * refused by one, so a look at a running node's drive is allowed. A block device never gets
 * O_CREAT, which with O_EXCL means "fail if it exists", and a drive always does.
 *
 * A host-managed drive is always opened O_DIRECT, whatever `direct` asked and writable or not
 * (plan 3b-4-z8, R5). A sequential zone refuses a write that does not start at its write
 * pointer, and buffered writeback promises no order: the kernel's zone write plug (Linux 6.10+,
 * block/blk-zoned.c) fails such a bio before it becomes a request, the page is lost as an async
 * write error, and the next flush fail-stops the device. z12's soak saw exactly that on a
 * healthy drive. A read-only open is direct too, so that a look never reads ahead past a pointer,
 * which a ZBC drive may answer with an error. This is the zonefs rule. For a host-managed drive
 * the claim matters twice over: two writers would each move zone write pointers under the other
 * (plan 3b-4-z4, R9).
 *
 * NOTE: `host_managed` without `is_blk` arises only under cs_io_dev_stat_hook, a unit test's
 * stand-in for a drive; it is claimed and never created all the same, so the stand-in's flags
 * are a drive's. Pure, so the unit tests pin every decision without a block device.
 */
int cs_io_open_flags(bool read_only, bool direct, bool create, bool is_blk, bool host_managed)
{
	int flags = (read_only ? O_RDONLY : O_RDWR) | O_CLOEXEC;
	if (create && !read_only && !is_blk && !host_managed)
		flags |= O_CREAT;
	if (direct || host_managed)
		flags |= O_DIRECT;
	/* The kernel's own answer to "is anything else using this disk": a mount, a volume
	 * manager, another isod. A format that asked anything less could erase a mounted disk. */
	if (!read_only && (is_blk || host_managed))
		flags |= O_EXCL;
	return flags;
}

/*
 * cs_io_dev_medium_open
 *		The O_DIRECT descriptor a buffered device reads its medium through (#355).
 *
 * A second descriptor of the file `fd` is open on, read-only and O_DIRECT, for the backend's
 * `read_medium`. Reopened through /proc/self/fd, not by path: the path names whatever is there
 * now, and the descriptor must be of the file the device has open. Returns -1 when none is
 * wanted or none can be had: `fd` is O_DIRECT already (its own reads reach the medium), or its
 * filesystem refuses O_DIRECT (EINVAL: tmpfs, where the cache is the medium). Any other failure
 * is said at WARN, naming the path, and also returns -1: the device works, and its scrub and
 * probes read through the cache. The caller owns a descriptor it is given and closes it with
 * the device. Opening takes no claim: a block device's O_EXCL claim is on `fd`'s open file.
 */
int cs_io_dev_medium_open(int fd, const char *path)
{
	int fl = fcntl(fd, F_GETFL);
	if (fl < 0 || (fl & O_DIRECT))
		return -1;
	char self[64];
	snprintf(self, sizeof self, "/proc/self/fd/%d", fd);
	int m = open(self, O_RDONLY | O_DIRECT | O_CLOEXEC);
	if (m >= 0)
		return m;
	/* EINVAL is a filesystem without direct I/O (tmpfs), whose pages are its medium: a read
	 * through the cache is a read of it. Anything else is a scrub that will read memory and
	 * believe it read the disk, which an operator must hear about. */
	if (errno != EINVAL)
		LOG_WARN("chunkstore: %s: no direct descriptor to scrub and probe it through (%s); "
			 "they will read through the page cache and may not see a failing disk. "
			 "Check that /proc is mounted",
			 path, strerror(errno));
	return -1;
}

/*
 * cs_io_dev_medium_err
 *		What a direct pread that failed with `e`, `done` bytes into the range, makes of it.
 *
 * ISO_ERR_UNSUPPORTED only for EINVAL on the first pread (`done` 0): the kernel refusing the
 * direct read itself -- a device whose logical block is larger than ours, or a filesystem that
 * took O_DIRECT at open and refuses it on a read -- never the medium refusing data; the caller
 * then reads through the cache, having counted nothing. Every other failure is the medium's and
 * is returned as a refused read the caller counts. In particular ENOTSUP and ENOSYS, which
 * iso_err_from_errno maps to UNSUPPORTED, are ISO_ERR_IO here: passed through, they would send
 * the caller to the cache for an answer after it had counted an error, and the read the scrub
 * exists to make would be answered from memory (#1238). An EINVAL after part of the range
 * was read is no refusal of direct I/O either (the first pread was taken), so it is returned as
 * it maps, ISO_ERR_INVAL, and counted.
 */
iso_err cs_io_dev_medium_err(int e, size_t done)
{
	if (e == EINVAL && done == 0)
		return ISO_ERR_UNSUPPORTED;
	iso_err rc = iso_err_from_errno(e);
	return rc == ISO_ERR_UNSUPPORTED ? ISO_ERR_IO : rc;
}

/*
 * cs_io_dev_medium_read
 *		Read [off, off + len) whole through `medium_fd` into `buf` (#355).
 *
 * Counts the read on `base` as the backend's own reads are counted: one read and `len` bytes on
 * success, one read error on a refused read (any error but UNSUPPORTED; see
 * cs_io_dev_medium_err). Returns ISO_ERR_UNSUPPORTED, having read nothing and counted nothing,
 * when `medium_fd` is -1, when the request is not aligned to the block size (said once at WARN:
 * every caller passes a cs_thread_buf of whole blocks, and one that does not would lose the
 * medium read without a word), or when the kernel refuses the direct read itself (EINVAL on the
 * first pread, said once at WARN). On UNSUPPORTED the caller reads through its own descriptor.
 * Takes no lock; the slot accounting is the caller's (cs_io_read_medium_from).
 *
 * The kernel writes back any dirty pages of the range before a direct read of it
 * (filemap_write_and_wait_range, for a block device and for ext4 and xfs alike), so a block
 * written through the buffered descriptor and not yet flushed is read as the device holds it
 * after that writeback -- the medium's answer, never the cache's.
 */
iso_err cs_io_dev_medium_read(cs_io *base, int medium_fd, void *buf, size_t len, uint64_t off)
{
	uint64_t bs = base->block_size ? base->block_size : CS_DEFAULT_BLOCK_SIZE;
	if (medium_fd < 0)
		return ISO_ERR_UNSUPPORTED;
	if (len % bs || off % bs || (uintptr_t)buf % bs) {
		static atomic_bool said_unaligned;
		if (!atomic_exchange(&said_unaligned, true))
			LOG_WARN("chunkstore: a medium read of %zu bytes at %" PRIu64 " is not aligned "
				 "to the %" PRIu64 "-byte block and was read through the page cache; "
				 "its caller must pass a block-aligned buffer (cs_thread_buf)",
				 len, off, bs);
		return ISO_ERR_UNSUPPORTED;
	}

	uint8_t *p = buf;
	size_t done = 0;
	while (done < len) {
		ssize_t n = pread(medium_fd, p + done, len - done, (off_t)(off + done));
		if (n < 0) {
			if (errno == EINTR)
				continue;
			iso_err rc = cs_io_dev_medium_err(errno, done);
			if (rc == ISO_ERR_UNSUPPORTED) {
				/* Counted as a read error it would score a healthy block bad and
				 * retire it, so the caller reads through the cache instead, and an
				 * operator hears it once. */
				static atomic_bool said;
				if (!atomic_exchange(&said, true))
					LOG_WARN("chunkstore: a direct read was refused (EINVAL); scrubs "
						 "and probes read through the page cache and may not see "
						 "a failing disk. Check the device's logical block size "
						 "against the chunkstore's block size");
				return rc;
			}
			CS_IO_ERR(base, false);
			return rc;
		}
		if (n == 0) {
			CS_IO_ERR(base, false);
			return ISO_ERR_IO;
		}
		done += (size_t)n;
	}
	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
	return ISO_OK;
}

/*
 * cs_io_dev_may_open_buffered
 *		Whether an open refused with `open_errno` may be tried again without O_DIRECT.
 *
 * Only EINVAL, which is how a filesystem that does not do direct I/O (tmpfs, where the unit suite
 * may run) refuses the flag, and never for a host-managed drive: a buffered descriptor on one is
 * the fault O_DIRECT is there to prevent, so its open is refused instead (plan 3b-4-z8). A real
 * zoned block device never refuses O_DIRECT, so only a unit test reaches the host-managed side,
 * through cs_io_dev_stat_hook and a file on a filesystem that refuses the flag.
 */
bool cs_io_dev_may_open_buffered(int open_errno, bool host_managed)
{
	return open_errno == EINVAL && !host_managed;
}

/*
 * cs_io_dev_host_managed_misopened
 *		Whether an opened descriptor is one cs_io_dev_open must refuse: on a drive its fstat
 *		found host-managed, opened without what cs_io_open_flags gives every open of one.
 *
 * That is O_DIRECT for any open, and O_EXCL, the kernel's one-writer claim, for a writable one.
 * The model that chose the flags was read by name before the open; a path that changed between
 * the two (a udev rename, a link moved) can open a host-managed drive buffered, or, when the
 * caller asked for direct I/O, direct but unclaimed. Checked against the descriptor's own model
 * after the open, so neither is ever handed out, however it came about (plan 3b-4-z8; the
 * unclaimed case is round-2 review R5). A read-only descriptor needs no claim.
 */
bool cs_io_dev_host_managed_misopened(int flags, cs_zoned_model model)
{
	if (model != CS_ZONED_HOST_MANAGED)
		return false;
	bool writable = (flags & O_ACCMODE) != O_RDONLY;
	return !(flags & O_DIRECT) || (writable && !(flags & O_EXCL));
}

/*
 * cs_io_dev_open
 *		Open the device or file `path` names and learn its size and zoned geometry.
 *
 * `create` makes a missing file and sizes a short one to `size` (sparse); it does nothing to a
 * block device. `direct` is a request: a filesystem that refuses O_DIRECT gets it silently
 * dropped, because the tests may land on one and production opens a real block device where it
 * always works. A host-managed drive is opened O_DIRECT whatever was asked, and refused, never
 * retried buffered, when the open will not take it (cs_io_open_flags, plan 3b-4-z8).
 *
 * A block device opened read-write is claimed exclusively (cs_io_open_flags), host-managed or
 * not, so a second writer -- a mount, a RAID, LVM or device-mapper member, another isod -- is
 * refused here, naming the kinds of holder and where to look (plan 3b-4-z4, R9). A read-only
 * open claims nothing. The zoned model and geometry are read from the sysfs directory of the
 * device number the descriptor landed on, through cs_io_sysfs_zoned_for_path, so a by-id link,
 * a /dev/mapper name or a partition reads as the drive it is (R4); a name re-pointed between the
 * open and that lookup is refused rather than read as another device's model. A descriptor whose
 * own model is host-managed but that was opened buffered or, writable, unclaimed (the name
 * changed between the look that chose the flags and the open) is refused and closed
 * (cs_io_dev_host_managed_misopened). A writable open of a host-managed drive under a kernel
 * that may reorder its zone writes is warned about (R5); a drive whose write cache the kernel
 * never flushes is refused for writing (plan 28h).
 *
 * Every refusal is ISO_ERR_IO with `err` naming the path and the fix, and leaves nothing open.
 * NOTE: EBUSY from a held device comes back as ISO_ERR_IO too, which iso_storage_open_mendable
 * counts as mendable: a node whose device another program holds goes on without it and opens it
 * again once it is released, which is what an operator who unmounted it wants.
 *
 * On success `out->fd` is the caller's to close; nothing has been written to the device (a
 * created file has only been sized). A writable open also holds the descriptor's shared flock
 * until it is closed. Holds no lock of ours and may run on any thread.
 */
iso_err cs_io_dev_open(const char *path, bool read_only, bool direct, bool create, uint64_t size,
		       cs_io_dev *out, char *err, size_t errsize)
{
#define BAIL(...)                                            \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		if (fd >= 0)                                 \
			close(fd);                           \
		return ISO_ERR_IO;                           \
	} while (0)

	memset(out, 0, sizeof *out);
	out->fd = -1;

	int fd = -1;
	/* Whether to claim it, and the model, are read before the open, by name and by the number
	 * `stat` gives, because O_EXCL and O_DIRECT have to be in the open itself. A path that
	 * changes between the two is caught after the open: by the fstat's kind below, and by the
	 * descriptor's own model, which refuses a buffered descriptor, or a writable one without
	 * the claim, on a host-managed drive. */
	struct stat pre;
	char pre_q[PATH_MAX];
	bool seen = stat(path, &pre) == 0;
	bool is_blk = seen && S_ISBLK(pre.st_mode);
	bool host_managed = seen && dev_open_model(path, -1, &pre, pre_q, sizeof pre_q) ==
					    CS_ZONED_HOST_MANAGED;
	int flags = cs_io_open_flags(read_only, direct, create, is_blk, host_managed);

	fd = open(path, flags, 0600);
	if (fd < 0 && (flags & O_DIRECT) && cs_io_dev_may_open_buffered(errno, host_managed)) {
		/* Some filesystems (tmpfs in particular, which the tests may land on) reject
		 * O_DIRECT outright. Falling back keeps the tests runnable; a CMR drive's block
		 * device always takes it. */
		flags &= ~O_DIRECT;
		fd = open(path, flags, 0600);
	}
	if (fd < 0 && errno == EINVAL && host_managed)
		BAIL("%s: %s: this host-managed drive did not take an O_DIRECT open, and it is "
		     "never opened buffered, since writeback may reach a sequential zone out of "
		     "pointer order; open the drive itself or a device-mapper target that passes "
		     "direct I/O through",
		     path, strerror(errno));
	if (fd < 0 && errno == EBUSY && (flags & O_EXCL))
		BAIL("%s is in use: it is mounted, a swap device, a member of a RAID, LVM or "
		     "device-mapper set, open in a running isod, or claimed by another program (see "
		     "`findmnt --source %s`, `lsblk %s` and /sys/class/block/%s/holders). --force "
		     "does not override this; release the device first",
		     path, path, path, strrchr(path, '/') ? strrchr(path, '/') + 1 : path);
	if (fd < 0)
		BAIL("%s: %s", path, strerror(errno));
	/* A writer holds the device's advisory lock, shared, for as long as it is open (plan 28x,
	 * after review): what `cs_tool defects` tests before it reads a map offline, since the
	 * kernel refuses an exclusive open only of a device mounted or opened exclusively, and a
	 * node opens its devices neither way. Shared, so nothing that opens a device twice is
	 * refused; best effort, so a filesystem without flock opens as before. */
	if (!read_only && flock(fd, LOCK_SH | LOCK_NB) != 0)
		LOG_DEBUG("chunkstore: no advisory lock on %s: %s", path, strerror(errno));

	struct stat st;
	if (fstat(fd, &st) != 0)
		BAIL("%s: fstat: %s", path, strerror(errno));
	if (S_ISBLK(st.st_mode) != is_blk)
		BAIL("%s changed while it was being opened (it is %sa block device now); it was not "
		     "used, so run the command again",
		     path, is_blk ? "no longer " : "");

	out->is_block_device = S_ISBLK(st.st_mode);

	/* The descriptor's own model, read before anything else is done with it. A test's hook
	 * can make a regular file read as a host-managed drive here, but only this check sees that:
	 * `out->zoned`, the size and the geometry are set below only for a real block device, or a
	 * test image would be driven as a drive. */
	char qdir[PATH_MAX];
	qdir[0] = '\0';
	cs_zoned_model model = dev_open_model(path, fd, &st, qdir, sizeof qdir);
	if (cs_io_dev_host_managed_misopened(flags, model))
		BAIL("%s is a host-managed drive that changed under its name while it was being "
		     "opened, and it was opened %s, which it never is; check what renamed it (udev, "
		     "a moved link) and open it again",
		     path,
		     (flags & O_DIRECT) ? "for writing without the O_EXCL claim" : "buffered");

	if (out->is_block_device) {
		uint64_t bytes = 0;
		if (ioctl(fd, BLKGETSIZE64, &bytes) != 0)
			BAIL("%s: BLKGETSIZE64: %s", path, strerror(errno));
		out->size = bytes;

		/* A drive that caches under a kernel told never to flush it acknowledges writes it
		 * can lose at a power cut: not opened for writing (plan 28h, 4097, item 1). */
		if (!read_only) {
			char why[1024];
			if (cs_wcache_check(fd, st.st_rdev, path, NULL, why, sizeof why) ==
			    CS_WC_REFUSE)
				BAIL("%s", why);
		}

		/* Record the zoned model so discard knows to issue a zone reset. Asked of the name,
		 * so the lookup a unit test reaches is this one; a name re-pointed since the open
		 * names another device, whose model is not this one's. */
		dev_t named = 0;
		out->zoned = cs_io_sysfs_zoned_for_path(path, &named, qdir, sizeof qdir);
		if (named != st.st_rdev)
			BAIL("%s changed while it was being opened (it names another device now); it "
			     "was not used, so run the command again",
			     path);
		if (out->zoned != CS_ZONED_NONE)
			cs_io_blkzone_dev_geometry(fd, qdir, out);
		/* At the format and every writable open, not at a read-only look: only a write's
		 * order is at stake (plan 3b-4-z4, R5). */
		char warn[1024];
		if (out->zoned == CS_ZONED_HOST_MANAGED && !read_only &&
		    cs_io_hm_order_warning(path, qdir, NULL, warn, sizeof warn))
			LOG_WARN("chunkstore: %s", warn);
	} else {
		out->size = (uint64_t)st.st_size;
		if (create && size && out->size < size) {
			/* A sparse file is fine: the tests want a 512 MiB device without writing
			 * 512 MiB, and the VM tier does the same. */
			if (ftruncate(fd, (off_t)size) != 0)
				BAIL("%s: ftruncate: %s", path, strerror(errno));
			out->size = size;
		}
	}

	if (out->size == 0)
		BAIL("%s: device has zero size", path);

	out->fd = fd;
	return ISO_OK;
#undef BAIL
}

/*
 * claim_exclusive
 *		Claim the block device `dev` was opened on, exclusively, by a second descriptor.
 *
 * Returns the claim's descriptor, or -1 with `err` filled. The claim is a separate open with
 * O_EXCL rather than O_EXCL on the device's own descriptor because cs_io_dev_open also creates
 * plain files, where O_EXCL means "fail if it exists"; a second open is also what keeps this
 * apart from the device open other work changes. Between the two opens the path could come to
 * name another device (a udev rename, a symlink swapped), so the claim is kept only when both
 * descriptors are the same device.
 *
 * The kernel answers EBUSY for every holder alike -- a mount, a swap, a RAID or LVM member, a
 * program's own claim -- so the message lists where each shows. --force does not reach here: a
 * signature is a guess about a disk, a holder is a fact.
 */
static int claim_exclusive(const char *path, int fd, char *err, size_t errsize)
{
	char none[1];
	if (!err) {
		err = none;
		errsize = sizeof none;
	}
	int claim = open(path, O_RDONLY | O_EXCL | O_CLOEXEC);
	if (claim < 0) {
		if (errno == EBUSY) {
			const char *slash = strrchr(path, '/');
			snprintf(err, errsize,
				 "%s is in use: it is mounted, a swap device, a member of a RAID, LVM or "
				 "device-mapper set, or claimed by another program (see `findmnt "
				 "--source %s`, `lsblk %s` and /sys/class/block/%s/holders). --force "
				 "does not override this; release the device first",
				 path, path, path, slash ? slash + 1 : path);
		} else {
			snprintf(err, errsize, "%s: claiming it exclusively: %s", path,
				 strerror(errno));
		}
		return -1;
	}
	struct stat a, b;
	if (fstat(fd, &a) != 0 || fstat(claim, &b) != 0 || !S_ISBLK(b.st_mode) ||
	    a.st_rdev != b.st_rdev) {
		snprintf(err, errsize,
			 "%s changed while it was being opened (it now names another device); "
			 "run the command again",
			 path);
		close(claim);
		return -1;
	}
	return claim;
}

cs_io *cs_io_sync_open(const char *path, const cs_io_sync_opts *opts, char *err, size_t errsize)
{
	cs_io_sync_opts defaults;
	if (!opts) {
		cs_io_sync_opts_defaults(&defaults);
		opts = &defaults;
	}

	cs_io_dev dev;
	if (cs_io_dev_open(path, opts->read_only, opts->direct, opts->create, opts->size, &dev,
			   err, errsize) != ISO_OK)
		return NULL;

	int claim = -1;
	/* A read-write open of a block device already holds the claim (cs_io_open_flags), and a
	 * second O_EXCL open of a claimed device is refused; the second descriptor is for the open
	 * that is read-only and must still refuse a held disk (`isod check`, a dry-run format). */
	if (opts->exclusive && opts->read_only && dev.is_block_device) {
		claim = claim_exclusive(path, dev.fd, err, errsize);
		if (claim < 0) {
			close(dev.fd);
			return NULL;
		}
	}

	sync_io *io = iso_xcalloc(1, sizeof *io);
	io->claim_fd = claim;
	io->fd = dev.fd;
	io->medium_fd = cs_io_dev_medium_open(dev.fd, path);
	io->size = dev.size;
	io->is_block_device = dev.is_block_device;
	io->base.ops = &sync_ops;
	io->base.read_only = opts->read_only;
	io->base.block_size = opts->block_size ? opts->block_size : CS_DEFAULT_BLOCK_SIZE;
	io->base.zoned = dev.zoned;
	io->base.zone_bytes = dev.zone_bytes;
	io->base.conventional_zones = dev.conventional_zones;
	io->base.max_open_zones = dev.max_open_zones;
	io->base.zone_capacity = dev.zone_capacity;
	io->base.max_active_zones = dev.max_active_zones;

	return &io->base;
}

/* ------------------------------------------------------------------ device probing */

/*
 * cs_io_probe
 *		Look at the device or file `path` names without writing to it or claiming it.
 *
 * Fills `out` with its size, sector sizes, rotation and, for a block device, the zoned model and
 * geometry, read from the sysfs directory of the device number the descriptor landed on (through
 * cs_io_sysfs_zoned_for_path, as cs_io_dev_open does, so the probe and the open cannot disagree
 * about a drive reached by a link or a partition; plan 3b-4-z4, R4). The open is read-only and
 * without O_EXCL, so a probe of a device a node holds succeeds; nothing is written and no lock is
 * taken. Returns the open's or fstat's errno as an iso_err, or ISO_ERR_IO when the name came to
 * name another device between the open and the sysfs lookup; `err` then says so. A debug build's
 * seam (ISO_TEST_ZONED_DEVS) may then override the zoned answer for a path it names.
 */
iso_err cs_io_probe(const char *path, cs_io_probe_info *out, char *err, size_t errsize)
{
	memset(out, 0, sizeof *out);

	int fd = open(path, O_RDONLY | O_CLOEXEC);
	if (fd < 0) {
		if (err)
			snprintf(err, errsize, "%s: %s", path, strerror(errno));
		return iso_err_from_errno(errno);
	}

	struct stat st;
	if (fstat(fd, &st) != 0) {
		if (err)
			snprintf(err, errsize, "%s: fstat: %s", path, strerror(errno));
		close(fd);
		return iso_err_from_errno(errno);
	}

	out->is_block_device = S_ISBLK(st.st_mode);

	if (out->is_block_device) {
		int logical = 0, physical = 0;
		uint64_t bytes = 0;
		if (ioctl(fd, BLKSSZGET, &logical) == 0 && logical > 0)
			out->logical_sector = (uint32_t)logical;
		if (ioctl(fd, BLKPBSZGET, &physical) == 0 && physical > 0)
			out->physical_sector = (uint32_t)physical;
		if (ioctl(fd, BLKGETSIZE64, &bytes) == 0)
			out->size = bytes;

		/* Advisory only: it selects the scrub rate default and the device class hint. */
		int rot = 0;
		if (ioctl(fd, BLKROTATIONAL, &rot) == 0)
			out->rotational = rot != 0;

		/* Zoned geometry comes from sysfs rather than an ioctl, because the model itself
		 * ("none", "host-aware", "host-managed") is only exposed there. */
		char qdir[PATH_MAX];
		dev_t named = 0;
		out->zoned = cs_io_sysfs_zoned_for_path(path, &named, qdir, sizeof qdir);
		if (named != st.st_rdev) {
			if (err)
				snprintf(err, errsize,
					 "%s changed while it was being probed (it names another "
					 "device now); run the command again",
					 path);
			close(fd);
			return ISO_ERR_IO;
		}
		if (out->zoned != CS_ZONED_NONE)
			cs_io_blkzone_probe_geometry(fd, qdir, out);
	} else {
		out->size = (uint64_t)st.st_size;
		/* st_blksize is the filesystem's preferred IO size, which is the closest a file has
		 * to a sector. */
		out->logical_sector = (uint32_t)ISO_MAX(st.st_blksize, 512);
		out->physical_sector = out->logical_sector;
	}

	if (!out->logical_sector)
		out->logical_sector = 512;
	if (!out->physical_sector)
		out->physical_sector = out->logical_sector;

	close(fd);
	/* A debug build's ISO_TEST_ZONED_DEVS may name this path; then its zoned answer is the
	 * seam's, which is all a metadata vdev on it ever sees (plan 3b-4, z2). */
	cs_zoned_seam_probe(path, out);
	return ISO_OK;
}

/*
 * cs_io_metadata_zoned_check
 *		Refuse a host-managed drive as the home of a metadata vdev (plan 3b-4-z4, R10).
 *
 * `zp` is what cs_io_probe said of `path`. The metadata store and its Raft log are rewritten in
 * place, and a sequential zone takes writes only at its pointer, so a host-managed drive cannot
 * hold them: ISO_ERR_UNSUPPORTED, with `err` naming the drive's zone geometry and the fix (a
 * device of the `metadata` class). Any other model passes; a
 * host-aware drive takes random writes, so it is not refused, but `warn` (when not NULL) then
 * holds the warning the caller prints, and is the empty string for every other answer: the
 * decision lives here once, unit-tested, and the two callers only print it (z4 review, mutants
 * mdsinitha and nodeha). Reads no device and holds no lock: the `isod mds init` and the node's
 * vdev open both call it before writing a byte.
 */
iso_err cs_io_metadata_zoned_check(const char *path, const cs_io_probe_info *zp, char *err,
				   size_t errsize, char *warn, size_t warnsize)
{
	if (warn && warnsize)
		warn[0] = '\0';
	if (zp->zoned == CS_ZONED_HOST_AWARE && warn)
		snprintf(warn, warnsize,
			 "%s is a host-aware zoned device; avoid it for metadata: its random "
			 "writes meet drive-managed-style latency cliffs",
			 path);
	if (zp->zoned != CS_ZONED_HOST_MANAGED)
		return ISO_OK;
	if (err)
		snprintf(err, errsize,
			 "%s is a host-managed zoned device (zones of %llu bytes, %llu "
			 "conventional). The metadata store and its log are rewritten in place, "
			 "which a sequential zone forbids, so a drive without random writes cannot "
			 "hold this metadata: put the metadata vdev on a device of the `metadata` "
			 "class (an SSD or a conventional drive) instead.",
			 path, (unsigned long long)zp->zone_bytes,
			 (unsigned long long)zp->conventional_zones);
	return ISO_ERR_UNSUPPORTED;
}

uint32_t cs_io_pick_block_size(const cs_io_probe_info *info)
{
	/* Start from the physical sector: writing smaller than it costs a read-modify-write inside
	 * the drive. Never go below 4 KiB even on a 512-byte device, because the format's headers
	 * and the alignment everything else assumes are built around it. */
	uint64_t bs = ISO_MAX(info->physical_sector, info->logical_sector);
	bs = ISO_MAX(bs, (uint64_t)CS_MIN_BLOCK_SIZE);
	bs = iso_round_up_pow2(bs);

	if (bs > CS_MAX_BLOCK_SIZE) {
		/* A device with a sector larger than the format supports would need every write
		 * padded to it; refuse rather than silently amplifying. The caller turns this into
		 * an operator-facing message. */
		return 0;
	}
	return (uint32_t)bs;
}

/* ------------------------------------------------------------------ fault injection */

/* The inner backend is reached through its ops, not cs_io_read and cs_io_write: those note a rate
 * and a slot in the backend they are given, which is the device's outer one (this), and a read
 * made without the device lock (plan 28p) would race a locked one on the inner's rate. */
typedef struct {
	cs_io base;
	cs_io *inner;
	cs_fault_spec spec;
	atomic_bool fired; /* set where the I/O runs, which may be a flush thread; read anywhere */
	/* The bytes each write into the spec's undo range held before it, oldest first, kept until a
	 * flush completes after the note (cs_io_fault_cut). `undo_lock` guards the list: a flush may
	 * run on the device's flush thread while the loop writes.
	 *
	 * NOTE the model is optimistic: the note is taken before the inner write, outside its order
	 * with fault_flush, so a flush that completes between the note and the write clears the note
	 * and a cut then keeps a write no flush covered. It never undoes a write a flush did cover.
	 * The tests that cut run the writes and the flushes on one thread, where that gap is empty
	 * (review round 2, G7). */
	pthread_mutex_t undo_lock;
	struct fault_undo *undo;
	size_t undo_n, undo_cap;
} fault_io;

/* One write's pre-image in the undo range. */
struct fault_undo {
	uint64_t off;
	size_t len;
	uint8_t *was;
};

/* Before a write lands: what [off, off + len) holds inside the undo range, kept for a cut. */
static void undo_note(fault_io *f, size_t len, uint64_t off)
{
	uint64_t lo = ISO_MAX(off, f->spec.undo_off);
	uint64_t hi = ISO_MIN(off + len, f->spec.undo_off + f->spec.undo_len);
	if (!f->spec.undo_len || lo >= hi)
		return;
	struct fault_undo u = { .off = lo, .len = (size_t)(hi - lo) };
	u.was = iso_xmalloc(u.len);
	if (f->inner->ops->read(f->inner, u.was, u.len, lo) != ISO_OK)
		memset(u.was, 0, u.len);
	pthread_mutex_lock(&f->undo_lock);
	if (f->undo_n == f->undo_cap) {
		f->undo_cap = f->undo_cap ? 2 * f->undo_cap : 8;
		f->undo = iso_xrealloc(f->undo, f->undo_cap * sizeof *f->undo);
	}
	f->undo[f->undo_n++] = u;
	pthread_mutex_unlock(&f->undo_lock);
}

/* Drops the kept pre-images: a flush covered their writes, or a cut put them back. */
static void undo_clear(fault_io *f)
{
	pthread_mutex_lock(&f->undo_lock);
	for (size_t i = 0; i < f->undo_n; i++)
		free(f->undo[i].was);
	f->undo_n = 0;
	pthread_mutex_unlock(&f->undo_lock);
}

/*
 * should_fire
 *		Whether the armed fault fires on this read (`is_write` false) or write.
 *
 * Each kind names the one class of I/O it acts on, and only an I/O of that class may fire it or
 * mark it fired. The flush and discard kinds are neither: their own entry points act on them, and
 * here they never fire. A read used to count as the I/O of every kind that was not a write's, so
 * a one-shot flush fault was marked fired by the first read of the device and never failed the
 * flush it was armed for, and `cs_io_fault_fired` said yes to a fault that had done nothing
 * (#1237).
 */
static bool should_fire(fault_io *f, bool is_write)
{
	if (f->fired && !f->spec.repeat)
		return false;

	bool fires;
	switch (f->spec.kind) {
	case CS_FAULT_WRITE_EIO:
	case CS_FAULT_WRITE_TEAR:
	case CS_FAULT_WRITE_LOST:
	case CS_FAULT_WRITE_NOSPC:
		fires = is_write;
		break;
	case CS_FAULT_READ_EIO:
	case CS_FAULT_READ_CORRUPT:
	case CS_FAULT_READ_SLOW:
		fires = !is_write;
		break;
	default:
		/* CS_FAULT_NONE, and the flush and discard kinds. */
		fires = false;
		break;
	}
	if (!fires)
		return false;

	if (is_write)
		return CS_IO_COUNTED(f->inner->writes) >= f->spec.after_writes;
	return CS_IO_COUNTED(f->inner->reads) >= f->spec.after_reads;
}

/* A read through the wrapper, of the inner's cache or (`medium`) its medium: the fault acts on
 * either, as a failing sector fails a read whichever way it was asked for. */
static iso_err fault_read_how(cs_io *base, void *buf, size_t len, uint64_t off, bool medium)
{
	fault_io *f = (fault_io *)base;
	bool here = !f->spec.read_len ||
		    (off < f->spec.read_off + f->spec.read_len && off + len > f->spec.read_off);

	if (here && should_fire(f, false)) {
		f->fired = true;
		if (f->spec.kind == CS_FAULT_READ_EIO) {
			CS_IO_ERR(base, false);
			return ISO_ERR_IO;
		}
		if (f->spec.kind == CS_FAULT_READ_SLOW) {
			iso_err rc = cs_io_inner_read(f->inner, medium, buf, len, off);
			iso_sleep_ns(f->spec.delay_ns);
			CS_IO_COUNT(base->reads, 1);
			CS_IO_COUNT(base->bytes_read, len);
			return rc;
		}
		if (f->spec.kind == CS_FAULT_READ_CORRUPT) {
			iso_err rc = cs_io_inner_read(f->inner, medium, buf, len, off);
			if (rc == ISO_OK && len)
				((uint8_t *)buf)[len / 2] ^= 0x40;
			CS_IO_COUNT(base->reads, 1);
			return rc;
		}
	}

	iso_err rc = cs_io_inner_read(f->inner, medium, buf, len, off);
	CS_IO_COUNT(base->reads, 1);
	CS_IO_COUNT(base->bytes_read, len);
	return rc;
}

static iso_err fault_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return fault_read_how(base, buf, len, off, false);
}

static iso_err fault_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return fault_read_how(base, buf, len, off, true);
}

/* Whether [off, off + len) of the inner file is all allocated: no hole starts inside it. */
static bool fault_allocated(fault_io *f, size_t len, uint64_t off)
{
	int fd = cs_io_fd(f->inner);
	if (fd < 0)
		return false;
	off_t hole = lseek(fd, (off_t)off, SEEK_HOLE);
	return hole >= 0 && (uint64_t)hole >= off + len;
}

static iso_err fault_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	fault_io *f = (fault_io *)base;

	undo_note(f, len, off);
	if (f->spec.kind == CS_FAULT_WRITE_NOSPC && f->spec.nospc_holes_only &&
	    fault_allocated(f, len, off))
		return f->inner->ops->write(f->inner, buf, len, off);

	if (should_fire(f, true)) {
		f->fired = true;
		switch (f->spec.kind) {
		case CS_FAULT_WRITE_EIO:
			CS_IO_ERR(base, true);
			return ISO_ERR_IO;

		case CS_FAULT_WRITE_TEAR: {
			/* The classic power-loss shape: a prefix of the write reaches the platter
			 * and the rest never does. Round it to a block so the result is something a
			 * device could actually produce. */
			size_t keep = ISO_MIN(f->spec.tear_bytes, len);
			keep = ISO_ALIGN_DOWN(keep, (size_t)base->block_size);
			if (keep)
				f->inner->ops->write(f->inner, buf, keep, off);
			CS_IO_ERR(base, true);
			return ISO_ERR_IO;
		}

		case CS_FAULT_WRITE_LOST:
			/* Reports success, writes nothing: a device that lied about durability, or
			 * a write still in a volatile cache when the power went. */
			CS_IO_COUNT(base->writes, 1);
			return ISO_OK;

		case CS_FAULT_WRITE_NOSPC: {
			/* A filesystem that fills part way through a write takes a prefix of it and
			 * refuses the rest: a short write, then ENOSPC. Rounded to a block, as the
			 * tear is. */
			size_t keep = ISO_MIN(f->spec.tear_bytes, len);
			keep = ISO_ALIGN_DOWN(keep, (size_t)base->block_size);
			if (keep)
				f->inner->ops->write(f->inner, buf, keep, off);
			/* Not an I/O error, as the real backends count it. */
			return ISO_ERR_FULL;
		}

		default:
			break;
		}
	}

	iso_err rc = f->inner->ops->write(f->inner, buf, len, off);
	CS_IO_COUNT(base->writes, 1);
	CS_IO_COUNT(base->bytes_written, len);
	return rc;
}

static iso_err fault_flush(cs_io *base)
{
	fault_io *f = (fault_io *)base;
	CS_IO_COUNT(base->flushes, 1);
	if (f->spec.kind == CS_FAULT_FLUSH_EIO && (f->spec.repeat || !f->fired)) {
		f->fired = true;
		CS_IO_ERR(base, true);
		return ISO_ERR_IO;
	}
	if (f->spec.kind == CS_FAULT_FLUSH_SLOW) {
		/* Said before the wait, so a test that sees it knows the flush is under way. */
		f->fired = true;
		iso_sleep_ns(f->spec.delay_ns);
	}
	iso_err rc = cs_io_flush(f->inner);
	if (rc == ISO_OK)
		undo_clear(f);
	return rc;
}

static iso_err fault_discard(cs_io *base, uint64_t off, uint64_t len)
{
	fault_io *f = (fault_io *)base;

	/* On a conventional device a failed discard is a missed optimisation. On a zoned one it is
	 * a zone that can never be written again, which is why it has its own fault kind. */
	if (f->spec.kind == CS_FAULT_DISCARD_EIO && off >= f->spec.discard_from &&
	    (f->spec.repeat || !f->fired)) {
		f->fired = true;
		CS_IO_ERR(base, true);
		return ISO_ERR_IO;
	}
	iso_err rc = cs_io_discard(f->inner, off, len);
	if (rc == ISO_OK && f->spec.room_set && f->spec.room_discard_adds) {
		f->spec.room_avail += len;
		if (f->spec.room_grow_set)
			f->spec.room_grow += len; /* (the file's holes grow by what was punched) */
	}
	return rc;
}

static iso_err fault_report_zones(cs_io *base, uint64_t zone, cs_io_zone *out, size_t n,
				  size_t *got)
{
	return cs_io_report_zones(((fault_io *)base)->inner, zone, out, n, got);
}

static iso_err fault_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	fault_io *f = (fault_io *)base;
	if (f->spec.zone_wp_eio)
		return ISO_ERR_IO;
	return cs_io_zone_wp(f->inner, off, wp);
}

static iso_err fault_room(cs_io *base, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	fault_io *f = (fault_io *)base;
	if (f->spec.room_none)
		return ISO_ERR_UNSUPPORTED;
	uint64_t a = 0, t = 0, g = 0;
	iso_err rc = cs_io_room(f->inner, &a, &t, &g);
	if (f->spec.room_set) {
		a = f->spec.room_avail;
		t = f->spec.room_total;
		rc = ISO_OK;
	}
	if (f->spec.room_grow_set)
		g = f->spec.room_grow;
	*avail = a;
	*total = t;
	*grow = g;
	return rc;
}

static uint64_t fault_size(cs_io *base)
{
	return cs_io_size(((fault_io *)base)->inner);
}

static void fault_close(cs_io *base)
{
	fault_io *f = (fault_io *)base;
	cs_io_close(f->inner);
	undo_clear(f);
	free(f->undo);
	pthread_mutex_destroy(&f->undo_lock);
	free(f);
}

/* Deliberately NOT delegated: a caller that maps the inner descriptor would be reading and writing
 * past the very wrapper that exists to tear a write, and the test using it would quietly stop
 * testing anything. A fault-wrapped device is not mappable. */
static const cs_io_ops fault_ops = {
	.name = "fault",
	.read = fault_read,
	.read_medium = fault_read_medium,
	.write = fault_write,
	.flush = fault_flush,
	.discard = fault_discard,
	.zone_wp = fault_zone_wp,
	.report_zones = fault_report_zones,
	.room = fault_room,
	.size = fault_size,
	.close = fault_close,
};

cs_io *cs_io_fault_wrap(cs_io *inner, const cs_fault_spec *spec)
{
	fault_io *f = iso_xcalloc(1, sizeof *f);
	f->base.ops = &fault_ops;
	f->base.block_size = inner->block_size;
	f->base.read_only = inner->read_only;
	f->base.zoned = inner->zoned;
	f->base.zone_bytes = inner->zone_bytes;
	f->base.conventional_zones = inner->conventional_zones;
	f->base.max_open_zones = inner->max_open_zones;
	f->base.zone_capacity = inner->zone_capacity;
	f->base.max_active_zones = inner->max_active_zones;
	f->inner = inner;
	pthread_mutex_init(&f->undo_lock, NULL);
	if (spec)
		f->spec = *spec;
	return &f->base;
}

void cs_io_fault_arm(cs_io *base, const cs_fault_spec *spec)
{
	ISO_ASSERT(base->ops == &fault_ops);
	fault_io *f = (fault_io *)base;
	f->spec = spec ? *spec : (cs_fault_spec){ .kind = CS_FAULT_NONE };
	f->fired = false;
}

void cs_io_fault_cut(cs_io *base)
{
	ISO_ASSERT(base->ops == &fault_ops);
	fault_io *f = (fault_io *)base;
	pthread_mutex_lock(&f->undo_lock);
	/* Newest first, so a range written twice gets back what it held before the first. */
	for (size_t i = f->undo_n; i-- > 0;)
		(void)f->inner->ops->write(f->inner, f->undo[i].was, f->undo[i].len, f->undo[i].off);
	pthread_mutex_unlock(&f->undo_lock);
	undo_clear(f);
}

bool cs_io_fault_fired(const cs_io *base)
{
	ISO_ASSERT(base->ops == &fault_ops);
	return ((const fault_io *)base)->fired;
}

/* ------------------------------------------------------------------ a slow disk, armed from outside */

typedef struct {
	cs_io base;
	cs_io *inner;
	char control[256];
	char name[256];
	/* What the control file said for this device when it was last read, and when that was (0:
	 * never). Read by every reading thread; written by the one that holds `looking`. */
	_Atomic uint64_t delay_ns;
	_Atomic uint64_t looked_ns;
	/* A claim, not a lock: the file is read under it, and a read of a file inside a held mutex is
	 * what the static analyzer calls a blocking call in a critical section. */
	atomic_flag looking;
	/* Bytes written since the last flush while a `wcache-<MB/s>` line held (plan 28-rcv2 k):
	 * what the next flush must wait out at the line's rate. Added by every writing thread,
	 * taken whole by the flush. */
	_Atomic uint64_t wcache_bytes;
} slow_file_io;

#define SLOW_FILE_MAX_MS 60000ul
/* The bit a line `<name> eio-writes` sets in what the file says: every write and flush of the device
 * is refused with ISO_ERR_IO while the line is there -- a drive out of spares, which fail-stops the
 * device at its next flush (plan 28h, 4085, item 5). Alone, reads go straight through; as
 * `<name> <ms>+eio-writes` each read also waits `ms` first, so a fail-stop can be armed while
 * queued slow reads hold the device's lock (`a_device_failed_under_queued_slow_reads_is_down_1411`,
 * #1411). The rest of the word, below SLOW_FILE_EIO_ALL, is the delay in nanoseconds. */
#define SLOW_FILE_EIO_WRITES (1ull << 63)
/* What a line `<name> gone` says: every read, write and flush of the device is refused with
 * ISO_ERR_IO while the line is there -- a disk pulled from its bay, which the liveness probe
 * fail-stops as missing (`failed_absent`). A node's look for the disk (storage, plan 28h, 4085,
 * item 7) asks cs_io_slow_file_gone and finds nothing at the path while the line stays. A bit of
 * its own, so no delay (at most SLOW_FILE_MAX_MS) can carry it. */
#define SLOW_FILE_GONE (1ull << 62)
/* The bit a line `<name> eio-all` sets: every read, write and flush is refused with ISO_ERR_IO -- a
 * drive pulled from its bus, or behind an expander being reset, which refuses its in-flight writes
 * first and then every probe of its superblock (plan 28-lc1 item 3, P3-06). Unlike `gone`, a look
 * for the disk still finds it at its path: the disk is there and refuses everything. */
#define SLOW_FILE_EIO_ALL (1ull << 61)
/* Whether a control word refuses writes: all three refusal bits do. */
#define SLOW_FILE_REFUSES_WRITES(d) \
	(((d) & (SLOW_FILE_EIO_WRITES | SLOW_FILE_GONE | SLOW_FILE_EIO_ALL)) != 0)
/* Whether a control word refuses reads: `gone` and `eio-all` do. */
#define SLOW_FILE_REFUSES_READS(d) (((d) & (SLOW_FILE_GONE | SLOW_FILE_EIO_ALL)) != 0)
/* The bit a line `<name> wcache-<MB/s>` sets (plan 28-rcv2 k, #1874): a drive with a volatile
 * write cache in front of media that take `MB/s` -- a write is taken by the cache at ten times
 * the media's rate (it sleeps len / (10 * rate), so a build that timed the write calls measures
 * the cache's speed, as E1's did, rather than nothing at all), and a flush waits (bytes written
 * since the previous flush) / rate before it returns, as a cache flush waits for the media.
 * Reads are not slowed. The rate rides in the low bits, under a bit of its own below the three
 * refusal bits; no delay in nanoseconds reaches it (60 s is under 2^36). */
#define SLOW_FILE_WCACHE (1ull << 60)
#define SLOW_FILE_WCACHE_MAX_MBPS 100000ul
/* How much faster than the media the cache takes a write. */
#define SLOW_FILE_WCACHE_SPEEDUP 10
#define SLOW_FILE_IS_WCACHE(d) \
	(!SLOW_FILE_REFUSES_WRITES(d) && ((d) & SLOW_FILE_WCACHE) != 0)
/* What a read waits first, in nanoseconds: the delay of `<ms>` or `<ms>+eio-writes`; a wcache
 * word's rate is not a delay. */
#define SLOW_FILE_READ_DELAY_NS(d) \
	(SLOW_FILE_IS_WCACHE(d) ? 0 : (d) & ~(SLOW_FILE_EIO_WRITES | SLOW_FILE_GONE | SLOW_FILE_EIO_ALL))

/* What a line says for this device: the delay of `<name> <ms>`, SLOW_FILE_EIO_WRITES for
 * `<name> eio-writes`, both for `<name> <ms>+eio-writes`, SLOW_FILE_GONE for `<name> gone`,
 * SLOW_FILE_EIO_ALL for `<name> eio-all`, SLOW_FILE_WCACHE with the rate for
 * `<name> wcache-<MB/s>`, or 0. The name is everything before the last space, so a path with a
 * space in it is named whole. */
static uint64_t slow_file_line(const slow_file_io *f, char *line)
{
	line[strcspn(line, "\r\n")] = '\0';
	char *sp = strrchr(line, ' ');
	if (!sp || sp == line)
		return 0;
	*sp = '\0';
	if (strcmp(line, f->name) != 0)
		return 0;
	char *end = NULL;
	const char *ms = sp + 1;
	if (strcmp(ms, "eio-writes") == 0)
		return SLOW_FILE_EIO_WRITES;
	if (strcmp(ms, "gone") == 0)
		return SLOW_FILE_GONE;
	if (strcmp(ms, "eio-all") == 0)
		return SLOW_FILE_EIO_ALL;
	if (strncmp(ms, "wcache-", 7) == 0) {
		const char *r = ms + 7;
		unsigned long mbps = (*r >= '1' && *r <= '9') ? strtoul(r, &end, 10) : 0;
		if (!mbps || !end || *end || mbps > SLOW_FILE_WCACHE_MAX_MBPS)
			return 0;
		return SLOW_FILE_WCACHE | mbps;
	}
	unsigned long v = (*ms >= '0' && *ms <= '9') ? strtoul(ms, &end, 10) : 0;
	uint64_t eio = 0;
	if (end && strcmp(end, "+eio-writes") == 0) {
		eio = SLOW_FILE_EIO_WRITES;
		end += strlen(end);
	}
	if (!v || !end || *end || v > SLOW_FILE_MAX_MS)
		return 0;
	return eio | (uint64_t)v * 1000000ull;
}

static uint64_t slow_file_delay(slow_file_io *f)
{
	uint64_t now = iso_now_ns();
	uint64_t looked = atomic_load_explicit(&f->looked_ns, memory_order_acquire);
	if (looked && now - looked < CS_IO_SLOW_LOOK_NS)
		return atomic_load_explicit(&f->delay_ns, memory_order_relaxed);
	/* One reader of the file at a time; the rest go by what it last said. */
	if (atomic_flag_test_and_set_explicit(&f->looking, memory_order_acquire))
		return atomic_load_explicit(&f->delay_ns, memory_order_relaxed);
	uint64_t d = 0;
	FILE *fp = fopen(f->control, "r");
	if (fp) {
		char line[600];
		while (!d && fgets(line, sizeof line, fp))
			d = slow_file_line(f, line);
		fclose(fp);
	}
	atomic_store_explicit(&f->delay_ns, d, memory_order_relaxed);
	atomic_store_explicit(&f->looked_ns, now ? now : 1, memory_order_release);
	atomic_flag_clear_explicit(&f->looking, memory_order_release);
	return d;
}

/*
 * cs_io_slow_file_gone
 *		Whether `control` now holds a line `<name> gone`.
 *
 * Read afresh, with no cache: a node's look for a pulled disk asks it once per look, on the look's
 * own thread, and treats the path as holding nothing while it answers true. False when the file
 * cannot be read.
 */
bool cs_io_slow_file_gone(const char *control, const char *name)
{
	slow_file_io f;
	memset(&f, 0, sizeof f);
	iso_strlcpy(f.name, name, sizeof f.name);
	bool gone = false;
	FILE *fp = fopen(control, "r");
	if (fp) {
		char line[600];
		while (!gone && fgets(line, sizeof line, fp))
			gone = slow_file_line(&f, line) == SLOW_FILE_GONE;
		fclose(fp);
	}
	return gone;
}

/* The inner backend's own op, not cs_io_read: that notes a rate in the inner backend, which is not
 * safe from two threads, and the device notes the rate on this one (cs_io_read on the wrapper). */
static iso_err slow_file_read_how(cs_io *base, void *buf, size_t len, uint64_t off, bool medium)
{
	slow_file_io *f = (slow_file_io *)base;
	uint64_t d = slow_file_delay(f);
	uint64_t ns = SLOW_FILE_READ_DELAY_NS(d);
	if (ns)
		iso_sleep_ns(ns);
	iso_err rc = SLOW_FILE_REFUSES_READS(d) ? ISO_ERR_IO
						: cs_io_inner_read(f->inner, medium, buf, len, off);
	CS_IO_COUNT(base->reads, 1);
	if (rc == ISO_OK)
		CS_IO_COUNT(base->bytes_read, len);
	else
		CS_IO_ERR(base, false);
	return rc;
}

static iso_err slow_file_read(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return slow_file_read_how(base, buf, len, off, false);
}

static iso_err slow_file_read_medium(cs_io *base, void *buf, size_t len, uint64_t off)
{
	return slow_file_read_how(base, buf, len, off, true);
}

static iso_err slow_file_write(cs_io *base, const void *buf, size_t len, uint64_t off)
{
	slow_file_io *f = (slow_file_io *)base;
	uint64_t d = slow_file_delay(f);
	if (SLOW_FILE_IS_WCACHE(d))
		iso_sleep_ns((uint64_t)((double)len * 1e9 /
					((double)(d & ~SLOW_FILE_WCACHE) * 1e6 * SLOW_FILE_WCACHE_SPEEDUP)));
	iso_err rc = SLOW_FILE_REFUSES_WRITES(d) ? ISO_ERR_IO
						 : f->inner->ops->write(f->inner, buf, len, off);
	CS_IO_COUNT(base->writes, 1);
	if (rc == ISO_OK && SLOW_FILE_IS_WCACHE(d))
		atomic_fetch_add_explicit(&f->wcache_bytes, len, memory_order_relaxed);
	if (rc == ISO_OK)
		CS_IO_COUNT(base->bytes_written, len);
	else if (rc != ISO_ERR_FULL) /* not an I/O error, as the real backends count it */
		CS_IO_ERR(base, true);
	return rc;
}

static iso_err slow_file_flush(cs_io *base)
{
	slow_file_io *f = (slow_file_io *)base;
	CS_IO_COUNT(base->flushes, 1);
	uint64_t d = slow_file_delay(f);
	/* Taken whole whatever the line says now, so bytes written under a line since removed are
	 * not charged to a later flush. */
	uint64_t cached = atomic_exchange_explicit(&f->wcache_bytes, 0, memory_order_relaxed);
	if (SLOW_FILE_IS_WCACHE(d) && cached) {
		uint64_t bps = (d & ~SLOW_FILE_WCACHE) * 1000000ull;
		iso_sleep_ns((uint64_t)((double)cached * 1e9 / (double)bps));
	}
	iso_err rc = SLOW_FILE_REFUSES_WRITES(d) ? ISO_ERR_IO : cs_io_flush(f->inner);
	if (rc != ISO_OK)
		CS_IO_ERR(base, true);
	return rc;
}

static iso_err slow_file_discard(cs_io *base, uint64_t off, uint64_t len)
{
	return cs_io_discard(((slow_file_io *)base)->inner, off, len);
}

static iso_err slow_file_report_zones(cs_io *base, uint64_t zone, cs_io_zone *out, size_t n,
				      size_t *got)
{
	return cs_io_report_zones(((slow_file_io *)base)->inner, zone, out, n, got);
}

static iso_err slow_file_zone_wp(cs_io *base, uint64_t off, uint64_t *wp)
{
	return cs_io_zone_wp(((slow_file_io *)base)->inner, off, wp);
}

static iso_err slow_file_room(cs_io *base, uint64_t *avail, uint64_t *total, uint64_t *grow)
{
	return cs_io_room(((slow_file_io *)base)->inner, avail, total, grow);
}

static uint64_t slow_file_size(cs_io *base)
{
	return cs_io_size(((slow_file_io *)base)->inner);
}

static void slow_file_close(cs_io *base)
{
	slow_file_io *f = (slow_file_io *)base;
	cs_io_close(f->inner);
	free(f);
}

static const cs_io_ops slow_file_ops = {
	.name = "slow",
	.read = slow_file_read,
	.read_medium = slow_file_read_medium,
	.write = slow_file_write,
	.flush = slow_file_flush,
	.discard = slow_file_discard,
	.zone_wp = slow_file_zone_wp,
	.report_zones = slow_file_report_zones,
	.room = slow_file_room,
	.size = slow_file_size,
	.close = slow_file_close,
};

cs_io *cs_io_slow_file_wrap(cs_io *inner, const char *control, const char *name)
{
	slow_file_io *f = iso_xcalloc(1, sizeof *f);
	f->base.ops = &slow_file_ops;
	f->base.block_size = inner->block_size;
	f->base.read_only = inner->read_only;
	f->base.zoned = inner->zoned;
	f->base.zone_bytes = inner->zone_bytes;
	f->base.conventional_zones = inner->conventional_zones;
	f->base.max_open_zones = inner->max_open_zones;
	f->base.zone_capacity = inner->zone_capacity;
	f->base.max_active_zones = inner->max_active_zones;
	f->inner = inner;
	iso_strlcpy(f->control, control, sizeof f->control);
	iso_strlcpy(f->name, name, sizeof f->name);
	return &f->base;
}
