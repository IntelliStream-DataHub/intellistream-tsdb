/* SPDX-License-Identifier: AGPL-3.0-only */
/* The parts of a device that do not depend on how IO is issued.
 *
 * Both backends open the same kind of thing -- a block device or a file standing in for one --
 * and both release space the same way. Only the data path differs, so opening and discarding live
 * here and each backend layers its own read, write and flush on top. Duplicating this was the
 * alternative, and a zoned discard that is right in one backend and wrong in the other is exactly
 * the sort of bug that only shows up on the hardware nobody has to hand.
 *
 * Not a public header.
 */
#ifndef ISO_CHUNKSTORE_CS_IO_DEV_H
#define ISO_CHUNKSTORE_CS_IO_DEV_H

#include "chunkstore/cs_io.h"

typedef struct {
	int fd;
	uint64_t size;
	bool is_block_device;
	cs_zoned_model zoned;
	uint64_t zone_bytes;
	uint64_t conventional_zones;
	uint32_t max_open_zones;
	uint64_t zone_capacity;      /* as in cs_io */
	uint32_t max_active_zones;   /* as in cs_io */
} cs_io_dev;

/* The open(2) flags of cs_io_dev_open: O_EXCL to write a block device, O_DIRECT for any open of a
 * host-managed drive (cs_io_sync.c has the contract). */
int cs_io_open_flags(bool read_only, bool direct, bool create, bool is_blk, bool host_managed);

/* Whether an open refused with `open_errno` may be tried without O_DIRECT; never for a
 * host-managed drive (cs_io_sync.c). */
bool cs_io_dev_may_open_buffered(int open_errno, bool host_managed);

/* Whether a descriptor opened with `flags` on a drive of `model` is one cs_io_dev_open refuses:
 * on a host-managed drive, without O_DIRECT, or writable without O_EXCL (cs_io_sync.c). */
bool cs_io_dev_host_managed_misopened(int flags, cs_zoned_model model);

/* Open `path` and learn its size and zoned geometry; a writable block device is claimed
 * exclusively, and a host-managed drive is opened O_DIRECT or refused (cs_io_sync.c has the
 * contract). */
iso_err cs_io_dev_open(const char *path, bool read_only, bool direct, bool create, uint64_t size,
		       cs_io_dev *out, char *err, size_t errsize);

/* The O_DIRECT descriptor a buffered device reads its medium through (#355), or -1. */
int cs_io_dev_medium_open(int fd, const char *path);

/* Read a whole range through that descriptor; UNSUPPORTED means "read it the ordinary way". */
iso_err cs_io_dev_medium_read(cs_io *base, int medium_fd, void *buf, size_t len, uint64_t off);

/* What a direct pread that failed with `e`, `done` bytes in, makes of the read. */
iso_err cs_io_dev_medium_err(int e, size_t done);

/* A zone reset on a host-managed drive, BLKDISCARD on any other block device (a host-aware one
 * included: it is laid out conventional), a hole punch on a file. */
iso_err cs_io_dev_discard(const cs_io_dev *d, uint64_t off, uint64_t len);

/* The room on the filesystem holding a file, and how much of the file is not yet allocated (the
 * `room` op), or ISO_ERR_UNSUPPORTED for a block device. */
iso_err cs_io_dev_room(const cs_io_dev *d, uint64_t *avail, uint64_t *total, uint64_t *grow);

/* The sysfs root the lookups start from ("/sys"); a unit test points it at a fake tree. */
extern const char *cs_io_sysfs_root;

struct stat;

/* When set, may change the copy of the stat (fd -1) or fstat of a path that cs_io_dev_open reads
 * the zoned model from; NULL in every program, a unit test's stand-in for a host-managed drive
 * (cs_io_sync.c). */
extern void (*cs_io_dev_stat_hook)(const char *path, int fd, struct stat *st);

/* The zoned model of what `st` describes: CS_ZONED_NONE unless it is a block device
 * (cs_io_sync.c). */
cs_zoned_model cs_io_dev_stat_model(const struct stat *st, char *qdir, size_t qdirsize);

/* A block device's zoned model and sysfs queue directory, found from its device number
 * (cs_io_sync.c). */
cs_zoned_model cs_io_sysfs_zoned(dev_t rdev, char *qdir, size_t qdirsize);

/* cs_io_sysfs_zoned for the block device a path names, through any link, with its number in
 * `*rdev` (0 for anything that is not a block device) (cs_io_sync.c). */
cs_zoned_model cs_io_sysfs_zoned_for_path(const char *path, dev_t *rdev, char *qdir,
					  size_t qdirsize);

/* One line of an attribute in a queue directory cs_io_sysfs_zoned found (cs_io_sync.c). */
bool cs_io_sysfs_queue_read(const char *qdir, const char *attr, char *out, size_t outsize);

/* cs_io_drive_managed_warning by device number, for a fake sysfs tree (cs_io_sync.c). */
bool cs_io_sysfs_zoned_cap_warning(dev_t rdev, const char *path, char *out, size_t outsize);

/* What only a kernel zoned block device reaches (cs_io_blkzone.c): its geometry as an open and as
 * a probe record it, its zone reset, and a zone's write pointer from a single-zone report. */
void cs_io_blkzone_dev_geometry(int fd, const char *qdir, cs_io_dev *out);
void cs_io_blkzone_probe_geometry(int fd, const char *qdir, cs_io_probe_info *out);
iso_err cs_io_blkzone_reset(int fd, uint64_t off, uint64_t len);
iso_err cs_io_dev_zone_wp(const cs_io_dev *d, uint64_t off, uint64_t *wp);
iso_err cs_io_dev_report_zones(const cs_io_dev *d, uint64_t zone, cs_io_zone *out, size_t n,
			       size_t *got);
/* One kernel zone descriptor in cs_io_zone's units; `has_capacity` is BLK_ZONE_REP_CAPACITY. */
struct blk_zone;
void cs_io_zone_from_blk(const struct blk_zone *b, bool has_capacity, cs_io_zone *out);
/* One zone report into the survey of conventional zones and the first sequential zone's
 * capacity; true once that zone was met (cs_io_sync.c). */
struct blk_zone_report;
bool cs_io_zone_survey_report(const struct blk_zone_report *rep, uint64_t *conventional,
			      uint64_t *capacity, uint64_t *next_sector);

#endif /* ISO_CHUNKSTORE_CS_IO_DEV_H */
