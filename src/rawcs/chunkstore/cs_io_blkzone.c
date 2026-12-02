/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_blkzone.c
 *	  The code that runs only against a kernel zoned block device: its zone
 *	  geometry, its write pointers and its zone reset.
 *
 * INTERFACE ROUTINES
 *		cs_io_blkzone_dev_geometry		- a zoned device's geometry, as an open records it
 *		cs_io_blkzone_probe_geometry	- the same, as cs_io_probe reports it
 *		cs_io_blkzone_reset				- reset the zones of a byte range (BLKRESETZONE)
 *		cs_io_dev_zone_wp				- one zone's write pointer (BLKREPORTZONE)
 *		cs_io_dev_report_zones			- a run of zones' descriptors (BLKREPORTZONE)
 *
 * NOTES
 *	  cs_io_sync.c opens and probes any device, a file or a block device, and
 *	  hands this file the part that only a host-managed or host-aware block
 *	  device reaches: once sysfs has said the queue is zoned, the zone size, the
 *	  open-zone limit and the zone count come from sysfs, the conventional zones
 *	  at the front are counted from a zone report, a discard is a zone reset and
 *	  a scan asks the kernel for a zone's write pointer. Both backends (sync and
 *	  io_uring) go through here, by way of cs_io_dev.h.
 *
 *	  It is a file of its own for the coverage floor, not for the design. The
 *	  unit suite never loads a kernel module to make a zoned device (the user's
 *	  decision of 2026-10-21, z1a), so on a host without one none of this runs:
 *	  the zoned rules are tested on every run through the simulated drive in
 *	  cs_io_zoned.c, and the code here runs where a kernel zoned device is
 *	  handed in through ISO_TEST_ZONED_DEV (test_cs_io.c) -- the VM tier
 *	  (track z12) and the fleet. scripts/coverage-exempt.txt exempts this file
 *	  from the floor only while ISO_TEST_ZONED_DEV is unset; generic block-device
 *	  code (sizes, sectors, BLKDISCARD) stays in cs_io_sync.c, under the floor.
 *
 *	  Nothing here holds a lock or keeps state: each call is a few ioctls or
 *	  sysfs reads on the descriptor or the queue directory the caller passes.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_io.h"

#include "chunkstore/cs_io_dev.h"

#include <errno.h>
#include <linux/blkzoned.h>
#include <stdlib.h>
#include <sys/ioctl.h>

/* A sysfs queue attribute as a number, or `dflt` when it is missing or not one. */
static uint64_t sysfs_queue_u64(const char *qdir, const char *attr, uint64_t dflt)
{
	char buf[64];
	if (!cs_io_sysfs_queue_read(qdir, attr, buf, sizeof buf))
		return dflt;
	uint64_t v;
	return iso_parse_u64(buf, 10, &v) ? v : dflt;
}

/*
 * survey_zones
 *		Count the conventional zones at the front of a zoned device and read the writable
 *		capacity of the first sequential zone behind them.
 *
 * Conventional zones sit at the front, so the scan stops at the first sequential one rather than
 * walking thousands. Its capacity comes from the report when the kernel says the field is filled
 * (BLK_ZONE_REP_CAPACITY, Linux 5.9 and later) and is the zone's length otherwise, which is what
 * an older kernel's drives all had. `*capacity` stays 0 when no sequential zone was reported.
 *
 * The decision over each report is cs_io_zone_survey_report's (cs_io_sync.c, covered); its NOTE
 * and XXX say what a failed report and a drive of mixed capacities leave unchecked.
 */
static void survey_zones(int fd, uint64_t size, uint64_t *conventional, uint64_t *capacity)
{
	size_t bufsz = sizeof(struct blk_zone_report) + 64 * sizeof(struct blk_zone);
	struct blk_zone_report *rep = iso_xcalloc(1, bufsz);
	uint64_t sector = 0;

	*conventional = 0;
	*capacity = 0;
	/* A failed or empty report ends the survey where it stands; cs_io_zone_survey_report's
	 * NOTE says why a capacity left at 0 is safe. */
	while (sector < size / 512) {
		rep->sector = sector;
		rep->nr_zones = 64;
		rep->flags = 0;
		if (ioctl(fd, BLKREPORTZONE, rep) != 0 || rep->nr_zones == 0)
			break;
		if (cs_io_zone_survey_report(rep, conventional, capacity, &sector))
			break;
	}

	free(rep);
}

/*
 * cs_io_blkzone_dev_geometry
 *		Fill a zoned block device's zone size, open- and active-zone limits, conventional zones
 *		and the capacity of its first sequential zone.
 *
 * Called by cs_io_dev_open once sysfs has said the device is zoned (out->zoned is set)
 * and out->size is known; `fd` is the open device. A missing attribute reads as 0, which is what
 * the callers treat as "not known".
 */
void cs_io_blkzone_dev_geometry(int fd, const char *qdir, cs_io_dev *out)
{
	out->zone_bytes = sysfs_queue_u64(qdir, "chunk_sectors", 0) * 512;
	out->max_open_zones = (uint32_t)sysfs_queue_u64(qdir, "max_open_zones", 0);
	out->max_active_zones = (uint32_t)sysfs_queue_u64(qdir, "max_active_zones", 0);
	survey_zones(fd, out->size, &out->conventional_zones, &out->zone_capacity);
}

/*
 * cs_io_blkzone_probe_geometry
 *		Fill what cs_io_probe reports of a zoned block device: zone size, zone count, open-zone
 *		limit and conventional zones.
 *
 * Called once out->zoned and out->size are set. Unlike the open, the probe reports the zone count,
 * and counts conventional zones only when it knows the zone size.
 */
void cs_io_blkzone_probe_geometry(int fd, const char *qdir, cs_io_probe_info *out)
{
	uint64_t chunk_sectors = sysfs_queue_u64(qdir, "chunk_sectors", 0);
	out->zone_bytes = chunk_sectors * 512;
	out->zone_count = sysfs_queue_u64(qdir, "nr_zones", 0);
	out->max_open_zones = (uint32_t)sysfs_queue_u64(qdir, "max_open_zones", 0);
	out->max_active_zones = (uint32_t)sysfs_queue_u64(qdir, "max_active_zones", 0);

	/* The kernel does not publish the conventional-zone count, so it is counted from a zone
	 * report. */
	if (out->zone_bytes)
		survey_zones(fd, out->size, &out->conventional_zones, &out->zone_capacity);
}

/*
 * cs_io_blkzone_reset
 *		Reset the zones covering [off, off + len) of the zoned block device `fd`.
 *
 * On a zoned device this is the discard, and the only way to make a sequential zone writable
 * again -- a discard would not do it, and neither would writing zeroes, which the drive rejects
 * outright (plan section 3a). Returns ISO_ERR_UNSUPPORTED where the kernel has no zone reset for
 * the device, and the errno's error otherwise; a failed reset leaves the zones as they were.
 */
iso_err cs_io_blkzone_reset(int fd, uint64_t off, uint64_t len)
{
	struct blk_zone_range range = { .sector = off / 512, .nr_sectors = len / 512 };
	if (ioctl(fd, BLKRESETZONE, &range) == 0)
		return ISO_OK;
	if (errno == EOPNOTSUPP || errno == ENOTTY)
		return ISO_ERR_UNSUPPORTED;
	return iso_err_from_errno(errno);
}

/*
 * cs_io_dev_zone_wp
 *		The write pointer of the zone holding `off`, from a single-zone report.
 *
 * ISO_ERR_UNSUPPORTED unless `d` is a host-managed block device of known zone size; ISO_ERR_IO
 * when the report fails. A conventional zone has no pointer, so its end is the answer: the whole
 * zone is writable, and the end is what a scan wants. A host-aware drive is unsupported here: it
 * is written at random, and its pointers bound nothing (#1283, see cs_io_zone_wp).
 */
iso_err cs_io_dev_zone_wp(const cs_io_dev *d, uint64_t off, uint64_t *wp)
{
	if (!d->is_block_device || d->zoned != CS_ZONED_HOST_MANAGED || d->zone_bytes == 0)
		return ISO_ERR_UNSUPPORTED;

	size_t bufsz = sizeof(struct blk_zone_report) + sizeof(struct blk_zone);
	struct blk_zone_report *rep = iso_xcalloc(1, bufsz);
	rep->sector = (off / d->zone_bytes) * (d->zone_bytes / 512);
	rep->nr_zones = 1;

	iso_err rc = ISO_OK;
	if (ioctl(d->fd, BLKREPORTZONE, rep) != 0 || rep->nr_zones == 0) {
		rc = ISO_ERR_IO;
	} else if (rep->zones[0].type == BLK_ZONE_TYPE_CONVENTIONAL) {
		/* No pointer: the whole zone is writable, and its end is the answer a scan wants. */
		*wp = (rep->zones[0].start + rep->zones[0].len) * 512;
	} else {
		*wp = rep->zones[0].wp * 512;
	}

	free(rep);
	return rc;
}

/*
 * cs_io_dev_report_zones
 *		Up to `n` zones from `zone`, in one BLKREPORTZONE (at most CS_IO_REPORT_BATCH).
 *
 * `*got` is what the kernel answered, which may be fewer than asked and is 0 past the last zone.
 * ISO_ERR_UNSUPPORTED on anything but a zoned block device.
 */
iso_err cs_io_dev_report_zones(const cs_io_dev *d, uint64_t zone, cs_io_zone *out, size_t n,
			       size_t *got)
{
	*got = 0;
	if (!d->is_block_device || d->zoned == CS_ZONED_NONE || d->zone_bytes == 0)
		return ISO_ERR_UNSUPPORTED;
	n = ISO_MIN(n, (size_t)CS_IO_REPORT_BATCH);
	struct blk_zone_report *rep =
		iso_xcalloc(1, sizeof(struct blk_zone_report) + n * sizeof(struct blk_zone));
	rep->sector = zone * (d->zone_bytes / 512);
	rep->nr_zones = (uint32_t)n;

	iso_err rc = ISO_OK;
	if (ioctl(d->fd, BLKREPORTZONE, rep) != 0) {
		rc = iso_err_from_errno(errno);
	} else {
		uint32_t answered = ISO_MIN(rep->nr_zones, (uint32_t)n);
		for (uint32_t i = 0; i < answered; i++)
			cs_io_zone_from_blk(&rep->zones[i], (rep->flags & BLK_ZONE_REP_CAPACITY) != 0,
					    &out[i]);
		*got = answered;
	}
	free(rep);
	return rc;
}
