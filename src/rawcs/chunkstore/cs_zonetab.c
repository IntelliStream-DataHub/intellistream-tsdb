/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_zonetab.c
 *	  The zone table of a host-managed device: one REPORT ZONES sweep at open, kept since.
 *
 * INTERFACE ROUTINES
 *		cs_zonetab_load			- read every zone's state at open
 *		cs_zonetab_destroy		- free it
 *		cs_zonetab_empty		- is this zone EMPTY, as far as the table knows
 *		cs_zonetab_note_used	- the allocator took the zone: it may hold anything now
 *		cs_zonetab_note_reset	- the zone was reset: it is EMPTY
 *		cs_zonetab_refresh		- re-report one zone after a write or reset failed on it
 *		cs_zonetab_reread		- re-report one zone for a reader
 *		cs_zonetab_bad			- has the drive called this zone READONLY or OFFLINE
 *
 * NOTES
 *	  Why a table (plan 3b-4-z7a): the allocator used to take whichever FREE segment its rotating
 *	  cursor reached and reset it at open. FREE is the store's word; the drive may disagree. A
 *	  checkpoint segment retired without a reset, a successor a failed roll handed back, or the
 *	  zone a power cut left a head in (#398) is FREE in the table and not EMPTY on the platter,
 *	  and the last of those can hold the only copy of acknowledged records. With the drive's own
 *	  answer at hand the allocator takes EMPTY zones first, and the suspicious set -- FREE but not
 *	  EMPTY -- is touched only when nothing else is left (z5 will hold it outright).
 *
 *	  The table is deliberately not kept current on every write: that would put work on the write
 *	  path of every device for a reader that only asks about FREE zones. A FREE zone can only
 *	  leave EMPTY by being allocated first, so marking it used at allocation (cs_segtab_set_type)
 *	  is enough, and a successful reset is the only way back. A write or reset that failed leaves
 *	  the pointer unknown, so the zone is re-reported; a re-report that fails too leaves the zone
 *	  used, which is the safe answer -- never EMPTY on a guess.
 *
 *	  The walkers read it too (plan 3b-4-z7b; cs_zonebad.c has the rule). A zone the table holds
 *	  EMPTY is exact, by the argument above. A used zone's pointer is only a lower bound, so a
 *	  reader re-reports the one zone it is about to walk (cs_zonetab_reread), which, unlike a
 *	  refresh, says nothing about use: a walk over a zone must not take it out of the EMPTY pool.
 *
 *	  The sweep asks for CS_IO_REPORT_BATCH zones per call (one ioctl per 4096 on a kernel
 *	  device). An I/O error refuses the open, as an unreadable superblock does: a drive that
 *	  cannot report its zones cannot be written safely either. A backend that has no report at
 *	  all (a test's own wrapper) leaves the table empty and the device as it was before.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_zonetab.h"

#include <stdlib.h>
#include <string.h>

#include "common/log.h"

/*
 * cs_zonetab_load
 *		Read every zone of a host-managed `io` into `t`, which the caller has zeroed.
 *
 * Returns ISO_OK with an empty table on a device that is not host-managed or whose backend cannot
 * report zones, ISO_OK with the table on success, and the report's error otherwise -- ISO_ERR_IO
 * from the drive, ISO_ERR_CORRUPT for an answer out of order -- with `t` left empty. Called at
 * open before anything is allocated, so no lock is needed yet.
 */
iso_err cs_zonetab_load(cs_zonetab *t, cs_io *io)
{
	memset(t, 0, sizeof *t);
	if (io->zoned != CS_ZONED_HOST_MANAGED)
		return ISO_OK;
	uint64_t bound = cs_io_zone_bound(io);
	if (bound == 0)
		return ISO_OK;

	cs_io_zone *zone = iso_xcalloc(bound, sizeof *zone);
	uint64_t answered = 0;
	iso_err rc = cs_io_report_zones_all(io, zone, bound, &answered);
	if (rc == ISO_ERR_UNSUPPORTED || (rc == ISO_OK && answered == 0)) {
		free(zone);
		return ISO_OK;
	}
	if (rc != ISO_OK) {
		free(zone);
		return rc;
	}
	t->zone = zone;
	t->used = iso_xcalloc(answered, 1);
	t->count = answered;
	t->zone_bytes = io->zone_bytes;
	return ISO_OK;
}

/*
 * cs_zonetab_destroy
 *		Free the table's arrays and leave it empty, as an unloaded one is. Safe on an empty or
 *		zeroed table. The segment table may point at `t`, so the device destroys that first.
 */
void cs_zonetab_destroy(cs_zonetab *t)
{
	free(t->zone);
	free(t->used);
	memset(t, 0, sizeof *t);
}

/*
 * cs_zonetab_empty
 *		True when the drive last said `zone` is EMPTY and nothing has been allocated in it since.
 *
 * Both the condition and the pointer are asked, so a drive whose answer disagrees with itself is
 * not taken for EMPTY. False for a conventional zone, a zone past the table, and on an empty
 * table. Caller holds dev->lock.
 */
bool cs_zonetab_empty(const cs_zonetab *t, uint64_t zone)
{
	if (zone >= t->count || t->used[zone])
		return false;
	const cs_io_zone *z = &t->zone[zone];
	return !z->conventional && z->cond == CS_ZONE_COND_EMPTY && z->wp == z->start;
}

/*
 * cs_zonetab_note_used
 *		A segment in `zone` was taken from FREE: anything may be written there from now on, so
 *		the zone is out of the EMPTY pool until a reset the drive acknowledges. Nothing for a
 *		zone past the table. Caller holds dev->lock.
 */
void cs_zonetab_note_used(cs_zonetab *t, uint64_t zone)
{
	if (zone < t->count)
		t->used[zone] = 1;
}

/*
 * cs_zonetab_note_reset
 *		A reset of `zone` returned success: its pointer is at its start and it is EMPTY.
 *
 * Only for a reset the drive acknowledged; a failed one is cs_zonetab_refresh's. Caller holds
 * dev->lock.
 */
void cs_zonetab_note_reset(cs_zonetab *t, uint64_t zone)
{
	if (zone >= t->count || t->zone[zone].conventional)
		return;
	t->zone[zone].wp = t->zone[zone].start;
	t->zone[zone].cond = CS_ZONE_COND_EMPTY;
	t->used[zone] = 0;
}

/*
 * cs_zonetab_refresh
 *		Re-report one zone after a write or a reset on it failed.
 *
 * The zone is marked used first and stays so: whatever the drive answers, something was asked of
 * it that did not complete, and only a later successful reset makes it EMPTY in the table again.
 * Returns the report's error, which the caller may only log -- it is already failing an operation
 * of its own. Caller holds dev->lock.
 */
iso_err cs_zonetab_refresh(cs_zonetab *t, cs_io *io, uint64_t zone)
{
	if (zone >= t->count)
		return ISO_OK;
	t->used[zone] = 1;
	t->refreshes++;
	cs_io_zone z;
	size_t got = 0;
	iso_err rc = cs_io_report_zones(io, zone, &z, 1, &got);
	if (rc == ISO_OK && (got != 1 || z.start != t->zone[zone].start))
		rc = ISO_ERR_CORRUPT;
	if (rc == ISO_OK)
		t->zone[zone] = z;
	return rc;
}

/*
 * cs_zonetab_reread
 *		Re-report one zone for a reader that is about to walk it.
 *
 * Leaves `used` alone and does not count in `refreshes`: nothing was asked of the zone. Returns
 * the report's error with the entry as it was, whose pointer is then a lower bound, or ISO_OK
 * for a zone past the table. Open path, or dev->lock held.
 */
iso_err cs_zonetab_reread(cs_zonetab *t, cs_io *io, uint64_t zone)
{
	if (zone >= t->count)
		return ISO_OK;
	cs_io_zone z;
	size_t got = 0;
	iso_err rc = cs_io_report_zones(io, zone, &z, 1, &got);
	if (rc == ISO_OK && (got != 1 || z.start != t->zone[zone].start))
		rc = ISO_ERR_CORRUPT;
	if (rc == ISO_OK)
		t->zone[zone] = z;
	return rc;
}

/*
 * cs_zonetab_bad
 *		True for a zone the drive last called READONLY or OFFLINE. False past the table.
 */
bool cs_zonetab_bad(const cs_zonetab *t, uint64_t zone)
{
	if (zone >= t->count)
		return false;
	uint8_t cond = t->zone[zone].cond;
	return cond == CS_ZONE_COND_READONLY || cond == CS_ZONE_COND_OFFLINE;
}
