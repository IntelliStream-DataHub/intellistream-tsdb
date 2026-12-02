/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_zonetab.h
 *	  The zone table: what a host-managed drive said of each zone at open.
 *
 * One REPORT ZONES sweep at open fills it (plan 3b-4-z7a); it is not refreshed per write, so the
 * write path is unchanged. Three events keep it honest for its one reader today, the allocator:
 * a segment taken from FREE marks its zone used (anything may have been written since), a
 * successful reset makes it EMPTY again, and a failed write or reset re-reports that one zone.
 * The pointer of a used zone is therefore a lower bound, never an answer; z7b's readers will
 * want more and refresh what they read.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_ZONETAB_H
#define ISO_CHUNKSTORE_CS_ZONETAB_H

#include <stdbool.h>
#include <stdint.h>

#include "chunkstore/cs_io.h"

/*
 * Owned by the device and protected by `dev->lock`, as the segment table that reads it is. Empty
 * (count 0, NULL arrays) off a host-managed device and on a backend that cannot report zones; every
 * function below then does nothing, and the allocator orders as it did before the table.
 */
typedef struct {
	cs_io_zone *zone;   /* per zone from zone 0, as last reported (or reset) */
	uint8_t *used;      /* per zone: taken by the allocator since that report or reset */
	uint64_t count;     /* zones the device answered at load */
	uint64_t zone_bytes; /* bytes per zone, the device's; set at load, 0 on an empty table */
	uint64_t refreshes; /* one-zone re-reports made since load, for tests */
} cs_zonetab;

/* Fill the table from one REPORT ZONES sweep; empty off a host-managed device. */
iso_err cs_zonetab_load(cs_zonetab *t, cs_io *io);
/* Free the arrays and leave the table empty. */
void cs_zonetab_destroy(cs_zonetab *t);
/* True only for a zone the drive called EMPTY that nothing has taken since. */
bool cs_zonetab_empty(const cs_zonetab *t, uint64_t zone);
/* A segment in the zone was taken: out of the EMPTY pool until a reset. */
void cs_zonetab_note_used(cs_zonetab *t, uint64_t zone);
/* The drive acknowledged a reset of the zone: EMPTY again. */
void cs_zonetab_note_reset(cs_zonetab *t, uint64_t zone);
/* Re-report one zone after a failed write or reset; it stays used either way. */
iso_err cs_zonetab_refresh(cs_zonetab *t, cs_io *io, uint64_t zone);
/* Re-report one zone for a reader: its pointer and condition, and nothing about its use. */
iso_err cs_zonetab_reread(cs_zonetab *t, cs_io *io, uint64_t zone);
/* True for a zone the drive calls READONLY or OFFLINE. */
bool cs_zonetab_bad(const cs_zonetab *t, uint64_t zone);

/* The zone holding byte `off`. Meaningful only on a loaded table. */
static inline uint64_t cs_zonetab_zone_of(const cs_zonetab *t, uint64_t off)
{
	return t->zone_bytes ? off / t->zone_bytes : 0;
}

#endif /* ISO_CHUNKSTORE_CS_ZONETAB_H */
