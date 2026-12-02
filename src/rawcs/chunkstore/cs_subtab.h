/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_subtab.h
 *	  The sub-block table a chunk record carries in its padding: choosing
 *	  its size, building it, finding it, and checking a range by it.
 *
 * The format is cs_subtab_hdr in cs_format.h; the design is plan 2055 (mf13) and the NOTES of
 * cs_subtab.c. Pure functions over caller-owned buffers: no device, no lock, no IO.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_SUBTAB_H
#define ISO_CHUNKSTORE_CS_SUBTAB_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_format.h"
#include "crypto/hash.h"

/* The smallest sub-block a table is cut at: 2^14 = 16 KiB. Below it a range saves little device
 * time (a read is whole blocks, and the payload sits 128 bytes off block alignment, so a range
 * reads up to one sub-block plus a block) while the reduction a reader pays grows by one parent
 * compression per entry; the measurement that chose it is in plan 2055 mf13. */
#define CS_SUBTAB_MIN_SHIFT 14u
#define CS_SUBTAB_CV_LEN 32u

/* What checking a range by the table found. */
typedef enum {
	CS_SUBTAB_OK = 0,        /* every covering sub-block is the table's, and the table the hash's */
	CS_SUBTAB_TABLE_BAD = 1, /* the table does not reduce to the record's hash */
	CS_SUBTAB_DATA_BAD = 2,  /* a covering sub-block is not the one the table names */
} cs_subtab_verdict;

unsigned cs_subtab_shift(uint32_t payload_len, uint32_t block_size);
size_t cs_subtab_size(uint32_t payload_len, unsigned shift);
size_t cs_subtab_build(const void *payload, uint32_t payload_len, unsigned shift,
		       const iso_hash *want, uint8_t *out);
bool cs_subtab_parse(const uint8_t *tail, size_t tail_avail, uint32_t payload_len,
		     unsigned *shift, uint32_t *count);
cs_subtab_verdict cs_subtab_check(const uint8_t *tail, uint32_t count, unsigned shift,
				  const uint8_t *payload, uint32_t payload_len, const iso_hash *want,
				  uint32_t off, uint32_t len);

#endif
