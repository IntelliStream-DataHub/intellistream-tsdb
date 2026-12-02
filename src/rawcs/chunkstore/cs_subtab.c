/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_subtab.c
 *	  The sub-block table: per-record BLAKE3 subtree CVs that let a ranged
 *	  read verify only the bytes it returns (plan 2055, mf13).
 *
 * INTERFACE ROUTINES
 *		cs_subtab_shift		- the sub-block size a record of this length gets, or none
 *		cs_subtab_size		- the bytes its table takes in the padding
 *		cs_subtab_build		- build the table, proving it against the caller's hash
 *		cs_subtab_parse		- find a table in a record's padding, or say there is none
 *		cs_subtab_check		- check a range of the payload by the table
 *
 * NOTES
 *	  A record is its header, its payload, and zeroes to the end of its last block. The table
 *	  lives in those zeroes, so the record's extent -- which replay, GC, scrub, validate and the
 *	  checkpoint each compute from `payload_len` alone -- does not change, and a record is
 *	  still written in one write. The price is that a table must fit the padding: the size is
 *	  chosen per record as the smallest power of two at or above CS_SUBTAB_MIN_SHIFT whose table
 *	  fits, and a record with too little padding, or with one sub-block or less, has none and is
 *	  read whole as it always was. At a 4 KiB block a 1 MiB payload leaves 3968 bytes: 64
 *	  entries at 16 KiB.
 *
 *	  What makes the table safe is that it proves nothing on its own. `cs_subtab_check` reduces
 *	  the whole table to a root and requires it to be the record's own `hash` -- the digest a
 *	  whole read verifies -- before it compares a single covering sub-block with it; the CVs
 *	  are BLAKE3's own tree nodes, hashed at their offsets (crypto/hashtree.c). So a table that
 *	  is rotten, zeroed, spliced from another record or written by a bad sender is refused,
 *	  and a sub-block that is rotten, moved, or another record's is refused, and nothing
 *	  passes here that a whole read would refuse. The crc and the length fields only tell a
 *	  table from no table cheaply, so that an absent one is not counted as damage.
 *
 *	  `cs_subtab_build` likewise writes a table only when the CVs it computed reduce to the hash
 *	  the caller gave: a PUT whose bytes do not match its hash is refused by store_chunk
 *	  (cs_dev.c) with ISO_ERR_CORRUPT and nothing is written (the review of mf13, F4).
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_subtab.h"

#include <string.h>

#include "common/crc32c.h"
#include "common/log.h"
#include "crypto/hashtree.h"

ISO_STATIC_ASSERT(CS_SUBTAB_CV_LEN == ISO_HASHTREE_CV_LEN, "a table entry is one CV");
ISO_STATIC_ASSERT(sizeof(iso_hash_cv) == CS_SUBTAB_CV_LEN, "CVs are stored packed");

/* The zeroes after a payload of this length, to the end of its last block. */
static size_t padding_of(uint32_t payload_len, uint32_t block_size)
{
	return (size_t)cs_rec_blocks(payload_len, block_size) * block_size - CS_REC_HDR_SIZE -
	       payload_len;
}

/*
 * cs_subtab_size
 *		The bytes a table of `payload_len` at `shift` takes: its header and one CV a sub-block.
 */
size_t cs_subtab_size(uint32_t payload_len, unsigned shift)
{
	return sizeof(cs_subtab_hdr) +
	       (size_t)iso_hashtree_count(payload_len, shift) * CS_SUBTAB_CV_LEN;
}

/*
 * cs_subtab_shift
 *		The sub-block shift a chunk record of `payload_len` bytes gets, or 0 for no table.
 *
 * The smallest shift from CS_SUBTAB_MIN_SHIFT up whose table fits the record's padding at this
 * block size, as long as the payload still spans at least two sub-blocks at it.
 */
unsigned cs_subtab_shift(uint32_t payload_len, uint32_t block_size)
{
	size_t pad = padding_of(payload_len, block_size);
	for (unsigned shift = CS_SUBTAB_MIN_SHIFT; shift <= ISO_HASHTREE_MAX_SHIFT; shift++) {
		if (iso_hashtree_count(payload_len, shift) < 2)
			return 0;
		if (cs_subtab_size(payload_len, shift) <= pad)
			return shift;
	}
	return 0;
}

static uint32_t table_crc(const cs_subtab_hdr *h, const uint8_t *cvs, uint32_t count)
{
	uint32_t crc = iso_crc32c(0, h, offsetof(cs_subtab_hdr, crc32c));
	return iso_crc32c(crc, cvs, (size_t)count * CS_SUBTAB_CV_LEN);
}

/*
 * cs_subtab_build
 *		Build the table of `payload` at `shift` into `out` (cs_subtab_size bytes).
 *
 * One BLAKE3 pass over the payload. Returns the table's size, or 0 -- and `out` is then not a
 * table -- when the CVs do not reduce to `want`: the caller's hash is not of these bytes, and
 * store_chunk refuses the write. `shift` comes from cs_subtab_shift.
 */
size_t cs_subtab_build(const void *payload, uint32_t payload_len, unsigned shift,
		       const iso_hash *want, uint8_t *out)
{
	uint64_t count = iso_hashtree_count(payload_len, shift);
	ISO_ASSERT(count >= 2 && count <= UINT32_MAX);

	/* The CVs go straight to where they are kept; `out` past the header is 32-byte packed
	 * iso_hash_cv, which has alignment 1. */
	iso_hash_cv *cvs = (iso_hash_cv *)(out + sizeof(cs_subtab_hdr));
	iso_hashtree_cvs(payload, payload_len, shift, cvs);
	iso_hash root;
	iso_hashtree_root(cvs, count, &root);
	if (memcmp(root.b, want->b, ISO_HASH_LEN) != 0)
		return 0;

	cs_subtab_hdr h;
	memset(&h, 0, sizeof h);
	memcpy(h.magic, CS_SUBTAB_MAGIC, 4);
	h.version = CS_SUBTAB_VERSION;
	h.shift = (uint8_t)shift;
	h.count = (uint32_t)count;
	h.payload_len = payload_len;
	h.crc32c = table_crc(&h, (const uint8_t *)cvs, h.count);
	memcpy(out, &h, sizeof h);
	return cs_subtab_size(payload_len, shift);
}

/*
 * cs_subtab_parse
 *		Find the table at `tail` -- the record's bytes right after its payload, `tail_avail` of
 *		them to the end of the record's last block -- for a payload of `payload_len`.
 *
 * True with the shift and count when one is there and every field agrees with the record:
 * magic, version, a shift in range, the count that shift gives `payload_len` (at least two),
 * the same payload length, a table that fits `tail_avail`, and its crc. False otherwise, which
 * means "read whole", not "damaged". Every field is checked before any is used to size anything.
 */
bool cs_subtab_parse(const uint8_t *tail, size_t tail_avail, uint32_t payload_len,
		     unsigned *shift, uint32_t *count)
{
	cs_subtab_hdr h;
	if (tail_avail < sizeof h)
		return false;
	memcpy(&h, tail, sizeof h);
	if (memcmp(h.magic, CS_SUBTAB_MAGIC, 4) != 0 || h.version != CS_SUBTAB_VERSION)
		return false;
	if (h.shift < CS_SUBTAB_MIN_SHIFT || h.shift > ISO_HASHTREE_MAX_SHIFT ||
	    h.payload_len != payload_len)
		return false;
	uint64_t want = iso_hashtree_count(payload_len, h.shift);
	if (want < 2 || h.count != want)
		return false;
	if (cs_subtab_size(payload_len, h.shift) > tail_avail)
		return false;
	if (table_crc(&h, tail + sizeof h, h.count) != h.crc32c)
		return false;
	*shift = h.shift;
	*count = h.count;
	return true;
}

/*
 * cs_subtab_check
 *		Check payload bytes [off, off + len) by a table cs_subtab_parse accepted.
 *
 * `payload` points at payload byte 0 of the record image; only the sub-blocks covering the range
 * are read from it, so the rest may be anything. The table must first reduce to `want`, the
 * record header's hash; then each covering sub-block's CV, computed at its own index, must be the
 * table's. The range is the caller's to have bounded by `payload_len`, and must be non-empty.
 */
cs_subtab_verdict cs_subtab_check(const uint8_t *tail, uint32_t count, unsigned shift,
				  const uint8_t *payload, uint32_t payload_len, const iso_hash *want,
				  uint32_t off, uint32_t len)
{
	ISO_ASSERT(len > 0 && (uint64_t)off + len <= payload_len);
	const iso_hash_cv *cvs = (const iso_hash_cv *)(tail + sizeof(cs_subtab_hdr));

	iso_hash root;
	iso_hashtree_root(cvs, count, &root);
	if (memcmp(root.b, want->b, ISO_HASH_LEN) != 0)
		return CS_SUBTAB_TABLE_BAD;

	uint64_t sub = 1ULL << shift;
	for (uint64_t i = off >> shift; i <= ((uint64_t)off + len - 1) >> shift; i++) {
		uint64_t at = i << shift;
		iso_hash_cv got;
		iso_hashtree_cv(payload + at, (size_t)ISO_MIN(sub, payload_len - at), i, shift, &got);
		if (memcmp(got.b, cvs[i].b, CS_SUBTAB_CV_LEN) != 0)
			return CS_SUBTAB_DATA_BAD;
	}
	return CS_SUBTAB_OK;
}
