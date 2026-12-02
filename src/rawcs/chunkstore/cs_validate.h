/* SPDX-License-Identifier: AGPL-3.0-only */
/* Validating structures read from a device.
 *
 * Everything in cs_format.h arrives from outside the process and is therefore hostile input (plan
 * section 0b). A record header that has had one bit flipped -- by bitrot, by a firmware bug, or by
 * a disk carried in from somewhere else -- presents an attacker-controlled `payload_len`, and code
 * that reads that length and allocates against it has a heap overflow rather than a corrupt chunk.
 *
 * The rule these functions exist to enforce is that **a field is checked against a bound that does
 * not come from the same input**. A record's payload length is checked against the segment
 * geometry, which comes from the superblock; the superblock is checked against the actual size of
 * the device, which comes from the kernel. A crc that validates proves the header was not
 * scrambled -- it proves nothing about whether `blk` points inside the device, because a crc
 * computed over corrupt-but-consistent fields is perfectly valid.
 *
 * Every function here is total: any 128 or 512 bytes may be passed in, including all zeroes or
 * uninitialised memory, and the result is a verdict rather than a crash. The fuzz tests in
 * tests/unit/test_cs_format.c hold them to that.
 */
#ifndef ISO_CHUNKSTORE_CS_VALIDATE_H
#define ISO_CHUNKSTORE_CS_VALIDATE_H

#include <stdbool.h>
#include <stddef.h>

#include "chunkstore/cs_format.h"
#include "chunkstore/cs_index.h"

/* The trusted geometry of an open device, derived once from a validated superblock. Every later
 * validation is against this, never against another field of the structure being checked. */
typedef struct {
	uint32_t block_size;
	uint64_t total_blocks;
	uint64_t segment_blocks;
	uint64_t first_segment_block;
	uint64_t segment_count;
	uint32_t max_chunk_bytes;
	/* CS_FEAT_INCOMPAT_INDEX64 (plan #422-b): the checkpoint's entries are the wide ones, and the
	 * device may have up to CS_MAX_TOTAL_BLOCKS_INDEX64 blocks. */
	bool index64;
	iso_uuid dev_uuid;
	iso_uuid cluster_uuid;
} cs_geom;

/* Validate a superblock against the device's actual size and derive the geometry.
 *
 * `device_size` comes from the kernel, not from the superblock, which is what makes this the root
 * of trust: a superblock claiming a 4 TB device on a 512 MiB file is rejected here, and every
 * later bound is computed from values that survived this check.
 *
 * Returns ISO_OK, or an error with a human-readable reason in `err` (section 0a: the message says
 * what is wrong and, where there is one, what to do about it).
 */
iso_err cs_geom_from_sb(cs_geom *g, const cs_superblock *sb, uint64_t device_size, char *err,
			size_t errsize);

/*
 * cs_geom_index_reaches
 *		True when every block of the device fits the index's block number: 32 bits, or 40 on a
 *		device with CS_FEAT_INCOMPAT_INDEX64.
 *
 * A narrow device that does not was formatted by a build before #422; cs_geom_from_sb accepts it
 * all the same (the probe behind `--force` must see it as formatted), and cs_open opens it
 * read-only. A wide one always does: cs_geom_from_sb refuses one past its cap.
 */
static inline bool cs_geom_index_reaches(const cs_geom *g)
{
	return g->total_blocks <= (g->index64 ? CS_MAX_TOTAL_BLOCKS_INDEX64 : CS_MAX_TOTAL_BLOCKS);
}

/* Bytes one index entry takes in a checkpoint payload of this device. */
static inline uint64_t cs_geom_index_entry_bytes(const cs_geom *g)
{
	return g->index64 ? sizeof(cs_index_entry64) : sizeof(cs_index_entry);
}

/* Bytes one trash entry takes in a checkpoint payload of this device. */
static inline uint64_t cs_geom_trash_entry_bytes(const cs_geom *g)
{
	return g->index64 ? sizeof(cs_trash_entry64) : sizeof(cs_trash_entry);
}

/* True when a block number lies inside the device. */
static inline bool cs_geom_block_ok(const cs_geom *g, uint64_t blk)
{
	return blk < g->total_blocks;
}

/* True when a segment number exists. */
static inline bool cs_geom_seg_ok(const cs_geom *g, uint64_t seg_no)
{
	return seg_no < g->segment_count;
}

/* First block of a segment, including its header block. Only call with a validated seg_no. */
static inline uint64_t cs_geom_seg_first_block(const cs_geom *g, uint64_t seg_no)
{
	return g->first_segment_block + seg_no * g->segment_blocks;
}

/* Block just past the end of a segment. */
static inline uint64_t cs_geom_seg_end_block(const cs_geom *g, uint64_t seg_no)
{
	return cs_geom_seg_first_block(g, seg_no) + g->segment_blocks;
}

/* Which segment a block belongs to. Returns false for a block in the reserved area. */
bool cs_geom_seg_of_block(const cs_geom *g, uint64_t blk, uint64_t *seg_no);

/* Byte offset of a block. */
static inline uint64_t cs_geom_block_off(const cs_geom *g, uint64_t blk)
{
	return blk * (uint64_t)g->block_size;
}

/* ------------------------------------------------------------------ structure validation */

/* Validate a segment header found at `seg_no`.
 *
 * Checks magic and crc, then that the header describes *this* segment of *this* device: a header
 * whose seg_no or dev_uuid disagrees is a stale block from a previous life or from another disk,
 * not a header to be trusted.
 */
iso_err cs_validate_seg_header(const cs_seg_header *h, const cs_geom *g, uint64_t seg_no);

/* Validate a record header found at absolute block `at_block`, inside segment `seg_no`.
 *
 * Beyond magic and crc this establishes the property the rest of the code relies on: that the
 * record, header and payload together, lies entirely within its own segment. After this returns
 * ISO_OK, `payload_len` may be used to size a read or an allocation.
 *
 * `expect_seg_seq` is the incarnation the caller believes the segment has; a record from an
 * earlier incarnation is stale data left behind by GC and is rejected. Pass 0 to skip that check
 * (the rebuild path, which has no checkpoint to tell it what to expect).
 */
iso_err cs_validate_rec_header(const cs_rec_header *h, const cs_geom *g, uint64_t seg_no,
			       uint64_t at_block, uint64_t expect_seg_seq);

/* Validate a checkpoint root: magic, crc, device identity, and that everything it points at lies
 * inside the device. A root that fails is ignored in favour of the other slot. */
iso_err cs_validate_ckpt_root(const cs_ckpt_root *r, const cs_geom *g);

/* Validate an index entry loaded from a checkpoint payload. A checkpoint is as untrusted as the
 * log: a corrupt entry must not put an out-of-range block into the index, where a later read
 * would follow it. */
iso_err cs_validate_index_entry(const cs_index_item *e, const cs_geom *g);

/* Validate a segment table entry from a checkpoint payload. */
iso_err cs_validate_segtab_entry(const cs_segtab_entry *e, const cs_geom *g, uint64_t seg_no);

/* Number of chunk ids in a TOMB payload, or 0 if the payload length is not a valid count. */
uint32_t cs_tomb_id_count(uint32_t payload_len);

#endif /* ISO_CHUNKSTORE_CS_VALIDATE_H */
