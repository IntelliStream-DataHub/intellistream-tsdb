/* SPDX-License-Identifier: AGPL-3.0-only */
#include "chunkstore/cs_validate.h"

#include <stdio.h>
#include <string.h>

#include "codec/compress.h"
#include "common/log.h"

/* Error messages here are read by an operator staring at a device that will not mount, so they
 * name the value that was wrong and, where there is an action, the action (plan section 0a). */
#define BAIL(rc, ...)                                        \
	do {                                                 \
		if (err)                                     \
			snprintf(err, errsize, __VA_ARGS__); \
		return (rc);                                 \
	} while (0)

iso_err cs_geom_from_sb(cs_geom *g, const cs_superblock *sb, uint64_t device_size, char *err,
			size_t errsize)
{
	memset(g, 0, sizeof *g);

	/* The crc comes first: it is the cheapest check and everything after it is only meaningful
	 * on a header that was not scrambled. It does not, however, say the fields make sense --
	 * a crc computed over corrupt-but-consistent values validates perfectly. */
	if (!cs_magic_eq(sb->magic, CS_SB_MAGIC, 8))
		BAIL(ISO_ERR_CORRUPT,
		     "not an IntelliStream device: superblock magic is wrong. "
		     "Use `isod device init` to format it, which erases everything on it.");

	if (iso_crc32c_hdr(sb, sizeof *sb) != sb->crc32c)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock checksum mismatch: the block holding it is damaged");

	if (sb->format_version != CS_FORMAT_VERSION)
		BAIL(ISO_ERR_UNSUPPORTED,
		     "device uses format version %u, this build understands version %u",
		     sb->format_version, CS_FORMAT_VERSION);

	if (sb->feature_incompat & ~CS_FEAT_INCOMPAT_KNOWN)
		BAIL(ISO_ERR_UNSUPPORTED,
		     "device requires features this build does not have (incompat bits 0x%llx); "
		     "upgrade isod on this node",
		     (unsigned long long)(sb->feature_incompat & ~CS_FEAT_INCOMPAT_KNOWN));

	if (!cs_block_size_ok(sb->block_size))
		BAIL(ISO_ERR_CORRUPT,
		     "superblock block_size %u is not a power of two between %u and %u",
		     sb->block_size, CS_MIN_BLOCK_SIZE, CS_MAX_BLOCK_SIZE);

	/* The root of trust: the device's real size comes from the kernel, not from the structure
	 * being validated. Every bound below derives from a value that passed this. */
	uint64_t real_blocks = device_size / sb->block_size;
	if (sb->total_blocks == 0 || sb->total_blocks > real_blocks)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock claims %llu blocks but the device holds %llu "
		     "(%llu bytes at a %u-byte block). The device may have been shrunk, or this "
		     "is the wrong device.",
		     (unsigned long long)sb->total_blocks, (unsigned long long)real_blocks,
		     (unsigned long long)device_size, sb->block_size);
	/* No build writes a wide device past the wide index's reach (plan #422-b), so one that
	 * claims to be is not a device to open, read-only or otherwise. */
	if ((sb->feature_incompat & CS_FEAT_INCOMPAT_INDEX64) &&
	    sb->total_blocks > CS_MAX_TOTAL_BLOCKS_INDEX64)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock claims %llu blocks with 64-bit block numbers, more than the %llu any "
		     "build formats",
		     (unsigned long long)sb->total_blocks,
		     (unsigned long long)CS_MAX_TOTAL_BLOCKS_INDEX64);

	if (sb->segment_blocks < 2)
		BAIL(ISO_ERR_CORRUPT, "superblock segment_blocks %llu is too small",
		     (unsigned long long)sb->segment_blocks);

	/* No format writes more (CS_MAX_SEGMENT_BLOCKS): the segment table could not count what such
	 * a segment holds. */
	if (sb->segment_blocks > CS_MAX_SEGMENT_BLOCKS)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock segment_blocks %llu is more than the %llu a segment can count: the "
		     "superblock is damaged (an open then reads its backup copy), or an older build "
		     "formatted it with segments this one cannot count: let the cluster rebuild its "
		     "data elsewhere and format it again with smaller segments.",
		     (unsigned long long)sb->segment_blocks, (unsigned long long)CS_MAX_SEGMENT_BLOCKS);

	if (sb->first_segment_block < 3 || sb->first_segment_block >= sb->total_blocks)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock first_segment_block %llu is outside the device (%llu blocks)",
		     (unsigned long long)sb->first_segment_block,
		     (unsigned long long)sb->total_blocks);

	if (sb->segment_count == 0)
		BAIL(ISO_ERR_CORRUPT, "superblock describes a device with no segments");

	/* The segments must fit. Checked-overflow arithmetic, because both operands come from the
	 * structure being validated and their product is exactly the kind of value an attacker
	 * would choose to wrap. */
	uint64_t seg_blocks_total;
	if (__builtin_mul_overflow(sb->segment_count, sb->segment_blocks, &seg_blocks_total))
		BAIL(ISO_ERR_CORRUPT, "superblock segment geometry overflows");

	uint64_t last_block;
	if (__builtin_add_overflow(sb->first_segment_block, seg_blocks_total, &last_block) ||
	    last_block > sb->total_blocks)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock segments (%llu x %llu blocks from block %llu) do not fit in %llu blocks",
		     (unsigned long long)sb->segment_count,
		     (unsigned long long)sb->segment_blocks,
		     (unsigned long long)sb->first_segment_block,
		     (unsigned long long)sb->total_blocks);

	if (sb->ckpt_root_a_block == sb->ckpt_root_b_block ||
	    sb->ckpt_root_a_block >= sb->first_segment_block ||
	    sb->ckpt_root_b_block >= sb->first_segment_block ||
	    sb->ckpt_root_a_block == CS_SB_BLOCK || sb->ckpt_root_b_block == CS_SB_BLOCK)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock checkpoint roots (%llu, %llu) are not two distinct blocks in the "
		     "reserved area",
		     (unsigned long long)sb->ckpt_root_a_block,
		     (unsigned long long)sb->ckpt_root_b_block);

	if (sb->segment_blocks < 2 + CS_SEGCLOSE_RESERVE_BLOCKS)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock segment_blocks %llu leaves no room for a header, a record and a "
		     "segment-close record",
		     (unsigned long long)sb->segment_blocks);

	/* A chunk must fit in a segment's data area alongside the header block and the block kept
	 * back for the segment-close record, or a put could never succeed. */
	uint64_t seg_capacity =
		cs_payload_capacity(sb->segment_blocks - 1 - CS_SEGCLOSE_RESERVE_BLOCKS,
				    sb->block_size);
	if (sb->max_chunk_bytes == 0 || sb->max_chunk_bytes > seg_capacity)
		BAIL(ISO_ERR_CORRUPT,
		     "superblock max_chunk_bytes %u does not fit in a %llu-block segment (%llu bytes)",
		     sb->max_chunk_bytes, (unsigned long long)sb->segment_blocks,
		     (unsigned long long)seg_capacity);

	if (iso_uuid_is_nil(&sb->dev_uuid))
		BAIL(ISO_ERR_CORRUPT, "superblock has no device uuid");

	g->block_size = sb->block_size;
	g->total_blocks = sb->total_blocks;
	g->segment_blocks = sb->segment_blocks;
	g->first_segment_block = sb->first_segment_block;
	g->segment_count = sb->segment_count;
	g->max_chunk_bytes = sb->max_chunk_bytes;
	g->index64 = (sb->feature_incompat & CS_FEAT_INCOMPAT_INDEX64) != 0;
	g->dev_uuid = sb->dev_uuid;
	g->cluster_uuid = sb->cluster_uuid;
	return ISO_OK;
}

bool cs_geom_seg_of_block(const cs_geom *g, uint64_t blk, uint64_t *seg_no)
{
	if (blk < g->first_segment_block || blk >= g->total_blocks)
		return false;
	uint64_t seg = (blk - g->first_segment_block) / g->segment_blocks;
	if (seg >= g->segment_count)
		return false;
	if (seg_no)
		*seg_no = seg;
	return true;
}

iso_err cs_validate_seg_header(const cs_seg_header *h, const cs_geom *g, uint64_t seg_no)
{
	if (!cs_magic_eq(h->magic, CS_SEG_MAGIC, 8))
		return ISO_ERR_CORRUPT;
	if (iso_crc32c_hdr(h, sizeof *h) != h->crc32c)
		return ISO_ERR_CORRUPT;
	if (h->hdr_version != CS_FORMAT_VERSION)
		return ISO_ERR_UNSUPPORTED;
	if (h->seg_type >= CS_SEG_TYPE_MAX)
		return ISO_ERR_CORRUPT;

	/* A header that describes a different segment, or a different device, is a stale block --
	 * from this segment's previous life before GC, or from a disk imaged onto this one. It
	 * validates its own crc perfectly, which is exactly why identity has to be checked too. */
	if (h->seg_no != seg_no)
		return ISO_ERR_CORRUPT;
	if (!iso_uuid_eq(&h->dev_uuid, &g->dev_uuid))
		return ISO_ERR_CORRUPT;

	return ISO_OK;
}

iso_err cs_validate_rec_header(const cs_rec_header *h, const cs_geom *g, uint64_t seg_no,
			       uint64_t at_block, uint64_t expect_seg_seq)
{
	if (!cs_magic_eq(h->magic, CS_REC_MAGIC, 4))
		return ISO_ERR_NOTFOUND; /* not a record: the ordinary end-of-log case */
	if (iso_crc32c_hdr(h, sizeof *h) != h->crc32c)
		return ISO_ERR_CORRUPT;
	if (h->hdr_version != CS_FORMAT_VERSION)
		return ISO_ERR_UNSUPPORTED;
	if (h->rec_type >= CS_REC_TYPE_MAX)
		return ISO_ERR_CORRUPT;

	if (!cs_geom_seg_ok(g, seg_no))
		return ISO_ERR_CORRUPT;

	/* Records left over from an earlier incarnation of a recycled segment validate their own
	 * crc; the sequence number is what distinguishes them from live data. */
	if (expect_seg_seq && h->seg_seq != expect_seg_seq)
		return ISO_ERR_NOTFOUND;

	/* The property everything downstream depends on: header and payload together lie inside
	 * this segment. After this, payload_len may be used to size a read or an allocation.
	 *
	 * The bound comes from the geometry, never from another field of this header. */
	uint64_t seg_first = cs_geom_seg_first_block(g, seg_no);
	uint64_t seg_end = seg_first + g->segment_blocks;
	if (at_block < seg_first + 1 || at_block >= seg_end)
		return ISO_ERR_CORRUPT;

	/* A chunk is bounded by the device's largest, and every other type by its own shape below
	 * -- except a padding record, which spans the blocks a record would have straddled a run of
	 * retired extents with plus the run itself, and so can be longer than any chunk (#224): the
	 * segment bounds it, as it bounds every record, and nothing reads its payload. */
	if (h->rec_type != CS_REC_NOP && h->payload_len > g->max_chunk_bytes)
		return ISO_ERR_CORRUPT;

	uint64_t need = cs_rec_blocks(h->payload_len, g->block_size);
	uint64_t end;
	if (__builtin_add_overflow(at_block, need, &end) || end > seg_end)
		return ISO_ERR_CORRUPT;

	/* Per-type payload shape. A decoder must never trust a count, so the count is derived from
	 * the length rather than read from the payload. */
	switch ((cs_rec_type)h->rec_type) {
	case CS_REC_CHUNK:
		if (h->payload_len == 0)
			return ISO_ERR_CORRUPT;
		if (!iso_compress_valid(h->codec))
			return ISO_ERR_CORRUPT;
		if (cs_chunk_id_is_zero(&h->id))
			return ISO_ERR_CORRUPT;
		/* An uncompressed length below the stored length would mean the payload expanded,
		 * which the compressor never does (it stores raw instead). */
		if (h->codec != ISO_COMPRESS_NONE && h->uncompressed_len < h->payload_len)
			return ISO_ERR_CORRUPT;
		if (h->codec == ISO_COMPRESS_NONE && h->uncompressed_len != h->payload_len)
			return ISO_ERR_CORRUPT;
		break;

	case CS_REC_TOMB:
		if (cs_tomb_id_count(h->payload_len) == 0)
			return ISO_ERR_CORRUPT;
		break;

	case CS_REC_SEGCLOSE:
		if (h->payload_len != sizeof(cs_segclose_payload))
			return ISO_ERR_CORRUPT;
		break;

	case CS_REC_SEGFREE:
		if (h->payload_len != sizeof(cs_segfree_payload))
			return ISO_ERR_CORRUPT;
		break;

	case CS_REC_NOP:
		break;

	case CS_REC_TYPE_MAX:
		return ISO_ERR_CORRUPT;
	}

	return ISO_OK;
}

iso_err cs_validate_ckpt_root(const cs_ckpt_root *r, const cs_geom *g)
{
	if (!cs_magic_eq(r->magic, CS_CKPT_MAGIC, 8))
		return ISO_ERR_NOTFOUND; /* never written, or a fresh device */
	if (iso_crc32c_hdr(r, sizeof *r) != r->crc32c)
		return ISO_ERR_CORRUPT;
	if (r->hdr_version != CS_FORMAT_VERSION)
		return ISO_ERR_UNSUPPORTED;
	if (r->block_size != g->block_size)
		return ISO_ERR_CORRUPT;
	if (!iso_uuid_eq(&r->dev_uuid, &g->dev_uuid))
		return ISO_ERR_CORRUPT;

	if (!cs_geom_seg_ok(g, r->head_seg_no))
		return ISO_ERR_CORRUPT;
	if (!cs_geom_block_ok(g, r->head_next_block))
		return ISO_ERR_CORRUPT;
	if (r->n_segments > g->segment_count)
		return ISO_ERR_CORRUPT;

	/* The payload the root points at must lie inside the segment area, and its extent must not
	 * wrap. A root is followed by code that reads ckpt_blocks blocks from ckpt_first_block. */
	if (r->ckpt_blocks) {
		if (!cs_geom_block_ok(g, r->ckpt_first_block))
			return ISO_ERR_CORRUPT;
		if (r->ckpt_first_block < g->first_segment_block)
			return ISO_ERR_CORRUPT;
		uint64_t seg_blocks = g->segment_blocks - 1;
		uint64_t list_blocks = cs_ckpt_list_blocks(r->ckpt_seg_count, g->block_size);
		/* Read as one run, every payload ends inside the device -- one of several segments
		 * too, written lowest segment first, which is how a build from before reads it
		 * (review of 28h-a). */
		uint64_t end;
		if (__builtin_add_overflow(r->ckpt_first_block, r->ckpt_blocks, &end) ||
		    end > g->total_blocks)
			return ISO_ERR_CORRUPT;
		if (r->ckpt_seg_count > 1) {
			/* A run in each of its segments (P1-01): the first just past a segment's
			 * header, every one full but the last, and the list at its head inside the
			 * first. The list's entries are the loader's to check, before it reads on
			 * their word. */
			if (r->ckpt_seg_count > g->segment_count ||
			    (r->ckpt_first_block - g->first_segment_block) % g->segment_blocks != 1 ||
			    r->ckpt_blocks > (uint64_t)r->ckpt_seg_count * seg_blocks ||
			    r->ckpt_blocks <= (uint64_t)(r->ckpt_seg_count - 1) * seg_blocks ||
			    list_blocks > seg_blocks)
				return ISO_ERR_CORRUPT;
		}

		/* The index it promises has to fit in the blocks it points at, or a loader would
		 * read past them. */
		uint64_t payload_bytes = r->ckpt_blocks * (uint64_t)g->block_size;
		uint64_t list_bytes = list_blocks * (uint64_t)g->block_size;
		uint64_t need;
		if (__builtin_mul_overflow(r->n_index_entries, cs_geom_index_entry_bytes(g), &need))
			return ISO_ERR_CORRUPT;
		uint64_t segtab_bytes;
		if (__builtin_mul_overflow(r->n_segments, (uint64_t)sizeof(cs_segtab_entry),
					   &segtab_bytes) ||
		    __builtin_add_overflow(need, segtab_bytes, &need))
			return ISO_ERR_CORRUPT;

		/* The quarantine list sits after the index and is bounded three times: by the payload
		 * it has to fit in, by the most a device keeps, and by there being no more retired
		 * extents than the device has blocks. Not by its segments (P3-15): that bound dates
		 * from when a retired region was a whole segment, and an extent can be one block, so
		 * a device of fewer segments than CS_MAX_QUARANTINE that retired more extents than it
		 * has segments had both roots rejected, and opened by scanning every segment. */
		if (r->n_quarantine > CS_MAX_QUARANTINE || r->n_quarantine > g->total_blocks)
			return ISO_ERR_CORRUPT;
		uint64_t quarantine_bytes;
		if (__builtin_mul_overflow(r->n_quarantine, (uint64_t)sizeof(cs_quarantine_entry),
					   &quarantine_bytes) ||
		    __builtin_add_overflow(need, quarantine_bytes, &need))
			return ISO_ERR_CORRUPT;

		if (__builtin_add_overflow(need, list_bytes, &need) || need > payload_bytes)
			return ISO_ERR_CORRUPT;
	} else if (r->n_index_entries || r->n_segments || r->n_quarantine || r->ckpt_seg_count) {
		/* No payload, so nothing in it: the format's root. A writer never writes none. */
		return ISO_ERR_CORRUPT;
	}

	if (r->scrub_seg_no && !cs_geom_seg_ok(g, r->scrub_seg_no))
		return ISO_ERR_CORRUPT;

	/* The bridges (plan 3b-4-z6a): replay jumps on their word, so each names a block inside the
	 * segment it ends in and a different segment to go on at. Whether the walk really ends there,
	 * and whether the successor's header carries the incarnation promised, replay checks.
	 *
	 * The successor's incarnation was drawn after the walked one's and before the root was
	 * written, whose count is past it (cs_ckpt_write_epoch), so it lies strictly between the two.
	 * That order is what ends replay's following: each bridge taken leads to a later incarnation,
	 * so no list can lead the walk round in a cycle, and the count replay raises past a followed
	 * bridge is already the root's (review of z16, R5). */
	if (r->n_bridge > CS_BRIDGE_MAX)
		return ISO_ERR_CORRUPT;
	for (uint32_t i = 0; i < r->n_bridge; i++) {
		uint64_t seg_of_end;
		if (!cs_geom_seg_ok(g, r->bridge[i].seg_no) ||
		    !cs_geom_seg_ok(g, r->bridge[i].next_seg_no) ||
		    r->bridge[i].next_seg_no == r->bridge[i].seg_no ||
		    !cs_geom_seg_of_block(g, r->bridge[i].end_block, &seg_of_end) ||
		    seg_of_end != r->bridge[i].seg_no ||
		    r->bridge[i].next_seg_seq <= r->bridge[i].seg_seq ||
		    r->next_seg_seq <= r->bridge[i].next_seg_seq)
			return ISO_ERR_CORRUPT;
	}

	return ISO_OK;
}

iso_err cs_validate_index_entry(const cs_index_item *e, const cs_geom *g)
{
	if (e->id_hi == 0 && e->id_lo == 0)
		return ISO_ERR_CORRUPT; /* the empty-slot marker is not a storable id */
	if (!cs_geom_block_ok(g, e->blk))
		return ISO_ERR_CORRUPT;
	if (e->blk < g->first_segment_block)
		return ISO_ERR_CORRUPT;
	if (e->len == 0 || e->len > g->max_chunk_bytes)
		return ISO_ERR_CORRUPT;

	/* The record it names must fit in its own segment; a checkpoint is as untrusted as the log
	 * it summarises, and an out-of-range entry would be followed by a later read. */
	uint64_t seg_no;
	if (!cs_geom_seg_of_block(g, e->blk, &seg_no))
		return ISO_ERR_CORRUPT;
	uint64_t need = cs_rec_blocks(e->len, g->block_size);
	uint64_t end;
	if (__builtin_add_overflow(e->blk, need, &end) ||
	    end > cs_geom_seg_end_block(g, seg_no))
		return ISO_ERR_CORRUPT;

	return ISO_OK;
}

iso_err cs_validate_segtab_entry(const cs_segtab_entry *e, const cs_geom *g, uint64_t seg_no)
{
	if (!cs_geom_seg_ok(g, seg_no))
		return ISO_ERR_CORRUPT;
	if (e->seg_type >= CS_SEG_TYPE_MAX)
		return ISO_ERR_CORRUPT;
	if (e->used_blocks > g->segment_blocks)
		return ISO_ERR_CORRUPT;

	uint64_t capacity = cs_payload_capacity(g->segment_blocks - 1, g->block_size);
	if (e->live_bytes > capacity)
		return ISO_ERR_CORRUPT;

	return ISO_OK;
}

uint32_t cs_tomb_id_count(uint32_t payload_len)
{
	if (payload_len == 0 || payload_len % CS_CHUNK_ID_LEN != 0)
		return 0;
	return payload_len / CS_CHUNK_ID_LEN;
}
