/* SPDX-License-Identifier: AGPL-3.0-only */
/* On-disk format for the chunkstore (plan section 3).
 *
 * A device is an append-only log of fixed 256 MiB segments. There is no allocator bitmap: the log
 * doubles as the index journal, so writes are purely sequential, freeing is per whole segment, and
 * the only in-memory structure proportional to the device is the segment table -- 256 KiB per 4 TB.
 *
 *     block 0        superblock (a backup copy lives in the last block)
 *     blocks 1, 2    checkpoint roots A and B, written alternately
 *     blocks 3, 4    the collector's intent lists A and B, written alternately
 *     blocks 5..255  reserved
 *     block 256+     segments, each a header block followed by records
 *
 * Every structure here is a fixed little-endian layout with a trailing crc32c, and every one is
 * checked by a static assertion so a field can never be added without the size changing
 * deliberately. Nothing in this file may be reordered or resized once a device exists in the
 * field: `format_version` and the feature bits are how a change is made instead.
 *
 * The device is self-describing on purpose. Every record carries the chunk id, the payload
 * digest, the segment sequence it belongs to and its position in the write order, so a scan of
 * any segment reconstructs what it holds without reference to any other structure. That is what
 * makes `cs_tool rebuild` possible after both checkpoint roots are lost.
 */
#ifndef ISO_CHUNKSTORE_CS_FORMAT_H
#define ISO_CHUNKSTORE_CS_FORMAT_H

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "common/crc32c.h"
#include "common/util.h"
#include "common/uuid.h"

/* ------------------------------------------------------------------ constants */

#define CS_SB_MAGIC "ISOCHNK1"
#define CS_SEG_MAGIC "ISOSEG01"
#define CS_REC_MAGIC "CHNK"
#define CS_CKPT_MAGIC "ISOCKPT1"
#define CS_GC_INTENT_MAGIC "ISOGCIN1"

#define CS_FORMAT_VERSION 1

/* The block is the unit every offset and length in the format is expressed in, and it is chosen
 * per device at format time rather than being a constant.
 *
 * 4 KiB is today's near-universal physical sector and the default. The upper bound is 128 KiB
 * because native large-sector SSDs are appearing and a device whose physical sector exceeds our
 * block would turn every write into a read-modify-write inside the drive -- the write
 * amplification we build an append-only log specifically to avoid. `isod device init` reads the
 * device's own reported sector size and picks the block from it, so an operator never has to
 * (section 0a).
 *
 * A larger block also buys addressing room: `blk` is a u32 in block units, which reaches 16 TiB at
 * 4 KiB and 512 TiB at 128 KiB (CS_MAX_TOTAL_BLOCKS below, which the format enforces, #422). */
#define CS_MIN_BLOCK_SIZE 4096u
#define CS_MAX_BLOCK_SIZE 131072u
#define CS_DEFAULT_BLOCK_SIZE 4096u

/* Segments are large so the segment table stays tiny and discard is worth issuing: 256 MiB is
 * 65536 blocks at 4 KiB, and a 4 TB device holds 16384 of them. */
#define CS_DEFAULT_SEGMENT_BYTES (256ULL * 1024 * 1024)

#define CS_SB_BLOCK 0
#define CS_CKPT_ROOT_A_BLOCK 1
#define CS_CKPT_ROOT_B_BLOCK 2
#define CS_GC_INTENT_A_BLOCK 3
#define CS_GC_INTENT_B_BLOCK 4

/* The reserved area at the front of the device is sized in *bytes*, not blocks. Fixing it at 256
 * blocks would make it 1 MiB at a 4 KiB block but 32 MiB at 128 KiB, which is a real amount of
 * space to lose on a small device for no reason. One mebibyte, or eight blocks, whichever is
 * larger. The chosen value is recorded in the superblock, so this constant only affects devices
 * formatted from now on. */
#define CS_RESERVED_BYTES (1024ULL * 1024)
#define CS_MIN_RESERVED_BLOCKS 8ULL

static inline uint64_t cs_first_segment_block(uint32_t block_size)
{
	uint64_t by_bytes = CS_RESERVED_BYTES / block_size;
	return by_bytes > CS_MIN_RESERVED_BLOCKS ? by_bytes : CS_MIN_RESERVED_BLOCKS;
}

/* True when a block size is one this build can use: a power of two in range. Anything else in a
 * superblock is a corrupt or hostile field, not a device to open. */
static inline bool cs_block_size_ok(uint32_t bs)
{
	return bs >= CS_MIN_BLOCK_SIZE && bs <= CS_MAX_BLOCK_SIZE && (bs & (bs - 1)) == 0;
}

/*
 * The most blocks a device may have (#422). A record's block number is 32 bits wide in the index
 * (cs_index_slot.blk), in a checkpoint's index entries and in the trash, so a device whose blocks
 * do not all fit loses every chunk past the line: it is indexed modulo 2^32 and reads as another
 * record's. UINT32_MAX rather than 2^32 so that an exclusive end held in 32 bits never wraps
 * either; it costs one block. 16 TiB less 4 KiB at a 4 KiB block, 32 TiB at 8 KiB, 512 TiB at
 * 128 KiB.
 */
#define CS_MAX_TOTAL_BLOCKS ((uint64_t)UINT32_MAX)

/*
 * The most blocks a device with CS_FEAT_INCOMPAT_INDEX64 may have (plan #422-b): 2^40 less one,
 * 4 PiB at a 4 KiB block. Its checkpoint holds a block in 64 bits, so this is the in-memory
 * index's reach (CS_INDEX_WIDE_BLOCKS), not the format's; a later build may lift it without a
 * format change. A superblock with the feature and more blocks than this is refused.
 */
#define CS_MAX_TOTAL_BLOCKS_INDEX64 (((uint64_t)1 << 40) - 1)

/*
 * cs_blk32
 *		Narrow a block number to 32 bits, or say it does not fit.
 *
 * The bound of a narrow index (#422), as cs_index_reaches states it for a table; false, `*out`
 * untouched, for a block past CS_MAX_TOTAL_BLOCKS. The index itself now takes a u64 and refuses
 * what it cannot hold (plan #422-b), so this is for code that holds a narrow device's block in 32
 * bits of its own.
 */
static inline bool cs_blk32(uint64_t blk, uint32_t *out)
{
	if (blk > CS_MAX_TOTAL_BLOCKS)
		return false;
	*out = (uint32_t)blk;
	return true;
}

/*
 * cs_block_size_reaching
 *		The smallest block size, at least `at_least`, at which `device_bytes` is no more than
 *		CS_MAX_TOTAL_BLOCKS blocks.
 *
 * What the format's refusal names as the block that fits (#422). `at_least` must be a valid block
 * size. Returns 0 when even CS_MAX_BLOCK_SIZE does not reach: a device past 512 TiB.
 */
static inline uint32_t cs_block_size_reaching(uint64_t device_bytes, uint32_t at_least)
{
	for (uint64_t bs = at_least; bs <= CS_MAX_BLOCK_SIZE; bs *= 2) {
		if (device_bytes / bs <= CS_MAX_TOTAL_BLOCKS)
			return (uint32_t)bs;
	}
	return 0;
}

/* A chunk id is opaque to the store: 16 bytes the metadata service assigns (plan section 1,
 * `{version_id, seg, shard, reserved}`). The store only ever compares and hashes it. */
#define CS_CHUNK_ID_LEN 16

/* Header sizes are fixed at 128 bytes so a record header never straddles a block and the payload
 * always starts at a known offset. */
#define CS_SEG_HDR_SIZE 128
#define CS_REC_HDR_SIZE 128

/* A device may not be smaller than this or it cannot hold the reserved area plus a few segments
 * worth having. */
#define CS_MIN_SEGMENTS 4

/* The most blocks a segment may have (17i-6b-v): the segment table counts the blocks a segment has
 * used in 32 bits, in memory and in a checkpoint's entries (`cs_segtab_entry`), and the full scan's
 * reach past the highest segment header's sequence (CS_SCAN_WSEQ_REACH) holds a segment's records
 * and more. 16 TiB at a 4 KiB block, past any zone and any segment a device is formatted with;
 * refused at format and at open rather than counted wrong. */
#define CS_MAX_SEGMENT_BLOCKS 0xFFFFFFFFULL

/* Blocks kept back at the end of every segment for its SEGCLOSE record, which names the segment
 * the log continues in. A SEGCLOSE is a 128-byte header plus a 64-byte payload, so one block is
 * always enough. Reserving it is what stops a segment that fills exactly from breaking the chain
 * replay follows. */
#define CS_SEGCLOSE_RESERVE_BLOCKS 1ULL

typedef struct {
	uint8_t b[CS_CHUNK_ID_LEN];
} cs_chunk_id;

/* ------------------------------------------------------------------ the retirement grid
 *
 * What a weak region costs (plan section 3). A drive reallocates a *sector*; defects cluster, so
 * retiring exactly one is optimistic, and retiring the 256 MiB segment around it is absurd -- a
 * 14 TB disk with eight scattered weak sectors would lose 2 GiB to protect 32 KiB.
 *
 * 128 KiB is 32 blocks at the default block size: wide enough to cover a small defect cluster with
 * margin, and 0.0000009 % of a 14 TB disk, so a disk that collects a few dozen a year loses
 * nothing that matters. A device records its own choice in every segment header, because the size
 * is configurable and an extent written under one setting has to keep meaning the same thing.
 */
#define CS_DEFAULT_EXTENT_BYTES (128ULL * 1024)

/* True when an extent size is usable: a power-of-two multiple of the block size that still leaves
 * a 256 MiB segment inside the sixteen bits a segment header counts extents in. */
static inline bool cs_extent_bytes_ok(uint64_t bytes, uint32_t block_size, uint64_t segment_blocks)
{
	if (!block_size || bytes < block_size || (bytes & (bytes - 1)) != 0)
		return false;
	uint64_t blocks = bytes / block_size;
	if (blocks < 1 || blocks > 65535)
		return false;
	/* The header indexes extents in sixteen bits, so a segment may hold 65536 of them --
	 * indices 0 through 65535. One block per extent on a 256 MiB segment at a 4 KiB block is
	 * exactly that, which is the finest grid this format can express: a single sector. */
	return segment_blocks / blocks <= 65536;
}

/* ------------------------------------------------------------------ record types */

typedef enum {
	CS_REC_NOP = 0,      /* padding to a segment boundary; skipped on replay */
	CS_REC_CHUNK = 1,    /* a chunk payload follows the header */
	CS_REC_TOMB = 2,     /* payload is a batch of chunk ids being deleted */
	CS_REC_SEGCLOSE = 3, /* this segment is full; names the segment that follows */
	CS_REC_SEGFREE = 4,  /* a segment was reclaimed by GC */
	CS_REC_TYPE_MAX = 5,
} cs_rec_type;

typedef enum {
	CS_SEG_FREE = 0,  /* erased and available */
	CS_SEG_DATA = 1,  /* holds chunk records */
	CS_SEG_CKPT = 2,  /* holds checkpoint payload */
	CS_SEG_TYPE_MAX = 3,
} cs_seg_type;

/* Record header flags. */
#define CS_REC_FLAG_NONE 0u
/* A chunk record whose padding holds a sub-block table (cs_subtab_hdr, plan 2055 mf13). Only a
 * hint: the table proves itself against `hash` or is not used, and a build before mf13 ignores
 * both the flag and the padding. */
#define CS_REC_FLAG_SUBTAB 0x1u

/* Chunk ids in one TOMB record: as many as fit in a single block after the 128-byte header --
 * 248 at a 4 KiB block, 8184 at 128 KiB. A batch larger than this is split across records. */
static inline uint32_t cs_tomb_capacity(uint32_t block_size)
{
	return (uint32_t)((block_size - CS_REC_HDR_SIZE) / CS_CHUNK_ID_LEN);
}

/* The smallest capacity any supported block size gives, so callers can size a stack buffer. */
#define CS_TOMB_MIN_CAPACITY 248u

/* ------------------------------------------------------------------ superblock
 *
 * Written once at format and never again, so it can be trusted without a generation number. The
 * backup in the last block exists for the case where block 0 is unreadable.
 */
typedef struct ISO_PACKED {
	uint8_t magic[8];            /* CS_SB_MAGIC */
	uint32_t format_version;
	uint32_t block_size;

	iso_uuid dev_uuid;           /* identity that survives the device moving between nodes */
	iso_uuid cluster_uuid;       /* refuse to open a device belonging to another cluster */
	iso_uuid node_uuid;          /* the node that formatted it; advisory only */

	uint64_t created_ns;         /* wall clock, for humans */
	uint64_t device_size;        /* bytes, as seen at format time */
	uint64_t total_blocks;

	/* Feature bits. `incompat` refuses to open, `ro_compat` opens read-only, `compat` is
	 * ignored by an older reader -- as the format intends; a build before 17i-6b-iii honours
	 * `incompat` alone and reads `ro_compat` not at all, so a bit that must keep an older build
	 * off a device is an `incompat` one. CS_FEAT_COMPAT_PREALLOCATED and
	 * CS_FEAT_INCOMPAT_EPOCH so far. */
	uint64_t feature_compat;
	uint64_t feature_incompat;
	uint64_t feature_ro_compat;

	uint64_t segment_blocks;     /* blocks per segment, including the header block */
	uint64_t first_segment_block;
	uint64_t segment_count;

	uint64_t ckpt_root_a_block;
	uint64_t ckpt_root_b_block;

	uint32_t max_chunk_bytes;    /* refuse a put larger than this */
	uint32_t reserved0;

	/* Where the backup superblock is. Normally the last block of the device, as far from
	 * block 0 as it can get; on a host-managed device that block is in a sequential zone and
	 * cannot be rewritten, so it goes at the end of the conventional area instead. Recorded
	 * rather than derived, so a reader never has to work out which rule applied. */
	uint64_t sb_backup_block;

	/* The zoned model the device reported when it was formatted (cs_zoned_model). The open
	 * asks the drive again and refuses a store when one of the two is host-managed and the
	 * other is not (plan 3b-4-z4): that is a device swapped behind the same path, or a
	 * layer in front of the drive that hides its zones. Host-aware against conventional
	 * opens: both are formatted alike, and since Linux 6.9 a host-aware drive reads as
	 * conventional, so a store made on an older kernel must open after an upgrade. */
	uint8_t zoned_model;
	uint8_t reserved2[7];

	uint8_t label[64];           /* operator-visible name, NUL padded */

	uint8_t reserved1[268];
	uint32_t crc32c;             /* covers every byte before it */
} cs_superblock;

/* The device is a file that was allocated whole when it was formatted (`isod device init
 * --preallocate`, #206), so it never punches a hole: a collected segment and a refused write keep
 * their blocks, and a filesystem that overwrites in place has no write of this device to refuse.
 * Compatible, because an older reader that ignores it only gives the blocks back as it collects --
 * the sparse file it always assumed. */
#define CS_FEAT_COMPAT_PREALLOCATED 0x1ULL

/* Records, segment headers and checkpoint roots carry the epoch of the open that wrote them
 * (17i-6b-iii, #223), and a walk takes a record only at or above the epoch it has reached. Set at
 * format, or later by `cs_tool upgrade` -- never by an open, since it is the step after which an
 * older build cannot open the device. Incompatible, because an older build would write records and
 * roots with no epoch: a root of its own resets the count, and a later open of this build would
 * then take epochs below records already on the device, which a full scan reads as stale. A device
 * without it is opened, walked and written exactly as before it existed: every epoch 0. */
#define CS_FEAT_INCOMPAT_EPOCH 0x1ULL

/* A checkpoint root on this device may carry a bridge (`cs_ckpt_root.bridge`, plan 3b-4-z6a):
 * replay must follow it from the zone a power cut left torn into the fresh head the open took
 * instead. An older build's root check does not refuse a root it cannot read -- it falls back to
 * the other slot and then writes a root of its own over the bridge's -- so the bridge is guarded
 * here, where an unknown bit does refuse the open. Transient, unlike EPOCH: an open sets it before
 * it writes the first bridged root (backup superblock, flush, block 0, flush) and clears it
 * (block 0 first) once neither root slot holds a bridge, so it blocks a downgrade only while a
 * bridge exists. */
#define CS_FEAT_INCOMPAT_BRIDGE 0x8ULL

/*
 * A zone is held (plan 3b-4-z5): a checkpoint's segment table calls a FREE segment's zone one that
 * may hold records, and an older build, which ignores that, would reset it. Transient, as the
 * bridge's bit is and for the same reason: set (backup superblock, flush, block 0, flush) before
 * the first root that holds a zone, cleared (block 0 first) once neither root slot holds one, so a
 * downgrade is refused only while a zone is held. `cs_tool rebuild` releases them. USER 2026-10-31
 * chose this over a format version bump.
 */
#define CS_FEAT_INCOMPAT_HELD 0x10ULL

/* A record's block number is 64 bits wide in the checkpoint (plan #422-b): its index entries are
 * cs_index_entry64 and its trash entries cs_trash_entry64, and the device may have up to
 * CS_MAX_TOTAL_BLOCKS_INDEX64 blocks. Set only at format, and only by a build the cluster has
 * told every node reads it (the M15-1 fence); never added to an existing device, whose checkpoint
 * and records are laid out for 32 bits. Incompatible, because an older build would read the wider
 * entries as 24-byte ones. Permanent, unlike BRIDGE and HELD. */
#define CS_FEAT_INCOMPAT_INDEX64 0x4ULL

/* Every `incompat` bit this build understands; any other refuses the open. */
#define CS_FEAT_INCOMPAT_KNOWN                                                     \
	(CS_FEAT_INCOMPAT_EPOCH | CS_FEAT_INCOMPAT_INDEX64 | CS_FEAT_INCOMPAT_BRIDGE | \
	 CS_FEAT_INCOMPAT_HELD)

/*
 * The `incompat` bit another branch has taken and this tree does not define yet: 0x2 is
 * CS_FEAT_INCOMPAT_SHARD_DESC (plan 28-mf4, mf12). Two features sharing a bit would each open a
 * device the other wrote as one it understands, so the bridge is 0x8 (review of z6a, round 2, G3;
 * #1274, when INDEX64 took the 0x4 G3 had moved it to).
 *
 * NOTE: whoever lands that feature moves its bit from here to its own define and into KNOWN; the
 * assert below then holds only if the two did not collide. Whoever adds a bit adds it to every
 * assert here.
 */
#define CS_FEAT_INCOMPAT_TAKEN_ELSEWHERE 0x2ULL
ISO_STATIC_ASSERT((CS_FEAT_INCOMPAT_EPOCH + CS_FEAT_INCOMPAT_INDEX64 + CS_FEAT_INCOMPAT_BRIDGE +
		   CS_FEAT_INCOMPAT_HELD) == (CS_FEAT_INCOMPAT_EPOCH | CS_FEAT_INCOMPAT_INDEX64 |
					      CS_FEAT_INCOMPAT_BRIDGE | CS_FEAT_INCOMPAT_HELD),
		  "every incompat bit is its own");
ISO_STATIC_ASSERT((CS_FEAT_INCOMPAT_KNOWN & CS_FEAT_INCOMPAT_TAKEN_ELSEWHERE) == 0,
		  "an incompat bit another branch has taken is not reused");
ISO_STATIC_ASSERT(CS_FEAT_INCOMPAT_KNOWN == (CS_FEAT_INCOMPAT_EPOCH | CS_FEAT_INCOMPAT_INDEX64 |
					    CS_FEAT_INCOMPAT_BRIDGE | CS_FEAT_INCOMPAT_HELD),
		  "KNOWN is the union of the incompat bits");

ISO_STATIC_ASSERT(sizeof(cs_superblock) == 512, "superblock must be exactly 512 bytes");
ISO_STATIC_ASSERT(offsetof(cs_superblock, crc32c) == 508, "superblock crc must be last");

/* ------------------------------------------------------------------ segment header
 *
 * One per segment, in its first block. `seg_seq` is bumped every time a segment is opened, so a
 * segment reused after GC is distinguishable from its previous life -- which is what stops a
 * replay from accepting stale records that happen to still be on the platter.
 *
 * The same holds across formats (#700). A record carries no device uuid, and a format
 * empties only each segment's header block and the block after it, so an earlier format's records
 * lie past those, every one of them valid. A format therefore starts the log at an incarnation
 * drawn at random from [CS_FIRST_SEG_SEQ_FLOOR, CS_FIRST_SEG_SEQ_FLOOR + CS_FIRST_SEG_SEQ_SPAN):
 * no record of an earlier format carries this log's incarnations, except with a chance of about
 * (segments either log ever opened) / 2^59, and a record is taken only under its segment's
 * incarnation (cs_validate_rec_header). The floor is above every incarnation a format before
 * this one could reach -- they all started at 1 -- and the span leaves 2^63 opens of headroom.
 * Nothing else reads the value: it is a number like any other to every build, so a device
 * formatted this way opens on the builds before it.
 *
 * A device formatted by a build before this one began its log at incarnation 1 over whatever an
 * earlier format left on it; its first writable open by this build moves its head to a fresh
 * segment at a drawn incarnation and counts on from there (#701,
 * cs_leave_legacy_incarnations in cs_dev.c). XXX: what lay past its log's end before that open
 * nothing can tell from its own records.
 */
#define CS_FIRST_SEG_SEQ_FLOOR (UINT64_C(1) << 32)
#define CS_FIRST_SEG_SEQ_SPAN (UINT64_C(1) << 60)
/* Holes a segment header can name before the segment is retired whole. Fourteen weak extents in
 * one 256 MiB segment is not a disk with a few bad sectors, so the fallback is also the signal. */
#define CS_SEG_MAX_HOLES 14

/* One run of retired extents inside a segment, counted in extents from the segment's start so a
 * 256 MiB segment fits in sixteen bits whatever the block size. */
typedef struct ISO_PACKED {
	uint16_t first; /* extent index within the segment */
	uint16_t count;
} cs_seg_hole;

ISO_STATIC_ASSERT(sizeof(cs_seg_hole) == 4, "a segment hole must be 4 bytes");

typedef struct ISO_PACKED {
	uint8_t magic[8];       /* CS_SEG_MAGIC */
	uint16_t hdr_version;
	uint8_t seg_type;       /* cs_seg_type */
	uint8_t reserved0;
	/* The epoch of the open that opened this incarnation (17i-6b-iii), 0 on a device without
	 * CS_FEAT_INCOMPAT_EPOCH. The full scan starts each segment's floor here: an incarnation an
	 * earlier crash had taken -- its SEGCLOSE lost, so the next open never knew -- can be taken
	 * again for the same segment, and the earlier open's records then lie behind a later
	 * header. */
	uint32_t epoch;

	uint64_t seg_no;
	uint64_t seg_seq;       /* monotonic per device, assigned on every (re)open */
	uint64_t first_wseq;    /* wseq of the first record this segment will hold */
	uint64_t opened_ns;

	iso_uuid dev_uuid;      /* a segment cannot be mistaken for one from another device */

	/* The retired extents inside this segment, stamped when it was opened (plan section 3).
	 *
	 * They live here, and not only in the checkpoint, because this format's promise is that a
	 * scan of any segment reconstructs what it holds without reference to any other structure.
	 * Both walks that read records -- the chain replay follows and the full rebuild scan --
	 * already read this header, so both step over the same holes, and a rebuild after both
	 * checkpoint roots are lost re-learns the quarantine from the platter.
	 *
	 * `extent_blocks` is recorded rather than derived: the size is configurable, and an entry
	 * written under one setting has to keep meaning the same thing under another. */
	uint16_t extent_blocks;
	uint8_t n_holes;
	uint8_t reserved3;
	cs_seg_hole holes[CS_SEG_MAX_HOLES];

	uint32_t crc32c;
} cs_seg_header;

ISO_STATIC_ASSERT(sizeof(cs_seg_header) == CS_SEG_HDR_SIZE, "segment header must be 128 bytes");
ISO_STATIC_ASSERT(offsetof(cs_seg_header, crc32c) == CS_SEG_HDR_SIZE - 4,
		  "segment header crc must be last");
ISO_STATIC_ASSERT(offsetof(cs_seg_header, epoch) == 12, "a segment header's epoch is at 12");

/* ------------------------------------------------------------------ record header
 *
 * Sits at a block boundary; the payload follows immediately at +128 and is zero-padded to the
 * next block. `wseq` is strictly monotonic per device and is what a replay follows: a gap in the
 * sequence ends the valid prefix, whatever is written after it.
 */
typedef struct ISO_PACKED {
	uint8_t magic[4];        /* CS_REC_MAGIC */
	uint16_t hdr_version;
	uint8_t rec_type;        /* cs_rec_type */
	uint8_t flags;

	uint8_t codec;           /* iso_compress_codec the payload was stored with */
	int8_t codec_level;      /* signed: zstd accepts negative levels */
	uint16_t reserved0;

	uint32_t payload_len;    /* bytes of payload, before block padding */
	uint32_t uncompressed_len;
	/* The epoch of the writable open that wrote this record (17i-6b-iii, #223): one more every
	 * open, made durable before the open's first write, so a record written before the head last
	 * moved back -- a crash lost one record and landed the next, and the next open writes over
	 * the lost one's place with the same sequence -- carries a lower epoch than the records
	 * written after it, wherever it lines up with them. 0 on a device without
	 * CS_FEAT_INCOMPAT_EPOCH. */
	uint32_t epoch;

	uint64_t wseq;           /* strictly monotonic per device */
	uint64_t seg_seq;        /* the segment incarnation this belongs to */

	cs_chunk_id id;

	uint8_t hash[32];        /* blake3 of the payload as stored */

	uint64_t written_ns;     /* wall clock; the orphan grace period in GC reads this */

	uint8_t reserved2[28];
	uint32_t crc32c;
} cs_rec_header;

ISO_STATIC_ASSERT(sizeof(cs_rec_header) == CS_REC_HDR_SIZE, "record header must be 128 bytes");
ISO_STATIC_ASSERT(offsetof(cs_rec_header, crc32c) == CS_REC_HDR_SIZE - 4,
		  "record header crc must be last");
ISO_STATIC_ASSERT(offsetof(cs_rec_header, epoch) == 20, "a record header's epoch is at 20");

/* ------------------------------------------------------------------ sub-block table
 *
 * Written right after a chunk record's payload, inside the zeroes that pad it to its last block
 * (plan 2055 mf13), and followed by `count` BLAKE3 chaining values of 32 bytes: those of the
 * payload's sub-blocks of `1 << shift` bytes, each hashed at its own offset, which reduce to the
 * record's `hash` (src/crypto/hashtree.c). The record's extent is unchanged by it -- still
 * `cs_rec_blocks(payload_len)` -- so no walker needs to know it exists.
 *
 * `crc32c` covers the header before it and then the CVs: it tells a table from zeroes or an old
 * build's leftover cheaply, so that an absent table is never taken for damage. It is not what
 * vouches for the CVs -- the reduction to `hash` is. A reader checks every field against the
 * record's own `payload_len` and padding before it uses any (cs_subtab_parse).
 */
#define CS_SUBTAB_MAGIC "SUBT"
#define CS_SUBTAB_VERSION 1u

typedef struct ISO_PACKED {
	uint8_t magic[4];     /* CS_SUBTAB_MAGIC */
	uint8_t version;      /* CS_SUBTAB_VERSION */
	uint8_t shift;        /* log2 of the sub-block size */
	uint16_t reserved0;
	uint32_t count;       /* sub-blocks: ceil(payload_len / (1 << shift)), at least 2 */
	uint32_t payload_len; /* the record's, again: a table moved to another record fails here */
	uint32_t reserved1;
	uint32_t crc32c;      /* the 20 bytes before it, then the `count` CVs */
} cs_subtab_hdr;

ISO_STATIC_ASSERT(sizeof(cs_subtab_hdr) == 24, "a sub-block table header is 24 bytes");

/* A SEGCLOSE record's payload names the segment that continues the log. Keeping it in the payload
 * rather than the header means the chain is only followed by code that asked for it. */
typedef struct ISO_PACKED {
	uint64_t next_seg_no;
	uint64_t next_seg_seq;
	uint64_t reserved[6];
} cs_segclose_payload;

ISO_STATIC_ASSERT(sizeof(cs_segclose_payload) == 64, "segclose payload must be 64 bytes");

/*
 * A SEGFREE record says the collector reclaimed a segment.
 *
 * NOTE: nothing reads one. Neither replay nor the full scan applies it: a cut before the next root
 * brings the segment back as DATA from the older root, and the copies of its records are later in
 * the log, so it is an ordinary segment the collector takes again (plan 3b-4-z5). What tells the
 * reset gate that a FREE zone's records are dead is the slot's last freed incarnation in the
 * checkpoint's segment table.
 */
typedef struct ISO_PACKED {
	uint64_t freed_seg_no;
	uint64_t freed_seg_seq;
	uint64_t reserved[6];
} cs_segfree_payload;

ISO_STATIC_ASSERT(sizeof(cs_segfree_payload) == 64, "segfree payload must be 64 bytes");

/* ------------------------------------------------------------------ the collector's intent list
 *
 * Blocks 3 and 4 hold two of these, written alternately as the roots are, so a torn write leaves
 * the list before it (plan 3b-4-z6a, #1281; cs_gc_intent.c has the design). The newest that
 * validates is the list: the segments a collection may have freed that a root could still name.
 * The first 4096 bytes of the block count, whatever the block size. No feature bit guards this:
 * an older build ignores the blocks and loses only the detection, and an open that finds a list
 * from any build can only ask what the index's own records answer. */
#define CS_GC_INTENT_MAX 253

/* One victim: the segment and the incarnation it was collected in. */
typedef struct ISO_PACKED {
	uint64_t seg_no;
	uint64_t seg_seq;
} cs_gc_intent_entry;

ISO_STATIC_ASSERT(sizeof(cs_gc_intent_entry) == 16, "an intent is two u64s");

typedef struct ISO_PACKED {
	uint8_t magic[8];        /* CS_GC_INTENT_MAGIC */
	uint64_t gen;            /* one more each write; the slot is `gen`'s parity; the higher wins */
	iso_uuid dev_uuid;       /* a list an earlier format left behind is not this device's */
	uint32_t n;              /* entries in use, at most CS_GC_INTENT_MAX */
	uint32_t reserved0;
	cs_gc_intent_entry entry[CS_GC_INTENT_MAX];
	uint32_t reserved1;
	uint32_t crc32c;         /* over everything before it */
} cs_gc_intent;

ISO_STATIC_ASSERT(sizeof(cs_gc_intent) == 4096, "an intent list is 4 KiB, the smallest block");
ISO_STATIC_ASSERT(offsetof(cs_gc_intent, crc32c) == 4092, "an intent list's crc must be last");
ISO_STATIC_ASSERT(CS_GC_INTENT_B_BLOCK < CS_MIN_RESERVED_BLOCKS,
		  "both intent lists must fit the smallest reserved area");

/* The most bridges one checkpoint root holds (cs_ckpt_root.bridge). When an open needs one more,
 * it writes a full checkpoint instead, which starts replay past them all. */
#define CS_BRIDGE_MAX 5

/* One bridge (cs_ckpt_root.bridge): the walk that ends in segment `seg_no`, incarnation `seg_seq`,
 * at absolute block `end_block` goes on at the header of segment `next_seg_no`, incarnation
 * `next_seg_seq`, whose first record carries sequence `next_wseq`. */
typedef struct ISO_PACKED {
	uint64_t seg_no;
	uint64_t seg_seq;
	uint64_t end_block;
	uint64_t next_seg_no;
	uint64_t next_seg_seq;
	uint64_t next_wseq;
} cs_bridge_entry;

ISO_STATIC_ASSERT(sizeof(cs_bridge_entry) == 48, "a bridge is six u64s");

/* ------------------------------------------------------------------ checkpoint root
 *
 * Blocks 1 and 2 hold two of these and are written alternately, so a torn write never destroys
 * the only copy. The newest one whose crc validates wins. The payload the root points at -- the
 * segment table and the index -- lives in CKPT segments.
 */
typedef struct ISO_PACKED {
	uint8_t magic[8];        /* CS_CKPT_MAGIC */
	uint16_t hdr_version;
	/* Zones held in this root's segment table, saturated (plan 3b-4-z5): only whether it is 0
	 * matters, to say when CS_FEAT_INCOMPAT_HELD may go. A root of an older build reads as 0. */
	uint16_t held_zones;
	uint32_t block_size;

	uint64_t ckpt_seq;       /* monotonic; the higher valid root is the live one */
	uint64_t created_ns;

	/* Where the log had reached when the checkpoint was taken. Replay starts here. */
	uint64_t wseq_next;
	uint64_t head_seg_no;
	uint64_t head_seg_seq;
	uint64_t head_next_block; /* bump pointer within the head segment, absolute block */

	/* The payload: `ckpt_blocks` blocks, one run after the header of each of `ckpt_seg_count`
	 * CKPT segments; `ckpt_first_block` is the first run's, and a payload of more than one
	 * segment lists them all at its head (cs_ckpt_list_blocks, P1-01). */
	uint64_t ckpt_first_block;
	uint64_t ckpt_blocks;
	uint32_t ckpt_crc;        /* crc32c over the whole payload */
	uint32_t ckpt_seg_count;

	uint64_t n_index_entries;
	uint64_t n_segments;
	uint64_t live_bytes;
	uint64_t used_blocks;

	/* Scrub resumes from here rather than restarting after every mount. */
	uint64_t scrub_seg_no;
	uint64_t scrub_block;
	uint64_t scrub_pass;

	uint64_t next_seg_seq;    /* so a reopened segment never reuses an incarnation */

	iso_uuid dev_uuid;

	/* Quarantined regions, appended to the payload after the index (plan section 3). Taken from
	 * the reserved area, so a root written by an older build reads as none -- which is the right
	 * answer for a device that never quarantined anything. */
	uint64_t n_quarantine;

	/* Record epochs (17i-6b-iii). `epoch` is the highest any open of this device had taken when
	 * the root was written: the next writable open takes one more. `head_epoch` is the epoch of
	 * the open whose writes end at `head_next_block`, so every record of the log past the head
	 * carries it or a later one, and replay starts its floor there. A checkpoint writes both as
	 * its open's epoch; the root an open writes to make its new epoch durable copies the loaded
	 * root's head, payload and `head_epoch`. Taken from the reserved area: a root written by an
	 * older build reads as 0 and 0, the floor of a device whose records all carry 0. */
	uint32_t epoch;
	uint32_t head_epoch;

	/* Chunks an orphan sweep trashed (plan 28z-v): cs_trash_entry records appended to the
	 * payload after the quarantine. Taken from the reserved area, so a root written by an older
	 * build reads as none, and an older build -- which parses only through the quarantine --
	 * reads a newer root as nothing trashed: every chunk in it stays live. */
	uint64_t n_trash;
	/* The restore mark (plan 28z-v): reads of a trashed chunk since the trash last emptied. While
	 * it is not 0 the trash expires nothing, so a sweep a read proved wrong frees no more of what
	 * it trashed until `isopool sweep -u`. From the reserved area: an older root reads as 0. */
	uint64_t trash_restored;

	/* The defect map's entries (plan 28x), after the quarantine list, the trash and a
	 * `cs_defect_head`; 0 means no map, and no head either. Taken from the reserved area: an
	 * older build neither reads it nor the tail it counts (its payload check is `need >
	 * payload`, and the payload crc covers every block), and a root it writes zeroes it, which
	 * forgets the map and nothing else. */
	uint32_t n_defects;

	/* When the device's last full scrub pass ended, by the wall clock of the node that ran it
	 * (iso_realtime_ns), or 0 for none (plan 28y-c, c-g). Kept here because `scrub_pass` is:
	 * held only in memory it read 0 after every restart, so a node restarted more often than
	 * `scrub_overdue_days` was never overdue and `isopool devices` showed no pass on a device
	 * that had finished many. Taken from the reserved area, so no version rule: a root written
	 * by an older build reads 0, which is the answer that build gave after a restart, and an
	 * older build's checkpoint writes 0 back, which is that answer again. */
	uint64_t scrub_last_pass_ns;

	/* When this device's count towards SCRUB_OVERDUE began, by the wall clock of the node that
	 * opened it (plan 28-ck3 b): the first open by a build that knows the field, which for a
	 * device formatted by such a build is its format. Set once, when it reads 0, and never moved
	 * after; read by the health check only while `scrub_last_pass_ns` is 0. Without it a device
	 * that had never finished a pass was aged from the start of the node answering the page, so
	 * every restart of that node started its clock again. Taken from the reserved area, so no
	 * version rule, as for the stamp above: an older build reads nothing here and writes 0 back,
	 * and the next open by this build sets it again, from then. */
	uint64_t scrub_since_ns;

	/* The bridges (plan 3b-4-z6a, #398): `n_bridge` entries, each saying that the log walk which
	 * ends in segment `seg_no`, incarnation `seg_seq`, at absolute block `end_block` goes on at
	 * the header of segment `next_seg_no`, incarnation `next_seg_seq`, with record sequence
	 * `next_wseq`. An open writes one when the head zone's write pointer is above the head a
	 * power cut left (a torn tail, or #398's lost successor header): the zone cannot be written
	 * below its pointer, so the log continues in a fresh EMPTY zone. Only on a device with
	 * CS_FEAT_INCOMPAT_BRIDGE; every epoch root keeps the current list, and a full checkpoint's
	 * root, which starts replay past every bridge, carries none. Taken from the BOTTOM of the
	 * reserved area, next to the CRC, so fields taken from its top (n_defects,
	 * scrub_last_pass_ns and scrub_since_ns above) meet it in the middle instead of under it
	 * (review of z6a, round 2, G2): a root written by an older build reads as no bridge. */
	uint8_t reserved1[44];
	uint32_t n_bridge;
	cs_bridge_entry bridge[CS_BRIDGE_MAX];

	uint32_t crc32c;
} cs_ckpt_root;

ISO_STATIC_ASSERT(sizeof(cs_ckpt_root) == 512, "checkpoint root must be exactly 512 bytes");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, bridge) + sizeof(((cs_ckpt_root *)0)->bridge) ==
			  offsetof(cs_ckpt_root, crc32c),
		  "the bridge list ends at the CRC");
/* What the root keeps free for the fields still to come (the M15-1 fence and after): at least 44
 * bytes between the top fields (scrub_since_ns the last of them) and the bridge list (USER
 * 2026-11-01: the floor is 44, so CS_BRIDGE_MAX stays 5). Taking more of it is a decision for the
 * fence, not a side effect of growing the list. */
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, n_bridge) - offsetof(cs_ckpt_root, reserved1) >= 44,
		  "the root keeps room between its top fields and the bridge list");

/* The blocks at the head of a checkpoint payload that list its segments (P1-01): none for a
 * payload of one segment, which is one run as it always was; a u64 segment number each, in payload
 * order, for a longer one, which is a run in each. `ckpt_blocks` counts them. */
static inline uint64_t cs_ckpt_list_blocks(uint64_t n_segs, uint32_t block_size)
{
	return n_segs > 1 ? (n_segs * sizeof(uint64_t) + block_size - 1) / block_size : 0;
}

/* The segments a payload of `blocks` blocks takes, its list included, and the list's blocks
 * (`seg_blocks` a segment's payload blocks, its header's not counted). The list grows with the
 * segments it names, so it is sized until the two agree. */
static inline uint64_t cs_ckpt_segs_for(uint64_t blocks, uint64_t seg_blocks, uint32_t block_size,
					uint64_t *list_blocks)
{
	uint64_t n = (blocks + seg_blocks - 1) / seg_blocks;
	for (;;) {
		*list_blocks = cs_ckpt_list_blocks(n, block_size);
		uint64_t m = (blocks + *list_blocks + seg_blocks - 1) / seg_blocks;
		if (m == n)
			return n;
		n = m;
	}
}

/* The most segments one checkpoint may take: as many as its list can name from the first segment
 * -- millions at any geometry the format allows, which refuses one whose fullest index would need
 * more. */
static inline uint64_t cs_ckpt_max_segs(uint64_t seg_blocks, uint32_t block_size)
{
	uint64_t cap = seg_blocks * block_size / sizeof(uint64_t);
	return cap < UINT32_MAX ? cap : UINT32_MAX;
}
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, crc32c) == 508, "checkpoint root crc must be last");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, epoch) == 176 && offsetof(cs_ckpt_root, head_epoch) == 180,
		  "a checkpoint root's epochs are at 176 and 180");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, scrub_last_pass_ns) == 204,
		  "a checkpoint root's last scrub pass is at 204, right after the defect count");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, scrub_since_ns) == 212,
		  "a checkpoint root's scrub clock is at 212, right after the last scrub pass");
/* Read off the disk by the tier-2 scenario an_index_past_one_segment_opens_from_its_checkpoint. */
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, ckpt_seq) == 16 &&
			  offsetof(cs_ckpt_root, ckpt_seg_count) == 84 &&
			  offsetof(cs_ckpt_root, n_index_entries) == 88,
		  "a checkpoint root's seq, segment count and index count are at 16, 84 and 88");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, n_trash) == 184, "n_trash comes out of the reserved area");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, trash_restored) == 192,
		  "the restore mark comes out of the reserved area");
ISO_STATIC_ASSERT(offsetof(cs_ckpt_root, n_defects) == 200,
		  "a checkpoint root's defect count is at 200");

/* One index entry as it appears in a checkpoint payload. The in-memory table uses the same shape
 * (plan section 3: 24 bytes per entry), so a checkpoint is a straight copy of live slots. */
typedef struct ISO_PACKED {
	uint64_t id_hi;
	uint64_t id_lo;
	uint32_t blk;   /* block number of the record header */
	uint32_t len;   /* payload_len */
} cs_index_entry;

ISO_STATIC_ASSERT(sizeof(cs_index_entry) == 24, "index entry must be 24 bytes");

/* One index entry in the checkpoint of a device with CS_FEAT_INCOMPAT_INDEX64 (plan #422-b). The
 * superblock says which of the two a payload holds, never the root. */
typedef struct ISO_PACKED {
	uint64_t id_hi;
	uint64_t id_lo;
	uint64_t blk;      /* block number of the record header */
	uint32_t len;      /* payload_len */
	uint32_t reserved; /* written 0; not read */
} cs_index_entry64;

ISO_STATIC_ASSERT(sizeof(cs_index_entry64) == 32, "a wide index entry must be 32 bytes");

/*
 * One segment table entry in a checkpoint payload. For a FREE segment `seg_seq` is the last
 * incarnation the store freed there (0 when it freed none, and in every older checkpoint) and
 * `held` is non-zero when the reset gate holds its zone. An older build reads neither on a FREE
 * segment, which is why a hold has its own incompat bit.
 */
typedef struct ISO_PACKED {
	uint64_t seg_seq;
	uint64_t live_bytes;
	uint32_t used_blocks;
	uint8_t seg_type;
	uint8_t held;
	uint8_t reserved0[2];
} cs_segtab_entry;

ISO_STATIC_ASSERT(sizeof(cs_segtab_entry) == 24, "segment table entry must be 24 bytes");

/* One quarantined region in a checkpoint payload (plan section 3).
 *
 * The region is the *segment*, because that is the unit the allocator hands out and the unit GC
 * can evacuate; an append-only log cannot express a hole finer than that. A segment is 256 MiB, so
 * retiring one for a weak sector costs 0.002 % of a 14 TB disk -- and a drive that costs
 * meaningfully more than that is a drive shedding media, which is a different verdict.
 *
 * `strikes` and `probed_ns` are what make the quarantine provisional rather than permanent: drives
 * reallocate weak sectors to spares on their own, so a region is re-probed monthly and returns to
 * service if the media behind it has been replaced. A bare set of block numbers could not express
 * that, which is why this is a record and not a bitmap.
 */
typedef struct ISO_PACKED {
	uint64_t first_block; /* aligned to the extent grid the segment was opened with */
	uint64_t block;       /* the block whose slowness retired it: what parole re-tests first */
	uint64_t since_ns;    /* wall clock: when it was first quarantined */
	uint64_t probed_ns;   /* wall clock: when parole last tested it; 0 means never */
	uint32_t n_blocks;    /* the extent's size, recorded so an old entry keeps its meaning */
	uint32_t strikes;     /* parole attempts that found it still weak */
	uint8_t reason;       /* cs_quarantine_reason */
	uint8_t reserved0[7];
} cs_quarantine_entry;

ISO_STATIC_ASSERT(sizeof(cs_quarantine_entry) == 48, "quarantine entry must be 48 bytes");

/* One trashed chunk in a checkpoint payload (plan 28z-v): an orphan sweep's delete, kept until it
 * expires. It holds only while the index still names `blk` for the id -- a newer record of it (a
 * put, a repair, a restore) or its delete ends it -- so a loaded entry the index disagrees with is
 * dropped, never acted on. `expires_ns` and `trashed_ns` are this node's wall clock. */
typedef struct ISO_PACKED {
	uint64_t id_hi;
	uint64_t id_lo;
	uint32_t blk;        /* the record the sweep trashed */
	uint32_t len;        /* its payload length, for the usage figures */
	uint64_t expires_ns; /* when the maintenance thread deletes it */
	uint64_t trashed_ns;
} cs_trash_entry;

ISO_STATIC_ASSERT(sizeof(cs_trash_entry) == 40, "trash entry must be 40 bytes");

/* One trashed chunk in the checkpoint of a device with CS_FEAT_INCOMPAT_INDEX64 (plan #422-b): the
 * same fields, the block in 64 bits. */
typedef struct ISO_PACKED {
	uint64_t id_hi;
	uint64_t id_lo;
	uint64_t blk;
	uint32_t len;
	uint32_t reserved; /* written 0; not read */
	uint64_t expires_ns;
	uint64_t trashed_ns;
} cs_trash_entry64;

ISO_STATIC_ASSERT(sizeof(cs_trash_entry64) == 48, "a wide trash entry must be 48 bytes");

/* Regions a device may retire before the count itself is the verdict. Reaching it means a disk
 * shedding media, and one region more or less is no longer the question. Also the bound a
 * checkpoint's list is validated against, which is why it lives with the format. */
#define CS_MAX_QUARANTINE 4096u

/* ------------------------------------------------------------------ the defect map (plan 28x)
 *
 * What the drive was *seen* to do wrong, as byte ranges: a read that failed, a write it refused, an
 * operation slower than `slow_io_ns`. Not the quarantine, which is where the product stopped placing
 * (a 128 KiB grid, the block of one record) -- this is what an operator reports and what an export
 * skips when the drive is used without us. The extent is the I/O that met the defect, rounded out to
 * the map's sector; nothing is inferred from the segment or the grid around it.
 *
 * In the checkpoint payload after the quarantine list and the trash (the order is segtab, index,
 * quarantine, trash, defects): one head, then `n` entries, sorted by offset
 * and disjoint. A list that is not -- or that runs past the device, or past the cap -- is dropped at
 * load with a warning: it is rendered into dm tables, so it is never trusted. */
#define CS_DEFECT_MAGIC "ISODEFCT"
#define CS_DEFECT_VERSION 1u

/* Extents a device keeps. Past it the two closest neighbours become one extent covering both, so the
 * map stays a superset of every byte seen to fail and only precision is lost; a drive that gets here
 * is shedding media, which plan section 3 already calls the verdict. 4096 x 48 = 192 KiB. */
#define CS_MAX_DEFECTS 4096u

typedef struct ISO_PACKED {
	uint8_t magic[8];        /* CS_DEFECT_MAGIC */
	uint32_t version;        /* CS_DEFECT_VERSION */
	uint32_t sector;         /* the granularity every extent is rounded out to */
	uint32_t logical_sector; /* the device's logical sector; 0 for a file */
	uint32_t n;              /* the entries after this head, as the root counts them */
	uint64_t coalesced;      /* merges forced by the cap: precision the map has lost */
	uint64_t dev_bytes;      /* the device's size when the map was learned */
	uint64_t part_start;     /* a partition's first byte on its disk; 0 for a whole disk */
	char wwn[48];            /* of the physical disk, NUL-padded; empty when it has none */
	char serial[24];
	uint8_t sector_source;   /* 1 the device said, 0 a file (the chunkstore's block) */
	uint8_t reserved0[7];
} cs_defect_head;

ISO_STATIC_ASSERT(sizeof(cs_defect_head) == 128, "defect map head must be 128 bytes");

typedef struct ISO_PACKED {
	uint64_t offset;   /* bytes from the start of the device */
	uint64_t length;   /* bytes, a multiple of the head's sector; wide past 4 GiB once coalesced */
	uint64_t first_ns; /* wall clock, first seen */
	uint64_t last_ns;  /* wall clock, last seen */
	uint32_t hits;     /* observations merged into it, saturating */
	uint32_t worst_us; /* the slowest of them, saturating; 0 when none was timed */
	uint8_t reason;    /* cs_defect_reason: the worst seen */
	uint8_t seen;      /* 1 << reason for every reason seen */
	uint8_t flags;     /* CS_DEFECT_F_* */
	uint8_t reserved0[5];
} cs_defect_entry;

ISO_STATIC_ASSERT(sizeof(cs_defect_entry) == 48, "defect entry must be 48 bytes");

/* ------------------------------------------------------------------ stepping over holes
 *
 * The one rule every walk over a segment's records obeys: after a record ending at `at`, the next
 * record is at `at`, unless `at` falls inside a retired extent, in which case it is at the end of
 * that run. The append path uses it to place records and replay uses it to find them, and because
 * both derive it from the same list nothing has to be written into the gap to mark it -- which is
 * the point, since anything written there would be metadata on the media under suspicion.
 */
typedef struct {
	unsigned n;
	struct {
		uint64_t first; /* absolute block */
		uint64_t end;   /* one past the last */
	} run[CS_SEG_MAX_HOLES];
} cs_holes;

/* The first block at or after `at` that is not retired. Runs are kept in ascending order and do
 * not overlap, so one pass suffices -- and a run that ends where the next begins is followed
 * through, which is what makes two adjacent extents one skip. */
static inline uint64_t cs_holes_skip(const cs_holes *h, uint64_t at)
{
	for (unsigned pass = 0; pass < CS_SEG_MAX_HOLES; pass++) {
		bool moved = false;
		for (unsigned i = 0; i < h->n; i++) {
			if (at >= h->run[i].first && at < h->run[i].end) {
				at = h->run[i].end;
				moved = true;
			}
		}
		if (!moved)
			break;
	}
	return at;
}

/* True when [at, at + n) touches a retired extent. */
static inline bool cs_holes_hit(const cs_holes *h, uint64_t at, uint64_t n)
{
	for (unsigned i = 0; i < h->n; i++)
		if (at < h->run[i].end && h->run[i].first < at + n)
			return true;
	return false;
}

/* Where the first retired extent that [at, at + n) runs into ends, or 0 if it runs into none.
 *
 * This is the case `cs_holes_skip` cannot answer, and the two are not interchangeable. A pointer
 * *inside* a hole is stepped out of by both the writer and every reader, from the same list, with
 * no help needed. A record that *straddles* one is different: the writer must place it past the
 * hole, and a reader walking forward has no way to know it did -- it does not know how long the
 * record was going to be until it has read a header that is not there. That gap is what the
 * padding record fills, and this is what says how far it has to reach. */
static inline uint64_t cs_holes_straddled(const cs_holes *h, uint64_t at, uint64_t n)
{
	uint64_t end = 0;
	for (unsigned i = 0; i < h->n; i++) {
		if (at >= h->run[i].first || h->run[i].first >= at + n)
			continue; /* not ahead of us, or not within reach */
		if (!end || h->run[i].end < end)
			end = h->run[i].end;
	}
	return end;
}

/* ------------------------------------------------------------------ helpers */

static inline bool cs_magic_eq(const uint8_t *field, const char *magic, size_t n)
{
	return memcmp(field, magic, n) == 0;
}

static inline void cs_magic_set(uint8_t *field, const char *magic, size_t n)
{
	memcpy(field, magic, n);
}

/* Every header is validated the same way: check the magic, then the crc over everything before
 * the trailing crc field. Returning a bool rather than an error code keeps the call sites at the
 * top of a replay loop readable. */
static inline bool cs_sb_valid(const cs_superblock *sb)
{
	return cs_magic_eq(sb->magic, CS_SB_MAGIC, 8) &&
	       iso_crc32c_hdr(sb, sizeof *sb) == sb->crc32c;
}

static inline bool cs_seg_hdr_valid(const cs_seg_header *h)
{
	return cs_magic_eq(h->magic, CS_SEG_MAGIC, 8) &&
	       iso_crc32c_hdr(h, sizeof *h) == h->crc32c;
}

static inline bool cs_rec_hdr_valid(const cs_rec_header *h)
{
	return cs_magic_eq(h->magic, CS_REC_MAGIC, 4) &&
	       iso_crc32c_hdr(h, sizeof *h) == h->crc32c;
}

static inline bool cs_ckpt_root_valid(const cs_ckpt_root *r)
{
	return cs_magic_eq(r->magic, CS_CKPT_MAGIC, 8) &&
	       iso_crc32c_hdr(r, sizeof *r) == r->crc32c;
}

static inline void cs_sb_seal(cs_superblock *sb)
{
	sb->crc32c = iso_crc32c_hdr(sb, sizeof *sb);
}

static inline void cs_seg_hdr_seal(cs_seg_header *h)
{
	h->crc32c = iso_crc32c_hdr(h, sizeof *h);
}

static inline void cs_rec_hdr_seal(cs_rec_header *h)
{
	h->crc32c = iso_crc32c_hdr(h, sizeof *h);
}

static inline void cs_gc_intent_seal(cs_gc_intent *g)
{
	g->crc32c = iso_crc32c_hdr(g, sizeof *g);
}

static inline void cs_ckpt_root_seal(cs_ckpt_root *r)
{
	r->crc32c = iso_crc32c_hdr(r, sizeof *r);
}

static inline bool cs_chunk_id_eq(const cs_chunk_id *a, const cs_chunk_id *b)
{
	return memcmp(a->b, b->b, CS_CHUNK_ID_LEN) == 0;
}

static inline bool cs_chunk_id_is_zero(const cs_chunk_id *id)
{
	for (int i = 0; i < CS_CHUNK_ID_LEN; i++)
		if (id->b[i])
			return false;
	return true;
}

/* Blocks a record occupies: the 128-byte header plus its payload, rounded up. */
static inline uint64_t cs_rec_blocks(uint32_t payload_len, uint32_t block_size)
{
	return ISO_DIV_UP((uint64_t)CS_REC_HDR_SIZE + payload_len, (uint64_t)block_size);
}

/* Largest payload that fits in `n` blocks once the header is accounted for. */
static inline uint64_t cs_payload_capacity(uint64_t blocks, uint32_t block_size)
{
	uint64_t bytes = blocks * block_size;
	return bytes > CS_REC_HDR_SIZE ? bytes - CS_REC_HDR_SIZE : 0;
}

#endif /* ISO_CHUNKSTORE_CS_FORMAT_H */
