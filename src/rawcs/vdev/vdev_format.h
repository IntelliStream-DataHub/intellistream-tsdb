/* SPDX-License-Identifier: AGPL-3.0-only */
/* On-device format for a metadata vdev (plan section 23, #94-a).
 *
 * A metadata vdev is a raw block device that holds the things a metadata node needs a filesystem
 * for today: the key-value store and the Raft log. It is carved into regions at format time and
 * never afterwards.
 *
 *     block 0                  label copy 0
 *     block 1                  label copy 1
 *     blocks 2..               the regions, in the order the table names them
 *     last block - 1           label copy 2
 *     last block               label copy 3
 *
 * **This is a sibling of `cs_format.h`, not a role inside it, and the reason is worth stating.**
 * Half of `cs_superblock` is segment-log geometry -- `segment_blocks`, `first_segment_block`,
 * `segment_count`, `max_chunk_bytes`, the two checkpoint root blocks -- and none of it means
 * anything to a region of mutable pages. A record whose fields read "ignore me under this role"
 * is a record that will drift. These are two device *types* that never both exist on one disk,
 * rather than two copies of one fact. What the two share is the discipline -- 512 bytes packed,
 * crc32c last, a static assertion on the size, feature bits in three classes, and a cluster uuid
 * that makes opening another cluster's disk a refusal -- and the IO layer underneath, `cs_io`.
 *
 * **Four copies, because the ends of a disk are where accidents happen.** Two at the front and
 * two at the back: a partition table or a filesystem superblock written over the front of the
 * device does not take the back with it, and a truncated image does not take the front.
 *
 * **Written once at format and never again**, exactly as `cs_superblock` is, which is why there
 * is no transaction group here and no "newest valid wins": the region table is fixed at format.
 * `VDEV_FEATURE_INCOMPAT_MUTABLE_REGIONS` is reserved for the day that changes, and a generation
 * number and the two-pass write that goes with one come back with it.
 *
 * What the four copies DO have to answer meanwhile is a reformat interrupted halfway, which would
 * leave some copies describing the new carving and some the old. **Every valid copy must agree**,
 * and `vdev_open` refuses a device whose copies do not -- see `vdev.h`.
 */
#ifndef ISO_VDEV_VDEV_FORMAT_H
#define ISO_VDEV_VDEV_FORMAT_H

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "common/crc32c.h"
#include "common/util.h"
#include "common/uuid.h"

#define VDEV_LABEL_MAGIC "ISOVDEV1"
#define VDEV_FORMAT_VERSION 1

/* One label is one block, and a block is at least this, so a label always fits in one IO. The
 * bound is the same as the chunkstore's for the same reason: a device whose physical sector
 * exceeds our block turns every write into a read-modify-write inside the drive. */
#define VDEV_MIN_BLOCK_SIZE 512u
#define VDEV_MAX_BLOCK_SIZE 131072u
#define VDEV_DEFAULT_BLOCK_SIZE 4096u

/* Eight is far more than the two regions section 23 names, and it costs 192 bytes of a label
 * that had room. A table that has to grow is a format change; one that is merely unused is not. */
#define VDEV_MAX_REGIONS 8

/* Where the copies live. The two at the back are counted from the end, so they move with the
 * device size rather than being recorded -- there is no zoned case here to make them land
 * somewhere else, because a metadata vdev is random-write by definition: `isod mds init` and the
 * node's vdev open refuse a host-managed drive (cs_io_metadata_zoned_check, plan 3b-4-z4). */
#define VDEV_LABEL_COPIES 4

/* What a device is for. A chunk device is not one of these: it has `cs_superblock` and its own
 * magic, and a tool that wants to know what a disk is tries both. */
typedef enum {
	VDEV_ROLE_NONE = 0,
	VDEV_ROLE_METADATA = 1, /* the key-value store and the Raft log */
} vdev_role;

/* What a region holds. The kind is what makes "is this region formatted yet" answerable without
 * asking the region itself -- which matters because the thing inside it cannot tell an empty
 * device from a device full of somebody else's bytes. */
typedef enum {
	VDEV_REGION_NONE = 0,
	VDEV_REGION_KV = 1,   /* isokv: mutable pages, its own two-slot meta ring inside */
	VDEV_REGION_RAFT = 2, /* the Raft log: append-only segments and the hard-state slots */
} vdev_region_kind;

const char *vdev_role_name(unsigned role);
const char *vdev_region_kind_name(unsigned kind);

typedef struct ISO_PACKED {
	uint8_t kind; /* vdev_region_kind */
	uint8_t reserved[7];
	uint64_t start_block;
	uint64_t blocks;
} vdev_region;

ISO_STATIC_ASSERT(sizeof(vdev_region) == 24, "region entry layout is fixed");

/* Feature bits, in the three classes `cs_format.h` uses: `incompat` refuses to open, `ro_compat`
 * opens read-only, `compat` an older reader ignores. All zero in version 1. */
#define VDEV_FEATURE_INCOMPAT_MUTABLE_REGIONS 0x0000000000000001ull
/* The incompatible features this build reads. An open refuses a label with any other bit, and so
 * does `isod check`, before it reasons about the regions: a newer format's regions are not this
 * build's to judge, and advising a reformat of them would erase a device a newer build can use. */
#define VDEV_FEATURE_INCOMPAT_KNOWN 0ull

typedef struct ISO_PACKED {
	uint8_t magic[8]; /* VDEV_LABEL_MAGIC */
	uint32_t format_version;
	uint32_t block_size;

	iso_uuid dev_uuid;     /* identity that survives the device moving between nodes */
	iso_uuid cluster_uuid; /* refuse to open a device belonging to another cluster */
	iso_uuid node_uuid;    /* the node that formatted it; advisory only */

	uint64_t created_ns;  /* wall clock, for humans */
	uint64_t device_size; /* bytes, as seen at format time */
	uint64_t total_blocks;

	uint64_t feature_compat;
	uint64_t feature_incompat;
	uint64_t feature_ro_compat;

	/* Bumped by every format of this device, so that an interrupted reformat is a disagreement
	 * between copies rather than a coin toss. Not a transaction group: nothing rewrites a label
	 * between formats. */
	uint64_t label_gen;

	uint8_t role; /* vdev_role */
	uint8_t n_regions;
	uint8_t reserved0[6];

	vdev_region regions[VDEV_MAX_REGIONS];

	uint8_t label[64]; /* operator-visible name, NUL padded */

	uint8_t reserved1[124];
	uint32_t crc32c; /* covers every byte before it */
} vdev_label;

ISO_STATIC_ASSERT(sizeof(vdev_label) == 512, "label must be exactly 512 bytes");
ISO_STATIC_ASSERT(offsetof(vdev_label, crc32c) == 508, "label crc must be last");

/* A block size this build can use: a power of two in range, and at least as large as a label. */
static inline bool vdev_block_size_ok(uint32_t bs)
{
	return bs >= VDEV_MIN_BLOCK_SIZE && bs <= VDEV_MAX_BLOCK_SIZE && (bs & (bs - 1)) == 0 &&
	       bs >= sizeof(vdev_label);
}

/* Which block each copy lives in. The caller has already bounded `total_blocks`; a device too
 * small to hold four distinct copies plus a region is refused at format. */
static inline uint64_t vdev_label_block(unsigned copy, uint64_t total_blocks)
{
	switch (copy) {
	case 0: return 0;
	case 1: return 1;
	case 2: return total_blocks - 2;
	default: return total_blocks - 1;
	}
}

/* The first block a region may start at: past the two copies at the front. */
#define VDEV_FIRST_REGION_BLOCK 2

/* The fewest blocks a label may say its device has: the two copies at the front, one block of
 * one region, and the two copies at the back -- what `vdev_format` refuses to go below. */
#define VDEV_MIN_TOTAL_BLOCKS (VDEV_FIRST_REGION_BLOCK + 3)

/*
 * A block count a label may carry for blocks of `bs` bytes: at least VDEV_MIN_TOTAL_BLOCKS, so
 * `total_blocks - 2` and the back copies' blocks are numbers, and no more than 2^64 bytes in all,
 * so `block * bs` for any block before it cannot wrap (#824). `bs` must be nonzero; the
 * callers have checked it with vdev_block_size_ok.
 */
static inline bool vdev_total_blocks_ok(uint64_t total_blocks, uint32_t bs)
{
	return total_blocks >= VDEV_MIN_TOTAL_BLOCKS && total_blocks <= UINT64_MAX / bs;
}

/* Every region starts on a multiple of this many bytes.
 *
 * A region holding isokv pages is *mapped*, and a mapping's file offset must be a multiple of the
 * system page size; the block size alone does not give that, because the minimum is 512 and the
 * first region would then begin at byte 1024. The constant is the largest page isokv supports
 * rather than the system's, so the carve does not depend on the machine that formatted the device
 * (plan section 23, 94-b-i). */
#define VDEV_REGION_ALIGN 65536u

/* Valid on its own terms: the magic this build writes, and a checksum over everything before the
 * trailing crc field. Says nothing about whether the device is *ours*; `vdev.h` does that. */
static inline bool vdev_label_valid(const vdev_label *l)
{
	return memcmp(l->magic, VDEV_LABEL_MAGIC, 8) == 0 &&
	       iso_crc32c_hdr(l, sizeof *l) == l->crc32c;
}

static inline void vdev_label_seal(vdev_label *l)
{
	l->crc32c = iso_crc32c_hdr(l, sizeof *l);
}

#endif /* ISO_VDEV_VDEV_FORMAT_H */
