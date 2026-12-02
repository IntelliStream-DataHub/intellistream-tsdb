/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_sig.c
 *	  Foreign signatures in a device's first and last MiB (plan 28h, 4086).
 *
 * INTERFACE ROUTINES
 *	  cs_sig_find		see cs_sig.h
 *	  cs_sig_wipe		see cs_sig.h
 *	  cs_sig_superblocks	see cs_sig.h
 *
 * NOTES
 *	  Everything is read through the caller's descriptor, the one the format
 *	  then writes through: a look through another open would let the device
 *	  change between the look and the write.  The ends are read once each,
 *	  into one buffer, and every test below is a compare in that buffer.
 *
 *	  Short magics are confirmed by a second field (ext4's block size, the MBR's
 *	  partition entries), because a random disk holds any two given bytes at a
 *	  given place one time in 65,536.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_sig.h"

#include <string.h>

#include "common/util.h"

#define SIG_SPAN (1u << 20) /* how much of each end is read */

/* One backup place per block size a format can choose; block 0 is the other place. */
#define SIG_N_BACKUPS (CS_SIG_SB_MAX - 1)
ISO_STATIC_ASSERT(((uint64_t)CS_MIN_BLOCK_SIZE << (SIG_N_BACKUPS - 1)) == CS_MAX_BLOCK_SIZE,
		  "one backup place per power of two from the smallest block to the largest");
ISO_STATIC_ASSERT(2ull * CS_MAX_BLOCK_SIZE < SIG_SPAN, "every backup place is in the tail read");

/*
 * Where cs_format_io puts the backup superblock of a `z`-byte device formatted with the i-th
 * block size (CS_MIN_BLOCK_SIZE << i): the last whole block, so on a device whose size is not a
 * multiple of the block, not the last bytes.  0 when there is no room for two blocks.
 */
static uint64_t backup_off(uint64_t z, unsigned i)
{
	uint64_t bs = (uint64_t)CS_MIN_BLOCK_SIZE << i;
	return z / bs >= 2 ? (z / bs - 1) * bs : 0;
}

/* The two ends of the device, as read. `tail` begins at byte `tail_off` of the device. */
typedef struct {
	const uint8_t *head;
	size_t head_len;
	const uint8_t *tail;
	size_t tail_len;
	uint64_t tail_off;
	uint64_t size;
} sig_ends;

/* Is `magic` at absolute offset `off`? Looks in whichever end holds the whole of it. */
static bool at(const sig_ends *e, uint64_t off, const void *magic, size_t len)
{
	if (off + len <= e->head_len)
		return memcmp(e->head + off, magic, len) == 0;
	if (off >= e->tail_off && off + len <= e->tail_off + e->tail_len)
		return memcmp(e->tail + (off - e->tail_off), magic, len) == 0;
	return false;
}

static uint32_t head_le32(const sig_ends *e, uint64_t off)
{
	if (off + 4 > e->head_len)
		return 0;
	const uint8_t *p = e->head + off;
	return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

static bool hit(cs_sig_hit *h, const char *what, uint64_t off, size_t len)
{
	h->what = what;
	h->off = off;
	h->len = len;
	return true;
}

/* An MBR: the boot signature, and at least one partition entry that says it is one -- a boot
 * flag of 0x00 or 0x80 and a type that is not empty. With no entry, a boot sector (a FAT
 * filesystem's) only when it also starts with an x86 jump (EB xx 90, or E9): two bytes alone
 * would refuse one random disk in 65,536. */
static bool mbr(const sig_ends *e, cs_sig_hit *h)
{
	static const uint8_t boot[2] = { 0x55, 0xaa };
	if (!at(e, 510, boot, 2))
		return false;
	for (unsigned i = 0; i < 4; i++) {
		const uint8_t *p = e->head + 446 + 16u * i;
		if ((p[0] == 0x00 || p[0] == 0x80) && p[4] != 0)
			return hit(h, "an MBR partition table", 510, 2);
	}
	if ((e->head[0] == 0xeb && e->head[2] == 0x90) || e->head[0] == 0xe9)
		return hit(h, "a boot sector", 510, 2);
	return false;
}

static uint64_t be64_at(const uint8_t *p)
{
	uint64_t v = 0;
	for (unsigned i = 0; i < 8; i++)
		v = v << 8 | p[i];
	return v;
}

/*
 * LUKS1 and LUKS2: "LUKS\xba\xbe" at 0.  LUKS2 also keeps a secondary binary header (magic
 * "SKUL\xba\xbe") at the end of the primary's area, hdr_size bytes in (a big-endian u64 at 8;
 * 16 KiB by default, a power of two up to 4 MiB), and cryptsetup opens the container from it
 * when the primary is gone.  So a hit on a LUKS2 primary covers the secondary's magic too, and
 * the one wipe zeroes both; a secondary alone (a damaged primary) is looked for in the first
 * MiB.  XXX: a secondary at 1 MiB or past it, behind a damaged primary, is not seen.
 */
static bool luks(const sig_ends *e, cs_sig_hit *h)
{
	static const uint8_t pri[6] = { 'L', 'U', 'K', 'S', 0xba, 0xbe };
	static const uint8_t sec[6] = { 'S', 'K', 'U', 'L', 0xba, 0xbe };
	if (at(e, 0, pri, 6)) {
		size_t len = 6;
		if (e->head_len >= 16 && e->head[6] == 0 && e->head[7] == 2) {
			uint64_t hs = be64_at(e->head + 8);
			if (hs >= 16384 && hs <= (4u << 20) && (hs & (hs - 1)) == 0 && hs + 6 <= e->size)
				len = (size_t)hs + 6;
		}
		return hit(h, "a LUKS encrypted volume", 0, len);
	}
	for (uint64_t off = 16384; off < SIG_SPAN; off <<= 1)
		if (at(e, off, sec, 6))
			return hit(h, "a LUKS encrypted volume (its secondary header)", off, 6);
	return false;
}

/*
 * A ZFS vdev: four 256 KiB labels, two at the front and two in the last 512 KiB of the size
 * rounded down to 256 KiB, each ending in a 128 KiB ring of uberblocks that start with the
 * magic 0x00bab10c as a u64 in the writer's byte order.  A slot is 1 KiB or the pool's sector
 * (2^ashift), so a 1 KiB stride sees every one.  The hit is the whole ring, so one wipe takes
 * every uberblock of the label and four take the vdev; a ring holds up to 128, which one at a
 * time would pass CS_SIG_WIPE_MAX.
 */
static bool zfs(const sig_ends *e, cs_sig_hit *h)
{
	static const uint8_t le[8] = { 0x0c, 0xb1, 0xba, 0, 0, 0, 0, 0 };
	static const uint8_t be[8] = { 0, 0, 0, 0, 0, 0xba, 0xb1, 0x0c };
	const uint64_t lbl = 256u * 1024, ring = 128u * 1024;
	uint64_t a = e->size / lbl * lbl;
	if (a < 4 * lbl)
		return false;
	const uint64_t labels[4] = { 0, lbl, a - 2 * lbl, a - lbl };
	for (unsigned l = 0; l < 4; l++)
		for (uint64_t s = 0; s < ring; s += 1024) {
			uint64_t off = labels[l] + ring + s;
			if (at(e, off, le, 8) || at(e, off, be, 8))
				return hit(h, "a ZFS pool member", labels[l] + ring, (size_t)ring);
		}
	return false;
}

/*
 * The order is the order of specificity: this product's formats, then the containers (GPT,
 * LVM, RAID) that hold filesystems, then the filesystems, then the MBR, which a GPT disk
 * carries in front of itself as a protective one, and last our chunk backup superblock (see
 * there). NOTE: a hit names one signature; the wipe runs the scan until none is left, so the
 * order decides what a refusal says, never what --force erases.
 */
static bool find(const sig_ends *e, unsigned flags, cs_sig_hit *h)
{
	/* Unsized, so each keeps its NUL; the compares take the magic's own length. */
	static const char vdev[] = "ISOVDEV1", chunk[] = "ISOCHNK1", gpt[] = "EFI PART",
			  lvm[] = "LABELONE", lvm2[] = "LVM2 001", btrfs[] = "_BHRfS_M", xfs[] = "XFSB",
			  swap1[] = "SWAPSPACE2", swap0[] = "SWAP-SPACE";
	static const uint8_t md[4] = { 0xfc, 0x4e, 0x2b, 0xa9 }; /* 0xa92b4efc, little-endian */
	static const uint8_t bcache[16] = { 0xc6, 0x85, 0x73, 0xf6, 0x4e, 0x1a, 0x45, 0xca,
					    0x82, 0x65, 0xf5, 0x7f, 0x48, 0xba, 0x6d, 0x81 };
	static const uint8_t ext[2] = { 0x53, 0xef };
	static const uint8_t f2fs[4] = { 0x10, 0x20, 0xf5, 0xf2 }; /* 0xF2F52010, little-endian */
	static const char bluestore[] = "bluestore block device", cd001[] = "CD001";
	const uint64_t z = e->size;

	/* A chunk superblock at the front first: a device formatted as one over an old vdev by a
	 * build before 4086 still carries that vdev's back labels, and the front is the newer. */
	if ((flags & CS_SIG_CHUNK_DEVICE) && at(e, 0, chunk, 8)) {
		h->ours = CS_SIG_CHUNK_DEVICE;
		return hit(h, "an IntelliStream chunk device", 0, 8);
	}
	/* A metadata vdev keeps two label copies at each end, a block apart (vdev_format.h); a
	 * block is 512 or 4096 bytes. */
	if (flags & CS_SIG_VDEV) {
		const uint64_t offs[] = { 0, 512, 4096, z - 512, z - 1024, z - 4096, z - 8192 };
		for (unsigned i = 0; i < ISO_ARRAY_LEN(offs); i++)
			if (offs[i] < z && at(e, offs[i], vdev, 8)) {
				h->ours = CS_SIG_VDEV;
				return hit(h, "an IntelliStream metadata device", offs[i], 8);
			}
	}

	/* The GPT header is LBA 1 and its backup the last LBA, at 512- or 4096-byte sectors. */
	const uint64_t gpts[] = { 512, 4096, z - 512, z - 4096 };
	for (unsigned i = 0; i < ISO_ARRAY_LEN(gpts); i++)
		if (gpts[i] < z && at(e, gpts[i], gpt, 8))
			return hit(h, "a GPT partition table", gpts[i], 8);

	/* LVM2 puts its label in one of the first four sectors. */
	for (uint64_t s = 0; s < 4; s++)
		if (at(e, s * 512, lvm, 8) && at(e, s * 512 + 24, lvm2, 8))
			return hit(h, "an LVM2 physical volume", s * 512, 8);

	/* md: 1.1 at the start, 1.2 at 4 KiB, 1.0 8 KiB from the end (4 KiB-aligned), 0.90 64 KiB
	 * from the end (64 KiB-aligned). */
	if (z >= 128u * 1024) {
		const uint64_t mds[] = { 0, 4096, ((z >> 9) - 16) & ~(uint64_t)7,
					 ((z >> 16) << 16) - 65536 };
		for (unsigned i = 0; i < ISO_ARRAY_LEN(mds); i++) {
			uint64_t off = i < 2 ? mds[i] : (i == 2 ? mds[i] << 9 : mds[i]);
			if (at(e, off, md, 4))
				return hit(h, "an md RAID member", off, 4);
		}
	}
	if (at(e, 4096 + 24, bcache, 16))
		return hit(h, "a bcache device", 4096 + 24, 16);
	if (luks(e, h) || zfs(e, h))
		return true;
	if (at(e, 0, bluestore, sizeof bluestore - 1))
		return hit(h, "a Ceph BlueStore OSD", 0, sizeof bluestore - 1);

	/* ext2/3/4: the magic at 1024 + 56, with a block size (1 KiB << s_log_block_size, field at
	 * 1024 + 24) of at most 64 KiB and a non-zero inode count. */
	if (at(e, 1080, ext, 2) && head_le32(e, 1024 + 24) <= 6 && head_le32(e, 1024) != 0)
		return hit(h, "an ext2/3/4 filesystem", 1080, 2);
	if (at(e, 0, xfs, 4))
		return hit(h, "an XFS filesystem", 0, 4);
	if (at(e, 65536 + 64, btrfs, 8))
		return hit(h, "a btrfs filesystem", 65536 + 64, 8);
	/* f2fs keeps two superblocks, at 1 KiB into blocks 0 and 1, and mounts from either. */
	for (uint64_t b = 0; b < 2; b++)
		if (at(e, b * 4096 + 1024, f2fs, 4))
			return hit(h, "an f2fs filesystem", b * 4096 + 1024, 4);
	/* ISO 9660: a volume descriptor per 2 KiB sector from sector 16, each with "CD001" at +1;
	 * the primary is the one a probe reads, the others (Joliet, the terminator) follow it. */
	for (uint64_t s = 16; s < 32; s++)
		if (at(e, s * 2048 + 1, cd001, 5))
			return hit(h, "an ISO 9660 filesystem", s * 2048 + 1, 5);

	/* Swap ends its first page with its magic; the page is the machine's that made it. */
	const uint64_t pages[] = { 4096, 8192, 16384, 65536 };
	for (unsigned i = 0; i < ISO_ARRAY_LEN(pages); i++)
		if (at(e, pages[i] - 10, swap1, 10) || at(e, pages[i] - 10, swap0, 10))
			return hit(h, "a swap area", pages[i] - 10, 10);

	if (mbr(e, h))
		return true;

	/*
	 * Our backup superblock, in the last whole block at any block size (backup_off; a
	 * host-managed device records it elsewhere and is not looked for), comes last: whatever
	 * sits at the front was written after it, so a chunk device made into XFS is named XFS,
	 * and this is the answer only when the front holds nothing anybody recognises.
	 */
	if (flags & CS_SIG_CHUNK_BACKUP) {
		for (unsigned i = 0; i < SIG_N_BACKUPS; i++) {
			uint64_t off = backup_off(z, i);
			if (off && at(e, off, chunk, 8)) {
				h->ours = CS_SIG_CHUNK_DEVICE;
				return hit(h, "an IntelliStream chunk device (its backup superblock; the "
					      "first block is damaged)",
					   off, 8);
			}
		}
	}
	return false;
}

iso_err cs_sig_find(cs_io *io, unsigned flags, cs_sig_hit *out, bool *found)
{
	*found = false;
	memset(out, 0, sizeof *out);

	sig_ends e = { .size = cs_io_size(io) };
	e.head_len = (size_t)ISO_MIN((uint64_t)SIG_SPAN, e.size);
	/* The tail starts on a 4 KiB boundary, as every read through a cs_io must (cs_io.h), so it
	 * is up to 4 KiB longer than a MiB when the size is not a multiple of 4 KiB. */
	e.tail_off = e.size > SIG_SPAN ? (e.size - SIG_SPAN) & ~(uint64_t)4095 : 0;
	e.tail_len = (size_t)(e.size - e.tail_off);

	/* One buffer for both ends; 4 KiB-aligned so an O_DIRECT descriptor reads it too. */
	uint8_t *buf = iso_aligned_alloc(4096, 2u * SIG_SPAN + 4096);
	iso_err rc = e.head_len ? cs_io_read(io, buf, e.head_len, 0) : ISO_OK;
	if (rc == ISO_OK && e.tail_len)
		rc = cs_io_read(io, buf + SIG_SPAN, e.tail_len, e.tail_off);
	if (rc == ISO_OK) {
		e.head = buf;
		e.tail = buf + SIG_SPAN;
		/* Too small to hold the 512-byte MBR is too small to be formatted at all, and the
		 * format says so in its own words. */
		if (e.head_len >= 512)
			*found = find(&e, flags, out);
	}
	iso_aligned_free(buf);
	return rc;
}

/*
 * cs_sig_wipe
 *	  See cs_sig.h.  Each magic is zeroed in place, in a read-modify-write of the blocks that
 *	  hold it, through `io`; the scan then runs again, so a signature with several copies (a
 *	  GPT's two headers, a vdev's four labels) loses each in turn.  Bounded, so a device that
 *	  keeps answering with the same signature (a write that does not land) is an error, not a
 *	  loop.
 */
iso_err cs_sig_wipe(cs_io *io, unsigned flags, unsigned *wiped)
{
	*wiped = 0;
	uint64_t bs = cs_io_block_size(io) ? cs_io_block_size(io) : 4096;
	uint64_t size = cs_io_size(io);
	iso_err rc = ISO_OK;
	for (unsigned n = 0;; n++) {
		cs_sig_hit h;
		bool found;
		rc = cs_sig_find(io, flags, &h, &found);
		if (rc != ISO_OK || !found)
			break;
		if (n == CS_SIG_WIPE_MAX) {
			rc = ISO_ERR_IO; /* still there after more than any device holds */
			break;
		}
		/* Most hits are a magic of a few bytes; a ZFS ring or a LUKS2 header pair is up to
		 * 4 MiB, so the buffer is sized per hit. */
		uint64_t start = h.off / bs * bs;
		uint64_t len = (h.off + h.len + bs - 1) / bs * bs - start;
		if (start + len > size)
			len = size - start;
		uint8_t *blk = iso_aligned_alloc(4096, (size_t)len);
		rc = cs_io_read(io, blk, (size_t)len, start);
		if (rc == ISO_OK) {
			memset(blk + (h.off - start), 0, h.len);
			rc = cs_io_write(io, blk, (size_t)len, start);
		}
		iso_aligned_free(blk);
		if (rc != ISO_OK)
			break;
		(*wiped)++;
	}
	return rc;
}

/*
 * cs_sig_superblocks
 *	  See cs_sig.h.  Block 0 and the last 2 * CS_MAX_BLOCK_SIZE (from a 4 KiB boundary, as
 *	  every read through a cs_io starts on one) are read once each; every backup place lies in
 *	  that tail, since the last whole block of size bs starts less than 2 * bs from the end.
 *	  A device too small for two blocks of the smallest size was never formatted, and nothing
 *	  is read.  NOTE: the bytes come from a device that may hold anything, client bytes
 *	  included; only a copy passing cs_sb_valid's CRC is returned, and the caller uses it to
 *	  ask a question, never to decide alone that a device may be erased.
 */
iso_err cs_sig_superblocks(cs_io *io, cs_superblock out[CS_SIG_SB_MAX],
			   uint64_t where[CS_SIG_SB_MAX], unsigned *n)
{
	*n = 0;
	uint64_t z = cs_io_size(io);
	if (z < 2ull * CS_MIN_BLOCK_SIZE)
		return ISO_OK;
	uint64_t tail_off = z > 2ull * CS_MAX_BLOCK_SIZE
				    ? (z - 2ull * CS_MAX_BLOCK_SIZE) & ~(uint64_t)4095
				    : 0;
	size_t tail_len = (size_t)(z - tail_off);
	uint8_t *buf = iso_aligned_alloc(4096, 4096 + 2ull * CS_MAX_BLOCK_SIZE + 4096);
	uint8_t *tail = buf + 4096;

	iso_err rc = cs_io_read(io, buf, 4096, 0);
	if (rc == ISO_OK)
		rc = cs_io_read(io, tail, tail_len, tail_off);
	for (unsigned i = 0; rc == ISO_OK && i <= SIG_N_BACKUPS; i++) {
		uint64_t off = i == 0 ? 0 : backup_off(z, i - 1);
		if (i > 0 && off == 0)
			continue;
		cs_superblock sb;
		memcpy(&sb, i == 0 ? buf : tail + (off - tail_off), sizeof sb);
		if (!cs_sb_valid(&sb))
			continue;
		out[*n] = sb;
		where[*n] = off;
		(*n)++;
	}
	iso_aligned_free(buf);
	return rc;
}
