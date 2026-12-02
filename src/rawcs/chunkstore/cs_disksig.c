/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_disksig.c
 *	  What a disk already holds: the signatures of file systems, volume
 *	  managers, partition tables and both IntelliStream kinds, read so that
 *	  an init refuses to write over what it was not asked to erase.
 *
 * INTERFACE ROUTINES
 *		cs_disksig_scan			- read what a device holds, through an open cs_io
 *		cs_disksig_has			- whether a scan found a class of thing
 *		cs_disksig_describe		- the findings, in words
 *		cs_disksig_refusal		- the refusal an init makes over them
 *		cs_disksig_wipe			- zero the magic of what was found
 *
 * NOTES
 *	  `isod device init` and `isod mds init` each used to look only for their
 *	  own kind, so either erased the other's device, a file system, an LVM
 *	  physical volume or a ZFS pool member without being told to (#408, #409,
 *	  plan 28h). This file is the "what is on it" half of the fix; the claim
 *	  (O_EXCL, cs_io_sync.c) is the "is anyone using it" half, and the
 *	  configured-path check is isod's.
 *
 *	  Our own reader, not libblkid: a release binary may link only what
 *	  scripts/ldd-check.sh allows, libblkid is not on that list, and an init
 *	  needs a small fixed set. The offsets are libblkid's and the formats'
 *	  own, checked against images made by mkfs.ext4, mkfs.xfs, mkfs.btrfs,
 *	  mkswap, cryptsetup and sfdisk (`wipefs -n` names the same offsets); the
 *	  ZFS layout is OpenZFS's vdev_impl.h and vdev_label.c.
 *
 *	  Where each is looked for (offsets in bytes from the start, `size` is
 *	  the device's):
 *
 *		IntelliStream chunk	"ISOCHNK1" at 0, and at the last block for
 *					every block size from 4 KiB to 128 KiB
 *		IntelliStream metadata	"ISOVDEV1" at blocks 0, 1, total-2 and
 *					total-1 for every block size from 512 B to
 *					128 KiB (the label's own is not known yet)
 *		ext2/3/4		0xEF53 at 1080, a block size field <= 6
 *		XFS			"XFSB" at 0, a power-of-two block size
 *		btrfs			"_BHRfS_M" at 64 KiB, 64 MiB and 256 GiB, +64
 *		LVM2 PV			"LABELONE" and "LVM2 001" in sector 0-3
 *		ZFS			uberblock magic 0x00bab10c in the ring of each
 *					of the four 256 KiB labels: two at 0, two
 *					at the end of `size` aligned down to 256 KiB
 *		MD RAID			0.90 at the last 64 KiB boundary less 64 KiB,
 *					1.0 eight KiB from the end, 1.1 at 0, 1.2 at
 *					4 KiB
 *		LUKS1/2			"LUKS\xba\xbe" at 0; LUKS2's secondary header
 *					at 16 KiB .. 4 MiB
 *		swap			"SWAPSPACE2" (or a hibernation image) ten
 *					bytes before 4, 8, 16, 32 or 64 KiB
 *		GPT			"EFI PART" at 512 and 4096, and in the last
 *					512 or 4096 bytes
 *		MBR, boot sector	0x55AA at 510
 *		bcache			its 16-byte magic at 4096 + 24
 *		Ceph BlueStore		"bluestore block device\n" at 0
 *		f2fs			0xF2F52010 at 1 KiB into blocks 0 and 1 (4 KiB)
 *		ISO 9660		"CD001" at +1 of each 2 KiB sector 16..31
 *
 *	  Our kinds are read first, and a foreign magic inside the 512 bytes of
 *	  one of our superblocks or labels that checks out is not reported: both
 *	  are exactly 512 bytes with a crc32c in the last four, so a chunk
 *	  device's block 0 has a 1 in 65,536 chance of 0x55AA at 510. One whose
 *	  crc fails hides nothing: fdisk over a chunk device keeps our magic at 0
 *	  and puts its table at 446..511, breaking our crc. Past those 512 bytes a format
 *	  writes zeros, so a foreign magic there was put there since and is
 *	  reported (mkfs.ext4 over a chunk device leaves our magic at 0 and puts
 *	  its own at 1080, and the refusal names both).
 *
 *	  Every byte read is untrusted. The device is read as the first 512 KiB,
 *	  the last 768 KiB and, for the few places between, one aligned 8 KiB
 *	  window at a time. When one of the two big reads fails it is read again
 *	  4 KiB at a time, so a bad sector costs only the window around it; view() hands out a pointer only when the whole range
 *	  asked for lies inside the device and inside what was read, so a small
 *	  file cannot send an end-relative offset below zero. Fields from the
 *	  disk that size anything -- the LVM header's offset, the lengths in the
 *	  ZFS nvlist -- are checked against what holds them before use, and the
 *	  details shown to the operator keep printable ASCII only, so a label
 *	  cannot write escape sequences to a terminal.
 *
 *	  Deliberately left out: data with no signature (a disk an old cluster
 *	  used through a file system that has since been erased looks blank), the
 *	  ext backup superblocks, firmware RAID metadata (IMSM, DDF), VDO and
 *	  Stratis. A place a signature may sit that cannot be read is counted in
 *	  `unreadable`, and an init refuses it without --force: the init does not
 *	  write there, a pending sector is usually remapped on its next write, so
 *	  a disk with one bad sector over an ext4 superblock would otherwise be
 *	  formatted silently (review of plan 28h, F1). A read above a host-managed
 *	  zone's write pointer that the drive refuses holds nothing and is not
 *	  counted.
 *
 *	  A forced init zeroes what was found (cs_disksig_wipe), not more:
 *	  findings past CS_DISKSIG_MAX and places past CS_DISKSIG_MAX_AT are not
 *	  kept, so not zeroed. Neither bound is reached by any disk a real tool
 *	  made -- the most places one finding has is a ZFS member's four labels --
 *	  and our own superblock goes over the start either way.
 *
 *-------------------------------------------------------------------------
 */
#include "chunkstore/cs_disksig.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "chunkstore/cs_format.h"
#include "common/uuid.h"
#include "vdev/vdev_format.h"

#define KIB 1024ull
#define MIB (1024ull * KIB)
#define GIB (1024ull * MIB)

#define HEAD_BYTES (512 * KIB) /* both ZFS front labels, every front copy of ours */
#define TAIL_BYTES (768 * KIB) /* both ZFS back labels, even with the end not 256 KiB aligned */
#define WIN 4096u	       /* reads and wipes are whole aligned windows of this */
#define AUX_BYTES (2 * WIN)    /* one read between head and tail: up to WIN bytes asked for */

/* The struct size of a chunk superblock and of a metadata label: what a foreign magic found
 * inside one of ours is not reported for. */
#define OURS_BYTES 512u
#define MAX_OURS 32

#define ZFS_LABEL (256 * KIB)
#define ZFS_RING_OFF (128 * KIB)
#define ZFS_RING_BYTES (128 * KIB)
#define ZFS_PHYS_OFF (16 * KIB)
#define ZFS_PHYS_BYTES (112 * KIB)
#define ZFS_UB_MAGIC 0x00bab10cull
#define ZFS_UB_MIN 1024u /* an uberblock slot is 1 KiB or 1 << ashift, so 1 KiB steps find all */

#define MD_MAGIC 0xa92b4efcu

#define HEAD_WINS (HEAD_BYTES / WIN)
#define TAIL_WINS (TAIL_BYTES / WIN + 1) /* the tail need not start on a WIN boundary */

typedef struct {
	cs_io *io;
	uint64_t size;
	uint8_t *head;
	size_t head_len;
	bool head_ok[HEAD_WINS]; /* which WIN-sized windows of the head were read, from 0 */
	uint8_t *tail;
	uint64_t tail_off;
	bool tail_ok[TAIL_WINS]; /* the same for the tail, counted from tail_off */
	uint8_t *aux;
	cs_disksig_list *out;
	unsigned n_ours;
	uint64_t ours[MAX_OURS]; /* offsets of our superblocks and labels found */
} scan;

static uint16_t le16(const uint8_t *p) { return (uint16_t)(p[0] | p[1] << 8); }
static uint32_t le32(const uint8_t *p)
{
	return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}
static uint32_t be32(const uint8_t *p)
{
	return (uint32_t)p[3] | (uint32_t)p[2] << 8 | (uint32_t)p[1] << 16 | (uint32_t)p[0] << 24;
}
static uint64_t le64(const uint8_t *p) { return (uint64_t)le32(p) | (uint64_t)le32(p + 4) << 32; }
static uint64_t be64(const uint8_t *p) { return (uint64_t)be32(p) << 32 | (uint64_t)be32(p + 4); }
static uint16_t be16(const uint8_t *p) { return (uint16_t)(p[0] << 8 | p[1]); }

/*
 * read_or_empty
 *		Read `len` bytes at `off` into `buf`; false when they cannot be had.
 *
 * On a host-managed device what lies at or above a zone's write pointer is zeros and is not read
 * at all. ZBC lets a drive refuse such a read, and each refusal is a kernel I/O error line; nothing
 * can have been written there since the zone was last reset, so it holds no signature. The pointer
 * is asked first, zone by zone, never after a refusal (plan 3b-4-z7b, #1400): the format of a
 * fresh 64 MiB image used to make 194 refused reads on its way to the answer it has now. A zone
 * that answers no pointer is read as any other device is.
 */
static bool read_or_empty(scan *s, uint8_t *buf, size_t len, uint64_t off)
{
	if (s->io->zoned != CS_ZONED_HOST_MANAGED || !s->io->zone_bytes)
		return cs_io_read(s->io, buf, len, off) == ISO_OK;

	for (size_t at = 0; at < len;) {
		uint64_t here = off + at, wp = 0;
		size_t piece = (size_t)ISO_MIN((uint64_t)(len - at),
					       s->io->zone_bytes - here % s->io->zone_bytes);
		size_t below = piece;
		if (cs_io_zone_wp(s->io, here, &wp) == ISO_OK)
			below = here >= wp ? 0 : (size_t)ISO_MIN((uint64_t)piece, wp - here);
		if (below && cs_io_read(s->io, buf + at, below, here) != ISO_OK)
			return false;
		memset(buf + at + below, 0, piece - below);
		at += piece;
	}
	return true;
}

/*
 * read_region
 *		Read `len` bytes at `off` into `buf`, marking in `ok` which WIN windows of it were read.
 *
 * One read when the region is whole, which is the common case. When it fails, each window is
 * read on its own, so one bad sector costs the WIN bytes around it rather than every signature
 * in the region (the review of plan 28h found a single unreadable sector in the first 512 KiB
 * hiding an ext4 file system from the init that then erased it). The windows count from `off`,
 * the last one short when `len` is not a multiple of WIN.
 */
static void read_region(scan *s, uint8_t *buf, size_t len, uint64_t off, bool *ok)
{
	size_t wins = (len + WIN - 1) / WIN;
	/* Not on a host-managed device: a region that crosses a pointer is refused whole, and what
	 * it holds is read_or_empty's to ask, before any read. */
	bool whole = s->io->zoned != CS_ZONED_HOST_MANAGED && cs_io_read(s->io, buf, len, off) == ISO_OK;
	for (size_t i = 0; i < wins; i++) {
		size_t at = i * WIN;
		ok[i] = whole || read_or_empty(s, buf + at, ISO_MIN((size_t)WIN, len - at), off + at);
	}
}

/*
 * view
 *		Point at `len` bytes of the device at `off`, or return NULL.
 *
 * NULL when the range does not lie wholly inside the device, or when it could not be read (that
 * is counted). A range in the first HEAD_BYTES or the last TAIL_BYTES comes from what scan read
 * there; any other is read as whole aligned windows into the aux buffer, which the next view()
 * between them reuses, so a caller is done with one such pointer before asking for another.
 */
static const uint8_t *view(scan *s, uint64_t off, size_t len)
{
	if (len == 0 || off > s->size || len > s->size - off)
		return NULL;
	if (off + len <= s->head_len) {
		for (uint64_t w = off / WIN; w <= (off + len - 1) / WIN; w++)
			if (!s->head_ok[w]) {
				s->out->unreadable++;
				return NULL;
			}
		return s->head + off;
	}
	if (s->tail && off >= s->tail_off) {
		uint64_t rel = off - s->tail_off;
		for (uint64_t w = rel / WIN; w <= (rel + len - 1) / WIN; w++)
			if (!s->tail_ok[w]) {
				s->out->unreadable++;
				return NULL;
			}
		return s->tail + rel;
	}
	if (len > AUX_BYTES - WIN)
		return NULL;
	uint64_t w = off & ~(uint64_t)(WIN - 1);
	uint64_t end = (off + len + WIN - 1) & ~(uint64_t)(WIN - 1);
	if (end > s->size)
		end = s->size;
	if (!read_or_empty(s, s->aux, (size_t)(end - w), w)) {
		s->out->unreadable++;
		return NULL;
	}
	return s->aux + (off - w);
}

/* Whether [off, off + len) lies inside one of our own superblocks or labels found so far. */
static bool inside_ours(const scan *s, uint64_t off, uint64_t len)
{
	for (unsigned i = 0; i < s->n_ours; i++)
		if (off >= s->ours[i] && off + len <= s->ours[i] + OURS_BYTES)
			return true;
	return false;
}

static void note_ours(scan *s, uint64_t off)
{
	if (s->n_ours < MAX_OURS)
		s->ours[s->n_ours++] = off;
}

/*
 * add
 *		Record a finding whose magic is `mlen` bytes at `moff`; a wipe zeroes `len` at `off`.
 *
 * Returns NULL, recording nothing, for a foreign magic inside one of ours, or when the list is
 * full (counted in `dropped`).
 */
static cs_disksig *add(scan *s, cs_disksig_class cls, const char *type, uint64_t moff,
		       uint64_t mlen, uint64_t off, uint32_t len)
{
	if (cls == CS_DISKSIG_FOREIGN && inside_ours(s, moff, mlen))
		return NULL;
	if (s->out->n == CS_DISKSIG_MAX) {
		s->out->dropped++;
		return NULL;
	}
	cs_disksig *g = &s->out->sig[s->out->n++];
	memset(g, 0, sizeof *g);
	g->cls = cls;
	g->type = type;
	g->n_at = 1;
	g->at[0].off = off;
	g->at[0].len = len;
	return g;
}

/* One more place a finding's magic sits, kept in device order whatever order the scan found
 * them in; one already listed is not listed twice (a metadata label's copy 3 at one block size
 * is copy 2 at twice that, and the smaller size is tried first). */
static void add_at(cs_disksig *g, uint64_t off, uint32_t len)
{
	if (!g)
		return;
	for (unsigned i = 0; i < g->n_at; i++)
		if (g->at[i].off == off)
			return;
	if (g->n_at == CS_DISKSIG_MAX_AT)
		return;
	unsigned i = g->n_at++;
	for (; i > 0 && g->at[i - 1].off > off; i--)
		g->at[i] = g->at[i - 1];
	g->at[i].off = off;
	g->at[i].len = len;
}

/* Append to a detail, keeping it terminated whatever it is given. */
static void appendf(char *dst, size_t size, const char *fmt, ...) ISO_PRINTF(3, 4);
static void appendf(char *dst, size_t size, const char *fmt, ...)
{
	size_t n = strlen(dst);
	if (n + 1 >= size)
		return;
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(dst + n, size - n, fmt, ap);
	va_end(ap);
}

/*
 * text
 *		Copy up to `n` bytes of a name from the disk into `out`: printable ASCII only.
 *
 * Stops at the first NUL; trailing blanks (XFS and LVM pad with them) are dropped; any other
 * byte outside 0x20..0x7e, and a double quote or backslash, becomes '?', so what the disk calls
 * itself can neither end the quoting it is shown in nor reach a terminal as a control sequence.
 */
static void text(char *out, size_t outsz, const uint8_t *p, size_t n)
{
	size_t k = 0;
	for (size_t i = 0; i < n && p[i] && k + 1 < outsz; i++) {
		uint8_t c = p[i];
		out[k++] = (c >= 0x20 && c <= 0x7e && c != '"' && c != '\\') ? (char)c : '?';
	}
	while (k > 0 && out[k - 1] == ' ')
		k--;
	if (outsz)
		out[k] = '\0';
}

static void detail_uuid(cs_disksig *g, const uint8_t *b)
{
	static const uint8_t zero[ISO_UUID_LEN];
	if (!g || memcmp(b, zero, sizeof zero) == 0)
		return;
	iso_uuid u;
	char s[ISO_UUID_STR_LEN];
	memcpy(u.b, b, sizeof u.b);
	appendf(g->detail, sizeof g->detail, "%sUUID %s", g->detail[0] ? ", " : "",
		iso_uuid_format(s, &u));
}

static void detail_name(cs_disksig *g, const char *what, const uint8_t *p, size_t n)
{
	char t[64];
	if (!g)
		return;
	text(t, sizeof t, p, n);
	if (t[0])
		appendf(g->detail, sizeof g->detail, "%s%s \"%s\"", g->detail[0] ? ", " : "", what,
			t);
}

static void detail_ids(cs_disksig *g, const iso_uuid *dev, const iso_uuid *cluster)
{
	char d[ISO_UUID_STR_LEN], c[ISO_UUID_STR_LEN];
	snprintf(g->detail, sizeof g->detail, "device %s, cluster %s", iso_uuid_format(d, dev),
		 iso_uuid_format(c, cluster));
}

/* ------------------------------------------------------------------ our two kinds */

static void scan_chunk(scan *s)
{
	cs_disksig *g = NULL;
	bool valid = false, first = false;
	cs_superblock sb;

	/* Block 0, then the backup in the last block for every block size a chunk device may have:
	 * a device whose primary copy is damaged is still one. */
	for (uint64_t bs = 0; bs <= CS_MAX_BLOCK_SIZE; bs = bs ? bs << 1 : CS_MIN_BLOCK_SIZE) {
		uint64_t off = 0;
		if (bs) {
			if (s->size / bs < 2)
				continue;
			off = (s->size / bs - 1) * bs;
		}
		const uint8_t *p = view(s, off, sizeof sb);
		if (!p || !cs_magic_eq(p, CS_SB_MAGIC, 8))
			continue;
		cs_superblock c;
		memcpy(&c, p, sizeof c);
		bool ok = cs_sb_valid(&c);
		/* Only a copy that checks out hides a foreign magic inside it: fdisk over a chunk
		 * device keeps our magic at 0 and breaks our crc with its table at 446..511, and that
		 * table is somebody's partitions now (review of plan 28h, F2). */
		if (ok)
			note_ours(s, off);
		if (!g)
			g = add(s, CS_DISKSIG_CHUNK, "an IntelliStream chunk device", off, 8, off, 8);
		else
			add_at(g, off, 8);
		if (ok && !valid) {
			sb = c;
			valid = true;
		}
		if (off == 0 && ok)
			first = true;
	}
	if (!g)
		return;
	g->damaged = !first;
	if (valid)
		detail_ids(g, &sb.dev_uuid, &sb.cluster_uuid);
	else
		iso_strlcpy(g->detail, "no copy of its superblock checks out", sizeof g->detail);
}

static void scan_vdev(scan *s)
{
	cs_disksig *g = NULL;
	bool valid = false, first = false;
	vdev_label l;

	/* Copy 0 is at byte 0 whatever the block size; copies 1-3 are at blocks 1, total-2 and
	 * total-1 of the label's own block size, which is in the label, so every size is tried. */
	for (uint64_t bs = VDEV_MIN_BLOCK_SIZE; bs <= VDEV_MAX_BLOCK_SIZE; bs <<= 1) {
		uint64_t total = s->size / bs;
		if (total < VDEV_LABEL_COPIES)
			continue;
		for (unsigned c = 0; c < VDEV_LABEL_COPIES; c++) {
			if (c == 0 && bs != VDEV_MIN_BLOCK_SIZE)
				continue;
			uint64_t off = vdev_label_block(c, total) * bs;
			const uint8_t *p = view(s, off, sizeof l);
			if (!p || memcmp(p, VDEV_LABEL_MAGIC, 8) != 0)
				continue;
			vdev_label cp;
			memcpy(&cp, p, sizeof cp);
			bool ok = vdev_label_valid(&cp);
			if (ok) /* as in scan_chunk: only a copy that checks out hides anything */
				note_ours(s, off);
			if (!g)
				g = add(s, CS_DISKSIG_VDEV, "an IntelliStream metadata device", off, 8,
					off, 8);
			else
				add_at(g, off, 8);
			if (ok && !valid) {
				l = cp;
				valid = true;
			}
			if (off == 0 && ok)
				first = true;
		}
	}
	if (!g)
		return;
	g->damaged = !first;
	if (valid)
		detail_ids(g, &l.dev_uuid, &l.cluster_uuid);
	else
		iso_strlcpy(g->detail, "no copy of its label checks out", sizeof g->detail);
}

/* ------------------------------------------------------------------ file systems */

static void scan_ext(scan *s)
{
	/* The superblock is at 1024; s_magic at +0x38, s_log_block_size (block size 1 KiB << n,
	 * at most 64 KiB) at +0x18. The feature words tell ext2, ext3 (a journal) and ext4 apart
	 * the way libblkid does, closely enough to name it. */
	const uint8_t *p = view(s, 1024, 0x88);
	if (!p || le16(p + 0x38) != 0xEF53 || le32(p + 0x18) > 6)
		return;
	uint32_t compat = le32(p + 0x5C), incompat = le32(p + 0x60), ro = le32(p + 0x64);
	const char *type = (incompat & 0x0008) ? "an ext3/ext4 external journal"
			   : ((incompat & ~0x001Fu) || (ro & ~0x0007u)) ? "an ext4 file system"
			   : (compat & 0x0004)			       ? "an ext3 file system"
								       : "an ext2 file system";
	cs_disksig *g = add(s, CS_DISKSIG_FOREIGN, type, 1080, 2, 1080, 2);
	detail_uuid(g, p + 0x68);
	detail_name(g, "label", p + 0x78, 16);
}

static void scan_xfs(scan *s)
{
	const uint8_t *p = view(s, 0, 120);
	if (!p || memcmp(p, "XFSB", 4) != 0)
		return;
	uint32_t bs = be32(p + 4);
	if (bs < 512 || bs > 65536 || (bs & (bs - 1)))
		return;
	cs_disksig *g = add(s, CS_DISKSIG_FOREIGN, "an XFS file system", 0, 4, 0, 4);
	detail_uuid(g, p + 32);
	detail_name(g, "label", p + 108, 12);
}

static void scan_btrfs(scan *s)
{
	static const uint64_t at[] = { 64 * KIB, 64 * MIB, 256 * GIB };
	cs_disksig *g = NULL;
	for (unsigned i = 0; i < ISO_ARRAY_LEN(at); i++) {
		const uint8_t *p = view(s, at[i], 0x12b + 256);
		if (!p || memcmp(p + 64, "_BHRfS_M", 8) != 0)
			continue;
		if (!g) {
			g = add(s, CS_DISKSIG_FOREIGN, "a btrfs file system", at[i] + 64, 8,
				at[i] + 64, 8);
			detail_uuid(g, p + 32);
			detail_name(g, "label", p + 0x12b, 256);
		} else {
			add_at(g, at[i] + 64, 8);
		}
	}
}

static void scan_swap(scan *s)
{
	static const char *const magic[] = { "SWAPSPACE2", "SWAP-SPACE", "S1SUSPEND", "S2SUSPEND",
					     "ULSUSPEND",  "LINHIB0001" };
	for (uint64_t page = 4 * KIB; page <= 64 * KIB; page <<= 1) {
		const uint8_t *p = view(s, page - 10, 10);
		if (!p)
			continue;
		for (unsigned i = 0; i < ISO_ARRAY_LEN(magic); i++) {
			size_t n = strlen(magic[i]);
			if (memcmp(p, magic[i], n) != 0)
				continue;
			cs_disksig *g = add(s, CS_DISKSIG_FOREIGN, "a swap area", page - 10, n,
					    page - 10, (uint32_t)n);
			/* The version 1 header after the boot block: uuid at 1036, label at
			 * 1052. */
			const uint8_t *h = view(s, 1024, 44);
			if (h && i == 0) {
				detail_uuid(g, h + 12);
				detail_name(g, "label", h + 28, 16);
			}
			return;
		}
	}
}

/* ------------------------------------------------------------------ volume managers */

static void scan_lvm(scan *s)
{
	/* The label is in one of the first four 512-byte sectors: "LABELONE", then at +20 the
	 * offset of the PV header within the sector, then "LVM2 001" at +24; the PV header starts
	 * with the PV's 32-character UUID. */
	for (uint64_t sec = 0; sec < 4; sec++) {
		const uint8_t *p = view(s, sec * 512, 512);
		if (!p || memcmp(p, "LABELONE", 8) != 0 || memcmp(p + 24, "LVM2 001", 8) != 0)
			continue;
		cs_disksig *g = add(s, CS_DISKSIG_FOREIGN, "an LVM2 physical volume", sec * 512, 8,
				    sec * 512, 8);
		add_at(g, sec * 512 + 24, 8);
		uint32_t at = le32(p + 20);
		if (g && at <= 512 - 32) {
			char u[33];
			text(u, sizeof u, p + at, 32);
			if (strlen(u) == 32)
				appendf(g->detail, sizeof g->detail,
					"PV UUID %.6s-%.4s-%.4s-%.4s-%.4s-%.4s-%.6s", u, u + 6,
					u + 10, u + 14, u + 18, u + 22, u + 26);
		}
		return;
	}
}

/*
 * zfs_pool_name
 *		The pool's name from a label's packed nvlist, if it can be found within `n` bytes.
 *
 * The list is XDR (big-endian): a 4-byte header whose first byte is the encoding (1, XDR), the
 * list's version and flags, then pairs -- each its encoded size, decoded size, name (a length
 * and the bytes padded to 4), type, element count and value -- until a pair of size 0. The pool
 * name is the pair "name" of type 9 (DATA_TYPE_STRING). Every length is checked against the
 * pair that holds it and the pair against the buffer; at most 64 pairs are looked at.
 */
static void zfs_pool_name(const uint8_t *p, size_t n, char *out, size_t outsz)
{
	out[0] = '\0';
	if (n < 12 || p[0] != 1)
		return;
	size_t pos = 12;
	for (unsigned i = 0; i < 64 && n - pos >= 8; i++) {
		size_t esz = be32(p + pos);
		if (esz == 0 || esz < 24 || esz > n - pos)
			return;
		const uint8_t *q = p + pos;
		size_t nlen = be32(q + 8);
		if (nlen > esz - 12)
			return;
		size_t t = 12 + ((nlen + 3) & ~(size_t)3);
		if (t + 12 <= esz && nlen == 4 && memcmp(q + 12, "name", 4) == 0 &&
		    be32(q + t) == 9 && be32(q + t + 4) == 1) {
			size_t vlen = be32(q + t + 8);
			if (vlen <= esz - (t + 12))
				text(out, outsz, q + t + 12, vlen);
			return;
		}
		pos += esz;
	}
}

static void scan_zfs(scan *s)
{
	uint64_t psize = s->size & ~(ZFS_LABEL - 1);
	cs_disksig *g = NULL;
	for (unsigned l = 0; l < 4; l++) {
		uint64_t base;
		if (l < 2)
			base = l * ZFS_LABEL;
		else if (psize >= 4 * ZFS_LABEL)
			base = psize - (4 - l) * ZFS_LABEL;
		else
			continue;
		if (base + ZFS_LABEL > s->size)
			continue;
		uint64_t hit = 0;
		bool found = false;
		for (uint64_t slot = 0; slot < ZFS_RING_BYTES && !found; slot += ZFS_UB_MIN) {
			hit = base + ZFS_RING_OFF + slot;
			const uint8_t *p = view(s, hit, 8);
			found = p && (le64(p) == ZFS_UB_MAGIC || be64(p) == ZFS_UB_MAGIC);
		}
		if (!found)
			continue;
		if (g) {
			add_at(g, base, (uint32_t)ZFS_LABEL);
			continue;
		}
		g = add(s, CS_DISKSIG_FOREIGN, "a ZFS pool member", hit, 8, base,
			(uint32_t)ZFS_LABEL);
		const uint8_t *nv = view(s, base + ZFS_PHYS_OFF, ZFS_PHYS_BYTES);
		char name[64];
		if (g && nv) {
			zfs_pool_name(nv, ZFS_PHYS_BYTES, name, sizeof name);
			if (name[0])
				appendf(g->detail, sizeof g->detail, "pool \"%s\"", name);
		}
	}
	if (g)
		appendf(g->detail, sizeof g->detail, "%s%u of 4 labels", g->detail[0] ? ", " : "",
			g->n_at);
}

static void scan_md(scan *s)
{
	/* 1.1 at 0, 1.2 at 4 KiB and 1.0 near the end: a little-endian magic, then major version
	 * 1, the array's uuid at +16 and its name at +32. 0.90 is in the host's byte order, with
	 * major version 0. */
	struct {
		uint64_t off;
		const char *type;
	} v1[3] = {
		{ 0, "an MD RAID member (metadata 1.1)" },
		{ 4096, "an MD RAID member (metadata 1.2)" },
		{ UINT64_MAX, "an MD RAID member (metadata 1.0)" },
	};
	if (s->size >= 16 * 512)
		v1[2].off = (((s->size >> 9) - 16) & ~(uint64_t)7) << 9;
	for (unsigned i = 0; i < ISO_ARRAY_LEN(v1); i++) {
		const uint8_t *p = view(s, v1[i].off, 64);
		if (!p || le32(p) != MD_MAGIC || le32(p + 4) != 1)
			continue;
		cs_disksig *g =
			add(s, CS_DISKSIG_FOREIGN, v1[i].type, v1[i].off, 4, v1[i].off, 4);
		detail_name(g, "array", p + 32, 32);
		detail_uuid(g, p + 16);
	}
	if (s->size >= 128 * KIB) {
		uint64_t off = (s->size & ~(64 * KIB - 1)) - 64 * KIB;
		const uint8_t *p = view(s, off, 8);
		if (p && ((le32(p) == MD_MAGIC && le32(p + 4) == 0) ||
			  (be32(p) == MD_MAGIC && be32(p + 4) == 0)))
			add(s, CS_DISKSIG_FOREIGN, "an MD RAID member (metadata 0.90)", off, 4, off,
			    4);
	}
}

static void scan_luks(scan *s)
{
	static const uint64_t second[] = { 16 * KIB,  32 * KIB, 64 * KIB, 128 * KIB, 256 * KIB,
					   512 * KIB, 1 * MIB,  2 * MIB,  4 * MIB };
	cs_disksig *g = NULL;
	const uint8_t *p = view(s, 0, 208);
	if (p && memcmp(p, "LUKS\xba\xbe", 6) == 0) {
		uint16_t v = be16(p + 6);
		g = add(s, CS_DISKSIG_FOREIGN,
			v == 1	 ? "a LUKS1 encrypted volume"
			: v == 2 ? "a LUKS2 encrypted volume"
				 : "a LUKS encrypted volume",
			0, 6, 0, 6);
		detail_name(g, "UUID", p + 168, 40);
	}
	/* LUKS2 keeps a second header after the first, at the first header's size: one whose first
	 * is damaged is still an encrypted volume. */
	for (unsigned i = 0; i < ISO_ARRAY_LEN(second); i++) {
		p = view(s, second[i], 8);
		if (!p || memcmp(p, "SKUL\xba\xbe", 6) != 0 || be16(p + 6) != 2)
			continue;
		if (!g)
			g = add(s, CS_DISKSIG_FOREIGN, "a LUKS2 encrypted volume", second[i], 6,
				second[i], 6);
		else
			add_at(g, second[i], 6);
	}
}

static void scan_bcache(scan *s)
{
	static const uint8_t magic[16] = { 0xc6, 0x85, 0x73, 0xf6, 0x4e, 0x1a, 0x45, 0xca,
					   0x82, 0x65, 0xf5, 0x7f, 0x48, 0xba, 0x6d, 0x81 };
	const uint8_t *p = view(s, 4096 + 24, sizeof magic);
	if (p && memcmp(p, magic, sizeof magic) == 0)
		add(s, CS_DISKSIG_FOREIGN, "a bcache device", 4096 + 24, 16, 4096 + 24, 16);
}

static void scan_bluestore(scan *s)
{
	static const char magic[] = "bluestore block device\n";
	const uint8_t *p = view(s, 0, sizeof magic - 1 + 36);
	if (!p || memcmp(p, magic, sizeof magic - 1) != 0)
		return;
	cs_disksig *g = add(s, CS_DISKSIG_FOREIGN, "a Ceph BlueStore device", 0, sizeof magic - 1,
			    0, sizeof magic - 1);
	detail_name(g, "OSD", p + sizeof magic - 1, 36);
}

/*
 * scan_f2fs
 *		f2fs keeps two superblocks, 1 KiB into blocks 0 and 1 (4 KiB each), and mounts from
 *		either, so one overwritten leaves the other: both are reported and both wiped.
 *		Carried over from cs_sig.c's table, which the one scanner replaces as the refuser.
 */
static void scan_f2fs(scan *s)
{
	cs_disksig *g = NULL;
	for (uint64_t b = 0; b < 2; b++) {
		const uint8_t *p = view(s, b * 4096 + 1024, 4);
		if (!p || le32(p) != 0xF2F52010u)
			continue;
		if (!g)
			g = add(s, CS_DISKSIG_FOREIGN, "an f2fs file system", b * 4096 + 1024, 4,
				b * 4096 + 1024, 4);
		else
			add_at(g, b * 4096 + 1024, 4);
	}
}

/*
 * scan_iso9660
 *		An ISO 9660 volume: a volume descriptor per 2 KiB sector from sector 16, each with
 *		"CD001" at +1. The primary is the one a probe reads, the others (Joliet, the
 *		terminator) follow it, so the primary overwritten leaves the rest: every one found is
 *		reported and wiped. Carried over from cs_sig.c as scan_f2fs is.
 */
static void scan_iso9660(scan *s)
{
	cs_disksig *g = NULL;
	for (uint64_t sec = 16; sec < 32; sec++) {
		const uint8_t *p = view(s, sec * 2048 + 1, 5);
		if (!p || memcmp(p, "CD001", 5) != 0)
			continue;
		if (!g)
			g = add(s, CS_DISKSIG_FOREIGN, "an ISO 9660 file system", sec * 2048 + 1, 5,
				sec * 2048 + 1, 5);
		else
			add_at(g, sec * 2048 + 1, 5);
	}
}

/* ------------------------------------------------------------------ partition tables */

static void scan_gpt(scan *s)
{
	/* The header is in LBA 1 and its backup in the last LBA, for 512- and 4096-byte logical
	 * sectors: whichever the disk has, one of each pair is it. */
	cs_disksig *g = NULL;
	for (unsigned back = 0; back < 2; back++) {
		for (uint64_t sec = 512; sec <= 4096; sec *= 8) {
			if (back && s->size < 2 * sec)
				continue;
			uint64_t off = back ? s->size - sec : sec;
			const uint8_t *p = view(s, off, 8);
			if (!p || memcmp(p, "EFI PART", 8) != 0)
				continue;
			if (!g)
				g = add(s, CS_DISKSIG_FOREIGN, "a GPT partition table", off, 8, off,
					8);
			else
				add_at(g, off, 8);
		}
	}
}

static void scan_mbr(scan *s)
{
	const uint8_t *p = view(s, 0, 512);
	if (!p || p[510] != 0x55 || p[511] != 0xAA)
		return;
	/* Four entries of 16 bytes at 446: a boot flag of 0 or 0x80, the type at +4. A FAT or
	 * NTFS boot sector carries the same two bytes over boot code instead. */
	bool table = true, used = false, protective = false;
	for (unsigned i = 0; i < 4; i++) {
		const uint8_t *e = p + 446 + 16 * i;
		table = table && (e[0] == 0 || e[0] == 0x80);
		used = used || e[4] != 0;
		protective = protective || e[4] == 0xEE;
	}
	const char *type = !table || !used ? "a boot sector (FAT, exFAT, NTFS or a boot loader)"
			   : protective	   ? "a protective MBR (for GPT)"
					   : "an MBR partition table";
	add(s, CS_DISKSIG_FOREIGN, type, 510, 2, 510, 2);
}

/* ------------------------------------------------------------------ the interface */

/*
 * cs_disksig_scan
 *		Read what the device behind `io` holds into `out`.
 *
 * Reads only, through `io`, which the caller keeps; nothing is cached past the call. Our two
 * kinds come first so that a foreign magic inside one of their 512-byte structs is passed over
 * (see NOTES). Returns ISO_OK however much of the device could be read -- what could not is
 * counted in `out->unreadable` -- and ISO_ERR_NOMEM only when its buffers cannot be had.
 */
iso_err cs_disksig_scan(cs_io *io, cs_disksig_list *out)
{
	memset(out, 0, sizeof *out);
	scan s;
	memset(&s, 0, sizeof s);
	s.io = io;
	s.out = out;
	s.size = cs_io_size(io);
	s.head_len = (size_t)ISO_MIN(s.size, (uint64_t)HEAD_BYTES);
	s.tail_off = s.size;

	s.head = s.head_len ? aligned_alloc(WIN, (s.head_len + WIN - 1) & ~(size_t)(WIN - 1)) : NULL;
	s.aux = aligned_alloc(WIN, AUX_BYTES);
	if ((s.head_len && !s.head) || !s.aux) {
		free(s.head);
		free(s.aux);
		return ISO_ERR_NOMEM;
	}
	if (s.head_len)
		read_region(&s, s.head, s.head_len, 0, s.head_ok);
	/* The tail only where it reaches past the head: a small device is all head. */
	if (s.size > HEAD_BYTES) {
		uint64_t from = s.size > TAIL_BYTES ? s.size - TAIL_BYTES : 0;
		size_t len = (size_t)(s.size - from);
		s.tail = aligned_alloc(WIN, (len + WIN - 1) & ~(size_t)(WIN - 1));
		if (!s.tail) {
			free(s.head);
			free(s.aux);
			return ISO_ERR_NOMEM;
		}
		s.tail_off = from;
		read_region(&s, s.tail, len, from, s.tail_ok);
	}

	scan_chunk(&s);
	scan_vdev(&s);
	scan_ext(&s);
	scan_xfs(&s);
	scan_btrfs(&s);
	scan_lvm(&s);
	scan_zfs(&s);
	scan_md(&s);
	scan_luks(&s);
	scan_swap(&s);
	scan_bcache(&s);
	scan_bluestore(&s);
	scan_f2fs(&s);
	scan_iso9660(&s);
	scan_gpt(&s);
	scan_mbr(&s);

	free(s.head);
	free(s.tail);
	free(s.aux);
	return ISO_OK;
}

/*
 * cs_disksig_has
 *		Whether `l` holds a finding of class `cls`.
 */
bool cs_disksig_has(const cs_disksig_list *l, cs_disksig_class cls)
{
	for (unsigned i = 0; i < l->n; i++)
		if (l->sig[i].cls == cls)
			return true;
	return false;
}

/*
 * cs_disksig_describe
 *		Write the findings other than class `skip` into `buf` as one phrase.
 *
 * "an ext4 file system (UUID ..., label "data") and an MBR partition table": types joined with
 * commas and a final "and", each with its detail in parentheses. Always terminates `buf` when
 * `size` is not 0; returns the length the whole phrase needs, as snprintf does.
 */
size_t cs_disksig_describe(const cs_disksig_list *l, cs_disksig_class skip, char *buf, size_t size)
{
	unsigned want = 0, done = 0;
	for (unsigned i = 0; i < l->n; i++)
		want += l->sig[i].cls != skip;
	size_t n = 0;
	if (size)
		buf[0] = '\0';
	for (unsigned i = 0; i < l->n; i++) {
		const cs_disksig *g = &l->sig[i];
		if (g->cls == skip)
			continue;
		const char *sep = done == 0 ? "" : done + 1 == want ? " and " : ", ";
		int k = snprintf(n < size ? buf + n : NULL, n < size ? size - n : 0, "%s%s%s%s%s",
				 sep, g->type, g->detail[0] ? " (" : "", g->detail,
				 g->detail[0] ? ")" : "");
		if (k > 0)
			n += (size_t)k;
		done++;
	}
	if (l->dropped) {
		int k = snprintf(n < size ? buf + n : NULL, n < size ? size - n : 0,
				 ", and %u more", l->dropped);
		if (k > 0)
			n += (size_t)k;
	}
	return n;
}

/*
 * shell_word
 *		Copy `path` into `out` as one shell word: as it is when it needs no quoting, else in
 *		single quotes, so the override an operator pastes names the device the init was given.
 */
static void shell_word(char *out, size_t outsz, const char *path)
{
	bool plain = path[0] != '\0';
	for (const char *c = path; *c && plain; c++)
		plain = strchr("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789/._-+:@=,%",
			       *c) != NULL;
	if (plain) {
		snprintf(out, outsz, "%s", path);
		return;
	}
	size_t k = 0;
	if (k + 1 < outsz)
		out[k++] = '\'';
	for (const char *c = path; *c && k + 5 < outsz; c++) {
		if (*c == '\'') {
			memcpy(out + k, "'\\''", 4);
			k += 4;
		} else
			out[k++] = *c;
	}
	if (k + 1 < outsz)
		out[k++] = '\'';
	if (outsz)
		out[k] = '\0';
}

/*
 * cs_disksig_refusal
 *		Refuse an init of kind `mine` over what the scan found, or could not read.
 *
 * Refused, unless `force`: the other kind; anything foreign; the own kind when its first copy is
 * missing or does not check out (`damaged`), which is a device of our own that the init's own
 * probe -- cs_probe reads block 0 only -- does not see, so without this a chunk device whose
 * block 0 was lost but whose backup holds was formatted over (review of plan 28h, F2); and any
 * place a signature may sit that could not be read, since what it holds cannot be known (F1).
 * An intact own kind is not refused here: each init's probe refuses that first, in its own
 * words.
 *
 * Returns ISO_OK when `force` is set or nothing is refused, else ISO_ERR_EXISTS with the refusal
 * in `err`: what was found, the exact command that overrides it, and that nothing was written
 * (the refusal is made on the dry run, before the first write). The list of findings is cut
 * to what `errsize` leaves after the rest of the message, so the override is never the part
 * lost. `path` may be NULL; in a command it is quoted for the shell when it needs it.
 */
iso_err cs_disksig_refusal(const cs_disksig_list *l, cs_disksig_class mine, bool force,
			   const char *path, char *err, size_t errsize)
{
	bool other = false, foreign = false, own = false;
	for (unsigned i = 0; i < l->n; i++) {
		cs_disksig_class c = l->sig[i].cls;
		foreign = foreign || c == CS_DISKSIG_FOREIGN;
		other = other || (c != CS_DISKSIG_FOREIGN && c != mine);
		own = own || (c == mine && l->sig[i].damaged);
	}
	if (force || (!other && !foreign && !own && l->unreadable == 0))
		return ISO_OK;
	if (!err || errsize == 0)
		return ISO_ERR_EXISTS;

	const char *verb = mine == CS_DISKSIG_CHUNK ? "isod device init" : "isod mds init";
	const char *dev = path ? path : "this device";
	char arg[512];
	/* The placeholder is for the operator to replace, so it is not quoted as a word. */
	if (path)
		shell_word(arg, sizeof arg, path);
	else
		iso_strlcpy(arg, "<device>", sizeof arg);
	/* What is erased: the other kind's store when there is one, else this kind's own. */
	const char *store = (mine == CS_DISKSIG_CHUNK) != other ? "every chunk on it"
							       : "the metadata store on it";

	char head[600], tail[1400] = "";
	if (!other && !foreign && !own) {
		snprintf(head, sizeof head,
			 "%s could not be read at %u place%s where a signature may sit", dev,
			 l->unreadable, l->unreadable == 1 ? "" : "s");
		snprintf(tail, sizeof tail,
			 ", so `%s` cannot tell whether it holds anything (`smartctl -a %s` shows "
			 "the disk's health). If this is the disk you meant, `%s --force %s` writes "
			 "over it anyway.",
			 verb, arg, verb, arg);
	} else {
		snprintf(head, sizeof head, "%s holds ", dev);
		if (foreign)
			snprintf(tail, sizeof tail,
				 "; `%s` writes only over a blank disk or one of its own kind. Check "
				 "that this is the disk you meant (`lsblk -f %s`), then `%s --force "
				 "%s` erases it.",
				 verb, arg, verb, arg);
		else
			snprintf(tail, sizeof tail,
				 "%s, and `%s` would erase %s. If this is the disk you meant, `%s "
				 "--force %s` erases it.",
				 other ? "" : ", damaged where its first copy should be", verb, store,
				 verb, arg);
		if (l->unreadable)
			appendf(tail, sizeof tail,
				" %u place%s where a signature may sit could not be read either.",
				l->unreadable, l->unreadable == 1 ? "" : "s");
	}

	/* Every refusal here is made on the dry run, before the first write; say so, as the guard
	 * of `isod device init` has since plan 28h, 4086 (P1-26): an operator who sees a refusal
	 * wonders first what state the disk is in. */
	appendf(tail, sizeof tail, " Nothing was written.");

	/* The findings get what is left once the rest fits, cut with "..." when that is short. */
	char what[768] = "";
	if (other || foreign || own) {
		size_t fixed = strlen(head) + strlen(tail) + 1;
		size_t room = errsize > fixed ? errsize - fixed : 0;
		if (room > sizeof what - 1)
			room = sizeof what - 1;
		size_t need = cs_disksig_describe(l, own ? 0 : mine, what, room + 1);
		if (need > room && room >= 3)
			memcpy(what + room - 3, "...", 4);
	}
	snprintf(err, errsize, "%s%s%s", head, what, tail);
	return ISO_ERR_EXISTS;
}

/*
 * cs_disksig_wipe
 *		Zero the magic of every finding in `l` other than class `keep`.
 *
 * What `wipefs -a` does, for what scan found: each finding's ranges are zeroed by rewriting the
 * aligned windows holding them (read, zero, write; a window wholly inside a range is written
 * without the read). Nothing outside the ranges changes. The caller flushes. Returns the first
 * IO error, with what came before it written; ISO_ERR_NOMEM without a buffer.
 */
iso_err cs_disksig_wipe(cs_io *io, const cs_disksig_list *l, cs_disksig_class keep)
{
	uint64_t size = cs_io_size(io);
	uint8_t *buf = aligned_alloc(WIN, WIN);
	if (!buf)
		return ISO_ERR_NOMEM;
	iso_err rc = ISO_OK;
	for (unsigned i = 0; i < l->n && rc == ISO_OK; i++) {
		const cs_disksig *g = &l->sig[i];
		if (g->cls == keep)
			continue;
		for (unsigned a = 0; a < g->n_at && rc == ISO_OK; a++) {
			uint64_t pos = g->at[a].off;
			uint64_t stop = ISO_MIN(g->at[a].off + g->at[a].len, size);
			while (pos < stop && rc == ISO_OK) {
				uint64_t w = pos & ~(uint64_t)(WIN - 1);
				uint64_t wend = ISO_MIN(w + WIN, size);
				uint64_t end = ISO_MIN(stop, wend);
				size_t wl = (size_t)(wend - w);
				if (pos == w && end == wend)
					memset(buf, 0, wl);
				else if ((rc = cs_io_read(io, buf, wl, w)) == ISO_OK)
					memset(buf + (pos - w), 0, (size_t)(end - pos));
				if (rc == ISO_OK)
					rc = cs_io_write(io, buf, wl, w);
				pos = end;
			}
		}
	}
	free(buf);
	return rc;
}
