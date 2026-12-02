/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_sig.h
 *	  What else a device holds: the signatures a format looks for before it
 *	  erases (plan 28h, 4086, step 1; P1-26).
 *
 * INTERFACE ROUTINES
 *	  cs_sig_find		the first foreign signature in a device's first and
 *				last MiB, read through the descriptor that will write
 *	  cs_sig_wipe		zero every signature cs_sig_find sees, as a forced
 *				format must before it writes its own
 *	  cs_sig_superblocks	the valid chunk-device superblocks, block 0's and
 *				the backups', so a forced format can ask about each
 *
 * NOTES
 *	  The offsets are the ones the real tools write, measured on this host with
 *	  mkfs.ext4, mkfs.xfs, mkfs.btrfs, mkswap, sfdisk, cryptsetup, mkfs.f2fs and
 *	  genisoimage (the unit test's table says which tool each came from), and
 *	  not ones remembered; ZFS's and Ceph BlueStore's come from their sources
 *	  (vdev_label.c, bluestore_bdev_label_t), as neither tool is on this host.  A hit is a
 *	  reason to ask, never proof: `--force` erases a foreign signature, and the
 *	  message names what was found and where so the operator can look first.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CS_SIG_H
#define ISO_CS_SIG_H

#include <stdbool.h>
#include <stdint.h>

#include "chunkstore/cs_format.h"
#include "chunkstore/cs_io.h"
#include "common/util.h"

/* What to look for besides the foreign formats every caller refuses. */
#define CS_SIG_CHUNK_DEVICE 0x01u /* a chunk device's superblock is foreign (`isod mds init`) */
#define CS_SIG_VDEV	    0x02u /* a metadata vdev's label is foreign (`isod device init`) */
#define CS_SIG_CHUNK_BACKUP 0x04u /* a chunk device's backup superblock at the end: one whose
				     * front block is damaged is still a device of ours */

typedef struct {
	const char *what; /* "an ext4 filesystem": a phrase to put after "holds" */
	uint64_t off;	  /* the byte offset of the magic that said so */
	size_t len;	  /* and its length: what cs_sig_wipe zeroes (a ZFS ring, a LUKS2
			   * header pair: more than the magic) */
	unsigned ours;	  /* CS_SIG_VDEV or CS_SIG_CHUNK_DEVICE for one of this product's, else 0 */
} cs_sig_hit;

/*
 * cs_sig_find
 *	  Look at the first and the last MiB of `io` for a partition table, a
 *	  filesystem, a volume manager's or a RAID's label, swap, or (per `flags`)
 *	  this product's other device format.
 *
 *	  Sets *found and fills *hit with the first one in the order the source
 *	  lists them (the most specific first: a GPT before the protective MBR in
 *	  front of it).  Returns ISO_OK whether or not one was found; a read error
 *	  is returned as itself, and a caller must treat it as a refusal -- a disk
 *	  that cannot be read cannot be shown to be empty.
 */
iso_err cs_sig_find(cs_io *io, unsigned flags, cs_sig_hit *hit, bool *found);

/* More than any device holds: a vdev's four labels, a GPT's two headers, an MBR, a filesystem,
 * a ZFS vdev's four uberblock rings (one hit each), an ISO 9660's volume descriptors. */
#define CS_SIG_WIPE_MAX 32

/*
 * cs_sig_wipe
 *	  Zero the magic of every signature cs_sig_find(io, flags) sees, one at a time, until it
 *	  sees none, as wipefs and the mkfs tools do: a forced format over a device must leave
 *	  nothing a probe recognises, or the old format answers for it later -- a metadata vdev
 *	  opens from its two back labels alone, which a chunk format did not overwrite (#485).
 *	  `*wiped` counts the magics zeroed.  Returns a read or write error as itself, and
 *	  ISO_ERR_IO when a signature is still there after CS_SIG_WIPE_MAX.  Durable only after
 *	  the caller's flush.
 */
iso_err cs_sig_wipe(cs_io *io, unsigned flags, unsigned *wiped);

/* Where a chunk device's superblock can be: block 0, and one backup place per block size a
 * format can choose (the powers of two from CS_MIN_BLOCK_SIZE to CS_MAX_BLOCK_SIZE). */
#define CS_SIG_SB_MAX 7

/*
 * cs_sig_superblocks
 *	  The valid chunk-device superblocks on `io` (cs_sb_valid: magic, version, CRC) and the
 *	  byte offset of each in `where`: block 0 first, then the backup copy cs_format_io puts in
 *	  the last whole block, looked for at every block size.  A forced format asks about each,
 *	  not only block 0's: a device of this cluster whose first block was zeroed or written
 *	  over is still one, and its backup says which (plan 28h, 4086).  A host-managed device
 *	  keeps its backup at the end of its conventional area, so only its block 0 is found.
 *	  Returns a read error as itself, with *n at what was found before it.
 */
iso_err cs_sig_superblocks(cs_io *io, cs_superblock out[CS_SIG_SB_MAX],
			   uint64_t where[CS_SIG_SB_MAX], unsigned *n);

#endif /* ISO_CS_SIG_H */
