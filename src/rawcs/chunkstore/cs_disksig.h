/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_disksig.h
 *	  What a disk already holds: the signatures an init looks for before it
 *	  writes, and the refusal it makes on finding one.
 *
 * A finding is a type ("ext4", "LVM2 physical volume", "IntelliStream
 * metadata device", ...), a printable detail (a UUID, label or pool name, as
 * the disk spells it, unprintable bytes replaced) and the byte ranges of its
 * magic, which is what a forced init zeroes (cs_disksig_wipe). See
 * cs_disksig.c for which formats are known and where each is looked for, and
 * plan 28h (#408, #409) for why an init asks.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_DISKSIG_H
#define ISO_CHUNKSTORE_CS_DISKSIG_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "chunkstore/cs_io.h"
#include "common/util.h"

/* Which of the three things a finding is. The two IntelliStream kinds are told apart from the
 * rest because each init refuses its own kind in its own words (and only without --force), and the
 * other kind and anything foreign here. */
typedef enum {
	CS_DISKSIG_CHUNK = 1, /* an IntelliStream chunk device (`isod device init`) */
	CS_DISKSIG_VDEV,      /* an IntelliStream metadata device (`isod mds init`) */
	CS_DISKSIG_FOREIGN,   /* a file system, volume manager, partition table, ... */
} cs_disksig_class;

/* At most this many findings are kept; more are counted in `dropped`. A disk carrying more than
 * sixteen signatures is refused on the first sixteen as surely as on all of them. */
#define CS_DISKSIG_MAX 16

/* At most this many places a finding's magic sits (a ZFS member's four labels). */
#define CS_DISKSIG_MAX_AT 4

typedef struct {
	cs_disksig_class cls;
	const char *type;  /* static text: "an ext4 file system", "a GPT partition table", ... */
	char detail[112];  /* printable ASCII or empty: "UUID ..., label \"...\"" */
	/* Our two kinds only: the copy at the start of the device (a chunk device's block 0, a
	 * label's copy 0) is missing or does not check out, so the init's own probe does not see it
	 * and cs_disksig_refusal refuses it instead. */
	bool damaged;
	unsigned n_at;
	struct {
		uint64_t off; /* byte offset on the device */
		uint32_t len; /* bytes from there a wipe zeroes */
	} at[CS_DISKSIG_MAX_AT];
} cs_disksig;

typedef struct {
	unsigned n;
	cs_disksig sig[CS_DISKSIG_MAX];
	unsigned dropped;    /* findings past CS_DISKSIG_MAX */
	unsigned unreadable; /* places a signature may sit that could not be read: refused without
			      * --force, since what they hold cannot be known */
} cs_disksig_list;

/* Read what the device holds, through `io`. ISO_OK with an empty list is a blank disk (or one
 * holding nothing this file knows); an error only for a failed allocation. */
iso_err cs_disksig_scan(cs_io *io, cs_disksig_list *out);

/* Whether the list holds a finding of class `cls`. */
bool cs_disksig_has(const cs_disksig_list *l, cs_disksig_class cls);

/* "an ext4 file system (UUID ...) and an MBR partition table", leaving out class `skip` (0 for
 * none). Returns the length it would have written, as snprintf does. */
size_t cs_disksig_describe(const cs_disksig_list *l, cs_disksig_class skip, char *buf,
			   size_t size);

/* The refusal an init of kind `mine` makes over what `l` holds, in `err`: ISO_ERR_EXISTS when,
 * without `force`, it holds the other kind, anything foreign, its own kind damaged where the init's
 * probe looks, or places that could not be read; ISO_OK otherwise. */
iso_err cs_disksig_refusal(const cs_disksig_list *l, cs_disksig_class mine, bool force,
			   const char *path, char *err, size_t errsize);

/* Zero the magic of every finding in `l` other than class `keep`, so no tool takes the disk for
 * what it held once it has been formatted over. Not flushed. */
iso_err cs_disksig_wipe(cs_io *io, const cs_disksig_list *l, cs_disksig_class keep);

#endif /* ISO_CHUNKSTORE_CS_DISKSIG_H */
