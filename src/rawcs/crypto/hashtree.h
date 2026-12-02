/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * hashtree.h
 *	  BLAKE3 as the tree it is: subtree chaining values, and the root they
 *	  reduce to.
 *
 * A BLAKE3 digest is the root of a binary tree over 1 KiB chunks. The chaining value (CV) of an
 * aligned power-of-two subtree is a 32-byte commitment to those bytes *at that offset* (the chunk
 * counter is hashed into every chunk), and the CVs of the sub-blocks that tile a buffer reduce,
 * by the same tree's parent rule, to the buffer's ordinary digest. That is how a reader verifies a
 * slice of a record against the record's one digest without hashing the rest (Bao; the chunk
 * store's sub-block table, plan 2055 mf13).
 *
 * A sub-block is `1 << shift` bytes, shift in [ISO_HASHTREE_MIN_SHIFT, ISO_HASHTREE_MAX_SHIFT];
 * the last one of a buffer may be short. Every function here is pure and thread-safe.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CRYPTO_HASHTREE_H
#define ISO_CRYPTO_HASHTREE_H

#include <stddef.h>
#include <stdint.h>

#include "crypto/hash.h"

#define ISO_HASHTREE_CV_LEN 32
/* 1 KiB is BLAKE3's chunk, the smallest subtree; 32 MiB is past the largest chunk record. */
#define ISO_HASHTREE_MIN_SHIFT 10u
#define ISO_HASHTREE_MAX_SHIFT 25u

typedef struct {
	uint8_t b[ISO_HASHTREE_CV_LEN];
} iso_hash_cv;

/* How many sub-blocks of `1 << shift` bytes tile `len` bytes (0 for 0). */
static inline uint64_t iso_hashtree_count(uint64_t len, unsigned shift)
{
	return (len + (1ULL << shift) - 1) >> shift;
}

void iso_hashtree_cv(const void *sub, size_t len, uint64_t index, unsigned shift,
		     iso_hash_cv *out);
void iso_hashtree_cvs(const void *buf, size_t len, unsigned shift, iso_hash_cv *cvs);
void iso_hashtree_root(const iso_hash_cv *cvs, uint64_t n, iso_hash *root);

#endif
