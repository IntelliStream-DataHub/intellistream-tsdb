/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * hashtree.c
 *	  BLAKE3 subtree chaining values, and their reduction to the digest.
 *
 * INTERFACE ROUTINES
 *		iso_hashtree_cv		- the CV of one sub-block, at its own offset
 *		iso_hashtree_cvs	- the CVs of every sub-block of a buffer
 *		iso_hashtree_root	- reduce a buffer's sub-block CVs to its digest
 *
 * NOTES
 *	  BLAKE3 splits an input of more than one chunk into a left subtree holding the largest
 *	  power-of-two number of chunks that leaves at least one byte for the right, recursively,
 *	  and joins two children with a PARENT compression; the topmost join also carries ROOT, and
 *	  its first 32 output bytes are the digest. With sub-blocks of `S = 2^shift` bytes (S at least
 *	  one chunk), every full sub-block at a multiple of S is a node of that tree, and so is the
 *	  short last one, because each split point of an input longer than S is itself a multiple of
 *	  S. In sub-block units the split rule is the same: the left part of n sub-blocks is the
 *	  largest power of two below n. So `iso_hashtree_root` rebuilds exactly the nodes above the
 *	  sub-blocks, n - 1 compressions, and lands on the ordinary digest -- the unit suite checks
 *	  it against `iso_hash_buf` at the lengths where a tree-shape or ROOT-flag mistake would show.
 *
 *	  A sub-block's CV is computed with the reference implementation's own wide-subtree kernel
 *	  (`blake3_compress_subtree_wide`: the SIMD path `blake3_hasher_update` takes), at the chunk
 *	  counter of the sub-block's offset, and the CVs it returns are condensed pairwise with
 *	  PARENT compressions, which is what the reference does before its last join. Nothing here
 *	  sets ROOT except the last join of `iso_hashtree_root`: a sub-block's CV is never a digest,
 *	  so a single-sub-block buffer has no table and is checked by its digest alone (the caller's
 *	  rule; `iso_hashtree_root` refuses n < 2).
 *
 *	  Unkeyed only: the key words are BLAKE3's IV, as `iso_hash_buf` uses.
 *
 *-------------------------------------------------------------------------
 */
#include "crypto/hashtree.h"

#include <string.h>

#include "blake3/blake3_impl.h"
#include "common/log.h"
#include "common/util.h"

ISO_STATIC_ASSERT(ISO_HASHTREE_CV_LEN == BLAKE3_OUT_LEN, "a CV is one BLAKE3 output");

/* Join two child CVs into their parent's CV; with ROOT, the result is the digest. */
static void join(const uint8_t left[32], const uint8_t right[32], uint8_t flags, uint8_t out[32])
{
	uint8_t block[BLAKE3_BLOCK_LEN];
	uint32_t cv[8];
	memcpy(block, left, 32);
	memcpy(block + 32, right, 32);
	memcpy(cv, IV, sizeof cv);
	blake3_compress_in_place(cv, block, BLAKE3_BLOCK_LEN, 0, (uint8_t)(PARENT | flags));
	store_cv_words(out, cv);
}

/*
 * iso_hashtree_cv
 *		The chaining value of sub-block `index` of a buffer cut at `1 << shift`.
 *
 * `sub` holds that sub-block's `len` bytes: exactly `1 << shift`, or fewer for the last one (and
 * at least one). The CV commits to the bytes and to their offset `index << shift`.
 */
void iso_hashtree_cv(const void *sub, size_t len, uint64_t index, unsigned shift,
		     iso_hash_cv *out)
{
	ISO_ASSERT(shift >= ISO_HASHTREE_MIN_SHIFT && shift <= ISO_HASHTREE_MAX_SHIFT);
	ISO_ASSERT(len > 0 && len <= (1ULL << shift));
	uint64_t counter = (index << shift) / BLAKE3_CHUNK_LEN;

	/* The kernel returns up to twice the SIMD degree of CVs, which the reference sizes as
	 * MAX_SIMD_DEGREE_OR_2 outputs. */
	uint8_t cvs[MAX_SIMD_DEGREE_OR_2 * BLAKE3_OUT_LEN];
	size_t n = blake3_compress_subtree_wide(sub, len, IV, counter, 0, cvs, false);
	while (n > 1) {
		size_t m = 0;
		for (size_t i = 0; i + 1 < n; i += 2, m++)
			join(cvs + i * 32, cvs + (i + 1) * 32, 0, cvs + m * 32);
		if (n & 1) {
			memmove(cvs + m * 32, cvs + (n - 1) * 32, 32);
			m++;
		}
		n = m;
	}
	memcpy(out->b, cvs, 32);
}

/*
 * iso_hashtree_cvs
 *		The CVs of every sub-block of `buf`, into `cvs` (iso_hashtree_count(len, shift) of them).
 */
void iso_hashtree_cvs(const void *buf, size_t len, unsigned shift, iso_hash_cv *cvs)
{
	const uint8_t *p = buf;
	size_t sub = (size_t)1 << shift;
	for (uint64_t i = 0; (size_t)i * sub < len; i++) {
		size_t off = (size_t)i * sub;
		iso_hashtree_cv(p + off, ISO_MIN(sub, len - off), i, shift, &cvs[i]);
	}
}

/* The CV of the node over cvs[0..n), n >= 1, below the root. */
static void node(const iso_hash_cv *cvs, uint64_t n, uint8_t out[32])
{
	if (n == 1) {
		memcpy(out, cvs[0].b, 32);
		return;
	}
	uint64_t p = round_down_to_power_of_2(n - 1);
	uint8_t l[32], r[32];
	node(cvs, p, l);
	node(cvs + p, n - p, r);
	join(l, r, 0, out);
}

/*
 * iso_hashtree_root
 *		Reduce the CVs of a buffer's `n` sub-blocks (n >= 2) to the buffer's BLAKE3 digest.
 *
 * Equal to `iso_hash_buf` of the buffer when every CV is right; anything else -- a CV from
 * another buffer or offset, two swapped, one missing -- gives another digest, short of a BLAKE3
 * collision. Costs n - 1 compressions and a recursion log2(n) deep.
 */
void iso_hashtree_root(const iso_hash_cv *cvs, uint64_t n, iso_hash *root)
{
	ISO_ASSERT(n >= 2);
	uint64_t p = round_down_to_power_of_2(n - 1);
	uint8_t l[32], r[32];
	node(cvs, p, l);
	node(cvs + p, n - p, r);
	join(l, r, ROOT, root->b);
}
