/* SPDX-License-Identifier: AGPL-3.0-only */
/* What a known-answer check of a family of vector kernels found (section 26k, #181).
 *
 * The vector kernels -- GF(256) multiply-add under the erasure code, crc32c under every record
 * and page header, BLAKE3 under every segment, shard and object name -- are chosen at start by
 * what the CPU says it has, and until #181 they were checked against their scalar twins only on
 * the build machine. A node runs on the machine it is installed on. A CPU erratum, a hypervisor
 * that reports a feature it does not provide, or a kernel built wrong for one ISA would write
 * wrong parity or wrong hashes, and wrong hashes call good data corrupt everywhere.
 *
 * So each family is checked where it runs, before any thread starts: its candidates in the order
 * the dispatch prefers them, each against the reference over an input set that reaches every
 * vector loop and every tail, stopping at the first that agrees. A kernel that disagrees is never
 * used. The families fill this record; `isod` applies the choice and reports it.
 *
 * Plain data, and no function of its own: each family's check lives beside its kernels, where the
 * kernels' own internals are. */
#ifndef ISO_COMMON_KCHECK_H
#define ISO_COMMON_KCHECK_H

#include <stdbool.h>
#include <stdint.h>

#define ISO_KCHECK_MAX 8
#define ISO_KCHECK_NAME_LEN 16

typedef struct {
	char family[ISO_KCHECK_NAME_LEN];    /* "gf256", "crc32c", "blake3" */
	char reference[ISO_KCHECK_NAME_LEN]; /* what the others are held to: "scalar", ... */
	char preferred[ISO_KCHECK_NAME_LEN]; /* what the dispatch would use unchecked */
	char chosen[ISO_KCHECK_NAME_LEN];    /* what it uses: the first that agreed */
	unsigned chosen_index;               /* in the candidate table the check was given */
	unsigned n_checked;                  /* candidates run, the failed ones included */
	unsigned n_failed;
	char failed[ISO_KCHECK_MAX][ISO_KCHECK_NAME_LEN];
	/* The first disagreement, in words: which kernel, on which input. */
	char why[256];
	/* The reference itself disagreed with its published answers (crc32c's RFC 3720 vectors,
	 * BLAKE3's official ones): nothing in the family can be trusted, and a node must not
	 * start on this CPU. Never set for GF(256), whose reference is the definition. */
	bool reference_failed;
	uint64_t ns; /* how long the check took */
} iso_kcheck;

#endif /* ISO_COMMON_KCHECK_H */
