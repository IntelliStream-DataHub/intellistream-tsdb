/* SPDX-License-Identifier: AGPL-3.0-only */
/* CRC-32C (Castagnoli, polynomial 0x1EDC6F41 / reflected 0x82F63B78).
 *
 * Used for structure headers on disk and in the isokv page header, where the job is to catch a
 * torn or scrambled *header* cheaply. Payload integrity is BLAKE3's job everywhere.
 */
#ifndef ISO_COMMON_CRC32C_H
#define ISO_COMMON_CRC32C_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/kcheck.h"

/* Running CRC: pass 0 for the first call and the previous return value afterwards.
 * Dispatches to the SSE4.2 kernel when available (it always is at -march=x86-64-v2, unless
 * ISO_CPU_DISABLE masks it out) and to the table otherwise. */
uint32_t iso_crc32c(uint32_t crc, const void *buf, size_t len);

/* One-shot over a whole buffer. */
static inline uint32_t iso_crc32c_buf(const void *buf, size_t len)
{
	return iso_crc32c(0, buf, len);
}

/* The two implementations, exposed for the equality test and for bench_crc32c. */
uint32_t iso_crc32c_sw(uint32_t crc, const void *buf, size_t len);
uint32_t iso_crc32c_hw(uint32_t crc, const void *buf, size_t len);

/* Name of the kernel iso_crc32c() currently dispatches to ("sse42" or "table"). */
const char *iso_crc32c_impl(void);

/* ------------------------------------------------------------------ the check where it runs
 *
 * Section 26k, #181: the kernel the dispatch picks is checked on the machine it runs on, before a
 * node starts, and one that disagrees is never used. */

typedef struct {
	const char *name;
	uint32_t (*fn)(uint32_t crc, const void *buf, size_t len);
	bool available;
} iso_crc32c_kernel;

#define ISO_CRC32C_MAX_KERNELS 2

/* The kernels this CPU can run, preferred first, the table last. Returns how many. */
size_t iso_crc32c_ladder(iso_crc32c_kernel *out);

/* `k[n-1]` is the reference -- the ladder puts the table last -- and is held to the RFC 3720
 * vectors first: one that fails them sets `reference_failed`, and nothing else is checked. Then
 * `k[0..n-1)` in order, each against the same vectors and against the reference over every length
 * from 0 to 257 at each of eight alignments, 64 KiB + 3 at an unaligned address, and a running CRC
 * carried across a split, stopping at the first that agrees. `chosen_index` is `n - 1`, the
 * reference, when none does. Switches nothing. */
void iso_crc32c_check(const iso_crc32c_kernel *k, size_t n, iso_kcheck *out);

/* Dispatch to `k` from now on; NULL is the table. Before any thread. */
void iso_crc32c_use(const iso_crc32c_kernel *k);

/* Compute the crc of a structure whose trailing u32 is the crc field itself: the field is
 * excluded from the covered range. `len` is the full structure size. */
static inline uint32_t iso_crc32c_hdr(const void *hdr, size_t len)
{
	return iso_crc32c(0, hdr, len - sizeof(uint32_t));
}

#endif /* ISO_COMMON_CRC32C_H */
