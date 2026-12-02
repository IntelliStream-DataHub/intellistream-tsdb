/* SPDX-License-Identifier: AGPL-3.0-only */
/* The data path's large buffers, recycled by size under a cap (plan 17i-6c).
 *
 * A segment's raw bytes, its encoding, a shard on its way to a device or back, a decoded segment:
 * buffers of a few MiB, made and freed thousands of times a second, often on different threads
 * (an encoding is made on a compute thread and freed on a client loop). Left to glibc they sit in
 * some 27 per-thread arenas, which give memory back only from their tops -- 45-55% of a node's
 * resident memory was free memory glibc kept, measured -- or, with the mmap threshold pinned low,
 * every one is mapped, faulted in page by page and unmapped again, which cost a quarter of GET
 * throughput. This module keeps freed buffers on a free list per size class, shared by every
 * thread, up to a byte cap for the whole process, and gives the rest straight back to the kernel:
 * a reused buffer is never faulted in, an unused one is never kept.
 *
 * One rule: what `iso_bigbuf_alloc` (or `zalloc`, `memdup`) made, `iso_bigbuf_free` gives back --
 * never `free`, and nothing `malloc` made goes to `iso_bigbuf_free`. Each buffer carries a header
 * that says whose it is, and a free that finds anything else aborts naming the mistake. A second
 * free is caught that way only while the buffer is still on its list: once it has been handed out
 * again the second free is accepted, as `malloc` accepts one, and once it has gone back to the
 * kernel its header went with it, so the second free faults. The header is no registry.
 *
 *  - Under ISO_BIGBUF_MIN a request is `malloc`'d behind the same header, so a caller that sizes
 *    from the wire does not have to ask which path it is on.
 *  - Between ISO_BIGBUF_MIN and ISO_BIGBUF_MAX, 37 classes, four for every doubling: a buffer is
 *    at most a quarter larger than asked, its first byte is page-aligned, and the pages it does
 *    not touch are never resident.
 *  - Over ISO_BIGBUF_MAX a request is mapped and unmapped and never kept.
 *
 * Contents: `iso_bigbuf_alloc` promises nothing -- a reused buffer holds whatever its last user
 * left there, and debug builds fill it with 0xA5 so a caller that leans on zero finds out at once.
 * `iso_bigbuf_zalloc` zeroes what is asked for (and skips that on a buffer fresh from the kernel).
 *
 * Threads: any thread may allocate and any thread may free, including a buffer another thread
 * made. Each class's list has a mutex held for a push or a pop and never across a system call.
 */
#ifndef ISO_COMMON_BIGBUF_H
#define ISO_COMMON_BIGBUF_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/util.h"

#define ISO_BIGBUF_MIN ((size_t)128 << 10) /* the smallest request a class serves */
#define ISO_BIGBUF_MAX ((size_t)64 << 20)  /* the largest */
#define ISO_BIGBUF_CLASSES 37u

/* What `iso_bigbuf_class_of` answers for the two paths that are not a class. */
#define ISO_BIGBUF_SMALL 0xfffffffeu
#define ISO_BIGBUF_LARGE 0xffffffffu

/* A buffer that sat in its list for the whole of this long is given back (plan 17i-6c, (c)). */
#define ISO_BIGBUF_IDLE_NS 1000000000ull

/* What the process's pool keeps until the node says otherwise: tools and tests that never
 * configure it. */
#define ISO_BIGBUF_DEFAULT_LIMIT ((uint64_t)64 << 20)

typedef struct iso_bigbuf_pool iso_bigbuf_pool;

typedef struct {
	uint64_t limit;          /* the cap on `held` */
	uint64_t held;           /* bytes on the free lists now */
	uint64_t held_max;       /* the most ever on them at once */
	uint64_t in_use;         /* bytes handed out (classes and large) and not yet freed */
	uint64_t hits;           /* requests served from a list */
	uint64_t misses;         /* requests that needed a new mapping (classes and large) */
	uint64_t returned_cap;   /* bytes given back at a free that would have passed the cap */
	uint64_t returned_idle;  /* bytes given back for sitting unused a whole interval */
	uint64_t returned_large; /* bytes of large buffers, which are never kept */
} iso_bigbuf_stats;

/* ------------------------------------------------------------------ the classes */

/* The class a request of `n` bytes is served from, or ISO_BIGBUF_SMALL / ISO_BIGBUF_LARGE. */
unsigned iso_bigbuf_class_of(size_t n);

/* How many bytes a buffer of class `cls` has. */
size_t iso_bigbuf_class_bytes(unsigned cls);

/* ------------------------------------------------------------------ pools
 *
 * The node uses one pool, the process's (below). An instance of its own is for a test, which
 * needs figures no other test in the same process moves. A pool is freed only once every buffer it
 * handed out is back: a buffer's header points at its pool. */

iso_bigbuf_pool *iso_bigbuf_pool_new(uint64_t limit);
void iso_bigbuf_pool_free(iso_bigbuf_pool *p);

void *iso_bigbuf_pool_alloc(iso_bigbuf_pool *p, size_t n) ISO_MALLOC_LIKE;
void *iso_bigbuf_pool_zalloc(iso_bigbuf_pool *p, size_t n) ISO_MALLOC_LIKE;

/* A new cap. Takes effect at the next free: what is held over it now stays until it is used or
 * sits out an interval. */
void iso_bigbuf_pool_set_limit(iso_bigbuf_pool *p, uint64_t limit);

/* End an interval: give back every buffer that stayed on its list since the previous call, taken
 * from the end of the list that was used longest ago. Returns the bytes given back. */
uint64_t iso_bigbuf_pool_release_idle(iso_bigbuf_pool *p);

/* `release_idle` once at least ISO_BIGBUF_IDLE_NS has passed since the last one: what the node's
 * tick calls, as often as it likes. The first call only starts the clock. True when it released. */
bool iso_bigbuf_pool_tick(iso_bigbuf_pool *p, uint64_t now_ns);

/* Give back everything held. */
void iso_bigbuf_pool_trim(iso_bigbuf_pool *p);

void iso_bigbuf_pool_stat(const iso_bigbuf_pool *p, iso_bigbuf_stats *out);

/* ------------------------------------------------------------------ the process's pool */

iso_bigbuf_pool *iso_bigbuf_default(void);

void *iso_bigbuf_alloc(size_t n) ISO_MALLOC_LIKE;
void *iso_bigbuf_zalloc(size_t n) ISO_MALLOC_LIKE;
void *iso_bigbuf_memdup(const void *src, size_t n) ISO_MALLOC_LIKE;

/* Give a buffer back to the pool that made it, whichever that is. NULL does nothing. */
void iso_bigbuf_free(void *p);

/* The bytes a buffer really has, at least what was asked for. */
size_t iso_bigbuf_usable(const void *p);

void iso_bigbuf_set_limit(uint64_t limit);
bool iso_bigbuf_tick(uint64_t now_ns);
void iso_bigbuf_stat(iso_bigbuf_stats *out);

/* ------------------------------------------------------------------ sizing */

/* `node.buffer_pool = auto` (plan 17i-6c): 32 MiB for each loop that serves clients (`loops`, or
 * one when there are none), at least 64 MiB, at most a thirty-second of `mem_bytes` (0: unknown,
 * no ceiling). */
uint64_t iso_bigbuf_auto_limit(unsigned loops, uint64_t mem_bytes);

#endif /* ISO_COMMON_BIGBUF_H */
