/* SPDX-License-Identifier: AGPL-3.0-only */
/* The data path's large buffers, recycled by size under a cap. See bigbuf.h and plan 17i-6c. */
#include "common/bigbuf.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#include "common/log.h"

/* Under AddressSanitizer a buffer is the sanitizer's own memory rather than a mapping, so that
 * LeakSanitizer sees one nobody gave back and an overflow past it lands in a redzone; and what sits
 * in a list is poisoned whole, so a use after free into the pool is a report and not a silent read
 * of the next user's bytes. Every other build maps and unmaps, which is what the node runs. */
#if defined(__SANITIZE_ADDRESS__)
#define BB_ASAN 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define BB_ASAN 1
#endif
#endif
#ifndef BB_ASAN
#define BB_ASAN 0
#endif

#if BB_ASAN
#include <sanitizer/asan_interface.h>
#define BB_POISON(p, n) ASAN_POISON_MEMORY_REGION((p), (n))
#define BB_UNPOISON(p, n) ASAN_UNPOISON_MEMORY_REGION((p), (n))
#else
#define BB_POISON(p, n) ((void)(p), (void)(n))
#define BB_UNPOISON(p, n) ((void)(p), (void)(n))
#endif

/* A class or large buffer is one mapping: a page in front, whose last 64 bytes are the header,
 * then the caller's bytes, page-aligned. A small one is `malloc`'d with the header in front. */
#define BB_FRONT ((size_t)4096)

#define BB_MIN_SHIFT 17u /* ISO_BIGBUF_MIN is 1 << 17 */
#define BB_STEPS 4u      /* classes per doubling */

#define BB_LIVE 0x764c667562676962ull /* "bigbufLv": handed out */
#define BB_KEPT 0x704b667562676962ull /* "bigbufKp": on a free list */

typedef struct bb_hdr {
	uint64_t magic;
	iso_bigbuf_pool *pool;
	struct bb_hdr *next, *prev; /* on a free list; `next` also chains a batch being dropped */
	uint64_t map_len;           /* the whole mapping, front page included; 0 when small */
	uint32_t cls;               /* a class, ISO_BIGBUF_SMALL or ISO_BIGBUF_LARGE */
	uint32_t fresh;             /* never handed out since it was mapped: its pages are zero */
	uint64_t asked;             /* what the request it serves asked for */
	uint64_t spare;
} bb_hdr;

ISO_STATIC_ASSERT(sizeof(bb_hdr) == 64, "a header is one cache line and keeps 16-byte alignment");

typedef struct {
	pthread_mutex_t lock;
	bb_hdr *head, *tail; /* head: freed most recently; tail: has waited longest */
	uint32_t len;
	uint32_t low; /* the fewest on the list since the last idle release */
} bb_class;

struct iso_bigbuf_pool {
	bb_class cls[ISO_BIGBUF_CLASSES];
	_Atomic uint64_t limit;
	_Atomic uint64_t held;
	_Atomic uint64_t held_max;
	_Atomic uint64_t in_use;
	_Atomic uint64_t hits;
	_Atomic uint64_t misses;
	_Atomic uint64_t ret_cap;
	_Atomic uint64_t ret_idle;
	_Atomic uint64_t ret_large;
	_Atomic uint64_t last_release_ns;
};

#define RELAXED memory_order_relaxed

/* ------------------------------------------------------------------ classes */

unsigned iso_bigbuf_class_of(size_t n)
{
	if (n < ISO_BIGBUF_MIN)
		return ISO_BIGBUF_SMALL;
	if (n > ISO_BIGBUF_MAX)
		return ISO_BIGBUF_LARGE;
	if (n == ISO_BIGBUF_MIN)
		return 0;
	/* 2^b < n <= 2^(b+1); the classes in that span are 2^b times 5/4, 6/4, 7/4 and 8/4. */
	unsigned b = 63u - (unsigned)__builtin_clzll((unsigned long long)(n - 1));
	size_t base = (size_t)1 << b, quarter = base / BB_STEPS;
	unsigned step = (unsigned)((n - base + quarter - 1) / quarter);
	return (b - BB_MIN_SHIFT) * BB_STEPS + step;
}

size_t iso_bigbuf_class_bytes(unsigned cls)
{
	unsigned b = BB_MIN_SHIFT + cls / BB_STEPS;
	return ((size_t)1 << b) / BB_STEPS * (BB_STEPS + cls % BB_STEPS);
}

/* ------------------------------------------------------------------ mappings */

static ISO_NORETURN void bb_oom(size_t n)
{
	/* Not through the log formatter, which allocates: iso_xmalloc's rule. */
	fprintf(stderr, "fatal: out of memory for a buffer of %zu bytes\n", n);
	abort();
}

static void drain(iso_bigbuf_pool *p, unsigned c, bool all, _Atomic uint64_t *count);

#if !BB_ASAN
#if defined(__linux__) && defined(MADV_HUGEPAGE)
static int bb_thp_advise_ok(void)
{
	static int cached;
	int v = __atomic_load_n(&cached, __ATOMIC_RELAXED);
	if (!v) {
		int ok = 0;
		int fd = open("/sys/kernel/mm/transparent_hugepage/defrag", O_RDONLY | O_CLOEXEC);
		if (fd >= 0) {
			char buf[128];
			ssize_t n = read(fd, buf, sizeof buf - 1);
			close(fd);
			if (n > 0) {
				buf[n] = '\0';
				ok = (strstr(buf, "[defer]") != NULL || strstr(buf, "[never]") != NULL);
			}
		}
		v = ok ? 1 : -1;
		__atomic_store_n(&cached, v, __ATOMIC_RELAXED);
	}
	return v > 0;
}
#endif

static void *bb_mmap(size_t len)
{
#if defined(__linux__)
	const size_t hp = (size_t)2 << 20;
	if (len >= hp) {
		long pgsz = sysconf(_SC_PAGESIZE);
		size_t pg = (pgsz >= 4096 && (pgsz & (pgsz - 1)) == 0) ? (size_t)pgsz : 4096;
		if (pg <= hp && len <= SIZE_MAX - hp - pg) {
			size_t map_sz = (len + pg - 1) & ~(pg - 1);
			size_t over = map_sz + hp;
			void *raw = mmap(NULL, over, PROT_READ | PROT_WRITE,
					 MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
			if (raw != MAP_FAILED) {
				uintptr_t a = ((uintptr_t)raw + hp - 1) & ~(uintptr_t)(hp - 1);
				size_t head = a - (uintptr_t)raw;
				size_t tail = over - head - map_sz;
				if (head)
					(void)munmap(raw, head);
				if (tail)
					(void)munmap((uint8_t *)a + map_sz, tail);
#ifdef MADV_HUGEPAGE
				if (bb_thp_advise_ok())
					(void)madvise((void *)a, map_sz, MADV_HUGEPAGE);
#endif
				return (void *)a;
			}
		}
	}
#endif
	void *p = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
#if defined(__linux__) && defined(MADV_HUGEPAGE)
	if (p != MAP_FAILED && len >= ((size_t)2 << 20) && bb_thp_advise_ok())
		(void)madvise(p, len, MADV_HUGEPAGE);
#endif
	return p;
}
#endif

static bb_hdr *map_new(iso_bigbuf_pool *p, size_t bytes, uint32_t cls)
{
	if (bytes > SIZE_MAX / 2)
		bb_oom(bytes);
	size_t len = BB_FRONT + bytes;
	void *base = NULL;
	bool fresh;
#if BB_ASAN
	if (posix_memalign(&base, BB_FRONT, len) != 0)
		bb_oom(len);
	fresh = false; /* the sanitizer's memory is not zeroed */
#else
	base = bb_mmap(len);
	if (base == MAP_FAILED) {
		/* What the lists hold is the one memory this module can give up by itself. */
		for (unsigned c = 0; c < ISO_BIGBUF_CLASSES; c++)
			drain(p, c, true, &p->ret_idle);
		base = bb_mmap(len);
		if (base == MAP_FAILED)
			bb_oom(len);
	}
	fresh = true;
#endif
	/* Through void *: the address is page-aligned less 64, which suits the header. */
	bb_hdr *h = (bb_hdr *)(void *)((uint8_t *)base + BB_FRONT - sizeof(bb_hdr));
	memset(h, 0, sizeof *h);
	h->pool = p;
	h->map_len = len;
	h->cls = cls;
	h->fresh = fresh;
	return h;
}

static void map_drop(bb_hdr *h)
{
	uint8_t *base = (uint8_t *)h + sizeof *h - BB_FRONT;
	size_t len = (size_t)h->map_len;
	h->magic = 0;
#if BB_ASAN
	BB_UNPOISON(base, len);
	free(base);
#else
	(void)munmap(base, len);
#endif
}

/* ------------------------------------------------------------------ pools */

static void pool_init(iso_bigbuf_pool *p, uint64_t limit)
{
	memset(p, 0, sizeof *p);
	for (unsigned c = 0; c < ISO_BIGBUF_CLASSES; c++)
		pthread_mutex_init(&p->cls[c].lock, NULL);
	atomic_store(&p->limit, limit);
}

iso_bigbuf_pool *iso_bigbuf_pool_new(uint64_t limit)
{
	iso_bigbuf_pool *p = iso_xmalloc(sizeof *p);
	pool_init(p, limit);
	return p;
}

void iso_bigbuf_pool_free(iso_bigbuf_pool *p)
{
	if (!p)
		return;
	/* Every buffer's header points here, so one still out would free into freed memory. */
	ISO_ASSERT(atomic_load(&p->in_use) == 0);
	iso_bigbuf_pool_trim(p);
	for (unsigned c = 0; c < ISO_BIGBUF_CLASSES; c++)
		pthread_mutex_destroy(&p->cls[c].lock);
	free(p);
}

void iso_bigbuf_pool_set_limit(iso_bigbuf_pool *p, uint64_t limit)
{
	atomic_store(&p->limit, limit);
}

/* Room for `bytes` more on the lists, taken before the push so that `held` never passes the
 * limit, whichever threads free at once. */
static bool held_reserve(iso_bigbuf_pool *p, uint64_t bytes)
{
	uint64_t limit = atomic_load_explicit(&p->limit, RELAXED);
	uint64_t cur = atomic_load(&p->held);
	do {
		if (bytes > limit || cur > limit - bytes)
			return false;
	} while (!atomic_compare_exchange_weak(&p->held, &cur, cur + bytes));
	uint64_t now = cur + bytes, max = atomic_load_explicit(&p->held_max, RELAXED);
	while (now > max && !atomic_compare_exchange_weak_explicit(&p->held_max, &max, now, RELAXED,
								   RELAXED))
		;
	return true;
}

static void *hand_out(bb_hdr *h, size_t n, size_t bytes, bool zero)
{
	uint8_t *u = (uint8_t *)(h + 1);
	h->magic = BB_LIVE;
	h->asked = n;
	BB_UNPOISON(u, n);
	if (bytes > n)
		BB_POISON(u + n, bytes - n);
	if (zero) {
		if (!h->fresh)
			memset(u, 0, n);
	} else {
#ifdef ISO_DEBUG
		/* A caller that leans on zero finds out on its first test, not on its first reuse. */
		memset(u, 0xA5, n);
#endif
	}
	h->fresh = 0;
	return u;
}

static void *pool_get(iso_bigbuf_pool *p, size_t n, bool zero)
{
	unsigned c = iso_bigbuf_class_of(n);
	if (c == ISO_BIGBUF_SMALL) {
		bb_hdr *h = zero ? calloc(1, sizeof *h + n) : malloc(sizeof *h + n);
		if (!h)
			bb_oom(n);
		memset(h, 0, sizeof *h);
		h->magic = BB_LIVE;
		h->pool = p;
		h->cls = ISO_BIGBUF_SMALL;
		h->asked = n;
#ifdef ISO_DEBUG
		if (!zero)
			memset(h + 1, 0xA5, n); /* as a class buffer is: nobody may lean on zero */
#endif
		return h + 1;
	}
	if (c == ISO_BIGBUF_LARGE) {
		if (n > SIZE_MAX / 2)
			bb_oom(n);
		size_t bytes = ISO_ALIGN_UP(n, BB_FRONT);
		bb_hdr *h = map_new(p, bytes, ISO_BIGBUF_LARGE);
		atomic_fetch_add_explicit(&p->misses, 1, RELAXED);
		atomic_fetch_add_explicit(&p->in_use, bytes, RELAXED);
		return hand_out(h, n, bytes, zero);
	}

	size_t bytes = iso_bigbuf_class_bytes(c);
	bb_class *k = &p->cls[c];
	pthread_mutex_lock(&k->lock);
	bb_hdr *h = k->head;
	if (h) {
		k->head = h->next;
		if (k->head)
			k->head->prev = NULL;
		else
			k->tail = NULL;
		k->len--;
		if (k->len < k->low)
			k->low = k->len;
	}
	pthread_mutex_unlock(&k->lock);

	if (h) {
		h->next = h->prev = NULL;
		atomic_fetch_sub(&p->held, bytes);
		atomic_fetch_add_explicit(&p->hits, 1, RELAXED);
	} else {
		h = map_new(p, bytes, c);
		atomic_fetch_add_explicit(&p->misses, 1, RELAXED);
	}
	atomic_fetch_add_explicit(&p->in_use, bytes, RELAXED);
	return hand_out(h, n, bytes, zero);
}

void *iso_bigbuf_pool_alloc(iso_bigbuf_pool *p, size_t n)
{
	return pool_get(p, n, false);
}

void *iso_bigbuf_pool_zalloc(iso_bigbuf_pool *p, size_t n)
{
	return pool_get(p, n, true);
}

static ISO_NORETURN void bad_free(const void *ptr, uint64_t magic)
{
	if (magic == BB_KEPT)
		ISO_PANIC("iso_bigbuf_free(%p): the buffer is in the pool already, so this frees it "
			  "a second time",
			  ptr);
	ISO_PANIC("iso_bigbuf_free(%p): the buffer was not made by iso_bigbuf_alloc; a buffer from "
		  "malloc goes back with free, and only what iso_bigbuf made comes here (plan "
		  "17i-6c)",
		  ptr);
}

void iso_bigbuf_free(void *ptr)
{
	if (!ptr)
		return;
	bb_hdr *h = (bb_hdr *)ptr - 1;
	if (ISO_UNLIKELY(h->magic != BB_LIVE))
		bad_free(ptr, h->magic);
	iso_bigbuf_pool *p = h->pool;

	if (h->cls == ISO_BIGBUF_SMALL) {
		h->magic = 0;
		free(h);
		return;
	}
	if (h->cls == ISO_BIGBUF_LARGE) {
		size_t bytes = (size_t)h->map_len - BB_FRONT;
		atomic_fetch_sub_explicit(&p->in_use, bytes, RELAXED);
		atomic_fetch_add_explicit(&p->ret_large, bytes, RELAXED);
		map_drop(h);
		return;
	}
	if (ISO_UNLIKELY(h->cls >= ISO_BIGBUF_CLASSES))
		bad_free(ptr, 0);

	size_t bytes = iso_bigbuf_class_bytes(h->cls);
	atomic_fetch_sub_explicit(&p->in_use, bytes, RELAXED);
	if (!held_reserve(p, bytes)) {
		atomic_fetch_add_explicit(&p->ret_cap, bytes, RELAXED);
		map_drop(h);
		return;
	}
	h->magic = BB_KEPT;
	BB_POISON(ptr, bytes);
	bb_class *k = &p->cls[h->cls];
	pthread_mutex_lock(&k->lock);
	h->prev = NULL;
	h->next = k->head;
	if (k->head)
		k->head->prev = h;
	else
		k->tail = h;
	k->head = h;
	k->len++;
	pthread_mutex_unlock(&k->lock);
}

/* Take buffers off class `c`'s cold end -- every one when `all`, else those that stayed through
 * the whole interval since the last call -- and give them back, counting the bytes in `count`. */
static void drain(iso_bigbuf_pool *p, unsigned c, bool all, _Atomic uint64_t *count)
{
	bb_class *k = &p->cls[c];
	bb_hdr *drop = NULL;
	pthread_mutex_lock(&k->lock);
	uint32_t n = all ? k->len : k->low;
	for (; n && k->tail; n--) {
		bb_hdr *h = k->tail;
		k->tail = h->prev;
		if (k->tail)
			k->tail->next = NULL;
		else
			k->head = NULL;
		k->len--;
		h->prev = NULL;
		h->next = drop;
		drop = h;
	}
	k->low = k->len;
	pthread_mutex_unlock(&k->lock);

	size_t bytes = iso_bigbuf_class_bytes(c);
	for (bb_hdr *h = drop, *next; h; h = next) {
		next = h->next;
		atomic_fetch_sub(&p->held, bytes);
		atomic_fetch_add_explicit(count, bytes, RELAXED);
		map_drop(h);
	}
}

uint64_t iso_bigbuf_pool_release_idle(iso_bigbuf_pool *p)
{
	uint64_t before = atomic_load_explicit(&p->ret_idle, RELAXED);
	for (unsigned c = 0; c < ISO_BIGBUF_CLASSES; c++)
		drain(p, c, false, &p->ret_idle);
	return atomic_load_explicit(&p->ret_idle, RELAXED) - before;
}

bool iso_bigbuf_pool_tick(iso_bigbuf_pool *p, uint64_t now_ns)
{
	uint64_t last = atomic_load(&p->last_release_ns);
	if (last == 0) {
		(void)atomic_compare_exchange_strong(&p->last_release_ns, &last,
						     now_ns ? now_ns : 1);
		return false;
	}
	if (now_ns < last || now_ns - last < ISO_BIGBUF_IDLE_NS)
		return false;
	if (!atomic_compare_exchange_strong(&p->last_release_ns, &last, now_ns))
		return false; /* another thread ended this interval */
	(void)iso_bigbuf_pool_release_idle(p);
	return true;
}

void iso_bigbuf_pool_trim(iso_bigbuf_pool *p)
{
	for (unsigned c = 0; c < ISO_BIGBUF_CLASSES; c++)
		drain(p, c, true, &p->ret_idle);
}

void iso_bigbuf_pool_stat(const iso_bigbuf_pool *p, iso_bigbuf_stats *out)
{
	const iso_bigbuf_pool *q = p;
	memset(out, 0, sizeof *out);
	out->limit = atomic_load_explicit(&q->limit, RELAXED);
	out->held = atomic_load_explicit(&q->held, RELAXED);
	out->held_max = atomic_load_explicit(&q->held_max, RELAXED);
	out->in_use = atomic_load_explicit(&q->in_use, RELAXED);
	out->hits = atomic_load_explicit(&q->hits, RELAXED);
	out->misses = atomic_load_explicit(&q->misses, RELAXED);
	out->returned_cap = atomic_load_explicit(&q->ret_cap, RELAXED);
	out->returned_idle = atomic_load_explicit(&q->ret_idle, RELAXED);
	out->returned_large = atomic_load_explicit(&q->ret_large, RELAXED);
}

/* ------------------------------------------------------------------ the process's pool */

static iso_bigbuf_pool default_pool;
static pthread_once_t default_once = PTHREAD_ONCE_INIT;

static void default_init(void)
{
	pool_init(&default_pool, ISO_BIGBUF_DEFAULT_LIMIT);
}

iso_bigbuf_pool *iso_bigbuf_default(void)
{
	pthread_once(&default_once, default_init);
	return &default_pool;
}

void *iso_bigbuf_alloc(size_t n)
{
	return pool_get(iso_bigbuf_default(), n, false);
}

void *iso_bigbuf_zalloc(size_t n)
{
	return pool_get(iso_bigbuf_default(), n, true);
}

void *iso_bigbuf_memdup(const void *src, size_t n)
{
	void *p = pool_get(iso_bigbuf_default(), n, false);
	if (n)
		memcpy(p, src, n);
	return p;
}

size_t iso_bigbuf_usable(const void *ptr)
{
	const bb_hdr *h = (const bb_hdr *)ptr - 1;
	ISO_ASSERT(h->magic == BB_LIVE);
	if (h->cls == ISO_BIGBUF_SMALL)
		return (size_t)h->asked;
	return (size_t)h->map_len - BB_FRONT;
}

void iso_bigbuf_set_limit(uint64_t limit)
{
	iso_bigbuf_pool_set_limit(iso_bigbuf_default(), limit);
}

bool iso_bigbuf_tick(uint64_t now_ns)
{
	return iso_bigbuf_pool_tick(iso_bigbuf_default(), now_ns);
}

void iso_bigbuf_stat(iso_bigbuf_stats *out)
{
	iso_bigbuf_pool_stat(iso_bigbuf_default(), out);
}

/* ------------------------------------------------------------------ sizing */

uint64_t iso_bigbuf_auto_limit(unsigned loops, uint64_t mem_bytes)
{
	uint64_t v = (uint64_t)(loops ? loops : 1u) * (32ull << 20);
	if (v < (64ull << 20))
		v = 64ull << 20;
	if (mem_bytes && v > mem_bytes / 32)
		v = mem_bytes / 32;
	return v;
}
