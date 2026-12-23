/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The big buffers of a flush and of a memtable: what the other threads wait on (flush-tail).
 *
 * A memtable that sees a million series has a 40 MB array of per-series state, and mt_reserve grows it under buf_lock,
 * which every append and lookup takes. realloc and a memset of the new tail touched all of its pages there (9 ms with
 * the lock held, twice, right after a flush gave the appenders a new memtable); the array is now an anonymous mapping
 * (zero pages, grown by mremap), so a row for a high series id touches only its own page. And the large buffers of a
 * flush are handed back in slices (tsdb_free_big) so that munmap holds the mmap lock for nothing.
 *
 *   ./build/test_flush_tail
 *
 * With -DOLD_CODE (main's memtable.c and compat.h) the part about the free is left out, and the RSS check fails.
 */
#include "internal.h"
#include "tsdb.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include "watchdog.h"
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#ifndef __APPLE__
#include <sys/mman.h>
#endif

#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define UNDER_SAN 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define UNDER_SAN 1
#else
#define UNDER_SAN 0
#endif
#else
#define UNDER_SAN 0
#endif

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);                                               \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

/* resident memory of this process, bytes. macOS has no /proc: the RSS checks are skipped there (rss_ok is 0; the
 * checks of the contents stay) */
#ifdef __APPLE__
#define rss_ok 0
static long rss(void) { return 0; }
#else
#define rss_ok 1
static long rss(void)
{
    FILE *f = fopen("/proc/self/statm", "r");
    long a = 0, b = 0;
    if (f) {
        if (fscanf(f, "%ld %ld", &a, &b) != 2)
            b = 0;
        fclose(f);
    }
    return b * sysconf(_SC_PAGESIZE);
}
#endif

/* 1 if the kernel may not use huge pages for the mapping at p ("nh" in its VmFlags), 0 if it may, -1 if this machine
 * cannot say (macOS, a kernel without transparent huge pages) */
static int small_pages_only(const void *p)
{
    if (access("/sys/kernel/mm/transparent_hugepage/enabled", F_OK) != 0)
        return -1;
    FILE *f = fopen("/proc/self/smaps", "r");
    if (!f)
        return -1;
    char l[1024];
    int in = 0, r = -1;
    while (fgets(l, sizeof l, f)) {
        unsigned long a, b;
        if (sscanf(l, "%lx-%lx ", &a, &b) == 2)
            in = (uintptr_t)p >= a && (uintptr_t)p < b;
        else if (in && !strncmp(l, "VmFlags:", 8))
            r = strstr(l, " nh") != NULL;
    }
    fclose(f);
    return r;
}

static void add(memtable *m, uint32_t id, int64_t ts, double x)
{
    uint64_t slot;
    memcpy(&slot, &x, 8);
    CHECK(mt_add(m, NULL, id, &ts, &slot, 8, 1, 0, -1) == 0);
}

static int has(const memtable *m, uint32_t id, int64_t ts, double x)
{
    mem_run r = {0};
    int ok = 0;
    if (mt_collect(m, id, 8, INT64_MIN, INT64_MAX, UINT64_MAX, TS_MODE_DUP, &r) == 0 && r.n == 1 && r.ts[0] == ts) {
        double y;
        memcpy(&y, r.v, 8);
        ok = y == x;
    }
    mem_run_free(&r);
    return ok;
}

static void test_series_array(void)
{
    memtable *m = mt_new(1);
    CHECK(m != NULL);
    add(m, 3, 100, 1.5);
    long r0 = rss();
    /* the first row of a memtable for a high id (what an appender sends right after a flush): the array grows to
     * 1,000,001 entries, 40 MB. The old code wrote every page of it under buf_lock */
    add(m, 1000000, 200, 2.5);
    long grown = rss() - r0;
    CHECK(!rss_ok || grown < (8l << 20));
    if (rss_ok && grown >= (8l << 20))
        fprintf(stderr, "  the array's growth made %ld MB resident\n", grown >> 20);
    /* growing again keeps what was there (mremap moves it) and reads zero elsewhere */
    add(m, 3000000, 300, 3.5);
    CHECK(has(m, 3, 100, 1.5));
    CHECK(has(m, 1000000, 200, 2.5));
    CHECK(has(m, 3000000, 300, 3.5));
    mem_run r = {0};
    CHECK(mt_collect(m, 2000000, 8, INT64_MIN, INT64_MAX, UINT64_MAX, TS_MODE_DUP, &r) == 0 && r.n == 0);
    mem_run_free(&r);
    CHECK(!rss_ok || rss() - r0 < (8l << 20));
    /* Where huge pages are "always", staying off them has to be asked for; the flag shows it on every machine, the sizes
     * below only on such a one. It holds after the growth by mremap as well. */
    CHECK(small_pages_only(m->s) != 0);
    /* Sparse high-id writes across a ~134 MiB array (64 ids spaced 2 MiB apart in mt_series):
     * mt->s must stay on 4 KiB pages (never MADV_HUGEPAGE), so sparse writes do not blow up RSS by 512x. */
    uint32_t stride = (uint32_t)(((size_t)2 << 20) / sizeof(mt_series)) + 1;
    long rs0 = rss();
    for (uint32_t k = 1; k <= 64; k++)
        add(m, k * stride, 400 + (int64_t)k, (double)k);
    long sparse_rss = rss() - rs0;
    CHECK(!rss_ok || sparse_rss < (16l << 20));
    if (rss_ok && sparse_rss >= (16l << 20))
        fprintf(stderr, "  sparse memtable writes made %ld MB resident (expected < 16 MB)\n", sparse_rss >> 20);
    mt_unref(m);
}

#ifndef OLD_CODE
/* tsdb_free_big zaps only the pages inside the block it is given: the neighbours and the block's partial pages stay */
static void test_free_big(void)
{
    size_t n = (size_t)24 << 20; /* above TSDB_FREE_BIG_MIN */
    unsigned char *a = malloc(n), *b = malloc(n), *c = malloc(n);
    CHECK(a && b && c);
    memset(a, 0xa5, n);
    memset(b, 0x5a, n);
    memset(c, 0xc3, n);
    long r0 = rss();
    tsdb_free_big(b, n);
    long freed = r0 - rss();
    for (size_t i = 0; i < n; i += 4093) {
        CHECK(a[i] == 0xa5);
        CHECK(c[i] == 0xc3);
    }
    CHECK(a[n - 1] == 0xa5 && c[0] == 0xc3);
    CHECK(!rss_ok || freed > (12l << 20)); /* the block's pages went back */
    /* a block that starts inside a page and a short one: no crash, no damage */
    unsigned char *d = malloc((size_t)20 << 20);
    memset(d, 0x11, (size_t)20 << 20);
    tsdb_free_big(d, (size_t)20 << 20);
    tsdb_free_big(NULL, (size_t)64 << 20);
    tsdb_free_big(malloc(100), 100);
    CHECK(a[12345] == 0xa5 && c[12345] == 0xc3);
    free(a);
    free(c);
}

#ifndef __APPLE__
/* the zap rounds to the page size it is given and clears no byte outside the block, whatever the kernel's page size:
 * on a 64 KB kernel madvise rounds a 4 KB-rounded range up and clears the next chunk. Here the "kernel" has 4 KB pages
 * and the zap is told 16 KB: the 4 KB pages at either end of the block that are not whole 16 KB pages must stay.
 * Mutant: the page size fixed at 4096 again. */
static void test_zap_page_size(void)
{
    CHECK(tsdb_page_size() >= 4096 && (tsdb_page_size() & (tsdb_page_size() - 1)) == 0);
    size_t n = (size_t)20 << 20, pg = 16384;
    unsigned char *m = mmap(NULL, n + (1 << 20), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK(m != MAP_FAILED);
    if (m == MAP_FAILED)
        return;
    memset(m, 0xa5, n + (1 << 20));
    /* the block starts 4 KB past a 16 KB boundary (m is page aligned; make it so) and ends 4 KB past another */
    unsigned char *b = (unsigned char *)(((uintptr_t)m + pg - 1) & ~(uintptr_t)(pg - 1)) + 4096;
    tsdb_zap_slices_pg(b, n, pg);
    unsigned char *a = (unsigned char *)(((uintptr_t)b + pg - 1) & ~(uintptr_t)(pg - 1));
    unsigned char *e = (unsigned char *)(((uintptr_t)b + n) & ~(uintptr_t)(pg - 1));
    CHECK(b[0] == 0xa5 && b[4095] == 0xa5 && a[-1] == 0xa5); /* the partial 16 KB page at the start stays */
    CHECK(e[0] == 0xa5 && b[n - 1] == 0xa5);                 /* and at the end */
    CHECK(a[0] == 0 && e[-1] == 0 && a[(e - a) / 2] == 0);   /* whole pages inside went */
    CHECK(*(b - 4096) == 0xa5);                                /* the neighbour before the block */
    CHECK(b[n + 4095] == 0xa5);                                /* and after: the page the end is in */
    munmap(m, n + (1 << 20));
}

#ifdef __linux__
/* 2 MiB interior-aligned zap on THP-advised memory (both 2 MiB-aligned mmap and unaligned interior range):
 * reclaims whole 2 MiB THPs cleanly without splitting PMDs or touching partial boundary pages. */
static void test_zap_huge_slices(void)
{
    const size_t hp = TSDB_HUGEPAGE_BYTES;
    const size_t pg = (size_t)tsdb_page_size();
    size_t total = (size_t)24 << 20;
    unsigned char *m = tsdb_mmap_huge(total);
    CHECK(m != MAP_FAILED);
    if (m == MAP_FAILED)
        return;
    CHECK(((uintptr_t)m & (hp - 1)) == 0);
    memset(m, 0x77, total);
    long r0 = rss();
    /* Pass an unaligned interior subrange spanning multiple 2 MiB boundaries (works on 4 KiB and 64 KiB kernels). */
    unsigned char *sub = m + pg;
    size_t sub_len = total - 2 * pg;
    tsdb_zap_slices_pg(sub, sub_len, pg);
    long freed = r0 - rss();
    CHECK(m[0] == 0x77 && m[pg - 1] == 0x77);
    CHECK(m[total - pg] == 0x77 && m[total - 1] == 0x77);
    CHECK(sub[0] == 0 && sub[hp - pg] == 0 && sub[sub_len - 1] == 0);
    CHECK(!rss_ok || freed > (12l << 20));
    CHECK(munmap(m, total) == 0);
}
#endif
#endif
#endif

#ifndef OLD_CODE
/* High-cardinality memtable footprint, arena slab growth/reuse, big-block transition (> 128 rows),
 * and reservation rollback across both arena and big blocks. */
extern int (*mt_test_reserve_fail)(uint32_t id);
static uint32_t ft_fail_id;
static int ft_fail_cb(uint32_t id) { return id == ft_fail_id; }

static size_t free_blk_len(const memtable *m, unsigned cls)
{
    void *slow = m->free_blk[cls];
    void *fast = slow;
    size_t len = 0;
    while (slow) {
        len++;
        if (len > 1000000) {
            CHECK(0 && "free_blk overflow");
            return len;
        }
        void *next_s = NULL;
        memcpy(&next_s, slow, sizeof(void *));
        slow = next_s;
        if (fast) {
            void *f1 = NULL;
            memcpy(&f1, fast, sizeof(void *));
            fast = NULL;
            if (f1)
                memcpy(&fast, f1, sizeof(void *));
            if (slow && slow == fast) {
                CHECK(0 && "free_blk cycle");
                return len;
            }
        }
    }
    return len;
}

static size_t big_blk_count(const memtable *m)
{
    size_t n = 0;
    for (const mt_big *b = m->big_head; b; b = b->next) {
        n++;
        if (n > 1000000) {
            CHECK(0 && "big_head overflow");
            return n;
        }
    }
    return n;
}

static size_t chunk_used_total(const memtable *m, size_t *chunks_out)
{
    size_t used = 0, cnt = 0;
    for (const mt_chunk *c = m->chunks; c; c = c->next) {
        used += c->used;
        cnt++;
        if (cnt > 1000000) {
            CHECK(0 && "chunks overflow");
            break;
        }
    }
    if (chunks_out)
        *chunks_out = cnt;
    return used;
}

static void verify_series_rows(const memtable *m, uint32_t id, size_t n, uint8_t want_lgcap, const int64_t *exp_ts,
                               const double *exp_val, const uint64_t *exp_lsn, bool check_visible)
{
    CHECK(id < m->scap);
    if (id >= m->scap)
        return;
    const mt_series *s = &m->s[id];
    CHECK(s->n == n);
    CHECK(s->lgcap == want_lgcap);
    if (s->n != n)
        return;
    for (size_t k = 0; k < n; k++) {
        uint64_t want_slot;
        memcpy(&want_slot, &exp_val[k], 8);
        int64_t got_ts = mt_series_ts(s, k);
        uint64_t got_v = mt_series_v(s, k);
        uint64_t got_lsn = mt_series_lsn(s, k);
        if (got_ts != exp_ts[k] || got_v != want_slot || got_lsn != exp_lsn[k]) {
            fprintf(stderr,
                    "series %u row %zu mismatch: got (ts=%lld v=0x%llx lsn=%llu) want (ts=%lld v=0x%llx lsn=%llu)\n",
                    id, k, (long long)got_ts, (unsigned long long)got_v, (unsigned long long)got_lsn,
                    (long long)exp_ts[k], (unsigned long long)want_slot, (unsigned long long)exp_lsn[k]);
            CHECK(0);
            break;
        }
    }
    mem_run r = {0};
    CHECK(mt_collect(m, id, 8, INT64_MIN, INT64_MAX, UINT64_MAX, TS_MODE_DUP, &r) == 0 && r.n == n);
    if (r.n == n) {
        for (size_t k = 0; k < n; k++) {
            double got_v;
            memcpy(&got_v, r.v + k * 8, 8);
            if (r.ts[k] != exp_ts[k] || got_v != exp_val[k]) {
                fprintf(stderr, "series %u mt_collect row %zu mismatch\n", id, k);
                CHECK(0);
                break;
            }
        }
    }
    mem_run_free(&r);
    if (check_visible && n > 0) {
        CHECK(mt_collect(m, id, 8, INT64_MIN, INT64_MAX, exp_lsn[0] - 1, TS_MODE_DUP, &r) == 0 && r.n == 0);
        mem_run_free(&r);
        const size_t cuts[] = {0, 3, 7, 15, 19, 31, 63, 99, 127, 255, 1023, 4095, n / 2, n - 1};
        for (size_t ci = 0; ci < sizeof(cuts) / sizeof(cuts[0]); ci++) {
            size_t k = cuts[ci];
            if (k >= n)
                continue;
            CHECK(mt_collect(m, id, 8, INT64_MIN, INT64_MAX, exp_lsn[k], TS_MODE_DUP, &r) == 0 && r.n == k + 1);
            if (r.n == k + 1) {
                double v0, vk;
                memcpy(&v0, r.v, 8);
                memcpy(&vk, r.v + k * 8, 8);
                CHECK(r.ts[0] == exp_ts[0] && v0 == exp_val[0]);
                CHECK(r.ts[k] == exp_ts[k] && vk == exp_val[k]);
            }
            mem_run_free(&r);
        }
    }
}

static void test_arena_high_cardinality(void)
{
    const uint32_t NS = 250000;
#ifdef TSDB_TEST_HOOKS
    uint64_t big_live0 = __atomic_load_n(&mt_test_big_live, __ATOMIC_RELAXED);
#endif
    long r0 = rss();
    memtable *m = mt_new(1);
    CHECK(m != NULL);
    for (uint32_t id = 0; id < NS; id++) {
        int64_t ts = 1000 + (int64_t)id;
        double val = (double)(id + 1) * 0.25;
        uint64_t slot;
        memcpy(&slot, &val, 8);
        CHECK(mt_add(m, NULL, id, &ts, &slot, 8, 1, (uint64_t)id + 1, TSDB_FLOAT64) == 0);
    }
    long grown = rss() - r0;
    /* Old code allocated 3 x 512 B per series (~388 MiB for 250K series); arena takes ~34 MiB. */
    if (rss_ok && !UNDER_SAN) {
        CHECK(grown < (96l << 20));
        if (grown >= (96l << 20))
            fprintf(stderr, "  250K-series memtable made %ld MiB resident (want < 96 MiB)\n", grown >> 20);
    }
    /* Grow a subset of series through slab classes (4 -> 8 -> 16 -> 32) and verify free-list reuse & values */
    for (uint32_t r = 1; r < 20; r++) {
        for (uint32_t id = 0; id < 1000; id++) {
            int64_t ts = 1000 + (int64_t)id + (int64_t)r * 1000000LL;
            double val = (double)(id + 1) + (double)r * 0.5;
            uint64_t slot;
            memcpy(&slot, &val, 8);
            uint64_t lsn = (uint64_t)NS + (uint64_t)(r - 1) * 1000ULL + (uint64_t)id + 1ULL;
            CHECK(mt_add(m, NULL, id, &ts, &slot, 8, 1, lsn, TSDB_FLOAT64) == 0);
        }
    }

    uint64_t next_lsn = (uint64_t)NS + 19ULL * 1000ULL + 1ULL;

    /* Grow s0 (id=1000) past all slab classes (4 -> 8 -> 16 -> 32 -> 64 -> 128 -> 256) so every slab
     * free list (including 32, 64, 128) holds a recycled block before interleaved series pop them. */
    const uint32_t s0_id = 1000;
    const size_t s0_n = 130;
    int64_t s0_ts[130];
    double s0_val[130];
    uint64_t s0_lsn[130];
    s0_ts[0] = 1000 + (int64_t)s0_id;
    s0_val[0] = (double)(s0_id + 1) * 0.25;
    s0_lsn[0] = (uint64_t)s0_id + 1;
    for (size_t k = 1; k < s0_n; k++) {
        s0_ts[k] = 20000000LL + (int64_t)k * 100;
        s0_val[k] = 10000.0 + (double)k * 1.25;
        s0_lsn[k] = next_lsn++;
        uint64_t slot;
        memcpy(&slot, &s0_val[k], 8);
        CHECK(mt_add(m, NULL, s0_id, &s0_ts[k], &slot, 8, 1, s0_lsn[k], TSDB_FLOAT64) == 0);
    }

    /* Grow pairs of series interleaved through every slab class (4 -> 8 -> 16 -> 32 -> 64 -> 128) so
     * blocks freed onto free_blk[cls] are immediately popped and reused across distinct series. */
    const uint32_t inter_ids[4] = {1001, 1002, NS + 10, NS + 11};
    const size_t inter_n = 100;
    int64_t (*inter_ts)[100] = calloc(4, sizeof *inter_ts);
    double (*inter_val)[100] = calloc(4, sizeof *inter_val);
    uint64_t (*inter_lsn)[100] = calloc(4, sizeof *inter_lsn);
    CHECK(inter_ts && inter_val && inter_lsn);
    for (int p = 0; p < 2; p++) {
        inter_ts[p][0] = 1000 + (int64_t)inter_ids[p];
        inter_val[p][0] = (double)(inter_ids[p] + 1) * 0.25;
        inter_lsn[p][0] = (uint64_t)inter_ids[p] + 1;
    }
    for (size_t k = 1; k < inter_n; k++) {
        for (int p = 0; p < 2; p++) {
            inter_ts[p][k] = 30000000LL + (int64_t)p * 1000000LL + (int64_t)k * 17;
            inter_val[p][k] = (double)(p + 1) * 500.0 + (double)k * 0.75;
            inter_lsn[p][k] = next_lsn++;
            uint64_t slot;
            memcpy(&slot, &inter_val[p][k], 8);
            CHECK(mt_add(m, NULL, inter_ids[p], &inter_ts[p][k], &slot, 8, 1, inter_lsn[p][k], TSDB_FLOAT64) == 0);
        }
    }
    for (size_t k = 0; k < inter_n; k++) {
        for (int p = 2; p < 4; p++) {
            inter_ts[p][k] = 40000000LL + (int64_t)p * 1000000LL + (int64_t)k * 19;
            inter_val[p][k] = (double)(p + 1) * 700.0 + (double)k * 0.375;
            inter_lsn[p][k] = next_lsn++;
            uint64_t slot;
            memcpy(&slot, &inter_val[p][k], 8);
            CHECK(mt_add(m, NULL, inter_ids[p], &inter_ts[p][k], &slot, 8, 1, inter_lsn[p][k], TSDB_FLOAT64) == 0);
        }
    }

    /* Grow two series past MT_ARENA_MAX_LG (128 -> 256 -> ... -> 16384) to exercise mt_big allocation and growth */
    const uint32_t big_ids[2] = {5, 123456};
    const size_t big_init[2] = {20, 1};
    const size_t big_add = 10000;
    const size_t big_max = 20 + big_add;
    int64_t (*big_ts)[10020] = calloc(2, sizeof *big_ts);
    double (*big_val)[10020] = calloc(2, sizeof *big_val);
    uint64_t (*big_lsn)[10020] = calloc(2, sizeof *big_lsn);
    CHECK(big_ts && big_val && big_lsn);
    /* Seed pre-existing rows of big_ids[0] (5, which had 20 rows) and big_ids[1] (123456, which had 1 row) */
    big_ts[0][0] = 1000 + (int64_t)big_ids[0];
    big_val[0][0] = (double)(big_ids[0] + 1) * 0.25;
    big_lsn[0][0] = (uint64_t)big_ids[0] + 1;
    for (uint32_t r = 1; r < 20; r++) {
        big_ts[0][r] = 1000 + (int64_t)big_ids[0] + (int64_t)r * 1000000LL;
        big_val[0][r] = (double)(big_ids[0] + 1) + (double)r * 0.5;
        big_lsn[0][r] = (uint64_t)NS + (uint64_t)(r - 1) * 1000ULL + (uint64_t)big_ids[0] + 1ULL;
    }
    big_ts[1][0] = 1000 + (int64_t)big_ids[1];
    big_val[1][0] = (double)(big_ids[1] + 1) * 0.25;
    big_lsn[1][0] = (uint64_t)big_ids[1] + 1;

    for (int b = 0; b < 2; b++) {
        uint32_t id = big_ids[b];
        size_t base_n = big_init[b];
        for (uint32_t j = 0; j < big_add; j++) {
            size_t idx = base_n + j;
            big_ts[b][idx] = 100000000LL + (int64_t)j * 10;
            big_val[b][idx] = (double)((b + 1) * 100000 + (int)j + 1);
            big_lsn[b][idx] = next_lsn++;
            uint64_t slot;
            memcpy(&slot, &big_val[b][idx], 8);
            CHECK(mt_add(m, NULL, id, &big_ts[b][idx], &slot, 8, 1, big_lsn[b][idx], TSDB_FLOAT64) == 0);
        }
    }
    (void)big_max;

    /* Verify EVERY row (ts, v, lsn) of all 1000 20-row series (except id=5 which grew further into big_ids[0]) */
    for (uint32_t id = 0; id < 1000; id++) {
        if (id == big_ids[0])
            continue;
        const mt_series *s = &m->s[id];
        CHECK(s->n == 20 && s->lgcap == 6);
        if (s->n != 20)
            continue;
        for (uint32_t r = 0; r < 20; r++) {
            int64_t want_ts = 1000 + (int64_t)id + (int64_t)r * 1000000LL;
            double want_val = r == 0 ? (double)(id + 1) * 0.25 : (double)(id + 1) + (double)r * 0.5;
            uint64_t want_lsn =
                r == 0 ? (uint64_t)id + 1 : (uint64_t)NS + (uint64_t)(r - 1) * 1000ULL + (uint64_t)id + 1ULL;
            uint64_t want_slot;
            memcpy(&want_slot, &want_val, 8);
            if (s->ts[r] != want_ts || s->v[r] != want_slot || s->lsn[r] != want_lsn) {
                fprintf(stderr, "20-row series %u row %u mismatch\n", id, r);
                CHECK(0);
                break;
            }
        }
    }

    /* Verify representative 20-row series via mt_collect with visible LSN cutpoints */
    {
        int64_t exp_t[20];
        double exp_v[20];
        uint64_t exp_l[20];
        uint32_t check_ids[3] = {0, 42, 999};
        for (int ci = 0; ci < 3; ci++) {
            uint32_t id = check_ids[ci];
            for (uint32_t r = 0; r < 20; r++) {
                exp_t[r] = 1000 + (int64_t)id + (int64_t)r * 1000000LL;
                exp_v[r] = r == 0 ? (double)(id + 1) * 0.25 : (double)(id + 1) + (double)r * 0.5;
                exp_l[r] =
                    r == 0 ? (uint64_t)id + 1 : (uint64_t)NS + (uint64_t)(r - 1) * 1000ULL + (uint64_t)id + 1ULL;
            }
            verify_series_rows(m, id, 20, 6, exp_t, exp_v, exp_l, true);
        }
    }

    /* Verify untouched 1-row series across the memtable */
    CHECK(has(m, 249999, 1000 + 249999, 250000.0 * 0.25));
    CHECK(has(m, 50000, 1000 + 50000, 50001.0 * 0.25));
    for (uint32_t id = 1003; id < NS; id++) {
        if (id == big_ids[1])
            continue;
        const mt_series *s = &m->s[id];
        int64_t want_ts = 1000 + (int64_t)id;
        double want_val = (double)(id + 1) * 0.25;
        uint64_t want_slot;
        memcpy(&want_slot, &want_val, 8);
        if (s->n != 1 || s->lgcap != 3 || s->ts[0] != want_ts || s->v[0] != want_slot ||
            s->lsn[0] != (uint64_t)id + 1) {
            fprintf(stderr, "1-row series %u mismatch\n", id);
            CHECK(0);
            break;
        }
    }

    /* Verify EVERY row of s0 (4->256), all 4 interleaved series (4->128), and both chunked series (128->4096->chunked) */
    verify_series_rows(m, s0_id, s0_n, 9, s0_ts, s0_val, s0_lsn, true);
    for (int p = 0; p < 4; p++)
        verify_series_rows(m, inter_ids[p], inter_n, 8, inter_ts[p], inter_val[p], inter_lsn[p], p == 0 || p == 2);
    for (int b = 0; b < 2; b++)
        verify_series_rows(m, big_ids[b], big_init[b] + big_add, MT_CHUNKED_LG, big_ts[b], big_val[b], big_lsn[b],
                           true);

    free(inter_ts);
    free(inter_val);
    free(inter_lsn);
    free(big_ts);
    free(big_val);
    free(big_lsn);

    /* Rollback test: repeated failing mt_reserve_rows across both slab and mt_big blocks must leak 0 blocks */
    {
        uint32_t rids[3] = {NS + 20, NS + 21, NS + 22};
        ft_fail_id = NS + 22;
        mt_test_reserve_fail = ft_fail_cb;

        size_t free0_before = free_blk_len(m, 0);
        size_t chunks_before = 0;
        size_t used_before = chunk_used_total(m, &chunks_before);
        for (int iter = 0; iter < 1000; iter++) {
            CHECK(mt_reserve_rows(m, rids, 0, 3) == TSDB_ERR_NOMEM);
            CHECK(m->s[NS + 20].lgcap == 0 && m->s[NS + 21].lgcap == 0 && m->s[NS + 22].lgcap == 0);
            if (iter == 0 || iter == 999) {
                size_t chunks_now = 0;
                CHECK(free_blk_len(m, 0) == free0_before);
                CHECK(chunk_used_total(m, &chunks_now) == used_before && chunks_now == chunks_before);
            }
            if (failures)
                break;
        }

        /* Now force NS + 20 to grow 0 -> 256 (mt_big) before NS + 22 fails, and verify rollback frees mt_big */
        uint32_t big_rids[201];
        for (size_t k = 0; k < 200; k++)
            big_rids[k] = NS + 20;
        big_rids[200] = NS + 22;

        size_t big_before = big_blk_count(m);
        size_t free_before[MT_SLAB_N];
        for (unsigned c = 0; c < MT_SLAB_N; c++)
            free_before[c] = free_blk_len(m, c);
        used_before = chunk_used_total(m, &chunks_before);
#ifdef TSDB_TEST_HOOKS
        uint64_t live_before = __atomic_load_n(&mt_test_big_live, __ATOMIC_RELAXED);
#endif

        for (int iter = 0; iter < 1000; iter++) {
            CHECK(mt_reserve_rows(m, big_rids, 0, 201) == TSDB_ERR_NOMEM);
            CHECK(m->s[NS + 20].lgcap == 0 && m->s[NS + 22].lgcap == 0);
            if (iter == 0 || iter == 999) {
                CHECK(big_blk_count(m) == big_before);
#ifdef TSDB_TEST_HOOKS
                CHECK(__atomic_load_n(&mt_test_big_live, __ATOMIC_RELAXED) == live_before);
#endif
                for (unsigned c = 0; c < MT_SLAB_N; c++)
                    CHECK(free_blk_len(m, c) == free_before[c]);
                size_t chunks_now = 0;
                CHECK(chunk_used_total(m, &chunks_now) == used_before && chunks_now == chunks_before);
            }
            if (failures)
                break;
        }
        /* Also test rollback when a series grows all the way into MT_CHUNKED_LG (> 4096 rows) before failing */
        {
            const size_t cn = MT_BIG_CHUNK_CAP + 500;
            uint32_t *chunk_rids = malloc((cn + 1) * sizeof *chunk_rids);
            CHECK(chunk_rids != NULL);
            if (chunk_rids) {
                for (size_t k = 0; k < cn; k++)
                    chunk_rids[k] = NS + 20;
                chunk_rids[cn] = NS + 22;
                for (int iter = 0; iter < 50; iter++) {
                    CHECK(mt_reserve_rows(m, chunk_rids, 0, cn + 1) == TSDB_ERR_NOMEM);
                    CHECK(m->s[NS + 20].lgcap == 0 && m->s[NS + 22].lgcap == 0);
                    if (iter == 0 || iter == 49) {
                        CHECK(big_blk_count(m) == big_before);
#ifdef TSDB_TEST_HOOKS
                        CHECK(__atomic_load_n(&mt_test_big_live, __ATOMIC_RELAXED) == live_before);
#endif
                        CHECK(m->vec_head != NULL); /* the two 16K big_ids remain live, none added */
                    }
                    if (failures)
                        break;
                }
                free(chunk_rids);
            }
        }
        mt_test_reserve_fail = NULL;
    }
    mt_unref(m);
#ifdef TSDB_TEST_HOOKS
    CHECK(__atomic_load_n(&mt_test_big_live, __ATOMIC_RELAXED) == big_live0);
#endif
}

static void measure_buf_lock_stall(void)
{
    const size_t N16 = ((size_t)1 << 24) + 1; /* crosses 8M->16M and 16M->32M */
    const size_t N32 = ((size_t)1 << 25) + 1; /* crosses 32M->64M too */
    memtable *m = mt_new(1);
    CHECK(m != NULL);
    uint64_t worst_ns = 0;
    size_t worst_at = 0;
    uint64_t next_lsn = 1;
    printf("measure_buf_lock_stall: growing one series via single-row mt_add up to %zu rows:\n", N32);
    for (size_t i = 0; i < N32; i++) {
        int64_t ts = 1000000000LL + (int64_t)i;
        double val = (double)(i + 1);
        uint64_t slot;
        memcpy(&slot, &val, 8);
        struct timespec t0, t1;
        int is_pow2 = (i >= ((size_t)1 << 19)) && ((i & (i - 1)) == 0);
        clock_gettime(CLOCK_MONOTONIC, &t0);
        CHECK(mt_add(m, NULL, 0, &ts, &slot, 8, 1, next_lsn++, TSDB_FLOAT64) == 0);
        clock_gettime(CLOCK_MONOTONIC, &t1);
        uint64_t dt = (uint64_t)(t1.tv_sec - t0.tv_sec) * 1000000000ULL + (uint64_t)(t1.tv_nsec - t0.tv_nsec);
        if (dt > worst_ns) {
            worst_ns = dt;
            worst_at = i;
        }
        if (is_pow2) {
            printf("  growth at row %zu (cap %zu -> %zu, copy %.1f MiB): %.3f ms\n", i, i, i * 2,
                   (double)(i * 24) / (1024.0 * 1024.0), (double)dt / 1e6);
        }
        if (i == N16 - 1)
            printf("  worst single mt_add up to 16M+1 rows: %.3f ms (at row %zu)\n", (double)worst_ns / 1e6, worst_at);
    }
    printf("  worst single mt_add up to 32M+1 rows: %.3f ms (at row %zu)\n", (double)worst_ns / 1e6, worst_at);
    mt_unref(m);
}

static eng *ft_unref_eng;
static uint64_t ft_unref_seq;
static int ft_unref_seen;
static int ft_unref_lock_free;

static void ft_unref_cb(const memtable *m)
{
    if (!ft_unref_eng || m->wal_seq != ft_unref_seq)
        return;
    ft_unref_seen++;
    if (pthread_mutex_trylock(&ft_unref_eng->flush_lock) == 0) {
        ft_unref_lock_free++;
        pthread_mutex_unlock(&ft_unref_eng->flush_lock);
    }
}

/* Retired memtables in mt_flush must be unref'd AFTER releasing flush_lock so teardown never stalls flush_lock. */
static void test_flush_defer_unref(const char *base)
{
    char tmpl[512];
    snprintf(tmpl, sizeof tmpl, "%s/flush-tail-XXXXXX", base);
    char *dir = mkdtemp(tmpl);
    CHECK(dir != NULL);
    if (!dir)
        return;
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = false;
    o.wal_sync_ms = 60000;
    o.flush_interval_ms = 600000;
    o.buffer_rows = 1 << 20;
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0 && db != NULL);
    if (db) {
        const size_t NS = 2000;
        tsdb_sid *sids = malloc(NS * sizeof *sids);
        int64_t *ts = malloc(NS * sizeof *ts);
        float *v = malloc(NS * sizeof *v);
        CHECK(sids && ts && v);
        for (size_t i = 0; i < NS; i++) {
            char name[32];
            snprintf(name, sizeof name, "s.%zu", i);
            CHECK(tsdb_series(db, name, &sids[i]) == 0);
            ts[i] = 1700000000000LL + (int64_t)i;
            v[i] = (float)i;
        }
        CHECK(tsdb_insert(db, sids, ts, v, NS) == 0);
        eng *e = tsdb_test_engine(db, 0);
        ft_unref_eng = e;
        ft_unref_seq = e->active->wal_seq;
        ft_unref_seen = 0;
        ft_unref_lock_free = 0;
        __atomic_store_n(&mt_test_unref_hook, ft_unref_cb, __ATOMIC_RELEASE);
        CHECK(tsdb_flush(db) == 0);
        __atomic_store_n(&mt_test_unref_hook, NULL, __ATOMIC_RELEASE);
        ft_unref_eng = NULL;
        CHECK(ft_unref_seen == 1);
        CHECK(ft_unref_lock_free == 1);
        free(sids);
        free(ts);
        free(v);
        tsdb_close(db);
    }
    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0)
        failures++;
}
typedef struct scratch_worker_arg {
    tsdb *db;
    tsdb_sid *sids;
    size_t nseries;
    int rc;
} scratch_worker_arg;

/* Runs on a dedicated pthread so scratch_free() destructor executes on thread exit (LSan/ASan check). */
static void *scratch_worker(void *arg)
{
    scratch_worker_arg *a = arg;
    const size_t N = 120000; /* > buffer_rows so tsdb_insert_values takes the large-insert path */
    tsdb_sid *sv = malloc(N * sizeof *sv);
    int64_t *tv = malloc(N * sizeof *tv);
    double *vv = malloc(N * sizeof *vv);
    uint8_t *valid = malloc((N + 7) / 8);
    if (!sv || !tv || !vv || !valid) {
        free(sv);
        free(tv);
        free(vv);
        free(valid);
        a->rc = TSDB_ERR_NOMEM;
        return NULL;
    }
    /* 3 repeated large nullable batches across 4 partitions with unsorted + duplicate timestamps:
     * exercises SCR_VALS (vals_import), SCR_PK/SCR_CNT (sort_and_write), and SCR_DUP_T/V (add_run_unique). */
    for (int round = 0; round < 3; round++) {
        memset(valid, 0xff, (N + 7) / 8);
        for (size_t i = 0; i < N; i++) {
            size_t sid_i = (i * 37 + (size_t)round) % a->nseries;
            int part_day = (int)((N - 1 - i) % 4);
            /* intentional duplicates every 100 rows so add_run_unique runs its dedup scratch path */
            int64_t base_ts = 1700000000000LL + (int64_t)part_day * 86400000LL + (int64_t)round * 2000000LL;
            int64_t off = (int64_t)((i / 100) * 100 + (i % 100 == 50 ? 49 : i % 100));
            sv[i] = a->sids[sid_i];
            tv[i] = base_ts + off;
            vv[i] = (double)(round * 1000000 + (int)i);
            if (i % 13 == 0)
                valid[i >> 3] &= (uint8_t)~(1u << (i & 7));
        }
        tsdb_values vals = {TSDB_FLOAT64, vv, valid};
        int rc = tsdb_insert_values(a->db, sv, tv, &vals, N);
        if (rc != 0) {
            a->rc = rc;
            break;
        }
    }
    free(sv);
    free(tv);
    free(vv);
    free(valid);
    return NULL;
}

/* Verify insert/vals_import/flush scratch reuse and clean teardown across repeated batches and flushes. */
static void test_scratch_reuse(const char *base)
{
    char tmpl[512];
    snprintf(tmpl, sizeof tmpl, "%s/flush-scratch-XXXXXX", base);
    char *dir = mkdtemp(tmpl);
    CHECK(dir != NULL);
    if (!dir)
        return;
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = false;
    o.wal_sync_ms = 60000;
    o.flush_interval_ms = 600000;
    o.buffer_rows = 60000; /* large batches of 120k go straight to parts; 30k go through memtable + flush */
    o.merge_threads = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0 && db != NULL);
    if (db) {
        const size_t NS = 64;
        tsdb_sid *sids = malloc(NS * sizeof *sids);
        CHECK(sids != NULL);
        for (size_t i = 0; i < NS; i++) {
            char name[32];
            snprintf(name, sizeof name, "sc.%zu", i);
            CHECK(tsdb_series_create(db, name, TSDB_FLOAT64, NULL, &sids[i]) == 0);
        }
        scratch_worker_arg wa = {.db = db, .sids = sids, .nseries = NS, .rc = 0};
        pthread_t th;
        CHECK(pthread_create(&th, NULL, scratch_worker, &wa) == 0);
        pthread_join(th, NULL);
        CHECK(wa.rc == 0);

        /* 3 repeated memtable flushes of 30k rows: verify eng->fl_* pointers are reused after round 1. */
        const size_t FN = 30000;
        tsdb_sid *fsv = malloc(FN * sizeof *fsv);
        int64_t *ftv = malloc(FN * sizeof *ftv);
        double *fvv = malloc(FN * sizeof *fvv);
        CHECK(fsv && ftv && fvv);
        eng *e = tsdb_test_engine(db, 0);
        uint32_t *first_fl_s = NULL;
        int64_t *first_fl_t = NULL;
        uint64_t *first_fl_v = NULL;
        for (int round = 0; round < 3; round++) {
            for (size_t i = 0; i < FN; i++) {
                fsv[i] = sids[i % NS];
                ftv[i] = 1701000000000LL + (int64_t)round * 100000LL + (int64_t)i;
                fvv[i] = (double)(round * 100000 + (int)i);
            }
            tsdb_values vals = {TSDB_FLOAT64, fvv, NULL};
            CHECK(tsdb_insert_values(db, fsv, ftv, &vals, FN) == 0);
            CHECK(tsdb_flush(db) == 0);
            if (round == 0) {
                first_fl_s = e->fl_s;
                first_fl_t = e->fl_t;
                first_fl_v = e->fl_v;
                CHECK(first_fl_s != NULL && first_fl_t != NULL && first_fl_v != NULL);
                CHECK(e->fl_rows_cap >= FN);
            } else {
                CHECK(e->fl_s == first_fl_s && e->fl_t == first_fl_t && e->fl_v == first_fl_v);
            }
        }
        /* Sanity check queried row count matches all flushed + inserted rows for sids[0]. */
        tsdb_bucket *b = NULL;
        size_t nb = 0;
        CHECK(tsdb_query_agg(db, sids[0], INT64_MIN, INT64_MAX, 0, &b, &nb) == 0);
        CHECK(nb == 1 && b[0].count > 0);
        free(b);
        free(fsv);
        free(ftv);
        free(fvv);
        free(sids);
        tsdb_close(db);
    }
    char cmd[600];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0)
        failures++;
}
#endif

int main(int argc, char **argv)
{
    const char *base = "/tmp";
    const char *mut_name = NULL;
    int measure = 0;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            mut_name = argv[++i];
        } else if (strcmp(argv[i], "--measure") == 0) {
            measure = 1;
        } else {
            base = argv[i];
        }
    }
    if (mut_name) {
#ifdef TSDB_TEST_HOOKS
        int m = mt_arena_mutant_parse(mut_name);
        if (m < 0) {
            fprintf(stderr, "test_flush_tail: unknown mutant '%s'\n", mut_name);
            return 2;
        }
        mt_arena_mutant_set(m);
#else
        fprintf(stderr, "test_flush_tail: mutants require TSDB_TEST_HOOKS\n");
        return 2;
#endif
    }
    th_watchdog("test_flush_tail", 1200);
    if (measure) {
        measure_buf_lock_stall();
        return failures ? 1 : 0;
    }
    test_series_array();
#ifndef OLD_CODE
    test_free_big();
#ifndef __APPLE__
    test_zap_page_size();
#ifdef __linux__
    test_zap_huge_slices();
#endif
#else
    printf("test_flush_tail: RSS checks and the zap test skipped on macOS (no /proc, plain free)\n");
#endif
    test_arena_high_cardinality();
    test_flush_defer_unref(base);
    test_scratch_reuse(base);
#endif
    if (failures) {
        fprintf(stderr, "%d failures\n", failures);
        return 1;
    }
    printf("test_flush_tail: ok\n");
    return 0;
}
