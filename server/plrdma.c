/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The verbs transport under peerlink: the pool, the connections and their struct pl_transport. The design is in
 * plrdma.h; this file calls the verbs only through struct plr_ops (server/plrdma_dl.c for libibverbs, tests/plr_fake.h
 * for the tests), so it compiles on every platform and links no RDMA library.
 */
#include "plrdma.h"
#include "../src/compat.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
static inline void plr_cpu_relax(void) { _mm_pause(); }
#elif defined(__aarch64__)
static inline void plr_cpu_relax(void) { __asm__ __volatile__("yield" ::: "memory"); }
#else
static inline void plr_cpu_relax(void) {}
#endif

int plrdma_mutant;
int plrdma_drain_ms = PLR_DRAIN_MS;
#ifdef TSDB_TEST_HOOKS
int plrdma_test_fake_hugetlb;
#endif

static _Atomic uint64_t g_credit_stalls;
static _Atomic uint64_t g_rnr_retries;
static _Atomic uint64_t g_qp_errors;

#define GST_INC(x) __atomic_add_fetch(&(x), 1, __ATOMIC_RELAXED)

enum { MSG_DATA = 1, MSG_CREDIT = 2 };
enum { WR_RECV = 1, WR_SEND = 2, WR_MARK = 3 };
#define WR(kind, i) (((uint64_t)(kind) << 32) | (uint32_t)(i))
#define MARK_SEND 1u
#define MARK_RECV 2u
/* The counters have one writer, the link thread, and are read by plr_conn_stats from any thread: relaxed atomics, and a
 * load and a store rather than a locked add (one writer needs no read-modify-write) */
#define ST_ADD(c, f, n) __atomic_store_n(&(c)->st.f, __atomic_load_n(&(c)->st.f, __ATOMIC_RELAXED) + (uint64_t)(n), \
                                         __ATOMIC_RELAXED)
#define ST_SET(c, f, v) __atomic_store_n(&(c)->st.f, (uint64_t)(v), __ATOMIC_RELAXED)

/* the slots of a connection: data receives, control receives, sends */
struct win {
    uint16_t d, k, s;
};

struct plr_pool {
    const struct plr_ops *ops;
    struct plr_pool_cfg cfg;
    struct plr_dev *dev;
    struct plr_port port;
    uint8_t *base;
    size_t bytes;
    size_t mmap_bytes; /* actual mmap length (2 MiB-rounded for MAP_HUGETLB so munmap never returns EINVAL) */
    struct plr_mr *mr;
    uint32_t lkey;
    pthread_mutex_t mu; /* a leaf: the free list and the counters */
    uint32_t *free, nfree, nslots, lost, conns;
    uint32_t res_slots, res_conns; /* slots/conns reserved by in-flight CM upgrades before plr_conn_new_cm_sized */
    /* plr_pool_expect (under mu): the connections to come in all (0: nobody said), the same with the spare ones, and
     * what each gets without taking from another: the pool divided by them, at most the configured window */
    uint32_t expect, plan;
    struct win share;
    /* 0, or the share's data slots << 16 | send slots while the free slots do not cover the connections still to come:
     * every connection above it gives slots back as they come free (retire_rx, shrink_tx). Written under mu, read by
     * the links' threads without it. */
    _Atomic uint64_t shrink_to;
    void (*on_free)(void *arg, const void *slot, size_t n);
    void *on_free_arg;
#ifdef TSDB_TEST_HOOKS
    /* TSDB_PLRDMA_TEST hooks (qperr=N, qperr_file=PATH; 0/empty when unset) */
    uint64_t test_qperr_every;
    _Atomic uint64_t test_qperr_ctr;
    _Atomic uint64_t test_qperr_chk_ns;
    char test_qperr_file[PATH_MAX];
#endif
};

struct rslot {
    uint32_t len, off; /* a received DATA message: its payload, and how much of it the link read */
};

struct plr_conn {
    struct pl_transport t;
    struct plr_pool *pool;
    const struct plr_ops *ops;
    struct plr_qp *qp;
    uint32_t qpn, psn;
    uint16_t R, D, K, S; /* receive slots (D data + K control), send slots */
    uint32_t *slots;     /* pool slot numbers: [0, R) receive, [R, R + S) send */
    struct plr_ep peer;
    uint32_t room; /* the most stream bytes one message carries */
    int started, have_slots;
    /* receive: the DATA messages arrived and not read whole, in order */
    struct rslot *rs;
    uint16_t *rq;
    uint16_t rq_head, rq_n;
    int posted_rx;
    /* send: the slots in flight, a ring from s_head */
    uint16_t s_head, s_n, unsig, sig_every;
    uint32_t *s_len;
    int cr_data, cr_ctl, owed_data, owed_ctl;
    int err, ended, want, ak;
    int wc_err;      /* err came from a completion in error: what a peer's exit can look like before its anchor's EOF */
    int anchor_byte; /* the peer said on the anchor that its queue pair failed */
#ifdef TSDB_TEST_HOOKS
    int test_qperr_arm, test_qperr_fired;
#endif
    unsigned marks;
    struct pl_transport *anchor;
    const struct plr_cm_ops *cm_ops; /* non-NULL when QP was set up via rdma_cm (Option C) */
    struct plr_cm_id *cm_id;
    uint32_t poll_us; /* busy-poll CQ before sleeping (cluster.peer.rdma.poll_us) */
    uint64_t ahead, done_unrep; /* PLR_MUT_WRITTENCQE */
    pthread_mutex_t mu;         /* serializes RX/TX/poll/arm when mt != 0 (client RDMA worker-direct TX) */
    int mt, mu_init;
    struct plr_conn_stats st;
};

static uint8_t *slot_at(const struct plr_conn *c, uint32_t i)
{
    return c->pool->base + (size_t)c->slots[i] * c->pool->cfg.slot;
}

static void put16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
}
static void put32(uint8_t *p, uint32_t v)
{
    for (int i = 0; i < 4; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}
static uint16_t get16(const uint8_t *p) { return (uint16_t)(p[0] | p[1] << 8); }
static uint32_t get32(const uint8_t *p)
{
    return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}
static uint64_t get64(const uint8_t *p) { return (uint64_t)get32(p) | ((uint64_t)get32(p + 4) << 32); }

static int ct_eq(const uint8_t *a, const uint8_t *b, size_t n)
{
    volatile uint8_t d = 0;
    for (size_t i = 0; i < n; i++)
        d = (uint8_t)(d | (a[i] ^ b[i]));
    return d == 0;
}

static void wipe_bytes(void *p, size_t n)
{
    volatile uint8_t *v = p;
    for (size_t i = 0; i < n; i++)
        v[i] = 0;
}

/* ------------------------------------------------------------------------------------------------- the pool */

static uint64_t mono_ns_rdma(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ull + (uint64_t)t.tv_nsec;
}

#ifdef TSDB_TEST_HOOKS
static int parse_u64_strict(const char *s, size_t len, uint64_t *out)
{
    if (!len || s[0] < '0' || s[0] > '9' || len >= 32)
        return -1;
    char tmp[32];
    memcpy(tmp, s, len);
    tmp[len] = '\0';
    errno = 0;
    char *end = NULL;
    unsigned long long v = strtoull(tmp, &end, 10);
    if (errno == ERANGE || end != tmp + len)
        return -1;
    *out = (uint64_t)v;
    return 0;
}

/* Parse TSDB_PLRDMA_TEST (comma-separated: qperr=N, qperr_file=PATH, rnr_retry=N, slot=N, data=N, ctl=N, send=N). */
static int parse_test_env(struct plr_pool_cfg *cfg, uint64_t *qperr_every, char *qperr_file, size_t qf_len,
                          char *err, size_t errlen)
{
    *qperr_every = 0;
    qperr_file[0] = '\0';
    const char *env = getenv("TSDB_PLRDMA_TEST");
    if (!env || !*env)
        return 0;
    for (const char *p = env; *p;) {
        const char *comma = strchr(p, ',');
        size_t tlen = comma ? (size_t)(comma - p) : strlen(p);
        if (tlen > 0) {
            uint64_t v = 0;
            if (tlen >= 6 && !strncmp(p, "qperr=", 6)) {
                if (parse_u64_strict(p + 6, tlen - 6, &v) < 0) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid qperr value");
                    goto bad;
                }
                *qperr_every = v;
            } else if (tlen >= 11 && !strncmp(p, "qperr_file=", 11)) {
                size_t plen = tlen - 11;
                if (plen >= qf_len) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST qperr_file path exceeds %zu bytes", qf_len - 1);
                    goto bad;
                }
                memcpy(qperr_file, p + 11, plen);
                qperr_file[plen] = '\0';
            } else if (tlen >= 10 && !strncmp(p, "rnr_retry=", 10)) {
                if (parse_u64_strict(p + 10, tlen - 10, &v) < 0 || v > 7) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid rnr_retry (must be 0 to 7)");
                    goto bad;
                }
                cfg->rnr_retry = (uint8_t)v;
            } else if (tlen >= 5 && !strncmp(p, "slot=", 5)) {
                if (parse_u64_strict(p + 5, tlen - 5, &v) < 0 || v < 1024 || v > (1u << 24) || (v % 64) != 0) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid slot (must be 1024 to %u, multiple of 64)",
                             1u << 24);
                    goto bad;
                }
                cfg->slot = (uint32_t)v;
            } else if (tlen >= 5 && !strncmp(p, "data=", 5)) {
                if (parse_u64_strict(p + 5, tlen - 5, &v) < 0 || v < 1 || v > 65535) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid data slots (must be 1 to 65535)");
                    goto bad;
                }
                cfg->data_slots = (uint16_t)v;
            } else if (tlen >= 4 && !strncmp(p, "ctl=", 4)) {
                if (parse_u64_strict(p + 4, tlen - 4, &v) < 0 || v < PLR_CTL_MIN || v > PLR_CTL_MAX) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid ctl slots (must be %d to %d)", PLR_CTL_MIN,
                             PLR_CTL_MAX);
                    goto bad;
                }
                cfg->ctl_slots = (uint16_t)v;
            } else if (tlen >= 5 && !strncmp(p, "send=", 5)) {
                if (parse_u64_strict(p + 5, tlen - 5, &v) < 0 || v < 2 || v > 65535) {
                    snprintf(err, errlen, "RDMA: TSDB_PLRDMA_TEST invalid send slots (must be 2 to 65535)");
                    goto bad;
                }
                cfg->send_slots = (uint16_t)v;
            }
        }
        if (!comma)
            break;
        p = comma + 1;
    }
    return 0;
bad:
    *qperr_every = 0;
    qperr_file[0] = '\0';
    errno = EINVAL;
    return -1;
}
#endif

#if defined(__linux__) && defined(MAP_HUGETLB)
#if defined(MAP_HUGE_2MB)
#define PLR_MAP_HUGE_2MB MAP_HUGE_2MB
#elif defined(MAP_HUGE_SHIFT)
#define PLR_MAP_HUGE_2MB (21 << MAP_HUGE_SHIFT)
#endif
#endif

/* Map an RDMA pool: on Linux for pools >= 2 MiB, try pre-reserved 2 MiB HugeTLB pages first when
 * try_hugetlb is non-zero (reduces HCA MTT/MR page table entries by 512x), then fall back to a
 * 2 MiB-aligned anonymous mapping via tsdb_mmap_huge + MADV_HUGEPAGE (RDMA pools are mapped once
 * at startup outside engine locks). Stores the exact mapping length in *mmap_bytes_out so munmap()
 * always passes a huge-page-aligned size for MAP_HUGETLB, and reports in *used_hugetlb_out whether
 * MAP_HUGETLB succeeded. */
static void *plr_pool_mmap(size_t bytes, int try_hugetlb, size_t *mmap_bytes_out, int *used_hugetlb_out)
{
    *mmap_bytes_out = bytes;
    *used_hugetlb_out = 0;
#ifdef __linux__
    const size_t hp = TSDB_HUGEPAGE_BYTES;
    if (bytes >= hp) {
#ifdef TSDB_TEST_HOOKS
        if (try_hugetlb && __atomic_load_n(&plrdma_test_fake_hugetlb, __ATOMIC_RELAXED)) {
            void *p = tsdb_mmap_huge(bytes);
            if (p != MAP_FAILED) {
                *used_hugetlb_out = 1;
                return p;
            }
        }
#endif
#if defined(MAP_HUGETLB) && defined(PLR_MAP_HUGE_2MB)
        if (try_hugetlb && bytes <= SIZE_MAX - (hp - 1)) {
            size_t hp_bytes = (bytes + hp - 1) & ~(hp - 1);
            void *p = mmap(NULL, hp_bytes, PROT_READ | PROT_WRITE,
                           MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | PLR_MAP_HUGE_2MB, -1, 0);
            if (p != MAP_FAILED) {
                *mmap_bytes_out = hp_bytes;
                *used_hugetlb_out = 1;
                return p;
            }
        }
#else
        (void)try_hugetlb;
#endif
        void *p = tsdb_mmap_huge(bytes);
#ifdef MADV_HUGEPAGE
        if (p != MAP_FAILED)
            (void)madvise(p, bytes, MADV_HUGEPAGE);
#endif
        return p;
    }
#else
    (void)try_hugetlb;
#endif
    return mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
}

static uint32_t win_n(const struct win *w) { return (uint32_t)w->d + w->k + w->s; }

static struct win win_def(const struct plr_pool *p)
{
    return (struct win){p->cfg.data_slots, p->cfg.ctl_slots, p->cfg.send_slots};
}

/* The smallest window a connection runs with: slow (a credit comes back for every message), but it runs. The control
 * slots are never fewer than configured: an rdma_cm OFFER names the pool's number before the connection exists. */
static struct win win_min(const struct plr_pool *p)
{
    return (struct win){p->cfg.data_slots < 2 ? p->cfg.data_slots : 2, p->cfg.ctl_slots, 2};
}

void plr_pool_shape(uint32_t mb, struct plr_pool_cfg *pc)
{
    pc->pool_bytes = (size_t)mb << 20;
    if (mb <= 2) { /* under an 8 MiB memlock limit */
        pc->slot = 2048;
        pc->data_slots = 4;
        pc->ctl_slots = 4;
        pc->send_slots = 8;
    } else if (mb < 16) {
        pc->slot = 8192;
        pc->data_slots = 6;
        pc->ctl_slots = 4;
        pc->send_slots = 10;
    } else if (mb >= 1024) { /* 4 MiB window, 4x fewer work requests than 64 KiB */
        pc->slot = 262144;
        pc->data_slots = 16;
        pc->ctl_slots = 4;
        pc->send_slots = 16;
    } else if (mb >= 256) { /* 3 MiB window */
        pc->slot = 131072;
        pc->data_slots = 24;
        pc->ctl_slots = 4;
        pc->send_slots = 24;
    } else if (mb >= 128) { /* 1 MiB window */
        pc->slot = 65536;
        pc->data_slots = 16;
        pc->ctl_slots = 4;
        pc->send_slots = 16;
    } /* else the default: 32 KiB x 12 */
    if (mb >= 64)
        pc->min_conns = 56; /* until plr_pool_expect says how many links there are: 7 peers x 8 kinds */
}

uint32_t plr_pool_mb_for(uint32_t conns)
{
    for (uint32_t mb = 64; mb < 65536; mb++) {
        struct plr_pool p = {.cfg = PLR_POOL_CFG_DEFAULT};
        plr_pool_shape(mb, &p.cfg);
        struct win min = win_min(&p);
        if (p.cfg.pool_bytes / p.cfg.slot / win_n(&min) >= conns)
            return mb;
    }
    return 65536;
}

struct plr_pool *plr_pool_open(const struct plr_ops *ops, const struct plr_pool_cfg *cfg_in, char *err, size_t errlen)
{
    if (!ops) {
        snprintf(err, errlen, "RDMA: no verbs");
        errno = ENOSYS;
        return NULL;
    }
    struct plr_pool_cfg lcfg = *cfg_in;
#ifdef TSDB_TEST_HOOKS
    uint64_t qperr_every = 0;
    char qperr_file[PATH_MAX];
    if (parse_test_env(&lcfg, &qperr_every, qperr_file, sizeof qperr_file, err, errlen) < 0)
        return NULL;
#endif
    const struct plr_pool_cfg *cfg = &lcfg;
    if (cfg->rnr_retry > 7) {
        snprintf(err, errlen, "RDMA: rnr_retry %u must be 0 to 7", (unsigned)cfg->rnr_retry);
        errno = EINVAL;
        return NULL;
    }
    if (cfg->ctl_slots < PLR_CTL_MIN || cfg->ctl_slots > PLR_CTL_MAX ||
        (uint32_t)cfg->data_slots + cfg->ctl_slots > 65535) {
        snprintf(err, errlen,
                 "RDMA: %u control slots and %u data slots per connection: the control slots must be %d to %d and the "
                 "two together at most 65535",
                 (unsigned)cfg->ctl_slots, (unsigned)cfg->data_slots, PLR_CTL_MIN, PLR_CTL_MAX);
        errno = EINVAL;
        return NULL;
    }
    if (cfg->slot < 1024 || cfg->slot > (1u << 24) || cfg->slot % 64) {
        snprintf(err, errlen, "RDMA: slot size %u must be a multiple of 64 between 1024 and %u", (unsigned)cfg->slot,
                 1u << 24);
        errno = EINVAL;
        return NULL;
    }
    if (cfg->data_slots < 1 || cfg->send_slots < 2 ||
        cfg->pool_bytes < (size_t)cfg->slot * (cfg->data_slots + cfg->ctl_slots + cfg->send_slots)) {
        snprintf(err, errlen, "RDMA: a pool of %zu bytes cannot hold one connection's slots (%u of %u bytes)",
                 cfg->pool_bytes, (unsigned)(cfg->data_slots + cfg->ctl_slots + cfg->send_slots), (unsigned)cfg->slot);
        errno = EINVAL;
        return NULL;
    }
    size_t bytes = cfg->pool_bytes / cfg->slot * cfg->slot;
    struct rlimit rl;
    if (getrlimit(RLIMIT_MEMLOCK, &rl) == 0 && rl.rlim_cur != RLIM_INFINITY && (uint64_t)rl.rlim_cur < bytes) {
        snprintf(err, errlen,
                 "RDMA: the locked-memory limit (RLIMIT_MEMLOCK, %" PRIu64 " KiB) is below the registered pool's %zu "
                 "KiB: raise LimitMEMLOCK or lower cluster.peer.rdma.pool_mb (the queue pairs' buffers and io_uring's "
                 "rings count against the same limit: leave room for them)",
                 (uint64_t)rl.rlim_cur / 1024, bytes / 1024);
        errno = ENOMEM;
        return NULL;
    }
    struct plr_pool *p = calloc(1, sizeof *p);
    if (!p) {
        snprintf(err, errlen, "RDMA: out of memory");
        return NULL;
    }
    p->ops = ops;
    p->cfg = *cfg;
    p->bytes = bytes;
    p->nslots = (uint32_t)(bytes / cfg->slot);
#ifdef TSDB_TEST_HOOKS
    p->test_qperr_every = qperr_every;
    if (qperr_file[0]) {
        int n = snprintf(p->test_qperr_file, sizeof p->test_qperr_file, "%s", qperr_file);
        if (n < 0 || (size_t)n >= sizeof p->test_qperr_file)
            p->test_qperr_file[0] = '\0';
    }
#endif
    pthread_mutex_init(&p->mu, NULL);
    if (ops->dev_open(cfg->dev, cfg->port, &p->dev, &p->port, err, errlen) < 0) {
        pthread_mutex_destroy(&p->mu);
        free(p);
        return NULL;
    }
    const char *ht = getenv("TSDB_RDMA_HUGETLB");
    int try_hugetlb = !(ht && strcmp(ht, "0") == 0);
    int used_hugetlb = 0;
    p->base = plr_pool_mmap(bytes, try_hugetlb, &p->mmap_bytes, &used_hugetlb);
    p->free = malloc(sizeof *p->free * p->nslots);
    if (p->base == MAP_FAILED || !p->free) {
        snprintf(err, errlen, "RDMA: cannot map a pool of %zu bytes", bytes);
        goto fail;
    }
    p->mr = ops->reg(p->dev, p->base, bytes, &p->lkey);
    if (!p->mr && used_hugetlb) {
        /* Some verb configurations (e.g. RDMAV_FORK_SAFE without RDMAV_HUGEPAGES_SAFE) reject
         * registering HugeTLB memory: fall back to 2 MiB-aligned anonymous THP memory and retry. */
        munmap(p->base, p->mmap_bytes);
        p->base = plr_pool_mmap(bytes, 0, &p->mmap_bytes, &used_hugetlb);
        if (p->base == MAP_FAILED) {
            snprintf(err, errlen, "RDMA: cannot map a pool of %zu bytes", bytes);
            goto fail;
        }
        p->mr = ops->reg(p->dev, p->base, bytes, &p->lkey);
    }
    if (!p->mr) {
        snprintf(err, errlen, "RDMA: registering the pool of %zu KiB failed: %s", bytes / 1024, strerror(errno));
        goto fail;
    }
    for (uint32_t i = 0; i < p->nslots; i++)
        p->free[i] = p->nslots - 1 - i;
    p->nfree = p->nslots;
    return p;
fail:;
    int e = errno ? errno : ENOMEM;
    if (p->base != MAP_FAILED && p->base)
        munmap(p->base, p->mmap_bytes);
    free(p->free);
    ops->dev_close(p->dev);
    pthread_mutex_destroy(&p->mu);
    free(p);
    errno = e;
    return NULL;
}

void plr_pool_close(struct plr_pool *p)
{
    if (!p)
        return;
    pthread_mutex_lock(&p->mu);
    uint32_t open = (uint32_t)p->conns;
    pthread_mutex_unlock(&p->mu);
    if (open) { /* a server that stops beside a hung disk leaves the chunk server's links running (chunksrv_close) */
        fprintf(stderr, "peerlink: rdma: %u connections are still open: their pool stays until the process ends\n", open);
        return;
    }
    p->ops->dereg(p->mr);
    p->ops->dev_close(p->dev);
    munmap(p->base, p->mmap_bytes);
    free(p->free);
    pthread_mutex_destroy(&p->mu);
    free(p);
}

void plr_pool_stats(struct plr_pool *p, struct plr_pool_stats *st)
{
    pthread_mutex_lock(&p->mu);
    *st = (struct plr_pool_stats){p->nslots, p->nfree, p->lost, p->conns};
    pthread_mutex_unlock(&p->mu);
}

const struct plr_port *plr_pool_port(const struct plr_pool *p) { return &p->port; }

void plr_pool_test_on_free(struct plr_pool *p, void (*fn)(void *arg, const void *slot, size_t n), void *arg)
{
    p->on_free = fn;
    p->on_free_arg = arg;
}

/* the window of each of n connections that divide the pool evenly, between the smallest and the configured one */
static struct win win_share(const struct plr_pool *p, uint32_t n)
{
    struct win def = win_def(p), min = win_min(p);
    uint32_t per = p->nslots / n;
    if (per >= win_n(&def))
        return def;
    if (per <= win_n(&min))
        return min;
    uint32_t room = per - def.k, d = room * def.d / ((uint32_t)def.d + def.s);
    if (d < min.d)
        d = min.d;
    if (room - d < min.s)
        d = room - min.s;
    return (struct win){(uint16_t)d, def.k, (uint16_t)(room - d < def.s ? room - d : def.s)};
}

/* under mu, after every change of the free slots, the connections or the expectation */
static void pool_note(struct plr_pool *p)
{
    uint64_t to = 0;
    uint32_t used = p->conns + p->res_conns, avail = p->nfree > p->res_slots ? p->nfree - p->res_slots : 0;
    if (used < p->expect && avail < (uint64_t)(p->expect - used) * win_n(&p->share) && plrdma_mutant != PLR_MUT_NOSHRINK)
        to = (uint64_t)p->share.d << 16 | p->share.s;
    atomic_store_explicit(&p->shrink_to, to, memory_order_relaxed);
}

uint32_t plr_pool_expect(struct plr_pool *p, uint32_t conns, uint32_t spare, struct plr_pool_plan *plan)
{
    pthread_mutex_lock(&p->mu);
    p->expect = plrdma_mutant == PLR_MUT_NOSHARE ? 0 : conns;
    p->plan = conns + spare;
    p->share = conns ? win_share(p, p->plan) : win_def(p);
    pool_note(p);
    struct win min = win_min(p);
    uint64_t need = (uint64_t)conns * win_n(&min);
    *plan = (struct plr_pool_plan){p->nslots, p->share.d, p->share.k, p->share.s};
    uint32_t fits = p->nslots / win_n(&min);
    pthread_mutex_unlock(&p->mu);
    return need > p->nslots ? fits : conns;
}

/* May a connection take `want` slots, more than the `unit` every connection has a claim to? Only when the pool still
 * holds a unit for each of the others (pools without an expectation: cfg.min_conns, 0 for no such claim). */
static int headroom_allows(const struct plr_pool *p, uint32_t avail, uint32_t used_conns, uint32_t want, uint32_t unit)
{
    if (avail < want)
        return 0;
    uint32_t claims = p->expect ? p->plan : p->cfg.min_conns;
    if (!claims || plrdma_mutant == PLR_MUT_NOHEADROOM)
        return 1;
    return (used_conns + 1) + (avail - want) / unit >= claims;
}

/* The window of the next connection, under mu: what it asked for (*w) when the others keep theirs, else the share (or
 * the configured window while nobody said how many come), and with an expectation set the smallest one when not even the
 * share is free: a link on few slots beats a link that is refused, and the wider ones are giving slots back meanwhile
 * (shrink_to). Its slots, or 0 when it is refused. */
static uint32_t win_pick(const struct plr_pool *p, uint32_t avail, uint32_t used_conns, struct win *w)
{
    struct win unit = p->expect ? p->share : win_def(p), min = win_min(p);
    if (win_n(w) > win_n(&unit) && !headroom_allows(p, avail, used_conns, win_n(w), win_n(&unit)))
        *w = unit;
    if (avail < win_n(w) && p->expect)
        *w = min;
    return avail >= win_n(w) ? win_n(w) : 0;
}

/* *w: the window asked for, and on 0 the one taken; `out` has room for the larger of it and the configured one */
static int pool_take(struct plr_pool *p, uint32_t *out, struct win *w)
{
    pthread_mutex_lock(&p->mu);
    uint32_t avail = p->nfree > p->res_slots ? p->nfree - p->res_slots : 0;
    uint32_t take = win_pick(p, avail, p->conns + p->res_conns, w);
    if (take) {
        for (uint32_t i = 0; i < take; i++)
            out[i] = p->free[--p->nfree];
        p->conns++;
        pool_note(p);
    }
    pthread_mutex_unlock(&p->mu);
    return take ? 0 : -1;
}

/* exactly `want` slots, which an OFFER or ACCEPT may have named already: res_slots, what was reserved for them */
static int pool_take_cm(struct plr_pool *p, uint32_t *out, uint32_t want, uint32_t *res_slots)
{
    uint32_t res = res_slots ? *res_slots : 0;
    pthread_mutex_lock(&p->mu);
    uint32_t other_res = res && p->res_slots >= res ? p->res_slots - res : p->res_slots;
    uint32_t other_conns = res && p->res_conns > 0 ? p->res_conns - 1 : p->res_conns;
    uint32_t avail = p->nfree > other_res ? p->nfree - other_res : 0;
    struct win unit = p->expect ? p->share : win_def(p);
    int ok = avail >= want;
    if (ok && !res && want > win_n(&unit)) /* a reservation passed this check when it was made */
        ok = headroom_allows(p, avail, p->conns + other_conns, want, win_n(&unit));
    if (!ok) {
        pthread_mutex_unlock(&p->mu);
        return -1;
    }
    for (uint32_t i = 0; i < want; i++)
        out[i] = p->free[--p->nfree];
    p->conns++;
    if (res && p->res_slots >= res && p->res_conns > 0) {
        p->res_slots -= res;
        p->res_conns--;
        *res_slots = 0;
    }
    pool_note(p);
    pthread_mutex_unlock(&p->mu);
    return 0;
}

/* Slots back to the pool: of a connection whose queue pair is gone (conns 1; lost: a drain that did not finish keeps
 * them out for good), or some of a live one that nothing posted names any more (conns 0). */
static void pool_give(struct plr_pool *p, const uint32_t *s, uint32_t n, int lost, uint32_t conns)
{
    if (!lost && p->on_free)
        for (uint32_t i = 0; i < n; i++)
            p->on_free(p->on_free_arg, p->base + (size_t)s[i] * p->cfg.slot, p->cfg.slot);
    pthread_mutex_lock(&p->mu);
    if (lost)
        p->lost += n;
    else
        for (uint32_t i = 0; i < n; i++)
            p->free[p->nfree++] = s[i];
    p->conns -= conns;
    pool_note(p);
    pthread_mutex_unlock(&p->mu);
}

/* ------------------------------------------------------------------------------------------------- endpoints */

void plr_ep_encode(const struct plr_ep *e, uint8_t out[PLR_EP_LEN])
{
    memset(out, 0, PLR_EP_LEN);
    out[0] = 1; /* the layout's version */
    out[1] = e->mtu;
    out[2] = e->link_layer;
    out[3] = e->port;
    put16(out + 4, e->lid);
    memcpy(out + 6, e->gid, 16);
    put32(out + 22, e->qpn);
    put32(out + 26, e->psn);
    put32(out + 30, e->slot);
    put16(out + 34, e->data);
    put16(out + 36, e->ctl);
    out[38] = e->flags;
}

int plr_ep_decode(struct plr_ep *e, const uint8_t *in, size_t n)
{
    if (n < PLR_EP_LEN || in[0] != 1)
        goto bad;
    e->mtu = in[1];
    e->link_layer = in[2];
    e->port = in[3];
    e->lid = get16(in + 4);
    memcpy(e->gid, in + 6, 16);
    e->qpn = get32(in + 22);
    e->psn = get32(in + 26);
    e->slot = get32(in + 30);
    e->data = get16(in + 34);
    e->ctl = get16(in + 36);
    e->flags = in[38];
    if (e->mtu < 1 || e->mtu > 5 || (e->link_layer != PLR_LL_IB && e->link_layer != PLR_LL_ETH) ||
        e->qpn >= 1u << 24 || e->psn >= 1u << 24 || e->slot < 1024 || e->slot > (1u << 24) || !e->data ||
        e->ctl < PLR_CTL_MIN || e->ctl > PLR_CTL_MAX || (uint32_t)e->data + e->ctl > 65535 ||
        (e->flags & ~PLR_EP_F_CM) != 0)
        goto bad;
    return 0;
bad:
    errno = EPROTO;
    return -1;
}

static int resolve_conn_slots(const struct plr_pool *p, uint16_t req_d, uint16_t req_k, uint16_t req_s,
                              uint16_t *out_d, uint16_t *out_k, uint16_t *out_s)
{
    uint16_t d = req_d ? req_d : p->cfg.data_slots;
    uint16_t k = req_k ? req_k : p->cfg.ctl_slots;
    uint16_t s = req_s ? req_s : p->cfg.send_slots;
    if (k < PLR_CTL_MIN)
        k = PLR_CTL_MIN;
    if (k > PLR_CTL_MAX)
        k = PLR_CTL_MAX;
    if (d < 1)
        d = 1;
    if (s < 2)
        s = 2;
    int clamped = 0;
    if ((uint32_t)d + k > 65535 || (uint32_t)d + k + s > p->nslots) {
        d = p->cfg.data_slots;
        k = p->cfg.ctl_slots;
        s = p->cfg.send_slots;
        clamped = 1;
    }
    *out_d = d;
    *out_k = k;
    *out_s = s;
    return clamped;
}

uint32_t plr_pool_reserve_slots(struct plr_pool *p, uint16_t req_data, uint16_t req_ctl, uint16_t req_send,
                                uint16_t *out_data, uint16_t *out_ctl, uint16_t *out_send)
{
    struct win w;
    resolve_conn_slots(p, req_data, req_ctl, req_send, &w.d, &w.k, &w.s);
    pthread_mutex_lock(&p->mu);
    uint32_t avail = p->nfree > p->res_slots ? p->nfree - p->res_slots : 0;
    uint32_t reserved = win_pick(p, avail, p->conns + p->res_conns, &w);
    if (reserved) {
        p->res_slots += reserved;
        p->res_conns++;
        pool_note(p);
    }
    pthread_mutex_unlock(&p->mu);
    *out_data = w.d;
    *out_ctl = w.k;
    *out_send = w.s;
    return reserved;
}

void plr_pool_unreserve_slots(struct plr_pool *p, uint32_t reserved)
{
    if (!p || !reserved)
        return;
    pthread_mutex_lock(&p->mu);
    if (p->res_slots >= reserved)
        p->res_slots -= reserved;
    else
        p->res_slots = 0;
    if (p->res_conns > 0)
        p->res_conns--;
    pool_note(p);
    pthread_mutex_unlock(&p->mu);
}

void plr_pool_ep_sized(const struct plr_pool *p, uint8_t flags, uint16_t data_slots, uint16_t ctl_slots,
                       uint16_t send_slots, struct plr_ep *o)
{
    uint16_t d, k, s;
    resolve_conn_slots(p, data_slots, ctl_slots, send_slots, &d, &k, &s);
    memset(o, 0, sizeof *o);
    o->lid = p->port.lid;
    memcpy(o->gid, p->port.gid, 16);
    o->mtu = p->port.mtu;
    o->link_layer = p->port.link_layer;
    o->port = p->port.port;
    o->slot = p->cfg.slot;
    o->data = d;
    o->ctl = k;
    o->flags = flags;
}

void plr_pool_ep(const struct plr_pool *p, uint8_t flags, struct plr_ep *o)
{
    plr_pool_ep_sized(p, flags, 0, 0, 0, o);
}

void plr_cm_addr_encode(const struct plr_cm_addr *a, uint8_t out[PLR_CM_ADDR_LEN])
{
    memset(out, 0, PLR_CM_ADDR_LEN);
    out[0] = a->af;
    put16(out + 2, a->port);
    memcpy(out + 4, a->ip, a->af == 4 ? 4 : 16);
}

int plr_cm_addr_decode(struct plr_cm_addr *a, const uint8_t *in, size_t n)
{
    if (n < PLR_CM_ADDR_LEN)
        goto bad;
    a->af = in[0];
    a->port = get16(in + 2);
    memcpy(a->ip, in + 4, 16);
    if ((a->af != 4 && a->af != 6) || !a->port)
        goto bad;
    if (a->af == 4) {
        for (int i = 4; i < 16; i++)
            if (a->ip[i] != 0)
                goto bad;
    }
    return 0;
bad:
    errno = EPROTO;
    return -1;
}

/* ------------------------------------------------------------------------------------------------- connections */

static void fail(struct plr_conn *c, int e)
{
    if (!c->err)
        c->err = e ? e : EIO;
}

#define PLR_BATCH_MAX 64

static void repost(struct plr_conn *c, uint32_t i)
{
    if (c->ops->post_recv(c->qp, WR(WR_RECV, i), slot_at(c, i), c->pool->cfg.slot, c->pool->lkey) < 0) {
        fail(c, errno);
        return;
    }
    c->posted_rx++;
}

static void repost_batch(struct plr_conn *c, const uint16_t *idxs, int count)
{
    if (count <= 0 || c->err)
        return;
    if (count == 1 || !c->ops->post_recv_batch) {
        for (int i = 0; i < count && !c->err; i++)
            repost(c, idxs[i]);
        return;
    }
    int off = 0;
    while (off < count && !c->err) {
        int m = count - off;
        if (m > PLR_BATCH_MAX)
            m = PLR_BATCH_MAX;
        struct plr_recv_wr wrs[PLR_BATCH_MAX];
        for (int i = 0; i < m; i++) {
            uint32_t idx = idxs[off + i];
            wrs[i] = (struct plr_recv_wr){WR(WR_RECV, idx), slot_at(c, idx), c->pool->cfg.slot, c->pool->lkey};
        }
        int done = c->ops->post_recv_batch(c->qp, wrs, m);
        if (done > 0)
            c->posted_rx += done;
        if (done < m) {
            fail(c, errno);
            return;
        }
        off += m;
    }
}

static int post_sends(struct plr_conn *c, const struct plr_send_wr *wrs, int count)
{
    if (count > 1 && c->ops->post_send_batch)
        return c->ops->post_send_batch(c->qp, wrs, count);
    for (int i = 0; i < count; i++) {
        if (c->ops->post_send(c->qp, wrs[i].id, wrs[i].p, wrs[i].n, wrs[i].lkey, wrs[i].signaled) < 0)
            return i;
    }
    return count;
}

#define SLOT_GONE UINT32_MAX /* c->slots[i]: given back to the pool before the connection's end */

/* A live connection gives slots back (pool->shrink_to). No message says so and none is needed: a data slot whose bytes
 * were read is simply not posted again and its credit not returned, so the peer's window ends up smaller by one; the
 * send slots are this side's own business. Every link hears a PING or a PONG a second, so an idle one shrinks too. */
static void retire_rx(struct plr_conn *c, uint32_t i)
{
    pool_give(c->pool, &c->slots[i], 1, 0, 0);
    c->slots[i] = SLOT_GONE;
    c->D--; /* maybe_credit's quarter is of the slots still posted: of the old ring it might never be reached again */
}

static void shrink_tx(struct plr_conn *c, uint16_t s)
{
    /* The ring loses its tail once nothing in flight lies there. Strictly below: the ring must not come out full, or
     * no next send would be signalled and nothing would ever free it. */
    if (c->s_head + c->s_n >= s && plrdma_mutant != PLR_MUT_SHRINKLIVE) {
        c->sig_every = 1; /* until then every send is signalled, so that the head passes every position */
        return;
    }
    pool_give(c->pool, c->slots + c->R + s, (uint32_t)(c->S - s), 0, 0);
    c->S = s;
}

static void complete(struct plr_conn *c, const struct plr_wc *w, int closing, uint16_t *rx_repost, int *nrx)
{
    unsigned kind = (unsigned)(w->wr_id >> 32);
    uint32_t i = (uint32_t)w->wr_id;
    if (kind == WR_MARK) {
        c->marks |= i;
        return;
    }
    if (kind == WR_SEND && i < c->S) {
        uint32_t k = (uint32_t)((i + c->S - c->s_head) % c->S) + 1;
        if (k > c->s_n) { /* a completion for a slot not in flight: the provider and this code disagree */
            fail(c, EPROTO);
            return;
        }
        for (uint32_t j = 0; j < k && w->status == PLR_WC_OK; j++)
            c->done_unrep += c->s_len[(c->s_head + j) % c->S];
        c->s_head = (uint16_t)((c->s_head + k) % c->S);
        c->s_n = (uint16_t)(c->s_n - k);
        if (w->status != PLR_WC_OK && !closing && !c->err) {
            if (w->status == PLR_WC_ERR)
                GST_INC(g_qp_errors);
            if (w->rnr)
                GST_INC(g_rnr_retries);
            fprintf(stderr, "peerlink: rdma: a send completed with status %d (provider %d): connection ended\n",
                    w->status, w->vendor);
            c->wc_err = 1;
            fail(c, w->status == PLR_WC_FLUSH ? ECONNRESET : EIO);
        }
        return;
    }
    if (kind != WR_RECV || i >= c->R) {
        fail(c, EPROTO);
        return;
    }
    c->posted_rx--;
    if (closing)
        return;
    if (w->status != PLR_WC_OK) {
        if (!c->err) {
            if (w->status == PLR_WC_ERR)
                GST_INC(g_qp_errors);
            if (w->rnr)
                GST_INC(g_rnr_retries);
            fprintf(stderr, "peerlink: rdma: a receive completed with status %d (provider %d): connection ended\n",
                    w->status, w->vendor);
            c->wc_err = 1;
        }
        fail(c, w->status == PLR_WC_FLUSH ? ECONNRESET : EIO);
        return;
    }
    const uint8_t *h = slot_at(c, i);
    uint32_t len = get32(h + 4);
    if (w->byte_len < PLR_HDR || len != w->byte_len - PLR_HDR || len > c->pool->cfg.slot - PLR_HDR ||
        (h[0] == MSG_DATA ? len == 0 : h[0] == MSG_CREDIT ? len != 0 : 1)) {
        fprintf(stderr, "peerlink: rdma: a message of type %u and %u bytes does not parse: connection ended\n",
                (unsigned)h[0], (unsigned)w->byte_len);
        fail(c, EPROTO);
        return;
    }
    c->cr_ctl += h[1];
    c->cr_data += get16(h + 2);
    if (c->cr_data > c->peer.data || c->cr_ctl > c->peer.ctl) {
        fprintf(stderr, "peerlink: rdma: the peer returned more credits than it has slots: connection ended\n");
        fail(c, EPROTO);
        return;
    }
    ST_SET(c, credits, c->cr_data);
    ST_ADD(c, msgs_in, 1);
    if (h[0] == MSG_CREDIT) {
        ST_ADD(c, credit_in, 1);
        if (plrdma_mutant != PLR_MUT_PAUSECTL) {
            /* at once, paused or not: control credits are never withheld (batched by pump) */
            rx_repost[(*nrx)++] = (uint16_t)i;
            if (*nrx == PLR_BATCH_MAX) {
                repost_batch(c, rx_repost, *nrx);
                *nrx = 0;
            }
            c->owed_ctl++;
            return;
        }
        len = 0; /* the mutant: queued as an empty slot, posted again when the link reads */
    }
    c->rs[i] = (struct rslot){len, 0};
    c->rq[(c->rq_head + c->rq_n) % c->R] = (uint16_t)i;
    c->rq_n++;
}

static void pump(struct plr_conn *c, int closing)
{
    struct plr_wc wc[PLR_WC_BATCH];
    uint16_t rx_repost[PLR_BATCH_MAX];
    int nrx = 0, n;
    while ((n = c->ops->poll(c->qp, wc, PLR_WC_BATCH)) > 0) {
        for (int j = 0; j < n; j++)
            complete(c, &wc[j], closing, rx_repost, &nrx);
        if (n < PLR_WC_BATCH)
            break;
    }
    if (n < 0 && !closing)
        fail(c, errno);
    if (nrx > 0 && !closing)
        repost_batch(c, rx_repost, nrx);
}

/* one message out on the next send slot; the credit is the caller's */
static int send_msg(struct plr_conn *c, int type, uint32_t len, uint32_t stream)
{
    uint16_t si = (uint16_t)((c->s_head + c->s_n) % c->S);
    uint8_t *b = slot_at(c, c->R + si);
    int ctl = c->owed_ctl > 255 ? 255 : c->owed_ctl, data = c->owed_data > 65535 ? 65535 : c->owed_data;
    b[0] = (uint8_t)type;
    b[1] = (uint8_t)ctl;
    put16(b + 2, (uint16_t)data);
    put32(b + 4, len);
    int sig = plrdma_mutant == PLR_MUT_WRITTENCQE || ++c->unsig >= c->sig_every || c->s_n + 1 == c->S;
    if (c->ops->post_send(c->qp, WR(WR_SEND, si), b, PLR_HDR + len, c->pool->lkey, sig) < 0) {
        fail(c, errno);
        return -1;
    }
    c->owed_ctl -= ctl;
    c->owed_data -= data;
    if (sig)
        c->unsig = 0;
    c->s_len[si] = stream;
    if (!(plrdma_mutant == PLR_MUT_UNSIGEARLY && !sig))
        c->s_n++; /* the mutant: the next message takes the same slot while this one may still be read by the NIC */
    ST_ADD(c, msgs_out, 1);
#ifdef TSDB_TEST_HOOKS
    /* TSDB_PLRDMA_TEST fault injection: force a live QP to error mid-stream (with unsignalled sends and receives in
     * flight when sig_every > 1) so real HCA flush/drain, TCP fallback, backoff and recovery are exercised. */
    if (type == MSG_DATA && c->started && !c->err && !c->test_qperr_fired &&
        (c->pool->test_qperr_every || c->pool->test_qperr_file[0])) {
        if (c->pool->test_qperr_every && !c->test_qperr_arm &&
            (__atomic_add_fetch(&c->pool->test_qperr_ctr, 1, __ATOMIC_RELAXED) % c->pool->test_qperr_every) == 0)
            c->test_qperr_arm = 1;
        int fire = 0;
        if (c->test_qperr_arm && (!sig || c->sig_every <= 1)) {
            fire = 1;
        } else if (c->pool->test_qperr_file[0] && (!sig || c->sig_every <= 1)) {
            uint64_t now = mono_ns_rdma();
            uint64_t prev = __atomic_load_n(&c->pool->test_qperr_chk_ns, __ATOMIC_RELAXED);
            if (now >= prev + 5000000ull &&
                __atomic_compare_exchange_n(&c->pool->test_qperr_chk_ns, &prev, now, 0, __ATOMIC_RELAXED,
                                            __ATOMIC_RELAXED)) {
                if (unlink(c->pool->test_qperr_file) == 0)
                    fire = 1;
            }
        }
        if (fire) {
            c->test_qperr_fired = 1;
            c->test_qperr_arm = 0;
            GST_INC(g_qp_errors);
            fprintf(stderr, "peerlink: rdma: test hook forcing QP %u to error state (unsig=%u s_n=%u posted_rx=%d)\n",
                    (unsigned)c->qpn, (unsigned)c->unsig, (unsigned)c->s_n, c->posted_rx);
            if (c->ops->qp_err(c->qp) < 0)
                fail(c, errno);
        }
    }
#endif
    return 0;
}

static void maybe_credit(struct plr_conn *c)
{
    if (c->err || c->ended || !c->started)
        return;
    int win = plrdma_mutant == PLR_MUT_OLDQUARTER ? c->R - c->K : c->D;
    int dthr = win / 4 ? win / 4 : 1, cthr = plrdma_mutant == PLR_MUT_CTLSTORM ? 1 : (c->K / 2 ? c->K / 2 : 1);
    if (c->owed_data < dthr && c->owed_ctl < cthr)
        return;
    int *cr = plrdma_mutant == PLR_MUT_NOCTL ? &c->cr_data : &c->cr_ctl;
    if (*cr <= 0 || c->s_n >= c->S)
        return;
    if (send_msg(c, MSG_CREDIT, 0, 0) == 0) {
        (*cr)--;
        ST_ADD(c, credit_out, 1);
    }
}

static int can_write(const struct plr_conn *c)
{
    if (plrdma_mutant == PLR_MUT_WRITTENCQE && c->done_unrep)
        return 1;
    return (c->cr_data > 0 || plrdma_mutant == PLR_MUT_NOCREDIT) && c->s_n < c->S;
}

static int ready_mask(const struct plr_conn *c, int want)
{
    int r = 0;
    if (c->err || c->ended || ((want & PL_TR_IN) && c->rq_n))
        r |= PL_TR_IN;
    if ((want & PL_TR_OUT) && can_write(c))
        r |= PL_TR_OUT;
    return r;
}

static ssize_t rd_read_locked(struct plr_conn *c, void *out, size_t n)
{
    if (!c->rq_n && !c->err)
        pump(c, 0);
    uint16_t rx_repost[PLR_BATCH_MAX];
    int nrx = 0;
    size_t got = 0;
    int full_slot = 1;
    uint64_t to = 0;
    while (got < n) {
        if (!c->rq_n) {
            if (got && !full_slot)
                break;
            if (nrx > 0 && !c->err) {
                repost_batch(c, rx_repost, nrx);
                nrx = 0;
            }
            if (!c->err)
                pump(c, 0);
            if (!c->rq_n)
                break;
        }
        uint16_t i = c->rq[c->rq_head];
        struct rslot *s = &c->rs[i];
        size_t k = s->len - s->off;
        if (k > n - got)
            k = n - got;
        memcpy((uint8_t *)out + got, slot_at(c, i) + PLR_HDR + s->off, k);
        s->off += (uint32_t)k;
        got += k;
        if (s->off == s->len) {
            int was_ctl = s->len == 0; /* only PLR_MUT_PAUSECTL queues a CREDIT's slot */
            full_slot = (s->len >= c->room);
            c->rq_head = (uint16_t)((c->rq_head + 1) % c->R);
            c->rq_n--;
            to = atomic_load_explicit(&c->pool->shrink_to, memory_order_relaxed);
            if (to && c->D > (uint16_t)(to >> 16) && !c->err && !was_ctl) {
                retire_rx(c, i);
                if (plrdma_mutant == PLR_MUT_SHRINKCREDIT)
                    c->owed_data++;
                continue;
            }
            if (!c->err) {
                rx_repost[nrx++] = i;
                if (nrx == PLR_BATCH_MAX) {
                    repost_batch(c, rx_repost, nrx);
                    nrx = 0;
                }
            }
            if (was_ctl)
                c->owed_ctl++;
            else
                c->owed_data++;
        }
    }
    if (nrx > 0 && !c->err)
        repost_batch(c, rx_repost, nrx);
    if (got) {
        c->sig_every = c->S / 4 ? c->S / 4 : 1;
        if (to && c->S > (uint16_t)to && !c->err)
            shrink_tx(c, (uint16_t)to);
        if (c->owed_data >= 2)
            maybe_credit(c);
        ST_ADD(c, bytes_in, got);
        return (ssize_t)got;
    }
    if (c->err) {
        errno = c->err;
        return -1;
    }
    if (c->ended)
        return 0;
    errno = EAGAIN;
    return -1;
}

static ssize_t rd_read(struct pl_transport *t, void *out, size_t n)
{
    struct plr_conn *c = (struct plr_conn *)t;
    if (!c->mt)
        return rd_read_locked(c, out, n);
    pthread_mutex_lock(&c->mu);
    ssize_t r = rd_read_locked(c, out, n);
    int e = errno;
    pthread_mutex_unlock(&c->mu);
    errno = e;
    return r;
}

static ssize_t rd_writev_locked(struct plr_conn *c, const struct iovec *iov, int n)
{
    if (c->err || c->ended) {
        errno = c->err ? c->err : EPIPE;
        return -1;
    }
    if (c->cr_data <= 0 || c->s_n >= c->S)
        pump(c, 0);
    size_t total = 0;
    for (int i = 0; i < n; i++)
        total += iov[i].iov_len;
    size_t pos = plrdma_mutant == PLR_MUT_WRITTENCQE ? c->ahead : 0, posted = 0;
    int vi = 0;
    size_t vo = pos; /* the position in iov of the next byte */
    while (vi < n && vo >= iov[vi].iov_len) {
        vo -= iov[vi].iov_len;
        vi++;
    }
    int force_single = 0;
#ifdef TSDB_TEST_HOOKS
    if (c->pool->test_qperr_every || c->pool->test_qperr_file[0])
        force_single = 1;
#endif
    while (pos < total && !c->err) {
        if ((c->cr_data <= 0 && plrdma_mutant != PLR_MUT_NOCREDIT) || c->s_n >= c->S) {
            /* Reap any credits or send completions that landed while copying/posting the previous batch. */
            pump(c, 0);
            if (c->err)
                break;
            if ((c->cr_data <= 0 && plrdma_mutant != PLR_MUT_NOCREDIT) || c->s_n >= c->S) {
                if (c->cr_data <= 0) {
                    ST_ADD(c, stalls, 1);
                    GST_INC(g_credit_stalls);
                }
                break;
            }
        }
        if (force_single) {
            uint32_t k = (uint32_t)(total - pos < c->room ? total - pos : c->room);
            uint8_t *b = slot_at(c, c->R + (c->s_head + c->s_n) % c->S) + PLR_HDR;
            for (uint32_t got = 0; got < k;) {
                size_t m = iov[vi].iov_len - vo;
                if (m > k - got)
                    m = k - got;
                memcpy(b + got, (const uint8_t *)iov[vi].iov_base + vo, m);
                got += (uint32_t)m;
                vo += m;
                if (vo == iov[vi].iov_len) {
                    vi++;
                    vo = 0;
                }
            }
            uint32_t wire = plrdma_mutant == PLR_MUT_SPLITOFF && k == c->room ? k - 1 : k;
            if (send_msg(c, MSG_DATA, wire, k) < 0)
                break;
            if (plrdma_mutant != PLR_MUT_NOCREDIT || c->cr_data > 0)
                c->cr_data--;
            ST_SET(c, credits, c->cr_data);
            pos += k;
            posted += k;
            continue;
        }
        struct plr_send_wr wrs[PLR_BATCH_MAX];
        uint16_t b_si[PLR_BATCH_MAX], b_unsig[PLR_BATCH_MAX];
        int b_ctl[PLR_BATCH_MAX], b_data[PLR_BATCH_MAX], b_sig[PLR_BATCH_MAX];
        uint32_t b_stream[PLR_BATCH_MAX];
        int nb = 0;
        int cur_cr = c->cr_data, cur_owed_ctl = c->owed_ctl, cur_owed_data = c->owed_data;
        uint16_t cur_sn = c->s_n, cur_unsig = c->unsig;
        while (pos < total && nb < PLR_BATCH_MAX) {
            if ((cur_cr <= 0 && plrdma_mutant != PLR_MUT_NOCREDIT) || cur_sn >= c->S)
                break;
            uint32_t k = (uint32_t)(total - pos < c->room ? total - pos : c->room);
            uint16_t si = (uint16_t)((c->s_head + cur_sn) % c->S);
            uint8_t *slot = slot_at(c, c->R + si);
            uint8_t *b = slot + PLR_HDR;
            for (uint32_t got = 0; got < k;) {
                size_t m = iov[vi].iov_len - vo;
                if (m > k - got)
                    m = k - got;
                memcpy(b + got, (const uint8_t *)iov[vi].iov_base + vo, m);
                got += (uint32_t)m;
                vo += m;
                if (vo == iov[vi].iov_len) {
                    vi++;
                    vo = 0;
                }
            }
            uint32_t wire = plrdma_mutant == PLR_MUT_SPLITOFF && k == c->room ? k - 1 : k;
            int ctl = cur_owed_ctl > 255 ? 255 : cur_owed_ctl;
            int data = cur_owed_data > 65535 ? 65535 : cur_owed_data;
            slot[0] = MSG_DATA;
            slot[1] = (uint8_t)ctl;
            put16(slot + 2, (uint16_t)data);
            put32(slot + 4, wire);
            cur_owed_ctl -= ctl;
            cur_owed_data -= data;
            int sig = plrdma_mutant == PLR_MUT_WRITTENCQE || ++cur_unsig >= c->sig_every || cur_sn + 1 == c->S;
            if (sig)
                cur_unsig = 0;
            wrs[nb] = (struct plr_send_wr){WR(WR_SEND, si), slot, PLR_HDR + wire, c->pool->lkey, sig};
            b_si[nb] = si;
            b_ctl[nb] = ctl;
            b_data[nb] = data;
            b_unsig[nb] = cur_unsig;
            b_stream[nb] = k;
            b_sig[nb] = sig;
            nb++;
            if (!(plrdma_mutant == PLR_MUT_UNSIGEARLY && !sig))
                cur_sn++;
            if (plrdma_mutant != PLR_MUT_NOCREDIT || cur_cr > 0)
                cur_cr--;
            pos += k;
        }
        int done = post_sends(c, wrs, nb);
        for (int j = 0; j < done; j++) {
            c->owed_ctl -= b_ctl[j];
            c->owed_data -= b_data[j];
            c->unsig = b_unsig[j];
            c->s_len[b_si[j]] = b_stream[j];
            if (!(plrdma_mutant == PLR_MUT_UNSIGEARLY && !b_sig[j]))
                c->s_n++;
            if (plrdma_mutant != PLR_MUT_NOCREDIT || c->cr_data > 0)
                c->cr_data--;
            posted += b_stream[j];
        }
        if (done > 0) {
            ST_ADD(c, msgs_out, done);
            ST_SET(c, credits, c->cr_data);
        }
        if (done < nb) {
            fail(c, errno);
            break;
        }
    }
    ST_ADD(c, bytes_out, posted);
    size_t taken = posted;
    if (plrdma_mutant == PLR_MUT_WRITTENCQE) { /* only what completed counts as taken */
        c->ahead += posted;
        pump(c, 0);
        taken = c->done_unrep < c->ahead ? (size_t)c->done_unrep : (size_t)c->ahead;
        c->ahead -= taken;
        c->done_unrep -= taken;
    }
    if (taken)
        return (ssize_t)taken;
    errno = c->err ? c->err : EAGAIN;
    return -1;
}

static ssize_t rd_writev(struct pl_transport *t, const struct iovec *iov, int n)
{
    struct plr_conn *c = (struct plr_conn *)t;
    if (!c->mt)
        return rd_writev_locked(c, iov, n);
    pthread_mutex_lock(&c->mu);
    ssize_t r = rd_writev_locked(c, iov, n);
    int e = errno;
    pthread_mutex_unlock(&c->mu);
    errno = e;
    return r;
}

/* the anchor said something: its end, or bytes it must never carry */
static void anchor_check(struct plr_conn *c)
{
    uint8_t b;
    ssize_t r = c->anchor->ops->read(c->anchor, &b, 1);
    if (r == 0 || (r < 0 && (errno == ECONNRESET || errno == EPIPE)))
        c->ended = 1;
    else if (r > 0) {
        if (plrdma_mutant == PLR_MUT_ANCHORBYTE)
            return;
        fprintf(stderr, "peerlink: rdma: a byte on the TCP anchor of a link on RDMA (the peer's queue pair failed, "
                        "or a stray byte): connection ended\n");
        c->anchor_byte = 1;
        fail(c, EPROTO);
    } else if (errno != EAGAIN && errno != EINTR)
        fail(c, errno);
}

static int rd_poll_fds(struct pl_transport *t, int want, struct pollfd *pf, int *ready)
{
    struct plr_conn *c = (struct plr_conn *)t;
    c->want = want;
    if (!c->err) {
        pump(c, 0);
        if (c->poll_us && !ready_mask(c, want) && !c->err && !c->ended) {
            uint64_t until = mono_ns_rdma() + (uint64_t)c->poll_us * 1000ull;
            unsigned spins = 0;
            while (!ready_mask(c, want) && !c->err && !c->ended) {
                pump(c, 0);
                if (ready_mask(c, want) || c->err || c->ended)
                    break;
                if ((++spins & 15u) == 0 && mono_ns_rdma() >= until)
                    break;
                plr_cpu_relax();
            }
        }
        maybe_credit(c);
        /* Only arm CQ when the link thread will actually sleep in poll(); when ready != 0 peerlink uses timeout 0. */
        if (!c->err && ready_mask(c, want) == 0) {
            if (c->ops->arm(c->qp) < 0)
                fail(c, errno);
            if (!c->err && plrdma_mutant != PLR_MUT_NOREARM) {
                pump(c, 0); /* a completion between the drain and the arm raises no event */
                maybe_credit(c);
            }
        }
    }
    pf[0] = (struct pollfd){c->ops->fd(c->qp), POLLIN, 0};
    int k = 1;
    if (c->cm_id)
        pf[k++] = (struct pollfd){c->cm_ops->fd(c->cm_id), POLLIN, 0};
    c->ak = 0;
    if (c->anchor) {
        int ar = 0;
        c->ak = c->anchor->ops->poll_fds(c->anchor, PL_TR_IN, pf + k, &ar);
        if (c->ak < 0 || c->ak > PL_TR_POLL_MAX - k) {
            fail(c, EPROTO);
            c->ak = 0;
        }
        if (ar & PL_TR_IN)
            anchor_check(c);
    }
    *ready = ready_mask(c, want);
    return k + c->ak;
}

static void cm_check_settled(struct plr_conn *c)
{
    struct plr_cm_ev ev;
    int r;
    while ((r = c->cm_ops->next_event(c->cm_id, &ev)) == 1) {
        if (ev.type == PLR_CM_EV_DISCONNECTED)
            c->ended = 1;
        else if (ev.type == PLR_CM_EV_ERR || ev.type == PLR_CM_EV_REJECTED)
            fail(c, ECONNRESET);
    }
    if (r < 0)
        fail(c, errno);
}

static int rd_poll_ready(struct pl_transport *t, const struct pollfd *pf, int k)
{
    struct plr_conn *c = (struct plr_conn *)t;
    if (pf[0].revents && !c->err) {
        if (c->ops->take_events(c->qp) < 0)
            fail(c, errno);
        pump(c, 0);
        maybe_credit(c);
    }
    int off = 1;
    if (c->cm_id) {
        if (k > 1 && pf[1].revents && !c->err)
            cm_check_settled(c);
        off = 2;
    }
    if (c->anchor && k > off && (c->anchor->ops->poll_ready(c->anchor, pf + off, k - off) & PL_TR_IN))
        anchor_check(c);
    return ready_mask(c, c->want);
}

static long ms_since(const struct timespec *t0)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (t.tv_sec - t0->tv_sec) * 1000 + (t.tv_nsec - t0->tv_nsec) / 1000000;
}

static int drain_wait(struct plr_conn *c, unsigned want, const struct timespec *t0)
{
    for (;;) {
        pump(c, 1);
        if ((c->marks & want) == want)
            return 1;
        long left = plrdma_drain_ms - ms_since(t0);
        if (left <= 0)
            return 0;
        if (c->ops->arm(c->qp) < 0)
            return 0;
        pump(c, 1);
        if ((c->marks & want) == want)
            return 1;
        struct pollfd pf = {c->ops->fd(c->qp), POLLIN, 0};
        if (poll(&pf, 1, left < 50 ? (int)left : 50) > 0 && c->ops->take_events(c->qp) < 0)
            return 0;
    }
}

/* the queue pair to the error state and every work request back (flushed or not), then destroyed; 1 if drained */
static int drain(struct plr_conn *c)
{
    if (c->ops->qp_err(c->qp) < 0)
        return 0;
    /* Drain already-completed CQEs first (providers like libirdma only issue a software re-flush when the
     * userspace ring looks empty), then drain the RQ completely before posting MARK_SEND: on iWARP (irdma),
     * an immediate post_send(MARK_SEND) on an empty SQ triggers irdma_issue_flush(sq=1, rq=0) which can race
     * with and suppress the initial modify_qp(ERR) RQ flush. */
    pump(c, 1);
    /* A CM QP that never reached ESTABLISHED (e.g. rejected or aborted before RTS, or repost() failed in
     * plr_conn_new_cm() before c->cm_id was assigned) never posted any send WRs; on iWARP (irdma) an INIT->ERR
     * QP flushes only RQ markers and never a send marker. */
    unsigned need_send = (c->cm_ops && !c->started && c->s_n == 0) ? 0 : MARK_SEND;
    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    if (plrdma_mutant == PLR_MUT_NORECVMARK && need_send) {
        if (c->ops->post_send(c->qp, WR(WR_MARK, MARK_SEND), NULL, 0, 0, 1) < 0)
            return 0;
        return drain_wait(c, MARK_SEND, &t0);
    }
    if (c->ops->post_recv(c->qp, WR(WR_MARK, MARK_RECV), NULL, 0, 0) < 0)
        return 0;
    if (!drain_wait(c, MARK_RECV, &t0))
        return 0;
    if (need_send) {
        if (c->ops->post_send(c->qp, WR(WR_MARK, MARK_SEND), NULL, 0, 0, 1) < 0)
            return 0;
        if (!drain_wait(c, MARK_SEND, &t0))
            return 0;
    }
    return 1;
}

/* the slots a connection still has (retire_rx left holes) go back at its end */
static void conn_give(struct plr_conn *c, int lost)
{
    uint32_t n = 0;
    for (uint32_t i = 0; i < (uint32_t)c->R + c->S; i++)
        if (c->slots[i] != SLOT_GONE)
            c->slots[n++] = c->slots[i];
    pool_give(c->pool, c->slots, n, lost, 1);
    c->have_slots = 0;
}

static void conn_release(struct plr_conn *c)
{
    if (c->qp) {
        if (plrdma_mutant == PLR_MUT_NODRAIN) {
            conn_give(c, 0); /* the mutant: back before anything the queue pair holds came back */
            c->ops->qp_free(c->qp);
            if (c->cm_id) {
                c->cm_ops->destroy(c->cm_id);
                c->cm_id = NULL;
            }
        } else {
            int ok = drain(c);
            c->ops->qp_free(c->qp);
            if (c->cm_id) {
                c->cm_ops->destroy(c->cm_id);
                c->cm_id = NULL;
            }
            if (!ok)
                fprintf(stderr,
                        "peerlink: rdma: a queue pair did not drain within %d ms: its %u slots stay out of the pool\n",
                        plrdma_drain_ms, (unsigned)c->D + c->K + c->S);
            if (c->have_slots)
                conn_give(c, !ok);
        }
    }
    if (c->cm_id) {
        c->cm_ops->destroy(c->cm_id);
        c->cm_id = NULL;
    }
    if (c->have_slots)
        conn_give(c, 0);
    if (c->mu_init)
        pthread_mutex_destroy(&c->mu);
    free(c->slots);
    free(c->rs);
    free(c->rq);
    free(c->s_len);
    free(c);
}

static void rd_close(struct pl_transport *t)
{
    struct plr_conn *c = (struct plr_conn *)t;
    struct pl_transport *a = c->anchor;
    /* This end's queue pair failed: say so on the anchor before closing it, so that the peer counts a failure (its
     * anchor_check fails the connection with EPROTO). A bare EOF stays what a process exit looks like, which the
     * dialer does not count (plr_conn_peer_closed): without the byte an acceptor with a bad queue pair is redialed
     * on RDMA for ever instead of being left on TCP after three failures (design-rdma.md 5.3). */
    if (a && ((c->err && !c->ended) || plrdma_mutant == PLR_MUT_FAILBYTEALWAYS) &&
        plrdma_mutant != PLR_MUT_NOFAILBYTE) {
        struct iovec iv = {(char[1]){0}, 1};
        (void)!a->ops->writev(a, &iv, 1);
    } else if (a) {
        /* A clean end: the peer's anchor reads EOF before the drain below puts this queue pair into error, so a send
         * of the peer that fails on it meanwhile finds that EOF already there (plr_conn_peer_closed) */
        struct pollfd apf[PL_TR_POLL_MAX];
        int ar = 0;
        if (plrdma_mutant != PLR_MUT_CLOSENOEOF && a->ops->poll_fds(a, PL_TR_IN, apf, &ar) >= 1)
            (void)shutdown(apf[0].fd, SHUT_WR);
    }
    conn_release(c);
    if (a)
        a->ops->close(a);
}

static const struct pl_tr_ops rd_ops = {"rdma", rd_read, rd_writev, rd_poll_fds, rd_poll_ready, rd_close};

static uint32_t new_psn(void)
{
    static _Atomic uint64_t ctr;
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    uint64_t x = (uint64_t)t.tv_nsec ^ (uint64_t)t.tv_sec << 30 ^ (uint64_t)getpid() << 20 ^ ++ctr * 0x9e3779b97f4a7c15u;
    x ^= x >> 31;
    x *= 0xbf58476d1ce4e5b9u;
    x ^= x >> 27;
    return (uint32_t)x & 0xffffff;
}

struct plr_conn *plr_conn_new_sized(struct plr_pool *p, uint16_t data_slots, uint16_t ctl_slots, uint16_t send_slots,
                                    char *err, size_t errlen)
{
    struct plr_conn *c = calloc(1, sizeof *c);
    if (!c) {
        snprintf(err, errlen, "RDMA: out of memory");
        return NULL;
    }
    pthread_mutex_init(&c->mu, NULL);
    c->mu_init = 1;
    c->t.ops = &rd_ops;
    c->pool = p;
    c->ops = p->ops;
    struct win w, def = win_def(p);
    (void)resolve_conn_slots(p, data_slots, ctl_slots, send_slots, &w.d, &w.k, &w.s);
    c->slots = malloc(sizeof *c->slots * (win_n(&w) > win_n(&def) ? win_n(&w) : win_n(&def)));
    if (!c->slots) {
        snprintf(err, errlen, "RDMA: out of memory");
        conn_release(c);
        return NULL;
    }
    if (pool_take(p, c->slots, &w) < 0) { /* w: the smallest window that would have done */
        struct plr_pool_stats st;
        plr_pool_stats(p, &st);
        snprintf(err, errlen, "RDMA: the pool has %u free slots, a connection needs %u (cluster.peer.rdma.pool_mb)",
                 (unsigned)st.free, (unsigned)win_n(&w));
        errno = ENOBUFS;
        conn_release(c);
        return NULL;
    }
    c->D = w.d;
    c->K = w.k;
    c->R = (uint16_t)(c->D + c->K);
    c->S = w.s;
    c->sig_every = c->S / 4 ? c->S / 4 : 1;
    c->have_slots = 1;
    c->rs = calloc(c->R, sizeof *c->rs);
    c->rq = calloc(c->R, sizeof *c->rq);
    c->s_len = calloc(c->S, sizeof *c->s_len);
    if (!c->rs || !c->rq || !c->s_len) {
        snprintf(err, errlen, "RDMA: out of memory");
        conn_release(c);
        return NULL;
    }
    c->qp = c->ops->qp_new(p->dev, c->S + 1, c->R + 1, &c->qpn);
    if (!c->qp) {
        snprintf(err, errlen, "RDMA: creating a queue pair failed: %s", strerror(errno));
        conn_release(c);
        return NULL;
    }
    c->psn = new_psn();
    for (uint32_t off = 0; off < c->R && !c->err;) {
        uint16_t idxs[PLR_BATCH_MAX];
        int m = 0;
        while (off < c->R && m < PLR_BATCH_MAX)
            idxs[m++] = (uint16_t)off++;
        repost_batch(c, idxs, m);
    }
    if (c->err) {
        snprintf(err, errlen, "RDMA: posting the receives failed: %s", strerror(c->err));
        conn_release(c);
        return NULL;
    }
    return c;
}

struct plr_conn *plr_conn_new(struct plr_pool *p, char *err, size_t errlen)
{
    return plr_conn_new_sized(p, 0, 0, 0, err, errlen);
}

void plr_conn_ep(const struct plr_conn *c, struct plr_ep *o)
{
    memset(o, 0, sizeof *o);
    const struct plr_port *pp = &c->pool->port;
    o->lid = pp->lid;
    memcpy(o->gid, pp->gid, 16);
    o->qpn = c->qpn;
    o->psn = c->psn;
    o->mtu = pp->mtu;
    o->link_layer = pp->link_layer;
    o->port = pp->port;
    o->slot = c->pool->cfg.slot;
    o->data = c->D;
    o->ctl = c->K;
}

int plr_port_subnet_match(const struct plr_port *local, const struct plr_ep *peer)
{
    if (!local || !peer || local->link_layer != peer->link_layer)
        return 0;
    if (local->link_layer == PLR_LL_IB && memcmp(local->gid, peer->gid, 8) != 0)
        return 0;
    return 1;
}

int plr_conn_start_opt(struct plr_conn *c, const struct plr_ep *peer, uint8_t sl, uint32_t poll_us, char *err,
                       size_t errlen)
{
    const struct plr_port *pp = &c->pool->port;
    if (peer->link_layer != pp->link_layer) {
        snprintf(err, errlen, "RDMA: the peer's port is %s, ours %s", peer->link_layer == PLR_LL_IB ? "InfiniBand" : "Ethernet",
                 pp->link_layer == PLR_LL_IB ? "InfiniBand" : "Ethernet");
        errno = EPROTO;
        return -1;
    }
    const struct plr_pool_cfg *pc = &c->pool->cfg;
    struct plr_qp_attr a = {0};
    a.lid = peer->lid;
    memcpy(a.gid, peer->gid, 16);
    a.use_gid = pp->link_layer == PLR_LL_ETH || memcmp(peer->gid, pp->gid, 8) != 0; /* RoCE, or another subnet */
    a.qpn = peer->qpn;
    a.rq_psn = peer->psn;
    a.sq_psn = c->psn;
    a.mtu = peer->mtu < pp->mtu ? peer->mtu : pp->mtu;
    a.sl = sl;
    a.rnr_retry = pc->rnr_retry;
    a.retry_cnt = pc->retry_cnt;
    a.timeout = pc->timeout;
    if (c->ops->qp_rts(c->qp, &a) < 0) {
        GST_INC(g_qp_errors);
        snprintf(err, errlen, "RDMA: connecting the queue pair to QPN %" PRIu32 " (LID %u) failed: %s", peer->qpn,
                 (unsigned)peer->lid, strerror(errno));
        return -1;
    }
    c->peer = *peer;
    c->poll_us = poll_us;
    c->cr_data = plrdma_mutant == PLR_MUT_CROWN ? c->D : peer->data;
    c->cr_ctl = peer->ctl;
    ST_SET(c, credits, c->cr_data);
    uint32_t m = peer->slot < pc->slot && plrdma_mutant != PLR_MUT_ROOM ? peer->slot : pc->slot;
    c->room = m - PLR_HDR;
    c->started = 1;
    return 0;
}

int plr_conn_start(struct plr_conn *c, const struct plr_ep *peer, char *err, size_t errlen)
{
    return plr_conn_start_opt(c, peer, c->pool->cfg.sl, 0, err, errlen);
}

struct pl_transport *plr_conn_transport(struct plr_conn *c, struct pl_transport *anchor)
{
    c->anchor = anchor;
    return &c->t;
}

void plr_conn_set_anchor(struct plr_conn *c, struct pl_transport *anchor)
{
    c->anchor = anchor;
}

void plr_conn_free(struct plr_conn *c)
{
    if (c)
        conn_release(c);
}

/* ---- Option C: rdma_cm connection setup and authenticated listener */

struct plr_conn *plr_conn_new_cm_sized(struct plr_pool *p, const struct plr_cm_ops *cm_ops, struct plr_cm_id *cm_id,
                                       const struct plr_ep *peer, uint32_t poll_us, uint16_t data_slots,
                                       uint16_t ctl_slots, uint16_t send_slots, uint32_t *res_slots, char *err,
                                       size_t errlen)
{
    if (!p || !cm_ops || !cm_id || !peer) {
        snprintf(err, errlen, "RDMA CM: invalid arguments");
        errno = EINVAL;
        return NULL;
    }
    const struct plr_port *pp = &p->port;
    if (peer->link_layer != pp->link_layer) {
        snprintf(err, errlen, "RDMA CM: the peer's port is %s, ours %s",
                 peer->link_layer == PLR_LL_IB ? "InfiniBand" : "Ethernet",
                 pp->link_layer == PLR_LL_IB ? "InfiniBand" : "Ethernet");
        errno = EPROTO;
        return NULL;
    }
    struct plr_conn *c = calloc(1, sizeof *c);
    if (!c) {
        snprintf(err, errlen, "RDMA CM: out of memory");
        return NULL;
    }
    pthread_mutex_init(&c->mu, NULL);
    c->mu_init = 1;
    c->t.ops = &rd_ops;
    c->pool = p;
    c->ops = p->ops;
    c->cm_ops = cm_ops;
    int clamped = resolve_conn_slots(p, data_slots, ctl_slots, send_slots, &c->D, &c->K, &c->S);
    if (clamped && (data_slots != 0 || ctl_slots != 0)) {
        /* CM OFFER/ACCEPT already advertised data_slots/ctl_slots: never silently post fewer receives. */
        snprintf(err, errlen, "RDMA CM: pool (%u slots) cannot hold advertised %u+%u+%u slots", (unsigned)p->nslots,
                 (unsigned)data_slots, (unsigned)(ctl_slots ? ctl_slots : p->cfg.ctl_slots),
                 (unsigned)(send_slots ? send_slots : p->cfg.send_slots));
        errno = ENOBUFS;
        conn_release(c);
        return NULL;
    }
    c->R = (uint16_t)(c->D + c->K);
    c->sig_every = c->S / 4 ? c->S / 4 : 1;
    c->slots = malloc(sizeof *c->slots * (c->R + c->S));
    c->rs = calloc(c->R, sizeof *c->rs);
    c->rq = calloc(c->R, sizeof *c->rq);
    c->s_len = calloc(c->S, sizeof *c->s_len);
    if (!c->slots || !c->rs || !c->rq || !c->s_len) {
        snprintf(err, errlen, "RDMA CM: out of memory");
        conn_release(c);
        return NULL;
    }
    if (pool_take_cm(p, c->slots, (uint32_t)c->R + c->S, res_slots) < 0) {
        struct plr_pool_stats st;
        plr_pool_stats(p, &st);
        snprintf(err, errlen, "RDMA CM: the pool has %u free slots, a connection needs %u (cluster.peer.rdma.pool_mb)",
                 (unsigned)st.free, (unsigned)(c->R + c->S));
        errno = ENOBUFS;
        conn_release(c);
        return NULL;
    }
    c->have_slots = 1;
    c->qp = cm_ops->qp_create(cm_id, p->dev, c->S + 1, c->R + 1, &c->qpn);
    if (!c->qp) {
        snprintf(err, errlen, "RDMA CM: creating a queue pair failed: %s", strerror(errno));
        conn_release(c); /* c->cm_id is still NULL: caller retains cm_id on failure */
        return NULL;
    }
    for (uint32_t off = 0; off < c->R && !c->err;) {
        uint16_t idxs[PLR_BATCH_MAX];
        int m = 0;
        while (off < c->R && m < PLR_BATCH_MAX)
            idxs[m++] = (uint16_t)off++;
        repost_batch(c, idxs, m);
    }
    if (c->err) {
        snprintf(err, errlen, "RDMA CM: posting the receives failed: %s", strerror(c->err));
        conn_release(c); /* c->cm_id is still NULL: caller retains cm_id on failure */
        return NULL;
    }
    const struct plr_pool_cfg *pc = &p->cfg;
    c->cm_id = cm_id; /* ownership transferred on success */
    c->peer = *peer;
    c->poll_us = poll_us;
    c->cr_data = plrdma_mutant == PLR_MUT_CROWN ? c->D : peer->data;
    c->cr_ctl = peer->ctl;
    ST_SET(c, credits, c->cr_data);
    uint32_t m = peer->slot < pc->slot && plrdma_mutant != PLR_MUT_ROOM ? peer->slot : pc->slot;
    c->room = m - PLR_HDR;
    return c;
}

struct plr_conn *plr_conn_new_cm(struct plr_pool *p, const struct plr_cm_ops *cm_ops, struct plr_cm_id *cm_id,
                                 const struct plr_ep *peer, uint32_t poll_us, char *err, size_t errlen)
{
    return plr_conn_new_cm_sized(p, cm_ops, cm_id, peer, poll_us, 0, 0, 0, NULL, err, errlen);
}

int plr_conn_cm_connect(struct plr_conn *c, const void *pd, uint8_t pd_len, char *err, size_t errlen)
{
    if (!c || !c->cm_id || !c->cm_ops) {
        snprintf(err, errlen, "RDMA CM: not a CM connection");
        errno = EINVAL;
        return -1;
    }
    if (c->cm_ops->connect(c->cm_id, pd, pd_len, c->pool->cfg.rnr_retry, c->pool->cfg.retry_cnt) != 0) {
        snprintf(err, errlen, "RDMA CM: connect failed: %s", strerror(errno));
        return -1;
    }
    return 0;
}

int plr_conn_cm_accept(struct plr_conn *c, char *err, size_t errlen)
{
    if (!c || !c->cm_id || !c->cm_ops) {
        snprintf(err, errlen, "RDMA CM: not a CM connection");
        errno = EINVAL;
        return -1;
    }
    if (c->cm_ops->accept(c->cm_id, c->pool->cfg.rnr_retry) != 0) {
        snprintf(err, errlen, "RDMA CM: accept failed: %s", strerror(errno));
        return -1;
    }
    return 0;
}

void plr_conn_cm_established(struct plr_conn *c)
{
    if (c)
        c->started = 1;
}

int plr_conn_cm_fd(const struct plr_conn *c)
{
    return (c && c->cm_id && c->cm_ops) ? c->cm_ops->fd(c->cm_id) : -1;
}

int plr_conn_cm_poll(struct plr_conn *c)
{
    if (!c || !c->cm_id || !c->cm_ops)
        return -1;
    struct plr_cm_ev ev;
    int r = c->cm_ops->next_event(c->cm_id, &ev);
    if (r < 0)
        return -1;
    return r == 0 ? PLR_CM_EV_NONE : ev.type;
}

struct plr_cm_token {
    struct plr_cm_token *next;
    uint64_t nonce;
    uint8_t tag[32];
    void (*wake_fn)(void *);
    void *wake_arg;
    struct plr_cm_id *cm_id;
    int claimed;
};

struct plr_cm_listener {
    const struct plr_cm_ops *ops;
    struct plr_cm_id *id;
    struct plr_cm_addr addr;
    int stop_pipe[2];
    union { _Atomic int stop; uint64_t stop_word_; };
    _Atomic uint64_t rejected;
    pthread_mutex_t mu;
    struct plr_cm_token *tokens;
    pthread_t th;
};

static void *cm_lis_main(void *arg)
{
    struct plr_cm_listener *lis = arg;
    int lfd = lis->ops->fd(lis->id);
    while (!__atomic_load_n(&lis->stop, __ATOMIC_ACQUIRE)) {
        struct pollfd pf[2] = {{lfd, POLLIN, 0}, {lis->stop_pipe[0], POLLIN, 0}};
        int pr = poll(pf, 2, 50);
        if (pr <= 0)
            continue;
        if (pf[1].revents & POLLIN) {
            char b[16];
            while (read(lis->stop_pipe[0], b, sizeof b) > 0)
                ;
            if (__atomic_load_n(&lis->stop, __ATOMIC_ACQUIRE))
                break;
        }
        if (!(pf[0].revents & (POLLIN | POLLERR | POLLHUP)))
            continue;
        struct plr_cm_ev ev;
        while (lis->ops->next_event(lis->id, &ev) == 1) {
            if (ev.type != PLR_CM_EV_CONNECT_REQUEST || !ev.req_id)
                continue;
            struct plr_cm_token *match = NULL;
            pthread_mutex_lock(&lis->mu);
            if (plrdma_mutant == PLR_MUT_CM_NOAUTH) {
                /* planted bug: skip private_data verification and accept the first unclaimed pending token */
                for (struct plr_cm_token *t = lis->tokens; t; t = t->next) {
                    if (!t->claimed) {
                        match = t;
                        break;
                    }
                }
            } else if (ev.pd_len >= PLR_CM_PD_LEN && ev.pd_len <= PLR_CM_PD_MAX && get32(ev.pd) == PLR_CM_PD_MAGIC) {
                /* IB CM REQ MADs carry a fixed 56-byte private_data field (trailing bytes zero-padded);
                 * iWARP/RoCE may report the exact PLR_CM_PD_LEN (44 bytes). Reject oversize private_data. */
                uint64_t nonce = get64(ev.pd + 4);
                for (struct plr_cm_token *t = lis->tokens; t; t = t->next) {
                    if (!t->claimed && t->nonce == nonce && ct_eq(t->tag, ev.pd + 12, 32)) {
                        match = t;
                        break;
                    }
                }
            }
            if (match) {
                match->claimed = 1;
                match->cm_id = ev.req_id;
                if (match->wake_fn)
                    match->wake_fn(match->wake_arg);
                pthread_mutex_unlock(&lis->mu);
            } else {
                pthread_mutex_unlock(&lis->mu);
                uint64_t rej = __atomic_add_fetch(&lis->rejected, 1, __ATOMIC_RELAXED);
                if (rej <= 10 || rej % 1000 == 0)
                    fprintf(stderr,
                            "peerlink: rdma-cm: rejected unauthorized connection request (private_data len %u, total %" PRIu64 ")\n",
                            (unsigned)ev.pd_len, rej);
                lis->ops->reject(ev.req_id);
            }
        }
    }
    return NULL;
}

struct plr_cm_listener *plr_cm_listen(const struct plr_cm_ops *ops, const struct plr_cm_addr *bind, char *err,
                                      size_t errlen)
{
    if (!ops) {
        snprintf(err, errlen, "RDMA CM: no CM ops");
        errno = ENOSYS;
        return NULL;
    }
    struct plr_cm_listener *lis = calloc(1, sizeof *lis);
    if (!lis) {
        snprintf(err, errlen, "RDMA CM: out of memory");
        return NULL;
    }
    lis->ops = ops;
    lis->stop_pipe[0] = lis->stop_pipe[1] = -1;
    if (pipe(lis->stop_pipe) != 0) {
        snprintf(err, errlen, "RDMA CM: pipe failed: %s", strerror(errno));
        free(lis);
        return NULL;
    }
    for (int i = 0; i < 2; i++) {
        fcntl(lis->stop_pipe[i], F_SETFL, fcntl(lis->stop_pipe[i], F_GETFL) | O_NONBLOCK);
        fcntl(lis->stop_pipe[i], F_SETFD, FD_CLOEXEC);
    }
    lis->id = ops->listen(bind, &lis->addr, err, errlen);
    if (!lis->id) {
        close(lis->stop_pipe[0]);
        close(lis->stop_pipe[1]);
        free(lis);
        return NULL;
    }
    pthread_mutex_init(&lis->mu, NULL);
    if (pthread_create(&lis->th, NULL, cm_lis_main, lis) != 0) {
        snprintf(err, errlen, "RDMA CM: listener thread failed: %s", strerror(errno));
        pthread_mutex_destroy(&lis->mu);
        ops->destroy(lis->id);
        close(lis->stop_pipe[0]);
        close(lis->stop_pipe[1]);
        free(lis);
        return NULL;
    }
    return lis;
}

void plr_cm_listener_close(struct plr_cm_listener *lis)
{
    if (!lis)
        return;
    __atomic_store_n(&lis->stop, 1, __ATOMIC_RELEASE);
    char one = 1;
    if (write(lis->stop_pipe[1], &one, 1) < 0) {
        /* pipe full */
    }
    pthread_join(lis->th, NULL);
    struct plr_cm_token *t = lis->tokens;
    lis->tokens = NULL;
    while (t) {
        struct plr_cm_token *nx = t->next;
        if (t->cm_id)
            lis->ops->reject(t->cm_id);
        wipe_bytes(t->tag, sizeof t->tag);
        free(t);
        t = nx;
    }
    lis->ops->destroy(lis->id);
    close(lis->stop_pipe[0]);
    close(lis->stop_pipe[1]);
    pthread_mutex_destroy(&lis->mu);
    free(lis);
}

void plr_cm_listener_addr(const struct plr_cm_listener *lis, struct plr_cm_addr *out)
{
    memset(out, 0, sizeof *out);
    if (lis)
        *out = lis->addr;
}

uint64_t plr_cm_listener_rejected(const struct plr_cm_listener *lis)
{
    return lis ? __atomic_load_n(&lis->rejected, __ATOMIC_RELAXED) : 0;
}

struct plr_cm_token *plr_cm_expect(struct plr_cm_listener *lis, uint64_t nonce, const uint8_t tag[32],
                                   void (*wake_fn)(void *), void *wake_arg)
{
    if (!lis)
        return NULL;
    struct plr_cm_token *t = calloc(1, sizeof *t);
    if (!t)
        return NULL;
    t->nonce = nonce;
    memcpy(t->tag, tag, 32);
    t->wake_fn = wake_fn;
    t->wake_arg = wake_arg;
    pthread_mutex_lock(&lis->mu);
    t->next = lis->tokens;
    lis->tokens = t;
    pthread_mutex_unlock(&lis->mu);
    return t;
}

struct plr_cm_id *plr_cm_take(struct plr_cm_listener *lis, struct plr_cm_token *tok)
{
    if (!lis || !tok)
        return NULL;
    struct plr_cm_id *got = NULL;
    pthread_mutex_lock(&lis->mu);
    if (tok->claimed && tok->cm_id) {
        got = tok->cm_id;
        tok->cm_id = NULL;
        for (struct plr_cm_token **pp = &lis->tokens; *pp; pp = &(*pp)->next) {
            if (*pp == tok) {
                *pp = tok->next;
                break;
            }
        }
    }
    pthread_mutex_unlock(&lis->mu);
    if (got) {
        wipe_bytes(tok->tag, sizeof tok->tag);
        free(tok);
    }
    return got;
}

void plr_cm_cancel(struct plr_cm_listener *lis, struct plr_cm_token *tok)
{
    if (!lis || !tok)
        return;
    struct plr_cm_id *stray = NULL;
    pthread_mutex_lock(&lis->mu);
    for (struct plr_cm_token **pp = &lis->tokens; *pp; pp = &(*pp)->next) {
        if (*pp == tok) {
            *pp = tok->next;
            break;
        }
    }
    stray = tok->cm_id;
    tok->cm_id = NULL;
    pthread_mutex_unlock(&lis->mu);
    if (stray)
        lis->ops->reject(stray);
    wipe_bytes(tok->tag, sizeof tok->tag);
    free(tok);
}

void plr_conn_stats(const struct pl_transport *t, struct plr_conn_stats *st)
{
    const struct plr_conn_stats *s = &((const struct plr_conn *)t)->st;
    st->msgs_out = __atomic_load_n(&s->msgs_out, __ATOMIC_RELAXED);
    st->msgs_in = __atomic_load_n(&s->msgs_in, __ATOMIC_RELAXED);
    st->credit_out = __atomic_load_n(&s->credit_out, __ATOMIC_RELAXED);
    st->credit_in = __atomic_load_n(&s->credit_in, __ATOMIC_RELAXED);
    st->bytes_out = __atomic_load_n(&s->bytes_out, __ATOMIC_RELAXED);
    st->bytes_in = __atomic_load_n(&s->bytes_in, __ATOMIC_RELAXED);
    st->stalls = __atomic_load_n(&s->stalls, __ATOMIC_RELAXED);
    st->credits = __atomic_load_n(&s->credits, __ATOMIC_RELAXED);
}

void plr_global_stats(struct plr_global_stats *st)
{
    st->credit_stalls = __atomic_load_n(&g_credit_stalls, __ATOMIC_RELAXED);
    st->rnr_retries = __atomic_load_n(&g_rnr_retries, __ATOMIC_RELAXED);
    st->qp_errors = __atomic_load_n(&g_qp_errors, __ATOMIC_RELAXED);
}

int plr_conn_peer_closed(struct pl_transport *t)
{
    if (!t)
        return 0;
    struct plr_conn *c = (struct plr_conn *)t;
    /* A peer that exits takes its queue pair down too, and a send or receive of ours can fail on it before the
     * event loop has read the EOF of its anchor: the anchor decides (EOF or reset: an exit; a byte: its queue pair
     * failed, EPROTO). One last look that does not wait: its EOF is sent before its queue pair fails (rd_close). */
    if (plrdma_mutant == PLR_MUT_ERRASEXIT)
        return (c->ended || c->wc_err) && !c->anchor_byte;
    if (c->anchor && !c->ended && !c->anchor_byte && (!c->err || c->wc_err) && plrdma_mutant != PLR_MUT_NOLOOK)
        anchor_check(c);
    if (plrdma_mutant == PLR_MUT_NOLOOK)
        return c->ended && !c->err;
    return c->ended && !c->anchor_byte && (!c->err || c->wc_err);
}

void plr_conn_enable_mt(struct plr_conn *c)
{
    if (c)
        c->mt = 1;
}

int plr_conn_fd(const struct plr_conn *c)
{
    if (!c || !c->qp)
        return -1;
    return c->ops->fd(c->qp);
}

int plr_conn_take_events(struct plr_conn *c)
{
    if (!c || !c->qp)
        return -1;
    /* Drain/ack CQ completion-channel events outside c->mu: only the event loop touches the channel. Under c->mt,
     * use trylock for the opportunistic pump() below so the poll loop can keep servicing other fds when a worker
     * currently holds c->mu for direct TX. */
    if (c->ops->take_events(c->qp) < 0) {
        int e = errno;
        if (c->mt)
            pthread_mutex_lock(&c->mu);
        if (!c->err)
            fail(c, e);
        if (c->mt)
            pthread_mutex_unlock(&c->mu);
        return -1;
    }
    if (c->mt && pthread_mutex_trylock(&c->mu) != 0)
        return 0; /* worker owns QP for direct TX; caller queues rdma_ready/rdma_run to drain and re-arm */
    int r = -1;
    if (!c->err) {
        pump(c, 0);
        maybe_credit(c);
        r = c->err ? -1 : 0;
    }
    if (c->mt)
        pthread_mutex_unlock(&c->mu);
    return r;
}

int plr_conn_poll_try(struct plr_conn *c, int want)
{
    if (!c || !c->qp)
        return -1;
    if (c->mt && pthread_mutex_trylock(&c->mu) != 0)
        return 0; /* a worker currently owns the QP for direct TX; skip without blocking the event loop */
    if (!c->err) {
        pump(c, 0);
        maybe_credit(c);
    }
    int r = c->err ? -1 : ready_mask(c, want);
    if (c->mt)
        pthread_mutex_unlock(&c->mu);
    return r;
}

static int conn_arm_locked(struct plr_conn *c, int want)
{
    if (!c->err) {
        pump(c, 0);
        maybe_credit(c);
        if (!c->err && ready_mask(c, want) == 0) {
            if (c->ops->arm(c->qp) < 0)
                fail(c, errno);
            if (!c->err && plrdma_mutant != PLR_MUT_NOREARM) {
                pump(c, 0);
                maybe_credit(c);
            }
        }
    }
    return c->err ? -1 : ready_mask(c, want);
}

int plr_conn_arm(struct plr_conn *c, int want)
{
    if (!c || !c->qp)
        return -1;
    if (c->mt)
        pthread_mutex_lock(&c->mu);
    int r = conn_arm_locked(c, want);
    if (c->mt)
        pthread_mutex_unlock(&c->mu);
    return r;
}

int plr_conn_arm_try(struct plr_conn *c, int want)
{
    if (!c || !c->qp)
        return -1;
    if (c->mt && pthread_mutex_trylock(&c->mu) != 0)
        return -2;
    int r = conn_arm_locked(c, want);
    if (c->mt)
        pthread_mutex_unlock(&c->mu);
    return r;
}
