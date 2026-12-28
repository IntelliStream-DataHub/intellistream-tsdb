/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The cold operations of a cluster ec volume over its stripe group (server/chunkpeer.h has the design). The context
 * holds the volume and its vuuid only: the stripe group is read from the copy at every put, open and listing (E9: a
 * position moves only by STRIPE_SET, and r8g checks at the marker that the version it put by is still the copy's). An
 * object handle copies what it reads through (the transport, the members, the sums) so that it never touches the
 * context after obj_open, as src/coldops.h requires.
 */
#define _GNU_SOURCE
#include "chunkpeer.h"

#include "../include/tsdb.h"
#include "../src/compat.h"
#include "../src/eccold.h"
#include "../src/internal.h"
#include "peerlink.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif
#include <time.h>
#include <unistd.h>

int chunkpeer_mutant;
uint32_t chunkpeer_test_list_max = CS_LIST_MAX;
#ifdef TSDB_TEST_HOOKS
int64_t (*chunkpeer_test_now_ms)(void);
int chunkpeer_test_avoid_ms;
int chunkpeer_test_serial_put;
#endif

typedef struct cp_job {
    void (*fn)(void *);
    void *arg;
    struct cp_job *next;
} cp_job;

static int pool_submit(cp_job *j);

int chunkpeer_mutant_parse(const char *name)
{
    static const char *const names[] = {"none",        "ownepoch",   "nosumcmp",   "staleraise",     "delbeforegc",
                                        "sticky",      "unsuredown", "hedgeall",   "noavoid",        "hedgecorrupt",
                                        "readfromfilling", "convstop",  "putnoflag"};
    for (size_t i = 0; i < sizeof names / sizeof *names; i++)
        if (!strcmp(name, names[i]))
            return (int)i;
    return -1;
}

static void put64(uint8_t *p, uint64_t v)
{
    for (int i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}
static uint64_t get64(const uint8_t *p)
{
    uint64_t v = 0;
    for (int i = 7; i >= 0; i--)
        v = v << 8 | p[i];
    return v;
}
static uint32_t get32(const uint8_t *p) { return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24; }
static uint16_t get16(const uint8_t *p) { return (uint16_t)(p[0] | p[1] << 8); }

static const char *err_name(int rc)
{
    switch (rc) {
    case CHUNK_ERR_FENCED: return "fenced: below the member's epoch";
    case CHUNK_ERR_EPOCH_UNSURE: return "the member's store is unsure of its epoch";
    case CHUNK_ERR_FULL: return "the member's store is full";
    case CHUNK_ERR_STORE_ID: return "the member's store has another id";
    case CHUNK_ERR_BUSY: return "the member's store is busy";
    case TSDB_ERR_UNAVAILABLE: return "the member does not answer";
    default: return tsdb_strerror(rc);
    }
}

static int timeout_of(const struct chunkpeer *cp) { return cp->timeout_ms > 0 ? cp->timeout_ms : 30000; }

/* ---------------------------------------------------------------- the epoch (D9) */
static uint64_t own_fence(const struct chunkpeer *cp, uint32_t volume)
{
    chunk_backend *be = cp->local ? chunksrv_backend(cp->local) : NULL;
    return be ? chunk_be_epoch(be, volume) : 0;
}

uint64_t chunkpeer_epoch(void *arg, uint32_t volume)
{
    struct chunkpeer *cp = arg;
    if (chunkpeer_mutant == CP_MUT_OWNEPOCH)
        return own_fence(cp, volume); /* planted: what the stores (the writer) last saw */
    struct chunkpeer_view v;
    return cp->view(cp->view_arg, volume, &v) == 0 ? v.epoch : 0;
}

int chunkpeer_epoch_source(void *arg, uint32_t volume, uint64_t *epoch)
{
    struct chunkpeer *cp = arg;
    if (chunkpeer_mutant == CP_MUT_OWNEPOCH) {
        uint64_t e = own_fence(cp, volume); /* planted: an unsure store raised to its own surviving slot */
        if (e == 0)
            return 0;
        *epoch = e;
        return 1;
    }
    struct chunkpeer_view v;
    if (cp->view(cp->view_arg, volume, &v) != 0 || v.epoch == 0)
        return 0;
    if (!v.caught_up && chunkpeer_mutant != CP_MUT_STALERAISE)
        return 0; /* another leader may have committed a higher epoch that this copy has not applied */
    *epoch = v.epoch;
    return 1;
}

/* ---------------------------------------------------------------- the context */
typedef struct pctx {
    struct chunkpeer *cp;
    uint32_t volume;
    uint8_t vuuid[16];
    union { atomic_bool unfenced; uint64_t unfenced_word_; };  /* a member did not hold the epoch when last asked: no put or delete (writable false) */
    union { atomic_bool del_said; uint64_t del_said_word_; };  /* the refusal of deletes was logged */
    _Atomic uint64_t seen; /* the highest fence a member answered */
    _Atomic int64_t asked_ms; /* when the members were last asked again while unfenced (one asker a second) */
} pctx;

static bool p_writable(void *ctx);

int chunkpeer_make(void *arg, struct tier *t, uint32_t volume, const uint8_t vuuid[16], void **ctx)
{
    (void)t;
    pctx *p = calloc(1, sizeof *p);
    if (!p)
        return TSDB_ERR_NOMEM;
    p->cp = arg;
    p->volume = volume;
    memcpy(p->vuuid, vuuid, 16);
    *ctx = p;
    return 0;
}

static int view_of(pctx *p, struct chunkpeer_view *v)
{
    int rc = p->cp->view(p->cp->view_arg, p->volume, v);
    if (rc)
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_UNAVAILABLE : rc;
    if (v->nstripe == 0 || v->nstripe > CHUNK_POS_MAX)
        return TSDB_ERR_UNAVAILABLE;
    return 0;
}

/* Like view_of, but also accepts nstripe == 0 (formerly-EC volume converted to replicas=3) for pending releases. */
static int view_any_of(pctx *p, struct chunkpeer_view *v)
{
    int rc = p->cp->view(p->cp->view_arg, p->volume, v);
    if (rc)
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_UNAVAILABLE : rc;
    if (v->nstripe > CHUNK_POS_MAX)
        return TSDB_ERR_UNAVAILABLE;
    return 0;
}

static void see_fence(pctx *p, uint64_t e)
{
    uint64_t cur = atomic_load(&p->seen);
    while (e > cur && !atomic_compare_exchange_weak(&p->seen, &cur, e))
        ;
}

/* ---------------------------------------------------------------- put */
typedef struct stage {
    const chunk_geom *g;
    unsigned npos;
    int fd[CHUNK_POS_MAX];
} stage;

static int stage_cell(void *ctx, unsigned pos, uint64_t idx, const uint8_t *data, size_t len, uint64_t sum)
{
    (void)sum;
    stage *s = ctx;
    if (pos >= s->npos)
        return TSDB_ERR_INVALID;
    if (s->fd[pos] < 0)
        return 0; /* E10: unwritten position of a degraded settle (sums still computed by chunk_encode_stream) */
    uint64_t off = 8 * chunk_pos_cells(s->g, pos) + idx * (uint64_t)s->g->cell;
    for (size_t done = 0; done < len;) {
        ssize_t w = pwrite(s->fd[pos], data + done, len - done, (off_t)(off + done));
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return errno == ENOSPC ? CHUNK_ERR_FULL : TSDB_ERR_IO;
        done += (size_t)w;
    }
    return 0;
}

static int stage_sums(int fd, const uint64_t *sums, uint64_t n)
{
    uint8_t buf[8 * 512];
    for (uint64_t i = 0; i < n;) {
        uint64_t c = n - i < 512 ? n - i : 512;
        for (uint64_t j = 0; j < c; j++)
            put64(buf + 8 * j, sums[i + j]);
        if (pwrite(fd, buf, 8 * c, (off_t)(8 * i)) != (ssize_t)(8 * c))
            return TSDB_ERR_IO;
        i += c;
    }
    return 0;
}

#define CP_MEMFD_MAX (64u << 20)

static int stage_open_fd(const char *stage_dir, bool use_memfd)
{
#if defined(__linux__) && defined(SYS_memfd_create)
#ifndef MFD_CLOEXEC
#define MFD_CLOEXEC 0x0001U
#endif
    if (use_memfd) {
        int fd = (int)syscall(SYS_memfd_create, "tsdb-chunkstage", (unsigned)MFD_CLOEXEC);
        if (fd >= 0)
            return fd;
    }
#else
    (void)use_memfd;
#endif
    /* mkstemp and unlink, never O_TMPFILE: macOS has none, and NFS (tsdbd's root in production) refuses it */
    char path[PATH_MAX + 32];
    snprintf(path, sizeof path, "%s/chunkstage.XXXXXX", stage_dir);
    int fd = mkstemp(path);
    if (fd >= 0) {
        unlink(path);
        (void)fcntl(fd, F_SETFD, FD_CLOEXEC);
    }
    return fd;
}

typedef struct put_batch put_batch;
typedef struct put_pos_job {
    cp_job job;
    put_batch *b;
    unsigned i;
} put_pos_job;

struct put_batch {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    unsigned done;
    struct chunkpeer *cp;
    const volatile int *abandon; /* the settle's abandon flag, for the pool threads that put for it */
    uint32_t volume;
    uint64_t epoch;
    const uint8_t *vuuid;
    const uint8_t *oid;
    const chunk_geom *g;
    const uint32_t *stripe;
    const int *fds;
    const uint64_t *sums;
    int rc[CHUNK_POS_MAX];
    uint64_t answered[CHUNK_POS_MAX];
    uint64_t sum_hash[CHUNK_POS_MAX];
    uint8_t meta[CHUNK_POS_MAX][CS_PUT_META_MAX];
    size_t meta_len[CHUNK_POS_MAX];
    put_pos_job jobs[CHUNK_POS_MAX];
};

static void put_pos_run(put_batch *b, unsigned i)
{
    struct cs_put_meta m = {.volume = b->volume, .epoch = b->epoch, .pos = (uint16_t)i, .g = *b->g};
    memcpy(m.vuuid, b->vuuid, 16);
    memcpy(m.oid, b->oid, 16);
    uint64_t sum = cs_sums_hash(b->sums + chunk_sums_base(b->g, i), chunk_pos_cells(b->g, i)), answered = 0;
    b->meta_len[i] = cs_put_meta_encode(&m, b->meta[i]);
    b->sum_hash[i] = sum;
    b->rc[i] = b->cp->net.put(b->cp->net.arg, b->stripe[i], &m, b->fds[i], 0, sum, timeout_of(b->cp), &answered);
    b->answered[i] = answered;
}

static void put_pos_work(void *arg)
{
    put_pos_job *j = arg;
    put_batch *b = j->b;
    /* a pool thread: it takes the flag of the settle it puts for, and gives it back before the next job */
    if (chunkpeer_mutant != CP_MUT_PUTNOFLAG)
        cur_abandon = b->abandon;
    put_pos_run(b, j->i);
    cur_abandon = NULL;
    pthread_mutex_lock(&b->mu);
    b->done++;
    pthread_cond_signal(&b->cv);
    pthread_mutex_unlock(&b->mu);
}

static int put_check_pos(pctx *p, const put_batch *b, unsigned i)
{
    int r = b->rc[i];
    /* the answer covers the identity the member took (volume, epoch, position, oid) as well as the sums */
    if (r == 0 && b->answered[i] != cs_put_answer_hash_len(b->meta[i], b->meta_len[i], b->sum_hash[i]) &&
        chunkpeer_mutant != CP_MUT_NOSUMCMP) {
        fprintf(stderr, "tsdbd: volume %" PRIu32 ": member %" PRIu32 " answered the put of position %u with "
                        "another sum than the chunk's: the put fails\n", p->volume, b->stripe[i], i);
        r = TSDB_ERR_IO;
    }
    if (r)
        fprintf(stderr, "tsdbd: volume %" PRIu32 ": the put of position %u on member %" PRIu32 " failed (%s): "
                        "the settle fails\n", p->volume, i, b->stripe[i], err_name(r));
    else if (b->epoch)
        see_fence(p, b->epoch);
    return r;
}

static int p_put_stream_pos(void *ctx, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch,
                            const chunk_put_src *src, uint32_t posmask, uint32_t *written_mask_out,
                            uint64_t *sums_out)
{
    pctx *p = ctx;
    struct chunkpeer *cp = p->cp;
    if (written_mask_out)
        *written_mask_out = 0;
    if (!p_writable(p))
        return TSDB_ERR_UNAVAILABLE;
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    unsigned npos = chunk_npos(g);
    if (npos > v.nstripe || g->m != v.m || g->k > v.k) {
        fprintf(stderr, "tsdbd: volume %" PRIu32 ": an object of %u+%u positions does not fit the stripe group of the "
                        "metadata copy (%u+%u): the put is refused\n", p->volume, g->k, g->m, v.k, v.m);
        return TSDB_ERR_INVALID;
    }
    uint32_t full = npos < 32 ? ((1u << npos) - 1u) : ~0u;
    uint32_t target = posmask ? (posmask & full) : full;
    unsigned ntarget = (unsigned)__builtin_popcount(target);
    if (ntarget != npos) {
        unsigned max_skip = eccold_mutant == ECCOLD_MUT_DEGTWO ? 2u : 1u;
        if (g->m < 2 || ntarget < g->k || npos - ntarget > max_skip)
            return TSDB_ERR_UNAVAILABLE;
    }
    uint64_t *own = NULL;
    if (!sums_out && !(sums_out = own = malloc(chunk_sums_total(g) * sizeof *own)))
        return TSDB_ERR_NOMEM;
    uint64_t total_stage = 0;
    for (unsigned i = 0; i < npos; i++)
        if (target & (1u << i))
            total_stage += 8 * chunk_pos_cells(g, i) + chunk_pos_len(g, i);
    bool use_memfd = total_stage <= CP_MEMFD_MAX;
    stage s = {.g = g, .npos = npos};
    for (unsigned i = 0; i < npos; i++)
        s.fd[i] = -1;
    for (unsigned i = 0; i < npos && rc == 0; i++) {
        if (!(target & (1u << i)))
            continue;
        s.fd[i] = stage_open_fd(cp->stage_dir, use_memfd);
        if (s.fd[i] < 0) {
            fprintf(stderr, "tsdbd: volume %" PRIu32 ": a put cannot be staged in %s: %s\n", p->volume, cp->stage_dir,
                    strerror(errno));
            rc = TSDB_ERR_IO;
        }
    }
    if (rc == 0)
        rc = chunk_encode_stream(g, src, stage_cell, &s, sums_out);
    for (unsigned i = 0; i < npos && rc == 0; i++)
        if (target & (1u << i))
            rc = stage_sums(s.fd[i], sums_out + chunk_sums_base(g, i), chunk_pos_cells(g, i));
    /* Upload all targeted positions concurrently (k'+m for full, k'+m-1 for degraded E10); every targeted position
     * must commit before the settle goes on. */
    if (rc == 0 && ntarget > 0) {
        unsigned todo[CHUNK_POS_MAX], ntodo = 0;
        for (unsigned i = 0; i < npos; i++)
            if (target & (1u << i))
                todo[ntodo++] = i;
        put_batch b;
        memset(&b, 0, sizeof b);
        pthread_mutex_init(&b.mu, NULL);
        pthread_cond_init(&b.cv, NULL);
        b.cp = cp;
        b.abandon = cur_abandon;
        b.volume = p->volume;
        b.epoch = epoch;
        b.vuuid = p->vuuid;
        b.oid = oid;
        b.g = g;
        b.stripe = v.stripe;
        b.fds = s.fd;
        b.sums = sums_out;
        unsigned start = 0;
#ifdef TSDB_TEST_HOOKS
        if (chunkpeer_test_serial_put) {
            put_pos_run(&b, todo[0]);
            rc = put_check_pos(p, &b, todo[0]);
            start = 1;
        }
#endif
        if (rc == 0 && start < ntodo) {
            unsigned submitted = 0;
            bool inline_run[CHUNK_POS_MAX] = {false};
            inline_run[start] = true;
            for (unsigned t = start + 1; t < ntodo; t++) {
                unsigned i = todo[t];
                b.jobs[i] = (put_pos_job){.job = {.fn = put_pos_work, .arg = &b.jobs[i]}, .b = &b, .i = i};
                if (pool_submit(&b.jobs[i].job) == 0)
                    submitted++;
                else
                    inline_run[t] = true;
            }
            for (unsigned t = start; t < ntodo; t++)
                if (inline_run[t])
                    put_pos_run(&b, todo[t]);
            if (submitted > 0) {
                pthread_mutex_lock(&b.mu);
                while (b.done < submitted)
                    pthread_cond_wait(&b.cv, &b.mu);
                pthread_mutex_unlock(&b.mu);
            }
            for (unsigned t = start; t < ntodo; t++) {
                int r = put_check_pos(p, &b, todo[t]);
                if (r && rc == 0)
                    rc = r;
            }
        }
        pthread_cond_destroy(&b.cv);
        pthread_mutex_destroy(&b.mu);
    }
    if (rc == 0 && written_mask_out)
        *written_mask_out = target;
    for (unsigned i = 0; i < npos; i++)
        if (s.fd[i] >= 0)
            close(s.fd[i]);
    free(own);
    return rc;
}

static int p_put_stream(void *ctx, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch,
                        const chunk_put_src *src, uint64_t *sums_out)
{
    return p_put_stream_pos(ctx, oid, g, epoch, src, 0, NULL, sums_out);
}

/* ---------------------------------------------------------------- per-server latency, hedging & read-avoid (E31) */
/* Sharded dynamic peer table: 256 cache-line-aligned hash buckets with per-bucket lock and zero fixed peer cap,
 * plus an atomic active-avoid counter so healthy reads bypass locking in cp_peer_is_avoid() completely. */
#define CP_PEER_BUCKETS 256u
#define CP_LAT_WIN 128        /* sliding read latency window (samples per peer) */
#define CP_HEDGE_MIN_MS 20    /* E31: hedge timer floor 20 ms */
#define CP_HEDGE_MAX_MS 500   /* E31: hedge timer ceiling 500 ms */
#define CP_BUCKET_COST 20     /* 1 hedge costs 20 read credits -> 5% cap */
#define CP_BUCKET_CAP 20      /* max 1 hedge burst */
#define CP_BUCKET_INIT 19     /* read #1 brings tokens to 20 -> 5.0% exact over any 20*N reads */
#define CP_AVOID_THRESH 8     /* E31: 8 timeouts in 10 s -> read-avoid */
#define CP_AVOID_WIN_MS 10000 /* E31: 10 s timeout window */
#define CP_AVOID_DUR_MS 30000 /* E31: 30 s read-avoid duration */

typedef struct cp_peer {
    struct cp_peer *next;
    uint32_t node;
    uint32_t lat_us[CP_LAT_WIN];
    unsigned lat_n, lat_pos;
    uint32_t p99_us;
    uint32_t hedge_ms;
    int tokens;
    bool avoid_active;
    int64_t tmo_ms[CP_AVOID_THRESH];
    unsigned tmo_n, tmo_pos;
    int64_t avoid_until_ms;
    uint64_t reads, hedges, avoids, decoded_cells;
} cp_peer;

typedef struct cp_peer_bucket {
    _Alignas(64) pthread_mutex_t mu;
    cp_peer *head;
} cp_peer_bucket;

static cp_peer_bucket cp_buckets[CP_PEER_BUCKETS];
static pthread_once_t cp_peers_once = PTHREAD_ONCE_INIT;
static _Atomic uint64_t cp_avoid_active;

static void cp_peers_init_once(void)
{
    for (size_t i = 0; i < CP_PEER_BUCKETS; i++)
        pthread_mutex_init(&cp_buckets[i].mu, NULL);
}

static cp_peer_bucket *cp_peer_bucket_of(uint32_t node)
{
    pthread_once(&cp_peers_once, cp_peers_init_once);
    uint32_t h = node * 2654435761u;
    h ^= h >> 16;
    return &cp_buckets[h & (CP_PEER_BUCKETS - 1u)];
}

static int64_t cp_now_ms(void)
{
#ifdef TSDB_TEST_HOOKS
    if (chunkpeer_test_now_ms)
        return chunkpeer_test_now_ms();
#endif
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static uint64_t cp_now_us(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ull + (uint64_t)ts.tv_nsec / 1000ull;
}

static cp_peer *cp_peer_find_locked(const cp_peer_bucket *b, uint32_t node)
{
    for (cp_peer *p = b->head; p; p = p->next)
        if (p->node == node)
            return p;
    return NULL;
}

static cp_peer *cp_peer_get_locked(cp_peer_bucket *b, uint32_t node)
{
    cp_peer *p = cp_peer_find_locked(b, node);
    if (p)
        return p;
    pthread_mutex_unlock(&b->mu);
    cp_peer *nw = calloc(1, sizeof *nw);
    if (nw) {
        nw->node = node;
        nw->hedge_ms = CP_HEDGE_MIN_MS;
        nw->tokens = CP_BUCKET_INIT;
    }
    pthread_mutex_lock(&b->mu);
    p = cp_peer_find_locked(b, node);
    if (p) {
        free(nw);
        return p;
    }
    if (!nw)
        return NULL;
    nw->next = b->head;
    b->head = nw;
    return nw;
}

static void cp_peer_record_lat(uint32_t node, uint32_t us)
{
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p) {
        p->lat_us[p->lat_pos] = us;
        p->lat_pos = (p->lat_pos + 1) % CP_LAT_WIN;
        if (p->lat_n < CP_LAT_WIN)
            p->lat_n++;
        /* p99 of up to 128 samples: index ceil(0.99 * n) - 1 is max1 for n < 100, max2 for 100..128 */
        uint32_t m1 = 0, m2 = 0;
        for (unsigned i = 0; i < p->lat_n; i++) {
            uint32_t v = p->lat_us[i];
            if (v >= m1) {
                m2 = m1;
                m1 = v;
            } else if (v > m2) {
                m2 = v;
            }
        }
        p->p99_us = p->lat_n >= 100 ? m2 : m1;
        uint64_t hms = ((uint64_t)p->p99_us * 2u + 999u) / 1000u;
        if (hms < CP_HEDGE_MIN_MS)
            hms = CP_HEDGE_MIN_MS;
        if (hms > CP_HEDGE_MAX_MS)
            hms = CP_HEDGE_MAX_MS;
        p->hedge_ms = (uint32_t)hms;
    }
    pthread_mutex_unlock(&b->mu);
}

static uint32_t cp_peer_begin_read(uint32_t node, bool credit_bucket)
{
    uint32_t hms = CP_HEDGE_MIN_MS;
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p) {
        p->reads++;
        if (credit_bucket && p->tokens < CP_BUCKET_CAP)
            p->tokens++;
        hms = p->hedge_ms;
    }
    pthread_mutex_unlock(&b->mu);
    return hms;
}

static bool cp_peer_reserve_hedge(uint32_t node)
{
    bool ok = false;
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p) {
        if (chunkpeer_mutant == CP_MUT_HEDGEALL) {
            ok = true;
        } else if (p->tokens >= CP_BUCKET_COST) {
            p->tokens -= CP_BUCKET_COST;
            ok = true;
        }
    }
    pthread_mutex_unlock(&b->mu);
    return ok;
}

static void cp_peer_commit_hedge(uint32_t node)
{
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p)
        p->hedges++;
    pthread_mutex_unlock(&b->mu);
}

static void cp_peer_cancel_hedge(uint32_t node)
{
    if (chunkpeer_mutant == CP_MUT_HEDGEALL)
        return;
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_find_locked(b, node);
    if (p) {
        p->tokens += CP_BUCKET_COST;
        if (p->tokens > CP_BUCKET_CAP)
            p->tokens = CP_BUCKET_CAP;
    }
    pthread_mutex_unlock(&b->mu);
}

static void cp_peer_record_timeout(uint32_t node)
{
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    int64_t now = cp_now_ms();
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p) {
        if (p->avoid_until_ms > now) {
            pthread_mutex_unlock(&b->mu);
            return;
        }
        if (p->avoid_until_ms > 0) {
            p->avoid_until_ms = 0;
            p->tmo_n = 0;
            p->tmo_pos = 0;
            if (p->avoid_active) {
                p->avoid_active = false;
                atomic_fetch_sub_explicit(&cp_avoid_active, 1, memory_order_acq_rel);
            }
            fprintf(stderr, "tsdbd: chunk peer %" PRIu32 ": read-avoid expired: resuming direct reads\n", node);
        }
        p->tmo_ms[p->tmo_pos] = now;
        p->tmo_pos = (p->tmo_pos + 1) % CP_AVOID_THRESH;
        if (p->tmo_n < CP_AVOID_THRESH)
            p->tmo_n++;
        if (p->tmo_n == CP_AVOID_THRESH && chunkpeer_mutant != CP_MUT_NOAVOID) {
            int64_t oldest = p->tmo_ms[p->tmo_pos];
            if (now - oldest <= CP_AVOID_WIN_MS) {
                int64_t dur = CP_AVOID_DUR_MS;
#ifdef TSDB_TEST_HOOKS
                if (chunkpeer_test_avoid_ms > 0)
                    dur = chunkpeer_test_avoid_ms;
#endif
                p->avoid_until_ms = now + dur;
                p->tmo_n = 0;
                p->tmo_pos = 0;
                if (!p->avoid_active) {
                    p->avoid_active = true;
                    atomic_fetch_add_explicit(&cp_avoid_active, 1, memory_order_release);
                }
                fprintf(stderr, "tsdbd: chunk peer %" PRIu32 ": %d read timeouts in %d s: read-avoid for %lld s\n",
                        node, CP_AVOID_THRESH, CP_AVOID_WIN_MS / 1000, (long long)(dur / 1000));
            }
        }
    }
    pthread_mutex_unlock(&b->mu);
}

static bool cp_peer_is_avoid(uint32_t node, bool count_avoid)
{
    if (chunkpeer_mutant == CP_MUT_NOAVOID)
        return false;
    if (atomic_load_explicit(&cp_avoid_active, memory_order_acquire) == 0)
        return false;
    bool av = false;
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    int64_t now = cp_now_ms();
    cp_peer *p = cp_peer_find_locked(b, node);
    if (p && p->avoid_until_ms > 0) {
        if (now < p->avoid_until_ms) {
            av = true;
            if (count_avoid)
                p->avoids++;
        } else {
            p->avoid_until_ms = 0;
            p->tmo_n = 0;
            p->tmo_pos = 0;
            if (p->avoid_active) {
                p->avoid_active = false;
                atomic_fetch_sub_explicit(&cp_avoid_active, 1, memory_order_acq_rel);
            }
            fprintf(stderr, "tsdbd: chunk peer %" PRIu32 ": read-avoid expired: resuming direct reads\n", node);
        }
    }
    pthread_mutex_unlock(&b->mu);
    return av;
}

static void cp_peer_add_decoded(uint32_t node, uint64_t n)
{
    if (n == 0)
        return;
    cp_peer_bucket *b = cp_peer_bucket_of(node);
    pthread_mutex_lock(&b->mu);
    cp_peer *p = cp_peer_get_locked(b, node);
    if (p)
        p->decoded_cells += n;
    pthread_mutex_unlock(&b->mu);
}

size_t chunkpeer_peer_stats_get(struct chunkpeer_peer_stats *out, size_t cap)
{
    if (!out || cap == 0)
        return 0;
    pthread_once(&cp_peers_once, cp_peers_init_once);
    size_t n = 0;
    int64_t now = cp_now_ms();
    for (size_t i = 0; i < CP_PEER_BUCKETS && n < cap; i++) {
        cp_peer_bucket *b = &cp_buckets[i];
        pthread_mutex_lock(&b->mu);
        for (const cp_peer *p = b->head; p && n < cap; p = p->next) {
            out[n++] = (struct chunkpeer_peer_stats){
                .peer = p->node,
                .reads = p->reads,
                .hedges = p->hedges,
                .avoids = p->avoids,
                .decoded_cells = p->decoded_cells,
                .hedge_ms = p->hedge_ms,
                .p99_ms = (double)p->p99_us / 1000.0,
                .read_avoid = (chunkpeer_mutant != CP_MUT_NOAVOID && p->avoid_until_ms > now) ? 1 : 0,
            };
        }
        pthread_mutex_unlock(&b->mu);
    }
    return n;
}

void chunkpeer_hedge_reset(void)
{
    pthread_once(&cp_peers_once, cp_peers_init_once);
    for (size_t i = 0; i < CP_PEER_BUCKETS; i++) {
        cp_peer_bucket *b = &cp_buckets[i];
        pthread_mutex_lock(&b->mu);
        cp_peer *list = b->head;
        b->head = NULL;
        uint64_t cleared = 0;
        for (cp_peer *p = list; p; p = p->next)
            if (p->avoid_active)
                cleared++;
        if (cleared)
            atomic_fetch_sub_explicit(&cp_avoid_active, cleared, memory_order_acq_rel);
        pthread_mutex_unlock(&b->mu);
        while (list) {
            cp_peer *nx = list->next;
            free(list);
            list = nx;
        }
    }
}

/* ---------------------------------------------------------------- R9 filled-object tracking (D10) */
#define CP_FILLED_INIT_CAP 1024u
#define CP_FILLED_MAX_CAP (1u << 20) /* up to ~786k concurrent filled entries before per-volume eviction */
enum { CP_FS_EMPTY = 0, CP_FS_USED = 1, CP_FS_TOMB = 2 };
typedef struct cp_filled_ent {
    uint64_t set_ver;
    uint32_t node;
    uint32_t volume;
    uint16_t pos;
    uint8_t state;
    uint8_t oid[16];
} cp_filled_ent;

static pthread_mutex_t cp_filled_mu = PTHREAD_MUTEX_INITIALIZER;
static cp_filled_ent *cp_filled;
static size_t cp_filled_cap, cp_filled_used, cp_filled_tomb;
static _Atomic uint64_t cp_filled_gen_cnt;

uint64_t chunkpeer_filled_gen(void) { return atomic_load_explicit(&cp_filled_gen_cnt, memory_order_acquire); }

static size_t cp_filled_hash(uint32_t node, uint32_t volume, unsigned pos, uint64_t set_ver, const uint8_t oid[16],
                             size_t mask)
{
    uint64_t a = 0, b = 0;
    memcpy(&a, oid, 8);
    memcpy(&b, oid + 8, 8);
    uint64_t h = a ^ (b * 0x9e3779b97f4a7c15ull) ^ ((uint64_t)node << 32 | volume) ^
                 ((uint64_t)pos * 0xbf58476d1ce4e5b9ull) ^ (set_ver * 0x94d049bb133111ebull);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdull;
    h ^= h >> 33;
    return (size_t)(h & mask);
}

static bool cp_filled_eq(const cp_filled_ent *e, uint32_t node, uint32_t volume, unsigned pos, uint64_t set_ver,
                         const uint8_t oid[16])
{
    return e->node == node && e->volume == volume && e->pos == pos && e->set_ver == set_ver &&
           memcmp(e->oid, oid, 16) == 0;
}

static bool cp_filled_rehash_locked(size_t new_cap)
{
    cp_filled_ent *tmp = calloc(new_cap, sizeof *tmp);
    if (!tmp)
        return false;
    size_t mask = new_cap - 1u, n = 0;
    for (size_t i = 0; i < cp_filled_cap; i++) {
        if (cp_filled[i].state != CP_FS_USED)
            continue;
        size_t idx = cp_filled_hash(cp_filled[i].node, cp_filled[i].volume, cp_filled[i].pos, cp_filled[i].set_ver,
                                    cp_filled[i].oid, mask);
        while (tmp[idx].state == CP_FS_USED)
            idx = (idx + 1u) & mask;
        tmp[idx] = cp_filled[i];
        n++;
    }
    free(cp_filled);
    cp_filled = tmp;
    cp_filled_cap = new_cap;
    cp_filled_used = n;
    cp_filled_tomb = 0;
    return true;
}

static void cp_filled_evict_vol_locked(uint32_t volume)
{
    for (size_t i = 0; i < cp_filled_cap; i++) {
        if (cp_filled[i].state == CP_FS_USED && cp_filled[i].volume == volume) {
            cp_filled[i].state = CP_FS_TOMB;
            cp_filled_used--;
            cp_filled_tomb++;
        }
    }
    if (cp_filled_used == 0) {
        free(cp_filled);
        cp_filled = NULL;
        cp_filled_cap = 0;
        cp_filled_tomb = 0;
    }
}

void chunkpeer_note_filled(uint32_t node, uint32_t volume, unsigned pos, uint64_t set_ver, const uint8_t oid[16])
{
    if (node == 0 || !oid || pos >= CHUNK_POS_MAX || set_ver == 0)
        return;
    pthread_mutex_lock(&cp_filled_mu);
    if (cp_filled_cap == 0) {
        if (!cp_filled_rehash_locked(CP_FILLED_INIT_CAP)) {
            pthread_mutex_unlock(&cp_filled_mu);
            return;
        }
    } else if ((cp_filled_used + cp_filled_tomb + 1u) * 4u >= cp_filled_cap * 3u) {
        size_t target = cp_filled_cap;
        if ((cp_filled_used + 1u) * 4u >= cp_filled_cap * 3u) {
            if (cp_filled_cap < CP_FILLED_MAX_CAP)
                target = cp_filled_cap * 2u;
            else
                cp_filled_evict_vol_locked(volume); /* evict only this volume; never disturb other volumes */
        }
        if (cp_filled_cap == 0) {
            if (!cp_filled_rehash_locked(CP_FILLED_INIT_CAP)) {
                pthread_mutex_unlock(&cp_filled_mu);
                return;
            }
        } else if (!cp_filled_rehash_locked(target)) {
            /* OOM fallback: evict only this volume so other volumes keep their filled entries. */
            cp_filled_evict_vol_locked(volume);
            if (cp_filled_cap == 0 || (cp_filled_used + cp_filled_tomb + 1u) >= cp_filled_cap) {
                pthread_mutex_unlock(&cp_filled_mu);
                return;
            }
        }
    }
    size_t mask = cp_filled_cap - 1u;
    size_t idx = cp_filled_hash(node, volume, pos, set_ver, oid, mask);
    size_t first_tomb = cp_filled_cap;
    for (size_t step = 0; step < cp_filled_cap; step++) {
        cp_filled_ent *e = &cp_filled[idx];
        if (e->state == CP_FS_EMPTY) {
            size_t dst = first_tomb < cp_filled_cap ? first_tomb : idx;
            if (dst == first_tomb)
                cp_filled_tomb--;
            cp_filled[dst] = (cp_filled_ent){
                .set_ver = set_ver,
                .node = node,
                .volume = volume,
                .pos = (uint16_t)pos,
                .state = CP_FS_USED,
            };
            memcpy(cp_filled[dst].oid, oid, 16);
            cp_filled_used++;
            atomic_fetch_add_explicit(&cp_filled_gen_cnt, 1, memory_order_release);
            break;
        }
        if (e->state == CP_FS_TOMB) {
            if (first_tomb == cp_filled_cap)
                first_tomb = idx;
        } else if (cp_filled_eq(e, node, volume, pos, set_ver, oid)) {
            break;
        }
        idx = (idx + 1u) & mask;
    }
    pthread_mutex_unlock(&cp_filled_mu);
}

bool chunkpeer_is_filled(uint32_t node, uint32_t volume, unsigned pos, uint64_t set_ver, const uint8_t oid[16])
{
    if (node == 0 || !oid || pos >= CHUNK_POS_MAX || set_ver == 0)
        return false;
    bool found = false;
    pthread_mutex_lock(&cp_filled_mu);
    if (cp_filled_used > 0 && cp_filled_cap > 0) {
        size_t mask = cp_filled_cap - 1u;
        size_t idx = cp_filled_hash(node, volume, pos, set_ver, oid, mask);
        for (size_t step = 0; step < cp_filled_cap; step++) {
            const cp_filled_ent *e = &cp_filled[idx];
            if (e->state == CP_FS_EMPTY)
                break;
            if (e->state == CP_FS_USED && cp_filled_eq(e, node, volume, pos, set_ver, oid)) {
                found = true;
                break;
            }
            idx = (idx + 1u) & mask;
        }
    }
    pthread_mutex_unlock(&cp_filled_mu);
    return found;
}

void chunkpeer_filled_clear_vol(uint32_t volume)
{
    pthread_mutex_lock(&cp_filled_mu);
    if (cp_filled_used > 0 && cp_filled_cap > 0) {
        cp_filled_evict_vol_locked(volume);
        atomic_fetch_add_explicit(&cp_filled_gen_cnt, 1, memory_order_release);
    }
    pthread_mutex_unlock(&cp_filled_mu);
}

void chunkpeer_filled_reset(void)
{
    pthread_mutex_lock(&cp_filled_mu);
    free(cp_filled);
    cp_filled = NULL;
    cp_filled_cap = 0;
    cp_filled_used = 0;
    cp_filled_tomb = 0;
    atomic_fetch_add_explicit(&cp_filled_gen_cnt, 1, memory_order_release);
    pthread_mutex_unlock(&cp_filled_mu);
}

/* ---------------------------------------------------------------- read */
struct cold_obj {
    struct chunkpeer_net net;
    int timeout_ms;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16], oid[16];
    chunk_geom g;
    unsigned npos;
    uint32_t positions;          /* R9 (E10): written-positions bitmap (0 = all k'+m) */
    uint32_t node[CHUNK_POS_MAX];
    int st[CHUNK_POS_MAX];       /* the open's status of each position */
    bool avoided[CHUNK_POS_MAX]; /* skipped at open because its peer was in read-avoid */
    uint64_t *sums[CHUNK_POS_MAX]; /* each position's own table (status OK) */
    uint64_t *rec;               /* the object record's sums, or NULL */
    void (*on_damaged)(void *arg, uint32_t volume, const uint8_t oid[16], unsigned pos, uint32_t node);
    void *on_damaged_arg;
    int (*node_state)(void *arg, uint32_t node);
    void *node_state_arg;
};

static void req_init(struct cs_req *r, uint8_t op, uint32_t volume, uint64_t epoch, const uint8_t vuuid[16],
                     const uint8_t oid[16], unsigned pos)
{
    memset(r, 0, sizeof *r);
    r->op = op;
    r->volume = volume;
    r->epoch = epoch;
    if (vuuid)
        memcpy(r->vuuid, vuuid, 16);
    if (oid)
        memcpy(r->oid, oid, 16);
    r->pos = (uint16_t)pos;
}

/* An answer's rc as a CHUNK_ST_* of a position: a member that did not answer is DOWN (it may well hold the chunk). */
static int st_of(int trc, int32_t rc)
{
    if (trc)
        return CHUNK_ST_DOWN;
    int st = chunksrv_st(rc);
    return st < 0 ? CHUNK_ST_IOERR : st;
}

/* Position pos's header and sums table: CHUNK_ST_OK with *g and *sums (malloc'ed) or a CHUNK_ST_*. With `expect`
 * the whole table is fetched and the header must name expect's geometry; without, one sum (the header alone). */
static int fetch_sums(const struct chunkpeer_net *net, int tmo, uint32_t node, uint32_t volume, uint64_t epoch,
                      const uint8_t vuuid[16], const uint8_t oid[16], unsigned pos, const chunk_geom *expect,
                      chunk_geom *g, uint64_t **sums)
{
    *sums = NULL;
    uint64_t total = expect ? chunk_pos_cells(expect, pos) : 1, got = 0;
    uint64_t *t = expect ? malloc((total ? total : 1) * sizeof *t) : NULL;
    if (expect && !t)
        return CHUNK_ST_IOERR;
    int st = CHUNK_ST_OK;
    do {
        struct cs_req r;
        req_init(&r, CS_OP_SUMS, volume, epoch, vuuid, oid, pos);
        r.off = got;
        r.len = (uint32_t)(total - got < CS_SUMS_MAX ? total - got : CS_SUMS_MAX);
        int32_t rc = 0;
        uint8_t *b = NULL;
        size_t bn = 0;
        int trc = net->call(net->arg, node, &r, tmo, &rc, &b, &bn);
        if ((st = st_of(trc, rc)) != CHUNK_ST_OK) {
            free(b);
            break;
        }
        if (bn < 36) {
            st = CHUNK_ST_DAMAGED;
            free(b);
            break;
        }
        chunk_geom h;
        uint32_t n = get32(b + 32);
        if (chunk_geom_make(&h, get16(b + 8), get16(b + 10), get32(b + 12), get64(b + 16)) != 0 ||
            (expect && (h.k != expect->k || h.m != expect->m || h.cell != expect->cell || h.len != expect->len)) ||
            get64(b + 24) != chunk_pos_cells(&h, pos) || n != r.len || bn != 36 + 8 * (size_t)n) {
            st = CHUNK_ST_DAMAGED; /* another encoding of the object, or an answer that does not parse */
            free(b);
            break;
        }
        *g = h;
        for (uint32_t i = 0; t && i < n; i++)
            t[got + i] = get64(b + 36 + 8 * (size_t)i);
        got += n;
        free(b);
    } while (expect && got < total);
    if (st == CHUNK_ST_OK && expect)
        *sums = t;
    else
        free(t);
    return st;
}

/* ---------------------------------------------------------------- asking the positions at once */
/* Every position is asked on a thread of its own, so that one member that hangs (paused, a stuck disk: the link is up
 * and nothing answers) costs one deadline, not one per position, and an open that has its k' positions stops waiting
 * for it after FAN_GRACE_MS. A thread the caller stopped waiting for finishes on its own: what it shares with the
 * caller is the fan, reference-counted, and the transport, which outlives every context (tsdbd's holds the chunk
 * server while a call is in it). It never touches a context or an object handle. */
#define FAN_GRACE_MS 200

typedef struct ask {
    int st; /* SUMS: CHUNK_ST_*; EPOCH: the call's rc (0, or the error) */
    chunk_geom g;
    uint64_t *sums;
    uint64_t fence;
    bool unsure;
} ask;

typedef struct fan fan;
typedef struct fan_job {
    cp_job job;
    fan *f;
    unsigned i;
} fan_job;

struct fan {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int refs;
    unsigned n, done, ok;
    bool epoch_op; /* CS_OP_EPOCH at epoch, else CS_OP_SUMS (of the whole table with expect, else one sum) */
    struct chunkpeer_net net;
    int tmo;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16], oid[16];
    bool has_expect;
    chunk_geom expect;
    uint32_t node[CHUNK_POS_MAX];
    unsigned pos[CHUNK_POS_MAX]; /* chunk position of each slot (default: i) */
    ask a[CHUNK_POS_MAX];
    bool fin[CHUNK_POS_MAX];
    fan_job job[CHUNK_POS_MAX];
};

static atomic_int fan_threads; /* asks and hedged reads still running, abandoned ones included (chunkpeer_quiesce) */

static void fan_one(fan *f, unsigned i, ask *out)
{
    memset(out, 0, sizeof *out);
    if (!f->epoch_op) {
        out->st = fetch_sums(&f->net, f->tmo, f->node[i], f->volume, f->epoch, f->vuuid, f->oid, f->pos[i],
                             f->has_expect ? &f->expect : NULL, &out->g, &out->sums);
        return;
    }
    struct cs_req r;
    req_init(&r, CS_OP_EPOCH, f->volume, f->epoch, NULL, NULL, 0);
    int32_t arc = 0;
    uint8_t *b = NULL;
    size_t bn = 0;
    int rc = f->net.call(f->net.arg, f->node[i], &r, f->tmo, &arc, &b, &bn);
    if (rc == 0 && arc != 0)
        rc = arc;
    if (rc == 0 && bn != 9)
        rc = TSDB_ERR_IO;
    if (rc == 0) {
        out->fence = get64(b);
        out->unsure = b[8] != 0;
    }
    free(b);
    out->st = rc;
}

static bool fan_ok(const fan *f, const ask *a) { return f->epoch_op ? a->st == 0 : a->st == CHUNK_ST_OK; }

static void fan_unref_locked(fan *f) /* unlocks f->mu; frees f at the last reference */
{
    bool last = --f->refs == 0;
    pthread_mutex_unlock(&f->mu);
    if (!last)
        return;
    for (unsigned i = 0; i < f->n; i++)
        free(f->a[i].sums);
    pthread_cond_destroy(&f->cv);
    pthread_mutex_destroy(&f->mu);
    free(f);
}

static void fan_record(fan *f, unsigned i, ask *a)
{
    pthread_mutex_lock(&f->mu);
    f->a[i] = *a;
    f->fin[i] = true;
    f->done++;
    f->ok += fan_ok(f, a);
    pthread_cond_broadcast(&f->cv);
}

static void fan_work(void *arg)
{
    fan_job *j = arg;
    fan *f = j->f;
    unsigned i = j->i;
    ask a;
    fan_one(f, i, &a);
    fan_record(f, i, &a);
    fan_unref_locked(f); /* may free f (and j embedded in f): never touch j after this */
}

/* Asks positions 0..n-1 of f and waits until all answered, or `need` (> 0) are OK and FAN_GRACE_MS more passed (0
 * grace with need 1: the first OK), or, with stop_on_fail, one failed. out[i] gets each answer (its sums move to the
 * caller), `unfinished` where none came in time. Consumes the caller's reference on f. */
static void fan_run(fan *f, unsigned need, int grace_ms, bool stop_on_fail, ask *out, int unfinished)
{
    pthread_mutex_init(&f->mu, NULL);
    tsdb_cond_init_mono(&f->cv);
    f->refs = 1 + (int)f->n;
    for (unsigned i = 0; i < f->n; i++) {
        f->job[i] = (fan_job){.job = {.fn = fan_work, .arg = &f->job[i]}, .f = f, .i = i};
        if (pool_submit(&f->job[i].job) != 0) { /* no thread: asked here, in turn */
            ask a;
            fan_one(f, i, &a);
            fan_record(f, i, &a);
            f->refs--;
            pthread_mutex_unlock(&f->mu);
        }
    }
    pthread_mutex_lock(&f->mu);
    bool armed = false;
    struct timespec dl;
    while (f->done < f->n && !(stop_on_fail && f->done > f->ok)) {
        if (need && f->ok >= need) {
            if (!armed) {
                tsdb_cond_deadline_ms(&dl, grace_ms);
                armed = true;
            }
            if (pthread_cond_timedwait(&f->cv, &f->mu, &dl) == ETIMEDOUT)
                break;
            continue;
        }
        pthread_cond_wait(&f->cv, &f->mu);
    }
    for (unsigned i = 0; i < f->n; i++) {
        if (f->fin[i]) {
            out[i] = f->a[i];
            f->a[i].sums = NULL;
        } else {
            memset(&out[i], 0, sizeof out[i]);
            out[i].st = unfinished;
        }
    }
    fan_unref_locked(f);
}

static fan *fan_new(const struct chunkpeer *cp, uint32_t volume, uint64_t epoch, const uint32_t *nodes, unsigned n)
{
    fan *f = calloc(1, sizeof *f);
    if (!f)
        return NULL;
    f->net = cp->net;
    f->tmo = timeout_of(cp);
    f->volume = volume;
    f->epoch = epoch;
    f->n = n;
    memcpy(f->node, nodes, n * sizeof *nodes);
    for (unsigned i = 0; i < n; i++)
        f->pos[i] = i;
    return f;
}

/* Cached pool of detached workers shared by p_put_stream, fan_run, and read_race primary/hedge tasks: avoids
 * pthread_create per healthy put/open/read while still spawning overflow threads when peers hang (never starves or
 * deadlocks on nested calls). Pool capacity scales dynamically as clamp(4 * ncpus, 64, 256). */
#define CP_POOL_MIN 64
#define CP_POOL_MAX_CAP 256
#define CP_POOL_IDLE_MS 5000

static pthread_mutex_t pool_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t pool_cv;
static pthread_once_t pool_once = PTHREAD_ONCE_INIT;
static cp_job *pool_head, *pool_tail;
static int pool_idle, pool_queued, pool_total, pool_peak;
static int pool_max = CP_POOL_MIN;
static _Atomic uint64_t pool_oneshots;
static bool pool_draining;

static void pool_init_once(void)
{
    tsdb_cond_init_mono(&pool_cv);
    long ncpu = sysconf(_SC_NPROCESSORS_ONLN);
    int cap = ncpu > 0 ? (int)(ncpu * 4) : CP_POOL_MIN;
    if (cap < CP_POOL_MIN)
        cap = CP_POOL_MIN;
    if (cap > CP_POOL_MAX_CAP)
        cap = CP_POOL_MAX_CAP;
    pool_max = cap;
}

void chunkpeer_pool_stats(int *max_out, int *peak_out, uint64_t *oneshots_out)
{
    pthread_once(&pool_once, pool_init_once);
    pthread_mutex_lock(&pool_mu);
    if (max_out)
        *max_out = pool_max;
    if (peak_out)
        *peak_out = pool_peak;
    pthread_mutex_unlock(&pool_mu);
    if (oneshots_out)
        *oneshots_out = atomic_load_explicit(&pool_oneshots, memory_order_relaxed);
}

void chunkpeer_pool_stats_reset(void)
{
    pthread_once(&pool_once, pool_init_once);
    pthread_mutex_lock(&pool_mu);
    pool_peak = pool_total;
    pthread_mutex_unlock(&pool_mu);
    atomic_store_explicit(&pool_oneshots, 0, memory_order_relaxed);
}

static void *pool_oneshot_main(void *arg)
{
    cp_job *j = arg;
    void (*fn)(void *) = j->fn;
    void *a = j->arg;
    fn(a);
    atomic_fetch_sub(&fan_threads, 1);
    return NULL;
}

static void *pool_worker_main(void *arg)
{
    cp_job *j = arg;
    for (;;) {
        void (*fn)(void *) = j->fn;
        void *a = j->arg;
        fn(a); /* may free j (embedded in read_race): never touch j again */
        atomic_fetch_sub(&fan_threads, 1);
        pthread_mutex_lock(&pool_mu);
        if (pool_head) {
            j = pool_head;
            pool_head = j->next;
            if (!pool_head)
                pool_tail = NULL;
            pool_queued--;
            pthread_mutex_unlock(&pool_mu);
            continue;
        }
        if (pool_draining) {
            pool_total--;
            pthread_cond_broadcast(&pool_cv);
            pthread_mutex_unlock(&pool_mu);
            return NULL;
        }
        pool_idle++;
        struct timespec dl;
        tsdb_cond_deadline_ms(&dl, CP_POOL_IDLE_MS);
        while (!pool_head && !pool_draining) {
            if (pthread_cond_timedwait(&pool_cv, &pool_mu, &dl) == ETIMEDOUT)
                break;
        }
        pool_idle--;
        if (pool_head) {
            j = pool_head;
            pool_head = j->next;
            if (!pool_head)
                pool_tail = NULL;
            pool_queued--;
            pthread_mutex_unlock(&pool_mu);
            continue;
        }
        pool_total--;
        pthread_cond_broadcast(&pool_cv);
        pthread_mutex_unlock(&pool_mu);
        return NULL;
    }
}

static int pool_submit(cp_job *j)
{
    pthread_once(&pool_once, pool_init_once);
    j->next = NULL;
    atomic_fetch_add(&fan_threads, 1);
    pthread_mutex_lock(&pool_mu);
    if (!pool_draining && pool_idle > pool_queued) {
        if (pool_tail)
            pool_tail->next = j;
        else
            pool_head = j;
        pool_tail = j;
        pool_queued++;
        pthread_cond_signal(&pool_cv);
        pthread_mutex_unlock(&pool_mu);
        return 0;
    }
    bool pooled = !pool_draining && pool_total < pool_max;
    if (pooled) {
        pool_total++;
        if (pool_total > pool_peak)
            pool_peak = pool_total;
    }
    pthread_mutex_unlock(&pool_mu);

    pthread_attr_t at;
    pthread_t th;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
#ifdef __APPLE__
    pthread_attr_setstacksize(&at, TSDB_THREAD_STACK);
#endif
    int e = pthread_create(&th, &at, pooled ? pool_worker_main : pool_oneshot_main, j);
    pthread_attr_destroy(&at);
    if (e != 0) {
        if (pooled) {
            pthread_mutex_lock(&pool_mu);
            pool_total--;
            pthread_cond_broadcast(&pool_cv);
            pthread_mutex_unlock(&pool_mu);
        }
        atomic_fetch_sub(&fan_threads, 1);
        return -1;
    }
    if (!pooled)
        atomic_fetch_add_explicit(&pool_oneshots, 1, memory_order_relaxed);
    return 0;
}

void chunkpeer_quiesce(void)
{
    pthread_once(&pool_once, pool_init_once);
    pthread_mutex_lock(&pool_mu);
    pool_draining = true;
    pthread_cond_broadcast(&pool_cv);
    while (pool_total > 0)
        pthread_cond_wait(&pool_cv, &pool_mu);
    pool_draining = false;
    pthread_mutex_unlock(&pool_mu);
    while (atomic_load(&fan_threads) > 0) {
        struct timespec ts = {0, 2 * 1000000L};
        nanosleep(&ts, NULL);
    }
}

/* Synchronous CS_OP_READ loop for one cell range: records read latency on success. */
static int direct_read_call(const struct chunkpeer_net *net, int tmo, uint32_t volume, uint64_t epoch,
                            const uint8_t vuuid[16], const uint8_t oid[16], unsigned pos, uint32_t node, uint64_t off,
                            void *buf, size_t len, uint32_t *lat_us_out, bool *answered_out)
{
    uint64_t t0 = cp_now_us();
    bool answered = true;
    int st = CHUNK_ST_OK;
    for (size_t done = 0; done < len;) {
        struct cs_req r;
        req_init(&r, CS_OP_READ, volume, epoch, vuuid, oid, pos);
        r.off = off + done;
        r.len = (uint32_t)(len - done < CS_READ_MAX ? len - done : CS_READ_MAX);
        int32_t rc = 0;
        uint8_t *b = NULL;
        size_t bn = 0;
        int trc = net->call(net->arg, node, &r, tmo, &rc, &b, &bn);
        if (trc != 0)
            answered = false;
        st = st_of(trc, rc);
        if (st == CHUNK_ST_OK && bn != r.len)
            st = CHUNK_ST_IOERR; /* a short read is an error, never the end */
        if (st == CHUNK_ST_OK)
            memcpy((uint8_t *)buf + done, b, bn);
        free(b);
        if (st != CHUNK_ST_OK)
            break;
        done += r.len;
    }
    uint64_t dt = cp_now_us() - t0;
    uint32_t us = dt > UINT32_MAX ? UINT32_MAX : (uint32_t)dt;
    if (st == CHUNK_ST_OK && answered)
        cp_peer_record_lat(node, us);
    if (lat_us_out)
        *lat_us_out = us;
    if (answered_out)
        *answered_out = answered;
    return st;
}

typedef struct read_ctx {
    struct cold_obj *o;
    unsigned flags;
    bool allow_hedge;
    uint64_t c0, c1;           /* requested cell range [c0, c1] when allow_hedge is true */
    bool has_stripe;
    uint64_t cur_stripe;
    uint32_t seen_direct_mask; /* data positions already visited in the direct pass of cur_stripe */
    uint32_t skip_mask;        /* positions skipped for this entire read_ctx (set by hedge worker) */
    uint32_t lost_mask;        /* positions known DESTROYED / CHUNK_ST_LOST for this read (computed once per read) */
    uint32_t bad_mask;         /* positions known bad in cur_stripe */
    int bad_st[CHUNK_POS_MAX]; /* failure status for positions in bad_mask */
    bool stripe_failed;        /* a failed hedge already proved cur_stripe has < k good positions */
    int stripe_fail_rc;        /* exact E15 error (UNAVAILABLE or CORRUPT) for cur_stripe */
    unsigned failed_direct[CHUNK_K_MAX];
    unsigned hedged_decoded;
    uint32_t hedged_mask;
    uint32_t tmo_recorded_mask; /* positions already charged cp_peer_record_timeout in this p_obj_read */
    bool had_hedge_timeout;
    bool had_avoid;
} read_ctx;

static int src_read(void *ctx, unsigned pos, uint64_t off, void *buf, size_t len);
static const uint64_t *src_sums(void *ctx, unsigned pos, int *status);

/* Reference-counted race between a primary cell read and a hedged decode from other positions (E31).
 * Self-contained: detached threads touch only this struct, net (process-lifetime), and cp_peers — never cold_obj. */
typedef struct read_race {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int refs;
    struct chunkpeer_net net;
    int timeout_ms;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16], oid[16];
    chunk_geom g;
    unsigned npos;
    uint32_t positions;          /* R9 (E10): written-positions bitmap (0 = all k'+m) */
    uint32_t node[CHUNK_POS_MAX];
    int st_open[CHUNK_POS_MAX];
    bool avoided_open[CHUNK_POS_MAX];
    unsigned pos;
    uint64_t cell_off;
    uint64_t obj_off;
    size_t cell_len;
    unsigned flags;
    uint32_t skip_mask;
    /* Primary */
    cp_job pri_job;
    bool pri_done;
    int pri_st;
    uint8_t *pri_buf;
    /* Hedge */
    cp_job hedge_job;
    bool hedge_launched;
    bool hedge_done;
    int hedge_rc;
    uint8_t *hedge_buf;
    chunk_report hedge_rep;
    uint64_t *rec_copy;
    uint64_t *sums_copy[CHUNK_POS_MAX];
    int (*node_state)(void *arg, uint32_t node);
    void *node_state_arg;
} read_race;

static void race_unref_locked(read_race *rr)
{
    bool last = --rr->refs == 0;
    pthread_mutex_unlock(&rr->mu);
    if (!last)
        return;
    free(rr->pri_buf);
    free(rr->hedge_buf);
    free(rr->rec_copy);
    for (unsigned i = 0; i < CHUNK_POS_MAX; i++)
        free(rr->sums_copy[i]);
    pthread_cond_destroy(&rr->cv);
    pthread_mutex_destroy(&rr->mu);
    free(rr);
}

static void race_primary_run(void *arg)
{
    read_race *rr = arg;
    int st;
    if (rr->cell_len > 0 && rr->cell_len <= CS_READ_MAX && rr->pri_buf == NULL) {
        uint64_t t0 = cp_now_us();
        struct cs_req r;
        req_init(&r, CS_OP_READ, rr->volume, rr->epoch, rr->vuuid, rr->oid, rr->pos);
        r.off = rr->cell_off;
        r.len = (uint32_t)rr->cell_len;
        int32_t rc = 0;
        uint8_t *b = NULL;
        size_t bn = 0;
        int trc = rr->net.call(rr->net.arg, rr->node[rr->pos], &r, rr->timeout_ms, &rc, &b, &bn);
        st = st_of(trc, rc);
        if (st == CHUNK_ST_OK && bn != rr->cell_len)
            st = CHUNK_ST_IOERR;
        if (st == CHUNK_ST_OK) {
            uint64_t dt = cp_now_us() - t0;
            cp_peer_record_lat(rr->node[rr->pos], dt > UINT32_MAX ? UINT32_MAX : (uint32_t)dt);
            rr->pri_buf = b;
        } else {
            free(b);
        }
    } else {
        st = direct_read_call(&rr->net, rr->timeout_ms, rr->volume, rr->epoch, rr->vuuid, rr->oid, rr->pos,
                              rr->node[rr->pos], rr->cell_off, rr->pri_buf, rr->cell_len, NULL, NULL);
    }
    pthread_mutex_lock(&rr->mu);
    rr->pri_st = st;
    rr->pri_done = true;
    pthread_cond_broadcast(&rr->cv);
    race_unref_locked(rr);
}

static void race_hedge_run(void *arg)
{
    read_race *rr = arg;
    struct cold_obj ho;
    memset(&ho, 0, sizeof ho);
    ho.net = rr->net;
    ho.timeout_ms = rr->timeout_ms;
    ho.volume = rr->volume;
    ho.epoch = rr->epoch;
    memcpy(ho.vuuid, rr->vuuid, 16);
    memcpy(ho.oid, rr->oid, 16);
    ho.g = rr->g;
    ho.npos = rr->npos;
    ho.positions = rr->positions;
    memcpy(ho.node, rr->node, sizeof ho.node);
    memcpy(ho.st, rr->st_open, sizeof ho.st);
    memcpy(ho.avoided, rr->avoided_open, sizeof ho.avoided);
    for (unsigned i = 0; i < CHUNK_POS_MAX; i++)
        ho.sums[i] = rr->sums_copy[i];
    ho.rec = rr->rec_copy;
    ho.node_state = rr->node_state;
    ho.node_state_arg = rr->node_state_arg;

    read_ctx hctx;
    memset(&hctx, 0, sizeof hctx);
    hctx.o = &ho;
    hctx.flags = rr->flags;
    hctx.allow_hedge = false;
    hctx.skip_mask = rr->skip_mask;
    if (ho.node_state) {
        for (unsigned p = 0; p < ho.npos && p < CHUNK_POS_MAX && p < 32u; p++)
            if (ho.st[p] == CHUNK_ST_LOST || ho.node_state(ho.node_state_arg, ho.node[p]) == CP_NODE_DESTROYED)
                hctx.lost_mask |= (1u << p);
    }

    chunk_source hsrc = {.ctx = &hctx, .read = src_read, .sums = src_sums, .positions = ho.positions};
    for (int i = 0; i < 16; i++)
        snprintf(hsrc.name + 2 * i, sizeof hsrc.name - 2 * (size_t)i, "%02x", rr->oid[i]);
    chunk_report rep;
    memset(&rep, 0, sizeof rep);
    int rc = chunk_read_range(&hsrc, &ho.g, ho.rec, rr->obj_off, rr->cell_len, rr->hedge_buf, rr->flags, &rep);

    pthread_mutex_lock(&rr->mu);
    rr->hedge_rc = rc;
    rr->hedge_rep = rep;
    rr->hedge_done = true;
    pthread_cond_broadcast(&rr->cv);
    race_unref_locked(rr);
}

/* Allocates optional sums copies for a non-RAW hedge (called before spawning race_hedge_run; primary never touches
 * hedge_* or *_copy fields). Returns 0 on success, -1 on OOM. */
static int race_prep_hedge(read_race *rr, const struct cold_obj *o, unsigned flags)
{
    rr->hedge_buf = malloc(rr->cell_len ? rr->cell_len : 1);
    if (!rr->hedge_buf)
        return -1;
    if (!(flags & CHUNK_RR_RAW)) {
        if (o->rec) {
            size_t n = (size_t)chunk_sums_total(&o->g);
            rr->rec_copy = malloc((n ? n : 1) * sizeof *rr->rec_copy);
            if (!rr->rec_copy)
                return -1;
            memcpy(rr->rec_copy, o->rec, n * sizeof *rr->rec_copy);
        } else {
            for (unsigned p = 0; p < o->npos; p++) {
                if (!o->sums[p])
                    continue;
                size_t n = (size_t)chunk_pos_cells(&o->g, p);
                rr->sums_copy[p] = malloc((n ? n : 1) * sizeof *rr->sums_copy[p]);
                if (!rr->sums_copy[p])
                    return -1;
                memcpy(rr->sums_copy[p], o->sums[p], n * sizeof *rr->sums_copy[p]);
            }
        }
    }
    return 0;
}

static int hedge_read_cell(read_ctx *rctx, unsigned pos, uint64_t off, void *buf, size_t len, bool is_direct)
{
    struct cold_obj *o = rctx->o;
    if (pos >= o->npos)
        return CHUNK_ST_ABSENT;
    if (rctx->skip_mask & (1u << pos))
        return CHUNK_ST_DOWN;
    uint32_t node = o->node[pos];
    if (o->st[pos] == CHUNK_ST_LOST || (pos < 32u && (rctx->lost_mask & (1u << pos))))
        return CHUNK_ST_LOST;
    /* Check read-avoid before o->st[pos] for positions skipped at open due to read-avoid, or normal OK positions. */
    if ((o->st[pos] == CHUNK_ST_OK || o->avoided[pos]) && cp_peer_is_avoid(node, true)) {
        rctx->had_avoid = true;
        return chunkpeer_mutant == CP_MUT_HEDGECORRUPT ? CHUNK_ST_DAMAGED : CHUNK_ST_DOWN;
    }
    if (o->st[pos] != CHUNK_ST_OK)
        return o->st[pos];

    uint64_t stripe = off / o->g.cell, in_cell = off % o->g.cell;
    uint64_t obj_off = (stripe * (uint64_t)o->g.k + (uint64_t)pos) * (uint64_t)o->g.cell + in_cell;
    bool can_race = is_direct && o->g.m > 0 && in_cell + len <= o->g.cell && obj_off < o->g.len &&
                    len <= o->g.len - obj_off;

    if (!can_race) {
        uint32_t hms = cp_peer_begin_read(node, false);
        uint32_t lat_us = 0;
        bool answered = false;
        int st = direct_read_call(&o->net, o->timeout_ms, o->volume, o->epoch, o->vuuid, o->oid, pos, node, off, buf,
                                  len, &lat_us, &answered);
        if (st == CHUNK_ST_DOWN && !answered && lat_us >= hms * 1000u) {
            if (!(pos < 32u && (rctx->tmo_recorded_mask & (1u << pos)))) {
                cp_peer_record_timeout(node);
                if (pos < 32u)
                    rctx->tmo_recorded_mask |= 1u << pos;
            }
            rctx->had_hedge_timeout = true;
            if (chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
                return CHUNK_ST_DAMAGED;
        }
        return st;
    }

    uint32_t hms = cp_peer_begin_read(node, true);
    read_race *rr = calloc(1, sizeof *rr);
    if (!rr || (len > CS_READ_MAX && !(rr->pri_buf = malloc(len)))) {
        free(rr);
        return direct_read_call(&o->net, o->timeout_ms, o->volume, o->epoch, o->vuuid, o->oid, pos, node, off, buf, len,
                                NULL, NULL);
    }
    pthread_mutex_init(&rr->mu, NULL);
    tsdb_cond_init_mono(&rr->cv);
    rr->refs = 2; /* caller + primary job */
    rr->net = o->net;
    rr->timeout_ms = o->timeout_ms;
    rr->volume = o->volume;
    rr->epoch = o->epoch;
    memcpy(rr->vuuid, o->vuuid, 16);
    memcpy(rr->oid, o->oid, 16);
    rr->g = o->g;
    rr->npos = o->npos;
    rr->positions = o->positions;
    memcpy(rr->node, o->node, sizeof rr->node);
    memcpy(rr->st_open, o->st, sizeof rr->st_open);
    memcpy(rr->avoided_open, o->avoided, sizeof rr->avoided_open);
    rr->pos = pos;
    rr->cell_off = off;
    rr->obj_off = obj_off;
    rr->cell_len = len;
    rr->flags = rctx->flags;
    rr->skip_mask = rctx->bad_mask | (1u << pos);
    rr->node_state = o->node_state;
    rr->node_state_arg = o->node_state_arg;
    rr->pri_job = (cp_job){.fn = race_primary_run, .arg = rr};

    if (pool_submit(&rr->pri_job) != 0) {
        pthread_mutex_lock(&rr->mu);
        rr->refs = 1;
        race_unref_locked(rr);
        return direct_read_call(&o->net, o->timeout_ms, o->volume, o->epoch, o->vuuid, o->oid, pos, node, off, buf, len,
                                NULL, NULL);
    }

    pthread_mutex_lock(&rr->mu);
    struct timespec dl;
    tsdb_cond_deadline_ms(&dl, (int)hms);
    while (!rr->pri_done) {
        if (pthread_cond_timedwait(&rr->cv, &rr->mu, &dl) == ETIMEDOUT)
            break;
    }
    if (rr->pri_done) {
        int st = rr->pri_st;
        if (st == CHUNK_ST_OK && len > 0)
            memcpy(buf, rr->pri_buf, len);
        race_unref_locked(rr);
        return st;
    }

    /* Hedge timer expired while primary is still in flight. */
    if (!(pos < 32u && (rctx->tmo_recorded_mask & (1u << pos)))) {
        cp_peer_record_timeout(node);
        if (pos < 32u)
            rctx->tmo_recorded_mask |= 1u << pos;
    }
    bool reserved = cp_peer_reserve_hedge(node);
    if (!reserved) {
        while (!rr->pri_done)
            pthread_cond_wait(&rr->cv, &rr->mu);
        int st = rr->pri_st;
        if (st == CHUNK_ST_OK) {
            if (len > 0)
                memcpy(buf, rr->pri_buf, len);
        } else if (st == CHUNK_ST_DOWN) {
            rctx->had_hedge_timeout = true;
            if (chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
                st = CHUNK_ST_DAMAGED;
        }
        race_unref_locked(rr);
        return st;
    }

    /* Launch hedge decode from other positions while keeping primary running: first good answer wins. */
    rctx->had_hedge_timeout = true;
    pthread_mutex_unlock(&rr->mu);
    int prep = race_prep_hedge(rr, o, rctx->flags);
    pthread_mutex_lock(&rr->mu);
    if (rr->pri_done && rr->pri_st == CHUNK_ST_OK) {
        cp_peer_cancel_hedge(node);
        if (len > 0)
            memcpy(buf, rr->pri_buf, len);
        race_unref_locked(rr);
        return CHUNK_ST_OK;
    }
    if (prep == 0) {
        rr->refs++;
        rr->hedge_launched = true;
        rr->hedge_job = (cp_job){.fn = race_hedge_run, .arg = rr};
        if (pool_submit(&rr->hedge_job) == 0) {
            cp_peer_commit_hedge(node);
        } else {
            rr->refs--;
            rr->hedge_launched = false;
            cp_peer_cancel_hedge(node);
        }
    } else {
        cp_peer_cancel_hedge(node);
    }
    while (!(rr->pri_done && rr->pri_st == CHUNK_ST_OK) && !(rr->hedge_done && rr->hedge_rc == 0) &&
           !(rr->pri_done && (!rr->hedge_launched || rr->hedge_done))) {
        pthread_cond_wait(&rr->cv, &rr->mu);
    }
    int ret;
    if (rr->pri_done && rr->pri_st == CHUNK_ST_OK) {
        if (len > 0)
            memcpy(buf, rr->pri_buf, len);
        ret = CHUNK_ST_OK;
    } else if (rr->hedge_done && rr->hedge_rc == 0) {
        if (len > 0)
            memcpy(buf, rr->hedge_buf, len);
        rctx->hedged_decoded += rr->hedge_rep.decoded_cells ? rr->hedge_rep.decoded_cells : 1u;
        if (pos < 32u)
            rctx->hedged_mask |= 1u << pos;
        cp_peer_add_decoded(node, 1);
        ret = CHUNK_ST_OK;
    } else {
        int pri_st = rr->pri_st ? rr->pri_st : CHUNK_ST_DOWN;
        if (rr->hedge_launched && rr->hedge_done &&
            (rr->hedge_rc == TSDB_ERR_UNAVAILABLE || rr->hedge_rc == TSDB_ERR_CORRUPT || rr->hedge_rc == TSDB_ERR_IO)) {
            /* The hedge already probed every other position of this stripe and proved < k good (or corrupt encoding):
             * preserve the exact E15 result and avoid re-reading all survivors a second time in outer degrade(). */
            unsigned ngood = 0, down = 0, lost = 0;
            for (unsigned p = 0; p < o->npos; p++) {
                int pst;
                if (p == pos)
                    pst = pri_st;
                else if (rctx->bad_mask & (1u << p))
                    pst = rctx->bad_st[p];
                else
                    pst = rr->hedge_rep.st[p];
                if (pst == CHUNK_ST_OK || pst == CHUNK_ST_VIRTUAL)
                    ngood++;
                else if (pst == CHUNK_ST_LOST)
                    lost++;
                else if (pst == CHUNK_ST_DOWN)
                    down++;
            }
            int fail_rc = lost > o->g.m ? TSDB_ERR_IO
                          : (ngood < o->g.k && ngood + down >= o->g.k) ? TSDB_ERR_UNAVAILABLE
                                                                       : TSDB_ERR_CORRUPT;
            if (fail_rc == TSDB_ERR_UNAVAILABLE && chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
                fail_rc = TSDB_ERR_CORRUPT;
            rctx->stripe_failed = true;
            rctx->stripe_fail_rc = fail_rc;
        }
        ret = pri_st;
        if (ret == CHUNK_ST_DOWN && chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
            ret = CHUNK_ST_DAMAGED;
    }
    race_unref_locked(rr);
    return ret;
}

static int src_read(void *ctx, unsigned pos, uint64_t off, void *buf, size_t len)
{
    read_ctx *rctx = ctx;
    struct cold_obj *o = rctx->o;
    uint64_t stripe = o->g.cell ? off / o->g.cell : 0;
    if (!rctx->has_stripe || stripe != rctx->cur_stripe) {
        rctx->has_stripe = true;
        rctx->cur_stripe = stripe;
        rctx->seen_direct_mask = 0;
        rctx->bad_mask = 0;
        memset(rctx->bad_st, 0, sizeof rctx->bad_st);
        rctx->stripe_failed = false;
        rctx->stripe_fail_rc = 0;
    }
    uint64_t c = stripe * (uint64_t)o->g.k + (uint64_t)pos;
    bool is_direct = rctx->allow_hedge && pos < o->g.k && c >= rctx->c0 && c <= rctx->c1 &&
                     !(rctx->seen_direct_mask & (1u << pos));
    if (is_direct)
        rctx->seen_direct_mask |= 1u << pos;

    if (rctx->stripe_failed) {
        int st = rctx->stripe_fail_rc == TSDB_ERR_IO          ? CHUNK_ST_LOST
                 : rctx->stripe_fail_rc == TSDB_ERR_UNAVAILABLE ? CHUNK_ST_DOWN
                                                                : CHUNK_ST_DAMAGED;
        if (st == CHUNK_ST_DOWN && chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
            st = CHUNK_ST_DAMAGED;
        if (pos < CHUNK_POS_MAX) {
            rctx->bad_mask |= 1u << pos;
            rctx->bad_st[pos] = st;
        }
        if (is_direct)
            rctx->failed_direct[pos]++;
        return st;
    }

    if (!is_direct && pos < CHUNK_POS_MAX && (rctx->bad_mask & (1u << pos)))
        return rctx->bad_st[pos];

    int st = hedge_read_cell(rctx, pos, off, buf, len, is_direct);
    if (st != CHUNK_ST_OK) {
        if (pos < CHUNK_POS_MAX) {
            rctx->bad_mask |= 1u << pos;
            rctx->bad_st[pos] = st;
        }
        if (is_direct)
            rctx->failed_direct[pos]++;
    }
    return st;
}

static const uint64_t *src_sums(void *ctx, unsigned pos, int *status)
{
    read_ctx *rctx = ctx;
    struct cold_obj *o = rctx->o;
    if (pos >= o->npos || o->st[pos] != CHUNK_ST_OK || !o->sums[pos]) {
        *status = pos < o->npos ? (o->st[pos] != CHUNK_ST_OK ? o->st[pos] : CHUNK_ST_DOWN) : CHUNK_ST_ABSENT;
        return NULL;
    }
    return o->sums[pos];
}

static void p_obj_close(cold_obj *o)
{
    if (!o)
        return;
    for (unsigned i = 0; i < CHUNK_POS_MAX; i++)
        free(o->sums[i]);
    free(o->rec);
    free(o);
}

/* An open with no position OK: NOTFOUND only when every position answered that it holds no such chunk; UNAVAILABLE
 * when one is away or failed to read (its chunk may be there: E15, never CORRUPT for that), CORRUPT when the rest
 * failed their checks (another encoding of the object, a header or table that does not parse). */
static int none_ok(const int *st, unsigned n, unsigned m)
{
    bool away = false, damaged = false;
    unsigned lost = 0;
    for (unsigned i = 0; i < n; i++) {
        lost += st[i] == CHUNK_ST_LOST;
        away |= st[i] == CHUNK_ST_DOWN || st[i] == CHUNK_ST_IOERR;
        damaged |= st[i] == CHUNK_ST_DAMAGED;
    }
    if (lost > m)
        return TSDB_ERR_IO;
    return away ? TSDB_ERR_UNAVAILABLE : damaged ? TSDB_ERR_CORRUPT : TSDB_ERR_NOTFOUND;
}

static int p_obj_open_ver(void *ctx, const uint8_t oid[16], const chunk_geom *expect, const uint64_t *rec_sums,
                          uint32_t positions, uint64_t stripe_version, cold_obj **out)
{
    pctx *p = ctx;
    *out = NULL;
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    struct cold_obj *o = calloc(1, sizeof *o);
    if (!o)
        return TSDB_ERR_NOMEM;
    o->net = p->cp->net;
    o->timeout_ms = timeout_of(p->cp);
    o->volume = p->volume;
    o->epoch = v.epoch;
    o->positions = positions;
    o->on_damaged = p->cp->on_damaged;
    o->on_damaged_arg = p->cp->on_damaged_arg;
    o->node_state = p->cp->node_state;
    o->node_state_arg = p->cp->view_arg;
    memcpy(o->vuuid, p->vuuid, 16);
    memcpy(o->oid, oid, 16);

    /* R9 (r9-whole, D10): for each FILLING position at barrier V and an object with stripe_version < V,
     * read from prev (A) while A is UP and listed as prev; else treat pos as an erasure (CHUNK_ST_DOWN, or
     * CHUNK_ST_LOST when prev is DESTROYED) unless the filling holder B has reported this object filled. */
    bool skip_filling[CHUNK_POS_MAX];
    bool from_prev[CHUNK_POS_MAX];
    bool is_destroyed[CHUNK_POS_MAX];
    memset(skip_filling, 0, sizeof skip_filling);
    memset(from_prev, 0, sizeof from_prev);
    memset(is_destroyed, 0, sizeof is_destroyed);
    bool any_filling_skip = false;
    for (unsigned i = 0; i < v.nstripe; i++) {
        o->node[i] = v.stripe[i];
        if (positions != 0 && !(positions & (1u << i)))
            continue;
        uint64_t barrier = v.stripe_set_ver[i] ? v.stripe_set_ver[i] : v.stripe_version;
        bool pre_barrier = v.stripe_filling[i] && (barrier == 0 || stripe_version < barrier);
        if (pre_barrier && chunkpeer_mutant != CP_MUT_READ_FROM_FILLING) {
            if (v.stripe_prev[i] != 0 && v.stripe_prev_up[i]) {
                o->node[i] = v.stripe_prev[i];
                from_prev[i] = true;
            } else if (!chunkpeer_is_filled(o->node[i], p->volume, i, barrier, oid)) {
                if (v.stripe_prev[i] != 0 && o->node_state &&
                    o->node_state(o->node_state_arg, v.stripe_prev[i]) == CP_NODE_DESTROYED) {
                    is_destroyed[i] = true;
                } else {
                    skip_filling[i] = true;
                    any_filling_skip = true;
                }
            }
        }
        if (!skip_filling[i] && !is_destroyed[i] && o->node_state &&
            o->node_state(o->node_state_arg, o->node[i]) == CP_NODE_DESTROYED)
            is_destroyed[i] = true;
    }
    if (expect) {
        o->g = *expect;
    } else { /* the geometry from the first header found (positions are placed whatever k' is: E9) */
        uint32_t probe_nodes[CHUNK_POS_MAX];
        unsigned probe_pos[CHUNK_POS_MAX], nprobe = 0, probe_lost = 0, probe_unw = 0;
        for (unsigned i = 0; i < v.nstripe; i++) {
            if (positions != 0 && !(positions & (1u << i))) {
                probe_unw++;
                continue;
            }
            if (is_destroyed[i]) {
                probe_lost++;
                continue;
            }
            if (skip_filling[i])
                continue;
            probe_nodes[nprobe] = o->node[i];
            probe_pos[nprobe] = i;
            nprobe++;
        }
        if (nprobe == 0) {
            p_obj_close(o);
            return (probe_lost > 0 && probe_lost + probe_unw > v.m) ? TSDB_ERR_IO
                   : any_filling_skip                               ? TSDB_ERR_UNAVAILABLE
                                                                    : TSDB_ERR_CORRUPT;
        }
        fan *f = fan_new(p->cp, o->volume, o->epoch, probe_nodes, nprobe);
        if (!f) {
            p_obj_close(o);
            return TSDB_ERR_NOMEM;
        }
        for (unsigned j = 0; j < nprobe; j++)
            f->pos[j] = probe_pos[j];
        memcpy(f->vuuid, o->vuuid, 16);
        memcpy(f->oid, oid, 16);
        ask a[CHUNK_POS_MAX];
        fan_run(f, 1, 0, false, a, CHUNK_ST_DOWN);
        int st[CHUNK_POS_MAX];
        unsigned nst = 0;
        bool found = false;
        for (unsigned j = 0; j < nprobe; j++) {
            st[nst++] = a[j].st;
            if (a[j].st == CHUNK_ST_OK && !found) {
                o->g = a[j].g;
                found = true;
            }
        }
        if (!found) {
            for (unsigned j = 0; j < probe_lost && nst < CHUNK_POS_MAX; j++)
                st[nst++] = CHUNK_ST_LOST;
            if (any_filling_skip && nst < CHUNK_POS_MAX)
                st[nst++] = CHUNK_ST_DOWN;
            p_obj_close(o);
            return none_ok(st, nst, v.m);
        }
    }
    o->npos = chunk_npos(&o->g);
    if (o->npos > v.nstripe) {
        p_obj_close(o);
        return TSDB_ERR_CORRUPT; /* an object record of more positions than the volume has members */
    }
    uint32_t active_nodes[CHUNK_POS_MAX];
    unsigned active_pos[CHUNK_POS_MAX];
    unsigned nactive = 0, lost_cnt = 0, unw_cnt = 0;
    for (unsigned i = 0; i < o->npos; i++) {
        if (positions != 0 && !(positions & (1u << i))) {
            o->st[i] = CHUNK_ST_UNWRITTEN; /* E10: known erasure, never asked */
            unw_cnt++;
            continue;
        }
        if (is_destroyed[i]) {
            o->st[i] = CHUNK_ST_LOST; /* E15: permanently destroyed member, fast-fail without RPC */
            lost_cnt++;
            continue;
        }
        if (skip_filling[i]) {
            o->st[i] = CHUNK_ST_DOWN; /* R9 (D10): unfilled on B with prev unavailable: erasure, never ask B */
            continue;
        }
        if (cp_peer_is_avoid(o->node[i], false)) {
            o->avoided[i] = true;
            o->st[i] = rec_sums ? CHUNK_ST_OK : CHUNK_ST_DOWN;
        } else {
            active_nodes[nactive] = o->node[i];
            active_pos[nactive] = i;
            nactive++;
        }
    }
    if (lost_cnt > 0 && lost_cnt + unw_cnt > o->g.m) {
        char hex[33];
        chunk_oid_hex(oid, hex);
        fprintf(stderr, "tsdb: object %s: %u destroyed + %u unwritten of %u positions (> m=%u): data lost\n", hex,
                lost_cnt, unw_cnt, o->npos, o->g.m);
        p_obj_close(o);
        return TSDB_ERR_IO;
    }
    unsigned ok = 0;
    if (nactive > 0) {
        fan *f = fan_new(p->cp, o->volume, o->epoch, active_nodes, nactive);
        if (!f) {
            p_obj_close(o);
            return TSDB_ERR_NOMEM;
        }
        for (unsigned j = 0; j < nactive; j++)
            f->pos[j] = active_pos[j];
        memcpy(f->vuuid, o->vuuid, 16);
        memcpy(f->oid, oid, 16);
        f->has_expect = true;
        f->expect = o->g;
        ask a[CHUNK_POS_MAX];
        /* k' positions are enough to read every byte: one that does not answer by then is DOWN for this handle */
        fan_run(f, o->g.k, FAN_GRACE_MS, false, a, CHUNK_ST_DOWN);
        uint32_t fb_nodes[CHUNK_POS_MAX];
        unsigned fb_pos[CHUNK_POS_MAX];
        unsigned nfb = 0;
        for (unsigned j = 0; j < nactive; j++) {
            unsigned i = active_pos[j];
            o->st[i] = a[j].st;
            o->sums[i] = a[j].sums;
            if (from_prev[i] && o->st[i] == CHUNK_ST_ABSENT && v.stripe[i] != 0 && v.stripe[i] != o->node[i]) {
                /* R9 (r9-return, E28): while returning holder A is FILLING with prev=B (a partial fill), B may lack an
                 * old pre-outage object that A already holds. Probe the active holder before declaring ABSENT so
                 * return reads hit A directly while genuine missing chunks on normal drains still report ABSENT (E15). */
                fb_nodes[nfb] = v.stripe[i];
                fb_pos[nfb] = i;
                nfb++;
                continue;
            }
            ok += o->st[i] == CHUNK_ST_OK;
            if (o->st[i] == CHUNK_ST_DAMAGED && o->on_damaged)
                o->on_damaged(o->on_damaged_arg, o->volume, o->oid, i, o->node[i]);
        }
        if (nfb > 0) {
            fan *ff = fan_new(p->cp, o->volume, o->epoch, fb_nodes, nfb);
            if (!ff) {
                p_obj_close(o);
                return TSDB_ERR_NOMEM;
            }
            for (unsigned j = 0; j < nfb; j++)
                ff->pos[j] = fb_pos[j];
            memcpy(ff->vuuid, o->vuuid, 16);
            memcpy(ff->oid, oid, 16);
            ff->has_expect = true;
            ff->expect = o->g;
            ask afb[CHUNK_POS_MAX];
            fan_run(ff, nfb, FAN_GRACE_MS, false, afb, CHUNK_ST_DOWN);
            for (unsigned j = 0; j < nfb; j++) {
                unsigned i = fb_pos[j];
                o->st[i] = afb[j].st;
                if (afb[j].st == CHUNK_ST_OK) {
                    o->node[i] = fb_nodes[j];
                    o->sums[i] = afb[j].sums;
                    ok++;
                } else if (afb[j].st == CHUNK_ST_DAMAGED && o->on_damaged) {
                    o->on_damaged(o->on_damaged_arg, o->volume, o->oid, i, fb_nodes[j]);
                }
            }
        }
    }
    if (ok == 0) {
        int st_all[CHUNK_POS_MAX];
        unsigned nchk = 0;
        for (unsigned i = 0; i < o->npos; i++) {
            if (o->st[i] == CHUNK_ST_UNWRITTEN)
                continue;
            st_all[nchk++] = o->avoided[i] ? CHUNK_ST_DOWN : o->st[i];
        }
        int rc0 = nchk ? none_ok(st_all, nchk, o->g.m) : TSDB_ERR_CORRUPT;
        if (nactive < nchk && rc0 == TSDB_ERR_UNAVAILABLE && chunkpeer_mutant == CP_MUT_HEDGECORRUPT)
            rc0 = TSDB_ERR_CORRUPT;
        p_obj_close(o);
        return rc0;
    }
    if (rec_sums) {
        size_t n = chunk_sums_total(&o->g);
        if (!(o->rec = malloc(n * sizeof *o->rec))) {
            p_obj_close(o);
            return TSDB_ERR_NOMEM;
        }
        memcpy(o->rec, rec_sums, n * sizeof *o->rec);
    }
    *out = o;
    return 0;
}

static int p_obj_open_pos(void *ctx, const uint8_t oid[16], const chunk_geom *expect, const uint64_t *rec_sums,
                          uint32_t positions, cold_obj **out)
{
    return p_obj_open_ver(ctx, oid, expect, rec_sums, positions, 0, out);
}

static int p_obj_open(void *ctx, const uint8_t oid[16], const chunk_geom *expect, const uint64_t *rec_sums,
                      cold_obj **out)
{
    return p_obj_open_ver(ctx, oid, expect, rec_sums, 0, 0, out);
}

/* Cap per-peer coalesced parallel read size to 4 MiB (matching CS_READ_MAX, well within PL_FRAME_MAX = 8 MiB). */
#define CP_PAR_READ_MAX (4u << 20)
_Static_assert(CP_PAR_READ_MAX <= CS_READ_MAX, "CP_PAR_READ_MAX must not exceed CS_READ_MAX");

/* Refcounted parallel multi-peer read batch for healthy multi-cell remote EC reads: launches one coalesced
 * CS_OP_READ per touched data peer concurrently (up to CP_PAR_READ_MAX per peer), zero extra copy from net->call.
 * Self-contained so timed-out workers can detach cleanly without touching cold_obj or the caller's output buffer. */
typedef struct par_batch par_batch;
typedef struct par_item {
    cp_job job;
    par_batch *pb;
    unsigned idx;
} par_item;

struct par_batch {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int refs;
    unsigned n, left;
    struct chunkpeer_net net;
    int timeout_ms;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16], oid[16];
    unsigned pos[CHUNK_K_MAX];
    uint32_t node[CHUNK_K_MAX];
    uint64_t off[CHUNK_K_MAX];
    uint32_t len[CHUNK_K_MAX];
    uint32_t ncells[CHUNK_K_MAX];
    uint8_t *data[CHUNK_K_MAX];
    int st[CHUNK_K_MAX];
    bool done[CHUNK_K_MAX];
    par_item items[CHUNK_K_MAX];
};

static void par_unref_locked(par_batch *pb)
{
    bool last = --pb->refs == 0;
    pthread_mutex_unlock(&pb->mu);
    if (!last)
        return;
    for (unsigned i = 0; i < pb->n; i++)
        free(pb->data[i]);
    pthread_cond_destroy(&pb->cv);
    pthread_mutex_destroy(&pb->mu);
    free(pb);
}

static void par_item_run(void *arg)
{
    par_item *it = arg;
    par_batch *pb = it->pb;
    unsigned j = it->idx;
    uint64_t t0 = cp_now_us();
    struct cs_req r;
    req_init(&r, CS_OP_READ, pb->volume, pb->epoch, pb->vuuid, pb->oid, pb->pos[j]);
    r.off = pb->off[j];
    r.len = pb->len[j];
    int32_t rc = 0;
    uint8_t *b = NULL;
    size_t bn = 0;
    int trc = pb->net.call(pb->net.arg, pb->node[j], &r, pb->timeout_ms, &rc, &b, &bn);
    int st = st_of(trc, rc);
    if (st == CHUNK_ST_OK && bn != pb->len[j])
        st = CHUNK_ST_IOERR;
    if (st == CHUNK_ST_OK) {
        /* Only feed single-cell RPC latency into the single-cell p99 / hedge timer. */
        if (pb->ncells[j] == 1) {
            uint64_t dt = cp_now_us() - t0;
            cp_peer_record_lat(pb->node[j], dt > UINT32_MAX ? UINT32_MAX : (uint32_t)dt);
        }
    } else {
        free(b);
        b = NULL;
    }
    pthread_mutex_lock(&pb->mu);
    pb->data[j] = b;
    pb->st[j] = st;
    pb->done[j] = true;
    if (--pb->left == 0)
        pthread_cond_broadcast(&pb->cv);
    par_unref_locked(pb);
}

static bool try_remote_read_parallel(const struct cold_obj *o, uint32_t lost_mask, uint64_t off, uint64_t len,
                                     uint8_t *buf, unsigned flags, uint32_t *tmo_recorded_out)
{
    *tmo_recorded_out = 0;
    unsigned k = o->g.k;
    if (len == 0 || k < 2 || o->g.cell == 0 || !o->rec || off > o->g.len || len > o->g.len - off)
        return false;
    uint64_t c0 = off / o->g.cell, c1 = (off + len - 1) / o->g.cell;
    if (c1 <= c0)
        return false;
    bool raw = (flags & CHUNK_RR_RAW) != 0;
    uint64_t s0 = c0 / k, s1 = c1 / k;

    unsigned pos_list[CHUNK_K_MAX], ntouched = 0;
    for (unsigned p = 0; p < k; p++) {
        uint64_t fs = (s0 * k + p < c0) ? (s0 + 1) : s0;
        uint64_t ls;
        if (s1 * k + p > c1) {
            if (s1 == 0)
                continue;
            ls = s1 - 1;
        } else {
            ls = s1;
        }
        if (fs > ls)
            continue;
        if (p >= o->npos || o->st[p] != CHUNK_ST_OK || o->avoided[p] || (p < 32u && (lost_mask & (1u << p))))
            return false;
        if (o->positions != 0 && !(o->positions & (1u << p)))
            return false;
        if (cp_peer_is_avoid(o->node[p], false))
            return false;
        if (o->node_state && o->node_state(o->node_state_arg, o->node[p]) != CP_NODE_UP)
            return false;
        pos_list[ntouched++] = p;
    }
    if (ntouched < 2)
        return false;

    uint64_t max_stripes = CP_PAR_READ_MAX / o->g.cell;
    if (max_stripes == 0)
        max_stripes = 1;

    for (uint64_t sb = s0; sb <= s1; sb += max_stripes) {
        uint64_t se = sb + max_stripes - 1;
        if (se > s1)
            se = s1;

        unsigned nb = 0;
        unsigned bpos[CHUNK_K_MAX];
        uint64_t bfs[CHUNK_K_MAX], bls[CHUNK_K_MAX], boff[CHUNK_K_MAX], blen[CHUNK_K_MAX];
        for (unsigned j = 0; j < ntouched; j++) {
            unsigned p = pos_list[j];
            uint64_t fs = (sb * k + p < c0) ? (sb + 1) : sb;
            uint64_t ls;
            if (se * k + p > c1) {
                if (se == 0)
                    continue;
                ls = se - 1;
            } else {
                ls = se;
            }
            if (fs > ls)
                continue;
            uint64_t first_c = fs * k + p, last_c = ls * k + p;
            uint64_t first_cs = first_c * o->g.cell;
            uint64_t last_cs = last_c * o->g.cell, last_cl = chunk_cell_len(&o->g, last_c);
            uint64_t first_trim = (raw && off > first_cs) ? (off - first_cs) : 0;
            uint64_t last_end = (raw && off + len < last_cs + last_cl) ? (off + len - last_cs) : last_cl;
            uint64_t span_off = fs * (uint64_t)o->g.cell + first_trim;
            uint64_t span_len = (ls - fs) * (uint64_t)o->g.cell + last_end - first_trim;
            if (span_len == 0 || span_len > CS_READ_MAX)
                return false;
            bpos[nb] = p;
            bfs[nb] = fs;
            bls[nb] = ls;
            boff[nb] = span_off;
            blen[nb] = span_len;
            nb++;
        }
        if (nb == 0)
            continue;

        par_batch *pb = calloc(1, sizeof *pb);
        if (!pb)
            return false;
        pthread_mutex_init(&pb->mu, NULL);
        tsdb_cond_init_mono(&pb->cv);
        pb->refs = 1 + (int)nb;
        pb->n = nb;
        pb->left = nb;
        pb->net = o->net;
        pb->timeout_ms = o->timeout_ms;
        pb->volume = o->volume;
        pb->epoch = o->epoch;
        memcpy(pb->vuuid, o->vuuid, 16);
        memcpy(pb->oid, o->oid, 16);
        uint32_t max_hms = 20, max_ncells = 1;
        for (unsigned j = 0; j < nb; j++) {
            unsigned p = bpos[j];
            uint32_t hms = cp_peer_begin_read(o->node[p], false);
            if (hms > max_hms)
                max_hms = hms;
            uint32_t nc = (uint32_t)(bls[j] - bfs[j] + 1);
            if (nc > max_ncells)
                max_ncells = nc;
            pb->pos[j] = p;
            pb->node[j] = o->node[p];
            pb->off[j] = boff[j];
            pb->len[j] = (uint32_t)blen[j];
            pb->ncells[j] = nc;
            pb->items[j] = (par_item){.job = {.fn = par_item_run, .arg = &pb->items[j]}, .pb = pb, .idx = j};
        }

        unsigned sub_fail = 0;
        for (unsigned j = 0; j < nb; j++) {
            if (pool_submit(&pb->items[j].job) != 0)
                sub_fail++;
        }
        if (sub_fail > 0) {
            pthread_mutex_lock(&pb->mu);
            pb->refs -= (int)sub_fail;
            pb->left -= sub_fail;
            while (pb->left > 0)
                pthread_cond_wait(&pb->cv, &pb->mu);
            par_unref_locked(pb);
            return false;
        }

        pthread_mutex_lock(&pb->mu);
        uint64_t wait_ms = (uint64_t)max_hms * (uint64_t)max_ncells;
        if (o->timeout_ms > 0 && wait_ms > (uint64_t)o->timeout_ms)
            wait_ms = (uint64_t)o->timeout_ms;
        struct timespec dl;
        tsdb_cond_deadline_ms(&dl, (int)wait_ms);
        while (pb->left > 0) {
            if (pthread_cond_timedwait(&pb->cv, &pb->mu, &dl) == ETIMEDOUT)
                break;
        }
        if (pb->left > 0) {
            /* One or more peers exceeded the deadline: record timeouts toward read-avoid only for single-cell RPCs
             * (so multi-cell coalesced reads on a busy healthy cluster do not falsely trip read-avoid), detach
             * remaining workers cleanly, and fall back to per-stripe hedged reading without skipping any peer. */
            uint32_t tnodes[CHUNK_K_MAX];
            uint32_t tmask = 0;
            unsigned nt = 0;
            for (unsigned j = 0; j < nb; j++) {
                if (!pb->done[j] && pb->ncells[j] == 1) {
                    tnodes[nt++] = pb->node[j];
                    if (pb->pos[j] < 32u)
                        tmask |= 1u << pb->pos[j];
                }
            }
            par_unref_locked(pb);
            for (unsigned j = 0; j < nt; j++)
                cp_peer_record_timeout(tnodes[j]);
            *tmo_recorded_out = tmask;
            return false;
        }
        bool ok = true;
        for (unsigned j = 0; j < nb; j++)
            if (pb->st[j] != CHUNK_ST_OK || !pb->data[j])
                ok = false;
        pthread_mutex_unlock(&pb->mu);

        if (ok) {
            for (unsigned j = 0; j < nb && ok; j++) {
                unsigned p = bpos[j];
                uint64_t base = chunk_sums_base(&o->g, p);
                const uint8_t *src = pb->data[j];
                uint64_t span_off = pb->off[j];
                for (uint64_t s = bfs[j]; s <= bls[j]; s++) {
                    uint64_t c = s * k + p;
                    uint64_t cs = c * o->g.cell, cl = chunk_cell_len(&o->g, c);
                    if (!raw) {
                        const uint8_t *cellp = src + (size_t)((s - bfs[j]) * o->g.cell);
                        if (chunkpeer_mutant != CP_MUT_NOSUMCMP && xxh64(cellp, (size_t)cl, 0) != o->rec[base + s]) {
                            ok = false;
                            break;
                        }
                    }
                    uint64_t a = off > cs ? off : cs;
                    uint64_t b = off + len < cs + cl ? off + len : cs + cl;
                    uint64_t chunk_off = s * (uint64_t)o->g.cell + (a - cs);
                    memcpy(buf + (a - off), src + (size_t)(chunk_off - span_off), (size_t)(b - a));
                }
            }
        }
        pthread_mutex_lock(&pb->mu);
        par_unref_locked(pb);
        if (!ok)
            return false;
    }
    return true;
}

static int p_obj_read(cold_obj *o, uint64_t off, uint64_t len, void *buf, unsigned flags, chunk_report *rep)
{
    chunk_report local_rep;
    if (!rep)
        rep = &local_rep;
    memset(rep, 0, sizeof *rep);
    uint32_t lost_mask = 0;
    if (o->node_state) {
        unsigned lost_cnt = 0, unw_cnt = 0;
        for (unsigned p = 0; p < o->npos && p < CHUNK_POS_MAX; p++) {
            if (o->st[p] == CHUNK_ST_UNWRITTEN) {
                unw_cnt++;
                continue;
            }
            if (o->st[p] == CHUNK_ST_LOST || o->node_state(o->node_state_arg, o->node[p]) == CP_NODE_DESTROYED) {
                lost_cnt++;
                if (p < 32u)
                    lost_mask |= (1u << p);
                rep->st[p] = CHUNK_ST_LOST;
            }
        }
        if (lost_cnt > 0 && lost_cnt + unw_cnt > o->g.m)
            return TSDB_ERR_IO;
    }
    uint32_t tmo_recorded_mask = 0;
    if (try_remote_read_parallel(o, lost_mask, off, len, buf, flags, &tmo_recorded_mask))
        return 0;
    read_ctx rctx;
    memset(&rctx, 0, sizeof rctx);
    rctx.o = o;
    rctx.flags = flags;
    rctx.lost_mask = lost_mask;
    rctx.tmo_recorded_mask = tmo_recorded_mask;
    if (len > 0 && o->g.cell > 0) {
        rctx.allow_hedge = true;
        rctx.c0 = off / o->g.cell;
        rctx.c1 = (off + len - 1) / o->g.cell;
    }
    chunk_source src = {.ctx = &rctx, .read = src_read, .sums = src_sums, .positions = o->positions};
    for (int i = 0; i < 16; i++)
        snprintf(src.name + 2 * i, sizeof src.name - 2 * (size_t)i, "%02x", o->oid[i]);
    int rc = chunk_read_range(&src, &o->g, o->rec, off, len, buf, flags, rep);
    if (rc == 0) {
        for (unsigned p = 0; p < o->npos && p < 32u; p++)
            if (rep->st[p] == CHUNK_ST_OK && (rctx.hedged_mask & (1u << p)))
                rep->st[p] = CHUNK_ST_DOWN;
        unsigned attr = 0;
        if (rep->decoded_cells > 0) {
            for (unsigned p = 0; p < o->g.k; p++) {
                if (rctx.failed_direct[p] > 0) {
                    cp_peer_add_decoded(o->node[p], rctx.failed_direct[p]);
                    attr += rctx.failed_direct[p];
                }
            }
            if (rep->decoded_cells > attr) {
                unsigned rem = rep->decoded_cells - attr;
                unsigned unattr[CHUNK_K_MAX], nun = 0;
                for (unsigned p = 0; p < o->g.k; p++)
                    if (rep->st[p] != CHUNK_ST_OK && rctx.failed_direct[p] == 0 && !(rctx.hedged_mask & (1u << p)))
                        unattr[nun++] = p;
                if (nun == 0) {
                    for (unsigned p = 0; p < o->g.k; p++)
                        if (rep->st[p] != CHUNK_ST_OK)
                            unattr[nun++] = p;
                }
                for (unsigned i = 0; i < nun && rem > 0; i++) {
                    unsigned share = rem / (nun - i);
                    if (share == 0)
                        share = 1;
                    cp_peer_add_decoded(o->node[unattr[i]], share);
                    rem -= share;
                }
            }
        }
        rep->decoded_cells += rctx.hedged_decoded;
    } else if (rc == TSDB_ERR_UNAVAILABLE && (rctx.had_hedge_timeout || rctx.had_avoid) &&
               chunkpeer_mutant == CP_MUT_HEDGECORRUPT) {
        rc = TSDB_ERR_CORRUPT;
    }
    if (o->on_damaged) {
        for (unsigned p = 0; p < o->npos; p++) {
            if (rep->st[p] == CHUNK_ST_DAMAGED)
                o->on_damaged(o->on_damaged_arg, o->volume, o->oid, p, o->node[p]);
        }
    }
    return rc;
}

static const chunk_geom *p_obj_geom(const cold_obj *o) { return &o->g; }

/* ---------------------------------------------------------------- delete (D13: only by MK_GC, r8k) */
static int p_del(void *ctx, const uint8_t oid[16], unsigned pos, uint64_t epoch, int reason)
{
    pctx *p = ctx;
    if (chunkpeer_mutant != CP_MUT_DELBEFOREGC) {
        if (!atomic_exchange(&p->del_said, true))
            fprintf(stderr, "tsdbd: volume %" PRIu32 ": direct chunk deletes on a cluster volume are refused "
                            "(chunks are deleted only by a committed MK_GC): %s refused\n", p->volume,
                    reason == COLD_DEL_SWEEP ? "open's sweep of orphans" : "direct delete");
        return TSDB_ERR_UNAVAILABLE;
    }
    struct chunkpeer_view v; /* planted: R7's delete, through to the member */
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    if (pos >= v.nstripe)
        return TSDB_ERR_NOTFOUND;
    if (p->cp->node_state) {
        int nst = p->cp->node_state(p->cp->view_arg, v.stripe[pos]);
        if (nst == CP_NODE_DESTROYED)
            return TSDB_ERR_NOTFOUND;
        if (nst == CP_NODE_DOWN)
            return TSDB_ERR_UNAVAILABLE;
    }
    struct cs_req r;
    req_init(&r, CS_OP_DEL, p->volume, epoch, p->vuuid, oid, pos);
    int32_t arc = 0;
    uint8_t *b = NULL;
    size_t bn = 0;
    rc = p->cp->net.call(p->cp->net.arg, v.stripe[pos], &r, timeout_of(p->cp), &arc, &b, &bn);
    free(b);
    return rc ? rc : arc;
}

static int p_del_gc(void *ctx, const uint8_t oid[16], unsigned pos, uint64_t epoch, uint64_t mk_pos)
{
    pctx *p = ctx;
    if (mk_pos == 0 || epoch == 0)
        return TSDB_ERR_INVALID;
    if (!p_writable(p))
        return TSDB_ERR_UNAVAILABLE;
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    if (pos >= v.nstripe)
        return TSDB_ERR_NOTFOUND;
    if (p->cp->node_state) {
        int nst = p->cp->node_state(p->cp->view_arg, v.stripe[pos]);
        if (nst == CP_NODE_DESTROYED)
            return TSDB_ERR_NOTFOUND;
        if (nst == CP_NODE_DOWN)
            return TSDB_ERR_UNAVAILABLE;
    }
    struct cs_req r;
    req_init(&r, CS_OP_DEL, p->volume, epoch, p->vuuid, oid, pos);
    int32_t arc = 0;
    uint8_t *b = NULL;
    size_t bn = 0;
    rc = p->cp->net.call(p->cp->net.arg, v.stripe[pos], &r, timeout_of(p->cp), &arc, &b, &bn);
    free(b);
    int res = rc ? rc : arc;
    if (res == 0)
        see_fence(p, epoch);
    return res;
}

/* ---------------------------------------------------------------- list */
static int list_entry(const uint8_t *e, chunk_listed *c, uint8_t vuuid[16])
{
    memset(c, 0, sizeof *c);
    memcpy(c->oid, e, 16);
    c->pos = get16(e + 16);
    c->size = get64(e + 18);
    c->epoch = get64(e + 26);
    memcpy(c->vuuid, e + 34, 16);
    if (vuuid)
        memcpy(vuuid, c->vuuid, 16);
    c->status = e[50];
    return e[50]; /* the entry's status */
}

/* One page of member `node`'s listing after the cursor: 0 with the body, or an error. */
static int list_page(pctx *p, uint32_t node, bool has_cursor, const uint8_t coid[16], unsigned cpos, uint32_t max,
                     uint8_t **body, size_t *bn, uint32_t *n, bool *more)
{
    *body = NULL;
    if (p->cp->node_state && p->cp->node_state(p->cp->view_arg, node) != CP_NODE_UP)
        return TSDB_ERR_UNAVAILABLE;
    struct cs_req r;
    req_init(&r, CS_OP_LIST, p->volume, 0, NULL, has_cursor ? coid : NULL, has_cursor ? cpos : 0);
    r.has_cursor = has_cursor;
    r.len = max;
    int32_t arc = 0;
    int rc = p->cp->net.call(p->cp->net.arg, node, &r, timeout_of(p->cp), &arc, body, bn);
    if (rc == 0 && arc != 0)
        rc = arc;
    if (rc == 0 && (*bn < 5 || (*n = get32(*body)) > max || *bn != 5 + (size_t)*n * CS_LIST_ENTRY))
        rc = TSDB_ERR_IO; /* a listing cut short or garbled is an error, never the end */
    if (rc) {
        free(*body);
        *body = NULL;
        return rc;
    }
    *more = (*body)[4] != 0;
    return 0;
}

static int p_list_names(void *ctx, chunk_list_fn fn, void *fctx)
{
    pctx *p = ctx;
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    for (unsigned i = 0; i < v.nstripe && rc == 0; i++) {
        bool has = false, more = true;
        uint8_t coid[16] = {0};
        unsigned cpos = 0;
        while (more && rc == 0) {
            uint8_t *b;
            size_t bn;
            uint32_t n = 0;
            if ((rc = list_page(p, v.stripe[i], has, coid, cpos, chunkpeer_test_list_max, &b, &bn, &n, &more)) != 0)
                break;
            for (uint32_t j = 0; j < n && rc == 0; j++) {
                chunk_listed c;
                list_entry(b + 5 + (size_t)j * CS_LIST_ENTRY, &c, NULL);
                c.store = (int)v.stripe[i]; /* our token: the member (owner asks it) */
                rc = fn(fctx, &c);
                memcpy(coid, c.oid, 16);
                cpos = c.pos;
                has = true;
            }
            free(b);
            if (n == 0)
                break;
        }
    }
    return rc;
}

/* The (oid, pos) just before c's in a member's listing order (oid bytes, then pos): a one-entry page after it is c. */
static bool cursor_before(const chunk_listed *c, uint8_t oid[16], unsigned *pos)
{
    memcpy(oid, c->oid, 16);
    if (c->pos > 0) {
        *pos = c->pos - 1u;
        return true;
    }
    int i = 15;
    while (i >= 0 && oid[i] == 0)
        oid[i--] = 0xff;
    if (i < 0)
        return false; /* the first name there is: no cursor */
    oid[i]--;
    *pos = CHUNK_POS_MAX - 1; /* the highest position a cursor may name (cs_req_decode) */
    return true;
}

static int p_owner(void *ctx, const chunk_listed *c, uint8_t vuuid[16])
{
    pctx *p = ctx;
    uint8_t coid[16];
    unsigned cpos = 0;
    bool has = cursor_before(c, coid, &cpos);
    uint8_t *b;
    size_t bn;
    uint32_t n = 0;
    bool more;
    int rc = list_page(p, (uint32_t)c->store, has, coid, cpos, 4, &b, &bn, &n, &more);
    if (rc)
        return rc;
    rc = TSDB_ERR_NOTFOUND;
    for (uint32_t j = 0; j < n; j++) { /* the copies of one (oid, pos) are listed together */
        chunk_listed e;
        int st = list_entry(b + 5 + (size_t)j * CS_LIST_ENTRY, &e, vuuid);
        if (memcmp(e.oid, c->oid, 16) || e.pos != c->pos)
            break;
        if (st == CHUNK_ST_OK) {
            rc = 0;
            break;
        }
        rc = TSDB_ERR_CORRUPT;
    }
    free(b);
    return rc;
}

/* ---------------------------------------------------------------- epoch and state */
/* EPOCH at e on every stripe member at once (e 0: only asks): how many hold e (a fence at or above it, a store that is
 * sure) in *held, how many answered at all in *answered (NULL: not wanted); *first_bad the first that did not hold it
 * (its index), its answer in *bad. */
static int ask_all(pctx *p, uint64_t e, bool stop_on_fail, bool skip_destroyed, unsigned *held, unsigned *answered,
                   unsigned *nstripe, int *first_bad, ask *bad)
{
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    uint32_t active[CHUNK_POS_MAX];
    unsigned map[CHUNK_POS_MAX], nactive = 0;
    bool dest[CHUNK_POS_MAX];
    memset(dest, 0, sizeof dest);
    for (unsigned i = 0; i < v.nstripe; i++) {
        if (p->cp->node_state && p->cp->node_state(p->cp->view_arg, v.stripe[i]) == CP_NODE_DESTROYED) {
            dest[i] = true;
            continue;
        }
        active[nactive] = v.stripe[i];
        map[nactive] = i;
        nactive++;
    }
    ask a[CHUNK_POS_MAX];
    memset(a, 0, sizeof a);
    for (unsigned i = 0; i < v.nstripe; i++)
        a[i].st = TSDB_ERR_UNAVAILABLE;
    if (nactive > 0) {
        fan *f = fan_new(p->cp, p->volume, e, active, nactive);
        if (!f)
            return TSDB_ERR_NOMEM;
        f->epoch_op = true;
        ask fa[CHUNK_POS_MAX];
        fan_run(f, 0, 0, stop_on_fail, fa, TSDB_ERR_UNAVAILABLE);
        for (unsigned j = 0; j < nactive; j++)
            a[map[j]] = fa[j];
    }
    *held = 0;
    if (answered)
        *answered = 0;
    *nstripe = v.nstripe;
    *first_bad = -1;
    for (unsigned i = 0; i < v.nstripe; i++) {
        if (dest[i]) {
            if (skip_destroyed) {
                (*held)++;
                continue;
            }
            if (*first_bad < 0) {
                *first_bad = (int)i;
                *bad = a[i];
            }
            continue;
        }
        if (a[i].st == 0) {
            see_fence(p, a[i].fence);
            if (answered)
                (*answered)++;
        }
        if (a[i].st == 0 && a[i].fence >= e && !a[i].unsure) {
            (*held)++;
            continue;
        }
        if (*first_bad < 0) {
            *first_bad = (int)i;
            *bad = a[i];
            if (bad->st == 0)
                bad->st = bad->unsure ? CHUNK_ERR_EPOCH_UNSURE : CHUNK_ERR_FENCED;
        }
    }
    return 0;
}

/* At attach (a writer's open, a promotion, a replica's open). A member that is away or does not take e makes the
 * context unfenced: no put or delete until every member holds the copy's epoch (asked again by writable, at most once a
 * second). Never an error for members that are away: an attach that failed would refuse the volume until tsdbd
 * restarts, and a cluster's cold start opens its volumes before the chunk links are up. */
static int p_see_epoch(void *ctx, uint64_t e)
{
    pctx *p = ctx;
    struct chunkpeer_view v;
    if (p->cp->view(p->cp->view_arg, p->volume, &v) == 0 && v.nstripe == 0) {
        /* R10: formerly-EC volume converted to replicas=3 (nstripe == 0): nothing to fence, no puts/deletes.
         * Leaving asked_ms untouched (0) lets writable() re-fence immediately if the volume converts back to EC. */
        atomic_store(&p->unfenced, true);
        return 0;
    }
    unsigned held, n;
    int bad_i;
    ask bad;
    int rc = ask_all(p, e, false, true, &held, NULL, &n, &bad_i, &bad);
    if (rc)
        return rc;
    if (held == n) {
        atomic_store(&p->unfenced, false);
        return 0;
    }
    atomic_store(&p->unfenced, true);
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    atomic_store(&p->asked_ms, (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000);
    fprintf(stderr, "tsdbd: volume %" PRIu32 ": %u of %u stripe members do not hold epoch %" PRIu64 " (position %d: "
                    "%s): no put or delete of the volume until they do (asked again every second)\n",
            p->volume, n - held, n, e, bad_i, err_name(bad.st));
    return 0;
}

static uint64_t p_epoch(void *ctx) { return atomic_load(&((pctx *)ctx)->seen); }

static bool p_writable(void *ctx)
{
    pctx *p = ctx;
    if (!atomic_load(&p->unfenced))
        return true;
    if (chunkpeer_mutant == CP_MUT_STICKY)
        return false; /* planted: unfenced for the context's life (a promoted leader never settles again) */
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    int64_t now = (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000, last = atomic_load(&p->asked_ms);
    if (now - last < 1000 || !atomic_compare_exchange_strong(&p->asked_ms, &last, now))
        return false; /* asked within the last second, or another thread asks now */
    struct chunkpeer_view v;
    if (view_of(p, &v) != 0 || v.epoch == 0)
        return false;
    unsigned held, n;
    int bad_i;
    ask bad;
    if (ask_all(p, v.epoch, true, true, &held, NULL, &n, &bad_i, &bad) != 0 || held != n)
        return false;
    atomic_store(&p->unfenced, false);
    fprintf(stderr, "tsdbd: volume %" PRIu32 ": every stripe member holds epoch %" PRIu64 ": puts and deletes go "
                    "on\n", p->volume, v.epoch);
    return true;
}

/* Every member answered: an unsure store is UP (as the directory backend's is) and refuses puts itself; counting it
 * down made eccold's stripe_ok refuse every settle before its put while one store was unsure (ecbasic's D9 case). */
static bool p_all_up(void *ctx)
{
    unsigned held, up, n;
    int bad_i;
    ask bad;
    if (chunkpeer_mutant == CP_MUT_UNSUREDOWN)
        return ask_all(ctx, 0, true, false, &held, &up, &n, &bad_i, &bad) == 0 && held == n; /* planted: unsure is down */
    return ask_all(ctx, 0, true, false, &held, &up, &n, &bad_i, &bad) == 0 && up == n;
}

static uint64_t p_stripe_version(void *ctx)
{
    struct chunkpeer_view v;
    return view_of(ctx, &v) == 0 ? v.stripe_version : 0;
}

static bool p_gc_suspended(void *ctx)
{
    struct chunkpeer_view v;
    return view_of(ctx, &v) != 0 || v.gc_suspended != 0;
}

static unsigned p_nstripe(void *ctx)
{
    struct chunkpeer_view v;
    return view_of(ctx, &v) == 0 ? v.nstripe : 0;
}

/* R9 (E10): probe stripe positions in `probe_mask` (0 = all nstripe) with bounded timeout; returns bitmap of UP
 * positions (and when require_epoch > 0, holding a durable non-unsure fence >= require_epoch). */
static int p_stripe_up_mask(void *ctx, uint64_t require_epoch, uint32_t probe_mask, uint32_t *up_mask_out,
                            unsigned *npos_out)
{
    pctx *p = ctx;
    *up_mask_out = 0;
    *npos_out = 0;
    struct chunkpeer_view v;
    int rc = view_of(p, &v);
    if (rc)
        return rc;
    *npos_out = v.nstripe;
    uint32_t full = v.nstripe < 32 ? ((1u << v.nstripe) - 1u) : ~0u;
    uint32_t want = probe_mask ? (probe_mask & full) : full;
    uint32_t nodes[CHUNK_POS_MAX];
    unsigned pidx[CHUNK_POS_MAX], n = 0;
    for (unsigned i = 0; i < v.nstripe; i++) {
        if (!(want & (1u << i)))
            continue;
        nodes[n] = v.stripe[i];
        pidx[n] = i;
        n++;
    }
    if (n == 0)
        return 0;
    fan *f = fan_new(p->cp, p->volume, require_epoch, nodes, n);
    if (!f)
        return TSDB_ERR_NOMEM;
    f->epoch_op = true;
    if (f->tmo > 1000)
        f->tmo = 1000; /* bounded probe so a SIGSTOPped member does not stall the settle thread or gate */
    ask a[CHUNK_POS_MAX];
    fan_run(f, 0, 0, false, a, TSDB_ERR_UNAVAILABLE);
    uint32_t up = 0;
    for (unsigned j = 0; j < n; j++) {
        if (a[j].st != 0)
            continue;
        see_fence(p, a[j].fence);
        if (require_epoch > 0) {
            if (a[j].fence >= require_epoch && !a[j].unsure)
                up |= 1u << pidx[j];
        } else if (chunkpeer_mutant == CP_MUT_UNSUREDOWN) {
            if (!a[j].unsure)
                up |= 1u << pidx[j];
        } else {
            up |= 1u << pidx[j];
        }
    }
    *up_mask_out = up;
    return 0;
}

static void p_note_missing(void *ctx, const uint8_t oid[16], unsigned pos)
{
    pctx *p = ctx;
    if (p->cp->note_missing)
        p->cp->note_missing(p->volume, oid, pos);
}

/* ---------------------------------------------------------------- R9 MK_GC position release (D12) */
static int cp_oid_cmp(const void *a, const void *b) { return memcmp(a, b, 16); }

static bool cp_vuuid_zero(const uint8_t u[16])
{
    for (int i = 0; i < 16; i++)
        if (u[i])
            return false;
    return true;
}

/* Paginates CS_OP_LIST on `node` and collects sorted, deduplicated oids held at `(p->volume, pos)`. */
static int list_node_pos_oids(pctx *p, uint32_t node, unsigned pos, bool ok_only, uint8_t (**oids_out)[16],
                              size_t *n_out)
{
    *oids_out = NULL;
    *n_out = 0;
    uint8_t (*v)[16] = NULL;
    size_t nv = 0, cap = 0;
    bool has = false, more = true;
    uint8_t coid[16] = {0};
    unsigned cpos = 0;
    int rc = 0;
    while (more && rc == 0) {
        uint8_t *b = NULL;
        size_t bn = 0;
        uint32_t n = 0;
        rc = list_page(p, node, has, coid, cpos, chunkpeer_test_list_max, &b, &bn, &n, &more);
        if (rc != 0)
            break;
        for (uint32_t j = 0; j < n && rc == 0; j++) {
            chunk_listed c;
            list_entry(b + 5 + (size_t)j * CS_LIST_ENTRY, &c, NULL);
            memcpy(coid, c.oid, 16);
            cpos = c.pos;
            has = true;
            if (c.pos != pos)
                continue;
            bool match = ok_only ? (c.status == CHUNK_ST_OK && memcmp(c.vuuid, p->vuuid, 16) == 0)
                                 : (memcmp(c.vuuid, p->vuuid, 16) == 0 ||
                                    (c.status != CHUNK_ST_OK && cp_vuuid_zero(c.vuuid)));
            if (!match)
                continue;
            if (nv == cap) {
                size_t ncap = cap ? cap * 2 : 32;
                uint8_t (*nvp)[16] = realloc(v, ncap * 16);
                if (!nvp) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                v = nvp;
                cap = ncap;
            }
            memcpy(v[nv++], c.oid, 16);
        }
        free(b);
        if (n == 0)
            break;
    }
    if (rc != 0) {
        free(v);
        return rc;
    }
    if (nv > 1) {
        qsort(v, nv, 16, cp_oid_cmp);
        size_t u = 1;
        for (size_t i = 1; i < nv; i++)
            if (memcmp(v[i], v[u - 1], 16) != 0)
                memcpy(v[u++], v[i], 16);
        nv = u;
    }
    *oids_out = v;
    *n_out = nv;
    return 0;
}

enum { REL_VIEW_RETRY = -1, REL_VIEW_SUPERSEDED = 0, REL_VIEW_OK = 1 };

static unsigned view_active_nstripe(const struct chunkpeer_view *v)
{
    return (v->k > 0 && v->m > 0) ? v->k + v->m : 0;
}

/* Checks whether `v` authorizes deleting `node`'s chunks of `pos` from release version `ver`.
 * Covers three cases:
 *  A. Dropped position (pos >= v->nstripe, stripe_version >= ver): position already removed by META_OP_STRIPE_DROP.
 *  B. R10 retired position (pos >= active, retired_ver > 0 && <= ver, stripe[pos] == node, not filling).
 *  C. R9 former holder (pos < v->nstripe, stripe[pos] != node, pos WHOLE at set_ver >= ver).
 * Only holding an active (non-retired) position (`stripe[pos] == node` outside Case B) supersedes a pending release. */
static int release_view_status(const struct chunkpeer_view *v, unsigned pos, uint32_t node, uint64_t ver)
{
    if (!v->caught_up || v->stripe_version < ver)
        return REL_VIEW_RETRY;
    if (pos >= v->nstripe) {
        for (unsigned p = 0; p < v->nstripe; p++)
            if (v->stripe_filling[p] && v->stripe_prev[p] == node)
                return REL_VIEW_RETRY;
        return REL_VIEW_OK;
    }
    unsigned active = view_active_nstripe(v);
    if (pos >= active && v->stripe_retired_ver[pos] > 0 && v->stripe_retired_ver[pos] <= ver &&
        v->stripe[pos] == node) {
        if (v->stripe_filling[pos])
            return REL_VIEW_RETRY;
        for (unsigned p = 0; p < v->nstripe; p++)
            if (v->stripe_filling[p] && v->stripe_prev[p] == node)
                return REL_VIEW_RETRY;
        return REL_VIEW_OK;
    }
    if (v->stripe[pos] == node)
        return REL_VIEW_SUPERSEDED;
    uint64_t sver = v->stripe_set_ver[pos] ? v->stripe_set_ver[pos] : v->stripe_version;
    if (sver < ver || v->stripe_filling[pos])
        return REL_VIEW_RETRY;
    for (unsigned p = 0; p < v->nstripe; p++)
        if (v->stripe_filling[p] && v->stripe_prev[p] == node)
            return REL_VIEW_RETRY;
    return REL_VIEW_OK;
}

static unsigned p_release_candidates(void *ctx, cold_release *out, unsigned cap)
{
    pctx *p = ctx;
    struct chunkpeer_view v;
    if (!out || cap == 0 || view_of(p, &v) != 0 || !v.caught_up)
        return 0;
    unsigned n = 0;
    for (unsigned i = 0; i < v.nstripe && n < cap; i++) {
        if (v.stripe_filling[i])
            continue;
        uint32_t prev = v.stripe_prev[i];
        if (prev == 0 || prev == v.stripe[i] || !v.stripe_prev_up[i])
            continue;
        uint64_t ver = v.stripe_set_ver[i] ? v.stripe_set_ver[i] : v.stripe_version;
        if (ver == 0)
            continue;
        if (release_view_status(&v, i, prev, ver) != REL_VIEW_OK)
            continue;
        out[n++] = (cold_release){.pos = i, .node = prev, .version = ver, .retired = 0};
    }
    /* R10: retired stripe positions (pos >= active, retired_ver > 0) are released before META_OP_STRIPE_DROP so
     * aborted-settle orphan chunks on dropped positions are never leaked across geometry narrowing or ec->replicas. */
    unsigned active = view_active_nstripe(&v);
    for (unsigned i = active; i < v.nstripe && n < cap; i++) {
        if (v.stripe_filling[i] || v.stripe_retired_ver[i] == 0)
            continue;
        uint32_t node = v.stripe[i];
        if (node == 0)
            continue;
        if (p->cp->node_state && p->cp->node_state(p->cp->view_arg, node) == CP_NODE_DESTROYED)
            continue;
        uint64_t ver = v.stripe_retired_ver[i];
        if (release_view_status(&v, i, node, ver) != REL_VIEW_OK)
            continue;
        out[n++] = (cold_release){.pos = i, .node = node, .version = ver, .retired = 1};
    }
    return n;
}

static int p_release_verify(void *ctx, unsigned pos, uint32_t node, uint64_t ver, const cold_live_obj *objs,
                            size_t nobjs)
{
    pctx *p = ctx;
    struct chunkpeer_view v;
    if (view_of(p, &v) != 0)
        return -1;
    if (release_view_status(&v, pos, node, ver) != REL_VIEW_OK)
        return -1;

    /* R10 retired position release (stripe[pos] == node, pos >= active, retired_ver <= ver): verify no live object
     * still uses pos, then check whether node holds any chunks of (volume, pos). For an offline non-DESTROYED node,
     * return 1 so MK_GC_RELEASE is durably queued in GCMK and executed once the node returns (even after DROP). */
    unsigned active = view_active_nstripe(&v);
    if (pos >= active && v.stripe_retired_ver[pos] > 0 && v.stripe_retired_ver[pos] <= ver &&
        v.stripe[pos] == node) {
        for (size_t i = 0; i < nobjs; i++) {
            if (objs[i].stripe_version < ver || pos < objs[i].npos)
                return -1;
        }
        if (p->cp->node_state) {
            int nst = p->cp->node_state(p->cp->view_arg, node);
            if (nst == CP_NODE_DESTROYED)
                return 0;
            if (nst == CP_NODE_DOWN)
                return 1; /* queue durable MK_GC_RELEASE in GCMK for when node returns */
        }
        uint8_t (*old_oids)[16] = NULL;
        size_t nold = 0;
        if (list_node_pos_oids(p, node, pos, false, &old_oids, &nold) != 0)
            return -1;
        free(old_oids);
        if (view_of(p, &v) != 0 || release_view_status(&v, pos, node, ver) != REL_VIEW_OK)
            return -1;
        return nold > 0 ? 1 : 0;
    }
    if (pos >= v.nstripe)
        return -1; /* dropped between release_candidates and release_verify */

    uint32_t cur_holder = v.stripe[pos];

    /* 1. Check whether `node` actually holds any chunk of `(volume, pos)` to release. */
    uint8_t (*old_oids)[16] = NULL;
    size_t nold = 0;
    if (list_node_pos_oids(p, node, pos, false, &old_oids, &nold) != 0)
        return -1;
    free(old_oids);
    if (nold == 0)
        return 0; /* already clean */

    /* 2. Check the current whole holder's CHUNK_LIST against OBJLIST (D12 / §5.4). */
    uint8_t (*cur_oids)[16] = NULL;
    size_t ncur = 0;
    if (list_node_pos_oids(p, cur_holder, pos, true, &cur_oids, &ncur) != 0)
        return -1;
    bool all_ok = true;
    for (size_t i = 0; i < nobjs; i++) {
        if (pos >= objs[i].npos)
            continue; /* E7: small object has no chunk at pos */
        if (objs[i].stripe_version >= ver && objs[i].positions != 0 && !(objs[i].positions & (1u << pos)))
            continue; /* E10: degraded settle after ver never wrote pos */
        if (!cur_oids || !bsearch(objs[i].oid, cur_oids, ncur, 16, cp_oid_cmp)) {
            char hex[33];
            chunk_oid_hex(objs[i].oid, hex);
            fprintf(stderr,
                    "tsdbd: volume %" PRIu32 " pos %u: refusing release of node %" PRIu32
                    ": current holder %" PRIu32 " CHUNK_LIST missing live object %s\n",
                    p->volume, pos, node, cur_holder, hex);
            all_ok = false;
            break;
        }
    }
    free(cur_oids);
    /* Re-verify the stripe view has not changed during the two LIST RPCs. */
    if (!all_ok || view_of(p, &v) != 0 || release_view_status(&v, pos, node, ver) != REL_VIEW_OK ||
        v.stripe[pos] != cur_holder)
        return -1;
    return 1;
}

static int p_release_pos(void *ctx, unsigned pos, uint32_t node, uint64_t ver, uint64_t epoch, uint64_t mk_pos)
{
    pctx *p = ctx;
    if (mk_pos == 0 || epoch == 0 || node == 0 || ver == 0)
        return TSDB_ERR_INVALID;
    struct chunkpeer_view v;
    int rc = view_any_of(p, &v);
    if (rc)
        return rc;
    if (view_active_nstripe(&v) > 0 && !p_writable(p))
        return TSDB_ERR_UNAVAILABLE;
    int vst = release_view_status(&v, pos, node, ver);
    if (vst == REL_VIEW_SUPERSEDED)
        return 0; /* node holds active pos again: retire stale release without deleting */
    if (vst != REL_VIEW_OK)
        return TSDB_ERR_UNAVAILABLE;
    if (p->cp->node_state) {
        int nst = p->cp->node_state(p->cp->view_arg, node);
        if (nst == CP_NODE_DESTROYED)
            return 0; /* destroyed former holder will never return: retire pending release with RELEASE_DONE */
        if (nst == CP_NODE_DOWN)
            return TSDB_ERR_UNAVAILABLE; /* skip without network timeout while former holder is away */
    }

    uint8_t (*oids)[16] = NULL;
    size_t noids = 0;
    rc = list_node_pos_oids(p, node, pos, false, &oids, &noids);
    if (rc != 0)
        return rc;

    size_t deleted = 0;
    for (size_t i = 0; i < noids; i++) {
        /* Re-check the metadata copy before every delete so a concurrent STRIPE_SET(pos -> node) stops the loop. */
        if (view_any_of(p, &v) != 0) {
            free(oids);
            return TSDB_ERR_UNAVAILABLE;
        }
        vst = release_view_status(&v, pos, node, ver);
        if (vst == REL_VIEW_SUPERSEDED) {
            free(oids);
            return 0;
        }
        if (vst != REL_VIEW_OK) {
            free(oids);
            return TSDB_ERR_UNAVAILABLE;
        }

        struct cs_req r;
        req_init(&r, CS_OP_DEL_REL, p->volume, epoch, p->vuuid, oids[i], pos);
        r.off = ver;
        int32_t arc = 0;
        uint8_t *b = NULL;
        size_t bn = 0;
        int call_rc = p->cp->net.call(p->cp->net.arg, node, &r, timeout_of(p->cp), &arc, &b, &bn);
        free(b);
        int res = call_rc ? call_rc : arc;
        if (res == CHUNK_ERR_FENCED) {
            free(oids);
            return CHUNK_ERR_FENCED;
        }
        if (res == TSDB_ERR_LOCKED) {
            /* Target's own rel_guard refused because it holds/fills pos or stripe version moved past ver. */
            free(oids);
            if (view_any_of(p, &v) == 0 && release_view_status(&v, pos, node, ver) == REL_VIEW_SUPERSEDED)
                return 0;
            return TSDB_ERR_UNAVAILABLE;
        }
        if (res != 0 && res != TSDB_ERR_NOTFOUND) {
            free(oids);
            return res;
        }
        if (res == 0) {
            see_fence(p, epoch);
            deleted++;
        }
    }
    free(oids);
    if (deleted > 0)
        fprintf(stderr,
                "tsdbd: volume %" PRIu32 " pos %u: released %zu chunk(s) on node %" PRIu32 " (version %" PRIu64
                ", mk_pos %" PRIu64 ")\n",
                p->volume, pos, deleted, node, ver, mk_pos);
    return 0;
}

static void p_free(void *ctx) { free(ctx); }

const cold_ops coldops_peer = {
    .name = "peer",
    .put_stream = p_put_stream,
    .obj_open = p_obj_open,
    .obj_read = p_obj_read,
    .obj_geom = p_obj_geom,
    .obj_close = p_obj_close,
    .del = p_del,
    .list_names = p_list_names,
    .owner = p_owner,
    .see_epoch = p_see_epoch,
    .epoch = p_epoch,
    .writable = p_writable,
    .all_up = p_all_up,
    .ctx_free = p_free,
    .stripe_version = p_stripe_version,
    .del_gc = p_del_gc,
    .gc_suspended = p_gc_suspended,
    .nstripe = p_nstripe,
    .put_stream_pos = p_put_stream_pos,
    .obj_open_pos = p_obj_open_pos,
    .stripe_up_mask = p_stripe_up_mask,
    .note_missing = p_note_missing,
    .obj_open_ver = p_obj_open_ver,
    .release_candidates = p_release_candidates,
    .release_verify = p_release_verify,
    .release_pos = p_release_pos,
};

/* ---------------------------------------------------------------- in-process delivery */
typedef struct reply {
    int n;
    int32_t rc;
    uint8_t op;
    uint8_t *body;
    size_t len;
} reply;

static void take_reply(void *arg, const uint8_t *p, size_t n)
{
    reply *r = arg;
    struct cs_resp a;
    if (cs_resp_decode(p, n, &a) != 0 || r->n++ > 0)
        return;
    r->rc = a.rc;
    r->op = a.op;
    if (a.body_len && (r->body = malloc(a.body_len)) != NULL) {
        memcpy(r->body, a.body, a.body_len);
        r->len = a.body_len;
    }
}

int chunkpeer_local_call(struct chunksrv *cs, uint32_t from, const struct cs_req *r, int32_t *rc, uint8_t **body,
                         size_t *body_len)
{
    *body = NULL;
    *body_len = 0;
    if (!cs)
        return TSDB_ERR_UNAVAILABLE;
    uint8_t buf[128];
    size_t n = cs_req_encode(r, buf, sizeof buf);
    reply a = {0};
    if (n == 0 || chunksrv_handle(cs, from, buf, n, take_reply, &a) != 0 || a.n != 1) {
        free(a.body);
        return TSDB_ERR_UNAVAILABLE;
    }
    *rc = a.rc;
    *body = a.body;
    *body_len = a.len;
    return 0;
}

int chunkpeer_local_put(struct chunksrv *cs, uint32_t from, const struct cs_put_meta *m, int fd, uint64_t base,
                        uint64_t *answered)
{
    if (!cs)
        return TSDB_ERR_UNAVAILABLE;
    static _Atomic uint64_t file_ids = 1ull << 62; /* apart from any peerlink's */
    uint8_t meta[CS_PUT_META_MAX];
    size_t meta_len = cs_put_meta_encode(m, meta);
    uint64_t total = cs_put_total(m);
    reply a = {0};
    struct cs_put *put = NULL;
    int rc = chunksrv_put_begin(cs, from, atomic_fetch_add(&file_ids, 1), meta, meta_len, total, take_reply, &a,
                                &put);
    if (rc == 0) {
        size_t cap = 1u << 20;
        uint8_t *buf = malloc(cap);
        int st = buf ? 0 : -1;
        for (uint64_t off = 0; off < total && st == 0 && rc == 0;) {
            size_t want = total - off < cap ? (size_t)(total - off) : cap;
            ssize_t got = pread(fd, buf, want, (off_t)(base + off));
            if (got < 0 && errno == EINTR)
                continue;
            if (got <= 0) {
                st = -1;
                break;
            }
            rc = chunksrv_put_data(put, off, buf, (size_t)got);
            off += (uint64_t)got;
        }
        free(buf);
        chunksrv_put_end(put, st == 0 && rc == 0 ? 0 : -1);
        if (st != 0 && rc == 0)
            rc = TSDB_ERR_IO;
    }
    if (a.n == 1 && rc == 0)
        rc = a.rc;
    else if (rc == 0)
        rc = TSDB_ERR_IO; /* committed without an answer: never taken as a success */
    if (rc == 0) {
        if (a.len != 8) {
            rc = TSDB_ERR_IO;
        } else {
            *answered = get64(a.body);
        }
    }
    free(a.body);
    return rc;
}

/* ---------------------------------------------------------------- R9 fill transport helpers (D11, PL_KIND_CHUNKR) */

int chunkpeer_objlist_page(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume, uint64_t max_version,
                           bool has_cursor, const uint8_t cursor_oid[16], uint32_t max_entries, int timeout_ms,
                           uint8_t vuuid_out[16], struct cs_objlist_item **items_out, uint32_t *n_out, bool *more_out)
{
    *items_out = NULL;
    *n_out = 0;
    *more_out = false;
    if (!cs || node == 0 || max_entries == 0 || max_entries > CS_OBJLIST_MAX)
        return TSDB_ERR_INVALID;
    struct cs_req r;
    req_init(&r, CS_OP_OBJLIST, volume, 0, NULL, has_cursor ? cursor_oid : NULL, 0);
    r.off = max_version;
    r.has_cursor = has_cursor;
    r.len = max_entries;
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int rc = (self && node == self)
                 ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                 : chunksrv_call_kind(cs, node, PL_KIND_CHUNK, &r, timeout_ms, &arc, &body, &bl);
    if (rc == 0 && arc != 0)
        rc = arc;
    if (rc == 0)
        rc = cs_objlist_resp_decode(body, bl, vuuid_out, items_out, n_out, more_out);
    free(body);
    return rc;
}

int chunkpeer_read_rebuild(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume, uint64_t epoch,
                           const uint8_t vuuid[16], const uint8_t oid[16], unsigned pos, uint64_t off, void *buf,
                           size_t len, int timeout_ms)
{
    if (!cs || node == 0 || len == 0 || len > CS_READ_MAX)
        return CHUNK_ST_IOERR;
    struct cs_req r;
    req_init(&r, CS_OP_READ, volume, epoch, vuuid, oid, pos);
    r.off = off;
    r.len = (uint32_t)len;
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int trc = (self && node == self)
                  ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                  : chunksrv_call_kind(cs, node, PL_KIND_CHUNKR, &r, timeout_ms, &arc, &body, &bl);
    int st = st_of(trc, arc);
    if (st == CHUNK_ST_OK) {
        if (bl != len)
            st = CHUNK_ST_DAMAGED;
        else
            memcpy(buf, body, len);
    }
    free(body);
    return st;
}

int chunkpeer_notify_reopen(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume,
                            const uint8_t oid[16], int timeout_ms)
{
    if (!cs || node == 0 || !oid)
        return TSDB_ERR_INVALID;
    struct cs_req r;
    req_init(&r, CS_OP_REOPEN, volume, 0, NULL, oid, 0);
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int rc = (self && node == self)
                 ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                 : chunksrv_call_kind(cs, node, PL_KIND_CHUNK, &r, timeout_ms, &arc, &body, &bl);
    free(body);
    return rc ? rc : arc;
}

int chunkpeer_list_page(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume,
                        bool has_cursor, const uint8_t cursor_oid[16], uint16_t cursor_pos, uint32_t max_entries,
                        int timeout_ms, chunk_listed **items_out, uint32_t *n_out, bool *more_out)
{
    *items_out = NULL;
    *n_out = 0;
    *more_out = false;
    if (!cs || node == 0 || max_entries == 0 || max_entries > CS_LIST_MAX)
        return TSDB_ERR_INVALID;
    struct cs_req r;
    req_init(&r, CS_OP_LIST, volume, 0, NULL, has_cursor ? cursor_oid : NULL, has_cursor ? cursor_pos : 0);
    r.has_cursor = has_cursor;
    r.len = max_entries;
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int rc = (self && node == self)
                 ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                 : chunksrv_call_kind(cs, node, PL_KIND_CHUNK, &r, timeout_ms, &arc, &body, &bl);
    if (rc == 0 && arc != 0)
        rc = arc;
    if (rc == 0) {
        if (bl < 5) {
            rc = TSDB_ERR_CORRUPT;
        } else {
            uint32_t n = get32(body);
            bool more = body[4] != 0;
            if (n > CS_LIST_MAX || bl != 5 + CS_LIST_ENTRY * (size_t)n) {
                rc = TSDB_ERR_CORRUPT;
            } else {
                chunk_listed *out = n ? calloc(n, sizeof *out) : NULL;
                if (n && !out) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    for (uint32_t i = 0; i < n; i++) {
                        const uint8_t *e = body + 5 + CS_LIST_ENTRY * i;
                        memcpy(out[i].oid, e, 16);
                        out[i].pos = get16(e + 16);
                        out[i].size = get64(e + 18);
                        out[i].epoch = get64(e + 26);
                        memcpy(out[i].vuuid, e + 34, 16);
                        out[i].status = e[50];
                        out[i].store = e[51];
                    }
                    *items_out = out;
                    *n_out = n;
                    *more_out = more;
                }
            }
        }
    }
    free(body);
    return rc;
}

int chunkpeer_gcpending(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume, int timeout_ms,
                        uint8_t (**oids_out)[16], uint32_t *n_out, bool *truncated_out)
{
    *oids_out = NULL;
    *n_out = 0;
    if (truncated_out)
        *truncated_out = false;
    if (!cs || node == 0)
        return TSDB_ERR_INVALID;
    struct cs_req r;
    req_init(&r, CS_OP_GCPENDING, volume, 0, NULL, NULL, 0);
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int rc = (self && node == self)
                 ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                 : chunksrv_call_kind(cs, node, PL_KIND_CHUNK, &r, timeout_ms, &arc, &body, &bl);
    if (rc == 0 && arc != 0)
        rc = arc;
    if (rc == 0) {
        if (bl < 5 || body[4] > 1) {
            rc = TSDB_ERR_CORRUPT;
        } else {
            uint32_t n = get32(body);
            bool trunc = body[4] != 0;
            if (n > CS_GCPENDING_MAX || bl != 5 + 16 * (size_t)n) {
                rc = TSDB_ERR_CORRUPT;
            } else {
                if (truncated_out)
                    *truncated_out = trunc;
                if (n > 0) {
                    uint8_t (*out)[16] = malloc(16 * (size_t)n);
                    if (!out) {
                        rc = TSDB_ERR_NOMEM;
                    } else {
                        memcpy(out, body + 5, 16 * (size_t)n);
                        *oids_out = out;
                        *n_out = n;
                    }
                }
            }
        }
    }
    free(body);
    return rc;
}

int chunkpeer_notify_reconcile(struct chunksrv *cs, uint32_t self, uint32_t node, uint32_t volume, uint32_t pos,
                               uint64_t stripe_version, int timeout_ms)
{
    if (!cs || node == 0 || pos >= CHUNK_POS_MAX)
        return TSDB_ERR_INVALID;
    struct cs_req r;
    req_init(&r, CS_OP_RECONCILE, volume, 0, NULL, NULL, pos);
    r.off = stripe_version;
    int32_t arc = 0;
    uint8_t *body = NULL;
    size_t bl = 0;
    int rc = (self && node == self)
                 ? chunkpeer_local_call(cs, self, &r, &arc, &body, &bl)
                 : chunksrv_call_kind(cs, node, PL_KIND_CHUNK, &r, timeout_ms, &arc, &body, &bl);
    free(body);
    return rc ? rc : arc;
}

/* ---------------------------------------------------------------- P0.5 bounded sorted OBJLIST pagination cache */
#define CP_OL_CACHE_SLOTS 16u
#define CP_OL_CACHE_MAX_BYTES (32u << 20) /* 32 MiB total across all cached sorted snapshots */
#define CP_OL_CACHE_TTL_MS 5000           /* 5 s monotonic TTL */

typedef struct cp_ol_ent {
    uint8_t oid[16];
    uint16_t k, m;
    uint32_t cell_bytes;
    uint64_t object_len;
    uint32_t positions;
    uint64_t writer_epoch;
    uint64_t stripe_version;
    uint64_t nsums;
    size_t sums_off; /* offset in snap->sums_pool */
} cp_ol_ent;

typedef struct cp_ol_snap {
    _Atomic uint64_t refs;
    uint32_t volume;
    uint64_t max_version;
    uint64_t epoch;
    uint64_t parts_gen;
    uint8_t vuuid[16];
    int64_t created_ms;
    uint64_t lru_stamp;
    size_t n;
    size_t bytes;
    bool has_min;
    bool complete_tail;
    uint8_t min_oid[16];
    cp_ol_ent *ents;
    uint64_t *sums_pool;
} cp_ol_snap;

static pthread_mutex_t cp_ol_mu = PTHREAD_MUTEX_INITIALIZER;
static cp_ol_snap *cp_ol_slots[CP_OL_CACHE_SLOTS];
static size_t cp_ol_bytes;
static uint64_t cp_ol_lru_seq;
static uint64_t cp_ol_hits, cp_ol_misses;

static void cp_ol_snap_unref(cp_ol_snap *s)
{
    if (s && atomic_fetch_sub_explicit(&s->refs, 1, memory_order_acq_rel) == 1) {
        free(s->ents);
        free(s->sums_pool);
        free(s);
    }
}

static size_t cp_ol_upper_bound(const cp_ol_ent *ents, size_t n, const uint8_t oid[16])
{
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (memcmp(ents[mid].oid, oid, 16) <= 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

static int cp_ol_raw_ptr_cmp(const void *a, const void *b)
{
    const struct cp_objlist_raw *const *ra = a;
    const struct cp_objlist_raw *const *rb = b;
    return memcmp((*ra)->oid, (*rb)->oid, 16);
}

static size_t cp_ol_raw_upper_bound(const struct cp_objlist_raw *const *ptrs, size_t n, const uint8_t oid[16])
{
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (memcmp(ptrs[mid]->oid, oid, 16) <= 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Slices one page out of immutable `snap`. Returns 0 on success, 1 when `require_window` is set and the page ran off
 * the end of a truncated window (!complete_tail), or negative TSDB_ERR_* on error. */
static int cp_ol_slice_page(const cp_ol_snap *snap, bool has_cursor, const uint8_t cursor_oid[16], uint32_t max_entries,
                            size_t max_bytes, bool require_window, struct cs_objlist_item **items_out, uint32_t *n_out,
                            bool *more_out)
{
    size_t start = has_cursor ? cp_ol_upper_bound(snap->ents, snap->n, cursor_oid) : 0;
    size_t take = 0;
    size_t bytes = CS_OBJLIST_HDR;
    bool budget_stopped = false;
    for (size_t i = start; i < snap->n && take < max_entries; i++) {
        size_t need = CS_OBJLIST_ENTRY_HDR + (size_t)(snap->ents[i].nsums * 8);
        if (take > 0 && bytes + need > max_bytes) {
            budget_stopped = true;
            break;
        }
        if (bytes + need > CS_OBJLIST_BYTES_MAX + CS_OBJLIST_HDR) {
            if (take == 0)
                return TSDB_ERR_INVALID;
            budget_stopped = true;
            break;
        }
        bytes += need;
        take++;
    }
    if (require_window && !snap->complete_tail && !budget_stopped && take < max_entries && start + take >= snap->n)
        return 1; /* hit truncated end of cached window: caller must refresh next window */

    struct cs_objlist_item *out = take ? calloc(take, sizeof *out) : NULL;
    if (take && !out)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < take; i++) {
        const cp_ol_ent *e = &snap->ents[start + i];
        memcpy(out[i].oid, e->oid, 16);
        if (chunk_geom_make(&out[i].g, e->k, e->m, e->cell_bytes, e->object_len) != 0) {
            cs_objlist_items_free(out, (uint32_t)(i + 1));
            return TSDB_ERR_CORRUPT;
        }
        out[i].positions = e->positions;
        out[i].writer_epoch = e->writer_epoch;
        out[i].stripe_version = e->stripe_version;
        out[i].nsums = e->nsums;
        if (e->nsums > 0) {
            out[i].sums = malloc((size_t)e->nsums * sizeof(uint64_t));
            if (!out[i].sums) {
                cs_objlist_items_free(out, (uint32_t)(i + 1));
                return TSDB_ERR_NOMEM;
            }
            memcpy(out[i].sums, snap->sums_pool + e->sums_off, (size_t)e->nsums * sizeof(uint64_t));
        }
    }
    *items_out = out;
    *n_out = (uint32_t)take;
    *more_out = (start + take < snap->n) || !snap->complete_tail;
    return 0;
}

static void cp_ol_cache_install(cp_ol_snap *snap)
{
    if (!snap || snap->bytes > CP_OL_CACHE_MAX_BYTES)
        return;
    cp_ol_snap *drop[CP_OL_CACHE_SLOTS + 1];
    size_t ndrop = 0;
    pthread_mutex_lock(&cp_ol_mu);
    /* Replace any existing snapshot for the same (volume, max_version). */
    size_t free_slot = CP_OL_CACHE_SLOTS;
    for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++) {
        cp_ol_snap *s = cp_ol_slots[i];
        if (!s) {
            if (free_slot == CP_OL_CACHE_SLOTS)
                free_slot = i;
            continue;
        }
        if (s->volume == snap->volume && s->max_version == snap->max_version) {
            cp_ol_bytes -= s->bytes;
            drop[ndrop++] = s;
            cp_ol_slots[i] = NULL;
            if (free_slot == CP_OL_CACHE_SLOTS)
                free_slot = i;
        }
    }
    /* Evict LRU entries while over byte cap or without a free slot. */
    while (cp_ol_bytes + snap->bytes > CP_OL_CACHE_MAX_BYTES || free_slot == CP_OL_CACHE_SLOTS) {
        size_t vict = CP_OL_CACHE_SLOTS;
        for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++) {
            if (!cp_ol_slots[i])
                continue;
            if (vict == CP_OL_CACHE_SLOTS || cp_ol_slots[i]->lru_stamp < cp_ol_slots[vict]->lru_stamp)
                vict = i;
        }
        if (vict == CP_OL_CACHE_SLOTS)
            break;
        cp_ol_bytes -= cp_ol_slots[vict]->bytes;
        drop[ndrop++] = cp_ol_slots[vict];
        cp_ol_slots[vict] = NULL;
        if (free_slot == CP_OL_CACHE_SLOTS)
            free_slot = vict;
    }
    if (free_slot < CP_OL_CACHE_SLOTS && cp_ol_bytes + snap->bytes <= CP_OL_CACHE_MAX_BYTES) {
        snap->lru_stamp = ++cp_ol_lru_seq;
        atomic_fetch_add_explicit(&snap->refs, 1, memory_order_relaxed);
        cp_ol_slots[free_slot] = snap;
        cp_ol_bytes += snap->bytes;
    }
    pthread_mutex_unlock(&cp_ol_mu);
    for (size_t i = 0; i < ndrop; i++)
        cp_ol_snap_unref(drop[i]);
}

struct cp_ol_build_ctx {
    uint32_t volume;
    uint64_t max_version;
    uint64_t epoch;
    uint64_t parts_gen;
    uint8_t vuuid[16];
    int64_t now_ms;
    bool has_cursor;
    uint8_t cursor_oid[16];
    uint32_t max_entries;
    size_t max_bytes;
    struct cs_objlist_item **items_out;
    uint32_t *n_out;
    bool *more_out;
    bool built;
};

static int cp_ol_build_cb(void *arg, const struct cp_objlist_raw *recs, size_t nrecs)
{
    struct cp_ol_build_ctx *bc = arg;
    bc->built = true;

    cp_ol_snap *snap = calloc(1, sizeof *snap);
    if (!snap)
        return TSDB_ERR_NOMEM;
    atomic_init(&snap->refs, 1);
    snap->volume = bc->volume;
    snap->max_version = bc->max_version;
    snap->epoch = bc->epoch;
    snap->parts_gen = bc->parts_gen;
    memcpy(snap->vuuid, bc->vuuid, 16);
    snap->created_ms = bc->now_ms;
    snap->bytes = sizeof *snap;
    snap->complete_tail = true;

    if (nrecs == 0) {
        int rc = cp_ol_slice_page(snap, bc->has_cursor, bc->cursor_oid, bc->max_entries, bc->max_bytes, false,
                                  bc->items_out, bc->n_out, bc->more_out);
        if (rc == 0)
            cp_ol_cache_install(snap);
        cp_ol_snap_unref(snap);
        return rc;
    }

    const struct cp_objlist_raw **ptrs = malloc(nrecs * sizeof *ptrs);
    if (!ptrs) {
        cp_ol_snap_unref(snap);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < nrecs; i++)
        ptrs[i] = &recs[i];
    if (nrecs > 1)
        qsort(ptrs, nrecs, sizeof *ptrs, cp_ol_raw_ptr_cmp);

    /* Deduplicate identical oids in a single O(M) linear pass. */
    size_t nu = 1;
    for (size_t i = 1; i < nrecs; i++)
        if (memcmp(ptrs[i]->oid, ptrs[nu - 1]->oid, 16) != 0)
            ptrs[nu++] = ptrs[i];

    /* Check whether the entire deduplicated list fits inside CP_OL_CACHE_MAX_BYTES; if not, pack a bounded sorted
     * window starting immediately after cursor_oid (at least CP_OL_CACHE_MAX_BYTES = 32 MiB >= 8 full pages). */
    uint64_t all_sums = 0;
    bool overflow = false;
    for (size_t i = 0; i < nu; i++) {
        if (ptrs[i]->nsums > (UINT64_MAX - all_sums) / sizeof(uint64_t)) {
            overflow = true;
            break;
        }
        all_sums += ptrs[i]->nsums;
    }
    size_t all_bytes = (!overflow && nu <= (SIZE_MAX - sizeof *snap) / sizeof(cp_ol_ent) &&
                        all_sums <= (SIZE_MAX - sizeof *snap - nu * sizeof(cp_ol_ent)) / sizeof(uint64_t))
                           ? sizeof *snap + nu * sizeof(cp_ol_ent) + (size_t)all_sums * sizeof(uint64_t)
                           : SIZE_MAX;

    size_t win_lo = 0, win_hi = nu;
    size_t win_sums = (size_t)all_sums;
    bool cacheable = true;
    if (all_bytes > CP_OL_CACHE_MAX_BYTES) {
        win_lo = bc->has_cursor ? cp_ol_raw_upper_bound(ptrs, nu, bc->cursor_oid) : 0;
        win_hi = win_lo;
        win_sums = 0;
        size_t wbytes = sizeof *snap;
        while (win_hi < nu) {
            uint64_t ns = ptrs[win_hi]->nsums;
            if (ns > (SIZE_MAX - sizeof(cp_ol_ent)) / sizeof(uint64_t))
                break;
            size_t add = sizeof(cp_ol_ent) + (size_t)ns * sizeof(uint64_t);
            if (win_hi > win_lo && wbytes + add > CP_OL_CACHE_MAX_BYTES)
                break;
            wbytes += add;
            win_sums += (size_t)ns;
            win_hi++;
            if (wbytes > CP_OL_CACHE_MAX_BYTES) {
                cacheable = false; /* single entry alone exceeds cache cap: serve uncached */
                break;
            }
        }
        snap->has_min = bc->has_cursor;
        if (bc->has_cursor)
            memcpy(snap->min_oid, bc->cursor_oid, 16);
        snap->complete_tail = (win_hi == nu);
    }

    size_t wn = win_hi - win_lo;
    if (wn > 0) {
        snap->ents = malloc(wn * sizeof *snap->ents);
        if (!snap->ents) {
            free(ptrs);
            cp_ol_snap_unref(snap);
            return TSDB_ERR_NOMEM;
        }
    }
    if (win_sums > 0) {
        snap->sums_pool = malloc(win_sums * sizeof *snap->sums_pool);
        if (!snap->sums_pool) {
            free(ptrs);
            cp_ol_snap_unref(snap);
            return TSDB_ERR_NOMEM;
        }
    }
    size_t soff = 0;
    for (size_t i = 0; i < wn; i++) {
        const struct cp_objlist_raw *r = ptrs[win_lo + i];
        cp_ol_ent *e = &snap->ents[i];
        memcpy(e->oid, r->oid, 16);
        e->k = r->k;
        e->m = r->m;
        e->cell_bytes = r->cell_bytes;
        e->object_len = r->object_len;
        e->positions = r->positions;
        e->writer_epoch = r->writer_epoch;
        e->stripe_version = r->stripe_version;
        e->nsums = r->nsums;
        e->sums_off = soff;
        if (r->nsums > 0 && r->sums) {
            memcpy(snap->sums_pool + soff, r->sums, (size_t)r->nsums * sizeof(uint64_t));
            soff += (size_t)r->nsums;
        } else {
            e->nsums = 0;
        }
    }
    snap->n = wn;
    snap->bytes = sizeof *snap + wn * sizeof(cp_ol_ent) + soff * sizeof(uint64_t);
    free(ptrs);

    int rc = cp_ol_slice_page(snap, bc->has_cursor, bc->cursor_oid, bc->max_entries, bc->max_bytes, false,
                              bc->items_out, bc->n_out, bc->more_out);
    if (rc == 0 && cacheable)
        cp_ol_cache_install(snap);
    cp_ol_snap_unref(snap);
    return rc;
}

int chunkpeer_objlist_serve(uint32_t volume, uint64_t max_version, uint64_t epoch, const uint8_t vuuid[16],
                            uint64_t parts_gen, bool has_cursor, const uint8_t cursor_oid[16], uint32_t max_entries,
                            size_t max_bytes, cp_objlist_collect_fn collect, void *collect_ctx,
                            struct cs_objlist_item **items_out, uint32_t *n_out, bool *more_out)
{
    *items_out = NULL;
    *n_out = 0;
    *more_out = false;
    if (max_entries == 0 || max_entries > CS_OBJLIST_MAX || !vuuid || !collect)
        return TSDB_ERR_INVALID;

    int64_t now = cp_now_ms();
    /* Paginated continuations (has_cursor == true) serve from a valid cached sorted snapshot in O(log M + K).
     * Fresh traversals (!has_cursor) always collect a fresh snapshot (1 scan per full pass) so newly settled or
     * unsettled objects (including in-place ecswap replacements that do not bump parts_gen) are never missed. */
    if (has_cursor) {
        cp_ol_snap *hit = NULL;
        cp_ol_snap *expired = NULL;
        pthread_mutex_lock(&cp_ol_mu);
        for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++) {
            cp_ol_snap *s = cp_ol_slots[i];
            if (!s || s->volume != volume || s->max_version != max_version)
                continue;
            bool valid = s->epoch == epoch && s->parts_gen == parts_gen && memcmp(s->vuuid, vuuid, 16) == 0 &&
                         now >= s->created_ms && (now - s->created_ms) <= CP_OL_CACHE_TTL_MS;
            if (!valid) {
                cp_ol_bytes -= s->bytes;
                expired = s;
                cp_ol_slots[i] = NULL;
                break;
            }
            if (!s->has_min || memcmp(cursor_oid, s->min_oid, 16) >= 0) {
                s->lru_stamp = ++cp_ol_lru_seq;
                atomic_fetch_add_explicit(&s->refs, 1, memory_order_relaxed);
                hit = s;
            }
            break;
        }
        pthread_mutex_unlock(&cp_ol_mu);
        cp_ol_snap_unref(expired);

        if (hit) {
            int sret = cp_ol_slice_page(hit, true, cursor_oid, max_entries, max_bytes, true, items_out, n_out,
                                        more_out);
            cp_ol_snap_unref(hit);
            if (sret <= 0) {
                if (sret == 0) {
                    pthread_mutex_lock(&cp_ol_mu);
                    cp_ol_hits++;
                    pthread_mutex_unlock(&cp_ol_mu);
                }
                return sret;
            }
            /* sret == 1: cursor reached end of a truncated window; fall through to collect next window. */
        }
    }

    pthread_mutex_lock(&cp_ol_mu);
    cp_ol_misses++;
    pthread_mutex_unlock(&cp_ol_mu);

    struct cp_ol_build_ctx bc;
    memset(&bc, 0, sizeof bc);
    bc.volume = volume;
    bc.max_version = max_version;
    bc.epoch = epoch;
    bc.parts_gen = parts_gen;
    memcpy(bc.vuuid, vuuid, 16);
    bc.now_ms = now;
    bc.has_cursor = has_cursor;
    if (has_cursor && cursor_oid)
        memcpy(bc.cursor_oid, cursor_oid, 16);
    bc.max_entries = max_entries;
    bc.max_bytes = max_bytes;
    bc.items_out = items_out;
    bc.n_out = n_out;
    bc.more_out = more_out;

    int rc = collect(collect_ctx, max_version, cp_ol_build_cb, &bc);
    if (rc != 0) {
        cs_objlist_items_free(*items_out, *n_out);
        *items_out = NULL;
        *n_out = 0;
        *more_out = false;
    }
    return rc;
}

void chunkpeer_objlist_cache_clear(void)
{
    cp_ol_snap *drop[CP_OL_CACHE_SLOTS];
    size_t ndrop = 0;
    pthread_mutex_lock(&cp_ol_mu);
    for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++) {
        if (cp_ol_slots[i]) {
            drop[ndrop++] = cp_ol_slots[i];
            cp_ol_slots[i] = NULL;
        }
    }
    cp_ol_bytes = 0;
    cp_ol_hits = 0;
    cp_ol_misses = 0;
    pthread_mutex_unlock(&cp_ol_mu);
    for (size_t i = 0; i < ndrop; i++)
        cp_ol_snap_unref(drop[i]);
}

void chunkpeer_objlist_cache_invalidate_vol(uint32_t volume)
{
    cp_ol_snap *drop[CP_OL_CACHE_SLOTS];
    size_t ndrop = 0;
    pthread_mutex_lock(&cp_ol_mu);
    for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++) {
        if (cp_ol_slots[i] && cp_ol_slots[i]->volume == volume) {
            cp_ol_bytes -= cp_ol_slots[i]->bytes;
            drop[ndrop++] = cp_ol_slots[i];
            cp_ol_slots[i] = NULL;
        }
    }
    pthread_mutex_unlock(&cp_ol_mu);
    for (size_t i = 0; i < ndrop; i++)
        cp_ol_snap_unref(drop[i]);
}

void chunkpeer_objlist_cache_stats(uint64_t *hits_out, uint64_t *misses_out, size_t *bytes_out, size_t *entries_out)
{
    pthread_mutex_lock(&cp_ol_mu);
    if (hits_out)
        *hits_out = cp_ol_hits;
    if (misses_out)
        *misses_out = cp_ol_misses;
    if (bytes_out)
        *bytes_out = cp_ol_bytes;
    if (entries_out) {
        size_t n = 0;
        for (size_t i = 0; i < CP_OL_CACHE_SLOTS; i++)
            if (cp_ol_slots[i])
                n++;
        *entries_out = n;
    }
    pthread_mutex_unlock(&cp_ol_mu);
}
