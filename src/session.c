/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Per-volume bounded HA session-seq deduplication table (docs/design-v012.md §3).
 *
 * Tracks up to TSDB_SESSION_TAB_MAX (4096) client sessions per volume in an LRU
 * hash table: each entry stores (session[16], high_seq, mask) where bit k (0..63)
 * of mask is set iff (high_seq - k) has been committed on this volume.
 *
 * Concurrency:
 *  - Per-session in-flight serialization (exact 16-byte session match on an
 *    intrusive list under leaf `mu`, with `inflight_cv` and `db->wait_fn`
 *    reporting) serializes concurrent writes/retries for the same session on a
 *    volume without cross-session stripe collisions or worker starvation.
 *  - An internal leaf mutex `mu` guards the hash table, LRU list, and in-flight
 *    list; it is never held across disk I/O or other locks.
 *
 * Persistence (`SESSIONS` file, little-endian):
 *   [8 B magic "TSDBSES1"][u32 version=1][u32 count]
 *   [count x { u8 session[16], u64 high_seq, u64 mask }] (LRU order: oldest first, MRU last)
 *   [u64 xxh64 over all preceding bytes, seed 0]
 * Written atomically via temp file + fdatasync + renameat + dir fsync.
 */
#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define SESS_MAGIC "TSDBSES1"
#define SESS_VERSION 1u
#define SESS_REC_BYTES 32u /* 16 + 8 + 8 */
#define SESS_HDR_BYTES 16u /* 8 magic + 4 version + 4 count */

__thread const tsdb_write_idemp *cur_write_idemp;

void tsdb_set_write_idemp(const tsdb_write_idemp *idemp) { cur_write_idemp = idemp; }

typedef struct sess_node {
    uint8_t session[16];
    uint64_t high_seq;
    uint64_t mask;
    uint32_t hnext; /* hash bucket chain index (UINT32_MAX = none) */
    uint32_t prev;  /* LRU doubly linked list (UINT32_MAX = none) */
    uint32_t next;
} sess_node;

struct sess_tab {
    pthread_mutex_t save_mu; /* serializes SESSIONS file save (save_mu -> mu) */
    pthread_mutex_t mu;
    pthread_cond_t inflight_cv;
    struct sess_guard *inflight_head;
    sess_node *nodes;
    uint32_t *buckets;
    size_t cap;
    size_t nbuckets;
    size_t count;
    uint32_t head; /* MRU */
    uint32_t tail; /* LRU */
    uint32_t free_head;
    bool dirty;
    /* In-flight unsynced/uncommitted WAL fno pins: WAL segments covering >= min(pins) cannot be unlinked. */
    pthread_cond_t pin_cv;
    uint64_t *pins;
    size_t npins;
    size_t cappins;
    size_t reserved_pins;
    size_t pin_waiters;
};

static inline uint64_t sess_hash(const uint8_t s[16]) { return xxh64(s, 16, 0x9e3779b97f4a7c15ull); }

static void lru_unlink(struct sess_tab *st, uint32_t idx)
{
    sess_node *nd = &st->nodes[idx];
    if (nd->prev != UINT32_MAX)
        st->nodes[nd->prev].next = nd->next;
    else
        st->head = nd->next;
    if (nd->next != UINT32_MAX)
        st->nodes[nd->next].prev = nd->prev;
    else
        st->tail = nd->prev;
    nd->prev = nd->next = UINT32_MAX;
}

static void lru_push_head(struct sess_tab *st, uint32_t idx)
{
    sess_node *nd = &st->nodes[idx];
    nd->prev = UINT32_MAX;
    nd->next = st->head;
    if (st->head != UINT32_MAX)
        st->nodes[st->head].prev = idx;
    else
        st->tail = idx;
    st->head = idx;
}

static uint32_t hash_find(const struct sess_tab *st, const uint8_t session[16], size_t *bucket_out)
{
    size_t b = (size_t)sess_hash(session) & (st->nbuckets - 1);
    if (bucket_out)
        *bucket_out = b;
    for (uint32_t idx = st->buckets[b]; idx != UINT32_MAX; idx = st->nodes[idx].hnext) {
        if (memcmp(st->nodes[idx].session, session, 16) == 0)
            return idx;
    }
    return UINT32_MAX;
}

static void hash_unlink(struct sess_tab *st, uint32_t idx)
{
    size_t b = (size_t)sess_hash(st->nodes[idx].session) & (st->nbuckets - 1);
    uint32_t *pp = &st->buckets[b];
    while (*pp != UINT32_MAX) {
        if (*pp == idx) {
            *pp = st->nodes[idx].hnext;
            st->nodes[idx].hnext = UINT32_MAX;
            return;
        }
        pp = &st->nodes[*pp].hnext;
    }
}

struct sess_tab *sess_tab_new(size_t cap)
{
    if (cap == 0)
        cap = TSDB_SESSION_TAB_MAX;
    size_t nb = 16;
    while (nb < cap * 2)
        nb <<= 1;
    struct sess_tab *st = calloc(1, sizeof *st);
    if (!st)
        return NULL;
    st->nodes = calloc(cap, sizeof *st->nodes);
    st->buckets = malloc(nb * sizeof *st->buckets);
    if (!st->nodes || !st->buckets) {
        free(st->nodes);
        free(st->buckets);
        free(st);
        return NULL;
    }
    pthread_mutex_init(&st->save_mu, NULL);
    pthread_mutex_init(&st->mu, NULL);
    pthread_cond_init(&st->inflight_cv, NULL);
    pthread_cond_init(&st->pin_cv, NULL);
    for (size_t i = 0; i < nb; i++)
        st->buckets[i] = UINT32_MAX;
    for (size_t i = 0; i < cap; i++) {
        st->nodes[i].hnext = UINT32_MAX;
        st->nodes[i].prev = UINT32_MAX;
        st->nodes[i].next = (i + 1 < cap) ? (uint32_t)(i + 1) : UINT32_MAX;
    }
    st->cap = cap;
    st->nbuckets = nb;
    st->count = 0;
    st->head = st->tail = UINT32_MAX;
    st->free_head = 0;
    st->dirty = false;
    return st;
}

void sess_tab_free(struct sess_tab *st)
{
    if (!st)
        return;
    pthread_cond_destroy(&st->pin_cv);
    pthread_cond_destroy(&st->inflight_cv);
    pthread_mutex_destroy(&st->mu);
    pthread_mutex_destroy(&st->save_mu);
    free(st->pins);
    free(st->nodes);
    free(st->buckets);
    free(st);
}

void sess_tab_lock_session(eng *db, const uint8_t session[16], struct sess_guard *g)
{
    memset(g, 0, sizeof *g);
    struct sess_tab *st = db ? db->sess : NULL;
    if (!st)
        return;
    memcpy(g->session, session, 16);
    bool announced = false, hook_read = false;
    void (*fn)(void *, int) = NULL;
    void *ctx = NULL;
    pthread_mutex_lock(&st->mu);
    for (;;) {
        struct sess_guard *cur = NULL;
        for (struct sess_guard *p = st->inflight_head; p; p = p->next) {
            if (memcmp(p->session, session, 16) == 0) {
                cur = p;
                break;
            }
        }
        if (!cur)
            break;
        if (!hook_read) {
            hook_read = true;
            pthread_mutex_unlock(&st->mu);
            pthread_mutex_lock(&db->buf_lock);
            fn = db->wait_fn;
            ctx = db->wait_ctx;
            pthread_mutex_unlock(&db->buf_lock);
            pthread_mutex_lock(&st->mu);
            continue;
        }
        if (fn && (!announced || !cur->held)) {
            int d = !announced + !cur->held;
            if (!cur->held) {
                cur->held = true;
                cur->hold_fn = fn;
                cur->hold_ctx = ctx;
            }
            announced = true;
            pthread_mutex_unlock(&st->mu);
            for (int k = 0; k < d; k++)
                fn(ctx, 1);
            pthread_mutex_lock(&st->mu);
            continue;
        }
        cur->waiters++;
        pthread_cond_wait(&st->inflight_cv, &st->mu);
    }
    g->next = st->inflight_head;
    if (st->inflight_head)
        st->inflight_head->prev = g;
    st->inflight_head = g;
    g->active = true;
    pthread_mutex_unlock(&st->mu);
    if (announced)
        fn(ctx, -1);
}

void sess_tab_unlock_session(struct sess_tab *st, struct sess_guard *g)
{
    if (!st || !g->active)
        return;
    pthread_mutex_lock(&st->mu);
    if (g->prev)
        g->prev->next = g->next;
    else
        st->inflight_head = g->next;
    if (g->next)
        g->next->prev = g->prev;
    bool wake = g->waiters > 0;
    void (*hfn)(void *, int) = g->held ? g->hold_fn : NULL;
    void *hctx = g->hold_ctx;
    g->prev = g->next = NULL;
    g->active = false;
    g->held = false;
    if (wake)
        pthread_cond_broadcast(&st->inflight_cv);
    pthread_mutex_unlock(&st->mu);
    if (hfn)
        hfn(hctx, -1);
}

bool sess_tab_seen(struct sess_tab *st, const uint8_t session[16], uint64_t seq)
{
    if (!st || seq == 0)
        return false;
    pthread_mutex_lock(&st->mu);
    uint32_t idx = hash_find(st, session, NULL);
    bool seen = false;
    if (idx != UINT32_MAX) {
        const sess_node *nd = &st->nodes[idx];
        if (seq <= nd->high_seq) {
            uint64_t diff = nd->high_seq - seq;
            seen = diff >= 64 || ((nd->mask >> diff) & 1ull) != 0;
        }
    }
    pthread_mutex_unlock(&st->mu);
    return seen;
}

static void record_locked(struct sess_tab *st, const uint8_t session[16], uint64_t seq, uint64_t extra_mask)
{
    if (seq == 0)
        return;
    size_t b = 0;
    uint32_t idx = hash_find(st, session, &b);
    if (idx != UINT32_MAX) {
        sess_node *nd = &st->nodes[idx];
        if (seq > nd->high_seq) {
            uint64_t shift = seq - nd->high_seq;
            uint64_t shifted = shift >= 64 ? 0 : (nd->mask << shift);
            nd->mask = shifted | extra_mask | 1ull;
            nd->high_seq = seq;
            st->dirty = true;
        } else {
            uint64_t diff = nd->high_seq - seq;
            if (diff < 64) {
                uint64_t add = extra_mask ? (extra_mask << diff) : (1ull << diff);
                if ((nd->mask & add) != add) {
                    nd->mask |= add;
                    st->dirty = true;
                }
            }
        }
        if (idx != st->head) {
            lru_unlink(st, idx);
            lru_push_head(st, idx);
        }
        return;
    }
    if (st->free_head != UINT32_MAX) {
        idx = st->free_head;
        st->free_head = st->nodes[idx].next;
        st->count++;
    } else {
        /* Evict LRU entry */
        idx = st->tail;
        lru_unlink(st, idx);
        hash_unlink(st, idx);
    }
    sess_node *nd = &st->nodes[idx];
    memcpy(nd->session, session, 16);
    nd->high_seq = seq;
    nd->mask = extra_mask | 1ull;
    nd->hnext = st->buckets[b];
    st->buckets[b] = idx;
    lru_push_head(st, idx);
    st->dirty = true;
}

void sess_tab_record(struct sess_tab *st, const uint8_t session[16], uint64_t seq)
{
    if (!st || seq == 0)
        return;
    pthread_mutex_lock(&st->mu);
    record_locked(st, session, seq, 0);
    pthread_mutex_unlock(&st->mu);
}

int sess_tab_pin_reserve(struct sess_tab *st)
{
    if (!st)
        return 0;
    pthread_mutex_lock(&st->mu);
    size_t need = st->npins + st->reserved_pins + 1;
    if (need > st->cappins) {
        size_t nc = st->cappins ? st->cappins * 2 : 16;
        while (nc < need)
            nc *= 2;
        uint64_t *p = realloc(st->pins, nc * sizeof *p);
        if (!p) {
            pthread_mutex_unlock(&st->mu);
            return TSDB_ERR_NOMEM;
        }
        st->pins = p;
        st->cappins = nc;
    }
    st->reserved_pins++;
    pthread_mutex_unlock(&st->mu);
    return 0;
}

void sess_tab_pin_cancel(struct sess_tab *st)
{
    if (!st)
        return;
    pthread_mutex_lock(&st->mu);
    if (st->reserved_pins > 0)
        st->reserved_pins--;
    pthread_mutex_unlock(&st->mu);
}

void sess_tab_pin(struct sess_tab *st, uint64_t fno)
{
    if (!st || !fno)
        return;
    pthread_mutex_lock(&st->mu);
    if (st->reserved_pins > 0)
        st->reserved_pins--;
    if (st->npins < st->cappins) {
        st->pins[st->npins++] = fno;
    } else {
        size_t nc = st->cappins ? st->cappins * 2 : 16;
        uint64_t *p = realloc(st->pins, nc * sizeof *p);
        if (p) {
            st->pins = p;
            st->cappins = nc;
            st->pins[st->npins++] = fno;
        }
    }
    pthread_mutex_unlock(&st->mu);
}

static void unpin_locked(struct sess_tab *st, uint64_t fno)
{
    for (size_t i = 0; i < st->npins; i++) {
        if (st->pins[i] == fno) {
            st->pins[i] = st->pins[--st->npins];
            if (st->pin_waiters > 0)
                pthread_cond_broadcast(&st->pin_cv);
            return;
        }
    }
}

void sess_tab_unpin(struct sess_tab *st, uint64_t fno)
{
    if (!st || !fno)
        return;
    pthread_mutex_lock(&st->mu);
    unpin_locked(st, fno);
    pthread_mutex_unlock(&st->mu);
}

void sess_tab_commit_pin(struct sess_tab *st, uint64_t fno, const uint8_t session[16], uint64_t seq)
{
    if (!st)
        return;
    pthread_mutex_lock(&st->mu);
    if (seq)
        record_locked(st, session, seq, 0);
    if (fno)
        unpin_locked(st, fno);
    pthread_mutex_unlock(&st->mu);
}

uint64_t sess_tab_min_pin(struct sess_tab *st)
{
    if (!st)
        return 0;
    pthread_mutex_lock(&st->mu);
    uint64_t mn = 0;
    for (size_t i = 0; i < st->npins; i++)
        if (mn == 0 || st->pins[i] < mn)
            mn = st->pins[i];
    pthread_mutex_unlock(&st->mu);
    return mn;
}

void sess_tab_wait_pins_below(struct sess_tab *st, uint64_t fno_end)
{
    if (!st || !fno_end)
        return;
    pthread_mutex_lock(&st->mu);
    st->pin_waiters++;
    for (;;) {
        uint64_t mn = 0;
        for (size_t i = 0; i < st->npins; i++)
            if (mn == 0 || st->pins[i] < mn)
                mn = st->pins[i];
        if (mn == 0 || mn >= fno_end)
            break;
        pthread_cond_wait(&st->pin_cv, &st->mu);
    }
    st->pin_waiters--;
    pthread_mutex_unlock(&st->mu);
}

int sess_tab_merge(struct sess_tab *dst, struct sess_tab *src)
{
    if (!dst || !src || dst == src)
        return 0;
    pthread_mutex_lock(&src->mu);
    size_t cnt = src->count;
    struct {
        uint8_t session[16];
        uint64_t high_seq;
        uint64_t mask;
    } *snap = cnt ? malloc(cnt * sizeof *snap) : NULL;
    size_t n = 0;
    if (snap) {
        for (uint32_t idx = src->tail; idx != UINT32_MAX && n < cnt; idx = src->nodes[idx].prev) {
            memcpy(snap[n].session, src->nodes[idx].session, 16);
            snap[n].high_seq = src->nodes[idx].high_seq;
            snap[n].mask = src->nodes[idx].mask;
            n++;
        }
    }
    pthread_mutex_unlock(&src->mu);
    if (!snap)
        return cnt ? TSDB_ERR_NOMEM : 0;
    pthread_mutex_lock(&dst->mu);
    for (size_t i = 0; i < n; i++)
        record_locked(dst, snap[i].session, snap[i].high_seq, snap[i].mask);
    pthread_mutex_unlock(&dst->mu);
    free(snap);
    return 0;
}

static int read_exact(int fd, uint8_t *buf, size_t len)
{
    size_t got = 0;
    while (got < len) {
        ssize_t r = read(fd, buf + got, len - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return r == 0 ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
        got += (size_t)r;
    }
    return 0;
}

static int write_exact(int fd, const uint8_t *buf, size_t len)
{
    size_t put = 0;
    while (put < len) {
        ssize_t w = write(fd, buf + put, len - put);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return TSDB_ERR_IO;
        put += (size_t)w;
    }
    return 0;
}

int sess_tab_load(struct sess_tab *st, int dirfd)
{
    if (!st || dirfd < 0)
        return 0;
    int rc = sess_tab_load_from(st, dirfd, SESS_FILE);
    return rc == TSDB_ERR_NOTFOUND ? 0 : rc;
}

int sess_tab_load_from(struct sess_tab *st, int dirfd, const char *name)
{
    int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    struct stat sb;
    if (fstat(fd, &sb) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    size_t sz = (size_t)sb.st_size;
    if (sz < SESS_HDR_BYTES + 8) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    uint8_t *buf = malloc(sz);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    int rc = read_exact(fd, buf, sz);
    close(fd);
    if (rc != 0) {
        free(buf);
        return rc;
    }
    if (memcmp(buf, SESS_MAGIC, 8) != 0) {
        free(buf);
        return TSDB_ERR_CORRUPT;
    }
    uint32_t ver = load32(buf + 8);
    uint32_t cnt = load32(buf + 12);
    if (ver != SESS_VERSION || cnt > TSDB_SESSION_TAB_MAX ||
        sz != SESS_HDR_BYTES + (size_t)cnt * SESS_REC_BYTES + 8) {
        free(buf);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t got_hash, expect_hash = xxh64(buf, sz - 8, 0);
    memcpy(&got_hash, buf + sz - 8, 8);
    if (got_hash != expect_hash) {
        free(buf);
        return TSDB_ERR_CORRUPT;
    }
    pthread_mutex_lock(&st->mu);
    const uint8_t *p = buf + SESS_HDR_BYTES;
    for (uint32_t i = 0; i < cnt; i++, p += SESS_REC_BYTES) {
        uint64_t high_seq, mask;
        memcpy(&high_seq, p + 16, 8);
        memcpy(&mask, p + 24, 8);
        if (high_seq == 0) {
            pthread_mutex_unlock(&st->mu);
            free(buf);
            return TSDB_ERR_CORRUPT;
        }
        record_locked(st, p, high_seq, mask);
    }
    st->dirty = false;
    pthread_mutex_unlock(&st->mu);
    free(buf);
    return 0;
}

static int save_file(struct sess_tab *st, struct eng *db, int dirfd, const char *name, bool fsync, bool force)
{
    if (!st || dirfd < 0)
        return 0;
    pthread_mutex_lock(&st->save_mu);
    pthread_mutex_lock(&st->mu);
    if (!force && !st->dirty) {
        pthread_mutex_unlock(&st->mu);
        pthread_mutex_unlock(&st->save_mu);
        return 0;
    }
    size_t cnt = st->count;
    size_t sz = SESS_HDR_BYTES + cnt * SESS_REC_BYTES + 8;
    uint8_t *buf = malloc(sz);
    if (!buf) {
        pthread_mutex_unlock(&st->mu);
        pthread_mutex_unlock(&st->save_mu);
        return TSDB_ERR_NOMEM;
    }
    memcpy(buf, SESS_MAGIC, 8);
    store32(buf + 8, SESS_VERSION);
    store32(buf + 12, (uint32_t)cnt);
    /* Write oldest (tail) to newest (head) so reload restores exact LRU order. */
    uint8_t *p = buf + SESS_HDR_BYTES;
    for (uint32_t idx = st->tail; idx != UINT32_MAX; idx = st->nodes[idx].prev) {
        const sess_node *nd = &st->nodes[idx];
        memcpy(p, nd->session, 16);
        memcpy(p + 16, &nd->high_seq, 8);
        memcpy(p + 24, &nd->mask, 8);
        p += SESS_REC_BYTES;
    }
    if (!force)
        st->dirty = false;
    pthread_mutex_unlock(&st->mu);

    uint64_t h = xxh64(buf, sz - 8, 0);
    memcpy(buf + sz - 8, &h, 8);

    char tmp[96];
    static _Atomic uint32_t seq;
    uint32_t n = atomic_fetch_add(&seq, 1) + 1;
    snprintf(tmp, sizeof tmp, "%s.tmp.%ld.%u", name, (long)getpid(), n);
    int fd = openat(dirfd, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        free(buf);
        if (!force) {
            pthread_mutex_lock(&st->mu);
            st->dirty = true;
            pthread_mutex_unlock(&st->mu);
        }
        pthread_mutex_unlock(&st->save_mu);
        return TSDB_ERR_IO;
    }
    int rc = write_exact(fd, buf, sz);
    free(buf);
    if (rc == 0 && fsync && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        unlinkat(dirfd, tmp, 0);
        if (!force) {
            pthread_mutex_lock(&st->mu);
            st->dirty = true;
            pthread_mutex_unlock(&st->mu);
        }
        pthread_mutex_unlock(&st->save_mu);
        return rc;
    }
    if (renameat(dirfd, tmp, dirfd, name) != 0) {
        unlinkat(dirfd, tmp, 0);
        if (!force) {
            pthread_mutex_lock(&st->mu);
            st->dirty = true;
            pthread_mutex_unlock(&st->mu);
        }
        pthread_mutex_unlock(&st->save_mu);
        return TSDB_ERR_IO;
    }
    if (fsync) {
        int drc = db ? eng_sync_dir(db, "fsync of the directory after saving SESSIONS")
                     : (tsdb_fsync(dirfd) == 0 ? 0 : TSDB_ERR_IO);
        if (drc != 0) {
            if (!force) {
                pthread_mutex_lock(&st->mu);
                st->dirty = true;
                pthread_mutex_unlock(&st->mu);
            }
            pthread_mutex_unlock(&st->save_mu);
            return TSDB_ERR_IO;
        }
    }
    pthread_mutex_unlock(&st->save_mu);
    return 0;
}

int sess_tab_save(struct sess_tab *st, int dirfd, bool fsync)
{
    return save_file(st, NULL, dirfd, SESS_FILE, fsync, false);
}

int sess_tab_save_eng(struct eng *db, bool fsync)
{
    if (!db || !db->sess || db->dirfd < 0)
        return 0;
    return save_file(db->sess, db, db->dirfd, SESS_FILE, fsync, false);
}

int sess_tab_save_to(struct sess_tab *st, int dirfd, const char *name, bool fsync)
{
    return save_file(st, NULL, dirfd, name, fsync, true);
}

bool sess_tmp_name(const char *name)
{
    const char *pref = strncmp(name, SESS_RELOG, strlen(SESS_RELOG)) == 0 ? SESS_RELOG ".tmp." : SESS_FILE ".tmp.";
    size_t plen = strlen(pref);
    if (strncmp(name, pref, plen) != 0)
        return false;
    const char *p = name + plen;
    const char *d1 = p;
    while (*p >= '0' && *p <= '9')
        p++;
    if (p == d1 || *p != '.')
        return false;
    p++;
    const char *d2 = p;
    while (*p >= '0' && *p <= '9')
        p++;
    return p > d2 && *p == '\0';
}
