/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Shared NFS mode storage fencing, LOCK slots/ledger, CLAIM file, epoch-named MANIFEST.<E>,
 * and local volumes.cache (docs/design-ha-modes.md §5.4–§6, docs/ha.md §2–§4).
 */
#define _GNU_SOURCE
#include "shlock.h"
#include "cvol.h"
#include "internal.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define SHLOCK_SLOT_MAGIC  0x314b434c42445354ULL /* "TSDBLCK1" */
#define SHLOCK_CKPT_MAGIC  0x31504b4342445354ULL /* "TSDBCKP1" */
#define SHLOCK_CLAIM_MAGIC 0x314d4c4342445354ULL /* "TSDBCLM1" */
#define SHLOCK_MAN_MAGIC   0x31464e4d42445354ULL /* "TSDBMNF1" */
#define SHLOCK_REC_HDR     24u                   /* u32 len, u32 kind, u64 gen, u64 epoch */
#define SHLOCK_REC_TRL     8u                    /* u64 xxh64 */
#define SHLOCK_CKPT_BYTES  144u

static uint64_t sh_now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void put32le(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static void put64le(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }
static uint32_t get32le(const uint8_t *p) { uint32_t v; memcpy(&v, p, 4); return v; }
static uint64_t get64le(const uint8_t *p) { uint64_t v; memcpy(&v, p, 8); return v; }

static int sh_pwrite_all(int fd, const void *buf, size_t n, off_t off)
{
    const uint8_t *p = (const uint8_t *)buf;
    size_t done = 0;
    while (done < n) {
        ssize_t w = pwrite(fd, p + done, n - done, off + (off_t)done);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (w == 0) {
            errno = EIO;
            return -1;
        }
        done += (size_t)w;
    }
    return 0;
}

static ssize_t sh_pread_all(int fd, void *buf, size_t n, off_t off)
{
    uint8_t *p = (uint8_t *)buf;
    size_t done = 0;
    while (done < n) {
        ssize_t r = pread(fd, p + done, n - done, off + (off_t)done);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (r == 0)
            break;
        done += (size_t)r;
    }
    return (ssize_t)done;
}

/* Non-blocking whole-file OFD write lock (F_OFD_SETLK on Linux; never F_GETLK, never blocking). */
static int sh_ofd_trylock(int fd)
{
#ifdef F_OFD_SETLK
    struct flock fl;
    memset(&fl, 0, sizeof fl);
    fl.l_type = F_WRLCK;
    fl.l_whence = SEEK_SET;
    fl.l_start = 0;
    fl.l_len = 0;
    while (fcntl(fd, F_OFD_SETLK, &fl) != 0) {
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EACCES)
            return TSDB_ERR_LOCKED;
        return TSDB_ERR_IO;
    }
    return 0;
#else
    if (flock(fd, LOCK_EX | LOCK_NB) != 0)
        return (errno == EWOULDBLOCK || errno == EAGAIN) ? TSDB_ERR_LOCKED : TSDB_ERR_IO;
    return 0;
#endif
}

int shlock_ofd_lock_fd(int fd)
{
    if (fd < 0)
        return TSDB_ERR_INVALID;
    return sh_ofd_trylock(fd);
}

static uint64_t sh_seed(const uint8_t uuid[16], uint64_t gen)
{
    uint8_t buf[24];
    memcpy(buf, uuid, 16);
    put64le(buf + 16, gen);
    return xxh64(buf, sizeof buf, 0x9e3779b97f4a7c15ULL);
}

/* ---- Owner slots (4 KiB each at offsets 0 and 4096) ---- */

static void slot_encode(uint8_t page[SHLOCK_SLOT_BYTES], const struct shlock_slot *s)
{
    memset(page, 0, SHLOCK_SLOT_BYTES);
    put64le(page + 0, SHLOCK_SLOT_MAGIC);
    put32le(page + 8, 1u); /* version */
    put32le(page + 12, s->state);
    memcpy(page + 16, s->uuid, 16);
    put64le(page + 32, s->epoch);
    put32le(page + 40, s->node_id);
    put32le(page + 44, s->handoff_to);
    put64le(page + 48, s->pid);
    put64le(page + 56, s->heartbeat_ctr);
    memcpy(page + 64, s->advertise, sizeof s->advertise);
    put64le(page + SHLOCK_SLOT_BYTES - 8, xxh64(page, SHLOCK_SLOT_BYTES - 8, 0));
}

static bool slot_decode(const uint8_t page[SHLOCK_SLOT_BYTES], struct shlock_slot *s)
{
    if (get64le(page + 0) != SHLOCK_SLOT_MAGIC || get32le(page + 8) != 1u)
        return false;
    if (get64le(page + SHLOCK_SLOT_BYTES - 8) != xxh64(page, SHLOCK_SLOT_BYTES - 8, 0))
        return false;
    memset(s, 0, sizeof *s);
    s->state = get32le(page + 12);
    memcpy(s->uuid, page + 16, 16);
    s->epoch = get64le(page + 32);
    s->node_id = get32le(page + 40);
    s->handoff_to = get32le(page + 44);
    s->pid = get64le(page + 48);
    s->heartbeat_ctr = get64le(page + 56);
    memcpy(s->advertise, page + 64, sizeof s->advertise - 1);
    return true;
}

/* Returns true if a is strictly newer than b (by epoch, then heartbeat_ctr, then state). */
static bool slot_newer(const struct shlock_slot *a, const struct shlock_slot *b)
{
    if (a->epoch != b->epoch)
        return a->epoch > b->epoch;
    if (a->heartbeat_ctr != b->heartbeat_ctr)
        return a->heartbeat_ctr > b->heartbeat_ctr;
    return a->state > b->state;
}

/* ---- Ledger checkpoints (at region A/B base) ---- */

struct sh_ckpt {
    uint8_t uuid[16];
    uint64_t gen;
    uint64_t epoch;
    uint64_t wm_gen;
    int64_t dropped_before;
    uint32_t series_reserved;
    uint32_t states_reserved;
    struct shlock_pos pos;
};

static void ckpt_encode(uint8_t buf[SHLOCK_CKPT_BYTES], const struct sh_ckpt *c)
{
    memset(buf, 0, SHLOCK_CKPT_BYTES);
    put64le(buf + 0, SHLOCK_CKPT_MAGIC);
    put32le(buf + 8, 1u);
    put32le(buf + 12, 0u);
    memcpy(buf + 16, c->uuid, 16);
    put64le(buf + 32, c->gen);
    put64le(buf + 40, c->epoch);
    put64le(buf + 48, c->wm_gen);
    put64le(buf + 56, (uint64_t)c->dropped_before);
    put32le(buf + 64, c->series_reserved);
    put32le(buf + 68, c->states_reserved);
    put64le(buf + 72, c->pos.wal_seg);
    put64le(buf + 80, c->pos.wal_off);
    put64le(buf + 88, c->pos.series_len);
    put64le(buf + 96, c->pos.states_len);
    put64le(buf + 104, c->pos.classes_len);
    put64le(buf + 112, c->pos.retention_len);
    put64le(buf + 120, 0u);
    put64le(buf + 128, 0u);
    put64le(buf + 136, xxh64(buf, 136, 0));
}

static bool ckpt_decode(const uint8_t buf[SHLOCK_CKPT_BYTES], struct sh_ckpt *c)
{
    if (get64le(buf + 0) != SHLOCK_CKPT_MAGIC || get32le(buf + 8) != 1u)
        return false;
    if (get64le(buf + 136) != xxh64(buf, 136, 0))
        return false;
    memset(c, 0, sizeof *c);
    memcpy(c->uuid, buf + 16, 16);
    c->gen = get64le(buf + 32);
    c->epoch = get64le(buf + 40);
    c->wm_gen = get64le(buf + 48);
    c->dropped_before = (int64_t)get64le(buf + 56);
    c->series_reserved = get32le(buf + 64);
    c->states_reserved = get32le(buf + 68);
    c->pos.wal_seg = get64le(buf + 72);
    c->pos.wal_off = get64le(buf + 80);
    c->pos.ledger_gen = c->gen;
    c->pos.ledger_off = SHLOCK_CKPT_BYTES;
    c->pos.series_len = get64le(buf + 88);
    c->pos.states_len = get64le(buf + 96);
    c->pos.classes_len = get64le(buf + 104);
    c->pos.retention_len = get64le(buf + 112);
    return true;
}

static off_t region_base(int region)
{
    return (off_t)(region == 0 ? SHLOCK_REGION_A_OFF : SHLOCK_REGION_B_OFF);
}

static uint64_t stat_file_len(int dirfd, const char *name)
{
    struct stat st;
    if (fstatat(dirfd, name, &st, 0) != 0 || st.st_size < 0)
        return 0;
    return (uint64_t)st.st_size;
}

static void scan_wal_tail(int dirfd, uint64_t *seg_out, uint64_t *off_out)
{
    *seg_out = 0;
    *off_out = 0;
    int dupfd = dup(dirfd);
    if (dupfd < 0)
        return;
    DIR *d = fdopendir(dupfd);
    if (!d) {
        close(dupfd);
        return;
    }
    struct dirent *de;
    uint64_t max_seq = 0;
    uint64_t max_off = 0;
    while ((de = readdir(d)) != NULL) {
        if (strncmp(de->d_name, "wal_", 4) != 0)
            continue;
        char *end = NULL;
        unsigned long long seq = strtoull(de->d_name + 4, &end, 10);
        if (!end || strcmp(end, ".log") != 0)
            continue;
        struct stat st;
        if (fstatat(dirfd, de->d_name, &st, 0) != 0 || st.st_size < 0)
            continue;
        if (seq > max_seq || (seq == max_seq && (uint64_t)st.st_size > max_off)) {
            max_seq = seq;
            max_off = (uint64_t)st.st_size;
        }
    }
    closedir(d);
    *seg_out = max_seq;
    *off_out = max_off;
}

/* ---- Poisoning & Abandon (D7, F5) ---- */

static void shlock_abandon_locked(struct shlock_grant *g)
{
    atomic_store_explicit(&g->fenced, true, memory_order_release);
    atomic_fetch_add_explicit(&g->fence_gen, 1, memory_order_acq_rel);
    if (g->poison_fd < 0) {
        int pfd[2] = {-1, -1};
#ifdef __APPLE__
        if (pipe(pfd) == 0) {
            fcntl(pfd[0], F_SETFD, FD_CLOEXEC);
            fcntl(pfd[1], F_SETFD, FD_CLOEXEC);
        }
#else
        if (pipe2(pfd, O_CLOEXEC) != 0)
            pfd[0] = pfd[1] = -1;
#endif
        if (pfd[1] >= 0)
            close(pfd[1]);
        g->poison_fd = pfd[0];
    }
    if (g->poison_fd < 0)
        return;
    /* Poison chained fds first, then dirfd, then LOCK fd last (D7: keeps fd numbers reserved). */
    for (int i = 0; i < SHFD_COUNT; i++) {
        if (g->chain_fd[i] >= 0)
            (void)dup2(g->poison_fd, g->chain_fd[i]);
    }
    if (g->dirfd >= 0)
        (void)dup2(g->poison_fd, g->dirfd);
    if (g->lockfd >= 0)
        (void)dup2(g->poison_fd, g->lockfd);
}

void shlock_abandon(struct shlock_grant *g)
{
    if (!g)
        return;
    pthread_mutex_lock(&g->mu);
    shlock_abandon_locked(g);
    pthread_mutex_unlock(&g->mu);
}

/* Monotonically advance last_completed_send_ns and last_fenced_done_ns ONLY after fdatasync + ack-gate succeed. */
static void sh_record_fenced_ok(struct shlock_grant *g, uint64_t send_ns, uint64_t done_ns)
{
    uint64_t prev = atomic_load_explicit(&g->last_completed_send_ns, memory_order_relaxed);
    while (send_ns > prev &&
           !atomic_compare_exchange_weak_explicit(&g->last_completed_send_ns, &prev, send_ns, memory_order_release,
                                                  memory_order_relaxed)) {
    }
    prev = atomic_load_explicit(&g->last_fenced_done_ns, memory_order_relaxed);
    while (done_ns > prev &&
           !atomic_compare_exchange_weak_explicit(&g->last_fenced_done_ns, &prev, done_ns, memory_order_release,
                                                  memory_order_relaxed)) {
    }
}

/* Write to alternate owner slot under g->mu. Enforces F4 ack-gate continuity once live (owned_live). */
static int sh_write_slot_locked(struct shlock_grant *g, uint32_t state, uint32_t handoff_to, uint64_t epoch,
                                uint64_t ctr)
{
    if (atomic_load_explicit(&g->fenced, memory_order_acquire))
        return TSDB_ERR_IO;
    int target = 1 - g->active_slot;
    struct shlock_slot s;
    memset(&s, 0, sizeof s);
    memcpy(s.uuid, g->uuid, 16);
    s.epoch = epoch;
    s.node_id = g->node_id;
    s.state = state;
    s.handoff_to = handoff_to;
    s.pid = (uint64_t)getpid();
    s.heartbeat_ctr = ctr;
    snprintf(s.advertise, sizeof s.advertise, "%s", g->advertise);
    uint8_t page[SHLOCK_SLOT_BYTES];
    slot_encode(page, &s);

    uint64_t fg = atomic_load_explicit(&g->fence_gen, memory_order_acquire);
    uint64_t send_ns = sh_now_ns();
    atomic_store_explicit(&g->lock_inflight_ns, send_ns, memory_order_release);
    int rc = 0;
    if (sh_pwrite_all(g->lockfd, page, sizeof page, (off_t)target * SHLOCK_SLOT_BYTES) != 0 ||
        tsdb_fdatasync(g->lockfd) != 0) {
        shlock_abandon_locked(g);
        rc = TSDB_ERR_IO;
    } else {
        uint64_t done_ns = sh_now_ns();
        uint32_t lease_ms = g->lease_ms ? g->lease_ms : 10000;
        if (g->owned_live && !shlock_ack_ok(g, send_ns, done_ns, fg, lease_ms)) {
            shlock_abandon_locked(g);
            rc = TSDB_ERR_IO;
        } else {
            sh_record_fenced_ok(g, send_ns, done_ns);
            g->active_slot = target;
            g->heartbeat_ctr = ctr;
        }
    }
    atomic_store_explicit(&g->lock_inflight_ns, 0, memory_order_release);
    return rc;
}

static int sh_compact_locked(struct shlock_grant *g)
{
    if (atomic_load_explicit(&g->fenced, memory_order_acquire))
        return TSDB_ERR_IO;
    int next_reg = 1 - g->active_region;
    uint64_t next_gen = g->ledger_gen + 1;

    /* Refresh file lengths from directory before checkpointing. */
    g->pos.series_len = stat_file_len(g->dirfd, "SERIES");
    g->pos.states_len = stat_file_len(g->dirfd, "STATES");
    g->pos.classes_len = stat_file_len(g->dirfd, "CLASSES");
    g->pos.retention_len = stat_file_len(g->dirfd, "RETENTION");
    scan_wal_tail(g->dirfd, &g->pos.wal_seg, &g->pos.wal_off);

    struct sh_ckpt c;
    memset(&c, 0, sizeof c);
    memcpy(c.uuid, g->uuid, 16);
    c.gen = next_gen;
    c.epoch = g->epoch;
    c.wm_gen = g->wm_gen;
    c.dropped_before = g->dropped_before;
    c.series_reserved = g->series_reserved;
    c.states_reserved = g->states_reserved;
    c.pos = g->pos;
    uint8_t buf[SHLOCK_CKPT_BYTES];
    ckpt_encode(buf, &c);

    /* Also zero the first record header after checkpoint so old records from a previous generation stop replay cleanly. */
    uint8_t zhdr[SHLOCK_REC_HDR] = {0};
    off_t base = region_base(next_reg);
    uint64_t fg = atomic_load_explicit(&g->fence_gen, memory_order_acquire);
    uint64_t send_ns = sh_now_ns();
    atomic_store_explicit(&g->lock_inflight_ns, send_ns, memory_order_release);
    if (sh_pwrite_all(g->lockfd, buf, sizeof buf, base) != 0 ||
        sh_pwrite_all(g->lockfd, zhdr, sizeof zhdr, base + SHLOCK_CKPT_BYTES) != 0 ||
        tsdb_fdatasync(g->lockfd) != 0) {
        atomic_store_explicit(&g->lock_inflight_ns, 0, memory_order_release);
        shlock_abandon_locked(g);
        return TSDB_ERR_IO;
    }
    uint64_t done_ns = sh_now_ns();
    atomic_store_explicit(&g->lock_inflight_ns, 0, memory_order_release);
    uint32_t lease_ms = g->lease_ms ? g->lease_ms : 10000;
    if (g->owned_live && !shlock_ack_ok(g, send_ns, done_ns, fg, lease_ms)) {
        shlock_abandon_locked(g);
        return TSDB_ERR_IO;
    }
    sh_record_fenced_ok(g, send_ns, done_ns);
    g->active_region = next_reg;
    g->ledger_gen = next_gen;
    g->ledger_off = SHLOCK_CKPT_BYTES;
    g->pos.ledger_gen = next_gen;
    g->pos.ledger_off = SHLOCK_CKPT_BYTES;
    return 0;
}

static int sh_ledger_append_locked(struct shlock_grant *g, uint32_t kind, const void *payload, uint32_t len)
{
    if (atomic_load_explicit(&g->fenced, memory_order_acquire))
        return TSDB_ERR_IO;
    if (len > (1u << 20))
        return TSDB_ERR_INVALID;
    uint64_t rec_sz = SHLOCK_REC_HDR + (uint64_t)len + SHLOCK_REC_TRL;
    if (g->ledger_off + rec_sz >= SHLOCK_REGION_SIZE / 2) {
        int crc = sh_compact_locked(g);
        if (crc != 0)
            return crc;
    }
    uint8_t *buf = malloc((size_t)rec_sz);
    if (!buf)
        return TSDB_ERR_NOMEM;
    put32le(buf + 0, len);
    put32le(buf + 4, kind);
    put64le(buf + 8, g->ledger_gen);
    put64le(buf + 16, g->epoch);
    if (len && payload)
        memcpy(buf + SHLOCK_REC_HDR, payload, len);
    uint64_t seed = sh_seed(g->uuid, g->ledger_gen);
    put64le(buf + SHLOCK_REC_HDR + len, xxh64(buf, SHLOCK_REC_HDR + len, seed));

    off_t off = region_base(g->active_region) + (off_t)g->ledger_off;
    uint64_t fg = atomic_load_explicit(&g->fence_gen, memory_order_acquire);
    uint64_t send_ns = sh_now_ns();
    atomic_store_explicit(&g->lock_inflight_ns, send_ns, memory_order_release);
    int rc = 0;
    if (sh_pwrite_all(g->lockfd, buf, (size_t)rec_sz, off) != 0 || tsdb_fdatasync(g->lockfd) != 0) {
        shlock_abandon_locked(g);
        rc = TSDB_ERR_IO;
    } else {
        uint64_t done_ns = sh_now_ns();
        uint32_t lease_ms = g->lease_ms ? g->lease_ms : 10000;
        if (g->owned_live && !shlock_ack_ok(g, send_ns, done_ns, fg, lease_ms)) {
            shlock_abandon_locked(g);
            rc = TSDB_ERR_IO;
        } else {
            sh_record_fenced_ok(g, send_ns, done_ns);
            g->ledger_off += rec_sz;
            g->pos.ledger_gen = g->ledger_gen;
            g->pos.ledger_off = g->ledger_off;
        }
    }
    atomic_store_explicit(&g->lock_inflight_ns, 0, memory_order_release);
    free(buf);
    return rc;
}

/* ---- Public API ---- */

int shlock_create(const char *dir, const uint8_t uuid[16])
{
    if (!dir || !dir[0])
        return TSDB_ERR_INVALID;
    int dirfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd < 0)
        return TSDB_ERR_IO;
    int fd = openat(dirfd, "LOCK", O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        close(dirfd);
        return TSDB_ERR_IO;
    }
    int lrc = sh_ofd_trylock(fd);
    if (lrc != 0) {
        close(fd);
        close(dirfd);
        return lrc;
    }
    /* Check if LOCK already has a valid slot 0 or slot 1; refuse non-empty garbage LOCK files. */
    struct stat lst;
    if (fstat(fd, &lst) != 0) {
        close(fd);
        close(dirfd);
        return TSDB_ERR_IO;
    }
    uint8_t page[SHLOCK_SLOT_BYTES];
    struct shlock_slot s;
    for (int i = 0; i < 2; i++) {
        if (sh_pread_all(fd, page, sizeof page, (off_t)i * SHLOCK_SLOT_BYTES) == (ssize_t)sizeof page &&
            slot_decode(page, &s)) {
            int same = memcmp(s.uuid, uuid, 16) == 0;
            close(fd);
            close(dirfd);
            return same ? 0 : TSDB_ERR_CORRUPT;
        }
    }
    if (lst.st_size > 0) {
        close(fd);
        close(dirfd);
        return TSDB_ERR_CORRUPT;
    }
    /* Initialize fresh LOCK: slot 0 (epoch 0, NONE) + checkpoint gen 1 in region A. */
    memset(&s, 0, sizeof s);
    memcpy(s.uuid, uuid, 16);
    s.state = SHLOCK_STATE_NONE;
    slot_encode(page, &s);

    struct sh_ckpt c;
    memset(&c, 0, sizeof c);
    memcpy(c.uuid, uuid, 16);
    c.gen = 1;
    c.epoch = 0;
    c.dropped_before = INT64_MIN;
    uint8_t cbuf[SHLOCK_CKPT_BYTES];
    ckpt_encode(cbuf, &c);

    int rc = 0;
    if (sh_pwrite_all(fd, page, sizeof page, 0) != 0 ||
        sh_pwrite_all(fd, cbuf, sizeof cbuf, region_base(0)) != 0 ||
        tsdb_fdatasync(fd) != 0 || tsdb_fsync(dirfd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    close(dirfd);
    return rc;
}

int shlock_try_acquire(const char *dir, const uint8_t uuid[16], struct shlock_grant **out)
{
    if (!dir || !out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    int dirfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dirfd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    /* NEVER O_CREAT here (ha.md §2.2): a deleted/recreated LOCK must not make a second lock domain. */
    int fd = openat(dirfd, "LOCK", O_RDWR | O_CLOEXEC);
    if (fd < 0) {
        int e = errno;
        close(dirfd);
        return e == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    int lrc = sh_ofd_trylock(fd);
    if (lrc != 0) {
        close(fd);
        close(dirfd);
        return lrc;
    }
    /* Verify at least one valid slot with matching volume UUID. */
    uint8_t p0[SHLOCK_SLOT_BYTES], p1[SHLOCK_SLOT_BYTES];
    struct shlock_slot s0, s1;
    bool v0 = sh_pread_all(fd, p0, sizeof p0, 0) == (ssize_t)sizeof p0 && slot_decode(p0, &s0);
    bool v1 = sh_pread_all(fd, p1, sizeof p1, SHLOCK_SLOT_BYTES) == (ssize_t)sizeof p1 && slot_decode(p1, &s1);
    if (!v0 && !v1) {
        close(fd);
        close(dirfd);
        return TSDB_ERR_CORRUPT;
    }
    if ((v0 && memcmp(s0.uuid, uuid, 16) != 0) || (v1 && memcmp(s1.uuid, uuid, 16) != 0)) {
        close(fd);
        close(dirfd);
        return TSDB_ERR_CORRUPT;
    }
    struct shlock_grant *g = calloc(1, sizeof *g);
    if (!g) {
        close(fd);
        close(dirfd);
        return TSDB_ERR_NOMEM;
    }
    g->lockfd = fd;
    g->dirfd = dirfd;
    g->poison_fd = -1;
    for (int i = 0; i < SHFD_COUNT; i++)
        g->chain_fd[i] = -1;
    snprintf(g->dir, sizeof g->dir, "%s", dir);
    pthread_mutex_init(&g->mu, NULL);
    memcpy(g->uuid, uuid, 16);
    g->dropped_before = INT64_MIN;
    if (v0 && v1)
        g->active_slot = slot_newer(&s1, &s0) ? 1 : 0;
    else
        g->active_slot = v1 ? 1 : 0;
    atomic_init(&g->fence_gen, 1);
    atomic_init(&g->fenced, false);
    atomic_init(&g->ref, 1);
    g->lease_ms = 10000;
    atomic_init(&g->last_fenced_done_ns, 0);
    atomic_init(&g->last_completed_send_ns, 0);
    atomic_init(&g->lock_inflight_ns, 0);
    atomic_init(&g->wal_inflight_ns, 0);
    *out = g;
    return 0;
}

static int sh_read_storage_locked(struct shlock_grant *g, uint64_t *max_epoch_out, struct shlock_pos *pos_out,
                                  uint64_t *wm_gen_out, int64_t *dropped_before_out, int *active_slot_out,
                                  int *active_reg_out, struct sh_ckpt *ckpt_out, uint64_t *tail_off_out)
{
    uint64_t max_ep = 0;
    uint8_t p0[SHLOCK_SLOT_BYTES], p1[SHLOCK_SLOT_BYTES];
    struct shlock_slot s0, s1;
    bool v0 = sh_pread_all(g->lockfd, p0, sizeof p0, 0) == (ssize_t)sizeof p0 && slot_decode(p0, &s0) &&
              memcmp(s0.uuid, g->uuid, 16) == 0;
    bool v1 = sh_pread_all(g->lockfd, p1, sizeof p1, SHLOCK_SLOT_BYTES) == (ssize_t)sizeof p1 && slot_decode(p1, &s1) &&
              memcmp(s1.uuid, g->uuid, 16) == 0;
    if (!v0 && !v1)
        return TSDB_ERR_CORRUPT;
    if (v0 && s0.epoch > max_ep)
        max_ep = s0.epoch;
    if (v1 && s1.epoch > max_ep)
        max_ep = s1.epoch;
    int aslot = (v0 && v1) ? (slot_newer(&s1, &s0) ? 1 : 0) : (v1 ? 1 : 0);
    if (active_slot_out)
        *active_slot_out = aslot;

    /* Read both region checkpoints; pick the valid one with higher gen. */
    uint8_t cbuf[SHLOCK_CKPT_BYTES];
    struct sh_ckpt ca, cb, active;
    bool va = sh_pread_all(g->lockfd, cbuf, sizeof cbuf, region_base(0)) == (ssize_t)sizeof cbuf &&
              ckpt_decode(cbuf, &ca) && memcmp(ca.uuid, g->uuid, 16) == 0;
    bool vb = sh_pread_all(g->lockfd, cbuf, sizeof cbuf, region_base(1)) == (ssize_t)sizeof cbuf &&
              ckpt_decode(cbuf, &cb) && memcmp(cb.uuid, g->uuid, 16) == 0;
    int areg = 0;
    if (va && vb) {
        if (cb.gen > ca.gen) {
            active = cb;
            areg = 1;
        } else {
            active = ca;
            areg = 0;
        }
    } else if (vb) {
        active = cb;
        areg = 1;
    } else if (va) {
        active = ca;
        areg = 0;
    } else {
        memset(&active, 0, sizeof active);
        memcpy(active.uuid, g->uuid, 16);
        active.gen = 1;
        active.dropped_before = INT64_MIN;
        areg = 0;
    }
    if (active.epoch > max_ep)
        max_ep = active.epoch;

    /* Scan valid ledger records after the active checkpoint. */
    uint64_t off = SHLOCK_CKPT_BYTES;
    uint64_t seed = sh_seed(g->uuid, active.gen);
    uint64_t wm_gen = active.wm_gen;
    int64_t drop_before = active.dropped_before;
    while (off + SHLOCK_REC_HDR + SHLOCK_REC_TRL <= SHLOCK_REGION_SIZE) {
        uint8_t hdr[SHLOCK_REC_HDR];
        if (sh_pread_all(g->lockfd, hdr, sizeof hdr, region_base(areg) + (off_t)off) != (ssize_t)sizeof hdr)
            break;
        uint32_t rlen = get32le(hdr + 0);
        uint32_t rkind = get32le(hdr + 4);
        uint64_t rgen = get64le(hdr + 8);
        uint64_t rep = get64le(hdr + 16);
        if (rkind == 0 || rgen != active.gen || rlen > (1u << 20))
            break;
        uint64_t total = SHLOCK_REC_HDR + (uint64_t)rlen + SHLOCK_REC_TRL;
        if (off + total > SHLOCK_REGION_SIZE)
            break;
        uint8_t *rbuf = malloc((size_t)total);
        if (!rbuf)
            return TSDB_ERR_NOMEM;
        if (sh_pread_all(g->lockfd, rbuf, (size_t)total, region_base(areg) + (off_t)off) != (ssize_t)total) {
            free(rbuf);
            break;
        }
        uint64_t got = get64le(rbuf + SHLOCK_REC_HDR + rlen);
        uint64_t want = xxh64(rbuf, SHLOCK_REC_HDR + rlen, seed);
        if (got != want) {
            free(rbuf);
            break;
        }
        if (rep > max_ep)
            max_ep = rep;
        if (rkind == SHLED_EPOCH && rlen >= 8) {
            uint64_t eep = get64le(rbuf + SHLOCK_REC_HDR);
            if (eep > max_ep)
                max_ep = eep;
        } else if (rkind == SHLED_DROP && rlen >= 16) {
            uint64_t wg = get64le(rbuf + SHLOCK_REC_HDR);
            int64_t db = (int64_t)get64le(rbuf + SHLOCK_REC_HDR + 8);
            if (wg > wm_gen) {
                wm_gen = wg;
                if (db > drop_before)
                    drop_before = db;
            }
        }
        free(rbuf);
        off += total;
    }

    struct shlock_pos pos;
    memset(&pos, 0, sizeof pos);
    pos.ledger_gen = active.gen;
    pos.ledger_off = off;
    pos.series_len = stat_file_len(g->dirfd, "SERIES");
    pos.states_len = stat_file_len(g->dirfd, "STATES");
    pos.classes_len = stat_file_len(g->dirfd, "CLASSES");
    pos.retention_len = stat_file_len(g->dirfd, "RETENTION");
    scan_wal_tail(g->dirfd, &pos.wal_seg, &pos.wal_off);

    if (max_epoch_out)
        *max_epoch_out = max_ep;
    if (pos_out)
        *pos_out = pos;
    if (wm_gen_out)
        *wm_gen_out = wm_gen;
    if (dropped_before_out)
        *dropped_before_out = drop_before;
    if (active_reg_out)
        *active_reg_out = areg;
    if (ckpt_out)
        *ckpt_out = active;
    if (tail_off_out)
        *tail_off_out = off;
    return 0;
}

int shlock_read_storage_state(struct shlock_grant *g, uint64_t *max_epoch_out, struct shlock_pos *pos_out,
                              uint64_t *wm_gen_out, int64_t *dropped_before_out)
{
    if (!g)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&g->mu);
    int rc = sh_read_storage_locked(g, max_epoch_out, pos_out, wm_gen_out, dropped_before_out, NULL, NULL, NULL, NULL);
    pthread_mutex_unlock(&g->mu);
    return rc;
}

bool shlock_pos_rolled_back(const struct shlock_pos *actual, const struct shlock_pos *expected)
{
    if (!actual || !expected)
        return false;
    if (expected->ledger_gen > 0) {
        if (actual->ledger_gen < expected->ledger_gen)
            return true;
        if (actual->ledger_gen == expected->ledger_gen && actual->ledger_off < expected->ledger_off)
            return true;
    }
    if (expected->series_len > 0 && actual->series_len < expected->series_len)
        return true;
    if (expected->states_len > 0 && actual->states_len < expected->states_len)
        return true;
    if (expected->classes_len > 0 && actual->classes_len < expected->classes_len)
        return true;
    if (expected->retention_len > 0 && actual->retention_len < expected->retention_len)
        return true;
    if (expected->wal_seg > 0) {
        if (actual->wal_seg == 0)
            return true;
        if (actual->wal_seg == expected->wal_seg && actual->wal_off < expected->wal_off)
            return true;
        if (actual->wal_seg < expected->wal_seg)
            return true;
    }
    return false;
}

int shlock_chain_fd(struct shlock_grant *g, enum shlock_chain_kind kind, const char *rel_name)
{
    if (!g || (int)kind < 0 || kind >= SHFD_COUNT || !rel_name || !rel_name[0])
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&g->mu);
    if (atomic_load_explicit(&g->fenced, memory_order_acquire)) {
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }
    int fd = openat(g->dirfd, rel_name, O_RDWR | O_CLOEXEC);
    if (fd < 0) {
        int e = errno;
        pthread_mutex_unlock(&g->mu);
        return e == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    int lrc = sh_ofd_trylock(fd);
    if (lrc != 0) {
        close(fd);
        pthread_mutex_unlock(&g->mu);
        return lrc;
    }
    if (g->chain_fd[kind] >= 0)
        close(g->chain_fd[kind]);
    g->chain_fd[kind] = fd;
    pthread_mutex_unlock(&g->mu);
    return 0;
}

int shlock_claim(struct shlock_grant *g, uint64_t grant_epoch, uint32_t node_id, const char *advertise,
                 uint64_t vcache_epoch, uint32_t series_res, uint32_t states_res, uint64_t wm_gen,
                 int64_t dropped_before, const struct shlock_pos *expected_pos, uint64_t *highest_seen_out,
                 bool *diverged_out)
{
    if (!g || grant_epoch == 0 || grant_epoch >= SHLOCK_EPOCH_LIMIT)
        return TSDB_ERR_INVALID;
    if (highest_seen_out)
        *highest_seen_out = 0;
    if (diverged_out)
        *diverged_out = false;

    pthread_mutex_lock(&g->mu);
    if (atomic_load_explicit(&g->fenced, memory_order_acquire)) {
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }

    uint64_t storage_ep = 0, st_wm_gen = 0, tail_off = 0;
    int64_t st_drop = INT64_MIN;
    int aslot = 0, areg = 0;
    struct sh_ckpt ck;
    struct shlock_pos pos;
    int rc = sh_read_storage_locked(g, &storage_ep, &pos, &st_wm_gen, &st_drop, &aslot, &areg, &ck, &tail_off);
    if (rc != 0) {
        pthread_mutex_unlock(&g->mu);
        return rc;
    }

    /* G2: grant_epoch MUST be strictly above every epoch on storage AND in local volumes.cache. */
    uint64_t highest = storage_ep > vcache_epoch ? storage_ep : vcache_epoch;
    if (grant_epoch <= highest) {
        if (highest_seen_out)
            *highest_seen_out = highest;
        pthread_mutex_unlock(&g->mu);
        return SHLOCK_ERR_STALE_EPOCH;
    }

    /* Rollback check against expected_pos (M17 / §5.4). */
    if (expected_pos && shlock_pos_rolled_back(&pos, expected_pos)) {
        if (diverged_out)
            *diverged_out = true;
    }

    g->active_slot = aslot;
    g->active_region = areg;
    g->ledger_gen = ck.gen;
    g->ledger_off = tail_off;
    g->epoch = grant_epoch;
    g->node_id = node_id;
    snprintf(g->advertise, sizeof g->advertise, "%s", advertise ? advertise : "");
    g->series_reserved = series_res > ck.series_reserved ? series_res : ck.series_reserved;
    g->states_reserved = states_res > ck.states_reserved ? states_res : ck.states_reserved;
    g->wm_gen = wm_gen > st_wm_gen ? wm_gen : st_wm_gen;
    g->dropped_before = dropped_before > st_drop ? dropped_before : st_drop;
    g->pos = pos;

    /* Step 4a: Write {grant_epoch, RECOVERING} to inactive slot (root of trust). */
    rc = sh_write_slot_locked(g, SHLOCK_STATE_RECOVERING, 0, grant_epoch, 1);
    if (rc != 0) {
        pthread_mutex_unlock(&g->mu);
        return rc;
    }

    /* Step 4b: Append SHLED_EPOCH(grant_epoch, node_id) to active ledger region. */
    uint8_t ep_pay[16];
    put64le(ep_pay + 0, grant_epoch);
    put32le(ep_pay + 8, node_id);
    put32le(ep_pay + 12, 0);
    rc = sh_ledger_append_locked(g, SHLED_EPOCH, ep_pay, sizeof ep_pay);
    if (rc != 0) {
        pthread_mutex_unlock(&g->mu);
        return rc;
    }

    /* Step 6: Compact ledger into the alternate region so stale in-flight writes of epoch E-1 cannot land in our region. */
    rc = sh_compact_locked(g);
    if (rc != 0) {
        pthread_mutex_unlock(&g->mu);
        return rc;
    }

    /* Step 7: Write epoch-named MANIFEST.<E> and {grant_epoch, OWNED}. */
    rc = shlock_manifest_write(g->dir, grant_epoch, g->ledger_gen);
    if (rc != 0) {
        shlock_abandon_locked(g);
        pthread_mutex_unlock(&g->mu);
        return rc;
    }
    rc = sh_write_slot_locked(g, SHLOCK_STATE_OWNED, 0, grant_epoch, 2);
    if (rc == 0)
        g->owned_live = true;
    pthread_mutex_unlock(&g->mu);
    if (rc != 0)
        return rc;

    /* Probe-lock existing append-only files (F1: SERIES, STATES, CLASSES, RETENTION, LOSSY) to reject any
     * zombie owner still holding an OFD lock, then immediately close the temporary probe fds while LOCK
     * remains exclusively held so eng_open_sched() never self-conflicts with g->chain_fd[] on NFSv4. */
    static const char *const files[] = {"SERIES", "STATES", "CLASSES", "RETENTION", "LOSSY"};
    for (size_t i = 0; i < sizeof files / sizeof files[0]; i++) {
        int pfd = openat(g->dirfd, files[i], O_RDWR | O_CLOEXEC);
        if (pfd < 0) {
            if (errno == ENOENT)
                continue;
            shlock_abandon(g);
            return TSDB_ERR_IO;
        }
        int crc = sh_ofd_trylock(pfd);
        close(pfd);
        if (crc != 0) {
            shlock_abandon(g);
            return crc;
        }
    }
    return 0;
}

int shlock_ledger_append(struct shlock_grant *g, uint32_t kind, const void *payload, uint32_t len)
{
    if (!g)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&g->mu);
    int rc = sh_ledger_append_locked(g, kind, payload, len);
    pthread_mutex_unlock(&g->mu);
    return rc;
}

int shlock_ledger_compact(struct shlock_grant *g)
{
    if (!g)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&g->mu);
    int rc = sh_compact_locked(g);
    pthread_mutex_unlock(&g->mu);
    return rc;
}

int shlock_heartbeat(struct shlock_grant *g)
{
    if (!g)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&g->mu);
    int rc = sh_write_slot_locked(g, SHLOCK_STATE_OWNED, 0, g->epoch, g->heartbeat_ctr + 1);
    pthread_mutex_unlock(&g->mu);
    return rc;
}

int shlock_read_barrier(struct shlock_grant *g, uint64_t arrived_ns)
{
    if (!g)
        return TSDB_ERR_INVALID;
    if (atomic_load_explicit(&g->fenced, memory_order_acquire))
        return TSDB_ERR_IO;
    /* M16: fast-path passes ONLY if a single fenced write issued AFTER arrived_ns completed fdatasync + ack-gate. */
    uint64_t comp_send = atomic_load_explicit(&g->last_completed_send_ns, memory_order_acquire);
    if (comp_send > arrived_ns && !atomic_load_explicit(&g->fenced, memory_order_acquire))
        return 0;
    return shlock_heartbeat(g);
}

bool shlock_ack_ok(const struct shlock_grant *g, uint64_t send_ns, uint64_t done_ns, uint64_t fence_gen_before,
                   uint32_t lease_ms)
{
    if (!g || atomic_load_explicit(&g->fenced, memory_order_acquire))
        return false;
    if (atomic_load_explicit(&g->fence_gen, memory_order_acquire) != fence_gen_before)
        return false;
    if (lease_ms == 0)
        lease_ms = 10000;
    uint64_t lease_ns = (uint64_t)lease_ms * 1000000ULL;
    uint64_t margin_ns = lease_ns * 15ULL / 100ULL;
    if (margin_ns < 2000000000ULL)
        margin_ns = 2000000000ULL;
    if (margin_ns >= lease_ns)
        margin_ns = lease_ns / 2;
    if (done_ns > send_ns && (done_ns - send_ns) >= lease_ns / 5ULL)
        return false;
    uint64_t last_done = atomic_load_explicit(&g->last_fenced_done_ns, memory_order_acquire);
    if (last_done > 0 && send_ns > last_done && (send_ns - last_done) >= (lease_ns - margin_ns))
        return false;
    return true;
}

bool shlock_clock_gate_ok(const struct shlock_grant *g, uint32_t lease_ms)
{
    if (!g || atomic_load_explicit(&g->fenced, memory_order_acquire))
        return false;
    uint64_t last_done = atomic_load_explicit(&g->last_fenced_done_ns, memory_order_acquire);
    if (last_done == 0)
        return false;
    if (lease_ms == 0)
        lease_ms = g->lease_ms ? g->lease_ms : 10000;
    uint64_t lease_ns = (uint64_t)lease_ms * 1000000ULL;
    uint64_t margin_ns = lease_ns * 15ULL / 100ULL;
    if (margin_ns < 2000000000ULL)
        margin_ns = 2000000000ULL;
    if (margin_ns >= lease_ns)
        margin_ns = lease_ns / 2;
    uint64_t now = sh_now_ns();
    return now >= last_done && (now - last_done) < (lease_ns - margin_ns);
}

uint64_t shlock_begin_fenced_io(struct shlock_grant *g, uint64_t *fence_gen_out)
{
    if (!g) {
        if (fence_gen_out)
            *fence_gen_out = 0;
        return 0;
    }
    if (fence_gen_out)
        *fence_gen_out = atomic_load_explicit(&g->fence_gen, memory_order_acquire);
    uint64_t send_ns = sh_now_ns();
    atomic_store_explicit(&g->wal_inflight_ns, send_ns, memory_order_release);
    return send_ns;
}

void shlock_abort_fenced_io(struct shlock_grant *g)
{
    if (g)
        atomic_store_explicit(&g->wal_inflight_ns, 0, memory_order_release);
}

bool shlock_end_fenced_io(struct shlock_grant *g, uint64_t send_ns, uint64_t fence_gen_before)
{
    if (!g)
        return true;
    uint64_t done_ns = sh_now_ns();
    atomic_store_explicit(&g->wal_inflight_ns, 0, memory_order_release);
    uint32_t lease_ms = g->lease_ms ? g->lease_ms : 10000;
    if (!shlock_ack_ok(g, send_ns, done_ns, fence_gen_before, lease_ms))
        return false;
    sh_record_fenced_ok(g, send_ns, done_ns);
    return true;
}

uint64_t shlock_oldest_inflight_ns(const struct shlock_grant *g)
{
    if (!g)
        return 0;
    uint64_t a = atomic_load_explicit(&g->lock_inflight_ns, memory_order_acquire);
    uint64_t b = atomic_load_explicit(&g->wal_inflight_ns, memory_order_acquire);
    if (a && b)
        return a < b ? a : b;
    return a ? a : b;
}

void shlock_get(struct shlock_grant *g)
{
    if (g)
        atomic_fetch_add_explicit(&g->ref, 1, memory_order_relaxed);
}

void shlock_put(struct shlock_grant *g)
{
    if (!g)
        return;
    if (atomic_fetch_sub_explicit(&g->ref, 1, memory_order_acq_rel) == 1)
        shlock_free(g);
}

int shlock_recheck(struct shlock_grant *g, bool *should_release, struct shlock_claim_rec *claim_out)
{
    if (should_release)
        *should_release = false;
    if (claim_out)
        memset(claim_out, 0, sizeof *claim_out);
    if (!g)
        return TSDB_ERR_INVALID;

    pthread_mutex_lock(&g->mu);
    if (atomic_load_explicit(&g->fenced, memory_order_acquire)) {
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }

    uint64_t storage_ep = 0;
    struct shlock_pos actual;
    int rc = sh_read_storage_locked(g, &storage_ep, &actual, NULL, NULL, NULL, NULL, NULL, NULL);
    if (rc != 0) {
        shlock_abandon_locked(g);
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }
    /* Higher epoch on storage OR rollback behind our own last positions -> FENCED (F6, M17). */
    if (storage_ep != g->epoch || shlock_pos_rolled_back(&actual, &g->pos)) {
        shlock_abandon_locked(g);
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }

    /* Check <vol>/CLAIM for an actively polling higher-epoch claimant (M5, §5.5). */
    struct shlock_claim_rec cr;
    if (shlock_claim_read(g->dir, &cr) == 0 && memcmp(cr.uuid, g->uuid, 16) == 0 && cr.granted_epoch > g->epoch) {
        if (claim_out)
            *claim_out = cr;
        if (cr.withdrawn) {
            g->last_claim_epoch = 0;
            g->last_claim_node = 0;
            g->last_claim_ctr = 0;
            g->claim_advances = 0;
        } else if (cr.granted_epoch == g->last_claim_epoch && cr.node_id == g->last_claim_node &&
                   cr.poll_ctr > g->last_claim_ctr) {
            g->claim_advances++;
            g->last_claim_ctr = cr.poll_ctr;
            if (g->claim_advances >= 1 && should_release)
                *should_release = true; /* poll_ctr advanced across two read-backs */
        } else {
            g->last_claim_epoch = cr.granted_epoch;
            g->last_claim_node = cr.node_id;
            g->last_claim_ctr = cr.poll_ctr;
            g->claim_advances = 0;
        }
    } else {
        g->last_claim_epoch = 0;
        g->last_claim_node = 0;
        g->last_claim_ctr = 0;
        g->claim_advances = 0;
    }
    pthread_mutex_unlock(&g->mu);
    return 0;
}

void shlock_get_pos(struct shlock_grant *g, struct shlock_pos *out)
{
    if (!g || !out)
        return;
    pthread_mutex_lock(&g->mu);
    g->pos.series_len = stat_file_len(g->dirfd, "SERIES");
    g->pos.states_len = stat_file_len(g->dirfd, "STATES");
    g->pos.classes_len = stat_file_len(g->dirfd, "CLASSES");
    g->pos.retention_len = stat_file_len(g->dirfd, "RETENTION");
    scan_wal_tail(g->dirfd, &g->pos.wal_seg, &g->pos.wal_off);
    *out = g->pos;
    pthread_mutex_unlock(&g->mu);
}

int shlock_release_clean(struct shlock_grant *g, uint32_t handoff_to)
{
    if (!g)
        return 0;
    pthread_mutex_lock(&g->mu);
    int rc = 0;
    if (!atomic_load_explicit(&g->fenced, memory_order_acquire)) {
        (void)sh_compact_locked(g);
        uint32_t st = handoff_to ? SHLOCK_STATE_HANDOFF : SHLOCK_STATE_RELEASED;
        rc = sh_write_slot_locked(g, st, handoff_to, g->epoch, g->heartbeat_ctr + 1);
    }
    shlock_abandon_locked(g);
    pthread_mutex_unlock(&g->mu);
    return rc;
}

void shlock_free(struct shlock_grant *g)
{
    if (!g)
        return;
    for (int i = 0; i < SHFD_COUNT; i++) {
        if (g->chain_fd[i] >= 0)
            close(g->chain_fd[i]);
    }
    if (g->dirfd >= 0)
        close(g->dirfd);
    if (g->lockfd >= 0)
        close(g->lockfd);
    if (g->poison_fd >= 0)
        close(g->poison_fd);
    pthread_mutex_destroy(&g->mu);
    free(g);
}

/* ---- <vol>/CLAIM (4 KiB checksummed record) ---- */

int shlock_claim_write(const char *dir, const struct shlock_claim_rec *rec)
{
    if (!dir || !rec)
        return TSDB_ERR_INVALID;
    char path[4096];
    snprintf(path, sizeof path, "%s/CLAIM", dir);
    void *page = NULL;
    if (posix_memalign(&page, SHLOCK_CLAIM_BYTES, SHLOCK_CLAIM_BYTES) != 0)
        return TSDB_ERR_NOMEM;
    memset(page, 0, SHLOCK_CLAIM_BYTES);
    uint8_t *p = (uint8_t *)page;
    put64le(p + 0, SHLOCK_CLAIM_MAGIC);
    put32le(p + 8, 1u);
    put32le(p + 12, rec->node_id);
    memcpy(p + 16, rec->uuid, 16);
    put64le(p + 32, rec->granted_epoch);
    put64le(p + 40, rec->meta_index);
    put64le(p + 48, rec->poll_ctr);
    p[56] = rec->withdrawn ? 1u : 0u;
    put64le(p + SHLOCK_CLAIM_BYTES - 8, xxh64(p, SHLOCK_CLAIM_BYTES - 8, 0));

    int fd = open(path, O_WRONLY | O_CREAT | O_DIRECT | O_CLOEXEC, 0644);
    if (fd < 0 && (errno == EINVAL || errno == EOPNOTSUPP))
        fd = open(path, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        free(page);
        return TSDB_ERR_IO;
    }
    int rc = 0;
    if (sh_pwrite_all(fd, page, SHLOCK_CLAIM_BYTES, 0) != 0 || tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    free(page);
    return rc;
}

int shlock_claim_read(const char *dir, struct shlock_claim_rec *rec)
{
    if (!dir || !rec)
        return TSDB_ERR_INVALID;
    char path[4096];
    snprintf(path, sizeof path, "%s/CLAIM", dir);
    void *page = NULL;
    if (posix_memalign(&page, SHLOCK_CLAIM_BYTES, SHLOCK_CLAIM_BYTES) != 0)
        return TSDB_ERR_NOMEM;
    int fd = open(path, O_RDONLY | O_DIRECT | O_CLOEXEC);
    if (fd < 0 && (errno == EINVAL || errno == EOPNOTSUPP))
        fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        int e = errno;
        free(page);
        return e == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    ssize_t r = sh_pread_all(fd, page, SHLOCK_CLAIM_BYTES, 0);
    close(fd);
    if (r != (ssize_t)SHLOCK_CLAIM_BYTES) {
        free(page);
        return TSDB_ERR_CORRUPT;
    }
    const uint8_t *p = (const uint8_t *)page;
    if (get64le(p + 0) != SHLOCK_CLAIM_MAGIC || get32le(p + 8) != 1u ||
        get64le(p + SHLOCK_CLAIM_BYTES - 8) != xxh64(p, SHLOCK_CLAIM_BYTES - 8, 0)) {
        free(page);
        return TSDB_ERR_CORRUPT;
    }
    memset(rec, 0, sizeof *rec);
    rec->node_id = get32le(p + 12);
    memcpy(rec->uuid, p + 16, 16);
    rec->granted_epoch = get64le(p + 32);
    rec->meta_index = get64le(p + 40);
    rec->poll_ctr = get64le(p + 48);
    rec->withdrawn = p[56] != 0;
    free(page);
    return 0;
}

/* ---- Epoch-named MANIFEST.<E> (D10) ---- */

int shlock_manifest_write(const char *dir, uint64_t epoch, uint64_t gen)
{
    if (!dir || epoch == 0)
        return TSDB_ERR_INVALID;
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0)
        return TSDB_ERR_IO;
    char name[64];
    snprintf(name, sizeof name, "MANIFEST.%" PRIu64, epoch);
    uint8_t buf[64];
    memset(buf, 0, sizeof buf);
    put64le(buf + 0, SHLOCK_MAN_MAGIC);
    put64le(buf + 8, epoch);
    put64le(buf + 16, gen);
    put64le(buf + 56, xxh64(buf, 56, 0));
    int fd = openat(dfd, name, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) {
        close(dfd);
        return TSDB_ERR_IO;
    }
    int rc = (sh_pwrite_all(fd, buf, sizeof buf, 0) == 0 && tsdb_fdatasync(fd) == 0) ? 0 : TSDB_ERR_IO;
    close(fd);
    if (rc == 0 && tsdb_fsync(dfd) != 0)
        rc = TSDB_ERR_IO;
    close(dfd);
    return rc;
}

/* ---- Local <state-dir>/volumes.cache (M4, D36) ---- */

struct vcache_row {
    uint32_t vol;
    uint8_t uuid[16];
    uint64_t epoch;
};

static int vcache_load(const char *state_dir, struct vcache_row **rows_out, size_t *n_out)
{
    *rows_out = NULL;
    *n_out = 0;
    char path[4096];
    snprintf(path, sizeof path, "%s/volumes.cache", state_dir);
    FILE *f = fopen(path, "r");
    if (!f)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct vcache_row *rows = NULL;
    size_t n = 0, cap = 0;
    char line[256];
    while (fgets(line, sizeof line, f)) {
        unsigned vol = 0;
        char uhex[33] = {0};
        unsigned long long ep = 0;
        if (sscanf(line, "%u %32s %llu", &vol, uhex, &ep) != 3)
            continue;
        if (n == cap) {
            size_t ncap = cap ? cap * 2 : 16;
            struct vcache_row *nr = realloc(rows, ncap * sizeof *nr);
            if (!nr) {
                free(rows);
                fclose(f);
                return TSDB_ERR_NOMEM;
            }
            rows = nr;
            cap = ncap;
        }
        rows[n].vol = vol;
        rows[n].epoch = ep;
        memset(rows[n].uuid, 0, 16);
        for (int i = 0; i < 16 && uhex[i * 2] && uhex[i * 2 + 1]; i++) {
            unsigned b = 0;
            if (sscanf(uhex + i * 2, "%2x", &b) == 1)
                rows[n].uuid[i] = (uint8_t)b;
        }
        n++;
    }
    fclose(f);
    *rows_out = rows;
    *n_out = n;
    return 0;
}

int shlock_vcache_get(const char *state_dir, uint32_t vol, uint64_t *epoch_out)
{
    if (!state_dir || !epoch_out)
        return TSDB_ERR_INVALID;
    *epoch_out = 0;
    struct vcache_row *rows = NULL;
    size_t n = 0;
    int rc = vcache_load(state_dir, &rows, &n);
    if (rc != 0)
        return rc;
    for (size_t i = 0; i < n; i++) {
        if (rows[i].vol == vol && rows[i].epoch > *epoch_out)
            *epoch_out = rows[i].epoch;
    }
    free(rows);
    return 0;
}

int shlock_vcache_raise(const char *state_dir, uint32_t vol, const uint8_t uuid[16], uint64_t epoch)
{
    if (!state_dir || !state_dir[0])
        return TSDB_ERR_INVALID;
    struct vcache_row *rows = NULL;
    size_t n = 0;
    int rc = vcache_load(state_dir, &rows, &n);
    if (rc != 0)
        return rc;
    bool found = false;
    for (size_t i = 0; i < n; i++) {
        if (rows[i].vol == vol) {
            if (epoch > rows[i].epoch) {
                rows[i].epoch = epoch;
                memcpy(rows[i].uuid, uuid, 16);
            }
            found = true;
            break;
        }
    }
    if (!found) {
        struct vcache_row *nr = realloc(rows, (n + 1) * sizeof *nr);
        if (!nr) {
            free(rows);
            return TSDB_ERR_NOMEM;
        }
        rows = nr;
        rows[n].vol = vol;
        memcpy(rows[n].uuid, uuid, 16);
        rows[n].epoch = epoch;
        n++;
    }
    static atomic_uint_fast64_t vcache_seq;
    uint64_t seq = atomic_fetch_add_explicit(&vcache_seq, 1, memory_order_relaxed) + 1;
    char tmp[4096], dst[4096];
    snprintf(tmp, sizeof tmp, "%s/volumes.cache.tmp.%d.%" PRIu64, state_dir, (int)getpid(), seq);
    snprintf(dst, sizeof dst, "%s/volumes.cache", state_dir);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        free(rows);
        return TSDB_ERR_IO;
    }
    for (size_t i = 0; i < n; i++) {
        char line[128];
        char uhex[33];
        for (int b = 0; b < 16; b++)
            snprintf(uhex + b * 2, 3, "%02x", rows[i].uuid[b]);
        int len = snprintf(line, sizeof line, "%u %s %llu\n", rows[i].vol, uhex, (unsigned long long)rows[i].epoch);
        if (len < 0 || write(fd, line, (size_t)len) != len) {
            close(fd);
            unlink(tmp);
            free(rows);
            return TSDB_ERR_IO;
        }
    }
    int sync_ok = tsdb_fdatasync(fd) == 0;
    close(fd);
    free(rows);
    if (!sync_ok || rename(tmp, dst) != 0) {
        unlink(tmp);
        return TSDB_ERR_IO;
    }
    int dfd = open(state_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd >= 0) {
        (void)tsdb_fsync(dfd);
        close(dfd);
    }
    return 0;
}

/* ---- Directory preparation for shared-mode volumes (add & adopt) ---- */

int shlock_prepare_vol_dir(const char *path, uint32_t number, const uint8_t uuid[16], const uint8_t cluster_uuid[16])
{
    if (!path || path[0] != '/' || number == 0)
        return TSDB_ERR_INVALID;
    if (mkdir(path, 0755) != 0 && errno != EEXIST)
        return TSDB_ERR_IO;
    int dfd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0)
        return TSDB_ERR_IO;
    if (faccessat(dfd, "META", F_OK, 0) != 0) {
        char uhex[33], chex[33];
        for (int i = 0; i < 16; i++) {
            snprintf(uhex + i * 2, 3, "%02x", uuid[i]);
            snprintf(chex + i * 2, 3, "%02x", cluster_uuid[i]);
        }
        char meta[512];
        int n = snprintf(meta, sizeof meta,
                         "version=%d\npartition_ms=86400000\ngranule_rows=8192\npartition_classes=1\n"
                         "volume=%" PRIu32 "\nvolume_uuid=%s\ncluster=%s\nrequires=nfs-ha\n",
                         FORMAT_VERSION, number, uhex, chex);
        int fd = openat(dfd, "META.tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0 || write(fd, meta, (size_t)n) != n || tsdb_fdatasync(fd) != 0) {
            if (fd >= 0)
                close(fd);
            unlinkat(dfd, "META.tmp", 0);
            close(dfd);
            return TSDB_ERR_IO;
        }
        close(fd);
        if (renameat(dfd, "META.tmp", dfd, "META") != 0 || tsdb_fsync(dfd) != 0) {
            unlinkat(dfd, "META.tmp", 0);
            close(dfd);
            return TSDB_ERR_IO;
        }
    } else {
        /* SHOULD-FIX 5: verify existing META format version, volume number, and foreign cluster ownership
         * before mutating META with requires=nfs-ha. */
        int mfd = openat(dfd, "META", O_RDONLY | O_CLOEXEC);
        if (mfd < 0) {
            close(dfd);
            return TSDB_ERR_IO;
        }
        char mbuf[4096];
        ssize_t mn = read(mfd, mbuf, sizeof mbuf - 1);
        close(mfd);
        if (mn <= 0) {
            close(dfd);
            return TSDB_ERR_IO;
        }
        mbuf[mn] = '\0';
        const char *txt = mbuf;
        int ver = 0;
        long mvol = -1;
        char fclust[64] = {0};
        for (const char *l = txt; *l;) {
            const char *nl = strchr(l, '\n');
            size_t ll = nl ? (size_t)(nl - l) : strlen(l);
            if (ll > 8 && strncmp(l, "version=", 8) == 0)
                ver = atoi(l + 8);
            else if (ll > 7 && strncmp(l, "volume=", 7) == 0)
                mvol = strtol(l + 7, NULL, 10);
            else if (ll > 8 && strncmp(l, "cluster=", 8) == 0) {
                size_t cl = ll - 8 < sizeof fclust - 1 ? ll - 8 : sizeof fclust - 1;
                memcpy(fclust, l + 8, cl);
                fclust[cl] = '\0';
            }
            l = nl ? nl + 1 : l + ll;
        }
        char chex[33];
        for (int i = 0; i < 16; i++)
            snprintf(chex + i * 2, 3, "%02x", cluster_uuid[i]);
        if (ver != FORMAT_VERSION || (mvol >= 0 && (uint32_t)mvol != number) ||
            (fclust[0] && strcmp(fclust, chex) != 0)) {
            close(dfd);
            return TSDB_ERR_CORRUPT;
        }
        int mrc = meta_require(dfd, true, META_REQ_NFSHA);
        if (mrc != 0) {
            close(dfd);
            return mrc;
        }
    }
    bool need_fno = faccessat(dfd, "FNO", F_OK, 0) != 0;
    close(dfd);
    if (need_fno) {
        int frc = tsdb_cvol_fno_create(path);
        if (frc != 0)
            return frc;
    }
    return shlock_create(path, uuid);
}

/* ---- Engine jr_commit ledger integration & F1/F5/D7 fd locking/poisoning (M15) ---- */

int eng_shlock_attach(eng *db, struct shlock_grant *g)
{
    if (!db || !g)
        return TSDB_ERR_INVALID;
    /* Release the grant's probe chain_fd[] handles (taken during shlock_claim while LOCK is held)
     * so we can acquire F_OFD_SETLK directly on the engine's ACTUAL open file descriptions without
     * self-conflicting (OFD locks are per open file description). */
    pthread_mutex_lock(&g->mu);
    if (atomic_load_explicit(&g->fenced, memory_order_acquire)) {
        pthread_mutex_unlock(&g->mu);
        return TSDB_ERR_IO;
    }
    for (int i = 0; i < SHFD_COUNT; i++) {
        if (g->chain_fd[i] >= 0) {
            close(g->chain_fd[i]);
            g->chain_fd[i] = -1;
        }
    }
    pthread_mutex_unlock(&g->mu);
    /* F1: acquire OFD write locks directly on the engine's ACTUAL open file descriptions so NFS_LOCK_LOST
     * fences every append through db->series, db->states, db->ret_fd, db->cls_fd, db->fno_fd, db->lossy.fd, and db->wal_fd. */
    int fds[7] = {
        db->series.fd,
        db->states.fd,
        db->ret_fd >= 0 ? db->ret_fd : -1,
        db->cls_fd >= 0 ? db->cls_fd : -1,
        db->fno_fd >= 0 ? db->fno_fd : -1,
        db->lossy.fd >= 0 ? db->lossy.fd : -1,
        db->wal_fd >= 0 ? db->wal_fd : -1,
    };
    for (int i = 0; i < 7; i++) {
        if (fds[i] >= 0) {
            int lrc = sh_ofd_trylock(fds[i]);
            if (lrc != 0)
                return lrc;
        }
    }
    atomic_store_explicit(&db->shlock, g, memory_order_release);
    return 0;
}

void eng_shlock_detach(eng *db)
{
    if (!db)
        return;
    atomic_store_explicit(&db->shlock, NULL, memory_order_release);
}

void eng_shlock_abandon(eng *db, struct shlock_grant *g)
{
    /* L1(a) / F5 / D7 abort rule:
     * 1) Mark grant fenced (blocking new writes/reads) WITHOUT releasing <vol>/LOCK yet, and fail-stop + halt
     *    the engine (eng_halt joins flusher/walsync/mergers so no thread races on fds, and eng_hands_off is true).
     * 2) Poison ALL engine open fds via dup2(poison_fd, fd) BEFORE releasing <vol>/LOCK.
     * 3) Call shlock_abandon(g) LAST to release <vol>/LOCK! */
    if (g) {
        pthread_mutex_lock(&g->mu);
        atomic_store_explicit(&g->fenced, true, memory_order_release);
        atomic_fetch_add_explicit(&g->fence_gen, 1, memory_order_acq_rel);
        if (g->poison_fd < 0) {
            int pfd[2] = {-1, -1};
            if (pipe2(pfd, O_CLOEXEC | O_NONBLOCK) == 0) {
                if (pfd[1] >= 0)
                    close(pfd[1]);
                g->poison_fd = pfd[0];
            }
        }
        pthread_mutex_unlock(&g->mu);
    }
    if (db) {
        atomic_store(&db->halted, true);
        eng_fail(db, "shared-mode volume fenced", EIO);
        eng_halt(db);
    }
    if (db && g && g->poison_fd >= 0) {
        int pfd = g->poison_fd;
        if (db->wal_fd >= 0)
            (void)dup2(pfd, db->wal_fd);
        if (db->series.fd >= 0)
            (void)dup2(pfd, db->series.fd);
        if (db->states.fd >= 0)
            (void)dup2(pfd, db->states.fd);
        if (db->ret_fd >= 0)
            (void)dup2(pfd, db->ret_fd);
        if (db->cls_fd >= 0)
            (void)dup2(pfd, db->cls_fd);
        if (db->fno_fd >= 0)
            (void)dup2(pfd, db->fno_fd);
        if (db->lossy.fd >= 0)
            (void)dup2(pfd, db->lossy.fd);
        if (db->dirfd >= 0)
            (void)dup2(pfd, db->dirfd);
    }
    if (g)
        shlock_abandon(g);
}

void shlock_jr_commit_hook(eng *db, enum jr_kind kind, const void *arg)
{
    struct shlock_grant *g = db ? atomic_load_explicit(&db->shlock, memory_order_acquire) : NULL;
    if (!g)
        return;
    uint32_t lkind = 0;
    uint8_t payload[24];
    uint32_t plen = 0;
    memset(payload, 0, sizeof payload);
    switch (kind) {
    case JR_COMMIT:
        lkind = SHLED_COMMIT;
        put64le(payload, (uint64_t)atomic_load_explicit(&db->next_block, memory_order_relaxed));
        plen = 8;
        break;
    case JR_FLUSHED:
        lkind = SHLED_FLUSHED;
        put64le(payload, (uint64_t)atomic_load_explicit(&db->next_block, memory_order_relaxed));
        plen = 8;
        break;
    case JR_MERGE:
        lkind = SHLED_MERGE;
        put64le(payload, (uint64_t)atomic_load_explicit(&db->next_block, memory_order_relaxed));
        plen = 8;
        break;
    case JR_PURGE:
        lkind = SHLED_PURGE;
        plen = 0;
        break;
    case JR_DROP: {
        lkind = SHLED_DROP;
        int64_t ts = arg ? *(const int64_t *)arg : INT64_MIN;
        pthread_mutex_lock(&g->mu);
        uint64_t wg = ++g->wm_gen;
        if (ts > g->dropped_before)
            g->dropped_before = ts;
        put64le(payload + 0, wg);
        put64le(payload + 8, (uint64_t)ts);
        int rc = sh_ledger_append_locked(g, lkind, payload, 16);
        pthread_mutex_unlock(&g->mu);
        if (rc != 0)
            eng_fail(db, "shared-mode ledger DROP append failed", EIO);
        return;
    }
    case JR_RETENTION: {
        lkind = SHLED_RETENTION;
        uint32_t sid = arg ? *(const uint32_t *)arg : 0;
        put32le(payload, sid);
        plen = 4;
        break;
    }
    default:
        return;
    }
    if (shlock_ledger_append(g, lkind, payload, plen) != 0)
        eng_fail(db, "shared-mode ledger append failed", EIO);
}

static void sh_unescape_mount(const char *src, char *dst, size_t cap)
{
    size_t o = 0;
    for (size_t i = 0; src[i] && o + 1 < cap;) {
        if (src[i] == '\\' && src[i + 1] >= '0' && src[i + 1] <= '7' &&
            src[i + 2] >= '0' && src[i + 2] <= '7' && src[i + 3] >= '0' && src[i + 3] <= '7') {
            unsigned val = (unsigned)(src[i + 1] - '0') * 64u + (unsigned)(src[i + 2] - '0') * 8u +
                           (unsigned)(src[i + 3] - '0');
            dst[o++] = (char)(val & 0xffu);
            i += 4;
        } else {
            dst[o++] = src[i++];
        }
    }
    dst[o] = '\0';
}

int shlock_discover_nfs_mount(const char *path, const char *mountinfo_path, char *out, size_t outcap)
{
    if (!path || path[0] != '/' || !out || outcap < 2)
        return 0;
    FILE *f = fopen(mountinfo_path ? mountinfo_path : "/proc/self/mountinfo", "r");
    if (!f)
        return 0;
    char line[4096];
    size_t best_len = 0;
    char best[PATH_MAX] = {0};
    while (fgets(line, sizeof line, f)) {
        char *sep = strstr(line, " - ");
        if (!sep)
            continue;
        char *fstype = sep + 3;
        char *fsend = strchr(fstype, ' ');
        if (!fsend)
            continue;
        size_t fslen = (size_t)(fsend - fstype);
        if (!((fslen == 3 && memcmp(fstype, "nfs", 3) == 0) || (fslen == 4 && memcmp(fstype, "nfs4", 4) == 0)))
            continue;
        char *p = line;
        int field = 0;
        char *mp = NULL;
        while (p < sep) {
            while (p < sep && *p == ' ')
                p++;
            if (p >= sep)
                break;
            char *start = p;
            while (p < sep && *p != ' ')
                p++;
            if (++field == 5) {
                mp = start;
                *p = '\0';
                break;
            }
        }
        if (!mp)
            continue;
        char mpt[PATH_MAX];
        sh_unescape_mount(mp, mpt, sizeof mpt);
        size_t n = strlen(mpt);
        if (n > 0 && strncmp(path, mpt, n) == 0 && (path[n] == '\0' || path[n] == '/' || n == 1) && n > best_len) {
            best_len = n;
            snprintf(best, sizeof best, "%s", mpt);
        }
    }
    fclose(f);
    if (best_len == 0)
        return 0;
    snprintf(out, outcap, "%s", best);
    return 1;
}
