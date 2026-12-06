/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Store-and-forward offline write spool for the C client.
 *
 * On-disk format (little-endian, shared across the C, Rust, Python and Java clients):
 *   spool.lock               exclusive flock held while the spool is open
 *   cursor.spool             24 bytes: "TSDBCUR1" | acked_seq(u64) | 0(u32) | crc32c(u32)
 *   seg-<16-hex-id>.spool    16-byte header ("TSDBSPL1" | 0(u32) | crc32c(u32)) followed by frames:
 *     frame:  payload_len(u32) | crc32c(u32 over payload_len || payload) | payload
 *     payload:
 *       seq(u64) | value_type(u8) | flags(u8) | name_len(u16) | path_len(u16) | reserved(u16) | row_count(u32)
 *       series_name[name_len] | volume_path[path_len]
 *       timestamps[row_count * 8] | values[row_count * wire_width] | [valid[(row_count + 7) / 8]]
 *
 * Ordering invariant: on-disk segments always hold strictly older records than the in-memory ring.
 * Whenever the memory ring fills up (or close() runs), the entire memory ring is spilled to disk in
 * FIFO order; while disk is non-empty, new writes append straight to disk. Every record carries a
 * monotonic sequence number `seq`, so concurrent spilling, DropOldest eviction, and in-flight draining
 * stay consistent without holding the spool mutex across network I/O.
 */
#define _GNU_SOURCE

#include "tsdb_spool.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

#define SPOOL_SEG_MAGIC "TSDBSPL1"
#define SPOOL_CUR_MAGIC "TSDBCUR1"
#define SPOOL_SEG_HDR_LEN 16u
#define SPOOL_FRAME_HDR_LEN 8u
#define SPOOL_PAYLOAD_HDR_LEN 20u
#define SPOOL_CUR_LEN 24u
#define SPOOL_FLAG_VALID 0x01u
#define SPOOL_MAX_RECORD_PAYLOAD ((uint32_t)64 << 20)
#define SPOOL_MIN_SEG_BYTES ((uint64_t)4096)
#define SPOOL_AUTO_SEG_MIN ((uint64_t)64 << 10)
#define SPOOL_AUTO_SEG_MAX ((uint64_t)16 << 20)
#define SPOOL_COALESCE_RECORDS 64u
#define SPOOL_COALESCE_ROWS 65536u
#define SPOOL_COALESCE_BYTES ((size_t)4 << 20)
#define SPOOL_CURSOR_EVERY 64u

/* ------------------------------------------------------------------ LE helpers */

static inline uint16_t get_u16_le(const uint8_t *p)
{
    return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}

static inline uint32_t get_u32_le(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static inline uint64_t get_u64_le(const uint8_t *p)
{
    return (uint64_t)get_u32_le(p) | ((uint64_t)get_u32_le(p + 4) << 32);
}

static inline void put_u16_le(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)(v & 0xffu);
    p[1] = (uint8_t)((v >> 8) & 0xffu);
}

static inline void put_u32_le(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v & 0xffu);
    p[1] = (uint8_t)((v >> 8) & 0xffu);
    p[2] = (uint8_t)((v >> 16) & 0xffu);
    p[3] = (uint8_t)((v >> 24) & 0xffu);
}

static inline void put_u64_le(uint8_t *p, uint64_t v)
{
    put_u32_le(p, (uint32_t)(v & 0xffffffffu));
    put_u32_le(p + 4, (uint32_t)(v >> 32));
}

/* ------------------------------------------------------------------ CRC32C (Castagnoli) */

static uint32_t g_crc32c_tab[256];
static pthread_once_t g_crc32c_once = PTHREAD_ONCE_INIT;

static void crc32c_init_table(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int j = 0; j < 8; j++)
            c = (c & 1u) ? (0x82f63b78u ^ (c >> 1)) : (c >> 1);
        g_crc32c_tab[i] = c;
    }
}

static uint32_t crc32c_update(uint32_t crc, const uint8_t *buf, size_t len)
{
    pthread_once(&g_crc32c_once, crc32c_init_table);
    uint32_t c = crc ^ 0xffffffffu;
    for (size_t i = 0; i < len; i++)
        c = g_crc32c_tab[(c ^ buf[i]) & 0xffu] ^ (c >> 8);
    return c ^ 0xffffffffu;
}

static uint32_t crc32c_compute(const uint8_t *buf, size_t len)
{
    return crc32c_update(0, buf, len);
}

static uint32_t frame_crc32c(uint32_t payload_len, const uint8_t *payload)
{
    uint8_t len_le[4];
    put_u32_le(len_le, payload_len);
    uint32_t c = crc32c_update(0, len_le, 4);
    return crc32c_update(c, payload, payload_len);
}

/* ------------------------------------------------------------------ time & fs helpers */

static int64_t mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void add_ms_cond(struct timespec *ts, int64_t ms)
{
#ifndef __APPLE__
    clock_gettime(CLOCK_MONOTONIC, ts);
#else
    clock_gettime(CLOCK_REALTIME, ts);
#endif
    ts->tv_sec += (time_t)(ms / 1000);
    ts->tv_nsec += (long)((ms % 1000) * 1000000L);
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec += 1;
        ts->tv_nsec -= 1000000000L;
    }
}

static void init_timed_cond(pthread_cond_t *cv)
{
#ifndef __APPLE__
    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(cv, &attr);
    pthread_condattr_destroy(&attr);
#else
    pthread_cond_init(cv, NULL);
#endif
}

/* Process-local (dev, ino) lock table used only when F_OFD_SETLK is unavailable (e.g. macOS) so two
 * opens in the same process still fail with TSDB_ERR_LOCKED while POSIX F_SETLK interoperates across
 * processes (including Java's FileChannel.tryLock). */
typedef struct local_lock_node {
    dev_t dev;
    ino_t ino;
    struct local_lock_node *next;
} local_lock_node;

static pthread_mutex_t g_local_lock_mu = PTHREAD_MUTEX_INITIALIZER;
static local_lock_node *g_local_locks;

static int acquire_local_lock(dev_t dev, ino_t ino)
{
    pthread_mutex_lock(&g_local_lock_mu);
    for (local_lock_node *n = g_local_locks; n; n = n->next) {
        if (n->dev == dev && n->ino == ino) {
            pthread_mutex_unlock(&g_local_lock_mu);
            return TSDB_ERR_LOCKED;
        }
    }
    local_lock_node *n = malloc(sizeof *n);
    if (!n) {
        pthread_mutex_unlock(&g_local_lock_mu);
        return TSDB_ERR_NOMEM;
    }
    n->dev = dev;
    n->ino = ino;
    n->next = g_local_locks;
    g_local_locks = n;
    pthread_mutex_unlock(&g_local_lock_mu);
    return 0;
}

static void release_local_lock(dev_t dev, ino_t ino)
{
    pthread_mutex_lock(&g_local_lock_mu);
    local_lock_node **pp = &g_local_locks;
    while (*pp) {
        if ((*pp)->dev == dev && (*pp)->ino == ino) {
            local_lock_node *dead = *pp;
            *pp = dead->next;
            free(dead);
            break;
        }
        pp = &(*pp)->next;
    }
    pthread_mutex_unlock(&g_local_lock_mu);
}

static int acquire_dir_lock(int fd, bool *used_local_out, dev_t *dev_out, ino_t *ino_out)
{
    *used_local_out = false;
    struct flock fl;
    memset(&fl, 0, sizeof fl);
    fl.l_type = F_WRLCK;
    fl.l_whence = SEEK_SET;
    fl.l_start = 0;
    fl.l_len = 0;

#ifdef F_OFD_SETLK
    if (fcntl(fd, F_OFD_SETLK, &fl) == 0)
        return 0;
    if (errno == EACCES || errno == EAGAIN)
        return TSDB_ERR_LOCKED;
    if (errno != EINVAL)
        return TSDB_ERR_IO;
#endif
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    int lrc = acquire_local_lock(st.st_dev, st.st_ino);
    if (lrc != 0)
        return lrc;
    if (fcntl(fd, F_SETLK, &fl) != 0) {
        int e = errno;
        release_local_lock(st.st_dev, st.st_ino);
        return (e == EACCES || e == EAGAIN) ? TSDB_ERR_LOCKED : TSDB_ERR_IO;
    }
    *used_local_out = true;
    *dev_out = st.st_dev;
    *ino_out = st.st_ino;
    return 0;
}

static void truncate_quiet(int fd, uint64_t off)
{
    if (ftruncate(fd, (off_t)off) != 0) {
        /* best-effort tail truncation */
    }
}

static void wipe_str(char *s)
{
    if (!s)
        return;
    volatile char *p = s;
    while (*p)
        *p++ = 0;
}

static int mkdir_p(const char *path)
{
    if (!path || !*path)
        return TSDB_ERR_INVALID;
    size_t len = strlen(path);
    char *tmp = malloc(len + 1);
    if (!tmp)
        return TSDB_ERR_NOMEM;
    memcpy(tmp, path, len + 1);
    while (len > 1 && tmp[len - 1] == '/')
        tmp[--len] = '\0';

    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
                free(tmp);
                return TSDB_ERR_IO;
            }
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) {
        free(tmp);
        return TSDB_ERR_IO;
    }
    struct stat st;
    if (stat(tmp, &st) != 0 || !S_ISDIR(st.st_mode)) {
        free(tmp);
        return TSDB_ERR_IO;
    }
    free(tmp);
    return 0;
}

static int fsync_dir(const char *dir)
{
    int fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = fsync(fd);
    close(fd);
    return rc == 0 ? 0 : TSDB_ERR_IO;
}

static int pread_full(int fd, void *buf, size_t n, uint64_t off, size_t *got)
{
    uint8_t *p = buf;
    size_t total = 0;
    while (total < n) {
        ssize_t r = pread(fd, p + total, n - total, (off_t)(off + total));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            if (got)
                *got = total;
            return TSDB_ERR_IO;
        }
        if (r == 0)
            break;
        total += (size_t)r;
    }
    if (got)
        *got = total;
    return 0;
}

static int pwrite_full(int fd, const void *buf, size_t n, uint64_t off)
{
    const uint8_t *p = buf;
    size_t total = 0;
    while (total < n) {
        ssize_t w = pwrite(fd, p + total, n - total, (off_t)(off + total));
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        total += (size_t)w;
    }
    return 0;
}

static size_t value_wire_width(tsdb_type t)
{
    switch (t) {
    case TSDB_FLOAT32:
    case TSDB_STATE:
        return 4;
    case TSDB_FLOAT64:
    case TSDB_INT64:
        return 8;
    case TSDB_BOOL:
        return 1;
    }
    return 0;
}

static bool valid_value_type(uint8_t t)
{
    return t <= (uint8_t)TSDB_STATE;
}

/* ------------------------------------------------------------------ record encoding / decoding */

typedef struct parsed_rec {
    uint64_t seq;
    tsdb_type type;
    uint8_t flags;
    uint16_t name_len;
    uint16_t path_len;
    uint32_t row_count;
    const uint8_t *name;
    const uint8_t *path;
    const uint8_t *ts_le;
    const uint8_t *vals_le;
    const uint8_t *valid; /* NULL if no bitmap */
} parsed_rec;

static bool parse_payload(const uint8_t *payload, uint32_t payload_len, parsed_rec *out)
{
    if (payload_len < SPOOL_PAYLOAD_HDR_LEN)
        return false;
    uint64_t seq = get_u64_le(payload);
    uint8_t vt = payload[8];
    uint8_t flags = payload[9];
    uint16_t name_len = get_u16_le(payload + 10);
    uint16_t path_len = get_u16_le(payload + 12);
    uint16_t reserved = get_u16_le(payload + 14);
    uint32_t row_count = get_u32_le(payload + 16);

    if (seq == 0 || !valid_value_type(vt) || (flags & ~SPOOL_FLAG_VALID) != 0 || reserved != 0 || name_len == 0 ||
        row_count == 0)
        return false;

    size_t w = value_wire_width((tsdb_type)vt);
    uint64_t ts_bytes = (uint64_t)row_count * 8u;
    uint64_t val_bytes = (uint64_t)row_count * (uint64_t)w;
    uint64_t valid_bytes = (flags & SPOOL_FLAG_VALID) ? (((uint64_t)row_count + 7u) / 8u) : 0u;
    uint64_t need = (uint64_t)SPOOL_PAYLOAD_HDR_LEN + name_len + path_len + ts_bytes + val_bytes + valid_bytes;
    if (need != (uint64_t)payload_len)
        return false;

    const uint8_t *name = payload + SPOOL_PAYLOAD_HDR_LEN;
    if (memchr(name, 0, name_len) != NULL)
        return false;
    const uint8_t *path = name + name_len;
    if (path_len > 0 && memchr(path, 0, path_len) != NULL)
        return false;

    if (out) {
        out->seq = seq;
        out->type = (tsdb_type)vt;
        out->flags = flags;
        out->name_len = name_len;
        out->path_len = path_len;
        out->row_count = row_count;
        out->name = name;
        out->path = path;
        out->ts_le = path + path_len;
        out->vals_le = out->ts_le + ts_bytes;
        out->valid = (flags & SPOOL_FLAG_VALID) ? (out->vals_le + val_bytes) : NULL;
    }
    return true;
}

/* Encodes a frame with seq=0 placeholder; seq and CRC32C are stamped once seq is assigned under s->mu. */
static int encode_frame_unseq(const char *series, size_t name_len, const char *path, size_t path_len,
                              const int64_t *ts, const tsdb_values *values, size_t n, uint8_t **frame_out,
                              uint32_t *frame_len_out)
{
    size_t w = value_wire_width(values->type);
    if (w == 0)
        return TSDB_ERR_INVALID;
    if (n > UINT32_MAX)
        return TSDB_ERR_INVALID;
    uint8_t flags = values->valid ? SPOOL_FLAG_VALID : 0;
    uint64_t ts_bytes = (uint64_t)n * 8u;
    uint64_t val_bytes = (uint64_t)n * (uint64_t)w;
    uint64_t valid_bytes = values->valid ? (((uint64_t)n + 7u) / 8u) : 0u;
    uint64_t payload_len = (uint64_t)SPOOL_PAYLOAD_HDR_LEN + name_len + path_len + ts_bytes + val_bytes + valid_bytes;
    if (payload_len > SPOOL_MAX_RECORD_PAYLOAD)
        return TSDB_ERR_INVALID;

    uint32_t flen = (uint32_t)(SPOOL_FRAME_HDR_LEN + payload_len);
    uint8_t *buf = malloc(flen);
    if (!buf)
        return TSDB_ERR_NOMEM;

    put_u32_le(buf, (uint32_t)payload_len);
    put_u32_le(buf + 4, 0); /* crc32c stamped with seq */

    uint8_t *p = buf + SPOOL_FRAME_HDR_LEN;
    put_u64_le(p, 0); /* seq stamped under lock */
    p[8] = (uint8_t)values->type;
    p[9] = flags;
    put_u16_le(p + 10, (uint16_t)name_len);
    put_u16_le(p + 12, (uint16_t)path_len);
    put_u16_le(p + 14, 0);
    put_u32_le(p + 16, (uint32_t)n);
    p += SPOOL_PAYLOAD_HDR_LEN;

    memcpy(p, series, name_len);
    p += name_len;
    if (path_len > 0) {
        memcpy(p, path, path_len);
        p += path_len;
    }
    for (size_t i = 0; i < n; i++) {
        put_u64_le(p, (uint64_t)ts[i]);
        p += 8;
    }
    switch (values->type) {
    case TSDB_FLOAT32: {
        const float *fv = values->values;
        for (size_t i = 0; i < n; i++) {
            uint32_t bits;
            memcpy(&bits, &fv[i], 4);
            put_u32_le(p, bits);
            p += 4;
        }
        break;
    }
    case TSDB_FLOAT64: {
        const double *dv = values->values;
        for (size_t i = 0; i < n; i++) {
            uint64_t bits;
            memcpy(&bits, &dv[i], 8);
            put_u64_le(p, bits);
            p += 8;
        }
        break;
    }
    case TSDB_INT64: {
        const int64_t *iv = values->values;
        for (size_t i = 0; i < n; i++) {
            put_u64_le(p, (uint64_t)iv[i]);
            p += 8;
        }
        break;
    }
    case TSDB_BOOL: {
        const uint8_t *bv = values->values;
        for (size_t i = 0; i < n; i++)
            *p++ = bv[i] ? 1u : 0u;
        break;
    }
    case TSDB_STATE: {
        const uint32_t *sv = values->values;
        for (size_t i = 0; i < n; i++) {
            put_u32_le(p, sv[i]);
            p += 4;
        }
        break;
    }
    }
    if (values->valid) {
        memcpy(p, values->valid, (size_t)valid_bytes);
        /* mask trailing unused bits in the last byte for canonical framing */
        unsigned rem = (unsigned)(n & 7u);
        if (rem != 0)
            p[valid_bytes - 1] &= (uint8_t)((1u << rem) - 1u);
    }

    *frame_out = buf;
    *frame_len_out = flen;
    return 0;
}

static void stamp_frame_seq(uint8_t *frame, uint32_t frame_len, uint64_t seq)
{
    uint32_t payload_len = frame_len - SPOOL_FRAME_HDR_LEN;
    put_u64_le(frame + SPOOL_FRAME_HDR_LEN, seq);
    uint32_t crc = frame_crc32c(payload_len, frame + SPOOL_FRAME_HDR_LEN);
    put_u32_le(frame + 4, crc);
}

/* ------------------------------------------------------------------ data structures */

typedef struct mem_rec {
    uint64_t seq;
    uint8_t *frame;
    uint32_t frame_len;
} mem_rec;

typedef struct disk_seg {
    uint64_t id;
    uint64_t read_off;
    uint64_t write_off;
    uint64_t records;
} disk_seg;

typedef struct sid_entry {
    char *name;
    char *path;
    tsdb_type type;
    tsdb_sid sid;
    struct sid_entry *next;
} sid_entry;

#define SID_BUCKETS 128

typedef struct sid_cache {
    sid_entry *buckets[SID_BUCKETS];
} sid_cache;

struct tsdbc_spool {
    char *nodes;
    char *spool_dir;
    int lock_fd;
    bool lock_used_local;
    dev_t lock_dev;
    ino_t lock_ino;

    /* Owned copy of connect options */
    char *opt_user;
    char *opt_password;
    char *opt_password_file;
    char *opt_rdma_dev;
    tsdbc_options conn_opts;

    /* Policy & tuning */
    uint64_t max_bytes;
    uint64_t mem_limit;
    uint64_t segment_bytes;
    int full_policy;
    int fsync_writes;
    int initial_backoff_ms;
    int max_backoff_ms;
    int retry_budget_ms;
    int compression;

    /* Synchronized queue & state (all fields below protected by mu) */
    pthread_mutex_t mu;
    pthread_cond_t drain_cv;
    pthread_cond_t space_cv;
    pthread_cond_t flush_cv;
    pthread_cond_t waiters_cv;

    bool closed;
    bool flush_nudge;
    size_t active_waiters;

    /* In-memory ring */
    mem_rec *ring;
    size_t ring_head;
    size_t ring_count;
    size_t ring_cap;
    uint64_t mem_bytes;

    /* On-disk segments (oldest at segs[0], active writer at segs[nsegs - 1]) */
    disk_seg *segs;
    size_t nsegs;
    size_t seg_cap;
    int read_fd;  /* fd for segs[0] when nsegs > 1 (or -1 if lazy) */
    int write_fd; /* fd for segs[nsegs - 1] when nsegs > 0 */
    uint64_t disk_bytes;
    uint64_t next_seg_id;

    /* Sequences & cursor */
    uint64_t next_seq;
    uint64_t acked_seq;
    uint64_t persisted_acked_seq;
    uint64_t acks_since_cursor;
    bool cursor_dirty;

    /* Stats */
    uint64_t queued_records;
    uint64_t drained_records;
    uint64_t drained_bytes;
    uint64_t dropped_records;
    uint64_t dropped_bytes;
    uint64_t rejected_records;
    uint64_t corrupt_frames;
    uint64_t reconnects;
    int connected;
    int last_error;

    pthread_t drainer;
    bool drainer_started;
};

/* ------------------------------------------------------------------ sid_cache */

static uint64_t fnv1a_bytes(uint64_t h, const void *p, size_t n)
{
    const uint8_t *b = p;
    for (size_t i = 0; i < n; i++) {
        h ^= b[i];
        h *= 1099511628211ull;
    }
    return h;
}

static size_t sid_hash(const char *name, size_t nlen, tsdb_type type, const char *path, size_t plen)
{
    uint64_t h = 14695981039346656037ull;
    h = fnv1a_bytes(h, name, nlen);
    uint8_t t = (uint8_t)type;
    h = fnv1a_bytes(h, &t, 1);
    h = fnv1a_bytes(h, path, plen);
    return (size_t)(h & (SID_BUCKETS - 1));
}

static bool sid_cache_get(const sid_cache *c, const char *name, size_t nlen, tsdb_type type, const char *path,
                          size_t plen, tsdb_sid *out)
{
    size_t b = sid_hash(name, nlen, type, path, plen);
    for (const sid_entry *e = c->buckets[b]; e; e = e->next) {
        if (e->type == type && strlen(e->name) == nlen && memcmp(e->name, name, nlen) == 0 &&
            strlen(e->path) == plen && (plen == 0 || memcmp(e->path, path, plen) == 0)) {
            *out = e->sid;
            return true;
        }
    }
    return false;
}

static void sid_cache_put(sid_cache *c, const char *name, size_t nlen, tsdb_type type, const char *path, size_t plen,
                          tsdb_sid sid)
{
    size_t b = sid_hash(name, nlen, type, path, plen);
    for (sid_entry *e = c->buckets[b]; e; e = e->next) {
        if (e->type == type && strlen(e->name) == nlen && memcmp(e->name, name, nlen) == 0 &&
            strlen(e->path) == plen && (plen == 0 || memcmp(e->path, path, plen) == 0)) {
            e->sid = sid;
            return;
        }
    }
    sid_entry *e = calloc(1, sizeof *e);
    if (!e)
        return;
    e->name = malloc(nlen + 1);
    e->path = malloc(plen + 1);
    if (!e->name || !e->path) {
        free(e->name);
        free(e->path);
        free(e);
        return;
    }
    memcpy(e->name, name, nlen);
    e->name[nlen] = '\0';
    if (plen > 0)
        memcpy(e->path, path, plen);
    e->path[plen] = '\0';
    e->type = type;
    e->sid = sid;
    e->next = c->buckets[b];
    c->buckets[b] = e;
}

static void sid_cache_clear(sid_cache *c)
{
    for (size_t i = 0; i < SID_BUCKETS; i++) {
        sid_entry *e = c->buckets[i];
        while (e) {
            sid_entry *nx = e->next;
            free(e->name);
            free(e->path);
            free(e);
            e = nx;
        }
        c->buckets[i] = NULL;
    }
}

/* ------------------------------------------------------------------ disk segment helpers */

static void seg_path(const tsdbc_spool *s, uint64_t id, char *buf, size_t cap)
{
    snprintf(buf, cap, "%s/seg-%016llx.spool", s->spool_dir, (unsigned long long)id);
}

static bool parse_seg_filename(const char *name, uint64_t *id_out)
{
    /* Exact form: "seg-" + 16 lowercase hex digits + ".spool" (length 26) */
    if (strlen(name) != 26)
        return false;
    if (memcmp(name, "seg-", 4) != 0 || memcmp(name + 20, ".spool", 6) != 0)
        return false;
    uint64_t id = 0;
    for (int i = 0; i < 16; i++) {
        char c = name[4 + i];
        unsigned d;
        if (c >= '0' && c <= '9')
            d = (unsigned)(c - '0');
        else if (c >= 'a' && c <= 'f')
            d = (unsigned)(c - 'a' + 10);
        else
            return false;
        id = (id << 4) | d;
    }
    if (id == 0)
        return false;
    *id_out = id;
    return true;
}

static int cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static int write_cursor_file(const tsdbc_spool *s, uint64_t acked_seq)
{
    char tmp_path[PATH_MAX];
    char cur_path[PATH_MAX];
    if (snprintf(tmp_path, sizeof tmp_path, "%s/cursor.spool.tmp", s->spool_dir) >= (int)sizeof tmp_path ||
        snprintf(cur_path, sizeof cur_path, "%s/cursor.spool", s->spool_dir) >= (int)sizeof cur_path)
        return TSDB_ERR_INVALID;

    uint8_t buf[SPOOL_CUR_LEN];
    memcpy(buf, SPOOL_CUR_MAGIC, 8);
    put_u64_le(buf + 8, acked_seq);
    put_u32_le(buf + 16, 0);
    put_u32_le(buf + 20, crc32c_compute(buf, 20));

    int fd = open(tmp_path, O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = pwrite_full(fd, buf, sizeof buf, 0);
    if (rc == 0 && fsync(fd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    if (rc != 0) {
        unlink(tmp_path);
        return rc;
    }
    if (rename(tmp_path, cur_path) != 0) {
        unlink(tmp_path);
        return TSDB_ERR_IO;
    }
    (void)fsync_dir(s->spool_dir);
    return 0;
}

static uint64_t read_cursor_file(const tsdbc_spool *s)
{
    char cur_path[PATH_MAX];
    if (snprintf(cur_path, sizeof cur_path, "%s/cursor.spool", s->spool_dir) >= (int)sizeof cur_path)
        return 0;
    int fd = open(cur_path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    uint8_t buf[SPOOL_CUR_LEN];
    size_t got = 0;
    int rc = pread_full(fd, buf, sizeof buf, 0, &got);
    close(fd);
    if (rc != 0 || got != sizeof buf)
        return 0;
    if (memcmp(buf, SPOOL_CUR_MAGIC, 8) != 0)
        return 0;
    if (get_u32_le(buf + 16) != 0)
        return 0;
    if (get_u32_le(buf + 20) != crc32c_compute(buf, 20))
        return 0;
    return get_u64_le(buf + 8);
}

static int ensure_read_fd_locked(tsdbc_spool *s)
{
    if (s->nsegs == 0)
        return -1;
    if (s->nsegs == 1)
        return s->write_fd;
    if (s->read_fd >= 0)
        return s->read_fd;
    char p[PATH_MAX];
    seg_path(s, s->segs[0].id, p, sizeof p);
    s->read_fd = open(p, O_RDONLY | O_CLOEXEC);
    return s->read_fd;
}

static int create_new_segment_locked(tsdbc_spool *s)
{
    if (s->nsegs == s->seg_cap) {
        size_t ncap = s->seg_cap ? s->seg_cap * 2 : 8;
        disk_seg *ns = realloc(s->segs, ncap * sizeof *ns);
        if (!ns)
            return TSDB_ERR_NOMEM;
        s->segs = ns;
        s->seg_cap = ncap;
    }

    /* Create and initialize the new segment BEFORE closing the current write_fd so a failure
     * (e.g. ENOSPC) leaves the existing active segment handle intact and usable. */
    uint64_t id = s->next_seg_id;
    char p[PATH_MAX];
    seg_path(s, id, p, sizeof p);
    int fd = open(p, O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;

    uint8_t hdr[SPOOL_SEG_HDR_LEN];
    memcpy(hdr, SPOOL_SEG_MAGIC, 8);
    put_u32_le(hdr + 8, 0);
    put_u32_le(hdr + 12, crc32c_compute(hdr, 12));
    int rc = pwrite_full(fd, hdr, sizeof hdr, 0);
    if (rc == 0 && s->fsync_writes && fsync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        close(fd);
        unlink(p);
        return rc;
    }
    if (s->fsync_writes)
        (void)fsync_dir(s->spool_dir);

    /* New segment is ready: flush and close previous write segment, then publish the new one. */
    if (s->write_fd >= 0) {
        (void)fsync(s->write_fd);
        close(s->write_fd);
    }
    s->next_seg_id = id + 1;
    disk_seg *seg = &s->segs[s->nsegs++];
    seg->id = id;
    seg->read_off = SPOOL_SEG_HDR_LEN;
    seg->write_off = SPOOL_SEG_HDR_LEN;
    seg->records = 0;
    s->write_fd = fd;
    return 0;
}

static void unlink_oldest_segment_locked(tsdbc_spool *s)
{
    if (s->nsegs == 0)
        return;
    uint64_t id = s->segs[0].id;
    if (s->read_fd >= 0) {
        close(s->read_fd);
        s->read_fd = -1;
    }
    if (s->nsegs == 1 && s->write_fd >= 0) {
        close(s->write_fd);
        s->write_fd = -1;
    }
    char p[PATH_MAX];
    seg_path(s, id, p, sizeof p);
    unlink(p);
    if (s->nsegs > 1)
        memmove(&s->segs[0], &s->segs[1], (s->nsegs - 1) * sizeof *s->segs);
    s->nsegs--;
}

static int append_frame_to_disk_locked(tsdbc_spool *s, const uint8_t *frame, uint32_t frame_len)
{
    if (s->nsegs == 0) {
        int rc = create_new_segment_locked(s);
        if (rc != 0)
            return rc;
    } else {
        disk_seg *cur = &s->segs[s->nsegs - 1];
        if (cur->records > 0 && cur->write_off + frame_len > s->segment_bytes) {
            int rc = create_new_segment_locked(s);
            if (rc != 0)
                return rc;
        }
    }
    disk_seg *cur = &s->segs[s->nsegs - 1];
    int rc = pwrite_full(s->write_fd, frame, frame_len, cur->write_off);
    if (rc == 0 && s->fsync_writes && fsync(s->write_fd) != 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        truncate_quiet(s->write_fd, cur->write_off);
        return rc;
    }
    cur->write_off += frame_len;
    cur->records += 1;
    s->disk_bytes += frame_len;
    return 0;
}

/* ------------------------------------------------------------------ memory ring helpers */

static int ring_push_locked(tsdbc_spool *s, uint64_t seq, uint8_t *frame, uint32_t frame_len)
{
    if (s->ring_count == s->ring_cap) {
        size_t ncap = s->ring_cap ? s->ring_cap * 2 : 64;
        mem_rec *nr = malloc(ncap * sizeof *nr);
        if (!nr)
            return TSDB_ERR_NOMEM;
        for (size_t i = 0; i < s->ring_count; i++)
            nr[i] = s->ring[(s->ring_head + i) % s->ring_cap];
        free(s->ring);
        s->ring = nr;
        s->ring_head = 0;
        s->ring_cap = ncap;
    }
    size_t tail = (s->ring_head + s->ring_count) % s->ring_cap;
    s->ring[tail].seq = seq;
    s->ring[tail].frame = frame;
    s->ring[tail].frame_len = frame_len;
    s->ring_count++;
    s->mem_bytes += frame_len;
    return 0;
}

static void ring_pop_head_locked(tsdbc_spool *s)
{
    if (s->ring_count == 0)
        return;
    mem_rec *r = &s->ring[s->ring_head];
    s->mem_bytes -= r->frame_len;
    free(r->frame);
    r->frame = NULL;
    s->ring_head = (s->ring_head + 1) % s->ring_cap;
    s->ring_count--;
}

/* Spills all records in the memory ring to disk in FIFO order. */
static int spill_ring_to_disk_locked(tsdbc_spool *s, bool force_fsync)
{
    while (s->ring_count > 0) {
        mem_rec *r = &s->ring[s->ring_head];
        int rc = append_frame_to_disk_locked(s, r->frame, r->frame_len);
        if (rc != 0)
            return rc;
        ring_pop_head_locked(s);
    }
    if (force_fsync && s->write_fd >= 0) {
        if (fsync(s->write_fd) != 0)
            return TSDB_ERR_IO;
        (void)fsync_dir(s->spool_dir);
    }
    return 0;
}

/* ------------------------------------------------------------------ DropOldest eviction */

static uint64_t queued_bytes_locked(const tsdbc_spool *s)
{
    return s->mem_bytes + s->disk_bytes;
}

/* Evicts oldest queued records (from disk first, then memory ring) until at least `need` bytes are freed. */
static int evict_oldest_locked(tsdbc_spool *s, uint64_t need)
{
    uint64_t freed = 0;
    while (freed < need && s->nsegs > 0) {
        disk_seg *seg = &s->segs[0];
        uint64_t seg_rem = seg->write_off - seg->read_off;
        if (seg_rem == 0 || seg->records == 0) {
            unlink_oldest_segment_locked(s);
            continue;
        }
        /* Fast O(1) whole-segment drop when the entire segment needs to go */
        if (seg_rem <= need - freed) {
            s->disk_bytes -= seg_rem;
            s->queued_records -= seg->records;
            s->dropped_records += seg->records;
            s->dropped_bytes += seg_rem;
            freed += seg_rem;
            unlink_oldest_segment_locked(s);
            continue;
        }
        /* Otherwise advance frame-by-frame inside segs[0] so we drop the minimum necessary */
        int fd = ensure_read_fd_locked(s);
        if (fd < 0)
            return TSDB_ERR_IO;
        uint8_t hdr16[SPOOL_FRAME_HDR_LEN + 8];
        size_t got = 0;
        int rc = pread_full(fd, hdr16, sizeof hdr16, seg->read_off, &got);
        if (rc != 0 || got != sizeof hdr16) {
            /* Unexpected short read: drop the rest of this segment */
            s->disk_bytes -= seg_rem;
            s->queued_records -= seg->records;
            s->dropped_records += seg->records;
            s->dropped_bytes += seg_rem;
            freed += seg_rem;
            unlink_oldest_segment_locked(s);
            continue;
        }
        uint32_t plen = get_u32_le(hdr16);
        uint64_t rseq = get_u64_le(hdr16 + SPOOL_FRAME_HDR_LEN);
        uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        if (flen > seg_rem)
            flen = seg_rem;
        seg->read_off += flen;
        seg->records -= 1;
        s->disk_bytes -= flen;
        s->queued_records -= 1;
        s->dropped_records += 1;
        s->dropped_bytes += flen;
        if (rseq > s->acked_seq) {
            s->acked_seq = rseq;
            s->cursor_dirty = true;
        }
        freed += flen;
        if (seg->read_off >= seg->write_off || seg->records == 0)
            unlink_oldest_segment_locked(s);
    }

    while (freed < need && s->ring_count > 0) {
        uint64_t rseq = s->ring[s->ring_head].seq;
        uint32_t flen = s->ring[s->ring_head].frame_len;
        ring_pop_head_locked(s);
        s->queued_records -= 1;
        s->dropped_records += 1;
        s->dropped_bytes += flen;
        if (rseq > s->acked_seq) {
            s->acked_seq = rseq;
            s->cursor_dirty = true;
        }
        freed += flen;
    }

    if (freed > 0) {
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
    return 0;
}

/* ------------------------------------------------------------------ drainer batching & acking */

typedef struct peek_rec {
    uint64_t seq;
    uint8_t *payload;
    uint32_t payload_len;
    parsed_rec parsed;
} peek_rec;

static void free_peek_recs(peek_rec *recs, size_t n)
{
    for (size_t i = 0; i < n; i++)
        free(recs[i].payload);
}

static bool same_series_key(const parsed_rec *a, const parsed_rec *b)
{
    return a->type == b->type && a->name_len == b->name_len && a->path_len == b->path_len &&
           memcmp(a->name, b->name, a->name_len) == 0 &&
           (a->path_len == 0 || memcmp(a->path, b->path, a->path_len) == 0);
}

/* Peeks 1..SPOOL_COALESCE_RECORDS consecutive records sharing the head's (name, type, path).
 * Caller holds s->mu. Does NOT remove records from the queue. */
static int peek_batch_locked(tsdbc_spool *s, peek_rec *out, size_t *nout)
{
    *nout = 0;
    size_t count = 0;
    uint64_t total_rows = 0;
    size_t total_bytes = 0;

    while (s->nsegs > 0 && (s->segs[0].records == 0 || s->segs[0].read_off >= s->segs[0].write_off))
        unlink_oldest_segment_locked(s);

    if (s->nsegs > 0) {
        int fd = ensure_read_fd_locked(s);
        if (fd < 0)
            return TSDB_ERR_IO;
        disk_seg *seg = &s->segs[0];
        uint64_t off = seg->read_off;
        while (off < seg->write_off && count < SPOOL_COALESCE_RECORDS) {
            uint8_t fhdr[SPOOL_FRAME_HDR_LEN];
            size_t got = 0;
            int rc = pread_full(fd, fhdr, sizeof fhdr, off, &got);
            if (rc != 0 || got != sizeof fhdr)
                return count > 0 ? 0 : TSDB_ERR_IO;
            uint32_t plen = get_u32_le(fhdr);
            uint32_t want_crc = get_u32_le(fhdr + 4);
            if (plen < SPOOL_PAYLOAD_HDR_LEN || plen > SPOOL_MAX_RECORD_PAYLOAD ||
                off + SPOOL_FRAME_HDR_LEN + plen > seg->write_off)
                return count > 0 ? 0 : TSDB_ERR_CORRUPT;

            if (count > 0 && total_bytes + plen > SPOOL_COALESCE_BYTES)
                break;

            uint8_t *payload = malloc(plen);
            if (!payload)
                return count > 0 ? 0 : TSDB_ERR_NOMEM;
            rc = pread_full(fd, payload, plen, off + SPOOL_FRAME_HDR_LEN, &got);
            if (rc != 0 || got != plen) {
                free(payload);
                return count > 0 ? 0 : TSDB_ERR_IO;
            }
            parsed_rec pr;
            if (frame_crc32c(plen, payload) != want_crc || !parse_payload(payload, plen, &pr)) {
                free(payload);
                return count > 0 ? 0 : TSDB_ERR_CORRUPT;
            }
            if (count > 0 && (!same_series_key(&out[0].parsed, &pr) || total_rows + pr.row_count > SPOOL_COALESCE_ROWS)) {
                free(payload);
                break;
            }
            out[count].seq = pr.seq;
            out[count].payload = payload;
            out[count].payload_len = plen;
            out[count].parsed = pr;
            count++;
            total_rows += pr.row_count;
            total_bytes += plen;
            off += (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        }
    } else if (s->ring_count > 0) {
        for (size_t i = 0; i < s->ring_count && count < SPOOL_COALESCE_RECORDS; i++) {
            const mem_rec *mr = &s->ring[(s->ring_head + i) % s->ring_cap];
            uint32_t plen = mr->frame_len - SPOOL_FRAME_HDR_LEN;
            if (count > 0 && total_bytes + plen > SPOOL_COALESCE_BYTES)
                break;
            parsed_rec pr;
            if (!parse_payload(mr->frame + SPOOL_FRAME_HDR_LEN, plen, &pr))
                return count > 0 ? 0 : TSDB_ERR_CORRUPT;
            if (count > 0 && (!same_series_key(&out[0].parsed, &pr) || total_rows + pr.row_count > SPOOL_COALESCE_ROWS))
                break;
            uint8_t *payload = malloc(plen);
            if (!payload)
                return count > 0 ? 0 : TSDB_ERR_NOMEM;
            memcpy(payload, mr->frame + SPOOL_FRAME_HDR_LEN, plen);
            parse_payload(payload, plen, &pr);
            out[count].seq = pr.seq;
            out[count].payload = payload;
            out[count].payload_len = plen;
            out[count].parsed = pr;
            count++;
            total_rows += pr.row_count;
            total_bytes += plen;
        }
    }

    *nout = count;
    return 0;
}

/* Advances the queue head past all records with seq <= up_to_seq. Caller holds s->mu. */
static void ack_up_to_locked(tsdbc_spool *s, uint64_t up_to_seq, bool rejected)
{
    if (up_to_seq > s->acked_seq)
        s->acked_seq = up_to_seq;

    bool unlinked_seg = false;
    uint64_t disk_popped = 0;
    uint64_t popped = 0;

    while (s->nsegs > 0) {
        disk_seg *seg = &s->segs[0];
        if (seg->read_off >= seg->write_off || seg->records == 0) {
            unlink_oldest_segment_locked(s);
            unlinked_seg = true;
            continue;
        }
        int fd = ensure_read_fd_locked(s);
        if (fd < 0)
            break;
        /* Read 8-byte frame header + 8-byte seq at start of payload */
        uint8_t hdr16[SPOOL_FRAME_HDR_LEN + 8];
        size_t got = 0;
        if (pread_full(fd, hdr16, sizeof hdr16, seg->read_off, &got) != 0 || got != sizeof hdr16)
            break;
        uint32_t plen = get_u32_le(hdr16);
        uint64_t rseq = get_u64_le(hdr16 + SPOOL_FRAME_HDR_LEN);
        if (rseq > s->acked_seq)
            break;
        uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        uint64_t rem = seg->write_off - seg->read_off;
        if (flen > rem)
            flen = rem;
        seg->read_off += flen;
        seg->records -= 1;
        s->disk_bytes -= flen;
        s->queued_records -= 1;
        if (rejected) {
            s->rejected_records += 1;
        } else {
            s->drained_records += 1;
            s->drained_bytes += flen;
        }
        disk_popped++;
        popped++;
        if (seg->read_off >= seg->write_off || seg->records == 0) {
            unlink_oldest_segment_locked(s);
            unlinked_seg = true;
        }
    }

    while (s->ring_count > 0 && s->ring[s->ring_head].seq <= s->acked_seq) {
        uint32_t flen = s->ring[s->ring_head].frame_len;
        ring_pop_head_locked(s);
        s->queued_records -= 1;
        if (rejected) {
            s->rejected_records += 1;
        } else {
            s->drained_records += 1;
            s->drained_bytes += flen;
        }
        popped++;
    }

    if (disk_popped > 0 || unlinked_seg) {
        s->cursor_dirty = true;
        s->acks_since_cursor += disk_popped;
        if (s->acked_seq > s->persisted_acked_seq &&
            (unlinked_seg || s->nsegs == 0 || s->acks_since_cursor >= SPOOL_CURSOR_EVERY)) {
            if (write_cursor_file(s, s->acked_seq) == 0) {
                s->persisted_acked_seq = s->acked_seq;
                s->acks_since_cursor = 0;
                s->cursor_dirty = false;
            }
        }
    }

    if (popped > 0) {
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
}

/* ------------------------------------------------------------------ drainer network send */

static int send_batch(tsdbc *conn, sid_cache *cache, const peek_rec *recs, size_t nrecs)
{
    const parsed_rec *head = &recs[0].parsed;

    /* Null-terminated copies of series name and optional volume path */
    char *name = malloc((size_t)head->name_len + 1);
    if (!name)
        return TSDB_ERR_NOMEM;
    memcpy(name, head->name, head->name_len);
    name[head->name_len] = '\0';

    char *path = NULL;
    if (head->path_len > 0) {
        path = malloc((size_t)head->path_len + 1);
        if (!path) {
            free(name);
            return TSDB_ERR_NOMEM;
        }
        memcpy(path, head->path, head->path_len);
        path[head->path_len] = '\0';
    }

    tsdb_sid sid = TSDB_SID_NONE;
    if (!sid_cache_get(cache, name, head->name_len, head->type, path ? path : "", head->path_len, &sid)) {
        int rc = tsdbc_series_create(conn, name, head->type, path, &sid);
        if (rc != 0) {
            free(name);
            free(path);
            return rc;
        }
        sid_cache_put(cache, name, head->name_len, head->type, path ? path : "", head->path_len, sid);
    }
    free(name);
    free(path);

    size_t total_rows = 0;
    bool any_nulls = false;
    for (size_t i = 0; i < nrecs; i++) {
        total_rows += recs[i].parsed.row_count;
        if (recs[i].parsed.valid != NULL)
            any_nulls = true;
    }

    size_t w = value_wire_width(head->type);
    int64_t *ts_buf = malloc(total_rows * sizeof *ts_buf);
    uint8_t *val_buf = malloc(total_rows * w);
    uint8_t *valid_buf = any_nulls ? calloc((total_rows + 7u) / 8u, 1) : NULL;
    if (!ts_buf || !val_buf || (any_nulls && !valid_buf)) {
        free(ts_buf);
        free(val_buf);
        free(valid_buf);
        return TSDB_ERR_NOMEM;
    }

    size_t pos = 0;
    for (size_t r = 0; r < nrecs; r++) {
        const parsed_rec *pr = &recs[r].parsed;
        uint32_t nr = pr->row_count;
        for (uint32_t i = 0; i < nr; i++)
            ts_buf[pos + i] = (int64_t)get_u64_le(pr->ts_le + (size_t)i * 8u);

        switch (head->type) {
        case TSDB_FLOAT32: {
            float *dst = (float *)val_buf + pos;
            for (uint32_t i = 0; i < nr; i++) {
                uint32_t bits = get_u32_le(pr->vals_le + (size_t)i * 4u);
                memcpy(&dst[i], &bits, 4);
            }
            break;
        }
        case TSDB_FLOAT64: {
            double *dst = (double *)val_buf + pos;
            for (uint32_t i = 0; i < nr; i++) {
                uint64_t bits = get_u64_le(pr->vals_le + (size_t)i * 8u);
                memcpy(&dst[i], &bits, 8);
            }
            break;
        }
        case TSDB_INT64: {
            int64_t *dst = (int64_t *)val_buf + pos;
            for (uint32_t i = 0; i < nr; i++)
                dst[i] = (int64_t)get_u64_le(pr->vals_le + (size_t)i * 8u);
            break;
        }
        case TSDB_BOOL:
            memcpy(val_buf + pos, pr->vals_le, nr);
            break;
        case TSDB_STATE: {
            uint32_t *dst = (uint32_t *)val_buf + pos;
            for (uint32_t i = 0; i < nr; i++)
                dst[i] = get_u32_le(pr->vals_le + (size_t)i * 4u);
            break;
        }
        }

        if (any_nulls) {
            for (uint32_t i = 0; i < nr; i++) {
                bool is_valid = pr->valid ? (((pr->valid[i >> 3] >> (i & 7u)) & 1u) != 0) : true;
                if (is_valid)
                    valid_buf[(pos + i) >> 3] |= (uint8_t)(1u << ((pos + i) & 7u));
            }
        }
        pos += nr;
    }

    int rc;
    if (head->type == TSDB_FLOAT32 && !any_nulls) {
        rc = tsdbc_insert_series(conn, sid, ts_buf, (const float *)val_buf, total_rows);
    } else {
        tsdb_values v = {.type = head->type, .values = val_buf, .valid = valid_buf};
        rc = tsdbc_insert_series_values(conn, sid, ts_buf, &v, total_rows);
    }

    free(ts_buf);
    free(val_buf);
    free(valid_buf);
    return rc;
}

static bool is_permanent_record_error(int rc)
{
    return rc == TSDB_ERR_DROPPED || rc == TSDB_ERR_INVALID;
}

static uint64_t jitter_backoff_ms(int base_ms, uint64_t *rng)
{
    if (base_ms <= 1)
        return (uint64_t)(base_ms < 0 ? 0 : base_ms);
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
    /* +/- 20% symmetric jitter */
    int64_t span = (int64_t)base_ms / 5;
    if (span <= 0)
        return (uint64_t)base_ms;
    int64_t delta = (int64_t)(*rng % (uint64_t)(2 * span + 1)) - span;
    int64_t res = (int64_t)base_ms + delta;
    return res > 1 ? (uint64_t)res : 1;
}

static void sleep_backoff(tsdbc_spool *s, int64_t wait_ms)
{
    if (wait_ms <= 0)
        return;
    int64_t deadline = mono_ms() + wait_ms;
    pthread_mutex_lock(&s->mu);
    while (!s->closed && !s->flush_nudge) {
        int64_t rem = deadline - mono_ms();
        if (rem <= 0)
            break;
        struct timespec ts;
        add_ms_cond(&ts, rem);
        int rc = pthread_cond_timedwait(&s->drain_cv, &s->mu, &ts);
        if (rc == ETIMEDOUT)
            break;
    }
    s->flush_nudge = false;
    pthread_mutex_unlock(&s->mu);
}

static void *drainer_main(void *arg)
{
    tsdbc_spool *s = arg;
    tsdbc *conn = NULL;
    sid_cache cache = {0};
    peek_rec batch[SPOOL_COALESCE_RECORDS];
    int backoff_ms = s->initial_backoff_ms;
    uint64_t rng = (uint64_t)mono_ms() ^ (uint64_t)(uintptr_t)s ^ 0x9e3779b97f4a7c15ull;
    if (rng == 0)
        rng = 1;

    for (;;) {
        size_t nbatch = 0;
        int peek_rc = 0;

        pthread_mutex_lock(&s->mu);
        while (!s->closed && s->queued_records == 0)
            pthread_cond_wait(&s->drain_cv, &s->mu);
        if (s->closed) {
            pthread_mutex_unlock(&s->mu);
            break;
        }
        peek_rc = peek_batch_locked(s, batch, &nbatch);
        if (peek_rc == TSDB_ERR_CORRUPT) {
            /* Drop the corrupt head segment so the drainer does not spin forever */
            if (s->nsegs > 0) {
                disk_seg *seg = &s->segs[0];
                uint64_t seg_rem = seg->write_off - seg->read_off;
                s->disk_bytes -= seg_rem;
                s->queued_records -= seg->records;
                s->dropped_records += seg->records;
                s->dropped_bytes += seg_rem;
                s->corrupt_frames += 1;
                unlink_oldest_segment_locked(s);
                pthread_cond_broadcast(&s->space_cv);
                if (s->queued_records == 0)
                    pthread_cond_broadcast(&s->flush_cv);
            }
        }
        pthread_mutex_unlock(&s->mu);

        if (peek_rc != 0 || nbatch == 0) {
            if (peek_rc != TSDB_ERR_CORRUPT)
                sleep_backoff(s, 50);
            continue;
        }

        if (!conn) {
            int rc = tsdbc_connect_nodes(s->nodes, &s->conn_opts, &conn);
            if (rc != 0) {
                free_peek_recs(batch, nbatch);
                pthread_mutex_lock(&s->mu);
                s->connected = 0;
                s->last_error = rc;
                pthread_mutex_unlock(&s->mu);
                uint64_t wait_ms = jitter_backoff_ms(backoff_ms, &rng);
                backoff_ms = backoff_ms < s->max_backoff_ms / 2 ? backoff_ms * 2 : s->max_backoff_ms;
                sleep_backoff(s, (int64_t)wait_ms);
                continue;
            }
            (void)tsdbc_set_retry(conn, s->retry_budget_ms);
            (void)tsdbc_set_compression(conn, s->compression);
            /* Always start with a clean series-name cache on every fresh connection. */
            sid_cache_clear(&cache);
            backoff_ms = s->initial_backoff_ms;
            pthread_mutex_lock(&s->mu);
            s->connected = 1;
            s->reconnects += 1;
            s->last_error = 0;
            pthread_mutex_unlock(&s->mu);
        }

        int rc = send_batch(conn, &cache, batch, nbatch);
        if (rc == 0) {
            uint64_t last_seq = batch[nbatch - 1].seq;
            free_peek_recs(batch, nbatch);
            pthread_mutex_lock(&s->mu);
            s->last_error = 0;
            ack_up_to_locked(s, last_seq, false);
            pthread_mutex_unlock(&s->mu);
            backoff_ms = s->initial_backoff_ms;
            continue;
        }

        if (is_permanent_record_error(rc)) {
            if (nbatch == 1) {
                uint64_t seq = batch[0].seq;
                free_peek_recs(batch, nbatch);
                pthread_mutex_lock(&s->mu);
                s->last_error = rc;
                ack_up_to_locked(s, seq, true);
                pthread_mutex_unlock(&s->mu);
                continue;
            }
            /* Coalesced batch hit DROPPED/INVALID: replay one by one to isolate offending record(s). */
            bool broke = false;
            for (size_t i = 0; i < nbatch; i++) {
                int irc = send_batch(conn, &cache, &batch[i], 1);
                if (irc == 0) {
                    pthread_mutex_lock(&s->mu);
                    s->last_error = 0;
                    ack_up_to_locked(s, batch[i].seq, false);
                    pthread_mutex_unlock(&s->mu);
                } else if (is_permanent_record_error(irc)) {
                    pthread_mutex_lock(&s->mu);
                    s->last_error = irc;
                    ack_up_to_locked(s, batch[i].seq, true);
                    pthread_mutex_unlock(&s->mu);
                } else {
                    rc = irc;
                    broke = true;
                    break;
                }
            }
            free_peek_recs(batch, nbatch);
            if (!broke)
                continue;
        } else {
            free_peek_recs(batch, nbatch);
        }

        /* Transient error: tear down connection, clear series cache, back off and reconnect. */
        tsdbc_close(conn);
        conn = NULL;
        sid_cache_clear(&cache);
        pthread_mutex_lock(&s->mu);
        s->connected = 0;
        s->last_error = rc;
        pthread_mutex_unlock(&s->mu);
        uint64_t wait_ms = jitter_backoff_ms(backoff_ms, &rng);
        backoff_ms = backoff_ms < s->max_backoff_ms / 2 ? backoff_ms * 2 : s->max_backoff_ms;
        sleep_backoff(s, (int64_t)wait_ms);
    }

    if (conn) {
        tsdbc_close(conn);
        conn = NULL;
    }
    sid_cache_clear(&cache);
    return NULL;
}

/* ------------------------------------------------------------------ recovery on open */

static int recover_directory(tsdbc_spool *s)
{
    /* Clean up any stale temp cursor file left by an interrupted checkpoint */
    char tmp_cur[PATH_MAX];
    if (snprintf(tmp_cur, sizeof tmp_cur, "%s/cursor.spool.tmp", s->spool_dir) < (int)sizeof tmp_cur)
        unlink(tmp_cur);

    s->acked_seq = read_cursor_file(s);
    s->persisted_acked_seq = s->acked_seq;

    DIR *dir = opendir(s->spool_dir);
    if (!dir)
        return TSDB_ERR_IO;

    uint64_t *ids = NULL;
    size_t nids = 0, cap = 0;
    struct dirent *de;
    while ((de = readdir(dir)) != NULL) {
        uint64_t id = 0;
        if (!parse_seg_filename(de->d_name, &id))
            continue;
        if (nids == cap) {
            size_t ncap = cap ? cap * 2 : 16;
            uint64_t *n = realloc(ids, ncap * sizeof *n);
            if (!n) {
                free(ids);
                closedir(dir);
                return TSDB_ERR_NOMEM;
            }
            ids = n;
            cap = ncap;
        }
        ids[nids++] = id;
    }
    closedir(dir);

    if (nids > 1)
        qsort(ids, nids, sizeof *ids, cmp_u64);

    uint64_t max_seq = s->acked_seq;
    uint64_t max_seg_id = 0;

    for (size_t i = 0; i < nids; i++) {
        uint64_t id = ids[i];
        if (id > max_seg_id)
            max_seg_id = id;
        char p[PATH_MAX];
        seg_path(s, id, p, sizeof p);
        int fd = open(p, O_RDWR | O_CLOEXEC);
        if (fd < 0)
            continue;

        uint8_t hdr[SPOOL_SEG_HDR_LEN];
        size_t got = 0;
        bool hdr_ok = pread_full(fd, hdr, sizeof hdr, 0, &got) == 0 && got == sizeof hdr &&
                      memcmp(hdr, SPOOL_SEG_MAGIC, 8) == 0 && get_u32_le(hdr + 8) == 0 &&
                      get_u32_le(hdr + 12) == crc32c_compute(hdr, 12);
        if (!hdr_ok) {
            close(fd);
            unlink(p);
            s->corrupt_frames += 1;
            continue;
        }

        uint64_t off = SPOOL_SEG_HDR_LEN;
        uint64_t read_off = SPOOL_SEG_HDR_LEN;
        uint64_t valid_records = 0;
        bool seen_unacked = false;

        for (;;) {
            uint8_t fhdr[SPOOL_FRAME_HDR_LEN];
            got = 0;
            if (pread_full(fd, fhdr, sizeof fhdr, off, &got) != 0) {
                close(fd);
                free(ids);
                return TSDB_ERR_IO;
            }
            if (got == 0)
                break; /* clean EOF */
            if (got < sizeof fhdr) {
                truncate_quiet(fd, off);
                s->corrupt_frames += 1;
                break;
            }
            uint32_t plen = get_u32_le(fhdr);
            uint32_t want_crc = get_u32_le(fhdr + 4);
            if (plen < SPOOL_PAYLOAD_HDR_LEN || plen > SPOOL_MAX_RECORD_PAYLOAD) {
                truncate_quiet(fd, off);
                s->corrupt_frames += 1;
                break;
            }
            uint8_t *payload = malloc(plen);
            if (!payload) {
                close(fd);
                free(ids);
                return TSDB_ERR_NOMEM;
            }
            got = 0;
            if (pread_full(fd, payload, plen, off + SPOOL_FRAME_HDR_LEN, &got) != 0) {
                free(payload);
                close(fd);
                free(ids);
                return TSDB_ERR_IO;
            }
            if (got != plen) {
                free(payload);
                truncate_quiet(fd, off);
                s->corrupt_frames += 1;
                break;
            }
            parsed_rec pr;
            if (frame_crc32c(plen, payload) != want_crc || !parse_payload(payload, plen, &pr)) {
                free(payload);
                truncate_quiet(fd, off);
                s->corrupt_frames += 1;
                break;
            }
            free(payload);

            if (pr.seq > max_seq)
                max_seq = pr.seq;
            uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
            if (!seen_unacked && pr.seq <= s->acked_seq) {
                read_off = off + flen;
            } else {
                seen_unacked = true;
                valid_records += 1;
            }
            off += flen;
        }

        close(fd);
        if (valid_records == 0) {
            unlink(p);
            continue;
        }

        if (s->nsegs == s->seg_cap) {
            size_t ncap = s->seg_cap ? s->seg_cap * 2 : 8;
            disk_seg *ns = realloc(s->segs, ncap * sizeof *ns);
            if (!ns) {
                free(ids);
                return TSDB_ERR_NOMEM;
            }
            s->segs = ns;
            s->seg_cap = ncap;
        }
        disk_seg *seg = &s->segs[s->nsegs++];
        seg->id = id;
        seg->read_off = read_off;
        seg->write_off = off;
        seg->records = valid_records;
        s->disk_bytes += (off - read_off);
        s->queued_records += valid_records;
    }

    free(ids);
    s->next_seq = max_seq + 1;
    s->next_seg_id = max_seg_id + 1;

    if (s->nsegs > 0) {
        char p[PATH_MAX];
        seg_path(s, s->segs[s->nsegs - 1].id, p, sizeof p);
        s->write_fd = open(p, O_RDWR | O_CLOEXEC);
        if (s->write_fd < 0)
            return TSDB_ERR_IO;
        if (s->nsegs > 1) {
            seg_path(s, s->segs[0].id, p, sizeof p);
            s->read_fd = open(p, O_RDONLY | O_CLOEXEC);
            if (s->read_fd < 0)
                return TSDB_ERR_IO;
        }
    }

    if (s->full_policy == TSDBC_SPOOL_DROP_OLDEST && s->disk_bytes > s->max_bytes) {
        int rc = evict_oldest_locked(s, s->disk_bytes - s->max_bytes);
        if (rc != 0)
            return rc;
    }

    return 0;
}

/* ------------------------------------------------------------------ public API */

void tsdbc_spool_options_init(tsdbc_spool_options *o)
{
    if (!o)
        return;
    memset(o, 0, sizeof *o);
    o->max_bytes = TSDBC_SPOOL_DEFAULT_MAX_BYTES;
    o->mem_bytes = TSDBC_SPOOL_DEFAULT_MEM_BYTES;
    o->full_policy = TSDBC_SPOOL_DROP_OLDEST;
    o->initial_backoff_ms = TSDBC_SPOOL_DEFAULT_INITIAL_BACKOFF_MS;
    o->max_backoff_ms = TSDBC_SPOOL_DEFAULT_MAX_BACKOFF_MS;
    o->retry_budget_ms = TSDBC_SPOOL_DEFAULT_RETRY_BUDGET_MS;
    o->compression = 1;
}

static void free_spool_struct(tsdbc_spool *s)
{
    if (!s)
        return;
    for (size_t i = 0; i < s->ring_count; i++)
        free(s->ring[(s->ring_head + i) % s->ring_cap].frame);
    free(s->ring);
    free(s->segs);
    if (s->read_fd >= 0)
        close(s->read_fd);
    if (s->write_fd >= 0)
        close(s->write_fd);
    if (s->lock_fd >= 0) {
        if (s->lock_used_local)
            release_local_lock(s->lock_dev, s->lock_ino);
        close(s->lock_fd);
    }
    wipe_str(s->opt_password);
    free(s->opt_password);
    free(s->opt_user);
    free(s->opt_password_file);
    free(s->opt_rdma_dev);
    free(s->nodes);
    free(s->spool_dir);
    free(s);
}

int tsdbc_spool_open(const char *nodes, const tsdbc_spool_options *o, tsdbc_spool **out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    if (!nodes || !*nodes || !o || !o->spool_dir || !*o->spool_dir)
        return TSDB_ERR_INVALID;
    if (o->full_policy != TSDBC_SPOOL_DROP_OLDEST && o->full_policy != TSDBC_SPOOL_BLOCK)
        return TSDB_ERR_INVALID;

    tsdbc_spool *s = calloc(1, sizeof *s);
    if (!s)
        return TSDB_ERR_NOMEM;
    s->lock_fd = -1;
    s->read_fd = -1;
    s->write_fd = -1;

    s->nodes = strdup(nodes);
    s->spool_dir = strdup(o->spool_dir);
    if (!s->nodes || !s->spool_dir) {
        free_spool_struct(s);
        return TSDB_ERR_NOMEM;
    }
    /* Strip trailing slashes from spool_dir (except "/") */
    size_t dlen = strlen(s->spool_dir);
    while (dlen > 1 && s->spool_dir[dlen - 1] == '/')
        s->spool_dir[--dlen] = '\0';

    s->conn_opts = o->connect;
    if (o->connect.user) {
        s->opt_user = strdup(o->connect.user);
        if (!s->opt_user) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.user = s->opt_user;
    }
    if (o->connect.password) {
        s->opt_password = strdup(o->connect.password);
        if (!s->opt_password) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.password = s->opt_password;
    }
    if (o->connect.password_file) {
        s->opt_password_file = strdup(o->connect.password_file);
        if (!s->opt_password_file) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.password_file = s->opt_password_file;
    }
    if (o->connect.rdma_dev) {
        s->opt_rdma_dev = strdup(o->connect.rdma_dev);
        if (!s->opt_rdma_dev) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.rdma_dev = s->opt_rdma_dev;
    }

    s->max_bytes = o->max_bytes ? o->max_bytes : TSDBC_SPOOL_DEFAULT_MAX_BYTES;
    if (o->no_mem) {
        s->mem_limit = 0;
    } else {
        uint64_t m = o->mem_bytes ? o->mem_bytes : TSDBC_SPOOL_DEFAULT_MEM_BYTES;
        s->mem_limit = m > s->max_bytes ? s->max_bytes : m;
    }
    if (o->segment_bytes > 0) {
        s->segment_bytes = o->segment_bytes < SPOOL_MIN_SEG_BYTES ? SPOOL_MIN_SEG_BYTES : o->segment_bytes;
    } else {
        uint64_t auto_seg = s->max_bytes / 4;
        if (auto_seg < SPOOL_AUTO_SEG_MIN)
            auto_seg = SPOOL_AUTO_SEG_MIN;
        if (auto_seg > SPOOL_AUTO_SEG_MAX)
            auto_seg = SPOOL_AUTO_SEG_MAX;
        if (auto_seg > s->max_bytes)
            auto_seg = s->max_bytes;
        if (auto_seg < SPOOL_MIN_SEG_BYTES)
            auto_seg = SPOOL_MIN_SEG_BYTES;
        s->segment_bytes = auto_seg;
    }
    s->full_policy = o->full_policy;
    s->fsync_writes = o->fsync ? 1 : 0;
    s->initial_backoff_ms = o->initial_backoff_ms > 0 ? o->initial_backoff_ms : TSDBC_SPOOL_DEFAULT_INITIAL_BACKOFF_MS;
    s->max_backoff_ms = o->max_backoff_ms > 0 ? o->max_backoff_ms : TSDBC_SPOOL_DEFAULT_MAX_BACKOFF_MS;
    if (s->max_backoff_ms < s->initial_backoff_ms)
        s->max_backoff_ms = s->initial_backoff_ms;
    if (o->retry_budget_ms < 0)
        s->retry_budget_ms = 0;
    else if (o->retry_budget_ms == 0)
        s->retry_budget_ms = TSDBC_SPOOL_DEFAULT_RETRY_BUDGET_MS;
    else
        s->retry_budget_ms = o->retry_budget_ms;
    s->compression = o->compression_set ? o->compression : (o->compression ? o->compression : 1);

    int rc = mkdir_p(s->spool_dir);
    if (rc != 0) {
        free_spool_struct(s);
        return rc;
    }

    char lock_path[PATH_MAX];
    if (snprintf(lock_path, sizeof lock_path, "%s/spool.lock", s->spool_dir) >= (int)sizeof lock_path) {
        free_spool_struct(s);
        return TSDB_ERR_INVALID;
    }
    s->lock_fd = open(lock_path, O_CREAT | O_RDWR | O_CLOEXEC, 0644);
    if (s->lock_fd < 0) {
        free_spool_struct(s);
        return TSDB_ERR_IO;
    }
    rc = acquire_dir_lock(s->lock_fd, &s->lock_used_local, &s->lock_dev, &s->lock_ino);
    if (rc != 0) {
        free_spool_struct(s);
        return rc;
    }

    pthread_mutex_init(&s->mu, NULL);
    init_timed_cond(&s->drain_cv);
    pthread_cond_init(&s->space_cv, NULL);
    init_timed_cond(&s->flush_cv);
    pthread_cond_init(&s->waiters_cv, NULL);

    rc = recover_directory(s);
    if (rc != 0) {
        pthread_cond_destroy(&s->waiters_cv);
        pthread_cond_destroy(&s->flush_cv);
        pthread_cond_destroy(&s->space_cv);
        pthread_cond_destroy(&s->drain_cv);
        pthread_mutex_destroy(&s->mu);
        free_spool_struct(s);
        return rc;
    }

    if (pthread_create(&s->drainer, NULL, drainer_main, s) != 0) {
        pthread_cond_destroy(&s->waiters_cv);
        pthread_cond_destroy(&s->flush_cv);
        pthread_cond_destroy(&s->space_cv);
        pthread_cond_destroy(&s->drain_cv);
        pthread_mutex_destroy(&s->mu);
        free_spool_struct(s);
        return TSDB_ERR_NOMEM;
    }
    s->drainer_started = true;
    *out = s;
    return 0;
}

int tsdbc_spool_write_values(tsdbc_spool *s, const char *series, const char *path, const int64_t *ts,
                             const tsdb_values *values, size_t n)
{
    if (!s || !series || !values)
        return TSDB_ERR_INVALID;
    size_t name_len = strlen(series);
    if (name_len == 0 || name_len > 65535)
        return TSDB_ERR_INVALID;
    size_t path_len = path ? strlen(path) : 0;
    if (path_len > 65535)
        return TSDB_ERR_INVALID;
    if (n == 0)
        return 0;
    if (!ts || !values->values)
        return TSDB_ERR_INVALID;
    if (!valid_value_type((uint8_t)values->type))
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++) {
        if (ts[i] == TSDB_TS_MAX)
            return TSDB_ERR_INVALID;
    }

    uint8_t *frame = NULL;
    uint32_t frame_len = 0;
    int rc = encode_frame_unseq(series, name_len, path, path_len, ts, values, n, &frame, &frame_len);
    if (rc != 0)
        return rc;

    if ((uint64_t)frame_len > s->max_bytes) {
        free(frame);
        return TSDB_ERR_INVALID;
    }

    pthread_mutex_lock(&s->mu);
    if (s->closed) {
        pthread_mutex_unlock(&s->mu);
        free(frame);
        return TSDB_ERR_STOPPED;
    }

    if (s->full_policy == TSDBC_SPOOL_BLOCK) {
        s->active_waiters++;
        while (!s->closed && queued_bytes_locked(s) + frame_len > s->max_bytes)
            pthread_cond_wait(&s->space_cv, &s->mu);
        s->active_waiters--;
        if (s->closed) {
            if (s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
            pthread_mutex_unlock(&s->mu);
            free(frame);
            return TSDB_ERR_STOPPED;
        }
    } else {
        uint64_t cur = queued_bytes_locked(s);
        if (cur + frame_len > s->max_bytes) {
            rc = evict_oldest_locked(s, cur + frame_len - s->max_bytes);
            if (rc != 0) {
                pthread_mutex_unlock(&s->mu);
                free(frame);
                return rc;
            }
        }
    }

    uint64_t seq = s->next_seq++;
    stamp_frame_seq(frame, frame_len, seq);

    bool was_empty = (s->queued_records == 0);
    if (s->nsegs == 0 && s->mem_limit > 0 && s->mem_bytes + frame_len <= s->mem_limit) {
        rc = ring_push_locked(s, seq, frame, frame_len);
        if (rc != 0) {
            pthread_mutex_unlock(&s->mu);
            free(frame);
            return rc;
        }
        frame = NULL; /* owned by ring */
    } else {
        /* Preserve strict FIFO: spill memory ring to disk first, then append new record to disk. */
        if (s->ring_count > 0) {
            rc = spill_ring_to_disk_locked(s, false);
            if (rc != 0) {
                pthread_mutex_unlock(&s->mu);
                free(frame);
                return rc;
            }
        }
        rc = append_frame_to_disk_locked(s, frame, frame_len);
        free(frame);
        frame = NULL;
        if (rc != 0) {
            pthread_mutex_unlock(&s->mu);
            return rc;
        }
    }

    s->queued_records += 1;
    if (was_empty)
        pthread_cond_signal(&s->drain_cv);
    pthread_mutex_unlock(&s->mu);
    return 0;
}

int tsdbc_spool_write(tsdbc_spool *s, const char *series, const int64_t *ts, const float *values, size_t n)
{
    tsdb_values v = {.type = TSDB_FLOAT32, .values = values, .valid = NULL};
    return tsdbc_spool_write_values(s, series, NULL, ts, &v, n);
}

int tsdbc_spool_flush(tsdbc_spool *s, int timeout_ms)
{
    if (!s)
        return TSDB_ERR_INVALID;
    int64_t deadline = timeout_ms >= 0 ? mono_ms() + timeout_ms : 0;

    pthread_mutex_lock(&s->mu);
    uint64_t target_seq = s->next_seq > 1 ? s->next_seq - 1 : 0;
    if (s->queued_records > 0 && s->acked_seq < target_seq) {
        s->flush_nudge = true;
        pthread_cond_signal(&s->drain_cv);
    }
    int rc = 0;
    s->active_waiters++;
    while (!s->closed && s->queued_records > 0 && s->acked_seq < target_seq) {
        if (timeout_ms < 0) {
            pthread_cond_wait(&s->flush_cv, &s->mu);
        } else {
            int64_t rem = deadline - mono_ms();
            if (rem <= 0) {
                rc = TSDB_ERR_IO;
                break;
            }
            struct timespec ts;
            add_ms_cond(&ts, rem);
            int wrc = pthread_cond_timedwait(&s->flush_cv, &s->mu, &ts);
            if (wrc == ETIMEDOUT && s->queued_records > 0 && s->acked_seq < target_seq) {
                rc = TSDB_ERR_IO;
                break;
            }
        }
    }
    s->active_waiters--;
    if (rc == 0 && s->closed && s->queued_records > 0 && s->acked_seq < target_seq)
        rc = TSDB_ERR_STOPPED;
    if (s->closed && s->active_waiters == 0)
        pthread_cond_signal(&s->waiters_cv);
    pthread_mutex_unlock(&s->mu);
    return rc;
}

int tsdbc_spool_stats_get(tsdbc_spool *s, tsdbc_spool_stats *out)
{
    if (!s || !out)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&s->mu);
    out->queued_records = s->queued_records;
    out->queued_bytes = s->mem_bytes + s->disk_bytes;
    out->mem_bytes = s->mem_bytes;
    out->disk_bytes = s->disk_bytes;
    out->disk_segments = s->nsegs;
    out->drained_records = s->drained_records;
    out->drained_bytes = s->drained_bytes;
    out->dropped_records = s->dropped_records;
    out->dropped_bytes = s->dropped_bytes;
    out->rejected_records = s->rejected_records;
    out->corrupt_frames = s->corrupt_frames;
    out->reconnects = s->reconnects;
    out->connected = s->connected;
    out->last_error = s->last_error;
    pthread_mutex_unlock(&s->mu);
    return 0;
}

void tsdbc_spool_close(tsdbc_spool *s)
{
    if (!s)
        return;

    pthread_mutex_lock(&s->mu);
    if (!s->closed) {
        s->closed = true;
        /* Spill any remaining in-memory ring records to disk with fsync so nothing is lost across restarts. */
        if (s->ring_count > 0) {
            int src = spill_ring_to_disk_locked(s, true);
            if (src != 0) {
                fprintf(stderr, "tsdb_spool: failed to spill %zu queued record(s) to %s on close: %s\n",
                        s->ring_count, s->spool_dir, tsdbc_strerror(src));
                while (s->ring_count > 0) {
                    uint32_t flen = s->ring[s->ring_head].frame_len;
                    ring_pop_head_locked(s);
                    s->queued_records -= 1;
                    s->dropped_records += 1;
                    s->dropped_bytes += flen;
                }
            }
        } else if (s->write_fd >= 0)
            (void)fsync(s->write_fd);
        pthread_cond_broadcast(&s->drain_cv);
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
    pthread_mutex_unlock(&s->mu);

    if (s->drainer_started) {
        pthread_join(s->drainer, NULL);
        s->drainer_started = false;
    }

    /* Wait for any blocked write()/flush() waiters to finish waking up before destroying s->mu and freeing s. */
    pthread_mutex_lock(&s->mu);
    while (s->active_waiters > 0)
        pthread_cond_wait(&s->waiters_cv, &s->mu);
    pthread_mutex_unlock(&s->mu);

    if (s->cursor_dirty && s->acked_seq > s->persisted_acked_seq) {
        (void)write_cursor_file(s, s->acked_seq);
        s->persisted_acked_seq = s->acked_seq;
        s->cursor_dirty = false;
    }
    if (s->write_fd >= 0)
        (void)fsync(s->write_fd);

    pthread_cond_destroy(&s->waiters_cv);
    pthread_cond_destroy(&s->flush_cv);
    pthread_cond_destroy(&s->space_cv);
    pthread_cond_destroy(&s->drain_cv);
    pthread_mutex_destroy(&s->mu);
    free_spool_struct(s);
}
