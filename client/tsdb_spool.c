/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Store-and-forward offline write spool for the C client.
 *
 * On-disk format (little-endian, shared across the C, Rust, Python and Java clients):
 *   spool.lock               exclusive POSIX/OFD lock held while the spool is open
 *   cursor.spool             24 bytes: "TSDBCUR1" | acked_seq(u64) | 0(u32) | crc32c(u32)
 *   seg-<16-hex-id>.spool    16-byte header ("TSDBSPL1" | 0(u32) | crc32c(u32)) followed by frames:
 *     frame:  payload_len(u32) | crc32c(u32 over payload_len || payload) | payload
 *     payload header (20 bytes):
 *       seq(u64) | value_type(u8) | flags(u8) | name_len(u16) | path_len(u16) | reserved(u16) | row_count(u32)
 *     flags:
 *       0x01 (FLAG_VALID):  single-series frame carries a validity bitmap
 *       0x02 (FLAG_PACKED): single-series body is raw_len(u32) | zstd(spool_reshape(ts, values, valid))
 *       0x04 (FLAG_BATCH):  multi-series compressed spill batch: row_count holds orig_records,
 *                           body is raw_len(u32) | zstd(nseries(u32) | series_block[nseries])
 *
 *   spool_reshape (lossless time-series transform before ZSTD):
 *     timestamps: 2nd-order wrapping delta (delta-of-delta), zigzag LEB128 varints
 *     values:     Float32/State -> u32 XOR delta, 4 byte-planes;
 *                 Float64       -> u64 XOR delta, 8 byte-planes;
 *                 Int64         -> wrapping u64 delta + zigzag, 8 byte-planes;
 *                 Bool          -> 1 byte-plane (0/1)
 *     valid:      LSB-first validity bitmap ((n + 7) / 8 bytes), if FLAG_VALID
 *
 * Ordering invariant: on-disk segments always hold strictly older records than the in-memory ring.
 * New writes append to the bounded in-memory ring; when the ring fills up (or close() runs), it
 * spills to disk as a compressed FLAG_BATCH frame (or raw frames when compression is off/not smaller).
 * Every frame carries a monotonic sequence number `seq`, keeping concurrent spilling, DropOldest
 * eviction, and in-flight draining consistent without holding the spool mutex across network I/O
 * or drainer ZSTD decompression (per-record compression runs outside the mutex; ring-spill batch
 * compression runs under the mutex in O(N) time with ZSTD level capped at 3 to preserve FIFO
 * segment order). If the ring spills into a FLAG_BATCH while the drainer has older ring records
 * in flight, those records may be sent again inside the batch (safe under last-write-wins).
 */
#define _GNU_SOURCE

#include "tsdb_spool.h"

/* Internal hidden helpers defined in client/tsdb_client.c for idempotent spool reconnects. */
extern void tsdbc_spool_random_session(uint8_t out[16]);
extern int tsdbc_spool_connect(const char *nodes, const tsdbc_options *opts, const uint8_t session[16], tsdbc **out);
extern void tsdbc_spool_set_seq(tsdbc *c, uint64_t base_seq, uint32_t attempt);
extern uint64_t tsdbc_spool_get_seq(const tsdbc *c);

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
#include <zstd.h>

#ifdef TSDBC_TEST_HOOKS /* the tests' build of this file only (tests/client_hooks.h), never libtsdbclient.a */
const char *tsdbc_test_spool_mutant; /* tests/test_spool.c --mutant NAME: a planted durability bug */
#define SPOOL_MUT(name) (tsdbc_test_spool_mutant && !strcmp(tsdbc_test_spool_mutant, (name)))
/* called by tsdbc_spool_flush once it took its target, with the spool's mutex released (a test writes records behind
 * the target there) */
void (*tsdbc_test_spool_flush_hook)(tsdbc_spool *s);
void (*tsdbc_test_spool_close_hook)(tsdbc_spool *s); /* in close, once closed is set and the lock let go */
/* fails the spool as a failed fsync does (the wake-ups and the drainer's stop, without a fault to inject) */
int tsdbc_test_spool_fail(tsdbc_spool *s);
#else
#define SPOOL_MUT(name) 0
#endif

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

#define SPOOL_SEG_MAGIC "TSDBSPL1"
#define SPOOL_CUR_MAGIC "TSDBCUR1"
#define SPOOL_SEG_HDR_LEN 16u
#define SPOOL_FRAME_HDR_LEN 8u
#define SPOOL_PAYLOAD_HDR_LEN 20u
#define SPOOL_CUR_LEN 24u
#define SPOOL_BATCH_SER_HDR_LEN 20u
#define SPOOL_FLAG_VALID 0x01u
#define SPOOL_FLAG_PACKED 0x02u
#define SPOOL_FLAG_BATCH 0x04u
#define SPOOL_FLAGS_MASK 0x07u
#define SPOOL_MAX_RECORD_PAYLOAD ((uint32_t)64 << 20)
#define SPOOL_MAX_RAW_PAYLOAD ((uint32_t)128 << 20)
#define SPOOL_MAX_BATCH_RAW_BYTES ((uint64_t)16 << 20)
#define SPOOL_MIN_SEG_BYTES ((uint64_t)4096)
#define SPOOL_AUTO_SEG_MIN ((uint64_t)64 << 10)
#define SPOOL_AUTO_SEG_MAX ((uint64_t)16 << 20)
#define SPOOL_COALESCE_RECORDS 64u
#define SPOOL_COALESCE_ROWS 65536u
#define SPOOL_COALESCE_BYTES ((size_t)4 << 20)
#define SPOOL_CURSOR_EVERY 64u

/* Internal sentinel distinct from all wire TSDB_ERR_* codes (including server TSDB_ERR_CORRUPT = -3),
 * so only genuine local spool framing/decompression/unshape failures drop a spool segment. */
#define SPOOL_ERR_LOCAL_CORRUPT (-1000)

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

/* ------------------------------------------------------------------ time, lock & fs helpers */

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

/* Process-local (dev, ino) lock table used only on platforms without F_OFD_SETLK: POSIX F_SETLK
 * locks are per-process and released on any close() of the same inode, so we also track open
 * spool directories in-process to prevent two handles in the same process opening one directory. */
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

static void release_dir_lock(int fd, bool used_local, dev_t dev, ino_t ino)
{
    /* Explicitly F_UNLCK before close(fd): on Linux F_OFD_SETLK is tied to the open file description,
     * so a sibling thread's concurrent fork() keeps the duplicated fd alive in the child until execve
     * or exit, which would hold the lock past close() unless explicitly unlocked first. */
    struct flock fl;
    memset(&fl, 0, sizeof fl);
    fl.l_type = F_UNLCK;
    fl.l_whence = SEEK_SET;
    fl.l_start = 0;
    fl.l_len = 0;
#ifdef F_OFD_SETLK
    if (!used_local) {
        (void)fcntl(fd, F_OFD_SETLK, &fl);
        close(fd);
        return;
    }
#endif
    /* On the POSIX F_SETLK fallback, close(fd) before releasing the process-local slot: closing any fd
     * on the file drops all POSIX locks held by this process, so releasing the slot first would let
     * another thread acquire a new lock that our close() would then silently drop. */
    (void)fcntl(fd, F_SETLK, &fl);
    close(fd);
    if (used_local)
        release_local_lock(dev, ino);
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

static int fsync_dir(const char *dir);

/* A directory mkdir_p made is durable only once its parent is synced: without that a power cut can take the whole
 * spool (segments synced inside it included) away. */
static int fsync_parent(char *path)
{
    char *slash = strrchr(path, '/');
    if (!slash)
        return fsync_dir(".");
    if (slash == path)
        return fsync_dir("/");
    *slash = '\0';
    int rc = fsync_dir(path);
    *slash = '/';
    return rc;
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
            int mrc = mkdir(tmp, 0755);
            if ((mrc != 0 && errno != EEXIST) || (mrc == 0 && !SPOOL_MUT("mkdirmid") && fsync_parent(tmp) != 0)) {
                if (mrc == 0 && !SPOOL_MUT("mkdirkeep"))
                    rmdir(tmp); /* a retry would find it there and take it as made and synced */
                free(tmp);
                return TSDB_ERR_IO;
            }
            *p = '/';
        }
    }
    /* The spool directory's own entry is synced on every open, not only by the call that made it: a run that crashed
     * between its mkdir and that fsync left an entry a power loss can still take away. A parent this process may not
     * open (an execute-only /var/spool/tsdb) is not one it made either: an existing directory is opened as before. */
    int mrc = mkdir(tmp, 0755);
    int prc = 0;
    if (mrc != 0 && errno != EEXIST) {
        free(tmp);
        return TSDB_ERR_IO;
    }
    if (!SPOOL_MUT("mkdirnosync") && (prc = fsync_parent(tmp)) != 0 &&
        !(mrc != 0 && prc == TSDB_ERR_DENIED && !SPOOL_MUT("parentdenied"))) {
        /* A directory this call made and could not sync goes again: a retry would find it existing and, under a
         * parent it may not open, take it as one a former run had synced. */
        if (mrc == 0 && !SPOOL_MUT("mkdirkeep"))
            rmdir(tmp);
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

/* TSDB_ERR_DENIED when the directory cannot be opened for lack of permission (EACCES, EPERM): a caller syncing the
 * parent of a directory that already existed may let that pass, an fsync that failed never. */
static int fsync_dir(const char *dir)
{
    int fd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return errno == EACCES || errno == EPERM ? TSDB_ERR_DENIED : TSDB_ERR_IO;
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
    case TSDB_COUNTER:
        return 8;
    case TSDB_BOOL:
        return 1;
    }
    return 0;
}

static bool valid_value_type(uint8_t t)
{
    return t <= (uint8_t)TSDB_COUNTER;
}

/* ------------------------------------------------------------------ time-series reshape / unshape */

static inline uint64_t zigzag_enc(uint64_t u)
{
    return (u << 1) ^ (uint64_t)((int64_t)u >> 63);
}

static inline uint64_t zigzag_dec(uint64_t z)
{
    return (z >> 1) ^ (0ull - (z & 1ull));
}

static inline size_t put_varint(uint8_t *dst, uint64_t x)
{
    size_t n = 0;
    while (x >= 0x80u) {
        dst[n++] = (uint8_t)((x & 0x7fu) | 0x80u);
        x >>= 7;
    }
    dst[n++] = (uint8_t)x;
    return n;
}

static inline bool get_varint(const uint8_t *src, size_t len, size_t *pos, uint64_t *out)
{
    uint64_t v = 0;
    unsigned shift = 0;
    for (int i = 0; i < 10; i++) {
        if (*pos >= len)
            return false;
        uint8_t b = src[(*pos)++];
        if (i == 9 && b > 1)
            return false;
        v |= (uint64_t)(b & 0x7fu) << shift;
        if ((b & 0x80u) == 0) {
            *out = v;
            return true;
        }
        shift += 7;
    }
    return false;
}

static uint64_t spool_reshape_min(size_t n, tsdb_type type, bool has_valid)
{
    uint64_t w = (uint64_t)value_wire_width(type);
    return (uint64_t)n * (1u + w) + (has_valid ? (((uint64_t)n + 7u) / 8u) : 0u);
}

static uint64_t spool_reshape_bound(size_t n, tsdb_type type, bool has_valid)
{
    uint64_t w = (uint64_t)value_wire_width(type);
    return (uint64_t)n * (10u + w) + (has_valid ? (((uint64_t)n + 7u) / 8u) : 0u);
}

/* Reshapes wire-LE timestamps + wire-LE values + optional validity bitmap into `out`.
 * `ts` is host int64_t[n], `vals_le` is wire little-endian bytes[n * w]. */
static size_t spool_reshape_from_le(size_t n, tsdb_type type, const int64_t *ts, const uint8_t *vals_le,
                                    const uint8_t *valid, uint8_t *out)
{
    size_t o = 0;
    uint64_t prev_ts = 0, prev_delta = 0;
    for (size_t i = 0; i < n; i++) {
        uint64_t t = (uint64_t)ts[i];
        uint64_t d = t - prev_ts;
        uint64_t dd = d - prev_delta;
        o += put_varint(out + o, zigzag_enc(dd));
        prev_ts = t;
        prev_delta = d;
    }

    switch (type) {
    case TSDB_FLOAT32:
    case TSDB_STATE: {
        uint32_t prev = 0;
        uint8_t *p0 = out + o;
        uint8_t *p1 = p0 + n;
        uint8_t *p2 = p1 + n;
        uint8_t *p3 = p2 + n;
        for (size_t i = 0; i < n; i++) {
            uint32_t x = get_u32_le(vals_le + i * 4u);
            uint32_t d = x ^ prev;
            prev = x;
            p0[i] = (uint8_t)(d & 0xffu);
            p1[i] = (uint8_t)((d >> 8) & 0xffu);
            p2[i] = (uint8_t)((d >> 16) & 0xffu);
            p3[i] = (uint8_t)((d >> 24) & 0xffu);
        }
        o += n * 4u;
        break;
    }
    case TSDB_FLOAT64: {
        uint64_t prev = 0;
        for (size_t i = 0; i < n; i++) {
            uint64_t x = get_u64_le(vals_le + i * 8u);
            uint64_t d = x ^ prev;
            prev = x;
            for (size_t b = 0; b < 8; b++)
                out[o + b * n + i] = (uint8_t)((d >> (b * 8u)) & 0xffu);
        }
        o += n * 8u;
        break;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        uint64_t prev = 0;
        for (size_t i = 0; i < n; i++) {
            uint64_t x = get_u64_le(vals_le + i * 8u);
            uint64_t z = zigzag_enc(x - prev);
            prev = x;
            for (size_t b = 0; b < 8; b++)
                out[o + b * n + i] = (uint8_t)((z >> (b * 8u)) & 0xffu);
        }
        o += n * 8u;
        break;
    }
    case TSDB_BOOL:
        memcpy(out + o, vals_le, n);
        o += n;
        break;
    }

    if (valid) {
        size_t vb = (n + 7u) / 8u;
        memcpy(out + o, valid, vb);
        unsigned rem = (unsigned)(n & 7u);
        if (rem != 0)
            out[o + vb - 1] &= (uint8_t)((1u << rem) - 1u);
        o += vb;
    }
    return o;
}

static bool spool_unshape_to_le(const uint8_t *in, size_t len, size_t n, tsdb_type type, bool has_valid,
                                int64_t *ts_out, uint8_t *vals_le_out, uint8_t *valid_out)
{
    size_t pos = 0;
    uint64_t prev_ts = 0, prev_delta = 0;
    for (size_t i = 0; i < n; i++) {
        uint64_t z = 0;
        if (!get_varint(in, len, &pos, &z))
            return false;
        uint64_t dd = zigzag_dec(z);
        uint64_t d = prev_delta + dd;
        uint64_t t = prev_ts + d;
        ts_out[i] = (int64_t)t;
        prev_ts = t;
        prev_delta = d;
    }

    size_t w = value_wire_width(type);
    size_t vb = has_valid ? ((n + 7u) / 8u) : 0u;
    if (w == 0 || n > (SIZE_MAX - vb) / w)
        return false;
    size_t val_bytes = n * w;
    if (pos + val_bytes + vb != len)
        return false;

    const uint8_t *planes = in + pos;
    switch (type) {
    case TSDB_FLOAT32:
    case TSDB_STATE: {
        uint32_t prev = 0;
        for (size_t i = 0; i < n; i++) {
            uint32_t d = (uint32_t)planes[i] | ((uint32_t)planes[n + i] << 8) | ((uint32_t)planes[2 * n + i] << 16) |
                         ((uint32_t)planes[3 * n + i] << 24);
            uint32_t x = d ^ prev;
            prev = x;
            put_u32_le(vals_le_out + i * 4u, x);
        }
        break;
    }
    case TSDB_FLOAT64: {
        uint64_t prev = 0;
        for (size_t i = 0; i < n; i++) {
            uint64_t d = 0;
            for (size_t b = 0; b < 8; b++)
                d |= (uint64_t)planes[b * n + i] << (b * 8u);
            uint64_t x = d ^ prev;
            prev = x;
            put_u64_le(vals_le_out + i * 8u, x);
        }
        break;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        uint64_t prev = 0;
        for (size_t i = 0; i < n; i++) {
            uint64_t z = 0;
            for (size_t b = 0; b < 8; b++)
                z |= (uint64_t)planes[b * n + i] << (b * 8u);
            uint64_t x = prev + zigzag_dec(z);
            prev = x;
            put_u64_le(vals_le_out + i * 8u, x);
        }
        break;
    }
    case TSDB_BOOL:
        for (size_t i = 0; i < n; i++)
            vals_le_out[i] = planes[i] ? 1u : 0u;
        break;
    }
    pos += val_bytes;

    if (has_valid) {
        memcpy(valid_out, in + pos, vb);
        unsigned rem = (unsigned)(n & 7u);
        if (rem != 0)
            valid_out[vb - 1] &= (uint8_t)((1u << rem) - 1u);
    }
    return true;
}

/* ------------------------------------------------------------------ record parsing & encoding */

typedef struct parsed_hdr {
    uint64_t seq;
    tsdb_type type;
    uint8_t flags;
    uint16_t name_len;
    uint16_t path_len;
    uint32_t row_count; /* for FLAG_BATCH: orig_records */
    const uint8_t *name;
    const uint8_t *path;
    const uint8_t *body;
    size_t body_len;
} parsed_hdr;

static bool parse_payload_hdr(const uint8_t *payload, uint32_t payload_len, parsed_hdr *out)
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

    if (seq == 0 || (flags & ~SPOOL_FLAGS_MASK) != 0 || reserved != 0 || row_count == 0)
        return false;

    if (flags & SPOOL_FLAG_BATCH) {
        if (flags != SPOOL_FLAG_BATCH || vt != 0 || name_len != 0 || path_len != 0)
            return false;
        if (payload_len < SPOOL_PAYLOAD_HDR_LEN + 5u) /* 4B raw_len + >=1B zstd */
            return false;
        uint32_t raw_len = get_u32_le(payload + SPOOL_PAYLOAD_HDR_LEN);
        if (raw_len < 4u || raw_len > SPOOL_MAX_RAW_PAYLOAD)
            return false;
        if (out) {
            out->seq = seq;
            out->type = TSDB_FLOAT32;
            out->flags = flags;
            out->name_len = 0;
            out->path_len = 0;
            out->row_count = row_count;
            out->name = NULL;
            out->path = NULL;
            out->body = payload + SPOOL_PAYLOAD_HDR_LEN;
            out->body_len = payload_len - SPOOL_PAYLOAD_HDR_LEN;
        }
        return true;
    }

    if (!valid_value_type(vt) || name_len == 0)
        return false;
    uint64_t hdr_end = (uint64_t)SPOOL_PAYLOAD_HDR_LEN + name_len + path_len;
    if (hdr_end > payload_len)
        return false;
    const uint8_t *name = payload + SPOOL_PAYLOAD_HDR_LEN;
    if (memchr(name, 0, name_len) != NULL)
        return false;
    const uint8_t *path = name + name_len;
    if (path_len > 0 && memchr(path, 0, path_len) != NULL)
        return false;

    size_t body_len = (size_t)(payload_len - hdr_end);
    const uint8_t *body = payload + hdr_end;

    if (flags & SPOOL_FLAG_PACKED) {
        if (body_len < 5u) /* 4B raw_len + >=1B zstd */
            return false;
        uint32_t raw_len = get_u32_le(body);
        bool has_valid = (flags & SPOOL_FLAG_VALID) != 0;
        uint64_t min_len = spool_reshape_min(row_count, (tsdb_type)vt, has_valid);
        uint64_t bound = spool_reshape_bound(row_count, (tsdb_type)vt, has_valid);
        if (raw_len == 0 || raw_len > SPOOL_MAX_RAW_PAYLOAD || (uint64_t)raw_len < min_len ||
            (uint64_t)raw_len > bound)
            return false;
    } else {
        size_t w = value_wire_width((tsdb_type)vt);
        uint64_t ts_bytes = (uint64_t)row_count * 8u;
        uint64_t val_bytes = (uint64_t)row_count * (uint64_t)w;
        uint64_t valid_bytes = (flags & SPOOL_FLAG_VALID) ? (((uint64_t)row_count + 7u) / 8u) : 0u;
        if (ts_bytes + val_bytes + valid_bytes != (uint64_t)body_len)
            return false;
    }

    if (out) {
        out->seq = seq;
        out->type = (tsdb_type)vt;
        out->flags = flags;
        out->name_len = name_len;
        out->path_len = path_len;
        out->row_count = row_count;
        out->name = name;
        out->path = path;
        out->body = body;
        out->body_len = body_len;
    }
    return true;
}

static uint64_t orig_records_of_hdr(const parsed_hdr *h)
{
    return (h->flags & SPOOL_FLAG_BATCH) ? (uint64_t)h->row_count : 1u;
}

static uint64_t orig_records_from_hdr28(const uint8_t *hdr28)
{
    uint8_t flags = hdr28[SPOOL_FRAME_HDR_LEN + 9];
    uint32_t rc = get_u32_le(hdr28 + SPOOL_FRAME_HDR_LEN + 16);
    return (flags & SPOOL_FLAG_BATCH) ? (uint64_t)rc : 1u;
}

static void stamp_frame_seq(uint8_t *frame, uint32_t frame_len, uint64_t seq)
{
    uint32_t payload_len = frame_len - SPOOL_FRAME_HDR_LEN;
    put_u64_le(frame + SPOOL_FRAME_HDR_LEN, seq);
    uint32_t crc = frame_crc32c(payload_len, frame + SPOOL_FRAME_HDR_LEN);
    put_u32_le(frame + 4, crc);
}

/* Converts host tsdb_values into wire-LE bytes. */
static void values_to_le(const tsdb_values *values, size_t n, uint8_t *dst)
{
    switch (values->type) {
    case TSDB_FLOAT32: {
        const float *fv = values->values;
        for (size_t i = 0; i < n; i++) {
            uint32_t bits;
            memcpy(&bits, &fv[i], 4);
            put_u32_le(dst + i * 4u, bits);
        }
        break;
    }
    case TSDB_FLOAT64: {
        const double *dv = values->values;
        for (size_t i = 0; i < n; i++) {
            uint64_t bits;
            memcpy(&bits, &dv[i], 8);
            put_u64_le(dst + i * 8u, bits);
        }
        break;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        const int64_t *iv = values->values;
        for (size_t i = 0; i < n; i++)
            put_u64_le(dst + i * 8u, (uint64_t)iv[i]);
        break;
    }
    case TSDB_BOOL: {
        const uint8_t *bv = values->values;
        for (size_t i = 0; i < n; i++)
            dst[i] = bv[i] ? 1u : 0u;
        break;
    }
    case TSDB_STATE: {
        const uint32_t *sv = values->values;
        for (size_t i = 0; i < n; i++)
            put_u32_le(dst + i * 4u, sv[i]);
        break;
    }
    }
}

/* Encodes a single-series frame (with seq=0 placeholder). When compression != 0 and raw data is large
 * enough, tries spool_reshape + ZSTD and emits FLAG_PACKED iff strictly smaller than raw. */
static int encode_frame_unseq(const char *series, size_t name_len, const char *path, size_t path_len,
                              const int64_t *ts, const tsdb_values *values, size_t n, int compression,
                              uint8_t **frame_out, uint32_t *frame_len_out)
{
    size_t w = value_wire_width(values->type);
    if (w == 0 || n > UINT32_MAX)
        return TSDB_ERR_INVALID;

    bool has_valid = values->valid != NULL;
    uint8_t flags = has_valid ? SPOOL_FLAG_VALID : 0;
    uint64_t ts_bytes = (uint64_t)n * 8u;
    uint64_t val_bytes = (uint64_t)n * (uint64_t)w;
    uint64_t valid_bytes = has_valid ? (((uint64_t)n + 7u) / 8u) : 0u;
    uint64_t raw_data_len = ts_bytes + val_bytes + valid_bytes;
    uint64_t raw_payload_len = (uint64_t)SPOOL_PAYLOAD_HDR_LEN + name_len + path_len + raw_data_len;
    if (raw_payload_len > SPOOL_MAX_RECORD_PAYLOAD)
        return TSDB_ERR_INVALID;

    /* Try per-record packed+ZSTD compression when worthwhile (never expands tiny records). */
    if (compression != 0 && (n >= 4 || raw_data_len >= 64)) {
        uint64_t bound = spool_reshape_bound(n, values->type, has_valid);
        if (bound <= SPOOL_MAX_RAW_PAYLOAD) {
            uint8_t *vals_le = malloc((size_t)val_bytes);
            uint8_t *shaped = malloc((size_t)bound);
            if (vals_le && shaped) {
                values_to_le(values, n, vals_le);
                size_t slen = spool_reshape_from_le(n, values->type, ts, vals_le, values->valid, shaped);
                size_t zbound = ZSTD_compressBound(slen);
                uint8_t *zbuf = malloc(zbound);
                if (zbuf) {
                    size_t zlen = ZSTD_compress(zbuf, zbound, shaped, slen, compression);
                    if (!ZSTD_isError(zlen) && 4u + (uint64_t)zlen < raw_data_len) {
                        uint64_t packed_payload_len =
                            (uint64_t)SPOOL_PAYLOAD_HDR_LEN + name_len + path_len + 4u + (uint64_t)zlen;
                        if (packed_payload_len <= SPOOL_MAX_RECORD_PAYLOAD) {
                            uint32_t flen = (uint32_t)(SPOOL_FRAME_HDR_LEN + packed_payload_len);
                            uint8_t *buf = malloc(flen);
                            if (!buf) {
                                free(zbuf);
                                free(shaped);
                                free(vals_le);
                                return TSDB_ERR_NOMEM;
                            }
                            put_u32_le(buf, (uint32_t)packed_payload_len);
                            put_u32_le(buf + 4, 0);
                            uint8_t *p = buf + SPOOL_FRAME_HDR_LEN;
                            put_u64_le(p, 0);
                            p[8] = (uint8_t)values->type;
                            p[9] = (uint8_t)(flags | SPOOL_FLAG_PACKED);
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
                            put_u32_le(p, (uint32_t)slen);
                            memcpy(p + 4, zbuf, zlen);
                            free(zbuf);
                            free(shaped);
                            free(vals_le);
                            *frame_out = buf;
                            *frame_len_out = flen;
                            return 0;
                        }
                    }
                    free(zbuf);
                }
            }
            free(shaped);
            free(vals_le);
        }
    }

    uint32_t flen = (uint32_t)(SPOOL_FRAME_HDR_LEN + raw_payload_len);
    uint8_t *buf = malloc(flen);
    if (!buf)
        return TSDB_ERR_NOMEM;

    put_u32_le(buf, (uint32_t)raw_payload_len);
    put_u32_le(buf + 4, 0);

    uint8_t *p = buf + SPOOL_FRAME_HDR_LEN;
    put_u64_le(p, 0);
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
    values_to_le(values, n, p);
    p += val_bytes;
    if (has_valid) {
        memcpy(p, values->valid, (size_t)valid_bytes);
        unsigned rem = (unsigned)(n & 7u);
        if (rem != 0)
            p[valid_bytes - 1] &= (uint8_t)((1u << rem) - 1u);
    }

    *frame_out = buf;
    *frame_len_out = flen;
    return 0;
}

/* Unpacks a single-series payload (either raw or FLAG_PACKED) into owned ts, vals_le, and optional valid. */
static int unpack_single_payload(const parsed_hdr *h, int64_t **ts_out, uint8_t **vals_le_out, uint8_t **valid_out)
{
    size_t n = h->row_count;
    size_t w = value_wire_width(h->type);
    bool has_valid = (h->flags & SPOOL_FLAG_VALID) != 0;
    size_t vb = has_valid ? ((n + 7u) / 8u) : 0u;

    int64_t *ts = malloc(n * sizeof *ts);
    uint8_t *vals = malloc(n * w);
    uint8_t *valid = has_valid ? malloc(vb) : NULL;
    if (!ts || !vals || (has_valid && !valid)) {
        free(ts);
        free(vals);
        free(valid);
        return TSDB_ERR_NOMEM;
    }

    if (h->flags & SPOOL_FLAG_PACKED) {
        uint32_t raw_len = get_u32_le(h->body);
        uint8_t *shaped = malloc(raw_len);
        if (!shaped) {
            free(ts);
            free(vals);
            free(valid);
            return TSDB_ERR_NOMEM;
        }
        size_t dlen = ZSTD_decompress(shaped, raw_len, h->body + 4, h->body_len - 4);
        bool ok = !ZSTD_isError(dlen) && dlen == raw_len &&
                  spool_unshape_to_le(shaped, raw_len, n, h->type, has_valid, ts, vals, valid);
        free(shaped);
        if (!ok) {
            free(ts);
            free(vals);
            free(valid);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
    } else {
        const uint8_t *p = h->body;
        for (size_t i = 0; i < n; i++) {
            ts[i] = (int64_t)get_u64_le(p);
            p += 8;
        }
        memcpy(vals, p, n * w);
        p += n * w;
        if (has_valid)
            memcpy(valid, p, vb);
    }

    *ts_out = ts;
    *vals_le_out = vals;
    *valid_out = valid;
    return 0;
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
    uint64_t records; /* sum of logical user records in unread frames */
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

#define FILTER_BUCKETS 128

typedef struct spool_filter_entry {
    char *series;
    size_t series_len;
    char *last_path;
    tsdb_type last_type;
    bool has_last_type;
    bool busy;
    tsdb_filter_cfg cfg;
    tsdb_filter filter;
    struct spool_filter_entry *next;
} spool_filter_entry;

typedef struct spool_pending_rec {
    char *series;
    char *path;
    tsdb_type type;
    int64_t ts;
    double val;
} spool_pending_rec;

enum {
    SPOOL_ENQ_DEFAULT = 0,
    SPOOL_ENQ_DEADLINE = 1,
    SPOOL_ENQ_CLOSE_FORCE = 2,
};

struct tsdbc_spool {
    /* immutable configuration (set on open) */
    char *nodes;
    char *spool_dir;
    int lock_fd;
    bool lock_held;
    bool lock_used_local;
    dev_t lock_dev;
    ino_t lock_ino;

    char *opt_user;
    char *opt_password;
    char *opt_password_file;
    char *opt_rdma_dev;
    char *opt_tls_ca;
    char *opt_tls_cert;
    char *opt_tls_key;
    char *opt_tls_sni;
    tsdbc_options conn_opts;

    uint64_t max_bytes;
    uint64_t mem_limit;
    uint64_t segment_bytes;
    int full_policy;
    int fsync_writes;
    int initial_backoff_ms;
    int max_backoff_ms;
    int retry_budget_ms;
    int compression;

    /* synchronization */
    pthread_mutex_t mu;
    pthread_cond_t drain_cv;
    pthread_cond_t space_cv;
    pthread_cond_t flush_cv;
    pthread_cond_t waiters_cv;

    bool closed;
    bool flush_nudge;
    size_t active_waiters;

    /* bounded in-memory ring (strictly newer than all disk segments) */
    mem_rec *ring;
    size_t ring_head;
    size_t ring_count;
    size_t ring_cap;
    uint64_t mem_bytes;

    /* on-disk segments in ascending id / FIFO order */
    disk_seg *segs;
    size_t nsegs;
    size_t seg_cap;
    int read_fd;
    int write_fd;
    uint64_t disk_bytes;
    uint64_t next_seg_id;

    /* sequence numbers & durable ack cursor */
    uint64_t next_seq;
    uint64_t in_flight_seq;
    uint64_t acked_seq;
    uint64_t persisted_acked_seq;
    uint64_t acks_since_cursor;
    bool cursor_dirty;
    bool failed; /* an fsync (or a segment write) failed: fail-stop until reopened, see spool_fail_locked */

    /* live statistics */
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

    /* background drainer */
    pthread_t drainer;
    bool drainer_started;

    /* per-series client-side deadband / swinging-door filters (guarded by mu) */
    pthread_cond_t filter_cv;
    spool_filter_entry *filter_buckets[FILTER_BUCKETS];
    size_t filter_count;
    uint64_t filter_gen;
};

static size_t filter_hash(const char *series, size_t nlen)
{
    uint64_t h = 14695981039346656037ull;
    const uint8_t *b = (const uint8_t *)series;
    for (size_t i = 0; i < nlen; i++) {
        h ^= b[i];
        h *= 1099511628211ull;
    }
    return (size_t)(h & (FILTER_BUCKETS - 1));
}

static spool_filter_entry *find_filter_locked(tsdbc_spool *s, const char *series, size_t nlen)
{
    if (s->filter_count == 0)
        return NULL;
    size_t b = filter_hash(series, nlen);
    for (spool_filter_entry *e = s->filter_buckets[b]; e; e = e->next) {
        if (e->series_len == nlen && memcmp(e->series, series, nlen) == 0)
            return e;
    }
    return NULL;
}

static bool any_filter_busy_locked(const tsdbc_spool *s)
{
    if (s->filter_count == 0)
        return false;
    for (size_t b = 0; b < FILTER_BUCKETS; b++) {
        for (const spool_filter_entry *e = s->filter_buckets[b]; e; e = e->next) {
            if (e->busy)
                return true;
        }
    }
    return false;
}

static bool get_filter_cfg(tsdbc_spool *s, const char *series, size_t nlen, tsdb_filter_cfg *out)
{
    bool found = false;
    pthread_mutex_lock(&s->mu);
    spool_filter_entry *e = find_filter_locked(s, series, nlen);
    if (e) {
        *out = e->cfg;
        found = true;
    }
    pthread_mutex_unlock(&s->mu);
    return found;
}

static void free_filter_entry(spool_filter_entry *e)
{
    if (!e)
        return;
    free(e->series);
    free(e->last_path);
    free(e);
}

static void unlink_filter_locked(tsdbc_spool *s, size_t b, spool_filter_entry *e)
{
    spool_filter_entry **pp = &s->filter_buckets[b];
    while (*pp && *pp != e)
        pp = &(*pp)->next;
    if (*pp == e) {
        *pp = e->next;
        s->filter_count--;
        free_filter_entry(e);
        s->filter_gen++;
    }
}

static void free_filters_locked(tsdbc_spool *s)
{
    for (size_t b = 0; b < FILTER_BUCKETS; b++) {
        spool_filter_entry *e = s->filter_buckets[b];
        while (e) {
            spool_filter_entry *nx = e->next;
            free_filter_entry(e);
            e = nx;
        }
        s->filter_buckets[b] = NULL;
    }
    s->filter_count = 0;
}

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

/* Fail-stop ("fsyncgate"). Once an fsync of a segment, of the cursor or of the directory has failed, the kernel may
 * have dropped the pages it could not write and cleared the error: a later fsync that returns 0 proves nothing, and
 * a write the spool acknowledged after it would be lost at the next power cut. So the spool stops: every write and
 * flush answers TSDB_ERR_IO, the drainer sends nothing more, no cursor or segment is written, close() writes
 * nothing, and stats report `failed` until the application closes the spool and opens it again, which recovers
 * from what is on disk. Called with s->mu held (or, in close, with the drainer joined). */
static int spool_fail_locked(tsdbc_spool *s, const char *what)
{
    if (SPOOL_MUT("fsyncignore")) /* main before cov-spool: the result was dropped and the spool went on */
        return 0;
    if (!s->failed) {
        s->failed = true;
        fprintf(stderr, "tsdb_spool: %s failed in %s: the spool stops until it is reopened\n", what, s->spool_dir);
    }
    s->last_error = TSDB_ERR_IO;
    if (SPOOL_MUT("nowake")) /* a BLOCK writer and a flush waiter parked now would sleep on */
        return TSDB_ERR_IO;
    pthread_cond_broadcast(&s->drain_cv);
    pthread_cond_broadcast(&s->space_cv);
    pthread_cond_broadcast(&s->flush_cv);
    return TSDB_ERR_IO;
}

/* The cursor is replaced atomically: the new file is written and synced under a temporary name, renamed, and the
 * rename made durable by a directory fsync before the call returns 0 (a cursor that went back would send acked
 * records again, and an older value could then win over a later write of another client). */
static int write_cursor_file(tsdbc_spool *s, uint64_t acked_seq)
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
    bool renamed = false;
    if (rc == 0 && SPOOL_MUT("currenamefirst")) { /* the name before its bytes are durable */
        if (rename(tmp_path, cur_path) != 0)
            rc = TSDB_ERR_IO;
        else
            renamed = true;
    }
    if (rc == 0 && fsync(fd) != 0) {
        close(fd);
        if (!renamed)
            unlink(tmp_path);
        if (spool_fail_locked(s, "fsync of the cursor") != 0)
            return TSDB_ERR_IO;
    } else {
        close(fd);
    }
    if (rc != 0) {
        unlink(tmp_path);
        return rc;
    }
    if (!renamed && rename(tmp_path, cur_path) != 0) {
        unlink(tmp_path);
        return TSDB_ERR_IO;
    }
    if (!SPOOL_MUT("curdirnosync") && fsync_dir(s->spool_dir) != 0)
        return spool_fail_locked(s, "fsync of the directory after the cursor");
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
    if (rc != 0) {
        close(fd);
        unlink(p);
        return rc;
    }
    if (s->fsync_writes && fsync(fd) != 0) {
        if (spool_fail_locked(s, "fsync of a new segment") != 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
    }
    /* Rotation: the old segment is synced before the next one takes records (its records are older), and the
     * directory after both names exist, so a power cut never keeps the new segment's records without the old ones
     * or loses the old segment's entry. Open and
     * initialize the new segment before closing s->write_fd so a failed rotation leaves the previously active
     * segment untouched and usable. */
    if (s->write_fd >= 0 && !SPOOL_MUT("rotatenosync") && fsync(s->write_fd) != 0) {
        if (spool_fail_locked(s, "fsync of a segment at rotation") != 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
    }
    if (!SPOOL_MUT("segdirnosync") && fsync_dir(s->spool_dir) != 0) {
        if (spool_fail_locked(s, "fsync of the directory after a new segment") != 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
    }
    if (s->write_fd >= 0)
        close(s->write_fd);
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

static int append_frame_to_disk_locked(tsdbc_spool *s, const uint8_t *frame, uint32_t frame_len, uint64_t orig_records)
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
    if (rc != 0) {
        int e = errno;
        truncate_quiet(s->write_fd, cur->write_off);
        /* EIO: writeback of this file failed and its earlier pages may be gone too (ENOSPC and the like are not
         * that, and fail just the call) */
        return e == EIO && !SPOOL_MUT("weioplain") ? spool_fail_locked(s, "a write of a segment") : rc;
    }
    if (s->fsync_writes && fsync(s->write_fd) != 0) {
        truncate_quiet(s->write_fd, cur->write_off);
        if (spool_fail_locked(s, "fsync of a segment") != 0)
            return TSDB_ERR_IO;
    }
    cur->write_off += frame_len;
    cur->records += orig_records;
    s->disk_bytes += frame_len;
    return 0;
}

/* ------------------------------------------------------------------ memory ring & compressed spill */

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

typedef struct spill_series_grp {
    const uint8_t *name;
    uint16_t name_len;
    const uint8_t *path;
    uint16_t path_len;
    tsdb_type type;
    bool any_nulls;
    uint32_t orig_records;
    size_t total_rows;
    size_t *rec_indices;
    size_t nrec;
    size_t cap;
} spill_series_grp;

static uint64_t series_name_hash(const uint8_t *name, size_t nlen)
{
    return fnv1a_bytes(14695981039346656037ull, name, nlen);
}

/* Packs all records currently in s->ring into one ZSTD-compressed FLAG_BATCH frame if strictly smaller
 * than s->mem_bytes. Returns 0 with *frame_out != NULL on success, 0 with *frame_out == NULL to fall back. */
static int build_spill_batch_locked(const tsdbc_spool *s, uint8_t **frame_out, uint32_t *frame_len_out,
                                    uint64_t *orig_recs_out)
{
    *frame_out = NULL;
    *frame_len_out = 0;
    *orig_recs_out = 0;

    if (s->compression == 0 || s->ring_count < 2)
        return 0;

    size_t nring = s->ring_count;
    parsed_hdr *hdrs = calloc(nring, sizeof *hdrs);
    if (!hdrs)
        return 0;

    /* Open-addressing hash table sized >= 2 * nring (power of 2) for O(1) expected group lookup. */
    size_t ht_cap = 16;
    while (ht_cap < nring * 2 && ht_cap <= (SIZE_MAX >> 1))
        ht_cap <<= 1;
    size_t *ht = malloc(ht_cap * sizeof *ht);
    if (!ht) {
        free(hdrs);
        return 0;
    }
    for (size_t i = 0; i < ht_cap; i++)
        ht[i] = SIZE_MAX;

    spill_series_grp *grps = NULL;
    size_t ngrps = 0, gcap = 0;
    uint64_t total_orig = 0;
    bool ok = true;

    for (size_t i = 0; i < nring; i++) {
        const mem_rec *mr = &s->ring[(s->ring_head + i) % s->ring_cap];
        uint32_t plen = mr->frame_len - SPOOL_FRAME_HDR_LEN;
        if (!parse_payload_hdr(mr->frame + SPOOL_FRAME_HDR_LEN, plen, &hdrs[i]) ||
            (hdrs[i].flags & SPOOL_FLAG_BATCH)) {
            ok = false;
            break;
        }
        total_orig += 1;
        /* Group strictly by series name (tsdb series names are database-wide unique). If the same
         * name appears with a differing path or type in one ring spill, fall back to raw FIFO frames
         * so interleaved writes to the same series are never reordered across last-write-wins. */
        uint64_t kh = series_name_hash(hdrs[i].name, hdrs[i].name_len);
        size_t slot = (size_t)(kh & (ht_cap - 1));
        size_t found = SIZE_MAX;
        while (ht[slot] != SIZE_MAX) {
            size_t g = ht[slot];
            if (grps[g].name_len == hdrs[i].name_len && memcmp(grps[g].name, hdrs[i].name, hdrs[i].name_len) == 0) {
                if (grps[g].type != hdrs[i].type || grps[g].path_len != hdrs[i].path_len ||
                    (hdrs[i].path_len > 0 && memcmp(grps[g].path, hdrs[i].path, hdrs[i].path_len) != 0)) {
                    ok = false;
                }
                found = g;
                break;
            }
            slot = (slot + 1) & (ht_cap - 1);
        }
        if (!ok)
            break;
        if (found == SIZE_MAX) {
            if (ngrps == gcap) {
                size_t nc = gcap ? gcap * 2 : 16;
                spill_series_grp *ng = realloc(grps, nc * sizeof *ng);
                if (!ng) {
                    ok = false;
                    break;
                }
                grps = ng;
                gcap = nc;
            }
            found = ngrps++;
            memset(&grps[found], 0, sizeof grps[found]);
            grps[found].name = hdrs[i].name;
            grps[found].name_len = hdrs[i].name_len;
            grps[found].path = hdrs[i].path;
            grps[found].path_len = hdrs[i].path_len;
            grps[found].type = hdrs[i].type;
            ht[slot] = found;
        }
        spill_series_grp *g = &grps[found];
        if (g->nrec == g->cap) {
            size_t nc = g->cap ? g->cap * 2 : 8;
            size_t *ni = realloc(g->rec_indices, nc * sizeof *ni);
            if (!ni) {
                ok = false;
                break;
            }
            g->rec_indices = ni;
            g->cap = nc;
        }
        g->rec_indices[g->nrec++] = i;
        g->orig_records += 1;
        if (g->total_rows > UINT32_MAX - hdrs[i].row_count) {
            ok = false;
            break;
        }
        g->total_rows += hdrs[i].row_count;
        if (hdrs[i].flags & SPOOL_FLAG_VALID)
            g->any_nulls = true;
    }
    free(ht);

    if (!ok || total_orig == 0 || total_orig > UINT32_MAX || ngrps == 0 || ngrps > UINT32_MAX) {
        for (size_t g = 0; g < ngrps; g++)
            free(grps[g].rec_indices);
        free(grps);
        free(hdrs);
        return 0;
    }

    /* Cap uncompressed batch body to bound memory and mutex hold time during ring spills;
     * rings whose unpacked body exceeds the cap fall back to spilling their individual frames. */
    uint64_t batch_raw_cap =
        s->mem_limit <= (SPOOL_MAX_BATCH_RAW_BYTES / 4u) ? (s->mem_limit * 4u) : SPOOL_MAX_BATCH_RAW_BYTES;
    if (batch_raw_cap < ((uint64_t)4 << 20))
        batch_raw_cap = (uint64_t)4 << 20;
    if (batch_raw_cap > SPOOL_MAX_BATCH_RAW_BYTES)
        batch_raw_cap = SPOOL_MAX_BATCH_RAW_BYTES;

    /* Compute upper bound on uncompressed batch body */
    uint64_t body_cap = 4u;
    for (size_t g = 0; g < ngrps; g++) {
        body_cap += (uint64_t)SPOOL_BATCH_SER_HDR_LEN + grps[g].name_len + grps[g].path_len +
                    spool_reshape_bound(grps[g].total_rows, grps[g].type, grps[g].any_nulls);
        if (body_cap > batch_raw_cap) {
            ok = false;
            break;
        }
    }

    uint8_t *body = ok ? malloc((size_t)body_cap) : NULL;
    if (!body)
        ok = false;

    size_t boff = 0;
    if (ok) {
        put_u32_le(body, (uint32_t)ngrps);
        boff = 4;
        for (size_t g = 0; g < ngrps && ok; g++) {
            const spill_series_grp *sg = &grps[g];
            size_t nrows = sg->total_rows;
            size_t w = value_wire_width(sg->type);
            size_t vb = sg->any_nulls ? ((nrows + 7u) / 8u) : 0u;
            int64_t *ts_all = malloc(nrows * sizeof *ts_all);
            uint8_t *vals_all = malloc(nrows * w);
            uint8_t *valid_all = sg->any_nulls ? calloc(vb, 1) : NULL;
            if (!ts_all || !vals_all || (sg->any_nulls && !valid_all)) {
                free(ts_all);
                free(vals_all);
                free(valid_all);
                ok = false;
                break;
            }
            size_t pos = 0;
            for (size_t k = 0; k < sg->nrec; k++) {
                const parsed_hdr *h = &hdrs[sg->rec_indices[k]];
                int64_t *rts = NULL;
                uint8_t *rvals = NULL;
                uint8_t *rvalid = NULL;
                if (unpack_single_payload(h, &rts, &rvals, &rvalid) != 0) {
                    ok = false;
                    break;
                }
                memcpy(ts_all + pos, rts, (size_t)h->row_count * sizeof *ts_all);
                memcpy(vals_all + pos * w, rvals, (size_t)h->row_count * w);
                if (sg->any_nulls) {
                    for (uint32_t j = 0; j < h->row_count; j++) {
                        bool is_v = rvalid ? (((rvalid[j >> 3] >> (j & 7u)) & 1u) != 0) : true;
                        if (is_v)
                            valid_all[(pos + j) >> 3] |= (uint8_t)(1u << ((pos + j) & 7u));
                    }
                }
                pos += h->row_count;
                free(rts);
                free(rvals);
                free(rvalid);
            }
            if (ok) {
                uint8_t *sh = body + boff;
                sh[0] = (uint8_t)sg->type;
                sh[1] = sg->any_nulls ? SPOOL_FLAG_VALID : 0;
                put_u16_le(sh + 2, sg->name_len);
                put_u16_le(sh + 4, sg->path_len);
                put_u16_le(sh + 6, 0);
                put_u32_le(sh + 8, sg->orig_records);
                put_u32_le(sh + 12, (uint32_t)nrows);
                uint8_t *sp = sh + SPOOL_BATCH_SER_HDR_LEN;
                memcpy(sp, sg->name, sg->name_len);
                sp += sg->name_len;
                if (sg->path_len > 0) {
                    memcpy(sp, sg->path, sg->path_len);
                    sp += sg->path_len;
                }
                size_t slen = spool_reshape_from_le(nrows, sg->type, ts_all, vals_all, valid_all, sp);
                put_u32_le(sh + 16, (uint32_t)slen);
                boff = (size_t)(sp - body) + slen;
            }
            free(ts_all);
            free(vals_all);
            free(valid_all);
        }
    }

    for (size_t g = 0; g < ngrps; g++)
        free(grps[g].rec_indices);
    free(grps);
    free(hdrs);

    if (!ok || boff > batch_raw_cap) {
        free(body);
        return 0;
    }

    size_t zbound = ZSTD_compressBound(boff);
    uint8_t *zbuf = malloc(zbound);
    if (!zbuf) {
        free(body);
        return 0;
    }
    /* Cap locked spill ZSTD level at 3 so high user levels (e.g. 19) cannot stall writers under s->mu. */
    int spill_level = s->compression > 3 ? 3 : s->compression;
    size_t zlen = ZSTD_compress(zbuf, zbound, body, boff, spill_level);
    free(body);
    if (ZSTD_isError(zlen)) {
        free(zbuf);
        return 0;
    }

    uint64_t plen = (uint64_t)SPOOL_PAYLOAD_HDR_LEN + 4u + (uint64_t)zlen;
    uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
    /* Only emit FLAG_BATCH if strictly smaller than the raw ring frames and within limits. */
    if (plen > SPOOL_MAX_RECORD_PAYLOAD || flen >= s->mem_bytes || flen > s->max_bytes) {
        free(zbuf);
        return 0;
    }

    uint8_t *frame = malloc((size_t)flen);
    if (!frame) {
        free(zbuf);
        return 0;
    }
    const mem_rec *last = &s->ring[(s->ring_head + nring - 1) % s->ring_cap];
    put_u32_le(frame, (uint32_t)plen);
    put_u32_le(frame + 4, 0);
    uint8_t *p = frame + SPOOL_FRAME_HDR_LEN;
    put_u64_le(p, last->seq);
    p[8] = 0;
    p[9] = SPOOL_FLAG_BATCH;
    put_u16_le(p + 10, 0);
    put_u16_le(p + 12, 0);
    put_u16_le(p + 14, 0);
    put_u32_le(p + 16, (uint32_t)total_orig);
    put_u32_le(p + SPOOL_PAYLOAD_HDR_LEN, (uint32_t)boff);
    memcpy(p + SPOOL_PAYLOAD_HDR_LEN + 4, zbuf, zlen);
    free(zbuf);
    stamp_frame_seq(frame, (uint32_t)flen, last->seq);

    *frame_out = frame;
    *frame_len_out = (uint32_t)flen;
    *orig_recs_out = total_orig;
    return 0;
}

/* Makes every record appended to the segments durable: the active segment (the others were synced at rotation; every
 * segment's directory entry was synced when it was made, create_new_segment_locked). */
static int sync_segments_locked(tsdbc_spool *s)
{
    if (s->failed)
        return TSDB_ERR_IO;
    if (s->write_fd >= 0 && fsync(s->write_fd) != 0 && spool_fail_locked(s, "fsync of a segment") != 0)
        return TSDB_ERR_IO;
    return 0;
}

/* Spills all records in the memory ring to disk in FIFO order, using compressed FLAG_BATCH when smaller. */
static int spill_ring_to_disk_locked(tsdbc_spool *s, bool force_fsync)
{
    /* Never merge records currently in flight in drainer_thread into a FLAG_BATCH with later records:
     * FLAG_BATCH carries only its tail seq, so ack_up_to_locked(in_flight_seq) would leave in-flight
     * records unpopped inside the batch and re-send them (duplicating rows on dup-by-default/counter series). */
    while (s->ring_count > 0 && s->ring[s->ring_head].seq <= s->in_flight_seq) {
        mem_rec *r = &s->ring[s->ring_head];
        int rc = append_frame_to_disk_locked(s, r->frame, r->frame_len, 1);
        if (rc != 0)
            return rc;
        ring_pop_head_locked(s);
    }
    if (s->ring_count > 0) {
        uint8_t *bframe = NULL;
        uint32_t bflen = 0;
        uint64_t borig = 0;
        (void)build_spill_batch_locked(s, &bframe, &bflen, &borig);
        if (bframe) {
            int rc = append_frame_to_disk_locked(s, bframe, bflen, borig);
            free(bframe);
            if (rc != 0)
                return rc;
            while (s->ring_count > 0)
                ring_pop_head_locked(s);
        } else {
            while (s->ring_count > 0) {
                mem_rec *r = &s->ring[s->ring_head];
                int rc = append_frame_to_disk_locked(s, r->frame, r->frame_len, 1);
                if (rc != 0)
                    return rc;
                ring_pop_head_locked(s);
            }
        }
    }
    return force_fsync ? sync_segments_locked(s) : 0;
}

/* ------------------------------------------------------------------ DropOldest eviction */

static uint64_t queued_bytes_locked(const tsdbc_spool *s)
{
    return s->mem_bytes + s->disk_bytes;
}

/* Drops the oldest queued bytes (disk segments first, then memory ring) until at least `need`
 * bytes are freed, keeping DropOldest within max_bytes. */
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
        if (seg_rem <= need - freed) {
            /* Fast O(1) whole-segment drop */
            s->disk_bytes -= seg_rem;
            s->queued_records -= seg->records;
            s->dropped_records += seg->records;
            s->dropped_bytes += seg_rem;
            freed += seg_rem;
            unlink_oldest_segment_locked(s);
            continue;
        }
        int fd = ensure_read_fd_locked(s);
        if (fd < 0)
            return TSDB_ERR_IO;
        uint8_t hdr28[SPOOL_FRAME_HDR_LEN + SPOOL_PAYLOAD_HDR_LEN];
        size_t got = 0;
        int rc = pread_full(fd, hdr28, sizeof hdr28, seg->read_off, &got);
        if (rc != 0 || got != sizeof hdr28) {
            s->disk_bytes -= seg_rem;
            s->queued_records -= seg->records;
            s->dropped_records += seg->records;
            s->dropped_bytes += seg_rem;
            freed += seg_rem;
            unlink_oldest_segment_locked(s);
            continue;
        }
        uint32_t plen = get_u32_le(hdr28);
        uint64_t rseq = get_u64_le(hdr28 + SPOOL_FRAME_HDR_LEN);
        uint64_t rorig = orig_records_from_hdr28(hdr28);
        if (rorig > seg->records)
            rorig = seg->records;
        uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        if (flen > seg_rem)
            flen = seg_rem;
        seg->read_off += flen;
        seg->records -= rorig;
        s->disk_bytes -= flen;
        s->queued_records -= rorig;
        s->dropped_records += rorig;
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
        if (rseq > s->acked_seq)
            s->acked_seq = rseq; /* ring records never reached disk, so cursor_dirty stays unchanged */
        freed += flen;
    }

    if (freed > 0) {
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
    return 0;
}

/* ------------------------------------------------------------------ drainer peeking, unpacking & acking */

typedef struct peek_frame {
    uint64_t seq;
    uint8_t *payload;
    uint32_t payload_len;
    parsed_hdr hdr;
} peek_frame;

static void free_peek_frames(peek_frame *frames, size_t n)
{
    for (size_t i = 0; i < n; i++)
        free(frames[i].payload);
}

static bool same_series_hdr(const parsed_hdr *a, const parsed_hdr *b)
{
    return a->type == b->type && a->name_len == b->name_len && a->path_len == b->path_len &&
           memcmp(a->name, b->name, a->name_len) == 0 &&
           (a->path_len == 0 || memcmp(a->path, b->path, a->path_len) == 0);
}

/* Peeks raw framed payloads under s->mu without decompressing: either 1 FLAG_BATCH frame,
 * or 1..SPOOL_COALESCE_RECORDS consecutive single-series frames sharing (name, type, path). */
static int peek_frames_locked(tsdbc_spool *s, peek_frame *out, size_t *nout)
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
                return count > 0 ? 0 : SPOOL_ERR_LOCAL_CORRUPT;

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
            parsed_hdr ph;
            if (frame_crc32c(plen, payload) != want_crc || !parse_payload_hdr(payload, plen, &ph)) {
                free(payload);
                return count > 0 ? 0 : SPOOL_ERR_LOCAL_CORRUPT;
            }
            if (ph.flags & SPOOL_FLAG_BATCH) {
                if (count > 0) {
                    free(payload);
                    break;
                }
                out[0].seq = ph.seq;
                out[0].payload = payload;
                out[0].payload_len = plen;
                out[0].hdr = ph;
                *nout = 1;
                return 0;
            }
            if (count > 0 && (!same_series_hdr(&out[0].hdr, &ph) || total_rows + ph.row_count > SPOOL_COALESCE_ROWS)) {
                free(payload);
                break;
            }
            out[count].seq = ph.seq;
            out[count].payload = payload;
            out[count].payload_len = plen;
            out[count].hdr = ph;
            count++;
            total_rows += ph.row_count;
            total_bytes += plen;
            off += (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        }
    } else if (s->ring_count > 0) {
        for (size_t i = 0; i < s->ring_count && count < SPOOL_COALESCE_RECORDS; i++) {
            const mem_rec *mr = &s->ring[(s->ring_head + i) % s->ring_cap];
            uint32_t plen = mr->frame_len - SPOOL_FRAME_HDR_LEN;
            if (count > 0 && total_bytes + plen > SPOOL_COALESCE_BYTES)
                break;
            parsed_hdr ph;
            if (!parse_payload_hdr(mr->frame + SPOOL_FRAME_HDR_LEN, plen, &ph))
                return count > 0 ? 0 : SPOOL_ERR_LOCAL_CORRUPT;
            if (count > 0 && (!same_series_hdr(&out[0].hdr, &ph) || total_rows + ph.row_count > SPOOL_COALESCE_ROWS))
                break;
            uint8_t *payload = malloc(plen);
            if (!payload)
                return count > 0 ? 0 : TSDB_ERR_NOMEM;
            memcpy(payload, mr->frame + SPOOL_FRAME_HDR_LEN, plen);
            parse_payload_hdr(payload, plen, &ph);
            out[count].seq = ph.seq;
            out[count].payload = payload;
            out[count].payload_len = plen;
            out[count].hdr = ph;
            count++;
            total_rows += ph.row_count;
            total_bytes += plen;
        }
    }

    *nout = count;
    return 0;
}

/* Advances the queue head past all frames with seq <= up_to_seq.
 * If split_batch is true, credits `batch_drained` to drained_records and `batch_rejected` to rejected_records
 * when popping a single FLAG_BATCH frame whose orig_records == batch_drained + batch_rejected. */
static void ack_up_to_locked(tsdbc_spool *s, uint64_t up_to_seq, bool rejected, bool split_batch,
                             uint64_t batch_drained, uint64_t batch_rejected)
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
        uint8_t hdr28[SPOOL_FRAME_HDR_LEN + SPOOL_PAYLOAD_HDR_LEN];
        size_t got = 0;
        if (pread_full(fd, hdr28, sizeof hdr28, seg->read_off, &got) != 0 || got != sizeof hdr28)
            break;
        uint32_t plen = get_u32_le(hdr28);
        uint64_t rseq = get_u64_le(hdr28 + SPOOL_FRAME_HDR_LEN);
        if (rseq > s->acked_seq)
            break;
        uint64_t rorig = orig_records_from_hdr28(hdr28);
        if (rorig > seg->records)
            rorig = seg->records;
        uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        uint64_t rem = seg->write_off - seg->read_off;
        if (flen > rem)
            flen = rem;
        seg->read_off += flen;
        seg->records -= rorig;
        s->disk_bytes -= flen;
        s->queued_records -= rorig;
        if (split_batch && rseq == up_to_seq && batch_drained + batch_rejected == rorig) {
            s->drained_records += batch_drained;
            s->rejected_records += batch_rejected;
            if (batch_drained > 0)
                s->drained_bytes += flen;
        } else if (rejected) {
            s->rejected_records += rorig;
        } else {
            s->drained_records += rorig;
            s->drained_bytes += flen;
        }
        disk_popped += rorig;
        popped += rorig;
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
        if (!s->failed && s->acked_seq > s->persisted_acked_seq &&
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

static int send_rows_to_conn(tsdbc_spool *s, tsdbc *conn, sid_cache *cache, const uint8_t *name_bytes,
                             uint16_t name_len, const uint8_t *path_bytes, uint16_t path_len, tsdb_type type,
                             const int64_t *ts, const uint8_t *vals_le, const uint8_t *valid, size_t n)
{
    char *name = malloc((size_t)name_len + 1);
    if (!name)
        return TSDB_ERR_NOMEM;
    memcpy(name, name_bytes, name_len);
    name[name_len] = '\0';

    char *path = NULL;
    if (path_len > 0) {
        path = malloc((size_t)path_len + 1);
        if (!path) {
            free(name);
            return TSDB_ERR_NOMEM;
        }
        memcpy(path, path_bytes, path_len);
        path[path_len] = '\0';
    }

    tsdb_sid sid = TSDB_SID_NONE;
    if (!sid_cache_get(cache, name, name_len, type, path ? path : "", path_len, &sid)) {
        tsdb_filter_cfg fcfg;
        bool has_filter =
            (type == TSDB_FLOAT32 || type == TSDB_FLOAT64) && get_filter_cfg(s, name, name_len, &fcfg);
        if (has_filter && tsdbc_server_version(conn) < 17) {
            fprintf(stderr,
                    "tsdb_spool: server speaks protocol %u (< 17); inserting filtered series %s without "
                    "server-side filter declaration\n",
                    tsdbc_server_version(conn), name);
            has_filter = false;
        }
        int rc;
        if (has_filter) {
            tsdb_lossy lossy;
            (void)tsdb_filter_cfg_to_lossy(&fcfg, TSDB_LOSSY_TS_ALL, &lossy);
            rc = tsdbc_series_create_lossy(conn, name, type, path, 0, &lossy, &sid);
            if (rc == TSDB_ERR_INVALID) {
                /* Existing series (lossless, different flags, or different lossy history).
                 * Look it up; if type matches, declare the filter from the earliest timestamp in this
                 * batch so spooled backlog rows are properly flagged by queries. */
                int64_t first_ts = TSDB_LOSSY_TS_NOW;
                if (n > 0) {
                    first_ts = ts[0];
                    for (size_t ti = 1; ti < n; ti++) {
                        if (ts[ti] < first_ts)
                            first_ts = ts[ti];
                    }
                }
                int lrc = tsdbc_series(conn, name, 0, &sid);
                if (lrc == 0) {
                    tsdb_type actual = TSDB_FLOAT32;
                    int trc = tsdbc_series_type(conn, sid, &actual);
                    if (trc == 0) {
                        if (actual == type) {
                            tsdb_lossy cur;
                            int grc = tsdbc_series_lossy(conn, sid, &cur);
                            if (grc == 0) {
                                if (cur.mode == lossy.mode && cur.band == lossy.band &&
                                    cur.max_gap_ms == lossy.max_gap_ms) {
                                    rc = 0;
                                } else {
                                    tsdb_lossy eff_lossy = lossy;
                                    eff_lossy.from_ts = first_ts;
                                    int64_t eff = 0;
                                    rc = tsdbc_series_set_lossy(conn, sid, &eff_lossy, &eff);
                                    if (rc == TSDB_ERR_INVALID && first_ts != TSDB_LOSSY_TS_NOW) {
                                        /* History already has a later entry (even if reset to NONE); fall back to NOW. */
                                        eff_lossy.from_ts = TSDB_LOSSY_TS_NOW;
                                        rc = tsdbc_series_set_lossy(conn, sid, &eff_lossy, &eff);
                                    }
                                    if (rc == TSDB_ERR_INVALID) {
                                        /* History full or server refused declaration; type already matched,
                                         * so insert rows rather than silently discarding user data. */
                                        fprintf(stderr,
                                                "tsdb_spool: could not declare filter on existing series %s: %s "
                                                "(inserting rows)\n",
                                                name, tsdbc_strerror(rc));
                                        rc = 0;
                                    }
                                }
                            } else if (grc != TSDB_ERR_NOTFOUND && grc != TSDB_ERR_INVALID) {
                                rc = grc;
                            }
                        }
                    } else if (trc != TSDB_ERR_NOTFOUND && trc != TSDB_ERR_INVALID) {
                        rc = trc;
                    }
                } else if (lrc != TSDB_ERR_NOTFOUND && lrc != TSDB_ERR_INVALID) {
                    rc = lrc;
                }
            }
        } else {
            rc = tsdbc_series_create(conn, name, type, path, &sid);
            if (rc == TSDB_ERR_INVALID) {
                /* Existing series may carry flags (e.g. TSDB_SERIES_UNIQUE_TS); accept if type matches.
                 * Preserve the original TSDB_ERR_INVALID on NOTFOUND/INVALID so permanent rejections
                 * (e.g. invalid volume path on a non-existent series) never turn into endless retries,
                 * while propagating transient lookup errors (e.g. IO/UNAVAILABLE) so the drainer retries. */
                int lrc = tsdbc_series(conn, name, 0, &sid);
                if (lrc == 0) {
                    tsdb_type actual = TSDB_FLOAT32;
                    int trc = tsdbc_series_type(conn, sid, &actual);
                    if (trc == 0) {
                        if (actual == type)
                            rc = 0;
                    } else if (trc != TSDB_ERR_NOTFOUND && trc != TSDB_ERR_INVALID) {
                        rc = trc;
                    }
                } else if (lrc != TSDB_ERR_NOTFOUND && lrc != TSDB_ERR_INVALID) {
                    rc = lrc;
                }
            }
        }
        if (rc != 0) {
            free(name);
            free(path);
            return rc;
        }
        sid_cache_put(cache, name, name_len, type, path ? path : "", path_len, sid);
    }
    free(name);
    free(path);

    size_t w = value_wire_width(type);
    uint8_t *val_host = malloc(n * w);
    if (!val_host)
        return TSDB_ERR_NOMEM;

    switch (type) {
    case TSDB_FLOAT32: {
        float *dst = (float *)val_host;
        for (size_t i = 0; i < n; i++) {
            uint32_t bits = get_u32_le(vals_le + i * 4u);
            memcpy(&dst[i], &bits, 4);
        }
        break;
    }
    case TSDB_FLOAT64: {
        double *dst = (double *)val_host;
        for (size_t i = 0; i < n; i++) {
            uint64_t bits = get_u64_le(vals_le + i * 8u);
            memcpy(&dst[i], &bits, 8);
        }
        break;
    }
    case TSDB_INT64:
    case TSDB_COUNTER: {
        int64_t *dst = (int64_t *)val_host;
        for (size_t i = 0; i < n; i++)
            dst[i] = (int64_t)get_u64_le(vals_le + i * 8u);
        break;
    }
    case TSDB_BOOL:
        memcpy(val_host, vals_le, n);
        break;
    case TSDB_STATE: {
        uint32_t *dst = (uint32_t *)val_host;
        for (size_t i = 0; i < n; i++)
            dst[i] = get_u32_le(vals_le + i * 4u);
        break;
    }
    }

    int rc;
    if (type == TSDB_FLOAT32 && !valid) {
        rc = tsdbc_insert_series(conn, sid, ts, (const float *)val_host, n);
    } else {
        tsdb_values v = {.type = type, .values = val_host, .valid = valid};
        rc = tsdbc_insert_series_values(conn, sid, ts, &v, n);
    }
    free(val_host);
    return rc;
}

static int send_single_frames(tsdbc_spool *s, tsdbc *conn, sid_cache *cache, const peek_frame *frames, size_t nframes)
{
    const parsed_hdr *head = &frames[0].hdr;
    size_t total_rows = 0;
    bool any_nulls = false;
    for (size_t i = 0; i < nframes; i++) {
        total_rows += frames[i].hdr.row_count;
        if (frames[i].hdr.flags & SPOOL_FLAG_VALID)
            any_nulls = true;
    }

    size_t w = value_wire_width(head->type);
    int64_t *ts_all = malloc(total_rows * sizeof *ts_all);
    uint8_t *vals_all = malloc(total_rows * w);
    uint8_t *valid_all = any_nulls ? calloc((total_rows + 7u) / 8u, 1) : NULL;
    if (!ts_all || !vals_all || (any_nulls && !valid_all)) {
        free(ts_all);
        free(vals_all);
        free(valid_all);
        return TSDB_ERR_NOMEM;
    }

    size_t pos = 0;
    int rc = 0;
    for (size_t r = 0; r < nframes; r++) {
        int64_t *rts = NULL;
        uint8_t *rvals = NULL;
        uint8_t *rvalid = NULL;
        rc = unpack_single_payload(&frames[r].hdr, &rts, &rvals, &rvalid);
        if (rc != 0)
            break;
        uint32_t nr = frames[r].hdr.row_count;
        memcpy(ts_all + pos, rts, (size_t)nr * sizeof *ts_all);
        memcpy(vals_all + pos * w, rvals, (size_t)nr * w);
        if (any_nulls) {
            for (uint32_t i = 0; i < nr; i++) {
                bool is_v = rvalid ? (((rvalid[i >> 3] >> (i & 7u)) & 1u) != 0) : true;
                if (is_v)
                    valid_all[(pos + i) >> 3] |= (uint8_t)(1u << ((pos + i) & 7u));
            }
        }
        pos += nr;
        free(rts);
        free(rvals);
        free(rvalid);
    }

    if (rc == 0) {
        rc = send_rows_to_conn(s, conn, cache, head->name, head->name_len, head->path, head->path_len, head->type,
                               ts_all, vals_all, valid_all, total_rows);
    }

    free(ts_all);
    free(vals_all);
    free(valid_all);
    return rc;
}

static bool is_permanent_record_error(int rc)
{
    return rc == TSDB_ERR_DROPPED || rc == TSDB_ERR_SUMMARIZED || rc == TSDB_ERR_INVALID;
}

/* Decompresses and drains a FLAG_BATCH frame series by series (permanent errors reject at
 * series-block granularity within the batch). Returns 0 once every series in the batch either
 * succeeded or was permanently rejected, setting *drained_out, *rejected_out, and *last_perm_err.
 * Returns SPOOL_ERR_LOCAL_CORRUPT on corrupt batch payload, or a transient/wire error code if the
 * connection or server failed mid-batch. */
static int send_batch_frame(tsdbc_spool *sp, tsdbc *conn, sid_cache *cache, const peek_frame *frame,
                            uint64_t *drained_out, uint64_t *rejected_out, int *last_perm_err)
{
    *drained_out = 0;
    *rejected_out = 0;
    *last_perm_err = 0;

    uint32_t raw_len = get_u32_le(frame->hdr.body);
    uint8_t *body = malloc(raw_len);
    if (!body)
        return TSDB_ERR_NOMEM;
    size_t dlen = ZSTD_decompress(body, raw_len, frame->hdr.body + 4, frame->hdr.body_len - 4);
    if (ZSTD_isError(dlen) || dlen != raw_len || raw_len < 4u) {
        free(body);
        return SPOOL_ERR_LOCAL_CORRUPT;
    }

    uint32_t nseries = get_u32_le(body);
    if (nseries == 0) {
        free(body);
        return SPOOL_ERR_LOCAL_CORRUPT;
    }

    /* Pre-validate entire batch layout and reshape bounds before allocating or sending anything. */
    size_t off = 4;
    uint64_t sum_orig = 0;
    for (uint32_t s = 0; s < nseries; s++) {
        if (off + SPOOL_BATCH_SER_HDR_LEN > raw_len) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        const uint8_t *sh = body + off;
        uint8_t vt = sh[0];
        uint8_t sf = sh[1];
        uint16_t nlen = get_u16_le(sh + 2);
        uint16_t plen = get_u16_le(sh + 4);
        uint16_t resv = get_u16_le(sh + 6);
        uint32_t orig_recs = get_u32_le(sh + 8);
        uint32_t nrows = get_u32_le(sh + 12);
        uint32_t slen = get_u32_le(sh + 16);
        if (!valid_value_type(vt) || (sf & ~SPOOL_FLAG_VALID) != 0 || resv != 0 || nlen == 0 || orig_recs == 0 ||
            nrows == 0) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        bool has_valid = (sf & SPOOL_FLAG_VALID) != 0;
        uint64_t min_slen = spool_reshape_min(nrows, (tsdb_type)vt, has_valid);
        uint64_t max_slen = spool_reshape_bound(nrows, (tsdb_type)vt, has_valid);
        if ((uint64_t)slen < min_slen || (uint64_t)slen > max_slen) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        uint64_t next = (uint64_t)off + SPOOL_BATCH_SER_HDR_LEN + nlen + plen + slen;
        if (next > raw_len) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        const uint8_t *nm = sh + SPOOL_BATCH_SER_HDR_LEN;
        if (memchr(nm, 0, nlen) != NULL) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        if (plen > 0 && memchr(nm + nlen, 0, plen) != NULL) {
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }
        sum_orig += orig_recs;
        off = (size_t)next;
    }
    if (off != raw_len || sum_orig != frame->hdr.row_count) {
        free(body);
        return SPOOL_ERR_LOCAL_CORRUPT;
    }

    off = 4;
    for (uint32_t s = 0; s < nseries; s++) {
        const uint8_t *sh = body + off;
        tsdb_type vt = (tsdb_type)sh[0];
        bool has_valid = (sh[1] & SPOOL_FLAG_VALID) != 0;
        uint16_t nlen = get_u16_le(sh + 2);
        uint16_t plen = get_u16_le(sh + 4);
        uint32_t orig_recs = get_u32_le(sh + 8);
        uint32_t nrows = get_u32_le(sh + 12);
        uint32_t slen = get_u32_le(sh + 16);
        const uint8_t *nm = sh + SPOOL_BATCH_SER_HDR_LEN;
        const uint8_t *pt = nm + nlen;
        const uint8_t *shaped = pt + plen;
        off += SPOOL_BATCH_SER_HDR_LEN + nlen + plen + slen;

        size_t w = value_wire_width(vt);
        size_t vb = has_valid ? (((size_t)nrows + 7u) / 8u) : 0u;
        int64_t *ts = malloc((size_t)nrows * sizeof *ts);
        uint8_t *vals = malloc((size_t)nrows * w);
        uint8_t *valid = has_valid ? malloc(vb) : NULL;
        if (!ts || !vals || (has_valid && !valid)) {
            free(ts);
            free(vals);
            free(valid);
            free(body);
            return TSDB_ERR_NOMEM;
        }
        if (!spool_unshape_to_le(shaped, slen, nrows, vt, has_valid, ts, vals, valid)) {
            free(ts);
            free(vals);
            free(valid);
            free(body);
            return SPOOL_ERR_LOCAL_CORRUPT;
        }

        int rc = send_rows_to_conn(sp, conn, cache, nm, nlen, pt, plen, vt, ts, vals, valid, nrows);
        free(ts);
        free(vals);
        free(valid);

        if (rc == 0) {
            *drained_out += orig_recs;
        } else if (is_permanent_record_error(rc)) {
            *rejected_out += orig_recs;
            *last_perm_err = rc;
        } else {
            free(body);
            return rc;
        }
    }

    free(body);
    return 0;
}

/* Applies +-20% pseudo-random jitter to reconnect backoff to avoid thundering herds. */
static uint64_t jitter_backoff_ms(int base_ms, uint64_t *rng)
{
    if (base_ms <= 1)
        return (uint64_t)(base_ms < 0 ? 0 : base_ms);
    *rng ^= *rng << 13;
    *rng ^= *rng >> 7;
    *rng ^= *rng << 17;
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

/* Called while holding s->mu right after peek_frames_locked detects framing/CRC corruption
 * (frame length cannot be trusted, so the remainder of the head segment must be dropped). */
static void drop_corrupt_head_locked(tsdbc_spool *s)
{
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
    } else if (s->ring_count > 0) {
        uint64_t rseq = s->ring[s->ring_head].seq;
        uint32_t flen = s->ring[s->ring_head].frame_len;
        ring_pop_head_locked(s);
        s->queued_records -= 1;
        s->dropped_records += 1;
        s->dropped_bytes += flen;
        s->corrupt_frames += 1;
        if (rseq > s->acked_seq)
            s->acked_seq = rseq;
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
}

/* Skips ONLY the single corrupt frame with seq == bad_seq after decompression/unshape failed
 * outside s->mu. If concurrent DropOldest eviction already removed bad_seq, this is a no-op so
 * we never drop an unrelated valid segment or valid subsequent frames in the same segment. */
static void skip_corrupt_frame_locked(tsdbc_spool *s, uint64_t bad_seq)
{
    while (s->nsegs > 0 && (s->segs[0].records == 0 || s->segs[0].read_off >= s->segs[0].write_off))
        unlink_oldest_segment_locked(s);

    if (s->nsegs > 0) {
        disk_seg *seg = &s->segs[0];
        int fd = ensure_read_fd_locked(s);
        if (fd < 0)
            return;
        uint8_t hdr28[SPOOL_FRAME_HDR_LEN + SPOOL_PAYLOAD_HDR_LEN];
        size_t got = 0;
        if (pread_full(fd, hdr28, sizeof hdr28, seg->read_off, &got) != 0 || got != sizeof hdr28)
            return;
        uint32_t plen = get_u32_le(hdr28);
        uint64_t rseq = get_u64_le(hdr28 + SPOOL_FRAME_HDR_LEN);
        if (rseq != bad_seq)
            return;
        uint64_t rorig = orig_records_from_hdr28(hdr28);
        if (rorig > seg->records)
            rorig = seg->records;
        uint64_t rem = seg->write_off - seg->read_off;
        uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
        if (flen > rem)
            flen = rem;
        seg->read_off += flen;
        seg->records -= rorig;
        s->disk_bytes -= flen;
        s->queued_records -= rorig;
        s->dropped_records += rorig;
        s->dropped_bytes += flen;
        s->corrupt_frames += 1;
        if (rseq > s->acked_seq)
            s->acked_seq = rseq;
        bool unlinked = false;
        if (seg->read_off >= seg->write_off || seg->records == 0) {
            unlink_oldest_segment_locked(s);
            unlinked = true;
        }
        s->cursor_dirty = true;
        s->acks_since_cursor += rorig;
        if (!s->failed && s->acked_seq > s->persisted_acked_seq &&
            (unlinked || s->nsegs == 0 || s->acks_since_cursor >= SPOOL_CURSOR_EVERY)) {
            if (write_cursor_file(s, s->acked_seq) == 0) {
                s->persisted_acked_seq = s->acked_seq;
                s->acks_since_cursor = 0;
                s->cursor_dirty = false;
            }
        }
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    } else if (s->ring_count > 0 && s->ring[s->ring_head].seq == bad_seq) {
        uint32_t flen = s->ring[s->ring_head].frame_len;
        ring_pop_head_locked(s);
        s->queued_records -= 1;
        s->dropped_records += 1;
        s->dropped_bytes += flen;
        s->corrupt_frames += 1;
        if (bad_seq > s->acked_seq)
            s->acked_seq = bad_seq;
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
}

static void *drainer_main(void *arg)
{
    tsdbc_spool *s = arg;
    tsdbc *conn = NULL;
    sid_cache cache = {0};
    peek_frame batch[SPOOL_COALESCE_RECORDS];
    peek_frame retry_batch[SPOOL_COALESCE_RECORDS];
    size_t retry_nbatch = 0;
    uint64_t next_idemp_seq = 0;
    uint64_t retry_base_seq = 0;
    uint32_t retry_attempt = 0;
    uint64_t cached_filter_gen = 0;
    uint8_t spool_session[16];
    tsdbc_spool_random_session(spool_session);
    int backoff_ms = s->initial_backoff_ms;
    uint64_t rng = (uint64_t)mono_ms() ^ (uint64_t)(uintptr_t)s ^ 0x9e3779b97f4a7c15ull;
    if (rng == 0)
        rng = 1;

    for (;;) {
        size_t nbatch = 0;
        int peek_rc = 0;
        uint64_t cur_base_seq = next_idemp_seq;
        uint32_t cur_attempt = 0;

        pthread_mutex_lock(&s->mu);
        if (retry_nbatch == 0)
            s->in_flight_seq = 0;
        while (!s->closed && ((s->failed && !SPOOL_MUT("drainon")) || (s->queued_records == 0 && retry_nbatch == 0)))
            pthread_cond_wait(&s->drain_cv, &s->mu); /* a failed spool sends nothing more (spool_fail_locked) */
        if (s->closed) {
            s->in_flight_seq = 0;
            pthread_mutex_unlock(&s->mu);
            break;
        }
        if (retry_nbatch > 0 && (retry_batch[0].seq <= s->acked_seq || s->queued_records == 0)) {
            /* DropOldest evicted the in-flight batch while sleeping; discard and advance past its seqs. */
            next_idemp_seq += (uint64_t)retry_nbatch + 64u;
            free_peek_frames(retry_batch, retry_nbatch);
            retry_nbatch = 0;
            retry_attempt = 0;
            s->in_flight_seq = 0;
        }
        if (retry_nbatch == 0 && s->queued_records == 0) {
            s->in_flight_seq = 0;
            pthread_mutex_unlock(&s->mu);
            continue;
        }
        if (!conn) {
            /* Keep in_flight_seq pinned ONLY for an already-attempted retry_batch; never set it
             * before a connection exists so offline writes/spills pack cleanly into FLAG_BATCH. */
            s->in_flight_seq = (retry_nbatch > 0) ? retry_batch[retry_nbatch - 1].seq : 0;
            pthread_mutex_unlock(&s->mu);

            int rc = tsdbc_spool_connect(s->nodes, &s->conn_opts, spool_session, &conn);
            if (rc != 0) {
                pthread_mutex_lock(&s->mu);
                if (retry_nbatch == 0)
                    s->in_flight_seq = 0;
                s->connected = 0;
                if (!s->failed) /* a fail-stop keeps its error for stats */
                    s->last_error = rc;
                pthread_mutex_unlock(&s->mu);
                uint64_t wait_ms = jitter_backoff_ms(backoff_ms, &rng);
                backoff_ms = backoff_ms < s->max_backoff_ms / 2 ? backoff_ms * 2 : s->max_backoff_ms;
                sleep_backoff(s, (int64_t)wait_ms);
                continue;
            }
            (void)tsdbc_set_retry(conn, s->retry_budget_ms);
            (void)tsdbc_set_compression(conn, s->compression);
            sid_cache_clear(&cache);
            cached_filter_gen = 0;
            backoff_ms = s->initial_backoff_ms;
            pthread_mutex_lock(&s->mu);
            s->connected = 1;
            s->reconnects += 1;
            if (!s->failed) /* a fail-stop keeps its error for stats */
                s->last_error = 0;
            pthread_mutex_unlock(&s->mu);
            continue;
        }
        if (retry_nbatch > 0) {
            memcpy(batch, retry_batch, retry_nbatch * sizeof *batch);
            nbatch = retry_nbatch;
            retry_nbatch = 0;
            cur_base_seq = retry_base_seq;
            cur_attempt = retry_attempt;
        } else {
            peek_rc = peek_frames_locked(s, batch, &nbatch);
            if (peek_rc == SPOOL_ERR_LOCAL_CORRUPT)
                drop_corrupt_head_locked(s);
            cur_base_seq = next_idemp_seq;
            cur_attempt = 0;
        }
        if (s->filter_gen != cached_filter_gen) {
            sid_cache_clear(&cache);
            cached_filter_gen = s->filter_gen;
        }
        s->in_flight_seq = (peek_rc == 0 && nbatch > 0) ? batch[nbatch - 1].seq : 0;
        pthread_mutex_unlock(&s->mu);

        if (peek_rc != 0 || nbatch == 0) {
            if (peek_rc != SPOOL_ERR_LOCAL_CORRUPT)
                sleep_backoff(s, 50);
            continue;
        }

        tsdbc_spool_set_seq(conn, cur_base_seq, cur_attempt);

        if (nbatch == 1 && (batch[0].hdr.flags & SPOOL_FLAG_BATCH)) {
            uint64_t b_drained = 0, b_rejected = 0;
            int perm_err = 0;
            int rc = send_batch_frame(s, conn, &cache, &batch[0], &b_drained, &b_rejected, &perm_err);
            uint64_t bseq = batch[0].seq;
            if (rc == 0) {
                next_idemp_seq = tsdbc_spool_get_seq(conn);
                free_peek_frames(batch, nbatch);
                pthread_mutex_lock(&s->mu);
                if (!s->failed) /* a fail-stop keeps its error for stats */
                    s->last_error = perm_err;
                ack_up_to_locked(s, bseq, false, true, b_drained, b_rejected);
                pthread_mutex_unlock(&s->mu);
                backoff_ms = s->initial_backoff_ms;
                continue;
            }
            if (rc == SPOOL_ERR_LOCAL_CORRUPT) {
                free_peek_frames(batch, nbatch);
                pthread_mutex_lock(&s->mu);
                skip_corrupt_frame_locked(s, bseq);
                pthread_mutex_unlock(&s->mu);
                continue;
            }
            /* Transient error: keep exact batch + (session, base_seq) for idempotent retry after reconnect. */
            memcpy(retry_batch, batch, nbatch * sizeof *batch);
            retry_nbatch = nbatch;
            retry_base_seq = cur_base_seq;
            retry_attempt = cur_attempt + 1;
            tsdbc_close(conn);
            conn = NULL;
            sid_cache_clear(&cache);
            pthread_mutex_lock(&s->mu);
            s->in_flight_seq = retry_batch[retry_nbatch - 1].seq;
            s->connected = 0;
            if (!s->failed) /* a fail-stop keeps its error for stats */
                s->last_error = rc;
            pthread_mutex_unlock(&s->mu);
            uint64_t wait_ms = jitter_backoff_ms(backoff_ms, &rng);
            backoff_ms = backoff_ms < s->max_backoff_ms / 2 ? backoff_ms * 2 : s->max_backoff_ms;
            sleep_backoff(s, (int64_t)wait_ms);
            continue;
        }

        int rc = send_single_frames(s, conn, &cache, batch, nbatch);
        if (rc == 0) {
            next_idemp_seq = tsdbc_spool_get_seq(conn);
            uint64_t last_seq = batch[nbatch - 1].seq;
            free_peek_frames(batch, nbatch);
            pthread_mutex_lock(&s->mu);
            if (!s->failed)
                s->last_error = 0;
            ack_up_to_locked(s, last_seq, false, false, 0, 0);
            pthread_mutex_unlock(&s->mu);
            backoff_ms = s->initial_backoff_ms;
            continue;
        }

        if (rc == SPOOL_ERR_LOCAL_CORRUPT || is_permanent_record_error(rc)) {
            if (nbatch == 1) {
                uint64_t seq = batch[0].seq;
                free_peek_frames(batch, nbatch);
                pthread_mutex_lock(&s->mu);
                if (rc == SPOOL_ERR_LOCAL_CORRUPT) {
                    skip_corrupt_frame_locked(s, seq);
                } else {
                    if (!s->failed) /* a fail-stop keeps its error for stats */
                        s->last_error = rc;
                    ack_up_to_locked(s, seq, true, false, 0, 0);
                }
                pthread_mutex_unlock(&s->mu);
                continue;
            }
            /* Replay one by one to isolate offending or corrupt record(s) without losing valid siblings */
            bool broke = false, stop = false;
            size_t fail_idx = 0;
            uint64_t fail_base = next_idemp_seq;
            for (size_t i = 0; i < nbatch; i++) {
                uint64_t ibase = next_idemp_seq;
                tsdbc_spool_set_seq(conn, ibase, 0);
                int irc = send_single_frames(s, conn, &cache, &batch[i], 1);
                if (irc == 0) {
                    next_idemp_seq = tsdbc_spool_get_seq(conn);
                    pthread_mutex_lock(&s->mu);
                    if (!s->failed)
                        s->last_error = 0;
                    ack_up_to_locked(s, batch[i].seq, false, false, 0, 0);
                    stop = s->failed;
                    pthread_mutex_unlock(&s->mu);
                } else if (is_permanent_record_error(irc)) {
                    pthread_mutex_lock(&s->mu);
                    if (!s->failed)
                        s->last_error = irc;
                    ack_up_to_locked(s, batch[i].seq, true, false, 0, 0);
                    stop = s->failed;
                    pthread_mutex_unlock(&s->mu);
                } else if (irc == SPOOL_ERR_LOCAL_CORRUPT) {
                    pthread_mutex_lock(&s->mu);
                    skip_corrupt_frame_locked(s, batch[i].seq);
                    stop = s->failed;
                    pthread_mutex_unlock(&s->mu);
                } else {
                    rc = irc;
                    fail_idx = i;
                    fail_base = ibase;
                    broke = true;
                    break;
                }
                if (stop) /* a cursor sync failed: the drainer sends nothing more (fail-stop) */
                    break;
            }
            if (!broke) {
                free_peek_frames(batch, nbatch);
                continue;
            }
            /* Preserve the failing single frame with its exact idemp seq for retry. */
            if (fail_idx > 0)
                free_peek_frames(batch, fail_idx);
            retry_batch[0] = batch[fail_idx];
            if (fail_idx + 1 < nbatch)
                free_peek_frames(batch + fail_idx + 1, nbatch - fail_idx - 1);
            retry_nbatch = 1;
            retry_base_seq = fail_base;
            retry_attempt = 1;
        } else {
            /* Transient error: keep exact batch + (session, base_seq) for idempotent retry after reconnect. */
            memcpy(retry_batch, batch, nbatch * sizeof *batch);
            retry_nbatch = nbatch;
            retry_base_seq = cur_base_seq;
            retry_attempt = cur_attempt + 1;
        }

        /* Transient error: tear down connection, clear SID cache, and reconnect with backoff */
        tsdbc_close(conn);
        conn = NULL;
        sid_cache_clear(&cache);
        pthread_mutex_lock(&s->mu);
        s->in_flight_seq = (retry_nbatch > 0) ? retry_batch[retry_nbatch - 1].seq : 0;
        s->connected = 0;
        if (!s->failed) /* a fail-stop keeps its error for stats */
            s->last_error = rc;
        pthread_mutex_unlock(&s->mu);
        uint64_t wait_ms = jitter_backoff_ms(backoff_ms, &rng);
        backoff_ms = backoff_ms < s->max_backoff_ms / 2 ? backoff_ms * 2 : s->max_backoff_ms;
        sleep_backoff(s, (int64_t)wait_ms);
    }

    if (retry_nbatch > 0)
        free_peek_frames(retry_batch, retry_nbatch);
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
        int hrc = pread_full(fd, hdr, sizeof hdr, 0, &got);
        if (hrc != 0) {
            close(fd);
            free(ids);
            return TSDB_ERR_IO;
        }
        bool hdr_ok = got == sizeof hdr && memcmp(hdr, SPOOL_SEG_MAGIC, 8) == 0 && get_u32_le(hdr + 8) == 0 &&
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
            parsed_hdr ph;
            if (frame_crc32c(plen, payload) != want_crc || !parse_payload_hdr(payload, plen, &ph)) {
                free(payload);
                truncate_quiet(fd, off);
                s->corrupt_frames += 1;
                break;
            }
            free(payload);

            if (ph.seq > max_seq)
                max_seq = ph.seq;
            uint64_t flen = (uint64_t)SPOOL_FRAME_HDR_LEN + plen;
            if (!seen_unacked && ph.seq <= s->acked_seq) {
                read_off = off + flen;
            } else {
                seen_unacked = true;
                valid_records += orig_records_of_hdr(&ph);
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
    o->compression = -1;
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
        if (s->lock_held)
            release_dir_lock(s->lock_fd, s->lock_used_local, s->lock_dev, s->lock_ino);
        else
            close(s->lock_fd);
    }
    wipe_str(s->opt_password);
    free(s->opt_password);
    free(s->opt_user);
    free(s->opt_password_file);
    free(s->opt_rdma_dev);
    free(s->opt_tls_ca);
    free(s->opt_tls_cert);
    free(s->opt_tls_key);
    free(s->opt_tls_sni);
    free_filters_locked(s);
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
    /* Strip trailing slashes (except root "/") so path joins stay normalized */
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
    if (o->connect.tls_ca) {
        s->opt_tls_ca = strdup(o->connect.tls_ca);
        if (!s->opt_tls_ca) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.tls_ca = s->opt_tls_ca;
    }
    if (o->connect.tls_cert) {
        s->opt_tls_cert = strdup(o->connect.tls_cert);
        if (!s->opt_tls_cert) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.tls_cert = s->opt_tls_cert;
    }
    if (o->connect.tls_key) {
        s->opt_tls_key = strdup(o->connect.tls_key);
        if (!s->opt_tls_key) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.tls_key = s->opt_tls_key;
    }
    if (o->connect.tls_sni) {
        s->opt_tls_sni = strdup(o->connect.tls_sni);
        if (!s->opt_tls_sni) {
            free_spool_struct(s);
            return TSDB_ERR_NOMEM;
        }
        s->conn_opts.tls_sni = s->opt_tls_sni;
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
    s->compression = o->compression_set ? o->compression : (o->compression ? o->compression : -1);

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
    s->lock_held = true;

    pthread_mutex_init(&s->mu, NULL);
    init_timed_cond(&s->drain_cv);
    init_timed_cond(&s->space_cv);
    init_timed_cond(&s->flush_cv);
    pthread_cond_init(&s->waiters_cv, NULL);
    init_timed_cond(&s->filter_cv);

    rc = recover_directory(s);
    if (rc != 0) {
        pthread_cond_destroy(&s->filter_cv);
        pthread_cond_destroy(&s->waiters_cv);
        pthread_cond_destroy(&s->flush_cv);
        pthread_cond_destroy(&s->space_cv);
        pthread_cond_destroy(&s->drain_cv);
        pthread_mutex_destroy(&s->mu);
        free_spool_struct(s);
        return rc;
    }

    if (pthread_create(&s->drainer, NULL, drainer_main, s) != 0) {
        pthread_cond_destroy(&s->filter_cv);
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

static int spool_write_values_raw_ex(tsdbc_spool *s, const char *series, const char *path, const int64_t *ts,
                                     const tsdb_values *values, size_t n, int enq_mode, bool has_deadline,
                                     int64_t deadline_ms)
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
    int rc = encode_frame_unseq(series, name_len, path, path_len, ts, values, n, s->compression, &frame, &frame_len);
    if (rc != 0)
        return rc;

    if ((uint64_t)frame_len > s->max_bytes) {
        free(frame);
        return TSDB_ERR_INVALID;
    }

    bool allow_closed = (enq_mode == SPOOL_ENQ_CLOSE_FORCE);
    pthread_mutex_lock(&s->mu);
    if ((!allow_closed && s->closed) || (s->failed && !SPOOL_MUT("wfailok"))) {
        int crc = (!allow_closed && s->closed) ? TSDB_ERR_STOPPED : TSDB_ERR_IO;
        pthread_mutex_unlock(&s->mu);
        free(frame);
        return crc;
    }

    /* If the memory ring is non-empty and this write would overflow mem_limit or max_bytes,
     * spill (and compress) the ring to disk first so we only evict/block if space is truly full. */
    if (s->ring_count > 0 &&
        (s->mem_bytes + frame_len > s->mem_limit || queued_bytes_locked(s) + frame_len > s->max_bytes)) {
        rc = spill_ring_to_disk_locked(s, false);
        if (rc != 0) {
            pthread_mutex_unlock(&s->mu);
            free(frame);
            return rc;
        }
    }

    if (enq_mode == SPOOL_ENQ_CLOSE_FORCE) {
        /* Close flush bypasses max_bytes wait so tsdbc_spool_close() never hangs under
         * TSDBC_SPOOL_BLOCK while still preserving the final pending point on disk. */
    } else if (s->full_policy == TSDBC_SPOOL_BLOCK) {
        s->active_waiters++;
        while (!s->closed && !s->failed && queued_bytes_locked(s) + frame_len > s->max_bytes) {
            if (enq_mode == SPOOL_ENQ_DEADLINE && has_deadline) {
                int64_t rem = deadline_ms - mono_ms();
                if (rem <= 0) {
                    rc = TSDB_ERR_IO;
                    break;
                }
                struct timespec wts;
                add_ms_cond(&wts, rem);
                int wrc = pthread_cond_timedwait(&s->space_cv, &s->mu, &wts);
                if (wrc == ETIMEDOUT && !s->closed && !s->failed &&
                    queued_bytes_locked(s) + frame_len > s->max_bytes) {
                    rc = TSDB_ERR_IO;
                    break;
                }
            } else {
                pthread_cond_wait(&s->space_cv, &s->mu);
            }
        }
        s->active_waiters--;
        if (rc != 0 || s->closed || (s->failed && !SPOOL_MUT("wfailok"))) {
            int crc = rc != 0 ? rc : (s->closed ? TSDB_ERR_STOPPED : TSDB_ERR_IO);
            if (s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
            pthread_mutex_unlock(&s->mu);
            free(frame);
            return crc;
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
    if (s->mem_limit > 0 && s->mem_bytes + frame_len <= s->mem_limit) {
        rc = ring_push_locked(s, seq, frame, frame_len);
        if (rc != 0) {
            pthread_mutex_unlock(&s->mu);
            free(frame);
            return rc;
        }
        frame = NULL;
    } else {
        if (s->ring_count > 0) {
            rc = spill_ring_to_disk_locked(s, false);
            if (rc != 0) {
                pthread_mutex_unlock(&s->mu);
                free(frame);
                return rc;
            }
        }
        rc = append_frame_to_disk_locked(s, frame, frame_len, 1);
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

static int flush_pending_record_ex(tsdbc_spool *s, spool_pending_rec *r, int enq_mode, bool has_deadline,
                                   int64_t deadline_ms)
{
    int rc = 0;
    if (r->type == TSDB_FLOAT32) {
        float v = (float)r->val;
        tsdb_values tv = {.type = TSDB_FLOAT32, .values = &v, .valid = NULL};
        rc = spool_write_values_raw_ex(s, r->series, r->path, &r->ts, &tv, 1, enq_mode, has_deadline, deadline_ms);
    } else if (r->type == TSDB_FLOAT64) {
        double v = r->val;
        tsdb_values tv = {.type = TSDB_FLOAT64, .values = &v, .valid = NULL};
        rc = spool_write_values_raw_ex(s, r->series, r->path, &r->ts, &tv, 1, enq_mode, has_deadline, deadline_ms);
    }
    return rc;
}

static void free_pending_record(spool_pending_rec *r)
{
    free(r->series);
    free(r->path);
    r->series = NULL;
    r->path = NULL;
}

/* Allocates metadata BEFORE flushing e->filter so OOM never drops a pending point.
 * Returns 0 if no pending point, 1 if extracted into *out, or TSDB_ERR_NOMEM. */
static int extract_pending_locked(spool_filter_entry *e, spool_pending_rec *out)
{
    memset(out, 0, sizeof *out);
    if (!e->filter.has_pend || !e->has_last_type)
        return 0;
    char *sname = strdup(e->series);
    char *spath = e->last_path ? strdup(e->last_path) : NULL;
    if (!sname || (e->last_path && !spath)) {
        free(sname);
        free(spath);
        return TSDB_ERR_NOMEM;
    }
    tsdb_filter_point pt;
    if (tsdb_filter_flush(&e->filter, &pt, 1) != 1) {
        free(sname);
        free(spath);
        return 0;
    }
    out->series = sname;
    out->path = spath;
    out->type = e->last_type;
    out->ts = pt.ts;
    out->val = pt.val;
    return 1;
}

/* Called with s->mu held and s->active_waiters already incremented by tsdbc_spool_flush.
 * Visits each registered filter series at most once, waiting only on that series' own busy flag. */
static int flush_all_filters_locked(tsdbc_spool *s, bool has_deadline, int64_t deadline_ms)
{
    if (s->closed || s->failed)
        return s->closed ? TSDB_ERR_STOPPED : TSDB_ERR_IO;
    if (s->filter_count == 0)
        return 0;

    size_t nnames = s->filter_count;
    char **names = calloc(nnames, sizeof *names);
    if (!names)
        return TSDB_ERR_NOMEM;
    size_t idx = 0;
    for (size_t b = 0; b < FILTER_BUCKETS && idx < nnames; b++) {
        for (spool_filter_entry *e = s->filter_buckets[b]; e && idx < nnames; e = e->next) {
            names[idx] = strdup(e->series);
            if (!names[idx]) {
                for (size_t j = 0; j < idx; j++)
                    free(names[j]);
                free(names);
                return TSDB_ERR_NOMEM;
            }
            idx++;
        }
    }
    nnames = idx;

    int rc = 0;
    for (size_t i = 0; i < nnames; i++) {
        size_t slen = strlen(names[i]);
        spool_filter_entry *e = find_filter_locked(s, names[i], slen);
        while (e && e->busy && !s->closed && !s->failed) {
            if (has_deadline) {
                int64_t rem = deadline_ms - mono_ms();
                if (rem <= 0) {
                    rc = TSDB_ERR_IO;
                    break;
                }
                struct timespec wts;
                add_ms_cond(&wts, rem);
                int wrc = pthread_cond_timedwait(&s->filter_cv, &s->mu, &wts);
                if (wrc == ETIMEDOUT && !s->closed && !s->failed) {
                    e = find_filter_locked(s, names[i], slen);
                    if (e && e->busy) {
                        rc = TSDB_ERR_IO;
                        break;
                    }
                    continue;
                }
            } else {
                pthread_cond_wait(&s->filter_cv, &s->mu);
            }
            e = find_filter_locked(s, names[i], slen);
        }
        if (rc != 0 || s->closed || s->failed) {
            if (rc == 0)
                rc = s->closed ? TSDB_ERR_STOPPED : TSDB_ERR_IO;
            break;
        }
        if (!e || !e->filter.has_pend || !e->has_last_type)
            continue;

        tsdb_filter saved = e->filter;
        spool_pending_rec rec;
        int erc = extract_pending_locked(e, &rec);
        if (erc < 0) {
            rc = erc;
            break;
        }
        if (erc == 0)
            continue;
        e->busy = true;
        pthread_mutex_unlock(&s->mu);

        int wrc = flush_pending_record_ex(s, &rec, SPOOL_ENQ_DEADLINE, has_deadline, deadline_ms);
        free_pending_record(&rec);

        pthread_mutex_lock(&s->mu);
        e->busy = false;
        if (wrc != 0)
            e->filter = saved;
        pthread_cond_broadcast(&s->filter_cv);
        if (wrc != 0) {
            rc = wrc;
            break;
        }
        if (s->closed || s->failed) {
            rc = s->closed ? TSDB_ERR_STOPPED : TSDB_ERR_IO;
            break;
        }
    }

    for (size_t i = 0; i < nnames; i++)
        free(names[i]);
    free(names);
    return rc;
}

int tsdbc_spool_set_filter(tsdbc_spool *s, const char *series, const tsdb_filter_cfg *cfg)
{
    if (!s || !series)
        return TSDB_ERR_INVALID;
    size_t nlen = strlen(series);
    if (nlen == 0 || nlen > 65535)
        return TSDB_ERR_INVALID;
    if (cfg) {
        int vrc = tsdb_filter_cfg_validate(cfg);
        if (vrc != 0)
            return vrc;
    }

    size_t b = filter_hash(series, nlen);
    pthread_mutex_lock(&s->mu);
    if (s->closed) {
        pthread_mutex_unlock(&s->mu);
        return TSDB_ERR_STOPPED;
    }

    spool_filter_entry *e = find_filter_locked(s, series, nlen);
    if (e && e->busy && !s->closed) {
        s->active_waiters++;
        while (e && e->busy && !s->closed) {
            pthread_cond_wait(&s->filter_cv, &s->mu);
            e = find_filter_locked(s, series, nlen);
        }
        s->active_waiters--;
        if (s->closed && s->active_waiters == 0)
            pthread_cond_signal(&s->waiters_cv);
    }
    if (s->closed) {
        pthread_mutex_unlock(&s->mu);
        return TSDB_ERR_STOPPED;
    }

    if (!cfg) {
        if (!e) {
            pthread_mutex_unlock(&s->mu);
            return 0;
        }
        spool_pending_rec pending = {0};
        int erc = 0;
        tsdb_filter saved = e->filter;
        if (!s->failed)
            erc = extract_pending_locked(e, &pending);
        if (erc < 0) {
            pthread_mutex_unlock(&s->mu);
            return erc;
        }
        if (erc == 1) {
            e->busy = true;
            s->active_waiters++;
            pthread_mutex_unlock(&s->mu);
            int wrc = flush_pending_record_ex(s, &pending, SPOOL_ENQ_DEFAULT, false, 0);
            free_pending_record(&pending);
            pthread_mutex_lock(&s->mu);
            e->busy = false;
            if (wrc != 0) {
                e->filter = saved;
                s->active_waiters--;
                pthread_cond_broadcast(&s->filter_cv);
                if (s->closed && s->active_waiters == 0)
                    pthread_cond_signal(&s->waiters_cv);
                pthread_mutex_unlock(&s->mu);
                return wrc;
            }
            unlink_filter_locked(s, b, e);
            s->active_waiters--;
            pthread_cond_broadcast(&s->filter_cv);
            if (s->closed && s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
            pthread_mutex_unlock(&s->mu);
            return 0;
        }
        unlink_filter_locked(s, b, e);
        pthread_mutex_unlock(&s->mu);
        return 0;
    }

    tsdb_filter_cfg norm = *cfg;
    if (norm.band == 0.0)
        norm.band = 0.0;

    if (e) {
        if (e->cfg.mode == norm.mode && e->cfg.band == norm.band && e->cfg.max_gap_ms == norm.max_gap_ms) {
            pthread_mutex_unlock(&s->mu);
            return 0;
        }
        spool_pending_rec pending = {0};
        int erc = 0;
        tsdb_filter saved = e->filter;
        if (!s->failed)
            erc = extract_pending_locked(e, &pending);
        if (erc < 0) {
            pthread_mutex_unlock(&s->mu);
            return erc;
        }
        if (erc == 1) {
            e->busy = true;
            s->active_waiters++;
            pthread_mutex_unlock(&s->mu);
            int wrc = flush_pending_record_ex(s, &pending, SPOOL_ENQ_DEFAULT, false, 0);
            free_pending_record(&pending);
            pthread_mutex_lock(&s->mu);
            e->busy = false;
            if (wrc != 0) {
                e->filter = saved;
                s->active_waiters--;
                pthread_cond_broadcast(&s->filter_cv);
                if (s->closed && s->active_waiters == 0)
                    pthread_cond_signal(&s->waiters_cv);
                pthread_mutex_unlock(&s->mu);
                return wrc;
            }
            e->cfg = norm;
            (void)tsdb_filter_init(&e->filter, &norm);
            s->filter_gen++;
            s->active_waiters--;
            pthread_cond_broadcast(&s->filter_cv);
            if (s->closed && s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
            pthread_mutex_unlock(&s->mu);
            return 0;
        }
        e->cfg = norm;
        (void)tsdb_filter_init(&e->filter, &norm);
        s->filter_gen++;
        pthread_mutex_unlock(&s->mu);
        return 0;
    }

    e = calloc(1, sizeof *e);
    if (!e) {
        pthread_mutex_unlock(&s->mu);
        return TSDB_ERR_NOMEM;
    }
    e->series = malloc(nlen + 1);
    if (!e->series) {
        free(e);
        pthread_mutex_unlock(&s->mu);
        return TSDB_ERR_NOMEM;
    }
    memcpy(e->series, series, nlen + 1);
    e->series_len = nlen;
    e->cfg = norm;
    (void)tsdb_filter_init(&e->filter, &norm);
    e->next = s->filter_buckets[b];
    s->filter_buckets[b] = e;
    s->filter_count++;
    s->filter_gen++;
    pthread_mutex_unlock(&s->mu);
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
    if (values->type == TSDB_FLOAT32 || values->type == TSDB_FLOAT64) {
        for (size_t i = 0; i < n; i++) {
            if (ts[i] == TSDB_TS_MAX)
                return TSDB_ERR_INVALID;
        }
        pthread_mutex_lock(&s->mu);
        spool_filter_entry *e = find_filter_locked(s, series, name_len);
        if (e && e->busy && !s->closed && !s->failed) {
            s->active_waiters++;
            while (e && e->busy && !s->closed && !s->failed) {
                pthread_cond_wait(&s->filter_cv, &s->mu);
                e = find_filter_locked(s, series, name_len);
            }
            s->active_waiters--;
            if (s->closed && s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
        }
        if (s->closed || (s->failed && !SPOOL_MUT("wfailok"))) {
            int crc = s->closed ? TSDB_ERR_STOPPED : TSDB_ERR_IO;
            pthread_mutex_unlock(&s->mu);
            return crc;
        }
        if (e) {
            if (n == SIZE_MAX) {
                pthread_mutex_unlock(&s->mu);
                return TSDB_ERR_INVALID;
            }
            size_t cap = n + 1;
            bool need_valid = (values->valid != NULL);
            size_t vbytes = need_valid ? ((cap + 7u) / 8u) : 0u;
            int64_t *out_ts = malloc(cap * sizeof *out_ts);
            uint8_t *out_valid = need_valid ? calloc(vbytes, 1) : NULL;
            size_t w = (values->type == TSDB_FLOAT64) ? sizeof(double) : sizeof(float);
            uint8_t *out_vals = malloc(cap * w);
            bool same_path = (!path && !e->last_path) || (path && e->last_path && strcmp(path, e->last_path) == 0);
            char *new_path = (!same_path && path) ? strdup(path) : NULL;
            if (!out_ts || !out_vals || (need_valid && !out_valid) || (!same_path && path && !new_path)) {
                pthread_mutex_unlock(&s->mu);
                free(out_ts);
                free(out_vals);
                free(out_valid);
                free(new_path);
                return TSDB_ERR_NOMEM;
            }
            tsdb_filter saved = e->filter;
            tsdb_type saved_type = e->last_type;
            bool saved_has_type = e->has_last_type;
            char *saved_path = e->last_path;
            size_t nout = 0;
            int frc;
            if (values->type == TSDB_FLOAT64) {
                frc = tsdb_filter_batch_f64(&e->filter, ts, (const double *)values->values, values->valid, n, false,
                                            out_ts, (double *)out_vals, out_valid, cap, &nout);
            } else {
                frc = tsdb_filter_batch_f32(&e->filter, ts, (const float *)values->values, values->valid, n, false,
                                            out_ts, (float *)out_vals, out_valid, cap, &nout);
            }
            if (frc != 0) {
                e->filter = saved;
                pthread_mutex_unlock(&s->mu);
                free(out_ts);
                free(out_vals);
                free(out_valid);
                free(new_path);
                return frc;
            }
            e->last_type = values->type;
            e->has_last_type = true;
            if (!same_path)
                e->last_path = new_path;
            if (nout == 0) {
                if (!same_path)
                    free(saved_path);
                pthread_mutex_unlock(&s->mu);
                free(out_ts);
                free(out_vals);
                free(out_valid);
                return 0;
            }
            e->busy = true;
            s->active_waiters++;
            pthread_mutex_unlock(&s->mu);

            tsdb_values ov = {.type = values->type, .values = out_vals, .valid = out_valid};
            int rc = spool_write_values_raw_ex(s, series, path, out_ts, &ov, nout, SPOOL_ENQ_DEFAULT, false, 0);

            pthread_mutex_lock(&s->mu);
            e->busy = false;
            if (rc != 0) {
                e->filter = saved;
                e->last_type = saved_type;
                e->has_last_type = saved_has_type;
                if (!same_path) {
                    e->last_path = saved_path;
                    free(new_path);
                }
            } else if (!same_path) {
                free(saved_path);
            }
            s->active_waiters--;
            pthread_cond_broadcast(&s->filter_cv);
            if (s->closed && s->active_waiters == 0)
                pthread_cond_signal(&s->waiters_cv);
            pthread_mutex_unlock(&s->mu);
            free(out_ts);
            free(out_vals);
            free(out_valid);
            return rc;
        }
        pthread_mutex_unlock(&s->mu);
    }
    return spool_write_values_raw_ex(s, series, path, ts, values, n, SPOOL_ENQ_DEFAULT, false, 0);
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
    s->active_waiters++;
    /* Wake the drainer before flushing filters so a BLOCK flush waiting on space_cv
     * triggers an immediate reconnect instead of sleeping the drainer's full backoff. */
    if (s->queued_records > 0) {
        s->flush_nudge = true;
        pthread_cond_signal(&s->drain_cv);
    }
    int frc = flush_all_filters_locked(s, timeout_ms >= 0, deadline);
    if (frc == TSDB_ERR_IO || frc == TSDB_ERR_STOPPED) {
        s->active_waiters--;
        if (s->closed && s->active_waiters == 0)
            pthread_cond_signal(&s->waiters_cv);
        pthread_mutex_unlock(&s->mu);
        return frc;
    }
    uint64_t target_seq = s->next_seq > 1 ? s->next_seq - 1 : 0;
    if (s->queued_records > 0 && s->acked_seq < target_seq) {
        s->flush_nudge = true;
        pthread_cond_signal(&s->drain_cv);
    }
    int rc = 0;
#ifdef TSDBC_TEST_HOOKS
    if (tsdbc_test_spool_flush_hook) {
        pthread_mutex_unlock(&s->mu);
        tsdbc_test_spool_flush_hook(s);
        pthread_mutex_lock(&s->mu);
    }
#endif
    while (!s->closed && !s->failed && s->queued_records > 0 && s->acked_seq < target_seq) {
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
    /* What flush returned 0 for stays delivered across a power loss: the cursor is written now, not only at the next
     * segment unlink or SPOOL_CURSOR_EVERY acks (records appended behind the target keep the active segment, so neither
     * comes), or a replay after a cut would send acknowledged records again and an older value could win over a later
     * write of another client. */
    if (rc == 0 && !s->closed && !s->failed && s->cursor_dirty && s->acked_seq > s->persisted_acked_seq &&
        !SPOOL_MUT("flushnocursor")) {
        int crc = write_cursor_file(s, s->acked_seq);
        if (crc == 0) {
            s->persisted_acked_seq = s->acked_seq;
            s->acks_since_cursor = 0;
            s->cursor_dirty = false;
        } else {
            rc = crc;
        }
    }
    s->active_waiters--;
    if (s->failed)
        rc = TSDB_ERR_IO; /* acked or not, a cursor or segment this spool wrote may not be durable */
    else if (rc == 0 && s->closed &&
             ((s->queued_records > 0 && s->acked_seq < target_seq) ||
              (s->cursor_dirty && s->persisted_acked_seq < (s->acked_seq < target_seq ? s->acked_seq : target_seq) &&
               !SPOOL_MUT("flushcloserace"))))
        rc = TSDB_ERR_STOPPED; /* a close that began meanwhile writes the cursor only once this flush is gone: what
                                  was acknowledged is not behind a durable cursor yet, so 0 would promise too much */
    if (s->closed && s->active_waiters == 0)
        pthread_cond_signal(&s->waiters_cv);
    pthread_mutex_unlock(&s->mu);
    return rc ? rc : frc;
}

#ifdef TSDBC_TEST_HOOKS
int tsdbc_test_spool_fail(tsdbc_spool *s)
{
    pthread_mutex_lock(&s->mu);
    int rc = spool_fail_locked(s, "a test's planted failure");
    pthread_mutex_unlock(&s->mu);
    return rc;
}
#endif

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
    out->failed = s->failed ? 1 : 0;
    pthread_mutex_unlock(&s->mu);
    return 0;
}

int tsdbc_spool_close(tsdbc_spool *s)
{
    if (!s)
        return 0;

    int rc = 0;
    pthread_mutex_lock(&s->mu);
    if (!s->closed) {
        s->closed = true;
        /* Wake any writers/flushers blocked on space_cv or filter_cv before flushing pending
         * swinging-door points so close() can never hang under TSDBC_SPOOL_BLOCK. */
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->filter_cv);
        pthread_cond_broadcast(&s->flush_cv);
        while (any_filter_busy_locked(s))
            pthread_cond_wait(&s->filter_cv, &s->mu);

        int frc = 0;
        if (!s->failed && s->filter_count > 0) {
            spool_pending_rec *recs = NULL;
            size_t nrecs = 0, cap = 0;
            for (size_t b = 0; b < FILTER_BUCKETS; b++) {
                for (spool_filter_entry *e = s->filter_buckets[b]; e; e = e->next) {
                    if (!e->filter.has_pend || !e->has_last_type)
                        continue;
                    if (nrecs == cap) {
                        size_t ncap = cap ? cap * 2 : 8;
                        spool_pending_rec *nr = realloc(recs, ncap * sizeof *nr);
                        if (!nr) {
                            if (frc == 0)
                                frc = TSDB_ERR_NOMEM;
                            break;
                        }
                        recs = nr;
                        cap = ncap;
                    }
                    int erc = extract_pending_locked(e, &recs[nrecs]);
                    if (erc == 1)
                        nrecs++;
                    else if (erc < 0 && frc == 0)
                        frc = erc;
                }
            }
            if (nrecs > 0) {
                pthread_mutex_unlock(&s->mu);
                for (size_t i = 0; i < nrecs; i++) {
                    int wrc = flush_pending_record_ex(s, &recs[i], SPOOL_ENQ_CLOSE_FORCE, false, 0);
                    free_pending_record(&recs[i]);
                    if (wrc != 0 && frc == 0)
                        frc = wrc;
                }
                free(recs);
                pthread_mutex_lock(&s->mu);
            } else {
                free(recs);
            }
        }

        /* the promise of close(): every record still queued is on disk, durable (sync_segments_locked); a failed
         * spool writes nothing more, its reopen recovers from what is on disk */
        int src = s->failed ? TSDB_ERR_IO
                  : s->ring_count > 0 ? spill_ring_to_disk_locked(s, true)
                  : SPOOL_MUT("closenosync") ? 0
                                      : sync_segments_locked(s);
        rc = src ? src : frc;
        if (src != 0 || s->failed) {
            if (s->ring_count > 0)
                fprintf(stderr, "tsdb_spool: failed to spill %zu queued record(s) to %s on close: %s\n",
                        s->ring_count, s->spool_dir, tsdbc_strerror(src ? src : TSDB_ERR_IO));
            while (s->ring_count > 0) {
                uint32_t flen = s->ring[s->ring_head].frame_len;
                ring_pop_head_locked(s);
                s->queued_records -= 1;
                s->dropped_records += 1;
                s->dropped_bytes += flen;
            }
        }
        pthread_cond_broadcast(&s->drain_cv);
        pthread_cond_broadcast(&s->space_cv);
        pthread_cond_broadcast(&s->flush_cv);
    }
    pthread_mutex_unlock(&s->mu);
#ifdef TSDBC_TEST_HOOKS
    if (tsdbc_test_spool_close_hook)
        tsdbc_test_spool_close_hook(s);
#endif

    if (s->drainer_started) {
        pthread_join(s->drainer, NULL);
        s->drainer_started = false;
    }

    /* Wait for any blocked writers/flushers waking from cond_wait before destroying s->mu and freeing s */
    pthread_mutex_lock(&s->mu);
    while (s->active_waiters > 0)
        pthread_cond_wait(&s->waiters_cv, &s->mu);
    pthread_mutex_unlock(&s->mu);

    /* a cursor that fails here only costs a replay of acknowledged records at the next open (write_cursor_file
     * reports it); the segments were synced above and the drainer only reads them */
    if (!s->failed && s->cursor_dirty && s->acked_seq > s->persisted_acked_seq &&
        write_cursor_file(s, s->acked_seq) == 0) {
        s->persisted_acked_seq = s->acked_seq;
        s->cursor_dirty = false;
    }
    /* a sync that failed here (or before) is told: the application must not take the records for durable, and in
     * the same boot a reopen cannot tell the lost pages from the page cache it reads (fsyncgate) */
    if (rc == 0 && s->failed)
        rc = TSDB_ERR_IO;
    if (SPOOL_MUT("closehidesfail"))
        rc = 0;

    pthread_cond_destroy(&s->filter_cv);
    pthread_cond_destroy(&s->waiters_cv);
    pthread_cond_destroy(&s->flush_cv);
    pthread_cond_destroy(&s->space_cv);
    pthread_cond_destroy(&s->drain_cv);
    pthread_mutex_destroy(&s->mu);
    free_spool_struct(s);
    return rc;
}
