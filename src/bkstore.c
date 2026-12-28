/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Backup target store (src/bkstore.h; v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 *
 * Pure src/ layer with zero server/ dependencies.
 *
 * Binary formats (little-endian, xxh64 seed 0):
 *
 *   TARGET (text):
 *     tsdb-backup-target v1\n
 *     cluster=<32-lowercase-hex>\n
 *     end <16-lowercase-hex-xxh64-of-preceding-lines>\n
 *
 *   backups/<id>/v<N>.<16 hex xxh64 of the whole file>.man (so that a file MANIFEST names is never written again):
 *     "TSDBBVM1" (8) | u32 version (2) | u32 flags (0) | u64 backup_id | i64 volume | u8 vuuid[16] |
 *     u64 p | u64 epoch | u64 p_seq | u64 s_seq | u64 s_first | u64 done | u32 nfiles | u32 nobjs |
 *     nfiles x (u16 name_len, name[name_len], u8 kind, u64 size, u64 xxh64, u64 ppos) |
 *     nobjs  x (u16 name_len, name[name_len], u8 oid[16], u64 size, u64 xxh64, u64 ppos) |
 *     u64 xxh64 of all preceding bytes.
 *
 *   backups/<id>/MANIFEST:
 *     "TSDBBMN1" (8) | u32 version (2) | u32 flags | u64 backup_id | u8 cluster_uuid[16] |
 *     i64 created_ms | u32 format_version | u32 nvols | u64 meta_snap_size | u64 meta_snap_xxh64 |
 *     nvols x (i64 volume, u8 vuuid[16], u64 p, u64 epoch, u64 man_size, u64 man_xxh64) |
 *     u64 xxh64 of all preceding bytes.
 */
#include "internal.h"
#include "bkstore.h"
#include "bkcut.h"
#include "ecpart.h"
#include "ondisk.h"
#include "snapshot.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define BKS_IO_CHUNK (256u << 10)
#define BKS_VOL_MAGIC "TSDBBVM1"
#define BKS_MAN_MAGIC "TSDBBMN1"
#define PART_MAGIC "TSDBPART"
#define PART_END_MAGIC "TSDBEND1"
#define TOMB_MAGIC 0x424d4f54u /* "TOMB" */

static inline uint32_t get32(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}

static inline uint64_t get64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

static inline void put32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static inline void put64(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }

int bks_mutant;

int bks_mutant_parse(const char *name)
{
    if (!name)
        return -1;
    if (strcmp(name, "none") == 0)
        return BKS_MUT_NONE;
    if (strcmp(name, "manifestfirst") == 0)
        return BKS_MUT_MANIFEST_FIRST;
    if (strcmp(name, "nosumcheck") == 0)
        return BKS_MUT_NOSUMCHECK;
    if (strcmp(name, "skipbyname") == 0)
        return BKS_MUT_SKIPBYNAME;
    if (strcmp(name, "stoplate") == 0)
        return BKS_MUT_STOPLATE;
    return -1;
}

static pthread_once_t bks_env_once = PTHREAD_ONCE_INIT;

static void bks_env_init_fn(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_BKSTORE_MUTANT");
    if (m && *m) {
        int v = bks_mutant_parse(m);
        if (v < 0) {
            fprintf(stderr, "tsdb: TSDB_BKSTORE_MUTANT=%s names no mutant: exiting with status 2\n", m);
            _exit(2);
        }
        if (bks_mutant == BKS_MUT_NONE)
            bks_mutant = v;
        fprintf(stderr, "tsdb: bkstore MUTANT %s (tests only)\n", m);
    }
#endif
}

void bks_env_init(void) { pthread_once(&bks_env_once, bks_env_init_fn); }

static inline bool mut_is(int m)
{
#ifdef TSDB_TEST_HOOKS
    return bks_mutant == m;
#else
    (void)m;
    return false;
#endif
}

/* ---- streaming xxh64 (seed 0; matches xxh64(data, len, 0)) ---- */

#define BKS_P1 11400714785074694791ULL
#define BKS_P2 14029467366897019727ULL
#define BKS_P3 1609587929392839161ULL
#define BKS_P4 9650029242287828579ULL
#define BKS_P5 2870177450012600261ULL

static inline uint64_t bks_rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
static inline uint64_t bks_xround(uint64_t acc, uint64_t in) { return bks_rotl64(acc + in * BKS_P2, 31) * BKS_P1; }
static inline uint64_t bks_xmerge(uint64_t acc, uint64_t v) { return (acc ^ bks_xround(0, v)) * BKS_P1 + BKS_P4; }

void bks_xs_init(bks_xs *s)
{
    memset(s, 0, sizeof *s);
    s->v[0] = BKS_P1 + BKS_P2;
    s->v[1] = BKS_P2;
    s->v[2] = 0;
    s->v[3] = 0 - BKS_P1;
}

static void bks_xs_stripe(bks_xs *s, const uint8_t *p)
{
    for (int i = 0; i < 4; i++)
        s->v[i] = bks_xround(s->v[i], get64(p + 8 * i));
}

void bks_xs_update(bks_xs *s, const void *data, size_t len)
{
    const uint8_t *p = data, *end = p + len;
    s->total += len;
    if (s->nbuf) {
        size_t take = 32 - s->nbuf < len ? 32 - s->nbuf : len;
        memcpy(s->buf + s->nbuf, p, take);
        s->nbuf += take;
        p += take;
        if (s->nbuf < 32)
            return;
        bks_xs_stripe(s, s->buf);
        s->nbuf = 0;
    }
    for (; end - p >= 32; p += 32)
        bks_xs_stripe(s, p);
    memcpy(s->buf, p, (size_t)(end - p));
    s->nbuf = (size_t)(end - p);
}

uint64_t bks_xs_digest(const bks_xs *s)
{
    uint64_t h;
    if (s->total >= 32) {
        h = bks_rotl64(s->v[0], 1) + bks_rotl64(s->v[1], 7) + bks_rotl64(s->v[2], 12) + bks_rotl64(s->v[3], 18);
        for (int i = 0; i < 4; i++)
            h = bks_xmerge(h, s->v[i]);
    } else {
        h = BKS_P5;
    }
    h += s->total;
    const uint8_t *p = s->buf, *end = p + s->nbuf;
    for (; p + 8 <= end; p += 8)
        h = bks_rotl64(h ^ bks_xround(0, get64(p)), 27) * BKS_P1 + BKS_P4;
    if (p + 4 <= end) {
        h = bks_rotl64(h ^ ((uint64_t)get32(p) * BKS_P1), 23) * BKS_P2 + BKS_P3;
        p += 4;
    }
    for (; p < end; p++)
        h = bks_rotl64(h ^ (*p * BKS_P5), 11) * BKS_P1;
    h ^= h >> 33;
    h *= BKS_P2;
    h ^= h >> 29;
    h *= BKS_P3;
    h ^= h >> 32;
    return h;
}

/* ---- hex & path helpers ---- */

void bks_hex_encode(const uint8_t *in, size_t n, char *out)
{
    static const char hx[] = "0123456789abcdef";
    for (size_t i = 0; i < n; i++) {
        out[2 * i] = hx[in[i] >> 4];
        out[2 * i + 1] = hx[in[i] & 0xf];
    }
    out[2 * n] = '\0';
}

static int hex_nibble(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return 10 + (c - 'a');
    return -1;
}

int bks_hex_decode(const char *hex, uint8_t *out, size_t n)
{
    if (!hex || !out)
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < n; i++) {
        int hi = hex_nibble(hex[2 * i]);
        int lo = hi >= 0 ? hex_nibble(hex[2 * i + 1]) : -1;
        if (hi < 0 || lo < 0)
            return TSDB_ERR_INVALID;
        out[i] = (uint8_t)((hi << 4) | lo);
    }
    return hex[2 * n] == '\0' ? 0 : TSDB_ERR_INVALID;
}

static int parse_u64_hex16(const char *s, uint64_t *out)
{
    uint64_t v = 0;
    for (int i = 0; i < 16; i++) {
        int nb = hex_nibble(s[i]);
        if (nb < 0)
            return TSDB_ERR_INVALID;
        v = (v << 4) | (uint64_t)nb;
    }
    *out = v;
    return 0;
}

static int parse_u64_dec_exact(const char *s, uint64_t *out)
{
    if (!s || !s[0] || (s[0] == '0' && s[1] != '\0'))
        return TSDB_ERR_INVALID;
    uint64_t v = 0;
    for (const char *p = s; *p; p++) {
        if (*p < '0' || *p > '9')
            return TSDB_ERR_INVALID;
        uint64_t d = (uint64_t)(*p - '0');
        if (v > (UINT64_MAX - d) / 10)
            return TSDB_ERR_INVALID;
        v = v * 10 + d;
    }
    *out = v;
    return 0;
}

int bks_file_relpath(uint64_t xxh64_val, uint64_t size, char *buf, size_t cap)
{
    unsigned xx = (unsigned)(xxh64_val >> 56);
    int n = snprintf(buf, cap, "files/%02x/%016" PRIx64 "-%" PRIu64, xx, xxh64_val, size);
    return (n > 0 && (size_t)n < cap) ? 0 : TSDB_ERR_INVALID;
}

int bks_obj_relpath(const uint8_t oid[16], char *buf, size_t cap)
{
    char hex[33];
    bks_hex_encode(oid, 16, hex);
    int n = snprintf(buf, cap, "objects/%s.part", hex);
    return (n > 0 && (size_t)n < cap) ? 0 : TSDB_ERR_INVALID;
}

static int64_t bks_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Independent open file description on dirfd so concurrent scans never share a directory offset. */

static int pread_exact(int fd, void *buf, size_t len, uint64_t off)
{
    uint8_t *p = buf;
    size_t got = 0;
    while (got < len) {
        ssize_t r = pread(fd, p + got, len - got, (off_t)(off + got));
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0)
            return TSDB_ERR_IO;
        if (r == 0)
            return TSDB_ERR_CORRUPT;
        got += (size_t)r;
    }
    return 0;
}

static int write_exact(int fd, const void *buf, size_t len)
{
    const uint8_t *p = buf;
    size_t put = 0;
    while (put < len) {
        ssize_t w = write(fd, p + put, len - put);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return TSDB_ERR_IO;
        put += (size_t)w;
    }
    return 0;
}

static int read_whole_fd(int fd, uint8_t **out, size_t *len_out)
{
    *out = NULL;
    *len_out = 0;
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > (64ull << 20))
        return TSDB_ERR_CORRUPT;
    size_t sz = (size_t)st.st_size;
    uint8_t *buf = malloc(sz ? sz : 1);
    if (!buf)
        return TSDB_ERR_NOMEM;
    int rc = sz ? pread_exact(fd, buf, sz, 0) : 0;
    if (rc) {
        free(buf);
        return rc;
    }
    *out = buf;
    *len_out = sz;
    return 0;
}

static int read_whole_at(int dfd, const char *name, uint8_t **out, size_t *len_out)
{
    int fd = bks_open_reg_at(dfd, name);
    if (fd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    int rc = read_whole_fd(fd, out, len_out);
    close(fd);
    return rc;
}

static int hash_fd_pread(int fd, uint64_t *size_out, uint64_t *xxh_out)
{
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    /* No size cap: this streams in BKS_IO_CHUNK pieces (a merged part or a decoded object is far above 64 MiB);
     * the cap belongs to read_whole_fd, which holds the whole file in memory. */
    if (!S_ISREG(st.st_mode) || st.st_size < 0)
        return TSDB_ERR_CORRUPT;
    uint64_t sz = (uint64_t)st.st_size;
    uint8_t *buf = malloc(BKS_IO_CHUNK);
    if (!buf)
        return TSDB_ERR_NOMEM;
    bks_xs xs;
    bks_xs_init(&xs);
    uint64_t off = 0;
    int rc = 0;
    while (off < sz) {
        size_t take = sz - off > BKS_IO_CHUNK ? BKS_IO_CHUNK : (size_t)(sz - off);
        rc = pread_exact(fd, buf, take, off);
        if (rc)
            break;
        bks_xs_update(&xs, buf, take);
        off += take;
    }
    free(buf);
    if (rc)
        return rc;
    *size_out = sz;
    *xxh_out = bks_xs_digest(&xs);
    return 0;
}

static atomic_uint_fast64_t bks_tmp_seq = 1;
static pthread_once_t bks_tmp_once = PTHREAD_ONCE_INIT;
static uint64_t bks_tmp_tag;

/* The target is shared by every node, and in containers every tsdbd is pid 1: a name made of the pid and a counter
 * that starts at 1 meets another node's (or a crashed earlier life's) leftover at O_EXCL. A random 64-bit tag per
 * process life keeps them apart; without getrandom the pid and the clock still differ between lives. */
static void bks_tmp_tag_init(void)
{
    uint64_t t = 0;
    size_t got = 0;
    while (got < sizeof t) {
        ssize_t r = getrandom((char *)&t + got, sizeof t - got, 0);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    if (got < sizeof t) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        t = ((uint64_t)ts.tv_sec << 30) ^ (uint64_t)ts.tv_nsec ^ ((uint64_t)getpid() << 40);
        t *= 0x9e3779b97f4a7c15ull;
    }
    bks_tmp_tag = t;
}

/* ".tmp." must stay the prefix: bks_delete's orphan sweep matches it. */
static void make_tmp_name(char out[64], const char *tag)
{
    pthread_once(&bks_tmp_once, bks_tmp_tag_init);
    uint64_t seq = atomic_fetch_add_explicit(&bks_tmp_seq, 1, memory_order_relaxed);
    snprintf(out, 64, ".tmp.%s.%016" PRIx64 ".%" PRIu64, tag, bks_tmp_tag, seq);
}

/* Test hook: the name the next temporary would get, for a test that compares two processes' tags. */
void bks_test_tmp_name(char out[64])
{
    make_tmp_name(out, "w");
}

/* Atomically writes `data[0..len)` into `dirfd/name` via unique `.tmp` -> fdatasync -> rename -> fsync(dirfd). */
static int atomic_write_at(int dirfd, const char *name, const void *data, size_t len)
{
    char tmp[64];
    make_tmp_name(tmp, "w");
    int fd = openat(dirfd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = write_exact(fd, data, len);
    if (rc == 0 && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && renameat(dirfd, tmp, dirfd, name) != 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        unlinkat(dirfd, tmp, 0);
        return rc;
    }
    if (tsdb_fsync(dirfd) != 0)
        return TSDB_ERR_IO;
    return 0;
}

/* Ensures `dirfd/name` exists as a directory (fsyncing `dirfd` when created) and opens it. */
static int ensure_subdir_open(int dirfd, const char *name, int *out_fd)
{
    *out_fd = -1;
    bool created = false;
    if (mkdirat(dirfd, name, 0755) == 0)
        created = true;
    else if (errno != EEXIST)
        return TSDB_ERR_IO;
    if (created && tsdb_fsync(dirfd) != 0)
        return TSDB_ERR_IO;
    int fd = openat(dirfd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return (errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    *out_fd = fd;
    return 0;
}

/* Makes `path` and what is missing above it, each name synced before anything goes below it. So a run that was killed here left
 * at most the deepest directory unsynced, and the next one syncs that before it goes on. */
static int ensure_dir_path(const char *path)
{
    if (!path || !path[0] || strlen(path) >= PATH_MAX)
        return TSDB_ERR_INVALID;
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s", path);
    size_t len = strlen(tmp);
    while (len > 1 && tmp[len - 1] == '/')
        tmp[--len] = '\0';
    char *up = NULL; /* the '/' behind the directory above */
    for (char *p = tmp + 1; p <= tmp + len; p++) {
        if (*p != '/' && *p != '\0')
            continue;
        const char was = *p;
        *p = '\0';
        if (up && access(tmp, F_OK) != 0) {
            *up = '\0';
            int rc = ondisk_parent(tmp, "above@target");
            *up = '/';
            if (rc)
                return rc;
        }
        if (mkdir(tmp, 0755) != 0 && errno != EEXIST)
            return TSDB_ERR_IO;
        *p = was;
        up = p;
    }
    return ondisk_parent(tmp, "parent@target");
}

static int lock_acquire(int root_fd, bool exclusive)
{
    int fd = openat(root_fd, BKS_LOCK_FILE, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    int op = exclusive ? LOCK_EX : LOCK_SH;
    while (flock(fd, op) != 0) {
        if (errno == EINTR)
            continue;
        close(fd);
        return TSDB_ERR_IO;
    }
    return fd;
}

/* Step-by-step O_NOFOLLOW directory traversal helpers (never follow intermediate symlinks). */
static int open_backup_dir_nofollow(int root_fd, uint64_t backup_id, int *bk_fd_out)
{
    *bk_fd_out = -1;
    int bfd = openat(root_fd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (bfd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        return (errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    char id_str[32];
    snprintf(id_str, sizeof id_str, "%" PRIu64, backup_id);
    int bk_fd = openat(bfd, id_str, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int err = errno;
    close(bfd);
    if (bk_fd < 0) {
        if (err == ENOENT)
            return TSDB_ERR_NOTFOUND;
        return (err == ELOOP || err == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    *bk_fd_out = bk_fd;
    return 0;
}

static int open_key_file_nofollow(int root_fd, uint64_t xxh, uint64_t sz, int *fd_out)
{
    *fd_out = -1;
    int ffd = openat(root_fd, "files", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (ffd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char xx[4];
    snprintf(xx, sizeof xx, "%02x", (unsigned)(xxh >> 56));
    int xxfd = openat(ffd, xx, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int err = errno;
    close(ffd);
    if (xxfd < 0)
        return (err == ENOENT || err == ELOOP || err == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char key_name[64];
    snprintf(key_name, sizeof key_name, "%016" PRIx64 "-%" PRIu64, xxh, sz);
    int fd = bks_open_reg_at(xxfd, key_name);
    err = errno;
    close(xxfd);
    if (fd < 0)
        return (err == ENOENT || err == ELOOP || err == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    *fd_out = fd;
    return 0;
}

static int open_obj_file_nofollow(int root_fd, const uint8_t oid[16], int *fd_out)
{
    *fd_out = -1;
    int ofd = openat(root_fd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (ofd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char hex[33], name[48];
    bks_hex_encode(oid, 16, hex);
    snprintf(name, sizeof name, "%s.part", hex);
    int fd = bks_open_reg_at(ofd, name);
    int err = errno;
    close(ofd);
    if (fd < 0)
        return (err == ENOENT || err == ELOOP || err == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    *fd_out = fd;
    return 0;
}

/* ---- TARGET file ---- */

static int target_read_at(int dirfd, uint8_t uuid_out[16], bool skip_sum)
{
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = read_whole_at(dirfd, BKS_TARGET_FILE, &buf, &len);
    if (rc)
        return rc;
    /* Expected exact format:
     *   "tsdb-backup-target v1\ncluster=<32-hex>\nend <16-hex>\n"
     *   lengths: 22 + 41 + 21 = 84 bytes. */
    const char hdr[] = "tsdb-backup-target v1\ncluster=";
    const size_t hdr_len = sizeof(hdr) - 1; /* 30 */
    const size_t body_len = hdr_len + 32 + 1; /* 63 */
    const size_t total_len = body_len + 4 + 16 + 1; /* 84 */
    bool ok = len == total_len && memcmp(buf, hdr, hdr_len) == 0 && buf[hdr_len + 32] == '\n' &&
              memcmp(buf + body_len, "end ", 4) == 0 && buf[total_len - 1] == '\n';
    char hex_uuid[33];
    uint64_t want_sum = 0;
    if (ok) {
        memcpy(hex_uuid, buf + hdr_len, 32);
        hex_uuid[32] = '\0';
        ok = bks_hex_decode(hex_uuid, uuid_out, 16) == 0 && parse_u64_hex16((const char *)buf + body_len + 4, &want_sum) == 0;
    }
    if (ok && !skip_sum) {
        uint64_t got_sum = xxh64(buf, body_len, 0);
        if (got_sum != want_sum)
            ok = false;
    }
    free(buf);
    if (!ok) {
        fprintf(stderr, "tsdb: bkstore: corrupt TARGET file\n");
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

static int target_write_at(int dirfd, const uint8_t uuid[16])
{
    char hex[33];
    bks_hex_encode(uuid, 16, hex);
    char body[128];
    int blen = snprintf(body, sizeof body, "tsdb-backup-target v1\ncluster=%s\n", hex);
    if (blen <= 0 || (size_t)blen >= sizeof body)
        return TSDB_ERR_INVALID;
    uint64_t sum = xxh64(body, (size_t)blen, 0);
    char full[160];
    int flen = snprintf(full, sizeof full, "%send %016" PRIx64 "\n", body, sum);
    if (flen <= 0 || (size_t)flen >= sizeof full)
        return TSDB_ERR_INVALID;
    return atomic_write_at(dirfd, BKS_TARGET_FILE, full, (size_t)flen);
}

/* Resolves `<target_dir>` + optional `cluster_uuid` into the cluster root directory fd and uuid.
 * Used by offline read/verify/list/delete operations. */
static int resolve_root_ro(const char *target_dir, const uint8_t *cluster_uuid, bool skip_target_sum,
                           int *root_fd_out, uint8_t uuid_out[16], char root_path_out[PATH_MAX])
{
    *root_fd_out = -1;
    if (!target_dir || !target_dir[0])
        return TSDB_ERR_INVALID;

    int tfd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (tfd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;

    if (cluster_uuid) {
        char hex[33];
        bks_hex_encode(cluster_uuid, 16, hex);
        int rfd = openat(tfd, hex, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (rfd < 0) {
            int err = errno;
            /* Check if target_dir itself is a TARGET directory for another cluster. */
            uint8_t tuuid[16];
            int trc = target_read_at(tfd, tuuid, skip_target_sum);
            close(tfd);
            if (trc == 0) {
                if (memcmp(tuuid, cluster_uuid, 16) != 0) {
                    fprintf(stderr, "tsdb: bkstore: %s belongs to a different cluster UUID\n", target_dir);
                    return TSDB_ERR_INVALID;
                }
                int dfd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
                if (dfd < 0)
                    return TSDB_ERR_IO;
                *root_fd_out = dfd;
                memcpy(uuid_out, tuuid, 16);
                if (root_path_out)
                    snprintf(root_path_out, PATH_MAX, "%s", target_dir);
                return 0;
            }
            if (trc == TSDB_ERR_CORRUPT)
                return TSDB_ERR_CORRUPT;
            return err == ENOENT ? TSDB_ERR_NOTFOUND : (err == ELOOP || err == ENOTDIR ? TSDB_ERR_CORRUPT : TSDB_ERR_IO);
        }
        close(tfd);
        uint8_t tuuid[16];
        int trc = target_read_at(rfd, tuuid, skip_target_sum);
        if (trc) {
            close(rfd);
            return trc;
        }
        if (memcmp(tuuid, cluster_uuid, 16) != 0) {
            fprintf(stderr, "tsdb: bkstore: %s/%s/TARGET cluster UUID mismatch\n", target_dir, hex);
            close(rfd);
            return TSDB_ERR_INVALID;
        }
        *root_fd_out = rfd;
        memcpy(uuid_out, tuuid, 16);
        if (root_path_out)
            snprintf(root_path_out, PATH_MAX, "%s/%s", target_dir, hex);
        return 0;
    }

    /* cluster_uuid == NULL: either target_dir itself has TARGET, or it has exactly one <32-hex>/TARGET subdir. */
    uint8_t tuuid[16];
    int trc = target_read_at(tfd, tuuid, skip_target_sum);
    if (trc == 0) {
        *root_fd_out = tfd;
        memcpy(uuid_out, tuuid, 16);
        if (root_path_out)
            snprintf(root_path_out, PATH_MAX, "%s", target_dir);
        return 0;
    }
    if (trc != TSDB_ERR_NOTFOUND) {
        close(tfd);
        return trc;
    }

    DIR *d = dir_open_own(tfd);
    if (!d) {
        close(tfd);
        return TSDB_ERR_IO;
    }
    char found_name[256] = {0};
    int found_count = 0;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        uint8_t u[16];
        if (strlen(e->d_name) == 32 && bks_hex_decode(e->d_name, u, 16) == 0) {
            struct stat st;
            if (fstatat(tfd, e->d_name, &st, AT_SYMLINK_NOFOLLOW) == 0 && S_ISDIR(st.st_mode)) {
                found_count++;
                if (found_count == 1)
                    snprintf(found_name, sizeof found_name, "%s", e->d_name);
            }
        }
    }
    if (errno)
        rc = TSDB_ERR_IO;
    closedir(d);
    if (rc) {
        close(tfd);
        return rc;
    }
    if (found_count == 0) {
        close(tfd);
        return TSDB_ERR_NOTFOUND;
    }
    if (found_count > 1) {
        fprintf(stderr, "tsdb: bkstore: %s holds %d cluster subdirectories; specify cluster UUID\n",
                target_dir, found_count);
        close(tfd);
        return TSDB_ERR_INVALID;
    }
    int rfd = openat(tfd, found_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(tfd);
    if (rfd < 0)
        return (errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    uint8_t dir_uuid[16];
    bks_hex_decode(found_name, dir_uuid, 16);
    trc = target_read_at(rfd, tuuid, skip_target_sum);
    if (trc) {
        close(rfd);
        return trc;
    }
    if (memcmp(tuuid, dir_uuid, 16) != 0) {
        fprintf(stderr, "tsdb: bkstore: %s/%s/TARGET UUID does not match directory name\n", target_dir, found_name);
        close(rfd);
        return TSDB_ERR_CORRUPT;
    }
    *root_fd_out = rfd;
    memcpy(uuid_out, tuuid, 16);
    if (root_path_out)
        snprintf(root_path_out, PATH_MAX, "%s/%s", target_dir, found_name);
    return 0;
}

/* ---- store handle ---- */

struct bks_store {
    char root_path[PATH_MAX];
    uint8_t cluster_uuid[16];
    int root_fd;
    int files_fd;
    int objects_fd;
    int backups_fd;
};

int bks_open(const char *target_dir, const uint8_t cluster_uuid[16], bks_store **out)
{
    bks_env_init();
    if (!target_dir || !target_dir[0] || !cluster_uuid || !out)
        return TSDB_ERR_INVALID;
    *out = NULL;

    int rc = ensure_dir_path(target_dir);
    if (rc)
        return rc;

    int tfd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (tfd < 0)
        return TSDB_ERR_IO;

    /* Check if target_dir itself already has a TARGET file:
     * - different cluster UUID -> refuse;
     * - matching cluster UUID -> open target_dir directly as root_fd (never nest <uuid>/<uuid>/!). */
    uint8_t existing_uuid[16];
    char my_hex[33];
    bks_hex_encode(cluster_uuid, 16, my_hex);
    int root_fd = -1;
    bool direct_root = false;

    int trc = target_read_at(tfd, existing_uuid, false);
    if (trc == 0) {
        if (memcmp(existing_uuid, cluster_uuid, 16) != 0) {
            fprintf(stderr, "tsdb: bkstore: refusing open of %s: TARGET belongs to another cluster UUID\n", target_dir);
            close(tfd);
            return TSDB_ERR_INVALID;
        }
        root_fd = tfd;
        direct_root = true;
    } else if (trc != TSDB_ERR_NOTFOUND) {
        close(tfd);
        return trc;
    }

    if (!direct_root) {
        /* Refuse if target_dir already holds a <other_uuid_hex>/TARGET for a DIFFERENT cluster UUID. */
        DIR *d = dir_open_own(tfd);
        if (!d) {
            close(tfd);
            return TSDB_ERR_IO;
        }
        struct dirent *e;
        for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..") || !strcmp(e->d_name, my_hex))
                continue;
            uint8_t u[16];
            if (strlen(e->d_name) == 32 && bks_hex_decode(e->d_name, u, 16) == 0) {
                int sub = openat(tfd, e->d_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
                if (sub >= 0) {
                    uint8_t su[16];
                    int sr = target_read_at(sub, su, false);
                    close(sub);
                    if (sr == 0) {
                        fprintf(stderr, "tsdb: bkstore: refusing open of %s for cluster %s: already initialized for %s\n",
                                target_dir, my_hex, e->d_name);
                        rc = TSDB_ERR_INVALID;
                    } else if (sr == TSDB_ERR_CORRUPT) {
                        rc = TSDB_ERR_CORRUPT;
                    }
                }
            }
        }
        if (rc == 0 && errno)
            rc = TSDB_ERR_IO;
        closedir(d);
        if (rc) {
            close(tfd);
            return rc;
        }

        rc = ensure_subdir_open(tfd, my_hex, &root_fd);
        if (rc == 0 && (rc = ondisk_dir(tfd, "target")) != 0) /* found there: made by a run that may have died before its sync */
            close(root_fd);
        close(tfd);
        if (rc)
            return rc;
    }

    /* Fast path under LOCK_SH when TARGET and layout directories already exist: allows volume leaders to open the
     * target concurrently while the Raft leader (or another volume worker) holds a session LOCK_SH. Only fall back to
     * LOCK_EX for first-use TARGET / directory creation so concurrent initializers serialize cleanly. */
    int files_fd = -1, objects_fd = -1, backups_fd = -1;
    int need_init = 0;
    int lfd = lock_acquire(root_fd, false);
    if (lfd < 0) {
        close(root_fd);
        return TSDB_ERR_IO;
    }
    trc = target_read_at(root_fd, existing_uuid, false);
    if (trc == 0) {
        if (memcmp(existing_uuid, cluster_uuid, 16) != 0) {
            fprintf(stderr, "tsdb: bkstore: %s/%s/TARGET belongs to a different cluster UUID\n", target_dir, my_hex);
            rc = TSDB_ERR_INVALID;
        } else {
            files_fd = openat(root_fd, "files", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
            objects_fd = openat(root_fd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
            backups_fd = openat(root_fd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
            if (files_fd < 0 || objects_fd < 0 || backups_fd < 0) {
                if (backups_fd >= 0) {
                    close(backups_fd);
                    backups_fd = -1;
                }
                if (objects_fd >= 0) {
                    close(objects_fd);
                    objects_fd = -1;
                }
                if (files_fd >= 0) {
                    close(files_fd);
                    files_fd = -1;
                }
                need_init = 1;
            }
        }
    } else if (trc == TSDB_ERR_NOTFOUND) {
        need_init = 1;
    } else {
        rc = trc;
    }
    close(lfd);

    if (rc == 0 && need_init) {
        lfd = lock_acquire(root_fd, true);
        if (lfd < 0) {
            close(root_fd);
            return TSDB_ERR_IO;
        }
        trc = target_read_at(root_fd, existing_uuid, false);
        if (trc == TSDB_ERR_NOTFOUND) {
            rc = target_write_at(root_fd, cluster_uuid);
        } else if (trc == 0) {
            if (memcmp(existing_uuid, cluster_uuid, 16) != 0) {
                fprintf(stderr, "tsdb: bkstore: %s/%s/TARGET belongs to a different cluster UUID\n", target_dir,
                        my_hex);
                rc = TSDB_ERR_INVALID;
            }
        } else {
            rc = trc;
        }
        if (rc == 0)
            rc = ensure_subdir_open(root_fd, "files", &files_fd);
        if (rc == 0)
            rc = ensure_subdir_open(root_fd, "objects", &objects_fd);
        if (rc == 0)
            rc = ensure_subdir_open(root_fd, "backups", &backups_fd);
        close(lfd);
    }
    if (rc == 0) /* TARGET, files, objects and backups, whoever made them */
        rc = ondisk_dir(root_fd, "cluster@target");

    if (rc) {
        if (backups_fd >= 0)
            close(backups_fd);
        if (objects_fd >= 0)
            close(objects_fd);
        if (files_fd >= 0)
            close(files_fd);
        close(root_fd);
        return rc;
    }

    bks_store *st = calloc(1, sizeof *st);
    if (!st) {
        close(backups_fd);
        close(objects_fd);
        close(files_fd);
        close(root_fd);
        return TSDB_ERR_NOMEM;
    }
    int n = direct_root ? snprintf(st->root_path, sizeof st->root_path, "%s", target_dir)
                        : snprintf(st->root_path, sizeof st->root_path, "%s/%s", target_dir, my_hex);
    if (n <= 0 || (size_t)n >= sizeof st->root_path) {
        free(st);
        close(backups_fd);
        close(objects_fd);
        close(files_fd);
        close(root_fd);
        return TSDB_ERR_INVALID;
    }
    memcpy(st->cluster_uuid, cluster_uuid, 16);
    st->root_fd = root_fd;
    st->files_fd = files_fd;
    st->objects_fd = objects_fd;
    st->backups_fd = backups_fd;
    *out = st;
    return 0;
}

void bks_close(bks_store *st)
{
    if (!st)
        return;
    if (st->backups_fd >= 0)
        close(st->backups_fd);
    if (st->objects_fd >= 0)
        close(st->objects_fd);
    if (st->files_fd >= 0)
        close(st->files_fd);
    if (st->root_fd >= 0)
        close(st->root_fd);
    free(st);
}

const char *bks_root_path(const bks_store *st) { return st ? st->root_path : ""; }
const uint8_t *bks_cluster_uuid(const bks_store *st) { return st ? st->cluster_uuid : NULL; }

int bks_lock_shared(bks_store *st)
{
    if (!st || st->root_fd < 0)
        return TSDB_ERR_INVALID;
    return lock_acquire(st->root_fd, false);
}

void bks_unlock(int lock_fd)
{
    if (lock_fd >= 0)
        close(lock_fd);
}

/* ---- full offline .part checksum verification via pread ---- */

static uint64_t bks_part_hash(const part_header *h, size_t hlen, const void *index, size_t len, const void *trailer,
                              size_t tlen, const part_footer *f)
{
    uint64_t x = xxh64(h, hlen, 0);
    x = xxh64(index, len, x);
    if (tlen)
        x = xxh64(trailer, tlen, x);
    return xxh64(f, offsetof(part_footer, index_hash), x);
}

static bool bks_trailer_parse(const uint8_t *buf, size_t tlen, const tomb **t, uint32_t *n)
{
    *t = NULL;
    *n = 0;
    if (tlen == 0)
        return true;
    uint32_t cnt, magic;
    if (tlen < 8 || (uintptr_t)buf % _Alignof(tomb) != 0)
        return false;
    memcpy(&cnt, buf + tlen - 8, 4);
    memcpy(&magic, buf + tlen - 4, 4);
    if (magic != TOMB_MAGIC || cnt == 0 || (uint64_t)cnt * sizeof(tomb) + 8 != tlen)
        return false;
    const tomb *x = (const tomb *)buf;
    for (uint32_t i = 0; i < cnt; i++) {
        if (x[i].start >= x[i].end)
            return false;
        if (i && (x[i].series < x[i - 1].series || (x[i].series == x[i - 1].series && x[i].start < x[i - 1].end)))
            return false;
    }
    *t = x;
    *n = cnt;
    return true;
}

int bks_verify_part_fd(int fd, uint64_t expected_size)
{
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != expected_size)
        return TSDB_ERR_CORRUPT;
    if (expected_size < sizeof(part_header) + sizeof(part_footer))
        return TSDB_ERR_CORRUPT;

    part_header h;
    part_footer f;
    int rc = pread_exact(fd, &h, sizeof h, 0);
    if (rc)
        return rc;
    rc = pread_exact(fd, &f, sizeof f, expected_size - sizeof f);
    if (rc)
        return rc;

    if (memcmp(h.magic, PART_MAGIC, 8) != 0 || memcmp(f.magic, PART_END_MAGIC, 8) != 0)
        return TSDB_ERR_CORRUPT;
    if (h.version != FORMAT_VERSION || f.version != FORMAT_VERSION || h.granule_rows == 0 ||
        h.granule_rows > MAX_GRANULE_ROWS)
        return TSDB_ERR_CORRUPT;
    if (h.fno_lo > h.fno_hi || (h.fno_lo == 0) != (h.fno_hi == 0) || h.fno_hi >= FNO_BOUND_MAX)
        return TSDB_ERR_CORRUPT;
    if (f.index_off % 8 != 0 || f.index_len % 8 != 0 || f.index_off < sizeof h ||
        f.index_off > expected_size - sizeof f || f.index_len > expected_size - sizeof f - f.index_off)
        return TSDB_ERR_CORRUPT;

    size_t ilen = (size_t)f.index_len;
    size_t tlen = (size_t)(expected_size - sizeof f - f.index_off - f.index_len);
    uint8_t *ib = malloc(ilen + tlen + 8);
    if (!ib)
        return TSDB_ERR_NOMEM;
    rc = pread_exact(fd, ib, ilen + tlen, f.index_off);
    if (rc) {
        free(ib);
        return rc;
    }
    memset(ib + ilen + tlen, 0, 8);

    const tomb *tombs = NULL;
    uint32_t nt = 0;
    gix ix;
    if (bks_part_hash(&h, sizeof h, ib, ilen, ib + ilen, tlen, &f) != f.index_hash || f.min_ts > f.max_ts ||
        !bks_trailer_parse(ib + ilen, tlen, &tombs, &nt) || gix_parse(ib, ilen, f.ngranules, &ix) != 0) {
        free(ib);
        return TSDB_ERR_CORRUPT;
    }

    uint8_t *gbuf = NULL;
    size_t gbuf_cap = 0;
    uint64_t win_off = 0;
    size_t win_len = 0;
    uint64_t rows = 0, end = sizeof h;
    int64_t lo = INT64_MAX, hi = INT64_MIN;
    rc = 0;

    for (uint32_t i = 0; i < f.ngranules; i++) {
        uint32_t cnt = (uint32_t)gix_get(&ix, i, GF_COUNT);
        uint64_t goff = gix_get(&ix, i, GF_OFF);
        uint32_t ts_len = (uint32_t)gix_get(&ix, i, GF_TSLEN);
        uint32_t val_len = (uint32_t)gix_get(&ix, i, GF_VALLEN);
        uint32_t crc = (uint32_t)gix_get(&ix, i, GF_CRC);
        uint64_t ts_min_u = gix_get(&ix, i, GF_TSMIN);
        uint64_t span_u = gix_get(&ix, i, GF_SPAN);
        int64_t tmin = (int64_t)ts_min_u;
        int64_t tmax = (int64_t)(ts_min_u + span_u);
        uint64_t flags = gix_get(&ix, i, GF_FLAGS);
        uint64_t glen = (uint64_t)ts_len + val_len;
        if (flags & GT_SUMMARY) {
            if (cnt == 0 || ts_len != 0 || val_len != 0 || goff != 0 || crc != 0 || tmax < tmin) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            rows += cnt;
            if (tmin < lo)
                lo = tmin;
            if (tmax > hi)
                hi = tmax;
            continue;
        }
        if (cnt == 0 || cnt > h.granule_rows || ts_len == 0 || val_len == 0 || tmax < tmin || goff < end ||
            goff > f.index_off || glen > f.index_off - goff) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (goff < win_off || goff + glen > win_off + win_len) {
            size_t want = glen > BKS_IO_CHUNK ? (size_t)glen : BKS_IO_CHUNK;
            uint64_t avail = f.index_off - goff;
            if (want > avail)
                want = (size_t)avail;
            if (want > gbuf_cap) {
                uint8_t *nb = realloc(gbuf, want);
                if (!nb) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                gbuf = nb;
                gbuf_cap = want;
            }
            rc = pread_exact(fd, gbuf, want, goff);
            if (rc)
                break;
            win_off = goff;
            win_len = want;
        }
        const uint8_t *gptr = gbuf + (goff - win_off);
        if ((uint32_t)xxh64(gptr, (size_t)glen, 0) != crc) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        end = goff + glen;
        rows += cnt;
        if (tmin < lo)
            lo = tmin;
        if (tmax > hi)
            hi = tmax;
    }

    if (rc == 0) {
        if (end > f.index_off || f.index_off - end >= 8) {
            rc = TSDB_ERR_CORRUPT;
        } else if (f.index_off > end) {
            uint8_t pad[8] = {0};
            size_t plen = (size_t)(f.index_off - end);
            rc = pread_exact(fd, pad, plen, end);
            for (size_t i = 0; rc == 0 && i < plen; i++)
                if (pad[i] != 0)
                    rc = TSDB_ERR_CORRUPT;
        }
    }

    if (rc == 0) {
        for (uint32_t i = 0; i < nt; i++) {
            if (tombs[i].start < lo)
                lo = tombs[i].start;
            if (tombs[i].end - 1 > hi)
                hi = tombs[i].end - 1;
        }
        if (f.ngranules || nt) {
            if (rows != f.rows || lo != f.min_ts || hi != f.max_ts)
                rc = TSDB_ERR_CORRUPT;
        } else if (f.rows != 0) {
            rc = TSDB_ERR_CORRUPT;
        }
    }

    free(gbuf);
    free(ib);
    return rc;
}

/* ---- content-keyed files & immutable objects ---- */

static int copy_fd_to_dir_atomic(int src_fd, uint64_t expected_size, uint64_t expected_xxh64, int dst_dirfd,
                                 const char *final_name, bks_pace_fn pace, void *pace_ctx)
{
    char tmp[64];
    make_tmp_name(tmp, "f");
    int dst_fd = openat(dst_dirfd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (dst_fd < 0)
        return TSDB_ERR_IO;

    uint8_t *buf = malloc(BKS_IO_CHUNK);
    if (!buf) {
        close(dst_fd);
        unlinkat(dst_dirfd, tmp, 0);
        return TSDB_ERR_NOMEM;
    }

    bks_xs xs;
    bks_xs_init(&xs);
    uint64_t off = 0;
    int rc = 0;
    while (off < expected_size) {
        size_t take = expected_size - off > BKS_IO_CHUNK ? BKS_IO_CHUNK : (size_t)(expected_size - off);
        if (pace) {
            rc = pace(pace_ctx, take);
            if (rc)
                break;
        }
        rc = pread_exact(src_fd, buf, take, off);
        if (rc)
            break;
        bks_xs_update(&xs, buf, take);
        rc = write_exact(dst_fd, buf, take);
        if (rc)
            break;
        off += take;
    }
    free(buf);

    if (rc == 0 && bks_xs_digest(&xs) != expected_xxh64) {
        fprintf(stderr, "tsdb: bkstore: source checksum mismatch while copying %s\n", final_name);
        rc = TSDB_ERR_CORRUPT;
    }
    if (rc == 0 && tsdb_fdatasync(dst_fd) != 0)
        rc = TSDB_ERR_IO;
    if (close(dst_fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && renameat(dst_dirfd, tmp, dst_dirfd, final_name) != 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        unlinkat(dst_dirfd, tmp, 0);
        return rc;
    }
    if (tsdb_fsync(dst_dirfd) != 0)
        return TSDB_ERR_IO;
    return 0;
}

int bks_put_file_at(bks_store *st, int src_dirfd, const char *src_name, bool has_known, uint64_t known_size,
                    uint64_t known_xxh64, uint64_t *size_out, uint64_t *xxh64_out, bool *skipped_out, bks_pace_fn pace,
                    void *pace_ctx)
{
    if (!st || !src_name || !src_name[0])
        return TSDB_ERR_INVALID;
    if (skipped_out)
        *skipped_out = false;

    int sfd = bks_open_reg_at(src_dirfd, src_name);
    if (sfd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }

    struct stat sst;
    if (fstat(sfd, &sst) != 0) {
        close(sfd);
        return TSDB_ERR_IO;
    }
    if (!S_ISREG(sst.st_mode) || sst.st_size < 0) {
        close(sfd);
        return TSDB_ERR_CORRUPT;
    }

    uint64_t sz = 0;
    uint64_t xxh = 0;
    int rc = hash_fd_pread(sfd, &sz, &xxh);
    if (rc) {
        close(sfd);
        return rc;
    }
    if (has_known && (sz != known_size || xxh != known_xxh64)) {
        fprintf(stderr, "tsdb: bkstore: source %s mismatch (size %" PRIu64 "/%" PRIu64 " xxh %016" PRIx64 "/%016" PRIx64
                        ")\n",
                src_name, sz, known_size, xxh, known_xxh64);
        close(sfd);
        return TSDB_ERR_CORRUPT;
    }

    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0) {
        close(sfd);
        return TSDB_ERR_IO;
    }

    char xx_dir[4];
    snprintf(xx_dir, sizeof xx_dir, "%02x", (unsigned)(xxh >> 56));
    int xxfd = -1;
    rc = ensure_subdir_open(st->files_fd, xx_dir, &xxfd);
    if (rc) {
        close(lfd);
        close(sfd);
        return rc;
    }

    char key_name[64];
    snprintf(key_name, sizeof key_name, "%016" PRIx64 "-%" PRIu64, xxh, sz);

    /* If key already exists on target: verify regular file, exact size, AND full xxh64 checksum! */
    int dfd = bks_open_reg_at(xxfd, key_name);
    if (dfd >= 0) {
        uint64_t dsz = 0, dxxh = 0;
        rc = hash_fd_pread(dfd, &dsz, &dxxh);
        close(dfd);
        /* Its bytes were synced before it had this name, but the worker that named it may have been killed before it synced the
         * directory, and the publish syncs files/, not every files/<xx>. */
        if (rc == 0)
            rc = ondisk_dir(xxfd, "files@target");
        close(xxfd);
        close(lfd);
        close(sfd);
        if (rc)
            return rc;
        if (dsz != sz || dxxh != xxh) {
            fprintf(stderr, "tsdb: bkstore: existing key files/%s/%s mismatch (size %" PRIu64 "/%" PRIu64
                            " xxh %016" PRIx64 "/%016" PRIx64 ")\n",
                    xx_dir, key_name, dsz, sz, dxxh, xxh);
            return TSDB_ERR_CORRUPT;
        }
        if (size_out)
            *size_out = sz;
        if (xxh64_out)
            *xxh64_out = xxh;
        if (skipped_out)
            *skipped_out = true;
        return 0;
    } else if (errno != ENOENT) {
        int err = errno;
        close(xxfd);
        close(lfd);
        close(sfd);
        return err == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }

    rc = copy_fd_to_dir_atomic(sfd, sz, xxh, xxfd, key_name, pace, pace_ctx);
    close(xxfd);
    close(lfd);
    close(sfd);
    if (rc)
        return rc;
    if (size_out)
        *size_out = sz;
    if (xxh64_out)
        *xxh64_out = xxh;
    return 0;
}

int bks_put_file(bks_store *st, const char *src_path, bool has_known, uint64_t known_size, uint64_t known_xxh64,
                 uint64_t *size_out, uint64_t *xxh64_out, bool *skipped_out, bks_pace_fn pace, void *pace_ctx)
{
    if (!src_path || !src_path[0])
        return TSDB_ERR_INVALID;
    return bks_put_file_at(st, AT_FDCWD, src_path, has_known, known_size, known_xxh64, size_out, xxh64_out, skipped_out,
                           pace, pace_ctx);
}

int bks_has_object(bks_store *st, const uint8_t oid[16], uint64_t expected_size, uint64_t expected_xxh64)
{
    if (!st || !oid)
        return TSDB_ERR_INVALID;
    char hex[33], name[48];
    bks_hex_encode(oid, 16, hex);
    snprintf(name, sizeof name, "%s.part", hex);

    int fd = bks_open_reg_at(st->objects_fd, name);
    if (fd < 0) {
        if (errno == ENOENT)
            return 0;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    uint64_t sz = 0, xxh = 0;
    int rc = hash_fd_pread(fd, &sz, &xxh);
    close(fd);
    if (rc)
        return rc;
    if (sz != expected_size || xxh != expected_xxh64) {
        fprintf(stderr, "tsdb: bkstore: existing object objects/%s mismatch (size %" PRIu64 "/%" PRIu64
                        " xxh %016" PRIx64 "/%016" PRIx64 ")\n",
                name, sz, expected_size, xxh, expected_xxh64);
        return TSDB_ERR_CORRUPT;
    }
    return 1;
}

int bks_put_object_fd(bks_store *st, const uint8_t oid[16], int src_fd, uint64_t expected_size, uint64_t expected_xxh64,
                      bool *skipped_out, bks_pace_fn pace, void *pace_ctx)
{
    if (!st || !oid || src_fd < 0)
        return TSDB_ERR_INVALID;
    if (skipped_out)
        *skipped_out = false;

    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0)
        return TSDB_ERR_IO;

    int has = bks_has_object(st, oid, expected_size, expected_xxh64);
    if (has < 0) {
        close(lfd);
        return has;
    }
    if (has == 1) {
        if (skipped_out)
            *skipped_out = true;
        close(lfd);
        return 0;
    }

    int rc = bks_verify_part_fd(src_fd, expected_size);
    if (rc) {
        fprintf(stderr, "tsdb: bkstore: decoded .part failed checksum verification (rc=%d)\n", rc);
        close(lfd);
        return rc;
    }

    char hex[33], name[48];
    bks_hex_encode(oid, 16, hex);
    snprintf(name, sizeof name, "%s.part", hex);
    rc = copy_fd_to_dir_atomic(src_fd, expected_size, expected_xxh64, st->objects_fd, name, pace, pace_ctx);
    close(lfd);
    return rc;
}

int bks_put_object_buf(bks_store *st, const uint8_t oid[16], const void *data, size_t len, uint64_t expected_xxh64,
                       bool *skipped_out, bks_pace_fn pace, void *pace_ctx)
{
    if (!st || !oid || (!data && len > 0))
        return TSDB_ERR_INVALID;
    if (skipped_out)
        *skipped_out = false;

    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0)
        return TSDB_ERR_IO;

    int has = bks_has_object(st, oid, (uint64_t)len, expected_xxh64);
    if (has < 0) {
        close(lfd);
        return has;
    }
    if (has == 1) {
        if (skipped_out)
            *skipped_out = true;
        close(lfd);
        return 0;
    }

    if (xxh64(data ? data : "", len, 0) != expected_xxh64) {
        fprintf(stderr, "tsdb: bkstore: object buffer xxh64 mismatch\n");
        close(lfd);
        return TSDB_ERR_CORRUPT;
    }

    char tmp[64];
    make_tmp_name(tmp, "obj");
    int fd = openat(st->objects_fd, tmp, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd < 0) {
        close(lfd);
        return TSDB_ERR_IO;
    }

    const uint8_t *p = data;
    size_t off = 0;
    int rc = 0;
    while (off < len) {
        size_t take = len - off > BKS_IO_CHUNK ? BKS_IO_CHUNK : len - off;
        if (pace) {
            rc = pace(pace_ctx, take);
            if (rc)
                break;
        }
        rc = write_exact(fd, p + off, take);
        if (rc)
            break;
        off += take;
    }
    if (rc == 0)
        rc = bks_verify_part_fd(fd, (uint64_t)len);
    if (rc == 0 && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;

    char hex[33], name[48];
    bks_hex_encode(oid, 16, hex);
    snprintf(name, sizeof name, "%s.part", hex);
    if (rc == 0 && renameat(st->objects_fd, tmp, st->objects_fd, name) != 0)
        rc = TSDB_ERR_IO;
    if (rc != 0) {
        unlinkat(st->objects_fd, tmp, 0);
        close(lfd);
        return rc;
    }
    if (tsdb_fsync(st->objects_fd) != 0)
        rc = TSDB_ERR_IO;
    close(lfd);
    return rc;
}

/* ---- volume manifest (`backups/<id>/v<N>.man`) ---- */

void bks_vol_man_free(struct bks_vol_man *m)
{
    if (!m)
        return;
    free(m->files);
    free(m->objs);
    memset(m, 0, sizeof *m);
}

static bool bks_valid_name(const char *s, size_t max_len)
{
    size_t l = strlen(s);
    if (l == 0 || l >= max_len)
        return false;
    if (!strcmp(s, ".") || !strcmp(s, "..") || strchr(s, '/') != NULL)
        return false;
    return true;
}

static int cmp_file_entry(const void *a, const void *b)
{
    return strcmp(((const struct bks_file_entry *)a)->name, ((const struct bks_file_entry *)b)->name);
}

static int cmp_obj_entry(const void *a, const void *b)
{
    return strcmp(((const struct bks_obj_entry *)a)->name, ((const struct bks_obj_entry *)b)->name);
}

/* Buffered streaming reader with dual xxh64 (body [0, len-8) and whole file [0, len)) so large
 * manifests decode without holding a 64 MiB raw copy alongside the decoded entry arrays. */
struct bks_rd {
    int fd;
    uint64_t off, len;
    uint8_t *buf;
    size_t cap, pos, end;
    bks_xs xs_body;
    bks_xs xs_all;
};

static int bks_rd_init(struct bks_rd *r, int fd, uint64_t len)
{
    memset(r, 0, sizeof *r);
    r->fd = fd;
    r->len = len;
    r->cap = len < BKS_IO_CHUNK ? (size_t)(len ? len : 1) : BKS_IO_CHUNK;
    r->buf = malloc(r->cap);
    if (!r->buf)
        return TSDB_ERR_NOMEM;
    bks_xs_init(&r->xs_body);
    bks_xs_init(&r->xs_all);
    return 0;
}

static void bks_rd_free(struct bks_rd *r)
{
    free(r->buf);
    r->buf = NULL;
}

static int bks_rd_read(struct bks_rd *r, void *dst, size_t n)
{
    uint8_t *out = dst;
    while (n > 0) {
        if (r->pos == r->end) {
            if (r->off >= r->len)
                return TSDB_ERR_CORRUPT;
            size_t take = r->len - r->off > r->cap ? r->cap : (size_t)(r->len - r->off);
            int rc = pread_exact(r->fd, r->buf, take, r->off);
            if (rc)
                return rc;
            bks_xs_update(&r->xs_all, r->buf, take);
            if (r->len >= 8 && r->off < r->len - 8) {
                uint64_t body_rem = (r->len - 8) - r->off;
                size_t btake = body_rem > take ? take : (size_t)body_rem;
                bks_xs_update(&r->xs_body, r->buf, btake);
            }
            r->off += take;
            r->pos = 0;
            r->end = take;
        }
        size_t avail = r->end - r->pos;
        size_t cp = avail < n ? avail : n;
        memcpy(out, r->buf + r->pos, cp);
        r->pos += cp;
        out += cp;
        n -= cp;
    }
    return 0;
}

static int vol_man_encode(const struct bks_vol_man *m, uint8_t **buf_out, size_t *len_out)
{
    if (!m || m->volume < 0 || (m->nfiles > 0 && !m->files) || (m->nobjs > 0 && !m->objs))
        return TSDB_ERR_INVALID;
    if (m->nfiles > UINT32_MAX || m->nobjs > UINT32_MAX)
        return TSDB_ERR_INVALID;

    size_t total = 104 + 8;
    for (size_t i = 0; i < m->nfiles; i++) {
        if (!bks_valid_name(m->files[i].name, sizeof m->files[i].name))
            return TSDB_ERR_INVALID;
        size_t nl = strlen(m->files[i].name);
        if (nl > UINT16_MAX || total > SIZE_MAX - (2 + nl + 1 + 24))
            return TSDB_ERR_INVALID;
        total += 2 + nl + 1 + 24;
    }
    for (size_t i = 0; i < m->nobjs; i++) {
        if (!bks_valid_name(m->objs[i].name, sizeof m->objs[i].name))
            return TSDB_ERR_INVALID;
        size_t nl = strlen(m->objs[i].name);
        if (nl > UINT16_MAX || total > SIZE_MAX - (2 + nl + 16 + 24))
            return TSDB_ERR_INVALID;
        total += 2 + nl + 16 + 24;
    }

    uint8_t *b = malloc(total);
    if (!b)
        return TSDB_ERR_NOMEM;
    size_t o = 0;
    memcpy(b + o, BKS_VOL_MAGIC, 8), o += 8;
    put32(b + o, BKS_VERSION), o += 4;
    put32(b + o, m->flags), o += 4;
    put64(b + o, m->backup_id), o += 8;
    put64(b + o, (uint64_t)m->volume), o += 8;
    memcpy(b + o, m->vuuid, 16), o += 16;
    put64(b + o, m->p), o += 8;
    put64(b + o, m->epoch), o += 8;
    put64(b + o, m->p_seq), o += 8;
    put64(b + o, m->s_seq), o += 8;
    put64(b + o, m->s_first), o += 8;
    put64(b + o, m->done), o += 8;
    put32(b + o, (uint32_t)m->nfiles), o += 4;
    put32(b + o, (uint32_t)m->nobjs), o += 4;

    for (size_t i = 0; i < m->nfiles; i++) {
        uint16_t nl = (uint16_t)strlen(m->files[i].name);
        memcpy(b + o, &nl, 2), o += 2;
        memcpy(b + o, m->files[i].name, nl), o += nl;
        b[o++] = m->files[i].kind;
        put64(b + o, m->files[i].size), o += 8;
        put64(b + o, m->files[i].xxh64), o += 8;
        put64(b + o, m->files[i].ppos), o += 8;
    }
    for (size_t i = 0; i < m->nobjs; i++) {
        uint16_t nl = (uint16_t)strlen(m->objs[i].name);
        memcpy(b + o, &nl, 2), o += 2;
        memcpy(b + o, m->objs[i].name, nl), o += nl;
        memcpy(b + o, m->objs[i].oid, 16), o += 16;
        put64(b + o, m->objs[i].size), o += 8;
        put64(b + o, m->objs[i].xxh64), o += 8;
        put64(b + o, m->objs[i].ppos), o += 8;
    }
    put64(b + o, xxh64(b, o, 0));
    o += 8;

    *buf_out = b;
    *len_out = o;
    return 0;
}

static bool bks_kind_name_ok(uint8_t kind, const char *name)
{
    if (!bks_valid_name(name, sizeof(((struct bks_file_entry *)0)->name)))
        return false;
    if (!strncmp(name, "retired_", 8) || !strncmp(name, "settled_", 8))
        return false;
    switch (kind) {
    case BK_FILE_PART:
        return part_file_name(name);
    case BK_FILE_WAL:
        return wal_file_name(name);
    case BK_FILE_DICT:
        return !strcmp(name, "SERIES") || !strcmp(name, "STATES") || !strcmp(name, "RETENTION") ||
               !strcmp(name, "CLASSES") || !strcmp(name, "LOSSY");
    case BK_FILE_FNO:
        return !strcmp(name, FNO_FILE);
    case BK_FILE_MANIFEST:
        return !strcmp(name, "MANIFEST");
    case BK_FILE_META:
        return !strcmp(name, "META");
    case BK_FILE_RSTATE:
        return !strcmp(name, "RSTATE");
    case BK_FILE_PPOS:
        return !strcmp(name, "PPOS");
    case BK_FILE_CLOCK:
        return !strcmp(name, "CLOCK");
    default:
        return false;
    }
}

static int vol_man_decode_fd(int fd, uint64_t len, uint64_t expected_xxh, bool skip_sum, struct bks_vol_man *m,
                             uint64_t *raw_xxh)
{
    memset(m, 0, sizeof *m);
    const size_t head = 104;
    if (len < head + 8)
        return TSDB_ERR_CORRUPT;
    /* For large manifests, verify the whole-file hash first (extra sequential scan, bounded to page cache) so a
     * corrupt header's nf/no fields cannot trigger a large calloc (~4x len) before failing checksum verification. */
    if (!skip_sum && len > BKS_IO_CHUNK) {
        uint64_t sz = 0, hx = 0;
        int hrc = hash_fd_pread(fd, &sz, &hx);
        if (hrc)
            return hrc;
        if (raw_xxh)
            *raw_xxh = hx;
        if (sz != len || hx != expected_xxh)
            return TSDB_ERR_CORRUPT;
    }
    struct bks_rd rd;
    int rc = bks_rd_init(&rd, fd, len);
    if (rc)
        return rc;

    uint8_t hb[104];
    rc = bks_rd_read(&rd, hb, sizeof hb);
    if (rc) {
        bks_rd_free(&rd);
        return rc;
    }
    if (memcmp(hb, BKS_VOL_MAGIC, 8) != 0) {
        bks_rd_free(&rd);
        return TSDB_ERR_CORRUPT;
    }
    size_t o = 8;
    m->version = get32(hb + o), o += 4;
    m->flags = get32(hb + o), o += 4;
    m->backup_id = get64(hb + o), o += 8;
    m->volume = (int64_t)get64(hb + o), o += 8;
    memcpy(m->vuuid, hb + o, 16), o += 16;
    m->p = get64(hb + o), o += 8;
    m->epoch = get64(hb + o), o += 8;
    m->p_seq = get64(hb + o), o += 8;
    m->s_seq = get64(hb + o), o += 8;
    m->s_first = get64(hb + o), o += 8;
    m->done = get64(hb + o), o += 8;
    uint32_t nf = get32(hb + o);
    o += 4;
    uint32_t no = get32(hb + o);

    uint64_t body_rem = len - head - 8;
    if (m->version != BKS_VERSION || m->flags != 0 || m->volume < 0 || (uint64_t)nf * 28 > body_rem ||
        (uint64_t)no * 43 > body_rem - (uint64_t)nf * 28) {
        bks_rd_free(&rd);
        return TSDB_ERR_CORRUPT;
    }

    if (nf) {
        m->files = calloc(nf, sizeof *m->files);
        if (!m->files) {
            bks_rd_free(&rd);
            return TSDB_ERR_NOMEM;
        }
    }
    if (no) {
        m->objs = calloc(no, sizeof *m->objs);
        if (!m->objs) {
            bks_rd_free(&rd);
            bks_vol_man_free(m);
            return TSDB_ERR_NOMEM;
        }
    }

    bool ok = true;
    uint64_t rem = body_rem;
    for (uint32_t i = 0; ok && i < nf; i++) {
        uint8_t nlb[2], tail[25];
        if (rem < 2) {
            ok = false;
            break;
        }
        rc = bks_rd_read(&rd, nlb, 2);
        if (rc)
            break;
        rem -= 2;
        uint16_t nl = 0;
        memcpy(&nl, nlb, 2);
        if (nl == 0 || nl >= sizeof m->files[i].name || rem < (uint64_t)nl + 25) {
            ok = false;
            break;
        }
        struct bks_file_entry *f = &m->files[i];
        rc = bks_rd_read(&rd, f->name, nl);
        if (rc == 0)
            rc = bks_rd_read(&rd, tail, 25);
        if (rc)
            break;
        rem -= (uint64_t)nl + 25;
        if (memchr(f->name, 0, nl) || memchr(f->name, '/', nl)) {
            ok = false;
            break;
        }
        f->name[nl] = '\0';
        f->kind = tail[0];
        f->size = get64(tail + 1);
        f->xxh64 = get64(tail + 9);
        f->ppos = get64(tail + 17);
        ok = bks_kind_name_ok(f->kind, f->name);
        m->nfiles++;
    }
    for (uint32_t i = 0; rc == 0 && ok && i < no; i++) {
        uint8_t nlb[2], tail[40];
        if (rem < 2) {
            ok = false;
            break;
        }
        rc = bks_rd_read(&rd, nlb, 2);
        if (rc)
            break;
        rem -= 2;
        uint16_t nl = 0;
        memcpy(&nl, nlb, 2);
        if (nl == 0 || nl >= sizeof m->objs[i].name || rem < (uint64_t)nl + 40) {
            ok = false;
            break;
        }
        struct bks_obj_entry *ob = &m->objs[i];
        rc = bks_rd_read(&rd, ob->name, nl);
        if (rc == 0)
            rc = bks_rd_read(&rd, tail, 40);
        if (rc)
            break;
        rem -= (uint64_t)nl + 40;
        if (memchr(ob->name, 0, nl) || memchr(ob->name, '/', nl)) {
            ok = false;
            break;
        }
        ob->name[nl] = '\0';
        memcpy(ob->oid, tail, 16);
        ob->size = get64(tail + 16);
        ob->xxh64 = get64(tail + 24);
        ob->ppos = get64(tail + 32);
        ok = bks_valid_name(ob->name, sizeof ob->name) && ec_file_name(ob->name) &&
             strncmp(ob->name, "retired_", 8) != 0 && strncmp(ob->name, "settled_", 8) != 0;
        m->nobjs++;
    }
    if (rc == 0 && ok && rem != 0)
        ok = false;

    uint8_t sum_b[8];
    if (rc == 0 && ok)
        rc = bks_rd_read(&rd, sum_b, 8);
    uint64_t got_all = bks_xs_digest(&rd.xs_all);
    uint64_t got_body = bks_xs_digest(&rd.xs_body);
    bks_rd_free(&rd);
    if (rc) {
        bks_vol_man_free(m);
        return rc;
    }
    if (raw_xxh)
        *raw_xxh = got_all;
    if (!ok || (!skip_sum && (got_all != expected_xxh || got_body != get64(sum_b)))) {
        bks_vol_man_free(m);
        return TSDB_ERR_CORRUPT;
    }

    /* Check duplicate names in-place (files hold non-.ec names and objs hold .ec names, so the sets are disjoint). */
    if (m->nfiles > 1) {
        qsort(m->files, m->nfiles, sizeof *m->files, cmp_file_entry);
        for (size_t i = 1; i < m->nfiles; i++)
            if (strcmp(m->files[i - 1].name, m->files[i].name) == 0) {
                bks_vol_man_free(m);
                return TSDB_ERR_CORRUPT;
            }
    }
    if (m->nobjs > 1) {
        qsort(m->objs, m->nobjs, sizeof *m->objs, cmp_obj_entry);
        for (size_t i = 1; i < m->nobjs; i++)
            if (strcmp(m->objs[i - 1].name, m->objs[i].name) == 0) {
                bks_vol_man_free(m);
                return TSDB_ERR_CORRUPT;
            }
    }
    return 0;
}

static int ensure_backup_dir(bks_store *st, uint64_t backup_id, int *bk_fd_out)
{
    char id_str[32];
    snprintf(id_str, sizeof id_str, "%" PRIu64, backup_id);
    return ensure_subdir_open(st->backups_fd, id_str, bk_fd_out);
}

int bks_write_vol_man(bks_store *st, const struct bks_vol_man *m, uint64_t *size_out, uint64_t *xxh64_out)
{
    if (!st || !m || m->volume < 0)
        return TSDB_ERR_INVALID;
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = vol_man_encode(m, &buf, &len);
    if (rc)
        return rc;

    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0) {
        free(buf);
        return TSDB_ERR_IO;
    }
    int bk_fd = -1;
    rc = ensure_backup_dir(st, m->backup_id, &bk_fd);
    if (rc == 0) {
        /* Named by its own hash: a file MANIFEST names can never be replaced by a slower worker of an earlier
         * attempt, which writes another name (a pause between a check and the rename could not be closed otherwise,
         * and an NFS target has no lock that stops it). */
        char vname[BKS_VOL_MAN_NAME_MAX];
        bks_vol_man_name(m->volume, xxh64(buf, len, 0), vname, sizeof vname);
        rc = atomic_write_at(bk_fd, vname, buf, len);
        close(bk_fd);
    }
    close(lfd);
    if (rc == 0) {
        if (size_out)
            *size_out = (uint64_t)len;
        if (xxh64_out)
            *xxh64_out = xxh64(buf, len, 0);
    }
    free(buf);
    return rc;
}

int bks_vol_man_name(int64_t volume, uint64_t man_xxh64, char *buf, size_t cap)
{
    int n = snprintf(buf, cap, "v%" PRId64 ".%016" PRIx64 ".man", volume, man_xxh64);
    return (n > 0 && (size_t)n < cap) ? 0 : TSDB_ERR_INVALID;
}

int bks_meta_snap_name(uint64_t snap_xxh64, char *buf, size_t cap)
{
    int n = snprintf(buf, cap, "meta.%016" PRIx64 ".snap", snap_xxh64);
    return (n > 0 && (size_t)n < cap) ? 0 : TSDB_ERR_INVALID;
}

static int read_vol_man_at(int bk_fd, int64_t volume, uint64_t man_xxh64, bool skip_sum, struct bks_vol_man *out,
                           uint64_t *raw_size, uint64_t *raw_xxh)
{
    char vname[BKS_VOL_MAN_NAME_MAX];
    if (bks_vol_man_name(volume, man_xxh64, vname, sizeof vname) != 0)
        return TSDB_ERR_INVALID;
    int fd = bks_open_reg_at(bk_fd, vname);
    if (fd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > (64ull << 20)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t len = (uint64_t)st.st_size;
    if (raw_size)
        *raw_size = len;
    int rc = vol_man_decode_fd(fd, len, man_xxh64, skip_sum, out, raw_xxh);
    close(fd);
    if (rc == 0 && out->volume != volume) {
        bks_vol_man_free(out);
        return TSDB_ERR_CORRUPT;
    }
    return rc;
}

int bks_read_vol_man(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, int64_t volume,
                     uint64_t man_xxh64, struct bks_vol_man *out)
{
    if (!out || volume < 0)
        return TSDB_ERR_INVALID;
    int rfd = -1;
    uint8_t uuid[16];
    int rc = resolve_root_ro(target_dir, cluster_uuid, false, &rfd, uuid, NULL);
    if (rc)
        return rc;
    int bk_fd = -1;
    rc = open_backup_dir_nofollow(rfd, backup_id, &bk_fd);
    close(rfd);
    if (rc)
        return rc;
    rc = read_vol_man_at(bk_fd, volume, man_xxh64, false, out, NULL, NULL);
    close(bk_fd);
    if (rc == 0 && out->backup_id != backup_id) {
        bks_vol_man_free(out);
        return TSDB_ERR_CORRUPT;
    }
    return rc;
}

/* `v<volume>.<16 hex>.man` -> the hash, else false. */
static bool parse_vol_man_name(const char *name, int64_t volume, uint64_t *hash)
{
    char pre[32];
    int n = snprintf(pre, sizeof pre, "v%" PRId64 ".", volume);
    if (n <= 0 || strncmp(name, pre, (size_t)n) != 0)
        return false;
    const char *h = name + n;
    for (int i = 0; i < 16; i++)
        if (!((h[i] >= '0' && h[i] <= '9') || (h[i] >= 'a' && h[i] <= 'f')))
            return false;
    if (strcmp(h + 16, ".man") != 0)
        return false;
    *hash = strtoull(h, NULL, 16);
    return true;
}

int bks_find_vol_man(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, int64_t volume,
                     bks_vol_man_accept_fn accept, void *ctx, struct bks_vol_man *out, uint64_t *size_out,
                     uint64_t *xxh64_out)
{
    if (!out || volume < 0)
        return TSDB_ERR_INVALID;
    int rfd = -1;
    uint8_t uuid[16];
    int rc = resolve_root_ro(target_dir, cluster_uuid, false, &rfd, uuid, NULL);
    if (rc)
        return rc;
    int bk_fd = -1;
    rc = open_backup_dir_nofollow(rfd, backup_id, &bk_fd);
    close(rfd);
    if (rc)
        return rc;
    DIR *d = dir_open_own(bk_fd);
    if (!d) {
        close(bk_fd);
        return TSDB_ERR_IO;
    }
    bool have = false;
    uint64_t best_size = 0, best_hash = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t h;
        if (!parse_vol_man_name(e->d_name, volume, &h))
            continue;
        struct bks_vol_man vm;
        uint64_t sz = 0;
        if (read_vol_man_at(bk_fd, volume, h, false, &vm, &sz, NULL) != 0)
            continue; /* a torn or foreign file is not an attempt that finished */
        if (vm.backup_id != backup_id || (accept && !accept(&vm, ctx))) {
            bks_vol_man_free(&vm);
            continue;
        }
        if (have && (vm.epoch < out->epoch || (vm.epoch == out->epoch && vm.p <= out->p))) {
            bks_vol_man_free(&vm);
            continue;
        }
        if (have)
            bks_vol_man_free(out);
        *out = vm;
        best_size = sz;
        best_hash = h;
        have = true;
    }
    int ierr = errno;
    closedir(d);
    close(bk_fd);
    if (ierr != 0 && !have)
        return TSDB_ERR_IO;
    if (!have)
        return TSDB_ERR_NOTFOUND;
    if (size_out)
        *size_out = best_size;
    if (xxh64_out)
        *xxh64_out = best_hash;
    return 0;
}

/* ---- meta.snap ---- */

int bks_put_meta_snap(bks_store *st, uint64_t backup_id, const void *data, size_t len, uint64_t *size_out,
                      uint64_t *xxh64_out)
{
    if (!st || (!data && len > 0))
        return TSDB_ERR_INVALID;
    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0)
        return TSDB_ERR_IO;
    int bk_fd = -1;
    int rc = ensure_backup_dir(st, backup_id, &bk_fd);
    if (rc == 0) {
        char sname[BKS_META_SNAP_NAME_MAX]; /* named by its hash, like v<N>.man: immutable once MANIFEST names it */
        bks_meta_snap_name(xxh64(data ? data : "", len, 0), sname, sizeof sname);
        rc = atomic_write_at(bk_fd, sname, data ? data : "", len);
        close(bk_fd);
    }
    close(lfd);
    if (rc == 0) {
        if (size_out)
            *size_out = (uint64_t)len;
        if (xxh64_out)
            *xxh64_out = xxh64(data ? data : "", len, 0);
    }
    return rc;
}

/* ---- backup manifest (`backups/<id>/MANIFEST`) ---- */

void bks_manifest_free(struct bks_manifest *m)
{
    if (!m)
        return;
    free(m->vols);
    memset(m, 0, sizeof *m);
}

static int cmp_i64(const void *a, const void *b)
{
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

static int manifest_encode(const struct bks_manifest *m, uint8_t **buf_out, size_t *len_out)
{
    if (!m || (m->nvols > 0 && !m->vols) || m->nvols > UINT32_MAX)
        return TSDB_ERR_INVALID;
    if ((m->flags & ~BKS_MF_HAS_META_SNAP) != 0)
        return TSDB_ERR_INVALID;
    if (m->nvols > 1) {
        int64_t *ids = malloc(m->nvols * sizeof *ids);
        if (!ids)
            return TSDB_ERR_NOMEM;
        for (size_t i = 0; i < m->nvols; i++)
            ids[i] = m->vols[i].volume;
        qsort(ids, m->nvols, sizeof *ids, cmp_i64);
        bool dup = false;
        for (size_t i = 1; i < m->nvols; i++)
            if (ids[i] == ids[i - 1])
                dup = true;
        free(ids);
        if (dup)
            return TSDB_ERR_INVALID;
    }
    size_t total = 72 + m->nvols * 56 + 8;
    uint8_t *b = malloc(total);
    if (!b)
        return TSDB_ERR_NOMEM;
    size_t o = 0;
    memcpy(b + o, BKS_MAN_MAGIC, 8), o += 8;
    put32(b + o, BKS_VERSION), o += 4;
    put32(b + o, m->flags), o += 4;
    put64(b + o, m->backup_id), o += 8;
    memcpy(b + o, m->cluster_uuid, 16), o += 16;
    put64(b + o, (uint64_t)m->created_ms), o += 8;
    put32(b + o, m->format_version ? m->format_version : FORMAT_VERSION), o += 4;
    put32(b + o, (uint32_t)m->nvols), o += 4;
    put64(b + o, (m->flags & BKS_MF_HAS_META_SNAP) ? m->meta_snap_size : 0), o += 8;
    put64(b + o, (m->flags & BKS_MF_HAS_META_SNAP) ? m->meta_snap_xxh64 : 0), o += 8;

    for (size_t i = 0; i < m->nvols; i++) {
        if (m->vols[i].volume < 0) {
            free(b);
            return TSDB_ERR_INVALID;
        }
        put64(b + o, (uint64_t)m->vols[i].volume), o += 8;
        memcpy(b + o, m->vols[i].vuuid, 16), o += 16;
        put64(b + o, m->vols[i].p), o += 8;
        put64(b + o, m->vols[i].epoch), o += 8;
        put64(b + o, m->vols[i].man_size), o += 8;
        put64(b + o, m->vols[i].man_xxh64), o += 8;
    }
    put64(b + o, xxh64(b, o, 0));
    o += 8;

    *buf_out = b;
    *len_out = o;
    return 0;
}

static int manifest_decode(const uint8_t *b, size_t len, bool skip_sum, struct bks_manifest *m)
{
    memset(m, 0, sizeof *m);
    if (len < 72 + 8 || memcmp(b, BKS_MAN_MAGIC, 8) != 0)
        return TSDB_ERR_CORRUPT;
    if (!skip_sum && get64(b + len - 8) != xxh64(b, len - 8, 0))
        return TSDB_ERR_CORRUPT;

    size_t o = 8;
    m->version = get32(b + o), o += 4;
    m->flags = get32(b + o), o += 4;
    m->backup_id = get64(b + o), o += 8;
    memcpy(m->cluster_uuid, b + o, 16), o += 16;
    m->created_ms = (int64_t)get64(b + o), o += 8;
    m->format_version = get32(b + o), o += 4;
    uint32_t nv = get32(b + o);
    o += 4;
    m->meta_snap_size = get64(b + o), o += 8;
    m->meta_snap_xxh64 = get64(b + o), o += 8;

    if (m->version != BKS_VERSION || (m->flags & ~BKS_MF_HAS_META_SNAP) != 0)
        return TSDB_ERR_CORRUPT;
    if ((uint64_t)nv * 56 != (uint64_t)(len - 72 - 8))
        return TSDB_ERR_CORRUPT;

    if (nv) {
        m->vols = calloc(nv, sizeof *m->vols);
        if (!m->vols)
            return TSDB_ERR_NOMEM;
    }
    m->nvols = nv;
    for (uint32_t i = 0; i < nv; i++) {
        struct bks_man_vol *v = &m->vols[i];
        v->volume = (int64_t)get64(b + o), o += 8;
        memcpy(v->vuuid, b + o, 16), o += 16;
        v->p = get64(b + o), o += 8;
        v->epoch = get64(b + o), o += 8;
        v->man_size = get64(b + o), o += 8;
        v->man_xxh64 = get64(b + o), o += 8;
        if (v->volume < 0) {
            bks_manifest_free(m);
            return TSDB_ERR_CORRUPT;
        }
    }
    if (nv > 1) {
        int64_t *ids = malloc(nv * sizeof *ids);
        if (!ids) {
            bks_manifest_free(m);
            return TSDB_ERR_NOMEM;
        }
        for (uint32_t i = 0; i < nv; i++)
            ids[i] = m->vols[i].volume;
        qsort(ids, nv, sizeof *ids, cmp_i64);
        bool dup = false;
        for (uint32_t i = 1; i < nv; i++)
            if (ids[i] == ids[i - 1])
                dup = true;
        free(ids);
        if (dup) {
            bks_manifest_free(m);
            return TSDB_ERR_CORRUPT;
        }
    }
    return 0;
}

int bks_write_manifest(bks_store *st, const struct bks_manifest *m)
{
    if (!st || !m)
        return TSDB_ERR_INVALID;
    if (memcmp(m->cluster_uuid, st->cluster_uuid, 16) != 0)
        return TSDB_ERR_INVALID;
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = manifest_encode(m, &buf, &len);
    if (rc)
        return rc;

    /* Use LOCK_SH so nested callers holding bks_lock_shared() / bks_backup_cuts() never self-deadlock
     * (MANIFEST publish is atomic via unique .tmp + renameat; bks_delete takes LOCK_EX). */
    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0) {
        free(buf);
        return TSDB_ERR_IO;
    }
    /* Ensure any concurrently created files/<xx>, objects/, or backups/<id> subdirs are durable before MANIFEST! */
    if (tsdb_fsync(st->files_fd) != 0 || tsdb_fsync(st->objects_fd) != 0 || tsdb_fsync(st->backups_fd) != 0) {
        close(lfd);
        free(buf);
        return TSDB_ERR_IO;
    }
    int bk_fd = -1;
    rc = ensure_backup_dir(st, m->backup_id, &bk_fd);
    if (rc == 0) {
        if (tsdb_fsync(st->backups_fd) != 0)
            rc = TSDB_ERR_IO;
        if (rc == 0)
            rc = atomic_write_at(bk_fd, BKS_MANIFEST_FILE, buf, len);
        close(bk_fd);
    }
    close(lfd);
    free(buf);
    return rc;
}

static int read_manifest_at(int bk_fd, uint64_t expected_id, const uint8_t expected_uuid[16], bool skip_sum,
                            struct bks_manifest *out)
{
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = read_whole_at(bk_fd, BKS_MANIFEST_FILE, &buf, &len);
    if (rc)
        return rc;
    rc = manifest_decode(buf, len, skip_sum, out);
    free(buf);
    if (rc)
        return rc;
    if (out->backup_id != expected_id || memcmp(out->cluster_uuid, expected_uuid, 16) != 0) {
        bks_manifest_free(out);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

int bks_read_manifest(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, struct bks_manifest *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    int rfd = -1;
    uint8_t uuid[16];
    int rc = resolve_root_ro(target_dir, cluster_uuid, false, &rfd, uuid, NULL);
    if (rc)
        return rc;
    int bk_fd = -1;
    rc = open_backup_dir_nofollow(rfd, backup_id, &bk_fd);
    close(rfd);
    if (rc)
        return rc;
    rc = read_manifest_at(bk_fd, backup_id, uuid, false, out);
    close(bk_fd);
    return rc;
}

/* ---- offline verification (`bks_verify`) ---- */

int bks_verify(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, struct bks_verify_report *rep)
{
    bks_env_init();
    struct bks_verify_report local_rep;
    memset(&local_rep, 0, sizeof local_rep);
    bool skip_sum = mut_is(BKS_MUT_NOSUMCHECK);

    int rfd = -1;
    uint8_t uuid[16];
    char rpath[PATH_MAX];
    int rc = resolve_root_ro(target_dir, cluster_uuid, skip_sum, &rfd, uuid, rpath);
    if (rc)
        return rc;

    int bk_fd = -1;
    rc = open_backup_dir_nofollow(rfd, backup_id, &bk_fd);
    if (rc) {
        close(rfd);
        return rc;
    }

    struct bks_manifest man;
    rc = read_manifest_at(bk_fd, backup_id, uuid, skip_sum, &man);
    if (rc) {
        if (rc == TSDB_ERR_CORRUPT)
            fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 ": corrupt MANIFEST\n", backup_id);
        close(bk_fd);
        close(rfd);
        return rc;
    }

    /* Check meta.snap if flagged. */
    if (man.flags & BKS_MF_HAS_META_SNAP) {
        char sname[BKS_META_SNAP_NAME_MAX];
        (void)bks_meta_snap_name(man.meta_snap_xxh64, sname, sizeof sname);
        int mfd = bks_open_reg_at(bk_fd, sname);
        if (mfd < 0) {
            int e = errno;
            fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 ": missing or unreadable meta.snap\n", backup_id);
            rc = (e == ENOENT || e == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
        } else {
            struct stat mst;
            if (fstat(mfd, &mst) != 0) {
                rc = TSDB_ERR_IO;
            } else if (!S_ISREG(mst.st_mode) || mst.st_size < 0 || (uint64_t)mst.st_size != man.meta_snap_size) {
                fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 ": meta.snap size mismatch\n", backup_id);
                rc = TSDB_ERR_CORRUPT;
            } else if (!skip_sum) {
                uint64_t sz = 0, xxh = 0;
                rc = hash_fd_pread(mfd, &sz, &xxh);
                if (rc == 0 && (sz != man.meta_snap_size || xxh != man.meta_snap_xxh64)) {
                    fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 ": meta.snap checksum mismatch\n", backup_id);
                    rc = TSDB_ERR_CORRUPT;
                }
            }
            if (rc == 0)
                local_rep.bytes_checked += man.meta_snap_size;
            close(mfd);
        }
    }

    /* Verify every volume manifest and every referenced file/object. */
    for (size_t vi = 0; rc == 0 && vi < man.nvols; vi++) {
        const struct bks_man_vol *mv = &man.vols[vi];
        struct bks_vol_man vm;
        uint64_t vraw_sz = 0, vraw_xxh = 0;
        rc = read_vol_man_at(bk_fd, mv->volume, mv->man_xxh64, skip_sum, &vm, &vraw_sz, &vraw_xxh);
        if (rc) {
            fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": manifest unreadable/corrupt (rc=%d)\n",
                    backup_id, mv->volume, rc);
            if (rc == TSDB_ERR_NOTFOUND)
                rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (vraw_sz != mv->man_size || (!skip_sum && vraw_xxh != mv->man_xxh64) || vm.backup_id != backup_id ||
            vm.volume != mv->volume || memcmp(vm.vuuid, mv->vuuid, 16) != 0 || vm.p != mv->p || vm.epoch != mv->epoch) {
            fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": v<N>.man header/checksum mismatch\n",
                    backup_id, mv->volume);
            bks_vol_man_free(&vm);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        local_rep.volumes++;
        local_rep.bytes_checked += vraw_sz;

        /* Check every content-keyed file (step-by-step O_NOFOLLOW). */
        for (size_t fi = 0; rc == 0 && fi < vm.nfiles; fi++) {
            const struct bks_file_entry *fe = &vm.files[fi];
            char frel[64];
            rc = bks_file_relpath(fe->xxh64, fe->size, frel, sizeof frel);
            if (rc)
                break;
            int ffd = -1;
            rc = open_key_file_nofollow(rfd, fe->xxh64, fe->size, &ffd);
            if (rc) {
                fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": missing file %s (%s)\n",
                        backup_id, mv->volume, fe->name, frel);
                break;
            }
            struct stat fst;
            if (fstat(ffd, &fst) != 0) {
                rc = TSDB_ERR_IO;
            } else if (!S_ISREG(fst.st_mode) || fst.st_size < 0 || (uint64_t)fst.st_size != fe->size) {
                fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": file %s (%s) size mismatch\n",
                        backup_id, mv->volume, fe->name, frel);
                rc = TSDB_ERR_CORRUPT;
            } else if (!skip_sum) {
                uint64_t sz = 0, xxh = 0;
                rc = hash_fd_pread(ffd, &sz, &xxh);
                if (rc == 0 && (sz != fe->size || xxh != fe->xxh64)) {
                    fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": file %s (%s) xxh64 mismatch\n",
                            backup_id, mv->volume, fe->name, frel);
                    rc = TSDB_ERR_CORRUPT;
                }
                if (rc == 0 && fe->kind == BK_FILE_PART) {
                    rc = bks_verify_part_fd(ffd, fe->size);
                    if (rc) {
                        fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64
                                        ": .part %s (%s) failed part checksum verification (rc=%d)\n",
                                backup_id, mv->volume, fe->name, frel, rc);
                    } else {
                        local_rep.parts_checked++;
                    }
                }
            } else if (fe->kind == BK_FILE_PART) {
                local_rep.parts_checked++;
            }
            close(ffd);
            if (rc == 0) {
                local_rep.files_checked++;
                local_rep.bytes_checked += fe->size;
            }
        }

        /* Check every decoded EC object (`objects/<oid_hex>.part`, step-by-step O_NOFOLLOW). */
        for (size_t oi = 0; rc == 0 && oi < vm.nobjs; oi++) {
            const struct bks_obj_entry *oe = &vm.objs[oi];
            char orel[64];
            rc = bks_obj_relpath(oe->oid, orel, sizeof orel);
            if (rc)
                break;
            int ofd = -1;
            rc = open_obj_file_nofollow(rfd, oe->oid, &ofd);
            if (rc) {
                fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": missing object %s (%s)\n",
                        backup_id, mv->volume, oe->name, orel);
                break;
            }
            struct stat ost;
            if (fstat(ofd, &ost) != 0) {
                rc = TSDB_ERR_IO;
            } else if (!S_ISREG(ost.st_mode) || ost.st_size < 0 || (uint64_t)ost.st_size != oe->size) {
                fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": object %s (%s) size mismatch\n",
                        backup_id, mv->volume, oe->name, orel);
                rc = TSDB_ERR_CORRUPT;
            } else if (!skip_sum) {
                uint64_t sz = 0, xxh = 0;
                rc = hash_fd_pread(ofd, &sz, &xxh);
                if (rc == 0 && (sz != oe->size || xxh != oe->xxh64)) {
                    fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64 ": object %s (%s) xxh64 mismatch\n",
                            backup_id, mv->volume, oe->name, orel);
                    rc = TSDB_ERR_CORRUPT;
                }
                if (rc == 0) {
                    rc = bks_verify_part_fd(ofd, oe->size);
                    if (rc) {
                        fprintf(stderr, "tsdb: bkstore: verify backup %" PRIu64 " v%" PRId64
                                        ": object %s (%s) failed part checksum verification (rc=%d)\n",
                                backup_id, mv->volume, oe->name, orel, rc);
                    }
                }
            }
            close(ofd);
            if (rc == 0) {
                local_rep.objects_checked++;
                local_rep.bytes_checked += oe->size;
            }
        }

        bks_vol_man_free(&vm);
    }

    bks_manifest_free(&man);
    close(bk_fd);
    close(rfd);
    if (rc == 0 && rep)
        *rep = local_rep;
    return rc;
}

/* ---- list (`bks_list`) ---- */

static int cmp_bk_info(const void *a, const void *b)
{
    uint64_t x = ((const struct bks_backup_info *)a)->backup_id;
    uint64_t y = ((const struct bks_backup_info *)b)->backup_id;
    return (x > y) - (x < y);
}

/* Opens `backups/<name>` for the mark phase of bks_delete and for bks_list. 0: `*fd` is the directory. TSDB_ERR_NOTFOUND:
 * nothing to look at (gone since the listing, or a plain file that is no backup). Anything else is an error the caller
 * must not read as "no such backup": a backup whose directory cannot be opened may still be complete, and bks_delete
 * would sweep its files (EIO or ESTALE on NFS, EMFILE, EACCES; a symlink is no directory tsdb made). */
static int open_backup_dir(int backups_fd, const char *name, int *fd)
{
    *fd = openat(backups_fd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (*fd >= 0)
        return 0;
    int e = errno;
    if (e == ENOENT)
        return TSDB_ERR_NOTFOUND;
    if (e == ENOTDIR || e == ELOOP) {
        struct stat st;
        if (fstatat(backups_fd, name, &st, AT_SYMLINK_NOFOLLOW) != 0)
            return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
        return S_ISLNK(st.st_mode) ? TSDB_ERR_CORRUPT : TSDB_ERR_NOTFOUND;
    }
    return TSDB_ERR_IO;
}

int bks_list(const char *target_dir, const uint8_t *cluster_uuid, struct bks_backup_info **out, size_t *count_out)
{
    if (!out || !count_out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    *count_out = 0;

    int rfd = -1;
    uint8_t uuid[16];
    int rc = resolve_root_ro(target_dir, cluster_uuid, false, &rfd, uuid, NULL);
    if (rc)
        return rc;

    int bfd = openat(rfd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(rfd);
    if (bfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;

    DIR *d = dir_open_own(bfd);
    if (!d) {
        close(bfd);
        return TSDB_ERR_IO;
    }

    struct bks_backup_info *list = NULL;
    size_t n = 0, cap = 0;
    struct dirent *e;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        uint64_t bid = 0;
        if (parse_u64_dec_exact(e->d_name, &bid) != 0)
            continue;
        int bk_fd;
        int orc = open_backup_dir(bfd, e->d_name, &bk_fd);
        if (orc == TSDB_ERR_NOTFOUND)
            continue;
        if (orc != 0) {
            fprintf(stderr, "tsdb: bkstore: list: cannot open backups/%s (rc=%d)\n", e->d_name, orc);
            rc = orc;
            break;
        }
        if (n == cap) {
            size_t nc = cap ? cap * 2 : 16;
            void *p = realloc(list, nc * sizeof *list);
            if (!p) {
                close(bk_fd);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            list = p;
            cap = nc;
        }
        struct bks_backup_info *bi = &list[n++];
        memset(bi, 0, sizeof *bi);
        bi->backup_id = bid;
        struct bks_manifest man;
        if (read_manifest_at(bk_fd, bid, uuid, false, &man) == 0) {
            bi->complete = true;
            bi->created_ms = man.created_ms;
            bi->nvols = (uint32_t)man.nvols;
            bi->format_version = man.format_version;
            bks_manifest_free(&man);
        }
        close(bk_fd);
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);
    close(bfd);

    if (rc) {
        free(list);
        return rc;
    }
    if (n > 1)
        qsort(list, n, sizeof *list, cmp_bk_info);
    *out = list;
    *count_out = n;
    return 0;
}

/* ---- hash sets for mark-and-sweep (`bks_delete`) ---- */

typedef struct bks_key_slot {
    uint64_t xxh64;
    uint64_t size;
    bool used;
} bks_key_slot;

typedef struct bks_keyset {
    bks_key_slot *slots;
    size_t cap, len;
} bks_keyset;

static uint64_t hash_key_pair(uint64_t h, uint64_t sz)
{
    uint64_t x = h ^ (sz * BKS_P2);
    x ^= x >> 33;
    x *= BKS_P2;
    x ^= x >> 29;
    return x;
}

static int keyset_grow(bks_keyset *s, size_t ncap)
{
    bks_key_slot *ns = calloc(ncap, sizeof *ns);
    if (!ns)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < s->cap; i++) {
        if (!s->slots[i].used)
            continue;
        size_t idx = (size_t)hash_key_pair(s->slots[i].xxh64, s->slots[i].size) & (ncap - 1);
        while (ns[idx].used)
            idx = (idx + 1) & (ncap - 1);
        ns[idx] = s->slots[i];
    }
    free(s->slots);
    s->slots = ns;
    s->cap = ncap;
    return 0;
}

static int keyset_add(bks_keyset *s, uint64_t h, uint64_t sz)
{
    if (s->len * 10 >= s->cap * 7) {
        int rc = keyset_grow(s, s->cap ? s->cap * 2 : 64);
        if (rc)
            return rc;
    }
    size_t idx = (size_t)hash_key_pair(h, sz) & (s->cap - 1);
    while (s->slots[idx].used) {
        if (s->slots[idx].xxh64 == h && s->slots[idx].size == sz)
            return 0;
        idx = (idx + 1) & (s->cap - 1);
    }
    s->slots[idx].xxh64 = h;
    s->slots[idx].size = sz;
    s->slots[idx].used = true;
    s->len++;
    return 0;
}

static bool keyset_has(const bks_keyset *s, uint64_t h, uint64_t sz)
{
    if (!s->cap)
        return false;
    size_t idx = (size_t)hash_key_pair(h, sz) & (s->cap - 1);
    while (s->slots[idx].used) {
        if (s->slots[idx].xxh64 == h && s->slots[idx].size == sz)
            return true;
        idx = (idx + 1) & (s->cap - 1);
    }
    return false;
}

typedef struct bks_oid_slot {
    uint8_t oid[16];
    bool used;
} bks_oid_slot;

typedef struct bks_oidset {
    bks_oid_slot *slots;
    size_t cap, len;
} bks_oidset;

static uint64_t hash_oid(const uint8_t oid[16]) { return hash_key_pair(get64(oid), get64(oid + 8)); }

static int oidset_grow(bks_oidset *s, size_t ncap)
{
    bks_oid_slot *ns = calloc(ncap, sizeof *ns);
    if (!ns)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < s->cap; i++) {
        if (!s->slots[i].used)
            continue;
        size_t idx = (size_t)hash_oid(s->slots[i].oid) & (ncap - 1);
        while (ns[idx].used)
            idx = (idx + 1) & (ncap - 1);
        ns[idx] = s->slots[i];
    }
    free(s->slots);
    s->slots = ns;
    s->cap = ncap;
    return 0;
}

static int oidset_add(bks_oidset *s, const uint8_t oid[16])
{
    if (s->len * 10 >= s->cap * 7) {
        int rc = oidset_grow(s, s->cap ? s->cap * 2 : 64);
        if (rc)
            return rc;
    }
    size_t idx = (size_t)hash_oid(oid) & (s->cap - 1);
    while (s->slots[idx].used) {
        if (memcmp(s->slots[idx].oid, oid, 16) == 0)
            return 0;
        idx = (idx + 1) & (s->cap - 1);
    }
    memcpy(s->slots[idx].oid, oid, 16);
    s->slots[idx].used = true;
    s->len++;
    return 0;
}

static bool oidset_has(const bks_oidset *s, const uint8_t oid[16])
{
    if (!s->cap)
        return false;
    size_t idx = (size_t)hash_oid(oid) & (s->cap - 1);
    while (s->slots[idx].used) {
        if (memcmp(s->slots[idx].oid, oid, 16) == 0)
            return true;
        idx = (idx + 1) & (s->cap - 1);
    }
    return false;
}

/* Removes a backup directory: unlinks MANIFEST FIRST + fsyncs directory, then removes all remaining files and rmdirs. */
static int remove_backup_dir(int backups_fd, const char *id_str)
{
    int bk_fd = openat(backups_fd, id_str, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (bk_fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;

    /* 1. Unlink MANIFEST FIRST and fsync so power loss immediately marks the backup incomplete. */
    if (unlinkat(bk_fd, BKS_MANIFEST_FILE, 0) != 0 && errno != ENOENT) {
        close(bk_fd);
        return TSDB_ERR_IO;
    }
    if (tsdb_fsync(bk_fd) != 0) {
        close(bk_fd);
        return TSDB_ERR_IO;
    }

    /* 2. Remove every remaining file inside backups/<id>/. */
    int rc = 0;
    DIR *d = dir_open_own(bk_fd);
    if (!d) {
        close(bk_fd);
        return TSDB_ERR_IO;
    }
    char (*names)[256] = NULL;
    size_t n = 0, cap = 0;
    struct dirent *e;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        if (n == cap) {
            size_t nc = cap ? cap * 2 : 32;
            void *p = realloc(names, nc * sizeof *names);
            if (!p) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            names = p;
            cap = nc;
        }
        snprintf(names[n++], sizeof names[0], "%s", e->d_name);
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);

    for (size_t i = 0; rc == 0 && i < n; i++) {
        if (unlinkat(bk_fd, names[i], 0) != 0 && errno != ENOENT)
            rc = TSDB_ERR_IO;
    }
    free(names);
    if (rc == 0 && tsdb_fsync(bk_fd) != 0)
        rc = TSDB_ERR_IO;
    close(bk_fd);
    if (rc)
        return rc;

    if (unlinkat(backups_fd, id_str, AT_REMOVEDIR) != 0 && errno != ENOENT)
        return TSDB_ERR_IO;
    if (tsdb_fsync(backups_fd) != 0)
        return TSDB_ERR_IO;
    return 0;
}

static bool parse_key_filename(const char *name, uint64_t *xxh_out, uint64_t *size_out)
{
    if (strlen(name) < 18 || name[16] != '-')
        return false;
    return parse_u64_hex16(name, xxh_out) == 0 && parse_u64_dec_exact(name + 17, size_out) == 0;
}

static bool parse_obj_filename(const char *name, uint8_t oid_out[16])
{
    if (strlen(name) != 37 || strcmp(name + 32, ".part") != 0)
        return false;
    char hex[33];
    memcpy(hex, name, 32);
    hex[32] = '\0';
    return bks_hex_decode(hex, oid_out, 16) == 0;
}

int bks_delete(const char *target_dir, const uint8_t *cluster_uuid, uint64_t backup_id, struct bks_delete_report *rep)
{
    struct bks_delete_report local_rep;
    memset(&local_rep, 0, sizeof local_rep);

    int rfd = -1;
    uint8_t uuid[16];
    int rc = resolve_root_ro(target_dir, cluster_uuid, false, &rfd, uuid, NULL);
    if (rc)
        return rc;

    int lfd = lock_acquire(rfd, true);
    if (lfd < 0) {
        close(rfd);
        return TSDB_ERR_IO;
    }

    int backups_fd = openat(rfd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (backups_fd < 0) {
        rc = errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
        close(lfd);
        close(rfd);
        return rc;
    }

    char id_str[32];
    snprintf(id_str, sizeof id_str, "%" PRIu64, backup_id);
    rc = remove_backup_dir(backups_fd, id_str);
    if (rc) {
        close(backups_fd);
        close(lfd);
        close(rfd);
        return rc;
    }

    /* Mark: collect all content keys & object oids referenced by remaining complete backups. */
    bks_keyset kept_keys = {0};
    bks_oidset kept_oids = {0};

    DIR *bd = dir_open_own(backups_fd);
    if (!bd) {
        rc = TSDB_ERR_IO;
    } else {
        struct dirent *e;
        for (errno = 0; rc == 0 && (e = readdir(bd)); errno = 0) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                continue;
            uint64_t bid = 0;
            if (parse_u64_dec_exact(e->d_name, &bid) != 0)
                continue;
            int bk_fd;
            int orc = open_backup_dir(backups_fd, e->d_name, &bk_fd);
            if (orc == TSDB_ERR_NOTFOUND)
                continue;
            if (orc != 0) {
                /* Same rule as an unreadable MANIFEST below: not knowing what a backup holds must not sweep it. */
                fprintf(stderr, "tsdb: bkstore: delete mark aborted: cannot open backups/%s (rc=%d)\n", e->d_name,
                        orc);
                rc = orc;
                break;
            }
            struct bks_manifest man;
            int mrc = read_manifest_at(bk_fd, bid, uuid, false, &man);
            if (mrc == TSDB_ERR_NOTFOUND) {
                /* Incomplete backup (no MANIFEST): not marked. */
                close(bk_fd);
                continue;
            }
            if (mrc != 0) {
                /* Corrupt or unreadable complete backup manifest: abort sweep rather than risk deleting live data! */
                fprintf(stderr, "tsdb: bkstore: delete mark aborted: backup %" PRIu64 " MANIFEST unreadable (rc=%d)\n",
                        bid, mrc);
                close(bk_fd);
                rc = mrc;
                break;
            }
            for (size_t vi = 0; rc == 0 && vi < man.nvols; vi++) {
                struct bks_vol_man vm;
                uint64_t vraw_sz = 0, vraw_xxh = 0;
                int vrc = read_vol_man_at(bk_fd, man.vols[vi].volume, man.vols[vi].man_xxh64, false, &vm, &vraw_sz, &vraw_xxh);
                if (vrc != 0) {
                    fprintf(stderr, "tsdb: bkstore: delete mark aborted: backup %" PRIu64 " v%" PRId64
                                    ".man unreadable (rc=%d)\n",
                            bid, man.vols[vi].volume, vrc);
                    rc = vrc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT : vrc;
                    break;
                }
                if (vraw_sz != man.vols[vi].man_size || vraw_xxh != man.vols[vi].man_xxh64 || vm.backup_id != bid) {
                    fprintf(stderr, "tsdb: bkstore: delete mark aborted: backup %" PRIu64 " v%" PRId64
                                    ".man header/checksum mismatch\n",
                            bid, man.vols[vi].volume);
                    bks_vol_man_free(&vm);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                for (size_t fi = 0; rc == 0 && fi < vm.nfiles; fi++)
                    rc = keyset_add(&kept_keys, vm.files[fi].xxh64, vm.files[fi].size);
                for (size_t oi = 0; rc == 0 && oi < vm.nobjs; oi++)
                    rc = oidset_add(&kept_oids, vm.objs[oi].oid);
                bks_vol_man_free(&vm);
            }
            bks_manifest_free(&man);
            close(bk_fd);
        }
        if (rc == 0 && errno)
            rc = TSDB_ERR_IO;
        closedir(bd);
    }
    close(backups_fd);
    if (rc)
        fprintf(stderr, "tsdb: bkstore: backup %" PRIu64 " is removed, but nothing was swept: its files stay on the target"
                        " until the next successful delete\n", backup_id);

    /* Sweep `files/<xx>/<xxh64>-<size>`. */
    if (rc == 0) {
        int files_fd = openat(rfd, "files", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (files_fd >= 0) {
            DIR *fd_top = dir_open_own(files_fd);
            if (!fd_top) {
                rc = TSDB_ERR_IO;
            } else {
                struct dirent *de;
                for (errno = 0; rc == 0 && (de = readdir(fd_top)); errno = 0) {
                    if (!strcmp(de->d_name, ".") || !strcmp(de->d_name, ".."))
                        continue;
                    if (strlen(de->d_name) != 2 || hex_nibble(de->d_name[0]) < 0 || hex_nibble(de->d_name[1]) < 0)
                        continue;
                    int xxfd = openat(files_fd, de->d_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
                    if (xxfd < 0)
                        continue;
                    DIR *xd = dir_open_own(xxfd);
                    if (!xd) {
                        close(xxfd);
                        rc = TSDB_ERR_IO;
                        break;
                    }
                    char (*drop)[256] = NULL;
                    size_t ndrop = 0, dcap = 0;
                    char (*drop_tmp)[256] = NULL;
                    size_t ndrop_tmp = 0, dcap_tmp = 0;
                    struct dirent *fe;
                    for (errno = 0; rc == 0 && (fe = readdir(xd)); errno = 0) {
                        if (!strcmp(fe->d_name, ".") || !strcmp(fe->d_name, ".."))
                            continue;
                        if (strncmp(fe->d_name, ".tmp.", 5) == 0) {
                            /* Active writers hold LOCK_SH, so under LOCK_EX any .tmp.* is an orphan. */
                            if (ndrop_tmp == dcap_tmp) {
                                size_t nc = dcap_tmp ? dcap_tmp * 2 : 16;
                                void *p = realloc(drop_tmp, nc * sizeof *drop_tmp);
                                if (!p) {
                                    rc = TSDB_ERR_NOMEM;
                                    break;
                                }
                                drop_tmp = p;
                                dcap_tmp = nc;
                            }
                            snprintf(drop_tmp[ndrop_tmp++], sizeof drop_tmp[0], "%s", fe->d_name);
                            continue;
                        }
                        uint64_t kh = 0, ksz = 0;
                        if (!parse_key_filename(fe->d_name, &kh, &ksz))
                            continue;
                        if (keyset_has(&kept_keys, kh, ksz)) {
                            local_rep.files_kept++;
                        } else {
                            if (ndrop == dcap) {
                                size_t nc = dcap ? dcap * 2 : 32;
                                void *p = realloc(drop, nc * sizeof *drop);
                                if (!p) {
                                    rc = TSDB_ERR_NOMEM;
                                    break;
                                }
                                drop = p;
                                dcap = nc;
                            }
                            snprintf(drop[ndrop++], sizeof drop[0], "%s", fe->d_name);
                        }
                    }
                    if (rc == 0 && errno)
                        rc = TSDB_ERR_IO;
                    closedir(xd);
                    for (size_t i = 0; rc == 0 && i < ndrop; i++) {
                        if (unlinkat(xxfd, drop[i], 0) == 0 || errno == ENOENT)
                            local_rep.files_swept++;
                        else
                            rc = TSDB_ERR_IO;
                    }
                    for (size_t i = 0; rc == 0 && i < ndrop_tmp; i++) {
                        if (unlinkat(xxfd, drop_tmp[i], 0) != 0 && errno != ENOENT)
                            rc = TSDB_ERR_IO;
                    }
                    free(drop);
                    free(drop_tmp);
                    if (rc == 0 && (ndrop > 0 || ndrop_tmp > 0) && tsdb_fsync(xxfd) != 0)
                        rc = TSDB_ERR_IO;
                    close(xxfd);
                }
                if (rc == 0 && errno)
                    rc = TSDB_ERR_IO;
                closedir(fd_top);
            }
            close(files_fd);
        } else if (errno != ENOENT) {
            rc = TSDB_ERR_IO;
        }
    }

    /* Sweep `objects/<oid_hex>.part`. */
    if (rc == 0) {
        int obj_fd = openat(rfd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (obj_fd >= 0) {
            DIR *od = dir_open_own(obj_fd);
            if (!od) {
                rc = TSDB_ERR_IO;
            } else {
                char (*drop)[256] = NULL;
                size_t ndrop = 0, dcap = 0;
                char (*drop_tmp)[256] = NULL;
                size_t ndrop_tmp = 0, dcap_tmp = 0;
                struct dirent *oe;
                for (errno = 0; rc == 0 && (oe = readdir(od)); errno = 0) {
                    if (!strcmp(oe->d_name, ".") || !strcmp(oe->d_name, ".."))
                        continue;
                    if (strncmp(oe->d_name, ".tmp.", 5) == 0) {
                        if (ndrop_tmp == dcap_tmp) {
                            size_t nc = dcap_tmp ? dcap_tmp * 2 : 16;
                            void *p = realloc(drop_tmp, nc * sizeof *drop_tmp);
                            if (!p) {
                                rc = TSDB_ERR_NOMEM;
                                break;
                            }
                            drop_tmp = p;
                            dcap_tmp = nc;
                        }
                        snprintf(drop_tmp[ndrop_tmp++], sizeof drop_tmp[0], "%s", oe->d_name);
                        continue;
                    }
                    uint8_t oid[16];
                    if (!parse_obj_filename(oe->d_name, oid))
                        continue;
                    if (oidset_has(&kept_oids, oid)) {
                        local_rep.objects_kept++;
                    } else {
                        if (ndrop == dcap) {
                            size_t nc = dcap ? dcap * 2 : 32;
                            void *p = realloc(drop, nc * sizeof *drop);
                            if (!p) {
                                rc = TSDB_ERR_NOMEM;
                                break;
                            }
                            drop = p;
                            dcap = nc;
                        }
                        snprintf(drop[ndrop++], sizeof drop[0], "%s", oe->d_name);
                    }
                }
                if (rc == 0 && errno)
                    rc = TSDB_ERR_IO;
                closedir(od);
                for (size_t i = 0; rc == 0 && i < ndrop; i++) {
                    if (unlinkat(obj_fd, drop[i], 0) == 0 || errno == ENOENT)
                        local_rep.objects_swept++;
                    else
                        rc = TSDB_ERR_IO;
                }
                for (size_t i = 0; rc == 0 && i < ndrop_tmp; i++) {
                    if (unlinkat(obj_fd, drop_tmp[i], 0) != 0 && errno != ENOENT)
                        rc = TSDB_ERR_IO;
                }
                free(drop);
                free(drop_tmp);
                if (rc == 0 && (ndrop > 0 || ndrop_tmp > 0) && tsdb_fsync(obj_fd) != 0)
                    rc = TSDB_ERR_IO;
            }
            close(obj_fd);
        } else if (errno != ENOENT) {
            rc = TSDB_ERR_IO;
        }
    }

    free(kept_keys.slots);
    free(kept_oids.slots);
    close(lfd);
    close(rfd);
    if (rc == 0 && rep)
        *rep = local_rep;
    return rc;
}

/* ---- cut copying & high-level backup helper ---- */

#ifdef TSDB_TEST_HOOKS
/* Used ONLY by planted mutant `skipbyname`: loads the newest existing complete backup's v<N>.man for `volume`. */
static bool load_prev_vol_man_for_mutant(bks_store *st, uint64_t cur_backup_id, int64_t volume, struct bks_vol_man *out)
{
    memset(out, 0, sizeof *out);
    DIR *d = dir_open_own(st->backups_fd);
    if (!d)
        return false;
    uint64_t best_id = 0;
    bool have = false;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        uint64_t bid = 0;
        if (parse_u64_dec_exact(e->d_name, &bid) != 0 || bid == cur_backup_id)
            continue;
        int bk_fd = openat(st->backups_fd, e->d_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (bk_fd < 0)
            continue;
        struct bks_manifest man;
        if (read_manifest_at(bk_fd, bid, st->cluster_uuid, false, &man) == 0) {
            if (!have || bid > best_id) {
                struct bks_vol_man tmp;
                uint64_t mx = 0;
                for (size_t mi = 0; mi < man.nvols; mi++)
                    if (man.vols[mi].volume == volume)
                        mx = man.vols[mi].man_xxh64;
                if (read_vol_man_at(bk_fd, volume, mx, false, &tmp, NULL, NULL) == 0) {
                    if (have)
                        bks_vol_man_free(out);
                    *out = tmp;
                    best_id = bid;
                    have = true;
                }
            }
            bks_manifest_free(&man);
        }
        close(bk_fd);
    }
    closedir(d);
    return have;
}
#endif

static int open_ec_rec_from_cut(int cut_fd, const char *ec_name, bool cluster_ec, ec_record *rec_out)
{
    struct stat st;
    if (fstatat(cut_fd, ec_name, &st, AT_SYMLINK_NOFOLLOW) != 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    if (!S_ISREG(st.st_mode))
        return TSDB_ERR_CORRUPT;
    part *ecp = NULL;
    int rc = part_open_ec_at(cut_fd, ec_name, ec_name, cluster_ec, false, &ecp);
    if (rc != 0 || !ecp || !ecp->ec) {
        if (ecp)
            part_unref(ecp);
        return rc ? rc : TSDB_ERR_CORRUPT;
    }
    *rec_out = ecp->ec->rec;
    rec_out->sums = NULL;
    if (ecp->ec->rec.nsums) {
        rec_out->sums = malloc(ecp->ec->rec.nsums * sizeof *rec_out->sums);
        if (!rec_out->sums) {
            part_unref(ecp);
            return TSDB_ERR_NOMEM;
        }
        memcpy(rec_out->sums, ecp->ec->rec.sums, ecp->ec->rec.nsums * sizeof *rec_out->sums);
    }
    part_unref(ecp);
    return 0;
}

int bks_copy_cut(bks_store *st, uint64_t backup_id, const char *cut_dir, bool cluster_ec, bks_obj_decode_fn decode_fn,
                 void *decode_ctx, bks_pace_fn pace, void *pace_ctx, struct bks_man_vol *vol_out,
                 struct bks_copy_stats *stats_out)
{
    bks_env_init();
    if (!st || !cut_dir || !cut_dir[0])
        return TSDB_ERR_INVALID;

    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0)
        return TSDB_ERR_IO;

    struct bk_cut_man cm;
    int rc = bk_cut_man_read(cut_dir, &cm);
    if (rc) {
        close(lfd);
        return rc;
    }
    int64_t vol_num = cm.volume >= 0 ? cm.volume : 0;

    int cut_fd = open(cut_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (cut_fd < 0) {
        bk_cut_man_free(&cm);
        close(lfd);
        return (errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }

    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    vm.version = BKS_VERSION;
    vm.backup_id = backup_id;
    vm.volume = vol_num;
    memcpy(vm.vuuid, cm.uuid, 16);
    vm.p = cm.p;
    vm.epoch = cm.epoch;
    vm.p_seq = cm.p_seq;
    vm.s_seq = cm.s_seq;
    vm.s_first = cm.s_first;
    vm.done = cm.done;

    size_t nf = 0, no = 0;
    for (size_t i = 0; i < cm.nfiles; i++) {
        if (cm.files[i].kind == BK_FILE_EC)
            no++;
        else
            nf++;
    }
    if (nf) {
        vm.files = calloc(nf, sizeof *vm.files);
        if (!vm.files)
            rc = TSDB_ERR_NOMEM;
    }
    if (rc == 0 && no) {
        vm.objs = calloc(no, sizeof *vm.objs);
        if (!vm.objs)
            rc = TSDB_ERR_NOMEM;
    }

#ifdef TSDB_TEST_HOOKS
    struct bks_vol_man prev_vm = {0};
    bool have_prev = false;
    if (rc == 0 && mut_is(BKS_MUT_SKIPBYNAME))
        have_prev = load_prev_vol_man_for_mutant(st, backup_id, vol_num, &prev_vm);
#endif

    struct bks_copy_stats local_stats;
    memset(&local_stats, 0, sizeof local_stats);

    for (size_t i = 0; rc == 0 && i < cm.nfiles; i++) {
        /* Poll cancel hook on every entry so cancel is responsive even across large dedup-skip loops. */
        if (pace) {
            rc = pace(pace_ctx, 0);
            if (rc)
                break;
        }
        const struct bk_cut_file *cf = &cm.files[i];
        if (cf->kind != BK_FILE_EC) {
            size_t nl = strlen(cf->name);
            if (nl == 0 || nl >= sizeof vm.files[0].name) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            struct bks_file_entry *fe = &vm.files[vm.nfiles++];
            memcpy(fe->name, cf->name, nl + 1);
            fe->kind = cf->kind;
            fe->ppos = cf->ppos;

#ifdef TSDB_TEST_HOOKS
            /* Planted bug (skipbyname): skips copying a file if the same filename appeared in a prior backup,
             * reusing its stale key even when content changed! */
            if (have_prev) {
                const struct bks_file_entry *old = NULL;
                for (size_t j = 0; j < prev_vm.nfiles; j++) {
                    if (strcmp(prev_vm.files[j].name, cf->name) == 0) {
                        old = &prev_vm.files[j];
                        break;
                    }
                }
                if (old) {
                    fe->size = old->size;
                    fe->xxh64 = old->xxh64;
                    local_stats.files_skipped++;
                    local_stats.bytes_skipped += old->size;
                    continue;
                }
            }
#endif

            /* Verify young .part checksums BEFORE publishing so bit-rot on live disk is never archived silently. */
            if (cf->kind == BK_FILE_PART) {
                int pfd = openat(cut_fd, cf->name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
                if (pfd < 0) {
                    rc = (errno == ENOENT || errno == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
                    fprintf(stderr, "tsdb: bkstore: cut .part %s unreadable (rc=%d)\n", cf->name, rc);
                    break;
                }
                rc = bks_verify_part_fd(pfd, cf->size);
                close(pfd);
                if (rc) {
                    fprintf(stderr, "tsdb: bkstore: cut .part %s failed part checksum verification (rc=%d)\n",
                            cf->name, rc);
                    break;
                }
            }

            uint64_t sz = 0, xxh = 0;
            bool skipped = false;
            bool has_known = (cf->flags & BK_FF_XXH64) != 0;
            rc = bks_put_file_at(st, cut_fd, cf->name, has_known, cf->size, cf->xxh64, &sz, &xxh, &skipped, pace,
                                 pace_ctx);
            if (rc)
                break;
            fe->size = sz;
            fe->xxh64 = xxh;
            if (skipped) {
                local_stats.files_skipped++;
                local_stats.bytes_skipped += sz;
            } else {
                local_stats.files_copied++;
                local_stats.bytes_copied += sz;
            }
        } else {
            ec_record rec;
            memset(&rec, 0, sizeof rec);
            rc = open_ec_rec_from_cut(cut_fd, cf->name, cluster_ec, &rec);
            if (rc) {
                fprintf(stderr, "tsdb: bkstore: failed to read .ec record %s (rc=%d)\n", cf->name, rc);
                break;
            }
            size_t nl = strlen(cf->name);
            if (nl == 0 || nl >= sizeof vm.objs[0].name) {
                ec_record_free(&rec);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            struct bks_obj_entry *oe = &vm.objs[vm.nobjs++];
            memcpy(oe->name, cf->name, nl + 1);
            memcpy(oe->oid, rec.oid, 16);
            oe->size = rec.object_len;
            oe->xxh64 = rec.object_xxh64;
            oe->ppos = cf->ppos ? cf->ppos : rec.ppos;

            int has = bks_has_object(st, rec.oid, rec.object_len, rec.object_xxh64);
            if (has < 0) {
                rc = has;
                ec_record_free(&rec);
                break;
            }
            if (has == 1) {
                local_stats.objects_skipped++;
                local_stats.bytes_skipped += rec.object_len;
                ec_record_free(&rec);
                continue;
            }
            if (!decode_fn) {
                fprintf(stderr, "tsdb: bkstore: .ec file %s requires an EC decode provider\n", cf->name);
                rc = TSDB_ERR_INVALID;
                ec_record_free(&rec);
                break;
            }

            /* Decode into a temporary file inside target objects/ dir, then verify and publish atomically. */
            char tmp[64];
            make_tmp_name(tmp, "dec");
            int tfd = openat(st->objects_fd, tmp, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
            if (tfd < 0) {
                rc = TSDB_ERR_IO;
                ec_record_free(&rec);
                break;
            }
            rc = decode_fn(decode_ctx, cut_dir, cf, &rec, tfd);
            if (rc == 0) {
                /* Verify full decoded size/xxh64 and .part checksums before publishing! */
                uint64_t dec_sz = 0, dec_xxh = 0;
                rc = hash_fd_pread(tfd, &dec_sz, &dec_xxh);
                if (rc == 0 && (dec_sz != rec.object_len || dec_xxh != rec.object_xxh64)) {
                    fprintf(stderr, "tsdb: bkstore: decoded .ec %s mismatch (size %" PRIu64 "/%" PRIu64
                                    " xxh %016" PRIx64 "/%016" PRIx64 ")\n",
                            cf->name, dec_sz, rec.object_len, dec_xxh, rec.object_xxh64);
                    rc = TSDB_ERR_CORRUPT;
                }
                if (rc == 0)
                    rc = bks_verify_part_fd(tfd, rec.object_len);
                if (rc == 0 && tsdb_fdatasync(tfd) != 0)
                    rc = TSDB_ERR_IO;
                if (close(tfd) != 0 && rc == 0)
                    rc = TSDB_ERR_IO;
                tfd = -1;
                if (rc == 0) {
                    char hex[33], final_name[48];
                    bks_hex_encode(rec.oid, 16, hex);
                    snprintf(final_name, sizeof final_name, "%s.part", hex);
                    if (renameat(st->objects_fd, tmp, st->objects_fd, final_name) != 0)
                        rc = TSDB_ERR_IO;
                    else if (tsdb_fsync(st->objects_fd) != 0)
                        rc = TSDB_ERR_IO;
                }
                if (rc == 0) {
                    local_stats.objects_copied++;
                    local_stats.bytes_copied += rec.object_len;
                } else {
                    unlinkat(st->objects_fd, tmp, 0);
                }
            } else {
                close(tfd);
                unlinkat(st->objects_fd, tmp, 0);
            }
            ec_record_free(&rec);
        }
    }

#ifdef TSDB_TEST_HOOKS
    if (have_prev)
        bks_vol_man_free(&prev_vm);
#endif

    uint64_t vman_sz = 0, vman_xxh = 0;
    if (rc == 0)
        rc = bks_write_vol_man(st, &vm, &vman_sz, &vman_xxh);

    if (rc == 0 && vol_out) {
        memset(vol_out, 0, sizeof *vol_out);
        vol_out->volume = vm.volume;
        memcpy(vol_out->vuuid, vm.vuuid, 16);
        vol_out->p = vm.p;
        vol_out->epoch = vm.epoch;
        vol_out->man_size = vman_sz;
        vol_out->man_xxh64 = vman_xxh;
    }
    if (rc == 0 && stats_out) {
        stats_out->files_copied += local_stats.files_copied;
        stats_out->files_skipped += local_stats.files_skipped;
        stats_out->objects_copied += local_stats.objects_copied;
        stats_out->objects_skipped += local_stats.objects_skipped;
        stats_out->bytes_copied += local_stats.bytes_copied;
        stats_out->bytes_skipped += local_stats.bytes_skipped;
    }

    bks_vol_man_free(&vm);
    close(cut_fd);
    bk_cut_man_free(&cm);
    close(lfd);
    return rc;
}

#ifdef TSDB_TEST_HOOKS
/* Precomputes v<N>.man size & xxh64 in memory without writing files (used ONLY by `manifestfirst` mutant). */
static int preview_cut_vol_man(uint64_t backup_id, const struct bks_cut_src *cs, struct bks_man_vol *vol_out)
{
    struct bk_cut_man cm;
    int rc = bk_cut_man_read(cs->cut_dir, &cm);
    if (rc)
        return rc;
    int cut_fd = open(cs->cut_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (cut_fd < 0) {
        bk_cut_man_free(&cm);
        return TSDB_ERR_IO;
    }
    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    vm.version = BKS_VERSION;
    vm.backup_id = backup_id;
    vm.volume = cm.volume >= 0 ? cm.volume : 0;
    memcpy(vm.vuuid, cm.uuid, 16);
    vm.p = cm.p;
    vm.epoch = cm.epoch;
    vm.p_seq = cm.p_seq;
    vm.s_seq = cm.s_seq;
    vm.s_first = cm.s_first;
    vm.done = cm.done;
    size_t nf = 0, no = 0;
    for (size_t i = 0; i < cm.nfiles; i++) {
        if (cm.files[i].kind == BK_FILE_EC)
            no++;
        else
            nf++;
    }
    if (nf)
        vm.files = calloc(nf, sizeof *vm.files);
    if (no)
        vm.objs = calloc(no, sizeof *vm.objs);
    if ((nf && !vm.files) || (no && !vm.objs))
        rc = TSDB_ERR_NOMEM;

    for (size_t i = 0; rc == 0 && i < cm.nfiles; i++) {
        const struct bk_cut_file *cf = &cm.files[i];
        if (cf->kind != BK_FILE_EC) {
            size_t nl = strlen(cf->name);
            if (nl == 0 || nl >= sizeof vm.files[0].name) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            struct bks_file_entry *fe = &vm.files[vm.nfiles++];
            memcpy(fe->name, cf->name, nl + 1);
            fe->kind = cf->kind;
            fe->ppos = cf->ppos;
            if (cf->flags & BK_FF_XXH64) {
                fe->size = cf->size;
                fe->xxh64 = cf->xxh64;
            } else {
                int fd = openat(cut_fd, cf->name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
                if (fd < 0) {
                    rc = TSDB_ERR_IO;
                } else {
                    rc = hash_fd_pread(fd, &fe->size, &fe->xxh64);
                    close(fd);
                }
            }
        } else {
            ec_record rec;
            memset(&rec, 0, sizeof rec);
            rc = open_ec_rec_from_cut(cut_fd, cf->name, cs->cluster_ec, &rec);
            if (rc == 0) {
                size_t nl = strlen(cf->name);
                if (nl == 0 || nl >= sizeof vm.objs[0].name) {
                    rc = TSDB_ERR_CORRUPT;
                } else {
                    struct bks_obj_entry *oe = &vm.objs[vm.nobjs++];
                    memcpy(oe->name, cf->name, nl + 1);
                    memcpy(oe->oid, rec.oid, 16);
                    oe->size = rec.object_len;
                    oe->xxh64 = rec.object_xxh64;
                    oe->ppos = cf->ppos ? cf->ppos : rec.ppos;
                }
                ec_record_free(&rec);
            }
        }
    }
    uint8_t *buf = NULL;
    size_t len = 0;
    if (rc == 0)
        rc = vol_man_encode(&vm, &buf, &len);
    if (rc == 0) {
        memset(vol_out, 0, sizeof *vol_out);
        vol_out->volume = vm.volume;
        memcpy(vol_out->vuuid, vm.vuuid, 16);
        vol_out->p = vm.p;
        vol_out->epoch = vm.epoch;
        vol_out->man_size = (uint64_t)len;
        vol_out->man_xxh64 = xxh64(buf, len, 0);
    }
    free(buf);
    bks_vol_man_free(&vm);
    close(cut_fd);
    bk_cut_man_free(&cm);
    return rc;
}
#endif

int bks_backup_cuts(bks_store *st, uint64_t backup_id, const struct bks_cut_src *cuts, size_t ncuts,
                    const void *meta_snap, size_t meta_len, bks_pace_fn pace, void *pace_ctx,
                    struct bks_copy_stats *stats_out)
{
    bks_env_init();
    if (!st || (ncuts > 0 && !cuts))
        return TSDB_ERR_INVALID;

    /* Hold LOCK_SH across the entire backup lifecycle (copy + meta.snap + MANIFEST publish)
     * so concurrent bks_delete (LOCK_EX) can never sweep files/objects before MANIFEST lands! */
    int lfd = lock_acquire(st->root_fd, false);
    if (lfd < 0)
        return TSDB_ERR_IO;

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = backup_id;
    memcpy(man.cluster_uuid, st->cluster_uuid, 16);
    man.created_ms = bks_now_ms();
    man.format_version = FORMAT_VERSION;
    man.nvols = ncuts;
    if (ncuts) {
        man.vols = calloc(ncuts, sizeof *man.vols);
        if (!man.vols) {
            close(lfd);
            return TSDB_ERR_NOMEM;
        }
    }

    int rc = 0;
#ifdef TSDB_TEST_HOOKS
    if (mut_is(BKS_MUT_MANIFEST_FIRST)) {
        /* Planted bug (manifestfirst): writes backups/<id>/MANIFEST BEFORE writing v<N>.man, meta.snap, and files! */
        for (size_t i = 0; rc == 0 && i < ncuts; i++)
            rc = preview_cut_vol_man(backup_id, &cuts[i], &man.vols[i]);
        if (rc == 0 && meta_snap) {
            man.flags |= BKS_MF_HAS_META_SNAP;
            man.meta_snap_size = (uint64_t)meta_len;
            man.meta_snap_xxh64 = xxh64(meta_snap, meta_len, 0);
        }
        if (rc == 0)
            rc = bks_write_manifest(st, &man);
        for (size_t i = 0; rc == 0 && i < ncuts; i++) {
            struct bks_man_vol mv;
            rc = bks_copy_cut(st, backup_id, cuts[i].cut_dir, cuts[i].cluster_ec, cuts[i].decode_fn,
                              cuts[i].decode_ctx, pace, pace_ctx, &mv, stats_out);
        }
        if (rc == 0 && meta_snap)
            rc = bks_put_meta_snap(st, backup_id, meta_snap, meta_len, NULL, NULL);
        bks_manifest_free(&man);
        close(lfd);
        return rc;
    }
#endif

    for (size_t i = 0; rc == 0 && i < ncuts; i++) {
        rc = bks_copy_cut(st, backup_id, cuts[i].cut_dir, cuts[i].cluster_ec, cuts[i].decode_fn, cuts[i].decode_ctx,
                          pace, pace_ctx, &man.vols[i], stats_out);
    }
    if (rc == 0 && meta_snap) {
        uint64_t msz = 0, mxxh = 0;
        rc = bks_put_meta_snap(st, backup_id, meta_snap, meta_len, &msz, &mxxh);
        if (rc == 0) {
            man.flags |= BKS_MF_HAS_META_SNAP;
            man.meta_snap_size = msz;
            man.meta_snap_xxh64 = mxxh;
        }
    }
    if (rc == 0)
        rc = bks_write_manifest(st, &man);

    bks_manifest_free(&man);
    close(lfd);
    return rc;
}
