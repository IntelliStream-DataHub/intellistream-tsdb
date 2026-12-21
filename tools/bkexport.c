/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Offline cluster backup export (tools/bkexport.h; v0.11.0 P2; docs/design-cluster-data.md §14.2 step 4, E42).
 *
 * Reads a verified offline backup from src/bkstore.[ch], validates format and metadata snapshot versions,
 * materializes each selected volume into a private mkdtemp scratch directory as a plain read-only engine
 * strictly bounded at commit point P, and streams all series into one TSDBDUMP export stream via tools/dump.[ch].
 */
#include "common.h"
#include "bkexport.h"
#include "dump.h"

#include "bkcut.h"
#include "bkstore.h"
#include "internal.h"
#include "meta.h"
#include "tsdb.h"

#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zstd.h>

#define BKEXP_IO_CHUNK (256u << 10)

/* ------------------------------------------------------------------ test hooks / mutants */

int bkexport_mutant;
#ifdef TSDB_TEST_HOOKS
void (*bkexport_test_after_verify)(const char *dir);
uint64_t bkexport_test_copied;
#endif

int bkexport_mutant_parse(const char *name)
{
    if (!name)
        return -1;
    if (strcmp(name, "none") == 0)
        return BKEXP_MUT_NONE;
#ifdef TSDB_TEST_HOOKS
    if (strcmp(name, "bkexppastp") == 0)
        return BKEXP_MUT_PASTP;
#endif
    return -1;
}

static pthread_once_t bkexp_env_once = PTHREAD_ONCE_INIT;

static void bkexp_env_init_fn(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_BKEXPORT_MUTANT");
    if (m && *m) {
        int v = bkexport_mutant_parse(m);
        if (v < 0) {
            fprintf(stderr, "tsdb: TSDB_BKEXPORT_MUTANT=%s names no mutant: exiting with status 2\n", m);
            _exit(2);
        }
        if (bkexport_mutant == BKEXP_MUT_NONE)
            bkexport_mutant = v;
        fprintf(stderr, "tsdb: bkexport MUTANT %s (tests only)\n", m);
    }
#endif
}

void bkexport_env_init(void) { pthread_once(&bkexp_env_once, bkexp_env_init_fn); }

static inline bool bkexp_mut_is(int m)
{
#ifdef TSDB_TEST_HOOKS
    return bkexport_mutant == m;
#else
    (void)m;
    return false;
#endif
}

/* ------------------------------------------------------------------ filesystem helpers */

/* Independent open file description on dirfd so directory scans never share an offset. */

static int rm_dir_depth(int pfd, const char *name, int depth)
{
    int dfd = openat(pfd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    int rc = 0;
    for (size_t found = 1, pass = 0; rc == 0 && found; pass++) {
        if (pass == 16) {
            rc = TSDB_ERR_IO;
            break;
        }
        found = 0;
        DIR *d = dir_open_own(dfd);
        if (!d) {
            rc = TSDB_ERR_IO;
            break;
        }
        char (*v)[256] = NULL;
        size_t cap = 0;
        struct dirent *e;
        for (errno = 0; (e = readdir(d)); errno = 0) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                continue;
            if (found == cap) {
                size_t nc = cap ? cap * 2 : 64;
                void *p = realloc(v, nc * sizeof *v);
                if (!p) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                v = p;
                cap = nc;
            }
            snprintf(v[found++], sizeof v[0], "%s", e->d_name);
        }
        if (rc == 0 && errno)
            rc = TSDB_ERR_IO;
        closedir(d);
        for (size_t i = 0; rc == 0 && i < found; i++) {
            if (unlinkat(dfd, v[i], 0) == 0 || errno == ENOENT)
                continue;
            rc = (errno == EISDIR || errno == EPERM) && depth < 3 ? rm_dir_depth(dfd, v[i], depth + 1) : TSDB_ERR_IO;
        }
        free(v);
    }
    close(dfd);
    if (rc == 0 && unlinkat(pfd, name, AT_REMOVEDIR) != 0 && errno != ENOENT)
        rc = TSDB_ERR_IO;
    return rc;
}

static void rm_tree_path(const char *path)
{
    if (!path || !path[0])
        return;
    char copy[PATH_MAX];
    size_t len = strlen(path);
    while (len > 1 && path[len - 1] == '/')
        len--;
    if (len == 0 || len >= sizeof copy)
        return;
    memcpy(copy, path, len);
    copy[len] = '\0';
    char *slash = strrchr(copy, '/');
    const char *parent = ".";
    const char *base = copy;
    if (slash == copy) {
        parent = "/";
        base = slash + 1;
    } else if (slash) {
        *slash = '\0';
        parent = copy;
        base = slash + 1;
    }
    if (!base[0] || !strcmp(base, ".") || !strcmp(base, ".."))
        return;
    int pfd = open(parent, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (pfd < 0)
        return;
    (void)rm_dir_depth(pfd, base, 0);
    close(pfd);
}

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

static int write_exact_fd(int fd, const void *buf, size_t len)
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

#define BKEXP_META_MAX (64ull << 20) /* TARGET, MANIFEST, v<N>.man, meta.snap: read whole, so bounded */

/* Reads a whole regular file of at most `max` bytes. A WAL segment is bounded by its own manifest entry (`max` =
 * its size, which bks_verify checked), never by the metadata cap: with a large flush.buffer.rows it is above 64 MiB. */
static int read_whole_fd(int fd, uint64_t max, uint8_t **out, size_t *len_out)
{
    *out = NULL;
    *len_out = 0;
    struct stat st;
    if (fstat(fd, &st) != 0)
        return TSDB_ERR_IO;
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size > max)
        return TSDB_ERR_CORRUPT;
    size_t sz = (size_t)st.st_size;
    uint8_t *buf = malloc(sz + 1);
    if (!buf)
        return TSDB_ERR_NOMEM;
    int rc = sz ? pread_exact(fd, buf, sz, 0) : 0;
    if (rc) {
        free(buf);
        return rc;
    }
    buf[sz] = '\0';
    *out = buf;
    *len_out = sz;
    return 0;
}

static int hex_nibble(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return 10 + (c - 'a');
    return -1;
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

/* Reads and validates `<dirfd>/TARGET` (format, cluster UUID, xxh64 checksum). */
static int target_read_at(int dirfd, uint8_t uuid_out[16])
{
    int fd = bks_open_reg_at(dirfd, BKS_TARGET_FILE);
    if (fd < 0) {
        if (errno == ENOENT)
            return TSDB_ERR_NOTFOUND;
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        return TSDB_ERR_IO;
    }
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = read_whole_fd(fd, BKEXP_META_MAX, &buf, &len);
    close(fd);
    if (rc)
        return rc;

    const char hdr[] = "tsdb-backup-target v1\ncluster=";
    const size_t hdr_len = sizeof(hdr) - 1;        /* 30 */
    const size_t body_len = hdr_len + 32 + 1;      /* 63 */
    const size_t total_len = body_len + 4 + 16 + 1; /* 84 */
    bool ok = len == total_len && memcmp(buf, hdr, hdr_len) == 0 && buf[hdr_len + 32] == '\n' &&
              memcmp(buf + body_len, "end ", 4) == 0 && buf[total_len - 1] == '\n';
    uint64_t want_sum = 0;
    if (ok) {
        char hex_uuid[33];
        memcpy(hex_uuid, buf + hdr_len, 32);
        hex_uuid[32] = '\0';
        ok = bks_hex_decode(hex_uuid, uuid_out, 16) == 0 &&
             parse_u64_hex16((const char *)buf + body_len + 4, &want_sum) == 0 &&
             xxh64(buf, body_len, 0) == want_sum;
    }
    free(buf);
    return ok ? 0 : TSDB_ERR_CORRUPT;
}

/* Resolves `<target_dir>` + optional `want_uuid` into the validated cluster root fd and UUID.
 * Mirrors src/bkstore.c's resolve_root_ro and validates TARGET's checksum and cluster UUID. */
static int resolve_cluster_root(const char *target_dir, const uint8_t *want_uuid, int *root_fd_out,
                                uint8_t uuid_out[16])
{
    *root_fd_out = -1;
    int tfd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (tfd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;

    if (want_uuid) {
        char hex[33];
        bks_hex_encode(want_uuid, 16, hex);
        int rfd = openat(tfd, hex, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (rfd < 0) {
            int err = errno;
            uint8_t tuuid[16];
            int trc = target_read_at(tfd, tuuid);
            if (trc == 0) {
                if (memcmp(tuuid, want_uuid, 16) != 0) {
                    fprintf(stderr, "tsdb cluster backup export: %s belongs to a different cluster UUID\n", target_dir);
                    close(tfd);
                    return TSDB_ERR_INVALID;
                }
                *root_fd_out = tfd;
                memcpy(uuid_out, tuuid, 16);
                return 0;
            }
            close(tfd);
            if (trc == TSDB_ERR_CORRUPT)
                return TSDB_ERR_CORRUPT;
            return err == ENOENT ? TSDB_ERR_NOTFOUND
                                 : (err == ELOOP || err == ENOTDIR ? TSDB_ERR_CORRUPT : TSDB_ERR_IO);
        }
        close(tfd);
        uint8_t tuuid[16];
        int trc = target_read_at(rfd, tuuid);
        if (trc) {
            close(rfd);
            return trc;
        }
        if (memcmp(tuuid, want_uuid, 16) != 0) {
            fprintf(stderr, "tsdb cluster backup export: %s/%s/TARGET cluster UUID mismatch\n", target_dir, hex);
            close(rfd);
            return TSDB_ERR_CORRUPT;
        }
        *root_fd_out = rfd;
        memcpy(uuid_out, tuuid, 16);
        return 0;
    }

    uint8_t tuuid[16];
    int trc = target_read_at(tfd, tuuid);
    if (trc == 0) {
        *root_fd_out = tfd;
        memcpy(uuid_out, tuuid, 16);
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
        fprintf(stderr, "tsdb cluster backup export: %s holds %d cluster subdirectories; specify --cluster-uuid\n",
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
    trc = target_read_at(rfd, tuuid);
    if (trc) {
        close(rfd);
        return trc;
    }
    if (memcmp(tuuid, dir_uuid, 16) != 0) {
        fprintf(stderr, "tsdb cluster backup export: %s/%s/TARGET UUID does not match directory name\n", target_dir,
                found_name);
        close(rfd);
        return TSDB_ERR_CORRUPT;
    }
    *root_fd_out = rfd;
    memcpy(uuid_out, tuuid, 16);
    return 0;
}

/* Acquires a shared flock on `<root_fd>/LOCK` to serialize against concurrent `bks_delete()` mark-and-sweep.
 * Tolerates EROFS/EACCES only when `LOCK` does not exist on a read-only mount (`*lock_fd_out = -1`). */
static int lock_root_shared(int root_fd, int *lock_fd_out)
{
    *lock_fd_out = -1;
    int fd = bks_open_reg_at(root_fd, BKS_LOCK_FILE);
    if (fd < 0 && errno == ENOENT) {
        fd = openat(root_fd, BKS_LOCK_FILE, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0644);
        if (fd < 0 && (errno == EROFS || errno == EACCES))
            return 0; /* read-only mount without LOCK file */
    }
    if (fd < 0)
        return errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    while (flock(fd, LOCK_SH) != 0) {
        if (errno == EINTR)
            continue;
        close(fd);
        return TSDB_ERR_IO;
    }
    *lock_fd_out = fd;
    return 0;
}

static void unlock_root_shared(int lock_fd)
{
    if (lock_fd >= 0) {
        (void)flock(lock_fd, LOCK_UN);
        close(lock_fd);
    }
}

/* Step-by-step O_NOFOLLOW open of `files/<xx>` directory + content-keyed base name. */
static int read_meta_snap(int root_fd, uint64_t backup_id, uint64_t snap_xxh64, uint64_t expected_size, uint8_t **out,
                          size_t *len_out);

/* The volumes that the backup's metadata snapshot names and its MANIFEST does not hold (a backup taken with --volumes, or
 * during which a volume was added): "name (N), ..." in `out`, their count in `*nmissing`. Informational: any error is
 * returned and the caller prints nothing. */
int bkexport_missing_volumes(const char *dir, const uint8_t *want_uuid, uint64_t id, char *out, size_t cap,
                             uint32_t *nmissing)
{
    out[0] = '\0';
    *nmissing = 0;
    int root_fd = -1;
    uint8_t uuid[16];
    int rc = resolve_cluster_root(dir, want_uuid, &root_fd, uuid);
    if (rc != 0)
        return rc;
    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    rc = bks_read_manifest(dir, uuid, id, &man);
    if (rc == 0 && (man.flags & BKS_MF_HAS_META_SNAP)) {
        uint8_t *sbuf = NULL;
        size_t slen = 0;
        rc = read_meta_snap(root_fd, id, man.meta_snap_xxh64, man.meta_snap_size, &sbuf, &slen);
        if (rc == 0) {
            struct meta_state ms;
            meta_init(&ms);
            if (meta_snapshot_decode(&ms, sbuf, slen) == META_OK) {
                uint32_t listed = 0;
                for (uint32_t i = 0; i < ms.nvolumes; i++) {
                    int found = 0;
                    for (size_t j = 0; j < man.nvols && !found; j++)
                        found = man.vols[j].volume == (int64_t)ms.volumes[i].number;
                    if (found)
                        continue;
                    char one[96];
                    int need = snprintf(one, sizeof one, "%s%s (%" PRIu32 ")", listed ? ", " : "",
                                        ms.volumes[i].name, ms.volumes[i].number);
                    size_t l = strlen(out);
                    /* keep room for the "and N more" that says the list is cut */
                    if (need > 0 && (size_t)need < sizeof one && *nmissing == listed &&
                        l + (size_t)need + 24 < cap) {
                        memcpy(out + l, one, (size_t)need + 1);
                        listed++;
                    }
                    (*nmissing)++;
                }
                if (listed < *nmissing) {
                    size_t l = strlen(out);
                    snprintf(out + l, cap - l, " and %" PRIu32 " more", *nmissing - listed);
                }
            } else {
                rc = TSDB_ERR_CORRUPT;
            }
            meta_free(&ms);
            free(sbuf);
        }
    }
    bks_manifest_free(&man);
    close(root_fd);
    return rc;
}

static int open_key_parent(int root_fd, uint64_t xxh64_val, uint64_t size, int *dir_out, char base_out[64])
{
    *dir_out = -1;
    int files_fd = openat(root_fd, "files", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (files_fd < 0)
        return errno == ENOENT ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char bucket[8];
    snprintf(bucket, sizeof bucket, "%02x", (unsigned)(xxh64_val >> 56));
    int bfd = openat(files_fd, bucket, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(files_fd);
    if (bfd < 0)
        return errno == ENOENT ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    snprintf(base_out, 64, "%016" PRIx64 "-%" PRIu64, xxh64_val, size);
    *dir_out = bfd;
    return 0;
}

static int read_key_file(int root_fd, uint64_t xxh64_val, uint64_t size, uint64_t max, uint8_t **out,
                         size_t *len_out)
{
    int pfd = -1;
    char base[64];
    int rc = open_key_parent(root_fd, xxh64_val, size, &pfd, base);
    if (rc)
        return rc;
    int fd = bks_open_reg_at(pfd, base);
    int e = errno;
    close(pfd);
    if (fd < 0)
        return (e == ENOENT || e == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    rc = read_whole_fd(fd, max, out, len_out);
    close(fd);
    if (rc == 0 && (uint64_t)*len_out != size) {
        free(*out);
        *out = NULL;
        *len_out = 0;
        return TSDB_ERR_CORRUPT;
    }
    return rc;
}

static int read_meta_snap(int root_fd, uint64_t backup_id, uint64_t snap_xxh64, uint64_t expected_size, uint8_t **out,
                          size_t *len_out)
{
    int bfd = openat(root_fd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (bfd < 0)
        return TSDB_ERR_CORRUPT;
    char idstr[32];
    snprintf(idstr, sizeof idstr, "%" PRIu64, backup_id);
    int bk_fd = openat(bfd, idstr, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(bfd);
    if (bk_fd < 0)
        return TSDB_ERR_CORRUPT;
    char sname[BKS_META_SNAP_NAME_MAX];
    (void)bks_meta_snap_name(snap_xxh64, sname, sizeof sname);
    int fd = bks_open_reg_at(bk_fd, sname);
    int e = errno;
    close(bk_fd);
    if (fd < 0)
        return (e == ENOENT || e == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    int rc = read_whole_fd(fd, BKEXP_META_MAX, out, len_out);
    close(fd);
    if (rc == 0 && (uint64_t)*len_out != expected_size) {
        free(*out);
        *out = NULL;
        *len_out = 0;
        return TSDB_ERR_CORRUPT;
    }
    return rc;
}

/* Hard-links `src_dirfd/src_name` into `dst_dirfd/dst_name`, falling back to streaming copy on EXDEV/EPERM/etc. The
 * file must be a regular file of exactly `want` bytes (the manifest's size): whoever can write to the backup target may
 * have grown or truncated it since bks_verify, and the copy must not fill the export's disk with it. */
static int materialize_file_at(int src_dirfd, const char *src_name, int dst_dirfd, const char *dst_name, uint64_t want)
{
    struct stat st;
    if (fstatat(src_dirfd, src_name, &st, AT_SYMLINK_NOFOLLOW) != 0)
        return errno == ENOENT ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    if (!S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != want)
        return TSDB_ERR_CORRUPT;

#ifdef TSDB_TEST_HOOKS
    /* TSDB_BKEXPORT_TEST=nolink: every file takes the copy below, as on a scratch directory of another file system */
    const char *th = getenv("TSDB_BKEXPORT_TEST");
    bool nolink = th && strcmp(th, "nolink") == 0;
#else
    const bool nolink = false;
#endif
    if (!nolink && linkat(src_dirfd, src_name, dst_dirfd, dst_name, 0) == 0)
        return 0;
    int lerr = nolink ? EXDEV : errno;
    if (lerr == EEXIST)
        return TSDB_ERR_CORRUPT;
    if (lerr != EXDEV && lerr != EPERM && lerr != EACCES && lerr != EMLINK && lerr != ENOSYS && lerr != EROFS)
        return TSDB_ERR_IO;

    int in = bks_open_reg_at(src_dirfd, src_name);
    if (in < 0)
        return (errno == ENOENT || errno == ELOOP) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    if (fstat(in, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != want) {
        close(in);
        return TSDB_ERR_CORRUPT;
    }
    int out = openat(dst_dirfd, dst_name, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (out < 0) {
        close(in);
        return errno == EEXIST ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    uint8_t *buf = malloc(BKEXP_IO_CHUNK);
    if (!buf) {
        close(in);
        close(out);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    /* The target may be written to while we copy: stop at the manifest's size (+1 byte to see growth), never at EOF. */
    uint64_t total = 0;
    for (;;) {
        uint64_t room = want + 1 - total;
        ssize_t r = read(in, buf, room < BKEXP_IO_CHUNK ? (size_t)room : BKEXP_IO_CHUNK);
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        if (r == 0)
            break;
        if (total + (uint64_t)r > want) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if ((rc = write_exact_fd(out, buf, (size_t)r)) != 0)
            break;
        total += (uint64_t)r;
#ifdef TSDB_TEST_HOOKS
        bkexport_test_copied += (uint64_t)r;
#endif
    }
    if (rc == 0 && total != want)
        rc = TSDB_ERR_CORRUPT;
    free(buf);
    close(in);
    if (close(out) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    return rc;
}

static int write_new_file_at(int dirfd, const char *name, const void *data, size_t len)
{
    int fd = openat(dirfd, name, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (fd < 0)
        return errno == EEXIST ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    int rc = len ? write_exact_fd(fd, data, len) : 0;
    if (close(fd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    return rc;
}

/* ------------------------------------------------------------------ META & MANIFEST parsing */

struct parsed_meta {
    int version;
    int64_t partition_ms;
    unsigned granule_rows;
    int partition_classes;
    unsigned req_feats;
};

static int parse_and_check_meta(const char *txt, uint64_t backup_id, int64_t volume, const char *vol_name,
                                struct parsed_meta *out)
{
    memset(out, 0, sizeof *out);
    out->partition_classes = -1;
    const char *line;
    if ((line = strstr(txt, "version=")))
        out->version = atoi(line + 8);
    if ((line = strstr(txt, "partition_ms=")))
        out->partition_ms = strtoll(line + 13, NULL, 10);
    if ((line = strstr(txt, "granule_rows=")))
        out->granule_rows = (unsigned)strtoul(line + 13, NULL, 10);
    if ((line = strstr(txt, "partition_classes=")))
        out->partition_classes = atoi(line + 18);

    if (out->version != FORMAT_VERSION) {
        fprintf(stderr,
                "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 " (%s) META has disk format version "
                "%d, but this tsdb %s reads version %d only (export it with the release that wrote the backup)\n",
                backup_id, volume, vol_name && vol_name[0] ? vol_name : "root", out->version, TSDB_VERSION,
                FORMAT_VERSION);
        return TSDB_ERR_CORRUPT;
    }

    char unknown[96];
    unsigned feats = 0;
    meta_requires_parse(txt, &feats, unknown, sizeof unknown);
    out->req_feats = feats;
    if (unknown[0]) {
        fprintf(stderr,
                "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 " (%s) META requires unknown "
                "feature(s) \"%s\", which tsdb %s does not know\n",
                backup_id, volume, vol_name && vol_name[0] ? vol_name : "root", unknown, TSDB_VERSION);
        return TSDB_ERR_INVALID;
    }

    if (out->partition_ms <= 0 || out->granule_rows == 0 || out->granule_rows > MAX_GRANULE_ROWS ||
        out->partition_classes < 0 || out->partition_classes > 1) {
        fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 ": corrupt META parameters\n",
                backup_id, volume);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

struct parsed_manifest {
    int format_version;
    uint32_t series;
    uint32_t states;
    uint64_t wal_flushed;
    uint64_t wal_active;
    uint64_t fno_next;
};

static int parse_and_check_manifest(const char *txt, size_t len, uint64_t backup_id, int64_t volume,
                                    const char *vol_name, struct parsed_manifest *out)
{
    memset(out, 0, sizeof *out);
    /* Last line is "checksum <hex>" over everything before it (matches src/manifest.c:272). */
    const char *ck = len > 1 ? memrchr(txt, '\n', len - 1) : NULL;
    const char *body_end = ck ? ck + 1 : txt;
    uint64_t want = 0;
    if (!ck || sscanf(body_end, "checksum %" SCNx64, &want) != 1 ||
        want != xxh64(txt, (size_t)(body_end - txt), 0)) {
        fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 ": MANIFEST checksum mismatch\n",
                backup_id, volume);
        return TSDB_ERR_CORRUPT;
    }
    size_t body_len = (size_t)(body_end - txt);
    if (sscanf(txt, "tsdb-manifest %d\n", &out->format_version) != 1) {
        fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 ": corrupt MANIFEST header\n",
                backup_id, volume);
        return TSDB_ERR_CORRUPT;
    }
    if (out->format_version != FORMAT_VERSION) {
        fprintf(stderr,
                "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 " (%s) MANIFEST has disk format "
                "version %d, but this tsdb %s reads version %d only (export it with the release that wrote the backup)\n",
                backup_id, volume, vol_name && vol_name[0] ? vol_name : "root", out->format_version, TSDB_VERSION,
                FORMAT_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    bool have_ver = false, have_series = false, have_flushed = false, have_active = false, have_parts = false;
    const char *p = txt;
    while (p < txt + body_len) {
        const char *nl = memchr(p, '\n', (size_t)(txt + body_len - p));
        size_t ll = nl ? (size_t)(nl - p) : (size_t)(txt + body_len - p);
        char line[160];
        if (ll < sizeof line) {
            memcpy(line, p, ll);
            line[ll] = '\0';
            uint32_t u32 = 0;
            uint64_t u64 = 0;
            size_t z = 0;
            if (sscanf(line, "version %" SCNu64, &u64) == 1)
                have_ver = true;
            else if (sscanf(line, "series %" SCNu32, &u32) == 1)
                out->series = u32, have_series = true;
            else if (sscanf(line, "wal_flushed %" SCNu64, &u64) == 1)
                out->wal_flushed = u64, have_flushed = true;
            else if (sscanf(line, "wal_active %" SCNu64, &u64) == 1)
                out->wal_active = u64, have_active = true;
            else if (sscanf(line, "states %" SCNu32, &u32) == 1)
                out->states = u32;
            else if (sscanf(line, "fno_next %" SCNu64, &u64) == 1)
                out->fno_next = u64;
            else if (sscanf(line, "parts %zu", &z) == 1)
                have_parts = true;
        }
        p += ll + (nl ? 1 : 0);
    }
    if (!have_ver || !have_series || !have_flushed || !have_active || !have_parts) {
        fprintf(stderr,
                "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 ": MANIFEST missing required fields\n",
                backup_id, volume);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

/* ------------------------------------------------------------------ volume selection */

struct exp_vol {
    int64_t volume;
    char name[META_NAME_MAX + 16]; /* stream volume path (cluster volume name, fallback "v<N>" or "") */
    struct bks_vol_man vm;
    struct parsed_meta meta;
    struct parsed_manifest man;
};

static bool vol_token_matches(const char *tok, int64_t volume, const char *name)
{
    if (name[0] && strcmp(tok, name) == 0)
        return true;
    if (volume >= 0) {
        char vbuf[32], nbuf[32];
        snprintf(vbuf, sizeof vbuf, "v%" PRId64, volume);
        snprintf(nbuf, sizeof nbuf, "%" PRId64, volume);
        if (strcmp(tok, vbuf) == 0 || strcmp(tok, nbuf) == 0)
            return true;
    }
    return false;
}

static int select_volumes(const struct bks_manifest *man, const struct meta_state *ms, bool has_meta,
                          const char *vol_filter, struct exp_vol **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    if (man->nvols == 0 && (!vol_filter || !vol_filter[0]))
        return 0;

    bool *pick = calloc(man->nvols ? man->nvols : 1, sizeof *pick);
    char (*names)[META_NAME_MAX + 16] = calloc(man->nvols ? man->nvols : 1, sizeof *names);
    if (!pick || !names) {
        free(pick);
        free(names);
        return TSDB_ERR_NOMEM;
    }

    for (size_t i = 0; i < man->nvols; i++) {
        int64_t vn = man->vols[i].volume;
        const struct meta_volume *mv =
            (has_meta && vn >= 0 && vn <= (int64_t)UINT32_MAX) ? meta_volume(ms, (uint32_t)vn) : NULL;
        if (mv && mv->name[0])
            snprintf(names[i], sizeof names[i], "%s", mv->name);
        else if (vn >= 0)
            snprintf(names[i], sizeof names[i], "v%" PRId64, vn);
        else
            names[i][0] = '\0';
    }

    if (!vol_filter || !vol_filter[0]) {
        for (size_t i = 0; i < man->nvols; i++)
            pick[i] = true;
    } else {
        const char *p = vol_filter;
        while (*p) {
            const char *c = strchr(p, ',');
            size_t len = c ? (size_t)(c - p) : strlen(p);
            if (len == 0 || len >= META_NAME_MAX + 16) {
                fprintf(stderr, "tsdb cluster backup export: invalid --volumes list \"%s\"\n", vol_filter);
                free(pick);
                free(names);
                return TSDB_ERR_INVALID;
            }
            char tok[META_NAME_MAX + 16];
            memcpy(tok, p, len);
            tok[len] = '\0';
            bool matched = false;
            for (size_t i = 0; i < man->nvols; i++) {
                if (vol_token_matches(tok, man->vols[i].volume, names[i])) {
                    pick[i] = true;
                    matched = true;
                }
            }
            if (!matched) {
                fprintf(stderr, "tsdb cluster backup export: volume \"%s\" not found in backup %" PRIu64 "\n", tok,
                        man->backup_id);
                free(pick);
                free(names);
                return TSDB_ERR_NOTFOUND;
            }
            p += len + (c ? 1 : 0);
            if (c && !*p) {
                fprintf(stderr, "tsdb cluster backup export: trailing comma in --volumes \"%s\"\n", vol_filter);
                free(pick);
                free(names);
                return TSDB_ERR_INVALID;
            }
        }
    }

    size_t cnt = 0;
    for (size_t i = 0; i < man->nvols; i++)
        if (pick[i])
            cnt++;

    struct exp_vol *vols = calloc(cnt ? cnt : 1, sizeof *vols);
    if (!vols) {
        free(pick);
        free(names);
        return TSDB_ERR_NOMEM;
    }
    size_t k = 0;
    for (size_t i = 0; i < man->nvols; i++) {
        if (!pick[i])
            continue;
        vols[k].volume = man->vols[i].volume;
        snprintf(vols[k].name, sizeof vols[k].name, "%s", names[i]);
        k++;
    }
    free(pick);
    free(names);
    *out = vols;
    *nout = cnt;
    return 0;
}

/* ------------------------------------------------------------------ per-volume scratch materialization at P */

static bool is_plain_dict_name(const char *name)
{
    return strcmp(name, "SERIES") == 0 || strcmp(name, "STATES") == 0 || strcmp(name, "RETENTION") == 0 ||
           strcmp(name, "CLASSES") == 0 || strcmp(name, "LOSSY") == 0;
}

/* Copies a WAL segment from the backup store into `sfd/name`, strictly truncating before any record with
 * `fno > P`, and failing with TSDB_ERR_CORRUPT if a record straddles `P` (`wr.fno <= P < last`).
 * Under mutant `bkexppastp`, skips the P cap and copies all valid records.
 * Sets `*wrote_out = true` iff at least one byte was written. */
static int materialize_wal_upto_p(int root_fd, int sfd, const struct bks_file_entry *fe, uint64_t seq, uint64_t p,
                                  uint64_t *max_fno_out, bool *wrote_out)
{
    *wrote_out = false;
    *max_fno_out = 0;

    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = read_key_file(root_fd, fe->xxh64, fe->size, fe->size, &buf, &len);
    if (rc)
        return rc;

    bool allow_past_p = bkexp_mut_is(BKEXP_MUT_PASTP);
    size_t pos = 0, end = 0;
    uint64_t max_fno = 0;
    while (pos < len) {
        wal_rec wr;
        size_t rec = wal_record(buf + pos, len - pos, seq, pos, &wr);
        if (rec == 0) {
            if (wal_valid_after(buf, len, pos, seq, 0)) {
                free(buf);
                return TSDB_ERR_CORRUPT;
            }
            break;
        }
        uint64_t span = wr.span ? wr.span : 1;
        uint64_t last = (wr.fno > UINT64_MAX - (span - 1)) ? UINT64_MAX : wr.fno + (span - 1);
        if (!allow_past_p) {
            if (p == 0 || wr.fno > p)
                break;
            if (last > p) {
                fprintf(stderr,
                        "tsdb cluster backup export: WAL segment %s record [%" PRIu64 "..%" PRIu64
                        "] straddles commit point P=%" PRIu64 ": corrupt backup\n",
                        fe->name, wr.fno, last, p);
                free(buf);
                return TSDB_ERR_CORRUPT;
            }
        }
        if (last > max_fno)
            max_fno = last;
        pos += rec;
        end = pos;
    }

    if (end > 0) {
        rc = write_new_file_at(sfd, fe->name, buf, end);
        if (rc == 0) {
            *max_fno_out = max_fno;
            *wrote_out = true;
        }
    }
    free(buf);
    return rc;
}

static int write_scratch_meta(int sfd, const struct parsed_meta *pm)
{
    bool has_lossy = faccessat(sfd, "LOSSY", F_OK, 0) == 0;
    unsigned feats = 0;
    if (has_lossy || (pm->req_feats & META_REQ_LOSSY))
        feats |= META_REQ_LOSSY;
    if (pm->req_feats & META_REQ_LOSSYFILTER)
        feats |= META_REQ_LOSSYFILTER;
    char req_line[128];
    req_line[0] = '\0';
    meta_requires_write(feats, NULL, req_line, sizeof req_line);
    char buf[512];
    int n = snprintf(buf, sizeof buf,
                     "version=%d\npartition_ms=%" PRId64 "\ngranule_rows=%u\npartition_classes=%d\nvolume=0\n%s",
                     FORMAT_VERSION, pm->partition_ms, pm->granule_rows, pm->partition_classes, req_line);
    if (n <= 0 || (size_t)n >= sizeof buf)
        return TSDB_ERR_INVALID;
    return write_new_file_at(sfd, "META", buf, (size_t)n);
}

static int write_scratch_manifest(int sfd, const struct parsed_manifest *pm, uint64_t wal_flushed, uint64_t wal_active,
                                  uint64_t fno_next, char (*parts)[128], size_t nparts)
{
    size_t cap = 256 + nparts * 140;
    char *buf = malloc(cap);
    if (!buf)
        return TSDB_ERR_NOMEM;
    size_t len = 0;
    int r = snprintf(buf + len, cap - len,
                     "tsdb-manifest %d\nversion 1\nseries %u\nwal_flushed %" PRIu64 "\nwal_active %" PRIu64
                     "\nfsync 1\nstates %u\nfno_next %" PRIu64 "\nparts %zu\n",
                     FORMAT_VERSION, pm->series, wal_flushed, wal_active, pm->states, fno_next, nparts);
    if (r < 0 || (size_t)r >= cap - len) {
        free(buf);
        return TSDB_ERR_INVALID;
    }
    len += (size_t)r;
    for (size_t i = 0; i < nparts; i++) {
        r = snprintf(buf + len, cap - len, "%s\n", parts[i]);
        if (r < 0 || (size_t)r >= cap - len) {
            free(buf);
            return TSDB_ERR_INVALID;
        }
        len += (size_t)r;
    }
    r = snprintf(buf + len, cap - len, "checksum %016" PRIx64 "\n", xxh64(buf, len, 0));
    if (r < 0 || (size_t)r >= cap - len) {
        free(buf);
        return TSDB_ERR_INVALID;
    }
    len += (size_t)r;
    int rc = write_new_file_at(sfd, "MANIFEST", buf, len);
    free(buf);
    return rc;
}

static int materialize_volume(int root_fd, const struct exp_vol *ev, const char *scratch_dir)
{
    int sfd = open(scratch_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (sfd < 0)
        return TSDB_ERR_IO;

    const struct bks_vol_man *vm = &ev->vm;
    size_t max_parts = vm->nfiles + vm->nobjs;
    char (*mat_parts)[128] = calloc(max_parts ? max_parts : 1, sizeof *mat_parts);
    size_t nmat_parts = 0;
    if (!mat_parts) {
        close(sfd);
        return TSDB_ERR_NOMEM;
    }

    int rc = 0;
    size_t nwal_mat = 0;
    uint64_t min_wal_seq = UINT64_MAX, max_wal_seq = 0, max_wal_fno = 0;

    /* 1. Materialize plain non-EC files (young .part, dicts, WAL truncated at P). Never copy replica-only files. */
    for (size_t i = 0; rc == 0 && i < vm->nfiles; i++) {
        const struct bks_file_entry *fe = &vm->files[i];
        switch (fe->kind) {
        case BK_FILE_PART: {
            if (!part_file_name(fe->name)) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            int pfd = -1;
            char base[64];
            rc = open_key_parent(root_fd, fe->xxh64, fe->size, &pfd, base);
            if (rc == 0) {
                rc = materialize_file_at(pfd, base, sfd, fe->name, fe->size);
                close(pfd);
            }
            if (rc == 0)
                snprintf(mat_parts[nmat_parts++], sizeof mat_parts[0], "%s", fe->name);
            break;
        }
        case BK_FILE_DICT: {
            if (!is_plain_dict_name(fe->name))
                break;
            int pfd = -1;
            char base[64];
            rc = open_key_parent(root_fd, fe->xxh64, fe->size, &pfd, base);
            if (rc == 0) {
                rc = materialize_file_at(pfd, base, sfd, fe->name, fe->size);
                close(pfd);
            }
            break;
        }
        case BK_FILE_CLOCK: {
            if (strcmp(fe->name, "CLOCK") != 0) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            int pfd = -1;
            char base[64];
            rc = open_key_parent(root_fd, fe->xxh64, fe->size, &pfd, base);
            if (rc == 0) {
                rc = materialize_file_at(pfd, base, sfd, fe->name, fe->size);
                close(pfd);
            }
            break;
        }
        case BK_FILE_WAL: {
            uint64_t seq = 0, mfno = 0;
            int consumed = 0;
            if (!wal_file_name(fe->name) || sscanf(fe->name, "wal_%" SCNx64 ".log%n", &seq, &consumed) != 1 ||
                fe->name[consumed] != '\0') {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            /* Skip already-flushed WAL segments so follow_refresh never replays them into tails[] over deletes. */
            if (seq <= ev->man.wal_flushed)
                break;
            bool wrote = false;
            rc = materialize_wal_upto_p(root_fd, sfd, fe, seq, vm->p, &mfno, &wrote);
            if (rc == 0 && wrote) {
                if (seq < min_wal_seq)
                    min_wal_seq = seq;
                if (seq > max_wal_seq)
                    max_wal_seq = seq;
                if (mfno > max_wal_fno)
                    max_wal_fno = mfno;
                nwal_mat++;
            }
            break;
        }
        case BK_FILE_FNO:
        case BK_FILE_MANIFEST:
        case BK_FILE_META:
        case BK_FILE_RSTATE:
        case BK_FILE_PPOS:
            /* FNO/MANIFEST/META are generated cleanly below; RSTATE/PPOS (and any replica state) are never copied. */
            break;
        case BK_FILE_EC:
        default:
            /* Raw .ec files must never appear in vm.files (decoded objects live in vm.objs). */
            rc = TSDB_ERR_CORRUPT;
            break;
        }
    }

    /* 2. Materialize decoded EC objects (`objects/<oid_hex>.part`) as plain `.part` files (replacing `.ec` -> `.part`). */
    if (rc == 0 && vm->nobjs > 0) {
        int obj_fd = openat(root_fd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (obj_fd < 0) {
            rc = TSDB_ERR_CORRUPT;
        } else {
            for (size_t i = 0; rc == 0 && i < vm->nobjs; i++) {
                const struct bks_obj_entry *oe = &vm->objs[i];
                size_t nlen = strlen(oe->name);
                if (!ec_file_name(oe->name) || nlen < 4 || nlen + 3 >= sizeof mat_parts[0]) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                char pname[128];
                snprintf(pname, sizeof pname, "%.*s.part", (int)(nlen - 3), oe->name);
                if (!part_file_name(pname)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                char hex[33], obase[48];
                bks_hex_encode(oe->oid, 16, hex);
                snprintf(obase, sizeof obase, "%s.part", hex);
                rc = materialize_file_at(obj_fd, obase, sfd, pname, oe->size);
                if (rc == 0)
                    snprintf(mat_parts[nmat_parts++], sizeof mat_parts[0], "%s", pname);
            }
            close(obj_fd);
        }
    }

    /* 3. Write clean plain-engine FNO, META, and MANIFEST. */
    uint64_t fno_val = vm->p + 1;
    if (ev->man.fno_next > fno_val)
        fno_val = ev->man.fno_next;
    if (bkexp_mut_is(BKEXP_MUT_PASTP) && max_wal_fno >= fno_val)
        fno_val = max_wal_fno + 1;
    if (fno_val == 0)
        fno_val = 1;

    uint64_t wal_flushed = ev->man.wal_flushed;
    uint64_t wal_active = ev->man.wal_flushed;
    if (nwal_mat > 0) {
        uint64_t mf = min_wal_seq > 0 ? min_wal_seq - 1 : 0;
        wal_flushed = mf > ev->man.wal_flushed ? mf : ev->man.wal_flushed;
        wal_active = max_wal_seq;
    }

    if (rc == 0)
        rc = fno_create(sfd, fno_val, false);
    if (rc == 0)
        rc = write_scratch_meta(sfd, &ev->meta);
    if (rc == 0)
        rc = write_scratch_manifest(sfd, &ev->man, wal_flushed, wal_active, fno_val, mat_parts, nmat_parts);

    free(mat_parts);
    close(sfd);
    return rc;
}

/* ------------------------------------------------------------------ main entry point */

int bkexport_run(const struct bkexport_opts *opts, struct bkexport_stats *stats_out)
{
    bkexport_env_init();
    if (!opts || !opts->dir || !opts->dir[0]) {
        fprintf(stderr, "tsdb cluster backup export: backup directory is required\n");
        return 2;
    }

    const uint8_t *want_uuid = opts->has_cluster_uuid ? opts->cluster_uuid : NULL;
    uint64_t bid = opts->backup_id;

    int root_fd = -1;
    int lock_fd = -1;
    uint8_t resolved_uuid[16];
    memset(resolved_uuid, 0, sizeof resolved_uuid);
    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    struct meta_state ms;
    meta_init(&ms);
    bool has_meta = false;
    struct exp_vol *vols = NULL;
    size_t nvols = 0;
    int exit_code = 1;

    /* Resolve and validate the cluster root (including TARGET checksum/UUID) and acquire LOCK_SH BEFORE
     * listing, verifying, or materializing so concurrent bks_delete() cannot sweep files mid-export. */
    int rc = resolve_cluster_root(opts->dir, want_uuid, &root_fd, resolved_uuid);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup export: opening backup root in %s failed: %s\n", opts->dir,
                tsdb_strerror(rc));
        goto cleanup;
    }
    rc = lock_root_shared(root_fd, &lock_fd);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup export: locking backup root in %s failed: %s\n", opts->dir,
                tsdb_strerror(rc));
        goto cleanup;
    }

    /* Select newest complete backup ID when --id is omitted. */
    if (!opts->has_backup_id) {
        struct bks_backup_info *list = NULL;
        size_t nlist = 0;
        int lrc = bks_list(opts->dir, resolved_uuid, &list, &nlist);
        if (lrc != 0) {
            fprintf(stderr, "tsdb cluster backup export: listing backups in %s failed: %s\n", opts->dir,
                    tsdb_strerror(lrc));
            goto cleanup;
        }
        bool found = false;
        for (size_t i = nlist; i > 0; i--) {
            if (list[i - 1].complete) {
                bid = list[i - 1].backup_id;
                found = true;
                break;
            }
        }
        free(list);
        if (!found) {
            fprintf(stderr, "tsdb cluster backup export: no complete backup found in %s\n", opts->dir);
            goto cleanup;
        }
    }

    /* Step 1: verify the entire backup BEFORE creating any output or scratch files. */
    struct bks_verify_report vrep;
    memset(&vrep, 0, sizeof vrep);
    rc = bks_verify(opts->dir, resolved_uuid, bid, &vrep);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " failed verification (%s): refusing to export\n",
                bid, tsdb_strerror(rc));
        goto cleanup;
    }
#ifdef TSDB_TEST_HOOKS
    if (bkexport_test_after_verify)
        bkexport_test_after_verify(opts->dir);
#endif

    /* Step 2: read MANIFEST, verify disk format version and meta.snap version, and pre-validate every selected volume. */
    rc = bks_read_manifest(opts->dir, resolved_uuid, bid, &man);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup export: reading backup %" PRIu64 " MANIFEST failed: %s\n", bid,
                tsdb_strerror(rc));
        goto cleanup;
    }

    if (man.format_version != (uint32_t)FORMAT_VERSION) {
        fprintf(stderr,
                "tsdb cluster backup export: backup %" PRIu64 " has disk format version %u, but this tsdb %s reads "
                "version %d only (export it with the release that wrote the backup)\n",
                bid, man.format_version, TSDB_VERSION, FORMAT_VERSION);
        goto cleanup;
    }

    if (man.flags & BKS_MF_HAS_META_SNAP) {
        uint8_t *sbuf = NULL;
        size_t slen = 0;
        rc = read_meta_snap(root_fd, bid, man.meta_snap_xxh64, man.meta_snap_size, &sbuf, &slen);
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster backup export: reading backup %" PRIu64 " meta.snap failed: %s\n", bid,
                    tsdb_strerror(rc));
            goto cleanup;
        }
        uint32_t sver = meta_snapshot_version(sbuf, slen);
        if (sver == 0) {
            fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " meta.snap is corrupt\n", bid);
            free(sbuf);
            goto cleanup;
        }
        if (sver != META_SNAP_VERSION) {
            fprintf(stderr,
                    "tsdb cluster backup export: backup %" PRIu64 " meta.snap has metadata snapshot version %u, but "
                    "this tsdb %s reads version %d only (export it with the release that wrote the backup)\n",
                    bid, sver, TSDB_VERSION, META_SNAP_VERSION);
            free(sbuf);
            goto cleanup;
        }
        int mrc = meta_snapshot_decode(&ms, sbuf, slen);
        free(sbuf);
        if (mrc != META_OK) {
            fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " meta.snap decode failed: %s\n", bid,
                    meta_strerror(mrc));
            goto cleanup;
        }
        has_meta = true;
    }

    rc = select_volumes(&man, &ms, has_meta, opts->volumes, &vols, &nvols);
    if (rc != 0)
        goto cleanup;

    /* Pre-load and validate every selected volume's v<N>.man, META version, and MANIFEST version before opening output. */
    for (size_t i = 0; i < nvols; i++) {
        uint64_t vman_xxh = 0;
        for (size_t mi = 0; mi < man.nvols; mi++)
            if (man.vols[mi].volume == vols[i].volume)
                vman_xxh = man.vols[mi].man_xxh64;
        rc = bks_read_vol_man(opts->dir, man.cluster_uuid, bid, vols[i].volume, vman_xxh, &vols[i].vm);
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster backup export: reading volume %" PRId64 " manifest failed: %s\n",
                    vols[i].volume, tsdb_strerror(rc));
            goto cleanup;
        }
        const struct bks_file_entry *meta_fe = NULL, *man_fe = NULL;
        for (size_t j = 0; j < vols[i].vm.nfiles; j++) {
            if (vols[i].vm.files[j].kind == BK_FILE_META)
                meta_fe = &vols[i].vm.files[j];
            else if (vols[i].vm.files[j].kind == BK_FILE_MANIFEST)
                man_fe = &vols[i].vm.files[j];
        }
        if (!meta_fe || !man_fe) {
            fprintf(stderr, "tsdb cluster backup export: backup %" PRIu64 " volume %" PRId64 " missing META or MANIFEST\n",
                    bid, vols[i].volume);
            goto cleanup;
        }

        uint8_t *mtxt = NULL;
        size_t mlen = 0;
        rc = read_key_file(root_fd, meta_fe->xxh64, meta_fe->size, BKEXP_META_MAX, &mtxt, &mlen);
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster backup export: reading volume %" PRId64 " META failed: %s\n", vols[i].volume,
                    tsdb_strerror(rc));
            goto cleanup;
        }
        rc = parse_and_check_meta((const char *)mtxt, bid, vols[i].volume, vols[i].name, &vols[i].meta);
        free(mtxt);
        if (rc != 0)
            goto cleanup;

        uint8_t *mantxt = NULL;
        size_t manlen = 0;
        rc = read_key_file(root_fd, man_fe->xxh64, man_fe->size, BKEXP_META_MAX, &mantxt, &manlen);
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster backup export: reading volume %" PRId64 " MANIFEST failed: %s\n",
                    vols[i].volume, tsdb_strerror(rc));
            goto cleanup;
        }
        rc = parse_and_check_manifest((const char *)mantxt, manlen, bid, vols[i].volume, vols[i].name, &vols[i].man);
        free(mantxt);
        if (rc != 0)
            goto cleanup;
    }

    /* Step 3: open export stream writer and export each selected volume via private mkdtemp scratch directory. */
    int zlevel = opts->zstd_level < 0 ? 1 : opts->zstd_level;
    dump_writer *dw = NULL;
    double t0 = now_s();
    int orc = dump_writer_open(opts->out_file, opts->force, zlevel, FORMAT_VERSION, TSDB_TS_MIN, TSDB_TS_MAX, &dw);
    if (orc != 0) {
        exit_code = orc;
        goto cleanup;
    }

    const char *sroot = (opts->scratch_root && opts->scratch_root[0]) ? opts->scratch_root : getenv("TMPDIR");
    if (!sroot || !sroot[0])
        sroot = "/tmp";

    bool ok = true;
    for (size_t i = 0; ok && i < nvols; i++) {
        char sdir[PATH_MAX];
        int sn = snprintf(sdir, sizeof sdir, "%s/tsdb-bkexport.XXXXXX", sroot);
        if (sn <= 0 || (size_t)sn >= sizeof sdir || !mkdtemp(sdir)) {
            fprintf(stderr, "tsdb cluster backup export: creating scratch dir under %s: %s\n", sroot, strerror(errno));
            ok = false;
            break;
        }

        int mrc = materialize_volume(root_fd, &vols[i], sdir);
        if (mrc != 0) {
            fprintf(stderr, "tsdb cluster backup export: materializing volume %" PRId64 " (%s): %s\n", vols[i].volume,
                    vols[i].name, tsdb_strerror(mrc));
            rm_tree_path(sdir);
            ok = false;
            break;
        }

        tsdb_options to;
        tsdb_options_init(&to);
        to.read_only = 1;
        to.merge_threads = 0;
        to.create_volumes = 0;
        to.stats = -1;
        tsdb *db = NULL;
        int drc = tsdb_open(sdir, &to, &db);
        if (drc != 0) {
            fprintf(stderr, "tsdb cluster backup export: opening materialized volume %" PRId64 " (%s): %s\n",
                    vols[i].volume, vols[i].name, tsdb_strerror(drc));
            rm_tree_path(sdir);
            ok = false;
            break;
        }

        int erc = dump_writer_export_db(dw, db, vols[i].name, NULL, 0);
        int crc = tsdb_close(db);
        rm_tree_path(sdir); /* ALWAYS remove scratch directory before continuing or returning */

        if (erc != 0) {
            ok = false;
            break;
        }
        if (crc != 0) {
            fprintf(stderr, "tsdb cluster backup export: closing materialized volume %" PRId64 ": %s\n", vols[i].volume,
                    tsdb_strerror(crc));
            ok = false;
            break;
        }
    }

    uint64_t nseries = 0, nrows = 0, nbytes = 0;
    if (dump_writer_close(dw, ok, &nseries, &nrows, &nbytes) != 0)
        ok = false;

    if (ok) {
        double dt = now_s() - t0;
        fprintf(stderr,
                "exported backup %" PRIu64 ": %zu volume%s, %" PRIu64 " series, %" PRIu64 " rows, %" PRIu64
                " bytes in %.2f s\n",
                bid, nvols, nvols == 1 ? "" : "s", nseries, nrows, nbytes, dt);
        if (stats_out) {
            stats_out->backup_id = bid;
            stats_out->volumes = nvols;
            stats_out->series = nseries;
            stats_out->rows = nrows;
            stats_out->bytes = nbytes;
        }
        exit_code = 0;
    }

cleanup:
    if (vols) {
        for (size_t i = 0; i < nvols; i++)
            bks_vol_man_free(&vols[i].vm);
        free(vols);
    }
    meta_free(&ms);
    unlock_root_shared(lock_fd);
    if (root_fd >= 0)
        close(root_fd);
    bks_manifest_free(&man);
    return exit_code;
}

/* ------------------------------------------------------------------ CLI parser */

static int parse_uuid_arg(const char *s, uint8_t out[16])
{
    if (!s || !s[0])
        return -1;
    char clean[33];
    size_t n = 0;
    for (const char *p = s; *p; p++) {
        if (*p == '-')
            continue;
        if (n >= 32)
            return -1;
        clean[n++] = (char)tolower((unsigned char)*p);
    }
    if (n != 32)
        return -1;
    clean[32] = '\0';
    return bks_hex_decode(clean, out, 16) == 0 ? 0 : -1;
}

static int parse_u64_arg(const char *s, uint64_t *out)
{
    if (!s || !s[0] || !isdigit((unsigned char)s[0]))
        return -1;
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno == ERANGE || !end || *end != '\0')
        return -1;
    *out = (uint64_t)v;
    return 0;
}

static void bkexport_usage(FILE *fp)
{
    fputs("usage: tsdb cluster backup export DIR [--cluster-uuid UUID] [--id ID] [--volumes L] [-o FILE] "
          "[--force] [--zstd-level N]\n"
          "\n"
          "  Verify an offline cluster backup in DIR and write a portable TSDBDUMP export stream.\n"
          "  When --id is omitted, exports the newest complete backup. Use -o - (or omit -o) for stdout.\n"
          "  Exit codes: 0 ok, 1 failed/refused, 2 usage.\n",
          fp);
}

int bkexport_cli(int argc, char **argv)
{
    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.zstd_level = 1;

    for (int i = 0; i < argc; i++) {
        const char *a = argv[i];
        const char *v = i + 1 < argc ? argv[i + 1] : NULL;
        if (strcmp(a, "-h") == 0 || strcmp(a, "--help") == 0) {
            bkexport_usage(stdout);
            return 0;
        } else if (strcmp(a, "--cluster-uuid") == 0 && v) {
            if (parse_uuid_arg(v, opts.cluster_uuid) != 0) {
                fprintf(stderr, "tsdb cluster backup export: invalid --cluster-uuid \"%s\" (expected 32 hex chars)\n", v);
                return 2;
            }
            opts.has_cluster_uuid = true;
            i++;
        } else if (strcmp(a, "--id") == 0 && v) {
            if (parse_u64_arg(v, &opts.backup_id) != 0) {
                fprintf(stderr, "tsdb cluster backup export: invalid --id \"%s\"\n", v);
                return 2;
            }
            opts.has_backup_id = true;
            i++;
        } else if (strcmp(a, "--volumes") == 0 && v) {
            opts.volumes = v;
            i++;
        } else if ((strcmp(a, "-o") == 0 || strcmp(a, "--output") == 0) && v) {
            if (!v[0]) {
                fprintf(stderr, "tsdb cluster backup export: -o/--output path must not be empty\n");
                return 2;
            }
            opts.out_file = v;
            i++;
        } else if (strcmp(a, "--force") == 0) {
            opts.force = true;
        } else if (strcmp(a, "--zstd-level") == 0 && v) {
            char *end = NULL;
            long l = strtol(v, &end, 10);
            if (!end || *end || end == v || l < 0 || l > ZSTD_maxCLevel()) {
                fprintf(stderr, "tsdb cluster backup export: invalid --zstd-level \"%s\"\n", v);
                return 2;
            }
            opts.zstd_level = (int)l;
            i++;
        } else if (a[0] == '-') {
            fprintf(stderr, "tsdb cluster backup export: unknown or incomplete option \"%s\"\n", a);
            bkexport_usage(stderr);
            return 2;
        } else if (!opts.dir) {
            opts.dir = a;
        } else {
            fprintf(stderr, "tsdb cluster backup export: unexpected argument \"%s\"\n", a);
            bkexport_usage(stderr);
            return 2;
        }
    }

    if (!opts.dir) {
        bkexport_usage(stderr);
        return 2;
    }

    return bkexport_run(&opts, NULL);
}
