/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Disaster-recovery cluster restore-data (server/restore.h; v0.11.0 P3, docs/design-cluster-data.md E42, §14.3).
 */
#define _GNU_SOURCE
#include "restore.h"
#include "cluster_int.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include "../client/tsdb_crypto.h"
#include "../src/bkcut.h"
#include "../src/bkstore.h"
#include "../src/compat.h"
#include "../src/ecpart.h"
#include "../src/feed.h"
#include "../src/internal.h"
#include "../src/ppos.h"
#include "../src/replfile.h"
#include "../src/snapshot.h"

#define RS_MAGIC UINT64_C(0x5453544154535232) /* "2RSTATST": format 2 RSTATE (src/replica.c) */
#define PART_MAGIC "TSDBPART"
#define PART_END_MAGIC "TSDBEND1"
#define RESTORE_PERSIST_FILE "RESTORE"
#define RESTORE_DISPATCH_RETRY_NS (2000ull * 1000000ull)
#define RESTORE_PROPOSE_RETRY_NS (2000ull * 1000000ull)
#define RESTORE_IOBUF (256u << 10)
/* An install that answers UNAVAILABLE (its node's metadata copy lags, a stripe member is away) is dispatched again, this
 * many attempts in all per volume and restore job; then the restore fails and restore-data may be given again. */
#define RESTORE_INSTALL_TRIES 5u

/* ---- mutants & test hooks (TSDB_TEST_HOOKS only) ---- */

static pthread_once_t g_env_once = PTHREAD_ONCE_INIT;
static int g_mutant;
#ifdef TSDB_TEST_HOOKS
static char g_stall_file[PATH_MAX];
static char g_renc_stall_file[PATH_MAX];
static char g_unavail_file[PATH_MAX];
#endif

static void restore_env_init_fn(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *m = getenv("TSDB_RESTORE_MUTANT");
    if (m && *m) {
        if (strcmp(m, "restorekeepuuid") == 0)
            g_mutant = RESTORE_MUT_KEEPUUID;
        else if (strcmp(m, "restorenogcsuspend") == 0)
            g_mutant = RESTORE_MUT_NOGCSUSPEND;
        else if (strcmp(m, "restorefnolow") == 0)
            g_mutant = RESTORE_MUT_FNOLOW;
        else if (strcmp(m, "rencnosum") == 0)
            g_mutant = RESTORE_MUT_RENCNOSUM;
        else if (strcmp(m, "restoreresumenewest") == 0)
            g_mutant = RESTORE_MUT_RESUMENEWEST;
        else if (strcmp(m, "restorenoclock") == 0)
            g_mutant = RESTORE_MUT_NOCLOCK;
    }
    const char *t = getenv("TSDB_RESTORE_TEST");
    if (t && *t) {
        char buf[PATH_MAX * 2 + 128];
        snprintf(buf, sizeof buf, "%s", t);
        char *sp = NULL;
        for (char *tok = strtok_r(buf, ", \t\r\n", &sp); tok; tok = strtok_r(NULL, ", \t\r\n", &sp)) {
            if (strncmp(tok, "stall_file=", 11) == 0 && tok[11])
                snprintf(g_stall_file, sizeof g_stall_file, "%s", tok + 11);
            else if (strncmp(tok, "renc_stall_file=", 16) == 0 && tok[16])
                snprintf(g_renc_stall_file, sizeof g_renc_stall_file, "%s", tok + 16);
            else if (strncmp(tok, "unavail_file=", 13) == 0 && tok[13])
                snprintf(g_unavail_file, sizeof g_unavail_file, "%s", tok + 13);
        }
    }
#endif
}

int restore_mutant_get(void)
{
    pthread_once(&g_env_once, restore_env_init_fn);
    return g_mutant;
}

#ifdef TSDB_TEST_HOOKS
const char *restore_renc_stall_file(void)
{
    pthread_once(&g_env_once, restore_env_init_fn);
    return g_renc_stall_file[0] ? g_renc_stall_file : NULL;
}
#endif

/* ---- extensible EC object restore hook (p3-renc) ---- */

static pthread_mutex_t g_ec_hook_mu = PTHREAD_MUTEX_INITIALIZER;
static restore_ec_hook_fn g_ec_hook;

void restore_set_ec_hook(restore_ec_hook_fn fn)
{
    pthread_mutex_lock(&g_ec_hook_mu);
    g_ec_hook = fn;
    pthread_mutex_unlock(&g_ec_hook_mu);
}

static restore_ec_hook_fn restore_get_ec_hook(void)
{
    pthread_mutex_lock(&g_ec_hook_mu);
    restore_ec_hook_fn fn = g_ec_hook;
    pthread_mutex_unlock(&g_ec_hook_mu);
    return fn;
}

/* ---- wire codecs ---- */

static void w16(uint8_t *p, uint16_t v) { memcpy(p, &v, 2); }
static void w32(uint8_t *p, uint32_t v) { memcpy(p, &v, 4); }
static void w64(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }
static uint16_t r16(const uint8_t *p)
{
    uint16_t v;
    memcpy(&v, p, 2);
    return v;
}
static uint32_t r32(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}
static uint64_t r64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

size_t cluster_restore_encode(const struct cluster_restore_req *req, uint8_t *out, size_t cap)
{
    if (!req || !out)
        return 0;
    size_t dlen = strlen(req->dir);
    if (dlen == 0 || dlen >= META_BACKUP_DIR_MAX)
        return 0;
    size_t need = 2 + dlen + 1 + 16 + 8 + 1 + 4 + 1 + 1 + 4;
    if (cap < need)
        return 0;
    size_t o = 0;
    w16(out + o, (uint16_t)dlen), o += 2;
    memcpy(out + o, req->dir, dlen), o += dlen;
    out[o++] = req->has_uuid ? 1u : 0u;
    if (req->has_uuid)
        memcpy(out + o, req->cluster_uuid, 16);
    else
        memset(out + o, 0, 16);
    o += 16;
    w64(out + o, req->backup_id), o += 8;
    out[o++] = req->red_override;
    w32(out + o, req->replicas), o += 4;
    out[o++] = req->ec_k;
    out[o++] = req->ec_m;
    w32(out + o, req->flags), o += 4;
    return o;
}

int cluster_restore_decode(const uint8_t *p, size_t n, struct cluster_restore_req *out)
{
    if (!p || !out || n < 2 + 1 + 16 + 8 + 1 + 4 + 1 + 1 + 4)
        return -1;
    memset(out, 0, sizeof *out);
    size_t o = 0;
    uint16_t dlen = r16(p + o);
    o += 2;
    if (dlen == 0 || dlen >= META_BACKUP_DIR_MAX || o + dlen + 1 + 16 + 8 + 1 + 4 + 1 + 1 + 4 != n)
        return -1;
    for (uint16_t i = 0; i < dlen; i++) {
        if (p[o + i] < 0x20 || p[o + i] == 0x7f)
            return -1;
    }
    memcpy(out->dir, p + o, dlen);
    out->dir[dlen] = '\0';
    o += dlen;
    out->has_uuid = p[o++];
    if (out->has_uuid > 1)
        return -1;
    memcpy(out->cluster_uuid, p + o, 16), o += 16;
    out->backup_id = r64(p + o), o += 8;
    out->red_override = p[o++];
    out->replicas = r32(p + o), o += 4;
    out->ec_k = p[o++];
    out->ec_m = p[o++];
    out->flags = r32(p + o), o += 4;
    return o == n ? 0 : -1;
}

int cluster_restore_status_decode(const uint8_t *p, size_t n, struct cluster_restore_status *out)
{
    if (!out)
        return -1;
    memset(out, 0, sizeof *out);
    if (!p || n < 1 + 16 + 8 + 4 + 2 + 4)
        return -1;
    size_t o = 0;
    out->state = p[o++];
    memcpy(out->from_uuid, p + o, 16), o += 16;
    out->backup_id = r64(p + o), o += 8;
    out->err_code = (int32_t)r32(p + o), o += 4;
    uint16_t elen = r16(p + o);
    o += 2;
    if (elen >= sizeof out->err || o + elen + 4 > n)
        return -1;
    memcpy(out->err, p + o, elen);
    out->err[elen] = '\0';
    o += elen;
    uint32_t nv = r32(p + o);
    o += 4;
    if (nv > 65536)
        return -1;
    if (nv > 0) {
        out->vols = calloc(nv, sizeof *out->vols);
        if (!out->vols)
            return -1;
    }
    for (uint32_t i = 0; i < nv; i++) {
        if (o + 4 + 2 > n) {
            cluster_restore_status_free(out);
            return -1;
        }
        struct cluster_restore_vol_status *v = &out->vols[i];
        v->number = r32(p + o), o += 4;
        uint16_t nl = r16(p + o);
        o += 2;
        if (nl >= sizeof v->name || o + nl + 4 + 1 + 8 + 4 > n) {
            cluster_restore_status_free(out);
            return -1;
        }
        memcpy(v->name, p + o, nl);
        v->name[nl] = '\0';
        o += nl;
        v->leader = r32(p + o), o += 4;
        v->vstate = p[o++];
        v->p = r64(p + o), o += 8;
        v->err = (int32_t)r32(p + o), o += 4;
    }
    if (o != n) {
        cluster_restore_status_free(out);
        return -1;
    }
    out->nvols = nv;
    return 0;
}

void cluster_restore_status_free(struct cluster_restore_status *st)
{
    if (!st)
        return;
    free(st->vols);
    st->vols = NULL;
    st->nvols = 0;
}

const char *restore_state_name(uint8_t st)
{
    switch (st) {
    case RESTORE_ST_IDLE: return "idle";
    case RESTORE_ST_VERIFYING: return "verifying";
    case RESTORE_ST_COMMITTING: return "committing";
    case RESTORE_ST_INSTALLING: return "installing";
    case RESTORE_ST_FINISHING: return "finishing";
    case RESTORE_ST_DONE: return "done";
    case RESTORE_ST_FAILED: return "failed";
    default: return "unknown";
    }
}

const char *restore_vol_state_name(uint8_t vst)
{
    switch (vst) {
    case RESTORE_VOL_PENDING: return "pending";
    case RESTORE_VOL_INSTALLING: return "installing";
    case RESTORE_VOL_OPENING: return "opening";
    case RESTORE_VOL_READY: return "ready";
    case RESTORE_VOL_FAILED: return "failed";
    default: return "unknown";
    }
}

/* ========================================================================
 * Part 1: Volume image builder & install on rep[0] (restore_install_vol)
 * ======================================================================== */

static int write_all_fd(int fd, const void *buf, size_t len)
{
    const uint8_t *p = buf;
    while (len > 0) {
        ssize_t w = write(fd, p, len);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        p += (size_t)w;
        len -= (size_t)w;
    }
    return 0;
}

static int pread_all_fd(int fd, void *buf, size_t len, uint64_t off)
{
    uint8_t *p = buf;
    size_t got = 0;
    while (got < len) {
        ssize_t r = pread(fd, p + got, len - got, (off_t)(off + got));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        if (r == 0)
            return TSDB_ERR_CORRUPT;
        got += (size_t)r;
    }
    return 0;
}

static int pwrite_all_fd(int fd, const void *buf, size_t len, uint64_t off)
{
    const uint8_t *p = buf;
    size_t put = 0;
    while (put < len) {
        ssize_t w = pwrite(fd, p + put, len - put, (off_t)(off + put));
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        put += (size_t)w;
    }
    return 0;
}

static int sync_dir_path(const char *path)
{
    int fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = tsdb_fsync(fd) == 0 ? 0 : TSDB_ERR_IO;
    close(fd);
    return rc;
}

static int rm_tree_at(int pfd, const char *name)
{
    int dfd = openat(pfd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (dfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    DIR *d = fdopendir(dfd);
    if (!d) {
        close(dfd);
        return TSDB_ERR_IO;
    }
    int rc = 0;
    struct dirent *e;
    while (rc == 0 && (e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        struct stat st;
        if (fstatat(dirfd(d), e->d_name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno != ENOENT)
                rc = TSDB_ERR_IO;
            continue;
        }
        if (S_ISDIR(st.st_mode))
            rc = rm_tree_at(dirfd(d), e->d_name);
        else if (unlinkat(dirfd(d), e->d_name, 0) != 0 && errno != ENOENT)
            rc = TSDB_ERR_IO;
    }
    closedir(d);
    if (rc == 0 && unlinkat(pfd, name, AT_REMOVEDIR) != 0 && errno != ENOENT)
        rc = TSDB_ERR_IO;
    return rc;
}

/* Independent open file description on dirfd so concurrent scans never share a directory offset. */

static bool has_reg_file_nofollow(int dfd, const char *name)
{
    int fd = bks_open_reg_at(dfd, name);
    if (fd < 0)
        return false;
    struct stat st;
    bool ok = (fstat(fd, &st) == 0 && S_ISREG(st.st_mode));
    close(fd);
    return ok;
}

static bool is_hex32(const char *s)
{
    if (strlen(s) != 32)
        return false;
    for (int i = 0; i < 32; i++) {
        char c = s[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
            return false;
    }
    return true;
}

/* Resolves and opens `<target_dir>/<uuid_hex>` or `<target_dir>` step-by-step with O_NOFOLLOW.
 * If `opt_uuid == NULL` and `<target_dir>` has no direct TARGET, resolves the unique `<uuid_hex>/TARGET` subdir.
 * Caller owns `*root_fd_out` on success. */
static int open_backup_root_nofollow(const char *target_dir, const uint8_t *opt_uuid, char out[PATH_MAX],
                                     int *root_fd_out)
{
    *root_fd_out = -1;
    int base_fd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (base_fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : (errno == ENOTDIR ? TSDB_ERR_INVALID : TSDB_ERR_IO);

    if (opt_uuid) {
        char hex[33];
        bks_hex_encode(opt_uuid, 16, hex);
        int sub_fd = openat(base_fd, hex, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (sub_fd >= 0) {
            if (has_reg_file_nofollow(sub_fd, BKS_TARGET_FILE)) {
                close(base_fd);
                if ((size_t)snprintf(out, PATH_MAX, "%s/%s", target_dir, hex) >= PATH_MAX) {
                    close(sub_fd);
                    return TSDB_ERR_INVALID;
                }
                *root_fd_out = sub_fd;
                return 0;
            }
            close(sub_fd);
        } else if (errno == ELOOP) {
            close(base_fd);
            return TSDB_ERR_CORRUPT;
        }
        if (has_reg_file_nofollow(base_fd, BKS_TARGET_FILE)) {
            if ((size_t)snprintf(out, PATH_MAX, "%s", target_dir) >= PATH_MAX) {
                close(base_fd);
                return TSDB_ERR_INVALID;
            }
            *root_fd_out = base_fd;
            return 0;
        }
        close(base_fd);
        return TSDB_ERR_NOTFOUND;
    }

    if (has_reg_file_nofollow(base_fd, BKS_TARGET_FILE)) {
        if ((size_t)snprintf(out, PATH_MAX, "%s", target_dir) >= PATH_MAX) {
            close(base_fd);
            return TSDB_ERR_INVALID;
        }
        *root_fd_out = base_fd;
        return 0;
    }

    DIR *d = dir_open_own(base_fd);
    if (!d) {
        close(base_fd);
        return TSDB_ERR_IO;
    }
    int found_fd = -1;
    char found_hex[33] = "";
    int matches = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        if (!is_hex32(e->d_name))
            continue;
        int sub_fd = openat(base_fd, e->d_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (sub_fd < 0)
            continue;
        if (has_reg_file_nofollow(sub_fd, BKS_TARGET_FILE)) {
            matches++;
            if (matches == 1) {
                found_fd = sub_fd;
                memcpy(found_hex, e->d_name, 33);
            } else {
                close(sub_fd);
            }
        } else {
            close(sub_fd);
        }
    }
    closedir(d);
    close(base_fd);
    if (matches == 1 && found_fd >= 0) {
        if ((size_t)snprintf(out, PATH_MAX, "%s/%s", target_dir, found_hex) >= PATH_MAX) {
            close(found_fd);
            return TSDB_ERR_INVALID;
        }
        *root_fd_out = found_fd;
        return 0;
    }
    if (found_fd >= 0)
        close(found_fd);
    return matches > 1 ? TSDB_ERR_INVALID : TSDB_ERR_NOTFOUND;
}

/* Acquires shared flock (LOCK_SH) on `<root_fd>/LOCK` using O_NOFOLLOW.
 * Tolerates read-only mounts where `LOCK` does not yet exist (ENOENT + EROFS/EACCES -> *lock_fd_out = -1, rc = 0). */
static int acquire_bks_lock_sh(int root_fd, int *lock_fd_out)
{
    *lock_fd_out = -1;
    int fd = bks_open_reg_at(root_fd, BKS_LOCK_FILE);
    if (fd < 0) {
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        if (errno != ENOENT)
            return TSDB_ERR_IO;
        fd = openat(root_fd, BKS_LOCK_FILE, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0644);
        if (fd < 0) {
            if (errno == EROFS || errno == EACCES)
                return 0; /* read-only backup target without LOCK */
            return errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
        }
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    while (flock(fd, LOCK_SH) != 0) {
        if (errno == EINTR)
            continue;
        close(fd);
        return TSDB_ERR_IO;
    }
    *lock_fd_out = fd;
    return 0;
}

/* Step-by-step O_NOFOLLOW open of `<broot_fd>/files/<xx>/<hex>-<sz>`, verifying S_ISREG. */
static int open_key_file_nofollow(int broot_fd, uint64_t xxh, uint64_t sz, int *fd_out)
{
    *fd_out = -1;
    int ffd = openat(broot_fd, "files", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (ffd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char xx[4];
    snprintf(xx, sizeof xx, "%02x", (unsigned)(xxh >> 56));
    int xxfd = openat(ffd, xx, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int e = errno;
    close(ffd);
    if (xxfd < 0)
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char key_name[64];
    snprintf(key_name, sizeof key_name, "%016" PRIx64 "-%" PRIu64, xxh, sz);
    int fd = bks_open_reg_at(xxfd, key_name);
    e = errno;
    close(xxfd);
    if (fd < 0)
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    *fd_out = fd;
    return 0;
}

/* Step-by-step O_NOFOLLOW open of `<broot_fd>/backups/<bid>/meta.<hash>.snap`, verifying S_ISREG. */
static int open_meta_snap_nofollow(int broot_fd, uint64_t bid, uint64_t snap_xxh64, int *fd_out)
{
    *fd_out = -1;
    int bfd = openat(broot_fd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (bfd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char id_str[32];
    snprintf(id_str, sizeof id_str, "%" PRIu64, bid);
    int bkfd = openat(bfd, id_str, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int e = errno;
    close(bfd);
    if (bkfd < 0)
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char sname[BKS_META_SNAP_NAME_MAX];
    (void)bks_meta_snap_name(snap_xxh64, sname, sizeof sname);
    int fd = bks_open_reg_at(bkfd, sname);
    e = errno;
    close(bkfd);
    if (fd < 0)
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    *fd_out = fd;
    return 0;
}

/* Parses max_block from a plain part filename `p<part>_<min>_<max>_<lvl>.part` (0 if not matched). */
static uint64_t parse_part_max_block(const char *name)
{
    int64_t part = 0;
    unsigned long long bmin = 0, bmax = 0;
    unsigned lvl = 0;
    int end = 0;
    if (sscanf(name, "p%" SCNd64 "_%llu_%llu_%u.part%n", &part, &bmin, &bmax, &lvl, &end) == 4 &&
        name[end] == '\0')
        return (uint64_t)bmax;
    return 0;
}

/* Copies content-keyed file `(want_xxh, want_size)` from `broot_fd` into `dst_dfd/dst_name`, verifies size and xxh64,
 * and runs `bks_verify_part_fd` when `is_part` is true. */
static int copy_verified_fd_ex(int sfd, int rc, int dst_dfd, const char *dst_name, uint64_t want_size,
                               uint64_t want_xxh, bool is_part, bool skip_fstat, char *err, size_t err_cap)
{
    if (rc != 0) {
        snprintf(err, err_cap, "cannot open backup content file for %s (%s)", dst_name, tsdb_strerror(rc));
        return rc;
    }
    /* The backup target is not trusted to stay what bks_verify saw (someone may write to it meanwhile): a source that
     * is not a regular file of exactly want_size is refused before a byte is written to the local disk, and the loop
     * below never reads past want_size + 1 whatever fstat said (skip_fstat is for the test of that bound alone). */
    struct stat sst;
    memset(&sst, 0, sizeof sst);
    if (!skip_fstat && (fstat(sfd, &sst) != 0 || !S_ISREG(sst.st_mode) || sst.st_size < 0 ||
                        (uint64_t)sst.st_size != want_size)) {
        snprintf(err, err_cap, "backup file %s checksum/size mismatch (got %" PRIu64 ", expected %" PRIu64 ")", dst_name,
                 (uint64_t)sst.st_size, want_size);
        close(sfd);
        return TSDB_ERR_CORRUPT;
    }
    int dfd = openat(dst_dfd, dst_name, O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (dfd < 0) {
        int e = errno;
        close(sfd);
        snprintf(err, err_cap, "cannot create %s: %s", dst_name, strerror(e));
        return TSDB_ERR_IO;
    }
    uint8_t *buf = malloc(RESTORE_IOBUF);
    if (!buf) {
        close(sfd);
        close(dfd);
        return TSDB_ERR_NOMEM;
    }
    uint64_t total = 0;
    for (;;) {
        uint64_t room = want_size + 1 - total; /* the one byte past want_size only detects growth */
        ssize_t n = read(sfd, buf, room < RESTORE_IOBUF ? (size_t)room : RESTORE_IOBUF);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            rc = TSDB_ERR_IO;
            snprintf(err, err_cap, "read backup content for %s: %s", dst_name, strerror(errno));
            break;
        }
        if (n == 0)
            break;
        if (total + (uint64_t)n > want_size) { /* grew past what was verified: nothing of it is written */
            total += (uint64_t)n;
            break;
        }
        if (write_all_fd(dfd, buf, (size_t)n) != 0) {
            rc = TSDB_ERR_IO;
            snprintf(err, err_cap, "write %s: %s", dst_name, strerror(errno));
            break;
        }
        total += (uint64_t)n;
    }
    free(buf);
    close(sfd);
    if (rc == 0 && total != want_size) {
        snprintf(err, err_cap, "backup file %s checksum/size mismatch (read %" PRIu64 ", expected %" PRIu64 ")",
                 dst_name, total, want_size);
        rc = TSDB_ERR_CORRUPT;
    }
    if (rc == 0) {
        uint64_t got_sz = 0, got_xxh = 0;
        rc = snap_xxh64_fd(dfd, &got_sz, &got_xxh);
        if (rc == 0 && (got_sz != want_size || total != want_size || got_xxh != want_xxh)) {
            snprintf(err, err_cap, "backup file %s checksum/size mismatch (got %" PRIu64 "/%016" PRIx64
                                   ", expected %" PRIu64 "/%016" PRIx64 ")",
                     dst_name, got_sz, got_xxh, want_size, want_xxh);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (rc == 0 && is_part) {
        rc = bks_verify_part_fd(dfd, want_size);
        if (rc != 0)
            snprintf(err, err_cap, "restored part %s failed checksum verification", dst_name);
    }
    if (rc == 0 && tsdb_fdatasync(dfd) != 0) {
        rc = TSDB_ERR_IO;
        snprintf(err, err_cap, "fdatasync %s: %s", dst_name, strerror(errno));
    }
    close(dfd);
    return rc;
}

static int copy_verified_fd(int sfd, int rc, int dst_dfd, const char *dst_name, uint64_t want_size, uint64_t want_xxh,
                            bool is_part, char *err, size_t err_cap)
{
    return copy_verified_fd_ex(sfd, rc, dst_dfd, dst_name, want_size, want_xxh, is_part, false, err, err_cap);
}

#ifdef TSDB_TEST_HOOKS
/* Test entry (test_cluster restore): skip_fstat reaches the read bound alone, with a source fstat would refuse. */
int restore_test_copy_verified_fd(int sfd, int dst_dfd, const char *dst_name, uint64_t want_size, uint64_t want_xxh,
                                  bool skip_fstat, char *err, size_t err_cap)
{
    return copy_verified_fd_ex(sfd, 0, dst_dfd, dst_name, want_size, want_xxh, false, skip_fstat, err, err_cap);
}
#endif

static int copy_verified_file(int broot_fd, int dst_dfd, const char *dst_name, uint64_t want_size, uint64_t want_xxh,
                              bool is_part, char *err, size_t err_cap)
{
    int sfd = -1;
    int rc = open_key_file_nofollow(broot_fd, want_xxh, want_size, &sfd);
    return copy_verified_fd(sfd, rc, dst_dfd, dst_name, want_size, want_xxh, is_part, err, err_cap);
}

/* Copies the decoded settled object `objects/<oid>.part` as a plain part file (size, xxh64 and part checksums checked). */
static int copy_verified_obj(int broot_fd, int dst_dfd, const char *dst_name, const uint8_t oid[16], uint64_t want_size,
                             uint64_t want_xxh, char *err, size_t err_cap)
{
    /* step by step O_NOFOLLOW like open_key_file_nofollow: the backup target is not trusted to be what it names */
    char rel[64];
    bks_obj_relpath(oid, rel, sizeof rel); /* "objects/<hex>.part" */
    const char *slash = strchr(rel, '/');
    int sfd = -1, rc = TSDB_ERR_CORRUPT;
    if (slash) {
        char dname[32];
        snprintf(dname, sizeof dname, "%.*s", (int)(slash - rel), rel);
        int ofd = openat(broot_fd, dname, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        int e = errno;
        if (ofd < 0) {
            rc = (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
        } else {
            sfd = bks_open_reg_at(ofd, slash + 1);
            e = errno;
            close(ofd);
            if (sfd < 0)
                rc = (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
            else
                rc = 0;
        }
    }
    return copy_verified_fd(sfd, rc, dst_dfd, dst_name, want_size, want_xxh, true, err, err_cap);
}

/* Parses and checksum-verifies staged backup `MANIFEST` in a fixed 64 KiB streaming buffer
 * to extract `wal_flushed`, so already-flushed WAL segments are unlinked before `eng_open()` replay. */
static int parse_staged_manifest_wal_flushed(int dfd, uint64_t *wal_flushed_out, bool *have_manifest_out, char *err,
                                             size_t err_cap)
{
    *wal_flushed_out = 0;
    *have_manifest_out = false;
    int fd = openat(dfd, "MANIFEST", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        if (errno == ENOENT)
            return 0;
        snprintf(err, err_cap, "cannot open staged MANIFEST: %s", strerror(errno));
        return errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0 || st.st_size > (off_t)(64u << 20)) {
        close(fd);
        snprintf(err, err_cap, "staged MANIFEST has invalid file type or size");
        return TSDB_ERR_CORRUPT;
    }
    size_t size = (size_t)st.st_size;
    char tail[129];
    size_t tail_len = size < sizeof tail - 1 ? size : sizeof tail - 1;
    int rc = pread_all_fd(fd, tail, tail_len, (uint64_t)(size - tail_len));
    if (rc != 0) {
        close(fd);
        snprintf(err, err_cap, "failed to read staged MANIFEST trailer");
        return rc;
    }
    tail[tail_len] = '\0';
    char *ck = tail_len > 1 ? memrchr(tail, '\n', tail_len - 1) : NULL;
    uint64_t want = 0;
    if (!ck || sscanf(ck + 1, "checksum %" SCNx64, &want) != 1) {
        close(fd);
        snprintf(err, err_cap, "staged MANIFEST checksum verification failed");
        return TSDB_ERR_CORRUPT;
    }
    size_t body_len = (size - tail_len) + (size_t)(ck + 1 - tail);

    const size_t chunk_sz = 65536;
    uint8_t *buf = malloc(chunk_sz);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    bks_xs xs;
    bks_xs_init(&xs);
    int format = 0;
    bool got_fmt = false, got_wf = false, saw_nul = false;
    uint64_t wf = 0;
    char line[256];
    size_t llen = 0;
    bool toolong = false;
    size_t off = 0;
    while (off < body_len) {
        size_t take = body_len - off > chunk_sz ? chunk_sz : body_len - off;
        rc = pread_all_fd(fd, buf, take, (uint64_t)off);
        if (rc != 0) {
            free(buf);
            close(fd);
            snprintf(err, err_cap, "failed to read staged MANIFEST");
            return rc;
        }
        bks_xs_update(&xs, buf, take);
        if (!saw_nul && (!got_fmt || !got_wf)) {
            for (size_t i = 0; i < take; i++) {
                uint8_t ch = buf[i];
                if (ch == '\n' || ch == '\0') {
                    if (!toolong && llen > 0) {
                        line[llen] = '\0';
                        if (!got_fmt && sscanf(line, "tsdb-manifest %d", &format) == 1)
                            got_fmt = true;
                        else if (!got_wf && sscanf(line, "wal_flushed %" SCNu64, &wf) == 1)
                            got_wf = true;
                    }
                    llen = 0;
                    toolong = false;
                    if (ch == '\0') {
                        saw_nul = true;
                        break;
                    }
                } else if (!toolong) {
                    if (llen + 1 < sizeof line)
                        line[llen++] = (char)ch;
                    else
                        toolong = true;
                }
            }
        }
        off += take;
    }
    free(buf);
    close(fd);
    if (bks_xs_digest(&xs) != want) {
        snprintf(err, err_cap, "staged MANIFEST checksum verification failed");
        return TSDB_ERR_CORRUPT;
    }
    if (!got_fmt || !got_wf || format != FORMAT_VERSION) {
        snprintf(err, err_cap, "staged MANIFEST missing valid header or wal_flushed");
        return TSDB_ERR_CORRUPT;
    }
    *wal_flushed_out = wf;
    *have_manifest_out = true;
    return 0;
}

/* Strictly validates a copied WAL segment:
 *  - exact wal_<16hex>.log name and regular file
 *  - pos == len (no truncated/corrupt tail bytes)
 *  - every record satisfies wr.fno + (wr.span ? wr.span - 1 : 0) <= p_bound (no straddling or past-P records)
 * Also updates `*max_fno` and sets `*has_ec_mk` if any EC-gated marker is present. */
static int validate_wal_segment(int dfd, const char *name, uint64_t p_bound, uint64_t *seq_out, uint64_t *max_fno,
                                bool *has_ec_mk, char *err, size_t err_cap)
{
    uint64_t seq = 0;
    int end = 0;
    if (strlen(name) != 24 || sscanf(name, "wal_%" SCNx64 ".log%n", &seq, &end) != 1 || name[end] != '\0') {
        snprintf(err, err_cap, "invalid WAL segment filename '%s'", name);
        return TSDB_ERR_CORRUPT;
    }
    if (seq_out)
        *seq_out = seq;
    int fd = openat(dfd, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        snprintf(err, err_cap, "cannot open staged WAL %s: %s", name, strerror(errno));
        return errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
        close(fd);
        snprintf(err, err_cap, "staged WAL %s is not a regular file", name);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t len = (uint64_t)st.st_size;
    if (len == 0) {
        close(fd);
        return 0;
    }
    size_t cap = 1u << 20;
    const size_t max_rec_cap = 64u << 20;
    uint8_t *buf = malloc(cap);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    uint64_t base = 0;
    size_t have = 0;
    bool eof = false;
    while (rc == 0) {
        if (!eof && have < cap) {
            ssize_t got = pread(fd, buf + have, cap - have, (off_t)(base + have));
            if (got < 0 && errno == EINTR)
                continue;
            if (got < 0) {
                snprintf(err, err_cap, "cannot read staged WAL %s: %s", name, strerror(errno));
                rc = TSDB_ERR_IO;
                break;
            }
            eof = (got == 0);
            have += (size_t)got;
        }
        size_t pos = 0;
        wal_rec wr;
        while (pos < have) {
            size_t sz = wal_record(buf + pos, have - pos, seq, base + pos, &wr);
            if (!sz)
                break;
            if (wr.span > 0 && wr.fno > UINT64_MAX - (wr.span - 1)) {
                snprintf(err, err_cap, "staged WAL %s record fno/span overflow at offset %" PRIu64, name,
                         base + pos);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            uint64_t last = wr.fno + (wr.span ? wr.span - 1 : 0);
            if (last > p_bound) {
                snprintf(err, err_cap,
                         "staged WAL %s record at offset %" PRIu64 " exceeds backup cut P (%" PRIu64 " > %" PRIu64 ")",
                         name, base + pos, last, p_bound);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (last > *max_fno)
                *max_fno = last;
            if (wr.kind == WAL_KIND_MARKER && !mk_type_admitted_ex(wr.mtype, wr.mflags, false, false))
                *has_ec_mk = true;
            pos += sz;
        }
        if (rc != 0)
            break;
        if (pos > 0) {
            memmove(buf, buf + pos, have - pos);
            base += pos;
            have -= pos;
            continue;
        }
        if (have == 0 && eof)
            break;
        if (eof) {
            snprintf(err, err_cap, "staged WAL %s has truncated or corrupt tail at offset %" PRIu64 " (len %" PRIu64 ")",
                     name, base, len);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (cap >= max_rec_cap) {
            snprintf(err, err_cap, "staged WAL %s record exceeds max size at offset %" PRIu64, name, base);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        size_t ncap = cap * 2;
        if (ncap > max_rec_cap)
            ncap = max_rec_cap;
        uint8_t *nb = realloc(buf, ncap);
        if (!nb) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        buf = nb;
        cap = ncap;
    }
    close(fd);
    if (rc == 0 && base != len) {
        snprintf(err, err_cap, "staged WAL %s trailing unparsed bytes (%" PRIu64 " != %" PRIu64 ")", name, base, len);
        rc = TSDB_ERR_CORRUPT;
    }
    free(buf);
    return rc;
}

/* Reads a `.part` file's `fno_hi`, and if `h.wal_seq != 0`, verifies its existing `index_hash`,
 * resets `h.wal_seq = 0`, and recomputes `f.index_hash` so it never blocks Cluster B's epoch-1 `replica_epoch_begin`. */
static int normalize_part_file(int dfd, const char *name, uint64_t *max_fno, char *err, size_t err_cap)
{
    int fd = openat(dfd, name, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        snprintf(err, err_cap, "cannot open part %s: %s", name, strerror(errno));
        return errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < (off_t)(sizeof(part_header) + sizeof(part_footer))) {
        close(fd);
        snprintf(err, err_cap, "part %s has invalid file type or size", name);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t size = (uint64_t)st.st_size;
    part_header h;
    part_footer f;
    if (pread_all_fd(fd, &h, sizeof h, 0) != 0 ||
        pread_all_fd(fd, &f, sizeof f, size - sizeof f) != 0) {
        close(fd);
        snprintf(err, err_cap, "cannot read header/footer of %s", name);
        return TSDB_ERR_IO;
    }
    if (memcmp(h.magic, PART_MAGIC, 8) != 0 || memcmp(f.magic, PART_END_MAGIC, 8) != 0) {
        close(fd);
        snprintf(err, err_cap, "part %s bad magic", name);
        return TSDB_ERR_CORRUPT;
    }
    if (h.version != FORMAT_VERSION || f.version != FORMAT_VERSION) {
        close(fd);
        snprintf(err, err_cap, "part %s unsupported version %u", name, (unsigned)h.version);
        return TSDB_ERR_CORRUPT;
    }
    if (h.fno_hi > *max_fno)
        *max_fno = h.fno_hi;
    if (f.index_off < sizeof h || f.index_off > size - sizeof f || f.index_len > size - sizeof f - f.index_off) {
        close(fd);
        snprintf(err, err_cap, "part %s invalid index offsets", name);
        return TSDB_ERR_CORRUPT;
    }
    size_t tail_len = (size_t)(size - sizeof f - f.index_off);
    uint8_t *tail = tail_len ? malloc(tail_len) : NULL;
    if (tail_len && !tail) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    int rc = tail_len ? pread_all_fd(fd, tail, tail_len, f.index_off) : 0;
    if (rc == 0) {
        /* Verify existing index_hash before returning early or modifying h.wal_seq. */
        uint64_t chk = xxh64(&h, sizeof h, 0);
        if (f.index_len)
            chk = xxh64(tail, (size_t)f.index_len, chk);
        if (tail_len > f.index_len)
            chk = xxh64(tail + f.index_len, tail_len - (size_t)f.index_len, chk);
        chk = xxh64(&f, offsetof(part_footer, index_hash), chk);
        if (chk != f.index_hash) {
            snprintf(err, err_cap, "part %s index checksum mismatch before normalize", name);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (rc == 0 && h.wal_seq == 0) {
        free(tail);
        close(fd);
        return 0;
    }
    if (rc == 0) {
        h.wal_seq = 0;
        uint64_t x = xxh64(&h, sizeof h, 0);
        if (f.index_len)
            x = xxh64(tail, (size_t)f.index_len, x);
        if (tail_len > f.index_len)
            x = xxh64(tail + f.index_len, tail_len - (size_t)f.index_len, x);
        f.index_hash = xxh64(&f, offsetof(part_footer, index_hash), x);
        rc = pwrite_all_fd(fd, &h, sizeof h, 0);
        if (rc == 0)
            rc = pwrite_all_fd(fd, &f, sizeof f, size - sizeof f);
        if (rc == 0 && tsdb_fdatasync(fd) != 0)
            rc = TSDB_ERR_IO;
    }
    free(tail);
    close(fd);
    if (rc != 0 && !err[0])
        snprintf(err, err_cap, "failed to normalize wal_seq in %s", name);
    return rc;
}

/* Rewrites `META` in `dfd`:
 *  - `want_ec` adds `ec` to `requires=` (admits EC WAL markers during Step 4 offline replay and marks EC volume)
 *  - `want_tier` adds `tier` to `requires=` (ONLY after Step 4 `eng_open()` so `tier_engine_attach()` never blocks!)
 *  - `keep_feed` adds `feed` to `requires=` */
static int rewrite_staged_meta(int dfd, uint32_t volume, const struct snap_ident *id, bool want_ec, bool want_tier,
                               bool keep_feed, char *err, size_t err_cap)
{
    int fd = openat(dfd, "META", O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        snprintf(err, err_cap, "backup volume missing META: %s", strerror(errno));
        return TSDB_ERR_CORRUPT;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        snprintf(err, err_cap, "staged META is not a regular file");
        return TSDB_ERR_CORRUPT;
    }
    char in[8192];
    ssize_t n = read(fd, in, sizeof in - 1);
    close(fd);
    if (n <= 0) {
        snprintf(err, err_cap, "cannot read staged META");
        return TSDB_ERR_CORRUPT;
    }
    in[n] = '\0';

    char out[8192];
    size_t o = 0;
    for (char *l = in; *l;) {
        char *nl = strchr(l, '\n');
        size_t ll = nl ? (size_t)(nl - l) : strlen(l);
        if (ll > 0 && strncmp(l, "volume=", 7) != 0 && strncmp(l, "volume_uuid=", 12) != 0 &&
            strncmp(l, "vuuid=", 6) != 0 && strncmp(l, "cluster=", 8) != 0 && strncmp(l, "requires=", 9) != 0) {
            if (o + ll + 2 >= sizeof out) {
                snprintf(err, err_cap, "META too large");
                return TSDB_ERR_INVALID;
            }
            memcpy(out + o, l, ll);
            o += ll;
            out[o++] = '\n';
        }
        l = nl ? nl + 1 : l + ll;
    }
    char vu[33], cu[33];
    bks_hex_encode(id->volume_uuid, 16, vu);
    bks_hex_encode(id->cluster_uuid, 16, cu);
    int w = snprintf(out + o, sizeof out - o, "volume=%" PRIu32 "\nvolume_uuid=%s\ncluster=%s\n", volume, vu, cu);
    if (w < 0 || (size_t)w >= sizeof out - o) {
        snprintf(err, err_cap, "META formatting overflow");
        return TSDB_ERR_INVALID;
    }
    o += (size_t)w;
    unsigned in_feats = 0;
    meta_requires_parse(in, &in_feats, NULL, 0);
    bool keep_lossy = (in_feats & META_REQ_LOSSY) != 0 || faccessat(dfd, "LOSSY", F_OK, 0) == 0;
    bool keep_lossyfilter = (in_feats & META_REQ_LOSSYFILTER) != 0;
    if (keep_feed || want_ec || want_tier || keep_lossy || keep_lossyfilter) {
        char req[128] = "";
        if (keep_feed)
            strcat(req, "feed");
        if (want_tier) {
            if (req[0])
                strcat(req, ",");
            strcat(req, "tier");
        }
        if (want_ec) {
            if (req[0])
                strcat(req, ",");
            strcat(req, "ec");
        }
        if (keep_lossy) {
            if (req[0])
                strcat(req, ",");
            strcat(req, "lossy");
        }
        if (keep_lossyfilter) {
            if (req[0])
                strcat(req, ",");
            strcat(req, "lossyfilter");
        }
        w = snprintf(out + o, sizeof out - o, "requires=%s\n", req);
        if (w < 0 || (size_t)w >= sizeof out - o)
            return TSDB_ERR_INVALID;
        o += (size_t)w;
    }

    int wfd = openat(dfd, "META.tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (wfd < 0)
        return TSDB_ERR_IO;
    int rc = write_all_fd(wfd, out, o);
    if (rc == 0 && tsdb_fdatasync(wfd) != 0)
        rc = TSDB_ERR_IO;
    close(wfd);
    if (rc == 0 && renameat(dfd, "META.tmp", dfd, "META") != 0)
        rc = TSDB_ERR_IO;
    return rc;
}

/* Writes a clean format-2 RSTATE (80 bytes: done = eff_p, kept = 0, doing = 0, ndrops = 0, cold = 0). */
static int write_restored_rstate(int dfd, uint64_t done)
{
    uint8_t b[80];
    memset(b, 0, sizeof b);
    w64(b + 0, RS_MAGIC);
    w64(b + 8, done);
    w64(b + 72, xxh64(b, 72, 0));
    int fd = openat(dfd, "RSTATE.tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    int rc = write_all_fd(fd, b, sizeof b);
    if (rc == 0 && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    close(fd);
    if (rc == 0 && renameat(dfd, "RSTATE.tmp", dfd, "RSTATE") != 0)
        rc = TSDB_ERR_IO;
    return rc;
}

static bool has_suffix(const char *s, const char *suf)
{
    size_t sl = strlen(s), fl = strlen(suf);
    return sl >= fl && strcmp(s + sl - fl, suf) == 0;
}

/* Writes `SNAPMAN` (version 3) covering every regular file in `dfd` so R4's `snap_install()` accepts it. */
static int write_restored_snapman(int dfd, uint32_t volume, const uint8_t vuuid[16], uint64_t eff_p, bool has_ec)
{
    struct snap_file *files = NULL;
    size_t nf = 0, cap = 0;

    DIR *d = dir_open_own(dfd);
    if (!d)
        return TSDB_ERR_IO;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        const char *nm = e->d_name;
        if (!strcmp(nm, ".") || !strcmp(nm, "..") || !strcmp(nm, SNAP_MAN))
            continue;
        uint8_t kind = 0;
        if (has_suffix(nm, ".part") && strncmp(nm, "retired_", 8) != 0 && strncmp(nm, "settled_", 8) != 0)
            kind = SNAP_PART;
        else if (has_suffix(nm, ".ec") && strncmp(nm, "retired_", 8) != 0 && strncmp(nm, "settled_", 8) != 0)
            kind = SNAP_EC;
        else if (!strcmp(nm, "META"))
            kind = SNAP_META;
        else if (!strcmp(nm, "RSTATE"))
            kind = SNAP_RSTATE;
        else if (!strcmp(nm, "SERIES") || !strcmp(nm, "STATES") || !strcmp(nm, "RETENTION") ||
                 !strcmp(nm, "CLASSES") || !strcmp(nm, "LOSSY") || !strcmp(nm, "FEED") || !strcmp(nm, "FEEDSLOTS"))
            kind = SNAP_DICT;
        else
            continue;

        int fd = openat(dfd, nm, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint64_t sz = 0, h = 0;
        rc = snap_xxh64_fd(fd, &sz, &h);
        close(fd);
        if (rc != 0)
            break;
        if (nf == cap) {
            size_t nc = cap ? cap * 2 : 32;
            struct snap_file *p = realloc(files, nc * sizeof *p);
            if (!p) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            files = p;
            cap = nc;
        }
        struct snap_file *f = &files[nf++];
        memset(f, 0, sizeof *f);
        snprintf(f->name, sizeof f->name, "%s", nm);
        f->kind = kind;
        f->size = sz;
        f->xxh64 = h;
        f->link = 0;
        if (kind == SNAP_EC) {
            part *ep = NULL;
            rc = part_open_ec_at(dfd, nm, nm, true, false, &ep);
            if (rc != 0)
                break;
            uint64_t z = ep->ec->rec.ppos;
            f->ppos = z ? z : PPOS_UNKNOWN;
            part_unref(ep);
        } else if (has_ec && kind == SNAP_PART) {
            f->ppos = eff_p ? eff_p : PPOS_UNKNOWN;
        } else {
            f->ppos = 0;
        }
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);
    if (rc != 0) {
        free(files);
        return rc;
    }

    size_t nbytes = 8 + 16 + 8 + 16 + 6 * 8 + 8;
    for (size_t i = 0; i < nf; i++)
        nbytes += 2 + strlen(files[i].name) + 1 + 16 + 4 + 8;
    uint8_t *b = calloc(1, nbytes);
    if (!b) {
        free(files);
        return TSDB_ERR_NOMEM;
    }
    size_t o = 0;
    memcpy(b + o, "TSNAPMAN", 8), o += 8;
    w32(b + o, SNAP_MAN_VERSION), o += 4;
    w32(b + o, 0), o += 4; /* nhist = 0 (fresh cluster epoch 1 starts above eff_p) */
    w32(b + o, (uint32_t)nf), o += 4;
    w32(b + o, 0), o += 4;
    w64(b + o, (uint64_t)volume), o += 8;
    memcpy(b + o, vuuid, 16), o += 16;
    w64(b + o, eff_p), o += 8; /* p */
    w64(b + o, 0), o += 8;     /* p_epoch = 0 -> REPL.fence = 0, REPL.led = 0 for epoch 1 */
    w64(b + o, 0), o += 8;     /* p_seq */
    w64(b + o, 0), o += 8;     /* s_seq */
    w64(b + o, 0), o += 8;     /* s_first = 0 -> REPL.log_start = eff_p + 1 */
    w64(b + o, eff_p), o += 8; /* done */
    for (size_t i = 0; i < nf; i++) {
        uint16_t l = (uint16_t)strlen(files[i].name);
        w16(b + o, l), o += 2;
        memcpy(b + o, files[i].name, l), o += l;
        b[o++] = files[i].kind;
        w64(b + o, files[i].size), o += 8;
        w64(b + o, files[i].xxh64), o += 8;
        w32(b + o, files[i].link), o += 4;
        w64(b + o, files[i].ppos), o += 8;
    }
    w64(b + o, xxh64(b, o, 0)), o += 8;

    int fd = openat(dfd, SNAP_MAN ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    rc = fd < 0 ? TSDB_ERR_IO : write_all_fd(fd, b, o);
    if (rc == 0 && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (fd >= 0)
        close(fd);
    free(b);
    free(files);
    if (rc == 0 && renameat(dfd, SNAP_MAN ".tmp", dfd, SNAP_MAN) != 0)
        rc = TSDB_ERR_IO;
    return rc;
}

int restore_install_vol(const char *root, uint32_t volume, const char *backup_dir, const uint8_t from_uuid[16],
                        uint64_t backup_id, const struct snap_ident *id, char *err, size_t err_cap)
{
    char local_err[256] = "";
    if (!err || err_cap == 0) {
        err = local_err;
        err_cap = sizeof local_err;
    }
    err[0] = '\0';
    if (!root || !backup_dir || !from_uuid || !backup_id || !id || !id->rid) {
        snprintf(err, err_cap, "invalid restore_install_vol arguments");
        return TSDB_ERR_INVALID;
    }

    char broot[PATH_MAX];
    int broot_fd = -1, lock_fd = -1;
    int rc = open_backup_root_nofollow(backup_dir, from_uuid, broot, &broot_fd);
    if (rc != 0) {
        snprintf(err, err_cap, "cannot locate backup root under %.180s (%s)", backup_dir, tsdb_strerror(rc));
        return rc;
    }
    rc = acquire_bks_lock_sh(broot_fd, &lock_fd);
    if (rc != 0) {
        close(broot_fd);
        snprintf(err, err_cap, "cannot acquire shared lock on backup root (%s)", tsdb_strerror(rc));
        return rc;
    }

    /* The manifest MANIFEST names for this volume (its name is its hash). */
    struct bks_manifest bman;
    memset(&bman, 0, sizeof bman);
    uint64_t vman_xxh = 0;
    rc = bks_read_manifest(backup_dir, from_uuid, backup_id, &bman);
    if (rc == 0) {
        rc = TSDB_ERR_CORRUPT;
        for (size_t mi = 0; mi < bman.nvols; mi++)
            if (bman.vols[mi].volume == (int64_t)volume) {
                vman_xxh = bman.vols[mi].man_xxh64;
                rc = 0;
            }
    }
    bks_manifest_free(&bman);
    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    if (rc == 0)
        rc = bks_read_vol_man(backup_dir, from_uuid, backup_id, (int64_t)volume, vman_xxh, &vm);
    if (rc != 0) {
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        snprintf(err, err_cap, "cannot read volume %" PRIu32 " manifest from backup %" PRIu64 " (%s)", volume,
                 backup_id, tsdb_strerror(rc));
        return rc;
    }

    /* The volume's committed redundancy decides what becomes of the backup's settled objects. A volume that an EC to
     * replicas conversion had already switched to replicas when the backup was taken (the old objects are live until its
     * REENCODE step ends) is committed here as a replicas volume with no stripe group: its objects go back as plain
     * parts and no erasure coding takes part. The record has committed before this runs, but this node's metadata copy
     * may lag: wait for it, and report UNAVAILABLE when it does not appear (restore_on_vmsg: dispatched again, a bounded
     * number of times). */
    int plain = 0, held = 0;
#ifdef TSDB_TEST_HOOKS
    pthread_once(&g_env_once, restore_env_init_fn);
    if (g_unavail_file[0] && access(g_unavail_file, F_OK) == 0) { /* this copy never gets the record: one byte a try */
        char hit[PATH_MAX + 8];
        snprintf(hit, sizeof hit, "%s.hit", g_unavail_file);
        int hfd = open(hit, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (hfd >= 0) {
            (void)write_all_fd(hfd, "x", 1);
            close(hfd);
        }
        held = 1;
    }
#endif
    if (vm.nobjs > 0 || held) {
        int have = 0;
        for (int t = 0; t < 100 && !have && !held; t++) {
            const struct cluster_copy *c = cluster_copy_get();
            const struct cluster_copy_vol *cv = c ? cluster_copy_vol(c, volume) : NULL;
            have = cv != NULL;
            plain = cv && cv->redundancy == META_RED_REPLICAS;
            if (c)
                cluster_copy_put(c);
            if (!have)
                usleep(50000);
        }
        if (!have) {
            if (lock_fd >= 0)
                close(lock_fd);
            close(broot_fd);
            snprintf(err, err_cap, "volume %" PRIu32 " is not in the metadata copy yet", volume);
            bks_vol_man_free(&vm);
            return TSDB_ERR_UNAVAILABLE;
        }
    }

    /* Fail fast if settled .ec objects exist, the volume is erasure coded and p3-renc hook is not registered. */
    restore_ec_hook_fn ec_hook = NULL;
    if (vm.nobjs > 0 && !plain) {
        ec_hook = restore_get_ec_hook();
        if (!ec_hook) {
            if (lock_fd >= 0)
                close(lock_fd);
            close(broot_fd);
            snprintf(err, err_cap,
                     "EC object restore requires p3-renc (%" PRIu64 " settled object(s) in volume %" PRIu32 ")",
                     (uint64_t)vm.nobjs, volume);
            bks_vol_man_free(&vm);
            return TSDB_ERR_INVALID;
        }
    }

    int rfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (rfd < 0) {
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        bks_vol_man_free(&vm);
        snprintf(err, err_cap, "cannot open disk root %s: %s", root, strerror(errno));
        return TSDB_ERR_IO;
    }

    char tmp_name[64], snap_name[64], tmp_path[PATH_MAX], snap_path[PATH_MAX];
    snprintf(tmp_name, sizeof tmp_name, "v%" PRIu32 ".restore.tmp", volume);
    snprintf(snap_name, sizeof snap_name, "v%" PRIu32 ".snap", volume);
    snprintf(tmp_path, sizeof tmp_path, "%s/%s", root, tmp_name);
    snprintf(snap_path, sizeof snap_path, "%s/%s", root, snap_name);

    /* Finish or clean any leftover v<N>.snap or v<N>.restore.tmp from an interrupted earlier attempt. */
    (void)rm_tree_at(rfd, tmp_name);
    rc = snap_leftovers(root, volume);
    if (rc != 0) {
        close(rfd);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        bks_vol_man_free(&vm);
        snprintf(err, err_cap, "snap_leftovers failed on volume %" PRIu32 ": %s", volume, tsdb_strerror(rc));
        return rc;
    }

    if (mkdirat(rfd, tmp_name, 0755) != 0) {
        int e = errno;
        close(rfd);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        bks_vol_man_free(&vm);
        snprintf(err, err_cap, "mkdir %s: %s", tmp_path, strerror(e));
        return TSDB_ERR_IO;
    }
    int tfd = openat(rfd, tmp_name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (tfd < 0) {
        (void)rm_tree_at(rfd, tmp_name);
        close(rfd);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        bks_vol_man_free(&vm);
        snprintf(err, err_cap, "open %s: %s", tmp_path, strerror(errno));
        return TSDB_ERR_IO;
    }

    /* 1. Copy and verify every content-keyed file from the volume manifest under target LOCK_SH. */
    uint64_t max_fno = vm.p;
    uint64_t max_block = 0;
    bool has_feed = false;
    bool has_wal = false;
    bool wal_has_ec_mk = false;
    for (size_t i = 0; rc == 0 && i < vm.nfiles; i++) {
        const struct bks_file_entry *fe = &vm.files[i];
        bool is_part = (fe->kind == BK_FILE_PART);
        rc = copy_verified_file(broot_fd, tfd, fe->name, fe->size, fe->xxh64, is_part, err, err_cap);
        if (rc != 0)
            break;
        if (is_part) {
            uint64_t mb = parse_part_max_block(fe->name);
            if (mb > max_block)
                max_block = mb;
        } else if (!strcmp(fe->name, "FEED") || !strcmp(fe->name, "FEEDSLOTS")) {
            has_feed = true;
        }
    }

    /* 1b. Parse & checksum-verify staged backup MANIFEST (if present), validate EVERY copied WAL segment strictly
     * (pos == len, every record <= vm.p), and unlink any WAL segment with seq <= manifest.wal_flushed so eng_open()
     * never replays already-flushed segments and resurrects deleted rows. */
    uint64_t wal_flushed = 0;
    bool have_manifest = false;
    if (rc == 0)
        rc = parse_staged_manifest_wal_flushed(tfd, &wal_flushed, &have_manifest, err, err_cap);
    for (size_t i = 0; rc == 0 && i < vm.nfiles; i++) {
        const struct bks_file_entry *fe = &vm.files[i];
        if (fe->kind != BK_FILE_WAL)
            continue;
        uint64_t wseq = 0;
        bool seg_ec_mk = false;
        rc = validate_wal_segment(tfd, fe->name, vm.p, &wseq, &max_fno, &seg_ec_mk, err, err_cap);
        if (rc != 0)
            break;
        if (have_manifest && wseq <= wal_flushed) {
            if (unlinkat(tfd, fe->name, 0) != 0 && errno != ENOENT) {
                snprintf(err, err_cap, "cannot unlink flushed WAL %s: %s", fe->name, strerror(errno));
                rc = TSDB_ERR_IO;
                break;
            }
        } else {
            has_wal = true;
            if (seg_ec_mk)
                wal_has_ec_mk = true;
        }
    }

    /* 2. Rewrite staging META BEFORE offline eng_open():
     *    - NEVER include `tier` here so tier_engine_attach() succeeds without a configured tier.
     *    - Include `ec` ONLY if a remaining WAL segment holds EC-gated markers (so wal_open() admits them). */
    if (rc == 0)
        rc = rewrite_staged_meta(tfd, volume, id, wal_has_ec_mk, false, has_feed, err, err_cap);

    /* Compute highest block number across settled .ec objects before Step 3 so offline WAL replay flushes young
     * .part files strictly above every .ec part (never reusing a block ID that Step 4 will later publish as .ec). */
    uint64_t ec_max_block = 0;
    for (size_t i = 0; rc == 0 && i < vm.nobjs; i++) {
        int64_t pk = 0;
        uint64_t bmin = 0, bmax = 0;
        unsigned lvl = 0;
        int consumed = 0;
        if (sscanf(vm.objs[i].name, "p%" SCNd64 "_%" SCNu64 "_%" SCNu64 "_%u.ec%n", &pk, &bmin, &bmax, &lvl,
                   &consumed) != 4 ||
            vm.objs[i].name[consumed] != '\0' || bmin > bmax || bmax == UINT64_MAX) {
            snprintf(err, err_cap, "invalid EC object name '%s' in volume %" PRIu32 " manifest", vm.objs[i].name,
                     volume);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (bmax > ec_max_block)
            ec_max_block = bmax;
    }

    /* 3. If unflushed WAL segments or FEED came back, open offline to replay WAL tail up to P and renew FEED.
     *    Runs BEFORE restore_ec_hook so eng_open() never sees .ec files or requires=tier. */
    bool feed_renewed = false;
    if (rc == 0 && (has_wal || has_feed)) {
        tsdb_options o;
        tsdb_options_init(&o);
        o.merge_threads = 0;
        o.fsync = 0;
        o.verify_checksums = 1;
        o.wal_sync_ms = 0;
        eng *db = NULL;
        if (ec_max_block > 0)
            eng_open_min_block(ec_max_block + 1);
        meta_cluster_open_allow(true);
        rc = eng_open(tmp_path, &o, &db);
        meta_cluster_open_allow(false);
        eng_open_min_block(0);
        if (rc != 0) {
            snprintf(err, err_cap, "offline WAL replay failed on volume %" PRIu32 ": %s", volume, tsdb_strerror(rc));
        } else {
            if (db->fno_next > 1 && db->fno_next - 1 > max_fno)
                max_fno = db->fno_next - 1;
            if (atomic_load(&db->feed_on)) {
                int frc = eng_feed_new_id(db);
                if (frc != 0) {
                    snprintf(err, err_cap, "feed ID renewal failed on volume %" PRIu32 ": %s", volume,
                             tsdb_strerror(frc));
                    rc = frc;
                } else {
                    feed_renewed = true;
                    if (db->fno_next > 1 && db->fno_next - 1 > max_fno)
                        max_fno = db->fno_next - 1;
                }
            }
            int crc = eng_close(db);
            if (rc == 0 && crc != 0) {
                snprintf(err, err_cap, "offline close failed on volume %" PRIu32 ": %s", volume, tsdb_strerror(crc));
                rc = crc;
            }
        }
    }

    /* Renew standalone FEED file if present and not already renewed via eng_feed_new_id. */
    if (rc == 0 && !feed_renewed && faccessat(tfd, FEED_FILE, F_OK, AT_SYMLINK_NOFOLLOW) == 0) {
        feed_cfg cfg;
        rc = feed_cfg_read(tfd, &cfg);
        if (rc == 0) {
            feed_dir fd_ctx = {tfd, NULL, true};
            rc = feed_dir_new_id(&fd_ctx, &cfg);
        }
        if (rc != 0) {
            snprintf(err, err_cap, "feed renewal failed on volume %" PRIu32 ": %s", volume, tsdb_strerror(rc));
        } else {
            max_fno += FNO_BELT;
        }
    }

    /* 4. If the backup contains settled .ec objects, invoke extensible EC hook (p3-renc) while still holding LOCK_SH. */
    bool has_ec = false;
    for (size_t i = 0; rc == 0 && plain && i < vm.nobjs; i++) {
        char nm[160];
        snprintf(nm, sizeof nm, "%.*s.part", (int)strlen(vm.objs[i].name) - 3, vm.objs[i].name);
        rc = copy_verified_obj(broot_fd, tfd, nm, vm.objs[i].oid, vm.objs[i].size, vm.objs[i].xxh64, err, err_cap);
    }
    if (rc == 0 && vm.nobjs > 0 && ec_hook) {
        rc = ec_hook(broot, &vm, tmp_path, volume, id, err, err_cap);
        if (rc == 0)
            has_ec = true;
    }

    /* Done reading from backup target: release LOCK_SH, broot_fd, and the decoded volume manifest before
     * normalizing parts, building SNAPMAN, and installing. */
    bks_vol_man_free(&vm);
    if (lock_fd >= 0) {
        close(lock_fd);
        lock_fd = -1;
    }
    if (broot_fd >= 0) {
        close(broot_fd);
        broot_fd = -1;
    }

    /* 4b. Write final META with exact target `requires=` (`tier,ec` iff has_ec; `feed` iff has_feed). */
    if (rc == 0)
        rc = rewrite_staged_meta(tfd, volume, id, has_ec, has_ec, has_feed, err, err_cap);

    /* 5. Clean up reserved/transient files and normalize every .part file's wal_seq to 0 (below epoch 1). */
    int64_t restore_clk = INT64_MIN;
    uint64_t restore_clk_flags = 0;
    if (rc == 0) {
        DIR *d = dir_open_own(tfd);
        if (!d) {
            rc = TSDB_ERR_IO;
        } else {
            struct dirent *e;
            for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
                const char *nm = e->d_name;
                if (!strcmp(nm, ".") || !strcmp(nm, ".."))
                    continue;
                if (has_suffix(nm, ".part") && strncmp(nm, "retired_", 8) != 0 && strncmp(nm, "settled_", 8) != 0) {
                    uint64_t mb = parse_part_max_block(nm);
                    if (mb > max_block)
                        max_block = mb;
                    rc = normalize_part_file(tfd, nm, &max_fno, err, err_cap);
                    continue;
                }
                if (has_suffix(nm, ".ec") && strncmp(nm, "retired_", 8) != 0 && strncmp(nm, "settled_", 8) != 0) {
                    part *ep = NULL;
                    rc = part_open_ec_at(tfd, nm, nm, true, false, &ep);
                    if (rc != 0) {
                        snprintf(err, err_cap, "staged .ec part %s failed open (%s)", nm, tsdb_strerror(rc));
                    } else {
                        if (ep->max_block > max_block)
                            max_block = ep->max_block;
                        if (ep->fno_hi > max_fno)
                            max_fno = ep->fno_hi;
                        uint64_t z = ep->ec->rec.ppos;
                        if (z && z != PPOS_UNKNOWN && z > max_fno)
                            max_fno = z;
                        part_unref(ep);
                    }
                    continue;
                }
                if (!strcmp(nm, "META") || !strcmp(nm, "SERIES") || !strcmp(nm, "STATES") ||
                    !strcmp(nm, "RETENTION") || !strcmp(nm, "CLASSES") || !strcmp(nm, "LOSSY") ||
                    !strcmp(nm, "FEED") || !strcmp(nm, "FEEDSLOTS"))
                    continue;
                /* Remove FNO, REPL, RSTATE (rewritten below), MANIFEST, LOCK, ROOT_ID, wal_*, fwal_*, PPOS, GCMK, tmp */
                if (!strcmp(nm, FNO_FILE)) {
                    /* Read backup FNO bound before unlinking so we never fall below it. */
                    eng fake_db;
                    memset(&fake_db, 0, sizeof fake_db);
                    fake_db.dirfd = tfd;
                    fake_db.fno_fd = -1;
                    uint64_t fno_val = 0, fno_gen = 0;
                    int fno_slot = 0;
                    bool fno_torn = false;
                    if (fno_load(&fake_db, &fno_val, &fno_gen, &fno_slot, &fno_torn) == 0 && fno_val > 1 &&
                        fno_val - 1 > max_fno)
                        max_fno = fno_val - 1;
                    if (fake_db.fno_fd >= 0)
                        close(fake_db.fno_fd);
                }
                if (!strcmp(nm, "CLOCK")) {
                    /* F5: read the backup's CLOCK before unlinking it (SNAPMAN reserves CLOCK; snap_install_ex
                     * writes max(backup CLOCK, existing target CLOCK) atomically before SNAPDONE). */
                    int64_t cf = INT64_MIN;
                    uint64_t cfl = 0;
                    bool cfound = false;
                    int crc = ret_clock_read_at(tfd, &cf, &cfl, &cfound);
                    if (crc != 0) {
                        snprintf(err, err_cap, "corrupt CLOCK in backup for volume %" PRIu32, volume);
                        rc = crc;
                    } else if (cfound) {
                        restore_clk = cf;
                        restore_clk_flags = cfl;
                    }
                }
                if (rc == 0 && unlinkat(tfd, nm, 0) != 0 && errno != ENOENT)
                    rc = TSDB_ERR_IO;
            }
            if (rc == 0 && errno)
                rc = TSDB_ERR_IO;
            closedir(d);
        }
    }

    /* 6. Raise FNO strictly past every restored log & block number (unless restorefnolow mutant is active). */
    uint64_t eff_p = max_fno;
    if (max_block > eff_p)
        eff_p = max_block;
#ifdef TSDB_TEST_HOOKS
    if (restore_mutant_get() == RESTORE_MUT_FNOLOW) {
        cl_say("MUTANT: restorefnolow: leaving FNO unraised on volume %" PRIu32 " (eff_p %" PRIu64 " -> 0)", volume,
               eff_p);
        eff_p = 0;
    }
    if (rc == 0 && g_stall_file[0] && access(g_stall_file, F_OK) == 0) {
        char hit[PATH_MAX + 8], tmp[PATH_MAX + 64];
        snprintf(hit, sizeof hit, "%s.hit", g_stall_file);
        snprintf(tmp, sizeof tmp, "%s.hit.tmp.%lu.%lu", g_stall_file, (unsigned long)getpid(),
                 (unsigned long)pthread_self());
        int hfd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (hfd >= 0) {
            char buf[32];
            int l = snprintf(buf, sizeof buf, "%" PRIu32 "\n", volume);
            int ok = (l > 0 && write_all_fd(hfd, buf, (size_t)l) == 0);
            if (close(hfd) == 0 && ok)
                (void)rename(tmp, hit);
            else
                (void)unlink(tmp);
        }
        cl_say("TEST: restore_install_vol volume %" PRIu32 " stalled at %s", volume, g_stall_file);
        while (access(g_stall_file, F_OK) == 0)
            usleep(20000);
    }
#endif

    /* 7. Write fresh RSTATE and SNAPMAN, sync, move to v<N>.snap, and install via R4's snap_install(). */
    if (rc == 0)
        rc = write_restored_rstate(tfd, eff_p);
    if (rc == 0)
        rc = write_restored_snapman(tfd, volume, id->volume_uuid, eff_p, has_ec);
    if (rc == 0 && tsdb_fsync(tfd) != 0)
        rc = TSDB_ERR_IO;
    close(tfd);

    if (rc == 0) {
        if (renameat(rfd, tmp_name, rfd, snap_name) != 0) {
            snprintf(err, err_cap, "rename %s -> %s: %s", tmp_name, snap_name, strerror(errno));
            rc = TSDB_ERR_IO;
        } else if (tsdb_fsync(rfd) != 0) {
            rc = TSDB_ERR_IO;
        }
    }
    if (rc == 0) {
        /* F5: merge backup CLOCK with any existing target volume CLOCK (max of the two on the same time line),
         * tagging CLK_F_LOG so replica_open accepts it before promotion. Keeps target's raw floor even when CLK_F_LEAD
         * was set because a crashed target writer may have handed out nows up to that floor. */
        char vn[32];
        snprintf(vn, sizeof vn, "v%" PRIu32, volume);
        int vfd = openat(rfd, vn, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (vfd >= 0) {
            int64_t tf = INT64_MIN;
            uint64_t tfl = 0;
            bool tfound = false;
            int trc = ret_clock_read_at(vfd, &tf, &tfl, &tfound);
            if (trc != 0) {
                cl_say("restore: existing target %s/%s/CLOCK unreadable (%s); proceeding with backup CLOCK", root, vn,
                       tsdb_strerror(trc));
            } else if (tfound) {
                if (restore_clk == INT64_MIN) {
                    restore_clk = tf;
                    restore_clk_flags = tfl;
                } else if (((restore_clk_flags & CLK_F_TEST) != 0) == ((tfl & CLK_F_TEST) != 0) && tf > restore_clk) {
                    restore_clk = tf;
                }
            }
            close(vfd);
        }
        uint64_t inst_clk_flags = (restore_clk_flags & CLK_F_TEST) | CLK_F_LOG;
#ifdef TSDB_TEST_HOOKS
        if (restore_mutant_get() == RESTORE_MUT_NOCLOCK) {
            cl_say("MUTANT: restorenoclock: omitting CLOCK on volume %" PRIu32, volume);
            restore_clk = INT64_MIN;
        }
#endif
        rc = snap_install_ex(root, volume, snap_path, id, NULL, restore_clk, inst_clk_flags);
        if (rc != 0)
            snprintf(err, err_cap, "snap_install failed on volume %" PRIu32 ": %s", volume, tsdb_strerror(rc));
    }
    if (rc != 0) {
        (void)rm_tree_at(rfd, tmp_name);
        /* Only remove v<N>.snap if SNAPDONE was not written yet; after SNAPDONE snap_leftovers owns it. */
        char done_p[PATH_MAX + 16];
        snprintf(done_p, sizeof done_p, "%s/" SNAP_DONE, snap_path);
        if (access(done_p, F_OK) != 0)
            (void)rm_tree_at(rfd, snap_name);
        (void)tsdb_fsync(rfd);
    }
    close(rfd);
    bks_vol_man_free(&vm);
    return rc;
}

/* ========================================================================
 * Part 2: Raft leader restore orchestrator (CLUSTER_OP_RESTORE / STATUS)
 * ======================================================================== */

struct restore_vol_job {
    uint32_t number;
    char name[META_NAME_MAX];
    uint32_t leader; /* rep[0] node id */
    uint64_t rid;    /* rep[0] rid */
    uint64_t p;
    uint8_t vstate;
    int32_t err;
    uint64_t last_send_ns;
    uint64_t last_send_inc;
    int installed_ack;
    uint32_t unavail_tries; /* installs that answered UNAVAILABLE (RESTORE_INSTALL_TRIES) */
};

struct verify_res {
    int ready;
    int rc;
    char err[512];
    uint64_t backup_id;
    struct bks_manifest man;
    struct meta_state src_meta;
    int have_src_meta;
    char left_out[200]; /* "name (N), ..." of the volumes of meta.snap the backup does not hold */
    uint32_t nleft;
    uint32_t nlisted; /* how many of them left_out names (the rest is "and N more") */
};

static struct {
    pthread_mutex_t mu; /* guards verify_res and worker_active */
    int worker_active;
    pthread_cond_t worker_cv;
    struct verify_res vr;

    /* Cluster-thread-owned state: */
    uint8_t state;
    int resuming;
    uint64_t reply_conn;
    uint32_t reply_reqid;
    struct cluster_restore_req req;
    uint8_t from_uuid[16];
    uint64_t backup_id;
    int32_t err_code;
    char err[512];
    struct bks_manifest man;
    int have_man;
    struct meta_state src_meta;
    int have_src_meta;
    struct restore_vol_job *vols;
    uint32_t nvols;
    uint64_t last_prop_ns;
    uint64_t commit_sig;
    uint32_t commit_stalls;
    int stopping;
} R = {.mu = PTHREAD_MUTEX_INITIALIZER, .worker_cv = PTHREAD_COND_INITIALIZER};

static void restore_persist_path(char out[PATH_MAX])
{
    const char *sd = cl_state_dir();
    if (!sd || !sd[0]) {
        out[0] = '\0';
        return;
    }
    snprintf(out, PATH_MAX, "%s/" RESTORE_PERSIST_FILE, sd);
}

static void restore_persist_save(const struct cluster_restore_req *req, const uint8_t from_uuid[16], uint64_t backup_id)
{
    char path[PATH_MAX], tmp[PATH_MAX + 8];
    restore_persist_path(path);
    if (!path[0] || !req || !req->dir[0])
        return;
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    char hex[33];
    bks_hex_encode(from_uuid, 16, hex);
    char txt[META_BACKUP_DIR_MAX + 256];
    int l = snprintf(txt, sizeof txt,
                     "from_uuid=%s\nbackup_id=%" PRIu64 "\nred_override=%u\nreplicas=%" PRIu32
                     "\nec_k=%u\nec_m=%u\ndir=%s\n",
                     hex, backup_id, (unsigned)req->red_override, req->replicas, (unsigned)req->ec_k,
                     (unsigned)req->ec_m, req->dir);
    if (l <= 0 || (size_t)l >= sizeof txt)
        return;
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0)
        return;
    int ok = write_all_fd(fd, txt, (size_t)l) == 0 && tsdb_fdatasync(fd) == 0;
    close(fd);
    if (ok && rename(tmp, path) == 0)
        (void)sync_dir_path(cl_state_dir());
    else
        unlink(tmp);
}

static int restore_persist_load(struct cluster_restore_req *req_out, uint8_t uuid_out[16], uint64_t *id_out)
{
    char path[PATH_MAX];
    restore_persist_path(path);
    if (!path[0])
        return -1;
    FILE *f = fopen(path, "r");
    if (!f)
        return -1;
    memset(req_out, 0, sizeof *req_out);
    memset(uuid_out, 0, 16);
    *id_out = 0;
    char line[META_BACKUP_DIR_MAX + 64];
    int got_u = 0, got_id = 0, got_d = 0;
    while (fgets(line, sizeof line, f)) {
        size_t l = strlen(line);
        while (l && (line[l - 1] == '\n' || line[l - 1] == '\r'))
            line[--l] = '\0';
        if (!strncmp(line, "from_uuid=", 10) && strlen(line + 10) == 32 &&
            bks_hex_decode(line + 10, uuid_out, 16) == 0) {
            got_u = 1;
        } else if (!strncmp(line, "backup_id=", 10)) {
            *id_out = strtoull(line + 10, NULL, 10);
            got_id = *id_out != 0;
        } else if (!strncmp(line, "red_override=", 13)) {
            unsigned long v = strtoul(line + 13, NULL, 10);
            if (v <= RESTORE_RED_EC)
                req_out->red_override = (uint8_t)v;
        } else if (!strncmp(line, "replicas=", 9)) {
            unsigned long v = strtoul(line + 9, NULL, 10);
            if (v <= META_REPLICAS_MAX)
                req_out->replicas = (uint32_t)v;
        } else if (!strncmp(line, "ec_k=", 5)) {
            unsigned long v = strtoul(line + 5, NULL, 10);
            if (v <= META_EC_K_MAX)
                req_out->ec_k = (uint8_t)v;
        } else if (!strncmp(line, "ec_m=", 5)) {
            unsigned long v = strtoul(line + 5, NULL, 10);
            if (v <= META_EC_M_MAX)
                req_out->ec_m = (uint8_t)v;
        } else if (!strncmp(line, "dir=", 4) && line[4] && strlen(line + 4) < META_BACKUP_DIR_MAX) {
            int bad = 0;
            for (const char *p = line + 4; *p; p++)
                if ((unsigned char)*p < 0x20 || (unsigned char)*p == 0x7f)
                    bad = 1;
            if (!bad) {
                snprintf(req_out->dir, sizeof req_out->dir, "%s", line + 4);
                got_d = 1;
            }
        }
    }
    fclose(f);
    if (!got_u || !got_id || !got_d)
        return -1;
    req_out->has_uuid = 1;
    memcpy(req_out->cluster_uuid, uuid_out, 16);
    req_out->backup_id = *id_out;
    return 0;
}

static void restore_persist_clear(void)
{
    char path[PATH_MAX];
    restore_persist_path(path);
    if (path[0]) {
        unlink(path);
        (void)sync_dir_path(cl_state_dir());
    }
}

static void restore_clear_job_data(void)
{
    if (R.have_man) {
        bks_manifest_free(&R.man);
        R.have_man = 0;
    }
    if (R.have_src_meta) {
        meta_free(&R.src_meta);
        R.have_src_meta = 0;
    }
    free(R.vols);
    R.vols = NULL;
    R.nvols = 0;
}

static void verify_res_clear(struct verify_res *vr)
{
    bks_manifest_free(&vr->man);
    if (vr->have_src_meta)
        meta_free(&vr->src_meta);
    memset(vr, 0, sizeof *vr);
}

struct verify_arg {
    struct cluster_restore_req req;
};

static void *verify_worker(void *arg)
{
    struct verify_arg *va = arg;
    struct cluster_restore_req req = va->req;
    free(va);

    struct verify_res res;
    memset(&res, 0, sizeof res);
    const uint8_t *cu = req.has_uuid ? req.cluster_uuid : NULL;
    uint64_t bid = req.backup_id;

    /* Acquire shared flock (LOCK_SH) on backup target root across the entire verify + manifest + meta.snap sequence
     * so concurrent bks_delete() cannot sweep files mid-verification. */
    char broot[PATH_MAX];
    int broot_fd = -1, lock_fd = -1;
    int rc = open_backup_root_nofollow(req.dir, cu, broot, &broot_fd);
    if (rc != 0) {
        res.rc = rc;
        snprintf(res.err, sizeof res.err, "cannot locate backup root in %.160s: %s", req.dir, tsdb_strerror(rc));
        goto done;
    }
    rc = acquire_bks_lock_sh(broot_fd, &lock_fd);
    if (rc != 0) {
        res.rc = rc;
        snprintf(res.err, sizeof res.err, "cannot acquire shared lock on %.160s: %s", req.dir, tsdb_strerror(rc));
        goto done;
    }

    if (bid == 0) {
        struct bks_backup_info *infos = NULL;
        size_t ninfos = 0;
        rc = bks_list(req.dir, cu, &infos, &ninfos);
        if (rc != 0) {
            res.rc = rc;
            snprintf(res.err, sizeof res.err, "cannot list backups in %.160s: %s", req.dir, tsdb_strerror(rc));
            goto done;
        }
        for (size_t i = ninfos; i-- > 0;) {
            if (infos[i].complete) {
                bid = infos[i].backup_id;
                break;
            }
        }
        free(infos);
        if (bid == 0) {
            res.rc = META_ERR_NOTFOUND;
            snprintf(res.err, sizeof res.err, "no complete backup found in %.180s", req.dir);
            goto done;
        }
    }
    res.backup_id = bid;

    struct bks_verify_report vrep;
    memset(&vrep, 0, sizeof vrep);
    rc = bks_verify(req.dir, cu, bid, &vrep);
    if (rc != 0) {
        res.rc = rc;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " verification failed: %s", bid, tsdb_strerror(rc));
        goto done;
    }

    rc = bks_read_manifest(req.dir, cu, bid, &res.man);
    if (rc != 0) {
        res.rc = rc;
        snprintf(res.err, sizeof res.err, "cannot read backup %" PRIu64 " MANIFEST: %s", bid, tsdb_strerror(rc));
        goto done;
    }

    if (!(res.man.flags & BKS_MF_HAS_META_SNAP) || res.man.meta_snap_size == 0) {
        res.rc = META_ERR_INVALID;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " has no meta.snap (cannot restore cluster metadata)", bid);
        goto done;
    }

    int mfd = -1;
    rc = open_meta_snap_nofollow(broot_fd, bid, res.man.meta_snap_xxh64, &mfd);
    if (rc != 0) {
        res.rc = rc;
        snprintf(res.err, sizeof res.err, "cannot open backup %" PRIu64 " meta.snap (%s)", bid, tsdb_strerror(rc));
        goto done;
    }
    struct stat mst;
    if (fstat(mfd, &mst) != 0 || !S_ISREG(mst.st_mode) || mst.st_size < 0 ||
        (uint64_t)mst.st_size != res.man.meta_snap_size || res.man.meta_snap_size > (64ull << 20)) {
        close(mfd);
        res.rc = TSDB_ERR_CORRUPT;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " meta.snap size invalid or mismatch", bid);
        goto done;
    }
    uint8_t *mbuf = malloc((size_t)res.man.meta_snap_size);
    if (!mbuf) {
        close(mfd);
        res.rc = TSDB_ERR_NOMEM;
        snprintf(res.err, sizeof res.err, "out of memory reading meta.snap");
        goto done;
    }
    rc = pread_all_fd(mfd, mbuf, (size_t)res.man.meta_snap_size, 0);
    close(mfd);
    if (rc != 0 || xxh64(mbuf, (size_t)res.man.meta_snap_size, 0) != res.man.meta_snap_xxh64) {
        free(mbuf);
        res.rc = TSDB_ERR_CORRUPT;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " meta.snap checksum mismatch", bid);
        goto done;
    }

    meta_init(&res.src_meta);
    res.have_src_meta = 1;
    int mrc = meta_snapshot_decode(&res.src_meta, mbuf, (size_t)res.man.meta_snap_size);
    free(mbuf);
    if (mrc != META_OK) {
        res.rc = mrc;
        snprintf(res.err, sizeof res.err, "cannot decode backup %" PRIu64 " meta.snap (%s)", bid, meta_strerror(mrc));
        goto done;
    }
    if (!res.src_meta.initialised) {
        res.rc = META_ERR_INVALID;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " meta.snap is not initialised", bid);
        goto done;
    }
    if (memcmp(res.src_meta.uuid, res.man.cluster_uuid, 16) != 0) {
        res.rc = TSDB_ERR_CORRUPT;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " meta.snap UUID disagrees with MANIFEST", bid);
        goto done;
    }
    /* A backup taken with --volumes, or during which a volume was added, holds fewer volumes than meta.snap (which is
     * the metadata at finalize). Restore what MANIFEST holds: leave the others out of src_meta, so that placement, the
     * proposals and the RESTORE_END guard all see the same set, and say which are missing. A MANIFEST volume that
     * meta.snap does not know is damage. */
    uint32_t keep = 0;
    for (uint32_t i = 0; i < res.src_meta.nvolumes; i++) {
        struct meta_volume *sv = &res.src_meta.volumes[i];
        int found = 0;
        for (size_t j = 0; j < res.man.nvols && !found; j++)
            found = res.man.vols[j].volume == (int64_t)sv->number;
        if (!found) {
            char one[96];
            int need = snprintf(one, sizeof one, "%s%s (%" PRIu32 ")", res.nlisted ? ", " : "", sv->name, sv->number);
            size_t ll = strlen(res.left_out);
            /* a list that does not fit says how many more there are, never ends silently */
            if (need > 0 && (size_t)need < sizeof one && res.nleft == res.nlisted &&
                ll + (size_t)need + 24 < sizeof res.left_out) {
                memcpy(res.left_out + ll, one, (size_t)need + 1);
                res.nlisted++;
            }
            res.nleft++;
            free(sv->hist);
            sv->hist = NULL;
            continue;
        }
        if (keep != i)
            res.src_meta.volumes[keep] = *sv;
        keep++;
    }
    res.src_meta.nvolumes = keep;
    if (res.nlisted < res.nleft) {
        size_t ll = strlen(res.left_out);
        snprintf(res.left_out + ll, sizeof res.left_out - ll, " and %" PRIu32 " more", res.nleft - res.nlisted);
    }
    if (keep != res.man.nvols) {
        res.rc = TSDB_ERR_CORRUPT;
        snprintf(res.err, sizeof res.err, "backup %" PRIu64 " MANIFEST holds a volume that its meta.snap does not know", bid);
        goto done;
    }
    if (res.nleft) {
        fprintf(stderr, "tsdbd: restore-data: backup %" PRIu64 " does not hold volume(s) %s: left out\n", bid,
                res.left_out);
        if (req.backup_id == 0) {
            res.rc = META_ERR_INVALID;
            snprintf(res.err, sizeof res.err,
                     "the newest complete backup %" PRIu64 " does not hold volume(s) %s (taken with --volumes, or "
                     "volumes were added meanwhile): pass --id %" PRIu64 " to restore it without them, or the id of "
                     "an older backup",
                     bid, res.left_out, bid);
            goto done;
        }
    }
    res.rc = 0;

done:
    if (lock_fd >= 0)
        close(lock_fd);
    if (broot_fd >= 0)
        close(broot_fd);
    pthread_mutex_lock(&R.mu);
    verify_res_clear(&R.vr);
    R.vr = res;
    R.vr.ready = 1;
    R.worker_active = 0;
    pthread_cond_broadcast(&R.worker_cv);
    pthread_mutex_unlock(&R.mu);
    return NULL;
}

static uint64_t backup_vol_p(const struct bks_manifest *man, uint32_t vol)
{
    if (!man)
        return 0;
    for (size_t i = 0; i < man->nvols; i++)
        if (man->vols[i].volume == (int64_t)vol)
            return man->vols[i].p;
    return 0;
}

static void compute_target_redundancy(const struct meta_state *sm, const struct meta_volume *sv,
                                      const struct cluster_restore_req *req, uint8_t *red, uint8_t *ek, uint8_t *em,
                                      uint32_t *nrep)
{
    if (req->red_override == RESTORE_RED_REPLICAS) {
        *red = META_RED_REPLICAS;
        *ek = 0;
        *em = 0;
        *nrep = req->replicas ? req->replicas : sm->set.replication;
    } else if (req->red_override == RESTORE_RED_EC) {
        *red = META_RED_EC;
        *ek = req->ec_k;
        *em = req->ec_m;
        *nrep = req->replicas ? req->replicas : (uint32_t)req->ec_m + 1;
    } else if (sv->redundancy == META_RED_EC) {
        *red = META_RED_EC;
        *ek = sv->ec_k;
        *em = sv->ec_m;
        *nrep = sv->nrep ? sv->nrep : (uint32_t)sv->ec_m + 1;
    } else {
        *red = META_RED_REPLICAS;
        *ek = 0;
        *em = 0;
        *nrep = sv->nrep ? sv->nrep : sm->set.replication;
    }
    if (*nrep == 0)
        *nrep = 1;
}

static int precheck_placement(const struct meta_state *sm, const struct meta_state *src,
                              const struct cluster_restore_req *req, uint64_t now, char *err, size_t err_cap)
{
    for (uint32_t i = 0; i < src->nvolumes; i++) {
        const struct meta_volume *sv = &src->volumes[i];
        if (sv->redundancy == META_RED_REPLICAS && req->red_override == RESTORE_RED_EC) {
            snprintf(err, err_cap,
                     "restore-data refused: cannot convert replicas volume %" PRIu32
                     " (%s) to ec=%u+%u during restore (use volume convert after restore)",
                     sv->number, sv->name, (unsigned)req->ec_k, (unsigned)req->ec_m);
            return META_ERR_INVALID;
        }
        if (sv->redundancy == META_RED_EC && req->red_override == RESTORE_RED_REPLICAS) {
            snprintf(err, err_cap,
                     "restore-data refused: cannot convert EC volume %" PRIu32
                     " (%s) to replicas=%" PRIu32 " during restore (use volume convert after restore)",
                     sv->number, sv->name, req->replicas ? req->replicas : sm->set.replication);
            return META_ERR_INVALID;
        }
        uint8_t red = 0, ek = 0, em = 0;
        uint32_t nrep = 0;
        compute_target_redundancy(sm, sv, req, &red, &ek, &em, &nrep);
#ifndef TSDB_EC
        if (red == META_RED_EC) {
            snprintf(err, err_cap,
                     "restore-data refused: cannot restore EC volume %" PRIu32
                     " (%s): this build has no erasure codec (NO_EC=1)",
                     sv->number, sv->name);
            return META_ERR_INVALID;
        }
#endif
        if (nrep < 1 || nrep > META_REPLICAS_MAX) {
            snprintf(err, err_cap, "volume %" PRIu32 " (%s): invalid replica count %" PRIu32, sv->number, sv->name,
                     nrep);
            return META_ERR_INVALID;
        }
        uint32_t nodes[META_REPLICAS_MAX];
        if (cl_place_volume(nrep, now, nodes) != 0) {
            snprintf(err, err_cap, "fewer than %" PRIu32 " live members qualify for volume %" PRIu32 " (%s)", nrep,
                     sv->number, sv->name);
            return CLUSTER_ERR_FEW;
        }
        if (red == META_RED_EC) {
            uint32_t stripe[META_STRIPE_MAX], qualify = 0;
            if (cl_place_stripe((uint32_t)ek + em, now, stripe, &qualify) != 0) {
                snprintf(err, err_cap,
                         "%" PRIu32 " members qualify for ec=%u+%u stripe group of %u on volume %" PRIu32 " (%s)",
                         qualify, ek, em, ek + em, sv->number, sv->name);
                return CLUSTER_ERR_FEW;
            }
        }
    }
    return 0;
}

static int spawn_verify_worker(const struct cluster_restore_req *req, int is_resume, uint64_t conn, uint32_t reqid)
{
    pthread_mutex_lock(&R.mu);
    if (R.worker_active || R.stopping) {
        pthread_mutex_unlock(&R.mu);
        return CLUSTER_ERR_STATE;
    }
    struct verify_arg *va = calloc(1, sizeof *va);
    if (!va) {
        pthread_mutex_unlock(&R.mu);
        return CLUSTER_ERR_RETRY;
    }
    va->req = *req;
    verify_res_clear(&R.vr);
    R.worker_active = 1;
    pthread_mutex_unlock(&R.mu);

    restore_clear_job_data();
    R.state = RESTORE_ST_VERIFYING;
    R.resuming = is_resume;
    R.req = *req;
    R.reply_conn = conn;
    R.reply_reqid = reqid;
    R.err_code = 0;
    R.err[0] = '\0';
    R.last_prop_ns = 0;
    R.commit_stalls = 0;

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    if (pthread_create(&th, &attr, verify_worker, va) != 0) {
        pthread_attr_destroy(&attr);
        free(va);
        pthread_mutex_lock(&R.mu);
        R.worker_active = 0;
        pthread_mutex_unlock(&R.mu);
        R.state = is_resume ? RESTORE_ST_INSTALLING : RESTORE_ST_IDLE;
        R.resuming = 0;
        R.reply_conn = 0;
        R.reply_reqid = 0;
        return CLUSTER_ERR_STATE;
    }
    pthread_attr_destroy(&attr);
    return 0;
}

void restore_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    struct cluster_restore_req req;
    if (cluster_restore_decode(body, n, &req) != 0 || req.flags != 0) {
        static const char msg[] = "restore-data: malformed request body";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    if (req.red_override > RESTORE_RED_EC) {
        static const char msg[] = "restore-data: invalid redundancy override";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    if (req.red_override == RESTORE_RED_REPLICAS && req.replicas > META_REPLICAS_MAX) {
        static const char msg[] = "restore-data: replica count out of range";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    if (req.red_override == RESTORE_RED_EC &&
        (req.ec_k < 1 || req.ec_k > META_EC_K_MAX || req.ec_m < 1 || req.ec_m > META_EC_M_MAX ||
         (req.replicas != 0 && req.replicas != (uint32_t)req.ec_m + 1))) {
        static const char msg[] = "restore-data: invalid EC geometry";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }

    const struct meta_state *sm = cl_meta();
    if (!sm || !sm->initialised || sm->mode != META_MODE_REPLICATED) {
        static const char msg[] = "restore-data: cluster must be initialised in replicated mode";
        cl_admin_reply(conn, reqid, CLUSTER_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    if (sm->prepared_node != 0) {
        static const char msg[] = "restore-data refused: a node join (NODE_PREPARE) is in progress";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    if (sm->backup_id != 0) {
        static const char msg[] = "restore-data refused: a backup is currently running";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
        return;
    }

    /* Idempotent resume on a newly elected Raft leader that lacks local <state_dir>/RESTORE while restore_active == 1. */
    if (sm->restore_active) {
        if (R.state == RESTORE_ST_VERIFYING || R.state == RESTORE_ST_COMMITTING || R.state == RESTORE_ST_FINISHING ||
            (R.state == RESTORE_ST_INSTALLING && R.have_src_meta)) {
            static const char msg[] = "restore-data refused: restore is already active on this leader";
            cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
            return;
        }
        if ((req.has_uuid && memcmp(req.cluster_uuid, sm->restored_from_uuid, 16) != 0) ||
            (req.backup_id != 0 && req.backup_id != sm->restored_from_id)) {
            static const char msg[] =
                "restore-data refused: active restore targets a different source cluster UUID or backup id";
            cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
            return;
        }
        req.has_uuid = 1;
        memcpy(req.cluster_uuid, sm->restored_from_uuid, 16);
        req.backup_id = sm->restored_from_id;
        int src = spawn_verify_worker(&req, 1, conn, reqid);
        if (src != 0) {
            static const char msg[] = "restore-data: cannot start resume verification worker";
            cl_admin_reply(conn, reqid, src, msg, sizeof msg - 1);
        }
        return;
    }

    if (sm->nvolumes > 0) {
        static const char msg[] = "restore-data refused: cluster is not empty (must have 0 volumes)";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    if (sm->restored_from_id != 0) {
        static const char msg[] = "restore-data refused: cluster was already restored";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
        return;
    }
    if (R.state == RESTORE_ST_VERIFYING || R.state == RESTORE_ST_COMMITTING || R.state == RESTORE_ST_INSTALLING ||
        R.state == RESTORE_ST_FINISHING) {
        static const char msg[] = "restore-data refused: a restore is already in progress";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
        return;
    }

    int src = spawn_verify_worker(&req, 0, conn, reqid);
    if (src != 0) {
        static const char msg[] = "restore-data: cannot start verification worker";
        cl_admin_reply(conn, reqid, src, msg, sizeof msg - 1);
    }
}

static void sync_vols_from_meta(const struct meta_state *sm)
{
    if (!sm)
        return;
    if (R.nvols == sm->nvolumes && R.vols) {
        for (uint32_t i = 0; i < sm->nvolumes; i++) {
            const struct meta_volume *v = &sm->volumes[i];
            if (R.vols[i].number == v->number) {
                snprintf(R.vols[i].name, sizeof R.vols[i].name, "%s", v->name);
                R.vols[i].leader = v->nrep ? v->rep[0].node : 0;
                R.vols[i].rid = v->nrep ? v->rep[0].rid : 0;
            }
        }
        return;
    }
    if (sm->nvolumes == 0)
        return;
    struct restore_vol_job *nv = calloc(sm->nvolumes, sizeof *nv);
    if (!nv)
        return;
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        nv[i].number = v->number;
        snprintf(nv[i].name, sizeof nv[i].name, "%s", v->name);
        nv[i].leader = v->nrep ? v->rep[0].node : 0;
        nv[i].rid = v->nrep ? v->rep[0].rid : 0;
        nv[i].p = R.have_man ? backup_vol_p(&R.man, v->number) : 0;
        for (uint32_t k = 0; k < R.nvols; k++) {
            if (R.vols[k].number == v->number) {
                nv[i].vstate = R.vols[k].vstate;
                nv[i].err = R.vols[k].err;
                nv[i].last_send_ns = R.vols[k].last_send_ns;
                nv[i].last_send_inc = R.vols[k].last_send_inc;
                nv[i].installed_ack = R.vols[k].installed_ack;
                nv[i].unavail_tries = R.vols[k].unavail_tries;
                if (!nv[i].p)
                    nv[i].p = R.vols[k].p;
                break;
            }
        }
    }
    free(R.vols);
    R.vols = nv;
    R.nvols = sm->nvolumes;
}

void restore_status_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    (void)body;
    if (n != 0) {
        static const char msg[] = "restore status: unexpected body";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
        return;
    }
    const struct meta_state *sm = cl_meta();
    uint8_t st = R.state;
    uint8_t fu[16];
    uint64_t bid = R.backup_id;
    memcpy(fu, R.from_uuid, 16);
    if (sm && sm->restored_from_id != 0) {
        memcpy(fu, sm->restored_from_uuid, 16);
        bid = sm->restored_from_id;
        if (!sm->restore_active && st != RESTORE_ST_FAILED)
            st = RESTORE_ST_DONE;
        else if (sm->restore_active && st == RESTORE_ST_IDLE)
            st = RESTORE_ST_INSTALLING;
    }
    if (sm && sm->nvolumes > 0 && st != RESTORE_ST_VERIFYING && st != RESTORE_ST_IDLE)
        sync_vols_from_meta(sm);

    size_t elen = strlen(R.err);
    size_t cap = 1 + 16 + 8 + 4 + 2 + elen + 4;
    for (uint32_t i = 0; i < R.nvols; i++)
        cap += 4 + 2 + strlen(R.vols[i].name) + 4 + 1 + 8 + 4;
    uint8_t *out = calloc(1, cap);
    if (!out) {
        cl_admin_reply(conn, reqid, CLUSTER_ERR_RETRY, NULL, 0);
        return;
    }
    size_t o = 0;
    out[o++] = st;
    memcpy(out + o, fu, 16), o += 16;
    w64(out + o, bid), o += 8;
    w32(out + o, (uint32_t)R.err_code), o += 4;
    w16(out + o, (uint16_t)elen), o += 2;
    if (elen)
        memcpy(out + o, R.err, elen), o += elen;
    w32(out + o, R.nvols), o += 4;
    for (uint32_t i = 0; i < R.nvols; i++) {
        const struct restore_vol_job *v = &R.vols[i];
        uint16_t nl = (uint16_t)strlen(v->name);
        w32(out + o, v->number), o += 4;
        w16(out + o, nl), o += 2;
        if (nl)
            memcpy(out + o, v->name, nl), o += nl;
        w32(out + o, v->leader), o += 4;
        out[o++] = (st == RESTORE_ST_DONE && v->vstate != RESTORE_VOL_FAILED) ? RESTORE_VOL_READY : v->vstate;
        w64(out + o, v->p), o += 8;
        w32(out + o, (uint32_t)v->err), o += 4;
    }
    cl_admin_reply(conn, reqid, 0, out, o);
    free(out);
}

static void fail_restore(int32_t rc, const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(R.err, sizeof R.err, fmt, ap);
    va_end(ap);
    R.err_code = rc;
    R.state = RESTORE_ST_FAILED;
    cl_say("restore-data failed: %s", R.err);
}

static int propose_next_committing_step(const struct meta_state *sm, uint64_t now)
{
    if (!R.have_src_meta)
        return 1; /* nothing left to commit (resumed after failover) */
    const struct meta_state *src = &R.src_meta;

    /* Step A: import users (new cluster's existing users win any username clash). */
    struct meta_entry e;
    meta_entry_init(&e);
    size_t batch_bytes = 0;
    for (uint32_t i = 0; i < src->nusers && e.nops < 16 && batch_bytes < (1u << 20); i++) {
        const struct meta_user *u = &src->users[i];
        if (meta_user(sm, u->name) != NULL)
            continue;
        meta_op_user_put(&e, u->name, 0, u->blob, u->len);
        batch_bytes += u->len + strlen(u->name) + 32;
    }
    if (e.nops > 0) {
        if (cl_propose(&e) == 0)
            R.last_prop_ns = now;
        meta_entry_free(&e);
        return 0;
    }
    meta_entry_free(&e);

    /* Step B: restore volumes one at a time so placement spreads leaders evenly across Cluster B. */
    for (uint32_t i = 0; i < src->nvolumes; i++) {
        const struct meta_volume *sv = &src->volumes[i];
        if (meta_volume(sm, sv->number) != NULL)
            continue;
        struct meta_volume_add a;
        memset(&a, 0, sizeof a);
        a.number = sv->number;
        snprintf(a.name, sizeof a.name, "%s", sv->name);
        tsdb_random(a.uuid, sizeof a.uuid);
        a.kind = META_VOL_REPLICATED;
        uint8_t red = 0, ek = 0, em = 0;
        uint32_t nrep = 0;
        compute_target_redundancy(sm, sv, &R.req, &red, &ek, &em, &nrep);
        if (cl_place_volume(nrep, now, a.nodes) != 0) {
            fail_restore(CLUSTER_ERR_FEW, "cannot place %" PRIu32 " replicas for volume %" PRIu32 " (%s)", nrep,
                         sv->number, sv->name);
            return -1;
        }
        if (red == META_RED_EC) {
            uint32_t qualify = 0;
            if (cl_place_stripe((uint32_t)ek + em, now, a.stripe, &qualify) != 0) {
                fail_restore(CLUSTER_ERR_FEW, "cannot place ec=%u+%u stripe group for volume %" PRIu32 " (%s)", ek, em,
                             sv->number, sv->name);
                return -1;
            }
            a.redundancy = META_RED_EC;
            a.ec_k = ek;
            a.ec_m = em;
            a.nstripe = (uint32_t)ek + em;
        }
        a.n = nrep;
        a.min_isr = meta_volume_min_isr(a.redundancy, a.ec_m, a.n, sm->set.min_isr);
        for (uint32_t k = 0; k < a.n; k++) {
            int dup;
            do {
                tsdb_random(&a.rid[k], sizeof a.rid[k]);
                dup = !a.rid[k];
                for (uint32_t j = 0; j < k; j++)
                    dup |= a.rid[j] == a.rid[k];
            } while (dup);
        }
        meta_entry_init(&e);
        meta_op_volume_restore(&e, &a);
        if (cl_propose(&e) == 0)
            R.last_prop_ns = now;
        meta_entry_free(&e);
        return 0;
    }

    /* Step C: import name slots (contiguous runs whose home exists and slot is currently unassigned). */
    meta_entry_init(&e);
    uint32_t s = 0;
    while (s < META_SLOTS && e.nops < META_OPS_MAX / 2) {
        uint32_t home = src->slot_home ? src->slot_home[s] : META_NONE;
        if (home == META_NONE || !meta_volume(sm, home) || (sm->slot_home && sm->slot_home[s] != META_NONE)) {
            s++;
            continue;
        }
        uint32_t first = s;
        while (s < META_SLOTS && src->slot_home[s] == home && (!sm->slot_home || sm->slot_home[s] == META_NONE))
            s++;
        meta_op_slot_home(&e, first, s - first, home);
    }
    if (e.nops > 0) {
        if (cl_propose(&e) == 0)
            R.last_prop_ns = now;
        meta_entry_free(&e);
        return 0;
    }
    meta_entry_free(&e);
    return 1; /* all users, volumes, and name slots committed! */
}

static uint64_t commit_progress_sig(const struct meta_state *sm)
{
    uint32_t assigned = 0;
    if (sm->slot_home) {
        for (uint32_t s = 0; s < META_SLOTS; s++)
            if (sm->slot_home[s] != META_NONE)
                assigned++;
    }
    uint64_t v[4] = {sm->restore_active, sm->nusers, sm->nvolumes, assigned};
    return xxh64(v, sizeof v, 0);
}

#define RESTORE_COMMIT_STALL_LIMIT 20u

void restore_duty(uint64_t now)
{
    if (!cl_leading()) {
        if (R.reply_conn) {
            const char *lp = cl_leader_peer();
            cl_admin_reply(R.reply_conn, R.reply_reqid, CLUSTER_ERR_NOTLEADER, lp, strlen(lp));
            R.reply_conn = 0;
            R.reply_reqid = 0;
        }
        if (R.state != RESTORE_ST_IDLE && R.state != RESTORE_ST_DONE && R.state != RESTORE_ST_FAILED) {
            restore_clear_job_data();
            R.state = RESTORE_ST_IDLE;
            R.resuming = 0;
        }
        return;
    }

    const struct meta_state *sm = cl_meta();
    if (!sm || !sm->initialised)
        return;

    /* 1. Pick up completed offline verify worker (initial or resume). */
    if (R.state == RESTORE_ST_VERIFYING) {
        struct verify_res vr;
        int ready = 0;
        pthread_mutex_lock(&R.mu);
        if (R.vr.ready) {
            vr = R.vr;
            memset(&R.vr, 0, sizeof R.vr);
            ready = 1;
        }
        pthread_mutex_unlock(&R.mu);
        if (!ready)
            return;

        uint64_t conn = R.reply_conn;
        uint32_t reqid = R.reply_reqid;
        int is_resume = R.resuming;
        R.reply_conn = 0;
        R.reply_reqid = 0;
        R.resuming = 0;

        if (vr.rc != 0) {
            if (conn)
                cl_admin_reply(conn, reqid, vr.rc, vr.err, strlen(vr.err));
            if (is_resume) {
                if (conn)
                    R.state = sm->restore_active ? RESTORE_ST_INSTALLING : RESTORE_ST_IDLE;
                else
                    fail_restore(vr.rc, "resume backup reload failed: %s", vr.err);
            } else {
                R.state = RESTORE_ST_IDLE;
            }
            verify_res_clear(&vr);
            return;
        }

        if (is_resume) {
            if (!sm->restore_active || sm->backup_id || sm->prepared_node != 0 ||
                vr.backup_id != sm->restored_from_id ||
                memcmp(vr.src_meta.uuid, sm->restored_from_uuid, 16) != 0) {
                static const char msg[] =
                    "restore-data resume refused: cluster state or backup identity no longer matches active restore";
                if (conn)
                    cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
                verify_res_clear(&vr);
                R.state = sm->restore_active ? RESTORE_ST_INSTALLING : RESTORE_ST_IDLE;
                return;
            }
            R.man = vr.man;
            R.have_man = 1;
            R.src_meta = vr.src_meta;
            R.have_src_meta = 1;
            R.backup_id = vr.backup_id;
            memcpy(R.from_uuid, R.src_meta.uuid, 16);
            restore_persist_save(&R.req, R.from_uuid, R.backup_id);

            R.state = RESTORE_ST_COMMITTING;
            R.last_prop_ns = 0;
            R.commit_sig = commit_progress_sig(sm);
            R.commit_stalls = 0;

            char hex[33], reply[256];
            bks_hex_encode(R.from_uuid, 16, hex);
            int rl = snprintf(reply, sizeof reply, "restore resumed: backup %" PRIu64 " from %s (%" PRIu32 " volume(s))",
                              R.backup_id, hex, R.src_meta.nvolumes);
            cl_say("%s", reply);
            if (conn)
                cl_admin_reply(conn, reqid, 0, reply, rl > 0 ? (size_t)rl : 0);
            return;
        }

        if (sm->nvolumes > 0 || sm->restore_active || sm->backup_id || sm->restored_from_id ||
            sm->prepared_node != 0) {
            static const char msg[] = "restore-data refused: cluster state changed while verifying backup";
            if (conn)
                cl_admin_reply(conn, reqid, META_ERR_STATE, msg, sizeof msg - 1);
            verify_res_clear(&vr);
            R.state = RESTORE_ST_IDLE;
            return;
        }
        if (memcmp(vr.src_meta.uuid, sm->uuid, 16) == 0) {
            static const char msg[] =
                "restore-data refused: backup cluster UUID matches this cluster (restore into a newly initialised cluster)";
            if (conn)
                cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, sizeof msg - 1);
            verify_res_clear(&vr);
            R.state = RESTORE_ST_IDLE;
            return;
        }
        char perr[256] = "";
        int prc = precheck_placement(sm, &vr.src_meta, &R.req, now, perr, sizeof perr);
        if (prc != 0) {
            if (conn)
                cl_admin_reply(conn, reqid, prc, perr, strlen(perr));
            verify_res_clear(&vr);
            R.state = RESTORE_ST_IDLE;
            return;
        }

        R.man = vr.man;
        R.have_man = 1;
        R.src_meta = vr.src_meta;
        R.have_src_meta = 1;
        R.backup_id = vr.backup_id;
        memcpy(R.from_uuid, R.src_meta.uuid, 16);

        restore_persist_save(&R.req, R.from_uuid, R.backup_id);

        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_restore_begin(&e, R.from_uuid, R.backup_id, R.src_meta.next_volume);
        int prop_rc = cl_propose(&e);
        meta_entry_free(&e);
        if (prop_rc != 0) {
            static const char msg[] = "restore-data: failed to propose RESTORE_BEGIN; retry";
            if (conn)
                cl_admin_reply(conn, reqid, CLUSTER_ERR_RETRY, msg, sizeof msg - 1);
            restore_clear_job_data();
            R.state = RESTORE_ST_IDLE;
            return;
        }
        R.state = RESTORE_ST_COMMITTING;
        R.last_prop_ns = now;
        R.commit_sig = commit_progress_sig(sm);
        R.commit_stalls = 0;

        char hex[33], reply[512];
        bks_hex_encode(R.from_uuid, 16, hex);
        int rl = snprintf(reply, sizeof reply, "restore started: backup %" PRIu64 " from %s (%" PRIu32 " volume(s))",
                          R.backup_id, hex, R.src_meta.nvolumes);
        if (rl > 0 && (size_t)rl < sizeof reply && vr.nleft)
            rl += snprintf(reply + rl, sizeof reply - (size_t)rl, "; left out, the backup does not hold: %s", vr.left_out);
        cl_say("%s", reply);
        if (conn)
            cl_admin_reply(conn, reqid, 0, reply, rl > 0 ? (size_t)rl : 0);
        return;
    }

    /* 2. Resume after Raft leader restart/failover while sm->restore_active == 1. */
    if (R.state == RESTORE_ST_IDLE && sm->restore_active) {
        struct cluster_restore_req saved_req;
        uint8_t puuid[16];
        uint64_t pid = 0;
        if (restore_persist_load(&saved_req, puuid, &pid) == 0 && pid == sm->restored_from_id &&
            memcmp(puuid, sm->restored_from_uuid, 16) == 0) {
            saved_req.backup_id = pid; /* the active restore's backup, never "the newest" (it may have left volumes out) */
#ifdef TSDB_TEST_HOOKS
            if (restore_mutant_get() == RESTORE_MUT_RESUMENEWEST)
                saved_req.backup_id = 0;
#endif
            if (spawn_verify_worker(&saved_req, 1, 0, 0) == 0) {
                cl_say("reloading backup %" PRIu64 " to resume active restore from local RESTORE state", pid);
                return;
            }
        }
        /* Newly elected leader without local RESTORE: wait in INSTALLING (with have_src_meta=0 so RESTORE_END
         * can NEVER be proposed prematurely) until an operator re-runs restore-data with --from DIR. */
        memset(&R.req, 0, sizeof R.req);
        memcpy(R.from_uuid, sm->restored_from_uuid, 16);
        R.backup_id = sm->restored_from_id;
        R.state = RESTORE_ST_INSTALLING;
        sync_vols_from_meta(sm);
        cl_say("active restore of backup %" PRIu64 " awaiting resume (no local RESTORE state on this leader; "
               "re-run restore-data --from DIR)", R.backup_id);
        return;
    }

    /* 3. Committing phase: RESTORE_BEGIN -> users -> volumes -> slots (idempotent across failover/restart). */
    if (R.state == RESTORE_ST_COMMITTING) {
        uint64_t sig = commit_progress_sig(sm);
        if (sig != R.commit_sig) {
            R.commit_sig = sig;
            R.commit_stalls = 0;
        }
        if (!sm->restore_active) {
            /* Wait for RESTORE_BEGIN to commit; re-propose if dropped after timeout. */
            if (R.last_prop_ns && now - R.last_prop_ns >= RESTORE_PROPOSE_RETRY_NS) {
                if (++R.commit_stalls > RESTORE_COMMIT_STALL_LIMIT) {
                    fail_restore(META_ERR_STATE, "RESTORE_BEGIN did not commit after %u attempts", R.commit_stalls);
                    return;
                }
                struct meta_entry e;
                meta_entry_init(&e);
                meta_op_restore_begin(&e, R.from_uuid, R.backup_id, R.src_meta.next_volume);
                if (cl_propose(&e) == 0)
                    R.last_prop_ns = now;
                meta_entry_free(&e);
            }
            return;
        }
        if (R.last_prop_ns && now - R.last_prop_ns < 200ull * 1000000ull) {
            /* Wait briefly for our previous proposal to apply; we also advance immediately once applied
             * because restore_on_applied clears R.last_prop_ns. */
            return;
        }
        int step_rc = propose_next_committing_step(sm, now);
        if (step_rc == 0) {
            if (++R.commit_stalls > RESTORE_COMMIT_STALL_LIMIT) {
                fail_restore(META_ERR_STATE, "restore metadata commit made no progress after %u consecutive proposals",
                             R.commit_stalls);
                return;
            }
        } else if (step_rc > 0) {
            sync_vols_from_meta(sm);
            R.state = RESTORE_ST_INSTALLING;
        }
        return;
    }

    /* 4. Installing phase: dispatch CL_VOLCMD_RESTORE to each volume's rep[0] until all are installed & leading. */
    if (R.state == RESTORE_ST_INSTALLING) {
        if (!sm->restore_active) {
            restore_persist_clear();
            R.state = RESTORE_ST_DONE;
            return;
        }
        sync_vols_from_meta(sm);
        for (uint32_t i = 0; i < sm->nvolumes && i < R.nvols; i++) {
            const struct meta_volume *v = &sm->volumes[i];
            struct restore_vol_job *vj = &R.vols[i];
            if (vj->vstate == RESTORE_VOL_FAILED)
                return; /* fatal error already recorded */
            uint32_t rep0 = v->nrep ? v->rep[0].node : 0;
            uint64_t rid0 = v->nrep ? v->rep[0].rid : 0;
            vj->leader = rep0;
            vj->rid = rid0;

            if (v->nrep && v->rep[0].open_gen >= 1) {
                int role = cl_vol_role(rep0, v->number, now);
                int health = cl_vol_health(rep0, v->number, now, NULL);
                if (role == CL_ROLE_OWNER && health == CL_HEALTH_OK) {
                    if (vj->vstate != RESTORE_VOL_READY) {
                        vj->vstate = RESTORE_VOL_READY;
                        cl_say("restore volume %" PRIu32 " (%s): ready (leading epoch 1 on node %" PRIu32 ")",
                               v->number, v->name, rep0);
                    }
                    continue;
                }
                if (health == CL_HEALTH_LOCAL_FAULT) {
                    vj->vstate = RESTORE_VOL_FAILED;
                    vj->err = TSDB_ERR_CORRUPT;
                    fail_restore(TSDB_ERR_CORRUPT,
                                 "volume %" PRIu32 " (%s) failed to open after restore on node %" PRIu32,
                                 v->number, v->name, rep0);
                    return;
                }
                vj->vstate = RESTORE_VOL_OPENING;
                continue;
            }

            /* rep[0] has open_gen == 0: needs CL_VOLCMD_RESTORE dispatch (and retry on restart or timeout). */
            if (!R.req.dir[0] || !rep0 || !cl_heard_fresh(rep0, now))
                continue;
            uint64_t inc = cl_member_incarnation(rep0);
            int need_send = !vj->last_send_ns || (inc && inc != vj->last_send_inc) ||
                            (!vj->installed_ack && now - vj->last_send_ns >= RESTORE_DISPATCH_RETRY_NS);
            if (need_send) {
                struct cluster_volcmd cmd;
                memset(&cmd, 0, sizeof cmd);
                cmd.kind = CL_VOLCMD_RESTORE;
                cmd.volume = v->number;
                cmd.epoch = R.backup_id;
                cmd.node = rep0;
                cmd.arg = rid0;
                memcpy(cmd.restore_uuid, R.from_uuid, 16);
                snprintf(cmd.restore_dir, sizeof cmd.restore_dir, "%s", R.req.dir);
                if (cl_volcmd_send(rep0, &cmd) == 0) {
                    vj->vstate = RESTORE_VOL_INSTALLING;
                    vj->last_send_ns = now;
                    vj->last_send_inc = inc;
                    vj->installed_ack = 0;
                    cl_say("restore volume %" PRIu32 " (%s): dispatched install to node %" PRIu32 " (backup %" PRIu64 ")",
                           v->number, v->name, rep0, R.backup_id);
                }
            }
        }
        /* Guard RESTORE_END: NEVER finish unless we hold decoded src_meta AND every volume from meta.snap
         * is present in sm and confirmed ready (never blindly commit RESTORE_END on 0 == 0 after failover!). */
        if (!R.have_src_meta)
            return;
        int all_ready = 1;
        for (uint32_t i = 0; i < R.src_meta.nvolumes; i++) {
            uint32_t want_num = R.src_meta.volumes[i].number;
            int found_ready = 0;
            for (uint32_t j = 0; j < R.nvols && j < sm->nvolumes; j++) {
                if (R.vols[j].number == want_num && R.vols[j].vstate == RESTORE_VOL_READY) {
                    found_ready = 1;
                    break;
                }
            }
            if (!found_ready) {
                all_ready = 0;
                break;
            }
        }
        if (all_ready) {
            R.state = RESTORE_ST_FINISHING;
            R.last_prop_ns = 0;
        } else {
            return;
        }
    }

    /* 5. Finishing phase: propose META_OP_RESTORE_END (and wait for sm->restore_active == 0). */
    if (R.state == RESTORE_ST_FINISHING) {
        if (!sm->restore_active) {
            restore_persist_clear();
            R.state = RESTORE_ST_DONE;
            cl_say("restore-data complete: backup %" PRIu64 " (%" PRIu32 " volume(s))", R.backup_id, sm->nvolumes);
            return;
        }
        if (!R.last_prop_ns || now - R.last_prop_ns >= RESTORE_PROPOSE_RETRY_NS) {
            struct meta_entry e;
            meta_entry_init(&e);
            meta_op_restore_end(&e);
#ifdef TSDB_TEST_HOOKS
            if (restore_mutant_get() == RESTORE_MUT_NOGCSUSPEND) {
                cl_say("MUTANT: restorenogcsuspend: clearing gc_suspended on %" PRIu32 " restored volume(s)",
                       sm->nvolumes);
                for (uint32_t i = 0; i < sm->nvolumes; i++)
                    meta_op_gc_resume(&e, sm->volumes[i].number);
            }
#endif
            if (cl_propose(&e) == 0)
                R.last_prop_ns = now;
            meta_entry_free(&e);
        }
    }
}

void restore_on_vmsg(uint32_t from, const struct cluster_vmsg *m)
{
    if (!m || m->kind != CL_VMSG_RESTORE_DONE)
        return;
    if (R.state != RESTORE_ST_INSTALLING)
        return;
    for (uint32_t i = 0; i < R.nvols; i++) {
        struct restore_vol_job *vj = &R.vols[i];
        if (vj->number != m->volume || vj->leader != from || (vj->rid && m->rid && vj->rid != m->rid))
            continue;
        int32_t rc = (int32_t)m->start;
        if (rc == 0) {
            vj->installed_ack = 1;
            if (vj->vstate == RESTORE_VOL_PENDING || vj->vstate == RESTORE_VOL_INSTALLING)
                vj->vstate = RESTORE_VOL_OPENING;
        } else if (rc == TSDB_ERR_UNAVAILABLE && ++vj->unavail_tries < RESTORE_INSTALL_TRIES) {
            /* nothing was installed and nothing is wrong with the backup: restore_duty dispatches it again after
             * RESTORE_DISPATCH_RETRY_NS */
            vj->last_send_ns = cl_now_ns();
            cl_say("restore volume %" PRIu32 " (%s): node %" PRIu32 " cannot install it now (attempt %" PRIu32
                   " of %u); again in %u s",
                   vj->number, vj->name, from, vj->unavail_tries, RESTORE_INSTALL_TRIES,
                   (unsigned)(RESTORE_DISPATCH_RETRY_NS / 1000000000ull));
        } else {
            vj->vstate = RESTORE_VOL_FAILED;
            vj->err = rc;
            fail_restore(rc, "volume %" PRIu32 " (%s) install failed on node %" PRIu32 ": %s", vj->number, vj->name,
                         from, tsdb_strerror(rc));
        }
        break;
    }
}

void restore_on_applied(const struct meta_state *sm, uint8_t prev_restore_active)
{
    if (R.state == RESTORE_ST_COMMITTING || R.state == RESTORE_ST_FINISHING)
        R.last_prop_ns = 0; /* let restore_duty immediately advance on the next tick */
    if (prev_restore_active && !sm->restore_active && sm->restored_from_id != 0) {
        restore_persist_clear();
        if (R.state == RESTORE_ST_FINISHING || R.state == RESTORE_ST_INSTALLING)
            R.state = RESTORE_ST_DONE;
#ifdef TSDB_TEST_HOOKS
        if (restore_mutant_get() == RESTORE_MUT_KEEPUUID) {
            cl_say("MUTANT: restorekeepuuid: overwriting cluster UUID with source cluster UUID");
            cl_set_uuid_mutant(sm->restored_from_uuid);
        }
#endif
    }
}

void restore_stop(void)
{
    pthread_mutex_lock(&R.mu);
    R.stopping = 1;
    while (R.worker_active)
        pthread_cond_wait(&R.worker_cv, &R.mu);
    verify_res_clear(&R.vr);
    R.stopping = 0;
    pthread_mutex_unlock(&R.mu);
    restore_clear_job_data();
    R.state = RESTORE_ST_IDLE;
    R.resuming = 0;
    R.commit_stalls = 0;
    R.commit_sig = 0;
    R.reply_conn = 0;
    R.reply_reqid = 0;
}
