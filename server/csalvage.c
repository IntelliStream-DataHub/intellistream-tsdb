/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Live volume salvage from backup (server/csalvage.h; v0.11.0 P3 `p3-salvage`).
 */
#define _GNU_SOURCE
#include "csalvage.h"
#include "chunkpeer.h"
#include "meta.h"
#include "../src/bkrenc.h"
#include "../src/bkstore.h"
#include "../src/chunk.h"
#include "../src/compat.h"
#include "../src/internal.h"
#include "../src/tier.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef TSDB_EC

static bool backup_dir_ok(const char *s)
{
    if (!s || !s[0])
        return false;
    size_t len = strlen(s);
    if (len >= META_BACKUP_DIR_MAX)
        return false;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c < 0x20 || c == 0x7f)
            return false;
    }
    size_t i = 0;
    while (i < len) {
        while (i < len && s[i] == '/')
            i++;
        size_t start = i;
        while (i < len && s[i] != '/')
            i++;
        if (i - start == 2 && s[start] == '.' && s[start + 1] == '.')
            return false;
    }
    return true;
}

/* Resolves `<target_dir>` + `cluster_uuid` step-by-step with `O_NOFOLLOW`, returning `<root_fd>` and path. */
static int open_backup_root_nofollow(const char *target_dir, const uint8_t cluster_uuid[16], char out[PATH_MAX],
                                     int *root_fd_out)
{
    *root_fd_out = -1;
    out[0] = '\0';
    int base_fd = open(target_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (base_fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;

    char hex[33];
    bks_hex_encode(cluster_uuid, 16, hex);
    int rfd = openat(base_fd, hex, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (rfd >= 0) {
        close(base_fd);
        if ((size_t)snprintf(out, PATH_MAX, "%s/%s", target_dir, hex) >= PATH_MAX) {
            close(rfd);
            return TSDB_ERR_INVALID;
        }
        *root_fd_out = rfd;
        return 0;
    }
    int err = errno;
    if (err == ELOOP || err == ENOTDIR) {
        close(base_fd);
        return TSDB_ERR_CORRUPT;
    }
    /* Support passing `<target_dir>/<uuid>` directly when `TARGET` lives right inside `target_dir`. */
    struct stat st;
    if (fstatat(base_fd, BKS_TARGET_FILE, &st, AT_SYMLINK_NOFOLLOW) == 0 && S_ISREG(st.st_mode)) {
        if ((size_t)snprintf(out, PATH_MAX, "%s", target_dir) >= PATH_MAX) {
            close(base_fd);
            return TSDB_ERR_INVALID;
        }
        *root_fd_out = base_fd;
        return 0;
    }
    close(base_fd);
    return err == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
}

/* Acquires shared flock (LOCK_SH) on `<root_fd>/LOCK` using O_NOFOLLOW + S_ISREG.
 * Tolerates read-only mounts where `LOCK` does not yet exist. */
static int acquire_bks_lock_sh(int root_fd, int *lock_fd_out)
{
    *lock_fd_out = -1;
    int fd = openat(root_fd, BKS_LOCK_FILE, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        if (errno == ELOOP)
            return TSDB_ERR_CORRUPT;
        if (errno != ENOENT)
            return TSDB_ERR_IO;
        fd = openat(root_fd, BKS_LOCK_FILE, O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0644);
        if (fd < 0) {
            if (errno == EROFS || errno == EACCES)
                return 0;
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

/* Streaming xxh64 (seed 0; matches xxh64(data, len, 0)) for bounded-memory manifest verification. */
#define CSALV_P1 11400714785074694791ULL
#define CSALV_P2 14029467366897019727ULL
#define CSALV_P3 1609587929392839161ULL
#define CSALV_P4 9650029242287828579ULL
#define CSALV_P5 2870177450012600261ULL

typedef struct csalv_xs {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
} csalv_xs;

static inline uint32_t csalv_get32(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, sizeof v);
    return v;
}
static inline uint64_t csalv_get64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, sizeof v);
    return v;
}
static inline uint64_t csalv_rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
static inline uint64_t csalv_xround(uint64_t acc, uint64_t in) { return csalv_rotl64(acc + in * CSALV_P2, 31) * CSALV_P1; }
static inline uint64_t csalv_xmerge(uint64_t acc, uint64_t v) { return (acc ^ csalv_xround(0, v)) * CSALV_P1 + CSALV_P4; }

static void csalv_xs_init(csalv_xs *s)
{
    memset(s, 0, sizeof *s);
    s->v[0] = CSALV_P1 + CSALV_P2;
    s->v[1] = CSALV_P2;
    s->v[2] = 0;
    s->v[3] = 0 - CSALV_P1;
}

static void csalv_xs_stripe(csalv_xs *s, const uint8_t *p)
{
    for (int i = 0; i < 4; i++)
        s->v[i] = csalv_xround(s->v[i], csalv_get64(p + 8 * i));
}

static void csalv_xs_update(csalv_xs *s, const void *data, size_t len)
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
        csalv_xs_stripe(s, s->buf);
        s->nbuf = 0;
    }
    for (; end - p >= 32; p += 32)
        csalv_xs_stripe(s, p);
    memcpy(s->buf, p, (size_t)(end - p));
    s->nbuf = (size_t)(end - p);
}

static uint64_t csalv_xs_digest(const csalv_xs *s)
{
    uint64_t h;
    if (s->total >= 32) {
        h = csalv_rotl64(s->v[0], 1) + csalv_rotl64(s->v[1], 7) + csalv_rotl64(s->v[2], 12) + csalv_rotl64(s->v[3], 18);
        for (int i = 0; i < 4; i++)
            h = csalv_xmerge(h, s->v[i]);
    } else {
        h = CSALV_P5;
    }
    h += s->total;
    const uint8_t *p = s->buf, *end = p + s->nbuf;
    for (; p + 8 <= end; p += 8)
        h = csalv_rotl64(h ^ csalv_xround(0, csalv_get64(p)), 27) * CSALV_P1 + CSALV_P4;
    if (p + 4 <= end) {
        h = csalv_rotl64(h ^ ((uint64_t)csalv_get32(p) * CSALV_P1), 23) * CSALV_P2 + CSALV_P3;
        p += 4;
    }
    for (; p < end; p++)
        h = csalv_rotl64(h ^ (*p * CSALV_P5), 11) * CSALV_P1;
    h ^= h >> 33;
    h *= CSALV_P2;
    h ^= h >> 29;
    h *= CSALV_P3;
    h ^= h >> 32;
    return h;
}

/* Verifies `backups/<bid>/v<vol>.<xxh64>.man` step-by-step with O_NOFOLLOW + S_ISREG + exact size & streaming xxh64. */
static int verify_vol_man_file(int root_fd, uint64_t bid, uint32_t vol, uint64_t want_size, uint64_t want_xxh)
{
    int bfd = openat(root_fd, "backups", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (bfd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char bname[32];
    snprintf(bname, sizeof bname, "%" PRIu64, bid);
    int bkfd = openat(bfd, bname, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(bfd);
    if (bkfd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    char vname[BKS_VOL_MAN_NAME_MAX];
    (void)bks_vol_man_name((int64_t)vol, want_xxh, vname, sizeof vname);
    int fd = openat(bkfd, vname, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    close(bkfd);
    if (fd < 0)
        return (errno == ENOENT || errno == ELOOP || errno == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != want_size) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    enum { CHUNK = 65536 };
    uint8_t *buf = want_size ? malloc(CHUNK) : NULL;
    if (want_size && !buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    csalv_xs xs;
    csalv_xs_init(&xs);
    uint64_t got = 0;
    int rc = 0;
    while (got < want_size) {
        size_t take = (want_size - got) < CHUNK ? (size_t)(want_size - got) : (size_t)CHUNK;
        ssize_t r = pread(fd, buf, take, (off_t)got);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            rc = TSDB_ERR_IO;
            break;
        }
        if (r == 0) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        csalv_xs_update(&xs, buf, (size_t)r);
        got += (uint64_t)r;
    }
    close(fd);
    free(buf);
    if (rc == 0 && csalv_xs_digest(&xs) != want_xxh)
        rc = TSDB_ERR_CORRUPT;
    return rc;
}

struct csalv_bk_entry {
    uint64_t backup_id;
    struct bks_vol_man vm;
};

struct csalv_lookup_ctx {
    struct csalv_bk_entry *entries; /* sorted newest backup_id first */
    size_t nentries;
};

static void csalv_lookup_free(struct csalv_lookup_ctx *lc)
{
    if (!lc)
        return;
    for (size_t i = 0; i < lc->nentries; i++)
        bks_vol_man_free(&lc->entries[i].vm);
    free(lc->entries);
    memset(lc, 0, sizeof *lc);
}

static int csalv_lookup_fn(void *ctx, const uint8_t oid[16], struct bks_obj_entry *oe_out, uint64_t *backup_id_out,
                           uint64_t *backup_p_out, char *why, size_t wn)
{
    (void)why;
    (void)wn;
    const struct csalv_lookup_ctx *lc = ctx;
    for (size_t i = 0; i < lc->nentries; i++) {
        const struct bks_vol_man *vm = &lc->entries[i].vm;
        for (size_t j = 0; j < vm->nobjs; j++) {
            if (memcmp(vm->objs[j].oid, oid, 16) == 0) {
                *oe_out = vm->objs[j];
                *backup_id_out = lc->entries[i].backup_id;
                *backup_p_out = vm->p;
                return 1;
            }
        }
    }
    return 0;
}

static inline void msg_append(char *msg, size_t cap, size_t *off, const char *fmt, ...)
{
    if (*off + 1 >= cap)
        return;
    va_list ap;
    va_start(ap, fmt);
    int w = vsnprintf(msg + *off, cap - *off, fmt, ap);
    va_end(ap);
    if (w > 0) {
        if ((size_t)w < cap - *off)
            *off += (size_t)w;
        else
            *off = cap - 1;
    }
}

void csalvage_from_backup(struct eng *db, const struct cluster_copy *cp, const struct cluster_copy_vol *cv,
                          uint64_t lead_epoch, ec_salvage_pos_fn pos_fn, void *pos_ctx,
                          const struct cluster_salvage_req *req, int32_t *out_rc, char *msg, size_t msg_cap)
{
    *out_rc = META_ERR_STATE;
    msg[0] = '\0';

    if (!db || !cp || !cv || !req || !backup_dir_ok(req->backup_dir)) {
        *out_rc = META_ERR_INVALID;
        snprintf(msg, msg_cap, "volume salvage --from-backup: invalid backup directory path");
        return;
    }

    coldvol *cvol = tier_cold(db);
    if (!cvol) {
        *out_rc = META_ERR_STATE;
        snprintf(msg, msg_cap, "volume salvage --from-backup: volume %" PRIu32 " has no attached EC tier", cv->number);
        return;
    }
    const uint8_t *vuuid = cvol->vuuid;
    const uint8_t *use_uuid = req->has_uuid ? req->cluster_uuid : NULL;
    if (!use_uuid) {
        *out_rc = META_ERR_INVALID;
        snprintf(msg, msg_cap, "volume salvage --from-backup: cluster UUID is unknown");
        return;
    }
    char broot[PATH_MAX];
    int broot_fd = -1, lock_fd = -1;
    int rc = open_backup_root_nofollow(req->backup_dir, use_uuid, broot, &broot_fd);
    if (rc != 0) {
        *out_rc = (rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_INVALID) ? META_ERR_INVALID : META_ERR_STATE;
        snprintf(msg, msg_cap, "volume salvage --from-backup: cannot open backup root in %.180s (%s)",
                 req->backup_dir, tsdb_strerror(rc));
        return;
    }

    rc = acquire_bks_lock_sh(broot_fd, &lock_fd);
    if (rc != 0) {
        close(broot_fd);
        *out_rc = META_ERR_STATE;
        snprintf(msg, msg_cap, "volume salvage --from-backup: cannot acquire shared lock on %.180s (%s)",
                 req->backup_dir, tsdb_strerror(rc));
        return;
    }

    struct bks_backup_info *infos = NULL;
    size_t ninfos = 0;
    rc = bks_list(req->backup_dir, use_uuid, &infos, &ninfos);
    if (rc != 0) {
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        *out_rc = (rc == TSDB_ERR_INVALID || rc == TSDB_ERR_NOTFOUND) ? META_ERR_INVALID : META_ERR_STATE;
        snprintf(msg, msg_cap, "volume salvage --from-backup: cannot list backups in %.180s (%s)",
                 req->backup_dir, tsdb_strerror(rc));
        return;
    }

    /* Scan complete backups newest-first, verifying MANIFEST + v<N>.man integrity for volume cv->number. */
    struct csalv_lookup_ctx lctx;
    memset(&lctx, 0, sizeof lctx);
    size_t complete_seen = 0;
    if (ninfos > 0) {
        lctx.entries = calloc(ninfos, sizeof *lctx.entries);
        if (!lctx.entries)
            rc = TSDB_ERR_NOMEM;
    }

    for (size_t idx = ninfos; rc == 0 && idx > 0; idx--) {
        const struct bks_backup_info *bi = &infos[idx - 1];
        if (!bi->complete)
            continue;
        complete_seen++;

        struct bks_manifest man;
        memset(&man, 0, sizeof man);
        int mrc = bks_read_manifest(req->backup_dir, use_uuid, bi->backup_id, &man);
        if (mrc != 0) {
            rc = mrc;
            snprintf(msg, msg_cap, "volume salvage --from-backup: backup %" PRIu64 " MANIFEST verification failed (%s)",
                     bi->backup_id, tsdb_strerror(mrc));
            break;
        }
        if (man.format_version != FORMAT_VERSION) {
            bks_manifest_free(&man);
            continue;
        }

        const struct bks_man_vol *mv = NULL;
        for (size_t j = 0; j < man.nvols; j++) {
            if (man.vols[j].volume == (int64_t)cv->number && memcmp(man.vols[j].vuuid, vuuid, 16) == 0) {
                mv = &man.vols[j];
                break;
            }
        }
        if (!mv) {
            bks_manifest_free(&man);
            continue;
        }

        mrc = verify_vol_man_file(broot_fd, bi->backup_id, cv->number, mv->man_size, mv->man_xxh64);
        if (mrc != 0) {
            bks_manifest_free(&man);
            rc = mrc;
            snprintf(msg, msg_cap,
                     "volume salvage --from-backup: backup %" PRIu64 " v%" PRIu32 ".man verification failed (%s)",
                     bi->backup_id, cv->number, tsdb_strerror(mrc));
            break;
        }

        struct bks_vol_man vm;
        memset(&vm, 0, sizeof vm);
        mrc = bks_read_vol_man(req->backup_dir, use_uuid, bi->backup_id, (int64_t)cv->number, mv->man_xxh64, &vm);
        bks_manifest_free(&man);
        if (mrc != 0) {
            rc = mrc;
            snprintf(msg, msg_cap, "volume salvage --from-backup: backup %" PRIu64 " v%" PRIu32 ".man decode failed (%s)",
                     bi->backup_id, cv->number, tsdb_strerror(mrc));
            break;
        }
        lctx.entries[lctx.nentries].backup_id = bi->backup_id;
        lctx.entries[lctx.nentries].vm = vm;
        lctx.nentries++;
    }
    free(infos);

    if (rc != 0) {
        csalv_lookup_free(&lctx);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        *out_rc = META_ERR_STATE;
        if (!msg[0])
            snprintf(msg, msg_cap, "volume salvage --from-backup: failed scanning backups (%s)", tsdb_strerror(rc));
        return;
    }

    if (complete_seen == 0) {
        csalv_lookup_free(&lctx);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        *out_rc = META_ERR_INVALID;
        snprintf(msg, msg_cap, "volume salvage --from-backup: no complete backups found in %.180s", req->backup_dir);
        return;
    }
    if (lctx.nentries == 0) {
        csalv_lookup_free(&lctx);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        *out_rc = META_ERR_INVALID;
        snprintf(msg, msg_cap,
                 "volume salvage --from-backup: no complete backup in %.180s contains volume %" PRIu32
                 " at format version %u",
                 req->backup_dir, cv->number, (unsigned)FORMAT_VERSION);
        return;
    }

    struct bkrenc_ops renc_ops;
    void *renc_h = NULL;
    char why[256] = {0};
    rc = chunkpeer_salvage_renc_open(cv->number, vuuid, lead_epoch, &renc_ops, &renc_h, why, sizeof why);
    if (rc != 0) {
        csalv_lookup_free(&lctx);
        if (lock_fd >= 0)
            close(lock_fd);
        close(broot_fd);
        *out_rc = META_ERR_STATE;
        snprintf(msg, msg_cap, "volume salvage --from-backup: %s", why[0] ? why : tsdb_strerror(rc));
        return;
    }

    struct bkrenc_cfg renc_cfg;
    memset(&renc_cfg, 0, sizeof renc_cfg);
    renc_cfg.max_inflight = 1;
    renc_cfg.max_retries = 4;
    renc_cfg.retry_base_ms = 250;
    renc_cfg.cluster_ec = true;

    bool force = (req->flags & CLUSTER_SALVAGE_FORCE) != 0;
    ec_salvage_backup_report rep;
    memset(&rep, 0, sizeof rep);

    rc = ec_salvage_from_backup_leader(db, pos_fn, pos_ctx, csalv_lookup_fn, &lctx, broot, &renc_ops, &renc_cfg, force,
                                       &rep, why, sizeof why);

    chunkpeer_salvage_renc_close(renc_h);
    csalv_lookup_free(&lctx);
    if (lock_fd >= 0)
        close(lock_fd);
    close(broot_fd);

    if (rc != 0) {
        *out_rc = rc == TSDB_ERR_INVALID ? META_ERR_INVALID : META_ERR_STATE;
        if (rc == TSDB_ERR_INDETERMINATE && !why[0])
            snprintf(msg, msg_cap,
                     "volume salvage --from-backup: outcome unknown (leader deposed during marker commit; check status "
                     "and retry)");
        else
            snprintf(msg, msg_cap, "volume salvage --from-backup: %s", why[0] ? why : tsdb_strerror(rc));
        ec_salvage_backup_report_free(&rep);
        return;
    }

    *out_rc = 0;
    size_t off = 0;
    msg_append(msg, msg_cap, &off,
               "volume %" PRIu32 " (%s): salvage from backup: restored %zu object(s), dropped %zu object(s), "
               "untouched %zu object(s)",
               cv->number, cv->name, rep.restored, rep.dropped, rep.untouched);

    if (rep.restored > 0) {
        msg_append(msg, msg_cap, &off, "; restored partitions:");
        size_t nprinted = 0;
        for (size_t i = 0; i < rep.restored; i++) {
            /* Summarize once per distinct partition (recording the earliest backup P if multiple objects in one key). */
            int64_t pk = rep.restored_objs[i].partition;
            bool seen = false;
            for (size_t j = 0; j < i; j++) {
                if (rep.restored_objs[j].partition == pk) {
                    seen = true;
                    break;
                }
            }
            if (seen)
                continue;
            uint64_t min_p = rep.restored_objs[i].backup_p;
            uint64_t bid = rep.restored_objs[i].backup_id;
            for (size_t j = i + 1; j < rep.restored; j++) {
                if (rep.restored_objs[j].partition == pk && rep.restored_objs[j].backup_p < min_p) {
                    min_p = rep.restored_objs[j].backup_p;
                    bid = rep.restored_objs[j].backup_id;
                }
            }
            msg_append(msg, msg_cap, &off, "%s partition %" PRId64 " from backup %" PRIu64 " (P=%" PRIu64
                       "; rows written after P are gone)",
                       nprinted ? "," : "", pk, bid, min_p);
            nprinted++;
        }
    }

    if (rep.dropped > 0) {
        msg_append(msg, msg_cap, &off, "; dropped (%" PRIu64 " rows):", rep.rows_lost);
        for (size_t i = 0; i < rep.dropped && off + 80 < msg_cap; i++) {
            char hex[33];
            chunk_oid_hex(rep.dropped_objs[i].oid, hex);
            msg_append(msg, msg_cap, &off, "%s %s (partition %" PRId64 ", %" PRIu64 " rows)", i ? "," : "", hex,
                       rep.dropped_objs[i].partition, rep.dropped_objs[i].rows);
        }
        if (rep.shadowed > 0) {
            msg_append(msg, msg_cap, &off,
                       "; warning: %zu salvaged part(s) shadowed lower-block parts (overwritten/deleted rows may "
                       "reappear)",
                       rep.shadowed);
        }
    }

    ec_salvage_backup_report_free(&rep);
}

#else /* !TSDB_EC */

void csalvage_from_backup(struct eng *db, const struct cluster_copy *cp, const struct cluster_copy_vol *cv,
                          uint64_t lead_epoch, ec_salvage_pos_fn pos_fn, void *pos_ctx,
                          const struct cluster_salvage_req *req, int32_t *out_rc, char *msg, size_t msg_cap)
{
    (void)db;
    (void)cp;
    (void)cv;
    (void)lead_epoch;
    (void)pos_fn;
    (void)pos_ctx;
    (void)req;
    *out_rc = META_ERR_INVALID;
    snprintf(msg, msg_cap, "volume salvage --from-backup requires the erasure codec (TSDB_EC)");
}

#endif /* TSDB_EC */
