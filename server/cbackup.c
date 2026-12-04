/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Raft-leader cluster backup orchestrator (server/cbackup.h; v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 */
#define _GNU_SOURCE
#include "cbackup.h"

#include "cluster.h"
#include "cluster_int.h"
#include "../src/bkstore.h"
#include "../src/compat.h"
#include "../src/internal.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CB_MS 1000000ULL
#define CB_SEC 1000000000ULL
#define CB_RESEND_NS (2000ULL * CB_MS)
#define CB_RETRY_BACKOFF_NS (500ULL * CB_MS)
#define CB_PROP_RETRY_NS (1500ULL * CB_MS)

/* ---- little-endian wire helpers ---- */

static inline void w16(uint8_t *p, uint16_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
}

static inline void w32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static inline void w64(uint8_t *p, uint64_t v)
{
    w32(p, (uint32_t)v);
    w32(p + 4, (uint32_t)(v >> 32));
}

static inline uint16_t r16(const uint8_t *p) { return (uint16_t)p[0] | ((uint16_t)p[1] << 8); }

static inline uint32_t r32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static inline uint64_t r64(const uint8_t *p) { return (uint64_t)r32(p) | ((uint64_t)r32(p + 4) << 32); }

static int cb_text_ok(const char *s)
{
    if (!s || !s[0])
        return 0;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++)
        if (*p < 0x20 || *p == 0x7f)
            return 0;
    return 1;
}

size_t cbackup_req_encode(const char *dir, uint32_t wait_s, const uint32_t *vols, uint32_t nvols, uint8_t *out,
                          size_t cap)
{
    if (!dir || !out)
        return 0;
    if (nvols > 0 && !vols)
        return 0;
    size_t dlen = strlen(dir);
    if (dlen == 0 || dlen >= META_BACKUP_DIR_MAX)
        return 0;
    if (nvols > META_VOLUME_MAX + 1)
        return 0;
    size_t need = 2 + dlen + 4 + 4 + (size_t)nvols * 4;
    if (need > cap)
        return 0;
    size_t o = 0;
    w16(out + o, (uint16_t)dlen);
    o += 2;
    memcpy(out + o, dir, dlen);
    o += dlen;
    w32(out + o, wait_s);
    o += 4;
    w32(out + o, nvols);
    o += 4;
    for (uint32_t i = 0; i < nvols; i++) {
        w32(out + o, vols[i]);
        o += 4;
    }
    return o;
}

int cbackup_req_decode(const uint8_t *p, size_t n, char dir[META_BACKUP_DIR_MAX], uint32_t *wait_s, uint32_t **vols_out,
                       uint32_t *nvols_out)
{
    if (!p || !dir || !wait_s || !vols_out || !nvols_out)
        return -1;
    *vols_out = NULL;
    *nvols_out = 0;
    if (n < 2)
        return -1;
    uint16_t dlen = r16(p);
    size_t o = 2;
    if (dlen == 0 || dlen >= META_BACKUP_DIR_MAX || o + dlen + 8 > n)
        return -1;
    if (memchr(p + o, '\0', dlen) != NULL)
        return -1;
    memcpy(dir, p + o, dlen);
    dir[dlen] = '\0';
    o += dlen;
    if (!cb_text_ok(dir))
        return -1;
    *wait_s = r32(p + o);
    o += 4;
    uint32_t nv = r32(p + o);
    o += 4;
    if (nv > META_VOLUME_MAX + 1 || (n - o) != (size_t)nv * 4)
        return -1;
    uint32_t *vols = NULL;
    if (nv > 0) {
        vols = malloc((size_t)nv * sizeof *vols);
        if (!vols)
            return -1;
        for (uint32_t i = 0; i < nv; i++) {
            vols[i] = r32(p + o);
            o += 4;
        }
    }
    *vols_out = vols;
    *nvols_out = nv;
    return 0;
}

int cbackup_start_reply_decode(const uint8_t *p, size_t n, uint64_t *id_out)
{
    if (!p || !n || n >= 32 || !id_out)
        return -1;
    if (p[0] < '0' || p[0] > '9')
        return -1;
    char buf[32];
    memcpy(buf, p, n);
    buf[n] = '\0';
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(buf, &end, 10);
    if (errno || !end || *end != '\0' || v == 0)
        return -1;
    *id_out = (uint64_t)v;
    return 0;
}

static uint8_t *cbackup_status_encode(const struct cbackup_status *st, size_t *len_out)
{
    size_t dlen = strnlen(st->dir, META_BACKUP_DIR_MAX - 1);
    size_t rlen = strnlen(st->last_abort_reason, META_BACKUP_REASON_MAX - 1);
    size_t per_vol = 4 + 1 + 4 + 4 + 8 + 8 + 8; /* 37 bytes */
    size_t need = 8 + 8 + 4 + 2 + dlen + 8 + 8 + 8 + 2 + rlen + 8 + 4 + (size_t)st->nvols * per_vol;
    uint8_t *buf = malloc(need);
    if (!buf)
        return NULL;
    size_t o = 0;
    w64(buf + o, st->active_id);
    o += 8;
    w64(buf + o, st->started_ms);
    o += 8;
    w32(buf + o, st->wait_s);
    o += 4;
    w16(buf + o, (uint16_t)dlen);
    o += 2;
    if (dlen) {
        memcpy(buf + o, st->dir, dlen);
        o += dlen;
    }
    w64(buf + o, st->last_backup_id);
    o += 8;
    w64(buf + o, st->last_backup_ms);
    o += 8;
    w64(buf + o, st->last_abort_id);
    o += 8;
    w16(buf + o, (uint16_t)rlen);
    o += 2;
    if (rlen) {
        memcpy(buf + o, st->last_abort_reason, rlen);
        o += rlen;
    }
    w64(buf + o, st->total_bytes_copied);
    o += 8;
    w32(buf + o, st->nvols);
    o += 4;
    for (uint32_t i = 0; i < st->nvols; i++) {
        const struct cbackup_vol_status *v = &st->vols[i];
        w32(buf + o, v->volume);
        o += 4;
        buf[o++] = v->state;
        w32(buf + o, v->node);
        o += 4;
        w32(buf + o, v->attempts);
        o += 4;
        w64(buf + o, v->bytes_copied);
        o += 8;
        w64(buf + o, v->bytes_skipped);
        o += 8;
        w64(buf + o, v->pin_pos);
        o += 8;
    }
    *len_out = o;
    return buf;
}

int cbackup_status_decode(const uint8_t *p, size_t n, struct cbackup_status *out)
{
    if (!p || !out)
        return -1;
    memset(out, 0, sizeof *out);
    size_t o = 0;
    if (n < 22)
        return -1;
    out->active_id = r64(p + o);
    o += 8;
    out->started_ms = r64(p + o);
    o += 8;
    out->wait_s = r32(p + o);
    o += 4;
    uint16_t dlen = r16(p + o);
    o += 2;
    if (dlen >= META_BACKUP_DIR_MAX || o + dlen + 26 > n)
        return -1;
    if (dlen) {
        memcpy(out->dir, p + o, dlen);
        o += dlen;
    }
    out->dir[dlen] = '\0';
    out->last_backup_id = r64(p + o);
    o += 8;
    out->last_backup_ms = r64(p + o);
    o += 8;
    out->last_abort_id = r64(p + o);
    o += 8;
    uint16_t rlen = r16(p + o);
    o += 2;
    if (rlen >= META_BACKUP_REASON_MAX || o + rlen + 12 > n)
        return -1;
    if (rlen) {
        memcpy(out->last_abort_reason, p + o, rlen);
        o += rlen;
    }
    out->last_abort_reason[rlen] = '\0';
    out->total_bytes_copied = r64(p + o);
    o += 8;
    uint32_t nv = r32(p + o);
    o += 4;
    size_t per_vol = 37;
    if (nv > META_VOLUME_MAX + 1 || (n - o) != (size_t)nv * per_vol)
        return -1;
    if (nv > 0) {
        out->vols = calloc(nv, sizeof *out->vols);
        if (!out->vols)
            return -1;
        out->nvols = nv;
        for (uint32_t i = 0; i < nv; i++) {
            struct cbackup_vol_status *v = &out->vols[i];
            v->volume = r32(p + o);
            o += 4;
            v->state = p[o++];
            v->node = r32(p + o);
            o += 4;
            v->attempts = r32(p + o);
            o += 4;
            v->bytes_copied = r64(p + o);
            o += 8;
            v->bytes_skipped = r64(p + o);
            o += 8;
            v->pin_pos = r64(p + o);
            o += 8;
        }
    }
    return 0;
}

void cbackup_status_free(struct cbackup_status *st)
{
    if (!st)
        return;
    free(st->vols);
    st->vols = NULL;
    st->nvols = 0;
}

/* ---- metrics (lock-free) ---- */

static _Atomic uint64_t g_bytes_total = 0;
static _Atomic uint64_t g_vols_failed_total = 0;

void cbackup_metrics_get(struct cbackup_metrics *out)
{
    if (!out)
        return;
    memset(out, 0, sizeof *out);
    const struct cluster_copy *c = cluster_copy_get();
    if (c) {
        out->last_complete_seconds = c->last_backup_ms / 1000ULL;
        cluster_copy_put(c);
    }
    out->bytes_total = atomic_load_explicit(&g_bytes_total, memory_order_relaxed);
    out->volumes_failed_total = atomic_load_explicit(&g_vols_failed_total, memory_order_relaxed);
}

/* ---- target I/O worker thread (never blocks cluster thread) ---- */

enum cb_task_kind {
    CB_TASK_NONE = 0,
    CB_TASK_INIT_TARGET = 1,
    CB_TASK_SCAN_RESUME = 2,
    CB_TASK_FINALIZE = 3,
    CB_TASK_RELEASE_LOCK = 4,
};

struct cb_task {
    enum cb_task_kind kind;
    uint64_t id;
    uint64_t term;
    uint64_t created_ms;
    uint8_t cluster_uuid[16];
    char dir[META_BACKUP_DIR_MAX];
    uint32_t *vols;
    uint32_t nvols;
    uint8_t *meta_snap;
    size_t meta_len;

    /* outputs */
    int rc;
    uint64_t adjusted_id; /* INIT_TARGET: bumped above any existing id in dir */
    uint8_t *vol_done;    /* SCAN_RESUME: 1 if valid v<N>.man + all referenced files/objects exist */
    char err[META_BACKUP_REASON_MAX];
};

static struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
    int started;
    int stop;
    int busy;
    int done;
    struct cb_task task;
    /* Session-wide LOCK_SH held exclusively by worker thread from INIT_TARGET/SCAN_RESUME until
     * BACKUP_DONE/BACKUP_ABORT/step-down/stop so concurrent bks_delete cannot sweep mid-backup. */
    bks_store *sess_st;
    int sess_lfd;
    char sess_dir[META_BACKUP_DIR_MAX];
    uint8_t sess_uuid[16];
} W = {.mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER, .sess_lfd = -1};

static void cb_task_clear(struct cb_task *t)
{
    free(t->vols);
    free(t->meta_snap);
    free(t->vol_done);
    memset(t, 0, sizeof *t);
}

static int read_file_size_xxh(const char *path, uint64_t *size_out, uint64_t *xxh_out)
{
    int fd = open(path, O_RDONLY | O_NOFOLLOW);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    struct stat sb;
    if (fstat(fd, &sb) != 0 || !S_ISREG(sb.st_mode) || sb.st_size < 0 || (uint64_t)sb.st_size > (64ull << 20)) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    size_t len = (size_t)sb.st_size;
    uint8_t *buf = len ? malloc(len) : NULL;
    if (len && !buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    size_t got = 0;
    while (got < len) {
        ssize_t r = read(fd, buf + got, len - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0) {
            free(buf);
            close(fd);
            return TSDB_ERR_IO;
        }
        got += (size_t)r;
    }
    close(fd);
    *size_out = (uint64_t)len;
    *xxh_out = xxh64(buf ? buf : (const uint8_t *)"", len, 0);
    free(buf);
    return 0;
}

static void cb_sess_release(void)
{
    if (W.sess_lfd >= 0) {
        bks_unlock(W.sess_lfd);
        W.sess_lfd = -1;
    }
    if (W.sess_st) {
        bks_close(W.sess_st);
        W.sess_st = NULL;
    }
    W.sess_dir[0] = '\0';
    memset(W.sess_uuid, 0, sizeof W.sess_uuid);
}

static int cb_sess_acquire(const char *dir, const uint8_t uuid[16])
{
    if (W.sess_st && W.sess_lfd >= 0 && strcmp(W.sess_dir, dir) == 0 && memcmp(W.sess_uuid, uuid, 16) == 0)
        return 0;
    cb_sess_release();
    bks_store *st = NULL;
    int rc = bks_open(dir, uuid, &st);
    if (rc != 0)
        return rc;
    int lfd = bks_lock_shared(st);
    if (lfd < 0) {
        bks_close(st);
        return lfd;
    }
    W.sess_st = st;
    W.sess_lfd = lfd;
    snprintf(W.sess_dir, sizeof W.sess_dir, "%s", dir);
    memcpy(W.sess_uuid, uuid, 16);
    return 0;
}

static int cb_verify_vol_man_refs(const bks_store *st, const struct bks_vol_man *vm)
{
    const char *root = bks_root_path(st);
    char rel[128], path[PATH_MAX];
    struct stat sb;
    for (size_t i = 0; i < vm->nfiles; i++) {
        if (bks_file_relpath(vm->files[i].xxh64, vm->files[i].size, rel, sizeof rel) != 0)
            return -1;
        int pn = snprintf(path, sizeof path, "%s/%s", root, rel);
        if (pn <= 0 || (size_t)pn >= sizeof path)
            return -1;
        if (lstat(path, &sb) != 0 || !S_ISREG(sb.st_mode) || (uint64_t)sb.st_size != vm->files[i].size)
            return -1;
    }
    for (size_t i = 0; i < vm->nobjs; i++) {
        if (bks_obj_relpath(vm->objs[i].oid, rel, sizeof rel) != 0)
            return -1;
        int pn = snprintf(path, sizeof path, "%s/%s", root, rel);
        if (pn <= 0 || (size_t)pn >= sizeof path)
            return -1;
        if (lstat(path, &sb) != 0 || !S_ISREG(sb.st_mode) || (uint64_t)sb.st_size != vm->objs[i].size)
            return -1;
    }
    return 0;
}

static void run_init_target(struct cb_task *t)
{
    int rc = cb_sess_acquire(t->dir, t->cluster_uuid);
    if (rc != 0) {
        t->rc = rc;
        if (rc == TSDB_ERR_INVALID)
            snprintf(t->err, sizeof t->err, "backup target belongs to a different cluster or invalid path");
        else if (rc == TSDB_ERR_CORRUPT)
            snprintf(t->err, sizeof t->err, "backup target TARGET file is corrupt");
        else
            snprintf(t->err, sizeof t->err, "cannot open backup target (%.64s): rc=%d", t->dir, rc);
        return;
    }

    uint64_t id = t->id;
    struct bks_backup_info *list = NULL;
    size_t nlist = 0;
    rc = bks_list(t->dir, t->cluster_uuid, &list, &nlist);
    if (rc != 0) {
        /* The next id comes from this list: one that cannot be read must not become an id that is taken. The session
         * lock is ours alone here (the worker's done handler only records it for rc == 0): let go of it, or a
         * `backup delete` on this target waits for ever. */
        cb_sess_release();
        t->rc = rc;
        snprintf(t->err, sizeof t->err, "cannot list backups on target (%.64s): rc=%d", t->dir, rc);
        return;
    }
    for (size_t i = 0; i < nlist; i++) {
        if (list[i].backup_id >= id)
            id = list[i].backup_id + 1;
    }
    free(list);
    t->adjusted_id = id;
    t->rc = 0;
}

static void run_scan_resume(struct cb_task *t)
{
    int rc = cb_sess_acquire(t->dir, t->cluster_uuid);
    if (rc != 0) {
        t->rc = rc;
        snprintf(t->err, sizeof t->err, "cannot open backup target during resume: rc=%d", rc);
        return;
    }

    if (t->nvols > 0) {
        t->vol_done = calloc(t->nvols, 1);
        if (!t->vol_done) {
            t->rc = TSDB_ERR_NOMEM;
            snprintf(t->err, sizeof t->err, "out of memory scanning backup target");
            return;
        }
        for (uint32_t i = 0; i < t->nvols; i++) {
            struct bks_vol_man vm;
            memset(&vm, 0, sizeof vm);
            if (bks_read_vol_man(t->dir, t->cluster_uuid, t->id, (int64_t)t->vols[i], &vm) == 0) {
                /* Verify every file/object referenced by v<N>.man is still on target (in case bks_delete swept
                 * during the Raft failover gap while no leader held LOCK_SH). */
                if (cb_verify_vol_man_refs(W.sess_st, &vm) == 0)
                    t->vol_done[i] = 1;
                bks_vol_man_free(&vm);
            }
        }
    }
    t->rc = 0;
}

static void run_finalize(struct cb_task *t)
{
    int rc = cb_sess_acquire(t->dir, t->cluster_uuid);
    if (rc != 0) {
        t->rc = rc;
        snprintf(t->err, sizeof t->err, "cannot open/lock backup target for finalize: rc=%d", rc);
        return;
    }
    bks_store *st = W.sess_st;

    struct bks_manifest mf;
    memset(&mf, 0, sizeof mf);
    mf.version = BKS_VERSION;
    mf.backup_id = t->id;
    memcpy(mf.cluster_uuid, t->cluster_uuid, 16);
    mf.created_ms = (int64_t)t->created_ms;
    mf.format_version = FORMAT_VERSION;
    mf.nvols = t->nvols;
    if (t->nvols > 0) {
        mf.vols = calloc(t->nvols, sizeof *mf.vols);
        if (!mf.vols) {
            rc = TSDB_ERR_NOMEM;
            snprintf(t->err, sizeof t->err, "out of memory finalizing backup");
            goto out;
        }
    }

    const char *root = bks_root_path(st);
    for (uint32_t i = 0; i < t->nvols; i++) {
        uint32_t vol = t->vols[i];
        struct bks_vol_man vm;
        memset(&vm, 0, sizeof vm);
        rc = bks_read_vol_man(t->dir, t->cluster_uuid, t->id, (int64_t)vol, &vm);
        if (rc != 0) {
            snprintf(t->err, sizeof t->err, "missing or invalid v%" PRIu32 ".man at finalize: rc=%d", vol, rc);
            goto out;
        }
        char mpath[PATH_MAX];
        int pn = snprintf(mpath, sizeof mpath, "%s/backups/%" PRIu64 "/v%" PRIu32 ".man", root, t->id, vol);
        if (pn <= 0 || (size_t)pn >= sizeof mpath) {
            bks_vol_man_free(&vm);
            rc = TSDB_ERR_INVALID;
            snprintf(t->err, sizeof t->err, "manifest path too long for v%" PRIu32, vol);
            goto out;
        }
        uint64_t msz = 0, mxxh = 0;
        rc = read_file_size_xxh(mpath, &msz, &mxxh);
        if (rc != 0) {
            bks_vol_man_free(&vm);
            snprintf(t->err, sizeof t->err, "cannot hash v%" PRIu32 ".man at finalize: rc=%d", vol, rc);
            goto out;
        }
        mf.vols[i].volume = (int64_t)vol;
        memcpy(mf.vols[i].vuuid, vm.vuuid, 16);
        mf.vols[i].p = vm.p;
        mf.vols[i].epoch = vm.epoch;
        mf.vols[i].man_size = msz;
        mf.vols[i].man_xxh64 = mxxh;
        bks_vol_man_free(&vm);
    }

    if (t->meta_snap && t->meta_len > 0) {
        rc = bks_put_meta_snap(st, t->id, t->meta_snap, t->meta_len, &mf.meta_snap_size, &mf.meta_snap_xxh64);
        if (rc != 0) {
            snprintf(t->err, sizeof t->err, "failed to write meta.snap: rc=%d", rc);
            goto out;
        }
        mf.flags |= BKS_MF_HAS_META_SNAP;
    }

    rc = bks_write_manifest(st, &mf);
    if (rc != 0)
        snprintf(t->err, sizeof t->err, "failed to write MANIFEST: rc=%d", rc);

out:
    bks_manifest_free(&mf);
    t->rc = rc;
}

static void *cb_worker_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&W.mu);
    for (;;) {
        while (!W.stop && !W.busy)
            pthread_cond_wait(&W.cv, &W.mu);
        if (W.stop && !W.busy)
            break;
        struct cb_task local = W.task;
        memset(&W.task, 0, sizeof W.task);
        pthread_mutex_unlock(&W.mu);

        switch (local.kind) {
        case CB_TASK_INIT_TARGET:
            run_init_target(&local);
            break;
        case CB_TASK_SCAN_RESUME:
            run_scan_resume(&local);
            break;
        case CB_TASK_FINALIZE:
            run_finalize(&local);
            break;
        case CB_TASK_RELEASE_LOCK:
            cb_sess_release();
            local.rc = 0;
            break;
        default:
            local.rc = TSDB_ERR_INVALID;
            break;
        }

        pthread_mutex_lock(&W.mu);
        W.task = local;
        W.busy = 0;
        W.done = 1;
        if (W.stop)
            break;
    }
    pthread_mutex_unlock(&W.mu);
    cb_sess_release();
    return NULL;
}

static int cb_worker_submit(struct cb_task *t)
{
    pthread_mutex_lock(&W.mu);
    if (!W.started || W.stop || W.busy || W.done) {
        pthread_mutex_unlock(&W.mu);
        return -1;
    }
    W.task = *t;
    memset(t, 0, sizeof *t);
    W.busy = 1;
    pthread_cond_signal(&W.cv);
    pthread_mutex_unlock(&W.mu);
    return 0;
}

static int cb_worker_take_done(struct cb_task *out)
{
    pthread_mutex_lock(&W.mu);
    if (!W.done) {
        pthread_mutex_unlock(&W.mu);
        return 0;
    }
    *out = W.task;
    memset(&W.task, 0, sizeof W.task);
    W.done = 0;
    pthread_mutex_unlock(&W.mu);
    return 1;
}

static int cb_worker_idle(void)
{
    pthread_mutex_lock(&W.mu);
    int idle = W.started && !W.stop && !W.busy && !W.done;
    pthread_mutex_unlock(&W.mu);
    return idle;
}

/* ---- cluster-thread Raft-leader state ---- */

struct cb_vol {
    uint32_t volume;
    uint8_t state; /* enum cbackup_vol_state */
    uint32_t assigned_node;
    uint32_t attempts;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
    uint64_t pin_pos;
    int pin_pending;
    int cut_started;
    int needs_unpin;
    uint64_t pin_prop_ns;
    uint64_t unpin_prop_ns;
    uint64_t last_cmd_ns;
    uint64_t retry_after_ns;
    uint64_t leaderless_since_ns;
};

struct cb_exp_track {
    uint32_t volume;
    uint64_t prop_ns;
};

static struct {
    /* pending CLUSTER_OP_BACKUP start request (while INIT_TARGET runs) */
    int init_inflight;
    uint64_t init_conn;
    uint32_t init_reqid;
    uint64_t init_term;
    uint32_t init_wait_s;

    /* saved wait_s for the backup_id we just proposed BACKUP_START for */
    uint64_t pending_start_id;
    uint64_t pending_start_term;
    uint32_t pending_wait_s;

    /* target session LOCK_SH held by worker thread across the active backup */
    int sess_lock_held;
    int release_inflight;

    /* active backup tracked on this Raft leader */
    uint64_t active_id;
    uint64_t started_ms;
    uint32_t wait_s;
    char dir[META_BACKUP_DIR_MAX];
    struct cb_vol *vols;
    uint32_t nvols;
    int scanned;
    int scan_inflight;
    int finalize_inflight;
    uint64_t done_proposed_ns;
    uint64_t abort_proposed_ns;

    /* last abort diagnostic & last completed bytes for CLI status poll */
    uint64_t last_abort_id;
    char last_abort_reason[META_BACKUP_REASON_MAX];
    uint64_t last_done_id;
    uint64_t last_done_bytes;

    /* rate-limit expired pin unpin proposals */
    struct cb_exp_track *exp;
    uint32_t nexp, capexp;
} CB;

static void cb_request_release_lock(void)
{
    if (!CB.sess_lock_held || CB.release_inflight)
        return;
    if (!cb_worker_idle())
        return;
    struct cb_task task;
    memset(&task, 0, sizeof task);
    task.kind = CB_TASK_RELEASE_LOCK;
    if (cb_worker_submit(&task) == 0)
        CB.release_inflight = 1;
}

static void cb_clear_active(void)
{
    free(CB.vols);
    CB.vols = NULL;
    CB.nvols = 0;
    CB.active_id = 0;
    CB.started_ms = 0;
    CB.wait_s = 0;
    CB.dir[0] = '\0';
    CB.scanned = 0;
    CB.scan_inflight = 0;
    CB.finalize_inflight = 0;
    CB.done_proposed_ns = 0;
    CB.abort_proposed_ns = 0;
}

static struct cb_vol *cb_find_vol(uint32_t vol)
{
    for (uint32_t i = 0; i < CB.nvols; i++)
        if (CB.vols[i].volume == vol)
            return &CB.vols[i];
    return NULL;
}

static int cmp_u32_cb(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

static void cb_propose_abort(uint64_t id, const char *reason, uint64_t now)
{
    char rbuf[META_BACKUP_REASON_MAX];
    snprintf(rbuf, sizeof rbuf, "%s", (reason && reason[0]) ? reason : "backup aborted");
    CB.last_abort_id = id;
    snprintf(CB.last_abort_reason, sizeof CB.last_abort_reason, "%s", rbuf);
    cl_say("backup %" PRIu64 ": aborting: %s", id, rbuf);
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_backup_abort(&e, id, rbuf);
    if (cl_propose(&e) == 0)
        CB.abort_proposed_ns = now;
    meta_entry_free(&e);
}

static void cb_propose_unpin_vol(uint32_t vol, uint64_t id)
{
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_backup_unpin(&e, vol, id);
    (void)cl_propose(&e);
    meta_entry_free(&e);
}

static void cb_propose_pin_vol(uint32_t vol, uint64_t id, uint64_t pos)
{
    uint64_t exp_ms = cl_wall_ms() + (uint64_t)CBACKUP_PIN_MAX_S * 1000ULL;
    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_backup_pin(&e, vol, id, pos, exp_ms);
    (void)cl_propose(&e);
    meta_entry_free(&e);
}

static int cb_node_busy_copying(uint32_t node)
{
    for (uint32_t i = 0; i < CB.nvols; i++)
        if (CB.vols[i].state == CBACKUP_VOL_COPYING && CB.vols[i].assigned_node == node)
            return 1;
    return 0;
}

static void cb_expire_pins(const struct meta_state *sm, uint64_t now)
{
    uint64_t wall = cl_wall_ms();
    for (uint32_t i = 0; i < sm->nvolumes; i++) {
        const struct meta_volume *v = &sm->volumes[i];
        if (!v->backup_pin_id || !v->backup_pin_expires_ms || wall < v->backup_pin_expires_ms)
            continue;
        struct cb_exp_track *tr = NULL;
        for (uint32_t j = 0; j < CB.nexp; j++)
            if (CB.exp[j].volume == v->number) {
                tr = &CB.exp[j];
                break;
            }
        if (tr && now < tr->prop_ns + CB_PROP_RETRY_NS)
            continue;
        if (!tr) {
            if (CB.nexp == CB.capexp) {
                uint32_t nc = CB.capexp ? CB.capexp * 2 : 16;
                struct cb_exp_track *nx = realloc(CB.exp, nc * sizeof *nx);
                if (!nx)
                    continue;
                CB.exp = nx;
                CB.capexp = nc;
            }
            tr = &CB.exp[CB.nexp++];
            tr->volume = v->number;
        }
        tr->prop_ns = now;
        cl_say("backup %" PRIu64 ": volume %" PRIu32 " pin expired; proposing BACKUP_UNPIN", v->backup_pin_id, v->number);
        cb_propose_unpin_vol(v->number, v->backup_pin_id);
    }
}

/* ---- public lifecycle ---- */

void cbackup_start(void)
{
    pthread_mutex_lock(&W.mu);
    if (!W.started) {
        W.stop = 0;
        W.busy = 0;
        W.done = 0;
        memset(&W.task, 0, sizeof W.task);
        if (pthread_create(&W.th, NULL, cb_worker_main, NULL) == 0)
            W.started = 1;
    }
    pthread_mutex_unlock(&W.mu);
}

void cbackup_stop(void)
{
    pthread_mutex_lock(&W.mu);
    int was_started = W.started;
    if (was_started) {
        W.stop = 1;
        pthread_cond_broadcast(&W.cv);
    }
    pthread_mutex_unlock(&W.mu);
    if (was_started)
        pthread_join(W.th, NULL);
    pthread_mutex_lock(&W.mu);
    W.started = 0;
    W.busy = 0;
    W.done = 0;
    cb_task_clear(&W.task);
    pthread_mutex_unlock(&W.mu);

    cb_clear_active();
    free(CB.exp);
    CB.exp = NULL;
    CB.nexp = CB.capexp = 0;
    CB.init_inflight = 0;
    CB.pending_start_id = 0;
    CB.pending_start_term = 0;
    CB.pending_wait_s = 0;
    CB.sess_lock_held = 0;
    CB.release_inflight = 0;
    CB.last_abort_id = 0;
    CB.last_abort_reason[0] = '\0';
    CB.last_done_id = 0;
    CB.last_done_bytes = 0;
}

/* ---- admin handlers (cluster thread, Raft leader only via r4_admin) ---- */

void cbackup_admin_start(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    const struct meta_state *sm = cl_meta();
    char dir[META_BACKUP_DIR_MAX];
    uint32_t wait_s = 0;
    uint32_t *vols = NULL;
    uint32_t nvols = 0;
    if (cbackup_req_decode(body, n, dir, &wait_s, &vols, &nvols) != 0) {
        const char *msg = "invalid backup request (empty or malformed dir/volumes)";
        cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, strlen(msg));
        return;
    }
    if (wait_s == 0)
        wait_s = CBACKUP_DEFAULT_WAIT_S;

    if (!sm || !sm->initialised) {
        free(vols);
        const char *msg = "cluster is not initialised";
        cl_admin_reply(conn, reqid, CLUSTER_ERR_STATE, msg, strlen(msg));
        return;
    }
    if (sm->restore_active) {
        free(vols);
        const char *msg = "cannot start backup while restore-data is active";
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, strlen(msg));
        return;
    }
    if (sm->backup_id != 0 || CB.init_inflight) {
        free(vols);
        const char *msg = "a backup is already running";
        cl_admin_reply(conn, reqid, META_ERR_EXISTS, msg, strlen(msg));
        return;
    }
    uint32_t prep_node = 0;
    if (meta_prepared(sm, &prep_node, NULL, NULL)) {
        free(vols);
        char msg[128];
        snprintf(msg, sizeof msg, "cannot start backup while node %" PRIu32 " is prepared for rolling upgrade",
                 prep_node);
        cl_admin_reply(conn, reqid, META_ERR_STATE, msg, strlen(msg));
        return;
    }

    if (nvols == 0) {
        nvols = sm->nvolumes;
        if (nvols > 0) {
            vols = malloc((size_t)nvols * sizeof *vols);
            if (!vols) {
                const char *msg = "out of memory";
                cl_admin_reply(conn, reqid, CLUSTER_ERR_RETRY, msg, strlen(msg));
                return;
            }
            for (uint32_t i = 0; i < nvols; i++)
                vols[i] = sm->volumes[i].number;
        }
    } else {
        for (uint32_t i = 0; i < nvols; i++) {
            if (!meta_volume(sm, vols[i])) {
                char msg[96];
                snprintf(msg, sizeof msg, "volume %" PRIu32 " does not exist", vols[i]);
                free(vols);
                cl_admin_reply(conn, reqid, META_ERR_NOTFOUND, msg, strlen(msg));
                return;
            }
        }
        if (nvols > 1) {
            qsort(vols, nvols, sizeof *vols, cmp_u32_cb);
            for (uint32_t i = 1; i < nvols; i++) {
                if (vols[i] == vols[i - 1]) {
                    char msg[96];
                    snprintf(msg, sizeof msg, "duplicate volume %" PRIu32 " in backup list", vols[i]);
                    free(vols);
                    cl_admin_reply(conn, reqid, META_ERR_INVALID, msg, strlen(msg));
                    return;
                }
            }
        }
    }

    uint64_t id = cl_wall_ms();
    if (id == 0)
        id = 1;
    if (id <= sm->last_backup_id)
        id = sm->last_backup_id + 1;

    struct cb_task task;
    memset(&task, 0, sizeof task);
    task.kind = CB_TASK_INIT_TARGET;
    task.id = id;
    task.term = cl_term();
    memcpy(task.cluster_uuid, sm->uuid, 16);
    snprintf(task.dir, sizeof task.dir, "%s", dir);
    task.vols = vols;
    task.nvols = nvols;

    if (cb_worker_submit(&task) != 0) {
        cb_task_clear(&task);
        const char *msg = "backup worker busy; retry";
        cl_admin_reply(conn, reqid, CLUSTER_ERR_RETRY, msg, strlen(msg));
        return;
    }

    CB.init_inflight = 1;
    CB.init_conn = conn;
    CB.init_reqid = reqid;
    CB.init_term = cl_term();
    CB.init_wait_s = wait_s;
}

void cbackup_admin_status(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n)
{
    (void)body;
    (void)n;
    const struct meta_state *sm = cl_meta();
    struct cbackup_status st;
    memset(&st, 0, sizeof st);
    if (sm && sm->initialised) {
        st.active_id = sm->backup_id;
        st.started_ms = sm->backup_started_ms;
        snprintf(st.dir, sizeof st.dir, "%s", sm->backup_dir);
        st.last_backup_id = sm->last_backup_id;
        st.last_backup_ms = sm->last_backup_ms;
        st.last_abort_id = CB.last_abort_id;
        snprintf(st.last_abort_reason, sizeof st.last_abort_reason, "%s", CB.last_abort_reason);
        if (sm->backup_id == 0 && sm->last_backup_id != 0 && sm->last_backup_id == CB.last_done_id)
            st.total_bytes_copied = CB.last_done_bytes;
        if (sm->backup_id != 0) {
            if (CB.active_id == sm->backup_id) {
                st.wait_s = CB.wait_s;
                st.nvols = CB.nvols;
                if (st.nvols > 0) {
                    st.vols = calloc(st.nvols, sizeof *st.vols);
                    if (st.vols) {
                        for (uint32_t i = 0; i < st.nvols; i++) {
                            const struct cb_vol *v = &CB.vols[i];
                            const struct meta_volume *mv = meta_volume(sm, v->volume);
                            st.vols[i].volume = v->volume;
                            st.vols[i].state = v->state;
                            st.vols[i].node = v->assigned_node;
                            st.vols[i].attempts = v->attempts;
                            st.vols[i].bytes_copied = v->bytes_copied;
                            st.vols[i].bytes_skipped = v->bytes_skipped;
                            st.vols[i].pin_pos =
                                (mv && mv->backup_pin_id == sm->backup_id) ? mv->backup_pin_pos : v->pin_pos;
                            st.total_bytes_copied += v->bytes_copied;
                        }
                    } else {
                        st.nvols = 0;
                    }
                }
            } else {
                st.wait_s = CBACKUP_DEFAULT_WAIT_S;
                st.nvols = sm->nbackup_vols;
                if (st.nvols > 0) {
                    st.vols = calloc(st.nvols, sizeof *st.vols);
                    if (st.vols) {
                        for (uint32_t i = 0; i < st.nvols; i++) {
                            const struct meta_volume *mv = meta_volume(sm, sm->backup_vols[i]);
                            st.vols[i].volume = sm->backup_vols[i];
                            st.vols[i].state = CBACKUP_VOL_PENDING;
                            st.vols[i].pin_pos =
                                (mv && mv->backup_pin_id == sm->backup_id) ? mv->backup_pin_pos : 0;
                        }
                    } else {
                        st.nvols = 0;
                    }
                }
            }
        }
    }
    size_t len = 0;
    uint8_t *enc = cbackup_status_encode(&st, &len);
    cbackup_status_free(&st);
    if (!enc) {
        cl_admin_reply(conn, reqid, CLUSTER_ERR_RETRY, NULL, 0);
        return;
    }
    cl_admin_reply(conn, reqid, 0, enc, len);
    free(enc);
}

/* ---- volume-leader replies (cluster thread) ---- */

void cbackup_on_vmsg(uint32_t from, const struct cluster_vmsg *m)
{
    if (!cl_leading() || !m)
        return;
    const struct meta_state *sm = cl_meta();
    uint64_t bid = m->epoch;
    if (!sm || !bid || sm->backup_id != bid || CB.active_id != bid)
        return;
    struct cb_vol *vi = cb_find_vol(m->volume);
    if (!vi || vi->state == CBACKUP_VOL_DONE)
        return;

    uint64_t now = cl_now_ns();
    if (m->kind == CL_VMSG_BACKUP_PIN) {
        if (vi->state == CBACKUP_VOL_PENDING) {
            vi->state = CBACKUP_VOL_COPYING;
            vi->assigned_node = from;
            vi->last_cmd_ns = now;
        }
        if (vi->assigned_node != from)
            return;
        vi->cut_started = 1;
        vi->needs_unpin = 0;
        vi->pin_pos = m->durable;
        const struct meta_volume *mv = meta_volume(sm, vi->volume);
        if (mv && mv->backup_pin_id == bid && mv->backup_pin_pos == vi->pin_pos) {
            vi->pin_pending = 0;
            return;
        }
        vi->pin_pending = 1;
        if (now >= vi->pin_prop_ns + 250 * CB_MS) {
            vi->pin_prop_ns = now;
            if (mv && mv->backup_pin_id == bid && mv->backup_pin_pos != vi->pin_pos)
                cb_propose_unpin_vol(vi->volume, bid);
            else
                cb_propose_pin_vol(vi->volume, bid, vi->pin_pos);
        }
        return;
    }

    if (m->kind == CL_VMSG_BACKUP_RESULT) {
        if (vi->state != CBACKUP_VOL_COPYING || vi->assigned_node != from)
            return; /* reject stale result from non-assigned node */
        int32_t rc = (int32_t)(int64_t)m->start;
        if (rc == 0) {
            vi->state = CBACKUP_VOL_DONE;
            vi->assigned_node = from;
            vi->bytes_copied = m->rid;
            vi->bytes_skipped = m->last_epoch;
            vi->pin_pending = 0;
            vi->needs_unpin = 0;
            vi->retry_after_ns = 0;
            atomic_fetch_add_explicit(&g_bytes_total, vi->bytes_copied, memory_order_relaxed);
            cl_say("backup %" PRIu64 ": volume %" PRIu32 " copied by node %" PRIu32 " (%" PRIu64 " bytes copied, %" PRIu64
                   " skipped)",
                   bid, vi->volume, from, vi->bytes_copied, vi->bytes_skipped);
        } else if (rc == TSDB_ERR_UNAVAILABLE && !vi->cut_started) {
            cl_say("backup %" PRIu64 ": volume %" PRIu32 " transient unavailable on node %" PRIu32
                   " before cut; backing off",
                   bid, vi->volume, from);
            vi->state = CBACKUP_VOL_PENDING;
            vi->assigned_node = 0;
            vi->pin_pending = 0;
            vi->retry_after_ns = now + CB_RETRY_BACKOFF_NS;
        } else {
            vi->attempts++;
            atomic_fetch_add_explicit(&g_vols_failed_total, 1, memory_order_relaxed);
            cl_say("backup %" PRIu64 ": volume %" PRIu32 " copy on node %" PRIu32 " failed (rc=%" PRId32 ", attempt %" PRIu32
                   "/%u)",
                   bid, vi->volume, from, rc, vi->attempts, CBACKUP_MAX_ATTEMPTS);
            vi->state = CBACKUP_VOL_PENDING;
            vi->assigned_node = 0;
            vi->pin_pending = 0;
            vi->cut_started = 0;
            vi->needs_unpin = 1;
            vi->unpin_prop_ns = 0;
            vi->retry_after_ns = now + CB_RETRY_BACKOFF_NS;
        }
    }
}

/* ---- Raft-leader resumable duty ---- */

static void cb_handle_worker_done(uint64_t now)
{
    struct cb_task done;
    if (!cb_worker_take_done(&done))
        return;

    int leading = cl_leading();
    const struct meta_state *sm = cl_meta();

    if (done.kind == CB_TASK_RELEASE_LOCK) {
        CB.release_inflight = 0;
        CB.sess_lock_held = 0;
        cb_task_clear(&done);
        return;
    }

    if (done.kind == CB_TASK_INIT_TARGET) {
        uint64_t conn = CB.init_conn;
        uint32_t reqid = CB.init_reqid;
        uint64_t term = CB.init_term;
        uint32_t wait_s = CB.init_wait_s;
        CB.init_inflight = 0;
        if (done.rc == 0)
            CB.sess_lock_held = 1;
        if (!leading || cl_term() != term) {
            const char *lp = cl_leader_peer();
            cl_admin_reply(conn, reqid, CLUSTER_ERR_NOTLEADER, lp, strlen(lp));
            cb_task_clear(&done);
            cb_request_release_lock();
            return;
        }
        if (done.rc != 0) {
            int32_t arc = done.rc == TSDB_ERR_INVALID ? META_ERR_INVALID : CLUSTER_ERR_STATE;
            cl_admin_reply(conn, reqid, arc, done.err, strlen(done.err));
            cb_task_clear(&done);
            return;
        }
        if (!sm || !sm->initialised || sm->restore_active || sm->backup_id != 0 ||
            meta_prepared(sm, NULL, NULL, NULL)) {
            const char *msg = "cluster state changed while preparing backup; retry";
            cl_admin_reply(conn, reqid, META_ERR_STATE, msg, strlen(msg));
            cb_task_clear(&done);
            cb_request_release_lock();
            return;
        }
        uint64_t id = done.adjusted_id ? done.adjusted_id : done.id;
        if (id <= sm->last_backup_id)
            id = sm->last_backup_id + 1;

        struct meta_entry e;
        meta_entry_init(&e);
        meta_op_backup_start(&e, id, done.dir, done.vols, done.nvols, cl_wall_ms());
        char id_str[32];
        snprintf(id_str, sizeof id_str, "%" PRIu64, id);
        CB.pending_start_id = id;
        CB.pending_start_term = term;
        CB.pending_wait_s = wait_s;
        int prc = cl_propose_reply(&e, conn, reqid, 0, id_str);
        meta_entry_free(&e);
        if (prc != 0) {
            /* propose_ex already sent the admin error reply when conn != 0 */
            CB.pending_start_id = 0;
            CB.pending_start_term = 0;
            CB.pending_wait_s = 0;
            cb_request_release_lock();
        }
        cb_task_clear(&done);
        return;
    }

    if (done.kind == CB_TASK_SCAN_RESUME) {
        CB.scan_inflight = 0;
        if (done.rc == 0)
            CB.sess_lock_held = 1;
        if (leading && done.term == cl_term() && sm && sm->backup_id == done.id && CB.active_id == done.id) {
            if (done.rc != 0) {
                cb_propose_abort(done.id, done.err, now);
            } else {
                CB.scanned = 1;
                uint32_t already = 0;
                for (uint32_t i = 0; i < done.nvols; i++) {
                    if (done.vol_done && done.vol_done[i]) {
                        struct cb_vol *vi = cb_find_vol(done.vols[i]);
                        if (vi) {
                            vi->state = CBACKUP_VOL_DONE;
                            already++;
                        }
                    }
                }
                cl_say("backup %" PRIu64 ": resumed on new Raft leader (%" PRIu32 "/%" PRIu32 " volumes already on target)",
                       done.id, already, CB.nvols);
            }
        } else if (done.rc == 0) {
            cb_request_release_lock();
        }
        cb_task_clear(&done);
        return;
    }

    if (done.kind == CB_TASK_FINALIZE) {
        CB.finalize_inflight = 0;
        if (leading && done.term == cl_term() && sm && sm->backup_id == done.id && CB.active_id == done.id) {
            if (done.rc != 0) {
                cb_propose_abort(done.id, done.err, now);
            } else {
                uint64_t sum_copied = 0;
                for (uint32_t i = 0; i < CB.nvols; i++)
                    sum_copied += CB.vols[i].bytes_copied;
                CB.last_done_id = done.id;
                CB.last_done_bytes = sum_copied;
                struct meta_entry e;
                meta_entry_init(&e);
                meta_op_backup_done(&e, done.id, cl_wall_ms());
                if (cl_propose(&e) == 0) {
                    CB.done_proposed_ns = now;
                    cl_say("backup %" PRIu64 ": MANIFEST written; proposing BACKUP_DONE", done.id);
                }
                meta_entry_free(&e);
            }
        }
        cb_task_clear(&done);
        return;
    }

    cb_task_clear(&done);
}

void cbackup_duty(uint64_t now)
{
    cb_handle_worker_done(now);

    if (!cl_leading()) {
        if (CB.active_id != 0)
            cb_clear_active();
        CB.pending_start_id = 0;
        CB.pending_start_term = 0;
        CB.pending_wait_s = 0;
        cb_request_release_lock();
        return;
    }

    const struct meta_state *sm = cl_meta();
    if (!sm || !sm->initialised)
        return;

    if (CB.pending_start_id && cl_term() != CB.pending_start_term) {
        CB.pending_start_id = 0;
        CB.pending_start_term = 0;
        CB.pending_wait_s = 0;
    }

    /* Expire any backup pins past expires_ms. */
    cb_expire_pins(sm, now);

    if (sm->backup_id == 0) {
        if (CB.active_id != 0)
            cb_clear_active();
        if (!CB.init_inflight && CB.pending_start_id == 0)
            cb_request_release_lock();
        return;
    }

    /* Adopt or resume active backup from committed meta_state. */
    if (CB.active_id != sm->backup_id) {
        cb_clear_active();
        CB.active_id = sm->backup_id;
        CB.started_ms = sm->backup_started_ms;
        snprintf(CB.dir, sizeof CB.dir, "%s", sm->backup_dir);
        CB.nvols = sm->nbackup_vols;
        if (CB.nvols > 0) {
            CB.vols = calloc(CB.nvols, sizeof *CB.vols);
            if (!CB.vols) {
                CB.nvols = 0;
                return;
            }
            for (uint32_t i = 0; i < CB.nvols; i++) {
                CB.vols[i].volume = sm->backup_vols[i];
                CB.vols[i].state = CBACKUP_VOL_PENDING;
            }
        }
        if (CB.pending_start_id == sm->backup_id) {
            CB.wait_s = CB.pending_wait_s ? CB.pending_wait_s : CBACKUP_DEFAULT_WAIT_S;
            CB.pending_start_id = 0;
            CB.pending_start_term = 0;
            CB.pending_wait_s = 0;
            CB.scanned = 1; /* fresh backup started on this Raft leader */
            cl_say("backup %" PRIu64 ": started (%" PRIu32 " volumes -> %s, wait %" PRIu32 " s)", CB.active_id,
                   CB.nvols, CB.dir, CB.wait_s);
        } else {
            CB.wait_s = CBACKUP_DEFAULT_WAIT_S;
            CB.scanned = 0; /* Raft leader failover: scan target for already-completed v<N>.man */
        }
    }

    if (!CB.scanned) {
        if (!CB.scan_inflight && cb_worker_idle()) {
            struct cb_task task;
            memset(&task, 0, sizeof task);
            task.kind = CB_TASK_SCAN_RESUME;
            task.id = CB.active_id;
            task.term = cl_term();
            memcpy(task.cluster_uuid, sm->uuid, 16);
            snprintf(task.dir, sizeof task.dir, "%s", CB.dir);
            task.nvols = CB.nvols;
            if (CB.nvols > 0) {
                task.vols = malloc((size_t)CB.nvols * sizeof *task.vols);
                if (!task.vols)
                    return;
                for (uint32_t i = 0; i < CB.nvols; i++)
                    task.vols[i] = CB.vols[i].volume;
            }
            if (cb_worker_submit(&task) == 0)
                CB.scan_inflight = 1;
            else
                cb_task_clear(&task);
        }
        return;
    }

    if (CB.done_proposed_ns) {
        if (now < CB.done_proposed_ns + CB_PROP_RETRY_NS)
            return;
        CB.done_proposed_ns = 0;
    }
    if (CB.abort_proposed_ns) {
        if (now < CB.abort_proposed_ns + CB_PROP_RETRY_NS)
            return;
        CB.abort_proposed_ns = 0;
    }

    /* Monitor active copies first so dead workers release slots before dispatching. */
    uint32_t done_count = 0;
    for (uint32_t i = 0; i < CB.nvols; i++) {
        struct cb_vol *vi = &CB.vols[i];
        if (vi->state == CBACKUP_VOL_DONE) {
            done_count++;
            continue;
        }
        if (vi->state != CBACKUP_VOL_COPYING)
            continue;

        const struct meta_member *wm = meta_member(sm, vi->assigned_node);
        int worker_up = wm && wm->state == META_UP && cl_heard_fresh(vi->assigned_node, now);
        if (!worker_up) {
            vi->attempts++;
            atomic_fetch_add_explicit(&g_vols_failed_total, 1, memory_order_relaxed);
            cl_say("backup %" PRIu64 ": volume %" PRIu32 " worker node %" PRIu32
                   " went down mid-copy (attempt %" PRIu32 "/%u); will retry on new leader",
                   CB.active_id, vi->volume, vi->assigned_node, vi->attempts, CBACKUP_MAX_ATTEMPTS);
            vi->state = CBACKUP_VOL_PENDING;
            vi->assigned_node = 0;
            vi->pin_pending = 0;
            vi->cut_started = 0;
            vi->needs_unpin = 1;
            vi->unpin_prop_ns = 0;
            vi->retry_after_ns = now + CB_RETRY_BACKOFF_NS;
            continue;
        }

        const struct meta_volume *mv = meta_volume(sm, vi->volume);
        /* If volume leadership changed before this worker ever started a cut, re-dispatch to the new leader without
         * burning an attempt (the old node ignored the stale-epoch command). */
        if (!vi->cut_started && mv && mv->leader != vi->assigned_node && now >= vi->last_cmd_ns + CB_RETRY_BACKOFF_NS) {
            vi->state = CBACKUP_VOL_PENDING;
            vi->assigned_node = 0;
            vi->pin_pending = 0;
            vi->retry_after_ns = 0;
            continue;
        }
        if (vi->pin_pending && mv) {
            if (mv->backup_pin_id == CB.active_id && mv->backup_pin_pos == vi->pin_pos) {
                vi->pin_pending = 0;
            } else if (now >= vi->pin_prop_ns + 1000 * CB_MS) {
                vi->pin_prop_ns = now;
                if (mv->backup_pin_id == CB.active_id && mv->backup_pin_pos != vi->pin_pos)
                    cb_propose_unpin_vol(vi->volume, CB.active_id);
                else
                    cb_propose_pin_vol(vi->volume, CB.active_id, vi->pin_pos);
            }
        }

        /* Periodically re-send CL_VOLCMD_BACKUP to the assigned worker (idempotent: recovers dropped frames). */
        if (now >= vi->last_cmd_ns + CB_RESEND_NS) {
            struct cluster_volcmd cmd;
            memset(&cmd, 0, sizeof cmd);
            cmd.kind = CL_VOLCMD_BACKUP;
            cmd.volume = vi->volume;
            cmd.epoch = mv ? mv->epoch : 0;
            cmd.node = cl_self();
            cmd.arg = CB.active_id;
            snprintf(cmd.dir, sizeof cmd.dir, "%s", CB.dir);
            if (cl_volcmd_send(vi->assigned_node, &cmd) == 0)
                vi->last_cmd_ns = now;
        }
    }

    /* Check completion (or planted mutant donebeforeall). */
    int ready_finalize = (done_count == CB.nvols);
#ifdef TSDB_TEST_HOOKS
    if (cl_mutant_donebeforeall() && CB.nvols > 1 && done_count >= 1)
        ready_finalize = 1;
#endif
    if (ready_finalize) {
        if (!CB.finalize_inflight && cb_worker_idle()) {
            uint8_t *snap = NULL;
            size_t snap_len = 0;
            if (meta_snapshot_encode(sm, &snap, &snap_len) != META_OK)
                return;
            uint32_t *fvols = NULL;
            uint32_t nfvols = 0;
            if (done_count > 0) {
                fvols = malloc((size_t)done_count * sizeof *fvols);
                if (!fvols) {
                    free(snap);
                    return;
                }
                for (uint32_t i = 0; i < CB.nvols; i++) {
                    if (CB.vols[i].state == CBACKUP_VOL_DONE)
                        fvols[nfvols++] = CB.vols[i].volume;
                }
            }
            struct cb_task task;
            memset(&task, 0, sizeof task);
            task.kind = CB_TASK_FINALIZE;
            task.id = CB.active_id;
            task.term = cl_term();
            task.created_ms = cl_wall_ms();
            memcpy(task.cluster_uuid, sm->uuid, 16);
            snprintf(task.dir, sizeof task.dir, "%s", CB.dir);
            task.vols = fvols;
            task.nvols = nfvols;
            task.meta_snap = snap;
            task.meta_len = snap_len;
            if (cb_worker_submit(&task) == 0)
                CB.finalize_inflight = 1;
            else
                cb_task_clear(&task);
        }
        return;
    }

    /* Dispatch pending volumes (bounded by backup_max = 1 active volume per server). */
    for (uint32_t i = 0; i < CB.nvols; i++) {
        struct cb_vol *vi = &CB.vols[i];
        if (vi->state != CBACKUP_VOL_PENDING)
            continue;

        if (vi->attempts >= CBACKUP_MAX_ATTEMPTS) {
            char reason[META_BACKUP_REASON_MAX];
            snprintf(reason, sizeof reason, "volume %" PRIu32 " failed %u backup attempts", vi->volume,
                     CBACKUP_MAX_ATTEMPTS);
            cb_propose_abort(CB.active_id, reason, now);
            return;
        }

        if (vi->retry_after_ns && now < vi->retry_after_ns)
            continue;

        const struct meta_volume *mv = meta_volume(sm, vi->volume);
        if (!mv) {
            char reason[META_BACKUP_REASON_MAX];
            snprintf(reason, sizeof reason, "volume %" PRIu32 " no longer exists", vi->volume);
            cb_propose_abort(CB.active_id, reason, now);
            return;
        }

        uint32_t ldr = mv->leader;
        const struct meta_member *lm = ldr ? meta_member(sm, ldr) : NULL;
        int ldr_ok = lm && lm->state == META_UP && cl_heard_fresh(ldr, now);

        /* Clear a pin left by a dead/failed worker (or when the volume has no live leader) before dispatching a fresh
         * cut. After Raft leader failover (SCAN_RESUME), an UP leader may still be actively copying under that pin, so
         * re-dispatch without unpinning first. */
        if (mv->backup_pin_id == CB.active_id && (vi->needs_unpin || !ldr_ok)) {
            if (now >= vi->unpin_prop_ns + 1000 * CB_MS) {
                vi->unpin_prop_ns = now;
                cb_propose_unpin_vol(vi->volume, CB.active_id);
            }
            continue;
        }

        if (!ldr_ok) {
            if (vi->leaderless_since_ns == 0)
                vi->leaderless_since_ns = now;
            if (now >= vi->leaderless_since_ns + (uint64_t)CB.wait_s * CB_SEC) {
                atomic_fetch_add_explicit(&g_vols_failed_total, 1, memory_order_relaxed);
                char reason[META_BACKUP_REASON_MAX];
                snprintf(reason, sizeof reason, "volume %" PRIu32 " leaderless past wait_s (%" PRIu32 " s)", vi->volume,
                         CB.wait_s);
                cb_propose_abort(CB.active_id, reason, now);
                return;
            }
            continue;
        }
        vi->leaderless_since_ns = 0;

        if (cb_node_busy_copying(ldr))
            continue;

#ifdef TSDB_TEST_HOOKS
        /* Planted bug (donebeforeall): dispatch only the first volume so it finishes alone and triggers early DONE. */
        if (cl_mutant_donebeforeall() && CB.nvols > 1 && i > 0)
            continue;
#endif

        struct cluster_volcmd cmd;
        memset(&cmd, 0, sizeof cmd);
        cmd.kind = CL_VOLCMD_BACKUP;
        cmd.volume = vi->volume;
        cmd.epoch = mv->epoch;
        cmd.node = cl_self();
        cmd.arg = CB.active_id;
        snprintf(cmd.dir, sizeof cmd.dir, "%s", CB.dir);
        if (cl_volcmd_send(ldr, &cmd) == 0) {
            cl_say("backup %" PRIu64 ": dispatched volume %" PRIu32 " to leader node %" PRIu32 " (epoch %" PRIu64 ")",
                   CB.active_id, vi->volume, ldr, mv->epoch);
            vi->state = CBACKUP_VOL_COPYING;
            vi->assigned_node = ldr;
            vi->last_cmd_ns = now;
            vi->pin_pending = 0;
            vi->cut_started = (mv->backup_pin_id == CB.active_id && !vi->needs_unpin) ? 1 : 0;
            vi->retry_after_ns = 0;
        }
    }
}
