/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Durable change-feed slots (step F4, docs/design-cdc.md §2.7).
 *
 * Locking discipline:
 *  - `slot_op_mu` serializes multi-volume slot lifecycle operations (create, reset, drop).
 *  - `db->feed_lock` is a pure leaf mutex guarding `db->fslots_tbl`, NEVER held across WAL I/O
 *    (`wal_markers_mk_at`), `FEEDSLOTS` writes (`fslots_checkpoint`), or directory fsyncs.
 *  - Every `MK_FEED_SLOT` marker is made durable via `wal_markers_mk_at` (which runs `wal_commit`)
 *    before `fslot_table_apply` updates the in-memory table, so `tbl->last_fno` is always <= `wal_durable`.
 */
#include "feedslot.h"
#include "feedlog.h"
#include "internal.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define FSL_TBL_MAGIC 0x314c5346u /* "FSL1" little endian */
#define FSL_TBL_HDR 16u
#define FSL_ENT_HDR 56u

_Atomic int feed_slot_sync_ms = FEED_SLOT_SYNC_DEFAULT_MS;

static pthread_mutex_t slot_op_mu = PTHREAD_MUTEX_INITIALIZER;

void feedslot_op_lock(void) { pthread_mutex_lock(&slot_op_mu); }
void feedslot_op_unlock(void) { pthread_mutex_unlock(&slot_op_mu); }

/* --------------------------------------------------------- validation & helpers */

bool feedslot_name_valid(const char *name, size_t len)
{
    if (!name || len == 0 || len > TSDB_FEED_SLOT_NAME_MAX)
        return false;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)name[i];
        bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
                  c == '-' || c == '.' || c == ':' || c == '@' || c == '/';
        if (!ok)
            return false;
    }
    return true;
}

static bool owner_valid(const char *owner)
{
    if (!owner || !*owner)
        return true;
    size_t n = strlen(owner);
    return n <= TSDB_FEED_SLOT_NAME_MAX;
}

static uint64_t feed_now_eng(eng *db)
{
    pthread_mutex_lock(&db->flush_lock);
    pthread_mutex_lock(&db->publish_lock);
    uint64_t now = eng_feed_deliverable_fno(db);
    pthread_mutex_unlock(&db->publish_lock);
    pthread_mutex_unlock(&db->flush_lock);
    pthread_mutex_lock(&db->feed_lock);
    uint64_t fl = db->feed_floor_event;
    pthread_mutex_unlock(&db->feed_lock);
    return now > fl ? now : fl;
}

static fslot_entry *tbl_find(fslot_table *t, const char *name, size_t len)
{
    if (!t)
        return NULL;
    for (size_t i = 0; i < t->nslots; i++)
        if (strlen(t->slots[i].name) == len && memcmp(t->slots[i].name, name, len) == 0)
            return &t->slots[i];
    return NULL;
}

static const fslot_entry *tbl_find_const(const fslot_table *t, const char *name, size_t len)
{
    if (!t)
        return NULL;
    for (size_t i = 0; i < t->nslots; i++)
        if (strlen(t->slots[i].name) == len && memcmp(t->slots[i].name, name, len) == 0)
            return &t->slots[i];
    return NULL;
}

static void entry_free(fslot_entry *e)
{
    free(e->vols);
    e->vols = NULL;
    e->nvols = 0;
}

void fslot_table_free(fslot_table *t)
{
    if (!t)
        return;
    for (size_t i = 0; i < t->nslots; i++)
        entry_free(&t->slots[i]);
    free(t->slots);
    t->slots = NULL;
    t->nslots = t->cap = 0;
}

static size_t entry_encoded_size(const fslot_entry *e)
{
    return FSL_ENT_HDR + e->nvols * 4 + strlen(e->name) + strlen(e->owner);
}

static size_t table_encoded_size(const fslot_table *t)
{
    if (!t || (t->nslots == 0 && t->next_id == 0))
        return 0;
    size_t sz = FSL_TBL_HDR;
    for (size_t i = 0; i < t->nslots; i++)
        sz += entry_encoded_size(&t->slots[i]);
    return sz;
}

int fslot_table_encode(const fslot_table *t, uint8_t *buf, size_t cap, uint32_t *len_out)
{
    *len_out = 0;
    size_t need = table_encoded_size(t);
    if (need == 0)
        return 0;
    if (need > cap || need > FEED_SLOT_BODY_MAX)
        return TSDB_ERR_NOMEM;
    uint32_t magic = FSL_TBL_MAGIC;
    uint32_t n = (uint32_t)t->nslots;
    memcpy(buf, &magic, 4);
    memcpy(buf + 4, &n, 4);
    memcpy(buf + 8, &t->next_id, 8);
    size_t at = FSL_TBL_HDR;
    for (size_t i = 0; i < t->nslots; i++) {
        const fslot_entry *e = &t->slots[i];
        uint16_t nl = (uint16_t)strlen(e->name);
        uint16_t ol = (uint16_t)strlen(e->owner);
        uint32_t nv = (uint32_t)e->nvols;
        uint8_t *q = buf + at;
        memcpy(q, &e->slot_id, 8);
        memcpy(q + 8, &e->event, 8);
        memcpy(q + 16, &e->check, 4);
        q[20] = e->state;
        q[21] = e->inv_reason;
        memcpy(q + 22, &e->flags, 2);
        memcpy(q + 24, &e->max_age_s, 8);
        memcpy(q + 32, &e->max_bytes, 8);
        memcpy(q + 40, &nl, 2);
        memcpy(q + 42, &ol, 2);
        memcpy(q + 44, &nv, 4);
        memcpy(q + 48, &e->feed_id, 8);
        at += FSL_ENT_HDR;
        if (nv) {
            memcpy(buf + at, e->vols, (size_t)nv * 4);
            at += (size_t)nv * 4;
        }
        memcpy(buf + at, e->name, nl);
        at += nl;
        if (ol) {
            memcpy(buf + at, e->owner, ol);
            at += ol;
        }
    }
    *len_out = (uint32_t)at;
    return 0;
}

int fslot_table_decode(fslot_table *t, const uint8_t *buf, size_t len)
{
    fslot_table_free(t);
    memset(t, 0, sizeof *t);
    if (len == 0)
        return 0;
    if (len < FSL_TBL_HDR)
        return TSDB_ERR_CORRUPT;
    uint32_t magic = 0, n = 0;
    memcpy(&magic, buf, 4);
    memcpy(&n, buf + 4, 4);
    memcpy(&t->next_id, buf + 8, 8);
    if (magic != FSL_TBL_MAGIC || n > 128)
        return TSDB_ERR_CORRUPT;
    if (n > 0) {
        t->slots = calloc(n, sizeof *t->slots);
        if (!t->slots)
            return TSDB_ERR_NOMEM;
        t->cap = n;
    }
    size_t at = FSL_TBL_HDR;
    for (uint32_t i = 0; i < n; i++) {
        if (len - at < FSL_ENT_HDR)
            goto corrupt;
        const uint8_t *q = buf + at;
        fslot_entry e;
        memset(&e, 0, sizeof e);
        uint16_t nl = 0, ol = 0;
        uint32_t nv = 0;
        memcpy(&e.slot_id, q, 8);
        memcpy(&e.event, q + 8, 8);
        memcpy(&e.check, q + 16, 4);
        e.state = q[20];
        e.inv_reason = q[21];
        memcpy(&e.flags, q + 22, 2);
        memcpy(&e.max_age_s, q + 24, 8);
        memcpy(&e.max_bytes, q + 32, 8);
        memcpy(&nl, q + 40, 2);
        memcpy(&ol, q + 42, 2);
        memcpy(&nv, q + 44, 4);
        memcpy(&e.feed_id, q + 48, 8);
        at += FSL_ENT_HDR;
        if (e.slot_id == 0 || e.state > TSDB_FEED_SLOT_CREATING || e.inv_reason > TSDB_FEED_SLOT_INV_FREE ||
            nl == 0 || nl > TSDB_FEED_SLOT_NAME_MAX || ol > TSDB_FEED_SLOT_NAME_MAX || nv > MK_FSLOT_VOLS_MAX ||
            len - at < (size_t)nv * 4 + nl + ol)
            goto corrupt;
        if (nv) {
            e.vols = malloc((size_t)nv * 4);
            if (!e.vols) {
                fslot_table_free(t);
                return TSDB_ERR_NOMEM;
            }
            memcpy(e.vols, buf + at, (size_t)nv * 4);
            e.nvols = nv;
            at += (size_t)nv * 4;
        }
        memcpy(e.name, buf + at, nl);
        e.name[nl] = '\0';
        at += nl;
        if (ol) {
            memcpy(e.owner, buf + at, ol);
            e.owner[ol] = '\0';
            at += ol;
        }
        if (!feedslot_name_valid(e.name, nl)) {
            entry_free(&e);
            goto corrupt;
        }
        e.pend_event = e.event;
        e.pend_check = e.check;
        t->slots[t->nslots++] = e;
        if (e.slot_id > t->next_id)
            t->next_id = e.slot_id;
    }
    if (at != len)
        goto corrupt;
    return 0;
corrupt:
    fslot_table_free(t);
    return TSDB_ERR_CORRUPT;
}

int fslot_table_apply(fslot_table *t, const mk_feed_slot *fs, uint64_t marker_fno)
{
    if (!t || !fs)
        return TSDB_ERR_INVALID;
    if (fs->slot_id > t->next_id)
        t->next_id = fs->slot_id;
    if (marker_fno > t->last_fno)
        t->last_fno = marker_fno;
    fslot_entry *e = tbl_find(t, fs->name, fs->name_len);
    switch (fs->op) {
    case MK_FSLOT_CREATE: {
        if (e && e->slot_id >= fs->slot_id)
            return 0; /* already applied (or newer incarnation) */
        uint32_t *new_vols = NULL;
        if (fs->nvols) {
            new_vols = malloc((size_t)fs->nvols * 4);
            if (!new_vols)
                return TSDB_ERR_NOMEM;
            for (uint32_t i = 0; i < fs->nvols; i++)
                new_vols[i] = mk_fslot_vol_at(fs->vols, i);
        }
        if (!e) {
            if (t->nslots == t->cap) {
                size_t nc = t->cap ? t->cap * 2 : 8;
                fslot_entry *ns = realloc(t->slots, nc * sizeof *ns);
                if (!ns) {
                    free(new_vols);
                    return TSDB_ERR_NOMEM;
                }
                t->slots = ns;
                t->cap = nc;
            }
            e = &t->slots[t->nslots++];
            memset(e, 0, sizeof *e);
        } else {
            entry_free(e);
            memset(e, 0, sizeof *e);
        }
        memcpy(e->name, fs->name, fs->name_len);
        e->name[fs->name_len] = '\0';
        if (fs->owner_len) {
            memcpy(e->owner, fs->owner, fs->owner_len);
            e->owner[fs->owner_len] = '\0';
        }
        e->slot_id = fs->slot_id;
        e->feed_id = fs->feed_id;
        e->event = e->pend_event = fs->event;
        e->check = e->pend_check = fs->check;
        e->flags = (uint16_t)(fs->sflags & TSDB_FEED_SLOT_ALL_VOLUMES);
        e->state = (fs->sflags & 4u) ? TSDB_FEED_SLOT_CREATING : TSDB_FEED_SLOT_ACTIVE;
        e->inv_reason = TSDB_FEED_SLOT_INV_NONE;
        e->max_age_s = fs->max_age_s > 0 ? fs->max_age_s : TSDB_FEED_SLOT_DEF_AGE_S;
        e->max_bytes = fs->max_bytes > 0 ? fs->max_bytes : TSDB_FEED_SLOT_DEF_BYTES;
        e->vols = new_vols;
        e->nvols = fs->nvols;
        t->dirty = true;
        return 0;
    }
    case MK_FSLOT_READY:
        if (e && e->slot_id == fs->slot_id && e->state == TSDB_FEED_SLOT_CREATING) {
            e->state = TSDB_FEED_SLOT_ACTIVE;
            t->dirty = true;
        }
        return 0;
    case MK_FSLOT_ADVANCE:
        if (e && e->slot_id == fs->slot_id && e->state != TSDB_FEED_SLOT_INVALID) {
            if (fs->event > e->event) {
                e->event = fs->event;
                e->check = fs->check;
                if (e->pend_event < e->event) {
                    e->pend_event = e->event;
                    e->pend_check = e->check;
                }
                t->dirty = true;
            }
            if ((fs->sflags & TSDB_FEED_SLOT_RESYNCED) && e->state == TSDB_FEED_SLOT_RESYNCING) {
                e->state = TSDB_FEED_SLOT_ACTIVE;
                t->dirty = true;
            }
        }
        return 0;
#define FSLOT_RESET_CAPS_ONLY 1u /* MK_FSLOT_RESET sflags: update root registry caps only, keep root cursor/state */

    case MK_FSLOT_RESET:
        if (!(fs->sflags & FSLOT_RESET_CAPS_ONLY) && (!e || e->slot_id < fs->slot_id)) {
            if (!e) {
                if (t->nslots == t->cap) {
                    size_t nc = t->cap ? t->cap * 2 : 8;
                    fslot_entry *ns = realloc(t->slots, nc * sizeof *ns);
                    if (!ns)
                        return TSDB_ERR_NOMEM;
                    t->slots = ns;
                    t->cap = nc;
                }
                e = &t->slots[t->nslots++];
                memset(e, 0, sizeof *e);
            } else {
                entry_free(e);
                memset(e, 0, sizeof *e);
            }
            memcpy(e->name, fs->name, fs->name_len);
            e->name[fs->name_len] = '\0';
            if (fs->owner_len) {
                memcpy(e->owner, fs->owner, fs->owner_len);
                e->owner[fs->owner_len] = '\0';
            }
            e->slot_id = fs->slot_id;
            e->feed_id = fs->feed_id;
            e->event = e->pend_event = fs->event;
            e->check = e->pend_check = fs->check;
            e->flags = (uint16_t)(fs->sflags & TSDB_FEED_SLOT_ALL_VOLUMES);
            e->state = TSDB_FEED_SLOT_RESYNCING;
            e->inv_reason = TSDB_FEED_SLOT_INV_NONE;
            e->max_age_s = fs->max_age_s > 0 ? fs->max_age_s : TSDB_FEED_SLOT_DEF_AGE_S;
            e->max_bytes = fs->max_bytes > 0 ? fs->max_bytes : TSDB_FEED_SLOT_DEF_BYTES;
            t->dirty = true;
            return 0;
        }
        if (e && e->slot_id == fs->slot_id) {
            if (fs->max_age_s > 0)
                e->max_age_s = fs->max_age_s;
            if (fs->max_bytes > 0)
                e->max_bytes = fs->max_bytes;
            if (!(fs->sflags & FSLOT_RESET_CAPS_ONLY)) {
                if (fs->feed_id)
                    e->feed_id = fs->feed_id;
                e->event = e->pend_event = fs->event;
                e->check = e->pend_check = fs->check;
                e->pend_dirty = false;
                e->pend_resynced = false;
                e->state = TSDB_FEED_SLOT_RESYNCING;
                e->inv_reason = TSDB_FEED_SLOT_INV_NONE;
            }
            t->dirty = true;
        }
        return 0;
    case MK_FSLOT_INVALIDATE:
        if (e && e->slot_id == fs->slot_id && e->state != TSDB_FEED_SLOT_INVALID) {
            e->state = TSDB_FEED_SLOT_INVALID;
            e->inv_reason = fs->reason;
            e->pend_dirty = false;
            t->dirty = true;
        }
        return 0;
    case MK_FSLOT_DROP:
        if (e && e->slot_id <= fs->slot_id) {
            size_t idx = (size_t)(e - t->slots);
            entry_free(e);
            if (idx + 1 < t->nslots)
                memmove(&t->slots[idx], &t->slots[idx + 1], (t->nslots - idx - 1) * sizeof *t->slots);
            t->nslots--;
            t->dirty = true;
        }
        return 0;
    default:
        return 0;
    }
}

/* --------------------------------------------------------- engine table hooks */

static fslot_table *eng_tbl_ensure_locked(eng *db)
{
    if (!db->fslots_tbl)
        db->fslots_tbl = calloc(1, sizeof *db->fslots_tbl);
    return db->fslots_tbl;
}

void feedslot_eng_free(eng *db)
{
    if (!db)
        return;
    pthread_mutex_lock(&db->feed_lock);
    if (db->fslots_tbl) {
        fslot_table_free(db->fslots_tbl);
        free(db->fslots_tbl);
        db->fslots_tbl = NULL;
    }
    pthread_mutex_unlock(&db->feed_lock);
}

int feedslot_eng_load_body(eng *db, const uint8_t *body, size_t body_len, uint64_t ckpt_fno)
{
    fslot_table tmp;
    memset(&tmp, 0, sizeof tmp);
    int rc = fslot_table_decode(&tmp, body, body_len);
    if (rc)
        return rc;
    tmp.last_fno = ckpt_fno;
    tmp.dirty = false;
    pthread_mutex_lock(&db->feed_lock);
    fslot_table *t = eng_tbl_ensure_locked(db);
    if (!t) {
        pthread_mutex_unlock(&db->feed_lock);
        fslot_table_free(&tmp);
        return TSDB_ERR_NOMEM;
    }
    fslot_table_free(t);
    *t = tmp;
    pthread_mutex_unlock(&db->feed_lock);
    return 0;
}

int feedslot_eng_encode_locked(const eng *db, uint8_t *buf, size_t cap, uint32_t *len_out, uint64_t *ckpt_fno)
{
    *len_out = 0;
    if (!db->fslots_tbl)
        return 0;
    if (db->fslots_tbl->last_fno > *ckpt_fno)
        *ckpt_fno = db->fslots_tbl->last_fno;
    return fslot_table_encode(db->fslots_tbl, buf, cap, len_out);
}

bool feedslot_eng_dirty_locked(const eng *db)
{
    return db && db->fslots_tbl && db->fslots_tbl->dirty;
}

void feedslot_eng_mark_clean_locked(eng *db, uint64_t ckpt_fno)
{
    if (db && db->fslots_tbl) {
        if (db->fslots_tbl->last_fno <= ckpt_fno)
            db->fslots_tbl->dirty = false;
    }
}

/* --------------------------------------------------------- WAL tail replay */

static int cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return x < y ? -1 : x > y ? 1 : 0;
}

static int open_seg_retry(int dirfd, uint64_t seq, bool *sealed_out)
{
    char name[64];
    for (int attempt = 0; attempt < 3; attempt++) {
        fwal_name(name, sizeof name, seq);
        int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd >= 0) {
            if (sealed_out)
                *sealed_out = true;
            return fd;
        }
        if (errno != ENOENT)
            return -1;
        wal_name(name, sizeof name, seq);
        fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd >= 0) {
            if (sealed_out)
                *sealed_out = false;
            return fd;
        }
        if (errno != ENOENT)
            return -1;
    }
    errno = ENOENT;
    return -1;
}

static int seg_push_u64(uint64_t **a, size_t *n, size_t *cap, uint64_t seq)
{
    if (*n == *cap) {
        size_t nc = *cap ? *cap * 2 : 16;
        uint64_t *na = realloc(*a, nc * sizeof *na);
        if (!na)
            return TSDB_ERR_NOMEM;
        *a = na;
        *cap = nc;
    }
    (*a)[(*n)++] = seq;
    return 0;
}

static int list_eng_segs(eng *db, uint64_t **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    uint64_t *a = NULL;
    size_t n = 0, cap = 0;
    int rc = 0;
    if (!db->opt.read_only) {
        /* Union wsegs and fidx with readdir so a concurrent wal_N -> fwal_N rename across ext4 htree buckets
         * cannot hide segment N. */
        pthread_mutex_lock(&db->wsegs_mu);
        for (size_t i = 0; rc == 0 && i < db->nwsegs; i++)
            rc = seg_push_u64(&a, &n, &cap, db->wsegs[i].seq);
        pthread_mutex_unlock(&db->wsegs_mu);
        if (rc == 0 && db->rp)
            rc = replica_list_segs(db, 0, &a, &n, &cap);
        pthread_mutex_lock(&db->feed_lock);
        for (size_t i = 0; rc == 0 && i < db->nfidx; i++)
            rc = seg_push_u64(&a, &n, &cap, db->fidx[i].seq);
        pthread_mutex_unlock(&db->feed_lock);
        if (rc) {
            free(a);
            return rc;
        }
    }
    DIR *d = dir_open_own(db->dirfd);
    if (!d) {
        free(a);
        return TSDB_ERR_IO;
    }
    struct dirent *e;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        uint64_t seq = 0;
        bool match = false;
        if (fwal_file_name(e->d_name) && sscanf(e->d_name, "fwal_%" SCNx64 ".log", &seq) == 1)
            match = true;
        else if (strncmp(e->d_name, "wal_", 4) == 0 && strlen(e->d_name) == 24 &&
                 strspn(e->d_name + 4, "0123456789abcdef") == 16 && strcmp(e->d_name + 20, ".log") == 0 &&
                 sscanf(e->d_name, "wal_%" SCNx64 ".log", &seq) == 1)
            match = true;
        if (!match)
            continue;
        rc = seg_push_u64(&a, &n, &cap, seq);
    }
    int err = errno;
    closedir(d);
    if (rc || err) {
        free(a);
        return rc ? rc : TSDB_ERR_IO;
    }
    if (n > 1) {
        qsort(a, n, sizeof *a, cmp_u64);
        size_t u = 1;
        for (size_t i = 1; i < n; i++)
            if (a[i] != a[u - 1])
                a[u++] = a[i];
        n = u;
    }
    *out = a;
    *nout = n;
    return 0;
}

static int replay_seg_slots(int dirfd, uint64_t seq, uint64_t after_fno, uint64_t max_fno, uint64_t max_off,
                            fslot_table *tbl, bool *skipped_enoent)
{
    bool sealed = false;
    int fd = open_seg_retry(dirfd, seq, &sealed);
    if (fd < 0) {
        if (errno == ENOENT) {
            if (skipped_enoent)
                *skipped_enoent = true;
            return 0;
        }
        return TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size < 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint64_t limit = (uint64_t)st.st_size;
    if (!sealed && max_off < limit)
        limit = max_off;
    uint64_t off = 0;
    uint8_t h[WAL_HDR];
    int rc = 0;
    while (rc == 0 && limit - off >= WAL_HDR) {
        ssize_t r = pread(fd, h, WAL_HDR, (off_t)off);
        if (r != (ssize_t)WAL_HDR)
            break;
        uint32_t w = load32(h), kind = w >> 28, n = w & 0x0fffffffu;
        size_t body = kind == WAL_KIND_ROWS ? (size_t)n * WAL_ROW
                                            : (kind == WAL_KIND_MARKER || kind == WAL_KIND_COL) ? n : (size_t)-1;
        if (body == (size_t)-1 || n == 0 || !wal_head_valid(h, seq, off) || WAL_HDR + body > limit - off)
            break;
        size_t len = WAL_HDR + body;
        uint64_t rfno = 0;
        memcpy(&rfno, h + 16, 8);
        if (rfno > max_fno)
            break;
        if (kind == WAL_KIND_MARKER && rfno > after_fno) {
            uint8_t *rec = malloc(len);
            if (!rec) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            size_t got = 0;
            while (got < len) {
                ssize_t pr = pread(fd, rec + got, len - got, (off_t)(off + got));
                if (pr < 0 && errno == EINTR)
                    continue;
                if (pr <= 0)
                    break;
                got += (size_t)pr;
            }
            wal_rec wr;
            if (got == len && wal_record(rec, len, seq, off, &wr) == len && wr.mtype == MK_FEED_SLOT) {
                mk m;
                if (mk_decode(wr.payload, wr.n, &m) == 0 && m.type == MK_FEED_SLOT)
                    rc = fslot_table_apply(tbl, &m.u.fslot, wr.fno);
            }
            free(rec);
        }
        off += len;
    }
    close(fd);
    return rc;
}

static int clone_table_locked(const fslot_table *src, fslot_table *dst)
{
    memset(dst, 0, sizeof *dst);
    if (!src || src->nslots == 0)
        return 0;
    dst->slots = calloc(src->nslots, sizeof *dst->slots);
    if (!dst->slots)
        return TSDB_ERR_NOMEM;
    dst->cap = src->nslots;
    dst->next_id = src->next_id;
    dst->last_fno = src->last_fno;
    for (size_t i = 0; i < src->nslots; i++) {
        dst->slots[i] = src->slots[i];
        dst->slots[i].vols = NULL;
        if (src->slots[i].nvols) {
            dst->slots[i].vols = malloc(src->slots[i].nvols * sizeof(uint32_t));
            if (!dst->slots[i].vols) {
                fslot_table_free(dst);
                return TSDB_ERR_NOMEM;
            }
            memcpy(dst->slots[i].vols, src->slots[i].vols, src->slots[i].nvols * sizeof(uint32_t));
        }
        dst->nslots++;
    }
    return 0;
}

int feedslot_replay_tail(eng *db)
{
    if (!db || !atomic_load(&db->feed_on))
        return 0;
    uint64_t ckpt = db->fs_ckpt_fno;
    uint64_t durable = eng_feed_deliverable_fno(db);
    if (durable <= ckpt)
        return 0;
    uint64_t *segs = NULL;
    size_t n = 0;
    int rc = list_eng_segs(db, &segs, &n);
    if (rc)
        return rc;
    fslot_table tbl;
    memset(&tbl, 0, sizeof tbl);
    pthread_mutex_lock(&db->feed_lock);
    if (db->fslots_tbl) {
        uint8_t tmp[FEED_SLOT_BODY_MAX];
        uint32_t tlen = 0;
        rc = fslot_table_encode(db->fslots_tbl, tmp, sizeof tmp, &tlen);
        if (rc == 0)
            rc = fslot_table_decode(&tbl, tmp, tlen);
        tbl.last_fno = db->fslots_tbl->last_fno;
    }
    pthread_mutex_unlock(&db->feed_lock);
    for (size_t i = 0; rc == 0 && i < n; i++)
        rc = replay_seg_slots(db->dirfd, segs[i], ckpt, durable, UINT64_MAX, &tbl, NULL);
    free(segs);
    if (rc) {
        fslot_table_free(&tbl);
        return rc;
    }
    pthread_mutex_lock(&db->feed_lock);
    fslot_table *dst = eng_tbl_ensure_locked(db);
    if (!dst) {
        pthread_mutex_unlock(&db->feed_lock);
        fslot_table_free(&tbl);
        return TSDB_ERR_NOMEM;
    }
    fslot_table_free(dst);
    *dst = tbl;
    pthread_mutex_unlock(&db->feed_lock);
    return 0;
}

static bool pread_full(int fd, void *buf, size_t len, off_t off)
{
    uint8_t *p = buf;
    size_t got = 0;
    while (got < len) {
        ssize_t r = pread(fd, p + got, len - got, off + (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return false;
        got += (size_t)r;
    }
    return true;
}

/* Scans WAL segments newest-to-oldest to find the highest non-MK_FEED_SLOT fno <= up_to_fno,
 * falling back to db->feed_floor_event if none remain on disk. */
uint64_t feedslot_last_data_fno(eng *db, uint64_t up_to_fno)
{
    if (!db)
        return 0;
    pthread_mutex_lock(&db->feed_lock);
    uint64_t fl = db->feed_floor_event;
    pthread_mutex_unlock(&db->feed_lock);
    if (up_to_fno <= fl)
        return fl;
    uint64_t *segs = NULL;
    size_t n = 0;
    if (list_eng_segs(db, &segs, &n) != 0)
        return up_to_fno;
    uint64_t best = fl;
    bool found = false;
    for (size_t i = n; i > 0 && !found; i--) {
        int fd = open_seg_retry(db->dirfd, segs[i - 1], NULL);
        if (fd < 0)
            continue;
        struct stat st;
        if (fstat(fd, &st) != 0 || st.st_size < (off_t)WAL_HDR) {
            close(fd);
            continue;
        }
        uint64_t fsz = (uint64_t)st.st_size, off = 0, seg_best = 0;
        uint8_t h[WAL_HDR];
        while (fsz - off >= WAL_HDR) {
            if (!pread_full(fd, h, WAL_HDR, (off_t)off))
                break;
            uint32_t w = load32(h), kind = w >> 28, cnt = w & 0x0fffffffu;
            size_t body = kind == WAL_KIND_ROWS ? (size_t)cnt * WAL_ROW
                                                : (kind == WAL_KIND_MARKER || kind == WAL_KIND_COL) ? cnt : (size_t)-1;
            if (body == (size_t)-1 || cnt == 0 || !wal_head_valid(h, segs[i - 1], off) || WAL_HDR + body > fsz - off)
                break;
            uint64_t fno = 0;
            memcpy(&fno, h + 16, 8);
            if (fno > up_to_fno)
                break;
            uint32_t span = cnt;
            bool is_data = (kind == WAL_KIND_ROWS || kind == WAL_KIND_COL);
            if (kind == WAL_KIND_MARKER) {
                uint8_t mh[MK_HDR];
                if (body < MK_HDR || !pread_full(fd, mh, MK_HDR, (off_t)(off + WAL_HDR)))
                    break;
                uint16_t mt = 0;
                memcpy(&mt, mh, 2);
                memcpy(&span, mh + 4, 4);
                is_data = (mt == MK_COMMIT || mt == MK_DROP || mt == MK_RETENTION);
            } else if (kind == WAL_KIND_COL) {
                uint8_t ch[4];
                if (body < 4 || !pread_full(fd, ch, 4, (off_t)(off + WAL_HDR)))
                    break;
                span = load32(ch);
            }
            if (span == 0)
                span = 1;
            if (is_data) {
                uint64_t last = fno + span - 1;
                if (last > up_to_fno)
                    last = up_to_fno;
                if (last > seg_best)
                    seg_best = last;
            }
            off += WAL_HDR + body;
        }
        close(fd);
        if (seg_best > 0) {
            if (seg_best > best)
                best = seg_best;
            found = true;
        }
    }
    free(segs);
    return best;
}

int feedslot_read_ro(eng *db, fslot_table *out)
{
    memset(out, 0, sizeof *out);
    if (!db)
        return TSDB_ERR_INVALID;
    fslots fs;
    uint8_t body[FEED_SLOT_BODY_MAX];
    int rc = fslots_read_full(db->dirfd, &fs, body, sizeof body);
    if (rc == TSDB_ERR_NOTFOUND) {
        pthread_mutex_lock(&db->feed_lock);
        db->ro_fslots_valid = false;
        pthread_mutex_unlock(&db->feed_lock);
        return 0; /* feed not enabled: empty slot table (matches writer) */
    }
    if (rc)
        return rc;
    feed_cfg cfg;
    uint64_t cur_fid = feed_cfg_read(db->dirfd, &cfg) == 0 ? cfg.feed_id : 0;
    feed_pos_rec fp;
    bool have_fp = feed_pos_read(db->dirfd, &fp) == 0;
    uint64_t fp_seq = have_fp ? fp.seq : 0;
    uint64_t fp_fno = have_fp ? fp.fno : 0;
    uint64_t fp_off = have_fp ? fp.off : 0;
    if (have_fp) {
        pthread_mutex_lock(&db->feed_lock);
        if (db->ro_fslots_valid && db->ro_fslots_gen == fs.gen && db->ro_fslots_fid == cur_fid &&
            db->ro_fslots_fp_seq == fp_seq && db->ro_fslots_fp_fno == fp_fno && db->ro_fslots_fp_off == fp_off) {
            rc = clone_table_locked(db->fslots_tbl, out);
            pthread_mutex_unlock(&db->feed_lock);
            return rc;
        }
        pthread_mutex_unlock(&db->feed_lock);
    }
    if ((rc = fslot_table_decode(out, body, fs.body_len)) != 0)
        return rc;
    out->last_fno = fs.ckpt_fno;
    bool skipped_enoent = false;
    if (!have_fp || fp.fno > fs.ckpt_fno) {
        uint64_t *segs = NULL;
        size_t n = 0;
        if ((rc = list_eng_segs(db, &segs, &n)) != 0) {
            fslot_table_free(out);
            return rc;
        }
        for (size_t i = 0; rc == 0 && i < n; i++) {
            uint64_t max_off = UINT64_MAX;
            uint64_t max_fno = UINT64_MAX;
            if (have_fp && segs[i] == fp.seq) {
                max_off = fp.off;
                max_fno = fp.fno;
            } else if (have_fp && segs[i] > fp.seq) {
                max_off = 0;
                max_fno = fp.fno;
            }
            rc = replay_seg_slots(db->dirfd, segs[i], fs.ckpt_fno, max_fno, max_off, out, &skipped_enoent);
        }
        free(segs);
    }
    if (rc) {
        fslot_table_free(out);
        return rc;
    }
    if (have_fp && !skipped_enoent) {
        uint64_t ro_dfno = feedslot_last_data_fno(db, fp_fno);
        fslot_table cached;
        if (clone_table_locked(out, &cached) == 0) {
            pthread_mutex_lock(&db->feed_lock);
            fslot_table *dst = eng_tbl_ensure_locked(db);
            if (dst) {
                fslot_table_free(dst);
                *dst = cached;
                db->ro_fslots_gen = fs.gen;
                db->ro_fslots_fid = cur_fid;
                db->ro_fslots_fp_seq = fp_seq;
                db->ro_fslots_fp_fno = fp_fno;
                db->ro_fslots_fp_off = fp_off;
                db->ro_fslots_data_fno = ro_dfno;
                db->ro_fslots_valid = true;
            } else {
                fslot_table_free(&cached);
            }
            pthread_mutex_unlock(&db->feed_lock);
        }
    }
    return 0;
}

/* --------------------------------------------------------- WAL marker write */

int feedslot_apply_marker(eng *db, uint64_t marker_fno, const mk_feed_slot *fs)
{
    if (!db || !fs)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&db->feed_lock);
    int rc = 0;
    if (atomic_load(&db->feed_on)) {
        fslot_table *t = eng_tbl_ensure_locked(db);
        rc = t ? fslot_table_apply(t, fs, marker_fno) : TSDB_ERR_NOMEM;
    }
    pthread_mutex_unlock(&db->feed_lock);
    return rc;
}

static void fslot_pin_note(eng *db, uint64_t fno, void *ctx)
{
    (void)ctx;
    if (eng_jr(db) && fno > 0)
        atomic_store_explicit(&db->feed_slot_pin, fno, memory_order_release);
}

/* Serialized per-engine via feed_slot_write_lock so markers are applied to fslots_tbl in strict fno order
 * and a concurrent FEEDSLOTS checkpoint or snapshot can never claim ckpt_fno past an unapplied marker. */
static int append_slot_marker(eng *db, const mk_feed_slot *fs, uint64_t *fno_out)
{
    if (db->rp != NULL)
        return TSDB_ERR_READONLY;
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_FEED_SLOT;
    m.span = 1;
    m.u.fslot = *fs;
    uint64_t fno = 0, last = 0;
    pthread_mutex_lock(&db->feed_slot_write_lock);
    int rc = wal_markers_mk_at(db, &m, 1, &fno, &last, fslot_pin_note, NULL);
    if (rc == 0 && eng_jr(db))
        rc = eng_leader_wait(db, last ? last : fno, true);
    if (rc == 0) {
        pthread_mutex_lock(&db->feed_lock);
        if (!atomic_load(&db->feed_on)) {
            rc = TSDB_ERR_INVALID;
        } else {
            fslot_table *t = eng_tbl_ensure_locked(db);
            if (t)
                rc = fslot_table_apply(t, fs, fno);
            else
                rc = TSDB_ERR_NOMEM;
        }
        pthread_mutex_unlock(&db->feed_lock);
    }
    if (eng_jr(db) && rc != TSDB_ERR_INDETERMINATE)
        atomic_store_explicit(&db->feed_slot_pin, 0, memory_order_release);
    pthread_mutex_unlock(&db->feed_slot_write_lock);
    if (rc == 0 && fno_out)
        *fno_out = fno;
    return rc;
}

/* --------------------------------------------------------- coalesced flush & cleaner */

void feedslot_flush_due(eng *db, bool force)
{
    if (!db || db->opt.read_only || db->opt.follow || db->rp != NULL || !atomic_load(&db->feed_on) || eng_check(db) != 0)
        return;
    int64_t now = eng_mono_ms();
    int sync_ms = atomic_load_explicit(&feed_slot_sync_ms, memory_order_relaxed);
    if (sync_ms < 0)
        sync_ms = FEED_SLOT_SYNC_DEFAULT_MS;
    struct pend_item {
        char name[TSDB_FEED_SLOT_NAME_MAX + 1];
        uint64_t slot_id;
        uint64_t event;
        uint32_t check;
        bool resynced;
    };
    struct pend_item *items = NULL;
    size_t n = 0;
    pthread_mutex_lock(&db->feed_lock);
    fslot_table *t = db->fslots_tbl;
    if (t && t->nslots > 0) {
        items = calloc(t->nslots, sizeof *items);
        if (items) {
            for (size_t i = 0; i < t->nslots; i++) {
                fslot_entry *e = &t->slots[i];
                if (!e->pend_dirty || e->state == TSDB_FEED_SLOT_INVALID)
                    continue;
                if (!force && !e->pend_resynced && e->last_sync_ms != 0 && now - e->last_sync_ms < sync_ms)
                    continue;
                memcpy(items[n].name, e->name, sizeof items[n].name);
                items[n].slot_id = e->slot_id;
                items[n].event = e->pend_event;
                items[n].check = e->pend_check;
                items[n].resynced = e->pend_resynced;
                e->pend_dirty = false;
                e->pend_resynced = false;
                e->last_sync_ms = now;
                n++;
            }
        }
    }
    pthread_mutex_unlock(&db->feed_lock);
    for (size_t i = 0; i < n; i++) {
        mk_feed_slot fs = {
            .op = MK_FSLOT_ADVANCE,
            .sflags = items[i].resynced ? TSDB_FEED_SLOT_RESYNCED : 0,
            .name_len = (uint16_t)strlen(items[i].name),
            .slot_id = items[i].slot_id,
            .event = items[i].event,
            .check = items[i].check,
            .name = items[i].name,
        };
        (void)append_slot_marker(db, &fs, NULL);
    }
    free(items);
}

/* True iff this slot entry actually tracks positions on the engine holding it (vs a root-only registry
 * entry for an explicit volume list that excludes volume 0). */
static bool entry_holds_self(const fslot_entry *e)
{
    if ((e->flags & TSDB_FEED_SLOT_ALL_VOLUMES) || e->nvols == 0)
        return true;
    for (uint32_t i = 0; i < e->nvols; i++)
        if (e->vols[i] == 0)
            return true;
    return false;
}

bool feedslot_has_active(eng *db)
{
    if (!db)
        return false;
    bool any = false;
    pthread_mutex_lock(&db->feed_lock);
    const fslot_table *t = db->fslots_tbl;
    if (t) {
        for (size_t i = 0; i < t->nslots; i++) {
            const fslot_entry *e = &t->slots[i];
            if (entry_holds_self(e) &&
                (e->state == TSDB_FEED_SLOT_ACTIVE || e->state == TSDB_FEED_SLOT_RESYNCING)) {
                any = true;
                break;
            }
        }
    }
    pthread_mutex_unlock(&db->feed_lock);
    return any;
}

uint64_t feedslot_min_hold_fno(eng *db)
{
    uint64_t best = UINT64_MAX;
    if (!db)
        return best;
    pthread_mutex_lock(&db->feed_lock);
    const fslot_table *t = db->fslots_tbl;
    uint64_t fl = db->feed_floor_event;
    if (t) {
        for (size_t i = 0; i < t->nslots; i++) {
            const fslot_entry *e = &t->slots[i];
            if (!entry_holds_self(e))
                continue;
            if ((e->state == TSDB_FEED_SLOT_ACTIVE || e->state == TSDB_FEED_SLOT_RESYNCING) && e->event >= fl)
                if (e->event < best)
                    best = e->event;
        }
    }
    pthread_mutex_unlock(&db->feed_lock);
    return best;
}

void feedslot_cleaner_caps(eng *db, const fseg *snap, size_t n, uint64_t total_bytes, uint64_t lonely_bytes,
                           uint32_t free_pct_now, uint32_t min_free_pct, uint32_t base_ret_s, uint64_t base_max_bytes,
                           int64_t now_ms)
{
    if (!db || db->opt.read_only || db->rp != NULL || !atomic_load(&db->feed_on) || eng_check(db) != 0)
        return;
    /* First flush any coalesced advances that are due so cleaner sees up-to-date positions. */
    feedslot_flush_due(db, false);

    struct slot_cap_info {
        char name[TSDB_FEED_SLOT_NAME_MAX + 1];
        uint64_t slot_id;
        uint64_t event;
        int64_t max_age_s;
        uint64_t max_bytes;
        uint64_t held_bytes;
        uint64_t lag_ms;
        uint8_t inv_reason;
    };
    struct slot_cap_info *list = NULL;
    size_t nlist = 0;
    pthread_mutex_lock(&db->feed_lock);
    fslot_table *t = db->fslots_tbl;
    if (t && t->nslots > 0) {
        list = calloc(t->nslots, sizeof *list);
        if (list) {
            for (size_t i = 0; i < t->nslots; i++) {
                const fslot_entry *e = &t->slots[i];
                if (!entry_holds_self(e))
                    continue;
                if (e->state != TSDB_FEED_SLOT_ACTIVE && e->state != TSDB_FEED_SLOT_RESYNCING)
                    continue;
                memcpy(list[nlist].name, e->name, sizeof list[nlist].name);
                list[nlist].slot_id = e->slot_id;
                list[nlist].event = e->event;
                list[nlist].max_age_s = e->max_age_s;
                list[nlist].max_bytes = e->max_bytes;
                nlist++;
            }
        }
    }
    pthread_mutex_unlock(&db->feed_lock);
    if (nlist == 0) {
        free(list);
        return;
    }

    int64_t base_ret_ms = (int64_t)base_ret_s * 1000;
    uint64_t used_all = total_bytes + lonely_bytes;
    uint64_t data_fno = atomic_load_explicit(&db->feed_data_fno, memory_order_acquire);
    bool pressure = free_pct_now < min_free_pct;

    /* Compute held_bytes (segments kept past base retention/size because of this slot) and lag_ms. */
    for (size_t si = 0; si < nlist; si++) {
        uint64_t held = 0;
        int64_t pos_ms = now_ms;
        bool has_unread = list[si].event < data_fno;
        bool found_pos_seg = false;
        uint64_t rem = used_all;
        for (size_t i = 0; i + 1 < n; i++) {
            const fseg *s = &snap[i];
            if (!s->known)
                continue;
            if (has_unread && !found_pos_seg && s->last > list[si].event) {
                pos_ms = s->last_ms;
                found_pos_seg = true;
            }
            bool base_drop = (s->last_ms < now_ms - base_ret_ms) || (rem > base_max_bytes);
            if (base_drop && s->last >= list[si].event)
                held += s->size;
            if (rem > s->size)
                rem -= s->size;
            else
                rem = 0;
        }
        list[si].held_bytes = held;
        list[si].lag_ms = (has_unread && found_pos_seg && now_ms > pos_ms) ? (uint64_t)(now_ms - pos_ms) : 0;

        /* Cap 1: max_age_s (only when the slot actually has unread data events behind head) */
        if (has_unread && found_pos_seg && list[si].max_age_s > 0 && list[si].max_age_s <= INT64_MAX / 1000LL &&
            now_ms - pos_ms > list[si].max_age_s * 1000LL)
            list[si].inv_reason = TSDB_FEED_SLOT_INV_AGE;
        /* Cap 2: max_bytes (when bytes held by this slot past base retention exceed slot's cap) */
        else if (list[si].max_bytes > 0 && held > list[si].max_bytes)
            list[si].inv_reason = TSDB_FEED_SLOT_INV_BYTES;
    }

    /* Cap 3: free-space pressure (F18/F22) -> first invalidate slots holding segments past base retention
     * (largest held_bytes first); then invalidate any remaining valid slots pinning sealed segments snap[0..n-2]
     * so clean_pass's emergency trimming can reclaim space and avoid ENOSPC. */
    if (pressure) {
        for (;;) {
            size_t best = SIZE_MAX;
            for (size_t si = 0; si < nlist; si++) {
                if (list[si].inv_reason != 0 || list[si].held_bytes == 0)
                    continue;
                if (best == SIZE_MAX || list[si].held_bytes > list[best].held_bytes)
                    best = si;
            }
            if (best == SIZE_MAX)
                break;
            list[best].inv_reason = TSDB_FEED_SLOT_INV_FREE;
        }
        for (;;) {
            size_t best = SIZE_MAX;
            uint64_t best_pin = 0;
            for (size_t si = 0; si < nlist; si++) {
                if (list[si].inv_reason != 0)
                    continue;
                uint64_t pinned = 0;
                for (size_t i = 0; i + 1 < n; i++)
                    if (snap[i].known && snap[i].last >= list[si].event)
                        pinned += snap[i].size;
                if (pinned > 0 && (best == SIZE_MAX || pinned > best_pin)) {
                    best = si;
                    best_pin = pinned;
                }
            }
            if (best == SIZE_MAX)
                break;
            list[best].inv_reason = TSDB_FEED_SLOT_INV_FREE;
        }
    }

    /* Write back lag_ms/held_bytes under feed_lock, and log durable INVALIDATE markers for invalidated slots. */
    pthread_mutex_lock(&db->feed_lock);
    t = db->fslots_tbl;
    if (t) {
        for (size_t si = 0; si < nlist; si++) {
            fslot_entry *e = tbl_find(t, list[si].name, strlen(list[si].name));
            if (e && e->slot_id == list[si].slot_id) {
                e->held_bytes = list[si].held_bytes;
                e->lag_ms = list[si].lag_ms;
            }
        }
    }
    pthread_mutex_unlock(&db->feed_lock);

    for (size_t si = 0; si < nlist; si++) {
        if (list[si].inv_reason == 0)
            continue;
        static const char *const rnames[] = {"none", "age", "bytes", "free_space"};
        fprintf(stderr, "tsdb: %s: change-feed slot '%s' invalidated (reason=%s)\n", db->dir, list[si].name,
                list[si].inv_reason <= 3 ? rnames[list[si].inv_reason] : "unknown");
        mk_feed_slot fs = {
            .op = MK_FSLOT_INVALIDATE,
            .reason = list[si].inv_reason,
            .name_len = (uint16_t)strlen(list[si].name),
            .slot_id = list[si].slot_id,
            .name = list[si].name,
        };
        (void)append_slot_marker(db, &fs, NULL);
    }
    free(list);
}

/* --------------------------------------------------------- seeding new volumes */

int feedslot_seed_volume(eng *root, eng *vol)
{
    if (!root || !vol || root == vol || vol->opt.read_only || vol->opt.follow || !atomic_load(&vol->feed_on))
        return 0;
    pthread_mutex_lock(&vol->feed_lock);
    bool already = vol->feed.seeded != 0;
    pthread_mutex_unlock(&vol->feed_lock);
    if (already)
        return 0;

    /* Snapshot ALL_VOLUMES slots from root. */
    struct seed_item {
        char name[TSDB_FEED_SLOT_NAME_MAX + 1];
        char owner[TSDB_FEED_SLOT_NAME_MAX + 1];
        uint64_t slot_id;
        int64_t max_age_s;
        uint64_t max_bytes;
    };
    struct seed_item *items = NULL;
    size_t n = 0;
    pthread_mutex_lock(&root->feed_lock);
    const fslot_table *rt = root->fslots_tbl;
    if (rt && rt->nslots > 0) {
        items = calloc(rt->nslots, sizeof *items);
        if (!items) {
            pthread_mutex_unlock(&root->feed_lock);
            return TSDB_ERR_NOMEM;
        }
        for (size_t i = 0; i < rt->nslots; i++) {
            const fslot_entry *e = &rt->slots[i];
            if ((e->flags & TSDB_FEED_SLOT_ALL_VOLUMES) && e->state != TSDB_FEED_SLOT_CREATING) {
                memcpy(items[n].name, e->name, sizeof items[n].name);
                memcpy(items[n].owner, e->owner, sizeof items[n].owner);
                items[n].slot_id = e->slot_id;
                items[n].max_age_s = e->max_age_s;
                items[n].max_bytes = e->max_bytes;
                n++;
            }
        }
    }
    pthread_mutex_unlock(&root->feed_lock);

    int rc = 0;
    uint64_t head = feed_now_eng(vol);
    pthread_mutex_lock(&vol->feed_lock);
    uint64_t vfid = vol->feed.feed_id;
    pthread_mutex_unlock(&vol->feed_lock);
    for (size_t i = 0; i < n && rc == 0; i++) {
        mk_feed_slot fs = {
            .op = MK_FSLOT_CREATE,
            .sflags = TSDB_FEED_SLOT_ALL_VOLUMES,
            .name_len = (uint16_t)strlen(items[i].name),
            .owner_len = (uint16_t)strlen(items[i].owner),
            .slot_id = items[i].slot_id,
            .event = head,
            .max_age_s = items[i].max_age_s,
            .max_bytes = items[i].max_bytes,
            .feed_id = vfid,
            .name = items[i].name,
            .owner = items[i].owner[0] ? items[i].owner : NULL,
        };
        rc = append_slot_marker(vol, &fs, NULL);
    }
    free(items);
    if (rc == 0) {
        pthread_mutex_lock(&vol->feed_lock);
        feed_cfg cfg = vol->feed;
        cfg.seeded = 1;
        pthread_mutex_unlock(&vol->feed_lock);
        feed_dir fd = {vol->dirfd, vol, vol->opt.fsync};
        rc = feed_cfg_write(&fd, &cfg);
        if (rc == 0)
            rc = eng_sync_dir(vol, "fsync after marking volume feed slots seeded");
        if (rc == 0) {
            pthread_mutex_lock(&vol->feed_lock);
            vol->feed.seeded = 1;
            pthread_mutex_unlock(&vol->feed_lock);
        }
    }
    return rc;
}

/* --------------------------------------------------------- database-level ops */

static bool same_vol_set(const uint32_t *a, size_t na, const uint32_t *b, size_t nb)
{
    if (na != nb)
        return false;
    for (size_t i = 0; i < na; i++) {
        bool found = false;
        for (size_t j = 0; j < nb; j++)
            if (a[i] == b[j]) {
                found = true;
                break;
            }
        if (!found)
            return false;
    }
    return true;
}

/* Verify that a proposed slot addition fits inside FEEDSLOTS's 4032-byte body on `db`. */
static bool eng_has_slot_room(eng *db, size_t extra_bytes)
{
    pthread_mutex_lock(&db->feed_lock);
    size_t cur = db->fslots_tbl ? table_encoded_size(db->fslots_tbl) : 0;
    pthread_mutex_unlock(&db->feed_lock);
    size_t need = (cur ? cur : FSL_TBL_HDR) + extra_bytes;
    return need <= FEED_SLOT_BODY_MAX;
}

int feedslot_db_create(tsdb *db, const tsdb_feed_slot_spec *spec, uint32_t flags, tsdb_feed_cursor *start, size_t cap,
                       size_t *nout)
{
    if (nout)
        *nout = 0;
    if (!db || !spec || !spec->name ||
        (flags & ~(TSDB_FEED_SLOT_RESET | TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_FROM_OLDEST)) != 0 ||
        (cap > 0 && !start))
        return TSDB_ERR_INVALID;
    size_t nlen = strlen(spec->name);
    if (!feedslot_name_valid(spec->name, nlen) || !owner_valid(spec->owner) || spec->max_age_s < 0 ||
        spec->max_age_s > INT64_MAX / 1000LL)
        return TSDB_ERR_INVALID;
    if (spec->nvolumes > MK_FSLOT_VOLS_MAX || (spec->nvolumes > 0 && !spec->volumes) ||
        ((flags & TSDB_FEED_SLOT_ALL_VOLUMES) && spec->nvolumes > 0))
        return TSDB_ERR_INVALID;

    eng *root = feed_volume_ref(db, 0);
    if (!root)
        return TSDB_ERR_UNAVAILABLE;
    if (root->opt.read_only || root->opt.follow) {
        feed_volume_unref(&root);
        return TSDB_ERR_READONLY;
    }
    if (root->rp) {
        feed_volume_unref(&root);
        return TSDB_ERR_READONLY;
    }

    bool is_reset = (flags & TSDB_FEED_SLOT_RESET) != 0;
    bool from_oldest = !is_reset && (flags & TSDB_FEED_SLOT_FROM_OLDEST) != 0;
    if (!is_reset && !(flags & TSDB_FEED_SLOT_ALL_VOLUMES) && spec->volumes != NULL && spec->nvolumes == 0) {
        feed_volume_unref(&root);
        return TSDB_ERR_INVALID;
    }
    bool all_vols = (flags & TSDB_FEED_SLOT_ALL_VOLUMES) != 0 || spec->nvolumes == 0;
    int64_t age_s = spec->max_age_s > 0 ? spec->max_age_s : TSDB_FEED_SLOT_DEF_AGE_S;
    uint64_t max_b = spec->max_bytes > 0 ? spec->max_bytes : TSDB_FEED_SLOT_DEF_BYTES;
    const char *owner = spec->owner ? spec->owner : "";
    size_t olen = strlen(owner);

    /* Acquire slot_op_mu BEFORE snapshotting tsdb_volume_count so volume_open cannot race between
     * seeding and Phase 1..3 of CREATE. */
    uint32_t *cov = NULL;
    size_t ncov = 0;
    int rc = 0;
    bool cluster_only = false;
    pthread_mutex_lock(&slot_op_mu);
    uint32_t nvols_db = tsdb_volume_count(db);
    bool is_cl = feed_db_is_cluster(db);
    if (!is_reset) {
        if (all_vols) {
            cov = malloc((size_t)nvols_db * sizeof *cov);
            if (!cov) {
                rc = TSDB_ERR_NOMEM;
                goto out;
            }
            if (is_cl) {
                /* H2: cluster mode never puts series or slots in un-replicated node-local volume 0. */
                for (uint32_t v = 1; v < nvols_db; v++) {
                    eng *ve = feed_volume_ref(db, v);
                    if (ve && ve->replica_req)
                        cov[ncov++] = v;
                    if (ve)
                        feed_volume_unref(&ve);
                }
                if (ncov == 0) {
                    rc = TSDB_ERR_INVALID;
                    goto out;
                }
                cluster_only = true;
            } else {
                for (uint32_t v = 0; v < nvols_db; v++)
                    cov[ncov++] = v;
            }
        } else {
            cov = malloc(spec->nvolumes * sizeof *cov);
            if (!cov) {
                rc = TSDB_ERR_NOMEM;
                goto out;
            }
            for (size_t i = 0; i < spec->nvolumes; i++) {
                uint32_t v = spec->volumes[i];
                if (v >= nvols_db || (is_cl && v == 0)) {
                    rc = TSDB_ERR_INVALID;
                    break;
                }
                bool dup = false;
                for (size_t j = 0; j < ncov; j++)
                    if (cov[j] == v)
                        dup = true;
                if (!dup)
                    cov[ncov++] = v;
            }
            if (rc)
                goto out;
            /* Check if every target volume is a replicated cluster volume (v >= 1, replica_req):
             * cluster volume slots live directly in each cluster volume's replicated WAL so failover works
             * without relying on any node's local volume 0 registry. */
            cluster_only = ncov > 0;
            for (size_t i = 0; i < ncov && cluster_only; i++) {
                if (cov[i] == 0) {
                    cluster_only = false;
                    break;
                }
                eng *ve = feed_volume_ref(db, cov[i]);
                if (!ve || !ve->replica_req)
                    cluster_only = false;
                if (ve)
                    feed_volume_unref(&ve);
            }
        }
    }
    if (!cluster_only && !is_reset && (!atomic_load(&root->feed_on) || eng_jr(root))) {
        rc = TSDB_ERR_INVALID;
        goto out;
    }

    pthread_mutex_lock(&root->feed_lock);
    fslot_table *rt = eng_tbl_ensure_locked(root);
    fslot_entry *root_collision = (cluster_only && rt) ? tbl_find(rt, spec->name, nlen) : NULL;
    fslot_entry *ex = (!cluster_only && rt) ? tbl_find(rt, spec->name, nlen) : NULL;
    if (root_collision)
        rc = TSDB_ERR_INVALID; /* refuse sharing a slot name between local root 0 and cluster volumes */
    bool existed = ex != NULL;
    uint64_t slot_id = 0;
    uint8_t ex_state = 0;
    bool ex_all = false;
    bool spec_same = false;
    char ex_owner[TSDB_FEED_SLOT_NAME_MAX + 1] = {0};
    int64_t ex_max_age_s = 0;
    uint64_t ex_max_bytes = 0;
    if (ex) {
        slot_id = ex->slot_id;
        ex_state = ex->state;
        ex_all = (ex->flags & TSDB_FEED_SLOT_ALL_VOLUMES) != 0;
        snprintf(ex_owner, sizeof ex_owner, "%s", ex->owner);
        ex_max_age_s = ex->max_age_s;
        ex_max_bytes = ex->max_bytes;
        if (!is_reset) {
            spec_same = strcmp(ex->owner, owner) == 0 && ex_all == all_vols && ex->max_age_s == age_s &&
                        ex->max_bytes == max_b && (all_vols || same_vol_set(ex->vols, ex->nvols, cov, ncov));
        } else {
            /* RESET: when explicit volumes are supplied without ALL_VOLUMES, reset only those covered volumes;
             * otherwise reset every volume covered by the existing slot. */
            if (!(flags & TSDB_FEED_SLOT_ALL_VOLUMES) && spec->nvolumes > 0) {
                cov = malloc(spec->nvolumes * sizeof *cov);
                if (!cov) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    for (size_t i = 0; i < spec->nvolumes; i++) {
                        uint32_t v = spec->volumes[i];
                        bool ok_v = v < nvols_db && ex_all;
                        if (!ok_v && v < nvols_db) {
                            for (size_t k = 0; k < ex->nvols; k++)
                                if (ex->vols[k] == v) {
                                    ok_v = true;
                                    break;
                                }
                        }
                        if (!ok_v) {
                            rc = TSDB_ERR_INVALID;
                            break;
                        }
                        bool dup = false;
                        for (size_t j = 0; j < ncov; j++)
                            if (cov[j] == v)
                                dup = true;
                        if (!dup)
                            cov[ncov++] = v;
                    }
                }
            } else if (ex_all) {
                cov = malloc((size_t)nvols_db * sizeof *cov);
                if (cov)
                    for (uint32_t v = 0; v < nvols_db; v++)
                        cov[ncov++] = v;
                else
                    rc = TSDB_ERR_NOMEM;
            } else {
                cov = malloc((ex->nvols ? ex->nvols : 1) * sizeof *cov);
                if (cov) {
                    memcpy(cov, ex->vols, ex->nvols * sizeof *cov);
                    ncov = ex->nvols;
                } else {
                    rc = TSDB_ERR_NOMEM;
                }
            }
        }
    } else if (!rt && !cluster_only) {
        rc = TSDB_ERR_NOMEM;
    } else if (is_reset) {
        /* May be a cluster-only slot replicated on v >= 1 (e.g. after failover to a node whose root 0 has no entry). */
        rc = TSDB_ERR_NOTFOUND;
    } else if (!cluster_only) {
        slot_id = rt->next_id + 1;
    }
    pthread_mutex_unlock(&root->feed_lock);

    if (is_reset && rc == TSDB_ERR_NOTFOUND) {
        /* Scan cluster volumes for the slot. */
        uint32_t *ccov = malloc((size_t)(nvols_db ? nvols_db : 1) * sizeof *ccov);
        if (!ccov) {
            rc = TSDB_ERR_NOMEM;
            goto out;
        }
        size_t ncc = 0;
        uint64_t cid = 0;
        for (uint32_t v = 1; v < nvols_db; v++) {
            eng *ve = feed_volume_ref(db, v);
            if (!ve)
                continue;
            if (ve->replica_req && atomic_load(&ve->feed_on)) {
                pthread_mutex_lock(&ve->feed_lock);
                const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
                if (ve_e && (cid == 0 || ve_e->slot_id == cid)) {
                    cid = ve_e->slot_id;
                    ccov[ncc++] = v;
                }
                pthread_mutex_unlock(&ve->feed_lock);
            }
            feed_volume_unref(&ve);
        }
        if (ncc > 0) {
            if (!(flags & TSDB_FEED_SLOT_ALL_VOLUMES) && spec->nvolumes > 0) {
                cov = malloc(spec->nvolumes * sizeof *cov);
                if (!cov) {
                    free(ccov);
                    rc = TSDB_ERR_NOMEM;
                    goto out;
                }
                rc = 0;
                for (size_t i = 0; i < spec->nvolumes; i++) {
                    uint32_t v = spec->volumes[i];
                    bool found = false;
                    for (size_t k = 0; k < ncc; k++)
                        if (ccov[k] == v) {
                            found = true;
                            break;
                        }
                    if (!found) {
                        rc = TSDB_ERR_INVALID;
                        break;
                    }
                    bool dup = false;
                    for (size_t j = 0; j < ncov; j++)
                        if (cov[j] == v)
                            dup = true;
                    if (!dup)
                        cov[ncov++] = v;
                }
                free(ccov);
            } else {
                cov = ccov;
                ncov = ncc;
                rc = 0;
            }
            slot_id = cid;
            cluster_only = true;
        } else {
            free(ccov);
        }
    }

    if (rc != 0)
        goto out;

    if (cluster_only && !is_reset) {
        /* H2 cluster-only CREATE: check existing replicated slot entries, room, and write MK_FSLOT_CREATE per volume. */
        size_t vol_extra = FSL_ENT_HDR + nlen + olen;
        bool any_ex = false, all_ex = true, all_same = true;
        uint64_t max_next = 0;
        for (size_t i = 0; i < ncov; i++) {
            eng *ve = feed_volume_ref(db, cov[i]);
            if (!ve) {
                rc = TSDB_ERR_UNAVAILABLE;
                goto out;
            }
            if (ve->rp != NULL) {
                feed_volume_unref(&ve);
                rc = TSDB_ERR_READONLY;
                goto out;
            }
            if (!atomic_load(&ve->feed_on)) {
                feed_volume_unref(&ve);
                rc = TSDB_ERR_INVALID;
                goto out;
            }
            pthread_mutex_lock(&ve->feed_lock);
            fslot_table *vt = eng_tbl_ensure_locked(ve);
            const fslot_entry *ve_e = vt ? tbl_find_const(vt, spec->name, nlen) : NULL;
            if (vt && vt->next_id > max_next)
                max_next = vt->next_id;
            if (ve_e) {
                any_ex = true;
                if (slot_id == 0)
                    slot_id = ve_e->slot_id;
                bool same = strcmp(ve_e->owner, owner) == 0 && ve_e->max_age_s == age_s && ve_e->max_bytes == max_b;
                if (!same)
                    all_same = false;
            } else {
                all_ex = false;
            }
            pthread_mutex_unlock(&ve->feed_lock);
            bool has_room = ve_e != NULL || eng_has_slot_room(ve, vol_extra);
            feed_volume_unref(&ve);
            if (!has_room) {
                rc = TSDB_ERR_NOMEM;
                goto out;
            }
        }
        if (any_ex && !all_same) {
            rc = TSDB_ERR_INVALID;
            goto out;
        }
        if (all_ex) {
            for (size_t i = 0; i < ncov && i < cap; i++) {
                eng *ve = feed_volume_ref(db, cov[i]);
                if (!ve) {
                    rc = TSDB_ERR_UNAVAILABLE;
                    break;
                }
                pthread_mutex_lock(&ve->feed_lock);
                uint64_t fid = ve->feed.feed_id;
                const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
                bool use_pend = ve_e && ve_e->pend_event > ve_e->event;
                start[i] = (tsdb_feed_cursor){
                    .feed_id = (ve_e && ve_e->feed_id) ? ve_e->feed_id : fid,
                    .event = ve_e ? (use_pend ? ve_e->pend_event : ve_e->event) : 0,
                    .check = ve_e ? (use_pend ? ve_e->pend_check : ve_e->check) : 0,
                    .volume = cov[i],
                };
                pthread_mutex_unlock(&ve->feed_lock);
                feed_volume_unref(&ve);
            }
            if (rc == 0 && nout)
                *nout = ncov;
            goto out;
        }
        if (slot_id == 0) {
            /* Namespace cluster-only slot IDs by primary volume so independent volumes on different leaders
             * never allocate colliding slot_ids. */
            uint64_t base = ((uint64_t)cov[0] << 32);
            uint64_t lo = max_next >= base ? (max_next - base) : 0;
            slot_id = base + lo + 1;
        }
        for (size_t i = 0; i < ncov && rc == 0; i++) {
            eng *ve = feed_volume_ref(db, cov[i]);
            if (!ve) {
                rc = TSDB_ERR_UNAVAILABLE;
                break;
            }
            pthread_mutex_lock(&ve->feed_lock);
            const fslot_entry *ve_ex = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
            bool has_it = ve_ex != NULL;
            uint64_t fid = ve->feed.feed_id;
            uint64_t ev_pos = has_it ? ve_ex->event : 0;
            uint32_t chk_pos = has_it ? ve_ex->check : 0;
            uint64_t fl_ev = ve->feed_floor_event;
            uint32_t fl_chk = ve->feed_floor_check;
            pthread_mutex_unlock(&ve->feed_lock);
            if (!has_it) {
                ev_pos = from_oldest ? fl_ev : feed_now_eng(ve);
                chk_pos = from_oldest ? fl_chk : 0;
                mk_feed_slot vfs = {
                    .op = MK_FSLOT_CREATE,
                    .sflags = 0,
                    .name_len = (uint16_t)nlen,
                    .owner_len = (uint16_t)olen,
                    .slot_id = slot_id,
                    .event = ev_pos,
                    .check = chk_pos,
                    .max_age_s = age_s,
                    .max_bytes = max_b,
                    .feed_id = fid,
                    .name = spec->name,
                    .owner = olen ? owner : NULL,
                };
                rc = append_slot_marker(ve, &vfs, NULL);
            }
            if (rc == 0 && i < cap)
                start[i] = (tsdb_feed_cursor){.feed_id = fid, .event = ev_pos, .check = chk_pos, .volume = cov[i]};
            feed_volume_unref(&ve);
        }
        if (rc == 0 && nout)
            *nout = ncov;
        goto out;
    }

    if (is_reset) {
        /* Pre-check that no covered volume is a replica before writing any marker. */
        for (size_t i = 0; i < ncov && rc == 0; i++) {
            eng *ve = feed_volume_ref(db, cov[i]);
            if (!ve)
                rc = TSDB_ERR_UNAVAILABLE;
            else if (ve->rp != NULL)
                rc = TSDB_ERR_READONLY;
            else if (!atomic_load(&ve->feed_on))
                rc = TSDB_ERR_INVALID;
            if (ve)
                feed_volume_unref(&ve);
        }
        /* RESET: move every covered volume to its current head in RESYNCING state, wait for durability, return heads. */
        for (size_t i = 0; i < ncov && rc == 0; i++) {
            eng *ve = feed_volume_ref(db, cov[i]);
            if (!ve) {
                rc = TSDB_ERR_UNAVAILABLE;
                break;
            }
            if (!atomic_load(&ve->feed_on)) {
                feed_volume_unref(&ve);
                rc = TSDB_ERR_INVALID;
                break;
            }
            uint64_t head = feed_now_eng(ve);
            pthread_mutex_lock(&ve->feed_lock);
            uint64_t fid = ve->feed.feed_id;
            pthread_mutex_unlock(&ve->feed_lock);
            const char *rst_owner = ex_owner[0] ? ex_owner : (olen ? owner : NULL);
            size_t rst_olen = rst_owner ? strlen(rst_owner) : 0;
            int64_t rst_age = spec->max_age_s > 0 ? spec->max_age_s : ex_max_age_s;
            uint64_t rst_bytes = spec->max_bytes > 0 ? spec->max_bytes : ex_max_bytes;
            mk_feed_slot fs = {
                .op = MK_FSLOT_RESET,
                .sflags = (uint16_t)(ex_all ? TSDB_FEED_SLOT_ALL_VOLUMES : 0),
                .name_len = (uint16_t)nlen,
                .owner_len = (uint16_t)rst_olen,
                .slot_id = slot_id,
                .event = head,
                .max_age_s = rst_age,
                .max_bytes = rst_bytes,
                .feed_id = fid,
                .name = spec->name,
                .owner = rst_olen ? rst_owner : NULL,
            };
            rc = append_slot_marker(ve, &fs, NULL);
            if (rc == 0 && i < cap)
                start[i] = (tsdb_feed_cursor){.feed_id = fid, .event = head, .check = 0, .volume = cov[i]};
            feed_volume_unref(&ve);
        }
        /* If root wasn't in cov[] and updated caps were passed on RESET, persist them in the root registry too. */
        if (rc == 0 && !cluster_only && (spec->max_age_s > 0 || spec->max_bytes > 0)) {
            bool root_in = false;
            for (size_t i = 0; i < ncov; i++)
                if (cov[i] == 0)
                    root_in = true;
            if (!root_in) {
                mk_feed_slot rfs = {
                    .op = MK_FSLOT_RESET,
                    .sflags = FSLOT_RESET_CAPS_ONLY,
                    .name_len = (uint16_t)nlen,
                    .slot_id = slot_id,
                    .max_age_s = spec->max_age_s > 0 ? spec->max_age_s : 0,
                    .max_bytes = spec->max_bytes > 0 ? spec->max_bytes : 0,
                    .name = spec->name,
                };
                rc = append_slot_marker(root, &rfs, NULL);
            }
        }
        if (rc == 0 && nout)
            *nout = ncov;
        goto out;
    }

    /* Idempotent CREATE on an existing slot: spec must match (including when finishing a CREATING slot). */
    if (existed && !spec_same) {
        rc = TSDB_ERR_INVALID;
        goto out;
    }
    if (existed && ex_state != TSDB_FEED_SLOT_CREATING) {
        for (size_t i = 0; i < ncov && i < cap; i++) {
            eng *ve = feed_volume_ref(db, cov[i]);
            if (!ve) {
                rc = TSDB_ERR_UNAVAILABLE;
                break;
            }
            pthread_mutex_lock(&ve->feed_lock);
            uint64_t fid = ve->feed.feed_id;
            const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
            bool use_pend = ve_e && ve_e->pend_event > ve_e->event;
            start[i] = (tsdb_feed_cursor){
                .feed_id = (ve_e && ve_e->feed_id) ? ve_e->feed_id : fid,
                .event = ve_e ? (use_pend ? ve_e->pend_event : ve_e->event) : 0,
                .check = ve_e ? (use_pend ? ve_e->pend_check : ve_e->check) : 0,
                .volume = cov[i],
            };
            pthread_mutex_unlock(&ve->feed_lock);
            feed_volume_unref(&ve);
        }
        if (rc == 0 && nout)
            *nout = ncov;
        goto out;
    }

    /* Check FEEDSLOTS body room on root and every covered volume before writing any marker. */
    size_t root_extra = FSL_ENT_HDR + (all_vols ? 0 : ncov * 4) + nlen + olen;
    size_t vol_extra = FSL_ENT_HDR + nlen + olen;
    if (!existed && !eng_has_slot_room(root, root_extra)) {
        rc = TSDB_ERR_NOMEM;
        goto out;
    }
    for (size_t i = 0; i < ncov; i++) {
        if (cov[i] == 0)
            continue;
        eng *ve = feed_volume_ref(db, cov[i]);
        if (!ve) {
            rc = TSDB_ERR_UNAVAILABLE;
            goto out;
        }
        if (ve->rp != NULL) {
            feed_volume_unref(&ve);
            rc = TSDB_ERR_READONLY;
            goto out;
        }
        bool ok = atomic_load(&ve->feed_on);
        bool already = false;
        if (ok && existed) {
            pthread_mutex_lock(&ve->feed_lock);
            const fslot_entry *ve_ex = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
            already = ve_ex && ve_ex->slot_id == slot_id;
            pthread_mutex_unlock(&ve->feed_lock);
        }
        bool has_room = ok && (already || eng_has_slot_room(ve, vol_extra));
        feed_volume_unref(&ve);
        if (!ok) {
            rc = TSDB_ERR_INVALID;
            goto out;
        }
        if (!has_room) {
            rc = TSDB_ERR_NOMEM;
            goto out;
        }
    }

    /* Phase 1: write CREATING registry entry on root (if not already CREATING). */
    pthread_mutex_lock(&root->feed_lock);
    uint64_t root_fid = root->feed.feed_id;
    uint64_t root_fl_ev = root->feed_floor_event;
    uint32_t root_fl_chk = root->feed_floor_check;
    pthread_mutex_unlock(&root->feed_lock);
    uint64_t root_head = from_oldest ? root_fl_ev : feed_now_eng(root);
    uint32_t root_chk = from_oldest ? root_fl_chk : 0;
    if (!existed) {
        uint8_t *vbytes = (!all_vols && ncov) ? malloc(ncov * 4) : NULL;
        if (!all_vols && ncov && !vbytes) {
            rc = TSDB_ERR_NOMEM;
            goto out;
        }
        for (size_t i = 0; vbytes && i < ncov; i++)
            memcpy(vbytes + i * 4, &cov[i], 4);
        mk_feed_slot rfs = {
            .op = MK_FSLOT_CREATE,
            .sflags = (uint16_t)((all_vols ? TSDB_FEED_SLOT_ALL_VOLUMES : 0) | 4u /* CREATING */),
            .name_len = (uint16_t)nlen,
            .owner_len = (uint16_t)olen,
            .slot_id = slot_id,
            .event = root_head,
            .check = root_chk,
            .nvols = all_vols ? 0 : (uint32_t)ncov,
            .max_age_s = age_s,
            .max_bytes = max_b,
            .feed_id = root_fid,
            .vols = vbytes,
            .name = spec->name,
            .owner = olen ? owner : NULL,
        };
        rc = append_slot_marker(root, &rfs, NULL);
        free(vbytes);
        if (rc != 0)
            goto out;
    }

    /* Phase 2: write durable CREATE marker on every non-root covered volume that lacks it. */
    for (size_t i = 0; i < ncov && rc == 0; i++) {
        uint32_t v = cov[i];
        if (v == 0) {
            if (i < cap) {
                pthread_mutex_lock(&root->feed_lock);
                uint64_t fid = root->feed.feed_id;
                const fslot_entry *re = tbl_find_const(root->fslots_tbl, spec->name, nlen);
                start[i] = (tsdb_feed_cursor){.feed_id = fid,
                                              .event = re ? re->event : root_head,
                                              .check = re ? re->check : root_chk,
                                              .volume = 0};
                pthread_mutex_unlock(&root->feed_lock);
            }
            continue;
        }
        eng *ve = feed_volume_ref(db, v);
        if (!ve) {
            rc = TSDB_ERR_UNAVAILABLE;
            break;
        }
        pthread_mutex_lock(&ve->feed_lock);
        const fslot_entry *ve_ex = tbl_find_const(ve->fslots_tbl, spec->name, nlen);
        bool has_it = ve_ex && ve_ex->slot_id == slot_id;
        uint64_t fid = ve->feed.feed_id;
        uint64_t ev_pos = has_it ? ve_ex->event : 0;
        uint32_t chk_pos = has_it ? ve_ex->check : 0;
        uint64_t fl_ev = ve->feed_floor_event;
        uint32_t fl_chk = ve->feed_floor_check;
        pthread_mutex_unlock(&ve->feed_lock);
        if (!has_it) {
            ev_pos = from_oldest ? fl_ev : feed_now_eng(ve);
            chk_pos = from_oldest ? fl_chk : 0;
            mk_feed_slot vfs = {
                .op = MK_FSLOT_CREATE,
                .sflags = (uint16_t)(all_vols ? TSDB_FEED_SLOT_ALL_VOLUMES : 0),
                .name_len = (uint16_t)nlen,
                .owner_len = (uint16_t)olen,
                .slot_id = slot_id,
                .event = ev_pos,
                .check = chk_pos,
                .max_age_s = age_s,
                .max_bytes = max_b,
                .feed_id = fid,
                .name = spec->name,
                .owner = olen ? owner : NULL,
            };
            rc = append_slot_marker(ve, &vfs, NULL);
        }
        if (rc == 0 && i < cap)
            start[i] = (tsdb_feed_cursor){.feed_id = fid, .event = ev_pos, .check = chk_pos, .volume = v};
        feed_volume_unref(&ve);
    }

    /* Phase 3: mark registry entry READY on root (durable). */
    if (rc == 0) {
        mk_feed_slot rdy = {
            .op = MK_FSLOT_READY,
            .name_len = (uint16_t)nlen,
            .slot_id = slot_id,
            .name = spec->name,
        };
        rc = append_slot_marker(root, &rdy, NULL);
    }
    if (rc == 0 && nout)
        *nout = ncov;

out:
    pthread_mutex_unlock(&slot_op_mu);
    free(cov);
    feed_volume_unref(&root);
    return rc;
}

/* Verifies that `event` in `db`'s log has hash low-32 == `want_check` (when want_check != 0).
 * Returns 0 if matched (or want_check == 0), TSDB_ERR_FEED_RESET on mismatch. */
static int verify_event_check(eng *db, uint64_t event, uint32_t want_check)
{
    if (want_check == 0)
        return 0;
    pthread_mutex_lock(&db->feed_lock);
    uint64_t fl = db->feed_floor_event;
    uint32_t fc = db->feed_floor_check;
    pthread_mutex_unlock(&db->feed_lock);
    if (event == fl && fc != 0)
        return fc == want_check ? 0 : TSDB_ERR_FEED_RESET;
    uint64_t *segs = NULL;
    size_t n = 0;
    int lrc = list_eng_segs(db, &segs, &n);
    if (lrc != 0)
        return lrc;
    int verdict = TSDB_ERR_FEED_RESET;
    for (size_t i = n; i > 0; i--) {
        int fd = open_seg_retry(db->dirfd, segs[i - 1], NULL);
        if (fd < 0)
            continue;
        struct stat st;
        if (fstat(fd, &st) != 0 || st.st_size < (off_t)WAL_HDR) {
            close(fd);
            continue;
        }
        uint64_t fsz = (uint64_t)st.st_size, off = 0;
        uint8_t h[WAL_HDR];
        bool checked_first = false, too_high = false;
        while (fsz - off >= WAL_HDR) {
            if (!pread_full(fd, h, WAL_HDR, (off_t)off))
                break;
            uint32_t w = load32(h), kind = w >> 28, cnt = w & 0x0fffffffu;
            size_t body = kind == WAL_KIND_ROWS ? (size_t)cnt * WAL_ROW
                                                : (kind == WAL_KIND_MARKER || kind == WAL_KIND_COL) ? cnt : (size_t)-1;
            if (body == (size_t)-1 || cnt == 0 || !wal_head_valid(h, segs[i - 1], off) || WAL_HDR + body > fsz - off)
                break;
            uint64_t fno = 0;
            memcpy(&fno, h + 16, 8);
            if (!checked_first) {
                checked_first = true;
                if (fno > event) {
                    too_high = true;
                    break;
                }
            }
            uint32_t span = cnt;
            if (kind == WAL_KIND_MARKER) {
                uint8_t mh[MK_HDR];
                if (body < MK_HDR || !pread_full(fd, mh, MK_HDR, (off_t)(off + WAL_HDR)))
                    break;
                memcpy(&span, mh + 4, 4);
            } else if (kind == WAL_KIND_COL) {
                uint8_t ch[4];
                if (body < 4 || !pread_full(fd, ch, 4, (off_t)(off + WAL_HDR)))
                    break;
                span = load32(ch);
            }
            if (span == 0)
                span = 1;
            uint64_t last = fno + span - 1;
            if (event >= fno && event <= last) {
                uint32_t chk = load32(h + 8);
                verdict = (chk == want_check) ? 0 : TSDB_ERR_FEED_RESET;
                close(fd);
                free(segs);
                return verdict;
            }
            if (fno > event)
                break;
            off += WAL_HDR + body;
        }
        close(fd);
        if (!too_high && checked_first)
            break;
    }
    free(segs);
    return verdict;
}

int feedslot_db_advance(tsdb *db, const char *name, const tsdb_feed_cursor *cursors, size_t n, uint32_t flags,
                        int32_t *per_vol_status)
{
    if (!db || !name || !feedslot_name_valid(name, strlen(name)) || (flags & ~TSDB_FEED_SLOT_RESYNCED) != 0 ||
        n == 0 || !cursors)
        return TSDB_ERR_INVALID;
    size_t nlen = strlen(name);
    eng *root = feed_volume_ref(db, 0);
    if (!root)
        return TSDB_ERR_UNAVAILABLE;
    if (root->opt.read_only || root->opt.follow) {
        feed_volume_unref(&root);
        return TSDB_ERR_READONLY;
    }
    pthread_mutex_lock(&root->feed_lock);
    const fslot_entry *re = tbl_find_const(root->fslots_tbl, name, nlen);
    uint64_t slot_id = re ? re->slot_id : 0;
    uint8_t rstate = re ? re->state : 0;
    pthread_mutex_unlock(&root->feed_lock);
    feed_volume_unref(&root);
    if (slot_id == 0) {
        /* H2: cluster-only slot lives directly in each cluster volume's replicated slot table. */
        for (size_t i = 0; i < n && slot_id == 0; i++) {
            if (cursors[i].volume == 0)
                continue;
            eng *ve = feed_volume_ref(db, cursors[i].volume);
            if (!ve)
                continue;
            if (ve->replica_req && atomic_load(&ve->feed_on)) {
                pthread_mutex_lock(&ve->feed_lock);
                const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, name, nlen);
                if (ve_e) {
                    slot_id = ve_e->slot_id;
                    rstate = ve_e->state;
                }
                pthread_mutex_unlock(&ve->feed_lock);
            }
            feed_volume_unref(&ve);
        }
    }
    if (slot_id == 0)
        return TSDB_ERR_NOTFOUND;
    if (rstate == TSDB_FEED_SLOT_CREATING)
        return TSDB_ERR_INVALID;

    int sync_ms = atomic_load_explicit(&feed_slot_sync_ms, memory_order_relaxed);
    if (sync_ms < 0)
        sync_ms = FEED_SLOT_SYNC_DEFAULT_MS;
    bool resynced = (flags & TSDB_FEED_SLOT_RESYNCED) != 0;
    int first_err = 0;

    for (size_t i = 0; i < n; i++) {
        const tsdb_feed_cursor *c = &cursors[i];
        int vrc = 0;
        eng *ve = feed_volume_ref(db, c->volume);
        if (!ve) {
            vrc = TSDB_ERR_UNAVAILABLE;
        } else if (ve->rp != NULL) {
            vrc = TSDB_ERR_READONLY;
        } else if (!atomic_load(&ve->feed_on)) {
            vrc = TSDB_ERR_INVALID;
        } else {
            uint64_t durable = eng_feed_deliverable_fno(ve);
            pthread_mutex_lock(&ve->feed_lock);
            uint64_t fid = ve->feed.feed_id;
            uint64_t fl = ve->feed_floor_event;
            fslot_entry *e = tbl_find(ve->fslots_tbl, name, nlen);
            bool found = e && e->slot_id == slot_id && entry_holds_self(e);
            uint8_t st = found ? e->state : 0;
            uint64_t sfid = found ? e->feed_id : 0;
            uint64_t cur_ev = found ? (e->pend_event > e->event ? e->pend_event : e->event) : 0;
            uint32_t cur_chk = found ? (e->pend_event > e->event ? e->pend_check : e->check) : 0;
            int64_t last_sync = found ? e->last_sync_ms : 0;
            pthread_mutex_unlock(&ve->feed_lock);

            if (!found) {
                vrc = TSDB_ERR_NOTFOUND;
            } else if (st == TSDB_FEED_SLOT_INVALID) {
                vrc = TSDB_ERR_FEED_GONE;
            } else if (c->feed_id != fid || (sfid && sfid != fid) || c->event > (durable > fl ? durable : fl)) {
                vrc = TSDB_ERR_FEED_RESET;
            } else if (c->event <= cur_ev && !(resynced && st == TSDB_FEED_SLOT_RESYNCING)) {
                /* Idempotent no-op for repeated / older advances (review L2: never FEED_RESET regardless of check). */
                vrc = 0;
            } else {
                if (c->event > cur_ev && c->check != 0)
                    vrc = verify_event_check(ve, c->event, c->check);
                if (vrc == 0 && !resynced && cur_ev >= atomic_load_explicit(&ve->feed_data_fno, memory_order_acquire)) {
                    /* §2.7: an advance that passes only slot markers writes nothing (prevents idle WAL ping-pong). */
                    vrc = 0;
                } else if (vrc == 0) {
                    int64_t now = eng_mono_ms();
                    bool write_now = resynced || sync_ms == 0 || last_sync == 0 || (now - last_sync >= sync_ms);
                    if (write_now) {
                        mk_feed_slot fs = {
                            .op = MK_FSLOT_ADVANCE,
                            .sflags = resynced ? TSDB_FEED_SLOT_RESYNCED : 0,
                            .name_len = (uint16_t)nlen,
                            .slot_id = slot_id,
                            .event = c->event > cur_ev ? c->event : cur_ev,
                            .check = c->event > cur_ev ? c->check : cur_chk,
                            .name = name,
                        };
                        vrc = append_slot_marker(ve, &fs, NULL);
                        if (vrc == 0) {
                            pthread_mutex_lock(&ve->feed_lock);
                            fslot_entry *e2 = tbl_find(ve->fslots_tbl, name, nlen);
                            if (e2 && e2->slot_id == slot_id) {
                                e2->last_sync_ms = now;
                                if (e2->pend_event <= fs.event) {
                                    e2->pend_dirty = false;
                                    e2->pend_resynced = false;
                                }
                            }
                            pthread_mutex_unlock(&ve->feed_lock);
                        }
                    } else {
                        pthread_mutex_lock(&ve->feed_lock);
                        fslot_entry *e2 = tbl_find(ve->fslots_tbl, name, nlen);
                        if (e2 && e2->slot_id == slot_id && c->event > e2->pend_event) {
                            e2->pend_event = c->event;
                            e2->pend_check = c->check;
                            e2->pend_dirty = true;
                        }
                        pthread_mutex_unlock(&ve->feed_lock);
                    }
                }
            }
        }
        if (ve)
            feed_volume_unref(&ve);
        if (per_vol_status)
            per_vol_status[i] = vrc;
        if (vrc != 0 && first_err == 0)
            first_err = vrc;
    }
    return per_vol_status ? 0 : first_err;
}

int feedslot_db_drop(tsdb *db, const char *name)
{
    if (!db || !name || !feedslot_name_valid(name, strlen(name)))
        return TSDB_ERR_INVALID;
    size_t nlen = strlen(name);
    eng *root = feed_volume_ref(db, 0);
    if (!root)
        return TSDB_ERR_UNAVAILABLE;
    if (root->opt.read_only || root->opt.follow) {
        feed_volume_unref(&root);
        return TSDB_ERR_READONLY;
    }
    pthread_mutex_lock(&slot_op_mu);
    pthread_mutex_lock(&root->feed_lock);
    const fslot_entry *re = tbl_find_const(root->fslots_tbl, name, nlen);
    uint64_t slot_id = re ? re->slot_id : 0;
    bool in_root = re != NULL;
    pthread_mutex_unlock(&root->feed_lock);
    int rc = 0;
    uint32_t nv = tsdb_volume_count(db);
    if (slot_id == 0) {
        for (uint32_t v = 1; v < nv && slot_id == 0; v++) {
            eng *ve = feed_volume_ref(db, v);
            if (!ve)
                continue;
            if (ve->replica_req && atomic_load(&ve->feed_on)) {
                pthread_mutex_lock(&ve->feed_lock);
                const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, name, nlen);
                if (ve_e)
                    slot_id = ve_e->slot_id;
                pthread_mutex_unlock(&ve->feed_lock);
            }
            feed_volume_unref(&ve);
        }
    }
    if (slot_id == 0) {
        rc = TSDB_ERR_NOTFOUND;
        goto out;
    }
    /* Pre-check that no non-root volume holding this slot_id is a replica before writing any DROP marker. */
    for (uint32_t v = 1; v < nv && rc == 0; v++) {
        eng *ve = feed_volume_ref(db, v);
        if (!ve)
            continue;
        pthread_mutex_lock(&ve->feed_lock);
        const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, name, nlen);
        bool has = ve_e != NULL && ve_e->slot_id == slot_id;
        pthread_mutex_unlock(&ve->feed_lock);
        if (has && ve->rp != NULL)
            rc = TSDB_ERR_READONLY;
        feed_volume_unref(&ve);
    }
    if (rc != 0)
        goto out;
    mk_feed_slot fs = {
        .op = MK_FSLOT_DROP,
        .name_len = (uint16_t)nlen,
        .slot_id = slot_id,
        .name = name,
    };
    /* Drop on non-root volumes first, then root registry last. */
    for (uint32_t v = 1; v < nv && rc == 0; v++) {
        eng *ve = feed_volume_ref(db, v);
        if (!ve) {
            if (in_root)
                rc = TSDB_ERR_UNAVAILABLE;
            continue;
        }
        pthread_mutex_lock(&ve->feed_lock);
        const fslot_entry *ve_e = tbl_find_const(ve->fslots_tbl, name, nlen);
        bool has = ve_e != NULL && ve_e->slot_id == slot_id;
        pthread_mutex_unlock(&ve->feed_lock);
        if (has && atomic_load(&ve->feed_on))
            rc = append_slot_marker(ve, &fs, NULL);
        feed_volume_unref(&ve);
    }
    if (rc == 0 && in_root)
        rc = append_slot_marker(root, &fs, NULL);
out:
    pthread_mutex_unlock(&slot_op_mu);
    feed_volume_unref(&root);
    return rc;
}

static int load_vol_table_copy(eng *db, fslot_table *out)
{
    if (db->opt.read_only)
        return feedslot_read_ro(db, out);
    memset(out, 0, sizeof *out);
    pthread_mutex_lock(&db->feed_lock);
    const fslot_table *t = db->fslots_tbl;
    int rc = 0;
    if (t && t->nslots > 0) {
        out->slots = calloc(t->nslots, sizeof *out->slots);
        if (!out->slots) {
            rc = TSDB_ERR_NOMEM;
        } else {
            out->cap = t->nslots;
            out->next_id = t->next_id;
            for (size_t i = 0; i < t->nslots; i++) {
                out->slots[i] = t->slots[i];
                out->slots[i].vols = NULL;
                if (t->slots[i].nvols) {
                    out->slots[i].vols = malloc(t->slots[i].nvols * sizeof(uint32_t));
                    if (!out->slots[i].vols) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    memcpy(out->slots[i].vols, t->slots[i].vols, t->slots[i].nvols * sizeof(uint32_t));
                }
                out->nslots++;
            }
        }
    }
    pthread_mutex_unlock(&db->feed_lock);
    if (rc)
        fslot_table_free(out);
    return rc;
}

int feedslot_db_list(tsdb *db, tsdb_feed_slot_info **out, size_t *nout)
{
    if (out)
        *out = NULL;
    if (nout)
        *nout = 0;
    if (!db || !out || !nout)
        return TSDB_ERR_INVALID;
    eng *root = feed_volume_ref(db, 0);
    if (!root)
        return TSDB_ERR_UNAVAILABLE;
    uint32_t nv = tsdb_volume_count(db);
    fslot_table rtbl;
    memset(&rtbl, 0, sizeof rtbl);
    int rc = 0;
    if (root->opt.read_only || atomic_load(&root->feed_on)) {
        rc = load_vol_table_copy(root, &rtbl);
        if (rc == TSDB_ERR_INVALID)
            rc = 0;
    }
    feed_volume_unref(&root);
    if (rc != 0)
        return rc;

    fslot_table *vtbls = calloc(nv ? nv : 1, sizeof *vtbls);
    uint64_t *vfids = calloc(nv ? nv : 1, sizeof *vfids);
    uint64_t *vheads = calloc(nv ? nv : 1, sizeof *vheads);
    if (!vtbls || !vfids || !vheads) {
        free(vtbls), free(vfids), free(vheads);
        fslot_table_free(&rtbl);
        return TSDB_ERR_NOMEM;
    }
    for (uint32_t v = 0; v < nv; v++) {
        eng *ve = feed_volume_ref(db, v);
        if (!ve)
            continue;
        (void)load_vol_table_copy(ve, &vtbls[v]);
        if (ve->opt.read_only) {
            feed_cfg cfg;
            if (feed_cfg_read(ve->dirfd, &cfg) == 0)
                vfids[v] = cfg.feed_id;
            pthread_mutex_lock(&ve->feed_lock);
            bool have_c = ve->ro_fslots_valid;
            uint64_t dfno = ve->ro_fslots_data_fno;
            pthread_mutex_unlock(&ve->feed_lock);
            if (have_c) {
                vheads[v] = dfno;
            } else {
                feed_pos_rec fp;
                if (feed_pos_read(ve->dirfd, &fp) == 0)
                    vheads[v] = feedslot_last_data_fno(ve, fp.fno);
            }
        } else {
            pthread_mutex_lock(&ve->feed_lock);
            vfids[v] = ve->feed.feed_id;
            pthread_mutex_unlock(&ve->feed_lock);
            vheads[v] = atomic_load_explicit(&ve->feed_data_fno, memory_order_acquire);
        }
        /* H2: merge any cluster-only slots found on cluster volumes v >= 1 into rtbl for listing. */
        if (v >= 1 && ve->replica_req) {
            for (size_t j = 0; j < vtbls[v].nslots && rc == 0; j++) {
                const fslot_entry *ce = &vtbls[v].slots[j];
                fslot_entry *ex = tbl_find(&rtbl, ce->name, strlen(ce->name));
                if (!ex) {
                    if (rtbl.nslots == rtbl.cap) {
                        size_t nc = rtbl.cap ? rtbl.cap * 2 : 8;
                        fslot_entry *ns = realloc(rtbl.slots, nc * sizeof *ns);
                        if (!ns) {
                            rc = TSDB_ERR_NOMEM;
                            break;
                        }
                        rtbl.slots = ns;
                        rtbl.cap = nc;
                    }
                    ex = &rtbl.slots[rtbl.nslots++];
                    *ex = *ce;
                    ex->flags &= (uint16_t)~TSDB_FEED_SLOT_ALL_VOLUMES;
                    ex->vols = NULL;
                    ex->nvols = 0;
                }
                if (!(ex->flags & TSDB_FEED_SLOT_ALL_VOLUMES) && ex->slot_id == ce->slot_id) {
                    bool have_v = false;
                    for (uint32_t k = 0; k < ex->nvols; k++)
                        if (ex->vols[k] == v)
                            have_v = true;
                    if (!have_v) {
                        uint32_t *nv2 = realloc(ex->vols, (size_t)(ex->nvols + 1) * sizeof *nv2);
                        if (!nv2) {
                            rc = TSDB_ERR_NOMEM;
                            break;
                        }
                        ex->vols = nv2;
                        ex->vols[ex->nvols++] = v;
                    }
                }
            }
        }
        feed_volume_unref(&ve);
    }
    if (rc != 0 || rtbl.nslots == 0) {
        for (uint32_t v = 0; v < nv; v++)
            fslot_table_free(&vtbls[v]);
        free(vtbls), free(vfids), free(vheads);
        fslot_table_free(&rtbl);
        return rc;
    }
    tsdb_feed_slot_info *res = calloc(rtbl.nslots, sizeof *res);
    if (!res) {
        for (uint32_t v = 0; v < nv; v++)
            fslot_table_free(&vtbls[v]);
        free(vtbls), free(vfids), free(vheads);
        fslot_table_free(&rtbl);
        return TSDB_ERR_NOMEM;
    }

    for (size_t i = 0; i < rtbl.nslots; i++) {
        const fslot_entry *re = &rtbl.slots[i];
        tsdb_feed_slot_info *si = &res[i];
        memcpy(si->name, re->name, sizeof si->name);
        memcpy(si->owner, re->owner, sizeof si->owner);
        si->slot_id = re->slot_id;
        si->state = re->state == TSDB_FEED_SLOT_CREATING ? TSDB_FEED_SLOT_CREATING : TSDB_FEED_SLOT_ACTIVE;
        si->flags = re->flags;
        si->inv_reason = TSDB_FEED_SLOT_INV_NONE;
        si->max_age_s = re->max_age_s;
        si->max_bytes = re->max_bytes;

        size_t ncov = (re->flags & TSDB_FEED_SLOT_ALL_VOLUMES) ? nv : re->nvols;
        if (ncov > 0) {
            si->vols = calloc(ncov, sizeof *si->vols);
            if (!si->vols) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            for (size_t k = 0; k < ncov; k++) {
                uint32_t v = (re->flags & TSDB_FEED_SLOT_ALL_VOLUMES) ? (uint32_t)k : re->vols[k];
                tsdb_feed_slot_vol_info *vi = &si->vols[si->nvols++];
                vi->volume = v;
                vi->feed_id = v < nv ? vfids[v] : 0;
                const fslot_entry *ve = v < nv ? tbl_find_const(&vtbls[v], re->name, strlen(re->name)) : NULL;
                if (ve && ve->slot_id == re->slot_id) {
                    vi->feed_id = ve->feed_id ? ve->feed_id : (v < nv ? vfids[v] : 0);
                    vi->state = ve->state;
                    vi->inv_reason = ve->inv_reason;
                    vi->event = ve->event;
                    vi->check = ve->check;
                    vi->held_bytes = ve->held_bytes;
                    vi->lag_ms = ve->lag_ms;
                    if (v < nv && vheads[v] > ve->event)
                        vi->lag_events = vheads[v] - ve->event;
                    if (ve->state == TSDB_FEED_SLOT_INVALID && si->state != TSDB_FEED_SLOT_INVALID) {
                        si->state = TSDB_FEED_SLOT_INVALID;
                        si->inv_reason = ve->inv_reason;
                    } else if (ve->state == TSDB_FEED_SLOT_RESYNCING && si->state == TSDB_FEED_SLOT_ACTIVE) {
                        si->state = TSDB_FEED_SLOT_RESYNCING;
                    }
                } else {
                    vi->state = TSDB_FEED_SLOT_INVALID;
                }
            }
        }
    }

    for (uint32_t v = 0; v < nv; v++)
        fslot_table_free(&vtbls[v]);
    free(vtbls);
    free(vfids);
    free(vheads);
    size_t total = rtbl.nslots;
    fslot_table_free(&rtbl);
    if (rc) {
        feedslot_db_list_free(res, total);
        return rc;
    }
    *out = res;
    *nout = total;
    return 0;
}

void feedslot_db_list_free(tsdb_feed_slot_info *list, size_t n)
{
    if (!list)
        return;
    for (size_t i = 0; i < n; i++)
        free(list[i].vols);
    free(list);
}

/* --------------------------------------------------------- lookup for open/auth */

int feedslot_lookup_root(tsdb *db, const char *name, fslot_open_info *out)
{
    memset(out, 0, sizeof *out);
    if (!db || !name || !feedslot_name_valid(name, strlen(name)))
        return TSDB_ERR_INVALID;
    eng *root = feed_volume_ref(db, 0);
    if (!root)
        return TSDB_ERR_UNAVAILABLE;
    fslot_table rtbl;
    memset(&rtbl, 0, sizeof rtbl);
    int rc = 0;
    if (root->opt.read_only || atomic_load(&root->feed_on)) {
        rc = load_vol_table_copy(root, &rtbl);
        if (rc == TSDB_ERR_INVALID)
            rc = 0;
    }
    feed_volume_unref(&root);
    if (rc)
        return rc;
    const fslot_entry *e = tbl_find_const(&rtbl, name, strlen(name));
    if (e) {
        out->slot_id = e->slot_id;
        out->state = e->state;
        out->inv_reason = e->inv_reason;
        out->flags = e->flags;
        memcpy(out->owner, e->owner, sizeof out->owner);
        if (e->nvols) {
            out->vols = malloc(e->nvols * sizeof(uint32_t));
            if (!out->vols) {
                fslot_table_free(&rtbl);
                return TSDB_ERR_NOMEM;
            }
            memcpy(out->vols, e->vols, e->nvols * sizeof(uint32_t));
            out->nvols = e->nvols;
        }
        fslot_table_free(&rtbl);
        return 0;
    }
    fslot_table_free(&rtbl);
    /* H2: fall back to scanning replicated cluster volumes (v >= 1) so failover to another node finds the slot. */
    uint32_t nv = tsdb_volume_count(db);
    size_t nlen = strlen(name);
    for (uint32_t v = 1; v < nv; v++) {
        eng *ve = feed_volume_ref(db, v);
        if (!ve)
            continue;
        if (ve->replica_req && atomic_load(&ve->feed_on)) {
            fslot_table vt;
            if (load_vol_table_copy(ve, &vt) == 0) {
                const fslot_entry *ce = tbl_find_const(&vt, name, nlen);
                if (ce && (out->slot_id == 0 || ce->slot_id == out->slot_id)) {
                    if (out->slot_id == 0) {
                        out->slot_id = ce->slot_id;
                        out->state = ce->state;
                        out->inv_reason = ce->inv_reason;
                        out->flags = (uint16_t)(ce->flags & ~TSDB_FEED_SLOT_ALL_VOLUMES);
                        memcpy(out->owner, ce->owner, sizeof out->owner);
                    }
                    uint32_t *nv2 = realloc(out->vols, (out->nvols + 1) * sizeof *nv2);
                    if (!nv2) {
                        fslot_table_free(&vt);
                        feed_volume_unref(&ve);
                        feedslot_open_info_free(out);
                        return TSDB_ERR_NOMEM;
                    }
                    out->vols = nv2;
                    out->vols[out->nvols++] = v;
                }
                fslot_table_free(&vt);
            }
        }
        feed_volume_unref(&ve);
    }
    return out->nvols > 0 ? 0 : TSDB_ERR_NOTFOUND;
}

void feedslot_open_info_free(fslot_open_info *info)
{
    if (!info)
        return;
    free(info->vols);
    info->vols = NULL;
    info->nvols = 0;
}

int feedslot_lookup_vol(eng *db, const char *name, uint64_t slot_id, uint64_t *feed_id, uint64_t *event,
                        uint32_t *check, uint8_t *state, uint8_t *inv_reason)
{
    if (!db || !name)
        return TSDB_ERR_INVALID;
    fslot_table tbl;
    int rc = load_vol_table_copy(db, &tbl);
    if (rc)
        return rc;
    const fslot_entry *e = tbl_find_const(&tbl, name, strlen(name));
    if (!e || (slot_id != 0 && e->slot_id != slot_id) || !entry_holds_self(e)) {
        fslot_table_free(&tbl);
        return TSDB_ERR_NOTFOUND;
    }
    bool use_pend = e->pend_event > e->event;
    if (feed_id)
        *feed_id = e->feed_id;
    if (event)
        *event = use_pend ? e->pend_event : e->event;
    if (check)
        *check = use_pend ? e->pend_check : e->check;
    if (state)
        *state = e->state;
    if (inv_reason)
        *inv_reason = e->inv_reason;
    fslot_table_free(&tbl);
    return 0;
}
