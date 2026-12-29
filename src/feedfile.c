/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The change feed's files (feed.h): FEED, FEEDSLOTS, the word in META, and the order in which they are made and
 * removed. docs/design-cdc.md 2.7 and 2.13.
 *
 * FEED is replaced like META (tmp, fsync, rename): followers on other hosts read it by name. FEEDSLOTS is written in
 * place like MANIFEST and FNO, never renamed after it is made: two checksummed 4 KiB halves, the anchor (the newest
 * checkpoint known durable) and the scratch. A checkpoint goes to the scratch, is fdatasynced, and only then is the
 * scratch the anchor; so the anchor is never overwritten, and after a power loss it is intact. Its checkpoint now
 * holds the cleaner's floor; the halves are chosen by `gen` (a cleaner-only checkpoint does not move `ckpt_fno`,
 * so two halves can tie on it). The file is made at its full size. ENOSPC on a copy-on-write file system can still
 * happen on an in-place write (ZFS): it is fail-stop like any failed write of this file, and the free-space rule acts
 * long before that point.
 */
#include "internal.h"
#include "feedslot.h"
#include "ondisk.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>

#define FEED_MAGIC 0x3145454644425354ull /* "TSDBFEE1" little endian */
#define FSLOTS_MAGIC 0x314c534644425354ull /* "TSDBFSL1" */
#define FEEDPOS_MAGIC 0x31534f5046445354ull /* "TSDFPOS1" */
#define FEED_SIZE 64
#define FEEDPOS_SIZE 40
#define FS_PAGE 4096
#define FS_HDR 64

_Atomic int feed_pos_write_ms = FEEDPOS_DEFAULT_MS;

/* ------------------------------------------------------------------ names */

bool fwal_file_name(const char *name)
{
    return strlen(name) == 25 && strncmp(name, "fwal_", 5) == 0 && strspn(name + 5, "0123456789abcdef") == 16 &&
           strcmp(name + 21, ".log") == 0;
}

void fwal_name(char *buf, size_t len, uint64_t seq) { snprintf(buf, len, "fwal_%016" PRIx64 ".log", seq); }

/* ------------------------------------------------------------- small I/O */

static int dsync(const feed_dir *d)
{
    if (d->db)
        return eng_sync_dir(d->db, "fsync of the directory after a change of the feed's files");
    return !d->sync || tsdb_fsync(d->dirfd) == 0 ? 0 : TSDB_ERR_IO;
}

static int read_whole(int dirfd, const char *name, uint8_t **out, size_t *len)
{
    *out = NULL;
    *len = 0;
    int fd = openat(dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    size_t cap = 4096, n = 0;
    uint8_t *b = malloc(cap + 1);
    if (!b) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    for (;;) {
        if (n == cap) {
            uint8_t *nb = realloc(b, cap * 2 + 1);
            if (!nb) {
                free(b);
                close(fd);
                return TSDB_ERR_NOMEM;
            }
            b = nb;
            cap *= 2;
        }
        ssize_t r = read(fd, b + n, cap - n);
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            free(b);
            close(fd);
            return TSDB_ERR_IO;
        }
        if (r == 0)
            break;
        n += (size_t)r;
    }
    close(fd);
    b[n] = 0;
    *out = b;
    *len = n;
    return 0;
}

/* tmp, write, fsync, rename. The directory fsync is the caller's. */
static int put_file(const feed_dir *d, const char *tmp, const char *name, const void *data, size_t n)
{
    int fd = openat(d->dirfd, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    const uint8_t *p = data;
    size_t left = n;
    bool ok = true;
    while (left && ok) {
        ssize_t w = write(fd, p, left);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0) {
            ok = false;
            break;
        }
        p += w;
        left -= (size_t)w;
    }
    if (ok && d->sync && tsdb_fsync(fd) != 0)
        ok = false;
    close(fd);
    if (ok && renameat(d->dirfd, tmp, d->dirfd, name) != 0)
        ok = false;
    if (!ok) {
        int e = errno;
        unlinkat(d->dirfd, tmp, 0);
        errno = e;
        return TSDB_ERR_IO;
    }
    return 0;
}

/* ------------------------------------------------------------------ FEED */

void feed_cfg_defaults(feed_cfg *c, const feed_opts *o)
{
    memset(c, 0, sizeof *c);
    c->retention_s = o && o->retention_s ? o->retention_s : FEED_DEF_RETENTION_S;
    c->max_bytes = o && o->max_bytes ? o->max_bytes : FEED_DEF_MAX_BYTES;
    c->min_free_pct = o && o->min_free_pct ? o->min_free_pct : FEED_DEF_MIN_FREE_PCT;
    c->created_ms = eng_wall_ms();
    while (c->feed_id == 0) {
        if (getrandom(&c->feed_id, sizeof c->feed_id, 0) != (ssize_t)sizeof c->feed_id)
            c->feed_id = (uint64_t)eng_wall_ms() * 0x9e3779b97f4a7c15ull ^ (uint64_t)getpid();
    }
}

uint64_t feed_cluster_id_from_uuid(const uint8_t uuid[16])
{
    return xxh64(uuid, 16, 0x46454544434c5553ull) | 1ull;
}

static void feed_fill(uint8_t *b, const feed_cfg *c)
{
    uint32_t version = 1;
    memset(b, 0, FEED_SIZE);
    uint64_t magic = FEED_MAGIC;
    memcpy(b, &magic, 8);
    memcpy(b + 8, &c->feed_id, 8);
    memcpy(b + 16, &c->max_bytes, 8);
    memcpy(b + 24, &c->created_ms, 8);
    memcpy(b + 32, &c->retention_s, 4);
    memcpy(b + 36, &c->min_free_pct, 4);
    memcpy(b + 40, &c->seeded, 4);
    memcpy(b + 44, &version, 4);
    uint64_t h = xxh64(b, 56, 0);
    memcpy(b + 56, &h, 8);
}

static bool feed_parse(const uint8_t *b, size_t n, feed_cfg *c)
{
    uint64_t magic, h;
    uint32_t version;
    if (n != FEED_SIZE)
        return false;
    memcpy(&magic, b, 8);
    memcpy(&h, b + 56, 8);
    memcpy(&version, b + 44, 4);
    if (magic != FEED_MAGIC || h != xxh64(b, 56, 0) || version != 1)
        return false;
    memcpy(&c->feed_id, b + 8, 8);
    memcpy(&c->max_bytes, b + 16, 8);
    memcpy(&c->created_ms, b + 24, 8);
    memcpy(&c->retention_s, b + 32, 4);
    memcpy(&c->min_free_pct, b + 36, 4);
    memcpy(&c->seeded, b + 40, 4);
    return c->feed_id != 0;
}

int feed_cfg_read(int dirfd, feed_cfg *c)
{
    uint8_t *b;
    size_t n;
    int rc = read_whole(dirfd, FEED_FILE, &b, &n);
    if (rc)
        return rc;
    bool ok = feed_parse(b, n, c);
    free(b);
    return ok ? 0 : TSDB_ERR_CORRUPT;
}

int feed_cfg_write(const feed_dir *d, const feed_cfg *c)
{
    uint8_t b[FEED_SIZE];
    feed_fill(b, c);
    return put_file(d, FEED_FILE ".tmp", FEED_FILE, b, sizeof b);
}

/* -------------------------------------------------------------- FEEDSLOTS */

static void fs_fill(uint8_t *page, const fslots *s, const uint8_t *body)
{
    memset(page, 0, FS_PAGE);
    uint64_t magic = FSLOTS_MAGIC;
    memcpy(page, &magic, 8);
    memcpy(page + 8, &s->gen, 8);
    memcpy(page + 16, &s->floor_event, 8);
    memcpy(page + 24, &s->ret_fed, 8);
    memcpy(page + 32, &s->ckpt_fno, 8);
    memcpy(page + 40, &s->floor_check, 4);
    memcpy(page + 44, &s->body_len, 4);
    if (s->body_len && body)
        memcpy(page + FS_HDR, body, s->body_len);
    uint64_t h = xxh64(page + FS_HDR, s->body_len, xxh64(page, 56, 0));
    memcpy(page + 56, &h, 8);
}

static bool fs_parse(const uint8_t *page, fslots *s)
{
    uint64_t magic, h;
    memcpy(&magic, page, 8);
    memcpy(&h, page + 56, 8);
    fslots t;
    memcpy(&t.gen, page + 8, 8);
    memcpy(&t.floor_event, page + 16, 8);
    memcpy(&t.ret_fed, page + 24, 8);
    memcpy(&t.ckpt_fno, page + 32, 8);
    memcpy(&t.floor_check, page + 40, 4);
    memcpy(&t.body_len, page + 44, 4);
    if (magic != FSLOTS_MAGIC || t.body_len > FS_PAGE - FS_HDR || h != xxh64(page + FS_HDR, t.body_len, xxh64(page, 56, 0)))
        return false;
    *s = t;
    return true;
}

/* Both halves of a file image: *best is the valid one with the higher gen (index in *which). 0, or CORRUPT. */
static int fs_pick(const uint8_t *img, size_t n, fslots *best, int *which, bool *torn)
{
    fslots s[2];
    bool ok[2];
    for (int i = 0; i < 2; i++)
        ok[i] = n >= (size_t)(i + 1) * FS_PAGE && fs_parse(img + (size_t)i * FS_PAGE, &s[i]);
    if (!ok[0] && !ok[1])
        return TSDB_ERR_CORRUPT;
    int b = !ok[0] || (ok[1] && s[1].gen > s[0].gen) ? 1 : 0;
    *best = s[b];
    if (which)
        *which = b;
    if (torn)
        *torn = !(ok[0] && ok[1]);
    return 0;
}

int fslots_read_full(int dirfd, fslots *s, uint8_t *body_out, size_t body_cap)
{
    uint8_t *b;
    size_t n;
    int rc = read_whole(dirfd, FEEDSLOTS_FILE, &b, &n);
    if (rc)
        return rc;
    int which = 0;
    rc = fs_pick(b, n, s, &which, NULL);
    if (rc == 0 && s->body_len > 0 && body_out) {
        if (s->body_len > body_cap)
            rc = TSDB_ERR_NOMEM;
        else
            memcpy(body_out, b + (size_t)which * FS_PAGE + FS_HDR, s->body_len);
    }
    free(b);
    return rc;
}

int fslots_read(int dirfd, fslots *s)
{
    return fslots_read_full(dirfd, s, NULL, 0);
}

/* Makes FEEDSLOTS at its full size: both halves valid, the anchor (gen 1) and a copy (gen 0). */
static int fslots_make(const feed_dir *d, uint64_t floor_event, uint64_t ret_fed)
{
    uint8_t *img = calloc(2, FS_PAGE);
    if (!img)
        return TSDB_ERR_NOMEM;
    fslots s = {.gen = 1, .floor_event = floor_event, .ret_fed = ret_fed, .ckpt_fno = floor_event};
    fs_fill(img, &s, NULL);
    s.gen = 0;
    fs_fill(img + FS_PAGE, &s, NULL);
    int rc = put_file(d, FEEDSLOTS_FILE ".tmp", FEEDSLOTS_FILE, img, 2 * FS_PAGE);
    free(img);
    return rc;
}

static bool fslots_intact(int dirfd)
{
    uint8_t *b;
    size_t n;
    if (read_whole(dirfd, FEEDSLOTS_FILE, &b, &n) != 0)
        return false;
    fslots s;
    bool ok = n == 2 * FS_PAGE && fs_parse(b, &s) && fs_parse(b + FS_PAGE, &s);
    free(b);
    return ok;
}

/* The engine's side: FEEDSLOTS opened for writing, the anchor chosen. What is read is what the disk holds (ondisk.c),
 * so the chosen half is the anchor from here on. Both halves bad is damage and fails the open. */
int fslots_open(struct eng *db)
{
    if (db->fs_fd >= 0)
        return 0;
    int fd = openat(db->dirfd, FEEDSLOTS_FILE, O_RDWR | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    if (db->opt.fsync && ondisk_file(fd, FEEDSLOTS_FILE) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint8_t img[2 * FS_PAGE];
    size_t got = 0;
    while (got < sizeof img) {
        ssize_t r = pread(fd, img + got, sizeof img - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    fslots s;
    int which = 0;
    if (fs_pick(img, got, &s, &which, NULL) != 0) {
        close(fd);
        fprintf(stderr, "tsdb: %s/FEEDSLOTS has no valid half: the open fails (restore it from a backup, or run "
                        "`tsdb DIR feed disable` after moving it away)\n", db->dir);
        return TSDB_ERR_CORRUPT;
    }
    if (s.body_len > 0) {
        int lrc = feedslot_eng_load_body(db, img + (size_t)which * FS_PAGE + FS_HDR, s.body_len, s.ckpt_fno);
        if (lrc != 0) {
            close(fd);
            fprintf(stderr, "tsdb: %s/FEEDSLOTS slot table is damaged: the open fails\n", db->dir);
            return lrc;
        }
    } else {
        feedslot_eng_free(db);
    }
    db->fs_fd = fd;
    db->fs_anchor = which;
    db->fs_gen = s.gen;
    db->fs_ret_fed = s.ret_fed;
    db->fs_ckpt_fno = s.ckpt_fno;
    pthread_mutex_lock(&db->feed_lock);
    db->feed_floor_event = s.floor_event;
    db->feed_floor_check = s.floor_check;
    pthread_mutex_unlock(&db->feed_lock);
    return 0;
}

void fslots_close(struct eng *db)
{
    if (db->fs_fd >= 0 && !db->opt.read_only && !eng_hands_off(db) && atomic_load(&db->feed_on) && eng_check(db) == 0) {
        pthread_mutex_lock(&db->feed_lock);
        bool dirty = feedslot_eng_dirty_locked(db);
        uint64_t fl = db->feed_floor_event;
        uint32_t fc = db->feed_floor_check;
        pthread_mutex_unlock(&db->feed_lock);
        if (dirty)
            (void)fslots_checkpoint(db, fl, fc, true);
    }
    feed_pos_close(db);
    feedslot_eng_free(db);
    if (db->fs_fd >= 0)
        close(db->fs_fd);
    db->fs_fd = -1;
}

/* --------------------------------------------------------------- FEEDPOS (F5) */

/* Open, pwrite in place at offset 0, and close without fsync: on NFS, close() flushes the 40 bytes to the server
 * (close-to-open consistency, as manifest_publish does) so remote followers observe the durable bound promptly. */
static void fpos_write_once(eng *db, uint64_t seq, uint64_t off, uint64_t fno)
{
    int fd = openat(db->dirfd, FEEDPOS_FILE, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return;
    uint8_t b[FEEDPOS_SIZE];
    uint64_t magic = FEEDPOS_MAGIC;
    memcpy(b, &magic, 8);
    memcpy(b + 8, &seq, 8);
    memcpy(b + 16, &off, 8);
    memcpy(b + 24, &fno, 8);
    uint64_t h = xxh64(b, 32, 0);
    memcpy(b + 32, &h, 8);
    size_t done = 0;
    while (done < sizeof b) {
        ssize_t w = pwrite(fd, b + done, sizeof b - done, (off_t)done);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            break;
        done += (size_t)w;
    }
    close(fd); /* unsynced hint for followers: a lost/failed write leaves an older, still true, value */
}

/* Record the writer's newest durable position for NFS followers.
 * Non-forced calls (from wal_durable_set under the WAL writer role) NEVER perform file I/O inline so group commits
 * never stall on NFS close(): they only record (seq, off, fno) and wake the cleaner thread via broadcast.
 * Forced calls (open, flush rotation, close) write FEEDPOS inline once any in-flight write finishes. */
void feed_pos_note(eng *db, uint64_t seq, uint64_t off, uint64_t fno, bool force)
{
    if (!db || db->opt.read_only || db->opt.follow)
        return;
    pthread_mutex_lock(&db->feed_lock);
    if (!atomic_load(&db->feed_on)) {
        pthread_mutex_unlock(&db->feed_lock);
        return;
    }
    bool was_dirty = db->fpos_dirty;
    if (fno > db->fpos_fno || (fno == db->fpos_fno && (seq > db->fpos_seq || (seq == db->fpos_seq && off > db->fpos_off)))) {
        db->fpos_seq = seq;
        db->fpos_off = off;
        db->fpos_fno = fno;
        db->fpos_dirty = true;
    }
    if (!force) {
        if (db->fpos_dirty && !was_dirty)
            pthread_cond_broadcast(&db->feed_cv);
        pthread_mutex_unlock(&db->feed_lock);
        return;
    }
    while (db->fpos_busy)
        pthread_cond_wait(&db->feed_cv, &db->feed_lock);
    bool due = atomic_load(&db->feed_on) && db->fpos_dirty;
    uint64_t wseq = 0, woff = 0, wfno = 0;
    if (due) {
        db->fpos_busy = true;
        db->fpos_dirty = false;
        db->fpos_write_ms = eng_mono_ms();
        wseq = db->fpos_seq;
        woff = db->fpos_off;
        wfno = db->fpos_fno;
    }
    pthread_mutex_unlock(&db->feed_lock);
    if (due) {
        fpos_write_once(db, wseq, woff, wfno);
        pthread_mutex_lock(&db->feed_lock);
        db->fpos_busy = false;
        pthread_cond_broadcast(&db->feed_cv);
        pthread_mutex_unlock(&db->feed_lock);
    }
}

int feed_pos_wait_ms_locked(eng *db)
{
    if (!db || db->opt.read_only || db->opt.follow || !atomic_load(&db->feed_on) || !db->fpos_dirty)
        return -1;
    if (db->fpos_busy)
        return 5;
    int iv = atomic_load_explicit(&feed_pos_write_ms, memory_order_relaxed);
    int64_t interval = iv >= 0 ? iv : FEEDPOS_DEFAULT_MS;
    if (db->fpos_write_ms == 0)
        return 0;
    int64_t elapsed = eng_mono_ms() - db->fpos_write_ms;
    if (elapsed >= interval)
        return 0;
    int rem = (int)(interval - elapsed);
    return rem > 0 ? rem : 1;
}

int feed_pos_flush_due(eng *db)
{
    if (!db || db->opt.read_only || db->opt.follow)
        return -1;
    pthread_mutex_lock(&db->feed_lock);
    if (!atomic_load(&db->feed_on) || !db->fpos_dirty) {
        pthread_mutex_unlock(&db->feed_lock);
        return -1;
    }
    int64_t now = eng_mono_ms();
    int iv = atomic_load_explicit(&feed_pos_write_ms, memory_order_relaxed);
    int64_t interval = iv >= 0 ? iv : FEEDPOS_DEFAULT_MS;
    int64_t elapsed = db->fpos_write_ms ? now - db->fpos_write_ms : interval;
    if (db->fpos_busy || elapsed < interval) {
        int rem = elapsed < interval ? (int)(interval - elapsed) : 5;
        pthread_mutex_unlock(&db->feed_lock);
        return rem > 0 ? rem : 1;
    }
    db->fpos_busy = true;
    db->fpos_dirty = false;
    db->fpos_write_ms = now;
    uint64_t wseq = db->fpos_seq, woff = db->fpos_off, wfno = db->fpos_fno;
    pthread_mutex_unlock(&db->feed_lock);
    fpos_write_once(db, wseq, woff, wfno);
    pthread_mutex_lock(&db->feed_lock);
    db->fpos_busy = false;
    pthread_cond_broadcast(&db->feed_cv);
    int next = db->fpos_dirty ? (interval > 0 ? (int)interval : 1) : -1;
    pthread_mutex_unlock(&db->feed_lock);
    return next;
}

void feed_pos_flush(eng *db)
{
    if (!db || db->opt.read_only || db->opt.follow)
        return;
    pthread_mutex_lock(&db->feed_lock);
    while (db->fpos_busy)
        pthread_cond_wait(&db->feed_cv, &db->feed_lock);
    bool due = atomic_load(&db->feed_on) && db->fpos_dirty;
    uint64_t wseq = 0, woff = 0, wfno = 0;
    if (due) {
        db->fpos_busy = true;
        db->fpos_dirty = false;
        db->fpos_write_ms = eng_mono_ms();
        wseq = db->fpos_seq;
        woff = db->fpos_off;
        wfno = db->fpos_fno;
    }
    pthread_mutex_unlock(&db->feed_lock);
    if (due) {
        fpos_write_once(db, wseq, woff, wfno);
        pthread_mutex_lock(&db->feed_lock);
        db->fpos_busy = false;
        pthread_cond_broadcast(&db->feed_cv);
        pthread_mutex_unlock(&db->feed_lock);
    }
}

void feed_pos_close(eng *db)
{
    if (!db)
        return;
    /* Wait for any concurrent fpos_write_once to finish; if feed_on is still true (clean close, not eng_feed_disable),
     * flush any pending dirty position first. After feed_on became false, no new writer can start under feed_lock. */
    feed_pos_flush(db);
    pthread_mutex_lock(&db->feed_lock);
    while (db->fpos_busy)
        pthread_cond_wait(&db->feed_cv, &db->feed_lock);
    db->fpos_dirty = false;
    db->fpos_write_ms = 0;
    db->fpos_seq = db->fpos_off = db->fpos_fno = 0;
    pthread_mutex_unlock(&db->feed_lock);
}

int feed_pos_read(int dirfd, feed_pos_rec *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    memset(out, 0, sizeof *out);
    int fd = openat(dirfd, FEEDPOS_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    uint8_t b[FEEDPOS_SIZE];
    ssize_t r;
    do {
        r = pread(fd, b, sizeof b, 0);
    } while (r < 0 && errno == EINTR);
    close(fd);
    if (r < 0)
        return TSDB_ERR_IO;
    if (r != FEEDPOS_SIZE)
        return TSDB_ERR_CORRUPT;
    uint64_t magic, h;
    memcpy(&magic, b, 8);
    memcpy(&h, b + 32, 8);
    if (magic != FEEDPOS_MAGIC || h != xxh64(b, 32, 0))
        return TSDB_ERR_CORRUPT;
    memcpy(&out->seq, b + 8, 8);
    memcpy(&out->off, b + 16, 8);
    memcpy(&out->fno, b + 24, 8);
    return 0;
}

/* A checkpoint of floor + slot table: scratch half, fdatasync, then it is the anchor. Never writes the anchor.
 * A failed write or fdatasync is fail-stop: a retried fdatasync proves nothing. Caller is the cleaner or close/open. */
int fslots_checkpoint(struct eng *db, uint64_t floor_event, uint32_t floor_check, bool force)
{
    if (db->fs_fd < 0)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&db->feed_ckpt_lock);
    pthread_mutex_lock(&db->feed_lock);
    uint64_t cur = db->feed_floor_event;
    uint32_t cur_chk = db->feed_floor_check;
    bool slot_dirty = feedslot_eng_dirty_locked(db);
    if (floor_event <= cur && !slot_dirty && !force) {
        pthread_mutex_unlock(&db->feed_lock);
        pthread_mutex_unlock(&db->feed_ckpt_lock);
        return 0;
    }
    uint64_t new_fl = floor_event > cur ? floor_event : cur;
    uint32_t new_fc = floor_event > cur ? floor_check : cur_chk;
    uint8_t body[FS_PAGE - FS_HDR];
    uint32_t body_len = 0;
    uint64_t ckpt = db->fs_ckpt_fno;
    int erc = feedslot_eng_encode_locked(db, body, sizeof body, &body_len, &ckpt);
    pthread_mutex_unlock(&db->feed_lock);
    if (erc) {
        pthread_mutex_unlock(&db->feed_ckpt_lock);
        return erc;
    }
    int rc = eng_check(db);
    if (rc) {
        pthread_mutex_unlock(&db->feed_ckpt_lock);
        return rc;
    }
    uint8_t page[FS_PAGE];
    fslots s = {.gen = db->fs_gen + 1, .floor_event = new_fl, .ret_fed = db->fs_ret_fed,
                .ckpt_fno = ckpt, .floor_check = new_fc, .body_len = body_len};
    fs_fill(page, &s, body_len ? body : NULL);
    int scratch = 1 - db->fs_anchor;
    errno = 0;
    ssize_t w = pwrite(db->fs_fd, page, FS_PAGE, (off_t)scratch * FS_PAGE);
    int err = w == FS_PAGE ? 0 : (w >= 0 ? ENOSPC : errno);
    if (err == 0 && db->opt.fsync && tsdb_fdatasync(db->fs_fd) != 0)
        err = errno ? errno : EIO;
    if (err) {
        eng_fail(db, "FEEDSLOTS write", err);
        pthread_mutex_unlock(&db->feed_ckpt_lock);
        return TSDB_ERR_IO;
    }
    db->fs_anchor = scratch;
    db->fs_gen = s.gen;
    db->fs_ckpt_fno = ckpt;
    pthread_mutex_lock(&db->feed_lock);
    db->feed_floor_event = new_fl;
    db->feed_floor_check = new_fc;
    feedslot_eng_mark_clean_locked(db, ckpt);
    pthread_mutex_unlock(&db->feed_lock);
    pthread_mutex_unlock(&db->feed_ckpt_lock);
    return 0;
}

int fslots_set_floor(struct eng *db, uint64_t floor_event, uint32_t floor_check)
{
    return fslots_checkpoint(db, floor_event, floor_check, false);
}

int fslots_snapshot_capture(struct eng *db, uint64_t floor_event, uint64_t ckpt_fno, feed_cfg *cfg_out,
                            uint8_t **img_out, size_t *img_len_out)
{
    *img_out = NULL;
    *img_len_out = 0;
    uint8_t body[FS_PAGE - FS_HDR];
    uint32_t body_len = 0;
    uint64_t ckpt = ckpt_fno;
    pthread_mutex_lock(&db->feed_lock);
    if (cfg_out)
        *cfg_out = db->feed;
    uint64_t fl = MAX(db->feed_floor_event, floor_event);
    uint32_t fc = db->feed_floor_event >= floor_event ? db->feed_floor_check : 0;
    uint64_t ret_fed = db->fs_ret_fed;
    int rc = feedslot_eng_encode_locked(db, body, sizeof body, &body_len, &ckpt);
    pthread_mutex_unlock(&db->feed_lock);
    if (rc)
        return rc;
    uint8_t *img = calloc(2, FS_PAGE);
    if (!img)
        return TSDB_ERR_NOMEM;
    /* Keep ckpt_fno at the caller's bound (<= P, lowered below any in-flight MK_FEED_SLOT pin) so any unapplied
     * MK_FEED_SLOT markers <= P in shipped WAL segments replay on the snapshot recipient. */
    fslots s = {.gen = 1, .floor_event = fl, .ret_fed = ret_fed, .ckpt_fno = ckpt_fno, .floor_check = fc,
                .body_len = body_len};
    fs_fill(img, &s, body_len ? body : NULL);
    s.gen = 0;
    fs_fill(img + FS_PAGE, &s, body_len ? body : NULL);
    *img_out = img;
    *img_len_out = 2 * FS_PAGE;
    return 0;
}

int fslots_snapshot_write_img(int dirfd, const uint8_t *img, size_t img_len)
{
    feed_dir d = {dirfd, NULL, false};
    return put_file(&d, FEEDSLOTS_FILE ".tmp", FEEDSLOTS_FILE, img, img_len);
}

int fslots_snapshot_write(struct eng *db, int dirfd, uint64_t floor_event)
{
    uint8_t *img = NULL;
    size_t img_len = 0;
    int rc = fslots_snapshot_capture(db, floor_event, floor_event, NULL, &img, &img_len);
    if (rc == 0)
        rc = fslots_snapshot_write_img(dirfd, img, img_len);
    free(img);
    return rc;
}

/* ------------------------------------------------------------ META's word */

static const char *line_end(const char *l) { const char *e = strchr(l, '\n'); return e ? e : l + strlen(l); }

static __thread bool cluster_open_ok;
void meta_cluster_open_allow(bool on) { cluster_open_ok = on; }
bool meta_cluster_open_allowed(void) { return cluster_open_ok; }

static __thread bool nfsha_open_ok;
static __thread struct shlock_grant *nfsha_open_g;
void meta_nfsha_open_allow(bool on)
{
    nfsha_open_ok = on;
    if (!on)
        nfsha_open_g = NULL;
}
bool meta_nfsha_open_allowed(void) { return nfsha_open_ok; }
void meta_nfsha_open_grant(struct shlock_grant *g) { nfsha_open_g = g; }
struct shlock_grant *meta_nfsha_open_grant_get(void) { return nfsha_open_g; }

void meta_requires_parse(const char *txt, unsigned *feats, char *unknown, size_t cap)
{
    if (feats)
        *feats = 0;
    if (unknown && cap)
        unknown[0] = '\0';
    size_t un = 0;
    for (const char *l = txt; *l; l = *line_end(l) ? line_end(l) + 1 : line_end(l)) {
        if (strncmp(l, "requires=", 9) != 0)
            continue;
        const char *e = line_end(l), *w = l + 9;
        while (w < e) {
            const char *c = memchr(w, ',', (size_t)(e - w));
            const char *we = c ? c : e;
            size_t wl = (size_t)(we - w);
            unsigned bit = wl == 4 && strncmp(w, "feed", 4) == 0      ? META_REQ_FEED
                           : wl == 7 && strncmp(w, "cluster", 7) == 0 ? META_REQ_CLUSTER
                           : wl == 7 && strncmp(w, "replica", 7) == 0 ? META_REQ_REPLICA
                           : wl == 4 && strncmp(w, "tier", 4) == 0    ? META_REQ_TIER
                           : wl == 2 && strncmp(w, "ec", 2) == 0           ? META_REQ_EC
                           : wl == 5 && strncmp(w, "lossy", 5) == 0        ? META_REQ_LOSSY
                           : wl == 11 && strncmp(w, "lossyfilter", 11) == 0 ? META_REQ_LOSSYFILTER
                           : wl == 7 && strncmp(w, "feedlog", 7) == 0       ? META_REQ_FEEDLOG
                           : wl == 6 && strncmp(w, "nfs-ha", 6) == 0        ? META_REQ_NFSHA
                                                                            : 0;
            if (bit) {
                if (feats)
                    *feats |= bit;
            } else if (wl && unknown && cap && un + wl + 2 < cap) {
                if (un)
                    unknown[un++] = ',';
                memcpy(unknown + un, w, wl);
                un += wl;
                unknown[un] = '\0';
            }
            w = we + (c ? 1 : 0);
        }
    }
}

static const struct { unsigned bit; const char *w; } meta_req_words[] = {
    {META_REQ_FEED, "feed"},   {META_REQ_CLUSTER, "cluster"}, {META_REQ_REPLICA, "replica"},
    {META_REQ_TIER, "tier"},   {META_REQ_EC, "ec"},           {META_REQ_LOSSY, "lossy"},
    {META_REQ_LOSSYFILTER, "lossyfilter"}, {META_REQ_FEEDLOG, "feedlog"}, {META_REQ_NFSHA, "nfs-ha"}};

size_t meta_requires_write(unsigned feats, const char *unknown, char *out, size_t cap)
{
    if (!out || cap == 0)
        return 0;
    bool has_unk = unknown && unknown[0];
    if (!feats && !has_unk) {
        out[0] = '\0';
        return 0;
    }
    int r = snprintf(out, cap, "requires=%s", has_unk ? unknown : "");
    if (r < 0 || (size_t)r >= cap)
        return 0;
    size_t n = (size_t)r;
    bool first = !has_unk;
    for (size_t i = 0; i < sizeof meta_req_words / sizeof meta_req_words[0]; i++) {
        if (feats & meta_req_words[i].bit) {
            r = snprintf(out + n, cap - n, "%s%s", first ? "" : ",", meta_req_words[i].w);
            if (r < 0 || (size_t)r >= cap - n)
                return 0;
            n += (size_t)r;
            first = false;
        }
    }
    if (n + 2 > cap)
        return 0;
    out[n++] = '\n';
    out[n] = '\0';
    return n;
}

/* META with the words `add` set and `del` cleared (META_REQ_*), every other word kept (the unknown ones first, as
 * written), and the line `extra` (with its newline; NULL: none) appended when META has no line with its key (the text
 * up to its '='). tmp, fsync, rename, then the directory fsync. Nothing is written when nothing would change. */
static int meta_edit(const feed_dir *d, const uint8_t *txt, size_t len, unsigned add, unsigned del, const char *extra)
{
    unsigned feats;
    char unknown[96];
    meta_requires_parse((const char *)txt, &feats, unknown, sizeof unknown);
    unsigned want = (feats | add) & ~del;
    size_t klen = extra ? (size_t)(strchr(extra, '=') - extra) + 1 : 0;
    bool has_extra = !extra;
    for (const char *l = (const char *)txt; *l && !has_extra; l = *line_end(l) ? line_end(l) + 1 : line_end(l))
        has_extra = strncmp(l, extra, klen) == 0;
    if (want == feats && has_extra)
        return 0;
    char *out = malloc(len + 160 + sizeof unknown + (extra ? strlen(extra) : 0));
    if (!out)
        return TSDB_ERR_NOMEM;
    size_t n = 0;
    for (const char *l = (const char *)txt; *l;) {
        const char *e = line_end(l);
        size_t ll = (size_t)(e - l) + (*e ? 1 : 0);
        if (strncmp(l, "requires=", 9) != 0) {
            memcpy(out + n, l, ll);
            n += ll;
            if (!*e)
                out[n++] = '\n';
        }
        l += ll;
    }
    if (!has_extra)
        n += (size_t)sprintf(out + n, "%s", extra);
    n += meta_requires_write(want, unknown, out + n, 160 + sizeof unknown);
    char tmp[128];
    meta_tmp_make(tmp, sizeof tmp);
    int rc = put_file(d, tmp, "META", out, n);
    free(out);
    return rc ? rc : dsync(d);
}

/* META with the feed's words `add` set and `del` cleared. */
static int meta_word(const feed_dir *d, unsigned add, unsigned del)
{
    if (d->db)
        pthread_mutex_lock(&d->db->meta_lock);
    uint8_t *txt;
    size_t len;
    int rc = read_whole(d->dirfd, "META", &txt, &len);
    if (rc) {
        if (d->db)
            pthread_mutex_unlock(&d->db->meta_lock);
        return rc;
    }
    unsigned feats;
    meta_requires_parse((const char *)txt, &feats, NULL, 0);
    if (feats & (META_REQ_CLUSTER | META_REQ_REPLICA)) {
        /* a replica cannot keep a feed (design-cluster.md §5.3): its log is the leader's */
        fprintf(stderr, "tsdb: the directory is a cluster volume's (META requires=cluster): no change feed there\n");
        free(txt);
        if (d->db)
            pthread_mutex_unlock(&d->db->meta_lock);
        return TSDB_ERR_INVALID;
    }
    rc = meta_edit(d, txt, len, add, del, NULL);
    free(txt);
    if (d->db)
        pthread_mutex_unlock(&d->db->meta_lock);
    return rc;
}

#define FEED_WORDS (META_REQ_FEED | META_REQ_FEEDLOG)
int feed_dir_logword(const feed_dir *d) { return meta_word(d, FEED_WORDS, 0); }
int feed_dir_drop_logword(const feed_dir *d) { return meta_word(d, 0, META_REQ_FEEDLOG); }

int meta_require(int dirfd, bool sync, unsigned add)
{
    feed_dir d = {.dirfd = dirfd, .db = NULL, .sync = sync};
    uint8_t *txt;
    size_t len;
    int rc = read_whole(dirfd, "META", &txt, &len);
    if (rc)
        return rc;
    rc = meta_edit(&d, txt, len, add, 0, NULL);
    free(txt);
    return rc;
}

int meta_require_eng(eng *db, unsigned add)
{
    feed_dir d = {.dirfd = db->dirfd, .db = db, .sync = db->opt.fsync};
    pthread_mutex_lock(&db->meta_lock);
    int rc = eng_check(db);
    if (rc == 0) {
        uint8_t *txt;
        size_t len;
        rc = read_whole(db->dirfd, "META", &txt, &len);
        if (rc == 0) {
            rc = meta_edit(&d, txt, len, add, 0, NULL);
            free(txt);
        }
    }
    pthread_mutex_unlock(&db->meta_lock);
    return rc;
}

int meta_tier_require(int dirfd, bool sync, const char *vuuid_line)
{
    feed_dir d = {.dirfd = dirfd, .db = NULL, .sync = sync}; /* sync: opt.fsync, as the feed's open */
    uint8_t *txt;
    size_t len;
    int rc = read_whole(dirfd, "META", &txt, &len);
    if (rc)
        return rc;
    rc = meta_edit(&d, txt, len, META_REQ_TIER, 0, vuuid_line);
    free(txt);
    return rc;
}

/* ---------------------------------------------------------- directory scan */

/* Removes the files of the feed that a state needs gone: fwal_ segments, the links of direct commits, FEEDSLOTS and its
 * tmp, FEED's tmp, and with all, FEED. *removed: something was unlinked. */
static int scrub(const feed_dir *d, bool all, bool *removed)
{
    DIR *dir = dir_open_own(d->dirfd);
    if (!dir)
        return TSDB_ERR_IO;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(dir)); errno = 0) {
        const char *nm = e->d_name;
        bool kill = fwal_file_name(nm) || feed_link_file(nm, NULL, NULL) || strcmp(nm, FEEDSLOTS_FILE) == 0 ||
                    strcmp(nm, FEEDSLOTS_FILE ".tmp") == 0 || strcmp(nm, FEEDPOS_FILE) == 0 ||
                    strcmp(nm, FEED_FILE ".tmp") == 0 || (all && strcmp(nm, FEED_FILE) == 0);
        if (!kill)
            continue;
        if (unlinkat(d->dirfd, nm, 0) != 0 && errno != ENOENT) {
            fprintf(stderr, "tsdb: removing %s failed: %s\n", nm, strerror(errno));
            rc = TSDB_ERR_IO;
            break;
        }
        *removed = true;
    }
    if (rc == 0 && errno != 0)
        rc = TSDB_ERR_IO; /* a read error is not the end of the directory */
    closedir(dir);
    return rc;
}

int feed_dir_state(int dirfd, feed_state *s)
{
    memset(s, 0, sizeof *s);
    uint8_t *txt;
    size_t len;
    int rc = read_whole(dirfd, "META", &txt, &len);
    if (rc == 0) {
        unsigned feats;
        meta_requires_parse((const char *)txt, &feats, NULL, 0);
        s->word = feats & META_REQ_FEED;
        s->logword = feats & META_REQ_FEEDLOG;
        free(txt);
    } else if (rc != TSDB_ERR_NOTFOUND) {
        return rc;
    }
    s->feed = faccessat(dirfd, FEED_FILE, F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    s->feedslots = faccessat(dirfd, FEEDSLOTS_FILE, F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    DIR *dir = dir_open_own(dirfd);
    if (!dir)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(dir)); errno = 0) {
        if (fwal_file_name(e->d_name))
            s->any_fwal = true;
        else if (feed_link_file(e->d_name, NULL, NULL))
            s->junk = true; /* looked at only where the feed is off */
        else if (strcmp(e->d_name, FEEDSLOTS_FILE ".tmp") == 0 || strcmp(e->d_name, FEED_FILE ".tmp") == 0 ||
                 strcmp(e->d_name, FEEDPOS_FILE) == 0)
            s->junk = true;
    }
    rc = errno ? TSDB_ERR_IO : 0;
    closedir(dir);
    return rc;
}

int feed_scan_retained(int dirfd, uint64_t *segments, uint64_t *bytes)
{
    *segments = *bytes = 0;
    DIR *dir = dir_open_own(dirfd);
    if (!dir)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(dir)); errno = 0) {
        struct stat st;
        if (fwal_file_name(e->d_name) && fstatat(dirfd, e->d_name, &st, 0) == 0) {
            (*segments)++;
            *bytes += (uint64_t)st.st_size;
        }
    }
    int rc = errno ? TSDB_ERR_IO : 0;
    closedir(dir);
    return rc;
}

/* --------------------------------------------------------- enable, disable */

int feed_dir_enable(const feed_dir *d, const feed_cfg *cfg, uint64_t floor_event)
{
    feed_cfg have;
    feed_state st;
    int rc = feed_dir_state(d->dirfd, &st);
    if (rc)
        return rc;
    /* already on and whole: nothing to do (an add that retries, a repeated enable) */
    if (st.word && st.feed && feed_cfg_read(d->dirfd, &have) == 0 && fslots_intact(d->dirfd))
        return 0;
    /* leftovers of an interrupted disable (the CLI works on a closed directory: no open finished it) would join the
     * new feed's history across a gap: removed, durably, before anything is made */
    bool removed = false;
    if ((rc = scrub(d, true, &removed)) != 0)
        return rc;
    if (removed && (rc = dsync(d)) != 0)
        return rc;
    if ((rc = meta_word(d, FEED_WORDS, 0)) != 0) /* the word first: FEED implies it */
        return rc;
    struct stat sb;
    uint64_t ret_size = fstatat(d->dirfd, "RETENTION", &sb, 0) == 0 ? (uint64_t)sb.st_size : 0;
    if ((rc = fslots_make(d, floor_event, ret_size)) != 0 || (rc = dsync(d)) != 0)
        return rc;
    if ((rc = feed_cfg_write(d, cfg)) != 0) /* FEED last: it is "on" */
        return rc;
    return dsync(d);
}

int feed_dir_enable_cluster(const feed_dir *d, const feed_cfg *cfg, uint64_t floor_event)
{
    feed_cfg have;
    feed_state st;
    int rc = feed_dir_state(d->dirfd, &st);
    if (rc)
        return rc;
    if (st.word && st.logword && st.feed && feed_cfg_read(d->dirfd, &have) == 0 && fslots_intact(d->dirfd))
        return 0;
    if ((rc = meta_require(d->dirfd, d->sync, FEED_WORDS)) != 0)
        return rc;
    struct stat sb;
    uint64_t ret_size = fstatat(d->dirfd, "RETENTION", &sb, 0) == 0 ? (uint64_t)sb.st_size : 0;
    if ((rc = fslots_make(d, floor_event, ret_size)) != 0 || (rc = dsync(d)) != 0)
        return rc;
    if ((rc = feed_cfg_write(d, cfg)) != 0)
        return rc;
    return dsync(d);
}

int feed_dir_disable(const feed_dir *d)
{
    /* FEED first, and its removal durable before anything else goes: a crash otherwise leaves FEED with a gap in the
     * fwal_ files, or FEED without FEEDSLOTS */
    int rc = 0;
    bool removed = false;
    if (unlinkat(d->dirfd, FEED_FILE, 0) != 0 && errno != ENOENT)
        return TSDB_ERR_IO;
    if (unlinkat(d->dirfd, FEED_FILE ".tmp", 0) != 0 && errno != ENOENT)
        return TSDB_ERR_IO;
    if ((rc = dsync(d)) != 0)
        return rc;
    if ((rc = scrub(d, false, &removed)) != 0 || (rc = dsync(d)) != 0)
        return rc;
    return meta_word(d, 0, FEED_WORDS);
}

int feed_dir_new_id(const feed_dir *d, feed_cfg *cfg)
{
    feed_cfg fresh;
    feed_cfg_defaults(&fresh, NULL);
    cfg->feed_id = fresh.feed_id;
    cfg->created_ms = fresh.created_ms;
    int rc = feed_cfg_write(d, cfg);
    return rc ? rc : dsync(d);
}
