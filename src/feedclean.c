/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The cleaner: removes retained WAL segments (fwal_<seq>.log) that the feed no longer owes anyone.
 * docs/design-cdc.md 2.6 (F1 builds it without slots).
 *
 * One thread per engine (the design says per handle; a handle's volumes are few and operator-added, and what the
 * design asks for is only that it is not a merge thread), woken by every flush and once a second. It does its
 * I/O with no engine lock held and never takes flush_lock; feed_lock guards only the index and the floor.
 *
 * What goes, oldest first, never the newest segment:
 *   - a segment entirely at or below the floor (left by a crash after the floor was made durable but before the
 *     unlinks, or renamed after a live enable: it lies before the feed's history), whatever its age or size;
 *   - one whose last record's commit_ms is older than retention_s;
 *   - the oldest while the retained segments, and the parts that only the feed's links still hold (feedlog.c), together
 *     exceed max_bytes;
 *   - under the free-space rule (the volume's file system below min_free_pct free) the oldest, ignoring age and size,
 *     until the space is back.
 * The floor is the last number of the last record of the newest segment removed in a pass (and the low 32 bits of that
 * record's hash): it is made durable in FEEDSLOTS (scratch half, fdatasync, then the anchor) BEFORE any unlink, so a
 * consumer that resumes below it is told it fell behind and never reads a gap. A failed FEEDSLOTS write is fail-stop
 * (fslots_set_floor); a failed unlink is logged and retried (the floor already excludes the segment), and the
 * directory fsync after the unlinks is eng_sync_dir's, after feed_lock is released.
 *
 * The links that a segment's COMMIT markers name go after the floor and before the segment, with a directory fsync
 * between the two: a crash there leaves the segment, below the floor, and the next pass goes through its markers again. The other way round it would leave
 * links that nothing names.
 *
 * A volume written with large inserts and deletes alone has only their markers in the log, which no flush ever seals: the
 * flusher does it once a minute (wal_seal_markers), and at once when a pass finds the bound exceeded or the space
 * short (feed_seal_want), or the parts those markers' links hold would outlive every rule above.
 *
 * A segment's last record is read lazily and once: header to header with pread (32 bytes each), then the last record
 * whole and checked. Segments the flush renamed carry it already (feed_index_add with info).
 */
#include "internal.h"
#include "feedslot.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#define CLEAN_BATCH 16 /* segments per floor write under the free-space rule */

static int (*free_hook)(void *, const char *, uint32_t *);
static void *free_hook_ctx;
static void (*unlink_hook)(void); /* tests: runs right after the cleaner's first unlink of a pass (it may _exit) */
int feed_test_cleaner_fail;       /* tests: the next this-many cleaner starts fail (EMFILE in the field) */
int64_t feed_link_scan_ms = 60000; /* link_bytes looks again at least this often; tests set it before an open */
uint64_t feed_test_fills;         /* tests: how many segment files seg_fill has walked */

void feed_test_unlink_hook(void (*fn)(void)) { unlink_hook = fn; }

void feed_test_free_hook(int (*fn)(void *ctx, const char *dir, uint32_t *pct), void *ctx)
{
    free_hook_ctx = ctx;
    free_hook = fn;
}

/* ------------------------------------------------------------------ index */

static size_t index_find_locked(const eng *db, uint64_t seq, bool *found)
{
    size_t lo = 0, hi = db->nfidx;
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (db->fidx[mid].seq < seq)
            lo = mid + 1;
        else
            hi = mid;
    }
    *found = lo < db->nfidx && db->fidx[lo].seq == seq;
    return lo;
}

void feed_index_add(eng *db, uint64_t seq, uint64_t size, const fseg *info)
{
    pthread_mutex_lock(&db->feed_lock);
    bool found;
    size_t at = index_find_locked(db, seq, &found);
    if (!found) {
        if (db->nfidx == db->capfidx) {
            size_t cap = db->capfidx ? db->capfidx * 2 : 32;
            fseg *n = realloc(db->fidx, cap * sizeof *n);
            if (!n) { /* the next scan of the directory finds it */
                pthread_mutex_unlock(&db->feed_lock);
                return;
            }
            db->fidx = n;
            db->capfidx = cap;
        }
        memmove(db->fidx + at + 1, db->fidx + at, (db->nfidx - at) * sizeof *db->fidx);
        db->nfidx++;
        memset(&db->fidx[at], 0, sizeof db->fidx[at]);
        db->fidx[at].seq = seq;
        db->fidx[at].size = size;
    }
    if (info && info->known) {
        db->fidx[at] = *info;
        db->fidx[at].seq = seq;
    }
    pthread_mutex_unlock(&db->feed_lock);
}

/* Stores what a pass learned about a segment (size, and with `known` its first/last/hash), so that the next pass does
 * not read the file again: the oldest kept segment is looked at by every pass for as long as it is the oldest. */
static void index_update(eng *db, const fseg *s)
{
    pthread_mutex_lock(&db->feed_lock);
    bool found;
    size_t at = index_find_locked(db, s->seq, &found);
    if (found)
        db->fidx[at] = *s;
    pthread_mutex_unlock(&db->feed_lock);
}

void feed_index_free(eng *db)
{
    pthread_mutex_lock(&db->feed_lock);
    free(db->fidx);
    db->fidx = NULL;
    db->nfidx = db->capfidx = 0;
    pthread_mutex_unlock(&db->feed_lock);
}

/* Every fwal_ file of the directory into the index (the cleaner's start: the segments found at open). */
static int index_scan(eng *db)
{
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t seq;
        struct stat st;
        if (fwal_file_name(e->d_name) && sscanf(e->d_name, "fwal_%" SCNx64 ".log", &seq) == 1 &&
            fstatat(db->dirfd, e->d_name, &st, 0) == 0)
            feed_index_add(db, seq, (uint64_t)st.st_size, NULL);
    }
    int rc = errno ? TSDB_ERR_IO : 0;
    closedir(d);
    return rc;
}

/* --------------------------------------------------------- reading a segment */

/* Fills first, last, last_ms, last_hash and size of the segment. 0, or an error (logged): a damaged retained segment
 * is the feed's problem, never skipped; the cleaner then stops its pass. */
static int seg_fill(eng *db, fseg *s)
{
    char name[64];
    fwal_name(name, sizeof name, s->seq);
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    off_t size = lseek(fd, 0, SEEK_END);
    if (size < 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    __atomic_fetch_add(&feed_test_fills, 1, __ATOMIC_RELAXED);
    uint8_t h[WAL_HDR];
    uint64_t off = 0, last_off = 0;
    bool any = false;
    int rc = 0;
    uint64_t first = 0;
    while ((uint64_t)size - off >= WAL_HDR) {
        ssize_t r = pread(fd, h, sizeof h, (off_t)off);
        if (r != (ssize_t)sizeof h) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint32_t w = load32(h), kind = w >> 28, n = w & 0x0fffffffu;
        size_t body = kind == WAL_KIND_ROWS ? (size_t)n * WAL_ROW
                                            : (kind == WAL_KIND_MARKER || kind == WAL_KIND_COL) ? n : (size_t)-1;
        if (body == (size_t)-1 || (uint64_t)size - off < WAL_HDR + body)
            break; /* not a record: the end of the valid ones */
        if (!any)
            memcpy(&first, h + 16, 8);
        any = true;
        last_off = off;
        off += WAL_HDR + body;
    }
    uint8_t *rec = NULL;
    if (rc == 0 && any) {
        size_t len = (size_t)(off - last_off);
        rec = malloc(len);
        if (!rec)
            rc = TSDB_ERR_NOMEM;
        else if (pread(fd, rec, len, (off_t)last_off) != (ssize_t)len)
            rc = TSDB_ERR_IO;
        wal_rec wr;
        if (rc == 0 && wal_record(rec, len, s->seq, last_off, &wr) != len) {
            fprintf(stderr, "tsdb: %s: the last record of %s is damaged: it stays, and the cleaner waits (the feed "
                            "ends its stream with an error there)\n", db->dir, name);
            rc = TSDB_ERR_CORRUPT;
        }
        if (rc == 0) {
            s->first = first;
            s->last = wr.fno + wr.span - 1;
            s->last_ms = wr.commit_ms;
            memcpy(&s->last_hash, rec + 8, 8);
        }
    }
    free(rec);
    close(fd);
    /* An empty one (a release before 0.14 renamed a segment that nothing was written to) holds no event: last = 0 lies
     * at or below every floor, and it goes. */
    if (rc == 0 && !any && size > 0) {
        fprintf(stderr, "tsdb: %s: %s holds no record: it stays\n", db->dir, name);
        rc = TSDB_ERR_CORRUPT;
    }
    if (rc == 0) {
        s->size = (uint64_t)size;
        s->known = true;
    }
    return rc;
}

/* seg_fill once, kept in the index. One that is gone (removed by hand) is like an empty one: no last record, no bytes,
 * and the pass forgets it. */
static int seg_know(eng *db, fseg *s)
{
    if (s->known)
        return 0;
    int rc = seg_fill(db, s);
    if (rc == TSDB_ERR_NOTFOUND) {
        *s = (fseg){.seq = s->seq, .known = true};
        rc = 0;
    }
    if (rc == 0)
        index_update(db, s);
    return rc;
}

#define WALK_BUF ((size_t)1 << 18)

/* feed_marker_links over every marker of a retained segment. *bytes: their sum. A segment that cannot be read whole is
 * an error: its links would stay for good. */
static int seg_links(eng *db, uint64_t seq, bool unlink, uint64_t *bytes)
{
    char name[64];
    *bytes = 0;
    fwal_name(name, sizeof name, seq);
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    if (st.st_size < 0) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t fsz = (uint64_t)st.st_size;
    size_t cap = WALK_BUF, have = 0;
    uint8_t *buf = malloc(cap);
    uint64_t off = 0; /* of buf[0] in the file */
    int rc = buf ? 0 : TSDB_ERR_NOMEM;
    for (bool eof = false; rc == 0 && !eof;) {
        ssize_t r = pread(fd, buf + have, cap - have, (off_t)(off + have));
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        eof = r == 0;
        have += (size_t)r;
        size_t pos = 0;
        while (have - pos >= WAL_HDR) {
            uint32_t w = load32(buf + pos), kind = w >> 28, n = w & 0x0fffffffu;
            size_t len = WAL_HDR + (kind == WAL_KIND_ROWS ? (size_t)n * WAL_ROW : n);
            if ((kind != WAL_KIND_ROWS && kind != WAL_KIND_MARKER && kind != WAL_KIND_COL) || n == 0 ||
                !wal_head_valid(buf + pos, seq, off + pos) || off + pos > fsz || len > fsz - (off + pos)) {
                rc = TSDB_ERR_CORRUPT; /* its length is unknown or past EOF: what follows it cannot be trusted */
                break;
            }
            if (kind != WAL_KIND_MARKER && len > have - pos) { /* rows: skipped without being read */
                off += pos + len;
                pos = have = 0;
                break;
            }
            if (len > have - pos) {
                if (len > cap) {
                    uint8_t *b = realloc(buf, len);
                    if (!b) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    buf = b;
                    cap = len;
                }
                break;
            }
            wal_rec wr;
            if (kind == WAL_KIND_MARKER) {
                if (wal_record(buf + pos, len, seq, off + pos, &wr) != len) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                *bytes += feed_marker_links(db, wr.fno, wr.payload, wr.n, unlink);
            }
            pos += len;
        }
        memmove(buf, buf + pos, have - pos);
        off += pos;
        have -= pos;
    }
    if (rc == 0 && (have || off != fsz)) /* a sealed segment ends with its last record */
        rc = TSDB_ERR_CORRUPT;
    if (rc)
        fprintf(stderr, "tsdb: %s: reading the markers of %s: %s: it stays\n", db->dir, name, tsdb_strerror(rc));
    free(buf);
    close(fd);
    return rc;
}

/* The bytes of parts that only links of the feed hold, and whether there are links at all: one look at the directory,
 * again when a segment came or links went, else once a minute (a merge turns a listed part into one that only its link holds). */
static uint64_t link_bytes(eng *db, uint64_t newest)
{
    int64_t now = eng_mono_ms();
    if (db->feed_scan_ms && db->feed_scan_newest == newest && now - db->feed_scan_ms < feed_link_scan_ms)
        return db->feed_link_bytes;
    uint64_t bytes = 0;
    bool any = false;
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return db->feed_link_bytes;
    for (struct dirent *e; (e = readdir(d));) {
        struct stat st;
        bool is_link = feed_link_file(e->d_name, NULL, NULL);
        if (!is_link && db->replica_req) {
            uint64_t kf = 0, kk = 0;
            int consumed = 0;
            is_link = sscanf(e->d_name, "keep_%" SCNx64 "_%" SCNx64 ".part%n", &kf, &kk, &consumed) == 2 &&
                      !e->d_name[consumed];
        }
        if (!is_link)
            continue;
        any = true;
        if (fstatat(db->dirfd, e->d_name, &st, 0) == 0 && st.st_nlink == 1)
            bytes += (uint64_t)st.st_size;
    }
    closedir(d);
    db->feed_link_any = any;
    db->feed_scan_ms = now;
    db->feed_scan_newest = newest;
    pthread_mutex_lock(&db->feed_lock); /* tsdb_feed_info_get reads it */
    db->feed_link_bytes = bytes;
    pthread_mutex_unlock(&db->feed_lock);
    return bytes;
}

/* ------------------------------------------------------------------ passes */

static uint32_t free_pct(eng *db)
{
    uint32_t pct = 100;
    if (free_hook) {
        if (free_hook(free_hook_ctx, db->dir, &pct) == 0)
            return pct;
    }
    struct statvfs sv;
    if (fstatvfs(db->dirfd, &sv) == 0 && sv.f_blocks)
        pct = (uint32_t)((uint64_t)sv.f_bavail * 100 / sv.f_blocks);
    return pct;
}

/* Asks the flusher to seal a segment that holds markers alone (wal_seal_markers). No lock held. */
static void seal_ask(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    atomic_store(&db->feed_seal_want, true);
    pthread_cond_signal(&db->flush_cv);
    pthread_mutex_unlock(&db->buf_lock);
}

/* One pass. Returns 0, or an error that ends the thread (the engine failed). */
static int clean_pass(eng *db)
{
    int rc = eng_check(db);
    if (rc)
        return rc;
    pthread_mutex_lock(&db->feed_lock);
    feed_cfg cfg = db->feed;
    uint64_t floor = db->feed_floor_event;
    size_t n = db->nfidx;
    fseg *snap = n ? malloc(n * sizeof *snap) : NULL;
    if (n && !snap) {
        pthread_mutex_unlock(&db->feed_lock);
        return 0;
    }
    if (n)
        memcpy(snap, db->fidx, n * sizeof *snap);
    pthread_mutex_unlock(&db->feed_lock);
    uint64_t total = 0;
    for (size_t i = 0; i < n; i++)
        total += snap[i].size;
    int64_t now = (eng_jr(db) || db->rp) && eng_now_ms(db) > 0 ? eng_now_ms(db) : eng_wall_ms();
    int64_t ret_ms = (int64_t)cfg.retention_s * 1000;
    uint32_t fpct = free_pct(db);
    if (eng_jr(db)) {
        uint32_t isr_fpct = (uint32_t)atomic_load_explicit(&db->feed_isr_free_pct, memory_order_acquire);
        if (isr_fpct < fpct)
            fpct = isr_fpct;
    }
    const bool is_rep = db->rp != NULL;
    const bool repl_emerg = is_rep && fpct < cfg.min_free_pct / 2;
    const uint64_t rp_floor = is_rep ? replica_floor_saved_get(db) : UINT64_MAX;
    bool pressure = fpct < cfg.min_free_pct;
    size_t k = 0; /* segments [0, k) go */
    uint64_t bytes = total, lonely = link_bytes(db, n ? snap[n - 1].seq : 0);
    /* F4: flush due coalesced slot advances, enforce age/bytes/free-space caps, and compute min held fno.
     * H2 (M4): only the leader appends MK_FSLOT_INVALIDATE markers; replicas keep local trim bounded by commit floor. */
    if (!is_rep) {
        if (feedslot_has_active(db)) {
            for (size_t i = 0; i + 1 < n; i++) {
                if (!snap[i].known) {
                    const uint64_t was = snap[i].size;
                    if (seg_know(db, &snap[i]) == 0 && feedlog_test_mutant != FL_MUT_GONE_COUNTED) {
                        total = total - was + snap[i].size;
                        bytes = bytes - was + snap[i].size;
                    }
                }
            }
        }
        feedslot_cleaner_caps(db, snap, n, total, lonely, fpct, cfg.min_free_pct, cfg.retention_s, cfg.max_bytes, now);
    }
    uint64_t hold_fno = repl_emerg ? UINT64_MAX : feedslot_min_hold_fno(db);
    if (!is_rep && (pressure || bytes + lonely > cfg.max_bytes))
        seal_ask(db); /* what the active segment's markers hold can go only once it is sealed and another follows it */
    if (n < 2) { /* never the newest */
        pthread_mutex_lock(&db->feed_lock);
        bool sdirty = feedslot_eng_dirty_locked(db);
        uint32_t fchk = db->feed_floor_check;
        pthread_mutex_unlock(&db->feed_lock);
        if (sdirty)
            rc = fslots_checkpoint(db, floor, fchk, false);
        free(snap);
        return rc;
    }
    bool stop = false;
    for (; k + 1 < n && !stop; k++) {
        fseg *s = &snap[k];
        bool why = false;
        if (is_rep) {
            if (seg_know(db, s) != 0) {
                stop = true;
                break;
            }
            if (s->last > rp_floor)
                break; /* defensive guard: never unlink a segment above the replica's saved commit floor */
        }
        if ((pressure || repl_emerg) && k < CLEAN_BATCH) {
            if (hold_fno != UINT64_MAX && seg_know(db, s) == 0 && s->last >= hold_fno)
                break;
            why = true; /* free space beats age and size (once slots holding segments are invalidated, or replica emergency) */
        } else {
            const uint64_t was = s->size;
            if (seg_know(db, s) != 0) {
                stop = true;
                break;
            }
            if (hold_fno != UINT64_MAX && s->last >= hold_fno)
                break; /* F4: never remove the segment holding a valid slot's durable position, nor any after it */
            if (feedlog_test_mutant != FL_MUT_GONE_COUNTED)
                bytes = bytes - was + s->size; /* one that is gone holds none: the others must not pay for it */
            if (s->last <= floor || s->last_ms < now - ret_ms || bytes + lonely > cfg.max_bytes)
                why = true;
            uint64_t freed;
            if (why && lonely) {
                if (seg_links(db, s->seq, false, &freed) != 0) {
                    stop = true;
                    break;
                }
                lonely -= MIN(freed, lonely);
            }
        }
        if (!why)
            break;
        bytes -= s->size;
    }
    /* the floor needs the last record of the newest segment removed in this pass, not only of the oldest */
    if (k == 0) {
        pthread_mutex_lock(&db->feed_lock);
        bool sdirty = feedslot_eng_dirty_locked(db);
        uint32_t fchk = db->feed_floor_check;
        pthread_mutex_unlock(&db->feed_lock);
        if (sdirty)
            rc = fslots_checkpoint(db, floor, fchk, false);
        free(snap);
        return rc;
    }
    fseg *top = &snap[k - 1];
    for (;; top--) { /* past empty ones: they have no last record */
        if (seg_know(db, top) != 0) {
            free(snap);
            return 0;
        }
        if (top->last || top == snap)
            break;
    }
    /* The floor is durable before any unlink: a consumer below it is told it fell behind, and never resumes across
     * a segment that is gone. (MUT_FEED_LATEFLOOR plants the reverse order: tests/test_feedstore.c.) */
    bool late_floor = eng_test_mutant == MUT_FEED_LATEFLOOR;
    if (!late_floor) {
        rc = fslots_set_floor(db, top->last, (uint32_t)top->last_hash);
        if (rc) {
            free(snap);
            return rc;
        }
    }
    size_t done = 0, gone = 0; /* the first `done` of [0, k) were handled; `gone` of them unlinked here */
    uint64_t gone_bytes = 0;
    const bool seg_first = feedlog_test_mutant == FL_MUT_SEGMENT_FIRST; /* planted: links that nothing names stay */
    if (db->feed_link_any && !seg_first) {
        for (size_t i = 0; i < k; i++) {
            uint64_t freed = 0;
            if (seg_links(db, snap[i].seq, true, &freed) != 0)
                k = i; /* said; the floor excludes it already */
            gone_bytes += freed;
        }
        if (feedlog_test_mutant != FL_MUT_LINKS_CACHED)
            db->feed_scan_ms = 0; /* counted before: the next pass looks again, or it would remove more for bytes that are gone */
        /* before any segment: unsynced unlinks reach the disk in any order */
        if ((rc = eng_sync_dir(db, "fsync of the directory after removing links of the change feed")) != 0) {
            free(snap);
            return rc;
        }
    }
    for (; done < k; done++) {
        char name[64];
        fwal_name(name, sizeof name, snap[done].seq);
        if (unlinkat(db->dirfd, name, 0) != 0 && errno != ENOENT) {
            fprintf(stderr, "tsdb: %s: removing %s failed (%s): retried at the next pass\n", db->dir, name,
                    strerror(errno));
            break; /* the floor already excludes it; later ones wait too, so the set stays contiguous */
        }
        gone++;
        gone_bytes += snap[done].size;
        if (unlink_hook && gone == 1)
            unlink_hook();
    }
    if (late_floor && (rc = fslots_set_floor(db, top->last, (uint32_t)top->last_hash)) != 0) {
        free(snap);
        return rc;
    }
    /* forget what is gone, then make the unlinks durable with no feed_lock held */
    pthread_mutex_lock(&db->feed_lock);
    for (size_t i = 0; i < done; i++) {
        bool found;
        size_t at = index_find_locked(db, snap[i].seq, &found);
        if (found) {
            memmove(db->fidx + at, db->fidx + at + 1, (db->nfidx - at - 1) * sizeof *db->fidx);
            db->nfidx--;
        }
    }
    db->feed_removed_segs += gone;
    db->feed_removed_bytes += gone_bytes;
    pthread_mutex_unlock(&db->feed_lock);
    free(snap);
    if (gone)
        rc = eng_sync_dir(db, "fsync of the directory after removing retained WAL segments");
    return rc;
}

static void *cleaner_main(void *arg)
{
    eng *db = arg;
    tsdb_thread_name("tsdb-feedgc");
    int64_t next_clean = eng_mono_ms();
    pthread_mutex_lock(&db->feed_lock);
    while (!db->cleaner_stop) {
        bool do_clean = db->cleaner_wake || eng_mono_ms() >= next_clean;
        db->cleaner_wake = false;
        pthread_mutex_unlock(&db->feed_lock);
        (void)feed_pos_flush_due(db);
        int rc = 0;
        if (do_clean) {
            rc = clean_pass(db);
            next_clean = eng_mono_ms() + 1000;
        }
        pthread_mutex_lock(&db->feed_lock);
        if (rc != 0 && eng_check(db) != 0)
            break; /* a failed engine removes nothing more */
        if (db->cleaner_stop)
            break;
        int64_t now = eng_mono_ms();
        int clean_wait = now >= next_clean ? 1 : (int)(next_clean - now);
        if (db->cleaner_wake)
            clean_wait = 0;
        /* Re-check fpos_dirty under feed_lock so a note arriving during clean_pass is never delayed up to 1 s. */
        int fpos_wait = feed_pos_wait_ms_locked(db);
        int wait_ms = (fpos_wait >= 0 && fpos_wait < clean_wait) ? fpos_wait : clean_wait;
        if (wait_ms > 0)
            tsdb_cond_timedwait_ms(&db->feed_cv, &db->feed_lock, wait_ms);
    }
    pthread_mutex_unlock(&db->feed_lock);
    return NULL;
}

int feed_cleaner_start(eng *db)
{
    if (db->has_cleaner || db->opt.read_only)
        return 0;
    int rc = feed_test_cleaner_fail > 0 ? (feed_test_cleaner_fail--, TSDB_ERR_IO) : index_scan(db);
    if (rc) {
        feed_index_free(db); /* a partial scan */
        return rc;
    }
    db->cleaner_stop = false;
    if (tsdb_thread_create(&db->cleaner, cleaner_main, db) != 0)
        return TSDB_ERR_NOMEM;
    db->has_cleaner = true;
    return 0;
}

void feed_cleaner_stop(eng *db)
{
    if (!db->has_cleaner)
        return;
    pthread_mutex_lock(&db->feed_lock);
    db->cleaner_stop = true;
    pthread_cond_broadcast(&db->feed_cv);
    pthread_mutex_unlock(&db->feed_lock);
    pthread_join(db->cleaner, NULL);
    db->has_cleaner = false;
    db->cleaner_stop = false;
}

void feed_cleaner_wake(eng *db)
{
    if (!db->has_cleaner)
        return;
    pthread_mutex_lock(&db->feed_lock);
    db->cleaner_wake = true;
    pthread_cond_broadcast(&db->feed_cv);
    pthread_mutex_unlock(&db->feed_lock);
}
