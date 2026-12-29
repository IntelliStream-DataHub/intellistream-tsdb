/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Partition classes: a partition length per series, from its rate.
 *
 * A part holds one partition, and every series pays per partition at least one granule (a 160-byte index entry
 * and two framed blocks); a series that writes 1440 rows a day pays that for 1440 rows, in blocks that compress
 * worse than 8192-row ones. So each series has a class c, and its rows go to partitions of L[c] = partition_ms x
 * {1, 7, 28, 364} (a day, a week, four weeks, 52 weeks by default), chosen so that a partition holds at least
 * eight granules of it. A class-c partition holds only series of class c: fast series keep exactly their day
 * partitions, and a slow series gets long blocks and few granules wherever it lives.
 *
 * Keys. A partition's key is one int64, 4 x (its first base partition) + c, so keys of all classes sort by time
 * and every rule keyed by partition compares keys for equality as before (merges, tombstones, WAL replay by
 * wal_seq, retention). With partition_classes = 0 the multiplier is 1 and every key is a base partition number.
 *
 * Choice. A fresh series (created since the open, in no flush or large insert yet) whose first flush or large
 * insert brings at least 64 rows gets its class from their rate, from the beginning of time: a backfill or an
 * import lands in its final partitions at once. Otherwise a series starts in class 0, and the idle merge of a
 * partition (one part left) measures each series in it; one whose rate lies outside its class's band widened
 * 2x either way (no flapping around a threshold) moves. A series of a long class that gets much faster is caught
 * at the next flush. A class is never longer than an eighth of the series' retention.
 *
 * Moves never rewrite rows: a switch (series, T, class) applies to timestamps >= T, T being the next base
 * partition boundary after the newest row the series has anywhere (parts, memtables, and flushed WAL segments
 * that may still be replayed). So WAL replay maps every row to the partition its flush used (a deleted row merged
 * away cannot come back in another partition), and rows of the series do not straddle T. A T more than a year
 * ahead of now (a wrong timestamp far in the future) is not written: the series keeps its class until that row is
 * gone, rather than for good.
 *
 * One (series, time) never has rows in two partitions. That is not just tidiness: queries rank a part's rows by
 * its max_block, which orders rows correctly only between parts whose block ranges do not interleave, and merges
 * keep that within a partition only. A merge in one partition can span a block of another (a tombstone, say), so
 * the older of two copies of a row in two partitions could outrank the newer one. So every placement (a large
 * insert, a replace, a flush) reads ONE frozen history: it holds cls_rw for reading from its first class lookup
 * until its parts are listed, and a switch takes cls_rw for writing. A switch thus sees every placed row in a
 * listed part or a memtable when it computes T, and no placement sees two histories (rereading the live one while
 * grouping rows once wrote a part whose series run went back in time). Switches are rare (a flush's guard, an idle
 * merge), placements never wait for a flush or a merge while they hold it, and the read lock costs nothing
 * measurable beside writing a part. A switch holds flush_lock, so it waits only CLS_SWITCH_WAIT_MS for the
 * placements in flight (a large insert can take seconds) and is asked again later rather than stall the flushes. As backstops, the part writer refuses rows out of (series, ts) order, and the
 * open checks that every part's rows lie where the history puts them (cls_check_parts).
 *
 * CLASSES is append-only like RETENTION: 24-byte records [u32 check][u32 series][i64 from][u32 class][u32 0];
 * a series' records come in increasing `from` (an equal one replaces the last). A record is written and synced
 * (and the directory when the file is new) before any part or flush relies on it, under class_lock; a failed
 * write or sync fails the engine (eng_fail), as the WAL's rows map through it. A torn tail is cut; a bad record
 * before a valid one fails the open (TSDB_ERR_CORRUPT).
 *
 * In memory: one byte per series in a lock-free, grow-only table (the class at its newest switch, whether it
 * has a history, whether it was decided); the few series with a switch after the beginning of time keep their
 * history in a hash map under cls_mu. A batch whose series all have one class and no history (series_check
 * sees it) is partitioned like before, with that class's length.
 */
#include "internal.h"
#include "shlock.h"
#include "ondisk.h"
#include "ecpart.h"
#include "fpmode.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CLS_FILE "CLASSES"
#define CLS_REC 24
#define CLS_MIN_ROWS 64 /* rows a rate is measured from */

static const int64_t cls_mult[PART_CLASSES] = {1, 7, 28, 364};

void cls_setup(eng *db, int classes)
{
    int64_t pms = db->partition_ms;
    db->cls_on = classes && pms >= PART_CLASSES && pms <= INT64_MAX / (PART_CLASSES * 364);
    db->cls_kmul = db->cls_on ? PART_CLASSES : 1;
    for (int c = 0; c < PART_CLASSES; c++) {
        db->cls_len[c] = db->cls_on ? pms * cls_mult[c] : pms;
        db->cls_km[c] = db->cls_on ? PART_CLASSES * cls_mult[c] : 1;
    }
}

int partition_class(const eng *db, int64_t key)
{
    return (int)(key - floor_div(key, db->cls_kmul) * db->cls_kmul);
}

bool partition_dropping(const eng *db, int64_t key)
{
    int64_t lo, end;
    if (!db->drop_pending)
        return false;
    partition_range(db, key, &lo, &end);
    return end <= db->drop_pending_end;
}

void partition_range(const eng *db, int64_t key, int64_t *lo, int64_t *hi)
{
    int c = partition_class(db, key);
    *lo = sat_mul(floor_div(key, db->cls_kmul), db->partition_ms);
    *hi = sat_add(*lo, db->cls_len[c]);
}

/* ------------------------------------------------------------ in memory */

static cls_hist *hfind(eng *db, uint32_t s)
{
    if (!db->hcap)
        return NULL;
    for (size_t h = (s * 0x9E3779B1u) & (db->hcap - 1);; h = (h + 1) & (db->hcap - 1)) {
        if (!db->hmap[h].used)
            return NULL;
        if (db->hmap[h].series == s)
            return &db->hmap[h];
    }
}

static cls_hist *hget(eng *db, uint32_t s)
{
    cls_hist *e = hfind(db, s);
    if (e)
        return e;
    if ((db->hn + 1) * 2 > db->hcap) {
        size_t cap = db->hcap ? db->hcap * 2 : 64;
        cls_hist *m = calloc(cap, sizeof *m);
        if (!m)
            return NULL;
        for (size_t i = 0; i < db->hcap; i++) {
            if (!db->hmap[i].used)
                continue;
            size_t h = (db->hmap[i].series * 0x9E3779B1u) & (cap - 1);
            while (m[h].used)
                h = (h + 1) & (cap - 1);
            m[h] = db->hmap[i];
        }
        free(db->hmap);
        db->hmap = m;
        db->hcap = cap;
    }
    size_t h = (s * 0x9E3779B1u) & (db->hcap - 1);
    while (db->hmap[h].used)
        h = (h + 1) & (db->hcap - 1);
    db->hmap[h] = (cls_hist){.series = s, .used = true};
    db->hn++;
    return &db->hmap[h];
}

/* Caller holds cls_mu. */
static int set_byte_locked(eng *db, uint32_t s, uint8_t b)
{
    cls_table *t = atomic_load_explicit(&db->cls_tab, memory_order_relaxed);
    if (!t || s >= t->cap) {
        uint64_t cap = t ? t->cap : 1024;
        while (cap <= s)
            cap *= 2;
        cls_table *x = calloc(1, sizeof *x + cap);
        if (!x)
            return TSDB_ERR_NOMEM;
        x->cap = cap;
        x->older = t;
        for (uint64_t i = 0; t && i < t->cap; i++)
            atomic_init(&x->b[i], atomic_load_explicit(&t->b[i], memory_order_relaxed));
        atomic_store_explicit(&db->cls_tab, x, memory_order_release);
        t = x;
    }
    atomic_store_explicit(&t->b[s], b, memory_order_relaxed);
    return 0;
}

/* Applies a switch record in memory. Caller holds cls_mu. */
static int apply_locked(eng *db, uint32_t s, int64_t from, int c)
{
    uint8_t b = cls_byte(db, s);
    if (from == INT64_MIN && !(b & CLS_HIST))
        return set_byte_locked(db, s, (uint8_t)(CLS_DECIDED | c));
    cls_hist *h = hget(db, s);
    if (!h)
        return TSDB_ERR_NOMEM;
    if (h->n == 0 || h->n + 1 >= h->cap) {
        uint32_t cap = h->cap ? h->cap * 2 : 4;
        int64_t *f = realloc(h->from, cap * sizeof *f);
        if (f)
            h->from = f;
        uint8_t *k = f ? realloc(h->cls, cap) : NULL;
        if (!k)
            return TSDB_ERR_NOMEM;
        h->cls = k;
        h->cap = cap;
    }
    if (h->n == 0) { /* what held until now: the class from the beginning of time */
        h->from[0] = INT64_MIN;
        h->cls[0] = b & CLS_MASK;
        h->n = 1;
    }
    if (from < h->from[h->n - 1])
        return TSDB_ERR_CORRUPT;
    if (from == h->from[h->n - 1]) {
        h->cls[h->n - 1] = (uint8_t)c;
    } else {
        h->from[h->n] = from;
        h->cls[h->n] = (uint8_t)c;
        h->n++;
    }
    return set_byte_locked(db, s, (uint8_t)(CLS_DECIDED | (h->n > 1 ? CLS_HIST : 0) | c));
}

int cls_at(eng *db, uint32_t s, int64_t ts, int64_t *lo, int64_t *hi)
{
    uint8_t b = cls_byte(db, s);
    *lo = INT64_MIN;
    *hi = INT64_MAX;
    if (LIKELY(!(b & CLS_HIST)))
        return b & CLS_MASK;
    int c = 0;
    pthread_mutex_lock(&db->cls_mu);
    cls_hist *h = hfind(db, s);
    if (h) {
        uint32_t a = 0, z = h->n; /* a = records with from <= ts */
        while (a < z) {
            uint32_t mid = a + (z - a) / 2;
            if (h->from[mid] <= ts)
                a = mid + 1;
            else
                z = mid;
        }
        if (a > 0) {
            c = h->cls[a - 1];
            *lo = h->from[a - 1];
        }
        if (a < h->n)
            *hi = h->from[a];
    }
    pthread_mutex_unlock(&db->cls_mu);
    return c;
}

int64_t partition_of(eng *db, uint32_t series, int64_t ts)
{
    int64_t lo, hi;
    int c = db->cls_on ? cls_at(db, series, ts, &lo, &hi) : 0;
    return floor_div(ts, db->cls_len[c]) * db->cls_km[c] + c;
}

int cls_uniform(eng *db, const uint32_t *ids, uint32_t cs, size_t n)
{
    if (!db->cls_on)
        return 0;
    uint8_t b0 = cls_byte(db, ids ? (n ? ids[0] : 0) : cs);
    for (size_t i = 1; ids && i < n; i++)
        if (cls_byte(db, ids[i]) != b0)
            return -1;
    return (b0 & (CLS_HIST | CLS_DECIDED)) == CLS_DECIDED ? (int)(b0 & CLS_MASK) : -1;
}

int eng_series_class(eng *db, uint32_t series, int *cls)
{
    if (series >= eng_series_count(db))
        return TSDB_ERR_NOTFOUND;
    *cls = cls_byte(db, series) & CLS_MASK;
    return 0;
}

/* ----------------------------------------------------------------- file */

static uint32_t rec_check(const uint8_t *rec, uint64_t off) { return (uint32_t)xxh64(rec + 4, CLS_REC - 4, off); }

static bool rec_ok(const uint8_t *rec, uint64_t off)
{
    return load32(rec) == rec_check(rec, off) && load32(rec + 16) < PART_CLASSES && load32(rec + 20) == 0;
}

/* Applies the records from cls_off on (all of them at open; a reader's refresh, those appended since). confirm: a
 * writer's open, which cuts a torn tail, reads it again first (tail_confirm). */
static int cls_load(eng *db, bool confirm)
{
    int fd = openat(db->dirfd, CLS_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct stat st;
    if ((confirm && db->opt.fsync && ondisk_file(fd, CLS_FILE) != 0) || fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    size_t size = (size_t)st.st_size, base = (size_t)db->cls_off;
    if (size <= base) {
        close(fd);
        return 0;
    }
    uint8_t *buf = malloc(size - base);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    size_t got = 0;
    int rc = 0;
    while (got < size - base) {
        ssize_t r = pread(fd, buf + got, size - base - got, (off_t)(base + got));
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0) {
            fprintf(stderr, "tsdb: reading %s at offset %zu: %s\n", CLS_FILE, base + got,
                    r < 0 ? strerror(errno) : "short read");
            rc = TSDB_ERR_IO;
            break;
        }
        got += (size_t)r;
    }
    close(fd);
    size_t pos = 0, len = size - base;
    uint32_t nser = eng_series_count(db);
    bool later = false; /* a reader stopped at a record of a series it has not read yet */
    pthread_mutex_lock(&db->cls_mu);
    for (; rc == 0 && pos + CLS_REC <= len && rec_ok(buf + pos, base + pos); pos += CLS_REC) {
        uint32_t s = load32(buf + pos + 4);
        db->cls_ids = MAX(db->cls_ids, (uint64_t)s + 1); /* the writer's open checks these */
        /* The table grows to the id: one SERIES lacks (a crafted record may name 2^32 - 1) is never applied. The
         * writer's open fails on it (open_check_records), a reader reads it again at its next refresh: the writer
         * may have made the series after the reader read SERIES. */
        if (s >= nser) {
            if (confirm)
                continue;
            later = true;
            break;
        }
        int64_t from;
        memcpy(&from, buf + pos + 8, 8);
        rc = apply_locked(db, s, from, (int)load32(buf + pos + 16));
        if (rc == TSDB_ERR_CORRUPT)
            fprintf(stderr, "tsdb: %s: a record at offset %zu goes back in time\n", CLS_FILE, base + pos);
    }
    pthread_mutex_unlock(&db->cls_mu);
    for (size_t q = pos + CLS_REC; rc == 0 && !later && q + CLS_REC <= len; q += CLS_REC)
        if (rec_ok(buf + q, base + q)) {
            fprintf(stderr, "tsdb: %s is damaged at offset %zu, before valid records\n", CLS_FILE, base + pos);
            rc = TSDB_ERR_CORRUPT;
        }
    if (rc == 0 && confirm && pos < len)
        rc = tail_confirm(db->dirfd, CLS_FILE, buf + pos, base + pos, len - pos);
    if (rc == 0)
        db->cls_off = base + pos; /* a torn tail is overwritten by the next append */
    free(buf);
    return rc;
}

int cls_open(eng *db, bool read_only)
{
    pthread_mutex_init(&db->class_lock, NULL);
    pthread_mutex_init(&db->cls_mu, NULL);
    pthread_rwlockattr_t ra; /* a waiting switch holds new placements back: it is not starved by a stream of them */
    pthread_rwlockattr_init(&ra);
#ifndef __APPLE__ /* macOS has no such kind (and no timed wait: compat.h polls) */
    pthread_rwlockattr_setkind_np(&ra, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
#endif
    pthread_rwlock_init(&db->cls_rw, &ra);
    pthread_rwlockattr_destroy(&ra);
    db->cls_fd = -1;
    db->cls_dropped = NULL;
    /* every series that exists now was decided (by a record, or class 0 without one) */
    uint32_t n = eng_series_count(db);
    pthread_mutex_lock(&db->cls_mu);
    int rc = n ? set_byte_locked(db, n - 1, CLS_DECIDED) : 0;
    cls_table *t = atomic_load(&db->cls_tab);
    for (uint32_t i = 0; rc == 0 && i < n; i++)
        atomic_store_explicit(&t->b[i], CLS_DECIDED, memory_order_relaxed);
    pthread_mutex_unlock(&db->cls_mu);
    if (rc == 0)
        rc = cls_load(db, !read_only);
    return rc;
}

/* A torn tail is cut as SERIES's is: nothing relied on it, since a record is synced before it is used. Called by a
 * writer's open once its checks passed (as series_cut_tail), so a refused open leaves the file as it found it. */
int cls_cut_tail(eng *db)
{
    struct stat st;
    if (fstatat(db->dirfd, CLS_FILE, &st, 0) != 0 || (uint64_t)st.st_size <= db->cls_off)
        return 0;
    fprintf(stderr, "tsdb: %s: cutting a torn tail of %llu bytes at offset %llu\n", CLS_FILE,
            (unsigned long long)st.st_size - (unsigned long long)db->cls_off, (unsigned long long)db->cls_off);
    int fd = openat(db->dirfd, CLS_FILE, O_WRONLY | O_CLOEXEC);
    int rc = fd < 0 || ftruncate(fd, (off_t)db->cls_off) != 0 ? TSDB_ERR_IO : 0;
    if (fd >= 0)
        close(fd);
    return rc;
}

int cls_reload(eng *db)
{
    pthread_mutex_lock(&db->class_lock);
    uint32_t n = eng_series_count(db);
    int rc = 0;
    pthread_mutex_lock(&db->cls_mu);
    for (uint32_t i = 0; rc == 0 && i < n; i++)
        if (!(cls_byte(db, i) & CLS_DECIDED))
            rc = set_byte_locked(db, i, cls_byte(db, i) | CLS_DECIDED);
    pthread_mutex_unlock(&db->cls_mu);
    if (rc == 0)
        rc = cls_load(db, false);
    pthread_mutex_unlock(&db->class_lock);
    return rc;
}

void cls_close(eng *db)
{
    if (db->cls_fd >= 0)
        close(db->cls_fd);
    db->cls_fd = -1;
    for (cls_table *t = atomic_load(&db->cls_tab), *o; t; t = o) {
        o = t->older;
        free(t);
    }
    atomic_store(&db->cls_tab, NULL);
    for (size_t i = 0; i < db->hcap; i++) {
        free(db->hmap[i].from);
        free(db->hmap[i].cls);
    }
    free(db->hmap);
    db->hmap = NULL;
    db->hcap = db->hn = 0;
    for (struct cls_wtail *e = db->wtail, *x; e; e = x) {
        x = e->next;
        free(e);
    }
    db->wtail = NULL;
    db->nwtail = 0;
    for (struct cls_dropped *d = db->cls_dropped, *x; d; d = x) {
        x = d->next;
        free(d);
    }
    db->cls_dropped = NULL;
    pthread_mutex_destroy(&db->class_lock);
    pthread_mutex_destroy(&db->cls_mu);
    pthread_rwlock_destroy(&db->cls_rw);
}

typedef struct cls_rec {
    uint32_t series;
    int64_t from;
    int cls;
} cls_rec;

/* A leader's CLASS markers for records r[0..n) that go to CLASSES at `off` (jr_markers: 0 at once elsewhere). */
static int cls_markers(eng *db, const cls_rec *r, size_t n, uint64_t off)
{
    /* a promoted writer before its attach: a record with no marker would diverge. switch_locked defers before this;
     * the first class of a series made after the open (a large insert of it, a flush; the open takes every series it
     * finds as decided) is refused only here (planted: MUT_LEADER_FRESH_UNATTACHED) */
    if (db->leader_open && !db->rp && !eng_jr(db) && n != 0 && eng_test_mutant != MUT_LEADER_FRESH_UNATTACHED)
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp || n == 0)
        return 0;
    mk *m = calloc(n, sizeof *m);
    if (!m)
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < n; i++) {
        m[i] = (mk){.type = MK_CLASS, .span = 1};
        m[i].u.cls = (mk_class){.series = r[i].series, .cls = (uint32_t)r[i].cls, .at = r[i].from,
                                .record_off = off + i * CLS_REC};
    }
    int rc = jr_markers(db, m, n, "a CLASS marker was appended but its commit point did not come");
    free(m);
    return rc;
}

/* planted (MUT_LEADER_CLASS_MARKER_LATE): the markers of a switch go out after it released flush_lock */
static __thread cls_rec *late_r;
static __thread size_t late_n;
static __thread uint64_t late_off;
static __thread bool late_armed; /* inside switch_retry's switch */
void (*cls_test_after_switch)(eng *db);

/* tests: a switch record applied in memory only (no CLASSES record), to plant a history that the parts contradict */
int cls_test_apply(eng *db, uint32_t s, int64_t from, int c)
{
    pthread_mutex_lock(&db->cls_mu);
    int rc = apply_locked(db, s, from, c);
    pthread_mutex_unlock(&db->cls_mu);
    return rc;
}

/* Opens CLASSES for appending, its name durable. class_lock held. A failed open is the caller's refusal (nothing relies
 * on the file yet); a failed directory fsync has failed the engine. A file made here and left empty by a refused marker
 * is the same as none (cls_load). */
static int cls_open_locked(eng *db)
{
    if (db->cls_fd >= 0)
        return 0;
    bool existed = faccessat(db->dirfd, CLS_FILE, F_OK, 0) == 0;
    int fd = openat(db->dirfd, CLS_FILE, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    if (atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL) {
        int lrc = shlock_ofd_lock_fd(fd);
        if (lrc != 0) {
            close(fd);
            return lrc;
        }
    }
    db->cls_fd = fd;
    if (!existed && db->opt.fsync)
        return eng_sync_dir(db, "fsync of the directory after creating CLASSES");
    return 0;
}

/* Appends and syncs records, then applies them in memory. Caller holds class_lock. Fail-stop: the WAL's rows
 * are mapped through these records, by flushes now and by a replay later. A leader's records are markers first, and
 * reach the file once the commit point passed them (design-cluster.md 5.4): here, under flush_lock (a switch) or in
 * the flush (a fresh series), cls_rw and class_lock, never later. A marker appended after flush_lock is released
 * could follow rows the leader placed under the new history in a later segment: a replica seals and flushes the
 * segment with those rows before it applies the marker, places them under the old one, and the leader's T then lies
 * below rows it may replay (its apply, or its next open, fails). */
static int append_locked(eng *db, const cls_rec *r, size_t n)
{
    if (n == 0)
        return 0;
    int rc = eng_check(db);
    if (rc)
        return rc;
    if (db->cls_broken)
        return TSDB_ERR_IO;
    /* The file and the memory of the records come before their markers: once those are committed the replicas have the
     * records, and a leader that then gave up for lack of memory named the same offset for its next ones, where every
     * replica found these and stopped as damaged (Specular D-22; mutant preparelate does both after the markers) */
    const bool late = eng_test_mutant == MUT_LEADER_PREPARE_LATE;
    if (!late && (rc = cls_open_locked(db)) != 0)
        return rc;
    uint8_t *buf = late || eng_test_fails(db, TF_CLASS_RECORDS) ? NULL : malloc(n * CLS_REC);
    if (!buf && !late)
        return TSDB_ERR_NOMEM;
    if (eng_test_mutant == MUT_LEADER_CLASS_MARKER_LATE && late_armed && eng_jr(db) && !db->rp && late_r == NULL &&
        (late_r = malloc(n * sizeof *r)) != NULL) {
        memcpy(late_r, r, n * sizeof *r);
        late_n = n, late_off = db->cls_off;
    } else if ((rc = cls_markers(db, r, n, db->cls_off)) != 0) {
        free(buf);
        return rc;
    }
    if (late && (rc = cls_open_locked(db)) != 0)
        return rc;
    if (late && (eng_test_fails(db, TF_CLASS_RECORDS) || !(buf = malloc(n * CLS_REC))))
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < n; i++) {
        uint8_t *rec = buf + i * CLS_REC;
        memset(rec, 0, CLS_REC);
        store32(rec + 4, r[i].series);
        memcpy(rec + 8, &r[i].from, 8);
        store32(rec + 16, (uint32_t)r[i].cls);
        store32(rec, rec_check(rec, db->cls_off + i * CLS_REC));
    }
    size_t len = n * CLS_REC, done = 0;
    int err = 0;
    while (done < len) {
        ssize_t w = pwrite(db->cls_fd, buf + done, len - done, (off_t)(db->cls_off + done));
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0) {
            err = w < 0 ? errno : ENOSPC;
            break;
        }
        done += (size_t)w;
    }
    free(buf);
    if (!err && db->opt.fsync && tsdb_fdatasync(db->cls_fd) != 0)
        err = errno;
    if (err) {
        db->cls_broken = true; /* the file may end in a torn record: append no more */
        eng_fail(db, "write or fsync of CLASSES", err);
        return leader_marked(db, TSDB_ERR_IO, "writing CLASSES after a switch's committed marker");
    }
    db->cls_off += len;
    pthread_mutex_lock(&db->cls_mu);
    for (size_t i = 0; rc == 0 && i < n; i++)
        rc = apply_locked(db, r[i].series, r[i].from, r[i].cls);
    pthread_mutex_unlock(&db->cls_mu);
    if (rc) { /* in the file but not in memory: flushes would map rows unlike a replay */
        eng_fail(db, "applying a CLASSES record", ENOMEM);
        return leader_marked(db, TSDB_ERR_IO, "applying a CLASSES record after its committed marker");
    }
    atomic_fetch_add(&db->st_class_switches, n);
    return 0;
}

/* ----------------------------------------------------------- the choice */

static double target_rows(eng *db) { return 8.0 * db->granule_rows; }

/* The longest class allowed by the series' retention: a partition at most an eighth of it. */
static int class_cap(eng *db, uint32_t s)
{
    int64_t ret = eng_retention(db, s);
    int cap = PART_CLASSES - 1;
    while (ret > 0 && cap > 0 && db->cls_len[cap] > ret / 8)
        cap--;
    return cap;
}

/* rate in rows per ms */
static int class_choose(eng *db, double rate, int cap)
{
    for (int c = 0; c < cap; c++)
        if (rate * (double)db->cls_len[c] >= target_rows(db))
            return c;
    return cap;
}

/* Whether the rate lies outside class c's band, widened 2x on either side. */
static bool out_of_band(eng *db, int c, double rate)
{
    double t = target_rows(db);
    if (c < PART_CLASSES - 1 && rate * (double)db->cls_len[c] < t / 2)
        return true; /* too slow for c */
    if (c > 0 && rate * (double)db->cls_len[c - 1] >= 2 * t)
        return true; /* too fast */
    return false;
}

static double rate_of(size_t n, int64_t tmin, int64_t tmax)
{
    if (n < CLS_MIN_ROWS)
        return -1;
    double span = (double)tmax - (double)tmin;
    return span > 0 ? (double)(n - 1) / span : 1e30;
}

typedef struct fstat_ {
    uint32_t s;
    size_t n;
    int64_t tmin, tmax;
} fstat_;

/* Decides the fresh series among st[0..n): a record from the beginning of time when they get a longer class,
 * in memory only for class 0. */
static int decide_fresh_ex(eng *db, const fstat_ *st, size_t n, bool zero);
static int decide_fresh(eng *db, const fstat_ *st, size_t n) { return decide_fresh_ex(db, st, n, false); }

static __attribute__((noinline)) int decide_fresh_at(eng *db, const fstat_ *st, size_t n, bool zero);

/* The rates and their comparisons are doubles: in another rounding mode a series at a class's edge (8 granules a
 * partition) would get another class, so other partition keys and CLASSES records. Round-to-nearest whatever the
 * caller's mode, the caller's mode put back (fpmode.h); cls_flush_guard and cls_observe likewise. */
static int decide_fresh_ex(eng *db, const fstat_ *st, size_t n, bool zero)
{
    if (fp_test_mutant == FP_MUT_CLS) /* planted: the caller's mode */
        return decide_fresh_at(db, st, n, zero);
    fp_mode m = fp_nearest();
    int rc = decide_fresh_at(db, st, n, zero);
    fp_restore(m);
    return rc;
}

static __attribute__((noinline)) int decide_fresh_at(eng *db, const fstat_ *st, size_t n, bool zero)
{
    cls_rec *r = malloc((n ? n : 1) * sizeof *r);
    if (!r)
        return TSDB_ERR_NOMEM;
    size_t k = 0;
    int rc = 0;
    pthread_mutex_lock(&db->class_lock);
    for (size_t i = 0; i < n; i++) {
        if (cls_byte(db, st[i].s) & CLS_DECIDED)
            continue; /* a flush or another insert was first */
        double rate = rate_of(st[i].n, st[i].tmin, st[i].tmax);
        /* a replica: the leader's CLASS; `zero`: a leader's flush, after cls_classify_active decided before the seal */
        int c = rate < 0 || db->rp || zero ? 0 : class_choose(db, rate, class_cap(db, st[i].s));
        if (c)
            r[k++] = (cls_rec){st[i].s, INT64_MIN, c};
        else {
            pthread_mutex_lock(&db->cls_mu);
            rc = set_byte_locked(db, st[i].s, CLS_DECIDED);
            pthread_mutex_unlock(&db->cls_mu);
            if (rc)
                break;
        }
    }
    if (rc == 0)
        rc = append_locked(db, r, k);
    pthread_mutex_unlock(&db->class_lock);
    free(r);
    return rc;
}

static int cmp_u32(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

int cls_classify_insert(eng *db, const uint32_t *series, uint32_t cs, const int64_t *ts, size_t n)
{
    if (!db->cls_on || n == 0)
        return 0;
    if (!series) {
        fstat_ st = {cs, n, INT64_MAX, INT64_MIN};
        for (size_t i = 0; i < n; i++) {
            st.tmin = MIN(st.tmin, ts[i]);
            st.tmax = MAX(st.tmax, ts[i]);
        }
        return (cls_byte(db, cs) & CLS_DECIDED) ? 0 : decide_fresh(db, &st, 1);
    }
    /* Series ids of a batch are usually dense: their statistics then go into a table indexed by id, in one pass
     * (rows arrive time-major as often as not, so collecting the fresh ids row by row and sorting them cost seconds
     * on a 100 M-row batch). */
    uint32_t smin = UINT32_MAX, smax = 0;
    for (size_t i = 0; i < n; i++) {
        smin = series[i] < smin ? series[i] : smin;
        smax = series[i] > smax ? series[i] : smax;
    }
    size_t span = (size_t)smax - smin + 1;
    if (span <= MAX(n, (size_t)65536)) {
        fstat_ *t = malloc(span * sizeof *t);
        uint8_t *fresh = calloc(span, 1); /* 0: not seen yet, 1: fresh, 2: decided */
        if (!t || !fresh) {
            free(t);
            free(fresh);
            return TSDB_ERR_NOMEM;
        }
        for (size_t i = 0; i < n; i++) {
            size_t k = series[i] - smin;
            if (UNLIKELY(!fresh[k])) {
                fresh[k] = (cls_byte(db, series[i]) & CLS_DECIDED) ? 2 : 1;
                t[k] = (fstat_){series[i], 0, INT64_MAX, INT64_MIN};
            }
            if (fresh[k] == 2)
                continue;
            t[k].n++;
            t[k].tmin = MIN(t[k].tmin, ts[i]);
            t[k].tmax = MAX(t[k].tmax, ts[i]);
        }
        size_t u = 0;
        for (size_t k = 0; k < span; k++)
            if (fresh[k] == 1)
                t[u++] = t[k];
        free(fresh);
        int rc = u ? decide_fresh(db, t, u) : 0;
        free(t);
        return rc;
    }
    /* sparse ids: the fresh series, sorted, then their rows' statistics */
    size_t nf = 0, cap = 16;
    uint32_t *f = malloc(cap * sizeof *f);
    for (size_t i = 0; f && i < n; i++) {
        if ((i && series[i] == series[i - 1]) || (cls_byte(db, series[i]) & CLS_DECIDED))
            continue;
        if (nf == cap) {
            uint32_t *x = realloc(f, (cap *= 2) * sizeof *x);
            if (!x) {
                free(f);
                f = NULL;
                break;
            }
            f = x;
        }
        f[nf++] = series[i];
    }
    if (!f)
        return TSDB_ERR_NOMEM;
    qsort(f, nf, sizeof *f, cmp_u32);
    size_t u = 0;
    for (size_t i = 0; i < nf; i++)
        if (!u || f[u - 1] != f[i])
            f[u++] = f[i];
    fstat_ *st = malloc((u ? u : 1) * sizeof *st);
    if (!st) {
        free(f);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < u; i++)
        st[i] = (fstat_){f[i], 0, INT64_MAX, INT64_MIN};
    size_t last = SIZE_MAX;
    for (size_t i = 0; i < n && u; i++) {
        size_t k = last;
        if (k == SIZE_MAX || f[k] != series[i]) {
            size_t a = 0, z = u;
            while (a < z) {
                size_t mid = a + (z - a) / 2;
                if (f[mid] < series[i])
                    a = mid + 1;
                else
                    z = mid;
            }
            if (a == u || f[a] != series[i])
                continue;
            k = last = a;
        }
        st[k].n++;
        st[k].tmin = MIN(st[k].tmin, ts[i]);
        st[k].tmax = MAX(st[k].tmax, ts[i]);
    }
    int rc = decide_fresh(db, st, u);
    free(st);
    free(f);
    return rc;
}

static void run_stats(const mt_series *ms, int64_t *tmin, int64_t *tmax)
{
    *tmin = INT64_MAX;
    *tmax = INT64_MIN;
    if (ms->sorted && ms->n) {
        *tmin = mt_series_ts(ms, 0);
        *tmax = mt_series_ts(ms, ms->n - 1);
        return;
    }
    for (uint32_t j = 0; j < ms->n; j++) {
        int64_t tj = mt_series_ts(ms, j);
        *tmin = MIN(*tmin, tj);
        *tmax = MAX(*tmax, tj);
    }
}

int cls_classify_memtable(eng *db, const memtable *m)
{
    if (!db->cls_on || m->nids == 0)
        return 0;
    fstat_ *st = NULL;
    size_t k = 0;
    for (uint32_t i = 0; i < m->nids; i++) {
        uint32_t id = m->ids[i];
        if (cls_byte(db, id) & CLS_DECIDED)
            continue;
        if (!st && !(st = malloc(m->nids * sizeof *st)))
            return TSDB_ERR_NOMEM;
        const mt_series *ms = &m->s[id];
        st[k] = (fstat_){id, ms->n, 0, 0};
        run_stats(ms, &st[k].tmin, &st[k].tmax);
        k++;
    }
    int rc = k ? decide_fresh_ex(db, st, k, eng_jr(db) != NULL && eng_test_mutant != MUT_LEADER_ZERO_RATE) : 0;
    tsdb_free_big(st, m->nids * sizeof *st);
    return rc;
}

int cls_classify_active(eng *db)
{
    if (!db->cls_on || db->rp || !eng_jr(db))
        return 0;
    size_t cap = 0, k = 0;
    fstat_ *st = NULL;
    int rc = 0;
    for (;;) {
        pthread_mutex_lock(&db->buf_lock); /* O(1) when no fresh series; never reallocs under buf_lock */
        memtable *m = db->active;
        size_t want = 0;
        if (!m->fresh_overflow) {
            uint32_t keep = 0;
            for (uint32_t i = 0; i < m->nfresh; i++) {
                uint32_t id = m->fresh_ids[i];
                if (cls_byte(db, id) & CLS_DECIDED)
                    continue;
                m->fresh_ids[keep++] = id;
                if (m->s[id].n > 0)
                    want++;
            }
            m->nfresh = keep;
        } else {
            for (uint32_t i = 0; i < m->nids; i++) {
                uint32_t id = m->ids[i];
                if (!(cls_byte(db, id) & CLS_DECIDED) && m->s[id].n > 0)
                    want++;
            }
        }
        if (want == 0) {
            pthread_mutex_unlock(&db->buf_lock);
            break;
        }
        if (want > cap) {
            pthread_mutex_unlock(&db->buf_lock);
            tsdb_free_big(st, cap * sizeof *st);
            st = NULL;
            cap = want + want / 4 + 16;
            st = malloc(cap * sizeof *st);
            if (!st) {
                cap = 0;
                rc = TSDB_ERR_NOMEM;
                break;
            }
            continue;
        }
        k = 0;
        if (!m->fresh_overflow) {
            for (uint32_t i = 0; i < m->nfresh && k < cap; i++) {
                uint32_t id = m->fresh_ids[i];
                if (m->s[id].n == 0)
                    continue;
                st[k] = (fstat_){id, m->s[id].n, 0, 0};
                run_stats(&m->s[id], &st[k].tmin, &st[k].tmax);
                k++;
            }
        } else {
            for (uint32_t i = 0; i < m->nids && k < cap; i++) {
                uint32_t id = m->ids[i];
                if ((cls_byte(db, id) & CLS_DECIDED) || m->s[id].n == 0)
                    continue;
                st[k] = (fstat_){id, m->s[id].n, 0, 0};
                run_stats(&m->s[id], &st[k].tmin, &st[k].tmax);
                k++;
            }
        }
        pthread_mutex_unlock(&db->buf_lock);
        break;
    }
    if (rc == 0 && k) {
        rc = decide_fresh(db, st, k);
        if (rc == 0) {
            /* Drop newly-decided ids so any subsequent call on the same active memtable is O(1). */
            pthread_mutex_lock(&db->buf_lock);
            memtable *m = db->active;
            if (!m->fresh_overflow && m->nfresh) {
                uint32_t keep = 0;
                for (uint32_t i = 0; i < m->nfresh; i++) {
                    uint32_t id = m->fresh_ids[i];
                    if (!(cls_byte(db, id) & CLS_DECIDED))
                        m->fresh_ids[keep++] = id;
                }
                m->nfresh = keep;
            }
            pthread_mutex_unlock(&db->buf_lock);
        }
    }
    tsdb_free_big(st, cap * sizeof *st);
    return rc;
}

/* ---------------------------------------------------------- the switches */

void cls_dropped_note(eng *db, const part *p)
{
    int64_t lo, end;
    partition_range(db, p->partition, &lo, &end);
    uint32_t n = p->ix.nruns;
    struct cls_dropped *d = malloc(sizeof *d + (size_t)n * sizeof(uint32_t));
    if (!d) { /* not counted per series: every series gets the bound, as before (never lower) */
        n = 0;
        d = malloc(sizeof *d);
        if (!d) {
            eng_fail(db, "the bound of a dropped partition", ENOMEM); /* a T below its rows could follow */
            return;
        }
        d->n = UINT32_MAX;
    } else {
        d->n = n;
        memcpy(d->ids, p->ix.rser, (size_t)n * sizeof(uint32_t));
    }
    d->end = end;
    d->need = atomic_load(&db->dsync_started) + 1; /* after the rename: a later fsync covers it */
    d->next = db->cls_dropped;
    db->cls_dropped = d;
}

/* The lowest T series s may take for the dropped parts that are not durably gone (db->lock held; frees the rest). */
static int64_t cls_dropped_bound_locked(eng *db, uint32_t s)
{
    uint64_t done = atomic_load(&db->dsync_done);
    int64_t T = INT64_MIN;
    for (struct cls_dropped **pp = &db->cls_dropped, *d; (d = *pp);) {
        if (done >= d->need && eng_test_mutant != MUT_DROPPED_GLOBAL) {
            *pp = d->next;
            free(d);
            continue;
        }
        bool has = d->n == UINT32_MAX || eng_test_mutant == MUT_DROPPED_GLOBAL;
        if (!has) {
            uint32_t lo = 0, hi = d->n;
            while (lo < hi) {
                uint32_t mid = lo + (hi - lo) / 2;
                if (d->ids[mid] < s)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            has = lo < d->n && d->ids[lo] == s;
        }
        if (has)
            T = MAX(T, d->end);
        pp = &d->next;
    }
    return T;
}

/* Newest timestamp of series s in part p, or INT64_MIN. */
static int64_t part_newest(const part *p, uint32_t s)
{
    uint32_t a, z;
    gix_run(&p->ix, s, &a, &z);
    return a < z ? gx_ts_max(p, z - 1) : INT64_MIN;
}

static int64_t mt_newest(const memtable *m, uint32_t s)
{
    if (s >= m->scap || m->s[s].n == 0)
        return INT64_MIN;
    int64_t a, b;
    run_stats(&m->s[s], &a, &b);
    return b;
}

_Atomic size_t cls_wtail_cap = CLS_WTAIL_CAP;

static int cmp_tail(const void *a, const void *b)
{
    const uint64_t *x = a, *y = b;
    return (*x > *y) - (*x < *y);
}

/* Sorts an entry's (id, max) pairs by id, lazily: only an entry that lives to a fold or that a switch looks at pays for
 * it (most entries go at the next flush unsorted). Only a flush_lock holder sorts a listed entry, and only flush_lock
 * holders read the list (switch_locked, the fold, the test hook), so no other lock: the snapshots and lookups that take
 * db->lock never wait for it. False when out of memory: the entry stays unsorted and is tried again later (a lookup
 * reads it linearly meanwhile; a fold that cannot sort takes the older entry into the coarse bound). */
static bool wtail_sort(struct cls_wtail *e)
{
    if (e->sorted)
        return true;
    size_t n = e->n ? e->n : 1;
    uint64_t *pk = malloc(n * sizeof *pk); /* pack (id, index) to sort them together, then unpack */
    int64_t *mx = malloc(n * sizeof *mx);
    if (!pk || !mx) {
        free(pk);
        free(mx);
        return false;
    }
    for (size_t i = 0; i < e->n; i++)
        pk[i] = (uint64_t)e->ids[i] << 32 | i;
    qsort(pk, e->n, sizeof *pk, cmp_tail);
    bool nomax = eng_test_mutant == MUT_WTAIL_SORT_NO_MAX; /* planted: the ids move, their bounds stay */
    for (size_t i = 0; i < e->n; i++)
        mx[i] = e->max[nomax ? i : (uint32_t)pk[i]], e->ids[i] = (uint32_t)(pk[i] >> 32);
    memcpy(e->max, mx, e->n * sizeof *mx);
    tsdb_free_big(mx, n * sizeof *mx); /* tens of MB at a million series, on the flush path */
    tsdb_free_big(pk, n * sizeof *pk);
    e->sorted = true;
    return true;
}

/* The listed entries, sorted (a switch's lookups then bisect). flush_lock held, no other engine lock. */
static void wtail_sort_listed(eng *db)
{
    for (struct cls_wtail *e = db->wtail; e; e = e->next)
        (void)wtail_sort(e);
}

void cls_wtail_sort_listed(eng *db) { wtail_sort_listed(db); }

/* A flushed memtable's entry, in the memtable's order: built by the flusher before it takes any lock. It is sorted
 * only if it lives to a fold or a switch (wtail_sort): sorting every entry here put tens of ms per flush of a million
 * series between the flush's write and its commit, on every engine with classes on, for entries that the next flush
 * mostly drops. Once listed, an entry changes only by that sort, under flush_lock. */
struct cls_wtail *cls_wal_tail_new(const memtable *m, bool track_min_ts)
{
    size_t bytes = sizeof(struct cls_wtail) + (size_t)m->nids * (sizeof(int64_t) + sizeof(uint32_t));
    struct cls_wtail *e = malloc(bytes);
    if (!e)
        return NULL;
    e->next = NULL;
    e->n = m->nids;
    e->bytes = bytes;
    e->sorted = false;
    e->max = (int64_t *)(e + 1);
    e->ids = (uint32_t *)(e->max + e->n);
    int64_t min_ts = INT64_MAX;
    for (size_t i = 0; i < e->n; i++) {
        uint32_t sid = m->ids[i];
        e->ids[i] = sid;
        e->max[i] = mt_newest(m, sid);
        if (track_min_ts && sid < m->scap) {
            const mt_series *ms = &m->s[sid];
            if (ms->n > 0) {
                if (ms->sorted) {
                    int64_t t = mt_series_ts(ms, 0);
                    if (t < min_ts)
                        min_ts = t;
                } else {
                    for (uint32_t j = 0; j < ms->n; j++) {
                        int64_t t = mt_series_ts(ms, j);
                        if (t < min_ts)
                            min_ts = t;
                    }
                }
            }
        }
    }
    e->min_ts = (!track_min_ts || min_ts == INT64_MAX) ? INT64_MIN : min_ts;
    return e;
}

/* Whether a flushed memtable's rows (segment seq, positions below fno_end) can no longer be replayed. A leader's own
 * removal says nothing about its replicas, which replay from their log start: it goes by the replay floor (`floor`,
 * read once by the caller) instead. A replica goes by its replay start: the segments up to RSTATE's `kept` (as saved:
 * only those wholly at or below its saved floor) are neither replayed nor removed by any later open (D17), and it is
 * from that start, sent in its ACK, that the leader's floor is built. By its removal alone, a replica that keeps its
 * flushed segments under the caps (an hour, a GiB) counted rows its opens never replay, which the leader's floor had
 * passed, and refused the leader's exact T (a series deleted and merged: T = INT64_MIN) until a restart. Anyone else
 * goes by its own removal of the segment, durable. */
static bool wtail_gone(eng *db, uint64_t seq, uint64_t fno_end, uint64_t floor)
{
    if (eng_jr(db) && !db->rp && eng_test_mutant != MUT_LEADER_WTAIL_LOCAL)
        return fno_end <= floor + (eng_test_mutant == MUT_LEADER_PRUNE_OFF1); /* planted: one too many */
    uint64_t gone = atomic_load(&db->wal_removed_synced);
    if (db->rp && eng_test_mutant != MUT_REPLICA_WTAIL_REMOVED) /* planted: by its removal only (the code before) */
        gone = MAX(gone, replica_kept_seq(db));
    return seq <= gone;
}

static void raise_from(eng *db, uint64_t fno_end)
{
    if (eng_test_mutant != MUT_LEADER_NO_RAISE_FROM) /* planted: wtail_from stays at the attach value */
        db->wtail_from = MAX(db->wtail_from, fno_end);
}

/* y and x (y's next: the older entry) as one new entry, each series with the larger of its two bounds, in y's place:
 * it is gone only once y is (y's segment and positions come after x's). Reads y and x only (no lock: they are listed
 * and never change, and only a flush_lock holder unlists them). NULL when out of memory or either cannot be sorted. */
static struct cls_wtail *wtail_fold(struct cls_wtail *y, struct cls_wtail *x)
{
    if (!wtail_sort(y) || !wtail_sort(x)) /* flush_lock held: the sort is this flusher's */
        return NULL;
    size_t n = y->n + x->n, bytes = sizeof(struct cls_wtail) + (n ? n : 1) * (sizeof(int64_t) + sizeof(uint32_t));
    struct cls_wtail *e = malloc(bytes);
    if (!e)
        return NULL;
    e->bytes = bytes;
    e->max = (int64_t *)(e + 1);
    e->ids = (uint32_t *)(e->max + (n ? n : 1));
    size_t i = 0, j = 0, k = 0;
    while (i < y->n || j < x->n) {
        if (j == x->n || (i < y->n && y->ids[i] < x->ids[j]))
            e->ids[k] = y->ids[i], e->max[k++] = y->max[i++];
        else if (i == y->n || x->ids[j] < y->ids[i]) {
            if (eng_test_mutant != MUT_WTAIL_FOLD_DROP_OLD) /* planted: a series only in the older entry dropped */
                e->ids[k] = x->ids[j], e->max[k++] = x->max[j];
            j++;
        } else { /* planted: the newer entry's bound only */
            e->ids[k] = y->ids[i];
            e->max[k++] = eng_test_mutant == MUT_WTAIL_FOLD_NEWER ? y->max[i] : MAX(y->max[i], x->max[j]);
            i++, j++;
        }
    }
    e->n = k;
    e->sorted = true;
    bool lo = eng_test_mutant == MUT_WTAIL_FOLD_MIN; /* planted: the fold lives only as long as the older entry */
    e->seq = lo ? MIN(y->seq, x->seq) : MAX(y->seq, x->seq);
    e->fno_end = lo ? MIN(y->fno_end, x->fno_end) : MAX(y->fno_end, x->fno_end);
    e->min_ts = MIN(y->min_ts, x->min_ts);
    e->next = x->next;
    return e;
}

static void wtail_free(struct cls_wtail *e)
{
    if (e)
        tsdb_free_big(e, e->bytes);
}

void cls_wal_tail_locked(eng *db, struct cls_wtail *e, uint64_t seq, uint64_t fno_end, int64_t max_ts,
                         struct cls_wtail **dead)
{
    uint64_t floor = atomic_load(&db->lead_floor);
    for (struct cls_wtail **pp = &db->wtail; *pp;) { /* drop what can no longer be replayed (freed by the caller) */
        struct cls_wtail *x = *pp;
        if (wtail_gone(db, x->seq, x->fno_end, floor)) {
            raise_from(db, x->fno_end); /* a lower floor later must not see it gone */
            *pp = x->next;
            x->next = *dead;
            *dead = x;
            db->nwtail--;
        } else {
            pp = &x->next;
        }
    }
    if (db->wtail_all_seq && wtail_gone(db, db->wtail_all_seq, db->wtail_all_fno, floor)) {
        raise_from(db, db->wtail_all_fno);
        db->wtail_all_seq = 0, db->wtail_all_fno = 0, db->wtail_all_max = INT64_MIN;
    }
    if (wtail_gone(db, seq, fno_end, floor)) {
        raise_from(db, fno_end);
        if (e)
            e->next = *dead, *dead = e;
        return;
    }
    if (!e) { /* ENOMEM: keep the bound, for every series (coarse, but never dropped) */
        db->wtail_all_seq = MAX(db->wtail_all_seq, seq);
        db->wtail_all_fno = MAX(db->wtail_all_fno, fno_end);
        db->wtail_all_max = MAX(db->wtail_all_max, max_ts);
        return;
    }
    e->seq = seq;
    e->fno_end = fno_end;
    e->next = db->wtail;
    db->wtail = e;
    db->nwtail++;
}

/* A leader keeps its entries until the replay floor passes them, and the floor stays put while a replica is away (for
 * hours, with a storage outage); a replica keeps its flushed segments past its saved floor (a learner that fills from
 * the log start, for as long as its fill). Past the cap the oldest entry is folded into the next older one, series by
 * series: that only moves a later switch's T further out, never below a row, and never past the series' own rows. A
 * replica checks the leader's exact T against these bounds (switch_locked): a bound shared by every series took
 * another series' rows as this one's and stopped the replica (jepsen-cluster churn, classes: the filler's rows a day
 * later than the switching series' T). Only where the fold cannot be allocated does the oldest entry go into the
 * coarse bound for every series.
 * The fold is built with no engine lock (its sorts, merge and allocation are the size of every series flushed since: 70-80 ms
 * at a million series), and db->lock is held only to find the two oldest entries and to splice the result in. That is
 * safe because only a flush_lock holder (this flusher) changes the list or sorts an entry in it. The entries
 * cls_wal_tail_locked dropped (`dead`) and the folded ones are handed back here, with no lock (tsdb_free_big).
 * flush_lock held, no other engine lock. */
void cls_wal_tail_fold(eng *db, struct cls_wtail *dead)
{
    while (dead) {
        struct cls_wtail *x = dead->next;
        wtail_free(dead);
        dead = x;
    }
    size_t cap = atomic_load_explicit(&cls_wtail_cap, memory_order_relaxed);
    for (;;) {
        pthread_mutex_lock(&db->lock);
        if (db->nwtail <= cap || eng_test_mutant == MUT_WTAIL_NOCAP) {
            pthread_mutex_unlock(&db->lock);
            return;
        }
        struct cls_wtail **pp = &db->wtail, **py = NULL;
        while ((*pp)->next)
            py = pp, pp = &(*pp)->next;
        struct cls_wtail *x = *pp, *y = py ? *py : NULL;
        pthread_mutex_unlock(&db->lock);
        struct cls_wtail *f = y && eng_test_mutant != MUT_WTAIL_FOLD_ALL ? wtail_fold(y, x) : NULL;
        int64_t mx = INT64_MIN;
        if (!f)
            for (size_t i = 0; i < x->n; i++)
                mx = MAX(mx, x->max[i]);
        pthread_mutex_lock(&db->lock); /* py and pp still point at them: nobody else changed the list */
        if (f) {
            *py = f;
            db->nwtail--;
        } else {
            db->wtail_all_seq = MAX(db->wtail_all_seq, x->seq);
            db->wtail_all_fno = MAX(db->wtail_all_fno, x->fno_end);
            db->wtail_all_max = MAX(db->wtail_all_max, mx);
            *pp = NULL;
            db->nwtail--;
            y = NULL;
        }
        pthread_mutex_unlock(&db->lock);
        wtail_free(y);
        wtail_free(x);
    }
}

/* Newest timestamp of series s in the flushed memtables whose segments may still be replayed. db->lock held. */
static int64_t wal_newest_locked(eng *db, uint32_t s, uint64_t floor)
{
    int64_t newest = db->wtail_all_seq && !wtail_gone(db, db->wtail_all_seq, db->wtail_all_fno, floor) ? db->wtail_all_max
                                                                                                       : INT64_MIN;
    for (struct cls_wtail *e = db->wtail; e; e = e->next) {
        if (wtail_gone(db, e->seq, e->fno_end, floor))
            continue;
        if (!e->sorted) {
            for (size_t i = 0; i < e->n; i++) /* its sort (switch_locked) found no memory: a linear look */
                if (e->ids[i] == s)
                    newest = MAX(newest, e->max[i]);
            continue;
        }
        size_t a = 0, z = e->n;
        while (a < z) {
            size_t mid = a + (z - a) / 2;
            if (e->ids[mid] < s)
                a = mid + 1;
            else
                z = mid;
        }
        if (a < e->n && e->ids[a] == s)
            newest = MAX(newest, e->max[a]);
    }
    return newest;
}

int64_t cls_wal_newest_locked(eng *db, uint32_t s)
{
    return wal_newest_locked(db, s, atomic_load(&db->lead_floor));
}

int64_t cls_test_wal_newest(eng *db, uint32_t s)
{
    pthread_mutex_lock(&db->flush_lock); /* a fold or switch sorts listed entries under flush_lock alone */
    pthread_mutex_lock(&db->lock);
    int64_t t = wal_newest_locked(db, s, atomic_load(&db->lead_floor));
    pthread_mutex_unlock(&db->lock);
    pthread_mutex_unlock(&db->flush_lock);
    return t;
}

bool cls_freeze(eng *db)
{
    if (db->cls_on || atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        pthread_rwlock_rdlock(&db->cls_rw);
        return true;
    }
    return false;
}

void cls_thaw(eng *db, bool held)
{
    if (held)
        pthread_rwlock_unlock(&db->cls_rw);
}

#define CLS_LATER 1          /* switch_locked: placements in flight held the history; ask again later */
#define CLS_DEFER 2          /* a leader's switch while the replay floor is unknown or below wtail_from */
#define CLS_SWITCH_WAIT_MS 5 /* how long a switch waits for them, holding flush_lock and new placements back */
#define CLS_RETRY_US 20000   /* between two tries of a switch that must happen (an observation, the test hook) */

/* cls_rw for writing, or CLS_LATER after CLS_SWITCH_WAIT_MS. The caller holds flush_lock, and the lock prefers
 * writers: waiting out a large insert (23.7 s for 1 G rows) would stop every flush, large insert and replace that
 * long. A switch only moves future rows to better partitions, so it can wait instead. */
static int switch_wrlock(eng *db)
{
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    t.tv_nsec += CLS_SWITCH_WAIT_MS * 1000000L;
    if (t.tv_nsec >= 1000000000L)
        t.tv_sec++, t.tv_nsec -= 1000000000L;
    return pthread_rwlock_timedwrlock(&db->cls_rw, &t) == 0 ? 0 : CLS_LATER;
}

typedef struct sw {
    uint32_t s;
    int cls;
    const int64_t *at; /* test hook: this T instead of the computed one */
    bool pos;          /* a replica applying the leader's record: it goes to CLASSES at offset `off` (see cls_apply) */
    uint64_t off;
} sw;

#define CLS_FAR_MS (366 * 86400000LL) /* a T further ahead of now than this is not written (file comment) */

/* Switches series to new classes at T (see the file comment). Caller holds flush_lock: no flush maps rows
 * meanwhile, so every WAL row of the series that is in a part is behind T; cls_rw for writing: no placement is
 * between looking up classes and listing its parts. */
static int switch_locked(eng *db, const sw *w, size_t n)
{
    if (!n)
        return 0;
    /* A promoted writer whose driver has not attached yet (its merges and flusher already run): the switch would be
     * written with no CLASS marker, a record of this member alone, and the next epoch decides another T for the same
     * offset (jepsen-cluster meta,classes partition, r3e). It waits for the attach like a switch that waits for the
     * replay floor. */
    if (db->leader_open && !w[0].pos && !db->rp && !eng_jr(db))
        return CLS_DEFER;
    cls_rec *r = malloc(n * sizeof *r);
    if (!r)
        return TSDB_ERR_NOMEM;
    wtail_sort_listed(db); /* before any other lock: a switch is rare, a sort of a million ids is not cheap */
    if (switch_wrlock(db)) {
        free(r);
        return CLS_LATER;
    }
    pthread_mutex_lock(&db->class_lock);
    size_t k = 0;
    int64_t far = sat_add(eng_now_ms(db), CLS_FAR_MS);
    bool bad = false, bad_t = false;
    bool leader = eng_jr(db) && !db->rp;
    uint64_t floor = atomic_load(&db->lead_floor); /* one value for the whole switch */
    pthread_mutex_lock(&db->lock);
    /* A leader's T must lie past every row a replica may still replay, and it knows those rows only from this run's
     * flushes (wtail, from wtail_from on): while the floor is unknown or below that, the switch waits. */
    if (leader && floor < db->wtail_from && eng_test_mutant != MUT_LEADER_NO_WTAIL_FROM) {
        uint64_t from = db->wtail_from;
        pthread_mutex_unlock(&db->lock);
        pthread_mutex_unlock(&db->class_lock);
        pthread_rwlock_unlock(&db->cls_rw);
        free(r);
        /* one line in 10 s per process: a learner filling holds the floor down for as long as its fill (r4-setchg
         * addswitch measures it from this line) */
        static _Atomic uint64_t said;
        uint64_t now = (uint64_t)eng_mono_ms(), last = atomic_load(&said);
        if (now - last >= 10000 && atomic_compare_exchange_strong(&said, &last, now))
            fprintf(stderr, "tsdb: %s: a class switch waits: the members' replay floor %" PRIu64 " is below %" PRIu64
                            "\n", db->dir, floor, from);
        return CLS_DEFER;
    }
    for (size_t i = 0; i < n; i++) {
        uint32_t s = w[i].s;
        uint8_t b = cls_byte(db, s);
        if (w[i].pos) { /* the leader's record: its place in the file says whether it is done, due or missing */
            if (eng_test_mutant != MUT_REPLICA_NO_POS) { /* planted: a replay appends again */
                if (w[i].off < db->cls_off)
                    continue;
                if (w[i].off > db->cls_off) {
                    bad = true;
                    break;
                }
            }
        } else if ((int)(b & CLS_MASK) == w[i].cls && (b & CLS_DECIDED))
            continue;
        int64_t newest = wal_newest_locked(db, s, floor);
        for (size_t j = 0; j < db->nparts; j++)
            newest = MAX(newest, part_newest(db->parts[j], s));
        /* A replica's memtable rows are placed after the marker, under the new history, as the leader's (they came
         * before the marker in the log, so the leader had them in its memtables when it took T): only the rows it may
         * replay and its parts must lie before the leader's T. */
        bool mem = !w[i].pos || eng_test_mutant == MUT_REPLICA_CLASS_MAX;
        for (size_t j = 0; mem && j < db->nflushing; j++)
            newest = MAX(newest, mt_newest(db->flushing[j], s));
        if (mem) {
            pthread_mutex_lock(&db->buf_lock);
            newest = MAX(newest, mt_newest(db->active, s));
            pthread_mutex_unlock(&db->buf_lock);
        }
        int64_t T = newest == INT64_MIN ? INT64_MIN : sat_mul(floor_div(newest, db->partition_ms) + 1, db->partition_ms);
        /* rows of dropped partitions are no longer listed, but their removal may not be durable yet: a power loss
         * brings them back, and they must still lie before T. A fresh series' decision (INT64_MIN) has no rows. */
        if (!w[i].pos || *w[i].at != INT64_MIN)
            T = MAX(T, cls_dropped_bound_locked(db, s));
        if (leader) {
            /* Expired rows a replica has not merged away yet (its clock lags the leader's): T is past them too */
            int64_t cut = eng_cutoff(db, s);
            if (cut != INT64_MIN && eng_test_mutant != MUT_LEADER_NO_CUTOFF)
                T = MAX(T, sat_mul(floor_div(cut, db->partition_ms) + 1, db->partition_ms));
        }
        if (T == INT64_MAX && !w[i].pos)
            continue; /* rows at the end of time: nothing can come after them */
        if (b & CLS_HIST) {
            pthread_mutex_lock(&db->cls_mu);
            cls_hist *h = hfind(db, s);
            if (h && h->n)
                T = MAX(T, h->from[h->n - 1]);
            pthread_mutex_unlock(&db->cls_mu);
        }
        if (!w[i].at && T != INT64_MIN && T - db->partition_ms > far) {
            static _Atomic int64_t logged; /* once a minute: the guard asks again at every flush */
            int64_t now = eng_now_ms(db), l = atomic_load(&logged);
            if (now - l >= 60000 && atomic_compare_exchange_strong(&logged, &l, now))
                fprintf(stderr, "tsdb: series %u: a row at %" PRId64 " ms, far in the future, keeps it in partition class %d "
                            "until the row is gone\n", s, newest, (int)(b & CLS_MASK));
            continue;
        }
        if (w[i].pos && eng_test_mutant != MUT_REPLICA_CLASS_MAX && T > *w[i].at &&
            !(eng_test_mutant == MUT_REPLICA_FRESH_UNCHECKED && *w[i].at == INT64_MIN)) {
            /* The leader's T is exact (design-cluster.md 5.4): a row this replica may replay, or one in its parts that
             * cls_apply's merge did not remove, lies past it. Its history is not the leader's: never silent. */
            fprintf(stderr, "tsdb: %s: series %u: the leader switches it to class %d at %" PRId64 ", below a row this "
                            "replica holds or may replay (its rows reach %" PRId64 "): its history is not the leader's\n",
                    db->dir, s, w[i].cls, *w[i].at, T);
            bad_t = true;
            break;
        }
        r[k++] = (cls_rec){s, w[i].at && *w[i].at > T ? *w[i].at : T, w[i].cls};
    }
    pthread_mutex_unlock(&db->lock);
    int rc = bad || bad_t ? TSDB_ERR_CORRUPT : append_locked(db, r, k);
    if (bad)
        fprintf(stderr, "tsdb: %s: the leader's CLASSES record is at offset %" PRIu64 ", this replica's file ends at %" PRIu64
                        ": its history is not the leader's\n", db->dir, w[0].off, db->cls_off);
    if (rc == 0 && k) /* after the records were applied, under cls_rw: a placement that reads it later sees them */
        atomic_fetch_add_explicit(&db->cls_gen, k, memory_order_release);
    pthread_mutex_unlock(&db->class_lock);
    pthread_rwlock_unlock(&db->cls_rw);
    free(r);
    return rc;
}

/* A switch that must happen: tried until placements let it in, without holding flush_lock between tries. A leader's
 * switch that must wait for the replay floor (CLS_DEFER) is not retried here: it may wait for long (a replica down):
 * `explicit` (eng_class_switch) answers TSDB_ERR_UNAVAILABLE, an automatic one 0 (the series is measured again). */
static int switch_retry(eng *db, const sw *w, size_t n, bool explicit)
{
    for (;;) {
        pthread_mutex_lock(&db->flush_lock);
        late_armed = true;
        int rc = switch_locked(db, w, n);
        late_armed = false;
        pthread_mutex_unlock(&db->flush_lock);
        void (*hook)(eng *) = __atomic_load_n(&cls_test_after_switch, __ATOMIC_ACQUIRE);
        if (rc == 0 && hook)
            hook(db);
        if (late_r) { /* planted (MUT_LEADER_CLASS_MARKER_LATE): the markers after flush_lock */
            int mrc = cls_markers(db, late_r, late_n, late_off);
            free(late_r);
            late_r = NULL;
            if (rc == 0)
                rc = mrc;
        }
        if (rc == CLS_DEFER)
            return explicit ? TSDB_ERR_UNAVAILABLE : 0;
        if (rc != CLS_LATER)
            return rc;
        if (atomic_load(&db->stop))
            return 0; /* closing: the series is measured again after the next open */
        usleep(CLS_RETRY_US);
    }
}

uint64_t cls_gen_now(eng *db) { return atomic_load_explicit(&db->cls_gen, memory_order_acquire); }

int eng_class_switch(eng *db, uint32_t series, int cls, const int64_t *at)
{
    if (db->opt.read_only || db->rp) /* only the leader decides a switch (design-cluster.md 5.4) */
        return TSDB_ERR_READONLY;
    if (!db->cls_on || cls < 0 || cls >= PART_CLASSES || series >= eng_series_count(db))
        return TSDB_ERR_INVALID;
    sw w = {.s = series, .cls = cls, .at = at};
    return switch_retry(db, &w, 1, true);
}

/* A replica applies a switch the leader decided (a CLASS record) at exactly the leader's `at` (design-cluster.md 5.4,
 * decided 2026-11-14): the leader's T lies past every row any replica may still replay (the replay floor), so a row
 * of this replica's that it may replay, or one in its parts, at or past `at` means its history is not the leader's
 * (TSDB_ERR_CORRUPT, switch_locked). Rows the leader's merges removed (hidden by a tombstone, expired) may still be in
 * this replica's parts: the partitions where the series has rows at or past `at` are merged first (outside
 * flush_lock), so they go as they went on the leader. The leader's record has offset `record_off` in CLASSES: one the
 * file is past was applied before a restart. */
/* A leader's record at an offset this replica's file is already past was applied before a restart: the record there
 * must be the same one. An offset that is wrong (a bug, or a history that is not the leader's) would otherwise skip the
 * record silently. A rare path (a replay), so it reads the file. */
static int cls_same_at(eng *db, uint64_t off, uint32_t s, int64_t at, int cls)
{
    int fd = openat(db->dirfd, CLS_FILE, O_RDONLY | O_CLOEXEC);
    uint8_t rec[CLS_REC];
    ssize_t r = -1;
    if (fd >= 0) {
        do
            r = pread(fd, rec, CLS_REC, (off_t)off);
        while (r < 0 && errno == EINTR);
        close(fd);
    }
    if (r != CLS_REC) {
        fprintf(stderr, "tsdb: %s: cannot read the CLASSES record at offset %" PRIu64 ": %s\n", db->dir, off,
                r < 0 ? strerror(errno) : "short read");
        return TSDB_ERR_IO;
    }
    int64_t from;
    memcpy(&from, rec + 8, 8);
    uint32_t rs, rc_, chk;
    memcpy(&chk, rec, 4);
    memcpy(&rs, rec + 4, 4);
    memcpy(&rc_, rec + 16, 4);
    if (chk == rec_check(rec, off) && rs == s && from == at && rc_ == (uint32_t)cls)
        return 0;
    fprintf(stderr, "tsdb: %s: the leader's CLASSES record at offset %" PRIu64 " (series %u, class %d at %" PRId64 ") is "
                    "not the one this replica holds there (series %u, class %u at %" PRId64 "): its history is not the "
                    "leader's\n", db->dir, off, s, cls, at, rs, rc_, from);
    return TSDB_ERR_CORRUPT;
}

/* A replica's purge before a new CLASS record: every partition that holds a row of the series at or after `at` is merged
 * (a replica's apply runs it without its log lock, then cls_apply). Nothing to do for a record CLASSES holds already. */
int cls_purge(eng *db, uint32_t series, int cls, int64_t at, uint64_t record_off)
{
    if (!db->cls_on || cls < 0 || cls >= PART_CLASSES || series >= eng_series_count(db))
        return 0; /* cls_apply refuses it */
    if (record_off >= db->cls_off && eng_test_mutant != MUT_REPLICA_NO_CLASS_PURGE) {
        int64_t *keys = NULL;
        size_t nk = 0;
        pthread_mutex_lock(&db->lock);
        for (size_t j = 0; j < db->nparts; j++) {
            if (part_newest(db->parts[j], series) < at)
                continue;
            int64_t key = db->parts[j]->partition;
            if (nk && keys[nk - 1] == key)
                continue; /* parts are listed by partition */
            int64_t *k2 = realloc(keys, (nk + 1) * sizeof *keys);
            if (!k2) {
                pthread_mutex_unlock(&db->lock);
                free(keys);
                return TSDB_ERR_NOMEM;
            }
            keys = k2;
            keys[nk++] = key;
        }
        pthread_mutex_unlock(&db->lock);
        int rc = nk ? eng_optimize_keys(db, keys, nk) : 0;
        free(keys);
        if (rc)
            return rc;
    }
    return 0;
}

/* After cls_purge (rows reach a replica's memtables only through its one applier, which is here). */
int cls_apply(eng *db, uint32_t series, int cls, int64_t at, uint64_t record_off)
{
    if (!db->cls_on || cls < 0 || cls >= PART_CLASSES || series >= eng_series_count(db))
        return TSDB_ERR_INVALID;
    if (record_off < db->cls_off && eng_test_mutant != MUT_REPLICA_NO_POS) /* the applier is the only appender */
        return cls_same_at(db, record_off, series, at, cls);
    sw w = {.s = series, .cls = cls, .at = &at, .pos = true, .off = record_off};
    return switch_retry(db, &w, 1, true);
}

static __attribute__((noinline)) int flush_guard_at(eng *db, const memtable *m);

int cls_flush_guard(eng *db, const memtable *m)
{
    if (fp_test_mutant == FP_MUT_GUARD) /* planted: the caller's mode */
        return flush_guard_at(db, m);
    fp_mode fm = fp_nearest(); /* rates at round-to-nearest (decide_fresh_ex) */
    int rc = flush_guard_at(db, m);
    fp_restore(fm);
    return rc;
}

static __attribute__((noinline)) int flush_guard_at(eng *db, const memtable *m)
{
    if (!db->cls_on || db->rp) /* only the leader decides */
        return 0;
    sw *w = NULL;
    size_t k = 0;
    for (uint32_t i = 0; i < m->nids; i++) {
        uint32_t id = m->ids[i];
        int c = cls_byte(db, id) & CLS_MASK;
        const mt_series *ms = &m->s[id];
        if (c == 0 || ms->n < CLS_MIN_ROWS)
            continue;
        int64_t tmin, tmax;
        run_stats(ms, &tmin, &tmax);
        double rate = rate_of(ms->n, tmin, tmax);
        if (rate * (double)db->cls_len[c] <= 4 * target_rows(db) || !out_of_band(db, c, rate))
            continue; /* within the band too: no flapping between flushes and idle merges */
        int to = class_choose(db, rate, class_cap(db, id));
        if (to >= c)
            continue;
        if (!w && !(w = malloc(m->nids * sizeof *w)))
            return TSDB_ERR_NOMEM;
        w[k++] = (sw){.s = id, .cls = to};
    }
    int rc = switch_locked(db, w, k);
    free(w);
    /* placements in flight, or a leader's replay floor not yet past this run's start: asked again at the next flush */
    return rc == CLS_LATER || rc == CLS_DEFER ? 0 : rc;
}

/* Where the series' newest class begins (INT64_MIN when it never switched). */
static int64_t newest_from(eng *db, uint32_t s, uint8_t b)
{
    if (!(b & CLS_HIST))
        return INT64_MIN;
    pthread_mutex_lock(&db->cls_mu);
    cls_hist *h = hfind(db, s);
    int64_t from = h && h->n ? h->from[h->n - 1] : INT64_MIN;
    pthread_mutex_unlock(&db->cls_mu);
    return from;
}

static __attribute__((noinline)) int observe_at(eng *db, part *p);

int cls_observe(eng *db, part *p)
{
    if (fp_test_mutant == FP_MUT_OBS) /* planted: the caller's mode */
        return observe_at(db, p);
    fp_mode m = fp_nearest(); /* rates at round-to-nearest (decide_fresh_ex) */
    int rc = observe_at(db, p);
    fp_restore(m);
    return rc;
}

static __attribute__((noinline)) int observe_at(eng *db, part *p)
{
    if (!db->cls_on || db->opt.read_only || db->rp || p->ng == 0)
        return 0;
    /* the checks below catch a run table that damage made impossible, not one that names another valid series in
     * order: only the checksum does, and a class record is for good */
    if (!part_checked(db, p, "measuring series rates"))
        return TSDB_ERR_CORRUPT;
    int64_t lo, hi;
    partition_range(db, p->partition, &lo, &hi);
    double len = (double)hi - (double)lo;
    sw *w = NULL;
    size_t k = 0;
    uint32_t nser = eng_series_count(db);
    for (uint32_t r = 0; r < p->ix.nruns; r++) {
        uint32_t s = p->ix.rser[r], i = gix_rstart(&p->ix, r);
        uint32_t j = r + 1 < p->ix.nruns ? gix_rstart(&p->ix, r + 1) : p->ng;
        /* A run table damaged after the open (see gix_rstart; read in the mapping without pin_index) must not
         * become a durable record: a series SERIES lacks (which a series made later would inherit), or runs out of
         * order, which name some other series. */
        if (j <= i || s >= nser || (r > 0 && s <= p->ix.rser[r - 1]))
            continue;
        size_t n = 0;
        bool has_sum = false;
        for (uint32_t x = i; x < j; x++) {
            if (gx_is_summary(p, x)) {
                has_sum = true;
                break;
            }
            n += gx_count(p, x);
        }
        if (has_sum)
            continue; /* summarized partitions excluded from rate measurement */
        int64_t tmin = gx_ts_min(p, i), tmax = gx_ts_max(p, j - 1);
        double rate = (double)tmax - (double)tmin >= len / 2 ? (double)n / len : rate_of(n, tmin, tmax);
        if (rate < 0)
            continue; /* no opinion */
        uint8_t b = cls_byte(db, s);
        int c = b & CLS_MASK, cap = class_cap(db, s);
        if (c != partition_class(db, p->partition) || tmax < newest_from(db, s, b))
            continue; /* rows from before its newest switch: they show the rate it changed from */
        if (!out_of_band(db, c, rate) && c <= cap)
            continue;
        int to = class_choose(db, rate, cap);
        if (to == c)
            continue;
        if (!w && !(w = malloc(p->ng * sizeof *w)))
            return TSDB_ERR_NOMEM;
        w[k++] = (sw){.s = s, .cls = to};
    }
    int rc = 0;
    if (k)
        rc = switch_retry(db, w, k, false);
    free(w);
    return rc;
}

/* ------------------------------------------------------- the open check */

static int check_fail(const part *p, uint32_t s, const char *why, int64_t a, int64_t b)
{
    fprintf(stderr, "tsdb: part %s: series %u: %s (%" PRId64 " .. %" PRId64 ")\n", p->name, s, why, a, b);
    return TSDB_ERR_CORRUPT;
}

/* Whether the history gives series s class pc at every row of granule g. A granule whose rows lie in one range of
 * the history is judged from its bounds; one that spans a switch is decoded, since a series can come back to a
 * class: its rows before and after a stay in another class share a partition, with none in between. */
static int check_granule(eng *db, codec_ctx *cc, int64_t *ts, const part *p, const granule *g, int pc)
{
    uint32_t s = g->series;
    int64_t flo, fhi;
    int c = cls_at(db, s, g->ts_min, &flo, &fhi);
    if (c == pc && (g->ts_max < fhi || fhi == INT64_MAX))
        return 0;
    if (c != pc || cls_at(db, s, g->ts_max, &flo, &fhi) != pc)
        return check_fail(p, s, "rows in a partition of another class than CLASSES gives them", g->ts_min, g->ts_max);
    if (granule_is_summary(g))
        return 0; /* summary granule has no payload; [ts_min, ts_max] already checked */
    int rc = granule_read(cc, p, g, 0, ts, NULL, p->grows, db->opt.verify_checksums); /* ts holds grows */
    if (rc) {
        fprintf(stderr, "tsdb: part %s: series %u: a granule does not decode (%d)\n", p->name, s, rc);
        return rc == TSDB_ERR_NOMEM ? rc : TSDB_ERR_CORRUPT;
    }
    bool strict = eng_series_mode(db, s) != TS_MODE_DUP;
    fhi = INT64_MIN;
    for (uint32_t r = 0; r < g->count; r++) {
        if (ts[r] < g->ts_min || ts[r] > g->ts_max)
            return check_fail(p, s, "a row outside its granule's bounds", g->ts_min, ts[r]);
        if (r && (strict ? ts[r] <= ts[r - 1] : ts[r] < ts[r - 1])) /* the skip below relies on ascending rows: damage must not hide one */
            return check_fail(p, s, "rows out of time order", ts[r - 1], ts[r]);
        if (ts[r] < fhi || fhi == INT64_MAX)
            continue;
        if ((c = cls_at(db, s, ts[r], &flo, &fhi)) != pc)
            return check_fail(p, s, "rows in a partition of another class than CLASSES gives them", ts[r], ts[r]);
    }
    return 0;
}

int cls_check_parts(eng *db)
{
    codec_ctx *cc = NULL;
    int64_t *ts = NULL;
    size_t tscap = 0;
    int rc = 0;
    for (size_t pi = 0; pi < db->nparts && rc == 0; pi++) {
        const part *p = db->parts[pi];
        /* R7: an .ec part's granules are not decoded here: the class check of its settle (in its record) stands */
        if (p->ec && (rc = ec_cls_record(db, p)) != 0)
            break;
        int pc = partition_class(db, p->partition);
        int64_t lo, hi;
        partition_range(db, p->partition, &lo, &hi);
        /* the runs are in series order (gix_parse checks it) */
        for (uint32_t r = 0; r < p->ix.nruns && rc == 0; r++) {
            uint32_t s = p->ix.rser[r], i = gix_rstart(&p->ix, r);
            uint32_t j = r + 1 < p->ix.nruns ? gix_rstart(&p->ix, r + 1) : p->ng;
            bool strict = eng_series_mode(db, s) != TS_MODE_DUP;
            for (uint32_t x = i; x < j; x++)
                if (gx_ts_min(p, x) > gx_ts_max(p, x) ||
                    (x > i && (strict ? gx_ts_min(p, x) <= gx_ts_max(p, x - 1) : gx_ts_min(p, x) < gx_ts_max(p, x - 1)))) {
                    rc = check_fail(p, s, "rows out of time order", gx_ts_min(p, x), gx_ts_max(p, x));
                    break;
                }
            if (rc)
                break;
            int64_t tmin = gx_ts_min(p, i), tmax = gx_ts_max(p, j - 1);
            if (tmin < lo || (hi != INT64_MAX && tmax >= hi)) {
                rc = check_fail(p, s, "rows outside the partition", tmin, tmax);
                break;
            }
            if (!db->cls_on || !(cls_byte(db, s) & CLS_HIST)) { /* one class at every time */
                if ((db->cls_on ? (int)(cls_byte(db, s) & CLS_MASK) : 0) != pc)
                    rc = check_fail(p, s, "rows in a partition of another class than CLASSES gives them", tmin, tmax);
                continue;
            }
            if (p->ec && !p->ec->test_mark)
                continue; /* R7: its granules were judged at settle (ec_cls_record above), never decoded at open */
            if (!cc && !(cc = codec_new()))
                rc = TSDB_ERR_NOMEM;
            if (rc == 0 && tscap < p->grows) {
                free(ts);
                tscap = p->grows;
                if (!(ts = malloc(tscap * sizeof *ts)))
                    rc = TSDB_ERR_NOMEM, tscap = 0;
            }
            for (uint32_t g = i; g < j && rc == 0; g++) { /* granule_read refuses a count above p->grows */
                granule gb;
                gx_load(p, g, GW_LOC | GW_TIME, &gb);
                gb.series = s;
                rc = check_granule(db, cc, ts, p, &gb, pc);
            }
        }
    }
    if (cc)
        codec_free(cc);
    free(ts);
    return rc;
}
