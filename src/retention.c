/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Retention per series: rows older than now - limit disappear.
 *
 * The limits live in RETENTION, an append-only file of 16-byte records
 * [u32 check][u32 series][i64 limit_ms]; the last record of a series wins and
 * a limit of 0 keeps everything. The check (low 32 bits of xxh64 of the rest,
 * seeded with the record's offset) tells a record from zeros or a torn append:
 * open keeps the records up to the first bad one, which is a torn tail and cut,
 * unless a valid record follows it (damage: the open fails, TSDB_ERR_CORRUPT).
 * A binary that predates retention ignores the file and keeps everything.
 *
 * Expired rows are hidden at once: queries start at the cutoff. Merges drop
 * them, a part that holds some is rewritten alone once it is old enough, and a
 * partition goes whole when every series in it has expired past its end.
 *
 * "now" is the wall clock in ms, but never earlier than a value the engine
 * already used: a clock stepped back does not bring expired rows back. The
 * floor starts at the newest part's mtime at open (a merge that dropped rows
 * wrote its part after it read the clock). A clock stepped forward expires rows
 * early, and for good once a merge has dropped them.
 */
#include <inttypes.h>

#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define RET_FILE "RETENTION"
#define RET_REC 16

static uint32_t rec_check(const uint8_t *rec, uint64_t off) { return (uint32_t)xxh64(rec + 4, RET_REC - 4, off); }

static bool rec_ok(const uint8_t *rec, uint64_t off)
{
    uint32_t c;
    memcpy(&c, rec, 4);
    return c == rec_check(rec, off);
}

static int64_t ret_cutoff_val(int64_t limit, int64_t now)
{
    if (limit <= 0)
        return INT64_MIN;
    return now < INT64_MIN + limit ? INT64_MIN : now - limit;
}

static int64_t ret_tab_limit(const ret_table *t, uint32_t series)
{
    if (!t)
        return 0;
    if (series < t->cap) {
        int64_t v = atomic_load_explicit(&t->limit[series], memory_order_relaxed);
        if (v >= 0)
            return v;
    }
    return atomic_load_explicit(&t->def, memory_order_relaxed);
}

static int ret_put_locked(eng *db, uint32_t series, int64_t limit)
{
    atomic_fetch_add(&db->ret_gen, 1);
    ret_table *t = atomic_load_explicit(&db->ret_tab, memory_order_relaxed);
    if (series == RET_ALL_SERIES) {
        ret_table *x = malloc(sizeof *x);
        if (!x)
            return TSDB_ERR_NOMEM;
        x->cap = 0;
        x->older = t;
        atomic_init(&x->def, limit);
        atomic_store_explicit(&db->ret_tab, x, memory_order_release);
        if (limit > 0)
            atomic_store(&db->has_retention, true);
        return 0;
    }
    if (!t || series >= t->cap) {
        uint64_t cap = t && t->cap ? t->cap : 1024;
        while (cap <= series)
            cap *= 2;
        ret_table *x = malloc(sizeof *x + cap * sizeof x->limit[0]);
        if (!x)
            return TSDB_ERR_NOMEM;
        x->cap = cap;
        x->older = t;
        atomic_init(&x->def, t ? atomic_load_explicit(&t->def, memory_order_relaxed) : 0);
        uint64_t prev = t ? t->cap : 0;
        for (uint64_t i = 0; i < prev; i++)
            atomic_init(&x->limit[i], atomic_load_explicit(&t->limit[i], memory_order_relaxed));
        for (uint64_t i = prev; i < cap; i++)
            atomic_init(&x->limit[i], -1);
        atomic_store_explicit(&db->ret_tab, x, memory_order_release);
        t = x;
    }
    atomic_store_explicit(&t->limit[series], limit, memory_order_relaxed);
    if (limit > 0)
        atomic_store(&db->has_retention, true);
    return 0;
}

/* Reads the whole file again: it is tiny, and a reader sees the writer's appends this way. */
static int ret_load(eng *db, bool writer)
{
    int fd = openat(db->dirfd, RET_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    size_t size = (size_t)st.st_size;
    uint8_t *buf = malloc(size ? size : 1);
    if (!buf) {
        close(fd);
        return TSDB_ERR_NOMEM;
    }
    size_t got = 0;
    while (got < size) {
        ssize_t r = pread(fd, buf + got, size - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    int rc = got == size ? 0 : TSDB_ERR_IO;
    size_t pos = 0, last_all = SIZE_MAX;
    int64_t def = 0;
    bool any_valid = false;
    uint32_t nser = eng_series_count(db);
    bool later = false; /* a reader stopped at a record of a series it has not read yet */
    pthread_mutex_lock(&db->ret_lock);
    for (; rc == 0 && pos + RET_REC <= size && rec_ok(buf + pos, pos); pos += RET_REC) {
        uint32_t series;
        int64_t limit;
        memcpy(&series, buf + pos + 4, 4);
        memcpy(&limit, buf + pos + 8, 8);
        if (limit < 0)
            limit = 0;
        if (series == RET_ALL_SERIES) {
            last_all = pos;
            def = limit;
            any_valid = true;
            continue;
        }
        db->ret_ids = MAX(db->ret_ids, (uint64_t)series + 1); /* tsdb_set_retention refuses ids SERIES lacks: the open checks */
        /* The table grows to the id: one SERIES lacks (a crafted record may name 2^32 - 2: ~32 GB; 2^32 - 1 is
         * RET_ALL_SERIES above and grows no table) is never applied. The writer's open fails on it
         * (open_check_records), a reader reads it again at its next reload: the writer may have made the series
         * after the reader read SERIES. */
        if (series >= nser) {
            if (writer)
                continue;
            later = true;
            break;
        }
        any_valid = true;
    }
    for (size_t q = pos + RET_REC; rc == 0 && !later && q + RET_REC <= size; q += RET_REC) {
        if (rec_ok(buf + q, q)) {
            fprintf(stderr, "tsdb: %s is damaged at offset %zu, before valid records\n", RET_FILE, pos);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (writer && rc == 0 && pos < size)
        rc = tail_confirm(db->dirfd, RET_FILE, buf + pos, pos, size - pos);
    if (rc == 0 && any_valid) {
        ret_table *cur = atomic_load_explicit(&db->ret_tab, memory_order_relaxed);
        bool prefix_same = db->ret_loaded_off <= pos &&
                           (db->ret_loaded_off == 0 || xxh64(buf, db->ret_loaded_off, 0) == db->ret_loaded_hash);
        bool has_new_all = last_all != SIZE_MAX && last_all >= db->ret_loaded_off;
        if (cur && prefix_same && pos == db->ret_loaded_off) {
            /* RETENTION is unchanged since the last load: keep the live table and ret_gen. */
        } else if (cur && prefix_same && pos > db->ret_loaded_off && !has_new_all) {
            /* Only per-series records were appended: apply in place (allocates only if capacity grows). */
            for (size_t q = (size_t)db->ret_loaded_off; rc == 0 && q < pos; q += RET_REC) {
                uint32_t series;
                int64_t limit;
                memcpy(&series, buf + q + 4, 4);
                memcpy(&limit, buf + q + 8, 8);
                if (series == RET_ALL_SERIES || series >= nser)
                    continue;
                if (limit < 0)
                    limit = 0;
                rc = ret_put_locked(db, series, limit);
            }
            if (rc == 0) {
                db->ret_loaded_off = pos;
                db->ret_loaded_hash = xxh64(buf, pos, 0);
            }
        } else {
            size_t start = last_all == SIZE_MAX ? 0 : last_all + RET_REC;
            uint32_t max_s = 0;
            bool any_s = false;
            for (size_t q = start; q < pos; q += RET_REC) {
                uint32_t series;
                memcpy(&series, buf + q + 4, 4);
                if (series == RET_ALL_SERIES || series >= nser)
                    continue;
                if (!any_s || series > max_s)
                    max_s = series;
                any_s = true;
            }
            uint64_t cap = 0;
            if (any_s) {
                cap = 1024;
                while (cap <= max_s)
                    cap *= 2;
            }
            ret_table *x = malloc(sizeof *x + cap * sizeof x->limit[0]);
            if (!x) {
                rc = TSDB_ERR_NOMEM;
            } else {
                x->cap = cap;
                x->older = cur;
                atomic_init(&x->def, def);
                for (uint64_t i = 0; i < cap; i++)
                    atomic_init(&x->limit[i], -1);
                bool any_pos = def > 0;
                for (size_t q = start; q < pos; q += RET_REC) {
                    uint32_t series;
                    int64_t limit;
                    memcpy(&series, buf + q + 4, 4);
                    memcpy(&limit, buf + q + 8, 8);
                    if (series == RET_ALL_SERIES || series >= nser)
                        continue;
                    if (limit < 0)
                        limit = 0;
                    atomic_init(&x->limit[series], limit);
                    if (limit > 0)
                        any_pos = true;
                }
                atomic_fetch_add(&db->ret_gen, 1);
                atomic_store_explicit(&db->ret_tab, x, memory_order_release);
                if (any_pos)
                    atomic_store(&db->has_retention, true);
                db->ret_loaded_off = pos;
                db->ret_loaded_hash = xxh64(buf, pos, 0);
            }
        }
    }
    if (writer) {
        db->ret_off = pos; /* a torn tail is cut by ret_cut_tail once the open's checks passed */
        db->ret_size = size;
    }
    pthread_mutex_unlock(&db->ret_lock);
    free(buf);
    return rc;
}

int ret_open(eng *db, bool read_only)
{
    pthread_mutex_init(&db->ret_lock, NULL);
    db->ret_fd = -1;
    return ret_load(db, !read_only);
}

int ret_reload(eng *db) { return ret_load(db, false); }

/* As SERIES's (series_cut_tail): only after the open's checks passed, so a refused open leaves the file as it was,
 * and logged only when something is cut. The next append would overwrite the tail anyway; cutting it keeps a reader
 * from ever seeing a torn record followed by a valid one. */
int ret_cut_tail(eng *db)
{
    if (db->ret_size <= db->ret_off)
        return 0;
    fprintf(stderr, "tsdb: %s: cutting a torn tail of %llu bytes at offset %llu\n", RET_FILE,
            (unsigned long long)(db->ret_size - db->ret_off), (unsigned long long)db->ret_off);
    int fd = openat(db->dirfd, RET_FILE, O_WRONLY | O_CLOEXEC);
    int rc = fd < 0 || ftruncate(fd, (off_t)db->ret_off) != 0 ? TSDB_ERR_IO : 0;
    if (fd >= 0)
        close(fd);
    if (rc == 0)
        db->ret_size = db->ret_off;
    return rc;
}

void ret_close(eng *db)
{
    if (db->ret_fd >= 0)
        close(db->ret_fd);
    db->ret_fd = -1;
    for (ret_table *t = atomic_load(&db->ret_tab), *o; t; t = o) {
        o = t->older;
        free(t);
    }
    atomic_store(&db->ret_tab, NULL);
    pthread_mutex_destroy(&db->ret_lock);
}

void ret_clock_init(eng *db)
{
    int64_t floor = 0;
    if (db->rp) { /* the replica's clock is the log's: the newest written_ms of its parts, then what it applies */
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < db->nparts; i++)
            floor = MAX(floor, db->parts[i]->written_ms);
        pthread_mutex_unlock(&db->lock);
        replica_now_advance(db, floor);
        atomic_store(&db->clock_floor, floor);
        return;
    }
    if (db->opt.clock_ms) { /* a test clock: part mtimes are on another time line */
        atomic_store(&db->clock_floor, floor);
        return;
    }
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        floor = MAX(floor, (int64_t)db->parts[i]->created * 1000);
    pthread_mutex_unlock(&db->lock);
    atomic_store(&db->clock_floor, floor);
}

int64_t eng_now_ms(eng *db)
{
    int64_t now;
    if (db->rp) { /* never the replica's own clock (design-cluster.md 5.4): the leader's, as the log carries it */
        now = replica_now_ms(db);
    } else if (db->opt.clock_ms) {
        now = db->opt.clock_ms(db->opt.clock_arg);
    } else {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        now = (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
    }
    int64_t floor = atomic_load(&db->clock_floor);
    while (now > floor && !atomic_compare_exchange_weak(&db->clock_floor, &floor, now)) {
    }
    return MAX(now, floor);
}

int64_t eng_retention(eng *db, uint32_t series)
{
    if (!atomic_load_explicit(&db->has_retention, memory_order_relaxed))
        return 0;
    ret_table *t = atomic_load_explicit(&db->ret_tab, memory_order_acquire);
    return ret_tab_limit(t, series);
}

int64_t eng_retention_default(eng *db)
{
    if (!atomic_load_explicit(&db->has_retention, memory_order_relaxed))
        return 0;
    ret_table *t = atomic_load_explicit(&db->ret_tab, memory_order_acquire);
    return t ? atomic_load_explicit(&t->def, memory_order_relaxed) : 0;
}

int64_t eng_cutoff_at(eng *db, uint32_t series, int64_t now)
{
    return ret_cutoff_val(eng_retention(db, series), now);
}

int64_t eng_cutoff(eng *db, uint32_t series)
{
    if (!atomic_load_explicit(&db->has_retention, memory_order_relaxed))
        return INT64_MIN;
    return eng_cutoff_at(db, series, eng_now_ms(db));
}

/* A leader's record at an offset this replica's file is already past (applied before a restart) must be the record
 * there: a wrong offset would otherwise skip it silently. A rare path (a replay), so it reads the file. */
static int ret_same_at(eng *db, uint64_t off, uint32_t series, int64_t limit_ms)
{
    int fd = openat(db->dirfd, RET_FILE, O_RDONLY | O_CLOEXEC);
    uint8_t rec[RET_REC];
    ssize_t r = -1;
    if (fd >= 0) {
        do
            r = pread(fd, rec, RET_REC, (off_t)off);
        while (r < 0 && errno == EINTR);
        close(fd);
    }
    if (r != RET_REC) {
        fprintf(stderr, "tsdb: %s: cannot read the RETENTION record at offset %" PRIu64 ": %s\n", db->dir, off,
                r < 0 ? strerror(errno) : "short read");
        return TSDB_ERR_IO;
    }
    uint32_t chk, s;
    int64_t lim;
    memcpy(&chk, rec, 4);
    memcpy(&s, rec + 4, 4);
    memcpy(&lim, rec + 8, 8);
    if (chk == rec_check(rec, off) && s == series && lim == limit_ms)
        return 0;
    fprintf(stderr, "tsdb: %s: the leader's RETENTION record at offset %" PRIu64 " (series %u, limit %" PRId64 " ms) is not "
                    "the one this replica holds there (series %u, limit %" PRId64 " ms): its history is not the leader's\n",
            db->dir, off, series, limit_ms, s, lim);
    return TSDB_ERR_CORRUPT;
}

/* The limit's record goes to RETENTION at ret_off. A replica (apply: the leader's RETENTION record, which names the
 * offset it has there): a record at an offset the file is past was applied before a restart, one beyond the end means
 * this replica lacks records the leader has. */
static int ret_set(eng *db, uint32_t series, int64_t limit_ms, bool apply, uint64_t record_off)
{
    if (limit_ms < 0 || (series != RET_ALL_SERIES && series >= eng_series_count(db)))
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc)
        return rc;
    pthread_mutex_lock(&db->ret_lock);
    /* again under the lock: the call this one waited for may have failed the engine (the directory fsync below), with
     * ret_fd open and the name RETENTION not durable; a record written after that would be found by the next open
     * although no call acknowledged it */
    if ((rc = eng_check(db)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
    }
    if (apply && eng_test_mutant != MUT_REPLICA_NO_POS /* planted: a replay appends again */ && record_off != db->ret_off) {
        pthread_mutex_unlock(&db->ret_lock);
        if (record_off > db->ret_off) {
            fprintf(stderr, "tsdb: %s: the leader's RETENTION record is at offset %" PRIu64 ", this replica's file ends at %" PRIu64
                            ": its history is not the leader's\n", db->dir, record_off, db->ret_off);
            return TSDB_ERR_CORRUPT;
        }
        return ret_same_at(db, record_off, series, limit_ms); /* applied before: the same record must be there */
    }
    if (db->ret_broken) {
        pthread_mutex_unlock(&db->ret_lock);
        return TSDB_ERR_IO;
    }
    /* A leader's RETENTION marker names the record's offset, so it is appended under ret_lock (ret_lock > the WAL writer
     * role), and the record goes to the file only once the marker is committed (design-cluster.md 5.4): a deposed
     * leader must not keep a record the new leader's file has something else at. */
    struct jr_ret_arg ra = {series, limit_ms, db->ret_off};
    if (!apply && (rc = jr_intent(db, JR_RETENTION, &ra)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
    }
    if (db->ret_fd < 0) {
        bool existed = faccessat(db->dirfd, RET_FILE, F_OK, 0) == 0;
        db->ret_fd = openat(db->dirfd, RET_FILE, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
        if (db->ret_fd < 0) {
            pthread_mutex_unlock(&db->ret_lock);
            return TSDB_ERR_IO;
        }
        /* The file's name must be durable before a record in it is acknowledged. The directory is shared with every
         * other group-committed fsync of the engine, and the kernel reports a failed one once: a raw fsync here could
         * take the report from another caller, or fail with nobody told (and the next call, finding ret_fd open,
         * would skip the fsync and call the name durable). eng_sync_dir fails the engine and orders the callers. */
        if (!existed && db->opt.fsync &&
            eng_sync_dir(db, "fsync of the directory after making RETENTION") != 0) {
            pthread_mutex_unlock(&db->ret_lock);
            return TSDB_ERR_IO;
        }
    }
    uint8_t rec[RET_REC];
    memcpy(rec + 4, &series, 4);
    memcpy(rec + 8, &limit_ms, 8);
    uint32_t c = rec_check(rec, db->ret_off);
    memcpy(rec, &c, 4);
    ssize_t w;
    do
        w = pwrite(db->ret_fd, rec, RET_REC, (off_t)db->ret_off);
    while (w < 0 && errno == EINTR);
    if (w != RET_REC || (db->opt.fsync && tsdb_fdatasync(db->ret_fd) != 0)) {
        db->ret_broken = true; /* the file may end in a torn record: append no more */
        pthread_mutex_unlock(&db->ret_lock);
        return TSDB_ERR_IO;
    }
    db->ret_off += RET_REC;
    /* One section (ret_lock > latest_rw > db->lock): the limit and, if it lowers the series' cutoff, the entries that
     * may name a row the old cutoff let a merge drop (design-latest.md 3.5). No lookup sees one without the other */
    lt_sec lsec;
    lt_begin(db, &lsec);
    pthread_mutex_lock(&db->lock);
    int64_t now = eng_now_ms(db);
    if (series == RET_ALL_SERIES) {
        ret_table *old_t = atomic_load_explicit(&db->ret_tab, memory_order_relaxed);
        uint32_t nser = eng_series_count(db);
        int64_t newc = ret_cutoff_val(limit_ms, now);
        bool lowered = false;
        if (old_t && nser > 0) {
            if (ret_cutoff_val(atomic_load_explicit(&old_t->def, memory_order_relaxed), now) > newc)
                lowered = true;
            else {
                uint64_t lim = old_t->cap < nser ? old_t->cap : nser;
                for (uint64_t i = 0; i < lim; i++) {
                    int64_t v = atomic_load_explicit(&old_t->limit[i], memory_order_relaxed);
                    if (v >= 0 && ret_cutoff_val(v, now) > newc) {
                        lowered = true;
                        break;
                    }
                }
            }
        }
        rc = ret_put_locked(db, RET_ALL_SERIES, limit_ms);
        if (rc == 0 && lowered)
            atomic_fetch_add(&db->ret_len_gen, 1); /* a merge in flight lists across it (merge_commit_locked) */
        pthread_mutex_unlock(&db->lock);
        if (rc == 0 && lowered) {
            for (uint32_t s = 0; s < nser; s++) {
                int64_t oldc = ret_cutoff_val(ret_tab_limit(old_t, s), now);
                if (newc < oldc)
                    lt_retention_lowered(db, &lsec, s, oldc);
            }
        }
    } else {
        int64_t oldc = eng_cutoff_at(db, series, now);
        rc = ret_put_locked(db, series, limit_ms);
        bool lowered = rc == 0 && eng_cutoff_at(db, series, now) < oldc;
        if (lowered)
            atomic_fetch_add(&db->ret_len_gen, 1); /* a merge in flight lists across it (merge_commit_locked) */
        pthread_mutex_unlock(&db->lock);
        if (lowered)
            lt_retention_lowered(db, &lsec, series, oldc);
    }
    lt_end(db, &lsec);
    if (rc == 0 && !apply)
        jr_commit(db, JR_RETENTION, &series);
    pthread_mutex_unlock(&db->ret_lock);
    if (rc == 0) {
        pthread_mutex_lock(&db->lock);
        pthread_cond_broadcast(&db->merge_cv); /* expired rows may be there to drop now */
        pthread_mutex_unlock(&db->lock);
        rc = manifest_publish(db); /* a new MANIFEST version: followers read RETENTION again */
    }
    return rc;
}

int eng_set_retention(eng *db, uint32_t series, int64_t limit_ms)
{
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    return ret_set(db, series, limit_ms, false, 0);
}

int eng_set_retention_all(eng *db, int64_t limit_ms)
{
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    return ret_set(db, RET_ALL_SERIES, limit_ms, false, 0);
}

int eng_retention_apply(eng *db, uint32_t series, int64_t limit_ms, uint64_t record_off)
{
    return ret_set(db, series, limit_ms, true, record_off);
}
