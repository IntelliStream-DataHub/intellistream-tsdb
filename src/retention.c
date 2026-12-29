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
 * already used: a clock stepped back does not bring expired rows back, within
 * a process and across opens. A clock stepped forward expires rows early, and
 * for good once a merge has dropped them.
 *
 * Across opens the floor is CLOCK, one file per engine directory in FNO's
 * scheme (fno.c): two slots on pages of their own, {magic, floor_ms,
 * generation, xxh64}; a store overwrites the older slot and fdatasyncs it, so a
 * power loss tears at most the newer one and the other holds the value before.
 * Nothing on the query path writes or syncs: the flusher (about once a second)
 * keeps CLOCK ahead of every now handed out (it stores max(floor, clock + lead)
 * once the clock comes within half the lead of what CLOCK holds, or the floor
 * passed it; the lead goes on the clock, never on a floor loaded from CLOCK, so
 * repeated crashes do not push now further ahead each time),
 * and a clean close stores the exact newest now (lower than the lead value,
 * which is allowed: nothing used more; the close reads no clock). The flusher
 * reads the clock itself, so an idle writer's CLOCK follows it as well, and a
 * writer's open stores the lead at once. The open takes the largest of CLOCK and
 * the newest part's mtime (a merge that dropped rows wrote its part after it
 * read the clock). A writer never hands out a now past what CLOCK holds
 * durably (eng_now_ms clamps to clk_durable: one relaxed load, no syscall), so
 * after any restart now is at least every now used before, whatever the clock
 * did and however long a flusher round or a store took: while CLOCK lags (a
 * step forward of more than half the lead, a slow flush, a store that failed)
 * now waits for it, and rows expire that much later, never earlier than shown.
 * A failed store is therefore not fatal: it is logged, the slot it tore is the
 * older one (the newer still holds clk_durable), and now stops at clk_durable
 * until a store succeeds (a full copy-on-write pool must not stop a volume that
 * only serves reads). The clamp is on for the wall clock; under a test clock
 * (clock_ms, tests that jump the clock by days and query at once) it is off
 * unless ret_clock_clamp_test is set, and the promise there is the weaker one:
 * at least every now used, unless the clock moved forward by more than half the
 * lead between two flusher rounds. The price: after a crash, now may run
 * up to the lead ahead of the wall clock until the clock catches up (rows
 * expire up to 10 s early). A replica's now is the leader's, from the log
 * (design-cluster.md 5.4): it stores its floor exactly, at most every half
 * lead of log time (a lead would put its cutoffs ahead of the leader's), and
 * its replay advances now again from the records it applies. Its slots are
 * flagged as log time (CLK_F_LOG), and a replica takes no CLOCK a writer stored:
 * a deposed leader's lead is no log time (it starts from its parts and its log,
 * as before CLOCK). CLOCK is read in ret_open, before the open's recovery
 * writes anything. A tick's slot that holds clock + lead is flagged CLK_F_LEAD:
 * a reader (a follower beside a live writer) takes the lead off, so its cutoffs
 * never run ahead of the writer's (a close that finds such a slot stores the
 * exact now over it). A slot stored under a test clock (tsdb_options.clock_ms) is
 * flagged CLK_F_TEST: the two time lines do not compare (as part mtimes and a
 * test clock do not), so an open on the other one takes no floor from it.
 * A writer's first open makes CLOCK (temporary, fsync, rename, directory
 * fsync). Read-only opens and followers read it when it is there and never
 * write it. One bad slot is a torn store; both bad fail the open (damage), as
 * does a slot of another version. A retried store rewrites the whole slot
 * (the page is dirtied again), so a sync that failed before proves nothing
 * about it and nothing relies on it. An older binary ignores the file and keeps the
 * old per-process floor (no format change).
 */
#include <inttypes.h>

#include "internal.h"
#include "ondisk.h"
#include "shlock.h"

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
    if (eng_test_fails(db, TF_RETENTION_TABLE))
        return TSDB_ERR_NOMEM;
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
    if ((writer && db->opt.fsync && ondisk_file(fd, RET_FILE) != 0) || fstat(fd, &st) != 0) {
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

static int clk_load(eng *db, bool writer);

int ret_open(eng *db, bool read_only)
{
    pthread_mutex_init(&db->ret_lock, NULL);
    db->ret_fd = -1;
    db->clk_fd = -1;
    db->clk_ready = 0;
    int rc = ret_load(db, !read_only);
    return rc ? rc : clk_load(db, !read_only);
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
    if (db->clk_fd >= 0)
        close(db->clk_fd);
    db->clk_fd = -1;
    for (ret_table *t = atomic_load(&db->ret_tab), *o; t; t = o) {
        o = t->older;
        free(t);
    }
    atomic_store(&db->ret_tab, NULL);
    pthread_mutex_destroy(&db->ret_lock);
}

#define CLK_FILE "CLOCK"
#define CLK_PAGE RET_CLOCK_PAGE
#define CLK_VERSION 1u
#define CLK_MAGIC 0x314b4c4342445354ull /* "TSDBCLK1" little endian */
#define RET_CLOCK_LEAD_MS 10000

typedef struct clk_slot {
    uint64_t magic;
    int64_t floor;
    uint64_t gen, flags, hash;
    int64_t exact;      /* valid when flags & CLK_F_EXACT: exact newest now handed out (RO/follower bound) */
    uint64_t exact_hash; /* xxh64 over bytes 0..offsetof(exact_hash) when flags & CLK_F_EXACT */
} clk_slot;

static void clk_fill(uint8_t *page, int64_t floor, int64_t exact, uint64_t gen, uint64_t flags)
{
    clk_slot c = {CLK_MAGIC, floor, gen, flags | CLK_F_EXACT, 0, exact, 0};
    c.hash = xxh64(&c, offsetof(clk_slot, hash), 0);
    c.exact_hash = xxh64(&c, offsetof(clk_slot, exact_hash), 0);
    memset(page, 0, CLK_PAGE);
    memcpy(page, &c, sizeof c);
}

/* 1: valid, 0: bad, -1: a slot of another version (*ver gets it). The magic is looked at before the hash: another
 * version's slot may hash another layout, and it must be refused as that, never taken for a torn store. */
static int clk_parse(const uint8_t *page, int64_t *floor, int64_t *exact, uint64_t *gen, uint64_t *flags,
                     unsigned *ver)
{
    clk_slot c;
    memcpy(&c, page, sizeof c);
    if (c.magic != CLK_MAGIC) {
        if (memcmp(page, "TSDBCLK", 7) != 0 || page[7] < '0' || page[7] > '9')
            return 0;
        *ver = (unsigned)(page[7] - '0');
        return -1;
    }
    if (c.hash != xxh64(&c, offsetof(clk_slot, hash), 0))
        return 0;
    if (c.flags & CLK_F_EXACT) {
        if (c.exact_hash != xxh64(&c, offsetof(clk_slot, exact_hash), 0))
            return 0;
        *exact = c.exact;
    } else {
        *exact = INT64_MIN;
    }
    *floor = c.floor;
    *gen = c.gen;
    *flags = c.flags;
    return 1;
}

static uint64_t clk_flags(eng *db) { return (db->clk_log ? CLK_F_LOG : 0) | (db->opt.clock_ms ? CLK_F_TEST : 0); }

/* Makes CLOCK with both slots at `floor`, durable with its name. */
static int clk_create(eng *db, int64_t floor)
{
    int fd = openat(db->dirfd, CLK_FILE ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    uint8_t *pages = calloc(2, CLK_PAGE);
    if (!pages) {
        close(fd);
        unlinkat(db->dirfd, CLK_FILE ".tmp", 0);
        return TSDB_ERR_NOMEM;
    }
    clk_fill(pages, floor, floor, 1, clk_flags(db));
    clk_fill(pages + CLK_PAGE, floor, floor, 0, clk_flags(db));
    bool ok = pwrite(fd, pages, 2 * CLK_PAGE, 0) == 2 * CLK_PAGE && (!db->opt.fsync || tsdb_fsync(fd) == 0);
    free(pages);
    close(fd);
    if (!ok || renameat(db->dirfd, CLK_FILE ".tmp", db->dirfd, CLK_FILE) != 0) {
        unlinkat(db->dirfd, CLK_FILE ".tmp", 0); /* nothing relies on it: the next open makes it again */
        return TSDB_ERR_IO;
    }
    if (db->opt.fsync && eng_sync_dir(db, "CLOCK creation") != 0)
        return TSDB_ERR_IO;
    db->clk_fd = openat(db->dirfd, CLK_FILE, O_RDWR | O_CLOEXEC);
    if (db->clk_fd < 0)
        return TSDB_ERR_IO;
    db->clk_slot = 0;
    db->clk_gen = 1;
    atomic_store(&db->clk_durable, floor);
    return 0;
}

/* Reads CLOCK into db->clk_saved (INT64_MIN: no file), at ret_open: before the open's recovery writes anything, so a
 * damaged CLOCK or one of another version refuses the open with the directory as it was. A writer keeps it open. */
static int clk_load(eng *db, bool writer)
{
    db->clk_saved = INT64_MIN;
    db->clk_saved_exact = INT64_MIN;
    db->clk_saved_flags = 0;
    int fd = openat(db->dirfd, CLK_FILE, (writer ? O_RDWR : O_RDONLY) | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    if (writer && db->opt.fsync && ondisk_file(fd, CLK_FILE) != 0) { /* the next store overwrites the other slot */
        close(fd);
        return TSDB_ERR_IO;
    }
    uint8_t pages[2 * CLK_PAGE];
    size_t got = 0;
    while (got < sizeof pages) {
        ssize_t r = pread(fd, pages + got, sizeof pages - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            close(fd);
            return TSDB_ERR_IO; /* a read error is never the end of the file */
        }
        if (r == 0)
            break;
        got += (size_t)r;
    }
    memset(pages + got, 0, sizeof pages - got); /* a short file: the slots it lacks are bad */
    int64_t f[2] = {0, 0}, ex[2] = {INT64_MIN, INT64_MIN};
    uint64_t g[2] = {0, 0}, fl[2] = {0, 0};
    unsigned ver = 0;
    int ok[2] = {clk_parse(pages, &f[0], &ex[0], &g[0], &fl[0], &ver),
                 clk_parse(pages + CLK_PAGE, &f[1], &ex[1], &g[1], &fl[1], &ver)};
    if (ok[0] < 0 || ok[1] < 0) {
        close(fd);
        fprintf(stderr, "tsdb: %s/%s: version %u, this build reads %u\n", db->dir, CLK_FILE, ver, CLK_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    if (!ok[0] && !ok[1]) {
        close(fd);
        fprintf(stderr, "tsdb: %s/%s has no valid slot: the floor of the retention clock is lost, the open fails "
                        "(remove the file only if the clock was never set back: expired rows may come back)\n",
                db->dir, CLK_FILE);
        return TSDB_ERR_CORRUPT;
    }
    int best = !ok[0] || (ok[1] && g[1] > g[0]) ? 1 : 0;
    if (!(ok[0] && ok[1]))
        fprintf(stderr, "tsdb: %s/%s: one slot torn, the other holds %" PRId64 "\n", db->dir, CLK_FILE, f[best]);
    db->clk_saved = f[best];
    db->clk_saved_exact = ex[best];
    db->clk_saved_flags = fl[best];
    if (writer) {
        db->clk_fd = fd;
        db->clk_slot = best;
        db->clk_gen = g[best];
        atomic_store(&db->clk_durable, f[best]);
        db->clk_durable_flags = fl[best];
    } else {
        close(fd);
    }
    return 0;
}

int ret_clock_clamp_test;
_Atomic int ret_clock_test_hold;
_Atomic int ret_clock_test_fail;
_Atomic int ret_clock_test_failed;

int ret_clock_init(eng *db)
{
    int64_t floor = 0;
    bool writer = !db->opt.read_only;
    int64_t saved = db->clk_saved;
    if (eng_test_mutant == MUT_CLOCK_NOLOAD) /* planted: the floor of the last open is not read */
        saved = INT64_MIN;
    if (db->rp) { /* the replica's clock is the log's: the newest written_ms of its parts, then what it applies */
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < db->nparts; i++)
            floor = MAX(floor, db->parts[i]->written_ms);
        pthread_mutex_unlock(&db->lock);
        floor = MAX(floor, replica_now_ms(db)); /* what the open's replay applied */
    } else if (!db->opt.clock_ms) { /* a test clock: part mtimes are on another time line */
        pthread_mutex_lock(&db->lock);
        for (size_t i = 0; i < db->nparts; i++)
            floor = MAX(floor, (int64_t)db->parts[i]->created * 1000);
        pthread_mutex_unlock(&db->lock);
    }
    db->clk_log = db->rp != NULL; /* before any store: clk_flags reads it, the close too (db->rp is gone then) */
    uint64_t sf = db->clk_saved_flags;
    /* A replica takes no CLOCK a writer stored (a deposed leader's lead, a single server's clock: not log time), and
     * nobody takes one stored on another time line (a test clock's against the wall clock's, either way round). Its
     * value is then no store of ours either: the first tick or close stores over it. */
    if (db->clk_saved != INT64_MIN &&
        ((db->rp && !(sf & CLK_F_LOG)) || ((sf & CLK_F_TEST) != 0) != (db->opt.clock_ms != NULL))) {
        saved = INT64_MIN;
        atomic_store(&db->clk_durable, INT64_MIN);
    } else if (saved != INT64_MIN && !writer && (sf & CLK_F_LEAD)) {
        /* A reader (a follower beside a live writer, or a read-only open after a crash) takes the higher of the
         * slot's exact newest now (if present) and value - lead so it neither runs ahead of a live writer nor steps
         * back below an exact floor recorded before a clock step-back. */
        int64_t lead_off = saved > INT64_MIN + RET_CLOCK_LEAD_MS ? saved - RET_CLOCK_LEAD_MS : INT64_MIN;
        saved = (sf & CLK_F_EXACT) && eng_test_mutant != MUT_CLOCK_NOEXACT ? MAX(db->clk_saved_exact, lead_off)
                                                                           : lead_off;
    } else if (saved != INT64_MIN && writer && !db->rp && (sf & CLK_F_LOG) && saved > 0) {
        /* Cluster failover (F4): a promoted replica's CLOCK holds the last committed MK_NOW bound (log time). The old
         * leader clamped its now to that bound, so promotion takes it directly (zero drift across rapid failovers) and
         * primes lead_now_committed until this leader's own first MK_NOW commits. */
        db->lead_now_committed = saved;
    }
    floor = MAX(floor, saved);
    int rc;
    if (writer && db->clk_fd < 0 && (rc = clk_create(db, floor)) != 0)
        return rc;
    if (db->rp)
        replica_now_advance(db, floor);
    atomic_store(&db->clock_floor, floor);
    db->clk_ready = 1;
    if (!writer || db->clk_fd < 0)
        return 0;
    /* From here a writer's now waits for CLOCK (eng_now_ms). A tick that failed leaves now at the floor until one
     * succeeds: a full disk must not refuse the open of a volume that serves reads. */
    if (!db->clk_log && (!db->opt.clock_ms || ret_clock_clamp_test) &&
        eng_test_mutant != MUT_CLOCK_NOCLAMP) /* planted: no clamp; a replica's now is log time, never clamped */
        atomic_store(&db->clk_clamp, true);
    (void)ret_clock_tick(db); /* a writer's lead from the start, not from the flusher's first round */
    return 0;
}

/* CLOCK holds `v` once this returns 0 (never lowered by a tick; a close may lower it to the exact newest now). */
static int clk_store(eng *db, int64_t v, int64_t exact, uint64_t flags, const char *what)
{
    if (db->clk_fd < 0 || eng_check(db) != 0)
        return 0;
    uint8_t page[CLK_PAGE];
    int target = 1 - db->clk_slot; /* the older generation */
    clk_fill(page, v, exact, db->clk_gen + 1, clk_flags(db) | flags);
    errno = 0;
    ssize_t w = atomic_load(&ret_clock_test_fail) ? (errno = ENOSPC, -1)
                                                  : pwrite(db->clk_fd, page, CLK_PAGE, (off_t)target * CLK_PAGE);
    int err = w == CLK_PAGE ? 0 : (w >= 0 ? ENOSPC : errno);
    if (err == 0 && db->opt.fsync && eng_test_mutant != MUT_CLOCK_NOSYNC && /* planted: a store never synced */
        tsdb_fdatasync(db->clk_fd) != 0)
        err = errno ? errno : EIO;
    if (err) { /* not fatal: the newer slot still holds clk_durable, and a writer's now waits for it (eng_now_ms) */
        if (eng_test_mutant == MUT_CLOCK_FATAL) /* planted: fail-stop, as before the clamp */
            eng_fail(db, what, err);
        if (!db->clk_failing) /* clk_durable is INT64_MIN after an open that set a CLOCK of another time line aside */
            fprintf(stderr, "tsdb: %s: %s failed (%s): retention \"now\" stays at %" PRId64 " until a store succeeds\n",
                    db->dir, what, strerror(err),
                    MAX((int64_t)atomic_load(&db->clk_durable), (int64_t)atomic_load(&db->clock_floor)));
        db->clk_failing = 1;
        atomic_fetch_add(&ret_clock_test_failed, 1); /* last: a test that sees it sees the planted eng_fail too */
        return TSDB_ERR_IO;
    }
    if (db->clk_failing)
        fprintf(stderr, "tsdb: %s: %s succeeded again\n", db->dir, what);
    db->clk_failing = 0;
    db->clk_slot = target;
    db->clk_gen++;
    atomic_store(&db->clk_durable, v);
    db->clk_durable_flags = clk_flags(db) | flags;
    atomic_fetch_add_explicit(&db->st_clk_syncs, 1, memory_order_release);
    return 0;
}

int ret_clock_tick(eng *db)
{
    if (db->clk_fd < 0 || !db->clk_ready || atomic_load(&ret_clock_test_hold))
        return 0;
    int64_t durable = atomic_load(&db->clk_durable);
    if (db->clk_log) { /* a replica: its now moves with what it applies (MK_NOW), at most every half lead of log time */
        int64_t floor = MAX(atomic_load(&db->clock_floor), replica_now_ms(db));
        if (floor <= durable || (durable <= INT64_MAX - RET_CLOCK_LEAD_MS / 2 && floor < durable + RET_CLOCK_LEAD_MS / 2))
            return 0;
        return clk_store(db, floor, floor, 0, "CLOCK write");
    }
    /* A writer: the clock is read here, not only taken from what queries used: an idle writer's floor would otherwise
     * stand still while the clock runs, and the first query after the pause could hand out a now far past CLOCK. The
     * lead is put on the clock, never on the floor: after a crash the floor is the lead the last tick stored, and a
     * lead on top of it at every open would move now ahead by another lead per crash (agy review). */
    int64_t raw = db->opt.clock_ms ? db->opt.clock_ms(db->opt.clock_arg) : eng_wall_ms();
    /* Every now handed out so far. Not eng_now_ms: that would raise the floor to the clock before the store, past
     * what CLOCK holds if the store then fails. */
    int64_t floor = atomic_load(&db->clock_floor);
    if (raw > INT64_MAX - RET_CLOCK_LEAD_MS || floor > INT64_MAX - RET_CLOCK_LEAD_MS)
        return 0;
    /* still half a lead of room (planted noheadroom: only once the clock has reached CLOCK) */
    if (floor <= durable && raw + (eng_test_mutant == MUT_CLOCK_NOHEADROOM ? 0 : RET_CLOCK_LEAD_MS / 2) <= durable) {
        (void)eng_now_ms(db); /* the idle floor follows the clock (below) */
        return 0;
    }
    int64_t v = eng_test_mutant == MUT_CLOCK_LEADONFLOOR ? MAX(floor, raw) + RET_CLOCK_LEAD_MS /* planted */
                                                         : MAX(floor, raw + RET_CLOCK_LEAD_MS); /* lead on the clock */
    if (atomic_load(&ret_clock_test_hold)) /* again here: a round that read the clock after the hold was set */
        return 0;
    int rc = clk_store(db, v, floor, v > floor ? CLK_F_LEAD : 0, "CLOCK write");
    /* An idle writer's floor follows the clock as far as CLOCK holds it (clamped), so a clean close stores the clock
     * the volume ran to, not the last now a query happened to read. Not after a failed store: an unclamped (test
     * clock) writer's floor would pass CLOCK with no query having read it. */
    if (rc == 0)
        (void)eng_now_ms(db);
    return rc;
}

int ret_clock_close(eng *db, int64_t log_now)
{
    /* An open refused before ret_clock_init (damage found by the WAL's or SERIES's checks) has no floor: storing
     * one would write CLOCK in a directory the refusal promises to leave byte for byte (test_damage). */
    if (db->clk_fd < 0 || !db->clk_ready)
        return 0;
    /* Every thread that reads the clock is joined: the floor is the newest now handed out. The clock is not read
     * again: nothing used a later now. A replica's now was read (with its floor) before wal_close freed its state;
     * what ran after that (graveyard_purge) read the wall clock into clock_floor, which is no log time. */
    int64_t now = db->clk_log ? log_now : atomic_load(&db->clock_floor);
    if (eng_test_mutant == MUT_CLOCK_LOWER) /* planted: the raw clock, below a floor a query already used */
        now = db->opt.clock_ms ? db->opt.clock_ms(db->opt.clock_arg) : eng_wall_ms();
    if (now == atomic_load(&db->clk_durable) && !(db->clk_durable_flags & CLK_F_LEAD)) /* a reader takes a lead off */
        return 0;
    return clk_store(db, now, now, 0, "CLOCK write at close");
}

int64_t eng_now_ms_for_marker(eng *db)
{
    int64_t raw;
    if (db->rp) {
        raw = replica_now_ms(db);
    } else if (db->opt.clock_ms) {
        raw = db->opt.clock_ms(db->opt.clock_arg);
    } else {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        raw = (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
    }
    int64_t floor = atomic_load(&db->clock_floor);
    /* Cluster failover (F4): MK_NOW carries the bound the leader may hand out up to (margin on raw clock, never on
     * floor, so rapid failovers never drift ahead of wall time — same rule as RET_CLOCK_LEAD_MS in ret_clock_tick). */
    int64_t now;
    if (eng_test_mutant == MUT_CLOCK_FAILOVERDRIFT) { /* planted: margin on floor, drifts on every failover */
        int64_t base = MAX(floor, raw);
        now = base <= INT64_MAX - RET_CLOCK_FAILOVER_MARGIN_MS ? base + RET_CLOCK_FAILOVER_MARGIN_MS : INT64_MAX;
    } else {
        int64_t raw_m = raw <= INT64_MAX - RET_CLOCK_FAILOVER_MARGIN_MS ? raw + RET_CLOCK_FAILOVER_MARGIN_MS : INT64_MAX;
        now = MAX(floor, raw_m);
    }
    if (atomic_load_explicit(&db->clk_clamp, memory_order_relaxed)) {
        int64_t d = atomic_load_explicit(&db->clk_durable, memory_order_relaxed);
        if (now > d)
            now = d;
    }
    return MAX(now, floor);
}

void ret_clock_set_leader_bound(eng *db, bool on)
{
    pthread_mutex_lock(&db->lead_mu);
    if (!on || eng_test_mutant == MUT_CLOCK_NOFAILOVERCLAMP) {
        atomic_store_explicit(&db->clk_now_bound, INT64_MAX, memory_order_relaxed);
    } else if (db->lead_now_committed != INT64_MIN) {
        atomic_store_explicit(&db->clk_now_bound, db->lead_now_committed, memory_order_relaxed);
    }
    pthread_mutex_unlock(&db->lead_mu);
}

int ret_clock_encode_snapshot(eng *db, uint8_t buf[2 * RET_CLOCK_PAGE], bool *have_out)
{
    *have_out = false;
    int64_t v = db->rp ? MAX(atomic_load(&db->clock_floor), replica_now_ms(db)) : atomic_load(&db->clock_floor);
    if (v <= 0 && db->clk_fd < 0 && db->clk_saved == INT64_MIN)
        return 0;
    uint64_t fl = (db->opt.clock_ms ? CLK_F_TEST : 0);
    clk_fill(buf, v, v, 1, fl);
    clk_fill(buf + CLK_PAGE, v, v, 0, fl);
    *have_out = true;
    return 0;
}

int ret_clock_read_at(int dfd, int64_t *floor_out, uint64_t *flags_out, bool *found_out)
{
    *floor_out = INT64_MIN;
    *flags_out = 0;
    *found_out = false;
    int fd = openat(dfd, CLK_FILE, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0)
        return errno == ENOENT ? 0 : (errno == ELOOP ? TSDB_ERR_CORRUPT : TSDB_ERR_IO);
    uint8_t pages[2 * CLK_PAGE];
    size_t got = 0;
    while (got < sizeof pages) {
        ssize_t r = pread(fd, pages + got, sizeof pages - got, (off_t)got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
        if (r == 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    memset(pages + got, 0, sizeof pages - got);
    int64_t f[2] = {0, 0}, ex[2] = {INT64_MIN, INT64_MIN};
    uint64_t g[2] = {0, 0}, fl[2] = {0, 0};
    unsigned ver = 0;
    int ok[2] = {clk_parse(pages, &f[0], &ex[0], &g[0], &fl[0], &ver),
                 clk_parse(pages + CLK_PAGE, &f[1], &ex[1], &g[1], &fl[1], &ver)};
    if (ok[0] < 0 || ok[1] < 0) {
        fprintf(stderr, "tsdb: %s: version %u, this build reads %u\n", CLK_FILE, ver, CLK_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    if (!ok[0] && !ok[1])
        return TSDB_ERR_CORRUPT;
    int best = !ok[0] || (ok[1] && g[1] > g[0]) ? 1 : 0;
    *floor_out = f[best];
    *flags_out = fl[best];
    *found_out = true;
    return 0;
}

int ret_clock_write_at(int dfd, int64_t floor, uint64_t flags, bool sync)
{
    int fd = openat(dfd, CLK_FILE ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    uint8_t *pages = calloc(2, CLK_PAGE);
    if (!pages) {
        close(fd);
        unlinkat(dfd, CLK_FILE ".tmp", 0);
        return TSDB_ERR_NOMEM;
    }
    flags &= ~CLK_F_LEAD;
    clk_fill(pages, floor, floor, 1, flags);
    clk_fill(pages + CLK_PAGE, floor, floor, 0, flags);
    bool ok = pwrite(fd, pages, 2 * CLK_PAGE, 0) == 2 * CLK_PAGE && (!sync || tsdb_fsync(fd) == 0);
    free(pages);
    close(fd);
    if (!ok || renameat(dfd, CLK_FILE ".tmp", dfd, CLK_FILE) != 0) {
        unlinkat(dfd, CLK_FILE ".tmp", 0);
        return TSDB_ERR_IO;
    }
    if (sync && tsdb_fsync(dfd) != 0)
        return TSDB_ERR_IO;
    return 0;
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
    /* A writer hands out no now that CLOCK does not hold yet (retention.c header): a crash then cannot take it back.
     * The flusher keeps CLOCK half a lead ahead, so this bites only after a step forward, a slow round or a failed
     * store, and then now waits (rows expire later). Never a replica (its now is log time) or a reader. */
    if (atomic_load_explicit(&db->clk_clamp, memory_order_relaxed)) {
        int64_t d = atomic_load_explicit(&db->clk_durable, memory_order_relaxed);
        if (now > d)
            now = d;
    }
    /* Cluster failover (F4): a leader with MK_NOW on hands out no now past last committed MK_NOW + margin. */
    if (!db->rp) {
        int64_t nb = atomic_load_explicit(&db->clk_now_bound, memory_order_relaxed);
        if (now > nb)
            now = nb;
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

/* RETENTION open for appending, its name durable (ret_lock held). */
static int ret_open_locked(eng *db)
{
    if (db->ret_fd >= 0)
        return 0;
    bool existed = faccessat(db->dirfd, RET_FILE, F_OK, 0) == 0;
    int fd = openat(db->dirfd, RET_FILE, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    if (atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL) {
        int lrc = shlock_ofd_lock_fd(fd);
        if (lrc != 0) {
            close(fd);
            return lrc;
        }
    }
    db->ret_fd = fd;
    /* The file's name must be durable before a record in it is acknowledged. The directory is shared with every
     * other group-committed fsync of the engine, and the kernel reports a failed one once: a raw fsync here could
     * take the report from another caller, or fail with nobody told (and the next call, finding ret_fd open,
     * would skip the fsync and call the name durable). eng_sync_dir fails the engine and orders the callers. */
    if (!existed && db->opt.fsync && eng_sync_dir(db, "fsync of the directory after making RETENTION") != 0)
        return TSDB_ERR_IO;
    return 0;
}

/* The limit's record goes to RETENTION at ret_off. A replica (apply: the leader's RETENTION record, which names the
 * offset it has there): a record at an offset the file is past was applied before a restart, one beyond the end means
 * this replica lacks records the leader has. */
static int ret_set_locked(eng *db, uint32_t series, int64_t limit_ms, bool apply, uint64_t record_off, bool feed)
{
    int rc;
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
    /* RETENTION is open before the limit's marker goes out: a file that cannot be opened (no descriptor left) is then a
     * plain refusal. Opened after the marker, it left the replicas with a limit the leader did not have, and the
     * leader's next limit named the same offset: every replica found another record there and stopped (Specular D-20;
     * mutant preparelate). A file made here and left empty by a refused marker is the same as none. */
    const bool late = eng_test_mutant == MUT_LEADER_PREPARE_LATE;
    if (!late && (rc = ret_open_locked(db)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
    }
    /* A leader's RETENTION marker names the record's offset, so it is appended under ret_lock (ret_lock > the WAL writer
     * role), and the record goes to the file only once the marker is committed (design-cluster.md 5.4): a deposed
     * leader must not keep a record the new leader's file has something else at. */
    struct jr_ret_arg ra = {series, limit_ms, db->ret_off};
    if (!apply && (rc = jr_intent(db, JR_RETENTION, &ra)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
    }
    if (feed && (rc = feed_retention_marker(db, series, limit_ms, db->ret_off)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
    }
    if (late && (rc = ret_open_locked(db)) != 0) {
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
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
        if (feed)
            eng_fail(db, "writing RETENTION after a limit's marker", w == RET_REC ? errno : ENOSPC);
        rc = apply ? TSDB_ERR_IO : leader_marked(db, TSDB_ERR_IO, "writing RETENTION after a limit's committed marker");
        pthread_mutex_unlock(&db->ret_lock);
        return rc;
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
    if (rc != 0) {
        /* The record is durable and the limit is not in force (no memory for the table): the next open would find it, so
         * the call may not be answered as refused and the engine may not go on beside its own file, as with LOSSY. */
        db->ret_broken = true;
        if (eng_test_mutant != MUT_LEADER_MARKED_GOES_ON)
            eng_fail(db, "putting a durable RETENTION record in force", ENOMEM);
        rc = apply ? TSDB_ERR_IO : leader_marked(db, TSDB_ERR_IO, "putting a durable RETENTION record in force");
    }
    if (rc == 0 && !apply)
        jr_commit(db, JR_RETENTION, &series);
    pthread_mutex_unlock(&db->ret_lock);
    return rc;
}

static int ret_set(eng *db, uint32_t series, int64_t limit_ms, bool apply, uint64_t record_off)
{
    if (limit_ms < 0 || (series != RET_ALL_SERIES && series >= eng_series_count(db)))
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc)
        return rc;
    /* With the change feed on a limit is logged before it is written, both under flush_lock (feedlog.c: the marker's
     * segment is one the next open reads until the record is there) */
    const bool frw = !apply && !eng_jr(db);
    bool feed = false;
    if (frw) {
        feed_rdlock(db);
        if ((feed = atomic_load(&db->feed_on)))
            pthread_mutex_lock(&db->flush_lock);
    }
    rc = ret_set_locked(db, series, limit_ms, apply, record_off, feed);
    if (feed)
        pthread_mutex_unlock(&db->flush_lock);
    if (frw)
        feed_rwunlock(db);
    if (rc == 0) {
        pthread_mutex_lock(&db->lock);
        pthread_cond_broadcast(&db->merge_cv); /* expired rows may be there to drop now */
        pthread_mutex_unlock(&db->lock);
        /* a new MANIFEST version: followers read RETENTION again. The limit is durable, in force and, on a leader,
         * committed by now, so nothing here may make the call look refused. */
        rc = leader_marked(db, manifest_publish_done(db), "publishing MANIFEST after a limit's committed marker");
    }
    return apply ? rc : leader_answer(db, rc);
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
