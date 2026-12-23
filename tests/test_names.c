/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The numbers in file names are used once: the block numbers of the parts (p<partition>_<block>_<block>_<level>.part) and
 * the numbers of the WAL segments (wal_<seq>.log). An open used to count them from the files it found, so once a drop had
 * taken the newest parts a restart went back, and new data got a name that others still knew for old data. FNO keeps a
 * durable floor for both now (src/fno.c). Tests:
 *  - reuse: whatever was removed before a clean close or a kill, the next open hands out higher numbers; a clean restart
 *    is exact (no gap) and an idle one takes no number;
 *  - edges: the first number past an exact floor, more parts than one store of the floor is good for, a segment that holds
 *    a marker alone and is closed cleanly, a store of the floor that fails (and that no other follows), and numbers at the
 *    limit of what FNO takes;
 *  - old: a directory whose FNO has no floors (0.13.0 and before wrote it): the first open stores what the file names on
 *    disk tell, the names of retired_ and settled_ files included, before a drop can take them, and what the change feed's
 *    marker of a drop tells; and those files stay until it did, also when that open is refused, or cut by a power loss at any
 *    step (first);
 *  - slots: which floors an open takes from which slot of FNO, the damaged ones and those without floors among them, which
 *    slot its store leaves alone, and that both have them afterwards;
 *  - torn: after a damaged slot the numbers skip ahead, and that is durable before the slot is overwritten; the other slot
 *    is one store behind, however long the session was;
 *  - refused: an open that fails leaves FNO as it was, and the files of retired parts;
 *  - followers: a reader that follows the directory never keeps the rows of a part, or of a segment, whose name was used
 *    again (what the reuse did: it went on answering with dropped rows, for good);
 *  - outage: a volume's reopen after a storage outage reports a part that the storage lost, also when the replay writes a
 *    part of the same day (it used to take the lost part's name, so that nothing seemed to be missing), and when the
 *    storage lost the newest state of FNO too; the segments go on from the engine's number as well;
 *  - power: power lost (crashfs) at every step of two processes that insert, flush and drop, an open that replays, and a
 *    close, each directory operation that is not durable lost in turn: no number is handed out twice.
 *
 *   ./build/test_names [scratch dir]
 *   ./build/test_names --mutant NAME [scratch dir]   a planted bug (the table in main): must fail
 *   ./build/test_names --child|--first DIR ACK       (internal: the processes the shim cuts)
 *   ./build/test_names --worker FIRST FD DIR         (internal: a sixth of the power cuts)
 */
#define _GNU_SOURCE
#include "internal.h"

#include "require.h"
#include "scratch.h"
#include "watchdog.h"

#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define DAY INT64_C(86400000)
#define ALL (100 * DAY) /* later than every row: a drop of everything */
#define BIG 300         /* rows of an insert that goes straight to a part (wal_max_batch_rows is 200) */
#define PAGE 4096

static int failures;
static const char *S;
static char SELF[PATH_MAX], SHIM[PATH_MAX + 32];

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                    \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static void fail(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void fail(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    vfprintf(stderr, fmt, ap);
    va_end(ap);
    failures++;
}

static int sh(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static int sh(const char *fmt, ...)
{
    char cmd[4 * PATH_MAX];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    return system(cmd);
}

/* The line of a case that found nothing. */
static void good(int before, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void good(int before, const char *fmt, ...)
{
    if (failures != before)
        return;
    va_list ap;
    va_start(ap, fmt);
    printf("  ");
    vprintf(fmt, ap);
    va_end(ap);
}

static void fresh(const char *name, char *dir, size_t cap)
{
    snprintf(dir, cap, "%s/%s", S, name);
    CHECK(sh("rm -rf '%s'; mkdir -p '%s'", dir, dir) == 0); /* crashfs wants its root to exist when it starts */
}

/* ------------------------------------------------------------ an engine */

static int no_fsync; /* a case of a thousand flushes that loses no power */
static tsdb_options options(int lifetime_s, bool follow)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.partition_classes = 0; /* one part per day */
    o.wal_max_batch_rows = 200;
    o.flush_interval_ms = 3600000;
    o.obsolete_part_lifetime_s = lifetime_s;
    o.fsync = !no_fsync;
    o.read_only = o.follow = follow;
    o.refresh_ms = 3600000; /* a follower: the test refreshes it */
    return o;
}

static eng *open_as(const char *dir, int lifetime_s, bool follow, int *rc_out)
{
    tsdb_options o = options(lifetime_s, follow);
    eng *db = NULL;
    int rc = eng_open(dir, &o, &db);
    if (rc_out)
        *rc_out = rc;
    else if (rc != 0)
        fail("%s: the open failed: %d\n", dir, rc);
    return rc == 0 ? db : NULL;
}

/* A writer whose drops leave no file behind (no follower is promised one): nothing but FNO can tell of the numbers. */
static eng *writer(const char *dir) { return open_as(dir, 0, false, NULL); }

/* What a kill leaves: nothing flushed, nothing stored, the lock free. The engine is never freed (a killed process frees
 * nothing either), and stays reachable for the leak checker. */
static eng *killed[64];
static size_t nkilled;
static void kill_eng(eng *db)
{
    if (!db)
        return;
    eng_halt(db);
    if (db->lockfd >= 0)
        close(db->lockfd);
    CHECK(nkilled < 64);
    if (nkilled < 64)
        killed[nkilled++] = db;
}

/* n rows of one series from t0 on, `step` apart: DAY gives BIG parts in one insert */
static int put_step(eng *db, int64_t t0, int64_t step, int n, float v)
{
    uint32_t s;
    int64_t ts[BIG];
    float val[BIG];
    for (int i = 0; i < n; i++)
        ts[i] = t0 + i * step, val[i] = v;
    int rc = eng_series_ex(db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &s);
    return rc ? rc : eng_insert_series(db, TSDB_FLOAT32, s, ts, val, (size_t)n);
}

static int put(eng *db, int64_t t0, int n, float v) { return put_step(db, t0, 1, n, v); }

typedef struct {
    size_t n;
    float lo, hi;
} seen;

static int seen_fn(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    (void)ts;
    seen *x = ctx;
    for (size_t i = 0; i < n; i++, x->n++) {
        float f = ((const float *)v)[i];
        x->lo = x->n == 0 || f < x->lo ? f : x->lo;
        x->hi = x->n == 0 || f > x->hi ? f : x->hi;
    }
    return 0;
}

static seen look(eng *db)
{
    seen x = {0, 0, 0};
    uint32_t s;
    CHECK(eng_series_lookup(db, "s", &s) == 0 &&
          eng_query_raw_ex(db, s, INT64_MIN + 1, INT64_MAX, false, 0, seen_fn, &x) == 0);
    return x;
}

typedef struct {
    uint64_t block, seq; /* the next block number, the number of the active segment */
} nums;

static nums nums_of(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    nums n = {atomic_load(&db->next_block), db->wal_seq};
    pthread_mutex_unlock(&db->buf_lock);
    return n;
}

/* The highest numbers that files have had: a part's block, and a segment that holds an acknowledged row. */
static void used_add(nums *u, eng *db, bool rows_in_wal)
{
    nums n = nums_of(db);
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        u->block = MAX(u->block, db->parts[i]->max_block);
    pthread_mutex_unlock(&db->lock);
    if (rows_in_wal)
        u->seq = MAX(u->seq, n.seq);
}

static void not_twice(eng *db, nums used, const char *what)
{
    if (!db)
        return;
    nums n = nums_of(db);
    if (n.block <= used.block || n.seq <= used.seq)
        fail("%s: HANDED OUT TWICE: the open goes on with block %" PRIu64 " and segment %" PRIu64 ", but files have had block "
             "%" PRIu64 " and segment %" PRIu64 "\n", what, n.block, n.seq, used.block, used.seq);
}

/* A record that is not a row: a drop marker. It has a log number, and a flush of it makes no part. */
static void marker_of(eng *db, uint64_t block)
{
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_DROP;
    m.u.drop = (mk_drop){.wm_gen = 1, .dropped_before = 5, .block = block, .partition = MK_NO_PARTITION};
    CHECK(wal_marker_mk(db, &m, NULL) == 0);
}

static void marker(eng *db) { marker_of(db, 9); }

/* Rows by both ways to a part, and in a segment, and then everything dropped: no file is left that has a number. */
static nums history(eng *db, float v)
{
    nums u = {0, 0};
    if (!db)
        return u;
    CHECK(put(db, DAY, BIG, v) == 0);
    CHECK(put(db, 2 * DAY, 10, v) == 0);
    used_add(&u, db, true);
    CHECK(eng_flush(db) == 0);
    used_add(&u, db, false);
    CHECK(eng_drop_before(db, ALL) == 0);
    CHECK(look(db).n == 0);
    return u;
}

/* ------------------------------------------------------------ FNO's bytes */

/* A slot with the floors `block` and `seq` (their generation is `xgen`), or without any when both are 0. */
static void slot(uint8_t *page, uint64_t next, uint64_t gen, uint64_t block, uint64_t seq, uint64_t xgen)
{
    fno_slot_page(page, next, gen);
    if (block || seq) { /* src/fno.c fno_ext: "TSDBFLR1", the floors, the generation, a checksum over the four */
        uint64_t x[5] = {0x31524c4642445354ull, block, seq, xgen, 0};
        x[4] = xxh64(x, 32, 0);
        memcpy(page + 32, x, sizeof x);
    }
}

static void fno_read_file(const char *dir, uint8_t pages[2 * PAGE])
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/FNO", dir);
    int fd = open(p, O_RDONLY);
    CHECK(fd >= 0 && pread(fd, pages, 2 * PAGE, 0) == 2 * PAGE);
    if (fd >= 0)
        close(fd);
}

static void fno_write_file(const char *dir, const uint8_t pages[2 * PAGE])
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/FNO", dir);
    int fd = open(p, O_WRONLY);
    CHECK(fd >= 0 && pwrite(fd, pages, 2 * PAGE, 0) == 2 * PAGE);
    if (fd >= 0)
        close(fd);
}

static uint64_t page_word(const uint8_t *page, size_t i)
{
    uint64_t w;
    memcpy(&w, page + 8 * i, 8);
    return w;
}

/* FNO as a release before the floors leaves it: both slots written by it. */
static void strip_floors(const char *dir)
{
    uint8_t pages[2 * PAGE];
    fno_read_file(dir, pages);
    for (int i = 0; i < 2; i++)
        memset(pages + i * PAGE + 32, 0, PAGE - 32);
    fno_write_file(dir, pages);
}

/* One bit of the number in a slot, and in the newest one. */
static void damage(const char *dir, int i)
{
    uint8_t pages[2 * PAGE];
    fno_read_file(dir, pages);
    pages[i * PAGE + 8] ^= 1;
    fno_write_file(dir, pages);
}

static void damage_newest(const char *dir)
{
    uint8_t pages[2 * PAGE];
    fno_read_file(dir, pages);
    damage(dir, page_word(pages + PAGE, 2) > page_word(pages, 2));
}

/* How many directory operations the shim found not durable when it cut the power: each is lost alone in a run of its own. */
static int undo_count(const char *file)
{
    int n = 1;
    FILE *f = fopen(file, "r");
    if (!f || fscanf(f, "%d", &n) != 1 || n < 1)
        n = 1;
    if (f)
        fclose(f);
    return n;
}

/* ------------------------------------------------------------ cases */

static void reuse_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    for (int kill = 0; kill < 2; kill++) {
        fresh("reuse", dir, sizeof dir);
        nums used = {0, 0};
        for (int round = 0; round < 3; round++) {
            eng *db = writer(dir);
            not_twice(db, used, kill ? "a drop of everything and a kill" : "a drop of everything and a clean close");
            nums u = history(db, (float)round);
            used = (nums){MAX(used.block, u.block), MAX(used.seq, u.seq)};
            if (kill)
                kill_eng(db);
            else
                CHECK(eng_close(db) == 0);
        }
        CHECK(used.block >= 6 && used.seq >= 3);
    }
    /* exact over clean restarts: the numbers go on where they were, and an open that writes nothing takes none */
    fresh("exact", dir, sizeof dir);
    eng *db = writer(dir);
    if (!db)
        return;
    CHECK(nums_of(db).block == 1 && nums_of(db).seq == 1);
    history(db, 1);
    nums end = nums_of(db);
    CHECK(end.block == 3 && end.seq == 2);
    CHECK(eng_close(db) == 0);
    for (int i = 0; i < 4 && (db = writer(dir)); i++) {
        nums n = nums_of(db);
        CHECK(n.block == end.block && n.seq == end.seq);
        CHECK(eng_close(db) == 0);
    }
    good(before_case, "reuse: numbers go on after a drop of everything, a clean close or a kill; clean restarts leave no gap\n");
}

static void edges_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    /* a clean close stores the exact next number: the very next part is one past the floor */
    fresh("edge-exact", dir, sizeof dir);
    eng *db = writer(dir);
    history(db, 1);
    CHECK(eng_close(db) == 0);
    if (!(db = writer(dir)))
        return;
    nums used = {0, 0};
    CHECK(put(db, DAY, BIG, 2) == 0);
    used_add(&used, db, false);
    CHECK(used.block == 3 && eng_drop_before(db, ALL) == 0);
    kill_eng(db);
    db = writer(dir);
    not_twice(db, used, "one part after a clean restart, a drop and a kill");
    CHECK(eng_close(db) == 0);
    /* more parts than a store of the floor is good for (FNO_BLOCK_LEAD, 4096, past the first insert), a file for each day */
    fresh("edge-lead", dir, sizeof dir);
    no_fsync = 1;
    if (!(db = writer(dir)))
        return;
    for (int i = 0; i < 16; i++)
        CHECK(put_step(db, i * BIG * DAY, DAY, BIG, 1) == 0);
    used = (nums){0, 0};
    used_add(&used, db, false);
    CHECK(used.block == 16 * BIG && eng_drop_before(db, 17 * BIG * DAY) == 0);
    kill_eng(db);
    db = writer(dir);
    no_fsync = 0;
    not_twice(db, used, "4800 parts, a drop and a kill");
    CHECK(eng_close(db) == 0);
    /* a segment without a row, but not without a record: its number is used, also when it goes at a clean close */
    fresh("edge-marker", dir, sizeof dir);
    if (!(db = writer(dir)))
        return;
    marker(db);
    used = (nums){0, nums_of(db).seq};
    CHECK(eng_close(db) == 0);
    db = writer(dir);
    not_twice(db, used, "a segment that held a marker alone, and a clean close");
    CHECK(eng_close(db) == 0);
    /* a drop's marker with a block number past the limit: none that the engine wrote, and nothing is counted from it */
    fresh("edge-marker-far", dir, sizeof dir);
    if (!(db = writer(dir)))
        return;
    const nums at = nums_of(db);
    CHECK(put(db, DAY, 10, 1) == 0 && at.block < 50);
    marker_of(db, 50); /* a good one beside it still counts */
    marker_of(db, UINT64_MAX);
    kill_eng(db);
    if (!(db = writer(dir)))
        return;
    /* (counted from 50, one more for each of the 12 numbers of the log, as no slot has floors; the replay's part has one) */
    CHECK(nums_of(db).block == 50 + 12 + 1);
    CHECK(eng_close(db) == 0);
    /* the floor cannot be stored (a full disk): no file gets the number, and the engine takes no more writes */
    fresh("edge-full", dir, sizeof dir);
    if (!(db = writer(dir)))
        return;
    int full = open("/dev/full", O_RDWR);
    if (full >= 0) { /* (Linux) */
        const int well = dup(db->fno_fd);
        CHECK(well >= 0 && dup2(full, db->fno_fd) >= 0);
        close(full);
        fprintf(stderr, "  (a failed write of FNO is logged next)\n");
        CHECK(put(db, DAY, BIG, 1) != 0 && eng_check(db) != 0);
        if (sh("test -z \"$(ls '%s' | grep '^p.*part$')\"", dir) != 0)
            fail("a part has a number whose floor could not be stored: HANDED OUT TWICE after a kill\n");
        /* and a thread that waited for that store does not try again, though the file could be written now: after a failed
         * sync the next one says nothing about the data (fail-stop) */
        uint8_t was[2 * PAGE], now[2 * PAGE];
        CHECK(dup2(well, db->fno_fd) >= 0 && close(well) == 0);
        fno_read_file(dir, was);
        uint64_t b;
        const int r1 = fno_require(db, atomic_load(&db->fno_durable) + 1, 0), r2 = block_take(db, 1u << 20, &b);
        fno_read_file(dir, now);
        if (r1 == 0 || r2 == 0 || memcmp(was, now, sizeof was) != 0)
            fail("a store of FNO after one that failed: STORED AFTER A FAILURE (%d, %d)\n", r1, r2);
    }
    kill_eng(db);
    db = writer(dir);
    CHECK(eng_close(db) == 0);
    /* numbers at the limit: the engine stops, and FNO keeps numbers that an open can take */
    fresh("edge-limit", dir, sizeof dir);
    if (!(db = writer(dir)))
        return;
    CHECK(eng_close(db) == 0);
    uint8_t pages[2 * PAGE];
    slot(pages, 1, 7, FNO_BOUND_MAX - 10, 9, 7);
    slot(pages + PAGE, 1, 6, FNO_BOUND_MAX - 20, 8, 6);
    fno_write_file(dir, pages);
    for (int i = 0; i < 3; i++) { /* both slots would be overwritten by now */
        int rc;
        if (!(db = open_as(dir, 0, false, &rc))) {
            fail("block numbers at the limit: NO OPEN ANY MORE: %d at open %d\n", rc, i);
            break;
        }
        CHECK(nums_of(db).block == FNO_BOUND_MAX - 10);
        CHECK(put(db, DAY, BIG, 1) != 0 && eng_check(db) != 0);
        kill_eng(db);
    }
    /* a damaged slot, and the numbers that the log would skip ahead to lie past the limit: no open, and FNO as it was */
    uint8_t after[2 * PAGE];
    slot(pages, FNO_BOUND_MAX - 10, 7, 9, 9, 7);
    slot(pages + PAGE, FNO_BOUND_MAX - 9, 8, 9, 9, 8);
    pages[PAGE + 8] ^= 1;
    fno_write_file(dir, pages);
    for (int i = 0; i < 2; i++) {
        int rc;
        db = open_as(dir, 0, false, &rc);
        CHECK(!db && rc == TSDB_ERR_IO);
        if (db)
            kill_eng(db);
        fno_read_file(dir, after);
        if (memcmp(pages, after, sizeof pages) != 0)
            fail("the log's numbers past the limit: FNO WRITTEN at open %d\n", i);
    }
    good(before_case, "edges: one part past an exact floor, past the lead of a store, a segment of a marker, a store that fails, "
         "the limit\n");
}

/* A drop by the older release with the change feed on, cut before the parts' numbers were anywhere but in its marker. The
 * first open reads the marker and puts its segment aside, where no later open looks; and it replays the rows after the drop,
 * whose parts must not get the numbers of dropped ones either. Rows in the memtable at the drop (ROWS_*) are flushed after
 * the marker got its number, to parts with the numbers behind it, and their segment is renamed fwal_ (ROWS_RENAMED), or
 * still has its wal_ name (ROWS_UNRENAMED: undone here, as a power cut does before the directory is synced). */
enum { NO_ROWS, ROWS_UNRENAMED, ROWS_RENAMED, FEED_RUNS };
static void old_feed_run(int how)
{
    static const char *const say[FEED_RUNS] = {"", " (rows in the memtable)", " (rows in the memtable, their segment renamed)"};
    char dir[PATH_MAX];
    fresh("old-feed", dir, sizeof dir);
    eng_test_no_floors = true;
    eng *db = writer(dir);
    if (!db)
        return;
    CHECK(eng_feed_enable(db, NULL) == 0 && put(db, DAY, BIG, 1) == 0 && put(db, 2 * DAY, BIG, 1) == 0);
    nums used = {0, 0};
    used_add(&used, db, false);
    CHECK(used.block == 2);
    for (int i = 3; how != NO_ROWS && i < 13; i++)
        CHECK(put(db, i * DAY, 10, 1) == 0);
    const uint64_t seq = nums_of(db).seq;
    CHECK(eng_drop_before(db, ALL) == 0);
    if (how != NO_ROWS)
        used.block = atomic_load(&db->next_block) - 1; /* the flush's parts, dropped with the others */
    CHECK(how == NO_ROWS || used.block == 12);
    CHECK(put(db, 19 * DAY, 1, 1) == 0); /* acknowledged after the drop, in the WAL only */
    kill_eng(db);
    eng_test_no_floors = false;
    if (how == ROWS_UNRENAMED)
        CHECK(sh("mv '%s/fwal_%016" PRIx64 ".log' '%s/wal_%016" PRIx64 ".log'", dir, seq, dir, seq) == 0);
    CHECK(sh("rm -f '%s'/f0*.part", dir) == 0); /* the feed's links would tell of the large inserts' parts */
    char what[160];
    if (!(db = writer(dir)))
        return;
    snprintf(what, sizeof what, "a drop's marker in the change feed, in a directory without floors%s", say[how]);
    not_twice(db, used, what);
    pthread_mutex_lock(&db->lock);
    CHECK(db->nparts > 0);
    for (size_t i = 0; i < db->nparts; i++)
        if (db->parts[i]->min_block <= used.block)
            fail("%s: HANDED OUT TWICE: the replay's part has block %" PRIu64 "\n", what, db->parts[i]->min_block);
    pthread_mutex_unlock(&db->lock);
    kill_eng(db);
    db = writer(dir);
    snprintf(what, sizeof what, "a drop's marker in the change feed, a first open and a kill%s", say[how]);
    not_twice(db, used, what);
    CHECK(eng_close(db) == 0);
}

static void old_feed(void)
{
    for (int how = 0; how < FEED_RUNS; how++)
        old_feed_run(how);
    /* closed cleanly, no open reads the marker: the names of the feed's links to the inserts' parts are left */
    char dir[PATH_MAX];
    fresh("old-links", dir, sizeof dir);
    eng_test_no_floors = true;
    eng *db = writer(dir);
    if (!db)
        return;
    CHECK(eng_feed_enable(db, NULL) == 0 && put(db, DAY, BIG, 1) == 0 && put(db, 2 * DAY, BIG, 1) == 0);
    nums used = {0, 0};
    used_add(&used, db, false);
    CHECK(used.block == 2 && eng_drop_before(db, ALL) == 0 && eng_close(db) == 0);
    eng_test_no_floors = false;
    CHECK(sh("ls '%s' | grep -q '^f0.*_2_2_0.part$' && ! ls '%s' | grep -q '^p.*_2_2_0.part$'", dir, dir) == 0);
    db = writer(dir);
    not_twice(db, used, "the change feed's links in a directory without floors");
    CHECK(eng_close(db) == 0);
}

static void old_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    /* the first open of a directory without floors, whose session only drops: a drop stores nothing itself */
    fresh("old-drop", dir, sizeof dir);
    eng *db = writer(dir);
    nums used = {0, 0};
    CHECK(db && put(db, DAY, BIG, 1) == 0 && put(db, 2 * DAY, 10, 1) == 0);
    if (!db)
        return;
    used_add(&used, db, true);
    CHECK(eng_close(db) == 0);
    strip_floors(dir);
    if (!(db = writer(dir)))
        return;
    used_add(&used, db, false);
    not_twice(db, used, "the first open of a directory without floors");
    CHECK(eng_drop_before(db, ALL) == 0);
    kill_eng(db);
    db = writer(dir);
    not_twice(db, used, "a directory without floors, whose first session only dropped");
    CHECK(eng_close(db) == 0);
    /* a drop by the older release: the names of its retired_ files, kept for followers, tell of the numbers */
    fresh("old-names", dir, sizeof dir);
    if (!(db = open_as(dir, 3600, false, NULL)))
        return;
    CHECK(put(db, DAY, BIG, 1) == 0 && put(db, 2 * DAY, BIG, 1) == 0);
    used = (nums){0, 0};
    used_add(&used, db, false);
    CHECK(used.block == 2 && eng_drop_before(db, ALL) == 0 && eng_close(db) == 0);
    strip_floors(dir);
    db = open_as(dir, 3600, false, NULL);
    not_twice(db, used, "retired_ files in a directory without floors");
    CHECK(eng_close(db) == 0);
    /* and the names of the other files that were parts: a settle's source, and settled parts that were retired */
    static const char *const gone[] = {"settled_p1_70_77_0.part", "retired_p1_70_77_0.ec"};
    for (size_t i = 0; i < sizeof gone / sizeof *gone; i++) {
        char what[96];
        fresh("old-gone", dir, sizeof dir);
        if (!(db = writer(dir)))
            return;
        CHECK(eng_close(db) == 0);
        strip_floors(dir);
        CHECK(sh("echo x > '%s/%s'", dir, gone[i]) == 0);
        db = open_as(dir, 3600, false, NULL);
        snprintf(what, sizeof what, "%s in a directory without floors", gone[i]);
        not_twice(db, (nums){77, 0}, what);
        CHECK(eng_close(db) == 0);
    }
    /* a number past the limit is none that the engine gave a part: a name with it must not keep the volume from opening */
    fresh("old-far", dir, sizeof dir);
    if (!(db = writer(dir)))
        return;
    CHECK(eng_close(db) == 0);
    for (uint64_t far = FNO_BOUND_MAX - 1; far <= FNO_BOUND_MAX + 5; far += 3)
        CHECK(sh("echo x > '%s/settled_p1_%" PRIu64 "_%" PRIu64 "_0.part'", dir, far, far) == 0);
    CHECK((db = open_as(dir, 3600, false, NULL)) && nums_of(db).block == 1 && eng_close(db) == 0);
    /* nor a segment of the change feed */
    for (uint64_t far = FNO_SEQ_MAX - 1; far; far = far == FNO_SEQ_MAX - 1 ? UINT64_MAX : 0)
        CHECK(sh("echo x > '%s/fwal_%016" PRIx64 ".log'", dir, far) == 0);
    CHECK((db = open_as(dir, 3600, false, NULL)) && nums_of(db).seq == 1 && eng_close(db) == 0);
    old_feed();
    good(before_case, "old: a directory without floors gets them at its first open, from the names of listed, retired and "
         "settled files and the feed's drops\n");
}

/* The first open of a directory without floors, with no lifetime for the files that a drop retired: their names are the
 * only witness of the numbers, and must not go before FNO has them. */
static const nums OLD_USED = {2, 0};
static void retired_only(const char *dir)
{
    eng *db = open_as(dir, 3600, false, NULL);
    if (!db)
        return;
    CHECK(put(db, DAY, BIG, 1) == 0 && put(db, 2 * DAY, BIG, 1) == 0);
    nums used = {0, 0};
    used_add(&used, db, false);
    CHECK(used.block == OLD_USED.block && eng_drop_before(db, ALL) == 0 && eng_close(db) == 0);
    strip_floors(dir);
}

static int run_child(const char *mode, const char *dir, const char *ackfile, int warmup, int seed, int undo, const char *count);

static void first_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX], old[PATH_MAX], count[PATH_MAX + 32];
    int rc, runs = 0, cuts = 0;
    fresh("first-old", old, sizeof old);
    retired_only(old);
    /* refused: by a FNO that is not there, before the open has any number */
    fresh("first", dir, sizeof dir);
    CHECK(sh("cp -a '%s'/. '%s' && mv '%s/FNO' '%s/FNO.aside'", old, dir, dir, dir) == 0);
    CHECK(!open_as(dir, 0, false, &rc) && rc == TSDB_ERR_CORRUPT);
    CHECK(sh("mv '%s/FNO.aside' '%s/FNO'", dir, dir) == 0);
    eng *db = writer(dir);
    not_twice(db, OLD_USED, "a first open without floors after one that was refused");
    CHECK(eng_close(db) == 0);
    CHECK(sh("test -z \"$(ls '%s' | grep retired_)\"", dir) == 0); /* and then the files do go */
    /* cut at every step */
    snprintf(count, sizeof count, "%s/first.undo", S);
    if (access(SHIM, R_OK) != 0) {
        failures += tr_crashfs_missing("first", SHIM);
        return;
    }
    bool ended = false;
    for (int w = 0; w < 5000 && !ended && failures < before_case + 3; w++) {
        int nundo = 1;
        for (int run = -1; run < nundo && failures < before_case + 3; run++) {
            CHECK(sh("rm -rf '%s'; cp -a '%s' '%s'", dir, old, dir) == 0);
            unlink(count);
            int code = run_child("--first", dir, "-", w, w + 1, run, count);
            if (code != 99 && code != 0)
                fail("the first open without floors, power lost before operation %d (%d): exit %d\n", w, run, code);
            if (run == 0)
                nundo = undo_count(count);
            ended = ended || code == 0;
            runs++, cuts += code == 99;
            char what[112];
            snprintf(what, sizeof what, "power lost before operation %d of a first open without floors (%d)", w, run);
            db = writer(dir);
            not_twice(db, OLD_USED, what);
            CHECK(eng_close(db) == 0);
        }
    }
    CHECK(failures != before_case || (ended && cuts > 20));
    good(before_case, "first: the names of retired files stay until their numbers are in FNO: an open refused, or cut (%d runs)\n", runs);
}

/* One slot alone has floors, as after a release without them wrote the other, or at the first open of such a directory. Or
 * one is further behind than what an open skips after a damaged slot (BEHIND_*): the power was lost between the two stores
 * of an open whose numbers had jumped. The open must put its numbers in both. Whichever slot is damaged after a session
 * that stored nothing else, no number is handed out again. */
static void slots_repair(void)
{
    enum { NEWER_WITHOUT, FAR_AHEAD, FIRST_OPEN, BEHIND_SEQ, BEHIND_BLOCK, BEHIND_LOG, HOW };
    static const char *const say[HOW] = {"the newer slot written by a release without floors",
                                         "the same, its log numbers further ahead than a damaged slot skips",
                                         "the first open of a directory without floors",
                                         "a slot whose segment number is far behind",
                                         "a slot whose block number is far behind",
                                         "a slot whose log number is far behind"};
    char dir[PATH_MAX], what[160];
    uint8_t pages[2 * PAGE], now[2 * PAGE];
    for (int k = 0; k < 2 * HOW; k++) {
        const int how = k / 2, bad = k % 2;
        /* FAR_AHEAD: that release found a damaged slot itself */
        const uint64_t ahead = how == FAR_AHEAD || how == BEHIND_LOG ? 200 + FNO_BELT : 200;
        nums newer = {0, 0};
        if (how == FIRST_OPEN)
            newer = (nums){100, 5000};
        else if (how >= BEHIND_SEQ)
            newer = (nums){how == BEHIND_BLOCK ? 200 + FNO_BELT : 100, how == BEHIND_SEQ ? 5001 + FNO_SEQ_BELT : 5000};
        fresh("slots-repair", dir, sizeof dir);
        eng *db = writer(dir);
        if (!db)
            return;
        CHECK(eng_close(db) == 0);
        slot(pages, 100, 5, 100, 5000, 5);
        slot(pages + PAGE, ahead, 6, newer.block, newer.seq, 6);
        fno_write_file(dir, pages);
        nums used = {MAX(newer.block, 100) - 1, MAX(newer.seq, 5000) - 1};
        if (how == FIRST_OPEN) { /* a part tells of the numbers, until this open drops it */
            CHECK((db = writer(dir)) && put(db, DAY, 10, 1) == 0 && eng_flush(db) == 0);
            used = (nums){100, 5000};
            CHECK(db && eng_close(db) == 0);
            strip_floors(dir);
        }
        if (!(db = writer(dir)))
            return;
        const nums n = nums_of(db);
        if (n.block != used.block + 1 || n.seq != used.seq + 1)
            fail("%s: WRONG FLOORS: block %" PRIu64 ", segment %" PRIu64 "\n", say[how], n.block, n.seq);
        CHECK((how != FIRST_OPEN || eng_drop_before(db, ALL) == 0) && eng_close(db) == 0);
        /* a power loss can tear a store: the first may not go over the only floors there are, unless the log numbers of the
         * other slot are further ahead than the skip (then it goes over these floors, for which the skip makes up) */
        fno_read_file(dir, now);
        if (how == NEWER_WITHOUT && memcmp(now, pages, PAGE) != 0)
            fail("%s: the open overwrote the only floors first: HANDED OUT TWICE after a torn write\n", say[how]);
        if (how == FAR_AHEAD && page_word(now, 2) > page_word(now + PAGE, 2))
            fail("%s: the open overwrote the newest log number first: HANDED OUT TWICE after a torn write\n", say[how]);
        damage(dir, bad);
        if (!(db = writer(dir)))
            return;
        snprintf(what, sizeof what, "%s, an open, and then slot %d damaged", say[how], bad);
        not_twice(db, used, what);
        if (how != FIRST_OPEN && db->fno_next < ahead)
            fail("%s: HANDED OUT TWICE: the log goes on with %" PRIu64 ", but its numbers were at %" PRIu64 "\n", what,
                 db->fno_next, ahead);
        CHECK(eng_close(db) == 0);
    }
}

#define EPOCHS ((uint64_t)(1 << 22) - 1) /* a cluster volume's last epoch: its segments are wal_<epoch << 40 | n> */
static void slots_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    fresh("slots", dir, sizeof dir);
    eng *db = writer(dir);
    CHECK(db && eng_close(db) == 0);
    struct sl {
        uint64_t gen, block, seq, xgen;
        int damage; /* a byte to flip, 0: none */
    };
    const struct {
        struct sl a, b;
        nums want; /* block 0: the open fails */
        const char *what;
    } t[] = {
        {{5, 0, 0, 0, 0}, {6, 0, 0, 0, 0}, {1, 1}, "no floors at all"},
        {{5, 100, 20, 5, 0}, {6, 200, 30, 6, 0}, {200, 30}, "the newer generation"},
        {{8, 100, 20, 8, 0}, {7, 200, 30, 7, 0}, {100, 20}, "the newer generation, slot 0"},
        {{5, 100, 20, 5, 0}, {6, 200, EPOCHS << 40, 6, 0}, {200, EPOCHS << 40}, "a segment of a cluster's last epoch"},
        {{6, 0, 0, 0, 0}, {5, 200, 30, 5, 0}, {200, 30}, "the newer slot written by a release without floors"},
        {{5, 100, 20, 5, 0}, {6, 200, 30, 6, 32 + 9}, {100 + FNO_BELT, 20 + FNO_SEQ_BELT}, "a damaged floor: the slot is bad"},
        {{5, 100, 20, 5, 0}, {6, 200, 30, 6, 8}, {100 + FNO_BELT, 20 + FNO_SEQ_BELT}, "a damaged slot"},
        {{5, 100, 20, 5, 0}, {6, 200, 30, 5, 0}, {100 + FNO_BELT, 20 + FNO_SEQ_BELT}, "floors of another generation"},
        {{5, 100, 20, 5, 0}, {6, FNO_BOUND_MAX, 30, 6, 0}, {100 + FNO_BELT, 20 + FNO_SEQ_BELT}, "a floor past the limit"},
        {{5, 0, 0, 0, 0}, {6, 200, 30, 6, 8}, {1 + FNO_BELT, 1 + FNO_SEQ_BELT}, "a damaged slot, the other without floors"},
        {{5, 100, 20, 5, 32}, {6, 200, 30, 6, 32}, {0, 0}, "both damaged"},
    };
    for (size_t i = 0; i < sizeof t / sizeof *t; i++) {
        uint8_t pages[2 * PAGE];
        const struct sl *s[2] = {&t[i].a, &t[i].b};
        for (int k = 0; k < 2; k++) {
            slot(pages + k * PAGE, 1, s[k]->gen, s[k]->block, s[k]->seq, s[k]->xgen);
            if (s[k]->damage)
                pages[k * PAGE + s[k]->damage] ^= 4;
        }
        fno_write_file(dir, pages);
        int rc;
        if (!(db = open_as(dir, 0, false, &rc))) {
            if (t[i].want.block != 0 || rc != TSDB_ERR_CORRUPT)
                fail("slots, %s: the open says %d\n", t[i].what, rc);
            continue;
        }
        nums n = nums_of(db);
        if (n.block != t[i].want.block || n.seq != t[i].want.seq)
            fail("slots, %s: WRONG FLOORS: block %" PRIu64 ", segment %" PRIu64 ", want %" PRIu64 " and %" PRIu64 "\n", t[i].what,
                 n.block, n.seq, t[i].want.block, t[i].want.seq);
        CHECK(eng_close(db) == 0);
    }
    /* a damaged slot, and a file with a number past the other's floor and a belt (an earlier damage): the lost slot may have
     * said more than that file as well */
    uint8_t pages[2 * PAGE];
    const uint64_t far = FNO_BELT + 5;
    slot(pages, 1, 5, 0, 0, 0);
    slot(pages + PAGE, 1, 6, 200, 30, 6);
    pages[PAGE + 8] ^= 4;
    fno_write_file(dir, pages);
    CHECK(sh("echo x > '%s/settled_p1_%" PRIu64 "_%" PRIu64 "_0.part'", dir, far, far) == 0);
    if ((db = open_as(dir, 3600, false, NULL))) {
        if (nums_of(db).block != far + 1 + FNO_BELT)
            fail("slots, a damaged slot and a file with a high number: WRONG FLOORS: block %" PRIu64 "\n", nums_of(db).block);
        CHECK(eng_close(db) == 0);
    }
    slots_repair();
    good(before_case, "slots: the newer slot's floors, the other's when a release without them wrote it, and a belt past a bad one\n");
}

static void torn_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    for (int how = 0; how < 3; how++) {
        static const char *const what[] = {"a damaged slot, then an open and a clean close",
                                           "a damaged slot, then an open that was killed",
                                           "a damaged slot, then an insert and a kill"};
        fresh("torn", dir, sizeof dir);
        eng *db = writer(dir);
        nums used = history(db, 1);
        if (!db)
            return;
        CHECK(eng_close(db) == 0 && (db = writer(dir)) != NULL);
        nums u = history(db, 2); /* these numbers are in the newest slot alone, once it is closed */
        used = (nums){MAX(used.block, u.block), MAX(used.seq, u.seq)};
        CHECK(eng_close(db) == 0 && (db = writer(dir)) != NULL);
        /* a segment that holds a marker alone: its replay takes no block number, but stores FNO, over the damaged slot */
        marker(db);
        used.seq = MAX(used.seq, nums_of(db).seq);
        kill_eng(db);
        damage_newest(dir);
        if (!(db = writer(dir)))
            return;
        not_twice(db, used, "a damaged slot");
        nums n = nums_of(db);
        CHECK(n.block > FNO_BELT); /* skipped ahead: nobody knows what the lost slot said */
        if (how == 2) {
            CHECK(put(db, DAY, BIG, 3) == 0);
            used_add(&used, db, false);
        }
        if (how == 0)
            CHECK(eng_close(db) == 0);
        else
            kill_eng(db);
        db = writer(dir);
        not_twice(db, used, what[how]);
        if (db && nums_of(db).block < n.block) /* the numbers of before the damage may be used again */
            fail("%s: HANDED OUT TWICE: the open after it goes back to block %" PRIu64 " from %" PRIu64 "\n", what[how],
                 nums_of(db).block, n.block);
        CHECK(eng_close(db) == 0);
    }
    /* more segments in one session than the skip for a damaged slot (FNO_SEQ_BELT): the other slot must be at most one
     * store behind, not as old as the open */
    char what_long[96];
    snprintf(what_long, sizeof what_long, "a damaged slot after a session of %d segments", (int)FNO_SEQ_BELT + 50);
    fresh("torn-long", dir, sizeof dir);
    no_fsync = 1;
    eng *db = writer(dir);
    nums used = {0, 0};
    for (int i = 0; db && i < (int)FNO_SEQ_BELT + 50; i++) {
        if (put(db, i, 1, 1) != 0)
            fail("%s: an insert failed\n", what_long);
        used_add(&used, db, true);
        if (eng_flush(db) != 0)
            fail("%s: a flush failed\n", what_long);
    }
    no_fsync = 0;
    if (!db)
        return;
    CHECK(used.seq == FNO_SEQ_BELT + 50);
    used_add(&used, db, false);
    CHECK(eng_drop_before(db, ALL) == 0 && eng_close(db) == 0); /* no file tells of the numbers now */
    damage_newest(dir);
    db = writer(dir);
    not_twice(db, used, what_long);
    CHECK(eng_close(db) == 0);
    good(before_case, "torn: a damaged slot makes the numbers skip ahead, for the opens after it as well\n");
}

/* An open that fails must not touch FNO: the slot it would overwrite may be the good one. */
static void refused_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    uint8_t before[2 * PAGE], after[2 * PAGE];
    int rc;
    fresh("refused", dir, sizeof dir);
    eng *db = writer(dir);
    CHECK(db && put(db, DAY, BIG, 1) == 0 && eng_close(db) == 0);
    uint8_t saved[2 * PAGE];
    fno_read_file(dir, saved);
    /* refused by the numbers themselves */
    slot(before, FNO_BOUND_MAX, 7, 50, 9, 7);
    slot(before + PAGE, FNO_BOUND_MAX - 1, 6, 40, 8, 6);
    fno_write_file(dir, before);
    db = open_as(dir, 0, false, &rc);
    CHECK(!db && rc == TSDB_ERR_CORRUPT);
    fno_read_file(dir, after);
    CHECK(memcmp(before, after, sizeof before) == 0);
    /* refused before they were read: a part that is damaged */
    fno_write_file(dir, saved);
    CHECK(sh("for f in '%s'/p*.part; do printf 'xxxxxxxx' | dd of=\"$f\" conv=notrunc 2>/dev/null; done", dir) == 0);
    db = open_as(dir, 0, false, &rc);
    CHECK(!db && rc == TSDB_ERR_CORRUPT);
    fno_read_file(dir, after);
    CHECK(memcmp(saved, after, sizeof saved) == 0);
    /* refused by the last check before the replay, SERIES shorter than MANIFEST knows it, with a damaged slot that the next
     * open must see, and files of retired parts that nobody is promised */
    fresh("refused-late", dir, sizeof dir);
    if (!(db = open_as(dir, 3600, false, NULL)))
        return;
    CHECK(put(db, DAY, BIG, 1) == 0 && eng_drop_before(db, ALL) == 0 && eng_close(db) == 0);
    damage_newest(dir);
    CHECK(sh("cp '%s/SERIES' '%s/SERIES.aside' && truncate -s -1 '%s/SERIES'", dir, dir, dir) == 0);
    fno_read_file(dir, before);
    db = open_as(dir, 0, false, &rc);
    CHECK(!db && rc == TSDB_ERR_CORRUPT);
    fno_read_file(dir, after);
    if (memcmp(before, after, sizeof before) != 0)
        fail("an open refused by its last check: FNO WAS WRITTEN\n");
    if (sh("ls '%s' | grep -q '^retired_p.*part$'", dir) != 0)
        fail("an open refused by its last check: A RETIRED FILE IS GONE\n");
    CHECK(sh("mv '%s/SERIES.aside' '%s/SERIES'", dir, dir) == 0);
    db = writer(dir);
    CHECK(nums_of(db).block > FNO_BELT && eng_close(db) == 0);
    good(before_case, "refused: an open that fails leaves FNO as it was\n");
}

static void followers_case(void)
{
    const int before_case = failures;
    char dir[PATH_MAX];
    /* a part: the follower holds the dropped one open by its name */
    for (int kill = 0; kill < 2; kill++) {
        fresh("follow-part", dir, sizeof dir);
        eng *w = writer(dir);
        CHECK(w && put(w, DAY, BIG, 1) == 0 && eng_close(w) == 0);
        eng *f = open_as(dir, 0, true, NULL);
        if (!f)
            return;
        seen x = look(f);
        CHECK(x.n == BIG && x.lo == 1);
        if (!(w = writer(dir)))
            return;
        CHECK(eng_drop_before(w, ALL) == 0);
        if (kill)
            kill_eng(w);
        else
            CHECK(eng_close(w) == 0);
        if (!(w = writer(dir)))
            return;
        CHECK(put(w, DAY, BIG, 2) == 0);
        CHECK(eng_refresh(f) >= 0);
        x = look(f);
        if (x.n != BIG || x.lo != 2 || x.hi != 2)
            fail("a follower, a drop and new rows of the same day: DROPPED ROWS KEPT: %zu rows from %g to %g, not %d of 2\n", x.n,
                 (double)x.lo, (double)x.hi, BIG);
        CHECK(eng_close(f) == 0 && eng_close(w) == 0);
    }
    /* a segment: the follower has read the rows in it, and lets go of them by its number */
    fresh("follow-wal", dir, sizeof dir);
    eng *w = writer(dir);
    if (!w)
        return;
    for (int i = 0; i < 4; i++) {
        CHECK(put(w, i, 1, 1) == 0);
        if (i < 3)
            CHECK(eng_flush(w) == 0);
    }
    eng *f = open_as(dir, 0, true, NULL);
    if (!f)
        return;
    CHECK(look(f).n == 4);
    CHECK(eng_drop_before(w, ALL) == 0 && look(w).n == 0 && eng_close(w) == 0);
    if (!(w = writer(dir)))
        return;
    CHECK(put(w, DAY, 1, 2) == 0);
    CHECK(eng_refresh(f) >= 0 && eng_refresh(f) >= 0);
    seen x = look(f);
    if (x.n != 1 || x.lo != 2)
        fail("a follower, a drop of rows in the log and a new row: DROPPED ROWS KEPT: %zu rows from %g to %g, not one of 2\n", x.n,
             (double)x.lo, (double)x.hi);
    CHECK(eng_close(f) == 0 && eng_close(w) == 0);
    good(before_case, "followers: the rows of a dropped part, and of a segment that is gone, go at the refresh after a restart\n");
}

/* The volume's storage comes back without a part. The rows of the same day that are still in the log make a part again at
 * the replay: it must not get the lost one's name. */
static void outage_case(void)
{
    const int before_case = failures;
    for (int fno_lost = 0; fno_lost < 2; fno_lost++) {
        char base[PATH_MAX], root[PATH_MAX + 16], vol[PATH_MAX + 16];
        fresh("outage", base, sizeof base);
        snprintf(root, sizeof root, "%s/root", base);
        snprintf(vol, sizeof vol, "%s/vol", base);
        tsdb_options o;
        tsdb_options_init(&o);
        o.wal_max_batch_rows = 200;
        o.merge_threads = 0;
        o.partition_classes = 0;
        o.flush_interval_ms = 3600000;
        tsdb *db = NULL;
        uint32_t vi;
        tsdb_sid s;
        CHECK(tsdb_open(root, &o, &db) == 0);
        if (!db)
            return;
        CHECK(tsdb_volume_add(db, vol, &vi) == 0 && vi == 1 &&
              tsdb_series_create_ex(db, "s", TSDB_FLOAT32, vol, TSDB_SERIES_UNIQUE_TS, &s) == 0);
        CHECK(sh("cp '%s/FNO' '%s/FNO.old'", vol, base) == 0);
        int64_t ts[BIG];
        float v[BIG];
        for (int i = 0; i < BIG; i++)
            ts[i] = i, v[i] = 1;
        CHECK(tsdb_insert_series(db, s, ts, v, BIG) == 0); /* its own part */
        for (int i = 0; i < 10; i++)
            ts[i] = BIG + i;
        CHECK(tsdb_insert_series(db, s, ts, v, 10) == 0); /* in the log */
        CHECK(tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 60000) == 0);
        CHECK(sh("mkdir '%s/aside' && mv '%s'/p*.part '%s/aside/'", base, vol, base) == 0);
        if (fno_lost)
            CHECK(sh("cp '%s/FNO.old' '%s/FNO'", base, vol) == 0);
        tsdb_volume_report r;
        memset(&r, 0, sizeof r);
        CHECK(tsdb_volume_reopen(db, 1, &r) == 0);
        if (r.lost_parts != 1 || r.lost_part_rows != BIG || !r.diverged)
            fail("an outage that lost a part%s: LOSS NOT REPORTED: %" PRIu64 " parts, %" PRIu64 " rows, diverged %d; want 1, %d, 1\n",
                 fno_lost ? " and the newest state of FNO" : "", r.lost_parts, r.lost_part_rows, r.diverged, BIG);
        tsdb_close(db);
    }
    /* the numbers of the segments: the storage lost the newest FNO and the active segment, and a drop took the rest */
    char dir[PATH_MAX];
    fresh("outage-seq", dir, sizeof dir);
    eng *db = writer(dir), *neu = NULL;
    if (!db)
        return;
    CHECK(sh("cp '%s/FNO' '%s/FNO.old'", dir, S) == 0);
    nums used = history(db, 1);
    CHECK(put(db, DAY, 1, 1) == 0);
    used_add(&used, db, true);
    eng_halt(db);
    CHECK(sh("cp '%s/FNO.old' '%s/FNO' && rm '%s'/wal_*.log", S, dir, dir) == 0);
    tsdb_options o = options(0, false);
    CHECK(eng_reopen(db, dir, &o, NULL, &neu, NULL, NULL) == 0);
    not_twice(neu, used, "an outage that lost the newest FNO and the log");
    kill_eng(db); /* (its lock is the new engine's too, and stays) */
    CHECK(!neu || eng_close(neu) == 0);
    /* and the storage went back by more segments than an open makes up for after a damaged slot: both slots must have them */
    fresh("outage-far", dir, sizeof dir);
    neu = NULL;
    if (!(db = writer(dir)))
        return;
    history(db, 1); /* (floors in both slots) */
    CHECK(sh("cp '%s/FNO' '%s/FNO.old'", dir, S) == 0);
    db->wal_seq += 3 * FNO_SEQ_BELT; /* as after that many flushes */
    used = history(db, 1);
    eng_halt(db);
    CHECK(sh("cp '%s/FNO.old' '%s/FNO' && rm '%s'/wal_*.log", S, dir, dir) == 0);
    CHECK(eng_reopen(db, dir, &o, NULL, &neu, NULL, NULL) == 0);
    not_twice(neu, used, "an outage that took the storage far back");
    kill_eng(db);
    CHECK(!neu || eng_close(neu) == 0);
    damage_newest(dir);
    db = writer(dir);
    not_twice(db, used, "an outage that took the storage far back, and then a damaged slot");
    CHECK(!db || eng_close(db) == 0);
    good(before_case, "outage: a lost part is reported when the replay writes a part of the same day, the newest FNO lost or not\n");
}

/* ------------------------------------------------------------ power */

static nums child_used;
static void ack(const char *file, eng *db, bool rows_in_wal)
{
    used_add(&child_used, db, rows_in_wal);
    char line[64];
    int n = snprintf(line, sizeof line, "%" PRIu64 " %" PRIu64 "\n", child_used.block, child_used.seq);
    int fd = open(file, O_WRONLY | O_CREAT | O_APPEND, 0644); /* outside the shim's root */
    if (fd < 0 || write(fd, line, (size_t)n) != n)
        _exit(4);
    close(fd);
}

/* Three processes on one directory, the first two killed: every number that a file had is written down once the call that
 * used it returned. */
static int child_run(const char *dir, const char *ackfile)
{
    eng *db;
    for (int p = 0; p < 2; p++) {
        if (!(db = writer(dir)))
            return 3;
        for (int i = 0; i < 2; i++) {
            if (put(db, DAY, BIG, 1) != 0)
                return 5;
            ack(ackfile, db, false);
            if (put(db, 2 * DAY, 5, 1) != 0)
                return 5;
            ack(ackfile, db, true);
            if (eng_flush(db) != 0)
                return 5;
            ack(ackfile, db, false);
            if (eng_drop_before(db, ALL) != 0)
                return 5;
        }
        if (p == 0 && put(db, 3 * DAY, 5, 1) != 0) /* the next open replays these */
            return 5;
        ack(ackfile, db, p == 0);
        kill_eng(db);
    }
    if (!(db = writer(dir)))
        return 3;
    ack(ackfile, db, false);
    if (eng_drop_before(db, ALL) != 0)
        return 5;
    return eng_close(db) == 0 ? 0 : 6;
}

static int run_child(const char *mode, const char *dir, const char *ackfile, int warmup, int seed, int undo, const char *count)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16], u[16];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (undo >= 0) {
            snprintf(u, sizeof u, "%d", undo);
            setenv("CRASHFS_UNDO_ONE", u, 1);
            setenv("CRASHFS_UNDO_COUNT", count, 1);
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_names", mode, dir, ackfile, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static nums acked(const char *ackfile)
{
    nums u = {0, 0}, a;
    FILE *f = fopen(ackfile, "r");
    while (f && fscanf(f, "%" SCNu64 " %" SCNu64, &a.block, &a.seq) == 2)
        u = (nums){MAX(u.block, a.block), MAX(u.seq, a.seq)};
    if (f)
        fclose(f);
    return u;
}

/* Every WORKERS-th step from `first`; the exit status: 0 good, 1 failed. `out`: how many runs, steps cut. A program of its
 * own, not a fork alone: it opens engines, and a process that had threads may start none in a fork (ThreadSanitizer). */
enum { WORKERS = 6 };
static int power_worker(int first, int out)
{
    char dir[PATH_MAX], name[32], ackfile[PATH_MAX + 32], count[PATH_MAX + 32];
    int n[2] = {0, 0};
    bool ended = false;
    for (int w = first; w < 20000 && !ended && failures < 3; w += WORKERS) {
        int nundo = 1; /* each unsynced directory operation lost alone: as many as the first of these runs counted */
        for (int run = -1; run < nundo && failures < 3; run++) { /* -1: what is lost is drawn from the seed */
            snprintf(name, sizeof name, "power%d", first);
            fresh(name, dir, sizeof dir);
            snprintf(ackfile, sizeof ackfile, "%s/power%d.ack", S, first);
            snprintf(count, sizeof count, "%s/power%d.undo", S, first);
            unlink(ackfile);
            unlink(count);
            int code = run_child("--child", dir, ackfile, w, w + 1, run, count);
            if (code != 99 && code != 0) {
                fail("power lost before operation %d (%d): the child exited with %d\n", w, run, code);
                break;
            }
            if (run == 0)
                nundo = undo_count(count);
            ended = ended || code == 0;
            n[0]++;
            char what[96];
            snprintf(what, sizeof what, "power lost before operation %d, directory operation %d lost", w, run);
            eng *db = writer(dir);
            not_twice(db, acked(ackfile), what);
            if (db)
                CHECK(eng_close(db) == 0);
        }
        n[1]++;
    }
    CHECK(ended || failures);
    if (write(out, n, sizeof n) != (ssize_t)sizeof n)
        return 1;
    return failures != 0;
}

static void power_case(void)
{
    const int before_case = failures;
    if (access(SHIM, R_OK) != 0) {
        failures += tr_crashfs_missing("power", SHIM);
        return;
    }
    int fd[2], runs = 0, steps = 0, n[2];
    CHECK(pipe(fd) == 0);
    fflush(NULL);
    pid_t pid[WORKERS];
    for (int i = 0; i < WORKERS; i++)
        if ((pid[i] = fork()) == 0) {
            char first[16], out[16];
            close(fd[0]);
            snprintf(first, sizeof first, "%d", i);
            snprintf(out, sizeof out, "%d", fd[1]);
            execl(SELF, "test_names", "--worker", first, out, S, (char *)NULL);
            _exit(127);
        }
    close(fd[1]);
    for (int i = 0; i < WORKERS; i++) {
        int st = -1;
        if (pid[i] < 0 || waitpid(pid[i], &st, 0) != pid[i] || !WIFEXITED(st) || WEXITSTATUS(st) != 0)
            failures++;
    }
    while (read(fd[0], n, sizeof n) == (ssize_t)sizeof n)
        runs += n[0], steps += n[1];
    close(fd[0]);
    CHECK(failures || steps > 100);
    good(before_case, "power: lost at each of %d steps of three processes on one directory (%d runs): no number is handed out "
         "twice\n", steps, runs);
}

/* ------------------------------------------------------------ main */

enum { C_REUSE = 1, C_OLD = 2, C_SLOTS = 4, C_TORN = 8, C_REFUSED = 16, C_FOLLOWERS = 32, C_OUTAGE = 64, C_POWER = 128,
       C_FIRST = 256, C_EDGES = 512, C_ALL = 1023 };

int main(int argc, char **argv)
{
    th_watchdog("test_names", 1200);
    static const struct {
        const char *name;
        int m, cases; /* the cases that must find it (and the only ones that run) */
    } mutants[] = {
        {"noload", MUT_FLOOR_NOLOAD, C_REUSE | C_FOLLOWERS}, /* an open takes no floor from FNO: as it was */
        {"noblock", MUT_FLOOR_NOBLOCK, C_REUSE | C_EDGES}, /* a block number is handed out above the floor */
        {"offone", MUT_FLOOR_OFFONE, C_EDGES},       /* the first number past the floor counts as below it */
        {"closeseq", MUT_FLOOR_CLOSESEQ, C_EDGES},   /* a clean close: a segment without rows counts as unused */
        {"noseq", MUT_FLOOR_NOSEQ, C_TORN},          /* a segment goes, and its number is not stored first */
        {"nobelt", MUT_FLOOR_NOBELT, C_SLOTS},       /* a bad slot: the other's floors are taken as they are */
        {"nonames", MUT_FLOOR_NONAMES, C_OLD},       /* the names of retired files are not counted */
        {"nomarker", MUT_FLOOR_NOMARKER, C_OLD},     /* nor what a drop's marker in the change feed says */
        {"markeralone", MUT_FLOOR_MARKERALONE, C_OLD}, /* that number is taken as it is, without the flush after it */
        {"noreopen", MUT_FLOOR_NOREOPEN, C_OUTAGE},  /* a reopen after an outage goes by the disk alone */
        {"behind", MUT_FLOOR_BEHIND, C_SLOTS | C_OUTAGE}, /* a slot stays, however far it is behind the other */
        {"noopen", MUT_FLOOR_NOOPEN, C_OLD | C_TORN}, /* an open does not store what it found out */
        {"oneslot", MUT_FLOOR_ONESLOT, C_SLOTS},     /* the newest slot's floors, also when it has none */
        {"farslot", MUT_FLOOR_FARSLOT, C_SLOTS},     /* and that slot kept, however old its log numbers are */
        {"keepnewest", MUT_FLOOR_KEEPNEWEST, C_SLOTS}, /* the only floors overwritten first */
        {"onecopy", MUT_FLOOR_ONECOPY, C_SLOTS},     /* an open leaves a slot without floors as it is */
        {"afterfail", MUT_FLOOR_AFTERFAIL, C_EDGES}, /* a store is tried again after one that failed */
        {"earlypurge", MUT_FLOOR_EARLYPURGE, C_FIRST}, /* a refused open removes the old files whose names tell */
    };
    int cases = C_ALL, worker = -1, out = -1;
    bool first = false;
    const char *scratch = NULL, *child = NULL, *ackfile = NULL, *m = getenv("TSDB_NAMES_MUTANT");
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc) {
            m = argv[++i];
        } else if ((!strcmp(argv[i], "--child") || !strcmp(argv[i], "--first")) && i + 2 < argc) {
            first = argv[i][2] == 'f';
            child = argv[i + 1];
            ackfile = argv[i + 2];
            i += 2;
        } else if (!strcmp(argv[i], "--worker") && i + 3 < argc) {
            worker = atoi(argv[i + 1]);
            out = atoi(argv[i + 2]);
            S = argv[i + 3];
            i += 3;
        } else {
            scratch = argv[i];
        }
    }
    if (m) {
        cases = 0;
        for (size_t i = 0; i < sizeof mutants / sizeof *mutants; i++)
            if (!strcmp(m, mutants[i].name)) {
                eng_test_mutant = mutants[i].m;
                cases = mutants[i].cases;
            }
        if (!cases) {
            fprintf(stderr, "unknown mutant %s\n", m);
            return 2;
        }
        setenv("TSDB_NAMES_MUTANT", m, 1); /* the processes the shim cuts run the same bug */
    }
    if (first) {
        eng *db = writer(child);
        return !db ? 3 : eng_close(db) == 0 ? 0 : 6;
    }
    if (child)
        return child_run(child, ackfile);
    ssize_t len = readlink("/proc/self/exe", SELF, sizeof SELF - 1); /* (argv[0] of a worker has no directory) */
    if (len > 0)
        SELF[len] = 0;
    else if (!realpath(argv[0], SELF)) /* no /proc: macOS, where the power case does not run */
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    if (worker >= 0)
        return power_worker(worker, out);
    S = scratch_make(scratch, "test-names");
    printf("test_names%s%s\n", m ? " --mutant " : "", m ? m : "");
    const struct {
        int bit;
        void (*fn)(void);
    } all[] = {{C_REUSE, reuse_case},     {C_EDGES, edges_case},       {C_OLD, old_case},             {C_FIRST, first_case}, {C_SLOTS, slots_case},   {C_TORN, torn_case},
               {C_REFUSED, refused_case}, {C_FOLLOWERS, followers_case}, {C_OUTAGE, outage_case}, {C_POWER, power_case}};
    int missed = 0;
    for (size_t i = 0; i < sizeof all / sizeof *all; i++) {
        int before = failures;
        if (!(cases & all[i].bit))
            continue;
        all[i].fn();
        missed += m && failures == before; /* each case named for the mutant must find it by itself */
    }
    scratch_done(failures);
    if (missed) { /* a planted bug that a case of its own does not see: a pass, which the Makefile's loop refuses */
        printf("test_names: %d of the cases for %s DID NOT FIND IT\n", missed, m);
        return 0;
    }
    if (failures)
        printf("test_names: %d FAILED\n", failures);
    else
        printf("test_names: all passed%s\n", tr_skips());
    return failures != 0;
}
