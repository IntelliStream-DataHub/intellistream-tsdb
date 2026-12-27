/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The numbers of the log (`fno`, docs/design-cdc.md 2.1) never go back across opens, and a marker is never rows
 * (format 9). The bound is FNO, not MANIFEST (src/fno.c). Tests:
 *  - numbers are exact across clean reopens, rows and markers alike (the mutation "numbers restart from the parts"
 *    must fail this);
 *  - the retention history: rows flushed, their segment gone, their part dropped, MANIFEST torn: the next number
 *    still comes from FNO (the mutation "the bound is MANIFEST's" must fail this);
 *  - a replay skips markers and counts their numbers; a follower does too; damage in a marker before valid records
 *    fails the open and in the last record is a torn tail (the mutation "a marker is replayed as rows" must fail);
 *  - FNO's slots: with one bad slot (a torn store, or damage to the newest slot, which cannot be told apart) the other
 *    is used and the numbers skip ahead by FNO_BELT; both bad or no file fails the open; damage to the newest slot
 *    of a history whose segments and parts are gone never hands out a number twice;
 *  - limits: a bound at the limit of the numbers (a slot, a segment's record) fails the open, never a torn tail;
 *    a record whose number goes back, or a segment that starts below the end of the one before it, is damage;
 *  - META requires= refuses the open of a root and of a volume, and a volume is not added to such a root;
 *  - a volume that never held a record and has no FNO (an add by 0.9.0) gets one at its first open;
 *  - power lost at every step (crashfs, tearing unsynced data): after rows, a flush, a drop and markers, and during
 *    the open that replays a segment of markers only, every number a caller was told is below the next one;
 *  - the periodic WAL sync (wal_sync_ms > 0): its clock starts at the open, the first sync is due exactly wal_sync_ms
 *    after it (neither at the first wake nor periods later), each later one wal_sync_ms after the one before, and a
 *    sync makes the rows appended before it durable.
 *
 *   ./build/test_fno [scratch dir]                run from the source directory is not needed
 *   ./build/test_fno --mutant reuse|manifest|markers|nosync|flushclose|walclock [scratch dir]    must fail
 *                                                  (nosync: in the power-loss sweeps; flushclose: a flush leaves a
 *                                                  record open; walclock: the periodic sync's clock from 0)
 *   ./build/test_fno --child KIND DIR ACKFILE     (internal: a process the shim kills)
 */
#define _GNU_SOURCE
#include "internal.h"

#include <fcntl.h>
#include "watchdog.h"
#include "require.h"
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)

#define T0 1700000000000LL
static char S[PATH_MAX], SELF[PATH_MAX], SHIM[PATH_MAX + 32];

static int sh(const char *fmt, ...)
{
    char cmd[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    return system(cmd);
}

static int open_eng(const char *dir, bool ro, bool follow, eng **db)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.read_only = ro;
    o.follow = follow;
    o.refresh_ms = 20;
    return eng_open(dir, &o, db);
}

static uint64_t fno_of(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    uint64_t v = db->fno_next;
    pthread_mutex_unlock(&db->buf_lock);
    return v;
}

static void rows(eng *db, uint32_t series, int64_t t0, size_t n)
{
    int64_t ts[64];
    float v[64];
    for (size_t i = 0; i < n; i += 64) {
        size_t k = n - i < 64 ? n - i : 64;
        for (size_t j = 0; j < k; j++)
            ts[j] = t0 + (int64_t)(i + j), v[j] = (float)(i + j);
        int rc = eng_insert_series(db, TSDB_FLOAT32, series, ts, v, k);
        if (rc != 0) {
            fprintf(stderr, "insert failed: %d\n", rc);
            failures++;
        }
    }
}

/* a DROP marker (one number) or a COMMIT with `events` numbers; gives the first number */
static uint64_t marker(eng *db, int events)
{
    mk m;
    memset(&m, 0, sizeof m);
    uint64_t fno = 0;
    if (events <= 1) {
        m.type = MK_DROP;
        m.u.drop = (mk_drop){.wm_gen = 1, .dropped_before = 5, .block = 9, .partition = MK_NO_PARTITION};
    } else {
        m.type = MK_COMMIT;
        m.u.commit = (mk_commit){.op = MK_OP_INSERT, .keys_form = MK_KEYS_NONE, .events = (uint64_t)events};
    }
    int rc = wal_marker_mk(db, &m, &fno);
    if (rc != 0) {
        fprintf(stderr, "marker failed: %d\n", rc);
        failures++;
    }
    return fno;
}

static uint64_t rows_of(eng *db)
{
    tsdb_stats st;
    eng_get_stats(db, &st);
    return st.rows + st.memtable_rows;
}

static void fresh(const char *name, char *dir, size_t cap)
{
    snprintf(dir, cap, "%s/%s", S, name);
    sh("rm -rf '%s'; mkdir -p '%s'", dir, dir); /* crashfs wants its root to exist when it starts */
}

/* ------------------------------------------------------------ in-process tests */

static void test_reopen(void)
{
    char dir[PATH_MAX + 32];
    fresh("reopen", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(open_eng(dir, false, false, &db) == 0 && fno_of(db) == 1);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 100);
    CHECK(fno_of(db) == 101);
    CHECK(eng_close(db) == 0);
    CHECK(open_eng(dir, false, false, &db) == 0 && fno_of(db) == 101); /* exact: no gap, no reuse */
    CHECK(marker(db, 1) == 101 && marker(db, 3) == 102 && fno_of(db) == 105);
    rows(db, s, T0 + 1000, 5);
    CHECK(fno_of(db) == 110);
    CHECK(eng_close(db) == 0);
    CHECK(open_eng(dir, false, false, &db) == 0 && fno_of(db) == 110);
    CHECK(rows_of(db) == 105);
    CHECK(eng_close(db) == 0);
    /* only markers, then rows: the markers leave no part, the numbers still hold */
    fresh("reopen2", dir, sizeof dir);
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(marker(db, 1) == 1 && marker(db, 1) == 2);
    CHECK(eng_close(db) == 0);
    CHECK(open_eng(dir, false, false, &db) == 0 && fno_of(db) == 3);
    CHECK(eng_close(db) == 0);
    printf("  numbers are exact across clean reopens: rows, markers, markers only\n");
}

/* The retention history: rows take 1..1000, their flush syncs FNO and unlinks the segment, retention drops the
 * partition, nothing else is written, and the MANIFEST left behind is torn. Only FNO still has the bound. */
static void test_history(void)
{
    char dir[PATH_MAX + 32];
    fresh("history", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 1000);
    CHECK(eng_flush(db) == 0);
    CHECK(eng_drop_before(db, T0 + 10 * 86400000LL) == 0); /* the partition goes: no part, no row left */
    CHECK(eng_close(db) == 0);
    CHECK(sh("ls '%s'/wal_* 2>/dev/null | grep -q .", dir) != 0); /* no segment either */
    CHECK(sh("ls '%s'/p*.part 2>/dev/null | grep -q .", dir) != 0);
    char man[PATH_MAX + 64];
    snprintf(man, sizeof man, "%s/MANIFEST", dir);
    CHECK(truncate(man, 9) == 0); /* torn */
    CHECK(open_eng(dir, false, false, &db) == 0);
    uint64_t next = fno_of(db);
    CHECK(next == 1001);
    CHECK(marker(db, 1) == 1001);
    CHECK(eng_close(db) == 0);
    printf("  retention history: no segment, no part, MANIFEST torn: the next number is 1001, from FNO\n");
}

static void test_slots(void)
{
    char dir[PATH_MAX + 32], fno[PATH_MAX + 64];
    fresh("slots", dir, sizeof dir);
    eng *db;
    CHECK(open_eng(dir, false, false, &db) == 0 && eng_close(db) == 0);
    snprintf(fno, sizeof fno, "%s/FNO", dir);
    static const struct {
        int a_ok, b_ok;
        uint64_t an, ag, bn, bg;
        int rc;
        uint64_t want;
        const char *what;
    } cases[] = {
        {1, 0, 1000, 5, 0, 0, 0, 1000 + FNO_BELT, "slot 1 bad: slot 0 is used, the numbers skip ahead"},
        {0, 1, 0, 0, 2000, 3, 0, 2000 + FNO_BELT, "slot 0 bad: slot 1 is used, the numbers skip ahead"},
        {1, 1, 3000, 7, 3500, 8, 0, 3500, "both valid: the newer generation"},
        {1, 1, 4500, 9, 4000, 8, 0, 4500, "both valid: the newer generation, slot 0"},
        {0, 0, 0, 0, 0, 0, TSDB_ERR_CORRUPT, 0, "both torn: the open fails"},
    };
    for (size_t i = 0; i < sizeof cases / sizeof *cases; i++) {
        uint8_t pages[8192];
        memset(pages, 0xa5, sizeof pages); /* a torn slot: bytes that do not check out */
        if (cases[i].a_ok)
            fno_slot_page(pages, cases[i].an, cases[i].ag);
        if (cases[i].b_ok)
            fno_slot_page(pages + 4096, cases[i].bn, cases[i].bg);
        int fd = open(fno, O_WRONLY);
        CHECK(fd >= 0 && pwrite(fd, pages, sizeof pages, 0) == (ssize_t)sizeof pages);
        close(fd);
        if (cases[i].rc)
            fprintf(stderr, "  (a refusal is logged next: %s)\n", cases[i].what);
        int rc = open_eng(dir, false, false, &db);
        CHECK(rc == cases[i].rc);
        if (rc == 0) {
            CHECK(fno_of(db) == cases[i].want);
            CHECK(eng_close(db) == 0); /* writes the exact number back */
        }
    }
    /* a flipped bit in a valid slot is a bad slot, not a number */
    uint8_t pages[8192];
    memset(pages, 0, sizeof pages);
    fno_slot_page(pages, 777, 3);
    fno_slot_page(pages + 4096, 888, 4);
    pages[4096 + 8] ^= 1; /* the number in slot 1 */
    int fd = open(fno, O_WRONLY);
    CHECK(fd >= 0 && pwrite(fd, pages, sizeof pages, 0) == (ssize_t)sizeof pages);
    close(fd);
    CHECK(open_eng(dir, false, false, &db) == 0 && fno_of(db) == 777 + FNO_BELT);
    CHECK(eng_close(db) == 0);
    /* no file at all in a format-9 volume */
    CHECK(unlink(fno) == 0);
    fprintf(stderr, "  (a refusal is logged next: FNO missing)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    printf("  FNO: a bad slot is skipped and the numbers skip ahead, both bad or no file fails the open, the newer "
           "generation wins\n");
}

static int run_child(const char *kind, const char *dir, const char *ackfile, bool under_shim, int warmup, int seed);

/* Damage to the newest slot, found after its segments and parts are gone: the history of test_history, the newest
 * slot of FNO flipped in one bit. The number it held (1001) cannot be told from a tear, so the next one must be
 * above it all the same: a number handed out twice would let a feed consumer take new rows for old ones. */
static void test_damaged_newest(void)
{
    char dir[PATH_MAX + 32], fno[PATH_MAX + 64];
    fresh("newest", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 500);
    CHECK(eng_flush(db) == 0); /* FNO holds 501 */
    rows(db, s, T0 + 1000, 500);
    CHECK(eng_flush(db) == 0); /* and now 1001, in the other slot */
    CHECK(eng_drop_before(db, T0 + 10 * 86400000LL) == 0);
    CHECK(eng_close(db) == 0);
    CHECK(sh("ls '%s'/wal_* 2>/dev/null | grep -q .", dir) != 0);
    snprintf(fno, sizeof fno, "%s/FNO", dir);
    uint8_t pages[8192];
    int fd = open(fno, O_RDWR);
    CHECK(fd >= 0 && pread(fd, pages, sizeof pages, 0) == (ssize_t)sizeof pages);
    uint64_t g0, g1;
    memcpy(&g0, pages + 16, 8);
    memcpy(&g1, pages + 4096 + 16, 8);
    off_t newest = g1 > g0 ? 4096 : 0;
    uint8_t b = pages[newest + 8] ^ 1; /* one bit of the number in the newest slot */
    CHECK(pwrite(fd, &b, 1, newest + 8) == 1);
    close(fd);
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(fno_of(db) > 1001); /* never 501: that would hand out 501..1000 a second time */
    CHECK(marker(db, 1) > 1001);
    CHECK(eng_close(db) == 0);
    printf("  damage to the newest FNO slot, segments and parts gone: numbers skip ahead, none is handed out twice\n");
}

/* A WAL segment as the "mixed" child leaves it (records: 10 rows at 0, a marker at 232, ...). */
static void segment_of_mixed(const char *name, char *dir, size_t cap)
{
    char ack[PATH_MAX + 32];
    fresh(name, dir, cap);
    snprintf(ack, sizeof ack, "%s/%s.ack", S, name);
    unlink(ack);
    CHECK(run_child("mixed", dir, ack, false, -1, 0) == 0);
}

static void patch_file(const char *path, off_t at, const void *p, size_t n)
{
    int fd = open(path, O_RDWR);
    CHECK(fd >= 0 && pwrite(fd, p, n, at) == (ssize_t)n);
    if (fd >= 0)
        close(fd);
}

/* Records that pass every check of a record and still cannot come from a writer: the open fails and names the
 * damage (it is neither replayed nor cut as a torn tail). */
static void test_number_guards(void)
{
    char dir[PATH_MAX + 32], seg[PATH_MAX + 64], seg2[PATH_MAX + 64];
    eng *db;
    /* 1. inside a segment: the marker after the 10 rows (numbers 1..10) says it is number 5 */
    segment_of_mixed("guard1", dir, sizeof dir);
    snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", dir);
    struct stat st;
    int fd = open(seg, O_RDWR);
    CHECK(fd >= 0 && fstat(fd, &st) == 0);
    size_t whole = (size_t)st.st_size;
    uint8_t *rec = malloc(whole);
    CHECK(rec && pread(fd, rec, whole, 0) == (ssize_t)whole);
    close(fd);
    uint64_t five = 5;
    memcpy(rec + 232 + 16, &five, 8);
    wal_reseal(rec + 232, 1, 232);
    patch_file(seg, 0, rec, whole);
    free(rec);
    fprintf(stderr, "  (a refusal is logged next: a number that goes back inside a segment)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    /* 2. across segments: the second segment is a copy of the first, sealed for its own number, so it starts at
       number 1 where the first ends at 27 */
    segment_of_mixed("guard2", dir, sizeof dir);
    snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", dir);
    snprintf(seg2, sizeof seg2, "%s/wal_0000000000000002.log", dir);
    uint8_t *buf = NULL;
    size_t len = 0;
    fd = open(seg, O_RDONLY);
    CHECK(fd >= 0 && fstat(fd, &st) == 0);
    len = (size_t)st.st_size;
    buf = malloc(len);
    CHECK(buf && pread(fd, buf, len, 0) == (ssize_t)len);
    close(fd);
    for (size_t pos = 0; pos < len;) {
        wal_rec wr;
        size_t rl = wal_record(buf + pos, len - pos, 1, pos, &wr);
        CHECK(rl != 0);
        if (rl == 0)
            break;
        wal_reseal(buf + pos, 2, pos);
        pos += rl;
    }
    fd = open(seg2, O_WRONLY | O_CREAT | O_EXCL, 0644);
    CHECK(fd >= 0 && write(fd, buf, len) == (ssize_t)len);
    close(fd);
    free(buf);
    fprintf(stderr, "  (a refusal is logged next: a segment that starts below the end of the one before it)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    printf("  a record whose number goes back, or a segment below the one before it, fails the open\n");
}

/* The limit of the numbers: a bound at it is damage or a bug, and the writer must never number a record past what
 * its own replay accepts (it would cut its acknowledged rows as a torn tail at the next open). */
static void test_limits(void)
{
    char dir[PATH_MAX + 32], fno[PATH_MAX + 64], seg[PATH_MAX + 64];
    eng *db;
    uint32_t s;
    fresh("limits", dir, sizeof dir);
    CHECK(open_eng(dir, false, false, &db) == 0 && eng_close(db) == 0);
    snprintf(fno, sizeof fno, "%s/FNO", dir);
    uint8_t pages[8192];
    /* a slot at the limit fails the open, a slot below it (with room for what a run numbers) works */
    memset(pages, 0xa5, sizeof pages);
    fno_slot_page(pages, FNO_LIMIT - 2, 5);
    fno_slot_page(pages + 4096, FNO_LIMIT - 3, 4);
    patch_file(fno, 0, pages, sizeof pages);
    fprintf(stderr, "  (a refusal is logged next: FNO beyond the limit of the numbers)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    fno_slot_page(pages, FNO_BOUND_MAX - 100, 5);
    fno_slot_page(pages + 4096, FNO_BOUND_MAX - 101, 4);
    patch_file(fno, 0, pages, sizeof pages);
    CHECK(open_eng(dir, false, false, &db) == 0 && eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 5);
    CHECK(fno_of(db) == FNO_BOUND_MAX - 95);
    CHECK(eng_close(db) == 0);
    CHECK(open_eng(dir, false, false, &db) == 0 && rows_of(db) == 5); /* all five rows came back */
    /* the numbers run out: the next write would end at the bound, so the engine fails (fail-stop) rather than number
       a record the next open refuses; what was acknowledged is all there at that open */
    CHECK(fno_of(db) == FNO_BOUND_MAX - 95);
    {
        mk m;
        memset(&m, 0, sizeof m);
        m.type = MK_COMMIT;
        m.u.commit = (mk_commit){.op = MK_OP_INSERT, .keys_form = MK_KEYS_NONE, .events = 95};
        CHECK(wal_marker_mk(db, &m, NULL) == TSDB_ERR_IO); /* 95 numbers would end at the bound */
        CHECK(eng_failed_msg(db, NULL, 0) != 0);
    }
    eng_close(db);
    fprintf(stderr, "  (a refusal is logged next: none; the reopen below must work)\n");
    CHECK(open_eng(dir, false, false, &db) == 0 && rows_of(db) == 5 && fno_of(db) == FNO_BOUND_MAX - 95);
    CHECK(eng_close(db) == 0);
    /* a record at the limit in a segment: the checks of the record pass, so it is damage, not a torn tail, and the
       segment stays */
    segment_of_mixed("limits2", dir, sizeof dir);
    snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", dir);
    struct stat st;
    int fd = open(seg, O_RDWR);
    CHECK(fd >= 0 && fstat(fd, &st) == 0);
    size_t whole = (size_t)st.st_size, last = 0;
    uint8_t *rec = malloc(whole);
    CHECK(rec && pread(fd, rec, whole, 0) == (ssize_t)whole);
    close(fd);
    for (size_t pos = 0, rl; pos < whole; pos += rl) { /* the last record: with valid records after it the replay's
                                                         own checks would fail the open, and not show the guard */
        wal_rec wr;
        rl = wal_record(rec + pos, whole - pos, 1, pos, &wr);
        CHECK(rl != 0);
        if (rl == 0)
            break;
        last = pos;
    }
    uint64_t far = FNO_LIMIT + 7;
    memcpy(rec + last + 16, &far, 8);
    wal_reseal(rec + last, 1, last);
    patch_file(seg, 0, rec, whole);
    free(rec);
    fprintf(stderr, "  (a refusal is logged next: a record beyond the limit of the numbers)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    CHECK(access(seg, F_OK) == 0);
    printf("  a bound at the limit of the numbers fails the open; numbers below it replay whole\n");
}

/* META requires=: a feature this binary does not know changes what the files mean. */
static void test_requires(void)
{
    char dir[PATH_MAX + 32], meta[PATH_MAX + 64], vol[PATH_MAX + 64], vmeta[PATH_MAX + 96];
    eng *db;
    tsdb *t;
    uint32_t idx;
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    fresh("requires", dir, sizeof dir);
    CHECK(tsdb_open(dir, &o, &t) == 0);
    tsdb_close(t);
    snprintf(meta, sizeof meta, "%s/META", dir);
    CHECK(sh("cp '%s' '%s.saved' && echo 'requires=feed-v2' >> '%s'", meta, meta, meta) == 0);
    fprintf(stderr, "  (a refusal is logged next: requires=feed-v2 on a root)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_INVALID);
    CHECK(open_eng(dir, true, false, &db) == TSDB_ERR_INVALID);
    CHECK(open_eng(dir, true, true, &db) == TSDB_ERR_INVALID);
    /* a root that requires something, or is of another format, is given no volume: it would get one made by these
       rules that the root's own release cannot use */
    snprintf(vol, sizeof vol, "%s/requires-vol2", S);
    CHECK(tsdb_volume_add_dir(dir, vol, &idx) == TSDB_ERR_INVALID);
    CHECK(sh("test ! -e '%s/META'", vol) == 0);
    CHECK(sh("sed 's/^version=.*/version=%d/' '%s.saved' > '%s'", FORMAT_VERSION + 1, meta, meta) == 0);
    CHECK(tsdb_volume_add_dir(dir, vol, &idx) == TSDB_ERR_INVALID);
    CHECK(sh("test ! -e '%s/META'", vol) == 0);
    /* a volume that requires something: the open of the database refuses */
    CHECK(sh("cp '%s.saved' '%s'", meta, meta) == 0);
    snprintf(vol, sizeof vol, "%s/requires-vol1", S);
    CHECK(tsdb_volume_add_dir(dir, vol, &idx) == 0 && idx == 1);
    snprintf(vmeta, sizeof vmeta, "%s/META", vol);
    CHECK(sh("grep -q '^volume=1' '%s'", vmeta) == 0);
    CHECK(sh("echo 'requires=feed-v2' >> '%s'", vmeta) == 0);
    fprintf(stderr, "  (a refusal is logged next: requires=feed-v2 on a volume)\n");
    CHECK(tsdb_open(dir, &o, &t) != 0);
    printf("  META requires= refuses the open of a root and of a volume; no volume is added to such a root\n");
}

/* A volume made by an add that left no FNO (0.9.0's, on an upgraded database): nothing there ever had a number, so
 * its first open makes FNO(1). */
static void test_empty_volume(void)
{
    char dir[PATH_MAX + 32], vol[PATH_MAX + 64], path[PATH_MAX + 96];
    tsdb *t;
    uint32_t idx;
    fresh("emptyvol", dir, sizeof dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    CHECK(tsdb_open(dir, &o, &t) == 0);
    tsdb_close(t);
    snprintf(vol, sizeof vol, "%s/emptyvol-vol1", S);
    CHECK(tsdb_volume_add_dir(dir, vol, &idx) == 0 && idx == 1);
    snprintf(path, sizeof path, "%s/FNO", vol);
    CHECK(access(path, F_OK) == 0 && unlink(path) == 0); /* what 0.9.0's add leaves */
    CHECK(tsdb_open(dir, &o, &t) == 0);
    CHECK(access(path, F_OK) == 0);
    if (t)
        tsdb_close(t);
    printf("  a volume with no FNO that never held a record gets one at its first open\n");
}

/* Writes records into a directory the way a writer that died leaves them: a child that does not close. */
static void child_run(const char *kind, const char *dir, const char *ackfile);

static int run_child(const char *kind, const char *dir, const char *ackfile, bool under_shim, int warmup, int seed)
{
    pid_t pid = fork();
    if (pid == 0) {
        if (under_shim) {
            char asan[512];
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0",
                     getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
            char w[16], sd[16];
            snprintf(w, sizeof w, "%d", warmup);
            snprintf(sd, sizeof sd, "%d", seed);
            setenv("LD_PRELOAD", SHIM, 1);
            setenv("CRASHFS_ROOT", dir, 1);
            setenv("CRASHFS_PROB", warmup >= 0 ? "1" : "0", 1);
            setenv("CRASHFS_WARMUP", w, 1);
            setenv("CRASHFS_AT_EXIT", "1", 1);
            setenv("CRASHFS_TEAR", "1", 1);
            setenv("CRASHFS_SEED", sd, 1);
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_fno", "--child", kind, dir, ackfile, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static uint64_t max_ack(const char *ackfile)
{
    FILE *f = fopen(ackfile, "r");
    uint64_t a, mx = 0;
    while (f && fscanf(f, "%" SCNu64, &a) == 1)
        mx = a > mx ? a : mx;
    if (f)
        fclose(f);
    return mx;
}

static void test_replay_markers(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32];
    fresh("markers", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/markers.ack", S);
    unlink(ack);
    CHECK(run_child("mixed", dir, ack, false, -1, 0) == 0);
    /* rows 1..10, DROP (11), rows 12..21, COMMIT with 3 events (22..24), rows 25..26: 22 rows, next 27 */
    eng *db;
    int rc = open_eng(dir, false, false, &db);
    CHECK(rc == 0 && "a segment of markers replays and the database opens");
    if (rc == 0) {
        CHECK(rows_of(db) == 22); /* markers are not rows */
        CHECK(fno_of(db) == 27);
        CHECK(eng_close(db) == 0);
    }
    /* a follower: the rows on both sides of a marker, no marker as a row */
    fresh("markers-follow", dir, sizeof dir);
    CHECK(run_child("mixed", dir, ack, false, -1, 0) == 0);
    rc = open_eng(dir, true, true, &db);
    CHECK(rc == 0);
    if (rc == 0) {
        for (int i = 0; i < 100 && rows_of(db) != 22; i++) {
            usleep(20000);
            eng_refresh(db);
        }
        CHECK(rows_of(db) == 22);
        CHECK(eng_close(db) == 0);
    }
    /* damage in a marker with valid records after it fails the open and names the segment; in the last record it is
       a torn tail */
    fresh("markers-damage", dir, sizeof dir);
    CHECK(run_child("mixed", dir, ack, false, -1, 0) == 0);
    char seg[PATH_MAX + 64];
    snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", dir);
    int fd = open(seg, O_RDWR);
    CHECK(fd >= 0);
    off_t marker_at = 32 + 10 * 20, payload = marker_at + 32 + 8 + 4; /* the second row of the marker's body */
    uint8_t b;
    CHECK(fd >= 0 && pread(fd, &b, 1, payload) == 1);
    b ^= 0x40;
    CHECK(fd >= 0 && pwrite(fd, &b, 1, payload) == 1);
    close(fd);
    fprintf(stderr, "  (a refusal is logged next: a damaged marker before valid records)\n");
    CHECK(open_eng(dir, false, false, &db) == TSDB_ERR_CORRUPT);
    printf("  a replay and a follower skip markers and count their numbers; a damaged marker before valid records "
           "fails the open\n");
}

/* The WAL's bytes and the parts' ranges do not depend on how the append path keeps its books (src/memtable.c:
 * wal_rec_close, fno_rows_hi): appends join one rows record whose header holds the final count and the first number;
 * a marker ends it, and so does a flush; a part's range is the first and the last number of its ROWS (never a
 * marker's, even one that comes last). The layout of the hot fields (internal.h, buf_lock) is checked too: a change
 * that spreads them over more lines again costs the 16-thread append loop its few percent without failing anything
 * else. */
static int sync_far(const char *dir, eng **db)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.buffer_rows = 1u << 24; /* no flush: the segment stays */
    o.flush_interval_ms = 3600000; /* nor by age (5 s by default: a test that waited that long for a CPU read a directory of parts, no segment) */
    o.wal_sync_ms = 3600000; /* nothing syncs behind the test's back: the buffer holds what the calls appended */
    return eng_open(dir, &o, db);
}

static uint64_t wal_flush_now(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    uint64_t upto = db->wal_appended;
    pthread_mutex_unlock(&db->buf_lock);
    CHECK(wal_commit(db, upto) == 0);
    return upto;
}

/* the records of segment 1: {kind, count (rows) or payload length, first number} until the end of the file */
typedef struct rec {
    unsigned kind;
    uint32_t n;
    uint64_t fno;
    uint32_t span;     /* the numbers it takes: a marker's, else its rows */
    uint8_t col_flags; /* WAL_KIND_COL flags byte */
    off_t off;         /* offset in segment 1 */
} rec;

static size_t read_records(const char *dir, rec *out, size_t cap)
{
    char seg[PATH_MAX + 64];
    snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", dir);
    int fd = open(seg, O_RDONLY);
    CHECK(fd >= 0);
    size_t k = 0;
    off_t pos = 0;
    for (; fd >= 0 && k < cap; k++) {
        uint8_t h[32];
        if (pread(fd, h, sizeof h, pos) != (ssize_t)sizeof h)
            break;
        uint32_t w;
        memcpy(&w, h, 4);
        out[k].kind = w >> 28;
        out[k].n = w & 0x0fffffffu;
        memcpy(&out[k].fno, h + 16, 8);
        out[k].span = out[k].n;
        out[k].col_flags = 0;
        out[k].off = pos;
        if (out[k].kind == WAL_KIND_MARKER && pread(fd, &out[k].span, 4, pos + 32 + 4) != 4)
            break;
        if (out[k].kind == WAL_KIND_COL) {
            uint8_t ch[5];
            if (pread(fd, ch, sizeof ch, pos + 32) != (ssize_t)sizeof ch)
                break;
            memcpy(&out[k].span, ch, 4);
            out[k].col_flags = ch[4];
        }
        pos += 32 + (off_t)out[k].n * (out[k].kind == WAL_KIND_ROWS ? WAL_ROW : 1);
    }
    off_t end = fd >= 0 ? lseek(fd, 0, SEEK_END) : 0;
    CHECK(end == pos); /* the records account for every byte of the file */
    if (fd >= 0)
        close(fd);
    return k;
}

static void part_range(eng *db, uint64_t lo, uint64_t hi, const char *what)
{
    bool found = false;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        if (db->parts[i]->fno_lo == lo && db->parts[i]->fno_hi == hi)
            found = true;
    pthread_mutex_unlock(&db->lock);
    if (!found) {
        fprintf(stderr, "no part with the range %" PRIu64 "..%" PRIu64 " (%s)\n", lo, hi, what);
        failures++;
    }
}

static void test_wal_books(void)
{
    char dir[PATH_MAX + 32];
    fresh("walbooks", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(sync_far(dir, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 1);
    rows(db, s, T0 + 10, 3);
    rows(db, s, T0 + 20, 1); /* 5 rows, numbers 1..5, one record */
    CHECK(marker(db, 1) == 6); /* ends it; the call commits what the buffer holds */
    rows(db, s, T0 + 30, 2);
    rows(db, s, T0 + 40, 1); /* 3 rows, 7..9 */
    wal_flush_now(db);
    rec r[8];
    size_t k = read_records(dir, r, 8);
    CHECK(k == 3);
    if (k == 3) {
        CHECK(r[0].kind == WAL_KIND_ROWS && r[0].n == 5 && r[0].fno == 1);
        CHECK(r[1].kind == WAL_KIND_MARKER && r[1].fno == 6);
        CHECK(r[2].kind == WAL_KIND_ROWS && r[2].n == 3 && r[2].fno == 7);
    }
    /* a flush: the part's range is its rows' first and last number, and the next rows start a record of their own in
       the new segment, numbered on from the marker */
    CHECK(mt_flush(db) == 0);
    part_range(db, 1, 9, "rows 1..5, a marker, rows 7..9");
    rows(db, s, T0 + 50, 2);
    rows(db, s, T0 + 60, 2); /* 10..13 */
    CHECK(marker(db, 1) == 14); /* the last number the WAL took is a marker's: not in the next part's range */
    CHECK(mt_flush(db) == 0);
    part_range(db, 10, 13, "rows 10..13 and a marker after them");
    rows(db, s, T0 + 70, 1); /* 15 */
    CHECK(mt_flush(db) == 0);
    part_range(db, 15, 15, "one row");
    CHECK(fno_of(db) == 16);
    CHECK(eng_close(db) == 0);
    /* the rows are all there after a reopen, and the numbers go on */
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(rows_of(db) == 13 && fno_of(db) == 16);
    CHECK(eng_close(db) == 0);

#if defined(__x86_64__) && defined(__GLIBC__)
    /* the layout: the mutex and what is stored under it in two lines nothing else writes, and the engine's reference
       count (stored on every call) on a line other than the failure flag (read on every call). Only where the mutex
       is 40 bytes (glibc, x86-64): other ABIs size it otherwise and the first line holds fewer fields there. */
    CHECK(_Alignof(eng) == 64);
    CHECK(offsetof(eng, buf_lock) % 64 == 0);
    CHECK(offsetof(eng, wal_appended) + sizeof(uint64_t) - offsetof(eng, buf_lock) == 64);
    CHECK(offsetof(eng, wal_buf) % 64 == 0);
    CHECK(offsetof(eng, wal_rec_open) + 1 - offsetof(eng, wal_buf) <= 64);
    CHECK(offsetof(eng, failed) / 64 != offsetof(eng, refs) / 64);
#endif
    printf("  appends join a record whose header is final once it closes; markers and flushes end it; a part's "
           "range is its rows'; the hot fields lie in their own cache lines\n");
}

/* Rows from other threads while markers are appended: a marker ends the open rows record under buf_lock, so rows
 * that follow it start a record of their own. A marker that left the record open (the commit that follows it is
 * after buf_lock is released) would let rows join a record that lies before the marker: its count would then be
 * the wrong one, and the records would no longer add up to the file or to contiguous numbers. */
typedef struct racer {
    eng *db;
    uint32_t series;
    int64_t t0;
    atomic_bool *stop;
    uint64_t n; /* rows appended */
    atomic_bool begun; /* the first row is in: a thread that waits for a CPU (a machine with a load average of 70) has not raced with anything yet */
} racer;

static void *racer_run(void *arg)
{
    racer *r = arg;
    while (!atomic_load(r->stop) && r->n < 400000) {
        rows(r->db, r->series, r->t0 + (int64_t)r->n++, 1);
        atomic_store(&r->begun, true);
    }
    return NULL;
}

/* A flush hands the open record over: the old segment's tail, written by the flush, parses (its header holds the
 * count). That tail is what keeps the rows durable until their part is listed, and the feed serves it as it is. A
 * failed unlink (eng_test_retire_fail) keeps the segment so that the test can read it; the mutant "flushclose" leaves
 * the record open (the flush then crashes in the seal, or writes a header with no count). */
static int keep_segment(const char *name)
{
    (void)name;
    return EIO;
}

static void test_wal_flush_tail(void)
{
    char dir[PATH_MAX + 32];
    fresh("walflushtail", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(sync_far(dir, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 2);
    rows(db, s, T0 + 10, 1); /* one open record of 3 rows, still in the buffer */
    eng_test_retire_fail = keep_segment;
    CHECK(mt_flush(db) == 0);
    eng_test_retire_fail = NULL;
    rec r[4];
    size_t k = read_records(dir, r, 4);
    CHECK(k == 1);
    if (k == 1)
        CHECK(r[0].kind == WAL_KIND_ROWS && r[0].n == 3 && r[0].fno == 1);
    CHECK(eng_close(db) == 0);
    if (open_eng(dir, false, false, &db) == 0) { /* the kept segment replays into no second copy */
        CHECK(rows_of(db) == 3 && fno_of(db) == 4);
        CHECK(eng_close(db) == 0);
    } else {
        failures++;
    }
    printf("  a flush ends the open record: the old segment's tail parses, and a reopen has the rows once\n");
}

/* A record that reaches the row cap is closed before the next one opens: its header holds its count, so the buffer
 * parses and every row is there after a reopen. The cap is lowered to make a few rows reach it. */
static void test_wal_split(void)
{
    char dir[PATH_MAX + 32];
    fresh("walsplit", dir, sizeof dir);
    eng *db;
    uint32_t s;
    atomic_store(&wal_rec_max_rows, 10);
    CHECK(sync_far(dir, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 4);
    rows(db, s, T0 + 10, 4);
    rows(db, s, T0 + 20, 4); /* 8 + 4 would pass the cap: a second record */
    rows(db, s, T0 + 30, 3);
    rows(db, s, T0 + 40, 9); /* 7 + 9: a third */
    wal_flush_now(db);
    rec r[8];
    size_t k = read_records(dir, r, 8);
    CHECK(k == 3);
    if (k == 3) {
        CHECK(r[0].kind == WAL_KIND_ROWS && r[0].n == 8 && r[0].fno == 1);
        CHECK(r[1].kind == WAL_KIND_ROWS && r[1].n == 7 && r[1].fno == 9);
        CHECK(r[2].kind == WAL_KIND_ROWS && r[2].n == 9 && r[2].fno == 16);
    }
    CHECK(eng_close(db) == 0);
    CHECK(open_eng(dir, false, false, &db) == 0);
    CHECK(rows_of(db) == 24 && fno_of(db) == 25);
    CHECK(eng_close(db) == 0);
    atomic_store(&wal_rec_max_rows, 1u << 28);
    printf("  a rows record that reaches its cap is closed: the buffer parses and a reopen has every row\n");
}

/* sync_far keeps its segment: a memtable that is older than flush_interval_ms is flushed and its segment removed, which a
 * test thread that waits for a CPU for that long (a load average of 70) found out as a missing wal_0000000000000001.log. */
static void test_sync_far_stays(void)
{
    char dir[PATH_MAX + 32];
    fresh("syncfar", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(sync_far(dir, &db) == 0);
    CHECK(eng_series(db, "a", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 1);
    sleep(6); /* the engine's own interval is 5 s */
    wal_flush_now(db);
    rec r[2];
    CHECK(read_records(dir, r, 2) == 1);
    CHECK(eng_close(db) == 0);
    printf("  a segment opened by sync_far is still there when the memtable is older than the default flush interval\n");
}

/* The periodic sync's clock starts at the open (src/db.c, before the flusher starts): with wal_sync_ms an hour away the
 * flusher's wakes sync nothing, and the rows the calls append stay in one open record. The clock used to start at 0, so
 * the first wake found the sync overdue on any machine up longer than wal_sync_ms and closed the record behind
 * sync_far's back (test_wal_split saw four records under ASan on a loaded machine). The test wakes the flusher itself
 * and waits for its rounds to finish: no sleep decides what it sees. Mutant "walclock". */
static void flusher_round(eng *db)
{
    uint64_t r0 = atomic_load_explicit(&db->st_flusher_rounds, memory_order_acquire);
    for (int i = 0; i < 60000 && atomic_load_explicit(&db->st_flusher_rounds, memory_order_acquire) == r0; i++) {
        pthread_mutex_lock(&db->buf_lock); /* a signal while the flusher is not waiting is lost: send it again */
        pthread_cond_signal(&db->flush_cv);
        pthread_mutex_unlock(&db->buf_lock);
        usleep(1000);
    }
    CHECK(atomic_load_explicit(&db->st_flusher_rounds, memory_order_acquire) > r0);
}

static void walsync_round(eng *db)
{
    uint64_t r0 = atomic_load_explicit(&db->st_walsync_rounds, memory_order_acquire);
    for (int i = 0; i < 60000 && atomic_load_explicit(&db->st_walsync_rounds, memory_order_acquire) == r0; i++) {
        pthread_mutex_lock(&db->buf_lock);
        pthread_cond_signal(&db->walsync_cv);
        pthread_mutex_unlock(&db->buf_lock);
        usleep(1000);
    }
    CHECK(atomic_load_explicit(&db->st_walsync_rounds, memory_order_acquire) > r0);
}

static void test_wal_clock(void)
{
    char dir[PATH_MAX + 32];
    fresh("walclock", dir, sizeof dir);
    eng *db;
    uint32_t s;
    CHECK(sync_far(dir, &db) == 0);
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 5);
    flusher_round(db);
    flusher_round(db);
    walsync_round(db);
    walsync_round(db); /* the second one woke after the rows were appended */
    pthread_mutex_lock(&db->buf_lock);
    uint64_t appended = db->wal_appended;
    pthread_mutex_unlock(&db->buf_lock);
    CHECK(atomic_load(&db->st_periodic_syncs) == 0);
    CHECK(appended == 5 && atomic_load(&db->wal_durable) < appended); /* nothing synced behind the test's back */
    rows(db, s, T0 + 10, 5);
    wal_flush_now(db);
    rec r[4];
    size_t k = read_records(dir, r, 4);
    CHECK(k == 1 && r[0].kind == WAL_KIND_ROWS && r[0].n == 10 && r[0].fno == 1); /* one record: never closed early */
    CHECK(eng_close(db) == 0);
    printf("  the periodic WAL sync is due wal_sync_ms after the open: wakes before it sync nothing\n");
}

/* The other half of the clock: the first periodic sync is due wal_sync_ms after the open, not later (a clock that
 * started periods late leaves every row acknowledged meanwhile to a power loss, past what wal_sync_ms promises), each
 * later one wal_sync_ms after the one before (not at every wake once the first period has passed), and a sync makes
 * what was appended before it durable. No timing decides it: the flusher records the deadline its first wait computed
 * and the `now` of its first two syncs, the test brackets the open between two readings of the same clock, and it
 * waits on the sync counter (60 s at most; the syncs come within a second). */
static void test_wal_cadence(void)
{
    enum { N = 300 };
    char dir[PATH_MAX + 32];
    fresh("walcadence", dir, sizeof dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.buffer_rows = 1u << 24;
    o.flush_interval_ms = 3600000;
    o.wal_sync_ms = N;
    eng *db;
    int64_t t0 = eng_mono_ms();
    CHECK(eng_open(dir, &o, &db) == 0);
    int64_t t1 = eng_mono_ms();
    uint32_t s;
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    rows(db, s, T0, 5);
    pthread_mutex_lock(&db->buf_lock);
    uint64_t appended = db->wal_appended;
    pthread_mutex_unlock(&db->buf_lock);
    /* a sync counted after this load read its target after the rows were appended, or the one after it did */
    uint64_t want = atomic_load_explicit(&db->st_periodic_syncs, memory_order_acquire) + 2;
    for (int i = 0; i < 60000 && atomic_load_explicit(&db->st_periodic_syncs, memory_order_acquire) < want; i++)
        usleep(1000);
    CHECK(atomic_load_explicit(&db->st_periodic_syncs, memory_order_acquire) >= want); /* the timer syncs at all */
    int64_t due0 = atomic_load(&db->st_sync_due0), at0 = atomic_load(&db->st_sync_at[0]),
            at1 = atomic_load(&db->st_sync_at[1]);
    CHECK(due0 >= t0 + N && due0 <= t1 + N); /* the clock started at the open: not at 0, not periods late */
    CHECK(at0 >= due0);                      /* not before it was due */
    CHECK(at1 >= at0 + N);                   /* the next one a period after the first, not at the next wake */
    CHECK(appended == 5 && atomic_load(&db->wal_durable) >= appended); /* a sync made the rows durable */
    CHECK(eng_close(db) == 0);
    printf("  the first periodic WAL sync is due wal_sync_ms after the open, the next a period later, and syncs\n");
}

static atomic_bool flush_hold_in, flush_hold_go;
static void hold_before_seal(eng *db)
{
    (void)db;
    atomic_store_explicit(&flush_hold_in, true, memory_order_release);
    while (!atomic_load_explicit(&flush_hold_go, memory_order_acquire))
        usleep(1000);
}

/* Periodic WAL syncs must not be starved while flusher_main is blocked in mt_flush() (slow disk / crashfs):
 * hold flusher_main inside mt_flush, append rows, and verify walsync_main advances wal_durable before releasing it. */
static void test_wal_sync_during_flush(void)
{
    char dir[PATH_MAX + 32];
    fresh("walsyncflush", dir, sizeof dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.buffer_rows = 4;
    o.flush_interval_ms = 3600000;
    o.wal_sync_ms = 20;
    eng *db;
    CHECK(eng_open(dir, &o, &db) == 0);
    uint32_t s;
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);

    atomic_store_explicit(&flush_hold_in, false, memory_order_relaxed);
    atomic_store_explicit(&flush_hold_go, false, memory_order_relaxed);
    __atomic_store_n(&mt_test_before_seal, hold_before_seal, __ATOMIC_RELEASE);

    /* Trigger flusher_main into mt_flush and wait until it is parked inside hold_before_seal. */
    rows(db, s, T0, 4);
    for (int i = 0; i < 10000 && !atomic_load_explicit(&flush_hold_in, memory_order_acquire); i++)
        usleep(1000);
    CHECK(atomic_load_explicit(&flush_hold_in, memory_order_acquire));

    /* Append more rows while flusher_main is blocked; walsync_main must still make them durable. */
    rows(db, s, T0 + 100, 3);
    pthread_mutex_lock(&db->buf_lock);
    uint64_t appended = db->wal_appended;
    pthread_mutex_unlock(&db->buf_lock);
    for (int i = 0; i < 10000 && atomic_load(&db->wal_durable) < appended; i++)
        usleep(1000);
    CHECK(atomic_load(&db->wal_durable) >= appended);

    atomic_store_explicit(&flush_hold_go, true, memory_order_release);
    __atomic_store_n(&mt_test_before_seal, NULL, __ATOMIC_RELEASE);
    CHECK(eng_close(db) == 0);
    printf("  periodic WAL sync keeps advancing wal_durable while flusher_main is blocked in mt_flush\n");
}

/* F7: if the flusher/syncer thread fails to start (e.g. with wal_sync_ms > 0), eng_open / tsdb_open must fail
 * cleanly and release all resources (lock, descriptors, memory, mergers) rather than succeeding with nothing syncing. */
static void test_flusher_start_fail(void)
{
    char dir[PATH_MAX + 32];
    fresh("flusherfail", dir, sizeof dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 2;
    o.create_volumes = 0;
    o.wal_sync_ms = 50;

    eng *db = (eng *)0x1;
    eng_test_flusher_fail = 1;
    int rc = eng_open(dir, &o, &db);
    CHECK(rc != 0 && db == NULL);
    CHECK(eng_test_flusher_fail == 0);

    /* LOCK and resources were cleaned up, so an immediate open on the same directory succeeds. */
    CHECK(eng_open(dir, &o, &db) == 0 && db != NULL);
    if (db) {
        uint32_t s;
        CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
        rows(db, s, T0, 3);
        wal_flush_now(db);
        CHECK(eng_close(db) == 0);
    }

    /* Reopen via tsdb_open with existing data + WAL + merger threads while flusher start fails. */
    tsdb *tdb = (tsdb *)0x1;
    eng_test_flusher_fail = 1;
    rc = tsdb_open(dir, &o, &tdb);
    CHECK(rc != 0 && tdb == NULL);
    CHECK(eng_test_flusher_fail == 0);

    /* Also verify walsync thread start failure unwinds with flusher already running, releases LOCK, and allows reopen. */
    eng_test_walsync_fail = 1;
    db = (eng *)0x1;
    rc = eng_open(dir, &o, &db);
    CHECK(rc != 0 && db == NULL);
    CHECK(eng_test_walsync_fail == 0);

    CHECK(tsdb_open(dir, &o, &tdb) == 0 && tdb != NULL);
    tsdb_sid sid;
    CHECK(tsdb_series_lookup(tdb, "s", &sid) == 0);
    tsdb_points p;
    CHECK(tsdb_query_points(tdb, sid, INT64_MIN, INT64_MAX, &p) == 0);
    CHECK(p.n == 3);
    free(p.ts);
    free(p.values);
    CHECK(tsdb_close(tdb) == 0);
    printf("  flusher thread start failure fails eng_open and tsdb_open cleanly without leaking resources or LOCK\n");
}

static void test_wal_races(void)
{
    char dir[PATH_MAX + 32];
    fresh("walraces", dir, sizeof dir);
    eng *db;
    uint32_t s[3];
    CHECK(sync_far(dir, &db) == 0);
    pthread_t th[3];
    racer rc[3];
    atomic_bool stop = false;
    for (int i = 0; i < 3; i++) {
        char name[16];
        snprintf(name, sizeof name, "s%d", i);
        CHECK(eng_series(db, name, TSDB_FLOAT32, &s[i]) == 0);
        rc[i] = (racer){db, s[i], T0 + i * 100000000LL, &stop, 0, false};
        pthread_create(&th[i], NULL, racer_run, &rc[i]);
    }
    /* the markers go in only once every racer has appended: threads that never got a CPU in the time 600 markers take left a file of
     * the markers alone (k == 600, "k > 600" failed once in a make test under a load average of 70) and nothing to race with */
    for (int i = 0; i < 3; i++)
        for (int w = 0; w < 30000 && !atomic_load(&rc[i].begun); w++)
            usleep(1000);
    for (int i = 0; i < 600; i++)
        marker(db, 1);
    atomic_store(&stop, true);
    uint64_t total = 0;
    for (int i = 0; i < 3; i++)
        pthread_join(th[i], NULL), total += rc[i].n;
    wal_flush_now(db);
    static rec r[100000];
    size_t k = read_records(dir, r, 100000);
    CHECK(k > 600 && k < 100000);
    uint64_t next = 1, nrows = 0, nmarkers = 0;
    bool contiguous = true;
    for (size_t i = 0; i < k; i++) {
        contiguous &= r[i].fno == next;
        next = r[i].fno + r[i].span;
        if (r[i].kind == WAL_KIND_ROWS)
            nrows += r[i].n;
        else
            nmarkers++;
    }
    CHECK(contiguous);
    CHECK(nrows == total && nmarkers == 600);
    CHECK(fno_of(db) == total + 601);
    CHECK(eng_close(db) == 0);
    printf("  rows racing with markers: %zu records add up to the file, and their numbers are contiguous\n", k);
}

/* ------------------------------------------------------------ the children */

static void ack(const char *file, uint64_t n)
{
    int fd = open(file, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    char line[32];
    int len = snprintf(line, sizeof line, "%" PRIu64 "\n", n);
    if (fd >= 0) {
        if (write(fd, line, (size_t)len) != len)
            _exit(2);
        close(fd);
    }
}

static void child_run(const char *kind, const char *dir, const char *ackfile)
{
    eng *db;
    if (open_eng(dir, false, false, &db) != 0)
        _exit(3);
    uint32_t s = 0;
    if (strcmp(kind, "mixed") == 0) { /* rows, a marker, rows, a marker of 3, rows; no close */
        if (eng_series(db, "s", TSDB_FLOAT32, &s) != 0)
            _exit(4);
        rows(db, s, T0, 10);
        marker(db, 1);
        rows(db, s, T0 + 100, 10);
        marker(db, 3);
        rows(db, s, T0 + 200, 2);
        _exit(0);
    }
    if (strcmp(kind, "history") == 0) { /* rows, flush, drop, markers: every acknowledged number is written down */
        if (eng_series(db, "s", TSDB_FLOAT32, &s) != 0)
            _exit(4);
        for (int i = 0; i < 4; i++) {
            rows(db, s, T0 + i * 1000, 50);
            ack(ackfile, fno_of(db) - 1); /* the insert returned: its rows are numbered and synced */
        }
        if (eng_flush(db) != 0)
            _exit(5);
        if (eng_drop_before(db, T0 + 10 * 86400000LL) != 0)
            _exit(5);
        for (int i = 0; i < 3; i++) {
            uint64_t f = marker(db, i == 1 ? 3 : 1);
            ack(ackfile, f + (i == 1 ? 2 : 0));
        }
        _exit(0);
    }
    if (strcmp(kind, "markers") == 0) { /* only markers, acknowledged, and no close */
        for (int i = 0; i < 4; i++) {
            uint64_t f = marker(db, i == 2 ? 2 : 1);
            ack(ackfile, f + (i == 2 ? 1 : 0));
        }
        _exit(0);
    }
    if (strcmp(kind, "col") == 0) { /* compressed columnar WAL_KIND_COL batches + flush + power loss */
        uint32_t s0 = 0, s1 = 0, s2 = 0;
        if (eng_series(db, "c0", TSDB_FLOAT32, &s0) != 0 || eng_series(db, "c1", TSDB_FLOAT64, &s1) != 0 ||
            eng_series(db, "c2", TSDB_FLOAT64, &s2) != 0)
            _exit(4);
        enum { CN = 512 };
        int64_t ts[CN];
        float vf[CN];
        double vd[CN];
        uint32_t ids[CN];
        for (int b = 0; b < 3; b++) {
            for (int i = 0; i < CN; i++) {
                ts[i] = T0 + (int64_t)(b * CN + i) * 1000;
                vf[i] = 20.0f + (float)(i % 50) * 0.1f;
                vd[i] = 1000.0 + (double)(b * CN + i) * 0.01;
                ids[i] = (i & 1) ? s2 : s1;
            }
            if (eng_insert_series(db, TSDB_FLOAT32, s0, ts, vf, CN) != 0)
                _exit(5);
            ack(ackfile, fno_of(db) - 1);
            if (eng_insert(db, TSDB_FLOAT64, ids, ts, vd, CN) != 0)
                _exit(5);
            ack(ackfile, fno_of(db) - 1);
        }
        if (eng_flush(db) != 0)
            _exit(5);
        _exit(0);
    }
    if (strcmp(kind, "open") == 0) { /* nothing but the open (the replay of what is there) and a clean close */
        eng_close(db);
        _exit(0);
    }
    _exit(6);
}

typedef struct col_got {
    int64_t *ts;
    uint64_t *v;
    size_t n, cap, w;
} col_got;

static int col_collect(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    col_got *g = ctx;
    for (size_t i = 0; i < n; i++) {
        if (g->n < g->cap) {
            g->ts[g->n] = ts[i];
            g->v[g->n] = slot_get(v, g->w, i);
        }
        g->n++;
    }
    return 0;
}

static void check_series_bits(eng *db, uint32_t sid, size_t w, const int64_t *exp_ts, const uint64_t *exp_v, size_t n,
                              const char *tag)
{
    int64_t *gts = malloc(n * sizeof *gts);
    uint64_t *gv = malloc(n * sizeof *gv);
    CHECK(gts && gv);
    col_got g = {.ts = gts, .v = gv, .n = 0, .cap = n, .w = w};
    int rc = eng_query_raw_ex(db, sid, INT64_MIN, INT64_MAX, false, 0, col_collect, &g);
    CHECK(rc == 0);
    if (g.n != n) {
        fprintf(stderr, "  wal_col %s: series %u got %zu rows, want %zu\n", tag, sid, g.n, n);
        failures++;
    } else {
        for (size_t i = 0; i < n; i++) {
            if (gts[i] != exp_ts[i] || gv[i] != exp_v[i]) {
                fprintf(stderr, "  wal_col %s: series %u row %zu mismatch: ts=%" PRId64 " vs %" PRId64
                                " v=0x%" PRIx64 " vs 0x%" PRIx64 "\n",
                        tag, sid, i, gts[i], exp_ts[i], gv[i], exp_v[i]);
                failures++;
                break;
            }
        }
    }
    free(gts);
    free(gv);
}

/* Runs f(arg) with stderr going to a file and gives back what it printed (the caller frees it). */
static char *stderr_of(int (*f)(void *), void *arg, int *rc)
{
    char path[PATH_MAX + 32];
    snprintf(path, sizeof path, "%s/stderr_XXXXXX", S); /* the scratch directory, as every file of this test */
    int fd = mkstemp(path);
    if (fd < 0) {
        *rc = f(arg);
        return NULL;
    }
    unlink(path);
    fflush(stderr);
    int saved = dup(2);
    dup2(fd, 2);
    *rc = f(arg);
    fflush(stderr);
    dup2(saved, 2);
    close(saved);
    off_t n = lseek(fd, 0, SEEK_END);
    char *out = malloc((size_t)n + 1);
    if (out && pread(fd, out, (size_t)n, 0) == (ssize_t)n)
        out[n] = 0;
    else if (out)
        out[0] = 0;
    close(fd);
    return out;
}

struct ro_open_arg {
    const char *dir;
    bool follow;
    eng *db;
};
static int ro_open_call(void *a)
{
    struct ro_open_arg *o = a;
    return open_eng(o->dir, true, o->follow, &o->db);
}
static int refresh_call(void *a) { return eng_refresh(a); }

/* Compressed columnar WAL_KIND_COL: single-series float32, multi-series float64, 64-bit timestamp jumps,
 * incompressible random payload (!ZSTD), bool/state/nulls, interleaved ROWS+COL+MARKER, crash replay,
 * read-only follower query verification, and corrupt rejection (direct + via eng_open). */
static void test_wal_col(void)
{
    char dir[PATH_MAX + 32];
    fresh("wal-col", dir, sizeof dir);

    enum { N = 1024, NS512 = 512, NSMALL0 = 10, NSMALL1 = 7 };
    int64_t exp_sf_ts[NSMALL0 + N + NSMALL1];
    uint64_t exp_sf_v[NSMALL0 + N + NSMALL1];
    int64_t exp_sd0_ts[N / 2], exp_sd1_ts[N / 2];
    uint64_t exp_sd0_v[N / 2], exp_sd1_v[N / 2];
    int64_t exp_s64_ts[N];
    uint64_t exp_s64_v[N];
    int64_t exp_srnd_ts[N];
    uint64_t exp_srnd_v[N];
    int64_t exp_sb_ts[NS512], exp_sst_ts[NS512];
    uint64_t exp_sb_v[NS512], exp_sst_v[NS512];

    /* Build deterministic expected arrays shared by child writer and parent verifier */
    float sf_v0[NSMALL0], sf_vcol[N], sf_v1[NSMALL1];
    int64_t sf_ts0[NSMALL0], sf_tscol[N], sf_ts1[NSMALL1];
    for (int i = 0; i < NSMALL0; i++) {
        sf_ts0[i] = T0 + (int64_t)i * 1000;
        sf_v0[i] = 10.0f + (float)i;
        exp_sf_ts[i] = sf_ts0[i];
        uint32_t b = 0;
        memcpy(&b, &sf_v0[i], 4);
        exp_sf_v[i] = b;
    }
    for (int i = 0; i < N; i++) {
        sf_tscol[i] = T0 + (int64_t)(NSMALL0 + i) * 1000;
        uint32_t b;
        if (i % 31 == 0) {
            b = NULL_F32;
            memcpy(&sf_vcol[i], &b, 4);
        } else {
            sf_vcol[i] = 25.0f + (float)(i % 20) * 0.1f;
            memcpy(&b, &sf_vcol[i], 4);
        }
        exp_sf_ts[NSMALL0 + i] = sf_tscol[i];
        exp_sf_v[NSMALL0 + i] = b;
    }
    for (int i = 0; i < NSMALL1; i++) {
        sf_ts1[i] = T0 + (int64_t)(NSMALL0 + N + i) * 1000;
        sf_v1[i] = 90.0f + (float)i;
        exp_sf_ts[NSMALL0 + N + i] = sf_ts1[i];
        uint32_t b = 0;
        memcpy(&b, &sf_v1[i], 4);
        exp_sf_v[NSMALL0 + N + i] = b;
    }

    int64_t md_ts[N];
    double md_v[N];
    for (int i = 0; i < N; i++) {
        md_ts[i] = T0 + (int64_t)(i / 2) * 1000;
        uint64_t b;
        if (i % 29 == 0) {
            b = NULL_F64;
            memcpy(&md_v[i], &b, 8);
        } else {
            md_v[i] = 100.0 + (double)i * 0.25;
            memcpy(&b, &md_v[i], 8);
        }
        if ((i & 1) == 0) {
            exp_sd0_ts[i / 2] = md_ts[i];
            exp_sd0_v[i / 2] = b;
        } else {
            exp_sd1_ts[i / 2] = md_ts[i];
            exp_sd1_v[i / 2] = b;
        }
    }

    int64_t s64_ts[N], s64_v[N];
    for (int i = 0; i < N; i++) {
        s64_ts[i] = T0 + ((i & 1) ? 5000000000LL : 0LL) + (int64_t)(i / 2) * 1000;
        s64_v[i] = (i % 37 == 0) ? NULL_I64 : (int64_t)i * 1000 + 7;
    }
    /* Query returns sorted timestamps: even indices (T0..), then odd indices (T0+5e9..) */
    for (int i = 0; i < N / 2; i++) {
        exp_s64_ts[i] = s64_ts[2 * i];
        exp_s64_v[i] = (uint64_t)s64_v[2 * i];
        exp_s64_ts[N / 2 + i] = s64_ts[2 * i + 1];
        exp_s64_v[N / 2 + i] = (uint64_t)s64_v[2 * i + 1];
    }

    int64_t rnd_ts[N];
    double rnd_v[N];
    uint64_t rng = 0x123456789abcdef0ull;
    int64_t rt = T0;
    for (int i = 0; i < N; i++) {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        /* high-entropy strictly increasing deltas within one 24h partition so timestamps are incompressible too */
        rt += 1 + (int64_t)(rng & 0xffffu);
        rnd_ts[i] = rt;
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        uint64_t bits = (rng & 0x000fffffffffffffull) | 0x3ff0000000000000ull;
        memcpy(&rnd_v[i], &bits, 8);
        exp_srnd_ts[i] = rt;
        exp_srnd_v[i] = bits;
    }

    int64_t sb_ts[NS512], sst_ts[NS512];
    uint32_t sb_v[NS512], sst_v[NS512];
    for (int i = 0; i < NS512; i++) {
        sb_ts[i] = T0 + (int64_t)i * 1000;
        sb_v[i] = (i % 17 == 0) ? NULL_BOOL : (uint32_t)(i & 1);
        exp_sb_ts[i] = sb_ts[i];
        exp_sb_v[i] = sb_v[i];
        sst_ts[i] = T0 + (int64_t)i * 1000;
        sst_v[i] = (i % 19 == 0) ? NULL_STATE : (uint32_t)(1 + (i % 3));
        exp_sst_ts[i] = sst_ts[i];
        exp_sst_v[i] = sst_v[i];
    }

    /* 1. Write interleaved ROWS + WAL_KIND_COL + MARKER batches (without clean close) */
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        eng *db;
        if (open_eng(dir, false, false, &db) != 0)
            _exit(2);
        uint32_t sf = 0, sd0 = 0, sd1 = 0, s64 = 0, srnd = 0, sb = 0, sst = 0;
        if (eng_series(db, "sf", TSDB_FLOAT32, &sf) != 0 || eng_series(db, "sd0", TSDB_FLOAT64, &sd0) != 0 ||
            eng_series(db, "sd1", TSDB_FLOAT64, &sd1) != 0 || eng_series(db, "s64", TSDB_INT64, &s64) != 0 ||
            eng_series(db, "srnd", TSDB_FLOAT64, &srnd) != 0 || eng_series(db, "sb", TSDB_BOOL, &sb) != 0 ||
            eng_series(db, "sst", TSDB_STATE, &sst) != 0)
            _exit(3);
        uint32_t ids[N];
        for (int i = 0; i < N; i++)
            ids[i] = (i & 1) ? sd1 : sd0;
        uint64_t mfno = 0;
        uint32_t mbody[2] = {0x11223344u, 0x55667788u};
        if (eng_insert_series(db, TSDB_FLOAT32, sf, sf_ts0, sf_v0, NSMALL0) != 0)
            _exit(4);
        if (eng_insert_series(db, TSDB_FLOAT32, sf, sf_tscol, sf_vcol, N) != 0)
            _exit(4);
        if (wal_marker(db, MK_NOW, 0, 1, mbody, sizeof mbody, &mfno) != 0)
            _exit(5);
        if (eng_insert(db, TSDB_FLOAT64, ids, md_ts, md_v, N) != 0)
            _exit(5);
        if (eng_insert_series(db, TSDB_INT64, s64, s64_ts, s64_v, N) != 0)
            _exit(6);
        if (eng_insert_series(db, TSDB_FLOAT64, srnd, rnd_ts, rnd_v, N) != 0)
            _exit(7);
        if (eng_insert_series(db, TSDB_BOOL, sb, sb_ts, sb_v, NS512) != 0)
            _exit(8);
        if (eng_insert_series(db, TSDB_STATE, sst, sst_ts, sst_v, NS512) != 0)
            _exit(9);
        if (eng_insert_series(db, TSDB_FLOAT32, sf, sf_ts1, sf_v1, NSMALL1) != 0)
            _exit(10);
        _exit(0); /* crash without close: WAL stays un-flushed */
    }
    int st = 0;
    CHECK(waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0);

    rec r[16];
    size_t nr = read_records(dir, r, 16);
    CHECK(nr == 9);
    if (nr == 9) {
        CHECK(r[0].kind == WAL_KIND_ROWS && r[0].span == NSMALL0);
        CHECK(r[1].kind == WAL_KIND_COL && r[1].span == N &&
              r[1].col_flags == (WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_TS32 | WAL_COL_ZSTD));
        CHECK(r[2].kind == WAL_KIND_MARKER && r[2].span == 1);
        CHECK(r[3].kind == WAL_KIND_COL && r[3].span == N && r[3].col_flags == (WAL_COL_TS32 | WAL_COL_ZSTD));
        CHECK(r[4].kind == WAL_KIND_COL && r[4].span == N &&
              (r[4].col_flags & (WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_TS32)) == WAL_COL_SINGLE);
        CHECK(r[5].kind == WAL_KIND_COL && r[5].span == N &&
              r[5].col_flags == (WAL_COL_SINGLE | WAL_COL_TS32)); /* incompressible: !WAL_COL_ZSTD */
        CHECK(r[6].kind == WAL_KIND_COL && r[6].span == NS512 &&
              r[6].col_flags == (WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_TS32 | WAL_COL_ZSTD));
        CHECK(r[7].kind == WAL_KIND_COL && r[7].span == NS512 &&
              r[7].col_flags == (WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_TS32 | WAL_COL_ZSTD));
        CHECK(r[8].kind == WAL_KIND_ROWS && r[8].span == NSMALL1);
        /* contiguous fno across ROWS, COL, and MARKER */
        uint64_t exp_fno = 1;
        for (size_t i = 0; i < nr; i++) {
            CHECK(r[i].fno == exp_fno);
            exp_fno += r[i].span;
        }
        /* compressed batches far smaller than 1024 * 20 = 20480 bytes */
        CHECK(r[1].n < 4096 && r[3].n < 6144);
    }

    /* 2. Read-only follower reads and queries every WAL_KIND_COL row before writer replays */
    eng *ro = NULL;
    CHECK(open_eng(dir, true, true, &ro) == 0);
    if (ro) {
        check_series_bits(ro, 0, 4, exp_sf_ts, exp_sf_v, NSMALL0 + N + NSMALL1, "ro/sf");
        check_series_bits(ro, 1, 8, exp_sd0_ts, exp_sd0_v, N / 2, "ro/sd0");
        check_series_bits(ro, 2, 8, exp_sd1_ts, exp_sd1_v, N / 2, "ro/sd1");
        check_series_bits(ro, 3, 8, exp_s64_ts, exp_s64_v, N, "ro/s64");
        check_series_bits(ro, 4, 8, exp_srnd_ts, exp_srnd_v, N, "ro/srnd");
        check_series_bits(ro, 5, 4, exp_sb_ts, exp_sb_v, NS512, "ro/sb");
        check_series_bits(ro, 6, 4, exp_sst_ts, exp_sst_v, NS512, "ro/sst");
        CHECK(eng_close(ro) == 0);
    }

    /* 3. Reopen writer replays every record cleanly and preserves exact bits + fno */
    eng *db = NULL;
    CHECK(open_eng(dir, false, false, &db) == 0);
    if (db) {
        CHECK(fno_of(db) == 1 + NSMALL0 + N + 1 + N + N + N + NS512 + NS512 + NSMALL1);
        check_series_bits(db, 0, 4, exp_sf_ts, exp_sf_v, NSMALL0 + N + NSMALL1, "rw/sf");
        check_series_bits(db, 1, 8, exp_sd0_ts, exp_sd0_v, N / 2, "rw/sd0");
        check_series_bits(db, 2, 8, exp_sd1_ts, exp_sd1_v, N / 2, "rw/sd1");
        check_series_bits(db, 3, 8, exp_s64_ts, exp_s64_v, N, "rw/s64");
        check_series_bits(db, 4, 8, exp_srnd_ts, exp_srnd_v, N, "rw/srnd");
        check_series_bits(db, 5, 4, exp_sb_ts, exp_sb_v, NS512, "rw/sb");
        check_series_bits(db, 6, 4, exp_sst_ts, exp_sst_v, NS512, "rw/sst");
        CHECK(eng_close(db) == 0);
    }

    /* 4. Corrupt WAL_KIND_COL header/payload rejection (direct + via eng_open) */
    uint8_t bad[WAL_COL_HDR + 32];
    memset(bad, 0, sizeof bad);
    store32(bad, 1); /* nrows = 1 */
    bad[4] = WAL_COL_SINGLE | WAL_COL_VAL4;
    store32(bad + 12, 12); /* 8 ts + 4 val */
    uint32_t nr_out = 0;
    CHECK(wal_col_header_valid(bad, WAL_COL_HDR + 12, &nr_out) && nr_out == 1);
    bad[4] = 0x80; /* reserved flag bit */
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 12, &nr_out));
    bad[4] = WAL_COL_SINGLE | WAL_COL_VAL4;
    bad[5] = 4; /* pad > 3 */
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 16, &nr_out));
    bad[5] = 0;
    bad[6] = 1; /* reserved != 0 */
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 12, &nr_out));
    bad[6] = 0;
    store32(bad + 12, 16); /* wrong uncomp_len */
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 12, &nr_out));
    store32(bad + 12, 12);
    bad[4] = WAL_COL_VAL4; /* !SINGLE with cs != 0 */
    store32(bad + 8, 5);
    store32(bad + 12, 16);
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 16, &nr_out));
    /* non-zero pad byte rejected */
    memset(bad, 0, sizeof bad);
    store32(bad, 1);
    bad[4] = WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_ZSTD;
    bad[5] = 1;
    store32(bad + 12, 12);
    bad[WAL_COL_HDR + 3] = 0x01;
    CHECK(!wal_col_header_valid(bad, WAL_COL_HDR + 4, &nr_out));
    /* corrupt ZSTD body rejected by wal_col_decode */
    bad[WAL_COL_HDR + 3] = 0;
    bad[WAL_COL_HDR] = 0xff;
    wal_col_rows cr;
    CHECK(wal_col_decode(bad, WAL_COL_HDR + 4, NULL, &cr) == TSDB_ERR_CORRUPT);

    /* On-disk corrupt WAL_KIND_COL through eng_open: (a) resealed corrupt ZSTD body, (b) unknown series id */
    for (int mode = 0; mode < 2; mode++) {
        char cdir[PATH_MAX + 32];
        fresh(mode == 0 ? "wal-col-badz" : "wal-col-badsid", cdir, sizeof cdir);
        eng *cdb = NULL;
        CHECK(open_eng(cdir, false, false, &cdb) == 0);
        uint32_t sid0 = 0;
        CHECK(eng_series(cdb, "s0", TSDB_FLOAT32, &sid0) == 0);
        CHECK(eng_close(cdb) == 0);
        char seg[PATH_MAX + 64];
        snprintf(seg, sizeof seg, "%s/wal_0000000000000001.log", cdir);
        uint8_t wrec[WAL_HDR + WAL_COL_HDR + 12];
        memset(wrec, 0, sizeof wrec);
        size_t plen = mode == 0 ? (WAL_COL_HDR + 4) : (WAL_COL_HDR + 12);
        store32(wrec, (uint32_t)plen | ((uint32_t)WAL_KIND_COL << 28));
        uint64_t f1 = 1;
        memcpy(wrec + 16, &f1, 8);
        uint8_t *ch = wrec + WAL_HDR;
        store32(ch, 1);
        if (mode == 0) {
            ch[4] = WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_ZSTD;
            store32(ch + 12, 12);
            ch[WAL_COL_HDR] = 0xff; /* invalid ZSTD magic */
        } else {
            ch[4] = WAL_COL_SINGLE | WAL_COL_VAL4;
            store32(ch + 8, 999); /* unknown series id */
            store32(ch + 12, 12);
        }
        wal_reseal(wrec, 1, 0);
        int wfd = open(seg, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        CHECK(wfd >= 0);
        CHECK(write(wfd, wrec, WAL_HDR + plen) == (ssize_t)(WAL_HDR + plen));
        close(wfd);
        if (mode == 0) {
            /* a read-only open skips wal_check_segment, so the replay itself must say why it refuses. Without
             * MANIFEST a reader replays the directory (wal_open); with it, it follows (tail_segment_fd, below) */
            char mpath[PATH_MAX + 48];
            snprintf(mpath, sizeof mpath, "%s/MANIFEST", cdir);
            CHECK(unlink(mpath) == 0);
            struct ro_open_arg oa = {cdir, false, NULL};
            int orc = 0;
            char *msg = stderr_of(ro_open_call, &oa, &orc);
            const char *want_ro = "tsdb: WAL segment wal_0000000000000001.log: the columnar record at offset 0 does "
                                  "not decode";
            CHECK(orc == TSDB_ERR_CORRUPT && oa.db == NULL);
            CHECK(msg && strstr(msg, want_ro));
            if (!(msg && strstr(msg, want_ro)))
                fprintf(stderr, "  read-only open printed: %s\n", msg ? msg : "(nothing)");
            free(msg);
        }
        cdb = NULL;
        CHECK(open_eng(cdir, false, false, &cdb) == TSDB_ERR_CORRUPT);
        CHECK(cdb == NULL);
    }

    /* A follower tailing a segment meets such a record after its open: it says so, once */
    {
        char fdir[PATH_MAX + 32];
        fresh("wal-col-follow", fdir, sizeof fdir);
        eng *w = NULL;
        CHECK(open_eng(fdir, false, false, &w) == 0);
        uint32_t sid0 = 0;
        CHECK(w && eng_series(w, "s0", TSDB_FLOAT32, &sid0) == 0);
        /* the writer stays open: its active segment (the one MANIFEST names) is where the follower tails */
        uint64_t aseq = w ? w->wal_seq : 0;
        /* follow=false: no follower thread whose own poll could print the line (once) before stderr_of looks; a
         * reader with MANIFEST still tails (src/db.c), and eng_refresh polls it here */
        struct ro_open_arg oa = {fdir, false, NULL};
        CHECK(open_eng(fdir, true, false, &oa.db) == 0);
        char seg[PATH_MAX + 128], segname[64];
        snprintf(segname, sizeof segname, "wal_%016" PRIx64 ".log", aseq);
        snprintf(seg, sizeof seg, "%s/%s", fdir, segname);
        uint8_t wrec[WAL_HDR + WAL_COL_HDR + 4];
        memset(wrec, 0, sizeof wrec);
        store32(wrec, (uint32_t)(WAL_COL_HDR + 4) | ((uint32_t)WAL_KIND_COL << 28));
        uint64_t f1 = 1;
        memcpy(wrec + 16, &f1, 8);
        uint8_t *ch = wrec + WAL_HDR;
        store32(ch, 1);
        ch[4] = WAL_COL_SINGLE | WAL_COL_VAL4 | WAL_COL_ZSTD;
        store32(ch + 12, 12);
        ch[WAL_COL_HDR] = 0xff; /* invalid ZSTD magic */
        wal_reseal(wrec, aseq, 0);
        int wfd = open(seg, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        CHECK(wfd >= 0 && write(wfd, wrec, sizeof wrec) == (ssize_t)sizeof wrec);
        if (wfd >= 0)
            close(wfd);
        int r1 = 0, r2 = 0;
        char *m1 = oa.db ? stderr_of(refresh_call, oa.db, &r1) : NULL;
        char *m2 = oa.db ? stderr_of(refresh_call, oa.db, &r2) : NULL;
        char want[160];
        snprintf(want, sizeof want, "follower: WAL segment %s: the columnar record at offset 0", segname);
        CHECK(m1 && strstr(m1, want));
        CHECK(m2 && !strstr(m2, "columnar record")); /* once */
        CHECK(r1 == TSDB_ERR_CORRUPT && r2 == TSDB_ERR_CORRUPT);
        if (!(m1 && strstr(m1, "columnar record")))
            fprintf(stderr, "  follower refresh printed: %s (rc %d)\n", m1 ? m1 : "(nothing)", r1);
        free(m1);
        free(m2);
        if (oa.db)
            eng_close(oa.db);
        if (w)
            eng_close(w); /* whatever it makes of the planted record: the follower's line is what is checked */
    }

    printf("  compressed columnar WAL_KIND_COL: single/multi-series, 64-bit ts, !ZSTD fallback, bool/state/nulls, "
           "interleaved, replay, follower & eng_open corrupt checks ok\n");
}

/* After a power loss: the open works and the next number is above every number a caller was told. */
static bool bound_holds(const char *dir, const char *ackfile, int k, const char *what)
{
    eng *db;
    int rc = open_eng(dir, false, false, &db);
    if (rc != 0) {
        fprintf(stderr, "  %s, step %d: the open failed: %d\n", what, k, rc);
        failures++;
        return false;
    }
    uint64_t next = fno_of(db), mx = max_ack(ackfile);
    bool ok = next > mx;
    if (!ok) {
        fprintf(stderr, "  %s, step %d: the next number is %" PRIu64 ", not above the acknowledged %" PRIu64 "\n", what,
                k, next, mx);
        failures++;
    }
    /* and what it hands out now is above them as well */
    uint64_t f = marker(db, 1);
    CHECK(f > mx);
    CHECK(eng_close(db) == 0);
    return ok;
}

static void test_power_loss(void)
{
    if (access(SHIM, R_OK) != 0) {
        failures += tr_crashfs_missing("power loss", SHIM);
        return;
    }
    char dir[PATH_MAX + 32], ackf[PATH_MAX + 32];
    snprintf(ackf, sizeof ackf, "%s/pl.ack", S);
    int crashes = 0, finished = 0;
    /* rows, a flush, a drop, markers: power lost at each step, with unsynced data torn at random */
    for (int k = 0; k < 600 && !finished; k++) {
        fresh("pl-history", dir, sizeof dir);
        unlink(ackf);
        int code = run_child("history", dir, ackf, true, k, k + 1);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        crashes += code == 99;
        finished = code == 0;
        bound_holds(dir, ackf, k, "history");
    }
    CHECK(finished && crashes > 30);
    int c1 = crashes;
    /* a segment of markers only, left by a process that did not close, replayed by an open that loses power at each
       of its steps (the replay unlinks the segment: FNO must hold its end first) */
    crashes = finished = 0;
    for (int k = 0; k < 400 && !finished; k++) {
        fresh("pl-open", dir, sizeof dir);
        unlink(ackf);
        CHECK(run_child("markers", dir, ackf, false, -1, 0) == 0);
        int code = run_child("open", dir, ackf, true, k, k + 7);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        crashes += code == 99;
        finished = code == 0;
        bound_holds(dir, ackf, k, "open");
    }
    CHECK(finished && crashes > 5);
    int c2 = crashes;
    /* compressed columnar WAL_KIND_COL batches + flush under power loss with random tearing */
    crashes = finished = 0;
    for (int k = 0; k < 600 && !finished; k++) {
        fresh("pl-col", dir, sizeof dir);
        unlink(ackf);
        int code = run_child("col", dir, ackf, true, k, k + 13);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        crashes += code == 99;
        finished = code == 0;
        bound_holds(dir, ackf, k, "col");
    }
    CHECK(finished && crashes > 20);
    printf("  power lost at each of %d steps of rows, a flush, a drop and markers, %d steps of open replay, and %d "
           "steps of WAL_KIND_COL batches: the next number is above every acknowledged one\n", c1, c2, crashes);
}

static void set_mutant(const char *mutant)
{
    eng_test_mutant = strcmp(mutant, "reuse") == 0      ? MUT_FNO_REUSE
                      : strcmp(mutant, "manifest") == 0 ? MUT_FNO_MANIFEST_ONLY
                      : strcmp(mutant, "markers") == 0  ? MUT_MARKER_ROWS
                      : strcmp(mutant, "nosync") == 0   ? MUT_FNO_NOSYNC
                      : strcmp(mutant, "flushclose") == 0 ? MUT_FLUSH_NOCLOSE
                      : strcmp(mutant, "walclock") == 0   ? MUT_WALSYNC_FROM_ZERO
                                                        : MUT_NONE;
    if (eng_test_mutant == MUT_NONE) {
        fprintf(stderr, "unknown mutant %s\n", mutant);
        exit(2);
    }
    setenv("TSDB_FNO_MUTANT", mutant, 1); /* the processes the shim kills run the same bug */
}

int main(int argc, char **argv)
{
    th_watchdog("test_fno", 1200);
    if (argc >= 5 && strcmp(argv[1], "--child") == 0) {
        if (getenv("TSDB_FNO_MUTANT"))
            set_mutant(getenv("TSDB_FNO_MUTANT"));
        child_run(argv[2], argv[3], argv[4]);
        return 0;
    }
    const char *scratch = "/tmp", *mutant = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc)
            mutant = argv[++i];
        else
            scratch = argv[i];
    }
    char tmpl[PATH_MAX];
    snprintf(tmpl, sizeof tmpl, "%s/test-fno.XXXXXX", scratch);
    if (!mkdtemp(tmpl)) {
        perror("mkdtemp");
        return 1;
    }
    snprintf(S, sizeof S, "%s", tmpl);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    if (mutant)
        set_mutant(mutant);
    if (eng_test_mutant == MUT_FNO_NOSYNC) { /* only the power-loss sweeps can see this one: a clean close is fine */
        test_power_loss();
    } else {
        test_reopen();
        test_history();
        test_replay_markers();
        test_wal_books();
        test_wal_col();
        test_wal_split();
        test_wal_clock();
        test_wal_cadence();
        test_wal_sync_during_flush();
        test_flusher_start_fail();
        test_wal_flush_tail();
        test_wal_races();
        test_sync_far_stays();
        if (!mutant) {
            test_slots();
            test_damaged_newest();
            test_number_guards();
            test_limits();
            test_requires();
            test_empty_volume();
            test_power_loss();
        }
    }
    sh("rm -rf '%s'", S);
    if (failures)
        fprintf(stderr, "%d fno checks FAILED\n", failures);
    else
        printf("fno tests passed%s\n", tr_skips());
    return failures ? 1 : 0;
}
