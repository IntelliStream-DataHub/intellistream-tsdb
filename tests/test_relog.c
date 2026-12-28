/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The re-log of a volume that comes back from a storage outage (src/memtable.c wal_relog, ha.md 15.5 step 4): every row is
 * there once, whatever happens on the way. A series that keeps several rows per timestamp and a counter show a row that is
 * there twice; a series with one row per timestamp shows which of two writes won.
 *
 * The fixture, in a volume beside the root, has two memtables: the first one's flush failed and left it waiting (its parts
 * could not be made), so there are two segments to write again.
 *   dup   (float64, several rows per timestamp): 20 rows in the first, 10 more at the same timestamps in the second
 *   ctr   (counter): deltas of 15 in the first, 100 in the second
 *   uniq  (float32, one row per timestamp): 0..9 -> 1 in the first, 5..14 -> 2 in the second
 *   sent  (counter): one idempotent write in the second, acknowledged and not synced. Whatever a power cut leaves, its client
 *         sends it again and it is there once: the table of these writes (SESSIONS) and the rows change together.
 *
 *  - power: a child quiesces and reopens the volume under crashfs, the power lost before every tracked operation, with the
 *    unsynced directory operations kept at random and then each lost in turn (as tests/test_drops.c). The rows were synced
 *    before the outage: all of them must be there, once. The bug: all rows went to one new segment, and a power cut
 *    before the old ones were unlinked left both.
 *  - power, lost: the storage lost both segments meanwhile, so that only the memory has the rows, and the first reopen
 *    fails (a part file that is none). Each memtable's rows are there whole or not at all until that reopen returned;
 *    from then on they are all there, also while a second reopen writes them again.
 *  - power, named / halfway / done: the storage lost both segments, and the first attempt failed late: when it syncs the
 *    name of RELOG, the file that makes the new ones count; between the renames of the two segments; when it syncs that RELOG
 *    is gone. The power goes during the second one, which writes the same files again.
 *  - power, restart: the process was killed at the first of these three, and the power goes during the next open: the name of
 *    RELOG may be in the page cache only when that open goes on from it.
 *  - rolled: the flush that failed had renamed its parts: the open rolls it forward, and the segment is not replayed
 *    into them.
 *  - numbers: the numbers of the log do not go back, though the re-log writes fewer rows than the log had numbers.
 *  - follower: a reader that had read the segment does not read on in the file that took its name, not even when it cannot
 *    read the start of it, nor when that file begins with the same record; and one that has seen no row of a segment goes
 *    on in the new file.
 *  - power, feed: the change feed is on and the first reopen failed after its replay, when the segments had their fwal_
 *    names.
 *  - silly: the crash falls between the two steps in which the Linux NFS client replaces a file that it has open: there is
 *    no segment then, only the file that was to take its place, and RELOG (a damaged one of these files, or SESSIONS.relog:
 *    then the open refuses and changes nothing).
 *  - half: that rename failed between the two steps, and the next attempt dies in the middle of its writing: the first one's
 *    set, which counts, must still be whole.
 *  - spoiled: the storage damages the files of an attempt that failed halfway: the next one does not need them. It takes the
 *    idempotent writes from SESSIONS.relog, though, where SESSIONS has just lost its name (NFS again).
 *  - order: both segments torn, killed after the first is replaced: the volume must still open.
 *  - came_back: so does it when the storage shows the old log again meanwhile, which matches what the memory knows.
 *  - refused: a write that was refused because its sync failed does not come back.
 *  - sessions: an idempotent write that is sent again after a kill during the re-log is applied once.
 *  - resent: so is one that was refused though it had reached the disk, and that a reopen that failed had replayed.
 *  - series: SERIES went back too; a kill after the first segment leaves a volume that opens.
 *  - closed: the reopen fails and the database is closed: nothing is flushed beside the rows that the attempt made parts of,
 *    what only the memory has goes into the log, or the close returns an error; and the stopped engine is not resumed.
 *  - retried: with the feed on and a reopen that failed after its replay, no segment stays, and dropped rows stay gone.
 *  - links: the parts of large inserts whose commits are left out of the new log lose their links.
 *  - sealed: a segment of markers whose sealing failed is written again too.
 * Failures print the words in capitals that the mutant runs in the Makefile require.
 *
 *   ./build/test_relog [scratch dir]
 *   ./build/test_relog --no-cuts [scratch dir]          all but the sweeps of power cuts
 *   ./build/test_relog --mutant NAME [scratch dir]      must fail (set_mutant has the names)
 */
#define _GNU_SOURCE
#include "internal.h"
#include "feedlog.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "scratch.h"
#include "watchdog.h"

extern int follow_test_mutant, follow_test_head_eio;

static int failures;
static const char *mutant = "none";
static bool planted; /* one of the mistakes: run only what must catch it, and stop at the first proof */
#define DIR_MAX 1200 /* a directory of the test; the names in it fit PATH_MAX */
static char S[1024], SELF[PATH_MAX], SHIM[PATH_MAX];

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                    \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static void sh(const char *fmt, const char *a, const char *b)
{
    char cmd[3 * PATH_MAX];
    snprintf(cmd, sizeof cmd, fmt, a, b);
    if (system(cmd) != 0) {
        fprintf(stderr, "command failed: %s\n", cmd);
        failures++;
    }
}

static bool set_mutant(const char *m)
{
    static const struct { const char *name; int v; } t[] = {{"none", MUT_NONE}, {"newseg", MUT_RELOG_NEWSEG},
        {"nosync", MUT_RELOG_NOSYNC}, {"nodirsync", MUT_RELOG_NODIRSYNC}, {"noend", MUT_RELOG_NOEND},
        {"nofinish", MUT_RELOG_NOFINISH}, {"keepopen", MUT_RELOG_KEEPOPEN}, {"noendsync", MUT_RELOG_NOENDSYNC},
        {"refused", MUT_RELOG_REFUSED}, {"nosess", MUT_RELOG_NOSESS}, {"latedicts", MUT_RELOG_LATEDICTS},
        {"keepfwal", MUT_RELOG_KEEPFWAL}, {"nofirst", MUT_RELOG_NOFIRST}, {"sealforget", MUT_SEAL_FORGET},
        {"oldsess", MUT_RELOG_OLDSESS}, {"sessfirst", MUT_RELOG_SESSFIRST}, {"direct", MUT_RELOG_DIRECT},
        {"cached", MUT_RELOG_CACHED}, {"dropbad", MUT_RELOG_DROPBAD}, {"sessbad", MUT_RELOG_SESSBAD},
        {"sessgone", MUT_RELOG_SESSGONE}, {"once", MUT_RELOG_ONCE},
        {"haltflush", MUT_HALT_FLUSH}, {"haltnosave", MUT_HALT_NOSAVE}, {"haltresume", MUT_HALT_RESUME}};
    static const char *const follow[] = {"readon", "headguess", "standstill", "sameino"}; /* follow_test_mutant 6 to 9 */
    mutant = m;
    for (int i = 0; i < 4; i++)
        if (strcmp(m, follow[i]) == 0) {
            follow_test_mutant = 6 + i;
            return true;
        }
    for (size_t i = 0; i < sizeof t / sizeof *t; i++)
        if (strcmp(m, t[i].name) == 0) {
            eng_test_mutant = t[i].v;
            return true;
        }
    return false;
}

static tsdb_options opts(int wal_sync_ms)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.wal_sync_ms = wal_sync_ms;
    o.merge_threads = 0;
    o.partition_classes = 0;
    o.flush_interval_ms = 1000000;
    return o;
}

typedef struct {
    tsdb_sid dup, ctr, uniq, sent; /* sent: a counter that takes one idempotent write */
} ids;

static tsdb *open_db(const char *dir, int wal_sync_ms, ids *s)
{
    char root[PATH_MAX], vol[PATH_MAX];
    snprintf(root, sizeof root, "%s/root", dir);
    snprintf(vol, sizeof vol, "%s/vol", dir);
    tsdb_options o = opts(wal_sync_ms);
    tsdb *db = NULL;
    uint32_t v;
    if (tsdb_open(root, &o, &db) != 0)
        return NULL;
    if (tsdb_volume_add(db, vol, &v) != 0 || tsdb_series_create_ex(db, "dup", TSDB_FLOAT64, vol, 0, &s->dup) != 0 ||
        tsdb_series_create_ex(db, "ctr", TSDB_COUNTER, vol, 0, &s->ctr) != 0 ||
        tsdb_series_create_ex(db, "uniq", TSDB_FLOAT32, vol, TSDB_SERIES_UNIQUE_TS, &s->uniq) != 0 ||
        tsdb_series_create_ex(db, "sent", TSDB_COUNTER, vol, 0, &s->sent) != 0) {
        tsdb_close(db);
        return NULL;
    }
    return db;
}

/* One batch per series: small, so it goes through the log. */
static int put(tsdb *db, const ids *s, bool second)
{
    int64_t ts[20], deltas[20];
    double d[20];
    float f[20];
    tsdb_sid id[20];
    const size_t ndup = second ? 10 : 20;
    int rc = 0;
    for (size_t i = 0; i < ndup; i++)
        ts[i] = (int64_t)(i % 10), d[i] = second ? 2 : 1, id[i] = s->dup;
    rc = tsdb_insert_values(db, id, ts, &(tsdb_values){TSDB_FLOAT64, d, NULL}, ndup);
    for (size_t i = 0; i < 15; i++) /* three deltas at each of five timestamps: put together by the re-log */
        ts[i] = (int64_t)(i % 5), deltas[i] = second ? (i == 0 ? 86 : 1) : 1, id[i] = s->ctr;
    if (rc == 0)
        rc = tsdb_insert_values(db, id, ts, &(tsdb_values){TSDB_COUNTER, deltas, NULL}, 15);
    for (size_t i = 0; i < 10; i++)
        ts[i] = (int64_t)i + (second ? 5 : 0), f[i] = second ? 2 : 1;
    return rc ? rc : tsdb_insert_series(db, s->uniq, ts, f, 10);
}

/* An idempotent write, the same one every time. */
static const tsdb_write_idemp once = {.session = {1, 2, 3}, .seq = 1};
static int add_seven(tsdb *db, tsdb_sid ctr)
{
    const int64_t t = 5, seven = 7;
    tsdb_set_write_idemp(&once);
    int rc = tsdb_insert_values(db, &ctr, &t, &(tsdb_values){TSDB_COUNTER, &seven, NULL}, 1);
    tsdb_set_write_idemp(NULL);
    return rc;
}

/* What its client sees who sends it again: it is there once, whether it was before or not. */
static bool sent_once(tsdb *db, tsdb_sid ctr, const char *what)
{
    int64_t total = -1;
    const bool ok = add_seven(db, ctr) == 0 && tsdb_counter_total(db, ctr, 0, 1000, &total) == 0 && total == 7;
    if (!ok)
        printf("  %s: %s (a total of %lld, 7 is right)\n", what, total > 7 ? "APPLIED TWICE" : "CALLED APPLIED, AND NOT THERE",
               (long long)total);
    return ok;
}

/* A flush that fails before it names anything: the names of its next temporary parts are taken by directories. */
static int fail_a_flush(tsdb *db, const char *vol, eng *g)
{
    char p[64][PATH_MAX + 64];
    unsigned n = atomic_load(&g->tmp_counter);
    for (unsigned i = 0; i < 64; i++) {
        snprintf(p[i], sizeof p[i], "%s/tmp_%d_%u.part", vol, (int)getpid(), n + i);
        if (mkdir(p[i], 0755) != 0)
            return -1;
    }
    int rc = tsdb_flush(db);
    for (unsigned i = 0; i < 64; i++)
        rmdir(p[i]);
    return rc != 0 && eng_check(g) == 0 && g->nflushing == 1 ? 0 : -1;
}

/* The fixture in dir, its rows durable: two segments, one memtable waiting. The idempotent write is not durable. */
static tsdb *fixture(const char *dir, ids *s, bool feed)
{
    char vol[PATH_MAX];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    tsdb *db = open_db(dir, 1000000, s);
    if (!db)
        return NULL;
    eng *g = feed_volume_ref(db, 1);
    int rc = (feed && tsdb_feed_enable(db, NULL)) || put(db, s, false) || !g || fail_a_flush(db, vol, g) ||
             put(db, s, true) || eng_commit(g) || add_seven(db, s->sent);
    if (g)
        feed_volume_unref(&g);
    if (rc) {
        tsdb_close(db);
        return NULL;
    }
    return db;
}

struct seen {
    size_t dup, uniq, ones, twos;
    int64_t ctr;
};

static int see_dup(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts, (void)v;
    ((struct seen *)ctx)->dup += n;
    return 0;
}

static int see_uniq(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    struct seen *x = ctx;
    (void)ts;
    for (size_t i = 0; i < n; i++) {
        x->uniq++;
        x->ones += ((const float *)v->values)[i] == 1;
        x->twos += ((const float *)v->values)[i] == 2;
    }
    return 0;
}

static int look(tsdb *db, const ids *s, struct seen *x)
{
    memset(x, 0, sizeof *x);
    int rc = tsdb_query_values(db, s->dup, 0, 1000, NULL, see_dup, x);
    rc = rc ? rc : tsdb_query_values(db, s->uniq, 0, 1000, NULL, see_uniq, x);
    return rc ? rc : tsdb_counter_total(db, s->ctr, 0, 1000, &x->ctr);
}

static bool all_once(const struct seen *x)
{
    return x->dup == 30 && x->ctr == 115 && x->uniq == 15 && x->ones == 5 && x->twos == 10;
}

/* Each memtable's rows whole or not at all. */
static bool some_once(const struct seen *x)
{
    const bool a = x->dup >= 20, b = x->dup % 20 == 10;
    return x->dup <= 30 && x->ctr == (a ? 15 : 0) + (b ? 100 : 0) && x->twos == (b ? 10u : 0) &&
           x->ones == (a ? b ? 5u : 10u : 0) &&
           x->uniq == x->ones + x->twos;
}

/* Files of the volume in dir that begin and end so. */
static int count_files(const char *dir, const char *begin, const char *end)
{
    char vol[PATH_MAX];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    DIR *d = opendir(vol);
    int n = 0;
    struct dirent *e;
    while (d && (e = readdir(d))) {
        const size_t len = strlen(e->d_name), el = strlen(end);
        n += strncmp(e->d_name, begin, strlen(begin)) == 0 && len >= el && strcmp(e->d_name + len - el, end) == 0;
    }
    if (d)
        closedir(d);
    return d ? n : -1;
}

static bool judge(const char *dir, bool all, const char *what)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/vol/p0_900_900_0.part", dir); /* what made a reopen fail */
    unlink(p);
    ids s;
    struct seen x;
    tsdb *db = open_db(dir, 0, &s);
    if (!db || look(db, &s, &x) != 0) {
        printf("  %s: the open or a query failed\n", what);
        if (db)
            tsdb_close(db);
        return false;
    }
    /* the new segment of this open, and no other */
    const int temps = count_files(dir, "wal_", ".relog") + count_files(dir, "wal_", ".tmp") +
                      count_files(dir, "RELOG", "") + count_files(dir, "SESSIONS.", ""),
              segs = count_files(dir, "wal_", ".log");
    const bool rows = all ? all_once(&x) : some_once(&x), sent = sent_once(db, s.sent, what);
    if (!rows)
        printf("  %s: %s (%zu rows of 30, a count of %lld of 115, %zu + %zu of 5 + 10)\n", what,
               x.dup > 30 || x.ctr > 115 ? "ROWS TWICE" : "ROWS LOST", x.dup, (long long)x.ctr, x.ones, x.twos);
    if (temps != 0 || segs != 1)
        printf("  %s: FILES LEFT (%d temporaries, %d segments)\n", what, temps, segs);
    tsdb_close(db);
    return rows && sent && temps == 0 && segs == 1;
}

/* --------------------------------------------------------------- power */

static void touch(const char *path)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd >= 0)
        close(fd);
}

static int empty_log(const char *vol, uint64_t seq) /* the storage lost what it had acknowledged */
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/wal_%016" PRIx64 ".log", vol, seq);
    int fd = open(p, O_WRONLY | O_CLOEXEC);
    int rc = fd < 0 || ftruncate(fd, 0) != 0 || fsync(fd) != 0;
    if (fd >= 0)
        close(fd);
    return rc;
}

/* What the volume goes through before the reopen that the power cuts fall into. */
enum mode { KEPT, LOST, FEED, NAMED, HALFWAY, DONE, RESTART, MODES };
static const char *const mode_name[] = {"kept", "lost", "feed", "named", "halfway", "done", "restart"};

/* DIR is the crashfs root. PREFIX.begun: the volume is quiesced (and its log lost); PREFIX.held: from here on all rows must
 * be there. */
static int child_main(const char *dir, const char *prefix, enum mode mode)
{
    char vol[PATH_MAX], begun[PATH_MAX + 16], held[PATH_MAX + 16], bad[PATH_MAX + 64];
    snprintf(vol, sizeof vol, "%s/vol", dir);
    snprintf(begun, sizeof begun, "%s.begun", prefix);
    snprintf(held, sizeof held, "%s.held", prefix);
    snprintf(bad, sizeof bad, "%s/p0_900_900_0.part", vol);
    ids s;
    tsdb *db = fixture(dir, &s, mode == FEED);
    if (!db)
        return 2;
    eng *g = feed_volume_ref(db, 1);
    const uint64_t s1 = g->flushing[0]->wal_seq, s2 = g->active->wal_seq;
    feed_volume_unref(&g);
    if (tsdb_volume_quiesce(db, 1) != 0 || tsdb_volume_idle(db, 1, 10000) != 0)
        return 3;
    tsdb_volume_report rep;
    if (mode >= NAMED) {
        eng_test_relog_fail = mode == RESTART ? RELOG_FAIL_NAMED : RELOG_FAIL_NAMED + (int)(mode - NAMED);
        if (empty_log(vol, s1) || empty_log(vol, s2) || tsdb_volume_reopen(db, 1, &rep) == 0 || eng_test_relog_fail != 0 ||
            count_files(dir, "RELOG", "") != (mode != DONE))
            return 4;
        if (mode == HALFWAY || mode == DONE)
            touch(held);
        touch(begun);
    } else if (mode == LOST) {
        if (empty_log(vol, s1) || empty_log(vol, s2))
            return 4;
        touch(bad);
        touch(begun);
        if (tsdb_volume_reopen(db, 1, &rep) == 0)
            return 5;
        touch(held);
        unlink(bad);
    } else {
        eng_test_flusher_fail = mode == FEED; /* the first reopen ends after its replay */
        if (mode == FEED && (tsdb_volume_reopen(db, 1, &rep) == 0 || count_files(dir, "fwal_", ".log") != 2))
            return 5;
        touch(held);
        touch(begun);
    }
    if (mode == RESTART) {
        eng_test_close_nosave = true; /* its close writes nothing, as if it had been killed */
        tsdb_close(db);
        eng_test_close_nosave = false;
        if (!(db = open_db(dir, 0, &s)))
            return 6;
    } else if (tsdb_volume_reopen(db, 1, &rep) != 0 || rep.diverged || rep.relogged_rows != 30 + 10 + 20 + 1 ||
               /* with the feed on, the reopen that failed had renamed the segments (fwal_): their names are missing */
               rep.wal_mismatch != (mode != KEPT)) {
        return 6;
    }
    touch(held);
    struct seen x;
    if (look(db, &s, &x) != 0 || !all_once(&x))
        return 7;
    tsdb_close(db);
    return 0;
}

static int run_child(const char *dir, const char *prefix, enum mode mode, int warmup, int seed, int undo, const char *count)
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
        execl(SELF, "test_relog", "--child", dir, prefix, mode_name[mode], mutant, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

struct run {
    char dir[DIR_MAX], prefix[DIR_MAX], count[DIR_MAX], begun[PATH_MAX], held[PATH_MAX];
};

static int one_run(struct run *r, const char *tag, enum mode mode, int w, int seed, int undo)
{
    snprintf(r->dir, sizeof r->dir, "%s/%s", S, tag);
    snprintf(r->prefix, sizeof r->prefix, "%s/%s-mark", S, tag);
    snprintf(r->count, sizeof r->count, "%s/%s-undo", S, tag);
    snprintf(r->begun, sizeof r->begun, "%s.begun", r->prefix);
    snprintf(r->held, sizeof r->held, "%s.held", r->prefix);
    sh("rm -rf '%s'%s", r->dir, "");
    unlink(r->begun);
    unlink(r->held);
    unlink(r->count);
    CHECK(mkdir(r->dir, 0755) == 0);
    return run_child(r->dir, r->prefix, mode, w, seed, undo, r->count);
}

/* Every operation from the quiesce on, one of `of` workers. The steps before that belong to the fixture. */
static int sweep_part(enum mode mode, int from, int part, int of)
{
    char tag[32], what[128];
    snprintf(tag, sizeof tag, "w%d%d", (int)mode, part);
    char found[PATH_MAX];
    snprintf(found, sizeof found, "%s/found", S);
    int bad = 0, runs = 0;
    /* the second attempts have few operations, whose losses one by one say most */
    const int seeds = mode >= NAMED && mode <= DONE ? 1 : 3, enough = planted ? 1 : 3;
    for (int w = from + part; w < from + 2000 && bad < enough; w += of) {
        bool ended = false;
        for (int run = 0, nundo = strcmp(mutant, "nosync") == 0 ? 0 : 1; run < seeds + nundo && bad < enough; run++) {
            if (planted && access(found, F_OK) == 0)
                return 0; /* another worker has caught the planted bug */
            const int seed = run < seeds ? run : 0, undo = run < seeds ? -1 : run - seeds;
            struct run r;
            int st = one_run(&r, tag, mode, w, seed, undo);
            runs++;
            if (undo == 0) {
                FILE *cf = fopen(r.count, "r");
                if (!cf || fscanf(cf, "%d", &nundo) != 1 || nundo < 1)
                    nundo = 1; /* no loss (the child ended) or nothing unsynced: the one run */
                if (cf)
                    fclose(cf);
            }
            ended = ended || st == 0;
            snprintf(what, sizeof what, "%s: power lost before operation %d (seed %d, undo %d)", mode_name[mode], w, seed,
                     undo);
            if (st != 0 && st != 99) {
                printf("  %s: the child exited with %d\n", what, st);
                bad++;
            } else if (access(r.begun, F_OK) == 0 && !judge(r.dir, access(r.held, F_OK) == 0, what)) {
                bad++;
            }
        }
        if (ended)
            break;
    }
    if (bad)
        touch(found);
    printf("  %s, worker %d: %d runs, %d bad\n", mode_name[mode], part, runs, bad);
    return bad;
}

static void sweep(enum mode mode)
{
    /* the first operation after the quiesce: the steps before it are the fixture's */
    int lo = 0, hi = 1;
    struct run r;
    for (;; hi *= 2) {
        int st = one_run(&r, "find", mode, hi, 0, -1);
        if (access(r.begun, F_OK) == 0 || hi > 100000)
            break;
        if (st != 99) {
            printf("  the child exited with %d before the outage\n", st);
            failures++;
            return;
        }
        lo = hi;
    }
    while (hi - lo > 1) {
        int mid = (lo + hi) / 2;
        one_run(&r, "find", mode, mid, 0, -1);
        *(access(r.begun, F_OK) == 0 ? &hi : &lo) = mid;
    }
    const int from = hi > 3 ? hi - 3 : 0; /* the engine's threads may shift the count by one */
    enum { WORKERS = 8 };
    pid_t pid[WORKERS];
    fflush(stdout);
    for (int i = 0; i < WORKERS; i++)
        if ((pid[i] = fork()) == 0) {
            failures = 0;
            int bad = sweep_part(mode, from, i, WORKERS);
            fflush(stdout);
            _exit(bad || failures ? 1 : 0);
        }
    for (int i = 0; i < WORKERS; i++) {
        int st = -1;
        CHECK(pid[i] > 0 && waitpid(pid[i], &st, 0) == pid[i] && WIFEXITED(st) && WEXITSTATUS(st) == 0);
    }
}

/* ---------------------------------------------------- a flush rolled forward */

/* What the open finds after a flush that failed once its parts had their names: those parts, and the segment. */
static void rolled(void)
{
    char dir[DIR_MAX], vol[PATH_MAX], copy[DIR_MAX];
    snprintf(dir, sizeof dir, "%s/rolled", S);
    snprintf(vol, sizeof vol, "%s/vol", dir);
    snprintf(copy, sizeof copy, "%s/rolled-copy", S);
    CHECK(mkdir(dir, 0755) == 0);
    ids s;
    tsdb *db = fixture(dir, &s, false);
    CHECK(db != NULL);
    if (!db)
        return;
    eng *g = feed_volume_ref(db, 1), *e = NULL;
    const uint64_t s2 = g->active->wal_seq;
    feed_volume_unref(&g);
    CHECK(tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 10000) == 0);
    sh("cp -a '%s' '%s'", vol, copy);
    CHECK(empty_log(copy, s2) == 0); /* the copy's open makes the parts of the first memtable alone */
    tsdb_options o = opts(0);
    CHECK(eng_open(copy, &o, &e) == 0 && eng_close(e) == 0);
    sh("cp -a '%s'/p*.part '%s'/", copy, vol);
    tsdb_volume_report rep;
    struct seen x;
    CHECK(tsdb_volume_reopen(db, 1, &rep) == 0 && !rep.diverged && look(db, &s, &x) == 0);
    if (!all_once(&x))
        printf("  rolled: ROWS TWICE (%zu rows of 30, a count of %lld of 115)\n", x.dup, (long long)x.ctr), failures++;
    tsdb_close(db);
    CHECK(judge(dir, true, "rolled, opened again"));
    printf("  a flush that failed after its renames: its segment is not replayed into its parts\n");
}

/* ------------------------------------------------------------- numbers */

static char image_of[PATH_MAX], image[DIR_MAX];
static int images;
static void take_image(void)
{
    if (images++ == 1) /* both segments are written again */
        sh("cp -a '%s' '%s'", image_of, image);
}

static uint64_t next_number(const char *dir)
{
    eng *e = NULL;
    tsdb_options o = opts(0);
    if (eng_open(dir, &o, &e) != 0)
        return 0;
    uint64_t n = e->fno_next;
    eng_close(e);
    return n;
}

static void numbers(void)
{
    char dir[DIR_MAX];
    snprintf(dir, sizeof dir, "%s/numbers", S);
    snprintf(image_of, sizeof image_of, "%s/vol", dir);
    snprintf(image, sizeof image, "%s/numbers-image", S);
    CHECK(mkdir(dir, 0755) == 0);
    ids s;
    tsdb *db = fixture(dir, &s, false);
    CHECK(db != NULL);
    if (!db)
        return;
    eng *g = feed_volume_ref(db, 1);
    const uint64_t before = g->fno_next;
    feed_volume_unref(&g);
    CHECK(tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 10000) == 0);
    images = 0;
    feedlog_test_hook = take_image;
    const int rc = tsdb_volume_reopen(db, 1, NULL);
    feedlog_test_hook = NULL;
    CHECK(rc == 0 && images == 2);
    if (rc != 0) {
        tsdb_close(db);
        return;
    }
    g = feed_volume_ref(db, 1);
    const uint64_t after = g->fno_next, image_next = next_number(image);
    feed_volume_unref(&g);
    if (after < before || image_next < before)
        printf("  numbers: NUMBERS GO BACK (%" PRIu64 ", then %" PRIu64 ", after a power cut %" PRIu64 ")\n", before, after,
               image_next), failures++;
    tsdb_close(db);
    printf("  the log numbers go on from %" PRIu64 "\n", before);
}

/* ------------------------------------------------------------ follower */

static tsdb *reader;
static tsdb_sid reader_id;
static size_t during;
static size_t window(tsdb *db, tsdb_sid id, int64_t from, int64_t to)
{
    struct seen x = {0};
    CHECK(tsdb_query_values(db, id, from, to, NULL, see_dup, &x) == 0);
    return x.dup;
}
static void read_meanwhile(void)
{
    follow_test_head_eio = 1; /* the first look cannot read whose file it is */
    CHECK(tsdb_refresh(reader) == TSDB_ERR_IO || follow_test_mutant >= 6);
    follow_test_head_eio = 0;
    CHECK(tsdb_refresh(reader) == 0);
    during = window(reader, reader_id, 0, 1000000);
    if (window(reader, reader_id, 4996, 5096) != 100)
        printf("  follower: READ ON (the last 100 rows are there %zu times)\n", window(reader, reader_id, 4996, 5096) / 100),
            failures++;
}

static void follower(void)
{
    char dir[DIR_MAX], root[PATH_MAX], p[PATH_MAX + 64];
    snprintf(dir, sizeof dir, "%s/follower", S);
    snprintf(root, sizeof root, "%s/root", dir);
    CHECK(mkdir(dir, 0755) == 0);
    ids s;
    tsdb *db = open_db(dir, 1000000, &s);
    CHECK(db != NULL);
    if (!db)
        return;
    /* one record of 4096 rows; the re-log puts older rows in front of them, and its second record begins where this one
     * ends */
    int64_t ts;
    double d = 1;
    for (int i = 0; i < 4096; i++) {
        ts = 1000 + i;
        CHECK(tsdb_insert_values(db, &s.dup, &ts, &(tsdb_values){TSDB_FLOAT64, &d, NULL}, 1) == 0);
    }
    eng *g = feed_volume_ref(db, 1);
    CHECK(eng_commit(g) == 0);
    snprintf(p, sizeof p, "%s/vol/wal_%016" PRIx64 ".log", dir, g->active->wal_seq);
    feed_volume_unref(&g);
    struct stat st;
    CHECK(stat(p, &st) == 0 && st.st_size == WAL_HDR + 4096 * WAL_ROW);
    tsdb_options o = opts(0);
    o.read_only = 1;
    CHECK(tsdb_open(root, &o, &reader) == 0 && tsdb_series_lookup(reader, "dup", &reader_id) == 0);
    CHECK(tsdb_refresh(reader) == 0 && window(reader, reader_id, 0, 1000000) == 4096);
    for (int i = 0; i < 100; i++) {
        ts = i;
        CHECK(tsdb_insert_values(db, &s.dup, &ts, &(tsdb_values){TSDB_FLOAT64, &d, NULL}, 1) == 0);
    }
    CHECK(tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 10000) == 0);
    feedlog_test_hook = read_meanwhile;
    CHECK(tsdb_volume_reopen(db, 1, NULL) == 0);
    feedlog_test_hook = NULL;
    CHECK(during >= 4096);
    CHECK(tsdb_refresh(reader) == 0 && window(reader, reader_id, 0, 1000000) == 4196 &&
          window(reader, reader_id, 4996, 5096) == 100 && window(db, s.dup, 0, 1000000) == 4196);
    tsdb_close(reader);
    tsdb_close(db);
    printf("  a follower keeps what it read of a segment that is written again, and has all of it after the reopen\n");
}

/* n rows of dup from `from` on, in one record of the log; the segment's size after it. */
static off_t one_record(tsdb *db, const ids *s, int64_t from, int n, char *path, size_t cap, const char *dir)
{
    const double d = 1;
    struct stat st = {0};
    for (int64_t t = from; t < from + n; t++)
        CHECK(tsdb_insert_values(db, &s->dup, &t, &(tsdb_values){TSDB_FLOAT64, &d, NULL}, 1) == 0);
    eng *g = feed_volume_ref(db, 1);
    CHECK(eng_commit(g) == 0);
    snprintf(path, cap, "%s/vol/wal_%016" PRIx64 ".log", dir, g->active->wal_seq);
    feed_volume_unref(&g);
    CHECK(stat(path, &st) == 0);
    return st.st_size;
}

/* A segment written again in the millisecond of its first record, with the same rows in it: the new file begins with the
 * same bytes. Its other records come from a second database, whose rows are the same but for ten more in between. */
static void same_start(void)
{
    char dir[2][DIR_MAX], p[2][PATH_MAX + 64], root[PATH_MAX], out[PATH_MAX];
    ids s[2];
    tsdb *db[2];
    off_t a[2], b[2];
    for (int i = 0; i < 2; i++) {
        snprintf(dir[i], sizeof dir[i], "%s/same%d", S, i);
        CHECK(mkdir(dir[i], 0755) == 0);
        db[i] = open_db(dir[i], 1000000, &s[i]);
        CHECK(db[i] != NULL);
        if (!db[i])
            return;
        a[i] = one_record(db[i], &s[i], 0, 4096, p[i], sizeof p[i], dir[i]);
        b[i] = one_record(db[i], &s[i], i ? 4990 : 5000, 4096, p[i], sizeof p[i], dir[i]);
    }
    const off_t end = one_record(db[1], &s[1], 9086, 10, p[1], sizeof p[1], dir[1]);
    CHECK(a[0] == a[1] && b[0] == b[1] && end > b[1]);
    snprintf(root, sizeof root, "%s/root", dir[0]);
    tsdb_options o = opts(0);
    o.read_only = 1;
    CHECK(tsdb_open(root, &o, &reader) == 0 && tsdb_series_lookup(reader, "dup", &reader_id) == 0);
    CHECK(tsdb_refresh(reader) == 0 && window(reader, reader_id, 0, 1000000) == 8192);
    snprintf(out, sizeof out, "%s/vol/new", dir[0]);
    char *x = malloc((size_t)end);
    int f0 = open(p[0], O_RDONLY | O_CLOEXEC), f1 = open(p[1], O_RDONLY | O_CLOEXEC);
    int fo = open(out, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    CHECK(x && pread(f0, x, (size_t)a[0], 0) == a[0] && pread(f1, x + a[0], (size_t)(end - a[0]), a[0]) == end - a[0] &&
          write(fo, x, (size_t)end) == end && rename(out, p[0]) == 0);
    close(f0), close(f1), close(fo);
    free(x);
    CHECK(tsdb_refresh(reader) == 0);
    if (window(reader, reader_id, 0, 1000000) != 8192)
        printf("  follower: READ ON in a file with the same start (%zu rows of 8192)\n",
               window(reader, reader_id, 0, 1000000)), failures++;
    tsdb_close(reader);
    tsdb_close(db[0]);
    tsdb_close(db[1]);
    printf("  a follower tells a segment that begins with the same record from the one it read\n");
}

/* A reader has read a segment that holds a session's marker and no row. The writer closes, which removes that segment, and
 * the next one gives the number to a segment of its own: another file under the name, as after a re-log. (The next writer
 * is made to, by eng_test_no_floors: with FNO's floors none does this any more, and those of 0.13.0 and before did.) */
static void markers_only(void)
{
    char dir[DIR_MAX], root[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/markers", S);
    snprintf(root, sizeof root, "%s/root", dir);
    CHECK(mkdir(dir, 0755) == 0);
    ids s;
    tsdb *db = open_db(dir, 0, &s);
    CHECK(db && put(db, &s, false) == 0 && tsdb_flush(db) == 0);
    if (!db)
        return;
    eng *g = feed_volume_ref(db, 1);
    const uint64_t seq = g->active->wal_seq;
    CHECK(jr_session(g, (const uint8_t *)"0123456789abcdef", 7) == 0);
    feed_volume_unref(&g);
    tsdb_options o = opts(0);
    o.read_only = 1;
    CHECK(tsdb_open(root, &o, &reader) == 0 && tsdb_series_lookup(reader, "dup", &reader_id) == 0);
    CHECK(tsdb_refresh(reader) == 0 && window(reader, reader_id, 0, 1000) == 20);
    eng_test_no_floors = true;
    CHECK(tsdb_close(db) == 0);
    db = open_db(dir, 0, &s);
    eng_test_no_floors = false;
    CHECK(db != NULL);
    if (!db)
        return;
    g = feed_volume_ref(db, 1);
    CHECK(g->active->wal_seq == seq);
    feed_volume_unref(&g);
    CHECK(put(db, &s, true) == 0 && tsdb_refresh(reader) == 0);
    if (window(reader, reader_id, 0, 1000) != 30)
        printf("  follower: STANDS STILL (%zu rows of 30)\n", window(reader, reader_id, 0, 1000)), failures++;
    tsdb_close(reader);
    tsdb_close(db);
    printf("  a follower that had seen markers alone goes on in the segment's successor\n");
}

static int put_n(tsdb *db, tsdb_sid id, int64_t from, size_t n)
{
    tsdb_sid *a = malloc(n * sizeof *a);
    int64_t *t = malloc(n * sizeof *t);
    double *d = malloc(n * sizeof *d);
    for (size_t i = 0; i < n; i++)
        a[i] = id, t[i] = from + (int64_t)i, d[i] = 1;
    int rc = tsdb_insert_values(db, a, t, &(tsdb_values){TSDB_FLOAT64, d, NULL}, n);
    free(a), free(t), free(d);
    return rc;
}

/* ------------------------------------------- one crash at a chosen place */

#define KILLED 99
static const char *D;   /* the child's directory */
static int at = 1, nth; /* the segment replaced when it dies */
static void die_after(void)
{
    if (++nth == at) {
        fflush(stdout);
        _exit(KILLED);
    }
}

static bool is_open_here(int dirfd, const char *name)
{
    struct stat t, st;
    if (fstatat(dirfd, name, &t, 0) != 0)
        return false;
    for (int fd = 0; fd < 1024; fd++)
        if (fstat(fd, &st) == 0 && st.st_ino == t.st_ino && st.st_dev == t.st_dev)
            return true;
    return false;
}

/* What the Linux NFS client does with a rename over a file that a process of this host has open. */
static void die_within(int dirfd, const char *to)
{
    if (is_open_here(dirfd, to))
        printf("  silly: STILL OPEN (%s, when it is replaced)\n", to), failures++;
    if (++nth == at) {
        CHECK(renameat(dirfd, to, dirfd, ".nfs0001") == 0);
        fflush(stdout);
        _exit(failures ? 1 : KILLED);
    }
}

static bool rest(tsdb *db) { return tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 10000) == 0; }

static int cut_log(const char *dir, uint64_t seq, off_t size) /* to size bytes, or by -size */
{
    char p[PATH_MAX + 64];
    struct stat st;
    snprintf(p, sizeof p, "%s/vol/wal_%016" PRIx64 ".log", dir, seq);
    return stat(p, &st) != 0 || truncate(p, size >= 0 ? size : st.st_size + size) != 0;
}

static int child_silly(void)
{
    ids s;
    tsdb *db = fixture(D, &s, false);
    if (!db || !rest(db))
        return 2;
    eng_test_relog_rename = die_within;
    tsdb_volume_reopen(db, 1, NULL);
    return 3;
}

static int child_order(void)
{
    ids s;
    tsdb *db = fixture(D, &s, false);
    if (!db)
        return 2;
    eng *g = feed_volume_ref(db, 1);
    const uint64_t s1 = g->flushing[0]->wal_seq, s2 = g->active->wal_seq;
    feed_volume_unref(&g);
    if (!rest(db) || cut_log(D, s1, -7) || cut_log(D, s2, -7))
        return 2;
    feedlog_test_hook = die_after;
    tsdb_volume_reopen(db, 1, NULL);
    return 3;
}

static int child_sessions(void)
{
    ids s;
    tsdb *db = open_db(D, 1000000, &s);
    eng *g = db ? feed_volume_ref(db, 1) : NULL;
    if (!g || add_seven(db, s.ctr) || eng_commit(g))
        return 2;
    feed_volume_unref(&g);
    if (!rest(db))
        return 2;
    feedlog_test_hook = die_after;
    tsdb_volume_reopen(db, 1, NULL);
    return 3;
}

static int child_series(void)
{
    char vol[PATH_MAX], p[PATH_MAX + 64], w[PATH_MAX + 64];
    ids s;
    tsdb *db = open_db(D, 0, &s);
    if (!db || put(db, &s, false))
        return 2;
    eng *g = feed_volume_ref(db, 1);
    const uint64_t seq = g->active->wal_seq;
    feed_volume_unref(&g);
    snprintf(vol, sizeof vol, "%s/vol", D);
    snprintf(p, sizeof p, "%s/SERIES", vol);
    snprintf(w, sizeof w, "%s/wal_%016" PRIx64 ".log", vol, seq);
    struct stat names, log;
    if (stat(p, &names) != 0 || stat(w, &log) != 0)
        return 2;
    ids late = s;
    if (tsdb_series_create_ex(db, "late", TSDB_FLOAT64, vol, 0, &late.dup) != 0 || put(db, &late, true) || !rest(db) ||
        truncate(p, names.st_size) != 0 || cut_log(D, seq, log.st_size)) /* the storage goes back to before the series */
        return 2;
    feedlog_test_hook = die_after;
    tsdb_volume_reopen(db, 1, NULL);
    return 3;
}

/* The rename that fails between the two steps of an NFS client: the old file has lost its name, the new one has not got it. */
static void half_rename(int dirfd, const char *to)
{
    CHECK(unlinkat(dirfd, to, 0) == 0 && mkdirat(dirfd, to, 0755) == 0);
}

static int child_half(void)
{
    char p[PATH_MAX + 64];
    ids s;
    tsdb *db = open_db(D, 1000000, &s);
    if (!db || put_n(db, s.dup, 0, 5000) != 0) /* two records: RELOG_ROWS is 4096 */
        return 2;
    eng *g = feed_volume_ref(db, 1);
    snprintf(p, sizeof p, "%s/vol/wal_%016" PRIx64 ".log", D, g->active->wal_seq);
    const int rc = eng_commit(g);
    feed_volume_unref(&g);
    if (rc || !rest(db))
        return 2;
    eng_test_relog_rename = half_rename;
    if (tsdb_volume_reopen(db, 1, NULL) == 0 || rmdir(p) != 0)
        return 3;
    eng_test_relog_rename = NULL;
    /* the second attempt gets as far as the end of its first record: the file that has the rows must still be whole */
    signal(SIGXFSZ, SIG_IGN);
    if (setrlimit(RLIMIT_FSIZE, &(struct rlimit){WAL_HDR + 4096 * WAL_ROW, RLIM_INFINITY}) != 0 ||
        tsdb_volume_reopen(db, 1, NULL) == 0)
        return 4;
    _exit(failures ? 1 : KILLED);
}

static const struct { const char *name; int (*fn)(void); } cases[] = {
    {"silly", child_silly}, {"order", child_order}, {"sessions", child_sessions}, {"series", child_series},
    {"half", child_half}};

/* Runs one of them in a process of its own, in a new directory, which it leaves killed at the n-th segment. */
static bool killed_at(const char *name, int n, char *dir, size_t cap)
{
    char num[16];
    snprintf(num, sizeof num, "%d", n);
    snprintf(dir, cap, "%s/%s%d", S, name, n);
    CHECK(mkdir(dir, 0755) == 0);
    fflush(stdout);
    pid_t pid = fork();
    if (pid == 0) {
        execl(SELF, "test_relog", "--case", name, num, dir, mutant, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st) || WEXITSTATUS(st) != KILLED) {
        printf("  %s: the child ended with status %#x\n", name, st);
        failures++;
        return false;
    }
    return true;
}

static void flip(const char *path, off_t at_byte)
{
    int fd = open(path, O_RDWR | O_CLOEXEC);
    char c = 0;
    CHECK(fd >= 0 && pread(fd, &c, 1, at_byte) == 1 && (c ^= 1, pwrite(fd, &c, 1, at_byte) == 1));
    close(fd);
}

static void crashes(void)
{
    char dir[DIR_MAX], p[PATH_MAX + 300];
    ids s;
    struct seen x;
    for (int n = 1; n <= 2; n++)
        if (killed_at("silly", n, dir, sizeof dir)) {
            CHECK(count_files(dir, "wal_", ".log") == 1 && count_files(dir, "wal_", ".relog") == 3 - n &&
                  count_files(dir, "RELOG", "") == 1);
            if (n == 2) { /* a reader leaves all of it alone */
                tsdb *rd = NULL;
                tsdb_options o = opts(0);
                o.read_only = 1;
                snprintf(p, sizeof p, "%s/root", dir);
                CHECK(tsdb_open(p, &o, &rd) == 0 && count_files(dir, "wal_", ".relog") == 1 &&
                      count_files(dir, "RELOG", "") == 1);
                tsdb_close(rd);
            }
            failures += !judge(dir, true, n == 1 ? "silly, the first segment" : "silly, the second segment");
        }
    sh("rm -rf '%s/silly1'%s", S, "");
    if (killed_at("silly", 1, dir, sizeof dir)) {
        /* and the file that was to take its place is damaged: the open says so and keeps all, until it is moved away */
        sh("set -- '%s'/vol/wal_*.relog; truncate -s -7 \"$1\"%s", dir, "");
        tsdb *db = NULL;
        tsdb_options o = opts(0);
        snprintf(p, sizeof p, "%s/root", dir);
        int rc = tsdb_open(p, &o, &db);
        if (rc != TSDB_ERR_CORRUPT || count_files(dir, "wal_", ".relog") != 2)
            printf("  silly: DAMAGE NOT SAID (the open gave %d)\n", rc), failures++;
        if (rc == 0)
            tsdb_close(db);
        /* so is the table of the idempotent writes, and nothing has changed: mended, the volume opens with every row */
        char relog[PATH_MAX + 64];
        sh("rm -rf '%s/silly1'%s", S, "");
        if (!killed_at("silly", 1, dir, sizeof dir))
            return;
        snprintf(relog, sizeof relog, "%s/vol/SESSIONS.relog", dir);
        flip(relog, 17);
        rc = tsdb_open(p, &o, &db);
        if (rc != TSDB_ERR_CORRUPT || count_files(dir, "wal_", ".relog") != 2 || count_files(dir, "RELOG", "") != 1 ||
            count_files(dir, "SESSIONS.relog", "") != 1)
            printf("  silly: NOT KEPT (the open gave %d, %d segments wait)\n", rc, count_files(dir, "wal_", ".relog")),
                failures++;
        if (rc == 0)
            tsdb_close(db);
        flip(relog, 17);
        failures += !judge(dir, true, "silly, mended");
        sh("rm -rf '%s/silly1'%s", S, "");
        if (!killed_at("silly", 1, dir, sizeof dir))
            return;
        /* so is RELOG */
        snprintf(relog, sizeof relog, "%s/vol/RELOG", dir);
        flip(relog, 17);
        rc = tsdb_open(p, &o, &db);
        if (rc != TSDB_ERR_CORRUPT || count_files(dir, "wal_", ".relog") != 2)
            printf("  silly: DAMAGE NOT SAID (the open gave %d)\n", rc), failures++;
        if (rc == 0)
            tsdb_close(db);
        sh("rm -f '%s'/vol/wal_*.relog '%s'/vol/RELOG", dir, dir);
        db = open_db(dir, 0, &s);
        CHECK(db && look(db, &s, &x) == 0 && x.dup == 10 && x.ctr == 100 && x.twos == 10 && x.ones == 0 &&
              count_files(dir, "wal_", ".relog") == 0);
        tsdb_close(db);
    }
    if (killed_at("half", 1, dir, sizeof dir)) {
        tsdb *db = open_db(dir, 0, &s);
        const size_t rows = db ? window(db, s.dup, 0, 10000) : 0;
        if (rows != 5000)
            printf("  half: ROWS LOST (%zu of 5000)\n", rows), failures++;
        CHECK(db && count_files(dir, "RELOG", "") == 0 && count_files(dir, "wal_", ".relog") == 0);
        if (db)
            tsdb_close(db);
    }
    if (killed_at("order", 1, dir, sizeof dir)) {
        tsdb *db = open_db(dir, 0, &s);
        if (!db)
            printf("  order: DOES NOT OPEN\n"), failures++;
        else
            CHECK(look(db, &s, &x) == 0 && x.dup >= 20 && x.dup <= 30 && x.ctr % 100 == 15 && x.uniq >= 10);
        if (db)
            tsdb_close(db);
    }
    if (killed_at("sessions", 1, dir, sizeof dir)) {
        int64_t before = 0, after = 0;
        tsdb *db = open_db(dir, 0, &s);
        CHECK(db && tsdb_counter_total(db, s.ctr, 0, 1000, &before) == 0 && before == 7 && add_seven(db, s.ctr) == 0 &&
              tsdb_counter_total(db, s.ctr, 0, 1000, &after) == 0);
        if (after != 7)
            printf("  sessions: APPLIED TWICE (a total of %lld, 7 is right)\n", (long long)after), failures++;
        if (db)
            tsdb_close(db);
    }
    if (killed_at("series", 1, dir, sizeof dir)) {
        tsdb *db = open_db(dir, 0, &s);
        if (!db)
            printf("  series: DOES NOT OPEN\n"), failures++;
        else
            CHECK(look(db, &s, &x) == 0 && x.dup == 20 && x.ctr == 115 && tsdb_series_lookup(db, "late", &s.dup) == 0 &&
                  look(db, &s, &x) == 0 && x.dup == 10);
        if (db)
            tsdb_close(db);
    }
    printf("  killed at the worst places of a re-log: every row once, every volume opens\n");
}

/* ------------------------------------------------------ without a crash */

static tsdb *begin(const char *name, char *dir, size_t cap, int wal_sync_ms, ids *s)
{
    snprintf(dir, cap, "%s/%s", S, name);
    CHECK(mkdir(dir, 0755) == 0);
    tsdb *db = open_db(dir, wal_sync_ms, s);
    CHECK(db != NULL);
    return db;
}

static void refused_write(void)
{
    char dir[DIR_MAX], p[PATH_MAX + 64];
    ids s;
    tsdb *db = begin("refused", dir, sizeof dir, 0, &s);
    if (!db)
        return;
    CHECK(put_n(db, s.dup, 0, 10) == 0);
    eng *g = feed_volume_ref(db, 1);
    const uint64_t seq = g->active->wal_seq;
    snprintf(p, sizeof p, "%s/vol/wal_%016" PRIx64 ".log", dir, seq);
    int ro = open(p, O_RDONLY | O_CLOEXEC);
    CHECK(ro >= 0 && dup2(ro, g->wal_fd) >= 0); /* the next write to the log fails */
    close(ro);
    feed_volume_unref(&g);
    CHECK(put_n(db, s.dup, 500, 1) != 0);
    CHECK(rest(db) && cut_log(dir, seq, 0) == 0); /* the storage lost the log: it is written again from the memory */
    tsdb_volume_report rep;
    CHECK(tsdb_volume_reopen(db, 1, &rep) == 0 && rep.wal_mismatch);
    if (window(db, s.dup, 500, 501) != 0)
        printf("  refused: A REFUSED WRITE CAME BACK\n"), failures++;
    CHECK(window(db, s.dup, 0, 100) == 10);
    tsdb_close(db);
    printf("  a write that was refused stays refused\n");
}

/* An idempotent write whose sync failed: refused, but its record is on the disk. A first reopen replays it, notes that it was
 * applied and fails; the second one writes the log again from a memory that knows nothing of it. The record comes from a
 * second database that has done the same. */
static void resent(void)
{
    char dir[2][DIR_MAX], p[2][PATH_MAX + 64], rec[4096];
    ids s[2];
    tsdb *db[2];
    ssize_t len = 0;
    for (int i = 0; i < 2; i++) {
        struct stat st;
        if (!(db[i] = begin(i ? "resent" : "resent_twin", dir[i], sizeof dir[i], 0, &s[i])))
            return;
        CHECK(put_n(db[i], s[i].dup, 0, 10) == 0);
        eng *g = feed_volume_ref(db[i], 1);
        snprintf(p[i], sizeof p[i], "%s/vol/wal_%016" PRIx64 ".log", dir[i], g->active->wal_seq);
        CHECK(stat(p[i], &st) == 0);
        int fd = open(p[i], O_RDONLY | O_CLOEXEC);
        if (i == 0) {
            CHECK(add_seven(db[i], s[i].ctr) == 0);
            len = pread(fd, rec, sizeof rec, st.st_size);
            CHECK(len > WAL_HDR && len < (ssize_t)sizeof rec);
        } else {
            CHECK(dup2(fd, g->wal_fd) >= 0 && add_seven(db[i], s[i].ctr) != 0);
        }
        close(fd);
        feed_volume_unref(&g);
    }
    tsdb_close(db[0]);
    int fd = open(p[1], O_WRONLY | O_APPEND | O_CLOEXEC);
    CHECK(rest(db[1]) && len > 0 && write(fd, rec, (size_t)len) == len);
    close(fd);
    eng_test_flusher_fail = 1;
    CHECK(tsdb_volume_reopen(db[1], 1, NULL) != 0 && count_files(dir[1], "wal_", ".log") == 0);
    tsdb_volume_report rep;
    CHECK(tsdb_volume_reopen(db[1], 1, &rep) == 0 && rep.wal_mismatch);
    int64_t before = 0, after = 0;
    CHECK(tsdb_counter_total(db[1], s[1].ctr, 0, 1000, &before) == 0 && before == 7 && add_seven(db[1], s[1].ctr) == 0 &&
          tsdb_counter_total(db[1], s[1].ctr, 0, 1000, &after) == 0 && window(db[1], s[1].dup, 0, 100) == 10);
    if (after != 7)
        printf("  resent: APPLIED TWICE (a total of %lld, 7 is right)\n", (long long)after), failures++;
    tsdb_close(db[1]);
    printf("  a write that a reopen that failed had applied is not applied again\n");
}

/* The files of an attempt that failed halfway, damaged since: the memory has all of it, so the next one writes them again.
 * `gone`: SESSIONS has lost its name to an NFS rename that did not end, and SESSIONS.relog alone knows of a write that the
 * memory does not (one that was refused here, and that a reopen that failed had replayed). */
static void spoiled(bool gone)
{
    const char *name = gone ? "spoiled_gone" : "spoiled";
    static const uint8_t other[16] = "another session";
    char dir[DIR_MAX], p[PATH_MAX + 64];
    ids s;
    struct seen x;
    snprintf(dir, sizeof dir, "%s/%s", S, name);
    CHECK(mkdir(dir, 0755) == 0);
    tsdb *db = fixture(dir, &s, false);
    CHECK(db && rest(db));
    if (!db)
        return;
    if (!gone) { /* a table on the disk, as every engine that has flushed has one */
        snprintf(p, sizeof p, "%s/vol", dir);
        int vol = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        struct sess_tab *st = sess_tab_new(TSDB_SESSION_TAB_MAX);
        CHECK(vol >= 0 && st && sess_tab_save_to(st, vol, "SESSIONS", false) == 0);
        sess_tab_free(st);
        close(vol);
    }
    eng_test_relog_fail = RELOG_FAIL_HALFWAY;
    CHECK(tsdb_volume_reopen(db, 1, NULL) != 0 && count_files(dir, "wal_", ".relog") == 1 &&
          count_files(dir, "RELOG", "") == 1 && count_files(dir, "SESSIONS.relog", "") == 1);
    if (gone) {
        snprintf(p, sizeof p, "%s/vol", dir);
        int vol = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        struct sess_tab *st = sess_tab_new(TSDB_SESSION_TAB_MAX);
        CHECK(vol >= 0 && st && sess_tab_load_from(st, vol, "SESSIONS.relog") == 0);
        sess_tab_record(st, other, 1);
        CHECK(sess_tab_save_to(st, vol, "SESSIONS.relog", false) == 0 &&
              (unlinkat(vol, "SESSIONS", 0) == 0 || errno == ENOENT));
        sess_tab_free(st);
        close(vol);
    } else {
        sh("truncate -s -7 '%s'/vol/wal_*.relog '%s'/vol/SESSIONS.relog", dir, dir);
    }
    const int rc = tsdb_volume_reopen(db, 1, NULL);
    if (rc != 0)
        printf("  %s: NEEDS THE DAMAGED FILES (the reopen gave %d)\n", name, rc), failures++;
    else
        CHECK(look(db, &s, &x) == 0 && all_once(&x) && sent_once(db, s.sent, name));
    eng *g = rc == 0 ? feed_volume_ref(db, 1) : NULL;
    if (g && gone && !sess_tab_seen(g->sess, other, 1))
        printf("  %s: FORGOTTEN (a write that had been applied)\n", name), failures++;
    if (g)
        feed_volume_unref(&g);
    tsdb_close(db);
}

/* The storage loses the end of the log and an attempt writes it again, but fails once its files count; then the storage
 * gives the old log back and damages the new one. The log on the disk matches the memory now, and is not what an open reads. */
static void came_back(void)
{
    char dir[DIR_MAX], p[PATH_MAX + 64], old[8192];
    ids s;
    tsdb *db = begin("came_back", dir, sizeof dir, 0, &s);
    if (!db)
        return;
    CHECK(put_n(db, s.dup, 0, 10) == 0);
    eng *g = feed_volume_ref(db, 1);
    const uint64_t seq = g->active->wal_seq;
    feed_volume_unref(&g);
    snprintf(p, sizeof p, "%s/vol/wal_%016" PRIx64 ".log", dir, seq);
    int fd = open(p, O_RDWR | O_CLOEXEC);
    const ssize_t len = pread(fd, old, sizeof old, 0);
    CHECK(len > 0 && len < (ssize_t)sizeof old && rest(db) && cut_log(dir, seq, -7) == 0);
    eng_test_relog_fail = RELOG_FAIL_NAMED;
    CHECK(tsdb_volume_reopen(db, 1, NULL) != 0 && count_files(dir, "RELOG", "") == 1);
    CHECK(pwrite(fd, old, (size_t)len, 0) == len);
    close(fd);
    sh("truncate -s -7 '%s'/vol/wal_*.relog%s", dir, "");
    const int rc = tsdb_volume_reopen(db, 1, NULL);
    if (rc != 0)
        printf("  came_back: NEEDS THE DAMAGED FILES (the reopen gave %d)\n", rc), failures++;
    else
        CHECK(window(db, s.dup, 0, 100) == 10);
    tsdb_close(db);
    printf("  the files of a reopen that failed late: the next one does without them\n");
}

#define DAY 86400000ll
static void retried(void)
{
    char dir[DIR_MAX];
    ids s;
    tsdb *db = begin("retried", dir, sizeof dir, 1000000, &s);
    if (!db)
        return;
    CHECK(tsdb_feed_enable(db, NULL) == 0 && put_n(db, s.dup, 0, 10) == 0 && rest(db));
    eng_test_flusher_fail = 1;
    CHECK(tsdb_volume_reopen(db, 1, NULL) != 0 && count_files(dir, "fwal_", ".log") == 1);
    CHECK(tsdb_volume_reopen(db, 1, NULL) == 0);
    if (count_files(dir, "wal_", ".log") != 1)
        printf("  retried: FILES LEFT (%d segments)\n", count_files(dir, "wal_", ".log")), failures++;
    CHECK(put_n(db, s.dup, 10 * DAY, 10) == 0 && tsdb_drop_before(db, 5 * DAY) == 0 && window(db, s.dup, 0, 20 * DAY) == 10);
    CHECK(put_n(db, s.dup, 11 * DAY, 10) == 0 && rest(db) && tsdb_volume_reopen(db, 1, NULL) == 0);
    if (window(db, s.dup, 0, 5 * DAY) != 0)
        printf("  retried: DROPPED ROWS ARE BACK\n"), failures++;
    CHECK(window(db, s.dup, 5 * DAY, 20 * DAY) == 20);
    tsdb_close(db);
    printf("  a reopen that failed after its replay is repeated: no segment stays\n");
}

/* The reopen fails and the process gives up: it closes the database, and the next one opens it. `obstacle`: something keeps
 * the reopen from writing the log again (else it fails after its replay, which has made parts of the rows and removed the
 * segment), and it is gone before the close with `heals`. */
static void given_up(const char *name, int wal_sync_ms, bool obstacle, bool heals)
{
    char dir[DIR_MAX], p[PATH_MAX + 64];
    ids s;
    tsdb *db = begin(name, dir, sizeof dir, wal_sync_ms, &s);
    if (!db)
        return;
    /* a part that is dropped again: the next open counts its blocks from another number than this engine, so that parts of the
     * same rows get different names and do not replace each other */
    CHECK(put_n(db, s.dup, -5 * DAY, 70000) == 0 && tsdb_drop_before(db, -DAY) == 0);
    CHECK(put_n(db, s.dup, 0, 10) == 0 && add_seven(db, s.ctr) == 0 && rest(db));
    snprintf(p, sizeof p, "%s/vol/" WAL_RELOG_TMP, dir);
    if (obstacle)
        CHECK(mkdir(p, 0755) == 0);
    else
        eng_test_flusher_fail = 1;
    CHECK(tsdb_volume_reopen(db, 1, NULL) != 0 && eng_test_flusher_fail == 0);
    CHECK(obstacle || (count_files(dir, "wal_", ".log") == 0 && count_files(dir, "p", ".part") > 0));
    if (tsdb_volume_resume(db, 1) != TSDB_ERR_INVALID)
        printf("  %s: BACK IN SERVICE without its log and its threads\n", name), failures++;
    if (heals)
        CHECK(rmdir(p) == 0);
    const int rc = tsdb_close(db);
    if (obstacle && !heals) {
        if (rc == 0)
            printf("  %s: LOST WITHOUT AN ERROR\n", name), failures++;
        CHECK(rmdir(p) == 0);
    } else {
        CHECK(rc == 0);
    }
    if (!(db = open_db(dir, wal_sync_ms, &s))) {
        printf("  %s: DOES NOT OPEN\n", name), failures++;
        return;
    }
    int64_t total = 0;
    const size_t rows = window(db, s.dup, 0, 100);
    CHECK(tsdb_counter_total(db, s.ctr, 0, 1000, &total) == 0);
    if (obstacle && !heals) /* the last writes may be missing, and the close said so */
        CHECK(rows <= 10 && total <= 7);
    else if (rows != 10 || total != 7)
        printf("  %s: %s (%zu rows of 10, a total of %lld, 7 is right)\n", name,
               rows > 10 || total > 7 ? "ROWS TWICE" : "ROWS LOST",
               rows, (long long)total), failures++;
    failures += !sent_once(db, s.ctr, name);
    tsdb_close(db);
}

static void closed(void)
{
    given_up("closed_sync", 0, false, false);
    given_up("closed_async", 1000000, false, false);
    given_up("closed_healed", 1000000, true, true);
    given_up("closed_blocked", 1000000, true, false);
    printf("  a close after a reopen that failed: every row once, or an error\n");
}

static void links(void)
{
    char dir[DIR_MAX];
    ids s;
    tsdb *db = begin("links", dir, sizeof dir, 1000000, &s);
    if (!db)
        return;
    CHECK(tsdb_feed_enable(db, NULL) == 0);
    for (int i = 0; i < 5; i++)
        CHECK(put_n(db, s.dup, i * DAY, 70000) == 0);
    CHECK(count_files(dir, "f", ".part") >= 5);
    CHECK(rest(db) && tsdb_volume_reopen(db, 1, NULL) == 0 && window(db, s.dup, 0, 5 * DAY) == 5 * 70000);
    if (count_files(dir, "f", ".part") != 0)
        printf("  links: LINKS LEFT (%d)\n", count_files(dir, "f", ".part")), failures++;
    tsdb_close(db);
    printf("  the parts of commits that the new log leaves out lose their links\n");
}

static tsdb *sealing;
static ids sealing_ids;
static void write_meanwhile(eng *g)
{
    eng_test_rest_write = NULL;
    CHECK(put_n(sealing, sealing_ids.dup, 900000, 1) == 0); /* acknowledged: the next segment takes it */
    int ro = open("/dev/null", O_RDONLY | O_CLOEXEC);
    CHECK(ro >= 0 && dup2(ro, g->fno_fd) >= 0); /* and FNO's store fails */
    close(ro);
}

static void sealed(void)
{
    char dir[DIR_MAX];
    ids s;
    tsdb *db = begin("sealed", dir, sizeof dir, 1000000, &s);
    if (!db)
        return;
    CHECK(tsdb_feed_enable(db, NULL) == 0 && put_n(db, s.dup, 0, 70000) == 0);
    eng *g = feed_volume_ref(db, 1);
    const uint64_t seq = g->active->wal_seq;
    CHECK(g->active->rows == 0);
    sealing = db, sealing_ids = s;
    eng_test_rest_write = write_meanwhile;
    CHECK(wal_seal_markers(g) != 0 && eng_check(g) != 0 && g->active->wal_seq == seq + 1 && g->active->rows == 1);
    feed_volume_unref(&g);
    CHECK(rest(db) && cut_log(dir, seq, -7) == 0); /* the storage lost the end of the sealed segment */
    if (tsdb_volume_reopen(db, 1, NULL) != 0)
        printf("  sealed: DOES NOT OPEN\n"), failures++;
    else
        CHECK(window(db, s.dup, 0, DAY) == 70001);
    tsdb_close(db);
    printf("  a segment of markers whose sealing failed is written again too\n");
}

int main(int argc, char **argv)
{
    if (argc == 6 && strcmp(argv[1], "--child") == 0)
        for (enum mode m = KEPT; m < MODES; m++)
            if (strcmp(argv[4], mode_name[m]) == 0)
                return set_mutant(argv[5]) ? child_main(argv[2], argv[3], m) : 9;
    if (argc == 6 && strcmp(argv[1], "--case") == 0)
        for (size_t i = 0; i < sizeof cases / sizeof *cases; i++)
            if (strcmp(argv[2], cases[i].name) == 0) {
                at = atoi(argv[3]);
                D = argv[4];
                return set_mutant(argv[5]) ? cases[i].fn() : 9;
            }
    int a = 1;
    const bool nocuts = argc > 1 && strcmp(argv[1], "--no-cuts") == 0;
    if (nocuts)
        a = 2;
    if (argc > 2 && strcmp(argv[1], "--mutant") == 0) {
        if (!set_mutant(argv[2])) {
            fprintf(stderr, "test_relog: no mutant %s\n", argv[2]);
            return 2;
        }
        a = 3;
    }
    if (argc > a + 1) { /* an option behind the directory would be ignored, and a planted bug not planted */
        fprintf(stderr, "usage: test_relog [--no-cuts | --mutant NAME] [DIR]\n");
        return 2;
    }
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    th_watchdog("test_relog", 1200);
    char real[PATH_MAX];
    if (!realpath(scratch_make(argc > a ? argv[a] : "/tmp", "test_relog"), real) || strlen(real) >= sizeof S)
        return 1;
    memcpy(S, real, strlen(real) + 1);
    planted = strcmp(mutant, "none") != 0;
    /* a planted bug runs only what must catch it */
    const bool cached = strcmp(mutant, "cached") == 0;
    const bool cut = cached || strcmp(mutant, "nosync") == 0 || strcmp(mutant, "nodirsync") == 0 ||
                     strcmp(mutant, "noendsync") == 0;
    if (nocuts || (planted && !cut)) {
        printf("test_relog: mutant %s, no power cuts\n", mutant);
    } else if (access(SHIM, R_OK) == 0) {
        for (enum mode m = KEPT; m < MODES; m++)
            if (!planted || m == (cached ? RESTART : LOST))
                sweep(m);
    } else {
#ifdef __APPLE__
        printf("test_relog: the power-loss sweeps skipped (no %s on this platform)\n", SHIM);
#else
        fprintf(stderr, "test_relog: %s is missing\n", SHIM);
        return 1;
#endif
    }
    if (!cut) {
        rolled();
        numbers();
        follower();
        same_start();
        markers_only();
        crashes();
        refused_write();
        resent();
        spoiled(false);
        spoiled(true);
        came_back();
        retried();
        closed();
        links();
        sealed();
    }
    scratch_done(failures);
    printf("test_relog: %s\n", failures ? "FAILED" : "ok");
    return failures ? 1 : 0;
}
