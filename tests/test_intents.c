/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The open's recovery of an insert's intent (src/part.c intents_recover) under power loss at every step: an insert
 * over several partitions is all or nothing, also while the open that finishes it is cut.
 *
 * A fixture is a database whose last insert (PARTS partitions) stopped at its commit point: the intent is durable and
 * every part is still under its tmp_ name (or, in one case, one of them already renamed by an earlier open that was
 * cut). A child opens a copy under crashfs (tests/jepsen/crashfs.c) with CRASHFS_TEAR=1, which keeps a random subset
 * of the directory operations not yet synced (in order per name, any order across names), and loses power before its
 * w-th tracked operation, for every w and several seeds; the parent then opens the copy without the shim:
 *  - a whole intent with every part there was committed: every row is there, at every step; also when every part is
 *    under its final name already, renamed in the page cache only (a writer killed before its directory fsync, or an
 *    open killed or failed before its own): the child does those renames under the shim before it opens, and the
 *    open must sync them although it renames nothing itself (review H1);
 *  - an intent that is torn, or whose parts are not all there with none renamed, was not: no row is there;
 *  - after that open no tmp_ part and no intent is left.
 * And the insert itself (parts_commit: intent, its sync and the directory's, renames, the directory's sync, unlink),
 * cut at every step: all its rows or none at the next open, all of them once it returned 0. And a failed fsync of the
 * roll-forward (CRASHFS_MODE=eio): the open fails, keeps the intent, and the next open has every row.
 * A sweep that finds rows missing prints "ROWS WRONG", which the mutant run in the Makefile requires.
 * The bug this guards against (found in review, r7-swap M3): the roll-forward unlinked the intent before the
 * directory fsync that makes its renames durable, so a power cut could keep the unlink and lose a rename; the next
 * open found no intent and removed the tmp_ part that was left: the insert half there.
 *
 * A temporary (tmp_<pid>_<n>) and an intent (txn_<pid>_<n>) are named after the process and a counter that starts at 0, so
 * a process with the pid of an earlier one (always 1 in a container) uses the same names. Two things must hold then:
 *  - an intent whose parts are published, and whose unlink a power cut took back, never renames the later process's
 *    temporaries over them (FX_PUBLISHED: the parts there, the intent back, a temporary of another process under the first
 *    name it lists; the bug: that file's 8 rows replaced a whole part);
 *  - a temporary that an earlier process left is gone on disk before one of the same name is made (same_pid): power lost at
 *    every step of an open that follows a killed process of its own pid, each directory operation that is not durable lost in
 *    turn, all the others kept (CRASHFS_UNDO_ONE). The bug: the intent of the open's flush kept, the removal of the old
 *    temporary lost: the next open published the old file, whose older values then won over acknowledged ones. One
 *    process plays both, with an engine halted and left (what a kill leaves: nothing flushed, nothing synced).
 *
 * And a lookup of the recovery that fails (EIO, a failing NFS server) is never read as "not there" (lookup_case): the open
 * fails and keeps the intent. The bug: a part published already counted as gone made the rest of its insert roll back, and
 * one not published yet was left out of it. Nor does an open go on when it cannot remove an old temporary, which could
 * then be published in the place of one of its own (leftover_case); a directory with such a name is nobody's temporary.
 *
 *   ./build/test_intents [scratch dir]
 *   ./build/test_intents --mutant unlinkfirst|overwrite|noopensync|eioasgone [scratch dir]   the old code: must fail
 *   ./build/test_intents --child DIR - | --child-insert DIR ACK  (internal: the open, or open and insert, the shim cuts)
 *   ./build/test_intents --child-samepid DIR ACK                 (internal: the two processes of one pid)
 */
#define _GNU_SOURCE
#include "internal.h"

#include <dirent.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define PARTS 4
#define ROWS_PER_PART 40 /* PARTS x this >= wal_max_batch_rows: the insert goes straight to parts */
#define SEEDS 12

static int failures;
static char S[PATH_MAX - 64], SELF[PATH_MAX], SHIM[PATH_MAX];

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

static tsdb_options opts(void)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.wal_sync_ms = 0;
    o.merge_threads = 0;        /* nothing but the recovery changes the directory */
    o.partition_classes = 0;    /* one part per day */
    o.wal_max_batch_rows = 64;
    o.flush_interval_ms = 1000000;
    return o;
}

static int64_t rows_of(tsdb *db)
{
    tsdb_sid id;
    if (tsdb_series_lookup(db, "s", &id) != 0)
        return -1;
    tsdb_points p = {0};
    if (tsdb_query_points(db, id, INT64_MIN, INT64_MAX, &p) != 0)
        return -2;
    int64_t n = (int64_t)p.n;
    tsdb_points_free(&p);
    return n;
}

static int cmp_str(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }

/* The names in dir that start with prefix, sorted; returns how many (at most cap). */
static size_t names_of(const char *dir, const char *prefix, char out[][128], size_t cap)
{
    DIR *d = opendir(dir);
    char *v[64];
    size_t n = 0;
    struct dirent *e;
    while (d && (e = readdir(d)))
        if (strncmp(e->d_name, prefix, strlen(prefix)) == 0 && n < cap && n < 64)
            v[n++] = strdup(e->d_name);
    if (d)
        closedir(d);
    qsort(v, n, sizeof *v, cmp_str);
    for (size_t i = 0; i < n; i++) {
        snprintf(out[i], 128, "%s", v[i]);
        free(v[i]);
    }
    return n;
}

enum fixture { FX_FORWARD, FX_FORWARD_STARTED, FX_TORN, FX_MISSING, FX_INSERT, FX_UNSYNCED, FX_PUBLISHED };
static const char *fx_name[] = {"roll forward", "roll forward, one part renamed already", "torn intent",
                                "a part gone, none renamed", "the insert itself (parts_commit)",
                                "roll forward, every part renamed but not synced (a killed writer)",
                                "an intent back after its parts were published, its first temporary another process's"};

static int insert_all(tsdb *db, tsdb_sid id)
{
    int64_t ts[PARTS * ROWS_PER_PART];
    float v[PARTS * ROWS_PER_PART];
    for (int i = 0; i < PARTS * ROWS_PER_PART; i++) {
        ts[i] = (int64_t)(i / ROWS_PER_PART) * 86400000 + (i % ROWS_PER_PART) * 1000;
        v[i] = (float)i;
    }
    return tsdb_insert_series(db, id, ts, v, PARTS * ROWS_PER_PART);
}

/* Copies the one part of a small database of its own (8 rows of the first day) to `to`. */
static void foreign_part(const char *to)
{
    char dir[PATH_MAX], name[2][128], from[PATH_MAX + 200];
    snprintf(dir, sizeof dir, "%s/other", S);
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts();
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    if (!db)
        return;
    tsdb_sid id;
    int64_t ts[8];
    float v[8];
    for (int i = 0; i < 8; i++)
        ts[i] = i * 1000, v[i] = 1000;
    CHECK(tsdb_series(db, "s", &id) == 0 && tsdb_insert_series(db, id, ts, v, 8) == 0);
    CHECK(tsdb_close(db) == 0); /* flushes them to a part */
    CHECK(names_of(dir, "p", name, 2) == 1);
    snprintf(from, sizeof from, "%s/%s", dir, name[0]);
    sh("cp '%s' '%s'", from, to);
}

/* A database whose one insert over PARTS days stopped at its commit point (see the file's header). */
static void make_fixture(const char *dir, enum fixture fx)
{
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts();
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    if (!db)
        return;
    tsdb_sid id;
    CHECK(tsdb_series(db, "s", &id) == 0);
    if (fx == FX_INSERT) { /* the child inserts */
        tsdb_close(db);
        return;
    }
    CHECK(insert_all(db, id) == 0);
    tsdb_close(db);

    char parts[PARTS + 1][128];
    size_t n = names_of(dir, "p", parts, PARTS + 1);
    CHECK(n == PARTS);
    if (n != PARTS)
        return;
    char buf[4096], from[PATH_MAX + 800], to[PATH_MAX + 800];
    if (fx == FX_PUBLISHED) { /* the temporary of a process that had the same pid later: a good part file, of 8 rows */
        snprintf(to, sizeof to, "%s/tmp_1_0.part", dir);
        foreign_part(to);
    }
    size_t len = (size_t)snprintf(buf, sizeof buf, "tsdb-intent 3 %d\n", PARTS);
    for (size_t i = 0; i < n; i++) {
        char tmp[64];
        snprintf(tmp, sizeof tmp, "tmp_1_%zu.part", i);
        len += (size_t)snprintf(buf + len, sizeof buf - len, "%s %s\n", tmp, parts[i]);
        bool keep = (fx == FX_FORWARD_STARTED && i == 1) || (fx == FX_MISSING && i == 2) || fx == FX_PUBLISHED;
        snprintf(from, sizeof from, "%s/%s", dir, parts[i]);
        snprintf(to, sizeof to, "%s/%s", dir, tmp);
        if (fx == FX_MISSING && i == 2)
            CHECK(unlink(from) == 0); /* its tmp name was lost (a failed directory fsync), none renamed yet */
        else if (!keep)
            CHECK(rename(from, to) == 0);
    }
    len += (size_t)snprintf(buf + len, sizeof buf - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0));
    if (fx == FX_TORN)
        buf[len - 3] ^= 1; /* the hash does not match: torn while it was written */
    snprintf(to, sizeof to, "%s/txn_1_100.intent", dir);
    int fd = open(to, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0 && write(fd, buf, len) == (ssize_t)len && fsync(fd) == 0);
    if (fd >= 0)
        close(fd);
    sync();
}

/* The open the shim cuts: status 99 when the power went before the w-th tracked operation. */
static int run_child_as(const char *mode, const char *dir, const char *ack, int warmup, int seed, bool prerename,
                        const char *eio_log, int undo, const char *count)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16];
        /* no leak check in the child: the shim keeps the old contents of what it rolls back (keep_old) until the
         * process ends; the parent's opens of the same directories still run under it */
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1); /* what the open did must be durable once it returned */
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (eio_log) { /* the next fsync after the w-th tracked operation fails instead (one fault) */
            setenv("CRASHFS_MODE", "eio", 1);
            setenv("CRASHFS_EIO_ON", "fsync", 1);
        }
        if (undo >= 0) {
            char u[16];
            snprintf(u, sizeof u, "%d", undo);
            setenv("CRASHFS_UNDO_ONE", u, 1);
            setenv("CRASHFS_UNDO_COUNT", count, 1);
        }
        if (prerename)
            setenv("TSDB_INTENTS_PRERENAME", "1", 1);
        int null = open("/dev/null", O_WRONLY);
        int err = eio_log ? open(eio_log, O_WRONLY | O_CREAT | O_TRUNC, 0644) : null;
        if (null >= 0)
            dup2(null, 1);
        if (err >= 0)
            dup2(err, 2);
        execl(SELF, "test_intents", mode, dir, ack ? ack : "-", (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static int run_child(const char *dir, const char *ack, int warmup, int seed, bool prerename, const char *eio_log)
{
    return run_child_as(ack ? "--child-insert" : "--child", dir, ack, warmup, seed, prerename, eio_log, -1, NULL);
}

/* --child: the open alone; --child-insert: the open, then the insert, acknowledged in `ack` (outside the shim's root)
 * once it returned 0 */
static int child_main(const char *dir, const char *ack)
{
    if (getenv("TSDB_INTENTS_PRERENAME")) { /* what a killed writer leaves: every rename done, none synced */
        char p[PATH_MAX + 64], line[512], a[128], b[128];
        snprintf(p, sizeof p, "%s/txn_1_100.intent", dir);
        FILE *f = fopen(p, "r");
        if (!f)
            return 4;
        while (fgets(line, sizeof line, f))
            if (sscanf(line, "%127s %127s", a, b) == 2 && strncmp(a, "tmp_", 4) == 0) {
                char x[PATH_MAX + 200], y[PATH_MAX + 200];
                snprintf(x, sizeof x, "%s/%s", dir, a);
                snprintf(y, sizeof y, "%s/%s", dir, b);
                if (rename(x, y) != 0) {
                    fclose(f);
                    return 5;
                }
            }
        fclose(f);
    }
    tsdb_options o = opts();
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0) {
        char p[PATH_MAX + 64];
        snprintf(p, sizeof p, "%s/txn_1_100.intent", dir);
        return access(p, F_OK) == 0 ? 2 : 6; /* a failed open keeps the intent */
    }
    tsdb_sid id;
    if (ack && tsdb_series_lookup(db, "s", &id) == 0 && insert_all(db, id) == 0) {
        int fd = open(ack, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0)
            close(fd);
    }
    int64_t n = rows_of(db);
    tsdb_close(db);
    return n >= 0 ? 0 : 3;
}

/* Every step of the open that recovers fixture fx, cut by a power loss; the next open must see `want` rows. */
static void sweep(enum fixture fx)
{
    char src[PATH_MAX], work[PATH_MAX];
    snprintf(src, sizeof src, "%s/src", S);
    snprintf(work, sizeof work, "%s/work", S);
    char ack[PATH_MAX + 8];
    snprintf(ack, sizeof ack, "%s/ack", S);
    make_fixture(src, fx);
    int64_t all = PARTS * ROWS_PER_PART,
            want = fx == FX_FORWARD || fx == FX_FORWARD_STARTED || fx == FX_UNSYNCED || fx == FX_PUBLISHED ? all : 0;
    bool rows_wrong = false;
    int bad = 0, steps = 0, none = 0, every = 0;
    for (int w = 0; w < 5000 && bad < 3; w++) {
        bool ended = false;
        for (int seed = 0; seed < SEEDS && bad < 3; seed++) {
            sh("rm -rf '%s'%s", work, "");
            char cmd[3 * PATH_MAX];
            snprintf(cmd, sizeof cmd, "cp -a '%s' '%s'", src, work);
            if (system(cmd) != 0) {
                failures++;
                return;
            }
            unlink(ack);
            int st = run_child(work, fx == FX_INSERT ? ack : NULL, w, seed, fx == FX_UNSYNCED, NULL);
            if (st != 99 && st != 0) {
                fprintf(stderr, "%s: step %d seed %d: the child exited with %d\n", fx_name[fx], w, seed, st);
                failures++;
                bad++;
                continue;
            }
            ended = ended || st == 0; /* the open and close ran whole; the power went at the exit */
            tsdb_options o = opts();
            tsdb *db = NULL;
            int rc = tsdb_open(work, &o, &db);
            int64_t n = db ? rows_of(db) : -1;
            if (db)
                tsdb_close(db);
            char left[4][128];
            size_t ntmp = names_of(work, "tmp_", left, 4), ntxn = names_of(work, "txn_", left, 4);
            if (fx == FX_INSERT) /* not acknowledged: all or none; acknowledged: all */
                want = access(ack, F_OK) == 0 || n == all ? all : 0;
            none += n == 0;
            every += n == all;
            rows_wrong = rows_wrong || n != want;
            if (rc != 0 || n != want || ntmp || ntxn) {
                fprintf(stderr,
                        "%s: power lost before operation %d (seed %d): the next open says %d, %" PRId64
                        " of %d rows (want %" PRId64 "), %zu tmp_ and %zu txn_ files left\n",
                        fx_name[fx], w, seed, rc, n, PARTS * ROWS_PER_PART, want, ntmp, ntxn);
                failures++;
                bad++;
            }
        }
        steps = w + 1;
        if (ended)
            break;
    }
    if (fx == FX_INSERT && (!none || !every)) { /* the sweep must see both sides of the commit point */
        fprintf(stderr, "%s: %d cuts left no row, %d every row: the sweep missed a side\n", fx_name[fx], none, every);
        failures++;
        bad++;
    }
    if (rows_wrong)
        printf("  %s: ROWS WRONG (part of the insert there)\n", fx_name[fx]);
    printf("  %s: power lost at each of %d steps (%d seeds each): %s\n", fx_name[fx], steps, SEEDS,
           bad                 ? "FAILED"
           : fx == FX_INSERT ? "all rows there or none, all once acknowledged"
           : want            ? "every row there"
                             : "no row there");
}

/* A failed fsync in the open's roll-forward (review L3): for every w, the first fsync after the w-th tracked operation
 * of the open fails with EIO (crashfs then lies about that file's syncs and rolls back at the exit what they did not
 * make durable). Every open that failed must have kept the intent; the next open, without the shim, has every row and
 * leaves no tmp_ or txn_ file. At least one w must hit the roll-forward's own fsync (its log line). */
static void eio_sweep(void)
{
    char src[PATH_MAX], work[PATH_MAX], log[PATH_MAX + 8];
    snprintf(src, sizeof src, "%s/src", S);
    snprintf(work, sizeof work, "%s/work", S);
    snprintf(log, sizeof log, "%s/eio.log", S);
    make_fixture(src, FX_FORWARD);
    int64_t all = PARTS * ROWS_PER_PART;
    int bad = 0, hit = 0, w;
    for (w = 0; w < 5000 && bad < 3; w++) {
        sh("rm -rf '%s'%s", work, "");
        char cmd[3 * PATH_MAX];
        snprintf(cmd, sizeof cmd, "cp -a '%s' '%s'", src, work);
        if (system(cmd) != 0) {
            failures++;
            return;
        }
        int st = run_child(work, NULL, w, 0, false, log);
        char line[1024];
        bool fault = false, ours = false;
        FILE *f = fopen(log, "r");
        while (f && fgets(line, sizeof line, f)) {
            fault = fault || strstr(line, "crashfs: EIO on") != NULL;
            ours = ours || strstr(line, "rolling insert intent txn_1_100.intent forward: fsync of the directory");
        }
        if (f)
            fclose(f);
        hit += ours;
        /* 6: the open failed with the intent gone, which only a fault after the recovery may leave */
        if (ours ? st != 2 : (st != 0 && st != 2 && st != 6) || (!fault && st != 0)) {
            fprintf(stderr, "a failed fsync: EIO after operation %d: the child exited with %d (%s)\n", w, st,
                    !ours ? "unexpected" : st == 6 ? "the failed open removed the intent" : "the open did not fail");
            failures++;
            bad++;
        }
        tsdb_options o = opts();
        tsdb *db = NULL;
        int rc = tsdb_open(work, &o, &db);
        int64_t n = db ? rows_of(db) : -1;
        if (db)
            tsdb_close(db);
        char left[4][128];
        size_t ntmp = names_of(work, "tmp_", left, 4), ntxn = names_of(work, "txn_", left, 4);
        if (rc != 0 || n != all || ntmp || ntxn) {
            fprintf(stderr,
                    "a failed fsync: EIO after operation %d: the next open says %d, %" PRId64 " of %" PRId64
                    " rows, %zu tmp_ and %zu txn_ files left\n",
                    w, rc, n, all, ntmp, ntxn);
            failures++;
            bad++;
        }
        if (!fault) /* the open and close ran whole before a fault came */
            break;
    }
    if (!hit) {
        fprintf(stderr, "a failed fsync: no step failed the roll-forward's fsync\n");
        failures++;
        bad++;
    }
    printf("  a failed fsync of the roll-forward, EIO at each of %d steps: %s\n", w + 1,
           bad ? "FAILED" : "the open fails and keeps the intent; every row there after");
}

/* ------------------------------------------------------------ two processes of one pid */

#define SMALL 3 /* rows of the second series on each of the first two days: they stay in the WAL */

static int put_rows(eng *db, uint32_t s, int64_t t0, float v, int n)
{
    int64_t ts[PARTS * ROWS_PER_PART];
    float val[PARTS * ROWS_PER_PART];
    for (int i = 0; i < n; i++)
        ts[i] = t0 + i * 1000, val[i] = v;
    return eng_insert_series(db, TSDB_FLOAT32, s, ts, val, (size_t)n);
}

/* the value `v` in every row of all PARTS days, in one insert that goes straight to parts */
static int put_days(eng *db, uint32_t s, float v)
{
    int64_t ts[PARTS * ROWS_PER_PART];
    float val[PARTS * ROWS_PER_PART];
    for (int i = 0; i < PARTS * ROWS_PER_PART; i++) {
        ts[i] = (int64_t)(i / ROWS_PER_PART) * 86400000 + (i % ROWS_PER_PART) * 1000;
        val[i] = v;
    }
    return eng_insert_series(db, TSDB_FLOAT32, s, ts, val, PARTS * ROWS_PER_PART);
}

/* --child-samepid DIR ACK. The first engine takes 2 over the 1 the database holds for "big" (parts, committed through an
 * intent) and a few rows of "small" on two days (the WAL), and is left as a kill leaves it. The second one, of the same
 * pid, replays: its flush makes two temporaries and an intent, named from the same counter. With TSDB_INTENTS_OLDTMP the
 * first process also left temporaries, on disk whole: here copies of the parts with the 1s (a merge's output, say). */
static int child_samepid(const char *dir, const char *ack)
{
    tsdb_options o = opts();
    eng *e1 = NULL, *e2 = NULL;
    uint32_t big, small;
    if (eng_open(dir, &o, &e1) != 0 || eng_series_lookup(e1, "big", &big) != 0 ||
        eng_series_lookup(e1, "small", &small) != 0 || put_days(e1, big, 2) != 0 ||
        put_rows(e1, small, 0, 7, SMALL) != 0 || put_rows(e1, small, 86400000, 7, SMALL) != 0)
        return 3;
    eng_halt(e1);
    close(e1->lockfd); /* (e1 is never freed: a killed process frees nothing) */
    if (getenv("TSDB_INTENTS_OLDTMP")) {
        for (int i = 0; i < 2; i++) {
            char prefix[32], name[1][128], p[PATH_MAX + 200];
            snprintf(prefix, sizeof prefix, "p%d_%d_", i, i + 1); /* the fixture's days are the blocks 1 to PARTS */
            if (names_of(dir, prefix, name, 1) != 1)
                return 4;
            snprintf(p, sizeof p, "%s/%s", dir, name[0]);
            int in = open(p, O_RDONLY);
            snprintf(p, sizeof p, "%s/tmp_%d_%d.part", dir, (int)getpid(), i);
            int out = open(p, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            char buf[8192];
            ssize_t r;
            while (in >= 0 && out >= 0 && (r = read(in, buf, sizeof buf)) > 0)
                if (write(out, buf, (size_t)r) != r)
                    return 4;
            if (in < 0 || out < 0 || fsync(out) != 0 || close(out) != 0 || close(in) != 0)
                return 4;
        }
        int d = open(dir, O_RDONLY | O_DIRECTORY);
        if (d < 0 || fsync(d) != 0 || close(d) != 0)
            return 4;
    }
    int fd = open(ack, O_WRONLY | O_CREAT | O_TRUNC, 0644); /* outside the shim's root */
    if (fd < 0 || close(fd) != 0)
        return 4;
    if (eng_open(dir, &o, &e2) != 0)
        return 5;
    return eng_close(e2) == 0 ? 0 : 6;
}

/* How many rows of the series have the value v, and how many it has in all. */
static size_t rows_with(tsdb *db, const char *name, float v, size_t *all)
{
    tsdb_sid id;
    tsdb_points p = {0};
    size_t k = 0;
    *all = 0;
    if (tsdb_series_lookup(db, name, &id) != 0 || tsdb_query_points(db, id, INT64_MIN, INT64_MAX, &p) != 0)
        return 0;
    for (size_t i = 0; i < p.n; i++)
        k += p.values[i] == v;
    *all = p.n;
    tsdb_points_free(&p);
    return k;
}

static void same_pid(bool oldtmp)
{
    const char *what = oldtmp ? "a process of the same pid, old temporaries there"
                              : "a process of the same pid, the last intent's unlink not synced";
    char src[PATH_MAX], work[PATH_MAX], ack[PATH_MAX + 8], count[PATH_MAX + 16], cmd[3 * PATH_MAX];
    snprintf(src, sizeof src, "%s/src", S);
    snprintf(work, sizeof work, "%s/work", S);
    snprintf(ack, sizeof ack, "%s/ack", S);
    snprintf(count, sizeof count, "%s/undo-count", S);
    sh("rm -rf '%s'%s", src, "");
    tsdb_options o = opts();
    eng *e = NULL;
    uint32_t big, small;
    CHECK(eng_open(src, &o, &e) == 0);
    if (!e)
        return;
    CHECK(eng_series_ex(e, "big", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &big) == 0 && /* the last write of a time wins */
          eng_series_ex(e, "small", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &small) == 0 &&
          put_days(e, big, 1) == 0 && eng_close(e) == 0);
    if (oldtmp)
        setenv("TSDB_INTENTS_OLDTMP", "1", 1);
    int bad = 0, steps = 0, runs = 0;
    bool ended = false, old = false;
    for (int w = 0; w < 5000 && bad < 3 && !ended; w++) {
        int nundo = 1; /* as many as the first run of the step counted */
        for (int undo = 0; undo < nundo && bad < 3; undo++) {
            sh("rm -rf '%s'%s", work, "");
            snprintf(cmd, sizeof cmd, "cp -a '%s' '%s'", src, work);
            if (system(cmd) != 0) {
                failures++;
                return;
            }
            unlink(ack);
            unlink(count);
            int st = run_child_as("--child-samepid", work, ack, w, 0, false, NULL, undo, count);
            if (st != 99 && st != 0) {
                fprintf(stderr, "%s: step %d, operation %d lost: the child exited with %d\n", what, w, undo, st);
                failures++;
                bad++;
                break;
            }
            if (access(ack, F_OK) != 0) /* still the first process: `sweep` has what an insert promises before its answer */
                break;
            if (undo == 0) {
                FILE *f = fopen(count, "r");
                if (!f || fscanf(f, "%d", &nundo) != 1 || nundo < 1)
                    nundo = 1; /* nothing unsynced */
                if (f)
                    fclose(f);
                steps++;
            }
            ended = ended || st == 0;
            runs++;
            tsdb *db = NULL;
            int rc = tsdb_open(work, &o, &db);
            size_t nb = 0, ns = 0, kb = db ? rows_with(db, "big", 2, &nb) : 0, ks = db ? rows_with(db, "small", 7, &ns) : 0;
            if (db)
                tsdb_close(db);
            char left[4][128];
            size_t ntmp = names_of(work, "tmp_", left, 4), ntxn = names_of(work, "txn_", left, 4);
            old = old || (rc == 0 && kb != PARTS * ROWS_PER_PART);
            if (rc != 0 || nb != PARTS * ROWS_PER_PART || kb != nb || ns != 2 * SMALL || ks != ns || ntmp || ntxn) {
                fprintf(stderr,
                        "%s: power lost before operation %d, directory operation %d of %d lost: the next open says %d, "
                        "%zu of %zu rows have the acknowledged value (want %d), %zu of the %d small ones are there, "
                        "%zu tmp_ and %zu txn_ files left\n",
                        what, w, undo, nundo, rc, kb, nb, PARTS * ROWS_PER_PART, ks, 2 * SMALL, ntmp, ntxn);
                failures++;
                bad++;
            }
        }
    }
    unsetenv("TSDB_INTENTS_OLDTMP");
    if (!bad && (!ended || steps < 10)) {
        fprintf(stderr, "%s: only %d steps after the first process\n", what, steps);
        failures++;
        bad++;
    }
    if (old)
        printf("  %s: OLD FILE PUBLISHED (acknowledged values lost)\n", what);
    printf("  %s: power lost at each of %d steps of its open, each unsynced directory operation lost in turn (%d runs): "
           "%s\n", what, steps, runs, bad ? "FAILED" : "every acknowledged row there");
}

/* An insert whose recovery was cut after one rename: the lookup of that part's final name fails, or that of another part's
 * temporary. The open must fail and leave everything for the next one, which has every row. */
static void lookup_case(void)
{
    char dir[PATH_MAX], done[2][128], left[4][128];
    snprintf(dir, sizeof dir, "%s/work", S);
    const int64_t all = PARTS * ROWS_PER_PART;
    const int f0 = failures;
    for (int k = 0; k < 2; k++) {
        make_fixture(dir, FX_FORWARD_STARTED);
        CHECK(names_of(dir, "p", done, 2) == 1);
        drop_test_eio_name = k ? "tmp_1_0.part" : done[0];
        tsdb_options o = opts();
        tsdb *db = NULL;
        int rc = tsdb_open(dir, &o, &db);
        if (db)
            tsdb_close(db);
        if (rc != TSDB_ERR_IO || names_of(dir, "txn_", left, 4) != 1) {
            fprintf(stderr, "a lookup of %s that failed: the open says %d, %zu intents left\n", drop_test_eio_name, rc,
                    names_of(dir, "txn_", left, 4));
            failures++;
        }
        drop_test_eio_name = NULL;
        db = NULL;
        rc = tsdb_open(dir, &o, &db);
        int64_t n = db ? rows_of(db) : -1;
        if (db)
            tsdb_close(db);
        if (rc != 0 || n != all || names_of(dir, "txn_", left, 4) || names_of(dir, "tmp_", left, 4)) {
            printf("  a lookup of the recovery that failed: ROWS WRONG at the next open: %" PRId64 " of %" PRId64 " (%d)\n", n,
                   all, rc);
            failures++;
        }
    }
    if (failures == f0)
        printf("  a lookup of the recovery that failed: the open fails and keeps the intent; every row there after\n");
}

/* An old temporary that the open cannot remove (its unlink fails with EIO), and a directory of the user's with such a name. */
static void leftover_case(void)
{
    char dir[PATH_MAX], left[4][128];
    snprintf(dir, sizeof dir, "%s/work", S);
    const int64_t all = PARTS * ROWS_PER_PART;
    const int f0 = failures;
    make_fixture(dir, FX_FORWARD);
    tsdb_options o = opts();
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0); /* the insert is finished: nothing of it has a temporary name any more */
    if (db)
        tsdb_close(db);
    sh("echo x > '%s/tmp_77_0.part'%s", dir, "");
    drop_test_eio_name = "tmp_77_0.part";
    db = NULL;
    int rc = tsdb_open(dir, &o, &db);
    if (db)
        tsdb_close(db);
    drop_test_eio_name = NULL;
    if (rc != TSDB_ERR_IO) {
        printf("  an old temporary that cannot be removed: the open says %d, ROWS WRONG once its name comes again\n", rc);
        failures++;
    }
    sh("mkdir '%s/tmp_78_0.part'%s", dir, "");
    db = NULL;
    rc = tsdb_open(dir, &o, &db);
    CHECK(rc == 0 && db && rows_of(db) == all);
    if (db)
        tsdb_close(db);
    CHECK(names_of(dir, "tmp_", left, 4) == 1 && strcmp(left[0], "tmp_78_0.part") == 0);
    if (failures == f0)
        printf("  an old temporary that cannot be removed: the open fails; a directory with such a name stays\n");
}

static int mutant_of(const char *name)
{
    return strcmp(name, "unlinkfirst") == 0  ? INTENTS_MUT_UNLINK_FIRST
           : strcmp(name, "overwrite") == 0  ? INTENTS_MUT_OVERWRITE
           : strcmp(name, "noopensync") == 0 ? INTENTS_MUT_NO_OPEN_SYNC
                                             : INTENTS_MUT_NONE;
}

int main(int argc, char **argv)
{
    if (argc == 4 && strncmp(argv[1], "--child", 7) == 0) {
        if (getenv("TSDB_INTENTS_MUTANT"))
            intents_test_mutant = mutant_of(getenv("TSDB_INTENTS_MUTANT"));
        if (strcmp(argv[1], "--child-samepid") == 0)
            return child_samepid(argv[2], argv[3]);
        return child_main(argv[2], strcmp(argv[1], "--child-insert") == 0 ? argv[3] : NULL);
    }
    const char *scratch = "/tmp";
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            if (strcmp(argv[i + 1], "eioasgone") == 0) { /* the lookups are a drop intent's, and so is their planted bug */
                drop_test_mutant = DROP_MUT_EIO_AS_GONE;
                i++;
                continue;
            }
            if ((intents_test_mutant = mutant_of(argv[++i])) == INTENTS_MUT_NONE) {
                fprintf(stderr, "unknown mutant %s\n", argv[i]);
                return 2;
            }
            setenv("TSDB_INTENTS_MUTANT", argv[i], 1); /* the processes the shim cuts run the same bug */
        } else {
            scratch = argv[i];
        }
    }
    char tmpl[sizeof S];
    snprintf(tmpl, sizeof tmpl, "%.*s/test-intents.XXXXXX", (int)sizeof S - 32, scratch);
    if (!mkdtemp(tmpl)) {
        perror("mkdtemp");
        return 1;
    }
    snprintf(S, sizeof S, "%s", tmpl);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    if (!intents_test_mutant) {
        lookup_case();
        leftover_case();
    }
    if (drop_test_mutant) {
        printf("test_intents: %d FAILED\n", failures);
        return failures != 0;
    }
    if (access(SHIM, R_OK) != 0) { /* crashfs is built on Linux only (macOS: docs/macos.md) */
#ifdef __linux__
        fprintf(stderr, "test_intents: %s is missing\n", SHIM);
        return 1;
#else
        printf("test_intents: the power loss runs are skipped (no %s on this platform)\n", SHIM);
        sh("rm -rf '%s'%s", S, "");
        return failures || intents_test_mutant; /* a mutant run must still fail */
#endif
    }
    printf("test_intents: an insert's intent recovered at the open, power lost at every step\n");
    if (intents_test_mutant != INTENTS_MUT_NO_OPEN_SYNC)
        sweep(FX_PUBLISHED);
    if (intents_test_mutant <= INTENTS_MUT_UNLINK_FIRST) {
        sweep(FX_FORWARD);
        sweep(FX_FORWARD_STARTED);
        sweep(FX_UNSYNCED);
    }
    if (intents_test_mutant != INTENTS_MUT_UNLINK_FIRST && intents_test_mutant != INTENTS_MUT_OVERWRITE) {
        same_pid(false);
        same_pid(true);
    }
    if (!intents_test_mutant) {
        sweep(FX_TORN);
        sweep(FX_MISSING);
        sweep(FX_INSERT);
        eio_sweep();
    }
    if (failures == 0)
        sh("rm -rf '%s'%s", S, "");
    if (failures)
        printf("test_intents: %d FAILED\n", failures);
    else
        printf("test_intents: all passed\n");
    return failures != 0;
}
