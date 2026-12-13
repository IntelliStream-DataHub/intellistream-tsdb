/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Drops are atomic (src/part.c, "atomic drops"): a drop of several parts, by tsdb_drop_before or by the TTL drop of
 * the merge thread, is written as a drop intent before its first rename, so a crash anywhere leaves the partition
 * whole or gone at the next open, never half, and never with an older value showing through.
 *
 * The fixture: partition 0 has three parts, A (2500 rows of value 1), B (2000 rows of value 2, over A's first 2000)
 * and C (1000 rows of value 3, over the middle of B's); partition 1 has one part (100 rows of value 9), which
 * tsdb_drop_before(1 day) keeps. Whole partition 0 reads 2500 rows (2, 3, 2, 1); any part of it retired alone shows.
 *  - kill: a child drops and _exits after the first (then the second) rename; the next open must show 0 rows.
 *    The bug (before the intent): the partition stayed half retired (B and C listed: 2000 rows).
 *  - ttl: the TTL drop renames in block order (oldest first; it used to go newest first), and a child killed after
 *    its first rename leaves no part of either partition listed at the next open.
 *  - power: tsdb_drop_before under crashfs with CRASHFS_TEAR, power lost before every tracked operation (the intent's
 *    write, its syncs, each rename, the directory fsync, the unlink): whole or gone, gone once acknowledged. At each
 *    step the seeds draw the unsynced directory operations that survive at random; then CRASHFS_UNDO_ONE loses each
 *    of them in turn with all the others kept, so a window such as "the intent's unlink kept, one rename lost"
 *    (ttlunlinkfirst) is met at its step whatever the draws are (fixed seeds alone once all missed it).
 *  - recover: an open that rolls a drop intent forward (one part already renamed) under the same power loss: gone.
 *  - torn: an intent without its end line: the drop never started, everything is there. damaged: an intent whose
 *    checksum is wrong after all its renames ran reads as torn: the renames stand (the partition is gone), the
 *    intent is removed (as an insert's intent, part.c).
 *  - ec: an .ec name in a drop intent is rolled forward to retired_<name>.ec (r7-gc's name).
 *  - kill with two parts in partition 0 (fixture_parts): a drop of exactly two parts takes an intent too.
 *  - ttl power: the retention drop under crashfs: both partitions whole or both gone (one intent per pass). The
 *    stepped sweep counts operations, which the engine's threads interleave differently from run to run, so it can
 *    miss a window of one operation (ttlunlinkfirst survived a loaded run that way); a hook (drop_test_presync) also
 *    cuts the power right before the directory fsync after the renames, each unsynced directory operation lost in turn.
 *  - beside a settle's swap intent: drop intents are rolled forward last (a swap rolled forward hands the drop its
 *    .ec; a swap whose renames were lost lists the .ec again unless the drop goes after it).
 *  - names: a checksummed intent naming MANIFEST, a path or a retired_ name fails the open, nothing renamed.
 *  - eio: EIO while checking a name at open fails the open; deleted: a part retired and deleted before the crash.
 *  - no space: the intent cannot be written: the drop fails and retires nothing, fail-stop only for
 *    tsdb_drop_before where a DROP marker is logged; a retention pass is never fail-stop, the next one drops.
 * Failures print HALF DROP, TTL ORDER WRONG, EC LEFT, NAMES ACCEPTED, EIO AS GONE or TTL FAIL-STOP, which the
 * mutant runs in the Makefile require.
 *
 *   ./build/test_drops [scratch dir]
 *   ./build/test_drops --mutant nointent|nosync|unlinkfirst|ttlreverse|skipec|dropfirst|nosettled|two|
 *              novalidate|eioasgone|ttlfailstop|ttlunlinkfirst [scratch dir]   must fail
 */
#define _GNU_SOURCE
#include "internal.h"
#ifdef TSDB_EC
#include "ecpart.h"
#include "ecswap.h"
#endif

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define DAY 86400000LL
#define SEEDS 8

static int failures;
static int fixture_parts = 3; /* 2: partition 0 without the third insert (a drop of exactly two parts) */
static bool judge_ttl;        /* judge a retention drop: lift the limit first, both partitions go as one */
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

static tsdb_options opts(int merge_threads)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.wal_sync_ms = 0;
    o.merge_threads = merge_threads;
    o.partition_classes = 0; /* one partition per day */
    o.wal_max_batch_rows = 64;  /* every insert below goes straight to a part */
    o.flush_interval_ms = 1000000;
    return o;
}

static int put(tsdb *db, tsdb_sid id, int64_t t0, int from, int to, float v)
{
    int n = to - from;
    int64_t *ts = malloc((size_t)n * sizeof *ts);
    float *vs = malloc((size_t)n * sizeof *vs);
    for (int i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)(from + i) * 1000;
        vs[i] = v;
    }
    int rc = tsdb_insert_series(db, id, ts, vs, (size_t)n);
    free(ts);
    free(vs);
    return rc;
}

static void make_fixture(const char *dir)
{
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    if (!db)
        return;
    tsdb_sid id;
    CHECK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id) == 0);
    CHECK(put(db, id, 0, 0, 2500, 1) == 0); /* 500 rows of it nothing overwrites: its retirement shows */
    CHECK(put(db, id, 0, 0, 2000, 2) == 0);
    if (fixture_parts == 3)
        CHECK(put(db, id, 0, 500, 1500, 3) == 0);
    CHECK(put(db, id, DAY, 0, 100, 9) == 0);
    tsdb_close(db);
}

static size_t count_prefix(const char *dir, const char *prefix, char out[][128], size_t cap)
{
    DIR *d = opendir(dir);
    size_t n = 0;
    struct dirent *e;
    while (d && (e = readdir(d)))
        if (strncmp(e->d_name, prefix, strlen(prefix)) == 0) {
            if (out && n < cap)
                snprintf(out[n], 128, "%.127s", e->d_name);
            n++;
        }
    if (d)
        closedir(d);
    return n;
}

static int cmp_str(const void *a, const void *b) { return strcmp((const char *)a, (const char *)b); }

enum verdict { V_GONE, V_WHOLE, V_HALF, V_ERR };
static const char *vname[] = {"gone", "whole", "HALF", "error"};

/* Opens dir (no shim) and judges partition 0; partition 1 must be whole (100 rows of 9). */
static enum verdict judge(const char *dir)
{
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return V_ERR;
    tsdb_sid id;
    enum verdict v = V_ERR;
    tsdb_points p = {0}, q = {0};
    if (tsdb_series_lookup(db, "s", &id) == 0 && (!judge_ttl || tsdb_set_retention(db, id, 0) == 0) &&
        tsdb_query_points(db, id, 0, DAY, &p) == 0 &&
        tsdb_query_points(db, id, DAY, 2 * DAY, &q) == 0) {
        bool day1 = q.n == 100;
        for (size_t i = 0; i < q.n; i++)
            day1 = day1 && q.values[i] == 9;
        bool whole = p.n == 2500;
        for (size_t i = 0; whole && i < p.n; i++)
            whole = p.ts[i] == (int64_t)i * 1000 &&
                    p.values[i] == (i >= 2000 ? 1 : i >= 500 && i < 1500 && fixture_parts == 3 ? 3 : 2);
        v = p.n == 0 ? V_GONE : whole ? V_WHOLE : V_HALF;
        if (judge_ttl) /* one intent for the pass: partition 1 goes with partition 0 or stays with it */
            v = v == V_HALF || (day1 ? V_WHOLE : q.n == 0 ? V_GONE : V_HALF) != v ? V_HALF : v;
        else if (!day1)
            v = V_ERR;
        if (v != V_GONE && v != V_WHOLE)
            fprintf(stderr, "  partition 0: %zu rows (first value %g), partition 1: %zu rows\n", p.n,
                    p.n ? (double)p.values[0] : 0.0, q.n);
    }
    tsdb_points_free(&p);
    tsdb_points_free(&q);
    tsdb_close(db);
    if (count_prefix(dir, "txn_", NULL, 0) != 0) {
        fprintf(stderr, "  an intent is left after the open\n");
        return V_ERR;
    }
    return v;
}

/* ---------------------------------------------------------------- kill */

static size_t exit_at;
static void hook_exit(eng *db, const char *name, size_t at)
{
    (void)db;
    (void)name;
    if (at == exit_at)
        _exit(0);
}

static void kill_drop(size_t at)
{
    char work[PATH_MAX];
    snprintf(work, sizeof work, "%s/kill", S);
    make_fixture(work);
    pid_t pid = fork();
    if (pid == 0) {
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        if (tsdb_open(work, &o, &db) != 0)
            _exit(2);
        exit_at = at;
        drop_test_hook = hook_exit;
        tsdb_drop_before(db, DAY);
        _exit(3); /* the hook did not fire */
    }
    int st = -1;
    CHECK(pid > 0 && waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0);
    enum verdict v = judge(work);
    if (v == V_HALF)
        printf("  kill after rename %zu: HALF DROP\n", at + 1);
    CHECK(v == V_GONE);
    printf("  tsdb_drop_before killed after rename %zu: the next open finds the partition %s\n", at + 1, vname[v]);
}

/* ----------------------------------------------------------------- ttl */

static char seen[16][128];
static atomic_int nseen;
static void hook_record(eng *db, const char *name, size_t at)
{
    (void)db;
    (void)at;
    int i = atomic_load(&nseen);
    if (i < 16) {
        snprintf(seen[i], 128, "%s", name);
        atomic_store(&nseen, i + 1);
    }
}

static size_t listed_parts(const char *dir)
{
    char names[64][128];
    size_t n = count_prefix(dir, "p", names, 64), k = 0;
    for (size_t i = 0; i < n && i < 64; i++)
        k += part_file_name(names[i]);
    return k;
}

static int ttl_child(const char *dir, bool kill)
{
    tsdb_options o = opts(1);
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    exit_at = 0;
    drop_test_hook = kill ? hook_exit : hook_record;
    tsdb_sid id;
    if (tsdb_series_lookup(db, "s", &id) != 0 || tsdb_set_retention(db, id, DAY) != 0)
        return 4;
    atomic_store(&nseen, 0);
    for (int i = 0; i < 200 && (kill || atomic_load(&nseen) < 4); i++) /* killed: the hook ends the process */
        usleep(50000);
    drop_test_hook = NULL;
    tsdb_close(db);
    return 0;
}

static void ttl(void)
{
    char work[PATH_MAX];
    snprintf(work, sizeof work, "%s/ttl", S);
    make_fixture(work);
    CHECK(ttl_child(work, false) == 0);
    int n = atomic_load(&nseen);
    bool order = n == 4;
    for (int i = 1; i < n; i++) {
        int64_t pa, pb;
        uint64_t ba, bb;
        order = order && sscanf(seen[i - 1], "p%" SCNd64 "_%" SCNu64, &pa, &ba) == 2 &&
                sscanf(seen[i], "p%" SCNd64 "_%" SCNu64, &pb, &bb) == 2 && (pa < pb || (pa == pb && ba < bb));
    }
    if (!order) {
        printf("  TTL ORDER WRONG:");
        for (int i = 0; i < n; i++)
            printf(" %s", seen[i]);
        printf("\n");
    }
    CHECK(order);
    CHECK(listed_parts(work) == 0);
    printf("  the TTL drop retires %d parts in block order: %s\n", n, order ? "yes" : "no");

    make_fixture(work);
    pid_t pid = fork();
    if (pid == 0)
        _exit(ttl_child(work, true) == 0 ? 3 : 2); /* 0 only from the hook */
    int st = -1;
    CHECK(pid > 0 && waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0);
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    CHECK(tsdb_open(work, &o, &db) == 0); /* the roll-forward */
    if (db)
        tsdb_close(db);
    size_t left = listed_parts(work);
    if (left)
        printf("  TTL drop killed after its first rename: %zu parts still listed: HALF DROP\n", left);
    CHECK(left == 0);
    printf("  the TTL drop killed after its first rename: %zu parts listed at the next open\n", left);
}

/* --------------------------------------------------------------- power */

/* undo >= 0: CRASHFS_UNDO_ONE (every unsynced directory operation kept but that one), their number written to `count` */
static int run_child(const char *mode, const char *dir, const char *ack, int warmup, int seed, int undo,
                     const char *count)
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
        execl(SELF, "test_drops", mode, dir, ack, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* --child-ttl-cut: the shim cuts the power at the next tracked operation once the retention drop's renames are done
 * (SIGUSR2): no count of operations, which the threads interleave differently from run to run */
static void hook_presync(eng *db)
{
    (void)db;
    raise(SIGUSR2);
}

/* --child-drop DIR ACK: open, drop, acknowledge; --child-open DIR -: the open alone; --child-ttl DIR ACK: open with a
 * merge thread (the retention limit is set already) and wait until its retention drop has retired every part;
 * --child-ttl-cut DIR ACK: the same, the power lost before the directory fsync after its renames;
 * --child-stale-discard DIR -: drop fails on retry with openat ENOSPC after unlinking a synced stale intent, then
 * immediately cuts power via SIGUSR2 to verify the stale intent's unlink was dir-synced before returning. */
static int child_stale_discard(const char *dir);

static int child_main(int mode, const char *dir, const char *ack)
{
    if (mode == 4)
        return child_stale_discard(dir);
    if (mode == 3) {
        drop_test_presync = hook_presync;
        mode = 2;
    }
    tsdb_options o = opts(mode == 2 ? 1 : 0);
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    for (int i = 0; mode == 2 && i < 2000 && listed_parts(dir) != 0; i++)
        usleep(5000);
    if (mode == 2 && listed_parts(dir) == 0) { /* the names are gone, not yet durable: nothing is acknowledged */
        int fd = open(ack, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0)
            close(fd);
    }
    if (mode == 1 && tsdb_drop_before(db, DAY) == 0) {
        int fd = open(ack, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0)
            close(fd);
    }
    tsdb_close(db);
    return 0;
}

static void write_intent(const char *dir, char names[][128], size_t n, bool torn, bool damaged)
{
    char buf[4096];
    size_t len = (size_t)snprintf(buf, sizeof buf, "tsdb-drop 1 %zu\n", n);
    for (size_t i = 0; i < n; i++)
        len += (size_t)snprintf(buf + len, sizeof buf - len, "%s\n", names[i]);
    if (!torn)
        len += (size_t)snprintf(buf + len, sizeof buf - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0));
    if (damaged)
        buf[14] ^= 1; /* a byte of the first name */
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/txn_1_100.intent", dir);
    FILE *f = fopen(p, "w");
    CHECK(f && fwrite(buf, 1, len, f) == len);
    if (f)
        fclose(f);
}

static void retire_by_hand(const char *dir, const char *name)
{
    char a[PATH_MAX + 200], b[PATH_MAX + 200];
    snprintf(a, sizeof a, "%s/%s", dir, name);
    snprintf(b, sizeof b, "%s/retired_%s", dir, name);
    CHECK(rename(a, b) == 0);
}

/* the three part names of partition 0, sorted (block order: the blocks are single digits here) */
static size_t p0_names(const char *dir, char names[][128])
{
    size_t n = count_prefix(dir, "p0_", names, 8);
    qsort(names, n < 8 ? n : 8, 128, cmp_str);
    return n;
}

enum { SW_DROP, SW_OPEN, SW_TTL };
static void sweep(int mode)
{
    const bool drop = mode == SW_DROP, ttl_mode = mode == SW_TTL;
    const int seeds = ttl_mode ? 4 : SEEDS;
    char src[PATH_MAX], work[PATH_MAX], ack[PATH_MAX + 8], count[PATH_MAX + 8];
    snprintf(count, sizeof count, "%s/undo-count", S);
    snprintf(src, sizeof src, "%s/src", S);
    snprintf(work, sizeof work, "%s/work", S);
    snprintf(ack, sizeof ack, "%s/ack", S);
    make_fixture(src);
    if (ttl_mode) { /* the limit is set here, without a merge thread: the child's first retention pass drops */
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        tsdb_sid id;
        CHECK(tsdb_open(src, &o, &db) == 0 && tsdb_series_lookup(db, "s", &id) == 0 &&
              tsdb_set_retention(db, id, DAY) == 0);
        if (db)
            tsdb_close(db);
    } else if (!drop) { /* a drop that wrote its intent and renamed one part, then died */
        char names[8][128];
        CHECK(p0_names(src, names) == 3);
        write_intent(src, names, 3, false, false);
        retire_by_hand(src, names[0]);
    }
    const char *what = drop       ? "tsdb_drop_before"
                       : ttl_mode ? "the retention drop"
                                  : "the open rolling a drop intent forward";
    int bad = 0, steps = 0, gone = 0, whole = 0, undos = 0;
    bool half = false;
    for (int w = 0; w < 5000 && bad < 3; w++) {
        bool ended = false;
        int nundo = 1; /* the runs with CRASHFS_UNDO_ONE: 0, then as many as the first loss counted */
        for (int run = 0; run < seeds + nundo && bad < 3; run++) {
            const int seed = run < seeds ? run : 0, undo = run < seeds ? -1 : run - seeds;
            sh("rm -rf '%s'%s", work, "");
            sh("cp -a '%s' '%s'", src, work);
            unlink(ack);
            unlink(count);
            int st = run_child(drop ? "--child-drop" : ttl_mode ? "--child-ttl" : "--child-open", work, ack, w, seed,
                               undo, count);
            if (undo == 0) {
                FILE *cf = fopen(count, "r");
                if (!cf || fscanf(cf, "%d", &nundo) != 1 || nundo < 1)
                    nundo = 1; /* no loss (the child ended) or nothing unsynced: the one run */
                if (cf)
                    fclose(cf);
            }
            undos += undo >= 0;
            if (st != 99 && st != 0) {
                fprintf(stderr, "%s: step %d seed %d undo %d: the child exited with %d\n", what, w, seed, undo, st);
                failures++;
                bad++;
                continue;
            }
            ended = ended || st == 0;
            bool acked = access(ack, F_OK) == 0;
            if (getenv("TSDB_DROPS_TRACE")) {
                char tr[64][128];
                size_t k = count_prefix(work, "", tr, 64);
                printf("w%d s%d u%d st%d:", w, seed, undo, st);
                for (size_t i = 0; i < k && i < 64; i++)
                    if (strstr(tr[i], "p0_") || strncmp(tr[i], "txn_", 4) == 0)
                        printf(" %s", tr[i]);
                printf("\n");
            }
            judge_ttl = ttl_mode;
            enum verdict v = judge(work);
            judge_ttl = false;
            gone += v == V_GONE;
            whole += v == V_WHOLE;
            half = half || v == V_HALF;
            if (v == V_HALF || v == V_ERR || (v == V_WHOLE && ((acked && drop) || mode == SW_OPEN))) {
                fprintf(stderr, "%s: power lost before operation %d (seed %d, undo %d): partition 0 %s%s\n", what, w,
                        seed, undo, vname[v], acked ? " (acknowledged)" : "");
                failures++;
                bad++;
            }
        }
        steps = w + 1;
        if (ended)
            break;
    }
    int cuts = 0, cbad = 0; /* its own count: a stepped sweep that failed three times still runs it */
    for (int undo = 0, nundo = 1; ttl_mode && undo < nundo && cbad < 3; undo++) {
        /* the mutant's window, met by a hook: the renames done, the directory fsync next (with ttlunlinkfirst the
         * intent already unlinked); each unsynced directory operation lost in turn, all the others kept */
        sh("rm -rf '%s'%s", work, "");
        sh("cp -a '%s' '%s'", src, work);
        unlink(ack);
        unlink(count);
        int st = run_child("--child-ttl-cut", work, ack, 1 << 30, 0, undo, count);
        if (undo == 0) {
            FILE *cf = fopen(count, "r");
            if (!cf || fscanf(cf, "%d", &nundo) != 1 || nundo < 2) {
                fprintf(stderr, "%s: the cut before its directory fsync found %d unsynced directory operations "
                        "(the child exited with %d): the window is not there\n", what, nundo, st);
                failures++;
                cbad++;
            }
            if (cf)
                fclose(cf);
        }
        if (st != 99) {
            fprintf(stderr, "%s: cut before its directory fsync, undo %d: the child exited with %d, not at the cut\n",
                    what, undo, st);
            failures++;
            cbad++;
            continue;
        }
        cuts++;
        judge_ttl = true;
        enum verdict v = judge(work);
        judge_ttl = false;
        gone += v == V_GONE;
        whole += v == V_WHOLE;
        half = half || v == V_HALF;
        if (v == V_HALF || v == V_ERR) {
            fprintf(stderr, "%s: power lost before its directory fsync (undo %d): partition 0 %s\n", what, undo,
                    vname[v]);
            failures++;
            cbad++;
        }
    }
    if (ttl_mode)
        printf("  the retention drop cut before its directory fsync: %d runs, each losing one directory operation\n",
               cuts);
    if (mode != SW_OPEN && (!gone || !whole)) {
        fprintf(stderr, "%s: %d cuts left it gone, %d whole: the sweep missed a side\n", what, gone, whole);
        failures++;
    }
    if (half)
        printf("  %s: HALF DROP\n", what);
    printf("  %s: power lost at each of %d steps (%d seeds each, %d runs losing one directory operation; %d gone, "
           "%d whole): %s\n",
           what, steps, seeds, undos, gone, whole,
           bad || cbad ? "FAILED"
           : drop     ? "whole or gone, gone once acknowledged"
           : ttl_mode ? "both partitions whole or both gone"
                      : "gone");
}

/* ------------------------------------------------------- torn, damaged, ec */

static void crafted(void)
{
    char work[PATH_MAX], names[8][128];
    snprintf(work, sizeof work, "%s/crafted", S);

    make_fixture(work);
    CHECK(p0_names(work, names) == 3);
    write_intent(work, names, 3, true, false);
    enum verdict v = judge(work);
    CHECK(v == V_WHOLE);
    printf("  a torn drop intent: the drop never started, partition 0 %s\n", vname[v]);

    make_fixture(work);
    CHECK(p0_names(work, names) == 3);
    write_intent(work, names, 3, false, true);
    for (int i = 0; i < 3; i++)
        retire_by_hand(work, names[i]);
    v = judge(work);
    CHECK(v == V_GONE);
    printf("  a damaged drop intent after all its renames: read as torn, the renames stand: partition 0 %s\n",
           vname[v]);

    make_fixture(work);
    size_t n = p0_names(work, names);
    CHECK(n == 3);
    snprintf(names[n], 128, "p0_90_90_0.ec"); /* a stand-in: without a tier an .ec file is only a name to the open */
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/%s", work, names[n]);
    FILE *f = fopen(p, "w");
    CHECK(f != NULL);
    if (f)
        fclose(f);
    write_intent(work, names, n + 1, false, false);
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    int rc = tsdb_open(work, &o, &db);
    if (db)
        tsdb_close(db);
    snprintf(p, sizeof p, "%s/retired_p0_90_90_0.ec", work);
    bool retired = access(p, F_OK) == 0;
    snprintf(p, sizeof p, "%s/p0_90_90_0.ec", work);
    bool left = access(p, F_OK) == 0;
    if (!retired || left || rc != 0)
        printf("  EC LEFT: the open said %d, retired_ %s, the .ec name %s\n", rc, retired ? "there" : "missing",
               left ? "still there" : "gone");
    CHECK(rc == 0 && retired && !left);
    printf("  an .ec name in a drop intent becomes retired_<name>.ec: %s\n", retired && !left ? "yes" : "no");
}

/* -------------------------------------- beside a settle's swap; names; EIO; deleted parts; a full disk */

static void put_file(const char *dir, const char *name, const char *buf, size_t len)
{
    char p[PATH_MAX + 200];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    FILE *f = fopen(p, "w");
    CHECK(f && fwrite(buf, 1, len, f) == len);
    if (f)
        fclose(f);
}

static bool exists(const char *dir, const char *name)
{
    char p[PATH_MAX + 200];
    snprintf(p, sizeof p, "%s/%s", dir, name);
    return access(p, F_OK) == 0;
}

/* names of partition 0 a reader would list: a part or an .ec part, not retired_ or settled_ */
static size_t listed_p0(const char *dir)
{
    char names[64][128];
    size_t n = count_prefix(dir, "p0_", names, 64), k = 0;
    for (size_t i = 0; i < n && i < 64; i++)
        k += part_file_name(names[i]) || ec_file_name(names[i]);
    return k;
}

/* A settle's swap intent (the oldest part of partition 0 to its .ec) pending beside a drop intent; nothing of either
 * renamed. 0: the drop named the part (the swap is rolled forward at the open, so the drop must take the .ec in its
 * place); 1: the drop named the .ec, and the swap's renames were lost (the drop's intent name reached the disk first),
 * so the swap's roll-forward lists the .ec again unless the drop goes after it. Either way partition 0 must end with
 * nothing listed. The .ec is an empty stand-in, so the open fails after its intents, where this looks. */
static void beside_swap(void)
{
    for (int c = 0; c < 3; c++) {
        char work[PATH_MAX], names[8][128], stem[128], buf[2048], ec[160];
        snprintf(work, sizeof work, "%s/swap%d", S, c);
        make_fixture(work);
        CHECK(p0_names(work, names) == 3);
        snprintf(stem, sizeof stem, "%s", names[0]);
        *strrchr(stem, '.') = '\0';
        snprintf(ec, sizeof ec, "%s.ec", stem);
        size_t len = (size_t)snprintf(buf, sizeof buf, INTENT_V4_HEAD "1\nL tmp_77_77.ec %s\nR %s settled_%s\n", ec,
                                      names[0], names[0]);
        len += (size_t)snprintf(buf + len, sizeof buf - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0));
        put_file(work, "tmp_77_77.ec", "", 0);
        put_file(work, "txn_1_99.intent", buf, len);
        if (c == 2) {
            /* Mid-settle state: R rename already moved .part -> settled_.part, L rename tmp -> .ec not yet durable. */
            char src[PATH_MAX + 128], dst[PATH_MAX + 160];
            snprintf(src, sizeof src, "%s/%s", work, names[0]);
            snprintf(dst, sizeof dst, "%s/settled_%s", work, names[0]);
            CHECK(rename(src, dst) == 0);
        }
        if (c >= 1)
            snprintf(names[0], 128, "%.120s", ec);
        write_intent(work, names, 3, false, false);
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        (void)tsdb_open(work, &o, &db);
        if (db)
            tsdb_close(db);
        char rec[200];
        snprintf(rec, sizeof rec, "retired_%s", ec);
        size_t left = listed_p0(work);
        const char *what = c == 0   ? "the drop named the part"
                           : c == 1 ? "the drop named the .ec, the swap's renames lost"
                                    : "the drop named the .ec, the swap's R rename durable and L pending";
        if (left)
            printf("  beside a settle's swap (%s): %zu names of partition 0 still listed: HALF DROP\n", what, left);
        CHECK(left == 0 && exists(work, rec) && count_prefix(work, "txn_", NULL, 0) == 0);
        printf("  a drop intent beside a settle's swap intent (%s): %zu listed, %s %s\n", what, left, rec,
               exists(work, rec) ? "there" : "missing");
    }
}

/* An intent whose checksum holds but which names something that is no part fails the open and renames nothing. */
static void bad_names(void)
{
    const char *bad[] = {"MANIFEST", "../escape.part", "retired_p0_9_9_0.part"};
    for (size_t b = 0; b < sizeof bad / sizeof *bad; b++) {
        char work[PATH_MAX], names[8][128];
        snprintf(work, sizeof work, "%s/names", S);
        make_fixture(work);
        CHECK(p0_names(work, names) == 3);
        snprintf(names[3], 128, "%s", bad[b]);
        write_intent(work, names, 4, false, false);
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        int rc = tsdb_open(work, &o, &db);
        if (db)
            tsdb_close(db);
        bool ok = rc == TSDB_ERR_CORRUPT && exists(work, "MANIFEST") && listed_p0(work) == 3;
        if (!ok)
            printf("  NAMES ACCEPTED: a checksummed intent naming %s: the open said %d, %zu parts listed\n", bad[b], rc,
                   listed_p0(work));
        CHECK(ok);
    }
    printf("  a checksummed drop intent naming MANIFEST, a path or a retired_ name: the open fails, nothing renamed\n");
}

/* An existence check that fails with EIO fails the open (read as "gone", the part would stay listed); with the
 * error gone the next open finishes the drop. */
static void eio_at_open(void)
{
    char work[PATH_MAX], names[8][128];
    snprintf(work, sizeof work, "%s/eio", S);
    make_fixture(work);
    CHECK(p0_names(work, names) == 3);
    write_intent(work, names, 3, false, false);
    drop_test_eio_name = names[1];
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    int rc = tsdb_open(work, &o, &db);
    drop_test_eio_name = NULL;
    if (db)
        tsdb_close(db);
    if (rc != TSDB_ERR_IO)
        printf("  EIO AS GONE: the open said %d with EIO on %s\n", rc, names[1]);
    CHECK(rc == TSDB_ERR_IO && count_prefix(work, "txn_", NULL, 0) == 1);
    enum verdict v = judge(work);
    CHECK(v == V_GONE);
    printf("  EIO while rolling a drop intent forward: the open fails (%d); the next one finds partition 0 %s\n", rc,
           vname[v]);
}

/* A part retired and its retired_ file deleted before the crash (obsolete_part_lifetime_s, r7-gc): the roll-forward
 * counts it and goes on. */
static void deleted_before(void)
{
    char work[PATH_MAX], names[8][128], p[PATH_MAX + 200];
    snprintf(work, sizeof work, "%s/deleted", S);
    make_fixture(work);
    CHECK(p0_names(work, names) == 3);
    write_intent(work, names, 3, false, false);
    retire_by_hand(work, names[0]);
    snprintf(p, sizeof p, "%s/retired_%s", work, names[0]);
    CHECK(unlink(p) == 0);
    enum verdict v = judge(work);
    CHECK(v == V_GONE);
    printf("  a drop intent whose first part was retired and deleted: partition 0 %s\n", vname[v]);
}

static bool failed(tsdb *db)
{
    char msg[256];
    return tsdb_failed(db, msg, sizeof msg) != 0;
}

/* The intent cannot be written (a full disk). tsdb_drop_before fails and retires nothing; it is fail-stop only where
 * a DROP marker is in the log (drop_test_marker stands in for a leader). A retention pass fails alone even there: no
 * marker precedes it; the next pass drops. */
static void no_space(void)
{
    char work[PATH_MAX];
    snprintf(work, sizeof work, "%s/nospace", S);
    for (int leader = 0; leader < 2; leader++) {
        make_fixture(work);
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        CHECK(tsdb_open(work, &o, &db) == 0);
        if (!db)
            return;
        drop_test_marker = leader;
        drop_test_intent_errno = ENOSPC;
        int rc = tsdb_drop_before(db, DAY);
        drop_test_intent_errno = 0;
        CHECK(rc != 0 && failed(db) == (leader == 1) && listed_p0(work) == 3);
        CHECK(count_prefix(work, "txn_", NULL, 0) == 0);
        if (!leader)
            CHECK(tsdb_drop_before(db, DAY) == 0 && listed_p0(work) == 0);
        drop_test_marker = false;
        tsdb_close(db);
        enum verdict v = judge(work);
        CHECK(v == (leader ? V_WHOLE : V_GONE));
        printf("  tsdb_drop_before on a full disk (%s): fails, %s; partition 0 %s at the next open\n",
               leader ? "a DROP marker logged" : "a single node", leader ? "fail-stop" : "the retry drops", vname[v]);
    }

    make_fixture(work);
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    tsdb_sid id;
    CHECK(tsdb_open(work, &o, &db) == 0 && tsdb_series_lookup(db, "s", &id) == 0 &&
          tsdb_set_retention(db, id, DAY) == 0);
    if (db)
        tsdb_close(db);
    o = opts(1);
    drop_test_marker = true;
    drop_test_intent_errno = ENOSPC;
    atomic_store(&drop_test_intent_fails, 0);
    db = NULL;
    CHECK(tsdb_open(work, &o, &db) == 0);
    if (!db)
        return;
    for (int i = 0; i < 600 && atomic_load(&drop_test_intent_fails) < 2; i++)
        usleep(50000);
    bool stopped = failed(db), passes = atomic_load(&drop_test_intent_fails) >= 2;
    drop_test_intent_errno = 0;
    for (int i = 0; i < 600 && listed_parts(work) != 0; i++)
        usleep(50000);
    if (stopped)
        printf("  TTL FAIL-STOP: a retention pass whose intent failed failed the engine\n");
    CHECK(passes && !stopped && !failed(db) && listed_parts(work) == 0);
    drop_test_marker = false;
    tsdb_close(db);
    printf("  a retention drop on a full disk with a DROP marker possible: the pass fails alone (%s), the next drops "
           "(%zu listed)\n", stopped ? "fail-stop" : "no fail-stop", listed_parts(work));
}

/* ------------------------------------------- unlocked intent I/O; retry on part-set change; purged settled */

static struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    tsdb *db;
    eng *edb;
    tsdb_sid ids[2];
    bool go;
    bool done;
    bool stop;
    bool timed_out;
    bool ok;
    bool blocked_ok;
    int calls;
    int writer_rc;
    int mode;
    bool inject_enospc;
} conc;

static struct timespec wait_deadline(int secs)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += secs;
    return ts;
}

static struct timespec wait_deadline_ms(int ms)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    return ts;
}

static void *unlocked_reader_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&conc.mu);
    while (!conc.go && !conc.stop)
        pthread_cond_wait(&conc.cv, &conc.mu);
    bool run = conc.go;
    pthread_mutex_unlock(&conc.mu);
    if (!run)
        return NULL;

    /* Run while drop_intent_prepare is paused between fdatasync and dir fsync: both latest_rw (read) and db->lock
     * must be free so lookups, snapshots, stats, and writes to partitions > ts complete immediately instead of
     * blocking on NFS round trips. */
    bool ok = true;
    tsdb_latest_result res[2];
    if (tsdb_latest(conc.db, conc.ids, 2, NULL, res) != 0 || res[0].status != 0 ||
        res[0].kind != TSDB_LATEST_VALUE || res[0].v.f32 != 9.0f || res[0].ts != DAY + 99 * 1000 ||
        res[1].status != 0 || res[1].kind != TSDB_LATEST_VALUE || res[1].v.f32 != 1.0f ||
        res[1].ts != 2499 * 1000)
        ok = false;

    tsdb_points p0 = {0}, p1 = {0};
    if (tsdb_query_points(conc.db, conc.ids[0], DAY, 2 * DAY, &p1) != 0 || p1.n != 100 ||
        tsdb_query_points(conc.db, conc.ids[0], 0, DAY, &p0) != 0 || p0.n != 2500)
        ok = false;
    tsdb_points_free(&p0);
    tsdb_points_free(&p1);

    tsdb_stats st;
    if (tsdb_get_stats(conc.db, &st) != 0 || st.parts < 4)
        ok = false;

    /* A standalone write to a partition > ts (day 2) must also complete without blocking on drop_intent_prepare. */
    if (put(conc.db, conc.ids[0], 2 * DAY, 0, 100, 7) != 0)
        ok = false;

    pthread_mutex_lock(&conc.mu);
    conc.ok = ok;
    conc.done = true;
    pthread_cond_broadcast(&conc.cv);
    pthread_mutex_unlock(&conc.mu);
    return NULL;
}

static void hook_unlocked_io(eng *db)
{
    (void)db;
    pthread_mutex_lock(&conc.mu);
    conc.calls++;
    conc.go = true;
    pthread_cond_broadcast(&conc.cv);
    struct timespec dl = wait_deadline(5);
    while (!conc.done) {
        if (pthread_cond_timedwait(&conc.cv, &conc.mu, &dl) == ETIMEDOUT) {
            conc.timed_out = true;
            break;
        }
    }
    pthread_mutex_unlock(&conc.mu);
}

/* Verifies that concurrent latest lookups, point queries, stats calls, and writes to partitions > ts are NOT blocked
 * while drop_intent_prepare runs its fdatasync and pre-rename directory fsync (fails on a 5 s timeout if latest_rw or
 * db->lock is held). */
static void unlocked_intent_io(void)
{
    char work[PATH_MAX];
    snprintf(work, sizeof work, "%s/unlocked", S);
    make_fixture(work);
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    CHECK(tsdb_open(work, &o, &db) == 0);
    if (!db)
        return;
    tsdb_sid id_s, id_old;
    CHECK(tsdb_series_lookup(db, "s", &id_s) == 0);
    CHECK(tsdb_series(db, "old_only", &id_old) == 0);
    CHECK(put(db, id_old, 0, 0, 2500, 1) == 0);

    tsdb_sid ids[2] = {id_s, id_old};
    tsdb_latest_result warm[2];
    CHECK(tsdb_latest(db, ids, 2, NULL, warm) == 0 && warm[0].kind == TSDB_LATEST_VALUE &&
          warm[1].kind == TSDB_LATEST_VALUE);

    memset(&conc, 0, sizeof conc);
    pthread_mutex_init(&conc.mu, NULL);
    pthread_cond_init(&conc.cv, NULL);
    conc.db = db;
    conc.ids[0] = id_s;
    conc.ids[1] = id_old;

    pthread_t th;
    CHECK(pthread_create(&th, NULL, unlocked_reader_main, NULL) == 0);
    drop_test_intent_hook = hook_unlocked_io;
    int rc = tsdb_drop_before(db, DAY);
    drop_test_intent_hook = NULL;

    pthread_mutex_lock(&conc.mu);
    conc.stop = true;
    pthread_cond_broadcast(&conc.cv);
    pthread_mutex_unlock(&conc.mu);
    pthread_join(th, NULL);
    pthread_cond_destroy(&conc.cv);
    pthread_mutex_destroy(&conc.mu);

    CHECK(rc == 0);
    if (drop_test_mutant != DROP_MUT_NO_INTENT) {
        if (conc.timed_out)
            printf("  INTENT LOCK BLOCKED: concurrent reader timed out while drop intent I/O was in progress\n");
        CHECK(conc.calls == 1 && !conc.timed_out && conc.ok);
    }

    tsdb_latest_result after[2];
    CHECK(tsdb_latest(db, ids, 2, NULL, after) == 0 && after[0].status == 0 &&
          after[0].kind == TSDB_LATEST_VALUE &&
          after[0].v.f32 == (drop_test_mutant == DROP_MUT_NO_INTENT ? 9.0f : 7.0f) && after[1].status == 0 &&
          after[1].kind == TSDB_LATEST_NONE);
    tsdb_close(db);
    CHECK(judge(work) == V_GONE);
    printf("  concurrent lookups, queries, and newer-partition writes during drop intent I/O: %s (hook calls=%d)\n",
           !conc.timed_out && conc.ok ? "unblocked" : "BLOCKED", conc.calls);
}

static void *blocked_writer_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&conc.mu);
    while (!conc.go && !conc.stop)
        pthread_cond_wait(&conc.cv, &conc.mu);
    bool run = conc.go;
    int mode = conc.mode;
    pthread_mutex_unlock(&conc.mu);
    if (!run)
        return NULL;

    int rc = 0;
    if (mode == 0) {
        rc = put(conc.db, conc.ids[0], 0, 1500, 2000, 4); /* large insert -> parts_publish */
    } else if (mode == 1) {
        rc = put(conc.db, conc.ids[0], 0, 1500, 1700, 4); /* small insert -> memtable -> tsdb_flush */
        if (rc == 0)
            rc = tsdb_flush(conc.db);
    } else {
        rc = tsdb_delete_range(conc.db, conc.ids[0], 0, 500000); /* eng_replace_range -> delete.c */
    }

    pthread_mutex_lock(&conc.mu);
    conc.writer_rc = rc;
    conc.done = true;
    pthread_cond_broadcast(&conc.cv);
    pthread_mutex_unlock(&conc.mu);
    return NULL;
}

static void hook_block_pub(eng *db)
{
    (void)db;
    pthread_mutex_lock(&conc.mu);
    conc.calls++;
    conc.go = true;
    pthread_cond_broadcast(&conc.cv);
    /* Wait 60 ms: a standalone publisher touching partition 0 must stay blocked in db_pub_begin while drop_retire
     * holds db->drop_settled across drop_intent_prepare, and must NOT complete before drop_retire finishes. */
    struct timespec dl = wait_deadline_ms(60);
    while (!conc.done) {
        if (pthread_cond_timedwait(&conc.cv, &conc.mu, &dl) == ETIMEDOUT)
            break;
    }
    conc.blocked_ok = !conc.done;
    pthread_mutex_unlock(&conc.mu);
}

/* Verifies that standalone publications touching a dropping partition (large insert, memtable flush, range delete)
 * wait in db_pub_begin until drop_retire finishes, so they linearize cleanly after tsdb_drop_before and never commit
 * a part alongside a durable drop intent. */
static void standalone_pub_blocked(void)
{
    if (drop_test_mutant == DROP_MUT_NO_INTENT)
        return;
    const char *mname[] = {"large insert", "memtable flush", "range delete"};
    for (int mode = 0; mode < 3; mode++) {
        char work[PATH_MAX];
        snprintf(work, sizeof work, "%s/pubblock%d", S, mode);
        make_fixture(work);
        tsdb_options o = opts(0);
        if (mode == 1)
            o.wal_max_batch_rows = 10000; /* keep the 200-row write in the memtable until tsdb_flush */
        tsdb *db = NULL;
        CHECK(tsdb_open(work, &o, &db) == 0);
        if (!db)
            return;
        tsdb_sid id_s;
        CHECK(tsdb_series_lookup(db, "s", &id_s) == 0);

        memset(&conc, 0, sizeof conc);
        pthread_mutex_init(&conc.mu, NULL);
        pthread_cond_init(&conc.cv, NULL);
        conc.db = db;
        conc.ids[0] = id_s;
        conc.mode = mode;

        pthread_t th;
        CHECK(pthread_create(&th, NULL, blocked_writer_main, NULL) == 0);
        drop_test_intent_hook = hook_block_pub;
        int rc = tsdb_drop_before(db, DAY);
        drop_test_intent_hook = NULL;

        pthread_mutex_lock(&conc.mu);
        conc.stop = true;
        pthread_cond_broadcast(&conc.cv);
        pthread_mutex_unlock(&conc.mu);
        pthread_join(th, NULL);
        pthread_cond_destroy(&conc.cv);
        pthread_mutex_destroy(&conc.mu);

        CHECK(rc == 0 && conc.calls == 1 && conc.blocked_ok && conc.done && conc.writer_rc == 0);
        tsdb_points p = {0};
        CHECK(tsdb_query_points(db, id_s, 0, DAY, &p) == 0);
        size_t want = mode == 0 ? 500 : mode == 1 ? 200 : 0;
        bool vals_ok = p.n == want;
        for (size_t i = 0; vals_ok && i < p.n; i++)
            vals_ok = p.ts[i] == (int64_t)(1500 + i) * 1000 && p.values[i] == 4.0f;
        CHECK(vals_ok);
        tsdb_points_free(&p);
        tsdb_close(db);
        CHECK(count_prefix(work, "txn_", NULL, 0) == 0);
        printf("  standalone %s touching dropping partition blocked until drop finished: %s (rows=%zu)\n", mname[mode],
               conc.blocked_ok && vals_ok ? "ok" : "FAILED", want);
    }
}

#ifdef TSDB_EC
static atomic_uint test_ec_seq;

/* Makes a fake .ec stand-in for listed .part p (as tests/test_ecswap.c make_ec) and commits a 1-to-1 R7 settle swap
 * via ec_swap_commit, which runs concurrently with drop_intent_prepare without waiting on db->drop_settled. */
static int swap_first_p0(eng *db)
{
    part *in = NULL;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        if (db->parts[i]->partition == 0 && part_file_name(db->parts[i]->name)) {
            in = db->parts[i];
            part_ref(in);
            break;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (!in)
        return TSDB_ERR_NOTFOUND;
    char tmp[64];
    snprintf(tmp, sizeof tmp, "tmp_%d_%u.ec", (int)getpid(), 800000 + atomic_fetch_add(&test_ec_seq, 1));
    int fd = openat(db->dirfd, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        part_unref(in);
        return TSDB_ERR_IO;
    }
    bool ok = write(fd, in->map, in->map_len) == (ssize_t)in->map_len && fsync(fd) == 0;
    close(fd);
    if (!ok) {
        unlinkat(db->dirfd, tmp, 0);
        part_unref(in);
        return TSDB_ERR_IO;
    }
    part *ec = NULL;
    int rc = part_open_as(db->dirfd, tmp, in->name, false, false, &ec);
    if (rc != 0 || !ec) {
        unlinkat(db->dirfd, tmp, 0);
        part_unref(in);
        return rc ? rc : TSDB_ERR_IO;
    }
    ec->verify = in->verify;
    snprintf(ec->name, sizeof ec->name, "%.*s.ec", (int)(strlen(in->name) - 5), in->name);
    if (part_set_pending(ec, tmp) != 0) {
        unlinkat(db->dirfd, tmp, 0);
        part_unref(ec);
        part_unref(in);
        return TSDB_ERR_NOMEM;
    }
    struct ecpart *ep = calloc(1, sizeof *ep);
    if (!ep) {
        unlinkat(db->dirfd, tmp, 0);
        part_unref(ec);
        part_unref(in);
        return TSDB_ERR_NOMEM;
    }
    ep->test_mark = true;
    atomic_store(&ec->ec, ep);
    rc = ec_swap_commit(db, &in, &ec, 1);
    part_unref(ec);
    part_unref(in);
    return rc;
}

static void *retry_swapper_main(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&conc.mu);
    while (!conc.go && !conc.stop)
        pthread_cond_wait(&conc.cv, &conc.mu);
    bool run = conc.go;
    eng *edb = conc.edb;
    bool set_enospc = conc.inject_enospc;
    pthread_mutex_unlock(&conc.mu);
    if (!run)
        return NULL;

    int rc = swap_first_p0(edb);
    if (set_enospc)
        drop_test_intent_errno = -ENOSPC; /* fail retry openat so only fail_unlocked's eng_sync_dir syncs unlink */

    pthread_mutex_lock(&conc.mu);
    conc.writer_rc = rc;
    conc.done = true;
    pthread_cond_broadcast(&conc.cv);
    pthread_mutex_unlock(&conc.mu);
    return NULL;
}

static void hook_retry_change(eng *db)
{
    pthread_mutex_lock(&conc.mu);
    int c = ++conc.calls;
    if (c == 1) {
        conc.edb = db;
        conc.go = true;
        pthread_cond_broadcast(&conc.cv);
        struct timespec dl = wait_deadline(5);
        while (!conc.done) {
            if (pthread_cond_timedwait(&conc.cv, &conc.mu, &dl) == ETIMEDOUT) {
                conc.timed_out = true;
                break;
            }
        }
    }
    pthread_mutex_unlock(&conc.mu);
}

/* Verifies the retry path when a concurrent R7 1-to-1 settle swap replaces a .part with its .ec while
 * drop_intent_prepare runs without locks: (a) the stale intent is unlinked, a fresh intent is written for the
 * updated part set, and all 3 parts are dropped atomically; (b) if the retry fails on openat (ENOSPC), the stale
 * intent is durably removed before drop_pending clears so all 3 parts stay intact and a later drop succeeds. */
static void retry_on_change(void)
{
    for (int fail_retry = 0; fail_retry < 2; fail_retry++) {
        char work[PATH_MAX];
        snprintf(work, sizeof work, "%s/retry%d", S, fail_retry);
        make_fixture(work);
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        CHECK(tsdb_open(work, &o, &db) == 0);
        if (!db)
            return;

        memset(&conc, 0, sizeof conc);
        pthread_mutex_init(&conc.mu, NULL);
        pthread_cond_init(&conc.cv, NULL);
        conc.db = db;
        conc.inject_enospc = fail_retry == 1;

        pthread_t th;
        CHECK(pthread_create(&th, NULL, retry_swapper_main, NULL) == 0);
        drop_test_intent_hook = hook_retry_change;
        int rc = tsdb_drop_before(db, DAY);
        drop_test_intent_hook = NULL;
        drop_test_intent_errno = 0;

        pthread_mutex_lock(&conc.mu);
        conc.stop = true;
        pthread_cond_broadcast(&conc.cv);
        pthread_mutex_unlock(&conc.mu);
        pthread_join(th, NULL);
        pthread_cond_destroy(&conc.cv);
        pthread_mutex_destroy(&conc.mu);

        if (drop_test_mutant != DROP_MUT_NO_INTENT) {
            CHECK(!conc.timed_out && conc.writer_rc == 0);
            if (!fail_retry) {
                CHECK(conc.calls == 2 && rc == 0 && listed_p0(work) == 0 && count_prefix(work, "txn_", NULL, 0) == 0);
            } else {
                CHECK(conc.calls == 1 && rc != 0 && !failed(db) && listed_p0(work) == 3 &&
                      count_prefix(work, "txn_", NULL, 0) == 0);
                /* A retry drop now retires all 3 parts (.ec + 2 .part) cleanly. */
                CHECK(tsdb_drop_before(db, DAY) == 0 && listed_p0(work) == 0 &&
                      count_prefix(work, "txn_", NULL, 0) == 0);
            }
        }
        tsdb_close(db);
        CHECK(judge(work) == V_GONE);
        printf("  part set changed by settle swap during drop intent I/O (%s): ok (hook calls=%d)\n",
               fail_retry ? "retry ENOSPC cleans stale intent" : "retried and dropped all 3 parts", conc.calls);
    }
}

static void hook_stale_discard(eng *db)
{
    if (swap_first_p0(db) == 0)
        drop_test_intent_errno = -ENOSPC;
}

/* Child for stale_discard_power: triggers a stale-intent discard on retry openat ENOSPC, then immediately pulls the
 * plug via SIGUSR2 under crashfs so any missing eng_sync_dir after unlinking the stale intent resurrects it. */
static int child_stale_discard(const char *dir)
{
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    drop_test_intent_hook = hook_stale_discard;
    int rc = tsdb_drop_before(db, DAY);
    drop_test_intent_hook = NULL;
    drop_test_intent_errno = 0;
    if (rc == 0 || failed(db))
        return 3;
    raise(SIGUSR2);
    int fd = open(dir, O_RDONLY);
    if (fd >= 0) {
        (void)fsync(fd);
        close(fd);
    }
    tsdb_close(db);
    return 4;
}

/* Crashfs power-loss test for stale-intent dir-sync in drop_retire: if eng_sync_dir after unlinking the stale intent
 * is omitted, CRASHFS_UNDO_ONE undoes the unlink, leaving the stale intent on disk to roll forward at the next open. */
static void stale_discard_power(void)
{
    if (drop_test_mutant != DROP_MUT_NONE)
        return;
    char src[PATH_MAX], work[PATH_MAX], ack[PATH_MAX + 8], count[PATH_MAX + 8];
    snprintf(src, sizeof src, "%s/stale-src", S);
    snprintf(work, sizeof work, "%s/stale-work", S);
    snprintf(ack, sizeof ack, "%s/stale-ack", S);
    snprintf(count, sizeof count, "%s/stale-undo", S);
    make_fixture(src);
    int runs = 0;
    for (int undo = 0, nundo = 1; undo < nundo; undo++) {
        sh("rm -rf '%s'%s", work, "");
        sh("cp -a '%s' '%s'", src, work);
        unlink(count);
        int st = run_child("--child-stale-discard", work, ack, 1 << 20, 0, undo, count);
        if (undo == 0) {
            FILE *cf = fopen(count, "r");
            if (!cf || fscanf(cf, "%d", &nundo) != 1 || nundo < 1)
                nundo = 1;
            if (cf)
                fclose(cf);
        }
        CHECK(st == 99);
        runs++;
        size_t intents = count_prefix(work, "txn_", NULL, 0);
        /* Open (may fail after intents_recover because of the stand-in .ec) and verify nothing was retired. */
        tsdb_options o = opts(0);
        tsdb *db = NULL;
        (void)tsdb_open(work, &o, &db);
        if (db)
            tsdb_close(db);
        size_t p0 = listed_p0(work);
        if (intents != 0 || p0 != 3)
            printf("  STALE INTENT SURVIVED POWER LOSS (undo %d): %zu txn_ files, %zu listed in p0\n", undo, intents,
                   p0);
        CHECK(intents == 0 && p0 == 3);
    }
    printf("  stale drop intent discard under crashfs (%d undo runs): stale intent durably removed\n", runs);
}
#else
static int child_stale_discard(const char *dir)
{
    (void)dir;
    return 0;
}
static void retry_on_change(void)
{
    printf("  part set changed by settle swap during drop intent I/O: skipped (NO_EC)\n");
}
static void stale_discard_power(void)
{
    printf("  stale drop intent discard under crashfs: skipped (NO_EC)\n");
}
#endif

/* A drop intent naming a .part whose settle swap finished and whose settled_ source was already purged before a crash
 * still retires the .ec file at open (same stem, block numbers are never reused). */
static void settled_purged_recover(void)
{
    char work[PATH_MAX], names[8][128], stem[128], ec[160], rec[200], p[PATH_MAX + 200];
    snprintf(work, sizeof work, "%s/settled_purged", S);
    make_fixture(work);
    CHECK(p0_names(work, names) == 3);
    write_intent(work, names, 3, false, false);
    snprintf(stem, sizeof stem, "%s", names[0]);
    *strrchr(stem, '.') = '\0';
    snprintf(ec, sizeof ec, "%s.ec", stem);
    snprintf(p, sizeof p, "%s/%s", work, names[0]);
    CHECK(unlink(p) == 0);
    put_file(work, ec, "", 0);
    tsdb_options o = opts(0);
    tsdb *db = NULL;
    (void)tsdb_open(work, &o, &db);
    if (db)
        tsdb_close(db);
    snprintf(rec, sizeof rec, "retired_%s", ec);
    size_t left = listed_p0(work);
    if (left)
        printf("  settled source purged before crash: %zu names of partition 0 still listed: HALF DROP\n", left);
    CHECK(left == 0 && exists(work, rec) && count_prefix(work, "txn_", NULL, 0) == 0);
    printf("  drop intent whose settled_ source was already purged: %zu listed, %s %s\n", left, rec,
           exists(work, rec) ? "there" : "missing");
}

static int parse_mutant(const char *m)
{
    static const char *names[] = {"",          "nointent",  "nosync",     "unlinkfirst", "ttlreverse",
                                  "skipec",    "dropfirst", "nosettled",  "novalidate",  "eioasgone",
                                  "ttlfailstop", "ttlunlinkfirst", "two"};
    for (int i = 1; i < (int)(sizeof names / sizeof *names); i++)
        if (strcmp(m, names[i]) == 0)
            return i;
    return -1;
}

int main(int argc, char **argv)
{
    if (getenv("TSDB_DROP_MUTANT"))
        drop_test_mutant = parse_mutant(getenv("TSDB_DROP_MUTANT"));
    if (argc == 4 && (strcmp(argv[1], "--child-drop") == 0 || strcmp(argv[1], "--child-open") == 0 ||
                      strcmp(argv[1], "--child-ttl") == 0 || strcmp(argv[1], "--child-ttl-cut") == 0 ||
                      strcmp(argv[1], "--child-stale-discard") == 0))
        return child_main(strcmp(argv[1], "--child-drop") == 0            ? 1
                          : strcmp(argv[1], "--child-ttl") == 0           ? 2
                          : strcmp(argv[1], "--child-ttl-cut") == 0       ? 3
                          : strcmp(argv[1], "--child-stale-discard") == 0 ? 4
                                                                          : 0,
                          argv[2], argv[3]);
    const char *scratch = "/tmp";
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            if ((drop_test_mutant = parse_mutant(argv[++i])) < 0) {
                fprintf(stderr, "unknown mutant %s\n", argv[i]);
                return 2;
            }
            setenv("TSDB_DROP_MUTANT", argv[i], 1); /* the processes the shim cuts run the same bug */
        } else {
            scratch = argv[i];
        }
    }
    char tmpl[sizeof S];
    snprintf(tmpl, sizeof tmpl, "%.*s/test-drops.XXXXXX", (int)sizeof S - 32, scratch);
    if (!mkdtemp(tmpl)) {
        perror("mkdtemp");
        return 1;
    }
    snprintf(S, sizeof S, "%s", tmpl);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    printf("test_drops: a drop is whole or not at all after a crash\n");
    kill_drop(0);
    kill_drop(1);
    fixture_parts = 2; /* a drop of exactly two parts takes an intent too */
    kill_drop(0);
    fixture_parts = 3;
    ttl();
    crafted();
    beside_swap();
    bad_names();
    eio_at_open();
    deleted_before();
    no_space();
    unlocked_intent_io();
    standalone_pub_blocked();
    retry_on_change();
    settled_purged_recover();
    if (access(SHIM, R_OK) == 0) {
        stale_discard_power();
        sweep(SW_DROP);
        sweep(SW_OPEN);
        sweep(SW_TTL);
    } else {
#ifdef __linux__
        fprintf(stderr, "test_drops: %s is missing\n", SHIM);
        failures++;
#else
        printf("test_drops: the power-loss sweeps skipped (no %s on this platform)\n", SHIM);
#endif
    }
    if (failures == 0)
        sh("rm -rf '%s'%s", S, "");
    if (failures)
        printf("test_drops: %d FAILED\n", failures);
    else
        printf("test_drops: all passed\n");
    return failures != 0;
}
