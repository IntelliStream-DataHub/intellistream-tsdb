/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Regression tests for dir_open_own() and concurrent/nested directory scans over shared directory fds
 * (docs/tasks/dir-scan-dup.md).
 *
 * A dup() / F_DUPFD of a directory fd shares its open file description (and therefore its directory offset)
 * with the original fd and every other dup of it. Two scans at once (two threads, or a nested scan inside the
 * callback of another) rewind and advance the same offset between them, silently dropping or duplicating entries
 * without returning an error. dir_open_own() opens a fresh open file description via
 * openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC).
 *
 * Tests:
 *  1. dir_open_own edge cases: invalid fd (-1 -> EBADF), non-directory fd (ENOTDIR), AT_FDCWD, and independent
 *     offset starting at 0 when another DIR* on the same dirfd is mid-scan.
 *  2. Nested scan over 4000 files on a single dirfd:
 *     - positive test: dir_open_own() sees 100% of entries with zero misses and zero duplicates in both outer and
 *       inner scans;
 *     - negative control: fdopendir(dup(dirfd)) + rewinddir() loses entries on the exact same nested scan.
 *  3. Multi-threaded concurrent scans over 2000 files on a single shared dirfd: every thread sees 100% of entries
 *     with zero misses and zero duplicates on every pass.
 *  4. Live engine db->dirfd concurrency: concurrent feed_scan_retained(), feed_dir_state(), snap_make()/snap_release()
 *     (which scans db->dirfd via list_segs() and cleans up via rm_dir_depth()), and live writes + flushes + merges on
 *     one leader engine. Every retained-segment scan sees the exact count and byte total, zero snapshots fail
 *     unexpectedly, and all written rows read back intact.
 *
 *   ./build/test_dirscan [scratch dir]
 */
#define _GNU_SOURCE
#include "feed.h"
#include "internal.h"
#include "replica.h"
#include "scratch.h"
#include "snapshot.h"
#include "watchdog.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);                                   \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static const char *ROOT;

/* ---- 1. dir_open_own edge cases ---- */

static void test_edge_cases(void)
{
    errno = 0;
    DIR *d = dir_open_own(-1);
    CHECK(d == NULL && errno == EBADF);

    char fp[PATH_MAX];
    CHECK(snprintf(fp, sizeof fp, "%s/regular.txt", ROOT) < (int)sizeof fp);
    int rfd = open(fp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    CHECK(rfd >= 0);
    if (rfd >= 0) {
        errno = 0;
        d = dir_open_own(rfd);
        CHECK(d == NULL && errno == ENOTDIR);
        close(rfd);
    }

    d = dir_open_own(AT_FDCWD);
    CHECK(d != NULL);
    if (d) {
        errno = 0;
        struct dirent *e = readdir(d);
        CHECK(e != NULL);
        closedir(d);
    }

    /* Fresh DIR* from dir_open_own starts at offset 0 and does not disturb an in-progress scan on the same dirfd */
    char dp[PATH_MAX];
    CHECK(snprintf(dp, sizeof dp, "%s/edge_dir", ROOT) < (int)sizeof dp);
    CHECK(mkdir(dp, 0755) == 0);
    int dfd = open(dp, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(dfd >= 0);
    for (int i = 0; i < 64; i++) {
        char nm[32];
        snprintf(nm, sizeof nm, "e_%04d", i);
        int fd = openat(dfd, nm, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        CHECK(fd >= 0);
        if (fd >= 0)
            close(fd);
    }
    DIR *d1 = dir_open_own(dfd);
    CHECK(d1 != NULL);
    int c1 = 0, c2 = 0;
    struct dirent *e;
    while (d1 && (e = readdir(d1)) != NULL) {
        if (strncmp(e->d_name, "e_", 2) != 0)
            continue;
        c1++;
        if (c1 == 10) {
            DIR *d2 = dir_open_own(dfd);
            CHECK(d2 != NULL);
            struct dirent *e2;
            while (d2 && (e2 = readdir(d2)) != NULL)
                if (strncmp(e2->d_name, "e_", 2) == 0)
                    c2++;
            if (d2)
                closedir(d2);
        }
    }
    if (d1)
        closedir(d1);
    close(dfd);
    CHECK(c1 == 64 && c2 == 64);
    printf("  dir_open_own edge cases (EBADF, ENOTDIR, AT_FDCWD, independent offset)\n");
}

/* ---- 2. Nested scan (positive + negative dup control) ---- */

static int parse_file_idx(const char *name, int limit)
{
    int idx = -1, consumed = 0;
    if (sscanf(name, "f_%06d%n", &idx, &consumed) != 1 || name[consumed] != '\0')
        return -1;
    return idx >= 0 && idx < limit ? idx : -1;
}

static DIR *open_dir_mode(int dirfd, bool use_buggy_dup)
{
    if (!use_buggy_dup)
        return dir_open_own(dirfd);
    int nfd = dup(dirfd);
    if (nfd < 0)
        return NULL;
    DIR *d = fdopendir(nfd);
    if (!d) {
        close(nfd);
        return NULL;
    }
    rewinddir(d);
    return d;
}

static int scan_all(int dirfd, int nfiles, bool use_buggy_dup, int *misses_out, int *dups_out)
{
    uint8_t *seen = calloc((size_t)nfiles, 1);
    if (!seen)
        abort();
    DIR *d = open_dir_mode(dirfd, use_buggy_dup);
    if (!d) {
        free(seen);
        return -1;
    }
    int total = 0, dups = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)) != NULL; errno = 0) {
        int idx = parse_file_idx(e->d_name, nfiles);
        if (idx < 0)
            continue;
        if (seen[idx])
            dups++;
        else
            total++;
        seen[idx]++;
    }
    int err = errno;
    closedir(d);
    int misses = 0;
    for (int i = 0; i < nfiles; i++)
        if (!seen[i])
            misses++;
    free(seen);
    if (misses_out)
        *misses_out = misses;
    if (dups_out)
        *dups_out = dups;
    return err ? -1 : total;
}

static void run_nested_scan(int dirfd, int nfiles, bool use_buggy_dup, int *outer_unique, int *outer_dups,
                            int *inner_runs, int *inner_bad)
{
    uint8_t *seen = calloc((size_t)nfiles, 1);
    if (!seen)
        abort();
    DIR *d = open_dir_mode(dirfd, use_buggy_dup);
    CHECK(d != NULL);
    int count = 0, unique = 0, dups = 0, iruns = 0, ibad = 0;
    struct dirent *e;
    for (errno = 0; d && (e = readdir(d)) != NULL; errno = 0) {
        int idx = parse_file_idx(e->d_name, nfiles);
        if (idx < 0)
            continue;
        if (seen[idx])
            dups++;
        else
            unique++;
        seen[idx]++;
        count++;
        if (count == 1 || count == nfiles / 2) {
            int im = 0, id = 0;
            int got = scan_all(dirfd, nfiles, use_buggy_dup, &im, &id);
            iruns++;
            if (got != nfiles || im != 0 || id != 0)
                ibad++;
        }
    }
    CHECK(errno == 0);
    if (d)
        closedir(d);
    free(seen);
    *outer_unique = unique;
    *outer_dups = dups;
    *inner_runs = iruns;
    *inner_bad = ibad;
}

static void populate_files(int dirfd, int nfiles)
{
    for (int i = 0; i < nfiles; i++) {
        char nm[32];
        snprintf(nm, sizeof nm, "f_%06d", i);
        int fd = openat(dirfd, nm, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        CHECK(fd >= 0);
        if (fd >= 0)
            close(fd);
    }
}

static void test_nested_scan(void)
{
    const int nfiles = 4000; /* spans many getdents64 buffer refills */
    char dp[PATH_MAX];
    CHECK(snprintf(dp, sizeof dp, "%s/nested_dir", ROOT) < (int)sizeof dp);
    CHECK(mkdir(dp, 0755) == 0);
    int dfd = open(dp, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(dfd >= 0);
    populate_files(dfd, nfiles);

    /* Positive test: dir_open_own gives each scan its own offset */
    int unique = 0, dups = 0, iruns = 0, ibad = 0;
    run_nested_scan(dfd, nfiles, false, &unique, &dups, &iruns, &ibad);
    CHECK(iruns == 2 && ibad == 0);
    CHECK(unique == nfiles && dups == 0);

    /* Negative control: the old fdopendir(dup(dirfd)) + rewinddir loses entries on the exact same test */
    int bug_unique = 0, bug_dups = 0, bug_iruns = 0, bug_ibad = 0;
    run_nested_scan(dfd, nfiles, true, &bug_unique, &bug_dups, &bug_iruns, &bug_ibad);
    CHECK(bug_iruns >= 1);
    CHECK(bug_unique < nfiles);
    if (bug_unique >= nfiles)
        fprintf(stderr, "  negative control unexpectedly saw all %d of %d files with dup()\n", bug_unique, nfiles);

    close(dfd);
    printf("  nested scan of %d files: dir_open_own saw %d/%d (0 dups); dup() negative control saw %d/%d\n", nfiles,
           unique, nfiles, bug_unique, nfiles);
}

/* ---- 3. Concurrent multi-threaded scans on one shared dirfd ---- */

typedef struct {
    int dirfd;
    int nfiles;
    int iters;
    atomic_int *go;
    atomic_int *bad;
} mt_scan_arg;

static void *mt_scan_worker(void *p)
{
    mt_scan_arg *a = p;
    while (!atomic_load_explicit(a->go, memory_order_acquire))
        ;
    for (int i = 0; i < a->iters; i++) {
        int misses = 0, dups = 0;
        int got = scan_all(a->dirfd, a->nfiles, false, &misses, &dups);
        if (got != a->nfiles || misses != 0 || dups != 0)
            atomic_fetch_add(a->bad, 1);
    }
    return NULL;
}

static void test_concurrent_threads(void)
{
    const int nfiles = 2000;
    const int nthreads = 4;
    const int iters = 16;
    char dp[PATH_MAX];
    CHECK(snprintf(dp, sizeof dp, "%s/mt_dir", ROOT) < (int)sizeof dp);
    CHECK(mkdir(dp, 0755) == 0);
    int dfd = open(dp, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(dfd >= 0);
    populate_files(dfd, nfiles);

    atomic_int go = 0, bad = 0;
    pthread_t th[4];
    mt_scan_arg args[4];
    for (int t = 0; t < nthreads; t++) {
        args[t] = (mt_scan_arg){.dirfd = dfd, .nfiles = nfiles, .iters = iters, .go = &go, .bad = &bad};
        CHECK(pthread_create(&th[t], NULL, mt_scan_worker, &args[t]) == 0);
    }
    atomic_store_explicit(&go, 1, memory_order_release);
    for (int t = 0; t < nthreads; t++)
        pthread_join(th[t], NULL);
    close(dfd);

    CHECK(atomic_load(&bad) == 0);
    printf("  %d concurrent threads x %d scans of %d files on one dirfd: %d errors\n", nthreads, iters, nfiles,
           atomic_load(&bad));
}

/* ---- 4. Live engine db->dirfd concurrency (flushes, merges, snapshots, feed scans) ---- */

static int live_ship(void *ctx, eng *db, const char *file, const char *mname, uint64_t size)
{
    (void)ctx;
    (void)db;
    (void)file;
    (void)mname;
    (void)size;
    return 0;
}

static int live_wait(void *ctx, eng *db, uint64_t last)
{
    (void)ctx;
    (void)db;
    (void)last;
    return 0;
}

static void live_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                       uint64_t last)
{
    (void)ctx;
    (void)seq;
    (void)off;
    (void)buf;
    (void)len;
    (void)first;
    eng_leader_commit(db, last);
}

static const struct jr_ops LIVE_OPS = {.ship = live_ship, .wait = live_wait, .bytes = live_bytes};

static void mark_replica_meta(const char *dir)
{
    char p[PATH_MAX + 16];
    snprintf(p, sizeof p, "%s/META", dir);
    int fd = open(p, O_RDWR | O_APPEND | O_CLOEXEC);
    CHECK(fd >= 0);
    if (fd >= 0) {
        static const char line[] = "requires=replica\n";
        CHECK(write(fd, line, sizeof line - 1) == (ssize_t)(sizeof line - 1));
        close(fd);
    }
}

typedef struct {
    eng *db;
    uint64_t want_fwal;
    uint64_t want_fwal_bytes;
    atomic_int *stop;
    atomic_int *errs;
    atomic_int *scans;
    atomic_int *snaps;
} live_ctx;

static void *live_feed_scanner(void *p)
{
    live_ctx *c = p;
    while (!atomic_load_explicit(c->stop, memory_order_acquire)) {
        uint64_t segs = 0, bytes = 0;
        int rc = feed_scan_retained(c->db->dirfd, &segs, &bytes);
        if (rc != 0 || segs != c->want_fwal || bytes != c->want_fwal_bytes) {
            fprintf(stderr, "live feed_scan_retained rc=%d segs=%" PRIu64 " (want %" PRIu64 ") bytes=%" PRIu64 "\n", rc,
                    segs, c->want_fwal, bytes);
            atomic_fetch_add(c->errs, 1);
            break;
        }
        feed_state st;
        rc = feed_dir_state(c->db->dirfd, &st);
        if (rc != 0 || !st.any_fwal) {
            fprintf(stderr, "live feed_dir_state rc=%d any_fwal=%d\n", rc, (int)st.any_fwal);
            atomic_fetch_add(c->errs, 1);
            break;
        }
        atomic_fetch_add(c->scans, 1);
    }
    return NULL;
}

static void *live_snap_worker(void *p)
{
    live_ctx *c = p;
    int seq = 0;
    while (!atomic_load_explicit(c->stop, memory_order_acquire)) {
        char name[64];
        snprintf(name, sizeof name, "snap_dirscan_%d", seq++);
        struct snap_info si;
        memset(&si, 0, sizeof si);
        int rc = snap_make(c->db, name, &si);
        if (rc == SNAP_RETRY)
            continue;
        if (rc != 0) {
            fprintf(stderr, "live snap_make(%s) failed: %d\n", name, rc);
            atomic_fetch_add(c->errs, 1);
            break;
        }
        if (snap_release(si.path) != 0) {
            fprintf(stderr, "live snap_release(%s) failed\n", si.path);
            atomic_fetch_add(c->errs, 1);
            break;
        }
        atomic_fetch_add(c->snaps, 1);
    }
    return NULL;
}

typedef struct {
    int64_t t0;
    size_t count;
    int bad;
} verify_rows_ctx;

static int verify_rows_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    verify_rows_ctx *vc = ctx;
    const double *dv = v;
    for (size_t i = 0; i < n; i++) {
        size_t idx = vc->count++;
        if (ts[i] != vc->t0 + (int64_t)idx * 1000 || dv[i] != (double)idx * 1.25)
            vc->bad++;
    }
    return 0;
}

static void test_live_db_concurrent(void)
{
    char dir[PATH_MAX];
    CHECK(snprintf(dir, sizeof dir, "%s/live_db", ROOT) < (int)sizeof dir);
    CHECK(mkdir(dir, 0755) == 0);

    /* Create volume with 2 series, close, mark requires=replica, reopen as leader */
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.create_volumes = 0;
    o.wal_sync_ms = 0;
    o.wal_max_batch_rows = 16;
    o.fsync = 0;

    eng *db = NULL;
    CHECK(eng_open(dir, &o, &db) == 0);
    uint32_t s0 = 0, s1 = 0;
    CHECK(eng_series(db, "metric_a", TSDB_FLOAT64, &s0) == 0);
    CHECK(eng_series(db, "metric_b", TSDB_FLOAT64, &s1) == 0);
    eng_close(db);

    mark_replica_meta(dir);

    o.merge_threads = 1;
    CHECK(eng_open(dir, &o, &db) == 0);
    CHECK(eng_leader_attach(db, &LIVE_OPS) == 0);
    eng_leader_replay_floor(db, eng_wal_durable_fno(db) + 1);

    /* Seed 1200 fixed-size fwal_ entries in db->dirfd (spanning multiple getdents64 refills)
     * with feed off so the engine leaves them untouched while concurrent scans list db->dirfd. */
    const uint64_t nfwal = 1200;
    const uint64_t fwal_sz = 64;
    char pad[64];
    memset(pad, 0x5a, sizeof pad);
    for (uint64_t i = 1; i <= nfwal; i++) {
        char nm[64];
        fwal_name(nm, sizeof nm, 0x100000ull + i);
        int fd = openat(db->dirfd, nm, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        CHECK(fd >= 0);
        if (fd >= 0) {
            CHECK(write(fd, pad, sizeof pad) == (ssize_t)sizeof pad);
            close(fd);
        }
    }

    atomic_int stop = 0, errs = 0, scans = 0, snaps = 0;
    live_ctx ctx = {
        .db = db,
        .want_fwal = nfwal,
        .want_fwal_bytes = nfwal * fwal_sz,
        .stop = &stop,
        .errs = &errs,
        .scans = &scans,
        .snaps = &snaps,
    };

    pthread_t t_scan1, t_scan2, t_snap;
    CHECK(pthread_create(&t_scan1, NULL, live_feed_scanner, &ctx) == 0);
    CHECK(pthread_create(&t_scan2, NULL, live_feed_scanner, &ctx) == 0);
    CHECK(pthread_create(&t_snap, NULL, live_snap_worker, &ctx) == 0);

    /* Main thread drives live inserts, flushes, and merges while the 3 threads concurrently scan db->dirfd */
    const int64_t t0 = 1700000000000LL;
    const int batches = 24;
    const int per_batch = 10;
    int64_t ts[10];
    double vals[10];
    for (int b = 0; b < batches; b++) {
        for (int j = 0; j < per_batch; j++) {
            int idx = b * per_batch + j;
            ts[j] = t0 + (int64_t)idx * 1000;
            vals[j] = (double)idx * 1.25;
        }
        CHECK(eng_insert_series(db, TSDB_FLOAT64, s0, ts, vals, per_batch) == 0);
        CHECK(eng_insert_series(db, TSDB_FLOAT64, s1, ts, vals, per_batch) == 0);
        if (b % 3 == 2)
            CHECK(eng_flush(db) == 0);
    }
    /* Ensure at least a handful of scans & snapshots ran concurrently */
    for (int w = 0; w < 200 && (atomic_load(&scans) < 10 || atomic_load(&snaps) < 2) && !atomic_load(&errs); w++) {
        struct timespec nap = {0, 5000000L};
        nanosleep(&nap, NULL);
    }

    atomic_store_explicit(&stop, 1, memory_order_release);
    pthread_join(t_scan1, NULL);
    pthread_join(t_scan2, NULL);
    pthread_join(t_snap, NULL);

    CHECK(atomic_load(&errs) == 0);
    CHECK(atomic_load(&scans) >= 2);
    CHECK(atomic_load(&snaps) >= 1);

    /* Verify every written row reads back intact */
    verify_rows_ctx vc = {.t0 = t0};
    CHECK(eng_query_raw_ex(db, s0, t0, t0 + (int64_t)(batches * per_batch) * 1000, false, 0, verify_rows_cb, &vc) == 0);
    CHECK(vc.count == (size_t)(batches * per_batch) && vc.bad == 0);

    eng_close(db);
    printf("  live db->dirfd concurrent scans (%d feed scans, %d snapshots during %d write/flush/merge batches)\n",
           atomic_load(&scans), atomic_load(&snaps), batches);
}

int main(int argc, char **argv)
{
    th_watchdog("test_dirscan", 120);
    ROOT = scratch_make(argc > 1 ? argv[1] : NULL, "test_dirscan");

    printf("test_dirscan:\n");
    test_edge_cases();
    test_nested_scan();
    test_concurrent_threads();
    test_live_db_concurrent();

    scratch_done(failures);
    if (failures) {
        fprintf(stderr, "test_dirscan: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_dirscan: ok\n");
    return 0;
}
