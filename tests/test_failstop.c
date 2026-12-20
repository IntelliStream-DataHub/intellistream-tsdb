/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Fail-stop after a storage error (see tsdb_failed in tsdb.h and eng_fail in
 * src/internal.h).
 *
 * The library's write, pwrite, fsync, fdatasync and renameat land here: the
 * test binary's definitions win over libc's. A test arms one failure: the
 * next matching call (by operation and a substring of the file's path) fails
 * with EIO, once, as a real disk error does; the call after it succeeds. A
 * failing write can first write half its bytes (a torn record), and a failing
 * fdatasync can lose what was written since the last successful sync of that
 * file (truncating it there), as the kernel may drop the dirty pages of a
 * failed sync. Each test then checks that nothing was acknowledged that the
 * disk lacks: the writers whose rows went through the failed call get
 * TSDB_ERR_IO, every later write too, and a reopen shows exactly the rows
 * that were acknowledged.
 *
 *   ./build/test_failstop [scratch dir]
 */
#define _GNU_SOURCE
#include "tsdb.h"

#include <dirent.h>
#include "watchdog.h"
#include <errno.h>
#include <limits.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "portable.h"
#include "internal.h" /* the replica stage and the group-committed directory fsync (test_stage_dir_fsync) */
#include "summary.h"
#include "replica.h"
#include "ecapply.h" /* rs_cold_begin, rs_cold_done: saves of RSTATE */

static int failures;

#ifdef OLD_CODE /* to show the tests fail on code from before fail-stop, which lacks tsdb_failed */
int tsdb_failed(tsdb *db, char *msg, size_t len)
{
    (void)db;
    if (msg && len)
        msg[0] = '\0';
    return 0;
}
#endif

#define CHECK(cond)                                                                          \
    do {                                                                                     \
        if (!(cond)) {                                                                       \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);         \
            failures++;                                                                      \
        }                                                                                    \
    } while (0)

#define OK(expr)                                                                             \
    do {                                                                                     \
        int rc_ = (expr);                                                                    \
        if (rc_ != 0) {                                                                      \
            fprintf(stderr, "%s:%d: %s = %s\n", __FILE__, __LINE__, #expr, tsdb_strerror(rc_)); \
            failures++;                                                                      \
        }                                                                                    \
    } while (0)

/* ------------------------------------------------------- fault injection */

enum { F_WRITE = 1, F_PWRITE = 2, F_FSYNC = 4, F_FDATASYNC = 8, F_RENAME = 16, F_UNLINK = 32, F_FTRUNCATE = 64,
       F_CLOSE = 128 };

static pthread_mutex_t f_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t f_cv = PTHREAD_COND_INITIALIZER;
static int f_op;          /* the armed operation, 0: none */
static char f_match[64];  /* substring of the path; "/" with F_FSYNC: the database directory itself */
static char *f_dir; /* the database directory */
static bool f_partial;    /* a failing write writes half its bytes first */
static bool f_drop;       /* a failing fdatasync loses the bytes since the last successful one */
static bool f_short;      /* a failing write or pwrite writes half its bytes and reports them: no -1, no errno */
static int f_fired;
static char f_fired_path[512]; /* the path of the call that failed last */
static int f_skip;        /* matching calls to let through before the one that fails */
static int h_op;          /* hold the next such call on a path with h_match until h_go */
static char h_match[64];
static int h_begun, h_go;

/* sizes at the last successful sync, by inode */
static struct {
    dev_t dev;
    ino_t ino;
    off_t size;
} synced[64];
static size_t nsynced;

static void path_of(int fd, char *buf, size_t len)
{
    ssize_t n = fd_path(fd, buf, len);
    if (n <= 0)
        buf[0] = '\0';
}

/* Decides, once per matching call, whether it fails; holds it first if asked. */
static bool inject(int op, int fd, const char *name)
{
    char path[512];
    if (name)
        snprintf(path, sizeof path, "%s", name);
    else
        path_of(fd, path, sizeof path);
    pthread_mutex_lock(&f_lock);
    bool fail = false;
    if (__atomic_load_n(&f_op, __ATOMIC_RELAXED) == op) {
        if (op == F_FSYNC && strcmp(f_match, "/") == 0)
            fail = f_dir && strcmp(path, f_dir) == 0;
        else
            fail = strstr(path, f_match) != NULL;
        if (fail && f_skip > 0) {
            f_skip--;
            fail = false;
        } else if (fail) {
            __atomic_store_n(&f_op, 0, __ATOMIC_RELAXED);
            f_fired++;
            snprintf(f_fired_path, sizeof f_fired_path, "%s", path);
        }
    }
    if (h_op == op && strstr(path, h_match)) { /* held even when it is to fail */
        h_op = 0;
        int me = ++h_begun;
        pthread_cond_broadcast(&f_cv);
        while (h_go < me)
            pthread_cond_wait(&f_cv, &f_lock);
    }
    pthread_mutex_unlock(&f_lock);
    return fail;
}

static off_t *synced_slot(int fd)
{
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
        return NULL;
    for (size_t i = 0; i < nsynced; i++)
        if (synced[i].dev == st.st_dev && synced[i].ino == st.st_ino)
            return &synced[i].size;
    if (nsynced == sizeof synced / sizeof *synced)
        nsynced = 0; /* old segments are gone */
    synced[nsynced].dev = st.st_dev;
    synced[nsynced].ino = st.st_ino;
    synced[nsynced].size = 0;
    return &synced[nsynced++].size;
}

/* the real fsync or fdatasync (Linux: the system call, macOS: the next definition of the name) */
static int real_sync(long sysno, int fd)
{
#ifdef __APPLE__
    return sysno == SYS_fsync ? REAL(fsync)(fd) : REAL(fdatasync)(fd);
#else
    return (int)syscall(sysno, fd);
#endif
}

static int real_ftruncate(int fd, off_t len)
{
#ifdef __APPLE__
    return REAL(ftruncate)(fd, len);
#else
    return (int)syscall(SYS_ftruncate, fd, len);
#endif
}

static int sync_call(int op, long sysno, int fd)
{
    if (inject(op, fd, NULL)) {
        pthread_mutex_lock(&f_lock);
        off_t *s = f_drop ? synced_slot(fd) : NULL;
        if (s && real_ftruncate(fd, *s) != 0) /* not ftruncate: that is interposed below and takes f_lock */
            fprintf(stderr, "ftruncate: %s\n", strerror(errno));
        pthread_mutex_unlock(&f_lock);
        errno = EIO;
        return -1;
    }
    int r = real_sync(sysno, fd);
    if (r == 0) {
        pthread_mutex_lock(&f_lock);
        struct stat st;
        off_t *s = synced_slot(fd);
        if (s && fstat(fd, &st) == 0)
            *s = st.st_size;
        pthread_mutex_unlock(&f_lock);
    }
    return r;
}

int fsync(int fd) { return sync_call(F_FSYNC, SYS_fsync, fd); }
/* mb_on: an fdatasync of a merge thread on a path with mb_match does not return until mb_on is cleared (a hung device) */
static atomic_int mb_on, mb_hung;
static char mb_match[32];

static void merge_block(int fd)
{
#ifdef __linux__
    char nm[32] = "", path[512];
    if (prctl(PR_GET_NAME, nm) != 0 || strcmp(nm, "tsdb-merge") != 0)
        return;
    path_of(fd, path, sizeof path);
    if (!strstr(path, mb_match))
        return;
    atomic_fetch_add(&mb_hung, 1);
    while (atomic_load(&mb_on))
        usleep(10000);
    atomic_fetch_sub(&mb_hung, 1);
#else
    (void)fd;
#endif
}

int fdatasync(int fd)
{
    if (atomic_load(&mb_on))
        merge_block(fd);
    return sync_call(F_FDATASYNC, SYS_fdatasync, fd);
}

static ssize_t real_write(int fd, const void *buf, size_t n)
{
#ifdef __APPLE__
    return REAL(write)(fd, buf, n);
#else
    return syscall(SYS_write, fd, buf, n);
#endif
}

ssize_t write(int fd, const void *buf, size_t n)
{
    if (fd > 2 && inject(F_WRITE, fd, NULL)) {
        if (f_short && n > 1)
            return real_write(fd, buf, n / 2);
        if (f_partial && n > 1)
            real_write(fd, buf, n / 2);
        errno = EIO;
        return -1;
    }
    return real_write(fd, buf, n);
}

ssize_t pwrite(int fd, const void *buf, size_t n, off_t off)
{
    if (inject(F_PWRITE, fd, NULL)) {
        if (f_short && n > 1)
            n /= 2;
        else {
            errno = EIO;
            return -1;
        }
    }
#ifdef __APPLE__
    return REAL(pwrite)(fd, buf, n, off);
#else
    return syscall(SYS_pwrite64, fd, buf, n, off);
#endif
}

int renameat(int olddirfd, const char *oldpath, int newdirfd, const char *newpath)
{
    if (inject(F_RENAME, -1, newpath)) {
        errno = EIO;
        return -1;
    }
#ifdef __APPLE__
    return REAL(renameat)(olddirfd, oldpath, newdirfd, newpath);
#else
    return (int)syscall(SYS_renameat, olddirfd, oldpath, newdirfd, newpath);
#endif
}

int unlinkat(int dirfd, const char *path, int flags)
{
    if (inject(F_UNLINK, -1, path)) {
        errno = EIO;
        return -1;
    }
#ifdef __APPLE__
    return REAL(unlinkat)(dirfd, path, flags);
#else
    return (int)syscall(SYS_unlinkat, dirfd, path, flags);
#endif
}

/* ftruncate fails with EIO and does nothing. close fails with EIO and still closes (as the system does: the
 * descriptor is gone either way; NFS reports the write-back error there). */
int ftruncate(int fd, off_t len)
{
    if (inject(F_FTRUNCATE, fd, NULL)) {
        errno = EIO;
        return -1;
    }
    return real_ftruncate(fd, len);
}

int close(int fd)
{
    bool fail = fd > 2 && __atomic_load_n(&f_op, __ATOMIC_RELAXED) == F_CLOSE && inject(F_CLOSE, fd, NULL);
#ifdef __APPLE__
    int r = REAL(close)(fd);
#else
    int r = (int)syscall(SYS_close, fd);
#endif
    if (fail) {
        errno = EIO;
        return -1;
    }
    return r;
}

static void arm(int op, const char *match, bool partial, bool drop)
{
    pthread_mutex_lock(&f_lock);
    __atomic_store_n(&f_op, op, __ATOMIC_RELAXED);
    snprintf(f_match, sizeof f_match, "%s", match);
    f_partial = partial;
    f_drop = drop;
    f_short = false;
    f_fired = 0;
    f_fired_path[0] = '\0';
    f_skip = 0;
    pthread_mutex_unlock(&f_lock);
}

static void arm_after(int skip, int op, const char *match)
{
    arm(op, match, false, false);
    pthread_mutex_lock(&f_lock);
    f_skip = skip;
    pthread_mutex_unlock(&f_lock);
}

static void hold(int op, const char *match)
{
    pthread_mutex_lock(&f_lock);
    h_op = op;
    snprintf(h_match, sizeof h_match, "%s", match);
    h_begun = h_go = 0;
    pthread_mutex_unlock(&f_lock);
}

static void wait_held(void)
{
    pthread_mutex_lock(&f_lock);
    while (h_begun < 1)
        pthread_cond_wait(&f_cv, &f_lock);
    pthread_mutex_unlock(&f_lock);
}

static void release(void)
{
    pthread_mutex_lock(&f_lock);
    h_go = 1;
    pthread_cond_broadcast(&f_cv);
    pthread_mutex_unlock(&f_lock);
}

/* A failed store of CLOCK (retention's "now" floor) is not fatal by design: a writer's now waits at what the file
 * holds until a store succeeds (src/retention.c; test_retclock storefail). The sweeps below take every other sync. */
static bool fired_on_clock(void)
{
    pthread_mutex_lock(&f_lock);
    const char *b = strrchr(f_fired_path, '/');
    bool r = b && strcmp(b + 1, "CLOCK") == 0;
    pthread_mutex_unlock(&f_lock);
    return r;
}

static int fired(void)
{
    pthread_mutex_lock(&f_lock);
    int n = f_fired;
    __atomic_store_n(&f_op, 0, __ATOMIC_RELAXED);
    pthread_mutex_unlock(&f_lock);
    return n;
}

/* whether the armed call has failed, leaving it armed */
static bool fired_yet(void)
{
    pthread_mutex_lock(&f_lock);
    bool yes = f_fired > 0;
    pthread_mutex_unlock(&f_lock);
    return yes;
}

/* ------------------------------------------------------------- helpers */

static char dir[600];

static tsdb_options opts(void)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.wal_sync_ms = 0;
    o.flush_interval_ms = 1000000; /* flushes only when a test asks */
    o.buffer_rows = 1u << 20;
    o.merge_threads = 0;
    o.wal_max_batch_rows = 64;
    return o;
}

/* Base partitions only: a test that counts partitions or names their parts (p1_) must not see a slow series
 * move to a longer class, nor the CLASSES file that move creates */
static tsdb_options opts_days(void)
{
    tsdb_options o = opts();
    o.partition_classes = 0;
    return o;
}

static tsdb *open_fresh(const char *name, tsdb_options o)
{
    char cmd[700];
    snprintf(dir, sizeof dir, "%.500s", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0)
        failures++;
    /* the files just removed free their inode numbers, which a new file may take: the sizes recorded for them
     * (what a failing sync with `drop` truncates to) are not this database's */
    pthread_mutex_lock(&f_lock);
    nsynced = 0;
    pthread_mutex_unlock(&f_lock);
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    char real[PATH_MAX];
    if (realpath(dir, real)) {
        pthread_mutex_lock(&f_lock);
        free(f_dir);
        f_dir = strdup(real);
        pthread_mutex_unlock(&f_lock);
    }
    return db;
}

static tsdb *reopen(tsdb *db)
{
    tsdb_close(db); /* may report the failure */
    tsdb_options o = opts();
    tsdb *n = NULL;
    OK(tsdb_open(dir, &o, &n));
    return n;
}

static bool is_failed(tsdb *db, const char *expect)
{
    char msg[256];
    int rc = tsdb_failed(db, msg, sizeof msg);
    /* the per-volume flag that tsdbd --metrics-port reports as tsdb_failed agrees */
    int any = 0;
    for (uint32_t i = 0; i < tsdb_volume_count(db); i++) {
        tsdb_volume_stats vs;
        if (tsdb_get_volume_stats(db, i, &vs) == 0)
            any |= vs.failed;
    }
    /* Failure is monotonic: if a background thread failed the db between tsdb_failed() and tsdb_get_volume_stats(),
     * re-read tsdb_failed() once so polling loops (test_background_sync) do not flake on the transition window. */
    if (any && rc != TSDB_ERR_IO)
        rc = tsdb_failed(db, msg, sizeof msg);
    if (rc == TSDB_ERR_IO && expect && !strstr(msg, expect)) {
        fprintf(stderr, "failure message \"%s\" lacks \"%s\"\n", msg, expect);
        failures++;
    }
    if (any != (rc == TSDB_ERR_IO)) {
        fprintf(stderr, "tsdb_get_volume_stats: failed=%d, tsdb_failed=%d\n", any, rc);
        failures++;
    }
    return rc == TSDB_ERR_IO;
}

/* Exactly the timestamps want[0..n) are in the series, in order. */
static void expect_rows(tsdb *db, const char *series, const int64_t *want, size_t n)
{
    tsdb_sid id;
    OK(tsdb_series_lookup(db, series, &id));
    tsdb_points p = {0};
    OK(tsdb_query_points(db, id, INT64_MIN, INT64_MAX, &p));
    bool same = p.n == n;
    for (size_t i = 0; same && i < n; i++)
        same = p.ts[i] == want[i];
    if (!same) {
        fprintf(stderr, "series %s: want %zu rows, have %zu:", series, n, p.n);
        for (size_t i = 0; i < p.n && i < 20; i++)
            fprintf(stderr, " %lld", (long long)p.ts[i]);
        fprintf(stderr, "\n");
        failures++;
    }
    tsdb_points_free(&p);
}

/* files in the database directory whose names match the grep pattern */
static int count_files(const char *pattern)
{
    char cmd[800], out[64] = "";
    snprintf(cmd, sizeof cmd, "ls '%s' | grep -c '%s'", dir, pattern);
    FILE *f = popen(cmd, "r");
    if (f) {
        if (!fgets(out, sizeof out, f))
            out[0] = '\0';
        pclose(f);
    }
    return atoi(out);
}

static void sleep_ms(int ms)
{
    struct timespec d = {ms / 1000, (ms % 1000) * 1000000L};
    nanosleep(&d, NULL);
}

/* --------------------------------------------------------------- tests */

typedef struct {
    tsdb *db;
    tsdb_sid id;
    int64_t ts;
    int rc;
} appender;

static void *append_main(void *arg)
{
    appender *a = arg;
    a->rc = tsdb_append(a->db, a->id, a->ts, (float)a->ts);
    return NULL;
}

/* The bug the same-key tests found: writers waiting in one group commit whose
 * fdatasync failed were acknowledged by the next writer's successful sync. */
static void test_group_commit(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-group", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));

    /* X syncs and is held in its fdatasync; A and D append meanwhile, so the
     * next writer's batch holds both their rows */
    hold(F_FDATASYNC, "/wal_");
    appender x = {db, id, 1, 0}, a = {db, id, 2, 0}, d = {db, id, 3, 0};
    pthread_t tx, ta, td;
    pthread_create(&tx, NULL, append_main, &x);
    pthread_mutex_lock(&f_lock);
    while (h_begun < 1)
        pthread_cond_wait(&f_cv, &f_lock);
    pthread_mutex_unlock(&f_lock);
    pthread_create(&ta, NULL, append_main, &a);
    pthread_create(&td, NULL, append_main, &d);
    for (int i = 0; i < 5000; i++) { /* both in the memtable: their rows are in the WAL buffer */
        tsdb_stats st;
        tsdb_get_stats(db, &st);
        if (st.memtable_rows == 3)
            break;
        sleep_ms(1);
    }
    sleep_ms(50); /* and, most likely, waiting for the writer */
    arm(F_FDATASYNC, "/wal_", false, true);
    pthread_mutex_lock(&f_lock);
    h_go = 1;
    pthread_cond_broadcast(&f_cv);
    pthread_mutex_unlock(&f_lock);
    pthread_join(tx, NULL);
    pthread_join(ta, NULL);
    pthread_join(td, NULL);
    CHECK(fired() == 1);
    OK(x.rc);
    CHECK(a.rc == TSDB_ERR_IO);
    CHECK(d.rc == TSDB_ERR_IO);
    CHECK(is_failed(db, "WAL fdatasync"));
    CHECK(tsdb_append(db, id, 4, 4) == TSDB_ERR_IO);
    CHECK(tsdb_commit(db) == TSDB_ERR_IO);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO);
    tsdb_sid other;
    CHECK(tsdb_series(db, "new", &other) == TSDB_ERR_IO);
    OK(tsdb_series(db, "s", &other)); /* existing series are still found */
    int64_t one[] = {1};
    expect_rows(db, "s", one, 1); /* reads keep working */

    db = reopen(db);
    CHECK(!is_failed(db, NULL));
    int64_t acked[4];
    size_t n = 0;
    appender *all[] = {&x, &a, &d};
    for (size_t i = 0; i < 3; i++)
        if (all[i]->rc == 0)
            acked[n++] = all[i]->ts;
    expect_rows(db, "s", acked, n);
    OK(tsdb_append(db, id, 5, 5)); /* writable again */
    tsdb_close(db);
    printf("  group commit: waiters of a failed fdatasync are not acknowledged\n");
}

/* A failed write may leave half a record; nothing may follow it, or replay
 * (which stops there) would lose acknowledged rows. */
static void test_torn_write(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-torn", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    arm(F_WRITE, "/wal_", true, false);
    CHECK(tsdb_append(db, id, 2, 2) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    int rc3 = tsdb_append(db, id, 3, 3);
    CHECK(rc3 == TSDB_ERR_IO);
    CHECK(is_failed(db, "WAL write"));
    db = reopen(db);
    int64_t want[] = {1, 3};
    expect_rows(db, "s", want, rc3 == 0 ? 2 : 1);
    tsdb_close(db);
    printf("  torn WAL record: no write after it, replay keeps what came before\n");
}

/* The directory fsync that makes new part names durable fails: the insert is
 * not acknowledged, and the database takes no more writes. */
static void test_dir_fsync(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-dir", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    int64_t ts[100];
    float v[100];
    for (int i = 0; i < 100; i++) {
        ts[i] = i;
        v[i] = (float)i;
    }
    OK(tsdb_insert_series(db, id, ts, v, 100)); /* a part, straight away */
    arm(F_FSYNC, "/", false, false);
    for (int i = 0; i < 100; i++)
        ts[i] = 1000 + i;
    CHECK(tsdb_insert_series(db, id, ts, v, 100) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "fsync of the directory"));
    CHECK(tsdb_insert_series(db, id, ts, v, 100) == TSDB_ERR_IO);
    CHECK(tsdb_append(db, id, 5000, 1) == TSDB_ERR_IO);
    CHECK(tsdb_optimize(db) == TSDB_ERR_IO);
    db = reopen(db); /* the unacknowledged part may or may not be there; the first one is */
    tsdb_sid sid;
    OK(tsdb_series_lookup(db, "s", &sid));
    tsdb_points p = {0};
    OK(tsdb_query_points(db, sid, 0, 100, &p));
    CHECK(p.n == 100);
    tsdb_points_free(&p);
    tsdb_close(db);
    printf("  failed directory fsync after publishing a part\n");
}

/* A small write into the keys of a large write that has not published yet waits for its publish (lw_fence). When
 * that publish fails the engine, the small write must be refused: with an asynchronous WAL nothing after the wait
 * checked, so it went into the memtable and returned 0 from a failed engine, and its row was gone after a reopen. */
void tsdb_test_precommit(tsdb *t, void (*fn)(void *), void *arg); /* the library's test hook (src/internal.h) */

typedef struct {
    appender small; /* a key of the large write */
    pthread_t th;
    bool started;
    int done_early;
} fence_fail;

static void *fence_small_main(void *arg)
{
    appender *a = arg;
    int64_t ts = a->ts;
    float v = 7;
    int rc = tsdb_insert_series(a->db, a->id, &ts, &v, 1);
    __atomic_store_n(&a->rc, rc, __ATOMIC_SEQ_CST);
    return NULL;
}

static void fence_fail_window(void *arg)
{
    fence_fail *x = arg;
    x->small.rc = 1; /* running */
    x->started = pthread_create(&x->th, NULL, fence_small_main, &x->small) == 0;
    sleep_ms(300);
    x->done_early = __atomic_load_n(&x->small.rc, __ATOMIC_SEQ_CST) != 1;
    arm(F_FSYNC, "/", false, false); /* the directory fsync of this publish */
}

static void test_fence_failure(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-fence", base);
    tsdb_options o = opts();
    o.wal_sync_ms = 100; /* asynchronous: no WAL commit refuses the write */
    tsdb *db = open_fresh(name, o);
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    int64_t ts[100];
    float v[100];
    for (int i = 0; i < 100; i++) {
        ts[i] = i;
        v[i] = 1;
    }
    fence_fail x = {.small = {db, id, 50, 0}};
    tsdb_test_precommit(db, fence_fail_window, &x);
    CHECK(tsdb_insert_series(db, id, ts, v, 100) == TSDB_ERR_IO); /* large: 100 >= wal_max_batch_rows */
    tsdb_test_precommit(db, NULL, NULL);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "fsync of the directory"));
    CHECK(x.started);
    if (x.started)
        pthread_join(x.th, NULL);
    CHECK(!x.done_early); /* it waited for the large write */
    if (x.small.rc != TSDB_ERR_IO) {
        fprintf(stderr, "a small write that waited for a large write was acknowledged (%d) after its publish failed "
                        "the engine\n", x.small.rc);
        failures++;
    }
    tsdb_close(db);
    printf("  a small write waiting for a large write whose publish fails\n");
}

/* A flush fails on a part file: an error that fails only the call, the
 * memtable waits to be retried. A large insert after it flushes the memtables
 * first, so older small writes cannot shadow its part: before the fix, the
 * retry wrote only the failed memtable and left the active one, which queries
 * read as newer than every part (the jepsen eio nemesis found this). */
static void test_flush_retry(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-flush", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    int64_t ts[100];
    float v[100];
    for (int i = 0; i < 100; i++)
        ts[i] = i;
    for (int i = 0; i < 100; i++)
        v[i] = 1;
    OK(tsdb_insert_series(db, id, ts, v, 10)); /* memtable */
    arm(F_FDATASYNC, "/tmp_", false, false);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(!is_failed(db, NULL));
    for (int i = 0; i < 100; i++)
        v[i] = 2;
    OK(tsdb_insert_series(db, id, ts, v, 10)); /* the new active memtable */
    for (int i = 0; i < 100; i++)
        v[i] = 3;
    OK(tsdb_insert_series(db, id, ts, v, 100)); /* a part, newer than both */
    for (int round = 0; round < 2; round++) {
        tsdb_points p = {0};
        tsdb_sid sid;
        OK(tsdb_series_lookup(db, "s", &sid));
        OK(tsdb_query_points(db, sid, 0, 100, &p));
        CHECK(p.n == 100);
        int stale = 0;
        for (size_t i = 0; i < p.n; i++)
            stale += p.values[i] != 3;
        if (stale)
            fprintf(stderr, "%s: %d of %zu rows older than the last write\n", round ? "after reopen" : "live", stale, p.n);
        CHECK(stale == 0);
        tsdb_points_free(&p);
        if (round == 0)
            db = reopen(db);
    }
    tsdb_close(db);
    printf("  failed flush, then a large insert over the same keys\n");
}

/* MANIFEST is rewritten in place: a failed rewrite may leave it torn. */
static void test_manifest(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-manifest", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    arm(F_PWRITE, "/MANIFEST", false, false);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO); /* the rows are durable in the WAL either way */
    CHECK(fired() == 1);
    CHECK(is_failed(db, "MANIFEST"));
    CHECK(tsdb_append(db, id, 2, 2) == TSDB_ERR_IO);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO);
    db = reopen(db);
    int64_t want[] = {1};
    expect_rows(db, "s", want, 1);
    tsdb_close(db);
    printf("  failed MANIFEST rewrite\n");

    /* The rewrite after a flush's parts are listed fails (the one naming the new segment succeeded): the flushed
     * segment stays, since MANIFEST on disk still names it and a follower may be tailing it. */
    snprintf(name, sizeof name, "%s/failstop-manifest-flush", base);
    db = open_fresh(name, opts());
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    arm_after(1, F_PWRITE, "/MANIFEST");
    CHECK(tsdb_flush(db) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "MANIFEST"));
    CHECK(count_files("^wal_") == 2);
    db = reopen(db);
    expect_rows(db, "s", want, 1);
    tsdb_close(db);
    printf("  failed MANIFEST rewrite after a flush\n");

    /* The same failure while publishing an insert's parts: they are committed
     * (renamed, directory synced) and listed before MANIFEST is rewritten, so
     * the insert succeeded and the parts must stay. Discarding them freed
     * parts that queries still found in the list. */
    snprintf(name, sizeof name, "%s/failstop-manifest-insert", base);
    db = open_fresh(name, opts());
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    int64_t ts[100];
    float v[100];
    for (int i = 0; i < 100; i++) {
        ts[i] = 10 + i;
        v[i] = (float)i;
    }
    arm(F_PWRITE, "/MANIFEST", false, false);
    OK(tsdb_insert_series(db, id, ts, v, 100)); /* a part, straight away */
    CHECK(fired() == 1);
    CHECK(is_failed(db, "MANIFEST"));
    tsdb_points p = {0};
    OK(tsdb_query_points(db, id, 0, 1000, &p));
    CHECK(p.n == 100 && p.ts[0] == 10 && p.values[99] == 99);
    tsdb_points_free(&p);
    CHECK(tsdb_insert_series(db, id, ts, v, 100) == TSDB_ERR_IO);
    db = reopen(db);
    expect_rows(db, "s", ts, 100);
    tsdb_close(db);
    printf("  failed MANIFEST rewrite after an insert's commit\n");
}

/* A failed ftruncate or close of MANIFEST (on NFS close sends the data to the server) is a failed rewrite as well. */
static void test_manifest_truncate_close(const char *base)
{
    for (int k = 0; k < 2; k++) {
        char name[600];
        snprintf(name, sizeof name, "%s/failstop-manifest-%s", base, k ? "close" : "ftruncate");
        tsdb *db = open_fresh(name, opts());
        tsdb_sid id;
        OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
        OK(tsdb_append(db, id, 1, 1));
        arm(k ? F_CLOSE : F_FTRUNCATE, "/MANIFEST", false, false);
        CHECK(tsdb_flush(db) == TSDB_ERR_IO);
        CHECK(fired() == 1);
        CHECK(is_failed(db, "MANIFEST"));
        CHECK(tsdb_append(db, id, 2, 2) == TSDB_ERR_IO);
        db = reopen(db);
        int64_t want[] = {1};
        expect_rows(db, "s", want, 1);
        tsdb_close(db);
    }
    printf("  failed MANIFEST ftruncate and close fail the engine\n");
}

/* Cutting a torn tail is a write like another: when the cut of SERIES, RETENTION or CLASSES fails the open fails
 * (a torn tail left in place would have records appended behind it). A torn WAL tail is not cut in place: the
 * segment is replayed into a part and removed. */
static void test_tail_cut_fails(const char *base)
{
    static const struct {
        const char *file, *what;
    } cases[] = {{"/SERIES", "SERIES"}, {"/RETENTION", "RETENTION"}};
    for (int k = 0; k < 2; k++) {
        char name[600];
        snprintf(name, sizeof name, "%s/failstop-tailcut-%d", base, k);
        tsdb *db = open_fresh(name, opts());
        tsdb_sid a, b;
        OK(tsdb_series(db, "a", &a));
        OK(tsdb_append(db, a, 1, 1));
        if (k == 0) {
            arm(F_WRITE, cases[k].file, true, false);
            CHECK(tsdb_series(db, "b", &b) == TSDB_ERR_IO); /* a torn record at the end of SERIES */
        } else {
            OK(tsdb_set_retention(db, a, 4000000000000LL)); /* a record, then a torn one after it (below) */
        }
        CHECK(k == 1 || fired() == 1);
        tsdb_close(db);
        if (k == 1) {
            char file[700];
            snprintf(file, sizeof file, "%s/RETENTION", name);
            FILE *f = fopen(file, "ab");
            CHECK(f != NULL);
            if (f) {
                CHECK(fwrite("torn....", 1, 8, f) == 8);
                fclose(f);
            }
        }
        arm(F_FTRUNCATE, cases[k].file, false, false);
        tsdb_options o = opts();
        db = NULL;
        int rc = tsdb_open(name, &o, &db);
        int fr = fired();
        if (fr != 1 || rc != TSDB_ERR_IO)
            fprintf(stderr, "case %s: fired %d rc %d (%s)\n", cases[k].what, fr, rc, tsdb_strerror(rc));
        CHECK(fr == 1);
        CHECK(rc == TSDB_ERR_IO);
        if (db)
            tsdb_close(db);
        db = NULL;
        OK(tsdb_open(name, &o, &db)); /* unarmed: the cut is made, and the file takes records again */
        int64_t one[] = {1};
        expect_rows(db, "a", one, 1);
        OK(tsdb_series(db, "d", &b));
        OK(tsdb_append(db, b, 5, 5));
        tsdb_close(db);
        db = NULL;
        OK(tsdb_open(name, &o, &db));
        int64_t five[] = {5};
        expect_rows(db, "d", five, 1);
        tsdb_close(db);
        printf("  a failed ftruncate of the torn tail of %s fails the open\n", cases[k].what);
    }
}

/* A failed write or sync of RETENTION is not fail-stop (nothing acknowledged relies on it: the call answers IO): the
 * limit is not applied, the file takes no more records (ret_broken: it may end in a torn one), and everything else
 * goes on. A reopen cuts a torn tail, and the limit can then be set again and stays. `drop` makes the sync lose what
 * the pwrite wrote since the last one, as a power loss would; without it the record is on disk and a reopen applies
 * the limit although the call said IO, which an IO answer allows, so that case is not asserted. */
static void retention_case(const char *base, const char *label, int op, bool partial, bool drop)
{
    char name[600];
    int before = failures;
    snprintf(name, sizeof name, "%s/failstop-retention", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    struct timespec nowts;
    clock_gettime(CLOCK_REALTIME, &nowts);
    int64_t now = (int64_t)nowts.tv_sec * 1000 + nowts.tv_nsec / 1000000;
    int64_t want[6];
    for (int i = 0; i < 5; i++) {
        want[i] = now - 60000 + i * 1000;
        OK(tsdb_append(db, id, want[i], (float)i));
    }
    arm(op, "/RETENTION", partial, drop);
    CHECK(tsdb_set_retention(db, id, 1000) == TSDB_ERR_IO); /* 1 s: would hide every row if it were applied */
    CHECK(fired() == 1);
    int64_t lim = -1;
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 0);                          /* not applied in memory */
    expect_rows(db, "s", want, 5);            /* so every row is still there */
    CHECK(!is_failed(db, NULL));              /* not fail-stop */
    CHECK(tsdb_set_retention(db, id, 2000) == TSDB_ERR_IO); /* the file takes no more records */
    CHECK(fired() == 1);                      /* and was not even tried: the shim fired once */
    want[5] = now - 30000;
    OK(tsdb_append(db, id, want[5], 5)); /* rows still go in */
    expect_rows(db, "s", want, 6);
    db = reopen(db);
    OK(tsdb_series_lookup(db, "s", &id));
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 0);                          /* the torn or lost record is not there */
    expect_rows(db, "s", want, 6);
    OK(tsdb_set_retention(db, id, 1000));     /* and the file takes a limit again */
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 1000);
    expect_rows(db, "s", want, 0);            /* applied now: the rows are older than a second */
    db = reopen(db);
    OK(tsdb_series_lookup(db, "s", &id));
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 1000);                       /* durable */
    tsdb_close(db);
    if (failures != before)
        fprintf(stderr, "  ... in the case: failed RETENTION %s\n", label);
    printf("  failed RETENTION %s\n", label);
}

static void test_retention_write(const char *base)
{
    retention_case(base, "write (torn record)", F_PWRITE, true, false);
    retention_case(base, "write (nothing written)", F_PWRITE, false, false);
    retention_case(base, "fdatasync (the record is lost)", F_FDATASYNC, false, true);
}

/* A torn series dictionary record ends the dictionary for the next open. */
static void test_series_dict(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-series", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b, c;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_append(db, a, 1, 1));
    arm(F_WRITE, "/SERIES", true, false);
    CHECK(tsdb_series(db, "b", &b) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    int rc = tsdb_series(db, "c", &c);
    CHECK(rc == TSDB_ERR_IO);
    CHECK(is_failed(db, "series dictionary"));
    if (rc == 0)
        OK(tsdb_append(db, c, 7, 7));
    db = reopen(db);
    int64_t want[] = {1};
    expect_rows(db, "a", want, 1);
    if (rc == 0) { /* acknowledged: must be there */
        int64_t seven[] = {7};
        expect_rows(db, "c", seven, 1);
    }
    tsdb_close(db);
    printf("  failed series dictionary append\n");
}

/* The dictionaries' test hook (src/internal.h, DICT_AT_*): fails the add of one name in memory, as if memory ran
 * out after its record was written, and holds the creator whose append failed before it fails the engine. */
void tsdb_test_dict_fault(tsdb *t, int (*fn)(void *arg, int point, const char *name), void *arg);
enum { AT_ADD = 1, AT_FAILED = 2 };
static char df_name[32];     /* the name the hook acts on */
static int df_fail_add;      /* the next add of it fails */
static int df_hold, df_held, df_go; /* hold its creator after the failed append */

static int dict_fault(void *arg, int point, const char *name)
{
    (void)arg;
    int fail = 0;
    pthread_mutex_lock(&f_lock);
    if (strcmp(name, df_name) == 0) {
        if (point == AT_ADD && df_fail_add) {
            df_fail_add = 0;
            fail = 1;
        } else if (point == AT_FAILED && df_hold) {
            df_hold = 0;
            df_held = 1;
            pthread_cond_broadcast(&f_cv);
            while (!df_go)
                pthread_cond_wait(&f_cv, &f_lock);
        }
    }
    pthread_mutex_unlock(&f_lock);
    return fail;
}

static void dict_fault_arm(const char *name, bool fail_add, bool hold_failed)
{
    pthread_mutex_lock(&f_lock);
    snprintf(df_name, sizeof df_name, "%s", name);
    df_fail_add = fail_add;
    df_hold = hold_failed;
    df_held = df_go = 0;
    pthread_mutex_unlock(&f_lock);
}

/* The record of a new name is durable, but adding it to the table in memory fails (no memory). The next name
 * would get its id in memory and the one after it in the file: after a reopen, its rows would be another
 * series'. Such a dictionary takes no more names, and the engine fails, as after a torn record. */
static void test_series_dict_add(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-series-add", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b, c;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_append(db, a, 1, 1));
    tsdb_test_dict_fault(db, dict_fault, NULL);
    dict_fault_arm("b", true, false);
    int rb = tsdb_series(db, "b", &b);
    CHECK(rb == TSDB_ERR_IO);
    CHECK(is_failed(db, "series dictionary"));
    int rc = tsdb_series(db, "c", &c);
    CHECK(rc == TSDB_ERR_IO);
    if (rc == 0)
        OK(tsdb_append(db, c, 7, 7));
    tsdb_test_dict_fault(db, NULL, NULL);
    db = reopen(db);
    int64_t want[] = {1};
    expect_rows(db, "a", want, 1);
    if (rc == 0) { /* acknowledged: must be there, under its own name */
        int64_t seven[] = {7};
        expect_rows(db, "c", seven, 1);
    }
    tsdb_close(db);
    printf("  a name whose record is durable but not in memory fails the engine\n");
}

struct creator {
    tsdb *db;
    const char *name;
    tsdb_sid id;
    int rc;
};

static void *create_main(void *arg)
{
    struct creator *c = arg;
    c->rc = tsdb_series(c->db, c->name, &c->id);
    return NULL;
}

/* A creator refused because an earlier append failed (the dictionary is broken) must not fail the engine itself:
 * it knows no cause, and the first failure wins the message. The creator whose append failed reports its own. */
static void test_series_dict_cause(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-series-cause", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a;
    OK(tsdb_series(db, "a", &a));
    tsdb_test_dict_fault(db, dict_fault, NULL);
    dict_fault_arm("b", true, true);
    struct creator cb = {.db = db, .name = "b", .rc = 1}, cc = {.db = db, .name = "c", .rc = 1};
    pthread_t tb, tc;
    CHECK(pthread_create(&tb, NULL, create_main, &cb) == 0);
    pthread_mutex_lock(&f_lock);
    while (!df_held)
        pthread_cond_wait(&f_cv, &f_lock);
    pthread_mutex_unlock(&f_lock);
    CHECK(pthread_create(&tc, NULL, create_main, &cc) == 0); /* refused: the dictionary is broken */
    pthread_join(tc, NULL);
    CHECK(cc.rc == TSDB_ERR_IO);
    pthread_mutex_lock(&f_lock);
    df_go = 1;
    pthread_cond_broadcast(&f_cv);
    pthread_mutex_unlock(&f_lock);
    pthread_join(tb, NULL);
    CHECK(cb.rc == TSDB_ERR_IO);
    CHECK(is_failed(db, strerror(ENOMEM)));
    tsdb_test_dict_fault(db, NULL, NULL);
    tsdb_close(db);
    printf("  the creator whose append failed names the cause of the failure\n");
}

/* Two volumes fail for different reasons: tsdb_failed names the first one's, tsdb_volume_failed each one's own (tsdbd's
 * "recovering in place" line named volume 2 with volume 1's error, which sent a reader after the wrong failure). */
static void test_volume_failed(const char *base)
{
    char name[600], v1[700], v2[700], cmd[1500];
    snprintf(name, sizeof name, "%s/failstop-volerr", base);
    snprintf(v1, sizeof v1, "%s/failstop-volerr-v1", base);
    snprintf(v2, sizeof v2, "%s/failstop-volerr-v2", base);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", v1, v2);
    if (system(cmd) != 0)
        failures++;
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b;
    OK(tsdb_series_at(db, "a", v1, &a));
    OK(tsdb_series_at(db, "b", v2, &b));
    OK(tsdb_append(db, a, 1, 1));
    OK(tsdb_append(db, b, 1, 1));
    char msg[256];
    for (uint32_t v = 0; v < 3; v++)
        CHECK(tsdb_volume_failed(db, v, msg, sizeof msg) == 0 && msg[0] == '\0');
    arm(F_WRITE, "-v1/wal_", true, false);
    CHECK(tsdb_append(db, a, 2, 2) == TSDB_ERR_IO);
    arm(F_FDATASYNC, "-v2/wal_", false, true);
    CHECK(tsdb_append(db, b, 2, 2) == TSDB_ERR_IO);
    CHECK(tsdb_failed(db, msg, sizeof msg) == TSDB_ERR_IO && strstr(msg, "WAL write")); /* the first volume's */
    CHECK(tsdb_volume_failed(db, 0, msg, sizeof msg) == 0 && msg[0] == '\0');
    CHECK(tsdb_volume_failed(db, 1, msg, sizeof msg) == TSDB_ERR_IO && strstr(msg, "WAL write"));
    CHECK(tsdb_volume_failed(db, 2, msg, sizeof msg) == TSDB_ERR_IO && strstr(msg, "WAL fdatasync") &&
          !strstr(msg, "WAL write"));
    CHECK(tsdb_volume_failed(db, 3, msg, sizeof msg) == TSDB_ERR_INVALID);
    tsdb_close(db);
    if (system(cmd) != 0)
        failures++;
    printf("  a volume's own failure message, whichever volume failed first\n");
}

/* A volume add writes the volume's META (its number, which ids carry) before the VOLUMES line names the
 * directory. A failed write leaves no line and fails just the add: nothing relies on that META yet, so the writer
 * goes on, and the add tried again completes the directory, under the number it gets then. */
static void test_volume_meta(const char *base)
{
    char name[600], vol[700], cmd[800];
    snprintf(name, sizeof name, "%s/failstop-volmeta", base);
    snprintf(vol, sizeof vol, "%s/failstop-volmeta-v1", base);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", vol);
    if (system(cmd) != 0)
        failures++;
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_append(db, a, 1, 1));
    arm(F_WRITE, "-v1/META.tmp", true, false);
    CHECK(tsdb_series_at(db, "b", vol, &b) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(tsdb_volume_count(db) == 1);
    CHECK(tsdb_failed(db, NULL, 0) == 0);
    OK(tsdb_append(db, a, 2, 2));
    OK(tsdb_series_at(db, "b", vol, &b));
    CHECK(b == TSDB_SID(1, 0) && tsdb_volume_count(db) == 2);
    OK(tsdb_append(db, b, 7, 7));
    db = reopen(db);
    int64_t one_two[] = {1, 2}, seven[] = {7};
    expect_rows(db, "a", one_two, 2);
    expect_rows(db, "b", seven, 1);
    tsdb_close(db);
    if (system(cmd) != 0)
        failures++;
    printf("  failed volume META write fails just the add\n");
}

struct dir_adder {
    const char *root, *vol;
    uint32_t index;
    int rc;
};

static void *dir_add_main(void *arg)
{
    struct dir_adder *a = arg;
    a->rc = tsdb_volume_add_dir(a->root, a->vol, &a->index);
    return NULL;
}

/* Two adds of one directory at once (two CLIs; or one directory reached by two paths, from two hosts) each write
 * its META outside the VOLUMES lock. With one shared META.tmp, the second add's rename took the file the first was
 * still writing, and the first one's rename then failed (or, had it died, left META empty). Each writes a temporary
 * of its own now: both adds succeed with the same number, and META says it. */
static void test_volume_meta_race(const char *base)
{
    char name[600], vol[700], cmd[800], meta[800];
    snprintf(name, sizeof name, "%s/failstop-volrace", base);
    snprintf(vol, sizeof vol, "%s/failstop-volrace-v1", base);
    snprintf(meta, sizeof meta, "%s/META", vol);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", vol);
    if (system(cmd) != 0)
        failures++;
    tsdb *db = open_fresh(name, opts());
    OK(tsdb_close(db));
    struct dir_adder a = {.root = name, .vol = vol, .rc = 1}, b = {.root = name, .vol = vol, .rc = 1};
    hold(F_WRITE, "-v1/META.tmp");
    pthread_t ta, tb;
    CHECK(pthread_create(&ta, NULL, dir_add_main, &a) == 0);
    wait_held(); /* a has created its temporary and is about to write it */
    CHECK(pthread_create(&tb, NULL, dir_add_main, &b) == 0);
    pthread_join(tb, NULL);
    release();
    pthread_join(ta, NULL);
    CHECK(a.rc == 0 && b.rc == 0);
    CHECK(a.index == 1 && b.index == 1);
    char txt[256] = {0};
    FILE *f = fopen(meta, "r");
    if (f) {
        if (fread(txt, 1, sizeof txt - 1, f) == 0)
            txt[0] = '\0';
        fclose(f);
    }
    CHECK(strstr(txt, "volume=1\n") != NULL);
    tsdb_options o = opts();
    db = NULL;
    OK(tsdb_open(name, &o, &db));
    if (db) {
        CHECK(tsdb_volume_count(db) == 2);
        tsdb_sid s;
        OK(tsdb_series_at(db, "s", vol, &s));
        CHECK(s == TSDB_SID(1, 0));
        OK(tsdb_close(db));
    }
    if (system(cmd) != 0)
        failures++;
    printf("  two adds of one volume at once each write their own META temporary\n");
}

/* wal_sync_ms > 0: the flusher's sync fails with no writer waiting; the next
 * write learns of it. */
static void test_background_sync(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-async", base);
    tsdb_options o = opts();
    o.wal_sync_ms = 20;
    tsdb *db = open_fresh(name, o);
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    OK(tsdb_commit(db));
    arm(F_FDATASYNC, "/wal_", false, true);
    OK(tsdb_append(db, id, 2, 2)); /* not durable yet: wal_sync_ms promises no more */
    for (int i = 0; i < 2000 && !is_failed(db, NULL); i++)
        sleep_ms(1);
    CHECK(is_failed(db, "WAL fdatasync"));
    CHECK(tsdb_append(db, id, 3, 3) == TSDB_ERR_IO);
    CHECK(tsdb_commit(db) == TSDB_ERR_IO);
    CHECK(tsdb_append(db, id, 4, 4) == TSDB_ERR_IO); /* the WAL reports the error once; the engine keeps it */
    db = reopen(db);
    int64_t want[] = {1};
    expect_rows(db, "s", want, 1);
    tsdb_close(db);
    printf("  failed background WAL sync\n");
}

/* ------------------------------------------------- tests after review */

static int64_t count_rows(tsdb *db, const char *series)
{
    tsdb_sid id;
    if (tsdb_series_lookup(db, series, &id) != 0)
        return 0;
    tsdb_points p = {0};
    OK(tsdb_query_points(db, id, INT64_MIN, INT64_MAX, &p));
    int64_t n = (int64_t)p.n;
    tsdb_points_free(&p);
    return n;
}

/* n rows from ts0 on; with split, the second half one day later (another partition) */
static int insert_n(tsdb *db, tsdb_sid id, int64_t ts0, int n, bool split)
{
    int64_t ts[200];
    float v[200];
    for (int i = 0; i < n; i++) {
        ts[i] = ts0 + i + (split && i >= n / 2 ? 86400000 : 0);
        v[i] = (float)i;
    }
    return tsdb_insert_series(db, id, ts, v, (size_t)n);
}

typedef struct {
    tsdb *db;
    tsdb_sid series;
    const char *name;
    uint32_t code;
    int rc;
} stater;

static void *state_main(void *arg)
{
    stater *s = arg;
    s->rc = tsdb_state(s->db, s->series, s->name, &s->code);
    return NULL;
}

/* A creator waiting for the dictionary lock while another one's append fails
 * must not append after the torn record: the open would end the dictionary
 * there and give its acknowledged code to another name. SERIES is guarded by
 * the volume's create lock, STATES only by the dictionary's. */
static void test_state_race(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-states", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid mode;
    uint32_t idle;
    OK(tsdb_series_create(db, "mode", TSDB_STATE, NULL, &mode));
    OK(tsdb_state(db, mode, "idle", &idle));
    arm(F_WRITE, "/STATES", true, false);
    hold(F_WRITE, "/STATES");
    stater a = {db, mode, "a", 0, 0}, b = {db, mode, "b", 0, 0};
    pthread_t ta, tb;
    pthread_create(&ta, NULL, state_main, &a);
    wait_held(); /* a holds the dictionary lock in its failing write */
    pthread_create(&tb, NULL, state_main, &b);
    sleep_ms(100); /* b has passed the engine's check and waits for the lock */
    release();
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    CHECK(a.rc == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(b.rc == TSDB_ERR_IO);
    CHECK(is_failed(db, "state dictionary"));
    db = reopen(db);
    uint32_t got;
    OK(tsdb_state_lookup(db, mode, "idle", &got));
    CHECK(got == idle);
    if (b.rc == 0) { /* acknowledged: must be there, with its code */
        CHECK(tsdb_state_lookup(db, mode, "b", &got) == 0 && got == b.code);
    }
    tsdb_close(db);
    printf("  failed state dictionary append with a second creator waiting\n");
}

/* The name of the first file in dir that starts with prefix and ends with suffix; false if none. */
static bool find_file(const char *prefix, const char *suffix, char *out, size_t cap)
{
    DIR *d = opendir(dir);
    struct dirent *e;
    bool found = false;
    while (d && !found && (e = readdir(d))) {
        size_t l = strlen(e->d_name), sl = strlen(suffix);
        if (strncmp(e->d_name, prefix, strlen(prefix)) == 0 && l >= sl && strcmp(e->d_name + l - sl, suffix) == 0) {
            snprintf(out, cap, "%s/%s", dir, e->d_name);
            found = true;
        }
    }
    if (d)
        closedir(d);
    return found;
}

/* A failed insert over two partitions whose intent is left on disk, the database closed. */
static void intent_left(const char *name)
{
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    arm(F_FSYNC, "/", false, false);
    CHECK(insert_n(db, id, 0, 100, true) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    tsdb_close(db);
    char path[PATH_MAX];
    CHECK(find_file("txn_", ".intent", path, sizeof path));
}

static int64_t rows_after_open(void)
{
    tsdb_options o = opts();
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    if (!db)
        return -1;
    int64_t n = count_rows(db, "s");
    tsdb_close(db);
    return n;
}

/* One insert over two partitions commits through an intent: all or nothing. */
static void test_intent(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-intent", base);

    /* the directory fsync that makes the intent durable fails: committed or not, never half */
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    arm(F_FSYNC, "/", false, false);
    CHECK(insert_n(db, id, 0, 100, true) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "intent"));
    CHECK(insert_n(db, id, 1000, 100, true) == TSDB_ERR_IO);
    db = reopen(db);
    int64_t n = count_rows(db, "s");
    CHECK(n == 0 || n == 100);
    tsdb_close(db);

    /* the rename of the second partition's part fails after the intent is durable: the open rolls it forward,
     * so its tmp file must still be there */
    db = open_fresh(name, opts_days());
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    arm(F_RENAME, "p1_", false, false); /* renameat gets the bare name */
    CHECK(insert_n(db, id, 0, 100, true) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "rename of a new part"));
    db = reopen(db);
    CHECK(count_rows(db, "s") == 100);
    tsdb_close(db);

    /* after the failed directory fsync the intent's name survived a power loss, one tmp name did not: rolling
     * the other one forward would publish half the insert */
    char path[PATH_MAX];
    intent_left(name);
    CHECK(find_file("tmp_", ".part", path, sizeof path) && unlink(path) == 0);
    CHECK(rows_after_open() == 0);
    CHECK(!find_file("txn_", ".intent", path, sizeof path) && !find_file("tmp_", "", path, sizeof path));

    /* an intent damaged in the middle (torn: its sectors not all written) rolls the insert back whole */
    intent_left(name);
    CHECK(find_file("txn_", ".intent", path, sizeof path));
    int fd = open(path, O_RDWR);
    CHECK(fd >= 0 && pwrite(fd, "X", 1, 20) == 1);
    close(fd);
    CHECK(rows_after_open() == 0);
    CHECK(!find_file("txn_", ".intent", path, sizeof path) && !find_file("tmp_", "", path, sizeof path));

    /* cut short (the end line lost) or empty: rolled back whole as well */
    for (int cut = 0; cut < 2; cut++) {
        intent_left(name);
        CHECK(find_file("txn_", ".intent", path, sizeof path));
        struct stat st;
        CHECK(stat(path, &st) == 0 && truncate(path, cut ? st.st_size - 10 : 0) == 0);
        CHECK(rows_after_open() == 0);
    }

    /* damage that still parses (its two renames swapped): only the checksum catches it, and it rolls back */
    intent_left(name);
    CHECK(find_file("txn_", ".intent", path, sizeof path));
    {
        char text[1024], out[1024];
        FILE *fp = fopen(path, "r");
        size_t len = fp ? fread(text, 1, sizeof text - 1, fp) : 0;
        if (fp)
            fclose(fp);
        text[len] = '\0';
        char *l1 = strchr(text, '\n'), *l2 = l1 ? strchr(l1 + 1, '\n') : NULL, *l3 = l2 ? strchr(l2 + 1, '\n') : NULL;
        CHECK(l3 != NULL);
        if (l3) {
            /* "head\nA\nB\nend..." -> "head\nB\nA\nend..." */
            int n = snprintf(out, sizeof out, "%.*s%.*s\n%.*s%s", (int)(l1 + 1 - text), text, (int)(l3 - l2 - 1), l2 + 1,
                             (int)(l2 - l1), l1 + 1, l3 + 1);
            CHECK(n == (int)len && strcmp(out, text) != 0);
            fp = fopen(path, "w");
            CHECK(fp && fwrite(out, 1, len, fp) == len);
            if (fp)
                fclose(fp);
        }
    }
    CHECK(rows_after_open() == 0);
    CHECK(!find_file("txn_", ".intent", path, sizeof path) && !find_file("tmp_", "", path, sizeof path));

    /* an intent that is whole is rolled forward */
    intent_left(name);
    CHECK(rows_after_open() == 100);
    printf("  failed commit of an insert over two partitions: all or nothing\n");
    printf("  a torn intent, or one whose parts are not all there, rolls the insert back\n");
}

/* CLASSES maps a series' rows to partitions, the WAL's on replay included: a failed write or sync of a record
 * (or of the directory after the file was made) fails the engine, and the open cuts a torn record. A slow fresh
 * series' first large insert writes its record (from the beginning of time) before any part. */
static void test_classes_file(const char *base)
{
    static const struct {
        int op;
        const char *match, *msg;
    } cases[] = {
        {F_FSYNC, "/", "creating CLASSES"},
        {F_PWRITE, "/CLASSES", "CLASSES"},
        {F_FDATASYNC, "/CLASSES", "CLASSES"},
    };
    for (size_t k = 0; k < sizeof cases / sizeof cases[0]; k++) {
        char name[600];
        snprintf(name, sizeof name, "%s/failstop-classes-%zu", base, k);
        tsdb *db = open_fresh(name, opts());
        tsdb_sid id, slow;
        OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
        OK(tsdb_series(db, "slow", &slow));
        OK(insert_n(db, id, 0, 100, false)); /* fast: class 0, no record */
        int64_t ts[100];
        float v[100];
        for (int i = 0; i < 100; i++)
            ts[i] = (int64_t)i * 600000, v[i] = (float)i; /* a row in 10 minutes */
        arm(cases[k].op, cases[k].match, false, false);
        CHECK(tsdb_insert_series(db, slow, ts, v, 100) == TSDB_ERR_IO);
        CHECK(fired() == 1);
        CHECK(is_failed(db, cases[k].msg));
        CHECK(insert_n(db, id, 1000, 10, false) == TSDB_ERR_IO);
        db = reopen(db);
        CHECK(count_rows(db, "s") == 100);
        CHECK(count_rows(db, "slow") == 0); /* failed before any part was written */
        OK(insert_n(db, slow, 0, 100, false)); /* the series gets its class now */
        CHECK(count_rows(db, "slow") == 100);
        tsdb_close(db);
    }
    printf("  failed write or sync of CLASSES\n");
}

static int64_t stat_parts(tsdb *db)
{
    tsdb_stats st;
    OK(tsdb_get_stats(db, &st));
    return (int64_t)st.parts;
}

static tsdb *two_parts(const char *name)
{
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(insert_n(db, id, 0, 100, false));
    OK(insert_n(db, id, 100, 100, false));
    CHECK(stat_parts(db) == 2);
    return db;
}

typedef struct {
    tsdb *db;
    int rc;
} optimizer;

static void *optimize_main(void *arg)
{
    optimizer *o = arg;
    o->rc = tsdb_optimize(o->db);
    return NULL;
}

static void test_merge(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-merge", base);

    /* the fsync that makes the merged part's name durable fails: the sources are not retired */
    tsdb *db = two_parts(name);
    arm(F_FSYNC, "/", false, false);
    CHECK(tsdb_optimize(db) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "merged part"));
    db = reopen(db);
    CHECK(count_rows(db, "s") == 200);
    tsdb_close(db);

    /* renaming a replaced source to retired_ fails: still listed after a reopen, so fail-stop */
    db = two_parts(name);
    arm(F_RENAME, "retired_", false, false);
    CHECK(tsdb_optimize(db) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "retired_"));
    db = reopen(db);
    CHECK(count_rows(db, "s") == 200);
    tsdb_close(db);

    /* the engine fails while a merge is in flight: its output is neither named nor listed */
    db = two_parts(name);
    tsdb_sid id;
    OK(tsdb_series_lookup(db, "s", &id));
    hold(F_FDATASYNC, "/tmp_");
    optimizer o = {db, 0};
    pthread_t t;
    pthread_create(&t, NULL, optimize_main, &o);
    wait_held();
    arm(F_WRITE, "/wal_", false, false);
    CHECK(tsdb_append(db, id, 5000, 1) == TSDB_ERR_IO);
    release();
    pthread_join(t, NULL);
    CHECK(o.rc == TSDB_ERR_IO);
    CHECK(stat_parts(db) == 2);
    CHECK(count_files("^p.*\\.part$") == 2);
    db = reopen(db);
    CHECK(count_rows(db, "s") == 200);
    tsdb_close(db);
    printf("  failed merges, and a merge in flight when the engine fails\n");
}

/* The background merges' cap is per device. Merges hung in fdatasync on one device (a dead disk or NFS server: the
 * call does not return) hold the slots of that device only: the merges of a volume on another device go on, a drop on
 * it returns, and its inserts are not held by backpressure behind parts that merely wait for a slot. With one
 * process-wide cap, two such volumes held every slot and the healthy volume's parts stayed `merging` for the whole
 * outage. Linux only (the hang is made in fdatasync of the threads named tsdb-merge). */
#ifdef __linux__
static dev_t merge_fake_dev(eng *e) { return strstr(e->dir, "-dead") || strstr(e->dir, "mergefair") ? 2 : 1; }

typedef struct {
    tsdb *db;
    tsdb_sid id;
    int n;
    int64_t t0;
    union { atomic_int done; uint64_t done_word_; };
    int rc;
} burst;

static void *burst_main(void *arg)
{
    burst *b = arg;
    int64_t ts[100];
    float v[100];
    for (int k = 0; k < b->n && b->rc == 0; k++) {
        for (int i = 0; i < 100; i++) {
            ts[i] = b->t0 + (int64_t)k * 1000 + i;
            v[i] = (float)i;
        }
        b->rc = tsdb_insert_series(b->db, b->id, ts, v, 100);
    }
    atomic_store(&b->done, 1);
    return NULL;
}

typedef struct {
    eng *e;
    atomic_int *done;
    int rc;
} merge_dropper;

static void *merge_drop_main(void *arg)
{
    merge_dropper *d = arg;
    d->rc = eng_drop_before(d->e, 1000000); /* everything the bursts wrote */
    atomic_store(d->done, 1);
    return NULL;
}

static bool wait_until(atomic_int *flag, int want, int ms)
{
    for (int i = 0; i < ms; i++) {
        if (atomic_load(flag) >= want)
            return true;
        sleep_ms(1);
    }
    return atomic_load(flag) >= want;
}

static void test_merge_slots_per_device(const char *base)
{
    char name[600], dead[8][700], cmd[1100];
    snprintf(name, sizeof name, "%s/failstop-mergedev", base);
    int limit = merge_slot_limit();
    int ndead = limit / 2 + 1; /* two merge threads each: more than the cap's slots */
    for (int i = 0; i < ndead; i++) {
        snprintf(dead[i], sizeof dead[i], "%s-dead%d", name, i);
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", dead[i]);
        if (system(cmd) != 0)
            failures++;
    }
    merge_test_dev = merge_fake_dev;
    tsdb_options o = opts();
    o.merge_threads = 2;
    o.partition_classes = 0;
    tsdb *db = open_fresh(name, o);
    tsdb_sid live, did[8];
    OK(tsdb_series(db, "live", &live));
    for (int i = 0; i < ndead; i++) {
        uint32_t ix;
        char sn[16];
        snprintf(sn, sizeof sn, "dead%d", i);
        OK(tsdb_volume_add(db, dead[i], &ix));
        OK(tsdb_series_at(db, sn, dead[i], &did[i]));
    }
    strcpy(mb_match, "-dead");
    atomic_store(&mb_on, 1);
    burst bd[8];
    pthread_t th[8], tl, td;
    for (int i = 0; i < ndead; i++) {
        bd[i] = (burst){.db = db, .id = did[i], .n = 16, .t0 = 0};
        pthread_create(&th[i], NULL, burst_main, &bd[i]);
    }
    for (int i = 0; i < ndead; i++)
        pthread_join(th[i], NULL);
    /* every slot of the dead device is taken by a merge that does not return */
    CHECK(wait_until(&mb_hung, limit, 60000));
    /* the cap holds: no more merges than slots hang on the device, though 2 * ndead threads want one */
    sleep_ms(300);
    CHECK(atomic_load(&mb_hung) == limit);
    /* a volume on the full device: its threads are refused and wait with nothing marked `merging`, so its drop
     * returns (parts that wait for a slot are never `merging`) */
    char extra[700];
    snprintf(extra, sizeof extra, "%s-deadx", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", extra);
    if (system(cmd) != 0)
        failures++;
    uint32_t xix;
    tsdb_sid xid;
    OK(tsdb_volume_add(db, extra, &xix));
    OK(tsdb_series_at(db, "deadx", extra, &xid));
    burst bx = {.db = db, .id = xid, .n = 16, .t0 = 0};
    burst_main(&bx);
    CHECK(bx.rc == 0);
    sleep_ms(300); /* its threads have asked for a slot by now */
    eng *xe = tsdb_test_engine(db, xix);
    atomic_int xdropped = 0;
    merge_dropper xd = {xe, &xdropped, 0};
    pthread_t txd;
    pthread_create(&txd, NULL, merge_drop_main, &xd);
    CHECK(wait_until(&xdropped, 1, 60000));
    CHECK(atomic_load(&mb_hung) == limit);
    /* the healthy volume: its merges go on and bring its parts down */
    burst bl = {.db = db, .id = live, .n = 16, .t0 = 0};
    pthread_create(&tl, NULL, burst_main, &bl);
    pthread_join(tl, NULL);
    CHECK(bl.rc == 0);
    bool merged = false;
    for (int i = 0; i < 60000 && !merged; i++) {
        tsdb_volume_stats st;
        OK(tsdb_get_volume_stats(db, 0, &st));
        merged = st.parts <= 4;
        if (!merged)
            sleep_ms(1);
    }
    CHECK(merged);
    /* more inserts into one partition than the backpressure's 300 parts: they return, merges keep up */
    burst bm = {.db = db, .id = live, .n = 400, .t0 = 100000};
    pthread_create(&td, NULL, burst_main, &bm);
    CHECK(wait_until(&bm.done, 1, 60000));
    CHECK(bm.rc == 0);
    /* a drop on the healthy volume returns: no part of it waits `merging` for a slot */
    eng *e = tsdb_test_engine(db, 0);
    atomic_int dropped = 0;
    merge_dropper da = {e, &dropped, 0};
    pthread_t tdrop;
    pthread_create(&tdrop, NULL, merge_drop_main, &da);
    CHECK(wait_until(&dropped, 1, 60000));
    atomic_store(&mb_on, 0); /* the dead device answers again */
    pthread_join(txd, NULL);
    CHECK(xd.rc == 0);
    pthread_join(tdrop, NULL);
    pthread_join(td, NULL);
    CHECK(da.rc == 0);
    tsdb_close(db);
    merge_test_dev = NULL;
    printf("  merge slots are per device: a hung device leaves the others merging\n");
}

/* The key of the cap is the st_dev of the volume's directory (no test hook): two directories on one file system share
 * their merges' slots, and one on another file system does not. */
static void test_merge_dev_key(const char *base)
{
    char name[600], other[600];
    snprintf(name, sizeof name, "%s/failstop-mergekey", base);
    merge_test_dev = NULL;
    tsdb *db = open_fresh(name, opts());
    eng *e = tsdb_test_engine(db, 0);
    struct stat sb;
    CHECK(stat(name, &sb) == 0);
    CHECK(merge_dev_of(e) == sb.st_dev);
    struct stat shm;
    if (stat("/dev/shm", &shm) == 0 && shm.st_dev != sb.st_dev && access("/dev/shm", W_OK) == 0) {
        snprintf(other, sizeof other, "/dev/shm/tsdb-failstop-mergekey-%d", (int)getpid());
        char cmd[800];
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", other);
        if (system(cmd) != 0)
            failures++;
        uint32_t ix;
        if (tsdb_volume_add(db, other, &ix) == 0) {
            eng *e2 = tsdb_test_engine(db, ix);
            CHECK(merge_dev_of(e2) == shm.st_dev);
            CHECK(merge_dev_of(e2) != merge_dev_of(e));
        } else {
            failures++;
        }
        tsdb_close(db);
        if (system(cmd) != 0)
            failures++;
    } else {
        tsdb_close(db);
    }
    printf("  merge slots are counted per st_dev of the volume's directory\n");
}

/* Fair queue: more merge threads than slots want to merge on one device, and one more volume on that device (the
 * root) has to get its turn. A thread that gave its sources back and polled for a free slot never found one while the
 * others released and re-took theirs at once: the quiet volume's first merge came after 28 s to never, its parts piled
 * up and its inserts were held by the backpressure.
 *
 * What is promised is an order, so the check counts hand-offs and never measures a time (the first version counted the
 * syncs of the busy volumes until the quiet one had merged down to a few parts: that depends on how long its inserts
 * take and on the merge policy's ageing of parts, so a loaded machine failed it with no fault in the queue). The hung
 * merges of the other volumes hold every slot; the threads left over, and then the quiet volume's, are refused and
 * queue (the hook sees each queue place and how many stood ahead of it); the hung merges end, and every hand-off to a
 * waiter must be the (ahead + 1)th since it queued: arrival order, nobody passed, nobody left out. A thread that was
 * refused must also never take a slot except through the queue (merge_slot_late_waiter covers the one legal
 * exception, the last merge having ended). The waits below are conditions with a generous bound. Planted:
 * `mergepoll` (refused threads poll again, as the old code did) and `mergelifo` (the newest waiter is served first). */
#define FAIR_MAX_W 32
static struct {
    const void *w;
    int ahead;
    long ho; /* hand-offs counted when the waiter queued */
    bool quiet;
} fair_rec[FAIR_MAX_W];
static long fair_handoffs;
static eng *fair_quiet;
static atomic_int fair_queued, fair_granted, fair_quiet_refused, fair_quiet_queued, fair_quiet_granted, fair_bad;
static __thread bool fair_refused;

/* called with the device's mutex held: one order for all events, and no lock of the engine taken */
static void fair_event(int ev, struct eng *e, const void *w, int arg)
{
    int i;
    switch (ev) {
    case MERGE_EV_REFUSED:
        fair_refused = true;
        if (e == fair_quiet)
            atomic_fetch_add(&fair_quiet_refused, 1);
        break;
    case MERGE_EV_TAKEN:
        if (fair_refused) {
            printf("  a thread that was refused a slot took one without queueing for it\n");
            atomic_fetch_add(&fair_bad, 1);
        }
        break;
    case MERGE_EV_LATE:
        fair_refused = false;
        break;
    case MERGE_EV_QUEUED:
        fair_refused = false;
        for (i = 0; i < FAIR_MAX_W && fair_rec[i].w; i++)
            ;
        if (i == FAIR_MAX_W) {
            atomic_fetch_add(&fair_bad, 1);
            break;
        }
        fair_rec[i].w = w;
        fair_rec[i].ahead = arg;
        fair_rec[i].ho = fair_handoffs;
        fair_rec[i].quiet = e == fair_quiet;
        atomic_fetch_add(&fair_queued, 1);
        if (e == fair_quiet)
            atomic_fetch_add(&fair_quiet_queued, 1);
        break;
    case MERGE_EV_HANDOFF:
        fair_handoffs++;
        for (i = 0; i < FAIR_MAX_W && fair_rec[i].w != w; i++)
            ;
        if (i == FAIR_MAX_W) {
            atomic_fetch_add(&fair_bad, 1);
            break;
        }
        if (fair_handoffs - fair_rec[i].ho != fair_rec[i].ahead + 1) {
            printf("  a waiter that queued behind %d others was handed a slot at hand-off %ld since it queued\n",
                   fair_rec[i].ahead, fair_handoffs - fair_rec[i].ho);
            atomic_fetch_add(&fair_bad, 1);
        }
        atomic_fetch_add(&fair_granted, 1);
        if (fair_rec[i].quiet)
            atomic_fetch_add(&fair_quiet_granted, 1);
        fair_rec[i].w = NULL;
        break;
    default:
        break;
    }
}

static void test_merge_slots_fair(const char *base)
{
    int failures0 = failures;
    char name[600], dead[8][700], cmd[1100];
    snprintf(name, sizeof name, "%s/failstop-mergefair", base);
    int limit = merge_slot_limit();
    int ndead = limit / 2 + 1; /* two merge threads each: more than the cap's slots */
    for (int i = 0; i < ndead; i++) {
        snprintf(dead[i], sizeof dead[i], "%s-dead%d", name, i);
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", dead[i]);
        if (system(cmd) != 0)
            failures++;
    }
    merge_test_dev = merge_fake_dev;
    tsdb_options o = opts();
    o.merge_threads = 2;
    o.partition_classes = 0;
    tsdb *db = open_fresh(name, o);
    tsdb_sid live, did[8];
    OK(tsdb_series(db, "live", &live));
    for (int i = 0; i < ndead; i++) {
        uint32_t ix;
        char sn[16];
        snprintf(sn, sizeof sn, "dead%d", i);
        OK(tsdb_volume_add(db, dead[i], &ix));
        OK(tsdb_series_at(db, sn, dead[i], &did[i]));
    }
    memset(fair_rec, 0, sizeof fair_rec);
    fair_handoffs = 0;
    fair_quiet = tsdb_test_engine(db, 0);
    atomic_store(&fair_queued, 0);
    atomic_store(&fair_granted, 0);
    atomic_store(&fair_quiet_refused, 0);
    atomic_store(&fair_quiet_queued, 0);
    atomic_store(&fair_quiet_granted, 0);
    atomic_store(&fair_bad, 0);
    strcpy(mb_match, "-dead");
    atomic_store(&mb_on, 1);
    atomic_store(&merge_test_slot, fair_event);
    /* two partitions of each dead volume, one for each of its merge threads */
    for (int i = 0; i < 2 * ndead; i++) {
        burst b = {.db = db, .id = did[i / 2], .n = 16, .t0 = i % 2 * 86400000LL};
        burst_main(&b);
        CHECK(b.rc == 0);
    }
    /* every slot is held by a merge that hangs, and the threads left over are refused and queue */
    CHECK(wait_until(&mb_hung, limit, 60000));
    /* a refused thread queues at once (it holds nothing a slot's holder waits for): the bound is only a guard for a
     * queue that is not there (planted `mergepoll`), which then fails the run without waiting for every step */
    bool queued = wait_until(&fair_queued, 2 * ndead - limit, 30000);
    if (!queued) {
        printf("  the threads refused a slot did not queue for one\n");
        failures++;
    }
    /* the quiet volume's parts: its merge thread is refused too and queues behind them */
    burst bl = {.db = db, .id = live, .n = 16, .t0 = 0};
    burst_main(&bl);
    CHECK(bl.rc == 0);
    CHECK(wait_until(&fair_quiet_refused, 1, 60000));
    if (queued && !wait_until(&fair_quiet_queued, 1, 30000)) {
        printf("  the quiet volume was refused a slot and did not queue for one\n");
        failures++;
        queued = false;
    }
    atomic_store(&mb_on, 0); /* the hung merges end: the slots are handed on */
    if (queued && !wait_until(&fair_quiet_granted, 1, 60000)) {
        printf("  the quiet volume queued for a slot and was never handed one\n");
        failures++;
    }
    CHECK(wait_until(&fair_granted, atomic_load(&fair_queued), 60000));
    CHECK(atomic_load(&fair_bad) == 0);
    atomic_store(&merge_test_slot, NULL);
    tsdb_close(db);
    merge_test_dev = NULL;
    if (failures == failures0)
        printf("  merge slots are handed on in arrival order: %d waiters served, the quiet volume of a busy device merges\n",
               atomic_load(&fair_granted));
}

static atomic_int mbusy_hold, mbusy_in;

static void merge_busy_hold(void)
{
    atomic_fetch_add(&mbusy_in, 1);
    while (atomic_load(&mbusy_hold))
        usleep(1000);
}

/* A thread that was refused a slot queues for one only after it gave its sources back. When every merge of the device
 * ends in between, no release is left to hand it a slot: it must take a free one itself. It used to queue
 * unconditionally and waited for ever, and as its place in the queue refused everybody else, no merge of any volume on
 * the device ran again until a close. */
static void test_merge_slot_late_waiter(const char *base)
{
    char name[600], dead[8][700], cmd[1100];
    snprintf(name, sizeof name, "%s/failstop-mergelate", base);
    int limit = merge_slot_limit();
    int ndead = limit / 2 + 1;
    for (int i = 0; i < ndead; i++) {
        snprintf(dead[i], sizeof dead[i], "%s-dead%d", name, i);
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", dead[i]);
        if (system(cmd) != 0)
            failures++;
    }
    merge_test_dev = merge_fake_dev;
    tsdb_options o = opts();
    o.merge_threads = 2;
    o.partition_classes = 0;
    tsdb *db = open_fresh(name, o);
    tsdb_sid did[8];
    uint32_t ix[8];
    for (int i = 0; i < ndead; i++) {
        char sn[16];
        snprintf(sn, sizeof sn, "dead%d", i);
        OK(tsdb_volume_add(db, dead[i], &ix[i]));
        OK(tsdb_series_at(db, sn, dead[i], &did[i]));
    }
    strcpy(mb_match, "-dead");
    atomic_store(&mbusy_in, 0);
    atomic_store(&mbusy_hold, 1);
    atomic_store(&merge_test_busy, merge_busy_hold);
    atomic_store(&mb_on, 1);
    /* two partitions of each volume, one for each of its merge threads: a merge can claim all parts of a partition */
    for (int i = 0; i < 2 * ndead; i++) {
        burst b = {.db = db, .id = did[i / 2], .n = 16, .t0 = i % 2 * 86400000LL};
        burst_main(&b);
        CHECK(b.rc == 0);
    }
    /* the slots are taken by merges that hang, and the threads left over were refused and stand before the queue */
    CHECK(wait_until(&mb_hung, limit, 60000));
    CHECK(wait_until(&mbusy_in, 2 * ndead - limit, 60000));
    atomic_store(&mb_on, 0); /* every merge ends, with nobody in the queue */
    for (int i = 0; i < 60000 && atomic_load(&mb_hung) > 0; i++)
        sleep_ms(1);
    /* The merges and what they select next run out: the part counts stand still for a second. */
    for (size_t last = 0, now = 1, still = 0; still < 10; last = now) {
        sleep_ms(100);
        now = 0;
        for (int i = 0; i < ndead; i++) {
            tsdb_volume_stats st;
            OK(tsdb_get_volume_stats(db, ix[i], &st));
            now += st.parts;
        }
        still = now == last ? still + 1 : 0;
    }
    atomic_store(&mbusy_hold, 0); /* now they queue */
    for (int i = 0; i < ndead; i++) { /* new work for every volume: each still merges */
        burst b = {.db = db, .id = did[i], .n = 16, .t0 = 100000};
        burst_main(&b);
        CHECK(b.rc == 0);
    }
    int stuck = ndead;
    for (int i = 0; i < 60000 && stuck; i++) {
        stuck = 0;
        for (int k = 0; k < ndead; k++) {
            tsdb_volume_stats st;
            OK(tsdb_get_volume_stats(db, ix[k], &st));
            stuck += st.parts > 8; /* 4 in each of two partitions */
        }
        if (stuck)
            sleep_ms(1);
    }
    if (stuck)
        printf("  %d of %d volumes of the device do not merge any more\n", stuck, ndead);
    CHECK(stuck == 0);
    tsdb_close(db);
    atomic_store(&merge_test_busy, NULL);
    merge_test_dev = NULL;
    printf("  a thread that queues for a merge slot after the last merge ended takes a free one\n");
}
#else
static void test_merge_slot_late_waiter(const char *base) { (void)base; }
static void test_merge_slots_per_device(const char *base)
{
    (void)base;
    printf("  merge slots per device: skipped (Linux only)\n");
}
static void test_merge_dev_key(const char *base) { (void)base; }
static void test_merge_slots_fair(const char *base) { (void)base; }
#endif

/* A failed merge backs off for a second before it tries again. tsdbd closes the database right after a storage
 * failure, often with a merge failed by it, and has to be gone within a second: close must not wait it out. */
static void test_merge_backoff(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-backoff", base);
    tsdb *db = two_parts(name);
    tsdb_close(db);
    tsdb_options o = opts();
    o.merge_threads = 1;
    o.merge_idle_s = 1; /* merges the two parts a second after they were written */
    arm(F_FDATASYNC, "/tmp_", false, false); /* the merged part's data: the merge fails, the engine does not */
    OK(tsdb_open(dir, &o, &db));
    for (int i = 0; i < 2500 && !fired_yet(); i++)
        sleep_ms(2);
    CHECK(fired() == 1);
    sleep_ms(50); /* into the back-off */
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    tsdb_close(db);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    double ms = (double)(t1.tv_sec - t0.tv_sec) * 1e3 + (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;
    CHECK(ms < 300);
    db = reopen(NULL);
    CHECK(count_rows(db, "s") == 200);
    tsdb_close(db);
    printf("  close does not wait for a failed merge's back-off (%.0f ms)\n", ms);
}

/* A flush opens a new WAL segment; its name must be durable before rows go there. */
static void test_wal_segment(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-segment", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    arm(F_FSYNC, "/", false, false);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "WAL segment"));
    CHECK(tsdb_append(db, id, 2, 2) == TSDB_ERR_IO);
    db = reopen(db);
    int64_t want[] = {1};
    expect_rows(db, "s", want, 1);
    tsdb_close(db);
    printf("  failed directory fsync after creating a WAL segment\n");
}

void tsdb_test_wal_state(tsdb *t, size_t *nwtail, uint64_t *removed, uint64_t *removed_synced);

static int wal_files(const char *dir)
{
    DIR *d = opendir(dir);
    int n = 0;
    for (struct dirent *e; d && (e = readdir(d));)
        n += strncmp(e->d_name, "wal_", 4) == 0;
    if (d)
        closedir(d);
    return n;
}

/* A flushed segment whose unlink fails stays, and wal_removed must not pass it: empty merge outputs (and the
 * bound of a class switch) are dropped once every segment up to theirs is unlinked, and this one would replay at
 * the next open. Before the fix the result of unlinkat was ignored and wal_removed moved on. The next flush
 * removes it. */
static void test_wal_unlink(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-unlink", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    size_t nt;
    uint64_t r0, r1, r2, sy;
    tsdb_test_wal_state(db, &nt, &r0, &sy);
    OK(tsdb_append(db, id, 1, 1));
    arm(F_UNLINK, "wal_", false, false);
    printf("  (a log line about removing a WAL segment is expected next)\n");
    OK(tsdb_flush(db)); /* not fail-stop: nothing relies on the unlink */
    CHECK(fired() == 1);
    tsdb_test_wal_state(db, &nt, &r1, &sy);
    CHECK(r1 == r0);
    int stuck = wal_files(name);
    CHECK(stuck == 2); /* the flushed segment and the new one */
    OK(tsdb_append(db, id, 2, 2));
    OK(tsdb_flush(db));
    tsdb_test_wal_state(db, &nt, &r2, &sy);
    CHECK(r2 >= r0 + 2);
    CHECK(wal_files(name) == 1);
    db = reopen(db);
    int64_t want[] = {1, 2};
    expect_rows(db, "s", want, 2);
    tsdb_close(db);
    printf("  failed unlink of a flushed WAL segment\n");
}

/* A large insert's part is renamed while another thread's directory fsync
 * fails. Its own fsync after that returns 0, but proves nothing: the kernel
 * reports a writeback error once per open file, the database shares one
 * directory fd, and the failed entries may never reach the disk
 * ("fsyncgate"). Before the fix the insert was acknowledged after the failure
 * (the jepsen eio nemesis lost such an insert after a WAL segment's directory
 * fsync failed in a flush). */
typedef struct {
    tsdb *db;
    tsdb_sid id;
    int rc;
} inserter;

static void *insert_main(void *arg)
{
    inserter *a = arg;
    a->rc = insert_n(a->db, a->id, 0, 100, false);
    return NULL;
}

/* A replica stages the files of a COMMIT (replica_stage, replica_stage_spilled) and names them with a directory fsync
 * on the volume's one directory fd. The kernel reports a failed fsync once, to the caller that ran it: group-committed
 * callers queued behind it would fsync again, get 0, and the replica would acknowledge a COMMIT whose staged names may
 * never reach the disk. So a failed directory fsync fails the engine whoever runs it, and every caller it did not cover
 * gets the error. */
static eng *open_stage_replica(const char *base, const char *label)
{
    char d[700], cmd[1100];
    snprintf(d, sizeof d, "%.300s/%s", base, label);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", d);
    if (system(cmd) != 0)
        failures++;
    tsdb_options o = opts();
    tsdb *t = NULL;
    OK(tsdb_open(d, &o, &t)); /* makes the directory and its META; the replica open wants requires=replica in it */
    if (!t)
        return NULL;
    OK(tsdb_close(t));
    snprintf(cmd, sizeof cmd, "echo requires=replica >> '%s/META'", d);
    if (system(cmd) != 0)
        failures++;
    o.create_volumes = 0;
    eng *db = NULL;
    OK(eng_open_replica(d, &o, 0, &db));
    char real[PATH_MAX];
    pthread_mutex_lock(&f_lock);
    free(f_dir);
    f_dir = realpath(d, real) ? strdup(real) : NULL;
    nsynced = 0;
    pthread_mutex_unlock(&f_lock);
    return db;
}

typedef struct {
    eng *db;
    char name[40];
    char body[64];
    int rc;
} stager;

static void *stage_main(void *arg)
{
    stager *s = arg;
    s->rc = replica_stage(s->db, s->name, s->body, sizeof s->body);
    return NULL;
}

static void test_stage_dir_fsync(const char *base)
{
    eng *db = open_stage_replica(base, "failstop-stage");
    if (!db)
        return;
    enum { N = 4 };
    stager st[N];
    pthread_t th[N];
    for (int i = 0; i < N; i++) {
        st[i].db = db;
        snprintf(st[i].name, sizeof st[i].name, "p%d_1_1_0.part", i + 1);
        memset(st[i].body, 'a' + i, sizeof st[i].body);
        st[i].rc = -1000;
    }
    hold(F_FSYNC, "failstop-stage"); /* the first directory fsync, which is to succeed */
    pthread_create(&th[0], NULL, stage_main, &st[0]);
    wait_held();
    for (int i = 1; i < N; i++) /* each renames its file and queues for the next directory fsync */
        pthread_create(&th[i], NULL, stage_main, &st[i]);
    for (int waited = 0;; waited++) {
        pthread_mutex_lock(&db->dir_sync_lock);
        uint64_t want = db->dsync_want;
        pthread_mutex_unlock(&db->dir_sync_lock);
        if (want >= N)
            break;
        if (waited > 60000) { /* generous: they only have to write and rename a 64-byte file */
            fprintf(stderr, "the stagers did not queue for the directory fsync\n");
            failures++;
            break;
        }
        sleep_ms(1);
    }
    arm(F_FSYNC, "/", false, false); /* the next directory fsync, the one that covers all three, fails once */
    release();
    for (int i = 0; i < N; i++)
        pthread_join(th[i], NULL);
    CHECK(st[0].rc == 0); /* the first fsync succeeded */
    for (int i = 1; i < N; i++) {
        if (st[i].rc != TSDB_ERR_IO)
            fprintf(stderr, "stager %d: rc %d, want TSDB_ERR_IO\n", i, st[i].rc);
        CHECK(st[i].rc == TSDB_ERR_IO);
    }
    CHECK(fired() == 1);
    CHECK(eng_check(db) != 0); /* fail-stop: the engine acknowledges nothing more */
    (void)eng_close(db);
    printf("  failed directory fsync under queued replica stages\n");
}

static void test_stage_spilled_dir_fsync(const char *base)
{
    eng *db = open_stage_replica(base, "failstop-spilled");
    if (!db)
        return;
    char tmp[64];
    int fd = replica_spill_open(db, tmp, sizeof tmp);
    CHECK(fd >= 0);
    if (fd >= 0) {
        char body[64];
        memset(body, 'z', sizeof body);
        CHECK(write(fd, body, sizeof body) == (ssize_t)sizeof body);
        arm(F_FSYNC, "/", false, false);
        CHECK(replica_stage_spilled(db, "p9_1_1_0.part", fd, tmp, sizeof body) == TSDB_ERR_IO);
        CHECK(fired() == 1);
        CHECK(eng_check(db) != 0); /* a raw fsync of the shared fd would have swallowed the error for the others */
        close(fd);
    }
    (void)eng_close(db);
    printf("  failed directory fsync after a spilled stage\n");
}

/* Two more directory fsyncs of the shared fd that ran raw: tsdb_set_retention making RETENTION (its failure told only
 * its caller: the engine went on, and the next call, finding the file open, skipped the fsync and called the name
 * durable) and a replica's save of RSTATE (it failed the engine, but could take the one report of a failed
 * group-committed fsync from the callers queued on it). Both go through eng_sync_dir now. */
static void test_retention_dir_fsync(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-retdir", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    arm(F_FSYNC, "/", false, false); /* the directory fsync that makes the name RETENTION durable */
    CHECK(tsdb_set_retention(db, id, 86400000) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "RETENTION")); /* fail-stop: nothing may call the new name durable */
    CHECK(tsdb_set_retention(db, id, 2 * 86400000) == TSDB_ERR_IO);
    CHECK(tsdb_append(db, id, 2, 2) == TSDB_ERR_IO);
    db = reopen(db);
    OK(tsdb_series_lookup(db, "s", &id));
    int64_t lim = -1;
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 0); /* never acknowledged */
    OK(tsdb_set_retention(db, id, 86400000));
    tsdb_close(db);
    printf("  failed directory fsync after making RETENTION\n");
}

typedef struct {
    tsdb *db;
    tsdb_sid id;
    int64_t limit;
    int rc;
} ret_setter;

static void *ret_setter_main(void *arg)
{
    ret_setter *r = arg;
    r->rc = tsdb_set_retention(r->db, r->id, r->limit);
    return NULL;
}

/* A second tsdb_set_retention that passed its check and waits for ret_lock while the first one's directory fsync of the
 * new RETENTION fails: it must find the engine failed once it has the lock. It wrote its record into the open file (no
 * call acknowledged it, and the next open applied it: an unacknowledged limit that merges then drop rows by). */
static void test_retention_dir_fsync_waiter(const char *base)
{
    char name[600], path[700];
    snprintf(name, sizeof name, "%s/failstop-retdir2", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 1, 1));
    ret_setter a = {db, id, 86400000, 0}, b = {db, id, 2 * 86400000, 0};
    pthread_t ta, tb;
    arm(F_FSYNC, "/", false, false);
    pthread_mutex_lock(&f_lock);
    h_op = F_FSYNC; /* the same fsync is held before it fails */
    snprintf(h_match, sizeof h_match, "failstop-retdir2");
    int begun = h_begun;
    pthread_mutex_unlock(&f_lock);
    pthread_create(&ta, NULL, ret_setter_main, &a);
    pthread_mutex_lock(&f_lock);
    while (h_begun == begun)
        pthread_cond_wait(&f_cv, &f_lock);
    pthread_mutex_unlock(&f_lock);
    pthread_create(&tb, NULL, ret_setter_main, &b);
    sleep_ms(300); /* b passed the first check and waits for ret_lock */
    pthread_mutex_lock(&f_lock);
    h_go = h_begun;
    pthread_cond_broadcast(&f_cv);
    pthread_mutex_unlock(&f_lock);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    CHECK(a.rc == TSDB_ERR_IO);
    CHECK(b.rc == TSDB_ERR_IO);
    CHECK(is_failed(db, "RETENTION"));
    snprintf(path, sizeof path, "%s/RETENTION", name);
    struct stat st;
    CHECK(stat(path, &st) != 0 || st.st_size == 0); /* nothing was written after the failure */
    db = reopen(db);
    OK(tsdb_series_lookup(db, "s", &id));
    int64_t lim = -1;
    OK(tsdb_get_retention(db, id, &lim));
    CHECK(lim == 0);
    tsdb_close(db);
    printf("  a caller waiting behind the failed directory fsync of RETENTION writes nothing\n");
}

static void test_rstate_dir_fsync(const char *base)
{
    eng *db = open_stage_replica(base, "failstop-rstate");
    if (!db)
        return;
    pthread_mutex_lock(&db->dir_sync_lock);
    uint64_t w0 = db->dsync_want;
    pthread_mutex_unlock(&db->dir_sync_lock);
    CHECK(rs_cold_begin(db, 1, 5) == 0);
    pthread_mutex_lock(&db->dir_sync_lock);
    uint64_t w1 = db->dsync_want;
    pthread_mutex_unlock(&db->dir_sync_lock);
    CHECK(w1 > w0); /* its directory fsync is one of the engine's group-committed ones */
    arm(F_FSYNC, "/", false, false);
    CHECK(rs_cold_done(db, 1) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(eng_check(db) != 0);
    (void)eng_close(db);
    printf("  failed directory fsync after saving RSTATE\n");
}

static void test_dir_fsync_race(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-dirrace", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    hold(F_RENAME, "_0.part"); /* the large insert, before it names its part */
    inserter a = {db, id, -1};
    pthread_t t;
    pthread_create(&t, NULL, insert_main, &a);
    wait_held();
    OK(tsdb_append(db, id, 1000, 1)); /* something to flush */
    OK(tsdb_commit(db));
    arm(F_FSYNC, "/", false, false);
    CHECK(tsdb_flush(db) == TSDB_ERR_IO); /* the new WAL segment's directory fsync */
    CHECK(fired() == 1);
    release();
    pthread_join(t, NULL);
    CHECK(a.rc == TSDB_ERR_IO);
    CHECK(is_failed(db, "WAL segment"));
    db = reopen(db);
    int64_t n = count_rows(db, "s");
    CHECK(n == 1 || n == 101); /* the unacknowledged part may or may not be there */
    tsdb_close(db);
    printf("  a directory fsync after another one failed\n");
}

static void test_drop_before(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-drop", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(insert_n(db, id, 0, 100, false));
    OK(insert_n(db, id, 86400000, 100, false));
    arm(F_FSYNC, "/", false, false);
    CHECK(tsdb_drop_before(db, 86400000) == TSDB_ERR_IO);
    CHECK(fired() == 1);
    CHECK(is_failed(db, "dropped"));
    db = reopen(db);
    int64_t n = count_rows(db, "s");
    CHECK(n == 100 || n == 200);
    tsdb_close(db);
    printf("  failed directory fsync after dropping partitions\n");
}

/* ------------------------------------------------ ha.md section 13: B2, B3 */

static void set_dir(const char *path)
{
    char real[PATH_MAX];
    snprintf(dir, sizeof dir, "%.500s", path);
    pthread_mutex_lock(&f_lock);
    free(f_dir);
    f_dir = strdup(realpath(dir, real) ? real : dir);
    pthread_mutex_unlock(&f_lock);
}

static void rm_tree(const char *path)
{
    char cmd[700];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", path);
    if (system(cmd) != 0)
        failures++;
}

extern int (*mt_test_reserve_fail)(uint32_t id); /* src/memtable.c: nonzero fails the memtable's growth for series id */
static uint32_t reserve_fail_id;
static int reserve_fail_hits;

static int reserve_fail(uint32_t id)
{
    if (id != reserve_fail_id)
        return 0;
    reserve_fail_hits++;
    return 1;
}

/* A small write the memtable has no room for (malloc failed) is refused before it reaches the WAL. It used to be
 * appended to the WAL buffer first: the refused write's earlier rows stayed in the memtable (visible at once), and
 * the next write's sync made the whole of it durable, so a crash replayed it. Nothing of it may show, now or after
 * a crash, and the engine goes on (an allocation failure is no storage error). */
static void test_memtable_room(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-mtroom", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b, c;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series(db, "b", &b));
    OK(tsdb_series(db, "c", &c));
    const tsdb_sid ids[4] = {a, a, b, c};
    const int64_t ts[4] = {1, 2, 3, 4};
    const float v[4] = {1, 2, 3, 4};
    reserve_fail_id = (uint32_t)TSDB_SID_LOCAL(c), reserve_fail_hits = 0;
    mt_test_reserve_fail = reserve_fail;
    int rc = tsdb_insert(db, ids, ts, v, 4);
    mt_test_reserve_fail = NULL;
    if (reserve_fail_hits != 1 || rc != TSDB_ERR_NOMEM) {
        fprintf(stderr, "memtable room: the planted failure fired %d times, the insert gave %s\n", reserve_fail_hits,
                tsdb_strerror(rc));
        failures++;
    }
    const int64_t later = 100;
    const float lv = 100;
    OK(tsdb_insert_series(db, a, &later, &lv, 1)); /* syncs the WAL: whatever the refused write left there too */
    if (is_failed(db, NULL)) {
        fprintf(stderr, "memtable room: the engine failed\n");
        failures++;
    }
    expect_rows(db, "a", &later, 1);
    expect_rows(db, "b", NULL, 0);
    expect_rows(db, "c", NULL, 0);
    /* a crash: the directory as it is while open, WAL and all */
    char cmd[2000], crash[620];
    snprintf(crash, sizeof crash, "%s.crash", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", crash, name, crash);
    if (system(cmd) != 0)
        failures++;
    tsdb_close(db);
    tsdb_options o = opts();
    db = NULL;
    OK(tsdb_open(crash, &o, &db));
    if (db) {
        expect_rows(db, "a", &later, 1);
        expect_rows(db, "b", NULL, 0);
        expect_rows(db, "c", NULL, 0);
        tsdb_close(db);
    }
    rm_tree(crash);
}

/* The room a batch needs counts every row of a series that comes more than once: series b holds 63 rows of its 64,
 * so one more row fits and two do not. Ids in ascending order take one capacity check per series, other orders
 * count row by row; each must refuse the batch (the growth fails) with nothing of it visible, and no engine fail
 * (the mt_add after the WAL append would have to fail then). */
static void test_memtable_room_runs(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-mtroom-runs", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series(db, "b", &b));
    OK(insert_n(db, b, 0, 63, false));
    const tsdb_sid order[2][3] = {{a, b, b}, {b, a, b}}; /* ascending (a run of b), and not */
    for (int c = 0; c < 2; c++) {
        const int64_t ts[3] = {1000 + c, 2000 + c, 3000 + c};
        const float v[3] = {1, 2, 3};
        reserve_fail_id = (uint32_t)TSDB_SID_LOCAL(b), reserve_fail_hits = 0;
        mt_test_reserve_fail = reserve_fail;
        int rc = tsdb_insert(db, order[c], ts, v, 3);
        mt_test_reserve_fail = NULL;
        if (reserve_fail_hits != 1 || rc != TSDB_ERR_NOMEM) {
            fprintf(stderr, "memtable room, order %d: the planted failure fired %d times, the insert gave %s\n", c,
                    reserve_fail_hits, tsdb_strerror(rc));
            failures++;
        }
        CHECK(count_rows(db, "a") == 0);
        CHECK(count_rows(db, "b") == 63);
        if (is_failed(db, NULL)) {
            fprintf(stderr, "memtable room, order %d: the engine failed\n", c);
            failures++;
        }
    }
    const int64_t ts[3] = {5000, 6000, 7000};
    const float v[3] = {1, 2, 3};
    OK(tsdb_insert(db, order[1], ts, v, 3)); /* no failure planted: all of it is applied */
    CHECK(count_rows(db, "a") == 1);
    CHECK(count_rows(db, "b") == 65);
    tsdb_close(db);
}

extern int (*mt_test_flush_fail)(void); /* src/memtable.c: 0 flushes, INT_MIN skips the flush, else its error */
static pthread_t flush_fail_main;
static int flush_fail_hits;

/* The flusher thread is "slow" (its flush does nothing), the writer's own backpressure flush fails with NOMEM */
static int flush_fail(void)
{
    if (!pthread_equal(pthread_self(), flush_fail_main))
        return INT_MIN;
    flush_fail_hits++;
    return TSDB_ERR_NOMEM;
}

static uint64_t memtable_rows_of(tsdb *db)
{
    tsdb_volume_stats vs;
    memset(&vs, 0, sizeof vs);
    OK(tsdb_get_volume_stats(db, 0, &vs));
    return vs.memtable_rows;
}

/* The backpressure flush (a memtable at twice buffer_rows) failing is never the result of a write that is applied.
 * It used to run after the append: the write that took the memtable to the limit returned the flush's error
 * although its rows were visible and in the WAL (a crash replays them), an error a client takes for a refused
 * write. Now it runs before the next write's append: that write is refused, definitely (not visible, not in the
 * WAL), the memtable stops growing while flushes fail, and the first write after they work again flushes and is
 * applied. */
static void test_backpressure_flush(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-backpressure", base);
    tsdb_options o = opts();
    o.buffer_rows = 200; /* writes of 50 rows (below wal_max_batch_rows): the limit 2 x 200 comes at the 8th */
    tsdb *db = open_fresh(name, o);
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    flush_fail_main = pthread_self(), flush_fail_hits = 0;
    __atomic_store_n(&mt_test_flush_fail, flush_fail, __ATOMIC_RELAXED);
    for (int k = 0; k < 8; k++) { /* the 8th reaches the limit: applied, so a success whatever the flush would say */
        int rc = insert_n(db, id, k * 50, 50, false);
        if (rc != 0) {
            fprintf(stderr, "backpressure: write %d gave %s, it is applied\n", k, tsdb_strerror(rc));
            failures++;
        }
    }
    CHECK(count_rows(db, "s") == 400);
    CHECK(memtable_rows_of(db) == 400);
    for (int k = 8; k < 13; k++) { /* flushes keep failing: each write is refused whole, the memtable stays */
        int rc = insert_n(db, id, k * 50, 50, false);
        if (rc != TSDB_ERR_NOMEM) {
            fprintf(stderr, "backpressure: write %d gave %s, want NOMEM\n", k, tsdb_strerror(rc));
            failures++;
        }
        CHECK(count_rows(db, "s") == 400);
        CHECK(memtable_rows_of(db) == 400);
    }
    CHECK(flush_fail_hits == 5);
    if (is_failed(db, NULL)) {
        fprintf(stderr, "backpressure: the engine failed\n");
        failures++;
    }
    /* a crash: nothing of the refused writes is in the WAL */
    char cmd[2000], crash[620];
    snprintf(crash, sizeof crash, "%s.crash", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", crash, name, crash);
    if (system(cmd) != 0)
        failures++;
    tsdb *cdb = NULL;
    tsdb_options co = opts();
    OK(tsdb_open(crash, &co, &cdb));
    if (cdb) {
        CHECK(count_rows(cdb, "s") == 400);
        tsdb_close(cdb);
    }
    rm_tree(crash);
    __atomic_store_n(&mt_test_flush_fail, NULL, __ATOMIC_RELAXED); /* they work again: the next write flushes the 400 rows, then is applied */
    OK(insert_n(db, id, 8 * 50, 50, false));
    CHECK(count_rows(db, "s") == 450);
    CHECK(memtable_rows_of(db) == 50);
    tsdb_close(db);
}

/* A series that comes again after others ({a, b, a}, a with one row of room), and one series given as a run of 2
 * rows (tsdb_insert_series): each counts every row of a series, and each is refused whole when the growth fails. */
static void test_memtable_room_more(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-mtroom-more", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series(db, "b", &b));
    OK(insert_n(db, a, 0, 63, false));
    {
        const tsdb_sid order[3] = {a, b, a};
        const int64_t ts[3] = {1000, 2000, 3000};
        const float v[3] = {1, 2, 3};
        reserve_fail_id = (uint32_t)TSDB_SID_LOCAL(a), reserve_fail_hits = 0;
        mt_test_reserve_fail = reserve_fail;
        int rc = tsdb_insert(db, order, ts, v, 3);
        mt_test_reserve_fail = NULL;
        if (reserve_fail_hits != 1 || rc != TSDB_ERR_NOMEM) {
            fprintf(stderr, "memtable room more {a,b,a}: hits %d, %s\n", reserve_fail_hits, tsdb_strerror(rc));
            failures++;
        }
        CHECK(count_rows(db, "a") == 63);
        CHECK(count_rows(db, "b") == 0);
        CHECK(!is_failed(db, NULL));
    }
    {
        reserve_fail_id = (uint32_t)TSDB_SID_LOCAL(a), reserve_fail_hits = 0;
        mt_test_reserve_fail = reserve_fail;
        int rc = insert_n(db, a, 5000, 2, false);
        mt_test_reserve_fail = NULL;
        if (reserve_fail_hits != 1 || rc != TSDB_ERR_NOMEM) {
            fprintf(stderr, "memtable room more, one series of 2: hits %d, %s\n", reserve_fail_hits, tsdb_strerror(rc));
            failures++;
        }
        CHECK(count_rows(db, "a") == 63);
        CHECK(!is_failed(db, NULL));
    }
    /* the counts of the refused writes are gone: a's 64th row fits, then the next growth works */
    OK(insert_n(db, a, 6000, 1, false));
    CHECK(count_rows(db, "a") == 64);
    const tsdb_sid order[3] = {a, b, a};
    const int64_t ts[3] = {7000, 8000, 9000};
    const float v[3] = {1, 2, 3};
    OK(tsdb_insert(db, order, ts, v, 3));
    CHECK(count_rows(db, "a") == 66);
    CHECK(count_rows(db, "b") == 1);
    tsdb_close(db);
}

extern uint64_t mt_test_reserve_calls; /* src/memtable.c: how often the slow part of the room check ran */
size_t tsdb_test_mem_cap(tsdb *t, tsdb_sid id);  /* src/volumes.c: capacity of the memtable's arrays of a series */

/* A refused reservation unregisters the series it registered. A series left with arrays but off the memtable's list
 * of series has its rows acknowledged, visible, and never flushed: the flush walks the list, and the WAL segment goes
 * once the flush is done. So after the refusal the new series are written, flushed, and found after a reopen. */
static void test_memtable_room_rollback(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-mtroom-rollback", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b, c;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series(db, "b", &b));
    OK(tsdb_series(db, "c", &c));
    const tsdb_sid ids[3] = {a, b, c}; /* a and b are registered by the reservation, then c's growth fails */
    const int64_t ts[3] = {1, 2, 3};
    const float v[3] = {1, 2, 3};
    reserve_fail_id = (uint32_t)TSDB_SID_LOCAL(c), reserve_fail_hits = 0;
    mt_test_reserve_fail = reserve_fail;
    int rc = tsdb_insert(db, ids, ts, v, 3);
    mt_test_reserve_fail = NULL;
    if (reserve_fail_hits != 1 || rc != TSDB_ERR_NOMEM) {
        fprintf(stderr, "room rollback: the planted failure fired %d times, the insert gave %s\n", reserve_fail_hits,
                tsdb_strerror(rc));
        failures++;
    }
    CHECK(!is_failed(db, NULL));
    /* every series of the refused batch takes writes now, one by one and as one batch, all acknowledged */
    OK(insert_n(db, a, 100, 3, false));
    OK(insert_n(db, b, 200, 2, false));
    OK(insert_n(db, c, 300, 1, false));
    const tsdb_sid ids2[3] = {c, b, a};
    const int64_t ts2[3] = {1000, 2000, 3000};
    OK(tsdb_insert(db, ids2, ts2, v, 3));
    CHECK(count_rows(db, "a") == 4);
    CHECK(count_rows(db, "b") == 3);
    CHECK(count_rows(db, "c") == 2);
    OK(tsdb_flush(db)); /* the memtable becomes parts, its WAL segment goes */
    CHECK(count_rows(db, "a") == 4);
    CHECK(count_rows(db, "b") == 3);
    CHECK(count_rows(db, "c") == 2);
    tsdb_close(db);
    tsdb_options o = opts();
    db = NULL;
    OK(tsdb_open(dir, &o, &db));
    if (db) {
        CHECK(count_rows(db, "a") == 4);
        CHECK(count_rows(db, "b") == 3);
        CHECK(count_rows(db, "c") == 2);
        tsdb_close(db);
    }
}

/* The capacity a series' arrays grow to, and when the slow path runs. Rows added one at a time to one series: the
 * first row grows the arrays to MT_INIT_CAP (4), then doubling at each power-of-two boundary (8, 16, 32, 64, 128),
 * so a row inside the capacity never leaves the inline check (the capacity is kept as a power of two, and an
 * off-by-one there turns half of it away). */
static void test_memtable_capacity(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-mtcap", base);
    tsdb *db = open_fresh(name, opts());
    tsdb_sid a, b;
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series(db, "b", &b));
    const uint64_t calls0 = __atomic_load_n(&mt_test_reserve_calls, __ATOMIC_RELAXED);
    const int rows[] = {1, 2, 4, 5, 8, 9, 16, 17, 32, 33, 64, 65, 128};
    const uint64_t want[] = {1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6};
    const size_t wcap[] = {4, 4, 4, 8, 8, 16, 16, 32, 32, 64, 64, 128, 128};
    int done = 0;
    for (size_t k = 0; k < sizeof rows / sizeof *rows; k++) {
        for (; done < rows[k]; done++)
            OK(insert_n(db, a, 1000 + done, 1, false));
        uint64_t calls = __atomic_load_n(&mt_test_reserve_calls, __ATOMIC_RELAXED) - calls0;
        size_t cap = tsdb_test_mem_cap(db, a);
        if (calls != want[k] || cap != wcap[k]) {
            fprintf(stderr,
                    "memtable capacity: after %d rows the slow path ran %llu times (want %llu), capacity %zu (want %zu)\n",
                    rows[k], (unsigned long long)calls, (unsigned long long)want[k], cap, wcap[k]);
            failures++;
        }
    }
    /* Packed inserts of rows of two series: the counts a reservation keeps are cleared by the adds that follow, or
     * every insert's rows count again and the arrays grow to twice what the rows need (40 rows of each: 64). */
    for (int i = 0; i < 40; i++) {
        const tsdb_sid ids[2] = {b, a};
        const int64_t ts[2] = {5000 + i, 100000 + i};
        const float v[2] = {1, 2};
        OK(tsdb_insert(db, ids, ts, v, 2));
    }
    CHECK(count_rows(db, "b") == 40);
    size_t capb = tsdb_test_mem_cap(db, b);
    if (capb != 64) {
        fprintf(stderr, "memtable capacity: 40 rows of a series given in packed inserts: capacity %zu, want 64\n", capb);
        failures++;
    }
    tsdb_close(db);
}

/* What a backpressure flush hook does on the writer's thread (the writer's own flush, before its append) */
enum { BP_COUNT, BP_FAIL_ENGINE, BP_ABANDON };
static int bp_mode;
static int bp_hits;
static tsdb *bp_db;
static volatile int bp_flag;

static int bp_hook(void)
{
    if (!pthread_equal(pthread_self(), flush_fail_main))
        return INT_MIN; /* the flusher thread: slow */
    bp_hits++;
    if (bp_mode == BP_FAIL_ENGINE) {
        arm(F_FDATASYNC, "/wal_", false, false);
        (void)tsdb_commit(bp_db); /* syncs the rows of the 8 writes: fails, the engine is failed */
    } else if (bp_mode == BP_ABANDON) {
        bp_flag = 1; /* the request is abandoned while its flush runs */
    }
    return INT_MIN; /* the flush itself does nothing */
}

static int64_t count_after_crash(const char *name, const char *series)
{
    char cmd[2000], crash[620];
    snprintf(crash, sizeof crash, "%s.crash", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", crash, name, crash);
    if (system(cmd) != 0)
        failures++;
    tsdb *cdb = NULL;
    tsdb_options co = opts();
    int64_t n = -1;
    OK(tsdb_open(crash, &co, &cdb));
    if (cdb) {
        n = count_rows(cdb, series);
        tsdb_close(cdb);
    }
    rm_tree(crash);
    return n;
}

/* The write that finds the memtable over its limit starts a flush before its append, and what happens while that
 * runs counts: with wal_sync_ms > 0 nothing after the append checks, so a write whose engine failed or whose request
 * was abandoned meanwhile must be refused before it, appending nothing (not in the memtable, not in the WAL: a
 * crash does not bring it back). A request already abandoned starts no flush at all. */
static void test_backpressure_guards(const char *base)
{
    static const char *const what[] = {"flush hook runs, nothing happens", "engine failed by the flush",
                                       "request abandoned during the flush", "request abandoned before"};
    for (int c = 0; c < 4; c++) {
        char name[600];
        snprintf(name, sizeof name, "%s/failstop-bpguards%d", base, c);
        tsdb_options o = opts();
        o.buffer_rows = 200;
        /* the WAL is synced by the timer: the write is acknowledged at its append. The timer's clock starts at the
         * open and its first sync is due wal_sync_ms later: an hour keeps every periodic sync out of the test, so even a
         * starved flusher (tsan next to other jobs) cannot sync the rows the failing commit is to find unsynced */
        o.wal_sync_ms = 3600000;
        tsdb *db = open_fresh(name, o);
        tsdb_sid id;
        OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
        bp_db = db, bp_hits = 0, bp_flag = 0;
        bp_mode = c == 1 ? BP_FAIL_ENGINE : c == 2 ? BP_ABANDON : BP_COUNT;
        flush_fail_main = pthread_self();
        __atomic_store_n(&mt_test_flush_fail, bp_hook, __ATOMIC_RELAXED);
        tsdb_set_abandon_flag(&bp_flag);
        for (int k = 0; k < 8; k++)
            OK(insert_n(db, id, k * 50, 50, false)); /* the memtable reaches 2 x buffer_rows with the 8th */
        CHECK(count_rows(db, "s") == 400);
        CHECK(bp_hits == 0);
        if (c == 3)
            bp_flag = 1;
        int rc = insert_n(db, id, 400, 50, false);
        int want = c == 0 ? 0 : c == 1 ? TSDB_ERR_IO : TSDB_ERR_ABANDONED;
        if (rc != want) {
            fprintf(stderr, "backpressure guards (%s): the write gave %s, want %s\n", what[c], tsdb_strerror(rc),
                    tsdb_strerror(want));
            failures++;
        }
        if (bp_hits != (c == 3 ? 0 : 1)) {
            fprintf(stderr, "backpressure guards (%s): the flush hook ran %d times\n", what[c], bp_hits);
            failures++;
        }
        int64_t rows = c == 0 ? 450 : 400; /* a refused write is in neither the memtable nor the WAL */
        CHECK(count_rows(db, "s") == rows);
        CHECK(memtable_rows_of(db) == (uint64_t)rows);
        CHECK(is_failed(db, c == 1 ? "WAL fdatasync" : NULL) == (c == 1));
        if (c == 1)
            CHECK(fired() == 1);
        __atomic_store_n(&mt_test_flush_fail, NULL, __ATOMIC_RELAXED);
        tsdb_set_abandon_flag(NULL);
        if (c == 1)
            db = reopen(db); /* the failed engine: only a reopen replays from disk */
        else
            OK(tsdb_commit(db));
        CHECK(count_rows(db, "s") == rows);
        tsdb_close(db);
        CHECK(count_after_crash(name, "s") == rows);
    }
}

/* B2: a failure while the parts of one insert are written, synced or named is never a success, and the insert
 * leaves nothing: not a part in the live database, not one after a reopen, not a tmp or intent file. Failures at
 * each write and sync of the first and of the second partition's part. */
static void test_partial_insert(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-partial", base);
    static const struct {
        int op;
        const char *match;
        int skip;
        const char *what;
    } cases[] = {
        {F_FDATASYNC, "tmp_", 0, "sync of the first part"},   {F_FDATASYNC, "tmp_", 1, "sync of the second part"},
        {F_WRITE, "tmp_", 0, "write of the first part"},      {F_WRITE, "tmp_", 1, "write of the second part"},
        {F_FDATASYNC, "txn_", 0, "sync of the intent"},       {F_WRITE, "txn_", 0, "write of the intent"},
        {F_RENAME, "p0_", 0, "rename of the first part"},    {F_RENAME, "p1_", 0, "rename of the second part"},
    };
    for (size_t c = 0; c < sizeof cases / sizeof *cases; c++) {
        tsdb *db = open_fresh(name, opts_days());
        tsdb_sid id;
        OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
        arm_after(cases[c].skip, cases[c].op, cases[c].match);
        int rc = insert_n(db, id, 0, 100, true);
        int hit = fired();
        if (hit != 1) {
            fprintf(stderr, "partial insert, %s: the fault did not fire (%d)\n", cases[c].what, hit);
            failures++;
            tsdb_close(db);
            continue;
        }
        if (rc == 0) {
            fprintf(stderr, "partial insert, %s: reported as success\n", cases[c].what);
            failures++;
        }
        int64_t live = count_rows(db, "s");
        if (live != 0 && live != 100) {
            fprintf(stderr, "partial insert, %s: %lld rows live\n", cases[c].what, (long long)live);
            failures++;
        }
        if (rc != 0 && live != 0) {
            fprintf(stderr, "partial insert, %s: failed but %lld rows are live\n", cases[c].what, (long long)live);
            failures++;
        }
        db = reopen(db);
        int64_t n = count_rows(db, "s");
        if (n != 0 && n != 100) {
            fprintf(stderr, "partial insert, %s: %lld rows after a reopen (half an insert)\n", cases[c].what,
                    (long long)n);
            failures++;
        }
        tsdb_close(db);
        if (rc != 0 && n != 0 && cases[c].op != F_RENAME) { /* a rename fails after the intent's commit point */
            fprintf(stderr, "partial insert, %s: a failed insert came back after a reopen\n", cases[c].what);
            failures++;
        }
        if (n == 0 && (count_files("^tmp_") || count_files("^txn_"))) {
            fprintf(stderr, "partial insert, %s: files left behind\n", cases[c].what);
            failures++;
        }
    }
    printf("  an insert whose part or intent fails to write, sync or name is not a success and not half there\n");
}

/* B3: no fsync result is ignored. Every fsync and fdatasync of a scenario fails in turn (the n-th one, n = 0, 1,
 * ...; the sweep ends when the scenario makes fewer): the call that made it must return an error, an open must
 * fail rather than succeed on a directory it could not make durable. */
typedef int (*sweep_fn)(const char *name, int round, bool *fired_out);

static int sweep_insert(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 5, 5));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = insert_n(db, id, 1000, 100, true);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

static int sweep_flush(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    for (int i = 0; i < 20; i++)
        OK(tsdb_append(db, id, 100 + i, i));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_flush(db);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

static int sweep_merge(const char *name, int round, bool *fired_out)
{
    tsdb *db = two_parts(name);
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_optimize(db);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

static int sweep_delete(const char *name, int round, bool *fired_out)
{
    tsdb *db = two_parts(name);
    tsdb_sid id;
    OK(tsdb_series_lookup(db, "s", &id));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_delete_range(db, id, 10, 50);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

/* The same for a replace (a delete tombstone and new rows in one commit), a retention limit, the creation of a
 * series in an open database and of a volume: each ends in an acknowledgement that relies on a sync. */
static int sweep_replace(const char *name, int round, bool *fired_out)
{
    tsdb *db = two_parts(name);
    tsdb_sid id;
    OK(tsdb_series_lookup(db, "s", &id));
    int64_t ts[20];
    float v[20];
    for (int i = 0; i < 20; i++) {
        ts[i] = 20 + i;
        v[i] = (float)i;
    }
    tsdb_values col = {TSDB_FLOAT32, v, NULL};
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_replace_range(db, id, 10, 50, ts, &col, 20);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

static int sweep_retention(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 5, 5));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_set_retention(db, id, 86400000);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

/* The class history (CLASSES): the first record creates the file (a directory fsync), each record is written and
 * fdatasync'ed before anything relies on it, and a failure is fail-stop ("write or fsync of CLASSES"). With
 * classes on, a flush classifies a fresh series (a decision record) and a switch writes its own record; the sweep
 * fails each fsync of either and wants the caller's error; a switch syncs nothing but CLASSES, so there it wants the
 * engine stopped too, not only a return code. */
int tsdb_test_class_switch(tsdb *t, tsdb_sid series, int cls, const int64_t *at); /* internal test hook */

static int classes_failed_stop(tsdb *db, int rc, bool fired, const char *what, int round)
{
    char msg[256];
    if (fired && rc != 0 && !tsdb_failed(db, msg, sizeof msg)) {
        fprintf(stderr, "%s, fault %d: the call failed (%d) but the engine did not stop\n", what, round, rc);
        failures++;
    }
    return rc;
}

static int sweep_class_decision(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts()); /* classes on: the flush classifies the series and records it */
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    for (int i = 0; i < 20; i++)
        OK(tsdb_append(db, id, 100 + i, i));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_flush(db);
    *fired_out = fired() > 0;
    /* no stop check here: the flush also syncs a tmp part, whose failure fails just the call */
    tsdb_close(db);
    return rc;
}

static int sweep_class_switch(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    for (int i = 0; i < 20; i++)
        OK(tsdb_append(db, id, 100 + i, i));
    OK(tsdb_flush(db));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_test_class_switch(db, id, 2, NULL);
    *fired_out = fired() > 0;
    classes_failed_stop(db, rc, *fired_out, "class switch", round);
    tsdb_close(db);
    return rc;
}

static int sweep_series_create(const char *name, int round, bool *fired_out)
{
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    OK(tsdb_append(db, id, 5, 5));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    int rc = tsdb_series(db, "second", &id);
    *fired_out = fired() > 0;
    tsdb_close(db);
    return rc;
}

static int sweep_volume_add(const char *name, int round, bool *fired_out)
{
    char vol[700], cmd[800];
    snprintf(vol, sizeof vol, "%s-vol", name);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", vol);
    if (system(cmd) != 0)
        failures++;
    tsdb *db = open_fresh(name, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    arm_after(round & 0xff, (round >> 8) ? F_FDATASYNC : F_FSYNC, "");
    uint32_t index = 0;
    int rc = tsdb_volume_add(db, vol, &index);
    *fired_out = fired() > 0;
    tsdb_close(db);
    if (system(cmd) != 0)
        failures++;
    return rc;
}

/* A sweep that fires no fault proves nothing, and one that stops at its cap has not reached the end of the
 * scenario: both are failures. `min` is the least number of faults (fsyncs and fdatasyncs of the scenario together)
 * the sweep must have fired; the counts are printed, so a change that shrinks a scenario shows. */
#define SWEEP_CAP 60
static int sweep_total;

static void sweep_judge(const char *what, int fired_count, int min)
{
    printf("    %s: %d faults fired\n", what, fired_count);
    if (fired_count < min) {
        fprintf(stderr, "%s: only %d faults fired in the sweep, at least %d expected: it no longer tests what it says\n",
                what, fired_count, min);
        failures++;
    }
    sweep_total += fired_count;
}

static void run_sweep(const char *what, sweep_fn fn, const char *name, int min)
{
    int fired_count = 0;
    for (int kind = 0; kind < 2; kind++) {
        for (int n = 0; n < SWEEP_CAP; n++) {
            bool hit = false;
            int rc = fn(name, (kind << 8) | n, &hit);
            if (!hit)
                break;
            fired_count++;
            if (n == SWEEP_CAP - 1) {
                fprintf(stderr, "%s: the sweep reached its cap of %d with faults still firing\n", what, SWEEP_CAP);
                failures++;
            }
            if (rc == 0 && !fired_on_clock()) {
                fprintf(stderr, "%s: the %s number %d failed and the call returned success\n", what,
                        kind ? "fdatasync" : "fsync", n);
                failures++;
            }
        }
    }
    sweep_judge(what, fired_count, min);
}

/* An open that finds work to redo (an intent to roll forward, a WAL segment to replay, tmp files to remove) makes
 * the result durable before it goes on; if that fails the open fails. `prepare` leaves such a directory in `src`. */
static void run_open_sweep(const char *what, const char *src, const char *work, int min)
{
    int fired_count = 0;
    for (int kind = 0; kind < 2; kind++) {
        for (int n = 0; n < SWEEP_CAP; n++) {
            char cmd[1400];
            rm_tree(work);
            snprintf(cmd, sizeof cmd, "cp -a '%s' '%s'", src, work);
            if (system(cmd) != 0) {
                failures++;
                return;
            }
            set_dir(work);
            arm_after(n, kind ? F_FDATASYNC : F_FSYNC, "");
            tsdb_options o = opts_days();
            tsdb *db = NULL;
            int rc = tsdb_open(work, &o, &db);
            bool hit = fired() > 0;
            if (db)
                tsdb_close(db);
            if (!hit)
                break;
            fired_count++;
            if (n == SWEEP_CAP - 1) {
                fprintf(stderr, "%s: the open sweep reached its cap of %d with faults still firing\n", what, SWEEP_CAP);
                failures++;
            }
            if (rc == 0 && !fired_on_clock()) {
                fprintf(stderr, "%s: open: the %s number %d failed and the open succeeded\n", what,
                        kind ? "fdatasync" : "fsync", n);
                failures++;
            }
        }
    }
    sweep_judge(what, fired_count, min);
}

/* Short writes: write or pwrite takes half the bytes and returns that count, no -1 and no errno (a full file system or
 * a signal can do it). Every write and pwrite of a scenario that touches the WAL, the series dictionary, parts,
 * MANIFEST, FNO, RETENTION and the deletes does this in turn. A site that loops (the WAL, the part writer) must
 * finish the job; one that cannot (a single record) must report an error, fail-stop or not as its file's rule says.
 * What no site may do is take the short count for the whole write: then the call returns 0 and the data is missing
 * or torn after a reopen. */
static int short_scenario(const char *name, int op, int n, int *fired_out)
{
    tsdb *db = open_fresh(name, opts_days());
    arm_after(n, op, "");
    pthread_mutex_lock(&f_lock);
    f_short = true;
    pthread_mutex_unlock(&f_lock);
    int bad = 0;
    tsdb_sid s, t;
    bad |= tsdb_series(db, "s", &s) != 0;
    for (int i = 1; i <= 5; i++)
        bad |= tsdb_append(db, s, i, (float)i) != 0;
    bad |= insert_n(db, s, 1000, 100, true) != 0;
    bad |= tsdb_series(db, "t", &t) != 0;
    bad |= tsdb_set_retention(db, t, 1000000) != 0;
    bad |= tsdb_flush(db) != 0;
    int64_t ts[5] = {2000, 2001, 2002, 2003, 2004};
    float v[5] = {1, 2, 3, 4, 5};
    tsdb_values col = {TSDB_FLOAT32, v, NULL};
    bad |= tsdb_replace_range(db, s, 2000, 2010, ts, &col, 5) != 0;
    bad |= tsdb_delete_range(db, s, 3, 4) != 0;
    *fired_out = fired() > 0;
    tsdb_close(db);
    tsdb_options o = opts_days();
    tsdb *again = NULL;
    int orc = tsdb_open(name, &o, &again);
    if (orc != 0) {
        fprintf(stderr, "short %s number %d: the reopen failed: %s\n", op == F_WRITE ? "write" : "pwrite", n,
                tsdb_strerror(orc));
        failures++;
        return bad;
    }
    if (!bad) {
        int64_t rows = count_rows(again, "s");
        int64_t lim = -1;
        tsdb_sid t2;
        if (rows != 109 || tsdb_series_lookup(again, "t", &t2) != 0 || tsdb_get_retention(again, t2, &lim) != 0 ||
            lim != 1000000) {
            fprintf(stderr, "short %s number %d: every call returned success, and after a reopen s has %lld rows (want "
                    "109), retention %lld (want 1000000)\n", op == F_WRITE ? "write" : "pwrite", n, (long long)rows,
                    (long long)lim);
            failures++;
        }
    }
    tsdb_close(again);
    return bad;
}

static void test_short_writes(const char *base)
{
    char name[600];
    snprintf(name, sizeof name, "%s/failstop-short", base);
    for (int k = 0; k < 2; k++) {
        int op = k ? F_PWRITE : F_WRITE, hit_count = 0, errors = 0;
        for (int n = 0; n < 200; n++) {
            int hit = 0;
            int bad = short_scenario(name, op, n, &hit);
            if (!hit)
                break;
            hit_count++;
            errors += bad != 0;
            if (n == 199) {
                fprintf(stderr, "short writes: the sweep reached its cap with faults still firing\n");
                failures++;
            }
        }
        printf("    short %s: %d faults fired, %d of them reported by a call\n", k ? "pwrite" : "write", hit_count, errors);
        if (hit_count < (k ? 5 : 10)) {
            fprintf(stderr, "short %s: only %d faults fired: the scenario no longer tests what it says\n",
                    k ? "pwrite" : "write", hit_count);
            failures++;
        }
    }
    printf("  a short write is completed or reported, never taken for a whole one\n");
}

static void test_fsync_results(const char *base)
{
    char name[600], src[600], work[600];
    snprintf(name, sizeof name, "%s/failstop-sweep", base);
    run_sweep("insert", sweep_insert, name, 6);
    run_sweep("flush", sweep_flush, name, 3);
    run_sweep("merge", sweep_merge, name, 2);
    run_sweep("delete", sweep_delete, name, 2);
    run_sweep("replace", sweep_replace, name, 4);
    run_sweep("retention", sweep_retention, name, 1);
    run_sweep("series creation", sweep_series_create, name, 1);
    run_sweep("class decision", sweep_class_decision, name, 1);
    run_sweep("class switch", sweep_class_switch, name, 1);
    run_sweep("volume add", sweep_volume_add, name, 8);
    printf("  every failed fsync of an insert, a flush, a merge, a delete, a replace, a retention limit, a series, a class decision, a class switch and"
           " a volume reaches the caller (CLOCK's stores excepted: now waits for them)\n");

    /* creating a database */
    int create_fired = 0;
    for (int kind = 0; kind < 2; kind++) {
        for (int n = 0; n < 20; n++) {
            rm_tree(name);
            mkdir(name, 0755);
            set_dir(name);
            arm_after(n, kind ? F_FDATASYNC : F_FSYNC, "");
            tsdb_options o = opts_days();
            tsdb *db = NULL;
            int rc = tsdb_open(name, &o, &db);
            bool hit = fired() > 0;
            if (db)
                tsdb_close(db);
            if (!hit)
                break;
            create_fired++;
            if (rc == 0 && !fired_on_clock()) {
                fprintf(stderr, "create: the %s number %d failed and the open succeeded\n",
                        kind ? "fdatasync" : "fsync", n);
                failures++;
            }
        }
    }

    sweep_judge("create", create_fired, 5);

    /* a leftover intent, rolled forward at the open */
    snprintf(src, sizeof src, "%s/failstop-sweep-src", base);
    snprintf(work, sizeof work, "%s/failstop-sweep-work", base);
    intent_left(src);
    run_open_sweep("intent roll forward", src, work, 2);

    /* a WAL segment to replay: the directory copied while the database is open (a crash) */
    rm_tree(src);
    tsdb *db = open_fresh(src, opts_days());
    tsdb_sid id;
    OK(tsdb_series_create_ex(db, "s", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id));
    for (int i = 0; i < 20; i++)
        OK(tsdb_append(db, id, 100 + i, i));
    {
        char cmd[1400];
        snprintf(cmd, sizeof cmd, "cp -a '%s' '%s.crash'", src, src);
        if (system(cmd) != 0)
            failures++;
    }
    tsdb_close(db);
    char crash[620];
    snprintf(crash, sizeof crash, "%s.crash", src);
    run_open_sweep("WAL replay", crash, work, 3);
    rm_tree(crash);
    printf("  every failed fsync while a database is created or opened reaches the open\n");
}

static int64_t fs_sum_clock(void *ctx)
{
    (void)ctx;
    return 19723LL * 86400000LL + 10LL * 86400000LL;
}

/* Phase D D3: an EIO while writing the temporary output of a physical summary rewrite leaves prior parts intact
 * and answers exact rows after reopen. */
static void test_summary_rewrite_failstop(const char *root)
{
    printf("  summary rewrite I/O error leaves prior parts intact\n");
    char dir[512];
    snprintf(dir, sizeof dir, "%s/sum_rw_io", root);
    mkdir(dir, 0755);
    const int64_t t0 = 19723LL * 86400000LL;
    const int64_t iv = 5LL * 60000LL;
    tsdb_options o;
    tsdb_options_init(&o);
    o.partition_ms = 3600000LL;
    o.clock_ms = fs_sum_clock;
    o.merge_threads = 0;
    o.fsync = 1;
    tsdb *db = NULL;
    OK(tsdb_open(dir, &o, &db));
    tsdb_sid s;
    OK(tsdb_series_create(db, "fs.sum", TSDB_FLOAT64, NULL, &s));
    int64_t ts[6] = {t0, t0 + 60000, t0 + 120000, t0 + iv, t0 + iv + 60000, t0 + iv + 120000};
    double vs[6] = {1.0, 2.0, 3.0, 10.0, 20.0, 30.0};
    tsdb_values vals = {TSDB_FLOAT64, vs, NULL};
    OK(tsdb_insert_series_values(db, s, ts, &vals, 6));
    OK(tsdb_flush(db));
    eng *e = tsdb_test_engine(db, 0);
    OK(eng_sync_dir(e, "sum_rw_io base"));
    tsdb_summary_policy pol = {3LL * 86400000LL, iv};
    OK(tsdb_series_set_summary(db, s, &pol));

    size_t parts_before = 0;
    part *sel[MAX_MERGE_PARTS];
    bool sw = false;
    sum_sel_plan sum_plan = {0};
    pthread_mutex_lock(&e->flush_lock);
    pthread_mutex_lock(&e->lock);
    parts_before = e->nparts;
    e->last_sum_ms = 0;
    size_t k = summary_select_locked(e, sel, &sw, &sum_plan);
    pthread_mutex_unlock(&e->lock);
    pthread_mutex_unlock(&e->flush_lock);
    CHECK(k > 0);
    if (k > 0) {
        arm(F_WRITE, "tmp_", false, false);
        part *out = NULL;
        int rc = merge_parts_summary(e, sel, k, &sum_plan, &out);
        CHECK(rc == TSDB_ERR_IO);
        CHECK(out == NULL);
        CHECK(f_fired > 0);
        pthread_mutex_lock(&e->lock);
        bool stale = false;
        CHECK(merge_commit_locked_summary(e, sel, k, out, rc, &sum_plan, &stale) == false);
        CHECK(!stale);
        CHECK(e->nparts == parts_before);
        pthread_mutex_unlock(&e->lock);
        for (size_t i = 0; i < k; i++)
            part_unref(sel[i]);
    }
    sum_sel_plan_free(&sum_plan);
    OK(tsdb_close(db));

    /* Reopen and verify every prior row is intact and exact. */
    db = NULL;
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series_lookup(db, "fs.sum", &s));
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    OK(tsdb_query_agg(db, s, t0, t0 + 2 * iv, iv, &bk, &nb));
    CHECK(nb == 2 && bk[0].count == 3 && bk[0].sum == 6.0 && bk[1].count == 3 && bk[1].sum == 60.0);
    free(bk);
    OK(tsdb_close(db));
}

static void run_all(const char *root)
{
    test_group_commit(root);
    test_torn_write(root);
    test_dir_fsync(root);
    test_fence_failure(root);
    test_flush_retry(root);
    test_manifest(root);
    test_retention_write(root);
    test_series_dict(root);
    test_series_dict_add(root);
    test_series_dict_cause(root);
    test_volume_meta(root);
    test_volume_failed(root);
    test_volume_meta_race(root);
    test_background_sync(root);
    test_state_race(root);
    test_intent(root);
    test_classes_file(root);
    test_merge(root);
    test_merge_backoff(root);
    test_merge_slots_per_device(root);
    test_merge_dev_key(root);
    test_merge_slots_fair(root);
    test_merge_slot_late_waiter(root);
    test_wal_segment(root);
    test_wal_unlink(root);
    test_drop_before(root);
    test_dir_fsync_race(root);
    test_stage_dir_fsync(root);
    test_stage_spilled_dir_fsync(root);
    test_retention_dir_fsync(root);
    test_retention_dir_fsync_waiter(root);
    test_rstate_dir_fsync(root);
    test_partial_insert(root);
    test_manifest_truncate_close(root);
    test_tail_cut_fails(root);
    test_memtable_room(root);
    test_memtable_room_runs(root);
    test_backpressure_flush(root);
    test_memtable_room_more(root);
    test_memtable_room_rollback(root);
    test_memtable_capacity(root);
    test_memtable_room_rollback(root);
    test_memtable_capacity(root);
    test_backpressure_guards(root);
    test_fsync_results(root);
    test_short_writes(root);
    test_summary_rewrite_failstop(root);
}

int main(int argc, char **argv)
{
    th_watchdog("test_failstop", 1200);
    const char *base = "/tmp";
    bool only_fair = false;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--only-merge-fair") == 0) {
            only_fair = true; /* the fairness check alone, for the planted bugs and for a run under load */
        } else if (strcmp(argv[i], "--mutant") == 0) {
            const char *m = i + 1 < argc ? argv[++i] : "";
            merge_test_mutant = !strcmp(m, "mergepoll") ? MERGE_MUT_POLL : !strcmp(m, "mergelifo") ? MERGE_MUT_LIFO : 0;
            if (!merge_test_mutant) {
                fprintf(stderr, "unknown mutant '%s'\n", m);
                return 2;
            }
        } else if (strncmp(argv[i], "--", 2) == 0) {
            fprintf(stderr, "unknown option %s\n", argv[i]);
            return 2;
        } else {
            base = argv[i];
        }
    }
    char root[300];
    snprintf(root, sizeof root, "%s/tsdb-failstop-%d", base, (int)getpid());
    mkdir(root, 0755);
    printf("fail-stop after storage errors\n");
    if (only_fair)
        test_merge_slots_fair(root);
    else
        run_all(root);
    if (!failures) {
        char cmd[512];
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
        if (system(cmd) != 0)
            failures++;
    }
    printf(failures ? "FAILED: %d checks\n" : "all tests passed\n", failures);
    return failures != 0;
}
