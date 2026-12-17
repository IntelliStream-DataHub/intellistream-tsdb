/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Retention "now" never goes back, across opens too (src/retention.c, the CLOCK file).
 *
 * Rows at 90.5 .. 99.5 days, a retention of 5 days. At 100 d the cutoff hides 90.5 .. 94.5; at 102 d (T2) also
 * 95.5 and 96.5: 3 rows are left. Then the clock is set back to 90 d, where a cutoff without a floor would show all 10
 * rows. Once a query hid a row, no later open may show it again:
 *  - clean: set back in the process, closed, reopened (writer and read-only) at the old time: 3 rows; CLOCK holds
 *    exactly the newest now after a clean close (not the lead), and the floor survives a reopen.
 *  - tick: a process that never closes, killed once the flusher stored the floor: 3 rows, and the floor it stored is
 *    at most the lead ahead of what the process used.
 *  - idle: a writer whose clock moves to T2 while no query reads it: the flusher reads the clock itself and stores
 *    CLOCK past T2 (it took only what queries used, so a crash after the first query of a pause lost that now).
 *  - power: power lost (crashfs, unsynced data torn) at every step of a process that opens a database without CLOCK
 *    (CLOCK's creation) at T2, hides the rows, lets the flusher store and closes (the close's store); once it said
 *    the close returned, 3 rows.
 *  - damage: one bad slot is a torn store (the open goes on); both bad, or a slot of another version, fail the open.
 *  - no file (a database an older binary made): the open makes it.
 *  - jump: the clock jumps two days ahead while the flusher stores nothing (a slow round): a writer's now waits for
 *    CLOCK (the clamp), so after a crash no row a query hid comes back.
 *  - headroom: the flusher stores the next lead once the clock is within half a lead of CLOCK, not once it reached it.
 *  - storefail: CLOCK stores fail (ENOSPC): the volume is not stopped, now waits for CLOCK, then moves on.
 *  - crash loop: restarts 6 s apart; CLOCK stays within the lead of the clock (the lead is never put on the floor).
 *
 *   ./build/test_retclock [scratch dir]
 *   ./build/test_retclock --mutant noload|nosync|lower|noclamp|leadonfloor|noheadroom|fatal [scratch dir]    must fail
 */
#define _GNU_SOURCE
#include "internal.h"
#include "bkcut.h"
#include "snapshot.h"
#include "replica.h"

#include "require.h"
#include "watchdog.h"
#include <errno.h>
#include <fcntl.h>
#include <dirent.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdatomic.h>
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

#define DAY 86400000LL
#define T0 (90 * DAY)  /* the clock set back */
#define T1 (100 * DAY) /* the clock at the writes */
#define T2 (102 * DAY) /* the clock that hides two more rows */
#define LEAD 10000     /* RET_CLOCK_LEAD_MS */
#define PAGE 4096

static char S[PATH_MAX], SELF[PATH_MAX], SHIM[PATH_MAX + 32];
static _Atomic int64_t g_now = T1;

static int64_t test_clock(void *arg)
{
    (void)arg;
    return atomic_load(&g_now);
}

static void sh(const char *fmt, ...)
{
    char cmd[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    if (system(cmd) != 0)
        fprintf(stderr, "command failed: %s\n", cmd);
}

static void fresh(const char *name, char *dir, size_t cap)
{
    snprintf(dir, cap, "%s/retclock-%s", S, name);
    sh("rm -rf '%s'; mkdir -p '%s'", dir, dir); /* crashfs wants its root to exist */
}

static int g_flush_ms; /* the power sweep's child: fast flusher rounds, so that CLOCK is stored within ms */
static bool g_wall;    /* open on the wall clock (no clock_ms) */
static bool g_follow;  /* open as a follower */

static int open_db(const char *dir, bool ro, tsdb **db)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = g_wall ? NULL : test_clock;
    o.read_only = ro;
    if (g_follow)
        o.follow = 1, o.refresh_ms = 20;
    o.merge_threads = 0; /* no TTL drop: a retired partition hides its rows whatever CLOCK says (one did, and a
                          * store never synced passed the power sweep) */
    if (g_flush_ms)
        o.flush_interval_ms = g_flush_ms;
    return tsdb_open(dir, &o, db);
}

static int count_cb(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    (void)ts, (void)v;
    *(long *)ctx += (long)n;
    return 0;
}

/* rows the queries return; -1: no series */
static long visible(tsdb *db)
{
    tsdb_sid s;
    if (tsdb_series_lookup(db, "s", &s) != 0)
        return -1;
    long n = 0;
    return tsdb_query_raw(db, s, TSDB_TS_MIN, TSDB_TS_MAX, count_cb, &n) == 0 ? n : -2;
}

/* makes the series, writes the 10 rows and the retention at T1; 0 or a step number */
static int fill(tsdb *db)
{
    tsdb_sid s;
    if (tsdb_series_create(db, "s", TSDB_FLOAT32, NULL, &s) != 0)
        return 1;
    int64_t ts[10];
    float v[10];
    for (int i = 0; i < 10; i++)
        ts[i] = (90 + i) * DAY + DAY / 2, v[i] = (float)i;
    tsdb_values vals = {TSDB_FLOAT32, v, NULL};
    if (tsdb_insert_series_values(db, s, ts, &vals, 10) != 0)
        return 2;
    if (tsdb_set_retention(db, s, 5 * DAY) != 0)
        return 3;
    return tsdb_flush(db) != 0 ? 4 : 0;
}

/* The value of CLOCK's newest valid slot (by generation); INT64_MIN: no file or no valid slot. */
static int64_t clock_file(const char *dir)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    uint8_t pg[2 * PAGE] = {0};
    int fd = open(p, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return INT64_MIN;
    ssize_t r = pread(fd, pg, sizeof pg, 0);
    close(fd);
    if (r != (ssize_t)sizeof pg)
        return INT64_MIN;
    int64_t best = INT64_MIN;
    uint64_t bgen = 0;
    bool any = false;
    for (int i = 0; i < 2; i++) {
        uint64_t w[5]; /* magic, floor, generation, flags, hash */
        memcpy(w, pg + i * PAGE, sizeof w);
        if (memcmp(pg + i * PAGE, "TSDBCLK1", 8) != 0 || w[4] != xxh64(w, 32, 0))
            continue;
        if (!any || w[2] > bgen)
            best = (int64_t)w[1], bgen = w[2], any = true;
    }
    return best;
}

/* overwrites slot i of CLOCK: zeros, or a valid slot of version 2 */
static void spoil_slot(const char *dir, int i, bool other_version)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    uint8_t pg[PAGE] = {0};
    if (other_version) {
        uint64_t w[6]; /* a version 2 may lay its slot out otherwise: only the magic says which it is */
        memcpy(w, "TSDBCLK2", 8);
        w[1] = (uint64_t)T2, w[2] = 99, w[3] = 0, w[4] = 7;
        w[5] = xxh64(w, 40, 0);
        memcpy(pg, w, sizeof w);
    } else {
        memset(pg, 0x5a, 64);
    }
    int fd = open(p, O_WRONLY | O_CLOEXEC);
    CHECK(fd >= 0 && pwrite(fd, pg, PAGE, (off_t)i * PAGE) == PAGE);
    if (fd >= 0)
        close(fd);
}

/* CLOCK's bytes, whole (0 when it cannot be read) */
static size_t clock_bytes(const char *dir, uint8_t *buf, size_t cap)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    int fd = open(p, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return 0;
    ssize_t n = pread(fd, buf, cap, 0);
    close(fd);
    return n > 0 ? (size_t)n : 0;
}

/* how many of CLOCK's two slots are valid version-1 slots */
static int valid_slots(const char *dir)
{
    uint8_t pg[2 * PAGE];
    if (clock_bytes(dir, pg, sizeof pg) != sizeof pg)
        return 0;
    int n = 0;
    for (int i = 0; i < 2; i++) {
        uint64_t w[5];
        memcpy(w, pg + i * PAGE, sizeof w);
        n += memcmp(pg + i * PAGE, "TSDBCLK1", 8) == 0 && w[4] == xxh64(w, 32, 0);
    }
    return n;
}

/* writes n bytes back over CLOCK from its start */
static void put_clock(const char *dir, const uint8_t *buf, size_t n)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    int fd = open(p, O_WRONLY | O_CLOEXEC);
    CHECK(fd >= 0 && pwrite(fd, buf, n, 0) == (ssize_t)n);
    if (fd >= 0)
        close(fd);
}

/* flips the last byte of the first part file (its footer's hash): the open refuses the part as damage */
static bool flip_part(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return false;
    struct dirent *e;
    char p[PATH_MAX + 300];
    bool done = false;
    while (!done && (e = readdir(d)) != NULL) {
        size_t n = strlen(e->d_name);
        if (e->d_name[0] != 'p' || n < 6 || strcmp(e->d_name + n - 5, ".part") != 0)
            continue;
        snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
        int fd = open(p, O_RDWR | O_CLOEXEC);
        struct stat st;
        uint8_t b;
        if (fd >= 0 && fstat(fd, &st) == 0 && st.st_size > 0 && pread(fd, &b, 1, st.st_size - 1) == 1) {
            b ^= 0x40;
            done = pwrite(fd, &b, 1, st.st_size - 1) == 1;
        }
        if (fd >= 0)
            close(fd);
    }
    closedir(d);
    return done;
}

static int newest_slot(const char *dir)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    uint8_t pg[2 * PAGE] = {0};
    int fd = open(p, O_RDONLY | O_CLOEXEC);
    if (fd < 0 || pread(fd, pg, sizeof pg, 0) != (ssize_t)sizeof pg) {
        if (fd >= 0)
            close(fd);
        return 0;
    }
    close(fd);
    uint64_t g0, g1;
    memcpy(&g0, pg + 16, 8);
    memcpy(&g1, pg + PAGE + 16, 8);
    return g1 > g0 ? 1 : 0;
}

static void test_clean(void)
{
    char dir[PATH_MAX + 32];
    fresh("clean", dir, sizeof dir);
    tsdb *db;
    atomic_store(&g_now, T1);
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(fill(db) == 0);
    CHECK(visible(db) == 5);
    atomic_store(&g_now, T2);
    CHECK(visible(db) == 3);
    atomic_store(&g_now, T0); /* set back in the process: the floor holds */
    CHECK(visible(db) == 3);
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == T2 && "a clean close stores exactly the newest now");
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3 && "rows hidden before a clean restart stay hidden with the clock set back");
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == T2);
    CHECK(open_db(dir, true, &db) == 0);
    CHECK(visible(db) == 3 && "a read-only open takes the floor too");
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == T2 && "a read-only open writes nothing");
    /* an open refused for damage found after CLOCK was read (a part here) changes no file, CLOCK included: the
     * operator repairs the damage and the open works (test_damage's rule; the refused open's close wrote CLOCK) */
    {
        uint8_t was[2 * PAGE], now[2 * PAGE];
        size_t n = clock_bytes(dir, was, sizeof was);
        CHECK(n == sizeof was && flip_part(dir));
        atomic_store(&g_now, T2 + 3600 * 1000);
        int rc = open_db(dir, false, &db);
        CHECK(rc == TSDB_ERR_CORRUPT);
        if (rc == 0)
            tsdb_close(db);
        CHECK(clock_bytes(dir, now, sizeof now) == n && memcmp(was, now, n) == 0 &&
              "a refused open leaves CLOCK byte for byte");
        CHECK(flip_part(dir));
        atomic_store(&g_now, T2);
        CHECK(open_db(dir, false, &db) == 0);
        CHECK(tsdb_close(db) == 0);
        CHECK(clock_file(dir) == T2);
    }

    /* one bad slot (the newest): a torn store, the open goes on with the other */
    spoil_slot(dir, newest_slot(dir), false);
    CHECK(open_db(dir, false, &db) == 0 && "one bad slot is a torn store");
    CHECK(tsdb_close(db) == 0);
    /* a slot of another version is refused, never read as a torn slot or as a value: the other slot stays valid, so
     * an open that took the unknown slot for a torn one would go on with it */
    for (int k = 0; k < 2; k++) { /* each close stores one slot: after two, both are valid */
        CHECK(open_db(dir, false, &db) == 0);
        CHECK(tsdb_close(db) == 0);
    }
    CHECK(valid_slots(dir) == 2);
    for (int i = 0; i < 2; i++) {
        uint8_t was[2 * PAGE];
        size_t n = clock_bytes(dir, was, sizeof was);
        CHECK(n == sizeof was);
        spoil_slot(dir, i, true);
        int vrc = open_db(dir, false, &db);
        CHECK(vrc == TSDB_ERR_CORRUPT && "a slot of another version fails the open beside a valid one");
        if (vrc == 0)
            tsdb_close(db);
        put_clock(dir, was, n);
    }
    /* both bad: damage fails the open */
    spoil_slot(dir, 0, false);
    spoil_slot(dir, 1, false);
    int rc = open_db(dir, false, &db);
    CHECK(rc == TSDB_ERR_CORRUPT && "both slots bad fail the open");
    if (rc == 0)
        tsdb_close(db);
    CHECK(open_db(dir, true, &db) == TSDB_ERR_CORRUPT);
    /* no file (an older binary's database): the writer's open makes it */
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/CLOCK", dir);
    unlink(p);
    atomic_store(&g_now, T2 + DAY);
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(access(p, R_OK) == 0 && "the first open of a database without CLOCK makes it");
    CHECK(visible(db) == 2);
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == T2 + DAY);
    printf("  clean restarts, read-only opens, damage, no file\n");
}

static int run_child(const char *kind, const char *dir, const char *ack, bool shim, int warmup, int seed)
{
    pid_t pid = fork();
    if (pid == 0) {
        if (shim) {
            char asan[512], w[16], sd[16];
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0",
                     getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
            snprintf(w, sizeof w, "%d", warmup);
            snprintf(sd, sizeof sd, "%d", seed);
            setenv("LD_PRELOAD", SHIM, 1);
            setenv("CRASHFS_ROOT", dir, 1);
            setenv("CRASHFS_PROB", "1", 1);
            setenv("CRASHFS_WARMUP", w, 1);
            setenv("CRASHFS_AT_EXIT", "1", 1);
            if (seed > 0) { /* else the plain model: every unsynced write is lost for certain */
                setenv("CRASHFS_TEAR", "1", 1);
                setenv("CRASHFS_SEED", sd, 1);
            }
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0 && !getenv("RETCLOCK_VERBOSE")) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_retclock", "--child", kind, dir, ack, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static void child(const char *kind, const char *dir, const char *ack)
{
    tsdb *db;
    if (strcmp(kind, "jump") == 0)
        ret_clock_clamp_test = 1; /* the wall clock's rule, on the test clock */
    if (strcmp(kind, "power") == 0) { /* the prepared database, opened at T2: CLOCK made, stored, stored at close */
        g_flush_ms = 20;
        atomic_store(&g_now, T2);
        if (open_db(dir, false, &db) != 0)
            exit(2);
        if (visible(db) != 3)
            exit(4);
        goto power;
    }
    if (strcmp(kind, "instpower") == 0) {
        char snap[PATH_MAX + 32];
        snprintf(snap, sizeof snap, "%s/v0.snap", dir);
        struct snap_ident id;
        memset(&id, 0, sizeof id);
        memset(id.cluster_uuid, 0x33, sizeof id.cluster_uuid);
        memset(id.volume_uuid, 0x44, sizeof id.volume_uuid);
        id.node = 1;
        id.incarnation = 1;
        id.rid = 1;
        if (snap_install_ex(dir, 0, snap, &id, NULL, T2, CLK_F_LOG | CLK_F_TEST) != 0)
            exit(9);
        FILE *f = fopen(ack, "w");
        if (f)
            fclose(f);
        exit(0);
    }
    if (strcmp(kind, "reopen") == 0) { /* opened at RETCLOCK_NOW (the open's own tick ran), killed without a close */
        atomic_store(&g_now, getenv("RETCLOCK_NOW") ? strtoll(getenv("RETCLOCK_NOW"), NULL, 10) : T2);
        if (open_db(dir, false, &db) != 0)
            exit(2);
        _exit(visible(db) == 3 ? 0 : 4);
    }
    atomic_store(&g_now, T1);
    if (open_db(dir, false, &db) != 0)
        exit(2);
    if (fill(db) != 0 || visible(db) != 5)
        exit(3);
    if (strcmp(kind, "prep") == 0) { /* rows and retention, closed, and no CLOCK: an older binary's database */
        if (tsdb_close(db) != 0)
            exit(6);
        char p[PATH_MAX + 64];
        snprintf(p, sizeof p, "%s/CLOCK", dir);
        exit(unlink(p) == 0 ? 0 : 7);
    }
    if (strcmp(kind, "jump") == 0) { /* a flusher that stores nothing, the clock two days ahead, a query, a crash */
        atomic_store(&ret_clock_test_hold, 1);
        atomic_store(&g_now, T2);
        FILE *f = fopen(ack, "w");
        if (!f)
            exit(8);
        fprintf(f, "%ld\n", visible(db));
        fclose(f);
        _exit(0);
    }
    atomic_store(&g_now, T2);
    if (strcmp(kind, "idle") == 0) { /* no query reads T2: the flusher must read the clock itself, then killed */
        for (int i = 0; i < 60000 && clock_file(dir) < T2; i++)
            usleep(1000);
        if (clock_file(dir) < T2)
            exit(5);
        FILE *f = fopen(ack, "w");
        if (f)
            fclose(f);
        _exit(0);
    }
    if (visible(db) != 3)
        exit(4);
    if (strcmp(kind, "tick") == 0) { /* never closed: killed once the flusher stored the floor */
        for (int i = 0; i < 60000 && clock_file(dir) < T2; i++)
            usleep(1000);
        if (clock_file(dir) < T2)
            exit(5);
        FILE *f = fopen(ack, "w");
        if (f)
            fclose(f);
        _exit(0);
    }
power: /* let the flusher store at least once under the shim, then the close's store */
    for (int i = 0; i < 3000 && clock_file(dir) < T2; i++)
        usleep(1000);
    if (tsdb_close(db) != 0)
        exit(6);
    FILE *f = fopen(ack, "w"); /* outside the shim's root: the close returned, so the floor is durable */
    if (f)
        fclose(f);
    exit(0); /* exit, never _exit: the power loss at exit is the shim's destructor */
}

/* A writer that hands out no now for a while (idle, or writes only): CLOCK must still follow the clock, or the first
 * query after the pause hands out a now far past CLOCK, and a crash before the next flusher round loses it. */
static void test_idle(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32];
    fresh("idle", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/retclock-idle.ack", S);
    unlink(ack);
    int rc = run_child("idle", dir, ack, false, -1, 0);
    CHECK(rc == 0 && "an idle writer's flusher reads the clock and stores CLOCK ahead of it");
    int64_t f = clock_file(dir);
    CHECK(f >= T2 && f <= T2 + LEAD);
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3 && "the floor an idle writer's flusher stored holds after a crash");
    CHECK(tsdb_close(db) == 0);
}

static void test_tick(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32];
    fresh("tick", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/retclock-tick.ack", S);
    unlink(ack);
    CHECK(run_child("tick", dir, ack, false, -1, 0) == 0);
    CHECK(access(ack, R_OK) == 0);
    int64_t f = clock_file(dir);
    CHECK(f >= T2 && f <= T2 + LEAD && "the flusher keeps CLOCK at most the lead ahead");
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3 && "rows hidden before a crash stay hidden with the clock set back");
    CHECK(tsdb_close(db) == 0);
    printf("  a process that never closed: the flusher's floor holds\n");
}

/* A writer killed right after its open, again and again at one clock: each open loads the lead the last tick stored
 * as its floor, and a tick that put the lead on that floor stored another lead per crash, without bound (agy review). */
static void test_crashloop(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32];
    fresh("crashloop", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/retclock-crashloop.ack", S);
    unlink(ack);
    CHECK(run_child("tick", dir, ack, false, -1, 0) == 0);
    CHECK(clock_file(dir) <= T2 + LEAD);
    for (int i = 0; i < 5; i++) {
        /* each restart 6 s later, past half the lead: its open stores; the lead goes on the clock, never on the
         * floor loaded from CLOCK (which is the last lead): that would add a lead per crash */
        int64_t t = T2 + (i + 1) * 6000;
        char v[32];
        snprintf(v, sizeof v, "%lld", (long long)t);
        setenv("RETCLOCK_NOW", v, 1);
        CHECK(run_child("reopen", dir, ack, false, -1, 0) == 0);
        int64_t f = clock_file(dir);
        CHECK(f >= t && f <= t + LEAD && "a crash and restart adds no lead on the stored one");
    }
    unsetenv("RETCLOCK_NOW");
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3);
    CHECK(tsdb_close(db) == 0);
    printf("  crash loop: CLOCK stays within the lead of the clock\n");
}

/* The clock jumps ahead while the flusher stores nothing (a round slower than half the lead: a big flush, slow NFS).
 * Without the clamp a query hands out the new now, hides rows with it, and a crash before the next store brings them
 * back: CLOCK never held that now. With it the now waits for CLOCK and the rows stay visible until it is stored. */
static void test_jump(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32];
    fresh("jump", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/retclock-jump.ack", S);
    unlink(ack);
    CHECK(run_child("jump", dir, ack, false, -1, 0) == 0);
    long before = -1;
    FILE *f = fopen(ack, "r");
    if (f) {
        if (fscanf(f, "%ld", &before) != 1)
            before = -1;
        fclose(f);
    }
    CHECK(before == 5 && "a writer's now waits for CLOCK while the flusher stores nothing");
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    long after = visible(db);
    CHECK(before >= 0 && after <= before && "rows a query hid before a crash stay hidden although no store followed");
    CHECK(tsdb_close(db) == 0);
    atomic_store(&g_now, T1);
    printf("  a clock jump with the flusher held: now waits for CLOCK, nothing hidden comes back\n");
}

/* The flusher stores the next lead once the clock comes within half a lead of CLOCK: until then every now is
 * covered by what CLOCK holds. A tick that waited until the clock reached CLOCK would leave a window each lead. */
static void test_headroom(void)
{
    char dir[PATH_MAX + 32];
    fresh("headroom", dir, sizeof dir);
    g_flush_ms = 20;
    atomic_store(&g_now, T1);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(clock_file(dir) == T1 + LEAD && "the open stores the lead at once");
    int64_t t = T1 + LEAD / 2 + 1;
    atomic_store(&g_now, t);
    for (int i = 0; i < 5000 && clock_file(dir) < t + LEAD; i++)
        usleep(1000);
    CHECK(clock_file(dir) >= t + LEAD && "the next lead is stored within half a lead of CLOCK");
    CHECK(tsdb_close(db) == 0);
    g_flush_ms = 0;
    atomic_store(&g_now, T1);
    printf("  the flusher stores the next lead with half a lead of room left\n");
}

/* A CLOCK store that fails (a full copy-on-write pool: an overwrite in place needs space) does not stop the volume:
 * now waits at what CLOCK holds, queries and writes go on, and once a store succeeds now moves again. */
static void test_storefail(void)
{
    char dir[PATH_MAX + 32];
    fresh("storefail", dir, sizeof dir);
    g_flush_ms = 20;
    ret_clock_clamp_test = 1;
    atomic_store(&g_now, T1);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(fill(db) == 0);
    CHECK(visible(db) == 5);
    int f0 = atomic_load(&ret_clock_test_failed);
    atomic_store(&ret_clock_test_fail, 1);
    atomic_store(&g_now, T2);
    for (int i = 0; i < 5000 && atomic_load(&ret_clock_test_failed) == f0; i++)
        usleep(1000);
    CHECK(atomic_load(&ret_clock_test_failed) > f0 && "the flusher tried to store CLOCK");
    char msg[256] = "";
    CHECK(tsdb_failed(db, msg, sizeof msg) == 0 && "a failed CLOCK store does not stop the volume");
    CHECK(visible(db) == 5 && "now waits at what CLOCK holds while its stores fail");
    atomic_store(&ret_clock_test_fail, 0);
    for (int i = 0; i < 5000 && clock_file(dir) < T2; i++)
        usleep(1000);
    CHECK(clock_file(dir) >= T2 && "a later store succeeds");
    /* the file holds T2 before the store publishes clk_durable (after its fdatasync): wait for that, bounded */
    for (int i = 0; i < 5000 && visible(db) != 3; i++)
        usleep(1000);
    CHECK(visible(db) == 3 && "now moves on once CLOCK holds it");
    CHECK(tsdb_close(db) == 0);
    ret_clock_clamp_test = 0;
    g_flush_ms = 0;
    atomic_store(&g_now, T1);
    printf("  a failed CLOCK store: now waits, the volume goes on\n");
}

static void test_power(void)
{
    if (access(SHIM, R_OK) != 0) {
        failures += tr_crashfs_missing("power loss", SHIM);
        return;
    }
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32], tmpl[PATH_MAX + 32];
    snprintf(ack, sizeof ack, "%s/retclock-power.ack", S);
    fresh("template", tmpl, sizeof tmpl);
    CHECK(run_child("prep", tmpl, ack, false, -1, 0) == 0);
    int crashes = 0, finished = 0, acked = 0;
    for (int k = 0; k < 1500 && !finished; k++) {
        fresh("power", dir, sizeof dir);
        sh("rm -rf '%s' && cp -a '%s' '%s'", dir, tmpl, dir);
        unlink(ack);
        int code = run_child("power", dir, ack, true, k, k + 1);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0) {
            fprintf(stderr, "  step %d: child exit %d\n", k, code);
            break;
        }
        crashes += code == 99;
        finished = code == 0;
        bool a = access(ack, R_OK) == 0;
        acked += a;
        atomic_store(&g_now, T0);
        tsdb *db;
        int rc = open_db(dir, false, &db);
        CHECK(rc == 0 && "the database opens after a power loss at any step");
        if (rc != 0) {
            fprintf(stderr, "  step %d: open %d\n", k, rc);
            break;
        }
        long n = visible(db);
        if (a && n != 3)
            fprintf(stderr, "  step %d: %ld rows after an acknowledged close (CLOCK %" PRId64 ")\n", k, n,
                    clock_file(dir));
        CHECK(!a || n == 3);
        CHECK(tsdb_close(db) == 0);
    }
    CHECK(finished && crashes > 20 && acked >= 1);
    /* With CRASHFS_TEAR a rewritten sector keeps its new bytes half the time, so a store that was never synced can
     * survive the sweep's one acknowledged run by chance. Once more without it, the power lost only at the exit: every
     * byte the close did not make durable goes back, and the acknowledged floor must be on disk. */
    fresh("power", dir, sizeof dir);
    sh("rm -rf '%s' && cp -a '%s' '%s'", dir, tmpl, dir);
    unlink(ack);
    CHECK(run_child("power", dir, ack, true, 1000000, 0) == 0);
    CHECK(access(ack, R_OK) == 0);
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3 && "the floor a clean close acknowledged survives a power loss right after it");
    CHECK(tsdb_close(db) == 0);
    printf("  power lost at each of %d steps of an open that makes CLOCK, stores it and closes\n", crashes);
}

/* What a follower and an open on another time line take from CLOCK (test_lttb and test_settle found both). */
static void test_lines(void)
{
    char dir[PATH_MAX + 32];
    fresh("lines", dir, sizeof dir);
    tsdb *db, *f;
    /* A follower beside a live writer takes the now the writer used, never the lead it stored for its own restart.
     * W hides rows 0-6 (cutoff 97.5 days - 1 ms); W + the lead would hide row 7 too. */
    const int64_t W = 102 * DAY + DAY / 2 - 1;
    atomic_store(&g_now, T1);
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(fill(db) == 0);
    atomic_store(&g_now, W);
    CHECK(visible(db) == 3);
    for (int i = 0; i < 20000 && clock_file(dir) != W + LEAD; i++)
        usleep(1000); /* the flusher's next round stores W + the lead */
    CHECK(clock_file(dir) == W + LEAD);
    atomic_store(&g_now, T0); /* set back: only the floor of CLOCK keeps rows 0-6 hidden */
    g_follow = true;
    CHECK(open_db(dir, true, &f) == 0);
    g_follow = false;
    CHECK(visible(f) == 3 && "a follower takes the writer's now, not its lead (rows 0-6 hidden, row 7 not)");
    CHECK(tsdb_close(f) == 0);
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == W && "a clean close stores the exact now, with no lead");

    /* A test clock's time line and the wall clock's do not compare: neither takes the other's CLOCK. */
    fresh("lines2", dir, sizeof dir);
    g_wall = true;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(tsdb_close(db) == 0);
    g_wall = false;
    CHECK(clock_file(dir) > 1000 * DAY && "a wall clock open stores the wall clock");
    atomic_store(&g_now, T1);
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(fill(db) == 0);
    CHECK(visible(db) == 5 && "a test clock takes no CLOCK the wall clock stored");
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == T1);
    atomic_store(&g_now, 100000 * DAY); /* far past the wall clock */
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 0);
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == 100000 * DAY);
    g_wall = true;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(tsdb_close(db) == 0);
    g_wall = false;
    CHECK(clock_file(dir) < 100000 * DAY && "the wall clock takes no CLOCK a test clock stored");
    atomic_store(&g_now, T1);
    printf("  a follower takes the writer's now; a test clock and the wall clock keep to their own time lines\n");
}

/* RO/follower opens after a writer reopened with the clock stepped back (< lead) and crashed without closing:
 * the open's tick wrote v = (W - 3s) + 10s = W + 7s with CLK_F_LEAD, so v - lead = W - 3s < W, which would resurrect
 * row 6 (at 96.5d) without the slot's exact field (CLK_F_EXACT). Mutant: noexact. */
static void test_ro_exact(void)
{
    char dir[PATH_MAX + 32], ack[PATH_MAX + 32], now_s[32];
    fresh("roexact", dir, sizeof dir);
    snprintf(ack, sizeof ack, "%s/retclock-roexact.ack", S);
    const int64_t W = 101 * DAY + DAY / 2 + 1000; /* cutoff 96.5d + 1s: hides row 6 (96.5d), 3 rows visible */
    tsdb *db, *ro, *f;
    atomic_store(&g_now, T1);
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(fill(db) == 0);
    atomic_store(&g_now, W);
    CHECK(visible(db) == 3);
    CHECK(tsdb_close(db) == 0);
    CHECK(clock_file(dir) == W);

    /* Reopen writer in a child with clock stepped back 3 s (cutoff at W - 3s would be 96.5d - 2s -> 4 rows visible),
     * then crash (_exit) without closing. The open's tick wrote v = W + 7000 with CLK_F_LEAD and exact = W. */
    snprintf(now_s, sizeof now_s, "%" PRId64, W - 3000);
    setenv("RETCLOCK_NOW", now_s, 1);
    CHECK(run_child("reopen", dir, ack, false, 0, 0) == 0);
    unsetenv("RETCLOCK_NOW");
    CHECK(clock_file(dir) == W + 7000);

    /* Open read-only and follower after the writer crashed while CLOCK carries CLK_F_LEAD with v - lead = W - 3000 < exact = W. */
    atomic_store(&g_now, T0);
    CHECK(open_db(dir, true, &ro) == 0);
    CHECK(visible(ro) == 3 && "read-only open takes max(exact, floor - lead), keeping hidden rows hidden");
    CHECK(tsdb_close(ro) == 0);
    g_follow = true;
    CHECK(open_db(dir, true, &f) == 0);
    g_follow = false;
    CHECK(visible(f) == 3 && "follower takes max(exact, floor - lead), keeping hidden rows hidden");
    CHECK(tsdb_close(f) == 0);

    atomic_store(&g_now, T1);
    printf("  read-only and follower opens keep exact floor across clock step-back and crash with CLK_F_LEAD\n");
}

static int stub_jr_admit(void *ctx, eng *db, uint64_t fno, uint32_t span)
{
    (void)ctx, (void)db, (void)fno, (void)span;
    return 0;
}
static const struct jr_ops stub_jr = {.admit = stub_jr_admit};

/* Cluster failover (F4):
 * 1. A leader with eng_leader_clock emits MK_NOW carrying bound = max(floor, raw + margin) and clamps eng_now_ms to
 *    last committed MK_NOW (mutant: nofailoverclamp).
 * 2. Rapid failovers at a fixed clock do not accumulate margin on top of floor (mutant: failoverdrift), and a promoted
 *    replica opening its CLK_F_LOG CLOCK on a slower host keeps rows hidden before failover hidden. */
static void test_failover(void)
{
    /* Part 1: leader clamps eng_now_ms to committed MK_NOW bound until a newer MK_NOW commits. */
    char dir[PATH_MAX + 32];
    fresh("f4lead", dir, sizeof dir);
    const int64_t W0 = 101 * DAY + DAY / 2 - 5000; /* 5 s before row 6 (96.5d) expires */
    atomic_store(&g_now, T1);
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = test_clock;
    o.merge_threads = 0;
    o.flush_interval_ms = 20;
    eng *ld = NULL;
    CHECK(eng_open(dir, &o, &ld) == 0);
    uint32_t sid = 0;
    CHECK(eng_series(ld, "s", TSDB_FLOAT32, &sid) == 0);
    int64_t ts[10];
    float v[10];
    for (int i = 0; i < 10; i++)
        ts[i] = (90 + i) * DAY + DAY / 2, v[i] = (float)i;
    CHECK(eng_insert_series(ld, TSDB_FLOAT32, sid, ts, v, 10) == 0);
    CHECK(eng_set_retention(ld, sid, 5 * DAY) == 0);
    CHECK(eng_flush(ld) == 0);
    CHECK(eng_close(ld) == 0);
    {
        char mp[PATH_MAX + 64];
        snprintf(mp, sizeof mp, "%s/META", dir);
        int mfd = open(mp, O_RDWR | O_APPEND | O_CLOEXEC);
        CHECK(mfd >= 0 && write(mfd, "requires=replica\n", 17) == 17);
        if (mfd >= 0)
            close(mfd);
    }
    atomic_store(&g_now, W0);
    CHECK(eng_open(dir, &o, &ld) == 0);
    uint64_t dur0 = eng_wal_durable_fno(ld);
    CHECK(eng_leader_attach(ld, &stub_jr) == 0);
    eng_leader_commit(ld, dur0);
    eng_leader_clock(ld, 60000, 0); /* 60 s: only the initial MK_NOW fires on its own */
    for (int i = 0; i < 5000 && eng_wal_durable_fno(ld) == dur0; i++)
        usleep(1000);
    uint64_t dur1 = eng_wal_durable_fno(ld);
    CHECK(dur1 > dur0 && "leader appended initial MK_NOW");
    eng_leader_commit(ld, dur1);

    /* Clock jumps +6 s (past 101.5d by 1 s) while no new MK_NOW has committed: must clamp at W0 + margin. */
    atomic_store(&g_now, W0 + 6000);
    int64_t clamped = eng_now_ms(ld);
    CHECK(clamped <= W0 + RET_CLOCK_FAILOVER_MARGIN_MS && "leader clamps now to committed MK_NOW bound");

    /* Once a new MK_NOW commits, now advances to W0 + 6000. */
    CHECK(leader_now_marker(ld) == 0);
    eng_leader_commit(ld, eng_wal_durable_fno(ld));
    CHECK(eng_now_ms(ld) == W0 + 6000 && "leader now advances once newer MK_NOW commits");

    /* Part 2: rapid failovers at fixed clock W_fix do not drift MK_NOW past W_fix + margin (catches failoverdrift). */
    const int64_t W_fix = W0 + 6000;
    int64_t mval = eng_now_ms_for_marker(ld);
    for (int round = 0; round < 5; round++) {
        /* Simulate replica applying MK_NOW(mval), promoting to leader at fixed clock W_fix, and emitting next MK_NOW. */
        eng_leader_depose(ld);
        CHECK(eng_close(ld) == 0);
        int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        CHECK(dfd >= 0 && ret_clock_write_at(dfd, mval, CLK_F_LOG | CLK_F_TEST, true) == 0);
        if (dfd >= 0)
            close(dfd);
        atomic_store(&g_now, W_fix);
        CHECK(eng_open(dir, &o, &ld) == 0);
        CHECK(eng_leader_attach(ld, &stub_jr) == 0);
        eng_leader_commit(ld, eng_wal_durable_fno(ld));
        eng_leader_clock(ld, 60000, 0);
        mval = eng_now_ms_for_marker(ld);
    }
    CHECK(mval <= W_fix + RET_CLOCK_FAILOVER_MARGIN_MS && "rapid failovers add no margin on top of floor");
    eng_leader_depose(ld);
    CHECK(eng_close(ld) == 0);

    /* Promoted replica on a host whose clock is far behind (T0) takes committed MK_NOW bound and keeps rows hidden. */
    int dfd = open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(dfd >= 0 && ret_clock_write_at(dfd, W_fix, CLK_F_LOG | CLK_F_TEST, true) == 0);
    if (dfd >= 0)
        close(dfd);
    atomic_store(&g_now, T0);
    tsdb *db;
    CHECK(open_db(dir, false, &db) == 0);
    CHECK(visible(db) == 3 && "promoted replica keeps rows hidden when new leader clock is behind");
    CHECK(tsdb_close(db) == 0);
    atomic_store(&g_now, T1);
    printf("  cluster failover (F4): leader clamps to committed MK_NOW bound, zero drift across rapid failovers\n");
}

/* Backup cut carries CLOCK (F5), and snap_install_ex writes CLOCK durably before SNAPDONE under crashfs power loss. */
static void test_backup_clock(void)
{
    char dir[PATH_MAX + 32], cut_parent[PATH_MAX + 32];
    fresh("bkclk", dir, sizeof dir);
    snprintf(cut_parent, sizeof cut_parent, "%s/retclock-bkcut", S);
    sh("rm -rf '%s'; mkdir -p '%s'", cut_parent, cut_parent);

    atomic_store(&g_now, T1);
    tsdb_options o;
    tsdb_options_init(&o);
    o.clock_ms = test_clock;
    o.merge_threads = 0;
    eng *db = NULL;
    CHECK(eng_open(dir, &o, &db) == 0);
    uint32_t sid = 0;
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &sid) == 0);
    int64_t ts[10];
    float v[10];
    for (int i = 0; i < 10; i++)
        ts[i] = (90 + i) * DAY + DAY / 2, v[i] = (float)i;
    CHECK(eng_insert_series(db, TSDB_FLOAT32, sid, ts, v, 10) == 0);
    CHECK(eng_set_retention(db, sid, 5 * DAY) == 0);
    CHECK(eng_flush(db) == 0);
    atomic_store(&g_now, T2);
    CHECK(eng_now_ms(db) >= T2);

    struct bk_cut_info info;
    memset(&info, 0, sizeof info);
    CHECK(bk_cut(db, cut_parent, 1, &info) == 0);
    struct bk_cut_man man;
    CHECK(bk_cut_verify(info.path, &man) == 0);
    bool found_clk = false;
    for (size_t i = 0; i < man.nfiles; i++) {
        if (man.files[i].kind == BK_FILE_CLOCK && strcmp(man.files[i].name, "CLOCK") == 0)
            found_clk = true;
    }
    CHECK(found_clk && "backup cut manifest carries CLOCK");
    bk_cut_man_free(&man);

    int cfd = open(info.path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(cfd >= 0);
    if (cfd >= 0) {
        int64_t cf = INT64_MIN;
        uint64_t cfl = 0;
        bool cf_found = false;
        CHECK(ret_clock_read_at(cfd, &cf, &cfl, &cf_found) == 0 && cf_found && cf >= T2);
        close(cfd);
    }
    CHECK(bk_release(cut_parent, 1) == 0);
    CHECK(eng_close(db) == 0);

    /* Power-loss sweep of snap_install_ex() writing CLOCK before SNAPDONE (crashfs). */
    if (access(SHIM, R_OK) == 0) {
        char tmpl[PATH_MAX + 32], iroot[PATH_MAX + 32], ack[PATH_MAX + 32];
        snprintf(ack, sizeof ack, "%s/retclock-instpow.ack", S);
        fresh("insttmpl", tmpl, sizeof tmpl);
        /* Build a valid staged snapshot v0.snap from a minimal replicated volume. */
        {
            char ssrc[PATH_MAX + 64], sdst[PATH_MAX + 64];
            snprintf(ssrc, sizeof ssrc, "%s/src", tmpl);
            snprintf(sdst, sizeof sdst, "%s/v0.snap", tmpl);
            sh("mkdir -p '%s'", ssrc);
            eng *edb = NULL;
            CHECK(eng_open(ssrc, &o, &edb) == 0);
            uint32_t esid = 0;
            CHECK(eng_series(edb, "s", TSDB_FLOAT32, &esid) == 0);
            CHECK(eng_insert_series(edb, TSDB_FLOAT32, esid, ts, v, 10) == 0);
            CHECK(eng_flush(edb) == 0);
            CHECK(eng_close(edb) == 0);
            char mp[PATH_MAX + 80];
            snprintf(mp, sizeof mp, "%s/META", ssrc);
            int mfd = open(mp, O_RDWR | O_APPEND | O_CLOEXEC);
            static const char mlines[] = "requires=replica\nvolume=0\nvuuid=44444444444444444444444444444444\n"
                                         "cluster=33333333333333333333333333333333\n";
            CHECK(mfd >= 0 && write(mfd, mlines, sizeof mlines - 1) == (ssize_t)(sizeof mlines - 1));
            if (mfd >= 0)
                close(mfd);
            CHECK(eng_open(ssrc, &o, &edb) == 0);
            CHECK(eng_leader_attach(edb, &stub_jr) == 0);
            eng_leader_commit(edb, eng_wal_durable_fno(edb));
            struct snap_info si = {0};
            struct snap_epoch eh = {.epoch = 1, .first = 1};
            si.hist = &eh;
            si.nhist = 1;
            CHECK(snap_make(edb, "snap_clk", &si) == 0);
            sh("cp -a '%s/snap_clk' '%s'", ssrc, sdst);
            CHECK(snap_release(si.path) == 0);
            eng_leader_depose(edb);
            CHECK(eng_close(edb) == 0);
            sh("rm -rf '%s'", ssrc);
        }
        int crashes = 0, finished = 0, installed = 0;
        for (int k = 0; k < 200 && !finished; k++) {
            fresh("instpow", iroot, sizeof iroot);
            sh("cp -a '%s/v0.snap' '%s/v0.snap'", tmpl, iroot);
            unlink(ack);
            int code = run_child("instpower", iroot, ack, true, k, k + 1);
            CHECK(code == 99 || code == 0);
            if (code != 99 && code != 0)
                break;
            crashes += code == 99;
            finished = code == 0;
            CHECK(snap_leftovers(iroot, 0) == 0);
            char v0meta[PATH_MAX + 64], v0dir[PATH_MAX + 48];
            snprintf(v0dir, sizeof v0dir, "%s/v0", iroot);
            snprintf(v0meta, sizeof v0meta, "%s/META", v0dir);
            if (access(v0meta, R_OK) == 0) {
                installed++;
                int vfd = open(v0dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
                CHECK(vfd >= 0);
                if (vfd >= 0) {
                    int64_t cf = INT64_MIN;
                    uint64_t cfl = 0;
                    bool cf_found = false;
                    CHECK(ret_clock_read_at(vfd, &cf, &cfl, &cf_found) == 0 && cf_found && cf >= T2);
                    close(vfd);
                }
            } else {
                CHECK(access(ack, R_OK) != 0);
            }
        }
        CHECK(finished && crashes > 5 && installed >= 1);
        /* Plain model (no tear): CLOCK durability survives power cut right after exit. */
        fresh("instpow", iroot, sizeof iroot);
        sh("cp -a '%s/v0.snap' '%s/v0.snap'", tmpl, iroot);
        unlink(ack);
        CHECK(run_child("instpower", iroot, ack, true, 1000000, 0) == 0);
        CHECK(snap_leftovers(iroot, 0) == 0);
        char v0dir[PATH_MAX + 48];
        snprintf(v0dir, sizeof v0dir, "%s/v0", iroot);
        int vfd = open(v0dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        CHECK(vfd >= 0);
        if (vfd >= 0) {
            int64_t cf = INT64_MIN;
            uint64_t cfl = 0;
            bool cf_found = false;
            CHECK(ret_clock_read_at(vfd, &cf, &cfl, &cf_found) == 0 && cf_found && cf >= T2);
            close(vfd);
        }
        printf("  backup cut + snap_install_ex CLOCK power sweep (%d cuts, %d installed): CLOCK durable\n", crashes,
               installed);
    } else {
        printf("  backup cut (F5): carries CLOCK at >= T2 and verifies cleanly\n");
    }
    atomic_store(&g_now, T1);
}

static int mutant_of(const char *m)
{
    static const struct {
        const char *name;
        int mut;
    } t[] = {{"noload", MUT_CLOCK_NOLOAD},
             {"nosync", MUT_CLOCK_NOSYNC},
             {"lower", MUT_CLOCK_LOWER},
             {"noclamp", MUT_CLOCK_NOCLAMP},
             {"leadonfloor", MUT_CLOCK_LEADONFLOOR},
             {"noheadroom", MUT_CLOCK_NOHEADROOM},
             {"fatal", MUT_CLOCK_FATAL},
             {"noexact", MUT_CLOCK_NOEXACT},
             {"nofailoverclamp", MUT_CLOCK_NOFAILOVERCLAMP},
             {"failoverdrift", MUT_CLOCK_FAILOVERDRIFT}};
    for (size_t i = 0; i < sizeof t / sizeof t[0]; i++)
        if (strcmp(m, t[i].name) == 0)
            return t[i].mut;
    return MUT_NONE;
}

int main(int argc, char **argv)
{
    if (argc >= 5 && strcmp(argv[1], "--child") == 0) {
        const char *m = getenv("TSDB_RETCLOCK_MUTANT");
        if (m)
            eng_test_mutant = mutant_of(m);
        child(argv[2], argv[3], argv[4]);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    th_watchdog("test_retclock", 1200);
    const char *scratch = "/tmp", *mutant = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc)
            mutant = argv[++i];
        else
            scratch = argv[i];
    }
    snprintf(S, sizeof S, "%s/test_retclock.%d", scratch, (int)getpid());
    sh("rm -rf '%s'; mkdir -p '%s'", S, S);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    if (mutant) {
        eng_test_mutant = mutant_of(mutant);
        if (eng_test_mutant == MUT_NONE) {
            fprintf(stderr, "unknown mutant %s\n", mutant);
            return 2;
        }
        setenv("TSDB_RETCLOCK_MUTANT", mutant, 1);
    }
    printf("test_retclock%s%s\n", mutant ? " --mutant " : "", mutant ? mutant : "");
    test_clean();
    test_tick();
    test_idle();
    test_lines();
    test_ro_exact();
    test_failover();
    test_backup_clock();
    test_crashloop();
    test_jump();
    test_headroom();
    test_storefail();
    test_power();
    if (failures == 0)
        sh("rm -rf '%s'", S);
    if (failures)
        printf("test_retclock: %d FAILED\n", failures);
    else
        printf("test_retclock: all passed%s\n", tr_skips());
    return failures ? 1 : 0;
}
