/* SPDX-License-Identifier: AGPL-3.0-only */
/* test_busguard: a read error under a part's mapping fails one call, not the process (src/busguard.h).
 *
 * A part file truncated under its live mapping makes every page past the new end raise SIGBUS (BUS_ADRERR), the
 * deterministic stand-in for a bad sector or an NFS file failing under the mapping. Each case runs in a child of its
 * own, so a fault the guard does not catch is a FAIL line naming the case, never a dead test.
 *
 *   unit     the guard alone: a guarded copy returns TSDB_ERR_IO, marks the part, leaves nothing armed; nested
 *            guards; an unguarded fault, a fault outside the guarded mapping and a sent SIGBUS still end the process
 *            by SIGBUS; a handler installed before is chained to
 *   engine   two days of rows, a part of day 1 truncated: a query of day 1 is TSDB_ERR_IO and the part is marked;
 *            day 2, a second engine and the statistics go on; a merge over the part fails without failing the
 *            engine; the engine closes. Each mode makes another reader the first to meet the fault:
 *              0 a query (pin_index off), 1 a query (pin_index on), 2 a merge (pin_index on: past the index check),
 *              3 a bounded QUERY_LATEST, 4 a delete, 5 a merge's verbatim copy of a merged part's granule (the file is
 *              cut by the IX_COPY hook, after the merge's index check), 6 the merge thread's retention pass after a
 *              limit change, the first to read the cut index (the marked part is never dropped, the expired day 2 is), 7 the statistics sweeper's
 *              residency sample, the first to read the cut index (stats = 1, a tenant), 8 tsdb_series_stats (sscx_run): the part's series answer
 *              TSDB_ERR_IO, a series of day 2 only answers
 *
 * Mutants (--mutant): noguard (bg_run calls fn bare), leavearmed (the frame stays after a return), nomark (the jump
 * does not mark the part), nofp (the caller's floating-point modes are not put back after a jump).
 *
 * ./test_busguard [--mutant NAME] [DIR] */
#include "internal.h"
#include "busguard.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <fenv.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

/* AddressSanitizer keeps SIGBUS for itself by default and then ignores the program's sigaction */
const char *__asan_default_options(void);
const char *__asan_default_options(void) { return "handle_sigbus=0:allow_user_segv_handler=1"; }

static int failures;
static char base[PATH_MAX / 2];

#define CHECK(cond, ...)                                                                                               \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            fprintf(stderr, "FAIL %s:%d: %s: ", __FILE__, __LINE__, #cond);                                            \
            fprintf(stderr, __VA_ARGS__);                                                                              \
            fputc('\n', stderr);                                                                                       \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static void rm_rf(const char *path)
{
    struct stat st;
    if (lstat(path, &st) != 0)
        return;
    if (S_ISDIR(st.st_mode)) {
        DIR *d = opendir(path);
        struct dirent *e;
        while (d && (e = readdir(d)) != NULL) {
            if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0)
                continue;
            char sub[PATH_MAX];
            snprintf(sub, sizeof sub, "%s/%s", path, e->d_name);
            rm_rf(sub);
        }
        if (d)
            closedir(d);
        rmdir(path);
    } else {
        unlink(path);
    }
}

/* Runs fn in a child; returns its wait status. */
static int in_child(void (*fn)(void *), void *arg)
{
    fflush(NULL);
    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        exit(2);
    }
    if (pid == 0) {
        failures = 0; /* the child's exit status says what the child found, not what the parent had counted */
        fn(arg);
        fflush(NULL);
        _exit(failures ? 1 : 0);
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
        ;
    return st;
}

static bool died_of_bus(int st) { return WIFSIGNALED(st) && WTERMSIG(st) == SIGBUS; }
static bool exited_ok(int st) { return WIFEXITED(st) && WEXITSTATUS(st) == 0; }

/* ------------------------------------------------------------------ unit: the guard on a bare mapping */

typedef struct fake {
    part *p;
    int fd;
} fake;

/* A "part" of 4 pages whose file is then cut to one page: pages 1-3 raise SIGBUS. */
static fake fake_part(const char *name)
{
    fake f = {calloc(1, sizeof(part)), -1};
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/%s", base, name);
    long pg = sysconf(_SC_PAGESIZE);
    f.fd = open(path, O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (!f.p || f.fd < 0 || ftruncate(f.fd, 4 * pg) != 0) {
        perror("fake part");
        exit(2);
    }
    void *m = mmap(NULL, (size_t)(4 * pg), PROT_READ, MAP_SHARED, f.fd, 0);
    if (m == MAP_FAILED) {
        perror("mmap");
        exit(2);
    }
    f.p->map = m;
    f.p->map_len = (size_t)(4 * pg);
    snprintf(f.p->name, sizeof f.p->name, "%s", name);
    if (ftruncate(f.fd, pg) != 0) {
        perror("ftruncate");
        exit(2);
    }
    return f;
}

static int read_fault(void *arg) /* reads page 2 of a fake part */
{
    const part *p = arg;
    volatile uint8_t x = p->map[2 * (size_t)sysconf(_SC_PAGESIZE)];
    (void)x;
    return 0;
}

typedef struct nest_arg {
    const part *inner;
    int inner_rc;
} nest_arg;

static int nest_g(void *arg)
{
    nest_arg *a = arg;
    uint8_t buf[16];
    a->inner_rc = bg_copy(a->inner, "unit inner", buf, a->inner->map + 2 * (size_t)sysconf(_SC_PAGESIZE), sizeof buf);
    return bg_armed() ? 7 : -7; /* the outer frame is back once the inner one jumped */
}

static void unit_guarded(void *arg)
{
    (void)arg;
    CHECK(tsdb_sigbus_guard_install() == 0 && bg_installed(), "install");
    fake a = fake_part("unit-a"), b = fake_part("unit-b");
    uint8_t buf[64];
    uint64_t f0 = bg_faults();
    CHECK(bg_copy(a.p, "unit", buf, a.p->map, sizeof buf) == 0, "a read of the page that is left works");
    CHECK(!bg_armed(), "BG ARMED: the guard stayed armed after a call that returned");
    /* the caller's rounding mode survives the jump (the kernel starts the handler with the default one) */
    CHECK(fesetround(FE_UPWARD) == 0, "fesetround");
    int rc = bg_copy(a.p, "unit", buf, a.p->map + 3 * (size_t)sysconf(_SC_PAGESIZE), sizeof buf);
    int mode = fegetround();
    fesetround(FE_TONEAREST);
    CHECK(rc == TSDB_ERR_IO, "GUARD MISSED: a guarded read of a cut page: %d, want TSDB_ERR_IO", rc);
    CHECK(mode == FE_UPWARD, "FP MODE LOST: the rounding mode after a caught fault is %#x, want FE_UPWARD", mode);
    CHECK(atomic_load(&a.p->faulted) && !atomic_load(&a.p->fault_counted), "the fault is marked, not yet counted");
    CHECK(atomic_load(&a.p->damaged), "NOT MARKED: the part is not marked damaged after its fault");
    CHECK(bg_faults() == f0 + 1, "faults %llu, want %llu", (unsigned long long)bg_faults(),
          (unsigned long long)f0 + 1);
    CHECK(!bg_armed(), "BG ARMED: armed after the jump");
    /* a second fault in the same thread: nothing stayed blocked (SA_NODEFER, sigsetjmp without the mask) */
    CHECK(bg_run(b.p, "unit", read_fault, b.p) == TSDB_ERR_IO, "a second fault in one thread");
    /* nested: the inner guard catches its fault, the outer call goes on */
    nest_arg na = {a.p, 0};
    fake c = fake_part("unit-c");
    rc = bg_run(c.p, "unit outer", nest_g, &na);
    CHECK(na.inner_rc == TSDB_ERR_IO && rc == 7, "nested: inner %d outer %d", na.inner_rc, rc);
    CHECK(!atomic_load(&c.p->damaged), "the outer part was not read and must not be marked");
}

static void unit_unguarded(void *arg) /* a fault outside any guard: the process dies of SIGBUS as before */
{
    (void)arg;
    if (tsdb_sigbus_guard_install() != 0)
        _exit(3);
    fake a = fake_part("unit-u");
    uint8_t buf[8];
    if (bg_copy(a.p, "unit", buf, a.p->map, sizeof buf) != 0) /* a guarded call that returns normally first */
        _exit(4);
    read_fault(a.p);
    _exit(5); /* not reached unless the fault was swallowed (a frame left armed jumps into a dead stack) */
}

static int read_other(void *arg) /* a guard for one part, a fault in another's mapping */
{
    const part *other = arg;
    return read_fault((void *)other);
}

static void unit_outside(void *arg)
{
    (void)arg;
    if (tsdb_sigbus_guard_install() != 0)
        _exit(3);
    fake a = fake_part("unit-o1"), b = fake_part("unit-o2");
    bg_run(a.p, "unit", read_other, b.p);
    _exit(5);
}

static void unit_sent(void *arg) /* a SIGBUS sent by kill: not a fault, never a jump */
{
    (void)arg;
    if (tsdb_sigbus_guard_install() != 0)
        _exit(3);
    raise(SIGBUS);
    _exit(5);
}

static void old_handler(int sig, siginfo_t *si, void *uc)
{
    (void)sig;
    (void)uc;
    _exit(TSDB_BUS_IS_ADRERR(si->si_code) ? 42 : 43);
}

static void unit_chain(void *arg) /* the handler that was there before gets what is not ours */
{
    (void)arg;
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_sigaction = old_handler;
    sa.sa_flags = SA_SIGINFO;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGBUS, &sa, NULL);
    if (tsdb_sigbus_guard_install() != 0)
        _exit(3);
    fake a = fake_part("unit-ch");
    uint8_t buf[8];
    if (bg_copy(a.p, "unit", buf, a.p->map + 2 * (size_t)sysconf(_SC_PAGESIZE), sizeof buf) != TSDB_ERR_IO)
        _exit(4); /* guarded: ours */
    read_fault(a.p); /* unguarded: the old handler's */
    _exit(5);
}

static void test_unit(void)
{
    int st = in_child(unit_guarded, NULL);
    CHECK(exited_ok(st), "unit guarded: status %#x%s", st,
          WIFSIGNALED(st) ? " (GUARD MISSED: killed by a signal)" : " (a check in the child failed)");
    st = in_child(unit_unguarded, NULL);
    CHECK(died_of_bus(st), "BG ARMED or swallowed: an unguarded fault after a guarded call: status %#x, want SIGBUS",
          st);
    st = in_child(unit_outside, NULL);
    CHECK(died_of_bus(st), "a fault outside the guarded mapping: status %#x, want SIGBUS", st);
    st = in_child(unit_sent, NULL);
    CHECK(died_of_bus(st), "a sent SIGBUS: status %#x, want SIGBUS", st);
    st = in_child(unit_chain, NULL);
    CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 42, "chained: status %#x, want exit 42 from the old handler", st);
}

/* ------------------------------------------------------------------ engine */

#define DAY_MS 86400000LL
#define T1 (100 * DAY_MS)
#define T2 (101 * DAY_MS)

static int write_rows(eng *db, uint32_t sid, int64_t t0, int n, uint32_t seed)
{
    int64_t *ts = malloc((size_t)n * sizeof *ts);
    float *v = malloc((size_t)n * sizeof *v);
    if (!ts || !v)
        return TSDB_ERR_NOMEM;
    for (int i = 0; i < n; i++) {
        seed = seed * 1664525u + 1013904223u;
        ts[i] = t0 + (int64_t)i * 1000;
        v[i] = (float)(seed >> 8) / 7.0f; /* noise: the part is many pages, not one */
    }
    int rc = eng_insert_series(db, TSDB_FLOAT32, sid, ts, v, (size_t)n);
    free(ts);
    free(v);
    return rc;
}

static int count_fn(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    (void)ts;
    (void)v;
    *(size_t *)ctx += n;
    return 0;
}

static int count_rows(eng *db, uint32_t sid, int64_t a, int64_t b, size_t *n)
{
    *n = 0;
    return eng_query_raw_ex(db, sid, a, b, false, 0, count_fn, n);
}

static const char *const tenant_list[] = {"a."};

static eng *open_db(const char *dir, bool pin, int mode)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.granule_rows = 256;
    o.merge_threads = 0;
    o.fsync = 0;
    o.pin_index = pin;
    if (mode == 6) { /* a merge thread for the retention pass, which merges nothing else (one part a partition) */
        o.merge_threads = 1;
        o.merge_idle_s = -1;
    }
    if (mode == 7) { /* the sweeper from the open, its residency samples every second, a tenant */
        o.stats = 1;
        o.stats_resident_s = 1;
        o.tenants = tenant_list;
        o.ntenants = 1;
    }
    eng *db = NULL;
    rm_rf(dir);
    if (mkdir(dir, 0755) != 0 || eng_open(dir, &o, &db) != 0) {
        fprintf(stderr, "open %s\n", dir);
        exit(2);
    }
    return db;
}

/* mode 5: truncates the merged part when the merge is about to copy a granule of it verbatim */
static const part *_Atomic hook_part;
static char hook_path[PATH_MAX];
static atomic_int hook_fired;

static void copy_hook(const part *p, uint32_t i, int at)
{
    (void)i;
    if (at == IX_COPY && p == atomic_load(&hook_part) && !atomic_exchange(&hook_fired, 1) &&
        truncate(hook_path, sysconf(_SC_PAGESIZE)) != 0)
        fprintf(stderr, "truncate %s: %s\n", hook_path, strerror(errno));
}

/* the part is marked and the site that marked it is known: part_mark_fault sets damaged before it names the site, so a
 * poll that stopped at damaged alone could read no site yet */
static bool marked_by_site(const part *p)
{
    if (!atomic_load(&p->damaged))
        return false;
#ifdef TSDB_TEST_HOOKS
    return atomic_load(&bg_test_last_what) != NULL;
#else
    return true;
#endif
}

static bool part_listed(eng *db, const part *p)
{
    pthread_mutex_lock(&db->lock);
    bool in = false;
    for (size_t i = 0; i < db->nparts; i++)
        in |= db->parts[i] == p;
    pthread_mutex_unlock(&db->lock);
    return in;
}

static size_t day_parts(eng *db, int64_t lo, int64_t hi)
{
    pthread_mutex_lock(&db->lock);
    size_t k = 0;
    for (size_t i = 0; i < db->nparts; i++)
        k += db->parts[i]->min_ts >= lo && db->parts[i]->max_ts < hi;
    pthread_mutex_unlock(&db->lock);
    return k;
}

/* the modes: see the file's header (0, 3 to 8 without pin_index: each reader's own first read of the index) */
static void engine_case(void *arg)
{
    int mode = (int)(intptr_t)arg;
    bool pin = mode == 1 || mode == 2;
    if (tsdb_sigbus_guard_install() != 0)
        _exit(3);
    char da[PATH_MAX / 2 + 32], dbb[PATH_MAX / 2 + 32];
    snprintf(da, sizeof da, "%s/eng-a-%d", base, mode);
    snprintf(dbb, sizeof dbb, "%s/eng-b-%d", base, mode);
    eng *a = open_db(da, pin, mode), *b = open_db(dbb, pin, mode);
    uint32_t s0 = 0, s1 = 0, s2 = 0, sb = 0;
    CHECK(eng_series(a, "a.s0", TSDB_FLOAT32, &s0) == 0 && eng_series(a, "a.s1", TSDB_FLOAT32, &s1) == 0 &&
              eng_series(a, "a.s2", TSDB_FLOAT32, &s2) == 0 && eng_series(b, "b.s", TSDB_FLOAT32, &sb) == 0,
          "series");
    const int N = 20000;
    /* day 1: two parts (a merge has a pair to take; mode 6: one, so its merge thread merges nothing), day 2: one
     * (s2 only there); engine b: one */
    CHECK(write_rows(a, s0, T1, N, 1) == 0 && write_rows(a, s1, T1, N, 2) == 0 && (mode == 6 || mt_flush(a) == 0),
          "day 1 a");
    CHECK(write_rows(a, s0, T1 + (int64_t)N * 1000, N, 3) == 0 && mt_flush(a) == 0, "day 1 b");
    CHECK(write_rows(a, s0, T2, N, 4) == 0 && write_rows(a, s1, T2, N, 5) == 0 && write_rows(a, s2, T2, N, 9) == 0 &&
              mt_flush(a) == 0,
          "day 2");
    CHECK(write_rows(b, sb, T1, N, 6) == 0 && mt_flush(b) == 0, "engine b");
    if (mode == 5) { /* day 1 merged into one part (level 1), then a later part of s1 for the next merge to add */
        CHECK(eng_optimize(a) == 0, "first merge");
        CHECK(write_rows(a, s1, T1 + 2 * (int64_t)N * 1000, 300, 7) == 0 && mt_flush(a) == 0, "day 1 c");
    }

    /* the biggest part of day 1 (mode 5: the merged one), truncated to its first page under the live mapping */
    pthread_mutex_lock(&a->lock);
    part *p = NULL;
    for (size_t i = 0; i < a->nparts; i++)
        if (a->parts[i]->max_ts < T2 && (!p || a->parts[i]->map_len > p->map_len))
            p = a->parts[i];
    pthread_mutex_unlock(&a->lock);
    CHECK(p && p->map_len > 4 * (size_t)sysconf(_SC_PAGESIZE), "a day-1 part of several pages");
    if (!p)
        return;
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/%s", da, p->name);
    uint64_t f0 = bg_faults();
    size_t n = 0;
    int rc;
    if (mode == 5) { /* the merge reads the index whole first (its check), then the hook cuts the file */
        CHECK(p->level > 0, "mode 5: the day-1 part is not a merged one (level %d)", (int)p->level);
        snprintf(hook_path, sizeof hook_path, "%s", path);
        atomic_store(&hook_part, p);
        atomic_store(&index_reload_hook, copy_hook);
        rc = eng_optimize(a);
        atomic_store(&index_reload_hook, NULL);
        CHECK(atomic_load(&hook_fired), "mode 5: the merge copied no granule of %s verbatim", p->name);
        CHECK(rc == TSDB_ERR_IO, "GUARD MISSED: a merge's copy from the cut part: %d (%s), want TSDB_ERR_IO", rc,
              tsdb_strerror(rc));
        CHECK(eng_check(a) == 0, "the merge's copy failed the engine: %d", eng_check(a));
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the merge's copy did not mark %s", p->name);
        CHECK(!bg_armed(), "BG ARMED after the merge's copy");
        printf("  merge copy first: %d (%s)\n", rc, tsdb_strerror(rc));
    } else {
        if (mode == 7) /* the sweeper's first walk of every part is done: what reads the cut index next is a sample */
            CHECK(stats_settle(a, 30000) == 0, "mode 7: the statistics sweeper did not settle");
        CHECK(truncate(path, sysconf(_SC_PAGESIZE)) == 0, "truncate %s: %s", path, strerror(errno));
    }
    if (mode == 8) { /* the first read: the part's series answer IO, s2 (day 2 only) is counted */
        tsdb_series_stat out[3];
        uint32_t ids[3] = {s0, s1, s2};
        uint64_t probes = 0;
        sscx *x = sscx_open(a);
        CHECK(x != NULL, "sscx_open");
        if (x) {
            sscx_run(x, ids, 3, out, &probes, true);
            sscx_close(x);
            CHECK(out[0].status == TSDB_ERR_IO && out[1].status == TSDB_ERR_IO && out[2].status == TSDB_ERR_IO,
                  "GUARD MISSED: series stats of a call that met the fault: %d %d %d, want TSDB_ERR_IO",
                  out[0].status, out[1].status, out[2].status);
        }
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the series stats did not mark %s", p->name);
        CHECK(!bg_armed(), "BG ARMED after the series stats");
        /* the next call leaves the marked part out: s2 (day 2 only) is counted whole */
        x = sscx_open(a);
        CHECK(x != NULL, "sscx_open");
        if (x) {
            sscx_run(x, &s2, 1, &out[2], &probes, true);
            sscx_close(x);
        }
        CHECK(out[2].status == 0 && out[2].rows == (uint64_t)N, "series stats of s2 after the fault: status %d rows %llu",
              out[2].status, (unsigned long long)out[2].rows);
        printf("  series stats first: %d %d %d, then s2 %d\n", out[0].status, out[1].status, TSDB_ERR_IO, out[2].status);
    }
    if (mode == 7) { /* the sweeper's residency sample (every second) is the first to read the cut index */
        for (int i = 0; i < 100 && !marked_by_site(p); i++)
            usleep(100 * 1000);
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the residency sampler did not mark %s in 10 s",
              p->name);
#ifdef TSDB_TEST_HOOKS
        const char *by = atomic_load(&bg_test_last_what);
        CHECK(by && !strcmp(by, "residency sample"), "mode 7: the part was marked by %s, not by the residency sample",
              by ? by : "?");
#endif
        CHECK(eng_check(a) == 0, "the residency sample failed the engine: %d", eng_check(a));
        printf("  residency sample first: marked\n");
        sleep(2); /* two more rounds of the sweeper over the marked part */
    }
    if (mode == 2) {
        rc = eng_optimize(a);
        CHECK(eng_check(a) == 0, "the merge over a truncated part failed the engine: %d", eng_check(a));
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the merge's fault did not mark %s", p->name);
        printf("  merge first: %d (%s)\n", rc, tsdb_strerror(rc));
    }
    if (mode == 3) { /* ends below the series' latest row: the table cannot answer, the parts are searched */
        latest_row lr;
        rc = eng_latest(a, &s1, 1, NULL, T1 + 10 * 1000, false, &lr);
        CHECK(rc == TSDB_ERR_IO, "GUARD MISSED: QUERY_LATEST over the truncated part: %d (%s), want TSDB_ERR_IO", rc,
              tsdb_strerror(rc));
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the latest search did not mark %s", p->name);
        CHECK(!bg_armed(), "BG ARMED after the latest search");
        printf("  latest first: %d (%s)\n", rc, tsdb_strerror(rc));
    }
    if (mode == 4) {
        rc = eng_delete_range(a, s1, T1, T1 + 10 * 1000);
        CHECK(rc == TSDB_ERR_IO, "GUARD MISSED: a delete over the truncated part: %d (%s), want TSDB_ERR_IO", rc,
              tsdb_strerror(rc));
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the delete did not mark %s", p->name);
        CHECK(eng_check(a) == 0, "the delete over a truncated part failed the engine: %d", eng_check(a));
        CHECK(!bg_armed(), "BG ARMED after the delete");
        printf("  delete first: %d (%s)\n", rc, tsdb_strerror(rc));
    }
    if (mode == 6) { /* every limit changes: the retention pass is the first to read the cut index */
        CHECK(eng_set_retention_all(a, DAY_MS) == 0, "retention");
        for (int i = 0; i < 300 && (day_parts(a, T2, T2 + DAY_MS) || !marked_by_site(p)); i++)
            usleep(100 * 1000);
        CHECK(atomic_load(&p->damaged) && bg_faults() > f0, "NOT MARKED: the retention pass did not mark %s in 30 s",
              p->name);
#ifdef TSDB_TEST_HOOKS
        const char *by = atomic_load(&bg_test_last_what);
        CHECK(by && !strcmp(by, "retention index"), "mode 6: the part was marked by %s, not by the retention pass",
              by ? by : "?");
#endif
        CHECK(day_parts(a, T2, T2 + DAY_MS) == 0, "mode 6: day 2 (expired) was not dropped in 30 s");
        CHECK(part_listed(a, p), "mode 6: the marked part was dropped");
        CHECK(eng_check(a) == 0, "the retention pass failed the engine: %d", eng_check(a));
        CHECK(!bg_armed(), "BG ARMED after the retention pass");
        rc = count_rows(b, sb, T1, T2, &n);
        CHECK(rc == 0 && n == (size_t)N, "the other engine: rc %d rows %zu", rc, n);
        printf("  retention pass first: marked, day 2 dropped, the marked part kept\n");
        eng_close(a);
        eng_close(b);
        return;
    }
    rc = count_rows(a, s0, T1, T2, &n);
    CHECK(rc == TSDB_ERR_IO, "GUARD MISSED: a query of the truncated part: %d (%s), want TSDB_ERR_IO", rc,
          tsdb_strerror(rc));
    CHECK(atomic_load(&p->damaged), "NOT MARKED: part %s not marked damaged", p->name);
    CHECK(bg_faults() > f0, "no fault counted");
    CHECK(!bg_armed(), "BG ARMED after the query");
    tsdb_stats st;
    CHECK(eng_get_stats(a, &st) == 0 && st.broken_parts == 1, "NOT COUNTED: broken_parts %llu after the fault, want 1",
          (unsigned long long)st.broken_parts);
    rc = count_rows(a, s1, T1, T2, &n);
    CHECK(rc == TSDB_ERR_IO, "the other series of the part, day 1: %d, want TSDB_ERR_IO (its rows are in it)", rc);
    rc = count_rows(a, s0, T2, T2 + DAY_MS, &n);
    CHECK(rc == 0 && n == (size_t)N, "day 2: rc %d rows %zu, want %d", rc, n, N);
    rc = count_rows(a, s1, T2, T2 + DAY_MS, &n);
    CHECK(rc == 0 && n == (size_t)N, "day 2, the other series: rc %d rows %zu", rc, n);
    rc = count_rows(b, sb, T1, T2, &n);
    CHECK(rc == 0 && n == (size_t)N, "the other engine: rc %d rows %zu", rc, n);

    /* a merge over the part: it fails, the engine does not */
    rc = eng_optimize(a);
    CHECK(eng_check(a) == 0, "the merge over a truncated part failed the engine: %d", eng_check(a));
    printf("  pin_index=%d: query TSDB_ERR_IO, merge %d (%s), engine ok\n", pin, rc, tsdb_strerror(rc));
    rc = count_rows(a, s0, T2, T2 + DAY_MS, &n);
    CHECK(rc == 0 && n == (size_t)N, "day 2 after the merge: rc %d rows %zu", rc, n);
    CHECK(eng_get_stats(a, &st) == 0 && st.broken_parts == 1, "broken_parts %llu at the end, want 1 (counted once)",
          (unsigned long long)st.broken_parts);
    CHECK(!bg_armed(), "BG ARMED at the end");
    eng_close(a);
    eng_close(b);
}

static void test_engine(int mode)
{
    int st = in_child(engine_case, (void *)(intptr_t)mode);
    CHECK(exited_ok(st), "engine mode %d: status %#x%s", mode, st,
          WIFSIGNALED(st) ? " (GUARD MISSED: killed by a signal)" : "");
}

int main(int argc, char **argv)
{
    int ai = 1;
    if (ai + 1 < argc && strcmp(argv[ai], "--mutant") == 0) {
#ifdef TSDB_TEST_HOOKS
        const char *m = argv[ai + 1];
        bg_test_mutant = !strcmp(m, "noguard")      ? BG_MUT_NOGUARD
                         : !strcmp(m, "leavearmed") ? BG_MUT_LEAVEARMED
                         : !strcmp(m, "nomark")     ? BG_MUT_NOMARK
                         : !strcmp(m, "nofp")       ? BG_MUT_NOFP
                                                    : -1;
        if (bg_test_mutant < 0) {
            fprintf(stderr, "unknown mutant %s\n", m);
            return 2;
        }
#else
        fprintf(stderr, "mutants need TSDB_TEST_HOOKS\n");
        return 2;
#endif
        ai += 2;
    }
#if defined(__SANITIZE_THREAD__)
#define TB_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define TB_TSAN 1
#endif
#endif
#ifdef TB_TSAN
    /* the handler is not installed under ThreadSanitizer (busguard.c): nothing to test */
    printf("test_busguard: skipped under ThreadSanitizer\n");
    return 0;
#endif
    snprintf(base, sizeof base, "%s/busguard-%d", ai < argc ? argv[ai] : "/tmp", (int)getpid());
    rm_rf(base);
    if (mkdir(base, 0755) != 0) {
        perror(base);
        return 2;
    }
    test_unit();
    test_engine(0);
    test_engine(1);
    test_engine(2);
    test_engine(3);
    for (int m = 4; m <= 8; m++)
        test_engine(m);
    if (!failures)
        rm_rf(base);
    printf("%s: %d failures\n", failures ? "FAIL" : "OK", failures);
    return failures ? 1 : 0;
}
