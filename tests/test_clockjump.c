/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Unit test for the libclockjump.so LD_PRELOAD shim (tests/jepsen/clockjump.c, P6 clockjump).
 * Re-execs itself under LD_PRELOAD=libclockjump.so with a shared-memory control file and verifies:
 *   1. CLOCK_REALTIME, gettimeofday(), and time() jump forward (+3600 s) and backward (-86400 s) and heal cleanly.
 *   2. CLOCK_BOOTTIME jumps forward (+10 s) and never moves backward across heals or rate skew.
 *   3. CLOCK_BOOTTIME rate skew (+200000 ppm fast, -200000 ppm slow) alters elapsed rate while staying monotonic.
 *   4. CLOCK_MONOTONIC is completely unaffected throughout.
 *   5. SHM atomic call counters increment only when faults are active.
 */
#define _GNU_SOURCE
#include "jepsen/clockjump_ctl.h"
#include "watchdog.h"

#include <errno.h>
#include <inttypes.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures;
#define CHECK(cond)                                                            \
    do {                                                                       \
        if (!(cond)) {                                                         \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                        \
        }                                                                      \
    } while (0)

static int64_t raw_ns(clockid_t clk)
{
    struct timespec ts;
    syscall(SYS_clock_gettime, clk, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}

static int64_t hooked_ns(clockid_t clk)
{
    struct timespec ts;
    clock_gettime(clk, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}

static void sleep_ms(int ms)
{
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
        ;
}

static int run_child_checks(const char *ctl_path)
{
    int fd = open(ctl_path, O_RDWR | O_CLOEXEC);
    if (fd < 0) {
        fprintf(stderr, "test_clockjump: open %s: %s\n", ctl_path, strerror(errno));
        return 1;
    }
    struct clockjump_shm *shm = mmap(NULL, sizeof *shm, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (shm == MAP_FAILED) {
        fprintf(stderr, "test_clockjump: mmap: %s\n", strerror(errno));
        return 1;
    }
    const int64_t NS = 1000000000LL;

    /* 0. Baseline: zero offsets should match real clocks and not bump warped counters. */
    int64_t rw0 = raw_ns(CLOCK_REALTIME), hw0 = hooked_ns(CLOCK_REALTIME);
    CHECK(llabs(hw0 - rw0) < 100 * 1000000LL);
    CHECK(atomic_load(&shm->wall_calls) == 0);
    CHECK(atomic_load(&shm->total_wall_calls) >= 1);

    /* 1. Wall-clock forward jump (+3600 s) across clock_gettime, gettimeofday, and time(). */
    clockjump_ctl_set(shm, 3600LL * NS, 0, 0, 0);
    int64_t rw1 = raw_ns(CLOCK_REALTIME), hw1 = hooked_ns(CLOCK_REALTIME);
    CHECK(llabs((hw1 - rw1) - 3600LL * NS) < 200 * 1000000LL);
    struct timeval tv;
    CHECK(gettimeofday(&tv, NULL) == 0);
    int64_t gtod_ns = (int64_t)tv.tv_sec * NS + (int64_t)tv.tv_usec * 1000LL;
    CHECK(llabs((gtod_ns - rw1) - 3600LL * NS) < 500 * 1000000LL);
    time_t tnow = time(NULL);
    CHECK(llabs(((int64_t)tnow - rw1 / NS) - 3600LL) <= 2);
    CHECK(atomic_load(&shm->wall_calls) >= 3);

    /* 2. Wall-clock backward jump (-86400 s) + CLOCK_MONOTONIC untouched. */
    int64_t rm0 = raw_ns(CLOCK_MONOTONIC), hm0 = hooked_ns(CLOCK_MONOTONIC);
    clockjump_ctl_set(shm, -86400LL * NS, 0, 0, 0);
    int64_t rw2 = raw_ns(CLOCK_REALTIME), hw2 = hooked_ns(CLOCK_REALTIME);
    CHECK(llabs((hw2 - rw2) + 86400LL * NS) < 200 * 1000000LL);
    int64_t rm1 = raw_ns(CLOCK_MONOTONIC), hm1 = hooked_ns(CLOCK_MONOTONIC);
    CHECK(llabs((hm1 - rm1) - (hm0 - rm0)) < 50 * 1000000LL);

    /* Heal wall clock back to 0. */
    clockjump_ctl_set(shm, 0, 0, 0, 0);
    int64_t rw3 = raw_ns(CLOCK_REALTIME), hw3 = hooked_ns(CLOCK_REALTIME);
    CHECK(llabs(hw3 - rw3) < 200 * 1000000LL);

#ifdef CLOCK_BOOTTIME
    /* 3. CLOCK_BOOTTIME forward jump (+10 s) + monotonicity check. */
    int64_t rb0 = raw_ns(CLOCK_BOOTTIME), hb0 = hooked_ns(CLOCK_BOOTTIME);
    CHECK(llabs(hb0 - rb0) < 100 * 1000000LL);
    clockjump_ctl_set(shm, 0, 10LL * NS, 0, 0);
    int64_t rb1 = raw_ns(CLOCK_BOOTTIME), hb1 = hooked_ns(CLOCK_BOOTTIME);
    CHECK(llabs((hb1 - rb1) - 10LL * NS) < 200 * 1000000LL);
    CHECK(hb1 >= hb0 + 9LL * NS);
    CHECK(atomic_load(&shm->boot_calls) >= 1);

    /* Trying to lower boot_off_ns back to 0 must NOT step CLOCK_BOOTTIME backward (HWM enforced). */
    clockjump_ctl_set(shm, 0, 0, 0, 0);
    int64_t hb2 = hooked_ns(CLOCK_BOOTTIME);
    CHECK(hb2 >= hb1);

    /* 4. CLOCK_BOOTTIME fast rate skew (+250000 ppm = 1.25x over 200 ms). */
    int64_t anchor = raw_ns(CLOCK_BOOTTIME);
    clockjump_ctl_set(shm, 0, 10LL * NS, anchor, 250000LL);
    int64_t hb_s0 = hooked_ns(CLOCK_BOOTTIME);
    sleep_ms(200);
    int64_t hb_s1 = hooked_ns(CLOCK_BOOTTIME);
    int64_t d_fast = hb_s1 - hb_s0;
    CHECK(d_fast >= 225 * 1000000LL && d_fast <= 350 * 1000000LL);

    /* Fold positive drift into boot_off_ns on heal and verify smooth monotonicity. */
    int64_t elapsed = raw_ns(CLOCK_BOOTTIME) - anchor;
    int64_t fold_off = 10LL * NS + (elapsed * 250000LL) / 1000000LL;
    clockjump_ctl_set(shm, 0, fold_off, 0, 0);
    int64_t hb_s2 = hooked_ns(CLOCK_BOOTTIME);
    CHECK(hb_s2 >= hb_s1);

    /* 5. CLOCK_BOOTTIME slow rate skew (-300000 ppm = 0.70x over 200 ms) remains monotonic. */
    int64_t anchor2 = raw_ns(CLOCK_BOOTTIME);
    clockjump_ctl_set(shm, 0, fold_off, anchor2, -300000LL);
    int64_t hb_sl0 = hooked_ns(CLOCK_BOOTTIME);
    sleep_ms(200);
    int64_t hb_sl1 = hooked_ns(CLOCK_BOOTTIME);
    int64_t d_slow = hb_sl1 - hb_sl0;
    CHECK(hb_sl1 > hb_sl0);
    CHECK(d_slow >= 110 * 1000000LL && d_slow <= 185 * 1000000LL);
#endif

    munmap(shm, sizeof *shm);
    if (failures) {
        fprintf(stderr, "test_clockjump: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_clockjump: ok\n");
    return 0;
}

int main(int argc, char **argv)
{
    th_watchdog("test_clockjump", 60);
    if (getenv("TEST_CLOCKJUMP_CHILD"))
        return run_child_checks(getenv("CLOCKJUMP_CTL"));

    const char *lib = getenv("CLOCKJUMP_LIB");
    if (!lib || !*lib)
        lib = "./build/libclockjump.so";
    if (access(lib, R_OK) != 0) {
        fprintf(stderr, "test_clockjump: cannot read %s: %s\n", lib, strerror(errno));
        return 1;
    }
    const char *base = argc > 1 ? argv[1] : "/tmp";
    char ctl_path[512];
    snprintf(ctl_path, sizeof ctl_path, "%s/test-clockjump-%ld.shm", base, (long)getpid());
    struct clockjump_shm *shm = clockjump_ctl_create(ctl_path);
    if (!shm) {
        fprintf(stderr, "test_clockjump: clockjump_ctl_create(%s): %s\n", ctl_path, strerror(errno));
        return 1;
    }

    pid_t pid = fork();
    if (pid < 0) {
        clockjump_ctl_destroy(shm, ctl_path);
        return 1;
    }
    if (pid == 0) {
        setenv("LD_PRELOAD", lib, 1);
        /* make asan: the shim comes before the ASan runtime in the library list, which the runtime refuses by default */
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        setenv("CLOCKJUMP_CTL", ctl_path, 1);
        setenv("TEST_CLOCKJUMP_CHILD", "1", 1);
        execv(argv[0], argv);
        _exit(127);
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
        ;
    clockjump_ctl_destroy(shm, ctl_path);
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
        fprintf(stderr, "test_clockjump: child failed (status %d)\n", st);
        return 1;
    }
    return 0;
}
