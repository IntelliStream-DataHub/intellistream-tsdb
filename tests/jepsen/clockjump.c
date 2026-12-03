/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * libclockjump.so: an LD_PRELOAD shim that injects wall-clock jumps (CLOCK_REALTIME, gettimeofday, time)
 * and CLOCK_BOOTTIME forward jumps / rate skew into a process without requiring root or changing the host clock.
 *
 * Stacks cleanly with liboutagefs.so and libcrashfs.so (lock-free mmap control file, no background thread).
 *
 * $CLOCKJUMP_CTL names a 128-byte mmap'd struct clockjump_shm created by the harness (clockjump_ctl.h).
 * CLOCK_MONOTONIC is intentionally never warped so pthread_cond_timedwait, timerfd, and epoll deadlines keep
 * real-time fidelity.
 */
#define _GNU_SOURCE
#include "clockjump_ctl.h"

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static int (*real_clock_gettime)(clockid_t, struct timespec *);
static int (*real_gettimeofday)(struct timeval *, void *);
static time_t (*real_time)(time_t *);

static _Atomic int g_init_state = 0; /* 0 = uninit, 1 = initializing, 2 = ready */
static struct clockjump_shm *g_shm = NULL;
static __thread int t_in_hook = 0;

static int raw_clock_gettime(clockid_t clk, struct timespec *tp)
{
    if (real_clock_gettime)
        return real_clock_gettime(clk, tp);
    return (int)syscall(SYS_clock_gettime, clk, tp);
}

static void cj_init(void)
{
    int state = atomic_load_explicit(&g_init_state, memory_order_acquire);
    if (state == 2)
        return;
    if (t_in_hook)
        return;
    int expected = 0;
    if (!atomic_compare_exchange_strong_explicit(&g_init_state, &expected, 1, memory_order_acq_rel,
                                                 memory_order_acquire)) {
        /* Another thread is initializing: wait briefly or fall through to raw syscall. */
        for (int spin = 0; spin < 1000 && atomic_load_explicit(&g_init_state, memory_order_acquire) != 2; spin++)
            ;
        return;
    }

    t_in_hook = 1;
    int saved_errno = errno;

    real_clock_gettime = (int (*)(clockid_t, struct timespec *))dlsym(RTLD_NEXT, "clock_gettime");
    real_gettimeofday = (int (*)(struct timeval *, void *))dlsym(RTLD_NEXT, "gettimeofday");
    real_time = (time_t (*)(time_t *))dlsym(RTLD_NEXT, "time");

    const char *path = getenv("CLOCKJUMP_CTL");
    if (path && *path) {
        int fd = open(path, O_RDWR | O_CLOEXEC);
        if (fd >= 0) {
            void *p = mmap(NULL, sizeof(struct clockjump_shm), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
            close(fd);
            if (p != MAP_FAILED) {
                struct clockjump_shm *s = (struct clockjump_shm *)p;
                if (s->magic == CLOCKJUMP_MAGIC)
                    g_shm = s;
                else
                    munmap(p, sizeof(struct clockjump_shm));
            }
        }
    }

    errno = saved_errno;
    t_in_hook = 0;
    atomic_store_explicit(&g_init_state, 2, memory_order_release);
}

__attribute__((constructor)) static void cj_ctor(void) { cj_init(); }

struct cj_cfg {
    int64_t wall_off_ns;
    int64_t boot_off_ns;
    int64_t boot_anchor_ns;
    int64_t boot_rate_ppm;
};

static int cj_read_cfg(struct clockjump_shm *shm, struct cj_cfg *out)
{
    for (int tries = 0; tries < 16; tries++) {
        uint64_t s1 = atomic_load_explicit(&shm->seq, memory_order_acquire);
        if (s1 & 1ULL)
            continue;
        struct cj_cfg c = {
            .wall_off_ns = shm->wall_off_ns,
            .boot_off_ns = shm->boot_off_ns,
            .boot_anchor_ns = shm->boot_anchor_ns,
            .boot_rate_ppm = shm->boot_rate_ppm,
        };
        atomic_thread_fence(memory_order_acquire);
        uint64_t s2 = atomic_load_explicit(&shm->seq, memory_order_acquire);
        if (s1 == s2) {
            *out = c;
            return 1;
        }
    }
    return 0;
}

static void ns_to_timespec(uint64_t ns, struct timespec *tp)
{
    tp->tv_sec = (time_t)(ns / 1000000000ULL);
    tp->tv_nsec = (long)(ns % 1000000000ULL);
}

static uint64_t timespec_to_ns(const struct timespec *tp)
{
    if (tp->tv_sec < 0)
        return 0;
    return (uint64_t)tp->tv_sec * 1000000000ULL + (uint64_t)tp->tv_nsec;
}

static uint64_t apply_wall_offset(uint64_t real_ns, int64_t off_ns)
{
    const uint64_t min_wall = 1000000000ULL; /* 1970-01-01T00:00:01Z: never 0 or negative */
    const uint64_t max_wall = (uint64_t)INT64_MAX - 1000000000ULL;
    if (off_ns > 0) {
        uint64_t add = (uint64_t)off_ns;
        return (real_ns > max_wall - add) ? max_wall : real_ns + add;
    }
    if (off_ns < 0) {
        uint64_t sub = (uint64_t)(-(off_ns + 1)) + 1ULL;
        return (real_ns <= min_wall + sub) ? min_wall : real_ns - sub;
    }
    return real_ns;
}

static uint64_t apply_boot_warp(struct clockjump_shm *shm, uint64_t real_ns, const struct cj_cfg *c)
{
    __int128 v = (__int128)real_ns;
    if (c->boot_off_ns > 0)
        v += (__int128)c->boot_off_ns;
    if (c->boot_rate_ppm != 0 && c->boot_anchor_ns > 0) {
        __int128 elapsed = (__int128)real_ns - (__int128)c->boot_anchor_ns;
        if (elapsed > 0)
            v += (elapsed * (__int128)c->boot_rate_ppm) / 1000000;
    }
    if (v < 1)
        v = 1;
    const __int128 max_ns = (__int128)((uint64_t)INT64_MAX - 1000000000ULL);
    if (v > max_ns)
        v = max_ns;
    uint64_t cand = (uint64_t)v;

    /* Enforce strict monotonicity on CLOCK_BOOTTIME: never step backward across rate-skew heals or restarts. */
    uint64_t hwm = atomic_load_explicit(&shm->boot_hwm_ns, memory_order_relaxed);
    while (cand > hwm) {
        if (atomic_compare_exchange_weak_explicit(&shm->boot_hwm_ns, &hwm, cand, memory_order_relaxed,
                                                  memory_order_relaxed))
            return cand;
    }
    return hwm > cand ? hwm : cand;
}

int clock_gettime(clockid_t clk, struct timespec *tp)
{
    if (atomic_load_explicit(&g_init_state, memory_order_acquire) != 2)
        cj_init();

    int rc = raw_clock_gettime(clk, tp);
    if (rc != 0 || t_in_hook)
        return rc;

    struct clockjump_shm *shm = g_shm;
    if (!shm)
        return rc;

    int is_wall = (clk == CLOCK_REALTIME
#ifdef CLOCK_REALTIME_COARSE
                   || clk == CLOCK_REALTIME_COARSE
#endif
    );
    int is_boot = (0
#ifdef CLOCK_BOOTTIME
                   || clk == CLOCK_BOOTTIME
#endif
    );
    if (!is_wall && !is_boot)
        return rc;

    struct cj_cfg c;
    if (!cj_read_cfg(shm, &c))
        return rc;

    if (is_wall) {
        atomic_fetch_add_explicit(&shm->total_wall_calls, 1, memory_order_relaxed);
        if (c.wall_off_ns != 0) {
            uint64_t ns = apply_wall_offset(timespec_to_ns(tp), c.wall_off_ns);
            ns_to_timespec(ns, tp);
            atomic_fetch_add_explicit(&shm->wall_calls, 1, memory_order_relaxed);
        }
    } else if (is_boot) {
        atomic_fetch_add_explicit(&shm->total_boot_calls, 1, memory_order_relaxed);
        uint64_t ns = apply_boot_warp(shm, timespec_to_ns(tp), &c);
        ns_to_timespec(ns, tp);
        if (c.boot_off_ns != 0 || c.boot_rate_ppm != 0)
            atomic_fetch_add_explicit(&shm->boot_calls, 1, memory_order_relaxed);
    }
    return rc;
}

int gettimeofday(struct timeval *tv, void *tz)
{
    if (atomic_load_explicit(&g_init_state, memory_order_acquire) != 2)
        cj_init();

    struct timeval *volatile tv_chk = tv;
    if (!tv_chk || t_in_hook || !g_shm) {
        if (real_gettimeofday)
            return real_gettimeofday(tv, tz);
        struct timespec ts;
        if (raw_clock_gettime(CLOCK_REALTIME, &ts) != 0)
            return -1;
        if (tv_chk) {
            tv->tv_sec = ts.tv_sec;
            tv->tv_usec = ts.tv_nsec / 1000;
        }
        return 0;
    }

    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0)
        return -1;
    tv->tv_sec = ts.tv_sec;
    tv->tv_usec = ts.tv_nsec / 1000;
    return 0;
}

time_t time(time_t *tloc)
{
    if (atomic_load_explicit(&g_init_state, memory_order_acquire) != 2)
        cj_init();

    if (t_in_hook || !g_shm) {
        if (real_time)
            return real_time(tloc);
        struct timespec ts;
        if (raw_clock_gettime(CLOCK_REALTIME, &ts) != 0)
            return (time_t)-1;
        if (tloc)
            *tloc = ts.tv_sec;
        return ts.tv_sec;
    }

    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0)
        return (time_t)-1;
    if (tloc)
        *tloc = ts.tv_sec;
    return ts.tv_sec;
}
