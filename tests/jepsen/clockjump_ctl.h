/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Shared-memory control block between jepsen_cluster and the libclockjump.so LD_PRELOAD shim (P6 clockjump).
 *
 * Cache line 0: harness-written fault parameters guarded by an even/odd seqlock (`seq`).
 * Cache line 1: shim-updated atomic counters + monotonic CLOCK_BOOTTIME high-water mark (`boot_hwm_ns`).
 *
 * Only CLOCK_REALTIME (plus gettimeofday/time) and CLOCK_BOOTTIME are warped; CLOCK_MONOTONIC is untouched
 * so pthread_cond_timedwait, timerfd, and epoll deadlines never stall.
 */
#ifndef JEPSEN_CLOCKJUMP_CTL_H
#define JEPSEN_CLOCKJUMP_CTL_H

#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#define CLOCKJUMP_MAGIC 0x434c4b4a554d5031ULL /* "CLKJUMP1" */
#define CLOCKJUMP_MAX_WALL_OFF_NS (30LL * 86400LL * 1000000000LL) /* +-30 days */
#define CLOCKJUMP_MAX_BOOT_OFF_NS (86400LL * 1000000000LL)        /* +24 hours */
#define CLOCKJUMP_MAX_RATE_PPM    500000LL                        /* +-50% rate skew */

struct clockjump_shm {
    /* Cache line 0: written by harness, read by shim under seqlock. */
    uint64_t magic;
    _Atomic uint64_t seq;          /* even = stable, odd = writer updating */
    int64_t wall_off_ns;           /* signed offset added to CLOCK_REALTIME / gettimeofday / time */
    int64_t boot_off_ns;           /* non-negative offset added to CLOCK_BOOTTIME (suspend jump) */
    int64_t boot_anchor_ns;        /* real CLOCK_BOOTTIME ns when boot_rate_ppm was armed (0 = off) */
    int64_t boot_rate_ppm;         /* signed rate skew in ppm for CLOCK_BOOTTIME */
    uint64_t pad0[2];

    /* Cache line 1: updated by shim, read by harness. */
    _Atomic uint64_t wall_calls;       /* warped wall-clock calls observed while wall_off_ns != 0 */
    _Atomic uint64_t boot_calls;       /* warped boottime calls observed while boot_off/rate != 0 */
    _Atomic uint64_t total_wall_calls; /* all wall-clock calls intercepted */
    _Atomic uint64_t total_boot_calls; /* all boottime calls intercepted */
    _Atomic uint64_t boot_hwm_ns;      /* highest CLOCK_BOOTTIME ns ever returned (non-decreasing) */
    uint64_t pad1[3];
};

static inline struct clockjump_shm *clockjump_ctl_create(const char *path)
{
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0)
        return NULL;
    struct clockjump_shm zero;
    memset(&zero, 0, sizeof zero);
    zero.magic = CLOCKJUMP_MAGIC;
    ssize_t wr = write(fd, &zero, sizeof zero);
    if (wr != (ssize_t)sizeof zero) {
        close(fd);
        unlink(path);
        return NULL;
    }
    void *p = mmap(NULL, sizeof(struct clockjump_shm), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (p == MAP_FAILED) {
        unlink(path);
        return NULL;
    }
    return (struct clockjump_shm *)p;
}

static inline void clockjump_ctl_destroy(struct clockjump_shm *shm, const char *path)
{
    if (shm)
        munmap(shm, sizeof *shm);
    if (path && *path)
        unlink(path);
}

static inline void clockjump_ctl_set(struct clockjump_shm *shm, int64_t wall_off_ns, int64_t boot_off_ns,
                                     int64_t boot_anchor_ns, int64_t boot_rate_ppm)
{
    if (!shm)
        return;
    if (wall_off_ns > CLOCKJUMP_MAX_WALL_OFF_NS)
        wall_off_ns = CLOCKJUMP_MAX_WALL_OFF_NS;
    else if (wall_off_ns < -CLOCKJUMP_MAX_WALL_OFF_NS)
        wall_off_ns = -CLOCKJUMP_MAX_WALL_OFF_NS;
    if (boot_off_ns < 0)
        boot_off_ns = 0;
    else if (boot_off_ns > CLOCKJUMP_MAX_BOOT_OFF_NS)
        boot_off_ns = CLOCKJUMP_MAX_BOOT_OFF_NS;
    if (boot_rate_ppm > CLOCKJUMP_MAX_RATE_PPM)
        boot_rate_ppm = CLOCKJUMP_MAX_RATE_PPM;
    else if (boot_rate_ppm < -CLOCKJUMP_MAX_RATE_PPM)
        boot_rate_ppm = -CLOCKJUMP_MAX_RATE_PPM;
    if (boot_rate_ppm == 0)
        boot_anchor_ns = 0;

    uint64_t s = atomic_load_explicit(&shm->seq, memory_order_relaxed);
    atomic_store_explicit(&shm->seq, s + 1, memory_order_release);
    atomic_thread_fence(memory_order_acq_rel);
    shm->wall_off_ns = wall_off_ns;
    shm->boot_off_ns = boot_off_ns;
    shm->boot_anchor_ns = boot_anchor_ns;
    shm->boot_rate_ppm = boot_rate_ppm;
    atomic_thread_fence(memory_order_release);
    atomic_store_explicit(&shm->seq, s + 2, memory_order_release);
}

static inline int64_t clockjump_real_boottime_ns(void)
{
    struct timespec ts;
#ifdef CLOCK_BOOTTIME
    clock_gettime(CLOCK_BOOTTIME, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}

#endif /* JEPSEN_CLOCKJUMP_CTL_H */
