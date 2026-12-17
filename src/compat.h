/* SPDX-License-Identifier: AGPL-3.0-only */
/* compat.h: what Linux has and macOS (the developer instance, arm64 or x86-64) lacks.
 *
 * Everything here is under __APPLE__; on Linux this header adds only the tsdb_* wrappers, each the plain call it
 * names (inline, so the Linux build is the code as it was). macOS is a developer platform, never production
 * (docs/macos.md). Each shim keeps the behaviour the engine relies on, or says what is weaker and why that is
 * acceptable for a developer instance:
 *
 *  - posix_fadvise       nothing: the re-read of a tail about to be cut as torn (tail_confirm, USERS) may come from
 *                        the cache there, so a page misread into the cache is not caught by the second read
 *  - thread names        tsdb_thread_name: macOS names only the calling thread
 *  - getrandom           arc4random_buf (never blocks, never short)
 *  - sync_file_range     nothing: it only started writeback early; the caller's fdatasync still makes it durable
 *  - memrchr             a loop
 *  - st_ctim, st_mtim    the BSD names
 *  - gettid              pthread_threadid_np
 *  - rwlock timed wait   trywrlock and a 1 ms sleep until the deadline (no writer preference: a class switch
 *                        that waits gives up after CLS_SWITCH_WAIT_MS as before and tries later)
 *  - MSG_NOSIGNAL        0, with SO_NOSIGPIPE on the socket (tsdb_nosigpipe)
 *  - thread stacks       8 MB: macOS gives a secondary thread 512 KB, Linux 8 MB
 *  - mincore             tsdb_mincore: the residency vector is a char array there (statistics, residency)
 *  - condvar clock       tsdb_cond_init_mono: CLOCK_MONOTONIC on Linux; macOS has no pthread_condattr_setclock and
 *                        falls back to CLOCK_REALTIME
 *  - fsync, fdatasync    tsdb_fsync and tsdb_fdatasync: macOS's fsync only hands the data to the drive, whose cache a
 *                        power loss empties, so they follow the real call with fcntl(F_FULLFSYNC) (the drive's own
 *                        cache flush; slower, tens of ms for a call on some SSDs). TSDB_FAST_FSYNC=1 in the
 *                        environment gives that up (for tests, and for data that can be thrown away). On Linux they
 *                        are fsync and fdatasync.
 */
#ifndef TSDB_COMPAT_H
#define TSDB_COMPAT_H

#include "fpmode.h" /* tsdb_thread_create */

#ifdef __APPLE__

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#ifdef TSDB_TEST_HOOKS
/* TSDB_FAST_FSYNC, read once. One variable per binary (weak: every file that includes this shares it), so that the
 * warning below comes once: the variable is easily left exported in a shell, and then real data would lose the drive
 * cache flush without a word. */
__attribute__((weak, visibility("hidden"))) int tsdb_fast_fsync_mode = -1;

static inline int tsdb_fast_fsync(void)
{
    int m = __atomic_load_n(&tsdb_fast_fsync_mode, __ATOMIC_RELAXED);
    if (m < 0) {
        const char *e = getenv("TSDB_FAST_FSYNC");
        int want = e && *e && *e != '0', unset = -1;
        if (__atomic_compare_exchange_n(&tsdb_fast_fsync_mode, &unset, want, 0, __ATOMIC_RELAXED,
                                        __ATOMIC_RELAXED) && want)
            fprintf(stderr, "tsdb: TSDB_FAST_FSYNC is set: syncs do not flush the drive's cache, so a power loss "
                            "can lose acknowledged writes\n");
        m = want;
    }
    return m;
}
#else
static inline int tsdb_fast_fsync(void) { return 0; }
#endif

/* Durable sync: the real call first (the one tests interpose, and what Linux does), then the drive's cache flush.
 * A file system without F_FULLFSYNC (it answers ENOTSUP, EINVAL or ENOTTY) has only the first. Any other error,
 * EIO above all, is the caller's to treat as a failed sync. */
static inline int tsdb_full_flush(int fd)
{
    if (tsdb_fast_fsync() || fcntl(fd, F_FULLFSYNC) == 0)
        return 0;
    return errno == ENOTSUP || errno == EINVAL || errno == ENOTTY ? 0 : -1;
}

/* in libSystem but in no SDK header (clang lets the call through, the tests take its address) */
int fdatasync(int fd);

static inline int tsdb_fsync(int fd) { return fsync(fd) != 0 ? -1 : tsdb_full_flush(fd); }
static inline int tsdb_fdatasync(int fd) { return fdatasync(fd) != 0 ? -1 : tsdb_full_flush(fd); }

#define GRND_NONBLOCK 1
static inline ssize_t getrandom(void *buf, size_t n, unsigned flags)
{
    (void)flags;
    arc4random_buf(buf, n);
    return (ssize_t)n;
}

#ifndef POSIX_FADV_DONTNEED
#define POSIX_FADV_DONTNEED 4
static inline int posix_fadvise(int fd, off_t off, off_t len, int advice)
{
    (void)fd, (void)off, (void)len, (void)advice;
    return 0;
}
#endif

#define SYNC_FILE_RANGE_WRITE 0
static inline int sync_file_range(int fd, off_t off, off_t n, unsigned flags)
{
    (void)fd, (void)off, (void)n, (void)flags;
    return 0;
}

static inline void *memrchr(const void *s, int c, size_t n)
{
    const unsigned char *p = (const unsigned char *)s + n;
    while (n--)
        if (*--p == (unsigned char)c)
            return (void *)p;
    return NULL;
}

#define st_ctim st_ctimespec
#define st_mtim st_mtimespec

static inline long tsdb_gettid(void)
{
    uint64_t t = 0;
    pthread_threadid_np(NULL, &t);
    return (long)t;
}

static inline int pthread_rwlock_timedwrlock(pthread_rwlock_t *l, const struct timespec *deadline)
{
    for (;;) {
        int rc = pthread_rwlock_trywrlock(l);
        if (rc != EBUSY)
            return rc;
        struct timespec now, nap = {0, 1000000};
        clock_gettime(CLOCK_REALTIME, &now);
        if (now.tv_sec > deadline->tv_sec || (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec))
            return ETIMEDOUT;
        nanosleep(&nap, NULL);
    }
}

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
/* a write to a closed peer must be an EPIPE, not a SIGPIPE: set it once on every socket we send on */
static inline void tsdb_nosigpipe(int fd)
{
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
}

/* accept4 and socket(..., SOCK_CLOEXEC) with fcntl, on a socket that does not raise SIGPIPE; the flag values are
 * ours (macOS has no SOCK_*): never pass them to the real socket() */
#define SOCK_CLOEXEC 0x01000000
#define SOCK_NONBLOCK 0x02000000
static inline int tsdb_sock_flags(int fd, int flags)
{
    if (fd < 0)
        return fd;
    if (flags & SOCK_CLOEXEC)
        fcntl(fd, F_SETFD, FD_CLOEXEC);
    int fl = fcntl(fd, F_GETFL); /* an accepted socket inherits the listener's O_NONBLOCK here */
    fcntl(fd, F_SETFL, (flags & SOCK_NONBLOCK) ? fl | O_NONBLOCK : fl & ~O_NONBLOCK);
    tsdb_nosigpipe(fd);
    return fd;
}
static inline int accept4(int fd, struct sockaddr *a, socklen_t *l, int flags)
{
    return tsdb_sock_flags(accept(fd, a, l), flags);
}
static inline int tsdb_socket_cloexec(int domain, int type, int proto)
{
    return tsdb_sock_flags(socket(domain, type, proto), SOCK_CLOEXEC);
}

#define TSDB_THREAD_STACK ((size_t)8 << 20)
/* pthread_create with an 8 MB stack, the thread started at round-to-nearest (a new thread inherits the floating-point
 * control state of its creator, which may be a host thread in another mode: fpmode.h) */
static inline int tsdb_thread_create(pthread_t *t, void *(*fn)(void *), void *arg)
{
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setstacksize(&at, TSDB_THREAD_STACK);
    fp_mode m = fp_nearest();
    int rc = pthread_create(t, &at, fn, arg);
    fp_restore(m);
    pthread_attr_destroy(&at);
    return rc;
}

/* rename that never replaces an existing name (renameatx_np with RENAME_EXCL). 0, or -1 with errno (EEXIST). */
extern int renameat2(int, const char *, int, const char *, unsigned int); /* glibc 2.28; stdio.h needs _GNU_SOURCE */
static inline int tsdb_rename_noreplace(int dirfd, const char *from, const char *to)
{
    return renameatx_np(dirfd, from, dirfd, to, RENAME_EXCL);
}

/* the calling thread's name (macOS names only the calling thread, with no pthread_t argument) */
static inline void tsdb_thread_name(const char *name) { pthread_setname_np(name); }

/* page-cache residency of a mapping: macOS's mincore takes a char vector */
#include <sys/mman.h>
static inline int tsdb_mincore(void *addr, size_t len, unsigned char *vec) { return mincore(addr, len, (char *)vec); }

#define TSDB_COND_CLOCK CLOCK_REALTIME
static inline int tsdb_cond_init_mono(pthread_cond_t *cv) { return pthread_cond_init(cv, NULL); }

#else /* Linux and the rest: the defaults are right */

#include <pthread.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define TSDB_COND_CLOCK CLOCK_MONOTONIC
static inline int tsdb_cond_init_mono(pthread_cond_t *cv)
{
    pthread_condattr_t at;
    int rc = pthread_condattr_init(&at);
    if (rc != 0)
        return rc;
    rc = pthread_condattr_setclock(&at, CLOCK_MONOTONIC);
    if (rc == 0)
        rc = pthread_cond_init(cv, &at);
    pthread_condattr_destroy(&at);
    return rc;
}

static inline int tsdb_mincore(void *addr, size_t len, unsigned char *vec) { return mincore(addr, len, vec); }

#include <sys/socket.h>

static inline long tsdb_gettid(void) { return (long)syscall(SYS_gettid); }
static inline int tsdb_fsync(int fd) { return fsync(fd); }
static inline int tsdb_fdatasync(int fd) { return fdatasync(fd); }
static inline void tsdb_nosigpipe(int fd) { (void)fd; }
static inline int tsdb_socket_cloexec(int domain, int type, int proto)
{
    return socket(domain, type | SOCK_CLOEXEC, proto);
}
static inline int tsdb_thread_create(pthread_t *t, void *(*fn)(void *), void *arg)
{
    fp_mode m = fp_nearest(); /* as above: the thread starts at round-to-nearest */
    int rc = pthread_create(t, NULL, fn, arg);
    fp_restore(m);
    return rc;
}
/* rename that never replaces an existing name (renameat2 with RENAME_NOREPLACE). 0, or -1 with errno (EEXIST).
 * A file system that does not take the flag (the Linux NFS client answers EINVAL; ENOSYS on an old kernel) gets the
 * plain rename: the caller's own rule for numbering names is the guard there (memtable.c, max_seq). */
extern int renameat2(int, const char *, int, const char *, unsigned int); /* glibc 2.28; stdio.h needs _GNU_SOURCE */
static inline int tsdb_rename_noreplace(int dirfd, const char *from, const char *to)
{
    /* the libc wrapper, not syscall(): the fault-injection shims (tests/jepsen/crashfs.c) interpose on the wrapper */
    int rc = renameat2(dirfd, from, dirfd, to, 1u /* RENAME_NOREPLACE */);
    if (rc != 0 && (errno == EINVAL || errno == ENOSYS))
        rc = renameat(dirfd, from, dirfd, to);
    return rc;
}
#define tsdb_thread_name(name) pthread_setname_np(pthread_self(), (name)) /* a macro: needs _GNU_SOURCE where used */

#endif /* __APPLE__ */

/* pthread_create with the caller's attributes (detached, a stack size of its own), the thread started at
 * round-to-nearest like tsdb_thread_create's */
static inline int tsdb_thread_create_attr(pthread_t *t, const pthread_attr_t *at, void *(*fn)(void *), void *arg)
{
    fp_mode m = fp_nearest();
    int rc = pthread_create(t, at, fn, arg);
    fp_restore(m);
    return rc;
}

static inline void tsdb_cond_deadline_ns(struct timespec *ts, int64_t ns)
{
    clock_gettime(TSDB_COND_CLOCK, ts);
    if (ns <= 0)
        return;
    ts->tv_sec += (time_t)(ns / 1000000000LL);
    ts->tv_nsec += (long)(ns % 1000000000LL);
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec++;
        ts->tv_nsec -= 1000000000L;
    }
}

static inline void tsdb_cond_deadline_ms(struct timespec *ts, int64_t ms)
{
    clock_gettime(TSDB_COND_CLOCK, ts);
    if (ms <= 0)
        return;
    ts->tv_sec += (time_t)(ms / 1000);
    ts->tv_nsec += (long)((ms % 1000) * 1000000L);
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec++;
        ts->tv_nsec -= 1000000000L;
    }
}

static inline int tsdb_cond_timedwait_ms(pthread_cond_t *cv, pthread_mutex_t *mu, int64_t ms)
{
    struct timespec ts;
    tsdb_cond_deadline_ms(&ts, ms);
    return pthread_cond_timedwait(cv, mu, &ts);
}

/* free(p) for a block of n bytes (n at most what was allocated), without a long stall for the other threads.
 * munmap of a large block takes the process's mmap lock for writing for as long as it takes to hand the pages back
 * (about 40 us per MB: 8 ms for 184 MB), and every thread that page-faults or allocates waits behind it (a pending
 * writer holds new readers off too). madvise(MADV_DONTNEED) zaps the pages under the lock for reading, so in slices the
 * others fault in between, and the munmap or heap trim that follows has nothing left to do. Only a block about to be
 * freed may go through here (its contents are gone). Not on macOS, where the plain free is kept (a developer
 * instance). */
#ifdef __APPLE__
static inline void tsdb_free_big(void *p, size_t n) { free(p); }
#else
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
#define TSDB_FREE_BIG_MIN ((size_t)16 << 20)  /* below this the plain munmap is under 0.7 ms, and zapping pages the heap would
                                               * keep for the next allocation only makes it fault them in again (-4% on
                                               * 1M-row part writes at 4 MB) */
#define TSDB_FREE_BIG_SLICE ((size_t)2 << 20) /* what one madvise hands back: about 80 us under the read lock */
/* the kernel's page size, once. madvise rounds the length up to whole pages, so a zap rounded to a smaller page than the
 * kernel's (4096 on a 64 KB kernel) would clear up to 60 KB past the block: the next heap chunk's live data. */
static inline uintptr_t tsdb_page_size(void)
{
    static uintptr_t pg;
    uintptr_t v = __atomic_load_n(&pg, __ATOMIC_RELAXED);
    if (!v) {
        long s = sysconf(_SC_PAGESIZE);
        v = s >= 4096 && (s & (s - 1)) == 0 ? (uintptr_t)s : 65536; /* unknown: the largest in use, which only loses pages */
        __atomic_store_n(&pg, v, __ATOMIC_RELAXED);
    }
    return v;
}
/* the pages inside [p, p + n) handed back in slices, page size pg (a power of two: only whole pages of that size, so no
 * byte outside the block is touched; tests pass another one) */
static inline void tsdb_zap_slices_pg(void *p, size_t n, uintptr_t pg)
{
    if (!p || n < TSDB_FREE_BIG_MIN)
        return;
    uintptr_t a = ((uintptr_t)p + pg - 1) & ~(pg - 1), e = ((uintptr_t)p + n) & ~(pg - 1);
    /* Align interior slices to TSDB_FREE_BIG_SLICE (2 MiB) boundaries so MADV_DONTNEED zaps
     * whole 2 MiB THPs without splitting PMDs when p is not 2 MiB-aligned (e.g. malloc/mremap). */
    while (a < e) {
        uintptr_t step = pg < TSDB_FREE_BIG_SLICE ? (TSDB_FREE_BIG_SLICE - (a & (TSDB_FREE_BIG_SLICE - 1))) : pg;
        if (step > e - a)
            step = e - a;
        madvise((void *)a, step, MADV_DONTNEED);
        a += step;
    }
}
static inline void tsdb_zap_slices(void *p, size_t n)
{
    tsdb_zap_slices_pg(p, n, tsdb_page_size());
}
static inline void tsdb_free_big(void *p, size_t n)
{
    tsdb_zap_slices(p, n);
    free(p);
}
#ifdef __linux__
#define TSDB_HUGEPAGE_BYTES ((size_t)2 << 20)

/* True iff the kernel THP defrag sysfs string selects non-blocking [defer] or [never].
 * Under [madvise], [defer+madvise], or [always], MADV_HUGEPAGE triggers synchronous direct
 * reclaim and compaction on page faults (which would stall engine locks such as latest_rw on
 * fragmented hosts like stock RHEL/AlmaLinux 10 where enabled=[always] and defrag=[madvise]).
 * Note: RDMA pools (server/plrdma.c, client/tsdb_rdma.c) intentionally call MADV_HUGEPAGE
 * unconditionally outside engine locks at pool/connection open, where ibv_reg_mr pins the pool. */
static inline int tsdb_thp_defrag_str_ok(const char *s)
{
    return s && (strstr(s, "[defer]") != NULL || strstr(s, "[never]") != NULL);
}

static inline int tsdb_thp_advise_ok(void)
{
    static int cached; /* 0: uninit, 1: ok, -1: unsafe */
    int v = __atomic_load_n(&cached, __ATOMIC_RELAXED);
    if (!v) {
        int ok = 0;
        int fd = open("/sys/kernel/mm/transparent_hugepage/defrag", O_RDONLY | O_CLOEXEC);
        if (fd >= 0) {
            char buf[128];
            ssize_t n = read(fd, buf, sizeof buf - 1);
            close(fd);
            if (n > 0) {
                buf[n] = '\0';
                ok = tsdb_thp_defrag_str_ok(buf);
            }
        }
        v = ok ? 1 : -1;
        __atomic_store_n(&cached, v, __ATOMIC_RELAXED);
    }
    return v > 0;
}

/* Anonymous mapping of sz bytes, 2 MiB-aligned when sz >= 2 MiB so Linux THP promotes every full
 * 2 MiB PMD range instead of staying on 4 KiB pages when VMA placement is unaligned. Advises
 * MADV_HUGEPAGE only when kernel THP defrag is [defer] or [never] so faults never trigger
 * synchronous compaction. Caller unmaps with munmap(p, sz). */
static inline void *tsdb_mmap_huge(size_t sz)
{
    const size_t hp = TSDB_HUGEPAGE_BYTES;
    if (sz >= hp) {
        uintptr_t pg = tsdb_page_size();
        if (pg <= hp && sz <= SIZE_MAX - hp - pg) {
            size_t map_sz = (sz + pg - 1) & ~(size_t)(pg - 1);
            size_t over = map_sz + hp;
            void *raw = mmap(NULL, over, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (raw != MAP_FAILED) {
                uintptr_t a = ((uintptr_t)raw + hp - 1) & ~(uintptr_t)(hp - 1);
                size_t head = a - (uintptr_t)raw;
                size_t tail = over - head - map_sz;
                if (head)
                    munmap(raw, head);
                if (tail)
                    munmap((uint8_t *)a + map_sz, tail);
#ifdef MADV_HUGEPAGE
                if (tsdb_thp_advise_ok())
                    (void)madvise((void *)a, map_sz, MADV_HUGEPAGE);
#endif
                return (void *)a;
            }
        }
    }
    void *p = mmap(NULL, sz, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
#ifdef MADV_HUGEPAGE
    if (p != MAP_FAILED && sz >= hp && tsdb_thp_advise_ok())
        (void)madvise(p, sz, MADV_HUGEPAGE);
#endif
    return p;
}

/* Advise MADV_HUGEPAGE on whole kernel pages inside [p, p + sz) when sz >= 2 MiB and kernel THP
 * defrag is [defer] or [never]. Safe on arbitrary page-containing spans. */
static inline void tsdb_madvise_huge(void *p, size_t sz)
{
#ifdef MADV_HUGEPAGE
    if (!p || sz < TSDB_HUGEPAGE_BYTES || !tsdb_thp_advise_ok())
        return;
    uintptr_t pg = tsdb_page_size();
    uintptr_t a = ((uintptr_t)p + pg - 1) & ~(pg - 1);
    uintptr_t e = ((uintptr_t)p + sz) & ~(pg - 1);
    if (e > a && e - a >= TSDB_HUGEPAGE_BYTES)
        (void)madvise((void *)a, e - a, MADV_HUGEPAGE);
#else
    (void)p;
    (void)sz;
#endif
}
#endif
#endif

/* A DIR of its own on the directory dirfd names: openat(dirfd, ".") opens a new open file description with an
 * independent directory offset. Never fdopendir(dup(dirfd)) on a shared or cached directory fd: a dup shares its
 * offset with dirfd and every other dup of it, so concurrent or nested scans rewind and advance one offset between
 * them and silently miss or repeat entries without reporting an error. */
#include <dirent.h>
#include <fcntl.h>
static inline DIR *dir_open_own(int dirfd)
{
    if (dirfd < 0 && dirfd != AT_FDCWD) {
        errno = EBADF;
        return NULL;
    }
    int fd = openat(dirfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return NULL;
    DIR *d = fdopendir(fd);
    if (!d) {
        int err = errno;
        close(fd);
        errno = err;
    }
    return d;
}

/* busguard.c: which SIGBUS codes say "this address of a mapping has no backing" (a file truncated under the mapping,
 * a page the disk could not read), the only faults a guarded read turns into TSDB_ERR_IO. Linux: BUS_ADRERR (a
 * memory error the kernel poisoned is BUS_MCEERR_AR and is chained: the machine, not the file, is at fault). macOS
 * reports a page past the end of a mapped file with other codes (KERN_PROTECTION_FAILURE turns into BUS_ADRALN or
 * BUS_OBJERR), so any code the kernel set counts there (a developer instance). */
#include <signal.h>
#ifdef __APPLE__
#define TSDB_BUS_IS_ADRERR(code) ((code) > 0)
#else
#define TSDB_BUS_IS_ADRERR(code) ((code) == BUS_ADRERR)
#endif

#endif
