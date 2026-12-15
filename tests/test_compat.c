/* SPDX-License-Identifier: AGPL-3.0-only */
/* The portability shims of src/compat.h that need a test of their own.
 *
 * tsdb_fsync and tsdb_fdatasync: on macOS a plain fsync does not flush the drive's cache, so a power loss can lose
 * what was acknowledged. They must issue fcntl(F_FULLFSYNC) after the real call (this test's own fcntl, which sees
 * every call from the code compiled into it), give it up only with TSDB_FAST_FSYNC, accept a file system that has no
 * F_FULLFSYNC, and report every other failure. On Linux they are the plain calls and the test checks just that. */
#include "../src/compat.h"
#include "portable.h"

#include <errno.h>
#include "watchdog.h"
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#ifdef __APPLE__
#include <sys/mount.h>
#endif

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                      \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

#ifdef __APPLE__
static int fullsyncs, full_errno; /* calls seen, and the errno the next one fails with (0: it succeeds) */

int fcntl(int fd, int cmd, ...)
{
    va_list ap;
    va_start(ap, cmd);
    long arg = va_arg(ap, long);
    va_end(ap);
    if (cmd == F_FULLFSYNC) {
        fullsyncs++;
        if (full_errno) {
            errno = full_errno;
            return -1;
        }
    }
    return REAL(fcntl)(fd, cmd, arg);
}
#endif

static int64_t compat_mono_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int ready;
} cond_wake_arg;

static void *cond_waker(void *p)
{
    cond_wake_arg *a = p;
    struct timespec nap = {0, 15000000L};
    nanosleep(&nap, NULL);
    pthread_mutex_lock(&a->mu);
    a->ready = 1;
    pthread_cond_signal(&a->cv);
    pthread_mutex_unlock(&a->mu);
    return NULL;
}

static void test_cond_mono(void)
{
    cond_wake_arg a = {.ready = 0};
    pthread_mutex_init(&a.mu, NULL);
    CHECK(tsdb_cond_init_mono(&a.cv) == 0);
    pthread_mutex_lock(&a.mu);
    CHECK(tsdb_cond_timedwait_ms(&a.cv, &a.mu, 0) == ETIMEDOUT);
    int64_t t0 = compat_mono_ms();
    CHECK(tsdb_cond_timedwait_ms(&a.cv, &a.mu, 40) == ETIMEDOUT);
    int64_t elapsed = compat_mono_ms() - t0;
    CHECK(elapsed >= 30 && elapsed < 2000);
    struct timespec dl;
    tsdb_cond_deadline_ns(&dl, 20000000LL);
    t0 = compat_mono_ms();
    CHECK(pthread_cond_timedwait(&a.cv, &a.mu, &dl) == ETIMEDOUT);
    elapsed = compat_mono_ms() - t0;
    CHECK(elapsed >= 15 && elapsed < 2000);
    pthread_t th;
    CHECK(pthread_create(&th, NULL, cond_waker, &a) == 0);
    t0 = compat_mono_ms();
    while (!a.ready) {
        int rc = tsdb_cond_timedwait_ms(&a.cv, &a.mu, 5000);
        if (rc == ETIMEDOUT)
            break;
    }
    elapsed = compat_mono_ms() - t0;
    pthread_mutex_unlock(&a.mu);
    pthread_join(th, NULL);
    CHECK(a.ready == 1 && elapsed < 2000);
    pthread_cond_destroy(&a.cv);
    pthread_mutex_destroy(&a.mu);
}

#ifdef __linux__
static int smaps_vma_has_hg(const void *addr)
{
    FILE *f = fopen("/proc/self/smaps", "r");
    if (!f)
        return -1;
    uintptr_t want = (uintptr_t)addr;
    char line[512];
    int in_vma = 0, found = -1;
    while (fgets(line, sizeof line, f)) {
        unsigned long long lo = 0, hi = 0;
        if (sscanf(line, "%llx-%llx ", &lo, &hi) == 2 && strchr(line, '-')) {
            in_vma = (want >= (uintptr_t)lo && want < (uintptr_t)hi);
            if (in_vma)
                found = 0;
        } else if (in_vma && strncmp(line, "VmFlags:", 8) == 0) {
            found = (strstr(line + 8, " hg") != NULL);
            break;
        }
    }
    fclose(f);
    return found;
}

static void test_huge_helpers(void)
{
    const size_t hp = TSDB_HUGEPAGE_BYTES;
    /* THP defrag sysfs parser: only [defer] and [never] allow MADV_HUGEPAGE. */
    CHECK(tsdb_thp_defrag_str_ok("always [defer] defer+madvise madvise never\n") == 1);
    CHECK(tsdb_thp_defrag_str_ok("always defer defer+madvise madvise [never]\n") == 1);
    CHECK(tsdb_thp_defrag_str_ok("always defer [defer+madvise] madvise never\n") == 0);
    CHECK(tsdb_thp_defrag_str_ok("always defer defer+madvise [madvise] never\n") == 0);
    CHECK(tsdb_thp_defrag_str_ok("[always] defer defer+madvise madvise never\n") == 0);
    CHECK(tsdb_thp_defrag_str_ok(NULL) == 0);
    /* Exact 2 MiB mapping: must be 2 MiB-aligned, VmFlags hg matches tsdb_thp_advise_ok(), exact unmap. */
    size_t sz1 = hp;
    uint8_t *p1 = tsdb_mmap_huge(sz1);
    CHECK(p1 != MAP_FAILED);
    if (p1 != MAP_FAILED) {
        CHECK(((uintptr_t)p1 & (hp - 1)) == 0);
        p1[0] = 0x11;
        p1[sz1 - 1] = 0x22;
        CHECK(p1[0] == 0x11 && p1[sz1 - 1] == 0x22);
        int hg = smaps_vma_has_hg(p1);
        if (hg >= 0)
            CHECK(hg == (tsdb_thp_advise_ok() ? 1 : 0));
        CHECK(munmap(p1, sz1) == 0);
    }
    /* Non-2-MiB-multiple >= 2 MiB (like LT_PAGE_BYTES = 2 MiB + 16 KiB): 2 MiB-aligned, exact unmap. */
    size_t sz2 = hp + 16384;
    uint8_t *p2 = tsdb_mmap_huge(sz2);
    CHECK(p2 != MAP_FAILED);
    if (p2 != MAP_FAILED) {
        CHECK(((uintptr_t)p2 & (hp - 1)) == 0);
        p2[0] = 0x33;
        p2[hp] = 0x44;
        p2[sz2 - 1] = 0x55;
        CHECK(p2[0] == 0x33 && p2[hp] == 0x44 && p2[sz2 - 1] == 0x55);
        CHECK(munmap(p2, sz2) == 0);
    }
    /* Sub-2-MiB pass-through mapping. */
    size_t sz3 = 4096;
    uint8_t *p3 = tsdb_mmap_huge(sz3);
    CHECK(p3 != MAP_FAILED);
    if (p3 != MAP_FAILED) {
        p3[0] = 0x66;
        p3[sz3 - 1] = 0x77;
        CHECK(munmap(p3, sz3) == 0);
    }
    /* tsdb_madvise_huge: NULL, small, and unaligned >= 2 MiB mmap spans are safe. */
    tsdb_madvise_huge(NULL, hp * 2);
    uint8_t small[64];
    memset(small, 0xaa, sizeof small);
    tsdb_madvise_huge(small, sizeof small);
    CHECK(small[0] == 0xaa && small[63] == 0xaa);
    size_t sz4 = hp * 2 + 8192;
    uint8_t *raw = mmap(NULL, sz4, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    CHECK(raw != MAP_FAILED);
    if (raw != MAP_FAILED) {
        raw[0] = 0xab;
        raw[sz4 - 1] = 0xcd;
        tsdb_madvise_huge(raw + 17, sz4 - 17);
        CHECK(raw[0] == 0xab && raw[sz4 - 1] == 0xcd);
        CHECK(munmap(raw, sz4) == 0);
    }
}
#endif

int main(int argc, char **argv)
{
    th_watchdog("test_compat", 1200);
    char path[512];
    snprintf(path, sizeof path, "%s/tsdb-compat-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0 && write(fd, "x", 1) == 1);
    int dfd = open(argc > 1 ? argv[1] : "/tmp", O_RDONLY);
    CHECK(dfd >= 0);

#ifdef __APPLE__
    /* the first sync reads TSDB_FAST_FSYNC and, when it is set, says so on stderr: caught here, then checked */
    char note[512] = "", npath[600];
    snprintf(npath, sizeof npath, "%s.stderr", path);
    fflush(stderr);
    int saved = dup(2), nfd = open(npath, O_RDWR | O_CREAT | O_TRUNC, 0644);
    CHECK(saved >= 0 && nfd >= 0 && dup2(nfd, 2) == 2);
#endif
    int r1 = tsdb_fsync(fd), r2 = tsdb_fdatasync(fd), r3 = tsdb_fsync(dfd); /* dfd: a directory, as after a rename */
#ifdef __APPLE__
    fflush(stderr);
    dup2(saved, 2);
    close(saved);
    ssize_t nr = pread(nfd, note, sizeof note - 1, 0);
    note[nr > 0 ? nr : 0] = 0;
    close(nfd);
    unlink(npath);
#endif
    CHECK(r1 == 0 && r2 == 0 && r3 == 0);
    errno = 0;
    CHECK(tsdb_fsync(-1) == -1 && errno == EBADF);
    CHECK(tsdb_fdatasync(-1) == -1 && errno == EBADF);
#ifdef __APPLE__
    const char *fast = getenv("TSDB_FAST_FSYNC"); /* the Makefile runs this test both ways */
    if (fast && *fast && *fast != '0') {
        CHECK(tsdb_fast_fsync() == 1 && fullsyncs == 0); /* given up on purpose: the real calls only */
        const char *w = strstr(note, "TSDB_FAST_FSYNC is set");
        CHECK(w && !strstr(w + 1, "TSDB_FAST_FSYNC is set")); /* said once, not at every sync */
    } else {
        CHECK(tsdb_fast_fsync() == 0);
        CHECK(note[0] == 0);
        /* APFS must take the drive cache flush for real, on a directory too: the wrappers take a refusal (ENOTSUP,
         * EINVAL, ENOTTY) for a file system without it, and every directory sync (renames, new files) would then stop
         * at the drive's cache without a word. The calls above went through this test's fcntl, which counts them. */
        struct statfs sf;
        if (fstatfs(dfd, &sf) == 0 && strcmp(sf.f_fstypename, "apfs") == 0) {
            errno = 0;
            int rd = REAL(fcntl)(dfd, F_FULLFSYNC, 0), ed = errno;
            errno = 0;
            int rf = REAL(fcntl)(fd, F_FULLFSYNC, 0), ef = errno;
            if (rd || rf)
                fprintf(stderr, "F_FULLFSYNC on APFS: directory %d (%s), file %d (%s)\n", rd, strerror(ed), rf,
                        strerror(ef));
            CHECK(rd == 0 && rf == 0);
            printf("test_compat: F_FULLFSYNC taken by APFS on a directory and a file\n");
        } else {
            printf("test_compat: %s is not on APFS (%s): F_FULLFSYNC not checked for real\n",
                   argc > 1 ? argv[1] : "/tmp", fstatfs(dfd, &sf) == 0 ? sf.f_fstypename : "?");
        }
        CHECK(fullsyncs == 3); /* the two on the file and the one on the directory; failed ones never get that far */
        int before = fullsyncs;
        full_errno = ENOTSUP; /* a file system without it: the fsync before was all there was */
        CHECK(tsdb_fsync(fd) == 0 && fullsyncs == before + 1);
        full_errno = EIO; /* the drive could not be flushed: a failed sync, and the caller fails stop */
        errno = 0;
        CHECK(tsdb_fsync(fd) == -1 && errno == EIO);
        errno = 0;
        CHECK(tsdb_fdatasync(fd) == -1 && errno == EIO);
        full_errno = 0;
    }
#endif
    close(fd);
    close(dfd);
    unlink(path);
    test_cond_mono();
#ifdef __linux__
    test_huge_helpers();
#endif
    if (failures) {
        fprintf(stderr, "test_compat: %d failures\n", failures);
        return 1;
    }
    printf("test_compat: ok\n");
    return 0;
}
