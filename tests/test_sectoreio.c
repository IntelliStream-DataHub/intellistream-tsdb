/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * test_sectoreio: the latent-sector-error shim (tests/jepsen/sectoreio.c) itself, for the two modes the self-heal tests
 * stand on (design heal 12.1):
 *  - SECTOREIO_STATEFUL=1: a bad range stays bad until a write covers it, byte for byte (pwrite, pwritev, write, writev,
 *    O_DIRECT); a write that covers part of it leaves the rest bad; without the variable nothing is remembered.
 *  - SECTOREIO_MAP=1: a mapping of the file gets SIGBUS (BUS_ADRERR, at an address of the bad page) where a page holds a
 *    bad byte, the pages around it read right, and a write that clears the page maps the real bytes back. A mapping made
 *    before the range was set follows sectoreio_refresh(), and SECTOREIO_CTL changes the range of a running process.
 *
 * Each case runs in a child that the shim is preloaded into (`--child CASE DIR`). `--mutant NAME` plants a bug in the
 * shim (SECTOREIO_MUTANT; nostate clearall nomap noremap wrongpage noresetonchange clearonfail nomunmapforget noovlforget
 * nopreadchk mapoffzero nostatefile nopartial stalerestore nounsetclear) which the cases must catch.
 *
 *   test_sectoreio [--mutant NAME] [scratch dir]     (needs build/libsectoreio.so beside the binary)
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifndef MAP_FIXED_NOREPLACE /* macOS: the cases never run there (main skips), this only lets the file compile */
#define MAP_FIXED_NOREPLACE 0
#endif

#define PG 4096
#define FSZ (16 * PG)

static int failed;
#define CHECK(c, ...)                                                                                       \
    do {                                                                                                    \
        if (!(c)) {                                                                                         \
            printf("FAIL %s:%d: ", __FILE__, __LINE__);                                                     \
            printf(__VA_ARGS__);                                                                            \
            printf("\n");                                                                                   \
            failed = 1;                                                                                     \
        }                                                                                                   \
    } while (0)

static unsigned char pat(size_t i) { return (unsigned char)(i * 7 + 3); }

static int make_file(const char *path)
{
    unsigned char *b = malloc(FSZ);
    for (size_t i = 0; i < FSZ; i++)
        b[i] = pat(i);
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0 || write(fd, b, FSZ) != FSZ) {
        perror("make_file");
        exit(2);
    }
    free(b);
    return fd;
}

static void set_range(const char *file, unsigned long long off, unsigned long long len)
{
    char b[32];
    setenv("SECTOREIO_FILE", file, 1);
    snprintf(b, sizeof b, "%llu", off);
    setenv("SECTOREIO_OFF", b, 1);
    snprintf(b, sizeof b, "%llu", len);
    setenv("SECTOREIO_LEN", b, 1);
}

/* pread of [off, off + n): 0 and the right bytes, or -1 with errno EIO */
static int rd(int fd, size_t off, size_t n)
{
    unsigned char b[2 * PG];
    ssize_t r = pread(fd, b, n, (off_t)off);
    if (r < 0)
        return errno == EIO ? -1 : -2;
    if ((size_t)r != n)
        return -3;
    for (size_t i = 0; i < n; i++)
        if (b[i] != pat(off + i))
            return -4;
    return 0;
}

/* ------------------------------------------------------------------ */

static void case_plain(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/plain.dat", dir);
    int fd = make_file(path);
    set_range("plain.dat", 4096, 512);
    CHECK(rd(fd, 4096, 512) == -1, "a read of the bad range must fail with EIO");
    CHECK(rd(fd, 4000, 200) == -1, "a read that touches the bad range must fail");
    CHECK(rd(fd, 0, 512) == 0 && rd(fd, 4608, 512) == 0, "reads beside the range are right");
    unsigned char z[512];
    memset(z, 9, sizeof z);
    CHECK(pwrite(fd, z, sizeof z, 4096) == sizeof z, "pwrite");
    CHECK(rd(fd, 4096, 512) == -1, "without STATEFUL a write clears nothing: still EIO");
#ifdef __GLIBC__
    /* a fortified pread (glibc's -D_FORTIFY_SOURCE with a known buffer) arrives at __pread_chk, not at pread */
    {
        extern ssize_t __pread_chk(int, void *, size_t, off_t, size_t);
        extern ssize_t __pread64_chk(int, void *, size_t, off_t, size_t);
        unsigned char b[512];
        CHECK(__pread_chk(fd, b, 512, 4096, sizeof b) == -1 && errno == EIO, "__pread_chk of the bad range: EIO");
        CHECK(__pread64_chk(fd, b, 512, 4096, sizeof b) == -1 && errno == EIO, "__pread64_chk of the bad range: EIO");
        CHECK(__pread_chk(fd, b, 512, 0, sizeof b) == 512, "__pread_chk beside the range reads");
    }
#endif
    close(fd);
}

static const char *kind_name[] = {"pwrite", "pwritev", "write", "writev", "odirect"};

/* one write of z over [off, off + n) with the kind's call */
static int wr(int kind, const char *path, int fd, size_t off, const void *z, size_t n)
{
    struct iovec iov[2] = {{(void *)z, n / 2}, {(char *)z + n / 2, n - n / 2}};
    switch (kind) {
    case 0:
        return pwrite(fd, z, n, (off_t)off) == (ssize_t)n ? 0 : -1;
    case 1:
        return pwritev(fd, iov, 2, (off_t)off) == (ssize_t)n ? 0 : -1;
    case 2:
        return lseek(fd, (off_t)off, SEEK_SET) == (off_t)off && write(fd, z, n) == (ssize_t)n ? 0 : -1;
    case 3:
        return lseek(fd, (off_t)off, SEEK_SET) == (off_t)off && writev(fd, iov, 2) == (ssize_t)n ? 0 : -1;
    default: {
#ifdef O_DIRECT
        int d = open(path, O_RDWR | O_DIRECT);
        if (d < 0)
            return -2; /* no O_DIRECT here (tmpfs) */
        void *a;
        if (posix_memalign(&a, PG, n))
            return -1;
        memcpy(a, z, n);
        ssize_t w = pwrite(d, a, n, (off_t)off);
        int einval = w < 0 && errno == EINVAL; /* a 4Kn device refuses a 512-byte transfer */
        free(a);
        close(d);
        return einval ? -2 : w == (ssize_t)n ? 0 : -1;
#else
        (void)path;
        return -2;
#endif
    }
    }
}

static void case_state(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/state.dat", dir);
    int fd = make_file(path);
    setenv("SECTOREIO_STATEFUL", "1", 1);
    /* a partial cover leaves the rest bad, byte for byte */
    set_range("state.dat", 4096, 512);
    unsigned char same[512];
    for (size_t i = 0; i < sizeof same; i++)
        same[i] = pat(4096 + i);
    CHECK(rd(fd, 4096, 512) == -1, "the range reads bad");
    CHECK(pwrite(fd, same, 100, 4096) == 100, "partial pwrite");
    CHECK(rd(fd, 4096, 100) == 0, "the covered bytes read again");
    CHECK(rd(fd, 4096, 512) == -1, "a partial write leaves the range bad");
    CHECK(rd(fd, 4196, 412) == -1, "the uncovered rest is still bad");
    CHECK(pwrite(fd, same + 100, 412, 4196) == 412, "pwrite of the rest");
    CHECK(rd(fd, 4096, 512) == 0, "the range is clear once every byte was written");
    CHECK(rd(fd, 4090, 20) == 0, "and so is a read across its edge");
    /* every write call clears it (a new range each: a changed range starts again) */
    for (int k = 0; k < 5; k++) {
        size_t off = 8192 + (size_t)k * 1024;
        set_range("state.dat", off, 512);
        CHECK(rd(fd, off, 512) == -1, "%s: bad before the write", kind_name[k]);
        unsigned char z[512];
        for (size_t i = 0; i < sizeof z; i++)
            z[i] = pat(off + i);
        int w = wr(k, path, fd, off, z, sizeof z);
        if (w == -2) {
            printf("test_sectoreio: %s skipped (no O_DIRECT on this file system)\n", kind_name[k]);
            continue;
        }
        CHECK(w == 0, "%s: the write", kind_name[k]);
        CHECK(rd(fd, off, 512) == 0, "%s: a covering write clears the range", kind_name[k]);
    }
    /* a changed range starts again: bytes cleared under the old one are bad under the new one */
    set_range("state.dat", 20480, 512);
    CHECK(pwrite(fd, same, 512, 20480) == 512, "pwrite over the range");
    CHECK(rd(fd, 20480, 512) == 0, "cleared");
    set_range("state.dat", 20480, 1024);
    CHECK(rd(fd, 20480, 512) == -1, "a changed range keeps nothing of what the old one had cleared");
    /* a write that failed repaired nothing */
    set_range("state.dat", 24576, 512);
    int ro = open(path, O_RDONLY);
    CHECK(pwrite(ro, same, 512, 24576) == -1, "pwrite on a read-only descriptor fails");
    CHECK(rd(fd, 24576, 512) == -1, "a failed write does not clear the range");
    close(ro);
    close(fd);
}

/* SECTOREIO_STATE: what one process repaired, the next one finds repaired (persist1 writes, persist2 is the restart) */
static void case_persist(const char *dir, int second)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/persist.dat", dir);
    int fd = make_file(path);
    setenv("SECTOREIO_STATEFUL", "1", 1);
    set_range("persist.dat", 4096, 512);
    unsigned char same[512];
    for (size_t i = 0; i < sizeof same; i++)
        same[i] = pat(4096 + i);
    if (!second) {
        CHECK(rd(fd, 4096, 512) == -1, "bad in the first process");
        CHECK(pwrite(fd, same, 512, 4096) == 512 && rd(fd, 4096, 512) == 0, "repaired");
    } else {
        CHECK(rd(fd, 4096, 512) == 0, "the repair of the process before is still there");
        set_range("persist.dat", 8192, 512);
        CHECK(rd(fd, 8192, 512) == -1, "another range is bad (the state belongs to the first)");
        set_range("persist.dat", 4096, 512);
        CHECK(rd(fd, 4096, 512) == -1, "a changed range, and back, starts over");
    }
    close(fd);
}

/* ------------------------------------------------------------------ */

/* A load that may fault runs in a forked child that reports through a pipe: a siglongjmp out of the handler leaves
 * ThreadSanitizer believing it is still inside a signal ("signal-unsafe call inside of a signal" on every later malloc). */
struct bus_rec {
    int code;            /* 0: no fault, else the si_code of the SIGBUS */
    const void *addr;
    unsigned char val;
};
static volatile int bus_wfd = -1;
static volatile int bus_code;
static const void *bus_addr;

static void on_bus(int sig, siginfo_t *si, void *uc)
{
    (void)sig, (void)uc;
    struct bus_rec r = {.code = si->si_code, .addr = si->si_addr, .val = 0};
    syscall(SYS_write, bus_wfd, &r, sizeof r); /* by system call: the shim hooks write, and its lock may be held at the fork */
    _exit(0);
}

/* a load from p: 0 = the byte, 1 = SIGBUS (bus_code, bus_addr set) */
static int load(const volatile unsigned char *p, unsigned char *out)
{
    int fd[2];
    struct bus_rec r;
    bus_code = 0;
    if (pipe(fd) < 0) {
        printf("FAIL pipe\n");
        exit(1);
    }
    bus_wfd = fd[1]; /* the handler of the child writes there */
    pid_t c = fork();
    if (c == 0) {
        r.code = 0, r.addr = NULL;
        r.val = *p;
        if (syscall(SYS_write, fd[1], &r, sizeof r) != (long)sizeof r)
            _exit(2);
        _exit(0);
    }
    close(fd[1]);
    memset(&r, 0, sizeof r);
    ssize_t n = read(fd[0], &r, sizeof r);
    close(fd[0]);
    int st = 0;
    waitpid(c, &st, 0);
    if (n != (ssize_t)sizeof r) {
        printf("FAIL load: no answer from the child (status 0x%x)\n", st);
        exit(1);
    }
    if (r.code) {
        bus_code = r.code, bus_addr = r.addr;
        return 1;
    }
    *out = r.val;
    return 0;
}

static int page_ok(const unsigned char *m, size_t page)
{
    unsigned char c;
    for (size_t i = 0; i < PG; i += 509) { /* a spread of bytes, both ends included */
        if (load(m + page * PG + i, &c) || c != pat(page * PG + i))
            return 0;
    }
    return !load(m + page * PG + PG - 1, &c) && c == pat(page * PG + PG - 1);
}

static int page_bus(const unsigned char *m, size_t page)
{
    unsigned char c;
    if (!load(m + page * PG, &c))
        return 0;
    return bus_code == BUS_ADRERR && (const unsigned char *)bus_addr >= m + page * PG &&
           (const unsigned char *)bus_addr < m + (page + 1) * PG;
}

static void install_bus(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_sigaction = on_bus;
    sa.sa_flags = SA_SIGINFO | SA_NODEFER;
    sigaction(SIGBUS, &sa, NULL);
}

static void case_map(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/map.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_STATEFUL", "1", 1);
    setenv("SECTOREIO_MAP", "1", 1);
    set_range("map.dat", 3 * PG + 10, 100); /* inside page 3 */
    unsigned char *m = mmap(NULL, FSZ, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(m != MAP_FAILED, "mmap");
    CHECK(page_bus(m, 3), "a load from the bad page must raise SIGBUS BUS_ADRERR at an address of that page (code %d)",
          bus_code);
    CHECK(page_ok(m, 2) && page_ok(m, 4) && page_ok(m, 0) && page_ok(m, 15), "the pages around it read right");
    /* a mapping made while the range is bad is bad too; one of another file is not */
    unsigned char *m2 = mmap(NULL, FSZ, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(page_bus(m2, 3) && page_ok(m2, 5), "a second mapping of the file has the same bad page");
    char other[PATH_MAX];
    snprintf(other, sizeof other, "%s/other.dat", dir);
    int ofd = make_file(other);
    unsigned char *om = mmap(NULL, FSZ, PROT_READ, MAP_SHARED, ofd, 0);
    CHECK(page_ok(om, 3), "a mapping of another file is untouched");
    /* a write over part of the range leaves the page bad; the whole range clears it and the real bytes are back */
    unsigned char z[100];
    for (size_t i = 0; i < sizeof z; i++)
        z[i] = pat(3 * PG + 10 + i);
    CHECK(pwrite(fd, z, 50, 3 * PG + 10) == 50, "partial pwrite");
    CHECK(page_bus(m, 3), "half the range written: the page is still bad");
    CHECK(pwrite(fd, z + 50, 50, 3 * PG + 60) == 50, "pwrite");
    CHECK(page_ok(m, 3) && page_ok(m2, 3), "the whole range written: the real file is mapped back, in both mappings");
    CHECK(rd(fd, 3 * PG, PG) == 0, "and pread agrees");
    /* munmap forgets: a new mapping at once, no crash on the old addresses' bookkeeping */
    munmap(m2, FSZ);
    set_range("map.dat", 7 * PG, PG); /* a changed range starts again, applied at the next call the shim sees */
    CHECK(rd(fd, 0, 1) == 0, "pread");
    CHECK(page_bus(m, 7) && page_ok(m, 3), "a changed range: page 7 is bad, page 3 reads again");
    munmap(m, FSZ);
    munmap(om, FSZ);
    close(fd);
    close(ofd);
}

/* a mapping at a file offset: the bad page is found by its place in the FILE */
static void case_mapoff(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/mapoff.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_MAP", "1", 1);
    set_range("mapoff.dat", 9 * PG + 5, 10); /* file page 9 = page 5 of a mapping that starts at file page 4 */
    unsigned char *m = mmap(NULL, 8 * PG, PROT_READ, MAP_SHARED, fd, 4 * PG);
    CHECK(m != MAP_FAILED, "mmap at an offset");
    CHECK(page_bus(m, 5), "the page that holds the bad range of the file is bad");
    unsigned char c;
    int ok = 1;
    for (size_t pg = 0; pg < 8; pg++) {
        if (pg == 5)
            continue;
        ok &= !load(m + pg * PG, &c) && c == pat((4 + pg) * PG);
    }
    CHECK(ok, "every other page of the mapping reads the file's bytes at its offset");
    munmap(m, 8 * PG);
    close(fd);
}

/* a record that no longer describes the address space must not touch it: munmap forgets, a mapping made over it too */
static void case_stale(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/stale.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_MAP", "1", 1);
    set_range("stale.dat", 3 * PG, PG);
    void (*refresh)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "sectoreio_refresh");
    unsigned char c;
    for (int how = 0; how < 2; how++) {
        unsigned char *m = mmap(NULL, 8 * PG, PROT_READ, MAP_SHARED, fd, 0);
        if (how == 0) {
            munmap(m, 8 * PG); /* through the shim */
        } else {
            syscall(SYS_munmap, m, 8 * PG); /* behind its back */
        }
        /* a page of anonymous memory where the mapping was (a new mapping through the shim for how 1) */
        void *q = how == 0 ? (void *)syscall(SYS_mmap, m, 8 * PG, PROT_READ | PROT_WRITE,
                                             MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED_NOREPLACE, -1, 0)
                           : mmap(m, 8 * PG, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED_NOREPLACE, -1, 0);
        CHECK(q == (void *)m, "the address is free again (%s)", how ? "unmapped behind the shim" : "munmap");
        if (q != (void *)m)
            continue;
        memset(m, 0x5a, 8 * PG);
        set_range("stale.dat", (how ? 4 : 5) * PG, PG); /* a changed range: the shim syncs every record it still has */
        if (refresh)
            refresh();
        CHECK(!load(m + 3 * PG, &c) && c == 0x5a && !load(m + (how ? 4 : 5) * PG, &c) && c == 0x5a,
              "%s: the shim left the memory that took the mapping's place alone", how ? "behind the shim" : "munmap");
        syscall(SYS_munmap, m, 8 * PG);
    }
    close(fd);
}

/* a record the kernel handed out again (an unmap behind the shim's back) is stale whole: a new mapping that lands in
 * its middle must not have the rest of it put back over memory that is another's by now */
static void case_stalemid(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/stalemid.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_MAP", "1", 1);
    set_range("stalemid.dat", 10 * PG, PG);
    unsigned char *m = mmap(NULL, 16 * PG, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(page_bus(m, 10), "page 10 is bad while mapped");
    syscall(SYS_munmap, m, 16 * PG); /* behind the shim's back */
    unsigned char *o = (unsigned char *)syscall(SYS_mmap, m + 8 * PG, 8 * PG, PROT_READ | PROT_WRITE,
                                                MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED_NOREPLACE, -1, 0);
    CHECK(o == m + 8 * PG, "unrelated memory where the tail of the record was");
    if (o != m + 8 * PG)
        return;
    memset(o, 0x5a, 8 * PG);
    void *q = mmap(m + 4 * PG, 2 * PG, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); /* a hint, no MAP_FIXED */
    CHECK(q == (void *)(m + 4 * PG), "a new mapping in the middle of the stale record");
    unsigned char c;
    CHECK(!load(m + 10 * PG, &c) && c == 0x5a, "the shim left the unrelated memory beyond the stale record alone");
    syscall(SYS_munmap, m + 4 * PG, 2 * PG);
    syscall(SYS_munmap, o, 8 * PG);
    close(fd);
}

/* a fault that is taken away and put up again is a new fault: what was repaired before is bad again */
static void case_unset(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/unset.dat", dir);
    int fd = make_file(path);
    setenv("SECTOREIO_STATEFUL", "1", 1);
    set_range("unset.dat", 4096, 512);
    void (*refresh)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "sectoreio_refresh");
    unsigned char same[512];
    for (size_t i = 0; i < sizeof same; i++)
        same[i] = pat(4096 + i);
    CHECK(rd(fd, 4096, 512) == -1, "bad");
    CHECK(pwrite(fd, same, 512, 4096) == 512 && rd(fd, 4096, 512) == 0, "repaired");
    unsetenv("SECTOREIO_FILE");
    if (refresh)
        refresh();
    CHECK(rd(fd, 4096, 512) == 0, "no fault now");
    set_range("unset.dat", 4096, 512);
    if (refresh)
        refresh();
    CHECK(rd(fd, 4096, 512) == -1, "the same range put up again is a new fault, bad again");
    close(fd);
}

/* a partial munmap trims the record: the rest of the mapping is followed on, or put back to the file */
static void case_partial(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/partial.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_STATEFUL", "1", 1);
    setenv("SECTOREIO_MAP", "1", 1);
    set_range("partial.dat", 3 * PG, PG);
    unsigned char *m = mmap(NULL, 16 * PG, PROT_READ, MAP_SHARED, fd, 0);
    munmap(m, 2 * PG); /* its head */
    CHECK(page_bus(m, 3), "head unmapped: page 3 is still bad");
    unsigned char z[PG];
    for (size_t i = 0; i < PG; i++)
        z[i] = pat(3 * PG + i);
    CHECK(pwrite(fd, z, PG, 3 * PG) == PG, "repair");
    CHECK(page_ok(m, 3) && page_ok(m, 5), "head unmapped: a repair still reaches the mapping, at the right place");
    munmap(m + 14 * PG, 2 * PG); /* its tail */
    set_range("partial.dat", 10 * PG, PG);
    CHECK(rd(fd, 0, 1) == 0, "pread");
    CHECK(page_bus(m, 10) && page_ok(m, 3), "tail unmapped: the range moves on in what is left");
    munmap(m + 6 * PG, 2 * PG); /* its middle: the part above it goes back to the file */
    CHECK(page_ok(m, 10) && page_ok(m, 9), "middle unmapped: no page of the rest stays bad for ever");
    munmap(m + 2 * PG, 4 * PG);
    munmap(m + 8 * PG, 6 * PG);
    close(fd);
}

/* the mapping exists before the range does: sectoreio_refresh() and the control file */
static void case_late(const char *dir)
{
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/late.dat", dir);
    int fd = make_file(path);
    install_bus();
    setenv("SECTOREIO_MAP", "1", 1);
    unsigned char *m = mmap(NULL, FSZ, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(page_ok(m, 3), "no range yet: readable");
    set_range("late.dat", 3 * PG, PG);
    void (*refresh)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "sectoreio_refresh");
    CHECK(refresh != NULL, "sectoreio_refresh is exported");
    if (refresh)
        refresh();
    CHECK(page_bus(m, 3), "after sectoreio_refresh the mapping made before is bad");
    unsetenv("SECTOREIO_FILE");
    if (refresh)
        refresh();
    CHECK(page_ok(m, 3), "range removed: readable again (the real file is mapped back)");
    munmap(m, FSZ);
    close(fd);
}

/* the control file: a poller thread applies it to a mapping of the running process (SECTOREIO_CTL is in the
 * environment from the start) */
static void case_ctl(const char *dir)
{
    char path[PATH_MAX], ctl[PATH_MAX];
    snprintf(path, sizeof path, "%s/ctl.dat", dir);
    snprintf(ctl, sizeof ctl, "%s/ctl.ctl", dir);
    int fd = make_file(path);
    install_bus();
    unsigned char *m = mmap(NULL, FSZ, PROT_READ, MAP_SHARED, fd, 0);
    CHECK(page_ok(m, 5), "no control file yet: readable");
    FILE *f = fopen(ctl, "w");
    fprintf(f, "ctl.dat %d %d\n", 5 * PG, PG);
    fclose(f);
    int ok = 0;
    for (int i = 0; i < 400 && !ok; i++) {
        ok = page_bus(m, 5);
        if (!ok)
            usleep(10000);
    }
    CHECK(ok, "the control file's range reaches a mapping within 4 s");
    CHECK(page_ok(m, 4) && page_ok(m, 6), "its neighbours read right");
    f = fopen(ctl, "w");
    fclose(f);
    ok = 0;
    for (int i = 0; i < 400 && !ok; i++) {
        ok = page_ok(m, 5);
        if (!ok)
            usleep(10000);
    }
    CHECK(ok, "an emptied control file clears the fault");
    munmap(m, FSZ);
    close(fd);
}

/* ------------------------------------------------------------------ */

static char SELF[PATH_MAX], SHIM[PATH_MAX];

static int run_case(const char *name, const char *dir, const char *mutant)
{
    pid_t p = fork();
    if (p == 0) {
        setenv("LD_PRELOAD", SHIM, 1);
        {   /* an ASan runtime that is not first in the list refuses the preload (test_crashfs does the same) */
            char asan[512];
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
        }
        if (mutant)
            setenv("SECTOREIO_MUTANT", mutant, 1);
        if (!strncmp(name, "persist", 7)) {
            char c[PATH_MAX];
            snprintf(c, sizeof c, "%s/persist.state", dir);
            setenv("SECTOREIO_STATE", c, 1);
        }
        if (!strcmp(name, "unset")) {
            char c[PATH_MAX];
            snprintf(c, sizeof c, "%s/unset.state", dir);
            setenv("SECTOREIO_STATE", c, 1);
        }
        if (!strcmp(name, "ctl")) {
            char c[PATH_MAX];
            snprintf(c, sizeof c, "%s/ctl.ctl", dir);
            setenv("SECTOREIO_CTL", c, 1);
            setenv("SECTOREIO_MAP", "1", 1);
        }
        execl(SELF, SELF, "--child", name, dir, (char *)NULL);
        _exit(127);
    }
    int st = 0;
    waitpid(p, &st, 0);
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
        printf("FAIL case %s (status %d)\n", name, st);
        return 1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc == 4 && !strcmp(argv[1], "--child")) {
        const char *c = argv[2];
        if (!strcmp(c, "plain"))
            case_plain(argv[3]);
        else if (!strcmp(c, "state"))
            case_state(argv[3]);
        else if (!strcmp(c, "map"))
            case_map(argv[3]);
        else if (!strcmp(c, "mapoff"))
            case_mapoff(argv[3]);
        else if (!strcmp(c, "stale"))
            case_stale(argv[3]);
        else if (!strcmp(c, "partial"))
            case_partial(argv[3]);
        else if (!strcmp(c, "stalemid"))
            case_stalemid(argv[3]);
        else if (!strcmp(c, "unset"))
            case_unset(argv[3]);
        else if (!strcmp(c, "persist1") || !strcmp(c, "persist2"))
            case_persist(argv[3], c[7] == '2');
        else if (!strcmp(c, "late"))
            case_late(argv[3]);
        else if (!strcmp(c, "ctl"))
            case_ctl(argv[3]);
        else
            return 2;
        return failed;
    }
#ifdef __APPLE__
    printf("test_sectoreio: skipped (LD_PRELOAD shims are Linux only)\n");
    return 0;
#endif
    const char *mutant = NULL;
    int a = 1;
    if (argc > 2 && !strcmp(argv[1], "--mutant")) {
        mutant = argv[2];
        a = 3;
    }
    const char *base = argc > a ? argv[a] : "/tmp";
    if (!realpath("/proc/self/exe", SELF)) {
        perror("realpath");
        return 2;
    }
    snprintf(SHIM, sizeof SHIM, "%s", SELF);
    snprintf(strrchr(SHIM, '/') + 1, sizeof SHIM - (size_t)(strrchr(SHIM, '/') + 1 - SHIM), "libsectoreio.so");
    if (access(SHIM, R_OK) != 0) {
        fprintf(stderr, "test_sectoreio: %s is missing (make it first)\n", SHIM);
        return 2;
    }
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/test_sectoreio.XXXXXX", base);
    if (!mkdtemp(dir)) {
        perror("mkdtemp");
        return 2;
    }
    int bad = 0;
    bad |= run_case("plain", dir, mutant);
    bad |= run_case("state", dir, mutant);
    bad |= run_case("map", dir, mutant);
    bad |= run_case("mapoff", dir, mutant);
    bad |= run_case("stale", dir, mutant);
    bad |= run_case("partial", dir, mutant);
    bad |= run_case("stalemid", dir, mutant);
    bad |= run_case("unset", dir, mutant);
    bad |= run_case("persist1", dir, mutant);
    bad |= run_case("persist2", dir, mutant);
    bad |= run_case("late", dir, mutant);
    bad |= run_case("ctl", dir, mutant);
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
    }
    printf(bad ? "test_sectoreio: FAILED\n" : "test_sectoreio: ok\n");
    return bad;
}
