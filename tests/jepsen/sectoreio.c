/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * sectoreio: an LD_PRELOAD shim that makes one range of one file unreadable, as a latent sector error does: a pread
 * that touches [SECTOREIO_OFF, SECTOREIO_OFF + SECTOREIO_LEN) of the file whose path ends in SECTOREIO_FILE fails with
 * EIO; everything else is untouched. No control socket: the environment is read at each call, so a test sets it in a
 * child it starts under the shim (tests/test_rawdisk.c). By default there is no state and writes are not touched (a
 * rewrite of the bad sector, as a repair does, succeeds as it would on a disk that remaps it, and the range reads bad
 * again); SECTOREIO_STATEFUL and SECTOREIO_MAP below change that.
 *
 * Two more, for a raw image that a test shows to tsdbd as a block device: SECTOREIO_BLK=SUFFIX makes stat() say the file
 * whose path ends in SUFFIX is a block device, and SECTOREIO_OPEN_FAIL=SUFFIX makes open() of it fail with ENXIO, as a
 * drive the kernel took offline does.
 */
/*
 * Stateful and mapped (SECTOREIO_STATEFUL=1, SECTOREIO_MAP=1; design heal 12.1): a real bad sector stays bad until it is
 * rewritten, and a read through a mapping of it raises SIGBUS rather than returning EIO.
 *  - SECTOREIO_STATEFUL=1: a write (write, pwrite, writev, pwritev, O_DIRECT too) that succeeds clears exactly the
 *    bytes it covered from the bad range (no sector rounding: a test picks ranges that its writes cover whole, a write
 *    that covers part of the range leaves the rest bad). The state is the process's (a fork copies it; a new process
 *    starts bad again).
 *  - SECTOREIO_MAP=1: an mmap of the file (mmap, mmap64) gets every page that holds a still-bad byte replaced MAP_FIXED
 *    by a mapping of an empty memfd, so a load from it raises SIGBUS with si_code BUS_ADRERR at that address, as the
 *    kernel does for a page it cannot read. A write that clears a page maps the real file back into it. The window is
 *    whole pages (the range's neighbours on the same page fault with it). munmap forgets a mapping; mremap is not followed.
 *  - SECTOREIO_CTL=PATH: the range is read from the file PATH ("FILE OFF LEN", one line) at each call instead of from
 *    SECTOREIO_FILE/OFF/LEN, so a test changes the fault of a server that is already running (a changed line starts the
 *    range over: nothing cleared; mappings of the file made earlier are changed too; with SECTOREIO_MAP a thread of the
 *    process applies it within about 5 ms, else it takes effect at the next call the shim intercepts). A missing or
 *    empty file: no fault.
 *  - SECTOREIO_STATE=PATH: the cleared fragments are kept in PATH (rewritten through PATH.tmp and a rename after each
 *    clearing write; its first line names the range), so a new process under the same range starts with what an earlier
 *    one repaired, as a disk does across a restart of the server; a changed range starts over and rewrites the file.
 *    Without it a new process starts bad again.
 *  - The file is matched by the END of its path (SECTOREIO_FILE, or the file name of the control line): give
 *    `v<N>/name`, not `name`, when several volume directories of one process hold a file of that name. The fault
 *    belongs to the path, not the inode: a file renamed onto that name inherits the bad range (move it with the
 *    control file). Mappings are followed through mmap and munmap (also a partial one: a mapping that loses its head or
 *    tail is trimmed, one that loses its middle keeps its head; a later mmap over a recorded address drops what it
 *    replaced); mremap is not followed. A table that is full (NMAP mappings, NCLEAR cleared fragments) aborts the process
 *    with a line: a test must not pass because the shim silently stopped following its fault.
 *  - sectoreio_refresh() (exported) applies the environment as it is now to the mappings made earlier, for an
 *    in-process test that setenv()s after its mmap.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

#define PG 4096ull
#define NCLEAR 128
#define NMAP 8192

struct cfg {
    char file[PATH_MAX];
    unsigned long long lo, len;
    int stateful, map, set;
};

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static struct cfg cur;                         /* the range the state below belongs to */
/* lock-free views of `cur`, so that an I/O that cannot touch the range never takes `mu` */
static _Atomic unsigned long long q_lo, q_len; /* the range (len 0: none) */
static _Atomic unsigned long long q_seq;       /* odd while the pair changes */
static _Atomic unsigned long long cur_key;     /* the key of `cur` (cfg_key) */
static unsigned long long clr[NCLEAR][2];      /* cleared [a, b), sorted, merged */
static int nclr;

struct emap {
    char *addr;
    size_t len;
    int fd; /* a dup of the descriptor: the real file */
    int prot, flags;
    unsigned long long off;
    char *bad; /* per page of the mapping: 1 = replaced by the memfd */
    char path[PATH_MAX];
};
static struct emap maps[NMAP];
static int nmaps;
static _Atomic int nmaps_a; /* nmaps, readable without `mu` */
static int mem_fd = -1;

/* SECTOREIO_MUTANT=NAME plants a bug in the shim, for tests/test_sectoreio.c, which must catch each: nostate (a write
 * clears nothing), clearall (a write that touches the range clears all of it), nomap (no page is replaced), noremap (a
 * cleaned page is not mapped back), wrongpage (the page after the bad one is replaced), noresetonchange (a changed range
 * keeps the fragments cleared before), clearonfail (a write that failed clears its range), nomunmapforget (munmap keeps
 * the record), noovlforget (a new mapping keeps the records it replaced), nopreadchk (the fortified pread is not
 * interposed), mapoffzero (the page map ignores the mapping's file offset), nostatefile (SECTOREIO_STATE is not
 * written), nopartial (a partial munmap forgets the whole record), stalerestore (a new mapping in the middle of a stale
 * record puts its rest back over whatever is there), nounsetclear (a fault taken away leaves its state file). */
static int mut(const char *name)
{
    const char *m = getenv("SECTOREIO_MUTANT");
    return m && !strcmp(m, name);
}

/* a table that is full: say so and stop, never go on without following the fault */
static void die(const char *msg)
{
    syscall(SYS_write, 2, msg, strlen(msg));
    abort();
}

static void *(*real_mmap_fn)(void *, size_t, int, int, int, off_t);

/* Set by the constructor. A sanitizer runtime that is initialised after this library maps memory through our mmap and
 * munmap (its PLT binds to the first definition) before it can take a lock or resolve a symbol: until `ready`, those two
 * go straight to the system call. */
static volatile int ready;

static void *do_mmap(void *a, size_t l, int pr, int fl, int fd, off_t off)
{
    if (!real_mmap_fn)
        real_mmap_fn = dlsym(RTLD_NEXT, "mmap");
    return real_mmap_fn(a, l, pr, fl, fd, off);
}

/* the internal MAP_FIXED page swaps (ctl_poll's thread too) go by system call: a sanitizer's mmap interceptor would
 * record them as writes racing with the reader of the mapping */
static void *raw_mmap(void *a, size_t l, int pr, int fl, int fd, off_t off)
{
    return (void *)syscall(SYS_mmap, a, l, pr, fl, fd, off);
}

/* read the control file without stdio: this runs under `mu`, and fopen would allocate */
static int read_ctl_line(const char *path, char *line, size_t n)
{
    int fd = (int)syscall(SYS_openat, AT_FDCWD, path, O_RDONLY | O_CLOEXEC);
    line[0] = 0;
    if (fd < 0)
        return 0;
    ssize_t r = syscall(SYS_read, fd, line, n - 1);
    close(fd);
    if (r <= 0)
        return 0;
    line[r] = 0;
    char *nl = strchr(line, '\n');
    if (nl)
        *nl = 0;
    return 1;
}

static void read_cfg(struct cfg *c)
{
    memset(c, 0, sizeof *c);
    const char *ctl = getenv("SECTOREIO_CTL");
    const char *f = getenv("SECTOREIO_FILE"), *o = getenv("SECTOREIO_OFF"), *l = getenv("SECTOREIO_LEN");
    char line[PATH_MAX + 64];
    if (ctl) {
        (void)read_ctl_line(ctl, line, sizeof line);
        char name[PATH_MAX];
        unsigned long long a, b;
        if (sscanf(line, "%4095s %llu %llu", name, &a, &b) == 3) {
            snprintf(c->file, sizeof c->file, "%s", name);
            c->lo = a, c->len = b, c->set = 1;
        }
    } else if (f && o && l) {
        snprintf(c->file, sizeof c->file, "%s", f);
        c->lo = strtoull(o, NULL, 10), c->len = strtoull(l, NULL, 10), c->set = 1;
    }
    const char *s = getenv("SECTOREIO_STATEFUL"), *m = getenv("SECTOREIO_MAP");
    c->stateful = s && atoi(s) != 0;
    c->map = m && atoi(m) != 0;
}

static int path_ends(const char *path, size_t n, const char *suffix)
{
    size_t fl = strlen(suffix);
    return n >= fl && memcmp(path + n - fl, suffix, fl) == 0;
}

static int fd_path(int fd, char *path)
{
    char link[64];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t k = readlink(link, path, PATH_MAX - 1);
    if (k <= 0)
        return 0;
    path[k] = 0;
    return (int)k;
}

/* [x, y) of the range that are still bad (not cleared by a write): is any byte? Caller holds mu. */
static int bad_in(unsigned long long a, unsigned long long b)
{
    unsigned long long x = a > cur.lo ? a : cur.lo, y = b < cur.lo + cur.len ? b : cur.lo + cur.len;
    if (!cur.set || x >= y)
        return 0;
    if (!cur.stateful)
        return 1;
    for (int i = 0; i < nclr && x < y; i++)
        if (clr[i][0] <= x && x < clr[i][1])
            x = clr[i][1];
    return x < y;
}

static void clear_add(unsigned long long a, unsigned long long b)
{
    if (a >= b)
        return;
    unsigned long long t[NCLEAR + 1][2];
    int n = 0, placed = 0;
    for (int i = 0; i < nclr; i++) {
        if (clr[i][1] < a || clr[i][0] > b) {
            if (!placed && clr[i][0] > b) {
                t[n][0] = a, t[n][1] = b, n++;
                placed = 1;
            }
            t[n][0] = clr[i][0], t[n][1] = clr[i][1], n++;
        } else {
            if (clr[i][0] < a)
                a = clr[i][0];
            if (clr[i][1] > b)
                b = clr[i][1];
        }
    }
    if (!placed)
        t[n][0] = a, t[n][1] = b, n++;
    if (n > NCLEAR) /* forgetting a fragment would make repaired bytes bad again: stop instead */
        die("sectoreio: more than NCLEAR cleared fragments\n");
    memcpy(clr, t, (size_t)n * sizeof t[0]);
    nclr = n;
}

/* SECTOREIO_STATE: the cleared fragments on disk. Raw system calls only: this runs under `mu`. */
static int state_head(char *h, size_t n)
{
    return snprintf(h, n, "%s %llu %llu\n", cur.file, cur.lo, cur.len);
}

static void state_save(void)
{
    const char *path = getenv("SECTOREIO_STATE");
    if (!path || !cur.set || !cur.stateful || mut("nostatefile"))
        return;
    char tmp[PATH_MAX + 8], buf[PATH_MAX + 64 + NCLEAR * 44];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    size_t k = (size_t)state_head(buf, sizeof buf);
    for (int i = 0; i < nclr; i++)
        k += (size_t)snprintf(buf + k, sizeof buf - k, "%llu %llu\n", clr[i][0], clr[i][1]);
    int fd = (int)syscall(SYS_openat, AT_FDCWD, tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return;
    int ok = syscall(SYS_write, fd, buf, k) == (long)k && syscall(SYS_fsync, fd) == 0;
    syscall(SYS_close, fd);
    if (ok)
        syscall(SYS_renameat, AT_FDCWD, tmp, AT_FDCWD, path);
}

static void state_load(void)
{
    const char *path = getenv("SECTOREIO_STATE");
    if (!path || !cur.set || !cur.stateful)
        return;
    static char buf[PATH_MAX + 64 + NCLEAR * 44 + 64];
    int fd = (int)syscall(SYS_openat, AT_FDCWD, path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return;
    ssize_t r = syscall(SYS_read, fd, buf, sizeof buf - 1);
    syscall(SYS_close, fd);
    if (r <= 0)
        return;
    buf[r] = 0;
    char head[PATH_MAX + 64];
    size_t hl = (size_t)state_head(head, sizeof head);
    if (strncmp(buf, head, hl) != 0)
        return; /* another range: nothing of it is ours */
    for (char *l = buf + hl; *l;) {
        unsigned long long a, b;
        char *nl = strchr(l, '\n');
        if (!nl)
            break; /* a torn last line */
        *nl = 0;
        if (sscanf(l, "%llu %llu", &a, &b) == 2)
            clear_add(a, b);
        l = nl + 1;
    }
}

/* Bring the mapping's pages in line with the range: newly bad pages to the memfd, cleaned ones back to the file. */
static void map_sync(struct emap *e)
{
    size_t np = (e->len + PG - 1) / PG;
    for (size_t i = 0; i < np; i++) {
        unsigned long long a = (mut("mapoffzero") ? 0 : e->off) + i * PG;
        int want = cur.map && path_ends(e->path, strlen(e->path), cur.file) &&
                   bad_in(a + (mut("wrongpage") ? PG : 0), a + PG + (mut("wrongpage") ? PG : 0));
        if (mut("nomap"))
            want = 0;
        if (mut("noremap") && !want)
            continue;
        if (want == e->bad[i])
            continue;
        size_t l = (i + 1) * PG <= e->len ? PG : e->len - i * PG;
        l = (l + PG - 1) / PG * PG;
        void *r;
        if (want) {
            if (mem_fd < 0)
                mem_fd = memfd_create("sectoreio", MFD_CLOEXEC);
            r = raw_mmap(e->addr + i * PG, l, e->prot, (e->flags & ~(MAP_PRIVATE | MAP_ANONYMOUS)) | MAP_SHARED | MAP_FIXED,
                        mem_fd, 0);
        } else {
            r = raw_mmap(e->addr + i * PG, l, e->prot, e->flags | MAP_FIXED, e->fd, (off_t)e->off + (off_t)(i * PG));
        }
        if (r != MAP_FAILED)
            e->bad[i] = (char)want;
    }
}

static void maps_sync(void)
{
    for (int i = 0; i < nmaps; i++)
        map_sync(&maps[i]);
}

/* the key of a configuration: its fields, never its padding */
static unsigned long long cfg_key(const struct cfg *c)
{
    unsigned long long h = 1469598103934665603ull;
    for (const char *p = c->file; *p; p++)
        h = (h ^ (unsigned char)*p) * 1099511628211ull;
    unsigned long long v[4] = {c->lo, c->len, (unsigned long long)c->stateful | (unsigned long long)c->map << 1 |
                                                  (unsigned long long)c->set << 2, 0x5ec70123};
    for (int i = 0; i < 4; i++)
        h = (h ^ v[i]) * 1099511628211ull;
    return h;
}

/* Apply a configuration; a changed range starts again with nothing cleared (what an earlier process kept in
 * SECTOREIO_STATE is read back). Caller holds mu. */
static void cfg_apply(const struct cfg *n)
{
    if (cfg_key(n) == atomic_load_explicit(&cur_key, memory_order_relaxed))
        return;
    int same_range = n->set == cur.set && n->lo == cur.lo && n->len == cur.len && !strcmp(n->file, cur.file);
    cur = *n;
    if (!same_range) {
        if (!mut("noresetonchange"))
            nclr = 0;
        if (!cur.set) { /* the fault is gone: a later one of the same range is a new one, never half repaired */
            const char *sp = getenv("SECTOREIO_STATE");
            if (sp && !mut("nostatefile") && !mut("nounsetclear"))
                syscall(SYS_unlinkat, AT_FDCWD, sp, 0);
        }
        state_load();
        state_save();
    }
    maps_sync();
    /* q_seq is odd while the pair (q_lo, q_len) changes and moves on at each change: fast_miss reads the pair between
     * two equal even values (a payload word alone is ABA: the same length twice with another lo between) */
    atomic_fetch_add_explicit(&q_seq, 1, memory_order_seq_cst);
    atomic_store_explicit(&q_lo, cur.lo, memory_order_seq_cst);
    atomic_store_explicit(&q_len, cur.set ? cur.len : 0, memory_order_seq_cst);
    atomic_fetch_add_explicit(&q_seq, 1, memory_order_seq_cst);
    atomic_store_explicit(&cur_key, cfg_key(&cur), memory_order_release);
}

/* Re-read the configuration. Caller holds mu. */
static void cfg_update(void)
{
    struct cfg n;
    read_cfg(&n);
    cfg_apply(&n);
}

void sectoreio_refresh(void)
{
    pthread_mutex_lock(&mu);
    cfg_update();
    pthread_mutex_unlock(&mu);
}

/* The configuration as it is now, without the lock unless it changed. */
static void cfg_cheap(void)
{
    struct cfg n;
    read_cfg(&n);
    if (cfg_key(&n) == atomic_load_explicit(&cur_key, memory_order_acquire))
        return;
    pthread_mutex_lock(&mu);
    cfg_update(); /* read again under `mu`: `n` may be older than what a thread that held it meanwhile applied */
    pthread_mutex_unlock(&mu);
}

/* 1: [off, off + n) is outside the range for sure (no lock: only a range that is hit goes on to `mu`) */
static int fast_miss(off_t off, size_t n)
{
    unsigned long long s1 = atomic_load_explicit(&q_seq, memory_order_seq_cst);
    unsigned long long len = atomic_load_explicit(&q_len, memory_order_seq_cst);
    unsigned long long lo = atomic_load_explicit(&q_lo, memory_order_seq_cst), a = (unsigned long long)off;
    if ((s1 & 1) || s1 != atomic_load_explicit(&q_seq, memory_order_seq_cst))
        return 0; /* the range is being changed: the slow path under `mu` decides */
    return !len || a + n <= lo || a >= lo + len;
}

/* An I/O of [off, off + n) on fd: does it touch a bad byte of the file the range is for? */
static int hit(int fd, size_t n, off_t off)
{
    if (!getenv("SECTOREIO_FILE") && !getenv("SECTOREIO_CTL"))
        return 0;
    cfg_cheap();
    if (fast_miss(off, n))
        return 0;
    char path[PATH_MAX];
    int k = fd_path(fd, path);
    if (!k)
        return 0;
    pthread_mutex_lock(&mu);
    int r = bad_in((unsigned long long)off, (unsigned long long)off + n) && path_ends(path, (size_t)k, cur.file);
    pthread_mutex_unlock(&mu);
    return r;
}

/* A write of r bytes at `off` succeeded on fd: those bytes are no longer bad. */
static void wrote(int fd, off_t off, ssize_t r, size_t asked)
{
    if (mut("clearonfail") && r <= 0)
        r = (ssize_t)asked;
    if (r <= 0 || (!getenv("SECTOREIO_FILE") && !getenv("SECTOREIO_CTL")))
        return;
    cfg_cheap();
    if (fast_miss(off, (size_t)r))
        return;
    char path[PATH_MAX];
    int k = fd_path(fd, path);
    if (!k)
        return;
    pthread_mutex_lock(&mu);
    if (cur.set && cur.stateful && bad_in((unsigned long long)off, (unsigned long long)off + (unsigned long long)r) &&
        path_ends(path, (size_t)k, cur.file)) {
        if (mut("clearall"))
            clear_add(cur.lo, cur.lo + cur.len);
        else if (!mut("nostate"))
            clear_add((unsigned long long)off, (unsigned long long)off + (unsigned long long)r);
        state_save();
        maps_sync();
    }
    pthread_mutex_unlock(&mu);
}

/* With SECTOREIO_CTL a thread applies the file to the mappings of a server that is already running. */
static void *ctl_poll(void *arg)
{
    (void)arg;
    for (;;) {
        sectoreio_refresh();
        usleep(5000);
    }
    return NULL;
}

static void atfork_prepare(void) { pthread_mutex_lock(&mu); }
static void atfork_done(void) { pthread_mutex_unlock(&mu); }

__attribute__((constructor)) static void sectoreio_init(void)
{
    pthread_t t;
    const char *m = getenv("SECTOREIO_MAP");
    ready = 1;
    pthread_atfork(atfork_prepare, atfork_done, atfork_done); /* the child of a fork never finds `mu` held by a thread it lacks */
    if (getenv("SECTOREIO_CTL") && m && atoi(m) != 0 && pthread_create(&t, NULL, ctl_poll, NULL) == 0)
        pthread_detach(t);
}

ssize_t pread(int fd, void *buf, size_t n, off_t off)
{
    static ssize_t (*real)(int, void *, size_t, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pread");
    if (hit(fd, n, off)) {
        errno = EIO;
        return -1;
    }
    return real(fd, buf, n, off);
}

ssize_t pread64(int fd, void *buf, size_t n, off_t off)
{
    static ssize_t (*real)(int, void *, size_t, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pread64");
    if (hit(fd, n, off)) {
        errno = EIO;
        return -1;
    }
    return real(fd, buf, n, off);
}

/* a fortified pread (glibc, -O1 and up with a runtime length) arrives here, not at pread */
ssize_t __pread_chk(int fd, void *buf, size_t n, off_t off, size_t buflen)
{
    static ssize_t (*real)(int, void *, size_t, off_t, size_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "__pread_chk");
    if (!mut("nopreadchk") && hit(fd, n, off)) {
        errno = EIO;
        return -1;
    }
    return real(fd, buf, n, off, buflen);
}

ssize_t __pread64_chk(int fd, void *buf, size_t n, off_t off, size_t buflen)
{
    static ssize_t (*real)(int, void *, size_t, off_t, size_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "__pread64_chk");
    if (!mut("nopreadchk") && hit(fd, n, off)) {
        errno = EIO;
        return -1;
    }
    return real(fd, buf, n, off, buflen);
}

/* Where a write() lands: the descriptor's position, or the end for O_APPEND. */
static off_t pos_of(int fd)
{
    if (fcntl(fd, F_GETFL) & O_APPEND) {
        struct stat st;
        return fstat(fd, &st) == 0 ? st.st_size : -1;
    }
    return lseek(fd, 0, SEEK_CUR);
}

ssize_t pwrite(int fd, const void *buf, size_t n, off_t off)
{
    static ssize_t (*real)(int, const void *, size_t, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pwrite");
    ssize_t r = real(fd, buf, n, off);
    wrote(fd, off, r, n);
    return r;
}

ssize_t pwrite64(int fd, const void *buf, size_t n, off_t off)
{
    static ssize_t (*real)(int, const void *, size_t, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pwrite64");
    ssize_t r = real(fd, buf, n, off);
    wrote(fd, off, r, n);
    return r;
}

ssize_t write(int fd, const void *buf, size_t n)
{
    static ssize_t (*real)(int, const void *, size_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "write");
    int watch = getenv("SECTOREIO_FILE") || getenv("SECTOREIO_CTL");
    off_t off = watch ? pos_of(fd) : -1;
    ssize_t r = real(fd, buf, n);
    if (watch && off >= 0)
        wrote(fd, off, r, n);
    return r;
}

ssize_t pwritev(int fd, const struct iovec *iov, int cnt, off_t off)
{
    static ssize_t (*real)(int, const struct iovec *, int, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pwritev");
    ssize_t r = real(fd, iov, cnt, off);
    wrote(fd, off, r, 0);
    return r;
}

ssize_t pwritev64(int fd, const struct iovec *iov, int cnt, off_t off)
{
    static ssize_t (*real)(int, const struct iovec *, int, off_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "pwritev64");
    ssize_t r = real(fd, iov, cnt, off);
    wrote(fd, off, r, 0);
    return r;
}

ssize_t writev(int fd, const struct iovec *iov, int cnt)
{
    static ssize_t (*real)(int, const struct iovec *, int);
    if (!real)
        real = dlsym(RTLD_NEXT, "writev");
    int watch = getenv("SECTOREIO_FILE") || getenv("SECTOREIO_CTL");
    off_t off = watch ? pos_of(fd) : -1;
    ssize_t r = real(fd, iov, cnt);
    if (watch && off >= 0)
        wrote(fd, off, r, 0);
    return r;
}

/* A range of address space is no longer what the records say (munmap, or a mapping made over it): cut it out of every
 * record. Whole records go; one that loses its head or tail is trimmed; one that loses its middle keeps its head (the
 * tail's pages go back to the real file, and are no longer followed). free and close run without `mu`. */
static void forget_range(char *addr, size_t len, int active)
{
    if (!atomic_load_explicit(&nmaps_a, memory_order_relaxed) || !len)
        return;
    char *ua = (char *)((uintptr_t)addr & ~(uintptr_t)(PG - 1));
    char *ub = (char *)(((uintptr_t)addr + len + PG - 1) & ~(uintptr_t)(PG - 1));
    for (int more = 1; more;) {
        struct {
            char *bad;
            int fd;
        } gone[32];
        int ng = 0;
        more = 0;
        pthread_mutex_lock(&mu);
        for (int i = 0; i < nmaps;) {
            struct emap *e = &maps[i];
            char *ea = e->addr, *eb = e->addr + ((e->len + PG - 1) & ~(size_t)(PG - 1));
            if (ub <= ea || eb <= ua) {
                i++;
            } else if ((ua <= ea && eb <= ub) || mut("nopartial") || (!active && !mut("stalerestore"))) { /* all of it (a record the kernel
                                                                                 * handed out again is stale whole: its rest may be
                                                                                 * another's memory by now, never mapped over) */
                if (ng == 32) {
                    more = 1;
                    break;
                }
                gone[ng].bad = e->bad, gone[ng].fd = e->fd, ng++;
                *e = maps[--nmaps];
            } else if (ua <= ea) { /* its head */
                size_t shift = (size_t)(ub - ea);
                e->addr += shift, e->off += shift, e->len = e->len > shift ? e->len - shift : 0;
                memmove(e->bad, e->bad + shift / PG, (e->len + PG - 1) / PG);
                i++;
            } else if (eb <= ub) { /* its tail */
                e->len = (size_t)(ua - ea);
                i++;
            } else { /* its middle */
                for (char *q = ub; q < eb; q += PG) {
                    size_t pg = (size_t)(q - ea) / PG;
                    if (e->bad[pg])
                        raw_mmap(q, PG, e->prot, e->flags | MAP_FIXED, e->fd, (off_t)e->off + (off_t)(pg * PG));
                }
                e->len = (size_t)(ua - ea);
                i++;
            }
        }
        atomic_store_explicit(&nmaps_a, nmaps, memory_order_relaxed);
        pthread_mutex_unlock(&mu);
        for (int i = 0; i < ng; i++) {
            free(gone[i].bad);
            close(gone[i].fd);
        }
    }
}

void *mmap(void *addr, size_t len, int prot, int flags, int fd, off_t off)
{
    if (!ready)
        return (void *)syscall(SYS_mmap, addr, len, prot, flags, fd, off);
    if ((flags & MAP_FIXED) && addr && !mut("noovlforget")) /* before the new pages exist: a sync in between would map
                                                              * the old file over them (as munmap does) */
        forget_range(addr, len, 1);
    void *p = do_mmap(addr, len, prot, flags, fd, off);
    if (p != MAP_FAILED && !(flags & MAP_FIXED) && !mut("noovlforget"))
        forget_range(p, len, 0); /* records of what this replaced (an unmap that did not go through the shim) */
    if (p == MAP_FAILED || fd < 0 || (flags & MAP_ANONYMOUS) || len == 0 || (off & (off_t)(PG - 1)) ||
        !getenv("SECTOREIO_MAP"))
        return p;
    char path[PATH_MAX];
    int k = fd_path(fd, path);
    if (!k)
        return p;
    char *bad = calloc((len + PG - 1) / PG, 1);
    int dfd = fcntl(fd, F_DUPFD_CLOEXEC, 3);
    int taken = 0;
    pthread_mutex_lock(&mu);
    cfg_update();
    /* with a control file the target can move to a file mapped earlier: record every mapping */
    if (cur.map && bad && dfd >= 0 && (!cur.set || getenv("SECTOREIO_CTL") || path_ends(path, (size_t)k, cur.file))) {
        if (nmaps >= NMAP)
            die("sectoreio: more than NMAP mappings to follow\n");
        struct emap *e = &maps[nmaps];
        e->bad = bad, e->fd = dfd;
        e->addr = p, e->len = len, e->prot = prot, e->flags = flags & ~MAP_FIXED, e->off = (unsigned long long)off;
        memcpy(e->path, path, (size_t)k + 1);
        nmaps++;
        atomic_store_explicit(&nmaps_a, nmaps, memory_order_relaxed);
        map_sync(e);
        taken = 1;
    }
    pthread_mutex_unlock(&mu);
    if (!taken) {
        free(bad);
        if (dfd >= 0)
            close(dfd);
    }
    return p;
}

void *mmap64(void *addr, size_t len, int prot, int flags, int fd, off_t off) __attribute__((alias("mmap")));

int munmap(void *addr, size_t len)
{
    if (!ready)
        return (int)syscall(SYS_munmap, addr, len);
    static int (*real)(void *, size_t);
    if (!real)
        real = dlsym(RTLD_NEXT, "munmap");
    if (!mut("nomunmapforget"))
        forget_range(addr, len, 1);
    return real(addr, len);
}

static int path_has(const char *env, const char *p)
{
    const char *f = getenv(env);
    if (!f || !p)
        return 0;
    size_t a = strlen(p), b = strlen(f);
    return a >= b && memcmp(p + a - b, f, b) == 0;
}

#define OPEN_SHIM(name)                                                                                     \
    int name(const char *p, int fl, ...)                                                                    \
    {                                                                                                       \
        static int (*real)(const char *, int, ...);                                                         \
        if (!real)                                                                                          \
            real = dlsym(RTLD_NEXT, #name);                                                                 \
        mode_t m = 0;                                                                                       \
        if (fl & (O_CREAT | O_TMPFILE)) {                                                                   \
            va_list v;                                                                                      \
            va_start(v, fl);                                                                                \
            m = va_arg(v, mode_t);                                                                          \
            va_end(v);                                                                                      \
        }                                                                                                   \
        if (path_has("SECTOREIO_OPEN_FAIL", p)) {                                                           \
            errno = ENXIO;                                                                                  \
            return -1;                                                                                      \
        }                                                                                                   \
        return real(p, fl, m);                                                                              \
    }
OPEN_SHIM(open)
OPEN_SHIM(open64)

#define STAT_SHIM(name, type)                                                                               \
    int name(const char *restrict p, type *restrict s)                                                      \
    {                                                                                                       \
        static int (*real)(const char *, type *);                                                           \
        if (!real)                                                                                          \
            real = dlsym(RTLD_NEXT, #name);                                                                 \
        int k = real(p, s);                                                                                 \
        if (k == 0 && path_has("SECTOREIO_BLK", p))                                                         \
            s->st_mode = (s->st_mode & ~S_IFMT) | S_IFBLK;                                                  \
        return k;                                                                                           \
    }
STAT_SHIM(stat, struct stat)
STAT_SHIM(stat64, struct stat64)
