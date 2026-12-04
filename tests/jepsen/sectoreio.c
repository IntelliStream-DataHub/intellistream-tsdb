/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * sectoreio: an LD_PRELOAD shim that makes one range of one file unreadable, as a latent sector error does: a pread
 * that touches [SECTOREIO_OFF, SECTOREIO_OFF + SECTOREIO_LEN) of the file whose path ends in SECTOREIO_FILE fails with
 * EIO; everything else is untouched. No control socket and no state: the environment is read at each call, so a test
 * sets it in a child it starts under the shim (tests/test_rawdisk.c). Writes are not touched (a rewrite of the bad
 * sector, as a repair does, succeeds as it would on a disk that remaps it).
 *
 * Two more, for a raw image that a test shows to tsdbd as a block device: SECTOREIO_BLK=SUFFIX makes stat() say the file
 * whose path ends in SUFFIX is a block device, and SECTOREIO_OPEN_FAIL=SUFFIX makes open() of it fail with ENXIO, as a
 * drive the kernel took offline does.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <sys/stat.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

static int hit(int fd, size_t n, off_t off)
{
    const char *f = getenv("SECTOREIO_FILE"), *o = getenv("SECTOREIO_OFF"), *l = getenv("SECTOREIO_LEN");
    if (!f || !o || !l)
        return 0;
    unsigned long long lo = strtoull(o, NULL, 10), len = strtoull(l, NULL, 10);
    if ((unsigned long long)off + n <= lo || (unsigned long long)off >= lo + len)
        return 0;
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t k = readlink(link, path, sizeof path - 1);
    if (k <= 0)
        return 0;
    path[k] = 0;
    size_t fl = strlen(f);
    return (size_t)k >= fl && memcmp(path + k - fl, f, fl) == 0;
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
