/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * test_crashfs: the power-loss shim (tests/jepsen/crashfs.c) itself, for the calls it must track.
 *
 * writev and pwritev of a file under CRASHFS_ROOT are writes like write and pwrite: a power loss can happen at one,
 * one waits for the lock while a power loss rolls back, and a rewrite in place made with one is lost (or put back)
 * at the power loss. The Raft log appends with pwritev; when the shim passed it through, a node's append ran on while
 * another thread's power loss truncated the log, left a hole of zeros under a later record, read the hole back and
 * stopped with "entry N does not decode" instead of losing power (jepsen-cluster meta,classes power 4, epoll).
 *
 * A file made on the inode of a removed one is a new file: a tmp file that met an injected EIO (its syncs lie from then on)
 * and was unlinked durably frees its inode (the kept-aside copy goes at the directory's fsync); a new file given that inode
 * inherited the lie, its fsync never counted, and the power loss at exit cut it to 0 bytes (test_chunk's eio sweep: an
 * acknowledged chunk). `reuse` makes that file and requires its bytes after the power loss; `reuse-open`, `reuse-unseen`
 * and `reuse-close` each leave one of the shim's three belts alone in the way (crashfs.c, its head). On tmpfs (/tmp here)
 * no inode is reused: the cases then run under /var/tmp, and say SKIPPED where no inode comes back.
 *
 * `fortified`: glibc's fortified headers call __open_2, __openat_2, __read_chk and __pread_chk where the source says open,
 * openat, read and pread (Ubuntu's compiler does it by default). The shim did not know those names, so on such a machine a
 * file opened with flags known only at run time (CLOCK, LOSSY, TIERS) was outside every power loss and EIO. The cases call
 * the four by name, whatever this file is compiled with.
 *
 * `differential`: the shim gives back the directory operations that no power loss can ask for any more (compact_dops). One
 * retired too many makes a power loss undo less than a real one could, and every crash test that runs under the shim would
 * go on passing. So random sequences of file and directory calls run twice, once with a shim that compacts at every operation
 * and once with one that never does, with the same seed for the power loss: the trees that are left must be the same.
 *
 * `lives`: CRASHFS_STATE, the page cache that outlives a process. A first process leaves a file and a name that it never synced
 * (it ends, it is killed, or its sync fails) and a second one loses the power. What the second one synced must be there and what
 * it did not must be gone; after a sync that failed no later sync helps, and POSIX_FADV_DONTNEED is what shows the disk. A shim
 * that forgets any of it lets a test of an open pass that relies on bytes which were never on the disk. And a process that writes
 * beside one that runs (crashfs_give, crashfs_take): each one's sync makes durable what the other wrote, and only a sync does.
 *
 *   test_crashfs [scratch dir]        (needs build/libcrashfs.so beside the binary)
 *   TSDB_CRASHFS_SEQS=N: sequences per mode of `differential` (default 1500)
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* syncfs */
#endif
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <spawn.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/magic.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#endif

#ifdef __linux__
#define SYNC_DATA(fd) fdatasync(fd)
#else /* macOS declares no fdatasync */
#define SYNC_DATA(fd) fsync(fd)
#endif

static char SELF[PATH_MAX], SHIM[PATH_MAX + 32];
static int failures;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                      \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

/* The child's steps under the shim: 512 bytes of 'A' synced, then (by `how`) a rewrite of them with 'B' through
 * pwritev ("pwritev"), an append of 'B' through writev ("writev") or nothing ("none"). */
static int child_reuse(const char *file, const char *how);
static int child_rmdir(const char *dir, const char *how);
static int child_tear_link(const char *dir, const char *how);
static int child_rename_hl(const char *dir, const char *how);
static int child_unlink_append(const char *dir, const char *how);
static int child_manyops(const char *dir);
static int child_manyops_rss(const char *dir, bool sibling);
static int child_random(const char *dir, unsigned long seed);
static int child_manyfiles(const char *dir);
static int child_oldname(const char *dir);
static int child_manyops_undo(const char *dir);
static int child_target(const char *dir, const char *how);
static int child_fortified(const char *file, const char *how);
static int child_lives(const char *file, const char *how);
static int child_beside(const char *file, const char *how);
static int child(const char *file, const char *how)
{
    if (!strncmp(how, "fort-", 5))
        return child_fortified(file, how);
    if (!strncmp(how, "reuse", 5))
        return child_reuse(file, how);
    if (!strncmp(how, "rmdir", 5))
        return child_rmdir(file, how);
    if (!strncmp(how, "tear-link", 9))
        return child_tear_link(file, how);
    if (!strncmp(how, "rename-", 7))
        return child_rename_hl(file, how);
    if (!strncmp(how, "ul-", 3))
        return child_unlink_append(file, how);
    if (!strcmp(how, "manyops"))
        return child_manyops(file);
    if (!strcmp(how, "manyops-rss") || !strcmp(how, "manyops-rss-sibling"))
        return child_manyops_rss(file, strcmp(how, "manyops-rss") != 0);
    if (!strncmp(how, "random:", 7))
        return child_random(file, strtoul(how + 7, NULL, 10));
    if (!strcmp(how, "oldname"))
        return child_oldname(file);
    if (!strcmp(how, "manyfiles"))
        return child_manyfiles(file);
    if (!strcmp(how, "manyops-undo"))
        return child_manyops_undo(file);
    if (!strncmp(how, "mdt-", 4))
        return child_target(file, how);
    if (!strncmp(how, "life", 4))
        return child_lives(file, how);
    if (!strncmp(how, "beside", 6))
        return child_beside(file, how);
    int fd = open(file, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return 3;
    char a[512], b[512];
    memset(a, 'A', sizeof a);
    memset(b, 'B', sizeof b);
    char d[PATH_MAX];
    snprintf(d, sizeof d, "%s", file);
    *strrchr(d, '/') = '\0';
    int dfd = open(d, O_RDONLY | O_DIRECTORY);
    if (dfd < 0 || pwrite(fd, a, sizeof a, 0) != (ssize_t)sizeof a || fsync(fd) != 0 || fsync(dfd) != 0)
        return 4; /* the name too is durable: only the rewrite below is not */
    struct iovec iov[2] = {{b, 200}, {b + 200, 312}};
    if (!strcmp(how, "pwritev") && pwritev(fd, iov, 2, 0) != 512)
        return 5;
    if (!strcmp(how, "writev") && (lseek(fd, 0, SEEK_END) != 512 || writev(fd, iov, 2) != 512))
        return 6;
    return 7; /* returns through exit(): CRASHFS_AT_EXIT loses the power there */
}

/* `file` (prefix "x": the only name CRASHFS_EIO_ONLY lets fail) meets the EIO and dies; then new files y<i> are made until
 * one has its inode, which is written and synced with its name (renamed to z first where its birth was unseen). By `how`,
 * one belt of the shim (tests/jepsen/crashfs.c, its head) or two stand between the dead file's record and the new one:
 *   reuse         x unlinked through the shim and its directory synced; y made through the shim's open (both belts)
 *   reuse-open    x removed by a raw unlink, unseen; y made through the shim's open (the renew on create alone)
 *   reuse-unseen  x unlinked durably; y made by a raw open, unseen, as mkstemp does (the drop at the unlink alone)
 *   reuse-close   x unlinked durably while open, then written (the EIO) and closed; y made by a raw open (the drop at
 *                 the close alone)
 * Prints the name of the file that must keep its 512 bytes. 7: done, 8: the file system gave none of 256 new files the
 * freed inode. */
#ifdef __linux__
static int child_reuse(const char *file, const char *how)
{
    char d[PATH_MAX];
    snprintf(d, sizeof d, "%s", file);
    *strrchr(d, '/') = '\0';
    bool raw_unlink = !strcmp(how, "reuse-open"), late = !strcmp(how, "reuse-close");
    bool unseen = !strcmp(how, "reuse-unseen") || late;
    int dfd = open(d, O_RDONLY | O_DIRECTORY);
    int fd = open(file, O_RDWR | O_CREAT | O_TRUNC, 0644);
    struct stat st;
    if (dfd < 0 || fd < 0 || fstat(fd, &st) != 0)
        return 3;
    char b[512];
    memset(b, 'B', sizeof b);
    if (late && (unlink(file) != 0 || fsync(dfd) != 0))
        return 5;
    if (pwrite(fd, b, sizeof b, 0) >= 0 || errno != EIO)
        return 4; /* the shim's EIO is due at the first write of x */
    close(fd);
    if (raw_unlink ? syscall(SYS_unlinkat, AT_FDCWD, file, 0) != 0 : !late && (unlink(file) != 0 || fsync(dfd) != 0))
        return 5;
    for (int i = 0; i < 256; i++) {
        char y[PATH_MAX + 16], z[PATH_MAX + 16];
        snprintf(y, sizeof y, "%s/y%d", d, i);
        snprintf(z, sizeof z, "%s/z", d);
        int yf = unseen ? (int)syscall(SYS_openat, AT_FDCWD, y, O_RDWR | O_CREAT | O_EXCL, 0644)
                        : open(y, O_RDWR | O_CREAT | O_EXCL, 0644);
        struct stat yst;
        if (yf < 0 || fstat(yf, &yst) != 0)
            return 6;
        if (yst.st_ino != st.st_ino) {
            close(yf);
            continue;
        }
        if (pwrite(yf, b, sizeof b, 0) != (ssize_t)sizeof b || fsync(yf) != 0)
            return 6;
        close(yf);
        if (unseen && rename(y, z) != 0)
            return 6;
        if (fsync(dfd) != 0)
            return 6;
        printf("%s\n", unseen ? z : y);
        fflush(stdout);
        return 7;
    }
    return 8;
}

#else
static int child_reuse(const char *file, const char *how)
{
    (void)file, (void)how;
    return 3;
}
#endif

static int make_synced_file(const char *path, int fill)
{
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return -1;
    char buf[512];
    memset(buf, fill, sizeof buf);
    if (pwrite(fd, buf, sizeof buf, 0) != (ssize_t)sizeof buf || fsync(fd) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

static int sync_dir(const char *dir)
{
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return -1;
    int rc = fsync(dfd);
    close(dfd);
    return rc;
}

static bool has_saved_artifact(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return true;
    bool found = false;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strncmp(e->d_name, ".crashfs_saved_", 15)) {
            found = true;
            break;
        }
    }
    closedir(d);
    return found;
}

static int child_rmdir(const char *dir, const char *how)
{
    if (!strcmp(how, "rmdir-tear")) {
        char d1[PATH_MAX + 32], a[PATH_MAX + 48], out[PATH_MAX + 32];
        snprintf(d1, sizeof d1, "%s/d1", dir);
        snprintf(a, sizeof a, "%s/d1/a", dir);
        snprintf(out, sizeof out, "%s/out", dir);
        if (mkdir(d1, 0755) != 0 || make_synced_file(a, 'A') != 0)
            return 3;
        if (sync_dir(d1) != 0 || sync_dir(dir) != 0)
            return 4;
        if (rename(a, out) != 0 || rmdir(d1) != 0)
            return 5;
        return 7;
    }
    if (!strcmp(how, "rmdir-fork")) {
        char d1[PATH_MAX + 32];
        snprintf(d1, sizeof d1, "%s/d1", dir);
        if (mkdir(d1, 0755) != 0 || sync_dir(dir) != 0)
            return 3;
        if (rmdir(d1) != 0)
            return 4;
        pid_t p = fork();
        if (p < 0)
            return 5;
        if (p == 0)
            exit(0); /* normal exit runs fini() in forked child; must not delete parent's saved dir */
        int st = 0;
        if (waitpid(p, &st, 0) != p || !WIFEXITED(st) || WEXITSTATUS(st) != 0)
            return 6;
        raise(SIGUSR2);
        int fd = open(dir, O_RDONLY | O_DIRECTORY);
        if (fd >= 0)
            close(fd);
        return 7; /* unreachable: power_loss() exits with 99 */
    }
    if (!strcmp(how, "rmdir-sib")) {
        char sib[PATH_MAX + 32];
        snprintf(sib, sizeof sib, "%s2", dir);
        if (rmdir(sib) != 0)
            return 4;
        return 7;
    }
    char d1[PATH_MAX + 32], d2[PATH_MAX + 32], d3[PATH_MAX + 32], d3in[PATH_MAX + 48];
    char d4[PATH_MAX + 32], d5[PATH_MAX + 32], d5sl[PATH_MAX + 34], f[PATH_MAX + 32];
    snprintf(d1, sizeof d1, "%s/d1", dir);
    snprintf(d2, sizeof d2, "%s/d2", dir);
    snprintf(d3, sizeof d3, "%s/d3", dir);
    snprintf(d3in, sizeof d3in, "%s/d3/inside", dir);
    snprintf(d4, sizeof d4, "%s/d4", dir);
    snprintf(d5, sizeof d5, "%s/d5", dir);
    snprintf(d5sl, sizeof d5sl, "%s/d5/", dir);
    snprintf(f, sizeof f, "%s/f", dir);
    if (mkdir(d1, 0755) != 0 || mkdir(d2, 0755) != 0 || mkdir(d3, 0755) != 0 || mkdir(d3in, 0755) != 0 ||
        mkdir(d4, 0755) != 0 || mkdir(d5, 0755) != 0 || make_synced_file(f, 'A') != 0)
        return 3;
    if (sync_dir(d3) != 0 || sync_dir(dir) != 0)
        return 4;
    if (rmdir(d3) == 0 || (errno != ENOTEMPTY && errno != EEXIST))
        return 5;
    if (rmdir(f) == 0 || errno != ENOTDIR)
        return 6;
    if (rmdir(d4) != 0 || sync_dir(dir) != 0)
        return 8;
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return 9;
    if (rmdir(d1) != 0 || unlinkat(dfd, "d2", AT_REMOVEDIR) != 0 || rmdir(d5sl) != 0) {
        close(dfd);
        return 10;
    }
    close(dfd);
    return 7;
}

static int child_tear_link(const char *dir, const char *how)
{
    if (!strcmp(how, "tear-link-dren")) {
        char d1[PATH_MAX + 32], d2[PATH_MAX + 32], a1[PATH_MAX + 48], l1[PATH_MAX + 48], a2[PATH_MAX + 48];
        snprintf(d1, sizeof d1, "%s/d1", dir);
        snprintf(d2, sizeof d2, "%s/d2", dir);
        snprintf(a1, sizeof a1, "%s/a", d1);
        snprintf(l1, sizeof l1, "%s/l", d1);
        snprintf(a2, sizeof a2, "%s/a", d2);
        if (mkdir(d1, 0755) != 0 || make_synced_file(a1, 'A') != 0)
            return 3;
        if (sync_dir(d1) != 0 || sync_dir(dir) != 0)
            return 4;
        if (link(a1, l1) != 0 || rename(d1, d2) != 0 || sync_dir(dir) != 0 || unlink(a2) != 0)
            return 5;
        return 7;
    }
    if (!strcmp(how, "tear-link-xdir")) {
        char s1[PATH_MAX + 32], s2[PATH_MAX + 32], a[PATH_MAX + 48], l[PATH_MAX + 48];
        snprintf(s1, sizeof s1, "%s/s1", dir);
        snprintf(s2, sizeof s2, "%s/s2", dir);
        snprintf(a, sizeof a, "%s/a", s1);
        snprintf(l, sizeof l, "%s/l", s2);
        if (mkdir(s1, 0755) != 0 || mkdir(s2, 0755) != 0 || make_synced_file(a, 'A') != 0)
            return 3;
        if (sync_dir(s1) != 0 || sync_dir(s2) != 0 || sync_dir(dir) != 0)
            return 4;
        if (link(a, l) != 0 || unlink(a) != 0)
            return 5;
        return 7;
    }
    char a[PATH_MAX + 32], l[PATH_MAX + 32];
    snprintf(a, sizeof a, "%s/a", dir);
    snprintf(l, sizeof l, "%s/l", dir);
    if (make_synced_file(a, 'A') != 0 || sync_dir(dir) != 0)
        return 3;
    if (link(a, l) != 0 || unlink(a) != 0)
        return 5;
    return 7;
}

static int child_rename_hl(const char *dir, const char *how)
{
    if (!strcmp(how, "rename-sym")) {
        char a[PATH_MAX + 32], s[PATH_MAX + 32];
        snprintf(a, sizeof a, "%s/a", dir);
        snprintf(s, sizeof s, "%s/s", dir);
        if (make_synced_file(a, 'A') != 0 || symlink(a, s) != 0 || sync_dir(dir) != 0)
            return 3;
        if (rename(s, a) != 0)
            return 4;
        return 7;
    }
    char a[PATH_MAX + 32], b[PATH_MAX + 32];
    snprintf(a, sizeof a, "%s/a", dir);
    snprintf(b, sizeof b, "%s/b", dir);
    if (make_synced_file(a, 'A') != 0 || link(a, b) != 0 || sync_dir(dir) != 0)
        return 3;
    if (rename(a, b) != 0)
        return 4;
    if (has_saved_artifact(dir))
        return 5;
    if (sync_dir(dir) != 0)
        return 6;
    if (has_saved_artifact(dir))
        return 8;
    return 7;
}

static int child_unlink_append(const char *dir, const char *how)
{
    char a[PATH_MAX + 32], b[PATH_MAX + 32], tail[512];
    snprintf(a, sizeof a, "%s/a", dir);
    snprintf(b, sizeof b, "%s/b", dir);
    memset(tail, 'B', sizeof tail);
    if (make_synced_file(a, 'A') != 0 || link(a, b) != 0 || sync_dir(dir) != 0)
        return 3;
    if (!strcmp(how, "ul-open")) {
        int fd = open(a, O_WRONLY | O_APPEND);
        if (fd < 0 || unlink(a) != 0 || sync_dir(dir) != 0)
            return 4;
        if (write(fd, tail, sizeof tail) != (ssize_t)sizeof tail)
            return 5;
        return 7;
    }
    int fb = open(b, O_WRONLY | O_APPEND);
    int fa = open(a, O_RDONLY);
    if (fb < 0 || fa < 0)
        return 4;
    close(fa);
    if (unlink(a) != 0 || sync_dir(dir) != 0) {
        close(fb);
        return 5;
    }
    if (write(fb, tail, sizeof tail) != (ssize_t)sizeof tail) {
        close(fb);
        return 6;
    }
    close(fb);
    return 7;
}

/* A directory fsync asks the shim for the present name of every pending directory operation, and each answer walked the
 * renames after it: with a long run's tens of thousands of pending creates and file renames the sync held the shim's lock
 * for seconds, and every thread of the process that touched a file waited behind it (a soak looked hung). Only a rename
 * of a directory can move a recorded path, so only those are walked. 20000 files made and renamed, then one fsync of the
 * directory; the walk now costs milliseconds (the old one 3 s on a fast CPU, growing with the square of the count), the bound is 1 s.
 * 7: done, 8: the sync took longer than the bound. */
static int child_manyops(const char *dir)
{
    enum { N = 20000, BOUND_MS = 1000 };
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return 3;
    char a[PATH_MAX + 32], b[PATH_MAX + 32];
    for (int i = 0; i < N; i++) {
        snprintf(a, sizeof a, "%s/f%d", dir, i);
        snprintf(b, sizeof b, "%s/g%d", dir, i);
        int fd = open(a, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0)
            return 4;
        close(fd);
        if (rename(a, b) != 0)
            return 5;
    }
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    if (fsync(dfd) != 0)
        return 6;
    clock_gettime(CLOCK_MONOTONIC, &t1);
    long ms = (t1.tv_sec - t0.tv_sec) * 1000 + (t1.tv_nsec - t0.tv_nsec) / 1000000;
    fprintf(stdout, "manyops: fsync of the directory %ld ms\n", ms);
    return ms < BOUND_MS ? 7 : 8;
}

/* More of the shim's environment for the next runs ("NAME=value", up to the first NULL). */
static const char *more_env[7];

/* The wait status of a child that did not exit (a signal) is in run_signal. */
static int run_signal;

static int run_ext(const char *dir, const char *file, const char *how, const char *prob, int warmup, bool tear,
                   unsigned long seed, int undo_one, bool at_exit)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[32], u[16];
        /* no quarantine: the shim's own frees go through the sanitizer, and manyops-rss measures what the process holds */
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:quarantine_size_mb=0:thread_local_quarantine_size_kb=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%lu", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", prob, 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", at_exit ? "1" : "0", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (tear)
            setenv("CRASHFS_TEAR", "1", 1);
        else
            unsetenv("CRASHFS_TEAR");
        if (undo_one >= 0) {
            snprintf(u, sizeof u, "%d", undo_one);
            setenv("CRASHFS_UNDO_ONE", u, 1);
        } else {
            unsetenv("CRASHFS_UNDO_ONE");
        }
        if (!strncmp(how, "reuse", 5)) {
            setenv("CRASHFS_MODE", "eio", 1);
            setenv("CRASHFS_EIO_ONLY", "x", 1);
            char out[PATH_MAX + 16];
            snprintf(out, sizeof out, "%s/reuse.out", dir);
            int o = open(out, O_WRONLY | O_CREAT | O_TRUNC, 0644); /* before the exec: the shim never sees it opened */
            if (o >= 0)
                dup2(o, 1);
        }
        for (size_t i = 0; i < sizeof more_env / sizeof *more_env && more_env[i]; i++)
            putenv((char *)more_env[i]);
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0)
            dup2(null, 2);
        execl(SELF, "test_crashfs", "--child", file, how, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    run_signal = 0;
    if (pid < 0 || waitpid(pid, &st, 0) != pid)
        return -1;
    if (!WIFEXITED(st)) {
        run_signal = WIFSIGNALED(st) ? WTERMSIG(st) : 0;
        return -1;
    }
    return WEXITSTATUS(st);
}

static int run(const char *dir, const char *file, const char *how, const char *prob, int warmup)
{
    return run_ext(dir, file, how, prob, warmup, false, 1, -1, true);
}

/* A rewrite in place through pwritev is not durable without a sync: the power loss at exit takes it back. */
static void rewrite_lost(const char *dir)
{
    char f[PATH_MAX + 16];
    snprintf(f, sizeof f, "%s/rw", dir);
    CHECK(run(dir, f, "pwritev", "0", 0) == 7);
    char got[512];
    memset(got, 0, sizeof got);
    int fd = open(f, O_RDONLY);
    CHECK(fd >= 0 && pread(fd, got, sizeof got, 0) == (ssize_t)sizeof got);
    if (fd >= 0)
        close(fd);
    int bs = 0;
    for (size_t i = 0; i < sizeof got; i++)
        bs += got[i] == 'B';
    if (bs) {
        fprintf(stderr, "pwritev: %d bytes of the unsynced rewrite survived the power loss\n", bs);
        failures++;
    }
}

/* writev counts as an operation: with the warmup set to the operations of the run without it, the power fails at it */
static void writev_counts(const char *dir)
{
    char f[PATH_MAX + 16];
    snprintf(f, sizeof f, "%s/wv", dir);
    int k = -1;
    for (int w = 0; w < 64 && k < 0; w++)
        if (run(dir, f, "none", "1", w) == 7)
            k = w;
    CHECK(k > 0);
    if (k <= 0)
        return;
    int rc = run(dir, f, "writev", "1", k);
    if (rc != 99) {
        fprintf(stderr, "writev: the power did not fail at it (the child ended with %d, warmup %d)\n", rc, k);
        failures++;
    }
}

/* The file on the reused inode keeps its synced bytes through the power loss at exit, for each way of `how`. tmpfs never
 * reuses an inode number, so where the scratch directory is one the cases run in a directory of their own under /var/tmp;
 * where no inode comes back they say that they are skipped. */
#ifdef __linux__
static void inode_reuse_one(const char *top, const char *how)
{
    char dir[PATH_MAX + 32], f[PATH_MAX + 48];
    snprintf(dir, sizeof dir, "%s/%s", top, how);
    if (mkdir(dir, 0755) != 0) {
        fprintf(stderr, "%s: mkdir %s: %s\n", how, dir, strerror(errno));
        failures++;
        return;
    }
    snprintf(f, sizeof f, "%s/x", dir);
    int rc = run(dir, f, how, "1", 0);
    if (rc == 8) {
        printf("test_crashfs: %s SKIPPED: the file system of %s gave the freed inode to none of 256 new files\n", how, dir);
        return;
    }
    if (rc != 7) {
        fprintf(stderr, "%s: the child ended with %d\n", how, rc);
        failures++;
        return;
    }
    char of[PATH_MAX + 64], yn[PATH_MAX + 64] = "";
    snprintf(of, sizeof of, "%s/reuse.out", dir);
    FILE *o = fopen(of, "r");
    if (!o || !fgets(yn, sizeof yn, o))
        yn[0] = '\0';
    if (o)
        fclose(o);
    yn[strcspn(yn, "\n")] = '\0';
    struct stat st;
    if (!yn[0] || stat(yn, &st) != 0 || st.st_size != 512) {
        fprintf(stderr, "%s: %s, made on the inode of a removed file that met an EIO and synced with its name, has %lld "
                        "bytes after the power loss, not 512\n",
                how, yn, !yn[0] || stat(yn, &st) != 0 ? -1LL : (long long)st.st_size);
        failures++;
    }
}

static void inode_reuse(const char *dir)
{
    struct statfs sf;
    char own[PATH_MAX] = "";
    const char *top = dir;
    if (statfs(dir, &sf) == 0 && sf.f_type == TMPFS_MAGIC) {
        snprintf(own, sizeof own, "/var/tmp/test_crashfs_reuse.XXXXXX");
        if (!mkdtemp(own)) {
            printf("test_crashfs: reuse SKIPPED: %s is tmpfs (no inode is reused) and /var/tmp has no room: %s\n", dir,
                   strerror(errno));
            return;
        }
        top = own;
    }
    const char *hows[] = {"reuse", "reuse-open", "reuse-unseen", "reuse-close"};
    for (size_t i = 0; i < sizeof hows / sizeof *hows; i++)
        inode_reuse_one(top, hows[i]);
    if (own[0]) {
        char cmd[PATH_MAX + 16];
        snprintf(cmd, sizeof cmd, "rm -rf '%s'", own);
        if (system(cmd) != 0) {
        }
    }
}

#else
static void inode_reuse(const char *dir) { (void)dir; }
#endif

static bool check_file_512a(const char *path)
{
    char got[1024];
    int fd = open(path, O_RDONLY);
    if (fd < 0)
        return false;
    ssize_t n = read(fd, got, sizeof got);
    close(fd);
    if (n != 512)
        return false;
    for (int i = 0; i < 512; i++)
        if (got[i] != 'A')
            return false;
    return true;
}

static void rmdir_rollback(const char *top)
{
    char dir[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/rmdir_rb", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "rmdir", "0", 0, false, 1, -1, true) == 7);
    char d1[PATH_MAX + 48], d2[PATH_MAX + 48], d3in[PATH_MAX + 64], d4[PATH_MAX + 48], d5[PATH_MAX + 48], f[PATH_MAX + 48];
    snprintf(d1, sizeof d1, "%s/d1", dir);
    snprintf(d2, sizeof d2, "%s/d2", dir);
    snprintf(d3in, sizeof d3in, "%s/d3/inside", dir);
    snprintf(d4, sizeof d4, "%s/d4", dir);
    snprintf(d5, sizeof d5, "%s/d5", dir);
    snprintf(f, sizeof f, "%s/f", dir);
    struct stat st;
    CHECK(stat(d1, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(stat(d2, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(stat(d5, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(stat(d3in, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(stat(d4, &st) != 0 && errno == ENOENT);
    CHECK(check_file_512a(f));
    CHECK(!has_saved_artifact(dir));

    /* normal exit without CRASHFS_AT_EXIT cleans up unsynced .crashfs_saved_* entries */
    snprintf(dir, sizeof dir, "%s/rmdir_fini", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "rmdir", "0", 0, false, 1, -1, false) == 7);
    snprintf(d1, sizeof d1, "%s/d1", dir);
    snprintf(d2, sizeof d2, "%s/d2", dir);
    snprintf(d3in, sizeof d3in, "%s/d3/inside", dir);
    snprintf(d4, sizeof d4, "%s/d4", dir);
    snprintf(d5, sizeof d5, "%s/d5", dir);
    snprintf(f, sizeof f, "%s/f", dir);
    CHECK(stat(d1, &st) != 0 && errno == ENOENT);
    CHECK(stat(d2, &st) != 0 && errno == ENOENT);
    CHECK(stat(d4, &st) != 0 && errno == ENOENT);
    CHECK(stat(d5, &st) != 0 && errno == ENOENT);
    CHECK(stat(d3in, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(check_file_512a(f));
    CHECK(!has_saved_artifact(dir));

    /* CRASHFS_TEAR: undoing rename(d1/a, out) must also undo rmdir(d1) via name_inside_cut */
    for (int u = 0; u <= 2; u++) {
        snprintf(dir, sizeof dir, "%s/rmdir_tear_u%d", top, u);
        CHECK(mkdir(dir, 0755) == 0);
        CHECK(run_ext(dir, dir, "rmdir-tear", "0", 0, true, 1, u, true) == 7);
        char a[PATH_MAX + 64], out[PATH_MAX + 48];
        snprintf(d1, sizeof d1, "%s/d1", dir);
        snprintf(a, sizeof a, "%s/d1/a", dir);
        snprintf(out, sizeof out, "%s/out", dir);
        if (u == 0) {
            CHECK(stat(d1, &st) == 0 && S_ISDIR(st.st_mode));
            CHECK(check_file_512a(a));
            CHECK(access(out, F_OK) != 0 && errno == ENOENT);
            CHECK(!has_saved_artifact(d1));
        } else if (u == 1) {
            CHECK(stat(d1, &st) == 0 && S_ISDIR(st.st_mode));
            CHECK(access(a, F_OK) != 0 && errno == ENOENT);
            CHECK(check_file_512a(out));
        } else {
            CHECK(stat(d1, &st) != 0 && errno == ENOENT);
            CHECK(check_file_512a(out));
        }
        CHECK(!has_saved_artifact(dir));
    }

    /* forked child normal exit must not delete parent's .crashfs_saved_* backup */
    snprintf(dir, sizeof dir, "%s/rmdir_fork", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "rmdir-fork", "0", 0, false, 1, -1, false) == 99);
    snprintf(d1, sizeof d1, "%s/d1", dir);
    CHECK(stat(d1, &st) == 0 && S_ISDIR(st.st_mode));
    CHECK(!has_saved_artifact(dir));

    /* sibling path sharing prefix with CRASHFS_ROOT must not be tracked */
    char sib[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/rmdir_sib", top);
    snprintf(sib, sizeof sib, "%s/rmdir_sib2", top);
    CHECK(mkdir(dir, 0755) == 0 && mkdir(sib, 0755) == 0);
    CHECK(run_ext(dir, dir, "rmdir-sib", "0", 0, false, 1, -1, true) == 7);
    CHECK(stat(sib, &st) != 0 && errno == ENOENT);
    CHECK(!has_saved_artifact(top));
}

static void check_tear_link_one(const char *dir, const char *how, int mode, unsigned long sd, int undo_one)
{
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, how, "0", 0, true, sd, undo_one, true) == 7);
    char a[PATH_MAX + 64], l[PATH_MAX + 64];
    snprintf(a, sizeof a, mode == 1 ? "%s/s1/a" : mode == 2 ? "%s/d2/a" : "%s/a", dir);
    snprintf(l, sizeof l, mode == 1 ? "%s/s2/l" : mode == 2 ? "%s/d2/l" : "%s/l", dir);
    bool ha = access(a, F_OK) == 0, hl = access(l, F_OK) == 0;
    if (undo_one == 0)
        CHECK(ha && !hl);
    else if (undo_one == 1)
        CHECK(ha && hl);
    else if (undo_one == 2)
        CHECK(!ha && hl);
    else
        CHECK(ha || hl);
    CHECK(!ha || check_file_512a(a));
    CHECK(!hl || check_file_512a(l));
    CHECK(!has_saved_artifact(dir));
    if (mode == 1) {
        char s1[PATH_MAX + 64], s2[PATH_MAX + 64];
        snprintf(s1, sizeof s1, "%s/s1", dir);
        snprintf(s2, sizeof s2, "%s/s2", dir);
        CHECK(!has_saved_artifact(s1));
        CHECK(!has_saved_artifact(s2));
    } else if (mode == 2) {
        char d2[PATH_MAX + 64];
        snprintf(d2, sizeof d2, "%s/d2", dir);
        CHECK(!has_saved_artifact(d2));
    }
}

static void tear_link_unlink(const char *top)
{
    const char *hows[] = {"tear-link", "tear-link-xdir", "tear-link-dren"};
    for (int h = 0; h < 3; h++) {
        for (int u = 0; u <= 2; u++) {
            char dir[PATH_MAX + 48];
            snprintf(dir, sizeof dir, "%s/tl_%d_u%d", top, h, u);
            check_tear_link_one(dir, hows[h], h, 1, u);
        }
        for (unsigned long sd = 1; sd <= 32; sd++) {
            char dir[PATH_MAX + 48];
            snprintf(dir, sizeof dir, "%s/tl_%d_s%lu", top, h, sd);
            check_tear_link_one(dir, hows[h], h, sd, -1);
        }
    }
}

static void rename_hardlink(const char *top)
{
    for (int ae = 0; ae <= 1; ae++) {
        char dir[PATH_MAX + 32];
        snprintf(dir, sizeof dir, "%s/rhl_%d", top, ae);
        CHECK(mkdir(dir, 0755) == 0);
        CHECK(run_ext(dir, dir, "rename-hl", "0", 0, false, 1, -1, ae != 0) == 7);
        char a[PATH_MAX + 48], b[PATH_MAX + 48];
        snprintf(a, sizeof a, "%s/a", dir);
        snprintf(b, sizeof b, "%s/b", dir);
        CHECK(check_file_512a(a));
        CHECK(check_file_512a(b));
        CHECK(!has_saved_artifact(dir));

        /* rename(symlink_to_a, a) is NOT a no-op: lstat differs from stat */
        snprintf(dir, sizeof dir, "%s/rsym_%d", top, ae);
        CHECK(mkdir(dir, 0755) == 0);
        CHECK(run_ext(dir, dir, "rename-sym", "0", 0, false, 1, -1, ae != 0) == 7);
        snprintf(a, sizeof a, "%s/a", dir);
        snprintf(b, sizeof b, "%s/s", dir);
        struct stat sa, sb;
        if (ae) {
            CHECK(lstat(a, &sa) == 0 && S_ISREG(sa.st_mode));
            CHECK(check_file_512a(a));
            CHECK(lstat(b, &sb) == 0 && S_ISLNK(sb.st_mode));
        } else {
            CHECK(lstat(a, &sa) == 0 && S_ISLNK(sa.st_mode));
            CHECK(lstat(b, &sb) != 0 && errno == ENOENT);
        }
        CHECK(!has_saved_artifact(dir));
    }
}

static void unlink_first_append(const char *top)
{
    const char *hows[] = {"ul-open", "ul-closed"};
    for (size_t i = 0; i < 2; i++) {
        char dir[PATH_MAX + 32];
        snprintf(dir, sizeof dir, "%s/%s", top, hows[i]);
        CHECK(mkdir(dir, 0755) == 0);
        CHECK(run_ext(dir, dir, hows[i], "0", 0, false, 1, -1, true) == 7);
        char a[PATH_MAX + 48], b[PATH_MAX + 48];
        snprintf(a, sizeof a, "%s/a", dir);
        snprintf(b, sizeof b, "%s/b", dir);
        CHECK(access(a, F_OK) != 0 && errno == ENOENT);
        CHECK(check_file_512a(b));
    }
}

static long anon_kb(void)
{
    long kb = -1;
    FILE *f = fopen("/proc/self/status", "r");
    char line[256];
    while (f && fgets(line, sizeof line, f))
        if (sscanf(line, "RssAnon: %ld kB", &kb) == 1)
            break;
    if (f)
        fclose(f);
    return kb;
}

/* The shim kept a record of every directory operation for ever, 16 KB of memory each, durable or not: a soak (72 h)
 * under it grew by gigabytes an hour, tsdbd of every node. A directory fsync retires the operations it made durable.
 * 60000 files made, renamed and unlinked with a directory fsync every 100 (180000 operations), and the process's own
 * anonymous memory read after the first 10000 files and at the end: it must not have grown by 1 MB.
 * With `sibling`, a file made before all of them in a directory that is never synced, as a server's probe files are
 * (disk<i>/PROBE): its operation is never durable, and for as long as that held back every rename after it the memory grew
 * with them (by 11 MB here, and without an end in a soak).
 * 7: done, 8: it grew. */
static int child_manyops_rss(const char *dir, bool sibling)
{
    enum { WARM = 10000, N = 60000, LIMIT_KB = 1024 };
#ifdef PR_SET_THP_DISABLE
    /* where huge pages are "always", one more small allocation can add 2 MiB at once: twice the limit, and no growth */
    (void)prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);
#endif
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return 3;
    char a[PATH_MAX + 32], b[PATH_MAX + 32];
    if (sibling) {
        snprintf(a, sizeof a, "%s/disk1", dir);
        snprintf(b, sizeof b, "%s/disk1/PROBE", dir);
        int fd = mkdir(a, 0755) == 0 && fsync(dfd) == 0 ? open(b, O_RDWR | O_CREAT | O_EXCL, 0644) : -1;
        if (fd < 0)
            return 3;
        close(fd);
    }
    long warm = -1;
    for (int i = 0; i < N; i++) {
        snprintf(a, sizeof a, "%s/f%d", dir, i);
        snprintf(b, sizeof b, "%s/g%d", dir, i);
        int fd = open(a, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0)
            return 4;
        close(fd);
        if (rename(a, b) != 0 || unlink(b) != 0)
            return 5;
        if (i % 100 == 99 && fsync(dfd) != 0)
            return 6;
        if (i == WARM)
            warm = anon_kb();
    }
    long kb = anon_kb();
    fprintf(stdout, "manyops-rss%s: %ld kB of anonymous memory after %d directory operations, %ld kB after %d\n",
            sibling ? "-sibling" : "", warm, 3 * WARM, kb, 3 * N);
    return warm >= 0 && kb >= 0 && kb - warm < LIMIT_KB ? 7 : 8;
}

/* A file made in directory z, not synced; z is renamed to sub/z, not synced; a file takes the name z and is renamed to c, which is
 * synced. The power loss puts the directory back to z and then takes its new file away: the rename of the file z moved no
 * path inside the directory z. (The shim took it for one, looked for c/new and left z/new, which no sync ever covered.) */
static int child_oldname(const char *dir)
{
    char z[PATH_MAX + 32], p[PATH_MAX + 32];
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    snprintf(z, sizeof z, "%s/z", dir);
    snprintf(p, sizeof p, "%s/sub", dir);
    if (dfd < 0 || mkdir(z, 0755) != 0 || mkdir(p, 0755) != 0 || fsync(dfd) != 0)
        return 3;
    snprintf(p, sizeof p, "%s/z/new", dir);
    int fd = open(p, O_RDWR | O_CREAT, 0644);
    snprintf(p, sizeof p, "%s/sub/z", dir);
    if (fd < 0 || close(fd) != 0 || rename(z, p) != 0)
        return 4;
    fd = open(z, O_RDWR | O_CREAT, 0644);
    snprintf(p, sizeof p, "%s/c", dir);
    if (fd < 0 || close(fd) != 0 || rename(z, p) != 0 || fsync(dfd) != 0)
        return 5;
    return 7;
}

/* 100 files made and kept, each written, not synced; with the shim's table limited to 64 (CRASHFS_MAX_FILES). */
static int child_manyfiles(const char *dir)
{
    char a[PATH_MAX + 32];
    for (int i = 0; i < 100; i++) {
        snprintf(a, sizeof a, "%s/f%d", dir, i);
        int fd = open(a, O_RDWR | O_CREAT, 0644);
        if (fd < 0 || write(fd, "x", 1) != 1)
            return 3;
        close(fd);
    }
    return 7;
}

/* Retiring the durable operations must not change what a power loss undoes: 12000 durable file creates and renames (the
 * record is compacted several times), beside one create in the directory `sub` that is never synced (its operation stays
 * the oldest not durable one, and every rename after it stays on the list), then one create and a rename that no
 * fsync made durable. The power loss at exit must take those back and keep the 12000. */
static int child_manyops_undo(const char *dir)
{
    enum { N = 12000 };
    char a[PATH_MAX + 32], b[PATH_MAX + 32];
    snprintf(a, sizeof a, "%s/sub/u0", dir);
    int fd = open(a, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return 3;
    close(fd);
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    if (dfd < 0)
        return 3;
    snprintf(a, sizeof a, "%s/sub", dir); /* the rename of the directory is durable, the create inside it is not: the record */
    snprintf(b, sizeof b, "%s/sub2", dir); /* of that create must follow the rename for as long as the create is not durable */
    if (rename(a, b) != 0 || fsync(dfd) != 0)
        return 5;
    for (int i = 0; i < N; i++) {
        snprintf(a, sizeof a, "%s/f%d", dir, i);
        snprintf(b, sizeof b, "%s/g%d", dir, i);
        fd = open(a, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0)
            return 4;
        close(fd);
        if (rename(a, b) != 0)
            return 5;
        if (i % 100 == 99 && fsync(dfd) != 0)
            return 6;
    }
    snprintf(a, sizeof a, "%s/u1", dir);
    snprintf(b, sizeof b, "%s/u2", dir);
    fd = open(a, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return 9;
    close(fd);
    if (rename(a, b) != 0)
        return 5;
    return 7;
}

static void old_name(const char *top)
{
    char dir[PATH_MAX + 16], p[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/oldname", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "oldname", "0", 0, false, 1, -1, true) == 7);
    snprintf(p, sizeof p, "%s/z", dir);
    CHECK(access(p, F_OK) == 0);
    snprintf(p, sizeof p, "%s/z/new", dir);
    CHECK(access(p, F_OK) != 0);
    snprintf(p, sizeof p, "%s/c", dir);
    CHECK(access(p, F_OK) == 0);
}

static void many_ops(const char *top)
{
    char dir[PATH_MAX + 16];
    snprintf(dir, sizeof dir, "%s/manyops", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "manyops", "0", 0, false, 1, -1, false) == 7);

    for (int k = 0; k < 4; k++) { /* with and without CRASHFS_TEAR, which asks for more of the records */
        const char *how = k & 1 ? "manyops-rss-sibling" : "manyops-rss";
        char rd[PATH_MAX + 64];
        snprintf(rd, sizeof rd, "%s/%s%s", top, how, k & 2 ? "-tear" : "");
        CHECK(mkdir(rd, 0755) == 0);
        int rc = run_ext(rd, rd, how, "0", 0, (k & 2) != 0, 1, -1, false);
        if (rc != 7) {
            fprintf(stderr, "%s%s: ended with %d (8: the shim's memory grows with the operations)\n", how,
                    k & 2 ? ", CRASHFS_TEAR" : "", rc);
            failures++;
        }
    }

    char p[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/manyops-undo", top);
    CHECK(mkdir(dir, 0755) == 0);
    snprintf(p, sizeof p, "%s/sub", dir);
    CHECK(mkdir(p, 0755) == 0);
    CHECK(run_ext(dir, dir, "manyops-undo", "0", 0, false, 1, -1, true) == 7);
    snprintf(p, sizeof p, "%s/g0", dir);
    CHECK(access(p, F_OK) == 0);
    snprintf(p, sizeof p, "%s/g11999", dir);
    CHECK(access(p, F_OK) == 0);
    snprintf(p, sizeof p, "%s/u1", dir);
    CHECK(access(p, F_OK) != 0);
    snprintf(p, sizeof p, "%s/u2", dir);
    CHECK(access(p, F_OK) != 0);
    snprintf(p, sizeof p, "%s/sub2", dir); /* the durable directory rename stays, the create inside it never was durable */
    CHECK(access(p, F_OK) == 0);
    snprintf(p, sizeof p, "%s/sub2/u0", dir);
    CHECK(access(p, F_OK) != 0);
}

/* At its limits the shim ends the process loudly: one that went on and tracked no more files would undo nothing of them at a
 * power loss, and the test on top of it would prove nothing. Before it gives up for want of room for the paths it gives
 * back what it can. */
static void at_the_limits(const char *top)
{
    char dir[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/manyfiles", top);
    CHECK(mkdir(dir, 0755) == 0);
    CHECK(run_ext(dir, dir, "manyfiles", "0", 0, false, 1, -1, true) == 7); /* the limit is what ends it below */
    for (int i = 0; i < 100; i++) {
        char p[PATH_MAX + 64];
        snprintf(p, sizeof p, "%s/f%d", dir, i);
        CHECK(access(p, F_OK) != 0);
    }
    more_env[0] = "CRASHFS_MAX_FILES=64";
    snprintf(dir, sizeof dir, "%s/manyfiles-64", top);
    CHECK(mkdir(dir, 0755) == 0);
    int rc = run_ext(dir, dir, "manyfiles", "0", 0, false, 1, -1, true);
    if (rc != -1 || run_signal != SIGABRT) {
        fprintf(stderr, "manyfiles: 100 files with room for 64 ended with status %d, signal %d, not by an abort: the files "
                        "past the limit were not tracked\n", rc, run_signal);
        failures++;
    }
    /* 180000 operations, all soon durable, with room for the paths of about 1000: fewer than start a compaction */
    more_env[0] = "CRASHFS_ARENA_MAX=262144";
    snprintf(dir, sizeof dir, "%s/arena", top);
    CHECK(mkdir(dir, 0755) == 0);
    rc = run_ext(dir, dir, "manyops-rss", "0", 0, false, 1, -1, false);
    if (rc != 7) {
        fprintf(stderr, "arena: ended with status %d, signal %d: the shim gave up without giving back the durable "
                        "operations\n", rc, run_signal);
        failures++;
    }
    more_env[0] = NULL;
}

/* ---------------------------------------------------------- differential */

static uint64_t rnd_state;
static unsigned rnd(unsigned n)
{
    rnd_state ^= rnd_state << 13;
    rnd_state ^= rnd_state >> 7;
    rnd_state ^= rnd_state << 17;
    return (unsigned)((rnd_state >> 20) % n);
}

/* A random path: few names, used for files and directories alike, up to three deep, so that names are taken again, moved along
 * by the rename of a directory above them, and lie in a directory that has gone. */
static void rnd_path(const char *dir, char *out, size_t n)
{
    static const char *const names[] = {"a", "b", "c", "x", "y", "z"};
    int depth = rnd(8) < 4 ? 1 : rnd(4) < 3 ? 2 : 3;
    size_t at = (size_t)snprintf(out, n, "%s", dir);
    for (int i = 0; i < depth; i++) /* directories are mostly x, y and z, files mostly a, b and c */
        at += (size_t)snprintf(out + at, n - at, "/%s", names[i < depth - 1 ? 3 + rnd(3) : rnd(6) ? rnd(3) : 3 + rnd(3)]);
}

static void rnd_dir(const char *dir, char *out, size_t n)
{
    int depth = (int)rnd(3);
    size_t at = (size_t)snprintf(out, n, "%s", dir);
    for (int i = 0; i < depth; i++)
        at += (size_t)snprintf(out + at, n - at, "/%c", (char)('x' + rnd(3)));
}

static void rnd_sync_dir(const char *p)
{
    int d = open(p, O_RDONLY | O_DIRECTORY);
    if (d >= 0) {
        fsync(d);
        close(d);
    }
}

/* Calls that chance does not put together: a synced file with a second name is truncated, renamed and used through the other
 * name; then the directory of the first is synced, which makes the rename durable but (the shim knows the file by its other
 * name) not the truncation. What is left of the sequence may move or remove any of these names. */
static void rnd_trunc_linked(const char *dir)
{
    char d1[PATH_MAX], d2[PATH_MAX], p[PATH_MAX + 64], q[PATH_MAX + 64], r[PATH_MAX + 64];
    rnd_dir(dir, d1, sizeof d1);
    rnd_dir(dir, d2, sizeof d2);
    snprintf(p, sizeof p, "%s/%c", d1, (char)('a' + rnd(3)));
    snprintf(r, sizeof r, "%s/%c", d1, (char)('a' + rnd(3)));
    snprintf(q, sizeof q, "%s/%c", d2, (char)('a' + rnd(3)));
    char buf[700];
    memset(buf, '1', sizeof buf);
    int fd = open(p, O_RDWR | O_CREAT, 0644);
    if (fd < 0)
        return;
    if (write(fd, buf, sizeof buf) > 0)
        fsync(fd);
    close(fd);
    unlink(q);
    if (link(p, q) != 0)
        return;
    rnd_sync_dir(d1);
    rnd_sync_dir(d2);
    memset(buf, '2', sizeof buf);
    fd = open(p, O_RDWR | O_TRUNC);
    if (fd >= 0 && write(fd, buf, 1 + rnd(sizeof buf)) < 0) {
    }
    close(fd);
    if (rename(p, r) == 0 && (fd = open(q, O_RDONLY)) >= 0)
        close(fd);
    rnd_sync_dir(d1);
    if (rnd(2))
        unlink(q);
}

/* A random sequence of the calls the shim tracks, drawn from `seed` alone; many of them fail, which is the same in every run.
 * The power is lost at exit. */
static int child_random(const char *dir, unsigned long seed)
{
    rnd_state = (seed + 1) * 0x9e3779b97f4a7c15ull;
    for (int i = 0; i < 8; i++)
        rnd(2);
    int fds[6] = {-1, -1, -1, -1, -1, -1};
    char p[PATH_MAX + 64], q[PATH_MAX + 64], buf[1536];
    int nops = 30 + (int)rnd(170);
    /* a sequence that syncs its directories often has few operations that are not durable, one that does it seldom has many */
    unsigned dsync = 4 + rnd(24);
    for (int i = 0; i < nops; i++) {
        memset(buf, 'A' + (int)rnd(26), sizeof buf);
        int *fd = &fds[rnd(6)];
        unsigned k = rnd(100);
        if (k < dsync) {
            rnd_dir(dir, p, sizeof p);
            rnd_sync_dir(p);
        } else if (k < 45) {
            static const int flags[] = {O_CREAT, O_CREAT, O_CREAT | O_TRUNC, O_CREAT | O_TRUNC,
                                        O_TRUNC, 0,       O_CREAT | O_EXCL,  O_CREAT | O_APPEND};
            rnd_path(dir, p, sizeof p);
            if (*fd >= 0)
                close(*fd);
            *fd = open(p, O_RDWR | flags[rnd(sizeof flags / sizeof *flags)], 0644);
            if (*fd >= 0 && rnd(3) && write(*fd, buf, 1 + rnd(sizeof buf)) > 0 && rnd(2))
                fsync(*fd);
        } else if (k < 50) {
            if (*fd >= 0 && write(*fd, buf, 1 + rnd(sizeof buf)) < 0) {
            }
        } else if (k < 55) {
            if (*fd >= 0 && pwrite(*fd, buf, 1 + rnd(sizeof buf), rnd(2048)) < 0) {
            }
        } else if (k < 57) {
            if (*fd >= 0 && ftruncate(*fd, rnd(2048)) != 0) {
            }
        } else if (k < 62) {
            if (*fd >= 0 && (rnd(2) ? fsync(*fd) : SYNC_DATA(*fd)) != 0) {
            }
        } else if (k < 77) {
            rnd_path(dir, p, sizeof p);
            rnd_path(dir, q, sizeof q);
            if (rename(p, q) != 0) {
            }
        } else if (k < 82) { /* a directory, mostly */
            rnd_dir(dir, p, sizeof p);
            rnd_dir(dir, q, sizeof q);
            if (strcmp(p, dir) && strcmp(q, dir) && rename(p, q) != 0) {
            }
        } else if (k < 87) {
            rnd_path(dir, p, sizeof p);
            unlink(p);
        } else if (k < 89) {
            rnd_dir(dir, p, sizeof p);
            if (strcmp(p, dir))
                rmdir(p);
        } else if (k < 95) {
            rnd_dir(dir, p, sizeof p);
            if (strcmp(p, dir))
                mkdir(p, 0755);
        } else if (k < 98) {
            rnd_path(dir, p, sizeof p);
            rnd_path(dir, q, sizeof q);
            if (link(p, q) != 0) {
            }
        } else if (k < 99) {
            rnd_trunc_linked(dir);
        } else if (rnd(4) == 0 && *fd >= 0) {
#ifdef __linux__
            syncfs(*fd);
#endif
        }
    }
    return 7;
}

/* One line for everything below `dir`: name, kind, number of links, and the bytes (as a hash and their number). */
struct tree {
    char *s;
    size_t n, cap;
};

static void tree_add(struct tree *t, const char *line)
{
    size_t n = strlen(line);
    if (t->n + n + 1 > t->cap) {
        t->cap = 2 * (t->cap + n + 1);
        t->s = realloc(t->s, t->cap);
        if (!t->s)
            abort();
    }
    memcpy(t->s + t->n, line, n + 1);
    t->n += n;
}

static int by_name(const void *a, const void *b) { return strcmp(*(char *const *)a, *(char *const *)b); }

static void tree_of(const char *top, const char *rel, struct tree *t)
{
    char dir[2 * PATH_MAX], path[3 * PATH_MAX], line[4 * PATH_MAX];
    snprintf(dir, sizeof dir, "%s%s", top, rel);
    DIR *d = opendir(dir);
    char *names[1024];
    size_t n = 0;
    struct dirent *e;
    while (d && n < 1024 && (e = readdir(d)) != NULL)
        if (strcmp(e->d_name, ".") && strcmp(e->d_name, ".."))
            names[n++] = strdup(e->d_name);
    if (d)
        closedir(d);
    qsort(names, n, sizeof *names, by_name);
    for (size_t i = 0; i < n; i++) {
        struct stat st = {0};
        snprintf(path, sizeof path, "%s/%s", dir, names[i]);
        lstat(path, &st);
        uint64_t h = 0xcbf29ce484222325ull;
        int fd = S_ISREG(st.st_mode) ? open(path, O_RDONLY) : -1;
        unsigned char buf[4096];
        ssize_t r;
        while (fd >= 0 && (r = read(fd, buf, sizeof buf)) > 0)
            for (ssize_t k = 0; k < r; k++)
                h = (h ^ buf[k]) * 0x100000001b3ull;
        if (fd >= 0)
            close(fd);
        int pid;
        unsigned id;
        if (sscanf(names[i], ".crashfs_saved_%d_%u", &pid, &id) == 2) /* the two runs have their own pids */
            snprintf(line, sizeof line, "%s/.crashfs_saved_PID_%u", rel, id);
        else
            snprintf(line, sizeof line, "%s/%s", rel, names[i]);
        size_t at = strlen(line);
        bool isdir = S_ISDIR(st.st_mode);
        snprintf(line + at, sizeof line - at, "%s %lld bytes, %d links, %016llx\n", isdir ? " dir" : "",
                 isdir ? 0 : (long long)st.st_size, isdir ? 0 : (int)st.st_nlink, (unsigned long long)h);
        tree_add(t, line);
        if (S_ISDIR(st.st_mode)) {
            char sub[PATH_MAX];
            if (snprintf(sub, sizeof sub, "%s/%s", rel, names[i]) < (int)sizeof sub)
                tree_of(top, sub, t);
        }
        free(names[i]);
    }
}

static void remove_tree(const char *dir)
{
    char cmd[3 * PATH_MAX];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
    }
}

static const char *const diff_modes[] = {"plain", "CRASHFS_TEAR", "CRASHFS_TEAR with an EIO"};
enum { DIFF_MODES = 3 };

/* Sequence `seed` in mode `m` under the shim that compacts at every operation (with the bug `mutant`, if any) and under the one
 * that never does. True: the same tree is left. */
static bool differential_one(const char *top, int m, unsigned long seed, const char *mutant, bool show)
{
    struct tree t[2] = {{0}, {0}};
    char dir[2][PATH_MAX + 64], how[40], mut[64];
    snprintf(how, sizeof how, "random:%lu", seed);
    snprintf(mut, sizeof mut, "CRASHFS_MUTANT=%s", mutant);
    bool ok = true;
    for (int v = 0; v < 2; v++) {
        int k = 0;
        snprintf(dir[v], sizeof dir[v], "%s/%d-%lu-%s", top, m, seed, v ? "all" : "cmp");
        ok = ok && mkdir(dir[v], 0755) == 0;
        more_env[k++] = v ? "CRASHFS_COMPACT_AT=0" : "CRASHFS_COMPACT_AT=1";
        if (!v)
            more_env[k++] = mut;
        if (m == 2)
            more_env[k++] = "CRASHFS_MODE=eio";
        more_env[k] = NULL;
        int rc = run_ext(dir[v], dir[v], how, m == 2 ? "0.02" : "0", 0, m > 0, seed, -1, true);
        if (rc != 7)
            fprintf(stderr, "differential: %s, sequence %lu: the child ended with status %d, signal %d\n", diff_modes[m], seed, rc,
                    run_signal);
        ok = ok && rc == 7;
        tree_of(dir[v], "", &t[v]);
        more_env[0] = NULL;
    }
    ok = ok && t[0].n == t[1].n && (t[0].n == 0 || !strcmp(t[0].s, t[1].s));
    if (!ok && show)
        fprintf(stderr, "differential: %s, sequence %lu: a power loss leaves another tree when the shim gives records back.\n"
                        "-- it does:\n%s-- it never does (what a disk may leave):\n%s",
                diff_modes[m], seed, t[0].s ? t[0].s : "", t[1].s ? t[1].s : "");
    for (int v = 0; v < 2; v++) {
        remove_tree(dir[v]);
        free(t[v].s);
    }
    return ok;
}

/* Sequences first, first + step, ... below n in mode m, in a process of their own. Its status: 0 all the same, 1 not. */
static pid_t differential_run(const char *top, int m, unsigned long first, unsigned long step, unsigned long n, const char *mutant)
{
    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    if (pid == 0) {
        for (unsigned long s = first; s < n; s += step)
            if (!differential_one(top, m, s, mutant, !*mutant))
                _exit(1);
        _exit(0);
    }
    return pid;
}

/* In memory where there is a tmpfs: what is durable is the shim's business alone here, and some ten thousand runs of a few dozen
 * fsyncs each would wait minutes for a disk. */
/* ------------------------------------------------ CRASHFS_MD_TARGET: one chosen fault (design heal 12.1) */

/* A write kind's `how` is mdt-pwrite, mdt-write (lseek and write) or mdt-pwritev; mdt-map flips a range in a mapping.
 * The target is target.dat [4196, +200). Exit status 7: every step was as the shim promises; 10 + k: step k was not. */
static int mdt_put(const char *how, int fd, off_t off, int fill)
{
    char b[512];
    memset(b, fill, sizeof b);
    struct iovec iov[2] = {{b, 100}, {b + 100, sizeof b - 100}};
    if (!strcmp(how, "mdt-pwrite"))
        return pwrite(fd, b, sizeof b, off) == (ssize_t)sizeof b ? 0 : -1;
    if (!strcmp(how, "mdt-pwritev"))
        return pwritev(fd, iov, 2, off) == (ssize_t)sizeof b ? 0 : -1;
    if (lseek(fd, off, SEEK_SET) != off || write(fd, b, sizeof b) != (ssize_t)sizeof b)
        return -1;
    return lseek(fd, 0, SEEK_CUR) == off + (off_t)sizeof b ? 0 : -2; /* a lost write still moves the position */
}

static bool mdt_is(int fd, off_t off, size_t n, int fill)
{
    unsigned char b[512];
    if (n > sizeof b || pread(fd, b, n, off) != (ssize_t)n)
        return false;
    for (size_t i = 0; i < n; i++)
        if (b[i] != fill)
            return false;
    return true;
}

static int child_target(const char *dir, const char *how)
{
    char t[PATH_MAX + 16], o[PATH_MAX + 16];
    snprintf(t, sizeof t, "%s/target.dat", dir);
    snprintf(o, sizeof o, "%s/other.dat", dir);
    if (!strcmp(how, "mdt-map")) {
        for (int k = 0; k < 2; k++) {
            int fd = open(k ? t : o, O_RDWR | O_CREAT | O_TRUNC, 0644);
            char a[16384];
            memset(a, 'A', sizeof a);
            if (fd < 0 || write(fd, a, sizeof a) != (ssize_t)sizeof a)
                return 3;
            close(fd);
        }
        int fo = open(o, O_RDONLY), ft = open(t, O_RDONLY);
        unsigned char *mo = mmap(NULL, 16384, PROT_READ, MAP_SHARED, fo, 0); /* another file: not the one */
        if (mo == MAP_FAILED || mo[4300] != 'A')
            return 11;
        unsigned char *m1 = mmap(NULL, 16384, PROT_READ, MAP_SHARED, ft, 0);
        if (m1 == MAP_FAILED)
            return 12;
        for (size_t i = 4196; i < 4396; i++)
            if (m1[i] != (unsigned char)('A' ^ 0xff))
                return 13; /* the range is flipped */
        if (m1[4195] != 'A' || m1[4396] != 'A' || m1[0] != 'A' || m1[16383] != 'A')
            return 14; /* and nothing else */
        if (!mdt_is(ft, 4196, 200, 'A'))
            return 15; /* the file itself is untouched */
        unsigned char *m2 = mmap(NULL, 16384, PROT_READ, MAP_SHARED, ft, 0);
        if (m2 == MAP_FAILED || m2[4300] != 'A')
            return 16; /* once */
        return 7;
    }
    int ft = open(t, O_RDWR | O_CREAT | O_TRUNC, 0644), fo = open(o, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (ft < 0 || fo < 0 || ftruncate(ft, 8192) != 0 || ftruncate(fo, 8192) != 0)
        return 3;
    if (mdt_put(how, fo, 4096, 'B') != 0 || !mdt_is(fo, 4096, 512, 'B'))
        return 11; /* another file's write over the same range is not the one */
    if (mdt_put(how, ft, 0, 'X') != 0 || !mdt_is(ft, 0, 512, 'X'))
        return 12; /* a write beside the range is not the one */
    if (mdt_put(how, ft, 4096, 'B') != 0)
        return 13; /* the lost write reports success */
    if (!mdt_is(ft, 4096, 512, 0))
        return 14; /* and left the file as it was */
    if (mdt_put(how, ft, 4096, 'C') != 0 || !mdt_is(ft, 4096, 512, 'C'))
        return 15; /* once: the next write lands */
    return 7;
}

/* One run of a `how` under the shim with the target and, maybe, a planted bug: true when it ended as promised and the
 * shim logged exactly one target fault. */
static bool target_one(const char *top, const char *how, const char *mutant)
{
    char dir[PATH_MAX + 64], tgt[64], mut[64], log[PATH_MAX + 160];
    snprintf(dir, sizeof dir, "%s/mdt-%s-%s", top, how + 4, *mutant ? mutant : "honest");
    if (mkdir(dir, 0755) != 0)
        return false;
    snprintf(tgt, sizeof tgt, "CRASHFS_MD_TARGET=target.dat:4196:200:%s", strcmp(how, "mdt-map") ? "write" : "map");
    snprintf(mut, sizeof mut, "CRASHFS_MUTANT=%s", mutant);
    snprintf(log, sizeof log, "CRASHFS_MD_LOG=%s/md.log", dir);
    more_env[0] = "CRASHFS_MODE=misdirect";
    more_env[1] = "CRASHFS_MD_RATE=0";
    more_env[2] = tgt;
    more_env[3] = mut;
    more_env[4] = log;
    more_env[5] = "CRASHFS_MD_MAP_RATE=0";
    more_env[6] = NULL;
    int rc = run_ext(dir, dir, how, "0", 0, false, 1, -1, false);
    more_env[0] = NULL;
    char cmd[2 * PATH_MAX + 128];
    snprintf(cmd, sizeof cmd, "test \"$(grep -c ' target ' '%s/md.log')\" = 1", dir);
    bool one = system(cmd) == 0;
    remove_tree(dir);
    if (rc != 7 || !one)
        fprintf(stderr, "target %s (%s): the child ended with status %d, one logged fault: %d\n", how,
                *mutant ? mutant : "honest", rc, one);
    return rc == 7 && one;
}

static void target(const char *top)
{
    static const char *hows[] = {"mdt-pwrite", "mdt-write", "mdt-pwritev", "mdt-map"};
    char sub[PATH_MAX + 16];
    snprintf(sub, sizeof sub, "%s/target", top);
    CHECK(mkdir(sub, 0755) == 0);
    for (size_t i = 0; i < sizeof hows / sizeof *hows; i++)
        CHECK(target_one(sub, hows[i], ""));
    static const struct {
        const char *name, *how;
    } mutants[] = {{"mdtanyrange", "mdt-pwrite"}, {"mdtanyfile", "mdt-pwrite"}, {"mdtrepeat", "mdt-write"},
                   {"mdtanyfile", "mdt-map"},     {"mdtrepeat", "mdt-map"},     {"mdtnoflip", "mdt-map"},
                   {"mdtanyrange", "mdt-pwritev"}};
    for (size_t i = 0; i < sizeof mutants / sizeof *mutants; i++) {
        bool caught = !target_one(sub, mutants[i].how, mutants[i].name);
        printf("target: the planted bug %s is %s under %s\n", mutants[i].name, caught ? "noticed" : "NOT noticed",
               mutants[i].how);
        CHECK(caught);
    }
    remove_tree(sub);
}

/* The functions behind glibc's fortified open, openat, read and pread, by name (declared here: the headers show them only
 * to a fortified build). */
#ifdef __GLIBC__
extern int __open_2(const char *name, int flags);
extern int __openat_2(int dirfd, const char *name, int flags);
extern ssize_t __read_chk(int fd, void *buf, size_t n, size_t buflen);
extern ssize_t __pread_chk(int fd, void *buf, size_t n, off_t off, size_t buflen);

#define FORT_BLOCKS 64

/* fort-open, fort-openat: a synced file of 'A' opened again through the fortified call and rewritten with 'B', no sync: the
 * power loss at exit takes the rewrite back. fort-read, fort-pread: a file whose every 512-byte block has a byte of its own,
 * read back through the fortified call in misdirect mode with a fault at every read: 7 when some block came from elsewhere,
 * 8 when all were right (the shim never saw the reads). */
static int child_fortified(const char *file, const char *how)
{
    bool opens = !strcmp(how, "fort-open") || !strcmp(how, "fort-openat");
    if (make_synced_file(file, 'A') != 0)
        return 3;
    char d[PATH_MAX], b[512];
    snprintf(d, sizeof d, "%s", file);
    *strrchr(d, '/') = '\0';
    if (sync_dir(d) != 0)
        return 4;
    volatile int flags = O_RDWR; /* what the compiler cannot see: here only the names matter */
    int fd = !strcmp(how, "fort-open") ? __open_2(file, flags) : __openat_2(AT_FDCWD, file, flags);
    if (fd < 0)
        return 5;
    if (opens) {
        memset(b, 'B', sizeof b);
        return pwrite(fd, b, sizeof b, 0) == (ssize_t)sizeof b ? 7 : 6;
    }
    int wrong = 0;
    for (int i = 0; i < FORT_BLOCKS; i++) {
        memset(b, i + 1, sizeof b);
        if (pwrite(fd, b, sizeof b, (off_t)i * 512) != (ssize_t)sizeof b)
            return 6;
    }
    /* the writes above may have been misdirected as well: what counts is what the file holds, read past the shim */
    for (int i = 0; i < FORT_BLOCKS; i++) {
        char want[512];
        ssize_t w = syscall(SYS_pread64, fd, want, sizeof want, (off_t)i * 512), g;
        if (!strcmp(how, "fort-read"))
            g = lseek(fd, (off_t)i * 512, SEEK_SET) < 0 ? -1 : __read_chk(fd, b, sizeof b, sizeof b);
        else
            g = __pread_chk(fd, b, sizeof b, (off_t)i * 512, sizeof b);
        if (g != w || g <= 0)
            return 6;
        wrong += memcmp(b, want, (size_t)g) != 0;
    }
    return wrong ? 7 : 8;
}

/* One case under the shim, `mutant` planted in it (or ""): true when the shim did its work. */
static bool fortified_one(const char *top, const char *how, const char *mutant)
{
    bool opens = !strcmp(how, "fort-open") || !strcmp(how, "fort-openat");
    char dir[PATH_MAX + 64], f[PATH_MAX + 80], mut[64], log[PATH_MAX + 96];
    snprintf(dir, sizeof dir, "%s/%s-%s", top, how, *mutant ? mutant : "honest");
    if (mkdir(dir, 0755) != 0)
        return false;
    snprintf(f, sizeof f, "%s/f", dir);
    snprintf(mut, sizeof mut, "CRASHFS_MUTANT=%s", mutant);
    snprintf(log, sizeof log, "CRASHFS_MD_LOG=%s.log", dir);
    int k = 0;
    more_env[k++] = mut;
    if (!opens) {
        more_env[k++] = "CRASHFS_MODE=misdirect";
        more_env[k++] = "CRASHFS_MD_RATE=1";
        more_env[k++] = log;
    }
    more_env[k] = NULL;
    int rc = run_ext(dir, f, how, "0", 0, false, 1, -1, true);
    more_env[0] = NULL;
    bool ok = rc == 7;
    if (opens) {
        char got[512];
        int fd = open(f, O_RDONLY);
        ok = ok && fd >= 0 && pread(fd, got, sizeof got, 0) == (ssize_t)sizeof got;
        for (size_t i = 0; ok && i < sizeof got; i++)
            ok = got[i] == 'A'; /* what was synced: the unsynced rewrite is gone */
        if (fd >= 0)
            close(fd);
    }
    remove_tree(dir);
    if (!ok && !*mutant)
        fprintf(stderr, "fortified %s: the call passed the shim by (the child ended with status %d)\n", how, rc);
    return ok;
}

static void fortified(const char *top)
{
    static const char *hows[] = {"fort-open", "fort-openat", "fort-read", "fort-pread"};
    char sub[PATH_MAX + 16];
    snprintf(sub, sizeof sub, "%s/fortified", top);
    CHECK(mkdir(sub, 0755) == 0);
    for (size_t i = 0; i < sizeof hows / sizeof *hows; i++) {
        CHECK(fortified_one(sub, hows[i], ""));
        bool caught = !fortified_one(sub, hows[i], "nofort");
        printf("fortified: the planted bug nofort is %s under %s\n", caught ? "noticed" : "NOT noticed", hows[i]);
        CHECK(caught);
    }
    remove_tree(sub);
}
#else
static int child_fortified(const char *file, const char *how) { return (void)file, (void)how, 3; }
static void fortified(const char *top) { (void)top; } /* another C library has no such names */
#endif

static void differential(const char *scratch)
{
    enum { WORKERS = 4 };
    char shm[] = "/dev/shm/test_crashfs.XXXXXX";
    const char *top = mkdtemp(shm) ? shm : scratch;
    unsigned long n = getenv("TSDB_CRASHFS_SEQS") ? strtoul(getenv("TSDB_CRASHFS_SEQS"), NULL, 10) : 1500;
    for (int m = 0; m < DIFF_MODES; m++) {
        pid_t pid[WORKERS];
        for (int w = 0; w < WORKERS; w++)
            pid[w] = differential_run(top, m, (unsigned long)w, WORKERS, n, "");
        for (int w = 0; w < WORKERS; w++) {
            int st = -1;
            CHECK(pid[w] > 0 && waitpid(pid[w], &st, 0) == pid[w]);
            CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
        }
        printf("differential: %s: %lu sequences\n", diff_modes[m], n);
    }
    /* each of these retires one kind of record too many (compact_dops): the same sequences must tell */
    static const struct {
        const char *name;
        int mode;
    } mutants[] = {{"dropdir", 0}, {"dropdir", 1},   {"dropfile", 1}, {"nochain", 0},
                   {"nochain", 1}, {"droptsave", 1}, {"droplive", 0}};
    enum { NMUT = sizeof mutants / sizeof *mutants };
    const unsigned long most = n > 1500 ? 4 * n : 6000;
    pid_t pid[NMUT];
    fflush(stdout);
    for (size_t i = 0; i < NMUT; i++) {
        char sub[PATH_MAX + 32];
        snprintf(sub, sizeof sub, "%s/mut%zu", top, i);
        CHECK(mkdir(sub, 0755) == 0);
        pid[i] = fork();
        if (pid[i] != 0)
            continue;
        unsigned long s = 0;
        while (s < most && differential_one(sub, mutants[i].mode, s, mutants[i].name, false))
            s++;
        if (s == most)
            fprintf(stderr, "differential: the planted bug %s went unnoticed in %lu sequences (%s)\n", mutants[i].name, s,
                    diff_modes[mutants[i].mode]);
        else
            printf("differential: the planted bug %s is noticed at sequence %lu (%s)\n", mutants[i].name, s,
                   diff_modes[mutants[i].mode]);
        fflush(stdout);
        _exit(s == most);
    }
    for (size_t i = 0; i < NMUT; i++) {
        int st = -1;
        CHECK(pid[i] > 0 && waitpid(pid[i], &st, 0) == pid[i]);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
    }
    if (top == shm)
        remove_tree(shm);
}

/* ------------------------------------------------------------ what outlives a process */

#define LP 4096 /* a page: what the kernel writes, drops and loses */

static bool lives_put(int fd, off_t page, char c)
{
    char b[LP];
    memset(b, c, sizeof b);
    return pwrite(fd, b, sizeof b, page * LP) == LP;
}

/* what page `page` of the file holds: its byte, '0' for zeros, '-' past the end, '?' for a mix */
static char lives_page(int fd, off_t page)
{
    char b[LP];
    ssize_t n = pread(fd, b, sizeof b, page * LP);
    if (n <= 0)
        return '-';
    for (ssize_t i = 1; i < n; i++)
        if (b[i] != b[0])
            return '?';
    return b[0] ? b[0] : '0';
}

/* `file`: one life of a process on it. life1: page 0 is 'A' and synced with its name; then 'B' into page 1 and 'a' over page 0, a
 * new name beside it, and an fdatasync ("life1s": not even that). life1p: 'B' into page 1 (its sync fails), then 'C' into page 2,
 * synced. life2: loses the power at its exit after, by the letters of `how`: s fdatasync, d fsync of the directory, D the drop,
 * v checks that the cache shows the disk, w 'B' written again. */
static int child_lives(const char *file, const char *how)
{
    char d[PATH_MAX], g[PATH_MAX + 8];
    snprintf(d, sizeof d, "%s", file);
    *strrchr(d, '/') = '\0';
    snprintf(g, sizeof g, "%s.new", file);
    int fd = open(file, O_RDWR | O_CREAT, 0644), dfd = open(d, O_RDONLY | O_DIRECTORY);
    if (fd < 0 || dfd < 0)
        return 3;
    if (!strncmp(how, "lifeput", 7)) /* child_beside's other process */
        return lives_put(fd, 2, 'C') && open(g, O_RDWR | O_CREAT, 0644) >= 0 && (how[7] != 's' || SYNC_DATA(fd) == 0) ? 7 : 5;
    if (!strncmp(how, "life1", 5)) {
        if (!lives_put(fd, 0, 'A') || fsync(fd) != 0 || fsync(dfd) != 0)
            return 4;
        int n = open(g, O_RDWR | O_CREAT, 0644);
        if (n < 0 || fsync(n) != 0 || !lives_put(fd, 1, 'B'))
            return 5;
        if (!strcmp(how, "life1p")) {
            raise(SIGUSR2);
            if (SYNC_DATA(fd) == 0)
                return 6;
            return lives_put(fd, 2, 'C') && SYNC_DATA(fd) == 0 ? 7 : 6;
        }
        if (!lives_put(fd, 0, 'a'))
            return 5;
        if (!strcmp(how, "life1s"))
            return 7;
        raise(SIGUSR2);
        return SYNC_DATA(fd) == 0 ? 6 : 7; /* the sync fails, or the process never comes back from it */
    }
    for (const char *c = how + 5; *c; c++)
        switch (*c) {
        case 's': /* the kernel reported the error once, to the process that died of it */
            if (SYNC_DATA(fd) != 0)
                return 8;
            break;
        case 'd':
            if (fsync(dfd) != 0)
                return 8;
            break;
        case 'D':
            if (posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED) != 0)
                return 8;
            break;
        case 'v': /* the size in memory stays, the page the disk never got reads as zeros */
            if (lives_page(fd, 0) != 'A' || lives_page(fd, 1) != '0')
                return 9;
            break;
        case 'w':
            if (!lives_put(fd, 1, 'B'))
                return 8;
            break;
        default:
            return 3;
        }
    return 7;
}

/* A runs: page 0 synced, page 1 not. B comes beside it, writes page 2 and a name, syncs the file ('c') or nothing, and ends. A
 * goes on: a sync of the file ('s'), of the directory ('d'), a page 3 that nobody syncs; and the power goes. */
static int child_beside(const char *file, const char *how)
{
    void (*give)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "crashfs_give");
    void (*take)(void) = (void (*)(void))dlsym(RTLD_DEFAULT, "crashfs_take");
    char d[PATH_MAX];
    snprintf(d, sizeof d, "%s", file);
    *strrchr(d, '/') = '\0';
    int fd = open(file, O_RDWR | O_CREAT, 0644), dfd = open(d, O_RDONLY | O_DIRECTORY);
    if (!give || !take || fd < 0 || dfd < 0 || !realpath("/proc/self/exe", SELF))
        return 3;
    if (!lives_put(fd, 0, 'A') || fsync(fd) != 0 || fsync(dfd) != 0 || !lives_put(fd, 1, 'B'))
        return 4;
    how += strlen("beside");
    setenv("CRASHFS_AT_EXIT", "0", 1); /* B's: this process read its own when it started */
    char *argv[] = {"test_crashfs", "--child", (char *)file, strchr(how, 'c') ? "lifeputs" : "lifeput", NULL};
    pid_t pid = 0;
    int st = -1;
    give();
    if (posix_spawn(&pid, SELF, NULL, NULL, argv, environ) != 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st) ||
        WEXITSTATUS(st) != 7)
        _exit(5);
    take();
    if (lives_page(fd, 1) != 'B' || lives_page(fd, 2) != 'C')
        return 9;
    if ((strchr(how, 's') && SYNC_DATA(fd) != 0) || (strchr(how, 'd') && fsync(dfd) != 0) || !lives_put(fd, 3, 'D'))
        return 8;
    return 7;
}

static void beside_case(const char *top, const char *how, const char *want, bool name)
{
    char dir[PATH_MAX], f[PATH_MAX + 8], g[PATH_MAX + 16], st[PATH_MAX + 32], got[8];
    snprintf(dir, sizeof dir, "%s/%s", top, how);
    snprintf(st, sizeof st, "CRASHFS_STATE=%s/%s.state", top, how);
    snprintf(f, sizeof f, "%s/f", dir);
    snprintf(g, sizeof g, "%s/f.new", dir);
    if (mkdir(dir, 0755) != 0) {
        perror(dir);
        exit(1);
    }
    more_env[0] = st, more_env[1] = NULL;
    int rc = run_ext(dir, f, how, "0", 0, false, 1, -1, true);
    memset(more_env, 0, sizeof more_env);
    int fd = open(f, O_RDONLY);
    for (int i = 0; i < 4; i++)
        got[i] = fd >= 0 ? lives_page(fd, i) : '-';
    got[4] = '\0';
    if (fd >= 0)
        close(fd);
    CHECK(rc == 7 && strcmp(got, want) == 0 && (access(g, F_OK) == 0) == name);
    if (rc != 7 || strcmp(got, want) != 0 || (access(g, F_OK) == 0) != name)
        fprintf(stderr, "%s: status %d, the disk holds %s, expected %s; the other's name is %s\n", how, rc, got, want,
                access(g, F_OK) == 0 ? "there" : "gone");
}

/* Two lives on one file: `first` under `mode` (NULL: it just ends), then `second`, which loses the power as it exits. The pages
 * of the file must then be `want` and the other name be there iff `name`. */
static void lives_case(const char *top, const char *mode, const char *lie, const char *first, const char *second, const char *want,
                       bool name)
{
    static int n;
    char dir[PATH_MAX], f[PATH_MAX + 8], g[PATH_MAX + 16], st[PATH_MAX + 32], m[64], l[64], got[8];
    snprintf(dir, sizeof dir, "%s/lives%d", top, n);
    snprintf(st, sizeof st, "CRASHFS_STATE=%s/lives%d.state", top, n++);
    snprintf(f, sizeof f, "%s/f", dir);
    snprintf(g, sizeof g, "%s/f.new", dir);
    snprintf(m, sizeof m, "CRASHFS_MODE=%s", mode ? mode : "power");
    snprintf(l, sizeof l, "CRASHFS_LIE=%s", lie);
    if (mkdir(dir, 0755) != 0) {
        perror(dir);
        exit(1);
    }
    const int before = failures;
    more_env[0] = st, more_env[1] = l, more_env[2] = m;
    more_env[3] = "CRASHFS_EIO_ONLY=f", more_env[4] = "CRASHFS_EIO_ON=fdatasync", more_env[5] = NULL;
    CHECK(run_ext(dir, f, first, "0", 0, false, 1, -1, false) == (mode && !strcmp(mode, "kill") ? 98 : 7));
    int fd = open(f, O_RDONLY);
    CHECK(fd >= 0 && lives_page(fd, 1) == 'B'); /* the power is on: the next process reads it */
    if (fd >= 0)
        close(fd);
    CHECK(access(st + strlen("CRASHFS_STATE="), F_OK) == 0);
    more_env[2] = NULL;
    CHECK(run_ext(dir, f, second, "0", 0, false, 1, -1, true) == 7);
    memset(more_env, 0, sizeof more_env);
    CHECK(access(st + strlen("CRASHFS_STATE="), F_OK) != 0); /* used once */
    fd = open(f, O_RDONLY);
    for (int i = 0; i < 4; i++)
        got[i] = fd >= 0 ? lives_page(fd, i) : '-';
    got[4] = '\0';
    if (fd >= 0)
        close(fd);
    CHECK(strcmp(got, want) == 0);
    CHECK((access(g, F_OK) == 0) == name);
    if (failures != before)
        fprintf(stderr, "lives: %s%s%s, then %s: the disk holds %s, expected %s; the unsynced name is %s\n", first,
                mode ? " under " : "", mode ? mode : "", second, got, want, access(g, F_OK) == 0 ? "there" : "gone");
}

static void lives(const char *top)
{
    /* never synced: the second life's syncs are what makes it durable */
    lives_case(top, NULL, "file", "life1s", "life2", "A---", false);
    lives_case(top, NULL, "file", "life1s", "life2s", "aB--", false);
    lives_case(top, NULL, "file", "life1s", "life2d", "A---", true);
    lives_case(top, NULL, "file", "life1s", "life2Dsd", "aB--", true); /* dirty pages are not dropped */
    lives_case(top, "kill", "file", "life1", "life2", "A---", false);
    lives_case(top, "kill", "file", "life1", "life2sd", "aB--", true);
    /* the sync failed: no later one helps before the pages went and the bytes were written again */
    lives_case(top, "eio", "file", "life1", "life2s", "A---", false);
    lives_case(top, "eio", "file", "life1", "life2wsd", "A---", true);
    lives_case(top, "eio", "file", "life1", "life2sDv", "A---", false);
    lives_case(top, "eio", "file", "life1", "life2sDvws", "AB--", false);
    /* only the pages of the failed sync are lost: a later one's lie behind a hole */
    lives_case(top, "eio", "pages", "life1p", "life2s", "A0C-", false);
    lives_case(top, "eio", "pages", "life1p", "life2sDvws", "ABC-", false);
    /* a drop that shows the lost page as if the disk had it would let every open that forgets the drop pass: noticed above */
    char f[PATH_MAX + 32], st[PATH_MAX + 32];
    snprintf(f, sizeof f, "%s/livesmut", top);
    snprintf(st, sizeof st, "CRASHFS_STATE=%s/livesmut.state", top);
    more_env[0] = st, more_env[1] = "CRASHFS_EIO_ONLY=livesmut", more_env[2] = "CRASHFS_EIO_ON=fdatasync", more_env[3] = "CRASHFS_MODE=eio";
    CHECK(run_ext(top, f, "life1", "0", 0, false, 1, -1, false) == 7);
    more_env[3] = "CRASHFS_MUTANT=dropkeeps";
    CHECK(run_ext(top, f, "life2sDv", "0", 0, false, 1, -1, true) == 9);
    memset(more_env, 0, sizeof more_env);
    beside_case(top, "beside", "A---", false);
    beside_case(top, "besidec", "ABC-", false); /* the other one's sync covers what this one wrote before it came */
    beside_case(top, "besides", "ABC-", false);
    beside_case(top, "besided", "A---", true);
    printf("lives: 12 pairs of lives and 4 beside each other OK, the planted bug dropkeeps is noticed\n");
}

int main(int argc, char **argv)
{
    if (argc == 4 && !strcmp(argv[1], "--child"))
        exit(child(argv[2], argv[3]));
#ifdef __APPLE__
    printf("test_crashfs: skipped (crashfs is Linux only)\n");
    return 0;
#endif
    const char *base = argc > 1 ? argv[1] : "/tmp";
    if (!realpath("/proc/self/exe", SELF)) {
        perror("realpath");
        return 1;
    }
    snprintf(SHIM, sizeof SHIM, "%s", SELF);
    char *slash = strrchr(SHIM, '/');
    snprintf(slash + 1, sizeof SHIM - (size_t)(slash + 1 - SHIM), "libcrashfs.so");
    if (access(SHIM, R_OK) != 0) {
        fprintf(stderr, "test_crashfs: %s is missing (make it first)\n", SHIM);
        return 1;
    }
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/test_crashfs.XXXXXX", base);
    if (!mkdtemp(dir)) {
        perror("mkdtemp");
        return 1;
    }
    rewrite_lost(dir);
    writev_counts(dir);
    inode_reuse(dir);
    rmdir_rollback(dir);
    tear_link_unlink(dir);
    rename_hardlink(dir);
    unlink_first_append(dir);
    old_name(dir);
    many_ops(dir);
    at_the_limits(dir);
    target(dir);
    fortified(dir);
    lives(dir);
    differential(dir);
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) {
    }
    if (failures) {
        fprintf(stderr, "test_crashfs: %d failures\n", failures);
        return 1;
    }
    printf("test_crashfs: ok\n");
    return 0;
}
