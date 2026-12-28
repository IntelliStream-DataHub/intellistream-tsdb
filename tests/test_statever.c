/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Startup refusal test for versioned per-server state files (docs/design-cluster-data.md E39, E40, §14.2).
 *
 * Audit of EVERY per-server state file read by tsdbd at startup:
 *
 *   Versioned state files (refused at startup with exit 1, naming path, file version, build version, and
 *   "this release needs a maintenance window: see its CHANGELOG (docs/release.md)", before opening any
 *   engine or peer link, leaving all files under state and data directories byte-identical):
 *
 *     1. <state-dir>/NODE             version=1 text key/value (server/cluster.c) — validated FIRST;
 *                                     missing version= also refused ("written before 0.11.0?").
 *                                     Planted mutant: TSDB_CLUSTER_MUTANT=nodeversionskip.
 *     2. <state-dir>/snapshot         META_SNAP_VERSION (TME3 + u32 version + crc32c, server/cluster.c)
 *     3. <state-dir>/copy             META_SNAP_VERSION (TME3 + u32 version + crc32c, server/cluster.c)
 *     4. <state-dir>/snapshot.install META_SNAP_VERSION (TME3 + u32 version + crc32c, server/cluster.c)
 *     5. <state-dir>/raft/log-*       SEG_VERSION=2 (ISORAFT1 + u32 version + crc32c; src/raft/raft_log.c,
 *                                     caller check & message in server/cluster.c only)
 *     6. <state-dir>/raft/hard        version 1 (ISOHARD1 + slot crc32c; src/raft/raft_log.c,
 *                                     caller check & message in server/cluster.c only)
 *     7. <state-dir>/DISKS            version 1 ("tsdb disks 1\n", server/disks.c)
 *     8. <disk>/DISK                  DISK_META_VERSION=1 (TSDBDSK1 + u32 version + xxh64, src/disk.c)
 *     9. <disk>/META                  FORMAT_VERSION=10 ("version=10\n", src/db.c, server/cvolfs.c, server/disks.c)
 *    10. <disk>/v<N>/META             FORMAT_VERSION=10 ("version=10\n", src/db.c, server/cvolfs.c, server/disks.c)
 *    11. <disk>/v<N>/REPL             version 2 (DS_BREP2 2x4KiB slots + xxh64, src/replfile.c, server/cvolfs.c)
 *    12. <disk>/v<N>/RSTATE           version 2 (2RSTATST + trailing xxh64, src/replica.c, server/disks.c)
 *    13. <disk>/v<N>/FNO              version 1 (TSDBFNO1 2x4KiB slots + xxh64, src/fno.c, server/disks.c; the floors
 *                                     behind a slot, TSDBFLR1, are ignored by a release without them)
 *    14. <disk>/chunks/META           CHUNK_STORE_VERSION=1 ("tsdb chunk store 1\n...sum=\n", src/chunkstore.c)
 *    15. <disk>/chunks/s<vol>/EPOCH   version 1 (TSDBEPO1 2x4KiB slots + xxh64, src/chunkstore.c)
 *
 *   Unversioned / advisory per-server state files (audited, not version-gated):
 *    - <state-dir>/IDENT              unversioned 16-byte server identity ("ident=<32hex>\n")
 *    - <state-dir>/retired            unversioned voter-retirement marker
 *    - <disk>/v<N>/SCRUB              advisory scrub cursor checkpoint (unreadable restarts pass)
 *    - <disk>/chunks/SCRUB            advisory chunk-scrub cursor checkpoint (unreadable restarts pass)
 *
 * Usage:
 *   TSDBD=./build/tsdbd TSDB_CLI=./build/tsdb ./build/test_statever [scratch_dir]
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "chunk.h"
#include "cluster.h"
#include "common/crc32c.h"
#include "disk.h"
#include "disks.h"
#include "harness.h"
#include "internal.h"
#include "meta.h"
#include "replfile.h"
#include "statever.h"
#include "tsdb_client.h"

static char g_root[PATH_MAX];
static char g_tsdbd[PATH_MAX];
static char g_cli[PATH_MAX];
static char g_secret[PATH_MAX + 32];
static int g_cases;

static void die(const char *fmt, ...) __attribute__((noreturn, format(printf, 1, 2)));
static void die(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "test_statever: FAIL: ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    va_end(ap);
    exit(1);
}

static void fmt_path(char *out, size_t cap, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void fmt_path(char *out, size_t cap, const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    int r = vsnprintf(out, cap, fmt, ap);
    va_end(ap);
    if (r < 0 || (size_t)r >= cap)
        die("path overflow");
}

static int rm_one(const char *p, const struct stat *sb, int flag, struct FTW *f)
{
    (void)sb;
    (void)f;
    return (flag == FTW_DP ? rmdir(p) : unlink(p)) != 0 && errno != ENOENT ? -1 : 0;
}

static void rm_tree(const char *dir)
{
    if (dir && *dir)
        nftw(dir, rm_one, 16, FTW_DEPTH | FTW_PHYS);
}

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
}

/* ---------------------------------------------------------------- file I/O & copy */

static uint8_t *read_all(const char *path, size_t *len_out)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        die("cannot open %s: %s", path, strerror(errno));
    struct stat st;
    if (fstat(fd, &st) != 0)
        die("fstat %s: %s", path, strerror(errno));
    size_t n = (size_t)st.st_size;
    uint8_t *buf = malloc(n + 1);
    if (!buf)
        die("oom reading %s", path);
    size_t got = 0;
    while (got < n) {
        ssize_t r = read(fd, buf + got, n - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            die("short read on %s", path);
        got += (size_t)r;
    }
    close(fd);
    buf[n] = '\0';
    *len_out = n;
    return buf;
}

static void write_all_mode(const char *path, const void *buf, size_t n, mode_t mode)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, mode);
    if (fd < 0)
        die("cannot create %s: %s", path, strerror(errno));
    const uint8_t *p = buf;
    size_t put = 0;
    while (put < n) {
        ssize_t w = write(fd, p + put, n - put);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            die("write failed on %s: %s", path, strerror(errno));
        put += (size_t)w;
    }
    if (fchmod(fd, mode) != 0 || close(fd) != 0)
        die("close/chmod %s: %s", path, strerror(errno));
}

static void write_all_keep_mode(const char *path, const void *buf, size_t n)
{
    struct stat st;
    mode_t mode = 0600;
    if (stat(path, &st) == 0)
        mode = st.st_mode & 0777;
    write_all_mode(path, buf, n, mode);
}

static void copy_tree(const char *src, const char *dst)
{
    struct stat st;
    if (stat(src, &st) != 0)
        die("stat %s: %s", src, strerror(errno));
    if (mkdir(dst, st.st_mode & 0777) != 0 && errno != EEXIST)
        die("mkdir %s: %s", dst, strerror(errno));
    if (chmod(dst, st.st_mode & 0777) != 0)
        die("chmod %s: %s", dst, strerror(errno));
    DIR *d = opendir(src);
    if (!d)
        die("opendir %s: %s", src, strerror(errno));
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        char sp[PATH_MAX], dp[PATH_MAX];
        fmt_path(sp, sizeof sp, "%s/%s", src, e->d_name);
        fmt_path(dp, sizeof dp, "%s/%s", dst, e->d_name);
        struct stat cst;
        if (lstat(sp, &cst) != 0)
            die("lstat %s: %s", sp, strerror(errno));
        if (S_ISDIR(cst.st_mode)) {
            copy_tree(sp, dp);
        } else if (S_ISREG(cst.st_mode)) {
            size_t n = 0;
            uint8_t *b = read_all(sp, &n);
            write_all_mode(dp, b, n, cst.st_mode & 0777);
            free(b);
        }
    }
    closedir(d);
}

/* ---------------------------------------------------------------- recursive directory digest */

struct file_digest {
    char *rel;
    int is_dir;
    uint64_t size;
    uint64_t hash;
};

struct dir_snap {
    struct file_digest *v;
    size_t n, cap;
};

static void snap_free(struct dir_snap *s)
{
    for (size_t i = 0; i < s->n; i++)
        free(s->v[i].rel);
    free(s->v);
    memset(s, 0, sizeof *s);
}

static void snap_push(struct dir_snap *out, const char *rel, int is_dir, uint64_t size, uint64_t hash)
{
    if (out->n == out->cap) {
        size_t nc = out->cap ? out->cap * 2 : 32;
        out->v = realloc(out->v, nc * sizeof *out->v);
        if (!out->v)
            die("oom snap_walk");
        out->cap = nc;
    }
    out->v[out->n].rel = strdup(rel);
    out->v[out->n].is_dir = is_dir;
    out->v[out->n].size = size;
    out->v[out->n].hash = hash;
    out->n++;
}

static void snap_walk(const char *root, const char *prefix, struct dir_snap *out)
{
    char dir[PATH_MAX];
    if (prefix[0])
        fmt_path(dir, sizeof dir, "%s/%s", root, prefix);
    else
        fmt_path(dir, sizeof dir, "%s", root);
    DIR *d = opendir(dir);
    if (!d)
        die("opendir %s: %s", dir, strerror(errno));
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        char rel[PATH_MAX], full[PATH_MAX];
        if (prefix[0])
            fmt_path(rel, sizeof rel, "%s/%s", prefix, e->d_name);
        else
            fmt_path(rel, sizeof rel, "%s", e->d_name);
        fmt_path(full, sizeof full, "%s/%s", root, rel);
        struct stat st;
        if (lstat(full, &st) != 0)
            die("lstat %s: %s", full, strerror(errno));
        if (S_ISDIR(st.st_mode)) {
            snap_push(out, rel, 1, 0, 0);
            snap_walk(root, rel, out);
        } else if (S_ISREG(st.st_mode)) {
            size_t n = 0;
            uint8_t *b = read_all(full, &n);
            snap_push(out, rel, 0, (uint64_t)n, xxh64(b, n, 0));
            free(b);
        }
    }
    closedir(d);
}

static int cmp_digest(const void *a, const void *b)
{
    return strcmp(((const struct file_digest *)a)->rel, ((const struct file_digest *)b)->rel);
}

static void snap_take(const char *root, struct dir_snap *out)
{
    memset(out, 0, sizeof *out);
    snap_walk(root, "", out);
    qsort(out->v, out->n, sizeof *out->v, cmp_digest);
}

static void snap_assert_equal(const char *label, const struct dir_snap *a, const struct dir_snap *b)
{
    if (a->n != b->n) {
        fprintf(stderr, "  before (%zu entries):", a->n);
        for (size_t i = 0; i < a->n; i++)
            fprintf(stderr, " %s", a->v[i].rel);
        fprintf(stderr, "\n  after  (%zu entries):", b->n);
        for (size_t i = 0; i < b->n; i++)
            fprintf(stderr, " %s", b->v[i].rel);
        fprintf(stderr, "\n");
        die("%s: directory entry count changed (%zu -> %zu) on refused startup!", label, a->n, b->n);
    }
    for (size_t i = 0; i < a->n; i++) {
        if (strcmp(a->v[i].rel, b->v[i].rel) != 0 || a->v[i].is_dir != b->v[i].is_dir)
            die("%s: entry set changed (%s vs %s) on refused startup!", label, a->v[i].rel, b->v[i].rel);
        if (!a->v[i].is_dir && (a->v[i].size != b->v[i].size || a->v[i].hash != b->v[i].hash))
            die("%s: file %s was modified on refused startup (size %" PRIu64 "->%" PRIu64
                ", hash %016" PRIx64 "->%016" PRIx64 ")!",
                label, a->v[i].rel, a->v[i].size, b->v[i].size, a->v[i].hash, b->v[i].hash);
    }
}

/* ---------------------------------------------------------------- process helpers */

static int run_cli(char *const argv[], char *out, size_t cap)
{
    int pfd[2];
    if (pipe(pfd) != 0)
        die("pipe: %s", strerror(errno));
    pid_t pid = fork();
    if (pid < 0)
        die("fork: %s", strerror(errno));
    if (pid == 0) {
        close(pfd[0]);
        dup2(pfd[1], 1);
        dup2(pfd[1], 2);
        close(pfd[1]);
        execv(argv[0], argv);
        _exit(127);
    }
    close(pfd[1]);
    size_t got = 0;
    while (got + 1 < cap) {
        ssize_t r = read(pfd[0], out + got, cap - 1 - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    out[got] = '\0';
    close(pfd[0]);
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
        ;
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

static pid_t spawn_tsdbd(const char *state_dir, const char *disk_dir, int witness, int standalone, const char *portf,
                         const char *logf)
{
    char follow[64], darg[PATH_MAX + 16];
    th_follow_me(follow, sizeof follow);
    snprintf(darg, sizeof darg, "%s:nvme", disk_dir ? disk_dir : "");

    char *argv[32];
    int k = 0;
    argv[k++] = g_tsdbd;
    if (standalone) {
        argv[k++] = "--no-auth";
        argv[k++] = "--io";
        argv[k++] = "epoll";
        argv[k++] = "--dir";
        argv[k++] = (char *)disk_dir;
        argv[k++] = "--port";
        argv[k++] = "0";
        argv[k++] = "--port-file";
        argv[k++] = (char *)portf;
        argv[k++] = follow;
        argv[k] = NULL;
    } else if (witness) {
        argv[k++] = "--cluster";
        argv[k++] = "--witness";
        argv[k++] = "--state-dir";
        argv[k++] = (char *)state_dir;
        argv[k++] = "--cluster-secret-file";
        argv[k++] = g_secret;
        argv[k++] = "--listen";
        argv[k++] = "127.0.0.1";
        argv[k++] = "--peer-port";
        argv[k++] = "0";
        argv[k++] = "--port-file";
        argv[k++] = (char *)portf;
        argv[k++] = follow;
        argv[k] = NULL;
    } else {
        argv[k++] = "--cluster";
        argv[k++] = "--role";
        argv[k++] = "compute,storage,coordinator";
        argv[k++] = "--no-auth";
        argv[k++] = "--io";
        argv[k++] = "epoll";
        argv[k++] = "--state-dir";
        argv[k++] = (char *)state_dir;
        argv[k++] = "--disk";
        argv[k++] = darg;
        argv[k++] = "--allow-shared-device";
        argv[k++] = "--cluster-secret-file";
        argv[k++] = g_secret;
        argv[k++] = "--listen";
        argv[k++] = "127.0.0.1";
        argv[k++] = "--port";
        argv[k++] = "0";
        argv[k++] = "--peer-port";
        argv[k++] = "0";
        argv[k++] = "--port-file";
        argv[k++] = (char *)portf;
        argv[k++] = follow;
        argv[k] = NULL;
    }

    int lfd = open(logf, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (lfd < 0)
        die("open log %s: %s", logf, strerror(errno));
    pid_t pid = fork();
    if (pid < 0)
        die("fork tsdbd: %s", strerror(errno));
    if (pid == 0) {
        dup2(lfd, 1);
        dup2(lfd, 2);
        close(lfd);
        execv(argv[0], argv);
        _exit(127);
    }
    close(lfd);
    return pid;
}

static void start_tsdbd_ok(const char *state_dir, const char *disk_dir, int witness, int standalone, const char *portf,
                           const char *logf, pid_t *pid_out, int *cport_out, int *pport_out)
{
    unlink(portf);
    pid_t pid = spawn_tsdbd(state_dir, disk_dir, witness, standalone, portf, logf);
    int port = th_await(portf, pid, 15000);
    if (port <= 0) {
        th_stop(pid, 5000, NULL);
        size_t ln = 0;
        uint8_t *log = read_all(logf, &ln);
        die("expected tsdbd to start cleanly (%s):\n%s", th_why, (char *)log);
    }
    if (pid_out)
        *pid_out = pid;
    if (cport_out)
        *cport_out = port;
    if (pport_out)
        *pport_out = th_pport;
}

/* Expect tsdbd to exit 1 quickly and emit ONE line containing all required substrings. */
static void expect_refused(const char *label, const char *state_dir, const char *disk_dir, int witness, int standalone,
                           const char *want_path, const char *want_file_ver, const char *want_build_ver)
{
    struct dir_snap st_before = {0}, st_after = {0};
    struct dir_snap dt_before = {0}, dt_after = {0};
    if (state_dir)
        snap_take(state_dir, &st_before);
    if (disk_dir)
        snap_take(disk_dir, &dt_before);

    char portf[PATH_MAX * 2 + 64], logf[PATH_MAX];
    th_portfile(portf, sizeof portf, g_root);
    fmt_path(logf, sizeof logf, "%s/%s.log", g_root, label);

    pid_t pid = spawn_tsdbd(state_dir, disk_dir, witness, standalone, portf, logf);
    int st = 0;
    int exited = 0;
    uint64_t t0 = now_ms();
    while (now_ms() - t0 < 10000) {
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) {
            exited = 1;
            break;
        }
        if (access(portf, F_OK) == 0)
            break;
        usleep(20000);
    }
    if (!exited) {
        th_stop(pid, 5000, NULL);
        size_t ln = 0;
        uint8_t *log = read_all(logf, &ln);
        die("%s: tsdbd did NOT refuse startup (still running or started serving!):\n%s", label, (char *)log);
    }
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 1) {
        size_t ln = 0;
        uint8_t *log = read_all(logf, &ln);
        die("%s: tsdbd exited with status 0x%x (want exit 1):\n%s", label, st, (char *)log);
    }

    size_t ln = 0;
    uint8_t *log = read_all(logf, &ln);
    int matched = 0;
    for (char *p = (char *)log; *p;) {
        char *nl = strchr(p, '\n');
        if (nl)
            *nl = '\0';
        if (strstr(p, want_path) && strstr(p, want_file_ver) && strstr(p, want_build_ver) &&
            strstr(p, STATEVER_WINDOW_MSG)) {
            matched = 1;
            printf("  [ok] %-22s -> %s\n", label, p);
            break;
        }
        p = nl ? nl + 1 : p + strlen(p);
    }
    if (!matched) {
        /* Re-read raw log for diagnostic print. */
        free(log);
        log = read_all(logf, &ln);
        die("%s: stderr missing single line naming path='%s', file_ver='%s', build_ver='%s', window='%s':\n%s",
            label, want_path, want_file_ver, want_build_ver, STATEVER_WINDOW_MSG, (char *)log);
    }
    free(log);

    if (state_dir) {
        snap_take(state_dir, &st_after);
        snap_assert_equal(label, &st_before, &st_after);
        snap_free(&st_before);
        snap_free(&st_after);
    }
    if (disk_dir) {
        snap_take(disk_dir, &dt_after);
        snap_assert_equal(label, &dt_before, &dt_after);
        snap_free(&dt_before);
        snap_free(&dt_after);
    }
    unlink(portf);
    g_cases++;
}

/* Expect tsdbd to exit 1 with a corruption/damage error and NEVER falsely emit STATEVER_WINDOW_MSG. */
static void expect_corrupt_not_version(const char *label, const char *state_dir, const char *disk_dir)
{
    char portf[PATH_MAX * 2 + 64], logf[PATH_MAX];
    th_portfile(portf, sizeof portf, g_root);
    fmt_path(logf, sizeof logf, "%s/%s.log", g_root, label);

    pid_t pid = spawn_tsdbd(state_dir, disk_dir, 0, 0, portf, logf);
    int st = 0;
    int exited = 0;
    uint64_t t0 = now_ms();
    while (now_ms() - t0 < 10000) {
        pid_t r = waitpid(pid, &st, WNOHANG);
        if (r == pid) {
            exited = 1;
            break;
        }
        if (access(portf, F_OK) == 0)
            break;
        usleep(20000);
    }
    if (!exited) {
        th_stop(pid, 5000, NULL);
        size_t ln = 0;
        uint8_t *log = read_all(logf, &ln);
        die("%s: corrupt file was NOT refused at startup:\n%s", label, (char *)log);
    }
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 1) {
        size_t ln = 0;
        uint8_t *log = read_all(logf, &ln);
        die("%s: expected exit 1 on corrupt file, got 0x%x:\n%s", label, st, (char *)log);
    }
    size_t ln = 0;
    uint8_t *log = read_all(logf, &ln);
    if (strstr((char *)log, STATEVER_WINDOW_MSG) != NULL)
        die("%s: corrupt file falsely triggered maintenance-window version message:\n%s", label, (char *)log);
    free(log);
    unlink(portf);
    printf("  [ok] %-22s -> refused as corrupt (not version mismatch)\n", label);
}

/* ---------------------------------------------------------------- file version bump helpers */

static void put_le32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void put_le64(uint8_t *p, uint64_t v)
{
    put_le32(p, (uint32_t)v);
    put_le32(p + 4, (uint32_t)(v >> 32));
}

static uint32_t get_le32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void bump_node_ver(const char *path, unsigned new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    char *s = (char *)b;
    if (strncmp(s, "version=1\n", 10) != 0)
        die("%s does not start with 'version=1\\n':\n%s", path, s);
    char out[4096];
    int r = snprintf(out, sizeof out, "version=%u\n%s", new_ver, s + 10);
    if (r <= 0 || (size_t)r >= sizeof out)
        die("overflow rewriting %s", path);
    write_all_keep_mode(path, out, (size_t)r);
    free(b);
}

static void strip_node_ver(const char *path)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    char *s = (char *)b;
    if (strncmp(s, "version=1\n", 10) != 0)
        die("%s does not start with 'version=1\\n':\n%s", path, s);
    write_all_keep_mode(path, s + 10, n - 10);
    free(b);
}

static void bump_snap_ver(const char *path, uint32_t new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n < 28 || meta_snapshot_version(b, n) != META_SNAP_VERSION)
        die("%s is not a valid META_SNAP_VERSION (%d) image", path, META_SNAP_VERSION);
    put_le32(b + 4, new_ver);
    uint32_t crc = iso_crc32c_buf(b, n - 4);
    put_le32(b + n - 4, crc);
    write_all_keep_mode(path, b, n);
    free(b);
}

static void find_first_raft_seg(const char *raft_dir, char *out, size_t cap)
{
    DIR *d = opendir(raft_dir);
    if (!d)
        die("opendir %s: %s", raft_dir, strerror(errno));
    struct dirent *e;
    int found = 0;
    while ((e = readdir(d)) != NULL) {
        if (strncmp(e->d_name, "log-", 4) == 0 && strlen(e->d_name) == 24) {
            fmt_path(out, cap, "%s/%s", raft_dir, e->d_name);
            found = 1;
            break;
        }
    }
    closedir(d);
    if (!found)
        die("no raft log-* segment found in %s", raft_dir);
}

static void bump_raft_seg_ver(const char *path, uint32_t new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n < 64 || memcmp(b, "ISORAFT1", 8) != 0 || get_le32(b + 8) != 2u)
        die("%s is not a valid v2 raft segment", path);
    put_le32(b + 8, new_ver);
    memset(b + 12, 0, 4);
    uint32_t crc = iso_crc32c_buf(b, 64);
    put_le32(b + 12, crc);
    write_all_keep_mode(path, b, n);
    free(b);
}

static void bump_raft_hard_ver(const char *path, char new_digit)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n < 4096)
        die("%s too short for raft hard state (%zu)", path, n);
    int bumped = 0;
    for (int i = 0; i < 2; i++) {
        size_t off = (size_t)i * 4096u;
        if (n >= off + 40 && memcmp(b + off, "ISOHARD1", 8) == 0) {
            b[off + 7] = (uint8_t)new_digit;
            /* CRC covers bytes [12..40), so header magic byte [7] keeps CRC valid. */
            bumped++;
        }
    }
    if (!bumped)
        die("%s had no ISOHARD1 slot to bump", path);
    write_all_keep_mode(path, b, n);
    free(b);
}

static void bump_disks_file_ver(const char *path, unsigned new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    char *s = (char *)b;
    if (strncmp(s, "tsdb disks 1\n", 13) != 0)
        die("%s does not start with 'tsdb disks 1\\n':\n%s", path, s);
    char *out = malloc(n + 32);
    if (!out)
        die("oom");
    int r = snprintf(out, n + 32, "tsdb disks %u\n%s", new_ver, s + 13);
    write_all_keep_mode(path, out, (size_t)r);
    free(out);
    free(b);
}

static void bump_disk_meta_ver(const char *path, uint32_t new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n != DISK_META_BYTES || memcmp(b, "TSDBDSK1", 8) != 0 || get_le32(b + 8) != DISK_META_VERSION)
        die("%s is not a valid DISK metadata file", path);
    put_le32(b + 8, new_ver);
    put_le64(b + 64, xxh64(b, 64, 0));
    write_all_keep_mode(path, b, n);
    free(b);
}

static void bump_db_meta_ver(const char *path, int new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    char *s = (char *)b;
    char old_line[64];
    snprintf(old_line, sizeof old_line, "version=%d\n", FORMAT_VERSION);
    char *pos = strstr(s, old_line);
    if (!pos)
        die("%s does not contain '%s':\n%s", path, old_line, s);
    char out[4096];
    size_t pre = (size_t)(pos - s);
    int r = snprintf(out, sizeof out, "%.*sversion=%d\n%s", (int)pre, s, new_ver, pos + strlen(old_line));
    if (r <= 0 || (size_t)r >= sizeof out)
        die("overflow rewriting %s", path);
    write_all_keep_mode(path, out, (size_t)r);
    free(b);
}

static void bump_repl_ver(const char *path, char new_digit)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n != 2 * REPLFILE_PAGE)
        die("%s unexpected size %zu", path, n);
    int bumped = 0;
    for (int i = 0; i < 2; i++) {
        uint8_t *p = b + (size_t)i * REPLFILE_PAGE;
        if (memcmp(p, "DS_BREP2", 8) == 0) {
            uint32_t len = get_le32(p + 16);
            if (len < 24 || len > REPLFILE_PAGE)
                die("%s slot %d bad len %u", path, i, len);
            p[7] = (uint8_t)new_digit;
            put_le64(p + len - 8, xxh64(p, len - 8, 0));
            bumped++;
        }
    }
    if (!bumped)
        die("%s had no DS_BREP2 slot", path);
    write_all_keep_mode(path, b, n);
    free(b);
}

static void bump_rstate_ver(const char *path, char new_digit)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n < 80 || b[0] != '2' || memcmp(b + 1, "RSTATST", 7) != 0)
        die("%s is not a valid v2 RSTATE (len=%zu)", path, n);
    b[0] = (uint8_t)new_digit;
    put_le64(b + n - 8, xxh64(b, n - 8, 0));
    write_all_keep_mode(path, b, n);
    free(b);
}

static void bump_fno_ver(const char *path, char new_digit)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n != 2 * 4096)
        die("%s unexpected FNO size %zu", path, n);
    int bumped = 0;
    for (int i = 0; i < 2; i++) {
        uint8_t *p = b + (size_t)i * 4096u;
        if (memcmp(p, "TSDBFNO1", 8) == 0) {
            p[7] = (uint8_t)new_digit;
            put_le64(p + 24, xxh64(p, 24, 0));
            bumped++;
        }
    }
    if (!bumped)
        die("%s had no TSDBFNO1 slot", path);
    write_all_keep_mode(path, b, n);
    free(b);
}

#ifdef TSDB_EC
static void bump_chunk_meta_ver(const char *path, unsigned new_ver)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    char *s = (char *)b;
    char old_pfx[64];
    int pl = snprintf(old_pfx, sizeof old_pfx, "tsdb chunk store %d\n", CHUNK_STORE_VERSION);
    if (pl <= 0 || strncmp(s, old_pfx, (size_t)pl) != 0)
        die("%s does not start with '%s':\n%s", path, old_pfx, s);
    char *sum_pos = strstr(s, "sum=");
    if (!sum_pos)
        die("%s missing sum= line:\n%s", path, s);
    char body[512], out[600];
    size_t mid_len = (size_t)(sum_pos - (s + pl));
    int bl = snprintf(body, sizeof body, "tsdb chunk store %u\n%.*s", new_ver, (int)mid_len, s + pl);
    if (bl <= 0 || (size_t)bl >= sizeof body)
        die("overflow building chunk META");
    int ol = snprintf(out, sizeof out, "%ssum=%016" PRIx64 "\n", body, xxh64(body, (size_t)bl, 0));
    write_all_keep_mode(path, out, (size_t)ol);
    free(b);
}

static void bump_chunk_epoch_ver(const char *path, char new_digit)
{
    size_t n = 0;
    uint8_t *b = read_all(path, &n);
    if (n != 2 * 4096)
        die("%s unexpected EPOCH size %zu", path, n);
    int bumped = 0;
    for (int i = 0; i < 2; i++) {
        uint8_t *p = b + (size_t)i * 4096u;
        if (memcmp(p, "TSDBEPO1", 8) == 0) {
            p[7] = (uint8_t)new_digit;
            put_le64(p + 24, xxh64(p, 24, 0));
            bumped++;
        }
    }
    if (!bumped)
        die("%s had no TSDBEPO1 slot", path);
    write_all_keep_mode(path, b, n);
    free(b);
}
#endif /* TSDB_EC */

/* ---------------------------------------------------------------- golden state setup */

static void build_golden_cluster(const char *g_state, const char *g_data)
{
    if (mkdir(g_state, 0700) != 0)
        die("mkdir %s: %s", g_state, strerror(errno));
    char why[256];
    disk_meta dm;
#ifdef TSDB_EC
    bool want_chunks = true;
#else
    bool want_chunks = false;
#endif
    if (disk_init2(g_data, DISK_CLASS_NVME, NULL, want_chunks, &dm, why, sizeof why) != 0)
        die("disk_init2 %s: %s", g_data, why);

    char portf[PATH_MAX * 2 + 64], logf[PATH_MAX];
    th_portfile(portf, sizeof portf, g_root);
    fmt_path(logf, sizeof logf, "%s/golden.log", g_root);
    pid_t pid = 0;
    int cport = 0, pport = 0;
    start_tsdbd_ok(g_state, g_data, 0, 0, portf, logf, &pid, &cport, &pport);

    char peer[64], out[4096];
    snprintf(peer, sizeof peer, "127.0.0.1:%d", pport);
    {
        char *argv[] = {g_cli, "cluster", "init", peer, "--secret-file", g_secret, NULL};
        int rc = run_cli(argv, out, sizeof out);
        if (rc != 0)
            die("cluster init failed (rc=%d): %s", rc, out);
    }
    {
        char *argv[] = {g_cli, "cluster", "volume", "add", peer, "sv", "--replicas", "1", "--secret-file", g_secret,
                        NULL};
        int rc = -1;
        for (uint64_t t0 = now_ms(); now_ms() - t0 < 15000; usleep(100000)) {
            rc = run_cli(argv, out, sizeof out);
            if (rc == 0)
                break;
        }
        if (rc != 0)
            die("volume add sv failed (rc=%d): %s", rc, out);
    }

    /* Write and drop data into volume sv so v1/META, v1/REPL, v1/FNO, v1/RSTATE are all created by this build. */
    tsdbc *c = NULL;
    for (uint64_t t0 = now_ms(); now_ms() - t0 < 15000; usleep(100000)) {
        if (tsdbc_connect("127.0.0.1", cport, &c) == 0)
            break;
    }
    if (!c)
        die("cannot connect to golden tsdbd on port %d", cport);
    tsdbc_set_retry(c, 15000);
    tsdb_sid sid = 0;
    int crc = -1;
    for (uint64_t t0 = now_ms(); now_ms() - t0 < 15000; usleep(100000)) {
        crc = tsdbc_series_at(c, "sv.m1", "sv", &sid);
        if (crc == 0)
            break;
    }
    if (crc != 0)
        die("series create in sv failed: %s", tsdb_strerror(crc));
    int64_t ts[4] = {1000, 2000, 3000, 4000};
    float vs[4] = {1.0f, 2.0f, 3.0f, 4.0f};
    if ((crc = tsdbc_insert_series(c, sid, ts, vs, 4)) != 0)
        die("insert into sv failed: %s", tsdb_strerror(crc));
    /* A delete_range writes a DROP marker on the leader, which forces RSTATE creation durably. */
    if ((crc = tsdbc_delete_range(c, sid, 0, 1500)) != 0)
        die("delete_range in sv failed: %s", tsdb_strerror(crc));
    tsdbc_close(c);

    /* Wait briefly for state/DISKS and v1/RSTATE to be persisted on disk. */
    char p_disks[PATH_MAX], p_rstate[PATH_MAX], p_snap[PATH_MAX];
    fmt_path(p_disks, sizeof p_disks, "%s/DISKS", g_state);
    fmt_path(p_rstate, sizeof p_rstate, "%s/v1/RSTATE", g_data);
    fmt_path(p_snap, sizeof p_snap, "%s/snapshot", g_state);
    for (uint64_t t0 = now_ms(); now_ms() - t0 < 10000; usleep(50000)) {
        if (access(p_disks, F_OK) == 0 && access(p_rstate, F_OK) == 0 && access(p_snap, F_OK) == 0)
            break;
    }

    int hung = 0;
    th_stop(pid, 15000, &hung);
    unlink(portf);
    if (hung)
        die("golden tsdbd hung on shutdown");

    /* Ensure state/copy exists (same snapshot image format as state/snapshot). */
    char p_copy[PATH_MAX];
    fmt_path(p_copy, sizeof p_copy, "%s/copy", g_state);
    if (access(p_copy, F_OK) != 0) {
        size_t sn = 0;
        uint8_t *sb = read_all(p_snap, &sn);
        write_all_mode(p_copy, sb, sn, 0600);
        free(sb);
    }

#ifdef TSDB_EC
    /* Create chunks/s1/EPOCH using this build's chunk_store_open + chunk_store_raise. */
    char cdir[PATH_MAX];
    fmt_path(cdir, sizeof cdir, "%s/chunks", g_data);
    chunk_store *cs = NULL;
    if ((crc = chunk_store_open(cdir, dm.store_id, &cs)) != 0)
        die("chunk_store_open %s: %s", cdir, tsdb_strerror(crc));
    if ((crc = chunk_store_raise(cs, 1, 1)) != 0)
        die("chunk_store_raise %s: %s", cdir, tsdb_strerror(crc));
    chunk_store_close(cs);
#endif

    /* Verify every expected state file exists in the golden snapshot. */
    const char *must_state[] = {"NODE", "IDENT", "snapshot", "copy", "DISKS", "raft/hard"};
    for (size_t i = 0; i < sizeof must_state / sizeof must_state[0]; i++) {
        char p[PATH_MAX];
        fmt_path(p, sizeof p, "%s/%s", g_state, must_state[i]);
        if (access(p, F_OK) != 0)
            die("golden state missing %s", p);
    }
    const char *must_data[] = {
        "DISK", "META", "v1/META", "v1/REPL", "v1/RSTATE", "v1/FNO",
#ifdef TSDB_EC
        "chunks/META", "chunks/s1/EPOCH",
#endif
    };
    for (size_t i = 0; i < sizeof must_data / sizeof must_data[0]; i++) {
        char p[PATH_MAX];
        fmt_path(p, sizeof p, "%s/%s", g_data, must_data[i]);
        if (access(p, F_OK) != 0)
            die("golden data missing %s", p);
    }
    /* Verify NODE actually has version=1 written by this build. */
    char p_node[PATH_MAX];
    fmt_path(p_node, sizeof p_node, "%s/NODE", g_state);
    size_t nn = 0;
    uint8_t *nb = read_all(p_node, &nn);
    if (strncmp((char *)nb, "version=1\n", 10) != 0)
        die("golden NODE does not start with 'version=1\\n':\n%s", (char *)nb);
    free(nb);
}

static void prepare_case(const char *g_state, const char *g_data, const char *name, char *c_state, size_t cs_cap,
                         char *c_data, size_t cd_cap)
{
    char cdir[PATH_MAX];
    fmt_path(cdir, sizeof cdir, "%s/case_%s", g_root, name);
    rm_tree(cdir);
    if (mkdir(cdir, 0755) != 0)
        die("mkdir %s: %s", cdir, strerror(errno));
    fmt_path(c_state, cs_cap, "%s/state", cdir);
    fmt_path(c_data, cd_cap, "%s/data", cdir);
    copy_tree(g_state, c_state);
    if (g_data)
        copy_tree(g_data, c_data);
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    th_watchdog("test_statever", 300);

    const char *tsdbd_env = getenv("TSDBD");
    const char *cli_env = getenv("TSDB_CLI");
    snprintf(g_tsdbd, sizeof g_tsdbd, "%s", tsdbd_env && *tsdbd_env ? tsdbd_env : "./build/tsdbd");
    snprintf(g_cli, sizeof g_cli, "%s", cli_env && *cli_env ? cli_env : "./build/tsdb");
    if (access(g_tsdbd, X_OK) != 0)
        die("tsdbd binary not executable: %s", g_tsdbd);
    if (access(g_cli, X_OK) != 0)
        die("tsdb CLI binary not executable: %s", g_cli);

    const char *scratch = (argc > 1 && *argv[1]) ? argv[1] : (getenv("TMPDIR") ? getenv("TMPDIR") : "/tmp");
    if (mkdir(scratch, 0755) != 0 && errno != EEXIST)
        die("mkdir %s: %s", scratch, strerror(errno));
    snprintf(g_root, sizeof g_root, "%s/tsdb_statever.XXXXXX", scratch);
    if (!mkdtemp(g_root))
        die("mkdtemp %s: %s", g_root, strerror(errno));

    fmt_path(g_secret, sizeof g_secret, "%s/cluster.secret", g_root);
    char serr[256];
    if (cluster_make_secret(g_secret, serr, sizeof serr) != 0)
        die("cluster_make_secret: %s", serr);

    char g_state[PATH_MAX], g_data[PATH_MAX];
    fmt_path(g_state, sizeof g_state, "%s/golden_state", g_root);
    fmt_path(g_data, sizeof g_data, "%s/golden_data", g_root);

    printf("test_statever: building golden cluster state...\n");
    build_golden_cluster(g_state, g_data);

    /* Sanity check: an unmodified copy of golden starts cleanly. */
    {
        char cs[PATH_MAX], cd[PATH_MAX], portf[PATH_MAX * 2 + 64], logf[PATH_MAX];
        prepare_case(g_state, g_data, "clean", cs, sizeof cs, cd, sizeof cd);
        th_portfile(portf, sizeof portf, g_root);
        fmt_path(logf, sizeof logf, "%s/clean.log", g_root);
        pid_t pid = 0;
        start_tsdbd_ok(cs, cd, 0, 0, portf, logf, &pid, NULL, NULL);
        th_stop(pid, 15000, NULL);
        unlink(portf);
        printf("  [ok] clean copy starts normally\n");
    }

    char cs[PATH_MAX], cd[PATH_MAX], target[PATH_MAX];
    char want_fv[64], want_bv[64];

    /* 1a. meta/NODE version = 2 (reads 1) */
    prepare_case(g_state, g_data, "node_ver2", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/NODE", cs);
    bump_node_ver(target, 2);
    expect_refused("node_ver2", cs, cd, 0, 0, target, "version 2", "reads 1");

    /* 1b. meta/NODE missing version= (pre-0.11.0) */
    prepare_case(g_state, g_data, "node_missing_ver", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/NODE", cs);
    strip_node_ver(target);
    expect_refused("node_missing_ver", cs, cd, 0, 0, target, "missing version, this build reads 1", "written before 0.11.0?");

    /* 1c. meta/NODE version = 2 in --witness mode (no disks_prepare) */
    prepare_case(g_state, NULL, "witness_node_ver2", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/NODE", cs);
    bump_node_ver(target, 2);
    expect_refused("witness_node_ver2", cs, NULL, 1, 0, target, "version 2", "reads 1");

    /* 2. metadata snapshot version = META_SNAP_VERSION + 1 */
    prepare_case(g_state, g_data, "snapshot", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/snapshot", cs);
    bump_snap_ver(target, (uint32_t)(META_SNAP_VERSION + 1));
    snprintf(want_fv, sizeof want_fv, "version %d", META_SNAP_VERSION + 1);
    snprintf(want_bv, sizeof want_bv, "reads version %d", META_SNAP_VERSION);
    expect_refused("snapshot", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 3. metadata copy version = META_SNAP_VERSION + 1 */
    prepare_case(g_state, g_data, "copy", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/copy", cs);
    bump_snap_ver(target, (uint32_t)(META_SNAP_VERSION + 1));
    expect_refused("copy", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 4. metadata snapshot.install version = META_SNAP_VERSION + 1 */
    prepare_case(g_state, g_data, "snapshot_install", cs, sizeof cs, cd, sizeof cd);
    {
        char ssrc[PATH_MAX];
        fmt_path(ssrc, sizeof ssrc, "%s/snapshot", cs);
        fmt_path(target, sizeof target, "%s/snapshot.install", cs);
        size_t sn = 0;
        uint8_t *sb = read_all(ssrc, &sn);
        write_all_mode(target, sb, sn, 0600);
        free(sb);
    }
    bump_snap_ver(target, (uint32_t)(META_SNAP_VERSION + 1));
    expect_refused("snapshot_install", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 5. raft/log-* segment SEG_VERSION = 3 (reads 2) */
    prepare_case(g_state, g_data, "raft_seg", cs, sizeof cs, cd, sizeof cd);
    {
        char rdir[PATH_MAX];
        fmt_path(rdir, sizeof rdir, "%s/raft", cs);
        find_first_raft_seg(rdir, target, sizeof target);
    }
    bump_raft_seg_ver(target, 3);
    expect_refused("raft_seg", cs, cd, 0, 0, target, "version 3", "reads 2");

    /* 5b. raft/log-* in --witness mode */
    prepare_case(g_state, NULL, "witness_raft_seg", cs, sizeof cs, cd, sizeof cd);
    {
        char rdir[PATH_MAX];
        fmt_path(rdir, sizeof rdir, "%s/raft", cs);
        find_first_raft_seg(rdir, target, sizeof target);
    }
    bump_raft_seg_ver(target, 3);
    expect_refused("witness_raft_seg", cs, NULL, 1, 0, target, "version 3", "reads 2");

    /* 6. raft/hard version = 2 (reads 1) */
    prepare_case(g_state, g_data, "raft_hard", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/raft/hard", cs);
    bump_raft_hard_ver(target, '2');
    expect_refused("raft_hard", cs, cd, 0, 0, target, "version 2", "reads 1");

    /* 7. state/DISKS version = 2 (reads 1) */
    prepare_case(g_state, g_data, "disks_file", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/DISKS", cs);
    bump_disks_file_ver(target, 2);
    expect_refused("disks_file", cs, cd, 0, 0, target, "version 2", "reads 1");

    /* 8. data/DISK version = DISK_META_VERSION + 1 (reads 1) */
    prepare_case(g_state, g_data, "disk_meta", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/%s", cd, DISK_META_FILE);
    bump_disk_meta_ver(target, DISK_META_VERSION + 1);
    snprintf(want_fv, sizeof want_fv, "version %u", DISK_META_VERSION + 1);
    snprintf(want_bv, sizeof want_bv, "reads %u", DISK_META_VERSION);
    expect_refused("disk_meta", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 9. root data/META version = FORMAT_VERSION + 1 */
    prepare_case(g_state, g_data, "root_meta", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/META", cd);
    bump_db_meta_ver(target, FORMAT_VERSION + 1);
    snprintf(want_fv, sizeof want_fv, "version %d", FORMAT_VERSION + 1);
    snprintf(want_bv, sizeof want_bv, "reads %d", FORMAT_VERSION);
    expect_refused("root_meta", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 10. volume data/v1/META version = FORMAT_VERSION + 1 */
    prepare_case(g_state, g_data, "cvol_meta", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/v1/META", cd);
    bump_db_meta_ver(target, FORMAT_VERSION + 1);
    expect_refused("cvol_meta", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 11. volume data/v1/REPL version = 3 (reads 2) */
    prepare_case(g_state, g_data, "cvol_repl", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/v1/REPL", cd);
    bump_repl_ver(target, '3');
    expect_refused("cvol_repl", cs, cd, 0, 0, target, "version 3", "reads 2");

    /* 12. volume data/v1/RSTATE version = 3 (reads 2) */
    prepare_case(g_state, g_data, "cvol_rstate", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/v1/RSTATE", cd);
    bump_rstate_ver(target, '3');
    expect_refused("cvol_rstate", cs, cd, 0, 0, target, "version 3", "reads 2");

    /* 13. volume data/v1/FNO version = 2 (reads 1) */
    prepare_case(g_state, g_data, "cvol_fno", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/v1/FNO", cd);
    bump_fno_ver(target, '2');
    expect_refused("cvol_fno", cs, cd, 0, 0, target, "version 2", "reads 1");

#ifdef TSDB_EC
    /* 14. chunk store data/chunks/META version = CHUNK_STORE_VERSION + 1 */
    prepare_case(g_state, g_data, "chunk_meta", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/chunks/META", cd);
    bump_chunk_meta_ver(target, CHUNK_STORE_VERSION + 1);
    snprintf(want_fv, sizeof want_fv, "version %d", CHUNK_STORE_VERSION + 1);
    snprintf(want_bv, sizeof want_bv, "reads %d", CHUNK_STORE_VERSION);
    expect_refused("chunk_meta", cs, cd, 0, 0, target, want_fv, want_bv);

    /* 15. chunk store data/chunks/s1/EPOCH version = 2 (reads 1) */
    prepare_case(g_state, g_data, "chunk_epoch", cs, sizeof cs, cd, sizeof cd);
    fmt_path(target, sizeof target, "%s/chunks/s1/EPOCH", cd);
    bump_chunk_epoch_ver(target, '2');
    expect_refused("chunk_epoch", cs, cd, 0, 0, target, "version 2", "reads 1");
#else
    printf("  [skip] chunk_meta / chunk_epoch (NO_EC=1 build)\n");
#endif

    /* 16. Standalone (non-cluster) engine META and FNO version mismatches */
    {
        char sdir[PATH_MAX], sdir_fno[PATH_MAX], portf[PATH_MAX * 2 + 64], logf[PATH_MAX];
        fmt_path(sdir, sizeof sdir, "%s/standalone", g_root);
        fmt_path(sdir_fno, sizeof sdir_fno, "%s/standalone_fno", g_root);
        if (mkdir(sdir, 0755) != 0)
            die("mkdir %s: %s", sdir, strerror(errno));
        th_portfile(portf, sizeof portf, g_root);
        fmt_path(logf, sizeof logf, "%s/standalone_init.log", g_root);
        pid_t pid = 0;
        start_tsdbd_ok(NULL, sdir, 0, 1, portf, logf, &pid, NULL, NULL);
        th_stop(pid, 15000, NULL);
        unlink(portf);
        copy_tree(sdir, sdir_fno);

        fmt_path(target, sizeof target, "%s/META", sdir);
        bump_db_meta_ver(target, FORMAT_VERSION + 1);
        snprintf(want_fv, sizeof want_fv, "version %d", FORMAT_VERSION + 1);
        snprintf(want_bv, sizeof want_bv, "reads version %d", FORMAT_VERSION);
        expect_refused("standalone_meta", NULL, sdir, 0, 1, target, want_fv, want_bv);

        fmt_path(target, sizeof target, "%s/FNO", sdir_fno);
        bump_fno_ver(target, '2');
        expect_refused("standalone_fno", NULL, sdir_fno, 0, 1, target, "version 2", "reads 1");
    }

    /* Negative tests: corrupt checksums (bit-flips without updated checksum) and damaged/truncated NODE must NEVER
     * falsely trigger STATEVER_WINDOW_MSG. */
    {
        /* Empty / truncated NODE -> refused as damaged, not version mismatch. */
        prepare_case(g_state, g_data, "neg_node_empty", cs, sizeof cs, cd, sizeof cd);
        fmt_path(target, sizeof target, "%s/NODE", cs);
        write_all_keep_mode(target, "", 0);
        expect_corrupt_not_version("neg_node_empty", cs, cd);

        /* Duplicate version= lines in NODE -> refused as damaged, not version mismatch. */
        prepare_case(g_state, g_data, "neg_node_dupver", cs, sizeof cs, cd, sizeof cd);
        fmt_path(target, sizeof target, "%s/NODE", cs);
        {
            size_t n = 0;
            uint8_t *b = read_all(target, &n);
            char out[4096];
            int r = snprintf(out, sizeof out, "version=1\n%s", (char *)b);
            write_all_keep_mode(target, out, (size_t)r);
            free(b);
        }
        expect_corrupt_not_version("neg_node_dupver", cs, cd);

        /* DISK with bumped version byte but stale checksum -> refused as corrupt, not version mismatch. */
        prepare_case(g_state, g_data, "neg_disk_badsum", cs, sizeof cs, cd, sizeof cd);
        fmt_path(target, sizeof target, "%s/%s", cd, DISK_META_FILE);
        {
            size_t n = 0;
            uint8_t *b = read_all(target, &n);
            put_le32(b + 8, DISK_META_VERSION + 1);
            write_all_keep_mode(target, b, n);
            free(b);
        }
        if (disk_check_version(cd, NULL, NULL) != 0)
            die("neg_disk_badsum: disk_check_version falsely reported version mismatch on stale checksum");
        expect_corrupt_not_version("neg_disk_badsum", cs, cd);

        /* raft/log-* with bumped SEG_VERSION but stale header CRC -> refused as corrupt, not version mismatch. */
        prepare_case(g_state, g_data, "neg_raft_badcrc", cs, sizeof cs, cd, sizeof cd);
        {
            char rdir[PATH_MAX];
            fmt_path(rdir, sizeof rdir, "%s/raft", cs);
            find_first_raft_seg(rdir, target, sizeof target);
            size_t n = 0;
            uint8_t *b = read_all(target, &n);
            put_le32(b + 8, 3u);
            write_all_keep_mode(target, b, n);
            free(b);
        }
        expect_corrupt_not_version("neg_raft_badcrc", cs, cd);

        /* Direct check helpers on corrupt checksums in REPL, FNO, RSTATE (both '1' and '3'), and chunks: */
        prepare_case(g_state, g_data, "neg_badsums_unit", cs, sizeof cs, cd, sizeof cd);
        {
            /* REPL: flip byte 7 without updating xxh64 */
            fmt_path(target, sizeof target, "%s/v1/REPL", cd);
            size_t n = 0;
            uint8_t *b = read_all(target, &n);
            b[7] = '3';
            b[REPLFILE_PAGE + 7] = '3';
            write_all_keep_mode(target, b, n);
            free(b);
            if (replfile_check_version(target, NULL, NULL) != 0)
                die("neg_badsums_unit: replfile_check_version falsely matched stale checksum");

            /* FNO: flip byte 7 without updating xxh64 */
            fmt_path(target, sizeof target, "%s/v1/FNO", cd);
            b = read_all(target, &n);
            b[7] = '2';
            b[4096 + 7] = '2';
            write_all_keep_mode(target, b, n);
            free(b);
            if (fno_check_version(target, NULL, NULL) != 0)
                die("neg_badsums_unit: fno_check_version falsely matched stale checksum");

            /* RSTATE: flip magic to '1' and '3' without updating xxh64 -> neither triggers version refusal */
            fmt_path(target, sizeof target, "%s/v1/RSTATE", cd);
            b = read_all(target, &n);
            b[0] = '1';
            write_all_keep_mode(target, b, n);
            char verr[512];
            struct disk_spec sp = {0};
            fmt_path(sp.path, sizeof sp.path, "%s", cd);
            struct disks_cfg dcfg = {.specs = &sp, .nspecs = 1, .state_dir = cs, .allow_shared_device = 1};
            /* Restore clean REPL/FNO first so only RSTATE is tested by disks_prepare preflight. */
            char clean_v1[PATH_MAX], dst_v1[PATH_MAX];
            fmt_path(clean_v1, sizeof clean_v1, "%s/v1/REPL", g_data);
            fmt_path(dst_v1, sizeof dst_v1, "%s/v1/REPL", cd);
            size_t cn = 0;
            uint8_t *cb = read_all(clean_v1, &cn);
            write_all_keep_mode(dst_v1, cb, cn);
            free(cb);
            fmt_path(clean_v1, sizeof clean_v1, "%s/v1/FNO", g_data);
            fmt_path(dst_v1, sizeof dst_v1, "%s/v1/FNO", cd);
            cb = read_all(clean_v1, &cn);
            write_all_keep_mode(dst_v1, cb, cn);
            free(cb);
            verr[0] = '\0';
            if (disks_prepare(&dcfg, verr, sizeof verr) != 0 && strstr(verr, STATEVER_WINDOW_MSG))
                die("neg_badsums_unit: corrupt 1RSTATST falsely matched version refusal: %s", verr);
            b[0] = '3';
            write_all_keep_mode(target, b, n);
            verr[0] = '\0';
            if (disks_prepare(&dcfg, verr, sizeof verr) != 0 && strstr(verr, STATEVER_WINDOW_MSG))
                die("neg_badsums_unit: corrupt 3RSTATST falsely matched version refusal: %s", verr);
            free(b);

#ifdef TSDB_EC
            /* chunks/META and chunks/s1/EPOCH with bumped version byte but stale checksum */
            char cpath[PATH_MAX];
            fmt_path(cpath, sizeof cpath, "%s/chunks", cd);
            fmt_path(target, sizeof target, "%s/META", cpath);
            b = read_all(target, &n);
            char *vp = strstr((char *)b, "tsdb chunk store ");
            if (!vp)
                die("bad chunks/META");
            vp[17] = '2';
            write_all_keep_mode(target, b, n);
            free(b);
            verr[0] = '\0';
            if (chunk_store_check_versions(cpath, verr, sizeof verr) != 0)
                die("neg_badsums_unit: chunk_store_check_versions falsely matched stale META sum: %s", verr);
            /* Restore META, flip EPOCH magic without updating xxh64 */
            fmt_path(clean_v1, sizeof clean_v1, "%s/chunks/META", g_data);
            cb = read_all(clean_v1, &cn);
            write_all_keep_mode(target, cb, cn);
            free(cb);
            fmt_path(target, sizeof target, "%s/s1/EPOCH", cpath);
            b = read_all(target, &n);
            b[7] = '2';
            b[4096 + 7] = '2';
            write_all_keep_mode(target, b, n);
            free(b);
            verr[0] = '\0';
            if (chunk_store_check_versions(cpath, verr, sizeof verr) != 0)
                die("neg_badsums_unit: chunk_store_check_versions falsely matched stale EPOCH sum: %s", verr);
#endif
        }
        printf("  [ok] %-22s -> corrupt checksums never misclassified as version mismatch\n", "neg_badsums_unit");

        /* raft/hard: single-slot older bit-flip alongside a valid newer ISOHARD1 slot must NOT trigger refusal. */
        prepare_case(g_state, g_data, "neg_hard_older_flip", cs, sizeof cs, cd, sizeof cd);
        {
            fmt_path(target, sizeof target, "%s/raft/hard", cs);
            size_t n = 0;
            uint8_t *b = read_all(target, &n);
            if (n < 2 * 4096)
                die("raft/hard shorter than 2 slots (%zu)", n);
            /* Make slot 0 a valid ISOHARD1 at seq=10, and slot 1 a bit-flipped ISOHARD2 at seq=5 (lower seq). */
            uint8_t *s0 = b;
            uint8_t *s1 = b + 4096;
            memset(s0, 0, 4096);
            memcpy(s0, "ISOHARD1", 8);
            put_le64(s0 + 12, 10u);
            put_le64(s0 + 20, 2u);
            put_le32(s0 + 28, 1u);
            put_le32(s0 + 8, iso_crc32c_buf(s0 + 12, 28));
            memset(s1, 0, 4096);
            memcpy(s1, "ISOHARD2", 8);
            put_le64(s1 + 12, 5u);
            put_le64(s1 + 20, 1u);
            put_le32(s1 + 28, 1u);
            put_le32(s1 + 8, iso_crc32c_buf(s1 + 12, 28));
            write_all_keep_mode(target, b, n);
            free(b);
            char verr[512] = "";
            if (cluster_check_state_versions(cs, verr, sizeof verr) != 0)
                die("neg_hard_older_flip: older flipped hard slot falsely triggered refusal: %s", verr);
        }
        printf("  [ok] %-22s -> older hard slot bit-flip superseded by newer ISOHARD1\n", "neg_hard_older_flip");
    }

    rm_tree(g_root);
    printf("test_statever: OK (all %d startup version refusal cases + negative checks passed, byte-identical)\n",
           g_cases);
    return 0;
}
