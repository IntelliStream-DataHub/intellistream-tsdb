/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * test_harness_hooks: the engine-side test hooks of the self-heal harness (design heal 12.1), which have no
 * behaviour without TSDB_TEST_HOOKS:
 *  - part_test_private_flip: a byte of a part is flipped in this process's mapping only. A query that verifies
 *    checksums sees TSDB_ERR_CORRUPT; the file (pread), its hashes and the scrub (pread-only) see nothing.
 *  - part_test_crc32: TSDB_TEST_CRC32=1 is read, and off without it.
 *
 * `--mutant NAME` plants a bug in the test's use of the hook, which a check must catch:
 *   noflip     the flip is not made (the query stays clean)
 *   filewrite  the byte is flipped in the file instead (the scrub then sees it, and the file differs)
 * and TSDB_HARNESS_MUTANT=flipwrongbyte|flipnocopy|norestore plants one in the hooks themselves (src/part.c).
 *
 *   test_harness_hooks [--mutant noflip|filewrite] [scratch dir]
 */
#define _GNU_SOURCE
#include "internal.h"
#include "scrub.h"

#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#ifdef TSDB_TEST_HOOKS
static int failures;
#define CHECK(c, ...)                                                                                       \
    do {                                                                                                    \
        if (!(c)) {                                                                                         \
            printf("FAIL %s:%d: %s: ", __FILE__, __LINE__, #c);                                             \
            printf(__VA_ARGS__);                                                                            \
            printf("\n");                                                                                   \
            failures++;                                                                                     \
        }                                                                                                   \
    } while (0)

static int count_cb(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    (void)ts;
    (void)v;
    *(size_t *)ctx += n;
    return 0;
}

static int hh_read_file(const char *path, uint8_t *buf, size_t n)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    ssize_t r = pread(fd, buf, n, 0);
    close(fd);
    return r == (ssize_t)n ? 0 : -1;
}

static void test_private_flip(const char *base, const char *mut)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/hh-%d", base, (int)getpid());
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0 || mkdir(dir, 0755) != 0) {
        perror("mkdir");
        exit(2);
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.granule_rows = 64;
    o.merge_threads = 0;
    o.verify_checksums = 1;
    o.fsync = 0;
    eng *db = NULL;
    CHECK(eng_open(dir, &o, &db) == 0, "eng_open");
    uint32_t sid = 0;
    CHECK(eng_series(db, "h.s", TSDB_FLOAT32, &sid) == 0, "series");
    enum { N = 640 };
    int64_t ts[N];
    float vs[N];
    for (int i = 0; i < N; i++) {
        ts[i] = 1000 + (int64_t)i * 1000;
        vs[i] = 1.0f + (float)i * 0.25f;
    }
    CHECK(eng_insert_series(db, TSDB_FLOAT32, sid, ts, vs, N) == 0, "insert");
    CHECK(mt_flush(db) == 0, "flush");

    pthread_mutex_lock(&db->lock);
    part *p = db->nparts ? db->parts[0] : NULL;
    char name[96] = "";
    granule g = {0};
    size_t flen = 0;
    if (p) {
        snprintf(name, sizeof name, "%s", p->name);
        gx_load(p, p->ng / 2, GW_LOC, &g);
        flen = p->map_len;
    }
    pthread_mutex_unlock(&db->lock);
    CHECK(p && flen > 0 && g.ts_len + g.val_len > 0, "a part with a granule");
    if (!p || !flen)
        exit(2);

    char path[PATH_MAX + 128];
    snprintf(path, sizeof path, "%s/%s", dir, name);
    uint8_t *before = malloc(flen), *after = malloc(flen);
    CHECK(before && after && hh_read_file(path, before, flen) == 0, "read the part file");

    size_t rows = 0;
    CHECK(eng_query_raw_ex(db, sid, 0, INT64_MAX, false, 0, count_cb, &rows) == 0 && rows == N,
          "clean query before the flip: rows=%zu", rows);

    size_t off = (size_t)g.off + ((size_t)g.ts_len + g.val_len) / 2;
    int frc = 0;
    if (mut && strcmp(mut, "noflip") == 0) {
        /* nothing */
    } else if (mut && strcmp(mut, "filewrite") == 0) {
        int fd = open(path, O_RDWR | O_CLOEXEC);
        uint8_t b = 0;
        CHECK(fd >= 0 && pread(fd, &b, 1, (off_t)off) == 1, "open for the file flip");
        b ^= 0xff;
        CHECK(pwrite(fd, &b, 1, (off_t)off) == 1, "file flip");
        close(fd);
    } else {
        frc = part_test_private_flip(p, off);
    }
    CHECK(frc == 0, "part_test_private_flip rc=%d", frc);

    /* exactly byte `off` of the mapping differs from the file, by xor 0xff; the rest of its page and the other pages
     * equal the file (a hook that flips another byte, or leaves the page empty, is not what the tests rely on) */
    if (frc == 0 && !(mut && *mut)) {
        size_t ndiff = 0, at = 0;
        for (size_t i = 0; i < flen; i++)
            if (p->map[i] != before[i])
                ndiff++, at = i;
        CHECK(ndiff == 1 && at == off && p->map[off] == (uint8_t)(before[off] ^ 0xff),
              "the mapping differs from the file in %zu bytes (last at %zu), want exactly byte %zu flipped", ndiff, at, off);
    }

    rows = 0;
    int qrc = eng_query_raw_ex(db, sid, 0, INT64_MAX, false, 0, count_cb, &rows);
    CHECK(qrc == TSDB_ERR_CORRUPT, "query through the flipped mapping: rc=%d (want CORRUPT %d)", qrc, TSDB_ERR_CORRUPT);

    /* what is on disk and what a pread-only reader sees is untouched */
    CHECK(hh_read_file(path, after, flen) == 0 && memcmp(before, after, flen) == 0, "the file bytes are unchanged");
    scrub_cursor cur = {0};
    scrub_report rep;
    uint32_t dmg = 0;
    for (int guard = 0; guard < 1000; guard++) {
        int rc = eng_scrub_step(db, 0, &cur, &rep);
        CHECK(rc == 0, "scrub step rc=%d", rc);
        if (rc != 0)
            break;
        dmg += rep.damaged;
        if (rep.pass_done)
            break;
    }
    CHECK(dmg == 0, "the scrub (pread) finds nothing in a private flip: damaged=%u", dmg);
    /* the page cache after a repair write: the write of the good byte, then the page shows the file again */
    if (frc == 0 && !(mut && *mut)) {
        int fd = open(path, O_RDWR | O_CLOEXEC);
        CHECK(fd >= 0 && pwrite(fd, before + off, 1, (off_t)off) == 1, "the repair write");
        if (fd >= 0)
            close(fd);
        CHECK(part_test_private_restore(p, db->dirfd, off) == 0, "part_test_private_restore");
        CHECK(memcmp(p->map, before, flen) == 0, "after the restore the mapping equals the file again");
        rows = 0;
        CHECK(eng_query_raw_ex(db, sid, 0, INT64_MAX, false, 0, count_cb, &rows) == 0 && rows == N,
              "the query is clean after the restore: rows=%zu", rows);
    }
    free(before);
    free(after);
    CHECK(eng_close(db) == 0, "close");
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    (void)!system(cmd);
}

static void test_crc32_env(void)
{
    unsetenv("TSDB_TEST_CRC32");
    pid_t c = fork();
    if (c == 0) {
        _exit(part_test_crc32() ? 1 : 0); /* off without the variable */
    }
    int st = 0;
    CHECK(waitpid(c, &st, 0) == c && WIFEXITED(st) && WEXITSTATUS(st) == 0, "TSDB_TEST_CRC32 unset: off (st=%d)", st);
    setenv("TSDB_TEST_CRC32", "0", 1);
    c = fork();
    if (c == 0)
        _exit(part_test_crc32() ? 1 : 0);
    CHECK(waitpid(c, &st, 0) == c && WIFEXITED(st) && WEXITSTATUS(st) == 0, "TSDB_TEST_CRC32=0: off (st=%d)", st);
    setenv("TSDB_TEST_CRC32", "1", 1);
    c = fork(); /* in a child: the flag is read once per process, and the parent may have read it already */
    if (c == 0)
        _exit(part_test_crc32() ? 0 : 1);
    CHECK(waitpid(c, &st, 0) == c && WIFEXITED(st) && WEXITSTATUS(st) == 0, "TSDB_TEST_CRC32=1: on (st=%d)", st);
}
#endif

int main(int argc, char **argv)
{
#ifndef TSDB_TEST_HOOKS
    (void)argc, (void)argv;
    printf("test_harness_hooks: skipped (built without TSDB_TEST_HOOKS)\n");
    return 0;
#else
    const char *mut = NULL, *dir = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc)
            mut = argv[++i];
        else if (argv[i][0] != '-')
            dir = argv[i];
        else {
            fprintf(stderr, "usage: test_harness_hooks [--mutant noflip|filewrite] [DIR]\n");
            return 2;
        }
    }
    const char *base = dir && *dir ? dir : "/tmp";
    mkdir(base, 0755);
    test_private_flip(base, mut);
    test_crc32_env();
    if (failures) {
        printf("test_harness_hooks: %d FAILED\n", failures);
        return 1;
    }
    printf("test_harness_hooks: ok\n");
    return 0;
#endif
}
