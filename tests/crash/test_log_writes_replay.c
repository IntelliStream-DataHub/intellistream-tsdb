/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * test_log_writes_replay: unprivileged unit test for build/log-writes-replay.
 *
 * Synthesizes valid Linux dm-log-writes binary logs containing normal writes, FLUSH (both
 * pure flush and REQ_PREFLUSH with payload), FUA, DISCARD, and MARK entries, then tests:
 *   - --inspect and --list-barriers output (including --stop-at-mark truncation and missing mark error)
 *   - --to-mark and --print-last-mark
 *   - --after-flush strict drop (including verifying FLUSH-with-payload data is excluded from durable prefix)
 *   - --after-flush --reorder-seed --tear (verifying durable prefix intact and volatile window varied)
 *   - truncated / stale superblock nr_entries handling
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define WRITE_LOG_MAGIC   0x6a736677736872ULL
#define WRITE_LOG_VERSION 1ULL
#define LOG_FLUSH_FLAG    (1ULL << 0)
#define LOG_FUA_FLAG      (1ULL << 1)
#define LOG_DISCARD_FLAG  (1ULL << 2)
#define LOG_MARK_FLAG     (1ULL << 3)

struct log_write_super {
    uint64_t magic;
    uint64_t version;
    uint64_t nr_entries;
    uint32_t sectorsize;
};

struct log_write_entry {
    uint64_t sector;
    uint64_t nr_sectors;
    uint64_t flags;
    uint64_t data_len;
};

static int failures = 0;

#define CHECK(c)                                                              \
    do {                                                                      \
        if (!(c)) {                                                           \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);      \
            failures++;                                                       \
        }                                                                     \
    } while (0)

static void write_all(int fd, const void *buf, size_t n) {
    const uint8_t *p = (const uint8_t *)buf;
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w <= 0) {
            perror("write");
            exit(1);
        }
        p += (size_t)w;
        n -= (size_t)w;
    }
}

static void append_entry(int fd, uint32_t ss, uint64_t sector, uint64_t nr_sectors,
                         uint64_t flags, const char *mark, const uint8_t *data) {
    uint8_t *hdr = calloc(1, ss);
    struct log_write_entry e = {
        .sector = sector,
        .nr_sectors = nr_sectors,
        .flags = flags,
        .data_len = mark ? strlen(mark) : 0,
    };
    memcpy(hdr, &e, sizeof(e));
    if (mark) memcpy(hdr + sizeof(e), mark, e.data_len);
    write_all(fd, hdr, ss);
    free(hdr);
    if (data && nr_sectors > 0 && !(flags & (LOG_DISCARD_FLAG | LOG_MARK_FLAG))) {
        write_all(fd, data, (size_t)(nr_sectors * ss));
    }
}

static int run_cmd_capture(char *const argv[], char *out, size_t out_sz) {
    int pfd[2] = {-1, -1};
    if (out && out_sz > 0) {
        out[0] = '\0';
        if (pipe(pfd) < 0) return -1;
    }
    pid_t pid = fork();
    if (pid < 0) {
        if (pfd[0] >= 0) { close(pfd[0]); close(pfd[1]); }
        return -1;
    }
    if (pid == 0) {
        if (pfd[1] >= 0) {
            dup2(pfd[1], STDOUT_FILENO);
            close(pfd[0]);
            close(pfd[1]);
        }
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0) {
            dup2(devnull, STDERR_FILENO);
            close(devnull);
        }
        execv(argv[0], argv);
        _exit(127);
    }
    if (pfd[1] >= 0) close(pfd[1]);
    if (pfd[0] >= 0) {
        size_t pos = 0;
        while (pos + 1 < out_sz) {
            ssize_t n = read(pfd[0], out + pos, out_sz - 1 - pos);
            if (n < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (n == 0) break;
            pos += (size_t)n;
        }
        out[pos] = '\0';
        close(pfd[0]);
    }
    int st = 0;
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {}
    return (WIFEXITED(st) && WEXITSTATUS(st) == 0) ? 0 : -1;
}

static void read_sector(const char *path, uint64_t sector, uint32_t ss, uint8_t *out) {
    int fd = open(path, O_RDONLY);
    CHECK(fd >= 0);
    if (fd < 0) return;
    ssize_t n = pread(fd, out, ss, (off_t)(sector * ss));
    CHECK(n == (ssize_t)ss);
    close(fd);
}

static void make_zero_img(const char *path, size_t bytes) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0);
    if (fd >= 0) {
        CHECK(ftruncate(fd, (off_t)bytes) == 0);
        close(fd);
    }
}

int main(int argc, char **argv) {
    const char *scratch = (argc > 1) ? argv[1] : "/tmp";
    const char *bin = (argc > 2) ? argv[2] : "./build/log-writes-replay";

    char dir[512];
    snprintf(dir, sizeof(dir), "%s/tsdb-lwr-XXXXXX", scratch);
    if (!mkdtemp(dir)) {
        perror("mkdtemp");
        return 1;
    }

    char logp[600], imgp[600], truncp[600];
    snprintf(logp, sizeof(logp), "%s/log.bin", dir);
    snprintf(imgp, sizeof(imgp), "%s/disk.img", dir);
    snprintf(truncp, sizeof(truncp), "%s/trunc.bin", dir);

    const uint32_t ss = 512;
    int fd = open(logp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0);

    /*
     * Synthetic log (12 entries):
     *   0: write sector 0 (2 sectors) = 0x11
     *   1: FLUSH with payload at sector 10 (1 sector) = 0x66 (barrier 0: REQ_PREFLUSH makes [0,1)
     *      durable; entry 1's own payload belongs to the post-barrier volatile window!)
     *   2: MARK "ack_1"
     *   3: write sector 2 (2 sectors) = 0x22
     *   4: FUA write sector 4 (1 sector) = 0x33 (barrier 1: FUA includes entry 4)
     *   5: MARK "ack_2"
     *   6: write sector 5 (4 sectors) = 0x44 (volatile after barrier 1)
     *   7: DISCARD sector 0 (1 sector) (volatile after barrier 1)
     *   8: write sector 9 (1 sector) = 0x55 (volatile after barrier 1)
     *   9: MARK "powercut"
     *  10: write sector 11 (1 sector) = 0x77 (post-powercut umount write; must be excluded)
     *  11: FLUSH (post-powercut; must be excluded by --stop-at-mark powercut)
     */
    uint8_t sup_buf[512];
    memset(sup_buf, 0, sizeof(sup_buf));
    struct log_write_super sup = {
        .magic = WRITE_LOG_MAGIC,
        .version = WRITE_LOG_VERSION,
        .nr_entries = 12,
        .sectorsize = ss,
    };
    memcpy(sup_buf, &sup, sizeof(sup));
    write_all(fd, sup_buf, ss);

    uint8_t b11[1024], b22[1024], b33[512], b44[2048], b55[512], b66[512], b77[512];
    memset(b11, 0x11, sizeof(b11));
    memset(b22, 0x22, sizeof(b22));
    memset(b33, 0x33, sizeof(b33));
    memset(b44, 0x44, sizeof(b44));
    memset(b55, 0x55, sizeof(b55));
    memset(b66, 0x66, sizeof(b66));
    memset(b77, 0x77, sizeof(b77));

    append_entry(fd, ss, 0, 2, 0, NULL, b11);
    append_entry(fd, ss, 10, 1, LOG_FLUSH_FLAG, NULL, b66);
    append_entry(fd, ss, 0, 0, LOG_MARK_FLAG, "ack_1", NULL);
    append_entry(fd, ss, 2, 2, 0, NULL, b22);
    append_entry(fd, ss, 4, 1, LOG_FUA_FLAG, NULL, b33);
    append_entry(fd, ss, 0, 0, LOG_MARK_FLAG, "ack_2", NULL);
    append_entry(fd, ss, 5, 4, 0, NULL, b44);
    append_entry(fd, ss, 0, 1, LOG_DISCARD_FLAG, NULL, NULL);
    append_entry(fd, ss, 9, 1, 0, NULL, b55);
    append_entry(fd, ss, 0, 0, LOG_MARK_FLAG, "powercut", NULL);
    append_entry(fd, ss, 11, 1, 0, NULL, b77);
    append_entry(fd, ss, 0, 0, LOG_FLUSH_FLAG, NULL, NULL);
    close(fd);

    char out[4096];
    uint8_t sec[512];

    /* 1. --inspect with --stop-at-mark powercut */
    char *inspect_argv[] = { (char *)bin, "--inspect", logp, "--stop-at-mark", "powercut", NULL };
    CHECK(run_cmd_capture(inspect_argv, out, sizeof(out)) == 0);
    CHECK(strstr(out, "parsed=9") != NULL);
    CHECK(strstr(out, "flushes=1 fua=1 discards=1 marks=2") != NULL);
    CHECK(strstr(out, "label=ack_1") != NULL);
    CHECK(strstr(out, "label=ack_2") != NULL);
    CHECK(strstr(out, "label=powercut") == NULL);

    /* 2. Missing --stop-at-mark must fail loudly */
    char *bad_stop[] = { (char *)bin, "--inspect", logp, "--stop-at-mark", "no_such_mark", NULL };
    CHECK(run_cmd_capture(bad_stop, out, sizeof(out)) != 0);

    /* 3. --list-barriers with --stop-at-mark powercut */
    char *list_argv[] = { (char *)bin, "--list-barriers", logp, "--stop-at-mark", "powercut", NULL };
    CHECK(run_cmd_capture(list_argv, out, sizeof(out)) == 0);
    CHECK(strstr(out, "1\tFLUSH\t0\t-") != NULL);
    CHECK(strstr(out, "2\tMARK\t1\tack_1") != NULL);
    CHECK(strstr(out, "4\tFUA\t1\tack_1") != NULL);
    CHECK(strstr(out, "5\tMARK\t2\tack_2") != NULL);
    CHECK(strstr(out, "powercut") == NULL);

    /* 4. --after-flush 0 (strict drop): FLUSH with payload at entry 1 must NOT apply sector 10! */
    make_zero_img(imgp, 16 * ss);
    char *rf0[] = { (char *)bin, "--replay", logp, imgp, "--stop-at-mark", "powercut",
                    "--after-flush", "0", "--print-last-mark", NULL };
    CHECK(run_cmd_capture(rf0, out, sizeof(out)) == 0);
    CHECK(strcmp(out, "-\n") == 0);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x11 && sec[511] == 0x11);
    read_sector(imgp, 1, ss, sec);  CHECK(sec[0] == 0x11);
    read_sector(imgp, 10, ss, sec); CHECK(sec[0] == 0x00); /* payload of REQ_PREFLUSH excluded */
    read_sector(imgp, 2, ss, sec);  CHECK(sec[0] == 0x00);

    /* 5. --after-flush 1 (FUA included, volatile tail dropped): sector 10=0x66, 2..3=0x22, 4=0x33, 5=0x00, 11=0x00 */
    make_zero_img(imgp, 16 * ss);
    char *rf1[] = { (char *)bin, "--replay", logp, imgp, "--stop-at-mark", "powercut",
                    "--after-flush", "1", "--print-last-mark", NULL };
    CHECK(run_cmd_capture(rf1, out, sizeof(out)) == 0);
    CHECK(strcmp(out, "ack_1\n") == 0);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x11);
    read_sector(imgp, 10, ss, sec); CHECK(sec[0] == 0x66);
    read_sector(imgp, 2, ss, sec);  CHECK(sec[0] == 0x22);
    read_sector(imgp, 4, ss, sec);  CHECK(sec[0] == 0x33);
    read_sector(imgp, 5, ss, sec);  CHECK(sec[0] == 0x00);
    read_sector(imgp, 9, ss, sec);  CHECK(sec[0] == 0x00);
    read_sector(imgp, 11, ss, sec); CHECK(sec[0] == 0x00);

    /* 6. Full replay up to --stop-at-mark powercut: DISCARD zeroes sector 0, post-powercut sector 11 stays 0x00 */
    make_zero_img(imgp, 16 * ss);
    char *rstop[] = { (char *)bin, "--replay", logp, imgp, "--stop-at-mark", "powercut", NULL };
    CHECK(run_cmd_capture(rstop, out, sizeof(out)) == 0);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x00 && sec[511] == 0x00);
    read_sector(imgp, 1, ss, sec);  CHECK(sec[0] == 0x11);
    read_sector(imgp, 5, ss, sec);  CHECK(sec[0] == 0x44);
    read_sector(imgp, 8, ss, sec);  CHECK(sec[0] == 0x44);
    read_sector(imgp, 9, ss, sec);  CHECK(sec[0] == 0x55);
    read_sector(imgp, 11, ss, sec); CHECK(sec[0] == 0x00); /* post-powercut excluded */

    /* 7. --to-mark ack_1 */
    make_zero_img(imgp, 16 * ss);
    char *rm1[] = { (char *)bin, "--replay", logp, imgp, "--to-mark", "ack_1", "--print-last-mark", NULL };
    CHECK(run_cmd_capture(rm1, out, sizeof(out)) == 0);
    CHECK(strcmp(out, "ack_1\n") == 0);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x11);
    read_sector(imgp, 10, ss, sec); CHECK(sec[0] == 0x66);
    read_sector(imgp, 2, ss, sec);  CHECK(sec[0] == 0x00);

    /* 8. --after-flush 1 --reorder-seed with --keep-pct 100 vs 0 verifies volatile window is controlled */
    make_zero_img(imgp, 16 * ss);
    char *rre100[] = { (char *)bin, "--replay", logp, imgp, "--stop-at-mark", "powercut",
                       "--after-flush", "1", "--reorder-seed", "42", "--keep-pct", "100", NULL };
    CHECK(run_cmd_capture(rre100, out, sizeof(out)) == 0);
    read_sector(imgp, 4, ss, sec);  CHECK(sec[0] == 0x33);
    read_sector(imgp, 5, ss, sec);  CHECK(sec[0] == 0x44);
    read_sector(imgp, 9, ss, sec);  CHECK(sec[0] == 0x55);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x00); /* volatile DISCARD applied */
    read_sector(imgp, 11, ss, sec); CHECK(sec[0] == 0x00); /* post-powercut never leaked */

    make_zero_img(imgp, 16 * ss);
    char *rre0[] = { (char *)bin, "--replay", logp, imgp, "--stop-at-mark", "powercut",
                     "--after-flush", "1", "--reorder-seed", "42", "--keep-pct", "0", "--tear", NULL };
    CHECK(run_cmd_capture(rre0, out, sizeof(out)) == 0);
    read_sector(imgp, 0, ss, sec);  CHECK(sec[0] == 0x11); /* volatile DISCARD dropped */
    read_sector(imgp, 4, ss, sec);  CHECK(sec[0] == 0x33);
    read_sector(imgp, 5, ss, sec);  CHECK(sec[0] == 0x00); /* volatile write dropped */

    /* 9. Truncated log / superblock claiming more entries than file holds parses safely without crashing */
    int tfd = open(truncp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(tfd >= 0);
    if (tfd >= 0) {
        sup.nr_entries = 999999; /* stale/oversized superblock entry count */
        memcpy(sup_buf, &sup, sizeof(sup));
        write_all(tfd, sup_buf, ss);
        append_entry(tfd, ss, 0, 1, 0, NULL, b11);
        close(tfd);
        char *tinsp[] = { (char *)bin, "--inspect", truncp, NULL };
        CHECK(run_cmd_capture(tinsp, out, sizeof(out)) == 0);
        CHECK(strstr(out, "parsed=1") != NULL);
    }

    unlink(logp);
    unlink(imgp);
    unlink(truncp);
    rmdir(dir);

    if (failures) {
        fprintf(stderr, "test_log_writes_replay: %d failures\n", failures);
        return 1;
    }
    printf("test_log_writes_replay: ok\n");
    return 0;
}
