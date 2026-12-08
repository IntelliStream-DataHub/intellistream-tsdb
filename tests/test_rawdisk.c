/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for raw block device / raw image EC chunk stores (src/chunkstore_raw.c, src/disk.c,
 * server/disks.c, tools/tsdb-cli.c):
 *   1. disk_init_raw, foreign signature refusal, --force reformat, disk_load, disk_bind, disk_rebind
 *   2. `tsdb disk init --raw` and `tsdb disk show` CLI
 *   3. Full chunk_store API on raw image: open/expect_id/expect_db/BUSY/RDONLY, put/wr_open/abort/
 *      range-read, multi-piece large chunk (> max_chunk_bytes), E14 fencing, del, list/list_one,
 *      reopen catalog persistence & crash-reconcile, cell scrub (test_flip), raw bitrot detection,
 *      segment GC space reclamation, and capacity/usage accounting
 *   4. Full chunk_backend EC 4+2 over 6 raw images: encode, range-read, degrade 2 raw stores,
 *      decode-around, replace+heal onto a fresh raw image
 *   5. Live 3-node tsdbd cluster (epoll) with NVMe fs --dir + raw HDD --disk images: cluster status,
 *      EC volume creation/insert/settle onto raw stores, bit-exact query, and clean node restart
 *
 *   ./build/test_rawdisk [scratch dir]
 */
#define _GNU_SOURCE
#include "chunk.h"
#include "chunk_priv.h"
#include "chunkstore_raw.h"
#include "disk.h"
#include "internal.h"
#include "harness.h"
#include "../server/statever.h"
#include "tsdb_client.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/file.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#if !defined(TSDB_RAW_DISK) || !defined(TSDB_EC)

int main(void)
{
    printf("test_rawdisk: skipped (TSDB_RAW_DISK or TSDB_EC disabled in this build)\n");
    return 0;
}

#else /* TSDB_RAW_DISK && TSDB_EC */

static int failures;
static const char *ONLY; /* argv[2]: run only the tests whose name contains it */
static bool want(const char *n)
{
    return !ONLY || strstr(n, ONLY);
}
static char S[256], BINDIR[PATH_MAX], CLI[PATH_MAX + 32], TSDBD_BIN[PATH_MAX + 32];

static void fail_at(const char *file, int line, const char *what)
{
    fprintf(stderr, "%s:%d: CHECK failed: %s\n", file, line, what);
    failures++;
}

#define CHECK(cond)                             \
    do {                                        \
        if (!(cond))                            \
            fail_at(__FILE__, __LINE__, #cond); \
    } while (0)

static int make_raw_file(const char *path, uint64_t bytes)
{
    unlink(path);
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0)
        return -1;
    if (ftruncate(fd, (off_t)bytes) != 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

static void fill_pattern(uint8_t *buf, size_t n, uint64_t seed)
{
    uint64_t x = seed ^ 0x9e3779b97f4a7c15ull;
    for (size_t i = 0; i < n; i++) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        buf[i] = (uint8_t)(x >> 24);
    }
}

static int run_cmd_capture(const char *cmd, char *out, size_t cap)
{
    if (out && cap > 0)
        out[0] = '\0';
    FILE *fp = popen(cmd, "r");
    if (!fp)
        return -1;
    size_t got = 0;
    if (out && cap > 1) {
        while (got + 1 < cap) {
            size_t r = fread(out + got, 1, cap - 1 - got, fp);
            if (r == 0)
                break;
            got += r;
        }
        out[got] = '\0';
    } else {
        char junk[512];
        while (fread(junk, 1, sizeof junk, fp) > 0)
            ;
    }
    int st = pclose(fp);
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

/* ---------------------------------------------------------------- 1. disk_init_raw, bind, rebind, CLI */

static int copy_file(const char *from, const char *to)
{
    char cmd[2 * PATH_MAX + 32], out[256];
    snprintf(cmd, sizeof cmd, "cp '%s' '%s' 2>&1", from, to);
    return run_cmd_capture(cmd, out, sizeof out);
}

/* stderr into a file for a call, to see what the library writes. */
static int stderr_to_file(const char *path)
{
    fflush(stderr);
    int saved = dup(2);
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    CHECK(saved >= 0 && fd >= 0);
    dup2(fd, 2);
    close(fd);
    return saved;
}

static void stderr_restore(int saved)
{
    fflush(stderr);
    dup2(saved, 2);
    close(saved);
}

/* Bytes of PATH read into BUF (NUL-terminated), -1 when it cannot be read. */
static long read_whole(const char *path, char *buf, size_t cap)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    ssize_t n = read(fd, buf, cap - 1);
    close(fd);
    if (n < 0)
        return -1;
    buf[n] = 0;
    return (long)n;
}

static void flip_image_byte(const char *img, uint64_t off);

static void test_disk_meta_and_cli(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/raw_disk0.img", S);
    CHECK(make_raw_file(img, 32ull << 20) == 0);

    /* Plant an ext4 superblock magic (0xEF53 at offset 1024+56) to verify foreign signature refusal. */
    {
        int fd = open(img, O_RDWR | O_CLOEXEC);
        CHECK(fd >= 0);
        uint8_t ext4_magic[2] = { 0x53, 0xef };
        CHECK(pwrite(fd, ext4_magic, 2, 1024 + 56) == 2);
        close(fd);
    }

    disk_meta d;
    char why[512];
    int rc = disk_init_raw(img, DISK_CLASS_HDD, NULL, false, &d, why, sizeof why);
    CHECK(rc == TSDB_ERR_INVALID);
    CHECK(why[0] != '\0');
    CHECK(!chunk_raw_is_path(img));

    /* --force overwrites the foreign signature and formats cleanly. */
    rc = disk_init_raw(img, DISK_CLASS_HDD, NULL, true, &d, why, sizeof why);
    CHECK(rc == 0);
    CHECK(d.disk_class == DISK_CLASS_HDD);
    CHECK(!d.bound);
    CHECK(chunk_raw_is_path(img));

    /* Re-formatting an already-formatted raw store without --force is refused. */
    disk_meta d2;
    rc = disk_init_raw(img, DISK_CLASS_HDD, NULL, false, &d2, why, sizeof why);
    CHECK(rc == TSDB_ERR_INVALID);

    /* disk_load + chunk_store_meta_read agree on store_id. */
    disk_meta loaded;
    CHECK(disk_load(img, &loaded) == 0);
    CHECK(memcmp(loaded.store_id, d.store_id, 16) == 0);
    CHECK(loaded.disk_class == DISK_CLASS_HDD);
    CHECK(!loaded.bound);

    uint8_t cid[16];
    chunk_store_owner ow;
    CHECK(chunk_store_meta_read(img, cid, &ow) == 0);
    CHECK(memcmp(cid, d.store_id, 16) == 0);

    /* disk_bind: bind once, idempotent retry, refuse different cluster/node. */
    uint8_t cu1[16], cu2[16];
    fill_pattern(cu1, 16, 101);
    fill_pattern(cu2, 16, 202);
    CHECK(disk_bind(img, cu1, 7) == 0);
    CHECK(disk_bind(img, cu1, 7) == 0); /* idempotent */
    CHECK(disk_bind(img, cu1, 8) == TSDB_ERR_INVALID);
    CHECK(disk_bind(img, cu2, 7) == TSDB_ERR_INVALID);

    CHECK(disk_load(img, &loaded) == 0);
    CHECK(loaded.bound);
    CHECK(memcmp(loaded.cluster_uuid, cu1, 16) == 0);
    CHECK(loaded.node_id == 7);

    /* disk_rebind: refuse wrong old_node or wrong cluster, allow valid adoption + idempotent retry. */
    CHECK(disk_rebind(img, cu2, 7, 9) == TSDB_ERR_INVALID);
    CHECK(disk_rebind(img, cu1, 6, 9) == TSDB_ERR_INVALID);
    CHECK(disk_rebind(img, cu1, 7, 9) == 0);
    CHECK(disk_rebind(img, cu1, 7, 9) == 0); /* idempotent */
    CHECK(disk_load(img, &loaded) == 0);
    CHECK(loaded.node_id == 9);

    /* CLI `tsdb disk init --raw` and `tsdb disk show`. */
    char img2[PATH_MAX + 64];
    snprintf(img2, sizeof img2, "%s/raw_cli.img", S);
    CHECK(make_raw_file(img2, 32ull << 20) == 0);
    char cmd[PATH_MAX * 2 + 256], out[2048];
    snprintf(cmd, sizeof cmd, "'%s' disk init '%s:hdd' --raw 2>&1", CLI, img2);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    CHECK(strstr(out, "raw, id ") != NULL);
    CHECK(strstr(out, "class hdd") != NULL);

    snprintf(cmd, sizeof cmd, "'%s' disk show '%s' 2>&1", CLI, img2);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    CHECK(strstr(out, "mode: raw") != NULL);
    CHECK(strstr(out, "class: hdd") != NULL);
    CHECK(strstr(out, "zoned: none") != NULL);

    /* Second CLI init without --force fails; with --force succeeds. */
    snprintf(cmd, sizeof cmd, "'%s' disk init '%s:nvme' --raw 2>&1", CLI, img2);
    CHECK(run_cmd_capture(cmd, out, sizeof out) != 0);
    snprintf(cmd, sizeof cmd, "'%s' disk init '%s:nvme' --raw --force 2>&1", CLI, img2);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    CHECK(strstr(out, "class nvme") != NULL);

    /* A raw store this user may not open (the file mode here; a systemd DevicePolicy or a udev group on a device)
     * says "Permission denied" and is an I/O error, never "invalid argument" (a directory that is none). */
    if (geteuid() != 0) {
        CHECK(chmod(img2, 0) == 0);
        CHECK(disk_load(img2, &loaded) == TSDB_ERR_IO);
        snprintf(cmd, sizeof cmd, "'%s' disk show '%s' 2>&1", CLI, img2);
        CHECK(run_cmd_capture(cmd, out, sizeof out) != 0);
        CHECK(strstr(out, "Permission denied") != NULL);
        CHECK(chmod(img2, 0600) == 0);
        CHECK(disk_load(img2, &loaded) == 0);
        /* tsdbd polls a destroyed store's path once a second until its replacement is initialised: the refusal is
         * written once, not on every poll. */
        char img3[PATH_MAX + 64], err_path[PATH_MAX + 64];
        snprintf(img3, sizeof img3, "%s/raw_poll.img", S);
        snprintf(err_path, sizeof err_path, "%s/poll_err.txt", S);
        CHECK(copy_file(img2, img3) == 0);
        CHECK(chmod(img3, 0) == 0);
        char first[4096], later[4096];
        int saved = stderr_to_file(err_path);
        CHECK(disk_load(img3, &loaded) == TSDB_ERR_IO);
        stderr_restore(saved);
        CHECK(read_whole(err_path, first, sizeof first) > 0 && strstr(first, "Permission denied") != NULL);
        saved = stderr_to_file(err_path);
        for (int i = 0; i < 5; i++)
            CHECK(disk_load(img3, &loaded) == TSDB_ERR_IO);
        stderr_restore(saved);
        CHECK(read_whole(err_path, later, sizeof later) == 0);
        CHECK(chmod(img3, 0600) == 0);
    } else
        printf("  (permission case skipped: running as root)\n");

    /* tsdbd asks about a destroyed store's path every second until its replacement is initialised. A blank new drive is
     * the normal answer (NOTFOUND) and writes nothing. One with damaged superblocks is written once, and does not send
     * the operator to another product's tool (`isod device init`, which erases the drive). */
    {
        char blank[PATH_MAX + 64], err_path[PATH_MAX + 64], text[4096], buf[512], e[256];
        size_t got = 0;
        uint8_t id[16];
        snprintf(blank, sizeof blank, "%s/raw_blank.img", S);
        snprintf(err_path, sizeof err_path, "%s/blank_err.txt", S);
        CHECK(make_raw_file(blank, 32ull << 20) == 0);
        int saved = stderr_to_file(err_path);
        for (int i = 0; i < 5; i++)
            CHECK(chunk_raw_disk_text_read(blank, buf, sizeof buf, &got) == TSDB_ERR_NOTFOUND);
        stderr_restore(saved);
        CHECK(read_whole(err_path, text, sizeof text) == 0);

        CHECK(chunk_store_init_raw(blank, NULL, NULL, false, id, e, sizeof e) == 0);
        chunk_raw_probe_info pi;
        CHECK(chunk_raw_probe(blank, &pi, NULL, 0) == 0);
        flip_image_byte(blank, 16);
        flip_image_byte(blank, pi.device_size - pi.block_size + 16);
        saved = stderr_to_file(err_path);
        CHECK(chunk_raw_disk_text_read(blank, buf, sizeof buf, &got) == TSDB_ERR_CORRUPT);
        stderr_restore(saved);
        CHECK(read_whole(err_path, text, sizeof text) > 0);
        CHECK(strstr(text, blank) != NULL && strstr(text, "isod") == NULL);
        saved = stderr_to_file(err_path);
        for (int i = 0; i < 5; i++)
            CHECK(chunk_raw_disk_text_read(blank, buf, sizeof buf, &got) == TSDB_ERR_CORRUPT);
        stderr_restore(saved);
        CHECK(read_whole(err_path, text, sizeof text) == 0);
    }

    printf("  1. disk_init_raw, foreign signature guard, bind/rebind, and CLI ok\n");
}

/* ---------------------------------------------------------------- 2. chunk_store lifecycle on raw image */

typedef struct list_acc {
    size_t count;
    int bad;
} list_acc;

static int list_cb(void *ctx, const chunk_listed *c)
{
    list_acc *a = ctx;
    a->count++;
    if (c->status != CHUNK_ST_OK)
        a->bad++;
    return 0;
}

static void test_chunk_store_raw_lifecycle(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/raw_store.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);

    uint8_t sid[16], dbid[16], wrong_id[16];
    fill_pattern(dbid, 16, 303);
    chunk_store_owner ow = { .db_set = true };
    memcpy(ow.db_id, dbid, 16);

    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, &ow, false, sid, err, sizeof err) == 0);
    memcpy(wrong_id, sid, 16);
    wrong_id[0] ^= 0xff;

    /* expect_id / expect_db checks. */
    chunk_store *st = NULL;
    CHECK(chunk_store_open_db(img, wrong_id, dbid, &st) == CHUNK_ERR_STORE_ID);
    CHECK(chunk_store_open_db(img, sid, wrong_id, &st) == CHUNK_ERR_STORE_ID);
    CHECK(chunk_store_open_db(img, sid, dbid, &st) == 0);
    CHECK(st != NULL);
    CHECK(chunk_store_is_raw(st));
    CHECK(chunk_store_dirfd(st) == -1);
    CHECK(memcmp(chunk_store_id(st), sid, 16) == 0);

    /* Second writable open returns CHUNK_ERR_BUSY. */
    chunk_store *st2 = NULL;
    CHECK(chunk_store_open_db(img, sid, dbid, &st2) == CHUNK_ERR_BUSY);

    /* Capacity stats start valid with low used bytes. */
    uint64_t used0 = 0, avail0 = 0, total0 = 0;
    chunk_store_fs_refresh(st);
    CHECK(chunk_store_fs_bytes_cached(st, &used0, &avail0, &total0) == 0);
    CHECK(total0 > (16ull << 20));
    CHECK(avail0 > (16ull << 20));

    /* Put a regular single-piece chunk + range read. */
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 4, 2, 65536, 512 * 1024) == 0);
    chunk_ident id1 = { .volume = 3, .pos = 1 };
    fill_pattern(id1.vuuid, 16, 401);
    fill_pattern(id1.oid, 16, 402);

    size_t clen = (size_t)chunk_pos_len(&g, id1.pos);
    uint8_t *data1 = malloc(clen);
    uint8_t *rbuf = malloc(clen);
    CHECK(data1 && rbuf);
    fill_pattern(data1, clen, 501);

    CHECK(chunk_store_put(st, &id1, &g, 5, data1, NULL) == 0);
    CHECK(chunk_store_epoch(st, 3) == 5);

    /* Fencing (E14): put/del below epoch 5 refused; raise to 9 persists. */
    CHECK(chunk_store_put(st, &id1, &g, 4, data1, NULL) == CHUNK_ERR_FENCED);
    CHECK(chunk_store_del(st, &id1, 4) == CHUNK_ERR_FENCED);
    CHECK(chunk_store_raise(st, 3, 9) == 0);
    CHECK(chunk_store_epoch(st, 3) == 9);
    CHECK(chunk_store_see(st, 3, 12) == 0);
    CHECK(chunk_store_epoch(st, 3) == 12);

    /* Read full and arbitrary sub-ranges. */
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &id1, &rd) == 0);
    CHECK(chunk_rd_read(rd, 0, rbuf, clen) == 0);
    CHECK(memcmp(rbuf, data1, clen) == 0);
    uint8_t sub[4099];
    CHECK(chunk_rd_read(rd, 12345, sub, sizeof sub) == 0);
    CHECK(memcmp(sub, data1 + 12345, sizeof sub) == 0);
    uint64_t bad = 99;
    CHECK(chunk_rd_scrub(rd, &bad) == 0 && bad == 0);
    dev_t rd_dev = 0, st_dev = 0;
    ino_t rd_ino = 0, st_ino = 0;
    CHECK(chunk_rd_stat(rd, &rd_dev, &rd_ino) == 0);
    CHECK(chunk_store_stat_chunk(st, id1.volume, id1.oid, id1.pos, &st_dev, &st_ino) == 0);
    CHECK(rd_dev == st_dev && rd_ino == st_ino);
    chunk_rd_close(rd);
    rd = NULL;

    /* Multi-piece large chunk (> max_chunk_bytes on a 64 MiB raw image!). */
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    uint64_t big_obj = (uint64_t)pi.max_chunk_bytes + 262144;
    chunk_geom gbig;
    CHECK(chunk_geom_make(&gbig, 1, 0, 262144, big_obj) == 0);
    chunk_ident id_big = { .volume = 3, .pos = 0 };
    memcpy(id_big.vuuid, id1.vuuid, 16);
    fill_pattern(id_big.oid, 16, 777);
    size_t blen = (size_t)chunk_pos_len(&gbig, 0);
    uint8_t *big_data = malloc(blen);
    uint8_t *big_read = malloc(blen);
    CHECK(big_data && big_read);
    fill_pattern(big_data, blen, 888);

    CHECK(chunk_store_put(st, &id_big, &gbig, 12, big_data, NULL) == 0);
    CHECK(chunk_rd_open(st, &id_big, &rd) == 0);
    if (rd) {
        CHECK(chunk_rd_read(rd, 0, big_read, blen) == 0);
        CHECK(memcmp(big_read, big_data, blen) == 0);
        /* Cross-piece-boundary sub-range read! */
        uint64_t boundary_off = pi.max_chunk_bytes - 7777;
        uint8_t cross[20000];
        CHECK(chunk_rd_read(rd, boundary_off, cross, sizeof cross) == 0);
        CHECK(memcmp(cross, big_data + boundary_off, sizeof cross) == 0);
        chunk_rd_close(rd);
        rd = NULL;
    }

    /* Foreign vuuid delete returns NOTFOUND and leaves the chunk intact. */
    chunk_ident foreign = id1;
    foreign.vuuid[0] ^= 0xaa;
    CHECK(chunk_store_del(st, &foreign, 20) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_rd_open(st, &id1, &rd) == 0);
    chunk_rd_close(rd);
    rd = NULL;

    /* List & list_one. */
    list_acc acc = {0};
    CHECK(chunk_store_list(st, 3, true, list_cb, &acc) == 0);
    CHECK(acc.count == 2 && acc.bad == 0);
    chunk_listed one;
    CHECK(chunk_store_list_one(st, 3, id_big.oid, id_big.pos, true, &one) == 0);
    CHECK(one.status == CHUNK_ST_OK && one.epoch == 12);

    /* Close and reopen: epoch, regular chunk, and multi-piece chunk all survive cleanly. */
    chunk_store_close(st);

    /* Verify CHUNK_OPEN_RDONLY allows reads and refuses writes/deletes/raises. */
    CHECK(chunk_store_open_flags(img, sid, dbid, CHUNK_OPEN_RDONLY, &st) == 0);
    CHECK(chunk_store_raise(st, 3, 99) == TSDB_ERR_READONLY);
    CHECK(chunk_store_put(st, &id1, &g, 99, data1, NULL) == TSDB_ERR_READONLY);
    CHECK(chunk_store_del(st, &id1, 99) == TSDB_ERR_READONLY);
    CHECK(chunk_rd_open(st, &id_big, &rd) == 0);
    if (rd) {
        uint64_t boundary_off = pi.max_chunk_bytes - 7777;
        uint8_t cross[20000];
        CHECK(chunk_rd_read(rd, boundary_off, cross, sizeof cross) == 0);
        CHECK(memcmp(cross, big_data + boundary_off, sizeof cross) == 0);
        chunk_rd_close(rd);
        rd = NULL;
    }
    chunk_store_close(st);

    /* Reopen writable: epoch persisted at 20 (from foreign del raise) and cell scrub catches flip. */
    CHECK(chunk_store_open_db(img, sid, dbid, &st) == 0);
    CHECK(chunk_store_epoch(st, 3) == 20);
    CHECK(chunk_store_test_flip(st, &id1) == 0);
    CHECK(chunk_rd_open(st, &id1, &rd) == 0);
    bad = 0;
    CHECK(chunk_rd_scrub(rd, &bad) == 0 && bad == 1);
    chunk_rd_close(rd);
    rd = NULL;

    /* Delete both chunks and verify space reclamation via GC across multiple fill waves. */
    CHECK(chunk_store_del(st, &id_big, 20) == 0);
    CHECK(chunk_store_del(st, &id1, 20) == 0);
    CHECK(chunk_rd_open(st, &id_big, &rd) == TSDB_ERR_NOTFOUND);

    chunk_geom gw;
    CHECK(chunk_geom_make(&gw, 1, 0, 262144, 512 * 1024) == 0);
    uint8_t *wbuf = malloc(512 * 1024);
    CHECK(wbuf != NULL);
    /* Write + delete 160 * 512 KiB = 80 MiB (> 64 MiB device size!) to prove GC reclaims space! */
    for (int i = 0; i < 160; i++) {
        chunk_ident wid = { .volume = 4, .pos = 0 };
        fill_pattern(wid.vuuid, 16, 900);
        fill_pattern(wid.oid, 16, (uint64_t)(1000 + i));
        fill_pattern(wbuf, 512 * 1024, (uint64_t)(2000 + i));
        CHECK(chunk_store_put(st, &wid, &gw, 1, wbuf, NULL) == 0);
        CHECK(chunk_store_del(st, &wid, 1) == 0);
    }
    free(wbuf);

    chunk_store_close(st);
    free(data1);
    free(rbuf);
    free(big_data);
    free(big_read);
    printf("  2. raw chunk_store lifecycle (fencing, multi-piece, RDONLY, scrub, GC) ok\n");
}

/* ---------------------------------------------------------------- 3. chunk_backend EC 4+2 on 6 raw devices */

typedef struct raw_conc_arg {
    chunk_backend *be;
    const uint8_t *vuuid;
    int tid;
    int rc;
} raw_conc_arg;

static void *raw_conc_worker(void *arg)
{
    raw_conc_arg *a = arg;
    const size_t len = 256 * 1024;
    uint8_t *buf = malloc(len);
    uint8_t *got = malloc(len);
    if (!buf || !got) {
        free(buf);
        free(got);
        a->rc = TSDB_ERR_NOMEM;
        return NULL;
    }
    chunk_geom g;
    if (chunk_geom_derive(&g, 4, 2, len) != 0) {
        free(buf);
        free(got);
        a->rc = TSDB_ERR_INVALID;
        return NULL;
    }
    for (int i = 0; i < 4; i++) {
        uint8_t oid[16];
        fill_pattern(oid, 16, (uint64_t)(9000 + a->tid * 100 + i));
        fill_pattern(buf, len, (uint64_t)(12000 + a->tid * 100 + i));
        int rc = chunk_be_put_object(a->be, 1, a->vuuid, oid, &g, 1, buf, ~0u, NULL);
        if (rc != 0) {
            a->rc = rc;
            break;
        }
        chunk_obj *co = NULL;
        rc = chunk_obj_open(a->be, 1, a->vuuid, oid, &g, NULL, &co);
        if (rc != 0) {
            a->rc = rc;
            break;
        }
        rc = chunk_obj_read(co, 0, len, got, 0, NULL);
        chunk_obj_close(co);
        if (rc != 0 || memcmp(got, buf, len) != 0) {
            a->rc = rc ? rc : TSDB_ERR_CORRUPT;
            break;
        }
    }
    free(buf);
    free(got);
    return NULL;
}

static void test_ec_backend_raw(void)
{
    char paths_buf[7][PATH_MAX + 64];
    const char *paths[6];
    uint8_t ids[6 * 16];

    for (int i = 0; i < 6; i++) {
        snprintf(paths_buf[i], sizeof paths_buf[i], "%s/ec_raw_%d.img", S, i);
        CHECK(make_raw_file(paths_buf[i], 32ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(paths_buf[i], NULL, NULL, false, ids + i * 16, err, sizeof err) == 0);
        paths[i] = paths_buf[i];
    }

    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, paths, 6, ids) == 0);

    /* Encode 4 objects (4+2) onto the 6 raw stores, including a 4 MiB (16-stripe) object that
     * exercises 4-way parallel direct encode and 4-way parallel degraded RS decode. */
    uint8_t vuuid[16];
    fill_pattern(vuuid, 16, 3001);
    const size_t lens[4] = { 100 * 1024, 700 * 1024, 1500 * 1024, 4 * 1024 * 1024 };
    uint8_t *objs[4];
    uint8_t oids[4][16];
    chunk_geom geoms[4];

    for (int o = 0; o < 4; o++) {
        objs[o] = malloc(lens[o]);
        CHECK(objs[o] != NULL);
        fill_pattern(objs[o], lens[o], (uint64_t)(4000 + o));
        fill_pattern(oids[o], 16, (uint64_t)(5000 + o));
        CHECK(chunk_geom_derive(&geoms[o], 4, 2, lens[o]) == 0);
        CHECK(chunk_be_put_object(be, 1, vuuid, oids[o], &geoms[o], 1, objs[o], ~0u, NULL) == 0);
    }

    /* Full & ranged reads with all 6 raw stores UP. */
    for (int o = 0; o < 4; o++) {
        chunk_obj *co = NULL;
        CHECK(chunk_obj_open(be, 1, vuuid, oids[o], &geoms[o], NULL, &co) == 0);
        uint8_t *got = malloc(lens[o]);
        CHECK(got != NULL);
        CHECK(chunk_obj_read(co, 0, lens[o], got, 0, NULL) == 0);
        CHECK(memcmp(got, objs[o], lens[o]) == 0);
        size_t off = lens[o] / 3;
        size_t rlen = lens[o] / 2;
        CHECK(chunk_obj_read(co, off, rlen, got, 0, NULL) == 0);
        CHECK(memcmp(got, objs[o] + off, rlen) == 0);
        free(got);
        chunk_obj_close(co);
    }

    /* 4-thread concurrent puts + reads exercising cs_sync_to() group commit and parallel raw open/read. */
    pthread_t ctids[4];
    raw_conc_arg cargs[4];
    for (int t = 0; t < 4; t++) {
        cargs[t] = (raw_conc_arg){ .be = be, .vuuid = vuuid, .tid = t, .rc = 0 };
        CHECK(pthread_create(&ctids[t], NULL, raw_conc_worker, &cargs[t]) == 0);
    }
    for (int t = 0; t < 4; t++) {
        CHECK(pthread_join(ctids[t], NULL) == 0);
        CHECK(cargs[t].rc == 0);
    }

    /* Flip cell bytes on store 0 AND mark store 1 DOWN -> still decodes 100% bit-exact (m=2)! */
    chunk_ident flip_id = { .volume = 1, .pos = 0 };
    memcpy(flip_id.vuuid, vuuid, 16);
    memcpy(flip_id.oid, oids[1], 16);
    int st0 = chunk_be_place(be, oids[1], 0);
    int st1 = chunk_be_place(be, oids[1], 1);
    CHECK(chunk_store_test_flip(chunk_be_store(be, st0), &flip_id) == 0);
    CHECK(chunk_be_mark_down(be, st1, NULL, CHUNK_STORE_DOWN_IOERR) == 1);

    for (int o = 0; o < 4; o++) {
        chunk_obj *co = NULL;
        CHECK(chunk_obj_open(be, 1, vuuid, oids[o], &geoms[o], NULL, &co) == 0);
        uint8_t *got = malloc(lens[o]);
        CHECK(got != NULL);
        CHECK(chunk_obj_read(co, 0, lens[o], got, 0, NULL) == 0);
        CHECK(memcmp(got, objs[o], lens[o]) == 0);
        free(got);
        chunk_obj_close(co);
    }

    /* Reopen with 2 raw stores missing (including the flipped store st0!) -> still decodes 100% bit-exact! */
    chunk_be_close(be);
    const char *deg_paths[6] = { paths_buf[0], paths_buf[1], paths_buf[2], paths_buf[3], paths_buf[4], paths_buf[5] };
    deg_paths[st0] = NULL;
    deg_paths[st1] = NULL;
    chunk_be_opts opts = { .min_up = 4, .strict = false };
    CHECK(chunk_be_open2(&be, deg_paths, 6, ids, &opts) == 0);
    for (int o = 0; o < 4; o++) {
        chunk_obj *co = NULL;
        CHECK(chunk_obj_open(be, 1, vuuid, oids[o], &geoms[o], NULL, &co) == 0);
        uint8_t *got = malloc(lens[o]);
        CHECK(got != NULL);
        CHECK(chunk_obj_read(co, 0, lens[o], got, 0, NULL) == 0);
        CHECK(memcmp(got, objs[o], lens[o]) == 0);
        free(got);
        chunk_obj_close(co);
        free(objs[o]);
    }
    chunk_be_close(be);
    printf("  3. chunk_backend EC 4+2 over 6 raw images (degrade 2, flip+down, decode) ok\n");
}

/* ---------------------------------------------------------------- 4. live 3-node cluster with raw HDDs */

static pid_t spawn_node(const char *secret, const char *state_dir, const char *nvme_dir, const char *raw0,
                        const char *raw1, int peer_port, const char *peer_adv, const char *portfile,
                        const char *logpath)
{
    char follow[64], pport_s[16];
    th_follow_me(follow, sizeof follow);
    snprintf(pport_s, sizeof pport_s, "%d", peer_port);
    pid_t pid = fork();
    if (pid == 0) {
        int fd = open(logpath, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd >= 0) {
            dup2(fd, 1);
            dup2(fd, 2);
            close(fd);
        }
        const char *argv[] = {
            TSDBD_BIN,
            "--no-config",
            "--no-auth",
            "--cluster",
            "--role", "compute,storage,coordinator",
            "--cluster-secret-file", secret,
            "--state-dir", state_dir,
            "--dir", nvme_dir,
            "--disk", raw0,
            "--disk", raw1,
            "--allow-shared-device",
            "--listen", "127.0.0.1",
            "--port", "0",
            "--port-file", portfile,
            "--advertise", "127.0.0.1",
            "--peer-listen", "127.0.0.1",
            "--peer-port", pport_s,
            "--peer-advertise", peer_adv,
            "--partition-ms", "60000",
            "--flush-interval-ms", "200",
            "--merge-idle-s", "1",
            "--ec-settle-grace-s", "0",
            "--ec-settle-keep-s", "1",
            "--ec-settle-force-s", "1",
            "--workers", "2",
            "--io", "epoll",
            follow,
            NULL
        };
        execv(TSDBD_BIN, (char *const *)argv);
        _exit(127);
    }
    return pid;
}

static int reserve_free_port(void)
{
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0)
        return -1;
    struct sockaddr_in sa;
    memset(&sa, 0, sizeof sa);
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    if (bind(s, (struct sockaddr *)&sa, sizeof sa) != 0) {
        close(s);
        return -1;
    }
    socklen_t sl = sizeof sa;
    if (getsockname(s, (struct sockaddr *)&sa, &sl) != 0) {
        close(s);
        return -1;
    }
    int port = ntohs(sa.sin_port);
    close(s);
    return port;
}

static void test_live_cluster_raw_disks(void)
{
    char croot[512];
    snprintf(croot, sizeof croot, "%s/cluster", S);
    CHECK(mkdir(croot, 0755) == 0);

    char secret[600];
    snprintf(secret, sizeof secret, "%s/cluster.secret", croot);
    char cmd[8192], out[4096];
    snprintf(cmd, sizeof cmd, "'%s' cluster secret '%s' 2>&1", CLI, secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);

    char state[3][600], nvme[3][600];
    char raw0[3][600], raw1[3][600];
    char pfile[3][768], lfile[3][600];
    char paddr[3][64];
    int pport[3], cport[3] = {0, 0, 0};
    pid_t pids[3] = {0, 0, 0};

    for (int i = 0; i < 3; i++) {
        snprintf(state[i], sizeof state[i], "%s/n%d/state", croot, i + 1);
        snprintf(nvme[i], sizeof nvme[i], "%s/n%d/nvme0", croot, i + 1);
        snprintf(raw0[i], sizeof raw0[i], "%s/n%d/hdd0.raw", croot, i + 1);
        snprintf(raw1[i], sizeof raw1[i], "%s/n%d/hdd1.raw", croot, i + 1);
        snprintf(lfile[i], sizeof lfile[i], "%s/n%d/tsdbd.log", croot, i + 1);
        char ndir[600];
        snprintf(ndir, sizeof ndir, "%s/n%d", croot, i + 1);
        CHECK(mkdir(ndir, 0755) == 0);
        CHECK(mkdir(state[i], 0755) == 0);

        /* Init NVMe fs dir + 2 raw HDD images per node. */
        disk_meta dm;
        char why[512];
        CHECK(disk_init2(nvme[i], DISK_CLASS_NVME, NULL, false, &dm, why, sizeof why) == 0);
        CHECK(make_raw_file(raw0[i], 32ull << 20) == 0);
        CHECK(make_raw_file(raw1[i], 32ull << 20) == 0);
        CHECK(disk_init_raw(raw0[i], DISK_CLASS_HDD, NULL, false, &dm, why, sizeof why) == 0);
        CHECK(disk_init_raw(raw1[i], DISK_CLASS_HDD, NULL, false, &dm, why, sizeof why) == 0);

        pport[i] = reserve_free_port();
        CHECK(pport[i] > 0);
        snprintf(paddr[i], sizeof paddr[i], "127.0.0.1:%d", pport[i]);
        th_portfile(pfile[i], sizeof pfile[i], state[i]);
    }

    /* Start all 3 nodes unbound first (also exercises disks_bind_late on already-open raw chunk stores!). */
    for (int i = 0; i < 3; i++) {
        pids[i] = spawn_node(secret, state[i], nvme[i], raw0[i], raw1[i], pport[i], paddr[i], pfile[i], lfile[i]);
        CHECK(pids[i] > 0);
    }
    for (int i = 0; i < 3; i++) {
        cport[i] = th_await(pfile[i], pids[i], 15000);
        if (cport[i] <= 0) {
            fprintf(stderr, "node %d failed to start: %s\n", i + 1, th_why);
            char catcmd[2048];
            snprintf(catcmd, sizeof catcmd, "cat '%s' >&2", lfile[i]);
            if (system(catcmd) != 0) {}
        }
        CHECK(cport[i] > 0);
    }

    /* Bootstrap cluster on node 1 and add nodes 2 & 3. */
    snprintf(cmd, sizeof cmd, "'%s' cluster init %s --secret-file '%s' 2>&1", CLI, paddr[0], secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    snprintf(cmd, sizeof cmd, "'%s' cluster node add %s %s --secret-file '%s' 2>&1", CLI, paddr[0], paddr[1], secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    snprintf(cmd, sizeof cmd, "'%s' cluster node add %s %s --secret-file '%s' 2>&1", CLI, paddr[0], paddr[2], secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);

    /* Wait for all 6 raw HDDs to bind cleanly via disks_bind_late and report UP in `status disks`. */
    bool disks_ready = false;
    for (int attempt = 0; attempt < 60 && !disks_ready; attempt++) {
        snprintf(cmd, sizeof cmd, "'%s' cluster status disks --json %s --secret-file '%s' 2>&1", CLI, paddr[0], secret);
        if (run_cmd_capture(cmd, out, sizeof out) == 0) {
            bool all_bound = true;
            for (int i = 0; i < 3; i++) {
                disk_meta m0, m1;
                if (disk_load(raw0[i], &m0) != 0 || !m0.bound || m0.node_id != (uint32_t)(i + 1) ||
                    disk_load(raw1[i], &m1) != 0 || !m1.bound || m1.node_id != (uint32_t)(i + 1))
                    all_bound = false;
            }
            const char *hdd = strstr(out, "\"class\": \"hdd\"");
            if (all_bound && hdd != NULL && strstr(hdd, "\"disks_up\": 6") != NULL)
                disks_ready = true;
        }
        if (!disks_ready)
            usleep(200000);
    }
    CHECK(disks_ready);

    /* Create an EC 2+1 volume (places chunks across the 3 nodes' raw HDD stores!) and insert data. */
    snprintf(cmd, sizeof cmd, "'%s' cluster volume add %s rawvol --redundancy ec=2+1 --secret-file '%s' 2>&1",
             CLI, paddr[0], secret);
    if (run_cmd_capture(cmd, out, sizeof out) != 0) {
        fprintf(stderr, "volume add failed: %s\n", out);
        CHECK(0);
    }

    /* Connect via C client, create series in rawvol, insert 2000 points, query back bit-exact. */
    tsdbc *cl = NULL;
    tsdbc_options copts;
    memset(&copts, 0, sizeof copts);
    copts.connect_ms = 10000;
    CHECK(tsdbc_connect_opts("127.0.0.1", cport[0], &copts, &cl) == 0 && cl != NULL);
    tsdbc_set_timeout(cl, 10000);

    char ser[] = "rawvol.sensor1";
    tsdb_sid sid = 0;
    int crc = -1;
    for (int a = 0; a < 30; a++) {
        crc = tsdbc_series_at(cl, ser, "rawvol", &sid);
        if (crc == 0)
            break;
        usleep(200000);
    }
    CHECK(crc == 0);

    const int N = 2000;
    int64_t *ts = malloc((size_t)N * sizeof *ts);
    float *vals = malloc((size_t)N * sizeof *vals);
    CHECK(ts && vals);
    for (int i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000;
        vals[i] = (float)i * 1.25f + 0.5f;
    }
    CHECK(tsdbc_insert_series(cl, sid, ts, vals, (size_t)N) == 0);

    /* Query back before restart (end is exclusive: ts[N - 1] + 1). */
    tsdb_points pts;
    memset(&pts, 0, sizeof pts);
    CHECK(tsdbc_query_points(cl, sid, ts[0], ts[N - 1] + 1, &pts) == 0);
    CHECK(pts.n == (size_t)N);
    if (pts.n == (size_t)N) {
        for (int i = 0; i < N; i++)
            CHECK(pts.ts[i] == ts[i] && pts.values[i] == vals[i]);
    }
    tsdb_points_free(&pts);
    tsdbc_close(cl);

    /* Wait up to 12 s for at least one .ec part to settle onto the raw HDD chunk stores. */
    bool settled_ec = false;
    for (int attempt = 0; attempt < 60 && !settled_ec; attempt++) {
        char find_cmd[1024], fout[512];
        snprintf(find_cmd, sizeof find_cmd, "find '%s' -name '*.ec' 2>/dev/null | head -n 1", croot);
        if (run_cmd_capture(find_cmd, fout, sizeof fout) == 0 && fout[0] != '\0')
            settled_ec = true;
        else
            usleep(200000);
    }
    CHECK(settled_ec);

    /* Restart node 2 to verify bound raw HDD disks reopen cleanly with zero BUSY/rebind errors. */
    int hung = 0;
    th_stop(pids[1], 10000, &hung);
    CHECK(!hung);
    th_portfile(pfile[1], sizeof pfile[1], state[1]);
    pids[1] = spawn_node(secret, state[1], nvme[1], raw0[1], raw1[1], pport[1], paddr[1], pfile[1], lfile[1]);
    CHECK(pids[1] > 0);
    cport[1] = th_await(pfile[1], pids[1], 15000);
    if (cport[1] <= 0) {
        fprintf(stderr, "restarted node 2 failed: %s\n", th_why);
        char catcmd[2048];
        snprintf(catcmd, sizeof catcmd, "cat '%s' >&2", lfile[1]);
        if (system(catcmd) != 0) {}
    }
    CHECK(cport[1] > 0);

    /* Query back settled EC data after restart (routing through restarted node 2!). */
    cl = NULL;
    CHECK(tsdbc_connect_opts("127.0.0.1", cport[1], &copts, &cl) == 0 && cl != NULL);
    tsdbc_set_timeout(cl, 10000);
    memset(&pts, 0, sizeof pts);
    int qrc = -1;
    for (int a = 0; a < 20; a++) {
        qrc = tsdbc_query_points(cl, sid, ts[0], ts[N - 1] + 1, &pts);
        if (qrc == 0)
            break;
        usleep(200000);
    }
    CHECK(qrc == 0 && pts.n == (size_t)N);
    if (qrc == 0 && pts.n == (size_t)N) {
        for (int i = 0; i < N; i++)
            CHECK(pts.ts[i] == ts[i] && pts.values[i] == vals[i]);
    }
    tsdb_points_free(&pts);
    tsdbc_close(cl);

    free(ts);
    free(vals);
    for (int i = 0; i < 3; i++) {
        th_stop(pids[i], 10000, &hung);
        CHECK(!hung);
    }
    printf("  4. live 3-node tsdbd cluster with 6 raw HDD images (init, bind, ec=2+1 settle, restart) ok\n");
}

/* ---------------------------------------------------------------- 5. HM-SMR host-managed zoned drive */

static void test_hm_smr_zoned(void)
{
#ifndef TSDB_TEST_HOOKS
    printf("  5. HM-SMR zoned drive simulation skipped (TSDB_TEST_HOOKS=0)\n");
    return;
#else
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/hm_smr0.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);

    /* Configure rawcs's HM-SMR zoned drive emulator: 4 MiB zones, 1 conventional zone at front
     * (for superblock + alternating checkpoint roots), max 4 open sequential zones, URSWRZ zeroes
     * (standard ZBC/ZAC HM-SMR drive behavior). */
    char spec[512];
    snprintf(spec, sizeof spec, "*hm_smr*.img=4:1:4:zeroes");
    setenv("ISO_TEST_ZONED_DEVS", spec, 1);

    disk_meta dm;
    char why[512];
    int rc = disk_init_raw(img, DISK_CLASS_HDD, NULL, false, &dm, why, sizeof why);
    if (rc != 0)
        fprintf(stderr, "HM-SMR disk_init_raw failed: %s\n", why);
    CHECK(rc == 0);

    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, why, sizeof why) == 0);
    CHECK(pi.formatted && pi.zoned_model == 2); /* CS_ZONED_HOST_MANAGED */

    /* Verify CLI `tsdb disk show` reports `zoned: host-managed`! */
    char cmd[PATH_MAX * 2 + 256], out[2048];
    snprintf(cmd, sizeof cmd, "'%s' disk show '%s' 2>&1", CLI, img);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    CHECK(strstr(out, "mode: raw") != NULL);
    CHECK(strstr(out, "zoned: host-managed") != NULL);

    /* Open via chunk_store, write + read + delete > 64 MiB (forcing sequential zone rolls and
     * BLKRESETZONE GC resets!), then close and reopen to verify checkpoint recovery on HM-SMR. */
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, dm.store_id, &st) == 0 && st != NULL);

    chunk_geom gw;
    CHECK(chunk_geom_make(&gw, 1, 0, 262144, 512 * 1024) == 0);
    uint8_t *wbuf = malloc(512 * 1024);
    uint8_t *rbuf = malloc(512 * 1024);
    CHECK(wbuf && rbuf);

    /* Write + delete 140 * 512 KiB = 70 MiB on a 64 MiB HM-SMR drive (forces zone reset GC!). */
    for (int i = 0; i < 140; i++) {
        chunk_ident wid = { .volume = 1, .pos = 0 };
        fill_pattern(wid.vuuid, 16, 6001);
        fill_pattern(wid.oid, 16, (uint64_t)(7000 + i));
        fill_pattern(wbuf, 512 * 1024, (uint64_t)(8000 + i));
        CHECK(chunk_store_put(st, &wid, &gw, 1, wbuf, NULL) == 0);
        if (i < 135) {
            CHECK(chunk_store_del(st, &wid, 1) == 0);
        }
    }
    chunk_store_close(st);

    /* Reopen HM-SMR drive and verify all 5 surviving chunks read back bit-exact! */
    CHECK(chunk_store_open(img, dm.store_id, &st) == 0 && st != NULL);
    for (int i = 135; i < 140; i++) {
        chunk_ident wid = { .volume = 1, .pos = 0 };
        fill_pattern(wid.vuuid, 16, 6001);
        fill_pattern(wid.oid, 16, (uint64_t)(7000 + i));
        fill_pattern(wbuf, 512 * 1024, (uint64_t)(8000 + i));
        chunk_rd *rd = NULL;
        CHECK(chunk_rd_open(st, &wid, &rd) == 0 && rd != NULL);
        if (rd) {
            CHECK(chunk_rd_read(rd, 0, rbuf, 512 * 1024) == 0);
            CHECK(memcmp(rbuf, wbuf, 512 * 1024) == 0);
            chunk_rd_close(rd);
        }
    }
    chunk_store_close(st);
    free(wbuf);
    free(rbuf);
    unsetenv("ISO_TEST_ZONED_DEVS");
    printf("  5. HM-SMR host-managed zoned drive (sequential zones, zone-reset GC, reopen) ok\n");
#endif
}


/* ---------------------------------------------------------------- 6. repair put, multi-piece, full */

/* Writes the whole chunk `cells` through chunk_be_wr_open(_replace) cell by cell; replace: the repair's replace-put. */
static int put_cells_be(chunk_backend *be, int store, const chunk_ident *id, const chunk_geom *g, uint64_t epoch,
                        const uint8_t *cells, bool replace)
{
    chunk_wr *w = NULL;
    chunk_store *st = NULL;
    int rc = replace ? chunk_be_wr_open_replace(be, id, g, epoch, epoch, &w, &st)
                     : chunk_be_wr_open(be, store, id, g, epoch, &w);
    if (rc != 0)
        return rc;
    const uint8_t *p = cells;
    for (uint64_t i = 0; i < chunk_pos_cells(g, id->pos) && rc == 0; i++) {
        size_t cl = (size_t)chunk_pos_cell_len(g, id->pos, i);
        rc = chunk_wr_cell(w, p, cl, false, 0);
        p += cl;
    }
    if (rc == 0)
        rc = chunk_wr_commit(w);
    else
        chunk_wr_abort(w);
    if (st)
        chunk_store_unref(st);
    return rc;
}

static int scrub_be_chunk(chunk_backend *be, int store, const chunk_ident *id, uint64_t *bad)
{
    chunk_rd *rd = NULL;
    int rc = chunk_rd_open(chunk_be_store(be, store), id, &rd);
    if (rc != 0)
        return rc;
    *bad = 0;
    rc = chunk_rd_scrub(rd, bad);
    chunk_rd_close(rd);
    return rc;
}

/* The repair of a rotted cell on a raw store: chunk_be_store_has_chunk answers 1, the replace-put opens and commits,
 * the scrub is clean; a replace of a chunk that is not there is NOTFOUND (it must never resurrect a deleted one). */
static void test_raw_repair_put(void)
{
    char pb[2][PATH_MAX + 64];
    const char *paths[2];
    uint8_t ids[32];
    for (int i = 0; i < 2; i++) {
        snprintf(pb[i], sizeof pb[i], "%s/rep_raw_%d.img", S, i);
        CHECK(make_raw_file(pb[i], 32ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(pb[i], NULL, NULL, false, ids + i * 16, err, sizeof err) == 0);
        paths[i] = pb[i];
    }
    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, paths, 2, ids) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 2, 1, 4096, 4096 * 6 + 321) == 0);
    chunk_ident id = {.volume = 3, .pos = 0};
    fill_pattern(id.vuuid, 16, 11);
    fill_pattern(id.oid, 16, 12);
    size_t clen = (size_t)chunk_pos_len(&g, id.pos);
    uint8_t *cells = malloc(clen);
    CHECK(cells != NULL);
    fill_pattern(cells, clen, 13);
    int store = chunk_be_place(be, id.oid, id.pos);
    CHECK(store >= 0);
    CHECK(put_cells_be(be, store, &id, &g, 5, cells, false) == 0);
    CHECK(chunk_be_store_has_chunk(be, store, id.volume, id.oid, id.pos) == 1);
    CHECK(chunk_be_store_has_chunk(be, store, id.volume + 1, id.oid, id.pos) == 0);

    uint64_t bad = 0;
    CHECK(scrub_be_chunk(be, store, &id, &bad) == 0 && bad == 0);
    CHECK(chunk_store_test_flip(chunk_be_store(be, store), &id) == 0);
    CHECK(scrub_be_chunk(be, store, &id, &bad) == 0 && bad == 1);
    CHECK(put_cells_be(be, store, &id, &g, 5, cells, true) == 0);
    CHECK(scrub_be_chunk(be, store, &id, &bad) == 0 && bad == 0);

    chunk_ident gone = id;
    fill_pattern(gone.oid, 16, 99);
    CHECK(put_cells_be(be, store, &gone, &g, 5, cells, true) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_store_del(chunk_be_store(be, store), &id, 5) == 0);
    CHECK(chunk_be_store_has_chunk(be, store, id.volume, id.oid, id.pos) == 0);
    CHECK(put_cells_be(be, store, &id, &g, 5, cells, true) == TSDB_ERR_NOTFOUND);
    free(cells);
    chunk_be_close(be);
    printf("  6a. repair replace-put on a raw store (has_chunk, replace, scrub clean, deleted: NOTFOUND) ok\n");
}


static chunk_backend *open_one_raw(const char *img, uint64_t bytes, uint8_t id_out[16])
{
    CHECK(make_raw_file(img, bytes) == 0);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, id_out, err, sizeof err) == 0);
    const char *paths[1] = {img};
    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, paths, 1, id_out) == 0);
    return be;
}

/* A chunk of three pieces on a nearly full raw store whose rewrite (repair put) is refused with FULL: the chunk that
 * is already there must stay readable (the failed rewrite used to delete its tail pieces, which were then the only
 * copies). Looped over how full the store is, so the refusal comes at each of the pieces. */
static uint64_t store_live(chunk_store *st);

static void test_raw_multipiece_full_rewrite(void)
{
    /* A rewrite of a live 3-piece chunk whose n-th append the log refuses (the hook: no room, or the disk) must leave
     * the chunk as it was: the pieces written before the refusal are not the live chunk's own to remove. Before, the
     * cleanup deleted them and the chunk was torn (its scrub failed). Deterministic: no filling of a disk. */
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/mp_raw.img", S);
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 21);
    chunk_raw_probe_info pi;
    chunk_backend *be = open_one_raw(img, 64ull << 20, sid);
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    uint64_t big_len = 2ull * pi.max_chunk_bytes + (1u << 20);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 1u << 20, big_len) == 0);
    chunk_ident id = {.volume = 3, .pos = 0};
    memcpy(id.vuuid, vuuid, 16);
    fill_pattern(id.oid, 16, 31);
    size_t clen = (size_t)chunk_pos_len(&g, 0);
    uint8_t *cells = malloc(clen);
    CHECK(cells != NULL);
    fill_pattern(cells, clen, 32);
    CHECK(put_cells_be(be, 0, &id, &g, 5, cells, false) == 0);
    int refused = 0;
    /* appends of a rewrite: piece 1, piece 2, then piece 0 (the commit) */
    for (int after = 0; after < 3; after++) {
        for (int err = 0; err < 2; err++) { /* FULL, then an I/O error */
            chunk_raw_test_refuse(after, err == 0 ? CHUNK_ERR_FULL : TSDB_ERR_IO);
            int rrc = put_cells_be(be, 0, &id, &g, 5, cells, true);
            chunk_raw_test_refuse(-1, 0);
            if (rrc != 0)
                refused++;
            CHECK(rrc != 0);
            uint64_t bad = 0;
            CHECK(scrub_be_chunk(be, 0, &id, &bad) == 0 && bad == 0); /* intact: every piece still there */
        }
    }
    CHECK(refused == 6);
    /* a chunk that is not there yet: the pieces written before a refusal are of no chunk and are removed again */
    chunk_ident fresh = id;
    fill_pattern(fresh.oid, 16, 33);
    uint64_t live0 = store_live(chunk_be_store(be, 0));
    for (int after = 1; after < 3; after++) {
        chunk_raw_test_refuse(after, CHUNK_ERR_FULL);
        CHECK(put_cells_be(be, 0, &fresh, &g, 5, cells, false) != 0);
        chunk_raw_test_refuse(-1, 0);
        CHECK(store_live(chunk_be_store(be, 0)) == live0);
    }
    CHECK(put_cells_be(be, 0, &id, &g, 5, cells, true) == 0); /* and the rewrite goes through when nothing refuses */
    uint64_t bad = 0;
    CHECK(scrub_be_chunk(be, 0, &id, &bad) == 0 && bad == 0);
    chunk_be_close(be);
    const char *rpaths[1] = {img};
    be = NULL;
    CHECK(chunk_be_open(&be, rpaths, 1, sid) == 0); /* a reopen sweeps nothing of it either */
    CHECK(be && scrub_be_chunk(be, 0, &id, &bad) == 0 && bad == 0);
    if (be)
        chunk_be_close(be);
    free(cells);
    printf("  6b. multi-piece chunk: a rewrite refused at any piece (room or disk) leaves it intact (%d refusals) ok\n",
           refused);
}


static int count_cb(void *ctx, const chunk_listed *c)
{
    (void)c;
    ++*(int *)ctx;
    return 0;
}

static int list_count(chunk_store *st, uint32_t vol)
{
    int n = 0;
    CHECK(chunk_store_list(st, vol, false, count_cb, &n) == 0);
    return n;
}

static void flip_image_byte(const char *img, uint64_t off)
{
    int fd = open(img, O_RDWR | O_CLOEXEC);
    uint8_t b = 0;
    CHECK(fd >= 0);
    CHECK(pread(fd, &b, 1, (off_t)off) == 1);
    b ^= 0x5au;
    CHECK(pwrite(fd, &b, 1, (off_t)off) == 1);
    CHECK(fsync(fd) == 0);
    close(fd);
}

static void copy_image(const char *from, const char *to)
{
    char cmd[3 * PATH_MAX];
    snprintf(cmd, sizeof cmd, "cp --sparse=always '%s' '%s'", from, to);
    CHECK(system(cmd) == 0);
}

/* A chunk whose record header is damaged is still there: its delete must remove it (NOTFOUND counts as deleted for
 * MK_GC while the chunk stayed listed), and it must stay gone after a reopen. */
static void test_raw_delete_damaged_header(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/delhdr_raw.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    uint8_t sid[16];
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 4, 2, 65536, 512 * 1024) == 0);
    chunk_ident id = {.volume = 3, .pos = 1};
    fill_pattern(id.vuuid, 16, 41);
    fill_pattern(id.oid, 16, 42);
    size_t clen = (size_t)chunk_pos_len(&g, id.pos);
    uint8_t *data = malloc(clen);
    CHECK(data != NULL);
    fill_pattern(data, clen, 43);
    CHECK(chunk_store_put(st, &id, &g, 5, data, NULL) == 0);
    CHECK(list_count(st, 3) == 1);
    uint64_t off = 0;
    CHECK(chunk_store_test_rec_offset(st, &id, &off) == 0);
    chunk_store_close(st);
    flip_image_byte(img, off + 100); /* inside the 128-byte record header, outside every field: its crc fails */
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(chunk_store_del(st, &id, 5) == 0);
    CHECK(list_count(st, 3) == 0);
    chunk_store_close(st);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(list_count(st, 3) == 0);
    CHECK(chunk_store_del(st, &id, 5) == TSDB_ERR_NOTFOUND);
    chunk_store_close(st);
    free(data);
    printf("  6c. delete of a chunk with a damaged record header removes it, also after a reopen ok\n");
}

static uint64_t store_live(chunk_store *st)
{
    uint64_t live = 0;
    CHECK(chunk_store_test_live_bytes(st, &live) == 0);
    return live;
}

/* Pieces of no chunk (a crash between the tail pieces and piece 0, or in the middle of a delete) are removed at the
 * next writable open; a chunk whose tail is intact keeps it. */
static void test_raw_orphan_pieces(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/orphan_raw.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    uint8_t sid[16];
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    uint64_t used0 = store_live(st);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 262144, 2ull * pi.max_chunk_bytes + 262144) == 0);
    chunk_ident keep = {.volume = 3, .pos = 0}, gone = {.volume = 3, .pos = 0};
    fill_pattern(keep.vuuid, 16, 51);
    memcpy(gone.vuuid, keep.vuuid, 16);
    fill_pattern(keep.oid, 16, 52);
    fill_pattern(gone.oid, 16, 53);
    size_t clen = (size_t)chunk_pos_len(&g, 0);
    uint8_t *data = malloc(clen);
    CHECK(data != NULL);
    fill_pattern(data, clen, 54);
    CHECK(chunk_store_put(st, &keep, &g, 5, data, NULL) == 0);
    uint64_t used1 = store_live(st);
    CHECK(chunk_store_put(st, &gone, &g, 5, data, NULL) == 0);
    uint64_t used2 = store_live(st);
    CHECK(used1 > used0 + pi.max_chunk_bytes && used2 > used1 + pi.max_chunk_bytes);
    CHECK(chunk_store_test_cut_piece(st, &gone, 0) == 0); /* piece 0 gone, its tail piece stays */
    chunk_store_close(st);
    /* a read-only open removes nothing: the tail of `gone` is still counted */
    CHECK(chunk_store_open_flags(img, sid, NULL, CHUNK_OPEN_RDONLY, &st) == 0);
    uint64_t used_ro = st ? store_live(st) : 0;
    if (st)
        chunk_store_close(st);
    CHECK(used_ro > used1 + pi.max_chunk_bytes);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    uint64_t used3 = store_live(st);
    if (!(used3 < used1 + (1u << 20) && used3 + (1u << 20) > used1))
        fprintf(stderr, "used0 %llu used1 %llu used2 %llu used3 %llu\n", (unsigned long long)used0, (unsigned long long)used1, (unsigned long long)used2, (unsigned long long)used3);
    CHECK(used3 < used1 + (1u << 20) && used3 + (1u << 20) > used1); /* the tail of `gone` is gone, `keep` is whole */
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &keep, &rd) == 0);
    uint64_t bad = 9;
    CHECK(rd && chunk_rd_scrub(rd, &bad) == 0 && bad == 0);
    if (rd)
        chunk_rd_close(rd);
    CHECK(list_count(st, 3) == 1);
    chunk_store_close(st);
    free(data);
    printf("  6d. continuation pieces of no chunk are removed at open, a whole chunk keeps its tail ok\n");
}


static int put_one_mib(chunk_store *st, uint32_t vol, const uint8_t *vuuid, int i, uint64_t epoch, uint8_t *buf)
{
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 1u << 20, 1u << 20) == 0);
    chunk_ident id = {.volume = vol, .pos = 0};
    memcpy(id.vuuid, vuuid, 16);
    fill_pattern(id.oid, 16, 9000 + (uint64_t)i);
    fill_pattern(buf, 1u << 20, 9500 + (uint64_t)i);
    return chunk_store_put(st, &id, &g, epoch, buf, NULL);
}

static int del_one_mib(chunk_store *st, uint32_t vol, const uint8_t *vuuid, int i, uint64_t epoch)
{
    chunk_ident id = {.volume = vol, .pos = 0};
    memcpy(id.vuuid, vuuid, 16);
    fill_pattern(id.oid, 16, 9000 + (uint64_t)i);
    return chunk_store_del(st, &id, epoch);
}

/* A raw store whose log refuses puts must still take a fence (a delete raises it first): the fence record is written
 * past the put line. Before, the raise failed the store (nothing acknowledged, no read served, space never freed, also
 * after a reopen). And the full store must report itself full, so that the fill mark refuses before the log does. */
static void test_raw_full_store_fence(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/full_raw.img", S);
    CHECK(make_raw_file(img, 256ull << 20) == 0);
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 61);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    int n = 0, rc = 0;
    while (n < 4000 && (rc = put_one_mib(st, 3, vuuid, n, 5, buf)) == 0)
        n++;
    CHECK(rc == CHUNK_ERR_FULL);
    CHECK(!chunk_store_failed(st));
    /* the store says so: used = total, nothing available (once the collector's tick has found nothing worth taking) */
    uint64_t used = 0, avail = 1, total = 0;
    for (int i = 0; i < 1000; i++) {
        chunk_store_fs_refresh(st);
        CHECK(chunk_store_fs_bytes_cached(st, &used, &avail, &total) == 0);
        if (avail == 0)
            break;
        usleep(20000);
    }
    CHECK(avail == 0 && used == total);
    /* a higher epoch, and a volume it has never seen */
    CHECK(chunk_store_raise(st, 3, 6) == 0);
    CHECK(!chunk_store_failed(st) && chunk_store_epoch(st, 3) == 6);
    CHECK(chunk_store_see(st, 9, 4) == 0);
    CHECK(!chunk_store_failed(st) && chunk_store_epoch(st, 9) == 4);
    /* the delete that frees space goes through at the new epoch, and a put follows once the collector made room */
    for (int i = 0; i < 40; i++)
        CHECK(del_one_mib(st, 3, vuuid, i, 6) == 0);
    int prc = -1;
    for (int i = 0; i < 1500 && prc != 0; i++) {
        prc = put_one_mib(st, 3, vuuid, 5000, 6, buf);
        if (prc != 0)
            usleep(20000);
    }
    CHECK(prc == 0);
    chunk_store_close(st);
    /* after a reopen the fence holds and the next raise works on the full store again */
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(chunk_store_epoch(st, 3) == 6 && chunk_store_epoch(st, 9) == 4);
    CHECK(!chunk_store_epoch_unsure(st, 3));
    CHECK(chunk_store_raise(st, 3, 7) == 0 && !chunk_store_failed(st));
    chunk_store_close(st);
    free(buf);
    printf("  6e. full raw store: fence raise, new volume, delete, put and reopen go through; reports itself full ok\n");
}

/* The fence of a raw volume is two copies. One that is missing or damaged leaves the store opening, unsure: puts and
 * deletes by a deposed leader are refused until the metadata group's epoch is given (a clean close with a damaged
 * record used to fail the whole open; a lost newest record used to give the fence back silently). */
static void test_raw_fence_copies(void)
{
    char img[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 71);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    /* 0: a copy damaged, 1: a copy deleted (the collector), 2: both damaged, 3: both deleted (data without any fence) */
    for (int mode = 0; mode < 4; mode++) {
        snprintf(img, sizeof img, "%s/fence_raw_%d.img", S, mode);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        /* every raise writes both copies, so the one copy that survives holds the newest fence */
        CHECK(chunk_store_raise(st, 3, 9) == 0);
        CHECK(chunk_store_raise(st, 3, 12) == 0);
        CHECK(!chunk_store_epoch_unsure(st, 3));
        uint64_t off[2] = {0, 0};
        CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
        CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
        if (mode == 1 || mode == 3)
            CHECK(chunk_store_test_epoch_cut(st, 3, 0) == 0);
        if (mode == 3)
            CHECK(chunk_store_test_epoch_cut(st, 3, 1) == 0);
        chunk_store_close(st);
        if (mode == 0 || mode == 2)
            flip_image_byte(img, off[0] + 128 + 17); /* a byte of copy 0's payload: its digest fails */
        if (mode == 2)
            flip_image_byte(img, off[1] + 128 + 17);
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(st && chunk_store_epoch_unsure(st, 3));
        if (st) {
            uint64_t e = chunk_store_epoch(st, 3);
            CHECK(e == (mode >= 2 ? 0u : 12u)); /* the surviving copy holds the newest fence */
            chunk_geom g;
            CHECK(chunk_geom_make(&g, 1, 0, 1u << 20, 1u << 20) == 0);
            chunk_ident id = {.volume = 3, .pos = 0};
            memcpy(id.vuuid, vuuid, 16);
            fill_pattern(id.oid, 16, 9002);
            fill_pattern(buf, 1u << 20, 1);
            CHECK(chunk_store_put(st, &id, &g, 13, buf, NULL) == CHUNK_ERR_EPOCH_UNSURE);
            CHECK(del_one_mib(st, 3, vuuid, 1, 13) == CHUNK_ERR_EPOCH_UNSURE);
            CHECK(chunk_store_raise(st, 3, 12) == 0); /* the group's epoch: both copies written again */
            CHECK(!chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 12);
            CHECK(chunk_store_put(st, &id, &g, 12, buf, NULL) == 0);
            chunk_store_close(st);
        }
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(st && !chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 12);
        if (st)
            chunk_store_close(st);
    }
    free(buf);
    printf("  6f. raw fence: one copy missing or damaged opens unsure, refuses until raised, then sure again ok\n");
}


/* A crash with the store open and rot in the newest record: the log's replay takes a record with a bad payload at the
 * end for an ordinary torn tail and says nothing, so one copy of a fence that is the last record of the log could be
 * lost without a word and the volume would open sure at the older epoch and take a deposed writer's put. Every raise
 * writes both copies: one lost record leaves the two apart, and the volume opens unsure with the newer epoch. */
static void test_raw_fence_crash_image(void)
{
    char img[PATH_MAX + 64], cr[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 73);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    /* what is damaged in the crash image: copy 0 / copy 1 payload, copy 0 / copy 1 header, nothing */
    for (int mode = 0; mode < 5; mode++) {
        snprintf(img, sizeof img, "%s/fcrash_%d.img", S, mode);
        snprintf(cr, sizeof cr, "%s/fcrash_%d.crash", S, mode);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        CHECK(chunk_store_raise(st, 3, 9) == 0); /* acknowledged: the last records of the log */
        uint64_t off[2] = {0, 0};
        CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
        CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
        copy_image(img, cr); /* the disk as a power cut leaves it: the store was never closed */
        chunk_store_close(st);
        if (mode < 2)
            flip_image_byte(cr, off[mode] + 128 + 17);
        else if (mode < 4)
            flip_image_byte(cr, off[mode - 2] + 9);
        CHECK(chunk_store_open(cr, sid, &st) == 0);
        CHECK(st != NULL);
        if (st) {
            if (mode == 4) {
                CHECK(!chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 9);
            } else {
                CHECK(chunk_store_epoch_unsure(st, 3));
                CHECK(chunk_store_epoch(st, 3) == 9);
                chunk_geom g;
                CHECK(chunk_geom_make(&g, 1, 0, 1u << 20, 1u << 20) == 0);
                chunk_ident id = {.volume = 3, .pos = 0};
                memcpy(id.vuuid, vuuid, 16);
                fill_pattern(id.oid, 16, 9003);
                fill_pattern(buf, 1u << 20, 1);
                /* a writer deposed at epoch 6, the fence was 9: refused, never accepted at the older epoch */
                int prc = chunk_store_put(st, &id, &g, 6, buf, NULL);
                CHECK(prc != 0);
            }
            chunk_store_close(st);
        }
    }
    free(buf);
    printf("  6g. raw fence: a crash image that lost the newest fence record opens unsure at the newer epoch ok\n");
}

/* The orphan sweep is housekeeping: after a log walk that stepped over damage a continuation piece without a piece 0
 * may belong to the record the disk would not give back, so nothing is removed then, and a read-only open never removes. */
static void test_raw_sweep_after_damage(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/sweepdmg_raw.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    uint8_t sid[16];
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 262144, 2ull * pi.max_chunk_bytes + 262144) == 0);
    chunk_ident big = {.volume = 3, .pos = 0};
    fill_pattern(big.vuuid, 16, 81);
    fill_pattern(big.oid, 16, 82);
    size_t clen = (size_t)chunk_pos_len(&g, 0);
    uint8_t *data = malloc(clen);
    CHECK(data != NULL);
    fill_pattern(data, clen, 83);
    CHECK(chunk_store_put(st, &big, &g, 5, data, NULL) == 0);
    uint64_t with_tail = store_live(st);
    /* a record after it, so that damage to piece 0 is in the middle of the log */
    chunk_geom g1;
    CHECK(chunk_geom_make(&g1, 4, 2, 65536, 512 * 1024) == 0);
    chunk_ident small = {.volume = 3, .pos = 1};
    memcpy(small.vuuid, big.vuuid, 16);
    fill_pattern(small.oid, 16, 84);
    size_t slen = (size_t)chunk_pos_len(&g1, small.pos);
    uint8_t *sdata = malloc(slen);
    CHECK(sdata != NULL);
    fill_pattern(sdata, slen, 85);
    CHECK(chunk_store_put(st, &small, &g1, 5, sdata, NULL) == 0);
    uint64_t off = 0;
    CHECK(chunk_store_test_rec_offset(st, &big, &off) == 0);
    char crash[PATH_MAX + 64];
    snprintf(crash, sizeof crash, "%s/sweepdmg_raw.crash", S);
    copy_image(img, crash); /* a crash image: the open walks the log (a clean close leaves a checkpoint instead) */
    chunk_store_close(st);
    copy_image(crash, img);
    for (unsigned i = 0; i < 16; i++) /* the record header of piece 0 does not validate: the walk steps over it and goes on */
        flip_image_byte(img, off + i);
    /* a read-only open removes nothing either way */
    CHECK(chunk_store_open_flags(img, sid, NULL, CHUNK_OPEN_RDONLY, &st) == 0);
    uint64_t ro_live = st ? store_live(st) : 0;
    if (st)
        chunk_store_close(st);
    CHECK(ro_live + pi.max_chunk_bytes + (1u << 20) > with_tail); /* piece 0 is the record the walk dropped */
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st != NULL);
    if (st) {
        uint64_t live = store_live(st);
        /* the tail pieces stay: the record they belong to is the one the walk had to drop */
        CHECK(live + (1u << 20) > ro_live);
        chunk_store_close(st);
    }
    free(data);
    free(sdata);
    printf("  6h. raw orphan sweep: not after a log walk that dropped a record, not on a read-only open ok\n");
}

#define IMG_HDR 16384L /* the device's header blocks: superblock and checkpoint roots */
/* FNV-1a over an image file from `from` on: 0 for what a refused open must leave as it was, byte for byte; IMG_HDR for
 * the log and the checkpoints alone (a writable open stamps its epoch into a root). */
static uint64_t image_hash(const char *img, long from)
{
    uint64_t h = 1469598103934665603ull;
    FILE *f = fopen(img, "rb");
    CHECK(f != NULL);
    if (!f || fseek(f, from, SEEK_SET) != 0)
        return 0;
    uint8_t blk[65536];
    size_t n;
    while ((n = fread(blk, 1, sizeof blk, f)) > 0)
        for (size_t i = 0; i < n; i++)
            h = (h ^ blk[i]) * 1099511628211ull;
    fclose(f);
    return h;
}

/* Fences of another version are refused at open with a message, never read as this one's. */
static void test_raw_old_fence_refused(void)
{
    for (unsigned ver = 0; ver < 2; ver++) { /* version 0 is a version too: not "none found" */
        char img[PATH_MAX + 64];
        snprintf(img, sizeof img, "%s/oldfence_raw%u.img", S, ver);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        uint8_t sid[16], vuuid[16];
        fill_pattern(vuuid, 16, 91);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        uint8_t *buf = malloc(1u << 20);
        CHECK(buf != NULL);
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        CHECK(chunk_store_test_put_other_epoch(st, 3, ver) == 0);
        chunk_store_close(st);
        st = NULL;
        uint64_t before = image_hash(img, 0);
        CHECK(chunk_store_open(img, sid, &st) == TSDB_ERR_CORRUPT);
        if (st)
            chunk_store_close(st);
        /* a store this build refuses is not written to, not one byte */
        CHECK(image_hash(img, 0) == before);
        /* the start's preflight (what tsdbd runs before it opens a disk) says it with a line, not "damaged disk" */
        char verr[512] = "";
        char want[64];
        snprintf(want, sizeof want, "EPOCH records of version %u", ver);
        CHECK(chunk_store_check_versions(img, verr, sizeof verr) == -1);
        CHECK(strstr(verr, want) != NULL && strstr(verr, "maintenance window") != NULL);
        free(buf);
    }
    printf("  6i. raw store with fences of another version is refused at open and by the preflight, with a line, untouched ok\n");
}

/* The disk with its fence records damaged in the crash image: `hdr` flips a header byte (the record is gone), else a
 * payload byte (its digest fails); `both` damages both copies of the volume's current fence. */
static void damage_fence(const char *img, const uint64_t off[2], bool hdr, bool both)
{
    for (int c = 0; c < (both ? 2 : 1); c++)
        flip_image_byte(img, off[c] + (hdr ? 9 : 128 + 17));
}

/* "Unsure" after a damaged log must last until the volume is raised, not for one open: a clean close writes a
 * checkpoint, the next open walks nothing, and the two older copies (valid, one epoch) would make the volume sure at
 * a fence lower than the one acknowledged. The store's mark makes it last; a raise carries the mark, so the volume
 * is sure again after it, and a reopen without any raise changes nothing. */
static void test_raw_fence_unsure_lasts(void)
{
    char img[PATH_MAX + 64], cr[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 75);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    for (int mode = 0; mode < 2; mode++) { /* header of both copies, payload of both copies */
        snprintf(img, sizeof img, "%s/flast_%d.img", S, mode);
        snprintf(cr, sizeof cr, "%s/flast_%d.crash", S, mode);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        CHECK(chunk_store_raise(st, 3, 9) == 0);
        uint64_t off[2] = {0, 0};
        CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
        CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 2, 9, buf) == 0); /* a record after the fence: the damage is no torn tail */
        copy_image(img, cr);
        chunk_store_close(st);
        damage_fence(cr, off, mode == 0, true);
        /* open 1 (the walk is damaged), a clean close, open 2 (the walk is empty), open 3 */
        for (int open_n = 1; open_n <= 3; open_n++) {
            CHECK(chunk_store_open(cr, sid, &st) == 0);
            CHECK(st != NULL);
            if (!st)
                break;
            CHECK(chunk_store_epoch_unsure(st, 3));
            CHECK(chunk_store_epoch(st, 3) <= 5); /* both records of 9 are gone: the older fence */
            /* a writer deposed at 6, the fence was 9 */
            CHECK(put_one_mib(st, 3, vuuid, 3, 6, buf) != 0);
            chunk_store_close(st);
        }
        CHECK(chunk_store_open(cr, sid, &st) == 0);
        if (st) {
            CHECK(chunk_store_raise(st, 3, 9) == 0);
            CHECK(!chunk_store_epoch_unsure(st, 3));
            chunk_store_close(st);
        }
        CHECK(chunk_store_open(cr, sid, &st) == 0);
        CHECK(st && !chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 9);
        if (st) {
            CHECK(put_one_mib(st, 3, vuuid, 4, 6, buf) == CHUNK_ERR_FENCED);
            chunk_store_close(st);
        }
    }
    free(buf);
    printf("  6k. raw fence: a volume that opened unsure after a damaged log stays unsure through a clean close "
           "until raised ok\n");
}

/* Where the store's META text lies in the image. */
static uint64_t find_text(const char *img, const char *text, size_t len)
{
    uint64_t at = 0;
    FILE *f = fopen(img, "rb");
    CHECK(f != NULL);
    if (!f)
        return 0;
    char blk[4096 + 256];
    for (uint64_t off = 0; at == 0 && fseek(f, (long)off, SEEK_SET) == 0; off += 4096) {
        size_t n = fread(blk, 1, sizeof blk, f);
        if (n < len)
            break;
        char *hit = memmem(blk, n, text, len);
        if (hit)
            at = off + (uint64_t)(hit - blk);
    }
    fclose(f);
    CHECK(at != 0);
    return at;
}

enum { REF_STORE_ID, REF_DB_ID, REF_NO_DB, REF_META_VERSION, REF_META_TEXT, REF_META_LONG, REF_META_ROT, REF_N };

/* A writable open that refuses the store (a swapped or foreign disk, another release's, a damaged META) leaves every
 * byte of it: no epoch stamped, no unsure mark, no sweep, no catalog, no checkpoint. Each reason on a crash image (the
 * log must be walked) with both records of the newest fence damaged: an open that writes can hide that, and the store then
 * opens sure at the older fence for its rightful owner. */
static void test_raw_refused_open_untouched(void)
{
    static const char *const name[REF_N] = {"another store id", "another database", "no database in META",
                                            "another META version", "META no text of ours", "META too long",
                                            "META's record damaged"};
    static const int want_rc[REF_N] = {CHUNK_ERR_STORE_ID, CHUNK_ERR_STORE_ID, CHUNK_ERR_STORE_ID, TSDB_ERR_CORRUPT,
                                       TSDB_ERR_CORRUPT, TSDB_ERR_CORRUPT, TSDB_ERR_CORRUPT};
    char img[PATH_MAX + 64], cr[PATH_MAX + 64];
    uint8_t vuuid[16], other[16], db[16];
    fill_pattern(vuuid, 16, 93);
    fill_pattern(other, 16, 94);
    fill_pattern(db, 16, 95);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    for (int k = 0; k < REF_N; k++) {
        snprintf(img, sizeof img, "%s/refused_%d.img", S, k);
        snprintf(cr, sizeof cr, "%s/refused_%d.crash", S, k);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        uint8_t sid[16];
        chunk_store_owner ow = {.db_set = true};
        memcpy(ow.db_id, db, 16);
        CHECK(chunk_store_init_raw(img, NULL, k == REF_NO_DB ? NULL : &ow, false, sid, err, sizeof err) == 0);
        char meta[512] = "";
        size_t ml = 0;
        CHECK(chunk_raw_meta_text_read(img, meta, 320, &ml) == 0 && ml > 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        if (!st)
            break;
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        CHECK(chunk_store_raise(st, 3, 9) == 0);
        uint64_t off[2] = {0, 0};
        CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
        CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 2, 9, buf) == 0);
        copy_image(img, cr);
        chunk_store_close(st);
        st = NULL;
        bool meta_bad = k >= REF_META_VERSION;
        if (k == REF_META_ROT) {
            flip_image_byte(cr, find_text(cr, meta, ml) + 3);
        } else if (meta_bad) { /* the text replaced, which closes the image clean: this reason without the damaged log */
            char bad[512];
            size_t bl = ml;
            memcpy(bad, meta, sizeof bad);
            if (k == REF_META_VERSION) {
                bad[17] = '9'; /* "tsdb chunk store N", and the sum over it all */
                snprintf(bad + bl - 21, 22, "sum=%016" PRIx64 "\n", xxh64(bad, bl - 21, 0));
            } else if (k == REF_META_TEXT) {
                memset(bad, 'x', bl);
            } else {
                bl = 400;
                memset(bad + ml, '#', bl - ml);
            }
            CHECK(chunk_raw_meta_text_write(cr, bad, bl, err, sizeof err) == 0);
        }
        if (!meta_bad)
            damage_fence(cr, off, true, true);
        uint64_t before = image_hash(cr, 0);
        int rc = chunk_store_open_db(cr, k == REF_STORE_ID ? other : sid,
                                     k == REF_DB_ID ? other : k == REF_NO_DB ? db : NULL, &st);
        if (rc != want_rc[k] || image_hash(cr, 0) != before)
            fprintf(stderr, "  refused open, %s: rc %d (want %d), image %s\n", name[k], rc, want_rc[k],
                    image_hash(cr, 0) == before ? "untouched" : "WRITTEN TO");
        CHECK(rc == want_rc[k] && st == NULL);
        CHECK(image_hash(cr, 0) == before);
        if (st)
            chunk_store_close(st);
        st = NULL;
        if (!meta_bad) { /* the damage is still there to be seen by the open that takes the store */
            CHECK(chunk_store_open_db(cr, sid, k == REF_NO_DB ? NULL : db, &st) == 0);
            CHECK(st && chunk_store_epoch_unsure(st, 3));
            if (st)
                chunk_store_close(st);
        }
    }
    free(buf);
    printf("  6p. raw store refused at open (%d reasons): not one byte of it changes, its log's damage included ok\n",
           (int)REF_N);
}

/* An open that runs out of memory after it took the store: the device is let go of as a killed process leaves it (no
 * catalog, no checkpoint, only the root its epoch is stamped in), and what the open had marked unsure stays so. */
static void test_raw_open_nomem(void)
{
    char img[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 96);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    snprintf(img, sizeof img, "%s/nomem_raw.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
    chunk_store_close(st);
    for (int step = 1; step <= 3; step++) {
        st = NULL;
        uint64_t before = image_hash(img, IMG_HDR);
        chunk_store_test_raw_nomem(step);
        CHECK(chunk_store_open(img, sid, &st) == TSDB_ERR_NOMEM && st == NULL);
        chunk_store_test_raw_nomem(0);
        CHECK(image_hash(img, IMG_HDR) == before);
    }
    CHECK(chunk_store_open(img, sid, &st) == 0); /* the flock went with the failed opens */
    CHECK(st && !chunk_store_epoch_unsure(st, 3) && list_count(st, 3) == 1);
    if (st)
        chunk_store_close(st);
    free(buf);
    printf("  6q. raw open out of memory: the store is abandoned, no catalog and no checkpoint ok\n");
}

/* The DISK record of a raw disk is written by an open of its own (a disk adopted from a server that died: disk_rebind),
 * which walks the log before the store's open does: the damage it finds must reach that open, or both records of the
 * newest fence are gone without a word and the volume opens sure at the older one. */
static void test_raw_disk_write_keeps_damage(void)
{
    char img[PATH_MAX + 64], cr[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 97);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    for (int round = 0; round < 2; round++) { /* 1: the fences that are left carry a mark already */
        snprintf(img, sizeof img, "%s/diskwr_%d.img", S, round);
        snprintf(cr, sizeof cr, "%s/diskwr_%d.crash", S, round);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        for (int k = 0; k <= round; k++) {
            uint64_t off[2] = {0, 0};
            uint64_t e = 9 + 10 * (uint64_t)k;
            CHECK(chunk_store_open(img, sid, &st) == 0);
            if (!st)
                return;
            CHECK(chunk_store_raise(st, 3, e - 4) == 0);
            CHECK(put_one_mib(st, 3, vuuid, 1 + 10 * k, e - 4, buf) == 0);
            CHECK(chunk_store_raise(st, 3, e) == 0);
            CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
            CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
            CHECK(put_one_mib(st, 3, vuuid, 2 + 10 * k, e, buf) == 0);
            copy_image(img, cr);
            chunk_store_close(st);
            damage_fence(cr, off, true, true);
            if (k < round) {
                copy_image(cr, img); /* opens unsure, writes a mark, and is raised past it */
                CHECK(chunk_store_open(img, sid, &st) == 0);
                CHECK(st && chunk_store_epoch_unsure(st, 3) && chunk_store_raise(st, 3, e) == 0);
                if (st)
                    chunk_store_close(st);
            }
        }
        CHECK(chunk_raw_disk_text_write(cr, "DISK", 4, err, sizeof err) == 0);
        CHECK(chunk_store_open(cr, sid, &st) == 0);
        CHECK(st && chunk_store_epoch_unsure(st, 3));
        if (st) {
            CHECK(put_one_mib(st, 3, vuuid, 3, round ? 16 : 6, buf) != 0); /* a writer the lost fence had deposed */
            CHECK(chunk_store_raise(st, 3, 19) == 0 && !chunk_store_epoch_unsure(st, 3));
            chunk_store_close(st);
        }
    }
    free(buf);
    printf("  6r. raw disk: writing its DISK record on a damaged log leaves the volumes unsure for the store's open ok\n");
}

/* A volume the damaged log took altogether (its fence records and data are in the part the walk never reached) is no
 * volume the index names: the next put used to create it sure at epoch 0, taking a deposed writer. */
static void test_raw_fence_lost_volume(void)
{
    char img[PATH_MAX + 64], cr[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 77);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    snprintf(img, sizeof img, "%s/flost.img", S);
    snprintf(cr, sizeof cr, "%s/flost.crash", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(put_one_mib(st, 4, vuuid, 1, 5, buf) == 0);
    /* volume 3 is made at the very end of the log: its 2 creation records and the 2 of its raise to 9 (acknowledged) */
    uint64_t off[4] = {0, 0, 0, 0};
    CHECK(chunk_store_raise(st, 3, 0) == 0);
    CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[0]) == 0);
    CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[1]) == 0);
    CHECK(chunk_store_raise(st, 3, 9) == 0);
    CHECK(chunk_store_test_epoch_offset(st, 3, 0, &off[2]) == 0);
    CHECK(chunk_store_test_epoch_offset(st, 3, 1, &off[3]) == 0);
    copy_image(img, cr);
    chunk_store_close(st);
    for (int i = 0; i < 4; i++)
        flip_image_byte(cr, off[i] + 9); /* no record of volume 3 can be read: the walk ends before them */
    CHECK(chunk_store_open(cr, sid, &st) == 0);
    CHECK(st != NULL);
    if (st) {
        CHECK(chunk_store_epoch_unsure(st, 4)); /* a volume it does know: unsure after the damage */
        /* volume 3 is not in the index (the walk stopped before its first record): no sure fence stands in for the
         * lost one, and a deposed writer's put is refused */
        CHECK(chunk_store_epoch_unsure(st, 3));
        CHECK(put_one_mib(st, 3, vuuid, 5, 6, buf) != 0);
        CHECK(chunk_store_raise(st, 3, 9) == 0);
        CHECK(!chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 9);
        chunk_store_close(st);
    }
    free(buf);
    printf("  6l. raw fence: a volume the damaged log took opens unsure when created again ok\n");
}

/* One fence copy on a sector the disk cannot read is one bad copy, not a store that cannot be opened. */
static void test_raw_fence_copy_eio(void)
{
    char img[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 79);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    for (int mode = 0; mode < 2; mode++) { /* copy 0 unreadable; both unreadable */
        snprintf(img, sizeof img, "%s/feio_%d.img", S, mode);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        chunk_store *st = NULL;
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(put_one_mib(st, 3, vuuid, 1, 5, buf) == 0);
        CHECK(chunk_store_raise(st, 3, 9) == 0);
        chunk_store_close(st);
        chunk_raw_test_epoch_eio(3, 1, true); /* a mask: copy 0 */
        int orc = chunk_store_open(img, sid, &st);
        if (mode == 1) { /* both copies in one open: no valid copy left */
            if (st)
                chunk_store_close(st);
            st = NULL;
            chunk_raw_test_epoch_eio(3, 3, true);
            orc = chunk_store_open(img, sid, &st);
        }
        chunk_raw_test_epoch_eio(3, 0, false);
        CHECK(orc == 0);
        CHECK(st != NULL);
        if (st) {
            CHECK(chunk_store_epoch_unsure(st, 3));
            if (mode == 0)
                CHECK(chunk_store_epoch(st, 3) == 9); /* the other copy holds the fence */
            else
                CHECK(chunk_store_epoch(st, 3) == 0); /* no copy to read: the epoch is the group's to give */
            CHECK(put_one_mib(st, 3, vuuid, 2, 6, buf) != 0);
            chunk_store_close(st);
        }
        CHECK(chunk_store_open(img, sid, &st) == 0);
        if (st) {
            CHECK(chunk_store_raise(st, 3, 9) == 0); /* rewritten elsewhere in the log */
            chunk_store_close(st);
        }
        CHECK(chunk_store_open(img, sid, &st) == 0);
        CHECK(st && !chunk_store_epoch_unsure(st, 3) && chunk_store_epoch(st, 3) == 9);
        if (st)
            chunk_store_close(st);
    }
    free(buf);
    printf("  6m. raw fence: an unreadable copy is a bad copy: the store opens unsure, not refused ok\n");
}

/* A raise refused for room (the host file system of an image, or a segment short) is not durable, and the backend
 * must not answer a second request at that epoch as if it were: it asks again. Before, the second call returned 0 at
 * once with the disk still at the old fence, and a reopen took a writer deposed at the newer epoch. */
static void test_raw_fence_refused_raise_retried(void)
{
    char img[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 81);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    for (int v = 0; v < 4; v++) { /* the first or the second copy of the raise is refused; asked again by see_epoch or prepare */
        int which = v & 1, via_prepare = v >> 1;
        snprintf(img, sizeof img, "%s/fretry_%d.img", S, v);
        CHECK(make_raw_file(img, 64ull << 20) == 0);
        char err[256];
        CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
        const char *paths[1] = {img};
        chunk_backend *be = NULL;
        CHECK(chunk_be_open(&be, paths, 1, NULL) == 0);
        CHECK(be != NULL);
        if (!be)
            continue;
        CHECK(chunk_be_see_epoch(be, 3, 5) == 0);
        chunk_raw_test_refuse(which, CHUNK_ERR_FULL);
        CHECK(chunk_be_see_epoch(be, 3, 9) == CHUNK_ERR_FULL);
        CHECK(chunk_be_epoch_lags(be, 3, 9));
        if (via_prepare) /* a put or a delete at the epoch: chunk_be_prepare must ask again, not see 9 <= 9 */
            CHECK(chunk_be_prepare(be, 3, 9) == 0);
        else
            CHECK(chunk_be_see_epoch(be, 3, 9) == 0); /* the same epoch again, room now: durable */
        CHECK(!chunk_be_epoch_lags(be, 3, 9));
        chunk_store *st = chunk_be_store_ref(be, 0);
        CHECK(st && chunk_store_epoch(st, 3) == 9);
        chunk_store_unref(st);
        chunk_be_close(be);
        be = NULL;
        CHECK(chunk_be_open(&be, paths, 1, NULL) == 0);
        if (be) {
            CHECK(chunk_be_epoch(be, 3) == 9);
            chunk_store *rst = chunk_be_store_ref(be, 0);
            CHECK(rst && !chunk_store_epoch_unsure(rst, 3));
            chunk_store_unref(rst);
            chunk_be_close(be);
        }
    }
    free(buf);
    printf("  6n. raw fence: a raise refused for room is asked again at the same epoch, and then durable ok\n");
}

/* A volume that never needed a raise (created by a put) reopens sure: both copies are written when it is made. */
static void test_raw_fence_new_volume_sure(void)
{
    char img[PATH_MAX + 64];
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 83);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    snprintf(img, sizeof img, "%s/fnew.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(put_one_mib(st, 3, vuuid, 1, 0, buf) == 0);
    chunk_store_close(st);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && !chunk_store_epoch_unsure(st, 3));
    /* a store that was never hurt knows no mark: a volume it does not name is no volume of a damaged log */
    CHECK(st && !chunk_store_epoch_unsure(st, 9));
    if (st)
        chunk_store_close(st);
    free(buf);
    printf("  6o. raw fence: a new volume reopens sure; an undamaged store marks nothing unsure ok\n");
}

/* A multi-piece chunk with a damaged piece-0 header: the delete takes the piece count from the index and removes every
 * piece, not just piece 0 (the tail would otherwise live on until the next open). */
static void test_raw_delete_multipiece_damaged_header(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/delhdr_mp_raw.img", S);
    CHECK(make_raw_file(img, 64ull << 20) == 0);
    uint8_t sid[16];
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 262144, 2ull * pi.max_chunk_bytes + 262144) == 0);
    chunk_ident id = {.volume = 3, .pos = 0};
    fill_pattern(id.vuuid, 16, 61);
    fill_pattern(id.oid, 16, 62);
    size_t clen = (size_t)chunk_pos_len(&g, 0);
    uint8_t *data = malloc(clen);
    CHECK(data != NULL);
    fill_pattern(data, clen, 63);
    uint64_t used0 = store_live(st);
    CHECK(chunk_store_put(st, &id, &g, 5, data, NULL) == 0);
    CHECK(store_live(st) > used0 + 2ull * pi.max_chunk_bytes);
    uint64_t off = 0;
    CHECK(chunk_store_test_rec_offset(st, &id, &off) == 0);
    chunk_store_close(st);
    flip_image_byte(img, off + 100);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(chunk_store_del(st, &id, 5) == 0);
    CHECK(list_count(st, 3) == 0);
    CHECK(store_live(st) < used0 + (1u << 20)); /* every piece is gone, not piece 0 alone */
    chunk_store_close(st);
    free(data);
    printf("  6j. delete of a multi-piece chunk with a damaged record header removes every piece ok\n");
}


/* ---------------------------------------------------------------- 7. a rotted chunk the collector drops */

typedef struct stat_ctx {
    chunk_ident want;
    int status; /* -1: not listed */
} stat_ctx;

static int stat_cb(void *ctx, const chunk_listed *c)
{
    stat_ctx *sc = ctx;
    if (memcmp(c->oid, sc->want.oid, 16) == 0 && c->pos == sc->want.pos)
        sc->status = c->status;
    return 0;
}

/* The segment collector drops a live record that fails its digest from the device index (the shard is to be rebuilt
 * from parity) and tells nobody. The store's catalog still names it: it is damaged, not deleted. Before, reads said
 * NOTFOUND, the scrub skipped the chunk as deleted (no damage report, no repair), a verifying list left it out, and a
 * replace-put (the repair) was refused as "deleted". */
static void test_raw_gc_drops_rotted(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/gcdrop_raw.img", S);
    uint8_t sid[16], vuuid[16];
    fill_pattern(vuuid, 16, 61);
    chunk_backend *be = open_one_raw(img, 64ull << 20, sid);
    chunk_store *st = chunk_be_store(be, 0);
    /* The store's own collector would now and then (one run in 60) move a victim before it is rotted: into the segment
     * still being written, which the collection below passes over. Only that one collects here. */
    CHECK(chunk_store_test_gc_stop(st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 1u << 20, 1u << 20) == 0);
    uint8_t *buf = malloc(1u << 20);
    CHECK(buf != NULL);
    enum { N = 24, VICTIMS = 2 };
    chunk_ident ids[N];
    for (int i = 0; i < N; i++) {
        memset(&ids[i], 0, sizeof ids[i]);
        ids[i].volume = 3;
        memcpy(ids[i].vuuid, vuuid, 16);
        fill_pattern(ids[i].oid, 16, 6100 + (uint64_t)i);
        fill_pattern(buf, 1u << 20, 6200 + (uint64_t)i);
        CHECK(put_cells_be(be, 0, &ids[i], &g, 5, buf, false) == 0);
    }
    /* garbage around the rotted ones, so that their segments are worth collecting */
    int expect = N;
    for (int i = VICTIMS; i < N; i++)
        if (i % 4 != 0) {
            CHECK(chunk_store_del(st, &ids[i], 5) == 0);
            expect--;
        }
    for (int v = 0; v < VICTIMS; v++) {
        uint64_t off = 0;
        CHECK(chunk_store_test_rec_offset(st, &ids[v], &off) == 0);
        flip_image_byte(img, off + (512u << 10)); /* inside the record's payload: its digest fails */
    }
    uint64_t damaged = 0;
    CHECK(chunk_store_test_gc(st, &damaged) == 0);
    CHECK(damaged == VICTIMS); /* the collector dropped them from the device index */

    for (int v = 0; v < VICTIMS; v++) {
        chunk_rd *rd = NULL;
        CHECK(chunk_rd_open(st, &ids[v], &rd) == TSDB_ERR_CORRUPT); /* damaged, not NOTFOUND */
        if (rd)
            chunk_rd_close(rd);
        CHECK(chunk_store_stat_chunk(st, 3, ids[v].oid, 0, NULL, NULL) == TSDB_ERR_CORRUPT);
        stat_ctx sc = {.want = ids[v], .status = -1};
        CHECK(chunk_store_list(st, 3, true, stat_cb, &sc) == 0);
        CHECK(sc.status == CHUNK_ST_DAMAGED);
        CHECK(chunk_be_store_has_chunk(be, 0, 3, ids[v].oid, 0) == 1);
    }
    CHECK(list_count(st, 3) == expect);
    /* the repair: a replace-put over the dropped record, then a clean scrub */
    fill_pattern(buf, 1u << 20, 6200);
    CHECK(put_cells_be(be, 0, &ids[0], &g, 5, buf, true) == 0);
    uint64_t bad = 9;
    CHECK(scrub_be_chunk(be, 0, &ids[0], &bad) == 0 && bad == 0);
    /* a delete of the other one removes it for good: the name goes, nothing is damaged and listed after it */
    CHECK(chunk_store_del(st, &ids[1], 5) == 0);
    CHECK(chunk_store_stat_chunk(st, 3, ids[1].oid, 0, NULL, NULL) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_store_del(st, &ids[1], 5) == TSDB_ERR_NOTFOUND);
    chunk_be_close(be);
    const char *paths[1] = {img};
    CHECK(chunk_be_open(&be, paths, 1, sid) == 0);
    st = chunk_be_store(be, 0);
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &ids[1], &rd) == TSDB_ERR_NOTFOUND);
    CHECK(scrub_be_chunk(be, 0, &ids[0], &bad) == 0 && bad == 0);
    chunk_be_close(be);
    free(buf);
    printf("  7a. a rotted chunk dropped by the collector: damaged (not deleted), repairable, deletable ok\n");
}


/* ---------------------------------------------------------------- 8. open: reads, catalog parts, bad headers */

static void small_ident(chunk_ident *id, int i)
{
    memset(id, 0, sizeof *id);
    id->volume = 3;
    id->pos = 0;
    fill_pattern(id->vuuid, 16, 71);
    fill_pattern(id->oid, 16, 4000 + (uint64_t)i);
}

static int put_small(chunk_store *st, int i)
{
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 4096, 4096) == 0);
    chunk_ident id;
    small_ident(&id, i);
    uint8_t data[4096];
    fill_pattern(data, sizeof data, 4100 + (uint64_t)i);
    return chunk_store_put(st, &id, &g, 5, data, NULL);
}

static chunk_store *new_small_store(const char *img, uint8_t sid[16], int n)
{
    CHECK(make_raw_file(img, 128ull << 20) == 0);
    char err[256];
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    for (int i = 0; st && i < n; i++)
        CHECK(put_small(st, i) == 0);
    return st;
}

static uint64_t reopen_reads(const char *img, const uint8_t sid[16], int expect_listed)
{
    chunk_store *st = NULL;
    uint64_t reads = 0;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    if (!st)
        return 0;
    CHECK(chunk_store_test_device_reads(st, &reads) == 0);
    CHECK(list_count(st, 3) == expect_listed);
    chunk_store_close(st);
    return reads;
}

/* A clean close saves the catalog, and the open then needs no chunk's header: the reads of an open do not grow with the
 * number of chunks (a header read is one random read, a few hours for a few million chunks on a disk). */
static void test_raw_open_reads(void)
{
    char img[PATH_MAX + 64];
    uint64_t reads[2];
    const int ns[2] = {200, 800};
    for (int k = 0; k < 2; k++) {
        snprintf(img, sizeof img, "%s/openreads%d_raw.img", S, k);
        uint8_t sid[16];
        chunk_store *st = new_small_store(img, sid, ns[k]);
        if (st)
            chunk_store_close(st);
        reads[k] = reopen_reads(img, sid, ns[k]);
        if (getenv("RAWDISK_VERBOSE"))
            printf("  open reads: %d chunks %llu\n", ns[k], (unsigned long long)reads[k]);
    }
    /* a few reads of the checkpoint and the catalog, not one per chunk (the old open: 600 more for 600 more chunks) */
    if (reads[1] > reads[0] + 50)
        fprintf(stderr, "open reads: %d chunks %llu, %d chunks %llu\n", ns[0], (unsigned long long)reads[0], ns[1],
                (unsigned long long)reads[1]);
    CHECK(reads[1] <= reads[0] + 50);
    printf("  8a. the open of a raw store reads no chunk header after a clean close (%llu device reads, 200 or 800 chunks) ok\n",
           (unsigned long long)reads[1]);
}

/* The catalog is saved in numbered parts, so that it is always saved; a save that is not whole, or a part gone, is
 * no catalog (the open then reads the headers and still lists every chunk); a catalog that shrank leaves no stale part. */
static void test_raw_catalog_parts(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/catparts_raw.img", S);
    uint8_t sid[16];
    chunk_raw_test_cat_part_entries(64);
    chunk_store *st = new_small_store(img, sid, 300);
    unsigned parts = 0;
    if (st) {
        CHECK(chunk_store_test_cat_parts(st, &parts) == 0 && parts == 0); /* only saved at close */
        chunk_store_close(st);
    }
    uint64_t with_cat = reopen_reads(img, sid, 300);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && chunk_store_test_cat_parts(st, &parts) == 0 && parts == 5); /* ceil(300 / 64) */
    /* every part present with its own checksum: dropping the middle one makes the open read all the headers */
    CHECK(st && chunk_store_test_cat_drop(st, 2) == 0);
    if (st)
        chunk_store_close(st);
    uint64_t no_cat = reopen_reads(img, sid, 300);
    CHECK(no_cat > with_cat + 250);
    /* the close after that open saved it whole again */
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && chunk_store_test_cat_parts(st, &parts) == 0 && parts == 5);
    /* a catalog that shrinks: no part of the longer one stays */
    for (int i = 50; st && i < 300; i++) {
        chunk_ident id;
        small_ident(&id, i);
        CHECK(chunk_store_del(st, &id, 5) == 0);
    }
    if (st)
        chunk_store_close(st);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && chunk_store_test_cat_parts(st, &parts) == 0 && parts == 1);
    CHECK(st && list_count(st, 3) == 50);
    if (st)
        chunk_store_close(st);
    chunk_raw_test_cat_part_entries(0);
    printf("  8b. the catalog is saved in parts (5 for 300 chunks, 1 after 250 deletes), a part gone is no catalog ok\n");
}

/* A store whose log has reached the put line (the one with the most chunks) saves its catalog all the same: the part
 * records go past the line, as a fence does. Before, the save was refused there without a word and every open of such a
 * store read the header of every chunk. The refusal for a put, and the fence and delete the full store keeps for
 * freeing space, stay. */
static void test_raw_full_catalog(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/fullcat_raw.img", S);
    uint8_t sid[16];
    chunk_store *st = new_small_store(img, sid, 0);
    CHECK(st != NULL);
    if (!st)
        return;
    int n = 0, rc = 0;
    while (n < 100000 && (rc = put_small(st, n)) == 0)
        n++;
    CHECK(rc != 0 && n > 5000); /* the put line was reached, not the loop's bound */
    chunk_store_close(st);
    uint64_t reads = 0;
    unsigned parts = 0;
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && chunk_store_test_device_reads(st, &reads) == 0);
    CHECK(st && chunk_store_test_cat_parts(st, &parts) == 0);
    if (reads > 500 || parts == 0)
        fprintf(stderr, "a full store (%d chunks) opened with %llu device reads and %u catalog parts after a clean "
                        "close\n", n, (unsigned long long)reads, parts);
    CHECK(reads <= 500 && parts >= 1);
    CHECK(st && list_count(st, 3) == n);
    chunk_ident id;
    small_ident(&id, 0);
    CHECK(st && chunk_store_del(st, &id, 5) == 0); /* what frees space still works */
    if (st)
        chunk_store_close(st);
    CHECK(reopen_reads(img, sid, n - 1) <= 500);
    printf("  8g. a store at its put line saves its catalog (%d chunks, %llu device reads at the open) ok\n", n,
           (unsigned long long)reads);
}

/* The child of the next test: opens the store under the sector-error shim (LD_PRELOAD, set by the parent) and says
 * what happened in its exit status. */
static int child_hdr_eio(const char *img, int n, int victim)
{
    chunk_store *st = NULL;
    int rc = chunk_store_open(img, NULL, &st);
    if (rc != 0 || !st)
        return 1;
    int got = list_count(st, 3);
    if (victim < 0) { /* open only: -victim chunks are expected to be left out */
        chunk_store_close(st);
        return got == n + victim ? 0 : 2;
    }
    int st_bits = got == n - 1 ? 0 : 2;
    chunk_ident id;
    small_ident(&id, victim);
    chunk_rd *rd = NULL;
    if (chunk_rd_open(st, &id, &rd) == 0) /* the bad sector is unreadable: this must not be a good chunk */
        st_bits |= 4;
    if (rd)
        chunk_rd_close(rd);
    /* it is an erasure the object's delete (a committed MK_GC) must be able to remove: not an I/O error for ever
     * (the leader stops at the first position that answers one and the object's other chunks stay) */
    if (chunk_store_del(st, &id, 5) != 0)
        st_bits |= 16;
    if (chunk_store_del(st, &id, 5) != TSDB_ERR_NOTFOUND)
        st_bits |= 32;
    /* the missing one is put again, over the sector that cannot be read */
    if (put_small(st, victim) != 0)
        st_bits |= 8;
    chunk_store_close(st);
    return st_bits;
}

static int run_child_hdr_eio(const char *self, const char *img, int n, int victim, uint64_t off, uint64_t len)
{
    const char *lib = getenv("SECTOREIO_LIB");
    char nbuf[16], vbuf[16], obuf[32], lbuf[32];
    snprintf(nbuf, sizeof nbuf, "%d", n);
    snprintf(vbuf, sizeof vbuf, "%d", victim);
    snprintf(obuf, sizeof obuf, "%llu", (unsigned long long)off);
    snprintf(lbuf, sizeof lbuf, "%llu", (unsigned long long)len);
    const char *base = strrchr(img, '/');
    pid_t pid = fork();
    if (pid == 0) {
        setenv("LD_PRELOAD", lib, 1);
        setenv("SECTOREIO_FILE", base ? base + 1 : img, 1);
        setenv("SECTOREIO_OFF", obuf, 1);
        setenv("SECTOREIO_LEN", lbuf, 1);
        execl(self, self, "--child-hdr-eio", img, nbuf, vbuf, (char *)NULL);
        _exit(127);
    }
    int status = 0;
    CHECK(pid > 0 && waitpid(pid, &status, 0) == pid);
    return WIFEXITED(status) ? WEXITSTATUS(status) : 128;
}

/* One unreadable sector under one chunk's header must not fail the open of the whole store: it is one damaged chunk.
 * The catalog is gone here (as after a crash, or on a store past what one record held), so the open reads every
 * header and meets the sector error. Before, the open failed with an I/O error at every start (the disk went DOWN
 * and was rebuilt for one sector). */
static void test_raw_open_header_eio(const char *self)
{
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    /* a sanitizer runtime must come first in the preload list, which an LD_PRELOAD shim here would break */
    (void)self;
    printf("  8c. (skipped: LD_PRELOAD shim under a sanitizer)\n");
    return;
#endif
    if (!getenv("SECTOREIO_LIB")) {
        printf("  8c. (skipped: no SECTOREIO_LIB)\n");
        return;
    }
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/hdreio_raw.img", S);
    uint8_t sid[16];
    const int n = 60, victim = 17;
    chunk_store *st = new_small_store(img, sid, n);
    uint64_t off = 0;
    chunk_ident id;
    small_ident(&id, victim);
    CHECK(st && chunk_store_test_rec_offset(st, &id, &off) == 0);
    CHECK(st && chunk_store_test_cat_drop(st, -1) == 0);
    if (st)
        chunk_store_close(st);
    int bits = run_child_hdr_eio(self, img, n, victim, off, 8192);
    if (bits != 0)
        fprintf(stderr, "child status %d (1: open failed, 2: not %d chunks listed, 4: the bad chunk opened, 8: put, 16: delete, 32: second delete)\n",
                bits, n - 1);
    CHECK(bits == 0);
    /* without the sector error, the store is whole again */
    CHECK(reopen_reads(img, sid, n) > 0);
    /* a drive that reads none of its headers is not "one chunk damaged" but a dead drive: the open fails (the disk is
     * DOWN, OUT, rebuilt elsewhere), at the first bound of unreadable headers and not after thousands of seeks */
    uint64_t lo = ~0ull, hi = 0;
    uint64_t offs[64];
    CHECK(n <= 64);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    for (int i = 0; st && i < n; i++) {
        chunk_ident ii;
        small_ident(&ii, i);
        uint64_t o = 0;
        CHECK(chunk_store_test_rec_offset(st, &ii, &o) == 0);
        offs[i] = o;
        if (o < lo)
            lo = o;
        if (o > hi)
            hi = o;
    }
    CHECK(st && chunk_store_test_cat_drop(st, -1) == 0);
    if (st)
        chunk_store_close(st);
    bits = run_child_hdr_eio(self, img, n, victim, lo, hi - lo + 4096);
    if (bits != 1)
        fprintf(stderr, "child status %d: every header unreadable must fail the open (1)\n", bits);
    CHECK(bits == 1);
    /* the bound itself: RAW_OPEN_IO_HDR_MAX (16) unreadable headers are chunks to refill, one more is a dead drive.
     * The sector errors cover the headers of the k first records only (a record's header is at its start). */
    for (int i = 1; i < n; i++)
        for (int j = i; j > 0 && offs[j] < offs[j - 1]; j--) {
            uint64_t t = offs[j];
            offs[j] = offs[j - 1];
            offs[j - 1] = t;
        }
    for (int k = 16; k <= 17; k++) {
        CHECK(chunk_store_open(img, sid, &st) == 0); /* the catalog was saved again by the child's close */
        CHECK(st && chunk_store_test_cat_drop(st, -1) == 0);
        if (st)
            chunk_store_close(st);
        bits = run_child_hdr_eio(self, img, n, -k, offs[0], offs[k] - offs[0]);
        if (bits != (k == 16 ? 0 : 1))
            fprintf(stderr, "%d unreadable headers: child status %d, want %d\n", k, bits, k == 16 ? 0 : 1);
        CHECK(bits == (k == 16 ? 0 : 1));
    }
    printf("  8c. one unreadable chunk header: the store opens, the chunk is left out and put again; all of them: the "
           "open fails ok\n");
}


/* A save of the catalog that a power cut stopped halfway leaves parts of two saves: the same number of parts and the
 * same total, but another nonce. That is no catalog (it would name a chunk that was deleted and lack one that came). */
static void test_raw_catalog_halfway(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/cathalf_raw.img", S);
    uint8_t sid[16];
    chunk_raw_test_cat_part_entries(64);
    chunk_store *st = new_small_store(img, sid, 300);
    if (st)
        chunk_store_close(st);
    uint64_t with_cat = reopen_reads(img, sid, 300);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    /* one chunk goes, one comes: still 300 in 5 parts; the save writes 2 parts of the 5 and stops */
    chunk_ident gone;
    small_ident(&gone, 299);
    CHECK(st && chunk_store_del(st, &gone, 5) == 0);
    CHECK(st && put_small(st, 1000) == 0);
    chunk_raw_test_cat_save_stop(2);
    if (st)
        chunk_store_close(st);
    chunk_raw_test_cat_save_stop(0);
    uint64_t reads = reopen_reads(img, sid, 300);
    if (reads <= with_cat + 250)
        fprintf(stderr, "parts of two saves were taken as a catalog: %llu device reads, %llu with a whole one\n",
                (unsigned long long)reads, (unsigned long long)with_cat);
    CHECK(reads > with_cat + 250);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    chunk_ident came;
    small_ident(&came, 1000);
    chunk_rd *rd = NULL;
    CHECK(st && chunk_rd_open(st, &came, &rd) == 0);
    if (rd)
        chunk_rd_close(rd);
    CHECK(st && chunk_rd_open(st, &gone, &rd) == TSDB_ERR_NOTFOUND);
    if (st)
        chunk_store_close(st);
    /* a save refused for room at its 4th part leaves none of its parts: they are no catalog, and the store is full */
    snprintf(img, sizeof img, "%s/catfull_raw.img", S);
    st = new_small_store(img, sid, 300);
    uint64_t before = st ? store_live(st) : 0;
    chunk_raw_test_cat_save_full(3);
    if (st)
        chunk_store_close(st);
    chunk_raw_test_cat_save_full(0);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    uint64_t after = st ? store_live(st) : UINT64_MAX;
    if (after != before)
        fprintf(stderr, "a catalog that was refused for room left %lld bytes on the device\n", (long long)(after - before));
    CHECK(after == before);
    if (st)
        chunk_store_close(st);
    chunk_raw_test_cat_part_entries(0);
    printf("  8d. a catalog save that stopped after 2 of 5 parts is no catalog: the open reads the headers ok\n");
}

/* A reader beside a put and a delete of one undamaged chunk: a read may find it or not, never CORRUPT (the catalog
 * names it a moment before or after the device index does; CORRUPT means a damage report and a repair for a good
 * chunk). The delete takes the catalog name out BEFORE the device chunk, or a reader sees the name without the chunk
 * and calls a deleted chunk damaged. A race: it finds a bug only when it hits the window (many rounds), never fails
 * on a correct store. */
struct race_arg {
    chunk_store *st;
    chunk_ident id;
    _Atomic int stop;
    _Atomic unsigned long corrupt_open, corrupt_stat, rounds;
};

static void *race_reader(void *a)
{
    struct race_arg *r = a;
    while (!atomic_load(&r->stop)) {
        chunk_rd *rd = NULL;
        int rc = chunk_rd_open(r->st, &r->id, &rd);
        if (rd)
            chunk_rd_close(rd);
        if (rc == TSDB_ERR_CORRUPT)
            atomic_fetch_add(&r->corrupt_open, 1);
        rc = chunk_store_stat_chunk(r->st, r->id.volume, r->id.oid, 0, NULL, NULL);
        if (rc == TSDB_ERR_CORRUPT)
            atomic_fetch_add(&r->corrupt_stat, 1);
    }
    return NULL;
}

static void test_raw_put_delete_race(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/race_raw.img", S);
    uint8_t sid[16];
    struct race_arg r;
    memset(&r, 0, sizeof r);
    r.st = new_small_store(img, sid, 1);
    CHECK(r.st != NULL);
    if (!r.st)
        return;
    small_ident(&r.id, 5);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 4096, 4096) == 0);
    uint8_t data[4096];
    fill_pattern(data, sizeof data, 1);
    pthread_t t[6];
    int started = 0;
    for (int i = 0; i < 6; i++)
        if (pthread_create(&t[i], NULL, race_reader, &r) == 0)
            started++;
    CHECK(started == 6);
    struct timespec t0, now;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    do {
        CHECK(chunk_store_put(r.st, &r.id, &g, 5, data, NULL) == 0);
        CHECK(chunk_store_del(r.st, &r.id, 5) == 0);
        atomic_fetch_add(&r.rounds, 1);
        clock_gettime(CLOCK_MONOTONIC, &now);
    } while ((now.tv_sec - t0.tv_sec) * 1000 + (now.tv_nsec - t0.tv_nsec) / 1000000 < 6000);
    atomic_store(&r.stop, 1);
    for (int i = 0; i < started; i++)
        pthread_join(t[i], NULL);
    if (r.corrupt_open || r.corrupt_stat)
        fprintf(stderr, "an undamaged chunk read as CORRUPT: %lu opens, %lu stats in %lu put+delete rounds\n",
                r.corrupt_open, r.corrupt_stat, (unsigned long)r.rounds);
    CHECK(r.corrupt_open == 0 && r.corrupt_stat == 0);
    chunk_store_close(r.st);
    printf("  8e. readers beside a put and delete of one good chunk never see it damaged (%lu rounds) ok\n",
           (unsigned long)r.rounds);
}

/* P1.3: concurrent raw puts, reads, deletes, and epoch raises under contention with st->mu dropped around raw I/O. */
struct raw_conc_ctx {
    chunk_store *st;
    chunk_geom g;
    uint8_t data[4096];
    _Atomic uint64_t cur_epoch;
    _Atomic int stop;
    _Atomic unsigned long puts_ok, dels_ok, reads_ok, fenced_ok, errors, corrupt, fence_violations;
};

struct raw_conc_warg {
    struct raw_conc_ctx *c;
    int tid;
};

static void *raw_conc_writer(void *arg)
{
    struct raw_conc_warg *wa = arg;
    struct raw_conc_ctx *c = wa->c;
    unsigned rng = (unsigned)(wa->tid * 977 + 13);
    while (!atomic_load_explicit(&c->stop, memory_order_acquire)) {
        rng = rng * 1103515245u + 12345u;
        /* Mix per-thread distinct chunks (0..15) and a shared hot chunk (slot 0) to stress both parallel & contended paths. */
        int slot = ((rng >> 16) & 3u) == 0 ? 0 : (1 + wa->tid * 4 + (int)((rng >> 18) & 3u));
        chunk_ident id;
        small_ident(&id, (uint64_t)(100 + slot));
        uint64_t ep = atomic_load_explicit(&c->cur_epoch, memory_order_acquire);
        int rc = chunk_store_put(c->st, &id, &c->g, ep, c->data, NULL);
        if (rc == 0) {
            atomic_fetch_add(&c->puts_ok, 1);
        } else if (rc == CHUNK_ERR_FENCED) {
            atomic_fetch_add(&c->fenced_ok, 1);
        } else {
            atomic_fetch_add(&c->errors, 1);
        }
        if (((rng >> 20) & 1u) != 0) {
            ep = atomic_load_explicit(&c->cur_epoch, memory_order_acquire);
            int drc = chunk_store_del(c->st, &id, ep);
            if (drc == 0)
                atomic_fetch_add(&c->dels_ok, 1);
            else if (drc == CHUNK_ERR_FENCED)
                atomic_fetch_add(&c->fenced_ok, 1);
            else if (drc != TSDB_ERR_NOTFOUND)
                atomic_fetch_add(&c->errors, 1);
        }
    }
    return NULL;
}

static void *raw_conc_reader(void *arg)
{
    struct raw_conc_ctx *c = arg;
    uint8_t buf[4096];
    unsigned slot = 0;
    while (!atomic_load_explicit(&c->stop, memory_order_acquire)) {
        chunk_ident id;
        small_ident(&id, (uint64_t)(100 + (slot % 17u)));
        slot++;
        chunk_rd *rd = NULL;
        int rc = chunk_rd_open(c->st, &id, &rd);
        if (rc == 0) {
            int rrc = chunk_rd_read(rd, 0, buf, sizeof buf);
            chunk_rd_close(rd);
            if (rrc == 0) {
                if (memcmp(buf, c->data, sizeof buf) != 0)
                    atomic_fetch_add(&c->corrupt, 1);
                else
                    atomic_fetch_add(&c->reads_ok, 1);
            } else if (rrc == TSDB_ERR_CORRUPT) {
                fprintf(stderr, "conc_io corrupt at rd_read slot=%u\n", (slot - 1) % 17u);
                atomic_fetch_add(&c->corrupt, 1);
            } else if (rrc != TSDB_ERR_NOTFOUND) {
                atomic_fetch_add(&c->errors, 1);
            }
        } else if (rc == TSDB_ERR_CORRUPT) {
            fprintf(stderr, "conc_io corrupt at rd_open slot=%u\n", (slot - 1) % 17u);
            atomic_fetch_add(&c->corrupt, 1);
        } else if (rc != TSDB_ERR_NOTFOUND) {
            atomic_fetch_add(&c->errors, 1);
        }
    }
    return NULL;
}

static void *raw_conc_stale_writer(void *arg)
{
    struct raw_conc_ctx *c = arg;
    uint64_t seq = 0;
    while (!atomic_load_explicit(&c->stop, memory_order_acquire)) {
        uint64_t cur = atomic_load_explicit(&c->cur_epoch, memory_order_acquire);
        if (cur <= 5) {
            usleep(1000);
            continue;
        }
        /* Attempt a put with an epoch strictly below cur_epoch: must ALWAYS be refused with CHUNK_ERR_FENCED. */
        chunk_ident id;
        small_ident(&id, 5000 + (seq++ & 31u));
        int rc = chunk_store_put(c->st, &id, &c->g, cur - 1, c->data, NULL);
        if (rc == CHUNK_ERR_FENCED)
            atomic_fetch_add(&c->fenced_ok, 1);
        else
            atomic_fetch_add(&c->fence_violations, 1);
    }
    return NULL;
}

static void test_raw_concurrent_io(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/conc_raw.img", S);
    uint8_t sid[16];
    struct raw_conc_ctx c;
    memset(&c, 0, sizeof c);
    c.st = new_small_store(img, sid, 1);
    CHECK(c.st != NULL);
    if (!c.st)
        return;
    CHECK(chunk_geom_make(&c.g, 1, 0, 4096, 4096) == 0);
    fill_pattern(c.data, sizeof c.data, 7);
    CHECK(chunk_store_raise(c.st, 3, 5) == 0);
    atomic_store(&c.cur_epoch, 5);

    pthread_t wthr[4], rthr[2], sthr;
    struct raw_conc_warg wargs[4];
    for (int i = 0; i < 4; i++) {
        wargs[i] = (struct raw_conc_warg){.c = &c, .tid = i};
        CHECK(pthread_create(&wthr[i], NULL, raw_conc_writer, &wargs[i]) == 0);
    }
    for (int i = 0; i < 2; i++)
        CHECK(pthread_create(&rthr[i], NULL, raw_conc_reader, &c) == 0);
    CHECK(pthread_create(&sthr, NULL, raw_conc_stale_writer, &c) == 0);

    /* Raise epoch periodically while concurrent puts/deletes/reads hammer the store. */
    for (uint64_t ep = 6; ep <= 15; ep++) {
        usleep(50000);
        CHECK(chunk_store_raise(c.st, 3, ep) == 0);
        atomic_store_explicit(&c.cur_epoch, ep, memory_order_release);
    }
    usleep(100000);
    atomic_store_explicit(&c.stop, 1, memory_order_release);
    for (int i = 0; i < 4; i++)
        pthread_join(wthr[i], NULL);
    for (int i = 0; i < 2; i++)
        pthread_join(rthr[i], NULL);
    pthread_join(sthr, NULL);

    if (c.errors || c.corrupt || c.fence_violations)
        fprintf(stderr, "conc_io diag: errors=%lu corrupt=%lu fence_violations=%lu\n",
                (unsigned long)c.errors, (unsigned long)c.corrupt, (unsigned long)c.fence_violations);
    CHECK(c.errors == 0 && c.corrupt == 0 && c.fence_violations == 0);
    CHECK(c.puts_ok > 50 && c.reads_ok > 50 && c.fenced_ok > 0);
    chunk_store_close(c.st);

    /* Reopen and verify catalog/index consistency & integrity of all surviving chunks. */
    chunk_store *re = NULL;
    CHECK(chunk_store_open(img, sid, &re) == 0 && re != NULL);
    if (re) {
        CHECK(chunk_store_epoch(re, 3) == 15);
        for (int s = 0; s < 17; s++) {
            chunk_ident id;
            small_ident(&id, (uint64_t)(100 + s));
            chunk_rd *rd = NULL;
            int rc = chunk_rd_open(re, &id, &rd);
            CHECK(rc == 0 || rc == TSDB_ERR_NOTFOUND);
            if (rc == 0) {
                uint64_t bad = 0;
                CHECK(chunk_rd_scrub(rd, &bad) == 0 && bad == 0);
                chunk_rd_close(rd);
            }
        }
        chunk_store_close(re);
    }
    printf("  8e3. concurrent raw puts/reads/deletes + epoch raises (puts=%lu dels=%lu reads=%lu fenced=%lu) ok\n",
           (unsigned long)c.puts_ok, (unsigned long)c.dels_ok, (unsigned long)c.reads_ok, (unsigned long)c.fenced_ok);
}

/* The same two windows, held open by a hook instead of waited for (the thread race above hits them once in thousands
 * of rounds, a planted bug there survived 6 s twice). (1) A delete between taking the name out of the catalog and
 * deleting the record: a read there finds the chunk, never CORRUPT. (2) A read that missed the device index, with a
 * put of the chunk landing before the catalog is asked: the catalog names it now, the index has it: NOTFOUND (it came
 * after the read), never CORRUPT. */
struct step_arg {
    chunk_store *st;
    chunk_ident id;
    chunk_geom g;
    const uint8_t *data;
    int calls, rd_rc, stat_rc;
    bool do_put;
};

static void step_probe(void *a)
{
    struct step_arg *x = a;
    x->calls++;
    if (x->do_put) {
        chunk_raw_test_step_hook(1, NULL, NULL); /* the put and the reads below must not come back here */
        if (chunk_store_put(x->st, &x->id, &x->g, 5, x->data, NULL) != 0)
            x->rd_rc = -1000;
        return;
    }
    chunk_rd *rd = NULL;
    x->rd_rc = chunk_rd_open(x->st, &x->id, &rd);
    if (rd)
        chunk_rd_close(rd);
    x->stat_rc = chunk_store_stat_chunk(x->st, x->id.volume, x->id.oid, 0, NULL, NULL);
}

/* calls counts the put, stat_rc the delete (a read of the test's own bookkeeping, not a result) */
static void aba_put(void *a)
{
    struct step_arg *x = a;
    chunk_raw_test_step_hook(1, NULL, NULL);
    if (chunk_store_put(x->st, &x->id, &x->g, 5, x->data, NULL) == 0)
        x->calls++;
}

static void aba_del(void *a)
{
    struct step_arg *x = a;
    chunk_raw_test_step_hook(2, NULL, NULL);
    if (chunk_store_del(x->st, &x->id, 5) == 0)
        x->stat_rc++;
}

static void rd_tail_drop(void *a)
{
    struct step_arg *x = a;
    chunk_raw_test_step_hook(3, NULL, NULL);
    x->calls++;
    x->stat_rc = chunk_store_test_cut_piece(x->st, &x->id, CHUNK_RAW_CUT_KEEP_NAME);
}

static void rd_tail_del(void *a)
{
    struct step_arg *x = a;
    chunk_raw_test_step_hook(3, NULL, NULL);
    x->calls++;
    x->stat_rc = chunk_store_del(x->st, &x->id, 5);
}

static void test_raw_step_windows(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/step_raw.img", S);
    uint8_t sid[16];
    struct step_arg x;
    memset(&x, 0, sizeof x);
    x.st = new_small_store(img, sid, 1);
    CHECK(x.st != NULL);
    if (!x.st)
        return;
    small_ident(&x.id, 5);
    CHECK(chunk_geom_make(&x.g, 1, 0, 4096, 4096) == 0);
    uint8_t data[4096];
    fill_pattern(data, sizeof data, 1);
    x.data = data;
    CHECK(chunk_store_put(x.st, &x.id, &x.g, 5, data, NULL) == 0);
    chunk_raw_test_step_hook(0, step_probe, &x);
    CHECK(chunk_store_del(x.st, &x.id, 5) == 0);
    chunk_raw_test_step_hook(0, NULL, NULL);
    CHECK(x.calls == 1);
    CHECK(x.rd_rc == 0 && x.stat_rc == 0); /* the name is gone, the chunk is still there: readable */

    memset(&x.calls, 0, sizeof x - offsetof(struct step_arg, calls));
    x.do_put = true;
    chunk_raw_test_step_hook(1, step_probe, &x);
    chunk_rd *rd = NULL;
    int rc = chunk_rd_open(x.st, &x.id, &rd); /* absent: the read misses, the hook puts it, the catalog then names it */
    if (rd)
        chunk_rd_close(rd);
    chunk_raw_test_step_hook(1, NULL, NULL);
    CHECK(x.calls == 1 && x.rd_rc == 0);
    if (rc != TSDB_ERR_NOTFOUND)
        fprintf(stderr, "a chunk put during the read answered %d, want NOTFOUND\n", rc);
    CHECK(rc == TSDB_ERR_NOTFOUND);

    /* (3) the put lands before the catalog is asked and a delete of that chunk after it: when the index is asked again
     * the name is gone from both, and the chunk was never damaged */
    struct step_arg y;
    memset(&y, 0, sizeof y);
    y.st = x.st;
    small_ident(&y.id, 6);
    y.g = x.g;
    y.data = data;
    chunk_raw_test_step_hook(1, aba_put, &y);
    chunk_raw_test_step_hook(2, aba_del, &y);
    rc = chunk_store_stat_chunk(y.st, y.id.volume, y.id.oid, 0, NULL, NULL);
    chunk_raw_test_step_hook(1, NULL, NULL);
    chunk_raw_test_step_hook(2, NULL, NULL);
    CHECK(y.calls == 1 && y.stat_rc == 1); /* both hooks ran once */
    if (rc != TSDB_ERR_NOTFOUND)
        fprintf(stderr, "a chunk put and deleted during the read answered %d, want NOTFOUND\n", rc);
    CHECK(rc == TSDB_ERR_NOTFOUND);

    /* (4) the chunk goes between a reader's header and its sums: the collector dropped it as damaged (CORRUPT, so that it
     * is reported and repaired), or it was deleted (NOTFOUND) */
    for (int del = 0; del < 2; del++) {
        struct step_arg z;
        memset(&z, 0, sizeof z);
        z.st = x.st;
        small_ident(&z.id, 7 + (uint64_t)del);
        CHECK(chunk_store_put(z.st, &z.id, &x.g, 5, data, NULL) == 0);
        chunk_raw_test_step_hook(3, del ? rd_tail_del : rd_tail_drop, &z);
        rd = NULL;
        rc = chunk_rd_open(z.st, &z.id, &rd);
        if (rd)
            chunk_rd_close(rd);
        chunk_raw_test_step_hook(3, NULL, NULL);
        CHECK(z.calls == 1 && z.stat_rc == 0);
        if (rc != (del ? TSDB_ERR_NOTFOUND : TSDB_ERR_CORRUPT))
            fprintf(stderr, "a chunk %s while it was opened answered %d\n", del ? "deleted" : "dropped", rc);
        CHECK(rc == (del ? TSDB_ERR_NOTFOUND : TSDB_ERR_CORRUPT));
    }
    chunk_store_close(x.st);
    printf("  8e2. a read between the steps of a delete, a put between a miss and the catalog, a put and delete after "
           "it: never CORRUPT ok\n");
}

/* Multi-piece chunks (bigger than one device record) whose piece 0 left the device index while the catalog kept the
 * name (what the collector's drop of a damaged chunk does): damaged, repairable by a replace-put, and a delete frees
 * every piece, the tail ones too. */
static void test_raw_multipiece_drop(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/mpdrop_raw.img", S);
    uint8_t sid[16];
    chunk_backend *be = open_one_raw(img, 64ull << 20, sid);
    CHECK(be != NULL);
    if (!be)
        return;
    chunk_store *st = chunk_be_store(be, 0);
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 1, 0, 262144, 2ull * pi.max_chunk_bytes + 262144) == 0);
    size_t clen = (size_t)chunk_pos_len(&g, 0);
    uint8_t *data = malloc(clen), *b1 = malloc(1u << 20);
    CHECK(data && b1);
    if (!data || !b1)
        return;
    fill_pattern(data, clen, 63);
    uint8_t vu[16];
    fill_pattern(vu, 16, 61);
    uint64_t used0 = store_live(st);
    chunk_ident id[2];
    for (int k = 0; k < 2; k++) {
        memset(&id[k], 0, sizeof id[k]);
        id[k].volume = 3;
        memcpy(id[k].vuuid, vu, 16);
        fill_pattern(id[k].oid, 16, 620 + (uint64_t)k);
        CHECK(put_cells_be(be, 0, &id[k], &g, 5, data, false) == 0);
        /* some small chunks on top, so the multi-piece ones are not the last things written */
        for (int i = 0; i < 6; i++)
            CHECK(put_one_mib(st, 3, vu, k * 10 + i, 5, b1) == 0);
    }
    for (int k = 0; k < 2; k++)
        for (int i = 0; i < 6; i++)
            CHECK(del_one_mib(st, 3, vu, k * 10 + i, 5) == 0);
    uint64_t full = store_live(st) - used0;
    for (int k = 0; k < 2; k++)
        CHECK(chunk_store_test_cut_piece(st, &id[k], CHUNK_RAW_CUT_KEEP_NAME) == 0); /* as the collector's drop */
    CHECK(chunk_store_stat_chunk(st, 3, id[1].oid, 0, NULL, NULL) == TSDB_ERR_CORRUPT);
    uint64_t bad = 9;
    CHECK(scrub_be_chunk(be, 0, &id[0], &bad) != 0 || bad != 0); /* damage is reported, never "clean" */
    CHECK(put_cells_be(be, 0, &id[0], &g, 5, data, true) == 0);   /* the repair: a replace-put of a named chunk */
    bad = 9;
    CHECK(scrub_be_chunk(be, 0, &id[0], &bad) == 0 && bad == 0);
    CHECK(chunk_store_del(st, &id[1], 5) == 0);
    CHECK(chunk_store_del(st, &id[0], 5) == 0);
    uint64_t left = store_live(st) - used0;
    if (left > 4096)
        fprintf(stderr, "after the deletes %llu bytes are still live (both chunks held %llu)\n",
                (unsigned long long)left, (unsigned long long)full);
    CHECK(full > 4ull * pi.max_chunk_bytes && left <= 4096);
    chunk_be_close(be);
    free(data);
    free(b1);
    printf("  8f. multi-piece chunks dropped as damaged: CORRUPT, replace-put repairs, a delete frees every piece ok\n");
}

/* ---------------------------------------------------------------- 9. format, blank devices */

/* A store that a process has open is not formatted under it, whatever --force says. */
static void test_raw_format_busy(void)
{
    char img[PATH_MAX + 64];
    snprintf(img, sizeof img, "%s/fmtbusy_raw.img", S);
    uint8_t sid[16];
    chunk_store *st = new_small_store(img, sid, 3);
    uint8_t sid2[16];
    char err[256] = "";
    int rc = chunk_store_init_raw(img, NULL, NULL, true, sid2, err, sizeof err);
    if (rc == 0)
        fprintf(stderr, "format --force of an open store succeeded\n");
    CHECK(rc != 0);
    CHECK(strstr(err, "open in another process") != NULL);
    if (st)
        chunk_store_close(st);
    CHECK(chunk_store_open(img, sid, &st) == 0);
    CHECK(st && list_count(st, 3) == 3);
    chunk_rd *rd = NULL;
    chunk_ident id;
    small_ident(&id, 1);
    CHECK(st && chunk_rd_open(st, &id, &rd) == 0);
    if (rd)
        chunk_rd_close(rd);
    if (st)
        chunk_store_close(st);
    /* closed: the forced format goes through */
    CHECK(chunk_store_init_raw(img, NULL, NULL, true, sid2, err, sizeof err) == 0);
    printf("  9a. disk init --raw --force on an image that a process has open is refused, the data is still there ok\n");
}

/* A device that was never ours is "not there" (run tsdb disk init); one that is ours with its superblocks damaged is
 * damaged. Before, a blank device read as corrupt, and a known disk that went blank stopped the whole server. */
static void test_raw_blank_device(void)
{
    char img[PATH_MAX + 64], buf[1024];
    size_t got = 0;
    snprintf(img, sizeof img, "%s/blank_raw.img", S);
    CHECK(make_raw_file(img, 8ull << 20) == 0);
    CHECK(chunk_raw_disk_text_read(img, buf, sizeof buf, &got) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_raw_meta_text_read(img, buf, sizeof buf, &got) == TSDB_ERR_NOTFOUND);
    /* a formatted one, both superblock copies damaged (the magic stays, the checksums do not hold) */
    uint8_t sid[16];
    char err[256];
    snprintf(img, sizeof img, "%s/blank2_raw.img", S);
    CHECK(make_raw_file(img, 8ull << 20) == 0);
    CHECK(chunk_store_init_raw(img, NULL, NULL, false, sid, err, sizeof err) == 0);
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(img, &pi, NULL, 0) == 0);
    flip_image_byte(img, 16);
    flip_image_byte(img, pi.device_size - pi.block_size + 16);
    CHECK(chunk_raw_disk_text_read(img, buf, sizeof buf, &got) == TSDB_ERR_CORRUPT);
    printf("  9b. a blank device is NOTFOUND (run tsdb disk init), one with both superblocks damaged is CORRUPT ok\n");
}

/* ---------------------------------------------------------------- 10. tsdbd start with a raw disk */

static pid_t spawn_one_raw(const char *secret, const char *state_dir, const char *nvme_dir, const char *raw,
                           int peer_port, const char *peer_adv, const char *portfile, const char *logpath)
{
    char follow[64], pport_s[16];
    th_follow_me(follow, sizeof follow);
    snprintf(pport_s, sizeof pport_s, "%d", peer_port);
    pid_t pid = fork();
    if (pid == 0) {
        int fd = open(logpath, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd >= 0) {
            dup2(fd, 1);
            dup2(fd, 2);
            close(fd);
        }
        const char *argv[] = {TSDBD_BIN, "--no-config", "--no-auth", "--cluster", "--role",
                              "compute,storage,coordinator", "--cluster-secret-file", secret,
                              "--state-dir", state_dir, "--dir", nvme_dir, "--disk", raw, "--allow-shared-device",
                              "--listen", "127.0.0.1", "--port", "0", "--port-file", portfile,
                              "--advertise", "127.0.0.1", "--peer-listen", "127.0.0.1", "--peer-port", pport_s,
                              "--peer-advertise", peer_adv, "--workers", "2", "--io", "epoll", follow, NULL};
        execv(TSDBD_BIN, (char *const *)argv);
        _exit(127);
    }
    return pid;
}

/* A child that holds a flock on `path` for `ms` (or for ever, ms 0: until killed) and says when it holds it. */
static pid_t hold_flock(const char *path, int op, int ms)
{
    int pfd[2];
    if (pipe(pfd) != 0) {
        CHECK(0);
        return -1;
    }
    pid_t pid = fork();
    if (pid < 0) {
        CHECK(0);
        close(pfd[0]);
        close(pfd[1]);
        return -1;
    }
    if (pid == 0) {
#ifdef __linux__
        prctl(PR_SET_PDEATHSIG, SIGKILL); /* a test killed by its watchdog leaves no holder (and no lock) behind */
        if (getppid() == 1)
            _exit(1);
#endif
        close(pfd[0]);
        int fd = open(path, O_RDONLY | O_CLOEXEC);
        if (fd < 0 || flock(fd, op) != 0)
            _exit(1);
        char c = 1;
        if (write(pfd[1], &c, 1) != 1)
            _exit(1);
        if (ms > 0)
            usleep((useconds_t)ms * 1000);
        else
            pause();
        _exit(0);
    }
    close(pfd[1]);
    char c = 0;
    CHECK(read(pfd[0], &c, 1) == 1);
    close(pfd[0]);
    return pid;
}

static bool log_has(const char *path, const char *needle)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return false;
    char line[2048];
    bool found = false;
    while (!found && fgets(line, sizeof line, f))
        found = strstr(line, needle) != NULL;
    fclose(f);
    return found;
}

/* tsdbd with one raw disk: udevd's short shared flock on a device it probes (a restart) must not make the start
 * refuse with "open elsewhere"; a lock that stays still does; and a known raw disk whose superblocks are damaged is that
 * store DOWN, the server serves (its other disks, its replicas and its vote) instead of refusing to start. */
static void test_raw_server_disks(void)
{
    char croot[512], secret[600], state[600], nvme[600], raw[600], lfile[600], pfile[768], paddr[64], cmd[4096], out[512];
    snprintf(croot, sizeof croot, "%s/srv", S);
    CHECK(mkdir(croot, 0755) == 0);
    snprintf(secret, sizeof secret, "%s/cluster.secret", croot);
    snprintf(cmd, sizeof cmd, "'%s' cluster secret '%s' 2>&1", CLI, secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    snprintf(state, sizeof state, "%s/state", croot);
    snprintf(nvme, sizeof nvme, "%s/nvme0", croot);
    snprintf(raw, sizeof raw, "%s/hdd0.raw", croot);
    snprintf(lfile, sizeof lfile, "%s/tsdbd.log", croot);
    CHECK(mkdir(state, 0755) == 0);
    disk_meta dm;
    char why[512];
    CHECK(disk_init2(nvme, DISK_CLASS_NVME, NULL, false, &dm, why, sizeof why) == 0);
    CHECK(make_raw_file(raw, 32ull << 20) == 0);
    CHECK(disk_init_raw(raw, DISK_CLASS_HDD, NULL, false, &dm, why, sizeof why) == 0);
    int pport = reserve_free_port();
    CHECK(pport > 0);
    snprintf(paddr, sizeof paddr, "127.0.0.1:%d", pport);
    int hung = 0;

    /* a. a first start records the disk as a known store of this server */
    th_portfile(pfile, sizeof pfile, state);
    pid_t pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    CHECK(pid > 0 && th_await(pfile, pid, 15000) > 0);
    snprintf(cmd, sizeof cmd, "'%s' cluster init %s --secret-file '%s' 2>&1", CLI, paddr, secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    bool bound = false; /* a bound disk is what the server remembers as a known store */
    for (int attempt = 0; attempt < 100 && !bound; attempt++) {
        disk_meta bm;
        bound = disk_load(raw, &bm) == 0 && bm.bound;
        if (!bound)
            usleep(100000);
    }
    CHECK(bound);
    (void)th_stop(pid, 15000, &hung);
    CHECK(!hung);

    /* b. a shared flock held for 400 ms while the server starts: it waits, then serves */
    pid_t holder = hold_flock(raw, LOCK_SH, 400);
    CHECK(holder > 0);
    th_portfile(pfile, sizeof pfile, state);
    pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    int port = pid > 0 ? th_await(pfile, pid, 15000) : -1;
    if (port <= 0)
        fprintf(stderr, "start beside a shared flock: %s", th_why);
    CHECK(port > 0);
    (void)th_stop(pid, 15000, &hung);
    CHECK(!hung);
    if (holder > 0)
        CHECK(waitpid(holder, NULL, 0) == holder);

    /* c. an exclusive flock that stays: the start is refused, after the bounded wait */
    holder = hold_flock(raw, LOCK_EX, 0);
    CHECK(holder > 0);
    th_portfile(pfile, sizeof pfile, state);
    pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    CHECK(pid > 0 && th_await(pfile, pid, 15000) == TH_EXITED);
    if (holder > 0) { /* never kill(-1): that is every process of the user */
        kill(holder, SIGKILL);
        CHECK(waitpid(holder, NULL, 0) == holder);
    }

    /* d. both superblock copies of the known disk damaged: it is DOWN, the server serves */
    chunk_raw_probe_info pi;
    CHECK(chunk_raw_probe(raw, &pi, NULL, 0) == 0);
    flip_image_byte(raw, 16);
    flip_image_byte(raw, pi.device_size - pi.block_size + 16);
    th_portfile(pfile, sizeof pfile, state);
    pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    port = pid > 0 ? th_await(pfile, pid, 15000) : -1;
    if (port <= 0)
        fprintf(stderr, "start with a damaged known raw disk: %s", th_why);
    CHECK(port > 0);
    CHECK(log_has(lfile, "cannot be read"));
    CHECK(log_has(lfile, "reporting DOWN"));
    (void)th_stop(pid, 15000, &hung);
    CHECK(!hung);
    printf("  10. tsdbd: a shared flock on the raw disk is waited out, a kept one refuses, a known disk with damaged "
           "superblocks is DOWN and the server serves ok\n");
}


/* tsdbd with a known raw disk that fails the way drives do. The image is shown to tsdbd as a block device (stat shim)
 * and: `eio`: every read fails; `enxio`: the open fails (a drive the kernel took offline keeps its node); `blank`: the
 * drive enumerates and reads zeros. In each the disk is DOWN and the server serves: its other disks, replicas and its
 * vote do not go with one HDD. `asblk`: no fault, the shim alone changes nothing. */
static void test_raw_server_drive_fault(const char *what, const char *shim)
{
    char croot[512], secret[600], state[600], nvme[600], raw[600], lfile[600], pfile[768], paddr[64], cmd[4096], out[512];
    snprintf(croot, sizeof croot, "%s/srv_%s", S, what);
    CHECK(mkdir(croot, 0755) == 0);
    snprintf(secret, sizeof secret, "%s/cluster.secret", croot);
    snprintf(cmd, sizeof cmd, "'%s' cluster secret '%s' 2>&1", CLI, secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    snprintf(state, sizeof state, "%s/state", croot);
    snprintf(nvme, sizeof nvme, "%s/nvme0", croot);
    snprintf(raw, sizeof raw, "%s/hdd0.raw", croot);
    snprintf(lfile, sizeof lfile, "%s/tsdbd.log", croot);
    CHECK(mkdir(state, 0755) == 0);
    disk_meta dm;
    char why[512];
    CHECK(disk_init2(nvme, DISK_CLASS_NVME, NULL, false, &dm, why, sizeof why) == 0);
    CHECK(make_raw_file(raw, 32ull << 20) == 0);
    CHECK(disk_init_raw(raw, DISK_CLASS_HDD, NULL, false, &dm, why, sizeof why) == 0);
    int pport = reserve_free_port();
    CHECK(pport > 0);
    snprintf(paddr, sizeof paddr, "127.0.0.1:%d", pport);
    int hung = 0;
    th_portfile(pfile, sizeof pfile, state);
    pid_t pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    CHECK(pid > 0 && th_await(pfile, pid, 15000) > 0);
    snprintf(cmd, sizeof cmd, "'%s' cluster init %s --secret-file '%s' 2>&1", CLI, paddr, secret);
    CHECK(run_cmd_capture(cmd, out, sizeof out) == 0);
    bool bound = false;
    for (int a = 0; a < 100 && !bound; a++) {
        disk_meta bm;
        bound = disk_load(raw, &bm) == 0 && bm.bound;
        if (!bound)
            usleep(100000);
    }
    CHECK(bound);
    (void)th_stop(pid, 15000, &hung);
    CHECK(!hung);

    setenv("SECTOREIO_BLK", "hdd0.raw", 1);
    if (!strcmp(what, "enxio")) {
        setenv("SECTOREIO_OPEN_FAIL", "hdd0.raw", 1);
    } else if (!strcmp(what, "eio")) {
        setenv("SECTOREIO_FILE", "hdd0.raw", 1);
        setenv("SECTOREIO_OFF", "0", 1);
        setenv("SECTOREIO_LEN", "1000000000", 1);
    } else if (!strcmp(what, "eacces")) {
        CHECK(chmod(raw, 0) == 0); /* what a wrong udev rule does: the service user may not open the device */
    } else if (!strcmp(what, "blank")) {
        int fd = open(raw, O_RDWR);
        CHECK(fd >= 0 && ftruncate(fd, 0) == 0 && ftruncate(fd, 32ll << 20) == 0);
        if (fd >= 0)
            close(fd);
    }
    setenv("LD_PRELOAD", shim, 1);
    th_portfile(pfile, sizeof pfile, state);
    pid = spawn_one_raw(secret, state, nvme, raw, pport, paddr, pfile, lfile);
    unsetenv("LD_PRELOAD");
    unsetenv("SECTOREIO_BLK");
    unsetenv("SECTOREIO_OPEN_FAIL");
    unsetenv("SECTOREIO_FILE");
    unsetenv("SECTOREIO_OFF");
    unsetenv("SECTOREIO_LEN");
    int port = pid > 0 ? th_await(pfile, pid, 15000) : -1;
    if (!strcmp(what, "eacces")) {
        /* a device the service may not open is the operator's to fix: the start is refused, the disk is not taken for
         * a dead one (which would rebuild its replicas elsewhere for a udev rule) */
        CHECK(port <= 0);
        CHECK(log_has(lfile, "cannot load DISK"));
        CHECK(!log_has(lfile, "reporting DOWN"));
        CHECK(chmod(raw, 0600) == 0);
        if (pid > 0)
            (void)th_stop(pid, 15000, &hung);
        return;
    }
    if (port <= 0)
        fprintf(stderr, "start with a known raw disk, fault %s: %s", what, th_why);
    CHECK(port > 0);
    if (strcmp(what, "asblk"))
        CHECK(log_has(lfile, "reporting DOWN"));
    if (port > 0 || pid > 0) {
        (void)th_stop(pid, 15000, &hung);
        CHECK(!hung);
    }
}

static void test_raw_server_drive_faults(void)
{
    const char *shim = getenv("SECTOREIO_LIB");
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    shim = NULL; /* a sanitizer runtime must come first in the preload list */
#endif
    if (!shim) {
        printf("  10b. (skipped: no SECTOREIO_LIB, or LD_PRELOAD shim under a sanitizer)\n");
        return;
    }
    test_raw_server_drive_fault("asblk", shim);
    test_raw_server_drive_fault("eio", shim);
    test_raw_server_drive_fault("enxio", shim);
    test_raw_server_drive_fault("blank", shim);
    if (geteuid() != 0) /* root opens a mode 0 file */
        test_raw_server_drive_fault("eacces", shim);
    printf("  10b. tsdbd: a known raw disk that reads EIO, cannot be opened (ENXIO) or went blank is DOWN, the server "
           "serves; one the service may not open (EACCES) refuses the start ok\n");
}

int main(int argc, char **argv)
{
    if (argc == 5 && !strcmp(argv[1], "--child-hdr-eio"))
        return child_hdr_eio(argv[2], atoi(argv[3]), atoi(argv[4]));
    const char *base = argc > 1 ? argv[1] : "/tmp";
    snprintf(S, sizeof S, "%s/tsdb-rawdisk-XXXXXX", base);
    if (!mkdtemp(S)) {
        perror("mkdtemp");
        return 1;
    }

    /* Locate build directory from argv[0]. */
    char self[PATH_MAX];
    if (!realpath(argv[0], self))
        snprintf(self, sizeof self, "%s", argv[0]);
    char *sl = strrchr(self, '/');
    if (sl) {
        size_t dl = (size_t)(sl - self);
        memcpy(BINDIR, self, dl);
        BINDIR[dl] = '\0';
    } else {
        snprintf(BINDIR, sizeof BINDIR, ".");
    }
    snprintf(CLI, sizeof CLI, "%s/tsdb", BINDIR);
    snprintf(TSDBD_BIN, sizeof TSDBD_BIN, "%s/tsdbd", BINDIR);

    printf("test_rawdisk\n");
    ONLY = argc > 2 ? argv[2] : NULL;
    if (want("meta"))
        test_disk_meta_and_cli();
    if (want("lifecycle"))
        test_chunk_store_raw_lifecycle();
    if (want("backend"))
        test_ec_backend_raw();
    if (want("cluster"))
        test_live_cluster_raw_disks();
    if (want("zoned"))
        test_hm_smr_zoned();
    if (want("repair"))
        test_raw_repair_put();
    if (want("multipiece"))
        test_raw_multipiece_full_rewrite();
    if (want("delhdr"))
        test_raw_delete_damaged_header();
    if (want("orphan"))
        test_raw_orphan_pieces();
    if (want("fullstore"))
        test_raw_full_store_fence();
    if (want("fence")) {
        test_raw_fence_copies();
        test_raw_fence_crash_image();
        test_raw_old_fence_refused();
        test_raw_refused_open_untouched();
        test_raw_open_nomem();
        test_raw_disk_write_keeps_damage();
        test_raw_fence_unsure_lasts();
        test_raw_fence_lost_volume();
        test_raw_fence_copy_eio();
        test_raw_fence_refused_raise_retried();
        test_raw_fence_new_volume_sure();
    }
    if (want("orphan"))
        test_raw_sweep_after_damage();
    if (want("delhdr"))
        test_raw_delete_multipiece_damaged_header();
    if (want("gcdrop"))
        test_raw_gc_drops_rotted();
    if (want("openreads"))
        test_raw_open_reads();
    if (want("catparts"))
        test_raw_catalog_parts();
    if (want("fullcat"))
        test_raw_full_catalog();
    if (want("hdreio"))
        test_raw_open_header_eio(self);
    if (want("cathalf"))
        test_raw_catalog_halfway();
    if (want("race"))
        test_raw_put_delete_race();
    if (want("conc"))
        test_raw_concurrent_io();
    if (want("steps"))
        test_raw_step_windows();
    if (want("mpdrop"))
        test_raw_multipiece_drop();
    if (want("fmtbusy"))
        test_raw_format_busy();
    if (want("blank"))
        test_raw_blank_device();
    if (want("srvdisks")) {
        test_raw_server_disks();
        test_raw_server_drive_faults();
    }

    char rmcmd[PATH_MAX + 32];
    snprintf(rmcmd, sizeof rmcmd, "rm -rf '%s'", S);
    if (failures == 0) {
        if (system(rmcmd) != 0) {}
    } else
        fprintf(stderr, "test_rawdisk: %d failure(s), scratch kept at %s\n", failures, S);

    if (failures == 0)
        printf("test_rawdisk: ok\n");
    return failures ? 1 : 0;
}

#endif /* TSDB_RAW_DISK && TSDB_EC */
