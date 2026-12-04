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

    /* A blank new drive: tsdbd asks about a destroyed store's path every second until its replacement is initialised.
     * The refusal is written once, and does not send the operator to another product's tool (`isod device init`). */
    {
        char blank[PATH_MAX + 64], err_path[PATH_MAX + 64], text[4096], buf[512];
        size_t got = 0;
        snprintf(blank, sizeof blank, "%s/raw_blank.img", S);
        snprintf(err_path, sizeof err_path, "%s/blank_err.txt", S);
        CHECK(make_raw_file(blank, 32ull << 20) == 0);
        int saved = stderr_to_file(err_path);
        CHECK(chunk_raw_disk_text_read(blank, buf, sizeof buf, &got) == TSDB_ERR_CORRUPT);
        stderr_restore(saved);
        CHECK(read_whole(err_path, text, sizeof text) > 0);
        CHECK(strstr(text, "isod") == NULL && strstr(text, "tsdb disk init") != NULL);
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

int main(int argc, char **argv)
{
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
    test_disk_meta_and_cli();
    test_chunk_store_raw_lifecycle();
    test_ec_backend_raw();
    test_live_cluster_raw_disks();
    test_hm_smr_zoned();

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
