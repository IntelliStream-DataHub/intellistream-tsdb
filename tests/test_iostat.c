/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Unit tests for ZFS-inspired per-disk iostat telemetry (server/disks.[ch], server/creport.[ch]):
 *   1. Lock-free counter recording via store_id, chunk_slot, and volume binding + disks_iostat_snapshot().
 *   2. HBS_IOSTAT (section 15) binary encode/decode round-trip and malformed/truncated/bad-version rejection.
 *   3. Backward compatibility: unknown heartbeat sections are skipped cleanly by creport_sec_decode_into().
 *   4. HBS_IOSTAT text formatting for STATUS (parseable key=value line per disk).
 *   5. Prometheus /metrics collectors via creport_snap_take(): all 10 tsdb_disk_* families & labels.
 */
#define _GNU_SOURCE
#include "creport.h"
#include "disks.h"
#include "../src/disk.h"

#include <errno.h>
#include <inttypes.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int fails;

#define CHECK(cond, ...)                                                     \
    do {                                                                     \
        if (!(cond)) {                                                       \
            fprintf(stderr, "test_iostat FAIL (%s:%d): ", __FILE__, __LINE__); \
            fprintf(stderr, __VA_ARGS__);                                    \
            fputc('\n', stderr);                                             \
            fails++;                                                         \
        }                                                                    \
    } while (0)

static void test_wire_roundtrip_and_compat(void)
{
    struct hbs_iostat_row in[2];
    memset(in, 0, sizeof in);
    for (int i = 0; i < 16; i++) {
        in[0].store_id[i] = (uint8_t)(0x10 + i);
        in[1].store_id[i] = (uint8_t)(0xa0 + i);
    }
    in[0].read_ops = 123456;
    in[0].write_ops = 654321;
    in[0].sync_ops = 9999;
    in[0].read_bytes = 1ull << 32;
    in[0].write_bytes = 3ull << 31;
    in[0].read_wait_ns = 987654321ull;
    in[0].write_wait_ns = 123456789ull;
    in[0].sync_wait_ns = 55555555ull;
    in[0].active_reads = 4;
    in[0].active_writes = 7;
    in[0].queued_reads = 2;
    in[0].queued_writes = 11;

    in[1].read_ops = 42;
    in[1].write_ops = 100;
    in[1].sync_ops = 5;
    in[1].read_bytes = 4096;
    in[1].write_bytes = 65536;
    in[1].read_wait_ns = 250000;
    in[1].write_wait_ns = 800000;
    in[1].sync_wait_ns = 1200000;
    in[1].active_reads = 1;
    in[1].active_writes = 0;
    in[1].queued_reads = 0;
    in[1].queued_writes = 3;

    uint8_t buf[512];
    ssize_t n = disks_iostat_encode_rows(in, 2, buf, sizeof buf);
    CHECK(n == 4 + 2 * 96, "encoded len %zd, want %d", n, 4 + 2 * 96);

    struct hbs_iostat *dec = NULL;
    CHECK(disks_iostat_decode(buf, (size_t)n, &dec) == 0 && dec != NULL, "decode valid payload");
    if (dec) {
        CHECK(dec->ndisks == 2, "ndisks=%u, want 2", dec->ndisks);
        for (int k = 0; k < 2; k++) {
            CHECK(memcmp(dec->disks[k].store_id, in[k].store_id, 16) == 0, "store_id[%d] mismatch", k);
            CHECK(dec->disks[k].read_ops == in[k].read_ops, "read_ops[%d]", k);
            CHECK(dec->disks[k].write_ops == in[k].write_ops, "write_ops[%d]", k);
            CHECK(dec->disks[k].sync_ops == in[k].sync_ops, "sync_ops[%d]", k);
            CHECK(dec->disks[k].read_bytes == in[k].read_bytes, "read_bytes[%d]", k);
            CHECK(dec->disks[k].write_bytes == in[k].write_bytes, "write_bytes[%d]", k);
            CHECK(dec->disks[k].read_wait_ns == in[k].read_wait_ns, "read_wait_ns[%d]", k);
            CHECK(dec->disks[k].write_wait_ns == in[k].write_wait_ns, "write_wait_ns[%d]", k);
            CHECK(dec->disks[k].sync_wait_ns == in[k].sync_wait_ns, "sync_wait_ns[%d]", k);
            CHECK(dec->disks[k].active_reads == in[k].active_reads, "active_reads[%d]", k);
            CHECK(dec->disks[k].active_writes == in[k].active_writes, "active_writes[%d]", k);
            CHECK(dec->disks[k].queued_reads == in[k].queued_reads, "queued_reads[%d]", k);
            CHECK(dec->disks[k].queued_writes == in[k].queued_writes, "queued_writes[%d]", k);
        }
        free(dec);
    }

    /* Empty encoding returns 0; too-small buffer returns -1. */
    CHECK(disks_iostat_encode_rows(in, 0, buf, sizeof buf) == 0, "encode 0 rows");
    CHECK(disks_iostat_encode_rows(in, 2, buf, 10) == -1, "encode short buf");

    /* Malformed payloads rejected cleanly. */
    struct hbs_iostat *bad = NULL;
    CHECK(disks_iostat_decode(buf, 3, &bad) == -1 && bad == NULL, "reject short header");
    CHECK(disks_iostat_decode(buf, (size_t)n - 1, &bad) == -1 && bad == NULL, "reject truncated entry");
    uint8_t badver[256];
    memcpy(badver, buf, (size_t)n);
    badver[0] = 99;
    CHECK(disks_iostat_decode(badver, (size_t)n, &bad) == -1 && bad == NULL, "reject unknown version");
    memcpy(badver, buf, (size_t)n);
    badver[1] = 1;
    CHECK(disks_iostat_decode(badver, (size_t)n, &bad) == -1 && bad == NULL, "reject unknown flags");
    memcpy(badver, buf, (size_t)n);
    memset(badver + 4, 0, 16); /* zero store_id */
    CHECK(disks_iostat_decode(badver, (size_t)n, &bad) == -1 && bad == NULL, "reject zero store_id");

    /* Backward compatibility: when HBS_IOSTAT is NOT registered (older peer), creport skips section 15 cleanly (rc==1)
     * without counting a decode error. */
    creport_reset();
    struct creport_heard_secs hs;
    creport_heard_init(&hs);
    uint64_t errs0 = creport_sec_decode_errors();
    int sk = creport_sec_decode_into(&hs, HBS_IOSTAT, 7, buf, (size_t)n);
    CHECK(sk == 1, "unregistered HBS_IOSTAT should skip cleanly (rc=%d, want 1)", sk);
    CHECK(creport_sec_decode_errors() == errs0, "unregistered HBS_IOSTAT must not bump decode errors");

    /* Once registered, creport decodes HBS_IOSTAT and formats STATUS lines cleanly. */
    CHECK(disks_creport_register() == 0, "disks_creport_register");
    int ok = creport_sec_decode_into(&hs, HBS_IOSTAT, 7, buf, (size_t)n);
    CHECK(ok == 0, "registered HBS_IOSTAT decode failed (rc=%d)", ok);
    const struct hbs_iostat *got = creport_heard_get(&hs, HBS_IOSTAT);
    CHECK(got != NULL && got->ndisks == 2, "creport_heard_get(HBS_IOSTAT) missing");

    char fmt[1024];
    size_t flen = creport_heard_format(&hs, 7, fmt, sizeof fmt);
    CHECK(flen > 0, "creport_heard_format empty");
    CHECK(strstr(fmt, "iostat node=7 id=101112131415161718191a1b1c1d1e1f r=123456 w=654321 s=9999 ") != NULL,
          "formatted line 0 mismatch: %s", fmt);
    CHECK(strstr(fmt, "ar=4 aw=7 qr=2 qw=11\n") != NULL, "formatted depth 0 mismatch: %s", fmt);
    CHECK(strstr(fmt, "iostat node=7 id=a0a1a2a3a4a5a6a7a8a9aaabacadaeaf r=42 w=100 s=5 ") != NULL,
          "formatted line 1 mismatch: %s", fmt);

    creport_heard_clear(&hs);
    creport_reset();
    printf("  HBS_IOSTAT wire round-trip, malformed rejection, backward-compat skip, and STATUS format ok\n");
}

static const struct creport_snap_family *find_fam(const struct creport_snap *snap, const char *name)
{
    for (size_t i = 0; snap && i < snap->nfamilies; i++)
        if (strcmp(snap->families[i].name, name) == 0)
            return &snap->families[i];
    return NULL;
}

struct conc_arg {
    int tid;
    uint32_t iters;
    const uint8_t *sid_nvme0;
    const uint8_t *sid_nvme1;
};

static void *conc_worker(void *p)
{
    const struct conc_arg *a = p;
    for (uint32_t i = 0; i < a->iters; i++) {
        uint32_t v = (a->tid & 1) ? 5000u : 3u; /* vol 5000 exercises non-primary disk + high vol slot */
        int tok = disks_io_vol_depth_enter(v, DISK_IO_ACTIVE_WRITE);
        disks_io_vol_write(v, 512, 1000);
        disks_io_vol_sync(v, 2000);
        disks_io_vol_read_bytes(v, 256);
        disks_io_depth_leave(tok, DISK_IO_ACTIVE_WRITE);

        int ctok = disks_io_chunk_depth_enter(0, DISK_IO_ACTIVE_READ);
        disks_io_chunk_read(0, 1024, 3000);
        disks_io_depth_leave(ctok, DISK_IO_ACTIVE_READ);

        if ((i & 63u) == 0) {
            /* Concurrent rebind on a separate volume + concurrent snapshot reads (TSan stress). */
            disks_io_bind_vol(6000u + (uint32_t)a->tid, (i & 64u) ? a->sid_nvme1 : a->sid_nvme0);
            struct disk_iostat snap[4];
            (void)disks_iostat_snapshot(snap, 4);
        }
    }
    return NULL;
}

static void test_local_counters_and_metrics(const char *scratch)
{
    char root[512], sdir[600], d_nvme0[600], d_nvme1[600], d_hdd[600], err[256];
    snprintf(root, sizeof root, "%s/tsdb_iostat_XXXXXX", scratch);
    if (!mkdtemp(root)) {
        CHECK(0, "mkdtemp(%s): %s", root, strerror(errno));
        return;
    }
    snprintf(sdir, sizeof sdir, "%s/state", root);
    snprintf(d_nvme0, sizeof d_nvme0, "%s/nvme0", root);
    snprintf(d_nvme1, sizeof d_nvme1, "%s/nvme1", root);
    snprintf(d_hdd, sizeof d_hdd, "%s/hdd0", root);
    CHECK(mkdir(sdir, 0755) == 0 && mkdir(d_nvme0, 0755) == 0 && mkdir(d_nvme1, 0755) == 0 &&
              mkdir(d_hdd, 0755) == 0,
          "mkdir dirs");

    disk_meta mn0, mn1, mh;
    CHECK(disk_init(d_nvme0, DISK_CLASS_NVME, NULL, &mn0) == 0, "disk_init nvme0");
    CHECK(disk_init(d_nvme1, DISK_CLASS_NVME, NULL, &mn1) == 0, "disk_init nvme1");
    CHECK(disk_init(d_hdd, DISK_CLASS_HDD, NULL, &mh) == 0, "disk_init hdd");

    struct disk_spec specs[3];
    memset(specs, 0, sizeof specs);
    snprintf(specs[0].path, sizeof specs[0].path, "%s", d_nvme0);
    specs[0].stated_class = DISK_CLASS_NVME;
    snprintf(specs[1].path, sizeof specs[1].path, "%s", d_nvme1);
    specs[1].stated_class = DISK_CLASS_NVME;
    snprintf(specs[2].path, sizeof specs[2].path, "%s", d_hdd);
    specs[2].stated_class = DISK_CLASS_HDD;

    struct disks_cfg cfg = {
        .specs = specs,
        .nspecs = 3,
        .state_dir = sdir,
        .role = META_ROLE_BOTH,
        .allow_shared_device = 1,
    };
    creport_reset();
    CHECK(disks_prepare(&cfg, err, sizeof err) == 0, "disks_prepare: %s", err);
    CHECK(disks_start(err, sizeof err) == 0, "disks_start: %s", err);

    /* Assign chunk slots (hdd0 becomes chunk slot 0). */
    const char *cpaths[4];
    int cprefs[4], cclasses[4], nchunk = 0;
    bool cdraining[4];
    disks_chunk_layout_ex(cpaths, cprefs, cdraining, cclasses, 4, &nchunk);
    CHECK(nchunk == 1, "expected 1 chunk store (hdd0), got %d", nchunk);

    /* Bind volume 3 to primary nvme0 and volume 5000 to non-primary nvme1. */
    disks_io_bind_vol(3, mn0.store_id);
    disks_io_bind_vol(5000, mn1.store_id);
    disks_io_vol_write(3, 8192, 150000);
    disks_io_vol_write(3, 4096, 50000);
    disks_io_vol_sync(3, 420000);
    disks_io_vol_read_bytes(3, 16384); /* mmap young read: bytes only, never dilutes read_ops/read_wait */

    /* Non-primary fast disk attribution: volume 5000 must credit nvme1, not nvme0. */
    disks_io_vol_write(5000, 32768, 75000);
    disks_io_vol_sync(5000, 110000);

    /* Verify token-paired depth leave balances on the ORIGINAL disk even if the volume is rebound mid-I/O! */
    int tok_a = disks_io_vol_depth_enter(3, DISK_IO_ACTIVE_WRITE);
    int tok_b = disks_io_vol_depth_enter(3, DISK_IO_ACTIVE_WRITE);
    disks_io_bind_vol(3, mn1.store_id);
    disks_io_depth_leave(tok_a, DISK_IO_ACTIVE_WRITE); /* must decrement nvme0, NOT nvme1 */
    disks_io_bind_vol(3, mn0.store_id);

    int ctok0 = disks_io_chunk_depth_enter(0, DISK_IO_ACTIVE_READ);
    int ctok1 = disks_io_chunk_depth_enter(0, DISK_IO_ACTIVE_READ);
    int ctok2 = disks_io_chunk_depth_enter(0, DISK_IO_ACTIVE_READ);
    int qtok0 = disks_io_chunk_depth_enter(0, DISK_IO_QUEUED_WRITE);
    int qtok1 = disks_io_chunk_depth_enter(0, DISK_IO_QUEUED_WRITE);
    disks_io_chunk_write(0, 262144, 2500000);
    disks_io_chunk_sync(0, 6000000);
    disks_io_chunk_read(0, 131072, 1200000);

    struct disk_iostat snap[4];
    int ns = disks_iostat_snapshot(snap, 4);
    CHECK(ns == 3, "disks_iostat_snapshot returned %d, want 3", ns);

    int saw_n0 = 0, saw_n1 = 0, saw_hdd = 0;
    for (int i = 0; i < ns; i++) {
        if (memcmp(snap[i].store_id, mn0.store_id, 16) == 0) {
            saw_n0 = 1;
            CHECK(snap[i].read_ops == 0 && snap[i].read_bytes == 16384 && snap[i].read_wait_ns == 0, "nvme0 read");
            CHECK(snap[i].write_ops == 2 && snap[i].write_bytes == 12288 && snap[i].write_wait_ns == 200000, "nvme0 write");
            CHECK(snap[i].sync_ops == 1 && snap[i].sync_wait_ns == 420000, "nvme0 sync");
            CHECK(snap[i].active_writes == 1 && snap[i].active_reads == 0, "nvme0 depth=%u", snap[i].active_writes);
        } else if (memcmp(snap[i].store_id, mn1.store_id, 16) == 0) {
            saw_n1 = 1;
            CHECK(snap[i].write_ops == 1 && snap[i].write_bytes == 32768 && snap[i].write_wait_ns == 75000, "nvme1 write");
            CHECK(snap[i].sync_ops == 1 && snap[i].sync_wait_ns == 110000, "nvme1 sync");
            CHECK(snap[i].active_writes == 0 && snap[i].active_reads == 0, "nvme1 depth=%u", snap[i].active_writes);
        } else if (memcmp(snap[i].store_id, mh.store_id, 16) == 0) {
            saw_hdd = 1;
            CHECK(snap[i].read_ops == 1 && snap[i].read_bytes == 131072 && snap[i].read_wait_ns == 1200000, "hdd read");
            CHECK(snap[i].write_ops == 1 && snap[i].write_bytes == 262144 && snap[i].write_wait_ns == 2500000, "hdd write");
            CHECK(snap[i].sync_ops == 1 && snap[i].sync_wait_ns == 6000000, "hdd sync");
            CHECK(snap[i].active_reads == 3 && snap[i].queued_writes == 2, "hdd depth");
        }
    }
    CHECK(saw_n0 && saw_n1 && saw_hdd, "missing nvme0(%d) nvme1(%d) or hdd(%d) in snapshot", saw_n0, saw_n1, saw_hdd);

    /* Verify all 10 Prometheus metric families exported via creport_snap_take(). */
    struct creport_snap *cs = creport_snap_take();
    CHECK(cs != NULL, "creport_snap_take");
    static const char *const want_fams[] = {
        "tsdb_disk_read_ops_total",
        "tsdb_disk_write_ops_total",
        "tsdb_disk_sync_ops_total",
        "tsdb_disk_read_bytes_total",
        "tsdb_disk_write_bytes_total",
        "tsdb_disk_read_wait_seconds_total",
        "tsdb_disk_write_wait_seconds_total",
        "tsdb_disk_sync_wait_seconds_total",
        "tsdb_disk_io_active",
        "tsdb_disk_io_queued",
    };
    for (size_t fi = 0; fi < sizeof want_fams / sizeof want_fams[0]; fi++) {
        const struct creport_snap_family *f = find_fam(cs, want_fams[fi]);
        CHECK(f != NULL, "missing Prometheus family %s", want_fams[fi]);
        if (!f)
            continue;
        int is_depth = (fi >= 8);
        CHECK(f->nsamples == (size_t)(is_depth ? 6 : 3), "%s nsamples=%zu, want %d", want_fams[fi], f->nsamples,
              is_depth ? 6 : 3);
        if (strcmp(want_fams[fi], "tsdb_disk_write_wait_seconds_total") == 0 && f->nsamples == 3) {
            double total_s = f->samples[0].dval + f->samples[1].dval + f->samples[2].dval;
            CHECK(fabs(total_s - 0.002775) < 1e-9, "write_wait_seconds sum=%.9f, want 0.002775", total_s);
        }
    }
    creport_snap_free(cs);

    /* Release remaining depth tokens so all depths return to 0 before concurrent stress test. */
    disks_io_depth_leave(tok_b, DISK_IO_ACTIVE_WRITE);
    disks_io_depth_leave(ctok0, DISK_IO_ACTIVE_READ);
    disks_io_depth_leave(ctok1, DISK_IO_ACTIVE_READ);
    disks_io_depth_leave(ctok2, DISK_IO_ACTIVE_READ);
    disks_io_depth_leave(qtok0, DISK_IO_QUEUED_WRITE);
    disks_io_depth_leave(qtok1, DISK_IO_QUEUED_WRITE);

    /* Concurrent multi-threaded stress: 8 threads x 2000 iters (4 on nvme0, 4 on nvme1, all 8 on hdd0). */
    pthread_t th[8];
    struct conc_arg ca[8];
    const uint32_t iters = 2000;
    for (int t = 0; t < 8; t++) {
        ca[t] = (struct conc_arg){.tid = t, .iters = iters, .sid_nvme0 = mn0.store_id, .sid_nvme1 = mn1.store_id};
        CHECK(pthread_create(&th[t], NULL, conc_worker, &ca[t]) == 0, "pthread_create %d", t);
    }
    for (int t = 0; t < 8; t++)
        pthread_join(th[t], NULL);

    ns = disks_iostat_snapshot(snap, 4);
    CHECK(ns == 3, "post-conc snapshot %d", ns);
    for (int i = 0; i < ns; i++) {
        CHECK(snap[i].active_reads == 0 && snap[i].active_writes == 0 && snap[i].queued_reads == 0 &&
                  snap[i].queued_writes == 0,
              "post-conc leaked depth on disk %d (%u/%u/%u/%u)", i, snap[i].active_reads, snap[i].active_writes,
              snap[i].queued_reads, snap[i].queued_writes);
        if (memcmp(snap[i].store_id, mn0.store_id, 16) == 0) {
            CHECK(snap[i].write_ops == 2 + 4ull * iters, "conc nvme0 write_ops=%" PRIu64, snap[i].write_ops);
            CHECK(snap[i].sync_ops == 1 + 4ull * iters, "conc nvme0 sync_ops=%" PRIu64, snap[i].sync_ops);
            CHECK(snap[i].read_ops == 0 && snap[i].read_bytes == 16384 + 4ull * iters * 256ull, "conc nvme0 read_bytes");
        } else if (memcmp(snap[i].store_id, mn1.store_id, 16) == 0) {
            CHECK(snap[i].write_ops == 1 + 4ull * iters, "conc nvme1 write_ops=%" PRIu64, snap[i].write_ops);
            CHECK(snap[i].sync_ops == 1 + 4ull * iters, "conc nvme1 sync_ops=%" PRIu64, snap[i].sync_ops);
            CHECK(snap[i].read_ops == 0 && snap[i].read_bytes == 4ull * iters * 256ull, "conc nvme1 read_bytes");
        } else if (memcmp(snap[i].store_id, mh.store_id, 16) == 0) {
            CHECK(snap[i].read_ops == 1 + 8ull * iters, "conc hdd read_ops=%" PRIu64, snap[i].read_ops);
            CHECK(snap[i].read_bytes == 131072 + 8ull * iters * 1024ull, "conc hdd read_bytes");
        }
    }

    disks_stop();
    creport_reset();

    char cmd[700];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    if (system(cmd) != 0)
        fprintf(stderr, "test_iostat: warning: cleanup failed for %s\n", root);
    printf("  lock-free counter recording, multi-disk & >4096 vol routing, 8-thread concurrency, and 10 Prometheus families ok\n");
}

int main(int argc, char **argv)
{
    const char *scratch = argc > 1 ? argv[1] : "/tmp";
    printf("test_iostat:\n");
    test_wire_roundtrip_and_compat();
    test_local_counters_and_metrics(scratch);
    if (fails) {
        fprintf(stderr, "test_iostat: FAILED (%d failure(s))\n", fails);
        return 1;
    }
    printf("test_iostat: ok\n");
    return 0;
}
