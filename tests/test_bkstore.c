/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for v0.11.0 P3 backup target store (src/bkstore.[ch]) and copy worker (server/bkcopy.[ch]).
 *
 * Cases:
 *   roundtrip     cut + bkcopy worker + bks_write_manifest + bks_verify (young parts, WAL, dicts,
 *                 meta.snap, wrong-cluster-UUID refusal, size-mismatch refusal, rate pacing, bk_release).
 *   ec_roundtrip  EC settled .ec parts decoded via chunk_source/chunk_read_range including degraded read
 *                 with 1 stripe store down, failure when >m stores down, and incremental object skip
 *                 (gated on TSDB_EC).
 *   incremental   backup 1 -> write & merge -> backup 2; confirms unchanged immutable keys skipped while
 *                 changed MANIFEST/FNO/WAL/parts copied with exact Cut 2 hashes (kills skipbyname).
 *   corrupt       flips 1 byte in TARGET, MANIFEST, meta.snap, v<N>.man, content-keyed .part, WAL, and
 *                 objects/<oid>.part, plus deletes 1 file & 1 object: bks_verify must fail every single
 *                 one (kills nosumcheck).
 *   delete_sweep  bks_list and bks_delete mark-and-sweep: deleting backup 1 keeps shared keys and backup 2
 *                 verifies; deleting backup 2 sweeps all remaining files and objects.
 *   big_file      a data file above 64 MiB is put, deduplicated, verified and swept (the streaming hash has no cap).
 *   delete_unopenable  bks_delete and bks_list with a backup directory that cannot be opened (symlink, mode 0):
 *                 an error, nothing swept.
 *   tmp_names     a write beside leftover `.tmp.w.<same pid>.<n>` names succeeds, and fresh processes pick different
 *                 name tags (temporary names are random per process).
 *   power         crashfs power-loss sweep (CRASHFS_TEAR=1) on target dir at every step of backup:
 *                 backup is complete iff MANIFEST exists and validates, and every complete backup passes
 *                 bks_verify (kills manifestfirst). Then the worker is killed at every step with the power on, the next
 *                 one finishes the backup from what it finds, and the power goes: the backup must be whole. Planted bugs:
 *                 TSDB_ONDISK_MUTANT=skip:SITE with the sites of src/bkstore.c (src/ondisk.h).
 *
 * --mutant NAME plants manifestfirst, nosumcheck, skipbyname, or stoplate; each must fail this test.
 */
#define _GNU_SOURCE
#include "internal.h"
#include "bkcut.h"
#include "bkstore.h"
#include "bkcopy.h"
#include "chunk.h"
#include "coldops.h"
#include "ecgc.h"
#include "eckeep.h"
#include "ecpart.h"
#include "ecswap.h"
#include "ppos.h"
#include "replica.h"
#include "replfile.h"
#include "settle.h"
#include "tier.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static char S[512];
static char SELF[PATH_MAX], SHIM[PATH_MAX + 32];
static const char *MUTANT;
static int fails;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #c);                                            \
            fails++;                                                                                                   \
        }                                                                                                              \
    } while (0)

#define DAY_MS 86400000LL
static int64_t T0 = 1700000000000LL;

static const uint8_t UUID_A[16] = {0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
                                   0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01};
static const uint8_t UUID_B[16] = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11,
                                   0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99};

static void sh(const char *fmt, ...)
{
    char cmd[PATH_MAX * 3];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    if (system(cmd) != 0) {
        fprintf(stderr, "command failed: %s\n", cmd);
        exit(2);
    }
}

static bool path_exists(const char *p)
{
    struct stat st;
    return lstat(p, &st) == 0;
}

static void opts_of(tsdb_options *o, int merges, size_t mem_kb)
{
    (void)mem_kb;
    tsdb_options_init(o);
    o->merge_threads = merges;
    o->granule_rows = 32;
    o->wal_sync_ms = 0;
    o->verify_checksums = true;
}

static int put_f64(eng *db, uint32_t sid, int64_t t0, int64_t step, size_t n, double base)
{
    uint32_t *sids = malloc(n * sizeof *sids);
    int64_t *ts = malloc(n * sizeof *ts);
    double *vs = malloc(n * sizeof *vs);
    if (!sids || !ts || !vs) {
        free(sids);
        free(ts);
        free(vs);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < n; i++) {
        sids[i] = sid;
        ts[i] = t0 + (int64_t)i * step;
        vs[i] = base + (double)i * 0.25;
    }
    int rc = eng_insert(db, TSDB_FLOAT64, sids, ts, vs, n);
    free(sids);
    free(ts);
    free(vs);
    return rc;
}

static int put_f64_noisy(eng *db, uint32_t sid, int64_t t0, int64_t step, size_t n, uint64_t seed)
{
    uint32_t *sids = malloc(n * sizeof *sids);
    int64_t *ts = malloc(n * sizeof *ts);
    double *vs = malloc(n * sizeof *vs);
    if (!sids || !ts || !vs) {
        free(sids);
        free(ts);
        free(vs);
        return TSDB_ERR_NOMEM;
    }
    uint64_t x = seed ? seed : 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < n; i++) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        sids[i] = sid;
        ts[i] = t0 + (int64_t)i * step + (int64_t)(x & 127);
        vs[i] = (double)(int64_t)(x & 0xffffffffULL) * 1e-3;
    }
    int rc = eng_insert(db, TSDB_FLOAT64, sids, ts, vs, n);
    free(sids);
    free(ts);
    free(vs);
    return rc;
}

/* Counts regular files recursively under `dir`. */
static size_t count_files_rec(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return 0;
    size_t cnt = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
            continue;
        char p[PATH_MAX + 300];
        if (snprintf(p, sizeof p, "%s/%s", dir, e->d_name) >= (int)sizeof p)
            continue;
        struct stat st;
        if (lstat(p, &st) != 0)
            continue;
        if (S_ISDIR(st.st_mode))
            cnt += count_files_rec(p);
        else if (S_ISREG(st.st_mode))
            cnt++;
    }
    closedir(d);
    return cnt;
}

/* Flips 1 bit at `off` in `path` (preserves exact file size). */
static int flip_byte(const char *path, uint64_t off)
{
    int fd = open(path, O_RDWR | O_CLOEXEC);
    if (fd < 0)
        return -1;
    uint8_t b = 0;
    if (pread(fd, &b, 1, (off_t)off) != 1) {
        close(fd);
        return -1;
    }
    b ^= 0x01;
    if (pwrite(fd, &b, 1, (off_t)off) != 1) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

struct done_cap {
    pthread_mutex_t mu;
    bool called;
    struct bkcopy_result res;
};

static void capture_done(void *ctx, const struct bkcopy_result *res)
{
    struct done_cap *c = ctx;
    pthread_mutex_lock(&c->mu);
    c->called = true;
    c->res = *res;
    pthread_mutex_unlock(&c->mu);
}

/* waits until the active job `jid` is past `bytes` and `ticks`; false when it ended first, or after 30 s */
static bool await_progress(struct bkcopy *bc, uint64_t jid, uint64_t bytes, uint64_t ticks, uint64_t *pb, uint64_t *pt)
{
    for (int i = 0; i < 30000; i++, usleep(1000)) {
        struct bkcopy_stats st = {0};
        bkcopy_stats(bc, &st);
        if (bkcopy_progress(bc, jid, pb, pt) != 0) {
            if (st.queued == 0 && st.active == 0)
                return false; /* neither queued nor active: it is over */
        } else if (*pt > ticks || *pb > bytes) {
            return true;
        }
    }
    return false;
}

/* ---- case 1: full round-trip + wrong UUID + size mismatch + pacing ---- */

static void case_roundtrip(void)
{
    char dir[1024], vdir[1200], tdir[1200];
    snprintf(dir, sizeof dir, "%s/rt", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    tsdb_options o;
    opts_of(&o, 0, 256);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    if (!db)
        return;

    uint32_t s0 = 0, s1 = 0;
    CHECK(eng_series(db, "cpu", TSDB_FLOAT64, &s0) == 0);
    CHECK(eng_series(db, "mem", TSDB_FLOAT64, &s1) == 0);
    /* Write across 2 days, flush 1st day into young .part, keep 2nd day partially in WAL. */
    CHECK(put_f64(db, s0, T0, 1000, 1200, 10.0) == 0);
    CHECK(put_f64(db, s1, T0 + DAY_MS, 1000, 1200, 20.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s0, T0 + 2 * DAY_MS, 1000, 15, 30.0) == 0);

    struct bk_cut_info ci = {0};
    ci.epoch = 3;
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    CHECK(ci.nparts >= 2 && ci.nsegs >= 1);
    CHECK(path_exists(ci.path));

    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st) {
        eng_close(db);
        return;
    }

    /* Wrong cluster UUID must be refused on both target_dir and target_dir/<uuid_hex>! */
    bks_store *bad = NULL;
    CHECK(bks_open(tdir, UUID_B, &bad) == TSDB_ERR_INVALID && bad == NULL);
    CHECK(bks_open(bks_root_path(st), UUID_B, &bad) == TSDB_ERR_INVALID && bad == NULL);

    /* Copy via bkcopy background worker with rate pacing (2 MiB/s). */
    struct bkcopy_cfg cfg = {.backup_mb_s = 2, .backup_max = 1, .unpaced = false};
    struct bkcopy *bc = NULL;
    CHECK(bkcopy_create(&cfg, &bc) == 0 && bc != NULL);

    struct done_cap cap = {.mu = PTHREAD_MUTEX_INITIALIZER};
    struct bkcopy_job job;
    memset(&job, 0, sizeof job);
    job.store = st;
    job.backup_id = 1;
    snprintf(job.vol_dir, sizeof job.vol_dir, "%s", vdir);
    snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci.path);
    job.done = capture_done;
    job.done_ctx = &cap;

    uint64_t jid = 0;
    CHECK(bkcopy_submit(bc, &job, &jid) == 0 && jid > 0);
    CHECK(bkcopy_wait(bc, jid) == 0);

    CHECK(cap.called);
    CHECK(cap.res.status == 0);
    CHECK(cap.res.volume == 0);
    CHECK(cap.res.stats.files_copied >= 5);
    CHECK(cap.res.stats.files_skipped == 0);
    /* bk_release must have cleaned up the cut directory automatically! */
    CHECK(!path_exists(ci.path));

    /* Write meta.snap and MANIFEST LAST. */
    const char meta_blob[] = "cluster-meta-snapshot-v3-payload-test";
    uint64_t msz = 0, mxxh = 0;
    CHECK(bks_put_meta_snap(st, 1, meta_blob, sizeof meta_blob - 1, &msz, &mxxh) == 0);

    struct bks_manifest man = {0};
    man.version = BKS_VERSION;
    man.flags = BKS_MF_HAS_META_SNAP;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = 1700000001000LL;
    man.format_version = FORMAT_VERSION;
    man.meta_snap_size = msz;
    man.meta_snap_xxh64 = mxxh;
    man.vols = &cap.res.vol_man;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);

    /* Offline verify with explicit UUID and with NULL UUID. */
    struct bks_verify_report vrep = {0};
    CHECK(bks_verify(tdir, UUID_A, 1, &vrep) == 0);
    CHECK(vrep.volumes == 1 && vrep.parts_checked >= 2 && vrep.files_checked >= 5 && vrep.bytes_checked > 0);
    CHECK(bks_verify(tdir, NULL, 1, &vrep) == 0);
    CHECK(bks_verify(tdir, UUID_B, 1, &vrep) != 0);

    /* Opening target_dir/<uuid_hex> directly with matching UUID must open in place, NOT nest <uuid>/<uuid>! */
    bks_store *st_direct = NULL;
    CHECK(bks_open(bks_root_path(st), UUID_A, &st_direct) == 0 && st_direct != NULL);
    if (st_direct) {
        CHECK(strcmp(bks_root_path(st_direct), bks_root_path(st)) == 0);
        char hex_a[33], nested[PATH_MAX + 64];
        bks_hex_encode(UUID_A, 16, hex_a);
        snprintf(nested, sizeof nested, "%s/%s", bks_root_path(st), hex_a);
        CHECK(!path_exists(nested));
        bks_close(st_direct);
    }

    /* Multi-cluster ambiguity: bks_verify(ambig_dir, NULL, ...) must refuse with TSDB_ERR_INVALID! */
    {
        char ambig[1200], sub_a[1300], sub_b[1300];
        char ha[33], hb[33];
        bks_hex_encode(UUID_A, 16, ha);
        bks_hex_encode(UUID_B, 16, hb);
        snprintf(ambig, sizeof ambig, "%s/ambig", dir);
        snprintf(sub_a, sizeof sub_a, "%s/%s", ambig, ha);
        snprintf(sub_b, sizeof sub_b, "%s/%s", ambig, hb);
        sh("rm -rf '%s' && mkdir -p '%s' '%s'", ambig, sub_a, sub_b);
        bks_store *sa = NULL, *sb = NULL;
        CHECK(bks_open(sub_a, UUID_A, &sa) == 0 && sa != NULL);
        CHECK(bks_open(sub_b, UUID_B, &sb) == 0 && sb != NULL);
        bks_close(sa);
        bks_close(sb);
        /* Move nested <uuid> dirs up to ambig/<uuid_a> and ambig/<uuid_b>. */
        char mv_a[1400], mv_b[1400];
        snprintf(mv_a, sizeof mv_a, "%s/%s", sub_a, ha);
        snprintf(mv_b, sizeof mv_b, "%s/%s", sub_b, hb);
        sh("mv '%s'/TARGET '%s'/ && mv '%s'/TARGET '%s'/", mv_a, sub_a, mv_b, sub_b);
        CHECK(bks_verify(ambig, NULL, 1, NULL) == TSDB_ERR_INVALID);
    }

    /* Size-mismatch AND same-size checksum corruption on an existing content key must fail in bks_put_file! */
    char dummy[1200];
    snprintf(dummy, sizeof dummy, "%s/dummy.bin", dir);
    int dfd = open(dummy, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(dfd >= 0);
    if (dfd >= 0) {
        CHECK(write(dfd, "hello-backup", 12) == 12);
        close(dfd);
        uint64_t dsz = 0, dxxh = 0;
        bool sk = false;
        CHECK(bks_put_file(st, dummy, false, 0, 0, &dsz, &dxxh, &sk, NULL, NULL) == 0 && !sk && dsz == 12);
        char rel[64], kpath[PATH_MAX + 128];
        CHECK(bks_file_relpath(dxxh, dsz, rel, sizeof rel) == 0);
        snprintf(kpath, sizeof kpath, "%s/%s", bks_root_path(st), rel);
        /* 1. Flip 1 byte (same size!) on target key -> dedup MUST detect corruption and fail CORRUPT! */
        CHECK(flip_byte(kpath, 2) == 0);
        CHECK(bks_put_file(st, dummy, false, 0, 0, &dsz, &dxxh, &sk, NULL, NULL) == TSDB_ERR_CORRUPT);
        CHECK(flip_byte(kpath, 2) == 0);
        CHECK(bks_put_file(st, dummy, false, 0, 0, &dsz, &dxxh, &sk, NULL, NULL) == 0 && sk);
        /* 2. Truncate target key file so its size no longer matches key's size. */
        CHECK(truncate(kpath, 5) == 0);
        CHECK(bks_put_file(st, dummy, false, 0, 0, &dsz, &dxxh, &sk, NULL, NULL) == TSDB_ERR_CORRUPT);
        unlink(kpath);
    }

    /* Corrupt young .part in a cut must fail bks_copy_cut immediately (never silently archive bit-rot!). */
    {
        struct bk_cut_info ci_rot = {0};
        CHECK(bk_cut(db, vdir, 99, &ci_rot) == 0);
        struct bk_cut_man cm_rot = {0};
        CHECK(bk_cut_man_read(ci_rot.path, &cm_rot) == 0);
        char rot_part[PATH_MAX + 144] = {0};
        for (size_t i = 0; i < cm_rot.nfiles; i++) {
            if (cm_rot.files[i].kind == BK_FILE_PART) {
                snprintf(rot_part, sizeof rot_part, "%s/%s", ci_rot.path, cm_rot.files[i].name);
                break;
            }
        }
        CHECK(rot_part[0] != '\0');
        /* Copy the cut so flipping a byte doesn't mutate the live volume's hard-linked .part! */
        char rot_cut[1200];
        snprintf(rot_cut, sizeof rot_cut, "%s/rot_cut", dir);
        sh("rm -rf '%s' && cp -r '%s' '%s'", rot_cut, ci_rot.path, rot_cut);
        for (size_t i = 0; i < cm_rot.nfiles; i++) {
            if (cm_rot.files[i].kind == BK_FILE_PART) {
                snprintf(rot_part, sizeof rot_part, "%s/%s", rot_cut, cm_rot.files[i].name);
                break;
            }
        }
        CHECK(flip_byte(rot_part, sizeof(part_header) + 4) == 0);
        CHECK(bks_copy_cut(st, 99, rot_cut, false, NULL, NULL, NULL, NULL, NULL, NULL) == TSDB_ERR_CORRUPT);
        bk_cut_man_free(&cm_rot);
        CHECK(bk_release(vdir, 99) == 0);
    }

    /* Verify pacing actually engaged when copying > burst at 1 MiB/s (write incompressible data > 150 KiB). */
    bkcopy_set_rate_mb_s(bc, 1);
    CHECK(put_f64_noisy(db, s0, T0 + 3 * DAY_MS, 200, 30000, 0x123456789abcdefULL) == 0);
    CHECK(eng_flush(db) == 0);
    struct bk_cut_info ci2 = {0};
    CHECK(bk_cut(db, vdir, 2, &ci2) == 0);
    CHECK(ci2.bytes > 128 * 1024);
    struct done_cap cap2 = {.mu = PTHREAD_MUTEX_INITIALIZER};
    memset(&job, 0, sizeof job);
    job.store = st;
    job.backup_id = 2;
    snprintf(job.vol_dir, sizeof job.vol_dir, "%s", vdir);
    snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci2.path);
    job.done = capture_done;
    job.done_ctx = &cap2;
    CHECK(bkcopy_submit(bc, &job, &jid) == 0);
    CHECK(bkcopy_wait(bc, jid) == 0);
    CHECK(cap2.res.status == 0);
    struct bkcopy_stats bcs = {0};
    bkcopy_stats(bc, &bcs);
    CHECK(bcs.jobs_done == 2 && bcs.jobs_failed == 0 && bcs.pace_wait_ns > 0);

    /* Verify bkcopy_cancel and bkcopy_destroy end a job that waits for its rate, and that its cut is released. */
    {
        /* about 4 s of copying at 1 MiB/s: the job is still at it when this thread gets to stop it */
        CHECK(put_f64_noisy(db, s0, T0 + 4 * DAY_MS, 200, 400000, 0xfedcba9876543210ULL) == 0);
        CHECK(eng_flush(db) == 0);
        char slow_tdir[1200];
        snprintf(slow_tdir, sizeof slow_tdir, "%s/slow_target", dir);
        bks_store *slow_st = NULL;
        CHECK(bks_open(slow_tdir, UUID_A, &slow_st) == 0 && slow_st != NULL);

        struct bk_cut_info ci_c1 = {0};
        CHECK(bk_cut(db, vdir, 201, &ci_c1) == 0);
        CHECK(ci_c1.bytes > 3 * 1024 * 1024);

        struct bkcopy_cfg scfg = {.backup_mb_s = 1, .backup_max = 1, .unpaced = false};
        struct bkcopy *sbc = NULL;
        CHECK(bkcopy_create(&scfg, &sbc) == 0 && sbc != NULL);

        struct done_cap ccap1 = {.mu = PTHREAD_MUTEX_INITIALIZER};
        memset(&job, 0, sizeof job);
        job.store = slow_st;
        job.backup_id = 201;
        snprintf(job.vol_dir, sizeof job.vol_dir, "%s", vdir);
        snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci_c1.path);
        job.done = capture_done;
        job.done_ctx = &ccap1;

        /* No check here is on a time: the copy syncs every file it writes, and how long that takes is the disk's
         * business (the suite beside other jobs on one disk: a stop took more than 900 ms, all of it syncs). That a job
         * told to stop does stop is counted instead: it begins no further wait for its rate. */
        uint64_t jid1 = 0;
        CHECK(bkcopy_submit(sbc, &job, &jid1) == 0);
        {
            /* live progress of the active job: what the worker reports to the Raft leader with its PIN */
            uint64_t pb = 0, pt = 0, pb2 = 0, pt2 = 0;
            CHECK(await_progress(sbc, jid1, 0, 0, &pb, &pt));
            CHECK(await_progress(sbc, jid1, pb, pt, &pb2, &pt2) && pt2 >= pt && pb2 >= pb);
            CHECK(bkcopy_progress(sbc, jid1 + 1000, &pb, &pt) == -1 && pb == 0 && pt == 0); /* not the active job */
        }
        struct bkcopy_stats at_wait = {0}, at_stop = {0}, at_end = {0};
        for (int i = 0; i < 30000 && at_wait.pace_waits == 0; i++) { /* the job waits for its rate */
            usleep(1000);
            bkcopy_stats(sbc, &at_wait);
        }
        CHECK(at_wait.pace_waits > 0);
        CHECK(bkcopy_cancel(sbc, jid1) == 0);
        bkcopy_stats(sbc, &at_stop);
        CHECK(bkcopy_wait(sbc, jid1) == 0);
        bkcopy_stats(sbc, &at_end);
        {
            uint64_t pb = 1, pt = 1;
            CHECK(bkcopy_progress(sbc, jid1, &pb, &pt) == -1 && pb == 0 && pt == 0); /* finished */
        }
        CHECK(ccap1.called && ccap1.res.status == TSDB_ERR_ABANDONED);
        CHECK(!path_exists(ci_c1.path));
        CHECK(at_end.pace_waits == at_stop.pace_waits); /* mutant stoplate */

        /* bkcopy_destroy during a job abandons it too (the same question, told_to_stop) and releases its cut. */
        struct bk_cut_info ci_c2 = {0};
        CHECK(bk_cut(db, vdir, 202, &ci_c2) == 0);
        struct done_cap ccap2 = {.mu = PTHREAD_MUTEX_INITIALIZER};
        memset(&job, 0, sizeof job);
        job.store = slow_st;
        job.backup_id = 202;
        snprintf(job.vol_dir, sizeof job.vol_dir, "%s", vdir);
        snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci_c2.path);
        job.done = capture_done;
        job.done_ctx = &ccap2;

        uint64_t jid2 = 0, pb = 0, pt = 0;
        CHECK(bkcopy_submit(sbc, &job, &jid2) == 0);
        CHECK(await_progress(sbc, jid2, 0, 0, &pb, &pt));
        bkcopy_destroy(sbc);
        CHECK(ccap2.called && ccap2.res.status == TSDB_ERR_ABANDONED);
        CHECK(!path_exists(ci_c2.path));

        bks_close(slow_st);
    }

    bkcopy_destroy(bc);
    bks_close(st);
    eng_close(db);
    printf("  roundtrip: cut + bkcopy + verify + UUID refusal + dedup/rot check + cancel + pacing OK\n");
}

/* ---- case 2: EC round-trip (degraded read with 1 store down + >m failure + dedup) ---- */

#ifdef TSDB_EC
#define EC_K 2u
#define EC_M 1u
#define EC_N (EC_K + EC_M)

typedef struct ec_fixture {
    char root[1024];
    char vdir[1200];
    char stores[EC_N][1200];
    uint8_t store_ids[EC_N][16];
} ec_fixture;

static void ec_fixture_init(ec_fixture *E, const char *tag)
{
    memset(E, 0, sizeof *E);
    snprintf(E->root, sizeof E->root, "%s/%s", S, tag);
    snprintf(E->vdir, sizeof E->vdir, "%s/v0", E->root);
    sh("rm -rf '%s' && mkdir -p '%s'", E->root, E->vdir);
    for (unsigned i = 0; i < EC_N; i++) {
        snprintf(E->stores[i], sizeof E->stores[i], "%s/s%u", E->root, i);
        CHECK(mkdir(E->stores[i], 0755) == 0);
        CHECK(chunk_store_init(E->stores[i], NULL, E->store_ids[i]) == 0);
    }
}

static int ec_fixture_open(const ec_fixture *E, tier **tp, eng **dbp)
{
    char spec[4 * PATH_MAX];
    snprintf(spec, sizeof spec, "k=%u,m=%u,cache_mb=16,dirs=%s:%s:%s,grace_s=%lld",
             EC_K, EC_M, E->stores[0], E->stores[1], E->stores[2], 30LL * 86400);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    atomic_store(&ecgc_test_manual, true);
    int rc = tier_open(E->vdir, NULL, tp);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    if (rc)
        return rc;
    ecsettle_tier_quiesce(*tp);
    atomic_store(&eckeep_test_pause, true);

    tsdb_options o;
    opts_of(&o, 0, 256);
    tier_want(*tp, 0);
    rc = eng_open(E->vdir, &o, dbp);
    tier_want(NULL, 0);
    if (rc) {
        tier_put(*tp);
        *tp = NULL;
    }
    return rc;
}

static int ec_settle_part_key(eng *db, tier *t, int64_t pkey, uint8_t oid_out[16])
{
    part *p = NULL;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        if ((pkey < 0 || db->parts[i]->partition == pkey) && !atomic_load(&db->parts[i]->ec)) {
            p = db->parts[i];
            part_ref(p);
            break;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (!p)
        return TSDB_ERR_NOTFOUND;

    chunk_geom g;
    CHECK(chunk_geom_derive(&g, EC_K, EC_M, p->map_len) == 0);
    ec_record r;
    memset(&r, 0, sizeof r);
    r.version = EC_RECORD_VERSION;
    r.class_check = EC_CLS_PASSED;
    chunk_random(r.oid, sizeof r.oid);
    r.key = p->partition;
    r.min_block = p->min_block;
    r.max_block = p->max_block;
    r.level = p->level;
    r.k = (uint16_t)g.k;
    r.m = (uint16_t)g.m;
    r.cell_bytes = g.cell;
    r.object_len = p->map_len;
    r.object_xxh64 = xxh64(p->map, p->map_len, 0);
    r.writer_epoch = 1;
    r.settle_ms = eng_now_ms(db);
    snprintf(r.source, sizeof r.source, "%s", p->name);
    r.nsums = chunk_sums_total(&g);
    r.sums = malloc(r.nsums * sizeof *r.sums);
    CHECK(r.sums != NULL);
    CHECK(chunk_be_see_epoch(tier_backend(t), db->tier_vol, 1) == 0);
    CHECK(chunk_be_put_object(tier_backend(t), db->tier_vol, tier_vuuid(db), r.oid, &g, 1, p->map, ~0u, r.sums) == 0);

    char tmp[96], ecname[96];
    CHECK(ec_index_write(db, p, &r, tmp) == 0);
    snprintf(ecname, sizeof ecname, "%.*s.ec", (int)(strlen(p->name) - 5), p->name);
    part *ecp = NULL;
    CHECK(part_open_ec(db, tmp, ecname, &ecp) == 0 && ecp != NULL);
    int rc = TSDB_ERR_IO;
    if (ecp) {
        CHECK(part_set_pending(ecp, tmp) == 0);
        part *srcs[1] = {p};
        part *outs[1] = {ecp};
        rc = ec_swap_commit(db, srcs, outs, 1);
        part_unref(ecp);
    }
    if (oid_out)
        memcpy(oid_out, r.oid, 16);
    part_unref(p);
    free(r.sums);
    return rc;
}

static void case_ec_roundtrip(void)
{
    ec_fixture E;
    ec_fixture_init(&E, "ec_rt");

    tier *t = NULL;
    eng *db = NULL;
    CHECK(ec_fixture_open(&E, &t, &db) == 0 && t != NULL && db != NULL);
    if (!db)
        return;

    uint32_t s0 = 0, s1 = 0;
    CHECK(eng_series(db, "ec_a", TSDB_FLOAT64, &s0) == 0);
    CHECK(eng_series(db, "ec_b", TSDB_FLOAT64, &s1) == 0);
    /* Write incompressible rows (> 128 KiB per part) so chunk_geom_derive uses full-width k'=2, m=1 (real RS decode!). */
    CHECK(put_f64_noisy(db, s0, 0 * DAY_MS + 1000, 100, 20000, 0x1111ULL) == 0);
    CHECK(put_f64_noisy(db, s0, 1 * DAY_MS + 1000, 100, 20000, 0x2222ULL) == 0);
    CHECK(eng_flush(db) == 0);

    uint8_t oid0[16], oid1[16];
    CHECK(ec_settle_part_key(db, t, -1, oid0) == 0);
    CHECK(ec_settle_part_key(db, t, -1, oid1) == 0);

    /* Add a young part + unflushed WAL tail too. */
    CHECK(put_f64(db, s1, 2 * DAY_MS + 1000, 1000, 80, 500.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s1, 2 * DAY_MS + 90000, 1000, 10, 600.0) == 0);

    /* Take cut 1 while tier is healthy, then close tier so we can reopen backend with 1 store DOWN (degraded!). */
    struct bk_cut_info ci1 = {0};
    CHECK(bk_cut(db, E.vdir, 1, &ci1) == 0);
    CHECK(ci1.nec == 2 && ci1.nparts >= 1);

    /* Close engine + tier so backend flock is released, then open a degraded chunk_backend with store 0 DOWN! */
    eng_close(db);
    tier_put(t);
    db = NULL;
    t = NULL;

    const char *deg_paths[EC_N] = {NULL, E.stores[1], E.stores[2]}; /* 1 store down == m -> degraded read! */
    chunk_backend *be_deg = NULL;
    CHECK(chunk_be_open(&be_deg, deg_paths, EC_N, NULL) == 0 && be_deg != NULL);

    char tdir[PATH_MAX];
    snprintf(tdir, sizeof tdir, "%s/target", E.root);
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);

    struct bkcopy_cfg cfg = {.unpaced = true};
    struct bkcopy *bc = NULL;
    CHECK(bkcopy_create(&cfg, &bc) == 0 && bc != NULL);

    struct done_cap cap1 = {.mu = PTHREAD_MUTEX_INITIALIZER};
    struct bkcopy_job job;
    memset(&job, 0, sizeof job);
    job.store = st;
    job.backup_id = 1;
    snprintf(job.vol_dir, sizeof job.vol_dir, "%s", E.vdir);
    snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci1.path);
    job.cluster_ec = false;
    job.has_chunk_ops = true;
    bkcopy_chunk_ops_backend(be_deg, &job.chunk_ops);
    job.done = capture_done;
    job.done_ctx = &cap1;

    uint64_t jid = 0;
    CHECK(bkcopy_submit(bc, &job, &jid) == 0);
    CHECK(bkcopy_wait(bc, jid) == 0);
    CHECK(cap1.called && cap1.res.status == 0);
    CHECK(cap1.res.stats.objects_copied == 2 && cap1.res.stats.objects_skipped == 0);
    CHECK(!path_exists(ci1.path));

    struct bks_manifest man = {0};
    man.version = BKS_VERSION;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = 1700000010000LL;
    man.format_version = FORMAT_VERSION;
    man.vols = &cap1.res.vol_man;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);

    struct bks_verify_report vrep = {0};
    CHECK(bks_verify(tdir, UUID_A, 1, &vrep) == 0);
    CHECK(vrep.objects_checked == 2 && vrep.parts_checked >= 1);

    /* Second backup with same .ec objects must SKIP decoding/copying both objects! */
    chunk_be_close(be_deg);
    CHECK(ec_fixture_open(&E, &t, &db) == 0);
    struct bk_cut_info ci2 = {0};
    CHECK(bk_cut(db, E.vdir, 2, &ci2) == 0);

    struct done_cap cap2 = {.mu = PTHREAD_MUTEX_INITIALIZER};
    memset(&job, 0, sizeof job);
    job.store = st;
    job.backup_id = 2;
    snprintf(job.vol_dir, sizeof job.vol_dir, "%s", E.vdir);
    snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci2.path);
    job.has_chunk_ops = true;
    bkcopy_chunk_ops_backend(tier_backend(t), &job.chunk_ops);
    job.done = capture_done;
    job.done_ctx = &cap2;
    CHECK(bkcopy_submit(bc, &job, &jid) == 0);
    CHECK(bkcopy_wait(bc, jid) == 0);
    CHECK(cap2.res.status == 0);
    CHECK(cap2.res.stats.objects_copied == 0 && cap2.res.stats.objects_skipped == 2);

    /* Now test >m (2 of 3) stores DOWN on a fresh target: MUST fail immediately, never skip silently! */
    struct bk_cut_info ci3 = {0};
    CHECK(bk_cut(db, E.vdir, 3, &ci3) == 0);
    eng_close(db);
    tier_put(t);

    const char *broken_paths[EC_N] = {NULL, NULL, E.stores[2]}; /* 2 stores down > m=1! */
    chunk_backend *be_broken = NULL;
    CHECK(chunk_be_open(&be_broken, broken_paths, EC_N, NULL) == 0 && be_broken != NULL);

    char tdir2[PATH_MAX];
    snprintf(tdir2, sizeof tdir2, "%s/target2", E.root);
    bks_store *st2 = NULL;
    CHECK(bks_open(tdir2, UUID_A, &st2) == 0 && st2 != NULL);

    struct done_cap cap3 = {.mu = PTHREAD_MUTEX_INITIALIZER};
    memset(&job, 0, sizeof job);
    job.store = st2;
    job.backup_id = 3;
    snprintf(job.vol_dir, sizeof job.vol_dir, "%s", E.vdir);
    snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci3.path);
    job.has_chunk_ops = true;
    bkcopy_chunk_ops_backend(be_broken, &job.chunk_ops);
    job.done = capture_done;
    job.done_ctx = &cap3;
    CHECK(bkcopy_submit(bc, &job, &jid) == 0);
    CHECK(bkcopy_wait(bc, jid) == 0);
    CHECK(cap3.res.status == TSDB_ERR_UNAVAILABLE || cap3.res.status == TSDB_ERR_CORRUPT);
    CHECK(cap3.res.err[0] != '\0');
    CHECK(!path_exists(ci3.path)); /* cut still released on error */

    bkcopy_destroy(bc);
    bks_close(st2);
    bks_close(st);
    chunk_be_close(be_broken);
    printf("  ec_roundtrip: degraded read (1 down) + dedup skip + >m fail-fast OK\n");
}
#else
static void case_ec_roundtrip(void) { printf("  ec_roundtrip: skipped (built without TSDB_EC)\n"); }
#endif

/* ---- case 3: incremental backup + merge (kills skipbyname) ---- */

static void case_incremental(void)
{
    char dir[1024], vdir[1200], tdir[1200];
    snprintf(dir, sizeof dir, "%s/inc", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    tsdb_options o;
    opts_of(&o, 0, 256);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    if (!db)
        return;

    uint32_t s0 = 0, s1 = 0;
    CHECK(eng_series(db, "a", TSDB_FLOAT64, &s0) == 0);
    CHECK(eng_series(db, "b", TSDB_FLOAT64, &s1) == 0);
    /* Day 0 stays immutable across backups; Day 1 will receive more data and be merged! */
    CHECK(put_f64(db, s0, T0, 1000, 300, 1.0) == 0);
    CHECK(put_f64(db, s1, T0 + DAY_MS, 1000, 200, 10.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s1, T0 + DAY_MS + 500000, 1000, 20, 20.0) == 0);

    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);

    /* Backup 1 */
    struct bk_cut_info ci1 = {0};
    CHECK(bk_cut(db, vdir, 1, &ci1) == 0);
    struct bks_cut_src cs1 = {.cut_dir = ci1.path};
    struct bks_copy_stats st1 = {0};
    CHECK(bks_backup_cuts(st, 1, &cs1, 1, "meta1", 5, NULL, NULL, &st1) == 0);
    CHECK(st1.files_copied >= 5 && st1.files_skipped == 0);
    CHECK(bk_release(vdir, 1) == 0);

    /* Write more data, add a new series, flush & optimize (merge Day 1 parts so MANIFEST/FNO/SERIES/WAL change!) */
    uint32_t s2 = 0;
    CHECK(eng_series(db, "c", TSDB_FLOAT64, &s2) == 0);
    CHECK(put_f64(db, s1, T0 + DAY_MS + 900000, 1000, 250, 30.0) == 0);
    CHECK(put_f64(db, s2, T0 + 2 * DAY_MS, 1000, 100, 40.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(eng_optimize(db) == 0);
    CHECK(put_f64(db, s2, T0 + 2 * DAY_MS + 500000, 1000, 12, 50.0) == 0);

    /* Backup 2 */
    struct bk_cut_info ci2 = {0};
    CHECK(bk_cut(db, vdir, 2, &ci2) == 0);
    struct bk_cut_man cm2 = {0};
    CHECK(bk_cut_man_read(ci2.path, &cm2) == 0);

    struct bks_cut_src cs2 = {.cut_dir = ci2.path};
    struct bks_copy_stats st2 = {0};
    CHECK(bks_backup_cuts(st, 2, &cs2, 1, "meta2", 5, NULL, NULL, &st2) == 0);

    /* Unchanged Day 0 .part + META must be skipped; changed MANIFEST/FNO/SERIES/WAL/new parts must be copied! */
    CHECK(st2.files_skipped >= 2);
    CHECK(st2.files_copied >= 4);

    /* Verify EVERY file in Backup 2's v0.man matches Cut 2's exact size and xxh64 (kills skipbyname!). */
    struct bks_vol_man vm1 = {0}, vm2 = {0};
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 0, NULL, NULL, &vm1, NULL, NULL) == 0);
    CHECK(bks_find_vol_man(tdir, UUID_A, 2, 0, NULL, NULL, &vm2, NULL, NULL) == 0);
    CHECK(vm2.nfiles == cm2.nfiles);

    bool manifest_changed = false, fno_changed = false, series_changed = false;
    for (size_t i = 0; i < cm2.nfiles; i++) {
        const struct bk_cut_file *cf = &cm2.files[i];
        const struct bks_file_entry *fe2 = NULL;
        for (size_t j = 0; j < vm2.nfiles; j++)
            if (strcmp(vm2.files[j].name, cf->name) == 0)
                fe2 = &vm2.files[j];
        CHECK(fe2 != NULL);
        if (fe2) {
            CHECK(fe2->size == cf->size);
            if (cf->flags & BK_FF_XXH64)
                CHECK(fe2->xxh64 == cf->xxh64);
            for (size_t k = 0; k < vm1.nfiles; k++) {
                if (strcmp(vm1.files[k].name, fe2->name) == 0 &&
                    (vm1.files[k].xxh64 != fe2->xxh64 || vm1.files[k].size != fe2->size)) {
                    if (strcmp(fe2->name, "MANIFEST") == 0)
                        manifest_changed = true;
                    if (strcmp(fe2->name, FNO_FILE) == 0)
                        fno_changed = true;
                    if (strcmp(fe2->name, "SERIES") == 0)
                        series_changed = true;
                }
            }
        }
    }
    CHECK(manifest_changed && fno_changed && series_changed);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
    CHECK(bks_verify(tdir, UUID_A, 2, NULL) == 0);

    bks_vol_man_free(&vm1);
    bks_vol_man_free(&vm2);
    bk_cut_man_free(&cm2);
    CHECK(bk_release(vdir, 2) == 0);
    bks_close(st);
    eng_close(db);
    printf("  incremental: copied=%" PRIu64 " skipped=%" PRIu64 " (MANIFEST/FNO/SERIES updated) OK\n",
           st2.files_copied, st2.files_skipped);
}

/* ---- case 4: single-byte corruption & missing file detection (kills nosumcheck) ---- */

static void check_flip_detected(const char *tdir, uint64_t bid, const char *path, uint64_t off, const char *label)
{
    CHECK(flip_byte(path, off) == 0);
    int rc = bks_verify(tdir, UUID_A, bid, NULL);
    if (rc == 0) {
        fprintf(stderr, "corrupt: bks_verify PASSED after flipping byte at off %" PRIu64 " in %s (%s)!\n",
                off, label, path);
        fails++;
    }
    CHECK(flip_byte(path, off) == 0);
    CHECK(bks_verify(tdir, UUID_A, bid, NULL) == 0);
}

static void case_corrupt(void)
{
    char dir[1024], vdir[1200], tdir[1200];
    snprintf(dir, sizeof dir, "%s/corrupt", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    tsdb_options o;
    opts_of(&o, 0, 256);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    if (!db)
        return;

    uint32_t s0 = 0;
    CHECK(eng_series(db, "x", TSDB_FLOAT64, &s0) == 0);
    CHECK(put_f64(db, s0, T0, 1000, 300, 1.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s0, T0 + DAY_MS, 1000, 20, 2.0) == 0);

    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    const char msnap[] = "metadata-snapshot-bytes-for-corruption-check";

#ifdef TSDB_EC
    /* Also include a settled .ec part in the corruption suite so objects/<oid>.part is tested too! */
    CHECK(bk_release(vdir, 1) == 0);
    eng_close(db);
    db = NULL;

    ec_fixture E;
    ec_fixture_init(&E, "corrupt_ec");
    tier *t = NULL;
    CHECK(ec_fixture_open(&E, &t, &db) == 0 && t != NULL && db != NULL);
    CHECK(eng_series(db, "x", TSDB_FLOAT64, &s0) == 0);
    CHECK(put_f64(db, s0, 0 * DAY_MS + 1000, 1000, 300, 1.0) == 0);
    CHECK(eng_flush(db) == 0);
    uint8_t oid0[16];
    CHECK(ec_settle_part_key(db, t, 0, oid0) == 0);
    CHECK(put_f64(db, s0, 1 * DAY_MS + 1000, 1000, 300, 2.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s0, 1 * DAY_MS + 900000, 1000, 20, 3.0) == 0);

    memset(&ci, 0, sizeof ci);
    CHECK(bk_cut(db, E.vdir, 1, &ci) == 0);
    struct bkcopy_chunk_ops cops;
    bkcopy_chunk_ops_backend(tier_backend(t), &cops);
    struct bkcopy_decode_ctx dctx = {.chunk_ops = &cops, .volume = 0};
    memcpy(dctx.vuuid, tier_vuuid(db), 16);
    struct bks_cut_src cs = {.cut_dir = ci.path, .decode_fn = bkcopy_decode_ec_cb, .decode_ctx = &dctx};
    CHECK(bks_backup_cuts(st, 1, &cs, 1, msnap, sizeof msnap - 1, NULL, NULL, NULL) == 0);
    CHECK(bk_release(E.vdir, 1) == 0);
#else
    struct bks_cut_src cs = {.cut_dir = ci.path};
    CHECK(bks_backup_cuts(st, 1, &cs, 1, msnap, sizeof msnap - 1, NULL, NULL, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);
#endif

    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);

    struct bks_vol_man vm = {0};
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 0, NULL, NULL, &vm, NULL, NULL) == 0);

    char p[PATH_MAX + 128];
    /* 1. TARGET: flip 1 byte in checksum hex (format remains valid hex -> only checksum catches it!). */
    snprintf(p, sizeof p, "%s/TARGET", bks_root_path(st));
    /* TARGET is 84 bytes, checksum hex is bytes [67..82]. Change byte 67 between '0'..'9' / 'a'..'f'. */
    {
        int fd = open(p, O_RDWR);
        CHECK(fd >= 0);
        char orig = 0, alt = 0;
        CHECK(pread(fd, &orig, 1, 67) == 1);
        alt = (orig == '0') ? '1' : '0';
        CHECK(pwrite(fd, &alt, 1, 67) == 1);
        close(fd);
        CHECK(bks_verify(tdir, UUID_A, 1, NULL) != 0);
        fd = open(p, O_RDWR);
        CHECK(pwrite(fd, &orig, 1, 67) == 1);
        close(fd);
        CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
    }

    /* 2. backups/1/MANIFEST: flip 1 byte in trailing checksum. */
    snprintf(p, sizeof p, "%s/backups/1/MANIFEST", bks_root_path(st));
    struct stat mst;
    CHECK(stat(p, &mst) == 0 && mst.st_size > 16);
    check_flip_detected(tdir, 1, p, (uint64_t)mst.st_size - 2, "MANIFEST");

    /* 3. backups/1/meta.snap: flip 1 byte. */
    struct bks_manifest bm;
    CHECK(bks_read_manifest(tdir, UUID_A, 1, &bm) == 0);
    char nm[BKS_VOL_MAN_NAME_MAX + BKS_META_SNAP_NAME_MAX];
    CHECK(bks_meta_snap_name(bm.meta_snap_xxh64, nm, sizeof nm) == 0);
    snprintf(p, sizeof p, "%s/backups/1/%s", bks_root_path(st), nm);
    check_flip_detected(tdir, 1, p, 4, "meta.snap");

    /* 4. backups/1/v0.man: flip 1 byte in trailing checksum. */
    CHECK(bm.nvols >= 1 && bm.vols[0].volume == 0);
    CHECK(bks_vol_man_name(0, bm.vols[0].man_xxh64, nm, sizeof nm) == 0);
    bks_manifest_free(&bm);
    snprintf(p, sizeof p, "%s/backups/1/%s", bks_root_path(st), nm);
    struct stat vst;
    CHECK(stat(p, &vst) == 0 && vst.st_size > 16);
    check_flip_detected(tdir, 1, p, (uint64_t)vst.st_size - 2, "v0.man");

    /* 5. Content-keyed .part file: flip 1 byte inside granule data! */
    char part_path[PATH_MAX + 128] = {0}, wal_path[PATH_MAX + 128] = {0};
    for (size_t i = 0; i < vm.nfiles; i++) {
        char rel[64];
        CHECK(bks_file_relpath(vm.files[i].xxh64, vm.files[i].size, rel, sizeof rel) == 0);
        if (vm.files[i].kind == BK_FILE_PART && !part_path[0])
            snprintf(part_path, sizeof part_path, "%s/%s", bks_root_path(st), rel);
        if (vm.files[i].kind == BK_FILE_WAL && !wal_path[0])
            snprintf(wal_path, sizeof wal_path, "%s/%s", bks_root_path(st), rel);
    }
    CHECK(part_path[0] != '\0' && wal_path[0] != '\0');
    check_flip_detected(tdir, 1, part_path, sizeof(part_header) + 4, "content-keyed .part");

    /* 6. Content-keyed WAL file: flip 1 byte. */
    check_flip_detected(tdir, 1, wal_path, 8, "content-keyed WAL");

#ifdef TSDB_EC
    /* 7. objects/<oid>.part: flip 1 byte inside granule data! */
    CHECK(vm.nobjs == 1);
    char orel[64], opath[PATH_MAX + 128];
    CHECK(bks_obj_relpath(vm.objs[0].oid, orel, sizeof orel) == 0);
    snprintf(opath, sizeof opath, "%s/%s", bks_root_path(st), orel);
    check_flip_detected(tdir, 1, opath, sizeof(part_header) + 4, "objects/<oid>.part");

    /* 8. Delete objects/<oid>.part -> bks_verify MUST fail! */
    char opath_bak[PATH_MAX + 144];
    snprintf(opath_bak, sizeof opath_bak, "%s.bak", opath);
    CHECK(rename(opath, opath_bak) == 0);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) != 0);
    CHECK(rename(opath_bak, opath) == 0);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
#endif

    /* 9. Delete 1 content-keyed file -> bks_verify MUST fail! */
    CHECK(unlink(wal_path) == 0);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) != 0);

    bks_vol_man_free(&vm);
    bks_close(st);
    eng_close(db);
#ifdef TSDB_EC
    tier_put(t);
#endif
    printf("  corrupt: flipped byte in every file kind + missing file detection OK\n");
}

/* ---- case 5: bks_list and bks_delete mark-and-sweep ---- */

static void case_delete_sweep(void)
{
    char dir[1024], vdir[1200], tdir[1200];
    snprintf(dir, sizeof dir, "%s/delsweep", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    eng *db = NULL;
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);

#ifdef TSDB_EC
    ec_fixture E;
    ec_fixture_init(&E, "delsweep_ec");
    tier *t = NULL;
    CHECK(ec_fixture_open(&E, &t, &db) == 0 && t != NULL && db != NULL);
    const char *use_vdir = E.vdir;
#else
    tsdb_options o;
    opts_of(&o, 0, 256);
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    const char *use_vdir = vdir;
#endif

    uint32_t s0 = 0;
    CHECK(eng_series(db, "k", TSDB_FLOAT64, &s0) == 0);
    CHECK(put_f64(db, s0, 0 * DAY_MS + 1000, 1000, 300, 1.0) == 0);
    CHECK(put_f64(db, s0, 1 * DAY_MS + 1000, 1000, 300, 2.0) == 0);
    CHECK(eng_flush(db) == 0);
#ifdef TSDB_EC
    uint8_t oid0[16], oid1[16];
    CHECK(ec_settle_part_key(db, t, -1, oid0) == 0);
    CHECK(ec_settle_part_key(db, t, -1, oid1) == 0);
#endif
    CHECK(put_f64(db, s0, 2 * DAY_MS + 1000, 1000, 100, 3.0) == 0);
    CHECK(eng_flush(db) == 0);

    /* Backup 1 */
    struct bk_cut_info ci1 = {0};
    CHECK(bk_cut(db, use_vdir, 1, &ci1) == 0);
#ifdef TSDB_EC
    struct bkcopy_chunk_ops cops;
    bkcopy_chunk_ops_backend(tier_backend(t), &cops);
    struct bkcopy_decode_ctx dctx = {.chunk_ops = &cops, .volume = 0};
    memcpy(dctx.vuuid, tier_vuuid(db), 16);
    struct bks_cut_src cs1 = {.cut_dir = ci1.path, .decode_fn = bkcopy_decode_ec_cb, .decode_ctx = &dctx};
#else
    struct bks_cut_src cs1 = {.cut_dir = ci1.path};
#endif
    CHECK(bks_backup_cuts(st, 1, &cs1, 1, "m1", 2, NULL, NULL, NULL) == 0);
    CHECK(bk_release(use_vdir, 1) == 0);

    /* Drop Day 0 and add Day 3 -> Backup 2 shares Day 1 & Day 2, drops Day 0 (backup-1-only)! */
    CHECK(eng_drop_before(db, 1 * DAY_MS) == 0);
    CHECK(put_f64(db, s0, 3 * DAY_MS + 1000, 1000, 100, 4.0) == 0);
    CHECK(eng_flush(db) == 0);

    struct bk_cut_info ci2 = {0};
    CHECK(bk_cut(db, use_vdir, 2, &ci2) == 0);
#ifdef TSDB_EC
    struct bks_cut_src cs2 = {.cut_dir = ci2.path, .decode_fn = bkcopy_decode_ec_cb, .decode_ctx = &dctx};
#else
    struct bks_cut_src cs2 = {.cut_dir = ci2.path};
#endif
    CHECK(bks_backup_cuts(st, 2, &cs2, 1, "m2", 2, NULL, NULL, NULL) == 0);
    CHECK(bk_release(use_vdir, 2) == 0);

    struct bks_backup_info *list = NULL;
    size_t nlist = 0;
    CHECK(bks_list(tdir, UUID_A, &list, &nlist) == 0 && nlist == 2);
    if (nlist == 2) {
        CHECK(list[0].backup_id == 1 && list[0].complete);
        CHECK(list[1].backup_id == 2 && list[1].complete);
    }
    free(list);

    /* Plant orphan .tmp.* files in files/<xx>/ and objects/ and verify bks_delete sweeps them cleanly! */
    char tmp_f[PATH_MAX + 64], tmp_o[PATH_MAX + 64];
    snprintf(tmp_f, sizeof tmp_f, "%s/files/00", bks_root_path(st));
    sh("mkdir -p '%s'", tmp_f);
    snprintf(tmp_f, sizeof tmp_f, "%s/files/00/.tmp.orphan.1.1", bks_root_path(st));
    snprintf(tmp_o, sizeof tmp_o, "%s/objects/.tmp.orphan.2.2", bks_root_path(st));
    {
        int fd1 = open(tmp_f, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        int fd2 = open(tmp_o, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        CHECK(fd1 >= 0 && fd2 >= 0);
        if (fd1 >= 0)
            close(fd1);
        if (fd2 >= 0)
            close(fd2);
    }

    /* Delete Backup 1: shared keys/objects stay, backup-1-only keys/objects + orphan .tmp.* are swept! */
    struct bks_delete_report dr1 = {0};
    CHECK(bks_delete(tdir, UUID_A, 1, &dr1) == 0);
    CHECK(!path_exists(tmp_f));
    CHECK(!path_exists(tmp_o));
    CHECK(dr1.files_kept > 0 && dr1.files_swept > 0);
#ifdef TSDB_EC
    CHECK(dr1.objects_kept == 1 && dr1.objects_swept == 1);
#endif
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == TSDB_ERR_NOTFOUND);
    CHECK(bks_verify(tdir, UUID_A, 2, NULL) == 0);

    CHECK(bks_list(tdir, UUID_A, &list, &nlist) == 0 && nlist == 1 && list[0].backup_id == 2);
    free(list);

    /* Delete Backup 2: ALL remaining files & objects must be swept! */
    struct bks_delete_report dr2 = {0};
    CHECK(bks_delete(tdir, UUID_A, 2, &dr2) == 0);
    CHECK(dr2.files_kept == 0 && dr2.files_swept > 0);
#ifdef TSDB_EC
    CHECK(dr2.objects_kept == 0 && dr2.objects_swept == 1);
#endif
    char fdir[PATH_MAX + 32], odir[PATH_MAX + 32];
    snprintf(fdir, sizeof fdir, "%s/files", bks_root_path(st));
    snprintf(odir, sizeof odir, "%s/objects", bks_root_path(st));
    CHECK(count_files_rec(fdir) == 0);
    CHECK(count_files_rec(odir) == 0);

    CHECK(bks_list(tdir, UUID_A, &list, &nlist) == 0 && nlist == 0);
    free(list);

    bks_close(st);
    eng_close(db);
#ifdef TSDB_EC
    tier_put(t);
#endif
    printf("  delete_sweep: shared keys kept + unreferenced + orphan .tmp swept (del1 swept=%" PRIu64 "/%" PRIu64 ", del2 all 0) OK\n",
           dr1.files_swept, dr1.objects_swept);
}

/* ---- case 5b: concurrent bks_delete vs active backups (LOCK_SH / LOCK_EX serialization) ---- */

struct conc_del_ctx {
    const char *tdir;
    uint64_t first_id;
    uint64_t last_id;
    atomic_int errors;
};

static void *conc_deleter_thr(void *arg)
{
    struct conc_del_ctx *c = arg;
    for (uint64_t id = c->first_id; id <= c->last_id; id++) {
        int rc = bks_delete(c->tdir, UUID_A, id, NULL);
        if (rc != 0)
            atomic_fetch_add(&c->errors, 1);
        usleep(2000);
    }
    return NULL;
}

static void case_concurrent_delete(void)
{
    char dir[1024], vdir[1200], tdir[1200];
    snprintf(dir, sizeof dir, "%s/concdel", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    tsdb_options o;
    opts_of(&o, 0, 256);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    if (!db)
        return;
    uint32_t s0 = 0;
    CHECK(eng_series(db, "c", TSDB_FLOAT64, &s0) == 0);

    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);

    /* Create initial backups 1..8 so the deleter has work to race against active backups 9..16. */
    for (uint64_t id = 1; id <= 8; id++) {
        CHECK(put_f64_noisy(db, s0, T0 + (int64_t)id * DAY_MS, 500, 1200, id * 97 + 1) == 0);
        CHECK(eng_flush(db) == 0);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, vdir, id, &ci) == 0);
        struct bks_cut_src cs = {.cut_dir = ci.path};
        CHECK(bks_backup_cuts(st, id, &cs, 1, "m", 1, NULL, NULL, NULL) == 0);
        CHECK(bk_release(vdir, id) == 0);
    }

    struct conc_del_ctx dctx = {.tdir = tdir, .first_id = 1, .last_id = 8};
    pthread_t dthr;
    CHECK(pthread_create(&dthr, NULL, conc_deleter_thr, &dctx) == 0);

    /* Concurrently create backups 9..14 via bks_backup_cuts, and 15..16 via bks_lock_shared + bkcopy + manifest! */
    for (uint64_t id = 9; id <= 14; id++) {
        CHECK(put_f64_noisy(db, s0, T0 + (int64_t)id * DAY_MS, 500, 1200, id * 131 + 3) == 0);
        CHECK(eng_flush(db) == 0);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, vdir, id, &ci) == 0);
        struct bks_cut_src cs = {.cut_dir = ci.path};
        CHECK(bks_backup_cuts(st, id, &cs, 1, "m2", 2, NULL, NULL, NULL) == 0);
        CHECK(bk_release(vdir, id) == 0);
    }

    struct bkcopy_cfg bcfg = {.unpaced = true};
    struct bkcopy *bc = NULL;
    CHECK(bkcopy_create(&bcfg, &bc) == 0 && bc != NULL);
    for (uint64_t id = 15; id <= 16; id++) {
        CHECK(put_f64_noisy(db, s0, T0 + (int64_t)id * DAY_MS, 500, 1200, id * 137 + 5) == 0);
        CHECK(eng_flush(db) == 0);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, vdir, id, &ci) == 0);
        int lfd = bks_lock_shared(st);
        CHECK(lfd >= 0);
        struct done_cap cap = {.mu = PTHREAD_MUTEX_INITIALIZER};
        struct bkcopy_job job;
        memset(&job, 0, sizeof job);
        job.store = st;
        job.backup_id = id;
        snprintf(job.vol_dir, sizeof job.vol_dir, "%s", vdir);
        snprintf(job.cut_dir, sizeof job.cut_dir, "%s", ci.path);
        job.done = capture_done;
        job.done_ctx = &cap;
        uint64_t jid = 0;
        CHECK(bkcopy_submit(bc, &job, &jid) == 0);
        CHECK(bkcopy_wait(bc, jid) == 0);
        CHECK(cap.res.status == 0);
        struct bks_manifest man = {0};
        man.version = BKS_VERSION;
        man.backup_id = id;
        memcpy(man.cluster_uuid, UUID_A, 16);
        man.created_ms = 1700000099000LL;
        man.format_version = FORMAT_VERSION;
        man.vols = &cap.res.vol_man;
        man.nvols = 1;
        CHECK(bks_write_manifest(st, &man) == 0);
        bks_unlock(lfd);
    }
    bkcopy_destroy(bc);

    pthread_join(dthr, NULL);
    CHECK(atomic_load(&dctx.errors) == 0);

    /* Every surviving backup 9..16 MUST pass full offline bks_verify (zero keys swept mid-backup!). */
    for (uint64_t id = 9; id <= 16; id++)
        CHECK(bks_verify(tdir, UUID_A, id, NULL) == 0);
    for (uint64_t id = 1; id <= 8; id++)
        CHECK(bks_verify(tdir, UUID_A, id, NULL) == TSDB_ERR_NOTFOUND);

    bks_close(st);
    eng_close(db);
    printf("  concurrent_delete: 8 deletes racing 8 active backups (LOCK_SH/LOCK_EX) OK\n");
}

/* ---- case 6: crashfs power-loss sweep on target dir (kills manifestfirst) ---- */

#ifdef __linux__
static void ack(const char *f, const char *what)
{
    int fd = open(f, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0)
        _exit(5);
    if (write(fd, what, strlen(what)) < 0 || fsync(fd) != 0)
        _exit(5);
    close(fd);
}

static int child_backup(const char *tdir, const char *cut_dir, const char *ackf)
{
    bks_store *st = NULL;
    if (bks_open(tdir, UUID_A, &st) != 0 || !st)
        _exit(6);
    struct bks_cut_src cs = {.cut_dir = cut_dir};
    const char msnap[] = "crashfs-meta-snapshot-bytes";
    if (bks_backup_cuts(st, 1, &cs, 1, msnap, sizeof msnap - 1, NULL, NULL, NULL) != 0)
        _exit(7);
    ack(ackf, "b");
    bks_close(st);
    exit(0); /* exit (not _exit) runs crashfs's CRASHFS_AT_EXIT destructor */
}

static int child_delete(const char *tdir, const char *ackf)
{
    if (bks_delete(tdir, UUID_A, 1, NULL) != 0)
        _exit(8);
    ack(ackf, "d");
    exit(0);
}

/* The child under crashfs, which watches `root`. `state` NULL: the power goes at operation `warmup`, or at the end of the child.
 * Else two lives of one page cache (CRASHFS_STATE): with `warmup` >= 0 the child is killed there (exit 98, the power stays on; 0
 * when it ended before), with -1 it goes on from what an earlier one left, to its end, and the power goes then. */
static int run_crash_child(const char *root, const char *mode, const char *tdir, const char *arg2, const char *ackf, int warmup,
                           int seed, const char *state)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        char w[16], sd[16];
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", root, 1);
        setenv("CRASHFS_PROB", warmup < 0 ? "0" : "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        if (state)
            setenv("CRASHFS_STATE", state, 1); /* (no tearing: what nobody synced is gone for certain) */
        if (state && warmup >= 0)
            setenv("CRASHFS_MODE", "kill", 1);
        else
            setenv("CRASHFS_AT_EXIT", "1", 1);
        if (!state)
            setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            if (!getenv("BK_CHILD_STDERR"))
                dup2(null, 2);
            close(null);
        }
        execl(SELF, "test_bkstore", mode, tdir, arg2, ackf, MUTANT ? MUTANT : (char *)NULL, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static void case_power(void)
{
    if (access(SHIM, R_OK) != 0) {
        if (getenv("TSDB_REQUIRE_CRASHFS")) {
            fprintf(stderr, "power: missing %s with TSDB_REQUIRE_CRASHFS set\n", SHIM);
            fails++;
        } else {
            printf("  power: skipped (no %s)\n", SHIM);
        }
        return;
    }

    char dir[1024], vdir[1200], tdir[1200], ackf[1200];
    snprintf(dir, sizeof dir, "%s/pwr", S);
    snprintf(vdir, sizeof vdir, "%s/v0", dir);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(ackf, sizeof ackf, "%s/pwr.ack", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, vdir);

    /* Build a real volume cut outside CRASHFS_ROOT. */
    tsdb_options o;
    opts_of(&o, 0, 256);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "p", TSDB_FLOAT64, &s0) == 0);
    CHECK(put_f64(db, s0, T0, 1000, 300, 1.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, s0, T0 + DAY_MS, 1000, 20, 2.0) == 0);
    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    eng_close(db);

    char hex[33], man_path[PATH_MAX];
    bks_hex_encode(UUID_A, 16, hex);
    snprintf(man_path, sizeof man_path, "%s/%s/backups/1/MANIFEST", tdir, hex);

    int crashes = 0, wholes = 0, incompletes = 0;
    bool done = false;
    int f0 = fails;
    for (int k = 0; k < 2000 && !done && fails == f0; k++) {
        sh("rm -rf '%s' && mkdir -p '%s'", tdir, tdir);
        unlink(ackf);
        int code = run_crash_child(tdir, "--child-backup", tdir, ci.path, ackf, k, k * 37 + 1, NULL);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        if (code == 99)
            crashes++;
        else
            done = true;

        char a[8] = {0};
        int afd = open(ackf, O_RDONLY);
        if (afd >= 0) {
            (void)!read(afd, a, sizeof a - 1);
            close(afd);
        }

        bool has_man = path_exists(man_path);
        if (strchr(a, 'b'))
            CHECK(has_man);

        if (has_man) {
            /* Core durability invariant (E42): whenever MANIFEST exists, backup MUST be complete and pass bks_verify!
             * Kills `manifestfirst` because power loss after writing MANIFEST leaves v0.man/files missing. */
            int vrc = bks_verify(tdir, UUID_A, 1, NULL);
            if (vrc != 0) {
                fprintf(stderr, "power: warmup=%d: MANIFEST exists but bks_verify failed (rc=%d)!\n", k, vrc);
                fails++;
            }
            wholes++;
        } else {
            /* Without MANIFEST, backup is NOT complete: bks_verify must NOT return 0! */
            CHECK(bks_verify(tdir, UUID_A, 1, NULL) != 0);
            incompletes++;
        }
    }
    CHECK(done && crashes > 0 && wholes > 0 && incompletes > 0);

    /* Phase 1b: the worker is killed at step k, the power stays on; the next attempt finds what it left (files, directories, a
     * whole target), finishes the backup and says so; then the target loses its power. What it said must hold. The target is
     * two directories below one that is there, so that the names on the way count too. */
    char state[1200], root2[1200], tdir2[1300];
    snprintf(state, sizeof state, "%s/pwr.state", dir);
    snprintf(root2, sizeof root2, "%s/again", dir);
    snprintf(tdir2, sizeof tdir2, "%s/a/b", root2);
    int kills = 0;
    done = false;
    f0 = fails;
    for (int k = 0; k < 2000 && !done && fails == f0; k++) {
        sh("rm -rf '%s' && mkdir -p '%s'", root2, root2);
        unlink(ackf);
        unlink(state);
        int code = run_crash_child(root2, "--child-backup", tdir2, ci.path, ackf, k, 1, state);
        CHECK(code == 98 || code == 0);
        kills += code == 98;
        done = code == 0;
        unlink(ackf);
        code = run_crash_child(root2, "--child-backup", tdir2, ci.path, ackf, -1, 1, state);
        CHECK(code == 0 && path_exists(ackf));
        if (code == 0 && bks_verify(tdir2, UUID_A, 1, NULL) != 0) {
            fprintf(stderr, "power: the worker killed at step %d: the next one reported the backup finished, and it is not whole "
                            "after the target lost its power\n", k);
            fails++;
        }
    }
    CHECK(done && kills > 20);
    CHECK(bk_release(vdir, 1) == 0);

    /* Phase 2: crashfs power-loss sweep on bks_delete (with Backup 1 & Backup 2 sharing keys). */
    char tmpl_tdir[1200];
    snprintf(tmpl_tdir, sizeof tmpl_tdir, "%s/del_tmpl", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", tmpl_tdir, tmpl_tdir);
    {
        bks_store *st = NULL;
        CHECK(bks_open(tmpl_tdir, UUID_A, &st) == 0 && st != NULL);
        CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
        struct bk_cut_info ci1 = {0};
        CHECK(bk_cut(db, vdir, 1, &ci1) == 0);
        struct bks_cut_src cs1 = {.cut_dir = ci1.path};
        CHECK(bks_backup_cuts(st, 1, &cs1, 1, "m1", 2, NULL, NULL, NULL) == 0);
        CHECK(bk_release(vdir, 1) == 0);

        CHECK(put_f64(db, s0, T0 + 2 * DAY_MS, 1000, 100, 9.0) == 0);
        CHECK(eng_flush(db) == 0);
        struct bk_cut_info ci2 = {0};
        CHECK(bk_cut(db, vdir, 2, &ci2) == 0);
        struct bks_cut_src cs2 = {.cut_dir = ci2.path};
        CHECK(bks_backup_cuts(st, 2, &cs2, 1, "m2", 2, NULL, NULL, NULL) == 0);
        CHECK(bk_release(vdir, 2) == 0);
        eng_close(db);
        bks_close(st);
    }

    int del_crashes = 0, del_b1_whole = 0, del_b1_gone = 0;
    bool del_done = false;
    int f1 = fails;
    for (int k = 0; k < 1000 && !del_done && fails == f1; k++) {
        sh("rm -rf '%s' && cp -a '%s' '%s'", tdir, tmpl_tdir, tdir);
        unlink(ackf);
        int code = run_crash_child(tdir, "--child-delete", tdir, "1", ackf, k, k * 41 + 7, NULL);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        if (code == 99)
            del_crashes++;
        else
            del_done = true;

        char a[8] = {0};
        int afd = open(ackf, O_RDONLY);
        if (afd >= 0) {
            (void)!read(afd, a, sizeof a - 1);
            close(afd);
        }

        /* Surviving Backup 2 MUST ALWAYS pass full bks_verify at every crash point of bks_delete(1)! */
        CHECK(bks_verify(tdir, UUID_A, 2, NULL) == 0);

        bool has_man1 = path_exists(man_path);
        if (strchr(a, 'd'))
            CHECK(!has_man1);
        if (has_man1) {
            /* Because MANIFEST is unlinked + fsynced FIRST before removing any keys, if MANIFEST still exists,
             * Backup 1 MUST still be 100% verifiable! */
            CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
            del_b1_whole++;
        } else {
            CHECK(bks_verify(tdir, UUID_A, 1, NULL) != 0);
            del_b1_gone++;
        }
    }
    CHECK(del_done && del_crashes > 0 && del_b1_whole > 0 && del_b1_gone > 0);
    printf("  power: backup (%d crashes, %d incomplete, %d complete; %d killed and done again) + delete (%d crashes, %d b1-whole, "
           "%d b1-gone) OK\n", crashes, incompletes, wholes, kills, del_crashes, del_b1_whole, del_b1_gone);
}
#else
static void case_power(void) { printf("  power: skipped (crashfs is Linux only)\n"); }
#endif

/* ---- main ---- */

static void apply_mutant(const char *name)
{
    if (!name || strcmp(name, "none") == 0)
        return;
    MUTANT = name;
    int m = bks_mutant_parse(name);
    if (m < 0) {
        fprintf(stderr, "test_bkstore: unknown mutant '%s'\n", name);
        exit(2);
    }
    bks_mutant = m;
}

/* ---- case 8: regressions found in review (big files, delete with an unreadable backup, temp names) ---- */

/* One complete backup of one volume that holds `src` as its SERIES file (kind DICT). */
static int make_min_backup(bks_store *st, uint64_t id, const char *src, uint64_t *size_out, bool *skipped_out)
{
    uint64_t sz = 0, xxh = 0;
    bool skipped = false;
    int rc = bks_put_file(st, src, false, 0, 0, &sz, &xxh, &skipped, NULL, NULL);
    if (size_out)
        *size_out = sz;
    if (skipped_out)
        *skipped_out = skipped;
    if (rc)
        return rc;
    struct bks_file_entry fe;
    memset(&fe, 0, sizeof fe);
    snprintf(fe.name, sizeof fe.name, "SERIES");
    fe.kind = BK_FILE_DICT;
    fe.size = sz;
    fe.xxh64 = xxh;
    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    vm.version = BKS_VERSION;
    vm.backup_id = id;
    vm.volume = 0;
    vm.p = 1;
    vm.files = &fe;
    vm.nfiles = 1;
    uint64_t msz = 0, mxxh = 0;
    rc = bks_write_vol_man(st, &vm, &msz, &mxxh);
    if (rc)
        return rc;
    struct bks_man_vol mv;
    memset(&mv, 0, sizeof mv);
    mv.volume = 0;
    mv.p = 1;
    mv.man_size = msz;
    mv.man_xxh64 = mxxh;
    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = id;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = 1700000000000LL + (int64_t)id;
    man.format_version = FORMAT_VERSION;
    man.vols = &mv;
    man.nvols = 1;
    return bks_write_manifest(st, &man);
}

static void write_small(const char *path, const char *text)
{
    FILE *f = fopen(path, "w");
    CHECK(f != NULL);
    if (f) {
        fputs(text, f);
        fclose(f);
    }
}

static bool accept_p_below_5(const struct bks_vol_man *vm, void *ctx)
{
    (void)ctx;
    return vm->p < 5;
}

/* A worker of an earlier attempt that finishes after the backup completed writes its own v<N>.man and meta snapshot
 * under other names: what MANIFEST names stays as it was (the fix is that the names are the content's hash). */
static void case_late_attempt(void)
{
    char dir[1024], tdir[1100], fa[1100], fb[1100];
    snprintf(dir, sizeof dir, "%s/lateattempt", S);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(fa, sizeof fa, "%s/a.txt", dir);
    snprintf(fb, sizeof fb, "%s/b.txt", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, dir);
    write_small(fa, "series of backup one\n");
    write_small(fb, "series of backup two\n");
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    CHECK(make_min_backup(st, 1, fa, NULL, NULL) == 0);
    CHECK(make_min_backup(st, 2, fb, NULL, NULL) == 0);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);

    /* The late worker's attempt: the same volume of the same backup, another cut (P 9), another content. */
    struct bks_vol_man cur;
    memset(&cur, 0, sizeof cur);
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 0, NULL, NULL, &cur, NULL, NULL) == 0);
    struct bks_vol_man late = cur;
    late.p = 9;
    late.epoch = 3;
    CHECK(bks_write_vol_man(st, &late, NULL, NULL) == 0);
    const char meta_late[] = "a metadata snapshot of the late attempt";
    CHECK(bks_put_meta_snap(st, 1, meta_late, sizeof meta_late - 1, NULL, NULL) == 0);

    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0); /* unfixed code: v<N>.man header/checksum mismatch */
    struct bks_delete_report dr;
    memset(&dr, 0, sizeof dr);
    CHECK(bks_delete(tdir, UUID_A, 2, &dr) == 0); /* unfixed code: the mark phase aborts on backup 1 */
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);

    /* Before a MANIFEST exists the newest intact attempt that the caller accepts counts. */
    struct bks_vol_man found;
    memset(&found, 0, sizeof found);
    uint64_t fsz = 0, fxx = 0;
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 0, NULL, NULL, &found, &fsz, &fxx) == 0 && found.p == 9 && found.epoch == 3);
    CHECK(fsz > 0 && fxx != 0);
    bks_vol_man_free(&found);
    memset(&found, 0, sizeof found);
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 0, accept_p_below_5, NULL, &found, NULL, NULL) == 0 && found.p == 1);
    bks_vol_man_free(&found);
    memset(&found, 0, sizeof found);
    CHECK(bks_find_vol_man(tdir, UUID_A, 1, 7, NULL, NULL, &found, NULL, NULL) == TSDB_ERR_NOTFOUND);
    /* Read by the hash MANIFEST holds: that one, not the newer attempt. */
    struct bks_manifest bm;
    CHECK(bks_read_manifest(tdir, UUID_A, 1, &bm) == 0 && bm.nvols == 1);
    memset(&found, 0, sizeof found);
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, bm.vols[0].man_xxh64, &found) == 0 && found.p == 1);
    bks_vol_man_free(&found);
    bks_manifest_free(&bm);
    bks_vol_man_free(&cur);
    bks_close(st);
    sh("rm -rf '%s'", dir);
    printf("  late_attempt: a late worker's v<N>.man and meta snapshot leave the completed backup verifiable OK\n");
}

/* A data file above 64 MiB (a merged part, a decoded object, a SERIES file) is stored, deduplicated and verified:
 * only the files read whole into memory are bounded by 64 MiB, never the streaming hash. */
static void case_big_file(void)
{
    char dir[1024], tdir[1100], big[1100];
    snprintf(dir, sizeof dir, "%s/bigfile", S);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(big, sizeof big, "%s/SERIES.big", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, dir);
    int fd = open(big, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0);
    if (fd >= 0) {
        CHECK(ftruncate(fd, (off_t)((64ull << 20) + 4096)) == 0); /* sparse: costs no time here */
        CHECK(pwrite(fd, "tail", 4, (off_t)((64ull << 20) + 100)) == 4);
        close(fd);
    }
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    uint64_t sz1 = 0, sz2 = 0;
    bool sk1 = true, sk2 = false;
    CHECK(make_min_backup(st, 1, big, &sz1, &sk1) == 0);
    CHECK(sz1 == (64ull << 20) + 4096 && !sk1);
    CHECK(make_min_backup(st, 2, big, &sz2, &sk2) == 0); /* the same content key: skipped, verified */
    CHECK(sz2 == sz1 && sk2);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
    CHECK(bks_verify(tdir, UUID_A, 2, NULL) == 0);
    struct bks_delete_report dr;
    memset(&dr, 0, sizeof dr);
    CHECK(bks_delete(tdir, UUID_A, 1, &dr) == 0 && dr.files_kept == 1 && dr.files_swept == 0);
    CHECK(bks_verify(tdir, UUID_A, 2, NULL) == 0);
    CHECK(bks_delete(tdir, UUID_A, 2, &dr) == 0 && dr.files_swept == 1);
    bks_close(st);
    sh("rm -rf '%s'", dir);
    printf("  big_file: %" PRIu64 " byte file put, deduplicated, verified and swept OK\n", sz1);
}

/* bks_delete must not sweep the files of a backup whose directory it cannot open: that backup may be complete. The
 * delete's own backup is removed before the mark phase, so each part below gives it a backup of its own to delete. */
static void case_delete_unopenable(void)
{
    char dir[1024], tdir[1100], fa[1100], fb[1100], fc[1100], bdir[1400], moved[1400], plain[1400];
    snprintf(dir, sizeof dir, "%s/delunopen", S);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(fa, sizeof fa, "%s/a.txt", dir);
    snprintf(fb, sizeof fb, "%s/b.txt", dir);
    snprintf(fc, sizeof fc, "%s/c.txt", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, dir);
    write_small(fa, "series of backup one only\n");
    write_small(fb, "series of backup three only\n");
    write_small(fc, "series of backup two only\n");
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    CHECK(make_min_backup(st, 1, fa, NULL, NULL) == 0);
    CHECK(make_min_backup(st, 3, fb, NULL, NULL) == 0);
    snprintf(bdir, sizeof bdir, "%s/backups/3", bks_root_path(st));
    snprintf(moved, sizeof moved, "%s/backups/3.real", bks_root_path(st));
    snprintf(plain, sizeof plain, "%s/backups/9", bks_root_path(st));
    char fdir[1400];
    snprintf(fdir, sizeof fdir, "%s/files", bks_root_path(st));
    size_t nfiles = count_files_rec(fdir);
    CHECK(nfiles == 2 && bks_verify(tdir, UUID_A, 3, NULL) == 0);
    struct bks_backup_info *list = NULL;
    size_t nlist = 7;

    /* (a) backups/3 is a symlink (not a directory tsdb made): CORRUPT from the mark phase and from the list. Backup 1
     * is removed by that delete before its mark phase; its file stays on the target. */
    CHECK(rename(bdir, moved) == 0);
    CHECK(symlink("3.real", bdir) == 0);
    CHECK(bks_delete(tdir, UUID_A, 1, NULL) == TSDB_ERR_CORRUPT);
    CHECK(bks_list(tdir, UUID_A, &list, &nlist) == TSDB_ERR_CORRUPT && list == NULL && nlist == 0);
    CHECK(count_files_rec(fdir) == nfiles); /* nothing swept, backup 1's file included */
    CHECK(unlink(bdir) == 0 && rename(moved, bdir) == 0);
    CHECK(bks_verify(tdir, UUID_A, 3, NULL) == 0);

    /* (b) a plain file named like a backup is no backup and no error: lists and deletes go on around it */
    write_small(plain, "not a directory\n");
    CHECK(bks_list(tdir, UUID_A, &list, &nlist) == 0 && nlist == 1 && list[0].backup_id == 3 && list[0].complete);
    free(list);
    list = NULL;
    CHECK(make_min_backup(st, 2, fc, NULL, NULL) == 0);
    struct bks_delete_report dr;
    memset(&dr, 0, sizeof dr);
    CHECK(bks_delete(tdir, UUID_A, 2, &dr) == 0 && dr.files_swept == 2 && dr.files_kept == 1);
    CHECK(unlink(plain) == 0);
    CHECK(bks_verify(tdir, UUID_A, 3, NULL) == 0);

    /* (c) backups/3 has mode 0 (EACCES; as root the mode is ignored, so only the symlink case runs there): an I/O
     * error, never "not found", from the mark phase of a delete of a backup 2 that exists and from the list */
    if (geteuid() != 0) {
        CHECK(make_min_backup(st, 2, fc, NULL, NULL) == 0);
        size_t before = count_files_rec(fdir);
        CHECK(before == 2);
        CHECK(chmod(bdir, 0) == 0);
        CHECK(bks_delete(tdir, UUID_A, 2, NULL) == TSDB_ERR_IO);
        CHECK(bks_list(tdir, UUID_A, &list, &nlist) == TSDB_ERR_IO && list == NULL);
        CHECK(count_files_rec(fdir) == before); /* nothing swept, though backup 2 is gone: its files stay */
        CHECK(chmod(bdir, 0755) == 0);
        CHECK(bks_verify(tdir, UUID_A, 3, NULL) == 0);
        /* the next delete sweeps what no backup keeps any more (the files of 2 and 4), and keeps backup 3's */
        CHECK(make_min_backup(st, 4, fa, NULL, NULL) == 0);
        memset(&dr, 0, sizeof dr);
        CHECK(bks_delete(tdir, UUID_A, 4, &dr) == 0 && dr.files_kept == 1 && dr.files_swept == 2);
        CHECK(count_files_rec(fdir) == 1);
    }
    CHECK(bks_verify(tdir, UUID_A, 3, NULL) == 0);
    bks_close(st);
    sh("rm -rf '%s'", dir);
    printf("  delete_unopenable: unopenable backup dir aborts the delete and the list, nothing swept OK\n");
}

#ifdef __linux__
/* Child of case_tmp_names: opens the target, tells the parent it is ready, waits, then writes one volume manifest. */
static int child_tmpname(const char *tdir, int up, int down)
{
    bks_store *cs = NULL;
    char c = 0;
    if (bks_open(tdir, UUID_A, &cs) != 0)
        return 10;
    if (write(up, "r", 1) != 1 || read(down, &c, 1) != 1)
        return 11;
    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    vm.version = BKS_VERSION;
    vm.backup_id = 5;
    int rc = bks_write_vol_man(cs, &vm, NULL, NULL);
    bks_close(cs);
    return rc == 0 ? 0 : 12;
}

/* Child of case_tmp_names: sends the temporary name its first write would get. */
static int child_tmptag(int out)
{
    char name[64];
    memset(name, 0, sizeof name);
    bks_test_tmp_name(name);
    return write(out, name, sizeof name) == (ssize_t)sizeof name ? 0 : 14;
}

/* The temporary name a fresh process of this test binary would pick first, without its `.<n>` counter. */
static bool fresh_process_tag(char tag[64])
{
    int p[2];
    if (pipe(p) != 0)
        return false;
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        char fdn[16];
        snprintf(fdn, sizeof fdn, "%d", p[1]);
        execl(SELF, SELF, "--child-tmptag", fdn, (char *)NULL);
        _exit(13);
    }
    close(p[1]);
    char name[64];
    ssize_t n = pid > 0 ? read(p[0], name, sizeof name) : -1;
    close(p[0]);
    int status = 0;
    bool ok = pid > 0 && waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0 &&
              n == (ssize_t)sizeof name;
    if (!ok)
        return false;
    name[63] = '\0';
    char *dot = strrchr(name, '.');
    if (!dot)
        return false;
    *dot = '\0';
    snprintf(tag, 64, "%s", name);
    return true;
}

/* Temporary names must differ between processes that share a target even when their pids and counters are equal
 * (every tsdbd is pid 1 in a container): a leftover or another node's `.tmp.w.<pid>.<n>` must not fail a write. */
static void case_tmp_names(void)
{
    char dir[1024], tdir[1100], fa[1100];
    snprintf(dir, sizeof dir, "%s/tmpnames", S);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(fa, sizeof fa, "%s/a.txt", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, dir);
    write_small(fa, "x\n");
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    char bk[1400];
    snprintf(bk, sizeof bk, "%s/backups/5", bks_root_path(st));
    sh("mkdir -p '%s'", bk);
    bks_close(st);

    int up[2], down[2];
    CHECK(pipe(up) == 0 && pipe(down) == 0);
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        /* exec, not just fork: a forked child would carry the parent's counter; a new process starts it at 1, like
         * the first write of a restarted tsdbd. */
        char ufd[16], dfd[16];
        snprintf(ufd, sizeof ufd, "%d", up[1]);
        snprintf(dfd, sizeof dfd, "%d", down[0]);
        close(up[0]);
        close(down[1]);
        execl(SELF, SELF, "--child-tmpname", tdir, ufd, dfd, (char *)NULL);
        _exit(13);
    }
    CHECK(pid > 0);
    close(up[1]); /* a child that ends before it is ready is an EOF below, not a wait for ever */
    close(down[0]);
    char c = 0;
    CHECK(read(up[0], &c, 1) == 1);
    /* Everything the old naming scheme would pick for the child's first writes. */
    for (unsigned n = 1; n <= 64; n++) {
        char p[1600];
        snprintf(p, sizeof p, "%s/.tmp.w.%ld.%u", bk, (long)pid, n);
        int fd = open(p, O_WRONLY | O_CREAT | O_EXCL, 0644);
        CHECK(fd >= 0);
        if (fd >= 0)
            close(fd);
    }
    CHECK(write(down[1], "g", 1) == 1);
    int status = 0;
    CHECK(waitpid(pid, &status, 0) == pid);
    CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    close(up[0]);
    close(down[1]);
    /* Two fresh processes (each starts its counter at 1 and may have any pid) must not share a name prefix: the tag. */
    char t1[64] = "", t2[64] = "", t3[64] = "";
    CHECK(fresh_process_tag(t1) && fresh_process_tag(t2) && fresh_process_tag(t3));
    CHECK(strncmp(t1, ".tmp.w.", 7) == 0 && strcmp(t1, t2) != 0 && strcmp(t1, t3) != 0 && strcmp(t2, t3) != 0);
    sh("rm -rf '%s'", dir);
    printf("  tmp_names: a write beside same-pid leftover temporary names succeeds, fresh processes differ OK\n");
}
#else
static void case_tmp_names(void) { printf("  tmp_names: skipped (Linux only)\n"); }
#endif

/* ---- fifo: a FIFO planted on the target must fail the call, never hang it ----
 * Each call runs in a child of its own with a fixed deadline far above its honest time (a call that opens the FIFO
 * with a blocking open never returns: that is a failure by deadline, not a hung test). */
#define FIFO_DEADLINE_MS 30000

/* Runs fn in a forked child; returns its exit status (the negated TSDB_ERR_* code, 0 for success), or -1 when the
 * deadline passed (the child is killed by its pid). */
static int run_deadline(int (*fn)(void *), void *arg)
{
    pid_t pid = fork();
    if (pid < 0)
        return -2;
    if (pid == 0) {
        int rc = fn(arg);
        _exit(rc < 0 ? -rc : (rc > 0 ? 200 : 0));
    }
    for (int waited = 0; waited < FIFO_DEADLINE_MS; waited += 10) {
        int st = 0;
        pid_t w = waitpid(pid, &st, WNOHANG);
        if (w == pid)
            return WIFEXITED(st) ? WEXITSTATUS(st) : -2;
        if (w < 0)
            return -2;
        usleep(10000);
    }
    if (pid > 0) /* never 0 or -1: kill(-1) reaches every process of the user */
        kill(pid, SIGKILL);
    waitpid(pid, NULL, 0);
    return -1;
}

struct fifo_args {
    bks_store *st;
    const char *tdir;
    const char *src;
    uint8_t oid[16];
    uint64_t size, xxh;
};

static int fifo_put_existing(void *a)
{
    struct fifo_args *f = a;
    bool skipped = false;
    return bks_put_file(f->st, f->src, true, f->size, f->xxh, NULL, NULL, &skipped, NULL, NULL);
}

static int fifo_put_source(void *a)
{
    struct fifo_args *f = a;
    return bks_put_file(f->st, f->src, false, 0, 0, NULL, NULL, NULL, NULL, NULL);
}

static int fifo_has_object(void *a)
{
    struct fifo_args *f = a;
    return bks_has_object(f->st, f->oid, f->size, f->xxh);
}

static int fifo_verify(void *a)
{
    struct fifo_args *f = a;
    return bks_verify(f->tdir, UUID_A, 1, NULL);
}

static void case_fifo(void)
{
    int fails0 = fails;
    char dir[1024], tdir[1100], fa[1100], fifo_src[1100], keyp[1500], objp[1500];
    snprintf(dir, sizeof dir, "%s/fifo", S);
    snprintf(tdir, sizeof tdir, "%s/target", dir);
    snprintf(fa, sizeof fa, "%s/a.txt", dir);
    snprintf(fifo_src, sizeof fifo_src, "%s/src.fifo", dir);
    sh("rm -rf '%s' && mkdir -p '%s'", dir, dir);
    write_small(fa, "series for the fifo case\n");
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    struct fifo_args f;
    memset(&f, 0, sizeof f);
    f.st = st;
    f.tdir = tdir;
    f.src = fa;
    uint64_t sz = 0, xxh = 0;
    CHECK(make_min_backup(st, 1, fa, &sz, NULL) == 0);
    CHECK(bks_verify(tdir, UUID_A, 1, NULL) == 0);
    CHECK(bks_put_file(st, fa, false, 0, 0, &sz, &xxh, NULL, NULL, NULL) == 0);
    f.size = sz;
    f.xxh = xxh;
    snprintf(keyp, sizeof keyp, "%s/files/%02x/%016" PRIx64 "-%" PRIu64, bks_root_path(st), (unsigned)(xxh >> 56), xxh,
             sz);

    /* the helper itself: regular opens blocking, a FIFO and a link fail at once with ELOOP */
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    CHECK(dfd >= 0);
    int rfd = bks_open_reg_at(dfd, "a.txt");
    CHECK(rfd >= 0 && (fcntl(rfd, F_GETFL) & O_NONBLOCK) == 0);
    if (rfd >= 0)
        close(rfd);
    CHECK(mkfifo(fifo_src, 0600) == 0);
    f.src = fifo_src;
    CHECK(run_deadline(fifo_put_source, &f) == -TSDB_ERR_CORRUPT); /* the source is a FIFO */
    f.src = fa;
    CHECK(unlink(fifo_src) == 0 && symlink("a.txt", fifo_src) == 0);
    errno = 0;
    CHECK(bks_open_reg_at(dfd, "src.fifo") < 0 && errno == ELOOP);
    CHECK(unlink(fifo_src) == 0);
    close(dfd);

    /* (a) bks_put_file_at, the existing-key branch: the key's file is a FIFO */
    CHECK(unlink(keyp) == 0 && mkfifo(keyp, 0600) == 0);
    CHECK(run_deadline(fifo_put_existing, &f) == -TSDB_ERR_CORRUPT);

    /* (b) bks_verify names the key file of the backup's manifest */
    CHECK(run_deadline(fifo_verify, &f) == -TSDB_ERR_CORRUPT);

    /* (c) bks_has_object and the put that asks it first: objects/<oid>.part is a FIFO */
    for (int i = 0; i < 16; i++)
        f.oid[i] = (uint8_t)(0xa0 + i);
    char hex[33];
    bks_hex_encode(f.oid, 16, hex);
    snprintf(objp, sizeof objp, "%s/objects/%s.part", bks_root_path(st), hex);
    CHECK(mkfifo(objp, 0600) == 0);
    f.size = 1;
    f.xxh = 1;
    CHECK(run_deadline(fifo_has_object, &f) == -TSDB_ERR_CORRUPT);
    CHECK(unlink(objp) == 0);
    bks_close(st);
    sh("rm -rf '%s'", dir);
    printf("  fifo: a FIFO on the target fails each open at once, none blocks %s\n", fails == fails0 ? "OK" : "FAILED");
}

/* Large volume manifest (> BKS_IO_CHUNK = 256 KiB): exercises multi-chunk streaming bks_rd_read,
 * body/trailer hash split across chunks, hash-first corrupt rejection, and in-place duplicate-name detection. */
static void case_large_vol_man(void)
{
    char tdir[PATH_MAX];
    snprintf(tdir, sizeof tdir, "%s/large_vm", S);
    bks_store *st = NULL;
    CHECK(bks_open(tdir, UUID_A, &st) == 0);

    const size_t NF = 6000;
    struct bks_vol_man vm;
    memset(&vm, 0, sizeof vm);
    vm.backup_id = 1;
    vm.volume = 0;
    memcpy(vm.vuuid, UUID_B, 16);
    vm.p = 42;
    vm.epoch = 2;
    vm.nfiles = NF;
    vm.files = calloc(NF, sizeof *vm.files);
    CHECK(vm.files != NULL);
    for (size_t i = 0; i < NF; i++) {
        /* Unsorted input order so in-place sort during decode is exercised too. */
        size_t idx = NF - 1 - i;
        snprintf(vm.files[i].name, sizeof vm.files[i].name, "p1704067200000_%06zu_%06zu_0.part", idx + 1, idx + 1);
        vm.files[i].kind = BK_FILE_PART;
        vm.files[i].size = 4096 + idx;
        vm.files[i].xxh64 = 0x1000000000000000ULL + idx;
        vm.files[i].ppos = idx;
    }

    uint64_t msz = 0, mxxh = 0;
    CHECK(bks_write_vol_man(st, &vm, &msz, &mxxh) == 0);
    CHECK(msz > (256u << 10)); /* must span multiple BKS_IO_CHUNK reads */

    /* 1. Clean multi-chunk decode roundtrip. */
    struct bks_vol_man got;
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, mxxh, &got) == 0);
    CHECK(got.nfiles == NF && got.nobjs == 0 && got.p == 42 && got.epoch == 2);
    for (size_t i = 0; i < NF; i++) {
        char expect[96];
        snprintf(expect, sizeof expect, "p1704067200000_%06zu_%06zu_0.part", i + 1, i + 1);
        if (strcmp(got.files[i].name, expect) != 0 || got.files[i].size != 4096 + i ||
            got.files[i].xxh64 != 0x1000000000000000ULL + i) {
            fprintf(stderr, "large_vol_man: mismatch at sorted index %zu (got %s, want %s)\n", i, got.files[i].name,
                    expect);
            fails++;
            break;
        }
    }
    bks_vol_man_free(&got);

    char vname[BKS_VOL_MAN_NAME_MAX], mpath[PATH_MAX];
    CHECK(bks_vol_man_name(0, mxxh, vname, sizeof vname) == 0);
    snprintf(mpath, sizeof mpath, "%s/backups/1/%s", bks_root_path(st), vname);

    /* 2. Flip a byte right at the 256 KiB chunk boundary -> CORRUPT (caught by hash-first & streaming body hash). */
    CHECK(flip_byte(mpath, 256u << 10) == 0);
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, mxxh, &got) == TSDB_ERR_CORRUPT);
    CHECK(flip_byte(mpath, 256u << 10) == 0); /* restore */

    /* 3. Flip a byte in the 8-byte trailer -> CORRUPT. */
    CHECK(flip_byte(mpath, msz - 1) == 0);
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, mxxh, &got) == TSDB_ERR_CORRUPT);
    CHECK(flip_byte(mpath, msz - 1) == 0); /* restore */
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, mxxh, &got) == 0);
    bks_vol_man_free(&got);

    /* 4. Duplicate filename in a valid-checksum >256 KiB manifest -> CORRUPT via in-place duplicate check. */
    snprintf(vm.files[NF / 2].name, sizeof vm.files[NF / 2].name, "%s", vm.files[0].name);
    uint64_t dsz = 0, dxxh = 0;
    CHECK(bks_write_vol_man(st, &vm, &dsz, &dxxh) == 0);
    CHECK(dsz > (256u << 10));
    CHECK(bks_read_vol_man(tdir, UUID_A, 1, 0, dxxh, &got) == TSDB_ERR_CORRUPT);

    free(vm.files);
    bks_close(st);
    printf("  large_vol_man: %zu-file (%" PRIu64 " B) streaming decode, chunk-edge/trailer rot, and dup reject OK\n",
           NF, msz);
}

int main(int argc, char **argv)
{
#ifdef __linux__
    if (argc >= 5 && strcmp(argv[1], "--child-backup") == 0) {
        if (argc >= 6 && argv[5] && argv[5][0])
            apply_mutant(argv[5]);
        return child_backup(argv[2], argv[3], argv[4]);
    }
    if (argc >= 3 && strcmp(argv[1], "--child-tmptag") == 0)
        return child_tmptag(atoi(argv[2]));
    if (argc >= 5 && strcmp(argv[1], "--child-tmpname") == 0)
        return child_tmpname(argv[2], atoi(argv[3]), atoi(argv[4]));
    if (argc >= 5 && strcmp(argv[1], "--child-delete") == 0) {
        if (argc >= 6 && argv[5] && argv[5][0])
            apply_mutant(argv[5]);
        return child_delete(argv[2], argv[4]);
    }
#endif

    const char *base = "/tmp";
    const char *only = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc) {
            apply_mutant(argv[++i]);
        } else if (strcmp(argv[i], "--only") == 0 && i + 1 < argc) {
            only = argv[++i];
        } else {
            base = argv[i];
        }
    }

    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    const char *env_shim = getenv("CRASHFS_SO");
    if (env_shim && env_shim[0]) {
        snprintf(SHIM, sizeof SHIM, "%s", env_shim);
    } else {
        char self_dir[PATH_MAX];
        snprintf(self_dir, sizeof self_dir, "%s", SELF);
        char *sl = strrchr(self_dir, '/');
        if (sl)
            *sl = '\0';
        snprintf(SHIM, sizeof SHIM, "%s/libcrashfs.so", self_dir);
    }

    snprintf(S, sizeof S, "%s/tsdb-test-bkstore-%ld", base, (long)getpid());
    sh("rm -rf '%s' && mkdir -p '%s'", S, S);

    printf("test_bkstore (%s%s%s):\n", S, MUTANT ? ", mutant=" : "", MUTANT ? MUTANT : "");

    if (!only || strcmp(only, "roundtrip") == 0)
        case_roundtrip();
    if (!only || strcmp(only, "ec_roundtrip") == 0)
        case_ec_roundtrip();
    if (!only || strcmp(only, "incremental") == 0)
        case_incremental();
    if (!only || strcmp(only, "corrupt") == 0)
        case_corrupt();
    if (!only || strcmp(only, "delete_sweep") == 0)
        case_delete_sweep();
    if (!only || strcmp(only, "concurrent_delete") == 0)
        case_concurrent_delete();
    if (!only || strcmp(only, "power") == 0)
        case_power();
    if (!only || strcmp(only, "big_file") == 0)
        case_big_file();
    if (!only || strcmp(only, "delete_unopenable") == 0)
        case_delete_unopenable();
    if (!only || strcmp(only, "tmp_names") == 0)
        case_tmp_names();
    if (!only || strcmp(only, "late_attempt") == 0)
        case_late_attempt();
    if (!only || strcmp(only, "fifo") == 0)
        case_fifo();
    if (!only || strcmp(only, "large_vol_man") == 0)
        case_large_vol_man();

    if (fails == 0)
        sh("rm -rf '%s'", S);
    if (fails) {
        fprintf(stderr, "test_bkstore: %d failure(s) (scratch kept at %s)\n", fails, S);
        return 1;
    }
    printf("test_bkstore: ALL PASSED\n");
    return 0;
}
