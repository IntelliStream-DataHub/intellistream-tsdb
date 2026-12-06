/* SPDX-License-Identifier: AGPL-3.0-only */
/* End-to-end and durability tests for the C client offline disk spool (client/tsdb_spool.c). */
#define _GNU_SOURCE

#include "tsdb_spool.h"
#include "harness.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int failures;
#define CHECK(c)                                                                  \
    do {                                                                          \
        if (!(c)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c); \
            failures++;                                                           \
        }                                                                         \
    } while (0)

#define OK(expr)                                                                                     \
    do {                                                                                             \
        int rc_ = (expr);                                                                            \
        if (rc_ != 0) {                                                                              \
            fprintf(stderr, "%s:%d: %s -> %s (%d)\n", __FILE__, __LINE__, #expr, tsdbc_strerror(rc_), rc_); \
            failures++;                                                                              \
        }                                                                                            \
    } while (0)

/* ------------------------------------------------------------------ tsdbd helper */

typedef struct srv {
    pid_t pid;
    int port;
    char dir[PATH_MAX];
    char portfile[PATH_MAX];
} srv;

static void srv_start(srv *s, const char *dir)
{
    memset(s, 0, sizeof *s);
    snprintf(s->dir, sizeof s->dir, "%s", dir);
    mkdir(dir, 0755);
    th_portfile(s->portfile, sizeof s->portfile, dir);

    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd";
    const char *io = getenv("TSDBD_IO");
    char follow[64];
    th_follow_me(follow, sizeof follow);

    pid_t pid = fork();
    if (pid == 0) {
        const char *argv[24];
        int i = 0;
        argv[i++] = "tsdbd";
        argv[i++] = "--dir";
        argv[i++] = dir;
        argv[i++] = "--port";
        argv[i++] = "0";
        argv[i++] = "--port-file";
        argv[i++] = s->portfile;
        argv[i++] = "--workers";
        argv[i++] = "2";
        argv[i++] = "--no-auth";
        argv[i++] = follow;
        if (io && *io) {
            argv[i++] = "--io";
            argv[i++] = io;
        }
        argv[i] = NULL;
        execv(bin, (char *const *)argv);
        perror("execv tsdbd");
        _exit(127);
    }
    if (pid < 0) {
        perror("fork");
        exit(2);
    }
    s->pid = pid;
    s->port = th_await(s->portfile, s->pid, 15000);
    if (s->port <= 0) {
        fprintf(stderr, "tsdbd failed to start (th_await=%d)\n", s->port);
        th_stop(s->pid, 3000, NULL);
        exit(2);
    }
}

static void safe_kill(pid_t pid, int sig)
{
    if (pid <= 0) {
        fprintf(stderr, "refusing to signal pid %d\n", (int)pid);
        exit(2);
    }
    kill(pid, sig);
}

static void srv_stop(srv *s)
{
    if (s->pid > 0) {
        int hung = 0;
        th_stop(s->pid, 10000, &hung);
        CHECK(!hung);
        s->pid = 0;
    }
    if (s->portfile[0])
        unlink(s->portfile);
}

static int connect_local(int port, tsdbc **out)
{
    return tsdbc_connect("127.0.0.1", port, out);
}

static void rm_rf(const char *path)
{
    struct stat st;
    if (lstat(path, &st) != 0)
        return;
    if (S_ISDIR(st.st_mode)) {
        DIR *d = opendir(path);
        if (d) {
            struct dirent *e;
            while ((e = readdir(d)) != NULL) {
                if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                    continue;
                char sub[PATH_MAX];
                if (snprintf(sub, sizeof sub, "%s/%s", path, e->d_name) < (int)sizeof sub)
                    rm_rf(sub);
            }
            closedir(d);
        }
        rmdir(path);
    } else {
        unlink(path);
    }
}

typedef struct val_collect {
    int64_t ts[256];
    double f64[256];
    int64_t i64[256];
    uint8_t b[256];
    uint32_t st[256];
    bool is_null[256];
    size_t n;
    tsdb_type type;
} val_collect;

static int collect_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    val_collect *c = ctx;
    c->type = v->type;
    for (size_t i = 0; i < n && c->n < 256; i++) {
        size_t k = c->n++;
        c->ts[k] = ts[i];
        c->is_null[k] = v->valid && !((v->valid[i >> 3] >> (i & 7)) & 1u);
        switch (v->type) {
        case TSDB_FLOAT32:
            c->f64[k] = ((const float *)v->values)[i];
            break;
        case TSDB_FLOAT64:
            c->f64[k] = ((const double *)v->values)[i];
            break;
        case TSDB_INT64:
            c->i64[k] = ((const int64_t *)v->values)[i];
            break;
        case TSDB_BOOL:
            c->b[k] = ((const uint8_t *)v->values)[i];
            break;
        case TSDB_STATE:
            c->st[k] = ((const uint32_t *)v->values)[i];
            break;
        }
    }
    return 0;
}

/* ------------------------------------------------------------------ tests */

static void join_path(char *buf, size_t cap, const char *dir, const char *sub)
{
    int n = snprintf(buf, cap, "%s/%s", dir, sub);
    if (n < 0 || (size_t)n >= cap) {
        fprintf(stderr, "path too long\n");
        exit(2);
    }
}

static void test_online_all_types_and_nulls(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t1_db");
    join_path(sdir, sizeof sdir, root, "t1_spool");
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 100;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* float32 with last-write-wins overwrite */
    int64_t ts1[] = {1000, 2000, 3000};
    float fv1[] = {1.5f, 2.5f, 3.5f};
    OK(tsdbc_spool_write(sp, "s.f32", ts1, fv1, 3));
    int64_t ts1b[] = {2000};
    float fv1b[] = {20.5f};
    OK(tsdbc_spool_write(sp, "s.f32", ts1b, fv1b, 1));

    /* float64 with null */
    int64_t ts2[] = {1000, 2000, 3000};
    double dv[] = {1.25, 0.0, 3.75};
    uint8_t valid2[] = {0x05}; /* bits 0 and 2 set; index 1 null */
    tsdb_values v2 = {.type = TSDB_FLOAT64, .values = dv, .valid = valid2};
    OK(tsdbc_spool_write_values(sp, "s.f64", NULL, ts2, &v2, 3));

    /* int64 with null */
    int64_t iv[] = {-42, 0, 9000000000000LL};
    tsdb_values v3 = {.type = TSDB_INT64, .values = iv, .valid = valid2};
    OK(tsdbc_spool_write_values(sp, "s.i64", NULL, ts2, &v3, 3));

    /* bool with null */
    uint8_t bv[] = {1, 0, 0};
    tsdb_values v4 = {.type = TSDB_BOOL, .values = bv, .valid = valid2};
    OK(tsdbc_spool_write_values(sp, "s.bool", NULL, ts2, &v4, 3));

    /* state */
    uint32_t stv[] = {1, 2, 1};
    tsdb_values v5 = {.type = TSDB_STATE, .values = stv, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "s.state", NULL, ts2, &v5, 3));

    /* empty write is a no-op */
    OK(tsdbc_spool_write(sp, "s.f32", NULL, NULL, 0));

    OK(tsdbc_spool_flush(sp, 10000));

    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.queued_records == 0);
    CHECK(st.queued_bytes == 0);
    CHECK(st.drained_records == 6);
    CHECK(st.dropped_records == 0);
    CHECK(st.rejected_records == 0);
    CHECK(st.connected == 1);

    tsdbc_spool_close(sp);

    /* Verify all 5 series directly via tsdbc */
    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));

    tsdb_sid id;
    val_collect vc;

    memset(&vc, 0, sizeof vc);
    OK(tsdbc_series(c, "s.f32", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 3 && vc.f64[0] == 1.5 && vc.f64[1] == 20.5 && vc.f64[2] == 3.5);

    memset(&vc, 0, sizeof vc);
    OK(tsdbc_series(c, "s.f64", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 3 && !vc.is_null[0] && vc.f64[0] == 1.25 && vc.is_null[1] && !vc.is_null[2] && vc.f64[2] == 3.75);

    memset(&vc, 0, sizeof vc);
    OK(tsdbc_series(c, "s.i64", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 3 && !vc.is_null[0] && vc.i64[0] == -42 && vc.is_null[1] && vc.i64[2] == 9000000000000LL);

    memset(&vc, 0, sizeof vc);
    OK(tsdbc_series(c, "s.bool", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 3 && !vc.is_null[0] && vc.b[0] == 1 && vc.is_null[1] && !vc.is_null[2] && vc.b[2] == 0);

    memset(&vc, 0, sizeof vc);
    OK(tsdbc_series(c, "s.state", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 3 && vc.st[0] == 1 && vc.st[1] == 2 && vc.st[2] == 1);

    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_online_all_types_and_nulls\n");
}

static void test_offline_spill_reopen_and_fresh_server(const char *root)
{
    char db1[PATH_MAX], db2[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(db1, sizeof db1, root, "t2_db1");
    join_path(db2, sizeof db2, root, "t2_db2");
    join_path(sdir, sizeof sdir, root, "t2_spool");

    /* Phase 1: Start server 1, write one batch so drainer caches SeriesId, then stop server 1 */
    srv s1;
    srv_start(&s1, db1);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s1.port);

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 256 * 1024;
    o.mem_bytes = 2048; /* tiny memory ring so writes quickly spill to disk */
    o.segment_bytes = 8192;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    int64_t t0 = 10000;
    float v0 = 1.0f;
    OK(tsdbc_spool_write(sp, "pump.flow", &t0, &v0, 1));
    OK(tsdbc_spool_flush(sp, 5000));

    /* Stop server 1 (outage begins) */
    srv_stop(&s1);

    /* Write 200 records while offline -> forces memory ring spill + multiple disk segments */
    for (int i = 0; i < 200; i++) {
        int64_t ts[10];
        float vals[10];
        for (int j = 0; j < 10; j++) {
            ts[j] = 20000 + (int64_t)i * 10 + j;
            vals[j] = (float)(i * 10 + j);
        }
        OK(tsdbc_spool_write(sp, "pump.flow", ts, vals, 10));
    }

    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.queued_records == 200);
    CHECK(st.disk_bytes > 0);
    CHECK(st.disk_segments >= 2);
    CHECK(st.mem_bytes == 0);

    /* Flush must time out quickly while server is down */
    CHECK(tsdbc_spool_flush(sp, 100) == TSDB_ERR_IO);

    /* Close spool while offline (simulates process shutdown during outage) */
    tsdbc_spool_close(sp);
    sp = NULL;

    /* Phase 2: Start a brand-new server 2 on a fresh DB (simulates DNS failover / new DB with fresh SeriesIds) */
    srv s2;
    srv_start(&s2, db2);
    /* Pre-create an unrelated series on s2 so "pump.flow" gets a DIFFERENT SeriesId than it had on s1! */
    tsdbc *c = NULL;
    OK(connect_local(s2.port, &c));
    tsdb_sid dummy;
    OK(tsdbc_series(c, "other.series.first", 1, &dummy));
    tsdbc_close(c);

    snprintf(addr, sizeof addr, "127.0.0.1:%d", s2.port);
    OK(tsdbc_spool_open(addr, &o, &sp));
    OK(tsdbc_spool_flush(sp, 10000));

    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.queued_records == 0);
    CHECK(st.queued_bytes == 0);
    CHECK(st.disk_segments == 0);
    CHECK(st.drained_records == 200);
    CHECK(st.corrupt_frames == 0);
    tsdbc_spool_close(sp);

    /* Verify all 2000 rows arrived intact and in order on s2 */
    OK(connect_local(s2.port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "pump.flow", 0, &id));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == 2000);
    if (pts.n == 2000) {
        CHECK(pts.ts[0] == 20000 && pts.values[0] == 0.0f);
        CHECK(pts.ts[1999] == 21999 && pts.values[1999] == 1999.0f);
    }
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s2);
    printf("PASS: test_offline_spill_reopen_and_fresh_server\n");
}

static void test_corrupt_tail_recovery(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t3_db");
    join_path(sdir, sizeof sdir, root, "t3_spool");

    /* Use unreachable port on loopback (bind+close a socket to pick a guaranteed closed port, or port 1) */
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.no_mem = 1; /* write directly to disk */
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

    for (int i = 0; i < 10; i++) {
        int64_t ts = 1000 + i;
        float v = (float)i;
        OK(tsdbc_spool_write(sp, "corrupt.test", &ts, &v, 1));
    }
    tsdbc_spool_close(sp);

    /* Corrupt the last byte of the segment file (bit-flip in last frame -> CRC32C mismatch) */
    char seg[PATH_MAX];
    join_path(seg, sizeof seg, sdir, "seg-0000000000000001.spool");
    int fd = open(seg, O_RDWR);
    CHECK(fd >= 0);
    if (fd >= 0) {
        struct stat st;
        CHECK(fstat(fd, &st) == 0 && st.st_size > 20);
        uint8_t b = 0;
        CHECK(pread(fd, &b, 1, st.st_size - 1) == 1);
        b ^= 0xffu;
        CHECK(pwrite(fd, &b, 1, st.st_size - 1) == 1);
        close(fd);
    }

    /* Reopen against a live server -> first 9 valid frames recover and drain, 10th truncated */
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    OK(tsdbc_spool_open(addr, &o, &sp));
    OK(tsdbc_spool_flush(sp, 10000));

    tsdbc_spool_stats sst;
    OK(tsdbc_spool_stats_get(sp, &sst));
    CHECK(sst.corrupt_frames == 1);
    CHECK(sst.drained_records == 9);
    CHECK(sst.queued_records == 0);
    tsdbc_spool_close(sp);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "corrupt.test", 0, &id));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == 9);
    if (pts.n == 9)
        CHECK(pts.ts[0] == 1000 && pts.ts[8] == 1008);
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_corrupt_tail_recovery\n");
}

static void test_drop_oldest_and_no_resurrect(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t4_db");
    join_path(sdir, sizeof sdir, root, "t4_spool");

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 2048;
    o.mem_bytes = 512;
    o.segment_bytes = 4096;
    o.full_policy = TSDBC_SPOOL_DROP_OLDEST;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

    /* Each 10-row float32 record is 8 + 20 + 8 + 80 + 40 = 156 bytes -> 50 records = 7800 bytes > 2048 */
    for (int i = 0; i < 50; i++) {
        int64_t ts[10];
        float vals[10];
        for (int j = 0; j < 10; j++) {
            ts[j] = 1000 + i * 10 + j;
            vals[j] = (float)(i * 10 + j);
        }
        OK(tsdbc_spool_write(sp, "drop.test", ts, vals, 10));
    }

    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.queued_bytes <= 2048);
    CHECK(st.dropped_records > 0);
    CHECK(st.queued_records + st.dropped_records == 50);
    uint64_t kept = st.queued_records;

    /* Close and reopen against live server: dropped records MUST NOT resurrect! */
    tsdbc_spool_close(sp);

    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    OK(tsdbc_spool_open(addr, &o, &sp));
    OK(tsdbc_spool_flush(sp, 10000));
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.drained_records == kept);
    CHECK(st.queued_records == 0);
    tsdbc_spool_close(sp);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "drop.test", 0, &id));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == kept * 10);
    if (pts.n > 0)
        CHECK(pts.ts[pts.n - 1] == 1000 + 499); /* newest records survived */
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_drop_oldest_and_no_resurrect\n");
}

typedef struct block_writer_ctx {
    tsdbc_spool *sp;
    int rc;
    int started;
    int done;
    pthread_mutex_t mu;
    pthread_cond_t cv;
} block_writer_ctx;

static void *block_writer_fn(void *arg)
{
    block_writer_ctx *ctx = arg;
    pthread_mutex_lock(&ctx->mu);
    ctx->started = 1;
    pthread_cond_signal(&ctx->cv);
    pthread_mutex_unlock(&ctx->mu);

    int64_t ts[10];
    float vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = 50000 + i;
        vals[i] = (float)i;
    }
    ctx->rc = tsdbc_spool_write(ctx->sp, "block.test", ts, vals, 10);

    pthread_mutex_lock(&ctx->mu);
    ctx->done = 1;
    pthread_cond_signal(&ctx->cv);
    pthread_mutex_unlock(&ctx->mu);
    return NULL;
}

static void test_block_policy_unblocks_on_close_and_drain(const char *root)
{
    char sdir[PATH_MAX];
    join_path(sdir, sizeof sdir, root, "t5_spool");

    /* Part A: blocked writer wakes with TSDB_ERR_STOPPED on close() */
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 300;
    o.mem_bytes = 300;
    o.full_policy = TSDBC_SPOOL_BLOCK;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

    int64_t ts[10];
    float vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = 1000 + i;
        vals[i] = (float)i;
    }
    /* First write fits (~158 bytes <= 300); second write exceeds 300 and must block */
    OK(tsdbc_spool_write(sp, "block.test", ts, vals, 10));

    block_writer_ctx ctx = {.sp = sp, .rc = 0};
    pthread_mutex_init(&ctx.mu, NULL);
    pthread_cond_init(&ctx.cv, NULL);
    pthread_t th;
    pthread_create(&th, NULL, block_writer_fn, &ctx);

    pthread_mutex_lock(&ctx.mu);
    while (!ctx.started)
        pthread_cond_wait(&ctx.cv, &ctx.mu);
    pthread_mutex_unlock(&ctx.mu);
    usleep(50000); /* give writer time to enter cond_wait */

    pthread_mutex_lock(&ctx.mu);
    CHECK(!ctx.done); /* still blocked */
    pthread_mutex_unlock(&ctx.mu);

    tsdbc_spool_close(sp);
    pthread_join(th, NULL);
    CHECK(ctx.done);
    CHECK(ctx.rc == TSDB_ERR_STOPPED);
    pthread_cond_destroy(&ctx.cv);
    pthread_mutex_destroy(&ctx.mu);

    /* Part B: blocked writer unblocks and succeeds when server resumes draining */
    char dbdir[PATH_MAX], sdir2[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t5b_db");
    join_path(sdir2, sizeof sdir2, root, "t5b_spool");
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

    tsdbc_spool_options o2;
    tsdbc_spool_options_init(&o2);
    o2.spool_dir = sdir2;
    o2.max_bytes = 300;
    o2.mem_bytes = 300;
    o2.full_policy = TSDBC_SPOOL_BLOCK;
    o2.initial_backoff_ms = 20;
    o2.max_backoff_ms = 80;
    o2.connect.connect_ms = 200;

    OK(tsdbc_spool_open(addr, &o2, &sp));
    /* Pause tsdbd so the drainer cannot receive ACKs and the spool fills up */
    safe_kill(s.pid, SIGSTOP);
    /* Write 1st record (~158 bytes) and 2nd record (blocks once 1st hasn't been acked) */
    OK(tsdbc_spool_write(sp, "block.test", ts, vals, 10));

    block_writer_ctx ctx2 = {.sp = sp, .rc = -999};
    pthread_mutex_init(&ctx2.mu, NULL);
    pthread_cond_init(&ctx2.cv, NULL);
    pthread_create(&th, NULL, block_writer_fn, &ctx2);

    pthread_mutex_lock(&ctx2.mu);
    while (!ctx2.started)
        pthread_cond_wait(&ctx2.cv, &ctx2.mu);
    pthread_mutex_unlock(&ctx2.mu);
    usleep(50000);
    pthread_mutex_lock(&ctx2.mu);
    CHECK(!ctx2.done);
    pthread_mutex_unlock(&ctx2.mu);

    /* Resume tsdbd -> drainer drains 1st record, frees space, 2nd writer unblocks and drains */
    safe_kill(s.pid, SIGCONT);
    pthread_join(th, NULL);
    CHECK(ctx2.done);
    CHECK(ctx2.rc == 0);
    OK(tsdbc_spool_flush(sp, 10000));
    tsdbc_spool_close(sp);
    pthread_cond_destroy(&ctx2.cv);
    pthread_mutex_destroy(&ctx2.mu);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "block.test", 0, &id));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == 20);
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_block_policy_unblocks_on_close_and_drain\n");
}

static void test_permanent_error_rejection_and_lock_and_validation(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t6_db");
    join_path(sdir, sizeof sdir, root, "t6_spool");
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

    /* Pre-create "typed.s" as INT64 */
    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    OK(tsdbc_series_create(c, "typed.s", TSDB_INT64, NULL, &id));
    tsdbc_close(c);

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 64 * 1024;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* Second open on same spool_dir must return TSDB_ERR_LOCKED */
    tsdbc_spool *sp2 = NULL;
    CHECK(tsdbc_spool_open(addr, &o, &sp2) == TSDB_ERR_LOCKED);
    CHECK(sp2 == NULL);

    /* Validation checks */
    int64_t bad_ts = TSDB_TS_MAX;
    float fv = 1.0f;
    CHECK(tsdbc_spool_write(sp, "", &bad_ts, &fv, 1) == TSDB_ERR_INVALID);
    CHECK(tsdbc_spool_write(sp, "ok", &bad_ts, &fv, 1) == TSDB_ERR_INVALID);

    /* Write wrong type (FLOAT32) to INT64 series -> permanently rejected, must NOT block next valid write */
    int64_t t1 = 1000;
    OK(tsdbc_spool_write(sp, "typed.s", &t1, &fv, 1));
    int64_t t2 = 2000;
    int64_t iv = 77;
    tsdb_values v = {.type = TSDB_INT64, .values = &iv, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "typed.s", NULL, &t2, &v, 1));

    OK(tsdbc_spool_flush(sp, 10000));
    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.rejected_records == 1);
    CHECK(st.drained_records == 1);
    CHECK(st.queued_records == 0);
    tsdbc_spool_close(sp);

    OK(connect_local(s.port, &c));
    val_collect vc;
    memset(&vc, 0, sizeof vc);
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, collect_cb, &vc));
    CHECK(vc.n == 1 && vc.ts[0] == 2000 && vc.i64[0] == 77);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_permanent_error_rejection_and_lock_and_validation\n");
}

typedef struct mt_arg {
    tsdbc_spool *sp;
    int tid;
} mt_arg;

static void *mt_writer(void *arg)
{
    mt_arg *a = arg;
    char name[32];
    snprintf(name, sizeof name, "mt.s%d", a->tid);
    for (int i = 0; i < 100; i++) {
        int64_t ts = 1000 + (int64_t)i;
        float v = (float)(a->tid * 1000 + i);
        int rc = tsdbc_spool_write(a->sp, name, &ts, &v, 1);
        if (rc != 0)
            failures++;
    }
    return NULL;
}

static void test_multithreaded_writers(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t7_db");
    join_path(sdir, sizeof sdir, root, "t7_spool");
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 1024 * 1024;
    o.mem_bytes = 4096;
    o.full_policy = TSDBC_SPOOL_BLOCK;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    pthread_t th[4];
    mt_arg args[4];
    for (int i = 0; i < 4; i++) {
        args[i].sp = sp;
        args[i].tid = i;
        pthread_create(&th[i], NULL, mt_writer, &args[i]);
    }
    for (int i = 0; i < 4; i++)
        pthread_join(th[i], NULL);

    OK(tsdbc_spool_flush(sp, 10000));
    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.drained_records == 400);
    CHECK(st.queued_records == 0);
    tsdbc_spool_close(sp);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    for (int i = 0; i < 4; i++) {
        char name[32];
        snprintf(name, sizeof name, "mt.s%d", i);
        tsdb_sid id;
        OK(tsdbc_series(c, name, 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 100);
        free(pts.ts);
        free(pts.values);
    }
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_multithreaded_writers\n");
}

static void test_failed_rotation_recovers(const char *root)
{
    if (geteuid() == 0) {
        printf("SKIP: test_failed_rotation_recovers (running as root)\n");
        return;
    }
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t8_db");
    join_path(sdir, sizeof sdir, root, "t8_spool");

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.no_mem = 1;
    o.max_bytes = 256 * 1024;
    o.segment_bytes = 4096;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

    /* Write 20 records (~3120 bytes) into segment 1 */
    int64_t ts[10];
    float vals[10];
    for (int i = 0; i < 20; i++) {
        for (int j = 0; j < 10; j++) {
            ts[j] = 1000 + i * 10 + j;
            vals[j] = (float)(i * 10 + j);
        }
        OK(tsdbc_spool_write(sp, "rot.test", ts, vals, 10));
    }

    /* Make spool_dir read-only so creating segment 2 fails; write enough to trigger rotation */
    CHECK(chmod(sdir, 0555) == 0);
    int saw_io = 0;
    for (int i = 20; i < 40; i++) {
        for (int j = 0; j < 10; j++) {
            ts[j] = 1000 + i * 10 + j;
            vals[j] = (float)(i * 10 + j);
        }
        int rc = tsdbc_spool_write(sp, "rot.test", ts, vals, 10);
        if (rc == TSDB_ERR_IO) {
            saw_io = 1;
            break;
        }
        CHECK(rc == 0);
    }
    CHECK(saw_io == 1);

    /* Restore permissions: subsequent write (smaller or rotating) MUST succeed and NOT stall on EBADF */
    CHECK(chmod(sdir, 0755) == 0);
    int64_t final_ts = 99999;
    float final_v = 42.0f;
    OK(tsdbc_spool_write(sp, "rot.test", &final_ts, &final_v, 1));
    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    uint64_t expected_recs = st.queued_records;
    tsdbc_spool_close(sp);

    /* Reopen against a live server and verify everything drains cleanly */
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;
    OK(tsdbc_spool_open(addr, &o, &sp));
    OK(tsdbc_spool_flush(sp, 10000));
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.drained_records == expected_recs);
    CHECK(st.queued_records == 0);
    tsdbc_spool_close(sp);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    OK(tsdbc_series(c, "rot.test", 0, &id));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n > 0 && pts.ts[pts.n - 1] == 99999 && pts.values[pts.n - 1] == 42.0f);
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_failed_rotation_recovers\n");
}

int main(int argc, char **argv)
{
    th_watchdog("test_spool", 120);
    const char *base = argc > 1 ? argv[1] : "/tmp";
    char root[PATH_MAX];
    snprintf(root, sizeof root, "%s/tsdb_test_spool_%d", base, (int)getpid());
    rm_rf(root);
    mkdir(root, 0755);

    test_online_all_types_and_nulls(root);
    test_offline_spill_reopen_and_fresh_server(root);
    test_corrupt_tail_recovery(root);
    test_drop_oldest_and_no_resurrect(root);
    test_block_policy_unblocks_on_close_and_drain(root);
    test_permanent_error_rejection_and_lock_and_validation(root);
    test_multithreaded_writers(root);
    test_failed_rotation_recovers(root);

    rm_rf(root);
    if (failures) {
        fprintf(stderr, "test_spool: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_spool: all passed\n");
    return 0;
}
