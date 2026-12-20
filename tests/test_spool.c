/* SPDX-License-Identifier: AGPL-3.0-only */
/* End-to-end and durability tests for the C client offline disk spool (client/tsdb_spool.c). */
#define _GNU_SOURCE

#include "tsdb_spool.h"
#include "tsdb_protocol.h"
#include "harness.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <math.h>
#include <netinet/in.h>
#include <pthread.h>
#include <spawn.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;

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

static uint32_t test_crc32c(const uint8_t *buf, size_t len)
{
    uint32_t c = 0xffffffffu;
    for (size_t i = 0; i < len; i++) {
        c ^= buf[i];
        for (int j = 0; j < 8; j++)
            c = (c & 1u) ? (0x82f63b78u ^ (c >> 1)) : (c >> 1);
    }
    return c ^ 0xffffffffu;
}

static void put_u32_le_t(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)(v & 0xffu);
    p[1] = (uint8_t)((v >> 8) & 0xffu);
    p[2] = (uint8_t)((v >> 16) & 0xffu);
    p[3] = (uint8_t)((v >> 24) & 0xffu);
}

static uint32_t get_u32_le_t(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void put_u64_le_t(uint8_t *p, uint64_t v)
{
    put_u32_le_t(p, (uint32_t)(v & 0xffffffffu));
    put_u32_le_t(p + 4, (uint32_t)(v >> 32));
}

typedef struct dyn_collect {
    int64_t *ts;
    float *f32;
    double *f64;
    int64_t *i64;
    uint8_t *b;
    uint32_t *st;
    uint8_t *is_null;
    size_t n;
    size_t cap;
    tsdb_type type;
} dyn_collect;

static void dyn_collect_free(dyn_collect *c)
{
    free(c->ts);
    free(c->f32);
    free(c->f64);
    free(c->i64);
    free(c->b);
    free(c->st);
    free(c->is_null);
    memset(c, 0, sizeof *c);
}

static int dyn_collect_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    dyn_collect *c = ctx;
    c->type = v->type;
    if (c->n + n > c->cap) {
        size_t nc = c->cap ? c->cap * 2 : 256;
        while (nc < c->n + n)
            nc *= 2;
        c->ts = realloc(c->ts, nc * sizeof *c->ts);
        c->f32 = realloc(c->f32, nc * sizeof *c->f32);
        c->f64 = realloc(c->f64, nc * sizeof *c->f64);
        c->i64 = realloc(c->i64, nc * sizeof *c->i64);
        c->b = realloc(c->b, nc * sizeof *c->b);
        c->st = realloc(c->st, nc * sizeof *c->st);
        c->is_null = realloc(c->is_null, nc * sizeof *c->is_null);
        c->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        size_t k = c->n++;
        c->ts[k] = ts[i];
        c->is_null[k] = (v->valid && !((v->valid[i >> 3] >> (i & 7)) & 1u)) ? 1u : 0u;
        switch (v->type) {
        case TSDB_FLOAT32:
            c->f32[k] = ((const float *)v->values)[i];
            break;
        case TSDB_FLOAT64:
            c->f64[k] = ((const double *)v->values)[i];
            break;
        case TSDB_INT64:
        case TSDB_COUNTER:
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

static uint64_t xorshift64(uint64_t *s)
{
    uint64_t x = *s;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *s = x;
    return x;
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
        case TSDB_COUNTER:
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
    {
        tsdbc *pre = NULL;
        tsdb_sid pre_id = 0;
        OK(connect_local(s.port, &pre));
        OK(tsdbc_series_create_ex(pre, "s.f32", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
        tsdbc_close(pre);
    }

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
    CHECK(st.disk_segments >= 1);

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
    o.compression = 0;
    o.compression_set = 1;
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
    o.compression = 0;
    o.compression_set = 1;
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
    o2.compression = 0;
    o2.compression_set = 1;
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
    {
        tsdbc *pre = NULL;
        OK(connect_local(s.port, &pre));
        for (int i = 0; i < 4; i++) {
            char name[32];
            tsdb_sid pre_id = 0;
            snprintf(name, sizeof name, "mt.s%d", i);
            OK(tsdbc_series_create_ex(pre, name, TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
        }
        tsdbc_close(pre);
    }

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
    o.compression = 0;
    o.compression_set = 1;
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

static void test_compression_ratios_and_batch_spill(const char *root)
{
    char dbdir[PATH_MAX], sdir_raw[PATH_MAX], sdir_cmp[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t9_db");
    join_path(sdir_raw, sizeof sdir_raw, root, "t9_raw");
    join_path(sdir_cmp, sizeof sdir_cmp, root, "t9_cmp");

    /* Compare uncompressed vs compressed disk footprint across all 5 types + nulls for:
     *  (A) bulk writes (FLAG_PACKED): float32, float64+nulls, int64+nulls, bool+nulls, state
     *  (B) 1,000 interleaved 1-row writes across 10 sensors of all 5 types (FLAG_BATCH spill) */
    tsdbc_spool_options oraw, ocmp;
    tsdbc_spool_options_init(&oraw);
    oraw.spool_dir = sdir_raw;
    oraw.mem_bytes = 16384;
    oraw.compression = 0;
    oraw.compression_set = 1;
    oraw.initial_backoff_ms = 5000;
    oraw.max_backoff_ms = 5000;

    tsdbc_spool_options_init(&ocmp);
    CHECK(ocmp.compression == -1);
    ocmp.spool_dir = sdir_cmp;
    ocmp.mem_bytes = 16384;
    ocmp.initial_backoff_ms = 5000;
    ocmp.max_backoff_ms = 5000;

    tsdbc_spool *sp_raw = NULL, *sp_cmp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &oraw, &sp_raw));
    OK(tsdbc_spool_open("127.0.0.1:1", &ocmp, &sp_cmp));

    const size_t N = 2000;
    int64_t *ts = malloc(N * sizeof *ts);
    float *f32 = malloc(N * sizeof *f32);
    double *f64 = malloc(N * sizeof *f64);
    int64_t *i64 = malloc(N * sizeof *i64);
    uint8_t *b = malloc(N);
    uint32_t *st_vals = malloc(N * sizeof *st_vals);
    uint8_t *valid = calloc((N + 7) / 8, 1);
    for (size_t i = 0; i < N; i++) {
        ts[i] = 1700000000000LL + (int64_t)i * 1000LL + (int64_t)((i * 7) % 5) - 2; /* jittered 1 Hz clock */
        f32[i] = 4.20f + 0.01f * (float)(i % 10);
        f64[i] = -123.456789 + 0.0001 * (double)i;
        i64[i] = 1000000LL + (int64_t)i * 5LL - ((i % 13 == 0) ? 500LL : 0LL);
        b[i] = (uint8_t)((i / 50) & 1u);
        st_vals[i] = (uint32_t)(1u + (i % 4u));
        if (i % 17 != 0)
            valid[i >> 3] |= (uint8_t)(1u << (i & 7u));
    }
    tsdb_values vf64 = {.type = TSDB_FLOAT64, .values = f64, .valid = valid};
    tsdb_values vi = {.type = TSDB_INT64, .values = i64, .valid = valid};
    tsdb_values vb = {.type = TSDB_BOOL, .values = b, .valid = valid};
    tsdb_values vst = {.type = TSDB_STATE, .values = st_vals, .valid = NULL};

    OK(tsdbc_spool_write(sp_raw, "bulk.f32", ts, f32, N));
    OK(tsdbc_spool_write_values(sp_raw, "bulk.f64", NULL, ts, &vf64, N));
    OK(tsdbc_spool_write_values(sp_raw, "bulk.i64", NULL, ts, &vi, N));
    OK(tsdbc_spool_write_values(sp_raw, "bulk.bool", NULL, ts, &vb, N));
    OK(tsdbc_spool_write_values(sp_raw, "bulk.state", NULL, ts, &vst, N));

    OK(tsdbc_spool_write(sp_cmp, "bulk.f32", ts, f32, N));
    OK(tsdbc_spool_write_values(sp_cmp, "bulk.f64", NULL, ts, &vf64, N));
    OK(tsdbc_spool_write_values(sp_cmp, "bulk.i64", NULL, ts, &vi, N));
    OK(tsdbc_spool_write_values(sp_cmp, "bulk.bool", NULL, ts, &vb, N));
    OK(tsdbc_spool_write_values(sp_cmp, "bulk.state", NULL, ts, &vst, N));

    /* Interleaved 1-row writes across 10 series covering all 5 types + nulls -> compressed FLAG_BATCH spills */
    for (int i = 0; i < 1000; i++) {
        int sidx = i % 10;
        int row = i / 10;
        char nm[32];
        snprintf(nm, sizeof nm, "edge.sensor_%d", sidx);
        int64_t t1 = 1700000000000LL + (int64_t)row * 1000LL;
        uint8_t vbit = (row % 11 == 0) ? 0u : 1u;
        if (sidx < 2) {
            float v1 = 20.0f + 0.25f * (float)sidx + 0.01f * (float)(row % 4);
            OK(tsdbc_spool_write(sp_raw, nm, &t1, &v1, 1));
            OK(tsdbc_spool_write(sp_cmp, nm, &t1, &v1, 1));
        } else if (sidx < 4) {
            double v1 = 100.5 + (double)row * 0.125;
            tsdb_values vv = {.type = TSDB_FLOAT64, .values = &v1, .valid = &vbit};
            OK(tsdbc_spool_write_values(sp_raw, nm, NULL, &t1, &vv, 1));
            OK(tsdbc_spool_write_values(sp_cmp, nm, NULL, &t1, &vv, 1));
        } else if (sidx < 6) {
            int64_t v1 = -5000LL + (int64_t)row * 7LL;
            tsdb_values vv = {.type = TSDB_INT64, .values = &v1, .valid = &vbit};
            OK(tsdbc_spool_write_values(sp_raw, nm, NULL, &t1, &vv, 1));
            OK(tsdbc_spool_write_values(sp_cmp, nm, NULL, &t1, &vv, 1));
        } else if (sidx < 8) {
            uint8_t v1 = (uint8_t)(row & 1);
            tsdb_values vv = {.type = TSDB_BOOL, .values = &v1, .valid = &vbit};
            OK(tsdbc_spool_write_values(sp_raw, nm, NULL, &t1, &vv, 1));
            OK(tsdbc_spool_write_values(sp_cmp, nm, NULL, &t1, &vv, 1));
        } else {
            uint32_t v1 = (uint32_t)(1 + (row % 3));
            tsdb_values vv = {.type = TSDB_STATE, .values = &v1, .valid = NULL};
            OK(tsdbc_spool_write_values(sp_raw, nm, NULL, &t1, &vv, 1));
            OK(tsdbc_spool_write_values(sp_cmp, nm, NULL, &t1, &vv, 1));
        }
    }

    tsdbc_spool_close(sp_raw);
    tsdbc_spool_close(sp_cmp);

    /* Measure actual on-disk bytes offline first so the drainer cannot race with the measurement */
    OK(tsdbc_spool_open("127.0.0.1:1", &oraw, &sp_raw));
    tsdbc_spool_stats st_raw;
    OK(tsdbc_spool_stats_get(sp_raw, &st_raw));
    tsdbc_spool_close(sp_raw);

    OK(tsdbc_spool_open("127.0.0.1:1", &ocmp, &sp_cmp));
    tsdbc_spool_stats st_cmp_before;
    OK(tsdbc_spool_stats_get(sp_cmp, &st_cmp_before));
    tsdbc_spool_close(sp_cmp);

    printf("  compression: raw=%llu B, compressed=%llu B (%.2fx smaller)\n",
           (unsigned long long)st_raw.disk_bytes, (unsigned long long)st_cmp_before.disk_bytes,
           (double)st_raw.disk_bytes / (double)(st_cmp_before.disk_bytes ? st_cmp_before.disk_bytes : 1));
    CHECK(st_cmp_before.queued_records == 1005);
    CHECK(st_cmp_before.disk_bytes * 5 < st_raw.disk_bytes); /* at least 5x smaller on disk */

    /* Now drain compressed spool into live tsdbd and verify EVERY row and null of all 5 types */
    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
    ocmp.initial_backoff_ms = 20;
    ocmp.max_backoff_ms = 80;
    OK(tsdbc_spool_open(addr, &ocmp, &sp_cmp));
    OK(tsdbc_spool_flush(sp_cmp, 10000));
    tsdbc_spool_stats st_cmp_after;
    OK(tsdbc_spool_stats_get(sp_cmp, &st_cmp_after));
    CHECK(st_cmp_after.drained_records == 1005);
    CHECK(st_cmp_after.queued_records == 0);
    CHECK(st_cmp_after.corrupt_frames == 0);
    tsdbc_spool_close(sp_cmp);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id;
    dyn_collect dc = {0};

    /* Verify bulk.f32 (every row) */
    OK(tsdbc_series(c, "bulk.f32", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
    CHECK(dc.n == N);
    for (size_t i = 0; i < dc.n && i < N; i++)
        CHECK(dc.ts[i] == ts[i] && !dc.is_null[i] && dc.f32[i] == f32[i]);
    dyn_collect_free(&dc);

    /* Verify bulk.f64 (every row + null) */
    OK(tsdbc_series(c, "bulk.f64", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
    CHECK(dc.n == N);
    for (size_t i = 0; i < dc.n && i < N; i++) {
        bool want_null = (i % 17 == 0);
        CHECK(dc.ts[i] == ts[i] && (dc.is_null[i] != 0) == want_null);
        if (!want_null)
            CHECK(dc.f64[i] == f64[i]);
    }
    dyn_collect_free(&dc);

    /* Verify bulk.i64 (every row + null) */
    OK(tsdbc_series(c, "bulk.i64", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
    CHECK(dc.n == N);
    for (size_t i = 0; i < dc.n && i < N; i++) {
        bool want_null = (i % 17 == 0);
        CHECK(dc.ts[i] == ts[i] && (dc.is_null[i] != 0) == want_null);
        if (!want_null)
            CHECK(dc.i64[i] == i64[i]);
    }
    dyn_collect_free(&dc);

    /* Verify bulk.bool (every row + null) */
    OK(tsdbc_series(c, "bulk.bool", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
    CHECK(dc.n == N);
    for (size_t i = 0; i < dc.n && i < N; i++) {
        bool want_null = (i % 17 == 0);
        CHECK(dc.ts[i] == ts[i] && (dc.is_null[i] != 0) == want_null);
        if (!want_null)
            CHECK(dc.b[i] == b[i]);
    }
    dyn_collect_free(&dc);

    /* Verify bulk.state (every row) */
    OK(tsdbc_series(c, "bulk.state", 0, &id));
    OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
    CHECK(dc.n == N);
    for (size_t i = 0; i < dc.n && i < N; i++)
        CHECK(dc.ts[i] == ts[i] && !dc.is_null[i] && dc.st[i] == st_vals[i]);
    dyn_collect_free(&dc);

    /* Verify all 5 types through FLAG_BATCH spills (sensors 0, 2, 4, 6, 8) */
    int check_sidx[] = {0, 2, 4, 6, 8};
    for (size_t k = 0; k < 5; k++) {
        int sidx = check_sidx[k];
        char nm[32];
        snprintf(nm, sizeof nm, "edge.sensor_%d", sidx);
        OK(tsdbc_series(c, nm, 0, &id));
        OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
        CHECK(dc.n == 100);
        for (size_t row = 0; row < dc.n && row < 100; row++) {
            int64_t want_t = 1700000000000LL + (int64_t)row * 1000LL;
            bool want_null = (sidx >= 2 && sidx < 8 && (row % 11 == 0));
            CHECK(dc.ts[row] == want_t && (dc.is_null[row] != 0) == want_null);
            if (!want_null) {
                if (sidx == 0)
                    CHECK(dc.f32[row] == 20.0f + 0.01f * (float)(row % 4));
                else if (sidx == 2)
                    CHECK(dc.f64[row] == 100.5 + (double)row * 0.125);
                else if (sidx == 4)
                    CHECK(dc.i64[row] == -5000LL + (int64_t)row * 7LL);
                else if (sidx == 6)
                    CHECK(dc.b[row] == (uint8_t)(row & 1));
                else
                    CHECK(dc.st[row] == (uint32_t)(1 + (row % 3)));
            }
        }
        dyn_collect_free(&dc);
    }

    free(ts);
    free(f32);
    free(f64);
    free(i64);
    free(b);
    free(st_vals);
    free(valid);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_compression_ratios_and_batch_spill\n");
}

static void test_compressed_policies_and_rotation(const char *root)
{
    /* Exercises DropOldest, Block, corrupt-tail recovery, and failed rotation with DEFAULT compression = -1. */
    uint64_t rng = 0x123456789abcdef1ull;

    /* 1. DropOldest with compression = -1 (default) + FLAG_BATCH spills -> no resurrection on reopen */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t10_drop_db");
        join_path(sdir, sizeof sdir, root, "t10_drop_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o); /* compression defaults to -1 */
        o.spool_dir = sdir;
        o.max_bytes = 2048;
        o.mem_bytes = 512;
        o.segment_bytes = 4096;
        o.full_policy = TSDBC_SPOOL_DROP_OLDEST;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        /* Pseudo-random values across 60 records exceed 2048 B even after ZSTD */
        for (int i = 0; i < 60; i++) {
            int64_t ts[16];
            int64_t iv[16];
            for (int j = 0; j < 16; j++) {
                ts[j] = 10000 + (int64_t)i * 100 + j * 3 + (int64_t)(xorshift64(&rng) % 2);
                iv[j] = (int64_t)xorshift64(&rng);
            }
            tsdb_values vv = {.type = TSDB_INT64, .values = iv, .valid = NULL};
            OK(tsdbc_spool_write_values(sp, "drop.cmp", NULL, ts, &vv, 16));
        }
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.queued_bytes <= 2048);
        CHECK(st.dropped_records > 0);
        CHECK(st.queued_records + st.dropped_records == 60);
        uint64_t kept = st.queued_records;
        tsdbc_spool_close(sp);

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == kept);
        CHECK(st.queued_records == 0);
        tsdbc_spool_close(sp);
        srv_stop(&s);
    }

    /* 2. Corrupt tail on compressed FLAG_PACKED segment (default compression = -1) */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t10_ctail_db");
        join_path(sdir, sizeof sdir, root, "t10_ctail_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.no_mem = 1;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 0; i < 8; i++) {
            int64_t ts[20];
            float fv[20];
            for (int j = 0; j < 20; j++) {
                ts[j] = 1000 + i * 20 + j;
                fv[j] = 10.0f + (float)(j % 3);
            }
            OK(tsdbc_spool_write(sp, "ctail.cmp", ts, fv, 20));
        }
        tsdbc_spool_close(sp);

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

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats sst;
        OK(tsdbc_spool_stats_get(sp, &sst));
        CHECK(sst.corrupt_frames == 1);
        CHECK(sst.drained_records == 7);
        CHECK(sst.queued_records == 0);
        tsdbc_spool_close(sp);
        srv_stop(&s);
    }

    /* 3. Block policy wakeup on close() with default compression = -1 (with FLAG_BATCH spills) */
    {
        char sdir[PATH_MAX];
        join_path(sdir, sizeof sdir, root, "t10_blk_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.max_bytes = 350;
        o.mem_bytes = 120;
        o.full_policy = TSDBC_SPOOL_BLOCK;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        /* Each 1-row int64 frame is 51 B -> spills as FLAG_BATCH every ~3 writes; never blocks main thread */
        for (int k = 0; k < 30; k++) {
            tsdbc_spool_stats sst;
            OK(tsdbc_spool_stats_get(sp, &sst));
            if (sst.queued_bytes + 51 > 350)
                break;
            int64_t t1 = 5000 + k * 10;
            int64_t iv1 = (int64_t)xorshift64(&rng);
            tsdb_values v1 = {.type = TSDB_INT64, .values = &iv1, .valid = NULL};
            OK(tsdbc_spool_write_values(sp, "blk.cmp", NULL, &t1, &v1, 1));
        }

        /* block_writer_fn writes 10 float32 rows (~75 B compressed), which exceeds remaining <= 50 B */
        block_writer_ctx ctx = {.sp = sp, .rc = 0};
        pthread_mutex_init(&ctx.mu, NULL);
        pthread_cond_init(&ctx.cv, NULL);
        pthread_t th;
        pthread_create(&th, NULL, block_writer_fn, &ctx);
        pthread_mutex_lock(&ctx.mu);
        while (!ctx.started)
            pthread_cond_wait(&ctx.cv, &ctx.mu);
        pthread_mutex_unlock(&ctx.mu);
        usleep(50000);
        pthread_mutex_lock(&ctx.mu);
        CHECK(!ctx.done);
        pthread_mutex_unlock(&ctx.mu);

        tsdbc_spool_close(sp);
        pthread_join(th, NULL);
        CHECK(ctx.done && ctx.rc == TSDB_ERR_STOPPED);
        pthread_cond_destroy(&ctx.cv);
        pthread_mutex_destroy(&ctx.mu);
    }

    /* 4. Failed rotation recovery with default compression = -1 */
    if (geteuid() != 0) {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t10_rot_db");
        join_path(sdir, sizeof sdir, root, "t10_rot_sp");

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
        int64_t rts[32];
        int64_t riv[32];
        for (int i = 0; i < 10; i++) {
            for (int j = 0; j < 32; j++) {
                rts[j] = 1000 + i * 32 + j;
                riv[j] = (int64_t)xorshift64(&rng);
            }
            tsdb_values rv = {.type = TSDB_INT64, .values = riv, .valid = NULL};
            OK(tsdbc_spool_write_values(sp, "rot.cmp", NULL, rts, &rv, 32));
        }

        CHECK(chmod(sdir, 0555) == 0);
        int saw_io = 0;
        for (int i = 10; i < 40; i++) {
            for (int j = 0; j < 32; j++) {
                rts[j] = 1000 + i * 32 + j;
                riv[j] = (int64_t)xorshift64(&rng);
            }
            tsdb_values rv = {.type = TSDB_INT64, .values = riv, .valid = NULL};
            int rc = tsdbc_spool_write_values(sp, "rot.cmp", NULL, rts, &rv, 32);
            if (rc == TSDB_ERR_IO) {
                saw_io = 1;
                break;
            }
            CHECK(rc == 0);
        }
        CHECK(saw_io == 1);
        CHECK(chmod(sdir, 0755) == 0);

        int64_t ft = 999999;
        int64_t fv = 123456;
        tsdb_values fvv = {.type = TSDB_INT64, .values = &fv, .valid = NULL};
        OK(tsdbc_spool_write_values(sp, "rot.cmp", NULL, &ft, &fvv, 1));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        uint64_t want_recs = st.queued_records;
        tsdbc_spool_close(sp);

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == want_recs && st.queued_records == 0);
        tsdbc_spool_close(sp);
        srv_stop(&s);
    }

    printf("PASS: test_compressed_policies_and_rotation\n");
}

/* Minimal TCP stub speaking tsdb protocol v12: returns TSDB_ERR_CORRUPT (-3) for the first
 * `fail_inserts` INSERT/INSERT_VALUES frames, then accepts all subsequent inserts with status 0. */
typedef struct stub_corrupt_srv {
    int listen_fd;
    int port;
    int fail_inserts;
    int inserts_failed;
    int inserts_ok;
    int stop;
    pthread_mutex_t mu;
    pthread_t th;
} stub_corrupt_srv;

static bool read_all_sock(int fd, uint8_t *buf, size_t n)
{
    size_t got = 0;
    while (got < n) {
        ssize_t r = read(fd, buf + got, n - got);
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return false;
        got += (size_t)r;
    }
    return true;
}

static bool write_all_sock(int fd, const uint8_t *buf, size_t n)
{
    size_t sent = 0;
    while (sent < n) {
        ssize_t w = write(fd, buf + sent, n - sent);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return false;
        sent += (size_t)w;
    }
    return true;
}

static void *stub_corrupt_fn(void *arg)
{
    stub_corrupt_srv *st = arg;
    for (;;) {
        int cfd = accept(st->listen_fd, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        for (;;) {
            uint8_t hdr[9];
            if (!read_all_sock(cfd, hdr, 9))
                break;
            uint32_t flen = get_u32_le_t(hdr);
            uint32_t rid = get_u32_le_t(hdr + 4);
            uint8_t op = hdr[8];
            if (flen < 5 || flen > (16u << 20))
                break;
            size_t plen = (size_t)flen - 5;
            uint8_t *p = plen ? malloc(plen) : NULL;
            if (plen && (!p || !read_all_sock(cfd, p, plen))) {
                free(p);
                break;
            }
            free(p);

            uint8_t rep[32];
            size_t rlen = 0;
            if (op == TSDB_OP_HELLO) {
                put_u32_le_t(rep, 4 + 1 + 4 + 8);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, 0);   /* status = 0 */
                put_u32_le_t(rep + 13, TSDB_PROTOCOL_VERSION); /* version 12 */
                put_u32_le_t(rep + 17, 0);  /* flags=0, nmech=0 */
                rlen = 21;
            } else if (op == TSDB_OP_SERIES_CREATE || op == TSDB_OP_SERIES) {
                put_u32_le_t(rep, 4 + 1 + 4 + 8);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, 0);
                put_u64_le_t(rep + 13, 42); /* sid = 42 */
                rlen = 21;
            } else if (op == TSDB_OP_INSERT || op == TSDB_OP_INSERT_VALUES) {
                int status = 0;
                pthread_mutex_lock(&st->mu);
                if (st->inserts_failed < st->fail_inserts) {
                    st->inserts_failed++;
                    status = TSDB_ERR_CORRUPT; /* wire -3 */
                } else {
                    st->inserts_ok++;
                }
                pthread_mutex_unlock(&st->mu);
                put_u32_le_t(rep, 4 + 1 + 4);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, (uint32_t)status);
                rlen = 13;
            } else {
                put_u32_le_t(rep, 4 + 1 + 4);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, (uint32_t)TSDB_ERR_INVALID);
                rlen = 13;
            }
            if (!write_all_sock(cfd, rep, rlen))
                break;
        }
        close(cfd);
    }
    return NULL;
}

static void test_server_corrupt_error_does_not_drop_segment(const char *root)
{
    char sdir[PATH_MAX], addr[64];
    join_path(sdir, sizeof sdir, root, "t11_srv_corrupt_sp");

    /* Stage offline spool containing both a FLAG_PACKED single frame and a FLAG_BATCH spill frame */
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.mem_bytes = 4096;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
    /* Write 20-row FLAG_PACKED single frame + 10 1-row records across 2 series (spilled as FLAG_BATCH on close) */
    int64_t ts20[20];
    float fv20[20];
    for (int i = 0; i < 20; i++) {
        ts20[i] = 1000 + i;
        fv20[i] = (float)i;
    }
    OK(tsdbc_spool_write(sp, "stub.packed", ts20, fv20, 20));
    for (int i = 0; i < 10; i++) {
        int64_t t1 = 2000 + i;
        float v1 = (float)i;
        OK(tsdbc_spool_write(sp, (i & 1) ? "stub.b1" : "stub.b2", &t1, &v1, 1));
    }
    tsdbc_spool_close(sp);

    /* Start stub server that answers TSDB_ERR_CORRUPT (-3) on the first 2 insert attempts */
    stub_corrupt_srv st = {0};
    pthread_mutex_init(&st.mu, NULL);
    st.fail_inserts = 2;
    st.listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(st.listen_fd >= 0);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    CHECK(bind(st.listen_fd, (struct sockaddr *)&sa, sizeof sa) == 0);
    socklen_t slen = sizeof sa;
    CHECK(getsockname(st.listen_fd, (struct sockaddr *)&sa, &slen) == 0);
    st.port = ntohs(sa.sin_port);
    CHECK(listen(st.listen_fd, 8) == 0);
    pthread_create(&st.th, NULL, stub_corrupt_fn, &st);

    snprintf(addr, sizeof addr, "127.0.0.1:%d", st.port);
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 60;
    OK(tsdbc_spool_open(addr, &o, &sp));
    OK(tsdbc_spool_flush(sp, 10000));

    tsdbc_spool_stats sst;
    OK(tsdbc_spool_stats_get(sp, &sst));
    CHECK(sst.corrupt_frames == 0);
    CHECK(sst.dropped_records == 0);
    CHECK(sst.rejected_records == 0);
    CHECK(sst.drained_records == 11);
    CHECK(sst.queued_records == 0);
    CHECK(sst.reconnects >= 3); /* initial + reconnect after each of the 2 server ERR_CORRUPT replies */
    tsdbc_spool_close(sp);

    shutdown(st.listen_fd, SHUT_RDWR);
    close(st.listen_fd);
    pthread_join(st.th, NULL);
    pthread_mutex_lock(&st.mu);
    CHECK(st.inserts_failed == 2);
    CHECK(st.inserts_ok >= 3);
    pthread_mutex_unlock(&st.mu);
    pthread_mutex_destroy(&st.mu);
    printf("PASS: test_server_corrupt_error_does_not_drop_segment\n");
}

/* Corrupts the last 2 bytes of the `target_idx`-th (0-based) frame in `seg_path` and recomputes its
 * CRC32C so recovery accepts the frame header + CRC, forcing local ZSTD decompression failure on drain. */
static void corrupt_nth_frame_with_valid_crc(const char *seg_path, int target_idx)
{
    int fd = open(seg_path, O_RDWR);
    CHECK(fd >= 0);
    if (fd < 0)
        return;
    uint64_t off = 16;
    for (int idx = 0; idx <= target_idx; idx++) {
        uint8_t fhdr[8];
        CHECK(pread(fd, fhdr, 8, (off_t)off) == 8);
        uint32_t plen = get_u32_le_t(fhdr);
        CHECK(plen >= 25);
        if (idx == target_idx) {
            uint8_t *buf = malloc(4 + plen);
            CHECK(buf != NULL);
            if (buf) {
                put_u32_le_t(buf, plen);
                CHECK(pread(fd, buf + 4, plen, (off_t)(off + 8)) == (ssize_t)plen);
                buf[4 + plen - 1] ^= 0xffu;
                buf[4 + plen - 2] ^= 0x55u;
                uint32_t new_crc = test_crc32c(buf, 4 + plen);
                uint8_t crc_le[4];
                put_u32_le_t(crc_le, new_crc);
                CHECK(pwrite(fd, crc_le, 4, (off_t)(off + 4)) == 4);
                CHECK(pwrite(fd, buf + 4, plen, (off_t)(off + 8)) == (ssize_t)plen);
                free(buf);
            }
            break;
        }
        off += 8u + plen;
    }
    close(fd);
}

/* Stub TCP server that pauses the first INSERT until the test signals release, deterministically
 * opening the exact window for concurrent DropOldest eviction while a corrupt frame is in flight. */
typedef struct stub_pause_srv {
    int listen_fd;
    int port;
    int paused_once;
    int in_insert;
    int release_insert;
    int inserts_ok;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
} stub_pause_srv;

static void *stub_pause_fn(void *arg)
{
    stub_pause_srv *st = arg;
    for (;;) {
        int cfd = accept(st->listen_fd, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        for (;;) {
            uint8_t hdr[9];
            if (!read_all_sock(cfd, hdr, 9))
                break;
            uint32_t flen = get_u32_le_t(hdr);
            uint32_t rid = get_u32_le_t(hdr + 4);
            uint8_t op = hdr[8];
            if (flen < 5 || flen > (16u << 20))
                break;
            size_t plen = (size_t)flen - 5;
            uint8_t *p = plen ? malloc(plen) : NULL;
            if (plen && (!p || !read_all_sock(cfd, p, plen))) {
                free(p);
                break;
            }
            free(p);

            uint8_t rep[32];
            size_t rlen = 0;
            if (op == TSDB_OP_HELLO) {
                put_u32_le_t(rep, 4 + 1 + 4 + 8);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, 0);
                put_u32_le_t(rep + 13, TSDB_PROTOCOL_VERSION);
                put_u32_le_t(rep + 17, 0);
                rlen = 21;
            } else if (op == TSDB_OP_SERIES_CREATE || op == TSDB_OP_SERIES) {
                put_u32_le_t(rep, 4 + 1 + 4 + 8);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, 0);
                put_u64_le_t(rep + 13, 77);
                rlen = 21;
            } else if (op == TSDB_OP_INSERT || op == TSDB_OP_INSERT_VALUES) {
                pthread_mutex_lock(&st->mu);
                if (!st->paused_once) {
                    st->paused_once = 1;
                    st->in_insert = 1;
                    pthread_cond_broadcast(&st->cv);
                    while (!st->release_insert)
                        pthread_cond_wait(&st->cv, &st->mu);
                }
                st->inserts_ok++;
                pthread_mutex_unlock(&st->mu);
                put_u32_le_t(rep, 4 + 1 + 4);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, 0);
                rlen = 13;
            } else {
                put_u32_le_t(rep, 4 + 1 + 4);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, (uint32_t)TSDB_ERR_INVALID);
                rlen = 13;
            }
            if (!write_all_sock(cfd, rep, rlen))
                break;
        }
        close(cfd);
    }
    return NULL;
}

static void test_corrupt_compressed_payload_valid_crc(const char *root)
{
    /* Case A: Coalesced single-series FLAG_PACKED frames in ONE segment:
     * frame 0 valid, frame 1 corrupt ZSTD (valid CRC), frame 2 valid -> ONLY frame 1 is skipped;
     * frames 0 and 2 BOTH drain intact from the same segment! */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t12a_db");
        join_path(sdir, sizeof sdir, root, "t12a_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.no_mem = 1;
        o.segment_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int r = 0; r < 3; r++) {
            int64_t ts20[20];
            float fv20[20];
            for (int j = 0; j < 20; j++) {
                ts20[j] = 1000 + r * 20 + j;
                fv20[j] = (float)(r * 100 + j);
            }
            OK(tsdbc_spool_write(sp, "same.s", ts20, fv20, 20));
        }
        tsdbc_spool_close(sp);

        char seg1[PATH_MAX];
        join_path(seg1, sizeof seg1, sdir, "seg-0000000000000001.spool");
        corrupt_nth_frame_with_valid_crc(seg1, 1); /* corrupt ONLY middle frame 1 */

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.corrupt_frames == 1);
        CHECK(st.dropped_records == 1);
        CHECK(st.drained_records == 2); /* frames 0 and 2 from the same segment */
        CHECK(st.queued_records == 0);
        tsdbc_spool_close(sp);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid id;
        OK(tsdbc_series(c, "same.s", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 40);
        if (pts.n == 40) {
            CHECK(pts.ts[0] == 1000 && pts.values[0] == 0.0f);     /* frame 0 */
            CHECK(pts.ts[19] == 1019 && pts.values[19] == 19.0f);  /* frame 0 */
            CHECK(pts.ts[20] == 1040 && pts.values[20] == 200.0f); /* frame 2 */
            CHECK(pts.ts[39] == 1059 && pts.values[39] == 219.0f); /* frame 2 */
        }
        free(pts.ts);
        free(pts.values);
        tsdbc_close(c);
        srv_stop(&s);
    }

    /* Case B: Two FLAG_BATCH frames in ONE segment: batch 0 corrupt ZSTD (valid CRC), batch 1 valid
     * -> ONLY batch 0 is skipped (10 records); batch 1 in the SAME segment drains completely! */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t12b_db");
        join_path(sdir, sizeof sdir, root, "t12b_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 4096;
        o.segment_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        /* Batch 0 (10 records -> FLAG_BATCH frame 0 in seg 1) */
        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 0; i < 10; i++) {
            int64_t t1 = 1000 + i;
            float v1 = (float)i;
            OK(tsdbc_spool_write(sp, (i & 1) ? "batch.a" : "batch.b", &t1, &v1, 1));
        }
        tsdbc_spool_close(sp);

        /* Batch 1 (10 records -> FLAG_BATCH frame 1 appended to SAME seg 1) */
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 10; i < 20; i++) {
            int64_t t1 = 1000 + i;
            float v1 = (float)i;
            OK(tsdbc_spool_write(sp, "batch.ok", &t1, &v1, 1));
        }
        tsdbc_spool_close(sp);

        char seg1[PATH_MAX];
        join_path(seg1, sizeof seg1, sdir, "seg-0000000000000001.spool");
        corrupt_nth_frame_with_valid_crc(seg1, 0);

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.corrupt_frames == 1);
        CHECK(st.dropped_records == 10);
        CHECK(st.drained_records == 10);
        CHECK(st.queued_records == 0);
        tsdbc_spool_close(sp);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid id;
        OK(tsdbc_series(c, "batch.ok", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 10 && pts.ts[0] == 1010 && pts.ts[9] == 1019);
        free(pts.ts);
        free(pts.values);
        tsdbc_close(c);
        srv_stop(&s);
    }

    /* Case C: Deterministic race between DropOldest eviction and out-of-lock LocalCorrupt decode.
     * Frame 0 (valid) + Frame 1 (corrupt ZSTD, valid CRC) are coalesced in seg 1. While the drainer
     * is paused sending frame 0 (outside s->mu), DropOldest evicts seg 1 completely and writes fresh
     * valid records. When frame 1 subsequently fails local decode, skip_corrupt_frame_locked MUST see
     * that head seq != frame 1's seq and MUST NOT drop the fresh valid segment! */
    {
        char sdir[PATH_MAX], addr[64];
        join_path(sdir, sizeof sdir, root, "t12c_race_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.no_mem = 1;
        o.max_bytes = 512;
        o.segment_bytes = 4096;
        o.full_policy = TSDBC_SPOOL_DROP_OLDEST;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        int64_t ts20[20];
        float fv20[20];
        for (int r = 0; r < 2; r++) {
            for (int j = 0; j < 20; j++) {
                ts20[j] = 1000 + r * 20 + j;
                fv20[j] = (float)(r * 100 + j);
            }
            OK(tsdbc_spool_write(sp, "race.s", ts20, fv20, 20));
        }
        tsdbc_spool_close(sp);

        char seg1[PATH_MAX];
        join_path(seg1, sizeof seg1, sdir, "seg-0000000000000001.spool");
        corrupt_nth_frame_with_valid_crc(seg1, 1);

        stub_pause_srv ps = {0};
        pthread_mutex_init(&ps.mu, NULL);
        pthread_cond_init(&ps.cv, NULL);
        ps.listen_fd = socket(AF_INET, SOCK_STREAM, 0);
        CHECK(ps.listen_fd >= 0);
        struct sockaddr_in sa = {0};
        sa.sin_family = AF_INET;
        sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        sa.sin_port = 0;
        CHECK(bind(ps.listen_fd, (struct sockaddr *)&sa, sizeof sa) == 0);
        socklen_t slen = sizeof sa;
        CHECK(getsockname(ps.listen_fd, (struct sockaddr *)&sa, &slen) == 0);
        ps.port = ntohs(sa.sin_port);
        CHECK(listen(ps.listen_fd, 8) == 0);
        pthread_create(&ps.th, NULL, stub_pause_fn, &ps);

        snprintf(addr, sizeof addr, "127.0.0.1:%d", ps.port);
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 60;
        OK(tsdbc_spool_open(addr, &o, &sp));

        /* Wait until drainer is paused inside frame 0's INSERT (s->mu released, frame 1 corrupt pending) */
        pthread_mutex_lock(&ps.mu);
        while (!ps.in_insert)
            pthread_cond_wait(&ps.cv, &ps.mu);
        pthread_mutex_unlock(&ps.mu);

        /* Write fresh records totaling > 512 B so DropOldest evicts seg 1 (both frame 0 and frame 1) */
        uint64_t rng = 0xfeedface12345678ull;
        int64_t rts[12];
        int64_t riv[12];
        for (int k = 0; k < 6; k++) {
            for (int j = 0; j < 12; j++) {
                rts[j] = 50000 + k * 100 + j;
                riv[j] = (int64_t)xorshift64(&rng);
            }
            tsdb_values rv = {.type = TSDB_INT64, .values = riv, .valid = NULL};
            OK(tsdbc_spool_write_values(sp, "fresh.valid", NULL, rts, &rv, 12));
        }
        tsdbc_spool_stats st_mid;
        OK(tsdbc_spool_stats_get(sp, &st_mid));
        uint64_t fresh_queued = st_mid.queued_records;
        CHECK(fresh_queued > 0);
        CHECK(st_mid.dropped_records >= 2); /* frame 0 & frame 1 already evicted by DropOldest */

        /* Release frame 0's INSERT -> drainer tries frame 1 -> LocalCorrupt -> skip_corrupt_frame_locked
         * MUST NOT drop any of the fresh_queued valid records! */
        pthread_mutex_lock(&ps.mu);
        ps.release_insert = 1;
        pthread_cond_broadcast(&ps.cv);
        pthread_mutex_unlock(&ps.mu);

        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st_end;
        OK(tsdbc_spool_stats_get(sp, &st_end));
        CHECK(st_end.corrupt_frames == 0);
        CHECK(st_end.drained_records == fresh_queued);
        CHECK(st_end.queued_records == 0);
        tsdbc_spool_close(sp);

        shutdown(ps.listen_fd, SHUT_RDWR);
        close(ps.listen_fd);
        pthread_join(ps.th, NULL);
        pthread_cond_destroy(&ps.cv);
        pthread_mutex_destroy(&ps.mu);
    }

    printf("PASS: test_corrupt_compressed_payload_valid_crc\n");
}

static void write_test_cursor(const char *sdir, uint64_t acked_seq)
{
    char p[PATH_MAX];
    join_path(p, sizeof p, sdir, "cursor.spool");
    uint8_t buf[24];
    memcpy(buf, "TSDBCUR1", 8);
    put_u64_le_t(buf + 8, acked_seq);
    put_u32_le_t(buf + 16, 0);
    put_u32_le_t(buf + 20, test_crc32c(buf, 20));
    int fd = open(p, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    CHECK(fd >= 0);
    if (fd >= 0) {
        CHECK(write(fd, buf, sizeof buf) == (ssize_t)sizeof buf);
        close(fd);
    }
}

static void test_batch_mixed_valid_and_rejected_and_cursor_recovery(const char *root)
{
    /* Part A: FLAG_BATCH mixing valid series + permanently rejected series (ERR_INVALID type mismatch) */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t13a_db");
        join_path(sdir, sizeof sdir, root, "t13a_sp");

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid bad_id;
        OK(tsdbc_series_create(c, "bad.typed", TSDB_INT64, NULL, &bad_id));
        tsdbc_close(c);

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        /* Stage offline so all 12 records pack into one FLAG_BATCH frame on close */
        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 0; i < 5; i++) {
            int64_t t = 1000 + i;
            float v = (float)i;
            OK(tsdbc_spool_write(sp, "good.a", &t, &v, 1));
        }
        for (int i = 0; i < 3; i++) {
            int64_t t = 2000 + i;
            float v = (float)i; /* wrong type for INT64 series bad.typed -> ERR_INVALID */
            OK(tsdbc_spool_write(sp, "bad.typed", &t, &v, 1));
        }
        for (int i = 0; i < 4; i++) {
            int64_t t = 3000 + i;
            int64_t v = 100 + i;
            tsdb_values vv = {.type = TSDB_INT64, .values = &v, .valid = NULL};
            OK(tsdbc_spool_write_values(sp, "good.b", NULL, &t, &vv, 1));
        }
        tsdbc_spool_close(sp);

        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == 9);
        CHECK(st.rejected_records == 3);
        CHECK(st.queued_records == 0);
        CHECK(st.corrupt_frames == 0);
        tsdbc_spool_close(sp);

        OK(connect_local(s.port, &c));
        tsdb_sid id;
        OK(tsdbc_series(c, "good.a", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 5);
        free(pts.ts);
        free(pts.values);

        OK(tsdbc_series(c, "good.b", 0, &id));
        dyn_collect dc = {0};
        OK(tsdbc_query_values(c, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, dyn_collect_cb, &dc));
        CHECK(dc.n == 4 && dc.i64[0] == 100 && dc.i64[3] == 103);
        dyn_collect_free(&dc);
        tsdbc_close(c);
        srv_stop(&s);
    }

    /* Part B: cursor.spool recovery with acked_seq strictly inside vs equal to a FLAG_BATCH frame's seq range */
    for (int mode = 0; mode < 2; mode++) {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, mode == 0 ? "t13b_0_db" : "t13b_1_db");
        join_path(sdir, sizeof sdir, root, mode == 0 ? "t13b_0_sp" : "t13b_1_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        /* Batch 1: seq 1..10 (spilled on close as FLAG_BATCH with frame seq = 10) */
        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 0; i < 10; i++) {
            int64_t t = 1000 + i;
            float v = (float)i;
            OK(tsdbc_spool_write(sp, "cur.batch", &t, &v, 1));
        }
        tsdbc_spool_close(sp);

        /* Batch 2: seq 11..20 (appended to same segment as FLAG_BATCH with frame seq = 20) */
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        for (int i = 10; i < 20; i++) {
            int64_t t = 1000 + i;
            float v = (float)i;
            OK(tsdbc_spool_write(sp, "cur.batch", &t, &v, 1));
        }
        tsdbc_spool_close(sp);

        /* mode 0: acked_seq = 5 (strictly inside batch 1's 1..10) -> must replay batch 1 + batch 2 (20 recs)
         * mode 1: acked_seq = 10 (equal to batch 1's seq) -> must skip batch 1, drain batch 2 (10 recs) */
        write_test_cursor(sdir, mode == 0 ? 5u : 10u);

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == (mode == 0 ? 20u : 10u));
        CHECK(st.queued_records == 0);
        tsdbc_spool_close(sp);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid id;
        OK(tsdbc_series(c, "cur.batch", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        if (mode == 0) {
            CHECK(pts.n == 20 && pts.ts[0] == 1000 && pts.ts[19] == 1019);
        } else {
            CHECK(pts.n == 10 && pts.ts[0] == 1010 && pts.ts[9] == 1019);
        }
        free(pts.ts);
        free(pts.values);
        tsdbc_close(c);
        srv_stop(&s);
    }

    /* Part C: Same series name written with interleaved path=NULL and path="/other/vol" in one ring spill
     * MUST preserve last-write-wins order (final value 3.0f, never reordered to 2.0f). */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t13c_lww_db");
        join_path(sdir, sizeof sdir, root, "t13c_lww_sp");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        int64_t t100 = 100;
        float v1 = 1.0f, v2 = 2.0f, v3 = 3.0f;
        tsdb_values tv1 = {.type = TSDB_FLOAT32, .values = &v1, .valid = NULL};
        tsdb_values tv2 = {.type = TSDB_FLOAT32, .values = &v2, .valid = NULL};
        tsdb_values tv3 = {.type = TSDB_FLOAT32, .values = &v3, .valid = NULL};
        OK(tsdbc_spool_write_values(sp, "lww.path", NULL, &t100, &tv1, 1));
        OK(tsdbc_spool_write_values(sp, "lww.path", "/other/vol", &t100, &tv2, 1));
        OK(tsdbc_spool_write_values(sp, "lww.path", NULL, &t100, &tv3, 1));
        for (int i = 0; i < 10; i++) {
            int64_t tf = 1000 + i;
            float vf = (float)i;
            OK(tsdbc_spool_write(sp, "lww.filler", &tf, &vf, 1));
        }
        tsdbc_spool_close(sp);

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        {
            tsdbc *pre = NULL;
            tsdb_sid pre_id = 0;
            OK(connect_local(s.port, &pre));
            OK(tsdbc_series_create_ex(pre, "lww.path", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
            tsdbc_close(pre);
        }
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        tsdbc_spool_stats st;
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == 13 && st.queued_records == 0);
        tsdbc_spool_close(sp);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid id;
        OK(tsdbc_series(c, "lww.path", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 1 && pts.ts[0] == 100 && pts.values[0] == 3.0f);
        free(pts.ts);
        free(pts.values);
        tsdbc_close(c);
        srv_stop(&s);
    }

    printf("PASS: test_batch_mixed_valid_and_rejected_and_cursor_recovery\n");
}

static void *spawn_true_fn(void *arg)
{
    _Atomic int *stop = arg;
    char *argv[] = {"true", NULL};
    while (!atomic_load_explicit(stop, memory_order_relaxed)) {
        pid_t pid = -1;
        if (posix_spawnp(&pid, "true", NULL, NULL, argv, environ) == 0 && pid > 0) {
            int st = 0;
            while (waitpid(pid, &st, 0) < 0 && errno == EINTR)
                ;
        }
    }
    return NULL;
}

static void test_close_reopen_under_concurrent_spawn(const char *root)
{
    char sdir[PATH_MAX];
    join_path(sdir, sizeof sdir, root, "t14_spawn_lock");

    _Atomic int stop = 0;
    pthread_t th[4];
    int n_th = 0;
    for (int i = 0; i < 4; i++) {
        int rc = pthread_create(&th[n_th], NULL, spawn_true_fn, &stop);
        CHECK(rc == 0);
        if (rc == 0)
            n_th++;
    }

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;

    for (int i = 0; i < 100; i++) {
        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));
        if (sp)
            tsdbc_spool_close(sp);
    }

    atomic_store_explicit(&stop, 1, memory_order_relaxed);
    for (int i = 0; i < n_th; i++)
        pthread_join(th[i], NULL);

    printf("PASS: test_close_reopen_under_concurrent_spawn\n");
}

/* Proxy that forwards frames to real tsdbd, lets the first N INSERT_VALUES frames
 * execute on tsdbd AND reads tsdbd's OK reply, then closes the client socket WITHOUT
 * forwarding the OK reply so the spool sees a lost ACK and reconnects on a fresh TCP
 * socket. With spool session-seq preservation, the retry must be deduplicated cleanly. */
typedef struct drop_ack_proxy {
    int lfd;
    int srv_port;
    _Atomic int64_t drops_left;
    _Atomic int64_t dropped;
    _Atomic int64_t stop;
} drop_ack_proxy;

static bool proxy_read_all(int fd, void *buf, size_t n)
{
    uint8_t *p = buf;
    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r <= 0) {
            if (r < 0 && errno == EINTR)
                continue;
            return false;
        }
        p += r;
        n -= (size_t)r;
    }
    return true;
}

static bool proxy_write_all(int fd, const void *buf, size_t n)
{
    const uint8_t *p = buf;
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w <= 0) {
            if (w < 0 && errno == EINTR)
                continue;
            return false;
        }
        p += w;
        n -= (size_t)w;
    }
    return true;
}

static void *drop_ack_proxy_main(void *arg)
{
    drop_ack_proxy *px = arg;
    while (!atomic_load(&px->stop)) {
        fd_set rf;
        FD_ZERO(&rf);
        FD_SET(px->lfd, &rf);
        struct timeval tv = {.tv_sec = 0, .tv_usec = 50000};
        if (select(px->lfd + 1, &rf, NULL, NULL, &tv) <= 0)
            continue;
        int cfd = accept(px->lfd, NULL, NULL);
        if (cfd < 0)
            continue;
        int sfd = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)px->srv_port)};
        inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
        if (sfd < 0 || connect(sfd, (struct sockaddr *)&sa, sizeof sa) != 0) {
            if (sfd >= 0)
                close(sfd);
            close(cfd);
            continue;
        }
        for (;;) {
            uint8_t hdr[9];
            if (!proxy_read_all(cfd, hdr, 9))
                break;
            uint32_t flen = 0;
            memcpy(&flen, hdr, 4);
            if (flen < 5 || flen > (16u << 20))
                break;
            size_t blen = flen - 5;
            uint8_t op = hdr[8];
            uint8_t *body = blen ? malloc(blen) : NULL;
            if ((blen && !body) || (blen && !proxy_read_all(cfd, body, blen))) {
                free(body);
                break;
            }
            bool ok = proxy_write_all(sfd, hdr, 9) && (!blen || proxy_write_all(sfd, body, blen));
            free(body);
            if (!ok)
                break;
            /* Read server reply frame */
            uint8_t rhdr[9];
            if (!proxy_read_all(sfd, rhdr, 9))
                break;
            uint32_t rlen = 0;
            memcpy(&rlen, rhdr, 4);
            if (rlen < 5 || rlen > (16u << 20))
                break;
            size_t rblen = rlen - 5;
            uint8_t *rbody = rblen ? malloc(rblen) : NULL;
            if ((rblen && !rbody) || (rblen && !proxy_read_all(sfd, rbody, rblen))) {
                free(rbody);
                break;
            }
            if (op == TSDB_OP_INSERT_VALUES && atomic_load(&px->drops_left) > 0) {
                /* Server applied the write and replied OK; drop the ACK before it reaches the spool! */
                atomic_fetch_sub(&px->drops_left, 1);
                atomic_fetch_add(&px->dropped, 1);
                free(rbody);
                break;
            }
            ok = proxy_write_all(cfd, rhdr, 9) && (!rblen || proxy_write_all(cfd, rbody, rblen));
            free(rbody);
            if (!ok)
                break;
        }
        close(sfd);
        close(cfd);
    }
    return NULL;
}

static void test_reconnect_after_lost_ack_no_duplicate(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX];
    join_path(dbdir, sizeof dbdir, root, "t15_db");
    join_path(sdir, sizeof sdir, root, "t15_spool");
    srv s;
    srv_start(&s, dbdir);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = 0};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0);
    CHECK(listen(lfd, 16) == 0);
    socklen_t sl = sizeof sa;
    CHECK(getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    int pport = ntohs(sa.sin_port);

    drop_ack_proxy px = {.lfd = lfd, .srv_port = s.port};
    atomic_store(&px.drops_left, 2); /* drop ACK for first dup write AND first counter write */
    atomic_store(&px.dropped, 0);
    atomic_store(&px.stop, 0);
    pthread_t pth;
    CHECK(pthread_create(&pth, NULL, drop_ack_proxy_main, &px) == 0);

    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.retry_budget_ms = 0; /* force drainer reconnect on lost ACK */
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 100;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* 1. Default dup-allowing float64 series: 5 rows sent; first ACK dropped after server applies */
    const int64_t T = 1700000000000LL;
    int64_t ts[5] = {T, T + 1000, T + 2000, T + 3000, T + 4000};
    double dv[5] = {1.0, 2.0, 3.0, 4.0, 5.0};
    tsdb_values v1 = {.type = TSDB_FLOAT64, .values = dv, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "dup.lostack", NULL, ts, &v1, 5));
    OK(tsdbc_spool_flush(sp, 10000));

    /* 2. TSDB_COUNTER series: 3 increments (total 60); first ACK dropped after server applies */
    int64_t cts[3] = {T, T, T + 1000};
    int64_t cd[3] = {10, 20, 30};
    tsdb_values v2 = {.type = TSDB_COUNTER, .values = cd, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "ctr.lostack", NULL, cts, &v2, 3));
    OK(tsdbc_spool_flush(sp, 10000));

    CHECK(atomic_load(&px.dropped) == 2);
    tsdbc_spool_close(sp);
    atomic_store(&px.stop, 1);
    pthread_join(pth, NULL);
    close(lfd);

    /* Query tsdbd directly: dup series must have EXACTLY 5 rows (not 10!), counter total EXACTLY 60 (not 120!) */
    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", s.port, &c));
    tsdb_sid sdup = 0, sctr = 0;
    OK(tsdbc_series(c, "dup.lostack", 0, &sdup));
    OK(tsdbc_series(c, "ctr.lostack", 0, &sctr));
    tsdb_bucket *bk = NULL;
    size_t nb = 0;
    OK(tsdbc_query_agg(c, sdup, INT64_MIN, INT64_MAX, 0, &bk, &nb));
    CHECK(nb == 1 && bk[0].count == 5);
    free(bk);
    int64_t tot = 0;
    OK(tsdbc_counter_total(c, sctr, INT64_MIN, INT64_MAX, &tot));
    CHECK(tot == 60);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_reconnect_after_lost_ack_no_duplicate\n");
}

/* Delay proxy: holds the reply to the first INSERT/INSERT_VALUES until released, so a concurrent
 * writer can overflow mem_limit and trigger a compressed FLAG_BATCH spill while record 1 is in flight. */
typedef struct delay_first_proxy {
    int lfd;
    int srv_port;
    _Atomic int64_t in_flight;
    _Atomic int64_t release;
    _Atomic int64_t stop;
    bool no_delay_first;   /* forward the first INSERT's reply at once */
    const char *gate_name; /* a request naming this series waits for release */
    const char *hold_name; /* a request naming this series waits for unhold */
    _Atomic int64_t unhold;
} delay_first_proxy;

static bool body_names(const uint8_t *body, size_t blen, const char *name)
{
    size_t n = name ? strlen(name) : 0;
    for (size_t i = 0; n && i + n <= blen; i++)
        if (!memcmp(body + i, name, n))
            return true;
    return false;
}

static void *delay_first_proxy_main(void *arg)
{
    delay_first_proxy *px = arg;
    bool delayed = false;
    while (!atomic_load(&px->stop)) {
        fd_set rf;
        FD_ZERO(&rf);
        FD_SET(px->lfd, &rf);
        struct timeval tv = {.tv_sec = 0, .tv_usec = 50000};
        if (select(px->lfd + 1, &rf, NULL, NULL, &tv) <= 0)
            continue;
        int cfd = accept(px->lfd, NULL, NULL);
        if (cfd < 0)
            continue;
        int sfd = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)px->srv_port)};
        inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
        if (sfd < 0 || connect(sfd, (struct sockaddr *)&sa, sizeof sa) != 0) {
            if (sfd >= 0)
                close(sfd);
            close(cfd);
            continue;
        }
        for (;;) {
            uint8_t hdr[9];
            if (!proxy_read_all(cfd, hdr, 9))
                break;
            uint32_t flen = 0;
            memcpy(&flen, hdr, 4);
            if (flen < 5 || flen > (16u << 20))
                break;
            size_t blen = flen - 5;
            uint8_t op = hdr[8];
            uint8_t *body = blen ? malloc(blen) : NULL;
            if ((blen && !body) || (blen && !proxy_read_all(cfd, body, blen))) {
                free(body);
                break;
            }
            while (body_names(body, blen, px->gate_name) && !atomic_load(&px->release) && !atomic_load(&px->stop))
                usleep(5000);
            while (body_names(body, blen, px->hold_name) && !atomic_load(&px->unhold) && !atomic_load(&px->stop))
                usleep(5000);
            bool ok = proxy_write_all(sfd, hdr, 9) && (!blen || proxy_write_all(sfd, body, blen));
            free(body);
            if (!ok)
                break;
            uint8_t rhdr[9];
            if (!proxy_read_all(sfd, rhdr, 9))
                break;
            uint32_t rlen = 0;
            memcpy(&rlen, rhdr, 4);
            if (rlen < 5 || rlen > (16u << 20))
                break;
            size_t rblen = rlen - 5;
            uint8_t *rbody = rblen ? malloc(rblen) : NULL;
            if ((rblen && !rbody) || (rblen && !proxy_read_all(sfd, rbody, rblen))) {
                free(rbody);
                break;
            }
            if (!delayed && !px->no_delay_first && (op == TSDB_OP_INSERT || op == TSDB_OP_INSERT_VALUES)) {
                delayed = true;
                atomic_store(&px->in_flight, 1);
                for (int w = 0; w < 500 && !atomic_load(&px->release) && !atomic_load(&px->stop); w++)
                    usleep(10000);
            }
            ok = proxy_write_all(cfd, rhdr, 9) && (!rblen || proxy_write_all(cfd, rbody, rblen));
            free(rbody);
            if (!ok)
                break;
        }
        close(sfd);
        close(cfd);
    }
    return NULL;
}

static void test_in_flight_ring_spill_no_duplicate(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX];
    join_path(dbdir, sizeof dbdir, root, "t16_db");
    join_path(sdir, sizeof sdir, root, "t16_spool");
    srv s;
    srv_start(&s, dbdir);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = 0};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0);
    CHECK(listen(lfd, 16) == 0);
    socklen_t sl = sizeof sa;
    CHECK(getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    int pport = ntohs(sa.sin_port);

    delay_first_proxy px = {.lfd = lfd, .srv_port = s.port};
    atomic_store(&px.in_flight, 0);
    atomic_store(&px.release, 0);
    atomic_store(&px.stop, 0);
    pthread_t pth;
    CHECK(pthread_create(&pth, NULL, delay_first_proxy_main, &px) == 0);

    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.mem_bytes = 512;
    o.max_bytes = 256 * 1024;
    o.compression = 3;
    o.compression_set = 1;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* Record 1 enters ring and is picked up by drainer; proxy holds its reply mid-flight. */
    int64_t t0 = 1700000000000LL;
    float v0 = 1.0f;
    OK(tsdbc_spool_write(sp, "inflight.dup", &t0, &v0, 1));
    for (int w = 0; w < 500 && !atomic_load(&px.in_flight); w++)
        usleep(10000);
    CHECK(atomic_load(&px.in_flight) == 1);

    /* Overflow mem_bytes (512 B) to force a compressed FLAG_BATCH spill while record 1 is still in flight. */
    for (int i = 1; i <= 40; i++) {
        int64_t ti = t0 + i * 1000;
        float vi = (float)(i + 1);
        OK(tsdbc_spool_write(sp, "inflight.dup", &ti, &vi, 1));
    }
    atomic_store(&px.release, 1);

    OK(tsdbc_spool_flush(sp, 10000));
    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.drained_records == 41);
    CHECK(st.queued_records == 0);
    tsdbc_spool_close(sp);
    atomic_store(&px.stop, 1);
    pthread_join(pth, NULL);
    close(lfd);

    tsdbc *c = NULL;
    OK(tsdbc_connect("127.0.0.1", s.port, &c));
    tsdb_sid sid = 0;
    OK(tsdbc_series(c, "inflight.dup", 0, &sid));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, sid, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == 41);
    for (size_t i = 0; i < pts.n && i < 41; i++)
        CHECK(pts.ts[i] == t0 + (int64_t)i * 1000);
    free(pts.ts);
    free(pts.values);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_in_flight_ring_spill_no_duplicate\n");
}

/* ------------------------------------------------------------------ the fail-stop's promises and flush's cursor */
#include "client_hooks.h"

static int proxy_listen(int *port)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = 0};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0);
    CHECK(listen(lfd, 16) == 0);
    socklen_t sl = sizeof sa;
    CHECK(getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    *port = ntohs(sa.sin_port);
    return lfd;
}

typedef struct flush_ctx {
    tsdbc_spool *sp;
    int rc;
    int done;
    pthread_mutex_t mu;
    pthread_cond_t cv;
} flush_ctx;

static void *flush_fn(void *arg)
{
    flush_ctx *ctx = arg;
    int rc = tsdbc_spool_flush(ctx->sp, -1);
    pthread_mutex_lock(&ctx->mu);
    ctx->rc = rc;
    ctx->done = 1;
    pthread_cond_signal(&ctx->cv);
    pthread_mutex_unlock(&ctx->mu);
    return NULL;
}

/* waits up to ms for *done under mu (a condition wait: the state is promised to come) */
static bool wait_done(pthread_mutex_t *mu, pthread_cond_t *cv, int *done, int ms)
{
    struct timespec dl;
    clock_gettime(CLOCK_REALTIME, &dl);
    dl.tv_sec += ms / 1000;
    dl.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (dl.tv_nsec >= 1000000000L) {
        dl.tv_sec++;
        dl.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(mu);
    while (!*done && pthread_cond_timedwait(cv, mu, &dl) != ETIMEDOUT) {
    }
    bool d = *done != 0;
    pthread_mutex_unlock(mu);
    return d;
}

/* A failure (here planted; a failed fsync calls the same spool_fail_locked) wakes a writer parked by
 * TSDBC_SPOOL_BLOCK and a flush waiting for the drainer, and both answer TSDB_ERR_IO: the application learns of it
 * instead of sleeping on (mutant nowake). Later writes and flushes answer TSDB_ERR_IO too (wfailok). */
static void test_fail_wakes_waiters(const char *root)
{
    char sdir[PATH_MAX];
    join_path(sdir, sizeof sdir, root, "fw_spool");
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.max_bytes = 300;
    o.mem_bytes = 300;
    o.full_policy = TSDBC_SPOOL_BLOCK;
    o.compression = 0;
    o.compression_set = 1;
    o.initial_backoff_ms = 5000;
    o.max_backoff_ms = 5000;
    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp)); /* offline: nothing drains, the spool stays full */
    int64_t ts[10];
    float vals[10];
    for (int i = 0; i < 10; i++) {
        ts[i] = 1000 + i;
        vals[i] = (float)i;
    }
    OK(tsdbc_spool_write(sp, "block.test", ts, vals, 10));

    block_writer_ctx wc = {.sp = sp};
    pthread_mutex_init(&wc.mu, NULL);
    pthread_cond_init(&wc.cv, NULL);
    flush_ctx fc = {.sp = sp};
    pthread_mutex_init(&fc.mu, NULL);
    pthread_cond_init(&fc.cv, NULL);
    pthread_t wth, fth;
    CHECK(pthread_create(&wth, NULL, block_writer_fn, &wc) == 0);
    CHECK(pthread_create(&fth, NULL, flush_fn, &fc) == 0);
    pthread_mutex_lock(&wc.mu);
    while (!wc.started)
        pthread_cond_wait(&wc.cv, &wc.mu);
    pthread_mutex_unlock(&wc.mu);
    usleep(50000); /* both enter their waits (were they late, they would see failed at once: the check still holds) */
    pthread_mutex_lock(&wc.mu);
    bool wearly = wc.done;
    pthread_mutex_unlock(&wc.mu);
    pthread_mutex_lock(&fc.mu);
    bool fearly = fc.done;
    pthread_mutex_unlock(&fc.mu);
    CHECK(!wearly && !fearly);

    CHECK(tsdbc_test_spool_fail(sp) == TSDB_ERR_IO);
    bool wdone = wait_done(&wc.mu, &wc.cv, &wc.done, 10000), fdone = wait_done(&fc.mu, &fc.cv, &fc.done, 10000);
    CHECK(wdone);
    CHECK(fdone);
    CHECK(tsdbc_spool_write(sp, "block.test", ts, vals, 1) == TSDB_ERR_IO);
    CHECK(tsdbc_spool_flush(sp, 1000) == TSDB_ERR_IO);
    tsdbc_spool_stats st = {0};
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.failed == 1);
    CHECK(tsdbc_spool_close(sp) == TSDB_ERR_IO); /* close wakes whoever still sleeps (the mutant's) */
    pthread_join(wth, NULL);
    pthread_join(fth, NULL);
    CHECK(wc.rc == TSDB_ERR_IO);
    CHECK(fc.rc == TSDB_ERR_IO);
    pthread_cond_destroy(&wc.cv);
    pthread_mutex_destroy(&wc.mu);
    pthread_cond_destroy(&fc.cv);
    pthread_mutex_destroy(&fc.mu);
    printf("PASS: test_fail_wakes_waiters\n");
}

/* A failed spool sends nothing more (mutant drainon): its files may lie, and a record sent now could land after a
 * later write of another client. The proxy holds the reply to the first record ("fs.a") while the spool fails; the
 * second ("fs.b") must never reach the server. A negative check needs a bound: 2 s, against the drainer's few ms. */
static void test_failed_spool_sends_nothing(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "fs_db");
    join_path(sdir, sizeof sdir, root, "fs_spool");
    srv s;
    srv_start(&s, dbdir);
    int pport = 0;
    int lfd = proxy_listen(&pport);
    delay_first_proxy px = {.lfd = lfd, .srv_port = s.port};
    pthread_t pth;
    CHECK(pthread_create(&pth, NULL, delay_first_proxy_main, &px) == 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.no_mem = 1;
    o.fsync = 1;
    o.compression = 0;
    o.compression_set = 1;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 50;
    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));
    int64_t t = 1000;
    float v = 1.0f;
    OK(tsdbc_spool_write(sp, "fs.a", &t, &v, 1));
    for (int w = 0; w < 1000 && !atomic_load(&px.in_flight); w++)
        usleep(10000);
    CHECK(atomic_load(&px.in_flight) == 1);
    OK(tsdbc_spool_write(sp, "fs.b", &t, &v, 1));
    CHECK(tsdbc_test_spool_fail(sp) == TSDB_ERR_IO);
    atomic_store(&px.release, 1);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_sid id = 0;
    bool sent = false;
    for (int w = 0; w < 200 && !sent; w++) {
        sent = tsdbc_series(c, "fs.b", 0, &id) == 0;
        if (!sent)
            usleep(10000);
    }
    CHECK(!sent);
    tsdbc_close(c);
    CHECK(tsdbc_spool_close(sp) == TSDB_ERR_IO);
    atomic_store(&px.stop, 1);
    pthread_join(pth, NULL);
    close(lfd);
    srv_stop(&s);
    printf("PASS: test_failed_spool_sends_nothing\n");
}

static tsdbc_spool *fc_sp;
static delay_first_proxy *fc_px;
static int fc_late_rc = -1;
static const char *fc_cur;          /* the spool's cursor.spool */
static bool fc_race;                /* the hook also starts a close and returns once it began */
static pthread_t fc_closer;
static int fc_close_rc = -1;
static atomic_int fc_closing, fc_go; /* the close hook says it began, then waits for the test's go */

/* the acknowledged sequence number in cursor.spool, 0 when it is missing or short */
static uint64_t fc_cursor(ssize_t *got_out)
{
    uint8_t buf[24] = {0};
    int fd = open(fc_cur, O_RDONLY | O_CLOEXEC);
    ssize_t got = fd >= 0 ? read(fd, buf, sizeof buf) : -1;
    if (fd >= 0)
        close(fd);
    uint64_t acked = 0;
    memcpy(&acked, buf + 8, 8); /* little endian, as every platform the tests run on */
    if (got_out)
        *got_out = got;
    return got == 24 ? acked : 0;
}

static void fc_close_hook(tsdbc_spool *sp)
{
    (void)sp;
    tsdbc_test_spool_close_hook = NULL;
    atomic_store(&fc_closing, 1);
    for (int i = 0; i < 20000 && !atomic_load(&fc_go); i++)
        usleep(1000);
}

static void *fc_closer_fn(void *arg)
{
    (void)arg;
    fc_close_rc = tsdbc_spool_close(fc_sp);
    return NULL;
}

/* runs inside tsdbc_spool_flush after it took its target: records behind the target, then the drainer may go */
static void fc_hook(tsdbc_spool *sp)
{
    (void)sp;
    tsdbc_test_spool_flush_hook = NULL;
    int rc = 0;
    for (int i = 0; i < 3 && rc == 0; i++) {
        int64_t t = 5000 + i;
        float v = (float)i;
        rc = tsdbc_spool_write(fc_sp, "fc.late", &t, &v, 1);
    }
    fc_late_rc = rc;
    atomic_store(&fc_px->release, 1);
    if (!fc_race)
        return;
    /* the six before the target acknowledged, "fc.late" held: no unlink and too few acks, the cursor is not written */
    tsdbc_spool_stats st = {0};
    for (int i = 0; i < 20000 && (tsdbc_spool_stats_get(fc_sp, &st) != 0 || st.drained_records < 6); i++)
        usleep(1000);
    CHECK(st.drained_records == 6);
    CHECK(fc_cursor(NULL) < 6); /* else this case tests nothing */
    tsdbc_test_spool_close_hook = fc_close_hook;
    CHECK(pthread_create(&fc_closer, NULL, fc_closer_fn, NULL) == 0);
    for (int i = 0; i < 20000 && !atomic_load(&fc_closing); i++)
        usleep(1000);
    CHECK(atomic_load(&fc_closing));
}

/* What flush returned 0 for is behind a durable cursor (mutant flushnocursor), even when records written behind its
 * target keep the active segment (no unlink, fewer than SPOOL_CURSOR_EVERY acks): otherwise a power cut after the
 * flush replays them, and an older value wins over a later write of another client. The proxy holds the drainer's
 * lookup of "fc.early" until flush took its target and the hook wrote "fc.late" behind it, then holds the lookup of
 * "fc.late", so nothing after the target is acknowledged while the cursor is read. */
/* race: a close begins while the flush waits (the hook starts it; mutant flushcloserace). The close writes the cursor
 * only once the flush is gone, so the flush must not answer 0 for acknowledged records behind no durable cursor. */
static void test_flush_cursor_durable(const char *root, bool race)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64], cur[PATH_MAX + 16];
    join_path(dbdir, sizeof dbdir, root, race ? "fr_db" : "fc_db");
    join_path(sdir, sizeof sdir, root, race ? "fr_spool" : "fc_spool");
    snprintf(cur, sizeof cur, "%s/cursor.spool", sdir);
    fc_cur = cur;
    fc_race = race;
    atomic_store(&fc_closing, 0);
    atomic_store(&fc_go, 0);
    fc_close_rc = -1;
    srv s;
    srv_start(&s, dbdir);
    int pport = 0;
    int lfd = proxy_listen(&pport);
    delay_first_proxy px = {.lfd = lfd, .srv_port = s.port, .no_delay_first = true, .gate_name = "fc.early",
                            .hold_name = "fc.late"};
    fc_px = &px;
    pthread_t pth;
    CHECK(pthread_create(&pth, NULL, delay_first_proxy_main, &px) == 0);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.no_mem = 1;
    o.fsync = 1;
    o.segment_bytes = 1u << 20; /* one segment: no unlink writes the cursor */
    o.max_bytes = 4u << 20;
    o.compression = 0;
    o.compression_set = 1;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 50;
    OK(tsdbc_spool_open(addr, &o, &fc_sp));
    for (int i = 0; i < 6; i++) {
        int64_t t = 1000 + i;
        float v = (float)i;
        OK(tsdbc_spool_write(fc_sp, "fc.early", &t, &v, 1));
    }
    fc_late_rc = -1;
    tsdbc_test_spool_flush_hook = fc_hook;
    int frc = tsdbc_spool_flush(fc_sp, 20000);
    tsdbc_test_spool_flush_hook = NULL;
    ssize_t got = 0;
    uint64_t acked = fc_cursor(&got); /* read before the close may go on and write it */
    OK(fc_late_rc);
    if (race) {
        if (frc == 0 && acked < 6)
            fprintf(stderr, "test_flush_cursor_durable(race): flush returned 0 during a close with cursor %llu, "
                            "want 6 or TSDB_ERR_STOPPED\n", (unsigned long long)acked);
        CHECK(frc == TSDB_ERR_STOPPED || (frc == 0 && acked >= 6));
    } else {
        OK(frc);
        tsdbc_spool_stats st = {0};
        OK(tsdbc_spool_stats_get(fc_sp, &st));
        CHECK(st.queued_records == 3); /* the three behind the target wait for their lookup */
        if (got != 24 || acked < 6)
            fprintf(stderr, "test_flush_cursor_durable: cursor.spool has %zd bytes, cursor %llu, want 6\n", got,
                    (unsigned long long)acked);
        CHECK(got == 24 && acked == 6);
    }

    atomic_store(&px.release, 1); /* a spool that never called the hook still drains, and the test ends */
    atomic_store(&px.unhold, 1);
    if (race) {
        atomic_store(&fc_go, 1);
        if (atomic_load(&fc_closing))
            pthread_join(fc_closer, NULL);
        else
            fc_close_rc = tsdbc_spool_close(fc_sp);
        OK(fc_close_rc);
        tsdbc_test_spool_close_hook = NULL;
    } else {
        OK(tsdbc_spool_flush(fc_sp, 20000));
        OK(tsdbc_spool_close(fc_sp));
    }
    fc_sp = NULL;
    atomic_store(&px.stop, 1);
    pthread_join(pth, NULL);
    close(lfd);
    if (race) { /* what the close left on disk (the drainer may have sent "fc.late" first) goes out from a reopen */
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        OK(tsdbc_spool_open(addr, &o, &fc_sp));
        OK(tsdbc_spool_flush(fc_sp, 20000)); /* the server's counts below say what arrived, once */
        OK(tsdbc_spool_close(fc_sp));
        fc_sp = NULL;
    }
    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    const char *names[2] = {"fc.early", "fc.late"};
    size_t want[2] = {6, 3};
    for (int k = 0; k < 2; k++) {
        tsdb_sid id = 0;
        tsdb_points pts = {0};
        OK(tsdbc_series(c, names[k], 0, &id));
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == want[k]);
        free(pts.ts);
        free(pts.values);
    }
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_flush_cursor_durable%s\n", race ? " (close race)" : "");
}

/* A spool directory that exists inside a parent this process may not read (an execute-only /var/spool/tsdb made by
 * root) opens: its entry was made durable by whoever made it, and an open that tried to sync the parent first failed
 * there (mutant parentdenied). A spool that this process creates there still needs the parent: that open fails. */
static void test_open_under_unreadable_parent(const char *root)
{
    if (geteuid() == 0) {
        printf("SKIP: test_open_under_unreadable_parent (root reads every directory)\n");
        return;
    }
    char parent[PATH_MAX], sdir[PATH_MAX], other[PATH_MAX];
    join_path(parent, sizeof parent, root, "xo_parent");
    join_path(sdir, sizeof sdir, parent, "spool");
    join_path(other, sizeof other, parent, "new_spool");
    CHECK(mkdir(parent, 0755) == 0);
    CHECK(mkdir(sdir, 0755) == 0);
    CHECK(chmod(parent, 0311) == 0); /* write and search, no read: open(O_RDONLY) fails with EACCES */
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.fsync = 1;
    tsdbc_spool *sp = NULL;
    int rc = tsdbc_spool_open("127.0.0.1:1", &o, &sp);
    if (rc != 0)
        fprintf(stderr, "test_open_under_unreadable_parent: open of an existing spool -> %s\n", tsdbc_strerror(rc));
    CHECK(rc == 0);
    if (sp)
        OK(tsdbc_spool_close(sp));
    o.spool_dir = other;
    sp = NULL;
    CHECK(tsdbc_spool_open("127.0.0.1:1", &o, &sp) == TSDB_ERR_IO);
    if (sp)
        tsdbc_spool_close(sp);
    /* The failed open must not leave its new directory behind: a retry would find it existing, skip the parent
     * fsync it never got and open a spool whose entry a power loss can take away (mutant mkdirkeep). */
    sp = NULL;
    rc = tsdbc_spool_open("127.0.0.1:1", &o, &sp);
    if (rc != TSDB_ERR_IO)
        fprintf(stderr, "test_open_under_unreadable_parent: retry of a new spool -> %s\n", tsdbc_strerror(rc));
    CHECK(rc == TSDB_ERR_IO);
    if (sp)
        tsdbc_spool_close(sp);
    CHECK(chmod(parent, 0755) == 0);
    printf("PASS: test_open_under_unreadable_parent\n");
}

/* Regression test: a failed connect() when nothing has been sent must NOT leave in_flight_seq
 * non-zero, so both close() spills and mid-run mem_bytes overflow spills pack all offline ring
 * records into compressed FLAG_BATCH frames instead of splitting off uncompressed head frames. */
static void test_connect_failure_spills_as_flag_batch(const char *root)
{
    /* Part A: connect failure + close() -> single 10-record FLAG_BATCH frame */
    {
        char sdir[PATH_MAX];
        join_path(sdir, sizeof sdir, root, "t17a_spool");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 4096;
        o.segment_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

        int64_t t0 = 1000;
        float v0 = 0.0f;
        OK(tsdbc_spool_write(sp, "offline.batch", &t0, &v0, 1));

        /* Wait until drainer wakes up, attempts connect to 127.0.0.1:1, fails, and enters backoff. */
        tsdbc_spool_stats st = {0};
        for (int w = 0; w < 500; w++) {
            OK(tsdbc_spool_stats_get(sp, &st));
            if (st.last_error != 0)
                break;
            usleep(10000);
        }
        CHECK(st.last_error != 0);

        for (int i = 1; i < 10; i++) {
            int64_t ti = 1000 + i;
            float vi = (float)i;
            OK(tsdbc_spool_write(sp, "offline.batch", &ti, &vi, 1));
        }
        tsdbc_spool_close(sp);

        char seg[PATH_MAX];
        join_path(seg, sizeof seg, sdir, "seg-0000000000000001.spool");
        int fd = open(seg, O_RDONLY);
        CHECK(fd >= 0);
        if (fd >= 0) {
            struct stat fst;
            CHECK(fstat(fd, &fst) == 0 && fst.st_size > 16);
            uint64_t off = 16;
            int nframes = 0;
            while (off < (uint64_t)fst.st_size) {
                uint8_t hdr[28];
                CHECK(pread(fd, hdr, sizeof hdr, (off_t)off) == (ssize_t)sizeof hdr);
                uint32_t plen = get_u32_le_t(hdr);
                uint64_t seq = (uint64_t)get_u32_le_t(hdr + 8) | ((uint64_t)get_u32_le_t(hdr + 12) << 32);
                uint8_t flags = hdr[8 + 9];
                uint32_t rc = get_u32_le_t(hdr + 8 + 16);
                CHECK(flags == 0x04u); /* SPOOL_FLAG_BATCH */
                CHECK(seq == 10u);
                CHECK(rc == 10u);
                nframes++;
                off += 8u + plen;
            }
            CHECK(nframes == 1);
            CHECK(off == (uint64_t)fst.st_size);
            close(fd);
        }
    }

    /* Part B: connect failure + mid-run mem_bytes overflow spill -> every frame is FLAG_BATCH */
    {
        char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
        join_path(dbdir, sizeof dbdir, root, "t17b_db");
        join_path(sdir, sizeof sdir, root, "t17b_spool");

        tsdbc_spool_options o;
        tsdbc_spool_options_init(&o);
        o.spool_dir = sdir;
        o.mem_bytes = 512;
        o.segment_bytes = 16384;
        o.initial_backoff_ms = 5000;
        o.max_backoff_ms = 5000;

        tsdbc_spool *sp = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o, &sp));

        int64_t t0 = 1000;
        float v0 = 0.0f;
        OK(tsdbc_spool_write(sp, "offline.overflow", &t0, &v0, 1));

        tsdbc_spool_stats st = {0};
        for (int w = 0; w < 500; w++) {
            OK(tsdbc_spool_stats_get(sp, &st));
            if (st.last_error != 0)
                break;
            usleep(10000);
        }
        CHECK(st.last_error != 0);

        for (int i = 1; i < 21; i++) {
            int64_t ti = 1000 + i;
            float vi = (float)i;
            OK(tsdbc_spool_write(sp, "offline.overflow", &ti, &vi, 1));
        }
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.disk_bytes > 0);
        tsdbc_spool_close(sp);

        char seg[PATH_MAX];
        join_path(seg, sizeof seg, sdir, "seg-0000000000000001.spool");
        int fd = open(seg, O_RDONLY);
        CHECK(fd >= 0);
        if (fd >= 0) {
            struct stat fst;
            CHECK(fstat(fd, &fst) == 0 && fst.st_size > 16);
            uint64_t off = 16;
            int nframes = 0;
            uint64_t total_orig = 0;
            while (off < (uint64_t)fst.st_size) {
                uint8_t hdr[28];
                CHECK(pread(fd, hdr, sizeof hdr, (off_t)off) == (ssize_t)sizeof hdr);
                uint32_t plen = get_u32_le_t(hdr);
                uint8_t flags = hdr[8 + 9];
                uint32_t rc = get_u32_le_t(hdr + 8 + 16);
                /* Frame 0 (covering seq 1) must be a multi-record FLAG_BATCH, never a split-off raw seq 1. */
                if (nframes == 0)
                    CHECK(flags == 0x04u && rc > 1u);
                total_orig += (flags & 0x04u) ? (uint64_t)rc : 1u;
                nframes++;
                off += 8u + plen;
            }
            CHECK(nframes >= 1);
            CHECK(total_orig == 21u);
            CHECK(off == (uint64_t)fst.st_size);
            close(fd);
        }

        srv s;
        srv_start(&s, dbdir);
        snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);
        o.initial_backoff_ms = 20;
        o.max_backoff_ms = 80;
        OK(tsdbc_spool_open(addr, &o, &sp));
        OK(tsdbc_spool_flush(sp, 10000));
        OK(tsdbc_spool_stats_get(sp, &st));
        CHECK(st.drained_records == 21);
        CHECK(st.queued_records == 0);
        tsdbc_spool_close(sp);

        tsdbc *c = NULL;
        OK(connect_local(s.port, &c));
        tsdb_sid id = 0;
        OK(tsdbc_series(c, "offline.overflow", 0, &id));
        tsdb_points pts = {0};
        OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        CHECK(pts.n == 21 && pts.ts[0] == 1000 && pts.ts[20] == 1020);
        free(pts.ts);
        free(pts.values);
        tsdbc_close(c);
        srv_stop(&s);
    }

    printf("PASS: test_connect_failure_spills_as_flag_batch\n");
}

/* Proxy that injects transient faults (EOF/IO and UNAVAILABLE; the latter surfaces to
 * send_rows_to_conn when o.retry_budget_ms = -1 disables client-level retries) on the
 * SERIES / SERIES_TYPE fallback after SERIES_CREATE returns TSDB_ERR_INVALID, and can inject
 * TSDB_ERR_INVALID on SERIES_CREATE for a non-existent series so lookup returns TSDB_ERR_NOTFOUND
 * (must stay permanently rejected). */
typedef struct lookup_fault_proxy {
    int lfd;
    int srv_port;
    _Atomic int64_t lookup_io_left;
    _Atomic int64_t lookup_unavail_left;
    _Atomic int64_t type_unavail_left;
    _Atomic int64_t type_io_left;
    _Atomic int64_t create_invalid_left;
    _Atomic int64_t faults_injected;
    _Atomic int64_t stop;
} lookup_fault_proxy;

static void *lookup_fault_proxy_main(void *arg)
{
    lookup_fault_proxy *px = arg;
    while (!atomic_load(&px->stop)) {
        fd_set rf;
        FD_ZERO(&rf);
        FD_SET(px->lfd, &rf);
        struct timeval tv = {.tv_sec = 0, .tv_usec = 50000};
        if (select(px->lfd + 1, &rf, NULL, NULL, &tv) <= 0)
            continue;
        int cfd = accept(px->lfd, NULL, NULL);
        if (cfd < 0)
            continue;
        int sfd = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = htons((uint16_t)px->srv_port)};
        inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
        if (sfd < 0 || connect(sfd, (struct sockaddr *)&sa, sizeof sa) != 0) {
            if (sfd >= 0)
                close(sfd);
            close(cfd);
            continue;
        }
        for (;;) {
            uint8_t hdr[9];
            if (!proxy_read_all(cfd, hdr, 9))
                break;
            uint32_t flen = get_u32_le_t(hdr);
            uint32_t rid = get_u32_le_t(hdr + 4);
            if (flen < 5 || flen > (16u << 20))
                break;
            size_t blen = flen - 5;
            uint8_t op = hdr[8];
            uint8_t *body = blen ? malloc(blen) : NULL;
            if ((blen && !body) || (blen && !proxy_read_all(cfd, body, blen))) {
                free(body);
                break;
            }
            if (op == TSDB_OP_SERIES_CREATE && atomic_load(&px->create_invalid_left) > 0) {
                atomic_fetch_sub(&px->create_invalid_left, 1);
                atomic_fetch_add(&px->faults_injected, 1);
                free(body);
                uint8_t rep[13];
                put_u32_le_t(rep, 4 + 1 + 4);
                put_u32_le_t(rep + 4, rid);
                rep[8] = TSDB_OP_REPLY;
                put_u32_le_t(rep + 9, (uint32_t)TSDB_ERR_INVALID);
                if (!proxy_write_all(cfd, rep, sizeof rep))
                    break;
                continue;
            }
            if (op == TSDB_OP_SERIES) {
                if (atomic_load(&px->lookup_io_left) > 0) {
                    atomic_fetch_sub(&px->lookup_io_left, 1);
                    atomic_fetch_add(&px->faults_injected, 1);
                    free(body);
                    break; /* EOF -> TSDB_ERR_IO */
                }
                if (atomic_load(&px->lookup_unavail_left) > 0) {
                    atomic_fetch_sub(&px->lookup_unavail_left, 1);
                    atomic_fetch_add(&px->faults_injected, 1);
                    free(body);
                    uint8_t rep[13];
                    put_u32_le_t(rep, 4 + 1 + 4);
                    put_u32_le_t(rep + 4, rid);
                    rep[8] = TSDB_OP_REPLY;
                    put_u32_le_t(rep + 9, (uint32_t)TSDB_ERR_UNAVAILABLE);
                    if (!proxy_write_all(cfd, rep, sizeof rep))
                        break;
                    continue;
                }
            } else if (op == TSDB_OP_SERIES_TYPE) {
                if (atomic_load(&px->type_unavail_left) > 0) {
                    atomic_fetch_sub(&px->type_unavail_left, 1);
                    atomic_fetch_add(&px->faults_injected, 1);
                    free(body);
                    uint8_t rep[13];
                    put_u32_le_t(rep, 4 + 1 + 4);
                    put_u32_le_t(rep + 4, rid);
                    rep[8] = TSDB_OP_REPLY;
                    put_u32_le_t(rep + 9, (uint32_t)TSDB_ERR_UNAVAILABLE);
                    if (!proxy_write_all(cfd, rep, sizeof rep))
                        break;
                    continue;
                }
                if (atomic_load(&px->type_io_left) > 0) {
                    atomic_fetch_sub(&px->type_io_left, 1);
                    atomic_fetch_add(&px->faults_injected, 1);
                    free(body);
                    break; /* EOF -> TSDB_ERR_IO */
                }
            }
            bool ok = proxy_write_all(sfd, hdr, 9) && (!blen || proxy_write_all(sfd, body, blen));
            free(body);
            if (!ok)
                break;
            uint8_t rhdr[9];
            if (!proxy_read_all(sfd, rhdr, 9))
                break;
            uint32_t rlen = get_u32_le_t(rhdr);
            if (rlen < 5 || rlen > (16u << 20))
                break;
            size_t rblen = rlen - 5;
            uint8_t *rbody = rblen ? malloc(rblen) : NULL;
            if ((rblen && !rbody) || (rblen && !proxy_read_all(sfd, rbody, rblen))) {
                free(rbody);
                break;
            }
            ok = proxy_write_all(cfd, rhdr, 9) && (!rblen || proxy_write_all(cfd, rbody, rblen));
            free(rbody);
            if (!ok)
                break;
        }
        close(sfd);
        close(cfd);
    }
    return NULL;
}

static void test_fallback_lookup_transient_vs_permanent_errors(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX];
    join_path(dbdir, sizeof dbdir, root, "t18_db");
    join_path(sdir, sizeof sdir, root, "t18_spool");
    srv s;
    srv_start(&s, dbdir);

    /* Pre-create "unique.fault" with TSDB_SERIES_UNIQUE_TS so default SERIES_CREATE returns TSDB_ERR_INVALID. */
    tsdbc *pre = NULL;
    tsdb_sid pre_id = 0;
    OK(connect_local(s.port, &pre));
    OK(tsdbc_series_create_ex(pre, "unique.fault", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pre_id));
    tsdbc_close(pre);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in sa = {.sin_family = AF_INET, .sin_port = 0};
    inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);
    CHECK(bind(lfd, (struct sockaddr *)&sa, sizeof sa) == 0);
    CHECK(listen(lfd, 16) == 0);
    socklen_t sl = sizeof sa;
    CHECK(getsockname(lfd, (struct sockaddr *)&sa, &sl) == 0);
    int pport = ntohs(sa.sin_port);

    lookup_fault_proxy px = {.lfd = lfd, .srv_port = s.port};
    atomic_store(&px.lookup_io_left, 1);
    atomic_store(&px.lookup_unavail_left, 1);
    atomic_store(&px.type_unavail_left, 1);
    atomic_store(&px.type_io_left, 1);
    atomic_store(&px.create_invalid_left, 0);
    atomic_store(&px.faults_injected, 0);
    atomic_store(&px.stop, 0);
    pthread_t pth;
    CHECK(pthread_create(&pth, NULL, lookup_fault_proxy_main, &px) == 0);

    char addr[64];
    snprintf(addr, sizeof addr, "127.0.0.1:%d", pport);
    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.retry_budget_ms = -1; /* disable client retry so UNAVAILABLE surfaces directly to send_rows_to_conn */
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 80;

    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* Part 1: transient IO/UNAVAILABLE on SERIES and SERIES_TYPE must retry, never permanently reject. */
    int64_t t1 = 1700000000000LL;
    float v1 = 42.5f;
    OK(tsdbc_spool_write(sp, "unique.fault", &t1, &v1, 1));
    OK(tsdbc_spool_flush(sp, 10000));

    tsdbc_spool_stats st;
    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(atomic_load(&px.faults_injected) == 4);
    CHECK(st.reconnects >= 5); /* initial connect + 1 reconnect per injected IO/UNAVAILABLE fault */
    CHECK(st.drained_records == 1);
    CHECK(st.rejected_records == 0);
    CHECK(st.queued_records == 0);

    /* Part 2: permanent rejection preserved when SERIES_CREATE returns INVALID and lookup returns NOTFOUND. */
    atomic_store(&px.create_invalid_left, 1);
    int64_t t2 = 1700000001000LL;
    float v2 = 9.5f;
    OK(tsdbc_spool_write(sp, "never.created", &t2, &v2, 1));
    OK(tsdbc_spool_flush(sp, 10000));

    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(atomic_load(&px.faults_injected) == 5);
    CHECK(st.drained_records == 1);
    CHECK(st.rejected_records == 1);
    CHECK(st.queued_records == 0);

    /* Part 3: permanent rejection preserved when existing UNIQUE_TS series has a mismatched type. */
    int64_t t3 = 1700000002000LL;
    int64_t iv3 = 99;
    tsdb_values v3 = {.type = TSDB_INT64, .values = &iv3, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "unique.fault", NULL, &t3, &v3, 1));
    OK(tsdbc_spool_flush(sp, 10000));

    OK(tsdbc_spool_stats_get(sp, &st));
    CHECK(st.drained_records == 1);
    CHECK(st.rejected_records == 2);
    CHECK(st.queued_records == 0);

    tsdbc_spool_close(sp);
    atomic_store(&px.stop, 1);
    pthread_join(pth, NULL);
    close(lfd);

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));
    tsdb_points pts = {0};
    OK(tsdbc_query_points(c, pre_id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
    CHECK(pts.n == 1 && pts.ts[0] == t1 && pts.values[0] == 42.5f);
    free(pts.ts);
    free(pts.values);
    tsdb_sid missing = 0;
    CHECK(tsdbc_series(c, "never.created", 0, &missing) == TSDB_ERR_NOTFOUND);
    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_fallback_lookup_transient_vs_permanent_errors\n");
}

/* ------------------------------------------------------------------ power loss and failed fsyncs (crashfs)
 *
 * A child process spools records under crashfs, whose power cut (or EIO, in eio mode) lands at the w-th tracked file
 * operation, w = 0, 1, 2, ... until a run gets through (the power then fails as it exits: AT_EXIT). Phase 1 writes
 * CR_RECS records offline (127.0.0.1:1 refuses), across rotations, and closes; phase 2 reopens against tsdbd,
 * flushes, and once flush returned 0 overwrites every record through a plain connection ("another client"), then
 * closes. The child logs what each call answered into a file outside the crashfs root. Then the parent recovers:
 * opens the spool again without the shim, flushes to tsdbd, and reads the series back. Invariants:
 *  - sync mode (no_mem, fsync): every record whose write returned 0 is in tsdb; ring mode (fsync off): every record
 *    written before a close that returned 0 (close() always syncs);
 *  - every record is in tsdb whole or not at all, with the value it was spooled with;
 *  - once the overwrite was done (flush had returned 0), no replay of the spool brings an older value back: a cursor
 *    acknowledged by flush is durable;
 *  - cursor.spool is whole or absent (it is replaced by rename);
 *  - an EIO the shim injected up to the end of phase 1's close is reported to the application (a write error,
 *    stats.failed or close's answer), never swallowed (fsyncgate: the spool must stop). A close that hid one let the
 *    child go on in the same boot behind a directory whose syncs then lied, and a later cursor was lost (synceio
 *    step 49: an older value replayed).
 */

#define CR_RECS 12
#define CR_ROWS 64
#define CR_BIG 256 /* the last record's rows: more bytes than mem_bytes, so ring mode writes it to disk at once */
#define CR_TS0 1000000

static int cr_rows(int i)
{
    return i == CR_RECS - 1 ? CR_BIG : CR_ROWS;
}

static char cr_self[PATH_MAX];
static char cr_shim[PATH_MAX];
static const char *cr_mutant;

static int64_t cr_ts(int i, int j)
{
    return CR_TS0 + (int64_t)i * 1000 + j;
}

static float cr_val(int i, int j, bool over)
{
    uint32_t x = (uint32_t)(i * 7919 + j * 104729 + 1) * 2654435761u;
    float v = (float)(x % 1000003u) / 8.0f;
    return over ? -1.0f - v : v; /* spooled values are >= 0, the overwrites < 0 */
}

static void cr_ack(const char *ackfile, const char *line)
{
    int fd = open(ackfile, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd < 0)
        _exit(3);
    size_t n = strlen(line);
    if (write(fd, line, n) != (ssize_t)n)
        _exit(3);
    close(fd);
}

static void cr_opts(tsdbc_spool_options *o, const char *sdir, bool ring)
{
    tsdbc_spool_options_init(o);
    o->spool_dir = sdir;
    o->max_bytes = 1u << 20;
    o->segment_bytes = 4096; /* about four records a segment: rotations */
    o->compression = 0;
    o->compression_set = 1;
    o->initial_backoff_ms = 20;
    o->max_backoff_ms = 50;
    if (ring) {
        o->mem_bytes = 2048; /* two records, then a spill */
    } else {
        o->no_mem = 1;
        o->fsync = 1;
    }
}

static void cr_fill(int i, bool over, int64_t *ts, float *v)
{
    for (int j = 0; j < cr_rows(i); j++) {
        ts[j] = cr_ts(i, j);
        v[j] = cr_val(i, j, over);
    }
}

/* the child: argv = mode sdir ackfile addr port series markfile */
static int cr_child(char **a)
{
    bool ring = !strcmp(a[0], "ring");
    const char *sdir = a[1], *ack = a[2], *addr = a[3], *series = a[5], *mark = a[6];
    int port = atoi(a[4]);
    tsdbc_spool_options o;
    cr_opts(&o, sdir, ring);
    tsdbc_spool *sp = NULL;
    if (tsdbc_spool_open("127.0.0.1:1", &o, &sp) != 0) {
        cr_ack(ack, "openfail\n");
        return 0;
    }
    /* The child goes on writing after an error, as an application would: once the spool reported failed ("F"),
     * every later write must fail (a write accepted behind an fsync that lied is lost), and a write error that is not
     * fail-stop must still leave the records written after it durable. */
    bool failed = false, stopped = false, wrote[CR_RECS] = {0};
    char line[64];
    for (int i = 0; i < CR_RECS; i++) {
        int64_t ts[CR_BIG];
        float v[CR_BIG];
        cr_fill(i, false, ts, v);
        int rc = tsdbc_spool_write(sp, series, ts, v, (size_t)cr_rows(i));
        snprintf(line, sizeof line, rc == 0 ? "w %d\n" : "x %d\n", i);
        cr_ack(ack, line);
        wrote[i] = rc == 0;
        failed = failed || rc != 0;
        tsdbc_spool_stats st = {0};
        if (rc != 0 && !stopped && tsdbc_spool_stats_get(sp, &st) == 0 && st.failed) {
            stopped = true;
            cr_ack(ack, "F\n");
        }
    }
    tsdbc_spool_stats st = {0};
    if (!stopped && tsdbc_spool_stats_get(sp, &st) == 0 && st.failed) {
        failed = true;
        cr_ack(ack, "F\n");
    }
    int crc = tsdbc_spool_close(sp);
    cr_ack(ack, crc == 0 ? "c\n" : "cx\n"); /* "c": close() said every record is durable */
    failed = failed || crc != 0;
    if (*mark && access(mark, F_OK) == 0 && !failed)
        cr_ack(ack, "U\n"); /* the shim failed an I/O (close's syncs included) and the spool said nothing */
    if (failed)
        return 0; /* fail-stop: the application opens it again later (the parent does) */

    if (tsdbc_spool_open(addr, &o, &sp) != 0) {
        cr_ack(ack, "openfail2\n");
        return 0;
    }
    int frc = tsdbc_spool_flush(sp, 20000);
    if (frc != 0) {
        snprintf(line, sizeof line, "nf %d\n", frc);
        cr_ack(ack, line);
    } else {
        cr_ack(ack, "f\n");
        tsdbc *c = NULL;
        tsdb_sid id;
        bool ok = tsdbc_connect("127.0.0.1", port, &c) == 0 && tsdbc_series(c, series, 1, &id) == 0;
        for (int i = 0; i < CR_RECS && ok; i++) {
            int64_t ts[CR_BIG];
            float v[CR_BIG];
            cr_fill(i, true, ts, v);
            ok = !wrote[i] || tsdbc_insert_series(c, id, ts, v, (size_t)cr_rows(i)) == 0;
        }
        if (c)
            tsdbc_close(c);
        cr_ack(ack, ok ? "o\n" : "ofail\n");
    }
    tsdbc_spool_close(sp);
    cr_ack(ack, "end\n");
    return 0;
}

static bool cr_has(const char *acks, const char *line)
{
    size_t n = strlen(line);
    for (const char *p = acks; p && *p;) {
        const char *e = strchr(p, '\n');
        size_t l = e ? (size_t)(e - p) : strlen(p);
        if (l == n && !memcmp(p, line, n))
            return true;
        p = e ? e + 1 : NULL;
    }
    return false;
}

static char *cr_slurp(const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return calloc(1, 1);
    char *buf = calloc(1, 1 << 16);
    size_t n = buf ? fread(buf, 1, (1 << 16) - 1, f) : 0;
    (void)n;
    fclose(f);
    return buf;
}

/* One step. Returns 1 once the run got through without a cut (the sweep is done), 0 for a cut, -1 on a failure. */
static int cr_step(const char *root, const char *variant, bool ring, bool eio, const char *eio_on, int w, int port, bool tear)
{
    char dir[PATH_MAX + 64], sdir[PATH_MAX + 80], ack[PATH_MAX + 64], mark[PATH_MAX + 64], series[96], addr[64], ps[16], ws[16], sd[16];
    snprintf(dir, sizeof dir, "%s/cr_%s_%d", root, variant, w);
    snprintf(sdir, sizeof sdir, "%s/a/b/spool", dir); /* mkdir_p makes three directories, each entry synced */
    snprintf(ack, sizeof ack, "%s/cr_%s_%d.ack", root, variant, w);
    snprintf(mark, sizeof mark, "%s/cr_%s_%d.mark", root, variant, w);
    snprintf(series, sizeof series, "cr.%s.%d", variant, w);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", port);
    snprintf(ps, sizeof ps, "%d", port);
    snprintf(ws, sizeof ws, "%d", w);
    snprintf(sd, sizeof sd, "%d", w + 1);
    rm_rf(dir);
    unlink(ack);
    unlink(mark);
    mkdir(dir, 0755);
    /* Last write wins on this series, as the spool assumes: a record acknowledged by the server but not yet behind a
     * durable cursor is sent again after a cut (at least once), which on a default series (duplicate timestamps kept,
     * 0.12) would be a second row. A replay past a cursor that flush acknowledged shows as an older value. */
    tsdbc *pc = NULL;
    tsdb_sid pid_series;
    if (connect_local(port, &pc) != 0 ||
        tsdbc_series_create_ex(pc, series, TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &pid_series) != 0) {
        fprintf(stderr, "%s step %d: cannot create the series\n", variant, w);
        failures++;
        if (pc)
            tsdbc_close(pc);
        return -1;
    }
    tsdbc_close(pc);

    pid_t pid = fork();
    if (pid == 0) {
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        setenv("LD_PRELOAD", cr_shim, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", ws, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", tear ? "1" : "0", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (eio) {
            setenv("CRASHFS_MODE", "eio", 1);
            setenv("CRASHFS_MARK", mark, 1);
            if (eio_on)
                setenv("CRASHFS_EIO_ON", eio_on, 1);
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            if (!getenv("CR_DEBUG")) /* CR_DEBUG=1: the child's stderr (the shim's and the spool's lines) */
                dup2(null, 2);
        }
        execl(cr_self, "test_spool", "--crash-child", cr_mutant ? cr_mutant : "-", ring ? "ring" : "sync", sdir, ack,
              addr, ps, series, eio ? mark : "", (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st) || (WEXITSTATUS(st) != 0 && WEXITSTATUS(st) != 99)) {
        fprintf(stderr, "%s step %d: the child ended with status 0x%x\n", variant, w, st);
        failures++;
        return -1;
    }
    char *acks = cr_slurp(ack);
    bool marked = access(mark, F_OK) == 0;
    int ret = (WEXITSTATUS(st) == 0 && cr_has(acks, "end") && !marked) ? 1 : 0;
    int bad = 0;
#define CR_FAIL(...)                                                                                                   \
    do {                                                                                                               \
        fprintf(stderr, "%s step %d: ", variant, w);                                                                   \
        fprintf(stderr, __VA_ARGS__);                                                                                  \
        fprintf(stderr, " (acks: %s)\n", acks);                                                                         \
        bad++;                                                                                                         \
    } while (0)

    if (cr_has(acks, "U"))
        CR_FAIL("an injected I/O error was not reported to the application");
    const char *after_f = strstr(acks, "F\n"); /* the only line with an F */
    for (const char *p = after_f ? after_f + 2 : NULL; p && *p;) {
        if (p[0] == 'w' && p[1] == ' ')
            CR_FAIL("write %d was accepted after the spool reported failed", atoi(p + 2));
        p = strchr(p, '\n');
        p = p ? p + 1 : NULL;
    }
    if (cr_has(acks, "ofail")) /* the overwrite is outside crashfs: without it no replay would show */
        CR_FAIL("the child could not overwrite the records");
    if (ret == 1 && !cr_has(acks, "o")) /* the run that got through must check the cursor */
        CR_FAIL("the run got through without its overwrite");

    /* the cursor is whole or absent */
    char cur[PATH_MAX + 96];
    snprintf(cur, sizeof cur, "%s/cursor.spool", sdir);
    struct stat sb;
    if (stat(cur, &sb) == 0) {
        uint8_t buf[32] = {0};
        int fd = open(cur, O_RDONLY);
        ssize_t got = fd >= 0 ? read(fd, buf, sizeof buf) : -1;
        if (fd >= 0)
            close(fd);
        if (got != 24 || memcmp(buf, "TSDBCUR1", 8) != 0 || get_u32_le_t(buf + 20) != test_crc32c(buf, 20))
            CR_FAIL("cursor.spool is torn (%zd bytes)", got);
    }

    /* recovery: the application opens the spool again and drains it */
    tsdbc_spool_options o;
    cr_opts(&o, sdir, ring);
    tsdbc_spool *sp = NULL;
    int orc = tsdbc_spool_open(addr, &o, &sp);
    if (orc != 0) {
        CR_FAIL("reopen gave %d", orc);
    } else {
        int frc = tsdbc_spool_flush(sp, 20000);
        tsdbc_spool_stats ss = {0};
        OK(tsdbc_spool_stats_get(sp, &ss));
        if (frc != 0 || ss.failed)
            CR_FAIL("recovery flush gave %d (failed %d)", frc, ss.failed);
        tsdbc_spool_close(sp);
    }

    /* what reached tsdb */
    int count[CR_RECS] = {0};
    tsdbc *c = NULL;
    tsdb_sid id;
    tsdb_points pts = {0};
    if (connect_local(port, &c) != 0) {
        CR_FAIL("cannot connect to tsdbd");
    } else {
        int src = tsdbc_series(c, series, 0, &id);
        if (src == 0)
            OK(tsdbc_query_points(c, id, TSDB_TS_MIN, TSDB_TS_MAX, &pts));
        else if (src != TSDB_ERR_NOTFOUND)
            CR_FAIL("series lookup gave %d", src);
        tsdbc_close(c);
    }
    bool over = cr_has(acks, "o");
    for (size_t k = 0; k < pts.n; k++) {
        int64_t d = pts.ts[k] - CR_TS0;
        int i = (int)(d / 1000), j = (int)(d % 1000);
        if (d < 0 || i >= CR_RECS || j >= cr_rows(i)) {
            CR_FAIL("a row at %lld nobody wrote", (long long)pts.ts[k]);
            continue;
        }
        char wl[16];
        snprintf(wl, sizeof wl, "w %d", i);
        bool overwritten = over && cr_has(acks, wl);
        if (pts.values[k] != cr_val(i, j, overwritten))
            CR_FAIL("record %d row %d holds %g, not %g%s", i, j, (double)pts.values[k],
                    (double)cr_val(i, j, overwritten),
                    overwritten ? ": an acknowledged cursor went back and the spool replayed an older value" : "");
        count[i]++;
    }
    bool ring_claim = ring && cr_has(acks, "c") && !cr_has(acks, "F");
    for (int i = 0; i < CR_RECS; i++) {
        char wl[16], xl[16];
        snprintf(wl, sizeof wl, "w %d", i);
        snprintf(xl, sizeof xl, "x %d", i);
        if (ring_claim && cr_has(acks, xl))
            ring_claim = false;
    }
    for (int i = 0; i < CR_RECS; i++) {
        char wl[16];
        snprintf(wl, sizeof wl, "w %d", i);
        bool claimed = cr_has(acks, wl) && (!ring || ring_claim);
        if (count[i] != 0 && count[i] != cr_rows(i))
            CR_FAIL("record %d is in tsdb in part: %d of %d rows", i, count[i], cr_rows(i));
        else if (claimed && count[i] == 0)
            CR_FAIL("record %d was spooled (%s) and is lost", i, ring ? "close() saw no failure" : "write returned 0");
    }
    free(pts.ts);
    free(pts.values);
    free(acks);
#undef CR_FAIL
    if (bad) {
        failures += bad;
        return -1;
    }
    rm_rf(dir);
    unlink(ack);
    unlink(mark);
    return ret;
}

static void test_crash_sweeps(const char *root)
{
    struct stat sb;
    if (stat(cr_shim, &sb) != 0) {
#ifdef __APPLE__
        printf("SKIP: test_crash_sweeps (no libcrashfs.so on macOS)\n");
        return;
#else
        fprintf(stderr, "test_crash_sweeps: %s is missing\n", cr_shim);
        failures++;
        return;
#endif
    }
    char db[PATH_MAX];
    join_path(db, sizeof db, root, "cr_db");
    srv sv;
    srv_start(&sv, db);
    static const struct {
        const char *name;
        bool ring, eio;
        const char *eio_on;
    } v[] = {
        {"syncpower", false, false, NULL}, {"ringpower", true, false, NULL}, {"synceio", false, true, "fsync"},
        {"ringeio", true, true, "fsync"},  {"synceiow", false, true, NULL},
    };
    for (size_t k = 0; k < sizeof v / sizeof v[0]; k++) {
        int w = getenv("CR_FROM") ? atoi(getenv("CR_FROM")) : 0, r = 0, fails = 0;
        if (getenv("CR_ONLY") && strcmp(getenv("CR_ONLY"), v[k].name) != 0)
            continue; /* a debugging aid: one variant, from step CR_FROM */
        for (; w < 5000; w++) {
            r = cr_step(root, v[k].name, v[k].ring, v[k].eio, v[k].eio_on, w, sv.port, true);
            if (r < 0 && ++fails >= 3)
                break; /* the first few failures say enough */
            if (r == 1) {
                /* The run that got through is the only step whose overwrite ("o") makes a replay visible, and its
                 * power loss at exit kept or lost the unsynced directory operations by one draw of the tearing: run it
                 * again with every unsynced one lost, so a cursor rename left unsynced is undone for certain. */
                char nt[64];
                snprintf(nt, sizeof nt, "%s-notear", v[k].name);
                if (cr_step(root, nt, v[k].ring, v[k].eio, v[k].eio_on, w, sv.port, false) < 0)
                    fails++;
                break;
            }
        }
        CHECK(r == 1 || fails > 0);
        printf("%s: %d steps, %d failed\n", v[k].name, w + 1, fails);
    }
    srv_stop(&sv);
    if (!failures)
        printf("PASS: test_crash_sweeps\n");
}

typedef struct sp_count_ctx {
    size_t count;
} sp_count_ctx;

static int sp_count_cb(void *ctx, const int64_t *ts, const tsdb_values *v, size_t n)
{
    (void)ts;
    (void)v;
    sp_count_ctx *cc = ctx;
    cc->count += n;
    return 0;
}

typedef struct flt_conc_arg {
    tsdbc_spool *sp;
    int is_flush;
    const int64_t *ts;
    const float *vals;
    size_t n;
    int rc;
    pthread_mutex_t *mu;
    pthread_cond_t *cv;
    int *started;
} flt_conc_arg;

static void *flt_conc_fn(void *arg)
{
    flt_conc_arg *a = arg;
    pthread_mutex_lock(a->mu);
    (*a->started)++;
    pthread_cond_signal(a->cv);
    pthread_mutex_unlock(a->mu);
    if (a->is_flush)
        a->rc = tsdbc_spool_flush(a->sp, -1);
    else
        a->rc = tsdbc_spool_write(a->sp, "sp.conc", a->ts, a->vals, a->n);
    return NULL;
}

static void test_spool_filters(const char *root)
{
    char dbdir[PATH_MAX], sdir[PATH_MAX], addr[64];
    join_path(dbdir, sizeof dbdir, root, "t_flt_db");
    join_path(sdir, sizeof sdir, root, "t_flt_sp");

    srv s;
    srv_start(&s, dbdir);
    snprintf(addr, sizeof addr, "127.0.0.1:%d", s.port);

    /* Pre-create an existing lossless series to verify declaration from the batch's earliest timestamp,
     * and a series that was lossy then reset to NONE to verify the TSDB_LOSSY_TS_NOW fallback retry. */
    tsdbc *pre = NULL;
    tsdb_sid pre_sid = TSDB_SID_NONE;
    tsdb_sid reset_sid = TSDB_SID_NONE;
    OK(connect_local(s.port, &pre));
    OK(tsdbc_series_create(pre, "sp.preexisting", TSDB_FLOAT64, NULL, &pre_sid));
    {
        tsdb_lossy init_l = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.25, .from_ts = 50000, .max_gap_ms = 0};
        tsdb_lossy none_l = {.mode = TSDB_LOSSY_NONE, .from_ts = 200000};
        int64_t eff = 0;
        OK(tsdbc_series_create_lossy(pre, "sp.reset_none", TSDB_FLOAT64, NULL, 0, &init_l, &reset_sid));
        OK(tsdbc_series_set_lossy(pre, reset_sid, &none_l, &eff));
    }
    tsdbc_close(pre);

    tsdbc_spool_options o;
    tsdbc_spool_options_init(&o);
    o.spool_dir = sdir;
    o.initial_backoff_ms = 20;
    o.max_backoff_ms = 100;
    tsdbc_spool *sp = NULL;
    OK(tsdbc_spool_open(addr, &o, &sp));

    /* 1. Deadband f64 */
    tsdb_filter_cfg db_cfg = {.mode = TSDB_LOSSY_DEADBAND, .band = 0.5, .max_gap_ms = 0};
    OK(tsdbc_spool_set_filter(sp, "sp.db", &db_cfg));
    int64_t db_ts[10];
    double db_vals[10] = {20.0, 20.1, 20.3, 20.5, 20.8, 20.9, 21.0, 20.1, 20.2, 20.3};
    for (int i = 0; i < 10; i++)
        db_ts[i] = 100000 + (int64_t)i * 1000;
    tsdb_values db_v = {.type = TSDB_FLOAT64, .values = db_vals, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "sp.db", NULL, db_ts, &db_v, 10));

    /* 2. Swinging-door f32 with pending point flushed by tsdbc_spool_flush */
    tsdb_filter_cfg sd_cfg = {.mode = TSDB_LOSSY_SWINGDOOR, .band = 0.25, .max_gap_ms = 0};
    OK(tsdbc_spool_set_filter(sp, "sp.sd", &sd_cfg));
    int64_t sd_ts[20];
    float sd_vals[20];
    for (int i = 0; i < 20; i++) {
        sd_ts[i] = 200000 + (int64_t)i * 1000;
        sd_vals[i] = (i < 10) ? (float)(10.0 + 2.0 * (double)i) : (float)(28.0 - 1.5 * (double)(i - 9));
    }
    OK(tsdbc_spool_write(sp, "sp.sd", sd_ts, sd_vals, 20));

    /* 3. Pre-existing lossless series gets declared via tsdbc_series_set_lossy */
    OK(tsdbc_spool_set_filter(sp, "sp.preexisting", &db_cfg));
    OK(tsdbc_spool_write_values(sp, "sp.preexisting", NULL, db_ts, &db_v, 10));

    /* 3b. Series reset to NONE with history entry at 200000 (> db_ts[0]) retries with TSDB_LOSSY_TS_NOW */
    OK(tsdbc_spool_set_filter(sp, "sp.reset_none", &db_cfg));
    OK(tsdbc_spool_write_values(sp, "sp.reset_none", NULL, db_ts, &db_v, 10));

    OK(tsdbc_spool_flush(sp, 10000));

    /* 4. Clearing filter (cfg == NULL) disables filtering for later writes */
    OK(tsdbc_spool_set_filter(sp, "sp.db", NULL));
    int64_t extra_ts[2] = {120000, 121000};
    double extra_vals[2] = {20.1, 20.1};
    tsdb_values extra_v = {.type = TSDB_FLOAT64, .values = extra_vals, .valid = NULL};
    OK(tsdbc_spool_write_values(sp, "sp.db", NULL, extra_ts, &extra_v, 2));
    OK(tsdbc_spool_flush(sp, 10000));

    /* 5. Nulls pass through spool filter and reset deadband anchor */
    OK(tsdbc_spool_set_filter(sp, "sp.nulls", &db_cfg));
    int64_t nts[5] = {300000, 301000, 302000, 303000, 304000};
    double nvals[5] = {10.0, 10.1, 0.0, 10.1, 10.2};
    uint8_t nvalid[1] = {0x1b}; /* bit 2 (ts=302000) is null */
    tsdb_values nv = {.type = TSDB_FLOAT64, .values = nvals, .valid = nvalid};
    OK(tsdbc_spool_write_values(sp, "sp.nulls", NULL, nts, &nv, 5));
    OK(tsdbc_spool_flush(sp, 10000));
    OK(tsdbc_spool_close(sp));

    /* 6. Offline close flush + deterministic reopen (SIGSTOP server until filter is registered) */
    {
        char sdir2[PATH_MAX];
        join_path(sdir2, sizeof sdir2, root, "t_flt_offline_sp");
        tsdbc_spool_options o2;
        tsdbc_spool_options_init(&o2);
        o2.spool_dir = sdir2;
        o2.initial_backoff_ms = 20;
        o2.max_backoff_ms = 100;
        tsdbc_spool *sp2 = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &o2, &sp2));
        OK(tsdbc_spool_set_filter(sp2, "sp.close_flush", &sd_cfg));
        OK(tsdbc_spool_write(sp2, "sp.close_flush", sd_ts, sd_vals, 20));
        OK(tsdbc_spool_close(sp2));

        safe_kill(s.pid, SIGSTOP);
        OK(tsdbc_spool_open(addr, &o2, &sp2));
        OK(tsdbc_spool_set_filter(sp2, "sp.close_flush", &sd_cfg));
        safe_kill(s.pid, SIGCONT);
        OK(tsdbc_spool_flush(sp2, 10000));
        OK(tsdbc_spool_close(sp2));
    }

    /* 7. TSDBC_SPOOL_BLOCK + full spool + unreachable server + pending point must NOT hang flush/close
     *    and MUST roll back on timed-out flush and persist the pending endpoint on close(). */
    {
        char sdir3[PATH_MAX];
        join_path(sdir3, sizeof sdir3, root, "t_flt_blk_sp");
        tsdbc_spool_options ob;
        tsdbc_spool_options_init(&ob);
        ob.spool_dir = sdir3;
        ob.no_mem = 1;
        ob.compression_set = 1;
        ob.compression = 0;
        ob.max_bytes = 256;
        ob.full_policy = TSDBC_SPOOL_BLOCK;
        ob.initial_backoff_ms = 5000;
        ob.max_backoff_ms = 5000;
        tsdbc_spool *spb = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &ob, &spb));
        OK(tsdbc_spool_set_filter(spb, "sp.blk_sd", &sd_cfg));
        /* Write a ramp (keeps start + elbow emitted, end pending in memory). */
        OK(tsdbc_spool_write(spb, "sp.blk_sd", sd_ts, sd_vals, 20));
        /* Fill remaining space with tiny 1-row bool frames (38 B each) so < 38 B remains,
         * guaranteeing the 49 B pending float32 point cannot fit without hitting max_bytes. */
        for (int k = 0; k < 20; k++) {
            tsdbc_spool_stats sst;
            OK(tsdbc_spool_stats_get(spb, &sst));
            if (sst.queued_bytes + 38 > ob.max_bytes)
                break;
            int64_t kt = 500000 + k * 1000;
            uint8_t bv = 1;
            tsdb_values bvv = {.type = TSDB_BOOL, .values = &bv, .valid = NULL};
            OK(tsdbc_spool_write_values(spb, "b", NULL, &kt, &bvv, 1));
        }
        /* Flush with short timeout must return TSDB_ERR_IO promptly and roll back pending state. */
        int frc = tsdbc_spool_flush(spb, 150);
        CHECK(frc == TSDB_ERR_IO);
        /* Close must return promptly (not deadlock under BLOCK) and force-write the pending point. */
        OK(tsdbc_spool_close(spb));

        /* Reopen against live server with higher max_bytes and confirm all 3 points arrive. */
        ob.max_bytes = 64 * 1024;
        ob.initial_backoff_ms = 20;
        ob.max_backoff_ms = 100;
        safe_kill(s.pid, SIGSTOP);
        OK(tsdbc_spool_open(addr, &ob, &spb));
        OK(tsdbc_spool_set_filter(spb, "sp.blk_sd", &sd_cfg));
        safe_kill(s.pid, SIGCONT);
        OK(tsdbc_spool_flush(spb, 10000));
        OK(tsdbc_spool_close(spb));
    }

    /* 8. Concurrent writers + flush blocked on filter_cv/space_cv during close() (UAF regression). */
    {
        char sdir4[PATH_MAX];
        join_path(sdir4, sizeof sdir4, root, "t_flt_conc_sp");
        tsdbc_spool_options oc;
        tsdbc_spool_options_init(&oc);
        oc.spool_dir = sdir4;
        oc.no_mem = 1;
        oc.compression_set = 1;
        oc.compression = 0;
        oc.max_bytes = 256;
        oc.full_policy = TSDBC_SPOOL_BLOCK;
        oc.initial_backoff_ms = 5000;
        oc.max_backoff_ms = 5000;
        tsdbc_spool *spc = NULL;
        OK(tsdbc_spool_open("127.0.0.1:1", &oc, &spc));
        OK(tsdbc_spool_set_filter(spc, "sp.conc", &sd_cfg));
        /* Fill spool so subsequent filtered writers and flush all block. */
        for (int k = 0; k < 20; k++) {
            tsdbc_spool_stats sst;
            OK(tsdbc_spool_stats_get(spc, &sst));
            if (sst.queued_bytes + 38 > oc.max_bytes)
                break;
            int64_t kt = 600000 + k * 1000;
            uint8_t bv = 1;
            tsdb_values bvv = {.type = TSDB_BOOL, .values = &bv, .valid = NULL};
            OK(tsdbc_spool_write_values(spc, "b", NULL, &kt, &bvv, 1));
        }

        pthread_mutex_t cmu = PTHREAD_MUTEX_INITIALIZER;
        pthread_cond_t ccv = PTHREAD_COND_INITIALIZER;
        int started = 0;
        flt_conc_arg args[3] = {
            {.sp = spc, .is_flush = 0, .ts = sd_ts, .vals = sd_vals, .n = 20, .rc = 0, .mu = &cmu, .cv = &ccv, .started = &started},
            {.sp = spc, .is_flush = 0, .ts = sd_ts, .vals = sd_vals, .n = 20, .rc = 0, .mu = &cmu, .cv = &ccv, .started = &started},
            {.sp = spc, .is_flush = 1, .ts = NULL, .vals = NULL, .n = 0, .rc = 0, .mu = &cmu, .cv = &ccv, .started = &started},
        };
        pthread_t th[3];
        for (int i = 0; i < 3; i++)
            CHECK(pthread_create(&th[i], NULL, flt_conc_fn, &args[i]) == 0);
        pthread_mutex_lock(&cmu);
        while (started < 3)
            pthread_cond_wait(&ccv, &cmu);
        pthread_mutex_unlock(&cmu);
        sched_yield();
        OK(tsdbc_spool_close(spc));
        for (int i = 0; i < 3; i++) {
            pthread_join(th[i], NULL);
            CHECK(args[i].rc == TSDB_ERR_STOPPED);
        }
        pthread_cond_destroy(&ccv);
        pthread_mutex_destroy(&cmu);
    }

    tsdbc *c = NULL;
    OK(connect_local(s.port, &c));

    /* Check sp.db */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series(c, "sp.db", 0, &sid));
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, sid, &l));
        CHECK(l.mode == TSDB_LOSSY_DEADBAND && l.band == 0.5 && l.max_gap_ms == 0 && l.from_ts == TSDB_LOSSY_TS_ALL);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 200000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 5); /* 3 filtered + 2 unfiltered after clear */
        tsdb_query_stats qst;
        OK(tsdbc_last_query_stats(c, &qst));
        CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) != 0);
    }
    /* Check sp.sd */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series(c, "sp.sd", 0, &sid));
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, sid, &l));
        CHECK(l.mode == TSDB_LOSSY_SWINGDOOR && l.band == 0.25 && l.max_gap_ms == 0 &&
              l.from_ts == TSDB_LOSSY_TS_ALL);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 300000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
        tsdb_query_stats qst;
        OK(tsdbc_last_query_stats(c, &qst));
        CHECK((qst.lossy_flags & TSDB_LOSSY_F_SWINGDOOR) != 0);
    }
    /* Check sp.preexisting (MUST report TSDB_LOSSY_F_DEADBAND for backlog rows!) */
    {
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, pre_sid, &l));
        CHECK(l.mode == TSDB_LOSSY_DEADBAND && l.band == 0.5 && l.max_gap_ms == 0);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, pre_sid, 0, 200000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
        tsdb_query_stats qst;
        OK(tsdbc_last_query_stats(c, &qst));
        CHECK((qst.lossy_flags & TSDB_LOSSY_F_DEADBAND) != 0);
    }
    /* Check sp.reset_none (retried with TSDB_LOSSY_TS_NOW after history reset to NONE) */
    {
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, reset_sid, &l));
        CHECK(l.mode == TSDB_LOSSY_DEADBAND && l.band == 0.5 && l.max_gap_ms == 0);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, reset_sid, 0, 200000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
    }
    /* Check sp.nulls (10.0, null, 10.1 = 3 points) */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series(c, "sp.nulls", 0, &sid));
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 400000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
    }
    /* Check sp.close_flush */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series(c, "sp.close_flush", 0, &sid));
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, sid, &l));
        CHECK(l.mode == TSDB_LOSSY_SWINGDOOR && l.band == 0.25);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 300000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
    }
    /* Check sp.blk_sd (verified rollback on timed-out flush + force-write on close!) */
    {
        tsdb_sid sid = TSDB_SID_NONE;
        OK(tsdbc_series(c, "sp.blk_sd", 0, &sid));
        tsdb_lossy l;
        OK(tsdbc_series_lossy(c, sid, &l));
        CHECK(l.mode == TSDB_LOSSY_SWINGDOOR && l.band == 0.25);
        sp_count_ctx cc = {0};
        OK(tsdbc_query_values(c, sid, 0, 300000, NULL, sp_count_cb, &cc));
        CHECK(cc.count == 3);
    }

    tsdbc_close(c);
    srv_stop(&s);
    printf("PASS: test_spool_filters\n");
}

int main(int argc, char **argv)
{
    if (argc >= 10 && !strcmp(argv[1], "--crash-child")) {
        if (strcmp(argv[2], "-") != 0)
            tsdbc_test_spool_mutant = argv[2];
        return cr_child(argv + 3);
    }
    bool crash = false; /* --crash: only the power-loss and EIO sweeps (make test-net runs them once, not per backend) */
    while (argc > 1) {
        if (!strcmp(argv[1], "--crash")) {
            crash = true;
            argc--, argv++;
        } else if (!strcmp(argv[1], "--mutant") && argc > 2) {
            cr_mutant = tsdbc_test_spool_mutant = argv[2];
            argc -= 2, argv += 2;
        } else {
            break;
        }
    }
    th_watchdog("test_spool", crash ? 1500 : 120);
    const char *base = argc > 1 ? argv[1] : "/tmp";
    char root[PATH_MAX];
    snprintf(root, sizeof root, "%s/tsdb_test_spool_%d", base, (int)getpid());
    rm_rf(root);
    mkdir(root, 0755);

    if (crash) {
        ssize_t n = readlink("/proc/self/exe", cr_self, sizeof cr_self - 1);
        if (n <= 0)
            snprintf(cr_self, sizeof cr_self, "%s", argv[0]);
        else
            cr_self[n] = 0;
        const char *slash = strrchr(cr_self, '/');
        snprintf(cr_shim, sizeof cr_shim, "%.*s/libcrashfs.so", slash ? (int)(slash - cr_self) : 1,
                 slash ? cr_self : ".");
        test_fail_wakes_waiters(root);
        test_failed_spool_sends_nothing(root);
        test_flush_cursor_durable(root, false);
        test_flush_cursor_durable(root, true);
        test_open_under_unreadable_parent(root);
        test_crash_sweeps(root);
        rm_rf(root);
        if (failures) {
            fprintf(stderr, "test_spool --crash%s%s: %d failure(s)\n", cr_mutant ? " --mutant " : "",
                    cr_mutant ? cr_mutant : "", failures);
            return 1;
        }
        printf("test_spool --crash: all passed\n");
        return 0;
    }

    test_online_all_types_and_nulls(root);
    test_offline_spill_reopen_and_fresh_server(root);
    test_corrupt_tail_recovery(root);
    test_drop_oldest_and_no_resurrect(root);
    test_block_policy_unblocks_on_close_and_drain(root);
    test_permanent_error_rejection_and_lock_and_validation(root);
    test_multithreaded_writers(root);
    test_failed_rotation_recovers(root);
    test_compression_ratios_and_batch_spill(root);
    test_compressed_policies_and_rotation(root);
    test_server_corrupt_error_does_not_drop_segment(root);
    test_corrupt_compressed_payload_valid_crc(root);
    test_batch_mixed_valid_and_rejected_and_cursor_recovery(root);
    test_close_reopen_under_concurrent_spawn(root);
    test_reconnect_after_lost_ack_no_duplicate(root);
    test_in_flight_ring_spill_no_duplicate(root);
    test_connect_failure_spills_as_flag_batch(root);
    test_fallback_lookup_transient_vs_permanent_errors(root);
    test_fail_wakes_waiters(root);
    test_failed_spool_sends_nothing(root);
    test_flush_cursor_durable(root, false);
    test_flush_cursor_durable(root, true);
    test_open_under_unreadable_parent(root);
    test_spool_filters(root);

    rm_rf(root);
    if (failures) {
        fprintf(stderr, "test_spool: %d failure(s)\n", failures);
        return 1;
    }
    printf("test_spool: all passed\n");
    return 0;
}
