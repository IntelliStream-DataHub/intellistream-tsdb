/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The usage log of tsdbd (--usage-log; server/usagelog.c, docs/usage-log.md): what the lines add up to against what the
 * clients did, number for number, and that nothing is lost, repeated or given to another tenant.
 *
 *  - counts: rows, requests, scans, replaces, latest lookups, denied queries, connections, storage; the events against
 *    the intervals; a reply to a connection that has gone.
 *  - faults: an append that stops in the middle of a line, a file that cannot be opened, a torn last line, kill -9, a
 *    wall clock that is set back, a directory that hangs at the stop, a full disk.
 *  - options and names: a second server, a directory that is none, --no-stats, a follower, --no-usage-log-events,
 *    tenants that are not UTF-8, the longest user name.
 *
 * The cluster's part is test_cluster's `usagelog`.
 *
 *   TSDBD=build/tsdbd TSDBD_IO=epoll ./build/test_usagelog [scratch [counts|gone|options|names|faults|full]]
 */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_client.h"
#include "tsdb_crypto.h"
#include "tsdb_protocol.h"
#include "users.h"
#include "harness.h"
#include "auth_harness.h"
#include "usagelog_read.h"

#include <poll.h>

static char base[PATH_MAX], db[PATH_MAX + 16], ul[PATH_MAX + 16], hooks[PATH_MAX + 16], tenants[PATH_MAX + 16];
static const char *std_args[16];

static void hook_set(const char *name, const char *text)
{
    char p[PATH_MAX + 64], q[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/.%s", hooks, name);
    snprintf(q, sizeof q, "%s/%s", hooks, name);
    FILE *f = fopen(p, "w");
    fputs(text, f);
    fclose(f);
    CHECK(rename(p, q) == 0); /* the server never reads half of it */
}

static void hook_clear(const char *name)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/%s", hooks, name);
    unlink(p);
}

static bool hook_there(const char *name)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/%s", hooks, name);
    return access(p, F_OK) == 0;
}

static void write_file(const char *path, const char *text)
{
    FILE *f = fopen(path, "w");
    fputs(text, f);
    fclose(f);
}

static void insert_n(tsdbc *c, tsdb_sid id, int64_t t0, int n)
{
    int64_t *ts = malloc((size_t)n * sizeof *ts);
    float *v = malloc((size_t)n * sizeof *v);
    for (int i = 0; i < n; i++)
        ts[i] = t0 + (int64_t)i * 1000, v[i] = (float)(i % 1000) * 0.25f;
    OK(tsdbc_insert_series(c, id, ts, v, (size_t)n));
    free(ts);
    free(v);
}

static long long sum_dir(const char *dir, const char *kind, const char *tenant, const char *op, const char *path)
{
    struct ulog u = {0};
    ulog_read(&u, dir);
    long long s = ulog_sum(&u, kind, tenant, op, path);
    ulog_free(&u);
    return s;
}

/* Waits until the sum over the files is at least want, or 30 s. */
static void await_sum(const char *kind, const char *tenant, const char *path, long long want)
{
    for (int i = 0; i < 600; i++, nap_ms(50))
        if (sum_dir(ul, kind, tenant, NULL, path) >= want)
            return;
    fprintf(stderr, "%s %s %s: %lld, waited for %lld\n", kind, tenant ? tenant : "-", path ? path : "lines",
            sum_dir(ul, kind, tenant, NULL, path), want);
    CHECK(!"the sum was reached");
}

#define EQ(a, b)                                                                                                   \
    do {                                                                                                           \
        long long a_ = (long long)(a), b_ = (long long)(b);                                                        \
        if (a_ != b_) {                                                                                            \
            fprintf(stderr, "%s:%d: %s is %lld, want %lld (%s)\n", __FILE__, __LINE__, #a, a_, b_, #b);           \
            failures++;                                                                                            \
        }                                                                                                          \
    } while (0)

static void fresh(const char *name)
{
    snprintf(db, sizeof db, "%s/%s", base, name);
    snprintf(ul, sizeof ul, "%s/%s-ul", base, name);
    ah_setup(db);
    CHECK(cli_user(db, "rootpw", "add root --superuser") == 0);
    CHECK(cli_user(db, "acmepw", "add acme/app") == 0);
    CHECK(cli_user(db, NULL, "grant acme/app read,insert,delete prefix:acme/") == 0);
    CHECK(cli_user(db, "globexpw", "add globex/app") == 0);
    CHECK(cli_user(db, NULL, "grant globex/app read,insert prefix:globex/") == 0);
    int n = 0;
    const char *a[] = {"--tenants", tenants, "--usage-log", ul, "--usage-log-interval-s", "1", "--workers", "1"};
    for (size_t i = 0; i < sizeof a / sizeof a[0]; i++)
        std_args[n++] = a[i];
    std_args[n] = NULL;
}

/* ------------------------------------------------------------ counts */


static void test_counts(void)
{
    printf("  counts: the lines against what the clients did\n");
    fresh("counts");
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw");
    tsdb_sid a, b, g;
    OK(tsdbc_series_create(root, "acme/a", TSDB_FLOAT32, NULL, &a));
    OK(tsdbc_series_create(root, "acme/b", TSDB_FLOAT32, NULL, &b));
    OK(tsdbc_series_create(root, "globex/g", TSDB_FLOAT32, NULL, &g));
    tsdbc *ac = login_as("acme/app", "acmepw"), *gx = login_as("globex/app", "globexpw");
    insert_n(ac, a, T0, 40000);
    insert_n(ac, b, T0, 5000);
    insert_n(gx, g, T0, 70);
    OK(tsdbc_flush(root)); /* the rows are in parts: a query reads bytes */

    size_t n = 0;
    OK(tsdbc_query_raw(ac, a, T0, T0 + 40000000, count_fn, &n));
    EQ(n, 40000);
    tsdb_query_stats q1;
    OK(tsdbc_last_query_stats(ac, &q1));
    CHECK(q1.rows_decoded == 40000 && q1.bytes_read > 0);
    /* the one worker has just done that for acme: refused queries of globex have read nothing */
    for (int i = 0; i < 5; i++)
        CHECK(tsdbc_query_raw(gx, a, T0, T0 + 40000000, count_fn, &n) == TSDB_ERR_DENIED);
    tsdb_query_stats q2;
    OK(tsdbc_last_query_stats(gx, &q2));
    CHECK(q2.rows_decoded == 0 && q2.bytes_read == 0 && q2.result_rows == 0);

    /* latest with a bound inside the parts: a search that decodes */
    tsdb_latest_result lr[2];
    tsdb_latest_opts lo = {.end = T0 + 20000500};
    tsdb_sid two[2] = {a, b};
    OK(tsdbc_latest(ac, two, 2, &lo, lr));
    CHECK(lr[0].status == 0 && lr[0].ts == T0 + 20000000);
    /* more ids than one call into the engine takes: the sum of the calls */
    enum { NL = 2 * TSDB_LATEST_FRAME_IDS + 10 };
    tsdb_sid *many = malloc(NL * sizeof *many);
    tsdb_latest_result *mlr = malloc(NL * sizeof *mlr);
    for (int i = 0; i < NL; i++)
        many[i] = i & 1 ? b : a;
    OK(tsdbc_latest(ac, many, NL, NULL, mlr));
    CHECK(mlr[NL - 1].status == 0);
    free(many);
    free(mlr);
    /* and what it did is not the next refused query's */
    CHECK(tsdbc_query_raw(gx, a, T0, T0 + 1000, count_fn, &n) == TSDB_ERR_DENIED);

    int64_t ts[300];
    float v[300];
    for (int i = 0; i < 300; i++)
        ts[i] = T0 + 100000 + i * 1000, v[i] = 1;
    tsdb_values col = {TSDB_FLOAT32, v, NULL};
    OK(tsdbc_replace_range(ac, a, T0 + 100000, T0 + 400000, ts, &col, 300));
    OK(tsdbc_delete_range(ac, b, T0, T0 + 1000));

    tsdb_multi_query mq = {.kind = TSDB_MULTI_VALUES, .start = T0, .end = T0 + 10000};
    tsdb_sid three[3] = {a, b, g}; /* acme may not read globex/g: the series is denied, the request is answered */
    tsdb_series_result *mr = NULL;
    OK(tsdbc_query_multi_collect(ac, &mq, three, 3, NULL, &mr));
    CHECK(mr[0].status == 0 && mr[1].status == 0 && mr[2].status == TSDB_ERR_DENIED);
    tsdbc_series_results_free(mr, 3);

    tsdbc *more[3];
    for (int i = 0; i < 3; i++) {
        more[i] = login_as("globex/app", "globexpw");
        CHECK(query(more[i], a) == TSDB_ERR_DENIED);
    }
    for (int i = 0; i < 3; i++)
        tsdbc_close(more[i]);
    await_sum("interval", "globex/", "req.query", 9);

    /* the storage, once the sweeper is done; two lines of it at least */
    for (int i = 0; i < 600; i++, nap_ms(50)) {
        struct ulog u = {0};
        ulog_read(&u, ul);
        const char *l = ulog_last(&u, "interval", "acme/", NULL);
        bool ok = l && strstr(l, "\"authoritative\":true") && ulog_num(l, "storage.series") == 2 &&
                  ulog_num(l, "storage.rows") >= 45000;
        ulog_free(&u);
        if (ok)
            break;
        CHECK(i < 599);
    }

    /* the by-caller numbers of STATS_TENANTS are the same counters */
    tsdbc_tenant_result tr;
    const char *acme = "acme/";
    OK(tsdbc_tenant_stats(root, &acme, 1, TSDB_TSTATS_CALLER, 0, &tr));
    CHECK(tr.nrows == 1 && tr.rows[0].has_caller);
    tsdbc_tenant_caller cr = tr.rows[0].caller;
    tsdbc_tenant_result_free(&tr);
    tsdbc_close(ac);
    tsdbc_close(gx);
    tsdbc_close(root);
    stop(srv);

    struct ulog u = {0};
    ulog_read(&u, ul);
    EQ(u.torn, 0);
#define SUM(t, p) ulog_sum(&u, "interval", t, NULL, p)
#define EV(t, o, p) ulog_sum(&u, "event", t, o, p)
    EQ(SUM("acme/", "ingest.rows"), 45000);
    EQ(SUM("acme/", "ingest.rows"), cr.inserted_rows);
    EQ(SUM("acme/", "ingest.bytes"), cr.inserted_bytes);
    EQ(SUM("acme/", "ingest.replace_rows"), 300);
    EQ(SUM("acme/", "ingest.replace_bytes"), TSDB_REPLACE_HEADER + 300 * 12);
    EQ(SUM("globex/", "ingest.rows"), 70);
    EQ(SUM("globex/", "ingest.replace_rows"), 0);
    EQ(SUM("acme/", "req.query"), 4); /* raw, two latest, multi */
    EQ(SUM("acme/", "req.query"), cr.requests_query);
    EQ(SUM("acme/", "req.latest"), 2);
    EQ(SUM("acme/", "req.multi"), 1);
    EQ(SUM("acme/", "req.multi_sub"), 3);
    EQ(SUM("acme/", "req.insert"), cr.requests_insert);
    EQ(SUM("acme/", "req.delete"), 2);
    EQ(SUM("acme/", "req.denied_series"), 1);
    EQ(SUM("acme/", "req.denied_req"), 0);
    EQ(SUM("globex/", "req.query"), 9);
    EQ(SUM("globex/", "req.denied_req"), 9);
    EQ(SUM("globex/", "scan.rows_decoded"), 0);
    EQ(SUM("globex/", "scan.bytes_read"), 0);
    EQ(SUM("globex/", "scan.result_rows"), 0);
    EQ(SUM("acme/", "scan.rows_decoded"), cr.rows_decoded);
    EQ(SUM("acme/", "scan.bytes_read"), cr.bytes_read);
    EQ(SUM("acme/", "scan.result_rows"), cr.result_rows);
    CHECK(EV("acme/", "QUERY_LATEST", "rows_decoded") > 0 && EV("acme/", "QUERY_LATEST", "bytes_read") > 0);
    EQ(EV("acme/", "QUERY_LATEST", "result_rows"), 2 + NL);
    EQ(EV("acme/", "QUERY", "rows_decoded"), 40000);
    EQ(EV("acme/", "QUERY", "bytes_read"), q1.bytes_read);
    /* an event per request after the login, and they add up to the intervals */
    const char *t[] = {"acme/", "globex/"};
    for (int i = 0; i < 2; i++) {
        EQ(EV(t[i], NULL, NULL), SUM(t[i], "req.query") + SUM(t[i], "req.insert") + SUM(t[i], "req.delete") +
                                     EV(t[i], "ADMIN", NULL) + EV(t[i], "OTHER", NULL));
        EQ(EV(t[i], NULL, "rows_decoded"), SUM(t[i], "scan.rows_decoded"));
        EQ(EV(t[i], NULL, "bytes_read"), SUM(t[i], "scan.bytes_read"));
        EQ(EV(t[i], NULL, "result_rows"), SUM(t[i], "scan.result_rows"));
        EQ(EV(t[i], NULL, "ingested_rows"), SUM(t[i], "ingest.rows") + SUM(t[i], "ingest.replace_rows"));
        CHECK(SUM(t[i], "net.rx_bytes") >= EV(t[i], NULL, "net_rx_bytes"));
        CHECK(SUM(t[i], "net.rx_bytes") - EV(t[i], NULL, "net_rx_bytes") < 2000); /* the logins' frames */
        CHECK(SUM(t[i], "net.tx_bytes") >= EV(t[i], NULL, "net_tx_bytes"));
        CHECK(SUM(t[i], "net.tx_bytes") - EV(t[i], NULL, "net_tx_bytes") < 2000);
    }
    CHECK(SUM("acme/", "net.rx_bytes") > 300 * 12 && SUM("acme/", "net.tx_bytes") > 20000);
    EQ(EV("acme/", "REPLACE", "ingested_rows"), 300);
    EQ(EV("acme/", "REPLACE", NULL), 1);
    EQ(EV("acme/", "DELETE", NULL), 1);
    EQ(EV("acme/", "QUERY_MULTI", "status"), 0); /* a denied series is no failed request */
    EQ(EV("globex/", "QUERY", "status"), 9 * TSDB_ERR_DENIED);
    for (size_t i = 0; i < u.n; i++)
        if (ulog_is(u.line[i], "kind", "event") && ulog_is(u.line[i], "tenant", "acme/"))
            CHECK(ulog_is(u.line[i], "user_id", "acme/app"));
    long long peak = 0;
    for (size_t i = 0; i < u.n; i++)
        if (ulog_match(u.line[i], "interval", "globex/", NULL) && ulog_num(u.line[i], "conn.peak") > peak)
            peak = ulog_num(u.line[i], "conn.peak");
    EQ(peak, 4);
    /* at the end nobody is connected, and the storage is still there */
    const char *l = ulog_last(&u, "interval", "acme/", NULL);
    EQ(ulog_num(l, "conn.current"), 0);
    EQ(ulog_num(l, "storage.series"), 2);
    CHECK(strstr(l, "\"authoritative\":true") && strstr(l, "\"role\":\"writer\""));
    EQ(ulog_num(l, "storage.raw_bytes"), ulog_num(l, "storage.rows") * 12);
    CHECK(ulog_num(l, "storage.compressed_bytes") > 1000);
    /* a tenant's periods follow each other without a gap */
    long long end = 0;
    for (size_t i = 0; i < u.n; i++)
        if (ulog_match(u.line[i], "interval", "acme/", NULL)) {
            if (end)
                EQ(ulog_num(u.line[i], "period_start_ms"), end);
            end = ulog_num(u.line[i], "period_end_ms");
        }
    ulog_free(&u);
    EQ(ulog_check_json(ul), 0);
    char p[PATH_MAX + 300];
    struct stat st;
    snprintf(p, sizeof p, "%s/LOCK", ul);
    CHECK(stat(ul, &st) == 0 && (st.st_mode & 0777) == 0700 && stat(p, &st) == 0 && (st.st_mode & 0777) == 0600);
}

/* A client that asks for much and leaves: only what its connection took is counted. */
static void test_gone(void)
{
    printf("  a connection that goes: replies nobody got are not counted\n");
    fresh("gone");
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw");
    tsdb_sid a;
    OK(tsdbc_series_create(root, "acme/a", TSDB_FLOAT32, NULL, &a));
    insert_n(root, a, T0, 1000000);
    OK(tsdbc_flush(root));
    int fd = raw_connect();
    CHECK(raw_hello(fd) == 0);
    CHECK(raw_login(fd, "acme/app", "acmepw") == 0);
    uint8_t q[48] = {0}; /* a bucket per row: a reply of 64 MB in one frame (a raw query would stop between its own) */
    int64_t w[4] = {(int64_t)a, T0, T0 + 1000000000, 1000};
    memcpy(q, w, sizeof w);
    for (int i = 0; i < 3; i++)
        raw_send(fd, 100 + (uint32_t)i, TSDB_OP_QUERY_BUCKETS, q, sizeof q);
    struct pollfd pf = {.fd = fd, .events = POLLIN};
    CHECK(poll(&pf, 1, 120000) == 1); /* the first reply is under way; nobody reads it */
    struct linger lg = {1, 0};
    setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
    close(fd); /* a reset: the requests not yet run are answered into nothing */
    tsdbc_close(root);
    stop(srv);
    long long tx = sum_dir(ul, "interval", "acme/", NULL, "net.tx_bytes"), asked = sum_dir(ul, "interval", "acme/", NULL, "req.query");
    EQ(sum_dir(ul, "event", "acme/", "QUERY", "net_tx_bytes") <= tx, 1);
    EQ(sum_dir(ul, "event", "acme/", "QUERY", "status"), asked * TSDB_ERR_STOPPED);
    /* what the connection can take without a reader: the server's output buffer (8 MB) and the sockets' */
    if (!(asked >= 1 && tx > 10000 && tx < 55000000)) {
        fprintf(stderr, "%lld requests, %lld bytes counted for a connection that took less than one reply of 64 MB\n", asked, tx);
        failures++;
    }
}

/* ------------------------------------------------------------ faults */

static void day_file(char *p, size_t n)
{
    time_t t = time(NULL);
    struct tm tm;
    gmtime_r(&t, &tm);
    snprintf(p, n, "%s/usage-%04d%02d%02d.jsonl", ul, tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
}

static void test_faults(void)
{
    printf("  faults: short writes, a file that cannot be opened, a torn tail, kill -9, a clock set back\n");
    fresh("faults");
    setenv("TSDBD_TEST_USAGE", hooks, 1);
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw"), *ac = login_as("acme/app", "acmepw");
    tsdb_sid a;
    OK(tsdbc_series_create(root, "acme/a", TSDB_FLOAT32, NULL, &a));
    long long rows = 0, reqs = 0;
    /* appends that stop after some bytes: in the first line, between two, in a later one */
    const char *cut[] = {"0", "1", "350", "700", "1234", "2000"};
    for (size_t i = 0; i < sizeof cut / sizeof cut[0]; i++) {
        hook_set("short", cut[i]);
        for (int k = 0; k < 7; k++, rows += 10, reqs++)
            insert_n(ac, a, T0 + rows * 1000, 10);
        for (int w = 0; w < 600 && hook_there("short"); w++)
            nap_ms(50);
        CHECK(!hook_there("short"));
    }
    await_sum("interval", "acme/", "ingest.rows", rows);
    await_sum("event", "acme/", "ingested_rows", rows);
    EQ(sum_dir(ul, "interval", "acme/", NULL, "ingest.rows"), rows);
    EQ(sum_dir(ul, "event", "acme/", "INSERT", NULL), reqs);
    CHECK(log_count("No space left") > 0 && log_count("again") > 0);

    /* the day's file cannot be opened for a while: what happened meanwhile comes later */
    char f[PATH_MAX + 64], aside[PATH_MAX + 80];
    day_file(f, sizeof f);
    snprintf(aside, sizeof aside, "%s/aside", ul);
    CHECK(rename(f, aside) == 0 && mkdir(f, 0700) == 0);
    for (int k = 0; k < 30; k++, rows += 10, reqs++) {
        insert_n(ac, a, T0 + rows * 1000, 10);
        nap_ms(100);
    }
    CHECK(rmdir(f) == 0 && rename(aside, f) == 0);
    await_sum("interval", "acme/", "ingest.rows", rows);
    await_sum("event", "acme/", "ingested_rows", rows);
    EQ(sum_dir(ul, "interval", "acme/", NULL, "ingest.rows"), rows);
    EQ(sum_dir(ul, "event", "acme/", "INSERT", NULL), reqs);

    /* the wall clock is set back an hour: the intervals go on, with periods of a second or so */
    long long lines = sum_dir(ul, "interval", "acme/", NULL, NULL);
    hook_set("clock", "-3600000");
    for (int k = 0; k < 40; k++, rows += 10, reqs++) {
        insert_n(ac, a, T0 + rows * 1000, 10);
        nap_ms(100);
    }
    await_sum("interval", "acme/", "ingest.rows", rows);
    CHECK(sum_dir(ul, "interval", "acme/", NULL, NULL) >= lines + 3);
    struct ulog u = {0};
    ulog_read(&u, ul);
    for (size_t i = 0; i < u.n; i++)
        if (ulog_is(u.line[i], "kind", "interval"))
            CHECK(ulog_num(u.line[i], "period_end_ms") - ulog_num(u.line[i], "period_start_ms") < 20000);
    ulog_free(&u);
    hook_clear("clock");
    nap_ms(2500);

    /* and by less than a second just before the server stops: the last, short period still ends after it began */
    insert_n(ac, a, T0 + rows * 1000, 10);
    rows += 10, reqs++;
    await_sum("interval", "acme/", "ingest.rows", rows);
    hook_set("clock", "-900");
    tsdbc_close(ac);
    tsdbc_close(root);
    stop(srv);
    hook_clear("clock");
    EQ(ulog_check_json(ul), 0);
    srv = start(db, std_args);
    root = login_as("root", "rootpw");
    ac = login_as("acme/app", "acmepw");

    /* kill -9 in the middle of a line, and the next server: the torn line goes, the rest stays, nothing is glued */
    await_sum("event", "acme/", "ingested_rows", rows);
    if (srv > 0) {
        kill(srv, SIGKILL);
        waitpid(srv, NULL, 0);
    }
    tsdbc_close(ac);
    tsdbc_close(root);
    long long before = sum_dir(ul, "interval", "acme/", NULL, "ingest.rows");
    EQ(before, rows);
    day_file(f, sizeof f);
    FILE *h = fopen(f, "a");
    fputs("{\"schema\":1,\"kind\":\"interval\",\"cluster_id\":\"x", h);
    fclose(h);
    srv = start(db, std_args);
    CHECK(log_count("ended in the middle of a line") == 1);
    ac = login_as("acme/app", "acmepw");
    insert_n(ac, a, T0 + rows * 1000, 25);
    tsdbc_close(ac);
    stop(srv);
    EQ(sum_dir(ul, "interval", "acme/", NULL, "ingest.rows"), rows + 25);
    ulog_read(&u, ul);
    EQ(u.torn, 0);
    ulog_free(&u);
    EQ(ulog_check_json(ul), 0);
    unsetenv("TSDBD_TEST_USAGE");
}

static void test_full_and_hang(void)
{
    printf("  a disk that is almost full takes no events and loses no interval; a directory that hangs ends no stop\n");
    fresh("full");
    setenv("TSDBD_TEST_USAGE", hooks, 1);
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw"), *ac = login_as("acme/app", "acmepw");
    tsdb_sid a;
    OK(tsdbc_series_create(root, "acme/a", TSDB_FLOAT32, NULL, &a));
    for (int k = 0; k < 20; k++)
        insert_n(ac, a, T0 + k * 10000, 10);
    await_sum("event", "acme/", "ingested_rows", 200);
    hook_set("full", "");
    for (int k = 20; k < 60; k++)
        insert_n(ac, a, T0 + k * 10000, 10);
    await_sum("interval", "acme/", "events_dropped", 40);
    hook_clear("full");
    for (int k = 60; k < 70; k++)
        insert_n(ac, a, T0 + k * 10000, 10);
    await_sum("event", "acme/", "ingested_rows", 300);
    await_sum("interval", "acme/", "ingest.rows", 700);
    EQ(sum_dir(ul, "event", "acme/", "INSERT", NULL), 30);
    EQ(sum_dir(ul, "interval", "acme/", NULL, "events_dropped"), 40);
    EQ(sum_dir(ul, "interval", "globex/", NULL, "events_dropped"), 0);
    EQ(sum_dir(ul, "interval", "acme/", NULL, "req.insert"), 70);

    hook_set("hang", "");
    insert_n(ac, a, T0 + 1000000, 10);
    nap_ms(1500); /* the log's thread is inside an append */
    double t = now_s();
    tsdbc_close(ac);
    tsdbc_close(root);
    stop(srv); /* status 0 */
    t = now_s() - t;
    if (t > 20) {
        fprintf(stderr, "the stop took %.1f s beside a log directory that hangs\n", t);
        failures++;
    }
    CHECK(log_count("does not answer") == 1);
    hook_clear("hang");
    unsetenv("TSDBD_TEST_USAGE");
    srv = start(db, std_args); /* the database was closed properly */
    ac = login_as("acme/app", "acmepw");
    size_t n = 0;
    OK(tsdbc_query_raw(ac, a, T0, T0 + 2000000, count_fn, &n));
    EQ(n, 710);
    tsdbc_close(ac);
    stop(srv);
}

/* ------------------------------------------------------------ options and names */

static void test_options(void)
{
    printf("  options: one server per directory, a directory that is none, --no-stats, a follower, no events\n");
    fresh("opt");
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw");
    tsdb_sid a;
    OK(tsdbc_series_create(root, "acme/a", TSDB_FLOAT32, NULL, &a));
    insert_n(root, a, T0, 1000);
    OK(tsdbc_flush(root));

    char db2[PATH_MAX + 32], ul2[PATH_MAX + 32], file[PATH_MAX + 32];
    snprintf(db2, sizeof db2, "%s/opt2", base);
    snprintf(ul2, sizeof ul2, "%s/opt2-ul", base);
    snprintf(file, sizeof file, "%s/a-file", base);
    write_file(file, "x");
    const char *shared[] = {"--no-auth", "--usage-log", ul, NULL};
    CHECK(start_fails(db2, shared) == 1);
    CHECK(log_count("another tsdbd writes there") == 1);
    const char *nodir[] = {"--no-auth", "--usage-log", file, NULL};
    CHECK(start_fails(db2, nodir) == 1);
    const char *deep[] = {"--no-auth", "--usage-log", "/proc/nothing/here", NULL};
    CHECK(start_fails(db2, deep) == 1);
    const char *nostats[] = {"--no-auth", "--usage-log", ul2, "--no-stats", NULL};
    CHECK(start_fails(db2, nostats) == 2);
    const char *alone[] = {"--no-auth", "--usage-log-interval-s", "5", NULL};
    CHECK(start_fails(db2, alone) == 2);

    /* a follower of the same database: its lines say whose storage it is not */
    int wport = port;
    const char *fol[] = {"--tenants", tenants, "--usage-log", ul2, "--usage-log-interval-s", "1", "--follow", "--no-usage-log-events", NULL};
    pid_t fsrv = start(db, fol);
    tsdbc *fc = login_as("acme/app", "acmepw");
    size_t n = 0;
    for (int i = 0; i < 100 && n == 0; i++, nap_ms(100))
        OK(tsdbc_query_raw(fc, a, T0, T0 + 1000000, count_fn, &n));
    EQ(n, 1000);
    for (int i = 0; i < 600 && sum_dir(ul2, "interval", "acme/", NULL, "storage.rows") == 0; i++)
        nap_ms(50);
    tsdbc_close(fc);
    stop(fsrv);
    struct ulog u = {0};
    ulog_read(&u, ul2);
    CHECK(ulog_sum(&u, "interval", "acme/", NULL, "storage.rows") > 0 && ulog_sum(&u, "interval", "acme/", NULL, "req.query") > 0);
    for (size_t i = 0; i < u.n; i++)
        CHECK(strstr(u.line[i], "\"authoritative\":false") && strstr(u.line[i], "\"role\":\"reader\""));
    EQ(ulog_sum(&u, "event", NULL, NULL, NULL), 0);
    ulog_free(&u);
    port = wport;
    tsdbc_close(root);
    stop(srv);
}

static void test_names(void)
{
    printf("  names: tenants that are not UTF-8 or need escapes, the longest user name\n");
    fresh("names");
    char tf[PATH_MAX + 32], longname[USER_NAME_MAX + 1];
    snprintf(tf, sizeof tf, "%s/odd-tenants", base);
    write_file(tf, "caf\xe9/\ncaf\xea/\n\"q\\\x01/\n\xc3\xa5s/\nacme/\n");
    memset(longname, 'u', USER_NAME_MAX);
    longname[USER_NAME_MAX] = '\0';
    CHECK(cli_user(db, "longpw", "add %s", longname) == 0);
    std_args[1] = tf;
    pid_t srv = start(db, std_args);
    tsdbc *root = login_as("root", "rootpw");
    const char *names[] = {"caf\xe9/a", "caf\xea/a", "\"q\\\x01/a", "\xc3\xa5s/a"};
    for (int i = 0; i < 4; i++) {
        tsdb_sid id;
        OK(tsdbc_series_create(root, names[i], TSDB_FLOAT32, NULL, &id));
        insert_n(root, id, T0, 10 + i);
    }
    OK(tsdbc_flush(root));
    tsdbc *lc = login_as(longname, "longpw");
    CHECK(query(lc, TSDB_SID(0, 0)) == TSDB_ERR_DENIED);
    tsdbc_close(lc);
    await_sum("interval", "\xc3\xa5s/", "storage.rows", 13);
    tsdbc_close(root);
    stop(srv);
    EQ(ulog_check_json(ul), 0);
    struct ulog u = {0};
    ulog_read(&u, ul);
    bool user = false, h1 = false, h2 = false;
    for (size_t i = 0; i < u.n; i++) {
        user |= ulog_is(u.line[i], "user_id", longname);
        h1 |= ulog_is(u.line[i], "tenant_hex", "636166e92f") && ulog_num(u.line[i], "storage.rows") == 10;
        h2 |= ulog_is(u.line[i], "tenant_hex", "636166ea2f") && ulog_num(u.line[i], "storage.rows") == 11;
        CHECK(!ulog_is(u.line[i], "tenant", "\xc3\xa5s/") || !strstr(u.line[i], "tenant_hex"));
    }
    CHECK(user && h1 && h2);
    ulog_free(&u);
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    printf("test_usagelog (%s)\n", getenv("TSDBD_IO") ? getenv("TSDBD_IO") : "default io");
    snprintf(base, sizeof base, "%s/tsdbd-usagelog-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    snprintf(hooks, sizeof hooks, "%s/hooks", base);
    snprintf(tenants, sizeof tenants, "%s/tenants", base);
    if (mkdir(base, 0700) != 0 || mkdir(hooks, 0700) != 0) {
        perror(base);
        return 1;
    }
    write_file(tenants, "acme/\nglobex/\n");
    static const struct {
        const char *name;
        void (*fn)(void);
        bool hooks;
    } t[] = {{"counts", test_counts, false}, {"gone", test_gone, false},   {"options", test_options, false},
             {"names", test_names, false},   {"faults", test_faults, true}, {"full", test_full_and_hang, true}};
    for (size_t i = 0; i < sizeof t / sizeof t[0]; i++) {
        if (argc > 2 && strcmp(argv[2], t[i].name) != 0)
            continue;
#ifndef TSDB_TEST_HOOKS
        if (t[i].hooks) {
            printf("  %s: skipped (built without TSDB_TEST_HOOKS)\n", t[i].name);
            continue;
        }
#endif
        t[i].fn();
    }
    if (failures) {
        fprintf(stderr, "test_usagelog: %d failures (%s)\n", failures, base);
        return 1;
    }
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", base);
    if (system(cmd) != 0)
        fprintf(stderr, "test_usagelog: could not remove %s\n", base);
    printf("test_usagelog: ok\n");
    return 0;
}
