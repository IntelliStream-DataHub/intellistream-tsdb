/* SPDX-License-Identifier: AGPL-3.0-only */
/* Protocol 18 against a tsdbd started here: value filters, first and last per bucket and resampling. Two copies of one
 * database, one served and one opened in this process, must answer every request with the same bits (the library's
 * answers are checked against a model by test_qfeatures); a connection that said a lower version, and a malformed
 * request, get TSDB_ERR_INVALID and the connection goes on.
 * Usage: test_server_qf [scratch dir]; TSDBD and TSDBD_IO as for test_server. */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_calendar.h"
#include "tsdb_client.h"
#include "tsdb_protocol.h"
#include "harness.h"

#include <arpa/inet.h>
#include <limits.h>
#include <math.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include "portable.h"

static int failures, port;
static long compared;
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            failures++;                                                              \
        }                                                                            \
    } while (0)
#define OK(expr)                                                                                  \
    do {                                                                                          \
        int rc_ = (expr);                                                                         \
        if (rc_ != 0) {                                                                           \
            fprintf(stderr, "%s:%d: %s -> %s\n", __FILE__, __LINE__, #expr, tsdbc_strerror(rc_)); \
            exit(1);                                                                              \
        }                                                                                         \
    } while (0)

static const int64_t T0 = 1711846800000; /* 2024-03-31 01:00 UTC: Oslo's clocks go forward that night */
#define N 40000 /* rows per series, a row every 2 s: 22 hours */
enum { S_F32, S_F64, S_I64, S_BOOL, S_STATE, S_COUNTER, NSER };
static const tsdb_type types[NSER] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_INT64, TSDB_BOOL, TSDB_STATE, TSDB_COUNTER};
static tsdb_sid ids[NSER];

static void load(tsdb *db)
{
    static int64_t ts[N];
    static uint8_t v[N * 8], valid[(N + 7) / 8];
    for (int s = 0; s < NSER; s++) {
        char name[16];
        snprintf(name, sizeof name, "qf.%d", s);
        OK(tsdb_series_create(db, name, types[s], NULL, &ids[s]));
        uint32_t codes[3] = {0};
        for (int k = 0; types[s] == TSDB_STATE && k < 3; k++) {
            snprintf(name, sizeof name, "mode%d", k);
            OK(tsdb_state(db, ids[s], name, &codes[k]));
        }
        for (int i = 0; i < N; i++) {
            ts[i] = T0 + i * 2000 + (i % 7 == 3 ? 500 : 0);
            int64_t x = (i * 37 % 1000) + i / 100;
            bool known = i % 11 != 5 && !(i > 9000 && i < 9500);
            valid[i >> 3] = (uint8_t)((valid[i >> 3] & ~(1u << (i & 7))) | ((unsigned)known << (i & 7)));
            float f = (float)x / 4; /* quarters: sums are exact in any order */
            double d = (double)x / 8;
            uint8_t b = x % 3 == 0;
            int64_t big = x + ((int64_t)1 << 60);
            switch (types[s]) {
            case TSDB_FLOAT32: memcpy(v + i * 4, &f, 4); break;
            case TSDB_FLOAT64: memcpy(v + i * 8, &d, 8); break;
            case TSDB_INT64: memcpy(v + i * 8, &big, 8); break;
            case TSDB_BOOL: v[i] = b; break;
            case TSDB_STATE: memcpy(v + i * 4, &codes[i / 50 % 3], 4); break;
            default: memcpy(v + i * 8, &x, 8); break;
            }
        }
        tsdb_values col = {types[s], v, valid};
        OK(tsdb_insert_series_values(db, ids[s], ts, &col, N));
    }
}

/* ---- the two sides of one call ---- */

typedef struct blob {
    uint8_t *p;
    size_t n, cap;
} blob;

static void add(blob *b, const void *p, size_t n)
{
    if (b->n + n > b->cap) {
        b->cap = (b->n + n) * 2;
        b->p = realloc(b->p, b->cap);
        if (!b->p)
            exit(1);
    }
    if (n)
        memcpy(b->p + b->n, p, n);
    b->n += n;
}

static void add_rows(blob *b, const int64_t *ts, const tsdb_values *col, size_t n)
{
    for (size_t i = 0; i < n; i++) { /* row by row: how the calls cut them is not part of the answer */
        unsigned aw = tsdb_wire_width(col->type);
        uint8_t h[2] = {(uint8_t)col->type, !col->valid || ((col->valid[i >> 3] >> (i & 7)) & 1)};
        add(b, &ts[i], 8);
        add(b, h, 2);
        add(b, h[1] ? (const uint8_t *)col->values + i * aw : (const uint8_t *)"\0\0\0\0\0\0\0", aw);
    }
}

static int rows_fn(void *ctx, const int64_t *ts, const tsdb_values *col, size_t n)
{
    add_rows(ctx, ts, col, n);
    return 0;
}

static int raw_fn(void *ctx, const int64_t *ts, const float *v, size_t n)
{
    for (size_t i = 0; i < n; i++) {
        add(ctx, &ts[i], 8);
        add(ctx, &v[i], 4);
    }
    return 0;
}

static size_t stride_of(tsdb_multi_kind k)
{
    return k == TSDB_MULTI_TWA          ? sizeof(tsdb_twa_bucket)
           : k == TSDB_MULTI_SPREAD     ? sizeof(tsdb_spread_bucket)
           : k == TSDB_MULTI_BUCKETS    ? sizeof(tsdb_bucket)
           : k == TSDB_MULTI_FIRST_LAST ? sizeof(tsdb_first_last_bucket)
                                        : 0;
}

/* the single call of q for one series, on the server (c) or in this process (db) */
static int single(tsdb *db, tsdbc *c, const tsdb_multi_query *q, size_t i, tsdb_sid s, blob *out)
{
    int64_t st = q->starts ? q->starts[i] : q->start, en = q->ends ? q->ends[i] : q->end;
    int64_t iv = q->intervals ? q->intervals[i] : q->interval_ms;
    const tsdb_query_opts *o = &q->opts;
    const tsdb_group *g = q->group;
    void *b = NULL;
    size_t nb = 0;
    int rc = TSDB_ERR_INVALID;
    switch (q->kind) {
    case TSDB_MULTI_VALUES:
        return c ? tsdbc_query_values(c, s, st, en, o, rows_fn, out) : tsdb_query_values(db, s, st, en, o, rows_fn, out);
    case TSDB_MULTI_LTTB:
        return c ? tsdbc_query_lttb_ex(c, s, st, en, q->threshold, o, rows_fn, out)
                 : tsdb_query_lttb_ex(db, s, st, en, q->threshold, o, rows_fn, out);
    case TSDB_MULTI_RESAMPLE:
        return c ? tsdbc_query_resample(c, s, st, en, iv, &q->resample, rows_fn, out)
                 : tsdb_query_resample(db, s, st, en, iv, &q->resample, rows_fn, out);
    case TSDB_MULTI_BUCKETS: {
        tsdb_bucket **r = (tsdb_bucket **)&b;
        rc = q->nbounds ? (c ? tsdbc_query_bounds(c, s, st, en, q->bounds, q->nbounds, o, r, &nb)
                             : tsdb_query_bounds(db, s, st, en, q->bounds, q->nbounds, o, r, &nb))
             : g        ? (c ? tsdbc_query_group(c, s, st, en, g, o, r, &nb)
                             : tsdb_query_group_local(db, s, st, en, g, o, r, &nb))
                        : (c ? tsdbc_query_agg_ex(c, s, st, en, iv, o, r, &nb)
                             : tsdb_query_agg_ex(db, s, st, en, iv, o, r, &nb));
        break;
    }
    case TSDB_MULTI_SPREAD: {
        tsdb_spread_bucket **r = (tsdb_spread_bucket **)&b;
        rc = q->nbounds ? (c ? tsdbc_query_spread_bounds(c, s, st, en, q->bounds, q->nbounds, o, r, &nb)
                             : tsdb_query_spread_bounds(db, s, st, en, q->bounds, q->nbounds, o, r, &nb))
             : g        ? (c ? tsdbc_query_spread_group(c, s, st, en, g, o, r, &nb)
                             : tsdb_query_spread_group_local(db, s, st, en, g, o, r, &nb))
                        : (c ? tsdbc_query_spread(c, s, st, en, iv, o, r, &nb)
                             : tsdb_query_spread(db, s, st, en, iv, o, r, &nb));
        break;
    }
    case TSDB_MULTI_FIRST_LAST: {
        tsdb_first_last_bucket **r = (tsdb_first_last_bucket **)&b;
        rc = q->nbounds ? (c ? tsdbc_query_first_last_bounds(c, s, st, en, q->bounds, q->nbounds, o, r, &nb)
                             : tsdb_query_first_last_bounds(db, s, st, en, q->bounds, q->nbounds, o, r, &nb))
             : g        ? (c ? tsdbc_query_first_last_group(c, s, st, en, g, o, r, &nb)
                             : tsdb_query_first_last_group_local(db, s, st, en, g, o, r, &nb))
                        : (c ? tsdbc_query_first_last(c, s, st, en, iv, o, r, &nb)
                             : tsdb_query_first_last(db, s, st, en, iv, o, r, &nb));
        break;
    }
    case TSDB_MULTI_TWA: { /* asked for with a group only */
        tsdb_twa_bucket **r = (tsdb_twa_bucket **)&b;
        rc = c ? tsdbc_query_twa_group(c, s, st, en, g, &q->twa, r, &nb)
               : tsdb_query_twa_group_local(db, s, st, en, g, &q->twa, r, &nb);
        break;
    }
    }
    if (rc == 0)
        add(out, b, nb * stride_of(q->kind));
    free(b);
    return rc;
}

typedef struct mblob {
    blob b[NSER];
    int status[NSER];
    size_t stride;
} mblob;

static int multi_fn(void *ctx, const tsdb_series_result *r)
{
    mblob *m = ctx;
    if (r->status)
        m->status[r->index] = r->status;
    else if (m->stride)
        add(&m->b[r->index], r->buckets, r->n * m->stride);
    else
        add_rows(&m->b[r->index], r->ts, &r->values, r->n);
    return 0;
}

/* q for every series: one by one and as one QUERY_MULTI, against this process */
static void same(tsdb *db, tsdbc *c, const tsdb_multi_query *q, const char *what)
{
    blob want[NSER] = {{0}};
    int st[NSER];
    size_t bytes = 0;
    for (int i = 0; i < NSER; i++) {
        blob got = {0};
        st[i] = single(db, NULL, q, (size_t)i, ids[i], &want[i]);
        int gs = single(db, c, q, (size_t)i, ids[i], &got);
        if (gs != st[i] || (gs == 0 && (got.n != want[i].n || (got.n && memcmp(got.p, want[i].p, got.n) != 0)))) {
            fprintf(stderr, "%s, series %d: server %d, %zu bytes; library %d, %zu bytes\n", what, i, gs, got.n, st[i],
                    want[i].n);
            failures++;
        }
        bytes += want[i].n;
        compared++;
        free(got.p);
    }
    mblob m = {.stride = stride_of(q->kind)};
    int rc = tsdbc_query_multi(c, q, ids, NSER, NULL, multi_fn, &m);
    if (rc != 0) {
        fprintf(stderr, "%s: QUERY_MULTI %d\n", what, rc);
        failures++;
    }
    for (int i = 0; rc == 0 && i < NSER; i++)
        if (m.status[i] != st[i] ||
            (st[i] == 0 && (m.b[i].n != want[i].n || (want[i].n && memcmp(m.b[i].p, want[i].p, want[i].n) != 0)))) {
            fprintf(stderr, "%s, series %d in a QUERY_MULTI: status %d, %zu bytes; library %d, %zu bytes\n", what, i,
                    m.status[i], m.b[i].n, st[i], want[i].n);
            failures++;
        }
    if (bytes == 0) { /* a case that answers nothing anywhere tests nothing */
        fprintf(stderr, "%s: no answers\n", what);
        failures++;
    }
    for (int i = 0; i < NSER; i++) {
        free(want[i].p);
        free(m.b[i].p);
    }
}

static void test_answers(tsdb *db, tsdbc *c)
{
    static const int64_t bounds[] = {1711846800000 + 1000, 1711846800000 + 3600000, 1711846800000 + 40000000};
    static const tsdb_group hour = {TSDB_HOUR, 1, NULL}, oslo = {TSDB_DAY, 1, "Europe/Oslo"};
    int64_t starts[NSER], ends[NSER], ivs[NSER];
    for (int i = 0; i < NSER; i++)
        starts[i] = T0 + i * 77000, ends[i] = T0 + 30000000 + i * 1000, ivs[i] = 60000 * (i + 1);
    const tsdb_value_filter filters[] = {
        {0},
        {.kind = TSDB_FILTER_FLOAT, .min = 20, .max = 120.5},
        {.kind = TSDB_FILTER_FLOAT, .min = -INFINITY, .max = 60},
        {.kind = TSDB_FILTER_INT, .imin = ((int64_t)1 << 60) + 100, .imax = ((int64_t)1 << 60) + 101},
        {.kind = TSDB_FILTER_INT, .imin = 1, .imax = 1}, /* bool and state, too */
        {.kind = TSDB_FILTER_FLOAT, .min = NAN, .max = 1}, /* refused, by both */
    };
    static const tsdb_multi_kind kinds[] = {TSDB_MULTI_VALUES, TSDB_MULTI_LTTB, TSDB_MULTI_BUCKETS, TSDB_MULTI_SPREAD,
                                            TSDB_MULTI_FIRST_LAST};
    char what[128];
    for (size_t f = 0; f + 1 < sizeof filters / sizeof *filters; f++)
        for (size_t k = 0; k < sizeof kinds / sizeof *kinds; k++)
            for (int form = 0; form < 5; form++) {
                tsdb_multi_query q = {.kind = kinds[k], .start = T0 + 5000, .end = T0 + 70000000, .threshold = 50,
                                      .opts = {.order = form & 1 ? TSDB_DESC : TSDB_ASC, .limit = form == 3 ? 5 : 0,
                                               .filter = filters[f]}};
                if (form == 1)
                    q.interval_ms = 600000;
                else if (form == 2)
                    q.group = &oslo;
                else if (form == 3)
                    q.bounds = bounds, q.nbounds = 3;
                else if (form == 4)
                    q.starts = starts, q.ends = ends, q.intervals = ivs, q.start = q.end = 0;
                else
                    q.group = &hour;
                snprintf(what, sizeof what, "filter %zu, kind %d, form %d", f, (int)kinds[k], form);
                same(db, c, &q, what);
            }
    for (int m = TSDB_RESAMPLE_PREVIOUS; m <= TSDB_RESAMPLE_AKIMA; m++)
        for (int form = 0; form < 4; form++) {
            tsdb_multi_query q = {.kind = TSDB_MULTI_RESAMPLE, .start = T0 - 5000, .end = T0 + 20000000,
                                  .interval_ms = 700,
                                  .resample = {.method = (tsdb_resample_method)m, .max_gap_ms = form ? 0 : 3000,
                                               .order = form & 1 ? TSDB_DESC : TSDB_ASC, .limit = form == 2 ? 9 : 0,
                                               .flags = form == 1 ? TSDB_QOPT_APPROXIMATE : 0}};
            if (form == 3)
                q.starts = starts, q.ends = ends, q.intervals = ivs, q.start = q.end = q.interval_ms = 0;
            snprintf(what, sizeof what, "resample method %d, form %d", m, form);
            same(db, c, &q, what);
        }
    /* QUERY_RAW, and what both refuse */
    for (size_t f = 0; f < sizeof filters / sizeof *filters; f++) {
        blob a = {0}, b = {0};
        tsdb_query_opts o = {.order = TSDB_DESC, .limit = 1000, .filter = filters[f]};
        int ra = tsdb_query_raw_ex(db, ids[S_F32], T0, T0 + 50000000, &o, raw_fn, &a);
        int rb = tsdbc_query_raw_ex(c, ids[S_F32], T0, T0 + 50000000, &o, raw_fn, &b);
        CHECK(ra == rb && a.n == b.n && (a.n == 0 || memcmp(a.p, b.p, a.n) == 0));
        CHECK((ra == TSDB_ERR_INVALID) == (f == 5));
        free(a.p);
        free(b.p);
    }
    tsdb_query_opts bad = {.filter = {.kind = (tsdb_filter_kind)7}};
    blob none = {0};
    CHECK(tsdbc_query_values(c, ids[0], T0, T0 + 1, &bad, rows_fn, &none) == TSDB_ERR_INVALID);
    tsdb_first_last_bucket *fb = NULL;
    size_t nb = 0;
    CHECK(tsdbc_query_first_last(c, ids[0], T0, T0 + 1, 0, &bad, &fb, &nb) == TSDB_ERR_INVALID && !fb);
    /* a filter that the type refuses is refused where there are no rows too, also in local days, for which the client asks
     * about the rows first */
    for (int k = 0; k < 6; k++) {
        const tsdb_group *g = k % 2 ? &oslo : &hour;
        tsdb_query_opts o = {.filter = filters[1]};
        void *r = NULL;
        size_t nr = 0;
        int rc = k / 2 == 0 ? tsdbc_query_group(c, ids[S_STATE], 0, 1000, g, &o, (tsdb_bucket **)&r, &nr)
                 : k / 2 == 1 ? tsdbc_query_spread_group(c, ids[S_STATE], 0, 1000, g, &o, (tsdb_spread_bucket **)&r, &nr)
                              : tsdbc_query_first_last_group(c, ids[S_STATE], 0, 1000, g, &o, (tsdb_first_last_bucket **)&r,
                                                             &nr);
        CHECK(rc == TSDB_ERR_INVALID && nr == 0);
        free(r);
    }
    /* and by many series in one call, each of which still has the answer of the single call */
    for (int k = 0; k < 24; k++) {
        static const tsdb_multi_kind km[] = {TSDB_MULTI_BUCKETS, TSDB_MULTI_SPREAD, TSDB_MULTI_FIRST_LAST, TSDB_MULTI_TWA};
        const tsdb_sid some[3] = {ids[S_STATE], ids[S_F64], ids[S_STATE] + 1000};
        tsdb_multi_query q = {.kind = km[k % 4], .group = k & 4 ? &oslo : &hour, .start = INT64_MIN,
                              .end = T0 - 80000000000};
        if (k >= 8) /* after every row, where a time-weighted average still has the last reading before it */
            q.start = T0 + 80000000000, q.end = INT64_MAX;
        if (q.kind != TSDB_MULTI_TWA)
            q.opts.filter = filters[1];
        else
            q.twa.method = k >= 16 ? TSDB_TWA_LINEAR : TSDB_TWA_STEP;
        mblob m = {.stride = stride_of(q.kind)};
        CHECK(tsdbc_query_multi(c, &q, some, 3, NULL, multi_fn, &m) == 0);
        for (int i = 0; i < 3; i++) {
            blob one = {0}, lib = {0};
            int rc = single(db, c, &q, (size_t)i, some[i], &one);
            int rl = single(db, NULL, &q, (size_t)i, some[i], &lib);
            /* (where there are no rows, a client's average in local periods is empty before the server sees the series) */
            if (q.kind == TSDB_MULTI_TWA && q.group == &oslo && rc == 0)
                rl = 0;
            if (rl != rc || lib.n != one.n || (lib.n && memcmp(lib.p, one.p, lib.n) != 0)) {
                fprintf(stderr, "no rows, case %d, series %d: server %d, %zu bytes; library %d, %zu bytes\n", k, i, rc,
                        one.n, rl, lib.n);
                failures++;
            }
            free(lib.p);
            if (m.status[i] != rc || m.b[i].n != one.n || (one.n && memcmp(m.b[i].p, one.p, one.n) != 0)) {
                fprintf(stderr, "no rows, case %d, series %d: %d and %zu bytes, %d and %zu bytes in one call\n", k, i, rc,
                        one.n, m.status[i], m.b[i].n);
                failures++;
            }
            CHECK(i > 0 ? rc == 0 : q.kind == TSDB_MULTI_TWA || rc == TSDB_ERR_INVALID); /* an unknown id has no rows */
            free(one.p);
            free(m.b[i].p);
        }
    }
    /* local days over a time without rows: the client refuses a wrong range itself */
    const tsdb_value_filter wrong[] = {{.kind = TSDB_FILTER_FLOAT, .min = NAN, .max = 1},
                                       {.kind = TSDB_FILTER_FLOAT, .min = 1, .max = NAN},
                                       {.kind = TSDB_FILTER_FLOAT, .min = 2, .max = 1},
                                       {.kind = TSDB_FILTER_INT, .imin = 2, .imax = 1}};
    for (size_t i = 0; i < sizeof wrong / sizeof *wrong; i++) {
        tsdb_query_opts o = {.filter = wrong[i]}, good = {.filter = filters[1]};
        tsdb_bucket *bk = NULL;
        CHECK(tsdbc_query_group(c, ids[0], T0 - 90000000000, T0 - 80000000000, &oslo, &good, &bk, &nb) == 0 && nb == 0);
        free(bk);
        bk = NULL;
        CHECK(tsdbc_query_group(c, ids[0], T0 - 90000000000, T0 - 80000000000, &oslo, &o, &bk, &nb) == TSDB_ERR_INVALID);
        free(bk);
    }
    tsdb_resample_opts rbad = {.method = (tsdb_resample_method)256}; /* a byte on the wire: 0 there */
    CHECK(tsdbc_query_resample(c, ids[0], T0, T0 + 10, 1, &rbad, rows_fn, &none) == TSDB_ERR_INVALID);
    rbad = (tsdb_resample_opts){.method = TSDB_RESAMPLE_LINEAR};
    CHECK(tsdbc_query_resample(c, ids[S_STATE], T0, T0 + 10, 1, &rbad, rows_fn, &none) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_resample(c, ids[0], T0, T0 + 10, -1, NULL, rows_fn, &none) == TSDB_ERR_INVALID);
    CHECK(tsdbc_query_resample(c, ids[0], T0, T0 + (1ll << 40), 1, NULL, rows_fn, &none) == TSDB_ERR_TOO_MANY_BUCKETS);
    CHECK(none.n == 0);
    /* the convenience request */
    tsdbc_agg_request req = {.series = ids[S_F64], .all_time = 1, .every_ms = 3600000, .filter = filters[1]};
    CHECK(tsdbc_first_last(c, &req, &fb, &nb) == 0 && nb > 0 && fb[0].first >= 20 && fb[0].last <= 120.5);
    free(fb);
}

/* ---- raw frames ---- */

static int raw_connect(uint32_t version)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (fd < 0 || connect(fd, (struct sockaddr *)&a, sizeof a) != 0) {
        perror("connect");
        exit(1);
    }
    uint8_t h[13] = {9, 0, 0, 0, 1, 0, 0, 0, TSDB_OP_HELLO}, r[256];
    memcpy(h + 9, &version, 4);
    uint32_t len;
    CHECK(send(fd, h, 13, MSG_NOSIGNAL) == 13);
    CHECK(recv(fd, &len, 4, MSG_WAITALL) == 4 && len <= sizeof r && recv(fd, r, len, MSG_WAITALL) == (ssize_t)len);
    return fd;
}

/* the status of the reply's first frame (its last: these requests answer in one) */
static int32_t raw_status(int fd, uint8_t op, const void *p, size_t len)
{
    static uint8_t r[1 << 20];
    uint8_t h[9];
    uint32_t l = (uint32_t)(5 + len);
    int32_t st;
    memcpy(h, &l, 4);
    memset(h + 4, 7, 4);
    h[8] = op;
    CHECK(send(fd, h, 9, MSG_NOSIGNAL | MSG_MORE) == 9 && send(fd, p, len, MSG_NOSIGNAL) == (ssize_t)len);
    if (recv(fd, &l, 4, MSG_WAITALL) != 4 || l < 9 || l > sizeof r || recv(fd, r, l, MSG_WAITALL) != (ssize_t)l)
        return 1;
    memcpy(&st, r + 5, 4);
    return st;
}

static size_t put_request(uint8_t *q, uint8_t op, uint8_t fields, uint8_t kind)
{
    int64_t end = T0 + 60000, step = 1000;
    size_t n;
    memset(q, 0, 256);
    memcpy(q, &ids[op == TSDB_OP_QUERY_RAW ? S_F32 : S_F64], 8);
    memcpy(q + 8, &T0, 8);
    memcpy(q + 16, &end, 8);
    switch (op) {
    case TSDB_OP_QUERY_RESAMPLE: memcpy(q + 24, &step, 8); return TSDB_RESAMPLE_LEN;
    case TSDB_OP_QUERY_LTTB: q[24] = 10, n = 41; break;
    case TSDB_OP_QUERY_BUCKETS: q[48] = fields, n = 49; break;
    case TSDB_OP_QUERY_BOUNDS: q[33] = 1, memcpy(q + 37, &T0, 8), q[45] = fields, n = 46; break;
    default: n = 33; break;
    }
    if (kind) {
        double lo = 0, hi = 1000;
        q[n] = kind;
        memcpy(q + n + 1, &lo, 8);
        memcpy(q + n + 9, &hi, 8);
        n += TSDB_FILTER_WIRE_REC;
    }
    return n;
}

static void test_frames(void)
{
    static const uint8_t ops[] = {TSDB_OP_QUERY_RAW, TSDB_OP_QUERY_VALUES, TSDB_OP_QUERY_LTTB, TSDB_OP_QUERY_BUCKETS,
                                  TSDB_OP_QUERY_BOUNDS, TSDB_OP_QUERY_RESAMPLE};
    uint8_t q[256], m[512];
    /* A client below TSDB_PROTOCOL_MIN (19 in 1.0.0) is refused at HELLO */
    {
        int old = socket(AF_INET, SOCK_STREAM, 0);
        struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)port)};
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(old >= 0 && connect(old, (struct sockaddr *)&a, sizeof a) == 0);
        uint32_t v17 = 17;
        CHECK(raw_status(old, TSDB_OP_HELLO, &v17, 4) == TSDB_ERR_INVALID);
        close(old);
    }
    int now = raw_connect(TSDB_PROTOCOL_VERSION);
    for (size_t i = 0; i < sizeof ops; i++) {
        bool fields = ops[i] == TSDB_OP_QUERY_BUCKETS || ops[i] == TSDB_OP_QUERY_BOUNDS;
        bool resample = ops[i] == TSDB_OP_QUERY_RESAMPLE;
        size_t n = put_request(q, ops[i], TSDB_QFIELDS_FILTER, 1);
        CHECK(raw_status(now, ops[i], q, n) == 0);
        CHECK(raw_status(now, ops[i], q, n - 1) == TSDB_ERR_INVALID); /* cut short, and a byte more */
        CHECK(raw_status(now, ops[i], q, n + 1) == TSDB_ERR_INVALID);
        /* the same as the template of a QUERY_MULTI of one series */
        uint32_t one = 1, tl = (uint32_t)n;
        memset(m, 0, 24);
        m[0] = ops[i];
        memcpy(m + 4, &one, 4);
        memcpy(m + 16, &tl, 4);
        memcpy(m + 24, &ids[S_F64], 8);
        memcpy(m + 32, q, n);
        uint64_t any = TSDB_MANY_SERIES;
        memcpy(m + 32, &any, 8);
        int mf = raw_connect(TSDB_PROTOCOL_VERSION); /* the END frame stays unread: a connection each */
        CHECK(raw_status(mf, TSDB_OP_QUERY_MULTI, m, 32 + n) == (ops[i] == TSDB_OP_QUERY_RAW ? TSDB_ERR_INVALID : 0));
        close(mf);
        if (resample) {
            q[34] = 2; /* a reserved flag, a reserved byte, a method that does not exist */
            CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
            q[34] = 0, q[35] = 1;
            CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
            q[35] = 0, q[32] = 5;
            CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
            continue;
        }
        q[n - TSDB_FILTER_WIRE_REC] = 0; /* a record that says "no filter", or an unknown kind */
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
        q[n - TSDB_FILTER_WIRE_REC] = 3;
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
        if (!fields)
            continue;
        n = put_request(q, ops[i], TSDB_QFIELDS_FILTER, 0); /* the bit without the record, the record without it */
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
        n = put_request(q, ops[i], 0, 1);
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
        n = put_request(q, ops[i], TSDB_QFIELDS_FIRST_LAST, 0);
        CHECK(raw_status(now, ops[i], q, n) == 0);
        n = put_request(q, ops[i], TSDB_QFIELDS_FIRST_LAST | TSDB_SPREAD, 0);
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
        n = put_request(q, ops[i], 16, 0);
        CHECK(raw_status(now, ops[i], q, n) == TSDB_ERR_INVALID);
    }
    close(now);
}

static pid_t start_server(const char *dir)
{
    char pf[PATH_MAX + 64], follow[64];
    th_portfile(pf, sizeof pf, dir);
    const char *bin = getenv("TSDBD") ? getenv("TSDBD") : "./build/tsdbd", *io = getenv("TSDBD_IO");
    th_follow_me(follow, sizeof follow);
    pid_t pid = fork();
    if (pid == 0) {
        execl(bin, "tsdbd", "--dir", dir, "--port", "0", "--port-file", pf, "--workers", "4", "--no-fsync", "--no-auth",
              follow, io ? "--io" : NULL, io, NULL);
        _exit(127);
    }
    port = th_await(pf, pid, 30000);
    unlink(pf);
    if (port <= 0) {
        fputs(th_why, stderr);
        exit(1);
    }
    return pid;
}

int main(int argc, char **argv)
{
    th_watchdog("test_server_qf", 600);
    char dir[PATH_MAX], a[PATH_MAX + 8], b[PATH_MAX + 8], cmd[3 * PATH_MAX];
    snprintf(dir, sizeof dir, "%s/test_server_qf-%d", argc > 1 ? argv[1] : "/tmp", (int)getpid());
    snprintf(a, sizeof a, "%s/a", dir);
    snprintf(b, sizeof b, "%s/b", dir);
    if (mkdir(dir, 0755) != 0) {
        perror(dir);
        return 1;
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0; /* the two copies keep the same parts */
    tsdb *db;
    OK(tsdb_open(a, &o, &db));
    load(db);
    OK(tsdb_flush(db));
    OK(tsdb_close(db));
    snprintf(cmd, sizeof cmd, "cp -r '%s' '%s'", a, b);
    if (system(cmd) != 0)
        return 1;
    OK(tsdb_open(a, &o, &db));
    pid_t pid = start_server(b);
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    CHECK(tsdbc_server_version(c) == TSDB_PROTOCOL_VERSION);
    test_answers(db, c);
    test_frames();
    tsdbc_close(c);
    int hung;
    int status = th_stop(pid, 30000, &hung);
    CHECK(!hung && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    tsdb_close(db);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0)
        fprintf(stderr, "could not remove %s\n", dir);
    if (failures) {
        fprintf(stderr, "test_server_qf: %d checks failed\n", failures);
        return 1;
    }
    printf("test_server_qf: ok (%ld answers compared)\n", compared);
    return 0;
}
