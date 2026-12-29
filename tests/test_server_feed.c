/* SPDX-License-Identifier: AGPL-3.0-only */
/* The change feed over the network (protocol 18, FEED_SUBSCRIBE and FEED_INFO) against a tsdbd with login on. What a
 * stream delivers must be, byte for byte, what tsdb_feed_next gives on the same database once the server has stopped
 * (tests/test_feed.c checks that against a model); then what only the server decides: who may see which series, rights
 * that change under a stream, CANCEL, the cap on streams, a full worker pool, malformed requests, a stop.
 * Usage: test_server_feed [scratch dir] [--mutant NAME]; TSDBD and TSDBD_IO as for test_server. */
#define _GNU_SOURCE
#include "tsdb.h"
#include "tsdb_client.h"
#include "tsdb_crypto.h"
#include "tsdb_protocol.h"
#include "users.h"
#include "harness.h"

#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>
#include "auth_harness.h"

#define DAY 86400000ll

/* ---- one event as bytes, so that two readers can be compared ---- */
typedef struct events {
    struct rec {
        tsdb_feed_cursor at;
        uint64_t hash;
        int kind;
        size_t n;
        char name[40];
    } *e;
    size_t n, cap;
    uint64_t stop_at; /* 0, or stop after that many events */
    int pos;          /* POS seen */
    int pos_first;    /* ... before the first event */
    int pos_mid;      /* ... after the first and before the last event */
    unsigned kinds;   /* rows of a series with unique times: 1, of one without: 2 */
    tsdb_feed_cursor last; /* of whatever came last, a POS too: where a client that stores it goes on */
} events;

static uint64_t mix(uint64_t h, const void *p, size_t n)
{
    const uint8_t *b = p;
    for (size_t i = 0; i < n; i++)
        h = (h ^ b[i]) * 0x100000001b3ull;
    return h;
}

static int take(void *ctx, const tsdb_feed_event *ev)
{
    events *l = ctx;
    l->last = (tsdb_feed_cursor){ev->feed_id, ev->event, ev->check, ev->volume};
    if (ev->kind == TSDB_FEED_POS) {
        l->pos++;
        l->pos_first += l->n == 0;
        return 0;
    }
    l->pos_mid = l->pos - l->pos_first;
    if (l->n == l->cap) {
        l->cap = l->cap ? l->cap * 2 : 256;
        if (!(l->e = realloc(l->e, l->cap * sizeof *l->e)))
            exit(1);
    }
    uint64_t h = 0xcbf29ce484222325ull;
    h = mix(h, &ev->kind, 4), h = mix(h, &ev->origin, 4), h = mix(h, &ev->status, 4);
    h = mix(h, &ev->group_last, 8), h = mix(h, &ev->commit_ms, 8), h = mix(h, &ev->series, 8);
    h = mix(h, &ev->start, 8), h = mix(h, &ev->end, 8), h = mix(h, &ev->limit_ms, 8);
    if (ev->name)
        h = mix(h, ev->name, strlen(ev->name));
    if (ev->kind == TSDB_FEED_ROWS) {
        h = mix(h, &ev->values.type, sizeof ev->values.type);
        h = mix(h, &ev->series_flags, sizeof ev->series_flags);
        l->kinds |= ev->series_flags & TSDB_SERIES_UNIQUE_TS ? 1u : 2u;
        h = mix(h, ev->ts, ev->n * 8);
        for (size_t i = 0; i < ev->n; i++) {
            unsigned aw = tsdb_wire_width((unsigned)ev->values.type);
            uint8_t ok = !ev->values.valid || (((const uint8_t *)ev->values.valid)[i >> 3] >> (i & 7) & 1);
            h = mix(h, &ok, 1);
            if (ok)
                h = mix(h, (const uint8_t *)ev->values.values + i * aw, aw);
        }
    }
    struct rec *r = &l->e[l->n++];
    *r = (struct rec){{ev->feed_id, ev->event, ev->check, ev->volume}, h, ev->kind, ev->n, ""};
    snprintf(r->name, sizeof r->name, "%s", ev->name ? ev->name : "");
    return l->stop_at && l->n >= l->stop_at;
}

static bool same(const events *a, size_t from, const events *b)
{
    if (a->n - from != b->n) {
        fprintf(stderr, "%zu events, not %zu\n", b->n, a->n - from);
        return false;
    }
    for (size_t i = 0; i < b->n; i++)
        if (a->e[from + i].hash != b->e[i].hash || memcmp(&a->e[from + i].at, &b->e[i].at, sizeof b->e[i].at)) {
            fprintf(stderr, "event %zu differs (kind %d and %d, %s and %s)\n", i, a->e[from + i].kind, b->e[i].kind,
                    a->e[from + i].name, b->e[i].name);
            return false;
        }
    return true;
}

/* ---- what is written ---- */
enum { NSER = 6 };
static const tsdb_type types[NSER] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_INT64, TSDB_BOOL, TSDB_STATE, TSDB_COUNTER};
static tsdb_sid ids[NSER], other;

static void write_all(tsdbc *c)
{
    static int64_t ts[30000];
    static uint8_t v[30000 * 8], valid[30000 / 8 + 1];
    for (int s = 0; s < NSER; s++) {
        char name[32];
        snprintf(name, sizeof name, "acme/s%d", s);
        if (s == 1) /* its rows say so */
            OK(tsdbc_series_create_ex(c, name, types[s], NULL, TSDB_SERIES_UNIQUE_TS, &ids[s]));
        else
            OK(tsdbc_series_create(c, name, types[s], NULL, &ids[s]));
        uint32_t code = 0;
        if (types[s] == TSDB_STATE)
            OK(tsdbc_state(c, ids[s], "running", &code));
        for (int round = 0; round < 3; round++) { /* WAL, WAL, then its own parts (above wal_max_batch_rows below) */
            size_t n = round == 2 ? 30000 : 10 + (size_t)s;
            memset(v, 0, sizeof v);
            for (size_t i = 0; i < n; i++) {
                ts[i] = T0 + round * DAY + (int64_t)i * 1000;
                bool known = (i + (size_t)s) % 5 != 2 || round == 1;
                valid[i >> 3] = (uint8_t)((valid[i >> 3] & ~(1u << (i & 7))) | ((unsigned)known << (i & 7)));
                double d = (double)i / 4 + s;
                float f = (float)d;
                int64_t x = (int64_t)i * 3 + 1;
                switch (types[s]) {
                case TSDB_FLOAT32: memcpy(v + i * 4, &f, 4); break;
                case TSDB_FLOAT64: memcpy(v + i * 8, &d, 8); break;
                case TSDB_BOOL: v[i] = i & 1; break;
                case TSDB_STATE: memcpy(v + i * 4, &code, 4); break;
                default: memcpy(v + i * 8, &x, 8); break;
                }
            }
            tsdb_values col = {types[s], v, round == 1 ? NULL : valid};
            OK(tsdbc_insert_series_values(c, ids[s], ts, &col, n));
        }
    }
    OK(tsdbc_series(c, "umbrella/x", 1, &other));
    float f = 1;
    OK(tsdbc_insert_series(c, other, &T0, &f, 1));
    OK(tsdbc_delete_range(c, ids[0], T0 + 2 * DAY, T0 + 2 * DAY + 5000));
    tsdb_values col = {TSDB_FLOAT32, &f, NULL};
    OK(tsdbc_replace_range(c, ids[0], T0 + DAY, T0 + DAY + 5000, &(int64_t){T0 + DAY + 1}, &col, 1));
    OK(tsdbc_set_retention(c, ids[1], 100000 * DAY));
}

/* ---- streams in threads ---- */
typedef struct stream {
    pthread_t th;
    tsdbc *c;
    tsdb_feed_opts o;
    pthread_mutex_t mu;
    events l;
    int rc, stop;
    atomic_int done, seen_pos; /* a word of their own: no plain member beside them (make check-atomic-words) */
} stream;

static int stream_fn(void *ctx, const tsdb_feed_event *ev)
{
    stream *s = ctx;
    pthread_mutex_lock(&s->mu);
    take(&s->l, ev);
    int stop = s->stop;
    pthread_mutex_unlock(&s->mu);
    if (ev->kind == TSDB_FEED_POS)
        atomic_fetch_add(&s->seen_pos, 1);
    return stop;
}

static void *stream_main(void *arg)
{
    stream *s = arg;
    s->rc = tsdbc_feed(s->c, &s->o, stream_fn, s);
    atomic_store(&s->done, 1);
    return NULL;
}

static void stream_start(stream *s, tsdbc *c, const tsdb_feed_opts *o)
{
    *s = (stream){.c = c, .o = o ? *o : (tsdb_feed_opts){0}, .mu = PTHREAD_MUTEX_INITIALIZER};
    if (pthread_create(&s->th, NULL, stream_main, s) != 0)
        exit(1);
}

static size_t stream_count(stream *s)
{
    pthread_mutex_lock(&s->mu);
    size_t n = s->l.n;
    pthread_mutex_unlock(&s->mu);
    return n;
}

static bool await(atomic_int *v, int ms)
{
    for (; ms > 0 && !atomic_load(v); ms -= 5)
        nap_ms(5);
    return atomic_load(v) != 0;
}

static bool await_events(stream *s, size_t n, int ms)
{
    for (; ms > 0 && stream_count(s) < n; ms -= 5)
        nap_ms(5);
    return stream_count(s) >= n;
}

/* its status; INT_MIN when it does not end */
static int stream_end(stream *s, bool stop, int ms)
{
    pthread_mutex_lock(&s->mu);
    s->stop = stop;
    pthread_mutex_unlock(&s->mu);
    if (!await(&s->done, ms)) {
        fprintf(stderr, "a stream did not end within %d ms\n", ms);
        failures++;
        exit(1);
    }
    pthread_join(s->th, NULL);
    return s->rc;
}

static int stop_at_once(void *ctx, const tsdb_feed_event *ev)
{
    (void)ctx, (void)ev;
    return 1;
}

static void put_row(tsdbc *c, tsdb_sid id, int i)
{
    float f = (float)i;
    OK(tsdbc_insert_series(c, id, &(int64_t){T0 + 50 * DAY + i * 1000}, &f, 1));
}

/* ---- the parts ---- */

static void test_off(void)
{
    printf("  a database without a feed, and a connection of an older protocol\n");
    tsdbc *c = login_as("root", "rootpw");
    events l = {0};
    CHECK(tsdbc_feed(c, NULL, take, &l) == TSDB_ERR_INVALID && l.n == 1 && l.e[0].kind == TSDB_FEED_END);
    tsdb_feed_info fi;
    size_t n;
    OK(tsdbc_feed_info(c, &fi, NULL, 1, &n));
    CHECK(n == 1 && !fi.on);
    free(l.e);
    tsdbc_close(c);
}

static void test_requests(void)
{
    printf("  malformed requests are INVALID and the connection goes on\n");
    int fd = raw_connect();
    CHECK(raw_hello(fd) == 0 && raw_login(fd, "root", "rootpw") == 0);
    uint8_t p[256], rest[256];
    size_t nr;
    static const struct {
        uint32_t h[6], len;
        uint8_t body[8];
        const char *what;
    } bad[] = {
        {{0}, 0, {0}, "empty"},
        {{0}, 23, {0}, "a short header"},
        {{4}, 24, {0}, "an unknown flag"},
        {{0, 0, 0, 0, 0, 1}, 24, {0}, "the reserved word"},
        {{0}, 25, {0}, "a byte too many"},
        {{0, 1}, 24, {0}, "a volume that is not there"},
        {{0, 1}, 28, {9}, "no such volume"},
        {{0, 0xffffffff}, 28, {0}, "volumes without end"},
        {{0, 0, 0xffffffff}, 28, {0}, "ids without end"},
        {{0, 0, 0, 0xffffffff}, 28, {0}, "selectors without end"},
        {{0, 0, 0, 0, 0xffffffff}, 28, {0}, "cursors without end"},
        {{0, 0, 0, 1}, 28, {4, 0, 0, 0}, "an unknown selector"},
        {{0, 0, 0, 1}, 28, {1, 0, 5, 0}, "a pattern cut short"},
        {{0, 0, 0, 1}, 30, {1, 0, 2, 0, 'a', 0}, "a pattern with a NUL"},
        {{0, 0, 0, 1}, 28, {1, 1, 0, 0}, "a selector's reserved byte"},
    };
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
        memset(p, 0, sizeof p);
        memcpy(p, bad[i].h, 24);
        memcpy(p + 24, bad[i].body, 8);
        raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, bad[i].len);
        int32_t st = raw_reply(fd, rest, sizeof rest, &nr);
        int32_t want = strcmp(bad[i].what, "no such volume") ? TSDB_ERR_INVALID : TSDB_ERR_NOTFOUND;
        if (st != want) {
            fprintf(stderr, "%s: %d, not %d\n", bad[i].what, st, want);
            failures++;
        }
    }
    raw_send(fd, 8, TSDB_OP_FEED_INFO, p, 1);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == TSDB_ERR_INVALID);
    raw_send(fd, 9, TSDB_OP_WHOAMI, NULL, 0);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == 0);
    close(fd);
    /* before login, and from a connection that said 17 */
    fd = raw_connect();
    CHECK(raw_hello(fd) == 0);
    memset(p, 0, 24);
    raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == TSDB_ERR_AUTH);
    close(fd);
    fd = raw_connect();
    uint32_t v = 17;
    CHECK(raw_login(fd, "root", "rootpw") == 0); /* says 18 itself */
    raw_send(fd, 1, TSDB_OP_HELLO, &v, 4);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == 0);
    raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == TSDB_ERR_INVALID);
    raw_send(fd, 8, TSDB_OP_FEED_INFO, NULL, 0);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == TSDB_ERR_INVALID);
    close(fd);
}

/* What the C client refuses itself: a count without its list must not become a stream of everything. */
static void test_client_refuses(void)
{
    printf("  a count without its list, and a selector without its pattern\n");
    tsdbc *c = login_as("root", "rootpw");
    static const tsdb_feed_selector bare = {TSDB_FEED_SEL_PREFIX, NULL}, kind = {9, "x"};
    static const uint32_t vol = 0;
    const tsdb_feed_opts bad[] = {
        {.nids = 1},      {.nselectors = 1},  {.ncursors = 1},  {.nvolumes = 1},
        {.volumes = &vol} /* an empty list of volumes is not every volume */,
        {.selectors = &bare, .nselectors = 1}, {.selectors = &kind, .nselectors = 1},
    };
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
        events l = {0};
        int rc = tsdbc_feed(c, &bad[i], stop_at_once, &l);
        if (rc != TSDB_ERR_INVALID) {
            fprintf(stderr, "refused options %zu: %d\n", i, rc);
            CHECK(!"A STREAM OF MORE THAN WAS ASKED FOR");
        }
    }
    size_t n = 0; /* the connection is as it was */
    CHECK(tsdbc_query_raw(c, other, T0, T0 + 1000, count_fn, &n) == 0 && n == 1);
    tsdbc_close(c);
}

static void test_positions(const events *all)
{
    printf("  going on from any event's cursor gives the rest\n");
    tsdbc *c = login_as("root", "rootpw");
    for (size_t k = 0; k < all->n; k += 1 + all->n / 25) {
        events l = {.stop_at = all->n - k - 1};
        if (!l.stop_at)
            break;
        tsdb_feed_opts o = {.cursors = &all->e[k].at, .ncursors = 1};
        CHECK(tsdbc_feed(c, &o, take, &l) == TSDB_ERR_STOPPED && same(all, k + 1, &l));
        free(l.e);
    }
    tsdb_feed_cursor bad = all->e[0].at;
    bad.feed_id ^= 1;
    events l = {0};
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.cursors = &bad, .ncursors = 1}, take, &l) == TSDB_ERR_FEED_RESET);
    free(l.e);
    tsdb_feed_info fi;
    size_t n;
    OK(tsdbc_feed_info(c, &fi, NULL, 1, &n));
    CHECK(n == 1 && fi.on && fi.feed_id == all->e[0].at.feed_id && fi.last_event >= all->e[all->n - 1].at.event &&
          fi.floor_event < all->e[0].at.event);
    tsdbc_close(c);
}

static void test_live(tsdbc *w)
{
    printf("  a write reaches a waiting stream; CANCEL ends it and the connection goes on\n");
    tsdbc *c = login_as("root", "rootpw");
    stream s;
    stream_start(&s, c, NULL);
    CHECK(await(&s.seen_pos, 10000)); /* the subscription stands: what is written from here on is in it */
    CHECK(stream_count(&s) == 0);
    for (int i = 0; i < 20; i++) {
        put_row(w, other, i);
        CHECK(await_events(&s, (size_t)i + 1, 10000));
    }
    CHECK(stream_end(&s, true, 15000) == TSDB_ERR_STOPPED); /* the callback stops at the next event or POS */
    size_t n = 0;
    CHECK(tsdbc_query_raw(c, other, T0, T0 + 100 * DAY, count_fn, &n) == 0 && n >= 20);
    free(s.l.e);
    /* CANCEL for a stream that is quiet, by hand: it must not wait for an event */
    int fd = raw_connect();
    uint8_t p[24] = {0}, rest[256];
    uint32_t target = 7;
    size_t nr;
    CHECK(raw_hello(fd) == 0 && raw_login(fd, "root", "rootpw") == 0);
    raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == 0 && nr == TSDB_FEED_WIRE_EVENT && rest[0] == TSDB_FEED_WIRE_POS);
    raw_send(fd, 7, TSDB_OP_CANCEL, &target, 4);
    double t = now_s();
    int32_t st;
    do
        st = raw_reply(fd, rest, sizeof rest, &nr);
    while (st == 0 && now_s() - t < 15);
    CHECK(st == TSDB_ERR_STOPPED);
    close(fd);
    tsdbc_close(c);
}

static void test_rights(tsdbc *root)
{
    printf("  rights: other tenants' series are left out, by id DENIED, and follow what an administrator changes\n");
    OK(tsdbc_user_create(root, "reader", "readerpw", 0, 0));
    OK(tsdbc_grant(root, "reader", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_READ));
    tsdbc *c = login_as("reader", "readerpw");
    tsdb_sid pair[2] = {ids[0], other};
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.ids = pair, .nids = 2}, stop_at_once, NULL) == TSDB_ERR_DENIED);
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.ids = &(tsdb_sid){TSDB_SID(0, 4000)}, .nids = 1}, stop_at_once, NULL) ==
          TSDB_ERR_DENIED);
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.ids = pair, .nids = 1}, stop_at_once, NULL) == TSDB_ERR_STOPPED);
    stream s;
    stream_start(&s, c, NULL);
    CHECK(await(&s.seen_pos, 10000));
    put_row(root, other, 100);
    put_row(root, ids[0], 101);
    CHECK(await_events(&s, 1, 10000));
    /* now the other way round: the grant moves to the other tenant, and with it what the stream shows */
    OK(tsdbc_grant(root, "reader", TSDB_SEL_PREFIX, "umbrella/", TSDB_RIGHT_READ));
    OK(tsdbc_revoke(root, "reader", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_READ));
    put_row(root, ids[0], 102);
    put_row(root, other, 103);
    CHECK(await_events(&s, 2, 10000));
    pthread_mutex_lock(&s.mu);
    CHECK(s.l.n == 2 && !strcmp(s.l.e[0].name, "acme/s0") && !strcmp(s.l.e[1].name, "umbrella/x"));
    pthread_mutex_unlock(&s.mu);
    OK(tsdbc_user_drop(root, "reader"));
    CHECK(stream_end(&s, false, 15000) == TSDB_ERR_AUTH);
    free(s.l.e);
    tsdbc_close(c);
}

/* A login that ends while the server reads on for it: what is left out from then on was never delivered, so no cursor
 * past it may reach the client, which stores the last one it gets and goes on there after the next login. The server
 * runs with a position after every event. */
static void test_stale(tsdbc *root)
{
    printf("  a login that ends under a stream: no cursor beyond what was delivered\n");
    enum { N = 30000, CATCHING_UP = 8, QUIET = 3 };
    tsdb_sid id;
    OK(tsdbc_series(root, "acme/late", 1, &id));
    for (int i = 0; i < N; i++) {
        float f = (float)i;
        OK(tsdbc_insert_async(root, &id, &(int64_t){T0 + i * 1000}, &f, 1));
    }
    OK(tsdbc_flush(root));
    const tsdb_feed_opts old = {.flags = TSDB_FEED_FROM_OLDEST, .ids = &id, .nids = 1};
    tsdbc *c = login_as("root", "rootpw");
    events all = {.stop_at = N};
    CHECK(tsdbc_feed(c, &old, take, &all) == TSDB_ERR_STOPPED && all.n == N);
    tsdbc_close(c);
    for (int k = 0; k < CATCHING_UP + QUIET && !failures; k++) {
        bool quiet = k >= CATCHING_UP;
        OK(tsdbc_user_create(root, "late", "latepw", 0, 0));
        OK(tsdbc_grant(root, "late", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_READ));
        c = login_as("late", "latepw");
        stream s;
        stream_start(&s, c, quiet ? NULL : &old);
        if (quiet)
            CHECK(await(&s.seen_pos, 10000));
        else
            CHECK(await_events(&s, 200 + (size_t)k * 997, 10000));
        OK(tsdbc_user_drop(root, "late"));
        tsdb_feed_info fi;
        size_t n;
        OK(tsdbc_feed_info(root, &fi, NULL, 1, &n));
        if (quiet) { /* a row that is left out, and then an event that every reader gets */
            put_row(root, id, 1000 + k);
            OK(tsdbc_set_retention_all(root, 100000 * DAY));
        }
        CHECK(stream_end(&s, false, 15000) == TSDB_ERR_AUTH);
        size_t before = 0; /* the events of the series up to the last cursor */
        while (before < all.n && all.e[before].at.event <= s.l.last.event)
            before++;
        if (quiet ? s.l.n || s.l.last.event > fi.last_event : before != s.l.n) {
            fprintf(stderr, "%zu events came, the last cursor is at %llu, behind %zu events (login ended at %llu)\n",
                    s.l.n, (unsigned long long)s.l.last.event, before, (unsigned long long)fi.last_event);
            CHECK(!"a cursor beyond what was delivered");
        }
        free(s.l.e);
        tsdbc_close(c);
    }
    free(all.e);
}

/* No memory for an event: the stream ends with that status, and the connection goes on. */
static void test_nomem(void)
{
    printf("  no memory for an event ends the stream\n");
    tsdbc *c = login_as("root", "rootpw");
    stream s;
    stream_start(&s, c, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST});
    CHECK(stream_end(&s, false, 15000) == TSDB_ERR_NOMEM);
    size_t n = 0;
    CHECK(tsdbc_query_raw(c, other, T0, T0 + 1000, count_fn, &n) == 0 && n == 1);
    free(s.l.e);
    tsdbc_close(c);
}

/* A login that ends while the server still opens the feed: not even the first positions go out. */
static void test_login_ends_first(void)
{
    printf("  a login that ends while the feed opens gets no position\n");
    tsdbc *root = login_as("root", "rootpw");
    OK(tsdbc_user_create(root, "slow", "slowpw", 0, 0));
    OK(tsdbc_grant(root, "slow", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_READ));
    int fd = raw_connect();
    uint8_t p[24] = {0}, rest[256];
    size_t nr = 0;
    CHECK(raw_hello(fd) == 0 && raw_login(fd, "slow", "slowpw") == 0);
    raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    bool waits = false;
    for (int i = 0; i < 4000 && !waits; i++) {
        FILE *log = fopen(srvlog, "r");
        char line[512];
        while (log && !waits && fgets(line, sizeof line, log))
            waits = strstr(line, "a feed waits for its login") != NULL;
        if (log)
            fclose(log);
        if (!waits)
            nap_ms(5);
    }
    CHECK(waits);
    OK(tsdbc_user_drop(root, "slow"));
    int32_t st = raw_reply(fd, rest, sizeof rest, &nr);
    if (st != TSDB_ERR_AUTH) {
        fprintf(stderr, "status %d with %zu bytes, not the end of the login\n", st, nr);
        CHECK(!"A POSITION AFTER THE LOGIN ENDED");
    }
    close(fd);
    tsdbc_close(root);
}

/* Two volumes, one of them quiet: the stream starts with a position of each, which a client needs to go on after a
 * stop (one that it has no cursor of starts at its first event, and ends with FEED_GONE once that is no longer kept),
 * and positions keep coming while there is always more. */
static void test_two_volumes(const char *scratch)
{
    printf("  two volumes: a position of each first, and positions between the events\n");
    enum { N = 2000 };
    char dir[PATH_MAX - 64], dir2[PATH_MAX - 32], cmd[4 * PATH_MAX];
    snprintf(dir, sizeof dir, "%s/tsdbd-feed2-%d", scratch, (int)getpid());
    snprintf(dir2, sizeof dir2, "%s.second", dir);
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.create_volumes = 1;
    tsdb *db;
    tsdb_sid a, b;
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_series_at(db, "b", dir2, &b));
    OK(tsdb_feed_enable(db, NULL));
    for (int i = 0; i < N; i++) {
        float f = (float)i;
        OK(tsdb_append(db, a, T0 + i * 1000, f));
    }
    OK(tsdb_close(db));
    setenv("TSDBD_TEST_FEED_POS_MS", "0", 1);
    pid_t srv = start(dir, (const char *const[]){"--no-auth", NULL});
    unsetenv("TSDBD_TEST_FEED_POS_MS");
    int fd = raw_connect();
    uint8_t p[24] = {TSDB_FEED_FROM_OLDEST}, rest[256];
    size_t nr;
    raw_send(fd, 1, TSDB_OP_HELLO, &(uint32_t){18}, 4); /* raw_hello wants a server with login */
    CHECK(raw_reply(fd, rest, sizeof rest, &nr) == 0);
    raw_send(fd, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    uint32_t seen = 0;
    for (int i = 0; i < 2; i++) {
        uint32_t v = 99;
        CHECK(raw_reply(fd, rest, sizeof rest, &nr) == 0 && nr == TSDB_FEED_WIRE_EVENT && rest[0] == TSDB_FEED_WIRE_POS);
        memcpy(&v, rest + 4, 4);
        seen |= v < 2 ? 1u << v : 0;
    }
    CHECK(seen == 3);
    close(fd);
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    events l = {.stop_at = N};
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, take, &l) == TSDB_ERR_STOPPED);
    CHECK(l.n == N && l.pos_first == 2 && l.pos_mid > N / 2);
    free(l.e);
    tsdbc_close(c);
    stop(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s'", dir, dir2);
    CHECK(system(cmd) == 0);
}

/* A position in the middle of a large insert: a reader that applies whole writes goes by group_last. */
struct inside {
    size_t rows, all;
    int mid; /* positions between the first and the last row */
};

static int take_inside(void *ctx, const tsdb_feed_event *ev)
{
    struct inside *x = ctx;
    if (ev->kind == TSDB_FEED_ROWS)
        x->rows += ev->n;
    else
        CHECK(ev->kind == TSDB_FEED_POS);
    x->mid += ev->kind == TSDB_FEED_POS && x->rows > 0 && x->rows < x->all;
    CHECK((ev->event >= ev->group_last) == (x->rows == 0 || x->rows == x->all));
    return ev->kind == TSDB_FEED_POS && x->rows == x->all;
}

static void test_inside(const char *scratch)
{
    printf("  a position in the middle of a large insert does not complete it\n");
    enum { N = 100000 };
    char dir[PATH_MAX - 64], cmd[4 * PATH_MAX];
    snprintf(dir, sizeof dir, "%s/tsdbd-feed3-%d", scratch, (int)getpid());
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *db;
    tsdb_sid a;
    int64_t *ts = malloc(N * sizeof *ts);
    float *f = calloc(N, sizeof *f);
    if (!ts || !f)
        exit(1);
    for (int i = 0; i < N; i++)
        ts[i] = T0 + i;
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_series(db, "a", &a));
    OK(tsdb_feed_enable(db, NULL));
    OK(tsdb_insert_series(db, a, ts, f, N));
    OK(tsdb_close(db));
    free(ts);
    free(f);
    setenv("TSDBD_TEST_FEED_POS_MS", "0", 1);
    pid_t srv = start(dir, (const char *const[]){"--no-auth", NULL});
    unsetenv("TSDBD_TEST_FEED_POS_MS");
    tsdbc *c;
    OK(tsdbc_connect("127.0.0.1", port, &c));
    struct inside x = {.all = N};
    CHECK(tsdbc_feed(c, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, take_inside, &x) == TSDB_ERR_STOPPED);
    CHECK(x.rows == N && x.mid >= 3);
    tsdbc_close(c);
    stop(srv);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
}

static void test_cap(tsdbc *w)
{
    printf("  --feed-streams bounds the streams, and they take no worker from other requests\n");
    enum { N = 6 }; /* --feed-streams 6, --workers 2 */
    stream s[N];
    for (int i = 0; i < N; i++) {
        stream_start(&s[i], login_as("root", "rootpw"), NULL);
        CHECK(await(&s[i].seen_pos, 10000));
    }
    tsdbc *c = login_as("root", "rootpw");
    CHECK(tsdbc_feed(c, NULL, stop_at_once, NULL) == TSDB_ERR_NOMEM);
    size_t n = 0;
    CHECK(tsdbc_query_raw(c, other, T0, T0 + 1000, count_fn, &n) == 0 && n == 1); /* the same connection goes on */
    put_row(w, other, 200);
    for (int i = 0; i < N; i++)
        CHECK(await_events(&s[i], 1, 10000));
    /* a client that goes away gives its place back */
    for (int i = 0; i < N; i++) { /* a write, so that they need not wait for the next POS */
        pthread_mutex_lock(&s[i].mu);
        s[i].stop = i == 0;
        pthread_mutex_unlock(&s[i].mu);
    }
    put_row(w, other, 201);
    CHECK(stream_end(&s[0], true, 15000) == TSDB_ERR_STOPPED);
    tsdbc_close(s[0].c);
    CHECK(tsdbc_feed(c, NULL, stop_at_once, NULL) == TSDB_ERR_STOPPED);
    int slot = raw_connect();
    uint8_t p[24] = {0}, rest[256];
    size_t nr;
    CHECK(raw_hello(slot) == 0 && raw_login(slot, "root", "rootpw") == 0);
    raw_send(slot, 7, TSDB_OP_FEED_SUBSCRIBE, p, 24);
    CHECK(raw_reply(slot, rest, sizeof rest, &nr) == 0);
    CHECK(tsdbc_feed(c, NULL, stop_at_once, NULL) == TSDB_ERR_NOMEM);
    close(slot); /* no goodbye */
    int rc = TSDB_ERR_NOMEM;
    for (int i = 0; i < 1000 && rc == TSDB_ERR_NOMEM; i++) {
        rc = tsdbc_feed(c, NULL, stop_at_once, NULL);
        if (rc == TSDB_ERR_NOMEM)
            nap_ms(10);
    }
    CHECK(rc == TSDB_ERR_STOPPED);
    for (int i = 1; i < N; i++) {
        pthread_mutex_lock(&s[i].mu);
        s[i].stop = 1;
        pthread_mutex_unlock(&s[i].mu);
    }
    put_row(w, other, 202);
    for (int i = 1; i < N; i++) {
        CHECK(stream_end(&s[i], true, 15000) == TSDB_ERR_STOPPED);
        tsdbc_close(s[i].c);
    }
    for (int i = 0; i < N; i++)
        free(s[i].l.e);
    tsdbc_close(c);
}

/* Helper for checking RESYNCING flag in wire origin byte (on POS or ROWS) */
static int check_resync_pos(void *ctx, const tsdb_feed_event *ev)
{
    uint32_t *seen = ctx;
    if (ev->kind == TSDB_FEED_POS) {
        *seen = ev->reserved;
        return 1;
    }
    return 0;
}

static int check_resync_flag(void *ctx, const tsdb_feed_event *ev)
{
    uint32_t *seen = ctx;
    if (ev->kind == TSDB_FEED_ROWS) {
        *seen = ev->reserved;
        return 1;
    }
    return 0;
}

/* Durable slots over TCP (Protocol 19): F23 tenant-admin & owner auth isolation, subscribe via slot, advance,
 * wire RESYNCING flag, list, drop. */
static void test_slots(tsdbc *root)
{
    printf("  durable slots: create, subscribe, advance, list, auth isolation, drop\n");
    OK(tsdbc_user_create(root, "acme_admin", "pw_adm", 0, 0));
    OK(tsdbc_grant(root, "acme_admin", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_ADMIN));
    OK(tsdbc_user_create(root, "acme/slot_a", "pw_a", 0, 0));
    OK(tsdbc_user_create(root, "slot_b", "pw_b", 0, 0));
    OK(tsdbc_grant(root, "acme/slot_a", TSDB_SEL_PREFIX, "acme/", TSDB_RIGHT_READ));
    OK(tsdbc_grant(root, "slot_b", TSDB_SEL_ALL, "", TSDB_RIGHT_READ));

    tsdbc *cadm = login_as("acme_admin", "pw_adm");
    tsdbc *ca = login_as("acme/slot_a", "pw_a");
    tsdbc *cb = login_as("slot_b", "pw_b");

    /* F23: plain user without R_ADMIN cannot create any slot */
    tsdb_feed_slot_spec plain_sp = {.name = "s-plain", .max_age_s = 3600, .max_bytes = 16ull << 20};
    CHECK(tsdbc_feed_slot_create(cb, &plain_sp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_DENIED);

    /* F23: tenant admin cannot create slot outside its admin prefix or for an unmanaged owner */
    tsdb_feed_slot_spec bad_pfx = {.name = "other/s", .owner = "acme/slot_a", .max_age_s = 3600, .max_bytes = 16ull << 20};
    CHECK(tsdbc_feed_slot_create(cadm, &bad_pfx, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_DENIED);
    tsdb_feed_slot_spec bad_owner = {.name = "acme/s-bad", .owner = "slot_b", .max_age_s = 3600, .max_bytes = 16ull << 20};
    CHECK(tsdbc_feed_slot_create(cadm, &bad_owner, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_DENIED);

    /* F23: tenant admin creates slot under its prefix for a managed user */
    tsdb_feed_slot_spec sp = {.name = "acme/s-a", .owner = "acme/slot_a", .max_age_s = 3600, .max_bytes = 16ull << 20};
    tsdb_feed_cursor start[4];
    size_t nstart = 0;
    OK(tsdbc_feed_slot_create(cadm, &sp, TSDB_FEED_SLOT_ALL_VOLUMES, start, 4, &nstart));
    CHECK(nstart == 1 && start[0].volume == 0 && start[0].event > 0);

    /* Another user cannot see, advance, subscribe to, or drop acme/s-a (nor probe nonexistent slots with NOTFOUND) */
    tsdb_feed_slot_info *list = NULL;
    size_t nlist = 0;
    OK(tsdbc_feed_slot_list(cb, &list, &nlist));
    CHECK(nlist == 0);
    tsdbc_feed_slot_list_free(list, nlist);
    CHECK(tsdbc_feed_advance(cb, "acme/s-a", start, 1, 0) == TSDB_ERR_DENIED);
    CHECK(tsdbc_feed_slot(cb, "acme/s-a", NULL, stop_at_once, NULL) == TSDB_ERR_DENIED);
    CHECK(tsdbc_feed_slot_drop(cb, "acme/s-a") == TSDB_ERR_DENIED);
    CHECK(tsdbc_feed_slot_drop(cb, "nonexistent-slot") == TSDB_ERR_DENIED);

    /* Owner, managing tenant admin, and superuser all see it */
    OK(tsdbc_feed_slot_list(ca, &list, &nlist));
    CHECK(nlist == 1 && strcmp(list[0].name, "acme/s-a") == 0 && strcmp(list[0].owner, "acme/slot_a") == 0);
    tsdbc_feed_slot_list_free(list, nlist);
    OK(tsdbc_feed_slot_list(cadm, &list, &nlist));
    CHECK(nlist == 1 && strcmp(list[0].name, "acme/s-a") == 0);
    tsdbc_feed_slot_list_free(list, nlist);
    OK(tsdbc_feed_slot_list(root, &list, &nlist));
    CHECK(nlist == 1 && strcmp(list[0].name, "acme/s-a") == 0);
    tsdbc_feed_slot_list_free(list, nlist);

    /* Write a row, subscribe via slot as owner, read it, advance slot, subscribe again and verify no duplicate */
    put_row(root, ids[0], 301);
    events l = {.stop_at = 1};
    CHECK(tsdbc_feed_slot(ca, "acme/s-a", NULL, take, &l) == TSDB_ERR_STOPPED && l.n == 1 &&
          l.e[0].kind == TSDB_FEED_ROWS && l.e[0].n == 1 && strcmp(l.e[0].name, "acme/s0") == 0);
    tsdb_feed_cursor adv = l.e[0].at;
    free(l.e);
    OK(tsdbc_feed_advance(ca, "acme/s-a", &adv, 1, 0));

    put_row(root, ids[0], 302);
    l = (events){.stop_at = 1};
    CHECK(tsdbc_feed_slot(ca, "acme/s-a", NULL, take, &l) == TSDB_ERR_STOPPED && l.n == 1 &&
          l.e[0].kind == TSDB_FEED_ROWS && l.e[0].n == 1 && l.e[0].at.event > adv.event);
    free(l.e);

    /* Reset via tenant admin -> quiet POS frame AND subsequent ROWS carry TSDB_FEED_EV_SLOT_RESYNCING */
    OK(tsdbc_feed_slot_create(cadm, &sp, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET, start, 4, &nstart));
    uint32_t pos_flags = 0;
    CHECK(tsdbc_feed_slot(ca, "acme/s-a", NULL, check_resync_pos, &pos_flags) == TSDB_ERR_STOPPED);
    CHECK((pos_flags & TSDB_FEED_EV_SLOT_RESYNCING) != 0);
    put_row(root, ids[0], 303);
    uint32_t wire_flags = 0;
    CHECK(tsdbc_feed_slot(ca, "acme/s-a", NULL, check_resync_flag, &wire_flags) == TSDB_ERR_STOPPED);
    CHECK((wire_flags & TSDB_FEED_EV_SLOT_RESYNCING) != 0);
    OK(tsdbc_feed_advance(ca, "acme/s-a", start, 1, TSDB_FEED_SLOT_RESYNCED));

    /* F23: ownerless superuser slot under acme/ cannot be listed, reset, or dropped by tenant admin */
    tsdb_feed_slot_spec su_sp = {.name = "acme/su-only", .max_age_s = 3600, .max_bytes = 16ull << 20};
    OK(tsdbc_feed_slot_create(root, &su_sp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL));
    OK(tsdbc_feed_slot_list(cadm, &list, &nlist));
    CHECK(nlist == 1 && strcmp(list[0].name, "acme/s-a") == 0);
    tsdbc_feed_slot_list_free(list, nlist);
    CHECK(tsdbc_feed_slot_create(cadm, &su_sp, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET, NULL, 0, NULL) ==
          TSDB_ERR_DENIED);
    CHECK(tsdbc_feed_slot_drop(cadm, "acme/su-only") == TSDB_ERR_DENIED);
    OK(tsdbc_feed_slot_drop(root, "acme/su-only"));

    /* Empty slot name rejected (not silently downgraded to unslotted feed) */
    CHECK(tsdbc_feed_slot(ca, "", NULL, stop_at_once, NULL) == TSDB_ERR_INVALID);

    /* TSDB_FEED_SLOT_FROM_OLDEST starts a new slot at oldest retained event over the wire */
    tsdb_feed_slot_spec old_sp = {.name = "acme/s-old", .owner = "acme/slot_a", .max_age_s = 3600, .max_bytes = 16ull << 20};
    OK(tsdbc_feed_slot_create(cadm, &old_sp, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_FROM_OLDEST, NULL, 0, NULL));
    l = (events){.stop_at = 1};
    CHECK(tsdbc_feed_slot(ca, "acme/s-old", NULL, take, &l) == TSDB_ERR_STOPPED && l.n == 1 &&
          l.e[0].kind == TSDB_FEED_ROWS);
    free(l.e);
    OK(tsdbc_feed_slot_drop(ca, "acme/s-old"));

    /* Owner drops slot */
    OK(tsdbc_feed_slot_drop(ca, "acme/s-a"));
    CHECK(tsdbc_feed_slot_drop(root, "acme/s-a") == TSDB_ERR_NOTFOUND);

    tsdbc_close(cadm);
    tsdbc_close(ca);
    tsdbc_close(cb);
    OK(tsdbc_user_drop(root, "acme_admin"));
    OK(tsdbc_user_drop(root, "acme/slot_a"));
    OK(tsdbc_user_drop(root, "slot_b"));
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    th_watchdog("test_server_feed", 600);
    const char *scratch = "/tmp", *early = NULL;
    for (int i = 1; i < argc; i++)
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc && !strcmp(argv[i + 1], "earlypos"))
            early = argv[++i]; /* it holds every stream up: for its own test only */
        else if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            setenv("TSDBD_FEED_MUTANT", argv[++i], 1);
        else
            scratch = argv[i];
    printf("test_server_feed (%s)\n", getenv("TSDBD_IO") ? getenv("TSDBD_IO") : "default io");
    char dir[PATH_MAX - 64], cmd[4 * PATH_MAX];
    snprintf(dir, sizeof dir, "%s/tsdbd-feed-%d", scratch, (int)getpid());
    ah_setup(dir);
    CHECK(cli_user(dir, "rootpw", "add root --superuser") == 0);
    if (failures)
        return 1;
    pid_t srv = start(dir, NULL);
    test_off();
    stop(srv);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    tsdb *db;
    OK(tsdb_open(dir, &o, &db));
    OK(tsdb_feed_enable(db, NULL));
    OK(tsdb_close(db));
    srv = start(dir, (const char *const[]){"--wal-max-batch-rows", "20000", "--feed-streams", "6", NULL});
    tsdbc *c = login_as("root", "rootpw");
    write_all(c);
    tsdb_feed_info fi;
    size_t n;
    OK(tsdbc_feed_info(c, &fi, NULL, 1, &n));
    /* everything from the oldest event: it ends with the retention, written last */
    events all = {0};
    stream s;
    tsdbc *c2 = login_as("root", "rootpw");
    stream_start(&s, c2, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST});
    bool whole = false;
    for (int i = 0; i < 4000 && !whole; i++) {
        pthread_mutex_lock(&s.mu);
        whole = s.l.n && s.l.e[s.l.n - 1].kind == TSDB_FEED_RETENTION;
        pthread_mutex_unlock(&s.mu);
        if (!whole)
            nap_ms(5);
    }
    CHECK(whole);
    CHECK(stream_end(&s, true, 15000) == TSDB_ERR_STOPPED);
    all = s.l;
    tsdbc_close(c2);
    test_requests();
    test_client_refuses();
    if (all.n) {
        test_positions(&all);
        /* one series by name, and by id: the events of that name, in order */
        for (int by_id = 0; by_id < 2; by_id++) {
            size_t want = 0;
            for (size_t i = 0; i < all.n; i++)
                want += !strcmp(all.e[i].name, "acme/s2");
            events l = {.stop_at = want};
            tsdb_feed_selector sel = {TSDB_FEED_SEL_GLOB, "*/s2"};
            tsdb_feed_opts fo = {.flags = TSDB_FEED_FROM_OLDEST};
            if (by_id)
                fo.ids = &ids[2], fo.nids = 1;
            else
                fo.selectors = &sel, fo.nselectors = 1;
            c2 = login_as("root", "rootpw");
            CHECK(want && tsdbc_feed(c2, &fo, take, &l) == TSDB_ERR_STOPPED && l.n == want);
            for (size_t i = 0; i < l.n; i++)
                CHECK(!strcmp(l.e[i].name, "acme/s2"));
            free(l.e);
            tsdbc_close(c2);
        }
    }
    test_live(c);
    test_rights(c);
    test_slots(c);
    test_cap(c);

    printf("  a stop ends the streams\n");
    c2 = login_as("root", "rootpw");
    stream_start(&s, c2, NULL);
    CHECK(await(&s.seen_pos, 10000));
    double t = now_s();
    stop(srv);
    CHECK(now_s() - t < 20);
    int rc = stream_end(&s, false, 15000);
    CHECK(rc == TSDB_ERR_UNAVAILABLE || rc == TSDB_ERR_IO); /* its last frame, or the closed connection */
    free(s.l.e);
    tsdbc_close(c2);
    tsdbc_close(c);

    if (!failures) {
        setenv("TSDBD_TEST_FEED_POS_MS", "0", 1);
        srv = start(dir, NULL);
        unsetenv("TSDBD_TEST_FEED_POS_MS");
        c = login_as("root", "rootpw");
        test_stale(c);
        tsdbc_close(c);
        stop(srv);
        test_two_volumes(scratch);
        test_inside(scratch);
        if (!getenv("TSDBD_FEED_MUTANT")) {
            setenv("TSDBD_FEED_MUTANT", "nomem", 1);
            srv = start(dir, NULL);
            unsetenv("TSDBD_FEED_MUTANT");
            test_nomem();
            stop(srv);
            setenv("TSDBD_FEED_MUTANT", early ? early : "slowopen", 1);
            srv = start(dir, NULL);
            unsetenv("TSDBD_FEED_MUTANT");
            test_login_ends_first();
            stop(srv);
        }
    }

    printf("  the wire against tsdb_feed_next (%zu events)\n", all.n);
    OK(tsdb_open(dir, &o, &db));
    tsdb_feed *f;
    OK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f));
    events own = {.stop_at = all.n};
    tsdb_feed_event ev;
    while ((rc = tsdb_feed_next(f, 0, &ev)) == 0 && !take(&own, &ev))
        ;
    CHECK(rc == 0 && all.n > 30 && same(&own, 0, &all));
    CHECK(all.kinds == 3); /* both kinds of series are in what was compared */
    tsdb_feed_close(f);
    OK(tsdb_close(db));
    free(own.e);
    free(all.e);
    if (failures) {
        fprintf(stderr, "test_server_feed: %d failures (server log %s)\n", failures, srvlog);
        return 1;
    }
    snprintf(cmd, sizeof cmd, "rm -rf '%s' '%s' '%s'", dir, srvlog, clilog);
    if (system(cmd) != 0)
        fprintf(stderr, "could not remove %s\n", dir);
    printf("test_server_feed: ok\n");
    return 0;
}
