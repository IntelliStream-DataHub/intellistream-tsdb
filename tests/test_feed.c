/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The change feed as a consumer sees it (design-cdc.md F2 and F3: src/feedlog.c, src/feedread.c).
 *
 * The oracle everywhere: a model that knows only the feed's events (rows: upsert, DELETE: the range goes, DROP: the days
 * go) must hold exactly the rows that tsdb's queries return.
 *
 *  - events: one of each kind, with its content, numbers, group_last, origin and types; the rows of a commit whose part was
 *    merged away meanwhile.
 *  - positions: a reader opened at every position of a run gets the rest, event for event the same.
 *  - refused: another feed_id, another check, a number not reached, a position the cleaner has passed; what is not durable
 *    is not shown; a segment that got records after the reader had looked at its end.
 *  - selection: ids, names, prefixes, globs, accept; volumes, one of them added later.
 *  - copy: a reader that starts at "now" beside a large write gets its event or finds its rows in a copy made after.
 *  - volumes: the positions of every volume from the open on; one added while the reader was away, one added in the middle
 *    of a record; a feed of large writes alone keeps its bounds; empty segments; a volume that came back from an outage.
 *  - live: three writers (small and large inserts, replaces, deletes, drops), flushes and merges, and two readers.
 *  - power: a script of every operation under crashfs (tearing), the power lost before every tracked operation, for odd
 *    seeds again during the open that follows. The states with a drop or a new limit in a segment that is not sealed yet
 *    (the next open has to do it again) also lose power at every step of that open. After it the model of the whole feed
 *    must be what tsdb holds, the limit must be the last RETENTION event's, no commit may be there twice, every link must
 *    be named by a marker, and what a consumer had read before the loss must still be there, the same.
 *  - cleaner: the same for a cleaner that removes segments and links.
 *  - upgrade: a feed of 0.13.0 (requires=feed alone) begins anew at the first writer's open.
 *  - security: tsdb_feed_open validation bounds, rec_next oversized-header fstat guard, and seg_links corrupt/oversized fwal preservation.
 *
 *   build/test_feed [DIR]; build/test_feed --mutant NAME [DIR] must fail
 */
#define _GNU_SOURCE
#include "internal.h"
#include "feedlog.h"
#include "feedslot.h"
#include "tsdb_protocol.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#define DAY 86400000LL
#define NDAY 3
#define PER_DAY 6000 /* model slots: one row a second */
#define NSER 3

static int failures;
static char S[PATH_MAX - 128], SELF[PATH_MAX], SHIM[PATH_MAX];
static const char *mutant_name;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #c);                                    \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static void sh(const char *fmt, const char *a, const char *b)
{
    char cmd[3 * PATH_MAX];
    snprintf(cmd, sizeof cmd, fmt, a, b);
    if (system(cmd) != 0) {
        fprintf(stderr, "command failed: %s\n", cmd);
        failures++;
    }
}

static int lifetime_s = 480; /* of a part that a merge replaced */
static tsdb_options opts(int merges)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 1;
    o.wal_sync_ms = 0;
    o.merge_threads = merges;
    o.partition_classes = 0;
    o.wal_max_batch_rows = 64; /* larger inserts go straight to parts */
    o.flush_interval_ms = 1000000;
    o.obsolete_part_lifetime_s = lifetime_s;
    return o;
}

/* ----------------------------------------------------------------- model */

typedef struct model {
    float v[NSER][NDAY * PER_DAY]; /* NAN: no row */
    int64_t limit;
    uint64_t last; /* the last event */
    size_t events, rows;
    uint64_t hash;
} model;

static void model_init(model *m)
{
    memset(m, 0, sizeof *m);
    for (size_t s = 0; s < NSER; s++)
        for (size_t i = 0; i < NDAY * PER_DAY; i++)
            m->v[s][i] = NAN;
}

static int slot_of(int64_t ts)
{
    int64_t d = ts / DAY, r = ts % DAY;
    if (ts < 0 || d >= NDAY || r % 1000 || r / 1000 >= PER_DAY)
        return -1;
    return (int)(d * PER_DAY + r / 1000);
}
static int64_t ts_of(int slot) { return slot / PER_DAY * DAY + slot % PER_DAY * 1000; }

static uint64_t ev_hash(const tsdb_feed_event *e)
{
    uint64_t h[9] = {(uint64_t)e->kind << 32 | (uint32_t)e->origin, e->event, e->group_last, e->series, e->n,
                     (uint64_t)e->start, (uint64_t)e->end, (uint64_t)e->limit_ms, e->check};
    uint64_t x = xxh64(h, sizeof h, 0);
    if (e->n) {
        x = xxh64(e->ts, e->n * 8, x);
        x = xxh64(e->values.values, e->n * tsdb_wire_width(e->value_type), x);
    }
    return x;
}

/* false: the event cannot be */
static bool apply(model *m, const tsdb_feed_event *e)
{
    if (e->event <= m->last || e->group_last < e->event)
        return false;
    m->last = e->event;
    m->events++;
    m->hash = m->hash * 0x100000001b3ull ^ ev_hash(e);
    uint32_t s = e->series ? (uint32_t)TSDB_SID_LOCAL(e->series) : 0;
    if (s >= NSER)
        return false;
    switch (e->kind) {
    case TSDB_FEED_ROWS:
        if (e->value_type != TSDB_FLOAT32 || e->n == 0)
            return false;
        for (size_t i = 0; i < e->n; i++) {
            int k = slot_of(e->ts[i]);
            if (k < 0)
                return false;
            m->v[s][k] = ((const float *)e->values.values)[i];
        }
        m->rows += e->n;
        return true;
    case TSDB_FEED_DELETE:
        for (int k = 0; k < NDAY * PER_DAY; k++)
            if (ts_of(k) >= e->start && ts_of(k) < e->end)
                m->v[s][k] = NAN;
        return true;
    case TSDB_FEED_DROP:
        for (s = 0; s < NSER; s++)
            for (int k = 0; k < NDAY * PER_DAY; k++)
                if ((ts_of(k) / DAY + 1) * DAY <= e->end)
                    m->v[s][k] = NAN;
        return true;
    case TSDB_FEED_RETENTION:
        m->limit = e->limit_ms;
        return true;
    default:
        return false;
    }
}

/* Everything the feed has now, from its oldest event or a position. 0 or the status that ended it. */
static int read_all(tsdb *db, const tsdb_feed_cursor *from, model *m, tsdb_feed_cursor *end)
{
    tsdb_feed_opts o = {.flags = TSDB_FEED_FROM_OLDEST, .cursors = from, .ncursors = from != NULL};
    tsdb_feed *f;
    int rc = tsdb_feed_open(db, &o, &f);
    if (rc)
        return rc;
    tsdb_feed_event e;
    if (from)
        m->last = from->event;
    while ((rc = tsdb_feed_next(f, 0, &e)) == 0) {
        if (e.kind == TSDB_FEED_END) {
            rc = e.status;
            break;
        }
        if (!apply(m, &e)) {
            fprintf(stderr, "an event that cannot be: kind %d event %" PRIu64 " after %" PRIu64 "\n", e.kind, e.event,
                    m->last);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
    }
    if (rc == TSDB_ERR_STOPPED)
        rc = 0;
    if (rc == 0 && end && tsdb_feed_position(f, end, 1) != 1)
        rc = TSDB_ERR_CORRUPT;
    tsdb_feed_close(f);
    return rc;
}

/* The number of rows that differ between the model and tsdb. */
static int differ(tsdb *db, const tsdb_sid *id, const model *m, const char *what)
{
    int bad = 0;
    for (int s = 0; s < NSER; s++) {
        tsdb_points p = {0};
        if (tsdb_query_points(db, id[s], 0, NDAY * DAY, &p) != 0) {
            fprintf(stderr, "%s: a query failed\n", what);
            return 1;
        }
        float *have = malloc(NDAY * PER_DAY * sizeof *have);
        for (int k = 0; k < NDAY * PER_DAY; k++)
            have[k] = NAN;
        for (size_t i = 0; i < p.n; i++)
            have[slot_of(p.ts[i])] = p.values[i];
        for (int k = 0; k < NDAY * PER_DAY; k++)
            if (!(have[k] == m->v[s][k] || (isnan(have[k]) && isnan(m->v[s][k]))) && bad++ < 3)
                fprintf(stderr, "%s: series %d day %d row %d: tsdb %g, the feed %g\n", what, s, k / PER_DAY, k % PER_DAY,
                        (double)have[k], (double)m->v[s][k]);
        free(have);
        tsdb_points_free(&p);
    }
    return bad;
}

/* ---------------------------------------------------------------- writes */

static int put(tsdb *db, tsdb_sid id, int day, int from, int to, float v)
{
    int n = to - from;
    int64_t *ts = malloc((size_t)n * sizeof *ts);
    float *vs = malloc((size_t)n * sizeof *vs);
    for (int i = 0; i < n; i++) {
        ts[i] = day * DAY + (int64_t)(from + i) * 1000;
        vs[i] = v;
    }
    int rc = tsdb_insert_series(db, id, ts, vs, (size_t)n);
    free(ts);
    free(vs);
    return rc;
}

/* two series, interleaved */
static int put2(tsdb *db, tsdb_sid a, tsdb_sid b, int day, int from, int to, float v)
{
    int n = to - from;
    tsdb_sid *id = malloc((size_t)n * 2 * sizeof *id);
    int64_t *ts = malloc((size_t)n * 2 * sizeof *ts);
    float *vs = malloc((size_t)n * 2 * sizeof *vs);
    for (int i = 0; i < 2 * n; i++) {
        id[i] = i & 1 ? b : a;
        ts[i] = day * DAY + (int64_t)(from + i / 2) * 1000;
        vs[i] = v;
    }
    int rc = tsdb_insert(db, id, ts, vs, (size_t)n * 2);
    free(id);
    free(ts);
    free(vs);
    return rc;
}

static int replace(tsdb *db, tsdb_sid id, int day, int from, int to, int rows, float v)
{
    int64_t *ts = malloc((size_t)(rows + 1) * sizeof *ts);
    float *vs = malloc((size_t)(rows + 1) * sizeof *vs);
    for (int i = 0; i < rows; i++) {
        ts[i] = day * DAY + (int64_t)(from + i) * 1000;
        vs[i] = v;
    }
    tsdb_values vv = {.type = TSDB_FLOAT32, .values = vs};
    int rc = tsdb_replace_range(db, id, day * DAY + from * 1000LL, day * DAY + to * 1000LL, ts, &vv, (size_t)rows);
    free(ts);
    free(vs);
    return rc;
}

static const char *const NAMES[NSER] = {"plant/a", "plant/b", "lab/c"};

static tsdb *make(const char *dir, tsdb_sid *id, const tsdb_feed_options *fo, int merges)
{
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts(merges);
    tsdb *db = NULL;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    if (!db)
        exit(1);
    for (int i = 0; i < NSER; i++)
        CHECK(tsdb_series_create_ex(db, NAMES[i], TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &id[i]) == 0);
    CHECK(tsdb_feed_enable(db, fo) == 0);
    return db;
}

/* ---------------------------------------------------------------- events */

static size_t links_on_disk(const char *dir)
{
    DIR *d = opendir(dir);
    size_t n = 0;
    for (struct dirent *e; d && (e = readdir(d));)
        n += feed_link_file(e->d_name, NULL, NULL);
    if (d)
        closedir(d);
    return n;
}

static void test_events(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/events", S);
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts(0);
    tsdb *db;
    tsdb_sid a, b, st, cnt;
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_series_create_ex(db, "a", TSDB_FLOAT64, NULL, 0, &a) == 0);
    CHECK(tsdb_series_create_ex(db, "b", TSDB_BOOL, NULL, 0, &b) == 0);
    CHECK(tsdb_series_create_ex(db, "st", TSDB_STATE, NULL, 0, &st) == 0);
    CHECK(tsdb_series_create_ex(db, "cnt", TSDB_INT64, NULL, 0, &cnt) == 0);
    double before = 1;
    int64_t t0 = 5000;
    CHECK(tsdb_insert_series_values(db, a, &t0, &(tsdb_values){TSDB_FLOAT64, &before, NULL}, 1) == 0);
    tsdb_sid u;
    CHECK(tsdb_series_create_ex(db, "u", TSDB_FLOAT64, NULL, TSDB_SERIES_UNIQUE_TS, &u) == 0);
    CHECK(tsdb_feed_enable(db, NULL) == 0);
    tsdb_feed *f, *now;
    tsdb_feed_event e;
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED); /* what was written before the feed is not in it */
    /* two series in one call, a null, a time written twice */
    tsdb_sid ids[4] = {a, a, a, a};
    int64_t ts[4] = {1000, 2000, 1000, 3000};
    double v[4] = {1.5, 2.5, 3.5, 0};
    uint8_t valid = 0x7;
    CHECK(tsdb_insert_values(db, ids, ts, &(tsdb_values){TSDB_FLOAT64, v, &valid}, 4) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.series == a && e.n == 4 && e.origin == 0 &&
          e.value_type == TSDB_FLOAT64 && strcmp(e.name, "a") == 0 && e.event == e.group_last && e.commit_ms > 0);
    CHECK(e.n == 4 && memcmp(e.ts, ts, sizeof ts) == 0 && memcmp(e.values.values, v, 24) == 0);
    CHECK(e.n == 4 && e.values.valid && *e.values.valid == 7);
    CHECK(tsdb_feed_open(db, NULL, &now) == 0); /* from now on */
    uint32_t code;
    CHECK(tsdb_state(db, st, "RUN", &code) == 0);
    CHECK(tsdb_insert_series_values(db, st, ts, &(tsdb_values){TSDB_STATE, &(uint32_t){code}, NULL}, 1) == 0);
    int64_t big = INT64_MAX - 7;
    CHECK(tsdb_insert_series_values(db, cnt, ts, &(tsdb_values){TSDB_INT64, &big, NULL}, 1) == 0);
    uint8_t bv[10] = {1, 0, 1, 1, 0, 0, 1, 0, 9, 1}, bn[2] = {0xff, 0x02}; /* the ninth is null */
    int64_t bt[10] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    CHECK(tsdb_insert_series_values(db, b, bt, &(tsdb_values){TSDB_BOOL, bv, bn}, 10) == 0);
    for (int k = 0; k < 2; k++) {
        tsdb_feed *r = k ? now : f;
        CHECK(tsdb_feed_next(r, 0, &e) == 0 && e.series == st && e.value_type == TSDB_STATE && e.n == 1 &&
              *(const uint32_t *)e.values.values == code && !e.values.valid);
        CHECK(tsdb_feed_next(r, 0, &e) == 0 && e.series == cnt && e.n == 1 && *(const int64_t *)e.values.values == big);
        CHECK(tsdb_feed_next(r, 0, &e) == 0 && e.series == b && e.value_type == TSDB_BOOL && e.n == 10 &&
              memcmp(e.values.values, bv, 8) == 0 && ((const uint8_t *)e.values.values)[9] == 1 && e.values.valid &&
              memcmp(e.values.valid, bn, 2) == 0);
        CHECK(tsdb_feed_next(r, 0, &e) == TSDB_ERR_STOPPED);
    }
    /* a large insert of 20,000 rows: granules of one commit, its part merged away before anyone reads it */
    enum { N = 20000 };
    int64_t *lt = malloc(N * 8);
    double *lv = malloc(N * 8);
    for (int i = 0; i < N; i++) {
        lt[i] = i * 1000;
        lv[i] = i;
    }
    CHECK(tsdb_insert_series_values(db, a, lt, &(tsdb_values){TSDB_FLOAT64, lv, NULL}, N) == 0);
    CHECK(links_on_disk(dir) == 1);
    CHECK(tsdb_insert_series_values(db, a, lt, &(tsdb_values){TSDB_FLOAT64, v, NULL}, 1) == 0);
    CHECK(tsdb_optimize(db) == 0);
    size_t got = 0, evs = 0;
    uint64_t group = 0;
    while (got < N && tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS) {
        CHECK(e.origin == TSDB_FEED_ORIGIN_BULK && e.n <= 8192 && (!group || group == e.group_last));
        group = e.group_last;
        for (size_t i = 0; i < e.n; i++, got++)
            if (e.ts[i] != lt[got] || ((const double *)e.values.values)[i] != lv[got]) {
                CHECK(!"a row of the commit is wrong");
                break;
            }
        evs++;
    }
    CHECK(got == N && evs >= 3 && e.event == group);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 1 && e.origin == TSDB_FEED_ORIGIN_WAL);
    CHECK(tsdb_delete_range(db, a, 5000, 7000) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_DELETE && e.origin == TSDB_FEED_ORIGIN_DELETE &&
          e.series == a && e.start == 5000 && e.end == 7000 && e.event == e.group_last);
    CHECK(tsdb_replace_range(db, a, 8000, 20000, lt + 9, &(tsdb_values){TSDB_FLOAT64, lv, NULL}, 2) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_DELETE && e.origin == TSDB_FEED_ORIGIN_REPLACE &&
          e.start == 8000 && e.end == 20000 && e.group_last == e.event + 1);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.origin == TSDB_FEED_ORIGIN_REPLACE && e.n == 2 &&
          e.ts[0] == 9000 && e.event == e.group_last);
    CHECK(tsdb_set_retention(db, a, 1000 * DAY * 365) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_RETENTION && e.series == a &&
          e.limit_ms == 1000 * DAY * 365);
    CHECK(tsdb_set_retention_all(db, 2000 * DAY * 365) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_RETENTION && e.series == TSDB_SID_NONE && !e.name &&
          e.limit_ms == 2000 * DAY * 365);
    CHECK(tsdb_drop_before(db, DAY) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_DROP && e.end == DAY && e.series == TSDB_SID_NONE);
    /* one row per time or several: what a copy has to know, from every kind of write */
    CHECK(tsdb_insert_series_values(db, u, lt, &(tsdb_values){TSDB_FLOAT64, lv, NULL}, 1) == 0);
    CHECK(tsdb_replace_range(db, u, 0, 9000, lt, &(tsdb_values){TSDB_FLOAT64, lv, NULL}, 2) == 0);
    size_t flagged = 0, plain = 0, none = 0;
    tsdb_feed *all;
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &all) == 0);
    while (tsdb_feed_next(all, 0, &e) == 0 && e.kind != TSDB_FEED_END) {
        *(e.series == u ? &flagged : e.series == TSDB_SID_NONE ? &none : &plain) += 1;
        CHECK(e.series_flags == (e.series == u ? TSDB_SERIES_UNIQUE_TS : 0) && e.reserved == 0);
    }
    CHECK(flagged == 3 && plain > 5 && none == 2);
    tsdb_feed_close(all);
    for (int i = 0; i < 3; i++)
        CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.series == u);
    CHECK(tsdb_flush(db) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED); /* flushes, merges, a new series: no events */
    CHECK(tsdb_feed_disable(db) == 0 && links_on_disk(dir) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_INVALID);
    CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_INVALID && tsdb_feed_position(f, &(tsdb_feed_cursor){0}, 1) == 0);
    tsdb_feed_close(f);
    tsdb_feed_close(now);
    tsdb_close(db);
    free(lt);
    free(lv);
    printf("  events: every kind, with its content; a commit's rows after its part was merged away\n");
}

/* ------------------------------------------------- positions and refusals */

static void script(tsdb *db, const tsdb_sid *id, void (*after)(void *), void *ctx);

static void test_positions(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/pos", S);
    tsdb_sid id[NSER];
    tsdb *db = make(dir, id, NULL, 0);
    script(db, id, NULL, NULL);
    enum { MAXE = 512 };
    static tsdb_feed_cursor cur[MAXE];
    static uint64_t h[MAXE];
    size_t n = 0;
    tsdb_feed *f;
    tsdb_feed_event e;
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_position(f, &cur[0], 1) == 0 || cur[0].event == 0); /* nothing is known before the first look */
    while (tsdb_feed_next(f, 0, &e) == 0 && e.kind != TSDB_FEED_END && n < MAXE) {
        h[n] = ev_hash(&e);
        CHECK(tsdb_feed_position(f, &cur[n], 1) == 1 && cur[n].event == e.event && cur[n].check == e.check &&
              cur[n].feed_id == e.feed_id);
        n++;
    }
    CHECK(n > 15 && n < MAXE);
    tsdb_feed_close(f);
    for (int again = 0; again < 2; again++) {
        for (size_t i = 0; i < n; i++) {
            CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = &cur[i], .ncursors = 1}, &f) == 0);
            size_t k = i + 1;
            while (tsdb_feed_next(f, 0, &e) == 0 && k < n && e.kind != TSDB_FEED_END && ev_hash(&e) == h[k])
                k++;
            if (k != n)
                fprintf(stderr, "resumed after event %zu of %zu: event %zu is another (kind %d status %d)\n", i, n, k,
                        e.kind, e.status);
            CHECK(k == n);
            tsdb_feed_close(f);
        }
        /* another feed_id, another hash, a number not reached */
        for (int k = 0; k < 3; k++) {
            tsdb_feed_cursor c = cur[n / 2];
            c.feed_id += k == 0;
            c.check ^= k == 1;
            c.event = k == 2 ? cur[n - 1].event + 1000 : c.event;
            CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = &c, .ncursors = 1}, &f) == 0);
            CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_RESET);
            tsdb_feed_close(f);
        }
        if (!again) { /* the same after a restart */
            CHECK(tsdb_close(db) == 0);
            tsdb_options o = opts(0);
            CHECK(tsdb_open(dir, &o, &db) == 0);
        }
    }
    /* arguments */
    tsdb_feed_cursor c2[2] = {cur[0], cur[1]}, bad = cur[0];
    bad.volume = 9;
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c2, .ncursors = 2}, &f) == TSDB_ERR_INVALID);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = &bad, .ncursors = 1}, &f) == TSDB_ERR_INVALID);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &(uint32_t){9}, .nvolumes = 1}, &f) == TSDB_ERR_NOTFOUND);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = 4}, &f) == TSDB_ERR_INVALID);
    /* a new history */
    CHECK(tsdb_feed_open(db, NULL, &f) == 0 && tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED);
    CHECK(tsdb_feed_new_id(db) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_RESET);
    tsdb_feed_close(f);
    static model m;
    model_init(&m);
    CHECK(read_all(db, NULL, &m, NULL) == 0 && m.events == n); /* what is kept can still be read, under the new id */
    CHECK(differ(db, id, &m, "after new-id") == 0);
    CHECK(put(db, id[0], 1, 0, 5, 77) == 0);
    model_init(&m);
    CHECK(read_all(db, NULL, &m, NULL) == 0 && m.events == n + 1 && differ(db, id, &m, "after new-id, a write") == 0);
    tsdb_close(db);
    printf("  positions: %zu events, resumed after each, before and after a restart; foreign positions refused\n", n);
}

static uint32_t full_disk;
static int free_hook(void *ctx, const char *dir, uint32_t *pct)
{
    (void)ctx;
    (void)dir;
    *pct = __atomic_load_n(&full_disk, __ATOMIC_RELAXED) ? 1 : 50;
    return 0;
}

static tsdb *hook_db;
static tsdb_sid hook_id;
static int hook_calls;
static void advance_hook(void)
{
    if (hook_calls++ == 0) {
        CHECK(put(hook_db, hook_id, 0, 10, 20, 2) == 0); /* into the segment the reader has just found at its end */
        CHECK(tsdb_flush(hook_db) == 0);
        CHECK(put(hook_db, hook_id, 0, 20, 30, 3) == 0);
    }
}

static void test_edges(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/edges", S);
    tsdb_sid id[NSER];
    tsdb *db = make(dir, id, NULL, 0);
    tsdb_feed *f;
    tsdb_feed_event e;
    static model m;
    /* not durable: not shown */
    CHECK(tsdb_feed_open(db, NULL, &f) == 0);
    CHECK(put(db, id[0], 0, 0, 10, 1) == 0);
    eng *g = feed_volume_ref(db, 0);
    uint64_t d = atomic_load(&g->wal_durable);
    atomic_store(&g->wal_durable, d - 1); /* as if the record were written and its sync still running */
    int r = tsdb_feed_next(f, 0, &e);
    if (r == 0 && e.kind == TSDB_FEED_ROWS)
        printf("  edges: SHOWN BEFORE DURABLE\n");
    CHECK(r == TSDB_ERR_STOPPED);
    atomic_store(&g->wal_durable, d);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.n == 10);
    /* records that came between "no record follows here" and "there is a later segment" */
    hook_db = db;
    hook_id = id[0];
    hook_calls = 0;
    feedread_test_hook = advance_hook;
    atomic_store(&g->wal_durable, d + 1); /* so that the reader looks */
    size_t rows = 0;
    while ((r = tsdb_feed_next(f, 0, &e)) == 0 && e.kind == TSDB_FEED_ROWS)
        rows += e.n;
    if (rows != 20)
        printf("  edges: SEGMENT LEFT EARLY\n");
    CHECK(rows == 20 && r == TSDB_ERR_STOPPED);
    feedread_test_hook = NULL;
    feed_volume_unref(&g);
    tsdb_feed_close(f);
    /* the cleaner passes a stored position, and an open reader */
    tsdb_feed_cursor old, floor;
    model_init(&m);
    CHECK(read_all(db, NULL, &m, NULL) == 0 && m.events == 3);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && tsdb_feed_position(f, &old, 1) == 1);
    CHECK(put(db, id[1], 0, 0, 500, 4) == 0 && tsdb_flush(db) == 0 && put(db, id[1], 0, 0, 10, 5) == 0 &&
          tsdb_flush(db) == 0 && put(db, id[1], 0, 0, 10, 6) == 0 && tsdb_flush(db) == 0);
    CHECK(links_on_disk(dir) == 1);
    __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED);
    tsdb_feed_info fi = {0};
    for (int i = 0; i < 1000 && (tsdb_feed_info_get(db, 0, &fi) != 0 || fi.retained_segments != 1); i++) {
        if (i % 100 == 0) { /* a pass is due once a second */
            eng *w = feed_volume_ref(db, 0);
            feed_cleaner_wake(w);
            feed_volume_unref(&w);
        }
        usleep(10000);
    }
    CHECK(fi.retained_segments == 1 && fi.floor_event > old.event && links_on_disk(dir) == 0);
    r = tsdb_feed_next(f, 0, &e);
    if (r != 0 || e.kind != TSDB_FEED_END)
        printf("  edges: GAP NOT TOLD\n");
    CHECK(r == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_GONE);
    tsdb_feed_close(f);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = &old, .ncursors = 1}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_GONE);
    tsdb_feed_close(f);
    /* at the floor itself nothing is missing, with its check and not with another */
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS);
    tsdb_feed_close(f);
    g = feed_volume_ref(db, 0);
    floor = (tsdb_feed_cursor){fi.feed_id, fi.floor_event, g->feed_floor_check, 0};
    feed_volume_unref(&g);
    CHECK(floor.check != 0);
    for (int k = 0; k < 2; k++) {
        CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = &floor, .ncursors = 1}, &f) == 0);
        CHECK(tsdb_feed_next(f, 0, &e) == 0 && (k ? e.status == TSDB_ERR_FEED_RESET : e.kind == TSDB_FEED_ROWS));
        tsdb_feed_close(f);
        floor.check ^= 1;
    }
    __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
    tsdb_close(db);
    /* a record that rotted: said, and the volume ends there */
    char seg[PATH_MAX + 64];
    snprintf(dir, sizeof dir, "%s/rot", S);
    db = make(dir, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 10, 1) == 0 && put(db, id[0], 0, 0, 10, 2) == 0 && tsdb_flush(db) == 0 &&
          put(db, id[0], 0, 0, 10, 3) == 0);
    snprintf(seg, sizeof seg, "%s/fwal_0000000000000001.log", dir);
    struct stat sb;
    int fd = open(seg, O_RDWR);
    uint8_t x;
    CHECK(fd >= 0 && fstat(fd, &sb) == 0 && pread(fd, &x, 1, sb.st_size - 5) == 1);
    x ^= 1;
    CHECK(pwrite(fd, &x, 1, sb.st_size - 5) == 1);
    close(fd);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_CORRUPT);
    tsdb_feed_close(f);
    tsdb_close(db);
    /* a part of a large insert is gone: what came of it is not the whole, and END says so */
    snprintf(dir, sizeof dir, "%s/half", S);
    db = make(dir, id, NULL, 0);
    int64_t ts[200];
    float vs[200] = {0};
    for (int i = 0; i < 200; i++)
        ts[i] = i / 100 * DAY + i % 100 * 1000;
    CHECK(tsdb_insert_series(db, id[0], ts, vs, 200) == 0 && links_on_disk(dir) == 2);
    DIR *names = opendir(dir);
    for (struct dirent *k; names && (k = readdir(names));) {
        const char *part;
        if (feed_link_file(k->d_name, NULL, &part) && part[0] == 'p' && part[1] != '0')
            CHECK(unlinkat(dirfd(names), k->d_name, 0) == 0 && unlinkat(dirfd(names), part, 0) == 0);
    }
    closedir(names);
    CHECK(links_on_disk(dir) == 1);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 100 && e.group_last > e.event);
    const uint64_t whole = e.group_last;
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_CORRUPT);
    if (e.group_last != whole)
        printf("  edges: HALF A WRITE TAKEN FOR ALL OF IT\n"), failures++;
    tsdb_feed_close(f);
    tsdb_close(db);
    /* what stands alone is whole wherever the reader ends: before the first part of such an insert, and between two series
     * of one small write */
    snprintf(dir, sizeof dir, "%s/whole", S);
    db = make(dir, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 10, 1) == 0 && tsdb_insert_series(db, id[0], ts, vs, 200) == 0 && links_on_disk(dir) == 2);
    names = opendir(dir);
    for (struct dirent *k; names && (k = readdir(names));) {
        const char *part;
        if (feed_link_file(k->d_name, NULL, &part) && part[0] == 'p' && part[1] == '0')
            CHECK(unlinkat(dirfd(names), k->d_name, 0) == 0 && unlinkat(dirfd(names), part, 0) == 0);
    }
    closedir(names);
    CHECK(links_on_disk(dir) == 1);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 10 && e.group_last == e.event);
    uint64_t at = e.event;
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_CORRUPT && e.event == at);
    if (e.group_last != at)
        printf("  edges: A WHOLE WRITE TAKEN FOR HALF OF ONE\n"), failures++;
    tsdb_feed_close(f);
    tsdb_close(db);
    snprintf(dir, sizeof dir, "%s/two", S);
    db = make(dir, id, NULL, 0);
    CHECK(put2(db, id[0], id[1], 0, 0, 10, 1) == 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 10 && e.group_last == e.event);
    at = e.event;
    CHECK(tsdb_feed_disable(db) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.event == at);
    if (e.group_last != at)
        printf("  edges: A WHOLE WRITE TAKEN FOR HALF OF ONE\n"), failures++;
    tsdb_feed_close(f);
    tsdb_close(db);
    printf("  edges: nothing before it is durable, no record missed at a segment's end, GONE behind the cleaner, rot and a "
           "lost part said\n");
}

/* -------------------------------------------------------------- selection */

static int accept_not_b(void *ctx, tsdb_sid id, const char *name)
{
    (void)id;
    ++*(int *)ctx;
    return strcmp(name, "plant/b") != 0;
}

static unsigned series_seen(tsdb *db, const tsdb_feed_opts *o)
{
    tsdb_feed *f;
    tsdb_feed_event e;
    unsigned mask = 0;
    tsdb_feed_opts x = *o;
    x.flags = TSDB_FEED_FROM_OLDEST;
    if (tsdb_feed_open(db, &x, &f) != 0)
        return ~0u;
    while (tsdb_feed_next(f, 0, &e) == 0 && e.kind != TSDB_FEED_END)
        mask |= e.series ? 1u << TSDB_SID_LOCAL(e.series) : 1u << 31;
    tsdb_feed_close(f);
    return mask;
}

static void test_selection(void)
{
    char dir[PATH_MAX], vdir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/sel", S);
    snprintf(vdir, sizeof vdir, "%s/sel-v1", S);
    sh("rm -rf '%s'%s", vdir, "");
    tsdb_sid id[NSER], far;
    tsdb *db = make(dir, id, NULL, 0);
    for (int i = 0; i < NSER; i++)
        CHECK(put(db, id[i], 0, 0, 10, 1) == 0 && put(db, id[i], 0, 0, 100, 2) == 0);
    CHECK(put2(db, id[0], id[2], 0, 0, 20, 3) == 0);
    CHECK(tsdb_drop_before(db, 0) == 0);
    const unsigned D = 1u << 31;
    int asked = 0;
    CHECK(series_seen(db, &(tsdb_feed_opts){0}) == (7 | D));
    CHECK(series_seen(db, &(tsdb_feed_opts){.ids = &id[1], .nids = 1}) == (2 | D));
    CHECK(series_seen(db, &(tsdb_feed_opts){.selectors = &(tsdb_feed_selector){TSDB_FEED_SEL_PREFIX, "plant/"},
                                            .nselectors = 1}) == (3 | D));
    CHECK(series_seen(db, &(tsdb_feed_opts){.selectors = &(tsdb_feed_selector){TSDB_FEED_SEL_GLOB, "*/c"},
                                            .nselectors = 1, .ids = id, .nids = 1}) == (5 | D));
    CHECK(series_seen(db, &(tsdb_feed_opts){.selectors = &(tsdb_feed_selector){TSDB_FEED_SEL_NAME, "plant"},
                                            .nselectors = 1}) == D);
    CHECK(series_seen(db, &(tsdb_feed_opts){.accept = accept_not_b, .accept_ctx = &asked}) == (5 | D) &&
          asked >= 2 * NSER); /* for every record, not once per series: its answer may change (a revoked right) */
    /* the position moves past what was left out */
    tsdb_feed *f;
    tsdb_feed_event e;
    tsdb_feed_cursor c;
    eng *g = feed_volume_ref(db, 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST, .ids = &id[1], .nids = 1}, &f) == 0);
    CHECK(put(db, id[0], 0, 0, 10, 9) == 0);
    while (tsdb_feed_next(f, 0, &e) == 0)
        ;
    CHECK(tsdb_feed_position(f, &c, 1) == 1 && c.event == atomic_load(&g->wal_durable));
    feed_volume_unref(&g);
    /* a volume added later is read from its beginning; its writes have positions of their own */
    uint32_t vol = 0;
    CHECK(tsdb_volume_add(db, vdir, &vol) == 0 && vol == 1);
    CHECK(tsdb_series_create_ex(db, "plant/b2", TSDB_FLOAT32, vdir, 0, &far) == 0 && TSDB_SID_VOLUME(far) == 1);
    CHECK(put(db, far, 0, 0, 10, 1) == 0);
    tsdb_feed *all;
    CHECK(tsdb_feed_open(db, NULL, &all) == 0);
    CHECK(put(db, far, 0, 0, 10, 2) == 0 && put(db, id[1], 0, 0, 10, 3) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.series == id[1] && e.volume == 0);
    unsigned vols = 0;
    for (int i = 0; i < 2; i++)
        if (tsdb_feed_next(all, 0, &e) == 0)
            vols |= 1u << e.volume;
    tsdb_feed_cursor two[2];
    CHECK(vols == 3 && tsdb_feed_position(all, two, 2) == 2 && two[0].feed_id != two[1].feed_id);
    CHECK(tsdb_feed_next(all, 0, &e) == TSDB_ERR_STOPPED);
    tsdb_feed_close(f);
    tsdb_feed_close(all);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &(uint32_t){1}, .nvolumes = 1, .flags = TSDB_FEED_FROM_OLDEST},
                         &f) == 0);
    for (int i = 0; i < 2; i++)
        CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.series == far);
    CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED);
    tsdb_feed_close(f);
    tsdb_close(db);
    printf("  selection: ids, prefix, name, glob, accept; volumes, one added later\n");
}

/* -------------------------------------------------------- copy, then follow */

static atomic_int logged;
static void logged_hook(void)
{
    atomic_store(&logged, 1);
    usleep(300000); /* a reader that does not wait for the commit has long opened, and copied, by then */
}
static void *copy_writer(void *arg)
{
    CHECK(put(arg, hook_id, 0, 0, 500, 7) == 0);
    return NULL;
}

static void test_copy(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/copy", S);
    tsdb_sid id[NSER];
    tsdb *db = make(dir, id, NULL, 0);
    hook_id = id[0];
    atomic_store(&logged, 0);
    feedlog_test_hook = logged_hook;
    pthread_t w;
    pthread_create(&w, NULL, copy_writer, db);
    while (!atomic_load(&logged))
        usleep(100);
    tsdb_feed *f;
    tsdb_feed_event e;
    CHECK(tsdb_feed_open(db, NULL, &f) == 0);
    tsdb_feed_cursor c;
    CHECK(tsdb_feed_position(f, &c, 1) == 1 && c.feed_id != 0); /* known at the open: what a copier stores with the copy */
    tsdb_points p = {0};
    CHECK(tsdb_query_points(db, id[0], 0, DAY, &p) == 0);
    pthread_join(w, NULL);
    feedlog_test_hook = NULL;
    size_t followed = 0;
    while (tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS)
        followed += e.n;
    if (p.n + followed != 500)
        printf("  copy: NEITHER COPIED NOR FOLLOWED (%zu rows copied, %zu followed)\n", p.n, followed);
    CHECK(p.n + followed == 500);
    tsdb_points_free(&p);
    tsdb_feed_close(f);
    tsdb_close(db);
    printf("  copy: a large write beside the start of a reader is in the copy or in the feed\n");
}

/* --------------------------------------------------------------- volumes */

static size_t files_named(const char *dir, bool (*is)(const char *), off_t max_size)
{
    DIR *d = opendir(dir);
    size_t n = 0;
    char p[2 * PATH_MAX];
    struct stat st;
    for (struct dirent *e; d && (e = readdir(d));) {
        snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
        n += is(e->d_name) && stat(p, &st) == 0 && st.st_size <= max_size;
    }
    if (d)
        closedir(d);
    return n;
}

static tsdb *with_volume(const char *dir, const char *vdir, const tsdb_options *o, tsdb_sid *id, tsdb_sid *far)
{
    tsdb *db = make(dir, id, NULL, 0);
    CHECK(tsdb_close(db) == 0);
    sh("rm -rf '%s'%s", vdir, "");
    CHECK(tsdb_open(dir, o, &db) == 0);
    uint32_t vol = 0;
    CHECK(tsdb_volume_add(db, vdir, &vol) == 0 && vol == 1);
    CHECK(tsdb_series_create_ex(db, "far", TSDB_FLOAT32, vdir, TSDB_SERIES_UNIQUE_TS, far) == 0);
    return db;
}

static void wake_cleaner(tsdb *db, uint32_t vol)
{
    eng *g = feed_volume_ref(db, vol);
    CHECK(g != NULL);
    if (g)
        feed_cleaner_wake(g);
    feed_volume_unref(&g);
}

/* A full disk, until the volume's oldest events are gone. */
static void trim(tsdb *db, uint32_t vol)
{
    __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED);
    tsdb_feed_info fi = {0};
    for (int i = 0; i < 1000 && (tsdb_feed_info_get(db, vol, &fi) != 0 || fi.floor_event == 0); i++) {
        wake_cleaner(db, vol);
        usleep(10000);
    }
    CHECK(fi.floor_event > 0);
    __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
}

static char relog_dir[PATH_MAX], relog_img[PATH_MAX];

/* The volume as a power cut in the middle of a re-log leaves it. */
static void relog_image(void)
{
    sh("rm -rf '%s'%s", relog_img, "");
    sh("cp -a '%s' '%s'", relog_dir, relog_img);
}

static void test_volumes(void)
{
    char dir[PATH_MAX], vdir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/vols", S);
    snprintf(vdir, sizeof vdir, "%s/vols-v1", S);
    tsdb_sid id[NSER], far;
    tsdb_options o = opts(0);
    tsdb_feed *f;
    tsdb_feed_event e;
    tsdb_feed_cursor c[2];
    /* a volume that comes in the middle of a record: the record is delivered whole first */
    tsdb *db = make(dir, id, NULL, 0);
    CHECK(put2(db, id[0], id[1], 0, 0, 10, 1) == 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.series == id[0] && e.n == 10);
    sh("rm -rf '%s'%s", vdir, "");
    uint32_t vol = 0;
    CHECK(tsdb_volume_add(db, vdir, &vol) == 0 && vol == 1);
    CHECK(tsdb_series_create_ex(db, "far", TSDB_FLOAT32, vdir, TSDB_SERIES_UNIQUE_TS, &far) == 0);
    CHECK(put(db, far, 0, 0, 30, 9) == 0);
    int r = tsdb_feed_next(f, 0, &e);
    if (r != 0 || e.series != id[1] || e.n != 10 || ((const float *)e.values.values)[0] != 1)
        printf("  volumes: A RECORD CUT SHORT\n");
    CHECK(r == 0 && e.series == id[1] && e.n == 10 && ((const float *)e.values.values)[0] == 1);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.series == far && e.n == 30);
    tsdb_feed_close(f);
    /* A volume that always has a next record, as this one gets it before the reader asks again, does not keep the turn: the
     * other's rows come after at most one of its records. Also when the record ends with rows that are left out. */
    for (int k = 0; k < 2; k++) {
        const tsdb_sid sel[2] = {id[0], far};
        CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.ids = sel, .nids = k ? 2 : 0}, &f) == 0);
        CHECK(put2(db, id[0], id[1], 0, 0, 3, 1) == 0 && put(db, far, 0, 0, 7, 9) == 0);
        int before = 0;
        while (before < 50 && (r = tsdb_feed_next(f, 0, &e)) == 0 && e.series != far) {
            before++;
            CHECK(put2(db, id[0], id[1], 0, 0, 3, 1) == 0);
        }
        if (r != 0 || before > 2)
            printf("  volumes: ONE KEEPS THE TURN\n");
        CHECK(r == 0 && before <= 2 && e.series == far && e.n == 7);
        tsdb_feed_close(f);
    }
    /* a position for each volume as soon as the feed is open, the quiet one's too */
    CHECK(tsdb_feed_open(db, NULL, &f) == 0 && tsdb_feed_position(f, c, 2) == 2 && c[0].feed_id && c[1].feed_id);
    tsdb_feed_close(f);
    /* a consumer that knows one volume of two: the other from its beginning, never from now ... */
    CHECK(put(db, far, 0, 30, 35, 8) == 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1}, &f) == 0);
    size_t rows = 0;
    while (tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS)
        rows += e.volume == 1 ? e.n : 1000;
    if (rows != 49)
        printf("  volumes: A VOLUME BEGUN SILENTLY\n");
    CHECK(rows == 49);
    tsdb_feed_close(f);
    /* ... unless it asks for series of the first alone ... */
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1, .ids = id, .nids = 1}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED && tsdb_feed_position(f, c + 1, 1) == 1);
    tsdb_feed_close(f);
    /* ... and once its beginning is gone, that is said */
    for (int i = 0; i < 3; i++)
        CHECK(put(db, far, 0, 0, 5, (float)i) == 0 && tsdb_flush(db) == 0);
    trim(db, 1);
    CHECK(tsdb_feed_open(db, NULL, &f) == 0 && tsdb_feed_position(f, c, 2) == 2);
    tsdb_feed_close(f);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.volume == 1 && e.status == TSDB_ERR_FEED_GONE);
    CHECK(put(db, id[0], 0, 0, 10, 5) == 0 && tsdb_feed_next(f, 0, &e) == 0 && e.volume == 0); /* the other goes on */
    tsdb_feed_close(f);
    /* also not for a volume that comes later, is trimmed before the feed looks, and has none of the series asked for */
    char vdir2[PATH_MAX];
    snprintf(vdir2, sizeof vdir2, "%s/vols-v2", S);
    sh("rm -rf '%s'%s", vdir2, "");
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.ids = id, .nids = 1}, &f) == 0);
    tsdb_sid later;
    CHECK(tsdb_volume_add(db, vdir2, &vol) == 0 && vol == 2);
    CHECK(tsdb_series_create_ex(db, "later", TSDB_FLOAT32, vdir2, 0, &later) == 0);
    for (int i = 0; i < 3; i++)
        CHECK(put(db, later, 0, 0, 5, (float)i) == 0 && tsdb_flush(db) == 0);
    trim(db, 2);
    CHECK(put(db, id[0], 0, 0, 10, 6) == 0);
    r = tsdb_feed_next(f, 0, &e);
    if (r != 0 || e.kind != TSDB_FEED_ROWS || tsdb_feed_next(f, 0, &(tsdb_feed_event){0}) != TSDB_ERR_STOPPED)
        printf("  volumes: GONE THOUGH NOTHING WAS ASKED OF IT\n"), failures++;
    tsdb_feed_close(f);
    CHECK(tsdb_close(db) == 0);

    /* back from an outage: what the memory held is written into its segments again, without the commits' markers that were
     * in them. The feed cannot go on across that, and says so. */
    o.wal_sync_ms = 20;
    db = with_volume(dir, vdir, &o, id, &far);
    CHECK(put(db, far, 0, 0, 10, 1) == 0 && put(db, far, 0, 5, 200, 2) == 0 && put(db, far, 0, 0, 3, 3) == 0);
    eng *g = feed_volume_ref(db, 1);
    CHECK(eng_commit(g) == 0);
    feed_volume_unref(&g);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST, .volumes = &(uint32_t){1}, .nvolumes = 1},
                         &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.n == 10 && tsdb_feed_position(f, c, 1) == 1); /* it lags: the commit is next */
    CHECK(tsdb_volume_quiesce(db, 1) == 0 && tsdb_volume_idle(db, 1, 10000) == 0);
    /* a reader that comes while the volume is away keeps the position it brought, whole */
    tsdb_feed *away;
    CHECK(c[0].check != 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1, .volumes = &(uint32_t){1}, .nvolumes = 1},
                         &away) == 0);
    if (tsdb_feed_position(away, c + 1, 1) != 1 || memcmp(c, c + 1, sizeof *c) != 0)
        printf("  volumes: A POSITION WITHOUT ITS CHECK\n"), failures++;
    CHECK(tsdb_feed_next(away, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_UNAVAILABLE &&
          e.check == c[0].check);
    tsdb_feed_close(away);
    tsdb_volume_report rep;
    snprintf(relog_dir, sizeof relog_dir, "%s", vdir);
    snprintf(relog_img, sizeof relog_img, "%s/vols-image", S);
    feedlog_test_hook = relog_image;
    CHECK(tsdb_volume_reopen(db, 1, &rep) == 0 && !rep.diverged && rep.relogged_rows > 0);
    feedlog_test_hook = NULL;
    r = tsdb_feed_next(f, 0, &e);
    if (r != 0 || e.kind != TSDB_FEED_END)
        printf("  volumes: A LOST MARKER NOT TOLD\n");
    CHECK(r == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_RESET);
    tsdb_feed_close(f);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1, .volumes = &(uint32_t){1}, .nvolumes = 1}, &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_FEED_RESET);
    tsdb_feed_close(f);
    CHECK(put(db, far, 0, 0, 100, 6) == 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST, .volumes = &(uint32_t){1}, .nvolumes = 1},
                         &f) == 0);
    CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 100 && tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED);
    tsdb_feed_close(f);
    tsdb_close(db);
    /* ... nor when the power went after a segment was replaced and before the open that follows */
    sh("rm -rf '%s'%s", vdir, "");
    sh("mv '%s' '%s'", relog_img, vdir);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c, .ncursors = 1, .volumes = &(uint32_t){1}, .nvolumes = 1}, &f) == 0);
    r = tsdb_feed_next(f, 0, &e);
    if (r != 0 || e.kind != TSDB_FEED_END || e.status != TSDB_ERR_FEED_RESET)
        printf("  volumes: ROWS UNDER TWO NUMBERS\n"), failures++;
    tsdb_feed_close(f);
    tsdb_close(db);
    printf("  volumes: one added in a record, one never seen, one trimmed, one back from an outage\n");
}

/* A feed of large writes alone: nothing ever flushes, and its bounds hold all the same. */
static bool is_fwal(const char *n) { return fwal_file_name(n); }

static size_t lonely_after(tsdb *db, const char *dir, size_t want)
{
    size_t n = 0;
    for (int i = 0; i < 250; i++) {
        if ((n = links_on_disk(dir)) <= want)
            break;
        if (i % 20 == 0)
            wake_cleaner(db, 0);
        usleep(10000);
    }
    return n;
}

static void test_bounds(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/bounds", S);
    tsdb_sid id[NSER];
    static model m;
    lifetime_s = 0;
    for (int why = 0; why < 3; why++) { /* age, bytes, a full disk */
        tsdb_feed_options fo = {.retention_s = why == 0 ? 1 : 0, .max_bytes = why == 1 ? 1 : 0};
        feed_link_scan_ms = 10;
        tsdb *db = make(dir, id, &fo, 0);
        if (why == 0) { /* seals after 12 flush intervals */
            CHECK(tsdb_close(db) == 0);
            tsdb_options o = opts(0);
            o.flush_interval_ms = 20;
            CHECK(tsdb_open(dir, &o, &db) == 0);
        }
        for (int i = 0; i < 6; i++)
            CHECK(put(db, id[0], 0, 0, 200, (float)i) == 0);
        CHECK(tsdb_optimize(db) == 0); /* the parts are merged away: only the links hold them */
        CHECK(links_on_disk(dir) == 6);
        CHECK(files_named(dir, is_fwal, INT64_MAX) == 0 || why == 0);
        __atomic_store_n(&full_disk, why == 2, __ATOMIC_RELAXED);
        size_t n = 6;
        for (int i = 0; i < 8 && n > 2; i++) { /* the newest segment always stays: it goes once another follows it */
            CHECK(put(db, id[1], 0, 0, 200, (float)i) == 0);
            n = lonely_after(db, dir, 2);
        }
        if (n > 2)
            printf("  bounds: LINKS FOR EVER (%s: %zu)\n", why == 0 ? "age" : why == 1 ? "bytes" : "a full disk", n);
        CHECK(n <= 2);
        tsdb_feed_info fi;
        CHECK(tsdb_feed_info_get(db, 0, &fi) == 0 && fi.floor_event > 0);
        __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
        model_init(&m);
        CHECK(read_all(db, NULL, &m, NULL) == 0);
        CHECK(tsdb_close(db) == 0);
        tsdb_options o = opts(0);
        CHECK(tsdb_open(dir, &o, &db) == 0 && links_on_disk(dir) <= 2);
        model_init(&m);
        CHECK(read_all(db, NULL, &m, NULL) == 0);
        tsdb_close(db);
    }
    /* bytes that went are not counted again: with room for two of three commits, one goes and no more */
    feed_link_scan_ms = 60000;
    tsdb *db = make(dir, id, NULL, 0);
    for (int i = 0; i < 3; i++)
        CHECK(put(db, id[0], 0, 0, 3000, (float)i + 0.5f) == 0 && put(db, id[1], 0, i, i + 1, 1) == 0 && tsdb_flush(db) == 0);
    CHECK(tsdb_optimize(db) == 0);
    CHECK(put(db, id[1], 0, 9, 10, 1) == 0 && tsdb_flush(db) == 0); /* the newest segment, without a link: it makes the
                                                                      cleaner look at the links again */
    eng *g = feed_volume_ref(db, 0);
    tsdb_feed_info fi;
    uint64_t segs, bytes, all = 0;
    for (int i = 0; i < 1000; i++) {
        wake_cleaner(db, 0);
        CHECK(tsdb_feed_info_get(db, 0, &fi) == 0 && feed_scan_retained(g->dirfd, &segs, &bytes) == 0);
        if ((all = fi.retained_bytes) > bytes)
            break;
        usleep(10000);
    }
    CHECK(fi.retained_segments == segs && segs == 4 && all > bytes && links_on_disk(dir) == 3);
    uint64_t link = (all - bytes) / 3;
    pthread_mutex_lock(&g->feed_lock);
    g->feed.max_bytes = all - link / 2;
    pthread_mutex_unlock(&g->feed_lock);
    for (int i = 0; i < 1000 && links_on_disk(dir) == 3; i++) {
        wake_cleaner(db, 0);
        usleep(10000);
    }
    for (int i = 0; i < 20; i++) {
        wake_cleaner(db, 0);
        usleep(10000);
    }
    if (links_on_disk(dir) != 2)
        printf("  bounds: MORE REMOVED THAN ASKED\n");
    CHECK(links_on_disk(dir) == 2 && files_named(dir, is_fwal, INT64_MAX) == 3);
    feed_volume_unref(&g);
    CHECK(tsdb_close(db) == 0);
    /* a segment that someone removed by hand: the others do not pay for its bytes */
    db = make(dir, id, NULL, 0);
    for (int i = 0; i < 4; i++) /* the second is by far the largest */
        CHECK(put(db, id[0], 0, 0, i == 1 ? 60 : 2, (float)i) == 0 && tsdb_flush(db) == 0);
    CHECK(tsdb_close(db) == 0);
    tsdb_options o = opts(0);
    CHECK(tsdb_open(dir, &o, &db) == 0 && files_named(dir, is_fwal, INT64_MAX) == 4); /* it knows their sizes alone */
    g = feed_volume_ref(db, 0);
    uint64_t size[4], first = UINT64_MAX;
    char seg[PATH_MAX + 64], name[64];
    pthread_mutex_lock(&g->feed_lock);
    CHECK(g->nfidx == 4);
    for (int i = 0; i < 4; i++)
        size[i] = g->fidx[i].size;
    first = g->fidx[1].seq;
    pthread_mutex_unlock(&g->feed_lock);
    CHECK(size[1] > size[2] + size[3]);
    fwal_name(name, sizeof name, first);
    snprintf(seg, sizeof seg, "%s/%s", dir, name);
    CHECK(unlink(seg) == 0);
    pthread_mutex_lock(&g->feed_lock);
    g->feed.max_bytes = size[2] + size[3];
    pthread_mutex_unlock(&g->feed_lock);
    for (int i = 0; i < 1000 && files_named(dir, is_fwal, INT64_MAX) == 3; i++) {
        wake_cleaner(db, 0);
        usleep(10000);
    }
    for (int i = 0; i < 20; i++) {
        wake_cleaner(db, 0);
        usleep(10000);
    }
    if (files_named(dir, is_fwal, INT64_MAX) != 2)
        printf("  bounds: THE OTHERS PAID FOR ONE THAT WAS GONE\n"), failures++;
    feed_volume_unref(&g);
    CHECK(tsdb_close(db) == 0);
    lifetime_s = 480;
    printf("  bounds: large writes alone stay inside the age, the bytes and the free space\n");
}

/* Segments that nothing was written to: never kept, and those an older release kept go. */
static void test_empty(void)
{
    char dir[PATH_MAX], img[PATH_MAX], seg[PATH_MAX + 64];
    snprintf(dir, sizeof dir, "%s/empty", S);
    snprintf(img, sizeof img, "%s/empty-crash", S);
    tsdb_sid id[NSER];
    static model m, m2;
    tsdb *db = make(dir, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 10, 1) == 0 && tsdb_set_retention(db, id[1], 40000 * DAY) == 0);
    /* killed inside a flush: the next segment is made, nothing is written to it. The retention marker makes the open
     * keep every segment until it is done with it. */
    char cmd[5 * PATH_MAX];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s' && ls '%s' | grep -c '^wal_0*1.log$' >/dev/null", img, dir, img, img);
    CHECK(system(cmd) == 0);
    model_init(&m);
    CHECK(read_all(db, NULL, &m, NULL) == 0 && m.events == 2 && tsdb_close(db) == 0);
    snprintf(seg, sizeof seg, "%s/wal_0000000000000002.log", img);
    int fd = open(seg, O_WRONLY | O_CREAT | O_EXCL, 0644);
    CHECK(fd >= 0 && close(fd) == 0);
    tsdb_options o = opts(0);
    CHECK(tsdb_open(img, &o, &db) == 0);
    size_t n = files_named(img, is_fwal, 0);
    if (n)
        printf("  empty: AN EMPTY SEGMENT KEPT\n");
    CHECK(n == 0 && files_named(img, is_fwal, INT64_MAX) == 1);
    /* one that a release before kept, between two others: read across, and removed */
    CHECK(put(db, id[0], 0, 0, 10, 2) == 0 && tsdb_flush(db) == 0 && tsdb_close(db) == 0);
    snprintf(seg, sizeof seg, "%s/fwal_0000000000000002.log", img);
    CHECK((fd = open(seg, O_WRONLY | O_CREAT | O_EXCL, 0644)) >= 0 && close(fd) == 0);
    CHECK(tsdb_open(img, &o, &db) == 0);
    model_init(&m2);
    CHECK(read_all(db, NULL, &m2, NULL) == 0 && m2.events == 3 && m2.rows == 20);
    CHECK(files_named(img, is_fwal, 0) == 1);
    __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED);
    for (int i = 0; i < 1000 && files_named(img, is_fwal, INT64_MAX) > 1; i++) {
        wake_cleaner(db, 0);
        usleep(10000);
    }
    __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
    tsdb_feed_info fi;
    CHECK(files_named(img, is_fwal, 0) == 0 && files_named(img, is_fwal, INT64_MAX) == 1);
    CHECK(tsdb_feed_info_get(db, 0, &fi) == 0 && fi.floor_event == m.last); /* the first segment's last event, not 0 */
    model_init(&m2);
    CHECK(read_all(db, NULL, &m2, NULL) == 0 && m2.events == 1);
    CHECK(tsdb_close(db) == 0);
    printf("  empty: segments without a record are not kept, and one that was goes\n");
}

/* A commit that fails between its intent and its renames fails the engine, and what it held is freed (the leak check of
 * the ASan build is the test of that). */
static void lose_tmp(void *dir)
{
    DIR *d = opendir(dir);
    char p[2 * PATH_MAX];
    for (struct dirent *e; d && (e = readdir(d));)
        if (part_tmp_name(e->d_name)) {
            snprintf(p, sizeof p, "%s/%s", (const char *)dir, e->d_name);
            unlink(p);
        }
    if (d)
        closedir(d);
    feedlog_test_mutant = FL_MUT_NO_LINK; /* the link would miss the file first */
}

static void test_failed(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/failed", S);
    tsdb_sid id[NSER];
    static model m;
    tsdb *db = make(dir, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 200, 1) == 0);
    const int planted = feedlog_test_mutant;
    tsdb_test_precommit(db, lose_tmp, dir);
    CHECK(put(db, id[0], 0, 0, 200, 2) == TSDB_ERR_IO && tsdb_failed(db, NULL, 0) != 0);
    feedlog_test_mutant = planted;
    tsdb_close(db);
    tsdb_options o = opts(0);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    model_init(&m);
    CHECK(read_all(db, NULL, &m, NULL) == 0 && m.events == 1 && differ(db, id, &m, "after a failed commit") == 0);
    CHECK(tsdb_close(db) == 0);
    printf("  failed: a commit that failed is in neither\n");
}

/* ------------------------------------------------------------------ live */

static struct {
    tsdb *db;
    tsdb_sid id[NSER];
    atomic_int stop;
    atomic_uint next;
    int rounds;
} L;

static void *live_writer(void *arg)
{
    unsigned r = (unsigned)(uintptr_t)arg * 7919 + 1;
    for (int i = 0; i < L.rounds; i++) {
        r = r * 1103515245 + 12345;
        unsigned x = r >> 8;
        float v = (float)(1 + atomic_fetch_add(&L.next, 1));
        int day = (int)(x % NDAY), from = (int)(x / 7 % (PER_DAY - 1500)), s = (int)(x / 11 % NSER);
        int rc;
        switch (x / 13 % 16) {
        case 0: case 1: rc = put2(L.db, L.id[s], L.id[(s + 1) % NSER], day, from, from + 700, v); break;
        case 2: rc = replace(L.db, L.id[s], day, from, from + 900, 300, v); break;
        case 3: rc = tsdb_delete_range(L.db, L.id[s], day * DAY + from * 1000LL, day * DAY + (from + 500) * 1000LL); break;
        case 4: rc = i % 8 == 0 ? tsdb_drop_before(L.db, (day + 1) * DAY) : 0; break;
        case 5: rc = i % 4 == 0 ? tsdb_flush(L.db) : 0; break;
        case 6: rc = put(L.db, L.id[s], day, from, from + 1400, v); break;
        default: rc = put(L.db, L.id[s], day, from, from + 1 + (int)(x % 60), v); break;
        }
        CHECK(rc == 0);
    }
    return NULL;
}

static void *live_reader(void *arg)
{
    model *m = arg;
    model_init(m);
    tsdb_feed *f;
    tsdb_feed_event e;
    CHECK(tsdb_feed_open(L.db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
    for (;;) {
        bool last = atomic_load(&L.stop); /* before the look: nothing is written after it */
        int rc = tsdb_feed_next(f, last ? 0 : 50, &e);
        if (rc == TSDB_ERR_STOPPED) {
            if (last)
                break;
            continue;
        }
        if (rc != 0 || e.kind == TSDB_FEED_END || !apply(m, &e)) {
            fprintf(stderr, "live reader: rc %d kind %d status %d\n", rc, e.kind, e.status);
            CHECK(!"the live feed goes on");
            break;
        }
    }
    tsdb_feed_close(f);
    return NULL;
}

static void test_live(int rounds)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/live", S);
    sh("rm -rf '%s'%s", dir, "");
    tsdb_options o = opts(2);
    o.flush_interval_ms = 20;
    o.fsync = 0; /* speed: the power cases are below */
    CHECK(tsdb_open(dir, &o, &L.db) == 0);
    for (int i = 0; i < NSER; i++)
        CHECK(tsdb_series_create_ex(L.db, NAMES[i], TSDB_FLOAT32, NULL, 0, &L.id[i]) == 0);
    CHECK(tsdb_feed_enable(L.db, NULL) == 0);
    L.rounds = rounds;
    atomic_store(&L.stop, 0);
    static model m[2];
    pthread_t w[3], r[2];
    for (int i = 0; i < 2; i++)
        pthread_create(&r[i], NULL, live_reader, &m[i]);
    for (int i = 0; i < 3; i++)
        pthread_create(&w[i], NULL, live_writer, (void *)(uintptr_t)(i + 1));
    for (int i = 0; i < 3; i++)
        pthread_join(w[i], NULL);
    atomic_store(&L.stop, 1);
    for (int i = 0; i < 2; i++)
        pthread_join(r[i], NULL);
    if (!(m[0].events > 0 && m[0].hash == m[1].hash && m[0].events == m[1].events))
        fprintf(stderr, "live mismatch: m[0]=(%zu, %#" PRIx64 ") m[1]=(%zu, %#" PRIx64 ")\n", m[0].events, m[0].hash,
                m[1].events, m[1].hash);
    CHECK(m[0].events > 0 && m[0].hash == m[1].hash && m[0].events == m[1].events);
    CHECK(differ(L.db, L.id, &m[0], "live") == 0);
    CHECK(tsdb_close(L.db) == 0);
    CHECK(tsdb_open(dir, &o, &L.db) == 0);
    static model again;
    model_init(&again);
    CHECK(read_all(L.db, NULL, &again, NULL) == 0 && again.hash == m[0].hash);
    CHECK(differ(L.db, L.id, &again, "live, after a restart") == 0);
    tsdb_close(L.db);
    printf("  live: 3 writers, %zu events with %zu rows; two readers and a later one saw the same, and it is what tsdb "
           "holds\n", m[0].events, m[0].rows);
}

/* ----------------------------------------------------------------- power */

/* Every operation once or more, each write with a value of its own. */
static void script(tsdb *db, const tsdb_sid *id, void (*after)(void *), void *ctx)
{
    int rc = 0;
    for (int i = 0; i <= 17 && rc == 0; i++) {
        float v = (float)(100 + i);
        switch (i) {
        case 0: rc = put(db, id[0], 0, 0, 10, v); break;
        case 1: rc = put2(db, id[0], id[1], 0, 5, 105, v); break;
        case 2: rc = put(db, id[0], 0, 8, 20, v); break;
        case 3: rc = replace(db, id[0], 0, 50, 150, 80, v); break;
        case 4: rc = tsdb_delete_range(db, id[1], 20000, 40000); break;
        case 5: rc = put(db, id[2], 1, 0, 100, v); break;
        case 6: rc = put(db, id[2], 1, 90, 95, v); break;
        case 7: rc = tsdb_set_retention(db, id[2], 40000 * DAY); break;
        case 8: rc = put(db, id[1], 0, 30, 35, v); break;
        case 9: rc = tsdb_drop_before(db, DAY); break;
        case 10: rc = put(db, id[1], 0, 0, 90, v); break;
        case 11: rc = put(db, id[0], 0, 3, 9, v); break;
        case 12: rc = tsdb_optimize(db); break;
        case 13: rc = put(db, id[2], 1, 50, 200, v); break;
        case 14: rc = tsdb_flush(db); break;
        case 15: rc = tsdb_delete_range(db, id[2], DAY, DAY + 10000); break;
        case 16: rc = tsdb_set_retention(db, id[2], 50000 * DAY); break;
        case 17: rc = put(db, id[0], 1, 0, 10, v); break;
        }
        if (rc == 0 && (i == 1 || i == 5 || i == 16)) /* here, not when the flusher gets to it: a run's steps are counted.
                                                         1: rows are there too, so nothing happens; 5 and 16: markers alone */
            rc = wal_seal_markers(tsdb_test_engine(db, 0));
        if (after)
            after(ctx);
    }
    CHECK(rc == 0);
}

/* What the consumer had when the power went: written outside the crashing tree after every operation. */
struct seen {
    tsdb_feed_cursor cur;
    uint64_t hash, events, sum;
};
struct consumer {
    tsdb_feed *f;
    model *m;
    int fd;
};
static void consume(void *ctx)
{
    struct consumer *c = ctx;
    tsdb_feed_event e;
    while (tsdb_feed_next(c->f, 0, &e) == 0) {
        if (e.kind == TSDB_FEED_END || !apply(c->m, &e))
            exit(4);
        struct seen s = {.hash = c->m->hash, .events = c->m->events};
        if (tsdb_feed_position(c->f, &s.cur, 1) != 1)
            exit(4);
        s.sum = xxh64(&s, offsetof(struct seen, sum), 0);
        if (pwrite(c->fd, &s, sizeof s, 0) != sizeof s)
            exit(4);
    }
}

enum { CH_SCRIPT, CH_CLEAN, CH_OPEN };

static int child(int mode, const char *dir, const char *ack)
{
    tsdb_options o = opts(0);
    tsdb *db;
    static model m;
    feed_test_free_hook(free_hook, NULL);
    if (tsdb_open(dir, &o, &db) != 0)
        return 2;
    tsdb_sid id[NSER];
    for (int i = 0; i < NSER; i++)
        if (tsdb_series_lookup(db, NAMES[i], &id[i]) != 0)
            return 2;
    if (mode == CH_SCRIPT) {
        model_init(&m);
        struct consumer c = {.m = &m, .fd = open(ack, O_RDWR | O_CREAT | O_TRUNC, 0644)};
        if (c.fd < 0 || tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &c.f) != 0)
            return 2;
        script(db, id, consume, &c);
        tsdb_feed_close(c.f);
    } else if (mode == CH_CLEAN) {
        for (int i = 0; i < 4; i++)
            if (put2(db, id[0], id[1], i & 1, 0, 80, (float)(200 + i)) != 0 || tsdb_flush(db) != 0 ||
                put(db, id[2], 0, 0, 10, (float)(300 + i)) != 0 || tsdb_flush(db) != 0)
                return 3;
        __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED); /* the free-space rule: all but the newest segment go */
        tsdb_feed_info fi = {0};
        for (int i = 0; i < 2000 && (tsdb_feed_info_get(db, 0, &fi) != 0 || fi.retained_segments > 1); i++) {
            eng *g = feed_volume_ref(db, 0);
            feed_cleaner_wake(g);
            feed_volume_unref(&g);
            usleep(1000);
        }
        if (fi.retained_segments != 1)
            return 3;
    }
    return failures ? 3 : tsdb_close(db) == 0 ? 0 : 3;
}

/* undo >= 0: every unsynced directory operation is kept but that one, and their number goes to `count` */
static int run_child(const char *mode, const char *dir, const char *ack, int warmup, int seed, int undo, const char *count)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (undo >= 0) {
            snprintf(w, sizeof w, "%d", undo);
            setenv("CRASHFS_UNDO_ONE", w, 1);
            setenv("CRASHFS_UNDO_COUNT", count, 1);
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_feed", mode, dir, ack, mutant_name ? mutant_name : "-", (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* Every link on disk must be named by a marker of a segment on disk: else nothing would ever remove it. */
static int stray_links(const char *dir)
{
    char named[512][128];
    size_t nn = 0;
    int stray = 0;
    DIR *d = opendir(dir);
    for (struct dirent *e; d && (e = readdir(d));) {
        const bool fw = fwal_file_name(e->d_name);
        if (!fw && !wal_file_name(e->d_name))
            continue;
        char p[2 * PATH_MAX];
        snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
        FILE *f = fopen(p, "rb");
        static uint8_t b[1 << 20];
        size_t n = f ? fread(b, 1, sizeof b, f) : 0, pos = 0, len;
        if (f)
            fclose(f);
        wal_rec r;
        for (uint64_t q = strtoull(e->d_name + (fw ? 5 : 4), NULL, 16); (len = wal_record(b + pos, n - pos, q, pos, &r));
             pos += len) {
            mk m;
            size_t at = 0;
            mk_file mf;
            if (r.kind != WAL_KIND_MARKER || r.mtype != MK_COMMIT || mk_decode(r.payload, r.n, &m) != 0)
                continue;
            while (mk_file_next(&m.u.commit, &at, &mf) && nn < 512)
                snprintf(named[nn++], 128, "%.*s", (int)mf.name_len, mf.name);
        }
    }
    if (d)
        rewinddir(d);
    for (struct dirent *e; d && (e = readdir(d));) {
        bool ok = !feed_link_file(e->d_name, NULL, NULL);
        for (size_t i = 0; !ok && i < nn; i++)
            ok = strcmp(named[i], e->d_name) == 0;
        if (!ok && stray++ == 0)
            fprintf(stderr, "a link that no marker names: %s\n", e->d_name);
    }
    if (d)
        closedir(d);
    return stray;
}

/* Every value of the script is written once: a commit logged twice shows its value in two groups. */
static int twice(tsdb *db)
{
    tsdb_feed *f;
    tsdb_feed_event e;
    uint64_t group[512] = {0};
    int bad = 0;
    if (tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) != 0)
        return 1;
    uint64_t del_group[2] = {0};
    int dels = 0;
    while (tsdb_feed_next(f, 0, &e) == 0 && e.kind != TSDB_FEED_END) {
        if (e.kind == TSDB_FEED_ROWS && e.origin != TSDB_FEED_ORIGIN_WAL) {
            size_t v = (size_t)((const float *)e.values.values)[0] % 512;
            bad += group[v] && group[v] != e.group_last;
            group[v] = e.group_last;
        }
        if (e.kind == TSDB_FEED_DELETE && e.origin == TSDB_FEED_ORIGIN_DELETE && dels < 2) {
            bad += dels == 1 && e.series == del_group[0] && e.start == (int64_t)del_group[1];
            del_group[0] = e.series;
            del_group[1] = (uint64_t)e.start;
            dels++;
        }
    }
    tsdb_feed_close(f);
    return bad;
}

/* The state after a loss: 0 when everything holds. */
static int judge(const char *dir, const char *ack, bool clean, char *why, size_t cap)
{
    tsdb_options o = opts(0);
    tsdb *db;
    static model m, upto;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) {
        snprintf(why, cap, "OPEN FAILED (%s)", tsdb_strerror(rc));
        return 1;
    }
    tsdb_sid id[NSER];
    for (int i = 0; i < NSER; i++)
        tsdb_series_lookup(db, NAMES[i], &id[i]);
    model_init(&m);
    int64_t limit = 0;
    *why = 0;
    if ((rc = read_all(db, NULL, &m, NULL)) != 0)
        snprintf(why, cap, "FEED UNREADABLE (%s)", tsdb_strerror(rc));
    else if (!clean && differ(db, id, &m, "after the loss") != 0) /* a trimmed feed has not everything */
        snprintf(why, cap, "FEED DIFFERS");
    else if (!clean && (tsdb_get_retention(db, id[2], &limit) != 0 || limit != m.limit))
        snprintf(why, cap, "LIMIT DIFFERS (%" PRId64 " in tsdb, %" PRId64 " in the feed)", limit, m.limit);
    else if (!clean && twice(db))
        snprintf(why, cap, "COMMIT TWICE");
    struct seen s;
    int fd = open(ack, O_RDONLY);
    if (!*why && !clean && fd >= 0 && pread(fd, &s, sizeof s, 0) == sizeof s &&
        s.sum == xxh64(&s, offsetof(struct seen, sum), 0)) {
        /* the events the consumer had, again from the beginning; then its position is good */
        tsdb_feed *f;
        tsdb_feed_event e;
        model_init(&upto);
        tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f);
        while (upto.events < s.events && tsdb_feed_next(f, 0, &e) == 0 && e.kind != TSDB_FEED_END && apply(&upto, &e))
            ;
        tsdb_feed_close(f);
        if (upto.events != s.events || upto.hash != s.hash)
            snprintf(why, cap, "DELIVERED AND LOST (%" PRIu64 " events)", s.events);
        else if ((rc = read_all(db, &s.cur, &upto, NULL)) != 0 || upto.hash != m.hash)
            snprintf(why, cap, "POSITION REFUSED (%s)", tsdb_strerror(rc));
    }
    if (fd >= 0)
        close(fd);
    CHECK(tsdb_close(db) == 0);
    if (!*why && stray_links(dir))
        snprintf(why, cap, "STRAY LINK");
    return *why != 0;
}

/* What the next open may have to do again: 1: a segment not sealed yet (wal_) holds a DROP marker, 2: a RETENTION one. */
static int redo_left(const char *dir)
{
    int left = 0;
    DIR *d = opendir(dir);
    for (struct dirent *e; d && (e = readdir(d));) {
        if (!wal_file_name(e->d_name))
            continue;
        char p[2 * PATH_MAX];
        snprintf(p, sizeof p, "%s/%s", dir, e->d_name);
        FILE *f = fopen(p, "rb");
        static uint8_t b[1 << 20];
        size_t n = f ? fread(b, 1, sizeof b, f) : 0, pos = 0, len;
        if (f)
            fclose(f);
        wal_rec r;
        for (uint64_t q = strtoull(e->d_name + 4, NULL, 16); (len = wal_record(b + pos, n - pos, q, pos, &r)); pos += len)
            if (r.kind == WAL_KIND_MARKER)
                left |= r.mtype == MK_DROP ? 1 : r.mtype == MK_RETENTION ? 2 : 0;
    }
    if (d)
        closedir(d);
    return left;
}

/* Power lost at every step of the open of `img` (the tree a first loss left), one copy of it per step, until an open got
 * through. The second losses of the sweep below are one drawn step per case: of 2800 cases one hit the steps between the
 * sealing of a segment and the end of the drop it asks for (mutant sealfirst), and none in a build with other timing. */
static int sweep_reopen(const char *img, const char *work, const char *ack, int w)
{
    char why[256];
    for (int s = 1; s < 1000; s++) {
        sh("rm -rf '%s'%s", work, "");
        sh("cp -a '%s' '%s'", img, work);
        int st = run_child("--child-open", work, ack, s, 1, -1, NULL);
        if (st != 99 && st != 0)
            snprintf(why, sizeof why, "the child exited with %d", st);
        else if (!judge(work, ack, false, why, sizeof why)) {
            if (st == 0)
                return 0;
            continue;
        }
        printf("  power lost before operation %d and again before operation %d of the next open: %s\n", w, s, why);
        return 1;
    }
    printf("  an open of more than 1000 steps after a loss before operation %d\n", w);
    return 1;
}

/* One worker of the sweep: every step w with w % n == k. Exit 0, or 1 with its lines printed. */
static int sweep_worker(bool clean, int k, int n, int seeds, int last)
{
    failures = 0; /* do not inherit failures from earlier test cases across fork() */
    char src[PATH_MAX], work[PATH_MAX], ack[PATH_MAX + 8], count[PATH_MAX + 8], why[256];
    snprintf(src, sizeof src, "%s/power-src", S);
    snprintf(work, sizeof work, "%s/power-%d", S, k);
    snprintf(ack, sizeof ack, "%s/power-ack-%d", S, k);
    snprintf(count, sizeof count, "%s/power-undo-%d", S, k);
    int bad = 0, reopened[2] = {0};
    char img[PATH_MAX + 8];
    snprintf(img, sizeof img, "%s/power-img-%d", S, k);
    const char *at = getenv("TSDB_FEED_AT"); /* "STEP SEED": that case alone, its tree kept after each stage */
    int aw = 0, as = 0;
    if (at && sscanf(at, "%d %d", &aw, &as) != 2)
        return 1;
    for (int w = k; w <= last && bad < 2; w += n)
        /* first what survives of the unsynced directory operations is drawn; then each of them is the one lost */
        for (int seed = 0, nundo = 1; seed < seeds + nundo && bad < 2; seed++) {
            const int undo = seed - seeds;
            if (at && (w != aw || seed != as))
                continue;
            sh("rm -rf '%s'%s", work, "");
            sh("cp -a '%s' '%s'", src, work);
            unlink(ack);
            int st = run_child(clean ? "--child-clean" : "--child-script", work, ack, w, seed, undo, count), st2 = 0;
            FILE *cf = undo == 0 ? fopen(count, "r") : NULL;
            if (cf && fscanf(cf, "%d", &nundo) != 1)
                nundo = 1;
            if (cf)
                fclose(cf);
            if (at)
                sh("cp -a '%s' '%s-loss1'", work, S);
            if (seed > 0 && undo < 0) /* and again while the next open puts things right */
                st2 = run_child("--child-open", work, ack, (w * 7 + seed) % 90, seed, -1, NULL);
            if (at)
                sh("cp -a '%s' '%s-loss2'", work, S);
            if ((st != 99 && st != 0) || (st2 != 99 && st2 != 0)) {
                printf("  power lost before operation %d (seed %d): the child exited with %d, %d\n", w, seed, st, st2);
                bad++;
                continue;
            }
            /* the first two states of each kind: the later ones have it done, up to the segment's sealing */
            const int redo = !clean && !at && seed == 0 ? redo_left(work) : 0;
            const bool again = (redo & 1 && reopened[0] < 2) || (redo & 2 && reopened[1] < 2);
            if (again) {
                sh("rm -rf '%s'%s", img, "");
                sh("cp -a '%s' '%s'", work, img);
            }
            if (judge(work, ack, clean, why, sizeof why)) {
                printf("  power lost before operation %d (seed %d): %s\n", w, seed, why);
                bad++;
            } else if (again) {
                reopened[0] += redo & 1;
                reopened[1] += redo >> 1;
                bad += sweep_reopen(img, work, ack, w);
            }
        }
    sh("rm -rf '%s' '%s'", work, img);
    fflush(stdout);
    return bad || failures ? 1 : 0;
}

static void test_power(bool clean, int seeds)
{
    char src[PATH_MAX], work[PATH_MAX], ack[PATH_MAX + 8];
    snprintf(src, sizeof src, "%s/power-src", S);
    snprintf(work, sizeof work, "%s/power-probe", S);
    snprintf(ack, sizeof ack, "%s/power-ack", S);
    tsdb_sid id[NSER];
    tsdb *db = make(src, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 3, 99) == 0);
    CHECK(tsdb_close(db) == 0);
    /* how many operations a run has: threads interleave, so a few more are tried */
    int lo = 0, hi = 16;
    for (;; hi *= 2) {
        sh("rm -rf '%s'%s", work, "");
        sh("cp -a '%s' '%s'", src, work);
        if (run_child(clean ? "--child-clean" : "--child-script", work, ack, hi, 0, -1, NULL) != 99 || hi > 100000)
            break;
        lo = hi;
    }
    while (hi - lo > 1) {
        int mid = (lo + hi) / 2;
        sh("rm -rf '%s'%s", work, "");
        sh("cp -a '%s' '%s'", src, work);
        if (run_child(clean ? "--child-clean" : "--child-script", work, ack, mid, 0, -1, NULL) == 99)
            lo = mid;
        else
            hi = mid;
    }
    CHECK(hi > (clean ? 60 : 150) && hi < 100000);
    sh("rm -rf '%s'%s", work, "");
    long cpus = sysconf(_SC_NPROCESSORS_ONLN);
    int n = getenv("TSDB_FEED_JOBS") ? atoi(getenv("TSDB_FEED_JOBS")) : cpus > 16 ? 8 : cpus > 3 ? (int)cpus / 2 : 1;
    n = n < 1 ? 1 : n;
    pid_t pid[64];
    n = n > 64 ? 64 : n;
    fflush(NULL);
    for (int k = 0; k < n; k++)
        if ((pid[k] = fork()) == 0)
            _exit(sweep_worker(clean, k, n, seeds, hi + 3));
    int bad = 0;
    for (int k = 0; k < n; k++) {
        int st = -1;
        bad += pid[k] < 0 || waitpid(pid[k], &st, 0) != pid[k] || !WIFEXITED(st) || WEXITSTATUS(st) != 0;
    }
    failures += bad;
    printf("  power, %s: lost at each of %d steps, %d draws and each unsynced name: %s\n", clean ? "the cleaner" : "every operation", hi + 4,
           seeds, bad ? "FAILED" : clean ? "no link without its marker, the rest readable" : "the feed is what tsdb holds");
}

/* --------------------------------------------------------------- upgrade */

static void test_upgrade(void)
{
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/upgrade", S);
    tsdb_sid id[NSER];
    tsdb *db = make(dir, id, NULL, 0);
    CHECK(put(db, id[0], 0, 0, 10, 1) == 0 && tsdb_flush(db) == 0 && put(db, id[0], 0, 0, 10, 2) == 0);
    tsdb_feed_info before, after;
    tsdb_feed_cursor c;
    static model m;
    model_init(&m);
    CHECK(read_all(db, NULL, &m, &c) == 0 && m.events == 2);
    CHECK(tsdb_feed_info_get(db, 0, &before) == 0 && tsdb_close(db) == 0);
    sh("sed -i 's/,feedlog//' '%s/META' && grep -q '^requires=feed$' '%s/META'", dir, dir);
    tsdb_options o = opts(0);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    sh("grep -q '^requires=feed,feedlog$' '%s/META'%s", dir, "");
    CHECK(tsdb_feed_info_get(db, 0, &after) == 0 && after.on && after.feed_id != before.feed_id &&
          after.floor_event >= c.event);
    CHECK(read_all(db, &c, &m, NULL) == TSDB_ERR_FEED_RESET);
    model_init(&m);
    CHECK(put(db, id[0], 0, 0, 200, 3) == 0 && read_all(db, NULL, &m, NULL) == 0 && m.events == 1 && m.rows == 200);
    CHECK(tsdb_close(db) == 0);
    CHECK(tsdb_open(dir, &o, &db) == 0 && tsdb_feed_info_get(db, 0, &before) == 0 && before.feed_id == after.feed_id);
    tsdb_close(db);
    printf("  upgrade: a feed of 0.13.0 begins anew, once\n");
}

/* ------------------------------------------------------------- security */

static void make_wal_hdr(uint8_t h[WAL_HDR], uint32_t word, uint64_t seq, uint64_t off)
{
    memset(h, 0, WAL_HDR);
    uint64_t hash = 0x123456789abcdef0ull;
    store32(h, word);
    memcpy(h + 8, &hash, 8);
    uint8_t t[12];
    store32(t, word);
    memcpy(t + 4, &hash, 8);
    store32(h + 4, (uint32_t)xxh64(t, sizeof t, seq * 0x9e3779b97f4a7c15ull ^ off));
}

/* Regression tests for pre-0.14.0 boundary fixes: tsdb_feed_open validation order/caps,
 * rec_next oversized-header fstat guard, and seg_links corrupt/oversized fwal preservation. */
static void test_security_bounds(void)
{
    char dir[PATH_MAX], vdir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/sec-open", S);
    snprintf(vdir, sizeof vdir, "%s/sec-open-v1", S);
    tsdb_sid id[NSER], far = 0;
    tsdb_options o = opts(0);
    tsdb *db = with_volume(dir, vdir, &o, id, &far);
    tsdb_feed *f = NULL;
    tsdb_feed_cursor c3[3] = {
        {.feed_id = 1, .volume = 0},
        {.feed_id = 1, .volume = 1},
        {.feed_id = 1, .volume = 2},
    };
    uint32_t v0 = 0, vbad = 99;
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.cursors = c3, .ncursors = 3}, &f) == TSDB_ERR_INVALID);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &v0, .nvolumes = 1, .cursors = c3, .ncursors = 2}, &f) ==
          TSDB_ERR_INVALID);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &vbad, .nvolumes = 1, .cursors = c3, .ncursors = 1}, &f) ==
          TSDB_ERR_INVALID);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &vbad, .nvolumes = 1,
                                               .cursors = &(tsdb_feed_cursor){.feed_id = 1, .volume = vbad},
                                               .ncursors = 1}, &f) == TSDB_ERR_NOTFOUND);
    CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.volumes = &vbad, .nvolumes = 1}, &f) == TSDB_ERR_NOTFOUND);
    CHECK(tsdb_close(db) == 0);

    /* rec_next: valid-header-check oversized WAL_KIND_ROWS (kind=0) and unknown kind (kind=9) past EOF must not realloc */
    for (int km = 0; km < 2; km++) {
        snprintf(dir, sizeof dir, "%s/sec-rec-%d", S, km);
        db = make(dir, id, NULL, 0);
        CHECK(put(db, id[0], 0, 0, 5, 1) == 0 && tsdb_flush(db) == 0);
        eng *g = feed_volume_ref(db, 0);
        uint64_t seq0 = 0;
        pthread_mutex_lock(&g->feed_lock);
        CHECK(g->nfidx == 1);
        if (g->nfidx >= 1)
            seq0 = g->fidx[0].seq;
        pthread_mutex_unlock(&g->feed_lock);
        char name[64], seg[PATH_MAX + 64];
        fwal_name(name, sizeof name, seq0);
        snprintf(seg, sizeof seg, "%s/%s", dir, name);
        int fd = open(seg, O_WRONLY | O_APPEND);
        CHECK(fd >= 0);
        if (fd >= 0) {
            struct stat st;
            CHECK(fstat(fd, &st) == 0);
            uint8_t bad_hdr[WAL_HDR];
            uint32_t kind = km == 0 ? (uint32_t)WAL_KIND_ROWS : 9u;
            make_wal_hdr(bad_hdr, (kind << 28) | 0x0fffffffu, seq0, (uint64_t)st.st_size);
            CHECK(write(fd, bad_hdr, sizeof bad_hdr) == (ssize_t)sizeof bad_hdr);
            close(fd);
        }
        tsdb_feed_event e;
        atomic_store_explicit(&feedread_test_max_cap, 0, memory_order_relaxed);
        CHECK(tsdb_feed_open(db, &(tsdb_feed_opts){.flags = TSDB_FEED_FROM_OLDEST}, &f) == 0);
        CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_ROWS && e.n == 5);
        CHECK(tsdb_feed_next(f, 0, &e) == TSDB_ERR_STOPPED);
        CHECK(put(db, id[0], 0, 10, 15, 2) == 0);
        CHECK(tsdb_feed_next(f, 0, &e) == 0 && e.kind == TSDB_FEED_END && e.status == TSDB_ERR_CORRUPT);
        size_t mc = atomic_load_explicit(&feedread_test_max_cap, memory_order_relaxed);
        CHECK(mc > 0 && mc <= (1u << 20));
        tsdb_feed_close(f);
        feed_volume_unref(&g);
        CHECK(tsdb_close(db) == 0);
    }
    eng *g = NULL;
    uint64_t seq0 = 0;
    char name[64], seg[PATH_MAX + 64];
    int fd = -1;

    /* seg_links: zeroed header (mode 0, max_bytes) and oversized WAL_KIND_ROWS header (mode 1, full_disk)
     * must fail with CORRUPT without allocating gigabytes or unlinking the segment / its hard link. */
    lifetime_s = 0;
    for (int mode = 0; mode < 2; mode++) {
        snprintf(dir, sizeof dir, "%s/sec-clean-%d", S, mode);
        feed_link_scan_ms = 10;
        db = make(dir, id, NULL, 0);
        CHECK(put(db, id[0], 0, 0, 200, 1) == 0 && put(db, id[1], 0, 0, 1, 1) == 0 && tsdb_flush(db) == 0);
        CHECK(tsdb_optimize(db) == 0);
        CHECK(put(db, id[1], 0, 5, 6, 2) == 0 && tsdb_flush(db) == 0);
        CHECK(files_named(dir, is_fwal, INT64_MAX) == 2 && links_on_disk(dir) == 1);
        g = feed_volume_ref(db, 0);
        bool known = false;
        for (int i = 0; i < 200; i++) {
            wake_cleaner(db, 0);
            pthread_mutex_lock(&g->feed_lock);
            known = g->nfidx == 2 && g->fidx[0].known;
            seq0 = g->nfidx >= 1 ? g->fidx[0].seq : 0;
            pthread_mutex_unlock(&g->feed_lock);
            if (known)
                break;
            usleep(10000);
        }
        CHECK(known);
        fwal_name(name, sizeof name, seq0);
        snprintf(seg, sizeof seg, "%s/%s", dir, name);
        fd = open(seg, O_WRONLY);
        CHECK(fd >= 0);
        if (fd >= 0) {
            uint8_t bad_hdr[WAL_HDR];
            if (mode == 0)
                memset(bad_hdr, 0, sizeof bad_hdr);
            else
                make_wal_hdr(bad_hdr, ((uint32_t)WAL_KIND_ROWS << 28) | 0x0fffffffu, seq0, 0);
            CHECK(pwrite(fd, bad_hdr, sizeof bad_hdr, 0) == (ssize_t)sizeof bad_hdr);
            close(fd);
        }
        if (mode == 0) {
            pthread_mutex_lock(&g->feed_lock);
            g->feed.max_bytes = 1;
            pthread_mutex_unlock(&g->feed_lock);
        } else {
            __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED);
        }
        for (int i = 0; i < 20; i++) {
            wake_cleaner(db, 0);
            usleep(10000);
        }
        __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
        CHECK(files_named(dir, is_fwal, INT64_MAX) == 2);
        CHECK(links_on_disk(dir) == 1);
        feed_volume_unref(&g);
        CHECK(tsdb_close(db) == 0);
    }
    feed_link_scan_ms = 60000;
    lifetime_s = 480;
    printf("  security: feed_open bounds, oversized WAL header, corrupt seg_links preserved\n");
}

/* ---------------------------------------------------- F5: NFS followers (FEEDPOS) */

typedef struct fstate {
    uint64_t last, hash;
    size_t events, rows;
} fstate;

static bool fstate_apply(fstate *m, const tsdb_feed_event *e)
{
    if (e->event <= m->last || e->group_last < e->event)
        return false;
    m->last = e->event;
    m->events++;
    m->hash = m->hash * 0x100000001b3ull ^ ev_hash(e);
    if (e->kind == TSDB_FEED_ROWS)
        m->rows += e->n;
    return true;
}

static void test_follower(void)
{
    char dir[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/follower", S);
    CHECK(mkdir(dir, 0755) == 0);

    tsdb_options wo;
    tsdb_options_init(&wo);
    wo.fsync = 0;
    wo.wal_max_batch_rows = 16;
    wo.merge_threads = 0;
    tsdb *wdb = NULL;
    CHECK(tsdb_open(dir, &wo, &wdb) == 0);
    tsdb_feed_options fo = {.retention_s = 3600, .max_bytes = 64 << 20};
    CHECK(tsdb_feed_enable(wdb, &fo) == 0);

    tsdb_sid s0 = TSDB_SID_NONE, s1 = TSDB_SID_NONE;
    CHECK(tsdb_series_create_ex(wdb, "s0", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s0) == 0);

    /* Open follower BEFORE writes and BEFORE s1 exists. */
    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.follow = 1;
    ro.refresh_ms = 20;
    tsdb *fdb = NULL;
    CHECK(tsdb_open(dir, &ro, &fdb) == 0);

    tsdb_feed *wf = NULL, *ff = NULL;
    tsdb_feed_opts fopts = {.flags = TSDB_FEED_FROM_OLDEST};
    CHECK(tsdb_feed_open(wdb, &fopts, &wf) == 0);
    CHECK(tsdb_feed_open(fdb, &fopts, &ff) == 0);

    /* 1. Active WAL writes gated by async cleaner FEEDPOS: write ts1 at 10 ms cadence, wait for follower to see 4 rows,
     * then freeze FEEDPOS at 60 s, write ts2, and verify follower stays at 4 rows until unfrozen. */
    int saved_ms = atomic_load(&feed_pos_write_ms);
    atomic_store(&feed_pos_write_ms, 10);
    int64_t ts1[4] = {0, 1000, 2000, 3000};
    float v1[4] = {1.0f, 2.0f, 3.0f, 4.0f};
    CHECK(tsdb_insert_series(wdb, s0, ts1, v1, 4) == 0);

    fstate wm = {0}, fm = {0};
    tsdb_feed_event ev;
    for (int i = 0; i < 40 && fm.rows < 4; i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
    }
    CHECK(fm.rows == 4);

    /* Freeze FEEDPOS updates and write ts2: must stay gated behind FEEDPOS at 4 rows. */
    atomic_store(&feed_pos_write_ms, 60000);
    int64_t ts2[4] = {4000, 5000, 6000, 7000};
    float v2[4] = {5.0f, 6.0f, 7.0f, 8.0f};
    CHECK(tsdb_insert_series(wdb, s0, ts2, v2, 4) == 0);
    usleep(30000);
    while (tsdb_feed_next(ff, 0, &ev) == 0) {
        CHECK(ev.kind != TSDB_FEED_END);
        CHECK(fstate_apply(&fm, &ev));
    }
    CHECK(fm.rows == 4);

    /* 1b. Cursor slightly ahead of FEEDPOS (consumer failing over from writer to follower) waits, never false FEED_RESET. */
    while (tsdb_feed_next(wf, 0, &ev) == 0) {
        CHECK(ev.kind != TSDB_FEED_END);
        CHECK(fstate_apply(&wm, &ev));
    }
    CHECK(wm.rows == 8);
    tsdb_feed_cursor ahead_cur;
    CHECK(tsdb_feed_position(wf, &ahead_cur, 1) == 1 && ahead_cur.event > 0);
    tsdb_feed_opts aopts = {.cursors = &ahead_cur, .ncursors = 1};
    tsdb_feed *af = NULL;
    CHECK(tsdb_feed_open(fdb, &aopts, &af) == 0);
    CHECK(tsdb_feed_next(af, 0, &ev) == TSDB_ERR_STOPPED); /* waits for FEEDPOS, no FEED_RESET */

    /* Restore 10 ms cadence and wake cleaner -> async cleaner flushes FEEDPOS without manual feed_pos_flush! */
    atomic_store(&feed_pos_write_ms, 10);
    eng *wg = feed_volume_ref(wdb, 0);
    CHECK(wg != NULL);
    feed_cleaner_wake(wg);
    feed_volume_unref(&wg);

    for (int i = 0; i < 40 && fm.rows < 8; i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
    }
    CHECK(fm.rows == 8);

    /* 1c. Create 80 NEW series (> initial hcap=64 in rows_begin) and insert a SINGLE multi-series WAL batch spanning
     * all 80 series WITHOUT tsdb_flush: verifies pre-scan SERIES reload (no hash-table infinite loop, no false CORRUPT)
     * and verifies ahead cursor af resumes cleanly! */
    tsdb_sid many_s[80];
    int64_t many_ts[80];
    float many_v[80];
    for (int i = 0; i < 80; i++) {
        char sname[32];
        snprintf(sname, sizeof sname, "s_unflushed_%02d", i);
        CHECK(tsdb_series_create_ex(wdb, sname, TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &many_s[i]) == 0);
        many_ts[i] = 8000 + (int64_t)i * 1000;
        many_v[i] = 40.0f + (float)i;
    }
    CHECK(tsdb_insert(wdb, many_s, many_ts, many_v, 80) == 0);
    while (tsdb_feed_next(wf, 0, &ev) == 0) {
        CHECK(ev.kind != TSDB_FEED_END);
        CHECK(fstate_apply(&wm, &ev));
    }
    size_t ahead_rows = 0;
    for (int i = 0; i < 50 && (fm.rows < wm.rows || ahead_rows < 80); i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
        while (tsdb_feed_next(af, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            if (ev.kind == TSDB_FEED_ROWS)
                ahead_rows += ev.n;
        }
    }
    CHECK(fm.rows == wm.rows && fm.hash == wm.hash && ahead_rows == 80);
    tsdb_feed_close(af);

    /* 2. Flush (seals fwal_), create NEW series s1 after follower opened, bulk insert, delete, replace, retention. */
    CHECK(tsdb_flush(wdb) == 0);
    /* 2b. Simulate stale NFS EOF on the sealed first segment (feedread_test_short_eof): follower must reopen the
     * segment by name and deliver its full tail rather than skipping records or reporting CORRUPT. */
    {
        eng *wg2 = feed_volume_ref(wdb, 0);
        pthread_mutex_lock(&wg2->buf_lock);
        uint64_t sealed_seq = wg2->wal_seq > 1 ? wg2->wal_seq - 1 : 1;
        pthread_mutex_unlock(&wg2->buf_lock);
        feed_volume_unref(&wg2);
        int64_t next_ts[2] = {DAY - 2000, DAY - 1000};
        float next_v[2] = {7.0f, 8.0f};
        CHECK(tsdb_insert_series(wdb, s0, next_ts, next_v, 2) == 0);
        CHECK(tsdb_flush(wdb) == 0);
        atomic_store(&feedread_test_short_eof, sealed_seq);
        tsdb_feed *sf = NULL;
        CHECK(tsdb_feed_open(fdb, &fopts, &sf) == 0);
        fstate sm = {0};
        for (int i = 0; i < 50 && sm.rows < 90; i++) {
            while (tsdb_feed_next(sf, 20, &ev) == 0) {
                CHECK(ev.kind != TSDB_FEED_END);
                CHECK(fstate_apply(&sm, &ev));
            }
        }
        atomic_store(&feedread_test_short_eof, 0);
        CHECK(sm.rows == 90); /* 4 (ts1) + 4 (ts2) + 80 (many_s) + 2 (next_ts): no tail skipped! */
        tsdb_feed_close(sf);
    }
    CHECK(tsdb_series_create_ex(wdb, "s1", TSDB_FLOAT32, NULL, TSDB_SERIES_UNIQUE_TS, &s1) == 0);
    int64_t bts[32];
    float bv[32];
    for (int i = 0; i < 32; i++) {
        bts[i] = DAY + (int64_t)i * 1000;
        bv[i] = (float)(100 + i);
    }
    CHECK(tsdb_insert_series(wdb, s1, bts, bv, 32) == 0);
    CHECK(tsdb_delete_range(wdb, s1, DAY + 5000, DAY + 10000) == 0);
    int64_t rts[2] = {DAY + 6000, DAY + 7000};
    float rv[2] = {999.0f, 1000.0f};
    tsdb_values rvals = {TSDB_FLOAT32, rv, NULL};
    CHECK(tsdb_replace_range(wdb, s1, DAY + 5000, DAY + 10000, rts, &rvals, 2) == 0);
    CHECK(tsdb_set_retention(wdb, s0, 7 * DAY) == 0);
    CHECK(tsdb_flush(wdb) == 0);
    atomic_store(&feed_pos_write_ms, saved_ms);

    /* Drain both writer and follower feeds and assert identical event hash, count, and final position! */
    while (tsdb_feed_next(wf, 0, &ev) == 0) {
        CHECK(ev.kind != TSDB_FEED_END);
        CHECK(fstate_apply(&wm, &ev));
    }
    for (int i = 0; i < 50 && fm.last < wm.last; i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
    }
    if (!(fm.events == wm.events && fm.rows == wm.rows && fm.last == wm.last && fm.hash == wm.hash))
        fprintf(stderr, "  follower mismatch: f=(ev=%zu rows=%zu last=%" PRIu64 " hash=%016" PRIx64 ") w=(ev=%zu rows=%zu last=%" PRIu64 " hash=%016" PRIx64 ")\n",
                fm.events, fm.rows, fm.last, fm.hash, wm.events, wm.rows, wm.last, wm.hash);
    CHECK(fm.events == wm.events && fm.rows == wm.rows && fm.last == wm.last && fm.hash == wm.hash);
    tsdb_feed_close(wf);

    /* 3. Park caught-up follower ff at the end of a sealed segment, let cleaner remove that segment (floor == fm.last),
     * then write into the next segment: ff MUST keep delivering without false FEED_GONE, while an older cursor
     * strictly below the floor gets FEED_GONE! */
    tsdb_feed_cursor old_cur = {.feed_id = 0, .event = 1, .check = 0, .volume = 0};
    tsdb_feed_info fi;
    CHECK(tsdb_feed_info_get(wdb, 0, &fi) == 0 && fi.on);
    old_cur.feed_id = fi.feed_id;
    /* Write a batch, flush so ff catches up to the end of that sealed segment, then remove it via cleaner. */
    int64_t ts3[4] = {2 * DAY, 2 * DAY + 1000, 2 * DAY + 2000, 2 * DAY + 3000};
    CHECK(tsdb_insert_series(wdb, s0, ts3, v1, 4) == 0);
    CHECK(tsdb_flush(wdb) == 0);
    size_t want_rows_before_evict = fm.rows + 4;
    for (int i = 0; i < 50 && fm.rows < want_rows_before_evict; i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
    }
    CHECK(fm.rows == want_rows_before_evict);
    /* Write one more segment so the segment ff is parked on is not the newest, then shrink max_bytes so cleaner
     * removes everything up to and including ff's parked segment (floor == fm.last). Wait: keep the new segment unread
     * by ff? Wait: cleaner keeps newest fwal_, so ff parked at the end of segment K, write & flush segment K+1
     * without draining ff? No: cleaner sets floor to K.last == fm.last and unlinks K! Then ff advances to K+1! */
    int64_t ts4[4] = {2 * DAY + 4000, 2 * DAY + 5000, 2 * DAY + 6000, 2 * DAY + 7000};
    CHECK(tsdb_insert_series(wdb, s0, ts4, v2, 4) == 0);
    CHECK(tsdb_flush(wdb) == 0);
    wg = feed_volume_ref(wdb, 0);
    pthread_mutex_lock(&wg->feed_lock);
    wg->feed.max_bytes = 1;
    pthread_mutex_unlock(&wg->feed_lock);
    feed_cleaner_wake(wg);
    bool advanced = false;
    for (int i = 0; i < 100; i++) {
        pthread_mutex_lock(&wg->feed_lock);
        advanced = wg->feed_floor_event == fm.last;
        pthread_mutex_unlock(&wg->feed_lock);
        if (advanced)
            break;
        feed_cleaner_wake(wg);
        usleep(10000);
    }
    feed_volume_unref(&wg);
    CHECK(advanced);
    /* ff's parked segment was unlinked (floor == fm.last), and ts4 is in the next segment -> ff MUST deliver ts4! */
    for (int i = 0; i < 50 && fm.rows < want_rows_before_evict + 4; i++) {
        while (tsdb_feed_next(ff, 20, &ev) == 0) {
            CHECK(ev.kind != TSDB_FEED_END);
            CHECK(fstate_apply(&fm, &ev));
        }
    }
    CHECK(fm.rows == want_rows_before_evict + 4);
    tsdb_feed_close(ff);

    tsdb_feed_opts gopts = {.cursors = &old_cur, .ncursors = 1};
    tsdb_feed *gf = NULL;
    CHECK(tsdb_feed_open(fdb, &gopts, &gf) == 0);
    CHECK(tsdb_feed_next(gf, 100, &ev) == 0 && ev.kind == TSDB_FEED_END && ev.status == TSDB_ERR_FEED_GONE);
    tsdb_feed_close(gf);

    /* 4. Offline read-only handle (follow = 0) after writer closes cleanly: reads normally, and cursor past end resets. */
    CHECK(tsdb_close(fdb) == 0);
    CHECK(tsdb_close(wdb) == 0);
    ro.follow = 0;
    CHECK(tsdb_open(dir, &ro, &fdb) == 0);
    CHECK(tsdb_feed_open(fdb, &fopts, &ff) == 0);
    size_t ro_ev = 0;
    while (tsdb_feed_next(ff, 0, &ev) == 0) {
        CHECK(ev.kind != TSDB_FEED_END);
        ro_ev++;
    }
    CHECK(ro_ev > 0);
    tsdb_feed_close(ff);
    tsdb_feed_cursor past_cur = {.feed_id = fi.feed_id, .event = fm.last + 1000, .check = 0, .volume = 0};
    tsdb_feed_opts popts = {.cursors = &past_cur, .ncursors = 1};
    CHECK(tsdb_feed_open(fdb, &popts, &ff) == 0);
    CHECK(tsdb_feed_next(ff, 0, &ev) == 0 && ev.kind == TSDB_FEED_END && ev.status == TSDB_ERR_FEED_RESET);
    tsdb_feed_close(ff);
    CHECK(tsdb_close(fdb) == 0);

    atomic_store(&feed_pos_write_ms, saved_ms);
    printf("  follower: FEEDPOS gating, ahead cursor, unflushed series reload, live parity, FEED_GONE, offline RO\n");
}

/* ------------------------------------------------------------------ main */

#include "../src/feedslot.h"

static void test_slots(void)
{
    char dir[PATH_MAX], v1dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/slots", S);
    snprintf(v1dir, sizeof v1dir, "%s/slots_v1", S);
    tsdb_sid id[NSER];
    tsdb_options o;
    tsdb_options_init(&o);
    o.wal_sync_ms = 0;
    o.flush_interval_ms = 60000;
    tsdb_feed_options fo = {.retention_s = 3600, .max_bytes = 1, .min_free_pct = 1};
    tsdb *db = make(dir, id, &fo, 0);

    /* 1. Create slot, verify idempotence and conflict rejection */
    CHECK(put(db, id[0], 0, 0, 3, 1) == 0);
    tsdb_feed_slot_spec sp = {
        .name = "sink-1",
        .owner = "alice",
        .max_age_s = 3600,
        .max_bytes = 64ull << 20,
    };
    tsdb_feed_cursor start[4];
    size_t nstart = 0;
    CHECK(tsdb_feed_slot_create(db, &sp, TSDB_FEED_SLOT_ALL_VOLUMES, start, 4, &nstart) == 0);
    CHECK(nstart == 1 && start[0].volume == 0 && start[0].event > 0);
    /* Identical create is idempotent */
    size_t nstart2 = 0;
    CHECK(tsdb_feed_slot_create(db, &sp, TSDB_FEED_SLOT_ALL_VOLUMES, start, 4, &nstart2) == 0);
    CHECK(nstart2 == 1);
    /* Conflicting spec without RESET is INVALID */
    tsdb_feed_slot_spec sp_diff = sp;
    sp_diff.max_bytes = 128ull << 20;
    CHECK(tsdb_feed_slot_create(db, &sp_diff, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_INVALID);

    /* 2. Write rows, open slot, read, advance, restart and verify durable resume */
    CHECK(put(db, id[0], 0, 10, 15, 10) == 0);
    tsdb_feed *f = NULL;
    CHECK(tsdb_feed_open_slot(db, "sink-1", NULL, &f) == 0);
    tsdb_feed_event ev;
    CHECK(tsdb_feed_next(f, 500, &ev) == 0);
    CHECK(ev.kind == TSDB_FEED_ROWS && ev.n == 5 && ev.ts[0] == 10000 && ev.reserved == 0);
    tsdb_feed_cursor adv = {.feed_id = ev.feed_id, .event = ev.event, .check = ev.check, .volume = ev.volume};
    tsdb_feed_close(f);

    /* Bad check -> FEED_RESET */
    tsdb_feed_cursor bad = adv;
    bad.check ^= 0x1234u;
    CHECK(tsdb_feed_slot_advance(db, "sink-1", &bad, 1, 0) == TSDB_ERR_FEED_RESET);
    /* Good advance + idempotent repeat */
    CHECK(tsdb_feed_slot_advance(db, "sink-1", &adv, 1, 0) == 0);
    CHECK(tsdb_feed_slot_advance(db, "sink-1", &adv, 1, 0) == 0);

    /* Close and reopen: coalesced advance flushed before wal_close and checkpointed in FEEDSLOTS */
    CHECK(tsdb_close(db) == 0);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(put(db, id[0], 0, 20, 22, 20) == 0);

    CHECK(tsdb_feed_open_slot(db, "sink-1", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 500, &ev) == 0);
    CHECK(ev.kind == TSDB_FEED_ROWS && ev.n == 2 && ev.ts[0] == 20000);
    /* No extra events */
    CHECK(tsdb_feed_next(f, 50, &ev) == TSDB_ERR_STOPPED);
    tsdb_feed_close(f);

    /* 3. List slots & verify read-only handle reads slots and refuses mutations */
    tsdb_feed_slot_info *list = NULL;
    size_t nlist = 0;
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    CHECK(nlist == 1 && strcmp(list[0].name, "sink-1") == 0 && strcmp(list[0].owner, "alice") == 0 &&
          list[0].state == TSDB_FEED_SLOT_ACTIVE && list[0].nvols == 1 && list[0].vols[0].event == adv.event);
    tsdb_feed_slot_list_free(list, nlist);

    tsdb_options ro = o;
    ro.read_only = 1;
    tsdb *rdb = NULL;
    CHECK(tsdb_open(dir, &ro, &rdb) == 0);
    CHECK(tsdb_feed_slot_create(rdb, &sp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_READONLY);
    CHECK(tsdb_feed_slot_advance(rdb, "sink-1", &adv, 1, 0) == TSDB_ERR_READONLY);
    CHECK(tsdb_feed_slot_drop(rdb, "sink-1") == TSDB_ERR_READONLY);
    CHECK(tsdb_feed_slot_list(rdb, &list, &nlist) == 0);
    CHECK(nlist == 1 && strcmp(list[0].name, "sink-1") == 0 && list[0].vols[0].event == adv.event);
    tsdb_feed_slot_list_free(list, nlist);
    CHECK(tsdb_feed_open_slot(rdb, "sink-1", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 500, &ev) == 0);
    CHECK(ev.kind == TSDB_FEED_ROWS && ev.n == 2 && ev.ts[0] == 20000);
    tsdb_feed_close(f);
    CHECK(tsdb_close(rdb) == 0);

    /* 4. Multi-volume ALL_VOLUMES seeding: add volume 1, write to it, verify slot reads from event 1 */
    uint32_t vidx = 0;
    CHECK(tsdb_volume_add(db, v1dir, &vidx) == 0 && vidx == 1);
    tsdb_sid v1s = TSDB_SID_NONE;
    CHECK(tsdb_series_at(db, "v1s0", v1dir, &v1s) == 0);
    CHECK(put(db, v1s, 0, 30, 34, 30) == 0);
    CHECK(tsdb_feed_open_slot(db, "sink-1", NULL, &f) == 0);
    bool got_v0 = false, got_v1 = false;
    for (int i = 0; i < 10; i++) {
        int nrc = tsdb_feed_next(f, 200, &ev);
        if (nrc == TSDB_ERR_STOPPED)
            break;
        CHECK(nrc == 0);
        if (ev.volume == 0 && ev.kind == TSDB_FEED_ROWS && ev.ts[0] == 20000)
            got_v0 = true;
        if (ev.volume == 1 && ev.kind == TSDB_FEED_ROWS && ev.ts[0] == 30000 && ev.n == 4)
            got_v1 = true;
    }
    CHECK(got_v0 && got_v1);
    tsdb_feed_close(f);

    /* 5. Cleaner cap invalidation + RESET + RESYNCED */
    tsdb_feed_slot_spec cap_sp = {
        .name = "capped",
        .owner = "bob",
        .max_age_s = 3600,
        .max_bytes = 1, /* 1 byte cap: invalidated once a second segment exists */
    };
    CHECK(tsdb_feed_slot_create(db, &cap_sp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == 0);
    /* Write & flush 3 segments so cleaner runs and invalidates `capped` while `sink-1` keeps holding */
    for (int k = 0; k < 3; k++) {
        CHECK(put(db, id[0], 1, k * 50, k * 50 + 50, 100 + k) == 0);
        CHECK(tsdb_flush(db) == 0);
    }
    /* Wait up to 3 s for cleaner pass to invalidate `capped` */
    bool inv = false;
    for (int i = 0; i < 60 && !inv; i++) {
        usleep(50000);
        CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
        for (size_t j = 0; j < nlist; j++)
            if (strcmp(list[j].name, "capped") == 0 && list[j].state == TSDB_FEED_SLOT_INVALID) {
                CHECK(list[j].inv_reason == TSDB_FEED_SLOT_INV_BYTES);
                inv = true;
            }
        tsdb_feed_slot_list_free(list, nlist);
    }
    CHECK(inv);
    /* Opening invalidated slot emits TSDB_FEED_END with FEED_GONE and SLOT_INVALID */
    CHECK(tsdb_feed_open_slot(db, "capped", NULL, &f) == 0);
    bool got_inv_end = false;
    for (int i = 0; i < 4; i++) {
        int nrc = tsdb_feed_next(f, 200, &ev);
        if (nrc != 0)
            break;
        if (ev.volume == 0 && ev.kind == TSDB_FEED_END && ev.status == TSDB_ERR_FEED_GONE &&
            (ev.reserved & TSDB_FEED_END_SLOT_INVALID))
            got_inv_end = true;
    }
    CHECK(got_inv_end);
    tsdb_feed_close(f);

    /* Reset invalidated slot -> RESYNCING, events carry EV_SLOT_RESYNCING, ADVANCE_RESYNCED -> ACTIVE */
    cap_sp.max_bytes = 64ull << 20;
    CHECK(tsdb_feed_slot_create(db, &cap_sp, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET, NULL, 0, NULL) == 0);
    CHECK(put(db, id[0], 2, 0, 2, 500) == 0);
    CHECK(tsdb_feed_open_slot(db, "capped", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 500, &ev) == 0);
    CHECK(ev.kind == TSDB_FEED_ROWS && ev.volume == 0 && (ev.reserved & TSDB_FEED_EV_SLOT_RESYNCING));
    tsdb_feed_cursor resync_cur = {.feed_id = ev.feed_id, .event = ev.event, .check = ev.check, .volume = 0};
    tsdb_feed_close(f);
    CHECK(tsdb_feed_slot_advance(db, "capped", &resync_cur, 1, TSDB_FEED_SLOT_RESYNCED) == 0);
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    bool active_again = false;
    for (size_t j = 0; j < nlist; j++)
        if (strcmp(list[j].name, "capped") == 0 && list[j].vols[0].state == TSDB_FEED_SLOT_ACTIVE &&
            list[j].max_bytes == (64ull << 20))
            active_again = true;
    CHECK(active_again);
    tsdb_feed_slot_list_free(list, nlist);

    /* 6. Explicit volume list leaving out volume 0:
     *    - must NOT hold volume 0's retention,
     *    - must NOT get invalidated on volume 0 or stuck in RESYNCING after RESET + RESYNCED,
     *    - advancing volume 0 on this slot must return TSDB_ERR_NOTFOUND,
     *    - INT64_MAX max_age_s must be rejected (no signed overflow). */
    tsdb_feed_slot_spec bad_age = {.name = "bad-age", .max_age_s = INT64_MAX, .max_bytes = 16ull << 20};
    CHECK(tsdb_feed_slot_create(db, &bad_age, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == TSDB_ERR_INVALID);

    uint32_t only_v1 = 1;
    tsdb_feed_slot_spec v1_sp = {
        .name = "v1-only",
        .owner = "carol",
        .volumes = &only_v1,
        .nvolumes = 1,
        .max_age_s = 1, /* 1 s age cap — would invalidate vol 0 if vol 0 were tracked */
        .max_bytes = 64ull << 20,
    };
    tsdb_feed_cursor v1_start[2];
    size_t nv1_start = 0;
    CHECK(tsdb_feed_slot_create(db, &v1_sp, 0, v1_start, 2, &nv1_start) == 0 && nv1_start == 1 && v1_start[0].volume == 1);
    /* Advancing vol 0 on a vol-1-only slot is NOTFOUND */
    tsdb_feed_cursor v0_probe = {.feed_id = start[0].feed_id, .event = start[0].event, .volume = 0};
    CHECK(tsdb_feed_slot_advance(db, "v1-only", &v0_probe, 1, 0) == TSDB_ERR_NOTFOUND);
    /* Write & flush on vol 0, verify vol 0 floor advances (not held by v1-only) and v1-only stays ACTIVE */
    CHECK(tsdb_feed_slot_drop(db, "sink-1") == 0);
    CHECK(tsdb_feed_slot_drop(db, "capped") == 0);
    tsdb_feed_info fi0_before, fi0_after;
    CHECK(tsdb_feed_info_get(db, 0, &fi0_before) == 0);
    for (int k = 0; k < 4; k++) {
        CHECK(put(db, id[0], 3, k * 40, k * 40 + 40, 600 + k) == 0);
        CHECK(tsdb_flush(db) == 0);
    }
    bool v0_trimmed = false;
    for (int i = 0; i < 60 && !v0_trimmed; i++) {
        usleep(50000);
        CHECK(tsdb_feed_info_get(db, 0, &fi0_after) == 0);
        if (fi0_after.floor_event > fi0_before.floor_event)
            v0_trimmed = true;
    }
    CHECK(v0_trimmed);
    /* RESET + RESYNCED on v1-only must return to ACTIVE cleanly (root registry not stuck RESYNCING) */
    CHECK(tsdb_feed_slot_create(db, &v1_sp, TSDB_FEED_SLOT_RESET, v1_start, 2, &nv1_start) == 0 && nv1_start == 1);
    CHECK(put(db, v1s, 1, 0, 2, 700) == 0);
    CHECK(tsdb_feed_open_slot(db, "v1-only", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 500, &ev) == 0);
    CHECK(ev.volume == 1 && ev.kind == TSDB_FEED_ROWS && (ev.reserved & TSDB_FEED_EV_SLOT_RESYNCING));
    tsdb_feed_cursor v1_adv = {.feed_id = ev.feed_id, .event = ev.event, .check = ev.check, .volume = 1};
    tsdb_feed_close(f);
    CHECK(tsdb_feed_slot_advance(db, "v1-only", &v1_adv, 1, TSDB_FEED_SLOT_RESYNCED) == 0);
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    CHECK(nlist == 1 && strcmp(list[0].name, "v1-only") == 0 && list[0].state == TSDB_FEED_SLOT_ACTIVE &&
          list[0].nvols == 1 && list[0].vols[0].volume == 1 && list[0].vols[0].state == TSDB_FEED_SLOT_ACTIVE);
    tsdb_feed_slot_list_free(list, nlist);

    /* 7. Coalesced advance (pend_event) immediately visible to reopen + idle advance writes no WAL marker */
    atomic_store(&feed_slot_sync_ms, 60000);
    CHECK(put(db, v1s, 1, 10, 12, 710) == 0);
    CHECK(tsdb_feed_open_slot(db, "v1-only", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 500, &ev) == 0 && ev.kind == TSDB_FEED_ROWS && ev.volume == 1);
    v1_adv = (tsdb_feed_cursor){.feed_id = ev.feed_id, .event = ev.event, .check = ev.check, .volume = 1};
    tsdb_feed_close(f);
    CHECK(tsdb_feed_slot_advance(db, "v1-only", &v1_adv, 1, 0) == 0);
    /* Immediate reopen before 60s sync interval must NOT redeliver the acknowledged event */
    CHECK(tsdb_feed_open_slot(db, "v1-only", NULL, &f) == 0);
    CHECK(tsdb_feed_next(f, 50, &ev) == TSDB_ERR_STOPPED);
    tsdb_feed_close(f);
    /* Idle advance suppression: advancing to current durable head when no new data events exist writes nothing */
    atomic_store(&feed_slot_sync_ms, 0);
    tsdb_feed_info fi1_a, fi1_b;
    CHECK(tsdb_feed_info_get(db, 1, &fi1_a) == 0);
    tsdb_feed_cursor idle_c = {.feed_id = fi1_a.feed_id, .event = fi1_a.last_event, .volume = 1};
    CHECK(tsdb_feed_slot_advance(db, "v1-only", &idle_c, 1, 0) == 0);
    CHECK(tsdb_feed_info_get(db, 1, &fi1_b) == 0);
    CHECK(fi1_b.last_event == fi1_a.last_event);
    atomic_store(&feed_slot_sync_ms, FEED_SLOT_SYNC_DEFAULT_MS);

    /* 8. Concurrent slot mutations vs FEEDSLOTS checkpoints + reopen durability */
    tsdb_feed_slot_spec s_conc = {.name = "conc-a", .max_age_s = 3600, .max_bytes = 64ull << 20};
    tsdb_feed_slot_spec s_conc2 = {.name = "conc-b", .max_age_s = 3600, .max_bytes = 64ull << 20};
    CHECK(tsdb_feed_slot_create(db, &s_conc, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == 0);
    CHECK(tsdb_feed_slot_create(db, &s_conc2, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == 0);
    eng *root_e = feed_volume_ref(db, 0);
    CHECK(root_e != NULL);
    tsdb_feed_cursor last_ca = {0}, last_cb = {0};
    for (int k = 0; k < 20; k++) {
        CHECK(put(db, id[0], 4, k * 2, k * 2 + 2, 800 + k) == 0);
        tsdb_feed_info fi;
        CHECK(tsdb_feed_info_get(db, 0, &fi) == 0);
        last_ca = (tsdb_feed_cursor){.feed_id = fi.feed_id, .event = fi.last_event, .volume = 0};
        last_cb = last_ca;
        atomic_store(&feed_slot_sync_ms, 0);
        CHECK(tsdb_feed_slot_advance(db, "conc-a", &last_ca, 1, 0) == 0);
        CHECK(fslots_checkpoint(root_e, 0, 0, true) == 0);
        CHECK(tsdb_feed_slot_advance(db, "conc-b", &last_cb, 1, 0) == 0);
    }
    atomic_store(&feed_slot_sync_ms, FEED_SLOT_SYNC_DEFAULT_MS);
    feed_volume_unref(&root_e);
    /* Close and reopen: both conc-a and conc-b must retain their exact durable positions */
    CHECK(tsdb_close(db) == 0);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    bool ok_ca = false, ok_cb = false;
    for (size_t j = 0; j < nlist; j++) {
        if (strcmp(list[j].name, "conc-a") == 0 && list[j].vols[0].event == last_ca.event)
            ok_ca = true;
        if (strcmp(list[j].name, "conc-b") == 0 && list[j].vols[0].event == last_cb.event)
            ok_cb = true;
    }
    CHECK(ok_ca && ok_cb);
    tsdb_feed_slot_list_free(list, nlist);

    /* 9. F19 feed_id rotation: tsdb_feed_new_id must force existing durable slots to FEED_RESET until RESET,
     *    and idempotent create before RESET must return the old bound feed_id (not the rotated one). */
    CHECK(tsdb_feed_new_id(db) == 0);
    tsdb_feed_cursor idem_cur[2];
    size_t nidem = 0;
    CHECK(tsdb_feed_slot_create(db, &s_conc, TSDB_FEED_SLOT_ALL_VOLUMES, idem_cur, 2, &nidem) == 0 && nidem == 2 &&
          idem_cur[0].feed_id == last_ca.feed_id);
    CHECK(tsdb_feed_open_slot(db, "conc-a", NULL, &f) == 0);
    bool got_reset = false;
    for (int i = 0; i < 4; i++) {
        int nrc = tsdb_feed_next(f, 200, &ev);
        if (nrc != 0)
            break;
        if (ev.volume == 0 && ev.kind == TSDB_FEED_END && ev.status == TSDB_ERR_FEED_RESET)
            got_reset = true;
    }
    CHECK(got_reset);
    tsdb_feed_close(f);
    CHECK(tsdb_feed_slot_advance(db, "conc-a", &last_ca, 1, 0) == TSDB_ERR_FEED_RESET);
    tsdb_feed_cursor new_start[2];
    size_t nnew = 0;
    CHECK(tsdb_feed_slot_create(db, &s_conc, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_RESET, new_start, 2, &nnew) ==
              0 &&
          nnew == 2 && new_start[0].feed_id != last_ca.feed_id);
    CHECK(tsdb_feed_slot_advance(db, "conc-a", new_start, 2, TSDB_FEED_SLOT_RESYNCED) == 0);

    /* 10. Caught-up slot on idle volume with max_age_s=1 must NOT be falsely invalidated with INV_AGE,
     *     even across a close/reopen where the tail WAL records are MK_FEED_SLOT markers. */
    tsdb_feed_slot_spec idle_sp = {.name = "idle-ok", .max_age_s = 1, .max_bytes = 64ull << 20};
    CHECK(tsdb_feed_slot_create(db, &idle_sp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == 0);
    CHECK(tsdb_flush(db) == 0);
    CHECK(tsdb_close(db) == 0);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    usleep(1300000);
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    bool idle_still_active = false;
    for (size_t j = 0; j < nlist; j++)
        if (strcmp(list[j].name, "idle-ok") == 0 && list[j].state == TSDB_FEED_SLOT_ACTIVE &&
            list[j].vols[0].lag_events == 0 && list[j].vols[0].lag_ms == 0)
            idle_still_active = true;
    CHECK(idle_still_active);
    tsdb_feed_slot_list_free(list, nlist);
    CHECK(tsdb_feed_slot_drop(db, "idle-ok") == 0);

    /* 11. Free-space pressure (F18/F22): even when all retained segments are inside base retention
     *     (retention_s=3600, max_bytes=64 MiB), free_pct < min_free_pct must invalidate pinning slots
     *     with INV_FREE so emergency trimming can reclaim segments. */
    char pdir[PATH_MAX];
    snprintf(pdir, sizeof pdir, "%s/slots_pressure", S);
    tsdb *pdb = NULL;
    CHECK(tsdb_open(pdir, &o, &pdb) == 0);
    tsdb_feed_options pfo = {.retention_s = 3600, .max_bytes = 64ull << 20, .min_free_pct = 20};
    CHECK(tsdb_feed_enable(pdb, &pfo) == 0);
    tsdb_sid psid = TSDB_SID_NONE;
    CHECK(tsdb_series(pdb, "p0", &psid) == 0);
    tsdb_feed_slot_spec psp = {.name = "p-slot", .max_age_s = 3600, .max_bytes = 64ull << 20};
    CHECK(tsdb_feed_slot_create(pdb, &psp, TSDB_FEED_SLOT_ALL_VOLUMES, NULL, 0, NULL) == 0);
    for (int k = 0; k < 3; k++) {
        CHECK(put(pdb, psid, 0, k * 20, k * 20 + 20, 900 + k) == 0);
        CHECK(tsdb_flush(pdb) == 0);
    }
    tsdb_feed_info pfi0, pfi1;
    CHECK(tsdb_feed_info_get(pdb, 0, &pfi0) == 0);
    __atomic_store_n(&full_disk, 1, __ATOMIC_RELAXED);
    bool inv_free = false, trimmed = false;
    for (int i = 0; i < 60 && !(inv_free && trimmed); i++) {
        usleep(50000);
        CHECK(tsdb_feed_slot_list(pdb, &list, &nlist) == 0);
        for (size_t j = 0; j < nlist; j++)
            if (strcmp(list[j].name, "p-slot") == 0 && list[j].state == TSDB_FEED_SLOT_INVALID &&
                list[j].inv_reason == TSDB_FEED_SLOT_INV_FREE)
                inv_free = true;
        tsdb_feed_slot_list_free(list, nlist);
        CHECK(tsdb_feed_info_get(pdb, 0, &pfi1) == 0);
        if (pfi1.floor_event > pfi0.floor_event)
            trimmed = true;
    }
    __atomic_store_n(&full_disk, 0, __ATOMIC_RELAXED);
    CHECK(inv_free && trimmed);
    CHECK(tsdb_close(pdb) == 0);

    /* 12. TSDB_FEED_SLOT_FROM_OLDEST starts a new slot at oldest retained event; per-volume RESET with updated
     *     caps on volume 1 must NOT clobber volume 0's cursor or state. */
    tsdb_feed_slot_spec old_sp = {.name = "from-old", .max_age_s = 3600, .max_bytes = 64ull << 20};
    tsdb_feed_cursor old_st[4];
    size_t nold = 0;
    CHECK(tsdb_feed_slot_create(db, &old_sp, TSDB_FEED_SLOT_ALL_VOLUMES | TSDB_FEED_SLOT_FROM_OLDEST, old_st, 4,
                                &nold) == 0 &&
          nold == 2);
    CHECK(tsdb_feed_open_slot(db, "from-old", NULL, &f) == 0);
    tsdb_feed_event oev;
    CHECK(tsdb_feed_next(f, 500, &oev) == 0 && oev.kind == TSDB_FEED_ROWS);
    tsdb_feed_close(f);
    CHECK(tsdb_feed_slot_drop(db, "from-old") == 0);

    /* Save v1's clean FEEDSLOTS before creating pv-caps so we can simulate a volume missing its local slot entry. */
    CHECK(tsdb_flush(db) == 0);
    CHECK(tsdb_close(db) == 0);
    sh("cp '%s/FEEDSLOTS' '%s/v1_fslots.bak'", v1dir, S);
    CHECK(tsdb_open(dir, &o, &db) == 0);

    tsdb_feed_slot_spec pv_sp = {.name = "pv-caps", .max_age_s = 3600, .max_bytes = 64ull << 20};
    tsdb_feed_cursor pv_st[4];
    size_t npv = 0;
    CHECK(tsdb_feed_slot_create(db, &pv_sp, TSDB_FEED_SLOT_ALL_VOLUMES, pv_st, 4, &npv) == 0 && npv == 2);
    uint64_t v0_ev_before = pv_st[0].event;
    uint32_t pv_v1 = 1;
    tsdb_feed_slot_spec pv_rst = {
        .name = "pv-caps", .volumes = &pv_v1, .nvolumes = 1, .max_age_s = 7200, .max_bytes = 128ull << 20};
    tsdb_feed_cursor rst_out[4];
    size_t nrst = 0;
    CHECK(tsdb_feed_slot_create(db, &pv_rst, TSDB_FEED_SLOT_RESET, rst_out, 4, &nrst) == 0 && nrst == 1 &&
          rst_out[0].volume == 1);
    CHECK(tsdb_feed_slot_list(db, &list, &nlist) == 0);
    bool pv_ok = false;
    for (size_t j = 0; j < nlist; j++) {
        if (strcmp(list[j].name, "pv-caps") == 0 && list[j].max_age_s == 7200 && list[j].nvols == 2) {
            bool v0_ok = false, v1_ok = false;
            for (size_t k = 0; k < list[j].nvols; k++) {
                if (list[j].vols[k].volume == 0 && list[j].vols[k].state == TSDB_FEED_SLOT_ACTIVE &&
                    list[j].vols[k].event == v0_ev_before)
                    v0_ok = true;
                if (list[j].vols[k].volume == 1 && list[j].vols[k].state == TSDB_FEED_SLOT_RESYNCING)
                    v1_ok = true;
            }
            pv_ok = v0_ok && v1_ok;
        }
    }
    CHECK(pv_ok);
    tsdb_feed_slot_list_free(list, nlist);

    /* Per-volume RESET recovers a volume whose local FEEDSLOTS lacks the slot entry:
     * MK_FSLOT_RESET must insert the missing entry in RESYNCING state so FEED_ADVANCE(..., RESYNCED) succeeds. */
    CHECK(tsdb_flush(db) == 0);
    CHECK(tsdb_close(db) == 0);
    sh("cp '%s/v1_fslots.bak' '%s/FEEDSLOTS'", S, v1dir);
    CHECK(tsdb_open(dir, &o, &db) == 0);
    CHECK(tsdb_feed_slot_create(db, &pv_rst, TSDB_FEED_SLOT_RESET, rst_out, 4, &nrst) == 0 && nrst == 1 &&
          rst_out[0].volume == 1);
    CHECK(tsdb_feed_slot_advance(db, "pv-caps", &rst_out[0], 1, TSDB_FEED_SLOT_RESYNCED) == 0);
    CHECK(tsdb_feed_slot_drop(db, "pv-caps") == 0);

    /* Reject explicit empty volume list on CREATE and empty cursor list on ADVANCE */
    uint32_t dummy_vol = 0;
    tsdb_feed_slot_spec empty_vols = {.name = "bad-empty", .volumes = &dummy_vol, .nvolumes = 0};
    CHECK(tsdb_feed_slot_create(db, &empty_vols, 0, NULL, 0, NULL) == TSDB_ERR_INVALID);
    CHECK(tsdb_feed_slot_advance(db, "conc-a", NULL, 0, 0) == TSDB_ERR_INVALID);

    /* Drop remaining slots */
    CHECK(tsdb_feed_slot_drop(db, "v1-only") == 0);
    CHECK(tsdb_feed_slot_drop(db, "conc-a") == 0);
    CHECK(tsdb_feed_slot_drop(db, "conc-b") == 0);
    CHECK(tsdb_feed_slot_drop(db, "conc-a") == TSDB_ERR_NOTFOUND);
    CHECK(tsdb_feed_open_slot(db, "conc-a", NULL, &f) == TSDB_ERR_NOTFOUND);

    CHECK(tsdb_close(db) == 0);
    printf("  slots ok\n");
}

static bool plant(const char *m)
{
    static const struct { const char *name; int log, rd; } T[] = {
        {"norecover", FL_MUT_NO_RECOVER, 0},     {"intentearly", FL_MUT_INTENT_EARLY, 0},
        {"nolink", FL_MUT_NO_LINK, 0},           {"nodropredo", FL_MUT_NO_DROP_REDO, 0},
        {"noretredo", FL_MUT_NO_RET_REDO, 0},    {"dropall", FL_MUT_DROP_ALL, 0},
        {"noorphans", FL_MUT_NO_ORPHANS, 0},     {"twice", FL_MUT_TWICE, 0},
        {"segmentfirst", FL_MUT_SEGMENT_FIRST, 0}, {"sealfirst", FL_MUT_SEAL_FIRST, 0},
        {"linkless", FL_MUT_LINKLESS, 0},        {"notdurable", 0, FR_MUT_NOT_DURABLE},
        {"nofloor", 0, FR_MUT_NO_FLOOR},         {"nocheck", 0, FR_MUT_NO_CHECK},
        {"noid", 0, FR_MUT_NO_ID},               {"noreread", 0, FR_MUT_NO_REREAD},
        {"nowearly", 0, FR_MUT_NOW_EARLY},       {"unknownnow", 0, FR_MUT_UNKNOWN_NOW},
        {"turn", 0, FR_MUT_TURN},                {"keepempty", FL_MUT_KEEP_EMPTY, 0},
        {"noseal", FL_MUT_NO_SEAL, 0},           {"relogsame", FL_MUT_RELOG_SAME, 0},
        {"linkscached", FL_MUT_LINKS_CACHED, 0}, {"hog", 0, FR_MUT_HOG},
        {"reloglate", FL_MUT_RELOG_LATE, 0},     {"gonecounted", FL_MUT_GONE_COUNTED, 0},
        {"novcheck", 0, FR_MUT_NO_VCHECK},       {"latefirst", 0, FR_MUT_LATE_FIRST},
        {"endgroup", 0, FR_MUT_END_GROUP},
    };
    for (size_t i = 0; i < sizeof T / sizeof *T; i++)
        if (strcmp(m, T[i].name) == 0) {
            feedlog_test_mutant = T[i].log;
            feedread_test_mutant = T[i].rd;
            return true;
        }
    return strcmp(m, "-") == 0;
}

int main(int argc, char **argv)
{
    if (argc == 5 && strncmp(argv[1], "--child-", 8) == 0) {
        if (!plant(argv[4]))
            return 126;
        return child(strcmp(argv[1], "--child-script") == 0 ? CH_SCRIPT
                     : strcmp(argv[1], "--child-clean") == 0 ? CH_CLEAN : CH_OPEN, argv[2], argv[3]);
    }
    int a = 1;
    if (argc > 2 && strcmp(argv[1], "--mutant") == 0) {
        mutant_name = argv[2];
        if (!plant(mutant_name)) {
            fprintf(stderr, "unknown mutant %s\n", mutant_name);
            return 2;
        }
        a = 3;
    }
    const char *only = getenv("TSDB_FEED_ONLY"); /* one test by name */
    snprintf(S, sizeof S, "%s/test_feed.XXXXXX", argc > a ? argv[a] : "/tmp");
    ssize_t l = readlink("/proc/self/exe", SELF, sizeof SELF - 1);
    if (!mkdtemp(S) || l <= 0) {
        perror(S);
        return 2;
    }
    SELF[l] = 0;
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", (int)(strrchr(SELF, '/') - SELF), SELF);
    feed_test_free_hook(free_hook, NULL);
#define RUN(name, call)                                                                                                \
    do {                                                                                                               \
        if (!only || strcmp(only, name) == 0)                                                                          \
            call;                                                                                                      \
        fflush(stdout);                                                                                                \
    } while (0)
    RUN("events", test_events());
    RUN("positions", test_positions());
    RUN("edges", test_edges());
    RUN("selection", test_selection());
    RUN("upgrade", test_upgrade());
    RUN("security", test_security_bounds());
    RUN("copy", test_copy());
    RUN("volumes", test_volumes());
    RUN("bounds", test_bounds());
    RUN("empty", test_empty());
    RUN("failed", test_failed());
    RUN("follower", test_follower());
    RUN("slots", test_slots());
    RUN("live", test_live(mutant_name ? 50 : 400));
    if (access(SHIM, R_OK) != 0) {
        printf("test_feed: %s is missing: the power cases are skipped\n", SHIM);
    } else {
        RUN("power", test_power(false, 3));
        RUN("cleaner", test_power(true, 3));
    }
    sh("rm -rf '%s'%s", S, "");
    printf(failures ? "test_feed: FAILED: %d\n" : "test_feed: all passed\n", failures);
    return failures != 0;
}
