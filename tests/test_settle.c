/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The settle of parts into objects (r7-settle: src/settle.c, src/ecpolicy.c; design-cluster-data.md E5-E7, E26).
 * Every case runs an engine with a tier of three directory stores (k=2, m=1) opened by hand (tier_open, tier_want,
 * eng_open), and most of them a second engine without a tier given the same writes: the oracle that never settled.
 * The clock is the test's (tsdb_options.clock_ms), so the policy's ages are set, never waited for.
 *
 *   basic     a key settled one part at a time (the newer one first: it must still win), the key settled whole, a
 *             second settle finds nothing, a v8 part is skipped, reopen; every query equals the oracle
 *   corrupt   a granule byte flipped in the source: CORRUPT, the part marked damaged, no .ec, no chunk left
 *   flip      a byte flipped through the fill hook after the stripe's copy: the object holds what was checked
 *   down      a store moved away: UNAVAILABLE, and the thread settles nothing
 *   policy    a day key settles after grace_s and its merges, not before; never while a merge is selectable
 *   coarse    a class-1 key part by part, not again within coarse_s, also across a restart
 *   backoff   a failed settle is not retried for an hour, then is
 *   eager     eager=1: only after a merge round, at most 30 settles a minute
 *   close     an engine closed during a slow encode: the settle is abandoned, nothing is left listed
 *   halt      an engine halted (a volume reopen) during a slow encode: the settle is abandoned before eng_halt returns
 *   threads   8 writers (appends, large inserts, deletes, replaces), merges, a drop and settles at once
 *   crash     TSDB_SETTLE_CRASH_AT after-put and after-ec-tmp, then power loss (crashfs) at every step
 *   oldsettled  settled_<P>.part files of older parts, beside P.part or beside the parts that a merge makes P.part of: they
 *             go when P.part settles; a drop that beat a settle whose intent a kill left holds (mutant oldsettled: its rows
 *             are back, or no open works any more)
 *   gcpaths   every failure after the put (src/settle.h SETTLE_FAIL_*, src/ecswap.h ECSWAP_FAIL_*, a drop inside the
 *             swap): each failed object goes to r7-gc once, a gc round leaves exactly the listed objects in the
 *             stores, the key settles again, the rows equal the oracle's, a reopen's sweep finds nothing
 *   gcpower   a power cut in a refused swap's cleanup: with a drop's renames unsynced (stopped), after a failed
 *             intent write whose name another sync made durable (intentio), after a failed discard sync (syncfail):
 *             an intent that rolls forward finds whole objects, nothing is left behind; a drop of two parts (its
 *             intent durable) is finished at the open and its retired .ec parts collected, one of one part is not
 *   rebackoff the settle thread's re-encodes under failures: UNAVAILABLE is asked again after seconds, the wait doubling
 *             to its cap and starting over after a success; CORRUPT waits the hour
 *   coldops   two volumes with recording ops and a provider (2, 3): settle by call and by the thread, a cold read, the
 *             gc's deletes and a reopen's sweep of volume 1 each go through volume 1's ops at its provider's epoch;
 *             provider 0 or ops not writable: nothing put or deleted; a failed attach keeps the registry's entry
 *
 * Mutants (--mutant NAME, src/settle.h; each must fail it): ecrankdown (basic), settlenocheck (corrupt), settletwopass
 * (flip), settlebusy (policy), coarsewhole (coarse); gcskipput gcskipindex gcskipopen gcskipelse gcskipswap
 * gcskipdiscard gccommitted gcdouble (gcpaths), gcearly nullnosync syncfailgo (gcpower), nohaltstop (halt),
 * backoffhour (backoff), reencodehour reencodenoforget (rebackoff), oldsettled (oldsettled, reencode), oldnosync
 * (reencode). Usage: test_settle [--quick] [--case NAME] [--mutant NAME] [SCRATCH]
 */
#include "internal.h"
#include "chunk.h"
#include "chunk_priv.h"
#include "coldops.h"
#include "eccache.h"
#include "ecdigest.h"
#include "eckeep.h"
#include "ecpart.h"
#include "ecgc.h"
#include "ecskip.h"
#include "ecswap.h"
#include "settle.h"
#include "tier.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures;
#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);                                               \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

#ifndef TSDB_EC
int main(void)
{
    printf("test_settle: skipped (built without TSDB_EC)\n");
    return 0;
}
#else

static char S[PATH_MAX / 2], SELF[PATH_MAX], SHIM[PATH_MAX];
static bool quick;
static const char *mutant = "none";
static const char *only; /* --case NAME: that case alone */
static const int64_t DAY = 86400000, HOUR = 3600000;

/* the test's clock: every engine reads it (never goes back) */
static _Atomic int64_t NOW = 1000;
static int64_t clock_fn(void *arg)
{
    (void)arg;
    return atomic_load(&NOW);
}

static void sleep_ms(int ms)
{
    struct timespec ts = {ms / 1000, (long)(ms % 1000) * 1000000L};
    nanosleep(&ts, NULL);
}

/* ------------------------------------------------------------ directories, the tier */

typedef struct {
    char root[PATH_MAX - 64], db[PATH_MAX], st[3][PATH_MAX];
} where;

static void fresh(const char *what, where *w)
{
    static int seq;
    snprintf(w->root, sizeof w->root, "%s/settle-%d-%s-%d", S, (int)getpid(), what, seq++);
    char cmd[PATH_MAX + 32];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", w->root);
    if (system(cmd) != 0)
        CHECK(0);
    CHECK(mkdir(w->root, 0755) == 0);
    snprintf(w->db, sizeof w->db, "%s/db", w->root);
    CHECK(mkdir(w->db, 0755) == 0);
    for (int i = 0; i < 3; i++) {
        snprintf(w->st[i], sizeof w->st[i], "%s/st%d", w->root, i);
        CHECK(mkdir(w->st[i], 0755) == 0);
    }
}

static void tier_env(const where *w, int grace_s, int coarse_s, int eager)
{
    char spec[4 * PATH_MAX + 128];
    snprintf(spec, sizeof spec, "k=2,m=1,dirs=%s:%s:%s,grace_s=%d,coarse_s=%d,eager=%d", w->st[0], w->st[1], w->st[2],
             grace_s, coarse_s, eager);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
}

typedef struct {
    int merge_threads, classes;
    size_t wal_max_batch_rows;
    int idle; /* merge_idle_s; 0: 1 */
    uint64_t max_part_bytes;
    int lifetime_s; /* obsolete_part_lifetime_s; -1: 0 */
} eopts;

typedef struct {
    tier *t;
    eng *db;
} tdb;

static void opts_of(const eopts *e, tsdb_options *o)
{
    tsdb_options_init(o);
    o->merge_threads = e->merge_threads;
    o->partition_classes = e->classes;
    o->create_volumes = 0;
    o->clock_ms = clock_fn;
    o->merge_idle_s = e->idle ? e->idle : 1;
    if (e->wal_max_batch_rows)
        o->wal_max_batch_rows = e->wal_max_batch_rows;
    if (e->max_part_bytes)
        o->max_part_bytes = e->max_part_bytes;
    if (e->lifetime_s < 0)
        o->obsolete_part_lifetime_s = 0;
    else if (e->lifetime_s > 0)
        o->obsolete_part_lifetime_s = e->lifetime_s;
}

/* the engine of w->db with a tier (the environment's spec) */
static int t_open(const where *w, const eopts *e, tdb *d)
{
    tsdb_options o;
    opts_of(e, &o);
    d->t = NULL;
    d->db = NULL;
    int rc = tier_open(w->db, &o, &d->t);
    if (rc)
        return rc;
    tier_want(d->t, 0);
    rc = eng_open(w->db, &o, &d->db);
    tier_want(NULL, 0);
    if (rc) {
        tier_put(d->t);
        d->t = NULL;
        d->db = NULL;
    }
    return rc;
}

static int t_close(tdb *d)
{
    int rc = d->db ? eng_close(d->db) : 0;
    if (d->t)
        tier_put(d->t);
    d->db = NULL;
    d->t = NULL;
    return rc;
}

/* the oracle: an engine without a tier in w->root/oracle */
static eng *o_open(const where *w, const eopts *e)
{
    char p[PATH_MAX + 16];
    snprintf(p, sizeof p, "%s/oracle", w->root);
    mkdir(p, 0755);
    tsdb_options o;
    opts_of(e, &o);
    eng *db = NULL;
    CHECK(eng_open(p, &o, &db) == 0);
    return db;
}

static size_t chunk_files;
static int count_fn(const char *path, const struct stat *st, int type, struct FTW *f)
{
    (void)st;
    const char *b = path + f->base;
    if (type == FTW_F && strcmp(b, "META") && strcmp(b, "EPOCH") && strcmp(b, "LOCK") && strcmp(b, "SCRUB") &&
        strcmp(b, "SCRUB.tmp") && strcmp(b, "DISK") && strncmp(b, "PROBE", 5) && strncmp(b, "tmp_", 4))
        chunk_files++;
    return 0;
}

/* chunk files in the three stores (META, EPOCH and the lock left out) */
static size_t chunks(const where *w)
{
    chunk_files = 0;
    for (int i = 0; i < 3; i++)
        nftw(w->st[i], count_fn, 16, FTW_PHYS);
    return chunk_files;
}

static size_t count_names(const char *dir, const char *prefix, const char *suffix)
{
    DIR *d = opendir(dir);
    if (!d)
        return 0;
    size_t n = 0, ls = strlen(suffix);
    for (struct dirent *e; (e = readdir(d));) {
        size_t l = strlen(e->d_name);
        if (!strncmp(e->d_name, prefix, strlen(prefix)) && l >= ls && !strcmp(e->d_name + l - ls, suffix))
            n++;
    }
    closedir(d);
    return n;
}

/* ------------------------------------------------------------ rows and the comparison */

enum { NOISY = 99 }; /* write_rows' salt for values that hardly compress */
static void write_rows(eng *db, uint32_t s, int64_t t0, int n, int64_t step, int salt)
{
    int64_t ts[512];
    float v[512];
    for (int i = 0; i < n; i += 512) {
        int k = n - i < 512 ? n - i : 512;
        for (int j = 0; j < k; j++)
            ts[j] = t0 + (int64_t)(i + j) * step,
            v[j] = salt == NOISY ? (float)(((uint32_t)(i + j) * 2654435761u >> 9) % 1000003) / 7
                                 : (float)((t0 / 1000 + i + j + salt * 7919) % 1009);
        CHECK(eng_insert_series(db, TSDB_FLOAT32, s, ts, v, (size_t)k) == 0);
    }
}

typedef struct {
    size_t n;
    double sum;
    uint64_t h;
} acc;

static int acc_fn(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    acc *a = ctx;
    for (size_t i = 0; i < n; i++) {
        float f = ((const float *)v)[i];
        uint32_t b;
        memcpy(&b, &f, 4);
        a->sum += f;
        a->h += ((uint64_t)ts[i] * 0x9E3779B97F4A7C15ull) ^ ((uint64_t)b * 0xC2B2AE3D27D4EB4Full);
    }
    a->n += n;
    return 0;
}

static acc digest(eng *db, const char *name)
{
    acc r = {0, 0, 0};
    uint32_t s;
    if (eng_series_lookup(db, name, &s) != 0)
        return r;
    CHECK(eng_query_raw_ex(db, s, INT64_MIN + 1, INT64_MAX, false, 0, acc_fn, &r) == 0);
    return r;
}

static bool same(acc a, acc b) { return a.n == b.n && a.sum == b.sum && a.h == b.h; }

/* the listed parts of key, referenced (the caller unrefs) */
static size_t key_parts(eng *db, int64_t key, part **out, size_t cap)
{
    size_t n = 0;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts && n < cap; i++)
        if (db->parts[i]->partition == key) {
            part_ref(db->parts[i]);
            out[n++] = db->parts[i];
        }
    pthread_mutex_unlock(&db->lock);
    return n;
}

static void unref_all(part **p, size_t n)
{
    for (size_t i = 0; i < n; i++)
        part_unref(p[i]);
}

/* listed parts of key: how many, and how many of them .ec */
static void key_count(eng *db, int64_t key, size_t *all, size_t *ec)
{
    *all = *ec = 0;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        if (db->parts[i]->partition == key) {
            (*all)++;
            *ec += part_is_ec(db->parts[i]);
        }
    pthread_mutex_unlock(&db->lock);
}

static int settle_key(eng *db, int64_t key, size_t *settled)
{
    part *p[64];
    size_t n = key_parts(db, key, p, 64);
    int rc = eng_settle(db, key, p, n, settled);
    unref_all(p, n);
    return rc;
}

/* waits up to ms for key to be all .ec (at least one part); whether it is */
static bool wait_settled(eng *db, int64_t key, int ms)
{
    for (int i = 0; i < ms / 10; i++) {
        size_t a, e;
        key_count(db, key, &a, &e);
        if (a && a == e)
            return true;
        sleep_ms(10);
    }
    return false;
}

/* waits for `rounds` more rounds of the settle thread */
static void wait_rounds(int rounds)
{
    uint64_t r0 = atomic_load(&settle_rounds);
    for (int i = 0; i < 1000 && atomic_load(&settle_rounds) < r0 + (uint64_t)rounds; i++)
        sleep_ms(10);
    CHECK(atomic_load(&settle_rounds) >= r0 + (uint64_t)rounds);
}

/* ------------------------------------------------------------ basic */

static void basic_case(void)
{
    where w;
    fresh("basic", &w);
    tier_env(&w, 3600, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    eng *o = o_open(&w, &e);
    if (!d.db || !o)
        return;
    for (int k = 0; k < 2; k++) {
        eng *db = k ? o : d.db;
        uint32_t s;
        CHECK(eng_series_ex(db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &s) == 0);
        write_rows(db, s, 0, 20000, 2000, 0); /* day 0, part A */
        write_rows(db, s, DAY, 20000, 2000, 0);
        CHECK(eng_flush(db) == 0);
        write_rows(db, s, 0, 20000, 2000, 1); /* the same keys again, other values: part B wins over A */
        CHECK(eng_flush(db) == 0);
    }
    acc want = digest(o, "s");
    CHECK(want.n == 40000 && same(digest(d.db, "s"), want));
    part *p[8];
    size_t n = key_parts(d.db, 0, p, 8);
    CHECK(n == 2);
    if (n == 2) {
        part *a = p[0]->max_block < p[1]->max_block ? p[0] : p[1], *b = a == p[0] ? p[1] : p[0];
        /* the newer part first: as an .ec part it must still rank above A */
        uint64_t bh = xxh64(b->map, b->map_len, 0), bl = b->map_len, bmin = b->min_block, bmax = b->max_block;
        int64_t t0 = eng_now_ms(d.db);
        size_t got = 0;
        CHECK(eng_settle(d.db, 0, &b, 1, &got) == 0 && got == 1);
        int64_t t1 = eng_now_ms(d.db);
        CHECK(same(digest(d.db, "s"), want));
        /* its record: what the coarse pace counts from, D4's epoch, and the object's length and hash */
        part *q[8];
        size_t nq = key_parts(d.db, 0, q, 8), found = 0;
        for (size_t i = 0; i < nq; i++) {
            struct ecpart *ep = atomic_load(&q[i]->ec);
            if (!ep || q[i]->max_block != bmax)
                continue;
            found++;
            const ec_record *r = &ep->rec;
            CHECK(r->settle_ms >= t0 && r->settle_ms <= t1);
            CHECK(r->writer_epoch == 1);
            CHECK(r->key == 0 && r->min_block == bmin && r->max_block == bmax);
            CHECK(r->object_len == bl);
            CHECK(r->object_xxh64 == bh);
            CHECK(r->class_check == EC_CLS_PASSED);
        }
        CHECK(found == 1);
        unref_all(q, nq);
        CHECK(eng_settle(d.db, 0, &a, 1, &got) == 0 && got == 1);
        CHECK(same(digest(d.db, "s"), want));
        unref_all(p, n);
    }
    size_t all, ec;
    key_count(d.db, 0, &all, &ec);
    CHECK(all == 2 && ec == 2);
    CHECK(settle_key(d.db, 0, NULL) == TSDB_ERR_NOTFOUND); /* nothing left to settle */
    size_t got = 0;
    CHECK(settle_key(d.db, 1, &got) == 0 && got == 1);
    CHECK(same(digest(d.db, "s"), want));
    CHECK(count_names(w.db, "", ".ec") == 3);
    CHECK(chunks(&w) >= 6); /* three objects, at least k' + m = 2 positions each */
    /* newer rows over a settled key still win */
    uint32_t s;
    for (int k = 0; k < 2; k++) {
        eng *db = k ? o : d.db;
        CHECK(eng_series_lookup(db, "s", &s) == 0);
        write_rows(db, s, 5000, 1000, 4000, 2);
        CHECK(eng_flush(db) == 0);
    }
    want = digest(o, "s");
    CHECK(same(digest(d.db, "s"), want));
    CHECK(t_close(&d) == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db) {
        CHECK(same(digest(d.db, "s"), want));
        key_count(d.db, 1, &all, &ec);
        CHECK(all == 1 && ec == 1);
    }
    CHECK(t_close(&d) == 0);
    eng_close(o);
    printf("  basic: a key settled part by part (newer first) and whole, nothing left, v8 skipped, reopen: queries "
           "equal the oracle\n");
}

/* ------------------------------------------------------------ damage */

/* the file offset of a value byte of granule i of p */
static uint64_t gran_byte(const part *p, uint32_t i)
{
    granule g;
    gx_load(p, i, GW_LOC | GW_TIME, &g);
    return g.off + g.ts_len + g.val_len / 2;
}

static void flip(const char *dir, const char *name, uint64_t off)
{
    char path[PATH_MAX + 128];
    snprintf(path, sizeof path, "%s/%s", dir, name);
    int fd = open(path, O_RDWR);
    CHECK(fd >= 0);
    uint8_t b = 0;
    CHECK(pread(fd, &b, 1, (off_t)off) == 1);
    b ^= 0x5a;
    CHECK(pwrite(fd, &b, 1, (off_t)off) == 1);
    close(fd);
}

static void corrupt_case(void)
{
    where w;
    fresh("corrupt", &w);
    tier_env(&w, 3600, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 30000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    part *p[4];
    size_t n = key_parts(d.db, 0, p, 4);
    CHECK(n == 1 && p[0]->ng >= 3);
    if (n == 1) {
        flip(w.db, p[0]->name, gran_byte(p[0], 2));
        uint64_t f0 = atomic_load(&settle_failed);
        CHECK(eng_settle(d.db, 0, p, 1, NULL) == TSDB_ERR_CORRUPT);
        CHECK(atomic_load(&settle_failed) == f0 + 1);
        CHECK(atomic_load(&p[0]->damaged));
        CHECK(!p[0]->settling);
        CHECK(eng_settle(d.db, 0, p, 1, NULL) == TSDB_ERR_NOTFOUND); /* damaged: skipped */
    }
    unref_all(p, n);
    CHECK(count_names(w.db, "", ".ec") == 0);
    CHECK(count_names(w.db, "tmp_", "") == 0);
    CHECK(chunks(&w) == 0);
    t_close(&d);
    printf("  corrupt: a granule's crc fails in the source: CORRUPT, the part damaged, no .ec, no chunk\n");
}

static _Atomic(const char *) flip_dir;
static _Atomic uint64_t flip_off;
static atomic_int flip_done;
static char flip_name[96];

static void flip_hook(eng *db, const part *p, uint64_t stripe)
{
    (void)db;
    if (stripe == 0 && !strcmp(p->name, flip_name) && atomic_exchange(&flip_done, 1) == 0)
        flip(atomic_load(&flip_dir), flip_name, atomic_load(&flip_off));
}

static void flip_case(void)
{
    where w;
    fresh("flip", &w);
    tier_env(&w, 3600, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 30000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    acc want = digest(d.db, "s");
    part *p[4];
    size_t n = key_parts(d.db, 0, p, 4);
    CHECK(n == 1);
    if (n == 1) {
        snprintf(flip_name, sizeof flip_name, "%s", p[0]->name);
        atomic_store(&flip_dir, w.db);
        atomic_store(&flip_off, gran_byte(p[0], 1));
        atomic_store(&flip_done, 0);
        atomic_store(&settle_fill_hook, flip_hook);
        int rc = eng_settle(d.db, 0, p, 1, NULL);
        atomic_store(&settle_fill_hook, NULL);
        CHECK(atomic_load(&flip_done) == 1);
        /* one pass: what was checked is what was encoded, so the settle swaps and its object holds the rows as
         * they were; settletwopass encodes the flipped byte that its check never saw */
        CHECK(rc == 0);
        if (rc == 0)
            CHECK(same(digest(d.db, "s"), want));
    }
    unref_all(p, n);
    CHECK(t_close(&d) == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db)
        CHECK(same(digest(d.db, "s"), want));
    t_close(&d);
    printf("  flip: a byte of the map changed after the stripe was copied: the object holds the checked bytes\n");
}

/* ------------------------------------------------------------ stores DOWN */

/* ------------------------------------------------------------ each check before the encode, on its own */

static _Atomic(const char *) plant_dir;
static _Atomic uint64_t plant_off, plant_stripe;
static atomic_int plant_done;
static char plant_name[96];

/* flips the byte at plant_off of plant_name once, at the hook's stripe plant_stripe */
static void plant_hook(eng *db, const part *p, uint64_t stripe)
{
    (void)db;
    if (stripe == atomic_load(&plant_stripe) && !strcmp(p->name, plant_name) && atomic_exchange(&plant_done, 1) == 0)
        flip(atomic_load(&plant_dir), plant_name, atomic_load(&plant_off));
}

static void plant(const where *w, const part *p, uint64_t stripe, uint64_t off)
{
    snprintf(plant_name, sizeof plant_name, "%s", p->name);
    atomic_store(&plant_dir, w->db);
    atomic_store(&plant_off, off);
    atomic_store(&plant_stripe, stripe);
    atomic_store(&plant_done, 0);
    atomic_store(&settle_fill_hook, plant_hook);
}

/* eng_settle of key's one part: rc, and on a failure the key holds no .ec part and no chunk was named: each check
 * fails the fill, before the encode finishes (ec_index_write's own hash check comes after the chunks were put, so a
 * check that lets the damage through to it is caught here) */
static void settle_expect(const where *w, eng *db, int64_t key, int want, const char *what)
{
    part *p[4];
    size_t n = key_parts(db, key, p, 4);
    CHECK(n == 1);
    size_t c0 = chunks(w);
    int rc = n == 1 ? eng_settle(db, key, p, 1, NULL) : -999;
    atomic_store(&settle_fill_hook, NULL);
    if (rc != want) {
        fprintf(stderr, "FAIL %s: eng_settle %d, not %d\n", what, rc, want);
        failures++;
    }
    unref_all(p, n);
    if (want != 0) {
        size_t all, ec, c1 = chunks(w);
        key_count(db, key, &all, &ec);
        CHECK(ec == 0);
        if (c1 != c0) {
            fprintf(stderr, "FAIL %s: %zu chunks named before the settle failed (not in the fill)\n", what, c1 - c0);
            failures++;
        }
    }
}

/* the fill's streaming xxh64 against xxh64 over every length up to 300 (each tail of 8, 4 and single bytes) and
 * random splits, pieces of 0 bytes included: the .ec record keeps it as the object's hash */
static void hash_case(void)
{
    enum { N = 300 };
    uint8_t buf[N];
    uint64_t r = 0x9e3779b97f4a7c15ull;
    for (int i = 0; i < N; i++) {
        r = r * 6364136223846793005ull + 1442695040888963407ull;
        buf[i] = (uint8_t)(r >> 56);
    }
    size_t bad = 0;
    for (size_t len = 0; len <= N; len++) {
        size_t one = len;
        if (settle_xxh64_pieces(buf, &one, 1) != xxh64(buf, len, 0))
            bad++;
        for (int t = 0; t < 20; t++) {
            size_t lens[16], n = 0, left = len;
            while (left && n < 15) {
                r = r * 6364136223846793005ull + 1442695040888963407ull;
                size_t k = (size_t)(r >> 33) % (left + 1) / (t & 1 ? 1 : 4);
                lens[n++] = k;
                left -= k;
            }
            lens[n++] = left;
            if (settle_xxh64_pieces(buf, lens, n) != xxh64(buf, len, 0))
                bad++;
        }
    }
    if (bad) {
        fprintf(stderr, "FAIL the streaming xxh64 differs from xxh64 in %zu of %d cases\n", bad, 21 * (N + 1));
        failures++;
    }
    printf("  hash: the streaming xxh64 equals xxh64 at every length up to %d and any split\n", N);
}

static void checks_case(void)
{
    where w;
    fresh("checks", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000); /* nothing due: only the calls below settle */
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    eng *db = d.db;
    enum { KEYS = 7 };
    uint32_t s;
    CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
    for (int k = 0; k < KEYS; k++)
        write_rows(db, s, k * DAY, 200000, 200, NOISY); /* about 750 KB a key: several stripes */
    CHECK(eng_flush(db) == 0);
    CHECK(eng_optimize(db) == 0);
    part *p[KEYS][4];
    for (int k = 0; k < KEYS; k++) {
        size_t n = key_parts(db, k, p[k], 4);
        CHECK(n == 1);
        if (n != 1) {
            t_close(&d);
            return;
        }
        chunk_geom g;
        CHECK(chunk_geom_derive(&g, 2, 1, p[k][0]->map_len) == 0 && g.k == 2);
        CHECK(p[k][0]->map_len > (uint64_t)g.k * g.cell); /* more than one stripe */
    }
    const uint64_t foot_rows = offsetof(part_footer, rows) + 7;
    /* 0: a footer byte flipped before the settle: the hash the open checked fails (indexhash) */
    part *x = p[0][0];
    flip(w.db, x->name, x->map_len - sizeof(part_footer) + foot_rows);
    settle_expect(&w, db, 0, TSDB_ERR_CORRUPT, "a footer byte flipped");
    /* 1: the same, with the file's footer hash made to match: only the open's hash tells (openhash) */
    x = p[1][0];
    uint64_t fo = x->map_len - sizeof(part_footer);
    flip(w.db, x->name, fo + foot_rows);
    const uint8_t *m = x->map;
    uint64_t h = xxh64(m, sizeof(part_header), 0);
    h = xxh64(m + x->index_off, x->index_len, h);
    if (fo > x->index_off + x->index_len)
        h = xxh64(m + x->index_off + x->index_len, fo - x->index_off - x->index_len, h);
    h = xxh64(m + fo, offsetof(part_footer, index_hash), h);
    char path[PATH_MAX + 128];
    snprintf(path, sizeof path, "%s/%s", w.db, x->name);
    int fd = open(path, O_RDWR);
    CHECK(fd >= 0 && pwrite(fd, &h, sizeof h, (off_t)(fo + offsetof(part_footer, index_hash))) == sizeof h);
    if (fd >= 0)
        close(fd);
    settle_expect(&w, db, 1, TSDB_ERR_CORRUPT, "a footer byte flipped and its hash rewritten");
    /* 2: a header byte flipped after the early copy, before the first stripe (hdrcmp) */
    plant(&w, p[2][0], SETTLE_HOOK_PREPARED, offsetof(part_header, wal_seq) + 7);
    settle_expect(&w, db, 2, TSDB_ERR_CORRUPT, "the header changed after its check");
    /* 3: a footer byte flipped after the first stripe was copied: the last stripe's copy differs (tailcmp) */
    x = p[3][0];
    plant(&w, x, 0, x->map_len - sizeof(part_footer) + foot_rows);
    settle_expect(&w, db, 3, TSDB_ERR_CORRUPT, "the footer changed after its check");
    /* 4: a byte flipped in the second stripe's share of the granule that straddles the first stripe edge (straddle) */
    x = p[4][0];
    chunk_geom g;
    CHECK(chunk_geom_derive(&g, 2, 1, x->map_len) == 0);
    uint64_t edge = (uint64_t)g.k * g.cell, at = 0;
    for (uint32_t i = 0; i < x->ng && !at; i++) {
        granule gr;
        gx_load(x, i, GW_LOC | GW_TIME, &gr);
        if (gr.off < edge && gr.off + gr.ts_len + gr.val_len > edge + 1)
            at = gr.off + gr.ts_len + gr.val_len - 1;
    }
    CHECK(at > edge);
    if (at)
        flip(w.db, x->name, at);
    settle_expect(&w, db, 4, TSDB_ERR_CORRUPT, "a straddling granule's second half flipped");
    /* 5: a part in a merge is refused before anything is encoded (nomerging: the swap's own check catches it after
     * a whole encode and put, STOPPED) */
    size_t c0 = chunks(&w);
    pthread_mutex_lock(&db->lock);
    p[5][0]->merging = true;
    pthread_mutex_unlock(&db->lock);
    settle_expect(&w, db, 5, TSDB_ERR_NOTFOUND, "a part in a merge");
    pthread_mutex_lock(&db->lock);
    p[5][0]->merging = false;
    pthread_mutex_unlock(&db->lock);
    CHECK(chunks(&w) == c0);
    /* 6 and 5: the same parts untouched settle */
    settle_expect(&w, db, 5, 0, "an untouched part");
    settle_expect(&w, db, 6, 0, "an untouched part");
    for (int k = 0; k < KEYS; k++)
        unref_all(p[k], 1);
    CHECK(count_names(w.db, "", ".ec") == 2);
    t_close(&d);
    printf("  checks: each check before the encode on its own (the open's hash, the footer's, the header and tail "
           "copies, a straddling granule) aborts; a merging part is refused before the encode\n");
}

/* ------------------------------------------------------------ a class contradiction */

static void class_case(void)
{
    where w;
    fresh("class", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 1};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    eng *db = d.db;
    uint32_t a, b;
    CHECK(eng_series(db, "a", TSDB_FLOAT32, &a) == 0 && eng_series(db, "b", TSDB_FLOAT32, &b) == 0);
    int64_t t0 = 0, t1 = 0; /* class 0 from 0 (a fresh series this slow would be classed coarser) */
    CHECK(eng_class_switch(db, a, 0, &t0) == 0 && eng_class_switch(db, b, 0, &t1) == 0 && t0 == 0 && t1 == 0);
    write_rows(db, a, 0, 20000, 2000, 0);
    write_rows(db, b, 2 * DAY, 20000, 2000, 0);
    CHECK(eng_flush(db) == 0);
    int64_t ka = partition_of(db, a, 0), kb = partition_of(db, b, 2 * DAY);
    CHECK(partition_class(db, ka) == 0 && partition_class(db, kb) == 0);
    /* a's rows all lie in class 1 by the history: the granules' bounds say so (noclass) */
    CHECK(cls_test_apply(db, a, 0, 1) == 0);
    settle_expect(&w, db, ka, TSDB_ERR_CORRUPT, "a series in another class");
    /* b is class 1 for 10 s inside its first granule, class 0 at both ends: only its decoded rows say so
     * (judgerows) */
    CHECK(cls_test_apply(db, b, 2 * DAY + 10000, 1) == 0 && cls_test_apply(db, b, 2 * DAY + 20000, 0) == 0);
    settle_expect(&w, db, kb, TSDB_ERR_CORRUPT, "rows of another class inside a granule");
    CHECK(count_names(w.db, "", ".ec") == 0);
    CHECK(chunks(&w) == 0);
    t_close(&d);
    printf("  class: a part that CLASSES contradicts (whole granules, rows inside one) aborts with no .ec\n");
}

static void down_case(void)
{
    where w;
    fresh("down", &w);
    tier_env(&w, 1, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 5000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    acc want = digest(d.db, "s");
    CHECK(t_close(&d) == 0);
    char away[PATH_MAX + 16];
    snprintf(away, sizeof away, "%s.away", w.st[2]);
    CHECK(rename(w.st[2], away) == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db) {
        CHECK(settle_key(d.db, 0, NULL) == TSDB_ERR_UNAVAILABLE);
        atomic_store(&NOW, 30 * DAY); /* due, but the thread must not try */
        uint64_t f0 = atomic_load(&settle_failed), d0 = atomic_load(&settle_done);
        wait_rounds(5);
        CHECK(atomic_load(&settle_failed) == f0 && atomic_load(&settle_done) == d0);
        CHECK(same(digest(d.db, "s"), want));
        size_t all, ec;
        key_count(d.db, 0, &all, &ec);
        CHECK(ec == 0);
    }
    t_close(&d);
    CHECK(rename(away, w.st[2]) == 0);
    CHECK(chunks(&w) == 0);
    printf("  down: a store moved away: UNAVAILABLE, and the thread settles nothing\n");
}

/* ------------------------------------------------------------ the policy */

static void policy_case(void)
{
    /* a day key with merges on: due once its end is grace_s old and no merge of it is selectable */
    where w;
    fresh("policy", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 1, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 20000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, s, 1000, 20000, 2000, 1);
    CHECK(eng_flush(d.db) == 0);
    acc want = digest(d.db, "s");
    atomic_store(&NOW, DAY + HOUR - 60000); /* a minute short of grace */
    wait_rounds(5);
    size_t all, ec;
    key_count(d.db, 0, &all, &ec);
    CHECK(ec == 0);
    atomic_store(&NOW, DAY + HOUR + 1);
    CHECK(wait_settled(d.db, 0, 20000));
    key_count(d.db, 0, &all, &ec);
    CHECK(all == 1 && ec == 1); /* merged first, into one */
    CHECK(same(digest(d.db, "s"), want));
    t_close(&d);

    /* D11: no merge thread, nothing selectable: a day key settles after grace_s all the same; never while the day
     * still takes rows (NOW past its start + grace_s), never with a damaged part in the key */
    fresh("nomerge", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    e.merge_threads = 0;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    for (int k = 0; k < 2; k++) {
        write_rows(d.db, s, k * DAY, 5000, 2000, 0);
        CHECK(eng_flush(d.db) == 0);
        write_rows(d.db, s, k * DAY + 1000, 5000, 2000, 1);
        CHECK(eng_flush(d.db) == 0);
    }
    part *p[4];
    size_t n = key_parts(d.db, 1, p, 4);
    CHECK(n == 2);
    if (n)
        atomic_store(&p[0]->damaged, true);
    unref_all(p, n);
    atomic_store(&NOW, 3 * HOUR);
    wait_rounds(5);
    key_count(d.db, 0, &all, &ec);
    CHECK(all == 2 && ec == 0);
    atomic_store(&NOW, 2 * DAY + HOUR + 1);
    CHECK(wait_settled(d.db, 0, 20000));
    key_count(d.db, 0, &all, &ec);
    CHECK(all == 2 && ec == 2);
    wait_rounds(5);
    key_count(d.db, 1, &all, &ec);
    CHECK(all == 2 && ec == 0);
    t_close(&d);

    /* a merge thread whose idle round is far off: two level-0 parts are still to be rewritten, so the key waits
     * (settlebusy settles it) */
    fresh("busy", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    e.merge_threads = 1;
    e.idle = 1000000;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 5000, 2000, 0);
    write_rows(d.db, s, DAY, 5000, 2000, 0); /* key 1: one level-0 part, which an idle round rewrites alone */
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, s, 1000, 5000, 2000, 1);
    CHECK(eng_flush(d.db) == 0);
    atomic_store(&NOW, 30 * DAY);
    wait_rounds(10);
    key_count(d.db, 0, &all, &ec);
    CHECK(all == 2 && ec == 0);
    key_count(d.db, 1, &all, &ec);
    CHECK(all == 1 && ec == 0);
    t_close(&d);

    /* merge_idle_s = -1: no part is rewritten alone and nothing merged as idle, so nothing is waited for */
    fresh("noidle", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    e.idle = -1;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 5000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, s, 1000, 5000, 2000, 1);
    CHECK(eng_flush(d.db) == 0);
    atomic_store(&NOW, 30 * DAY);
    CHECK(wait_settled(d.db, 0, 20000));
    t_close(&d);
    printf("  policy: a day key settles after grace_s and its merges, not before, never with a merge selectable or a "
           "damaged part; without merges (threads 0, idle off) it settles\n");
}

static void coarse_case(void)
{
    where w;
    fresh("coarse", &w);
    tier_env(&w, 4 * 86400, 7 * 86400, 0); /* grace 4 days: the first settle comes after coarse_s from 0 */
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 1};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    int64_t t0 = 0;
    CHECK(eng_class_switch(d.db, s, 1, &t0) == 0);
    write_rows(d.db, s, 0, 2000, 10000, 0); /* day 0: part 1 */
    CHECK(eng_flush(d.db) == 0);
    /* Nothing is due at 1000, part 1 alone included: two rounds run to the end any settle a round picks (it runs its
     * settle inside the round). Without this check coarsewhole, which picks part 1 here, is caught only when no round
     * falls between the two flushes: a record written after NOW moves on to 8 days holds the key back until 15 days,
     * which the checks below cannot tell from a right settle of part 1 (gate under load, 2026-11-21). */
    size_t all0, ec0;
    wait_rounds(2);
    key_count(d.db, 1, &all0, &ec0);
    CHECK(all0 == 1 && ec0 == 0);
    write_rows(d.db, s, 5 * DAY, 2000, 10000, 1); /* day 5, the same week: part 2 */
    CHECK(eng_flush(d.db) == 0);
    acc want = digest(d.db, "s");
    part *p[4];
    size_t n = key_parts(d.db, 1, p, 4);
    CHECK(n == 2);
    unref_all(p, n);
    if (n != 2) {
        t_close(&d);
        return;
    }
    wait_rounds(2);
    key_count(d.db, 1, &all0, &ec0);
    CHECK(all0 == 2 && ec0 == 0);
    atomic_store(&NOW, 8 * DAY); /* part 1 is due, part 2 is not */
    for (int i = 0; i < 2000; i++) {
        size_t all, ec;
        key_count(d.db, 1, &all, &ec);
        if (ec)
            break;
        sleep_ms(10);
    }
    wait_rounds(5);
    size_t all, ec;
    key_count(d.db, 1, &all, &ec);
    CHECK(all == 2 && ec == 1); /* coarsewhole settles both */
    CHECK(same(digest(d.db, "s"), want));
    atomic_store(&NOW, 11 * DAY); /* part 2 due now, but the last settle (at 8 days) is less than coarse_s old */
    wait_rounds(5);
    key_count(d.db, 1, &all, &ec);
    CHECK(ec == 1);
    CHECK(t_close(&d) == 0);
    CHECK(t_open(&w, &e, &d) == 0); /* a restart remembers it through the .ec record's settle time */
    if (!d.db)
        return;
    wait_rounds(5);
    key_count(d.db, 1, &all, &ec);
    CHECK(all == 2 && ec == 1);
    atomic_store(&NOW, 15 * DAY + 1000);
    CHECK(wait_settled(d.db, 1, 20000));
    CHECK(same(digest(d.db, "s"), want));
    t_close(&d);
    printf("  coarse: a class-1 key part by part, not again within coarse_s, also across a restart\n");
}

static void backoff_case(void)
{
    where w;
    fresh("backoff", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 5000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0); /* level 1: no merge selectable */
    /* puts fail while the volume's directories in the stores are read-only (an object takes k' + m of the three) */
    char vd[3][PATH_MAX + 16];
    struct stat sb[3];
    bool have = true;
    for (int i = 0; i < 3; i++) {
        snprintf(vd[i], sizeof vd[i], "%s/s0", w.st[i]);
        have &= stat(vd[i], &sb[i]) == 0;
    }
    CHECK(have);
    for (int i = 0; have && i < 3; i++)
        CHECK(chmod(vd[i], 0555) == 0);
    uint64_t f0 = atomic_load(&settle_failed);
    atomic_store(&NOW, 3 * DAY);
    for (int i = 0; i < 2000 && atomic_load(&settle_failed) == f0; i++)
        sleep_ms(10);
    CHECK(atomic_load(&settle_failed) == f0 + 1);
    wait_rounds(1); /* the round that failed has stamped its wait (at its end) before the clock moves */
    for (int i = 0; have && i < 3; i++)
        CHECK(chmod(vd[i], sb[i].st_mode & 07777) == 0);
    atomic_store(&NOW, 3 * DAY + HOUR - 1000); /* within the hour: left alone */
    wait_rounds(5);
    size_t all, ec;
    key_count(d.db, 0, &all, &ec);
    CHECK(ec == 0 && atomic_load(&settle_failed) == f0 + 1);
    atomic_store(&NOW, 3 * DAY + HOUR + 1000);
    CHECK(wait_settled(d.db, 0, 20000));
    /* a transient refusal (a store or position not UP, the ISR below min_isr, deposed: UNAVAILABLE) is no fault of the
     * key: it is tried again after ECPOLICY_RETRY_MS, never an hour later (backoffhour: the hour) */
    atomic_store(&settle_test_fail_rc, TSDB_ERR_UNAVAILABLE);
    atomic_store(&settle_test_fail_skip, 0);
    atomic_store(&settle_test_fail_at, SETTLE_FAIL_PUT);
    f0 = atomic_load(&settle_failed);
    write_rows(d.db, s, DAY + 1000, 5000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0);
    for (int i = 0; i < 2000 && atomic_load(&settle_failed) == f0; i++)
        sleep_ms(10);
    CHECK(atomic_load(&settle_failed) == f0 + 1);
    CHECK(atomic_load(&settle_test_fail_at) == SETTLE_FAIL_NONE); /* taken */
    wait_rounds(5); /* the clock stands: not yet */
    key_count(d.db, 1, &all, &ec);
    CHECK(all > 0 && ec == 0 && atomic_load(&settle_failed) == f0 + 1);
    /* refused again in a row: the wait doubles (2 x ECPOLICY_RETRY_MS from the second refusal) */
    atomic_store(&settle_test_fail_at, SETTLE_FAIL_PUT);
    int64_t t1 = atomic_load(&NOW) + ECPOLICY_RETRY_MS + 1000;
    atomic_store(&NOW, t1);
    for (int i = 0; i < 2000 && atomic_load(&settle_failed) == f0 + 1; i++)
        sleep_ms(10);
    CHECK(atomic_load(&settle_failed) == f0 + 2);
    CHECK(atomic_load(&settle_test_fail_at) == SETTLE_FAIL_NONE);
    wait_rounds(1);
    atomic_store(&NOW, t1 + ECPOLICY_RETRY_MS + 1000); /* past the first wait, not the doubled one */
    wait_rounds(5);
    key_count(d.db, 1, &all, &ec);
    CHECK(all > 0 && ec == 0 && atomic_load(&settle_failed) == f0 + 2);
    atomic_store(&NOW, t1 + 2 * ECPOLICY_RETRY_MS + 1000);
    CHECK(wait_settled(d.db, 1, 20000));
    /* a real failure (CORRUPT) keeps the hour, past the transient cap too */
    atomic_store(&settle_test_fail_rc, TSDB_ERR_CORRUPT);
    atomic_store(&settle_test_fail_at, SETTLE_FAIL_PUT);
    f0 = atomic_load(&settle_failed);
    int64_t t2 = atomic_load(&NOW);
    write_rows(d.db, s, 2 * DAY + 1000, 5000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0);
    for (int i = 0; i < 2000 && atomic_load(&settle_failed) == f0; i++)
        sleep_ms(10);
    CHECK(atomic_load(&settle_failed) == f0 + 1);
    wait_rounds(1);
    atomic_store(&NOW, t2 + ECPOLICY_RETRY_MAX_MS + 1000);
    wait_rounds(5);
    key_count(d.db, 2, &all, &ec);
    CHECK(all > 0 && ec == 0 && atomic_load(&settle_failed) == f0 + 1);
    atomic_store(&NOW, t2 + HOUR + 1000);
    CHECK(wait_settled(d.db, 2, 20000));
    atomic_store(&settle_test_fail_rc, 0);
    atomic_store(&settle_test_fail_at, SETTLE_FAIL_NONE);
    t_close(&d);
    printf("  backoff: a failed settle (IO, CORRUPT) is not retried within the hour, then is; a transient refusal "
           "(UNAVAILABLE) is retried after seconds, the wait doubling while it is refused\n");
}

static void eager_case(void)
{
    enum { KEYS = 34 };
    where w;
    fresh("eager", &w);
    tier_env(&w, 1, 86400, 1);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    for (int k = 0; k < KEYS; k++)
        write_rows(d.db, s, k * DAY, 500, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    acc want = digest(d.db, "s");
    atomic_store(&NOW, 100 * DAY);
    wait_rounds(5); /* level 0 and small: not yet */
    CHECK(count_names(w.db, "", ".ec") == 0);
    CHECK(eng_optimize(d.db) == 0); /* a merge round on every key */
    for (int i = 0; i < 2000 && count_names(w.db, "", ".ec") < 30; i++)
        sleep_ms(10);
    wait_rounds(5);
    CHECK(count_names(w.db, "", ".ec") == ECPOLICY_EAGER_PER_MIN); /* the minute's budget */
    atomic_store(&NOW, 100 * DAY + 61000);
    for (int i = 0; i < 2000 && count_names(w.db, "", ".ec") < KEYS; i++)
        sleep_ms(10);
    CHECK(count_names(w.db, "", ".ec") == KEYS);
    CHECK(same(digest(d.db, "s"), want));
    write_rows(d.db, s, 100 * DAY + 60000, 500, 2, 0); /* its newest row less than grace_s old */
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0);
    wait_rounds(5);
    CHECK(count_names(w.db, "", ".ec") == KEYS);
    t_close(&d);
    printf("  eager: nothing before a merge round, then %d a minute\n", ECPOLICY_EAGER_PER_MIN);
}

/* ------------------------------------------------------------ close during an encode */

static atomic_int slow_started;
static void slow_hook(eng *db, const part *p, uint64_t stripe)
{
    (void)db, (void)p, (void)stripe;
    atomic_store(&slow_started, 1);
    sleep_ms(300);
}

static void close_case(void)
{
    where w;
    fresh("close", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 400000, 200, NOISY); /* about 1.5 MB: several stripes */
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0);
    acc want = digest(d.db, "s");
    atomic_store(&slow_started, 0);
    atomic_store(&settle_fill_hook, slow_hook);
    uint64_t a0 = atomic_load(&settle_abandoned), d0 = atomic_load(&settle_done);
    atomic_store(&NOW, 3 * DAY);
    for (int i = 0; i < 2000 && !atomic_load(&slow_started); i++)
        sleep_ms(10);
    CHECK(atomic_load(&slow_started));
    CHECK(eng_close(d.db) == 0); /* waits for the settle, which gives up */
    d.db = NULL;
    atomic_store(&settle_fill_hook, NULL);
    CHECK(atomic_load(&settle_abandoned) == a0 + 1 && atomic_load(&settle_done) == d0);
    t_close(&d);
    CHECK(chunks(&w) == 0); /* abandoned in the fill: no position was committed, nothing for the gc */
    atomic_store(&NOW, 1000 + 3 * DAY); /* the clock never goes back */
    CHECK(count_names(w.db, "", ".ec") == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db) {
        CHECK(same(digest(d.db, "s"), want));
        CHECK(wait_settled(d.db, 0, 20000)); /* and the next open settles it */
        CHECK(same(digest(d.db, "s"), want));
    }
    t_close(&d);
    printf("  close: an engine closed during a slow encode abandons the settle; the next open settles the key\n");
}

/* A halt (a volume about to be reopened: tsdb_volume_reopen) stops the engine's settle before it returns, as a close
 * does: a settle of the halted engine that went on would rename its sources and temporaries in a directory the new
 * engine owns. The fill sleeps 300 ms per stripe, so a halt that did not wait for the settle (nohaltstop) returns with
 * it still running. The stop order after it (settle, then the keep digest, then the parts) is the close's. */
static void halt_case(void)
{
    where w;
    fresh("halt", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 400000, 200, NOISY);
    CHECK(eng_flush(d.db) == 0);
    CHECK(eng_optimize(d.db) == 0);
    acc want = digest(d.db, "s");
    atomic_store(&slow_started, 0);
    atomic_store(&settle_fill_hook, slow_hook);
    uint64_t a0 = atomic_load(&settle_abandoned), d0 = atomic_load(&settle_done);
    atomic_store(&NOW, 3 * DAY);
    for (int i = 0; i < 2000 && !atomic_load(&slow_started); i++)
        sleep_ms(10);
    CHECK(atomic_load(&slow_started));
    eng_halt(d.db);
    bool stopped = atomic_load(&settle_abandoned) == a0 + 1 && atomic_load(&settle_done) == d0;
    if (!stopped)
        fprintf(stderr, "FAIL halt: eng_halt returned with the engine's settle still running\n");
    CHECK(stopped);
    atomic_store(&settle_fill_hook, NULL);
    CHECK(eng_close(d.db) == 0);
    d.db = NULL;
    t_close(&d);
    CHECK(chunks(&w) == 0 && count_names(w.db, "", ".ec") == 0 && count_names(w.db, "settled_", "") == 0);
    atomic_store(&NOW, 1000 + 3 * DAY);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db)
        CHECK(same(digest(d.db, "s"), want));
    t_close(&d);
    printf("  halt: a halted engine's settle is abandoned before eng_halt returns\n");
}

/* ------------------------------------------------------------ 8 writers, merges, a drop, settles */

enum { WRITERS = 8 };
typedef struct {
    eng *db;
    int id;
    unsigned seed;
    int iters;
} wctx;

static void ops(eng *db, int id, unsigned seed, int iters)
{
    char name[16];
    snprintf(name, sizeof name, "w%d", id);
    uint32_t s;
    CHECK(eng_series_ex(db, name, TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &s) == 0);
    int64_t ts[3000];
    float v[3000];
    for (int it = 0; it < iters; it++) {
        int op = rand_r(&seed) % 4, n = op == 1 ? 3000 : op == 3 ? 400 : 60;
        int64_t t0 = DAY + (int64_t)(rand_r(&seed) % (3 * 86400 - 3000)) * 1000;
        for (int j = 0; j < n; j++)
            ts[j] = t0 + (int64_t)j * 1000, v[j] = (float)(rand_r(&seed) % 100000) / 8;
        if (op == 0 || op == 1)
            CHECK(eng_insert_series(db, TSDB_FLOAT32, s, ts, v, (size_t)n) == 0);
        else if (op == 2)
            CHECK(eng_delete_range(db, s, t0, t0 + (int64_t)(rand_r(&seed) % 20000) * 1000) == 0);
        else
            CHECK(eng_replace_range(db, TSDB_FLOAT32, s, t0, t0 + (int64_t)n * 1000, ts, v, (size_t)n) == 0);
    }
}

static void *writer(void *arg)
{
    wctx *c = arg;
    ops(c->db, c->id, c->seed, c->iters);
    return NULL;
}

static void threads_case(void)
{
    where w;
    fresh("threads", &w);
    tier_env(&w, 1, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 2, .classes = 0, .wal_max_batch_rows = 1000};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    eng *o = o_open(&w, &e);
    if (!d.db || !o)
        return;
    int iters = quick ? 40 : 150;
    for (int k = 0; k < 2; k++) {
        eng *db = k ? o : d.db;
        for (int i = 0; i < WRITERS; i++) {
            char name[16];
            uint32_t s;
            snprintf(name, sizeof name, "w%d", i);
            CHECK(eng_series_ex(db, name, TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &s) == 0);
            write_rows(db, s, 0, 3000, 20000, i); /* day 0, which the drop takes */
        }
        CHECK(eng_flush(db) == 0);
    }
    CHECK(settle_key(d.db, 0, NULL) == 0); /* the drop meets an .ec key */
    atomic_store(&NOW, 30 * DAY); /* the thread settles too, wherever no merge is selectable */
    pthread_t th[WRITERS];
    wctx c[WRITERS];
    for (int i = 0; i < WRITERS; i++) {
        c[i] = (wctx){d.db, i, 1234u + (unsigned)i * 77u, iters};
        CHECK(pthread_create(&th[i], NULL, writer, &c[i]) == 0);
    }
    size_t settles = 0, stopped = 0;
    for (int r = 0; r < (quick ? 60 : 200); r++) {
        if (r == 20)
            CHECK(eng_drop_before(d.db, DAY) == 0);
        if (r % 7 == 0)
            CHECK(eng_flush(d.db) == 0);
        int64_t key = 1 + r % 3;
        int rc = settle_key(d.db, key, NULL);
        CHECK(rc == 0 || rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_STOPPED);
        settles += rc == 0;
        stopped += rc == TSDB_ERR_STOPPED;
        sleep_ms(5);
    }
    for (int i = 0; i < WRITERS; i++)
        pthread_join(th[i], NULL);
    for (int i = 0; i < WRITERS; i++)
        ops(o, i, 1234u + (unsigned)i * 77u, iters);
    CHECK(eng_drop_before(o, DAY) == 0);
    for (int k = 1; k <= 3; k++)
        settle_key(d.db, k, NULL);
    CHECK(settles > 0);
    int bad = 0;
    for (int i = 0; i < WRITERS; i++) {
        char name[16];
        snprintf(name, sizeof name, "w%d", i);
        bad += !same(digest(d.db, name), digest(o, name));
    }
    CHECK(bad == 0);
    CHECK(t_close(&d) == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db)
        for (int i = 0; i < WRITERS; i++) {
            char name[16];
            snprintf(name, sizeof name, "w%d", i);
            CHECK(same(digest(d.db, name), digest(o, name)));
        }
    t_close(&d);
    eng_close(o);
    printf("  threads: %d writers, merges, a drop, %zu settles (%zu stopped): every series equals the oracle, also "
           "after a reopen\n",
           WRITERS, settles, stopped);
}

/* ------------------------------------------------------------ crash points and power loss */

/* grace_s for the crash and power cases: the settle thread never picks (merges are off, so their two level-0 parts
 * would be due at once, D11), only the settles the case makes run */
enum { QUIET_GRACE = 315360000 };
static where BASE;
static acc BWANT;

static void make_base(void)
{
    fresh("base", &BASE);
    tier_env(&BASE, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&BASE, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    write_rows(d.db, s, 0, 20000, 2000, 0);
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, s, 1000, 20000, 2000, 1);
    CHECK(eng_flush(d.db) == 0);
    BWANT = digest(d.db, "s");
    CHECK(t_close(&d) == 0);
}

/* a copy of BASE (the database and its stores: one root) */
static void copy_base(const char *what, where *w)
{
    fresh(what, w);
    char cmd[4 * PATH_MAX];
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", w->root, BASE.root, w->root);
    CHECK(system(cmd) == 0);
}

static int child_gcpower(const where *w);
static int child_olddrop(const where *w);
static int child_settle(const char *root)
{
    where w;
    snprintf(w.root, sizeof w.root, "%s", root);
    snprintf(w.db, sizeof w.db, "%s/db", root);
    for (int i = 0; i < 3; i++)
        snprintf(w.st[i], sizeof w.st[i], "%s/st%d", root, i);
    const char *kind = getenv("TSDB_TEST_SETTLE_CHILD");
    if (kind && !strcmp(kind, "gcpower"))
        return child_gcpower(&w);
    if (kind && !strcmp(kind, "olddrop"))
        return child_olddrop(&w);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    if (t_open(&w, &e, &d) != 0)
        return 3;
    int rc = settle_key(d.db, 0, NULL);
    int crc = t_close(&d);
    return rc == 0 && crc == 0 ? 0 : 4;
}

static const char *exit_mark; /* CRASHFS_EXIT_MARK of the next child under the shim, NULL: none */
static bool no_tear;          /* the next child's power loss drops everything not synced (no CRASHFS_TEAR) */
static pid_t child_pid;       /* the last child's pid */

static int run_child(const where *w, const char *crash_at, int warmup, int seed)
{
    pid_t pid = fork();
    if (pid == 0) {
        if (crash_at) {
            setenv("TSDB_SETTLE_CRASH_AT", crash_at, 1);
            /* the crash point leaves through exit(99) (a power cut under crashfs) with the engine still open, which
             * a leak check at exit would report (and change the status) */
            char asan[512];
            snprintf(asan, sizeof asan, "%s:detect_leaks=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
        }
        if (exit_mark)
            setenv("CRASHFS_EXIT_MARK", exit_mark, 1);
        if (warmup >= 0) {
            char asan[512], wu[16], sd[16];
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                     getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
            snprintf(wu, sizeof wu, "%d", warmup);
            snprintf(sd, sizeof sd, "%d", seed);
            setenv("LD_PRELOAD", SHIM, 1);
            setenv("CRASHFS_ROOT", w->root, 1);
            setenv("CRASHFS_PROB", "1", 1);
            setenv("CRASHFS_WARMUP", wu, 1);
            setenv("CRASHFS_AT_EXIT", "1", 1);
            if (!no_tear)
                setenv("CRASHFS_TEAR", "1", 1);
            setenv("CRASHFS_SEED", sd, 1);
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_settle", "--child", w->root, "--mutant", mutant, (char *)NULL);
        _exit(127);
    }
    child_pid = pid;
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* reopens w: the rows equal the base's, no temporary is left; 2: the key is all .ec, 1: all .part, -1 otherwise */
static size_t stores_exact(const where *w, eng *db, const char *what);
static int reopen_check(const where *w, const char *what)
{
    tier_env(w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    bool manual = atomic_exchange(&ecgc_test_manual, true); /* the test works the delete queue itself */
    int rc = t_open(w, &e, &d);
    atomic_store(&ecgc_test_manual, manual);
    CHECK(rc == 0);
    if (rc) {
        fprintf(stderr, "  (%s: the reopen said %d)\n", what, rc);
        return -1;
    }
    /* the open's sweep and a gc round: no chunk of an object nothing names is left, every listed .ec is whole */
    ecgc_tier_work(d.t);
    ecgc_tier_work(d.t);
    stores_exact(w, d.db, what);
    bool ok = same(digest(d.db, "s"), BWANT);
    CHECK(ok);
    if (!ok)
        fprintf(stderr, "  (%s: the rows differ)\n", what);
    size_t all, ec;
    key_count(d.db, 0, &all, &ec);
    int st = all && ec == all ? 2 : ec == 0 ? 1 : -1;
    CHECK(st > 0);
    CHECK(count_names(w->db, "tmp_", "") == 0);
    if (st == 1) { /* the settle can be done again */
        CHECK(settle_key(d.db, 0, NULL) == 0);
        CHECK(same(digest(d.db, "s"), BWANT));
    }
    t_close(&d);
    return st;
}

static void crash_case(void)
{
    make_base();
    where w;
    const char *points[] = {"after-put", "after-ec-tmp"};
    for (int i = 0; i < 2; i++) {
        copy_base("cp", &w);
        CHECK(run_child(&w, points[i], -1, 0) == 99);
        CHECK(reopen_check(&w, points[i]) == 1);
    }
    /* under crashfs (whose own power loss is never due here) a crash point must be a power cut: the hook leaves
     * through exit(99), so crashfs's destructor rolls back what was not synced and leaves its mark; jepsen's
     * settle-steps nemesis needs exactly that (a _exit there was a plain crash, and 488 runs cut nothing) */
    if (access(SHIM, R_OK) == 0) {
        char mark[PATH_MAX + 32], mp[PATH_MAX + 64];
        for (int i = 0; i < 2; i++) {
            copy_base("cpcut", &w);
            snprintf(mark, sizeof mark, "%s.cut", w.root);
            exit_mark = mark;
            CHECK(run_child(&w, points[i], 1000000000, 1) == 99);
            exit_mark = NULL;
            snprintf(mp, sizeof mp, "%s.%d", mark, (int)child_pid);
            bool cut = access(mp, F_OK) == 0;
            CHECK(cut);
            if (!cut)
                fprintf(stderr, "  (%s under crashfs: no power cut at the crash point, no %s)\n", points[i], mp);
            unlink(mp);
            CHECK(reopen_check(&w, points[i]) == 1);
        }
    }
    copy_base("cp", &w);
    CHECK(run_child(&w, NULL, -1, 0) == 0);
    CHECK(reopen_check(&w, "no crash") == 2);
    printf("  crash: after-put and after-ec-tmp leave the key as it was; the settle runs again\n");
    if (quick || access(SHIM, R_OK) != 0) {
        printf("  power loss: skipped (%s)\n", quick ? "--quick" : "no libcrashfs.so");
        return;
    }
    int crashes = 0, fwd = 0, back = 0, seeds = 4;
    bool finished = false;
    for (int k = 0; k < 4000 && !finished; k++)
        for (int sd = 0; sd < seeds; sd++) {
            copy_base("pl", &w);
            int code = run_child(&w, NULL, k, k * 7 + sd + 1);
            CHECK(code == 99 || code == 0);
            if (code != 99 && code != 0) {
                fprintf(stderr, "  (power loss at step %d: the child said %d)\n", k, code);
                k = 1 << 20;
                break;
            }
            crashes += code == 99;
            int st = reopen_check(&w, "power loss");
            if (code == 0) {
                finished = true;
                CHECK(st == 2);
            }
            fwd += st == 2;
            back += st == 1;
        }
    CHECK(finished && crashes > 20 && back > 0);
    printf("  power loss at each of %d steps of an open, a settle and a close (%d seeds each): the rows always equal "
           "the base's, the key all .part (%d) or all .ec (%d)\n",
           crashes / seeds, seeds, back, fwd);
}

/* ------------------------------------------------------------ the failure paths' chunks (int-h) */

/* chunk files per object in the three stores, by the oid's hex in the name (o<hex>.<pos>.chunk) */
enum { MAXOBJ = 256 };
static struct {
    char hex[33];
    unsigned n;
} objs[MAXOBJ];
static size_t nobjs;
static int obj_fn(const char *path, const struct stat *st, int type, struct FTW *f)
{
    (void)st;
    const char *b = path + f->base;
    if (type != FTW_F || b[0] != 'o' || strlen(b) < 34 || b[33] != '.' || !strstr(b, ".chunk"))
        return 0;
    for (size_t i = 0; i < nobjs; i++)
        if (!strncmp(objs[i].hex, b + 1, 32)) {
            objs[i].n++;
            return 0;
        }
    if (nobjs < MAXOBJ) {
        snprintf(objs[nobjs].hex, sizeof objs[nobjs].hex, "%.32s", b + 1);
        objs[nobjs++].n = 1;
    }
    return 0;
}

/* The stores hold exactly the objects of the listed .ec parts, each whole (k' + m chunk files), and nothing else.
 * Returns how many chunk files the listed parts need. */
static size_t stores_exact(const where *w, eng *db, const char *what)
{
    nobjs = 0;
    for (int i = 0; i < 3; i++)
        nftw(w->st[i], obj_fn, 16, FTW_PHYS);
    bool used[MAXOBJ] = {false};
    size_t need = 0;
    bool ok = true;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        struct ecpart *e = atomic_load(&db->parts[i]->ec);
        if (!e)
            continue;
        char hex[33];
        chunk_oid_hex(e->rec.oid, hex);
        unsigned want = (unsigned)e->rec.k + e->rec.m, have = 0;
        need += want;
        for (size_t j = 0; j < nobjs; j++)
            if (!strcmp(objs[j].hex, hex)) {
                used[j] = true;
                have = objs[j].n;
            }
        if (have != want) {
            fprintf(stderr, "FAIL %s: listed %s has %u of its %u chunks\n", what, db->parts[i]->name, have, want);
            ok = false;
        }
    }
    pthread_mutex_unlock(&db->lock);
    for (size_t j = 0; j < nobjs; j++)
        if (!used[j]) {
            fprintf(stderr, "FAIL %s: %u chunks of object %s that no listed part names\n", what, objs[j].n,
                    objs[j].hex);
            ok = false;
        }
    CHECK(ok);
    return need;
}

static void two_parts(eng *db, uint32_t s, int64_t key)
{
    write_rows(db, s, key * DAY, 20000, 2000, 0);
    CHECK(eng_flush(db) == 0);
    write_rows(db, s, key * DAY + 1000, 20000, 2000, 1);
    CHECK(eng_flush(db) == 0);
}

static eng *gc_drop_db;
static void *gc_drop_run(void *arg)
{
    (void)arg;
    return (void *)(intptr_t)eng_drop_before(gc_drop_db, DAY);
}
/* Key 0 goes while its swap waits: STOPPED. The hook runs under the swap's publish_lock, and a drop flushes (flush_lock,
 * which comes before publish_lock), so the drop runs on a thread of its own as a real one does, never inline: its
 * flush finds the memtable empty and needs no publish_lock, and its retire section waits for nothing the swap holds
 * here. */
static void gc_drop_hook(eng *db)
{
    (void)db;
    pthread_t t;
    void *ret = (void *)(intptr_t)-1;
    CHECK(pthread_create(&t, NULL, gc_drop_run, NULL) == 0);
    CHECK(pthread_join(t, &ret) == 0);
    CHECK((intptr_t)ret == 0);
}

/* ------------------------------------------------------------ a settled_ file of an older part */

/* Key 0 is dropped, acknowledged, while its swap waits (as above), and the process dies before the swap takes its intent
 * back. No lifetime: the dropped parts' files are gone. */
static void olddrop_hook(eng *db)
{
    gc_drop_hook(db);
    _exit(failures ? 5 : 99);
}

static int child_olddrop(const where *w)
{
    tier_env(w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tdb d;
    if (t_open(w, &e, &d) != 0)
        return 3;
    gc_drop_db = d.db;
    ec_swap_hook = olddrop_hook;
    (void)settle_key(d.db, 0, NULL);
    return 4; /* the hook did not run */
}

/* The files settled_<P>.part of older parts with the name of a P.part that settles now (src/ecswap.c
 * ecswap_settled_clear_locked says where they come from). The recovery of a settle takes a settled_ name for a rename of the
 * swap whose intent it reads. So with such files there a swap that a drop had beaten, cut before its intent was taken back,
 * was rolled forward at the next open: the .ec parts got their names, and the rows of the acknowledged drop were back. With
 * such a file for some of the parts alone it read as damage, and no open of the volume worked any more. `nold`: for how many
 * of the key's two parts there is one. `merged`: the file has the name of the part that a merge makes of the two after the
 * open, so nothing at the open tells that it is in the way. */
static void olddrop_run(int nold, bool merged)
{
    where w;
    fresh("oldsettled", &w);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t s;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
    two_parts(d.db, s, 1);
    const acc rest = digest(d.db, "s"); /* without key 0 */
    two_parts(d.db, s, 0);
    const acc whole = digest(d.db, "s");
    part *p[4];
    CHECK(key_parts(d.db, 0, p, 4) == 2);
    char cmd[2][4 * PATH_MAX], old[2][PATH_MAX + 128], what[64];
    snprintf(what, sizeof what, "%d of %d%s", nold, merged ? 1 : 2, merged ? ", merged" : "");
    for (int i = 0; i < nold; i++) {
        if (merged)
            snprintf(old[i], sizeof old[i], "%s/settled_p0_%" PRIu64 "_%" PRIu64 "_1.part", w.db, p[0]->min_block,
                     p[1]->max_block);
        else
            snprintf(old[i], sizeof old[i], "%s/settled_%s", w.db, p[i]->name);
        snprintf(cmd[i], sizeof cmd[i], "cp '%s/%s' '%s'", w.db, p[1 - i]->name, old[i]); /* any part's content */
    }
    unref_all(p, 2);
    CHECK(t_close(&d) == 0);

    /* the drop that beat the swap */
    for (int i = 0; i < nold; i++)
        CHECK(system(cmd[i]) == 0);
    if (merged) {
        CHECK(t_open(&w, &e, &d) == 0 && eng_optimize(d.db) == 0);
        CHECK(key_parts(d.db, 0, p, 4) == 1 && !strcmp(p[0]->name, strrchr(old[0], '/') + 1 + strlen("settled_")));
        unref_all(p, 1);
        CHECK(same(digest(d.db, "s"), whole) && t_close(&d) == 0);
    }
    setenv("TSDB_TEST_SETTLE_CHILD", "olddrop", 1);
    CHECK(run_child(&w, NULL, -1, 0) == 99);
    unsetenv("TSDB_TEST_SETTLE_CHILD");
    CHECK(count_names(w.db, "txn_", ".intent") == 1 && count_names(w.db, "tmp_", ".ec") == (merged ? 1 : 2));
    CHECK(count_names(w.db, "p0_", ".part") == 0);
    for (int i = 0; i < nold; i++)
        CHECK(eng_test_mutant != MUT_NONE || access(old[i], F_OK) != 0);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    int rc = t_open(&w, &e, &d);
    if (rc != 0) {
        fprintf(stderr, "FAIL old settled_ files (%s): THE OPEN FAILS after the drop: %d\n", what, rc);
        failures++;
        return;
    }
    const acc got = digest(d.db, "s");
    if (!same(got, rest)) {
        fprintf(stderr, "FAIL old settled_ files (%s): DROPPED ROWS BACK: %zu rows after the drop, not %zu\n", what, got.n,
                rest.n);
        failures++;
    }
    CHECK(count_names(w.db, "tmp_", ".ec") == 0 && count_names(w.db, "txn_", ".intent") == 0);
    CHECK(settle_key(d.db, 1, NULL) == 0 && same(digest(d.db, "s"), got)); /* and the volume settles on */
    CHECK(t_close(&d) == 0);
}

static void oldsettled_case(void)
{
    int f0 = failures;
    olddrop_run(2, false);
    olddrop_run(1, false);
    olddrop_run(1, true);
    if (failures == f0)
        printf("  settled_ files of older parts go when a part of their name settles; a drop that beat the settle holds although "
               "the settle's intent stayed\n");
}

/* One failure path on key `key`: settle it with the failure planted, expect rc; the failed objects' chunks must be in
 * the stores (the path did put them) until a gc round, which leaves exactly the listed objects; the rows equal the
 * oracle's; and the objects handed to r7-gc are exactly `handed` (one per object: never twice, F7). */
static void gc_path(const where *w, tdb *d, eng *o, const char *what, int64_t key, int rc_want, size_t handed,
                    size_t left)
{
    ecgc_counters c0, c1;
    ecgc_get_counters(d->t, &c0);
    size_t before = chunks(w);
    int rc = settle_key(d->db, key, NULL);
    if (rc != rc_want)
        fprintf(stderr, "FAIL %s: the settle said %d, not %d\n", what, rc, rc_want);
    CHECK(rc == rc_want);
    CHECK(atomic_load(&settle_test_fail_at) == SETTLE_FAIL_NONE && atomic_load(&ecswap_test_fail) == ECSWAP_FAIL_NONE);
    size_t all, ec;
    key_count(d->db, key, &all, &ec);
    CHECK(all == left && ec == 0);
    CHECK(count_names(w->db, "tmp_", "") == 0);
    CHECK(count_names(w->db, "txn_", ".intent") == 0); /* a failed intent write removes its intent too */
    bool teeth = chunks(w) > before; /* the path is reached after the put: else this case has no teeth */
    if (!teeth)
        fprintf(stderr, "FAIL %s: no chunk was put before the failure\n", what);
    CHECK(teeth);
    ecgc_tier_work(d->t);
    ecgc_get_counters(d->t, &c1);
    if (c1.queued - c0.queued != handed)
        fprintf(stderr, "FAIL %s: %" PRIu64 " objects handed to the gc, not %zu\n", what, c1.queued - c0.queued,
                handed);
    CHECK(c1.queued - c0.queued == handed);
    stores_exact(w, d->db, what);
    CHECK(same(digest(d->db, "s"), digest(o, "s")));
}

static void gcpaths_case(void)
{
    where w;
    fresh("gcpaths", &w);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    atomic_store(&ecgc_test_manual, true); /* the test works the delete queue itself */
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    eng *o = o_open(&w, &e);
    if (!d.db || !o) {
        atomic_store(&ecgc_test_manual, false);
        return;
    }
    uint32_t s, so;
    CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0 && eng_series(o, "s", TSDB_FLOAT32, &so) == 0);
    for (int64_t k = 0; k < 9; k++) {
        two_parts(d.db, s, k);
        two_parts(o, so, k);
    }
    atomic_store(&NOW, 30 * DAY);

    /* a drop of the key inside the swap (STOPPED): swap_discard unlinks, syncs, then hands over */
    gc_drop_db = d.db;
    ec_swap_hook = gc_drop_hook;
    CHECK(eng_drop_before(o, DAY) == 0);
    gc_path(&w, &d, o, "stopped", 0, TSDB_ERR_STOPPED, 2, 0);
    ec_swap_hook = NULL;
    CHECK(same(digest(d.db, "s"), digest(o, "s")));

    struct {
        const char *what;
        int settle_at, skip, swap, rc;
        size_t handed;
    } paths[] = {
        {"put", SETTLE_FAIL_PUT, 0, 0, TSDB_ERR_IO, 1},
        {"index", SETTLE_FAIL_INDEX, 0, 0, TSDB_ERR_IO, 1},
        {"open", SETTLE_FAIL_OPEN, 0, 0, TSDB_ERR_IO, 1},
        {"second", SETTLE_FAIL_OPEN, 1, 0, TSDB_ERR_IO, 2},    /* the first part's object too (eng_settle's else) */
        {"swapnomem", 0, 0, ECSWAP_FAIL_AT_NOMEM, TSDB_ERR_NOMEM, 2},
        {"intentnomem", 0, 0, ECSWAP_FAIL_INTENT_NOMEM, TSDB_ERR_NOMEM, 2}, /* F7: one owner, each object once */
        {"intentio", 0, 0, ECSWAP_FAIL_INTENT_IO, TSDB_ERR_IO, 2},
    };
    for (size_t i = 0; i < sizeof paths / sizeof *paths; i++) {
        int64_t key = 1 + (int64_t)i;
        atomic_store(&settle_test_fail_skip, paths[i].skip);
        atomic_store(&settle_test_fail_at, paths[i].settle_at);
        atomic_store(&ecswap_test_fail, paths[i].swap);
        gc_path(&w, &d, o, paths[i].what, key, paths[i].rc, paths[i].handed, 2);
        atomic_store(&settle_test_fail_at, SETTLE_FAIL_NONE);
        atomic_store(&ecswap_test_fail, ECSWAP_FAIL_NONE);
        /* the same key settled again: nothing a failed settle handed over takes any of its chunks */
        ecgc_counters c0, c1;
        ecgc_get_counters(d.t, &c0);
        CHECK(settle_key(d.db, key, NULL) == 0);
        ecgc_tier_work(d.t);
        ecgc_get_counters(d.t, &c1);
        CHECK(c1.queued == c0.queued); /* a committed swap hands nothing over (gccommitted) */
        CHECK(stores_exact(&w, d.db, paths[i].what) > 0);
        CHECK(same(digest(d.db, "s"), digest(o, "s")));
    }

    /* the reopen's sweep finds nothing to take: every chunk left is a listed part's */
    CHECK(t_close(&d) == 0);
    CHECK(t_open(&w, &e, &d) == 0);
    if (d.db) {
        ecgc_tier_work(d.t); /* the sweep's listing, if the open deferred it, and the queue */
        ecgc_tier_work(d.t);
        ecgc_counters c;
        ecgc_get_counters(d.t, &c);
        CHECK(c.sweeps >= 1 && c.sweeps_skipped == 0 && c.swept == 0); /* the sweep ran and found nothing */
        stores_exact(&w, d.db, "reopen");
        CHECK(same(digest(d.db, "s"), digest(o, "s")));
    }
    t_close(&d);
    atomic_store(&ecgc_test_manual, false);
    CHECK(eng_close(o) == 0);
    printf("  gcpaths: every failure after the put (put, index, open, a later part, the swap's NOMEM twice, its "
           "intent's IO, a drop: STOPPED) hands each object to the gc once; a gc round leaves exactly the listed "
           "objects; the key settles again; the reopen sweeps nothing\n");
}

/* The power-cut window of a refused swap (gcearly): a drop renames key 0's sources while the swap waits (its
 * directory sync held back by the hook), the swap is refused, and the power fails in swap_discard before its sync,
 * after the gc worked its queue. The drop's intent was synced before its first rename (drops are atomic), so the open
 * rolls the swap forward (the intent finds every temporary and source again: the .ec parts' chunks must still be
 * there) and then the drop, which retires the .ec parts in the sources' place: key 0 is gone, whole. */
static _Atomic int gcp_phase; /* 1: the drop is at its first rename (its intent synced), 2: the swap holds the lock */
static void gcp_drop_rename_hook(eng *db, const char *name, size_t at)
{
    if (at != 0)
        return;
    atomic_store(&gcp_phase, 1);
    for (int i = 0; i < 2000 && atomic_load(&gcp_phase) != 2; i++)
        sleep_ms(5);
    if (atomic_load(&gcp_phase) != 2)
        _exit(5);
}
static void *gcp_drop(void *arg)
{
    eng_drop_before(arg, DAY);
    return NULL;
}
static void gcp_swap_hook(eng *db)
{
    drop_test_hook = gcp_drop_rename_hook;
    pthread_t t;
    if (pthread_create(&t, NULL, gcp_drop, db) != 0)
        _exit(5);
    pthread_detach(t); /* the child ends in exit(99) with no join; syncfail lets the drop finish first (TSan: a leak) */
    /* the lock only once the drop's intent is synced (that sync takes it too): its renames then stay unsynced */
    for (int i = 0; i < 2000 && atomic_load(&gcp_phase) != 1; i++)
        sleep_ms(5);
    if (atomic_load(&gcp_phase) != 1)
        _exit(5);
    pthread_mutex_lock(&db->dir_sync_lock); /* the drop's sync after its renames waits behind it */
    atomic_store(&gcp_phase, 2);
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s", db->dir);
    for (int i = 0; i < 1000 && count_names(dir, "retired_", "") == 0; i++)
        sleep_ms(5);
    if (count_names(dir, "retired_", "") == 0)
        _exit(5);
    sleep_ms(50); /* the drop's retire section ends; the swap's check waits for it anyway */
}
static void gcp_discard_hook(eng *db)
{
    ecgc_tier_work(db->tier); /* the worker's round, had it run now */
    exit(99);                 /* the power cut (crashfs at exit) */
}
/* intentio: another thread's directory sync lands while the failed intent is still named (REVIEW F2) */
static void gcp_intent_sync_hook(eng *db)
{
    if (eng_sync_dir(db, "test: another thread's directory sync") != 0)
        _exit(5);
}
/* syncfail: the engine fails between the unlinks and the discard's sync, so that sync fails (REVIEW F3); the drop's
 * sync, let go now, fails too: its renames stay unsynced */
static void gcp_fail_hook(eng *db)
{
    eng_fail(db, "test: the directory fsync of a refused swap's cleanup", EIO);
    pthread_mutex_unlock(&db->dir_sync_lock);
}
/* the gcpower variants: stopped (a drop inside the swap: the cut before the discard's sync), intentio (a failed intent
 * write whose name another sync made durable: the cut after the handoff), syncfail (the stopped swap's discard sync
 * fails: the cut after the gc round). stopped1 and syncfail1 merge key 0 to one part first: a drop of one part writes
 * no intent, so its rename stays unsynced and the swap's intent can roll forward with the source back; with two parts
 * the drop's intent is durable before its first rename and the open finishes the drop. */
static int child_gcpower(const where *w)
{
    char v[32];
    snprintf(v, sizeof v, "%s", getenv("TSDB_TEST_GCPOWER") ? getenv("TSDB_TEST_GCPOWER") : "");
    tier_env(w, QUIET_GRACE, 86400, 0);
    atomic_store(&ecgc_test_manual, true);
    eopts e = {.merge_threads = 0, .classes = 0};
    tdb d;
    if (!v[0] || t_open(w, &e, &d) != 0)
        return 3;
    size_t l = strlen(v), one[2];
    if (v[l - 1] == '1') {
        v[l - 1] = '\0';
        const int64_t k0 = 0;
        if (eng_optimize_keys(d.db, &k0, 1) != 0)
            return 4;
        key_count(d.db, 0, &one[0], &one[1]);
        if (one[0] != 1 || one[1] != 0)
            return 4;
    }
    if (!strcmp(v, "stopped")) {
        ec_swap_hook = gcp_swap_hook;
        ecswap_discard_hook = gcp_discard_hook;
    } else if (!strcmp(v, "intentio")) {
        atomic_store(&ecswap_test_fail, ECSWAP_FAIL_INTENT_IO);
        ecswap_intent_fail_hook = gcp_intent_sync_hook;
        ecswap_handed_hook = gcp_discard_hook;
    } else if (!strcmp(v, "syncfail")) {
        ec_swap_hook = gcp_swap_hook;
        ecswap_discard_hook = gcp_fail_hook;
        ecswap_handed_hook = gcp_discard_hook;
    } else
        return 3;
    int rc = settle_key(d.db, 0, NULL);
    if (!strcmp(v, "syncfail") && rc != 0) /* nothing handed over: the gc round finds nothing, then the cut */
        gcp_discard_hook(d.db);
    return 6; /* the hooks never returned here */
}

/* gcp_swap_hook holds dir_sync_lock (a leaf of the engine's lock order) while the swap goes on to take latest_rw: the
 * test's own way of keeping the drop's directory sync after its renames from running before the power cut. The drop
 * took dir_sync_lock under latest_rw earlier, so ThreadSanitizer sees a cycle that the engine never makes (and the
 * child exits 66, its report lost to /dev/null). Only that report is suppressed, for these children, by the hook's
 * name in the stack; every other report still fails them. */
static void gcp_tsan_env(const char *dir, char *saved, size_t n)
{
    const char *cur = getenv("TSAN_OPTIONS");
    snprintf(saved, n, "%s", cur ? cur : "");
    char supp[PATH_MAX], opts[PATH_MAX + 1024];
    snprintf(supp, sizeof supp, "%s.gcpower-tsan-supp", dir); /* beside the base copy, inside no database */
    FILE *f = fopen(supp, "w");
    if (!f || fputs("deadlock:gcp_swap_hook\n", f) < 0 || fclose(f) != 0)
        fprintf(stderr, "FAIL gcpower: cannot write %s\n", supp), exit(1);
    if (snprintf(opts, sizeof opts, "%s%ssuppressions=%s", saved, saved[0] ? " " : "", supp) >= (int)sizeof opts)
        fprintf(stderr, "FAIL gcpower: TSAN_OPTIONS too long\n"), exit(1);
    setenv("TSAN_OPTIONS", opts, 1);
}

static void gcpower_case(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  gcpower: skipped (no libcrashfs.so)\n");
        return;
    }
    if (!BASE.root[0])
        make_base();
    const char *variants[] = {"stopped", "intentio", "syncfail", "stopped1", "syncfail1"};
    int seeds = quick ? 2 : 6, fwd = 0;
    for (int vi = 0; vi < 5; vi++)
    for (int seed = 1; seed <= seeds; seed++) {
        const char *v = variants[vi];
        bool drop = vi != 1, whole = vi == 0 || vi == 2; /* whole: the drop of both parts, through its intent */
        where w;
        copy_base("gcpower", &w);
        setenv("TSDB_TEST_SETTLE_CHILD", "gcpower", 1);
        setenv("TSDB_TEST_GCPOWER", v, 1);
        char tsan_saved[1024];
        gcp_tsan_env(BASE.root, tsan_saved, sizeof tsan_saved);
        no_tear = seed == 1; /* every unsynced name change lost: the intent finds all it names and rolls forward */
        int code = run_child(&w, NULL, 1000000000, seed);
        no_tear = false;
        if (tsan_saved[0])
            setenv("TSAN_OPTIONS", tsan_saved, 1);
        else
            unsetenv("TSAN_OPTIONS");
        unsetenv("TSDB_TEST_SETTLE_CHILD");
        unsetenv("TSDB_TEST_GCPOWER");
        if (code != 99)
            fprintf(stderr, "FAIL gcpower %s seed %d: the child said %d\n", v, seed, code);
        CHECK(code == 99);
        /* the drop was never acknowledged: key 0 is whole or gone; listed .ec parts are whole objects */
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&ecgc_test_manual, true);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        int rc = t_open(&w, &e, &d);
        CHECK(rc == 0);
        if (rc == 0) {
            ecgc_tier_work(d.t); /* the sweep's orphans (a swap rolled back) */
            ecgc_tier_work(d.t);
            acc a = digest(d.db, "s");
            /* whole: the drop's intent was durable before its first rename, so whatever of its renames the cut kept
             * (CRASHFS_TEAR) the open finishes it, never half (the swap rolled forward or back first); one part: its
             * rename survived the cut or did not */
            bool ok = whole ? a.n == 0 : same(a, BWANT) || (drop && a.n == 0);
            if (!ok)
                fprintf(stderr, "FAIL gcpower %s seed %d: %zu rows, not %s\n", v, seed, a.n,
                        whole ? "none (the drop finished)" : drop ? "the base's or none" : "the base's");
            CHECK(ok);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            fwd += all && ec == all;
            if (whole) { /* key 0 retired whole, the .ec parts of a swap rolled forward included */
                CHECK(all == 0);
                /* a rolled-forward swap's .ec parts, retired by the drop's roll-forward, are the gc's: once their
                 * time is up (here: purged regardless) their chunks and then their names go */
                graveyard_purge(d.db, true);
                ecgc_tier_work(d.t);
                graveyard_purge(d.db, true);
                CHECK(count_names(w.db, "retired_", ".ec") == 0);
            }
            if (seed == 1 && !whole && drop) /* nothing of the drop or the cleanup survived: the intent rolled forward */
                CHECK(all == 1 && ec == 1 && same(a, BWANT));
            if (seed == 1 && !drop) /* the discard's sync took the intent and the temporaries away for good */
                CHECK(all == 2 && ec == 0);
            stores_exact(&w, d.db, v);
            CHECK(count_names(w.db, "tmp_", "") == 0 && count_names(w.db, "txn_", ".intent") == 0);
        }
        t_close(&d);
        atomic_store(&ecgc_test_manual, false);
    }
    printf("  gcpower: a power cut in a refused swap's cleanup (a drop inside it, a failed intent write whose name "
           "another sync made durable, a failed discard sync) rolled %d of %d forward onto whole objects\n",
           fwd, 5 * seeds);
}

/* ------------------------------------------------------------ coldops: every consumer through its volume's ops */

/* A recording wrapper over the directory ops: what each volume's settle, cache, gc and sweep asked of its own ops, and
 * at which epoch. One rec per volume (its make_arg), shared by every context of the volume's attaches. */
typedef struct {
    uint64_t want; /* the epoch every put and delete must carry: the provider's */
    atomic_int puts, dels, opens, lists, seen, wrong;
    atomic_bool unwritable; /* writable() says false (a position away, as r8f's ops would) */
} rec;
typedef struct {
    void *in;
    rec *r;
} recctx;
static cold_ops REC; /* coldops_dir with the calls below in front; static: the ops outlive the tier */

static int r_put(void *ctx, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch, const chunk_put_src *src,
                 uint64_t *sums)
{
    recctx *c = ctx;
    atomic_fetch_add(&c->r->puts, 1);
    if (epoch != c->r->want)
        atomic_fetch_add(&c->r->wrong, 1);
    return coldops_dir.put_stream(c->in, oid, g, epoch, src, sums);
}
static int r_open(void *ctx, const uint8_t oid[16], const chunk_geom *ex, const uint64_t *sums, cold_obj **out)
{
    recctx *c = ctx;
    atomic_fetch_add(&c->r->opens, 1);
    return coldops_dir.obj_open(c->in, oid, ex, sums, out);
}
static int r_del(void *ctx, const uint8_t oid[16], unsigned pos, uint64_t epoch, int reason)
{
    recctx *c = ctx;
    atomic_fetch_add(&c->r->dels, 1);
    if (epoch != c->r->want)
        atomic_fetch_add(&c->r->wrong, 1);
    return coldops_dir.del(c->in, oid, pos, epoch, reason);
}
static int r_list(void *ctx, chunk_list_fn fn, void *fctx)
{
    recctx *c = ctx;
    atomic_fetch_add(&c->r->lists, 1);
    return coldops_dir.list_names(c->in, fn, fctx);
}
static int r_owner(void *ctx, const chunk_listed *l, uint8_t vuuid[16])
{
    return coldops_dir.owner(((recctx *)ctx)->in, l, vuuid);
}
static int r_see(void *ctx, uint64_t e)
{
    recctx *c = ctx;
    atomic_fetch_add(&c->r->seen, 1);
    if (e != c->r->want)
        atomic_fetch_add(&c->r->wrong, 1);
    return coldops_dir.see_epoch(c->in, e);
}
static uint64_t r_epoch(void *ctx) { return coldops_dir.epoch(((recctx *)ctx)->in); }
static bool r_writable(void *ctx)
{
    recctx *c = ctx;
    return !atomic_load(&c->r->unwritable) && coldops_dir.writable(c->in);
}
static bool r_all_up(void *ctx) { return coldops_dir.all_up(((recctx *)ctx)->in); }
static void r_free(void *ctx)
{
    recctx *c = ctx;
    coldops_dir.ctx_free(c->in);
    free(c);
}
static int r_make(void *arg, tier *t, uint32_t volume, const uint8_t vuuid[16], void **ctx)
{
    recctx *c = calloc(1, sizeof *c);
    if (!c)
        return TSDB_ERR_NOMEM;
    c->r = arg;
    int rc = coldops_dir_make(NULL, t, volume, vuuid, &c->in); /* the tier's stores, as on a single server */
    if (rc)
        free(c);
    else
        *ctx = c;
    return rc;
}

static _Atomic uint64_t PROV[2]; /* the provider's epoch of volumes 0 and 1 (0: not known now) */
static uint64_t prov(void *arg, uint32_t volume)
{
    (void)arg;
    return volume < 2 ? atomic_load(&PROV[volume]) : 0;
}

static int rec_open(tier *t, const char *dir, uint32_t vol, rec *r, const tier_settings *set, eng **db)
{
    tsdb_options o;
    eopts e = {.merge_threads = 0, .classes = 0};
    opts_of(&e, &o);
    o.obsolete_part_lifetime_s = 0;
    tier_attach a = {.ops = &REC, .make = r_make, .make_arg = r, .epoch = prov, .settings = set};
    *db = NULL;
    tier_want_attach(t, vol, &a);
    int rc = eng_open(dir, &o, db);
    tier_want(NULL, 0);
    if (rc)
        *db = NULL;
    return rc;
}

/* chunk files of volume vol in w's stores */
static int vol_chunks(const where *w, uint32_t vol)
{
    int n = 0;
    for (int i = 0; i < 3; i++) {
        char p[PATH_MAX + 32];
        snprintf(p, sizeof p, "%s/s%u", w->st[i], vol);
        DIR *dd = opendir(p);
        struct dirent *de;
        while (dd && (de = readdir(dd)) != NULL)
            n += de->d_name[0] != '.' && strcmp(de->d_name, "EPOCH") && strncmp(de->d_name, "tmp_", 4);
        if (dd)
            closedir(dd);
    }
    return n;
}

typedef struct {
    const uint8_t *b;
} mem_src;
static int mem_fill(void *ctx, uint64_t s, uint64_t off, uint8_t *buf, size_t len)
{
    (void)s;
    memcpy(buf, ((mem_src *)ctx)->b + off, len);
    return 0;
}

static void gc_round(eng *db)
{
    graveyard_purge(db, false);
    ecgc_tier_work(db->tier);
    ecgc_tier_work(db->tier);
    graveyard_purge(db, false);
}

/* The .ec parts of key: whether each record carries epoch `want`, their oids forgotten by the cache */
static size_t ec_parts_at(eng *db, int64_t key, uint64_t want)
{
    part *p[16];
    size_t n = key_parts(db, key, p, 16), ok = 0;
    for (size_t i = 0; i < n; i++) {
        struct ecpart *ep = atomic_load(&p[i]->ec);
        if (ep && ep->rec.writer_epoch == want) {
            ok++;
            eccache_forget(db->tier, db->tier_vol, ep->rec.oid);
        }
    }
    unref_all(p, n);
    return ok;
}

/* Two volumes of one tier attached with recording ops over the tier's stores and a provider that says 2 for volume 0
 * and 3 for volume 1: a settle (by call and by the thread), a cold read, a retire and its gc delete, and a reopen's
 * sweep of an orphan on volume 1 each go through volume 1's ops at epoch 3, none through volume 0's; with the provider
 * at 0 a settle and a delete wait, and so they do while the ops say not writable. An attach that fails (provider 0)
 * leaves the volume's registry entry as it was. */
static void coldops_case(void)
{
    where w;
    fresh("coldops", &w);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    atomic_store(&NOW, 1000);
    atomic_store(&ecgc_test_manual, true);
    REC = coldops_dir;
    REC.name = "rec", REC.put_stream = r_put, REC.obj_open = r_open, REC.del = r_del, REC.list_names = r_list;
    REC.owner = r_owner, REC.see_epoch = r_see, REC.epoch = r_epoch, REC.writable = r_writable;
    REC.all_up = r_all_up, REC.ctx_free = r_free;
    REC.put_stream_pos = NULL, REC.obj_open_pos = NULL, REC.chunk_info = NULL;
    static rec r0, r1;
    memset(&r0, 0, sizeof r0);
    memset(&r1, 0, sizeof r1);
    r0.want = 2, r1.want = 3;
    atomic_store(&PROV[0], 2);
    atomic_store(&PROV[1], 3);
    tier_settings set1 = {.k = 2, .m = 1, .grace_s = 3600, .keep_s = 86400, .coarse_s = 86400};
    char v1[PATH_MAX + 16];
    snprintf(v1, sizeof v1, "%s/v1", w.root);
    eopts e = {.merge_threads = 0, .classes = 0};
    tsdb_options o;
    opts_of(&e, &o);
    tier *t = NULL;
    eng *d0 = NULL, *d1 = NULL;
    CHECK(tier_open(w.db, &o, &t) == 0);
    if (t) {
        CHECK(rec_open(t, w.db, 0, &r0, NULL, &d0) == 0);
        CHECK(rec_open(t, v1, 1, &r1, &set1, &d1) == 0);
    }
    if (!d0 || !d1)
        goto out;
    CHECK(atomic_load(&r0.seen) == 1 && atomic_load(&r1.seen) == 1);
    uint32_t s;
    CHECK(eng_series(d1, "s", TSDB_FLOAT32, &s) == 0);
    two_parts(d1, s, 0);
    write_rows(d1, s, DAY, 5000, 2000, 3);
    CHECK(eng_flush(d1) == 0);
    acc want = digest(d1, "s");

    /* the provider knows no epoch: no put (settle_noepoch0) */
    atomic_store(&PROV[1], 0);
    CHECK(settle_key(d1, 0, NULL) == TSDB_ERR_UNAVAILABLE);
    CHECK(atomic_load(&r1.puts) == 0);
    atomic_store(&PROV[1], 3);
    /* the volume's ops say not writable: no put */
    atomic_store(&r1.unwritable, true);
    CHECK(settle_key(d1, 0, NULL) == TSDB_ERR_UNAVAILABLE);
    CHECK(atomic_load(&r1.puts) == 0);
    atomic_store(&r1.unwritable, false);
    /* a settle by call: through volume 1's ops at 3 (settle_epoch1, settle_tierbe) */
    size_t got = 0, all, ec;
    CHECK(settle_key(d1, 0, &got) == 0 && got == 2);
    CHECK(atomic_load(&r1.puts) == 2 && ec_parts_at(d1, 0, 3) == 2);

    /* the thread: key 1 due (volume 1's grace_s, not the tier's), held while the ops say not writable
     * (settle_tierwritable), settled once they do */
    atomic_store(&r1.unwritable, true);
    uint64_t f0 = atomic_load(&settle_failed);
    atomic_store(&NOW, 2 * DAY + HOUR + 1);
    wait_rounds(5);
    key_count(d1, 1, &all, &ec);
    CHECK(ec == 0 && atomic_load(&r1.puts) == 2);
    CHECK(atomic_load(&settle_failed) == f0); /* the thread did not try (a failed try would back the key off) */
    atomic_store(&r1.unwritable, false);
    CHECK(wait_settled(d1, 1, 20000));
    CHECK(atomic_load(&r1.puts) == 3 && ec_parts_at(d1, 1, 3) == 1);

    /* a cold read (the cache forgot the objects above): volume 1's ops open them */
    int op0 = atomic_load(&r1.opens);
    CHECK(same(digest(d1, "s"), want));
    CHECK(atomic_load(&r1.opens) > op0);
    int c1 = vol_chunks(&w, 1);
    CHECK(c1 >= 6 && vol_chunks(&w, 0) == 0); /* three objects of k' + m >= 2 positions each */

    /* a drop retires the .ec parts; the gc deletes through volume 1's ops at 3 (gc_epoch1, gc_vol0), not while the
     * provider says 0 (gc_noepoch0) or the ops say not writable (gc_tierwritable) */
    CHECK(eng_drop_before(d1, 2 * DAY) == 0);
    atomic_store(&PROV[1], 0);
    gc_round(d1);
    CHECK(atomic_load(&r1.dels) == 0 && vol_chunks(&w, 1) == c1);
    atomic_store(&PROV[1], 3);
    atomic_store(&r1.unwritable, true);
    gc_round(d1);
    CHECK(atomic_load(&r1.dels) == 0 && vol_chunks(&w, 1) == c1);
    atomic_store(&r1.unwritable, false);
    gc_round(d1);
    CHECK(atomic_load(&r1.dels) == c1 && vol_chunks(&w, 1) == 0); /* one delete per position */

    /* an orphan of volume 1 (put through its ops, named by no part): the reopen's sweep lists volume 1's stores
     * (sweep_vol0) and deletes it through its ops */
    coldvol *cv = tier_cold(d1);
    chunk_geom g;
    uint8_t oid[16], buf[4096];
    memset(oid, 0x5a, sizeof oid);
    for (size_t i = 0; i < sizeof buf; i++)
        buf[i] = (uint8_t)(i * 31);
    CHECK(chunk_geom_make(&g, 2, 1, 512, sizeof buf) == 0);
    uint64_t sums[64];
    CHECK(chunk_sums_total(&g) <= 64);
    mem_src ms = {buf};
    chunk_put_src src = {.ctx = &ms, .fill = mem_fill};
    CHECK(cv->ops->put_stream(cv->ctx, oid, &g, coldvol_epoch(cv), &src, sums) == 0);
    CHECK(vol_chunks(&w, 1) == 3);
    CHECK(eng_close(d1) == 0);
    d1 = NULL;
    /* a failed attach (the provider knows no epoch) leaves the registry's entry as it was (F8) */
    coldvol *before = tier_cold_get(t, 1);
    atomic_store(&PROV[1], 0);
    CHECK(rec_open(t, v1, 1, &r1, &set1, &d1) == TSDB_ERR_UNAVAILABLE && !d1);
    coldvol *after = tier_cold_get(t, 1);
    CHECK(before && after == before);
    tier_cold_put(after);
    tier_cold_put(before);
    atomic_store(&PROV[1], 3);
    int l0 = atomic_load(&r0.lists), l1 = atomic_load(&r1.lists), dl = atomic_load(&r1.dels);
    CHECK(rec_open(t, v1, 1, &r1, &set1, &d1) == 0);
    if (d1) {
        ecgc_tier_work(t); /* the sweep's listing, if the open deferred it, and the queue */
        ecgc_tier_work(t);
        CHECK(atomic_load(&r1.lists) > l1 && atomic_load(&r0.lists) == l0);
        CHECK(atomic_load(&r1.dels) >= dl + 3 && vol_chunks(&w, 1) == 0);
    }
    /* volume 0's ops were asked nothing of volume 1's objects; every put and delete carried its provider's epoch */
    CHECK(atomic_load(&r0.puts) == 0 && atomic_load(&r0.dels) == 0 && atomic_load(&r0.opens) == 0);
    CHECK(atomic_load(&r0.wrong) == 0 && atomic_load(&r1.wrong) == 0);
out:
    if (d1)
        CHECK(eng_close(d1) == 0);
    if (d0)
        CHECK(eng_close(d0) == 0);
    if (t)
        tier_put(t);
    atomic_store(&ecgc_test_manual, false);
    printf("  coldops: settle (call, thread), cold read, gc delete, sweep of volume 1 through its own ops at its "
           "provider's epoch; provider 0 or not writable: nothing put or deleted; a failed attach keeps the entry\n");
}

/* A stripe member that never answers a put: it waits until the thread's work is given up (as the chunk server's client
 * does), or, with a planted bug, until its own timeout. */
static atomic_int hang_entered, hang_given_up, hang_timed_out;
static int r_put_hang(void *ctx, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch, const chunk_put_src *src,
                      uint64_t *sums)
{
    (void)ctx, (void)oid, (void)g, (void)epoch, (void)src, (void)sums;
    atomic_fetch_add(&hang_entered, 1);
    for (int i = 0; i < 1000; i++) {
        if (eng_abandoned()) {
            atomic_fetch_add(&hang_given_up, 1);
            return TSDB_ERR_UNAVAILABLE;
        }
        sleep_ms(10);
    }
    atomic_fetch_add(&hang_timed_out, 1);
    return TSDB_ERR_UNAVAILABLE;
}

/* A stop of the engine ends the put that its settle waits in: a close (a deposed leader's, before it can be a replica)
 * waits for the settle, and a stripe member that is dead or hangs held it for the put's whole timeout of 30 s
 * (mutant putnogiveup). Nothing was swapped, so the engine's next open has every row in its parts. */
static void putstop_case(void)
{
    where w;
    fresh("putstop", &w);
    tier_env(&w, 3600, 86400, 0);
    atomic_store(&NOW, 1000);
    atomic_store(&ecgc_test_manual, true);
    REC = coldops_dir;
    REC.name = "hang", REC.put_stream = r_put_hang, REC.obj_open = r_open, REC.del = r_del, REC.list_names = r_list;
    REC.owner = r_owner, REC.see_epoch = r_see, REC.epoch = r_epoch, REC.writable = r_writable;
    REC.all_up = r_all_up, REC.ctx_free = r_free;
    REC.put_stream_pos = NULL, REC.obj_open_pos = NULL, REC.chunk_info = NULL;
    static rec r;
    memset(&r, 0, sizeof r);
    r.want = 2;
    atomic_store(&PROV[0], 2);
    atomic_store(&hang_entered, 0), atomic_store(&hang_given_up, 0), atomic_store(&hang_timed_out, 0);
    eopts e = {.merge_threads = 0, .classes = 0};
    tsdb_options o;
    opts_of(&e, &o);
    tier *t = NULL;
    eng *db = NULL;
    CHECK(tier_open(w.db, &o, &t) == 0);
    if (t)
        CHECK(rec_open(t, w.db, 0, &r, NULL, &db) == 0);
    uint32_t s;
    acc want = {0};
    if (db) {
        CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
        two_parts(db, s, 0);
        want = digest(db, "s");
        atomic_store(&NOW, 3 * DAY); /* due: the settle thread takes the key */
        for (int i = 0; i < 2000 && !atomic_load(&hang_entered); i++)
            sleep_ms(10);
        CHECK(atomic_load(&hang_entered) >= 1);
        eng_halt(db);
        if (!atomic_load(&hang_given_up))
            fprintf(stderr, "FAIL putstop: the engine's stop waited for the member's timeout\n");
        CHECK(atomic_load(&hang_given_up) >= 1 && atomic_load(&hang_timed_out) == 0);
        CHECK(same(digest(db, "s"), want));
        CHECK(eng_close(db) == 0);
        db = NULL;
        CHECK(count_names(w.db, "", ".ec") == 0 && count_names(w.db, "settled_", "") == 0);
        atomic_store(&NOW, 1000 + 3 * DAY);
        REC.put_stream = r_put; /* the member answers again: the next open settles the key */
        CHECK(rec_open(t, w.db, 0, &r, NULL, &db) == 0);
    }
    if (db) {
        CHECK(wait_settled(db, 0, 20000));
        CHECK(same(digest(db, "s"), want));
        CHECK(eng_close(db) == 0);
    }
    if (t)
        tier_put(t);
    atomic_store(&ecgc_test_manual, false);
    printf("  putstop: a stop ends the settle's put that waits for a stripe member; the next open settles the key\n");
}

/* ------------------------------------------------------------ R10 re-encode */

static int reencode_key(eng *db, int64_t key, size_t *got)
{
    part *p[MAX_MERGE_PARTS];
    size_t n = key_parts(db, key, p, MAX_MERGE_PARTS);
    int rc = eng_reencode(db, key, p, n, got);
    unref_all(p, n);
    return rc;
}

static bool wait_parts(eng *db, int64_t key, size_t want_all, size_t want_ec, int ms)
{
    for (int i = 0; i < ms / 10; i++) {
        size_t a, e;
        key_count(db, key, &a, &e);
        if (a == want_all && e == want_ec)
            return true;
        sleep_ms(10);
    }
    return false;
}

/* Recording cold_ops wrapper that can fail obj_read with an injected error (for UNAVAILABLE through the seam). */
static atomic_int seam_read_err;
static cold_ops SREC;
static int s_obj_read(cold_obj *o, uint64_t off, uint64_t len, void *buf, unsigned flags, chunk_report *rep)
{
    int err = atomic_load(&seam_read_err);
    if (err)
        return err;
    return coldops_dir.obj_read(o, off, len, buf, flags, rep);
}

static struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    eng *db;
    part *sel[2];
    bool in_swap;
    bool release;
    bool intent_early;
    int intent_calls;
    int reenc_rc;
    int drop_rc;
    size_t got;
} rd_sync;

static void reenc_drop_swap_hook(eng *db)
{
    (void)db;
    pthread_mutex_lock(&rd_sync.mu);
    rd_sync.in_swap = true;
    pthread_cond_broadcast(&rd_sync.cv);
    while (!rd_sync.release)
        pthread_cond_wait(&rd_sync.cv, &rd_sync.mu);
    pthread_mutex_unlock(&rd_sync.mu);
}

static void reenc_drop_intent_hook(eng *db)
{
    (void)db;
    pthread_mutex_lock(&rd_sync.mu);
    rd_sync.intent_calls++;
    if (!rd_sync.release)
        rd_sync.intent_early = true;
    pthread_cond_broadcast(&rd_sync.cv);
    pthread_mutex_unlock(&rd_sync.mu);
}

static void *reenc_drop_reenc_main(void *arg)
{
    (void)arg;
    rd_sync.reenc_rc = eng_reencode(rd_sync.db, 0, rd_sync.sel, 2, &rd_sync.got);
    return NULL;
}

static void *reenc_drop_drop_main(void *arg)
{
    (void)arg;
    rd_sync.drop_rc = eng_drop_before(rd_sync.db, DAY);
    return NULL;
}

static void reencode_drop_race_case(void)
{
    where w;
    fresh("re-drop-race", &w);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    atomic_store(&NOW, 1000);
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    uint32_t sd = 0;
    CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0);
    /* Partition 0: [A.ec, B.part, C.part] (C overwrites A/B); partition 1: 1 .part kept across drop. */
    write_rows(d.db, sd, 0, 2000, 1000, 1);
    CHECK(eng_flush(d.db) == 0);
    CHECK(settle_key(d.db, 0, NULL) == 0);
    write_rows(d.db, sd, 500000, 2000, 1000, 2);
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, sd, 0, 1500, 1000, 3);
    CHECK(eng_flush(d.db) == 0);
    write_rows(d.db, sd, DAY, 500, 1000, 9);
    CHECK(eng_flush(d.db) == 0);

    part *ps[8];
    size_t np = key_parts(d.db, 0, ps, 8);
    CHECK(np == 3);
    if (np == 3) {
        memset(&rd_sync, 0, sizeof rd_sync);
        pthread_mutex_init(&rd_sync.mu, NULL);
        pthread_cond_init(&rd_sync.cv, NULL);
        rd_sync.db = d.db;
        rd_sync.sel[0] = ps[0];
        rd_sync.sel[1] = ps[1];

        ec_swap_hook = reenc_drop_swap_hook;
        drop_test_intent_hook = reenc_drop_intent_hook;
        pthread_t th_re, th_dr;
        CHECK(pthread_create(&th_re, NULL, reenc_drop_reenc_main, NULL) == 0);

        /* Wait until eng_reencode has set p->reencoding and paused in ec_swap_hook. */
        pthread_mutex_lock(&rd_sync.mu);
        while (!rd_sync.in_swap)
            pthread_cond_wait(&rd_sync.cv, &rd_sync.mu);
        pthread_mutex_unlock(&rd_sync.mu);

        /* Start eng_drop_before(DAY): drop_settle_locked must wait for p->reencoding instead of writing a drop
         * intent while eng_reencode is in flight. */
        CHECK(pthread_create(&th_dr, NULL, reenc_drop_drop_main, NULL) == 0);
        bool saw_pending = false;
        for (int i = 0; i < 500 && !saw_pending; i++) {
            pthread_mutex_lock(&d.db->lock);
            saw_pending = d.db->drop_pending;
            pthread_mutex_unlock(&d.db->lock);
            if (!saw_pending)
                sleep_ms(10);
        }
        CHECK(saw_pending);
        sleep_ms(60); /* without the fix, drop_intent_prepare runs immediately and sets intent_early */

        pthread_mutex_lock(&rd_sync.mu);
        rd_sync.release = true;
        pthread_cond_broadcast(&rd_sync.cv);
        pthread_mutex_unlock(&rd_sync.mu);

        pthread_join(th_re, NULL);
        pthread_join(th_dr, NULL);
        ec_swap_hook = NULL;
        drop_test_intent_hook = NULL;
        pthread_cond_destroy(&rd_sync.cv);
        pthread_mutex_destroy(&rd_sync.mu);

        if (rd_sync.intent_early)
            fprintf(stderr, "REENCODE DROP RACE: drop_intent_prepare ran while p->reencoding was active!\n");
        CHECK(!rd_sync.intent_early && rd_sync.intent_calls == 1);
        CHECK(rd_sync.reenc_rc == 0 && rd_sync.got == 2 && rd_sync.drop_rc == 0);
        size_t a0 = 0, e0 = 0, a1 = 0, e1 = 0;
        key_count(d.db, 0, &a0, &e0);
        key_count(d.db, 1, &a1, &e1);
        CHECK(a0 == 0 && e0 == 0 && a1 == 1 && e1 == 0);
        CHECK(digest(d.db, "s").n == 500);
    }
    unref_all(ps, np);
    CHECK(t_close(&d) == 0);
}

/* child for reencode crash points & crashfs power loss */
static int child_reencode(const char *root)
{
    where w;
    snprintf(w.root, sizeof w.root, "%s", root);
    snprintf(w.db, sizeof w.db, "%s/db", root);
    for (int i = 0; i < 3; i++)
        snprintf(w.st[i], sizeof w.st[i], "%s/st%d", root, i);
    tier_env(&w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tdb d;
    if (t_open(&w, &e, &d) != 0)
        return 3;
    int rc = reencode_key(d.db, 0, NULL);
    int crc = t_close(&d);
    return rc == 0 && crc == 0 ? 0 : 4;
}

/* `undo` >= 0: the power loss undoes that one of the directory operations not synced yet and keeps the others (their number
 * goes to the file `count`); -1: it keeps a random subset. */
static int run_reencode_child(const where *w, const char *crash_at, int warmup, int seed, int undo, const char *count)
{
    pid_t pid = fork();
    if (pid == 0) {
        if (crash_at) {
            setenv("TSDB_SETTLE_CRASH_AT", crash_at, 1);
            char asan[512];
            snprintf(asan, sizeof asan, "%s:detect_leaks=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
        }
        if (warmup >= 0) {
            char asan[512], wu[16], sd[16];
            snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                     getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
            setenv("ASAN_OPTIONS", asan, 1);
            snprintf(wu, sizeof wu, "%d", warmup);
            snprintf(sd, sizeof sd, "%d", seed);
            setenv("LD_PRELOAD", SHIM, 1);
            setenv("CRASHFS_ROOT", w->root, 1);
            setenv("CRASHFS_PROB", "1", 1);
            setenv("CRASHFS_WARMUP", wu, 1);
            setenv("CRASHFS_AT_EXIT", "1", 1);
            setenv("CRASHFS_TEAR", "1", 1);
            setenv("CRASHFS_SEED", sd, 1);
            if (undo >= 0) {
                char u[16];
                snprintf(u, sizeof u, "%d", undo);
                setenv("CRASHFS_UNDO_ONE", u, 1);
                setenv("CRASHFS_UNDO_COUNT", count, 1);
            }
        }
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_settle", "--child-reencode", w->root, "--mutant", mutant, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* A whole intent on disk, the young part it settles still under its own name, and settled_<that name> beside it: that file
 * is an older part's, and recovery would take it for a rename that the swap did. */
static bool old_copy_under_intent(const where *w, const char *young)
{
    char p[2 * PATH_MAX], buf[4096];
    snprintf(p, sizeof p, "%s/%s", w->db, young);
    if (access(p, F_OK) != 0)
        return false;
    snprintf(p, sizeof p, "%s/settled_%s", w->db, young);
    if (access(p, F_OK) != 0)
        return false;
    bool whole = false;
    DIR *d = opendir(w->db);
    for (struct dirent *e; d && (e = readdir(d)) != NULL;) {
        if (strncmp(e->d_name, "txn_", 4))
            continue;
        snprintf(p, sizeof p, "%s/%.*s", w->db, NAME_MAX, e->d_name);
        FILE *f = fopen(p, "r");
        size_t n = f ? fread(buf, 1, sizeof buf, f) : 0;
        if (f)
            fclose(f);
        whole |= n > 0 && intent_unseal(buf, n);
    }
    if (d)
        closedir(d);
    return whole;
}

static int reencode_reopen_check(const where *w, acc want, const char *what)
{
    tier_env(w, QUIET_GRACE, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tdb d;
    bool manual = atomic_exchange(&ecgc_test_manual, true);
    int rc = t_open(w, &e, &d);
    atomic_store(&ecgc_test_manual, manual);
    CHECK(rc == 0);
    if (rc) {
        fprintf(stderr, "  (reencode %s: reopen %d)\n", what, rc);
        return -1;
    }
    graveyard_purge(d.db, false);
    ecgc_tier_work(d.t);
    ecgc_tier_work(d.t);
    graveyard_purge(d.db, false);
    stores_exact(w, d.db, what);
    CHECK(same(digest(d.db, "s"), want));
    size_t all, ec;
    key_count(d.db, 0, &all, &ec);
    int st = (all == 1 && ec == 1) ? 2 : (all == 3 && ec == 2) ? 1 : -1;
    if (st < 0)
        fprintf(stderr, "  (reencode %s: unexpected state all=%zu ec=%zu)\n", what, all, ec);
    CHECK(st > 0);
    CHECK(count_names(w->db, "tmp_", "") == 0 && count_names(w->db, "txn_", ".intent") == 0);
    t_close(&d);
    return st;
}

typedef struct {
    eng *db;
    int64_t key;
    atomic_bool done;
} bp_arg;

static void *bp_waiter(void *arg)
{
    bp_arg *a = arg;
    db_wait_merges(a->db, a->key);
    atomic_store(&a->done, true);
    return NULL;
}

/* waits until the settle thread's re-encodes failed `want` times in all, and for the round that did to note its wait (it
 * does at the round's end, before the clock may move); whether they did */
static bool wait_refused(uint64_t want, int ms)
{
    for (int i = 0; i < ms / 10 && atomic_load(&reencode_failed) < want; i++)
        sleep_ms(10);
    bool ok = atomic_load(&reencode_failed) == want;
    if (ok)
        wait_rounds(1);
    return ok;
}

/* n settled objects on key 0 and nothing in the granule cache, made while the re-encodes are paused and the reads work */
static void rebackoff_objects(tier *t, eng *db, uint32_t s, int from, int n)
{
    atomic_store(&settle_reencode_pause, true);
    wait_rounds(2); /* no re-encode in flight */
    atomic_store(&seam_read_err, 0);
    for (int k = from; k < from + n; k++) {
        write_rows(db, s, k * 2000000, 2000, 1000, k);
        CHECK(eng_flush(db) == 0);
        CHECK(settle_key(db, 0, NULL) == 0);
    }
    for (int i = 0; i < 500 && eckeep_key_pending(db, 0); i++)
        sleep_ms(10);
    CHECK(!eckeep_key_pending(db, 0));
    part *ps[16];
    size_t np = key_parts(db, 0, ps, 16);
    for (size_t i = 0; i < np; i++) {
        struct ecpart *ep = atomic_load(&ps[i]->ec);
        if (ep)
            eccache_forget(t, 0, ep->rec.oid);
    }
    unref_all(ps, np);
}

/* The settle thread's re-encodes under failures. One refused for now (a store or a server away: UNAVAILABLE) is asked
 * again after ECPOLICY_RETRY_MS, twice as long at each refusal in a row, never longer than ECPOLICY_RETRY_MAX_MS: every
 * settle meanwhile adds an .ec part to the key, so the hour of a real failure let hundreds pile up after a member had
 * been away for seconds (reencodehour). A re-encode that succeeds starts the waits over (reencodenoforget). A real
 * failure (CORRUPT) keeps the hour. */
static void rebackoff_case(void)
{
    where w;
    fresh("rebackoff", &w);
    tier_env(&w, QUIET_GRACE, 86400, 0); /* only re-encodes run by themselves */
    atomic_store(&NOW, 1000);
    atomic_store(&seam_read_err, 0);
    SREC = coldops_dir;
    SREC.name = "srec";
    SREC.obj_read = s_obj_read;
    eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
    tsdb_options o;
    opts_of(&e, &o);
    tier *t = NULL;
    eng *db = NULL;
    atomic_store(&settle_reencode_pause, true);
    CHECK(tier_open(w.db, &o, &t) == 0);
    if (t) {
        tier_attach a = {.ops = &SREC, .make = coldops_dir_make};
        tier_want_attach(t, 0, &a);
        CHECK(eng_open(w.db, &o, &db) == 0);
        tier_want(NULL, 0);
    }
    if (db) {
        uint32_t s = 0;
        size_t all, ec;
        CHECK(eng_series(db, "s", TSDB_FLOAT32, &s) == 0);
        rebackoff_objects(t, db, s, 0, 5); /* one more than ECPOLICY_OBJECTS_MAX_DEFAULT: a re-encode is due */
        uint64_t f = atomic_load(&reencode_failed);
        atomic_store(&seam_read_err, TSDB_ERR_UNAVAILABLE);
        atomic_store(&settle_reencode_pause, false);
        CHECK(wait_refused(++f, 20000));
        wait_rounds(5); /* the clock stands: not asked again */
        CHECK(atomic_load(&reencode_failed) == f);
        /* seconds later it is; and then only after twice as long */
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MS + 1000);
        if (!wait_refused(++f, 20000)) { /* reencodehour */
            fprintf(stderr, "FAIL rebackoff: a re-encode refused for now was not asked again after seconds\n");
            failures++;
            goto close;
        }
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MS + 1000);
        wait_rounds(5);
        CHECK(atomic_load(&reencode_failed) == f);
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MS);
        CHECK(wait_refused(++f, 20000));
        /* the wait stops growing at the cap: from here every ECPOLICY_RETRY_MAX_MS brings one attempt */
        for (int i = 0; i < 6; i++) {
            atomic_fetch_add(&NOW, ECPOLICY_RETRY_MAX_MS + 1000);
            CHECK(wait_refused(++f, 20000));
        }
        key_count(db, 0, &all, &ec);
        CHECK(all == 5 && ec == 5);
        /* reads work again: combined at the next attempt */
        atomic_store(&seam_read_err, 0);
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MAX_MS + 1000);
        CHECK(wait_parts(db, 0, 1, 1, 20000));
        wait_rounds(2);
        /* the next refusal of the key starts at the first wait again */
        rebackoff_objects(t, db, s, 5, 4);
        f = atomic_load(&reencode_failed);
        atomic_store(&seam_read_err, TSDB_ERR_UNAVAILABLE);
        atomic_store(&settle_reencode_pause, false);
        CHECK(wait_refused(++f, 20000));
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MS + 1000);
        if (!wait_refused(++f, 20000)) { /* reencodenoforget: it went on at the cap */
            fprintf(stderr, "FAIL rebackoff: the first refusal after a success did not start the waits over\n");
            failures++;
            goto close;
        }
        /* a real failure waits the hour, past the cap of the refusals */
        atomic_store(&seam_read_err, TSDB_ERR_CORRUPT);
        atomic_fetch_add(&NOW, 2 * ECPOLICY_RETRY_MS + 1000);
        CHECK(wait_refused(++f, 20000));
        atomic_fetch_add(&NOW, ECPOLICY_RETRY_MAX_MS + 1000);
        wait_rounds(5);
        CHECK(atomic_load(&reencode_failed) == f);
        atomic_store(&seam_read_err, 0);
        atomic_fetch_add(&NOW, HOUR);
        CHECK(wait_parts(db, 0, 1, 1, 20000));
        CHECK(digest(db, "s").n == 9 * 2000);
    close:
        atomic_store(&seam_read_err, 0);
        CHECK(eng_close(db) == 0);
    }
    if (t)
        tier_put(t);
    atomic_store(&settle_reencode_pause, false);
    atomic_store(&seam_read_err, 0);
    printf("  rebackoff: a re-encode refused for now is asked again after seconds, the wait doubling up to its cap, and "
           "from the start after a success; a failed one (CORRUPT) waits the hour\n");
}

static void reencode_case(void)
{
    /* 1. Late-row multi-object re-encode (> ec_objects_max = 4): also verifies eckeep pending skip, mixed .ec + .part,
     * GC of retired objects, and bit-identical answers against an unsettled oracle before and after reopen. */
    {
        where w;
        fresh("re-multi", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        atomic_store(&ecgc_test_manual, true);
        atomic_store(&eckeep_test_pause, true); /* hold settled_ digests pending at first */
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        eng *o = o_open(&w, &e);
        if (d.db && o) {
            uint32_t sd = 0, so = 0;
            CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0 &&
                  eng_series_ex(o, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &so) == 0);
            for (int k = 0; k < 5; k++) {
                write_rows(d.db, sd, k * 500000, 4000, 1000, k);
                write_rows(o, so, k * 500000, 4000, 1000, k);
                /* overlapping timestamps: newer objects must win */
                write_rows(d.db, sd, 0, 500, 1000, k + 10);
                write_rows(o, so, 0, 500, 1000, k + 10);
                CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            /* 6th part: a young .part (level 1 via optimize) above the 5 .ec objects */
            write_rows(d.db, sd, 5 * 500000, 2000, 1000, 20);
            write_rows(o, so, 5 * 500000, 2000, 1000, 20);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            CHECK(eng_optimize(d.db) == 0); /* young .part reaches level 1; .ec barriers untouched */
            acc want = digest(o, "s");
            CHECK(same(digest(d.db, "s"), want));

            /* While eckeep digest is pending, policy MUST skip key 0 */
            wait_rounds(5);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 6 && ec == 5);

            /* Unpause eckeep: digests finish, policy triggers re-encode (> 4 combinable .ec objects) */
            atomic_store(&eckeep_test_pause, false);
            CHECK(wait_parts(d.db, 0, 1, 1, 20000));
            CHECK(same(digest(d.db, "s"), want));
            /* Wait for the settle thread (and stats sweeper) to drop their refs to the 5 retired .ec parts */
            wait_rounds(2);
            for (int i = 0; i < 200; i++) {
                ecgc_counters gc;
                ecgc_get_counters(d.t, &gc);
                if (gc.holds == 0)
                    break;
                sleep_ms(10);
            }
            /* Retired .ec objects go through r7-gc leaving only the 1 new object's chunks */
            gc_round(d.db);
            stores_exact(&w, d.db, "re-multi after gc");

            CHECK(t_close(&d) == 0);
            CHECK(t_open(&w, &e, &d) == 0);
            if (d.db) {
                CHECK(same(digest(d.db, "s"), want));
                key_count(d.db, 0, &all, &ec);
                CHECK(all == 1 && ec == 1);
            }
        }
        atomic_store(&eckeep_test_pause, false);
        atomic_store(&ecgc_test_manual, false);
        t_close(&d);
        if (o)
            eng_close(o);
    }

    /* 2. Tombstone-heavy re-encode: <= 10% does not trigger, > 10% triggers; 100% deletion yields empty .part. */
    {
        where w;
        fresh("re-tomb", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        eng *o = o_open(&w, &e);
        if (d.db && o) {
            uint32_t sd = 0, so = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &sd) == 0 && eng_series(o, "s", TSDB_FLOAT32, &so) == 0);
            write_rows(d.db, sd, 0, 20000, 1000, 0);
            write_rows(o, so, 0, 20000, 1000, 0);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            CHECK(settle_key(d.db, 0, NULL) == 0);
            /* Wait for eckeep digest of settled_ copy */
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            /* Delete 5% (1000 of 20000 rows): below 10% threshold, must NOT trigger re-encode */
            CHECK(eng_delete_range(d.db, sd, 0, 1000 * 1000) == 0);
            CHECK(eng_delete_range(o, so, 0, 1000 * 1000) == 0);
            wait_rounds(5);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 2 && ec == 1);
            /* Delete another 15% (3000 rows, total 20% > 10%): MUST trigger re-encode */
            CHECK(eng_delete_range(d.db, sd, 1000 * 1000, 4000 * 1000) == 0);
            CHECK(eng_delete_range(o, so, 1000 * 1000, 4000 * 1000) == 0);
            CHECK(wait_parts(d.db, 0, 1, 1, 20000));
            acc want = digest(o, "s");
            CHECK(want.n == 16000 && same(digest(d.db, "s"), want));

            /* Delete 100% of remaining rows: re-encode yields 1 empty .part (ng == 0, ec == 0) */
            CHECK(eng_delete_range(d.db, sd, 0, DAY) == 0);
            CHECK(eng_delete_range(o, so, 0, DAY) == 0);
            CHECK(wait_parts(d.db, 0, 1, 0, 20000));
            CHECK(digest(d.db, "s").n == 0);
            CHECK(t_close(&d) == 0);
            CHECK(t_open(&w, &e, &d) == 0);
            if (d.db)
                CHECK(digest(d.db, "s").n == 0);
        }
        t_close(&d);
        if (o)
            eng_close(o);
    }

    /* 3. Hidden row's tombstone over an older part (reencodedroptomb) & output ranking (reencoderankdown). */
    {
        where w;
        fresh("re-tomb-rank", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        eng *o = o_open(&w, &e);
        if (d.db && o) {
            uint32_t sd = 0, so = 0;
            CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0 &&
                  eng_series_ex(o, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &so) == 0);
            /* p0 (stays below re-encode window): rows at [0, 5000s) with salt 1 */
            write_rows(d.db, sd, 0, 5000, 1000, 1);
            write_rows(o, so, 0, 5000, 1000, 1);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            /* p1 (.ec): overwrites [2000s, 5000s) with salt 2 + adds [5000s, 8000s) */
            write_rows(d.db, sd, 2000 * 1000, 6000, 1000, 2);
            write_rows(o, so, 2000 * 1000, 6000, 1000, 2);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            part *ps[8];
            size_t n = key_parts(d.db, 0, ps, 8);
            CHECK(n == 2);
            if (n == 2)
                CHECK(eng_settle(d.db, 0, &ps[1], 1, NULL) == 0); /* settle p1 only; p0 stays young .part below */
            unref_all(ps, n);
            /* p2 (young tombstone .part): deletes [0, 1500s) which hides rows in p0! */
            CHECK(eng_delete_range(d.db, sd, 0, 1500 * 1000) == 0);
            CHECK(eng_delete_range(o, so, 0, 1500 * 1000) == 0);
            /* p3 (young .part): overwrites [3000s, 5000s) with salt 3 */
            write_rows(d.db, sd, 3000 * 1000, 2000, 1000, 3);
            write_rows(o, so, 3000 * 1000, 2000, 1000, 3);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            acc want = digest(o, "s");
            CHECK(same(digest(d.db, "s"), want));

            /* Re-encode suffix {p1 (.ec), p2 (tomb .part), p3 (.part)} above p0 (.part).
             * - reencodedroptomb drops p2's tombstone -> logical digest aborts eng_reencode (rc != 0)!
             * - reencoderankdown ranks output below p0 -> p0's salt 1 overwrites salt 2/3 -> digest mismatch! */
            n = key_parts(d.db, 0, ps, 8);
            CHECK(n == 4);
            if (n == 4) {
                size_t got = 0;
                int rc = eng_reencode(d.db, 0, ps + 1, 3, &got);
                CHECK(rc == 0 && got == 3);
                CHECK(same(digest(d.db, "s"), want));
            }
            unref_all(ps, n);
        }
        t_close(&d);
        if (o)
            eng_close(o);
    }

    /* 4. max_part_bytes cap: 5 objects each > max_part_bytes/2 must NOT trigger forever. */
    {
        where w;
        fresh("re-maxbytes", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        /* 1 byte: no two objects fit together, so the settle thread leaves the five alone until this open is closed (without
         * a limit it re-encoded them right away where the close came late) */
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1, .max_part_bytes = 1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        uint64_t obj_sz = 0;
        if (d.db) {
            uint32_t sd = 0;
            CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0);
            for (int k = 0; k < 5; k++) {
                write_rows(d.db, sd, k * 500000, 5000, 1000, NOISY);
                CHECK(eng_flush(d.db) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            part *ps[8];
            size_t n = key_parts(d.db, 0, ps, 8);
            CHECK(n == 5);
            if (n == 5) {
                struct ecpart *ep = atomic_load(&ps[0]->ec);
                CHECK(ep != NULL);
                if (ep)
                    obj_sz = ep->rec.object_len;
            }
            unref_all(ps, n);
            CHECK(t_close(&d) == 0);
        }
        CHECK(obj_sz > 0);
        /* Reopen with max_part_bytes = obj_sz + obj_sz/2 (< 2 objects): 0 combinable pairs -> never triggers! */
        e.max_part_bytes = obj_sz + obj_sz / 2;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            uint64_t r0 = atomic_load(&reencode_done) + atomic_load(&reencode_failed);
            wait_rounds(6);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 5 && ec == 5);
            CHECK(atomic_load(&reencode_done) + atomic_load(&reencode_failed) == r0);
            CHECK(t_close(&d) == 0);
        }
        /* Reopen with max_part_bytes = 2*obj_sz + obj_sz/2 (2 objects fit): combines 2 -> 4 objects, then stops! */
        e.max_part_bytes = 2 * obj_sz + obj_sz / 2;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            CHECK(wait_parts(d.db, 0, 4, 4, 20000));
            wait_rounds(2); /* let eng_reencode finish incrementing reencode_done */
            uint64_t r1 = atomic_load(&reencode_done);
            wait_rounds(5);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 4 && ec == 4 && atomic_load(&reencode_done) == r1);
            CHECK(t_close(&d) == 0);
        }
    }

    /* 5. DOWN store / seam UNAVAILABLE / seam CORRUPT aborts without marking .ec damaged or bumping merge_fail_seq;
     * catches reencodemarkunavail; tests per-key re-encode backoff. */
    {
        where w;
        fresh("re-down", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        atomic_store(&seam_read_err, 0);
        SREC = coldops_dir;
        SREC.name = "srec";
        SREC.obj_read = s_obj_read;
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tsdb_options o;
        opts_of(&e, &o);
        tier *t = NULL;
        eng *db = NULL;
        CHECK(tier_open(w.db, &o, &t) == 0);
        if (t) {
            tier_attach a = {.ops = &SREC, .make = coldops_dir_make};
            tier_want_attach(t, 0, &a);
            CHECK(eng_open(w.db, &o, &db) == 0);
            tier_want(NULL, 0);
        }
        if (db) {
            atomic_store(&settle_reencode_pause, true); /* run eng_reencode manually before testing thread backoff */
            uint32_t sd = 0;
            CHECK(eng_series_ex(db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0);
            for (int k = 0; k < 5; k++) {
                write_rows(db, sd, k * 500000, 2000, 1000, k);
                CHECK(eng_flush(db) == 0);
                CHECK(settle_key(db, 0, NULL) == 0);
            }
            for (int i = 0; i < 500 && eckeep_key_pending(db, 0); i++)
                sleep_ms(10);
            /* Forget cached granules so merge_parts_reencode reads through SREC.obj_read */
            part *ps[8];
            size_t n = key_parts(db, 0, ps, 8);
            CHECK(n == 5);
            for (size_t i = 0; i < n; i++) {
                struct ecpart *ep = atomic_load(&ps[i]->ec);
                if (ep)
                    eccache_forget(t, 0, ep->rec.oid);
            }
            uint64_t seq0 = db->merge_fail_seq;
            /* 5a: Seam returns TSDB_ERR_UNAVAILABLE (store went down during read) */
            atomic_store(&seam_read_err, TSDB_ERR_UNAVAILABLE);
            CHECK(eng_reencode(db, 0, ps, n, NULL) == TSDB_ERR_UNAVAILABLE);
            for (size_t i = 0; i < n; i++)
                CHECK(!atomic_load(&ps[i]->damaged));
            CHECK(db->merge_fail_seq == seq0);
            /* 5b: Seam returns TSDB_ERR_CORRUPT */
            atomic_store(&seam_read_err, TSDB_ERR_CORRUPT);
            CHECK(eng_reencode(db, 0, ps, n, NULL) == TSDB_ERR_CORRUPT);
            for (size_t i = 0; i < n; i++)
                CHECK(!atomic_load(&ps[i]->damaged));
            CHECK(db->merge_fail_seq == seq0);
            /* 5c: Per-key re-encode backoff: mark failed at NOW, verify thread skips within 1h, retries after 1h */
            ecpolicy_reencode_failed(db, 0, atomic_load(&NOW));
            atomic_store(&seam_read_err, 0);
            atomic_store(&settle_reencode_pause, false);
            atomic_store(&NOW, 1000 + HOUR - 1000);
            wait_rounds(5);
            size_t all, ec;
            key_count(db, 0, &all, &ec);
            CHECK(all == 5 && ec == 5);
            atomic_store(&NOW, 1000 + HOUR + 1000);
            CHECK(wait_parts(db, 0, 1, 1, 20000));
            unref_all(ps, n);
            CHECK(eng_close(db) == 0);
        }
        if (t)
            tier_put(t);
        atomic_store(&settle_reencode_pause, false);
        atomic_store(&seam_read_err, 0);
    }

    /* 6. Backpressure: db_wait_merges counts an in-flight re-encode and wakes when it finishes. */
    {
        where w;
        fresh("re-bp", &w);
        tier_env(&w, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            /* Give db_wait_merges nmergers=1 without starting a merge thread, and create > PARTS_TO_DELAY_INSERT parts */
            d.db->nmergers = 1;
            uint32_t sd = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &sd) == 0);
            for (int k = 0; k < PARTS_TO_DELAY_INSERT + 2; k++) {
                write_rows(d.db, sd, k * 10000, 10, 1000, k);
                CHECK(eng_flush(d.db) == 0);
            }
            part *ps[PARTS_TO_DELAY_INSERT + 4];
            size_t n = key_parts(d.db, 0, ps, PARTS_TO_DELAY_INSERT + 4);
            CHECK(n == PARTS_TO_DELAY_INSERT + 2);
            /* Mark every part settling + reencoding so no merge pairs exist, ONLY reencoding */
            pthread_mutex_lock(&d.db->lock);
            for (size_t i = 0; i < n; i++) {
                ps[i]->settling = true;
                ps[i]->reencoding = true;
            }
            pthread_mutex_unlock(&d.db->lock);
            bp_arg a = {.db = d.db, .key = 0};
            atomic_init(&a.done, false);
            pthread_t th;
            CHECK(pthread_create(&th, NULL, bp_waiter, &a) == 0);
            sleep_ms(120);
            CHECK(!atomic_load(&a.done)); /* db_wait_merges MUST wait while reencoding is in flight */
            /* Clear reencoding (leaving settling barriers): db_wait_merges wakes and returns immediately! */
            pthread_mutex_lock(&d.db->lock);
            for (size_t i = 0; i < n; i++)
                ps[i]->reencoding = false;
            pthread_cond_broadcast(&d.db->merged_cv);
            pthread_mutex_unlock(&d.db->lock);
            pthread_join(th, NULL);
            CHECK(atomic_load(&a.done));
            pthread_mutex_lock(&d.db->lock);
            for (size_t i = 0; i < n; i++)
                ps[i]->settling = false;
            pthread_mutex_unlock(&d.db->lock);
            unref_all(ps, n);
            d.db->nmergers = 0;
            CHECK(t_close(&d) == 0);
        }
    }

    /* 7. Eager mode bounded: > ec_objects_max objects collapse under eager=1. */
    {
        where w;
        fresh("re-eager", &w);
        tier_env(&w, 1, 86400, 1);
        atomic_store(&NOW, 1000);
        atomic_store(&settle_reencode_pause, true);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            uint32_t sd = 0;
            CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0);
            for (int k = 0; k < 6; k++) {
                write_rows(d.db, sd, k * 500000, 1000, 1000, k);
                CHECK(eng_flush(d.db) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            acc want = digest(d.db, "s");
            atomic_store(&NOW, 10 * DAY);
            atomic_store(&settle_reencode_pause, false);
            CHECK(wait_parts(d.db, 0, 1, 1, 20000));
            CHECK(same(digest(d.db, "s"), want));
            CHECK(t_close(&d) == 0);
        }
        atomic_store(&settle_reencode_pause, false);
    }

    /* 7b. TSDB_TEST_TIER reencode_objects / reencode_tomb_pct overrides in ecpolicy_pick_reencode. */
    {
        where w;
        fresh("re-override", &w);
        char spec[4 * PATH_MAX + 160];
        snprintf(spec, sizeof spec,
                 "k=2,m=1,dirs=%s:%s:%s,grace_s=%d,coarse_s=86400,eager=0,reencode_objects=2,reencode_tomb_pct=5",
                 w.st[0], w.st[1], w.st[2], QUIET_GRACE);
        setenv("TSDB_TEST_TIER", spec, 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        atomic_store(&NOW, 1000);
        atomic_store(&settle_reencode_pause, true);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            uint32_t sd = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &sd) == 0);
            /* 3 settled objects (> reencode_objects=2, below default 4): MUST collapse to 1 .ec object */
            for (int k = 0; k < 3; k++) {
                write_rows(d.db, sd, k * 5000000LL, 4000, 1000, k);
                CHECK(eng_flush(d.db) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            acc want = digest(d.db, "s");
            CHECK(want.n == 12000);
            atomic_store(&settle_reencode_pause, false);
            CHECK(wait_parts(d.db, 0, 1, 1, 20000));
            CHECK(same(digest(d.db, "s"), want));
            /* 6% deletion (720 of 12000 rows: > reencode_tomb_pct=5, below default 10%): MUST trigger re-encode */
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            CHECK(eng_delete_range(d.db, sd, 0, 720 * 1000) == 0);
            CHECK(wait_parts(d.db, 0, 1, 1, 20000));
            CHECK(digest(d.db, "s").n == 12000 - 720);
            CHECK(t_close(&d) == 0);
        }
        atomic_store(&settle_reencode_pause, false);
    }

    /* 7c. TSDB_TEST_TIER reencode_max_bytes override keeps an oversized older .ec below the re-encode window. */
    {
        where w;
        fresh("re-maxb-ov", &w);
        char spec[4 * PATH_MAX + 192];
        snprintf(spec, sizeof spec,
                 "k=2,m=1,dirs=%s:%s:%s,grace_s=%d,coarse_s=86400,eager=0,reencode_objects=2,reencode_max_bytes=16384",
                 w.st[0], w.st[1], w.st[2], QUIET_GRACE);
        setenv("TSDB_TEST_TIER", spec, 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        atomic_store(&NOW, 1000);
        atomic_store(&settle_reencode_pause, true);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            uint32_t sd = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &sd) == 0);
            /* p0: > 16 KiB incompressible float32 rows -> stays below reencode_max_bytes=16384 */
            write_rows(d.db, sd, 0, 6000, 1000, NOISY);
            CHECK(eng_flush(d.db) == 0);
            CHECK(settle_key(d.db, 0, NULL) == 0);
            /* p1..p3: 3 tiny .ec objects (< 4 KiB each, combined < 16 KiB) above p0 */
            for (int k = 0; k < 3; k++) {
                write_rows(d.db, sd, (10000LL + k * 1000LL) * 1000, 200, 1000, k);
                CHECK(eng_flush(d.db) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            /* p4: young tombstone hiding rows in p0 (requires tombs_below=true on the re-encode of p1..p4) */
            CHECK(eng_delete_range(d.db, sd, 0, 500 * 1000) == 0);
            for (int i = 0; i < 500 && eckeep_key_pending(d.db, 0); i++)
                sleep_ms(10);
            acc want = digest(d.db, "s");
            CHECK(want.n == 5500 + 600);
            atomic_store(&settle_reencode_pause, false);
            /* p0 remains untouched while p1..p4 re-encode into 1 .ec -> 2 .ec parts total */
            CHECK(wait_parts(d.db, 0, 2, 2, 20000));
            CHECK(same(digest(d.db, "s"), want));
            CHECK(t_close(&d) == 0);
        }
        atomic_store(&settle_reencode_pause, false);
    }

    /* 8. Crash points & crashfs power loss at every step of a re-encode swap (2 .ec + 1 .part -> 1 .ec). */
    const bool old_mutant = !strcmp(mutant, "oldsettled") || !strcmp(mutant, "oldnosync");
    if (!quick || !strcmp(mutant, "none") || old_mutant) {
        where base, w;
        fresh("re-pbase", &base);
        tier_env(&base, QUIET_GRACE, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0, .lifetime_s = -1};
        tdb d;
        CHECK(t_open(&base, &e, &d) == 0);
        acc want = {0, 0, 0};
        if (d.db) {
            uint32_t sd = 0;
            CHECK(eng_series_ex(d.db, "s", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &sd) == 0);
            for (int k = 0; k < 2; k++) {
                write_rows(d.db, sd, k * 500000, 4000, 1000, k);
                CHECK(eng_flush(d.db) == 0);
                CHECK(settle_key(d.db, 0, NULL) == 0);
            }
            write_rows(d.db, sd, 1000000, 4000, 1000, 2);
            CHECK(eng_flush(d.db) == 0);
            want = digest(d.db, "s");
            CHECK(t_close(&d) == 0);
        }
        /* an older part's settled_ file under the young part's name (oldsettled_case says why): gone before the intent */
        char cmd[3 * PATH_MAX + 64], old[NAME_MAX + 1] = "";
        DIR *dd = opendir(base.db);
        for (struct dirent *de; dd && (de = readdir(dd)) != NULL;)
            if (!strncmp(de->d_name, "p0_", 3) && strstr(de->d_name, ".part"))
                snprintf(old, sizeof old, "%.*s", NAME_MAX - 8, de->d_name);
        if (dd)
            closedir(dd);
        snprintf(cmd, sizeof cmd, "cp '%s/%s' '%s/settled_%s'", base.db, old, base.db, old);
        CHECK(old[0] && system(cmd) == 0);
        const char *pts[] = {"after-put", "after-ec-tmp", "after-intent", "between-renames:1", "between-renames:2",
                             "between-renames:3", "before-unlink"};
        for (size_t i = 0; i < sizeof pts / sizeof *pts; i++) {
            fresh("re-cp", &w);
            snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", w.root, base.root, w.root);
            CHECK(system(cmd) == 0);
            CHECK(run_reencode_child(&w, pts[i], -1, 0, -1, NULL) == 99);
            if (old_copy_under_intent(&w, old)) {
                fprintf(stderr, "FAIL re-encode: OLD COPY UNDER THE INTENT: settled_%s at %s\n", old, pts[i]);
                failures++;
            }
            int st = reencode_reopen_check(&w, want, pts[i]);
            if (i < 2)
                CHECK(st == 1); /* before intent: original 2 .ec + 1 .part stay */
            else
                CHECK(st == 2); /* intent durable: rolled forward to 1 .ec */
        }
        if (!quick && access(SHIM, R_OK) == 0) {
            int crashes = 0, fwd = 0, back = 0, seeds = 3;
            bool finished = false;
            for (int k = 0; k < 4000 && !finished; k++)
                for (int sd = 0; sd < seeds; sd++) {
                    fresh("re-pl", &w);
                    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", w.root, base.root, w.root);
                    CHECK(system(cmd) == 0);
                    int code = run_reencode_child(&w, NULL, k, k * 7 + sd + 1, -1, NULL);
                    CHECK(code == 99 || code == 0);
                    if (code != 99 && code != 0) {
                        k = 1 << 20;
                        break;
                    }
                    crashes += code == 99;
                    int st = reencode_reopen_check(&w, want, "reencode power loss");
                    if (code == 0) {
                        finished = true;
                        CHECK(st == 2);
                    }
                    fwd += st == 2;
                    back += st == 1;
                }
            CHECK(finished && crashes > 20 && back > 0 && fwd > 0);
        }
        /* and each directory operation that is not synced undone alone, the others kept: which steps rely on the order in
         * which the disk got two of them does not depend on a seed then */
        if ((!quick || old_mutant) && access(SHIM, R_OK) == 0) {
            char count[2 * PATH_MAX];
            int runs = 0, intents = 0, bad = 0;
            bool finished = false;
            for (int k = 0; k < 4000 && !finished && bad < 3; k++)
                for (int u = 0, nu = 1; u < nu && bad < 3; u++) {
                    fresh("re-undo", &w);
                    snprintf(count, sizeof count, "%s.count", w.root);
                    unlink(count);
                    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", w.root, base.root, w.root);
                    CHECK(system(cmd) == 0);
                    int code = run_reencode_child(&w, NULL, k, 1, u, count);
                    CHECK(code == 99 || code == 0);
                    finished |= code != 99;
                    FILE *f = u == 0 && code == 99 ? fopen(count, "r") : NULL;
                    if (f) {
                        CHECK(fscanf(f, "%d", &nu) == 1);
                        fclose(f);
                    }
                    runs++;
                    intents += count_names(w.db, "txn_", ".intent") > 0;
                    if (old_copy_under_intent(&w, old)) {
                        fprintf(stderr, "FAIL re-encode: OLD COPY UNDER THE INTENT: settled_%s, power lost before operation "
                                        "%d, unsynced operation %d undone\n", old, k, u);
                        failures++;
                        bad++;
                    } else if (reencode_reopen_check(&w, want, "reencode power loss, one operation undone") < 0) {
                        bad++;
                    }
                }
            CHECK(bad || (finished && runs > 20 && intents > 3));
        }
    }
    /* 9. Concurrent eng_reencode + eng_drop_before: drop_settle_locked must wait for p->reencoding before unlocked
     * drop intent preparation so a drop intent and a re-encode intent never overlap on disk. */
    if (!strcmp(mutant, "none"))
        reencode_drop_race_case();

    printf("  reencode: multi-object E6 (>4 + eckeep pending + gc), tombstone-heavy (>10%% & 100%% empty .part), "
           "hidden-row tombstone & ranking, max_part_bytes cap, DOWN/CORRUPT without damaged/merge_fail_seq + backoff, "
           "backpressure, eager, crash points & power loss\n");
}

/* P-37 regression test: check_stripe zero-copy fast path (granules wholly inside a stripe) vs cross-stripe assembly
 * buffer (granules spanning stripe boundaries), including corrupt-CRC detection in both paths. */
static void zc_stripe_case(void)
{
    where w;
    fresh("zcstripe", &w);
    tier_env(&w, 3600, 86400, 0);
    eopts e = {.merge_threads = 0, .classes = 1};
    tdb d;
    CHECK(t_open(&w, &e, &d) == 0);
    if (!d.db)
        return;
    /* Write enough rows across multiple series so the part has many granules (several > 4 KiB) spanning multiple
     * stripes, exercising both in-stripe zero-copy hashing and cross-stripe f->asmb assembly + class decode. */
    for (int si = 0; si < 6; si++) {
        char nm[32];
        snprintf(nm, sizeof nm, "zc_%d", si);
        uint32_t s = 0;
        CHECK(eng_series(d.db, nm, TSDB_FLOAT32, &s) == 0);
        write_rows(d.db, s, 0, 20000, 1000, si * 100);
    }
    CHECK(eng_flush(d.db) == 0);
    acc want[6];
    for (int si = 0; si < 6; si++) {
        char nm[32];
        snprintf(nm, sizeof nm, "zc_%d", si);
        want[si] = digest(d.db, nm);
    }
    part *p[4];
    size_t n = key_parts(d.db, 0, p, 4);
    CHECK(n == 1 && p[0]->ng >= 10);
    CHECK(eng_settle(d.db, 0, p, n, NULL) == 0);
    unref_all(p, n);
    for (int si = 0; si < 6; si++) {
        char nm[32];
        snprintf(nm, sizeof nm, "zc_%d", si);
        CHECK(same(digest(d.db, nm), want[si]));
    }
    /* Now write a second partition with many granules, corrupt one wholly-in-stripe granule and one cross-stripe
     * boundary granule (in separate runs), and verify both fail with TSDB_ERR_CORRUPT. */
    for (int mode = 0; mode < 2; mode++) {
        where w2;
        fresh(mode == 0 ? "zc_bad_in" : "zc_bad_span", &w2);
        tier_env(&w2, 3600, 86400, 0);
        tdb d2;
        CHECK(t_open(&w2, &e, &d2) == 0);
        if (!d2.db)
            continue;
        uint32_t s = 0;
        CHECK(eng_series(d2.db, "s", TSDB_FLOAT64, &s) == 0);
        const size_t NR = 40000;
        int64_t *ts = malloc(NR * sizeof *ts);
        double *vs = malloc(NR * sizeof *vs);
        CHECK(ts && vs);
        uint64_t rng = 0x9e3779b97f4a7c15ull;
        for (size_t i = 0; i < NR; i++) {
            rng = rng * 6364136223846793005ull + 1442695040888963407ull;
            ts[i] = (int64_t)i * 1000 + (int64_t)(rng & 511);
            vs[i] = (double)(int64_t)rng * 1e-12;
        }
        CHECK(eng_insert_series(d2.db, TSDB_FLOAT64, s, ts, vs, NR) == 0);
        free(ts);
        free(vs);
        CHECK(eng_flush(d2.db) == 0);
        part *p2[4];
        size_t n2 = key_parts(d2.db, 0, p2, 4);
        CHECK(n2 == 1 && p2[0]->ng >= 4);
        if (n2 == 1) {
            chunk_geom g;
            CHECK(chunk_geom_derive(&g, 2, 1, p2[0]->map_len) == 0);
            uint64_t sw = (uint64_t)g.k * g.cell;
            uint32_t target_g = 0;
            bool found_g = false;
            for (uint32_t gi = 0; gi < p2[0]->ng; gi++) {
                granule gr;
                gx_load(p2[0], gi, GW_LOC | GW_TIME, &gr);
                uint64_t goff = gr.off;
                uint64_t gend = goff + gr.ts_len + gr.val_len;
                bool spans = (goff / sw) != ((gend - 1) / sw);
                if ((mode == 0 && !spans) || (mode == 1 && spans)) {
                    target_g = gi;
                    found_g = true;
                    break;
                }
            }
            CHECK(found_g);
            if (found_g) {
                flip(w2.db, p2[0]->name, gran_byte(p2[0], target_g));
                CHECK(eng_settle(d2.db, 0, p2, 1, NULL) == TSDB_ERR_CORRUPT);
                CHECK(atomic_load(&p2[0]->damaged));
            }
        }
        unref_all(p2, n2);
        t_close(&d2);
    }
    t_close(&d);
    printf("  zc_stripe: in-stripe zero-copy and cross-stripe granule CRC + class-decode checks ok\n");
}

/* ------------------------------------------------------------ R15 settle policy (tier_after_s, tier_high_pct, k'+m UP) */

static void r15_init_tiers_db(const where *w, const tiers_settings *gs, int classes)
{
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    o.partition_classes = classes;
    o.stats = -1;
    o.latest_cache = 0;
    tsdb *db = NULL;
    CHECK(tsdb_open(w->db, &o, &db) == 0 && db != NULL);
    if (db)
        CHECK(tsdb_close(db) == 0);
    for (int i = 0; i < 3; i++)
        CHECK(tsdb_tier_add_dir(w->db, w->st[i], "hdd", TSDB_TIER_ALLOW_SHARED_DEV) == 0);
    if (gs) {
        int dfd = open(w->db, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        CHECK(dfd >= 0);
        if (dfd >= 0) {
            CHECK(tiers_append_settings(dfd, true, TIERS_VOL_ALL, gs) == 0);
            close(dfd);
        }
    }
}

static atomic_int r15_drop_hook_hits;
static void r15_high_fill_drop_hook(eng *db, const part *p, uint64_t stripe)
{
    (void)db;
    (void)p;
    if (stripe == SETTLE_HOOK_PREPARED) {
        ecpolicy_set_test_fill_pct(50);
        atomic_fetch_add(&r15_drop_hook_hits, 1);
    }
}

static int r15_count_substr(const char *hay, const char *needle)
{
    int n = 0;
    size_t len = strlen(needle);
    for (const char *p = hay; (p = strstr(p, needle)) != NULL; p += len)
        n++;
    return n;
}

static void r15policy_case(void)
{
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");

    /* 1. Age-based settling from TIERS: default tier_after_s = 7 days (not grace_s = 3600s) for class 0 and coarse
     *    class 1 (part by part, at most once per coarse_s). Kills `afterignored`. */
    {
        where w;
        fresh("r15age", &w);
        r15_init_tiers_db(&w, NULL, 1);
        atomic_store(&NOW, 1000);
        ecpolicy_set_test_fill_pct(10); /* isolate age trigger from host disk fill */
        eopts e = {.merge_threads = 0, .classes = 1};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0 && d.db != NULL);
        eng *o = o_open(&w, &e);
        if (d.db && o) {
            const tier_settings *ts = tier_eng_settings(d.db);
            CHECK(ts && ts->from_tiers && ts->tier_after_s == TIERS_AFTER_S_DEFAULT &&
                  ts->tier_high_pct == TIERS_HIGH_PCT_DEFAULT);
            uint32_t s0 = 0, s1 = 0, os0 = 0, os1 = 0;
            CHECK(eng_series(d.db, "s0", TSDB_FLOAT32, &s0) == 0 && eng_series(d.db, "s1", TSDB_FLOAT32, &s1) == 0);
            CHECK(eng_series(o, "s0", TSDB_FLOAT32, &os0) == 0 && eng_series(o, "s1", TSDB_FLOAT32, &os1) == 0);
            int64_t t0 = 0;
            CHECK(eng_class_switch(d.db, s0, 0, &t0) == 0 && eng_class_switch(o, os0, 0, &t0) == 0);
            CHECK(eng_class_switch(d.db, s1, 1, &t0) == 0 && eng_class_switch(o, os1, 1, &t0) == 0);
            /* Class-0 day 0 key (k = 0): [0, DAY). */
            write_rows(d.db, s0, 0, 5000, 2000, 0);
            write_rows(o, os0, 0, 5000, 2000, 0);
            /* Class-1 week 0 key (k = 1): part 1 on day 0, part 2 on day 5. */
            write_rows(d.db, s1, 0, 2000, 10000, 1);
            write_rows(o, os1, 0, 2000, 10000, 1);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            write_rows(d.db, s1, 5 * DAY, 2000, 10000, 2);
            write_rows(o, os1, 5 * DAY, 2000, 10000, 2);
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);

            size_t all, ec;
            /* Past grace_s (3600s) after day 0 end, well before tier_after_s (7d): NOTHING settles! */
            atomic_store(&NOW, DAY + HOUR + 1000);
            wait_rounds(5);
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 1 && ec == 0);
            key_count(d.db, 1, &all, &ec);
            CHECK(all == 2 && ec == 0);

            /* 6 days: still before tier_after_s for both day 0 and week 0 part 1. */
            atomic_store(&NOW, 6 * DAY);
            wait_rounds(5);
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 1 && ec == 0);
            key_count(d.db, 1, &all, &ec);
            CHECK(all == 2 && ec == 0);

            /* 1 minute short of DAY + 7*DAY: day 0 still must NOT settle; week 0 part 1 (day 0) IS > 7d old so only
             * part 1 settles, not part 2. */
            atomic_store(&NOW, DAY + 7 * DAY - 60000);
            for (int i = 0; i < 2000; i++) {
                key_count(d.db, 1, &all, &ec);
                if (ec)
                    break;
                sleep_ms(10);
            }
            wait_rounds(5);
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 1 && ec == 0);
            key_count(d.db, 1, &all, &ec);
            CHECK(all == 2 && ec == 1);

            /* Past DAY + tier_after_s (7d): class-0 day 0 settles; week 0 part 2 still held by age & coarse_s. */
            atomic_store(&NOW, DAY + 7 * DAY + 1000);
            CHECK(wait_settled(d.db, 0, 20000));
            wait_rounds(4);
            key_count(d.db, 1, &all, &ec);
            CHECK(all == 2 && ec == 1);

            /* Past coarse_s (7d) after part 1's settle and tier_after_s after part 2: part 2 settles too. */
            atomic_store(&NOW, 15 * DAY + 1000);
            CHECK(wait_settled(d.db, 1, 20000));
            CHECK(same(digest(d.db, "s0"), digest(o, "s0")));
            CHECK(same(digest(d.db, "s1"), digest(o, "s1")));
        }
        t_close(&d);
        if (o)
            eng_close(o);
    }

    /* 1b. Custom TIERS SETTINGS tier_after_s = 2 days. */
    {
        where w;
        fresh("r15age2d", &w);
        tiers_settings gs;
        memset(&gs, 0, sizeof gs);
        gs.set_mask = TSDB_TIER_SET_AFTER;
        gs.tier_after_s = 2 * 86400;
        r15_init_tiers_db(&w, &gs, 0);
        atomic_store(&NOW, 1000);
        ecpolicy_set_test_fill_pct(10);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0 && d.db != NULL);
        if (d.db) {
            uint32_t s = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            write_rows(d.db, s, 0, 4000, 2000, 0);
            CHECK(eng_flush(d.db) == 0);
            atomic_store(&NOW, DAY + 2 * DAY - 60000);
            wait_rounds(5);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 1 && ec == 0);
            atomic_store(&NOW, DAY + 2 * DAY + 1000);
            CHECK(wait_settled(d.db, 0, 20000));
        }
        t_close(&d);
    }

    /* 2. Fill-pressure settling (tier_high_pct = 80): fill hook at 85% settles keys earlier, OLDEST KEY FIRST,
     *    younger keys only after, while still respecting merge boundaries. Kills `highnotoldest`.
     *    Use 1 settle worker here so the 85%->50% pulse hook deterministically observes one key at a time. */
    {
        ecsettle_set_workers(1);
        where w;
        fresh("r15fill", &w);
        r15_init_tiers_db(&w, NULL, 0);
        atomic_store(&NOW, 3 * DAY + 1000); /* days 0, 1, 2 all ended, all younger than tier_after_s (7d) */
        ecpolicy_set_test_fill_pct(50);     /* below tier_high_pct = 80 */
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0 && d.db != NULL);
        eng *o = o_open(&w, &e);
        if (d.db && o) {
            uint32_t sd = 0, so = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &sd) == 0 && eng_series(o, "s", TSDB_FLOAT32, &so) == 0);
            for (int k = 0; k < 4; k++) {
                /* Keys 0..2 are finished (phi <= NOW); key 3 is the active day (phi > NOW) and must not churn. */
                write_rows(d.db, sd, k * DAY, 4000, 2000, k);
                write_rows(o, so, k * DAY, 4000, 2000, k);
            }
            CHECK(eng_flush(d.db) == 0 && eng_flush(o) == 0);
            /* At 50% fill and age < 7d: nothing settles. */
            wait_rounds(5);
            bool all_unsettled = true;
            for (int k = 0; k < 4; k++) {
                size_t all, ec;
                key_count(d.db, k, &all, &ec);
                CHECK(all == 1 && ec == 0);
                if (ec != 0)
                    all_unsettled = false;
            }
            /* Pulse 85% fill once per finished key; hook drops fill back to 50% as soon as one settle starts. */
            if (all_unsettled) {
                atomic_store(&r15_drop_hook_hits, 0);
                atomic_store(&settle_fill_hook, r15_high_fill_drop_hook);
                for (int want_k = 0; want_k < 3; want_k++) {
                    uint64_t d0 = atomic_load(&settle_done);
                    ecpolicy_set_test_fill_pct(85);
                    for (int i = 0; i < 2000 && atomic_load(&settle_done) == d0; i++)
                        sleep_ms(10);
                    CHECK(atomic_load(&settle_done) == d0 + 1);
                    wait_rounds(4);
                    for (int k = 0; k < 4; k++) {
                        size_t all, ec;
                        key_count(d.db, k, &all, &ec);
                        CHECK(all == 1 && ec == (size_t)(k <= want_k ? 1 : 0));
                    }
                }
                atomic_store(&settle_fill_hook, NULL);
                CHECK(atomic_load(&r15_drop_hook_hits) == 3);
                /* Active day 3 (phi > NOW) must still NOT settle even at 85% fill. */
                ecpolicy_set_test_fill_pct(85);
                wait_rounds(5);
                size_t all3, ec3;
                key_count(d.db, 3, &all3, &ec3);
                CHECK(all3 == 1 && ec3 == 0);
            }
            CHECK(same(digest(d.db, "s"), digest(o, "s")));
        }
        t_close(&d);
        if (o)
            eng_close(o);
        ecsettle_set_workers(ECSETTLE_WORKERS_DEFAULT);
    }

    /* 2b. Under fill pressure (85%), a key with a selectable merge is STILL skipped; only keys merges leave alone
     *     settle. Also verify real fstatvfs sampling runs at most once per second. */
    {
        where w;
        fresh("r15fillm", &w);
        r15_init_tiers_db(&w, NULL, 0);
        atomic_store(&NOW, 3 * DAY + 1000);
        ecpolicy_set_test_fill_pct(50);
        eopts e = {.merge_threads = 1, .classes = 0, .idle = 1000000};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0 && d.db != NULL);
        if (d.db) {
            uint32_t s = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            /* Key 1 optimized to level 1 (no merge selectable). */
            write_rows(d.db, s, DAY, 4000, 2000, 1);
            CHECK(eng_flush(d.db) == 0);
            CHECK(eng_optimize(d.db) == 0);
            /* Key 0 has two level-0 parts with merge_idle_s = 1000000 -> merge IS selectable. */
            write_rows(d.db, s, 0, 4000, 2000, 0);
            CHECK(eng_flush(d.db) == 0);
            write_rows(d.db, s, 1000, 4000, 2000, 2);
            CHECK(eng_flush(d.db) == 0);
            ecpolicy_set_test_fill_pct(85);
            CHECK(wait_settled(d.db, 1, 20000));
            wait_rounds(5);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            CHECK(all == 2 && ec == 0); /* key 0 waited for merges even at 85% fill */
        }
        t_close(&d);

        /* 2c. Regression: under fill pressure (85%), an active coarse key holding a fresh level-0 part beside an aged
         *     level-1 part (so merge_selectable is true) MUST still fall through to the age rule and settle the aged
         *     part rather than settling less than without fill pressure. */
        {
            where wc;
            fresh("r15fillc", &wc);
            r15_init_tiers_db(&wc, NULL, 1);
            atomic_store(&NOW, 1000);
            ecpolicy_set_test_fill_pct(50);
            eopts ec_opt = {.merge_threads = 1, .classes = 1, .idle = 1000000};
            CHECK(t_open(&wc, &ec_opt, &d) == 0 && d.db != NULL);
            if (d.db) {
                uint32_t s = 0;
                CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
                int64_t t0 = 0;
                CHECK(eng_class_switch(d.db, s, 1, &t0) == 0);
                /* Aged part on day 0, optimized to level 1. */
                write_rows(d.db, s, 0, 2000, 10000, 0);
                CHECK(eng_flush(d.db) == 0);
                CHECK(eng_optimize(d.db) == 0);
                /* Fresh level-0 part on day 6 inside the same class-1 week (makes merge_selectable true!). */
                write_rows(d.db, s, 6 * DAY, 2000, 10000, 1);
                CHECK(eng_flush(d.db) == 0);
                /* Advance past tier_after_s (7d) for part 1 (day 0), NOT for part 2 (day 6), with fill at 85%. */
                atomic_store(&NOW, 8 * DAY);
                ecpolicy_set_test_fill_pct(85);
                for (int i = 0; i < 2000; i++) {
                    size_t all, ec;
                    key_count(d.db, 1, &all, &ec);
                    if (ec)
                        break;
                    sleep_ms(10);
                }
                wait_rounds(4);
                size_t all, ec;
                key_count(d.db, 1, &all, &ec);
                CHECK(all == 2 && ec == 1);
            }
            t_close(&d);
        }

        /* Real fstatvfs sampling rate limit: 8 rapid rounds sample at most once per second of elapsed monotonic time. */
        ecpolicy_set_test_fill_pct(-1);
        where w2;
        fresh("r15statvfs", &w2);
        r15_init_tiers_db(&w2, NULL, 0);
        atomic_store(&NOW, 1000);
        eopts e2 = {.merge_threads = 0, .classes = 0};
        int64_t t0_mono = eng_mono_ms();
        uint64_t fs0 = atomic_load(&ecpolicy_fill_samples);
        CHECK(t_open(&w2, &e2, &d) == 0 && d.db != NULL);
        if (d.db) {
            wait_rounds(8);
            uint64_t fs1 = atomic_load(&ecpolicy_fill_samples);
            int64_t elapsed_ms = eng_mono_ms() - t0_mono;
            uint64_t max_allowed = (uint64_t)(elapsed_ms > 0 ? elapsed_ms : 0) / ECPOLICY_FILL_SAMPLE_MS + 2;
            CHECK(fs1 - fs0 >= 1 && fs1 - fs0 <= max_allowed);
            CHECK(ecpolicy_fill_pct(d.db) <= 100);
        }
        t_close(&d);
    }

    /* 3. Store availability gate (< k'+m stores UP -> DOWN or REPLACING): no settle runs, logged once per transition,
     *    settles_waiting counter increments; once all stores are back UP, settling resumes cleanly. Kills
     *    `settledegraded`. */
    {
        where w;
        fresh("r15down", &w);
        tiers_settings gs;
        memset(&gs, 0, sizeof gs);
        gs.set_mask = TSDB_TIER_SET_AFTER;
        gs.tier_after_s = 3600;
        r15_init_tiers_db(&w, &gs, 0);
        atomic_store(&NOW, 1000);
        ecpolicy_set_test_fill_pct(10);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0 && d.db != NULL);
        if (d.db) {
            uint32_t s = 0;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            /* Large noisy parts (> 128 KiB) so derived k' = 2, m = 1 -> k' + m = 3 stores needed. */
            write_rows(d.db, s, 0, 60000, 500, NOISY);
            write_rows(d.db, s, DAY, 60000, 500, NOISY);
            CHECK(eng_flush(d.db) == 0);
            acc want = digest(d.db, "s");
            chunk_backend *be = tier_backend(d.t);
            CHECK(be != NULL && chunk_be_nstores(be) == 3);

            /* Take store 2 DOWN_MISSING at runtime (mark state DOWN before clearing st[2] so readers never observe
             * state==UP with st==NULL). */
            pthread_mutex_lock(&be->mu);
            atomic_store(&be->state[2], CHUNK_STORE_DOWN_MISSING);
            chunk_store *saved = atomic_exchange(&be->st[2], NULL);
            pthread_mutex_unlock(&be->mu);

            /* Capture stderr across 8 rounds with key 0 due: must wait, count up, and log ONCE. */
            char cap_path[PATH_MAX + 32];
            snprintf(cap_path, sizeof cap_path, "%s/stderr.cap", w.root);
            fflush(stderr);
            int saved_err = dup(2);
            int cfd = open(cap_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (cfd >= 0) {
                dup2(cfd, 2);
                close(cfd);
            }
            uint64_t w0 = eng_tier_settles_waiting(d.db);
            uint64_t tw0 = ecsettle_tier_waiting(d.t);
            atomic_store(&NOW, DAY + HOUR + 1000); /* key 0 due, key 1 not yet due */
            wait_rounds(8);
            int drc = settle_key(d.db, 0, NULL);
            size_t all, ec;
            key_count(d.db, 0, &all, &ec);
            uint64_t w1 = eng_tier_settles_waiting(d.db);
            uint64_t tw1 = ecsettle_tier_waiting(d.t);
            bool waiting_now = eng_tier_settle_is_waiting(d.db);

            /* Bring store 2 back UP (restore st[2] before setting state UP). */
            pthread_mutex_lock(&be->mu);
            atomic_store(&be->st[2], saved);
            atomic_store(&be->state[2], CHUNK_STORE_UP);
            pthread_mutex_unlock(&be->mu);
            bool settled0 = wait_settled(d.db, 0, 20000);
            wait_rounds(2);
            bool waiting_after = eng_tier_settle_is_waiting(d.db);

            fflush(stderr);
            if (saved_err >= 0) {
                dup2(saved_err, 2);
                close(saved_err);
            }
            char logbuf[4096];
            memset(logbuf, 0, sizeof logbuf);
            int rfd = open(cap_path, O_RDONLY);
            if (rfd >= 0) {
                ssize_t nr = read(rfd, logbuf, sizeof logbuf - 1);
                if (nr > 0)
                    logbuf[nr] = '\0';
                close(rfd);
            }
            CHECK(drc == TSDB_ERR_UNAVAILABLE);
            CHECK(all == 1 && ec == 0);
            CHECK(w1 > w0 && tw1 > tw0 && waiting_now && !waiting_after);
            CHECK(r15_count_substr(logbuf, "settle waiting:") == 1);
            CHECK(r15_count_substr(logbuf, "settle resuming:") == 1);
            CHECK(settled0);
            CHECK(same(digest(d.db, "s"), want));

            /* Store 2 REPLACING: also blocks settling and increments counter; settles once back UP. */
            atomic_store(&be->state[2], CHUNK_STORE_REPLACING);
            uint64_t w2 = eng_tier_settles_waiting(d.db);
            atomic_store(&NOW, 2 * DAY + HOUR + 1000); /* key 1 due */
            wait_rounds(6);
            key_count(d.db, 1, &all, &ec);
            CHECK(all == 1 && ec == 0);
            CHECK(eng_tier_settles_waiting(d.db) > w2 && eng_tier_settle_is_waiting(d.db));
            atomic_store(&be->state[2], CHUNK_STORE_UP);
            CHECK(wait_settled(d.db, 1, 20000));
            CHECK(same(digest(d.db, "s"), want));

            /* Regression: if tier->halted was latched (e.g. store DOWN at open or gc saw it DOWN), returning stores
             * to UP must NOT falsely log "settle resuming:" — it must log "tier halted until reopen" once and keep
             * counting waits in settles_waiting. */
            write_rows(d.db, s, 2 * DAY, 60000, 500, NOISY);
            CHECK(eng_flush(d.db) == 0);
            want = digest(d.db, "s");
            atomic_store(&d.t->halted, true);
            fflush(stderr);
            saved_err = dup(2);
            cfd = open(cap_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (cfd >= 0) {
                dup2(cfd, 2);
                close(cfd);
            }
            uint64_t w3 = eng_tier_settles_waiting(d.db);
            atomic_store(&NOW, 3 * DAY + HOUR + 1000); /* key 2 due */
            wait_rounds(6);
            uint64_t w4 = eng_tier_settles_waiting(d.db);
            bool halted_wait = eng_tier_settle_is_waiting(d.db);
            key_count(d.db, 2, &all, &ec);
            fflush(stderr);
            if (saved_err >= 0) {
                dup2(saved_err, 2);
                close(saved_err);
            }
            memset(logbuf, 0, sizeof logbuf);
            rfd = open(cap_path, O_RDONLY);
            if (rfd >= 0) {
                ssize_t nr = read(rfd, logbuf, sizeof logbuf - 1);
                if (nr > 0)
                    logbuf[nr] = '\0';
                close(rfd);
            }
            CHECK(all == 1 && ec == 0);
            CHECK(w4 > w3 && halted_wait);
            CHECK(r15_count_substr(logbuf, "tier halted until reopen") == 1);
            CHECK(r15_count_substr(logbuf, "settle resuming:") == 0);

            CHECK(t_close(&d) == 0);
            CHECK(t_open(&w, &e, &d) == 0);
            if (d.db) {
                CHECK(wait_settled(d.db, 2, 20000));
                CHECK(same(digest(d.db, "s"), want));
            }
        }
        t_close(&d);
    }

    ecpolicy_set_test_fill_pct(-1);
    printf("  r15policy: tier_after_s (class 0 & coarse), tier_high_pct (oldest first, merge-respecting, <=1/s "
           "fstatvfs), store UP gate (DOWN/REPLACING wait, log once, counter up, resume)\n");
}

/* ------------------------------------------------------------ multi-worker concurrent settles */

static atomic_int cw_inflight, cw_peak, cw_hold, cw_quiesce_done;
static atomic_uint_fast64_t cw_seen_keys_mask;

static void *quiesce_thread(void *arg)
{
    ecsettle_tier_quiesce((tier *)arg);
    atomic_fetch_add(&cw_quiesce_done, 1);
    return NULL;
}

static void cw_fill_hook(eng *db, const part *p, uint64_t stripe)
{
    if (stripe != 0)
        return;
    int cur = atomic_fetch_add(&cw_inflight, 1) + 1;
    int pk = atomic_load(&cw_peak);
    while (cur > pk && !atomic_compare_exchange_weak(&cw_peak, &pk, cur))
        ;
    if (p->partition >= 0 && p->partition < 64) {
        uint64_t bit = 1ull << (unsigned)p->partition;
        uint64_t prev = atomic_fetch_or(&cw_seen_keys_mask, bit);
        /* Two workers must never start encoding the same partition simultaneously. */
        CHECK((prev & bit) == 0);
    }
    /* Hold briefly until >= 2 workers overlap (or timeout), or while cw_hold is set for the stop-in-flight test. */
    for (int i = 0; i < 100 && atomic_load(&cw_peak) < 2 && !ecsettle_stopping(db); i++)
        sleep_ms(5);
    while (atomic_load(&cw_hold) && !ecsettle_stopping(db))
        sleep_ms(5);
    atomic_fetch_sub(&cw_inflight, 1);
}

static void workers_case(void)
{
    /* (a) 4 workers settle 8 partitions concurrently: peak concurrency >= 2, zero double-settle, data matches oracle. */
    {
        ecsettle_set_workers(4);
        CHECK(ecsettle_workers() == 4);
        where w;
        fresh("workers", &w);
        tier_env(&w, 3600, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            uint32_t s;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            for (int k = 0; k < 8; k++)
                write_rows(d.db, s, k * DAY, 4000, 2000, k);
            CHECK(eng_flush(d.db) == 0);
            acc want = digest(d.db, "s");
            atomic_store(&cw_inflight, 0);
            atomic_store(&cw_peak, 0);
            atomic_store(&cw_hold, 0);
            atomic_store(&cw_seen_keys_mask, 0);
            atomic_store(&settle_fill_hook, cw_fill_hook);
            atomic_store(&NOW, 10 * DAY);
            for (int k = 0; k < 8; k++)
                CHECK(wait_settled(d.db, k, 20000));
            atomic_store(&settle_fill_hook, NULL);
            CHECK(atomic_load(&cw_peak) >= 2);
            CHECK(atomic_load(&cw_inflight) == 0);
            CHECK(atomic_load(&cw_seen_keys_mask) == 0xffull);
            CHECK(same(digest(d.db, "s"), want));
        }
        t_close(&d);
    }

    /* (b) Clean eng_close while >= 2 workers are actively settling the same engine: all workers unwind before return. */
    {
        ecsettle_set_workers(4);
        where w;
        fresh("workersstop", &w);
        tier_env(&w, 3600, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            uint32_t s;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            for (int k = 0; k < 4; k++)
                write_rows(d.db, s, k * DAY, 4000, 2000, k);
            CHECK(eng_flush(d.db) == 0);
            acc want = digest(d.db, "s");
            atomic_store(&cw_inflight, 0);
            atomic_store(&cw_peak, 0);
            atomic_store(&cw_hold, 1);
            atomic_store(&cw_seen_keys_mask, 0);
            atomic_store(&settle_fill_hook, cw_fill_hook);
            atomic_store(&NOW, 10 * DAY);
            for (int i = 0; i < 400 && atomic_load(&cw_inflight) < 2; i++)
                sleep_ms(10);
            CHECK(atomic_load(&cw_inflight) >= 2);
            CHECK(eng_close(d.db) == 0); /* ecsettle_eng_stop must wait for ALL in-flight workers */
            d.db = NULL;
            CHECK(atomic_load(&cw_inflight) == 0);
            atomic_store(&cw_hold, 0);
            atomic_store(&settle_fill_hook, NULL);
            t_close(&d);
            CHECK(t_open(&w, &e, &d) == 0);
            if (d.db)
                CHECK(same(digest(d.db, "s"), want));
        }
        t_close(&d);
    }

    /* (c) Idle 4-worker pool must sleep for settle_poll_ms rather than busy-spinning on st->cv when se->active
     * drops to 0 (regression test for workers waking each other via the drain condvar). */
    {
        int old_poll = atomic_exchange(&settle_poll_ms, 200);
        ecsettle_set_workers(4);
        where w;
        fresh("workersidle", &w);
        tier_env(&w, 3600, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db) {
            sleep_ms(40); /* let the initial ecsettle_eng_ready wakeup finish */
            uint64_t r0 = atomic_load(&settle_rounds);
            sleep_ms(250);
            uint64_t r1 = atomic_load(&settle_rounds);
            CHECK(r1 - r0 <= 5);
        }
        t_close(&d);
        atomic_store(&settle_poll_ms, old_poll);
    }
    /* (d) Concurrent ecsettle_tier_quiesce calls from two threads while a worker is blocked in-flight: thread 1
     * enters pthread_join, thread 2 waits on drain_cv until thread 1 finishes, neither double-joins, and workers
     * remain stopped afterwards. */
    {
        ecsettle_set_workers(4);
        where w;
        fresh("workersquiesce", &w);
        tier_env(&w, 3600, 86400, 0);
        atomic_store(&NOW, 1000);
        eopts e = {.merge_threads = 0, .classes = 0};
        tdb d;
        CHECK(t_open(&w, &e, &d) == 0);
        if (d.db && d.t) {
            uint32_t s;
            CHECK(eng_series(d.db, "s", TSDB_FLOAT32, &s) == 0);
            write_rows(d.db, s, 0, 4000, 2000, 0);
            CHECK(eng_flush(d.db) == 0);
            atomic_store(&cw_inflight, 0);
            atomic_store(&cw_peak, 0);
            atomic_store(&cw_hold, 1);
            atomic_store(&cw_seen_keys_mask, 0);
            atomic_store(&settle_fill_hook, cw_fill_hook);
            atomic_store(&NOW, 10 * DAY);
            for (int i = 0; i < 400 && atomic_load(&cw_inflight) < 1; i++)
                sleep_ms(10);
            CHECK(atomic_load(&cw_inflight) >= 1);
            atomic_store(&cw_quiesce_done, 0);
            pthread_t qt1, qt2;
            CHECK(pthread_create(&qt1, NULL, quiesce_thread, d.t) == 0);
            sleep_ms(30); /* let qt1 enter tier_stop and block in pthread_join while cw_hold holds the worker */
            CHECK(pthread_create(&qt2, NULL, quiesce_thread, d.t) == 0);
            sleep_ms(30); /* let qt2 hit while (st->stopping) wait on st->drain_cv */
            /* With the worker still held in cw_fill_hook, neither quiescer may have returned yet. */
            CHECK(atomic_load(&cw_quiesce_done) == 0);
            atomic_store(&cw_hold, 0);
            pthread_join(qt1, NULL);
            pthread_join(qt2, NULL);
            CHECK(atomic_load(&cw_quiesce_done) == 2);
            atomic_store(&settle_fill_hook, NULL);
            uint64_t r0 = atomic_load(&settle_rounds);
            sleep_ms(100);
            CHECK(atomic_load(&settle_rounds) == r0);
        }
        t_close(&d);
    }
    ecsettle_set_workers(ECSETTLE_WORKERS_DEFAULT);
    printf("  workers: 4 settle workers overlap across partitions, sleep when idle, and stop cleanly in flight\n");
}

int main(int argc, char **argv)
{
    const char *scratch = getenv("TMPDIR") ? getenv("TMPDIR") : "/tmp", *child = NULL, *rchild = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--quick")) {
            quick = true;
        } else if (!strcmp(argv[i], "--mutant") && i + 1 < argc) {
            mutant = argv[++i];
        } else if (!strcmp(argv[i], "--case") && i + 1 < argc) {
            only = argv[++i];
        } else if (!strcmp(argv[i], "--child") && i + 1 < argc) {
            child = argv[++i];
        } else if (!strcmp(argv[i], "--child-reencode") && i + 1 < argc) {
            rchild = argv[++i];
        } else {
            scratch = argv[i];
        }
    }
    const bool oldsettled = !strcmp(mutant, "oldsettled") || !strcmp(mutant, "oldnosync"); /* a bug of the swap, not of the settle's own table */
    if (oldsettled)
        eng_test_mutant = !strcmp(mutant, "oldsettled") ? MUT_SWAP_OLDSETTLED : MUT_SWAP_OLDNOSYNC;
    int m = oldsettled ? 0 : settle_mutant_parse(mutant);
    if (m < 0) {
        fprintf(stderr, "test_settle: unknown mutant %s\n", mutant);
        return 2;
    }
    settle_mutant = m;
    atomic_store(&settle_poll_ms, 20);
    if (child)
        return child_settle(child);
    if (rchild)
        return child_reencode(rchild);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    snprintf(S, sizeof S, "%s", scratch);
    printf("test_settle%s%s\n", m || oldsettled ? " --mutant " : "", m || oldsettled ? mutant : "");
#define RUN(name) (!only || !strcmp(only, #name) ? name##_case() : (void)0)
    RUN(basic);
    RUN(zc_stripe);
    RUN(corrupt);
    RUN(flip);
    RUN(hash);
    RUN(checks);
    RUN(class);
    RUN(down);
    RUN(policy);
    RUN(coarse);
    RUN(backoff);
    RUN(eager);
    RUN(close);
    RUN(halt);
    RUN(threads);
    RUN(crash);
    RUN(oldsettled);
    RUN(gcpaths);
    RUN(gcpower);
    RUN(coldops);
    RUN(putstop);
    RUN(reencode);
    RUN(rebackoff);
    RUN(r15policy);
    RUN(workers);
#undef RUN
    if (failures) {
        fprintf(stderr, "test_settle: %d failures\n", failures);
        return 1;
    }
    char cmd[PATH_MAX + 64];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'/settle-%d-*", S, (int)getpid());
    if (system(cmd) != 0)
        fprintf(stderr, "test_settle: could not remove the scratch directories\n");
    printf("test_settle: ok\n");
    return 0;
}
#endif
