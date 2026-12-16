/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The seam between .ec parts and the chunk store (src/eccache.h, R7 r7-seam): every query kind over parts read
 * through it equals the same parts read from their maps, bit for bit; a flipped byte in a chunk (RAW reads it, the
 * crc refuses it, the whole-cell read rebuilds it) gives the right answer; more than m chunks of an object gone is
 * TSDB_ERR_CORRUPT with a line naming volume, partition, part and granule; stores DOWN (moved away, the handle
 * reopened): right answers while at most m are, beyond that the handle does not open, and a handle whose third store
 * went while it served reads TSDB_ERR_UNAVAILABLE (no backend, then one opened with NULL paths that reads the DOWN
 * positions), never wrong rows; the cache reads through the tier's backend (one per handle) with META's vuuid; eviction under a tiny budget while 32 threads
 * query; an fd budget of 8 over 100 objects; residency of an .ec part is the cache's.
 *
 * Parts are attached with ec_test_attach (the part's own bytes encoded into the tier's stores, p->ec set in memory),
 * and after a reopen with ec_test_attach_object (the same objects, nothing written).
 *
 * The audit of item 5 (no seam I/O under db->lock, latest_rw, buf_lock or publish_lock), from the code at 54d9f22:
 * granule_read's callers are src/query.c decode_visible, src_fill (merge_stream) and agg_worker, src/twa.c
 * twa_worker, src/latest.c src_decode (lookups and the warmer's eng_latest_fill), src/classes.c check_granule, and
 * merges (src/merge.c, pw_copy_fits in src/part.c). Queries read the parts of a cut: cut_take (src/query.c) holds
 * db->lock and buf_lock only while it copies references, and the snapshot windows are built from the cut without
 * them; buf_lock is taken around memtable collection only (query.c, latest.c latest_at), never around a part's
 * decode; latest_rw is held by a lookup only to read the table and by the warmer only to take its cut and to store
 * (src/ltab.c warm_batch); publish_lock is a writer's. check_granule skips .ec parts (classes.c: judged at settle).
 * Merges never take an .ec part (r7-skip's barriers; tests that attach run with merge_threads = 0).
 *
 * Mutants (--mutant NAME; the Makefile requires each to fail): seamnoverify (the damage case reads wrong bytes),
 * seamnoretry (the damage case says CORRUPT), cachekeyoff (every part's first granule is at the same offset: the cold
 * run meets another object's bytes and the len/crc check of a hit refuses them; that check, not the key, is what
 * kills it), seamnorecheck (case_bad's self-consistent wrong object decodes), seamretryerr (case_down counts second
 * reads after UNAVAILABLE), seamkeepstale (case_heal reads the damaged inode again), forgetnoop (case_heal's
 * eccache_reopen and case_forget), prefetchnocheck (case_prefetch's damaged granule read ahead is cached unchecked:
 * nothing dropped, nothing refused), prefetchevictpinned (case_prefetch's pinned entry is evicted to make room for a
 * window), prefetchnodouble (case_prefetch's exact read counts), prefetchdupkey (step 6: an entry too many),
 * prefetchforgetlive (step 7: bytes cached with no entry), prefetchnofallback (step 8: the scan fails). An object closed under a reader (case_threads with an fd budget of 8) is found by ASan (make asan), not by
 * a plain run.
 *
 * Prefetch (R8 D19, src/eccache.h) is on in every case (the default) but where a case turns it off; case_prefetch
 * compares the range reads of a long scan off and on (exact counts, the window growing to its cap), a small budget, a
 * pinned entry, a damaged granule read ahead, a walk's stop at its series' end and at a cached granule, a window
 * wasted by a range query, the object forgotten during a window, a window's failed read, its byte limit, the runtime
 * and env off-switches (eccache_set_prefetch, TSDB_EC_PREFETCH=0), and that degraded/rotted chunks stop issuing
 * prefetch reads. case_multi: tsdb_query_multi over .ec and plain parts of two volumes (one cut of each) equals the same calls
 * one series at a time, at 4 threads and at 1, with prefetch on and off, with series ahead of the head deferred by a
 * small memory budget and not, and a series with a damaged granule CORRUPT in every call.
 * Not here: the statistics' byte columns of an .ec part (eccache_part_bytes is the map's length until r7-ecfile gives
 * the object its own).
 */
#include "internal.h"
#include "busguard.h"
#include "chunk.h"
#include "eccache.h"
#include "ecgc.h"
#include "ecpart.h"
#include "settle.h"
#include "tier.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int failures;
/* the SIGBUS case (case_busguard) needs its own handler: ASan keeps SIGBUS unless told not to */
const char *__asan_default_options(void);
const char *__asan_default_options(void) { return "handle_sigbus=0:allow_user_segv_handler=1"; }

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #c);                                               \
            failures++;                                                                                                \
        }                                                                                                              \
    } while (0)

static char scratch[512];

#ifdef TSDB_EC
#define K 3
#define M 2
#define NST 5
#define NSER 5
#define DAY 86400000LL

static char base[600], dbdir[700], stores[NST][700];

static void rm_rf(const char *path)
{
    DIR *d = opendir(path);
    if (d) {
        struct dirent *e;
        while ((e = readdir(d))) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
                continue;
            char p[4096];
            snprintf(p, sizeof p, "%s/%s", path, e->d_name);
            struct stat st;
            if (lstat(p, &st) == 0 && S_ISDIR(st.st_mode))
                rm_rf(p);
            else
                unlink(p);
        }
        closedir(d);
    }
    rmdir(path);
}

/* ------------------------------------------------------------ a handle: tier + engine */

typedef struct h {
    tier *t;
    eng *db;
} h;

/* the engine of x, under its tier */
static int h_eng_open(h *x, const char *dir)
{
    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0; /* no merge barrier for an attached part before r7-skip */
    o.create_volumes = 0;
    o.partition_classes = 0;
    o.obsolete_part_lifetime_s = 3600;
    tier_want(x->t, 0);
    int rc = eng_open(dir, &o, &x->db);
    tier_want(NULL, 0);
    return rc;
}

static int h_open(h *x, const char *dir, const char *extra)
{
    char spec[8192];
    int n = snprintf(spec, sizeof spec, "k=%d,m=%d,dirs=", K, M);
    for (int i = 0; i < NST; i++)
        n += snprintf(spec + n, sizeof spec - (size_t)n, "%s%s", i ? ":" : "", stores[i]);
    snprintf(spec + n, sizeof spec - (size_t)n, "%s", extra ? extra : ",cache_mb=64");
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    x->t = NULL;
    x->db = NULL;
    int rc = tier_open(dir, NULL, &x->t);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    if (rc)
        return rc;
    /* no settles here: the rows are from 1970 and merge_threads = 0, so the settle thread would settle every day a
     * second after it is written (settle_poll_ms) and swap the parts the cases attach by hand and hold pointers to
     * (a slow build, TSan, got there first: attaches failed and case_equal read a freed part) */
    ecsettle_tier_quiesce(x->t);
    rc = h_eng_open(x, dir);
    if (rc) {
        tier_put(x->t);
        x->t = NULL;
    }
    return rc;
}

static void h_close(h *x)
{
    if (x->db)
        eng_close(x->db);
    tier_put(x->t);
    x->db = NULL;
    x->t = NULL;
}

static size_t list_parts(eng *db, part **out, size_t cap)
{
    pthread_mutex_lock(&db->lock);
    size_t n = MIN(db->nparts, cap);
    for (size_t i = 0; i < n; i++)
        out[i] = db->parts[i];
    pthread_mutex_unlock(&db->lock);
    return n;
}

/* ------------------------------------------------------------ the queries, serialised */

typedef struct buf {
    uint8_t *b;
    size_t n, cap;
} buf;

static void put(buf *o, const void *p, size_t n)
{
    if (o->n + n > o->cap) {
        size_t c = MAX(o->cap * 2, o->n + n + 4096);
        uint8_t *nb = realloc(o->b, c);
        if (!nb)
            abort();
        o->b = nb;
        o->cap = c;
    }
    memcpy(o->b + o->n, p, n);
    o->n += n;
}

typedef struct hsum {
    uint64_t h;
    size_t n;
    int w; /* bytes a value */
} hsum;
static int hash_fn(void *ctx, const int64_t *ts, const void *v, size_t n);
static hsum rawref[NSER]; /* each series' rows, read from the maps */

typedef struct rawctx {
    buf *o;
    int width;
} rawctx;

static int raw_fn(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    rawctx *r = ctx;
    put(r->o, ts, n * 8);
    put(r->o, v, n * (size_t)r->width);
    return 0;
}

static const int types[NSER] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_INT64, TSDB_BOOL, TSDB_STATE};
static uint32_t sids[NSER];

/* Every query kind over every series; the first failing return code is put in *rc. */
static void run_all(eng *db, buf *o, int *rc)
{
    *rc = 0;
#define Q(call)                                                                                                        \
    do {                                                                                                               \
        int r_ = (call);                                                                                               \
        put(o, &r_, sizeof r_);                                                                                        \
        if (r_ && !*rc)                                                                                                \
            *rc = r_;                                                                                                  \
    } while (0)
    for (int s = 0; s < NSER; s++) {
        rawctx rc8 = {o, (int)type_width(types[s])};
        Q(eng_query_raw_ex(db, sids[s], INT64_MIN, INT64_MAX, false, 0, raw_fn, &rc8));
        Q(eng_query_raw_ex(db, sids[s], INT64_MIN, INT64_MAX, true, 3000, raw_fn, &rc8));
        Q(eng_query_raw_ex(db, sids[s], DAY + 12345, 3 * DAY + 777, false, 0, raw_fn, &rc8));
        bool state = types[s] == TSDB_STATE; /* no LTTB and no TWA of a state (TSDB_ERR_INVALID) */
        if (!state)
            Q(eng_query_lttb(db, sids[s], 0, 8 * DAY, 500, false, 0, raw_fn, &rc8));
        tsdb_group gs[3] = {{TSDB_HOUR, 1, NULL}, {TSDB_MINUTE, 7, NULL}, {TSDB_DAY, 1, NULL}};
        for (int gi = 0; gi < 3; gi++) {
            bucketer bk;
            CHECK(bucketer_init(&bk, 0, &gs[gi]) == 0);
            tsdb_bucket *b = NULL;
            size_t nb = 0;
            Q(eng_query_group(db, sids[s], 1000, 7 * DAY - 1000, &bk, gi == 1, 0, &b, &nb));
            put(o, b, nb * sizeof *b);
            free(b);
            tsdb_spread_bucket *sb = NULL;
            Q(eng_query_spread(db, sids[s], 0, 8 * DAY, &bk, false, 0, &sb, &nb));
            put(o, sb, nb * sizeof *sb);
            free(sb);
            if (state)
                continue;
            tsdb_twa_opts to = {.method = gi ? TSDB_TWA_LINEAR : TSDB_TWA_STEP, .no_stats = 1};
            tsdb_twa_bucket *tb = NULL;
            Q(eng_query_twa(db, sids[s], 5000, 7 * DAY, &bk, &to, &tb, &nb));
            put(o, tb, nb * sizeof *tb);
            free(tb);
        }
    }
    latest_row lr[NSER];
    int64_t ends[NSER] = {DAY, 3 * DAY + 5, INT64_MAX};
    for (int wn = 0; wn < 2; wn++) {
        memset(lr, 0, sizeof lr);
        Q(eng_latest_search(db, sids, NSER, NULL, INT64_MAX, wn, lr));
        put(o, lr, sizeof lr);
        memset(lr, 0, sizeof lr);
        Q(eng_latest_search(db, sids, NSER, ends, INT64_MAX, wn, lr));
        put(o, lr, sizeof lr);
    }
#undef Q
}

/* ------------------------------------------------------------ data */

static uint64_t rng = 88172645463325252ull;
static uint64_t xs(void)
{
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    return rng;
}

static void fill_db(eng *db)
{
    const char *names[NSER] = {"f32", "f64", "i64", "bool", "state"};
    size_t n = 100000; /* 6 s apart: about 7 days, a part per day and series */
    int64_t *ts = malloc(n * 8);
    uint8_t *v = malloc(n * 8);
    for (int s = 0; s < NSER; s++) {
        CHECK(eng_series(db, names[s], types[s], &sids[s]) == 0);
        int64_t t = 0;
        for (size_t i = 0; i < n; i++) {
            t += 6000 - 500 + (int64_t)(xs() % 1000);
            ts[i] = t;
            double d = 20 + 5 * (double)(i % 3600) / 3600.0 + (double)(xs() % 1000) / 100.0;
            uint64_t z;
            if (types[s] == TSDB_FLOAT32) {
                float f = (float)d;
                uint32_t u;
                memcpy(&u, &f, 4);
                z = u;
            } else if (types[s] == TSDB_FLOAT64) {
                memcpy(&z, &d, 8);
            } else if (types[s] == TSDB_INT64) {
                z = (uint64_t)(int64_t)(d * 1000);
            } else if (types[s] == TSDB_BOOL) {
                z = (i / 37) & 1;
            } else {
                z = (i / 50) % 5;
            }
            if (i % 101 == 7)
                z = type_null(types[s]); /* nulls in every type */
            memcpy(v + i * type_width(types[s]), &z, type_width(types[s]));
        }
        CHECK(eng_insert_series(db, types[s], sids[s], ts, v, n) == 0);
    }
    /* a few late small writes, through the WAL, so some days have two parts */
    for (int s = 0; s < NSER; s++)
        for (int i = 0; i < 50; i++) {
            int64_t t1 = 2 * DAY + 333 + i * 1000;
            uint64_t z = 0;
            if (types[s] == TSDB_FLOAT32) {
                float f = (float)i;
                memcpy(&z, &f, 4);
            } else if (types[s] == TSDB_FLOAT64) {
                double d = i;
                memcpy(&z, &d, 8);
            } else if (types[s] == TSDB_BOOL) {
                z = (uint64_t)i & 1;
            } else {
                z = (uint64_t)i % 3;
            }
            if (i % 9 == 4)
                z = type_null(types[s]);
            CHECK(eng_insert_series(db, types[s], sids[s], &t1, &z, 1) == 0);
        }
    CHECK(eng_flush(db) == 0);
    /* an hour deleted on day 3: its tombstone part hides rows of attached parts (decode_visible reads them) */
    for (int s = 0; s < NSER; s++)
        CHECK(eng_delete_range(db, sids[s], 3 * DAY + 1000, 3 * DAY + 3600000) == 0);
    free(ts);
    free(v);
}

/* the objects attached, by part name, so a reopened handle attaches the same ones */
#define MAXP 256
static struct {
    char name[96];
    ec_record rec;
} objs[MAXP];
static size_t nobjs;

static int attach_all(eng *db, bool fresh_objects)
{
    part *ps[MAXP];
    size_t n = list_parts(db, ps, MAXP);
    int attached = 0;
    for (size_t i = 0; i < n; i++) {
        if (ps[i]->ix.n == 0)
            continue; /* a tombstone part: no granules to read */
        if (fresh_objects) {
            CHECK(nobjs < MAXP);
            if (nobjs >= MAXP)
                break;
            int rc = ec_test_attach(db, ps[i], &objs[nobjs].rec);
            CHECK(rc == 0);
            if (rc)
                continue;
            snprintf(objs[nobjs].name, sizeof objs[nobjs].name, "%s", ps[i]->name);
            nobjs++;
            attached++;
        } else {
            for (size_t j = 0; j < nobjs; j++)
                if (!strcmp(objs[j].name, ps[i]->name)) {
                    CHECK(ec_test_attach_object(db, ps[i], &objs[j].rec) == 0);
                    attached++;
                }
        }
    }
    return attached;
}

static void free_objs(void)
{
    for (size_t i = 0; i < nobjs; i++)
        free(objs[i].rec.sums); /* ec_record_free is r7-ecfile's */
    nobjs = 0;
}

/* the chunk file of position pos of object oid, wherever it was placed */
static bool chunk_path(const uint8_t oid[16], unsigned pos, char *out, size_t len)
{
    char hex[33];
    chunk_oid_hex(oid, hex);
    for (int i = 0; i < NST; i++) {
        snprintf(out, len, "%s/s0/o%s.%u.chunk", stores[i], hex, pos);
        if (access(out, F_OK) == 0)
            return true;
    }
    return false;
}

/* stderr to a file while a block runs, to read the lines a refusal printed */
static int saved_err = -1;
static void cap_begin(const char *path)
{
    fflush(stderr);
    saved_err = dup(2);
    int fd = open(path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    dup2(fd, 2);
    close(fd);
}
static void cap_end(void)
{
    fflush(stderr);
    dup2(saved_err, 2);
    close(saved_err);
}
static char *slurp(const char *path)
{
    FILE *f = fopen(path, "r");
    if (!f)
        return strdup("");
    char *b = calloc(1, 1 << 20);
    size_t n = fread(b, 1, (1 << 20) - 1, f);
    b[n] = 0;
    fclose(f);
    return b;
}

/* ------------------------------------------------------------ the cases */

static buf ref; /* every query over the maps */

static bool same_as_ref(eng *db, const char *what)
{
    buf o = {0};
    int rc;
    run_all(db, &o, &rc);
    bool same = rc == 0 && o.n == ref.n && memcmp(o.b, ref.b, ref.n) == 0;
    if (!same)
        fprintf(stderr, "test_seam: %s: rc %d, %zu bytes against %zu: the answers differ\n", what, rc, o.n, ref.n);
    free(o.b);
    return same;
}

static void case_equal(h *x)
{
    eng *db = x->db;
    int rc;
    run_all(db, &ref, &rc);
    CHECK(rc == 0 && ref.n > 1000000);
    for (int s = 0; s < NSER; s++) {
        rawref[s] = (hsum){0, 0, (int)type_width(types[s])};
        CHECK(eng_query_raw_ex(db, sids[s], INT64_MIN, INT64_MAX, false, 0, hash_fn, &rawref[s]) == 0);
    }
    part *all[MAXP], *ps[MAXP];
    size_t na = list_parts(db, all, MAXP), np = 0, ntomb = 0;
    for (size_t i = 0; i < na; i++) {
        if (all[i]->ix.n)
            ps[np++] = all[i];
        ntomb += all[i]->nt > 0;
    }
    CHECK(np >= 2 * NSER && ntomb >= NSER); /* the delete's tombstones are parts of their own */
    int n = attach_all(db, true);
    CHECK(n == (int)np);
    uint64_t c0 = atomic_load(&ec_calls[EC_CALL_GRANULE_READ]);
    eccache_counters k0, k1, k2;
    eccache_get_counters(x->t, &k0);
    CHECK(k0.misses == 0 && k0.bytes == 0);
    for (size_t i = 0; i < np; i++) {
        CHECK(ps[i]->ec && !ps[i]->ec->test_mark);
        CHECK(eccache_part_bytes(ps[i]) == ps[i]->map_len);
        CHECK(eccache_resident(ps[i], 0, ps[i]->map_len) == 0); /* nothing in the cache yet */
    }
    CHECK(same_as_ref(db, "cold"));
    eccache_get_counters(x->t, &k1);
    CHECK(k1.misses > 0 && k1.bytes > 0 && k1.obj_opens > 0);
    CHECK(atomic_load(&ec_calls[EC_CALL_GRANULE_READ]) > c0);
    CHECK(same_as_ref(db, "warm"));
    eccache_get_counters(x->t, &k2);
    CHECK(k2.hits > k1.hits && k2.misses == k1.misses); /* the warm run read nothing (64 MB holds it all) */
    uint64_t res = 0;
    for (size_t i = 0; i < np; i++)
        res += eccache_resident(ps[i], 0, ps[i]->map_len);
    /* the cache's granule bytes, part by part; the budget counts each entry's overhead as well */
    CHECK(res > 0 && res + k2.entries * ECCACHE_ENTRY_OVERHEAD == k2.bytes);
    /* the statistics' residency (tsdb_series_stats resident) of the .ec parts is the cache's */
    uint32_t ids[NSER];
    memcpy(ids, sids, sizeof ids);
    for (int i = 1; i < NSER; i++) /* ascending */
        for (int j = i; j > 0 && ids[j - 1] > ids[j]; j--) {
            uint32_t t = ids[j];
            ids[j] = ids[j - 1];
            ids[j - 1] = t;
        }
    sscx *sx = sscx_open(db);
    CHECK(sx != NULL);
    if (sx) {
        tsdb_series_stat st[NSER];
        uint64_t probes = 0;
        memset(st, 0, sizeof st);
        sscx_run(sx, ids, NSER, st, &probes, true);
        uint64_t sres = 0;
        for (int i = 0; i < NSER; i++)
            sres += st[i].resident_bytes;
        CHECK(sres == res);
        sscx_close(sx);
    }
    /* one backend per handle: the cache read through the tier's (a backend of its own would have been BUSY at every
     * store), and the objects were named by the volume's uuid from META, the one a settle writes them with */
    int brc = 0;
    CHECK(tier_backend(x->t) != NULL && eccache_backend(x->t, &brc) == tier_backend(x->t));
    uint8_t vu[16], zero[16] = {0};
    eccache_vuuid(x->t, db->tier_vol, vu);
    CHECK(tier_vuuid(db) && memcmp(vu, tier_vuuid(db), 16) == 0 && memcmp(vu, zero, 16) != 0);
    printf("test_seam: equal: %zu parts, %" PRIu64 " granules read, %" PRIu64 " hits, %" PRIu64 " bytes cached\n",
           np, k2.misses, k2.hits, k2.bytes);
}

/* A read of an .ec part's index that faults (a cut file, a bad sector under the mapping) while the statistics count
 * its granules in the cache (eccache_resident) fails that count and marks the part, never the process. In a child:
 * the part's mapping is replaced there by an empty file, so every read of its index faults (the parts here are small:
 * their index lies in the first page, which a one-page file would have kept readable). The parent's handle is closed
 * before the fork and the child opens its own: a fork while the handle's threads run could leave a lock one of them
 * held (a cache shard, stderr) locked for good in the child. */
static void case_busguard(h *x)
{
    h_close(x);
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        if (h_open(x, dbdir, NULL) != 0 || !x->db || attach_all(x->db, false) != (int)nobjs)
            _exit(7);
        part *all[MAXP], *p = NULL;
        size_t na = list_parts(x->db, all, MAXP);
        for (size_t i = 0; i < na && !p; i++)
            if (all[i]->ec && !all[i]->ec->test_mark && all[i]->ix.n > 0 && all[i]->ix.e >= all[i]->map &&
                all[i]->ix.e < all[i]->map + all[i]->map_len)
                p = all[i];
        if (!p)
            _exit(8);
        if (tsdb_sigbus_guard_install() != 0)
            _exit(3); /* TSan, or a sanitizer that keeps SIGBUS */
        char f[700];
        snprintf(f, sizeof f, "%s/busguard_page", base);
        int fd = open(f, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0 || ftruncate(fd, 0) != 0)
            _exit(4);
        if (mmap((void *)p->map, p->map_len, PROT_READ, MAP_SHARED | MAP_FIXED, fd, 0) != (void *)p->map)
            _exit(5);
        uint64_t r = eccache_resident(p, 0, p->map_len);
        _exit(r == 0 && atomic_load(&p->damaged) && !bg_armed() ? 0 : 6);
    }
    int st = 0;
    CHECK(waitpid(pid, &st, 0) == pid);
    if (WIFEXITED(st) && WEXITSTATUS(st) == 3) {
        printf("test_seam: busguard: skipped (no SIGBUS guard in this build)\n");
        goto reopen;
    }
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0)
        fprintf(stderr, "test_seam: busguard: eccache_resident over a faulting index: status %#x%s\n", st,
                WIFSIGNALED(st) ? " (GUARD MISSED: killed by a signal)" : "");
    CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
    printf("test_seam: busguard: a faulting .ec index fails the residency count, the process goes on\n");
reopen:
    CHECK(h_open(x, dbdir, NULL) == 0);
    if (x->db)
        CHECK(attach_all(x->db, false) == (int)nobjs);
}

/* bytes flipped in two positions of every object (m = 2): RAW reads them, the crc refuses, the whole cells decode */
static void case_damage(h *x)
{
    int flipped = 0;
    for (size_t i = 0; i < nobjs; i++) {
        chunk_geom g;
        CHECK(chunk_geom_make(&g, objs[i].rec.k, objs[i].rec.m, objs[i].rec.cell_bytes, objs[i].rec.object_len) == 0);
        for (unsigned pos = 0; pos < 2; pos++) {
            char p[4096];
            if (!chunk_path(objs[i].rec.oid, pos, p, sizeof p))
                continue;
            int fd = open(p, O_RDWR);
            CHECK(fd >= 0);
            uint64_t len = chunk_pos_len(&g, pos);
            for (uint64_t off = 100 + pos * 37; off < len; off += 1500) {
                uint8_t b;
                CHECK(pread(fd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
                b ^= 0x5a;
                CHECK(pwrite(fd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
                flipped++;
            }
            close(fd);
        }
    }
    CHECK(flipped > 100);
    eccache_test_drop(x->t);
    eccache_counters k0, k1;
    eccache_get_counters(x->t, &k0);
    CHECK(k0.bytes == 0 && k0.objs_open == 0);
    CHECK(same_as_ref(x->db, "damaged cells"));
    eccache_get_counters(x->t, &k1);
    CHECK(k1.retries > k0.retries && k1.corrupt == k0.corrupt);
    printf("test_seam: damage: %d bytes flipped, %" PRIu64 " second reads\n", flipped, k1.retries - k0.retries);
}

static void move_store(int i, bool away)
{
    char a[800];
    snprintf(a, sizeof a, "%s.away", stores[i]);
    CHECK(rename(away ? stores[i] : a, away ? a : stores[i]) == 0);
}

/* stores moved away and the handle reopened */
static void case_down(h *x)
{
    h_close(x);
    move_store(0, true);
    move_store(3, true);
    CHECK(h_open(x, dbdir, NULL) == 0);
    if (!x->db)
        return;
    CHECK(attach_all(x->db, false) == (int)nobjs);
    CHECK(same_as_ref(x->db, "two stores down"));
    h_close(x);

    /* three down: the tier's backend cannot open (min_up = stores - m), so neither can the handle */
    char log[800];
    snprintf(log, sizeof log, "%s/err.log", base);
    move_store(1, true);
    cap_begin(log);
    int orc = h_open(x, dbdir, NULL);
    cap_end();
    CHECK(orc != 0 && !x->t && !x->db);
    if (x->db)
        h_close(x);
    /* so the tier opens with two away and the third goes after: with its engine closed (no reader, the latest table's
     * warmer included, holds the tier's backend) the backend gives way to none, the engine opens again under the same
     * tier, and later one opened with the three as NULL paths (the stores' flocks are free) is handed over to it */
    move_store(1, false);
    CHECK(h_open(x, dbdir, NULL) == 0);
    if (!x->db)
        return;
    eng_close(x->db);
    x->db = NULL;
    move_store(1, true);
    /* the settle thread reads t->be (tier_writable) for every engine it holds; it is stopped for good before the
     * backend is swapped below, as no tier does outside this test (settles are not what this case is about) */
    ecsettle_tier_quiesce(x->t);
    eccache_test_drop(x->t); /* no object stays open through the backend about to close */
    chunk_be_close(x->t->be);
    x->t->be = NULL;
    eccache_set_backend(x->t, NULL);
    CHECK(h_eng_open(x, dbdir) == 0);
    if (!x->db) {
        h_close(x);
        return;
    }
    CHECK(attach_all(x->db, false) == (int)nobjs);
    for (int s = 0; s < NSER; s++) {
        buf o = {0};
        rawctx r = {&o, 8};
        cap_begin(log);
        int rc = eng_query_raw_ex(x->db, sids[s], INT64_MIN, INT64_MAX, false, 0, raw_fn, &r);
        cap_end();
        CHECK(rc == TSDB_ERR_UNAVAILABLE && o.n == 0);
        free(o.b);
    }
    /* a backend that opened with the three as NULL paths: the reads meet DOWN positions */
    const char *pp[NST];
    for (int i = 0; i < NST; i++)
        pp[i] = i == 0 || i == 1 || i == 3 ? NULL : stores[i];
    chunk_backend *be = NULL;
    chunk_be_opts bo = {.min_up = 0};
    CHECK(chunk_be_open2(&be, pp, NST, NULL, &bo) == 0);
    if (be) {
        x->t->be = be; /* the tier's from here on: its close closes it; from none, so no reader held the old one */
        eccache_set_backend(x->t, be);
        eccache_counters kd;
        eccache_get_counters(x->t, &kd);
        int unavail = 0;
        for (int s = 0; s < NSER; s++) {
            /* an object whose k' positions are on the stores left is still read; the rest are away, never lost */
            hsum o = {0, 0, rawref[s].w};
            cap_begin(log);
            int rc = eng_query_raw_ex(x->db, sids[s], INT64_MIN, INT64_MAX, false, 0, hash_fn, &o);
            cap_end();
            CHECK(rc == 0 || rc == TSDB_ERR_UNAVAILABLE);
            CHECK(rc != 0 || (o.h == rawref[s].h && o.n == rawref[s].n));
            unavail += rc == TSDB_ERR_UNAVAILABLE;
        }
        CHECK(unavail > 0);
        eccache_counters k;
        eccache_get_counters(x->t, &k);
        CHECK(k.corrupt == 0); /* objects whose k' positions are up were read */
        CHECK(k.retries == kd.retries); /* an UNAVAILABLE RAW read is not read again whole (seamretryerr) */
    }
    h_close(x);
    move_store(0, false);
    move_store(1, false);
    move_store(3, false);
    CHECK(h_open(x, dbdir, NULL) == 0);
    if (x->db)
        CHECK(attach_all(x->db, false) == (int)nobjs);
    printf("test_seam: down: right answers with 2 of 5 stores away, UNAVAILABLE with 3\n");
}

/* 32 threads, random windows, a cache smaller than a few granules */
typedef struct qjob {
    int s;
    int64_t a, b;
    uint64_t sum;
    size_t n;
} qjob;
#define NJ 48
static qjob jobs[NJ];

static int hash_fn(void *ctx, const int64_t *ts, const void *v, size_t n)
{
    hsum *x = ctx;
    x->h = xxh64(ts, n * 8, x->h) ^ xxh64(v, n * (size_t)x->w, x->h + 1);
    x->n += n;
    return 0;
}

static int job_run(eng *db, const qjob *j, hsum *out)
{
    out->h = 0;
    out->n = 0;
    out->w = (int)type_width(types[j->s]);
    return eng_query_raw_ex(db, sids[j->s], j->a, j->b, false, 0, hash_fn, out);
}

static eng *thr_db;
static atomic_int thr_bad;

static void *thr(void *arg)
{
    uint64_t r = (uint64_t)(uintptr_t)arg * 0x9e3779b97f4a7c15ull + 1;
    for (int it = 0; it < 40; it++) {
        r ^= r << 13, r ^= r >> 7, r ^= r << 17;
        const qjob *j = &jobs[r % NJ];
        hsum o;
        if (job_run(thr_db, j, &o) != 0 || o.h != j->sum || o.n != j->n)
            atomic_fetch_add(&thr_bad, 1);
    }
    return NULL;
}

/* fdb: an fd budget (0: the default); 8 holds one object of 5 chunks, so objects are closed while other threads
 * read through theirs (an object a reader holds must never be closed under it) */
static void case_threads(h *x, uint64_t fdb)
{
    eccache_counters kb;
    eccache_get_counters(x->t, &kb);
    if (fdb)
        eccache_test_fd_budget(x->t, fdb);
    atomic_store(&thr_bad, 0);
    for (int i = 0; i < NJ; i++) {
        jobs[i].s = i % NSER;
        jobs[i].a = (int64_t)(xs() % (uint64_t)(6 * DAY));
        jobs[i].b = jobs[i].a + 1 + (int64_t)(xs() % (uint64_t)DAY);
        hsum o;
        CHECK(job_run(x->db, &jobs[i], &o) == 0);
        jobs[i].sum = o.h;
        jobs[i].n = o.n;
    }
    eccache_test_drop(x->t);
    eccache_test_budget(x->t, 48 << 10);
    eccache_counters k0, k1;
    eccache_get_counters(x->t, &k0);
    thr_db = x->db;
    pthread_t th[32];
    for (int i = 0; i < 32; i++)
        pthread_create(&th[i], NULL, thr, (void *)(uintptr_t)(i + 1));
    for (int i = 0; i < 32; i++)
        pthread_join(th[i], NULL);
    eccache_get_counters(x->t, &k1);
    CHECK(atomic_load(&thr_bad) == 0);
    CHECK(k1.evictions > k0.evictions && k1.bytes <= (48 << 10) && k1.corrupt == 0);
    /* a budget of nothing: every granule read, used once and dropped */
    eccache_test_budget(x->t, 0);
    for (int i = 0; i < NJ; i++) {
        hsum o;
        CHECK(job_run(x->db, &jobs[i], &o) == 0 && o.h == jobs[i].sum && o.n == jobs[i].n);
    }
    eccache_counters k2;
    eccache_get_counters(x->t, &k2);
    CHECK(k2.bytes == 0 && k2.entries == 0 && k2.uncached > k1.uncached);
    eccache_test_budget(x->t, 64 << 20);
    if (fdb) {
        CHECK(k1.obj_closes > k0.obj_closes + 32); /* objects were closed while the threads read */
        eccache_test_fd_budget(x->t, kb.fd_budget);
    }
    printf("test_seam: threads (fd budget %" PRIu64 "): 32 x 40 queries, %" PRIu64 " evictions, %" PRIu64
           " waits, %" PRIu64 " objects closed\n",
           fdb ? fdb : kb.fd_budget, k1.evictions - k0.evictions, k1.waits - k0.waits, k1.obj_closes - k0.obj_closes);
}

/* the attached part of object j, and the series of its first granule */
static part *obj_part(eng *db, size_t j, int *ser)
{
    part *ps[MAXP];
    size_t np = list_parts(db, ps, MAXP);
    for (size_t i = 0; i < np; i++)
        if (!strcmp(objs[j].name, ps[i]->name)) {
            *ser = 0;
            while (*ser < NSER && sids[*ser] != ps[i]->ix.rser[0])
                (*ser)++;
            return *ser < NSER ? ps[i] : NULL;
        }
    return NULL;
}

static int read_part(eng *db, const part *p, int s, hsum *o)
{
    *o = (hsum){0, 0, (int)type_width(types[s])};
    return eng_query_raw_ex(db, sids[s], p->min_ts, p->max_ts + 1, false, 0, hash_fn, o);
}

static bool copy_file(const char *from, const char *to)
{
    char *b = NULL;
    FILE *f = fopen(from, "rb"), *g = NULL;
    bool ok = false;
    if (f && fseek(f, 0, SEEK_END) == 0) {
        long n = ftell(f);
        rewind(f);
        b = malloc((size_t)n + 1);
        g = fopen(to, "wb");
        ok = b && g && fread(b, 1, (size_t)n, f) == (size_t)n && fwrite(b, 1, (size_t)n, g) == (size_t)n;
    }
    if (f)
        fclose(f);
    if (g && fclose(g) != 0)
        ok = false;
    free(b);
    return ok;
}

/* fds of this process open on a chunk file of the object (whatever its name now) */
static int fds_on(const uint8_t oid[16])
{
    char hex[33];
    chunk_oid_hex(oid, hex);
    DIR *d = opendir("/proc/self/fd");
    if (!d)
        return 0; /* not Linux: not counted */
    int n = 0;
    struct dirent *de;
    while ((de = readdir(d))) {
        char p[300], t[4096];
        snprintf(p, sizeof p, "/proc/self/fd/%s", de->d_name);
        ssize_t k = readlink(p, t, sizeof t - 1);
        if (k > 0) {
            t[k] = 0;
            n += strstr(t, hex) != NULL;
        }
    }
    closedir(d);
    return n;
}

/* A chunk healed (a new file renamed over the damaged one, as chunkheal.c writes it) is read once the object is
 * opened again: a read that saw the object degraded drops it (seamkeepstale keeps it: the old inode stays read). */
static void case_heal(h *x)
{
    int s;
    part *p = obj_part(x->db, 0, &s);
    CHECK(p);
    if (!p)
        return;
    hsum want, o;
    CHECK(read_part(x->db, p, s, &want) == 0 && want.n > 0);
    char path[4096], good[4200];
    CHECK(chunk_path(objs[0].rec.oid, 0, path, sizeof path));
    snprintf(good, sizeof good, "%s.good", path);
    CHECK(copy_file(path, good));
    chunk_geom g;
    CHECK(chunk_geom_make(&g, objs[0].rec.k, objs[0].rec.m, objs[0].rec.cell_bytes, objs[0].rec.object_len) == 0);
    int fd = open(path, O_RDWR);
    CHECK(fd >= 0);
    for (uint64_t off = 10; off < chunk_pos_len(&g, 0); off += 700) {
        uint8_t b;
        CHECK(pread(fd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
        b ^= 0xa5;
        CHECK(pwrite(fd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
    }
    close(fd);
    eccache_test_drop(x->t);
    eccache_counters k0, k1, k2, k3;
    eccache_get_counters(x->t, &k0);
    CHECK(read_part(x->db, p, s, &o) == 0 && o.h == want.h && o.n == want.n);
    eccache_get_counters(x->t, &k1);
    CHECK(k1.retries > k0.retries && k1.corrupt == k0.corrupt);
    CHECK(rename(good, path) == 0); /* healed: a new inode under the chunk's name */
    eccache_test_drop_entries(x->t);
    CHECK(read_part(x->db, p, s, &o) == 0 && o.h == want.h && o.n == want.n);
    eccache_get_counters(x->t, &k2);
    CHECK(k2.retries == k1.retries); /* the healed chunk was read, not the old inode */
    /* eccache_reopen: the object open now is closed (no reader holds it) and opened again by the next read */
    CHECK(fds_on(objs[0].rec.oid) > 0);
    eccache_reopen(x->t, 0, objs[0].rec.oid);
    eccache_get_counters(x->t, &k3);
    CHECK(k3.obj_closes == k2.obj_closes + 1 && fds_on(objs[0].rec.oid) == 0);
    eccache_test_drop_entries(x->t);
    CHECK(read_part(x->db, p, s, &o) == 0 && o.h == want.h);
    printf("test_seam: heal: %" PRIu64 " second reads while damaged, none after the heal\n", k1.retries - k0.retries);
}

/* eccache_forget (r7-gc): the object's chunks go away (renamed here, so they can come back), then forget. A read in
 * flight at the forget finishes and is not cached, an object that was opening is closed by its reader, and nothing of
 * the object stays: no entry, no fd. First without threads, the forget run from the hooks; then under 8 readers. */
static const uint8_t *fg_oid;
static h *fg_h;
static hsum fg_want;
static int fg_where, fg_done;

static void fg_hide(const uint8_t oid[16], bool hide)
{
    for (unsigned pos = 0; pos < K + M; pos++)
        for (int i = 0; i < NST; i++) {
            char a[1000], b[1100];
            char hex[33];
            chunk_oid_hex(oid, hex);
            snprintf(a, sizeof a, "%s/s0/o%s.%u.chunk", stores[i], hex, pos);
            snprintf(b, sizeof b, "%s.hid", a);
            (void)rename(hide ? a : b, hide ? b : a);
        }
}

static void fg_hook(struct tier *t, int where, const uint8_t oid[16])
{
    if (fg_done || where != fg_where || memcmp(oid, fg_oid, 16) != 0)
        return;
    fg_done = 1;
    fg_hide(oid, true);
    eccache_forget(t, 0, oid);
}

/* Deterministic concurrent reader vs eccache_forget race (M-1): while drop_object has finished sweeping shards
 * (ECC_HOOK_FORGET_SWEPT) and chunks are already hidden on disk, wake a concurrent reader thread to miss and call
 * ec_granule_read; because drop_object removed `co` under obj_mu BEFORE sweeping shards, the reader cannot reuse the
 * pre-forget `co` and cannot leave a granule of the forgotten object cached. */
static pthread_mutex_t fgr_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t fgr_cv = PTHREAD_COND_INITIALIZER;
static int fgr_go, fgr_done, fgr_rc;
static const part *fgr_part;
static int fgr_type;

static void fg_swept_hook(struct tier *t, int where, const uint8_t oid[16])
{
    (void)t;
    if (fg_done || where != ECC_HOOK_FORGET_SWEPT || memcmp(oid, fg_oid, 16) != 0)
        return;
    fg_done = 1;
    pthread_mutex_lock(&fgr_mu);
    fgr_go = 1;
    pthread_cond_broadcast(&fgr_cv);
    while (!fgr_done)
        pthread_cond_wait(&fgr_cv, &fgr_mu);
    pthread_mutex_unlock(&fgr_mu);
}

static void *fgr_thr(void *arg)
{
    (void)arg;
    pthread_mutex_lock(&fgr_mu);
    while (!fgr_go)
        pthread_cond_wait(&fgr_cv, &fgr_mu);
    pthread_mutex_unlock(&fgr_mu);
    codec_ctx *cx = codec_new();
    size_t cap = fgr_part->grows + 64;
    int64_t *ts = malloc(cap * sizeof *ts);
    uint8_t *v = malloc(cap * 8);
    granule g0;
    gx_load(fgr_part, 0, GW_LOC, &g0);
    int rc = ec_granule_read_at(cx, fgr_part, &g0, 0, fgr_type, ts, v, cap, false);
    free(ts);
    free(v);
    codec_free(cx);
    pthread_mutex_lock(&fgr_mu);
    fgr_rc = rc;
    fgr_done = 1;
    pthread_cond_broadcast(&fgr_cv);
    pthread_mutex_unlock(&fgr_mu);
    return NULL;
}

static void *fg_thr(void *arg)
{
    const part *p = arg;
    int s = 0;
    while (s < NSER && sids[s] != p->ix.rser[0])
        s++;
    for (int it = 0; it < 200 && !atomic_load(&thr_bad); it++) {
        hsum o;
        int rc = read_part(fg_h->db, p, s, &o);
        if (rc == TSDB_ERR_CORRUPT)
            break; /* gone */
        if (rc != 0 || o.h != fg_want.h || o.n != fg_want.n)
            atomic_fetch_add(&thr_bad, 1);
    }
    return NULL;
}

static void case_forget(h *x)
{
    char log[800];
    snprintf(log, sizeof log, "%s/forget.log", base);
    for (int where = ECC_HOOK_OPENED; where <= ECC_HOOK_FILLED; where++) {
        size_t j = (size_t)where; /* objects 1 and 2 */
        int s;
        part *p = obj_part(x->db, j, &s);
        CHECK(p);
        if (!p)
            continue;
        eccache_test_drop(x->t);
        fg_oid = objs[j].rec.oid;
        fg_where = where;
        fg_done = 0;
        eccache_test_hook = fg_hook;
        hsum o;
        cap_begin(log);
        int rc = read_part(x->db, p, s, &o); /* the first granule is read, the next ones find the object gone */
        cap_end();
        eccache_test_hook = NULL;
        CHECK(fg_done && (rc == 0 || rc == TSDB_ERR_CORRUPT));
        CHECK(eccache_resident(p, 0, p->map_len) == 0); /* the granule in flight was not cached */
        CHECK(fds_on(fg_oid) == 0);                      /* and the object was closed by its reader */
        fg_hide(fg_oid, false);
        eccache_test_drop(x->t);
    }
    /* under 8 readers */
    int s;
    part *p = obj_part(x->db, 3, &s);
    CHECK(p);
    if (!p)
        return;
    hsum want;
    CHECK(read_part(x->db, p, s, &want) == 0);
    fg_want = want;
    eccache_test_drop(x->t);
    fg_h = x;
    atomic_store(&thr_bad, 0);
    pthread_t th[8];
    cap_begin(log);
    for (int i = 0; i < 8; i++)
        pthread_create(&th[i], NULL, fg_thr, p);
    usleep(20000);
    fg_hide(objs[3].rec.oid, true);
    eccache_forget(x->t, 0, objs[3].rec.oid);
    for (int i = 0; i < 8; i++)
        pthread_join(th[i], NULL);
    cap_end();
    CHECK(atomic_load(&thr_bad) == 0);
    CHECK(eccache_resident(p, 0, p->map_len) == 0);
    CHECK(fds_on(objs[3].rec.oid) == 0);
    fg_hide(objs[3].rec.oid, false);
    hsum o;
    CHECK(read_part(x->db, p, s, &o) == 0 && o.h == want.h && o.n == want.n); /* back: opened again */
    /* Deterministic concurrent reader racing with eccache_forget after shard sweep (M-1): keep `co` open in c->oh
     * while entries are dropped, hide chunks on disk, then trigger a concurrent reader at ECC_HOOK_FORGET_SWEPT. */
    eccache_test_drop_entries(x->t);
    CHECK(fds_on(objs[3].rec.oid) > 0 && eccache_resident(p, 0, p->map_len) == 0);
    fg_hide(objs[3].rec.oid, true);
    fg_oid = objs[3].rec.oid;
    fg_done = 0;
    fgr_go = 0;
    fgr_done = 0;
    fgr_rc = 0;
    fgr_part = p;
    fgr_type = types[s];
    pthread_t rth;
    CHECK(pthread_create(&rth, NULL, fgr_thr, NULL) == 0);
    eccache_test_hook = fg_swept_hook;
    cap_begin(log);
    eccache_forget(x->t, 0, objs[3].rec.oid);
    pthread_mutex_lock(&fgr_mu); /* wake rth even if hook skipped (ECC_MUT_FORGETNOOP) so join cannot hang */
    fgr_go = 1;
    pthread_cond_broadcast(&fgr_cv);
    pthread_mutex_unlock(&fgr_mu);
    pthread_join(rth, NULL);
    cap_end();
    eccache_test_hook = NULL;
    CHECK(fg_done == 1 && fgr_rc == TSDB_ERR_CORRUPT);
    CHECK(eccache_resident(p, 0, p->map_len) == 0);
    CHECK(fds_on(objs[3].rec.oid) == 0);
    fg_hide(objs[3].rec.oid, false);
    CHECK(read_part(x->db, p, s, &o) == 0 && o.h == want.h && o.n == want.n);
    printf("test_seam: forget: nothing of the object left after a forget during its open, its fill, 8 readers, "
           "concurrent race\n");
}

/* Regression test for stall-detach in eccache: a reader parked in CO_OPENING or CE_LOADING when a store newly
 * transitions to DOWN_STALLED must be detached so a concurrent reader completes promptly from parity. */
static pthread_mutex_t sd_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t sd_cv = PTHREAD_COND_INITIALIZER;
static const uint8_t *sd_oid;
static int sd_where, sd_entered, sd_release, sd_t2_done, sd_t1_rc, sd_t2_rc;
static h *sd_h;
static part *sd_part;
static int sd_s;
static hsum sd_h1, sd_h2;

static void sd_hook(struct tier *t, int where, const uint8_t oid[16])
{
    (void)t;
    if (where != sd_where || memcmp(oid, sd_oid, 16) != 0)
        return;
    pthread_mutex_lock(&sd_mu);
    if (!sd_entered) {
        sd_entered = 1;
        pthread_cond_broadcast(&sd_cv);
        while (!sd_release)
            pthread_cond_wait(&sd_cv, &sd_mu);
    }
    pthread_mutex_unlock(&sd_mu);
}

static void *sd_thr1(void *arg)
{
    (void)arg;
    sd_t1_rc = read_part(sd_h->db, sd_part, sd_s, &sd_h1);
    return NULL;
}

static void *sd_thr2(void *arg)
{
    (void)arg;
    sd_t2_rc = read_part(sd_h->db, sd_part, sd_s, &sd_h2);
    pthread_mutex_lock(&sd_mu);
    sd_t2_done = 1;
    pthread_cond_broadcast(&sd_cv);
    pthread_mutex_unlock(&sd_mu);
    return NULL;
}

static void case_stall_detach(h *x)
{
    int s;
    part *p = obj_part(x->db, 1, &s);
    CHECK(p);
    if (!p)
        return;
    hsum want;
    CHECK(read_part(x->db, p, s, &want) == 0);
    sd_h = x;
    sd_part = p;
    sd_s = s;
    sd_oid = objs[1].rec.oid;

    for (int where = ECC_HOOK_OPENED; where <= ECC_HOOK_FILLED; where++) {
        int st_idx = where - ECC_HOOK_OPENED; /* distinct UP store per iteration (0, then 1; both <= m=2) */
        eccache_test_drop(x->t);
        pthread_mutex_lock(&sd_mu);
        sd_where = where;
        sd_entered = 0;
        sd_release = 0;
        sd_t2_done = 0;
        sd_t1_rc = -1;
        sd_t2_rc = -1;
        pthread_mutex_unlock(&sd_mu);
        eccache_test_hook = sd_hook;

        pthread_t t1, t2;
        CHECK(pthread_create(&t1, NULL, sd_thr1, NULL) == 0);
        pthread_mutex_lock(&sd_mu);
        while (!sd_entered)
            pthread_cond_wait(&sd_cv, &sd_mu);
        pthread_mutex_unlock(&sd_mu);

        /* Store st_idx transitions UP -> DOWN_STALLED after t1 entered CO_OPENING/CE_LOADING: t2 must detach and
         * finish from the surviving stores while t1 is still parked inside the hook. */
        tier_store_set_down(x->t, st_idx, CHUNK_STORE_DOWN_STALLED);
        CHECK(pthread_create(&t2, NULL, sd_thr2, NULL) == 0);

        struct timespec dl;
        clock_gettime(CLOCK_REALTIME, &dl);
        dl.tv_sec += 3;
        pthread_mutex_lock(&sd_mu);
        while (!sd_t2_done) {
            if (pthread_cond_timedwait(&sd_cv, &sd_mu, &dl) == ETIMEDOUT)
                break;
        }
        int ok = sd_t2_done;
        sd_release = 1;
        pthread_cond_broadcast(&sd_cv);
        pthread_mutex_unlock(&sd_mu);

        pthread_join(t2, NULL);
        pthread_join(t1, NULL);
        eccache_test_hook = NULL;
        eccache_reopen_all(x->t);

        CHECK(ok == 1);
        CHECK(sd_t2_rc == 0 && sd_h2.h == want.h && sd_h2.n == want.n);
        CHECK(sd_t1_rc == 0 && sd_h1.h == want.h && sd_h1.n == want.n);
    }
    /* Wait for tier_health to auto-reattach stores 0 and 1 back to UP before subsequent cases run. */
    for (int w = 0; w < 1000 && (chunk_be_store_state(x->t->be, 0) != CHUNK_STORE_UP ||
                                 chunk_be_store_state(x->t->be, 1) != CHUNK_STORE_UP);
         w++)
        usleep(10000);
    eccache_reopen_all(x->t);
    CHECK(chunk_be_store_state(x->t->be, 0) == CHUNK_STORE_UP && chunk_be_store_state(x->t->be, 1) == CHUNK_STORE_UP);
    printf("test_seam: stall_detach: reader bypasses parked CO_OPENING and CE_LOADING after DOWN_STALLED\n");
}

/* more than m chunks of one object gone: CORRUPT, with the line; the other parts still answer */
static void case_lost(h *x)
{
    part *ps[MAXP];
    size_t np = list_parts(x->db, ps, MAXP);
    part *victim = NULL;
    size_t vi = 0;
    for (size_t i = 0; i < np && !victim; i++)
        for (size_t j = 0; j < nobjs; j++)
            if (!strcmp(objs[j].name, ps[i]->name) && ps[i]->ix.n > 0) {
                victim = ps[i];
                vi = j;
                break;
            }
    CHECK(victim);
    if (!victim)
        return;
    int gone = 0;
    for (unsigned pos = 0; pos < 3; pos++) {
        char p[4096];
        if (chunk_path(objs[vi].rec.oid, pos, p, sizeof p) && unlink(p) == 0)
            gone++;
    }
    CHECK(gone == 3);
    eccache_test_drop(x->t);
    /* the series of the victim's first granule */
    uint32_t local = victim->ix.rser[0];
    int s = 0;
    while (s < NSER && sids[s] != local)
        s++;
    CHECK(s < NSER);
    char log[800];
    snprintf(log, sizeof log, "%s/err.log", base);
    buf o = {0};
    rawctx r = {&o, 8};
    cap_begin(log);
    int rc = eng_query_raw_ex(x->db, local, victim->min_ts, victim->max_ts + 1, false, 0, raw_fn, &r);
    cap_end();
    CHECK(rc == TSDB_ERR_CORRUPT);
    free(o.b);
    char *t = slurp(log);
    char want[300];
    snprintf(want, sizeof want, "volume 0, partition %" PRId64 ", part %s, granule ", victim->partition, victim->name);
    CHECK(strstr(t, want) != NULL);
    CHECK(strstr(t, "TSDB_ERR_CORRUPT") != NULL);
    if (failures)
        fprintf(stderr, "test_seam: the lines were: %s\n", t);
    free(t);
    CHECK(atomic_load(&victim->damaged) == false); /* never part_mark_payload */
    printf("test_seam: lost: CORRUPT naming the granule\n");
}

/* Objects and indexes that are wrong in themselves, on a handle of their own: an object encoded from bytes with one
 * granule's byte flipped (its record matches its chunks, so the whole-cell read rebuilds the same wrong bytes: the
 * second check must refuse them, seamnorecheck); a granule placed outside the object's granules by its index entry;
 * a record whose sums table does not fit its geometry. All CORRUPT with the line, never rows, never a crash. */
static void case_bad(void)
{
    char dir[800], log[800];
    snprintf(dir, sizeof dir, "%s/bad", base);
    snprintf(log, sizeof log, "%s/bad.log", base);
    h x;
    CHECK(h_open(&x, dir, NULL) == 0);
    if (!x.db)
        return;
    uint32_t s;
    CHECK(eng_series(x.db, "b", TSDB_FLOAT32, &s) == 0);
    enum { DAYS = 3, PER = 3000 };
    static int64_t ts[PER];
    static float v[PER];
    for (int d = 0; d < DAYS; d++) {
        for (int i = 0; i < PER; i++)
            ts[i] = d * DAY + i * 20000, v[i] = (float)(d * 7 + i % 113) / 4;
        CHECK(eng_insert_series(x.db, TSDB_FLOAT32, s, ts, v, PER) == 0);
    }
    CHECK(eng_flush(x.db) == 0);
    part *ps[MAXP];
    size_t np = list_parts(x.db, ps, MAXP);
    CHECK(np == DAYS);
    if (np != DAYS) {
        h_close(&x);
        return;
    }
    /* 1: the object of day 0 from a copy with a byte of its first granule's values flipped */
    granule g;
    gx_load(ps[0], 0, GW_LOC, &g);
    uint8_t *cp = malloc(ps[0]->map_len);
    memcpy(cp, ps[0]->map, ps[0]->map_len);
    cp[g.off + g.ts_len + g.val_len / 2] ^= 0x10;
    CHECK(ec_test_attach_from(x.db, ps[0], cp, NULL) == 0);
    free(cp);
    eccache_counters k0, k1;
    eccache_get_counters(x.t, &k0);
    buf o = {0};
    rawctx r = {&o, 4};
    cap_begin(log);
    int rc = eng_query_raw_ex(x.db, s, 0, DAY, false, 0, raw_fn, &r);
    cap_end();
    eccache_get_counters(x.t, &k1);
    CHECK(rc == TSDB_ERR_CORRUPT && k1.retries > k0.retries && k1.corrupt > k0.corrupt);
    char *t = slurp(log);
    CHECK(strstr(t, "fail its checksum after a decode of whole cells") && strstr(t, "granule 0 "));
    free(t);
    free(o.b);
    /* 2: index entries outside the object's granules (the reader is called with them directly) */
    ec_record rec1;
    CHECK(ec_test_attach(x.db, ps[1], &rec1) == 0);
    codec_ctx *cx = codec_new();
    static int64_t gts[8192 + 64];
    static float gv[8192 + 64];
    granule g1;
    gx_load(ps[1], 0, GW_LOC, &g1);
    CHECK(ec_granule_read(cx, ps[1], &g1, TSDB_FLOAT32, gts, gv, 8192 + 64, false) == 0);
    eccache_test_drop_entries(x.t);
    granule bad[3] = {g1, g1, g1};
    bad[0].off = ps[1]->index_off;           /* runs into the index */
    bad[1].off = ps[1]->hdr_len - 1;         /* inside the header */
    bad[2].val_len = (uint32_t)ps[1]->map_len; /* longer than the object */
    cap_begin(log);
    for (int i = 0; i < 3; i++)
        CHECK(ec_granule_read(cx, ps[1], &bad[i], TSDB_FLOAT32, gts, gv, 8192 + 64, false) == TSDB_ERR_CORRUPT);
    cap_end();
    codec_free(cx);
    /* 3: day 2 attached to day 1's object with a record whose sums do not fit its geometry */
    ec_record bad_rec = rec1;
    bad_rec.nsums = 1;
    CHECK(ec_test_attach_object(x.db, ps[2], &bad_rec) == 0);
    o = (buf){0};
    cap_begin(log);
    rc = eng_query_raw_ex(x.db, s, 2 * DAY, 3 * DAY, false, 0, raw_fn, &r);
    cap_end();
    CHECK(rc == TSDB_ERR_CORRUPT && o.n == 0);
    free(o.b);
    free(rec1.sums);
    printf("test_seam: bad: a self-consistent wrong object, three misplaced index entries, a bad record: CORRUPT\n");
    h_close(&x);
}

/* 100 objects (a part per day) under an fd budget of 8 */
static void case_fds(void)
{
    char dir[800];
    snprintf(dir, sizeof dir, "%s/fds", base);
    h x;
    CHECK(h_open(&x, dir, NULL) == 0);
    if (!x.db)
        return;
    uint32_t s;
    CHECK(eng_series(x.db, "d", TSDB_FLOAT32, &s) == 0);
    enum { DAYS = 100, PER = 300 };
    int64_t ts[PER];
    float v[PER];
    for (int d = 0; d < DAYS; d++) {
        for (int i = 0; i < PER; i++)
            ts[i] = d * DAY + i * 60000, v[i] = (float)(d * 1000 + i);
        CHECK(eng_insert_series(x.db, TSDB_FLOAT32, s, ts, v, PER) == 0);
    }
    CHECK(eng_flush(x.db) == 0);
    hsum want[DAYS];
    for (int d = 0; d < DAYS; d++) {
        want[d] = (hsum){0, 0, 4};
        CHECK(eng_query_raw_ex(x.db, s, d * DAY, (d + 1) * DAY, false, 0, hash_fn, &want[d]) == 0);
    }
    part *ps[MAXP];
    size_t np = list_parts(x.db, ps, MAXP);
    CHECK(np == DAYS);
    for (size_t i = 0; i < np; i++)
        CHECK(ec_test_attach(x.db, ps[i], NULL) == 0);
    eccache_test_fd_budget(x.t, 8);
    eccache_test_budget(x.t, 0); /* every granule from its object */
    for (int round = 0; round < 2; round++)
        for (int d = 0; d < DAYS; d++) {
            hsum o = {0, 0, 4};
            CHECK(eng_query_raw_ex(x.db, s, d * DAY, (d + 1) * DAY, false, 0, hash_fn, &o) == 0);
            CHECK(o.h == want[d].h && o.n == PER);
        }
    eccache_counters k;
    eccache_get_counters(x.t, &k);
    CHECK(k.fds_peak <= 8 && k.fds_open <= 8 && k.obj_opens >= 2 * DAYS && k.obj_closes + k.objs_open == k.obj_opens);
    printf("test_seam: fds: %zu objects, %" PRIu64 " opens, at most %" PRIu64 " fds\n", np, k.obj_opens, k.fds_peak);
    h_close(&x);
}

/* ------------------------------------------------------------ prefetch (R8 D19) */

static void raw_all(eng *db, uint32_t s, int type, int64_t lo, int64_t hi, buf *o, int *rc)
{
    rawctx r = {o, (int)type_width(type)};
    *rc = eng_query_raw_ex(db, s, lo, hi, false, 0, raw_fn, &r);
}

static bool raw_same(eng *db, uint32_t s, int type, int64_t lo, int64_t hi, const buf *want, const char *what)
{
    buf o = {0};
    int rc;
    raw_all(db, s, type, lo, hi, &o, &rc);
    bool same = rc == 0 && o.n == want->n && memcmp(o.b, want->b, want->n) == 0;
    if (!same)
        fprintf(stderr, "test_seam: prefetch: %s: rc %d, %zu bytes against %zu\n", what, rc, o.n, want->n);
    free(o.b);
    return same;
}

/* The reads and the granules read ahead of a cold walk over c granules of one series in one part, by the rule of
 * src/eccache.h (no window at the walk's first miss, then 4, doubling to the cap); *maxw: the widest window. */
static uint64_t pf_sim(uint32_t c, uint64_t *ahead, unsigned *maxw)
{
    uint64_t r = 0;
    unsigned w = 0;
    for (uint32_t i = 0; i < c;) {
        unsigned k = 0;
        if (i > 0) {
            w = w ? MIN(2 * w, ECCACHE_PF_CAP) : 4;
            k = MIN(w, c - i - 1);
        }
        r++;
        *ahead += k;
        *maxw = MAX(*maxw, k);
        i += 1 + k;
    }
    return r;
}

/* the same over every part that holds granules of series ser */
static uint64_t pf_sim_series(part **ps, size_t np, uint32_t ser, uint64_t *ahead, unsigned *maxw)
{
    uint64_t r = 0;
    *ahead = 0;
    *maxw = 0;
    for (size_t i = 0; i < np; i++) {
        uint32_t c = 0;
        for (uint32_t j = 0; j < ps[i]->ix.n; j++)
            c += gx_series(ps[i], j) == ser;
        if (c)
            r += pf_sim(c, ahead, maxw);
    }
    return r;
}

/* the hook of step 7: forgets the object once, at one point of a window */
static uint8_t pfh_oid[16];
static int pfh_where, pfh_done;

static void pf_hook(struct tier *t, int where, const uint8_t oid[16])
{
    if (pfh_done || where != pfh_where || memcmp(oid, pfh_oid, 16) != 0)
        return;
    pfh_done = 1;
    eccache_forget(t, 0, oid);
}

typedef struct pf_conc_arg {
    eng *db;
    uint32_t sid;
    const buf *want;
    bool ok;
} pf_conc_arg;

static void *pf_conc_fn(void *arg)
{
    pf_conc_arg *a = arg;
    a->ok = raw_same(a->db, a->sid, TSDB_FLOAT32, INT64_MIN, INT64_MAX, a->want, "qb concurrent");
    return NULL;
}

/* A long scan reads fewer ranges with prefetch on and answers the same; a small budget holds; a pinned entry stays
 * while windows make room (prefetchevictpinned); a granule read ahead whose bytes are wrong is dropped and refused
 * as CORRUPT at its own read (prefetchnocheck: it would be cached unchecked, nothing dropped, nothing refused). */
static void case_prefetch(void)
{
    char dir[800], log[800];
    snprintf(dir, sizeof dir, "%s/pf", base);
    snprintf(log, sizeof log, "%s/pf.log", base);
    h x;
    CHECK(h_open(&x, dir, NULL) == 0);
    if (!x.db)
        return;
    enum { DAYS = 4, PER = 160000 }; /* 0.54 s apart: dense, so a granule per hour, 24 per part */
    enum { NE = 576000, NQ = 65536 }; /* pe: 0.15 s apart in day 0, 3 granules an hour, 72; qa, qb: 8 granules each */
    const int64_t HOUR = 3600000;
    const char *names[3] = {"pa", "pb", "pd"};
    const int ty[3] = {TSDB_FLOAT32, TSDB_FLOAT64, TSDB_FLOAT32};
    uint32_t s[3];
    size_t n = (size_t)DAYS * PER;
    int64_t *ts = malloc(n * 8);
    uint8_t *v = malloc(n * 8);
    for (int k = 0; k < 3; k++) {
        CHECK(eng_series(x.db, names[k], ty[k], &s[k]) == 0);
        for (size_t i = 0; i < n; i++) {
            ts[i] = (int64_t)i * 540 + (int64_t)(xs() % 100);
            double d = 20 + (double)(i % 7200) / 360.0 + (double)(xs() % 1000) / 100.0;
            if (ty[k] == TSDB_FLOAT32) {
                float f = (float)d;
                memcpy(v + i * 4, &f, 4);
            } else {
                memcpy(v + i * 8, &d, 8);
            }
        }
        CHECK(eng_insert_series(x.db, ty[k], s[k], ts, v, n) == 0);
    }
    free(ts);
    free(v);
    /* pe: one part long enough for the window to reach its cap; qa and qb: one part of the two series, in one insert */
    ts = malloc((size_t)NE * 8);
    v = malloc((size_t)NE * 8);
    uint32_t se, sq[2], *qser = malloc((size_t)2 * NQ * 4);
    CHECK(eng_series(x.db, "pe", TSDB_FLOAT32, &se) == 0 && eng_series(x.db, "qa", TSDB_FLOAT32, &sq[0]) == 0 &&
          eng_series(x.db, "qb", TSDB_FLOAT32, &sq[1]) == 0);
    for (size_t i = 0; i < NE; i++) {
        ts[i] = (int64_t)i * 150 + (int64_t)(xs() % 50);
        float f = (float)(10 + (double)(i % 9000) / 900.0 + (double)(xs() % 100) / 100.0);
        memcpy(v + i * 4, &f, 4);
    }
    CHECK(eng_insert_series(x.db, TSDB_FLOAT32, se, ts, v, NE) == 0);
    for (size_t i = 0; i < 2 * (size_t)NQ; i++) {
        qser[i] = sq[i / NQ];
        ts[i] = (int64_t)(i % NQ) * 1300 + (int64_t)(xs() % 100);
        float f = (float)(5 + (double)(xs() % 10000) / 100.0);
        memcpy(v + i * 4, &f, 4);
    }
    CHECK(eng_insert(x.db, TSDB_FLOAT32, qser, ts, v, 2 * (size_t)NQ) == 0);
    free(qser);
    free(ts);
    free(v);
    CHECK(eng_flush(x.db) == 0);
    buf want[3] = {{0}}, wday[DAYS] = {{0}}, wa[DAYS] = {{0}}, we = {0}, wq = {0}, wqb = {0}, wa2h = {0}, wa5 = {0},
        wa12h = {0};
    int rc;
    for (int d = 0; d < DAYS; d++) {
        raw_all(x.db, s[0], ty[0], d * DAY, (d + 1) * DAY - 1, &wa[d], &rc);
        CHECK(rc == 0 && wa[d].n > 0);
    }
    raw_all(x.db, se, TSDB_FLOAT32, INT64_MIN, INT64_MAX, &we, &rc);
    CHECK(rc == 0);
    raw_all(x.db, sq[0], TSDB_FLOAT32, INT64_MIN, INT64_MAX, &wq, &rc);
    CHECK(rc == 0);
    raw_all(x.db, sq[1], TSDB_FLOAT32, INT64_MIN, INT64_MAX, &wqb, &rc);
    CHECK(rc == 0);
    raw_all(x.db, s[0], ty[0], 0, 2 * HOUR - 1, &wa2h, &rc);
    CHECK(rc == 0);
    raw_all(x.db, s[0], ty[0], 5 * HOUR, 6 * HOUR - 1, &wa5, &rc);
    CHECK(rc == 0);
    raw_all(x.db, s[0], ty[0], DAY, DAY + 2 * HOUR - 1, &wa12h, &rc);
    CHECK(rc == 0);
    for (int k = 0; k < 3; k++) {
        raw_all(x.db, s[k], ty[k], INT64_MIN, INT64_MAX, &want[k], &rc);
        CHECK(rc == 0 && want[k].n > 0);
    }
    for (int d = 0; d < DAYS; d++) {
        raw_all(x.db, s[2], ty[2], d * DAY, (d + 1) * DAY - 1, &wday[d], &rc);
        CHECK(rc == 0);
    }
    /* every part through the seam; pd's day 1 from a copy with a byte of granule 3's values flipped */
    part *ps[MAXP];
    size_t np = list_parts(x.db, ps, MAXP);
    part *pb0 = NULL, *pq = NULL, *pa[DAYS] = {NULL};
    int damaged = 0;
    for (size_t i = 0; i < np; i++) {
        if (ps[i]->ix.n == 0)
            continue;
        uint32_t ser = gx_series(ps[i], 0);
        if (ser == s[2] && ps[i]->partition == 1 && ps[i]->ix.n >= 8 && !damaged) {
            granule g;
            gx_load(ps[i], 3, GW_LOC, &g);
            uint8_t *cp = malloc(ps[i]->map_len);
            memcpy(cp, ps[i]->map, ps[i]->map_len);
            cp[g.off + g.ts_len + g.val_len / 2] ^= 0x10;
            CHECK(ec_test_attach_from(x.db, ps[i], cp, NULL) == 0);
            free(cp);
            damaged++;
        } else {
            CHECK(ec_test_attach(x.db, ps[i], NULL) == 0);
            if (ser == s[1] && ps[i]->partition == 0)
                pb0 = ps[i];
            if (ser == s[0] && ps[i]->partition < DAYS)
                pa[ps[i]->partition] = ps[i];
            if (ser == sq[0] && gx_series(ps[i], ps[i]->ix.n - 1) == sq[1])
                pq = ps[i];
            if (ser == s[0])
                CHECK(ps[i]->ix.n >= 20); /* hour cuts: the walks are long */
        }
    }
    CHECK(damaged == 1 && pb0 != NULL && pq != NULL);
    for (int d = 0; d < DAYS; d++)
        CHECK(pa[d] != NULL);
    if (!pq || !pa[0] || !pa[1] || !pa[2] || !pa[3]) {
        h_close(&x);
        return;
    }
    eccache_counters k0, k1, k2;

    /* 1: the scan, off and on */
    eccache_test_prefetch(x.t, 0);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], INT64_MIN, INT64_MAX, &want[0], "scan, prefetch off"));
    eccache_get_counters(x.t, &k1);
    uint64_t r_off = k1.reads - k0.reads, g_off = k1.misses - k0.misses;
    CHECK(r_off == g_off && k1.prefetched == k0.prefetched && k1.pf_reads == k0.pf_reads);
    eccache_test_prefetch(x.t, ECCACHE_PF_CAP);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], INT64_MIN, INT64_MAX, &want[0], "scan, prefetch on"));
    eccache_get_counters(x.t, &k1);
    uint64_t r_on = k1.reads - k0.reads, pf = k1.prefetched - k0.prefetched, sim_pf;
    unsigned maxw;
    uint64_t sim_r = pf_sim_series(ps, np, s[0], &sim_pf, &maxw);
    CHECK(r_on == sim_r && pf == sim_pf); /* 4 reads a part of 24 granules: 0; 1 + 2..5; 6 + 7..14; 15 + 16..23 */
    CHECK(r_on * 5 <= r_off);
    CHECK(pf > 0 && (k1.misses - k0.misses) + pf == g_off); /* every granule read once, by a miss or ahead */
    CHECK(k1.pf_used - k0.pf_used == pf && k1.pf_wasted == k0.pf_wasted && k1.pf_dropped == k0.pf_dropped);
    CHECK(k1.pf_bytes == 0 && k1.pf_peak <= k1.pf_budget && k1.pf_reads - k0.pf_reads > 0);
    CHECK(raw_same(x.db, s[0], ty[0], INT64_MIN, INT64_MAX, &want[0], "scan, warm"));
    eccache_get_counters(x.t, &k2);
    CHECK(k2.reads == k1.reads); /* all of it cached */
    printf("test_seam: prefetch: a scan of %" PRIu64 " granules in %" PRIu64 " reads (%" PRIu64 " without), %" PRIu64
           " read ahead\n", g_off, r_on, r_off, pf);
    /* the window grows to its cap: pe's part of 72 granules (0; 1 + 4; 6 + 8; 15 + 16; 32 + 32; 65 + 6) */
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, se, TSDB_FLOAT32, INT64_MIN, INT64_MAX, &we, "pe, prefetch on"));
    eccache_get_counters(x.t, &k1);
    sim_r = pf_sim_series(ps, np, se, &sim_pf, &maxw);
    CHECK(maxw == ECCACHE_PF_CAP && k1.reads - k0.reads == sim_r && k1.prefetched - k0.prefetched == sim_pf);
    CHECK(k1.pf_used - k0.pf_used == sim_pf && k1.pf_bytes == 0);
    printf("test_seam: prefetch: %" PRIu64 " granules of one part in %" PRIu64 " reads, the widest window %u\n",
           k1.misses - k0.misses + sim_pf, k1.reads - k0.reads, maxw);

    /* 2: a budget of 24 average entries (6 read ahead), a pinned entry at the cold end */
    uint64_t avg = k2.entries ? k2.bytes / k2.entries : 1;
    eccache_test_drop(x.t);
    eccache_test_budget(x.t, 24 * avg);
    eccache_test_prefetch(x.t, ECCACHE_PF_CAP); /* the peak from here */
    granule gp;
    gx_load(pb0, 0, GW_LOC, &gp);
    buf o = {0};
    raw_all(x.db, s[1], ty[1], 0, 3600000, &o, &rc); /* pb's first granule, now cached */
    free(o.b);
    CHECK(rc == 0);
    uint64_t plen = (uint64_t)gp.ts_len + gp.val_len;
    void *pin = eccache_test_pin(x.t, pb0->ec->rec.oid, gp.off);
    CHECK(pin != NULL);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], INT64_MIN, INT64_MAX, &want[0], "scan, small budget"));
    eccache_get_counters(x.t, &k1);
    uint64_t res = eccache_resident(pb0, gp.off, plen);
    CHECK(res == plen); /* pinned: never evicted to make room for a window */
    if (pin && res == plen)
        eccache_test_unpin(x.t, pin); /* (a pinned entry the mutant evicted was freed: left alone) */
    CHECK(k1.evictions > k0.evictions && k1.pf_reads > k0.pf_reads);
    CHECK(k1.pf_peak <= k1.pf_budget && k1.bytes <= k1.budget);
    CHECK(raw_same(x.db, s[1], ty[1], INT64_MIN, INT64_MAX, &want[1], "pb, small budget"));
    eccache_get_counters(x.t, &k2);
    CHECK(k2.pf_peak <= k2.pf_budget && k2.bytes <= k2.budget);
    printf("test_seam: prefetch: budget %" PRIu64 " (%" PRIu64 " ahead): peak %" PRIu64 " ahead, %" PRIu64
           " used, %" PRIu64 " wasted, the pinned entry kept\n", k2.budget, k2.pf_budget, k2.pf_peak, k2.pf_used,
           k2.pf_wasted);
    /* 2b: pinned entries spread across shards exceeding a tight budget: pf_finish's cross-shard eviction sweep must
     * traverse every shard and still evict zero pinned entries (deterministic across 64 shards, catches
     * prefetchevictpinned regardless of evict_hand position) */
    eccache_test_budget(x.t, 64ull << 20);
    eccache_test_drop(x.t);
    o = (buf){0};
    raw_all(x.db, s[1], ty[1], 0, DAY - 1, &o, &rc);
    free(o.b);
    CHECK(rc == 0);
    enum { MAX_PF_PINS = 64 };
    void *pins[MAX_PF_PINS];
    uint64_t poffs[MAX_PF_PINS], plens[MAX_PF_PINS];
    size_t npins = 0;
    uint64_t pinned_bytes = 0;
    for (uint32_t j = 0; j < pb0->ix.n && npins < MAX_PF_PINS; j++) {
        granule gj;
        gx_load(pb0, j, GW_LOC, &gj);
        uint64_t gl = (uint64_t)gj.ts_len + gj.val_len;
        void *pe = eccache_test_pin(x.t, pb0->ec->rec.oid, gj.off);
        if (pe) {
            pins[npins] = pe;
            poffs[npins] = gj.off;
            plens[npins] = gl;
            pinned_bytes += gl + ECCACHE_ENTRY_OVERHEAD;
            npins++;
        }
    }
    CHECK(npins >= 16 && pinned_bytes > 20 * avg);
    uint64_t tight = pinned_bytes > avg ? pinned_bytes - avg : avg;
    eccache_test_budget(x.t, tight);
    eccache_test_prefetch(x.t, ECCACHE_PF_CAP);
    for (size_t j = 0; j < npins; j++)
        CHECK(eccache_resident(pb0, poffs[j], plens[j]) == plens[j]);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa0, pinned over budget"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads > k0.pf_reads && k1.evictions > k0.evictions && k1.pf_peak <= k1.pf_budget);
    size_t kept = 0;
    for (size_t j = 0; j < npins; j++) {
        uint64_t r = eccache_resident(pb0, poffs[j], plens[j]);
        CHECK(r == plens[j]);
        if (r == plens[j]) {
            kept++;
            eccache_test_unpin(x.t, pins[j]); /* (a pinned entry the mutant evicted was freed: left alone) */
        }
    }
    eccache_get_counters(x.t, &k2);
    if (kept == npins)
        CHECK(k2.bytes <= tight);
    eccache_test_budget(x.t, 64ull << 20);

    /* 3: the damaged granule 3 of pd's day 1 is in the window of granule 1's miss: dropped, then refused alone */
    for (int on = 1; on >= 0; on--) {
        eccache_test_prefetch(x.t, on ? ECCACHE_PF_CAP : 0);
        eccache_test_drop(x.t);
        eccache_get_counters(x.t, &k0);
        o = (buf){0};
        cap_begin(log);
        raw_all(x.db, s[2], ty[2], DAY, 2 * DAY - 1, &o, &rc);
        cap_end();
        free(o.b);
        eccache_get_counters(x.t, &k1);
        CHECK(rc == TSDB_ERR_CORRUPT && k1.corrupt > k0.corrupt && k1.retries > k0.retries);
        CHECK(on ? k1.pf_dropped > k0.pf_dropped && k1.pf_reads > k0.pf_reads : k1.pf_dropped == k0.pf_dropped);
        char *t = slurp(log);
        CHECK(strstr(t, "fail its checksum after a decode of whole cells") && strstr(t, "granule 3 "));
        free(t);
        for (int d = 0; d < DAYS; d++)
            if (d != 1)
                CHECK(raw_same(x.db, s[2], ty[2], d * DAY, (d + 1) * DAY - 1, &wday[d], "pd, other days"));
    }
    printf("test_seam: prefetch: a damaged granule read ahead is dropped and refused at its own read: CORRUPT\n");
    eccache_test_prefetch(x.t, ECCACHE_PF_CAP);

    /* 4: a walk stops at its series' end: a scan of qa reads nothing of qb, the next series of its part */
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, sq[0], TSDB_FLOAT32, INT64_MIN, INT64_MAX, &wq, "qa"));
    eccache_get_counters(x.t, &k1);
    uint32_t nqb = 0;
    for (uint32_t j = 0; j < pq->ix.n; j++)
        if (gx_series(pq, j) == sq[1]) {
            granule gj;
            gx_load(pq, j, GW_LOC, &gj);
            CHECK(eccache_resident(pq, gj.off, (uint64_t)gj.ts_len + gj.val_len) == 0);
            nqb++;
        }
    CHECK(nqb > 0 && pq->ix.n - nqb >= 8 && k1.prefetched > k0.prefetched);
    CHECK(k1.pf_used - k0.pf_used == k1.prefetched - k0.prefetched && k1.pf_bytes == 0);

    /* 5: a range query ends a walk early: what it read ahead is wasted when it leaves, its bytes given back */
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, 2 * HOUR - 1, &wa2h, "pa, two hours"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.misses - k0.misses == 2 && k1.prefetched - k0.prefetched == 4 && k1.pf_used == k0.pf_used &&
          k1.pf_bytes > 0);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k2);
    CHECK(k2.pf_wasted - k0.pf_wasted == 4 && k2.pf_bytes == 0 && k2.entries == 0);
    printf("test_seam: prefetch: two hours of a day read 2 granules and 4 ahead: 4 wasted, their bytes given back\n");

    /* 6: a window stops at a granule already cached: granule 5, read alone first, is a hit of the scan, never read
     * ahead a second time (one entry per key) */
    eccache_test_drop(x.t);
    CHECK(raw_same(x.db, s[0], ty[0], 5 * HOUR, 6 * HOUR - 1, &wa5, "pa, hour 5"));
    eccache_get_counters(x.t, &k0);
    CHECK(k0.entries == 1);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, day 0 after hour 5"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.entries == pa[0]->ix.n && k1.hits > k0.hits && k1.pf_bytes == 0);
    CHECK((k1.misses - k0.misses) + (k1.prefetched - k0.prefetched) == pa[0]->ix.n - 1);
    CHECK(k1.pf_used - k0.pf_used == k1.prefetched - k0.prefetched);

    /* 7: the object forgotten while a window is planned, then while it is read: nothing of it stays cached */
    for (int where = ECC_HOOK_PFPLAN; where <= ECC_HOOK_PFREAD; where++) {
        eccache_test_drop(x.t);
        memcpy(pfh_oid, pa[1]->ec->rec.oid, 16);
        pfh_where = where;
        pfh_done = 0;
        eccache_test_hook = pf_hook;
        bool same = raw_same(x.db, s[0], ty[0], DAY, DAY + 2 * HOUR - 1, &wa12h, "pa, forgotten during a window");
        eccache_test_hook = NULL;
        eccache_get_counters(x.t, &k1);
        CHECK(same && pfh_done);
        CHECK(k1.entries == 0 && k1.bytes == 0 && k1.pf_bytes == 0 && eccache_resident(pa[1], 0, pa[1]->map_len) == 0);
        CHECK(raw_same(x.db, s[0], ty[0], DAY, 2 * DAY - 1, &wa[1], "pa, day 1 after the forget"));
    }
    printf("test_seam: prefetch: an object forgotten during a window's plan or read keeps nothing cached\n");

    /* 8: a window's read fails: its granules are dropped, the granule asked for is read alone */
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    atomic_store(&eccache_test_pf_fail, 1);
    CHECK(raw_same(x.db, s[0], ty[0], 2 * DAY, 3 * DAY - 1, &wa[2], "pa, a window's read failed"));
    eccache_get_counters(x.t, &k1);
    CHECK(atomic_load(&eccache_test_pf_fail) == 0 && k1.pf_dropped - k0.pf_dropped == 4 && k1.corrupt == k0.corrupt);
    atomic_store(&eccache_test_pf_fail, 0);

    /* 9: no window reads more than its bytes allow (4 MiB; lowered here to 3 average granules) */
    uint64_t gl = 0;
    for (uint32_t j = 0; j < pa[3]->ix.n; j++) {
        granule gj;
        gx_load(pa[3], j, GW_LOC, &gj);
        gl += (uint64_t)gj.ts_len + gj.val_len;
    }
    gl = 3 * gl / pa[3]->ix.n;
    eccache_test_prefetch_call(x.t, gl);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 3 * DAY, 4 * DAY - 1, &wa[3], "pa, short windows"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads > k0.pf_reads && k1.pf_call_peak > 0 && k1.pf_call_peak <= gl);
    printf("test_seam: prefetch: windows of at most %" PRIu64 " bytes: the longest %" PRIu64 "\n", gl,
           k1.pf_call_peak);
    eccache_test_prefetch_call(x.t, 0);

    /* 10 (r8p F6): runtime and env off-switch (default ON, TSDB_EC_PREFETCH=0 off, eccache_set_prefetch off/on) */
    eccache_set_prefetch(NULL, false);
    CHECK(!eccache_prefetch_enabled(NULL));
    CHECK(eccache_prefetch_enabled(x.t));
    eccache_set_prefetch(x.t, false);
    CHECK(!eccache_prefetch_enabled(x.t));
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, eccache_set_prefetch off"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads == k0.pf_reads && k1.prefetched == k0.prefetched &&
          k1.reads - k0.reads == k1.misses - k0.misses);
    eccache_set_prefetch(x.t, true);
    CHECK(eccache_prefetch_enabled(x.t));
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, eccache_set_prefetch on"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads > k0.pf_reads && k1.prefetched > k0.prefetched &&
          k1.reads - k0.reads < k1.misses - k0.misses + (k1.prefetched - k0.prefetched));

    /* 11 (r8p F7): damaged/reconstructed stripe suppresses further prefetch reads on that object */
    /* (a) missing chunk (<= m): every read reconstructs via parity -> zero prefetch reads, and recovers
     * automatically after the monotonic cooldown elapses without eccache_reopen */
    char cpath[4096], chid[4200];
    CHECK(chunk_path(pa[0]->ec->rec.oid, 0, cpath, sizeof cpath));
    snprintf(chid, sizeof chid, "%s.hid", cpath);
    eccache_test_pf_bad_ttl_ms(x.t, 120);
    CHECK(rename(cpath, chid) == 0);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, degraded chunk (missing)"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads == k0.pf_reads && k1.prefetched == k0.prefetched && k1.pf_dropped == k0.pf_dropped);
    CHECK(k1.reads - k0.reads == pa[0]->ix.n);
    CHECK(rename(chid, cpath) == 0);
    struct timespec nap = {0, 180000000};
    nanosleep(&nap, NULL);
    eccache_test_drop_entries(x.t); /* keeps pf_bad intact; cooldown expiry must restore prefetch */
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, healed after cooldown"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads > k0.pf_reads && k1.prefetched > k0.prefetched && k1.retries == k0.retries);
    eccache_test_pf_bad_ttl_ms(x.t, 0);

    /* (b) silent rot in chunk 0 of pa[1] (whole-cell retry): zero prefetch reads (old code issued wasted windows) */
    CHECK(chunk_path(pa[1]->ec->rec.oid, 0, cpath, sizeof cpath));
    chunk_geom rg;
    CHECK(chunk_geom_make(&rg, pa[1]->ec->rec.k, pa[1]->ec->rec.m, pa[1]->ec->rec.cell_bytes,
                          pa[1]->ec->rec.object_len) == 0);
    int rfd = open(cpath, O_RDWR);
    CHECK(rfd >= 0);
    if (rfd >= 0) {
        uint64_t rlen = chunk_pos_len(&rg, 0);
        for (uint64_t off = 64; off < rlen; off += 512) {
            uint8_t b;
            CHECK(pread(rfd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
            b ^= 0x5a;
            CHECK(pwrite(rfd, &b, 1, CHUNK_HDR_BYTES + off) == 1);
        }
        close(rfd);
    }
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], DAY, 2 * DAY - 1, &wa[1], "pa, damaged chunk (rot)"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.retries > k0.retries && k1.pf_reads == k0.pf_reads && k1.prefetched == k0.prefetched &&
          k1.pf_dropped == k0.pf_dropped);
    CHECK(k1.reads - k0.reads == pa[1]->ix.n + (k1.retries - k0.retries));

    /* (c) silent rot ONLY in granule 1 of pa[2] (granule 0 healthy): exercises fill_ahead with demand == false and
     * fill_inner(..., skip_raw = true) -> exact reads (no duplicate RAW read), zero subsequent prefetch reads, and
     * eccache_reopen immediately restores prefetch */
    granule g1;
    gx_load(pa[2], 1, GW_LOC, &g1);
    uint64_t g1_off = g1.off + g1.ts_len + g1.val_len / 2;
    CHECK(chunk_geom_make(&rg, pa[2]->ec->rec.k, pa[2]->ec->rec.m, pa[2]->ec->rec.cell_bytes,
                          pa[2]->ec->rec.object_len) == 0);
    uint64_t g1_cell = g1_off / rg.cell;
    unsigned g1_pos = (unsigned)(g1_cell % rg.k);
    uint64_t g1_foff = CHUNK_HDR_BYTES + (g1_cell / rg.k) * rg.cell + (g1_off % rg.cell);
    CHECK(chunk_path(pa[2]->ec->rec.oid, g1_pos, cpath, sizeof cpath));
    rfd = open(cpath, O_RDWR);
    CHECK(rfd >= 0);
    if (rfd >= 0) {
        uint8_t b;
        CHECK(pread(rfd, &b, 1, (off_t)g1_foff) == 1);
        b ^= 0x5a;
        CHECK(pwrite(rfd, &b, 1, (off_t)g1_foff) == 1);
        close(rfd);
    }
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 2 * DAY, 3 * DAY - 1, &wa[2], "pa, rot in granule 1 (skip_raw)"));
    eccache_get_counters(x.t, &k1);
    /* granule 0: 1 RAW; granule 1: 1 RAW window (2..5 healthy, cached) + 1 whole-cell retry (skip_raw=true);
     * granules 6..N-1: N-6 single RAW reads with prefetch suppressed -> total reads == N - 3 */
    CHECK(k1.pf_reads - k0.pf_reads == 1 && k1.prefetched - k0.prefetched == 4 && k1.retries - k0.retries == 1);
    CHECK(k1.reads - k0.reads == pa[2]->ix.n - 3);
    /* heal granule 1 on disk and verify eccache_reopen clears degraded immediately (under default 5 s TTL) */
    rfd = open(cpath, O_RDWR);
    CHECK(rfd >= 0);
    if (rfd >= 0) {
        uint8_t b;
        CHECK(pread(rfd, &b, 1, (off_t)g1_foff) == 1);
        b ^= 0x5a;
        CHECK(pwrite(rfd, &b, 1, (off_t)g1_foff) == 1);
        close(rfd);
    }
    eccache_test_drop_entries(x.t); /* keeps pf_bad; eccache_reopen must clear it */
    eccache_reopen(x.t, 0, pa[2]->ec->rec.oid);
    eccache_get_counters(x.t, &k0);
    CHECK(raw_same(x.db, s[0], ty[0], 2 * DAY, 3 * DAY - 1, &wa[2], "pa, healed + eccache_reopen"));
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads - k0.pf_reads > 1 && k1.prefetched - k0.prefetched > 4 && k1.retries == k0.retries);
    printf("test_seam: prefetch: degraded/rot chunks suppress prefetch, skip_raw verified, cooldown & reopen restore\n");

    /* 12: interleaved and concurrent multi-series sequential scans on a shared .ec part (pq: qa and qb) must keep
     * independent pfstream slots and both prefetch */
    uint32_t qa_idx[32], qb_idx[32], nqa = 0, nqb2 = 0;
    for (uint32_t j = 0; j < pq->ix.n; j++) {
        if (gx_series(pq, j) == sq[0] && nqa < 32)
            qa_idx[nqa++] = j;
        else if (gx_series(pq, j) == sq[1] && nqb2 < 32)
            qb_idx[nqb2++] = j;
    }
    CHECK(nqa >= 8 && nqb2 >= 8);
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    for (uint32_t j = 0; j < nqa && j < nqb2; j++) {
        granule ga, gb;
        gx_load(pq, qa_idx[j], GW_TIME, &ga);
        gx_load(pq, qb_idx[j], GW_TIME, &gb);
        buf ba = {0}, bb = {0};
        int rca = 0, rcb = 0;
        raw_all(x.db, sq[0], TSDB_FLOAT32, ga.ts_min, ga.ts_max, &ba, &rca);
        raw_all(x.db, sq[1], TSDB_FLOAT32, gb.ts_min, gb.ts_max, &bb, &rcb);
        CHECK(rca == 0 && rcb == 0 && ba.n > 0 && bb.n > 0);
        free(ba.b);
        free(bb.b);
    }
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads - k0.pf_reads >= 2 && k1.prefetched - k0.prefetched >= 8 &&
          k1.pf_used - k0.pf_used == k1.prefetched - k0.prefetched);
    /* concurrent 2-thread scan of qa and qb on pq */
    eccache_test_drop(x.t);
    eccache_get_counters(x.t, &k0);
    pf_conc_arg ca = {.db = x.db, .sid = sq[1], .want = &wqb, .ok = false};
    pthread_t cth;
    CHECK(pthread_create(&cth, NULL, pf_conc_fn, &ca) == 0);
    CHECK(raw_same(x.db, sq[0], TSDB_FLOAT32, INT64_MIN, INT64_MAX, &wq, "qa concurrent"));
    CHECK(pthread_join(cth, NULL) == 0);
    CHECK(ca.ok);
    eccache_get_counters(x.t, &k1);
    CHECK(k1.pf_reads - k0.pf_reads >= 2 && k1.prefetched - k0.prefetched >= 8);
    printf("test_seam: prefetch: interleaved & concurrent scans on shared .ec part both prefetch\n");

    /* Env switch TSDB_EC_PREFETCH=0 on a fresh tier (reattaching pa[0] from its record) */
    ec_record pa0_rec = pa[0]->ec->rec;
    uint64_t *pa0_sums = malloc(MAX(pa0_rec.nsums, 1) * sizeof *pa0_sums);
    CHECK(pa0_sums != NULL);
    memcpy(pa0_sums, pa0_rec.sums, pa0_rec.nsums * sizeof *pa0_sums);
    pa0_rec.sums = pa0_sums;
    char pa0_name[96];
    snprintf(pa0_name, sizeof pa0_name, "%s", pa[0]->name);
    h_close(&x);
    setenv("TSDB_EC_PREFETCH", "0", 1);
    CHECK(h_open(&x, dir, NULL) == 0);
    unsetenv("TSDB_EC_PREFETCH");
    if (x.db) {
        CHECK(!eccache_prefetch_enabled(x.t));
        part *rps[MAXP];
        size_t rnp = list_parts(x.db, rps, MAXP);
        bool reattached = false;
        for (size_t i = 0; i < rnp; i++)
            if (!strcmp(rps[i]->name, pa0_name)) {
                CHECK(ec_test_attach_object(x.db, rps[i], &pa0_rec) == 0);
                reattached = true;
                break;
            }
        CHECK(reattached);
        eccache_get_counters(x.t, &k0);
        CHECK(raw_same(x.db, s[0], ty[0], 0, DAY - 1, &wa[0], "pa, TSDB_EC_PREFETCH=0"));
        eccache_get_counters(x.t, &k1);
        CHECK(k1.pf_reads == k0.pf_reads && k1.prefetched == k0.prefetched &&
              k1.reads - k0.reads == k1.misses - k0.misses);
    }
    free(pa0_sums);

    free(we.b);
    free(wq.b);
    free(wqb.b);
    free(wa2h.b);
    free(wa5.b);
    free(wa12h.b);
    for (int d = 0; d < DAYS; d++)
        free(wa[d].b);
    for (int k = 0; k < 3; k++)
        free(want[k].b);
    for (int d = 0; d < DAYS; d++)
        free(wday[d].b);
    h_close(&x);
}

/* ------------------------------------------------------------ tsdb_query_multi over .ec and plain parts */

/* the results, serialised: index, series, status and (status 0) rows or buckets */
static void put_results(buf *o, const tsdb_series_result *r, size_t n, size_t bw)
{
    for (size_t i = 0; i < n; i++) {
        put(o, &r[i].index, sizeof r[i].index);
        put(o, &r[i].series, sizeof r[i].series);
        put(o, &r[i].status, sizeof r[i].status);
        if (r[i].status)
            continue;
        put(o, &r[i].n, sizeof r[i].n);
        if (bw) {
            put(o, r[i].buckets, r[i].n * bw);
        } else {
            put(o, r[i].ts, r[i].n * 8);
            put(o, r[i].values.values, r[i].n * 4); /* float32 */
            if (r[i].values.valid)
                put(o, r[i].values.valid, (r[i].n + 7) / 8);
        }
    }
}

#define MS 6 /* series: 3 in the root, 3 in a second volume */

static atomic_int multi_deferred;
static void count_deferred(void *ctx)
{
    (void)ctx;
    atomic_fetch_add(&multi_deferred, 1);
}

static int multi_run(tsdb *db, const tsdb_multi_query *q, const tsdb_sid *ids, size_t ns, int threads, buf *o,
                     int *status)
{
    size_t bw = q->kind == TSDB_MULTI_BUCKETS ? sizeof(tsdb_bucket) : q->kind == TSDB_MULTI_SPREAD ?
                sizeof(tsdb_spread_bucket) : 0;
    tsdb_multi_opts mo = {.threads = threads, .max_held_bytes = 256 << 10, .on_deferred = count_deferred};
    tsdb_series_result *r = NULL;
    int rc = tsdb_query_multi_collect(db, q, ids, ns, &mo, &r);
    if (rc == 0) {
        put_results(o, r, ns, bw);
        for (size_t i = 0; i < ns; i++)
            status[i] = r[i].status;
        tsdb_series_results_free(r, ns);
    }
    return rc;
}

/* the same, one call per series (index 0 each: rewritten to the series' place) */
static int multi_single(tsdb *db, const tsdb_multi_query *q, const tsdb_sid *ids, buf *o, int *status)
{
    size_t bw = q->kind == TSDB_MULTI_BUCKETS ? sizeof(tsdb_bucket) : q->kind == TSDB_MULTI_SPREAD ?
                sizeof(tsdb_spread_bucket) : 0;
    for (int i = 0; i < MS; i++) {
        tsdb_series_result *r = NULL;
        int rc = tsdb_query_multi_collect(db, q, &ids[i], 1, NULL, &r);
        if (rc)
            return rc;
        r[0].index = (size_t)i;
        put_results(o, r, 1, bw);
        status[i] = r[0].status;
        tsdb_series_results_free(r, 1);
    }
    return 0;
}

/* One cut of every volume over .ec and plain parts, with prefetch on and off, series ahead of the head under a
 * small memory budget (multi_defer_bytes, multi_defer_rows lowered: deferred and run again at their turn) and not:
 * the same answers as one series at a time and as before the attach, but the series with a damaged granule, which
 * is CORRUPT in every call. */
static void case_multi(void)
{
    char dir[800], vol[800], st[NST][800];
    snprintf(dir, sizeof dir, "%s/multi", base);
    snprintf(vol, sizeof vol, "%s/multi_v1", base);
    char spec[8192];
    int sn = snprintf(spec, sizeof spec, "k=%d,m=%d,dirs=", K, M);
    for (int i = 0; i < NST; i++) {
        snprintf(st[i], sizeof st[i], "%s/mst%d", base, i);
        CHECK(mkdir(st[i], 0755) == 0);
        uint8_t id[16];
        CHECK(chunk_store_init(st[i], NULL, id) == 0);
        sn += snprintf(spec + sn, sizeof spec - (size_t)sn, "%s%s", i ? ":" : "", st[i]);
    }
    snprintf(spec + sn, sizeof spec - (size_t)sn, ",cache_mb=64");
    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.merge_threads = 0;
    opt.partition_classes = 0;
    opt.obsolete_part_lifetime_s = 3600;
    opt.query_threads = 4;
    opt.request_threads = 4;
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    tsdb *db = NULL;
    int rc = tsdb_open(dir, &opt, &db);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    CHECK(rc == 0);
    if (rc)
        return;
    ecsettle_tier_quiesce(tsdb_test_engine(db, 0)->tier); /* no settles: as in h_open */
    uint32_t vi = 0;
    CHECK(tsdb_volume_add(db, vol, &vi) == 0 && vi > 0);
    tsdb_sid ids[MS];
    enum { DAYS = 3, PER = 40000 }; /* 2.16 s apart: about 5 granules a day */
    size_t n = (size_t)DAYS * PER;
    tsdb_sid *sv = malloc(n * sizeof *sv);
    int64_t *ts = malloc(n * 8);
    float *v = malloc(n * 4);
    for (int k = 0; k < MS; k++) {
        char nm[16];
        snprintf(nm, sizeof nm, "m%d", k);
        CHECK((k < MS / 2 ? tsdb_series(db, nm, &ids[k]) : tsdb_series_at(db, nm, vol, &ids[k])) == 0);
        for (size_t i = 0; i < n; i++) {
            sv[i] = ids[k];
            ts[i] = (int64_t)i * 2160 + (int64_t)(xs() % 500);
            v[i] = (float)(k * 10 + (double)(i % 977) / 7.0 + (double)(xs() % 100) / 10.0);
        }
        CHECK(tsdb_insert(db, sv, ts, v, n) == 0);
    }
    free(sv);
    free(ts);
    free(v);
    CHECK(tsdb_flush(db) == 0);
    CHECK(TSDB_SID_VOLUME(ids[MS - 1]) == vi);

    tsdb_multi_query qs[3];
    memset(qs, 0, sizeof qs);
    qs[0].kind = TSDB_MULTI_VALUES, qs[0].start = 0, qs[0].end = DAYS * DAY;
    qs[1].kind = TSDB_MULTI_BUCKETS, qs[1].start = 0, qs[1].end = DAYS * DAY, qs[1].interval_ms = 3600000;
    qs[2].kind = TSDB_MULTI_SPREAD, qs[2].start = DAY / 3, qs[2].end = DAYS * DAY - 77, qs[2].interval_ms = DAY / 4;
    buf before[3] = {{0}};
    int stb[MS];
    for (int qi = 0; qi < 3; qi++)
        CHECK(multi_run(db, &qs[qi], ids + 1, MS - 1, 4, &before[qi], stb) == 0); /* all but m0 */

    /* attach: every other part of each volume, and m0's day 1 from a copy with granule 2's values flipped */
    struct tier *t = tsdb_test_engine(db, 0)->tier;
    CHECK(t != NULL && tsdb_test_engine(db, vi)->tier == t);
    int nec = 0, nplain = 0, damaged = 0;
    for (int vv = 0; vv < 2; vv++) {
        eng *e = tsdb_test_engine(db, vv ? vi : 0);
        part *ps[MAXP];
        size_t np = list_parts(e, ps, MAXP);
        for (size_t i = 0; i < np; i++) {
            if (ps[i]->ix.n == 0)
                continue;
            if (!vv && gx_series(ps[i], 0) == TSDB_SID_LOCAL(ids[0]) && ps[i]->partition == 1 && ps[i]->ix.n >= 4) {
                granule g;
                gx_load(ps[i], 2, GW_LOC, &g);
                uint8_t *cp = malloc(ps[i]->map_len);
                memcpy(cp, ps[i]->map, ps[i]->map_len);
                cp[g.off + g.ts_len + g.val_len / 2] ^= 0x10;
                CHECK(ec_test_attach_from(e, ps[i], cp, NULL) == 0);
                free(cp);
                damaged++;
                nec++;
            } else if (i % 2 == 0) {
                CHECK(ec_test_attach(e, ps[i], NULL) == 0);
                nec++;
            } else {
                nplain++;
            }
        }
    }
    CHECK(damaged == 1 && nec >= 6 && nplain >= 4);

    size_t save_b = multi_defer_bytes, save_r = multi_defer_rows;
    char log[800];
    snprintf(log, sizeof log, "%s/multi.log", base);
    int runs = 0, deferred[2][2] = {{0}};
    for (int pf = 0; pf < 2; pf++)
        for (int small = 0; small < 2; small++)
            for (int qi = 0; qi < 3; qi++) {
                int d0 = atomic_load(&multi_deferred);
                eccache_test_prefetch(t, pf ? ECCACHE_PF_CAP : 0);
                eccache_test_drop(t);
                multi_defer_bytes = small ? 4096 : save_b;
                multi_defer_rows = small ? 1000 : save_r;
                buf a = {0}, b = {0}, c1 = {0};
                int sa[MS], sb[MS], sc[MS];
                cap_begin(log);
                int ra = multi_run(db, &qs[qi], ids, MS, 4, &a, sa);
                eccache_test_drop(t);
                int rc1 = multi_run(db, &qs[qi], ids, MS, 1, &c1, sc);
                eccache_test_drop(t);
                int rb = multi_single(db, &qs[qi], ids, &b, sb);
                cap_end();
                CHECK(ra == 0 && rb == 0 && rc1 == 0);
                CHECK(a.n == b.n && memcmp(a.b, b.b, a.n) == 0);   /* one call equals one series at a time */
                CHECK(a.n == c1.n && memcmp(a.b, c1.b, a.n) == 0); /* at 4 threads and at 1 */
                CHECK(sa[0] == TSDB_ERR_CORRUPT && sb[0] == TSDB_ERR_CORRUPT && sc[0] == TSDB_ERR_CORRUPT);
                for (int i = 1; i < MS; i++)
                    CHECK(sa[i] == 0 && sb[i] == 0 && sc[i] == 0 && stb[i - 1] == 0);
                /* the other series as before the attach, from a cold cache */
                eccache_test_drop(t);
                buf o5 = {0};
                int s5[MS];
                CHECK(multi_run(db, &qs[qi], ids + 1, MS - 1, 4, &o5, s5) == 0);
                CHECK(o5.n == before[qi].n && memcmp(o5.b, before[qi].b, o5.n) == 0);
                deferred[pf][small] += atomic_load(&multi_deferred) - d0;
                free(o5.b);
                free(a.b);
                free(b.b);
                free(c1.b);
                runs++;
            }
    multi_defer_bytes = save_b;
    multi_defer_rows = save_r;
    CHECK(deferred[0][1] > 0 && deferred[1][1] > 0); /* the small budget deferred series, prefetch on and off */
    char *lt = slurp(log);
    CHECK(strstr(lt, "fail its checksum after a decode of whole cells") && strstr(lt, "granule 2 "));
    free(lt);
    eccache_counters k;
    eccache_get_counters(t, &k);
    CHECK(k.prefetched > 0 && k.pf_reads > 0);
    printf("test_seam: multi: %d .ec and %d plain parts in 2 volumes, %d runs (prefetch on and off, budget small and "
           "not, 4 threads and 1, one series at a time): the same answers, the damaged series CORRUPT; %d and %d series "
           "deferred under the small budget\n", nec, nplain, runs, deferred[0][1], deferred[1][1]);
    for (int qi = 0; qi < 3; qi++)
        free(before[qi].b);
    CHECK(tsdb_close(db) == 0);
}

/* Shared-slab partial eviction, ec_granule_read_at index hint/fallback, and 16-thread sharded hit+stream stress */
static void case_shard_slab(void)
{
    char dir[800];
    snprintf(dir, sizeof dir, "%s/slab", base);
    h x;
    CHECK(h_open(&x, dir, NULL) == 0);
    if (!x.db)
        return;
    uint32_t s;
    CHECK(eng_series(x.db, "sl", TSDB_FLOAT32, &s) == 0);
    enum { N = 200000 }; /* ~25 granules in one part so prefetch fills multi-granule shared slabs */
    int64_t *ts = malloc(N * sizeof *ts);
    float *v = malloc(N * sizeof *v);
    for (size_t i = 0; i < N; i++) {
        ts[i] = (int64_t)i * 400 + (int64_t)(xs() % 50);
        v[i] = (float)(10.0 + (double)(i % 4096) / 100.0);
    }
    CHECK(eng_insert_series(x.db, TSDB_FLOAT32, s, ts, v, N) == 0);
    CHECK(eng_flush(x.db) == 0);
    free(ts);
    free(v);
    part *ps[MAXP];
    size_t np = list_parts(x.db, ps, MAXP);
    part *p = NULL;
    for (size_t i = 0; i < np; i++)
        if (ps[i]->ix.n >= 16) {
            p = ps[i];
            break;
        }
    CHECK(p != NULL);
    if (!p) {
        h_close(&x);
        return;
    }
    buf want = {0};
    int rc = 0;
    raw_all(x.db, s, TSDB_FLOAT32, INT64_MIN, INT64_MAX, &want, &rc);
    CHECK(rc == 0 && want.n > 0);
    CHECK(ec_test_attach(x.db, p, NULL) == 0);

    /* 1: ec_granule_read_at with exact index, SIZE_MAX fallback, and mismatched index fallback */
    codec_ctx *cx = codec_new();
    int64_t *gts = malloc((p->grows + 64) * sizeof *gts);
    float *gv0 = malloc((p->grows + 64) * sizeof *gv0);
    float *gv1 = malloc((p->grows + 64) * sizeof *gv1);
    granule g0;
    gx_load(p, 0, GW_LOC, &g0);
    CHECK(ec_granule_read_at(cx, p, &g0, 0, TSDB_FLOAT32, gts, gv0, p->grows + 64, false) == 0);
    eccache_test_drop_entries(x.t);
    CHECK(ec_granule_read_at(cx, p, &g0, SIZE_MAX, TSDB_FLOAT32, gts, gv1, p->grows + 64, false) == 0);
    CHECK(memcmp(gv0, gv1, g0.count * sizeof *gv0) == 0);
    eccache_test_drop_entries(x.t);
    /* Wrong index hint (p->ix.n - 1) must safely fall back to gran_index(p, g->off) */
    CHECK(ec_granule_read_at(cx, p, &g0, p->ix.n - 1, TSDB_FLOAT32, gts, gv1, p->grows + 64, false) == 0);
    CHECK(memcmp(gv0, gv1, g0.count * sizeof *gv0) == 0);

    /* 2: Fill a shared slab via prefetch (granule 0, then 1 triggers window 2..5), pin middle slice (granule 3),
     * drop all other slices, then decode granule 3 from the still-alive slab and unpin it (ASan/LSan checks no UAF/leak) */
    eccache_test_drop(x.t);
    granule g1, g3;
    gx_load(p, 1, GW_LOC, &g1);
    gx_load(p, 3, GW_LOC, &g3);
    CHECK(ec_granule_read_at(cx, p, &g0, 0, TSDB_FLOAT32, gts, gv0, p->grows + 64, false) == 0);
    CHECK(ec_granule_read_at(cx, p, &g1, 1, TSDB_FLOAT32, gts, gv0, p->grows + 64, false) == 0);
    void *pin3 = eccache_test_pin(x.t, p->ec->rec.oid, g3.off);
    CHECK(pin3 != NULL);
    eccache_test_drop_entries(x.t); /* evicts granule 0, 1, 2, 4, 5 — only pinned slice 3 keeps the slab alive */
    eccache_counters k;
    eccache_get_counters(x.t, &k);
    CHECK(k.entries == 1);
    CHECK(ec_granule_read_at(cx, p, &g3, 3, TSDB_FLOAT32, gts, gv0, p->grows + 64, false) == 0);
    if (pin3)
        eccache_test_unpin(x.t, pin3);
    /* Uncontended re-hit of the sole surviving slice detaches it from the large shared slab (S-2) */
    CHECK(ec_granule_read_at(cx, p, &g3, 3, TSDB_FLOAT32, gts, gv1, p->grows + 64, false) == 0);
    CHECK(memcmp(gv0, gv1, g3.count * sizeof *gv0) == 0);
    eccache_get_counters(x.t, &k);
    CHECK(k.entries == 1);
    eccache_test_drop_entries(x.t); /* now detached standalone entry frees cleanly */
    eccache_get_counters(x.t, &k);
    CHECK(k.entries == 0 && k.bytes == 0 && k.pf_bytes == 0);

    /* 3: Small-budget unpin (s->cap < ce_cost(x)): evicts older entries on other shards before the just-used MRU
     * entry (S-1) while keeping total bytes within budget */
    eccache_test_prefetch(x.t, 0);
    eccache_test_drop(x.t);
    uint64_t max_cost = 0;
    for (uint32_t j = 0; j < 8; j++) {
        granule gj;
        gx_load(p, j, GW_LOC, &gj);
        uint64_t c = (uint64_t)gj.ts_len + gj.val_len + ECCACHE_ENTRY_OVERHEAD;
        if (c > max_cost)
            max_cost = c;
    }
    eccache_test_budget(x.t, max_cost * 4);
    for (uint32_t j = 0; j < 8; j++) {
        granule gj;
        gx_load(p, j, GW_LOC, &gj);
        CHECK(ec_granule_read_at(cx, p, &gj, j, TSDB_FLOAT32, gts, gv0, p->grows + 64, false) == 0);
        uint64_t gl = (uint64_t)gj.ts_len + gj.val_len;
        CHECK(eccache_resident(p, gj.off, gl) == gl); /* just-used MRU entry must not self-evict on unpin */
    }
    eccache_get_counters(x.t, &k);
    CHECK(k.bytes <= max_cost * 4 && k.evictions > 0);
    eccache_test_budget(x.t, 64ull << 20);
    eccache_test_prefetch(x.t, ECCACHE_PF_CAP);

    /* 4: 16 threads concurrently reading warm cache hits across all shards */
    CHECK(raw_same(x.db, s, TSDB_FLOAT32, INT64_MIN, INT64_MAX, &want, "slab warm prime"));
    eccache_counters kw0, kw1;
    eccache_get_counters(x.t, &kw0);
    pf_conc_arg args[16];
    pthread_t th[16];
    for (int i = 0; i < 16; i++) {
        args[i] = (pf_conc_arg){.db = x.db, .sid = s, .want = &want, .ok = false};
        CHECK(pthread_create(&th[i], NULL, pf_conc_fn, &args[i]) == 0);
    }
    for (int i = 0; i < 16; i++) {
        CHECK(pthread_join(th[i], NULL) == 0);
        CHECK(args[i].ok);
    }
    eccache_get_counters(x.t, &kw1);
    CHECK(kw1.hits > kw0.hits && kw1.misses == kw0.misses && kw1.corrupt == 0);
    printf("test_seam: shard_slab: index hint/fallback, partial slab eviction & 16-thread warm hits ok (%" PRIu64
           " hits)\n", kw1.hits - kw0.hits);

    free(gts);
    free(gv0);
    free(gv1);
    codec_free(cx);
    free(want.b);
    h_close(&x);
}

/* ---- P1.4: PF_STREAMS = 64 interleaved walks on 1 object & sharded obj_mu concurrent cold misses ---- */
struct cold_miss_arg {
    eng *db;
    uint32_t sid;
    const hsum *want;
    int first_day, n_days;
    bool ok;
};

static void *cold_miss_worker(void *arg)
{
    struct cold_miss_arg *a = arg;
    a->ok = true;
    for (int round = 0; round < 3; round++) {
        for (int i = 0; i < a->n_days; i++) {
            int d = a->first_day + i;
            hsum o = {0, 0, 4};
            if (eng_query_raw_ex(a->db, a->sid, d * DAY, (d + 1) * DAY, false, 0, hash_fn, &o) != 0 ||
                o.h != a->want[d].h || o.n != a->want[d].n) {
                a->ok = false;
                return NULL;
            }
        }
    }
    return NULL;
}

static void case_sharded_obj_and_pf64(void)
{
    /* Part 1: 40 interleaved sequential walks on a SINGLE .ec part (> old PF_STREAMS=16, <= new PF_STREAMS=64).
     * With PF_STREAMS=16, round-robin reading granule 0 of all 40 series then granule 1 of all 40 series evicts
     * every walk before step 2 and produces 0 prefetches; with PF_STREAMS=64, all 40 walks prefetch cleanly. */
    char dir[800];
    snprintf(dir, sizeof dir, "%s/pf64", base);
    char spec[8192];
    int sn = snprintf(spec, sizeof spec, "k=%d,m=%d,dirs=", K, M);
    for (int i = 0; i < NST; i++)
        sn += snprintf(spec + sn, sizeof spec - (size_t)sn, "%s%s", i ? ":" : "", stores[i]);
    snprintf(spec + sn, sizeof spec - (size_t)sn, ",cache_mb=64");
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    h x = {0};
    int orc = tier_open(dir, NULL, &x.t);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    CHECK(orc == 0 && x.t != NULL);
    if (!x.t)
        return;
    ecsettle_tier_quiesce(x.t);
    tsdb_options opt;
    tsdb_options_init(&opt);
    opt.merge_threads = 0;
    opt.create_volumes = 0;
    opt.partition_classes = 0;
    opt.obsolete_part_lifetime_s = 3600;
    opt.granule_rows = 512;
    tier_want(x.t, 0);
    orc = eng_open(dir, &opt, &x.db);
    tier_want(NULL, 0);
    CHECK(orc == 0 && x.db != NULL);
    if (!x.db) {
        tier_put(x.t);
        return;
    }

    enum { NSTR = 40, GRANS_PER_SER = 8 };
    uint32_t sids[NSTR];
    const uint32_t rows_per_g = opt.granule_rows;
    const size_t n_rows = (size_t)GRANS_PER_SER * rows_per_g;
    int64_t *ts = malloc(n_rows * sizeof *ts);
    float *vals = malloc(n_rows * sizeof *vals);
    CHECK(ts && vals);
    for (int s = 0; s < NSTR; s++) {
        char name[32];
        snprintf(name, sizeof name, "pf64_%02d", s);
        CHECK(eng_series(x.db, name, TSDB_FLOAT32, &sids[s]) == 0);
        for (size_t i = 0; i < n_rows; i++) {
            ts[i] = (int64_t)i * 1000;
            vals[i] = (float)(s * 100000 + (int)i);
        }
        CHECK(eng_insert_series(x.db, TSDB_FLOAT32, sids[s], ts, vals, n_rows) == 0);
    }
    CHECK(eng_flush(x.db) == 0);
    free(ts);
    free(vals);

    part *ps[MAXP];
    size_t np = list_parts(x.db, ps, MAXP);
    CHECK(np == 1);
    part *p = ps[0];
    CHECK(ec_test_attach(x.db, p, NULL) == 0);

    /* Find first granule index for each of the 40 series in this single .ec part. */
    uint32_t first_gi[NSTR], count_gi[NSTR];
    memset(first_gi, 0, sizeof first_gi);
    memset(count_gi, 0, sizeof count_gi);
    for (uint32_t gi = 0; gi < p->ix.n; gi++) {
        uint32_t sid = gx_series(p, gi);
        for (int s = 0; s < NSTR; s++) {
            if (sids[s] == sid) {
                if (count_gi[s] == 0)
                    first_gi[s] = gi;
                count_gi[s]++;
                break;
            }
        }
    }
    for (int s = 0; s < NSTR; s++)
        CHECK(count_gi[s] >= GRANS_PER_SER);

    eccache_test_budget(x.t, 128ull << 20);
    eccache_test_drop(x.t);
    eccache_counters k0, k1;
    eccache_get_counters(x.t, &k0);

    codec_ctx *cx = codec_new();
    int64_t *gts = malloc((p->grows + 64) * sizeof *gts);
    float *gv = malloc((p->grows + 64) * sizeof *gv);
    CHECK(cx && gts && gv);
    /* Interleave round-robin across all 40 series: step 0 for all 40, then step 1 for all 40 (triggers 4-granule
     * prefetch window on every single stream if PF_STREAMS >= 40!), then remaining steps. */
    for (uint32_t step = 0; step < GRANS_PER_SER; step++) {
        for (int s = 0; s < NSTR; s++) {
            uint32_t gi = first_gi[s] + step;
            granule g;
            gx_load(p, gi, GW_LOC, &g);
            CHECK(ec_granule_read_at(cx, p, &g, gi, TSDB_FLOAT32, gts, gv, p->grows + 64, false) == 0);
        }
    }
    eccache_get_counters(x.t, &k1);
    uint64_t pf_reads = k1.pf_reads - k0.pf_reads;
    uint64_t prefetched = k1.prefetched - k0.prefetched;
    uint64_t reads = k1.reads - k0.reads;
    CHECK(pf_reads >= NSTR);
    CHECK(prefetched >= (uint64_t)NSTR * 4);
    CHECK(reads < (uint64_t)NSTR * GRANS_PER_SER / 2);
    printf("test_seam: pf64: %d interleaved walks on 1 object -> %" PRIu64 " pf_reads, %" PRIu64
           " prefetched, %" PRIu64 "/%d range reads\n",
           NSTR, pf_reads, prefetched, reads, NSTR * GRANS_PER_SER);

    free(gts);
    free(gv);
    codec_free(cx);
    h_close(&x);

    /* Part 2: Concurrent cold misses across 48 distinct objects (sharded obj_mu across 64 stripes). */
    snprintf(dir, sizeof dir, "%s/objshard", base);
    CHECK(h_open(&x, dir, NULL) == 0);
    if (!x.db)
        return;
    uint32_t sid;
    CHECK(eng_series(x.db, "cold", TSDB_FLOAT32, &sid) == 0);
    enum { NOBJS = 48, PER = 200, NTH = 16 };
    int64_t cts[PER];
    float cv[PER];
    for (int d = 0; d < NOBJS; d++) {
        for (int i = 0; i < PER; i++) {
            cts[i] = d * DAY + i * 60000;
            cv[i] = (float)(d * 1000 + i);
        }
        CHECK(eng_insert_series(x.db, TSDB_FLOAT32, sid, cts, cv, PER) == 0);
    }
    CHECK(eng_flush(x.db) == 0);
    hsum want[NOBJS];
    for (int d = 0; d < NOBJS; d++) {
        want[d] = (hsum){0, 0, 4};
        CHECK(eng_query_raw_ex(x.db, sid, d * DAY, (d + 1) * DAY, false, 0, hash_fn, &want[d]) == 0);
    }
    np = list_parts(x.db, ps, MAXP);
    CHECK(np == NOBJS);
    for (size_t i = 0; i < np; i++)
        CHECK(ec_test_attach(x.db, ps[i], NULL) == 0);

    eccache_test_budget(x.t, 0); /* force every read through obj_get / obj_put */
    eccache_test_drop(x.t);
    pthread_t th[NTH];
    struct cold_miss_arg args[NTH];
    for (int t = 0; t < NTH; t++) {
        args[t] = (struct cold_miss_arg){
            .db = x.db,
            .sid = sid,
            .want = want,
            .first_day = t * (NOBJS / NTH),
            .n_days = NOBJS / NTH,
            .ok = false,
        };
        CHECK(pthread_create(&th[t], NULL, cold_miss_worker, &args[t]) == 0);
    }
    /* Interleave reopen_vol while 16 threads miss concurrently across all 48 objects. */
    for (int r = 0; r < 5; r++) {
        eccache_reopen_vol(x.t, x.db->tier_vol);
        struct timespec sl = {0, 1000000L};
        nanosleep(&sl, NULL);
    }
    for (int t = 0; t < NTH; t++) {
        CHECK(pthread_join(th[t], NULL) == 0);
        CHECK(args[t].ok);
    }
    eccache_counters kc;
    eccache_get_counters(x.t, &kc);
    CHECK(kc.corrupt == 0 && kc.obj_opens >= NOBJS && kc.obj_closes + kc.objs_open == kc.obj_opens);
    printf("test_seam: obj_shards: %d threads x %d distinct cold objects + reopen_vol -> %" PRIu64 " opens, %" PRIu64
           " closes\n",
           NTH, NOBJS, kc.obj_opens, kc.obj_closes);
    h_close(&x);
}

static void run(void)
{
    snprintf(base, sizeof base, "%s/test_seam_%d", scratch, (int)getpid());
    rm_rf(base);
    CHECK(mkdir(base, 0755) == 0);
    snprintf(dbdir, sizeof dbdir, "%s/db", base);
    for (int i = 0; i < NST; i++) {
        snprintf(stores[i], sizeof stores[i], "%s/st%d", base, i);
        CHECK(mkdir(stores[i], 0755) == 0);
        uint8_t id[16];
        CHECK(chunk_store_init(stores[i], NULL, id) == 0);
    }
    h x;
    CHECK(h_open(&x, dbdir, NULL) == 0);
    if (!x.db)
        return;
    fill_db(x.db);
    case_equal(&x);
    case_busguard(&x);
    if (!x.db)
        return;
    case_threads(&x, 0);
    case_threads(&x, 8);
    case_down(&x); /* before the damage: two stores away and two damaged positions would be more than m */
    if (x.db)
        case_heal(&x);
    if (x.db)
        case_forget(&x);
    if (x.db)
        case_stall_detach(&x);
    if (x.db)
        case_damage(&x);
    if (x.db)
        case_lost(&x);
    h_close(&x);
    case_fds();
    case_bad();
    case_prefetch();
    case_multi();
    case_shard_slab();
    case_sharded_obj_and_pf64();
    free_objs();
    free(ref.b);
    if (!failures)
        rm_rf(base);
}
#endif

int main(int argc, char **argv)
{
    /* the objects here are attached in memory, named by no .ec file: a reopen's sweep (R7 D6) would delete them */
    atomic_store(&ecgc_test_nosweep, true);
    int a = 1;
    if (a < argc && !strcmp(argv[a], "--mutant")) {
        const char *m = a + 1 < argc ? argv[a + 1] : "";
        if (!strcmp(m, "seamnoverify"))
            eccache_mutant = ECC_MUT_NOVERIFY;
        else if (!strcmp(m, "seamnoretry"))
            eccache_mutant = ECC_MUT_NORETRY;
        else if (!strcmp(m, "cachekeyoff"))
            eccache_mutant = ECC_MUT_KEYOFF;
        else if (!strcmp(m, "seamnorecheck"))
            eccache_mutant = ECC_MUT_NORECHECK;
        else if (!strcmp(m, "seamretryerr"))
            eccache_mutant = ECC_MUT_RETRYERR;
        else if (!strcmp(m, "seamkeepstale"))
            eccache_mutant = ECC_MUT_KEEPSTALE;
        else if (!strcmp(m, "forgetnoop"))
            eccache_mutant = ECC_MUT_FORGETNOOP;
        else if (!strcmp(m, "prefetchnocheck"))
            eccache_mutant = ECC_MUT_PFNOCHECK;
        else if (!strcmp(m, "prefetchevictpinned"))
            eccache_mutant = ECC_MUT_PFEVICTPINNED;
        else if (!strcmp(m, "prefetchnodouble"))
            eccache_mutant = ECC_MUT_PFNODOUBLE;
        else if (!strcmp(m, "prefetchdupkey"))
            eccache_mutant = ECC_MUT_PFDUPKEY;
        else if (!strcmp(m, "prefetchforgetlive"))
            eccache_mutant = ECC_MUT_PFFORGETLIVE;
        else if (!strcmp(m, "prefetchnofallback"))
            eccache_mutant = ECC_MUT_PFNOFALLBACK;
        else {
            fprintf(stderr, "usage: test_seam [--mutant seamnoverify|seamnoretry|cachekeyoff|seamnorecheck|"
                            "seamretryerr|seamkeepstale|forgetnoop|prefetchnocheck|prefetchevictpinned|prefetchnodouble|"
                            "prefetchdupkey|prefetchforgetlive|prefetchnofallback] [SCRATCH]\n");
            return 2;
        }
        a += 2;
    }
    snprintf(scratch, sizeof scratch, "%s", a < argc ? argv[a] : "/tmp");
#ifndef TSDB_EC
    printf("test_seam: skipped: no TSDB_EC in this build\n");
    return 0;
#else
    run();
    if (failures) {
        fprintf(stderr, "test_seam: %d failures\n", failures);
        return 1;
    }
    printf("test_seam: ok\n");
    return 0;
#endif
}
