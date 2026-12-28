/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * A leader's settle of a cluster ec volume (src/eccold.c, r8g-cut; design-cluster-data.md 2.3 steps 3-5, the R8
 * plan's D4, D18, D21, D22). The engine is a leader (a jr_ops of the test's own, as tests/test_replica.c's transport,
 * without a replica: its COMMIT and COLD markers commit as the bytes are handed over, or when the test moves the commit
 * point with `manual`) on a directory whose META says requires=cluster,ec, with a tier of three directory stores whose
 * cold ops the test wraps: it can say a position is DOWN and set the stripe version.
 *
 * Cases: the cut (L <= Z, F, the marker at its position, the .ec records' ppos = Z and stripe version, rows unchanged,
 * a reopen); the rotate (rows of P in the memtable go to a Y part, rows of another day to a part of their own); the
 * gate (a small write of a series not in the settled parts into P's day waits for the settle, one into another day
 * does not); the wait (Z only once the commit point passed L); a position DOWN before the gate (no fence: a small
 * write into P does not wait for it; the objects go to r7-gc) and at the re-check after it; the TTL pass skips a key
 * with a settling part; a deposed leader in the wait is INDETERMINATE and fails nothing; large inserts, replaces,
 * deletes and small writes during a settle all stay visible; the policy's cluster branch (whole keys after the grace,
 * never level 0, never a key about to expire, never on a diverged engine); a salvage below min_isr (answered only once the
 * ISR is back, or INDETERMINATE).
 *
 * swappower: crashfs power loss at every step of a settle, a drop of its .ec part and an open that compacts PPOS: the
 * leader reopens with a PPOS record for every listed part, the .ec included (src/ppos.h; the swap's records, written
 * by ecapply_swap_pre before its intent).
 *
 * Planted bugs (--mutant NAME, eccold.h): cutnogate cutnowait ttlsettling cutnorotate fencekeyonly stripewaitfenced
 * noadmitprobe (down);
 * ppos.h's pposswapnone (the swap records nothing for its .ec parts) and pposswapafter (only after its renames: only
 * a power loss sees it); jrbarge (eng_test_mutant: jr_serial a plain mutex again, ticket); salvageanswer (salvage); the
 * Makefile requires each to fail this test. An alarm ends a hung run with status 3 (a hang must not survive).
 */
#define _GNU_SOURCE
#include "internal.h"
#include "cvol.h"
#include "chunk.h"
#include "coldops.h"
#include "tier.h"
#include "settle.h"
#include "ecpart.h"
#include "ecskip.h"
#include "ecgc.h"
#include "eccold.h"
#include "ecsalvage.h"
#include "bkrenc.h"
#include "feed.h"
#include "marker.h"
#include "ecswap.h"
#include "replica.h"
#include "ppos.h"

#include <dirent.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <sys/wait.h>

static int failures __attribute__((unused));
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
    printf("test_eccold: skipped (built without TSDB_EC)\n");
    return 0;
}
#else

#define DAY_MS 86400000LL
#define T0 1700000000000LL
#define DAY0 ((T0 / DAY_MS) * DAY_MS)
#define KEY (DAY0 / DAY_MS)                 /* partition_classes 0: the key is the day */
#define CLK (DAY0 + 10 * DAY_MS)            /* the engine's clock: P ended 9 days ago */
#define GRACE_S (30 * 86400LL)              /* the settle thread never picks a key by itself */
#define QMAX 8192

static char S[PATH_MAX / 4];
static const char *mutant = "none";

static int64_t clock_fn(void *arg)
{
    (void)arg;
    return CLK;
}

static int64_t now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (int64_t)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static void msleep(int ms) { usleep((useconds_t)ms * 1000); }

/* ------------------------------------------------------------ the cold ops: the directory ops, DOWN and a stripe */

static _Atomic bool DOWN;          /* all_up says no */
static _Atomic uint64_t SV = 7;    /* the copy's stripe version */
static cold_ops WRAP;

static bool w_all_up(void *c) { return !atomic_load(&DOWN) && coldops_dir.all_up(c); }
static uint64_t w_sv(void *c)
{
    (void)c;
    return atomic_load(&SV);
}
static int w_make(void *arg, tier *t, uint32_t volume, const uint8_t vuuid[16], void **ctx)
{
    (void)arg;
    return coldops_dir_make(NULL, t, volume, vuuid, ctx);
}

/* ------------------------------------------------------------ the leader's transport (no replica) */

typedef struct xport {
    union { _Atomic bool manual; uint64_t manual_word_; }; /* only the test moves the commit point */
    union { _Atomic bool held; uint64_t held_word_; };     /* only the test moves the answer point */
    pthread_mutex_t mu;
    uint64_t adm_fno[1024];
    uint32_t adm_span[1024];
    size_t nadm;
    uint8_t *cold; /* the payload of the last COLD marker written, and its position */
    size_t ncold;
    uint64_t cold_fno;
} xport;

static int xp_ship(void *ctx, eng *db, const char *name, const char *mname, uint64_t size)
{
    (void)ctx, (void)mname;
    struct stat st;
    return fstatat(db->dirfd, name, &st, 0) == 0 && (uint64_t)st.st_size == size ? 0 : TSDB_ERR_IO;
}
static int xp_wait(void *ctx, eng *db, uint64_t last) { return (void)ctx, (void)db, (void)last, 0; }
static void xp_seg_done(void *ctx, eng *db, uint64_t seq) { (void)ctx, (void)db, (void)seq; }
/* the driver would refuse a marker (the ISR below min_isr, say): its admit and its probe answer UNAVAILABLE */
static _Atomic bool REFUSE;
static int xp_admit_probe(void *ctx, eng *db)
{
    (void)ctx, (void)db;
    return atomic_load(&REFUSE) ? TSDB_ERR_UNAVAILABLE : 0;
}
static int xp_admit(void *ctx, eng *db, uint64_t fno, uint32_t span)
{
    xport *x = ctx;
    (void)db;
    if (eng_admit_marker && atomic_load(&REFUSE))
        return TSDB_ERR_UNAVAILABLE;
    pthread_mutex_lock(&x->mu);
    if (x->nadm < 1024)
        x->adm_fno[x->nadm] = fno, x->adm_span[x->nadm++] = span;
    pthread_mutex_unlock(&x->mu);
    return 0;
}
static void xp_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                     uint64_t last)
{
    (void)first;
    xport *x = ctx;
    for (size_t at = 0; at < len;) { /* the records written: keep the COLD marker's bytes for check_marker */
        wal_rec wr;
        size_t sz = wal_record((const uint8_t *)buf + at, len - at, seq, off + at, &wr);
        if (sz == 0)
            break;
        if (wr.kind == WAL_KIND_MARKER && wr.mtype == MK_COLD) {
            uint8_t *c = malloc(wr.n);
            if (c)
                memcpy(c, wr.payload, wr.n);
            pthread_mutex_lock(&x->mu);
            free(x->cold);
            x->cold = c, x->ncold = wr.n, x->cold_fno = wr.fno;
            pthread_mutex_unlock(&x->mu);
        }
        at += sz;
    }
    if (atomic_load(&x->held)) /* the ISR is below min_isr: committed, not yet to be answered */
        eng_leader_commit_held(db, last);
    else if (!atomic_load(&x->manual))
        eng_leader_commit(db, last);
}
static void xp_synced(void *ctx, eng *db, uint64_t last) { (void)ctx, (void)db, (void)last; }

static uint64_t ld_last(eng *db)
{
    pthread_mutex_lock(&db->buf_lock);
    uint64_t v = db->fno_next - 1;
    pthread_mutex_unlock(&db->buf_lock);
    return v;
}

/* whether the marker at pos was admitted as one record of span 1 */
static bool admitted_marker(xport *x, uint64_t pos)
{
    bool ok = false;
    pthread_mutex_lock(&x->mu);
    for (size_t i = 0; i < x->nadm; i++)
        ok |= x->adm_fno[i] == pos && x->adm_span[i] == 1;
    pthread_mutex_unlock(&x->mu);
    return ok;
}

/* ------------------------------------------------------------ a leader with a tier */

typedef struct lt {
    char root[PATH_MAX / 2], dir[PATH_MAX], st[3][PATH_MAX];
    tier *t;
    eng *db;
    xport x;
    struct jr_ops ops;
    tier_settings set;
    uint32_t s[8]; /* series s0 .. s7, local ids 0 .. 7: each in its own fence bucket */
} lt;

/* the paths, the tier's spec and settings of the leader in root (fresh, and a child that reopens it) */
static void lt_paths(lt *L, const char *root)
{
    memset(L, 0, sizeof *L);
    snprintf(L->root, sizeof L->root, "%s", root);
    snprintf(L->dir, sizeof L->dir, "%s/db", L->root);
    for (int i = 0; i < 3; i++)
        snprintf(L->st[i], sizeof L->st[i], "%s/st%d", L->root, i);
    char spec[4 * PATH_MAX];
    snprintf(spec, sizeof spec, "k=2,m=1,dirs=%s:%s:%s,grace_s=%lld", L->st[0], L->st[1], L->st[2],
             (long long)GRACE_S);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    pthread_mutex_init(&L->x.mu, NULL);
    L->set = (tier_settings){.k = 2, .m = 1, .grace_s = GRACE_S, .keep_s = 3600, .coarse_s = 86400, .cache_mb = 16,
                             .force_s = 3600, .wait_max_s = 1};
}

static void fresh(const char *what, lt *L)
{
    static int seq;
    char root[PATH_MAX / 2];
    snprintf(root, sizeof root, "%s/eccold-%d-%s-%d", S, (int)getpid(), what, seq++);
    lt_paths(L, root);
    char cmd[PATH_MAX];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", L->root);
    CHECK(system(cmd) == 0);
    CHECK(mkdir(L->root, 0755) == 0);
    CHECK(mkdir(L->dir, 0755) == 0);
    for (int i = 0; i < 3; i++)
        CHECK(mkdir(L->st[i], 0755) == 0);
}

static void opts(tsdb_options *o)
{
    tsdb_options_init(o);
    o->merge_threads = 0;
    o->partition_classes = 0;
    o->create_volumes = 0;
    o->wal_sync_ms = 0;
    o->wal_max_batch_rows = 16; /* more rows than this go straight to parts: a COMMIT marker */
    o->clock_ms = clock_fn;
    o->obsolete_part_lifetime_s = 0;
}

/* first: a plain open makes the volume, then META says requires=cluster,replica,ec (a replicated cluster ec volume) */
static void make_cluster(lt *L)
{
    tsdb_options o;
    opts(&o);
    eng *db = NULL;
    CHECK(eng_open(L->dir, &o, &db) == 0);
    if (db) {
        for (int i = 0; i < 8; i++) {
            char nm[16];
            snprintf(nm, sizeof nm, "s%d", i);
            CHECK(eng_series_ex(db, nm, TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &L->s[i]) == 0 &&
                  L->s[i] == (uint32_t)i);
        }
        CHECK(eng_close(db) == 0);
    }
    int fd = open(L->dir, O_RDONLY | O_DIRECTORY);
    CHECK(fd >= 0 && meta_require(fd, true, META_REQ_CLUSTER | META_REQ_REPLICA | META_REQ_EC) == 0);
    if (fd >= 0)
        close(fd);
    { /* a cluster volume's META names its metadata uuid (cvolfs writes volume_uuid=): a tier takes the
       * volume's vuuid from it (r8f) */
        char mp[PATH_MAX + 16];
        FILE *mf = snprintf(mp, sizeof mp, "%s/META", L->dir) < (int)sizeof mp ? fopen(mp, "a") : NULL;
        if (!mf || fputs("volume_uuid=5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a\n", mf) < 0 || fclose(mf) != 0)
            exit(2);
    }
}

static int lopen(lt *L)
{
    tsdb_options o;
    opts(&o);
    int rc = tier_open(L->dir, &o, &L->t);
    if (rc)
        return rc;
    tier_attach a = {.ops = &WRAP, .make = w_make, .settings = &L->set};
    tier_want_attach(L->t, 0, &a);
    rc = eng_open(L->dir, &o, &L->db);
    tier_want(NULL, 0);
    if (rc) {
        tier_put(L->t);
        L->t = NULL;
        L->db = NULL;
        return rc;
    }
    L->ops = (struct jr_ops){.ctx = &L->x, .ship = xp_ship, .wait = xp_wait, .seg_done = xp_seg_done,
                             .admit = xp_admit, .admit_probe = xp_admit_probe, .bytes = xp_bytes,
                             .synced = xp_synced};
    rc = eng_leader_attach(L->db, &L->ops);
    if (rc == 0) /* the replicas hold what an earlier open wrote: the commit point at the log's end */
        eng_leader_commit(L->db, ld_last(L->db));
    return rc;
}

static void lclose(lt *L)
{
    free(L->x.cold);
    L->x.cold = NULL;
    if (L->db)
        eng_close(L->db); /* a deposed leader's close may say so: what the case checks it checked before */
    if (L->t)
        tier_put(L->t);
    L->db = NULL;
    L->t = NULL;
    char cmd[PATH_MAX];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", L->root);
    if (failures == 0 && system(cmd) != 0)
        CHECK(0);
}

static bool start(const char *what, lt *L)
{
    fresh(what, L);
    make_cluster(L);
    int rc = lopen(L);
    CHECK(rc == 0);
    if (rc)
        fprintf(stderr, "%s: the leader did not open (%d)\n", what, rc);
    return rc == 0;
}

/* n rows of series s from DAY0 + day*DAY_MS + t0 s, value base + i (n > 16: straight to parts) */
static int rows(eng *db, uint32_t s, int day, int t0, int n, float base)
{
    int64_t *ts = malloc((size_t)n * sizeof *ts);
    float *v = malloc((size_t)n * sizeof *v);
    for (int i = 0; i < n; i++) {
        ts[i] = DAY0 + day * DAY_MS + 1000LL * (t0 + i);
        v[i] = base + (float)i;
    }
    int rc = eng_insert_series(db, TSDB_FLOAT32, s, ts, v, (size_t)n);
    free(ts);
    free(v);
    return rc;
}

typedef struct qctx {
    int64_t ts[QMAX];
    float v[QMAX];
    size_t n;
} qctx;
static int qfn(void *c, const int64_t *ts, const void *vals, size_t n)
{
    qctx *q = c;
    const float *sl = vals;
    for (size_t i = 0; i < n && q->n < QMAX; i++, q->n++)
        q->ts[q->n] = ts[i], q->v[q->n] = sl[i];
    return 0;
}
static qctx *query(eng *db, uint32_t s, int day)
{
    qctx *q = calloc(1, sizeof *q);
    if (eng_query_raw_ex(db, s, DAY0 + day * DAY_MS, DAY0 + (day + 1) * DAY_MS - 1, false, 0, qfn, q) != 0)
        q->n = SIZE_MAX;
    return q;
}
/* series s on day `day` holds exactly n rows from t0 s, value base + i */
static bool holds(eng *db, uint32_t s, int day, int t0, int n, float base)
{
    qctx *q = query(db, s, day);
    bool ok = q->n == (size_t)n;
    for (int i = 0; ok && i < n; i++)
        ok = q->ts[i] == DAY0 + day * DAY_MS + 1000LL * (t0 + i) && q->v[i] == base + (float)i;
    if (!ok)
        fprintf(stderr, "series %u day %d: %zu rows, wanted %d from %d s at %g\n", s, day, q->n, n, t0, base);
    free(q);
    return ok;
}

/* I: a level-1 part of s0 in P (insert-written parts are never settled in a cluster, D18: optimize rewrites it) */
static void make_i(lt *L)
{
    CHECK(rows(L->db, L->s[0], 0, 0, 500, 1.0f) == 0);
    CHECK(eng_optimize(L->db) == 0);
}

static size_t parts_of(eng *db, int64_t key, part **out, size_t cap, bool ec)
{
    size_t n = 0;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        part *p = db->parts[i];
        if (p->partition == key && part_is_ec(p) == ec && n < cap) {
            part_ref(p);
            out[n++] = p;
        }
    }
    pthread_mutex_unlock(&db->lock);
    return n;
}
static void unref_all(part **p, size_t n)
{
    for (size_t i = 0; i < n; i++)
        part_unref(p[i]);
}

static int settle_key(eng *db, int64_t key)
{
    part *sel[64];
    size_t n = parts_of(db, key, sel, 64, false);
    int rc = eng_settle(db, key, sel, n, NULL);
    unref_all(sel, n);
    return rc;
}

static int chunks(const lt *L)
{
    int n = 0;
    for (int i = 0; i < 3; i++) {
        char p[PATH_MAX + 32];
        snprintf(p, sizeof p, "%s/s0", L->st[i]);
        DIR *dd = opendir(p);
        struct dirent *de;
        while (dd && (de = readdir(dd)) != NULL)
            n += de->d_name[0] != '.' && strcmp(de->d_name, "EPOCH") && strncmp(de->d_name, "tmp_", 4);
        if (dd)
            closedir(dd);
    }
    return n;
}
static bool chunks_go(lt *L, int want)
{
    for (int i = 0; i < 200; i++) {
        graveyard_purge(L->db, false);
        ecgc_tier_work(L->db->tier);
        if (chunks(L) == want)
            return true;
        msleep(50);
    }
    fprintf(stderr, "chunk files: %d, wanted %d\n", chunks(L), want);
    return false;
}

static int fsum(eng *db, const char *name, uint64_t *size, uint64_t *sum)
{
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) {
        if (fd >= 0)
            close(fd);
        return -1;
    }
    uint8_t *b = malloc((size_t)st.st_size + 1);
    ssize_t k = b ? pread(fd, b, (size_t)st.st_size, 0) : -1;
    close(fd);
    if (k != st.st_size) {
        free(b);
        return -1;
    }
    *size = (uint64_t)st.st_size;
    *sum = xxh64(b, (size_t)st.st_size, 0);
    free(b);
    return 0;
}

/* The COLD marker as written to the log (the bytes the replicas get), decoded and compared with the leader: Z, F, the
 * stripe version, the key, each object's oid and record (the listed .ec part's, encoded), and each file's name, kind,
 * size, xxh64 and header check against the .ec and Y files on disk. whole: nothing was written into the key since,
 * so the .ec parts and Y are every part of the key (what a replica that installs the files lists). */
static void check_marker(lt *L, const eccold_cut *c, bool whole)
{
    pthread_mutex_lock(&L->x.mu);
    uint8_t *buf = L->x.cold;
    size_t len = L->x.ncold;
    uint64_t fno = L->x.cold_fno;
    L->x.cold = NULL;
    pthread_mutex_unlock(&L->x.mu);
    mk m;
    memset(&m, 0, sizeof m);
    CHECK(buf && fno == c->pos && mk_decode(buf, len, &m) == 0 && m.type == MK_COLD);
    if (!buf || m.type != MK_COLD) {
        free(buf);
        return;
    }
    CHECK(m.u.cold.z == c->z && m.u.cold.flush_through == c->f && m.u.cold.stripe_version == c->stripe_version);
    CHECK(m.u.cold.key == c->key && m.u.cold.nobjs == c->nobjs && m.u.cold.nfiles == c->nobjs + c->ny);
    part *ec[8], **rest = calloc(4096, sizeof *rest);
    size_t ne = parts_of(L->db, c->key, ec, 8, true), nr = rest ? parts_of(L->db, c->key, rest, 4096, false) : 0;
    CHECK(ne == c->nobjs);
    size_t pos = 0, k = 0;
    mk_cold_obj o;
    while (mk_cold_obj_next(&m.u.cold, &pos, &o)) {
        bool found = false;
        for (size_t i = 0; i < ne; i++) {
            struct ecpart *e = atomic_load(&ec[i]->ec);
            if (memcmp(o.oid, e->rec.oid, MK_OID) != 0)
                continue;
            found = true;
            CHECK(e->rec.ppos == c->z);
            size_t rl = ec_record_size(&e->rec);
            uint8_t *rb = malloc(rl);
            CHECK(rb && ec_record_encode_as(&e->rec, rb, rl, true) == 0 && o.rec_len == rl && !memcmp(o.rec, rb, rl));
            free(rb);
        }
        CHECK(found);
        k++;
    }
    CHECK(k == c->nobjs);
    mk_file f;
    size_t nec = 0, ny = 0;
    pos = 0;
    while (mk_cold_file_next(&m.u.cold, &pos, &f)) {
        char nm[128];
        snprintf(nm, sizeof nm, "%.*s", (int)f.name_len, f.name);
        uint64_t sz = 0, sum = 0;
        CHECK(fsum(L->db, nm, &sz, &sum) == 0 && sz == f.size && sum == f.xxh64);
        part **in = f.kind == MK_FILE_EC ? ec : rest;
        size_t nin = f.kind == MK_FILE_EC ? ne : nr;
        bool hit = false;
        for (size_t i = 0; i < nin; i++)
            if (!strcmp(in[i]->name, nm)) {
                hit = true;
                CHECK(f.header_check == in[i]->index_hash);
            }
        CHECK(hit && (f.kind == MK_FILE_EC || f.kind == MK_FILE_Y));
        nec += f.kind == MK_FILE_EC;
        ny += f.kind == MK_FILE_Y;
    }
    CHECK(nec == c->nobjs && ny == c->ny);
    if (whole)
        CHECK(nr == c->ny);
    unref_all(ec, ne);
    unref_all(rest, nr);
    free(rest);
    free(buf);
}

/* ------------------------------------------------------------ a writer on its own thread */

typedef struct wr {
    pthread_t th;
    eng *db;
    uint32_t s;
    int day, t0, n;
    float base;
    int rc;
    int64_t t_start, t_end;
    _Atomic bool done;
} wr;
static void *wr_run(void *a)
{
    wr *w = a;
    w->t_start = now_ms();
    w->rc = rows(w->db, w->s, w->day, w->t0, w->n, w->base);
    w->t_end = now_ms();
    atomic_store(&w->done, true);
    return NULL;
}
static void wr_start(wr *w, eng *db, uint32_t s, int day, int t0, int n, float base)
{
    *w = (wr){.db = db, .s = s, .day = day, .t0 = t0, .n = n, .base = base};
    atomic_init(&w->done, false);
    pthread_create(&w->th, NULL, wr_run, w);
}
static bool wr_done_within(wr *w, int ms)
{
    for (int i = 0; i < ms / 5 && !atomic_load(&w->done); i++)
        msleep(5);
    return atomic_load(&w->done);
}

/* the settle on its own thread */
typedef struct st {
    pthread_t th;
    eng *db;
    int64_t key;
    int rc;
    union { _Atomic bool done; uint64_t done_word_; };
} st;
static void *st_run(void *a)
{
    st *s = a;
    s->rc = settle_key(s->db, s->key);
    atomic_store(&s->done, true);
    return NULL;
}
static void st_start(st *s, eng *db, int64_t key)
{
    *s = (st){.db = db, .key = key};
    atomic_init(&s->done, false);
    pthread_create(&s->th, NULL, st_run, s);
}

/* the case's hook (eccold_test_hook) */
static void (*_Atomic CASE_HOOK)(eng *db, int step);
static void hook(eng *db, int step)
{
    void (*h)(eng *, int) = atomic_load(&CASE_HOOK);
    if (h)
        h(db, step);
}

/* ------------------------------------------------------------ the cases */

/* the cut: L <= Z, F the flushed segment, the marker admitted at its position, the .ec record's ppos Z and stripe
 * version, the rows unchanged, and the same after a reopen */
static void test_cut(void)
{
    lt L;
    if (!start("cut", &L))
        return;
    make_i(&L);
    atomic_store(&SV, 7);
    CHECK(settle_key(L.db, KEY) == 0);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.gated && c.key == KEY && c.nobjs == 1 && c.ny == 0 && !c.flushed);
    CHECK(c.l > 0 && c.z >= c.l && c.pos > c.z && c.stripe_version == 7);
    pthread_mutex_lock(&L.db->lock);
    uint64_t wf = L.db->wal_flushed;
    pthread_mutex_unlock(&L.db->lock);
    CHECK(c.f == wf);
    CHECK(admitted_marker(&L.x, c.pos));
    CHECK(atomic_load(&L.db->lead_commit) >= c.pos);
    part *ec[4];
    size_t n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 1);
    if (n == 1) {
        struct ecpart *e = atomic_load(&ec[0]->ec);
        CHECK(e->rec.ppos == c.z && e->rec.stripe_version == 7);
    }
    unref_all(ec, n);
    part *rest[4];
    size_t nr = parts_of(L.db, KEY, rest, 4, false);
    CHECK(nr == 0);
    unref_all(rest, nr);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    CHECK(eng_check(L.db) == 0);
    /* a reopen lists the .ec part and answers the same */
    CHECK(eng_close(L.db) == 0);
    tier_put(L.t);
    L.db = NULL;
    L.t = NULL;
    int rc = lopen(&L);
    CHECK(rc == 0);
    if (rc) { /* nothing below may run on a leader that did not open */
        fprintf(stderr, "cut: the leader did not reopen after the settle (%d)\n", rc);
        lclose(&L);
        return;
    }
    n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 1);
    if (n == 1) {
        CHECK(atomic_load(&ec[0]->ec)->rec.ppos == c.z);
        uint64_t pp = 0; /* the .ec's PPOS record (src/ppos.h), written by the swap before its intent */
        CHECK(ppos_of(L.db, ec[0]->name, &pp) == 0 && pp == c.z);
    }
    unref_all(ec, n);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    check_marker(&L, &c, true);
    lclose(&L);
    printf("  cut: L <= Z, F, the marker at its position, the .ec record's ppos Z and stripe version; a reopen\n");
}

/* the rotate: memtable rows of P go to a Y part through a flush at the cut, rows of another day to their own part */
static void test_rotate(void)
{
    lt L;
    if (!start("rotate", &L))
        return;
    make_i(&L);
    CHECK(rows(L.db, L.s[0], 0, 1000, 5, 100.0f) == 0); /* small: the memtable */
    CHECK(rows(L.db, L.s[1], 1, 0, 3, 200.0f) == 0);
    CHECK(settle_key(L.db, KEY) == 0);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.flushed && c.ny == 1);
    char want[32];
    snprintf(want, sizeof want, "p%" PRId64 "_", (int64_t)KEY);
    CHECK(c.ny < 1 || strncmp(c.y[0], want, strlen(want)) == 0);
    pthread_mutex_lock(&L.db->lock);
    uint64_t wf = L.db->wal_flushed;
    bool mt = L.db->active && L.db->active->rows;
    pthread_mutex_unlock(&L.db->lock);
    CHECK(c.f == wf && c.f > 0);
    CHECK(!mt); /* the flush took every row; the other day's went to a part of their own key */
    part *o[4];
    size_t no = parts_of(L.db, KEY + 1, o, 4, false);
    CHECK(no == 1);
    unref_all(o, no);
    part *y[4];
    size_t ny = parts_of(L.db, KEY, y, 4, false); /* Y stays a .part (it is named by the marker, not settled) */
    CHECK(ny == 1);
    unref_all(y, ny);
    qctx *q = query(L.db, L.s[0], 0);
    CHECK(q->n == 505);
    for (int i = 0; q->n == 505 && i < 5; i++)
        CHECK(q->ts[500 + i] == DAY0 + 1000LL * (1000 + i) && q->v[500 + i] == 100.0f + (float)i);
    free(q);
    CHECK(holds(L.db, L.s[1], 1, 0, 3, 200.0f));
    CHECK(eng_check(L.db) == 0);
    {
        eccold_cut cm;
        eccold_test_last(&cm);
        CHECK(cm.ny > 0);
        check_marker(&L, &cm, true);
    }
    lclose(&L);
    printf("  rotate: P's memtable rows flushed at the cut into Y, another day's into its own part\n");
}

/* the gate: at GATED, a small write of s1 (no row in I) into P waits until the settle is done; one into day 2 does not */
static wr G_IN, G_OUT;
static _Atomic int G_BLOCKED, G_OUTFAST;
static void gate_hook(eng *db, int step)
{
    if (step != ECCOLD_STEP_GATED)
        return;
    wr_start(&G_IN, db, 1, 0, 2000, 1, 9.0f);
    wr_start(&G_OUT, db, 1, 2, 0, 1, 8.0f);
    atomic_store(&G_OUTFAST, wr_done_within(&G_OUT, 2000));
    msleep(300);
    atomic_store(&G_BLOCKED, !atomic_load(&G_IN.done));
}
static void test_gate(void)
{
    lt L;
    if (!start("gate", &L))
        return;
    make_i(&L);
    atomic_store(&CASE_HOOK, gate_hook);
    CHECK(settle_key(L.db, KEY) == 0);
    atomic_store(&CASE_HOOK, NULL);
    pthread_join(G_IN.th, NULL);
    pthread_join(G_OUT.th, NULL);
    CHECK(atomic_load(&G_BLOCKED));
    CHECK(atomic_load(&G_OUTFAST));
    CHECK(G_IN.rc == 0 && G_OUT.rc == 0);
    CHECK(holds(L.db, L.s[1], 0, 2000, 1, 9.0f));
    CHECK(holds(L.db, L.s[1], 2, 0, 1, 8.0f));
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    CHECK(eng_check(L.db) == 0);
    lclose(&L);
    printf("  gate: a small write of another series into P waits for the settle; one into another day does not\n");
}

/* the wait: the commit point held below the log end (a write of another day), Z is taken only once it passed L */
static lt *W_L;
static uint64_t W_LG, W_CUTCOMMIT;
static _Atomic bool W_RELEASED, W_STOP;
static _Atomic int W_RELEASED_AT_CUT = -1;
static pthread_t W_REL;
static void *releaser(void *a)
{
    eng *db = a;
    msleep(300);
    atomic_store(&W_RELEASED, true);
    while (!atomic_load(&W_STOP)) {
        eng_leader_commit(db, ld_last(db));
        msleep(2);
    }
    return NULL;
}
static wr W_W2;
static void wait_hook(eng *db, int step)
{
    if (step == ECCOLD_STEP_GATED) {
        W_LG = ld_last(db);
        wr_start(&W_W2, db, 2, 2, 0, 1, 9.0f); /* another day: outside the fence, appended, waits for the commit */
        for (int i = 0; i < 400 && ld_last(db) == W_LG; i++)
            msleep(5);
        pthread_create(&W_REL, NULL, releaser, db);
    } else if (step == ECCOLD_STEP_CUT) {
        W_CUTCOMMIT = atomic_load(&db->lead_commit);
        atomic_store(&W_RELEASED_AT_CUT, atomic_load(&W_RELEASED));
    }
}
static void test_wait(void)
{
    lt L;
    if (!start("wait", &L))
        return;
    W_L = &L;
    make_i(&L);
    atomic_store(&L.x.manual, true);
    uint64_t before = ld_last(L.db);
    wr w;
    wr_start(&w, L.db, L.s[1], 1, 0, 1, 5.0f); /* appended, waits for the commit point */
    for (int i = 0; i < 400 && ld_last(L.db) == before; i++)
        msleep(5);
    CHECK(ld_last(L.db) > before && !atomic_load(&w.done));
    atomic_store(&CASE_HOOK, wait_hook);
    CHECK(settle_key(L.db, KEY) == 0);
    atomic_store(&CASE_HOOK, NULL);
    atomic_store(&W_STOP, true);
    pthread_join(W_REL, NULL);
    atomic_store(&L.x.manual, false);
    eng_leader_commit(L.db, ld_last(L.db));
    pthread_join(w.th, NULL);
    pthread_join(W_W2.th, NULL);
    CHECK(w.rc == 0 && W_W2.rc == 0);
    CHECK(atomic_load(&W_RELEASED_AT_CUT) == 1);
    CHECK(W_CUTCOMMIT >= W_LG);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.l == W_LG && c.z > c.l); /* the write into day 2 was appended after L, before Z */
    CHECK(eng_check(L.db) == 0);
    check_marker(&L, &c, true); /* the record's ppos and the marker's z are Z, not L */
    lclose(&L);
    printf("  wait: Z is taken only once the commit point passed the log end after the gate\n");
}

/* a position DOWN: before the gate the settle waits wait_max_s without a fence (a small write into P goes through at
 * once), gives up UNAVAILABLE and its objects go to r7-gc; DOWN at the re-check after the gate likewise; UP again: 0 */
static void down_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_GATED)
        atomic_store(&DOWN, true);
}
static void putdown_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_PUT)
        atomic_store(&DOWN, true);
}
static void svbump_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_PUT)
        atomic_fetch_add(&SV, 1);
}
static void test_down(void)
{
    lt L;
    if (!start("down", &L))
        return;
    make_i(&L);
    eccold_cut c;
    /* DOWN before the settle: given up at once, nothing put, the tier's thread does not wait */
    atomic_store(&DOWN, true);
    int64_t t0 = now_ms();
    CHECK(settle_key(L.db, KEY) == TSDB_ERR_UNAVAILABLE && now_ms() - t0 < 500 && chunks(&L) == 0);
    eccold_test_last(&c);
    CHECK(!c.gated && c.nobjs == 0);
    atomic_store(&DOWN, false);
    /* the volume would not admit the COLD marker (below min_isr, not leading): refused before any put, so a retry
     * within seconds (ecpolicy_settle_refused) leaves no orphans behind (noadmitprobe: put, then refused at the
     * marker) */
    atomic_store(&REFUSE, true);
    CHECK(settle_key(L.db, KEY) == TSDB_ERR_UNAVAILABLE && chunks(&L) == 0);
    eccold_test_last(&c);
    CHECK(!c.gated && c.nobjs == 0 && c.rc == TSDB_ERR_UNAVAILABLE);
    atomic_store(&REFUSE, false);
    CHECK(chunks_go(&L, 0));
    /* DOWN after the puts: waited for wait_max_s without a fence */
    atomic_store(&CASE_HOOK, putdown_hook);
    st s;
    t0 = now_ms();
    st_start(&s, L.db, KEY);
    msleep(150);
    wr w;
    wr_start(&w, L.db, L.s[1], 0, 3000, 1, 4.0f);
    pthread_join(w.th, NULL);
    pthread_join(s.th, NULL);
    atomic_store(&CASE_HOOK, NULL);
    int64_t took = now_ms() - t0;
    CHECK(w.rc == 0);
    CHECK(w.t_end - w.t_start < 500); /* stripewaitfenced: it waits for the whole stripe wait (1 s) */
    CHECK(s.rc == TSDB_ERR_UNAVAILABLE && took >= 900);
    eccold_test_last(&c);
    CHECK(c.rc == TSDB_ERR_UNAVAILABLE && !c.gated);
    atomic_store(&DOWN, false);
    CHECK(chunks_go(&L, 0)); /* nothing names the objects: r7-gc takes them */
    /* stripe_version advances during put: stripe_wait aborts immediately (STOPPED, never waits wait_max_s for UNAVAILABLE) */
    uint64_t saved_sv = atomic_load(&SV);
    atomic_store(&CASE_HOOK, svbump_hook);
    int sv_rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    atomic_store(&SV, saved_sv);
    CHECK(sv_rc == TSDB_ERR_STOPPED);
    CHECK(chunks_go(&L, 0));
    /* DOWN at the re-check after the gate */
    atomic_store(&CASE_HOOK, down_hook);
    CHECK(settle_key(L.db, KEY) == TSDB_ERR_UNAVAILABLE);
    atomic_store(&CASE_HOOK, NULL);
    eccold_test_last(&c);
    CHECK(c.gated && c.rc == TSDB_ERR_UNAVAILABLE);
    atomic_store(&DOWN, false);
    CHECK(chunks_go(&L, 0));
    part *ec[4];
    size_t n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 0);
    unref_all(ec, n);
    /* up again: the retry settles */
    CHECK(settle_key(L.db, KEY) == 0);
    n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 1);
    unref_all(ec, n);
    CHECK(holds(L.db, L.s[1], 0, 3000, 1, 4.0f));
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    CHECK(eng_check(L.db) == 0);
    lclose(&L);
    printf("  down: no fence while a position is DOWN, UNAVAILABLE after wait_max_s, the objects to r7-gc; the re-check\n");
}

/* the TTL pass between the cut and the swap leaves a key with a settling part alone */
static _Atomic int T_DROPPED = -1, T_SEL = -1;
static void ttl_hook(eng *db, int step)
{
    if (step != ECCOLD_STEP_CUT)
        return;
    part *sel[MAX_MERGE_PARTS];
    bool dropped = false, sync_wal = false;
    char intent[64];
    pthread_mutex_lock(&db->lock);
    db->last_ttl_ms = 0;
    size_t k = ttl_select_locked(db, sel, &dropped, &sync_wal, intent);
    for (size_t i = 0; i < k; i++)
        sel[i]->merging = false;
    pthread_mutex_unlock(&db->lock);
    unref_all(sel, k);
    atomic_store(&T_DROPPED, dropped);
    atomic_store(&T_SEL, (int)k);
}
static void test_ttl(void)
{
    lt L;
    if (!start("ttl", &L))
        return;
    make_i(&L);
    CHECK(eng_set_retention(L.db, L.s[0], 2 * DAY_MS) == 0); /* P ended 9 days before CLK */
    atomic_store(&CASE_HOOK, ttl_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(rc == 0);
    CHECK(atomic_load(&T_DROPPED) == 0 && atomic_load(&T_SEL) == 0);
    CHECK(eng_check(L.db) == 0);
    lclose(&L);
    printf("  ttl: the TTL pass skips a key with a settling part in a cluster\n");
}

/* deposed in the wait for the commit point: INDETERMINATE, the engine not failed */
static void *deposer(void *a)
{
    msleep(200);
    eng_leader_depose(a);
    return NULL;
}
static pthread_t D_TH;
static void depose_hook(eng *db, int step)
{
    if (step == ECCOLD_STEP_GATED)
        pthread_create(&D_TH, NULL, deposer, db);
}
static void test_depose(void)
{
    lt L;
    if (!start("depose", &L))
        return;
    make_i(&L);
    atomic_store(&L.x.manual, true);
    uint64_t before = ld_last(L.db);
    wr w;
    wr_start(&w, L.db, L.s[1], 1, 0, 1, 5.0f);
    for (int i = 0; i < 400 && ld_last(L.db) == before; i++)
        msleep(5);
    atomic_store(&CASE_HOOK, depose_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    pthread_join(D_TH, NULL);
    pthread_join(w.th, NULL);
    CHECK(rc == TSDB_ERR_INDETERMINATE);
    CHECK(eng_check(L.db) == 0);
    part *ec[4];
    size_t n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 0);
    unref_all(ec, n);
    lclose(&L);
    printf("  depose: deposed in the wait for the commit point: INDETERMINATE, the engine not failed\n");
}

/* large inserts, replaces, deletes and small writes into P while the settle runs: every acknowledged write is seen.
 * The large writers take jr_serial in turn with the settle's gate: when a thread writing back to back could take it
 * again first, the gate waited up to 50 s while the large insert of s2 made thousands of parts of P, and the settle
 * then refused the key at the cut (INVALID: more files than one marker names; test_toomany) in about 4 runs of 10. */
typedef struct cw {
    pthread_t th;
    eng *db;
    int kind;
    _Atomic bool *stop;
    int last, errs;
} cw;
/* The writers go on while the settle encodes, and every write is a part of its own: nothing here merges them. On a fast
 * scratch directory they made more than the 3000 parts a partition may have (db_partcap: UNAVAILABLE, which is right)
 * within the hook's two waits. So a writer that finds this many listed waits until the swap has taken them, or the end. */
enum { CW_PARTS = 1000 };
static bool cw_full(eng *db)
{
    pthread_mutex_lock(&db->lock);
    bool full = db->nparts >= CW_PARTS;
    pthread_mutex_unlock(&db->lock);
    return full;
}
static void *cw_run(void *a)
{
    cw *c = a;
    for (int v = 1; !atomic_load(c->stop) || v < 4; v++) {
        int rc = 0;
        while (!atomic_load(c->stop) && cw_full(c->db))
            msleep(1);
        int64_t ts[40];
        float val[40];
        for (int i = 0; i < 40; i++)
            ts[i] = DAY0 + 1000LL * (5000 + i), val[i] = (float)(v * 100 + i);
        switch (c->kind) {
        case 0: /* large insert over the same 40 times of s2 */
            rc = eng_insert_series(c->db, TSDB_FLOAT32, 2, ts, val, 40);
            break;
        case 1: /* replace the range of s3 with 20 rows */
            rc = eng_replace_range(c->db, TSDB_FLOAT32, 3, ts[0], ts[39] + 1, ts, val, 20);
            break;
        case 2: /* 40 rows of s4, then the first 10 deleted */
            rc = eng_insert_series(c->db, TSDB_FLOAT32, 4, ts, val, 40);
            if (rc == 0)
                rc = eng_delete_range(c->db, 4, ts[0], ts[10]); /* [start, end) */
            break;
        default: /* one row of s5 at a new time */
            ts[0] = DAY0 + 1000LL * (6000 + v), val[0] = (float)v;
            rc = eng_insert_series(c->db, TSDB_FLOAT32, 5, ts, val, 1);
            break;
        }
        if (rc)
            c->errs++;
        else
            c->last = v;
        if (c->kind == 3 && v > 3000)
            break;
    }
    return NULL;
}
static bool model(eng *db, uint32_t s, int lo, int n, int v, int i0)
{
    qctx *q = calloc(1, sizeof *q);
    eng_query_raw_ex(db, s, DAY0 + 1000LL * 5000, DAY0 + 1000LL * 5999, false, 0, qfn, q);
    bool ok = q->n == (size_t)n;
    for (int i = 0; ok && i < n; i++)
        ok = q->ts[i] == DAY0 + 1000LL * (5000 + lo + i) && q->v[i] == (float)(v * 100 + i0 + i);
    if (!ok)
        fprintf(stderr, "series %u: %zu rows, wanted %d of version %d\n", s, q->n, n, v);
    free(q);
    return ok;
}
static void conc_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_PUT || step == ECCOLD_STEP_GATED)
        msleep(150); /* before the gate the writers go on (late parts: Y); inside it they wait */
}
static void test_concurrent(void)
{
    lt L;
    if (!start("concurrent", &L))
        return;
    make_i(&L);
    _Atomic bool stop = false;
    cw c[4];
    for (int k = 0; k < 4; k++) {
        c[k] = (cw){.db = L.db, .kind = k, .stop = &stop};
        pthread_create(&c[k].th, NULL, cw_run, &c[k]);
    }
    msleep(50);
    int64_t t0 = now_ms();
    atomic_store(&CASE_HOOK, conc_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    int64_t took = now_ms() - t0;
    atomic_store(&stop, true);
    for (int k = 0; k < 4; k++)
        pthread_join(c[k].th, NULL);
    if (rc)
        fprintf(stderr, "concurrent: the settle answered %d\n", rc);
    CHECK(rc == 0);
    for (int k = 0; k < 4; k++)
        CHECK(c[k].errs == 0);
    CHECK(model(L.db, 2, 0, 40, c[0].last, 0));
    CHECK(model(L.db, 3, 0, 20, c[1].last, 0));
    CHECK(model(L.db, 4, 10, 30, c[2].last, 10));
    qctx *q = calloc(1, sizeof *q);
    eng_query_raw_ex(L.db, 5, DAY0 + 1000LL * 6001, DAY0 + 1000LL * (6000 + c[3].last) + 1, false, 0, qfn, q);
    CHECK(q->n == (size_t)c[3].last);
    free(q);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    CHECK(eng_check(L.db) == 0);
    eccold_cut cut;
    eccold_test_last(&cut);
    check_marker(&L, &cut, false);
    lclose(&L);
    printf("  concurrent: large inserts, replaces, deletes and small writes into P during a settle (Y: %zu parts, "
           "the gate held %lld us, the settle took %lld ms; writes %d %d %d %d)\n",
           cut.ny, (long long)cut.hold_us, (long long)took, c[0].last, c[1].last, c[2].last, c[3].last);
}

/* the policy's cluster branch: a whole key once its end is past the grace by the replicated clock, never level 0,
 * never a key that expires within keep + retain + 1 h, never on a diverged engine */
static size_t pick(eng *db, int64_t now, int64_t *key)
{
    part *sel[64];
    pthread_mutex_lock(&db->lock);
    size_t n = ecpolicy_pick_locked(db, now, key, sel, 64);
    pthread_mutex_unlock(&db->lock);
    unref_all(sel, n);
    return n;
}
static void test_policy(void)
{
    lt L;
    if (!start("policy", &L))
        return;
    int64_t end = DAY0 + DAY_MS, g = GRACE_S * 1000, force = 3600 * 1000LL, key = -1;
    CHECK(rows(L.db, L.s[0], 0, 0, 500, 1.0f) == 0);
    CHECK(pick(L.db, end + g + force + 1000, &key) == 0); /* D18: only an insert-written part */
    CHECK(eng_optimize(L.db) == 0);
    CHECK(pick(L.db, end + g - 1000, &key) == 0); /* not past the grace */
    CHECK(pick(L.db, end + g + 1000, &key) == 1 && key == KEY);
    L.db->diverged = true;
    CHECK(pick(L.db, end + g + 1000, &key) == 0);
    L.db->diverged = false;
    /* rows that expire within keep_s + retain + 1 h of now are never settled */
    CHECK(eng_set_retention(L.db, L.s[0], 40 * DAY_MS) == 0);
    CHECK(pick(L.db, end + 40 * DAY_MS - 1000, &key) == 0);
    CHECK(pick(L.db, end + g + 1000, &key) == 1);
    /* the margin, keep_s 3600 s + retain 1800 s (no keep cap) + 1 h: a row that expires a minute past it is settled,
     * a minute before it not (margin0, noretain); ttl_any = DAY0 + R */
    int64_t now = end + g + 1000, margin = (3600 + 1800 + 3600) * 1000LL;
    CHECK(eng_set_retention(L.db, L.s[0], now + margin + 60000 - DAY0) == 0);
    CHECK(pick(L.db, now, &key) == 1);
    CHECK(eng_set_retention(L.db, L.s[0], now + margin - 60000 - DAY0) == 0);
    CHECK(pick(L.db, now, &key) == 0);
    CHECK(eng_set_retention(L.db, L.s[0], 40 * DAY_MS) == 0);
    CHECK(pick(L.db, now, &key) == 1);
    /* the natural flush: memtable rows of P hold the key back until grace + force_s (nonatflush) */
    CHECK(rows(L.db, L.s[1], 0, 2000, 5, 9.0f) == 0);
    CHECK(pick(L.db, now, &key) == 0);
    CHECK(pick(L.db, end + g + force + 1000, &key) == 1);
    /* more than one marker names: none, said once, and the key waits an hour */
    ecpolicy_test_cap_hit = true;
    CHECK(pick(L.db, end + g + force + 2000, &key) == 0);
    ecpolicy_test_cap_hit = false;
    CHECK(pick(L.db, end + g + force + 3000, &key) == 0);
    CHECK(pick(L.db, end + g + force + 3 * 3600 * 1000LL, &key) == 1);
    CHECK(eng_check(L.db) == 0);
    /* deposed: no settle (nodeposed) */
    eng_leader_depose(L.db);
    CHECK(settle_key(L.db, KEY) == TSDB_ERR_INVALID && chunks(&L) == 0);
    lclose(&L);
    printf("  policy: whole keys past the grace, never level 0, never about to expire, never diverged\n");
}

/* Regression test (caught by r13-jc nvmefill): a non-settleable young part (e.g. a tombstone-only ng==0 part under
 * disk_full/merges_held) below a newer settleable part must NEVER be placed in Y (which replicas renumber ABOVE I). */
static void test_ybelow(void)
{
    lt L;
    if (!start("ybelow", &L))
        return;
    int64_t end = DAY0 + DAY_MS, g = GRACE_S * 1000, force = 3600 * 1000LL, key = -1;
    /* p1 (level 1, ng > 0) < p_tomb (level 0, ng == 0 tombstone-only) < p_newer (level 0, ng > 0). */
    CHECK(rows(L.db, L.s[0], 0, 0, 100, 1.0f) == 0);
    CHECK(eng_optimize(L.db) == 0);
    CHECK(eng_delete_range(L.db, L.s[0], DAY0, DAY0 + 10000) == 0);
    CHECK(rows(L.db, L.s[0], 0, 0, 100, 2.0f) == 0);
    CHECK(eng_flush(L.db) == 0);

    eng_set_disk_full(L.db, true);

    /* Find p1 (below p_tomb), p_tomb (ng == 0), and p_newer (above p_tomb) under db->lock. */
    part *p1 = NULL, *p_tomb = NULL, *p_newer = NULL;
    pthread_mutex_lock(&L.db->lock);
    for (size_t i = 0; i < L.db->nparts; i++) {
        part *p = L.db->parts[i];
        if (p->partition != KEY || part_is_ec(p) || p->dropped)
            continue;
        if (!p_tomb && p->ng > 0)
            p1 = p;
        else if (p->ng == 0 && p->nt > 0 && !p_tomb)
            p_tomb = p;
        else if (p_tomb && p->ng > 0 && p->min_block > p_tomb->max_block)
            p_newer = p;
    }
    if (p1)
        part_ref(p1);
    if (p_newer)
        part_ref(p_newer);
    pthread_mutex_unlock(&L.db->lock);
    CHECK(p1 != NULL && p_tomb != NULL && p_newer != NULL);

    /* 1. ecpolicy_pick must stop at p_tomb and select only p1 (never skip p_tomb to take p_newer). */
    CHECK(pick(L.db, end + g + force + 1000, &key) == 1 && key == KEY);

    /* 2. Direct eng_settle of p_newer while p_tomb lies below it must be refused (never reorder p_tomb into Y). */
    if (p_newer) {
        size_t n = 0;
        int rc = eng_settle(L.db, KEY, &p_newer, 1, &n);
        size_t nec = 0;
        pthread_mutex_lock(&L.db->lock);
        for (size_t i = 0; i < L.db->nparts; i++)
            if (L.db->parts[i]->partition == KEY && part_is_ec(L.db->parts[i]))
                nec++;
        pthread_mutex_unlock(&L.db->lock);
        CHECK(rc == TSDB_ERR_STOPPED && n == 0 && nec == 0);
        part_unref(p_newer);
    }

    /* 3. Settle p1 cleanly (strictly below p_tomb), then verify both policy and take_y_locked refuse settling
     *    a young part below an .ec part. */
    if (p1) {
        size_t n1 = 0;
        CHECK(eng_settle(L.db, KEY, &p1, 1, &n1) == 0 && n1 == 1);
        part_unref(p1);
    }
    part *p_low = NULL;
    uint64_t orig_min = 0, orig_max = 0;
    pthread_mutex_lock(&L.db->lock);
    for (size_t i = 0; i < L.db->nparts; i++) {
        part *p = L.db->parts[i];
        if (p->partition == KEY && !part_is_ec(p) && !p->dropped && p->ng > 0) {
            p_low = p;
            orig_min = p->min_block;
            orig_max = p->max_block;
            p->min_block = 0;
            p->max_block = 0;
            /* Re-sort db->parts to reflect [young p_low (block 0)][.ec p1 (block >= 1)]. */
            for (size_t j = i; j > 0 && L.db->parts[j - 1]->partition == KEY; j--) {
                part *tmp = L.db->parts[j];
                L.db->parts[j] = L.db->parts[j - 1];
                L.db->parts[j - 1] = tmp;
            }
            part_ref(p_low);
            break;
        }
    }
    pthread_mutex_unlock(&L.db->lock);
    CHECK(p_low != NULL);
    if (p_low) {
        CHECK(pick(L.db, end + g + force + 2000, &key) == 0);
        size_t n = 0;
        int rc = eng_settle(L.db, KEY, &p_low, 1, &n);
        size_t nec = 0;
        pthread_mutex_lock(&L.db->lock);
        for (size_t i = 0; i < L.db->nparts; i++)
            if (L.db->parts[i]->partition == KEY && part_is_ec(L.db->parts[i]))
                nec++;
        /* Restore p_low's original block range & position before close. */
        p_low->min_block = orig_min;
        p_low->max_block = orig_max;
        for (size_t i = 0; i + 1 < L.db->nparts; i++) {
            if (L.db->parts[i] == p_low && L.db->parts[i + 1]->partition == KEY &&
                L.db->parts[i + 1]->min_block < p_low->min_block) {
                L.db->parts[i] = L.db->parts[i + 1];
                L.db->parts[i + 1] = p_low;
            }
        }
        pthread_mutex_unlock(&L.db->lock);
        CHECK(rc == TSDB_ERR_STOPPED && n == 0 && nec == 1);
        part_unref(p_low);
    }

    eng_set_disk_full(L.db, false);
    lclose(&L);
    printf("  ybelow: policy and eccold_settle refuse settling past a lower young part or below an .ec part\n");
}

/* the swap refused after its COLD marker committed: the engine fails (the replicas carry the marker out), and once the
 * hook says a marker names the objects (r8h's ecapply_swap_pre; ecswap_test_logged until then) nothing goes to r7-gc */
static lt *CUR_L;           /* the case's leader, for a hook that counts chunk files */
static _Atomic int NC_HOOK; /* the chunk files when the hook ran */
static void swapfail_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_MARKER) {
        atomic_store(&NC_HOOK, chunks(CUR_L));
        atomic_store(&ecswap_test_fail, ECSWAP_FAIL_INTENT_IO);
    }
}
static void test_swapfail(void)
{
    for (int logged = 0; logged < 2; logged++) {
        lt L;
        if (!start(logged ? "swapfail-logged" : "swapfail", &L))
            return;
        make_i(&L);
        CUR_L = &L;
        atomic_store(&ecswap_test_logged, logged != 0);
        atomic_store(&CASE_HOOK, swapfail_hook);
        int rc = settle_key(L.db, KEY);
        atomic_store(&CASE_HOOK, NULL);
        atomic_store(&ecswap_test_fail, ECSWAP_FAIL_NONE);
        atomic_store(&ecswap_test_logged, false);
        CHECK(rc == TSDB_ERR_IO);
        CHECK(eng_check(L.db) != 0); /* noswapfail: the leader would go on as if the marker had not been written */
        part *ec[4];
        size_t n = parts_of(L.db, KEY, ec, 4, true);
        CHECK(n == 0);
        unref_all(ec, n);
        if (logged) {
            for (int i = 0; i < 10; i++) {
                graveyard_purge(L.db, false);
                ecgc_tier_work(L.db->tier);
                msleep(20);
            }
            int nc = chunks(&L);
            CHECK(nc > 0 && nc == atomic_load(&NC_HOOK)); /* the object the committed marker names stays */
            if (nc != atomic_load(&NC_HOOK))
                fprintf(stderr, "swapfail: %d chunk files\n", nc);
        }
        lclose(&L);
    }
    printf("  swapfail: a swap refused after the marker committed fails the engine; a logged one keeps its object\n");
}

/* deposed right after the append (jr_cold's hook), before the commit: INDETERMINATE, the engine not failed, the
 * objects kept (a marker may name them: the reopen as a replica decides) */
static _Atomic int DA_SEEN = -1;
static void da_marker(eng *db, uint64_t fno)
{
    atomic_store(&DA_SEEN, atomic_load(&db->lead_commit) < fno);
    atomic_store(&NC_HOOK, chunks(CUR_L));
    eng_leader_depose(db);
}
static void test_deposeappend(void)
{
    lt L;
    if (!start("deposeappend", &L))
        return;
    make_i(&L);
    atomic_store(&L.x.manual, true);
    CUR_L = &L;
    atomic_store(&eccold_marker_hook, da_marker);
    int rc = settle_key(L.db, KEY);
    atomic_store(&eccold_marker_hook, NULL);
    CHECK(atomic_load(&DA_SEEN) == 1); /* the hook ran after the append and before the commit */
    CHECK(rc == TSDB_ERR_INDETERMINATE);
    CHECK(eng_check(L.db) == 0);
    part *ec[4];
    size_t n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 0);
    unref_all(ec, n);
    for (int i = 0; i < 10; i++) {
        graveyard_purge(L.db, false);
        ecgc_tier_work(L.db->tier);
        msleep(20);
    }
    int nc = chunks(&L);
    CHECK(nc > 0 && nc == atomic_load(&NC_HOOK)); /* indetgc: handed to r7-gc although a marker may name it */
    if (nc != atomic_load(&NC_HOOK))
        fprintf(stderr, "deposeappend: %d chunk files\n", nc);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    lclose(&L);
    printf("  deposeappend: deposed between the append and the commit: INDETERMINATE, the object kept\n");
}

/* CR-1 for COLD: a flush between ECCOLD_STEP_MARKER (MK_COLD committed) and ec_swap_commit (jr_cold_commit) must
 * keep RSTATE.kept and segment unlinking behind the unpublished COLD marker, then drain on jr_cold_commit. */
static _Atomic uint64_t CK_SEG;
static _Atomic int CK_RAN;
static void ck_hook(eng *db, int step)
{
    if (step != ECCOLD_STEP_MARKER)
        return;
    pthread_mutex_lock(&db->buf_lock);
    uint64_t seg = db->wal_seq;
    pthread_mutex_unlock(&db->buf_lock);
    /* Write small rows on a different series/partition (outside KEY's fence) into `seg`, then flush `seg`. */
    int64_t ts[4];
    float v[4];
    for (int i = 0; i < 4; i++)
        ts[i] = (KEY + 5) * DAY_MS + 1000LL * i, v[i] = (float)(10 + i);
    CHECK(eng_insert_series(db, TSDB_FLOAT32, CUR_L->s[1], ts, v, 4) == 0);
    pthread_mutex_lock(&db->buf_lock);
    uint64_t end = db->fno_next - 1;
    pthread_mutex_unlock(&db->buf_lock);
    eng_leader_keep_floor(db, end, end);
    CHECK(eng_flush(db) == 0);
    uint64_t kept = 0;
    CHECK(rs_kept_seq(db, &kept) == 0);
    if (kept >= seg) {
        fprintf(stderr, "coldkept: RSTATE.kept (%" PRIu64 ") passed unpublished COLD in segment %" PRIu64 "\n",
                kept, seg);
        failures++;
    }
    char nm[64], p[PATH_MAX + 80];
    wal_name(nm, sizeof nm, seg);
    snprintf(p, sizeof p, "%s/%s", CUR_L->dir, nm);
    if (access(p, F_OK) != 0) {
        fprintf(stderr, "coldkept: segment %" PRIu64 " was unlinked before COLD published\n", seg);
        failures++;
    }
    atomic_store(&CK_SEG, seg);
    atomic_store(&CK_RAN, 1);
}
static void test_coldkept(void)
{
    lt L;
    if (!start("coldkept", &L))
        return;
    make_i(&L);
    CUR_L = &L;
    atomic_store(&CK_SEG, 0);
    atomic_store(&CK_RAN, 0);
    atomic_store(&CASE_HOOK, ck_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(rc == 0);
    CHECK(atomic_load(&CK_RAN) == 1);
    uint64_t seg = atomic_load(&CK_SEG), kept = 0;
    CHECK(seg > 0 && rs_kept_seq(L.db, &kept) == 0 && kept >= seg);
    if (kept < seg)
        fprintf(stderr, "coldkept: RSTATE.kept (%" PRIu64 ") did not advance to %" PRIu64 " after jr_cold_commit\n",
                kept, seg);
    lclose(&L);
    printf("  coldkept: RSTATE.kept and segment unlinking hold behind unpublished COLD and drain on jr_cold_commit\n");
}

/* CR-9 secondary for COLD: when jr_cold_ex's WAL fdatasync fails after jr_ops.bytes handed MK_COLD to replicas,
 * jr_cold_ex fail-stops the leader and returns TSDB_ERR_INDETERMINATE (never raw TSDB_ERR_IO), keeping chunks. */
static eng *CSF_TARGET;
static void csf_sync_hook(eng *db)
{
    if (db != CSF_TARGET)
        return;
    CSF_TARGET = NULL;
    int pfd[2];
    if (pipe(pfd) == 0) {
        (void)dup2(pfd[0], db->wal_fd);
        close(pfd[0]);
        close(pfd[1]);
    }
}
static void csf_step_hook(eng *db, int step)
{
    if (step == ECCOLD_STEP_PRE_MARKER) {
        atomic_store(&NC_HOOK, chunks(CUR_L));
        CSF_TARGET = db;
        __atomic_store_n(&wal_test_sync_hook, csf_sync_hook, __ATOMIC_RELEASE);
    }
}
static void test_coldsyncfail(void)
{
    lt L;
    if (!start("coldsyncfail", &L))
        return;
    make_i(&L);
    CUR_L = &L;
    atomic_store(&CASE_HOOK, csf_step_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    __atomic_store_n(&wal_test_sync_hook, NULL, __ATOMIC_RELEASE);
    CHECK(CSF_TARGET == NULL);
    CHECK(rc == TSDB_ERR_INDETERMINATE);
    CHECK(eng_check(L.db) != 0);
    for (int i = 0; i < 10; i++) {
        graveyard_purge(L.db, false);
        ecgc_tier_work(L.db->tier);
        msleep(20);
    }
    int nc = chunks(&L);
    CHECK(nc > 0 && nc == atomic_load(&NC_HOOK));
    lclose(&L);
    printf("  coldsyncfail: COLD WAL sync failure fail-stops and returns INDETERMINATE, keeping chunks\n");
}

/* killed (as kill -9) right after the append, and right after the commit before the swap: the reopen as leader opens
 * and answers the same rows from the source part (the swap never ran) */
static void crash_marker(eng *db, uint64_t fno) { (void)db, (void)fno, _exit(99); }
static void crash_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_MARKER)
        _exit(99);
}
/* the child of test_crash: reopen the leader in root and settle until the planted kill */
static int crash_child(int at, const char *root)
{
    lt L;
    lt_paths(&L, root);
    if (lopen(&L) != 0)
        return 2;
    if (at)
        atomic_store(&CASE_HOOK, crash_hook);
    else
        atomic_store(&eccold_marker_hook, crash_marker);
    settle_key(L.db, KEY);
    _exit(3);
}
static void test_crash(void)
{
    for (int at = 0; at < 2; at++) {
        lt L;
        if (!start(at ? "crash-commit" : "crash-append", &L))
            return;
        make_i(&L);
        CHECK(eng_close(L.db) == 0);
        tier_put(L.t);
        L.db = NULL;
        L.t = NULL;
        fflush(NULL);
        char mode[2] = {(char)('0' + at), 0};
        char *argv[] = {"test_eccold", S, "--crash-child", mode, L.root, NULL};
        pid_t pid = fork(); /* a new image: a fork of this threaded process alone could inherit a held lock */
        if (pid == 0) {
            execv("/proc/self/exe", argv);
            _exit(4);
        }
        int ws = 0;
        CHECK(pid > 0 && waitpid(pid, &ws, 0) == pid);
        CHECK(WIFEXITED(ws) && WEXITSTATUS(ws) == 99);
        if (!WIFEXITED(ws) || WEXITSTATUS(ws) != 99)
            fprintf(stderr, "crash: the child's status %#x\n", ws);
        int rc = lopen(&L);
        CHECK(rc == 0);
        if (rc) {
            fprintf(stderr, "crash: the leader did not open after the kill (%d)\n", rc);
            lclose(&L);
            return;
        }
        CHECK(eng_check(L.db) == 0);
        part *ec[4];
        size_t n = parts_of(L.db, KEY, ec, 4, true);
        CHECK(n == 0);
        unref_all(ec, n);
        CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
        for (int i = 0; i < 10; i++) {
            graveyard_purge(L.db, false);
            ecgc_tier_work(L.db->tier);
            msleep(20);
        }
        /* not checked: the open's orphan sweep (ecgc.c) takes an object that only a COLD marker names, also one that
         * committed (crash-commit: the replicas list its .ec parts); rolling the COLD forward at the open is r8h's */
        printf("  crash-%s: chunk files after the reopen: %d\n", at ? "commit" : "append", chunks(&L));
        lclose(&L);
    }
    printf("  crash: killed after the append and after the commit: the leader reopens with the rows unchanged\n");
}

/* swappower: crashfs power loss at every step of a leader's settle of P (the swap's PPOS records, intent v4, renames),
 * of a drop of P's .ec part (retired_ names) and of the open that then compacts PPOS (the records of the dropped names
 * are dead, the one of a part of another day lives). The next open as leader must succeed: every listed part, the .ec
 * one included, has its PPOS record (src/ppos.h); P's rows are all there or, once a drop began, all gone. Mutant
 * pposswapafter (the .ec records after the renames) and the merged bug pposswapnone must fail it. */
static char SHIM[PATH_MAX];
/* S/ack.<root's last name>.what: no name crashfs takes as under CRASHFS_ROOT (a prefix match: never root.what) */
static void ack_path(char *p, size_t cap, const char *root, const char *what)
{
    const char *b = strrchr(root, '/');
    snprintf(p, cap, "%s/ack.%s.%s", S, b ? b + 1 : root, what);
}
static void power_ack(const char *root, const char *what)
{
    char p[PATH_MAX + 32];
    ack_path(p, sizeof p, root, what);
    int fd = open(p, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd >= 0)
        close(fd);
}
static bool power_acked(const char *root, const char *what)
{
    char p[PATH_MAX + 32];
    ack_path(p, sizeof p, root, what);
    return access(p, F_OK) == 0;
}
static void power_unack(const char *root, const char *what)
{
    char p[PATH_MAX + 32];
    ack_path(p, sizeof p, root, what);
    unlink(p);
}
/* the child under crashfs (the acks lie outside its root, so they are what the child saw acknowledged) */
static int power_child(const char *root)
{
    lt L;
    lt_paths(&L, root);
    if (lopen(&L) != 0)
        _exit(2);
    if (settle_key(L.db, KEY) != 0)
        _exit(5);
    power_ack(root, "settled");
    if (eng_drop_before(L.db, DAY0 + DAY_MS) != 0)
        _exit(6);
    power_ack(root, "dropped");
    if (eng_close(L.db) != 0)
        _exit(7);
    tier_put(L.t);
    L.db = NULL, L.t = NULL;
    if (lopen(&L) != 0) /* PPOS compacts: three records of four are dead */
        _exit(8);
    if (eng_close(L.db) != 0)
        _exit(7);
    tier_put(L.t);
    _exit(0);
}
static int power_run(const char *root, int warmup)
{
    fflush(NULL);
    char *argv[] = {"test_eccold", S, "--power-child", (char *)root, NULL};
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", warmup + 1);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", root, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int null = getenv("TEST_ECCOLD_POWER_LOG") ? -1 : open("/dev/null", O_WRONLY);
        if (null >= 0)
            dup2(null, 2);
        execv("/proc/self/exe", argv);
        _exit(127);
    }
    int ws = 0;
    if (pid < 0 || waitpid(pid, &ws, 0) != pid || !WIFEXITED(ws))
        return -1;
    return WEXITSTATUS(ws);
}
static void test_swappower(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  swappower: skipped (no %s)\n", SHIM);
        return;
    }
    int crashes = 0, settled = 0, dropped = 0, f0 = failures;
    bool finished = false;
    int k0 = getenv("TEST_ECCOLD_POWER_K") ? atoi(getenv("TEST_ECCOLD_POWER_K")) : 0; /* to look at one step */
    for (int k = k0; k < 4000 && !finished && failures == f0; k++) {
        alarm(240); /* per step: a hang still ends the run */
        lt L;
        if (!start("swappower", &L))
            return;
        make_i(&L);
        CHECK(rows(L.db, L.s[1], 2, 0, 500, 3.0f) == 0); /* a part of another day: its record outlives the compaction */
        CHECK(eng_close(L.db) == 0);
        tier_put(L.t);
        L.db = NULL, L.t = NULL;
        power_unack(L.root, "settled");
        power_unack(L.root, "dropped");
        int code = power_run(L.root, k);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0) {
            fprintf(stderr, "swappower: the child at step %d exited %d\n", k, code);
            lclose(&L);
            return;
        }
        crashes += code == 99;
        finished = code == 0;
        bool st = power_acked(L.root, "settled"), dr = power_acked(L.root, "dropped");
        settled += st, dropped += dr;
        power_unack(L.root, "settled");
        power_unack(L.root, "dropped");
        int rc = lopen(&L);
        CHECK(rc == 0);
        if (rc) {
            fprintf(stderr, "swappower: after a power loss at step %d the leader does not open (%d)%s%s\n", k, rc,
                    st ? ", settled" : "", dr ? ", dropped" : "");
            lclose(&L);
            return;
        }
        CHECK(eng_check(L.db) == 0);
        CHECK(holds(L.db, L.s[1], 2, 0, 500, 3.0f));
        qctx *q = query(L.db, L.s[0], 0);
        CHECK(q->n == (dr ? 0 : 500) || (st && q->n == 0)); /* a drop is all or nothing */
        if (!(q->n == (dr ? 0 : 500) || (st && q->n == 0)))
            fprintf(stderr, "swappower: step %d: %zu rows of P%s%s\n", k, q->n, st ? ", settled" : "",
                    dr ? ", dropped" : "");
        if (q->n == 500)
            CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
        free(q);
        pthread_mutex_lock(&L.db->lock);
        for (size_t i = 0; i < L.db->nparts; i++) {
            uint64_t pp = 0;
            CHECK(ppos_of(L.db, L.db->parts[i]->name, &pp) == 0); /* the open checked it; so does this */
            struct ecpart *e = atomic_load(&L.db->parts[i]->ec);
            if (e)
                CHECK(pp == e->rec.ppos);
        }
        pthread_mutex_unlock(&L.db->lock);
        lclose(&L);
    }
    CHECK(finished && crashes >= 50 && settled > 0 && dropped > 0);
    printf("  swappower: power lost at each of %d steps of a settle, a drop of its .ec and a compacting open (%d after "
           "the settle, %d after the drop): the leader reopens, every listed part with its PPOS record\n",
           crashes, settled, dropped);
}

/* a drop of P between the put and the gate: STOPPED, nothing listed, the objects to r7-gc */
static void drop_hook(eng *db, int step)
{
    if (step == ECCOLD_STEP_PUT)
        CHECK(eng_drop_before(db, DAY0 + DAY_MS) == 0);
}
static void test_drop(void)
{
    lt L;
    if (!start("drop", &L))
        return;
    make_i(&L);
    atomic_store(&CASE_HOOK, drop_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(rc == TSDB_ERR_STOPPED); /* inotlisted: the swap is refused after the marker and the engine fails */
    CHECK(eng_check(L.db) == 0);
    part *ec[4];
    size_t n = parts_of(L.db, KEY, ec, 4, true);
    CHECK(n == 0);
    unref_all(ec, n);
    CHECK(holds(L.db, L.s[0], 0, 0, 0, 1.0f));
    CHECK(chunks_go(&L, 0));
    lclose(&L);
    printf("  drop: P dropped between the put and the gate: STOPPED, the object to r7-gc\n");
}

/* a failed put, .ec write or .ec open: IO, the engine not failed, nothing listed, the objects to r7-gc; a retry settles */
static void test_indexfail(void)
{
    static const int at[] = {SETTLE_FAIL_PUT, SETTLE_FAIL_INDEX, SETTLE_FAIL_OPEN};
    for (size_t k = 0; k < sizeof at / sizeof at[0]; k++) {
        lt L;
        if (!start("indexfail", &L))
            return;
        make_i(&L);
        atomic_store(&settle_test_fail_skip, 0);
        atomic_store(&settle_test_fail_at, at[k]);
        int rc = settle_key(L.db, KEY);
        CHECK(atomic_load(&settle_test_fail_at) == SETTLE_FAIL_NONE); /* the step that failed took it */
        atomic_store(&settle_test_fail_at, SETTLE_FAIL_NONE);
        CHECK(rc == TSDB_ERR_IO);
        CHECK(eng_check(L.db) == 0);
        part *ec[4];
        size_t n = parts_of(L.db, KEY, ec, 4, true);
        CHECK(n == 0);
        unref_all(ec, n);
        CHECK(chunks_go(&L, 0));
        CHECK(settle_key(L.db, KEY) == 0);
        n = parts_of(L.db, KEY, ec, 4, true);
        CHECK(n == 1);
        unref_all(ec, n);
        CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
        lclose(&L);
    }
    printf("  indexfail: a failed put, .ec write or open: IO, the objects to r7-gc, a retry settles\n");
}

/* a merge of a late part in flight at the cut: STOPPED (its output would be another Y); once it is done: settled */
static part *YM_P;
static void ym_hook(eng *db, int step)
{
    if (step != ECCOLD_STEP_PUT || !YM_P)
        return;
    pthread_mutex_lock(&db->lock);
    YM_P->merging = true;
    pthread_mutex_unlock(&db->lock);
}
static void test_ymerging(void)
{
    lt L;
    if (!start("ymerging", &L))
        return;
    make_i(&L);
    CHECK(rows(L.db, L.s[1], 0, 0, 20, 3.0f) == 0); /* a level-0 part of P: never settled (D18), so a Y */
    part *all[8];
    size_t na = parts_of(L.db, KEY, all, 8, false);
    YM_P = NULL;
    for (size_t i = 0; i < na; i++)
        if (all[i]->level == 0)
            YM_P = all[i];
    CHECK(na == 2 && YM_P);
    atomic_store(&CASE_HOOK, ym_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(rc == TSDB_ERR_STOPPED); /* ymergeok */
    if (YM_P) {
        pthread_mutex_lock(&L.db->lock);
        YM_P->merging = false;
        pthread_mutex_unlock(&L.db->lock);
    }
    YM_P = NULL;
    unref_all(all, na);
    CHECK(eng_check(L.db) == 0);
    CHECK(chunks_go(&L, 0));
    CHECK(settle_key(L.db, KEY) == 0);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.ny == 1);
    CHECK(holds(L.db, L.s[1], 0, 0, 20, 3.0f));
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    lclose(&L);
    printf("  ymerging: a late part merging at the cut: STOPPED; afterwards settled with it as Y\n");
}

/* jr_serial is taken in turn: a thread writing large inserts back to back (into another day: no fence, no late part)
 * does not keep the settle's gate out (a plain mutex let it take jr_serial again first: the settle waited until the
 * writer stopped), and a second such writer gets turns too */
#define TW_DAYS 64 /* the writers' days: one alone reached the 3000 parts at which a partition refuses inserts on a fast disk */
typedef struct tw {
    pthread_t th;
    eng *db;
    uint32_t s;
    _Atomic bool *stop;
    union { _Atomic int n; uint64_t n_word_; };
    int errs;
} tw;
static void *tw_run(void *a)
{
    tw *w = a;
    int64_t t_end = now_ms() + 20000; /* the bound without the turns: the settle waits this long */
    for (int v = 0; !atomic_load(w->stop) && now_ms() < t_end; v++) {
        if (rows(w->db, w->s, 3 + v % TW_DAYS, 0, 40, (float)v) != 0)
            w->errs++;
        else
            atomic_fetch_add(&w->n, 1);
    }
    return NULL;
}
static _Atomic int64_t TW_PUT, TW_GATED;
static void tw_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_PUT)
        atomic_store(&TW_PUT, now_ms());
    else if (step == ECCOLD_STEP_GATED)
        atomic_store(&TW_GATED, now_ms());
}
static void test_turns(void)
{
    lt L;
    if (!start("turns", &L))
        return;
    make_i(&L);
    _Atomic bool stop = false;
    tw w[2];
    for (int k = 0; k < 2; k++) {
        w[k] = (tw){.db = L.db, .s = L.s[2 + k], .stop = &stop};
        atomic_init(&w[k].n, 0);
        pthread_create(&w[k].th, NULL, tw_run, &w[k]);
    }
    while (atomic_load(&w[0].n) < 20 || atomic_load(&w[1].n) < 20)
        msleep(1);
    /* both write back to back now: they take turns (a plain mutex measured 1:259, 2630:1, 31:676 here), and the
     * settle's lw_enter waits for the writes that came before it, not for the writers to stop (it waited 1.6-17 s) */
    int n0 = atomic_load(&w[0].n), n1 = atomic_load(&w[1].n);
    atomic_store(&TW_PUT, 0);
    atomic_store(&TW_GATED, 0);
    atomic_store(&CASE_HOOK, tw_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    int64_t gate = atomic_load(&TW_GATED) - atomic_load(&TW_PUT);
    msleep(500);
    int d0 = atomic_load(&w[0].n) - n0, d1 = atomic_load(&w[1].n) - n1;
    atomic_store(&stop, true);
    for (int k = 0; k < 2; k++)
        pthread_join(w[k].th, NULL);
    CHECK(rc == 0 && atomic_load(&TW_PUT) > 0 && atomic_load(&TW_GATED) > 0);
    CHECK(gate < 1000);
    int lo = d0 < d1 ? d0 : d1, hi = d0 < d1 ? d1 : d0;
    CHECK(hi >= 4 && lo * 3 >= hi);
    CHECK(w[0].errs == 0 && w[1].errs == 0);
    if (gate >= 1000 || hi < 4 || lo * 3 < hi)
        fprintf(stderr, "turns: the gate waited %lld ms; the writers wrote %d and %d meanwhile\n", (long long)gate, d0,
                d1);
    CHECK(eng_check(L.db) == 0);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    lclose(&L);
    printf("  turns: two threads writing large inserts back to back: the gate in %lld ms, they took turns (%d, %d)\n",
           (long long)gate, d0, d1);
}

/* The regression test of the ticket, by steps, with no timing: the test thread holds jr_serial, the settle takes the
 * next ticket at its gate (lw_enter), and the test lets go and asks again at once. The turn is the settle's: the
 * test's lock returns only after the settle's lw_leave, so GATED is set by then. A plain mutex (mutant jrbarge) gives
 * it back to the thread that let go, before the woken settle runs (a writer looping large inserts starved the gate
 * that way for up to 50 s), whatever the number of CPUs (turns passed on one CPU with a plain mutex) */
static uint64_t jr_next(eng *db)
{
    pthread_mutex_lock(&db->jr_serial.mu);
    uint64_t n = db->jr_serial.next - db->jr_serial.serving;
    pthread_mutex_unlock(&db->jr_serial.mu);
    return n;
}
struct ticket_waiter {
    eng *db;
    int rounds;
    _Atomic uint64_t go;
    _Atomic uint64_t entered;
    _Atomic uint64_t turns;
    _Atomic uint64_t stop;
};
static void *ticket_waiter_fn(void *arg)
{
    struct ticket_waiter *w = arg;
    for (int r = 0; r < w->rounds; r++) {
        while (atomic_load(&w->go) < (uint64_t)(r + 1)) {
            if (atomic_load(&w->stop))
                return NULL;
            sched_yield();
        }
        if (atomic_load(&w->stop))
            return NULL;
        atomic_store(&w->entered, (uint64_t)(r + 1));
        jr_serial_lock(w->db);
        atomic_fetch_add(&w->turns, 1);
        jr_serial_unlock(w->db);
    }
    return NULL;
}
static void test_ticket(void)
{
    lt L;
    if (!start("ticket", &L))
        return;
    make_i(&L);
    CHECK(eng_jr(L.db) != NULL);
    atomic_store(&TW_PUT, 0);
    atomic_store(&TW_GATED, 0);
    atomic_store(&CASE_HOOK, tw_hook);
    jr_serial_lock(L.db);
    st s;
    st_start(&s, L.db, KEY);
    int64_t t0 = now_ms();
    while (jr_next(L.db) < 2 && !atomic_load(&s.done) && now_ms() - t0 < 60000) /* the settle waits at its gate */
        msleep(1);
    CHECK(jr_next(L.db) == 2 && atomic_load(&TW_PUT) > 0 && atomic_load(&TW_GATED) == 0);
    jr_serial_unlock(L.db);
    jr_serial_lock(L.db); /* back to back, as a writer looping large inserts */
    bool gated = atomic_load(&TW_GATED) > 0;
    CHECK(gated);
    jr_serial_unlock(L.db);
    pthread_join(s.th, NULL);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(s.rc == 0);
    CHECK(jr_next(L.db) == 0);
    if (!gated)
        fprintf(stderr, "ticket: the thread that let go of jr_serial took it again before the settle waiting for it\n");

    /* Repeat the back-to-back handoff 16 times against a waiting thread so mutant jrbarge cannot slip past on a
     * single lucky OS preemption between unlock and re-lock. */
    struct ticket_waiter tw = {.db = L.db, .rounds = 16};
    atomic_init(&tw.go, 0);
    atomic_init(&tw.entered, 0);
    atomic_init(&tw.turns, 0);
    atomic_init(&tw.stop, 0);
    pthread_t wt;
    int created = pthread_create(&wt, NULL, ticket_waiter_fn, &tw);
    CHECK(created == 0);
    int barged = 0;
    if (created == 0) {
        for (int r = 0; r < tw.rounds; r++) {
            jr_serial_lock(L.db);
            atomic_store(&tw.go, (uint64_t)(r + 1));
            int64_t wt0 = now_ms();
            while ((atomic_load(&tw.entered) < (uint64_t)(r + 1) || jr_next(L.db) < 2) && now_ms() - wt0 < 10000)
                sched_yield();
            bool queued = atomic_load(&tw.entered) >= (uint64_t)(r + 1) && jr_next(L.db) == 2;
            CHECK(queued);
            if (!queued) {
                atomic_store(&tw.stop, 1);
                jr_serial_unlock(L.db);
                break;
            }
            jr_serial_unlock(L.db);
            jr_serial_lock(L.db);
            if (atomic_load(&tw.turns) < (uint64_t)(r + 1))
                barged++;
            jr_serial_unlock(L.db);
            wt0 = now_ms();
            while (atomic_load(&tw.turns) < (uint64_t)(r + 1) && now_ms() - wt0 < 10000)
                sched_yield();
            bool turned = atomic_load(&tw.turns) >= (uint64_t)(r + 1);
            CHECK(turned);
            if (!turned) {
                atomic_store(&tw.stop, 1);
                break;
            }
        }
        pthread_join(wt, NULL);
    }
    CHECK(barged == 0);
    CHECK(jr_next(L.db) == 0);
    if (barged > 0)
        fprintf(stderr, "ticket: jr_serial barged past waiting thread in %d/%d rounds\n", barged, tw.rounds);

    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.gated);
    check_marker(&L, &c, true);
    CHECK(eng_check(L.db) == 0);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    lclose(&L);
    printf("  ticket: jr_serial let go of and asked for again at once: the settle waiting at its gate went first\n");
}

/* lw_leave lets go of jr_serial by what lw_enter decided, never by db->jr again: db->jr is set by eng_leader_attach
 * while the engine's threads run, so a large write may enter without it and leave with it, or (here, simulated) the
 * other way round. A turn never let go of would make every later large write, drop and settle wait forever; a turn
 * let go of twice (serving past next) too. A let-go without a turn is ignored, counted and logged */
static bool jr_balanced(eng *db, uint64_t unheld)
{
    pthread_mutex_lock(&db->jr_serial.mu);
    bool ok = db->jr_serial.next == db->jr_serial.serving && !db->jr_serial.held && db->jr_serial.unheld == unheld;
    if (!ok)
        fprintf(stderr, "jr_serial: next %llu serving %llu held %d unheld %llu (wanted %llu)\n",
                (unsigned long long)db->jr_serial.next, (unsigned long long)db->jr_serial.serving,
                (int)db->jr_serial.held, (unsigned long long)db->jr_serial.unheld, (unsigned long long)unheld);
    pthread_mutex_unlock(&db->jr_serial.mu);
    return ok;
}
static void test_jrpair(void)
{
    lt L;
    if (!start("jrpair", &L))
        return;
    const struct jr_ops *jr = eng_jr(L.db);
    CHECK(jr != NULL);
    CHECK(jr_balanced(L.db, 0));
    lw_fence f;
    lw_fence_range(&f, L.s[2], DAY0 + 3 * DAY_MS, DAY0 + 4 * DAY_MS);
    f.r = NULL;
    f.r_heap = false;
    lw_enter(L.db, &f); /* took a turn */
    __atomic_store_n(&L.db->jr, NULL, __ATOMIC_RELEASE);
    lw_leave(L.db, &f);
    __atomic_store_n(&L.db->jr, jr, __ATOMIC_RELEASE);
    CHECK(jr_balanced(L.db, 0));
    __atomic_store_n(&L.db->jr, NULL, __ATOMIC_RELEASE);
    lw_enter(L.db, &f); /* no turn */
    __atomic_store_n(&L.db->jr, jr, __ATOMIC_RELEASE);
    lw_leave(L.db, &f);
    CHECK(jr_balanced(L.db, 0));
    /* the guard: a let-go without a turn changes nothing but the count */
    jr_serial_unlock(L.db);
    CHECK(jr_balanced(L.db, 1));
    /* and the next large write and drop of the volume go through */
    CHECK(rows(L.db, L.s[2], 3, 0, 20, 7.0f) == 0);
    CHECK(eng_drop_before(L.db, DAY0 - DAY_MS) == 0);
    CHECK(jr_balanced(L.db, 1));
    CHECK(eng_check(L.db) == 0);
    lclose(&L);
    printf("  jrpair: lw_leave lets go of jr_serial as lw_enter took it, db->jr set or not; a stray let-go ignored\n");
}

/* more late parts at the cut than one marker names beside I (the limit lowered to 3 files here; MK_FILES_MAX in
 * service): INVALID, and nothing is left behind: no marker, the fence and jr_serial left (writes into P go on at once),
 * no part settling, the objects to r7-gc; at the limit (I and Y exactly 4 files of 4) the settle goes through with Y */
static uint32_t TM_S;
static void tm_hook(eng *db, int step)
{
    if (step != ECCOLD_STEP_PUT)
        return;
    for (int k = 0; k < 3; k++) /* level-0 parts of P after the pick: three Y */
        CHECK(rows(db, TM_S, 0, 1000 * k, 20, 3.0f) == 0);
}
/* series s on day 0: the n runs of 20 rows from 1000 k s, value base + i, and nothing else */
static bool holds_runs(eng *db, uint32_t s, int n, float base)
{
    qctx *q = query(db, s, 0);
    bool ok = q->n == (size_t)n * 20;
    for (size_t i = 0; ok && i < q->n; i++)
        ok = q->ts[i] == DAY0 + 1000LL * (1000 * (int64_t)(i / 20) + (int64_t)(i % 20)) &&
             q->v[i] == base + (float)(i % 20);
    if (!ok)
        fprintf(stderr, "series %u: %zu rows, wanted %d runs of 20\n", s, q->n, n);
    free(q);
    return ok;
}
static void test_toomany(void)
{
    lt L;
    if (!start("toomany", &L))
        return;
    make_i(&L);
    TM_S = L.s[1];
    atomic_store(&eccold_test_files_max, 3);
    atomic_store(&CASE_HOOK, tm_hook);
    int rc = settle_key(L.db, KEY);
    atomic_store(&CASE_HOOK, NULL);
    CHECK(rc == TSDB_ERR_INVALID);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == TSDB_ERR_INVALID && c.gated && c.ny == 0 && c.pos == 0);
    pthread_mutex_lock(&L.x.mu);
    CHECK(L.x.cold == NULL); /* no COLD marker was appended */
    pthread_mutex_unlock(&L.x.mu);
    part *all[8];
    size_t na = parts_of(L.db, KEY, all, 8, false);
    CHECK(na == 4);
    pthread_mutex_lock(&L.db->lock);
    for (size_t i = 0; i < na; i++)
        CHECK(!all[i]->settling);
    pthread_mutex_unlock(&L.db->lock);
    unref_all(all, na);
    na = parts_of(L.db, KEY, all, 8, true);
    CHECK(na == 0);
    unref_all(all, na);
    CHECK(chunks_go(&L, 0)); /* nothing names the objects */
    /* the fence and jr_serial were left: a small and a large write into P return at once */
    int64_t t0 = now_ms();
    CHECK(rows(L.db, L.s[2], 0, 100, 1, 5.0f) == 0);
    CHECK(rows(L.db, L.s[2], 0, 200, 20, 6.0f) == 0);
    CHECK(now_ms() - t0 < 2000);
    CHECK(eng_check(L.db) == 0);
    /* at the limit: I and every other part of P (the three Y, s2's large write and its small one, flushed) are as
     * many files as the marker may name */
    CHECK(mt_flush(L.db) == 0);
    na = parts_of(L.db, KEY, all, 8, false);
    unref_all(all, na);
    CHECK(na == 6);
    atomic_store(&eccold_test_files_max, na);
    CHECK(settle_key(L.db, KEY) == 0);
    atomic_store(&eccold_test_files_max, 0);
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.ny == na - 1);
    check_marker(&L, &c, true);
    CHECK(holds_runs(L.db, L.s[1], 3, 3.0f));
    qctx *q = query(L.db, L.s[2], 0);
    CHECK(q->n == 21 && q->ts[0] == DAY0 + 100000 && q->v[0] == 5.0f && q->ts[20] == DAY0 + 1000LL * 219 &&
          q->v[20] == 25.0f);
    free(q);
    CHECK(holds(L.db, L.s[0], 0, 0, 500, 1.0f));
    lclose(&L);
    printf("  toomany: more late parts than one marker names: INVALID, nothing left behind; at the limit: settled\n");
}

/* R9 (E10): degraded settle after settle_wait_max_s with 1 position DOWN (never 2), pre-MK_COLD UP check,
 * positions bitmap, and note_missing hook; kills degtwo, degnoupcheck, degnopositions. */
static atomic_uint DEG_UP_MASK = 0x0fu;
static atomic_uint DEG_NOTED_CNT = 0;
static atomic_uint DEG_NOTED_POS = 99;
static atomic_bool DEG_DROP_PRE_MARKER = false;

static int deg_up_mask_fn(void *c, uint64_t req_epoch, uint32_t probe_mask, uint32_t *up_out, unsigned *npos_out)
{
    (void)c, (void)req_epoch;
    uint32_t u = atomic_load(&DEG_UP_MASK);
    *npos_out = 4;
    *up_out = probe_mask ? (u & probe_mask) : u;
    return 0;
}

static void deg_note_missing_fn(void *c, const uint8_t oid[16], unsigned pos)
{
    (void)c, (void)oid;
    atomic_store(&DEG_NOTED_POS, pos);
    atomic_fetch_add(&DEG_NOTED_CNT, 1);
}

static void deg_pre_marker_hook(eng *db, int step)
{
    (void)db;
    if (step == ECCOLD_STEP_PRE_MARKER && atomic_exchange(&DEG_DROP_PRE_MARKER, false))
        atomic_store(&DEG_UP_MASK, 0x0cu); /* drop written pos 0 (or 1) right before MK_COLD */
}

static void test_degraded(void)
{
    static int seq;
    char root[PATH_MAX / 2], dir[PATH_MAX], st[4][PATH_MAX];
    snprintf(root, sizeof root, "%s/eccold-%d-degraded-%d", S, (int)getpid(), seq++);
    snprintf(dir, sizeof dir, "%s/db", root);
    char cmd[PATH_MAX + 64];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    CHECK(system(cmd) == 0);
    CHECK(mkdir(root, 0755) == 0 && mkdir(dir, 0755) == 0);
    for (int i = 0; i < 4; i++) {
        snprintf(st[i], sizeof st[i], "%s/st%d", root, i);
        CHECK(mkdir(st[i], 0755) == 0);
    }
    char spec[5 * PATH_MAX];
    snprintf(spec, sizeof spec, "k=2,m=2,dirs=%s:%s:%s:%s,grace_s=%lld", st[0], st[1], st[2], st[3], (long long)GRACE_S);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);

    tsdb_options o;
    opts(&o);
    eng *db = NULL;
    uint32_t s0 = 0;
    CHECK(eng_open(dir, &o, &db) == 0 && db);
    CHECK(eng_series(db, "ds0", TSDB_FLOAT32, &s0) == 0);
    CHECK(eng_close(db) == 0);
    int fd = open(dir, O_RDONLY | O_DIRECTORY);
    CHECK(fd >= 0 && meta_require(fd, true, META_REQ_CLUSTER | META_REQ_REPLICA | META_REQ_EC) == 0);
    if (fd >= 0)
        close(fd);
    {
        char mp[PATH_MAX + 16];
        snprintf(mp, sizeof mp, "%s/META", dir);
        FILE *mf = fopen(mp, "a");
        CHECK(mf && fputs("volume_uuid=6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b\n", mf) >= 0 && fclose(mf) == 0);
    }

    cold_ops dops = coldops_dir;
    dops.stripe_version = w_sv;
    dops.stripe_up_mask = deg_up_mask_fn;
    dops.note_missing = deg_note_missing_fn;

    tier *t = NULL;
    CHECK(tier_open(dir, &o, &t) == 0 && t);
    tier_settings set = {.k = 2, .m = 2, .grace_s = GRACE_S, .keep_s = 3600, .coarse_s = 86400, .cache_mb = 16,
                         .force_s = 3600, .wait_max_s = 1};
    tier_attach a = {.ops = &dops, .make = w_make, .settings = &set};
    tier_want_attach(t, 0, &a);
    db = NULL;
    CHECK(eng_open(dir, &o, &db) == 0 && db);
    tier_want(NULL, 0);

    xport xp;
    memset(&xp, 0, sizeof xp);
    pthread_mutex_init(&xp.mu, NULL);
    struct jr_ops jops = {.ctx = &xp, .admit = xp_admit, .bytes = xp_bytes, .synced = xp_synced, .ship = xp_ship,
                          .wait = xp_wait, .seg_done = xp_seg_done};
    CHECK(eng_leader_attach(db, &jops) == 0);

    CHECK(rows(db, s0, 0, 0, 500, 1.0f) == 0);
    CHECK(eng_optimize(db) == 0);

    /* A. 2 positions DOWN (pos 0 and pos 1): must NEVER settle even past wait_max_s (kills degtwo) */
    atomic_store(&DEG_UP_MASK, 0x0cu);
    CHECK(settle_key(db, KEY) == TSDB_ERR_UNAVAILABLE);
    msleep(1150);
    CHECK(settle_key(db, KEY) == TSDB_ERR_UNAVAILABLE);
    {
        part *ec[4];
        size_t n = parts_of(db, KEY, ec, 4, true);
        CHECK(n == 0);
        unref_all(ec, n);
    }

    /* B. 1 position DOWN (pos 0): waits wait_max_s (1 s), then settles degraded with k'+m-1 bits (kills degnopositions) */
    atomic_store(&DEG_UP_MASK, 0x0eu);
    atomic_store(&DEG_NOTED_CNT, 0);
    atomic_store(&DEG_NOTED_POS, 99);
    int64_t t0 = now_ms();
    CHECK(settle_key(db, KEY) == TSDB_ERR_UNAVAILABLE && now_ms() - t0 < 500);
    eccold_deg_wait *dw = ecsettle_deg_wait(db);
    CHECK(dw && dw->waiting);
    msleep(1100);
    CHECK(settle_key(db, KEY) == 0);
    eccold_cut c;
    eccold_test_last(&c);
    CHECK(c.rc == 0 && c.degraded && c.positions != 0);
    part *ec[4];
    size_t nec = parts_of(db, KEY, ec, 4, true);
    CHECK(nec == 1);
    if (nec == 1) {
        struct ecpart *ep = atomic_load(&ec[0]->ec);
        unsigned npos = (unsigned)ep->rec.k + (unsigned)ep->rec.m;
        uint32_t want = ((1u << npos) - 1u) & ~1u;
        CHECK(ep->rec.positions == want);
        CHECK(__builtin_popcount(ep->rec.positions) == (int)(npos - 1));
    }
    unref_all(ec, nec);
    CHECK(atomic_load(&DEG_NOTED_CNT) == 1 && atomic_load(&DEG_NOTED_POS) == 0);
    CHECK(holds(db, s0, 0, 0, 500, 1.0f));

    /* B2. Rolling outage: pos 0 recovers with NO settle attempt, then pos 1 goes down -> wait clock MUST restart! */
    int64_t key2 = KEY + 2;
    CHECK(rows(db, s0, 2, 0, 500, 200.0f) == 0);
    CHECK(eng_optimize(db) == 0);
    atomic_store(&DEG_UP_MASK, 0x0du); /* pos 0 back, pos 1 down (no settle attempt saw all-UP) */
    t0 = now_ms();
    CHECK(settle_key(db, key2) == TSDB_ERR_UNAVAILABLE && now_ms() - t0 < 500);
    CHECK(dw && dw->waiting);
    msleep(1100);
    CHECK(settle_key(db, key2) == 0);
    CHECK(atomic_load(&DEG_NOTED_CNT) == 2 && atomic_load(&DEG_NOTED_POS) == 1);
    CHECK(holds(db, s0, 2, 0, 500, 200.0f));

    /* C. Pre-MK_COLD UP check: write day 1, keep pos 1 down, drop written pos 0 at ECCOLD_STEP_PRE_MARKER -> aborts */
    int64_t key1 = KEY + 1;
    CHECK(rows(db, s0, 1, 0, 500, 100.0f) == 0);
    CHECK(eng_optimize(db) == 0);
    atomic_store(&DEG_UP_MASK, 0x0du);
    atomic_store(&DEG_DROP_PRE_MARKER, true);
    atomic_store(&CASE_HOOK, deg_pre_marker_hook);
    CHECK(settle_key(db, key1) == TSDB_ERR_UNAVAILABLE);
    atomic_store(&CASE_HOOK, NULL);
    nec = parts_of(db, key1, ec, 4, true);
    CHECK(nec == 0);
    unref_all(ec, nec);

    CHECK(eng_close(db) == 0);
    tier_put(t);
    free(xp.cold);
    pthread_mutex_destroy(&xp.mu);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    CHECK(system(cmd) == 0);
    printf("  degraded: 2 down waits (degtwo); 1 down settles after wait_max_s with k+m-1 (degnopositions); "
           "pre-MK_COLD UP check aborts on drop (degnoupcheck)\n");
}

/* A salvage of lost objects while the ISR is below min_isr: its markers are committed and carried out, no lock is held,
 * and the operator hears "dropped" or "restored" only once the ISR is back, or "outcome unknown" when the leader is
 * deposed instead: the next leader may not hold the markers (mutant salvageanswer: told at once). Day 0's object is in
 * the backup, day 1's is not; without a backup both are dropped. */
typedef struct salv {
    pthread_t th;
    lt *L;
    char broot[PATH_MAX];
    struct bks_obj_entry oe; /* day 0's object in the backup */
    bool backup;
    int rc;
    size_t restored, dropped;
    char why[256];
    union { _Atomic bool done; uint64_t done_word_; };
} salv;
static int salv_pos(void *c, const ec_record *rec, unsigned pos)
{
    (void)c, (void)rec, (void)pos;
    return EC_SALV_DESTROYED;
}
static int salv_lookup(void *c, const uint8_t oid[16], struct bks_obj_entry *oe, uint64_t *id, uint64_t *bp, char *why,
                       size_t wn)
{
    const salv *s = c;
    (void)why, (void)wn;
    if (memcmp(oid, s->oe.oid, 16) != 0)
        return 0;
    *oe = s->oe, *id = 1, *bp = 1;
    return 1;
}
static int salv_prepare(void *c, unsigned *k, unsigned *m, uint64_t *epoch, uint64_t *sv)
{
    *k = 2, *m = 1, *epoch = coldvol_epoch(tier_cold(((lt *)c)->db)), *sv = atomic_load(&SV);
    return 0;
}
static int salv_put(void *c, const uint8_t oid[16], const chunk_geom *g, uint64_t epoch, const chunk_put_src *src,
                    uint64_t *sums)
{
    coldvol *cv = tier_cold(((lt *)c)->db);
    return cv->ops->put_stream(cv->ctx, oid, g, epoch, src, sums);
}
static void *salv_run(void *a)
{
    salv *s = a;
    if (s->backup) {
        struct bkrenc_ops ops = {.prepare = salv_prepare, .put_stream = salv_put, .ctx = s->L};
        struct bkrenc_cfg cfg = {.max_inflight = 1, .cluster_ec = true};
        ec_salvage_backup_report rep;
        s->rc = ec_salvage_from_backup_leader(s->L->db, salv_pos, NULL, salv_lookup, s, s->broot, &ops, &cfg, true, &rep,
                                              s->why, sizeof s->why);
        s->restored = rep.restored, s->dropped = rep.dropped;
        ec_salvage_backup_report_free(&rep);
    } else {
        ec_salvage_report rep;
        s->rc = ec_salvage_leader(s->L->db, salv_pos, NULL, true, &rep, s->why, sizeof s->why);
        s->dropped = rep.nobjs;
        ec_salvage_report_free(&rep);
    }
    atomic_store(&s->done, true);
    return NULL;
}
/* the oid of the one .ec part of `key`, or false when there is none */
static bool ec_oid(eng *db, int64_t key, uint8_t oid[16], char *name, size_t cap)
{
    part *p[4];
    size_t n = parts_of(db, key, p, 4, true);
    CHECK(n <= 1);
    if (n) {
        memcpy(oid, atomic_load(&p[0]->ec)->rec.oid, 16);
        if (name)
            snprintf(name, cap, "%s", p[0]->name);
    }
    unref_all(p, n);
    return n > 0;
}
static void salvage_one(bool backup, bool depose)
{
    lt L;
    if (!start("salvage", &L))
        return;
    make_i(&L);
    CHECK(rows(L.db, L.s[1], 1, 0, 500, 2.0f) == 0 && eng_optimize(L.db) == 0);
    CHECK(settle_key(L.db, KEY) == 0 && settle_key(L.db, KEY + 1) == 0);
    salv s = {.L = &L, .backup = backup};
    uint8_t old1[16], now0[16];
    CHECK(ec_oid(L.db, KEY, s.oe.oid, s.oe.name, sizeof s.oe.name) && ec_oid(L.db, KEY + 1, old1, NULL, 0));
    /* the backup's object is the part as it was before the settle: the settled_ copy */
    char hex[33], settled[128], cmd[4 * PATH_MAX];
    chunk_oid_hex(s.oe.oid, hex);
    snprintf(settled, sizeof settled, "settled_%.*s.part", (int)(strlen(s.oe.name) - 3), s.oe.name);
    CHECK(fsum(L.db, settled, &s.oe.size, &s.oe.xxh64) == 0);
    snprintf(s.broot, sizeof s.broot, "%s/backup", L.root);
    snprintf(cmd, sizeof cmd, "mkdir -p '%s/objects' && cp '%s/%s' '%s/objects/%s.part'", s.broot, L.dir, settled,
             s.broot, hex);
    CHECK(system(cmd) == 0);
    /* every chunk is gone: more positions than m, so both objects are lost */
    snprintf(cmd, sizeof cmd, "find '%s' '%s' '%s' -path '*/s0/*' ! -name EPOCH -type f -delete", L.st[0], L.st[1],
             L.st[2]);
    CHECK(system(cmd) == 0 && chunks(&L) == 0);

    atomic_store(&L.x.held, true);
    pthread_create(&s.th, NULL, salv_run, &s);
    bool worked = false;
    for (int i = 0; i < 4000 && !worked; i++, msleep(5)) {
        uint8_t o[16];
        bool has0 = ec_oid(L.db, KEY, now0, NULL, 0);
        worked = !ec_oid(L.db, KEY + 1, o, NULL, 0) && (backup ? has0 && memcmp(now0, s.oe.oid, 16) != 0 : !has0);
    }
    CHECK(worked);
    msleep(200);
    CHECK(!atomic_load(&s.done)); /* THE CHECK: not answered below min_isr */
    CHECK(eng_flush(L.db) == 0);  /* and nothing that a snapshot or a write needs is held meanwhile */
    jr_serial_lock(L.db);
    jr_serial_unlock(L.db);
    if (depose)
        eng_leader_depose(L.db);
    else
        eng_leader_commit(L.db, ld_last(L.db));
    pthread_join(s.th, NULL);
    CHECK(s.rc == (depose ? TSDB_ERR_INDETERMINATE : 0));
    if (s.rc != 0 && !depose)
        fprintf(stderr, "salvage: %d, %s\n", s.rc, s.why);
    CHECK(s.why[0] == '\0'); /* empty: the server's own "outcome unknown" is what the operator reads */
    CHECK(s.restored == (backup ? 1u : 0u) && s.dropped == (backup ? 1u : 2u));
    CHECK(eng_check(L.db) == 0);
    if (!depose)
        CHECK(backup ? holds(L.db, L.s[0], 0, 0, 500, 1.0f) : holds(L.db, L.s[0], 0, 0, 0, 0.0f));
    atomic_store(&L.x.held, false);
    lclose(&L);
}
static void test_salvage(void)
{
    salvage_one(false, false);
    salvage_one(false, true);
    salvage_one(true, false);
    salvage_one(true, true);
    printf("  salvage: below min_isr the work is done, nothing is held and the operator waits for the answer\n");
}

static void alarm_exit(int sig)
{
    (void)sig;
    static const char m[] = "test_eccold: timed out (a hang)\n";
    if (write(2, m, sizeof m - 1) < 0) {
    }
    _exit(3);
}

int main(int argc, char **argv)
{
    const char *only = NULL, *crash_root = NULL, *power_root = NULL;
    int crash_at = -1;
    snprintf(S, sizeof S, "/tmp");
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            mutant = argv[++i];
        else if (!strcmp(argv[i], "--crash-child") && i + 2 < argc)
            crash_at = atoi(argv[++i]), crash_root = argv[++i];
        else if (!strcmp(argv[i], "--power-child") && i + 1 < argc)
            power_root = argv[++i];
        else if (!strcmp(argv[i], "--case") && i + 1 < argc)
            only = argv[++i];
        else
            snprintf(S, sizeof S, "%s", argv[i]);
    }
    /* the planted bugs of the swap's PPOS records (src/ecapply.c; ppos.h): the children inherit them through the
     * environment, which ppos_open reads */
    if (!strcmp(mutant, "pposswapnone") || !strcmp(mutant, "pposswapafter")) {
        char v[16];
        snprintf(v, sizeof v, "%d", !strcmp(mutant, "pposswapnone") ? PPOS_MUT_SWAPNONE : PPOS_MUT_SWAPAFTER);
        setenv("TSDB_PPOS_MUTANT", v, 1);
    } else if (!strcmp(mutant, "jrbarge")) {
        eng_test_mutant = MUT_JR_BARGE; /* jr_serial a plain mutex again: ticket must fail */
    } else if (!strcmp(mutant, "salvageanswer")) {
        eng_test_mutant = MUT_LEADER_SALVAGE_ANSWER; /* a salvage answered at the commit point: salvage must fail */
    } else if (!strcmp(mutant, "leaderkeptunpub")) {
        eng_test_mutant = MUT_LEADER_KEPT_UNPUB; /* RSTATE.kept ignores unpublished COLD/COMMIT: coldkept must fail */
    } else if (strcmp(mutant, "none")) {
        int m = eccold_mutant_parse(mutant);
        if (m < 0) {
            fprintf(stderr, "test_eccold: unknown mutant %s\n", mutant);
            return 2;
        }
        eccold_mutant = m;
    }
    signal(SIGALRM, alarm_exit);
    alarm(240);
    meta_cluster_open_allow(true);
    WRAP = coldops_dir; /* the directory ops, with DOWN and the stripe version the test sets */
    WRAP.all_up = w_all_up;
    WRAP.stripe_version = w_sv;
    atomic_store(&eccold_test_hook, hook);
    leader_test_marker_hook = eccold_after_append; /* as tsdbd's repld.c: eccold_marker_hook right after the append */
    if (crash_root)
        return crash_child(crash_at, crash_root);
    if (power_root)
        return power_child(power_root);
    char self[PATH_MAX];
    ssize_t sl = readlink("/proc/self/exe", self, sizeof self - 1);
    self[sl > 0 ? sl : 0] = '\0';
    char *slash = strrchr(self, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - self) : 1, slash ? self : ".");
    printf("test_eccold%s%s\n", strcmp(mutant, "none") ? ": mutant " : "", strcmp(mutant, "none") ? mutant : "");
    struct {
        const char *name;
        void (*fn)(void);
    } cases[] = {{"cut", test_cut},       {"rotate", test_rotate}, {"gate", test_gate},
                 {"wait", test_wait},     {"down", test_down},     {"ttl", test_ttl},
                 {"depose", test_depose}, {"concurrent", test_concurrent}, {"policy", test_policy},
                 {"swapfail", test_swapfail}, {"deposeappend", test_deposeappend}, {"crash", test_crash},
                 {"drop", test_drop},     {"indexfail", test_indexfail}, {"ymerging", test_ymerging},
                 {"swappower", test_swappower}, {"toomany", test_toomany}, {"turns", test_turns},
                 {"ticket", test_ticket}, {"jrpair", test_jrpair}, {"degraded", test_degraded},
                 {"ybelow", test_ybelow}, {"salvage", test_salvage},
                 {"coldkept", test_coldkept}, {"coldsyncfail", test_coldsyncfail}};
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++)
        if (!only || !strcmp(only, cases[i].name))
            cases[i].fn();
    if (failures) {
        fprintf(stderr, "test_eccold: %d failures\n", failures);
        return 1;
    }
    printf("test_eccold: ok\n");
    return 0;
}
#endif
