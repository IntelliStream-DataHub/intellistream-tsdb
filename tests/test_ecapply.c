/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * A replica's apply of a committed MK_COLD (src/ecapply.c, r8h; design-cluster-data.md 2.3 step 6, the R8 plan's D5,
 * D6, D8) and the leader's side of it (the swap's RSTATE record, ecapply_cold_decide). The leader is test_eccold's: an
 * engine with a jr_ops of the test's own on a requires=cluster,replica,ec volume with a tier of three directory stores;
 * every byte it hands to the transport and every file it ships is recorded. A replica is a second directory with the
 * same series and the leader's META (its vuuid), opened with eng_open_replica on the leader's stores once the leader is
 * closed (the stores are flock'ed); the recorded log is appended, the files staged and the log applied.
 *
 * Cases: apply (the .ec part and Y listed, Y above it, the replica's own parts of P retired as settled_, the rows of P
 * unchanged, an overwrite in Y still winning; rows of another day written at the cut and after the marker, in the
 * marker's segment, survive a crash after the apply: the replay); above (a part of P with ppos above Z: TSDB_ERR_CORRUPT,
 * nothing renamed, DIVERGED, still after a restart; norecord: the same for a part with no PPOS record); multi (two
 * objects whose rows overlap and three Y, the marker listing them in reverse: numbered by the leader's blocks;
 * ecapply_cold_decide on that listing); twice (a second COLD of a settled key: the first .ec part kept, the second
 * above it); tamper (a marker whose Z is not the object records', with one object's .ec file named twice, or with a
 * damaged Y header check: refused, nothing listed); dropped (P dropped by the replica between the staging and the
 * intent: nothing listed, nothing retired); merging (a merge of the replica's own parts of P held across the apply: its
 * output retired, never listed); leader (a leader killed after its swap, or after the swap's intent and
 * before its renames, reopened as a replica: the COLD replayed is not applied again, every oid listed once, the .ec's
 * PPOS record there; or two COLDs and a clean close: the first's `done` is not lost under the second's `doing`); badft
 * (a COLD whose F is not below its own segment, through the seam ecapply_test_ft: TSDB_ERR_CORRUPT, nothing listed);
 * leaderpower (crashfs: the leader's power fails once its COLD marker committed, before the swap; reopened as a replica
 * it carries the COLD out from the stage_ links jr_cold made durable); power (crashfs power loss at every step of the
 * apply: the old parts or the new set, then the apply ends with the new set); recover (a durable v5 intent with nothing
 * renamed: rolled forward; with a temporary gone: rolled back and applied again; with an own part gone: rolled back,
 * DIVERGED); recpower (crashfs power loss at every step of the open that rolls a cut apply forward: it stands);
 * digest (r8j: the retired copies held until the DIGEST, its job file loaded at an open and MATCHED; a copy whose
 * rows differ: DIVERGED).
 *
 * Planted bugs (--mutant NAME, ecapply.h): ycold ecabovey pposignored v5nodirsync coldnoflushthrough leaderswapnors
 * pposafterswap mergekept notfoundzero noorder checkz seenskip noyhcheck decidesome recrollmissing recnodiverge
 * recnodirsync; r8j's digestnocompare (ecdigest.h) fails its digest case.
 * the Makefile requires each to fail this test. An alarm ends a hung run with status 3.
 */
#define _GNU_SOURCE
#include "internal.h"
#include "chunk.h"
#include "coldops.h"
#include "tier.h"
#include "settle.h"
#include "ecpart.h"
#include "ecskip.h"
#include "ecgc.h"
#include "eccold.h"
#include "ecapply.h"
#include "feed.h"
#include "marker.h"
#include "ecswap.h"
#include "replica.h"
#include "ppos.h"
#include "ecdigest.h"
#include "eckeep.h"
#include "ecunsettle.h"
#include "snapshot.h"

#include <dirent.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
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
    printf("test_ecapply: skipped (built without TSDB_EC)\n");
    return 0;
}
#else

struct eng;
static void rx_bytes(void *ctx, struct eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len,
                     uint64_t first, uint64_t last);
static int rx_ship(void *ctx, struct eng *db, const char *name, const char *mname, uint64_t size);

#define DAY_MS 86400000LL
#define T0 1700000000000LL
#define DAY0 ((T0 / DAY_MS) * DAY_MS)
#define KEY (DAY0 / DAY_MS)                 /* partition_classes 0: the key is the day */
#define CLK (DAY0 + 10 * DAY_MS)            /* the engine's clock: P ended 9 days ago */
#define GRACE_S (30 * 86400LL)              /* the settle thread never picks a key by itself */
#define QMAX 8192

static char S[PATH_MAX / 4];
static const char *mutant = "none";
static int open_mutant; /* eng_test_mutant as --mutant set it (sharedy sets another for a moment) */

static int64_t clock_fn(void *arg)
{
    (void)arg;
    return CLK;
}

static int64_t __attribute__((unused)) now_ms(void)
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
    _Atomic bool manual; /* only the test moves the commit point */
    _Atomic bool depose_on_unsettle; /* depose leader when MK_UNSETTLE hits WAL without advancing commit */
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
static int xp_admit(void *ctx, eng *db, uint64_t fno, uint32_t span)
{
    xport *x = ctx;
    (void)db;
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
        if (wr.kind == WAL_KIND_MARKER && wr.mtype == MK_UNSETTLE && atomic_load(&x->depose_on_unsettle)) {
            eng_leader_depose(db);
            return;
        }
        at += sz;
    }
    if (!atomic_load(&x->manual))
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
static bool __attribute__((unused)) admitted_marker(xport *x, uint64_t pos)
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
    snprintf(root, sizeof root, "%s/ecapply-%d-%s-%d", S, (int)getpid(), what, seq++);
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
    /* Every case drives eng_settle / eng_reencode by hand; stop background settle workers so they cannot race. */
    ecsettle_tier_quiesce(L->t);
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
    L->ops = (struct jr_ops){.ctx = &L->x, .ship = rx_ship, .wait = xp_wait, .seg_done = xp_seg_done,
                             .admit = xp_admit, .bytes = rx_bytes, .synced = xp_synced};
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

static size_t retired_names(const char *dir, char (*out)[256], size_t cap);

/* The settle's kept source was compared with its object: until then the key is no candidate for a re-encode, and the
 * thread that does it may come late */
static void settled_checked(lt *L)
{
    char s0[8][256];
    size_t n = retired_names(L->dir, s0, 8);
    CHECK(n == 1 && eckeep_test_wait(L->db, s0[0], 20000) == ECKEEP_MATCHED);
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
static bool __attribute__((unused)) chunks_go(lt *L, int want)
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

/* ------------------------------------------------------------ the recorded log and shipped files */

typedef struct lrec {
    uint64_t seq, off;
    uint8_t *b;
    size_t n;
} lrec;
typedef struct srec {
    char m[128];
    uint8_t *b;
    size_t n;
} srec;
static pthread_mutex_t RMU = PTHREAD_MUTEX_INITIALIZER;
static lrec *LOG;
static size_t NLOG, CLOG;
static srec *SHIP;
static size_t NSHIP, CSHIP;
static uint64_t LAST; /* the last position handed over */

static void rec_reset(void)
{
    for (size_t i = 0; i < NLOG; i++)
        free(LOG[i].b);
    for (size_t i = 0; i < NSHIP; i++)
        free(SHIP[i].b);
    NLOG = NSHIP = 0;
    LAST = 0;
}

static void rx_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                     uint64_t last)
{
    pthread_mutex_lock(&RMU);
    if (NLOG == CLOG) {
        CLOG = CLOG ? 2 * CLOG : 64;
        LOG = realloc(LOG, CLOG * sizeof *LOG);
    }
    uint8_t *b = malloc(len ? len : 1);
    memcpy(b, buf, len);
    LOG[NLOG++] = (lrec){.seq = seq, .off = off, .b = b, .n = len};
    if (last > LAST)
        LAST = last;
    pthread_mutex_unlock(&RMU);
    xp_bytes(ctx, db, seq, off, buf, len, first, last);
}

static int rx_ship(void *ctx, eng *db, const char *name, const char *mname, uint64_t size)
{
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    uint8_t *b = malloc(size ? size : 1);
    ssize_t got = fd >= 0 ? pread(fd, b, size, 0) : -1;
    if (fd >= 0)
        close(fd);
    CHECK(got == (ssize_t)size);
    pthread_mutex_lock(&RMU);
    if (NSHIP == CSHIP) {
        CSHIP = CSHIP ? 2 * CSHIP : 16;
        SHIP = realloc(SHIP, CSHIP * sizeof *SHIP);
    }
    SHIP[NSHIP] = (srec){.b = b, .n = size};
    snprintf(SHIP[NSHIP].m, sizeof SHIP[NSHIP].m, "%s", mname);
    NSHIP++;
    pthread_mutex_unlock(&RMU);
    return xp_ship(ctx, db, name, mname, size);
}

/* ------------------------------------------------------------ a replica */

typedef struct rt {
    char dir[PATH_MAX];
    tier *t;
    eng *db;
} rt;

/* the leader closed (not removed: its stores and directory stay) */
static void lstop(lt *L)
{
    if (L->db)
        eng_close(L->db);
    if (L->t)
        tier_put(L->t);
    L->db = NULL;
    L->t = NULL;
    free(L->x.cold);
    L->x.cold = NULL;
}

static bool copy_file(const char *from, const char *to)
{
    char cmd[5 * PATH_MAX];
    snprintf(cmd, sizeof cmd, "cp '%s' '%s.tmp' && mv '%s.tmp' '%s'", from, to, to, to);
    return system(cmd) == 0;
}

/* the replica's directory: the leader's series (same names, same order: same local ids) and the leader's META (its
 * requires= and the vuuid its tier attach wrote): call with the leader open once */
static void make_replica(lt *L, rt *R)
{
    memset(R, 0, sizeof *R);
    snprintf(R->dir, sizeof R->dir, "%s/rep", L->root);
    CHECK(mkdir(R->dir, 0755) == 0);
    tsdb_options o;
    opts(&o);
    eng *db = NULL;
    CHECK(eng_open(R->dir, &o, &db) == 0);
    if (db) {
        for (int i = 0; i < 8; i++) {
            char nm[16];
            uint32_t id = 0;
            snprintf(nm, sizeof nm, "s%d", i);
            CHECK(eng_series_ex(db, nm, TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &id) == 0 && id == (uint32_t)i);
        }
        CHECK(eng_close(db) == 0);
    }
    char a[PATH_MAX + 8], b[PATH_MAX + 8];
    snprintf(a, sizeof a, "%s/META", L->dir);
    snprintf(b, sizeof b, "%s/META", R->dir);
    CHECK(copy_file(a, b));
}

/* the replica in dir on the leader's stores (the leader must be closed) */
static int ropen(lt *L, rt *R, uint64_t floor)
{
    tsdb_options o;
    opts(&o);
    int rc = tier_open(R->dir, &o, &R->t);
    if (rc)
        return rc;
    ecsettle_tier_quiesce(R->t);
    tier_attach a = {.ops = &WRAP, .make = w_make, .settings = &L->set};
    tier_want_attach(R->t, 0, &a);
    rc = eng_open_replica(R->dir, &o, floor, &R->db);
    tier_want(NULL, 0);
    if (rc) {
        fprintf(stderr, "the replica %s did not open (%d)\n", R->dir, rc);
        tier_put(R->t);
        R->t = NULL;
        R->db = NULL;
    }
    return rc;
}

static void rstop(rt *R)
{
    if (R->db)
        eng_close(R->db);
    if (R->t)
        tier_put(R->t);
    R->db = NULL;
    R->t = NULL;
}

/* the recorded log appended, the shipped files staged, synced, applied through upto */
static int feed(rt *R, uint64_t upto)
{
    int rc = 0;
    for (size_t i = 0; rc == 0 && i < NLOG; i++)
        if ((rc = replica_append(R->db, LOG[i].seq, LOG[i].off, LOG[i].b, LOG[i].n)) != 0)
            fprintf(stderr, "replica_append %zu (seq %" PRIu64 " off %" PRIu64 "): %d\n", i, LOG[i].seq, LOG[i].off,
                    rc);
    for (size_t i = 0; rc == 0 && i < NSHIP; i++)
        if ((rc = replica_stage(R->db, SHIP[i].m, SHIP[i].b, SHIP[i].n)) != 0)
            fprintf(stderr, "replica_stage %s: %d\n", SHIP[i].m, rc);
    if (rc == 0 && (rc = replica_sync(R->db)) != 0)
        fprintf(stderr, "replica_sync: %d\n", rc);
    if (rc == 0)
        rc = replica_apply(R->db, upto);
    return rc;
}

/* names in dir that begin with prefix */
static int count_names(const char *dir, const char *prefix)
{
    int n = 0;
    DIR *d = opendir(dir);
    struct dirent *de;
    while (d && (de = readdir(d)) != NULL)
        n += strncmp(de->d_name, prefix, strlen(prefix)) == 0;
    if (d)
        closedir(d);
    return n;
}
static int settled_of_key(const char *dir)
{
    char pre[64];
    snprintf(pre, sizeof pre, "settled_p%" PRId64 "_", (int64_t)KEY);
    return count_names(dir, pre);
}

/* ------------------------------------------------------------ the leader's workload */

static _Atomic bool W_CUT; /* the settle's cut step writes rows of s1 into day 1 (the marker's segment) */
static _Atomic bool MARKER_EXIT; /* leaderpower's child: exit() (crashfs: the power fails) once the marker committed */
static void step_hook(eng *db, int step)
{
    if (step == ECCOLD_STEP_CUT && atomic_load(&W_CUT))
        CHECK(rows(db, 1, 1, 100, 3, 300.0f) == 0);
    if (step == ECCOLD_STEP_MARKER && atomic_load(&MARKER_EXIT)) {
        fflush(NULL);
        exit(99); /* not _exit: crashfs's destructor drops what was not synced */
    }
}

/* P: I (500 rows of s0 from 0 s, value 1 + i, a level-1 part), then in the memtable two of them overwritten (900, 901)
 * and 5 rows from 1000 s (100 + i): the cut flushes them into Y. Day 1: s1's 3 rows from 0 s (200 + i) before the cut
 * (flushed with it, a part of their own), with `full` 3 from 100 s written at the cut (300 + i) and 3 from 200 s after
 * the marker (400 + i): those two in the marker's segment. */
static void workload(lt *L, eccold_cut *c, bool full)
{
    make_i(L);
    CHECK(rows(L->db, L->s[0], 0, 0, 2, 900.0f) == 0);
    CHECK(rows(L->db, L->s[0], 0, 1000, 5, 100.0f) == 0);
    CHECK(rows(L->db, L->s[1], 1, 0, 3, 200.0f) == 0);
    atomic_store(&W_CUT, full);
    CHECK(settle_key(L->db, KEY) == 0);
    atomic_store(&W_CUT, false);
    eccold_test_last(c);
    CHECK(c->rc == 0 && c->nobjs == 1 && c->ny == 1);
    if (full)
        CHECK(rows(L->db, L->s[1], 1, 200, 3, 400.0f) == 0);
}

/* the answers the workload's rows must give */
static bool p_holds(eng *db)
{
    qctx *q = query(db, 0, 0);
    bool ok = q->n == 505;
    for (size_t i = 0; ok && i < 505; i++) {
        int64_t t = i < 500 ? (int64_t)i : 1000 + (int64_t)(i - 500);
        float v = i < 2 ? 900.0f + (float)i : i < 500 ? 1.0f + (float)i : 100.0f + (float)(i - 500);
        ok = q->ts[i] == DAY0 + 1000LL * t && q->v[i] == v;
        if (!ok)
            fprintf(stderr, "P row %zu: %" PRId64 " %g, wanted %" PRId64 " %g\n", i, q->ts[i], q->v[i],
                    (int64_t)(DAY0 + 1000LL * t), v);
    }
    if (q->n != 505)
        fprintf(stderr, "P: %zu rows, wanted 505\n", q->n);
    free(q);
    return ok;
}
static bool d1_holds(eng *db, bool full)
{
    qctx *q = query(db, 1, 1);
    size_t want = full ? 9 : 3;
    bool ok = q->n == want;
    for (size_t i = 0; ok && i < want; i++) {
        int64_t t = (int64_t)(i / 3) * 100 + (int64_t)(i % 3);
        float v = 200.0f + 100.0f * (float)(i / 3) + (float)(i % 3);
        ok = q->ts[i] == DAY0 + DAY_MS + 1000LL * t && q->v[i] == v;
    }
    if (!ok)
        fprintf(stderr, "day 1: %zu rows, wanted %zu\n", q->n, want);
    free(q);
    return ok;
}

/* what the replica must list after the apply: the .ec part, Y above it, nothing else of P */
static void check_listed(eng *db, const char *what)
{
    part *ec[8], *rest[8];
    size_t ne = parts_of(db, KEY, ec, 8, true), nr = parts_of(db, KEY, rest, 8, false);
    CHECK(ne == 1 && nr == 1);
    if (ne != 1 || nr != 1)
        fprintf(stderr, "%s: P lists %zu .ec parts and %zu others, wanted 1 and 1 (Y)\n", what, ne, nr);
    if (ne == 1 && nr == 1) {
        CHECK(ec[0]->max_block < rest[0]->min_block); /* Y above the .ec part */
        uint64_t pp = 0;
        CHECK(ppos_of(db, ec[0]->name, &pp) == 0 && pp != PPOS_UNKNOWN);
    }
    unref_all(ec, ne);
    unref_all(rest, nr);
}

/* ------------------------------------------------------------ apply: the replica, a crash after the apply, the replay */

static int child_status(pid_t pid)
{
    int ws = 0;
    if (pid <= 0 || waitpid(pid, &ws, 0) != pid)
        return -1;
    return WIFEXITED(ws) ? WEXITSTATUS(ws) : 128 + (WIFSIGNALED(ws) ? WTERMSIG(ws) : 0);
}

static void test_apply(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("apply", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, true);
    CHECK(p_holds(L.db) && d1_holds(L.db, true));
    uint64_t last = LAST;
    lstop(&L);
    fflush(NULL);
    pid_t pid = fork(); /* no engine open here: the child opens the replica, applies and dies without a close */
    if (pid == 0) {
        failures = 0;
        if (ropen(&L, &R, 0) != 0)
            _exit(2);
        int rc = feed(&R, last);
        CHECK(rc == 0);
        if (rc)
            fprintf(stderr, "apply: the replica's apply: %d\n", rc);
        CHECK(replica_applied_end(R.db) == last);
        check_listed(R.db, "apply");
        CHECK(settled_of_key(R.dir) >= 1);
        CHECK(p_holds(R.db) && d1_holds(R.db, true));
        CHECK(eng_check(R.db) == 0);
        fflush(NULL);
        _exit(failures ? 1 : 0);
    }
    int st = child_status(pid);
    CHECK(st == 0);
    if (st != 0)
        fprintf(stderr, "apply: the child's status %d\n", st);
    /* the replay after the crash: the rows of the marker's segment come back from the WAL */
    if (ropen(&L, &R, last) == 0) {
        CHECK(replica_apply(R.db, last) == 0);
        check_listed(R.db, "apply after the crash");
        CHECK(p_holds(R.db) && d1_holds(R.db, true));
        CHECK(settled_of_key(R.dir) >= 1);
        CHECK(count_names(R.dir, "txn_") == 0);
        rstop(&R);
    } else {
        CHECK(0);
    }
    /* and after a clean close */
    if (ropen(&L, &R, last) == 0) {
        check_listed(R.db, "apply after a close");
        CHECK(p_holds(R.db) && d1_holds(R.db, true));
        rstop(&R);
    } else {
        CHECK(0);
    }
    lclose(&L);
    printf("  apply: .ec and Y listed (Y above), own parts settled_, rows of P and of the marker's segment after a "
           "crash\n");
}

/* ------------------------------------------------------------ above: a part of P with ppos above Z */

static void above_case(const char *what, bool norecord)
{
    lt L;
    rt R;
    rec_reset();
    if (!start(what, &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t last = LAST, cpos = L.x.cold_fno;
    lstop(&L);
    CHECK(cpos > 0 && cpos == c.pos);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, cpos - 1) == 0);
    /* planted: one of the replica's own parts of P says it came after Z (a gate that failed), or has no record at all
     * (a listing path that forgot it: ppos_of then answers 0, which must count as unknown, above Z) */
    part *own[8];
    static char hidden[96];
    size_t no = parts_of(R.db, KEY, own, 8, false);
    CHECK(no >= 1);
    if (no >= 1 && norecord) {
        snprintf(hidden, sizeof hidden, "%s", own[0]->name);
        atomic_store(&ppos_test_hide, hidden);
    } else if (no >= 1) {
        const char *nm[1] = {own[0]->name};
        pthread_mutex_lock(&R.db->publish_lock);
        CHECK(ppos_record(R.db, nm, 1, c.z + 1) == 0);
        pthread_mutex_unlock(&R.db->publish_lock);
    }
    unref_all(own, no);
    int rc = replica_apply(R.db, last);
    atomic_store(&ppos_test_hide, NULL);
    CHECK(rc != 0);
    CHECK(atomic_load(&R.db->diverged));
    part *ec[8], *rest[8];
    size_t ne = parts_of(R.db, KEY, ec, 8, true);
    CHECK(ne == 0);
    unref_all(ec, ne);
    size_t nr = parts_of(R.db, KEY, rest, 8, false);
    CHECK(nr >= no); /* nothing retired (the flush through F may have added one) */
    unref_all(rest, nr);
    CHECK(settled_of_key(R.dir) == 0);
    CHECK(count_names(R.dir, "txn_") == 0);
    rstop(&R);
    /* a restart: still DIVERGED */
    if (ropen(&L, &R, cpos - 1) == 0) {
        CHECK(atomic_load(&R.db->diverged));
        ne = parts_of(R.db, KEY, ec, 8, true);
        CHECK(ne == 0);
        unref_all(ec, ne);
        rstop(&R);
    } else {
        CHECK(0);
    }
    lclose(&L);
    printf("  %s: a part of P %s: refused, nothing renamed, DIVERGED also after a restart\n", what,
           norecord ? "with no PPOS record" : "above Z");
}
static void test_above(void)
{
    above_case("above", false);
    above_case("norecord", true);
}

/* ------------------------------------------------------------ multi, twice, tamper: several objects and Y parts */

/* the value series 0 holds at t s of day 0 after workload `m` (false: no row there) */
enum { RW_ONE, RW_MULTI, RW_TWICE };
static bool want_row(int m, int64_t t, float *v)
{
    if (!((t >= 0 && t < 500) || (t >= 1000 && t < 1005) || (m == RW_TWICE && t >= 2000 && t < 2020)))
        return false;
    if (t >= 2000)
        *v = 9000.0f + (float)(t - 2000);
    else if (t >= 1000)
        *v = 100.0f + (float)(t - 1000);
    else if (t < 2)
        *v = 900.0f + (float)t;
    else if (m == RW_TWICE && t >= 300 && t < 400)
        *v = 8000.0f + (float)(t - 300);
    else if (m == RW_MULTI && t >= 240 && t < 260)
        *v = 7000.0f + (float)(t - 240);
    else if (m == RW_MULTI && t >= 150 && t < 250)
        *v = 6000.0f + (float)(t - 150);
    else if (m == RW_MULTI && t >= 100 && t < 200)
        *v = 5000.0f + (float)(t - 100);
    else
        *v = 1.0f + (float)t;
    return true;
}
static bool rows_hold(eng *db, int m, const char *what)
{
    qctx *q = query(db, 0, 0);
    bool ok = q->n != SIZE_MAX;
    size_t i = 0;
    for (int64_t t = 0; ok && t < 2100; t++) {
        float v;
        if (!want_row(m, t, &v))
            continue;
        ok = i < q->n && q->ts[i] == DAY0 + 1000LL * t && q->v[i] == v;
        if (!ok)
            fprintf(stderr, "%s: row %zu is %s, wanted %" PRId64 " s at %g\n", what, i, i < q->n ? "another" : "missing",
                    t, v);
        i++;
    }
    if (ok && i != q->n) {
        ok = false;
        fprintf(stderr, "%s: %zu rows, wanted %zu\n", what, q->n, i);
    }
    free(q);
    return ok;
}
/* P lists wec .ec parts and wrest others (-1: any), every .ec part below every other part */
static void listed_n(eng *db, const char *what, size_t wec, int wrest)
{
    part *ec[8], *rest[8];
    size_t ne = parts_of(db, KEY, ec, 8, true), nr = parts_of(db, KEY, rest, 8, false);
    bool ok = ne == wec && (wrest < 0 || nr == (size_t)wrest);
    for (size_t i = 0; i < ne; i++)
        for (size_t j = 0; j < nr; j++)
            ok &= ec[i]->max_block < rest[j]->min_block;
    CHECK(ok);
    if (!ok)
        fprintf(stderr, "%s: P lists %zu .ec parts and %zu others, wanted %zu and %d, the .ec parts below\n", what, ne,
                nr, wec, wrest);
    unref_all(ec, ne);
    unref_all(rest, nr);
}

/* I of two level-1 parts, A (make_i) and B over A's rows 100-199 (5000 + i: B was rewritten alone while A was held
 * settling, a barrier), then Y: C over 150-249 (6000 + i), D over 240-259 (7000 + i), two parts inserts wrote, and the
 * memtable's rows (900, 901 at 0, 1 s; 100 + i from 1000 s), flushed at the cut. Each overlap is one only the leader's
 * order of the objects, and of Y above them, gets right. The marker as `tm` makes it. */
static void workload_multi(lt *L, eccold_cut *c, int tm)
{
    int64_t key = KEY;
    make_i(L);
    part *a[4];
    size_t na = parts_of(L->db, KEY, a, 4, false);
    CHECK(na == 1);
    pthread_mutex_lock(&L->db->lock);
    for (size_t i = 0; i < na; i++)
        a[i]->settling = true;
    pthread_mutex_unlock(&L->db->lock);
    CHECK(rows(L->db, L->s[0], 0, 100, 100, 5000.0f) == 0);
    CHECK(eng_optimize_keys(L->db, &key, 1) == 0);
    pthread_mutex_lock(&L->db->lock);
    for (size_t i = 0; i < na; i++)
        a[i]->settling = false;
    pthread_mutex_unlock(&L->db->lock);
    unref_all(a, na);
    CHECK(rows(L->db, L->s[0], 0, 150, 100, 6000.0f) == 0);
    CHECK(rows(L->db, L->s[0], 0, 240, 20, 7000.0f) == 0);
    CHECK(rows(L->db, L->s[0], 0, 0, 2, 900.0f) == 0);
    CHECK(rows(L->db, L->s[0], 0, 1000, 5, 100.0f) == 0);
    part *all[8];
    size_t n = parts_of(L->db, KEY, all, 8, false), lv = 0;
    for (size_t i = 0; i < n; i++)
        lv += all[i]->level > 0;
    unref_all(all, n);
    CHECK(n == 4 && lv == 2);
    if (n != 4 || lv != 2)
        fprintf(stderr, "multi: P has %zu parts, %zu of them merged, wanted 4 and 2\n", n, lv);
    atomic_store(&eccold_test_marker, tm);
    CHECK(settle_key(L->db, KEY) == 0);
    atomic_store(&eccold_test_marker, ECCOLD_TM_NONE);
    eccold_test_last(c);
    CHECK(c->rc == 0 && c->nobjs == 2 && c->ny == 3);
    if (c->nobjs != 2 || c->ny != 3)
        fprintf(stderr, "multi: the COLD has %u objects and %u Y parts, wanted 2 and 3\n", (unsigned)c->nobjs,
                (unsigned)c->ny);
}

/* Two objects and three Y in a marker that lists them in reverse: the replica numbers them by the leader's blocks.
 * The decision of a replayed COLD on that listing: both oids done, one of them damage, none not done. */
static void test_multi(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("multi", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload_multi(&L, &c, ECCOLD_TM_REVERSE);
    CHECK(rows_hold(L.db, RW_MULTI, "multi: the leader"));
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, last) == 0);
    listed_n(R.db, "multi", 2, 3);
    CHECK(rows_hold(R.db, RW_MULTI, "multi: the replica"));
    part *ec[4];
    size_t ne = parts_of(R.db, KEY, ec, 4, true);
    if (ne == 2) {
        uint8_t o[3 * MK_OID];
        memcpy(o, atomic_load(&ec[0]->ec)->rec.oid, MK_OID);
        memcpy(o + MK_OID, atomic_load(&ec[1]->ec)->rec.oid, MK_OID);
        memset(o + 2 * MK_OID, 0xa5, MK_OID);
        CHECK(ecapply_cold_decide(R.db, KEY, o, 2) == 1);
        CHECK(ecapply_cold_decide(R.db, KEY, o + MK_OID, 2) == TSDB_ERR_CORRUPT); /* one listed, one not */
        CHECK(ecapply_cold_decide(R.db, KEY, o + 2 * MK_OID, 1) == 0);
    }
    unref_all(ec, ne);
    rstop(&R);
    if (ropen(&L, &R, last) == 0) {
        listed_n(R.db, "multi after a close", 2, 3);
        CHECK(rows_hold(R.db, RW_MULTI, "multi after a close"));
        rstop(&R);
    } else {
        CHECK(0);
    }
    lclose(&L);
    printf("  multi: two objects and three Y in reverse marker order, numbered by the leader's blocks; decide\n");
}

/* A second COLD of a settled key (E6: late rows settle as a further object): the replica keeps the first .ec part,
 * lists the second above it, and the rows the second carries win */
static void test_twice(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("twice", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c, c2;
    int64_t key = KEY;
    workload(&L, &c, false);
    CHECK(rows(L.db, L.s[0], 0, 300, 100, 8000.0f) == 0);
    CHECK(rows(L.db, L.s[0], 0, 2000, 20, 9000.0f) == 0);
    CHECK(eng_optimize_keys(L.db, &key, 1) == 0); /* Y and the two inserts above the .ec part, a level-1 part */
    CHECK(settle_key(L.db, KEY) == 0);
    eccold_test_last(&c2);
    CHECK(c2.rc == 0 && c2.nobjs == 1 && c2.pos > c.pos);
    CHECK(rows_hold(L.db, RW_TWICE, "twice: the leader"));
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, last) == 0);
    for (int pass = 0; pass < 2; pass++) {
        const char *what = pass ? "twice after a close" : "twice";
        part *ec[4];
        size_t ne = parts_of(R.db, KEY, ec, 4, true);
        CHECK(ne == 2);
        if (ne != 2)
            fprintf(stderr, "%s: P lists %zu .ec parts, wanted 2\n", what, ne);
        else
            CHECK(memcmp(atomic_load(&ec[0]->ec)->rec.oid, atomic_load(&ec[1]->ec)->rec.oid, MK_OID) != 0);
        unref_all(ec, ne);
        listed_n(R.db, what, 2, -1);
        CHECK(rows_hold(R.db, RW_TWICE, what));
        rstop(&R);
        if (pass == 0 && ropen(&L, &R, last) != 0) {
            CHECK(0);
            break;
        }
    }
    lclose(&L);
    printf("  twice: a second COLD of the key keeps the first .ec part and lists its object above it\n");
}

/* sharedy's leader while its second COLD is on its way: SY_FAIL: Y cannot be linked (its name is gone for a moment);
 * SY_DROP: the first COLD's segment goes between the second one's links and its marker; SY_NOTED: the second one's own
 * segment goes as soon as its marker is in the log */
enum { SY_NONE, SY_FAIL, SY_DROP, SY_NOTED };
static int sy_mode;
static uint64_t sy_pos;
static char sy_name[64];
static int sy_ship(void *ctx, eng *db, const char *name, const char *mname, uint64_t size)
{
    int rc = rx_ship(ctx, db, name, mname, size);
    if (sy_mode == SY_FAIL && !strcmp(name, mname) && part_file_name(name)) { /* Y: a listed part, by its own name */
        snprintf(sy_name, sizeof sy_name, "%s", name);
        CHECK(renameat(db->dirfd, name, db->dirfd, "sharedy-away") == 0);
    }
    return rc;
}
static int sy_ship_wait(void *ctx, eng *db, int failed)
{
    (void)ctx;
    CHECK((failed != 0) == (sy_mode == SY_FAIL));
    if (sy_mode == SY_FAIL)
        CHECK(sy_name[0] && renameat(db->dirfd, "sharedy-away", db->dirfd, sy_name) == 0);
    if (sy_mode == SY_DROP)
        leader_links_drop(db, sy_pos + 1);
    return 0;
}

static void sy_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                     uint64_t last)
{
    rx_bytes(ctx, db, seq, off, buf, len, first, last);
    const uint64_t pos = ((xport *)ctx)->cold_fno;
    if (sy_mode == SY_NOTED && pos > sy_pos)
        leader_links_drop(db, pos + 1);
}

/* Two COLDs in a row that carry the same late part along, unchanged: a settle with Y above its .ec part, then a
 * re-encode of that .ec part. Both markers name Y alike, with the same bytes, so a replica stages one file for the two,
 * and it holds both unapplied when it lags (feed appends and syncs everything first). Applying the first must leave the
 * file to the second, which was acknowledged on the strength of it. `crash`: the replica stops after the first one's
 * RSTATE and before it put the file away (the mutant keepstaged is that state), and its open does that instead. The
 * leader has one link for the two as well: it serves the file for the second marker after the first one's segment went
 * (without `crash`: went while the second was on its way), and for the first one after a second that failed at its links.
 * Mutants applyshared, openshared, dropshared, droppending, relink. */
static void sharedy_one(bool crash)
{
    const char *what = crash ? "sharedy after a crash" : "sharedy";
    lt L;
    rt R;
    rec_reset();
    if (!start(crash ? "sharedyc" : "sharedy", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    part *ec[4];
    size_t ne = parts_of(L.db, KEY, ec, 4, true), done = 0, nship = NSHIP;
    L.ops.ship = sy_ship;
    L.ops.ship_wait = sy_ship_wait;
    sy_mode = SY_FAIL;
    sy_name[0] = 0;
    CHECK(ne == 1 && eng_reencode(L.db, KEY, ec, ne, &done) != 0 && done == 0 && L.x.cold_fno == c.pos);
    int fd = eng_leader_file_open(L.db, c.pos, sy_name);
    CHECK(sy_name[0] && fd >= 0); /* the first marker's file is served as before */
    if (fd >= 0)
        close(fd);
    while (NSHIP > nship)
        free(SHIP[--NSHIP].b);
    sy_mode = crash ? SY_NONE : SY_DROP;
    sy_pos = c.pos;
    CHECK(eng_reencode(L.db, KEY, ec, ne, &done) == 0 && done == 1);
    unref_all(ec, ne);
    uint64_t c2 = L.x.cold_fno, last = LAST;
    CHECK(c2 > c.pos);
    size_t same = 0; /* what the case is about: one file shipped twice under one name */
    for (size_t i = 0; i < NSHIP; i++)
        for (size_t k = 0; k < i; k++)
            same += !strcmp(SHIP[i].m, SHIP[k].m) && SHIP[i].n == SHIP[k].n && !memcmp(SHIP[i].b, SHIP[k].b, SHIP[i].n);
    CHECK(same == 1);
    mk m;
    mk_file f = {0};
    size_t at = 0;
    CHECK(L.x.cold && mk_decode(L.x.cold, L.x.ncold, &m) == 0 && m.type == MK_COLD);
    while (f.kind != MK_FILE_Y && mk_cold_file_next(&m.u.cold, &at, &f)) {
    }
    char yn[64];
    snprintf(yn, sizeof yn, "%.*s", (int)f.name_len, f.name);
    leader_links_drop(L.db, c.pos + 1);
    fd = eng_leader_file_open(L.db, c2, yn);
    CHECK(f.kind == MK_FILE_Y && !strcmp(yn, sy_name) && fd >= 0);
    if (fd >= 0)
        close(fd);
    CHECK(eng_leader_file_open(L.db, c.pos, yn) < 0); /* the first marker's own note is gone */
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    if (crash)
        eng_test_mutant = MUT_REPLICA_KEEP_STAGED;
    CHECK(feed(&R, crash ? c.pos : last) == 0);
    CHECK(replica_durable_end(R.db) == last);
    if (crash) {
        eng_test_mutant = open_mutant;
        rstop(&R);
        if (ropen(&L, &R, c.pos) != 0) {
            CHECK(0);
            lclose(&L);
            return;
        }
        CHECK(replica_durable_end(R.db) == last); /* what it acknowledged it still holds */
        CHECK(replica_apply(R.db, last) == 0);
    }
    CHECK(eng_check(R.db) == 0 && !atomic_load(&R.db->diverged));
    CHECK(replica_applied_end(R.db) == last);
    check_listed(R.db, what);
    CHECK(p_holds(R.db));
    CHECK(count_names(R.dir, "stage_") == 0);
    for (int i = 0; i < 2; i++) { /* each marker's .ec file and Y are kept, by its position */
        char pre[32];
        snprintf(pre, sizeof pre, "keep_%016" PRIx64 "_", i ? c2 : c.pos);
        CHECK(count_names(R.dir, pre) == 2);
    }
    rstop(&R);
    lclose(&L);
}
/* The links of a COLD whose marker's segment goes at once (every member has it): they go with it. Nothing would name
 * them any more, and they would hold the disk space of their parts until the volume is opened again. Mutant pendlate. */
static void sharedy_noted(void)
{
    lt L;
    rec_reset();
    if (!start("sharedyn", &L))
        return;
    eccold_cut c;
    workload(&L, &c, false);
    part *ec[4];
    size_t ne = parts_of(L.db, KEY, ec, 4, true), done = 0;
    CHECK(count_names(L.dir, "stage_") > 0);
    L.ops.bytes = sy_bytes;
    sy_pos = c.pos;
    sy_mode = SY_NOTED;
    CHECK(ne == 1 && eng_reencode(L.db, KEY, ec, ne, &done) == 0 && done == 1 && L.x.cold_fno > c.pos);
    sy_mode = SY_NONE;
    unref_all(ec, ne);
    CHECK(count_names(L.dir, "stage_") == 0);
    lstop(&L);
    lclose(&L);
}
static void test_sharedy(void)
{
    sharedy_noted();
    sharedy_one(false);
    sharedy_one(true);
    printf("  sharedy: a late part that two COLDs carry along stays staged until the second is applied\n");
}

/* A marker with one field damaged is refused by the replica's checks, nothing listed or renamed */
static void tamper_one(int tm, const char *what)
{
    lt L;
    rt R;
    rec_reset();
    if (!start(what, &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload_multi(&L, &c, tm);
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    int rc = feed(&R, last);
    CHECK(rc != 0);
    part *ec[4];
    size_t ne = parts_of(R.db, KEY, ec, 4, true);
    unref_all(ec, ne);
    CHECK(ne == 0 && settled_of_key(R.dir) == 0);
    if (rc == 0 || ne)
        fprintf(stderr, "%s: the replica applied a damaged COLD (%d, %zu .ec parts)\n", what, rc, ne);
    rstop(&R);
    lclose(&L);
}
static void test_tamper(void)
{
    tamper_one(ECCOLD_TM_Z, "tamper-z");
    tamper_one(ECCOLD_TM_DUPEC, "tamper-dupec");
    tamper_one(ECCOLD_TM_YHC, "tamper-yhc");
    printf("  tamper: Z not the objects', an object's .ec file twice, a Y header check: each refused, nothing listed\n");
}

/* ------------------------------------------------------------ dropped: P dropped between the staging and the intent */

static int by_block(const void *a, const void *b)
{
    const part *x = *(part *const *)a, *y = *(part *const *)b;
    return x->min_block < y->min_block ? -1 : x->min_block > y->min_block;
}
static void drop_hook(eng *db, int step)
{
    if (step != ECAPPLY_STEP_STAGED)
        return;
    lt_sec s;
    lt_begin(db, &s);
    pthread_mutex_lock(&db->lock);
    part *ps[16];
    size_t n = 0;
    for (size_t i = 0; i < db->nparts && n < 16; i++)
        if (db->parts[i]->partition == KEY)
            ps[n++] = db->parts[i];
    qsort(ps, n, sizeof *ps, by_block);
    char intent[64] = "";
    size_t done = 0;
    int rc = drop_retire_parts_locked(db, ps, n, intent, &done, false);
    pthread_mutex_unlock(&db->lock);
    lt_end(db, &s);
    CHECK(n >= 1 && rc == 0 && done == n);
    if (rc == 0) {
        CHECK(eng_sync_dir(db, "test_ecapply's drop") == 0);
        if (intent[0])
            drop_intent_done(db, intent);
    }
}
static void test_dropped(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("dropped", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    atomic_store(&ecapply_test_hook, drop_hook);
    CHECK(feed(&R, last) == 0);
    atomic_store(&ecapply_test_hook, NULL);
    part *ps[8];
    size_t ne = parts_of(R.db, KEY, ps, 8, true);
    CHECK(ne == 0);
    unref_all(ps, ne);
    size_t nr = parts_of(R.db, KEY, ps, 8, false);
    CHECK(nr == 0);
    unref_all(ps, nr);
    CHECK(settled_of_key(R.dir) == 0);
    CHECK(count_names(R.dir, "tmp_") == 0);
    CHECK(count_names(R.dir, "txn_") == 0);
    CHECK(replica_applied_end(R.db) == last);
    CHECK(eng_check(R.db) == 0);
    rstop(&R);
    lclose(&L);
    printf("  dropped: P dropped by the replica before the intent: nothing listed, nothing retired\n");
}

/* ------------------------------------------------------------ merging: a merge of P in flight across the apply */

/* The replica's own merge of P's parts (eng_optimize_keys, as a purge runs it) is held once its output is written
 * (under its deferred tmp_ name on an EC replica), from the staging until the apply has retired its inputs: the
 * apply marks them dropped, so the merge's commit unlinks its output (merge_commit_locked's dropped branch) instead of
 * naming or listing rows of P beside the .ec part. */
static _Atomic int MH; /* 0 off, 1 armed, 2 held, 3 released */
static _Atomic int MG_RC;
static pthread_t MG_T;
static bool MG_ON;
static void mg_merge_hook(int at)
{
    int armed = 1;
    if (at != 1 || !atomic_compare_exchange_strong(&MH, &armed, 2))
        return;
    while (atomic_load(&MH) == 2)
        msleep(1);
}
static void *mg_thread(void *arg)
{
    int64_t key = KEY;
    atomic_store(&MG_RC, eng_optimize_keys(arg, &key, 1));
    return NULL;
}
static void merging_hook(eng *db, int step)
{
    if (step != ECAPPLY_STEP_STAGED || MG_ON)
        return;
    part *ps[8];
    size_t n = parts_of(db, KEY, ps, 8, false);
    CHECK(n >= 2); /* I and the replica's own flush of the cut's rows: a merge to make */
    unref_all(ps, n);
    atomic_store(&MG_RC, 1);
    atomic_store(&MH, 1);
    if (pthread_create(&MG_T, NULL, mg_thread, db) != 0) {
        atomic_store(&MH, 0);
        CHECK(0);
        return;
    }
    MG_ON = true;
    for (int i = 0; i < 10000 && atomic_load(&MH) != 2 && atomic_load(&MG_RC) == 1; i++)
        msleep(1);
    CHECK(atomic_load(&MH) == 2);
}
static void merging_mid_exit(eng *db, int which)
{
    (void)db;
    if (which == ECAPPLY_CRASH_MID_INTENT) {
        fflush(NULL);
        /* Only exit 99 if the concurrent merge actually reached hook(1) with no child CHECK failures. */
        _exit(MG_ON && atomic_load(&MH) == 2 && failures == 0 ? 99 : 98);
    }
}
static void test_merging(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("merging", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    MG_ON = false;
    atomic_store(&merge_hook, mg_merge_hook);
    atomic_store(&ecapply_test_hook, merging_hook);
    int rc = feed(&R, last);
    atomic_store(&ecapply_test_hook, NULL);
    CHECK(rc == 0);
    atomic_store(&MH, 3);
    if (MG_ON)
        pthread_join(MG_T, NULL);
    atomic_store(&merge_hook, NULL);
    CHECK(MG_ON && atomic_load(&MG_RC) == 0);
    if (atomic_load(&MG_RC) != 0)
        fprintf(stderr, "merging: the merge: %d\n", atomic_load(&MG_RC));
    CHECK(replica_applied_end(R.db) == last);
    check_listed(R.db, "merging");
    CHECK(p_holds(R.db) && d1_holds(R.db, false));
    CHECK(settled_of_key(R.dir) >= 2);
    CHECK(eng_check(R.db) == 0);
    rstop(&R);
    if (ropen(&L, &R, last) == 0) {
        check_listed(R.db, "merging after a close");
        CHECK(p_holds(R.db) && d1_holds(R.db, false));
        rstop(&R);
    } else {
        CHECK(0);
    }
    lclose(&L);
    /* Phase 2: same in-flight merge held right before merge_commit_locked, but the replica crashes mid-intent
     * (cold-mid-intent) while the merge output is still on disk. On restart, rolling the v5 intent forward must NOT
     * resurrect the merge output beside the new .ec part (duplicate rows on later settles / DIVERGED). */
    lt L2;
    rt R2;
    rec_reset();
    if (!start("merging-crash", &L2))
        return;
    make_replica(&L2, &R2);
    eccold_cut c2;
    workload(&L2, &c2, false);
    uint64_t last2 = LAST, cpos2 = L2.x.cold_fno;
    lstop(&L2);
    if (ropen(&L2, &R2, 0) != 0) {
        CHECK(0);
        lclose(&L2);
        return;
    }
    CHECK(feed(&R2, cpos2 - 1) == 0);
    rstop(&R2);
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        if (ropen(&L2, &R2, cpos2 - 1) != 0)
            _exit(2);
        MG_ON = false;
        atomic_store(&merge_hook, mg_merge_hook);
        atomic_store(&ecapply_test_hook, merging_hook);
        atomic_store(&ecapply_crash_hook, merging_mid_exit);
        (void)replica_apply(R2.db, last2);
        _exit(5);
    }
    int st = child_status(pid);
    CHECK(st == 99);
    if (st == 99 && ropen(&L2, &R2, cpos2 - 1) == 0) {
        CHECK(replica_apply(R2.db, last2) == 0);
        CHECK(replica_applied_end(R2.db) == last2);
        check_listed(R2.db, "merging crash recovery");
        CHECK(p_holds(R2.db) && d1_holds(R2.db, false));
        CHECK(count_names(R2.dir, "tmp_") == 0);
        CHECK(settled_of_key(R2.dir) >= 2);
        CHECK(eng_check(R2.db) == 0);
        rstop(&R2);
    } else if (st == 99) {
        CHECK(0);
    }
    lclose(&L2);
    printf("  merging: a merge of P's own parts in flight across the apply (and cold-mid-intent crash): its output "
           "retired/discarded, never listed\n");
}

/* ------------------------------------------------------------ leader: its own COLD replayed after a crash */

static void swap_exit(eng *db) { (void)db, _exit(99); }

static void test_leader(void)
{
    static const char *const nm[] = {"leader-done", "leader-intent", "leader-two"};
    for (int at = 0; at < 3; at++) {
        lt L;
        rec_reset();
        if (!start(nm[at], &L))
            return;
        lstop(&L);
        fflush(NULL);
        pid_t pid = fork();
        if (pid == 0) {
            failures = 0;
            if (lopen(&L) != 0)
                _exit(2);
            eccold_cut c;
            if (at == 2) /* a second key, settled after P: its COLD's `doing` must not stand in for P's `done` */
                CHECK(rows(L.db, L.s[1], 1, 0, 300, 5.0f) == 0);
            make_i(&L);
            if (at == 1)
                ec_swap_hook = swap_exit;
            CHECK(settle_key(L.db, KEY) == 0);
            eccold_test_last(&c);
            CHECK(c.rc == 0 && c.nobjs == 1);
            if (at == 2) {
                CHECK(settle_key(L.db, KEY + 1) == 0);
                eccold_test_last(&c);
                CHECK(c.rc == 0 && c.nobjs == 1);
            }
            fflush(NULL);
            _exit(failures ? 1 : 0);
        }
        int st = child_status(pid);
        CHECK(st == (at == 1 ? 99 : 0));
        rt R = {0};
        snprintf(R.dir, sizeof R.dir, "%s", L.dir);
        if (ropen(&L, &R, 0) != 0) {
            CHECK(0);
            lclose(&L);
            return;
        }
        uint64_t end = replica_log_end(R.db);
        CHECK(replica_apply(R.db, end) == 0);
        CHECK(replica_applied_end(R.db) == end);
        part *ec[8], *rest[8];
        size_t ne = parts_of(R.db, KEY, ec, 8, true), nr = parts_of(R.db, KEY, rest, 8, false);
        CHECK(ne == 1 && nr == 0);
        if (ne != 1 || nr != 0)
            fprintf(stderr, "leader-%d: P lists %zu .ec parts and %zu others\n", at, ne, nr);
        for (size_t i = 0; i < ne; i++) {
            uint64_t pp = 0;
            CHECK(ppos_of(R.db, ec[i]->name, &pp) == 0 && pp != PPOS_UNKNOWN);
        }
        unref_all(ec, ne);
        unref_all(rest, nr);
        CHECK(holds(R.db, 0, 0, 0, 500, 1.0f));
        if (at == 2) {
            ne = parts_of(R.db, KEY + 1, ec, 8, true), nr = parts_of(R.db, KEY + 1, rest, 8, false);
            CHECK(ne == 1 && nr == 0);
            if (ne != 1 || nr != 0)
                fprintf(stderr, "leader-two: day 1 lists %zu .ec parts and %zu others\n", ne, nr);
            unref_all(ec, ne);
            unref_all(rest, nr);
            CHECK(holds(R.db, 1, 1, 0, 300, 5.0f));
        }
        CHECK(eng_check(R.db) == 0);
        rstop(&R);
        lclose(&L);
    }
    printf("  leader: killed after its swap or before its renames, or two COLDs and a close, reopened as a replica: no "
           "COLD applied again\n");
}

static char SHIM[PATH_MAX]; /* libcrashfs.so beside this binary */

/* ------------------------------------------------------------ badft: a COLD whose F is not below its own segment */

static void test_badft(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("badft", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t last = LAST;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    atomic_store(&ecapply_test_ft, UINT64_C(1) << 62); /* the marker asks for a flush through a segment past its own */
    int rc = feed(&R, last);
    atomic_store(&ecapply_test_ft, 0);
    CHECK(rc == TSDB_ERR_CORRUPT);
    if (rc != TSDB_ERR_CORRUPT)
        fprintf(stderr, "badft: the apply said %d, wanted TSDB_ERR_CORRUPT\n", rc);
    part *ec[8];
    size_t ne = parts_of(R.db, KEY, ec, 8, true);
    CHECK(ne == 0); /* nothing carried out */
    unref_all(ec, ne);
    rstop(&R);
    lclose(&L);
    printf("  badft: a COLD that asks for a flush through its own segment or past it is refused, nothing listed\n");
}

/* ------------------------------------------------------------ leaderpower: the leader loses power after its COLD */

/* the child under crashfs: the leader settles P and the power fails once the marker is committed, before the swap (the
 * staged links of the marker's files must be durable by then: the marker names them for every member) */
static int leader_power_child(const char *root)
{
    lt L;
    lt_paths(&L, root);
    for (int i = 0; i < 8; i++)
        L.s[i] = (uint32_t)i;
    if (lopen(&L) != 0)
        _exit(2);
    make_i(&L);
    atomic_store(&MARKER_EXIT, true);
    int rc = settle_key(L.db, KEY);
    fprintf(stderr, "leaderpower: the settle returned %d without reaching its marker\n", rc);
    _exit(3);
}

static void test_leaderpower(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  leaderpower: skipped (no %s)\n", SHIM);
        return;
    }
    lt L;
    rec_reset();
    if (!start("leaderpower", &L))
        return;
    lstop(&L);
    fflush(NULL);
    char *argv[] = {"test_ecapply", S, "--leader-power-child", L.root, "--mutant", (char *)mutant, NULL};
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", L.root, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        execv("/proc/self/exe", argv);
        _exit(127);
    }
    int st = child_status(pid);
    CHECK(st == 99);
    if (st != 99)
        fprintf(stderr, "leaderpower: the child's status %d\n", st);
    rt R = {0};
    snprintf(R.dir, sizeof R.dir, "%s", L.dir);
    int rc = ropen(&L, &R, 0);
    CHECK(rc == 0);
    if (rc) {
        fprintf(stderr, "leaderpower: the leader's directory does not open as a replica (%d)\n", rc);
        lclose(&L);
        return;
    }
    uint64_t end = replica_log_end(R.db);
    rc = replica_apply(R.db, end);
    CHECK(rc == 0);
    if (rc)
        fprintf(stderr, "leaderpower: the apply of its own COLD: %d\n", rc);
    part *ec[8], *rest[8];
    size_t ne = parts_of(R.db, KEY, ec, 8, true), nr = parts_of(R.db, KEY, rest, 8, false);
    CHECK(ne == 1 && nr == 0); /* the marker survived and was carried out from the staged links */
    if (ne != 1 || nr != 0)
        fprintf(stderr, "leaderpower: P lists %zu .ec parts and %zu others\n", ne, nr);
    unref_all(ec, ne);
    unref_all(rest, nr);
    CHECK(holds(R.db, 0, 0, 0, 500, 1.0f));
    CHECK(eng_check(R.db) == 0);
    rstop(&R);
    lclose(&L);
    printf("  leaderpower: power lost after the COLD marker, before the swap: reopened as a replica, it carries the COLD "
           "out from its links\n");
}

/* ------------------------------------------------------------ power: crashfs power loss at every step of the apply */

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
/* the child under crashfs: the replica, applied through cpos - 1 and closed, applies the COLD and the rest */
static int power_child(const char *root, uint64_t last, uint64_t cpos)
{
    lt L;
    lt_paths(&L, root);
    rt R = {0};
    snprintf(R.dir, sizeof R.dir, "%s/rep", root);
    if (ropen(&L, &R, cpos - 1) != 0)
        _exit(2);
    if (replica_apply(R.db, last) != 0)
        _exit(5);
    power_ack(root, "applied");
    eng_close(R.db);
    tier_put(R.t);
    _exit(0);
}
/* the child under crashfs of recpower: the replica's open, which recovers the apply's intent, then a close */
static int recover_child(const char *root, uint64_t cpos)
{
    lt L;
    lt_paths(&L, root);
    rt R = {0};
    snprintf(R.dir, sizeof R.dir, "%s/rep", root);
    if (ropen(&L, &R, cpos - 1) != 0)
        _exit(2);
    power_ack(root, "applied");
    eng_close(R.db);
    tier_put(R.t);
    _exit(0);
}
static int power_run_as(const char *mode, const char *root, int warmup, int seed, uint64_t last, uint64_t cpos)
{
    fflush(NULL);
    char a[24], b[24];
    snprintf(a, sizeof a, "%" PRIu64, last);
    snprintf(b, sizeof b, "%" PRIu64, cpos);
    /* the planted bug goes to the child too: the apply that loses power runs there */
    char *argv[] = {"test_ecapply", S, (char *)mode, (char *)root, a, b, "--mutant", (char *)mutant, NULL};
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", root, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int null = getenv("TEST_ECAPPLY_POWER_LOG") ? -1 : open("/dev/null", O_WRONLY);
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
static int power_run(const char *root, int warmup, int seed, uint64_t last, uint64_t cpos)
{
    return power_run_as("--power-child", root, warmup, seed, last, cpos);
}
/* After a power loss at step k the replica opens with P's old parts listed (no .ec, no settled_) or the new set (the
 * .ec part, Y above it, every retired part under settled_), the rows of P the same either way; the apply then ends
 * with the new set. Each step starts from a copy of one template (leader settled, replica applied through cpos - 1). */
static void test_power(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  power: skipped (no %s)\n", SHIM);
        return;
    }
    lt L;
    rt R;
    rec_reset();
    if (!start("power", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t last = LAST, cpos = L.x.cold_fno;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, cpos - 1) == 0);
    rstop(&R);
    char tmpl[PATH_MAX / 2];
    snprintf(tmpl, sizeof tmpl, "%s", L.root);
    int crashes = 0, applied = 0, newset = 0, f0 = failures;
    int keep0 = -1, stage0 = -1;
    bool finished = false;
    int k0 = getenv("TEST_ECAPPLY_POWER_K") ? atoi(getenv("TEST_ECAPPLY_POWER_K")) : 0;
    /* several seeds per step: CRASHFS_TEAR keeps a random subset of the unsynced directory operations, and the window
     * that only the intent's directory fsync closes (renames kept, the intent's name lost) is a few steps wide */
    int seeds = getenv("TEST_ECAPPLY_POWER_SEEDS") ? atoi(getenv("TEST_ECAPPLY_POWER_SEEDS")) : 6;
    for (int ks = k0 * seeds; ks < 4000 * seeds && !finished && failures == f0; ks++) {
        int k = ks / seeds;
        alarm(240);
        char work[PATH_MAX / 2 + 8], cmd[PATH_MAX * 2];
        snprintf(work, sizeof work, "%s-w", tmpl);
        snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", work, tmpl, work);
        CHECK(system(cmd) == 0);
        power_unack(work, "applied");
        int code = power_run(work, k, ks + 1, last, cpos);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0) {
            fprintf(stderr, "power: the child at step %d exited %d\n", k, code);
            break;
        }
        crashes += code == 99;
        finished = code == 0 && ks % seeds == seeds - 1;
        bool ap = power_acked(work, "applied");
        applied += ap;
        power_unack(work, "applied");
        lt W;
        lt_paths(&W, work);
        rt Q = {0};
        snprintf(Q.dir, sizeof Q.dir, "%s/rep", work);
        if (ropen(&W, &Q, cpos - 1) != 0) {
            CHECK(0);
            fprintf(stderr, "power: after a power loss at step %d the replica does not open%s\n", k,
                    ap ? " (applied)" : "");
            break;
        }
        part *ec[8], *rest[8];
        size_t ne = parts_of(Q.db, KEY, ec, 8, true), nr = parts_of(Q.db, KEY, rest, 8, false);
        int st = settled_of_key(Q.dir);
        bool old = ne == 0 && st == 0 && nr >= 1, nw = ne == 1 && nr == 1 && st >= 1;
        CHECK(old || nw);
        CHECK(!ap || nw);
        if (!(old || nw) || (ap && !nw))
            fprintf(stderr, "power: step %d: %zu .ec parts, %zu others, %d settled_%s\n", k, ne, nr, st,
                    ap ? " (applied)" : "");
        newset += nw;
        unref_all(ec, ne);
        unref_all(rest, nr);
        CHECK(p_holds(Q.db));
        CHECK(replica_apply(Q.db, last) == 0);
        check_listed(Q.db, "power");
        /* the files of every shipped marker end as keep_ files whatever the step: a COLD at or below `done` whose
         * files were still staged (power lost between the apply and stage_to_keep) is kept by the open, never an orphan */
        int kp = count_names(Q.dir, "keep_"), sg = count_names(Q.dir, "stage_");
        if (keep0 < 0)
            keep0 = kp, stage0 = sg;
        CHECK(kp == keep0 && sg == stage0);
        if (kp != keep0 || sg != stage0)
            fprintf(stderr, "power: step %d: %d keep_ and %d stage_ files, other steps %d and %d\n", k, kp, sg, keep0,
                    stage0);
        CHECK(p_holds(Q.db) && d1_holds(Q.db, false));
        CHECK(count_names(Q.dir, "txn_") == 0);
        CHECK(eng_check(Q.db) == 0);
        rstop(&Q);
    }
    CHECK(finished && crashes >= 20 && newset > 0);
    char cmd[PATH_MAX * 2];
    snprintf(cmd, sizeof cmd, "rm -rf '%s-w'", tmpl);
    if (failures == f0 && system(cmd) != 0)
        CHECK(0);
    lclose(&L);
    printf("  power: power lost at each of %d steps of the apply (%d acknowledged, %d with the new set listed): the "
           "old parts or the new set, then the apply ends with the new set and %d keep_ files\n", crashes, applied, newset,
           keep0);
}

/* ------------------------------------------------------------ recover, recpower: the open's recovery of a v5 intent */

static void mid_exit(eng *db, int which)
{
    (void)db;
    if (which == ECAPPLY_CRASH_MID_INTENT) {
        fflush(NULL);
        _exit(99);
    }
}
/* The template of the recovery cases: the leader settled (one object, one Y), the replica applied through cpos - 1 and
 * closed, then killed in its apply of the COLD right after the .ec renames (cold-mid-intent): the intent durable, N
 * renamed, Y and R not. Without crashfs every byte the child wrote is on disk for the cases. Beside the own parts lie
 * files settled_<name> of older parts: the recovery would take them for renames of this apply, so they must be gone. */
static bool mid_template(lt *L, uint64_t *last, uint64_t *cpos)
{
    rt R;
    rec_reset();
    make_replica(L, &R);
    eccold_cut c;
    workload(L, &c, false);
    *last = LAST, *cpos = L->x.cold_fno;
    lstop(L);
    if (ropen(L, &R, 0) != 0)
        return false;
    CHECK(feed(&R, *cpos - 1) == 0);
    rstop(&R);
    fflush(NULL);
    pid_t pid = fork();
    if (pid == 0) {
        if (ropen(L, &R, *cpos - 1) != 0)
            _exit(2);
        part *own[8];
        size_t nown = parts_of(R.db, KEY, own, 8, false);
        for (size_t i = 0; i < nown; i++) {
            char old[sizeof own[i]->name + 16];
            snprintf(old, sizeof old, "settled_%s", own[i]->name);
            int fd = openat(R.db->dirfd, old, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0644);
            if (fd < 0 || write(fd, "old", 3) != 3 || close(fd) != 0)
                _exit(3);
        }
        unref_all(own, nown);
        atomic_store(&ecapply_crash_hook, mid_exit);
        (void)replica_apply(R.db, *last);
        _exit(5);
    }
    int st = child_status(pid);
    CHECK(st == 99);
    if (st != 99)
        fprintf(stderr, "recover: the apply's child exited %d, wanted the crash point (99)\n", st);
    char rep[PATH_MAX + 8];
    snprintf(rep, sizeof rep, "%s/rep", L->root);
    CHECK(count_names(rep, "txn_") == 1);
    if (settled_of_key(rep) != 0) {
        fprintf(stderr, "FAIL cold apply: OLD COPY UNDER THE INTENT: %d settled_ files before its renames\n",
                settled_of_key(rep));
        failures++;
    }
    return st == 99;
}
/* the intent in dir: its N and Y names renamed back to their temporaries (nothing renamed, as a cut right after the
 * intent leaves it); the first N temporary and the first R source to *tmp and *src */
static bool unrename(const char *dir, char *tmp, char *src, size_t cap)
{
    DIR *dd = opendir(dir);
    struct dirent *de;
    char in[PATH_MAX + 300] = "";
    while (dd && (de = readdir(dd)) != NULL)
        if (!strncmp(de->d_name, "txn_", 4))
            snprintf(in, sizeof in, "%s/%s", dir, de->d_name);
    if (dd)
        closedir(dd);
    FILE *f = in[0] ? fopen(in, "r") : NULL;
    if (!f)
        return false;
    char line[512];
    tmp[0] = src[0] = '\0';
    bool ok = true;
    while (fgets(line, sizeof line, f)) {
        char k, a[200], b[200], p[PATH_MAX + 300], q[PATH_MAX + 300];
        if (sscanf(line, "%c %199s %199s", &k, a, b) != 3 || (k != 'N' && k != 'Y' && k != 'R'))
            continue;
        if (k == 'R') {
            if (!src[0])
                snprintf(src, cap, "%s", a);
            continue;
        }
        if (k == 'N' && !tmp[0])
            snprintf(tmp, cap, "%s", a);
        snprintf(p, sizeof p, "%s/%s", dir, b);
        snprintf(q, sizeof q, "%s/%s", dir, a);
        if (access(p, F_OK) == 0 && rename(p, q) != 0)
            ok = false;
    }
    fclose(f);
    return ok && tmp[0] && src[0];
}
/* One copy of the template, its intent's renames undone and `gone` (0: nothing, 1: an N temporary, 2: an R source)
 * removed, opened: rolled forward (the new set), rolled back (the own parts listed, then the replay applies the COLD
 * again), or rolled back DIVERGED (an own part is gone: this member no longer holds the rows the COLD replaced). */
static void recover_one(const char *tmpl, int gone, uint64_t last, uint64_t cpos)
{
    static const char *const what[] = {"recover-forward", "recover-tmpgone", "recover-srcgone"};
    char work[PATH_MAX / 2 + 8], cmd[PATH_MAX * 2], rep[PATH_MAX], tmp[200], src[200], p[PATH_MAX + 256];
    snprintf(work, sizeof work, "%s-%d", tmpl, gone);
    snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", work, tmpl, work);
    CHECK(system(cmd) == 0);
    snprintf(rep, sizeof rep, "%s/rep", work);
    bool un = unrename(rep, tmp, src, sizeof tmp);
    CHECK(un);
    if (!un)
        return;
    if (gone) {
        snprintf(p, sizeof p, "%s/%s", rep, gone == 1 ? tmp : src);
        CHECK(unlink(p) == 0);
    }
    lt W;
    lt_paths(&W, work);
    rt Q = {0};
    snprintf(Q.dir, sizeof Q.dir, "%s", rep);
    if (ropen(&W, &Q, cpos - 1) != 0) {
        CHECK(0);
        fprintf(stderr, "%s: the replica does not open\n", what[gone]);
        return;
    }
    CHECK(count_names(rep, "txn_") == 0);
    part *ec[8];
    size_t ne = parts_of(Q.db, KEY, ec, 8, true);
    unref_all(ec, ne);
    int st = settled_of_key(rep);
    bool div = atomic_load(&Q.db->diverged);
    bool ok = gone == 0 ? ne == 1 && st >= 1 && !div : gone == 1 ? ne == 0 && st == 0 && !div : ne == 0 && div;
    CHECK(ok);
    if (!ok)
        fprintf(stderr, "%s: %zu .ec parts, %d settled_, %sDIVERGED after the open\n", what[gone], ne, st,
                div ? "" : "not ");
    if (gone < 2) {
        CHECK(p_holds(Q.db));
        CHECK(replica_apply(Q.db, last) == 0); /* RSTATE's `doing`: the decide, and the COLD again where rolled back */
        check_listed(Q.db, what[gone]);
        CHECK(p_holds(Q.db) && d1_holds(Q.db, false));
    }
    rstop(&Q);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", work);
    if (!failures)
        CHECK(system(cmd) == 0);
}
static void test_recover(void)
{
    lt L;
    uint64_t last = 0, cpos = 0;
    if (!start("recover", &L))
        return;
    if (mid_template(&L, &last, &cpos))
        for (int gone = 0; gone < 3; gone++)
            recover_one(L.root, gone, last, cpos);
    lclose(&L);
    printf("  recover: a durable v5 intent with nothing renamed: rolled forward; a temporary gone: rolled back, applied "
           "again; an own part gone: rolled back, DIVERGED\n");
}
/* crashfs power loss at every step of the open that rolls a cut apply forward (cold-mid-intent: N renamed, Y and R
 * not): the apply stands at every step, the intent goes only once its renames are durable */
static void test_recpower(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  recpower: skipped (no %s)\n", SHIM);
        return;
    }
    lt L;
    uint64_t last = 0, cpos = 0;
    if (!start("recpower", &L))
        return;
    if (!mid_template(&L, &last, &cpos)) {
        lclose(&L);
        return;
    }
    int crashes = 0, f0 = failures, seeds = 6;
    bool finished = false;
    char work[PATH_MAX / 2 + 8], cmd[PATH_MAX * 2];
    snprintf(work, sizeof work, "%s-w", L.root);
    for (int ks = 0; ks < 400 * seeds && !finished && failures == f0; ks++) {
        int k = ks / seeds;
        alarm(240);
        snprintf(cmd, sizeof cmd, "rm -rf '%s' && cp -a '%s' '%s'", work, L.root, work);
        CHECK(system(cmd) == 0);
        int code = power_run_as("--recover-child", work, k, ks + 1, last, cpos);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0) {
            fprintf(stderr, "recpower: the child at step %d exited %d\n", k, code);
            break;
        }
        crashes += code == 99;
        finished = code == 0 && ks % seeds == seeds - 1;
        lt W;
        lt_paths(&W, work);
        rt Q = {0};
        snprintf(Q.dir, sizeof Q.dir, "%s/rep", work);
        if (ropen(&W, &Q, cpos - 1) != 0) {
            CHECK(0);
            fprintf(stderr, "recpower: after a power loss at step %d the replica does not open\n", k);
            break;
        }
        part *ec[8], *rest[8];
        size_t ne = parts_of(Q.db, KEY, ec, 8, true), nr = parts_of(Q.db, KEY, rest, 8, false);
        unref_all(ec, ne);
        unref_all(rest, nr);
        int st = settled_of_key(Q.dir);
        bool ok = ne == 1 && nr == 1 && st >= 1 && count_names(Q.dir, "txn_") == 0 && p_holds(Q.db);
        CHECK(ok);
        if (!ok)
            fprintf(stderr, "recpower: step %d seed %d: %zu .ec parts, %zu others, %d settled_\n", k, ks % seeds, ne, nr,
                    st);
        CHECK(replica_apply(Q.db, last) == 0);
        check_listed(Q.db, "recpower");
        CHECK(p_holds(Q.db) && d1_holds(Q.db, false));
        rstop(&Q);
    }
    CHECK(finished && crashes >= 3);
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", work);
    if (failures == f0)
        CHECK(system(cmd) == 0);
    lclose(&L);
    printf("  recpower: power lost at each of %d steps of the open that rolls a cut apply forward: it stands\n",
           crashes);
}

static void alarm_exit(int sig)
{
    (void)sig;
    static const char m[] = "test_ecapply: timed out (a hang)\n";
    if (write(2, m, sizeof m - 1) < 0) {
    }
    _exit(3);
}

/* ------------------------------------------------------------ digest: the replica's job (r8j, E26, D6-D7) */

/* the names of the replica's retired copies of KEY */
static size_t retired_names(const char *dir, char (*out)[256], size_t cap)
{
    char pre[64];
    snprintf(pre, sizeof pre, "settled_p%" PRId64 "_", (int64_t)KEY);
    size_t n = 0;
    DIR *d = opendir(dir);
    struct dirent *de;
    while (d && (de = readdir(d)) != NULL)
        if (strncmp(de->d_name, pre, strlen(pre)) == 0 && n < cap)
            snprintf(out[n++], 256, "%s", de->d_name);
    if (d)
        closedir(d);
    return n;
}

/* every retired copy of KEY in R's keep with status want (waits up to wait_ms for each) */
static bool copies_are(rt *R, int want, int64_t wait_ms, const char *what)
{
    char names[8][256];
    size_t n = retired_names(R->dir, names, 8);
    bool ok = n >= 1;
    for (size_t i = 0; i < n; i++) {
        int st = eckeep_test_wait(R->db, names[i], wait_ms);
        if (st != want) {
            fprintf(stderr, "%s: %s has keep status %d, wanted %d\n", what, names[i], st, want);
            ok = false;
        }
    }
    if (n == 0)
        fprintf(stderr, "%s: no retired copy of the key\n", what);
    return ok;
}

/* a job file's flags (ECDJ_*, the u32 after magic, key and z), -1 when there is none */
static long job_flags(const char *path)
{
    uint8_t b[28];
    int fd = open(path, O_RDONLY);
    if (fd < 0)
        return -1;
    ssize_t r = pread(fd, b, sizeof b, 0);
    close(fd);
    if (r != (ssize_t)sizeof b)
        return -1;
    uint32_t f;
    memcpy(&f, b + 24, 4);
    return f;
}

/* flips one byte inside the first granule of the retired copy `name` in R's directory: its checksum fails (rot) */
static bool rot_copy(rt *R, const char *name)
{
    part *p = NULL;
    if (part_open_as(R->db->dirfd, name, name + 8, false, &p) != 0 || p->ng == 0) {
        if (p)
            part_unref(p);
        return false;
    }
    granule gr;
    gx_load(p, 0, GW_LOC, &gr);
    off_t at = (off_t)gr.off + 1;
    part_unref(p);
    char path[PATH_MAX + 256];
    snprintf(path, sizeof path, "%s/%s", R->dir, name);
    int fd = open(path, O_RDWR);
    uint8_t c;
    bool ok = fd >= 0 && pread(fd, &c, 1, at) == 1;
    c ^= 0x40;
    ok = ok && pwrite(fd, &c, 1, at) == 1 && fsync(fd) == 0;
    if (fd >= 0)
        close(fd);
    return ok;
}

/* The replica's retired copies wait for the leader's DIGEST. Modes:
 * digest: applied through the COLD only, they are held, bound by the unarmed job file the COLD wrote (flags 0), also
 *   across a restart (never ORPHAN); the DIGEST applied with the keep thread paused arms the job (durable before the
 *   apply goes on), which a restart loads and digests: MATCHED (flag written), the volume not DIVERGED. Another restart
 *   leaves the copies there for keep_s (mutant keepnoclock).
 * digestalter: the copy's rows differ from the leader's with valid checksums (hook ecdigest_test_alter): DIVERGED and
 *   the copies kept (mutant digestnocompare).
 * supersede: a DIGEST of a later Z of the key arrives first (the COLD's leader was deposed before its DIGEST): the
 *   copies are ORPHAN (released unchecked, counted undigested), never DIVERGED, also after a restart (mutants
 *   digestanyz: they are digested against the later DIGEST; digestnosupersede: held forever).
 * rot: one copy fails a granule checksum: ROT, counted lost, never DIVERGED (mutants digestnocrcwalk, digestrotmatches,
 *   digestcorruptrot is the other side: a digest refused with valid checksums is DIVERGED, not rot).
 * missing: a copy gone before the DIGEST, no match recorded: ROT, counted lost (digestrotmatches). */
static void test_digest(void)
{
    static const char *const modes[] = {"digest", "digestalter", "supersede", "rot", "missing"};
    for (int pass = 0; pass < 5; pass++) {
        const char *what = modes[pass];
        lt L;
        rt R;
        rec_reset();
        if (!start(what, &L))
            return;
        make_replica(&L, &R);
        eccold_cut c;
        workload(&L, &c, true);
        uint64_t last = LAST, cpos = L.x.cold_fno;
        lstop(&L);
        char job[64], jp[PATH_MAX + 64];
        snprintf(job, sizeof job, "digest_%" PRId64 "_%" PRIu64, (int64_t)KEY, c.z);
        snprintf(jp, sizeof jp, "%s/%s", R.dir, job);
        if (ropen(&L, &R, 0) != 0) {
            CHECK(0);
            lclose(&L);
            return;
        }
        if (pass != 1) {
            CHECK(feed(&R, cpos) == 0); /* through the COLD, not its DIGEST */
            CHECK(settled_of_key(R.dir) >= 1);
            CHECK(copies_are(&R, ECKEEP_PENDING, 300, "digest: before the DIGEST"));
            CHECK(job_flags(jp) == 0); /* bound at the COLD, unarmed */
            rstop(&R);
            if (ropen(&L, &R, cpos) != 0) {
                CHECK(0);
                lclose(&L);
                return;
            }
            CHECK(copies_are(&R, ECKEEP_PENDING, 300, "digest: held across a restart"));
        }
        char names[8][256];
        size_t n = retired_names(R.dir, names, 8);
        if (pass == 0) {
            atomic_store(&eckeep_test_pause, true);
            CHECK(replica_apply(R.db, last) == 0);
            CHECK(job_flags(jp) >= 0 && (job_flags(jp) & ECDJ_ARMED)); /* durable before the apply goes on */
            rstop(&R);
            atomic_store(&eckeep_test_pause, false);
            if (ropen(&L, &R, last) != 0) {
                CHECK(0);
                lclose(&L);
                return;
            }
            CHECK(copies_are(&R, ECKEEP_MATCHED, 20000, "digest: the job loaded at the open"));
            CHECK(job_flags(jp) >= 0 && (job_flags(jp) & ECDJ_MATCHED));
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(p_holds(R.db) && d1_holds(R.db, true));
            /* a restart does not cut their time short: the job is loaded as MATCHED before the open has set the clock,
             * and the purges after it still leave the copies there, keep_s being an hour (mutant
             * keepnoclock: gone at once) */
            rstop(&R);
            if (ropen(&L, &R, last) != 0) {
                CHECK(0);
                lclose(&L);
                return;
            }
            uint64_t rounds = atomic_load(&R.db->st_flusher_rounds);
            for (int i = 0; i < 2400 && atomic_load(&R.db->st_flusher_rounds) < rounds + 2; i++)
                usleep(50000); /* a round a second, each with a purge */
            CHECK(atomic_load(&R.db->st_flusher_rounds) >= rounds + 2);
            if ((size_t)settled_of_key(R.dir) != n)
                fprintf(stderr, "digest: %d of %zu matched copies left after a restart, long before their time\n",
                        settled_of_key(R.dir), n);
            CHECK((size_t)settled_of_key(R.dir) == n);
            CHECK(copies_are(&R, ECKEEP_MATCHED, 300, "digest: matched before the restart"));
            /* the release: with keep_s 0 the open of a MATCHED job releases its copies without a second digest, and
             * the job file goes after the last one (mutant digestnojobremove) */
            rstop(&R);
            L.set.keep_s = 0;
            if (ropen(&L, &R, last) != 0) {
                CHECK(0);
                lclose(&L);
                return;
            }
            bool gone = false;
            for (int i = 0; i < 200 && !gone; i++) {
                if (n)
                    (void)eckeep_test_wait(R.db, names[0], 50);
                gone = settled_of_key(R.dir) == 0 && access(jp, F_OK) != 0;
                if (!gone)
                    usleep(50000);
            }
            if (!gone)
                fprintf(stderr, "digest: %d retired copies, job file %s after the release\n", settled_of_key(R.dir),
                        access(jp, F_OK) == 0 ? "still there" : "gone");
            CHECK(gone);
            CHECK(eckeep_test_tries(R.db) == 0); /* released as matched: no second digest */
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(p_holds(R.db) && d1_holds(R.db, true));
        } else if (pass == 1) {
            atomic_store(&ecdigest_test_alter, true);
            CHECK(feed(&R, last) == 0);
            CHECK(access(jp, F_OK) == 0);
            CHECK(copies_are(&R, ECKEEP_DIVERGED, 20000, "digestalter"));
            atomic_store(&ecdigest_test_alter, false);
            CHECK(atomic_load(&R.db->diverged));
            CHECK(settled_of_key(R.dir) >= 1); /* kept */
        } else if (pass == 2) {
            /* the DIGEST of a later COLD of the key, whose expectation these copies cannot meet */
            mk m;
            memset(&m, 0, sizeof m);
            m.type = MK_DIGEST;
            m.span = 1;
            m.u.digest = (mk_digest){.key = KEY, .z = c.z + 1, .rows = 7, .series = 3, .xxh64 = 0x5eed,
                                     .now_ms = eng_now_ms(R.db)};
            CHECK(ecdigest_apply(R.db, last, &m) == 0);
            bool orphan = copies_are(&R, ECKEEP_ORPHAN, 20000, "supersede");
            CHECK(orphan);
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(eckeep_copies_undigested(R.db) == n);
            CHECK(job_flags(jp) >= 0 && (job_flags(jp) & ECDJ_SUPERSEDED) && !(job_flags(jp) & ECDJ_ARMED));
            rstop(&R);
            if (ropen(&L, &R, cpos) != 0) {
                CHECK(0);
                lclose(&L);
                return;
            }
            CHECK(orphan && copies_are(&R, ECKEEP_ORPHAN, 20000, "supersede: after a restart"));
            CHECK(!atomic_load(&R.db->diverged));
        } else if (pass == 3) {
            CHECK(n >= 1 && rot_copy(&R, names[0]));
            uint64_t lost0 = eckeep_copies_lost(R.db);
            CHECK(replica_apply(R.db, last) == 0); /* the log is there: appended before the restart */
            CHECK(copies_are(&R, ECKEEP_ROT, 20000, "rot"));
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(eckeep_copies_lost(R.db) == lost0 + 1);
        } else {
            CHECK(n >= 1);
            char path[PATH_MAX + 256];
            snprintf(path, sizeof path, "%s/%s", R.dir, names[0]);
            uint64_t lost0 = eckeep_copies_lost(R.db);
            CHECK(unlink(path) == 0);
            CHECK(replica_apply(R.db, last) == 0);
            int st = eckeep_test_wait(R.db, names[0], 20000);
            if (st != ECKEEP_ROT)
                fprintf(stderr, "missing: %s has keep status %d, wanted %d\n", names[0], st, ECKEEP_ROT);
            CHECK(st == ECKEEP_ROT);
            CHECK(n < 2 || copies_are(&R, ECKEEP_ROT, 20000, "missing: the others"));
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(eckeep_copies_lost(R.db) == lost0 + 1);
        }
        rstop(&R);
        lclose(&L);
    }
    printf("  digest: retired copies bound at the COLD and held until the DIGEST, its job durable and loaded at an "
           "open, MATCHED; rows that differ: DIVERGED; a later DIGEST first: ORPHAN; rot or a missing copy: ROT, "
           "counted lost\n");
}

static atomic_int tmp_hook_ran;
/* somebody lists the directory's job files just now, as the digest thread does at a moment of its own after an open */
static void list_now(struct eng *db, const char *tmp)
{
    (void)tmp;
    atomic_fetch_add(&tmp_hook_ran, 1);
    eckeep_jobs_load(db);
}

/* The first listing of the job files removes every digest_*.tmp as the rest of a crash. It must be over before a job file
 * is written: it took the .tmp of a COLD applied right after the replica's open, the apply failed ("not written: No
 * such file or directory") and the engine with it. The digest thread is held before its listing, which the hook then
 * asks for between a .tmp and its rename: nothing is left to list there. The same for a leader's re-encode job (mutant
 * digestnotready). */
static void test_jobsweep(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("jobsweep", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, true);
    uint64_t last = LAST;
    lstop(&L);
    atomic_store(&eckeep_test_hold_load, true);
    atomic_store(&tmp_hook_ran, 0);
    if (ropen(&L, &R, 0) == 0) {
        atomic_store(&ecdigest_test_tmp_hook, list_now);
        CHECK(feed(&R, last) == 0);
        atomic_store(&ecdigest_test_tmp_hook, NULL);
        atomic_store(&eckeep_test_hold_load, false);
        CHECK(atomic_load(&tmp_hook_ran) >= 1);
        CHECK(eng_check(R.db) == 0);
        CHECK(!atomic_load(&R.db->diverged));
        CHECK(settled_of_key(R.dir) >= 1);
        CHECK(copies_are(&R, ECKEEP_MATCHED, 20000, "jobsweep"));
        rstop(&R);
    } else {
        CHECK(0);
    }
    atomic_store(&eckeep_test_hold_load, false);
    lclose(&L);

    rec_reset();
    atomic_store(&eckeep_test_hold_load, true);
    atomic_store(&tmp_hook_ran, 0);
    if (start("jobsweepldr", &L)) {
        const char name[1][256] = {"settled_p1_1_1_1.part"};
        atomic_store(&ecdigest_test_tmp_hook, list_now);
        CHECK(ecdigest_leader_reencode_prebind(L.db, 1, 7, name, 1) == 0);
        atomic_store(&ecdigest_test_tmp_hook, NULL);
        CHECK(atomic_load(&tmp_hook_ran) == 1);
        char jp[PATH_MAX + 64];
        snprintf(jp, sizeof jp, "%s/digest_1_7", L.dir);
        CHECK(job_flags(jp) == (long)ECDJ_LEADER);
        lclose(&L);
    }
    atomic_store(&eckeep_test_hold_load, false);
}

/* the child under crashfs (root = the replica's directory) of digestpower: the replica, applied through the COLD,
 * applies its DIGEST with the keep thread paused (the job is armed, never run) and loses power as it exits */
static int digest_power_child(const char *root, uint64_t last, uint64_t cpos)
{
    lt L;
    lt_paths(&L, root);
    rt R = {0};
    snprintf(R.dir, sizeof R.dir, "%s/rep", root);
    atomic_store(&eckeep_test_pause, true);
    if (ropen(&L, &R, cpos) != 0)
        _exit(2);
    if (replica_apply(R.db, last) != 0)
        _exit(5);
    power_ack(root, "applied");
    exit(0); /* the loss at exit is the shim's destructor; nothing closed, so no later sync covers the job file */
}

/* An applied DIGEST's job is durable before the apply goes on: power lost just after it, the open finds the job
 * armed and digests it (MATCHED), never holds the copies as unarmed (mutant digestjobnosync: the file is renamed
 * without its fdatasync, so the loss leaves it empty or torn) */
static void test_digestpower(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  digestpower: skipped (no %s)\n", SHIM);
        return;
    }
    lt L;
    rt R;
    rec_reset();
    if (!start("digestpower", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, true);
    uint64_t last = LAST, cpos = L.x.cold_fno;
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, cpos) == 0);
    rstop(&R);
    char jp[PATH_MAX + 64];
    snprintf(jp, sizeof jp, "%s/digest_%" PRId64 "_%" PRIu64, R.dir, (int64_t)KEY, c.z);
    CHECK(job_flags(jp) == 0);
    power_unack(L.root, "applied");
    fflush(NULL);
    char a[24], b[24];
    snprintf(a, sizeof a, "%" PRIu64, last);
    snprintf(b, sizeof b, "%" PRIu64, cpos);
    char *argv[] = {"test_ecapply", S, "--digest-power-child", L.root, a, b, "--mutant", (char *)mutant, NULL};
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", R.dir, 1); /* the replica only: the stores and the ack stay as written */
        setenv("CRASHFS_AT_EXIT", "1", 1);
        execv("/proc/self/exe", argv);
        _exit(127);
    }
    int st = child_status(pid);
    CHECK(st == 99 || st == 0);
    CHECK(power_acked(L.root, "applied"));
    if (!power_acked(L.root, "applied"))
        fprintf(stderr, "digestpower: the child's status %d, no ack\n", st);
    long f = job_flags(jp);
    if (f < 0 || !(f & ECDJ_ARMED))
        fprintf(stderr, "digestpower: after the power loss the job file's flags are %ld\n", f);
    CHECK(f >= 0 && (f & ECDJ_ARMED));
    if (ropen(&L, &R, last) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(copies_are(&R, ECKEEP_MATCHED, 20000, "digestpower: the job after the power loss"));
    CHECK(!atomic_load(&R.db->diverged));
    rstop(&R);
    lclose(&L);
    printf("  digestpower: power lost just after the DIGEST's apply: its job is armed at the open and MATCHED\n");
}

/* R9 (E10): degraded MK_COLD record applied on a replica (k+m-1 positions accepted on cluster EC, k+m-2 and
 * single-server partial positions refused; replica reads back bit-exact with known erasure). */
static atomic_uint EA_DEG_UP = 0x0eu; /* pos 0 down on a 2+2 stripe */
static int ea_deg_up_mask(void *c, uint64_t req_epoch, uint32_t probe_mask, uint32_t *up_out, unsigned *npos_out)
{
    (void)c, (void)req_epoch;
    uint32_t u = atomic_load(&EA_DEG_UP);
    *npos_out = 4;
    *up_out = probe_mask ? (u & probe_mask) : u;
    return 0;
}

static void test_degraded(void)
{
    static int seq;
    char root[PATH_MAX / 2], ldir[PATH_MAX], rdir[PATH_MAX], st[4][PATH_MAX];
    snprintf(root, sizeof root, "%s/ecapply-%d-degraded-%d", S, (int)getpid(), seq++);
    snprintf(ldir, sizeof ldir, "%s/db", root);
    snprintf(rdir, sizeof rdir, "%s/rep", root);
    char cmd[PATH_MAX + 64];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    CHECK(system(cmd) == 0);
    CHECK(mkdir(root, 0755) == 0 && mkdir(ldir, 0755) == 0 && mkdir(rdir, 0755) == 0);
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
    CHECK(eng_open(ldir, &o, &db) == 0 && db);
    CHECK(eng_series_ex(db, "s0", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &s0) == 0);
    CHECK(eng_close(db) == 0);
    int fd = open(ldir, O_RDONLY | O_DIRECTORY);
    CHECK(fd >= 0 && meta_require(fd, true, META_REQ_CLUSTER | META_REQ_REPLICA | META_REQ_EC) == 0);
    if (fd >= 0)
        close(fd);
    {
        char mp[PATH_MAX + 16];
        snprintf(mp, sizeof mp, "%s/META", ldir);
        FILE *mf = fopen(mp, "a");
        CHECK(mf && fputs("volume_uuid=7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c\n", mf) >= 0 && fclose(mf) == 0);
    }

    /* Open leader with 2+2 degraded cold ops */
    cold_ops dops = coldops_dir;
    dops.stripe_version = w_sv;
    dops.stripe_up_mask = ea_deg_up_mask;

    rec_reset();
    tier *t = NULL;
    CHECK(tier_open(ldir, &o, &t) == 0 && t);
    if (t)
        ecsettle_tier_quiesce(t);
    tier_settings set = {.k = 2, .m = 2, .grace_s = GRACE_S, .keep_s = 3600, .coarse_s = 86400, .cache_mb = 16,
                         .force_s = 3600, .wait_max_s = 1};
    tier_attach a = {.ops = &dops, .make = w_make, .settings = &set};
    tier_want_attach(t, 0, &a);
    db = NULL;
    CHECK(eng_open(ldir, &o, &db) == 0 && db);
    tier_want(NULL, 0);

    /* Initialize replica directory (FNO + SERIES) and copy leader's META (requires= and vuuid) */
    {
        eng *init_r = NULL;
        uint32_t rs0 = 0;
        CHECK(eng_open(rdir, &o, &init_r) == 0 && init_r);
        if (init_r) {
            CHECK(eng_series_ex(init_r, "s0", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &rs0) == 0 && rs0 == s0);
            CHECK(eng_close(init_r) == 0);
        }
        char a1[PATH_MAX + 32], a2[PATH_MAX + 32];
        snprintf(a1, sizeof a1, "%s/META", ldir), snprintf(a2, sizeof a2, "%s/META", rdir);
        CHECK(copy_file(a1, a2));
    }

    xport xp;
    memset(&xp, 0, sizeof xp);
    pthread_mutex_init(&xp.mu, NULL);
    struct jr_ops jops = {.ctx = &xp, .admit = xp_admit, .bytes = rx_bytes, .synced = xp_synced, .ship = rx_ship,
                          .wait = xp_wait, .seg_done = xp_seg_done};
    CHECK(eng_leader_attach(db, &jops) == 0);

    CHECK(rows(db, s0, 0, 0, 500, 1.0f) == 0);
    CHECK(eng_optimize(db) == 0);

    /* Trigger degraded settle on leader with pos 0 down */
    atomic_store(&EA_DEG_UP, 0x0eu);
    CHECK(settle_key(db, KEY) == TSDB_ERR_UNAVAILABLE);
    msleep(1100);
    CHECK(settle_key(db, KEY) == 0);
    uint32_t leader_pos = 0;
    {
        part *ec[4];
        size_t n = parts_of(db, KEY, ec, 4, true);
        CHECK(n == 1);
        if (n == 1) {
            struct ecpart *ep = atomic_load(&ec[0]->ec);
            leader_pos = ep->rec.positions;
            unsigned npos = (unsigned)ep->rec.k + (unsigned)ep->rec.m;
            CHECK(leader_pos != 0 && __builtin_popcount(leader_pos) == (int)(npos - 1) && !(leader_pos & 1u));
        }
        unref_all(ec, n);
    }
    uint64_t last = LAST;
    CHECK(eng_close(db) == 0);
    tier_put(t);

    /* Open replica over the same 4 stores and apply the recorded log (including degraded MK_COLD) */
    tier *rtier = NULL;
    eng *rdb = NULL;
    CHECK(tier_open(rdir, &o, &rtier) == 0 && rtier);
    if (rtier)
        ecsettle_tier_quiesce(rtier);
    tier_want_attach(rtier, 0, &a);
    CHECK(eng_open_replica(rdir, &o, 0, &rdb) == 0 && rdb);
    tier_want(NULL, 0);
    rt R = {.t = rtier, .db = rdb};
    snprintf(R.dir, sizeof R.dir, "%s", rdir);
    CHECK(feed(&R, last) == 0);

    /* Replica must list the degraded .ec part with the exact k'+m-1 positions bitmap and serve exact rows */
    {
        part *ec[4];
        size_t n = parts_of(rdb, KEY, ec, 4, true);
        CHECK(n == 1);
        if (n == 1) {
            struct ecpart *ep = atomic_load(&ec[0]->ec);
            CHECK(ep->rec.positions == leader_pos);
            /* Single-server decode of this degraded record must be refused; k+m-2 on cluster EC must be refused */
            size_t rl = ec_record_size(&ep->rec);
            uint8_t *rb = malloc(rl);
            CHECK(rb && ec_record_encode_as(&ep->rec, rb, rl, true) == 0);
            ec_record tmp;
            CHECK(ec_record_decode_as(rb, rl, &tmp, false) == TSDB_ERR_CORRUPT);
            uint32_t bad2 = leader_pos & ~(leader_pos & (uint32_t)(-(int32_t)leader_pos)); /* clear 1 more bit */
            memcpy(rb + EC_REC_POSITIONS, &bad2, 4);
            CHECK(ec_record_decode_as(rb, rl, &tmp, true) == TSDB_ERR_CORRUPT);
            free(rb);
        }
        unref_all(ec, n);
    }
    CHECK(holds(rdb, s0, 0, 0, 500, 1.0f));

    CHECK(eng_close(rdb) == 0);
    tier_put(rtier);
    free(xp.cold);
    pthread_mutex_destroy(&xp.mu);
    rec_reset();
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", root);
    CHECK(system(cmd) == 0);
    printf("  degraded: replica applied degraded MK_COLD (positions 0x%x), read back bit-exact, refused k+m-2 and "
           "single-server partial bitmap\n", leader_pos);
}

/* ------------------------------------------------------------ unsettle: R10 MK_UNSETTLE leader + replica + GC gate */

static void remove_settled_files(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return;
    for (struct dirent *de; (de = readdir(d));) {
        if (strncmp(de->d_name, "settled_", 8) == 0) {
            char p[PATH_MAX + 256];
            snprintf(p, sizeof p, "%s/%s", dir, de->d_name);
            unlink(p);
        }
    }
    closedir(d);
}

static int snap_mid_unsettle_rc;
static uint64_t snap_mid_unsettle_hold;

static void unsettle_snap_hook(struct eng *db)
{
    snap_mid_unsettle_hold = eng_unsettle_hold_pos(db);
    struct snap_info si;
    memset(&si, 0, sizeof si);
    snap_mid_unsettle_rc = snap_make(db, "snap_mid_unsettle", &si);
    if (snap_mid_unsettle_rc == 0)
        snap_release(si.path);
}

static void test_unsettle(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("unsettle", &L))
        return;
    make_replica(&L, &R);
    eccold_cut c;
    workload(&L, &c, false);
    uint64_t cold_pos = L.x.cold_fno;
    CHECK(cold_pos > 0 && cold_pos == c.pos);

    /* Remove settled_ on leader so eng_unsettle_key exercises the cluster decode path. */
    remove_settled_files(L.dir);

    int64_t *keys = NULL;
    size_t nkeys = 0;
    CHECK(eng_ec_keys(L.db, &keys, &nkeys) == 0 && nkeys == 1 && keys && keys[0] == KEY);
    free(keys);

    /* Verify snap_make returns SNAP_RETRY in the window between MK_UNSETTLE commit and leader swap (MUST-FIX #2). */
    snap_mid_unsettle_rc = 0;
    snap_mid_unsettle_hold = 0;
    atomic_store(&ecunsettle_leader_crash_hook, unsettle_snap_hook);

    ecunsettle_progress p0, p1;
    ecunsettle_get_progress(&p0);
    uint64_t objs = 0, bytes = 0;
    CHECK(eng_unsettle_key(L.db, KEY, &objs, &bytes) == 0);
    atomic_store(&ecunsettle_leader_crash_hook, NULL);
    CHECK(snap_mid_unsettle_hold > 0 && snap_mid_unsettle_rc == SNAP_RETRY);
    CHECK(eng_unsettle_hold_pos(L.db) == 0);
    CHECK(objs >= 1 && bytes > 0);
    ecunsettle_get_progress(&p1);
    CHECK(p1.keys_done == p0.keys_done + 1 && p1.objs_done == p0.objs_done + objs &&
          p1.bytes_done == p0.bytes_done + bytes && p1.from_decode >= p0.from_decode + objs);

    /* After swap completes, snap_make succeeds cleanly with plain .part listed (no .ec). */
    {
        struct snap_info si;
        memset(&si, 0, sizeof si);
        CHECK(snap_make(L.db, "snap_post_unsettle", &si) == 0 && si.nparts >= objs);
        snap_release(si.path);
    }

    /* Leader now holds plain .part files only for KEY, and all rows remain intact. */
    part *ec[8], *plain[8];
    size_t ne = parts_of(L.db, KEY, ec, 8, true);
    size_t np = parts_of(L.db, KEY, plain, 8, false);
    CHECK(ne == 0 && np >= objs);
    unref_all(ec, ne);
    unref_all(plain, np);
    CHECK(p_holds(L.db) && d1_holds(L.db, false));

    /* GC gating: while lead_applied_floor < MK_UNSETTLE pos, ecgc_take_due_retired MUST NOT release unsettled oids. */
    uint64_t last = LAST;
    eng_leader_applied_floor(L.db, cold_pos);
    uint8_t (*due)[16] = NULL;
    size_t ndue = 0;
    CHECK(ecgc_take_due_retired(L.db, INT64_MAX, &due, &ndue) == 0 && ndue == 0);
    free(due);
    /* Once all log replicas have applied past MK_UNSETTLE, ecgc_take_due_retired releases the unsettled oids.
     * Under slow ASan runs a background settle/merge snapshot can briefly hold a ref on a retired .ec part. */
    eng_leader_applied_floor(L.db, last);
    due = NULL;
    ndue = 0;
    int due_rc = 0;
    for (int tries = 0; tries < 40; tries++) {
        free(due);
        due = NULL;
        ndue = 0;
        due_rc = ecgc_take_due_retired(L.db, INT64_MAX, &due, &ndue);
        if (due_rc != 0 || ndue == objs)
            break;
        usleep(50000);
    }
    CHECK(due_rc == 0 && ndue == objs);
    free(due);

    lstop(&L);

    /* Replica applies MK_COLD first (lists .ec parts), removes settled_ copies, then applies MK_UNSETTLE via decode. */
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, cold_pos) == 0);
    ne = parts_of(R.db, KEY, ec, 8, true);
    CHECK(ne == objs);
    unref_all(ec, ne);
    remove_settled_files(R.dir);

    /* Direct eng_unsettle_key on a replica must be refused with TSDB_ERR_READONLY. */
    CHECK(eng_unsettle_key(R.db, KEY, NULL, NULL) == TSDB_ERR_READONLY);

    CHECK(replica_apply(R.db, last) == 0);
    ne = parts_of(R.db, KEY, ec, 8, true);
    np = parts_of(R.db, KEY, plain, 8, false);
    CHECK(ne == 0 && np >= objs);
    unref_all(ec, ne);
    unref_all(plain, np);
    CHECK(p_holds(R.db) && d1_holds(R.db, false));
    rstop(&R);

    /* Reopen replica at cold_pos (idempotent replay of MK_UNSETTLE) and at last (PPOS validation on reopen). */
    if (ropen(&L, &R, cold_pos) == 0) {
        CHECK(replica_apply(R.db, last) == 0);
        ne = parts_of(R.db, KEY, ec, 8, true);
        np = parts_of(R.db, KEY, plain, 8, false);
        CHECK(ne == 0 && np >= objs);
        unref_all(ec, ne);
        unref_all(plain, np);
        CHECK(p_holds(R.db) && d1_holds(R.db, false));
        rstop(&R);
    } else {
        CHECK(0);
    }
    if (ropen(&L, &R, last) == 0) {
        ne = parts_of(R.db, KEY, ec, 8, true);
        CHECK(ne == 0);
        unref_all(ec, ne);
        CHECK(p_holds(R.db) && d1_holds(R.db, false));
        rstop(&R);
    } else {
        CHECK(0);
    }
    lclose(&L);

    /* MUST-FIX #1 regression: depose leader between MK_UNSETTLE append and commit (TSDB_ERR_INDETERMINATE).
     * Because the marker reached the WAL (pos != 0) and may still commit under the next leader, unsettle_hold_pos
     * MUST stay armed (clamping REPL.floor and keeping snap_make at SNAP_RETRY) and the .ec part stays listed. */
    {
        lt L2;
        if (start("unsettle-indet", &L2)) {
            eccold_cut c2;
            workload(&L2, &c2, false);
            remove_settled_files(L2.dir);
            atomic_store(&L2.x.depose_on_unsettle, true);
            CHECK(eng_unsettle_key(L2.db, KEY, NULL, NULL) == TSDB_ERR_INDETERMINATE);
            CHECK(eng_unsettle_hold_pos(L2.db) > 0);
            struct snap_info si;
            memset(&si, 0, sizeof si);
            int src = snap_make(L2.db, "snap_indet_unsettle", &si);
            if (src == 0)
                snap_release(si.path);
            CHECK(src == SNAP_RETRY);
            part *ec2[8];
            size_t ne2 = parts_of(L2.db, KEY, ec2, 8, true);
            CHECK(ne2 >= 1);
            unref_all(ec2, ne2);
            lstop(&L2);
            lclose(&L2);
        } else {
            CHECK(0);
        }
    }
    printf("  unsettle: leader MK_UNSETTLE + GC applied-floor gate + INDETERMINATE hold + replica decode apply + "
           "PPOS reopen + idempotent replay\n");
}

/* ------------------------------------------------------------ reencode: R10 cluster re-encode leader + replica */

static void reenc_intent_exit(eng *db, int which)
{
    (void)db;
    if (which == ECAPPLY_CRASH_MID_INTENT)
        _exit(99);
}

static void test_reencode(void)
{
    /* Part A: 3 .ec objects + 1 young .part on KEY re-encoded on leader -> MK_COLD(nretired=3) + MK_DIGEST ->
     * GC applied-floor gate -> replica applies (retires 3 .ec + young part, lists 1 .ec, verifies MK_DIGEST
     * synchronously, serves exact rows including overwrite) -> idempotent reopen. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode", &L))
            return;
        make_replica(&L, &R);
        /* Build 3 settled .ec parts on KEY (with distinct ranges + an overwrite in batch 3). */
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 400, 100, 401.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        /* Add a late young .part on KEY that overwrites timestamps [10..29] and adds s1 rows. */
        CHECK(rows(L.db, L.s[0], 0, 10, 20, 9000.0f) == 0);
        CHECK(rows(L.db, L.s[1], 0, 0, 50, 500.0f) == 0);

        part *ec[8], *plain[8], *sel[16];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        size_t np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 3 && np >= 1);
        size_t nsel = 0;
        for (size_t i = 0; i < ne; i++)
            sel[nsel++] = ec[i];
        for (size_t i = 0; i < np; i++)
            sel[nsel++] = plain[i];
        size_t reenc = 0;
        int rc = eng_reencode(L.db, KEY, sel, nsel, &reenc);
        unref_all(ec, ne);
        unref_all(plain, np);
        CHECK(rc == 0 && reenc == nsel);

        /* Verify MK_COLD carried nretired == 3 and nobjs == 1. */
        uint64_t cold_pos = L.x.cold_fno;
        uint64_t last = LAST;
        CHECK(cold_pos > 0 && last > cold_pos); /* MK_DIGEST appended after MK_COLD */
        mk dm;
        CHECK(L.x.cold && mk_decode(L.x.cold, L.x.ncold, &dm) == 0 && dm.type == MK_COLD &&
              dm.u.cold.nobjs == 1 && dm.u.cold.nretired == 3);

        /* Leader lists 1 .ec part and 0 plain parts on KEY, and serves all rows including the overwrite. */
        ne = parts_of(L.db, KEY, ec, 8, true);
        np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 1 && np == 0);
        unref_all(ec, ne);
        unref_all(plain, np);
        CHECK(holds(L.db, L.s[1], 0, 0, 50, 500.0f));
        {
            qctx *q = query(L.db, L.s[0], 0);
            CHECK(q->n == 500);
            for (int i = 0; q->n == 500 && i < 500; i++) {
                float want = (i >= 10 && i < 30) ? 9000.0f + (float)(i - 10) : 1.0f + (float)i;
                CHECK(q->ts[i] == DAY0 + 1000LL * i && q->v[i] == want);
            }
            free(q);
        }

        /* GC gate: retired oids stay held while lead_applied_floor < digest_pos, then release once floor >= last. */
        eng_leader_applied_floor(L.db, cold_pos);
        uint8_t (*due)[16] = NULL;
        size_t ndue = 0;
        CHECK(ecgc_take_due_retired(L.db, INT64_MAX, &due, &ndue) == 0 && ndue == 0);
        free(due);
        eng_leader_applied_floor(L.db, last);
        due = NULL, ndue = 0;
        CHECK(ecgc_take_due_retired(L.db, INT64_MAX, &due, &ndue) == 0 && ndue == 3);
        free(due);

        lstop(&L);

        /* Replica replays the entire log (3 settles + late inserts + re-encode MK_COLD + MK_DIGEST). */
        if (ropen(&L, &R, 0) != 0) {
            CHECK(0);
            lclose(&L);
            return;
        }
        CHECK(feed(&R, last) == 0);
        CHECK(!atomic_load(&R.db->diverged));
        ne = parts_of(R.db, KEY, ec, 8, true);
        np = parts_of(R.db, KEY, plain, 8, false);
        CHECK(ne == 1 && np == 0);
        unref_all(ec, ne);
        unref_all(plain, np);
        CHECK(count_names(R.dir, "retired_") >= 3);
        CHECK(holds(R.db, L.s[1], 0, 0, 50, 500.0f));
        {
            qctx *q = query(R.db, L.s[0], 0);
            CHECK(q->n == 500);
            for (int i = 0; q->n == 500 && i < 500; i++) {
                float want = (i >= 10 && i < 30) ? 9000.0f + (float)(i - 10) : 1.0f + (float)i;
                CHECK(q->ts[i] == DAY0 + 1000LL * i && q->v[i] == want);
            }
            free(q);
        }
        CHECK(eng_check(R.db) == 0);
        rstop(&R);
        /* Clean reopen at last. */
        if (ropen(&L, &R, last) == 0) {
            ne = parts_of(R.db, KEY, ec, 8, true);
            CHECK(ne == 1 && !atomic_load(&R.db->diverged));
            unref_all(ec, ne);
            CHECK(holds(R.db, L.s[1], 0, 0, 50, 500.0f));
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part B: a replica part on KEY with ppos > Z during re-encode MK_COLD triggers DIVERGED. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-above", &L))
            return;
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 400, 50, 401.0f) == 0);
        part *ec[8], *plain[8], *sel[16];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        size_t np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 2 && np >= 1);
        size_t nsel = 0;
        for (size_t i = 0; i < ne; i++)
            sel[nsel++] = ec[i];
        for (size_t i = 0; i < np; i++)
            sel[nsel++] = plain[i];
        CHECK(eng_reencode(L.db, KEY, sel, nsel, NULL) == 0);
        unref_all(ec, ne);
        unref_all(plain, np);
        eccold_cut c;
        eccold_test_last(&c);
        uint64_t cpos = L.x.cold_fno, last = LAST;
        lstop(&L);

        if (ropen(&L, &R, 0) == 0) {
            CHECK(feed(&R, cpos - 1) == 0);
            part *own[8];
            size_t no = parts_of(R.db, KEY, own, 8, false);
            CHECK(no >= 1);
            if (no >= 1) {
                const char *nm[1] = {own[0]->name};
                pthread_mutex_lock(&R.db->publish_lock);
                CHECK(ppos_record(R.db, nm, 1, c.z + 1) == 0);
                pthread_mutex_unlock(&R.db->publish_lock);
            }
            unref_all(own, no);
            CHECK(replica_apply(R.db, last) != 0);
            CHECK(atomic_load(&R.db->diverged));
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part C: replica crashes mid-intent (ECAPPLY_STEP_INTENT) on re-encode MK_COLD -> v5 intent rolls forward. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-crash", &L))
            return;
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        part *ec[8];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        CHECK(ne == 2);
        CHECK(eng_reencode(L.db, KEY, ec, ne, NULL) == 0);
        unref_all(ec, ne);
        uint64_t cpos = L.x.cold_fno, last = LAST;
        lstop(&L);

        fflush(NULL);
        pid_t pid = fork();
        if (pid == 0) {
            if (ropen(&L, &R, 0) != 0)
                _exit(2);
            if (feed(&R, cpos - 1) != 0)
                _exit(3);
            atomic_store(&ecapply_crash_hook, reenc_intent_exit);
            (void)replica_apply(R.db, last);
            _exit(4);
        }
        CHECK(child_status(pid) == 99);
        if (ropen(&L, &R, cpos - 1) == 0) {
            CHECK(replica_apply(R.db, last) == 0);
            CHECK(!atomic_load(&R.db->diverged));
            ne = parts_of(R.db, KEY, ec, 8, true);
            CHECK(ne == 1);
            unref_all(ec, ne);
            CHECK(holds(R.db, L.s[0], 0, 0, 400, 1.0f));
            CHECK(eng_check(R.db) == 0);
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part D: empty-output re-encode (tombstones delete every row -> MK_COLD with nobjs=0, nretired=2, empty .part as
     * MK_FILE_Y) + ecapply_cold_decide_ex (all/none/partial) + replica apply + mid-intent crash recovery. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-empty", &L))
            return;
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        /* Delete every row of s0 on day 0 (produces a tombstone-only part above the 2 .ec parts). */
        CHECK(eng_delete_range(L.db, L.s[0], DAY0, DAY0 + DAY_MS) == 0);
        part *ec[8], *plain[8], *sel[16];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        size_t np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 2 && np >= 1);
        uint8_t ret_oids[2 * MK_OID];
        for (size_t i = 0; i < 2 && i < ne; i++) {
            struct ecpart *ep = atomic_load(&ec[i]->ec);
            memcpy(ret_oids + i * MK_OID, ep->rec.oid, MK_OID);
        }
        /* Before re-encode: all 2 retired oids are still listed -> decide_ex answers 0 (not done); 1 real + 1 bogus
         * oid -> partial -> TSDB_ERR_CORRUPT. */
        CHECK(ecapply_cold_decide_ex(L.db, KEY, NULL, 0, ret_oids, 2) == 0);
        {
            uint8_t partial[2 * MK_OID];
            memcpy(partial, ret_oids, MK_OID);
            memset(partial + MK_OID, 0xee, MK_OID);
            CHECK(ecapply_cold_decide_ex(L.db, KEY, NULL, 0, partial, 2) == TSDB_ERR_CORRUPT);
        }
        size_t nsel = 0;
        for (size_t i = 0; i < ne; i++)
            sel[nsel++] = ec[i];
        for (size_t i = 0; i < np; i++)
            sel[nsel++] = plain[i];
        CHECK(eng_reencode(L.db, KEY, sel, nsel, NULL) == 0);
        unref_all(ec, ne);
        unref_all(plain, np);

        mk dm;
        CHECK(L.x.cold && mk_decode(L.x.cold, L.x.ncold, &dm) == 0 && dm.type == MK_COLD &&
              dm.u.cold.nobjs == 0 && dm.u.cold.nretired == 2 && dm.u.cold.nfiles >= 1);
        /* After re-encode: none of the 2 retired oids are listed -> decide_ex answers 1 (done). */
        CHECK(ecapply_cold_decide_ex(L.db, KEY, NULL, 0, ret_oids, 2) == 1);
        ne = parts_of(L.db, KEY, ec, 8, true);
        CHECK(ne == 0);
        unref_all(ec, ne);
        {
            qctx *q = query(L.db, L.s[0], 0);
            CHECK(q->n == 0);
            free(q);
        }
        uint64_t cpos = L.x.cold_fno, last = LAST;
        lstop(&L);

        /* Replica crashes mid-intent on empty-output MK_COLD, then recovers and finishes cleanly. */
        fflush(NULL);
        pid_t pid = fork();
        if (pid == 0) {
            if (ropen(&L, &R, 0) != 0)
                _exit(2);
            if (feed(&R, cpos - 1) != 0)
                _exit(3);
            atomic_store(&ecapply_crash_hook, reenc_intent_exit);
            (void)replica_apply(R.db, last);
            _exit(4);
        }
        CHECK(child_status(pid) == 99);
        if (ropen(&L, &R, cpos - 1) == 0) {
            CHECK(replica_apply(R.db, last) == 0);
            CHECK(!atomic_load(&R.db->diverged));
            ne = parts_of(R.db, KEY, ec, 8, true);
            CHECK(ne == 0);
            unref_all(ec, ne);
            qctx *q = query(R.db, L.s[0], 0);
            CHECK(q->n == 0);
            free(q);
            CHECK(eng_check(R.db) == 0);
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part E: transient store outage during replica synchronous MK_DIGEST on retired .ec MUST NOT acknowledge
     * MK_DIGEST (keeps applied < digest_pos so MK_GC stays gated); reopening with stores UP completes it cleanly. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-digunavail", &L))
            return;
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        part *ec[8];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        CHECK(ne == 2);
        CHECK(eng_reencode(L.db, KEY, ec, ne, NULL) == 0);
        unref_all(ec, ne);
        uint64_t cpos = L.x.cold_fno, last = LAST;
        CHECK(cpos > 0 && last > cpos);
        lstop(&L);

        if (ropen(&L, &R, 0) == 0) {
            CHECK(feed(&R, cpos) == 0);
            CHECK(replica_applied_end(R.db) == cpos);
            /* Mark all 3 stores down so retired .ec objects are unreadable (-> TSDB_ERR_UNAVAILABLE). */
            tier_store_set_down(R.t, 0, CHUNK_STORE_DOWN_IOERR);
            tier_store_set_down(R.t, 1, CHUNK_STORE_DOWN_IOERR);
            tier_store_set_down(R.t, 2, CHUNK_STORE_DOWN_IOERR);
            atomic_store(&ecdigest_test_retry_ms, 50);
            int rc = replica_apply(R.db, last);
            atomic_store(&ecdigest_test_retry_ms, -1);
            CHECK(rc == TSDB_ERR_UNAVAILABLE);
            CHECK(replica_applied_end(R.db) == cpos); /* MUST NOT advance applied past MK_DIGEST */
            CHECK(!atomic_load(&R.db->diverged));
            rstop(&R);
        } else {
            CHECK(0);
        }
        /* Reopen with all 3 stores UP: synchronous digest now succeeds and advances applied to last. */
        if (ropen(&L, &R, cpos) == 0) {
            CHECK(replica_apply(R.db, last) == 0);
            CHECK(replica_applied_end(R.db) == last);
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(holds(R.db, L.s[0], 0, 0, 400, 1.0f));
            CHECK(eng_check(R.db) == 0);
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part F: retired .ec object whose chunks were already removed across all UP stores (e.g. a freshly reset replica
     * catching up through historical WAL after MK_GC/stripe rebuild) MUST NOT fail-stop replica_apply or mark
     * DIVERGED: per D25, synchronous MK_DIGEST releases the retired copies unchecked and advances applied to last. */
    {
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-diggone", &L))
            return;
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 200, 201.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        part *ec[8];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        CHECK(ne == 2);
        uint8_t gone_oid[16];
        struct ecpart *ec0 = atomic_load(&ec[0]->ec);
        CHECK(ec0 != NULL);
        memcpy(gone_oid, ec0->rec.oid, 16);
        CHECK(eng_reencode(L.db, KEY, ec, ne, NULL) == 0);
        unref_all(ec, ne);
        uint64_t cpos = L.x.cold_fno, last = LAST;
        CHECK(cpos > 0 && last > cpos);
        lstop(&L);

        if (ropen(&L, &R, 0) == 0) {
            CHECK(feed(&R, cpos) == 0);
            CHECK(replica_applied_end(R.db) == cpos);
            /* Remove all chunks of one retired .ec object across all UP stores (simulates prior GC/store wipe). */
            coldvol *cv = tier_cold(R.db);
            CHECK(cv != NULL);
            for (unsigned pos = 0; cv && pos < 3; pos++) {
                int drc = cv->ops->del(cv->ctx, gone_oid, pos, 1, COLD_DEL_GC);
                CHECK(drc == 0 || drc == TSDB_ERR_NOTFOUND);
            }
            /* Part G: if replica_stop is set during synchronous MK_DIGEST on a missing/rotted retired copy (e.g.
             * clean shutdown or replica reset mid-apply), replica_apply returns TSDB_ERR_STOPPED without advancing
             * applied past MK_DIGEST and without failing the engine (RP_STOP). */
            atomic_store(&R.db->replica_stop, true);
            CHECK(replica_apply(R.db, last) == TSDB_ERR_STOPPED);
            CHECK(replica_applied_end(R.db) == cpos);
            CHECK(eng_check(R.db) == 0);
            CHECK(!atomic_load(&R.db->diverged));
            atomic_store(&R.db->replica_stop, false);

            /* Synchronous MK_DIGEST sees permanent absence (all stores UP) and completes cleanly per D25. */
            uint64_t lost0 = eckeep_copies_lost(R.db);
            CHECK(replica_apply(R.db, last) == 0);
            CHECK(replica_applied_end(R.db) == last);
            CHECK(eckeep_copies_lost(R.db) > lost0);
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(holds(R.db, L.s[0], 0, 0, 400, 1.0f));
            CHECK(eng_check(R.db) == 0);
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }

    /* Part H: regression for leader-reencode settled_ leak + follower cold-apply crash/rebind false DIVERGED:
     *   H1: leader settles 1 .ec part, then re-encodes that .ec + 2 young .part files into 1 .ec (leaving both the
     *       prior settled_ copy and the young settled_ copies without a same-stem .ec), then restarts as a follower:
     *       all settled_ copies are bound to an ECDJ_ARMED|ECDJ_MATCHED|ECDJ_LEADER job (never R_HOLD, never returned
     *       by eckeep_unbound()) and release cleanly with keep_s = 0.
     *   H2: replica with a stale unbound settled_ file on disk crashes mid-intent (ECAPPLY_CRASH_MID_INTENT) on a
     *       later MK_COLD: because ecapply_cold pre-writes digest_<key>_<z> before cold_intent, reopen/rebind keeps
     *       only the COLD's own retired copies and matches MK_DIGEST without DIVERGED.
     *   H3: leader crashes after MK_DIGEST commits for a mixed (.ec + .part) re-encode and before marking its
     *       ECDJ_LEADER job matched: reopening as a follower and replaying MK_DIGEST marks it matched without falsely
     *       re-hashing only the settled_ copies against the full-set MK_DIGEST. */
    {
        /* H1 */
        lt L;
        rec_reset();
        if (!start("reencode-ldrmatch", &L))
            return;
        CHECK(rows(L.db, L.s[0], 0, 0, 100, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        settled_checked(&L);
        CHECK(rows(L.db, L.s[0], 0, 100, 100, 101.0f) == 0);
        CHECK(rows(L.db, L.s[0], 0, 200, 100, 201.0f) == 0);
        part *ec[8], *plain[8], *sel[16];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        size_t np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 1 && np >= 2);
        size_t nsel = 0;
        for (size_t i = 0; i < ne; i++)
            sel[nsel++] = ec[i];
        for (size_t i = 0; i < np; i++)
            sel[nsel++] = plain[i];
        CHECK(eng_reencode(L.db, KEY, sel, nsel, NULL) == 0);
        unref_all(ec, ne);
        unref_all(plain, np);
        eccold_cut c;
        eccold_test_last(&c);
        char jp[PATH_MAX + 64];
        snprintf(jp, sizeof jp, "%s/digest_%" PRId64 "_%" PRIu64, L.dir, (int64_t)KEY, c.z);
        long fl = job_flags(jp);
        CHECK(fl >= 0 && (fl & (ECDJ_ARMED | ECDJ_MATCHED | ECDJ_LEADER)) == (ECDJ_ARMED | ECDJ_MATCHED | ECDJ_LEADER));
        CHECK(settled_of_key(L.dir) >= (int)(ne + np));
        lstop(&L);

        rt R = {0};
        snprintf(R.dir, sizeof R.dir, "%s", L.dir);
        if (ropen(&L, &R, 0) == 0) {
            uint64_t end = replica_log_end(R.db);
            CHECK(replica_apply(R.db, end) == 0);
            char (*ub)[256] = NULL;
            CHECK(eckeep_unbound(R.db, KEY, &ub) == 0);
            free(ub);
            CHECK(copies_are(&R, ECKEEP_MATCHED, 20000, "reencode-ldrmatch: follower reopen"));
            CHECK(!atomic_load(&R.db->diverged));
            rstop(&R);
            L.set.keep_s = 0;
            if (ropen(&L, &R, end) == 0) {
                char names[8][256];
                size_t nn = retired_names(R.dir, names, 8);
                bool gone = false;
                for (int i = 0; i < 200 && !gone; i++) {
                    if (nn)
                        (void)eckeep_test_wait(R.db, names[0], 50);
                    gone = settled_of_key(R.dir) == 0 && access(jp, F_OK) != 0;
                    if (!gone)
                        usleep(50000);
                }
                CHECK(gone);
                CHECK(!atomic_load(&R.db->diverged));
                rstop(&R);
            } else {
                CHECK(0);
            }
        } else {
            CHECK(0);
        }
        lclose(&L);
    }
    {
        /* H2: stale unbound settled_ file + follower crash mid-intent during MK_COLD */
        /* First build a valid part file on KEY with different data in a separate scratch db (before start(&L) so
         * TSDB_TEST_TIER stays pointed at L's chunk stores). */
        char stale_tmp[PATH_MAX + 64];
        snprintf(stale_tmp, sizeof stale_tmp, "%s/stale_part_%d.part", S, (int)getpid());
        {
            lt S2;
            rec_reset();
            if (start("reencode-stale-src", &S2)) {
                CHECK(rows(S2.db, S2.s[0], 0, 500, 50, 777.0f) == 0);
                part *sp[4];
                size_t nsp = parts_of(S2.db, KEY, sp, 4, false);
                CHECK(nsp >= 1);
                if (nsp >= 1) {
                    char srcp[PATH_MAX + 256];
                    snprintf(srcp, sizeof srcp, "%s/%s", S2.dir, sp[0]->name);
                    int in_fd = open(srcp, O_RDONLY), out_fd = open(stale_tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
                    CHECK(in_fd >= 0 && out_fd >= 0);
                    char buf[4096];
                    ssize_t r;
                    while (in_fd >= 0 && out_fd >= 0 && (r = read(in_fd, buf, sizeof buf)) > 0)
                        CHECK(write(out_fd, buf, (size_t)r) == r);
                    if (in_fd >= 0)
                        close(in_fd);
                    if (out_fd >= 0)
                        close(out_fd);
                }
                unref_all(sp, nsp);
                lstop(&S2);
                lclose(&S2);
            }
        }
        lt L;
        rt R;
        rec_reset();
        if (!start("reencode-prebind", &L)) {
            unlink(stale_tmp);
            return;
        }
        make_replica(&L, &R);
        CHECK(rows(L.db, L.s[0], 0, 0, 100, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        uint64_t cpos = L.x.cold_fno, last = LAST;
        CHECK(cpos > 0 && last > cpos);
        lstop(&L);

        /* Feed replica through cpos - 1, then plant the stale unbound settled_ file of KEY into R.dir. */
        if (ropen(&L, &R, 0) == 0) {
            CHECK(feed(&R, cpos - 1) == 0);
            rstop(&R);
        } else {
            CHECK(0);
            unlink(stale_tmp);
            lclose(&L);
            return;
        }
        {
            char dstp[PATH_MAX + 256];
            snprintf(dstp, sizeof dstp, "%s/settled_p%" PRId64 "_99999_99999_0.part", R.dir, (int64_t)KEY);
            int in_fd = open(stale_tmp, O_RDONLY), out_fd = open(dstp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            CHECK(in_fd >= 0 && out_fd >= 0);
            char buf[4096];
            ssize_t r;
            while (in_fd >= 0 && out_fd >= 0 && (r = read(in_fd, buf, sizeof buf)) > 0)
                CHECK(write(out_fd, buf, (size_t)r) == r);
            if (in_fd >= 0)
                close(in_fd);
            if (out_fd >= 0) {
                fsync(out_fd);
                close(out_fd);
            }
            unlink(stale_tmp);
        }
        fflush(NULL);
        pid_t pid = fork();
        if (pid == 0) {
            if (ropen(&L, &R, cpos - 1) != 0)
                _exit(2);
            atomic_store(&ecapply_crash_hook, reenc_intent_exit);
            (void)replica_apply(R.db, last);
            _exit(4);
        }
        CHECK(child_status(pid) == 99);
        if (ropen(&L, &R, cpos - 1) == 0) {
            CHECK(replica_apply(R.db, last) == 0);
            char names[8][256];
            size_t nn = retired_names(R.dir, names, 8);
            bool found_real = false;
            for (size_t i = 0; i < nn; i++) {
                if (strstr(names[i], "_99999_99999_"))
                    continue;
                found_real = true;
                CHECK(eckeep_test_wait(R.db, names[i], 20000) == ECKEEP_MATCHED);
            }
            CHECK(found_real);
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(eng_check(R.db) == 0);
            CHECK(holds(R.db, L.s[0], 0, 0, 100, 1.0f));
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }
    {
        /* H3: mixed leader re-encode crashes between MK_DIGEST commit and writing ECDJ_MATCHED -> follower replay */
        lt L;
        rec_reset();
        if (!start("reencode-ldrreplay", &L))
            return;
        CHECK(rows(L.db, L.s[0], 0, 0, 200, 1.0f) == 0);
        CHECK(eng_optimize(L.db) == 0);
        CHECK(settle_key(L.db, KEY) == 0);
        settled_checked(&L);
        CHECK(rows(L.db, L.s[0], 0, 200, 100, 201.0f) == 0);
        part *ec[8], *plain[8], *sel[16];
        size_t ne = parts_of(L.db, KEY, ec, 8, true);
        size_t np = parts_of(L.db, KEY, plain, 8, false);
        CHECK(ne == 1 && np >= 1);
        size_t nsel = 0;
        for (size_t i = 0; i < ne; i++)
            sel[nsel++] = ec[i];
        for (size_t i = 0; i < np; i++)
            sel[nsel++] = plain[i];
        CHECK(eng_reencode(L.db, KEY, sel, nsel, NULL) == 0);
        unref_all(ec, ne);
        unref_all(plain, np);
        eccold_cut c;
        eccold_test_last(&c);
        char lnames[8][256];
        size_t nln = retired_names(L.dir, lnames, 8);
        CHECK(nln >= 2);
        /* Rewind digest_<KEY>_<c.z> back to unarmed ECDJ_LEADER (as if crashed right after MK_DIGEST committed). */
        CHECK(ecdigest_leader_reencode_prebind(L.db, KEY, c.z, (const char (*)[256])lnames, nln) == 0);
        char jp[PATH_MAX + 64];
        snprintf(jp, sizeof jp, "%s/digest_%" PRId64 "_%" PRIu64, L.dir, (int64_t)KEY, c.z);
        CHECK(job_flags(jp) == (long)ECDJ_LEADER);
        lstop(&L);

        rt R = {0};
        snprintf(R.dir, sizeof R.dir, "%s", L.dir);
        if (ropen(&L, &R, 0) == 0) {
            uint64_t end = replica_log_end(R.db);
            CHECK(replica_apply(R.db, end) == 0);
            CHECK(replica_applied_end(R.db) == end);
            long fl = job_flags(jp);
            CHECK(fl >= 0 &&
                  (fl & (ECDJ_ARMED | ECDJ_MATCHED | ECDJ_LEADER)) == (ECDJ_ARMED | ECDJ_MATCHED | ECDJ_LEADER));
            CHECK(copies_are(&R, ECKEEP_MATCHED, 20000, "reencode-ldrreplay"));
            CHECK(!atomic_load(&R.db->diverged));
            CHECK(eng_check(R.db) == 0);
            CHECK(holds(R.db, L.s[0], 0, 0, 300, 1.0f));
            rstop(&R);
        } else {
            CHECK(0);
        }
        lclose(&L);
    }
    printf("  reencode: leader MK_COLD(nretired) + MK_DIGEST + GC floor gate + replica apply + above-Z DIVERGED + "
           "mid-intent crash + empty output + digest outage gate + retired chunks gone + prebind/leader-reopen\n");
}

/* D4: leader-made MK_COLD_SUMMARY on young-only key (no .ec parts), replica apply, and mid-intent crash recovery. */
static void test_cold_summary(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("cold_summary", &L))
        return;
    make_replica(&L, &R);
    /* Write two separate raw batches covering 3 aligned 1-minute intervals (180 rows at 1 s) into KEY (9 days ago),
     * THEN enable the summary policy (D6 refuses raw writes below the horizon once enabled). */
    CHECK(rows(L.db, L.s[0], 0, 0, 120, 10.0f) == 0);
    CHECK(rows(L.db, L.s[0], 0, 120, 60, 130.0f) == 0);
    tsdb_summary_policy pol = {.summarize_after_ms = 3 * DAY_MS, .interval_ms = 60000};
    CHECK(eng_series_set_summary(L.db, L.s[0], &pol) == 0);
    CHECK(eng_summary_rewrite_leader(L.db, KEY) == 0);

    uint64_t cold_pos = L.x.cold_fno;
    uint64_t last = LAST;
    CHECK(cold_pos > 0);
    mk dm;
    CHECK(L.x.cold && mk_decode(L.x.cold, L.x.ncold, &dm) == 0 && dm.type == MK_COLD &&
          (dm.flags & MK_COLD_SUMMARY) != 0 && dm.u.cold.nobjs == 0 && dm.u.cold.nretired == 0 &&
          dm.u.cold.nfiles == 1);

    /* Leader has 1 part containing 3 GT_SUMMARY granules. */
    part *lp[8];
    size_t nl = parts_of(L.db, KEY, lp, 8, false);
    CHECK(nl == 1 && lp[0]->ng == 3 && gix_may_have_summary(lp[0]));
    uint64_t l_ihash = nl ? lp[0]->index_hash : 0;
    ec_ldigest l_dig = {0};
    CHECK(ec_logical_digest(L.db, lp, nl, KEY, CLK, &l_dig) == 0 && l_dig.rows == 180 && l_dig.series == 1);
    unref_all(lp, nl);
    lstop(&L);

    /* Replica replays log up to just before MK_COLD_SUMMARY, merges its own parts into a different filename, then
     * applies MK_COLD_SUMMARY. */
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, cold_pos - 1) == 0);
    CHECK(eng_optimize(R.db) == 0);
    CHECK(replica_apply(R.db, last) == 0);
    CHECK(!atomic_load(&R.db->diverged));
    part *rp[8];
    size_t nr = parts_of(R.db, KEY, rp, 8, false);
    CHECK(nr == 1 && rp[0]->ng == 3 && gix_may_have_summary(rp[0]) && rp[0]->index_hash == l_ihash);
    ec_ldigest r_dig = {0};
    CHECK(ec_logical_digest(R.db, rp, nr, KEY, CLK, &r_dig) == 0 && r_dig.rows == l_dig.rows &&
          r_dig.series == l_dig.series && r_dig.xxh64 == l_dig.xxh64);
    unref_all(rp, nr);
    rstop(&R);

    /* Reopen replica idempotently: summary part and digest unchanged. */
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(!atomic_load(&R.db->diverged));
    nr = parts_of(R.db, KEY, rp, 8, false);
    CHECK(nr == 1 && rp[0]->ng == 3 && rp[0]->index_hash == l_ihash);
    unref_all(rp, nr);
    rstop(&R);
    lclose(&L);

    /* Crash/power-loss tests for MK_COLD_SUMMARY apply (ECAPPLY_CRASH_MID_INTENT):
     *   mode 0 = roll-forward (intent stays on disk, recovery finishes R -> retired_, decide returns 1)
     *   mode 1 = rollback (Y renamed back to tmp_, intent removed, RSTATE stays doing, decide returns 0, re-apply) */
    for (int mode = 0; mode < 2; mode++) {
        lt L2;
        rt R2;
        rec_reset();
        if (!start(mode == 0 ? "cold_sum_rf" : "cold_sum_rb", &L2))
            return;
        make_replica(&L2, &R2);
        CHECK(rows(L2.db, L2.s[0], 0, 0, 120, 10.0f) == 0);
        CHECK(rows(L2.db, L2.s[0], 0, 120, 60, 130.0f) == 0);
        tsdb_summary_policy p2 = {.summarize_after_ms = 3 * DAY_MS, .interval_ms = 60000};
        CHECK(eng_series_set_summary(L2.db, L2.s[0], &p2) == 0);
        CHECK(eng_summary_rewrite_leader(L2.db, KEY) == 0);
        uint64_t cp2 = L2.x.cold_fno;
        uint64_t last2 = LAST;
        size_t cold_len = L2.x.ncold;
        uint8_t *cold_copy = L2.x.cold && cold_len ? malloc(cold_len) : NULL;
        CHECK(cold_copy != NULL);
        if (cold_copy)
            memcpy(cold_copy, L2.x.cold, cold_len);
        part *lp2[8];
        size_t nl2 = parts_of(L2.db, KEY, lp2, 8, false);
        CHECK(nl2 == 1 && lp2[0]->ng == 3 && gix_may_have_summary(lp2[0]));
        uint64_t ih2 = nl2 ? lp2[0]->index_hash : 0;
        ec_ldigest ld2 = {0};
        CHECK(ec_logical_digest(L2.db, lp2, nl2, KEY, CLK, &ld2) == 0);
        unref_all(lp2, nl2);
        lstop(&L2);

        if (ropen(&L2, &R2, 0) != 0) {
            CHECK(0);
            free(cold_copy);
            lclose(&L2);
            return;
        }
        CHECK(feed(&R2, cp2 - 1) == 0);
        rstop(&R2);
        fflush(NULL);
        pid_t pid = fork();
        if (pid == 0) {
            if (ropen(&L2, &R2, cp2 - 1) != 0)
                _exit(2);
            atomic_store(&ecapply_crash_hook, mid_exit);
            (void)replica_apply(R2.db, last2);
            _exit(5);
        }
        int st = child_status(pid);
        CHECK(st == 99);
        char rep[PATH_MAX + 8];
        snprintf(rep, sizeof rep, "%s/rep", L2.root);
        CHECK(count_names(rep, "txn_") == 1);
        if (mode == 1) {
            DIR *dd = opendir(rep);
            struct dirent *de;
            char in_path[PATH_MAX + 280] = "";
            while (dd && (de = readdir(dd)) != NULL)
                if (strncmp(de->d_name, "txn_", 4) == 0)
                    snprintf(in_path, sizeof in_path, "%s/%s", rep, de->d_name);
            if (dd)
                closedir(dd);
            FILE *inf = in_path[0] ? fopen(in_path, "r") : NULL;
            CHECK(inf != NULL);
            char line[512];
            int undone = 0;
            while (inf && fgets(line, sizeof line, inf)) {
                char k, a[200], b[200], p[PATH_MAX + 300], q[PATH_MAX + 300];
                if (sscanf(line, "%c %199s %199s", &k, a, b) == 3 && k == 'Y') {
                    snprintf(p, sizeof p, "%s/%s", rep, a);
                    snprintf(q, sizeof q, "%s/%s", rep, b);
                    CHECK(rename(q, p) == 0);
                    undone++;
                }
            }
            if (inf)
                fclose(inf);
            CHECK(undone >= 1);
            CHECK(in_path[0] && unlink(in_path) == 0);
        }
        if (ropen(&L2, &R2, cp2 - 1) != 0) {
            CHECK(0);
            free(cold_copy);
            lclose(&L2);
            return;
        }
        /* Check ecapply_cold_decide_summary directly on recovered state before replica_apply completes RSTATE. */
        mk dm2;
        CHECK(cold_copy && mk_decode(cold_copy, cold_len, &dm2) == 0);
        CHECK(ecapply_cold_decide_summary(R2.db, &dm2.u.cold) == (mode == 0 ? 1 : 0));
        free(cold_copy);
        CHECK(replica_apply(R2.db, last2) == 0);
        CHECK(!atomic_load(&R2.db->diverged));
        CHECK(count_names(rep, "txn_") == 0 && count_names(rep, "settled_") == 0 &&
              count_names(rep, "retired_") == 0);
        part *rp2[8];
        size_t nr2 = parts_of(R2.db, KEY, rp2, 8, false);
        CHECK(nr2 == 1 && rp2[0]->ng == 3 && gix_may_have_summary(rp2[0]) && rp2[0]->index_hash == ih2);
        ec_ldigest rd2 = {0};
        CHECK(ec_logical_digest(R2.db, rp2, nr2, KEY, CLK, &rd2) == 0 && rd2.rows == ld2.rows &&
              rd2.series == ld2.series && rd2.xxh64 == ld2.xxh64);
        unref_all(rp2, nr2);
        rstop(&R2);
        lclose(&L2);
    }
    printf("  cold_summary: leader MK_COLD_SUMMARY + replica merge-before-apply + crash roll-forward/rollback + exact "
           "GT_SUMMARY hash match\n");
}

/* D4: R10 re-encode with summaries: settled .ec part holding raw granules past sum_horizon gets picked by
 * ecpolicy_pick_reencode Trigger 3, re-encoded into a GT_SUMMARY .ec object (zero payload bytes), verified through
 * chunk stores, and replicated with MK_DIGEST matching replicas' retired raw copies. */
static void test_reencode_summary(void)
{
    lt L;
    rt R;
    rec_reset();
    if (!start("reencode_summary", &L))
        return;
    make_replica(&L, &R);
    /* Write 180 raw rows (3 aligned 1-min intervals) and settle into 1 .ec part BEFORE enabling summary policy. */
    CHECK(rows(L.db, L.s[0], 0, 0, 180, 5.0f) == 0);
    CHECK(eng_optimize(L.db) == 0);
    CHECK(settle_key(L.db, KEY) == 0);
    settled_checked(&L);
    part *ec[8];
    size_t ne = parts_of(L.db, KEY, ec, 8, true);
    CHECK(ne == 1 && !gix_may_have_summary(ec[0]));
    unref_all(ec, ne);

    /* Enable summary policy (KEY ended 9 days ago, so all 3 intervals are past 3d horizon). */
    tsdb_summary_policy pol = {.summarize_after_ms = 3 * DAY_MS, .interval_ms = 60000};
    CHECK(eng_series_set_summary(L.db, L.s[0], &pol) == 0);

    /* Verify ecpolicy_pick_reencode Trigger 3 selects the single .ec part! */
    int64_t pk = 0;
    part *picked[8];
    size_t np = ecpolicy_pick_reencode(L.db, CLK, &pk, picked, 8);
    CHECK(np == 1 && pk == KEY && part_is_ec(picked[0]));
    if (np == 0) {
        unref_all(picked, np);
        lstop(&L);
        lclose(&L);
        return;
    }

    size_t reenc = 0;
    int rc = eng_reencode(L.db, pk, picked, np, &reenc);
    unref_all(picked, np);
    CHECK(rc == 0 && reenc == 1);

    uint64_t cold_pos = L.x.cold_fno;
    uint64_t last = LAST;
    CHECK(cold_pos > 0 && last > cold_pos); /* MK_DIGEST appended after MK_COLD */

    ne = parts_of(L.db, KEY, ec, 8, true);
    CHECK(ne == 1 && ec[0]->ng == 3 && gix_may_have_summary(ec[0]));
    ec_ldigest l_dig = {0};
    CHECK(ec_logical_digest(L.db, ec, ne, KEY, CLK, &l_dig) == 0 && l_dig.rows == 180 && l_dig.series == 1);
    unref_all(ec, ne);

    /* Replica replays log (settle + summary policy + re-encode MK_COLD + MK_DIGEST) with zero divergence! */
    lstop(&L);
    if (ropen(&L, &R, 0) != 0) {
        CHECK(0);
        lclose(&L);
        return;
    }
    CHECK(feed(&R, last) == 0);
    CHECK(!atomic_load(&R.db->diverged));
    ne = parts_of(R.db, KEY, ec, 8, true);
    CHECK(ne == 1 && ec[0]->ng == 3 && gix_may_have_summary(ec[0]));
    ec_ldigest r_dig = {0};
    CHECK(ec_logical_digest(R.db, ec, ne, KEY, CLK, &r_dig) == 0 && r_dig.rows == l_dig.rows &&
          r_dig.series == l_dig.series && r_dig.xxh64 == l_dig.xxh64);
    unref_all(ec, ne);
    rstop(&R);
    lclose(&L);

    /* Subset-window regression: a settled .ec part plus a young .part sharing the same aligned 1-min interval must
     * NOT be summarized on a subset (Trigger 3 returns 0; explicit eng_reencode on the .ec alone keeps raw rows). */
    {
        lt L2;
        rec_reset();
        if (!start("reenc_sum_subset", &L2))
            return;
        CHECK(rows(L2.db, L2.s[0], 0, 0, 30, 1.0f) == 0);
        CHECK(eng_optimize(L2.db) == 0);
        CHECK(settle_key(L2.db, KEY) == 0);
        settled_checked(&L2);
        CHECK(rows(L2.db, L2.s[0], 0, 30, 30, 31.0f) == 0);
        CHECK(eng_flush(L2.db) == 0); /* materialize the young .part outside the .ec part */
        tsdb_summary_policy p2 = {.summarize_after_ms = 3 * DAY_MS, .interval_ms = 60000};
        CHECK(eng_series_set_summary(L2.db, L2.s[0], &p2) == 0);

        int64_t pk2 = 0;
        part *pick2[8];
        size_t np2 = ecpolicy_pick_reencode(L2.db, CLK, &pk2, pick2, 8);
        /* Trigger 3 may never pick a subset (np2 == 1); either 0 or the whole key (np2 == 2). */
        CHECK(np2 == 0 || np2 == 2);
        unref_all(pick2, np2);

        part *ec_only[4];
        size_t ne_only = parts_of(L2.db, KEY, ec_only, 4, true);
        CHECK(ne_only == 1);
        size_t reenc2 = 0;
        CHECK(eng_reencode(L2.db, KEY, ec_only, ne_only, &reenc2) == 0 && reenc2 == 1);
        unref_all(ec_only, ne_only);

        part *allp[8];
        size_t nec2 = parts_of(L2.db, KEY, allp, 4, true);
        size_t ny2 = parts_of(L2.db, KEY, allp + nec2, 4, false);
        size_t nall = nec2 + ny2;
        CHECK(nec2 == 1 && ny2 == 1);
        for (size_t i = 0; i < nec2; i++)
            CHECK(!gix_may_have_summary(allp[i]));
        ec_ldigest d_all = {0};
        CHECK(ec_logical_digest(L2.db, allp, nall, KEY, CLK, &d_all) == 0 && d_all.rows == 60 && d_all.series == 1);
        unref_all(allp, nall);
        lstop(&L2);
        lclose(&L2);
    }
    printf("  reencode_summary: Trigger 3 picked single .ec -> GT_SUMMARY .ec + MK_DIGEST + replica match (subset "
           "preserved raw)\n");
}

int main(int argc, char **argv)
{
    const char *only = NULL, *power_root = NULL, *lpower_root = NULL, *recover_root = NULL, *dpower_root = NULL;
    uint64_t p_last = 0, p_cpos = 0;
    snprintf(S, sizeof S, "/tmp");
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            mutant = argv[++i];
        else if (!strcmp(argv[i], "--case") && i + 1 < argc)
            only = argv[++i];
        else if (!strcmp(argv[i], "--power-child") && i + 3 < argc)
            power_root = argv[++i], p_last = strtoull(argv[++i], NULL, 10), p_cpos = strtoull(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--recover-child") && i + 3 < argc)
            recover_root = argv[++i], p_last = strtoull(argv[++i], NULL, 10), p_cpos = strtoull(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--digest-power-child") && i + 3 < argc)
            dpower_root = argv[++i], p_last = strtoull(argv[++i], NULL, 10), p_cpos = strtoull(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--leader-power-child") && i + 1 < argc)
            lpower_root = argv[++i];
        else
            snprintf(S, sizeof S, "%s", argv[i]);
    }
    if (strcmp(mutant, "none")) {
        int m = ecapply_mutant_parse(mutant), dm = m < 0 ? ecdigest_mutant_parse(mutant) : -1;
        if (dm > 0) { /* r8j's: digestskip (a replica's compare skipped) */
            ecdigest_mutant = dm;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "oldsettled")) { /* older settled_ files stay (src/ecswap.c) */
            eng_test_mutant = MUT_SWAP_OLDSETTLED;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "applyshared")) { /* src/replica.c: an apply takes a file another marker needs */
            eng_test_mutant = MUT_REPLICA_APPLY_SHARED;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "openshared")) { /* and so does the open that puts an applied marker's files away */
            eng_test_mutant = MUT_REPLICA_OPEN_SHARED;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "dropshared")) { /* and the leader, when the first marker's segment goes */
            eng_test_mutant = MUT_LEADER_DROP_SHARED;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "droppending")) { /* a drop does not see the COLD under way */
            eng_test_mutant = MUT_LEADER_DROP_PENDING;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "pendlate")) { /* a COLD's links stay pending after its marker is noted */
            eng_test_mutant = MUT_LEADER_PEND_LATE;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "relink")) { /* a COLD removes a link that is there and makes it again */
            eng_test_mutant = MUT_LEADER_RELINK;
            m = 0;
        }
        if (m < 0 && !strcmp(mutant, "keepnoclock")) {
            eckeep_mutant = ECKEEP_MUT_KEEPNOCLOCK;
            m = 0;
        }
        if (m < 0) {
            fprintf(stderr, "test_ecapply: unknown mutant %s\n", mutant);
            return 2;
        }
        ecapply_mutant = m;
        open_mutant = eng_test_mutant;
    }
    signal(SIGALRM, alarm_exit);
    alarm(240);
    /* Every case drives eng_settle / eng_reencode manually and quiesces workers on each tier_open; these globals
     * are belt-and-suspenders against background re-encode or poll ticks. */
    atomic_store(&settle_reencode_pause, true);
    atomic_store(&settle_poll_ms, 3600 * 1000);
    ecunsettle_env_init();
    meta_cluster_open_allow(true);
    WRAP = coldops_dir;
    WRAP.all_up = w_all_up;
    WRAP.stripe_version = w_sv;
    atomic_store(&eccold_test_hook, step_hook);
    leader_test_marker_hook = eccold_after_append;
    if (power_root)
        return power_child(power_root, p_last, p_cpos);
    if (lpower_root)
        return leader_power_child(lpower_root);
    if (dpower_root)
        return digest_power_child(dpower_root, p_last, p_cpos);
    if (recover_root)
        return recover_child(recover_root, p_cpos);
    char self[PATH_MAX];
    ssize_t sl = readlink("/proc/self/exe", self, sizeof self - 1);
    self[sl > 0 ? sl : 0] = '\0';
    char *slash = strrchr(self, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - self) : 1, slash ? self : ".");
    printf("test_ecapply%s%s\n", strcmp(mutant, "none") ? ": mutant " : "", strcmp(mutant, "none") ? mutant : "");
    if (strcmp(mutant, "none") && access(SHIM, R_OK) != 0) { /* a skipped power case would let a planted bug pass */
        fprintf(stderr, "test_ecapply: a mutant run needs %s (make %s)\n", SHIM, SHIM);
        return 2;
    }
    struct {
        const char *name;
        void (*fn)(void);
    } cases[] = {{"apply", test_apply}, {"above", test_above}, {"dropped", test_dropped}, {"merging", test_merging},
                 {"multi", test_multi}, {"twice", test_twice}, {"sharedy", test_sharedy},
                 {"tamper", test_tamper}, {"leader", test_leader},
                 {"badft", test_badft}, {"leaderpower", test_leaderpower}, {"power", test_power},
                 {"recover", test_recover}, {"recpower", test_recpower}, {"digest", test_digest},
                 {"jobsweep", test_jobsweep},
                 {"digestpower", test_digestpower}, {"degraded", test_degraded}, {"unsettle", test_unsettle},
                 {"reencode", test_reencode}, {"cold_summary", test_cold_summary},
                 {"reencode_summary", test_reencode_summary}};
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++)
        if (!only || !strcmp(only, cases[i].name))
            cases[i].fn();
    rec_reset();
    if (failures) {
        fprintf(stderr, "test_ecapply: %d failures\n", failures);
        return 1;
    }
    printf("test_ecapply: ok\n");
    return 0;
}
#endif
