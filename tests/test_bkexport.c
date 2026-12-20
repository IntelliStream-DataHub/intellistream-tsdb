/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for v0.11.0 P2 offline cluster backup export (`tsdb cluster backup export`, tools/bkexport.[ch]).
 *
 * Cases:
 *   multivol_roundtrip  2-volume backup (vol 0 "metrics" + vol 1 "logs") with young parts, settled .ec parts
 *                       (#ifdef TSDB_EC), deletes, range replace, retention, state names, nulls, all 5 types,
 *                       unflushed WAL tail, and valid meta.snap; writes more rows & deletes AFTER the backup;
 *                       exports -> imports into fresh embedded DB via dump_import_main -> compares EVERY
 *                       series row-for-row & bit-for-bit against exact state at P; also tests --volumes
 *                       filtering and zero leftover scratch directories.
 *   wal_past_p          valid backup whose WAL segment contains records past P: proves bkexport truncates
 *                       strictly at P (post-P WAL records NEVER exported) and kills mutant `bkexppastp`.
 *   big_part / big_wal  a data file (one part of about 80 MB) and an unflushed WAL segment above 64 MiB go through
 *                       cut, copy, verify, export and import (only metadata read whole into memory is capped).
 *   version_mismatch    refuses meta.snap version mismatch and volume META / MANIFEST format version mismatch,
 *                       naming BOTH versions on stderr and writing no output file.
 *   refusals            refuses corrupt backup, incomplete backup (auto-picks newest complete when --id omitted),
 *                       and multi-cluster target without --cluster-uuid.
 *   cli_e2e             end-to-end `build/tsdb cluster backup export ... -o ...` and `-o -` pipe to `tsdb import`,
 *                       verifying imported data and zero leftover scratch dirs.
 *
 * --mutant NAME plants `bkexppastp`; must fail this test.
 */
#define _GNU_SOURCE
#include "bkexport.h"
#include "dump.h"

#include "bkcut.h"
#include "bkstore.h"
#include "internal.h"
#include "meta.h"
#include "tsdb.h"

#ifdef TSDB_EC
#include "chunk.h"
#include "ecgc.h"
#include "eckeep.h"
#include "ecpart.h"
#include "ecswap.h"
#include "settle.h"
#include "tier.h"
#endif

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <inttypes.h>
#include <limits.h>
#include <math.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static char S[512];
static char CLI_PATH[PATH_MAX + 16];
static int fails;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #c);                                            \
            fails++;                                                                                                   \
        }                                                                                                              \
    } while (0)

#define DAY_MS 86400000LL
static const int64_t T0 = 1700000000000LL;

static const uint8_t UUID_A[16] = {0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87,
                                   0x98, 0xa9, 0xba, 0xcb, 0xdc, 0xed, 0xfe, 0x0f};
static const uint8_t UUID_B[16] = {0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01, 0x12,
                                   0x23, 0x34, 0x45, 0x56, 0x67, 0x78, 0x89, 0x9a};

static void sh(const char *fmt, ...)
{
    char cmd[PATH_MAX * 4];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    if (system(cmd) != 0) {
        fprintf(stderr, "command failed: %s\n", cmd);
        exit(2);
    }
}

static bool path_exists(const char *p)
{
    struct stat st;
    return lstat(p, &st) == 0;
}

static size_t count_scratch_leftovers(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return 0;
    size_t n = 0;
    struct dirent *e;
    while ((e = readdir(d)))
        if (strncmp(e->d_name, "tsdb-bkexport.", 14) == 0)
            n++;
    closedir(d);
    return n;
}

static void opts_of(tsdb_options *o)
{
    tsdb_options_init(o);
    o->fsync = 1;
    o->merge_threads = 0;
    o->wal_sync_ms = 0;
    o->stats = -1;
}

/* Rewrites META's volume= and optional requires= lines on a freshly created volume dir (before reopen). */
static void patch_vol_meta_id(const char *vdir, int64_t vol_num, const char *extra_req)
{
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/META", vdir);
    FILE *f = fopen(p, "rb");
    CHECK(f != NULL);
    if (!f)
        return;
    char buf[1024];
    size_t n = fread(buf, 1, sizeof buf - 1, f);
    fclose(f);
    buf[n] = '\0';

    char out[1024];
    size_t o = 0;
    bool has_vol = false, has_req = false;
    for (char *l = buf; *l;) {
        char *nl = strchr(l, '\n');
        size_t ll = nl ? (size_t)(nl - l) : strlen(l);
        if (strncmp(l, "volume=", 7) == 0) {
            o += (size_t)snprintf(out + o, sizeof out - o, "volume=%" PRId64 "\n", vol_num);
            has_vol = true;
        } else if (extra_req && extra_req[0] && strncmp(l, "requires=", 9) == 0) {
            o += (size_t)snprintf(out + o, sizeof out - o, "%.*s,%s\n", (int)ll, l, extra_req);
            has_req = true;
        } else {
            memcpy(out + o, l, ll);
            o += ll;
            out[o++] = '\n';
        }
        l += ll + (nl ? 1 : 0);
    }
    if (!has_vol)
        o += (size_t)snprintf(out + o, sizeof out - o, "volume=%" PRId64 "\n", vol_num);
    if (extra_req && extra_req[0] && !has_req)
        o += (size_t)snprintf(out + o, sizeof out - o, "requires=%s\n", extra_req);

    f = fopen(p, "wb");
    CHECK(f != NULL && fwrite(out, 1, o, f) == o);
    if (f)
        fclose(f);
}

/* Builds an encoded meta.snap naming volumes[0..nvols-1]. Caller frees *out. */
static void make_meta_snap(const uint8_t uuid[16], const uint32_t *vnums, const char *const *vnames, size_t nvols,
                           uint8_t **out, size_t *len_out)
{
    struct meta_state m;
    meta_init(&m);

    struct meta_settings s;
    meta_settings_default(&s);
    s.replication = 1;
    s.min_isr = 1;

    struct meta_member mb;
    memset(&mb, 0, sizeof mb);
    mb.id = 1;
    mb.state = META_UP;
    mb.incarnation = 1;
    snprintf(mb.addr, sizeof mb.addr, "127.0.0.1:4200");
    snprintf(mb.peer, sizeof mb.peer, "127.0.0.1:4201");
    mb.flags = META_MF_ALL;

    struct meta_entry e;
    meta_entry_init(&e);
    meta_op_init(&e, uuid, &s, &mb, META_MODE_REPLICATED, META_LEVEL);
    for (size_t i = 0; i < nvols; i++) {
        struct meta_volume_add a;
        memset(&a, 0, sizeof a);
        a.number = vnums[i];
        snprintf(a.name, sizeof a.name, "%s", vnames[i]);
        a.uuid[0] = (uint8_t)(vnums[i] + 1);
        a.uuid[15] = 0x55;
        a.kind = META_VOL_REPLICATED;
        a.min_isr = 1;
        a.n = 1;
        a.nodes[0] = 1;
        a.rid[0] = 100 + vnums[i];
        a.redundancy = META_RED_REPLICAS;
        meta_op_volume_add(&e, &a);
    }
    meta_entry_finish(&e);

    int res[16];
    int rc = meta_apply(&m, 1, 1, e.buf, e.len, res, 16);
    CHECK(rc == META_OK);
    for (uint32_t i = 0; i < e.nops; i++)
        CHECK(res[i] == META_OK);
    meta_entry_free(&e);

    CHECK(meta_snapshot_encode(&m, out, len_out) == 0);
    meta_free(&m);
}

/* ------------------------------------------------------------------ row-by-row ground truth capture & comparison */

typedef struct gt_row {
    int64_t ts;
    bool valid;
    uint64_t bits; /* raw value bits (float32/state in low 32 bits, bool in low 8 bits) */
    char state_name[64];
} gt_row;

typedef struct gt_series {
    char name[128];
    char vol[128];
    tsdb_type type;
    int64_t retention;
    gt_row *rows;    /* NULL when the set was captured with gt_digest */
    size_t n, cap;
    uint64_t digest; /* with gt_digest: every row folded in, in order */
} gt_series;

/* Keep a digest of the rows instead of the rows (the cases of many million rows: a gt_row is 88 bytes, so two sets of 16
 * million of them took 3 GB). No states: their codes differ between databases. */
static bool gt_digest;

static void gt_fold(gt_series *gs, int64_t ts, bool valid, uint64_t bits)
{
    uint64_t w[3] = {(uint64_t)ts, valid, valid ? bits : 0};
    gs->digest = xxh64(w, sizeof w, gs->digest);
    gs->n++;
}

typedef struct gt_set {
    gt_series *s;
    size_t n, cap;
} gt_set;

static void gt_free(gt_set *g)
{
    for (size_t i = 0; i < g->n; i++)
        free(g->s[i].rows);
    free(g->s);
    memset(g, 0, sizeof *g);
}

static unsigned type_width_of(tsdb_type t)
{
    static const unsigned w[] = {4, 8, 8, 1, 4};
    return w[t];
}

struct gt_cb_ctx {
    eng *edb;
    tsdb *tdb;
    tsdb_sid sid;
    uint32_t local_id;
    gt_series *gs;
};

static int gt_rows_cb(void *arg, const int64_t *ts, const tsdb_values *v, size_t n)
{
    struct gt_cb_ctx *c = arg;
    gt_series *gs = c->gs;
    unsigned w = type_width_of(gs->type);
    if (gt_digest) {
        CHECK(gs->type != TSDB_STATE);
        for (size_t i = 0; i < n; i++) {
            uint64_t bits = 0;
            memcpy(&bits, (const uint8_t *)v->values + i * w, w);
            gt_fold(gs, ts[i], !v->valid || ((v->valid[i >> 3] >> (i & 7)) & 1), bits);
        }
        return 0;
    }
    if (gs->n + n > gs->cap) {
        size_t nc = gs->cap ? gs->cap * 2 : 128;
        while (nc < gs->n + n)
            nc *= 2;
        gt_row *p = realloc(gs->rows, nc * sizeof *p);
        if (!p)
            return TSDB_ERR_NOMEM;
        gs->rows = p;
        gs->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        gt_row *r = &gs->rows[gs->n++];
        memset(r, 0, sizeof *r);
        r->ts = ts[i];
        r->valid = !v->valid || ((v->valid[i >> 3] >> (i & 7)) & 1);
        if (r->valid) {
            memcpy(&r->bits, (const uint8_t *)v->values + i * w, w);
            if (gs->type == TSDB_STATE) {
                uint32_t code = (uint32_t)r->bits;
                const char *sn = c->tdb ? tsdb_state_name(c->tdb, c->sid, code) : eng_state_name(c->edb, code);
                CHECK(sn != NULL);
                if (sn)
                    snprintf(r->state_name, sizeof r->state_name, "%s", sn);
            }
        }
    }
    return 0;
}

static int gt_eng_slot_cb(void *arg, const int64_t *ts, const void *v, size_t n)
{
    struct gt_cb_ctx *c = arg;
    gt_series *gs = c->gs;
    size_t sw = type_width(gs->type);
    uint64_t nullv = type_null(gs->type);
    if (gt_digest) {
        CHECK(gs->type != TSDB_STATE);
        for (size_t i = 0; i < n; i++) {
            uint64_t slot = slot_get(v, sw, i);
            gt_fold(gs, ts[i], slot != nullv, gs->type == TSDB_BOOL ? (slot & 0xffu) : slot);
        }
        return 0;
    }
    if (gs->n + n > gs->cap) {
        size_t nc = gs->cap ? gs->cap * 2 : 128;
        while (nc < gs->n + n)
            nc *= 2;
        gt_row *p = realloc(gs->rows, nc * sizeof *p);
        if (!p)
            return TSDB_ERR_NOMEM;
        gs->rows = p;
        gs->cap = nc;
    }
    for (size_t i = 0; i < n; i++) {
        gt_row *r = &gs->rows[gs->n++];
        memset(r, 0, sizeof *r);
        r->ts = ts[i];
        uint64_t slot = slot_get(v, sw, i);
        r->valid = (slot != nullv);
        if (r->valid) {
            r->bits = gs->type == TSDB_BOOL ? (slot & 0xffu) : slot;
            if (gs->type == TSDB_STATE) {
                uint32_t code = (uint32_t)slot;
                const char *sn = eng_state_name(c->edb, code);
                CHECK(sn != NULL);
                if (sn)
                    snprintf(r->state_name, sizeof r->state_name, "%s", sn);
            }
        }
    }
    return 0;
}

static void gt_capture_eng(gt_set *g, eng *db, const char *vol_name)
{
    uint32_t cnt = eng_series_count(db);
    for (uint32_t id = 0; id < cnt; id++) {
        const char *name = eng_series_name(db, id);
        CHECK(name != NULL);
        if (!name)
            continue;
        if (g->n == g->cap) {
            size_t nc = g->cap ? g->cap * 2 : 16;
            g->s = realloc(g->s, nc * sizeof *g->s);
            CHECK(g->s != NULL);
            g->cap = nc;
        }
        gt_series *gs = &g->s[g->n++];
        memset(gs, 0, sizeof *gs);
        snprintf(gs->name, sizeof gs->name, "%s", name);
        snprintf(gs->vol, sizeof gs->vol, "%s", vol_name);
        int t = eng_series_type(db, id);
        CHECK(t >= 0);
        gs->type = (tsdb_type)t;
        gs->retention = eng_retention(db, id);
        struct gt_cb_ctx ctx = {.edb = db, .local_id = id, .gs = gs};
        CHECK(eng_query_raw_ex(db, id, TSDB_TS_MIN, TSDB_TS_MAX, false, 0, gt_eng_slot_cb, &ctx) == 0);
    }
}

static int gt_capture_tsdb_cb(void *arg, tsdb_sid id)
{
    struct {
        tsdb *db;
        gt_set *g;
        const char *root;
    } *c = arg;
    const char *name = tsdb_series_name(c->db, id);
    const char *path = tsdb_series_path(c->db, id);
    CHECK(name != NULL);
    if (!name)
        return 0;
    gt_set *g = c->g;
    if (g->n == g->cap) {
        size_t nc = g->cap ? g->cap * 2 : 16;
        g->s = realloc(g->s, nc * sizeof *g->s);
        CHECK(g->s != NULL);
        g->cap = nc;
    }
    gt_series *gs = &g->s[g->n++];
    memset(gs, 0, sizeof *gs);
    snprintf(gs->name, sizeof gs->name, "%s", name);
    if (path && c->root && strcmp(path, c->root) != 0)
        snprintf(gs->vol, sizeof gs->vol, "%s", path);
    CHECK(tsdb_series_type(c->db, id, &gs->type) == 0);
    CHECK(tsdb_get_retention(c->db, id, &gs->retention) == 0);
    struct gt_cb_ctx ctx = {.tdb = c->db, .sid = id, .gs = gs};
    CHECK(tsdb_query_values(c->db, id, TSDB_TS_MIN, TSDB_TS_MAX, NULL, gt_rows_cb, &ctx) == 0);
    return 0;
}

static void gt_capture_tsdb(gt_set *g, tsdb *db)
{
    struct {
        tsdb *db;
        gt_set *g;
        const char *root;
    } ctx = {.db = db, .g = g, .root = tsdb_volume_path(db, 0)};
    tsdb_series_foreach(db, gt_capture_tsdb_cb, &ctx);
}

static const gt_series *gt_find(const gt_set *g, const char *name)
{
    for (size_t i = 0; i < g->n; i++)
        if (strcmp(g->s[i].name, name) == 0)
            return &g->s[i];
    return NULL;
}

/* Compares `got` against `want` series-by-series and row-by-row.
 * If `check_vol_suffix` is true, checks that `got->vol` ends with `/<want->vol>` (or matches mapped dir). */
static void gt_compare(const gt_set *want, const gt_set *got, bool check_vol_suffix)
{
    CHECK(got->n == want->n);
    for (size_t i = 0; i < want->n; i++) {
        const gt_series *w = &want->s[i];
        const gt_series *g = gt_find(got, w->name);
        CHECK(g != NULL);
        if (!g)
            continue;
        CHECK(g->type == w->type);
        CHECK(g->retention == w->retention);
        if (check_vol_suffix && w->vol[0]) {
            char suffix[160];
            snprintf(suffix, sizeof suffix, "/%s", w->vol);
            size_t gl = strlen(g->vol), sl = strlen(suffix);
            CHECK(gl >= sl && strcmp(g->vol + gl - sl, suffix) == 0);
        }
        if (g->n != w->n) {
            fprintf(stderr, "series %s: row count mismatch: want=%zu got=%zu\n", w->name, w->n, g->n);
            fails++;
            continue;
        }
        if (gt_digest) {
            if (g->digest != w->digest) {
                fprintf(stderr, "series %s: the digest of its %zu rows differs\n", w->name, w->n);
                fails++;
            }
            continue;
        }
        for (size_t r = 0; r < w->n; r++) {
            const gt_row *wr = &w->rows[r], *gr = &g->rows[r];
            if (gr->ts != wr->ts || gr->valid != wr->valid) {
                fprintf(stderr, "series %s row %zu: ts/valid mismatch (want %" PRId64 "/%d, got %" PRId64 "/%d)\n",
                        w->name, r, wr->ts, wr->valid, gr->ts, gr->valid);
                fails++;
                break;
            }
            if (wr->valid) {
                if (w->type == TSDB_STATE) {
                    if (strcmp(gr->state_name, wr->state_name) != 0) {
                        fprintf(stderr, "series %s row %zu: state mismatch (want %s, got %s)\n", w->name, r,
                                wr->state_name, gr->state_name);
                        fails++;
                        break;
                    }
                } else if (gr->bits != wr->bits) {
                    fprintf(stderr, "series %s row %zu: bits mismatch (want %016" PRIx64 ", got %016" PRIx64 ")\n",
                            w->name, r, wr->bits, gr->bits);
                    fails++;
                    break;
                }
            }
        }
    }
}

/* ------------------------------------------------------------------ EC settlement helper (#ifdef TSDB_EC) */

#ifdef TSDB_EC
#define EC_K 2u
#define EC_M 1u
#define EC_N (EC_K + EC_M)

typedef struct ec_env {
    char root[1024];
    char stores[EC_N][1200];
    uint8_t store_ids[EC_N][16];
    tier *t;
} ec_env;

static void ec_env_init(ec_env *E, const char *tag)
{
    memset(E, 0, sizeof *E);
    snprintf(E->root, sizeof E->root, "%s/%s_ec", S, tag);
    sh("rm -rf '%s' && mkdir -p '%s'", E->root, E->root);
    for (unsigned i = 0; i < EC_N; i++) {
        snprintf(E->stores[i], sizeof E->stores[i], "%s/s%u", E->root, i);
        CHECK(mkdir(E->stores[i], 0755) == 0);
        CHECK(chunk_store_init(E->stores[i], NULL, E->store_ids[i]) == 0);
    }
}

static int ec_open_vol(ec_env *E, const char *vdir, eng **dbp)
{
    char spec[4 * PATH_MAX];
    snprintf(spec, sizeof spec, "k=%u,m=%u,cache_mb=16,dirs=%s:%s:%s,grace_s=%lld", EC_K, EC_M, E->stores[0],
             E->stores[1], E->stores[2], 30LL * 86400);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    atomic_store(&ecgc_test_manual, true);
    int rc = tier_open(vdir, NULL, &E->t);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    if (rc)
        return rc;
    ecsettle_tier_quiesce(E->t);
    atomic_store(&eckeep_test_pause, true);

    tsdb_options o;
    opts_of(&o);
    tier_want(E->t, 0);
    rc = eng_open(vdir, &o, dbp);
    tier_want(NULL, 0);
    if (rc) {
        tier_put(E->t);
        E->t = NULL;
    }
    return rc;
}

static int ec_settle_one(eng *db, tier *t)
{
    part *p = NULL;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++) {
        if (!atomic_load(&db->parts[i]->ec)) {
            p = db->parts[i];
            part_ref(p);
            break;
        }
    }
    pthread_mutex_unlock(&db->lock);
    if (!p)
        return TSDB_ERR_NOTFOUND;

    chunk_geom g;
    CHECK(chunk_geom_derive(&g, EC_K, EC_M, p->map_len) == 0);
    ec_record r;
    memset(&r, 0, sizeof r);
    r.version = EC_RECORD_VERSION;
    r.class_check = EC_CLS_PASSED;
    chunk_random(r.oid, sizeof r.oid);
    r.key = p->partition;
    r.min_block = p->min_block;
    r.max_block = p->max_block;
    r.level = p->level;
    r.k = (uint16_t)g.k;
    r.m = (uint16_t)g.m;
    r.cell_bytes = g.cell;
    r.object_len = p->map_len;
    r.object_xxh64 = xxh64(p->map, p->map_len, 0);
    r.writer_epoch = 1;
    r.settle_ms = eng_now_ms(db);
    snprintf(r.source, sizeof r.source, "%s", p->name);
    r.nsums = chunk_sums_total(&g);
    r.sums = malloc(r.nsums * sizeof *r.sums);
    CHECK(r.sums != NULL);
    CHECK(chunk_be_see_epoch(tier_backend(t), db->tier_vol, 1) == 0);
    CHECK(chunk_be_put_object(tier_backend(t), db->tier_vol, tier_vuuid(db), r.oid, &g, 1, p->map, ~0u, r.sums) == 0);

    char tmp[96], ecname[96];
    CHECK(ec_index_write(db, p, &r, tmp) == 0);
    snprintf(ecname, sizeof ecname, "%.*s.ec", (int)(strlen(p->name) - 5), p->name);
    part *ecp = NULL;
    CHECK(part_open_ec(db, tmp, ecname, &ecp) == 0 && ecp != NULL);
    int rc = TSDB_ERR_IO;
    if (ecp) {
        CHECK(part_set_pending(ecp, tmp) == 0);
        part *srcs[1] = {p};
        part *outs[1] = {ecp};
        rc = ec_swap_commit(db, srcs, outs, 1);
        part_unref(ecp);
    }
    part_unref(p);
    free(r.sums);
    return rc;
}

struct ec_dec_ctx {
    chunk_backend *be;
    uint32_t vol;
    uint8_t vuuid[16];
};

static int ec_decode_cb(void *ctx, const char *cut_dir, const struct bk_cut_file *ec_file, const struct ec_record *rec,
                        int out_fd)
{
    (void)cut_dir;
    (void)ec_file;
    struct ec_dec_ctx *d = ctx;
    chunk_geom g;
    if (chunk_geom_derive(&g, rec->k, rec->m, rec->object_len) != 0)
        return TSDB_ERR_CORRUPT;
    chunk_obj *co = NULL;
    int rc = chunk_obj_open_pos(d->be, d->vol, d->vuuid, rec->oid, &g, rec->sums, rec->positions, &co);
    if (rc)
        return rc;
    chunk_source src;
    rc = chunk_obj_source(co, &src);
    if (rc) {
        chunk_obj_close(co);
        return rc;
    }
    uint8_t *buf = malloc(rec->object_len);
    if (!buf) {
        chunk_obj_close(co);
        return TSDB_ERR_NOMEM;
    }
    chunk_report crep;
    memset(&crep, 0, sizeof crep);
    rc = chunk_read_range(&src, &g, rec->sums, 0, rec->object_len, buf, 0, &crep);
    if (rc == 0) {
        size_t off = 0;
        while (off < rec->object_len) {
            ssize_t w = write(out_fd, buf + off, rec->object_len - off);
            if (w < 0 && errno == EINTR)
                continue;
            if (w <= 0) {
                rc = TSDB_ERR_IO;
                break;
            }
            off += (size_t)w;
        }
    }
    free(buf);
    chunk_obj_close(co);
    return rc;
}
#endif

/* ------------------------------------------------------------------ data insertion helpers */

static uint64_t splitmix64(uint64_t *x)
{
    uint64_t z = (*x += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

static int put_f64_noisy(eng *db, uint32_t sid, int64_t t0, int64_t step, size_t n, uint64_t seed)
{
    int64_t *ts = malloc(n * sizeof *ts);
    uint64_t *vs = malloc(n * sizeof *vs);
    if (!ts || !vs) {
        free(ts);
        free(vs);
        return TSDB_ERR_NOMEM;
    }
    uint64_t st = seed;
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * step;
        if (i % 19 == 0) {
            vs[i] = NULL_F64; /* null */
        } else if (i == 1) {
            double nz = -0.0;
            memcpy(&vs[i], &nz, 8); /* bit-exact negative zero */
        } else {
            uint64_t r = splitmix64(&st);
            double d = (double)(r >> 11) * (1.0 / 9007199254740992.0) * 1e6 - 5e5;
            memcpy(&vs[i], &d, 8);
        }
    }
    int rc = eng_insert_series(db, TSDB_FLOAT64, sid, ts, vs, n);
    free(ts);
    free(vs);
    return rc;
}

static int put_f32_sample(eng *db, uint32_t sid, int64_t t0, size_t n, float base)
{
    int64_t ts[64];
    uint32_t vs[64];
    CHECK(n <= 64);
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * 1000;
        if (i % 7 == 3) {
            vs[i] = NULL_F32;
        } else if (i == 0) {
            float nz = -0.0f;
            memcpy(&vs[i], &nz, 4);
        } else {
            float f = base + (float)i * 0.25f;
            memcpy(&vs[i], &f, 4);
        }
    }
    return eng_insert_series(db, TSDB_FLOAT32, sid, ts, vs, n);
}

static int put_i64_sample(eng *db, uint32_t sid, int64_t t0, size_t n, int64_t base)
{
    int64_t ts[64], vs[64];
    CHECK(n <= 64);
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * 1000;
        if (i % 5 == 2)
            vs[i] = NULL_I64;
        else if (i == 0)
            vs[i] = INT64_MAX;
        else if (i == 1)
            vs[i] = INT64_MIN + 1;
        else
            vs[i] = base + (int64_t)i * 17;
    }
    return eng_insert_series(db, TSDB_INT64, sid, ts, vs, n);
}

static int put_bool_sample(eng *db, uint32_t sid, int64_t t0, size_t n)
{
    int64_t ts[64];
    uint32_t vs[64];
    CHECK(n <= 64);
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * 1000;
        if (i % 6 == 4)
            vs[i] = NULL_BOOL;
        else
            vs[i] = (uint32_t)(i & 1);
    }
    return eng_insert_series(db, TSDB_BOOL, sid, ts, vs, n);
}

static int put_state_sample(eng *db, uint32_t sid, int64_t t0, size_t n, const uint32_t codes[3])
{
    int64_t ts[64];
    uint32_t vs[64];
    CHECK(n <= 64);
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * 1000;
        if (i % 5 == 1)
            vs[i] = NULL_STATE;
        else
            vs[i] = codes[i % 3];
    }
    return eng_insert_series(db, TSDB_STATE, sid, ts, vs, n);
}

/* Runs `fn(arg)` while capturing stderr into `errbuf[0..cap)`. Returns `fn`'s return code. */
static int capture_stderr(int (*fn)(void *), void *arg, char *errbuf, size_t cap)
{
    errbuf[0] = '\0';
    int pfd[2];
    if (pipe(pfd) != 0)
        return fn(arg);
    fflush(stderr);
    int saved = dup(STDERR_FILENO);
    dup2(pfd[1], STDERR_FILENO);
    close(pfd[1]);

    int rc = fn(arg);
    fflush(stderr);
    dup2(saved, STDERR_FILENO);
    close(saved);

    size_t got = 0;
    while (got + 1 < cap) {
        ssize_t r = read(pfd[0], errbuf + got, cap - 1 - got);
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    errbuf[got] = '\0';
    close(pfd[0]);
    return rc;
}

static int run_bkexport_cb(void *arg) { return bkexport_run((const struct bkexport_opts *)arg, NULL); }

/* ------------------------------------------------------------------ shared fixture for roundtrip + CLI + refusals */

typedef struct test_fixture {
    char root[560];
    char target[640];
    char scratch[640];
    char v0_dir[640];
    char v1_dir[640];
    gt_set gt_all;
    gt_set gt_logs;
    uint8_t *meta_snap;
    size_t meta_len;
} test_fixture;

static void build_multivol_fixture(test_fixture *F, const char *tag)
{
    memset(F, 0, sizeof *F);
    snprintf(F->root, sizeof F->root, "%s/%s", S, tag);
    snprintf(F->target, sizeof F->target, "%s/bktarget", F->root);
    snprintf(F->scratch, sizeof F->scratch, "%s/scratch", F->root);
    snprintf(F->v0_dir, sizeof F->v0_dir, "%s/v0", F->root);
    snprintf(F->v1_dir, sizeof F->v1_dir, "%s/v1", F->root);
    sh("rm -rf '%s' && mkdir -p '%s' '%s' '%s' '%s'", F->root, F->target, F->scratch, F->v0_dir, F->v1_dir);

    /* Volume 0 ("metrics"): float64 (including EC settled parts under TSDB_EC), float32, int64, deletes, replace,
     * retention, unflushed WAL tail. */
    eng *db0 = NULL;
#ifdef TSDB_EC
    ec_env E;
    ec_env_init(&E, tag);
    CHECK(ec_open_vol(&E, F->v0_dir, &db0) == 0 && db0 != NULL);
#else
    tsdb_options o0;
    opts_of(&o0);
    CHECK(eng_open(F->v0_dir, &o0, &db0) == 0 && db0 != NULL);
#endif
    uint32_t s_f64 = 0, s_f32 = 0, s_i64 = 0, s_del = 0;
    CHECK(eng_series(db0, "metrics.cpu", TSDB_FLOAT64, &s_f64) == 0);
    CHECK(eng_series(db0, "metrics.temp", TSDB_FLOAT32, &s_f32) == 0);
    CHECK(eng_series(db0, "metrics.cnt", TSDB_INT64, &s_i64) == 0);
    CHECK(eng_series(db0, "metrics.delrep", TSDB_FLOAT64, &s_del) == 0);

    /* Retention: long enough (> 100 years) so T0 rows stay live and retention value travels in stream! */
    CHECK(eng_set_retention(db0, s_f32, 36500LL * DAY_MS) == 0);
    CHECK(eng_set_retention(db0, s_i64, 18250LL * DAY_MS) == 0);

    /* Day 0 and Day 400 noisy float64 (distinct partitions even with partition_classes=1; >128 KiB per part -> real
     * 2+1 RS EC under TSDB_EC). */
    CHECK(put_f64_noisy(db0, s_f64, T0 + 0 * DAY_MS, 100, 18000, 0x1001ULL) == 0);
    CHECK(put_f64_noisy(db0, s_f64, T0 + 400 * DAY_MS, 100, 18000, 0x2002ULL) == 0);
    CHECK(eng_flush(db0) == 0);
#ifdef TSDB_EC
    CHECK(ec_settle_one(db0, E.t) == 0);
    CHECK(ec_settle_one(db0, E.t) == 0);
#endif

    /* Day 800 young part + deletes + range replace. */
    CHECK(put_f32_sample(db0, s_f32, T0 + 800 * DAY_MS, 40, 10.5f) == 0);
    CHECK(put_i64_sample(db0, s_i64, T0 + 800 * DAY_MS, 40, -1000) == 0);
    {
        int64_t ts[30];
        double vs[30];
        for (int i = 0; i < 30; i++) {
            ts[i] = T0 + 800 * DAY_MS + i * 1000;
            vs[i] = 100.0 + i;
        }
        CHECK(eng_insert_series(db0, TSDB_FLOAT64, s_del, ts, vs, 30) == 0);
    }
    CHECK(eng_flush(db0) == 0);

    /* Delete [5, 10) and replace [15, 20) with new values! */
    CHECK(eng_delete_range(db0, s_del, T0 + 800 * DAY_MS + 5000, T0 + 800 * DAY_MS + 10000) == 0);
    {
        int64_t rts[3] = {T0 + 800 * DAY_MS + 15500, T0 + 800 * DAY_MS + 16500, T0 + 800 * DAY_MS + 18500};
        double rvs[3] = {999.25, 999.5, 999.75};
        CHECK(eng_replace_range(db0, TSDB_FLOAT64, s_del, T0 + 800 * DAY_MS + 15000, T0 + 800 * DAY_MS + 20000, rts,
                                rvs, 3) == 0);
    }

    /* Unflushed WAL tail rows on Day 800 (NOT flushed before cut!). */
    CHECK(put_f32_sample(db0, s_f32, T0 + 800 * DAY_MS + 100000, 12, 50.0f) == 0);
    CHECK(put_i64_sample(db0, s_i64, T0 + 800 * DAY_MS + 100000, 12, 5000) == 0);

    /* Volume 1 ("logs"): bool + state (with state names + nulls) + empty series + unflushed WAL tail. */
    tsdb_options o1;
    opts_of(&o1);
    eng *db1 = NULL;
    CHECK(eng_open(F->v1_dir, &o1, &db1) == 0 && db1 != NULL);
    /* Reopen db1 with volume=1 in META (simulating a cluster volume dir). */
    eng_close(db1);
    patch_vol_meta_id(F->v1_dir, 1, "replica");
    CHECK(eng_open(F->v1_dir, &o1, &db1) == 0 && db1 != NULL);

    uint32_t s_bool = 0, s_state = 0, s_empty = 0;
    CHECK(eng_series(db1, "logs.ok", TSDB_BOOL, &s_bool) == 0);
    CHECK(eng_series(db1, "logs.status", TSDB_STATE, &s_state) == 0);
    CHECK(eng_series(db1, "logs.empty", TSDB_FLOAT64, &s_empty) == 0);
    CHECK(eng_set_retention(db1, s_state, 20000LL * DAY_MS) == 0);

    uint32_t st_codes[3] = {0};
    CHECK(eng_state(db1, "INIT", true, &st_codes[0]) == 0);
    CHECK(eng_state(db1, "RUNNING", true, &st_codes[1]) == 0);
    CHECK(eng_state(db1, "STOPPED", true, &st_codes[2]) == 0);

    CHECK(put_bool_sample(db1, s_bool, T0 + 0 * DAY_MS, 25) == 0);
    CHECK(put_state_sample(db1, s_state, T0 + 0 * DAY_MS, 25, st_codes) == 0);
    CHECK(eng_flush(db1) == 0);
    /* Unflushed WAL tail on vol 1. */
    CHECK(put_bool_sample(db1, s_bool, T0 + 1 * DAY_MS, 10) == 0);
    CHECK(put_state_sample(db1, s_state, T0 + 1 * DAY_MS, 10, st_codes) == 0);

    /* Capture EXACT ground truth at P BEFORE taking backup cuts and BEFORE post-backup writes/deletes. */
    gt_capture_eng(&F->gt_all, db0, "metrics");
    gt_capture_eng(&F->gt_all, db1, "logs");
    gt_capture_eng(&F->gt_logs, db1, "logs");

    /* Take cuts for both volumes. */
    struct bk_cut_info ci0 = {0}, ci1 = {0};
    CHECK(bk_cut(db0, F->v0_dir, 10, &ci0) == 0);
    CHECK(bk_cut(db1, F->v1_dir, 10, &ci1) == 0);
#ifdef TSDB_EC
    CHECK(ci0.nec == 2 && ci0.nparts >= 1);
#endif

    /* Build valid meta.snap naming volume 0="metrics", volume 1="logs". */
    const uint32_t vnums[2] = {0, 1};
    const char *const vnames[2] = {"metrics", "logs"};
    make_meta_snap(UUID_A, vnums, vnames, 2, &F->meta_snap, &F->meta_len);

    /* Copy both cuts + meta.snap into bks_store (backup ID 10). */
    bks_store *st = NULL;
    CHECK(bks_open(F->target, UUID_A, &st) == 0 && st != NULL);
    struct bks_cut_src srcs[2];
    memset(srcs, 0, sizeof srcs);
    srcs[0].cut_dir = ci0.path;
#ifdef TSDB_EC
    struct ec_dec_ctx dctx = {.be = tier_backend(E.t), .vol = db0->tier_vol};
    memcpy(dctx.vuuid, tier_vuuid(db0), 16);
    srcs[0].decode_fn = ec_decode_cb;
    srcs[0].decode_ctx = &dctx;
#endif
    srcs[1].cut_dir = ci1.path;
    CHECK(bks_backup_cuts(st, 10, srcs, 2, F->meta_snap, F->meta_len, NULL, NULL, NULL) == 0);
    CHECK(bk_release(F->v0_dir, 10) == 0);
    CHECK(bk_release(F->v1_dir, 10) == 0);
    bks_close(st);

    /* Write MORE rows AND deletes to BOTH live volumes AFTER the backup! */
    CHECK(put_f32_sample(db0, s_f32, T0 + 900 * DAY_MS, 20, 777.0f) == 0);
    CHECK(eng_delete_range(db0, s_i64, T0 + 800 * DAY_MS, T0 + 800 * DAY_MS + 20000) == 0);
    CHECK(put_bool_sample(db1, s_bool, T0 + 3 * DAY_MS, 20) == 0);
    CHECK(eng_delete_range(db1, s_state, T0 + 0 * DAY_MS, T0 + 0 * DAY_MS + 10000) == 0);
    CHECK(eng_flush(db0) == 0);
    CHECK(eng_flush(db1) == 0);

    eng_close(db0);
    eng_close(db1);
#ifdef TSDB_EC
    tier_put(E.t);
#endif
}

static void free_fixture(test_fixture *F)
{
    gt_free(&F->gt_all);
    gt_free(&F->gt_logs);
    free(F->meta_snap);
}

/* ------------------------------------------------------------------ case 1: multi-volume roundtrip */

static void case_multivol_roundtrip(test_fixture *F)
{
    char dump_all[768], dump_logs[768];
    snprintf(dump_all, sizeof dump_all, "%s/all.tsdbdump", F->root);
    snprintf(dump_logs, sizeof dump_logs, "%s/logs.tsdbdump", F->root);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = F->target;
    opts.out_file = dump_all;
    opts.zstd_level = 1;
    opts.scratch_root = F->scratch;

    struct bkexport_stats stats;
    memset(&stats, 0, sizeof stats);
    CHECK(bkexport_run(&opts, &stats) == 0);
    CHECK(stats.backup_id == 10);
    CHECK(stats.volumes == 2);
    CHECK(stats.series == F->gt_all.n);
    CHECK(path_exists(dump_all));
    CHECK(count_scratch_leftovers(F->scratch) == 0);

    /* Import into a fresh embedded DB via dump_import_main (mapping metrics & logs to separate volumes). */
    char imp_dir[768], imp_v0[768], imp_v1[768], map0[1024], map1[1024];
    snprintf(imp_dir, sizeof imp_dir, "%s/imp_all", F->root);
    snprintf(imp_v0, sizeof imp_v0, "%s/imp_vols/metrics", F->root);
    snprintf(imp_v1, sizeof imp_v1, "%s/imp_vols/logs", F->root);
    sh("mkdir -p '%s/imp_vols'", F->root);
    snprintf(map0, sizeof map0, "metrics=%s", imp_v0);
    snprintf(map1, sizeof map1, "logs=%s", imp_v1);

    char *iargv[] = {dump_all, "--volume", map0, "--volume", map1, "--create-volumes"};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 6, iargv, &csv) == 0);
    CHECK(csv == NULL);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        gt_compare(&F->gt_all, &got, true);
        gt_free(&got);
        tsdb_close(idb);
    }

    /* Test --volumes filtering (single volume "logs"). */
    opts.volumes = "logs";
    opts.out_file = dump_logs;
    memset(&stats, 0, sizeof stats);
    CHECK(bkexport_run(&opts, &stats) == 0);
    CHECK(stats.volumes == 1);
    CHECK(stats.series == F->gt_logs.n);
    CHECK(count_scratch_leftovers(F->scratch) == 0);

    char imp_logs_dir[768];
    snprintf(imp_logs_dir, sizeof imp_logs_dir, "%s/imp_logs", F->root);
    char *largv[] = {dump_logs, "--volume", "logs="};
    csv = NULL;
    CHECK(dump_import_main(imp_logs_dir, 3, largv, &csv) == 0);
    tsdb *ldb = NULL;
    CHECK(tsdb_open(imp_logs_dir, &ro, &ldb) == 0 && ldb != NULL);
    if (ldb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, ldb);
        gt_compare(&F->gt_logs, &got, false);
        gt_free(&got);
        tsdb_close(ldb);
    }

    /* Unknown --volumes name must refuse before creating output. */
    char bad_out[768];
    snprintf(bad_out, sizeof bad_out, "%s/bad_vol.tsdbdump", F->root);
    opts.volumes = "no_such_vol";
    opts.out_file = bad_out;
    char errbuf[1024];
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, "no_such_vol") != NULL);
    CHECK(!path_exists(bad_out));
    CHECK(count_scratch_leftovers(F->scratch) == 0);

    printf("  multivol_roundtrip: 2 volumes (EC + young + WAL + deletes + replace + 5 types + nulls + retention) OK\n");
}

/* ------------------------------------------------------------------ case 2: WAL past P (kills bkexppastp) */

static void case_wal_past_p(void)
{
    char root[560], vdir[640], target[640], scratch[640], out_file[640], imp_dir[640];
    snprintf(root, sizeof root, "%s/wal_past_p", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/pastp.tsdbdump", root);
    snprintf(imp_dir, sizeof imp_dir, "%s/imp", root);
    sh("rm -rf '%s' && mkdir -p '%s' '%s' '%s'", root, vdir, target, scratch);

    tsdb_options o;
    opts_of(&o);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "pastp.s0", TSDB_INT64, &s0) == 0);

    /* Flushed part rows. */
    CHECK(put_i64_sample(db, s0, T0, 20, 100) == 0);
    CHECK(eng_flush(db) == 0);

    /* Unflushed WAL rows <= P. */
    CHECK(put_i64_sample(db, s0, T0 + 100000, 10, 200) == 0);

    /* Capture exact ground truth at P. */
    gt_set gt = {0};
    gt_capture_eng(&gt, db, "vol0");

    /* Take cut at P -> records ci.p and ci.p_seq. */
    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    CHECK(ci.p > 0 && ci.p_seq > 0);

    /* Copy cut into bks_store first to get normal files/manifest. */
    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);
    struct bks_man_vol mv;
    CHECK(bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);

    /* Now write MORE rows to live DB into the SAME unflushed WAL segment ci.p_seq (fno > P)! */
    CHECK(put_i64_sample(db, s0, T0 + 200000, 15, 9999) == 0);
    char walname[64], live_wal[768];
    wal_name(walname, sizeof walname, ci.p_seq);
    snprintf(live_wal, sizeof live_wal, "%s/%s", vdir, walname);
    struct stat wst;
    CHECK(stat(live_wal, &wst) == 0 && wst.st_size > 0);

    /* Put the live WAL segment (containing records <= P AND records > P!) into bks_store,
     * and update v0.man (keeping vm.p == ci.p!) + MANIFEST so bks_verify passes cleanly. */
    uint64_t new_wal_sz = 0, new_wal_xxh = 0;
    CHECK(bks_put_file(st, live_wal, false, 0, 0, &new_wal_sz, &new_wal_xxh, NULL, NULL, NULL) == 0);

    struct bks_vol_man vm;
    CHECK(bks_find_vol_man(target, UUID_A, 1, mv.volume, NULL, NULL, &vm, NULL, NULL) == 0);
    bool patched = false;
    for (size_t i = 0; i < vm.nfiles; i++) {
        if (vm.files[i].kind == BK_FILE_WAL && strcmp(vm.files[i].name, walname) == 0) {
            CHECK(new_wal_sz > vm.files[i].size); /* proves post-P WAL records are present! */
            vm.files[i].size = new_wal_sz;
            vm.files[i].xxh64 = new_wal_xxh;
            patched = true;
            break;
        }
    }
    CHECK(patched);

    uint64_t vman_sz = 0, vman_xxh = 0;
    CHECK(bks_write_vol_man(st, &vm, &vman_sz, &vman_xxh) == 0);
    mv.man_size = vman_sz;
    mv.man_xxh64 = vman_xxh;
    bks_vol_man_free(&vm);

    const uint32_t vnums[1] = {0};
    const char *const vnames[1] = {"vol0"};
    uint8_t *msnap = NULL;
    size_t mlen = 0;
    make_meta_snap(UUID_A, vnums, vnames, 1, &msnap, &mlen);
    uint64_t ms_sz = 0, ms_xxh = 0;
    CHECK(bks_put_meta_snap(st, 1, msnap, mlen, &ms_sz, &ms_xxh) == 0);
    free(msnap);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.flags = BKS_MF_HAS_META_SNAP;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.meta_snap_size = ms_sz;
    man.meta_snap_xxh64 = ms_xxh;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    bks_close(st);
    CHECK(eng_close(db) == 0);

    /* Verify backup is completely valid according to bks_verify. */
    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    /* Export must stop strictly at P (mutant `bkexppastp` replays the 15 post-P rows and fails gt_compare!). */
    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;
    CHECK(bkexport_run(&opts, NULL) == 0);
    CHECK(count_scratch_leftovers(scratch) == 0);

    char *iargv[] = {out_file, "--volume", "vol0="};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 3, iargv, &csv) == 0);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        gt_compare(&gt, &got, false);
        gt_free(&got);
        tsdb_close(idb);
    }
    gt_free(&gt);
    printf("  wal_past_p: WAL tail past P strictly excluded (kills bkexppastp) OK\n");
}

/* ------------------------------------------------------------------ case: files above 64 MiB */

/* Cut, copy, verify, export and import `db`'s volume (as vol0) and compare every row with `gt`: the whole path a
 * backup takes, for data files bigger than the 64 MiB that only metadata read into memory may be bounded by. */
static void backup_export_compare(const char *root, eng *db, const char *vdir, const gt_set *gt, uint64_t *bytes_out)
{
    char target[640], scratch[640], out_file[640], imp_dir[640];
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/big.tsdbdump", root);
    snprintf(imp_dir, sizeof imp_dir, "%s/imp", root);
    sh("mkdir -p '%s' '%s'", target, scratch);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);
    if (!st)
        return;
    struct bks_man_vol mv;
    memset(&mv, 0, sizeof mv);
    int crc = bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL);
    CHECK(crc == 0);
    CHECK(bk_release(vdir, 1) == 0);
    if (crc != 0) {
        bks_close(st);
        return;
    }
    const uint32_t vnums[1] = {0};
    const char *const vnames[1] = {"vol0"};
    uint8_t *msnap = NULL;
    size_t mlen = 0;
    make_meta_snap(UUID_A, vnums, vnames, 1, &msnap, &mlen);
    uint64_t ms_sz = 0, ms_xxh = 0;
    CHECK(bks_put_meta_snap(st, 1, msnap, mlen, &ms_sz, &ms_xxh) == 0);
    free(msnap);
    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.flags = BKS_MF_HAS_META_SNAP;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.meta_snap_size = ms_sz;
    man.meta_snap_xxh64 = ms_xxh;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    bks_close(st);

    struct bks_verify_report vrep = {0};
    CHECK(bks_verify(target, UUID_A, 1, &vrep) == 0);
    if (bytes_out)
        *bytes_out = vrep.bytes_checked;

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;
    CHECK(bkexport_run(&opts, NULL) == 0);
    CHECK(count_scratch_leftovers(scratch) == 0);

    char *iargv[] = {out_file, "--volume", "vol0="};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 3, iargv, &csv) == 0);
    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        gt_compare(gt, &got, false);
        gt_free(&got);
        tsdb_close(idb);
    }
}

static uint64_t file_size_of(const char *path)
{
    struct stat st;
    return stat(path, &st) == 0 ? (uint64_t)st.st_size : 0;
}

/* One part of about 83 MB: the backup of a volume must not fail (CORRUPT) because a data file is above the
 * 64 MiB that bounds a file read whole into memory. */
static void case_big_part(void)
{
    gt_digest = true;
    char root[560], vdir[640];
    snprintf(root, sizeof root, "%s/big_part", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    sh("rm -rf '%s' && mkdir -p '%s'", root, vdir);

    tsdb_options o;
    opts_of(&o);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "big.s0", TSDB_FLOAT64, &s0) == 0);
    CHECK(put_f64_noisy(db, s0, T0, 1, 16000000, 0x5eed1234ULL) == 0);
    CHECK(eng_flush(db) == 0);

    /* The part really is above the old cap, else this case would test nothing. */
    DIR *d = opendir(vdir);
    uint64_t biggest = 0;
    struct dirent *e;
    while (d && (e = readdir(d))) {
        size_t nl = strlen(e->d_name);
        if (nl > 5 && strcmp(e->d_name + nl - 5, ".part") == 0 && e->d_name[0] == 'p') {
            char pp[1100];
            snprintf(pp, sizeof pp, "%s/%s", vdir, e->d_name);
            uint64_t sz = file_size_of(pp);
            if (sz > biggest)
                biggest = sz;
        }
    }
    if (d)
        closedir(d);
    CHECK(biggest > (64ull << 20));

    gt_set gt = {0};
    gt_capture_eng(&gt, db, "vol0");
    uint64_t checked = 0;
    backup_export_compare(root, db, vdir, &gt, &checked);
    CHECK(checked > (64ull << 20));
    gt_free(&gt);
    gt_digest = false;
    eng_close(db);
    sh("rm -rf '%s'", root);
    printf("  big_part: part of %" PRIu64 " bytes backed up, verified, exported and imported OK\n", biggest);
}

/* An unflushed WAL segment above 64 MiB (a large buffer_rows, or a flush that is behind): export reads a WAL segment
 * bounded by its manifest entry, not by the cap of the metadata files. */
static void case_big_wal(void)
{
    gt_digest = true;
    char root[560], vdir[640];
    snprintf(root, sizeof root, "%s/big_wal", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    sh("rm -rf '%s' && mkdir -p '%s'", root, vdir);

    tsdb_options o;
    opts_of(&o);
    o.fsync = 0; /* 18000 calls: no fsync of each (the WAL is still written and visible at once) */
    o.buffer_rows = 4000000;
    o.flush_interval_ms = 3600000;
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "bigwal.s0", TSDB_INT64, &s0) == 0);
    int64_t ts[200], vs[200];
    for (size_t b = 0; b < 18000; b++) {
        for (size_t i = 0; i < 200; i++) {
            ts[i] = T0 + (int64_t)(b * 200 + i);
            vs[i] = (int64_t)((b * 200 + i) * 7919u) % 100003;
        }
        if (eng_insert_series(db, TSDB_INT64, s0, ts, vs, 200) != 0) {
            CHECK(0 && "insert");
            break;
        }
    }
    gt_set gt = {0};
    gt_capture_eng(&gt, db, "vol0");

    uint64_t wal_max = 0;
    DIR *d = opendir(vdir);
    struct dirent *e;
    while (d && (e = readdir(d))) {
        if (strncmp(e->d_name, "wal_", 4) == 0) {
            char pp[1100];
            snprintf(pp, sizeof pp, "%s/%s", vdir, e->d_name);
            uint64_t sz = file_size_of(pp);
            if (sz > wal_max)
                wal_max = sz;
        }
    }
    if (d)
        closedir(d);
    CHECK(wal_max > (64ull << 20));

    backup_export_compare(root, db, vdir, &gt, NULL);
    gt_free(&gt);
    gt_digest = false;
    eng_close(db);
    sh("rm -rf '%s'", root);
    printf("  big_wal: WAL segment of %" PRIu64 " bytes backed up, verified, exported and imported OK\n", wal_max);
}

/* ------------------------------------------------------------------ case 3: format & snapshot version mismatch */

static uint32_t crc32c_sw(const uint8_t *p, size_t n)
{
    uint32_t c = ~0u;
    for (size_t i = 0; i < n; i++) {
        c ^= p[i];
        for (int b = 0; b < 8; b++)
            c = (c & 1) ? (c >> 1) ^ 0x82f63b78u : (c >> 1);
    }
    return ~c;
}

static void case_version_mismatch(void)
{
    char root[560], vdir[640], target[640], scratch[640], out_file[640];
    snprintf(root, sizeof root, "%s/ver_mismatch", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/should_not_exist.tsdbdump", root);
    sh("rm -rf '%s' && mkdir -p '%s' '%s' '%s'", root, vdir, target, scratch);

    tsdb_options o;
    opts_of(&o);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "ver.s0", TSDB_INT64, &s0) == 0);
    CHECK(put_i64_sample(db, s0, T0, 5, 1) == 0);
    CHECK(eng_flush(db) == 0);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);

    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);

    /* 3a: meta.snap version mismatch (META_SNAP_VERSION - 1 vs META_SNAP_VERSION). */
    const uint32_t vnums[1] = {0};
    const char *const vnames[1] = {"metrics"};
    uint8_t *bad_snap = NULL;
    size_t slen = 0;
    make_meta_snap(UUID_A, vnums, vnames, 1, &bad_snap, &slen);
    uint32_t old_sver = META_SNAP_VERSION - 1;
    memcpy(bad_snap + 4, &old_sver, 4);
    uint32_t new_crc = crc32c_sw(bad_snap, slen - 4);
    memcpy(bad_snap + slen - 4, &new_crc, 4);
    CHECK(meta_snapshot_version(bad_snap, slen) == old_sver);

    struct bks_cut_src csrc = {.cut_dir = ci.path};
    CHECK(bks_backup_cuts(st, 1, &csrc, 1, bad_snap, slen, NULL, NULL, NULL) == 0);
    free(bad_snap);
    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;

    char errbuf[1024], want_old[32], want_cur[32];
    snprintf(want_old, sizeof want_old, "%u", old_sver);
    snprintf(want_cur, sizeof want_cur, "%d", META_SNAP_VERSION);
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, want_old) != NULL && strstr(errbuf, want_cur) != NULL);
    CHECK(!path_exists(out_file));

    /* 3b: volume META disk format version mismatch (version=9 vs FORMAT_VERSION) with valid backup MANIFEST. */
    struct bks_man_vol mv;
    CHECK(bks_copy_cut(st, 2, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    char bad_meta_path[768];
    snprintf(bad_meta_path, sizeof bad_meta_path, "%s/bad_META", root);
    {
        FILE *f = fopen(bad_meta_path, "wb");
        CHECK(f != NULL);
        if (f) {
            fprintf(f, "version=9\npartition_ms=86400000\ngranule_rows=8192\npartition_classes=0\nvolume=0\n");
            fclose(f);
        }
    }
    uint64_t bmsz = 0, bmxxh = 0;
    CHECK(bks_put_file(st, bad_meta_path, false, 0, 0, &bmsz, &bmxxh, NULL, NULL, NULL) == 0);
    struct bks_vol_man vm;
    CHECK(bks_find_vol_man(target, UUID_A, 2, mv.volume, NULL, NULL, &vm, NULL, NULL) == 0);
    for (size_t i = 0; i < vm.nfiles; i++) {
        if (vm.files[i].kind == BK_FILE_META) {
            vm.files[i].size = bmsz;
            vm.files[i].xxh64 = bmxxh;
        }
    }
    CHECK(bks_write_vol_man(st, &vm, &mv.man_size, &mv.man_xxh64) == 0);
    bks_vol_man_free(&vm);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = 2;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    CHECK(bks_verify(target, UUID_A, 2, NULL) == 0);

    opts.backup_id = 2;
    snprintf(want_cur, sizeof want_cur, "%d", FORMAT_VERSION);
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, "9") != NULL && strstr(errbuf, want_cur) != NULL);
    CHECK(!path_exists(out_file));

    /* 3c: backup MANIFEST format_version mismatch (9 vs FORMAT_VERSION). */
    struct bks_man_vol mv3;
    CHECK(bks_copy_cut(st, 3, ci.path, false, NULL, NULL, NULL, NULL, &mv3, NULL) == 0);
    man.backup_id = 3;
    man.format_version = 9;
    man.vols = &mv3;
    CHECK(bks_write_manifest(st, &man) == 0);
    CHECK(bks_verify(target, UUID_A, 3, NULL) == 0);

    opts.backup_id = 3;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, "9") != NULL && strstr(errbuf, want_cur) != NULL);
    CHECK(!path_exists(out_file));
    CHECK(count_scratch_leftovers(scratch) == 0);

    CHECK(bk_release(vdir, 1) == 0);
    bks_close(st);
    CHECK(eng_close(db) == 0);
    printf("  version_mismatch: meta.snap, META, and MANIFEST version mismatches refused naming both versions OK\n");
}

/* ------------------------------------------------------------------ case 4: corrupt, incomplete, multi-cluster */

static void case_refusals(const test_fixture *F)
{
    char work[640], out_file[768], errbuf[1024];
    snprintf(work, sizeof work, "%s/refusals_target", S);
    snprintf(out_file, sizeof out_file, "%s/refusals_out.tsdbdump", S);
    sh("rm -rf '%s' '%s' && cp -a '%s' '%s'", work, out_file, F->target, work);

    char hex_a[33];
    bks_hex_encode(UUID_A, 16, hex_a);

    /* 4a: incomplete backup ID 20 (missing MANIFEST) alongside complete backup ID 10:
     *     - omitting --id picks newest complete (10) and succeeds;
     *     - requesting --id 20 refuses and writes nothing. */
    char inc_dir[768];
    snprintf(inc_dir, sizeof inc_dir, "%s/%s/backups/20", work, hex_a);
    CHECK(mkdir(inc_dir, 0755) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = work;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = F->scratch;

    struct bkexport_stats st_out = {0};
    CHECK(bkexport_run(&opts, &st_out) == 0 && st_out.backup_id == 10);
    unlink(out_file);

    opts.has_backup_id = true;
    opts.backup_id = 20;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(!path_exists(out_file));

    /* 4b: multi-cluster target without --cluster-uuid must refuse cleanly; with --cluster-uuid succeeds. */
    char work_b[640], hex_b[33];
    snprintf(work_b, sizeof work_b, "%s/refusals_target_b", S);
    bks_hex_encode(UUID_B, 16, hex_b);
    sh("rm -rf '%s' && mkdir -p '%s'", work_b, work_b);
    bks_store *stb = NULL;
    CHECK(bks_open(work_b, UUID_B, &stb) == 0 && stb != NULL);
    bks_close(stb);
    sh("mv '%s/%s' '%s/%s'", work_b, hex_b, work, hex_b);

    opts.has_backup_id = false;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(!path_exists(out_file));

    opts.has_cluster_uuid = true;
    memcpy(opts.cluster_uuid, UUID_A, 16);
    CHECK(bkexport_run(&opts, &st_out) == 0 && st_out.backup_id == 10);
    unlink(out_file);

    /* 4c: corrupt backup (flip 1 byte in v0.man): must refuse before writing anything. */
    char v0man[768];
    {
        struct bks_manifest m10;
        char nm[BKS_VOL_MAN_NAME_MAX];
        CHECK(bks_read_manifest(work, UUID_A, 10, &m10) == 0);
        CHECK(m10.nvols >= 1);
        for (size_t mi = 0; mi < m10.nvols; mi++)
            if (m10.vols[mi].volume == 0)
                CHECK(bks_vol_man_name(0, m10.vols[mi].man_xxh64, nm, sizeof nm) == 0);
        bks_manifest_free(&m10);
        snprintf(v0man, sizeof v0man, "%s/%s/backups/10/%s", work, hex_a, nm);
    }
    int fd = open(v0man, O_RDWR);
    CHECK(fd >= 0);
    if (fd >= 0) {
        uint8_t b = 0;
        CHECK(pread(fd, &b, 1, 20) == 1);
        b ^= 0xff;
        CHECK(pwrite(fd, &b, 1, 20) == 1);
        close(fd);
    }
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(!path_exists(out_file));
    CHECK(count_scratch_leftovers(F->scratch) == 0);

    printf("  refusals: corrupt, incomplete, newest-complete selection, and multi-cluster UUID refusals OK\n");
}

/* ------------------------------------------------------------------ case: a target file that grows after the verify */
#ifdef TSDB_TEST_HOOKS
/* nftw callback: a regular file above 2 KiB under files/ or objects/ grows by 64 MiB (truncate(2), not truncate(1),
 * which macOS lacks) */
static int grow_one(const char *path, const struct stat *st, int type, struct FTW *ftw)
{
    (void)ftw;
    if (type == FTW_F && S_ISREG(st->st_mode) && st->st_size > 2048 &&
        (strstr(path, "/files/") || strstr(path, "/objects/"))) {
        if (truncate(path, st->st_size + (off_t)(64ll << 20)) != 0) {
            fprintf(stderr, "FAIL: grow %s: %s\n", path, strerror(errno));
            exit(2);
        }
    }
    return 0;
}

/* Someone who can write to the backup target extends every large content file and decoded object by 64 MiB (sparse: free
 * on the target, real zeros if the export copies it) in the window between the export's verify and its copy. */
static void grow_after_verify(const char *dir)
{
    if (nftw(dir, grow_one, 16, FTW_PHYS) != 0) {
        fprintf(stderr, "FAIL: walk %s: %s\n", dir, strerror(errno));
        exit(2);
    }
}
#endif

static void case_grow_after_verify(const test_fixture *F)
{
#ifndef TSDB_TEST_HOOKS
    (void)F;
    printf("  grow: skipped (built without TSDB_TEST_HOOKS)\n");
#else
    char grow_dir[768], out_file[768], errbuf[1024];
    snprintf(grow_dir, sizeof grow_dir, "%s/grow_target", S);
    snprintf(out_file, sizeof out_file, "%s/grow_out.tsdbdump", S);
    sh("rm -rf '%s' '%s' && cp -a '%s' '%s'", grow_dir, out_file, F->target, grow_dir);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = grow_dir;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = F->scratch;

    /* Control: the honest target exports by the copy path (the target and the scratch directory on different file
     * systems), so the counter below counts copies. */
    setenv("TSDB_BKEXPORT_TEST", "nolink", 1);
    bkexport_test_copied = 0;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 0);
    if (bkexport_test_copied == 0)
        fprintf(stderr, "FAIL: nothing copied: TSDB_BKEXPORT_TEST=nolink did not take the copy path\n");
    CHECK(bkexport_test_copied > 0);
    CHECK(path_exists(out_file));
    unlink(out_file);
    CHECK(count_scratch_leftovers(F->scratch) == 0);

    /* Copy path, files grown after the verify: refused before any of the extra bytes is copied (a counter in bkexport,
     * not a time), nothing left behind. */
    bkexport_test_after_verify = grow_after_verify;
    bkexport_test_copied = 0;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    bkexport_test_after_verify = NULL;
    unsetenv("TSDB_BKEXPORT_TEST");
    CHECK(!path_exists(out_file));
    CHECK(count_scratch_leftovers(F->scratch) == 0);
    /* a grown file's extra bytes are never taken: a grown file is refused before it is opened for copying */
    if (bkexport_test_copied >= (64ull << 20))
        fprintf(stderr, "FAIL: %llu bytes copied from grown files\n", (unsigned long long)bkexport_test_copied);
    CHECK(bkexport_test_copied < (64ull << 20));

    printf("  grow: files grown between verify and copy are refused OK\n");
#endif
}

/* ------------------------------------------------------------------ case 5: end-to-end CLI */

static void case_cli_e2e(const test_fixture *F)
{
    if (!CLI_PATH[0] || access(CLI_PATH, X_OK) != 0) {
        printf("  cli_e2e: skipped (no tsdb binary at %s)\n", CLI_PATH);
        return;
    }

    char dump_cli[768], imp_dir[768], imp_pipe[768], tmp_dir[768];
    snprintf(dump_cli, sizeof dump_cli, "%s/cli.tsdbdump", F->root);
    snprintf(imp_dir, sizeof imp_dir, "%s/imp_cli", F->root);
    snprintf(imp_pipe, sizeof imp_pipe, "%s/imp_pipe", F->root);
    snprintf(tmp_dir, sizeof tmp_dir, "%s/cli_tmp", F->root);
    sh("rm -rf '%s' '%s' '%s' '%s' '%s/cli_vols' && mkdir -p '%s' '%s/cli_vols'", dump_cli, imp_dir, imp_pipe, tmp_dir,
       F->root, tmp_dir, F->root);

    /* Export to file via CLI, then import --check and full import via CLI. */
    sh("TMPDIR='%s' '%s' cluster backup export '%s' --id 10 -o '%s' 2>/dev/null", tmp_dir, CLI_PATH, F->target,
       dump_cli);
    CHECK(path_exists(dump_cli));
    CHECK(count_scratch_leftovers(tmp_dir) == 0);

    /* --check on a cluster backup export stream must succeed without needing --volume. */
    sh("'%s' '%s' import --check '%s' 2>/dev/null", CLI_PATH, imp_dir, dump_cli);

    /* Unmapped cluster volume import must fail cleanly naming --volume metrics=. */
    {
        char cmd[PATH_MAX * 2];
        snprintf(cmd, sizeof cmd, "'%s' '%s/unmapped' import '%s' 2>'%s/unmapped.err'", CLI_PATH, F->root, dump_cli,
                 F->root);
        int st = system(cmd);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 1);
        char epath[768];
        snprintf(epath, sizeof epath, "%s/unmapped.err", F->root);
        FILE *ef = fopen(epath, "rb");
        char ebuf[1024] = {0};
        if (ef) {
            size_t en = fread(ebuf, 1, sizeof ebuf - 1, ef);
            ebuf[en] = '\0';
            fclose(ef);
        }
        CHECK(strstr(ebuf, "--volume metrics=") != NULL);
    }

    /* Trailing slash on cluster volume name (`--volume metrics/=/tmp/x`) must fail with exit 2. */
    {
        char cmd[PATH_MAX * 2];
        snprintf(cmd, sizeof cmd, "'%s' '%s/badmap' import '%s' --volume 'metrics/=/tmp/x' 2>/dev/null", CLI_PATH,
                 F->root, dump_cli);
        int st = system(cmd);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 2);
    }

    /* Empty `-o ""` must fail with exit 2. */
    {
        char cmd[PATH_MAX * 2];
        snprintf(cmd, sizeof cmd, "'%s' cluster backup export '%s' -o '' 2>/dev/null", CLI_PATH, F->target);
        int st = system(cmd);
        CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 2);
    }

    sh("'%s' '%s' import '%s' --volume 'metrics=%s/cli_vols/metrics' --volume 'logs=%s/cli_vols/logs' "
       "--create-volumes 2>/dev/null",
       CLI_PATH, imp_dir, dump_cli, F->root, F->root);

    /* Pipe mode (`-o -` -> `tsdb import -`). */
    sh("TMPDIR='%s' '%s' cluster backup export '%s' -o - 2>/dev/null | "
       "'%s' '%s' import - --volume 'metrics=' --volume 'logs=' 2>/dev/null",
       tmp_dir, CLI_PATH, F->target, CLI_PATH, imp_pipe);
    CHECK(count_scratch_leftovers(tmp_dir) == 0);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;

    tsdb *db1 = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &db1) == 0 && db1 != NULL);
    if (db1) {
        gt_set got = {0};
        gt_capture_tsdb(&got, db1);
        gt_compare(&F->gt_all, &got, true);
        gt_free(&got);
        tsdb_close(db1);
    }

    tsdb *db2 = NULL;
    CHECK(tsdb_open(imp_pipe, &ro, &db2) == 0 && db2 != NULL);
    if (db2) {
        gt_set got = {0};
        gt_capture_tsdb(&got, db2);
        gt_compare(&F->gt_all, &got, false);
        gt_free(&got);
        tsdb_close(db2);
    }

    printf("  cli_e2e: `tsdb cluster backup export` (-o FILE, -o - pipe, --check, arg refusals) + `tsdb import` OK\n");
}

/* ------------------------------------------------------------------ case 6: straddling-P WAL & flushed-WAL skip */

static void case_wal_straddle_p(void)
{
    if (bkexport_mutant == BKEXP_MUT_PASTP)
        return; /* bkexppastp is tested and caught by case_wal_past_p */

    char root[560], vdir[640], target[640], scratch[640], out_file[640];
    snprintf(root, sizeof root, "%s/wal_straddle", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/straddle.tsdbdump", root);
    sh("rm -rf '%s' && mkdir -p '%s' '%s' '%s'", root, vdir, target, scratch);

    tsdb_options o;
    opts_of(&o);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "straddle.s0", TSDB_INT64, &s0) == 0);
    /* One multi-row insert -> one WAL record with span=10 (fnos [1..10]). */
    CHECK(put_i64_sample(db, s0, T0, 10, 100) == 0);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    CHECK(ci.p >= 10 && ci.p_seq > 0);

    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);
    struct bks_man_vol mv;
    CHECK(bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);

    /* Rewrite v0.man and MANIFEST with P = ci.p - 5 so the single 10-row WAL record straddles P! */
    struct bks_vol_man vm;
    CHECK(bks_find_vol_man(target, UUID_A, 1, mv.volume, NULL, NULL, &vm, NULL, NULL) == 0);
    vm.p = ci.p - 5;
    mv.p = vm.p;
    CHECK(bks_write_vol_man(st, &vm, &mv.man_size, &mv.man_xxh64) == 0);
    bks_vol_man_free(&vm);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    bks_close(st);
    CHECK(eng_close(db) == 0);

    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;

    char errbuf[1024];
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, "straddles") != NULL);
    CHECK(!path_exists(out_file));
    CHECK(count_scratch_leftovers(scratch) == 0);

    printf("  wal_straddle_p: WAL record straddling P refused as corrupt OK\n");
}

static void case_flushed_wal_no_resurrect(void)
{
    char root[560], vdir[640], target[640], scratch[640], out_file[640], imp_dir[640];
    snprintf(root, sizeof root, "%s/flushed_wal", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/flushed.tsdbdump", root);
    snprintf(imp_dir, sizeof imp_dir, "%s/imp", root);
    sh("rm -rf '%s' && mkdir -p '%s' '%s' '%s'", root, vdir, target, scratch);

    tsdb_options o;
    opts_of(&o);
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t s0 = 0;
    CHECK(eng_series(db, "flushed.s0", TSDB_INT64, &s0) == 0);

    /* Write 20 rows into WAL segment S1, save a copy of wal_<S1>.log BEFORE flushing. */
    CHECK(put_i64_sample(db, s0, T0, 20, 100) == 0);
    uint64_t s1 = db->wal_seq;
    char wname[64], saved_wal[768];
    wal_name(wname, sizeof wname, s1);
    snprintf(saved_wal, sizeof saved_wal, "%s/%s.saved", root, wname);
    sh("cp '%s/%s' '%s'", vdir, wname, saved_wal);

    /* Flush (raises wal_flushed >= s1), then delete rows [5..14]! */
    CHECK(eng_flush(db) == 0);
    CHECK(eng_delete_range(db, s0, T0 + 5000, T0 + 15000) == 0);

    /* Ground truth has 10 rows (0..4 and 15..19). */
    gt_set gt = {0};
    gt_capture_eng(&gt, db, "v0");
    CHECK(gt.n == 1 && gt.s[0].n == 10);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);

    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);
    struct bks_man_vol mv;
    CHECK(bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);

    /* Inject the already-flushed WAL segment S1 (seq <= MANIFEST.wal_flushed) into v0.man and re-sign. */
    uint64_t wsz = 0, wxxh = 0;
    CHECK(bks_put_file(st, saved_wal, false, 0, 0, &wsz, &wxxh, NULL, NULL, NULL) == 0);

    struct bks_vol_man vm;
    CHECK(bks_find_vol_man(target, UUID_A, 1, mv.volume, NULL, NULL, &vm, NULL, NULL) == 0);
    struct bks_file_entry *nf = realloc(vm.files, (vm.nfiles + 1) * sizeof *nf);
    CHECK(nf != NULL);
    if (nf) {
        vm.files = nf;
        struct bks_file_entry *fe = &vm.files[vm.nfiles++];
        memset(fe, 0, sizeof *fe);
        snprintf(fe->name, sizeof fe->name, "%s", wname);
        fe->kind = BK_FILE_WAL;
        fe->size = wsz;
        fe->xxh64 = wxxh;
    }
    CHECK(bks_write_vol_man(st, &vm, &mv.man_size, &mv.man_xxh64) == 0);
    bks_vol_man_free(&vm);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);

    /* Also test 0-volume backup with `--volumes foo` refused as NOTFOUND. */
    struct bks_manifest man0;
    memset(&man0, 0, sizeof man0);
    man0.version = BKS_VERSION;
    man0.backup_id = 2;
    memcpy(man0.cluster_uuid, UUID_A, 16);
    man0.created_ms = T0;
    man0.format_version = FORMAT_VERSION;
    man0.vols = NULL;
    man0.nvols = 0;
    CHECK(bks_write_manifest(st, &man0) == 0);

    bks_close(st);
    CHECK(eng_close(db) == 0);

    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;
    CHECK(bkexport_run(&opts, NULL) == 0);
    CHECK(count_scratch_leftovers(scratch) == 0);

    char *iargv[] = {out_file, "--volume", "v0="};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 3, iargv, &csv) == 0);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        gt_compare(&gt, &got, false);
        gt_free(&got);
        tsdb_close(idb);
    }
    gt_free(&gt);

    /* 0-volume backup with `--volumes foo` must return error (NOTFOUND) and write nothing. */
    char out0[640], errbuf[1024];
    snprintf(out0, sizeof out0, "%s/vol0_bad.tsdbdump", root);
    opts.backup_id = 2;
    opts.volumes = "foo";
    opts.out_file = out0;
    CHECK(capture_stderr(run_bkexport_cb, &opts, errbuf, sizeof errbuf) == 1);
    CHECK(strstr(errbuf, "foo") != NULL);
    CHECK(!path_exists(out0));

    printf("  flushed_wal_no_resurrect: flushed WAL skipped (deletes preserved) + 0-vol --volumes check OK\n");
}

/* F5: bk_cut carries CLOCK and bkexport materializes it so rows hidden on the source volume stay hidden even when
 * the export host's wall clock is behind the source's CLOCK. */
static void case_clock_preserved(void)
{
    char root[560], vdir[640], target[640], scratch[640], out_file[640], imp_dir[640];
    snprintf(root, sizeof root, "%s/clock_preserved", S);
    snprintf(vdir, sizeof vdir, "%s/v0", root);
    snprintf(target, sizeof target, "%s/target", root);
    snprintf(scratch, sizeof scratch, "%s/scratch", root);
    snprintf(out_file, sizeof out_file, "%s/out.tsdbdump", root);
    snprintf(imp_dir, sizeof imp_dir, "%s/imported", root);
    sh("mkdir -p '%s' '%s' '%s' '%s'", vdir, target, scratch, imp_dir);

    const int64_t day_ms = 86400000LL;
    struct timespec now_ts;
    clock_gettime(CLOCK_REALTIME, &now_ts);
    int64_t wall_now = (int64_t)now_ts.tv_sec * 1000 + now_ts.tv_nsec / 1000000;

    tsdb_options o;
    tsdb_options_init(&o);
    o.merge_threads = 0;
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    uint32_t sid = 0;
    CHECK(eng_series(db, "clk.s", TSDB_FLOAT32, &sid) == 0);
    /* Row 0 at wall_now - 4d: alive at wall_now (5d retention), expired at wall_now + 2d.
     * Row 1 at wall_now - 1d: alive at both. */
    int64_t ts[2] = {wall_now - 4 * day_ms, wall_now - 1 * day_ms};
    float fv[2] = {1.0f, 2.0f};
    CHECK(eng_insert_series(db, TSDB_FLOAT32, sid, ts, fv, 2) == 0);
    CHECK(eng_set_retention(db, sid, 5 * day_ms) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(eng_close(db) == 0);

    /* Advance source volume's CLOCK to wall_now + 2d (simulating export host clock 2d behind source). */
    int vfd = open(vdir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    CHECK(vfd >= 0);
    if (vfd >= 0) {
        CHECK(ret_clock_write_at(vfd, wall_now + 2 * day_ms, 0, true) == 0);
        close(vfd);
    }
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);

    struct bk_cut_info ci = {0};
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);
    bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0 && st != NULL);
    struct bks_man_vol mv;
    CHECK(bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = wall_now;
    man.format_version = FORMAT_VERSION;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    bks_close(st);
    CHECK(eng_close(db) == 0);

    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;
    CHECK(bkexport_run(&opts, NULL) == 0);
    CHECK(count_scratch_leftovers(scratch) == 0);

    char *iargv[] = {out_file, "--volume", "v0="};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 3, iargv, &csv) == 0);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        CHECK(got.n == 1 && got.s[0].n == 1 && got.s[0].rows[0].ts == ts[1]);
        gt_free(&got);
        tsdb_close(idb);
    }
    printf("  clock_preserved: bkexport honors backup CLOCK when export host clock is behind source\n");
}

static void case_lossy_roundtrip(void)
{
    char vdir[600], target[600], out_file[600], scratch[600], imp_dir[600];
    snprintf(vdir, sizeof vdir, "%s/lossy_vol", S);
    snprintf(target, sizeof target, "%s/lossy_tgt", S);
    snprintf(out_file, sizeof out_file, "%s/lossy.tsdbdump", S);
    snprintf(scratch, sizeof scratch, "%s/lossy_scratch", S);
    snprintf(imp_dir, sizeof imp_dir, "%s/lossy_imp", S);
    sh("mkdir -p '%s' '%s' '%s'", vdir, target, scratch);

    tsdb_options o;
    tsdb_options_init(&o);
    o.fsync = 0;
    o.merge_threads = 0;
    eng *db = NULL;
    CHECK(eng_open(vdir, &o, &db) == 0 && db != NULL);
    if (!db)
        return;

    uint32_t s_step = 0, s_bnd = 0, s_plain = 0;
    tsdb_lossy c_step = {TSDB_LOSSY_STEP10, 1, 0.0, TSDB_LOSSY_TS_ALL};
    tsdb_lossy c_bnd = {TSDB_LOSSY_BOUND, 0, 0.05, TSDB_LOSSY_TS_ALL};
    CHECK(eng_series_create_lossy(db, "bk.step10", TSDB_FLOAT64, TSDB_SERIES_UNIQUE_TS, &c_step, &s_step) == 0);
    CHECK(eng_series_create_lossy(db, "bk.bound", TSDB_FLOAT32, TSDB_SERIES_UNIQUE_TS, &c_bnd, &s_bnd) == 0);
    CHECK(eng_series(db, "bk.plain", TSDB_FLOAT64, &s_plain) == 0);

    int64_t ts[16];
    uint64_t dv[16], fv[16];
    for (int i = 0; i < 16; i++) {
        ts[i] = T0 + (int64_t)i * 1000;
        double d = 100.0 + (double)i * 0.13;
        float f = 20.0f + (float)i * 0.017f;
        dv[i] = 0;
        fv[i] = 0;
        memcpy(&dv[i], &d, 8);
        memcpy(&fv[i], &f, 4);
    }
    CHECK(eng_insert_series(db, TSDB_FLOAT64, s_step, ts, dv, 16) == 0);
    CHECK(eng_insert_series(db, TSDB_FLOAT32, s_bnd, ts, fv, 16) == 0);
    CHECK(eng_insert_series(db, TSDB_FLOAT64, s_plain, ts, dv, 16) == 0);
    CHECK(eng_flush(db) == 0);

    gt_set gt = {0};
    gt_capture_eng(&gt, db, "v0");

    struct bk_cut_info ci;
    memset(&ci, 0, sizeof ci);
    CHECK(bk_cut(db, vdir, 1, &ci) == 0);

    struct bks_store *st = NULL;
    CHECK(bks_open(target, UUID_A, &st) == 0);
    struct bks_man_vol mv;
    memset(&mv, 0, sizeof mv);
    CHECK(bks_copy_cut(st, 1, ci.path, false, NULL, NULL, NULL, NULL, &mv, NULL) == 0);
    CHECK(bk_release(vdir, 1) == 0);

    const uint32_t vnums[1] = {0};
    const char *const vnames[1] = {"v0"};
    uint8_t *msnap = NULL;
    size_t mlen = 0;
    make_meta_snap(UUID_A, vnums, vnames, 1, &msnap, &mlen);
    uint64_t ms_sz = 0, ms_xxh = 0;
    CHECK(bks_put_meta_snap(st, 1, msnap, mlen, &ms_sz, &ms_xxh) == 0);
    free(msnap);

    struct bks_manifest man;
    memset(&man, 0, sizeof man);
    man.version = BKS_VERSION;
    man.flags = BKS_MF_HAS_META_SNAP;
    man.backup_id = 1;
    memcpy(man.cluster_uuid, UUID_A, 16);
    man.created_ms = T0;
    man.format_version = FORMAT_VERSION;
    man.meta_snap_size = ms_sz;
    man.meta_snap_xxh64 = ms_xxh;
    man.vols = &mv;
    man.nvols = 1;
    CHECK(bks_write_manifest(st, &man) == 0);
    bks_close(st);
    CHECK(eng_close(db) == 0);
    CHECK(bks_verify(target, UUID_A, 1, NULL) == 0);

    struct bkexport_opts opts;
    memset(&opts, 0, sizeof opts);
    opts.dir = target;
    opts.has_backup_id = true;
    opts.backup_id = 1;
    opts.out_file = out_file;
    opts.zstd_level = 1;
    opts.scratch_root = scratch;
    CHECK(bkexport_run(&opts, NULL) == 0);
    CHECK(count_scratch_leftovers(scratch) == 0);

    char *iargv[] = {out_file, "--volume", "v0="};
    FILE *csv = NULL;
    CHECK(dump_import_main(imp_dir, 3, iargv, &csv) == 0);

    tsdb_options ro;
    tsdb_options_init(&ro);
    ro.read_only = 1;
    ro.merge_threads = 0;
    tsdb *idb = NULL;
    CHECK(tsdb_open(imp_dir, &ro, &idb) == 0 && idb != NULL);
    if (idb) {
        gt_set got = {0};
        gt_capture_tsdb(&got, idb);
        gt_compare(&gt, &got, false);
        gt_free(&got);

        tsdb_sid i_step = 0, i_bnd = 0, i_plain = 0;
        CHECK(tsdb_series_lookup(idb, "bk.step10", &i_step) == 0);
        CHECK(tsdb_series_lookup(idb, "bk.bound", &i_bnd) == 0);
        CHECK(tsdb_series_lookup(idb, "bk.plain", &i_plain) == 0);
        tsdb_lossy h[4];
        size_t n = 0;
        CHECK(tsdb_series_lossy_history(idb, i_step, h, 4, &n) == 0 && n == 1 && h[0].mode == TSDB_LOSSY_STEP10 &&
              h[0].exp == 1);
        CHECK(tsdb_series_lossy_history(idb, i_bnd, h, 4, &n) == 0 && n == 1 && h[0].mode == TSDB_LOSSY_BOUND &&
              h[0].band == 0.05);
        CHECK(tsdb_series_lossy_history(idb, i_plain, h, 4, &n) == 0 && n == 0);
        tsdb_close(idb);
    }
    gt_free(&gt);
    printf("  lossy_roundtrip: bkexport preserves LOSSY history + exact values OK\n");
}

/* ------------------------------------------------------------------ main */

static void resolve_cli(const char *argv0)
{
    const char *env = getenv("TSDB_CLI");
    if (env && env[0]) {
        snprintf(CLI_PATH, sizeof CLI_PATH, "%s", env);
        return;
    }
    char self[PATH_MAX];
    if (realpath(argv0, self)) {
        char *slash = strrchr(self, '/');
        if (slash) {
            *slash = '\0';
            snprintf(CLI_PATH, sizeof CLI_PATH, "%s/tsdb", self);
            return;
        }
    }
    snprintf(CLI_PATH, sizeof CLI_PATH, "build/tsdb");
}

int main(int argc, char **argv)
{
    const char *base = "/tmp";
    const char *mut = NULL;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mutant") == 0 && i + 1 < argc)
            mut = argv[++i];
        else
            base = argv[i];
    }
    if (mut) {
        int m = bkexport_mutant_parse(mut);
        if (m < 0) {
            fprintf(stderr, "test_bkexport: unknown mutant %s\n", mut);
            return 2;
        }
        bkexport_mutant = m;
        printf("test_bkexport: MUTANT %s\n", mut);
    }

    resolve_cli(argv[0]);

    char tmpl[512];
    snprintf(tmpl, sizeof tmpl, "%s/tsdb-test-bkexport.XXXXXX", base);
    if (!mkdtemp(tmpl)) {
        perror("mkdtemp");
        return 2;
    }
    snprintf(S, sizeof S, "%s", tmpl);

    test_fixture F;
    build_multivol_fixture(&F, "mv");
    sh("mkdir -p '%s/cli_vols'", F.root);

    case_multivol_roundtrip(&F);
    case_wal_past_p();
    case_big_part();
    case_big_wal();
    case_wal_straddle_p();
    case_flushed_wal_no_resurrect();
    case_clock_preserved();
    case_lossy_roundtrip();
    case_version_mismatch();
    case_refusals(&F);
    case_grow_after_verify(&F);
    case_cli_e2e(&F);

    free_fixture(&F);
    sh("rm -rf '%s'", S);

    if (fails) {
        fprintf(stderr, "test_bkexport: %d failure(s)\n", fails);
        return 1;
    }
    printf("test_bkexport: all passed\n");
    return 0;
}
