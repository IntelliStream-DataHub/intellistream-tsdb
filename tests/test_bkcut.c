/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Tests for v0.11.0 P3 backup cut (src/bkcut.c) and EC GC backup pin (src/ecgc.c, src/ecgcmk.c).
 *
 * Cases:
 *   basic      empty and populated cuts, CUT manifest verification, hard-link inode check, bk_release,
 *              bk_cleanup_stale (strict names; an open removes nothing), corrupt CUT/file rejection, standalone volume.
 *   isolation  deterministic hard-link survival under immediate merge + drop (kills cutnolink),
 *              deterministic post-cut WAL write + part flush isolation (kills cutpastp),
 *              and merge during link window (retired_ fallback).
 *   concurrent concurrent small writers, large inserts, range replaces, range deletes, partition drops,
 *              and background merge threads racing bk_cut; exact logical state verification at commit
 *              point P by opening every cut read-only and comparing against the exact committed oracle.
 *   ec_cut     cluster EC leader with settled .ec parts + young parts + WAL tail (gated on TSDB_EC).
 *   ec_pin     backup pin suppresses leader MK_GC (retired + orphan) and single-server GC/sweep;
 *              unpinning resumes collection (gated on TSDB_EC; kills gcunderpin).
 *   power      crashfs power-loss sweep at every step of bk_cut and bk_release: cut is whole or cleaned
 *              on reopen, live volume untouched.
 *
 * --mutant NAME plants cutnolink, cutpastp, or gcunderpin; each must fail this test.
 */
#define _GNU_SOURCE
#include "internal.h"
#include "bkcut.h"
#include "coldops.h"
#include "eccold.h"
#include "ecgc.h"
#include "ecgcmk.h"
#include "eckeep.h"
#include "ecpart.h"
#include "ecswap.h"
#include "feed.h"
#include "marker.h"
#include "ppos.h"
#include "replica.h"
#include "replfile.h"
#include "settle.h"
#include "snapshot.h"
#include "tier.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static char S[PATH_MAX];
static char SELF[PATH_MAX], SHIM[PATH_MAX];
static const char *MUTANT;
static int fails;

#define CHECK(c)                                                                                                       \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "%s:%d: FAILED: %s\n", __FILE__, __LINE__, #c);                                            \
            fails++;                                                                                                   \
        }                                                                                                              \
    } while (0)

#define DAY_MS 86400000LL
static int64_t T0;

static void sh(const char *fmt, ...)
{
    char cmd[PATH_MAX * 3];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    if (system(cmd) != 0) {
        fprintf(stderr, "command failed: %s\n", cmd);
        exit(2);
    }
}

static bool exists(const char *p)
{
    struct stat st;
    return lstat(p, &st) == 0;
}

/* ---- mock leader jr_ops ---- */

typedef struct mock_jr {
    atomic_int mkgc_appends;
    atomic_bool track_rows;
} mock_jr;

static __thread uint64_t tl_last_wait;

/* Oracle log for exact state verification in case_concurrent. */
enum {
    OR_ROW = 1,
    OR_REPLACE = 2,
    OR_DELETE = 3,
    OR_DROP = 4,
};

typedef struct or_ev {
    int kind;
    uint64_t fno;
    uint32_t sid;
    int64_t ts;    /* OR_ROW: ts; OR_REPLACE/OR_DELETE: start; OR_DROP: cutoff */
    int64_t end;   /* OR_REPLACE/OR_DELETE: end */
    double val;    /* OR_ROW: val; OR_REPLACE: base value */
    int64_t step;  /* OR_REPLACE: step */
    size_t count;  /* OR_REPLACE: nrows */
} or_ev;

static pthread_mutex_t or_mu = PTHREAD_MUTEX_INITIALIZER;
static or_ev *OR;
static size_t NOR, CAPOR;

static void or_reset(void)
{
    pthread_mutex_lock(&or_mu);
    NOR = 0;
    pthread_mutex_unlock(&or_mu);
}

static void or_push(const or_ev *e)
{
    pthread_mutex_lock(&or_mu);
    if (NOR == CAPOR) {
        CAPOR = CAPOR ? CAPOR * 2 : 1024;
        OR = realloc(OR, CAPOR * sizeof *OR);
        if (!OR)
            abort();
    }
    OR[NOR++] = *e;
    pthread_mutex_unlock(&or_mu);
}

static int mj_admit(void *ctx, eng *db, uint64_t fno, uint32_t span)
{
    (void)ctx, (void)db, (void)fno, (void)span;
    return 0;
}

static int mj_ship(void *ctx, eng *db, const char *file, const char *mname, uint64_t size)
{
    (void)ctx, (void)db, (void)file, (void)mname, (void)size;
    return 0;
}

static int mj_wait(void *ctx, eng *db, uint64_t last)
{
    (void)ctx, (void)db;
    tl_last_wait = last;
    return 0;
}

static void mj_synced(void *ctx, eng *db, uint64_t last) { (void)ctx, (void)db, (void)last; }

static void mj_bytes(void *ctx, eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, uint64_t first,
                     uint64_t last)
{
    (void)first;
    mock_jr *mj = ctx;
    uint64_t end_fno = last;
    for (size_t at = 0; at < len;) {
        wal_rec wr;
        size_t sz = wal_record((const uint8_t *)buf + at, len - at, seq, off + at, &wr);
        if (!sz)
            break;
        uint64_t rlast = wr.fno + wr.span - 1;
        if (rlast > end_fno)
            end_fno = rlast;
        if (mj && wr.kind == WAL_KIND_MARKER && wr.mtype == MK_GC)
            atomic_fetch_add(&mj->mkgc_appends, 1);
        if (mj && atomic_load(&mj->track_rows) && (wr.kind == WAL_KIND_ROWS || wr.kind == WAL_KIND_COL)) {
            if (wr.kind == WAL_KIND_COL) {
                wal_col_rows cr = {0};
                if (wal_col_decode(wr.payload, wr.n, NULL, &cr) == 0) {
                    for (size_t i = 0; i < cr.nrows; i++) {
                        uint32_t sid = cr.ids ? cr.ids[i] : cr.cs;
                        uint64_t slot = slot_get(cr.vals, cr.w, i);
                        double dv = 0;
                        memcpy(&dv, &slot, sizeof dv);
                        or_ev e = {.kind = OR_ROW, .fno = rlast, .sid = sid, .ts = cr.ts[i], .val = dv};
                        or_push(&e);
                    }
                    wal_col_rows_free(&cr);
                }
            } else {
                const uint8_t *r = wr.payload;
                for (size_t i = 0; i < wr.n; i++, r += WAL_ROW) {
                    uint32_t sid;
                    int64_t ts;
                    uint64_t slot;
                    wal_row(r, &sid, &ts, &slot);
                    double dv = 0;
                    memcpy(&dv, &slot, sizeof dv);
                    or_ev e = {.kind = OR_ROW, .fno = rlast, .sid = sid, .ts = ts, .val = dv};
                    or_push(&e);
                }
            }
        }
        at += sz;
    }
    if (end_fno)
        eng_leader_commit(db, end_fno);
}

static mock_jr G_MJ;
static const struct jr_ops G_OPS = {
    .ctx = &G_MJ,
    .admit = mj_admit,
    .ship = mj_ship,
    .wait = mj_wait,
    .bytes = mj_bytes,
    .synced = mj_synced,
};

/* ---- helpers ---- */

static void opts_of(tsdb_options *o, int merge_threads, int lifetime)
{
    tsdb_options_init(o);
    o->merge_threads = merge_threads;
    o->create_volumes = 0;
    o->wal_sync_ms = 0;
    o->wal_max_batch_rows = 16; /* >16 rows take COMMIT path */
    o->obsolete_part_lifetime_s = lifetime;
    o->partition_classes = 0;
}

static void mark_replica(const char *dir)
{
    int fd = open(dir, O_RDONLY | O_DIRECTORY);
    if (fd < 0 || meta_require(fd, true, META_REQ_REPLICA) != 0)
        exit(2);
    close(fd);
}

static void fresh_leader(char *dir, const char *name, int ns)
{
    CHECK(snprintf(dir, PATH_MAX, "%s/%s", S, name) < PATH_MAX);
    sh("rm -rf '%s' '%s'.bk-* && mkdir -p '%s'", dir, dir, dir);
    tsdb_options o;
    opts_of(&o, 0, 480);
    eng *db = NULL;
    if (eng_open(dir, &o, &db) != 0)
        exit(2);
    for (int i = 0; i < ns; i++) {
        char nm[16];
        uint32_t id = 0;
        snprintf(nm, sizeof nm, "s%d", i);
        if (eng_series(db, nm, TSDB_FLOAT64, &id) != 0 || id != (uint32_t)i)
            exit(2);
    }
    eng_close(db);
    mark_replica(dir);
}

static eng *open_leader(const char *dir, int merge_threads, int lifetime, const struct jr_ops *ops)
{
    tsdb_options o;
    opts_of(&o, merge_threads, lifetime);
    eng *db = NULL;
    if (eng_open(dir, &o, &db) != 0)
        exit(2);
    if (eng_leader_attach(db, ops ? ops : &G_OPS) != 0)
        exit(2);
    eng_leader_commit(db, eng_wal_durable_fno(db));
    eng_leader_replay_floor(db, eng_wal_durable_fno(db) + 1);
    return db;
}

static int put_f64(eng *db, uint32_t s, int64_t t0, int64_t step, size_t n, double base)
{
    int64_t *ts = malloc(n * sizeof *ts);
    double *v = malloc(n * sizeof *v);
    if (!ts || !v) {
        free(ts);
        free(v);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < n; i++) {
        ts[i] = t0 + (int64_t)i * step;
        v[i] = base + (double)i;
    }
    int rc = eng_insert_series(db, TSDB_FLOAT64, s, ts, v, n);
    free(ts);
    free(v);
    return rc;
}

typedef struct row_vec {
    int64_t *ts;
    double *val;
    size_t n, cap;
} row_vec;

static int collect_cb(void *ctx, const int64_t *ts, const void *vals, size_t n)
{
    row_vec *rv = ctx;
    const double *dv = vals;
    if (rv->n + n > rv->cap) {
        size_t nc = rv->cap ? rv->cap * 2 : 64;
        while (nc < rv->n + n)
            nc *= 2;
        int64_t *nt = realloc(rv->ts, nc * sizeof *nt);
        double *nv = realloc(rv->val, nc * sizeof *nv);
        if (!nt || !nv) {
            free(nt);
            free(nv);
            return TSDB_ERR_NOMEM;
        }
        rv->ts = nt;
        rv->val = nv;
        rv->cap = nc;
    }
    memcpy(rv->ts + rv->n, ts, n * sizeof *ts);
    memcpy(rv->val + rv->n, dv, n * sizeof *dv);
    rv->n += n;
    return 0;
}

static void rv_free(row_vec *rv)
{
    free(rv->ts);
    free(rv->val);
    memset(rv, 0, sizeof *rv);
}

static int query_all(eng *db, uint32_t s, row_vec *out)
{
    memset(out, 0, sizeof *out);
    return eng_query_raw_ex(db, s, INT64_MIN, INT64_MAX, false, 0, collect_cb, out);
}

static int open_ro(const char *dir, eng **out)
{
    tsdb_options o;
    opts_of(&o, 0, 0);
    o.read_only = 1;
    o.follow = 0;
    return eng_open(dir, &o, out);
}

/* Verify that every WAL record in every BK_FILE_WAL file inside cut_dir has last_fno <= p. */
static void check_wal_upto_p(const char *cut_dir, const struct bk_cut_man *m)
{
    for (size_t i = 0; i < m->nfiles; i++) {
        if (m->files[i].kind != BK_FILE_WAL)
            continue;
        uint64_t seq = 0;
        CHECK(sscanf(m->files[i].name, "wal_%" SCNx64 ".log", &seq) == 1);
        char p[PATH_MAX + 160];
        snprintf(p, sizeof p, "%s/%s", cut_dir, m->files[i].name);
        int fd = open(p, O_RDONLY | O_CLOEXEC);
        CHECK(fd >= 0);
        if (fd < 0)
            continue;
        struct stat st;
        CHECK(fstat(fd, &st) == 0);
        size_t len = (size_t)st.st_size;
        uint8_t *buf = len ? malloc(len) : NULL;
        if (len && buf) {
            ssize_t r = pread(fd, buf, len, 0);
            CHECK(r == (ssize_t)len);
            size_t pos = 0;
            while (pos < len) {
                wal_rec wr;
                size_t sz = wal_record(buf + pos, len - pos, seq, pos, &wr);
                CHECK(sz > 0);
                if (!sz)
                    break;
                uint64_t last = wr.fno + wr.span - 1;
                CHECK(last <= m->p);
                pos += sz;
            }
            CHECK(pos == len);
        }
        free(buf);
        close(fd);
    }
}

/* ---- case 1: basic, verify, release, cleanup, standalone ---- */

static void case_basic(void)
{
    char dir[PATH_MAX];
    fresh_leader(dir, "basic_vol", 4);
    eng *db = open_leader(dir, 0, 480, NULL);

    /* Invalid calls */
    struct bk_cut_info ci = {0};
    CHECK(bk_cut(NULL, dir, 1, &ci) == TSDB_ERR_INVALID);
    CHECK(bk_cut(db, dir, 1, NULL) == TSDB_ERR_INVALID);
    CHECK(bk_cut(db, "/", 1, &ci) == TSDB_ERR_INVALID);

    /* Empty cut at P == 0 */
    memset(&ci, 0, sizeof ci);
    CHECK(bk_cut(db, dir, 1, &ci) == 0);
    CHECK(ci.backup_id == 1);
    CHECK(ci.nparts == 0 && ci.nec == 0);
    struct bk_cut_man man = {0};
    CHECK(bk_cut_verify(ci.path, &man) == 0);
    CHECK(man.backup_id == 1 && man.p == ci.p);
    bk_cut_man_free(&man);
    /* Duplicate backup_id refused */
    struct bk_cut_info ci_dup = {0};
    CHECK(bk_cut(db, dir, 1, &ci_dup) == TSDB_ERR_INVALID);
    CHECK(bk_release(dir, 1) == 0);
    CHECK(!exists(ci.path));
    CHECK(bk_release(dir, 1) == 0); /* idempotent */

    /* Populated volume: flushed young part + large part + unflushed WAL tail + states + retention */
    uint32_t st_id = 0;
    CHECK(eng_state(db, "ok", true, &st_id) == 0);
    CHECK(eng_set_retention(db, 0, 365 * DAY_MS) == 0);
    CHECK(put_f64(db, 0, T0, 1000, 10, 100.0) == 0);
    CHECK(eng_flush(db) == 0);
    CHECK(put_f64(db, 1, T0 + 100000, 1000, 32, 200.0) == 0); /* large insert (>16) */
    CHECK(put_f64(db, 2, T0 + 200000, 1000, 6, 300.0) == 0);  /* unflushed WAL tail */

    struct snap_epoch hist[2] = {{.epoch = 3, .first = 1}, {.epoch = 5, .first = 1000000}};
    memset(&ci, 0, sizeof ci);
    ci.hist = hist;
    ci.nhist = 2;
    CHECK(bk_cut(db, dir, 7, &ci) == 0);
    CHECK(ci.backup_id == 7 && ci.epoch == 3 && ci.p > 0);
    CHECK(ci.nparts >= 2 && ci.nsegs >= 1);
    CHECK(bk_cut_verify(ci.path, &man) == 0);
    CHECK(man.epoch == 3 && man.p == ci.p);
    check_wal_upto_p(ci.path, &man);

    /* Verify required metadata files and hard-link zero-copy inode equality */
    bool has_fno = false, has_man = false, has_meta = false, has_rs = false, has_series = false, has_states = false,
         has_ret = false;
    for (size_t i = 0; i < man.nfiles; i++) {
        const struct bk_cut_file *f = &man.files[i];
        if (f->kind == BK_FILE_FNO)
            has_fno = true;
        if (f->kind == BK_FILE_MANIFEST)
            has_man = true;
        if (f->kind == BK_FILE_META)
            has_meta = true;
        if (f->kind == BK_FILE_RSTATE)
            has_rs = true;
        if (f->kind == BK_FILE_DICT && !strcmp(f->name, "SERIES"))
            has_series = true;
        if (f->kind == BK_FILE_DICT && !strcmp(f->name, "STATES"))
            has_states = true;
        if (f->kind == BK_FILE_DICT && !strcmp(f->name, "RETENTION"))
            has_ret = true;
        if (f->kind == BK_FILE_PART) {
            char lp[PATH_MAX + 160], cp[PATH_MAX + 160];
            snprintf(lp, sizeof lp, "%s/%s", dir, f->name);
            snprintf(cp, sizeof cp, "%s/%s", ci.path, f->name);
            struct stat st_live, st_cut;
            CHECK(lstat(lp, &st_live) == 0 && lstat(cp, &st_cut) == 0);
            CHECK(S_ISREG(st_cut.st_mode));
            CHECK(st_live.st_dev == st_cut.st_dev && st_live.st_ino == st_cut.st_ino);
            CHECK(st_cut.st_nlink >= 2);
        }
    }
    CHECK(has_fno && has_man && has_meta && has_rs && has_series && has_states && has_ret);
    bk_cut_man_free(&man);

    /* Open cut read-only and verify all 3 series */
    eng *ro = NULL;
    CHECK(open_ro(ci.path, &ro) == 0 && ro != NULL);
    if (ro) {
        row_vec rv;
        CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 10 && rv.val[0] == 100.0 && rv.val[9] == 109.0);
        rv_free(&rv);
        CHECK(query_all(ro, 1, &rv) == 0 && rv.n == 32 && rv.val[0] == 200.0 && rv.val[31] == 231.0);
        rv_free(&rv);
        CHECK(query_all(ro, 2, &rv) == 0 && rv.n == 6 && rv.val[0] == 300.0 && rv.val[5] == 305.0);
        rv_free(&rv);
        /* Read-only engine must reject bk_cut */
        struct bk_cut_info bad = {0};
        CHECK(bk_cut(ro, ci.path, 99, &bad) == TSDB_ERR_INVALID);
        eng_close(ro);
    }

    /* Symlink checks: symlinked cut_dir and symlinked CUT must be rejected with TSDB_ERR_CORRUPT */
    {
        char link_dir[PATH_MAX + 64];
        snprintf(link_dir, sizeof link_dir, "%s/cut_symlink", S);
        unlink(link_dir);
        CHECK(symlink(ci.path, link_dir) == 0);
        CHECK(bk_cut_man_read(link_dir, &man) == TSDB_ERR_CORRUPT);
        CHECK(bk_cut_verify(link_dir, NULL) == TSDB_ERR_CORRUPT);
        unlink(link_dir);

        char sym_cut_dir[PATH_MAX + 64], real_cut[PATH_MAX + 96], sym_cut[PATH_MAX + 96];
        snprintf(sym_cut_dir, sizeof sym_cut_dir, "%s/sym_cut_dir", S);
        sh("rm -rf '%s' && cp -a '%s' '%s'", sym_cut_dir, ci.path, sym_cut_dir);
        snprintf(real_cut, sizeof real_cut, "%s/CUT_real", sym_cut_dir);
        snprintf(sym_cut, sizeof sym_cut, "%s/" BK_CUT_MAN, sym_cut_dir);
        CHECK(rename(sym_cut, real_cut) == 0);
        CHECK(symlink(real_cut, sym_cut) == 0);
        CHECK(bk_cut_man_read(sym_cut_dir, &man) == TSDB_ERR_CORRUPT);
        CHECK(bk_cut_verify(sym_cut_dir, NULL) == TSDB_ERR_CORRUPT);
        sh("rm -rf '%s'", sym_cut_dir);
    }

    /* Unknown CUT header flags and file flags (with valid recomputed checksum) must be rejected */
    {
        char flg_dir[PATH_MAX + 64], flg_cut[PATH_MAX + 96];
        snprintf(flg_dir, sizeof flg_dir, "%s/flg_cut_dir", S);
        sh("rm -rf '%s' && cp -a '%s' '%s'", flg_dir, ci.path, flg_dir);
        snprintf(flg_cut, sizeof flg_cut, "%s/" BK_CUT_MAN, flg_dir);
        uint8_t *cb = NULL;
        size_t clen = 0;
        int ffd = open(flg_dir, O_RDONLY | O_DIRECTORY);
        CHECK(ffd >= 0 && read_file(ffd, BK_CUT_MAN, &cb, &clen) == 0 && clen > 112);
        if (ffd >= 0)
            close(ffd);
        if (cb && clen > 112) {
            /* 1. Non-zero header flags at offset 12 */
            uint8_t *b1 = malloc(clen);
            memcpy(b1, cb, clen);
            uint32_t bad_hflags = 1u;
            memcpy(b1 + 12, &bad_hflags, 4);
            uint64_t h1 = xxh64(b1, clen - 8, 0);
            memcpy(b1 + clen - 8, &h1, 8);
            int wfd = open(flg_cut, O_WRONLY | O_TRUNC);
            CHECK(wfd >= 0 && write_full(wfd, b1, clen) == 0);
            if (wfd >= 0)
                close(wfd);
            CHECK(bk_cut_man_read(flg_dir, &man) == TSDB_ERR_CORRUPT);
            free(b1);

            /* 2. Unknown file flags bit (0x80) on first file entry (starts at offset 104: u16 l, name[l], u8 kind, u32 flags) */
            uint8_t *b2 = malloc(clen);
            memcpy(b2, cb, clen);
            uint16_t nl = 0;
            memcpy(&nl, b2 + 104, 2);
            size_t foff = 104 + 2 + (size_t)nl + 1;
            CHECK(foff + 4 <= clen - 8);
            uint32_t bad_fflags = 0x80u;
            memcpy(b2 + foff, &bad_fflags, 4);
            uint64_t h2 = xxh64(b2, clen - 8, 0);
            memcpy(b2 + clen - 8, &h2, 8);
            wfd = open(flg_cut, O_WRONLY | O_TRUNC);
            CHECK(wfd >= 0 && write_full(wfd, b2, clen) == 0);
            if (wfd >= 0)
                close(wfd);
            CHECK(bk_cut_man_read(flg_dir, &man) == TSDB_ERR_CORRUPT);
            free(b2);
        }
        free(cb);
        sh("rm -rf '%s'", flg_dir);
    }

    /* Corrupt detection: unexpected file, then bitflip in MANIFEST, then bitflip in CUT */
    char extra[PATH_MAX + 32];
    snprintf(extra, sizeof extra, "%s/stray_file", ci.path);
    int efd = open(extra, O_WRONLY | O_CREAT, 0644);
    CHECK(efd >= 0);
    if (efd >= 0)
        close(efd);
    CHECK(bk_cut_verify(ci.path, NULL) == TSDB_ERR_CORRUPT);
    unlink(extra);
    CHECK(bk_cut_verify(ci.path, NULL) == 0);

    char mf[PATH_MAX + 32];
    snprintf(mf, sizeof mf, "%s/MANIFEST", ci.path);
    int mfd = open(mf, O_RDWR);
    CHECK(mfd >= 0);
    if (mfd >= 0) {
        uint8_t b = 0;
        CHECK(pread(mfd, &b, 1, 0) == 1);
        b ^= 0xff;
        CHECK(pwrite(mfd, &b, 1, 0) == 1);
        close(mfd);
    }
    CHECK(bk_cut_verify(ci.path, NULL) == TSDB_ERR_CORRUPT);

    char cf[PATH_MAX + 32];
    snprintf(cf, sizeof cf, "%s/" BK_CUT_MAN, ci.path);
    int cfd = open(cf, O_RDWR);
    CHECK(cfd >= 0);
    if (cfd >= 0) {
        uint8_t b = 0;
        CHECK(pread(cfd, &b, 1, 10) == 1);
        b ^= 0x55;
        CHECK(pwrite(cfd, &b, 1, 10) == 1);
        close(cfd);
    }
    CHECK(bk_cut_man_read(ci.path, &man) == TSDB_ERR_CORRUPT);

    /* A writer open never touches directories beside the database, whatever they are called: hand-made copies
     * (`cp -a db db.bk-2026-12-01`), `<db>.bk-old`, and even tsdb's own naming (`.bk-8.tmp`, `.bk-9`) survive. */
    char stale_tmp[PATH_MAX + 32], other_cut[PATH_MAX + 32], stale_id[PATH_MAX + 32];
    snprintf(stale_tmp, sizeof stale_tmp, "%s.bk-8.tmp", dir);
    snprintf(stale_id, sizeof stale_id, "%s.bk-9", dir);
    snprintf(other_cut, sizeof other_cut, "%s2.bk-7", dir);
    CHECK(mkdir(stale_tmp, 0755) == 0);
    CHECK(mkdir(stale_id, 0755) == 0);
    CHECK(mkdir(other_cut, 0755) == 0);
    static const char *const foreign[] = {"old", "2026-12-01", "7x", "-5", "+5", "007.tmp.tmp", "8.tmp.", "",
                                          "18446744073709551616", "123456789012345678901"};
    char fpath[sizeof foreign / sizeof foreign[0]][PATH_MAX + 64];
    char fpath_file[sizeof foreign / sizeof foreign[0]][PATH_MAX + 64];
    for (size_t k = 0; k < sizeof foreign / sizeof foreign[0]; k++) {
        snprintf(fpath[k], sizeof fpath[k], "%s.bk-%s", dir, foreign[k]);
        snprintf(fpath_file[k], sizeof fpath_file[k], "%s/photos/keep", fpath[k]);
        sh("mkdir -p '%s/photos' && echo x > '%s'", fpath[k], fpath_file[k]);
    }
    eng_close(db);

    db = open_leader(dir, 0, 480, NULL);
    CHECK(exists(ci.path));
    CHECK(exists(stale_tmp));
    CHECK(exists(stale_id));
    CHECK(exists(other_cut));
    for (size_t k = 0; k < sizeof foreign / sizeof foreign[0]; k++)
        CHECK(exists(fpath_file[k]));
    eng_close(db);

    /* bk_cleanup_stale (what tsdbd's volume manager calls for its own `v<N>.bkwork`) removes exactly the names
     * bk_cut makes: `<base>.bk-<decimal id>` and the same with `.tmp`. */
    {
        char parent[PATH_MAX], base[256];
        const char *slash = strrchr(dir, '/');
        CHECK(slash != NULL);
        snprintf(parent, sizeof parent, "%.*s", (int)(slash - dir), dir);
        snprintf(base, sizeof base, "%s", slash + 1);
        CHECK(bk_cleanup_stale(parent, base) == 0);
        CHECK(!exists(ci.path));
        CHECK(!exists(stale_tmp));
        CHECK(!exists(stale_id));
        CHECK(exists(other_cut)); /* other volume's cut must NOT be touched */
        for (size_t k = 0; k < sizeof foreign / sizeof foreign[0]; k++)
            CHECK(exists(fpath_file[k]));
        CHECK(bk_cleanup_stale(parent, base) == 0); /* idempotent */
    }
    for (size_t k = 0; k < sizeof foreign / sizeof foreign[0]; k++)
        sh("rm -rf '%s'", fpath[k]);
    rmdir(other_cut);

    /* Standalone (non-leader) volume cut */
    char sdir[PATH_MAX + 32];
    snprintf(sdir, sizeof sdir, "%s/standalone_vol", S);
    sh("rm -rf '%s' '%s'.bk-* && mkdir -p '%s'", sdir, sdir, sdir);
    tsdb_options o;
    opts_of(&o, 0, 60);
    eng *sdb = NULL;
    CHECK(eng_open(sdir, &o, &sdb) == 0 && sdb != NULL);
    if (sdb) {
        uint32_t sid = 0;
        CHECK(eng_series(sdb, "x", TSDB_FLOAT64, &sid) == 0);
        CHECK(put_f64(sdb, sid, T0, 1000, 10, 50.0) == 0);
        CHECK(eng_flush(sdb) == 0);
        CHECK(put_f64(sdb, sid, T0 + 20000, 1000, 5, 70.0) == 0);
        memset(&ci, 0, sizeof ci);
        CHECK(bk_cut(sdb, NULL, 3, &ci) == 0);
        CHECK(bk_cut_verify(ci.path, NULL) == 0);
        eng *sro = NULL;
        CHECK(open_ro(ci.path, &sro) == 0 && sro != NULL);
        if (sro) {
            row_vec rv;
            CHECK(query_all(sro, sid, &rv) == 0 && rv.n == 15);
            rv_free(&rv);
            eng_close(sro);
        }
        CHECK(bk_release(sdir, 3) == 0);
        eng_close(sdb);
    }
    printf("  basic: OK\n");
}

/* ---- case 2: deterministic cut isolation (kills cutnolink & cutpastp) ---- */

static atomic_bool postcut_fired;
static void postcut_hook(eng *db, int at, const char *arg)
{
    (void)arg;
    if (at == BK_AT_CUT && !atomic_exchange(&postcut_fired, true)) {
        /* Write post-cut small rows into WAL AND post-cut large rows into a new part */
        CHECK(put_f64(db, 0, T0 + 500000, 1000, 5, 900.0) == 0);
        CHECK(put_f64(db, 1, T0 + 600000, 1000, 24, 950.0) == 0);
        CHECK(eng_flush(db) == 0);
    }
}

static atomic_bool midlink_fired;
static void midlink_hook(eng *db, int at, const char *arg)
{
    (void)arg;
    if (at == BK_AT_PART && !atomic_exchange(&midlink_fired, true)) {
        /* Merge all parts right before linkat so link_parts must fall back to retired_ */
        CHECK(eng_optimize(db) == 0);
    }
}

static void case_isolation(void)
{
    /* A. Merge + drop immediately after cut with obsolete_part_lifetime_s = 0 (kills cutnolink) */
    {
        char dir[PATH_MAX];
        fresh_leader(dir, "iso_nolink", 2);
        eng *db = open_leader(dir, 0, 0, NULL); /* lifetime 0: retired parts unlinked immediately */
        CHECK(put_f64(db, 0, T0 - 2 * DAY_MS, 1000, 20, 10.0) == 0);
        CHECK(put_f64(db, 0, T0 - 2 * DAY_MS + 30000, 1000, 20, 40.0) == 0);
        CHECK(put_f64(db, 1, T0, 1000, 20, 100.0) == 0);
        CHECK(put_f64(db, 1, T0 + 30000, 1000, 20, 140.0) == 0);
        CHECK(eng_flush(db) == 0);

        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, dir, 1, &ci) == 0);

        /* Immediately merge and drop day -2 on live volume: non-hardlinked files vanish! */
        CHECK(eng_optimize(db) == 0);
        CHECK(eng_drop_before(db, T0 - DAY_MS) == 0);
        graveyard_purge(db, true);

        /* Both verify AND read-only open must succeed with ALL pre-merge/pre-drop rows! */
        CHECK(bk_cut_verify(ci.path, NULL) == 0);
        eng *ro = NULL;
        CHECK(open_ro(ci.path, &ro) == 0 && ro != NULL);
        if (ro) {
            row_vec rv;
            CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 40 && rv.val[0] == 10.0 && rv.val[39] == 59.0);
            rv_free(&rv);
            CHECK(query_all(ro, 1, &rv) == 0 && rv.n == 40 && rv.val[0] == 100.0 && rv.val[39] == 159.0);
            rv_free(&rv);
            eng_close(ro);
        }
        CHECK(bk_release(dir, 1) == 0);
        eng_close(db);
    }

    /* B. Post-cut WAL write + part flush right after cut locks released (kills cutpastp) */
    {
        char dir[PATH_MAX];
        fresh_leader(dir, "iso_pastp", 2);
        eng *db = open_leader(dir, 0, 480, NULL);
        CHECK(put_f64(db, 0, T0, 1000, 6, 10.0) == 0); /* unflushed in WAL */
        CHECK(put_f64(db, 1, T0, 1000, 20, 50.0) == 0); /* committed part */

        atomic_store(&postcut_fired, false);
        __atomic_store_n(&bk_test_hook, postcut_hook, __ATOMIC_RELEASE);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, dir, 2, &ci) == 0);
        __atomic_store_n(&bk_test_hook, NULL, __ATOMIC_RELEASE);
        CHECK(atomic_load(&postcut_fired));

        struct bk_cut_man man = {0};
        CHECK(bk_cut_verify(ci.path, &man) == 0);
        check_wal_upto_p(ci.path, &man);
        bk_cut_man_free(&man);

        eng *ro = NULL;
        CHECK(open_ro(ci.path, &ro) == 0 && ro != NULL);
        if (ro) {
            row_vec rv;
            /* Must see ONLY the 6 pre-cut rows on s0 and 20 pre-cut rows on s1 — ZERO post-cut rows! */
            CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 6 && rv.val[5] == 15.0);
            rv_free(&rv);
            CHECK(query_all(ro, 1, &rv) == 0 && rv.n == 20 && rv.val[19] == 69.0);
            rv_free(&rv);
            eng_close(ro);
        }
        /* Meanwhile live volume MUST have the post-cut rows */
        row_vec lv;
        CHECK(query_all(db, 0, &lv) == 0 && lv.n == 11);
        rv_free(&lv);
        CHECK(query_all(db, 1, &lv) == 0 && lv.n == 44);
        rv_free(&lv);

        CHECK(bk_release(dir, 2) == 0);
        eng_close(db);
    }

    /* C. Merge running during link_parts (tests retired_ fallback) */
    {
        char dir[PATH_MAX];
        fresh_leader(dir, "iso_midlink", 2);
        eng *db = open_leader(dir, 0, 60, NULL);
        CHECK(put_f64(db, 0, T0, 1000, 20, 1.0) == 0);
        CHECK(put_f64(db, 0, T0 + 30000, 1000, 20, 21.0) == 0);
        CHECK(eng_flush(db) == 0);

        atomic_store(&midlink_fired, false);
        __atomic_store_n(&bk_test_hook, midlink_hook, __ATOMIC_RELEASE);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, dir, 3, &ci) == 0);
        __atomic_store_n(&bk_test_hook, NULL, __ATOMIC_RELEASE);
        CHECK(atomic_load(&midlink_fired));
        CHECK(bk_cut_verify(ci.path, NULL) == 0);

        eng *ro = NULL;
        CHECK(open_ro(ci.path, &ro) == 0 && ro != NULL);
        if (ro) {
            row_vec rv;
            CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 40);
            rv_free(&rv);
            eng_close(ro);
        }
        CHECK(bk_release(dir, 3) == 0);
        eng_close(db);
    }
    printf("  isolation: OK\n");
}

/* ---- case 3: concurrent writer + merge + partition drop + range replace racing bk_cut ---- */

static eng *CC_DB;
static char CC_DIR[PATH_MAX];
static atomic_bool cc_stop;

static void *cc_small_writer(void *arg)
{
    (void)arg;
    for (int k = 0; !atomic_load(&cc_stop); k++) {
        uint32_t s = (uint32_t)(k & 1);
        int64_t ts = T0 + (int64_t)(k % 40) * 1000;
        CHECK(put_f64(CC_DB, s, ts, 100, 4, (double)(k * 10)) == 0);
        if (k % 9 == 8)
            CHECK(eng_flush(CC_DB) == 0);
        usleep(400);
    }
    return NULL;
}

static void *cc_replace_writer(void *arg)
{
    (void)arg;
    for (int k = 0; !atomic_load(&cc_stop); k++) {
        uint32_t s = 2 + (uint32_t)(k & 1);
        int64_t t0 = T0 + (int64_t)(k % 5) * 10000;
        int64_t end = t0 + 10000;
        size_t n = 20;
        int64_t ts[20];
        double v[20];
        double base = (double)(k * 100 + 1);
        for (size_t i = 0; i < n; i++) {
            ts[i] = t0 + (int64_t)i * 400;
            v[i] = base + (double)i;
        }
        if (k % 4 == 3) {
            /* Range delete */
            CHECK(eng_delete_range(CC_DB, s, t0, end) == 0);
            or_ev e = {.kind = OR_DELETE, .fno = tl_last_wait, .sid = s, .ts = t0, .end = end};
            or_push(&e);
        } else {
            /* Range replace (commits tombstones + replacement rows in one MK_COMMIT) */
            CHECK(eng_replace_range(CC_DB, TSDB_FLOAT64, s, t0, end, ts, v, n) == 0);
            or_ev e = {.kind = OR_REPLACE, .fno = tl_last_wait, .sid = s, .ts = t0, .end = end,
                       .val = base, .step = 400, .count = n};
            or_push(&e);
        }
        usleep(1200);
    }
    return NULL;
}

static void *cc_drop_writer(void *arg)
{
    (void)arg;
    for (int d = 1; d <= 5 && !atomic_load(&cc_stop); d++) {
        usleep(35000);
        int64_t cutoff = T0 - (6 - d) * DAY_MS;
        CHECK(eng_drop_before(CC_DB, cutoff) == 0);
        or_ev e = {.kind = OR_DROP, .fno = tl_last_wait, .ts = cutoff};
        or_push(&e);
    }
    return NULL;
}

typedef struct or_pt {
    int64_t ts;
    double val;
} or_pt;

static int cmp_or_ev(const void *a, const void *b)
{
    const or_ev *x = a, *y = b;
    return (x->fno > y->fno) - (x->fno < y->fno);
}

static int cmp_or_pt(const void *a, const void *b)
{
    const or_pt *x = a, *y = b;
    return (x->ts > y->ts) - (x->ts < y->ts);
}

/* Reconstruct exact expected rows for series `sid` at commit point `p` from recorded oracle events. */
static void oracle_state_at(uint32_t sid, uint64_t p, const or_ev *evs, size_t nev, row_vec *out)
{
    memset(out, 0, sizeof *out);
    or_pt *pts = NULL;
    size_t np = 0, cap = 0;

    for (size_t i = 0; i < nev; i++) {
        const or_ev *e = &evs[i];
        if (e->fno > p)
            break;
        if (e->kind == OR_DROP) {
            size_t k = 0;
            for (size_t j = 0; j < np; j++)
                if (pts[j].ts >= e->ts)
                    pts[k++] = pts[j];
            np = k;
            continue;
        }
        if (e->sid != sid)
            continue;
        if (e->kind == OR_ROW) {
            bool found = false;
            for (size_t j = 0; j < np; j++) {
                if (pts[j].ts == e->ts) {
                    pts[j].val = e->val;
                    found = true;
                    break;
                }
            }
            if (!found) {
                if (np == cap) {
                    cap = cap ? cap * 2 : 64;
                    pts = realloc(pts, cap * sizeof *pts);
                    if (!pts)
                        abort();
                }
                pts[np++] = (or_pt){.ts = e->ts, .val = e->val};
            }
        } else if (e->kind == OR_DELETE || e->kind == OR_REPLACE) {
            size_t k = 0;
            for (size_t j = 0; j < np; j++)
                if (pts[j].ts < e->ts || pts[j].ts >= e->end)
                    pts[k++] = pts[j];
            np = k;
            if (e->kind == OR_REPLACE) {
                if (np + e->count > cap) {
                    while (cap < np + e->count)
                        cap = cap ? cap * 2 : 64;
                    pts = realloc(pts, cap * sizeof *pts);
                    if (!pts)
                        abort();
                }
                for (size_t j = 0; j < e->count; j++)
                    pts[np++] = (or_pt){.ts = e->ts + (int64_t)j * e->step, .val = e->val + (double)j};
            }
        }
    }
    if (np > 1)
        qsort(pts, np, sizeof *pts, cmp_or_pt);
    if (np > 0) {
        out->ts = malloc(np * sizeof *out->ts);
        out->val = malloc(np * sizeof *out->val);
        if (!out->ts || !out->val)
            abort();
        for (size_t i = 0; i < np; i++) {
            out->ts[i] = pts[i].ts;
            out->val[i] = pts[i].val;
        }
        out->n = out->cap = np;
    }
    free(pts);
}

typedef struct saved_cut {
    uint64_t id, p;
    char path[PATH_MAX];
} saved_cut;

static void *cc_cut_worker(void *arg)
{
    saved_cut *cuts = arg;
    for (int i = 0; i < 8; i++) {
        usleep(22000);
        struct bk_cut_info ci = {0};
        uint64_t id = (uint64_t)(100 + i);
        int rc = bk_cut(CC_DB, CC_DIR, id, &ci);
        CHECK(rc == 0);
        if (rc == 0) {
            cuts[i].id = id;
            cuts[i].p = ci.p;
            snprintf(cuts[i].path, sizeof cuts[i].path, "%s", ci.path);
        }
    }
    return NULL;
}

static void case_concurrent(void)
{
    fresh_leader(CC_DIR, "conc_vol", 5);
    or_reset();
    atomic_store(&G_MJ.track_rows, true);
    /* lifetime 2s + 2 merge threads so merges and drops actively race bk_cut */
    CC_DB = open_leader(CC_DIR, 2, 2, NULL);

    /* Pre-populate days -6..-2 on s4 (and baseline on s2, s3) so drops and replaces have rich data */
    for (int d = -6; d <= -2; d++) {
        CHECK(put_f64(CC_DB, 4, T0 + d * DAY_MS + 1000, 1000, 20, (double)(1000 + d)) == 0);
        or_ev e = {.kind = OR_REPLACE, .fno = tl_last_wait, .sid = 4,
                   .ts = T0 + d * DAY_MS + 1000, .end = T0 + d * DAY_MS + 21000,
                   .val = (double)(1000 + d), .step = 1000, .count = 20};
        or_push(&e);
    }
    CHECK(eng_flush(CC_DB) == 0);

    saved_cut cuts[8];
    memset(cuts, 0, sizeof cuts);
    atomic_store(&cc_stop, false);

    pthread_t tw1, tw2, td, tc;
    CHECK(pthread_create(&tw1, NULL, cc_small_writer, NULL) == 0);
    CHECK(pthread_create(&tw2, NULL, cc_replace_writer, NULL) == 0);
    CHECK(pthread_create(&td, NULL, cc_drop_writer, NULL) == 0);
    CHECK(pthread_create(&tc, NULL, cc_cut_worker, cuts) == 0);

    pthread_join(tc, NULL);
    atomic_store(&cc_stop, true);
    pthread_join(tw1, NULL);
    pthread_join(tw2, NULL);
    pthread_join(td, NULL);
    atomic_store(&G_MJ.track_rows, false);

    /* Snapshot & sort the complete oracle event stream (all threads joined) */
    if (NOR > 1)
        qsort(OR, NOR, sizeof *OR, cmp_or_ev);

    /* Verify every cut taken while writers/mergers/replaces/drops raced it */
    for (int i = 0; i < 8; i++) {
        CHECK(cuts[i].id != 0);
        if (!cuts[i].id)
            continue;
        struct bk_cut_man man = {0};
        CHECK(bk_cut_verify(cuts[i].path, &man) == 0);
        CHECK(man.p == cuts[i].p);
        check_wal_upto_p(cuts[i].path, &man);
        bk_cut_man_free(&man);

        eng *ro = NULL;
        CHECK(open_ro(cuts[i].path, &ro) == 0 && ro != NULL);
        if (ro) {
            for (uint32_t s = 0; s < 5; s++) {
                row_vec got, exp;
                CHECK(query_all(ro, s, &got) == 0);
                oracle_state_at(s, cuts[i].p, OR, NOR, &exp);
                if (got.n != exp.n) {
                    fprintf(stderr, "  conc cut %d (P=%" PRIu64 ") s%u: got %zu rows, want %zu\n",
                            i, cuts[i].p, s, got.n, exp.n);
                    fails++;
                } else {
                    for (size_t j = 0; j < got.n; j++) {
                        if (got.ts[j] != exp.ts[j] || got.val[j] != exp.val[j]) {
                            fprintf(stderr, "  conc cut %d (P=%" PRIu64 ") s%u[%zu]: got (%" PRId64 ",%.1f) want (%" PRId64 ",%.1f)\n",
                                    i, cuts[i].p, s, j, got.ts[j], got.val[j], exp.ts[j], exp.val[j]);
                            fails++;
                            break;
                        }
                    }
                }
                rv_free(&got);
                rv_free(&exp);
            }
            eng_close(ro);
        }
        CHECK(bk_release(CC_DIR, cuts[i].id) == 0);
    }

    eng_close(CC_DB);
    CC_DB = NULL;
    printf("  concurrent: 8 cuts verified exact against oracle under live writers/mergers/replaces/drops OK\n");
}

/* ---- cases 4 & 5: EC .ec parts cut + EC GC backup pin (gated on TSDB_EC) ---- */

#ifdef TSDB_EC
#define EC_K 2
#define EC_M 1
#define EC_NST 3

static cold_ops EC_OPS;
static _Atomic uint64_t EC_EPOCH = 1;
static uint64_t ec_epoch_fn(void *arg, uint32_t vol) { (void)arg, (void)vol; return atomic_load(&EC_EPOCH); }
static uint64_t ec_sv_fn(void *c) { (void)c; return 7; }
static int ec_del_gc(void *ctx, const uint8_t oid[16], unsigned pos, uint64_t epoch, uint64_t mk_pos)
{
    if (mk_pos == 0 || epoch == 0)
        return TSDB_ERR_INVALID;
    return coldops_dir.del(ctx, oid, pos, epoch, COLD_DEL_MKGC);
}

typedef struct ec_env {
    char root[PATH_MAX + 64], dir[PATH_MAX + 96], st[EC_NST][PATH_MAX + 96];
    tier_settings set;
} ec_env;

static void ec_env_init(ec_env *E, const char *name)
{
    memset(E, 0, sizeof *E);
    char rbuf[PATH_MAX + 64];
    snprintf(rbuf, sizeof rbuf, "%s/%s", S, name);
    snprintf(E->root, sizeof E->root, "%s", rbuf);
    snprintf(E->dir, sizeof E->dir, "%s/v0", rbuf);
    sh("rm -rf '%s' && mkdir -p '%s'", rbuf, E->dir);
    for (int i = 0; i < EC_NST; i++) {
        snprintf(E->st[i], sizeof E->st[i], "%s/st%d", rbuf, i);
        CHECK(mkdir(E->st[i], 0755) == 0);
        uint8_t id[16];
        CHECK(chunk_store_init(E->st[i], NULL, id) == 0);
    }
    E->set = (tier_settings){.k = EC_K, .m = EC_M, .grace_s = 30 * 86400, .keep_s = 3600, .coarse_s = 86400,
                             .cache_mb = 16, .force_s = 3600, .wait_max_s = 1};
    EC_OPS = coldops_dir;
    EC_OPS.stripe_version = ec_sv_fn;
    EC_OPS.del_gc = ec_del_gc;
}

static void ec_make_cluster_vol(const ec_env *E, int ns)
{
    tsdb_options o;
    opts_of(&o, 0, 0);
    eng *db = NULL;
    CHECK(eng_open(E->dir, &o, &db) == 0 && db != NULL);
    for (int i = 0; db && i < ns; i++) {
        char nm[16];
        uint32_t id = 0;
        snprintf(nm, sizeof nm, "s%d", i);
        CHECK(eng_series(db, nm, TSDB_FLOAT64, &id) == 0);
    }
    if (db)
        eng_close(db);
    int fd = open(E->dir, O_RDONLY | O_DIRECTORY);
    CHECK(fd >= 0 && meta_require(fd, true, META_REQ_CLUSTER | META_REQ_REPLICA | META_REQ_EC) == 0);
    if (fd >= 0)
        close(fd);
    char mp[PATH_MAX + 128];
    snprintf(mp, sizeof mp, "%s/META", E->dir);
    FILE *mf = fopen(mp, "a");
    CHECK(mf != NULL);
    if (mf) {
        fputs("volume=0\nvolume_uuid=6a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6a\n", mf);
        fclose(mf);
    }
}

static int ec_open_leader(const ec_env *E, uint64_t lead_epoch, int lifetime, mock_jr *mj, struct jr_ops *jops,
                          tier **tp, eng **dbp)
{
    atomic_store(&EC_EPOCH, lead_epoch);
    char spec[4 * PATH_MAX];
    snprintf(spec, sizeof spec, "k=%d,m=%d,cache_mb=16,dirs=%s:%s:%s,grace_s=%lld",
             EC_K, EC_M, E->st[0], E->st[1], E->st[2], 30LL * 86400);
    setenv("TSDB_TEST_TIER", spec, 1);
    setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
    atomic_store(&ecgc_test_manual, true);
    int rc = tier_open(E->dir, NULL, tp);
    unsetenv("TSDB_TEST_TIER");
    unsetenv("TSDB_TEST_TIER_I_KNOW");
    if (rc)
        return rc;
    ecsettle_tier_quiesce(*tp);
    atomic_store(&eckeep_test_pause, true);

    tsdb_options o;
    opts_of(&o, 0, lifetime);
    tier_attach at = {.ops = &EC_OPS, .make = coldops_dir_make, .epoch = ec_epoch_fn,
                      .lead_epoch = lead_epoch, .settings = &E->set};
    tier_want_attach(*tp, 0, &at);
    rc = eng_open_leader(E->dir, &o, dbp);
    tier_want(NULL, 0);
    if (rc) {
        tier_put(*tp);
        *tp = NULL;
        return rc;
    }
    *jops = (struct jr_ops){.ctx = mj, .admit = mj_admit, .ship = mj_ship, .wait = mj_wait,
                            .bytes = mj_bytes, .synced = mj_synced};
    rc = eng_leader_attach(*dbp, jops);
    if (rc == 0) {
        eng_leader_commit(*dbp, eng_wal_durable_fno(*dbp));
        eng_leader_replay_floor(*dbp, eng_wal_durable_fno(*dbp) + 1);
    }
    return rc;
}

/* Opens a scratch copy of a cluster EC cut directory under the live tier (cluster tiers do not allow
 * read_only=1 on a writer's tier; copying keeps cut_dir untouched so bk_cut_verify remains valid). */
static int ec_open_cut_check(const ec_env *E, tier *t, const char *cut_dir, const char *tag, eng **dbp)
{
    char copy[PATH_MAX + 128];
    snprintf(copy, sizeof copy, "%s/chk_%s", E->root, tag);
    sh("rm -rf '%s' && cp -a '%s' '%s'", copy, cut_dir, copy);
    tsdb_options o;
    opts_of(&o, 0, 0);
    tier_attach at = {.ops = &EC_OPS, .make = coldops_dir_make, .epoch = ec_epoch_fn, .settings = &E->set};
    tier_want_attach(t, 0, &at);
    int rc = eng_open(copy, &o, dbp);
    tier_want(NULL, 0);
    return rc;
}

static int ec_count_chunks_oid(const ec_env *E, const uint8_t oid[16])
{
    char hex[33];
    chunk_oid_hex(oid, hex);
    int n = 0;
    for (int s = 0; s < EC_NST; s++) {
        char p[PATH_MAX + 128];
        snprintf(p, sizeof p, "%s/s0", E->st[s]);
        DIR *d = opendir(p);
        struct dirent *e;
        while (d && (e = readdir(d)))
            if (strstr(e->d_name, hex) != NULL && strncmp(e->d_name, "tmp", 3) != 0)
                n++;
        if (d)
            closedir(d);
    }
    return n;
}

static int ec_settle_key_manual(eng *db, tier *t, int64_t key, uint8_t oid_out[16], int *npos_out)
{
    part *p = NULL;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        if (db->parts[i]->partition == key && !atomic_load(&db->parts[i]->ec)) {
            p = db->parts[i];
            part_ref(p);
            break;
        }
    pthread_mutex_unlock(&db->lock);
    if (!p)
        return TSDB_ERR_NOTFOUND;
    chunk_geom g;
    CHECK(chunk_geom_derive(&g, EC_K, EC_M, p->map_len) == 0);
    if (npos_out)
        *npos_out = (int)(g.k + g.m);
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
    uint64_t ep = coldvol_epoch(tier_cold(db));
    if (ep == 0)
        ep = 1;
    r.writer_epoch = ep;
    if (db->ec_cluster) {
        r.stripe_version = 7;
        r.ppos = eng_wal_durable_fno(db);
        if (r.ppos == 0)
            r.ppos = 1;
    }
    r.settle_ms = eng_now_ms(db);
    snprintf(r.source, sizeof r.source, "%s", p->name);
    r.nsums = chunk_sums_total(&g);
    r.sums = malloc(r.nsums * sizeof *r.sums);
    CHECK(chunk_be_see_epoch(tier_backend(t), db->tier_vol, ep) == 0);
    CHECK(chunk_be_put_object(tier_backend(t), db->tier_vol, tier_vuuid(db), r.oid, &g, ep, p->map, ~0u, r.sums) == 0);

    char tmp[96], ecname[96];
    CHECK(ec_index_write(db, p, &r, tmp) == 0);
    snprintf(ecname, sizeof ecname, "%.*s.ec", (int)(strlen(p->name) - 5), p->name);
    part *ecp = NULL;
    CHECK(part_open_ec(db, tmp, ecname, &ecp) == 0 && ecp != NULL);
    int rc = TSDB_ERR_IO;
    if (ecp) {
        CHECK(part_set_pending(ecp, tmp) == 0);
        if (db->ppos)
            CHECK(ppos_set(db, ecname, r.ppos) == 0);
        part *srcs[1] = {p};
        part *outs[1] = {ecp};
        rc = ec_swap_commit(db, srcs, outs, 1);
        part_unref(ecp);
    }
    if (oid_out)
        memcpy(oid_out, r.oid, 16);
    part_unref(p);
    free(r.sums);
    return rc;
}

typedef struct pin_state {
    atomic_bool pinned[4];
} pin_state;

static bool test_pinned_cb(void *ctx, uint32_t volume)
{
    pin_state *ps = ctx;
    return volume < 4 && atomic_load(&ps->pinned[volume]);
}

static pin_state *MID_PIN_PS;
static atomic_int mid_pin_fired;
static void mid_pin_after_del(tier *t, unsigned pos)
{
    (void)t;
    if (pos == 0 && MID_PIN_PS && atomic_fetch_add(&mid_pin_fired, 1) == 0)
        atomic_store(&MID_PIN_PS->pinned[0], true);
}

typedef struct drain_ctx {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    bool entered;
    bool release;
    union { atomic_bool exited; uint64_t exited_word_; };
} drain_ctx;

static bool drain_pinned_cb(void *ctx, uint32_t volume)
{
    (void)volume;
    drain_ctx *d = ctx;
    pthread_mutex_lock(&d->mu);
    d->entered = true;
    pthread_cond_broadcast(&d->cv);
    while (!d->release)
        pthread_cond_wait(&d->cv, &d->mu);
    pthread_mutex_unlock(&d->mu);
    atomic_store(&d->exited, true);
    return true;
}

static void *drain_caller_thread(void *arg)
{
    (void)arg;
    (void)ecgc_volume_pinned(0);
    return NULL;
}

static void *drain_releaser_thread(void *arg)
{
    drain_ctx *d = arg;
    usleep(20000);
    pthread_mutex_lock(&d->mu);
    d->release = true;
    pthread_cond_broadcast(&d->cv);
    pthread_mutex_unlock(&d->mu);
    return NULL;
}

static void case_ec_cut(void)
{
    meta_cluster_open_allow(true);
    ec_env E;
    ec_env_init(&E, "ec_cut");
    ec_make_cluster_vol(&E, 2);

    mock_jr mj = {0};
    struct jr_ops jops = {0};
    tier *t = NULL;
    eng *db = NULL;
    CHECK(ec_open_leader(&E, 2, 60, &mj, &jops, &t, &db) == 0 && db != NULL);
    if (!db)
        return;

    /* Day 0 & Day 1: write, flush, settle into .ec parts. Day 2: young part + unflushed WAL tail. */
    CHECK(put_f64(db, 0, 0 * DAY_MS + 1000, 1000, 500, 10.0) == 0);
    CHECK(put_f64(db, 0, 1 * DAY_MS + 1000, 1000, 500, 1000.0) == 0);
    CHECK(eng_flush(db) == 0);
    uint8_t oid0[16], oid1[16];
    CHECK(ec_settle_key_manual(db, t, 0, oid0, NULL) == 0);
    CHECK(ec_settle_key_manual(db, t, 1, oid1, NULL) == 0);
    CHECK(put_f64(db, 1, 2 * DAY_MS + 1000, 1000, 40, 2000.0) == 0); /* young .part */
    CHECK(put_f64(db, 1, 2 * DAY_MS + 90000, 1000, 6, 3000.0) == 0); /* unflushed WAL */

    pin_state ps = {0};
    atomic_store(&ps.pinned[0], true);
    ecgc_set_pinned_cb(test_pinned_cb, &ps);

    struct bk_cut_info ci = {0};
    ci.epoch = 2;
    CHECK(bk_cut(db, E.dir, 11, &ci) == 0);
    CHECK(ci.nec == 2 && ci.nparts >= 1 && ci.nsegs >= 1);

    struct bk_cut_man man = {0};
    CHECK(bk_cut_verify(ci.path, &man) == 0);
    check_wal_upto_p(ci.path, &man);
    size_t nec_seen = 0;
    bool has_ppos = false;
    for (size_t i = 0; i < man.nfiles; i++) {
        const struct bk_cut_file *f = &man.files[i];
        if (f->kind == BK_FILE_EC) {
            nec_seen++;
            CHECK(f->ppos > 0 && f->ppos <= man.p);
            CHECK((f->flags & BK_FF_XXH64) != 0);
            char lp[PATH_MAX + 256], cp[PATH_MAX + 256];
            snprintf(lp, sizeof lp, "%s/%s", E.dir, f->name);
            snprintf(cp, sizeof cp, "%s/%s", ci.path, f->name);
            struct stat st_l, st_c;
            CHECK(lstat(lp, &st_l) == 0 && lstat(cp, &st_c) == 0);
            CHECK(st_l.st_dev == st_c.st_dev && st_l.st_ino == st_c.st_ino); /* hard-linked .ec! */
        }
        if (f->kind == BK_FILE_PPOS)
            has_ppos = true;
    }
    CHECK(nec_seen == 2 && has_ppos);
    bk_cut_man_free(&man);

    /* Drop day 0 and overwrite day 2 on live volume while pinned */
    CHECK(eng_drop_before(db, 1 * DAY_MS) == 0);
    CHECK(put_f64(db, 1, 2 * DAY_MS + 90000, 1000, 6, 9999.0) == 0);

    /* Open cut image with shared tier and verify all rows across .ec + young part + WAL match P */
    eng *ro = NULL;
    CHECK(ec_open_cut_check(&E, t, ci.path, "ec_cut", &ro) == 0 && ro != NULL);
    if (ro) {
        row_vec rv;
        CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 1000 && rv.val[0] == 10.0 && rv.val[500] == 1000.0);
        rv_free(&rv);
        CHECK(query_all(ro, 1, &rv) == 0 && rv.n == 46 && rv.val[0] == 2000.0 && rv.val[40] == 3000.0);
        rv_free(&rv);
        eng_close(ro);
    }
    CHECK(bk_cut_verify(ci.path, NULL) == 0);

    ecgc_set_pinned_cb(NULL, NULL);
    CHECK(bk_release(E.dir, 11) == 0);
    eng_close(db);
    tier_put(t);
    printf("  ec_cut: .ec parts hard-linked, PPOS recorded, read-only open verified OK\n");
}

static void case_ec_pin(void)
{
    meta_cluster_open_allow(true);
    atomic_store(&ecgc_test_orphan_grace_ms, 0);

    /* A. Cluster EC leader: backup pin blocks MK_GC (retired + orphan) and resumes on unpin (kills gcunderpin) */
    {
        ec_env E;
        ec_env_init(&E, "ec_pin_cluster");
        ec_make_cluster_vol(&E, 2);

        uint8_t oid_orph[16], oid_ret[16];
        static uint8_t junk[200000];
        memset(junk, 0x5a, sizeof junk);

        /* Epoch 1: write an orphan object directly to chunk stores (unreferenced by any .ec or WAL) */
        mock_jr mj = {0};
        struct jr_ops jops = {0};
        tier *t = NULL;
        eng *db = NULL;
        CHECK(ec_open_leader(&E, 1, 0, &mj, &jops, &t, &db) == 0 && db != NULL);
        if (db) {
            chunk_geom g;
            CHECK(chunk_geom_derive(&g, EC_K, EC_M, sizeof junk) == 0);
            uint64_t *sums = malloc(chunk_sums_total(&g) * sizeof *sums);
            chunk_random(oid_orph, 16);
            CHECK(chunk_be_see_epoch(tier_backend(t), 0, 1) == 0);
            CHECK(chunk_be_put_object(tier_backend(t), 0, tier_vuuid(db), oid_orph, &g, 1, junk, ~0u, sums) == 0);
            free(sums);
            eng_close(db);
            tier_put(t);
            db = NULL, t = NULL;
        }

        /* Epoch 2: settle day 0, take backup cut, pin volume 0, drop day 0 on live volume */
        memset(&mj, 0, sizeof mj);
        CHECK(ec_open_leader(&E, 2, 0, &mj, &jops, &t, &db) == 0 && db != NULL);
        if (db) {
            CHECK(chunk_be_see_epoch(tier_backend(t), 0, 2) == 0);
            CHECK(put_f64(db, 0, 0 * DAY_MS + 1000, 1000, 400, 42.0) == 0);
            CHECK(put_f64(db, 0, 1 * DAY_MS + 1000, 1000, 400, 84.0) == 0);
            CHECK(eng_flush(db) == 0);
            int npos_ret = 0;
            CHECK(ec_settle_key_manual(db, t, 0, oid_ret, &npos_ret) == 0 && npos_ret > 0);

            pin_state ps = {0};
            atomic_store(&ps.pinned[0], true);
            ecgc_set_pinned_cb(test_pinned_cb, &ps);
            CHECK(ecgc_volume_pinned(0) == true);
            CHECK(ecgc_volume_pinned(1) == false);

            struct bk_cut_info ci = {0};
            CHECK(bk_cut(db, E.dir, 21, &ci) == 0);

            /* Drop day 0 -> oid_ret is retired and immediately past obsolete_part_lifetime_s (0) */
            CHECK(eng_drop_before(db, 1 * DAY_MS) == 0);

            /* Run multiple GC rounds while pinned: ZERO MK_GC markers, ALL chunks preserved */
            for (int r = 0; r < 3; r++)
                ecgc_tier_work(t);
            CHECK(atomic_load(&mj.mkgc_appends) == 0);
            CHECK(ec_count_chunks_oid(&E, oid_ret) == npos_ret);
            CHECK(ec_count_chunks_oid(&E, oid_orph) == EC_NST);

            /* Cut image MUST still read day 0 cleanly because pin protected oid_ret's chunks! */
            eng *ro = NULL;
            CHECK(ec_open_cut_check(&E, t, ci.path, "ec_pin", &ro) == 0 && ro != NULL);
            if (ro) {
                row_vec rv;
                CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 800 && rv.val[0] == 42.0);
                rv_free(&rv);
                eng_close(ro);
            }

            /* Unpin and release cut -> next GC round emits MK_GC and collects BOTH retired and orphan chunks */
            CHECK(bk_release(E.dir, 21) == 0);
            atomic_store(&ps.pinned[0], false);
            CHECK(ecgc_volume_pinned(0) == false);
            ecgc_tier_work(t);
            CHECK(atomic_load(&mj.mkgc_appends) > 0);
            CHECK(ec_count_chunks_oid(&E, oid_ret) == 0);
            CHECK(ec_count_chunks_oid(&E, oid_orph) == 0);
            CHECK(ecgcmk_pending_count(db) == 0);

            ecgc_set_pinned_cb(NULL, NULL);
            eng_close(db);
            tier_put(t);
        }
    }

    /* B. Single-server EC tier: pin suppresses queued delete AND open orphan sweep; unpin resumes both */
    {
        ec_env E;
        ec_env_init(&E, "ec_pin_single");
        char spec[4 * PATH_MAX];
        snprintf(spec, sizeof spec, "k=%d,m=%d,cache_mb=16,dirs=%s:%s:%s", EC_K, EC_M, E.st[0], E.st[1], E.st[2]);

        uint8_t oid_orph[16], oid_ret[16];
        int npos_sret = 0;
        static uint8_t junk[200000];
        memset(junk, 0x77, sizeof junk);

        pin_state ps = {0};
        atomic_store(&ps.pinned[0], true);
        ecgc_set_pinned_cb(test_pinned_cb, &ps);

        setenv("TSDB_TEST_TIER", spec, 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        atomic_store(&ecgc_test_manual, true);
        tier *t = NULL;
        CHECK(tier_open(E.dir, NULL, &t) == 0 && t != NULL);
        unsetenv("TSDB_TEST_TIER");
        unsetenv("TSDB_TEST_TIER_I_KNOW");
        if (t) {
            ecsettle_tier_quiesce(t);
            atomic_store(&eckeep_test_pause, true);
            tsdb_options o;
            opts_of(&o, 0, 0);
            eng *db = NULL;
            tier_want(t, 0);
            CHECK(eng_open(E.dir, &o, &db) == 0 && db != NULL);
            tier_want(NULL, 0);
            if (db) {
                uint32_t sid = 0;
                CHECK(eng_series(db, "s0", TSDB_FLOAT64, &sid) == 0);
                CHECK(put_f64(db, sid, 0 * DAY_MS + 1000, 1000, 400, 1.0) == 0);
                CHECK(eng_flush(db) == 0);
                CHECK(ec_settle_key_manual(db, t, 0, oid_ret, &npos_sret) == 0 && npos_sret > 0);
                /* Put orphan object */
                chunk_geom g;
                CHECK(chunk_geom_derive(&g, EC_K, EC_M, sizeof junk) == 0);
                uint64_t *sums = malloc(chunk_sums_total(&g) * sizeof *sums);
                chunk_random(oid_orph, 16);
                CHECK(chunk_be_see_epoch(tier_backend(t), 0, 1) == 0);
                CHECK(chunk_be_put_object(tier_backend(t), 0, tier_vuuid(db), oid_orph, &g, 1, junk, ~0u, sums) == 0);
                free(sums);
                /* Drop day 0 and purge into delete queue while pinned */
                CHECK(eng_drop_before(db, 1 * DAY_MS) == 0);
                graveyard_purge(db, false);
                ecgc_tier_work(t);
                CHECK(ec_count_chunks_oid(&E, oid_ret) == npos_sret); /* still pinned! */
                CHECK(ec_count_chunks_oid(&E, oid_orph) == EC_NST);
                eng_close(db);
            }
            tier_put(t);
        }

        /* Reopen while pinned: open orphan sweep must be skipped */
        setenv("TSDB_TEST_TIER", spec, 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        atomic_store(&ecgc_test_manual, true);
        t = NULL;
        CHECK(tier_open(E.dir, NULL, &t) == 0 && t != NULL);
        unsetenv("TSDB_TEST_TIER");
        unsetenv("TSDB_TEST_TIER_I_KNOW");
        if (t) {
            ecsettle_tier_quiesce(t);
            atomic_store(&eckeep_test_pause, true);
            tsdb_options o;
            opts_of(&o, 0, 0);
            eng *db = NULL;
            tier_want(t, 0);
            CHECK(eng_open(E.dir, &o, &db) == 0 && db != NULL);
            tier_want(NULL, 0);
            if (db) {
                ecgc_counters c;
                ecgc_get_counters(t, &c);
                CHECK(c.sweeps_skipped >= 1 && c.swept == 0);
                graveyard_purge(db, false);
                ecgc_tier_work(t);
                CHECK(ec_count_chunks_oid(&E, oid_ret) == npos_sret);
                CHECK(ec_count_chunks_oid(&E, oid_orph) == EC_NST);

                /* Unpin: queued retired object deletes immediately; reopen sweep collects orphan */
                atomic_store(&ps.pinned[0], false);
                ecgc_tier_work(t);
                graveyard_purge(db, false);
                CHECK(ec_count_chunks_oid(&E, oid_ret) == 0);
                eng_close(db);
            }
            tier_put(t);
        }

        /* Final reopen unpinned: orphan sweep queues and deletes oid_orph */
        setenv("TSDB_TEST_TIER", spec, 1);
        setenv("TSDB_TEST_TIER_I_KNOW", "1", 1);
        atomic_store(&ecgc_test_manual, true);
        t = NULL;
        CHECK(tier_open(E.dir, NULL, &t) == 0 && t != NULL);
        unsetenv("TSDB_TEST_TIER");
        unsetenv("TSDB_TEST_TIER_I_KNOW");
        if (t) {
            ecsettle_tier_quiesce(t);
            atomic_store(&eckeep_test_pause, true);
            tsdb_options o;
            opts_of(&o, 0, 0);
            eng *db = NULL;
            tier_want(t, 0);
            CHECK(eng_open(E.dir, &o, &db) == 0 && db != NULL);
            tier_want(NULL, 0);
            if (db) {
                ecgc_tier_work(t);
                CHECK(ec_count_chunks_oid(&E, oid_orph) == 0);
                eng_close(db);
            }
            tier_put(t);
        }
        ecgc_set_pinned_cb(NULL, NULL);
    }

    /* C. Mid-round backup pin stops remaining stripe deletes & MK_GC_DONE mid-flight; unpin completes them */
    {
        ec_env E;
        ec_env_init(&E, "ec_pin_midround");
        ec_make_cluster_vol(&E, 2);

        mock_jr mj = {0};
        struct jr_ops jops = {0};
        tier *t = NULL;
        eng *db = NULL;
        CHECK(ec_open_leader(&E, 2, 0, &mj, &jops, &t, &db) == 0 && db != NULL);
        if (db) {
            /* Write enough rows so chunk_geom_derive uses full k=2, m=1 (3 chunks across 3 positions) */
            CHECK(put_f64(db, 0, 0 * DAY_MS + 1000, 1000, 12000, 11.0) == 0);
            CHECK(put_f64(db, 0, 1 * DAY_MS + 1000, 1000, 100, 22.0) == 0);
            CHECK(eng_flush(db) == 0);
            uint8_t oid_mid[16];
            int npos_mid = 0;
            CHECK(ec_settle_key_manual(db, t, 0, oid_mid, &npos_mid) == 0 && npos_mid >= 2);

            pin_state ps = {0};
            MID_PIN_PS = &ps;
            atomic_store(&mid_pin_fired, 0);
            ecgc_set_pinned_cb(test_pinned_cb, &ps);
            ecgc_test_after_del = mid_pin_after_del;

            CHECK(eng_drop_before(db, 1 * DAY_MS) == 0);
            /* Starts unpinned -> commits MK_GC_RETIRED, deletes pos 0, then hook sets pinned[0] = true mid-loop! */
            ecgc_tier_work(t);
            CHECK(atomic_load(&mid_pin_fired) == 1);
            CHECK(ec_count_chunks_oid(&E, oid_mid) == npos_mid - 1); /* remaining positions MUST NOT be deleted! */
            CHECK(ecgcmk_pending_count(db) == 1);                    /* MK_GC_DONE MUST NOT be emitted while pinned! */

            /* Further GC rounds while pinned must make zero progress */
            ecgc_tier_work(t);
            CHECK(ec_count_chunks_oid(&E, oid_mid) == npos_mid - 1);
            CHECK(ecgcmk_pending_count(db) == 1);

            /* Unpin -> remaining positions deleted and MK_GC_DONE committed */
            ecgc_test_after_del = NULL;
            MID_PIN_PS = NULL;
            atomic_store(&ps.pinned[0], false);
            ecgc_tier_work(t);
            CHECK(ec_count_chunks_oid(&E, oid_mid) == 0);
            CHECK(ecgcmk_pending_count(db) == 0);

            ecgc_set_pinned_cb(NULL, NULL);
            eng_close(db);
            tier_put(t);
        }
    }

    /* D. ecgc_set_pinned_cb(NULL, NULL) drains in-flight callbacks before returning (teardown UAF guard) */
    if (ecgc_mutant != GC_MUT_UNDERPIN) {
        drain_ctx dc = {.mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER};
        atomic_store(&dc.exited, false);
        ecgc_set_pinned_cb(drain_pinned_cb, &dc);
        pthread_t tc, tr;
        CHECK(pthread_create(&tc, NULL, drain_caller_thread, NULL) == 0);
        pthread_mutex_lock(&dc.mu);
        while (!dc.entered)
            pthread_cond_wait(&dc.cv, &dc.mu);
        pthread_mutex_unlock(&dc.mu);
        CHECK(pthread_create(&tr, NULL, drain_releaser_thread, &dc) == 0);
        /* Must block until drain_pinned_cb finishes and sets dc.exited */
        ecgc_set_pinned_cb(NULL, NULL);
        CHECK(atomic_load(&dc.exited) == true);
        pthread_join(tc, NULL);
        pthread_join(tr, NULL);
        pthread_cond_destroy(&dc.cv);
        pthread_mutex_destroy(&dc.mu);
    }

    printf("  ec_pin: cluster MK_GC + single-server GC/sweep + mid-round pin + drain OK\n");
}
#else
static void case_ec_cut(void) { printf("  ec_cut: skipped (built without TSDB_EC)\n"); }
static void case_ec_pin(void) { printf("  ec_pin: skipped (built without TSDB_EC)\n"); }
#endif

/* ---- case 6: crashfs power-loss sweep at every step of bk_cut and bk_release ---- */

#ifdef __linux__
static void ack(const char *f, const char *what)
{
    int fd = open(f, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0)
        _exit(5);
    if (write(fd, what, strlen(what)) < 0 || fsync(fd) != 0)
        _exit(5);
    close(fd);
}

static int child_cut(const char *vdir, const char *ackf)
{
    eng *db = open_leader(vdir, 0, 480, NULL);
    if (put_f64(db, 3, T0 + 3000000, 1000, 4, 77.0) != 0)
        _exit(6);
    ack(ackf, "w");
    struct bk_cut_info ci = {0};
    if (bk_cut(db, vdir, 42, &ci) != 0)
        _exit(7);
    ack(ackf, "c");
    exit(0); /* exit (not _exit) runs crashfs's CRASHFS_AT_EXIT destructor */
}

static int child_rel(const char *vdir, const char *ackf)
{
    if (bk_release(vdir, 42) != 0)
        _exit(8);
    ack(ackf, "r");
    exit(0);
}

static int run_crash_child(const char *mode, const char *root, const char *vdir, const char *ackf, int warmup, int seed)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0", getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        char w[16], sd[16], t0[32];
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        snprintf(t0, sizeof t0, "%" PRId64, T0);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", root, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            if (!getenv("BK_CHILD_STDERR"))
                dup2(null, 2);
            close(null);
        }
        execl(SELF, "test_bkcut", mode, vdir, ackf, t0, MUTANT ? MUTANT : (char *)NULL, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static void case_power(void)
{
    if (access(SHIM, R_OK) != 0) {
        if (getenv("TSDB_REQUIRE_CRASHFS")) {
            fprintf(stderr, "power: missing %s with TSDB_REQUIRE_CRASHFS set\n", SHIM);
            fails++;
        } else {
            printf("  power: skipped (no %s)\n", SHIM);
        }
        return;
    }

    char tmpl_root[PATH_MAX + 32], tmpl_vdir[PATH_MAX + 64];
    char work_root[PATH_MAX + 32], work_vdir[PATH_MAX + 64], ackf[PATH_MAX + 32];
    char cut_final[PATH_MAX + 96], cut_tmp[PATH_MAX + 96];
    snprintf(tmpl_root, sizeof tmpl_root, "%s/pwr_tmpl", S);
    snprintf(tmpl_vdir, sizeof tmpl_vdir, "%s/v1", tmpl_root);
    snprintf(work_root, sizeof work_root, "%s/pwr_work", S);
    snprintf(work_vdir, sizeof work_vdir, "%s/v1", work_root);
    snprintf(ackf, sizeof ackf, "%s/pwr.ack", S);
    snprintf(cut_final, sizeof cut_final, "%s.bk-42", work_vdir);
    snprintf(cut_tmp, sizeof cut_tmp, "%s.bk-42.tmp", work_vdir);

    /* Build template volume */
    sh("rm -rf '%s' && mkdir -p '%s'", tmpl_root, tmpl_vdir);
    {
        tsdb_options o;
        opts_of(&o, 0, 480);
        eng *db = NULL;
        CHECK(eng_open(tmpl_vdir, &o, &db) == 0 && db != NULL);
        for (int i = 0; i < 4; i++) {
            char nm[16];
            uint32_t id = 0;
            snprintf(nm, sizeof nm, "s%d", i);
            CHECK(eng_series(db, nm, TSDB_FLOAT64, &id) == 0);
        }
        eng_close(db);
        mark_replica(tmpl_vdir);

        db = open_leader(tmpl_vdir, 0, 480, NULL);
        CHECK(put_f64(db, 0, T0, 1000, 10, 1.0) == 0);
        CHECK(eng_flush(db) == 0);
        CHECK(put_f64(db, 1, T0 + 100000, 1000, 32, 20.0) == 0);
        CHECK(put_f64(db, 2, T0 + 200000, 1000, 5, 50.0) == 0);
        eng_close(db);
    }

    /* Phase 1: power loss at every step of bk_cut */
    int cut_crashes = 0, cut_wholes = 0, cut_cleaned = 0;
    bool done_cut = false;
    int f0 = fails;
    for (int k = 0; k < 2000 && !done_cut && fails == f0; k++) {
        sh("rm -rf '%s' && cp -a '%s' '%s'", work_root, tmpl_root, work_root);
        unlink(ackf);
        int code = run_crash_child("--child-cut", work_root, work_vdir, ackf, k, k * 37 + 1);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        if (code == 99)
            cut_crashes++;
        else
            done_cut = true;

        char a[8] = {0};
        int afd = open(ackf, O_RDONLY);
        if (afd >= 0) {
            (void)!read(afd, a, sizeof a - 1);
            close(afd);
        }
        if (strchr(a, 'c'))
            CHECK(exists(cut_final));
        if (exists(cut_final)) {
            /* Atomic rename invariant: whenever final dir exists, it MUST be 100% whole and verifiable! */
            CHECK(bk_cut_verify(cut_final, NULL) == 0);
            eng *ro = NULL;
            CHECK(open_ro(cut_final, &ro) == 0 && ro != NULL);
            if (ro) {
                row_vec rv;
                CHECK(query_all(ro, 0, &rv) == 0 && rv.n == 10);
                rv_free(&rv);
                CHECK(query_all(ro, 1, &rv) == 0 && rv.n == 32);
                rv_free(&rv);
                CHECK(query_all(ro, 2, &rv) == 0 && rv.n == 5);
                rv_free(&rv);
                CHECK(query_all(ro, 3, &rv) == 0 && rv.n == 4);
                rv_free(&rv);
                eng_close(ro);
            }
            cut_wholes++;
        }

        bool had_leftover = exists(cut_final) || exists(cut_tmp);
        /* Reopen live volume: keeps live data intact and leaves the neighbouring .bk-42 / .bk-42.tmp alone (an open
         * deletes nothing beside the database); bk_cleanup_stale, which tsdbd's volume manager runs, removes them. */
        tsdb_options o;
        opts_of(&o, 0, 480);
        eng *db = NULL;
        CHECK(eng_open(work_vdir, &o, &db) == 0 && db != NULL);
        CHECK(!had_leftover || exists(cut_final) || exists(cut_tmp)); /* the open removed nothing */
        CHECK(bk_cleanup_stale(work_root, "v1") == 0);
        CHECK(!exists(cut_final));
        CHECK(!exists(cut_tmp));
        if (db) {
            if (had_leftover)
                cut_cleaned++;
            row_vec rv;
            CHECK(query_all(db, 0, &rv) == 0 && rv.n == 10);
            rv_free(&rv);
            CHECK(query_all(db, 1, &rv) == 0 && rv.n == 32);
            rv_free(&rv);
            CHECK(query_all(db, 3, &rv) == 0);
            if (strchr(a, 'w'))
                CHECK(rv.n == 4);
            rv_free(&rv);
            eng_close(db);
        }
    }
    CHECK(done_cut && cut_crashes > 0 && cut_wholes > 0 && cut_cleaned > 0);

    /* Phase 2: power loss at every step of bk_release */
    char rel_tmpl_root[PATH_MAX + 32], rel_tmpl_vdir[PATH_MAX + 64];
    snprintf(rel_tmpl_root, sizeof rel_tmpl_root, "%s/pwr_rel_tmpl", S);
    snprintf(rel_tmpl_vdir, sizeof rel_tmpl_vdir, "%s/v1", rel_tmpl_root);
    sh("rm -rf '%s' && cp -a '%s' '%s'", rel_tmpl_root, tmpl_root, rel_tmpl_root);
    {
        eng *db = open_leader(rel_tmpl_vdir, 0, 480, NULL);
        struct bk_cut_info ci = {0};
        CHECK(bk_cut(db, rel_tmpl_vdir, 42, &ci) == 0);
        eng_close(db);
    }

    int rel_crashes = 0;
    bool done_rel = false;
    int f1 = fails;
    for (int k = 0; k < 500 && !done_rel && fails == f1; k++) {
        sh("rm -rf '%s' && cp -a '%s' '%s'", work_root, rel_tmpl_root, work_root);
        unlink(ackf);
        int code = run_crash_child("--child-rel", work_root, work_vdir, ackf, k, k * 41 + 3);
        CHECK(code == 99 || code == 0);
        if (code != 99 && code != 0)
            break;
        if (code == 99)
            rel_crashes++;
        else
            done_rel = true;

        char a[8] = {0};
        int afd = open(ackf, O_RDONLY);
        if (afd >= 0) {
            (void)!read(afd, a, sizeof a - 1);
            close(afd);
        }
        if (strchr(a, 'r'))
            CHECK(!exists(cut_final));

        /* Reopen live volume cleans up any partially-removed cut dir and leaves live volume untouched */
        tsdb_options o;
        opts_of(&o, 0, 480);
        eng *db = NULL;
        CHECK(eng_open(work_vdir, &o, &db) == 0 && db != NULL);
        CHECK(bk_cleanup_stale(work_root, "v1") == 0);
        CHECK(!exists(cut_final));
        CHECK(!exists(cut_tmp));
        if (db) {
            row_vec rv;
            CHECK(query_all(db, 0, &rv) == 0 && rv.n == 10);
            rv_free(&rv);
            CHECK(query_all(db, 1, &rv) == 0 && rv.n == 32);
            rv_free(&rv);
            CHECK(query_all(db, 2, &rv) == 0 && rv.n == 5);
            rv_free(&rv);
            eng_close(db);
        }
    }
    CHECK(done_rel && rel_crashes > 0);
    printf("  power: bk_cut (%d crashes, %d whole, %d cleaned) + bk_release (%d crashes) OK\n",
           cut_crashes, cut_wholes, cut_cleaned, rel_crashes);
}
#else
static void case_power(void) { printf("  power: skipped (crashfs is Linux only)\n"); }
#endif

/* ---- main ---- */

static void apply_mutant(const char *name)
{
    if (!name || strcmp(name, "none") == 0)
        return;
    MUTANT = name;
    int bm = bk_mutant_parse(name);
    if (bm >= 0) {
        bk_mutant = bm;
        return;
    }
    int gm = ecgc_mutant_parse(name);
    if (gm >= 0) {
        ecgc_mutant = gm;
        return;
    }
    fprintf(stderr, "test_bkcut: unknown mutant '%s'\n", name);
    exit(2);
}

/* A cut left by a crash while the replica moved away is nobody's volume any more: bk_sweep_orphan_cuts removes the names
 * bk_cut makes for ANY volume number, except a cut that keep() names (a running one) and every name that is not exactly
 * `v<u32>.bkwork.bk-<u64>[.tmp]`. */
static int keep_v7_9(uint32_t vol, uint64_t id, void *ctx)
{
    (void)ctx;
    return vol == 7 && id == 9;
}

static void case_orphans(void)
{
    char root[PATH_MAX + 16];
    snprintf(root, sizeof root, "%s/orphans", S);
    sh("rm -rf '%s' && mkdir -p '%s'", root, root);
    const char *gone[] = {"v77.bkwork.bk-5", "v77.bkwork.bk-6.tmp", "v4294967295.bkwork.bk-18446744073709551615", "v3.bkwork.bk-1"};
    const char *stay[] = {"v77.bkwork.bk-old", "v77.bkwork.bk-", "v77.bkwork.bk-5x", "v77.bkwork.bk-5.tmp.x", "v77.bkwork", "v.bkwork.bk-5",
                          "v4294967296.bkwork.bk-5", "w77.bkwork.bk-5", "v77x.bkwork.bk-5", "v7.bkwork.bk-9"};
    char p[2 * PATH_MAX];
    for (size_t i = 0; i < sizeof gone / sizeof gone[0]; i++)
        sh("mkdir -p '%s/%s/sub' && echo x > '%s/%s/f'", root, gone[i], root, gone[i]);
    for (size_t i = 0; i < sizeof stay / sizeof stay[0]; i++)
        sh("mkdir -p '%s/%s' && echo x > '%s/%s/f'", root, stay[i], root, stay[i]);
    sh("echo x > '%s/v78.bkwork.bk-5'", root); /* a file of the right name is not a cut directory */
    CHECK(bk_sweep_orphan_cuts(root, keep_v7_9, NULL) == 0);
    struct stat st;
    for (size_t i = 0; i < sizeof gone / sizeof gone[0]; i++) {
        snprintf(p, sizeof p, "%s/%s", root, gone[i]);
        if (stat(p, &st) == 0) {
            fprintf(stderr, "orphan cut %s was not removed\n", gone[i]);
            CHECK(0);
        }
    }
    for (size_t i = 0; i < sizeof stay / sizeof stay[0]; i++) {
        snprintf(p, sizeof p, "%s/%s/f", root, stay[i]);
        if (stat(p, &st) != 0) {
            fprintf(stderr, "%s must stay\n", stay[i]);
            CHECK(0);
        }
    }
    snprintf(p, sizeof p, "%s/v78.bkwork.bk-5", root);
    CHECK(stat(p, &st) == 0);
    CHECK(bk_sweep_orphan_cuts(root, keep_v7_9, NULL) == 0); /* idempotent */
    CHECK(bk_sweep_orphan_cuts("/nonexistent-dir-for-test", NULL, NULL) == 0);
    sh("rm -rf '%s'", root);
}

int main(int argc, char **argv)
{
    T0 = ((int64_t)time(NULL) * 1000LL / 3600000LL - 24) * 3600000LL;
    if (realpath(argv[0], SELF) == NULL)
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    const char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");

#ifdef __linux__
    if (argc >= 5 && (!strcmp(argv[1], "--child-cut") || !strcmp(argv[1], "--child-rel"))) {
        T0 = strtoll(argv[4], NULL, 10);
        if (argc >= 6 && argv[5][0])
            apply_mutant(argv[5]);
        return !strcmp(argv[1], "--child-cut") ? child_cut(argv[2], argv[3]) : child_rel(argv[2], argv[3]);
    }
#endif

    const char *scratch = "/tmp";
    const char *only = NULL;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            apply_mutant(argv[++i]);
        else if (!strcmp(argv[i], "--only") && i + 1 < argc)
            only = argv[++i];
        else
            scratch = argv[i];
    }

    snprintf(S, sizeof S, "%s/test-bkcut.XXXXXX", scratch);
    if (!mkdtemp(S)) {
        perror("mkdtemp");
        return 2;
    }
    printf("test_bkcut%s%s:\n", MUTANT ? " --mutant " : "", MUTANT ? MUTANT : "");

    if (!only || !strcmp(only, "basic"))
        case_basic();
    if (!only || !strcmp(only, "isolation"))
        case_isolation();
    if (!only || !strcmp(only, "concurrent"))
        case_concurrent();
    if (!only || !strcmp(only, "ec_cut"))
        case_ec_cut();
    if (!only || !strcmp(only, "ec_pin"))
        case_ec_pin();
    if (!only || !strcmp(only, "orphans"))
        case_orphans();
    if (!only || !strcmp(only, "power"))
        case_power();

    free(OR);
    sh("rm -rf '%s'", S);
    if (fails) {
        fprintf(stderr, "test_bkcut: %d failure(s)\n", fails);
        return 1;
    }
    printf("test_bkcut: ALL PASSED\n");
    return 0;
}
