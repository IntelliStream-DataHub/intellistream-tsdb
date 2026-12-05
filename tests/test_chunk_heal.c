/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The directory backend with stores missing, damaged or replaced (src/chunkstore.c, src/chunkheal.c, src/chunkread.c;
 * docs/design-cluster-data.md §5.5, §5.9, E15, E55).
 *
 *  - open degraded: one or two of six stores missing, with another id, with a damaged META, failing with EIO: the
 *    backend opens when min_up are UP, each store's state and the one log line per down store are right, every object
 *    reads back byte-exact; fewer than min_up is UNAVAILABLE naming them; another owner (BUSY) and one store reached
 *    twice never become DOWN, they fail the open;
 *  - reads with every set of up to m stores down are exact for every object (k' < k and k' = 1 included), with more
 *    down they are UNAVAILABLE and never CORRUPT (E15), and with chunks really lost CORRUPT;
 *  - heal: a chunk deleted, truncated, emptied, or with a flipped byte in a cell (scrub only), the header, the sums
 *    table or the footer is rebuilt bit for bit, the report counts are exact, a second heal does nothing; below the
 *    fence it is refused and the rebuilt chunk keeps the epoch the object was written at;
 *  - what heal must not do: rebuild from fewer than k' positions (unrecoverable, unavailable), write when the
 *    survivors are not one encoding, bring back an object the caller deleted (k' = 1: a copy decodes by itself, only
 *    `live` knows), rebuild the remains of an object deleted while the store was away;
 *  - replace: a store removed from disk is replaced at a new path, its EPOCH holds the fence before any chunk, the
 *    objects are whole again with the new store alone holding its positions (two other stores down afterwards),
 *    reads in the middle of the fill go around what the new store lacks; attach of a store that was away fills what
 *    was written meanwhile;
 *  - power loss (crashfs) at every step of a heal and of a replace: a chunk is its old image or the whole new one, the
 *    new store holds no chunk before its fence, and a second run completes;
 *  - threads: a heal against readers and a writer (for tsan).
 *
 *   test_chunk_heal [DIR]             DIR is the scratch directory of the other tests
 *   test_chunk_heal --quick           coarser power-loss sweeps
 *   test_chunk_heal --mutant NAME     plants heal_noverify | heal_epoch0 | replace_late | open_busy_down | open_id_up |
 *                                     heal_kminus1 | heal_resurrect | heal_count_target | settle_up_always: must fail
 */
#include "internal.h"
#include "chunk.h"
#include "chunk_priv.h"

#ifndef TSDB_EC
#include <stdio.h>
int main(void)
{
    printf("test_chunk_heal: SKIPPED (this build has no erasure codec: it is x86-64 only)\n");
    return 0;
}
#else
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

/* paths are built into buffers that are far larger than any the test makes */
#pragma GCC diagnostic ignored "-Wformat-truncation"

#define VOL 1u
#define NST 6
#define MAXO 8
static const uint8_t VU[16] = {0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77, 0x77};

static int failures;
static FILE *ERR;
static int devnull = -1;
#define CHECK(cond)                                                                           \
    do {                                                                                      \
        if (!(cond)) {                                                                        \
            fprintf(ERR ? ERR : stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            if (++failures > 60)                                                              \
                exit(1);                                                                      \
        }                                                                                     \
    } while (0)

static char S[PATH_MAX], SELF[PATH_MAX], SHIM[PATH_MAX + 32];
static bool quick;
static pid_t main_pid;
static bool keep_on_fail = true;

static uint64_t rng = 0x243f6a8885a308d3ull;
static uint64_t rnd(void)
{
    rng ^= rng >> 12, rng ^= rng << 25, rng ^= rng >> 27;
    return rng * 0x2545f4914f6cdd1dull;
}

static void sh(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void sh(const char *fmt, ...)
{
    char cmd[PATH_MAX * 3];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof cmd, fmt, ap);
    va_end(ap);
    if (system(cmd) != 0)
        fprintf(ERR ? ERR : stderr, "(command failed: %s)\n", cmd);
}

static void fresh(const char *tag, char *out, size_t cap)
{
    snprintf(out, cap, "%s/%s", S, tag);
    sh("rm -rf '%s'; mkdir -p '%s'", out, out);
}

/* The library's log lines go to /dev/null, except while a test captures them. */
static int saved_err = -1;
static void cap_start(const char *file)
{
    saved_err = dup(2);
    int fd = open(file, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0)
        dup2(fd, 2), close(fd);
}
static void cap_end(void)
{
    if (saved_err >= 0) {
        dup2(saved_err, 2);
        close(saved_err);
        saved_err = -1;
    }
}
static int cap_count(const char *file, const char *needle)
{
    FILE *f = fopen(file, "r");
    char line[1024];
    int n = 0;
    while (f && fgets(line, sizeof line, f))
        n += strstr(line, needle) != NULL;
    if (f)
        fclose(f);
    return n;
}

/* ---------------------------------------------------------------- files */
static uint8_t *slurp(const char *path, size_t *n)
{
    FILE *f = fopen(path, "rb");
    if (!f)
        return NULL;
    fseek(f, 0, SEEK_END);
    long len = ftell(f);
    fseek(f, 0, SEEK_SET);
    uint8_t *b = malloc(len > 0 ? (size_t)len : 1);
    if (!b || (len > 0 && fread(b, 1, (size_t)len, f) != (size_t)len)) {
        fclose(f);
        free(b);
        return NULL;
    }
    fclose(f);
    *n = (size_t)len;
    return b;
}

static void spit(const char *path, const uint8_t *b, size_t n)
{
    FILE *f = fopen(path, "wb");
    if (f) {
        if (n)
            fwrite(b, 1, n, f);
        fclose(f);
    }
}

typedef struct img {
    char name[64];
    uint8_t *b;
    size_t n;
} img;
typedef struct imgs {
    img *v;
    int n;
} imgs;

static void imgs_take(imgs *s, const char *store)
{
    char d[PATH_MAX + 64];
    snprintf(d, sizeof d, "%s/s%u", store, VOL);
    DIR *dir = opendir(d);
    struct dirent *e;
    memset(s, 0, sizeof *s);
    while (dir && (e = readdir(dir))) {
        size_t l = strlen(e->d_name);
        if (l < 7 || strcmp(e->d_name + l - 6, ".chunk") != 0)
            continue;
        s->v = realloc(s->v, (size_t)(s->n + 1) * sizeof *s->v);
        img *i = &s->v[s->n++];
        snprintf(i->name, sizeof i->name, "%s", e->d_name);
        char p[3 * PATH_MAX];
        snprintf(p, sizeof p, "%s/%s", d, e->d_name);
        i->b = slurp(p, &i->n);
    }
    if (dir)
        closedir(dir);
}

static void imgs_free(imgs *s)
{
    for (int i = 0; i < s->n; i++)
        free(s->v[i].b);
    free(s->v);
    memset(s, 0, sizeof *s);
}

/* How many of the images are not, byte for byte, the file of that name in the store's volume directory. */
static int imgs_diff(const imgs *s, const char *store)
{
    int bad = 0;
    for (int i = 0; i < s->n; i++) {
        char p[3 * PATH_MAX];
        snprintf(p, sizeof p, "%s/s%u/%s", store, VOL, s->v[i].name);
        size_t n = 0;
        uint8_t *b = slurp(p, &n);
        bad += !(b && n == s->v[i].n && memcmp(b, s->v[i].b, n) == 0);
        free(b);
    }
    return bad;
}

static int count_chunks(const char *store)
{
    imgs s;
    imgs_take(&s, store);
    int n = s.n;
    imgs_free(&s);
    return n;
}

enum { D_DELETE, D_TRUNC, D_EMPTY, D_CELL, D_HEADER, D_SUMS, D_FOOTER, D_KINDS };
static const char *dname[D_KINDS] = {"deleted", "truncated", "emptied", "cell flipped", "header flipped",
                                     "sums table flipped", "footer flipped"};

static void damage(const char *path, int kind)
{
    size_t n = 0;
    uint8_t *b = slurp(path, &n);
    if (!b)
        return;
    chunk_hdr h;
    memset(&h, 0, sizeof h);
    (void)chunk_hdr_decode(b, &h);
    switch (kind) {
    case D_DELETE: unlink(path); break;
    case D_TRUNC: spit(path, b, n - 7); break;
    case D_EMPTY: spit(path, b, 0); break;
    case D_CELL: b[CHUNK_HDR_BYTES + 1] ^= 0x5a; spit(path, b, n); break;
    case D_HEADER: b[20] ^= 0x5a; spit(path, b, n); break;
    case D_SUMS: b[CHUNK_HDR_BYTES + h.chunk_len + 1] ^= 0x5a; spit(path, b, n); break;
    case D_FOOTER: b[n - 3] ^= 0x5a; spit(path, b, n); break;
    }
    free(b);
}

/* ---------------------------------------------------------------- the world: six stores and some objects */
typedef struct obj {
    chunk_geom g;
    uint8_t oid[16];
    uint8_t *data;
} obj;

typedef struct world {
    char dir[PATH_MAX + 32];
    char path[NST][PATH_MAX + 64];
    uint8_t ids[NST * 16];
    chunk_backend *be;
    obj o[MAXO];
    int no;
} world;

static int place(const uint8_t oid[16], unsigned pos) { return (int)((xxh64(oid, 16, 0) + pos) % NST); }

static int pos_on(const obj *o, int store)
{
    for (unsigned p = 0; p < chunk_npos(&o->g); p++)
        if (place(o->oid, p) == store)
            return (int)p;
    return -1;
}

static void chunk_file(const world *w, const obj *o, int store, char *out, size_t cap)
{
    char hex[33];
    chunk_oid_hex(o->oid, hex);
    snprintf(out, cap, "%s/s%u/o%s.%d.chunk", w->path[store], VOL, hex, pos_on(o, store));
}

static int world_open(world *w, unsigned down_mask, int min_up, const uint8_t *ids)
{
    const char *pp[NST];
    for (int i = 0; i < NST; i++)
        pp[i] = down_mask >> i & 1 ? NULL : w->path[i];
    chunk_be_opts o = {.min_up = min_up};
    return chunk_be_open2(&w->be, pp, NST, ids ? ids : w->ids, &o);
}

static void world_close(world *w)
{
    chunk_be_close(w->be);
    w->be = NULL;
}

static void obj_make(obj *o, unsigned k, unsigned m, uint32_t cell, uint64_t len)
{
    memset(o, 0, sizeof *o);
    CHECK(chunk_geom_make(&o->g, k, m, cell, len) == 0);
    chunk_random(o->oid, 16);
    o->data = malloc((size_t)len);
    for (uint64_t i = 0; i < len; i++)
        o->data[i] = (uint8_t)(rnd() >> 29);
}

static int put_obj(chunk_backend *be, const obj *o, uint64_t epoch, unsigned mask)
{
    return chunk_be_put_object(be, VOL, VU, o->oid, &o->g, epoch, o->data, mask, NULL);
}

/* Six stores, the backend open, six objects (4+2 with three and nine and two stripes, k' = 2, k' = 1, k' = 3) at epoch 3,
 * the fence then at 5. */
static void world_build(world *w, const char *tag)
{
    memset(w, 0, sizeof *w);
    fresh(tag, w->dir, sizeof w->dir);
    for (int i = 0; i < NST; i++) {
        snprintf(w->path[i], sizeof w->path[i], "%s/st%d", w->dir, i);
        CHECK(chunk_store_init(w->path[i], NULL, w->ids + 16 * i) == 0);
    }
    CHECK(world_open(w, 0, NST, NULL) == 0);
    obj_make(&w->o[0], 4, 2, 64, 64 * 4 * 3 + 17);
    obj_make(&w->o[1], 4, 2, 100, 100 * 9);
    obj_make(&w->o[2], 2, 2, 64, 100);
    obj_make(&w->o[3], 1, 2, 64, 50);
    obj_make(&w->o[4], 3, 2, 32, 32 * 7 + 5);
    obj_make(&w->o[5], 4, 2, 50, 50 * 4 * 2);
    w->no = 6;
    CHECK(chunk_be_see_epoch(w->be, VOL, 3) == 0);
    for (int i = 0; i < w->no; i++)
        CHECK(put_obj(w->be, &w->o[i], 3, ~0u) == 0);
    CHECK(chunk_be_see_epoch(w->be, VOL, 5) == 0);
}

static void world_free(world *w)
{
    if (w->be)
        world_close(w);
    for (int i = 0; i < w->no; i++)
        free(w->o[i].data);
}

static int read_obj(chunk_backend *be, const obj *o, uint8_t *buf)
{
    chunk_obj *ob = NULL;
    int rc = chunk_obj_open(be, VOL, VU, o->oid, NULL, NULL, &ob);
    if (rc)
        return rc;
    rc = chunk_obj_read(ob, 0, o->g.len, buf, 0, NULL);
    chunk_obj_close(ob);
    return rc;
}

/* The read's answer must be exact bytes, or the one error E15 allows for the case (never wrong bytes, never lost). */
static bool read_is(chunk_backend *be, const obj *o, int want)
{
    uint8_t *buf = malloc((size_t)o->g.len);
    int rc = read_obj(be, o, buf);
    bool ok = rc == want && (rc != 0 || memcmp(buf, o->data, (size_t)o->g.len) == 0);
    free(buf);
    return ok;
}

static bool reads_exact(chunk_backend *be, const world *w)
{
    for (int i = 0; i < w->no; i++)
        if (!read_is(be, &w->o[i], 0))
            return false;
    return true;
}

static int expect_down(const obj *o, unsigned mask)
{
    int down = 0;
    for (unsigned p = 0; p < chunk_npos(&o->g); p++)
        down += mask >> place(o->oid, p) & 1;
    return down <= o->g.m ? 0 : TSDB_ERR_UNAVAILABLE;
}

/* ---------------------------------------------------------------- open with stores down */
static void test_open_degraded(void)
{
    enum { K_MISSING, K_OTHER_ID, K_DAMAGED, K_IOERR, KINDS };
    static const int want_state[KINDS] = {CHUNK_STORE_DOWN_MISSING, CHUNK_STORE_DOWN_OTHER_ID, CHUNK_STORE_DOWN_DAMAGED,
                                          CHUNK_STORE_DOWN_IOERR};
    int runs = 0;
    for (int kind = 0; kind < KINDS; kind++)
        for (int nbad = 0; nbad <= 3; nbad++) {
            if (kind == K_IOERR && nbad > 1)
                continue; /* the hook fails the first readdir of the first store that has a volume */
            world w;
            world_build(&w, "open");
            world_close(&w);
            int bad[3] = {kind == K_IOERR ? 0 : 1, 4, 3};
            uint8_t ids2[NST * 16];
            memcpy(ids2, w.ids, sizeof ids2);
            unsigned mask = 0;
            for (int b = 0; b < nbad; b++) {
                mask |= 1u << bad[b];
                char p[PATH_MAX + 96];
                if (kind == K_MISSING)
                    sh("rm -rf '%s'", w.path[bad[b]]);
                else if (kind == K_OTHER_ID)
                    ids2[16 * bad[b]] ^= 0x01;
                else if (kind == K_DAMAGED) {
                    snprintf(p, sizeof p, "%s/META", w.path[bad[b]]);
                    spit(p, (const uint8_t *)"damaged", 7);
                }
            }
            if (kind == K_IOERR && nbad)
                chunk_fault_readdir = 1;
            char logf[PATH_MAX + 64];
            snprintf(logf, sizeof logf, "%s/open.log", S);
            cap_start(logf);
            int rc = world_open(&w, 0, NST - 2, ids2);
            cap_end();
            chunk_fault_readdir = 0;
            if (nbad <= 2) {
                CHECK(rc == 0);
                if (rc == 0) {
                    for (int i = 0; i < NST; i++)
                        CHECK(chunk_be_store_state(w.be, i) == ((mask >> i & 1) ? want_state[kind] : CHUNK_STORE_UP));
                    CHECK(chunk_be_store_state(w.be, NST) == -1);
                    CHECK(cap_count(logf, chunk_store_state_name(want_state[kind])) == nbad); /* one line per down store */
                    CHECK(reads_exact(w.be, &w)); /* with up to m down, every object */
                }
            } else {
                CHECK(rc == TSDB_ERR_UNAVAILABLE); /* below min_up: refused, the down stores are named */
                CHECK(cap_count(logf, "3 of 6") + cap_count(logf, "3 are needed") + cap_count(logf, "needed") >= 1);
                world_close(&w);
                w.be = NULL;
                CHECK(world_open(&w, 0, 3, ids2) == 0); /* the caller that allows three down gets E15's answers */
                for (int i = 0; i < w.no; i++)
                    CHECK(read_is(w.be, &w.o[i], expect_down(&w.o[i], mask)));
            }
            if (rc == 0 || nbad > 2)
                world_close(&w);
            w.be = NULL;
            world_free(&w);
            runs++;
        }
    printf("  open degraded: %d runs (stores missing, with another id, a damaged META, EIO: states, log lines, min_up, reads)\n", runs);
}

static void test_open_refusals(void)
{
    world w;
    world_build(&w, "refuse");
    /* BUSY: another owner of a store (here this process, which holds the flock): two owners would let EPOCH go back,
     * so the open fails even when the caller would accept every store down */
    chunk_backend *b2 = NULL;
    const char *pp[NST];
    for (int i = 0; i < NST; i++)
        pp[i] = w.path[i];
    chunk_be_opts o0 = {.min_up = 0};
    CHECK(chunk_be_open2(&b2, pp, NST, w.ids, &o0) == CHUNK_ERR_BUSY);
    CHECK(reads_exact(w.be, &w)); /* and the first owner is unharmed */
    world_close(&w);
    /* one store reached twice: its copy has the same id */
    sh("cp -a '%s' '%s/copy'", w.path[0], w.dir);
    char cp[PATH_MAX + 64];
    snprintf(cp, sizeof cp, "%s/copy", w.dir);
    const char *two[2] = {w.path[0], cp};
    CHECK(chunk_be_open2(&b2, two, 2, NULL, &o0) == TSDB_ERR_INVALID);
    /* min_up 0 with every path missing: opens with nothing up, reads are UNAVAILABLE and nothing is NOTFOUND */
    const char *none[2] = {NULL, "/nonexistent-dir-for-test/x"};
    CHECK(chunk_be_open2(&b2, none, 2, NULL, &o0) == 0);
    CHECK(chunk_be_store_state(b2, 0) == CHUNK_STORE_DOWN_MISSING && chunk_be_store_state(b2, 1) == CHUNK_STORE_DOWN_MISSING);
    CHECK(chunk_be_store(b2, 0) == NULL);
    chunk_be_close(b2);
    /* the strict open still fails on a named store that is not there */
    chunk_backend *b3 = NULL;
    const char *miss[2] = {w.path[1], "/nonexistent-dir-for-test/x"};
    CHECK(chunk_be_open(&b3, miss, 2, NULL) != 0);
    world_free(&w);
    printf("  open refusals: another owner and one store twice fail the open, no store up is allowed only on request\n");
}

/* ---------------------------------------------------------------- reads around down stores */
static void test_reads_down(void)
{
    world w;
    world_build(&w, "readsdown");
    world_close(&w);
    int runs = 0;
    for (unsigned mask = 0; mask < (1u << NST); mask++) {
        if (__builtin_popcount(mask) > 3)
            continue;
        CHECK(world_open(&w, mask, 0, NULL) == 0);
        for (int i = 0; i < w.no; i++) {
            CHECK(read_is(w.be, &w.o[i], expect_down(&w.o[i], mask)));
            runs++;
        }
        world_close(&w);
    }
    /* chunks really gone (not a store that is down) are lost, and say so: three positions of a 4+2 object */
    CHECK(world_open(&w, 0, NST, NULL) == 0);
    char p[3 * PATH_MAX];
    for (int s = 0; s < 3; s++) {
        chunk_file(&w, &w.o[0], s, p, sizeof p);
        unlink(p);
    }
    CHECK(read_is(w.be, &w.o[0], TSDB_ERR_CORRUPT));
    world_free(&w);
    printf("  reads: every set of up to 3 stores down, %d object reads: exact up to m down, UNAVAILABLE beyond, CORRUPT only when lost\n", runs);
}

/* ---------------------------------------------------------------- heal */
static void test_heal_damage(void)
{
    world w;
    world_build(&w, "heal");
    /* Object ids are random, so where an object with fewer positions than stores lands is too: a fixed store held
     * fewer than 4 chunks in about 3% of runs. The three 6-position objects put 3 on every store and the other three
     * 12 more over 6 stores, so the fullest store holds at least 5. */
    int t = 0;
    imgs good = {0};
    for (int s = 0; s < NST; s++) {
        imgs c;
        imgs_take(&c, w.path[s]);
        if (c.n > good.n) {
            imgs_free(&good);
            good = c;
            t = s;
        } else {
            imgs_free(&c);
        }
    }
    CHECK(good.n >= 5);
    CHECK(chunk_be_see_epoch(w.be, VOL, 7) == 0);
    int cases = 0;
    for (int kind = 0; kind < D_KINDS; kind++) {
        char p[3 * PATH_MAX];
        snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[kind % good.n].name);
        damage(p, kind);
        chunk_heal_report rep;
        chunk_heal_opts ho = {.epoch = 3};
        /* below the fence: refused, nothing written */
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == CHUNK_ERR_FENCED);
        CHECK(imgs_diff(&good, w.path[t]) == 1);
        ho.epoch = 7;
        if (kind == D_CELL) { /* a rotten cell is found by a scrub only */
            CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
            CHECK(rep.rebuilt_damaged == 0 && rep.rebuilt_missing == 0 && imgs_diff(&good, w.path[t]) == 1);
            ho.scrub = true;
        }
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
        if (rep.rebuilt_missing != (kind == D_DELETE) || rep.rebuilt_damaged != (kind != D_DELETE) ||
            rep.chunks_ok != (uint64_t)good.n - 1 || rep.objects != (uint64_t)good.n || rep.unrecoverable || rep.unavailable ||
            rep.failed || rep.not_live)
            fprintf(ERR, "  heal %s: objects %llu ok %llu missing %llu damaged %llu unrec %llu unavail %llu failed %llu\n",
                    dname[kind], (unsigned long long)rep.objects, (unsigned long long)rep.chunks_ok,
                    (unsigned long long)rep.rebuilt_missing, (unsigned long long)rep.rebuilt_damaged,
                    (unsigned long long)rep.unrecoverable, (unsigned long long)rep.unavailable,
                    (unsigned long long)rep.failed);
        CHECK(rep.rebuilt_missing == (kind == D_DELETE) && rep.rebuilt_damaged == (kind != D_DELETE));
        CHECK(rep.chunks_ok == (uint64_t)good.n - 1 && rep.objects == (uint64_t)good.n);
        CHECK(rep.unrecoverable == 0 && rep.unavailable == 0 && rep.failed == 0 && rep.not_live == 0);
        CHECK(rep.bytes == good.v[kind % good.n].n);
        CHECK(imgs_diff(&good, w.path[t]) == 0); /* bit for bit, the header's epoch (the object's, 3) included */
        /* a second heal does nothing */
        ho.scrub = true;
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
        CHECK(rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0 && rep.chunks_ok == (uint64_t)good.n && rep.bytes == 0);
        CHECK(reads_exact(w.be, &w));
        cases++;
    }
    /* a whole store's worth of damage at once, and the per-chunk repair a reader would call */
    for (int i = 0; i < good.n; i++) {
        char p[3 * PATH_MAX];
        snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[i].name);
        damage(p, i % D_KINDS);
    }
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 7, .scrub = true};
    CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
    CHECK(rep.rebuilt_missing + rep.rebuilt_damaged == (uint64_t)good.n && imgs_diff(&good, w.path[t]) == 0);
    char p[3 * PATH_MAX];
    chunk_file(&w, &w.o[1], t, p, sizeof p);
    damage(p, D_CELL);
    chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos_on(&w.o[1], t)};
    memcpy(id.vuuid, VU, 16);
    memcpy(id.oid, w.o[1].oid, 16);
    CHECK(chunk_be_repair(w.be, &id, &ho, &rep) == 0 && rep.rebuilt_damaged == 1 && imgs_diff(&good, w.path[t]) == 0);
    CHECK(chunk_be_repair(w.be, &id, &ho, &rep) == 0 && rep.chunks_ok == 1 && rep.rebuilt_damaged == 0);
    CHECK(chunk_be_heal(w.be, VOL, (t + 1) % NST, &ho, &rep) == 0); /* another store: nothing to do */
    CHECK(chunk_be_heal(w.be, VOL, NST, &ho, &rep) == TSDB_ERR_INVALID);
    imgs_free(&good);
    world_free(&w);
    printf("  heal: %d damage kinds (deleted, truncated, emptied, cell, header, sums table, footer): bit-exact, counts, fence, repeat\n", cases);
}

static int never_live(void *ctx, const uint8_t oid[16])
{
    (void)ctx, (void)oid;
    return 0;
}

static void test_heal_refusals(void)
{
    world w;
    world_build(&w, "healno");
    char p[3 * PATH_MAX];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5, .scrub = true};

    /* more than m positions lost: nothing fabricated, the answer is "lost", E15 */
    int a = place(w.o[0].oid, 0), b = place(w.o[0].oid, 1), c = place(w.o[0].oid, 2);
    imgs ia;
    imgs_take(&ia, w.path[a]);
    chunk_file(&w, &w.o[0], a, p, sizeof p);
    unlink(p);
    chunk_file(&w, &w.o[0], b, p, sizeof p);
    unlink(p);
    chunk_file(&w, &w.o[0], c, p, sizeof p);
    unlink(p);
    CHECK(chunk_be_heal(w.be, VOL, a, &ho, &rep) == 0);
    CHECK(rep.unrecoverable == 1 && rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0 && rep.failed == 0);
    chunk_file(&w, &w.o[0], a, p, sizeof p);
    CHECK(access(p, F_OK) != 0); /* nothing written */
    CHECK(read_is(w.be, &w.o[0], TSDB_ERR_CORRUPT));
    CHECK(imgs_diff(&ia, w.path[a]) == 1); /* the one file that is gone */
    imgs_free(&ia);
    /* the same with one of those stores merely away: not lost, UNAVAILABLE, and heal says so (the chunk of the store that
     * is away is put back first: it is there, only the store is not) */
    world_close(&w);
    CHECK(world_open(&w, 0, NST, NULL) == 0);
    CHECK(put_obj(w.be, &w.o[0], 5, 1u << 2) == 0); /* position 2 only, the same bytes */
    world_close(&w);
    CHECK(world_open(&w, 1u << c, 0, NULL) == 0);
    CHECK(chunk_be_heal(w.be, VOL, a, &ho, &rep) == 0);
    CHECK(rep.unavailable == 1 && rep.unrecoverable == 0 && rep.rebuilt_missing == 0);
    chunk_file(&w, &w.o[0], a, p, sizeof p);
    CHECK(access(p, F_OK) != 0);
    CHECK(read_is(w.be, &w.o[0], TSDB_ERR_UNAVAILABLE));
    world_free(&w);

    /* survivors that are not one encoding: a self-consistent chunk of other bytes at a data and at a parity position */
    for (int which = 0; which < 2; which++) {
        world v;
        world_build(&v, "healenc");
        int t = place(v.o[1].oid, 1), x = place(v.o[1].oid, which ? 5 : 0);
        chunk_file(&v, &v.o[1], t, p, sizeof p);
        unlink(p);
        unsigned pos = (unsigned)pos_on(&v.o[1], x);
        size_t len = (size_t)chunk_pos_len(&v.o[1].g, pos);
        uint8_t *junk = malloc(len);
        for (size_t i = 0; i < len; i++)
            junk[i] = (uint8_t)(rnd() >> 31);
        chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos};
        memcpy(id.vuuid, VU, 16);
        memcpy(id.oid, v.o[1].oid, 16);
        CHECK(chunk_store_put(chunk_be_store(v.be, x), &id, &v.o[1].g, 5, junk, NULL) == 0);
        free(junk);
        CHECK(chunk_be_heal(v.be, VOL, t, &ho, &rep) == 0);
        CHECK(rep.failed == 1 && rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0);
        chunk_file(&v, &v.o[1], t, p, sizeof p);
        CHECK(access(p, F_OK) != 0); /* nothing written from chunks that disagree */
        world_free(&v);
    }

    /* no resurrection. (1) k' = 4: an object deleted while a store was away leaves one chunk there; the stores that
     * were up deleted theirs, and neither attach nor heal brings the object back */
    world r;
    world_build(&r, "healdel");
    int t = place(r.o[0].oid, 3);
    world_close(&r);
    CHECK(world_open(&r, 1u << t, NST - 1, NULL) == 0);
    for (unsigned pos = 0; pos < chunk_npos(&r.o[0].g); pos++) {
        chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos};
        memcpy(id.vuuid, VU, 16);
        memcpy(id.oid, r.o[0].oid, 16);
        CHECK(chunk_be_del(r.be, &id, 5) == 0 || place(r.o[0].oid, pos) == t);
    }
    CHECK(chunk_be_attach(r.be, t, r.path[t], r.ids + 16 * t, &ho, &rep) == 0);
    CHECK(rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0 && chunk_be_store_state(r.be, t) == CHUNK_STORE_UP);
    int nfiles = 0;
    for (int s = 0; s < NST; s++) {
        chunk_file(&r, &r.o[0], s, p, sizeof p);
        nfiles += access(p, F_OK) == 0;
    }
    CHECK(nfiles == 1); /* the orphan on the store that was away, and nothing else */
    for (int s = 0; s < NST; s++) {
        if (s == t)
            continue;
        CHECK(chunk_be_heal(r.be, VOL, s, &ho, &rep) == 0);
        CHECK(rep.unrecoverable == 1); /* named by the orphan, one position of four: not rebuilt */
        chunk_file(&r, &r.o[0], s, p, sizeof p);
        CHECK(access(p, F_OK) != 0);
    }
    world_free(&r);

    /* (2) k' = 1: a copy decodes by itself, so only the caller's records can say the object is gone */
    world q;
    world_build(&q, "healdel1");
    int t1 = place(q.o[3].oid, 2), h = place(q.o[3].oid, 0);
    world_close(&q);
    CHECK(world_open(&q, 1u << t1, NST - 1, NULL) == 0);
    for (unsigned pos = 0; pos < 3; pos++) {
        chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos};
        memcpy(id.vuuid, VU, 16);
        memcpy(id.oid, q.o[3].oid, 16);
        CHECK(chunk_be_del(q.be, &id, 5) == 0 || place(q.o[3].oid, pos) == t1);
    }
    CHECK(chunk_be_attach(q.be, t1, q.path[t1], NULL, &ho, &rep) == 0);
    ho.live = NULL;
    ho.live = never_live;
    CHECK(chunk_be_heal(q.be, VOL, h, &ho, &rep) == 0);
    CHECK(rep.not_live == rep.objects && rep.objects >= 1 && rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0);
    chunk_file(&q, &q.o[3], h, p, sizeof p);
    CHECK(access(p, F_OK) != 0);
    world_free(&q);
    printf("  heal refusals: lost (CORRUPT) vs away (UNAVAILABLE), chunks of two encodings, deleted objects stay deleted\n");
}

/* ---------------------------------------------------------------- replace and attach */
typedef struct watch {
    chunk_backend *be;
    world *w;
    int store;
    uint64_t fence;
    int calls, bad, replacing_reads;
} watch;

/* The caller's `live`, used here as a probe of the moment: the new store must hold the fence before anything is made in
 * it, be REPLACING, and every object must read exactly (around what the new store lacks). */
static int probe_live(void *vctx, const uint8_t oid[16])
{
    (void)oid;
    watch *x = vctx;
    x->calls++;
    chunk_store *st = chunk_be_store(x->be, x->store);
    if (!st || chunk_store_epoch(st, VOL) < x->fence)
        x->bad++;
    if (chunk_be_store_state(x->be, x->store) != CHUNK_STORE_REPLACING)
        x->bad++;
    if (!reads_exact(x->be, x->w))
        x->bad++;
    else
        x->replacing_reads++;
    return 1;
}

static void test_replace(void)
{
    world w;
    world_build(&w, "replace");
    int t = 4;
    imgs good;
    imgs_take(&good, w.path[t]);
    world_close(&w);
    sh("rm -rf '%s'", w.path[t]);
    CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_DOWN_MISSING);
    CHECK(reads_exact(w.be, &w));
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    /* refused: an UP store is not lost; an epoch below the fence (nothing is made at the new path) */
    CHECK(chunk_be_replace(w.be, 0, np, newid, NULL, &rep) == TSDB_ERR_INVALID);
    chunk_heal_opts low = {.epoch = 3};
    CHECK(chunk_be_replace(w.be, t, np, newid, &low, &rep) == CHUNK_ERR_FENCED && access(np, F_OK) != 0);
    watch x = {.be = w.be, .w = &w, .store = t, .fence = 5};
    chunk_heal_opts ho = {.epoch = 5, .live = probe_live, .live_ctx = &x};
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(x.calls >= good.n && x.bad == 0 && x.replacing_reads == x.calls);
    CHECK(rep.rebuilt_missing == (uint64_t)good.n && rep.failed == 0 && rep.unrecoverable == 0 && rep.unavailable == 0);
    CHECK(imgs_diff(&good, np) == 0 && count_chunks(np) == good.n);
    CHECK(memcmp(chunk_store_id(chunk_be_store(w.be, t)), newid, 16) == 0);
    CHECK(chunk_store_epoch(chunk_be_store(w.be, t), VOL) == 5);
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == TSDB_ERR_INVALID); /* it is UP now */
    /* a directory that has a META is not a new store */
    CHECK(chunk_store_init(w.path[1], NULL, NULL) == TSDB_ERR_INVALID);
    world_close(&w);
    /* the new store alone holds its positions: take two others down (the new store is in the place of the old) and read */
    strcpy(w.path[t], np);
    memcpy(w.ids + 16 * t, newid, 16);
    for (int a = 0; a < NST; a++)
        for (int b = a + 1; b < NST; b++) {
            if (a == t || b == t)
                continue;
            CHECK(world_open(&w, 1u << a | 1u << b, NST - 2, NULL) == 0);
            CHECK(reads_exact(w.be, &w));
            world_close(&w);
        }
    imgs_free(&good);
    world_free(&w);
    printf("  replace: a lost store replaced at a new path: fence before the first chunk, reads go around the fill, bit-exact, alone sufficient\n");
}

static void test_attach(void)
{
    world w;
    world_build(&w, "attach");
    int t = 1;
    imgs old;
    imgs_take(&old, w.path[t]);
    world_close(&w);
    CHECK(world_open(&w, 1u << t, NST - 1, NULL) == 0);
    /* objects written while the store was away: only the positions placed elsewhere; and a fence raised meanwhile */
    obj extra[3];
    for (int i = 0; i < 3; i++) {
        obj_make(&extra[i], 4, 2, 64, 64 * 4 * 2 + (uint64_t)i * 9);
        CHECK(chunk_be_see_epoch(w.be, VOL, 6) == 0);
        unsigned mask = ~0u;
        int pt = pos_on(&extra[i], t);
        if (pt >= 0)
            mask &= ~(1u << pt);
        CHECK(put_obj(w.be, &extra[i], 6, mask) == 0);
    }
    CHECK(chunk_be_put(w.be, t, &(chunk_ident){.volume = VOL, .vuuid = {0}, .oid = {1}, .pos = 0}, &extra[0].g, 6,
                       extra[0].data, NULL) == TSDB_ERR_UNAVAILABLE); /* a put to a DOWN store is refused */
    world ew = w;
    memcpy(ew.o, extra, sizeof extra);
    ew.no = 3;
    watch x = {.be = w.be, .w = &ew, .store = t, .fence = 6};
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 6, .live = probe_live, .live_ctx = &x};
    /* a store with another id is refused, never attached */
    uint8_t wrong[16];
    memcpy(wrong, w.ids + 16 * t, 16);
    wrong[0] ^= 1;
    CHECK(chunk_be_attach(w.be, t, w.path[t], wrong, &ho, &rep) == CHUNK_ERR_STORE_ID);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_DOWN_MISSING);
    CHECK(chunk_be_attach(w.be, 0, w.path[t], NULL, &ho, &rep) == TSDB_ERR_INVALID); /* index 0 is UP */
    CHECK(chunk_be_attach(w.be, t, w.path[t], w.ids + 16 * t, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(x.bad == 0 && x.calls > 0);
    int mine = 0;
    for (int i = 0; i < 3; i++)
        mine += pos_on(&extra[i], t) >= 0;
    CHECK(rep.rebuilt_missing == (uint64_t)mine);
    CHECK(imgs_diff(&old, w.path[t]) == 0); /* what it had is untouched */
    CHECK(chunk_store_epoch(chunk_be_store(w.be, t), VOL) == 6); /* the epochs it missed */
    world_close(&w);
    /* the chunks it was given are real: take two others down and read everything */
    for (int a = 0; a < NST; a++)
        for (int b = a + 1; b < NST; b++) {
            if (a == t || b == t)
                continue;
            CHECK(world_open(&w, 1u << a | 1u << b, NST - 2, NULL) == 0);
            CHECK(reads_exact(w.be, &w) && reads_exact(w.be, &ew));
            world_close(&w);
        }
    imgs_free(&old);
    for (int i = 0; i < 3; i++)
        free(extra[i].data);
    ew.no = 0;
    world_free(&w);
    printf("  attach: a store that was away (puts refused meanwhile) is filled before it is UP, wrong id refused\n");
}

/* R13 r13-adopt: attaching a store carrying durable volume epochs into an all-NULL (DOWN_MISSING) backend must raise
 * the backend's in-memory fence BEFORE install (never silently dropping fence raises or failing with TSDB_ERR_IO when
 * zero other stores are open), and attaching a second store carrying a higher epoch must raise the first store durably
 * before install. */
static void test_attach_cluster_all_null(void)
{
    char dir[PATH_MAX], p0[PATH_MAX + 32], p1[PATH_MAX + 32];
    snprintf(dir, sizeof dir, "%s/attach_null", S);
    CHECK(mkdir(dir, 0755) == 0);
    snprintf(p0, sizeof p0, "%s/s0", dir);
    snprintf(p1, sizeof p1, "%s/s1", dir);
    uint8_t id0[16], id1[16];
    CHECK(chunk_store_init(p0, NULL, id0) == 0);
    CHECK(chunk_store_init(p1, NULL, id1) == 0);

    /* Pre-seed durable volume epochs: s0 holds vol 7 epoch 5, s1 holds vol 7 epoch 9. */
    chunk_store *s0 = NULL, *s1 = NULL;
    CHECK(chunk_store_open(p0, id0, &s0) == 0);
    CHECK(chunk_store_raise(s0, 7, 5) == 0);
    chunk_store_close(s0);
    CHECK(chunk_store_open(p1, id1, &s1) == 0);
    CHECK(chunk_store_raise(s1, 7, 9) == 0);
    chunk_store_close(s1);

    /* Open a 2-slot backend with both slots NULL (DOWN_MISSING), mirroring r13-adopt startup. */
    const char *nulls[2] = {NULL, NULL};
    chunk_backend *be = NULL;
    CHECK(chunk_be_open2(&be, nulls, 2, NULL, &(chunk_be_opts){.min_up = 0}) == 0);
    CHECK(chunk_be_epoch(be, 7) == 0);

    /* First attach (zero other open stores): must succeed and raise backend fence to 5 BEFORE install. */
    CHECK(chunk_be_attach_cluster(be, 0, p0, id0, NULL, NULL, 0) == 0);
    CHECK(chunk_be_epoch(be, 7) == 5);
    CHECK(chunk_be_promote_up(be, 0) == 0);
    CHECK(chunk_be_prepare(be, 7, 4) == CHUNK_ERR_FENCED);

    /* Second attach (slot 0 open, s1 holds higher epoch 9): must raise slot 0 durably to 9 BEFORE install. */
    CHECK(chunk_be_attach_cluster(be, 1, p1, id1, NULL, NULL, 0) == 0);
    CHECK(chunk_be_epoch(be, 7) == 9);
    CHECK(chunk_store_epoch(chunk_be_store(be, 0), 7) == 9);
    CHECK(chunk_be_promote_up(be, 1) == 0);
    CHECK(chunk_be_prepare(be, 7, 8) == CHUNK_ERR_FENCED);

    chunk_be_close(be);
    printf("  attach_cluster_all_null: fences raised before install into all-NULL backend and propagated across stores\n");
}

/* ---------------------------------------------------------------- review rounds: what a heal may not get wrong */
static int live_twice_count;
/* The first answer says "live", the second (asked just before a name is made) says a delete came in meanwhile. */
static int live_then_deleted(void *ctx, const uint8_t oid[16])
{
    (void)ctx, (void)oid;
    return ++live_twice_count == 1;
}

/* An object that really is lost (fewer than k' good positions on the stores that are UP) must not hold a replacement
 * in REPLACING for ever: the target's own absent positions are what the heal makes, never a way back for the object
 * (replace and attach). Every other store is UP, so the store ends UP and the object is counted unrecoverable. */
static void test_lost_object_settles(bool attach)
{
    world w;
    world_build(&w, attach ? "lostat" : "lostrep");
    const obj *o = &w.o[2]; /* k' = 2, m = 2: four positions */
    int t = place(o->oid, 0);
    char f[3 * PATH_MAX];
    imgs mine;
    imgs_take(&mine, w.path[t]);
    world_close(&w);
    if (!attach)
        sh("rm -rf '%s'", w.path[t]);
    else {
        chunk_file(&w, o, t, f, sizeof f);
        unlink(f); /* the store that comes back lacks it too */
    }
    for (unsigned p = 1; p <= 2; p++) { /* two of the three positions elsewhere are gone: one left, k' = 2 */
        chunk_file(&w, o, place(o->oid, p), f, sizeof f);
        CHECK(unlink(f) == 0);
    }
    CHECK(world_open(&w, attach ? 1u << t : 0, NST - 2, NULL) == 0);
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    int rc = attach ? chunk_be_attach(w.be, t, w.path[t], w.ids + 16 * t, &ho, &rep)
                    : chunk_be_replace(w.be, t, np, newid, &ho, &rep);
    CHECK(rc == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(rep.unrecoverable == 1 && rep.unavailable == 0 && rep.failed == 0);
    CHECK(read_is(w.be, o, TSDB_ERR_CORRUPT)); /* lost is lost, and never rebuilt from nothing */
    for (int i = 0; i < w.no; i++)
        if (&w.o[i] != o)
            CHECK(read_is(w.be, &w.o[i], 0));
    imgs_free(&mine);
    world_free(&w);
}

/* F3, F10: while another store is DOWN the objects only it lists were never seen, so a REPLACING store is not promoted:
 * settle says UNAVAILABLE and the state stays REPLACING (reads go around). When that store is back (attach) and then the
 * first settles again, both are UP and every object reads exactly. */
static void test_settle_waits_for_down_stores(void)
{
    world w;
    world_build(&w, "settlewait");
    int t = 4, u = 1;
    imgs good;
    imgs_take(&good, w.path[t]);
    world_close(&w);
    sh("rm -rf '%s'", w.path[t]);
    CHECK(world_open(&w, 1u << u, NST - 2, NULL) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_DOWN_MISSING || chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(chunk_be_store_state(w.be, u) != CHUNK_STORE_UP);
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == TSDB_ERR_UNAVAILABLE);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_REPLACING);
    CHECK(rep.rebuilt_missing > 0 && rep.failed == 0);
    CHECK(reads_exact(w.be, &w));
    CHECK(chunk_be_settle(w.be, t, &ho, &rep) == TSDB_ERR_UNAVAILABLE && chunk_be_store_state(w.be, t) == CHUNK_STORE_REPLACING);
    CHECK(chunk_be_attach(w.be, u, w.path[u], w.ids + 16 * u, &ho, &rep) == 0); /* a REPLACING store does not hold it back */
    CHECK(chunk_be_store_state(w.be, u) == CHUNK_STORE_UP);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_REPLACING);
    CHECK(chunk_be_settle(w.be, t, &ho, &rep) == 0 && chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(imgs_diff(&good, np) == 0 && count_chunks(np) == good.n);
    CHECK(reads_exact(w.be, &w));
    imgs_free(&good);
    world_free(&w);
}

/* F2: an I/O error while scrubbing a chunk is never "whole". One object is left, so that after the first reads (which
 * peek at a header of another store, where an error is harmless) every read of a heal with scrub is of the target's
 * chunk: from the first fault that is counted, every later one must be counted too (old code: the scrub's own errors
 * were counted as chunks_ok). A clean repair afterwards finds the chunk whole. */
static void test_scrub_eio(void)
{
    world w;
    world_build(&w, "scrubeio");
    int t = 2;
    const obj *o = NULL;
    for (int i = 0; i < w.no && !o; i++)
        if (pos_on(&w.o[i], t) >= 0 && chunk_pos_cells(&w.o[i].g, (unsigned)pos_on(&w.o[i], t)) >= 3)
            o = &w.o[i];
    CHECK(o != NULL);
    for (int i = 0; i < w.no; i++)
        if (&w.o[i] != o)
            for (int s = 0; s < NST; s++)
                if (pos_on(&w.o[i], s) >= 0) {
                    char f[3 * PATH_MAX];
                    chunk_file(&w, &w.o[i], s, f, sizeof f);
                    unlink(f);
                }
    int first = 0, counted = 0;
    for (int n = 1; n <= 40; n++) {
        chunk_heal_report rep;
        chunk_heal_opts ho = {.epoch = 5, .scrub = true};
        chunk_fault_read = n;
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
        int fired = chunk_fault_read == 0;
        chunk_fault_read = 0;
        if (!fired)
            break;
        bool seen = rep.failed + rep.rebuilt_damaged >= 1;
        CHECK(!seen || rep.chunks_ok == 0);
        counted += seen;
        if (seen && !first)
            first = n;
        if (first)
            CHECK(seen); /* a fault in the scrub is not a whole chunk */
    }
    CHECK(first > 0 && first <= 12 && counted >= 4);
    chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos_on(o, t)};
    memcpy(id.vuuid, VU, 16);
    memcpy(id.oid, o->oid, 16);
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5, .scrub = true};
    CHECK(chunk_be_repair(w.be, &id, &ho, &rep) == 0 && rep.chunks_ok == 1 && rep.failed == 0);
    world_free(&w);
}

/* F5: the caller's `live` is asked again right before a name is made: a delete that came in while the heal decoded
 * means nothing is written. F5b: a self-consistent chunk of the same object under another geometry is replaced. */
static void test_heal_last_checks(void)
{
    world w;
    world_build(&w, "lastchecks");
    int t = 3;
    const obj *o = &w.o[0];
    char p[3 * PATH_MAX];
    chunk_file(&w, o, t, p, sizeof p);
    imgs one;
    size_t n = 0;
    uint8_t *orig = slurp(p, &n);
    CHECK(orig != NULL);
    unlink(p);
    chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos_on(o, t)};
    memcpy(id.vuuid, VU, 16);
    memcpy(id.oid, o->oid, 16);
    chunk_heal_report rep;
    live_twice_count = 0;
    chunk_heal_opts ho = {.epoch = 5, .live = live_then_deleted};
    CHECK(chunk_be_repair(w.be, &id, &ho, &rep) == 0);
    CHECK(live_twice_count == 2 && rep.not_live == 1 && rep.rebuilt_missing == 0 && access(p, F_OK) != 0);
    chunk_heal_opts ho2 = {.epoch = 5};
    CHECK(chunk_be_repair(w.be, &id, &ho2, &rep) == 0 && rep.rebuilt_missing == 1);
    size_t n2 = 0;
    uint8_t *again = slurp(p, &n2);
    CHECK(again && n2 == n && memcmp(again, orig, n) == 0);
    free(again);
    (void)one;

    /* the same object and position, another cell size, whole and self-consistent, written by another world */
    world v;
    world_build(&v, "geomalt");
    obj alt = *o;
    CHECK(chunk_geom_make(&alt.g, o->g.k, o->g.m, 50, o->g.len) == 0);
    CHECK(put_obj(v.be, &alt, 5, ~0u) == 0);
    char q[3 * PATH_MAX];
    chunk_file(&v, &alt, t, q, sizeof q);
    size_t an = 0;
    uint8_t *ab = slurp(q, &an);
    CHECK(ab && an != n);
    spit(p, ab, an);
    free(ab);
    world_free(&v);
    chunk_heal_opts hs = {.epoch = 5};
    CHECK(chunk_be_heal(w.be, VOL, t, &hs, &rep) == 0);
    CHECK(rep.rebuilt_damaged == 1 && rep.failed == 0 && rep.chunks_ok + 1 + rep.rebuilt_missing >= 1);
    again = slurp(p, &n2);
    CHECK(again && n2 == n && memcmp(again, orig, n) == 0); /* the other encoding's chunk is gone */
    free(again);
    CHECK(reads_exact(w.be, &w));
    free(orig);
    world_free(&w);
}

/* F11, F10: a rebuilt chunk that landed wrong is found by the read-back: counted failed, the store stays REPLACING
 * (UNAVAILABLE), and a settle that scrubs replaces it and goes UP. */
static void test_readback_catches_bad_write(void)
{
    world w;
    world_build(&w, "readback");
    int t = 4;
    imgs good;
    imgs_take(&good, w.path[t]);
    world_close(&w);
    sh("rm -rf '%s'", w.path[t]);
    CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    chunk_fault_heal_flip = 2;
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == TSDB_ERR_UNAVAILABLE);
    chunk_fault_heal_flip = 0;
    CHECK(rep.failed == 1 && chunk_be_store_state(w.be, t) == CHUNK_STORE_REPLACING);
    CHECK(reads_exact(w.be, &w));
    ho.scrub = true;
    CHECK(chunk_be_settle(w.be, t, &ho, &rep) == 0 && chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(rep.rebuilt_damaged == 1 && rep.failed == 0);
    CHECK(imgs_diff(&good, np) == 0 && count_chunks(np) == good.n);
    imgs_free(&good);
    world_free(&w);
}

/* A store left REPLACING with every other store UP (a rebuilt chunk failed its read-back): an object that cannot be
 * read from the others is unrecoverable, not "unavailable" because the target's own absent positions read as DOWN.
 * (a) no chunk of the object is readable but the target's own is gone too; (b) every position is present but two
 * cells of one stripe are damaged, so the stripe is short of k'. */
static void test_replacing_lost_objects(void)
{
    world w;
    world_build(&w, "replost");
    int t = place(w.o[2].oid, 0);
    world_close(&w);
    sh("rm -rf '%s'", w.path[t]);
    CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
    char np[PATH_MAX + 64], f[3 * PATH_MAX];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    chunk_fault_heal_flip = 1;
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == TSDB_ERR_UNAVAILABLE);
    chunk_fault_heal_flip = 0;
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_REPLACING);
    strcpy(w.path[t], np); /* where the store is now */
    for (int which = 0; which < 2; which++) {
        const obj *o = &w.o[which ? 0 : 2];
        chunk_file(&w, o, t, f, sizeof f);
        unlink(f);
        int hit = 0;
        for (unsigned p = 0; p < chunk_npos(&o->g); p++) {
            int s = place(o->oid, p);
            if (s == t || (which && hit >= 2))
                continue;
            chunk_file(&w, o, s, f, sizeof f);
            damage(f, which ? D_CELL : D_FOOTER); /* (a) listed (the header reads), unreadable (the footer does not) */
            hit++;
        }
        chunk_ident id = {.volume = VOL, .pos = (uint16_t)pos_on(o, t)};
        memcpy(id.vuuid, VU, 16);
        memcpy(id.oid, o->oid, 16);
        chunk_heal_opts ro = {.epoch = 5};
        CHECK(chunk_be_repair(w.be, &id, &ro, &rep) == 0);
        CHECK(rep.unrecoverable == 1 && rep.unavailable == 0 && rep.rebuilt_missing == 0);
        if (!which) { /* the same through a heal of the store, whose listing does name the object */
            CHECK(chunk_be_heal(w.be, VOL, t, &ro, &rep) == 0);
            CHECK(rep.unrecoverable == 1 && rep.unavailable == 0 && rep.failed == 0);
        }
    }
    world_free(&w);
}

/* F12: a store that came back having seen a newer epoch than the backend holds: the backend takes it (a put at the
 * old epoch is fenced). F13: a copy of another index's store (same id) is not attached, nothing is written to it. */
static void test_attach_epoch_and_copy(void)
{
    world w;
    world_build(&w, "attachep");
    int t = 1;
    world_close(&w);
    chunk_store *st = NULL;
    CHECK(chunk_store_open(w.path[t], w.ids + 16 * t, &st) == 0);
    CHECK(chunk_store_raise(st, VOL, 9) == 0);
    chunk_store_close(st);
    CHECK(world_open(&w, 1u << t, NST - 1, NULL) == 0);
    CHECK(chunk_be_epoch(w.be, VOL) == 5);
    /* F13 first: a copy of store 0's directory at the DOWN index 1 */
    char cp[PATH_MAX + 64];
    snprintf(cp, sizeof cp, "%s/copy0", w.dir);
    sh("cp -a '%s' '%s'", w.path[0], cp);
    imgs before;
    imgs_take(&before, cp);
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 9};
    CHECK(chunk_be_attach(w.be, t, cp, NULL, &ho, &rep) == TSDB_ERR_INVALID);
    CHECK(chunk_be_store_state(w.be, t) != CHUNK_STORE_UP && chunk_be_store_state(w.be, t) != CHUNK_STORE_REPLACING);
    CHECK(imgs_diff(&before, cp) == 0 && count_chunks(cp) == before.n && count_chunks(w.path[t]) > 0);
    imgs_free(&before);
    /* F12: the backend acts on its own account (epoch 0: each volume's fence it holds), so the epoch it ends at is
     * the store's only if attach took it from the store */
    chunk_heal_opts own = {.epoch = 0};
    CHECK(chunk_be_attach(w.be, t, w.path[t], w.ids + 16 * t, &own, &rep) == 0);
    CHECK(chunk_be_epoch(w.be, VOL) == 9);
    obj late;
    obj_make(&late, 4, 2, 64, 64 * 4);
    CHECK(put_obj(w.be, &late, 5, ~0u) == CHUNK_ERR_FENCED);
    CHECK(put_obj(w.be, &late, 9, ~0u) == 0);
    free(late.data);
    world_free(&w);
}

/* F14: a store that failed in service reads as DOWN_IOERR, reads go around it, and it can be replaced. */
static void test_failed_store_is_down(void)
{
    world w;
    world_build(&w, "failedstore");
    int f = 3;
    chunk_store_test_fail(chunk_be_store(w.be, f));
    CHECK(chunk_be_store_state(w.be, f) == CHUNK_STORE_DOWN_IOERR);
    CHECK(chunk_be_store_state(w.be, 0) == CHUNK_STORE_UP);
    CHECK(reads_exact(w.be, &w));
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    CHECK(chunk_be_heal(w.be, VOL, f, &ho, &rep) < 0);
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_f", w.dir);
    uint8_t newid[16];
    CHECK(chunk_be_replace(w.be, f, np, newid, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, f) == CHUNK_STORE_UP && rep.failed == 0);
    CHECK(reads_exact(w.be, &w));
    world_free(&w);
}

static void test_review(void)
{
    test_lost_object_settles(false);
    test_lost_object_settles(true);
    test_settle_waits_for_down_stores();
    test_scrub_eio();
    test_heal_last_checks();
    test_readback_catches_bad_write();
    test_replacing_lost_objects();
    test_attach_epoch_and_copy();
    test_failed_store_is_down();
    printf("  review rounds: a lost object settles, settle waits for DOWN stores, scrub EIO is not whole, the last live check, "
           "geometry, read-back, attach epoch and copy, a failed store is DOWN\n");
}

/* ---------------------------------------------------------------- power loss */
static int run_child(const char *dir, const char *mode, int warmup, int seed, int t)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], wbuf[16], sd[16], tb[8];
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(wbuf, sizeof wbuf, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        snprintf(tb, sizeof tb, "%d", t);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", wbuf, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0)
            dup2(null, 1), dup2(null, 2);
        execl(SELF, "test_chunk_heal", mode, dir, tb, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

static int child_open(const char *dir, chunk_backend **be)
{
    char p[NST][PATH_MAX + 96];
    const char *pp[NST];
    for (int i = 0; i < NST; i++) {
        snprintf(p[i], sizeof p[i], "%s/st%d", dir, i);
        pp[i] = p[i];
    }
    chunk_be_opts o = {.min_up = NST - 2};
    return chunk_be_open2(be, pp, NST, NULL, &o);
}

static int child_heal(const char *dir, int t)
{
    chunk_backend *be;
    if (child_open(dir, &be) != 0)
        return 2;
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5, .scrub = true};
    int rc = chunk_be_heal(be, VOL, t, &ho, &rep);
    chunk_be_close(be);
    return rc == 0 ? 0 : 3;
}

static int child_replace(const char *dir, int t)
{
    chunk_backend *be;
    if (child_open(dir, &be) != 0)
        return 2;
    char np[PATH_MAX + 96];
    snprintf(np, sizeof np, "%s/new_t", dir);
    uint8_t id[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    int rc = chunk_be_replace(be, t, np, id, &ho, &rep);
    chunk_be_close(be);
    return rc == 0 ? 0 : 3;
}

static void sweep_heal(int stride)
{
    int steps = 0, crashes = 0;
    bool finished = false;
    for (int k = 0; k < 8000 && !finished; k += stride) {
        world w;
        world_build(&w, "sweepheal");
        int t = 3;
        imgs good, pre;
        imgs_take(&good, w.path[t]);
        world_close(&w);
        char p[3 * PATH_MAX];
        snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[0].name);
        damage(p, D_DELETE);
        snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[1].name);
        damage(p, D_CELL);
        snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[2].name);
        damage(p, D_TRUNC);
        imgs_take(&pre, w.path[t]);
        int code = run_child(w.dir, "--child-heal", k, k + 1, t);
        if (code != 0 && code != 99) {
            fprintf(ERR, "  heal power step %d: the child exited with %d\n", k, code);
            CHECK(false);
            break;
        }
        crashes += code == 99;
        steps++;
        int before = failures;
        /* every file of the store is whole (its good image) or what it was before the heal: never a torn new one */
        for (int i = 0; i < good.n; i++) {
            snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[i].name);
            size_t n = 0;
            uint8_t *b = slurp(p, &n);
            bool is_good = b && n == good.v[i].n && memcmp(b, good.v[i].b, n) == 0, was = false;
            for (int j = 0; j < pre.n && !was; j++)
                was = strcmp(pre.v[j].name, good.v[i].name) == 0 && b && n == pre.v[j].n && memcmp(b, pre.v[j].b, n) == 0;
            if (!is_good && !was && !(i == 0 && !b)) {
                fprintf(ERR, "  heal power step %d: %s is neither its old image nor the whole new one\n", k, good.v[i].name);
                CHECK(false);
            }
            free(b);
        }
        /* a second heal completes */
        CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
        chunk_heal_report rep;
        chunk_heal_opts ho = {.epoch = 5, .scrub = true};
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0 && rep.failed == 0 && rep.unrecoverable == 0);
        CHECK(imgs_diff(&good, w.path[t]) == 0 && reads_exact(w.be, &w));
        world_free(&w);
        imgs_free(&good);
        imgs_free(&pre);
        if (failures != before)
            break;
        finished = code == 0;
    }
    CHECK(finished && crashes > 10);
    printf("  heal power loss: %d fault points, a chunk is its old image or the whole new one, a second heal completes\n", steps);
}

static void sweep_replace(int stride)
{
    int steps = 0, crashes = 0, with_chunks = 0;
    bool finished = false;
    for (int k = 0; k < 8000 && !finished; k += stride) {
        world w;
        world_build(&w, "sweeprepl");
        int t = 3;
        imgs good;
        imgs_take(&good, w.path[t]);
        world_close(&w);
        sh("rm -rf '%s'", w.path[t]);
        int code = run_child(w.dir, "--child-replace", k, k + 1, t);
        if (code != 0 && code != 99) {
            fprintf(ERR, "  replace power step %d: the child exited with %d\n", k, code);
            CHECK(false);
            break;
        }
        crashes += code == 99;
        steps++;
        int before = failures;
        char np[PATH_MAX + 64];
        snprintf(np, sizeof np, "%s/new_t", w.dir);
        chunk_store *st = NULL;
        if (chunk_store_open_quiet(np, NULL, &st) == 0) {
            /* a half-made store: what chunks it has are whole, and it holds the fence before it holds any chunk */
            imgs have;
            imgs_take(&have, np);
            for (int i = 0; i < have.n; i++) {
                bool ok = false;
                for (int j = 0; j < good.n && !ok; j++)
                    ok = strcmp(good.v[j].name, have.v[i].name) == 0 && good.v[j].n == have.v[i].n &&
                         memcmp(good.v[j].b, have.v[i].b, have.v[i].n) == 0;
                if (!ok) {
                    fprintf(ERR, "  replace power step %d: %s in the new store is not a whole chunk\n", k, have.v[i].name);
                    CHECK(false);
                }
            }
            if (have.n > 0) {
                with_chunks++;
                if (chunk_store_epoch(st, VOL) < 5) {
                    fprintf(ERR, "  replace power step %d: the new store holds a chunk and EPOCH %llu below the fence\n", k,
                            (unsigned long long)chunk_store_epoch(st, VOL));
                    CHECK(false);
                }
            }
            imgs_free(&have);
            chunk_store_close(st);
        }
        /* the caller replaces again at another path */
        CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
        char np2[PATH_MAX + 64];
        snprintf(np2, sizeof np2, "%s/new_t2", w.dir);
        uint8_t id[16];
        chunk_heal_report rep;
        chunk_heal_opts ho = {.epoch = 5};
        CHECK(chunk_be_replace(w.be, t, np2, id, &ho, &rep) == 0);
        CHECK(imgs_diff(&good, np2) == 0 && reads_exact(w.be, &w));
        world_free(&w);
        imgs_free(&good);
        if (failures != before)
            break;
        finished = code == 0;
    }
    CHECK(finished && crashes > 10 && with_chunks > 0);
    printf("  replace power loss: %d fault points, a half-made store has whole chunks and its fence first, a second replace completes\n", steps);
}

static void test_crashfs(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  power loss: skipped (no %s)\n", SHIM);
        return;
    }
    sweep_heal(quick ? 6 : 1);
    sweep_replace(quick ? 6 : 1);
}

/* ---------------------------------------------------------------- threads */
typedef struct th {
    world *w;
    atomic_int stop;
    atomic_long errors, reads;
    obj *extra;
    int nextra;
    union { atomic_int written; uint64_t written_word_; };
} th;

static void *th_reader(void *arg)
{
    th *t = arg;
    uint8_t *buf = malloc(4096);
    while (!atomic_load(&t->stop))
        for (int i = 0; i < t->w->no && !atomic_load(&t->stop); i++) {
            const obj *o = &t->w->o[i];
            int rc = read_obj(t->w->be, o, buf);
            atomic_fetch_add(&t->reads, 1);
            if (rc != 0 || memcmp(buf, o->data, (size_t)o->g.len) != 0)
                atomic_fetch_add(&t->errors, 1);
        }
    free(buf);
    return NULL;
}

static void *th_writer(void *arg)
{
    th *t = arg;
    for (int i = 0; i < t->nextra; i++) {
        if (put_obj(t->w->be, &t->extra[i], 5, ~0u) != 0)
            atomic_fetch_add(&t->errors, 1);
        atomic_fetch_add(&t->written, 1);
    }
    return NULL;
}

static void test_threads(void)
{
    world w;
    world_build(&w, "threads");
    int t = 0;
    imgs good;
    imgs_take(&good, w.path[t]);
    th s;
    memset(&s, 0, sizeof s);
    s.w = &w;
    s.nextra = quick ? 20 : 60;
    s.extra = calloc((size_t)s.nextra, sizeof *s.extra);
    for (int i = 0; i < s.nextra; i++)
        obj_make(&s.extra[i], 4, 2, 64, 64 * 4 * 2 + 5);
    pthread_t rt[3], wt;
    for (int i = 0; i < 3; i++)
        CHECK(pthread_create(&rt[i], NULL, th_reader, &s) == 0);
    CHECK(pthread_create(&wt, NULL, th_writer, &s) == 0);
    chunk_heal_opts ho = {.epoch = 5, .scrub = true};
    int rounds = 0;
    while (atomic_load(&s.written) < s.nextra && rounds < 200) {
        for (int i = 0; i < good.n; i++) { /* damage, then heal against the readers and the writer */
            char p[3 * PATH_MAX];
            snprintf(p, sizeof p, "%s/s%u/%s", w.path[t], VOL, good.v[i].name);
            if ((i + rounds) % 3 == 0)
                damage(p, (i + rounds) % D_KINDS);
        }
        chunk_heal_report rep;
        CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0); /* a put in flight may be rebuilt twice or look short: only the end counts */
        rounds++;
    }
    pthread_join(wt, NULL);
    atomic_store(&s.stop, 1);
    for (int i = 0; i < 3; i++)
        pthread_join(rt[i], NULL);
    chunk_heal_report rep;
    CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0 && rep.failed == 0 && rep.unrecoverable == 0 && rep.unavailable == 0);
    CHECK(imgs_diff(&good, w.path[t]) == 0 && reads_exact(w.be, &w));
    for (int i = 0; i < s.nextra; i++)
        CHECK(read_is(w.be, &s.extra[i], 0));
    CHECK(atomic_load(&s.errors) == 0 && atomic_load(&s.reads) > 0);
    for (int i = 0; i < s.nextra; i++)
        free(s.extra[i].data);
    free(s.extra);
    imgs_free(&good);
    world_free(&w);
    printf("  threads: %d heal rounds against 3 readers and a writer of %d objects: reads exact throughout, the end whole\n",
           rounds, s.nextra);
}

/* F7: a store is replaced (and a returning store attached) while readers and a writer run: reads exact throughout, the
 * end whole. The writer skips the position on the store that is away (a degraded put, as chunk.h advises); a put it
 * lands after the heal's listing is healed by one more heal once the store is UP (documented in chunk.h). */
static int th_store;
static void *th_writer_degraded(void *arg)
{
    th *t = arg;
    for (int i = 0; i < t->nextra; i++) {
        unsigned mask = ~0u;
        int pt = pos_on(&t->extra[i], th_store);
        if (pt >= 0)
            mask &= ~(1u << pt);
        if (put_obj(t->w->be, &t->extra[i], 5, mask) != 0)
            atomic_fetch_add(&t->errors, 1);
        atomic_fetch_add(&t->written, 1);
    }
    return NULL;
}

static void test_threads_replace(void)
{
    world w;
    world_build(&w, "threadsrep");
    int t = 2;
    th_store = t;
    imgs good;
    imgs_take(&good, w.path[t]);
    world_close(&w);
    sh("rm -rf '%s'", w.path[t]);
    CHECK(world_open(&w, 0, NST - 2, NULL) == 0);
    th s;
    memset(&s, 0, sizeof s);
    s.w = &w;
    s.nextra = quick ? 20 : 60;
    s.extra = calloc((size_t)s.nextra, sizeof *s.extra);
    for (int i = 0; i < s.nextra; i++)
        obj_make(&s.extra[i], 4, 2, 64, 64 * 4 * 2 + 5);
    pthread_t rt[3], wt;
    for (int i = 0; i < 3; i++)
        CHECK(pthread_create(&rt[i], NULL, th_reader, &s) == 0);
    CHECK(pthread_create(&wt, NULL, th_writer_degraded, &s) == 0);
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_t", w.dir);
    uint8_t newid[16];
    chunk_heal_report rep;
    chunk_heal_opts ho = {.epoch = 5};
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    pthread_join(wt, NULL);
    atomic_store(&s.stop, 1);
    for (int i = 0; i < 3; i++)
        pthread_join(rt[i], NULL);
    CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0 && rep.failed == 0 && rep.unrecoverable == 0);
    CHECK(rep.chunks_ok + rep.rebuilt_missing > 0);
    CHECK(reads_exact(w.be, &w));
    for (int i = 0; i < s.nextra; i++)
        CHECK(read_is(w.be, &s.extra[i], 0));
    CHECK(atomic_load(&s.errors) == 0 && atomic_load(&s.reads) > 0);
    CHECK(count_chunks(np) >= good.n);
    /* the store alone with two others down still gives every object (the degraded puts were healed in) */
    world_close(&w);
    strcpy(w.path[t], np);
    memcpy(w.ids + 16 * t, newid, 16);
    CHECK(world_open(&w, 1u << ((t + 1) % NST) | 1u << ((t + 3) % NST), NST - 2, NULL) == 0);
    CHECK(reads_exact(w.be, &w));
    for (int i = 0; i < s.nextra; i++)
        CHECK(read_is(w.be, &s.extra[i], 0));
    for (int i = 0; i < s.nextra; i++)
        free(s.extra[i].data);
    free(s.extra);
    imgs_free(&good);
    world_free(&w);
    printf("  threads: a store replaced under 3 readers and a degraded writer of %d objects, then healed once more: whole\n",
           s.nextra);
}

/* Single-copy (m = 0, k' = 1, D5): heal, repair, attach, replace, settle on m = 0 objects (mixed with 4+2 and solo). */
static void test_single_copy_heal(void)
{
    world w;
    world_build(&w, "m0heal");
    int t = 2;
    /* Add two m = 0 objects placed on store t, and one placed on another store (t + 1) % NST */
    obj m0[3];
    for (int i = 0; i < 3; i++) {
        int want_store = i < 2 ? t : (t + 1) % NST;
        obj_make(&m0[i], 1, 0, 64, 64 * 3 + 11 + (uint64_t)i * 5);
        while (place(m0[i].oid, 0) != want_store)
            chunk_random(m0[i].oid, 16);
        CHECK(put_obj(w.be, &m0[i], 5, ~0u) == 0);
    }
    int ec_on_t = count_chunks(w.path[t]) - 2;
    CHECK(ec_on_t >= 3);

    /* 1. Every damage kind on m0[0] on store t: repair reports unrecoverable and leaves disk unchanged; heal reports it too */
    char p0[3 * PATH_MAX];
    chunk_file(&w, &m0[0], t, p0, sizeof p0);
    size_t orig_n = 0;
    uint8_t *orig = slurp(p0, &orig_n);
    CHECK(orig && orig_n == chunk_file_size(&m0[0].g, 0));
    chunk_ident id0 = {.volume = VOL, .pos = 0};
    memcpy(id0.vuuid, VU, 16);
    memcpy(id0.oid, m0[0].oid, 16);
    chunk_heal_opts ho = {.epoch = 5, .scrub = true};
    chunk_heal_report rep;

    /* Whole: repair -> chunks_ok == 1 */
    CHECK(chunk_be_repair(w.be, &id0, &ho, &rep) == 0 && rep.objects == 1 && rep.chunks_ok == 1 &&
          rep.unrecoverable == 0);
    for (int kind = 0; kind < D_KINDS; kind++) {
        damage(p0, kind);
        size_t pre_n = 0;
        uint8_t *pre = kind == D_DELETE ? NULL : slurp(p0, &pre_n);
        CHECK(chunk_be_repair(w.be, &id0, &ho, &rep) == 0);
        uint64_t want_obj = (kind == D_CELL || kind == D_SUMS || kind == D_FOOTER) ? 1 : 0;
        CHECK(rep.objects == want_obj && rep.unrecoverable == 1 && rep.unavailable == 0 && rep.chunks_ok == 0 &&
              rep.rebuilt_missing == 0 && rep.rebuilt_damaged == 0 && rep.bytes == 0);
        if (kind == D_DELETE) {
            CHECK(access(p0, F_OK) != 0); /* never an empty chunk */
        } else {
            size_t post_n = 0;
            uint8_t *post = slurp(p0, &post_n);
            CHECK(post_n == pre_n && (pre_n == 0 || (post && memcmp(post, pre, pre_n) == 0)));
            free(post);
        }
        if (kind != D_DELETE) {
            chunk_heal_opts hns = {.epoch = 5, .scrub = false};
            CHECK(chunk_be_heal(w.be, VOL, t, &hns, &rep) == 0);
            if (kind == D_CELL)
                CHECK(rep.unrecoverable == 0 && rep.chunks_ok == (uint64_t)(ec_on_t + 2));
            else
                CHECK(rep.unrecoverable == 1 && rep.chunks_ok == (uint64_t)(ec_on_t + 1) &&
                      rep.rebuilt_damaged == 0 && rep.bytes == 0);
            CHECK(chunk_be_heal(w.be, VOL, t, &ho, &rep) == 0);
            CHECK(rep.unrecoverable == 1 && rep.chunks_ok == (uint64_t)(ec_on_t + 1) && rep.rebuilt_damaged == 0 &&
                  rep.rebuilt_missing == 0 && rep.bytes == 0);
            /* non-live m = 0 object is skipped (not counted unrecoverable) */
            chunk_heal_opts hnl = {.epoch = 5, .scrub = true, .live = never_live};
            CHECK(chunk_be_heal(w.be, VOL, t, &hnl, &rep) == 0);
            CHECK(rep.not_live == (uint64_t)(ec_on_t + 2) && rep.unrecoverable == 0);
        }
        free(pre);
        spit(p0, orig, orig_n);
    }

    /* 2. Attach store t returning with one damaged (D_FOOTER) and one healthy m = 0 chunk */
    world_close(&w);
    damage(p0, D_FOOTER);
    size_t dmg_n = 0;
    uint8_t *dmg = slurp(p0, &dmg_n);
    CHECK(world_open(&w, 1u << t, NST - 2, NULL) == 0);
    /* Store t is DOWN: its m = 0 objects are UNAVAILABLE; m0[2] on store (t+1) is still readable */
    CHECK(read_is(w.be, &m0[0], TSDB_ERR_UNAVAILABLE));
    CHECK(read_is(w.be, &m0[1], TSDB_ERR_UNAVAILABLE));
    CHECK(read_is(w.be, &m0[2], 0));
    /* Even with store t DOWN, repair of a footer-damaged m0[2] on UP store (t+1) reports unrecoverable, not unavailable */
    char p2[3 * PATH_MAX];
    chunk_file(&w, &m0[2], (t + 1) % NST, p2, sizeof p2);
    size_t orig2_n = 0;
    uint8_t *orig2 = slurp(p2, &orig2_n);
    damage(p2, D_FOOTER);
    chunk_ident id2 = {.volume = VOL, .pos = 0};
    memcpy(id2.vuuid, VU, 16);
    memcpy(id2.oid, m0[2].oid, 16);
    CHECK(chunk_be_repair(w.be, &id2, &ho, &rep) == 0 && rep.objects == 1 && rep.unrecoverable == 1 &&
          rep.unavailable == 0);
    spit(p2, orig2, orig2_n);
    free(orig2);

    CHECK(chunk_be_attach(w.be, t, w.path[t], w.ids + 16 * t, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(rep.unrecoverable == 1 && rep.chunks_ok == (uint64_t)(ec_on_t + 1) && rep.rebuilt_damaged == 0 &&
          rep.rebuilt_missing == 0 && rep.bytes == 0);
    size_t after_n = 0;
    uint8_t *after = slurp(p0, &after_n);
    CHECK(after && after_n == dmg_n && memcmp(after, dmg, dmg_n) == 0); /* untouched */
    free(after);
    free(dmg);
    spit(p0, orig, orig_n);
    free(orig);

    /* 3. Replace store t after failing in service: 4+2 rebuilt, 2 m = 0 objects counted unrecoverable, 0 m = 0 chunks written */
    chunk_store_test_fail(chunk_be_store(w.be, t));
    char np[PATH_MAX + 64];
    snprintf(np, sizeof np, "%s/new_m0_t", w.dir);
    uint8_t newid[16];
    CHECK(chunk_be_replace(w.be, t, np, newid, &ho, &rep) == 0);
    CHECK(chunk_be_store_state(w.be, t) == CHUNK_STORE_UP);
    CHECK(rep.rebuilt_missing == (uint64_t)ec_on_t && rep.unrecoverable == 2 && rep.failed == 0);
    CHECK(count_chunks(np) == ec_on_t); /* only the 4+2 chunks; never an empty chunk for m = 0 */
    CHECK(reads_exact(w.be, &w));       /* all 4+2 objects intact */
    CHECK(read_is(w.be, &m0[2], 0));    /* m = 0 on other store still intact */
    CHECK(read_is(w.be, &m0[0], TSDB_ERR_NOTFOUND));
    CHECK(read_is(w.be, &m0[1], TSDB_ERR_NOTFOUND));

    for (int i = 0; i < 3; i++)
        free(m0[i].data);
    world_free(&w);

    /* 4. Single-store (1-store --single-copy) backend: a DOWN_MISSING store has no on-disk listing so replace cannot
     * enumerate lost m = 0 objects (only the caller's catalog knows them); it logs a clear note and writes 0 chunks. */
    char sdir[PATH_MAX + 32], s0[PATH_MAX + 64], s0new[PATH_MAX + 64];
    fresh("m0solo", sdir, sizeof sdir);
    snprintf(s0, sizeof s0, "%s/st0", sdir);
    snprintf(s0new, sizeof s0new, "%s/st0new", sdir);
    uint8_t sid[16], sid2[16];
    CHECK(chunk_store_init(s0, NULL, sid) == 0);
    const char *one[1] = {s0};
    chunk_backend *sbe = NULL;
    chunk_be_opts o1 = {.min_up = 1};
    CHECK(chunk_be_open2(&sbe, one, 1, sid, &o1) == 0);
    obj solo;
    obj_make(&solo, 1, 0, 64, 64 * 2 + 9);
    CHECK(put_obj(sbe, &solo, 4, ~0u) == 0);
    CHECK(read_is(sbe, &solo, 0));
    chunk_be_close(sbe);
    sh("rm -rf '%s'", s0);
    CHECK(chunk_be_open2(&sbe, one, 1, sid, &o1) == TSDB_ERR_UNAVAILABLE);
    chunk_be_opts o0 = {.min_up = 0};
    CHECK(chunk_be_open2(&sbe, one, 1, sid, &o0) == 0);
    CHECK(read_is(sbe, &solo, TSDB_ERR_UNAVAILABLE));
    char rlog[PATH_MAX + 64];
    snprintf(rlog, sizeof rlog, "%s/m0-replace.log", S);
    cap_start(rlog);
    CHECK(chunk_be_replace(sbe, 0, s0new, sid2, NULL, &rep) == 0);
    cap_end();
    CHECK(cap_count(rlog, "single-copy (m=0)") == 1 && cap_count(rlog, "cannot be enumerated") == 1);
    CHECK(chunk_be_store_state(sbe, 0) == CHUNK_STORE_UP && count_chunks(s0new) == 0 && rep.rebuilt_missing == 0 &&
          rep.unrecoverable == 0);
    CHECK(read_is(sbe, &solo, TSDB_ERR_NOTFOUND));
    chunk_be_close(sbe);
    free(solo.data);

    /* 5. Regression: (a) retiring store's volume dir renamed away after open still enumerates lost m = 0 objects via
     * its open dirfd; (b) sweeping chunk_fault_readdir across replace proves no readdir fault ever silently succeeds
     * with unrecoverable == 0 && failed == 0, and hits the count_lost_m0 listing-fault path deterministically;
     * (c) header-read EIO on retiring store surfaces unrecoverable >= 1 && failed >= 1; (d) damaged-header pos-0 chunk
     * found only on target counts unavailable when another store is DOWN (E15). */
    {
        /* (a) dirfd enumeration survives volume directory rename */
        char rdir[PATH_MAX + 32], rs0[PATH_MAX + 64], rs0new[PATH_MAX + 64];
        char vsrc[PATH_MAX + 96], vdst[PATH_MAX + 96];
        fresh("m0dirfd", rdir, sizeof rdir);
        snprintf(rs0, sizeof rs0, "%s/st0", rdir);
        snprintf(rs0new, sizeof rs0new, "%s/st0new", rdir);
        snprintf(vsrc, sizeof vsrc, "%s/s%u", rs0, VOL);
        snprintf(vdst, sizeof vdst, "%s/s%u_renamed", rs0, VOL);
        uint8_t rid[16], rid2[16];
        CHECK(chunk_store_init(rs0, NULL, rid) == 0);
        const char *rone[1] = {rs0};
        chunk_backend *rbe = NULL;
        CHECK(chunk_be_open2(&rbe, rone, 1, rid, &o1) == 0);
        obj robj;
        obj_make(&robj, 1, 0, 64, 64 * 2 + 7);
        CHECK(put_obj(rbe, &robj, 4, ~0u) == 0);
        chunk_store_test_fail(chunk_be_store(rbe, 0));
        CHECK(rename(vsrc, vdst) == 0); /* path-based opendir("<st0>/s1") would now get ENOENT */
        chunk_heal_report rrep;
        CHECK(chunk_be_replace(rbe, 0, rs0new, rid2, NULL, &rrep) == 0);
        CHECK(chunk_be_store_state(rbe, 0) == CHUNK_STORE_UP);
        CHECK(rrep.objects == 1 && rrep.unrecoverable == 1 && rrep.failed == 0 && count_chunks(rs0new) == 0);
        chunk_be_close(rbe);
        free(robj.data);
    }

    {
        /* (b) deterministic readdir-fault sweep across chunk_be_replace: never silently hides m = 0 loss */
        bool hit_list_fault = false;
        for (int n = 1; n <= 32; n++) {
            char fdir[PATH_MAX + 32], fs0[PATH_MAX + 64], fs0new[PATH_MAX + 64];
            fresh("m0faultdir", fdir, sizeof fdir);
            snprintf(fs0, sizeof fs0, "%s/st0", fdir);
            snprintf(fs0new, sizeof fs0new, "%s/st0new", fdir);
            uint8_t fid[16], fid2[16];
            CHECK(chunk_store_init(fs0, NULL, fid) == 0);
            const char *fone[1] = {fs0};
            chunk_backend *fbe = NULL;
            CHECK(chunk_be_open2(&fbe, fone, 1, fid, &o1) == 0);
            obj fobj;
            obj_make(&fobj, 1, 0, 64, 64 * 2 + 5);
            CHECK(put_obj(fbe, &fobj, 4, ~0u) == 0);
            chunk_store_test_fail(chunk_be_store(fbe, 0));
            chunk_fault_readdir = n;
            chunk_heal_report frep;
            int frc = chunk_be_replace(fbe, 0, fs0new, fid2, NULL, &frep);
            int fired = chunk_fault_readdir == 0;
            chunk_fault_readdir = 0;
            if (frc == TSDB_ERR_UNAVAILABLE) {
                CHECK(chunk_be_store_state(fbe, 0) == CHUNK_STORE_REPLACING && frep.failed >= 1 &&
                      count_chunks(fs0new) == 0);
                CHECK(chunk_be_settle(fbe, 0, NULL, &frep) == 0 && chunk_be_store_state(fbe, 0) == CHUNK_STORE_UP);
                hit_list_fault = true;
            } else if (frc == 0) {
                /* fault did not hit count_lost_m0: must have counted the lost m = 0 object */
                CHECK(frep.unrecoverable == 1 && count_chunks(fs0new) == 0);
            } else {
                /* earlier open/fence fault (DOWN_IOERR) or post-install heal listing fault (REPLACING) */
                int st = chunk_be_store_state(fbe, 0);
                CHECK(frc == TSDB_ERR_IO && (st == CHUNK_STORE_DOWN_IOERR || st == CHUNK_STORE_REPLACING));
            }
            chunk_be_close(fbe);
            free(fobj.data);
            if (!fired)
                break;
        }
        CHECK(hit_list_fault);
    }

    {
        /* (c) header-read EIO on retiring store surfaces unrecoverable >= 1 && failed >= 1 */
        char fdir[PATH_MAX + 32], fs0[PATH_MAX + 64], fs0new[PATH_MAX + 64];
        fresh("m0faulthdr", fdir, sizeof fdir);
        snprintf(fs0, sizeof fs0, "%s/st0", fdir);
        snprintf(fs0new, sizeof fs0new, "%s/st0new", fdir);
        uint8_t fid[16], fid2[16];
        CHECK(chunk_store_init(fs0, NULL, fid) == 0);
        const char *fone[1] = {fs0};
        chunk_backend *fbe = NULL;
        CHECK(chunk_be_open2(&fbe, fone, 1, fid, &o1) == 0);
        obj fobj;
        obj_make(&fobj, 1, 0, 64, 64 * 2 + 5);
        CHECK(put_obj(fbe, &fobj, 4, ~0u) == 0);
        chunk_store_test_fail(chunk_be_store(fbe, 0));
        chunk_fault_read = 1;
        chunk_heal_report frep;
        int frc = chunk_be_replace(fbe, 0, fs0new, fid2, NULL, &frep);
        chunk_fault_read = 0;
        CHECK(frc == TSDB_ERR_UNAVAILABLE && chunk_be_store_state(fbe, 0) == CHUNK_STORE_REPLACING);
        CHECK(frep.failed >= 1 && frep.unrecoverable >= 1 && count_chunks(fs0new) == 0);
        CHECK(chunk_be_settle(fbe, 0, NULL, &frep) == 0 && chunk_be_store_state(fbe, 0) == CHUNK_STORE_UP);
        chunk_be_close(fbe);
        free(fobj.data);
    }

    {
        /* (d) damaged-header pos-0 chunk found only on target counts unavailable when another store is DOWN (E15) */
        char ddir[PATH_MAX + 32], ds0[PATH_MAX + 64], ds1[PATH_MAX + 64], df[PATH_MAX + 128];
        fresh("m0dmgdown", ddir, sizeof ddir);
        snprintf(ds0, sizeof ds0, "%s/st0", ddir);
        snprintf(ds1, sizeof ds1, "%s/st1", ddir);
        uint8_t dids[32];
        CHECK(chunk_store_init(ds0, NULL, dids) == 0 && chunk_store_init(ds1, NULL, dids + 16) == 0);
        const char *both[2] = {ds0, ds1};
        chunk_backend *dbe = NULL;
        chunk_be_opts o2 = {.min_up = 2};
        CHECK(chunk_be_open2(&dbe, both, 2, dids, &o2) == 0);
        obj dobj;
        obj_make(&dobj, 1, 0, 64, 64 * 2 + 3);
        while (chunk_be_place(dbe, dobj.oid, 0) != 0)
            chunk_random(dobj.oid, 16);
        CHECK(put_obj(dbe, &dobj, 4, ~0u) == 0);
        char dhex[33];
        chunk_oid_hex(dobj.oid, dhex);
        snprintf(df, sizeof df, "%s/s%u/o%s.0.chunk", ds0, VOL, dhex);
        /* corrupt magic byte 0 so chunk_hdr_decode fails and m cannot be determined from the header */
        size_t dn = 0;
        uint8_t *db = slurp(df, &dn);
        CHECK(db && dn > 0);
        db[0] ^= 0xff;
        spit(df, db, dn);
        free(db);
        chunk_be_close(dbe);
        const char *down1[2] = {ds0, NULL};
        CHECK(chunk_be_open2(&dbe, down1, 2, dids, &o1) == 0);
        chunk_heal_opts dho = {.epoch = 4};
        chunk_heal_report drep;
        CHECK(chunk_be_heal(dbe, VOL, 0, &dho, &drep) == 0);
        CHECK(drep.objects == 1 && drep.unavailable == 1 && drep.unrecoverable == 0);
        chunk_be_close(dbe);
        free(dobj.data);
    }
    printf("  single-copy (m = 0): heal, repair, attach and replace report unrecoverable, use dirfd, surface retiring-store I/O faults, never touch damaged files or write empty chunks\n");
}

/* ---------------------------------------------------------------- main */
static void set_mutant(const char *m)
{
    if (!strcmp(m, "heal_noverify"))
        chunk_mutant = CHUNK_MUT_HEAL_NOVERIFY;
    else if (!strcmp(m, "heal_epoch0"))
        chunk_mutant = CHUNK_MUT_HEAL_EPOCH0;
    else if (!strcmp(m, "replace_late"))
        chunk_mutant = CHUNK_MUT_REPLACE_LATE;
    else if (!strcmp(m, "open_busy_down"))
        chunk_mutant = CHUNK_MUT_OPEN_BUSY_DOWN;
    else if (!strcmp(m, "open_id_up"))
        chunk_mutant = CHUNK_MUT_OPEN_ID_UP;
    else if (!strcmp(m, "heal_kminus1"))
        chunk_mutant = CHUNK_MUT_HEAL_KMINUS1;
    else if (!strcmp(m, "heal_resurrect"))
        chunk_mutant = CHUNK_MUT_HEAL_RESURRECT;
    else if (!strcmp(m, "heal_count_target"))
        chunk_mutant = CHUNK_MUT_HEAL_COUNT_TARGET;
    else if (!strcmp(m, "settle_up_always"))
        chunk_mutant = CHUNK_MUT_SETTLE_UP_ALWAYS;
    else {
        fprintf(stderr, "test_chunk_heal: no mutant %s\n", m);
        exit(2);
    }
}

static void cleanup_scratch(void)
{
    if (getpid() != main_pid || !S[0])
        return;
    if (!failures || !keep_on_fail) {
        sh("rm -rf '%s'", S);
        S[0] = '\0';
    }
}

int main(int argc, char **argv)
{
    if (getenv("TSDB_CHUNK_MUTANT"))
        set_mutant(getenv("TSDB_CHUNK_MUTANT"));
    if (argc >= 4 && strcmp(argv[1], "--child-heal") == 0)
        return child_heal(argv[2], atoi(argv[3]));
    if (argc >= 4 && strcmp(argv[1], "--child-replace") == 0)
        return child_replace(argv[2], atoi(argv[3]));
    const char *env_tmp = getenv("TMPDIR");
    const char *mutant = NULL, *base = (env_tmp && *env_tmp) ? env_tmp : "/tmp";
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--quick"))
            quick = true;
        else if (!strcmp(argv[i], "--mutant") && i + 1 < argc)
            mutant = argv[++i];
        else if (argv[i][0] != '-' && *argv[i])
            base = argv[i];
    }
    if (getenv("TSDB_CHUNK_QUICK"))
        quick = true;
    char tmpl[PATH_MAX];
    snprintf(tmpl, sizeof tmpl, "%s/tsdb-chunk-heal-XXXXXX", base);
    if (!mkdtemp(tmpl)) {
        perror("mkdtemp");
        return 1;
    }
    snprintf(S, sizeof S, "%s", tmpl);
    main_pid = getpid();
    keep_on_fail = (mutant == NULL);
    atexit(cleanup_scratch);
    if (!realpath(argv[0], SELF))
        snprintf(SELF, sizeof SELF, "%s", argv[0]);
    char *slash = strrchr(SELF, '/');
    snprintf(SHIM, sizeof SHIM, "%.*s/libcrashfs.so", slash ? (int)(slash - SELF) : 1, slash ? SELF : ".");
    if (mutant) {
        set_mutant(mutant);
        setenv("TSDB_CHUNK_MUTANT", mutant, 1);
    }
    printf("test_chunk_heal%s%s\n", quick ? " (quick)" : "", mutant ? " (mutant)" : "");
    fflush(stdout);
    ERR = fdopen(dup(2), "w");
    setvbuf(ERR, NULL, _IONBF, 0);
    if (!getenv("TSDB_HEAL_VERBOSE")) { /* the library's log lines, which every test here provokes */
        devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0)
            dup2(devnull, 2);
    }
    test_open_degraded();
    test_open_refusals();
    test_reads_down();
    test_heal_damage();
    test_heal_refusals();
    test_replace();
    test_attach();
    test_attach_cluster_all_null();
    test_review();
    test_single_copy_heal();
    test_threads();
    test_threads_replace();
    test_crashfs();
    if (failures) {
        fprintf(ERR, "test_chunk_heal: %d check(s) failed (scratch %s)\n", failures, S);
        return 1;
    }
    sh("rm -rf '%s'", S);
    S[0] = '\0';
    printf("test_chunk_heal: ok\n");
    return 0;
}
#endif
