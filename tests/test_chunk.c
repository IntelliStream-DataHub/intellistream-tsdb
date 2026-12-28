/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Objects, chunk files, chunk stores and the directory backend (src/chunk*.c, docs/design-cluster-data.md step R6).
 *
 *  - geometry: E7's cell size and the derived k', every chunk's length, the sums layout, invalid geometries;
 *  - the layout against an oracle written here (the data chunks, dealt round-robin, read back without any decode);
 *  - the chunk file: build and parse round trip; every single-byte change, every truncation and every extension of a
 *    chunk image is refused (a torn or damaged chunk is an erasure, never decoder input);
 *  - decode in memory, EXHAUSTIVE: for 4+2, 8+2, 8+4, 16+4, 3 copies (1+2), derived small k and other shapes, every
 *    set of up to m bad positions (absent, unreadable, a flipped byte, truncated), range reads at every boundary of
 *    cells and stripes, with and without the object record's sums, whole cells and CHUNK_RR_RAW; m + 1 bad is an error
 *    (never wrong bytes);
 *  - the same on files through the directory backend (every pattern for 4+2 and 8+2, sampled above): absent, damaged
 *    in the cells, the header or the footer, truncated, empty, zeros, another position's file, another object's file,
 *    a chunk of another encoding (caught by the object record);
 *  - geometry from the object, never from settings; a short read is never the end of a file;
 *  - stores: META and the store id, EPOCH (damage, torn slots, no EPOCH beside chunks), the fence (put and delete
 *    below the epoch, a delete below the chunk's own epoch, the maximum over the stores of a backend), tmp_* files
 *    removed at open, list with and without verify;
 *  - the one-pass put (E26): chunk_be_put_stream gives chunk_be_put_object's files and sums for every shape, asks
 *    for each stripe once and in order, ignores a source that changes after handing a stripe, and an abort from the
 *    source at any stripe returns its code and leaves no chunk;
 *  - power loss (crashfs) at every step of a chunk write, an EPOCH store and a delete, with unsynced data torn at
 *    random: every chunk present is whole, every acknowledged one is there, EPOCH never goes back; and an I/O error
 *    (crashfs eio) at every step: the store acknowledges nothing after it fails.
 *
 *   test_chunk [DIR]                  DIR is the scratch directory of the other tests
 *   test_chunk --quick                coarser power-loss sweeps (the mutant runs use it)
 *   test_chunk --mutant NAME          plants nosums | nofence | eof | settings | nosync | epochnosync | streamreread |
 *                                     m0parity: must fail
 */
#include "internal.h"
#include "chunk.h"
#include "chunk_priv.h"

#ifndef TSDB_EC /* Apple silicon and other machines that are not x86-64: the Makefile builds no erasure codec there */
#include <stdio.h>
int main(void)
{
    printf("test_chunk: SKIPPED (this build has no erasure codec: it is x86-64 only)\n");
    return 0;
}
#else
#include <dirent.h>
#include <errno.h>
#include <sys/resource.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/wait.h>
#include <unistd.h>

static int failures;
static FILE *ERR; /* the real stderr: the library's refusals (which the loops below provoke by the thousand) go to
                   * /dev/null while quiet() is on, a failed check never does */
static int saved_err = -1;
static void quiet(bool on)
{
    if (on) {
        saved_err = dup(2);
        int nul = open("/dev/null", O_WRONLY);
        if (nul >= 0)
            dup2(nul, 2), close(nul);
    } else if (saved_err >= 0) {
        dup2(saved_err, 2);
        close(saved_err);
        saved_err = -1;
    }
}
#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(ERR ? ERR : stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond); \
            if (++failures > 60)                                                     \
                exit(1);                                                             \
        }                                                                            \
    } while (0)

static char S[PATH_MAX], SELF[PATH_MAX], SHIM[PATH_MAX + 32];
static bool quick;
static pid_t main_pid;
static bool keep_on_fail = true;

static uint64_t rng = 0x9e3779b97f4a7c15ull;
static uint64_t rnd(void)
{
    rng ^= rng >> 12, rng ^= rng << 25, rng ^= rng >> 27;
    return rng * 0x2545f4914f6cdd1dull;
}
static void fill(uint8_t *p, size_t n)
{
    for (size_t i = 0; i < n; i++)
        p[i] = (uint8_t)(rnd() >> 33);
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
        fprintf(stderr, "(command failed: %s)\n", cmd);
}

static void fresh(const char *tag, char *out, size_t cap)
{
    snprintf(out, cap, "%s/%s", S, tag);
    sh("rm -rf '%s'; mkdir -p '%s'", out, out);
}

/* ---------------------------------------------------------------- geometry */
static void test_geometry(void)
{
    chunk_geom g;
    /* E7: clamp(len / (8k), 64 KiB, 1 MiB), rounded to 4 KiB; k' = min(k, cells) */
    CHECK(chunk_geom_derive(&g, 16, 4, 17u << 20) == 0 && g.cell == 139264 && g.k == 16 && g.m == 4);
    CHECK(chunk_geom_derive(&g, 8, 2, 4ull << 30) == 0 && g.cell == (1u << 20) && g.k == 8);
    CHECK(chunk_geom_derive(&g, 8, 2, 3u << 20) == 0 && g.cell == CHUNK_CELL_MIN && g.k == 8);
    CHECK(chunk_geom_derive(&g, 8, 2, 10000) == 0 && g.cell == CHUNK_CELL_MIN && g.k == 1); /* one cell: m + 1 copies */
    CHECK(chunk_pos_len(&g, 0) == 10000 && chunk_pos_len(&g, 1) == 10000 && chunk_pos_len(&g, 2) == 10000);
    CHECK(chunk_geom_derive(&g, 8, 2, CHUNK_CELL_MIN * 3 + 5) == 0 && g.k == 4 && chunk_ncells(&g) == 4);
    CHECK(chunk_geom_derive(&g, 4, 2, 1) == 0 && g.k == 1 && chunk_pos_len(&g, 1) == 1);
    CHECK(chunk_geom_derive(&g, 0, 2, 100) == TSDB_ERR_INVALID && chunk_geom_derive(&g, 17, 2, 100) == TSDB_ERR_INVALID);
    CHECK(chunk_geom_derive(&g, 4, 0, 100) == TSDB_ERR_INVALID && chunk_geom_derive(&g, 4, 5, 100) == TSDB_ERR_INVALID);
    /* m = 0 (single-copy, D5): accepted ONLY with k = 1; every other k refused even when len fits in 1 cell */
    CHECK(chunk_geom_derive(&g, 1, 0, 1) == 0 && g.k == 1 && g.m == 0 && chunk_npos(&g) == 1 && chunk_pos_len(&g, 0) == 1);
    CHECK(chunk_geom_derive(&g, 1, 0, 10000) == 0 && g.k == 1 && g.m == 0 && g.cell == CHUNK_CELL_MIN &&
          chunk_pos_len(&g, 0) == 10000 && chunk_sums_total(&g) == 1);
    CHECK(chunk_geom_derive(&g, 1, 0, 10u << 20) == 0 && g.k == 1 && g.m == 0 && g.cell == CHUNK_CELL_MAX &&
          chunk_pos_len(&g, 0) == (10u << 20) && chunk_sums_total(&g) == 10 && chunk_npos(&g) == 1);
    for (unsigned badk = 0; badk <= CHUNK_K_MAX; badk++) {
        if (badk == 1)
            continue;
        CHECK(chunk_geom_derive(&g, badk, 0, 100) == TSDB_ERR_INVALID);
        CHECK(chunk_geom_derive(&g, badk, 0, 1u << 20) == TSDB_ERR_INVALID);
        CHECK(chunk_geom_make(&g, badk, 0, 64, 2000) == TSDB_ERR_INVALID);
    }
    CHECK(chunk_geom_make(&g, 1, 0, 64, 200) == 0 && g.k == 1 && g.m == 0 && chunk_npos(&g) == 1 &&
          chunk_pos_cells(&g, 0) == 4 && chunk_pos_len(&g, 0) == 200 && chunk_sums_total(&g) == 4 &&
          chunk_pos_cells(&g, 1) == 0 && chunk_pos_len(&g, 1) == 0);
    CHECK(chunk_geom_derive(&g, 4, 2, 0) == TSDB_ERR_INVALID);
    CHECK(chunk_geom_make(&g, 4, 2, 64, 100) == TSDB_ERR_INVALID); /* 2 cells cannot feed 4 data chunks */
    CHECK(chunk_geom_make(&g, 2, 2, 64, 100) == 0 && chunk_geom_make(&g, 2, 2, 0, 100) == TSDB_ERR_INVALID);
    /* every chunk's length, the sums layout and the sizes add up, for many shapes */
    int shapes = 0;
    for (unsigned k = 1; k <= 16; k++)
        for (unsigned m = 1; m <= 4; m++)
            for (int t = 0; t < 12; t++) {
                uint32_t cell = 1 + (uint32_t)(rnd() % 100);
                uint64_t len = (uint64_t)k * cell + rnd() % ((uint64_t)cell * k * 3 + 1);
                if (chunk_geom_make(&g, k, m, cell, len) != 0)
                    continue;
                shapes++;
                uint64_t data = 0, cells = 0, sums = 0;
                for (unsigned p = 0; p < k + m; p++) {
                    CHECK(chunk_pos_cells(&g, p) >= 1);
                    CHECK(chunk_sums_base(&g, p) == sums);
                    sums += chunk_pos_cells(&g, p);
                    if (p < k)
                        data += chunk_pos_len(&g, p), cells += chunk_pos_cells(&g, p);
                    uint64_t sum_len = 0;
                    for (uint64_t i = 0; i < chunk_pos_cells(&g, p); i++)
                        sum_len += chunk_pos_cell_len(&g, p, i);
                    CHECK(sum_len == chunk_pos_len(&g, p));
                    CHECK(chunk_file_size(&g, p) == CHUNK_HDR_BYTES + chunk_pos_len(&g, p) + 8 * chunk_pos_cells(&g, p) + 16);
                }
                CHECK(data == len && cells == chunk_ncells(&g) && sums == chunk_sums_total(&g));
            }
    CHECK(shapes > 500);
    printf("  geometry: E7 cell sizes, derived k', lengths of every chunk (%d shapes), invalid geometries refused\n",
           shapes);
}

/* ---------------------------------------------------------------- an object in memory */
typedef struct msrc {
    chunk_geom g;
    uint8_t *cells[CHUNK_POS_MAX];
    size_t clen[CHUNK_POS_MAX];
    uint64_t *sums[CHUNK_POS_MAX];
    int fail[CHUNK_POS_MAX]; /* 0, or the status every read of that position returns */
    uint64_t *rec;           /* the object record: sums of every cell of every position */
} msrc;

static int ms_read(void *ctx, unsigned pos, uint64_t off, void *buf, size_t len)
{
    msrc *m = ctx;
    if (m->fail[pos])
        return m->fail[pos];
    if (off + len > m->clen[pos])
        return CHUNK_ST_IOERR; /* a short read is an error, never the end */
    memcpy(buf, m->cells[pos] + off, len);
    return 0;
}

static const uint64_t *ms_sums(void *ctx, unsigned pos, int *status)
{
    msrc *m = ctx;
    if (m->fail[pos]) {
        *status = m->fail[pos];
        return NULL;
    }
    return m->sums[pos];
}

static int ms_collect(void *ctx, unsigned pos, uint64_t idx, const uint8_t *data, size_t len, uint64_t sum)
{
    msrc *m = ctx;
    memcpy(m->cells[pos] + idx * m->g.cell, data, len);
    m->sums[pos][idx] = sum;
    return 0;
}

static void ms_build(msrc *m, const chunk_geom *g, const uint8_t *obj)
{
    memset(m, 0, sizeof *m);
    m->g = *g;
    for (unsigned p = 0; p < chunk_npos(g); p++) {
        m->clen[p] = (size_t)chunk_pos_len(g, p);
        m->cells[p] = calloc(m->clen[p] + 1, 1);
        m->sums[p] = calloc(chunk_pos_cells(g, p) + 1, 8);
    }
    m->rec = calloc(chunk_sums_total(g) + 1, 8);
    CHECK(chunk_encode(g, obj, ms_collect, m, m->rec) == 0);
}

static void ms_free(msrc *m)
{
    for (unsigned p = 0; p < CHUNK_POS_MAX; p++)
        free(m->cells[p]), free(m->sums[p]);
    free(m->rec);
}

static chunk_source ms_source(msrc *m)
{
    chunk_source s;
    memset(&s, 0, sizeof s);
    s.ctx = m;
    snprintf(s.name, sizeof s.name, "mem");
    s.read = ms_read;
    s.sums = ms_sums;
    return s;
}

/* The layout against an oracle: the data chunks alone, dealt round-robin, are the object. */
static void check_layout(const msrc *m, const uint8_t *obj)
{
    const chunk_geom *g = &m->g;
    for (uint64_t c = 0; c < chunk_ncells(g); c++) {
        uint64_t cl = chunk_cell_len(g, c);
        CHECK(memcmp(m->cells[c % g->k] + (c / g->k) * g->cell, obj + c * g->cell, (size_t)cl) == 0);
    }
    /* with k' = 1 every parity chunk is as long as the data chunk (m + 1 copies by construction; the first parity row of
       the generator is all ones, so that one is byte for byte the data) */
    if (g->k == 1 && g->m > 0) {
        for (unsigned j = 0; j < g->m; j++)
            CHECK(m->clen[1 + j] == m->clen[0]);
        CHECK(memcmp(m->cells[1], m->cells[0], m->clen[0]) == 0);
    }
}

enum { DK_ABSENT, DK_IOERR, DK_FLIP, DK_TRUNC, DK_DAMAGED, DK_KINDS };

static int popcount(unsigned x) { return __builtin_popcount(x); }

/* The ranges a reader may ask: the whole object, the ends, and the neighbourhood of boundaries of cells and stripes. */
typedef struct range {
    uint64_t off, len;
} range;

static size_t make_ranges(const chunk_geom *g, range *out, size_t cap)
{
    size_t n = 0;
    uint64_t L = g->len, cell = g->cell, stripe = cell * g->k;
#define ADD(o, l)                                    \
    do {                                             \
        uint64_t o_ = (o), l_ = (l);                 \
        if (n < cap && o_ < L && l_ > 0 && o_ + l_ <= L) \
            out[n].off = o_, out[n++].len = l_;      \
    } while (0)
    ADD(0, L);
    ADD(0, 1);
    ADD(L - 1, 1);
    ADD(0, L > 1 ? L - 1 : 1);
    ADD(1, L > 1 ? L - 1 : 1);
    uint64_t bounds[] = {cell, stripe, stripe + cell, L > cell ? L - cell : 1, (chunk_nstripes(g) - 1) * stripe};
    for (size_t i = 0; i < sizeof bounds / sizeof *bounds; i++) {
        uint64_t b = bounds[i];
        ADD(b ? b - 1 : 0, 2);
        ADD(b, cell);
        ADD(b + 1, cell > 1 ? cell - 1 : 1);
        ADD(b > cell ? b - cell : 0, 2 * cell);
        ADD(b > 3 ? b - 3 : 0, stripe + 7);
    }
    for (int i = 0; i < 6; i++) {
        uint64_t o = rnd() % L;
        ADD(o, 1 + rnd() % (L - o));
    }
#undef ADD
    return n;
}

static void damage_mem(msrc *m, unsigned pos, int kind, uint8_t **saved, size_t *saved_len)
{
    /* the caller restores through saved; flips and truncations are real changes of the bytes the reader gets */
    *saved = malloc(m->clen[pos] + 1);
    memcpy(*saved, m->cells[pos], m->clen[pos]);
    *saved_len = m->clen[pos];
    switch (kind) {
    case DK_ABSENT:
        m->fail[pos] = CHUNK_ST_ABSENT;
        break;
    case DK_IOERR:
        m->fail[pos] = CHUNK_ST_IOERR;
        break;
    case DK_DAMAGED:
        m->fail[pos] = CHUNK_ST_DAMAGED;
        break;
    case DK_FLIP: {
        uint64_t nc = chunk_pos_cells(&m->g, pos);
        bool any = false;
        for (uint64_t i = 0; i < nc; i++)
            if (rnd() & 1 || (i == nc - 1 && !any)) { /* some cells of the chunk, at least one */
                uint64_t cl = chunk_pos_cell_len(&m->g, pos, i);
                m->cells[pos][i * m->g.cell + rnd() % cl] ^= (uint8_t)(1 + rnd() % 255);
                any = true;
            }
        break;
    }
    case DK_TRUNC:
        m->clen[pos] = (size_t)(rnd() % (m->clen[pos] ? m->clen[pos] : 1)); /* a read past it is an error */
        break;
    }
}

static void restore_mem(msrc *m, unsigned pos, uint8_t *saved, size_t len)
{
    memcpy(m->cells[pos], saved, len);
    m->clen[pos] = len;
    m->fail[pos] = 0;
    free(saved);
}

/* Every set of up to m bad positions, every kind: reads equal the original; m + 1 bad is an error. */
static void mem_exhaustive(unsigned k, unsigned m, uint32_t cell, uint64_t len, const char *label)
{
    chunk_geom g;
    CHECK(chunk_geom_make(&g, k, m, cell, len) == 0);
    uint8_t *obj = malloc(len);
    fill(obj, len);
    msrc ms;
    ms_build(&ms, &g, obj);
    check_layout(&ms, obj);
    chunk_source src = ms_source(&ms);
    unsigned np = chunk_npos(&g);
    range rg[64];
    size_t nr = make_ranges(&g, rg, 64);
    uint8_t *buf = malloc(len + 1);
    uint64_t reads = 0, patterns = 0, refused = 0;
    for (unsigned mask = 0; mask < (1u << np); mask++) {
        int pc = popcount(mask);
        if (pc > (int)m + 1)
            continue;
        if (pc == (int)m + 1 && (rnd() % 9) != 0 && np > 8) /* above m: a sample for the large shapes */
            continue;
        patterns++;
        uint8_t *saved[CHUNK_POS_MAX] = {0};
        size_t slen[CHUNK_POS_MAX];
        bool no_flip = true, all_hard = true; /* hard: the whole chunk is unusable (flips and cuts may spare a stripe) */
        for (unsigned p = 0; p < np; p++)
            if (mask >> p & 1) {
                int kind = (int)(rnd() % DK_KINDS);
                if (kind == DK_FLIP)
                    no_flip = false;
                if (kind == DK_FLIP || kind == DK_TRUNC)
                    all_hard = false;
                damage_mem(&ms, p, kind, &saved[p], &slen[p]);
            }
        for (int use_rec = 0; use_rec < 2; use_rec++) {
            const uint64_t *rec = use_rec ? ms.rec : NULL;
            chunk_report rep;
            /* the whole object: with up to m bad positions it is exact, with m + 1 it is refused */
            memset(buf, 0xA5, len);
            int rc = chunk_read_range(&src, &g, rec, 0, len, buf, 0, &rep);
            reads++;
            if (pc <= (int)m) {
                CHECK(rc == 0 && memcmp(buf, obj, len) == 0);
            } else if (rc == 0) {
                CHECK(memcmp(buf, obj, len) == 0); /* never wrong bytes */
                CHECK(!all_hard);                  /* the first stripe is full: m + 1 lost chunks cannot be read */
            } else {
                CHECK(rc == TSDB_ERR_CORRUPT);
                refused++;
            }
            for (size_t i = 1; i < nr; i++) {
                memset(buf, 0xA5, rg[i].len);
                rc = chunk_read_range(&src, &g, rec, rg[i].off, rg[i].len, buf, 0, &rep);
                reads++;
                if (rc == 0)
                    CHECK(memcmp(buf, obj + rg[i].off, (size_t)rg[i].len) == 0);
                else
                    CHECK(pc > (int)m && rc == TSDB_ERR_CORRUPT);
                if (pc <= (int)m && no_flip) { /* RAW: the same bytes from the same byte range of the others */
                    memset(buf, 0xA5, rg[i].len);
                    rc = chunk_read_range(&src, &g, NULL, rg[i].off, rg[i].len, buf, CHUNK_RR_RAW, &rep);
                    reads++;
                    CHECK(rc == 0 && memcmp(buf, obj + rg[i].off, (size_t)rg[i].len) == 0);
                }
            }
        }
        for (unsigned p = 0; p < np; p++)
            if (saved[p])
                restore_mem(&ms, p, saved[p], slen[p]);
    }
    CHECK(refused > 0);
    free(buf);
    free(obj);
    ms_free(&ms);
    printf("  %-34s %6" PRIu64 " patterns, %8" PRIu64 " reads: exact up to m bad, an error above\n", label, patterns,
           reads);
}

static void test_memory(void)
{
    /* the shapes of the design (E1): 4+2, 8+2, 8+4, 16+4, 3 copies as 1+2, and what small objects derive */
    static const struct {
        unsigned k, m;
        const char *label;
    } shapes[] = {{4, 2, "4+2"}, {8, 2, "8+2"}, {8, 4, "8+4"}, {16, 4, "16+4"}, {1, 2, "3 copies (1+2)"},
                  {2, 1, "2+1"}, {3, 1, "3+1"}, {5, 2, "5+2"}, {1, 1, "mirror (1+1)"}, {16, 1, "16+1"}};
    for (size_t i = 0; i < sizeof shapes / sizeof *shapes; i++) {
        unsigned k = shapes[i].k, m = shapes[i].m;
        uint32_t cell = 32;
        /* two full stripes, then a stripe of k/2 + 1 cells whose last cell is short */
        uint64_t len = (uint64_t)cell * (2 * k + k / 2 + 1) - 11;
        mem_exhaustive(k, m, cell, len, shapes[i].label);
    }
    /* small objects: k' below k; cells fewer than the data chunks the volume has */
    mem_exhaustive(3, 2, 16, 16 * 3 + 5, "derived k' = 3 of 8+2");
    mem_exhaustive(2, 4, 8, 8 * 5, "k' = 2 of 8+4, whole cells");
    mem_exhaustive(1, 4, 100, 37, "one short cell, 1+4");
    mem_exhaustive(7, 3, 1, 7 * 4 + 3, "cells of one byte");
}

/* ---------------------------------------------------------------- the chunk file image */
static void test_image(void)
{
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 3, 2, 40, 40 * 7 + 9) == 0);
    uint8_t *obj = malloc(g.len);
    fill(obj, g.len);
    msrc ms;
    ms_build(&ms, &g, obj);
    int images = 0;
    for (unsigned pos = 0; pos < chunk_npos(&g); pos++) {
        chunk_hdr h;
        memset(&h, 0, sizeof h);
        memset(h.vuuid, 0x11, 16);
        memset(h.oid, 0x22, 16);
        h.epoch = 77;
        h.g = g;
        h.pos = (uint16_t)pos;
        h.chunk_len = chunk_pos_len(&g, pos);
        size_t n;
        uint8_t *img = chunk_image_build(&h, ms.cells[pos], ms.sums[pos], &n);
        CHECK(img && n == chunk_file_size(&g, pos));
        chunk_hdr back;
        const uint8_t *cells, *sums;
        CHECK(chunk_image_parse(img, n, true, &back, &cells, &sums) == 0);
        CHECK(back.epoch == 77 && back.pos == pos && memcmp(&back.g, &g, sizeof g) == 0 && back.chunk_len == h.chunk_len);
        CHECK(memcmp(cells, ms.cells[pos], ms.clen[pos]) == 0);
        /* every single-byte change anywhere is refused (the cell area by its sums, which the check reads) */
        for (size_t i = 0; i < n; i++) {
            img[i] ^= 0x10;
            CHECK(chunk_image_parse(img, n, true, &back, &cells, &sums) != 0);
            img[i] ^= 0x10;
            images++;
        }
        /* every truncation and an extension */
        for (size_t t = 0; t < n; t++)
            CHECK(chunk_image_parse(img, t, true, &back, &cells, &sums) != 0);
        uint8_t *longer = realloc(img, n + 1);
        longer[n] = 0;
        CHECK(chunk_image_parse(longer, n + 1, true, &back, &cells, &sums) != 0);
        CHECK(chunk_image_parse(longer, n, true, &back, &cells, &sums) == 0);
        free(longer);
    }
    ms_free(&ms);
    free(obj);
    printf("  chunk image: round trip, %d single-byte changes, every truncation and an extension refused\n", images);
}

/* ---------------------------------------------------------------- files, stores, backend */
typedef struct fx { /* a backend of n stores with one object in it */
    char dir[PATH_MAX + 32];
    char paths[6][PATH_MAX + 64];
    const char *pp[6];
    int n;
    chunk_backend *be;
    uint32_t vol;
    uint8_t vuuid[16], oid[16];
    chunk_geom g;
    uint8_t *obj;
    uint64_t *rec;
    int base;
} fx;

static void fx_path(const fx *f, unsigned pos, char *out, size_t cap)
{
    char hex[33];
    chunk_oid_hex(f->oid, hex);
    int st = (f->base + (int)pos) % f->n;
    snprintf(out, cap, "%s/s%u/o%s.%u.chunk", f->paths[st], f->vol, hex, pos);
}

static void fx_make(fx *f, const char *tag, int nstores, unsigned k, unsigned m, uint32_t cell, uint64_t len,
                    uint64_t epoch)
{
    memset(f, 0, sizeof *f);
    fresh(tag, f->dir, sizeof f->dir);
    f->n = nstores;
    for (int i = 0; i < nstores; i++) {
        snprintf(f->paths[i], sizeof f->paths[i], "%s/st%d", f->dir, i);
        f->pp[i] = f->paths[i];
        CHECK(chunk_store_init(f->paths[i], NULL, NULL) == 0);
    }
    CHECK(chunk_be_open(&f->be, f->pp, nstores, NULL) == 0);
    f->vol = 3;
    chunk_random(f->vuuid, 16);
    chunk_random(f->oid, 16);
    if (cell)
        CHECK(chunk_geom_make(&f->g, k, m, cell, len) == 0);
    else
        CHECK(chunk_geom_derive(&f->g, k, m, len) == 0);
    f->obj = malloc(len);
    fill(f->obj, len);
    f->rec = calloc(chunk_sums_total(&f->g) + 1, 8);
    f->base = chunk_be_place(f->be, f->oid, 0);
    CHECK(chunk_be_put_object(f->be, f->vol, f->vuuid, f->oid, &f->g, epoch, f->obj, ~0u, f->rec) == 0);
}

static void fx_free(fx *f)
{
    chunk_be_close(f->be);
    free(f->obj);
    free(f->rec);
}

static uint8_t *slurp(const char *path, size_t *n)
{
    int fd = open(path, O_RDONLY);
    struct stat sb;
    if (fd < 0 || fstat(fd, &sb) != 0) {
        *n = 0;
        return NULL;
    }
    uint8_t *b = malloc((size_t)sb.st_size + 1);
    size_t got = 0;
    while (got < (size_t)sb.st_size) {
        ssize_t r = read(fd, b + got, (size_t)sb.st_size - got);
        if (r <= 0)
            break;
        got += (size_t)r;
    }
    close(fd);
    *n = got;
    return b;
}

static void spit(const char *path, const uint8_t *b, size_t n)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    CHECK(fd >= 0);
    if (fd >= 0) {
        CHECK(write(fd, b, n) == (ssize_t)n);
        close(fd);
    }
}

enum { FK_ABSENT, FK_FLIP_CELL, FK_FLIP_HDR, FK_FLIP_TAIL, FK_TRUNC, FK_EMPTY, FK_ZEROS, FK_SWAP, FK_OTHER_OBJ, FK_KINDS };

/* Damages the file of `pos`; the original bytes go to *saved so the caller can put them back. */
static void damage_file(fx *f, unsigned pos, int kind, uint8_t **saved, size_t *sn)
{
    char path[PATH_MAX + 128];
    fx_path(f, pos, path, sizeof path);
    *saved = slurp(path, sn);
    size_t n = *sn;
    uint8_t *b = malloc(n + 1);
    memcpy(b, *saved, n);
    uint64_t cells = chunk_pos_len(&f->g, pos);
    switch (kind) {
    case FK_ABSENT:
        unlink(path);
        free(b);
        return;
    case FK_FLIP_CELL:
        b[CHUNK_HDR_BYTES + rnd() % cells] ^= (uint8_t)(1 + rnd() % 255);
        break;
    case FK_FLIP_HDR:
        b[rnd() % CHUNK_HDR_BYTES] ^= (uint8_t)(1 + rnd() % 255);
        break;
    case FK_FLIP_TAIL:
        b[CHUNK_HDR_BYTES + cells + rnd() % (n - CHUNK_HDR_BYTES - cells)] ^= (uint8_t)(1 + rnd() % 255);
        break;
    case FK_TRUNC:
        n = (size_t)(rnd() % n);
        break;
    case FK_EMPTY:
        n = 0;
        break;
    case FK_ZEROS:
        memset(b, 0, n);
        break;
    case FK_SWAP: { /* another position's file under this name (misdirected, or a bad rename) */
        char other[PATH_MAX + 128];
        fx_path(f, (pos + 1) % chunk_npos(&f->g), other, sizeof other);
        size_t on;
        uint8_t *ob = slurp(other, &on);
        free(b);
        b = ob;
        n = on;
        break;
    }
    case FK_OTHER_OBJ: { /* the same position of an object with another oid: valid in itself, not this one's */
        chunk_hdr h;
        const uint8_t *cl, *sl;
        CHECK(chunk_image_parse(*saved, n, false, &h, &cl, &sl) == 0);
        uint64_t nc = chunk_pos_cells(&h.g, h.pos), *sums = malloc((nc + 1) * 8);
        for (uint64_t i = 0; i < nc; i++)
            sums[i] = chunk_le64(sl + 8 * i);
        h.oid[3] ^= 1;
        free(b);
        b = chunk_image_build(&h, cl, sums, &n);
        free(sums);
        break;
    }
    }
    spit(path, b, n);
    free(b);
}

static void restore_file(fx *f, unsigned pos, uint8_t *saved, size_t n)
{
    char path[PATH_MAX + 128];
    fx_path(f, pos, path, sizeof path);
    spit(path, saved, n);
    free(saved);
}

static void file_exhaustive(const char *label, unsigned k, unsigned m, uint32_t cell, uint64_t len, int nstores,
                            unsigned sample)
{
    fx f;
    fx_make(&f, "fx-ex", nstores, k, m, cell, len, 1);
    unsigned np = chunk_npos(&f.g);
    range rg[64];
    size_t nr = make_ranges(&f.g, rg, 64);
    uint8_t *buf = malloc(len + 1);
    uint64_t patterns = 0, reads = 0;
    for (unsigned mask = 0; mask < (1u << np); mask++) {
        int pc = popcount(mask);
        if (pc > (int)m + 1 || (sample && pc > 0 && rnd() % sample != 0))
            continue;
        if (pc == (int)m + 1 && (rnd() % 4) != 0)
            continue;
        patterns++;
        uint8_t *saved[CHUNK_POS_MAX] = {0};
        size_t sn[CHUNK_POS_MAX];
        for (unsigned p = 0; p < np; p++)
            if (mask >> p & 1)
                damage_file(&f, p, (int)(rnd() % FK_KINDS), &saved[p], &sn[p]);
        chunk_obj *o = NULL;
        int rc = chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, f.rec, &o);
        if (pc <= (int)m) {
            CHECK(rc == 0);
        }
        if (rc == 0) {
            CHECK(memcmp(chunk_obj_geom(o), &f.g, sizeof f.g) == 0); /* from the headers: the object's own */
            for (size_t i = 0; i < nr; i++) {
                memset(buf, 0xA5, rg[i].len);
                chunk_report rep;
                int r = chunk_obj_read(o, rg[i].off, rg[i].len, buf, 0, &rep);
                reads++;
                if (r == 0)
                    CHECK(memcmp(buf, f.obj + rg[i].off, (size_t)rg[i].len) == 0);
                else
                    CHECK(pc > (int)m && r == TSDB_ERR_CORRUPT);
                if (pc <= (int)m)
                    CHECK(r == 0);
            }
            chunk_obj_close(o);
        } else {
            CHECK(pc > (int)m && (rc == TSDB_ERR_CORRUPT || rc == TSDB_ERR_NOTFOUND));
        }
        for (unsigned p = 0; p < np; p++)
            if (saved[p])
                restore_file(&f, p, saved[p], sn[p]);
    }
    free(buf);
    fx_free(&f);
    printf("  files, %-22s %6" PRIu64 " patterns, %6" PRIu64 " reads: absent, flipped, truncated, empty, zeros, "
           "swapped\n", label, patterns, reads);
}

static void test_files(void)
{
    file_exhaustive("4+2", 4, 2, 48, 48 * 9 + 5, 3, 0);
    file_exhaustive("8+2", 8, 2, 40, 40 * 19 + 7, 4, 0);
    file_exhaustive("8+4 (sampled)", 8, 4, 40, 40 * 19 + 7, 4, 5);
    file_exhaustive("16+4 (sampled)", 16, 4, 24, 24 * 37 + 5, 3, 120);
    file_exhaustive("3 copies (1+2)", 1, 2, 64, 64 * 5 + 3, 3, 0);
}

/* A large object with derived geometry (cells of E7), reads at random, the full set of failures. */
static void test_derived(void)
{
    static const struct {
        unsigned k, m;
        uint64_t len;
    } t[] = {{16, 4, 3u << 20}, {8, 2, (5u << 20) + 12345}, {4, 2, 1000000}, {8, 4, 70000}, {8, 2, 10000}};
    for (size_t i = 0; i < sizeof t / sizeof *t; i++) {
        fx f;
        fx_make(&f, "fx-derived", 4, t[i].k, t[i].m, 0, t[i].len, 2);
        unsigned np = chunk_npos(&f.g);
        uint8_t *buf = malloc(t[i].len);
        for (int round = 0; round < (quick ? 3 : 8); round++) {
            uint8_t *saved[CHUNK_POS_MAX] = {0};
            size_t sn[CHUNK_POS_MAX];
            unsigned nbad = round % (t[i].m + 1), picked = 0;
            while (picked < nbad) {
                unsigned p = (unsigned)(rnd() % np);
                if (saved[p])
                    continue;
                damage_file(&f, p, round & 1 ? FK_FLIP_CELL : FK_ABSENT, &saved[p], &sn[p]);
                picked++;
            }
            chunk_obj *o = NULL;
            CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, NULL, &o) == 0);
            for (int q = 0; q < 12; q++) {
                uint64_t off = rnd() % t[i].len, len = 1 + rnd() % (t[i].len - off);
                if (q == 0)
                    off = 0, len = t[i].len;
                chunk_report rep;
                CHECK(chunk_obj_read(o, off, len, buf, 0, &rep) == 0 && memcmp(buf, f.obj + off, (size_t)len) == 0);
                if (nbad > 0 && q == 0)
                    CHECK(rep.decoded_cells > 0 || rep.bad_cells == 0);
            }
            chunk_obj_close(o);
            for (unsigned p = 0; p < np; p++)
                if (saved[p])
                    restore_file(&f, p, saved[p], sn[p]);
        }
        free(buf);
        fx_free(&f);
    }
    printf("  derived geometry (E7 cells, k' below k) at 4 KiB to 5 MiB: random ranges with 0 to m chunks lost\n");
}

/* A chunk of another encoding of the same object id: self-consistent, caught only by the object record. */
static void test_other_encoding(void)
{
    fx f;
    fx_make(&f, "fx-enc", 3, 4, 2, 32, 32 * 10 + 3, 1);
    char path[PATH_MAX + 128];
    fx_path(&f, 1, path, sizeof path);
    size_t n1;
    uint8_t *first = slurp(path, &n1);
    /* the second encoding: same oid, other bytes, a higher epoch */
    uint8_t *obj2 = malloc(f.g.len);
    fill(obj2, f.g.len);
    uint64_t *rec2 = calloc(chunk_sums_total(&f.g) + 1, 8);
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, f.oid, &f.g, 2, obj2, ~0u, rec2) == 0);
    spit(path, first, n1); /* position 1 goes back to the first encoding's chunk */
    free(first);
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, rec2, &o) == 0);
    uint8_t *buf = malloc(f.g.len);
    chunk_report rep;
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, obj2, f.g.len) == 0);
    CHECK(rep.decoded_cells > 0);
    chunk_obj_close(o);
    free(buf);
    free(obj2);
    free(rec2);
    fx_free(&f);
    printf("  a chunk of another encoding of the object is an erasure when the object record's sums are given\n");
}

/* The geometry is the object's: a reader whose settings differ still reads it. */
static void test_geometry_from_object(void)
{
    chunk_settings_k = 4;
    chunk_settings_m = 2; /* "today's settings": the object below was written under 8+2 */
    fx f;
    fx_make(&f, "fx-geom", 5, 8, 2, 40, 40 * 21 + 5, 1);
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, NULL, &o) == 0);
    uint8_t *buf = malloc(f.g.len);
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, NULL) == 0 && memcmp(buf, f.obj, f.g.len) == 0);
    CHECK(chunk_obj_geom(o)->k == 8 && chunk_obj_geom(o)->m == 2 && chunk_obj_geom(o)->cell == 40);
    chunk_obj_close(o);
    free(buf);
    fx_free(&f);
    printf("  the layout is the object's own (headers), not today's settings\n");
}

/* A short read is an error, never the end of the file: the chunk shrinks after it was opened. */
static void test_short_read(void)
{
    fx f;
    fx_make(&f, "fx-short", 3, 4, 2, 64, 64 * 12 + 9, 1);
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, NULL, &o) == 0);
    char path[PATH_MAX + 128];
    fx_path(&f, 0, path, sizeof path);
    CHECK(truncate(path, CHUNK_HDR_BYTES + 10) == 0); /* under the open handle: reads at 10 on find the end */
    uint8_t *buf = malloc(f.g.len);
    memset(buf, 0xA5, f.g.len);
    chunk_report rep;
    /* raw: nothing checks the bytes, so only the error saves them; verified: the sums do as well */
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, CHUNK_RR_RAW, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0);
    CHECK(rep.st[0] == CHUNK_ST_IOERR && rep.decoded_cells > 0);
    memset(buf, 0xA5, f.g.len);
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0);
    chunk_obj_close(o);
    free(buf);
    fx_free(&f);
    printf("  a chunk that shrinks under an open handle: the short read is an error, the bytes come from the others\n");
}

/* Range arguments, and the writer's own checks. */
static void test_args_and_writer(void)
{
    fx f;
    fx_make(&f, "fx-args", 2, 3, 1, 50, 50 * 7 + 1, 1);
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, f.rec, &o) == 0);
    uint8_t buf[1024];
    CHECK(chunk_obj_read(o, 0, 0, buf, 0, NULL) == 0 && chunk_obj_read(o, f.g.len, 0, buf, 0, NULL) == 0);
    CHECK(chunk_obj_read(o, f.g.len, 1, buf, 0, NULL) == TSDB_ERR_INVALID);
    CHECK(chunk_obj_read(o, 1, f.g.len, buf, 0, NULL) == TSDB_ERR_INVALID);
    CHECK(chunk_obj_read(o, UINT64_MAX, 2, buf, 0, NULL) == TSDB_ERR_INVALID);
    chunk_obj_close(o);
    /* a writer: wrong cell length, a given sum that is wrong, missing cells; nothing becomes visible */
    chunk_ident id = {.volume = f.vol, .pos = 0};
    memcpy(id.vuuid, f.vuuid, 16);
    chunk_random(id.oid, 16);
    chunk_store *st = chunk_be_store(f.be, 0);
    chunk_wr *w;
    CHECK(chunk_wr_open(st, &id, &f.g, 1, &w) == 0);
    uint8_t cell[64] = {1};
    CHECK(chunk_wr_cell(w, cell, 49, false, 0) == TSDB_ERR_INVALID);
    chunk_wr_abort(w);
    CHECK(chunk_wr_open(st, &id, &f.g, 1, &w) == 0);
    CHECK(chunk_wr_cell(w, cell, 50, true, xxh64(cell, 50, 0) ^ 1) == TSDB_ERR_CORRUPT); /* what a server checks (E26) */
    CHECK(chunk_wr_commit(w) != 0);
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &id, &rd) == TSDB_ERR_NOTFOUND);
    /* a cell refused for its sum poisons the writer: the cells that follow cannot make up a whole chunk without it */
    CHECK(chunk_wr_open(st, &id, &f.g, 1, &w) == 0);
    CHECK(chunk_wr_cell(w, cell, 50, true, xxh64(cell, 50, 0) ^ 1) == TSDB_ERR_CORRUPT);
    for (int i = 0; i < 3; i++)
        CHECK(chunk_wr_cell(w, cell, 50, false, 0) != 0);
    CHECK(chunk_wr_commit(w) != 0);
    CHECK(chunk_rd_open(st, &id, &rd) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_wr_open(st, &id, &f.g, 1, &w) == 0);
    CHECK(chunk_wr_cell(w, cell, 50, true, xxh64(cell, 50, 0)) == 0);
    CHECK(chunk_wr_commit(w) == TSDB_ERR_INVALID); /* only one cell of three */
    CHECK(chunk_rd_open(st, &id, &rd) == TSDB_ERR_NOTFOUND);
    /* a put with the sums of the encode, and its scrub */
    uint64_t sums[16];
    uint8_t chunk0[400];
    fill(chunk0, sizeof chunk0);
    uint64_t pl = chunk_pos_len(&f.g, 0), off = 0;
    for (uint64_t i = 0; i < chunk_pos_cells(&f.g, 0); i++) {
        uint64_t cl = chunk_pos_cell_len(&f.g, 0, i);
        sums[i] = xxh64(chunk0 + off, cl, 0);
        off += cl;
    }
    CHECK(pl <= sizeof chunk0 && chunk_store_put(st, &id, &f.g, 1, chunk0, sums) == 0);
    CHECK(chunk_rd_open(st, &id, &rd) == 0);
    uint64_t bad = 99;
    CHECK(chunk_rd_scrub(rd, &bad) == 0 && bad == 0);
    uint8_t back[400];
    CHECK(chunk_rd_read(rd, 0, back, pl) == 0 && memcmp(back, chunk0, pl) == 0);
    CHECK(chunk_rd_read(rd, 1, back, pl) == TSDB_ERR_INVALID); /* past the cells */
    CHECK(chunk_rd_hdr(rd)->epoch == 1 && chunk_rd_hdr(rd)->pos == 0);
    chunk_rd_close(rd);
    sums[0] ^= 1;
    CHECK(chunk_store_put(st, &id, &f.g, 1, chunk0, sums) == TSDB_ERR_CORRUPT); /* the bytes are not the sum the sender said */
    /* a put over an existing chunk replaces it whole (a repair) */
    CHECK(chunk_store_put(st, &id, &f.g, 1, chunk0, NULL) == 0);
    fx_free(&f);
    printf("  the writer refuses a wrong cell length, a wrong given sum and an incomplete chunk, leaving nothing "
           "visible\n");
}

/* ---------------------------------------------------------------- stores, EPOCH, fences */
static int count_listed(void *ctx, const chunk_listed *c)
{
    int *n = ctx;
    if (c->status == CHUNK_ST_OK)
        (*n)++;
    else
        (*n) += 1000;
    return 0;
}

static void epoch_page_flip(const char *store, unsigned vol, int slot)
{
    char p[PATH_MAX + 64];
    snprintf(p, sizeof p, "%s/s%u/EPOCH", store, vol);
    int fd = open(p, O_RDWR);
    CHECK(fd >= 0);
    uint8_t b = 0;
    CHECK(pread(fd, &b, 1, slot * 4096 + 9) == 1);
    b ^= 0x40;
    CHECK(pwrite(fd, &b, 1, slot * 4096 + 9) == 1);
    close(fd);
}

static void test_stores(void)
{
    char dir[PATH_MAX + 32], sp[PATH_MAX + 64];
    fresh("stores", dir, sizeof dir);
    snprintf(sp, sizeof sp, "%s/a", dir);
    uint8_t id[16], other[16];
    chunk_store *st;
    CHECK(chunk_store_open(sp, NULL, &st) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_store_init(sp, NULL, id) == 0);
    CHECK(chunk_store_init(sp, NULL, other) == TSDB_ERR_INVALID); /* its id is not replaced */
    CHECK(chunk_store_open(sp, id, &st) == 0 && memcmp(chunk_store_id(st), id, 16) == 0);
    chunk_store_close(st);
    memcpy(other, id, 16);
    other[7] ^= 1;
    fprintf(stderr, "  (a refusal is logged next: another disk than the one told)\n");
    CHECK(chunk_store_open(sp, other, &st) == CHUNK_ERR_STORE_ID); /* a disk that came back as another (E27) */
    /* META damaged */
    char meta[PATH_MAX + 80];
    snprintf(meta, sizeof meta, "%s/META", sp);
    size_t n;
    uint8_t *m = slurp(meta, &n);
    quiet(true);
    for (size_t i = 0; i < n; i++) {
        m[i] ^= 0x01;
        spit(meta, m, n);
        CHECK(chunk_store_open(sp, NULL, &st) == TSDB_ERR_CORRUPT);
        m[i] ^= 0x01;
    }
    quiet(false);
    spit(meta, m, n);
    CHECK(chunk_store_open(sp, id, &st) == 0);
    chunk_store_close(st);
    /* SEC-05: chunk_store_init2 must refuse symlinked target directories (with or without trailing slash) */
    char target[PATH_MAX + 64], link[PATH_MAX + 64], link_sl[PATH_MAX + 66], tmeta[PATH_MAX + 80];
    snprintf(target, sizeof target, "%s/real_dir", dir);
    snprintf(link, sizeof link, "%s/sym_dir", dir);
    snprintf(link_sl, sizeof link_sl, "%s/sym_dir/", dir);
    snprintf(tmeta, sizeof tmeta, "%s/META", target);
    CHECK(mkdir(target, 0755) == 0 && symlink(target, link) == 0);
    CHECK(chunk_store_init(link, NULL, other) == TSDB_ERR_IO);
    CHECK(chunk_store_init(link_sl, NULL, other) == TSDB_ERR_IO);
    CHECK(access(tmeta, F_OK) != 0);
    free(m);

    /* EPOCH: raised durably, never lowered, torn slots */
    CHECK(chunk_store_open(sp, id, &st) == 0);
    CHECK(chunk_store_epoch(st, 5) == 0);
    CHECK(chunk_store_raise(st, 5, 4) == 0 && chunk_store_epoch(st, 5) == 4);
    CHECK(chunk_store_raise(st, 5, 2) == 0 && chunk_store_epoch(st, 5) == 4); /* never back */
    CHECK(chunk_store_raise(st, 5, 9) == 0 && chunk_store_epoch(st, 5) == 9);
    chunk_store_close(st);
    CHECK(chunk_store_open(sp, id, &st) == 0 && chunk_store_epoch(st, 5) == 9);
    chunk_store_close(st);
    for (int slot = 0; slot < 2; slot++) { /* one slot torn: the other holds the value before, or this one */
        epoch_page_flip(sp, 5, slot);
        CHECK(chunk_store_open(sp, id, &st) == 0);
        uint64_t e = chunk_store_epoch(st, 5);
        /* a torn newest slot is a torn store or rot, and they look alike: the other slot (the value before) is used.
           The backend's fence is the maximum over its stores, which covers it where there are several. */
        CHECK(e == (slot == 0 ? 4u : 12u));
        CHECK(chunk_store_raise(st, 5, 12 + (uint64_t)slot) == 0); /* the torn slot is the older generation: rewritten */
        chunk_store_close(st);
        CHECK(chunk_store_open(sp, id, &st) == 0 && chunk_store_epoch(st, 5) == 12 + (uint64_t)slot);
        chunk_store_close(st);
    }
    epoch_page_flip(sp, 5, 0);
    epoch_page_flip(sp, 5, 1);
    fprintf(stderr, "  (a refusal is logged next: both EPOCH slots bad)\n");
    CHECK(chunk_store_open(sp, id, &st) == TSDB_ERR_CORRUPT); /* the fence is lost: the open fails, it is not guessed */

    /* no EPOCH beside chunks: the open fails; an empty volume directory is fine */
    snprintf(sp, sizeof sp, "%s/b", dir);
    CHECK(chunk_store_init(sp, id, NULL) == 0 && chunk_store_open(sp, id, &st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 2, 1, 16, 40) == 0);
    chunk_ident ci = {.volume = 7, .pos = 0};
    memset(ci.vuuid, 5, 16);
    memset(ci.oid, 6, 16);
    uint8_t cells[64];
    fill(cells, sizeof cells);
    CHECK(chunk_store_put(st, &ci, &g, 3, cells, NULL) == 0);
    chunk_store_close(st);
    char ep[PATH_MAX + 80];
    snprintf(ep, sizeof ep, "%s/s7/EPOCH", sp);
    char sv[PATH_MAX + 80];
    snprintf(sv, sizeof sv, "%s/s7/EPOCH.saved", sp);
    CHECK(rename(ep, sv) == 0);
    fprintf(stderr, "  (a refusal is logged next: chunks but no EPOCH)\n");
    CHECK(chunk_store_open(sp, id, &st) == TSDB_ERR_CORRUPT);
    CHECK(rename(sv, ep) == 0);

    /* tmp_* files a dead writer left are removed at open; list sees only chunks; damage shows in list */
    char tmp[PATH_MAX + 96];
    snprintf(tmp, sizeof tmp, "%s/s7/tmp_o00.0.0", sp);
    spit(tmp, cells, 10);
    CHECK(chunk_store_open(sp, id, &st) == 0 && access(tmp, F_OK) != 0);
    int listed = 0;
    CHECK(chunk_store_list(st, 7, true, count_listed, &listed) == 0 && listed == 1);
    CHECK(chunk_store_list(st, 99, true, count_listed, &listed) == 0 && listed == 1); /* no such volume: nothing */
    char cf[PATH_MAX + 160], hex[33];
    chunk_oid_hex(ci.oid, hex);
    snprintf(cf, sizeof cf, "%s/s7/o%s.0.chunk", sp, hex);
    size_t cn;
    uint8_t *cb = slurp(cf, &cn);
    cb[CHUNK_HDR_BYTES] ^= 1;
    spit(cf, cb, cn);
    listed = 0;
    CHECK(chunk_store_list(st, 7, false, count_listed, &listed) == 0 && listed == 1); /* a header-only listing */
    listed = 0;
    CHECK(chunk_store_list(st, 7, true, count_listed, &listed) == 0 && listed == 1); /* cells are the scrub's */
    chunk_rd *rd = NULL;
    uint64_t bad = 0;
    CHECK(chunk_rd_open(st, &ci, &rd) == 0 && chunk_rd_scrub(rd, &bad) == 0 && bad == 1);
    chunk_rd_close(rd);
    cb[CHUNK_HDR_BYTES] ^= 1;
    cb[5] ^= 1;
    spit(cf, cb, cn);
    listed = 0;
    CHECK(chunk_store_list(st, 7, false, count_listed, &listed) == 0 && listed == 1000);
    chunk_store_close(st);
    free(cb);
    printf("  stores: META and the store id, EPOCH (never back, torn slot, both bad, none beside chunks), tmp_* removed, "
           "list\n");
}

static void test_fences(void)
{
    fx f;
    fx_make(&f, "fx-fence", 3, 4, 2, 32, 32 * 11 + 1, 5);
    chunk_ident id = {.volume = f.vol, .pos = 2};
    memcpy(id.vuuid, f.vuuid, 16);
    memcpy(id.oid, f.oid, 16);
    CHECK(chunk_be_epoch(f.be, f.vol) == 5);
    /* below the epoch: refused, nothing made */
    chunk_ident id2 = id;
    chunk_random(id2.oid, 16);
    uint8_t cells[400];
    fill(cells, sizeof cells);
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 4, cells, NULL) == CHUNK_ERR_FENCED);
    chunk_rd *rd = NULL;
    CHECK(chunk_be_rd_open(f.be, &id2, &rd) == TSDB_ERR_NOTFOUND);
    uint8_t *obj2 = malloc(f.g.len);
    fill(obj2, f.g.len);
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, id2.oid, &f.g, 4, obj2, ~0u, NULL) == CHUNK_ERR_FENCED);
    CHECK(chunk_be_del(f.be, &id, 4) == CHUNK_ERR_FENCED);
    chunk_rd *r0 = NULL;
    CHECK(chunk_be_rd_open(f.be, &id, &r0) == 0); /* still there; reads are never fenced */
    chunk_rd_close(r0);
    /* at the epoch: allowed; above: raises it in every store, durably */
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, id2.oid, &f.g, 5, obj2, ~0u, NULL) == 0);
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, id2.oid, &f.g, 8, obj2, ~0u, NULL) == 0);
    CHECK(chunk_be_epoch(f.be, f.vol) == 8);
    for (int i = 0; i < 3; i++)
        CHECK(chunk_store_epoch(chunk_be_store(f.be, i), f.vol) == 8);
    /* a delete below the chunk's own writer epoch is refused even where the store's epoch is lower (E14): the chunk
       of epoch 8 is copied into a store that has only seen 6 */
    char src[PATH_MAX + 128], dst[PATH_MAX + 128], hex[33];
    chunk_oid_hex(id2.oid, hex);
    int st_of_pos0 = (chunk_be_place(f.be, id2.oid, 0)) % 3;
    snprintf(src, sizeof src, "%s/s%u/o%s.0.chunk", f.paths[st_of_pos0], f.vol, hex);
    chunk_store *fresh_st;
    char fp[PATH_MAX + 64];
    snprintf(fp, sizeof fp, "%s/fresh", f.dir);
    CHECK(chunk_store_init(fp, NULL, NULL) == 0 && chunk_store_open(fp, NULL, &fresh_st) == 0);
    CHECK(chunk_store_raise(fresh_st, f.vol, 6) == 0);
    snprintf(dst, sizeof dst, "%s/s%u/o%s.0.chunk", fp, f.vol, hex);
    size_t n;
    uint8_t *b = slurp(src, &n);
    spit(dst, b, n);
    free(b);
    chunk_ident id0 = id2;
    id0.pos = 0;
    CHECK(chunk_store_del(fresh_st, &id0, 7) == CHUNK_ERR_FENCED); /* 7 >= the store's 6, below the chunk's 8 */
    CHECK(chunk_store_epoch(fresh_st, f.vol) == 7);                /* the delete showed the store an epoch: kept */
    CHECK(chunk_store_del(fresh_st, &id0, 8) == 0);
    CHECK(chunk_store_del(fresh_st, &id0, 8) == TSDB_ERR_NOTFOUND);
    chunk_store_close(fresh_st);
    /* a delete at the epoch removes the chunk from every store that has it */
    CHECK(chunk_be_del(f.be, &id, 8) == 0);
    CHECK(chunk_be_rd_open(f.be, &id, &rd) == TSDB_ERR_NOTFOUND);
    CHECK(chunk_be_del(f.be, &id, 8) == TSDB_ERR_NOTFOUND);
    /* the fence survives a reopen, and is the maximum over the stores */
    chunk_be_close(f.be);
    f.be = NULL;
    chunk_store *s1;
    CHECK(chunk_store_open(f.paths[1], NULL, &s1) == 0 && chunk_store_raise(s1, f.vol, 11) == 0);
    chunk_store_close(s1);
    CHECK(chunk_be_open(&f.be, f.pp, 3, NULL) == 0);
    CHECK(chunk_be_epoch(f.be, f.vol) == 11);
    CHECK(chunk_be_put(f.be, 0, &id2, &f.g, 9, cells, NULL) == CHUNK_ERR_FENCED); /* store 0 only knows 8 */
    CHECK(chunk_be_see_epoch(f.be, f.vol, 12) == 0);
    CHECK(chunk_store_epoch(chunk_be_store(f.be, 0), f.vol) == 12);
    /* ids: the backend refuses a store that is not the one named */
    uint8_t ids[3 * 16];
    for (int i = 0; i < 3; i++)
        memcpy(ids + 16 * i, chunk_store_id(chunk_be_store(f.be, i)), 16);
    chunk_be_close(f.be); /* a store has one owner at a time */
    f.be = NULL;
    chunk_backend *be2;
    CHECK(chunk_be_open(&be2, f.pp, 3, ids) == 0);
    chunk_be_close(be2);
    ids[16 + 3] ^= 1;
    fprintf(stderr, "  (a refusal is logged next: a store that is not the one named)\n");
    CHECK(chunk_be_open(&be2, f.pp, 3, ids) == CHUNK_ERR_STORE_ID);
    free(obj2);
    fx_free(&f);
    printf("  fences: a put or delete below the epoch refused, above it raises every store, a delete below the chunk's "
           "epoch refused, the maximum over the stores, store ids\n");
}


/* ---------------------------------------------------------------- review round: lock, unsure EPOCH, faults */
static void test_store_lock(void)
{
    char dir[PATH_MAX + 32], sp[PATH_MAX + 64], cp[PATH_MAX + 64];
    fresh("lock", dir, sizeof dir);
    snprintf(sp, sizeof sp, "%s/a", dir);
    snprintf(cp, sizeof cp, "%s/b", dir);
    uint8_t id[16];
    CHECK(chunk_store_init(sp, NULL, id) == 0);
    chunk_store *s1 = NULL, *s2 = NULL;
    CHECK(chunk_store_open(sp, id, &s1) == 0);
    CHECK(chunk_store_raise(s1, 5, 5) == 0);
    quiet(true);
    CHECK(chunk_store_open(sp, id, &s2) == CHUNK_ERR_BUSY); /* a second owner would keep its own epoch and lower it */
    const char *twice[2] = {sp, sp};
    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, twice, 2, NULL) == CHUNK_ERR_BUSY || be == NULL);
    quiet(false);
    pid_t pid = fork(); /* another process, the same directory */
    if (pid == 0) {
        chunk_store *c = NULL;
        quiet(true);
        int rc = chunk_store_open(sp, id, &c);
        _exit(rc == CHUNK_ERR_BUSY ? 0 : 1);
    }
    int st = -1;
    CHECK(pid > 0 && waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0);
    CHECK(chunk_store_epoch(s1, 5) == 5);
    chunk_store_close(s1); /* the lock goes with the store */
    CHECK(chunk_store_open(sp, id, &s2) == 0 && chunk_store_epoch(s2, 5) == 5);
    chunk_store_close(s2);
    /* a copy of a store is the same store id twice: refused by the backend */
    sh("cp -r '%s' '%s'", sp, cp);
    const char *two[2] = {sp, cp};
    quiet(true);
    CHECK(chunk_be_open(&be, two, 2, NULL) == TSDB_ERR_INVALID);
    quiet(false);
    printf("  stores: one owner at a time (same process and another), a copy of a store refused\n");
}

/* One EPOCH slot damaged: the epoch read may be lower than the fence this store held: refuse writers until the owner
 * raises it (a torn store and rot look alike). */
static void test_unsure_epoch(void)
{
    char dir[PATH_MAX + 32], sp[PATH_MAX + 64];
    fresh("unsure", dir, sizeof dir);
    snprintf(sp, sizeof sp, "%s/a", dir);
    uint8_t id[16];
    chunk_store *st = NULL;
    CHECK(chunk_store_init(sp, NULL, id) == 0 && chunk_store_open(sp, id, &st) == 0);
    CHECK(chunk_store_raise(st, 5, 5) == 0 && chunk_store_raise(st, 5, 9) == 0); /* slot 1 holds 5, slot 0 holds 9 */
    chunk_store_close(st);
    epoch_page_flip(sp, 5, 0);
    quiet(true);
    CHECK(chunk_store_open(sp, id, &st) == 0);
    quiet(false);
    CHECK(chunk_store_epoch(st, 5) == 5 && chunk_store_epoch_unsure(st, 5));
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 2, 1, 16, 40) == 0);
    chunk_ident ci = {.volume = 5, .pos = 0};
    memset(ci.vuuid, 5, 16);
    memset(ci.oid, 6, 16);
    uint8_t cells[256]; /* the backend case below puts 3 cells of 32 bytes */
    fill(cells, sizeof cells);
    chunk_wr *w = NULL;
    CHECK(chunk_store_put(st, &ci, &g, 3, cells, NULL) == CHUNK_ERR_FENCED); /* below what is known stays fenced */
    CHECK(chunk_store_put(st, &ci, &g, 5, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_store_put(st, &ci, &g, 9, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE); /* the lost fence may be 9 */
    CHECK(chunk_store_put(st, &ci, &g, 100, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_wr_open(st, &ci, &g, 100, &w) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_store_del(st, &ci, 100) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_store_epoch(st, 5) == 5); /* a writer's epoch is not taken for the fence */
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &ci, &rd) == TSDB_ERR_NOTFOUND); /* reads go on */
    CHECK(chunk_store_raise(st, 5, 9) == 0 && !chunk_store_epoch_unsure(st, 5) && chunk_store_epoch(st, 5) == 9);
    CHECK(chunk_store_put(st, &ci, &g, 9, cells, NULL) == 0);
    chunk_store_close(st);
    CHECK(chunk_store_open(sp, id, &st) == 0 && chunk_store_epoch(st, 5) == 9 && !chunk_store_epoch_unsure(st, 5));
    chunk_store_close(st);
    /* the older slot damaged: the epoch read is right but cannot be told from the other case; raising to it clears */
    epoch_page_flip(sp, 5, 1);
    quiet(true);
    CHECK(chunk_store_open(sp, id, &st) == 0);
    quiet(false);
    CHECK(chunk_store_epoch(st, 5) == 9 && chunk_store_epoch_unsure(st, 5));
    CHECK(chunk_store_put(st, &ci, &g, 9, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_store_raise(st, 5, 9) == 0 && !chunk_store_epoch_unsure(st, 5));
    chunk_store_close(st);
    CHECK(chunk_store_open(sp, id, &st) == 0 && !chunk_store_epoch_unsure(st, 5)); /* the slot was rewritten */
    chunk_store_close(st);

    /* through the backend: a put at a higher epoch does not stand in for the lost fence; see_epoch does */
    fx f;
    fx_make(&f, "fx-unsure", 1, 2, 1, 32, 32 * 5, 4);
    chunk_be_close(f.be);
    f.be = NULL;
    epoch_page_flip(f.paths[0], f.vol, 1); /* store epoch 4 sits in slot 1 (slot 0 holds the initial 0) */
    quiet(true);
    CHECK(chunk_be_open(&f.be, f.pp, 1, NULL) == 0);
    quiet(false);
    CHECK(chunk_be_epoch(f.be, f.vol) == 0);
    chunk_ident id2 = {.volume = f.vol, .pos = 0};
    memcpy(id2.vuuid, f.vuuid, 16);
    chunk_random(id2.oid, 16);
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 7, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 0, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_be_del(f.be, &id2, 7) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_be_epoch(f.be, f.vol) == 0);
    CHECK(chunk_be_see_epoch(f.be, f.vol, 4) == 0);
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 4, cells, NULL) == 0);
    /* the older slot damaged: the fence is right (4) but unproven, and see_epoch at that very epoch makes it sure */
    chunk_be_close(f.be);
    f.be = NULL;
    epoch_page_flip(f.paths[0], f.vol, 0);
    quiet(true);
    CHECK(chunk_be_open(&f.be, f.pp, 1, NULL) == 0);
    quiet(false);
    CHECK(chunk_be_epoch(f.be, f.vol) == 4);
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 4, cells, NULL) == CHUNK_ERR_EPOCH_UNSURE);
    CHECK(chunk_be_see_epoch(f.be, f.vol, 4) == 0 && !chunk_store_epoch_unsure(chunk_be_store(f.be, 0), f.vol));
    CHECK(chunk_be_put(f.be, -1, &id2, &f.g, 4, cells, NULL) == 0);
    fx_free(&f);
    printf("  a damaged EPOCH slot: puts and deletes refused until the epoch is raised (store and backend)\n");
}

static void test_readdir_faults(void)
{
    char dir[PATH_MAX + 32], sp[PATH_MAX + 64];
    fresh("rdfault", dir, sizeof dir);
    snprintf(sp, sizeof sp, "%s/a", dir);
    uint8_t id[16];
    chunk_store *st = NULL;
    CHECK(chunk_store_init(sp, NULL, id) == 0 && chunk_store_open(sp, id, &st) == 0);
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 2, 1, 16, 40) == 0);
    chunk_ident ci = {.volume = 7, .pos = 0};
    memset(ci.vuuid, 5, 16);
    memset(ci.oid, 6, 16);
    uint8_t cells[64];
    fill(cells, sizeof cells);
    CHECK(chunk_store_put(st, &ci, &g, 3, cells, NULL) == 0);
    chunk_store_close(st);
    char ep[PATH_MAX + 80], sv[PATH_MAX + 80];
    snprintf(ep, sizeof ep, "%s/s7/EPOCH", sp);
    snprintf(sv, sizeof sv, "%s/s7/EPOCH.saved", sp);
    CHECK(rename(ep, sv) == 0);
    /* chunks but no EPOCH: the open fails, wherever a readdir fails; a failing readdir must not make the volume look new */
    quiet(true);
    for (int n = 0; n <= 14; n++) {
        chunk_fault_readdir = n;
        int rc = chunk_store_open(sp, id, &st);
        CHECK(rc != 0);
        if (rc == 0)
            chunk_store_close(st);
    }
    chunk_fault_readdir = 0;
    quiet(false);
    CHECK(rename(sv, ep) == 0);
    quiet(true);
    for (int n = 1; n <= 14; n++) { /* the open itself: a failing readdir is an error, not an empty store */
        chunk_fault_readdir = n;
        int rc = chunk_store_open(sp, id, &st);
        bool fired = chunk_fault_readdir == 0;
        chunk_fault_readdir = 0;
        if (rc == 0) {
            CHECK(!fired);
            chunk_store_close(st);
        } else
            CHECK(fired && rc == TSDB_ERR_IO);
    }
    quiet(false);
    CHECK(chunk_store_open(sp, id, &st) == 0);
    for (int n = 1; n <= 6; n++) { /* the listing: also where the failing call is the one that would have ended it */
        int listed = 0;
        chunk_fault_readdir = n;
        int rc = chunk_store_list(st, 7, false, count_listed, &listed);
        bool fired = chunk_fault_readdir == 0;
        chunk_fault_readdir = 0;
        CHECK(fired ? rc == TSDB_ERR_IO : (rc == 0 && listed == 1));
    }
    chunk_store_close(st);
    printf("  a failing readdir is an error (open, volume scan, list), never the end of the directory\n");
}

/* Two listings of one store volume at once share nothing: each gets every chunk, once. The orphan sweep (src/ecgc.c)
 * and a heal (src/chunkheal.c, from the tier worker) listed the same store volume in two threads, and through a
 * dup of the cached volume dirfd they shared one directory offset: tier-bench's sweep of 100000 orphans found 97-98%
 * of them. Here a second listing runs inside the callback of the first, at its first entry and again halfway, which
 * is the same interleaving without the timing: with a shared offset the inner one rewinds and drains it, and the
 * outer one ends after the entries readdir had already buffered. */
typedef struct nest_ctx {
    chunk_store *st;
    uint32_t vol;
    int outer, inner_runs, inner_bad, want;
} nest_ctx;

static int count_names(void *ctx, const chunk_listed *c)
{
    (void)c;
    (*(int *)ctx)++;
    return 0;
}

static int nest_outer(void *ctx, const chunk_listed *c)
{
    (void)c;
    nest_ctx *n = ctx;
    n->outer++;
    if (n->outer == 1 || n->outer == n->want / 2) {
        int inner = 0;
        if (chunk_store_list_names(n->st, n->vol, count_names, &inner) != 0 || inner != n->want)
            n->inner_bad++;
        n->inner_runs++;
    }
    return 0;
}

static void test_list_nested(void)
{
    fx f;
    fx_make(&f, "fx-nest", 1, 2, 1, 32, 64, 1);
    chunk_store *st = chunk_be_store(f.be, 0);
    int base = 0;
    CHECK(chunk_store_list_names(st, f.vol, count_names, &base) == 0 && base == (int)chunk_npos(&f.g));
    /* names are all a names-only listing reads: empty files, enough that the directory takes many getdents calls */
    const int extra = 4000;
    for (int i = 0; i < extra; i++) {
        uint8_t oid[16];
        memset(oid, 0, sizeof oid);
        oid[0] = 0xa5;
        memcpy(oid + 8, &i, sizeof i);
        char hex[33], p[PATH_MAX + 160];
        chunk_oid_hex(oid, hex);
        snprintf(p, sizeof p, "%s/s%u/o%s.0.chunk", f.paths[0], f.vol, hex);
        int fd = open(p, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        CHECK(fd >= 0);
        if (fd >= 0)
            close(fd);
    }
    nest_ctx n = {.st = st, .vol = f.vol, .want = base + extra};
    CHECK(chunk_store_list_names(st, f.vol, nest_outer, &n) == 0);
    CHECK(n.inner_runs == 2 && n.inner_bad == 0);
    CHECK(n.outer == n.want);
    if (n.outer != n.want)
        fprintf(stderr, "  outer listing saw %d of %d names\n", n.outer, n.want);
    /* the verifying listing (it opens each file: these empty ones read as damaged, which is beside the point) */
    n.outer = n.inner_runs = n.inner_bad = 0;
    CHECK(chunk_store_list(st, f.vol, false, nest_outer, &n) == 0);
    CHECK(n.inner_runs == 2 && n.inner_bad == 0 && n.outer == n.want);
    fx_free(&f);
    printf("  two listings of one store volume at once each see every chunk once (no shared directory offset)\n");
}

/* The file reader (rd_load), through chunk_rd_open and the listing: misdirected files, size, footer, the verify flag. */
static int count_status(void *ctx, const chunk_listed *c)
{
    int *n = ctx;
    *n += c->status == CHUNK_ST_OK ? 1 : 1000;
    return 0;
}

static void test_file_reader(void)
{
    fx f;
    fx_make(&f, "fx-rd", 1, 3, 1, 32, 32 * 7 + 5, 1);
    chunk_store *st = chunk_be_store(f.be, 0);
    chunk_ident id0 = {.volume = f.vol, .pos = 0};
    memcpy(id0.vuuid, f.vuuid, 16);
    memcpy(id0.oid, f.oid, 16);
    char p0[PATH_MAX + 128], p1[PATH_MAX + 128], hex[33], other[PATH_MAX + 160];
    fx_path(&f, 0, p0, sizeof p0);
    fx_path(&f, 1, p1, sizeof p1);
    size_t n0, n1;
    uint8_t *b0 = slurp(p0, &n0), *b1 = slurp(p1, &n1);
    chunk_rd *rd = NULL;
    int listed;
    CHECK(chunk_rd_open(st, &id0, &rd) == 0);
    chunk_rd_close(rd);
    /* another position's file under this name; another object's file under a name of this one's */
    spit(p0, b1, n1);
    CHECK(chunk_rd_open(st, &id0, &rd) == TSDB_ERR_CORRUPT);
    listed = 0;
    CHECK(chunk_store_list(st, f.vol, false, count_status, &listed) == 0 && listed == 1000 + 3);
    spit(p0, b0, n0);
    chunk_ident idx = id0;
    chunk_random(idx.oid, 16);
    chunk_oid_hex(idx.oid, hex);
    snprintf(other, sizeof other, "%s/s%u/o%s.0.chunk", f.paths[0], f.vol, hex);
    spit(other, b0, n0);
    CHECK(chunk_rd_open(st, &idx, &rd) == TSDB_ERR_CORRUPT);
    listed = 0;
    CHECK(chunk_store_list(st, f.vol, false, count_status, &listed) == 0 && listed == 1000 + 4); /* its 4 and this one */
    CHECK(unlink(other) == 0);
    /* the volume uuid of the header */
    chunk_ident idv = id0;
    idv.vuuid[3] ^= 1;
    CHECK(chunk_rd_open(st, &idv, &rd) == TSDB_ERR_CORRUPT);
    /* a file one byte short or long is not the size its header says (not a short read, not a pass) */
    spit(p0, b0, n0 - 1);
    CHECK(chunk_rd_open(st, &id0, &rd) == TSDB_ERR_CORRUPT);
    listed = 0;
    CHECK(chunk_store_list(st, f.vol, false, count_status, &listed) == 0 && listed == 1000 + 3);
    uint8_t *longer = malloc(n0 + 1);
    memcpy(longer, b0, n0);
    longer[n0] = 0;
    spit(p0, longer, n0 + 1);
    free(longer);
    CHECK(chunk_rd_open(st, &id0, &rd) == TSDB_ERR_CORRUPT);
    spit(p0, b0, n0);
    /* the sums table and the footer: every byte, at open */
    uint64_t body = CHUNK_HDR_BYTES + chunk_pos_len(&f.g, 0);
    for (size_t i = body; i < n0; i++) {
        b0[i] ^= 0x01;
        spit(p0, b0, n0);
        CHECK(chunk_rd_open(st, &id0, &rd) == TSDB_ERR_CORRUPT);
        b0[i] ^= 0x01;
    }
    /* a damaged sums table: the verifying listing says so, the header-only one does not */
    b0[body] ^= 0x01;
    spit(p0, b0, n0);
    listed = 0;
    CHECK(chunk_store_list(st, f.vol, true, count_status, &listed) == 0 && listed == 1000 + 3);
    listed = 0;
    CHECK(chunk_store_list(st, f.vol, false, count_status, &listed) == 0 && listed == 3 + 1);
    /* a damaged chunk and nothing else anywhere: the backend says damaged, not absent; a failed read says IO */
    CHECK(chunk_be_rd_open(f.be, &id0, &rd) == TSDB_ERR_CORRUPT);
    b0[body] ^= 0x01;
    spit(p0, b0, n0);
    chunk_fault_read = 1;
    CHECK(chunk_be_rd_open(f.be, &id0, &rd) == TSDB_ERR_IO);
    chunk_fault_read = 0;
    /* a delete whose header cannot be read is an error, not a pass; one too short to hold a header may go */
    chunk_fault_read = 1;
    CHECK(chunk_store_del(st, &id0, 1) == TSDB_ERR_IO);
    chunk_fault_read = 0;
    CHECK(access(p0, F_OK) == 0);
    spit(p0, b0, 10);
    CHECK(chunk_store_del(st, &id0, 1) == 0 && access(p0, F_OK) != 0);
    free(b0);
    free(b1);
    fx_free(&f);
    printf("  the file reader: misdirected files, size, volume uuid, every footer byte, verify, EIO is not absent\n");
}

static void test_format_details(void)
{
    chunk_hdr h;
    memset(&h, 0, sizeof h);
    CHECK(chunk_geom_make(&h.g, 3, 2, 40, 40 * 7) == 0);
    h.pos = 1;
    h.chunk_len = chunk_pos_len(&h.g, 1);
    uint8_t img[CHUNK_HDR_BYTES];
    chunk_hdr_encode(&h, img);
    chunk_hdr back;
    CHECK(chunk_hdr_decode(img, &back) == 0);
    /* version 1 says these bytes are zero (or the version): any other value is another format */
    static const unsigned ranges[][2] = {{8, 12}, {12, 16}, {56, 64}, {70, 72}, {76, 80}};
    for (size_t r = 0; r < sizeof ranges / sizeof ranges[0]; r++)
        for (unsigned i = ranges[r][0]; i < ranges[r][1]; i++) {
            uint8_t c[CHUNK_HDR_BYTES];
            memcpy(c, img, sizeof c);
            c[i] ^= 0x80;
            CHECK(chunk_hdr_decode(c, &back) == TSDB_ERR_CORRUPT);
        }
    /* E7: the cell is rounded up to 4 KiB */
    chunk_geom g;
    CHECK(chunk_geom_derive(&g, 4, 2, 4 * 8 * 100000ull) == 0 && g.cell == 102400);
    CHECK(chunk_geom_derive(&g, 4, 2, 4 * 8 * 65537ull) == 0 && g.cell == 69632);
    /* a cell count the footer and a sums table can carry */
    CHECK(chunk_geom_make(&g, 4, 2, 1, CHUNK_NCELLS_MAX) == 0);
    CHECK(chunk_geom_make(&g, 4, 2, 1, CHUNK_NCELLS_MAX + 1) == TSDB_ERR_INVALID);
    CHECK(chunk_geom_make(&g, 1, 1, 1, 1ull << 33) == TSDB_ERR_INVALID);
    CHECK(chunk_geom_make(&g, 4, 2, 64 << 10, CHUNK_OBJ_MAX) == 0);
    printf("  format details: reserved header bytes, E7 rounding, the cell count bound\n");
}

/* A writer's fence is checked when it opens, when it renames, and by a delete: each alone. */
static void test_stale_writers(void)
{
    fx f;
    fx_make(&f, "fx-stale", 1, 2, 1, 32, 32 * 5, 4);
    chunk_store *st = chunk_be_store(f.be, 0);
    chunk_ident idf = {.volume = f.vol, .pos = 0};
    memcpy(idf.vuuid, f.vuuid, 16);
    memcpy(idf.oid, f.oid, 16);
    chunk_ident id2 = idf;
    chunk_random(id2.oid, 16);
    chunk_wr *w = NULL;
    CHECK(chunk_wr_open(st, &id2, &f.g, 3, &w) == CHUNK_ERR_FENCED); /* at open */
    uint8_t cell[32];
    fill(cell, sizeof cell);
    CHECK(chunk_wr_open(st, &id2, &f.g, 4, &w) == 0);
    for (uint64_t i = 0; i < chunk_pos_cells(&f.g, 0); i++)
        CHECK(chunk_wr_cell(w, cell, (size_t)chunk_pos_cell_len(&f.g, 0, i), false, 0) == 0);
    CHECK(chunk_store_raise(st, f.vol, 6) == 0); /* another owner's epoch arrives while the chunk is written */
    CHECK(chunk_wr_commit(w) == CHUNK_ERR_FENCED); /* at the rename */
    chunk_rd *rd = NULL;
    CHECK(chunk_rd_open(st, &id2, &rd) == TSDB_ERR_NOTFOUND);
    char vdir[PATH_MAX + 160];
    snprintf(vdir, sizeof vdir, "%s/s%u", f.paths[0], f.vol);
    DIR *d = opendir(vdir);
    int tmps = 0;
    for (struct dirent *e; d && (e = readdir(d));)
        tmps += strncmp(e->d_name, "tmp_", 4) == 0;
    if (d)
        closedir(d);
    CHECK(tmps == 0);
    /* a delete below the store's epoch, straight at the store: refused, the chunk stays */
    CHECK(chunk_store_del(st, &idf, 5) == CHUNK_ERR_FENCED);
    CHECK(chunk_rd_open(st, &idf, &rd) == 0);
    chunk_rd_close(rd);
    CHECK(chunk_store_del(st, &idf, 6) == 0);
    fx_free(&f);
    printf("  a stale writer is fenced at open, at the rename, and a stale delete at the store\n");
}

/* Chunks of another encoding, or of another geometry, under the names of this object's. */
static void test_two_encodings(void)
{
    fx f;
    fx_make(&f, "fx-enc2", 3, 4, 2, 32, 32 * 8, 1);
    uint64_t *rec1 = malloc((chunk_sums_total(&f.g) + 1) * 8);
    memcpy(rec1, f.rec, (chunk_sums_total(&f.g) + 1) * 8);
    char path[CHUNK_POS_MAX][PATH_MAX + 128];
    uint8_t *e1[CHUNK_POS_MAX];
    size_t n1[CHUNK_POS_MAX];
    for (unsigned p = 0; p < chunk_npos(&f.g); p++) {
        fx_path(&f, p, path[p], sizeof path[p]);
        e1[p] = slurp(path[p], &n1[p]);
    }
    /* the second encoding of the same oid (an overwrite of every chunk), then the parity chunk 4 goes back to the first */
    uint8_t *obj2 = malloc(f.g.len);
    fill(obj2, f.g.len);
    uint64_t *rec2 = calloc(chunk_sums_total(&f.g) + 1, 8);
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, f.oid, &f.g, 2, obj2, ~0u, rec2) == 0);
    spit(path[4], e1[4], n1[4]);
    /* a record that agrees with chunk 4's own sums (so the chunk passes) but is the second encoding elsewhere */
    uint64_t *rec = malloc((chunk_sums_total(&f.g) + 1) * 8);
    memcpy(rec, rec2, (chunk_sums_total(&f.g) + 1) * 8);
    for (uint64_t i = 0; i < chunk_pos_cells(&f.g, 4); i++)
        rec[chunk_sums_base(&f.g, 4) + i] = rec1[chunk_sums_base(&f.g, 4) + i];
    CHECK(unlink(path[0]) == 0 && unlink(path[5]) == 0); /* position 0 must be rebuilt from parity 4 and the data of 2 */
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, rec, &o) == 0);
    uint8_t *buf = malloc(f.g.len);
    quiet(true);
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, NULL) == TSDB_ERR_CORRUPT); /* rebuilt cells fail the record: never wrong bytes */
    quiet(false);
    chunk_obj_close(o);
    /* chunks of another geometry: erasures, the object reads exactly from the others */
    for (unsigned p = 0; p < chunk_npos(&f.g); p++)
        spit(path[p], e1[p], n1[p]);
    chunk_geom g2; /* 2+4: its position 2 is a parity chunk of the same shape as a data chunk, with sums of its own */
    CHECK(chunk_geom_make(&g2, 2, 4, 32, 32 * 8) == 0);
    uint8_t *objg = malloc(g2.len);
    fill(objg, g2.len);
    CHECK(chunk_be_put_object(f.be, f.vol, f.vuuid, f.oid, &g2, 3, objg, ~0u, NULL) == 0);
    size_t ng;
    uint8_t *bg = slurp(path[2], &ng);
    for (unsigned p = 0; p < chunk_npos(&f.g); p++)
        spit(path[p], e1[p], n1[p]);
    spit(path[2], bg, ng);
    for (int expect = 0; expect < 2; expect++) {
        chunk_report rep;
        /* no record's sums: the chunk's own table passes its cells, so the header's geometry is the only guard */
        CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, expect ? &f.g : NULL, NULL, &o) == 0);
        CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0);
        CHECK(rep.decoded_cells > 0);
        chunk_obj_close(o);
    }
    free(bg);
    free(objg);
    free(buf);
    free(rec);
    free(rec1);
    free(rec2);
    free(obj2);
    for (unsigned p = 0; p < chunk_npos(&f.g); p++)
        free(e1[p]);
    fx_free(&f);
    printf("  chunks of another encoding (caught after the rebuild) or another geometry are not this object's\n");
}

static void test_degraded_backend(void)
{
    fx f;
    fx_make(&f, "fx-down", 3, 4, 2, 32, 32 * 8, 2);
    chunk_be_close(f.be);
    f.be = NULL;
    const char *pp[3] = {f.paths[0], NULL, f.paths[2]}; /* store 1 is a lost disk: its place stays */
    CHECK(chunk_be_open(&f.be, pp, 3, NULL) == 0);
    CHECK(chunk_be_nstores(f.be) == 3 && chunk_be_store(f.be, 1) == NULL && chunk_be_epoch(f.be, f.vol) == 2);
    chunk_ident id = {.volume = f.vol, .pos = 0};
    memcpy(id.vuuid, f.vuuid, 16);
    chunk_random(id.oid, 16);
    uint8_t cells[256];
    fill(cells, sizeof cells);
    CHECK(chunk_be_put(f.be, 1, &id, &f.g, 2, cells, NULL) == TSDB_ERR_UNAVAILABLE);
    CHECK(chunk_be_put(f.be, 2, &id, &f.g, 2, cells, NULL) == 0);
    CHECK(chunk_be_see_epoch(f.be, f.vol, 3) == 0 && chunk_store_epoch(chunk_be_store(f.be, 0), f.vol) == 3);
    chunk_rd *rd = NULL;
    CHECK(chunk_be_rd_open(f.be, &id, &rd) == 0);
    chunk_rd_close(rd);
    int listed = 0;
    CHECK(chunk_be_list(f.be, f.vol, true, count_status, &listed) == 0 && listed > 0 && listed < 1000);
    CHECK(chunk_be_del(f.be, &id, 3) == 0);
    /* an object with the lost disk's chunks missing still reads (6 positions, 2 stores left: 4 of them there) */
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, f.rec, &o) == 0);
    chunk_obj_close(o);
    chunk_be_close(f.be);
    f.be = NULL;
    /* a store that is named must open: a missing one is not dropped quietly */
    char gone[PATH_MAX + 64];
    snprintf(gone, sizeof gone, "%s/nowhere", f.dir);
    const char *pq[3] = {f.paths[0], gone, f.paths[2]};
    CHECK(chunk_be_open(&f.be, pq, 3, NULL) == TSDB_ERR_NOTFOUND);
    f.be = NULL;
    CHECK(chunk_be_open(&f.be, f.pp, 3, NULL) == 0);
    fx_free(&f);
    printf("  a backend opened with a store down: placement keeps its index, puts there are UNAVAILABLE, a named store must open\n");
}

/* P1.3: chunk_be_loc hash table stays strictly bounded (<= 262144 slots / ~8 MiB) under hundreds of thousands of
 * off-primary entries, preserves hot entries via second-chance CLOCK, and falls back cleanly on evicted hints. */
static void test_loc_cache_bound(void)
{
    fx f;
    fx_make(&f, "fx-locbound", 2, 2, 1, 64, 64 * 4, 2);

    /* Put one real chunk off-primary (on store != chunk_be_place) so we can verify fallback read after eviction. */
    chunk_ident real_id = {.volume = f.vol, .pos = 0};
    memcpy(real_id.vuuid, f.vuuid, 16);
    memset(real_id.oid, 0xaa, 16);
    int prim = chunk_be_place(f.be, real_id.oid, real_id.pos);
    int off_store = 1 - prim;
    uint8_t payload[128];
    fill(payload, sizeof payload);
    CHECK(chunk_be_put(f.be, off_store, &real_id, &f.g, 2, payload, NULL) == 0);
    CHECK(chunk_be_loc_get(f.be, f.vol, real_id.oid, real_id.pos) == off_store);

    /* Seed 64 hot synthetic entries, then flood 300,000 cold entries (exceeding 262144 max capacity). */
    uint8_t hot_oids[64][16];
    for (int i = 0; i < 64; i++) {
        memset(hot_oids[i], 0, 16);
        hot_oids[i][0] = 0xfe;
        hot_oids[i][1] = (uint8_t)i;
        chunk_be_loc_set(f.be, f.vol, hot_oids[i], 0, 1);
    }

    uint8_t cold_oid[16];
    memset(cold_oid, 0, 16);
    for (uint32_t i = 0; i < 300000u; i++) {
        cold_oid[0] = (uint8_t)(i & 0xffu);
        cold_oid[1] = (uint8_t)((i >> 8) & 0xffu);
        cold_oid[2] = (uint8_t)((i >> 16) & 0xffu);
        cold_oid[3] = 0x55;
        chunk_be_loc_set(f.be, f.vol, cold_oid, 0, 1);
        if ((i & 0x3fffu) == 0) {
            /* Touch hot entries periodically so CLOCK keeps them alive across sweeps. */
            for (int h = 0; h < 64; h++)
                (void)chunk_be_loc_get(f.be, f.vol, hot_oids[h], 0);
        }
    }

    CHECK(f.be->loc_cap <= 262144u);
    CHECK(f.be->loc_n < 262144u);
    int hot_kept = 0;
    for (int h = 0; h < 64; h++)
        if (chunk_be_loc_get(f.be, f.vol, hot_oids[h], 0) == 1)
            hot_kept++;
    CHECK(hot_kept == 64);

    /* Even if real_id's hint was evicted by the flood, chunk_be_rd_open finds it via fallback scan and re-caches it. */
    chunk_rd *rd = NULL;
    CHECK(chunk_be_rd_open(f.be, &real_id, &rd) == 0);
    uint8_t got[128];
    CHECK(chunk_rd_read(rd, 0, got, sizeof got) == 0 && memcmp(got, payload, sizeof got) == 0);
    chunk_rd_close(rd);
    CHECK(chunk_be_loc_get(f.be, f.vol, real_id.oid, real_id.pos) == off_store);

    size_t final_cap = f.be->loc_cap, final_n = f.be->loc_n;
    fx_free(&f);
    printf("  chunk_be_loc bound: 300000 inserts capped at cap=%zu live=%zu (64/64 hot kept, fallback read ok)\n",
           final_cap, final_n);
}

/* Writers at epoch 1 against a raise to 2 and a lister: a commit that starts after the raise returned never succeeds,
 * and what is visible at the end is exactly what was acknowledged (and run under tsan, which the rest cannot). */
#define TW_WRITERS 4
typedef struct tw {
    chunk_store *st;
    chunk_geom g;
    uint8_t vuuid[16];
    atomic_int raised, stop;
    atomic_long acked, fenced, violations, done;
    int per_writer;
} tw;

static void *tw_writer(void *arg)
{
    tw *t = arg;
    uint8_t cell[32];
    memset(cell, 0x5a, sizeof cell);
    unsigned seed = (unsigned)(uintptr_t)&cell; /* the shared rnd() is not thread safe */
    for (int i = 0; i < t->per_writer && !atomic_load(&t->stop); i++) {
        chunk_ident id = {.volume = 1, .pos = 0};
        memcpy(id.vuuid, t->vuuid, 16);
        chunk_random(id.oid, 16);
        chunk_wr *w = NULL;
        int before_open = atomic_load(&t->raised);
        int rc = chunk_wr_open(t->st, &id, &t->g, 1, &w);
        if (rc == 0) {
            if (before_open)
                atomic_fetch_add(&t->violations, 1); /* opened at 1 after 2 was acknowledged */
            for (uint64_t c = 0; c < chunk_pos_cells(&t->g, 0) && rc == 0; c++)
                rc = chunk_wr_cell(w, cell, (size_t)chunk_pos_cell_len(&t->g, 0, c), false, 0);
            if (rc == 0 && (i & 1))
                usleep(100 + (seed = seed * 1103515245u + 12345u) / 65536 % 256); /* the raise lands between the open and the rename */
            int before_commit = atomic_load(&t->raised);
            rc = rc == 0 ? chunk_wr_commit(w) : (chunk_wr_abort(w), rc);
            if (rc == 0) {
                atomic_fetch_add(&t->acked, 1);
                if (before_commit)
                    atomic_fetch_add(&t->violations, 1); /* a rename after the raise returned was acknowledged */
            } else if (rc == CHUNK_ERR_FENCED)
                atomic_fetch_add(&t->fenced, 1);
        } else if (rc == CHUNK_ERR_FENCED)
            atomic_fetch_add(&t->fenced, 1);
        atomic_fetch_add(&t->done, 1);
    }
    return NULL;
}

static void *tw_raiser(void *arg)
{
    tw *t = arg;
    while (atomic_load(&t->done) < 3 * t->per_writer / 2 && !atomic_load(&t->stop))
        usleep(200);
    if (chunk_store_raise(t->st, 1, 2) == 0)
        atomic_store(&t->raised, 1);
    return NULL;
}

static int tw_list(void *ctx, const chunk_listed *c)
{
    tw *t = ctx;
    if (c->status != CHUNK_ST_OK || c->epoch != 1)
        atomic_fetch_add(&t->violations, 1);
    return 0;
}

static void *tw_lister(void *arg)
{
    tw *t = arg;
    while (!atomic_load(&t->stop)) {
        if (chunk_store_list(t->st, 1, true, tw_list, t) != 0)
            atomic_fetch_add(&t->violations, 1);
        (void)chunk_store_epoch(t->st, 1);
        usleep(500);
    }
    return NULL;
}

static int tw_count(void *ctx, const chunk_listed *c)
{
    (void)c;
    ++*(long *)ctx;
    return 0;
}

static void test_threads(void)
{
    char dir[PATH_MAX + 32], sp[PATH_MAX + 64];
    fresh("threads", dir, sizeof dir);
    snprintf(sp, sizeof sp, "%s/a", dir);
    tw *t = calloc(1, sizeof *t);
    CHECK(chunk_store_init(sp, NULL, NULL) == 0 && chunk_store_open(sp, NULL, &t->st) == 0);
    CHECK(chunk_geom_make(&t->g, 2, 1, 32, 64) == 0);
    memset(t->vuuid, 9, 16);
    t->per_writer = quick ? 60 : 150;
    pthread_t wt[TW_WRITERS], rt, lt;
    CHECK(chunk_store_raise(t->st, 1, 1) == 0);
    for (int i = 0; i < TW_WRITERS; i++)
        CHECK(pthread_create(&wt[i], NULL, tw_writer, t) == 0);
    CHECK(pthread_create(&rt, NULL, tw_raiser, t) == 0);
    CHECK(pthread_create(&lt, NULL, tw_lister, t) == 0);
    for (int i = 0; i < TW_WRITERS; i++)
        pthread_join(wt[i], NULL);
    atomic_store(&t->stop, 1);
    pthread_join(rt, NULL);
    pthread_join(lt, NULL);
    long visible = 0;
    CHECK(chunk_store_list(t->st, 1, true, tw_count, &visible) == 0);
    CHECK(atomic_load(&t->raised) == 1 && chunk_store_epoch(t->st, 1) == 2);
    CHECK(atomic_load(&t->violations) == 0);
    CHECK(visible == atomic_load(&t->acked)); /* nothing acknowledged is missing, nothing refused is visible */
    CHECK(atomic_load(&t->fenced) > 0 && atomic_load(&t->acked) > 0);
    chunk_store_close(t->st);
    free(t);
    printf("  threads: %d writers against a raise and a lister: fenced at the instant of the rename, nothing half-visible\n",
           TW_WRITERS);
}

/* ---------------------------------------------------------------- power loss and I/O errors (crashfs) */
static void ack(const char *file, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void ack(const char *file, const char *fmt, ...)
{
    FILE *f = fopen(file, "a");
    va_list ap;
    va_start(ap, fmt);
    if (f) {
        vfprintf(f, fmt, ap);
        fputc('\n', f);
        fclose(f);
    }
    va_end(ap);
}

typedef struct wl { /* the workload's objects */
    chunk_geom g;
    uint8_t vuuid[16];
    uint8_t oid[2][16];
    msrc ms[2];
    uint8_t *obj[2];
} wl;

static void wl_make(wl *w)
{
    memset(w, 0, sizeof *w);
    CHECK(chunk_geom_make(&w->g, 4, 2, 48, 48 * 9 + 5) == 0);
    memset(w->vuuid, 0x33, 16);
    for (int o = 0; o < 2; o++) {
        memset(w->oid[o], 0x40 + o, 16);
        w->obj[o] = malloc(w->g.len);
        for (size_t i = 0; i < w->g.len; i++)
            w->obj[o][i] = (uint8_t)(i * 7 + o * 31 + (i >> 5));
        ms_build(&w->ms[o], &w->g, w->obj[o]);
    }
}

/* The workload: epoch 3, object 0 at epoch 3, epoch 5, object 1 at epoch 5, delete object 0 at epoch 5. Every
 * acknowledged step goes to the ack file, which is outside the shim's root. With a single store (eio) the child also
 * checks that nothing succeeds once the store reports it failed. */
static int child_init(const char *dir, const char *ackf)
{
    char p[PATH_MAX + 96];
    snprintf(p, sizeof p, "%s/st0", dir);
    if (chunk_store_init(p, NULL, NULL) != 0)
        return 2;
    ack(ackf, "I 0"); /* acknowledged: the store must exist after any power loss */
    return 0;
}

static int child_workload(const char *dir, const char *ackf, int nstores)
{
    if (nstores < 0)
        return child_init(dir, ackf);
    char p[2][PATH_MAX + 96];
    const char *pp[2] = {p[0], p[1]};
    for (int i = 0; i < nstores; i++)
        snprintf(p[i], sizeof p[i], "%s/st%d", dir, i);
    chunk_backend *be;
    if (chunk_be_open(&be, pp, nstores, NULL) != 0)
        return 2;
    wl w;
    wl_make(&w);
    int bad = 0;
    bool failed_seen = false;
#define STEP(call, ...)                                                                       \
    do {                                                                                      \
        int rc_ = (call);                                                                     \
        bool was_ = nstores == 1 && chunk_store_failed(chunk_be_store(be, 0));                \
        if (rc_ == 0) {                                                                       \
            if (was_)                                                                         \
                bad = 3; /* a store that failed acknowledged something */                      \
            ack(ackf, __VA_ARGS__);                                                           \
        } else if (nstores == 1 && chunk_store_failed(chunk_be_store(be, 0)))                \
            failed_seen = true;                                                               \
    } while (0)
    STEP(chunk_be_see_epoch(be, 1, 3), "E 3");
    for (unsigned pos = 0; pos < chunk_npos(&w.g); pos++) {
        chunk_ident id = {.volume = 1, .pos = (uint16_t)pos};
        memcpy(id.vuuid, w.vuuid, 16);
        memcpy(id.oid, w.oid[0], 16);
        STEP(chunk_be_put(be, -1, &id, &w.g, 3, w.ms[0].cells[pos], w.ms[0].sums[pos]), "C 0 %u", pos);
    }
    STEP(chunk_be_see_epoch(be, 1, 5), "E 5");
    for (unsigned pos = 0; pos < chunk_npos(&w.g); pos++) {
        chunk_ident id = {.volume = 1, .pos = (uint16_t)pos};
        memcpy(id.vuuid, w.vuuid, 16);
        memcpy(id.oid, w.oid[1], 16);
        STEP(chunk_be_put(be, -1, &id, &w.g, 5, w.ms[1].cells[pos], NULL), "C 1 %u", pos);
    }
    for (unsigned pos = 0; pos < chunk_npos(&w.g); pos++) {
        chunk_ident id = {.volume = 1, .pos = (uint16_t)pos};
        memcpy(id.vuuid, w.vuuid, 16);
        memcpy(id.oid, w.oid[0], 16);
        ack(ackf, "A 0 %u", pos); /* attempted: a delete that failed may still have removed the name */
        STEP(chunk_be_del(be, &id, 5), "D 0 %u", pos);
    }
    (void)failed_seen;
    chunk_be_close(be);
    return bad;
}

static int run_child(const char *dir, const char *ackf, const char *mode, int warmup, int seed, int nstores)
{
    pid_t pid = fork();
    if (pid == 0) {
        char asan[512], w[16], sd[16], ns[8];
        /* the child ends in _exit or a power cut: its workload buffers and the shim's kept pages are not freed, which a
         * leak check at exit would report as a failure (exit 1) */
        snprintf(asan, sizeof asan, "%s:verify_asan_link_order=0:detect_leaks=0",
                 getenv("ASAN_OPTIONS") ? getenv("ASAN_OPTIONS") : "");
        setenv("ASAN_OPTIONS", asan, 1);
        snprintf(w, sizeof w, "%d", warmup);
        snprintf(sd, sizeof sd, "%d", seed);
        snprintf(ns, sizeof ns, "%d", nstores);
        setenv("LD_PRELOAD", SHIM, 1);
        setenv("CRASHFS_ROOT", dir, 1);
        setenv("CRASHFS_PROB", "1", 1);
        setenv("CRASHFS_WARMUP", w, 1);
        setenv("CRASHFS_AT_EXIT", "1", 1);
        setenv("CRASHFS_TEAR", "1", 1);
        setenv("CRASHFS_SEED", sd, 1);
        if (strcmp(mode, "eio") == 0)
            setenv("CRASHFS_MODE", "eio", 1);
        int null = open("/dev/null", O_WRONLY);
        if (null >= 0) {
            dup2(null, 1);
            dup2(null, 2);
        }
        execl(SELF, "test_chunk", "--child", dir, ackf, ns, (char *)NULL);
        _exit(127);
    }
    int st = -1;
    if (pid < 0 || waitpid(pid, &st, 0) != pid || !WIFEXITED(st))
        return -1;
    return WEXITSTATUS(st);
}

/* After a power loss or an I/O error: every chunk present is whole, every acknowledged one is there and no
 * acknowledged delete came back, and EPOCH is at least every acknowledged epoch. */
static void check_after(const char *dir, const char *ackf, int nstores, int k, const char *what)
{
    char p[2][PATH_MAX + 96];
    const char *pp[2] = {p[0], p[1]};
    for (int i = 0; i < nstores; i++)
        snprintf(p[i], sizeof p[i], "%s/st%d", dir, i);
    chunk_backend *be;
    int rc = chunk_be_open(&be, pp, nstores, NULL);
    if (rc != 0) {
        fprintf(stderr, "  %s step %d: the stores do not open (%d)\n", what, k, rc);
        CHECK(rc == 0);
        return;
    }
    wl w;
    wl_make(&w);
    uint64_t max_e = 0;
    bool acked_c[2][CHUNK_POS_MAX] = {{false}}, acked_d[CHUNK_POS_MAX] = {false}, tried_d[CHUNK_POS_MAX] = {false};
    FILE *f = fopen(ackf, "r");
    char kind;
    unsigned a, b;
    char line[64];
    while (f && fgets(line, sizeof line, f)) {
        if (sscanf(line, "%c %u %u", &kind, &a, &b) == 3 && kind == 'C')
            acked_c[a][b] = true;
        else if (sscanf(line, "%c %u %u", &kind, &a, &b) == 3 && kind == 'D')
            acked_d[b] = true;
        else if (sscanf(line, "%c %u %u", &kind, &a, &b) == 3 && kind == 'A')
            tried_d[b] = true;
        else if (sscanf(line, "%c %u", &kind, &a) == 2 && kind == 'E' && a > max_e)
            max_e = a;
    }
    if (f)
        fclose(f);
    if (chunk_be_epoch(be, 1) < max_e) {
        fprintf(stderr, "  %s step %d: EPOCH %" PRIu64 " after an acknowledged %" PRIu64 "\n", what, k,
                chunk_be_epoch(be, 1), max_e);
        CHECK(false);
    }
    for (int i = 0; i < nstores; i++) /* every store, not the maximum over them: one going back is masked there */
        if (chunk_store_epoch(chunk_be_store(be, i), 1) < max_e) {
            fprintf(stderr, "  %s step %d: store %d has EPOCH %" PRIu64 " after an acknowledged %" PRIu64 "\n", what, k, i,
                    chunk_store_epoch(chunk_be_store(be, i), 1), max_e);
            CHECK(false);
        }
    for (int o = 0; o < 2; o++)
        for (unsigned pos = 0; pos < chunk_npos(&w.g); pos++) {
            chunk_ident id = {.volume = 1, .pos = (uint16_t)pos};
            memcpy(id.vuuid, w.vuuid, 16);
            memcpy(id.oid, w.oid[o], 16);
            chunk_rd *rd = NULL;
            int r = chunk_be_rd_open(be, &id, &rd);
            if (r == 0) {
                uint64_t bad = 1;
                int sr = chunk_rd_scrub(rd, &bad);
                if (sr != 0 || bad != 0) {
                    fprintf(stderr, "  %s step %d: chunk %d.%u is present but damaged\n", what, k, o, pos);
                    CHECK(false);
                }
                chunk_rd_close(rd);
            } else if (r != TSDB_ERR_NOTFOUND) {
                fprintf(stderr, "  %s step %d: chunk %d.%u is present but torn (%d): a chunk is whole or absent\n", what,
                        k, o, pos, r);
                CHECK(false);
            }
            bool present = r == 0;
            if (acked_c[o][pos] && !(o == 0 && tried_d[pos]) && !present) {
                fprintf(stderr, "  %s step %d: acknowledged chunk %d.%u is gone\n", what, k, o, pos);
                CHECK(false);
            }
            if (o == 0 && acked_d[pos] && present) {
                fprintf(stderr, "  %s step %d: acknowledged delete of chunk %d.%u came back\n", what, k, o, pos);
                CHECK(false);
            }
        }
    /* nothing that is listed is anything but whole */
    int listed = 0;
    CHECK(chunk_be_list(be, 1, true, count_listed, &listed) == 0 && listed < 1000);
    chunk_be_close(be);
    for (int o = 0; o < 2; o++)
        ms_free(&w.ms[o]), free(w.obj[o]);
}

#define WORKLOAD_ACKS (1 + 6 + 1 + 6 + 6 + 6) /* the attempts of the deletes are lines too */
static int count_lines(const char *file)
{
    FILE *f = fopen(file, "r");
    int n = 0, c;
    while (f && (c = fgetc(f)) != EOF)
        n += c == '\n';
    if (f)
        fclose(f);
    return n;
}

static void sweep(const char *mode, int nstores, int stride)
{
    char dir[PATH_MAX + 32], ackf[PATH_MAX + 32];
    snprintf(ackf, sizeof ackf, "%s/%s.ack", S, mode);
    int crashes = 0, finished = 0, steps = 0;
    for (int k = 0; k < 4000 && !finished; k += stride) {
        fresh(mode, dir, sizeof dir);
        unlink(ackf);
        for (int i = 0; i < nstores; i++) {
            char sp[PATH_MAX + 64];
            snprintf(sp, sizeof sp, "%s/st%d", dir, i);
            CHECK(chunk_store_init(sp, NULL, NULL) == 0);
        }
        int code = run_child(dir, ackf, mode, k, k + 1, nstores);
        bool power = strcmp(mode, "power") == 0;
        /* an open whose own sync of the store's directory failed is refused, before anything was acknowledged */
        bool refused = !power && code == 2 && count_lines(ackf) == 0;
        if (!(code == 0 || refused || (power && code == 99)))
            fprintf(ERR, "  %s step %d: the child exited with %d\n", mode, k, code);
        CHECK(code == 0 || refused || (power && code == 99));
        if (code != 0 && !refused && !(power && code == 99))
            break;
        crashes += code == 99;
        steps++;
        int before = failures;
        check_after(dir, ackf, nstores, k, mode);
        if (failures != before)
            break; /* the directory stays for a look */
        /* a power run ends with the first that finishes; an eio run when every step of the workload was acknowledged
           (any fault makes some call fail, so none was injected: the fault point is past the workload) */
        finished = power ? code == 0 : count_lines(ackf) == WORKLOAD_ACKS;
    }
    CHECK(finished);
    if (strcmp(mode, "power") == 0)
        CHECK(crashes > 20);
    printf("  %s: %d fault points in puts, EPOCH stores and deletes on %d store%s, each followed by the checks\n", mode,
           steps, nstores, nstores == 1 ? "" : "s");
}

/* chunk_store_init under power loss: once it returned, the store (its directory, its META) survives. */
static void sweep_init(int stride)
{
    char dir[PATH_MAX + 32], ackf[PATH_MAX + 32];
    snprintf(ackf, sizeof ackf, "%s/init.ack", S);
    int steps = 0, crashes = 0, extra = 0;
    bool finished = false;
    /* a finished child still loses power right after it exits (crashfs's at-exit loss keeps a random subset of the
       directory operations nobody synced), so once past the last step the run goes on with other seeds */
    for (int k = 0, last = -1; k < 400 && extra < (quick ? 12 : 40); k += (finished ? 0 : stride)) {
        fresh("init", dir, sizeof dir);
        unlink(ackf);
        int code = run_child(dir, ackf, "power", finished ? last : k, k + 1 + extra * 7, -1);
        if (finished)
            extra++;
        CHECK(code == 0 || code == 99);
        if (code != 0 && code != 99)
            break;
        crashes += code == 99;
        bool acked = count_lines(ackf) > 0;
        char sp[PATH_MAX + 64];
        snprintf(sp, sizeof sp, "%s/st0", dir);
        chunk_store *st = NULL;
        int rc = chunk_store_open(sp, NULL, &st);
        if (acked && rc != 0) {
            fprintf(stderr, "  init step %d: the store was acknowledged but does not open (%d)\n", k, rc);
            CHECK(false);
            break;
        }
        if (rc == 0)
            chunk_store_close(st);
        steps++;
        if (code == 0 && !finished) {
            finished = true;
            last = k;
        }
    }
    CHECK(finished && crashes > 3);
    printf("  init: %d fault points in chunk_store_init, an acknowledged store always opens\n", steps);
}

static void test_crashfs(void)
{
    if (access(SHIM, R_OK) != 0) {
        printf("  power loss: skipped (no %s)\n", SHIM);
        return;
    }
    sweep_init(1);
    sweep("power", 2, quick ? 4 : 1);
    sweep("eio", 1, quick ? 3 : 1);
}

/* ---------------------------------------------------------------- the one-pass put (E26) */
/* A source over a private copy of the object that changes each stripe's bytes in its copy as soon as it has handed
 * them out: a put that reads the source again (for the parity, the sums or the writes) gets other bytes. It also
 * records how often each stripe was asked for, and aborts with `abort_rc` at stripe `abort_at`. */
typedef struct vsrc {
    const chunk_geom *g;
    uint8_t *cur;
    uint64_t ns, next, bytes;
    unsigned *calls;
    bool mutate, bad_order;
    uint64_t abort_at;
    int abort_rc;
} vsrc;

static int vs_fill(void *ctx, uint64_t s, uint64_t off, uint8_t *buf, size_t len)
{
    vsrc *v = ctx;
    uint64_t sb = (uint64_t)v->g->k * v->g->cell, want = v->g->len - off < sb ? v->g->len - off : sb;
    if (s >= v->ns || s != v->next || off != s * sb || len != want)
        v->bad_order = true;
    if (s < v->ns)
        v->calls[s]++;
    v->next = s + 1;
    if (s >= v->ns || off + len > v->g->len)
        return TSDB_ERR_INVALID;
    memcpy(buf, v->cur + off, len);
    v->bytes += len;
    if (v->mutate)
        for (size_t i = 0; i < len; i++)
            v->cur[off + i] ^= (uint8_t)(0x5a + i); /* "the page changed" after it was read */
    return s == v->abort_at ? v->abort_rc : 0;
}

static void vs_init(vsrc *v, const chunk_geom *g, const uint8_t *obj, bool mutate)
{
    memset(v, 0, sizeof *v);
    v->g = g;
    v->ns = chunk_nstripes(g);
    v->cur = malloc((size_t)g->len);
    memcpy(v->cur, obj, (size_t)g->len);
    v->calls = calloc((size_t)v->ns, sizeof *v->calls);
    v->mutate = mutate;
    v->abort_at = UINT64_MAX;
}

static void vs_free(vsrc *v)
{
    free(v->cur);
    free(v->calls);
}

/* Each stripe asked for exactly once, in order, and every byte of the object handed out once. */
static bool vs_once(const vsrc *v)
{
    if (v->bad_order || v->bytes != v->g->len)
        return false;
    for (uint64_t s = 0; s < v->ns; s++)
        if (v->calls[s] != 1)
            return false;
    return true;
}

static void stream_path(const char *root, const fx *f, unsigned pos, char *out, size_t cap)
{
    char hex[33];
    chunk_oid_hex(f->oid, hex);
    snprintf(out, cap, "%s/st%d/s%u/o%s.%u.chunk", root, (f->base + (int)pos) % f->n, f->vol, hex, pos);
}

/* Chunk files of f's object under `root` (stores st0..) are byte for byte those chunk_be_put_object made. */
static bool stream_same_files(const fx *f, const char *root)
{
    bool same = true;
    for (unsigned p = 0; p < chunk_npos(&f->g); p++) {
        char a[PATH_MAX * 2], b[PATH_MAX * 2];
        fx_path(f, p, a, sizeof a);
        stream_path(root, f, p, b, sizeof b);
        size_t na, nb;
        uint8_t *ba = slurp(a, &na), *bb = slurp(b, &nb);
        if (!ba || !bb || na != nb || memcmp(ba, bb, na) != 0)
            same = false;
        free(ba);
        free(bb);
    }
    return same;
}

/* No file of the object in any store of `root`, temporary ones included. */
static int stream_files_left(const char *root, int n, uint32_t vol)
{
    int found = 0;
    for (int i = 0; i < n; i++) {
        char d[PATH_MAX * 2];
        snprintf(d, sizeof d, "%s/st%d/s%u", root, i, vol);
        DIR *dir = opendir(d);
        if (!dir)
            continue;
        struct dirent *e;
        while ((e = readdir(dir)))
            if (e->d_name[0] == 'o' || !strncmp(e->d_name, "tmp_", 4))
                found++;
        closedir(dir);
    }
    return found;
}

/* The chunks of f's object in `be` hold exactly the cells and sums the memory encoder (chunk_encode, which the stream
 * put does not use) gave in `ms`: the oracle for "the same bytes on disk" that does not run the code under test. */
static bool stream_same_as_memory(chunk_backend *be, const fx *f, const msrc *ms)
{
    bool same = true;
    for (unsigned p = 0; p < chunk_npos(&f->g) && same; p++) {
        chunk_ident id = {.volume = f->vol, .pos = p};
        memcpy(id.vuuid, f->vuuid, 16), memcpy(id.oid, f->oid, 16);
        chunk_rd *r = NULL;
        uint8_t *b = malloc(ms->clen[p] + 1);
        same = b && chunk_be_rd_open(be, &id, &r) == 0 && chunk_rd_read(r, 0, b, ms->clen[p]) == 0 &&
               memcmp(b, ms->cells[p], ms->clen[p]) == 0 &&
               memcmp(chunk_rd_sums(r), ms->sums[p], (size_t)chunk_pos_cells(&f->g, p) * 8) == 0;
        if (r)
            chunk_rd_close(r);
        free(b);
    }
    return same;
}

/* chunk_encode_stream's cells and sums, from a source that changes each stripe once read, are chunk_encode's. */
static bool stream_encode_same(const chunk_geom *g, const uint8_t *obj, const msrc *ms)
{
    msrc got;
    ms_build(&got, g, obj);
    for (unsigned p = 0; p < chunk_npos(g); p++) {
        memset(got.cells[p], 0, got.clen[p]);
        memset(got.sums[p], 0, (size_t)chunk_pos_cells(g, p) * 8);
    }
    memset(got.rec, 0, (size_t)chunk_sums_total(g) * 8);
    vsrc v;
    vs_init(&v, g, obj, true);
    chunk_put_src src = {&v, vs_fill};
    bool same = chunk_encode_stream(g, &src, ms_collect, &got, got.rec) == 0 && vs_once(&v) &&
                memcmp(got.rec, ms->rec, (size_t)chunk_sums_total(g) * 8) == 0;
    for (unsigned p = 0; p < chunk_npos(g) && same; p++)
        same = memcmp(got.cells[p], ms->cells[p], got.clen[p]) == 0 &&
               memcmp(got.sums[p], ms->sums[p], (size_t)chunk_pos_cells(g, p) * 8) == 0;
    vs_free(&v);
    ms_free(&got);
    return same;
}

static chunk_backend *stream_backend(const char *root, int n)
{
    sh("rm -rf '%s'; mkdir -p '%s'", root, root);
    char paths[6][PATH_MAX + 64];
    const char *pp[6];
    for (int i = 0; i < n; i++) {
        snprintf(paths[i], sizeof paths[i], "%s/st%d", root, i);
        pp[i] = paths[i];
        CHECK(chunk_store_init(paths[i], NULL, NULL) == 0);
    }
    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, pp, n, NULL) == 0);
    return be;
}

static void test_stream_put(void)
{
    static const struct {
        unsigned k, m;
        uint32_t cell; /* 0: derived (E7) */
        uint64_t len;
        const char *label;
    } t[] = {{4, 2, 32, 32 * 11 - 11, "4+2"}, {8, 2, 32, 32 * 21 - 11, "8+2"}, {8, 4, 32, 32 * 21 - 11, "8+4"},
             {16, 4, 32, 32 * 41 - 11, "16+4"}, {1, 2, 32, 32 * 3 - 11, "1+2"}, {2, 1, 32, 32 * 6 - 11, "2+1"},
             {3, 1, 32, 32 * 8 - 11, "3+1"}, {5, 2, 32, 32 * 13 - 11, "5+2"}, {1, 1, 32, 32 * 3 - 11, "1+1"},
             {16, 1, 32, 32 * 41 - 11, "16+1"}, {3, 2, 16, 16 * 3 + 5, "k'=3 of 8+2"}, {2, 4, 8, 8 * 5, "whole cells"},
             {1, 4, 100, 37, "one short cell"}, {7, 3, 1, 7 * 4 + 3, "cells of one byte"},
             {4, 2, 64, 64 * 8, "whole stripes"}, {16, 4, 0, 3u << 20, "16+4 derived 3 MiB"},
             {8, 2, 0, (5u << 20) + 12345, "8+2 derived 5 MiB"}, {8, 4, 0, 70000, "8+4 derived 70000"},
             {8, 2, 0, 10000, "8+2 derived 10000"}};
    unsigned shapes = 0, aborts = 0;
    for (size_t i = 0; i < sizeof t / sizeof *t; i++) {
        fx f;
        fx_make(&f, "fx-stream", 4, t[i].k, t[i].m, t[i].cell, t[i].len, 2);
        char root[PATH_MAX + 32];
        snprintf(root, sizeof root, "%s/stream", S);
        uint64_t nsums = chunk_sums_total(&f.g);
        uint64_t *rec = calloc(nsums + 1, 8);
        msrc ms; /* what the memory encoder, which this branch left alone, makes of the object */
        ms_build(&ms, &f.g, f.obj);
        bool enc = stream_encode_same(&f.g, f.obj, &ms);
        if (!enc)
            fprintf(ERR, "stream put %s: chunk_encode_stream's cells or sums differ from chunk_encode's\n", t[i].label);
        CHECK(enc);

        /* the same files and sums as chunk_be_put_object, from a source that changes each stripe once read */
        chunk_backend *be = stream_backend(root, f.n);
        vsrc v;
        vs_init(&v, &f.g, f.obj, true);
        chunk_put_src src = {&v, vs_fill};
        int rc = chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, rec);
        CHECK(rc == 0);
        if (!vs_once(&v))
            fprintf(ERR, "stream put %s: the source was read more than once or out of order\n", t[i].label);
        CHECK(vs_once(&v));
        bool same = rc == 0 && stream_same_files(&f, root) && memcmp(rec, f.rec, (size_t)nsums * 8) == 0;
        if (!same)
            fprintf(ERR, "stream put %s: chunk files or sums differ from chunk_be_put_object's\n", t[i].label);
        CHECK(same);
        same = rc == 0 && memcmp(rec, ms.rec, (size_t)nsums * 8) == 0 && stream_same_as_memory(be, &f, &ms);
        if (!same)
            fprintf(ERR, "stream put %s: chunk cells or sums differ from chunk_encode's\n", t[i].label);
        CHECK(same);
        chunk_obj *o = NULL;
        uint8_t *back = malloc((size_t)t[i].len);
        CHECK(chunk_obj_open(be, f.vol, f.vuuid, f.oid, NULL, ms.rec, &o) == 0);
        CHECK(o && chunk_obj_read(o, 0, t[i].len, back, 0, NULL) == 0 && memcmp(back, f.obj, (size_t)t[i].len) == 0);
        chunk_obj_close(o);
        free(back);
        vs_free(&v);
        chunk_be_close(be);

        /* an abort from the source at every stripe: its code comes back, and no chunk (nor a tmp file) is left */
        uint64_t ns = chunk_nstripes(&f.g);
        for (uint64_t at = 0; at < ns; at += ns > 8 ? ns / 4 : 1) {
            be = stream_backend(root, f.n);
            vs_init(&v, &f.g, f.obj, false);
            v.abort_at = at, v.abort_rc = -77 - (int)at;
            src.ctx = &v;
            CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL) == -77 - (int)at);
            CHECK(v.next == at + 1); /* nothing asked for past the stripe that aborted */
            CHECK(stream_files_left(root, f.n, f.vol) == 0);
            chunk_rd *r = NULL;
            chunk_ident id = {.volume = f.vol, .pos = 0};
            memcpy(id.vuuid, f.vuuid, 16), memcpy(id.oid, f.oid, 16);
            CHECK(chunk_be_rd_open(be, &id, &r) == TSDB_ERR_NOTFOUND);
            if (r)
                chunk_rd_close(r);
            /* the same backend takes the object afterwards, whole */
            vs_free(&v);
            vs_init(&v, &f.g, f.obj, false);
            CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL) == 0);
            CHECK(stream_same_files(&f, root));
            vs_free(&v);
            chunk_be_close(be);
            aborts++;
        }
        /* a chunk write that fails (the first, one in the middle, the last of the last stripe, when every other
         * position holds all its cells): the code comes back and no chunk is committed, then the object goes in */
        be = stream_backend(root, f.n);
        vs_init(&v, &f.g, f.obj, false);
        src.ctx = &v;
        chunk_fault_write = INT_MAX;
        CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL) == 0);
        int writes = INT_MAX - chunk_fault_write; /* cell writes of one whole put */
        chunk_fault_write = 0;
        vs_free(&v);
        chunk_be_close(be);
        CHECK(writes >= (int)chunk_npos(&f.g));
        int at_w[3] = {1, writes / 2 + 1, writes};
        for (int j = 0; j < 3; j++) {
            be = stream_backend(root, f.n);
            vs_init(&v, &f.g, f.obj, false);
            src.ctx = &v;
            chunk_fault_write = at_w[j];
            int wrc = chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL);
            chunk_fault_write = 0;
            int left = stream_files_left(root, f.n, f.vol);
            if (wrc != TSDB_ERR_IO || left != 0)
                fprintf(ERR, "stream put %s: cell write %d of %d failed: rc %d, %d chunk files left\n", t[i].label,
                        at_w[j], writes, wrc, left);
            CHECK(wrc == TSDB_ERR_IO && left == 0);
            vs_free(&v);
            vs_init(&v, &f.g, f.obj, false);
            CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL) == 0);
            CHECK(stream_same_files(&f, root));
            vs_free(&v);
            chunk_be_close(be);
            aborts++;
        }
        /* a positive abort code from the source is no success: TSDB_ERR_INVALID, and nothing is left */
        be = stream_backend(root, f.n);
        vs_init(&v, &f.g, f.obj, false);
        v.abort_at = v.ns - 1, v.abort_rc = 1;
        src.ctx = &v;
        CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, ~0u, NULL) == TSDB_ERR_INVALID);
        CHECK(stream_files_left(root, f.n, f.vol) == 0);
        vs_free(&v);
        chunk_be_close(be);
        /* a partial posmask: those positions only, the same files */
        be = stream_backend(root, f.n);
        vs_init(&v, &f.g, f.obj, true);
        src.ctx = &v;
        unsigned mask = 0x5u & ((1u << chunk_npos(&f.g)) - 1);
        CHECK(chunk_be_put_stream(be, f.vol, f.vuuid, f.oid, &f.g, 2, &src, mask, NULL) == 0 && vs_once(&v));
        CHECK(stream_files_left(root, f.n, f.vol) == popcount(mask));
        vs_free(&v);
        chunk_be_close(be);

        free(rec);
        ms_free(&ms);
        fx_free(&f);
        shapes++;
    }
    /* arguments */
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 4, 2, 32, 100) == 0);
    char root[PATH_MAX + 32];
    snprintf(root, sizeof root, "%s/stream-args", S);
    chunk_backend *be = stream_backend(root, 1);
    uint8_t id16[16] = {1};
    chunk_put_src none = {NULL, NULL};
    CHECK(chunk_be_put_stream(be, 3, id16, id16, &g, 2, &none, ~0u, NULL) == TSDB_ERR_INVALID);
    CHECK(chunk_be_put_stream(be, 3, id16, id16, &g, 2, NULL, ~0u, NULL) == TSDB_ERR_INVALID);
    chunk_be_close(be);
    printf("  stream put: %u shapes give put_object's files and chunk_encode's cells from a source read once, "
           "%u aborts and failed writes leave nothing\n",
           shapes, aborts);
}

/* Single-copy (m = 0, k' = 1, D5): encode, image, range reads, every damage kind, DOWN store, heal/repair/replace. */
static int m0_count_dir_chunks(const char *store_path, uint32_t vol)
{
    char d[PATH_MAX + 64];
    snprintf(d, sizeof d, "%s/s%u", store_path, vol);
    DIR *dir = opendir(d);
    if (!dir)
        return 0;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(dir)) != NULL) {
        size_t l = strlen(e->d_name);
        if (l >= 7 && strcmp(e->d_name + l - 6, ".chunk") == 0)
            n++;
    }
    closedir(dir);
    return n;
}

static int m0_stream_fill(void *ctx, uint64_t s, uint64_t off, uint8_t *buf, size_t len)
{
    (void)s;
    memcpy(buf, (const uint8_t *)ctx + off, len);
    return 0;
}

static void test_single_copy(void)
{
    /* 1. Encode (memory + stream + stripe) and chunk image round trip across shapes */
    static const struct {
        uint32_t cell;
        uint64_t len;
    } shapes[] = {{64, 1}, {64, 37}, {64, 64}, {48, 48 * 4 + 19}, {CHUNK_CELL_MIN, CHUNK_CELL_MIN * 3 + 777}};
    for (size_t si = 0; si < sizeof shapes / sizeof *shapes; si++) {
        chunk_geom g;
        CHECK(chunk_geom_make(&g, 1, 0, shapes[si].cell, shapes[si].len) == 0);
        uint8_t *obj = malloc((size_t)g.len);
        fill(obj, (size_t)g.len);
        msrc ms;
        ms_build(&ms, &g, obj);
        check_layout(&ms, obj);
        CHECK(chunk_npos(&g) == 1 && ms.clen[0] == g.len && memcmp(ms.cells[0], obj, (size_t)g.len) == 0);
        for (uint64_t c = 0; c < chunk_ncells(&g); c++) {
            uint64_t cl = chunk_cell_len(&g, c);
            uint64_t want = xxh64(obj + c * g.cell, (size_t)cl, 0);
            CHECK(ms.sums[0][c] == want && ms.rec[c] == want);
        }
        /* chunk_encode_stream matches chunk_encode byte for byte and sum for sum */
        uint64_t *ssums = calloc(chunk_sums_total(&g) + 1, 8);
        chunk_put_src psrc = {obj, m0_stream_fill};
        CHECK(chunk_encode_stream(&g, &psrc, NULL, NULL, ssums) == 0);
        CHECK(memcmp(ssums, ms.rec, (size_t)chunk_sums_total(&g) * 8) == 0);
        free(ssums);

        /* chunk image round trip + header checks for m = 0 */
        chunk_hdr h;
        memset(&h, 0, sizeof h);
        memset(h.vuuid, 0x33, 16);
        memset(h.oid, 0x44, 16);
        h.epoch = 9;
        h.g = g;
        h.pos = 0;
        h.chunk_len = g.len;
        size_t in = 0;
        uint8_t *img = chunk_image_build(&h, ms.cells[0], ms.sums[0], &in);
        CHECK(img && in == chunk_file_size(&g, 0));
        chunk_hdr back;
        const uint8_t *cells, *sums;
        CHECK(chunk_image_parse(img, in, true, &back, &cells, &sums) == 0);
        CHECK(back.g.k == 1 && back.g.m == 0 && back.pos == 0 && back.chunk_len == g.len);
        if (si == 3) {
            /* crafted m = 0 headers with k = 2 (matching k = 2 chunk_len so ONLY the m = 0 geometry rule rejects it)
             * or pos = 1 must be rejected by chunk_hdr_decode */
            uint8_t badhdr[CHUNK_HDR_BYTES];
            memcpy(badhdr, img, CHUNK_HDR_BYTES);
            badhdr[64] = 2; /* k = 2 with m = 0 */
            chunk_put_le64(badhdr + 88, 2 * g.cell + (g.len - 4 * g.cell)); /* pos 0 cells 0, 2, 4 for k = 2 */
            CHECK(chunk_hdr_decode(badhdr, &back) == TSDB_ERR_CORRUPT);
            memcpy(badhdr, img, CHUNK_HDR_BYTES);
            badhdr[68] = 1; /* pos = 1 with m = 0 */
            CHECK(chunk_hdr_decode(badhdr, &back) == TSDB_ERR_CORRUPT);
        }
        free(img);

        /* 2. In-memory range reads: healthy, cell corruption, absent/ioerr/trunc, DOWN */
        chunk_source src = ms_source(&ms);
        range rg[64];
        size_t nr = make_ranges(&g, rg, 64);
        uint8_t *buf = malloc((size_t)g.len + 1);
        for (size_t ri = 0; ri < nr; ri++) {
            for (int use_rec = 0; use_rec < 2; use_rec++) {
                chunk_report rep;
                memset(buf, 0xA5, (size_t)rg[ri].len);
                CHECK(chunk_read_range(&src, &g, use_rec ? ms.rec : NULL, rg[ri].off, rg[ri].len, buf, 0, &rep) == 0);
                CHECK(memcmp(buf, obj + rg[ri].off, (size_t)rg[ri].len) == 0);
                CHECK(rep.decoded_cells == 0 && rep.bad_cells == 0);
            }
            chunk_report rep;
            memset(buf, 0xA5, (size_t)rg[ri].len);
            CHECK(chunk_read_range(&src, &g, NULL, rg[ri].off, rg[ri].len, buf, CHUNK_RR_RAW, &rep) == 0);
            CHECK(memcmp(buf, obj + rg[ri].off, (size_t)rg[ri].len) == 0 && rep.decoded_cells == 0);
        }
        if (si == 3) {
            /* flip byte in cell 1 (offset 48 + 7): reads touching cell 1 -> CORRUPT, never fabricated (kills m0parity) */
            ms.cells[0][g.cell + 7] ^= 0x55;
            for (int use_rec = 0; use_rec < 2; use_rec++) {
                chunk_report rep;
                memset(buf, 0xA5, (size_t)g.len);
                int rc = chunk_read_range(&src, &g, use_rec ? ms.rec : NULL, g.cell, g.cell, buf, 0, &rep);
                CHECK(rc == TSDB_ERR_CORRUPT);
                CHECK(rep.st[0] == CHUNK_ST_DAMAGED && rep.bad_cells == 1 && rep.decoded_cells == 0);
                for (uint32_t j = 0; j < g.cell; j++)
                    CHECK(buf[j] == 0xA5); /* never fabricated */
            }
            /* undamaged cell 0 and cells 2..4 still read cleanly */
            CHECK(chunk_read_range(&src, &g, ms.rec, 0, g.cell, buf, 0, NULL) == 0 &&
                  memcmp(buf, obj, g.cell) == 0);
            CHECK(chunk_read_range(&src, &g, ms.rec, 2 * g.cell, g.len - 2 * g.cell, buf, 0, NULL) == 0 &&
                  memcmp(buf, obj + 2 * g.cell, (size_t)(g.len - 2 * g.cell)) == 0);
            ms.cells[0][g.cell + 7] ^= 0x55;

            /* absent / ioerr / damaged -> CORRUPT; DOWN -> UNAVAILABLE (checked and RAW) */
            int errs[3] = {CHUNK_ST_ABSENT, CHUNK_ST_IOERR, CHUNK_ST_DAMAGED};
            for (int ei = 0; ei < 3; ei++) {
                ms.fail[0] = errs[ei];
                chunk_report rep;
                memset(buf, 0xA5, (size_t)g.len);
                CHECK(chunk_read_range(&src, &g, ms.rec, 0, g.len, buf, 0, &rep) == TSDB_ERR_CORRUPT);
                CHECK(rep.decoded_cells == 0 && buf[0] == 0xA5);
            }
            ms.fail[0] = CHUNK_ST_DOWN;
            for (int raw = 0; raw < 2; raw++) {
                chunk_report rep;
                memset(buf, 0xA5, (size_t)g.len);
                int rc = chunk_read_range(&src, &g, raw ? NULL : ms.rec, 0, g.len, buf, raw ? CHUNK_RR_RAW : 0, &rep);
                CHECK(rc == TSDB_ERR_UNAVAILABLE && rep.st[0] == CHUNK_ST_DOWN && rep.decoded_cells == 0);
                CHECK(buf[0] == 0xA5);
            }
            ms.fail[0] = 0;
        }
        free(buf);
        ms_free(&ms);
        free(obj);
    }

    /* 3. Files on a 3-store backend: placement at chunk_be_place(oid, 0), every damage kind, DOWN store, heal/repair/replace */
    char dir[PATH_MAX + 32], stp[3][PATH_MAX + 64];
    const char *pp[3];
    uint8_t ids[3 * 16];
    fresh("m0-be", dir, sizeof dir);
    for (int i = 0; i < 3; i++) {
        snprintf(stp[i], sizeof stp[i], "%s/st%d", dir, i);
        pp[i] = stp[i];
        CHECK(chunk_store_init(stp[i], NULL, ids + 16 * i) == 0);
    }
    chunk_backend *be = NULL;
    chunk_be_opts opt_all = {.min_up = 3};
    CHECK(chunk_be_open2(&be, pp, 3, ids, &opt_all) == 0);
    uint8_t vuuid[16];
    chunk_random(vuuid, 16);
    const uint32_t vol = 5;

    /* Put 12 m = 0 objects (guaranteeing objects land across all 3 stores) */
    uint8_t oids[12][16];
    uint8_t *objs[12];
    uint64_t *recs[12];
    chunk_geom gs[12];
    int placed[12];
    int per_store[3] = {0, 0, 0};
    for (int i = 0; i < 12; i++) {
        CHECK(chunk_geom_make(&gs[i], 1, 0, 64, 64 * 4 + 13 + (uint64_t)i * 7) == 0);
        objs[i] = malloc((size_t)gs[i].len);
        fill(objs[i], (size_t)gs[i].len);
        recs[i] = calloc(chunk_sums_total(&gs[i]) + 1, 8);
        /* Pick oid so first 3 objects cover stores 0, 1, 2 deterministically */
        do {
            chunk_random(oids[i], 16);
            placed[i] = chunk_be_place(be, oids[i], 0);
        } while (i < 3 && placed[i] != i);
        per_store[placed[i]]++;
        if (i & 1) {
            chunk_put_src psrc = {objs[i], m0_stream_fill};
            CHECK(chunk_be_put_stream(be, vol, vuuid, oids[i], &gs[i], 2, &psrc, ~0u, recs[i]) == 0);
        } else {
            CHECK(chunk_be_put_object(be, vol, vuuid, oids[i], &gs[i], 2, objs[i], ~0u, recs[i]) == 0);
        }
        /* Chunk must exist ONLY on chunk_be_place(be, oid, 0) */
        char hex[33], p[sizeof stp[0] + 64];
        chunk_oid_hex(oids[i], hex);
        for (int s = 0; s < 3; s++) {
            snprintf(p, sizeof p, "%s/s%u/o%s.0.chunk", pp[s], vol, hex);
            CHECK((access(p, F_OK) == 0) == (s == placed[i]));
        }
    }
    for (int s = 0; s < 3; s++)
        CHECK(m0_count_dir_chunks(stp[s], vol) == per_store[s]);

    /* Read all 12 objects (full + ranges, checked + RAW, with + without expect/rec_sums) */
    for (int i = 0; i < 12; i++) {
        chunk_obj *o = NULL;
        CHECK(chunk_obj_open(be, vol, vuuid, oids[i], (i & 1) ? &gs[i] : NULL, (i & 1) ? recs[i] : NULL, &o) == 0);
        CHECK(chunk_obj_geom(o)->k == 1 && chunk_obj_geom(o)->m == 0 && chunk_obj_geom(o)->len == gs[i].len);
        uint8_t *buf = malloc((size_t)gs[i].len);
        CHECK(chunk_obj_read(o, 0, gs[i].len, buf, 0, NULL) == 0 && memcmp(buf, objs[i], (size_t)gs[i].len) == 0);
        CHECK(chunk_obj_read(o, 50, 100, buf, 0, NULL) == 0 && memcmp(buf, objs[i] + 50, 100) == 0);
        CHECK(chunk_obj_read(o, 50, 100, buf, CHUNK_RR_RAW, NULL) == 0 && memcmp(buf, objs[i] + 50, 100) == 0);
        chunk_obj_close(o);
        free(buf);
    }

    /* Every damage kind on disk for object 0 (on store 0): read error + repair reports damage and changes nothing */
    char hex0[33], f0[sizeof stp[0] + 64];
    chunk_oid_hex(oids[0], hex0);
    snprintf(f0, sizeof f0, "%s/s%u/o%s.0.chunk", stp[0], vol, hex0);
    size_t orig0_n = 0;
    uint8_t *orig0 = slurp(f0, &orig0_n);
    CHECK(orig0 && orig0_n == chunk_file_size(&gs[0], 0));
    chunk_ident id0 = {.volume = vol, .pos = 0};
    memcpy(id0.vuuid, vuuid, 16);
    memcpy(id0.oid, oids[0], 16);
    chunk_heal_opts ho = {.epoch = 2, .scrub = true};
    chunk_heal_report hrep;
    /* Whole object: repair reports chunks_ok == 1 */
    CHECK(chunk_be_repair(be, &id0, &ho, &hrep) == 0 && hrep.objects == 1 && hrep.chunks_ok == 1 &&
          hrep.unrecoverable == 0);

    enum { M0D_HDR, M0D_SUMS, M0D_FTR, M0D_CELL, M0D_TRUNC, M0D_EMPTY, M0D_DEL, M0D_KINDS };
    for (int dk = 0; dk < M0D_KINDS; dk++) {
        uint8_t *dmg = malloc(orig0_n + 1);
        memcpy(dmg, orig0, orig0_n);
        size_t dn = orig0_n;
        switch (dk) {
        case M0D_HDR: dmg[20] ^= 0x40; spit(f0, dmg, dn); break;
        case M0D_SUMS: dmg[CHUNK_HDR_BYTES + gs[0].len + 2] ^= 0x40; spit(f0, dmg, dn); break;
        case M0D_FTR: dmg[dn - 4] ^= 0x40; spit(f0, dmg, dn); break;
        case M0D_CELL: dmg[CHUNK_HDR_BYTES + 10] ^= 0x40; spit(f0, dmg, dn); break;
        case M0D_TRUNC: dn -= 9; spit(f0, dmg, dn); break;
        case M0D_EMPTY: dn = 0; spit(f0, dmg, dn); break;
        case M0D_DEL: unlink(f0); break;
        }
        chunk_obj *o = NULL;
        int orc = chunk_obj_open(be, vol, vuuid, oids[0], &gs[0], recs[0], &o);
        if (dk == M0D_CELL) {
            CHECK(orc == 0 && o != NULL);
            uint8_t *buf = malloc((size_t)gs[0].len);
            memset(buf, 0xA5, (size_t)gs[0].len);
            chunk_report rrep;
            CHECK(chunk_obj_read(o, 0, gs[0].len, buf, 0, &rrep) == TSDB_ERR_CORRUPT);
            CHECK(rrep.decoded_cells == 0 && rrep.st[0] == CHUNK_ST_DAMAGED && buf[0] == 0xA5);
            chunk_obj_close(o);
            free(buf);
        } else if (dk == M0D_DEL) {
            CHECK(orc == TSDB_ERR_NOTFOUND);
        } else {
            CHECK(orc == TSDB_ERR_CORRUPT);
        }
        /* repair reports damage as unrecoverable and changes nothing on disk (objects == 1 when header identifies m=0) */
        CHECK(chunk_be_repair(be, &id0, &ho, &hrep) == 0);
        uint64_t want_obj = (dk == M0D_SUMS || dk == M0D_FTR || dk == M0D_CELL) ? 1 : 0;
        CHECK(hrep.objects == want_obj && hrep.unrecoverable == 1 && hrep.chunks_ok == 0 && hrep.rebuilt_missing == 0 &&
              hrep.rebuilt_damaged == 0 && hrep.bytes == 0);
        if (dk == M0D_DEL) {
            CHECK(access(f0, F_OK) != 0); /* never writes an empty chunk */
        } else {
            size_t after_n = 0;
            uint8_t *after = slurp(f0, &after_n);
            CHECK(after_n == dn && (dn == 0 || (after && memcmp(after, dmg, dn) == 0)));
            free(after);
        }
        /* heal on store 0 also reports the damaged m = 0 object as unrecoverable (for on-disk files) */
        if (dk != M0D_DEL) {
            CHECK(chunk_be_heal(be, vol, 0, &ho, &hrep) == 0);
            CHECK(hrep.objects == (uint64_t)per_store[0] && hrep.chunks_ok == (uint64_t)per_store[0] - 1 &&
                  hrep.unrecoverable == 1 && hrep.rebuilt_missing == 0 && hrep.rebuilt_damaged == 0 && hrep.bytes == 0);
        }
        spit(f0, orig0, orig0_n); /* restore */
        free(dmg);
    }
    free(orig0);

    /* Store DOWN: min_up = 3 refuses; min_up = 2 makes store 0's m = 0 objects UNAVAILABLE while stores 1-2 read exact */
    chunk_be_close(be);
    be = NULL;
    const char *pp_down0[3] = {NULL, stp[1], stp[2]};
    CHECK(chunk_be_open2(&be, pp_down0, 3, ids, &opt_all) == TSDB_ERR_UNAVAILABLE);
    chunk_be_opts opt_two = {.min_up = 2};
    CHECK(chunk_be_open2(&be, pp_down0, 3, ids, &opt_two) == 0);
    for (int i = 0; i < 12; i++) {
        chunk_obj *o = NULL;
        int orc = chunk_obj_open(be, vol, vuuid, oids[i], &gs[i], recs[i], &o);
        if (placed[i] == 0) {
            CHECK(orc == TSDB_ERR_UNAVAILABLE);
            CHECK(chunk_obj_open(be, vol, vuuid, oids[i], NULL, NULL, &o) == TSDB_ERR_UNAVAILABLE);
        } else {
            CHECK(orc == 0 && o != NULL);
            uint8_t *buf = malloc((size_t)gs[i].len);
            CHECK(chunk_obj_read(o, 0, gs[i].len, buf, 0, NULL) == 0 && memcmp(buf, objs[i], (size_t)gs[i].len) == 0);
            chunk_obj_close(o);
            free(buf);
        }
    }
    /* Put targeting DOWN store 0 is refused with UNAVAILABLE */
    CHECK(chunk_be_put_object(be, vol, vuuid, oids[0], &gs[0], 3, objs[0], ~0u, NULL) == TSDB_ERR_UNAVAILABLE);
    /* Damaged m = 0 object on UP store 1 with expect returns CORRUPT even while store 0 is DOWN */
    char hex1[33], f1[sizeof stp[1] + 64];
    chunk_oid_hex(oids[1], hex1);
    snprintf(f1, sizeof f1, "%s/s%u/o%s.0.chunk", stp[1], vol, hex1);
    size_t orig1_n = 0;
    uint8_t *orig1 = slurp(f1, &orig1_n);
    uint8_t *bad1 = malloc(orig1_n);
    memcpy(bad1, orig1, orig1_n);
    bad1[20] ^= 0x80;
    spit(f1, bad1, orig1_n);
    chunk_obj *o1 = NULL;
    CHECK(chunk_obj_open(be, vol, vuuid, oids[1], &gs[1], recs[1], &o1) == TSDB_ERR_CORRUPT);
    spit(f1, orig1, orig1_n);
    free(bad1);
    free(orig1);

    /* Attach store 0 back (the put above raised the volume fence to 3): its m = 0 objects are checked and intact */
    ho.epoch = 3;
    CHECK(chunk_be_attach(be, 0, stp[0], ids, &ho, &hrep) == 0);
    CHECK(chunk_be_store_state(be, 0) == CHUNK_STORE_UP && hrep.chunks_ok == (uint64_t)per_store[0] &&
          hrep.unrecoverable == 0 && hrep.rebuilt_missing == 0);

    /* Replace a failed-in-service store holding m = 0 objects: counts them unrecoverable, never writes an empty chunk */
    chunk_store *st0 = chunk_be_store(be, 0);
    CHECK(st0 != NULL);
    if (st0)
        chunk_store_test_fail(st0);
    CHECK(chunk_be_store_state(be, 0) == CHUNK_STORE_DOWN_IOERR);
    char np0[sizeof dir + 32];
    snprintf(np0, sizeof np0, "%s/st0-new", dir);
    uint8_t newid[16];
    CHECK(chunk_be_replace(be, 0, np0, newid, &ho, &hrep) == 0);
    CHECK(chunk_be_store_state(be, 0) == CHUNK_STORE_UP);
    CHECK(hrep.unrecoverable == (uint64_t)per_store[0] && hrep.rebuilt_missing == 0 && hrep.rebuilt_damaged == 0 &&
          hrep.bytes == 0);
    CHECK(m0_count_dir_chunks(np0, vol) == 0); /* never an empty chunk */
    /* Objects on stores 1 and 2 remain intact and readable */
    for (int i = 0; i < 12; i++) {
        chunk_obj *o = NULL;
        int orc = chunk_obj_open(be, vol, vuuid, oids[i], &gs[i], recs[i], &o);
        if (placed[i] == 0) {
            CHECK(orc == TSDB_ERR_NOTFOUND);
        } else {
            CHECK(orc == 0 && o != NULL);
            uint8_t *buf = malloc((size_t)gs[i].len);
            CHECK(chunk_obj_read(o, 0, gs[i].len, buf, 0, NULL) == 0 && memcmp(buf, objs[i], (size_t)gs[i].len) == 0);
            chunk_obj_close(o);
            free(buf);
        }
    }

    chunk_be_close(be);
    for (int i = 0; i < 12; i++) {
        free(objs[i]);
        free(recs[i]);
    }
    printf("  single-copy (m = 0, k' = 1): encode, image, range reads, all damage kinds, DOWN store, heal/repair/attach/replace\n");
}

/* ---------------------------------------------------------------- main */
static void set_mutant(const char *m)
{
    if (!strcmp(m, "nosums"))
        chunk_mutant = CHUNK_MUT_NOSUMS;
    else if (!strcmp(m, "nofence"))
        chunk_mutant = CHUNK_MUT_NOFENCE;
    else if (!strcmp(m, "eof"))
        chunk_mutant = CHUNK_MUT_EOF;
    else if (!strcmp(m, "settings"))
        chunk_mutant = CHUNK_MUT_SETTINGS;
    else if (!strcmp(m, "nosync"))
        chunk_mutant = CHUNK_MUT_NOSYNC;
    else if (!strcmp(m, "epochnosync"))
        chunk_mutant = CHUNK_MUT_EPOCH_NOSYNC;
    else if (!strcmp(m, "streamreread"))
        chunk_mutant = CHUNK_MUT_STREAM_REREAD;
    else if (!strcmp(m, "m0parity"))
        chunk_mutant = CHUNK_MUT_M0_PARITY;
    else {
        fprintf(stderr, "test_chunk: no mutant %s\n", m);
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

static void test_chunk_random_emfile(void)
{
    printf("  chunk_random under EMFILE\n");
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        struct rlimit rl;
        if (getrlimit(RLIMIT_NOFILE, &rl) != 0)
            _exit(2);
        rlim_t lim = rl.rlim_cur < 64 ? rl.rlim_cur : 64;
        struct rlimit small = {.rlim_cur = lim, .rlim_max = rl.rlim_max};
        if (setrlimit(RLIMIT_NOFILE, &small) != 0)
            _exit(3);
        int held[64], nheld = 0;
        while (nheld < 64) {
            int fd = dup(0);
            if (fd < 0)
                break;
            held[nheld++] = fd;
        }
        int probe = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
        if (probe >= 0 || errno != EMFILE) {
            if (probe >= 0)
                close(probe);
            _exit(4);
        }
        uint8_t a[32] = {0}, b[32] = {0}, z[32] = {0};
        int r1 = chunk_random(a, sizeof a);
        int r2 = chunk_random(b, sizeof b);
        for (int i = 0; i < nheld; i++)
            close(held[i]);
        if (r1 != 0 || r2 != 0 || memcmp(a, z, sizeof a) == 0 || memcmp(a, b, sizeof a) == 0)
            _exit(5);
        _exit(0);
    }
    int st = 0;
    CHECK(waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0);
}

/* Concurrent degraded reader worker for test_p26_open_and_par_read: races obj_ensure_pos() across threads. */
typedef struct p26_rd_arg {
    chunk_obj *o;
    const uint8_t *want;
    size_t len;
    int ok;
} p26_rd_arg;

static void *p26_degrade_worker(void *v)
{
    p26_rd_arg *a = v;
    uint8_t *buf = malloc(a->len);
    int ok = buf != NULL;
    for (int i = 0; ok && i < 4; i++) {
        chunk_report rep;
        memset(buf, 0, a->len);
        if (chunk_obj_read(a->o, 0, a->len, buf, 0, &rep) != 0 || memcmp(buf, a->want, a->len) != 0 ||
            rep.decoded_cells == 0)
            ok = 0;
    }
    free(buf);
    a->ok = ok;
    return NULL;
}

/* P-26: primary-store probe + fallback in chunk_be_rd_open, lazy parity open in chunk_obj_open, and parallel
 * multi-chunk reads (healthy + degraded fallback). */
static void test_p26_open_and_par_read(void)
{
    /* 1. chunk_be_rd_open probes primary store first, and still falls back when chunk lives on another store. */
    fx f;
    fx_make(&f, "fx-p26-fb", 6, 4, 2, 4096, 4096 * 8, 1);
    uint8_t alt_oid[16];
    chunk_random(alt_oid, 16);
    chunk_geom ag;
    CHECK(chunk_geom_make(&ag, 2, 1, 4096, 4096 * 2) == 0);
    chunk_ident aid = {.volume = f.vol, .pos = 0};
    memcpy(aid.vuuid, f.vuuid, 16);
    memcpy(aid.oid, alt_oid, 16);
    int primary = chunk_be_place(f.be, alt_oid, 0);
    int other = (primary + 3) % 6;
    uint8_t cell[4096];
    fill(cell, sizeof cell);
    CHECK(chunk_be_put(f.be, other, &aid, &ag, 2, cell, NULL) == 0);
    chunk_rd *rd = NULL;
    CHECK(chunk_be_rd_open(f.be, &aid, &rd) == 0 && rd != NULL);
    if (rd) {
        uint8_t got[4096];
        CHECK(chunk_rd_read(rd, 0, got, sizeof got) == 0 && memcmp(got, cell, sizeof cell) == 0);
        chunk_rd_close(rd);
    }
    fx_free(&f);

    /* 2. Lazy parity open: healthy open does not open parity FDs; deleting parity after open still lets healthy
     * multi-chunk parallel read succeed (and leaves the deleted parity absent when lazily probed); corrupting a data
     * chunk after open triggers lazy parity open in degrade() across surviving parity. */
    fx_make(&f, "fx-p26-lazy", 6, 4, 2, 65536, 65536 * 12 + 1234, 1);
    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, &f.g, f.rec, &o) == 0 && o != NULL);
    char p5[PATH_MAX + 128];
    fx_path(&f, 5, p5, sizeof p5);
    CHECK(unlink(p5) == 0); /* parity 5 unlinked after open: proves healthy open did not hold it open */
    uint8_t *buf = malloc(f.g.len);
    chunk_report rep;
    /* Healthy multi-chunk parallel read (checked and RAW) succeeds without touching parity */
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0 &&
          rep.decoded_cells == 0);
    memset(buf, 0, f.g.len);
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, CHUNK_RR_RAW, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0 &&
          rep.decoded_cells == 0);
    /* Flip a byte in data chunk 1 on disk (triggers checksum mismatch in parallel path -> fallback to degrade() ->
     * lazily opens parity position 4 and reconstructs bit-exact while parity 5 is absent!) */
    char p1[PATH_MAX + 128];
    fx_path(&f, 1, p1, sizeof p1);
    size_t n1 = 0;
    uint8_t *raw1 = slurp(p1, &n1);
    CHECK(raw1 && n1 > CHUNK_HDR_BYTES + 100);
    raw1[CHUNK_HDR_BYTES + 100] ^= 0xff;
    spit(p1, raw1, n1);
    free(raw1);
    memset(buf, 0, f.g.len);
    CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0 &&
          rep.decoded_cells > 0);
    CHECK(chunk_obj_pos_status(o, 5) == CHUNK_ST_ABSENT); /* parity 5 was not open at chunk_obj_open */
    chunk_obj_close(o);
    free(buf);
    fx_free(&f);

    /* 2b. Concurrent multi-threaded lazy parity open (obj_ensure_pos under contention). */
    fx_make(&f, "fx-p26-race", 6, 4, 2, 65536, 65536 * 8 + 321, 1);
    o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, &f.g, f.rec, &o) == 0 && o != NULL);
    char p0[PATH_MAX + 128];
    fx_path(&f, 0, p0, sizeof p0);
    size_t n0 = 0;
    uint8_t *raw0 = slurp(p0, &n0);
    CHECK(raw0 && n0 > CHUNK_HDR_BYTES + 50);
    raw0[CHUNK_HDR_BYTES + 50] ^= 0x55;
    spit(p0, raw0, n0);
    free(raw0);
    pthread_t th[4];
    p26_rd_arg args[4];
    for (int i = 0; i < 4; i++) {
        args[i] = (p26_rd_arg){.o = o, .want = f.obj, .len = f.g.len, .ok = 0};
        CHECK(pthread_create(&th[i], NULL, p26_degrade_worker, &args[i]) == 0);
    }
    for (int i = 0; i < 4; i++) {
        pthread_join(th[i], NULL);
        CHECK(args[i].ok == 1);
    }
    chunk_obj_close(o);
    fx_free(&f);

    /* 3. All data chunks missing BEFORE open (k=2, m=2): both expect==NULL and expect!=NULL must fall back to
     * scanning parity positions to discover geometry and open surviving parity chunks. */
    fx_make(&f, "fx-p26-alldata", 4, 2, 2, 4096, 4096 * 6 + 77, 1);
    for (unsigned dp = 0; dp < 2; dp++) {
        char dpth[PATH_MAX + 128];
        fx_path(&f, dp, dpth, sizeof dpth);
        CHECK(unlink(dpth) == 0);
    }
    buf = malloc(f.g.len);
    for (int with_expect = 0; with_expect < 2; with_expect++) {
        o = NULL;
        CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, with_expect ? &f.g : NULL, f.rec, &o) == 0 && o != NULL);
        if (o) {
            CHECK(chunk_obj_geom(o)->k == 2 && chunk_obj_geom(o)->m == 2 && chunk_obj_geom(o)->len == f.g.len);
            memset(buf, 0, f.g.len);
            CHECK(chunk_obj_read(o, 0, f.g.len, buf, 0, &rep) == 0 && memcmp(buf, f.obj, f.g.len) == 0 &&
                  rep.decoded_cells > 0);
            chunk_obj_close(o);
        }
    }
    free(buf);
    fx_free(&f);
    printf("  P-26: primary-first open + fallback, lazy parity open, all-data-lost open, and parallel multi-chunk read\n");
}

/* P-37 regression tests:
 *  1) streaming chunk_ftr_make / chunk_ftr_check bit-identity against xxh64(hdr || table) across varied cell counts,
 *  2) cached iso_rs_plan reuse across multiple degraded stripes with both constant and changing per-stripe erasure
 *     masks, plus CHUNK_RR_RAW degraded reads spanning cell boundaries. */
static void test_p37_ftr_and_plan_cache(void)
{
    /* 1. ftr_hash bit-identity across tail/lane edge cases */
    static const uint64_t counts[] = {0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 100, 1025};
    uint8_t hdr[CHUNK_HDR_BYTES];
    fill(hdr, sizeof hdr);
    for (size_t ci = 0; ci < sizeof counts / sizeof counts[0]; ci++) {
        uint64_t nc = counts[ci];
        size_t tlen = (size_t)(nc * 8);
        uint8_t *tab = malloc(tlen ? tlen : 1);
        uint8_t *cat = malloc(CHUNK_HDR_BYTES + tlen);
        CHECK(tab && cat);
        if (tlen)
            fill(tab, tlen);
        memcpy(cat, hdr, CHUNK_HDR_BYTES);
        if (tlen)
            memcpy(cat + CHUNK_HDR_BYTES, tab, tlen);
        uint64_t want = xxh64(cat, CHUNK_HDR_BYTES + tlen, 0);
        uint8_t ftr[CHUNK_FTR_BYTES];
        chunk_ftr_make(ftr, hdr, tab, nc);
        CHECK(chunk_le64(ftr) == want);
        CHECK(chunk_ftr_check(hdr, tab, nc, ftr) == 0);
        /* Flip one bit in header -> must fail */
        hdr[nc % CHUNK_HDR_BYTES] ^= 1;
        CHECK(chunk_ftr_check(hdr, tab, nc, ftr) != 0);
        hdr[nc % CHUNK_HDR_BYTES] ^= 1;
        /* Flip one bit in sums table -> must fail */
        if (tlen) {
            tab[(nc * 5) % tlen] ^= 1;
            CHECK(chunk_ftr_check(hdr, tab, nc, ftr) != 0);
            tab[(nc * 5) % tlen] ^= 1;
        }
        free(cat);
        free(tab);
    }

    /* 2. Multi-stripe degraded reads: constant erasure mask + per-stripe changing erasure masks + raw cross-cell */
    const unsigned k = 8, m = 4;
    const uint32_t cell = 4096;
    const uint64_t nstripes = 6;
    const uint64_t obj_len = (uint64_t)k * cell * nstripes;
    fx f;
    fx_make(&f, "fx-p37", 6, k, m, cell, obj_len, 1);

    /* (a) Constant erasure mask across all 6 stripes (unlink pos 1 and pos 6) */
    char p1[PATH_MAX + 128], p6[PATH_MAX + 128];
    fx_path(&f, 1, p1, sizeof p1);
    fx_path(&f, 6, p6, sizeof p6);
    size_t n1 = 0, n6 = 0;
    uint8_t *b1 = slurp(p1, &n1);
    uint8_t *b6 = slurp(p6, &n6);
    CHECK(unlink(p1) == 0 && unlink(p6) == 0);

    chunk_obj *o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, f.rec, &o) == 0 && o);
    uint8_t *out = malloc(obj_len);
    CHECK(out != NULL);
    chunk_report rep;
    CHECK(chunk_obj_read(o, 0, obj_len, out, 0, &rep) == 0);
    CHECK(memcmp(out, f.obj, obj_len) == 0);
    CHECK(rep.decoded_cells == nstripes * 2);

    /* Raw-mode degraded read spanning two erased cells near opposite edges of a cell boundary */
    for (uint64_t s = 0; s < nstripes; s++) {
        uint64_t base_off = s * k * cell;
        /* Spans cell 1 (erased, offset cell-13..cell) and cell 2 (present, 0..27) */
        uint64_t roff = base_off + cell + (cell - 13);
        uint64_t rlen = 40;
        uint8_t rbuf[40];
        CHECK(chunk_obj_read(o, roff, rlen, rbuf, CHUNK_RR_RAW, NULL) == 0);
        CHECK(memcmp(rbuf, f.obj + roff, rlen) == 0);
        /* Spans from cell 1 (erased, end) all the way through cell 6 (erased, start) */
        uint64_t roff2 = base_off + cell + (cell - 7);
        uint64_t rlen2 = 7 + 4 * (uint64_t)cell + 19;
        CHECK(chunk_obj_read(o, roff2, rlen2, out, CHUNK_RR_RAW, NULL) == 0);
        CHECK(memcmp(out, f.obj + roff2, rlen2) == 0);
    }
    chunk_obj_close(o);
    spit(p1, b1, n1);
    spit(p6, b6, n6);
    free(b1);
    free(b6);

    /* (b) Changing per-stripe erasure masks: corrupt a DIFFERENT pair of positions in each of the 6 stripes */
    static const unsigned bad_pair[6][2] = {{0, 1}, {2, 3}, {4, 5}, {6, 7}, {0, 8}, {1, 11}};
    for (uint64_t s = 0; s < nstripes; s++) {
        for (int j = 0; j < 2; j++) {
            char cp[PATH_MAX + 128];
            fx_path(&f, bad_pair[s][j], cp, sizeof cp);
            int fd = open(cp, O_RDWR);
            CHECK(fd >= 0);
            if (fd >= 0) {
                off_t at = (off_t)(CHUNK_HDR_BYTES + s * cell + 17);
                uint8_t byte = 0;
                CHECK(pread(fd, &byte, 1, at) == 1);
                byte ^= 0x3c;
                CHECK(pwrite(fd, &byte, 1, at) == 1);
                close(fd);
            }
        }
    }
    o = NULL;
    CHECK(chunk_obj_open(f.be, f.vol, f.vuuid, f.oid, NULL, f.rec, &o) == 0 && o);
    memset(out, 0, obj_len);
    memset(&rep, 0, sizeof rep);
    CHECK(chunk_obj_read(o, 0, obj_len, out, 0, &rep) == 0);
    CHECK(memcmp(out, f.obj, obj_len) == 0);
    CHECK(rep.decoded_cells >= 10);
    chunk_obj_close(o);

    free(out);
    fx_free(&f);
    printf("  p37: ftr_hash bit-identity (12 shapes) + cached RS plan across constant and changing stripe masks\n");
}

/* R9 (E10): known-erasure read path (chunk_source.positions & chunk_obj_open_pos). */
typedef struct ke_ctx {
    msrc *m;
    unsigned read_calls[CHUNK_POS_MAX];
    unsigned sums_calls[CHUNK_POS_MAX];
} ke_ctx;

static int ke_read(void *ctx, unsigned pos, uint64_t off, void *buf, size_t len)
{
    ke_ctx *k = ctx;
    k->read_calls[pos]++;
    return ms_read(k->m, pos, off, buf, len);
}

static const uint64_t *ke_sums(void *ctx, unsigned pos, int *status)
{
    ke_ctx *k = ctx;
    k->sums_calls[pos]++;
    return ms_sums(k->m, pos, status);
}

static void test_known_erasures(void)
{
    chunk_geom g;
    CHECK(chunk_geom_make(&g, 4, 2, 64, 64 * 10 + 19) == 0);
    uint8_t *obj = malloc(g.len), *out = malloc(g.len);
    for (size_t i = 0; i < g.len; i++)
        obj[i] = (uint8_t)(i * 13 + (i >> 4) + 7);
    msrc m;
    ms_build(&m, &g, obj);

    /* Position 1 is unwritten (known erasure); poison m.fail[1] so any accidental request fails loudly */
    m.fail[1] = CHUNK_ST_ABSENT;
    ke_ctx kc = {.m = &m};
    chunk_source src = {.ctx = &kc, .read = ke_read, .sums = ke_sums, .positions = 0x3fu & ~(1u << 1)};
    snprintf(src.name, sizeof src.name, "known-erasure");

    /* 1. Whole-cell and RAW reads succeed bit-exact; unwritten position 1 is NEVER requested */
    for (int raw = 0; raw < 2; raw++) {
        memset(kc.read_calls, 0, sizeof kc.read_calls);
        memset(kc.sums_calls, 0, sizeof kc.sums_calls);
        memset(out, 0, g.len);
        chunk_report rep;
        CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, raw ? CHUNK_RR_RAW : 0, &rep) == 0);
        CHECK(memcmp(out, obj, g.len) == 0);
        CHECK(kc.read_calls[1] == 0 && kc.sums_calls[1] == 0);
        CHECK(rep.st[1] == CHUNK_ST_UNWRITTEN);
    }

    /* 2. One written position DOWN (pos 2): 4 written positions remain (== k = 4) -> still decodes bit-exact */
    m.fail[2] = CHUNK_ST_DOWN;
    memset(kc.read_calls, 0, sizeof kc.read_calls);
    memset(out, 0, g.len);
    chunk_report rep;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == 0);
    CHECK(memcmp(out, obj, g.len) == 0);
    CHECK(kc.read_calls[1] == 0 && kc.sums_calls[1] == 0);

    /* 3. Two written positions DOWN (pos 2, pos 3): only 3 written reachable (< k) -> UNAVAILABLE, never CORRUPT */
    m.fail[3] = CHUNK_ST_DOWN;
    memset(kc.read_calls, 0, sizeof kc.read_calls);
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_UNAVAILABLE);
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, CHUNK_RR_RAW, &rep) == TSDB_ERR_UNAVAILABLE);
    CHECK(kc.read_calls[1] == 0 && kc.sums_calls[1] == 0);

    /* 4. One written DAMAGED (pos 2) + one written DOWN (pos 3): 3 good + 1 down == k -> UNAVAILABLE */
    m.fail[2] = CHUNK_ST_DAMAGED;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_UNAVAILABLE);
    CHECK(kc.read_calls[1] == 0);

    /* 5. Two written DAMAGED (pos 2, pos 3): 3 good + 0 down < k -> CORRUPT */
    m.fail[3] = CHUNK_ST_DAMAGED;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_CORRUPT);
    CHECK(kc.read_calls[1] == 0);

    /* 5b. Two written LOST (pos 2, pos 3) + 1 UNWRITTEN (pos 1): lost + unwritten = 3 > m=2 -> TSDB_ERR_IO */
    m.fail[2] = CHUNK_ST_LOST;
    m.fail[3] = CHUNK_ST_LOST;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_IO);
    CHECK(kc.read_calls[1] == 0);

    /* 5c. Boundary: 1 LOST (pos 2) + 1 UNWRITTEN (pos 1) = m=2 + 1 DOWN (pos 3) -> UNAVAILABLE, not TSDB_ERR_IO */
    m.fail[3] = CHUNK_ST_DOWN;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_UNAVAILABLE);
    CHECK(kc.read_calls[1] == 0);

    /* 5d. Boundary: 0 LOST + 3 UNWRITTEN (> m=2) -> CORRUPT, not TSDB_ERR_IO (lost > 0 guard) */
    m.fail[2] = CHUNK_ST_UNWRITTEN;
    m.fail[3] = CHUNK_ST_UNWRITTEN;
    CHECK(chunk_read_range(&src, &g, m.rec, 0, g.len, out, 0, &rep) == TSDB_ERR_CORRUPT);
    CHECK(kc.read_calls[1] == 0);

    /* 6. chunk_obj_open_pos on a real 6-store backend where pos 1 was never written */
    char dir[PATH_MAX + 32], sp[6][PATH_MAX + 64];
    const char *pp[6];
    fresh("known_erasure", dir, sizeof dir);
    for (int i = 0; i < 6; i++) {
        snprintf(sp[i], sizeof sp[i], "%s/st%d", dir, i);
        CHECK(chunk_store_init(sp[i], NULL, NULL) == 0);
        pp[i] = sp[i];
    }
    chunk_backend *be = NULL;
    CHECK(chunk_be_open(&be, pp, 6, NULL) == 0 && be);
    uint8_t vuuid[16] = {1}, oid[16] = {2};
    uint32_t wmask = 0x3fu & ~(1u << 1);
    uint64_t *sums = calloc(chunk_sums_total(&g), 8);
    CHECK(chunk_be_put_object(be, 1, vuuid, oid, &g, 1, obj, wmask, sums) == 0);
    chunk_obj *co = NULL;
    CHECK(chunk_obj_open_pos(be, 1, vuuid, oid, &g, sums, wmask, &co) == 0 && co);
    memset(out, 0, g.len);
    CHECK(chunk_obj_read(co, 0, g.len, out, 0, &rep) == 0);
    CHECK(memcmp(out, obj, g.len) == 0 && rep.st[1] == CHUNK_ST_UNWRITTEN);
    chunk_obj_close(co);
    chunk_be_close(be);
    free(sums);
    ms_free(&m);
    free(obj);
    free(out);
    printf("  known_erasures: unwritten position never requested; decodes from k written; UNAVAILABLE vs CORRUPT exact\n");
}

int main(int argc, char **argv)
{
    if (argc >= 5 && strcmp(argv[1], "--child") == 0) {
        if (chunk_mutant == 0 && getenv("TSDB_CHUNK_MUTANT"))
            set_mutant(getenv("TSDB_CHUNK_MUTANT"));
        return child_workload(argv[2], argv[3], atoi(argv[4]));
    }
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
    snprintf(tmpl, sizeof tmpl, "%s/tsdb-chunk-XXXXXX", base);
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
        setenv("TSDB_CHUNK_MUTANT", mutant, 1); /* the power-loss children are other processes */
    }
    printf("test_chunk%s%s\n", quick ? " (quick)" : "", mutant ? " (mutant)" : "");
    ERR = fdopen(dup(2), "w");
    setvbuf(ERR, NULL, _IONBF, 0);
    test_geometry();
    test_chunk_random_emfile();
    test_image();
    quiet(true);
    test_memory();
    test_files();
    test_derived();
    test_other_encoding();
    test_geometry_from_object();
    test_short_read();
    test_single_copy();
    quiet(false);
    test_args_and_writer();
    test_stores();
    test_fences();
    test_store_lock();
    test_unsure_epoch();
    test_readdir_faults();
    test_list_nested();
    test_file_reader();
    test_format_details();
    test_stale_writers();
    test_two_encodings();
    test_degraded_backend();
    test_loc_cache_bound();
    test_stream_put();
    test_p26_open_and_par_read();
    test_p37_ftr_and_plan_cache();
    quiet(true);
    test_known_erasures();
    quiet(false);
    test_threads();
    test_crashfs();
    if (failures) {
        fprintf(stderr, "test_chunk: %d check(s) failed (scratch %s)\n", failures, S);
        return 1;
    }
    sh("rm -rf '%s'", S);
    S[0] = '\0';
    printf("test_chunk: ok\n");
    return 0;
}
#endif
