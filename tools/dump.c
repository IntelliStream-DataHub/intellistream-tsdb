/* SPDX-License-Identifier: AGPL-3.0-only */
/* tsdb export and import: a database as one self-describing stream (docs/export-format.md has the layout).
 *
 * It exists so that data outlives the on-disk format: before 1.0 a 0.9.x release may change the format, and a
 * database is then carried over by exporting it with the old tsdb and importing it with the new one. It also
 * serves backups and moving a database to other disks or hosts. Both directions use the public API only
 * (include/tsdb.h), so any version's binary can write a stream and any later one can read it.
 *
 * Export reads each series with one tsdb_query_values call, so a series is exported from one snapshot even while
 * a writer (tsdbd) keeps writing, and it holds only one chunk of rows in memory, whatever the database size. What
 * goes out is what queries see: deletes and replaces are applied, rows past their retention are gone, the last
 * write of a key wins. Values travel bit for bit (NaN payloads, -0.0, the int64 extremes); nulls stay nulls;
 * state codes travel with their names, since codes are per volume and differ in the target.
 *
 * Import checks every record's checksum and every field before it writes anything of it, and refuses a stream of
 * a newer version or with a record it does not know (unless the record is marked optional). From a file it reads
 * the stream twice: once to verify all of it, the second time to write, so a damaged file writes nothing. From a
 * pipe it cannot look ahead; each batch is then written atomically, and when the stream turns out damaged the
 * series being imported is removed again if the import created it, and the error says what was written. */
#include "common.h"
#include "dump.h"
#include "tsdb.h"
#ifndef TSDB_FUZZ_H
#include "../client/tsdb_client.h"
#include "../client/tsdb_crypto.h"
#endif

#include <dirent.h>
#include <fcntl.h>
#include <fnmatch.h>
#include <ftw.h>
#include <limits.h>
#include <math.h>
#include <sys/stat.h>
#ifndef TSDB_FUZZ_H
#include <termios.h>
#endif
#include <unistd.h>
#include <zstd.h>

#include "../src/compat.h" /* tsdb_fsync (macOS: with the drive cache flush) */
#include "../src/summary.h"
#include "../src/lossy.h"

#ifdef __APPLE__
/* No syncfs, and sync() only starts the writeback without waiting for it, so a fresh import cannot be written with
 * fsync = 0 and made durable at the end: on macOS it keeps every sync (see dump_import_main), and sync_all is left
 * with the directories, which this syncs (the fsync that follows is the same call again). */
#define syncfs(fd) tsdb_fsync(fd)
#endif
#if defined(__SSE4_2__)
#include <nmmintrin.h>
#endif

#ifndef TSDB_BUILD_VERSION
#define TSDB_BUILD_VERSION "dev"
#endif
#ifndef TSDB_FORMAT_VERSION
#define TSDB_FORMAT_VERSION 0
#endif

#define DUMP_MAGIC "TSDBDUMP"
#define DUMP_VERSION 1            /* the newest stream version this tsdb writes and reads */
#define DUMP_HDR_MAX 65536        /* header payload bytes a reader accepts */
#define DUMP_PAYLOAD_MAX (64u << 20) /* record payload bytes a reader accepts */
#define DUMP_CHUNK_MAX (1u << 20) /* rows per chunk a reader accepts */
#define DUMP_CHUNK_ROWS 65536     /* rows per chunk this exporter writes */
#define DUMP_NAME_MAX 65536       /* bytes of a series, path or state name */
#define DUMP_STATES_SPLIT (1u << 20) /* this exporter starts a new STATES record beyond this many bytes */

enum { REC_SERIES = 1, REC_STATES = 2, REC_CHUNK = 3, REC_END = 4, REC_TRAILER = 5, REC_LOSSY = 6, REC_SUMMARY = 7 };
#define REC_LOSSY_F_MAXGAP 1u
#define REC_SUMMARY_SUB_POLICY 0u
#define REC_SUMMARY_SUB_GRANULES 1u
#define REC_SUMMARY_VER 1u
#define REC_SUMMARY_POL_BYTES 28u
#define REC_SUMMARY_GRAN_HDR 8u
#define REC_SUMMARY_GRAN_BYTES 168u
#define DUMP_SUMMARY_BATCH_MAX 4096u
enum { REC_F_OPTIONAL = 1 };
enum { CHUNK_F_NULLS = 1 };
enum { COMP_NONE = 0, COMP_ZSTD = 1 };

static const char *const type_name[] = {"float32", "float64", "int64", "bool", "state", "counter"};
static const unsigned dump_type_width[] = {4, 8, 8, 1, 4, 8};

#ifdef TSDB_TEST_HOOKS
void (*dump_test_after_lossy_rec)(tsdb *db, tsdb_sid id);
static bool dump_lossy_mutant(const char *name)
{
    const char *m = getenv("TSDB_LOSSY_MUTANT");
    return m && strcmp(m, name) == 0;
}
#else
static inline bool dump_lossy_mutant(const char *name)
{
    (void)name;
    return false;
}
#endif

static bool dump_mode_is_filter(tsdb_lossy_mode m)
{
    return m == TSDB_LOSSY_DEADBAND || m == TSDB_LOSSY_SWINGDOOR;
}

static bool dump_lossy_entry_valid(tsdb_type type, const tsdb_lossy *c)
{
    if (!c || c->from_ts == INT64_MAX)
        return false;
    uint64_t bb = 0;
    memcpy(&bb, &c->band, 8);
    if (c->mode == TSDB_LOSSY_NONE)
        return c->exp == 0 && bb == 0 && c->max_gap_ms == 0;
    if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64)
        return false;
    if (dump_mode_is_filter(c->mode)) {
        if (c->exp != 0 || c->max_gap_ms < 0 || !isfinite(c->band) || !(c->band >= 0.0))
            return false;
        if (c->band == 0.0 && bb != 0)
            return false;
        return true;
    }
    if (c->max_gap_ms != 0)
        return false;
    switch (c->mode) {
    case TSDB_LOSSY_STEP10:
        if (bb != 0)
            return false;
        return type == TSDB_FLOAT32 ? (c->exp >= -6 && c->exp <= 10) : (c->exp >= -6 && c->exp <= 15);
    case TSDB_LOSSY_STEP2:
        if (bb != 0)
            return false;
        return type == TSDB_FLOAT32 ? (c->exp >= -10 && c->exp <= 24) : (c->exp >= -10 && c->exp <= 30);
    case TSDB_LOSSY_MANTISSA:
        if (bb != 0)
            return false;
        return type == TSDB_FLOAT32 ? (c->exp >= 1 && c->exp <= 22) : (c->exp >= 1 && c->exp <= 51);
    case TSDB_LOSSY_BOUND: {
        if (c->exp != 0 || !isfinite(c->band) || !(c->band > 0.0))
            return false;
        double min_e = type == TSDB_FLOAT32 ? 1e-30 : 1e-290;
        double max_e = type == TSDB_FLOAT32 ? 1e35 : 1e300;
        return c->band >= min_e && c->band <= max_e;
    }
    default:
        return false;
    }
}

static bool dump_lossy_equal(const tsdb_lossy *a, const tsdb_lossy *b)
{
    if (a->mode != b->mode || a->exp != b->exp || a->from_ts != b->from_ts || a->max_gap_ms != b->max_gap_ms)
        return false;
    uint64_t ba = 0, bb = 0;
    memcpy(&ba, &a->band, 8);
    memcpy(&bb, &b->band, 8);
    return ba == bb;
}

static double dump_lossy_abs_err(const tsdb_lossy *c)
{
    if (!c)
        return 0.0;
    if (c->mode == TSDB_LOSSY_STEP10)
        return 0.5 * pow(10.0, -(double)c->exp);
    if (c->mode == TSDB_LOSSY_STEP2)
        return 0.5 * ldexp(1.0, -c->exp);
    if (c->mode == TSDB_LOSSY_BOUND || dump_mode_is_filter(c->mode))
        return c->band;
    return 0.0;
}

/* Returns true iff target entry `tc` covers stream entry `sc` (target's documented bound >= stream's error). */
static bool dump_lossy_covers(const tsdb_lossy *sc, const tsdb_lossy *tc)
{
    if (!sc || sc->mode == TSDB_LOSSY_NONE)
        return true;
    if (!tc || tc->mode == TSDB_LOSSY_NONE)
        return false;
    bool s_flt = dump_mode_is_filter(sc->mode);
    bool t_flt = dump_mode_is_filter(tc->mode);
    if (s_flt || t_flt) {
        if (sc->mode != tc->mode || tc->band < sc->band)
            return false;
        return tc->max_gap_ms == 0 || (sc->max_gap_ms > 0 && tc->max_gap_ms >= sc->max_gap_ms);
    }
    bool s_rel = sc->mode == TSDB_LOSSY_MANTISSA;
    bool t_rel = tc->mode == TSDB_LOSSY_MANTISSA;
    if (s_rel != t_rel)
        return false;
    if (s_rel)
        return tc->exp <= sc->exp;
    if (sc->mode == tc->mode) {
        if (sc->mode == TSDB_LOSSY_BOUND)
            return tc->band >= sc->band;
        return tc->exp <= sc->exp; /* STEP10 / STEP2: smaller exp => larger step => coarser bound */
    }
    return dump_lossy_abs_err(tc) >= dump_lossy_abs_err(sc);
}

static const char *dump_lossy_fmt(const tsdb_lossy *c, char *buf, size_t len)
{
    if (!c || c->mode == TSDB_LOSSY_NONE)
        snprintf(buf, len, "none");
    else if (c->mode == TSDB_LOSSY_STEP10)
        snprintf(buf, len, "step10:%d", c->exp);
    else if (c->mode == TSDB_LOSSY_STEP2)
        snprintf(buf, len, "step2:%d", c->exp);
    else if (c->mode == TSDB_LOSSY_MANTISSA)
        snprintf(buf, len, "mantissa:%d", c->exp);
    else if (c->mode == TSDB_LOSSY_BOUND)
        snprintf(buf, len, "bound:%.17g", c->band);
    else if (c->mode == TSDB_LOSSY_DEADBAND)
        snprintf(buf, len, c->max_gap_ms ? "deadband:%.17g:%" PRId64 "ms" : "deadband:%.17g", c->band, c->max_gap_ms);
    else if (c->mode == TSDB_LOSSY_SWINGDOOR)
        snprintf(buf, len, c->max_gap_ms ? "swingdoor:%.17g:%" PRId64 "ms" : "swingdoor:%.17g", c->band, c->max_gap_ms);
    else
        snprintf(buf, len, "mode=%d", (int)c->mode);
    return buf;
}

static tsdb_lossy dump_lossy_at(const tsdb_lossy *h, size_t n, int64_t ts)
{
    tsdb_lossy none = {TSDB_LOSSY_NONE, 0, 0.0, INT64_MIN, 0};
    size_t i = 0;
    while (i < n && h[i].from_ts <= ts)
        i++;
    return i > 0 ? h[i - 1] : none;
}

/* X5: checks that `th[0..tn)` covers `sh[0..sn)` over every timestamp in `[lo, hi)`.
 * On mismatch, fills `bad_lo`, `bad_hi`, `bad_sc`, `bad_tc` with the first uncovered sub-interval and returns false. */
static bool dump_lossy_history_covers(const tsdb_lossy *sh, size_t sn, const tsdb_lossy *th, size_t tn, int64_t lo,
                                      int64_t hi, int64_t *bad_lo, int64_t *bad_hi, tsdb_lossy *bad_sc,
                                      tsdb_lossy *bad_tc)
{
    if (lo >= hi)
        return true;
    int64_t cur = lo;
    while (cur < hi) {
        int64_t next = hi;
        for (size_t i = 0; i < sn; i++)
            if (sh[i].from_ts > cur && sh[i].from_ts < next)
                next = sh[i].from_ts;
        for (size_t i = 0; i < tn; i++)
            if (th[i].from_ts > cur && th[i].from_ts < next)
                next = th[i].from_ts;
        tsdb_lossy sc = dump_lossy_at(sh, sn, cur);
        tsdb_lossy tc = dump_lossy_at(th, tn, cur);
        if (!dump_lossy_covers(&sc, &tc)) {
            if (bad_lo)
                *bad_lo = cur;
            if (bad_hi)
                *bad_hi = next;
            if (bad_sc)
                *bad_sc = sc;
            if (bad_tc)
                *bad_tc = tc;
            return false;
        }
        cur = next;
    }
    return true;
}

/* ------------------------------------------------------------------ CRC-32C (Castagnoli), as in iSCSI and ext4 */

static uint32_t crc_tab[8][256];

static void crc_init(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++)
            c = c & 1 ? (c >> 1) ^ 0x82f63b78u : c >> 1;
        crc_tab[0][i] = c;
    }
    for (int t = 1; t < 8; t++)
        for (int i = 0; i < 256; i++)
            crc_tab[t][i] = (crc_tab[t - 1][i] >> 8) ^ crc_tab[0][crc_tab[t - 1][i] & 0xff];
}

static uint32_t crc32c(uint32_t crc, const void *data, size_t n)
{
    const uint8_t *p = data;
    crc = ~crc;
#if defined(__SSE4_2__) && defined(__x86_64__)
    for (; n >= 8; p += 8, n -= 8) {
        uint64_t w;
        memcpy(&w, p, 8);
        crc = (uint32_t)_mm_crc32_u64(crc, w);
    }
    for (; n; p++, n--)
        crc = _mm_crc32_u8(crc, *p);
#else
    for (; n >= 8; p += 8, n -= 8) {
        uint32_t lo = crc ^ ((uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24);
        crc = crc_tab[7][lo & 0xff] ^ crc_tab[6][(lo >> 8) & 0xff] ^ crc_tab[5][(lo >> 16) & 0xff] ^
              crc_tab[4][lo >> 24] ^ crc_tab[3][p[4]] ^ crc_tab[2][p[5]] ^ crc_tab[1][p[6]] ^ crc_tab[0][p[7]];
    }
    for (; n; p++, n--)
        crc = (crc >> 8) ^ crc_tab[0][(crc ^ *p) & 0xff];
#endif
    return ~crc;
}

/* ------------------------------------------------------------------ little-endian bytes */

typedef struct buf {
    uint8_t *p;
    size_t n, cap;
} buf;

static void buf_need(buf *b, size_t more)
{
    if (b->n + more <= b->cap)
        return;
    size_t cap = b->cap ? b->cap : 4096;
    while (cap < b->n + more)
        cap *= 2;
    uint8_t *p = realloc(b->p, cap);
    if (!p) {
        fprintf(stderr, "tsdb: out of memory\n");
        exit(1);
    }
    b->p = p;
    b->cap = cap;
}

static void put_bytes(buf *b, const void *p, size_t n)
{
    buf_need(b, n);
    memcpy(b->p + b->n, p, n);
    b->n += n;
}

static void put_u8(buf *b, uint8_t v) { put_bytes(b, &v, 1); }

static void put_u16(buf *b, uint16_t v)
{
    uint8_t x[2] = {(uint8_t)v, (uint8_t)(v >> 8)};
    put_bytes(b, x, 2);
}

static void put_u32(buf *b, uint32_t v)
{
    uint8_t x[4];
    for (int i = 0; i < 4; i++)
        x[i] = (uint8_t)(v >> (8 * i));
    put_bytes(b, x, 4);
}

static void put_u64(buf *b, uint64_t v)
{
    uint8_t x[8];
    for (int i = 0; i < 8; i++)
        x[i] = (uint8_t)(v >> (8 * i));
    put_bytes(b, x, 8);
}

static void put_str32(buf *b, const char *s)
{
    size_t n = strlen(s);
    put_u32(b, (uint32_t)n);
    put_bytes(b, s, n);
}

static void put_varint(buf *b, uint64_t v)
{
    buf_need(b, 10);
    while (v >= 0x80) {
        b->p[b->n++] = (uint8_t)(v | 0x80);
        v >>= 7;
    }
    b->p[b->n++] = (uint8_t)v;
}

static uint32_t get_u32(const uint8_t *p) { return p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24; }

static uint64_t get_u64(const uint8_t *p) { return get_u32(p) | (uint64_t)get_u32(p + 4) << 32; }

/* A bounds-checked reader of one payload. */
typedef struct cur {
    const uint8_t *p, *end;
    bool bad;
} cur;

static const uint8_t *take(cur *c, size_t n)
{
    if (c->bad || (size_t)(c->end - c->p) < n) {
        c->bad = true;
        return NULL;
    }
    const uint8_t *p = c->p;
    c->p += n;
    return p;
}

static uint8_t take_u8(cur *c)
{
    const uint8_t *p = take(c, 1);
    return p ? *p : 0;
}

static uint16_t take_u16(cur *c)
{
    const uint8_t *p = take(c, 2);
    return p ? (uint16_t)(p[0] | p[1] << 8) : 0;
}

static uint32_t take_u32(cur *c)
{
    const uint8_t *p = take(c, 4);
    return p ? get_u32(p) : 0;
}

static uint64_t take_u64(cur *c)
{
    const uint8_t *p = take(c, 8);
    return p ? get_u64(p) : 0;
}

/* A string of n bytes (no NUL inside), copied with a terminating NUL into *out (malloc'd). */
static bool take_str(cur *c, size_t n, char **out)
{
    const uint8_t *p = n > DUMP_NAME_MAX ? (c->bad = true, NULL) : take(c, n);
    if (!p || memchr(p, 0, n))
        return c->bad = true, false;
    char *s = malloc(n + 1);
    if (!s)
        return c->bad = true, false;
    memcpy(s, p, n);
    s[n] = 0;
    free(*out);
    *out = s;
    return true;
}

static bool take_varint(cur *c, uint64_t *v)
{
    uint64_t x = 0;
    for (int shift = 0; shift < 64; shift += 7) {
        if (c->p >= c->end)
            return c->bad = true, false;
        uint8_t b = *c->p++;
        if (shift == 63 && b > 1)
            return c->bad = true, false; /* more than 64 bits */
        x |= (uint64_t)(b & 0x7f) << shift;
        if (!(b & 0x80)) {
            *v = x;
            return true;
        }
    }
    return c->bad = true, false;
}

/* Names in messages: escaped like the CLI prints them, so a control byte cannot forge a line. */
static const char *esc(const char *s, char *out, size_t len)
{
    if (!len)
        return out;
    size_t o = 0;
    for (const unsigned char *p = (const unsigned char *)s; *p && o + 5 < len; p++) {
        if (*p < 0x20 || *p == 0x7f || *p == '\\') {
            int r = snprintf(out + o, len - o, *p == '\\' ? "\\\\" : "\\x%02x", *p);
            if (r > 0)
                o += (size_t)r < len - o ? (size_t)r : len - o - 1;
        } else {
            out[o++] = (char)*p;
        }
    }
    out[o] = 0;
    return out;
}

/* ------------------------------------------------------------------ export */

typedef struct exporter {
    tsdb *db;
    FILE *out;
    const char *out_name;
    ZSTD_CCtx *zc;
    int level;
    uint32_t seq;      /* records written */
    buf rec, raw;      /* a record payload, a chunk before compression */
    /* the chunk being filled */
    tsdb_sid series;
    tsdb_type type;
    uint32_t sflags;
    size_t n;
    int64_t *ts;
    uint8_t *val; /* n * width bytes */
    uint8_t *valid;
    bool nulls;
    /* the state codes named so far in this series' stream */
    uint8_t *named;
    size_t named_cap; /* bits */
    uint64_t s_rows, s_nulls, t_rows, t_series, bytes;
    uint32_t s_chunks;
    bool failed;
    /* what ex_series needs, called by tsdb_series_foreach */
    char **pat;
    int npat;
    const char *root;
    const char *vol_override;
    int64_t from, to;
    int rc;
} exporter;

struct dump_writer {
    exporter x;
    char *out_path;
    char *tmp;
    char *obuf;
};

static void ex_write(exporter *x, const void *p, size_t n)
{
    if (!x->failed && fwrite(p, 1, n, x->out) != n) {
        fprintf(stderr, "tsdb: export: writing %s: %s\n", x->out_name, strerror(errno));
        x->failed = true;
    }
    x->bytes += n;
}

static void ex_record_flags(exporter *x, uint8_t kind, uint8_t flags, const buf *payload)
{
    if (payload->n > DUMP_PAYLOAD_MAX) { /* a reader refuses it: a bug here, never a stream that cannot be read */
        fprintf(stderr, "tsdb: export: record of %zu bytes exceeds the format's limit\n", payload->n);
        abort();
    }
    uint8_t h[16] = {kind, flags, 0, 0};
    for (int i = 0; i < 4; i++) {
        h[4 + i] = (uint8_t)(payload->n >> (8 * i));
        h[8 + i] = (uint8_t)(x->seq >> (8 * i));
    }
    uint32_t crc = crc32c(crc32c(0, h, 12), payload->p, payload->n);
    for (int i = 0; i < 4; i++)
        h[12 + i] = (uint8_t)(crc >> (8 * i));
    ex_write(x, h, 16);
    ex_write(x, payload->p, payload->n);
    x->seq++;
}

static void ex_record(exporter *x, uint8_t kind, const buf *payload) { ex_record_flags(x, kind, 0, payload); }

static void ex_states_flush(exporter *x, uint32_t count)
{
    if (!count)
        return;
    for (int i = 0; i < 4; i++)
        x->rec.p[i] = (uint8_t)(count >> (8 * i));
    ex_record(x, REC_STATES, &x->rec);
}

/* Names every state code of the chunk the stream has not named yet in this series, in STATES records before the
 * chunk: as many as it takes to keep each under DUMP_STATES_SPLIT bytes (names may be up to 32 KiB, so the names of
 * one chunk could exceed the record limit). */
static int ex_states(exporter *x)
{
    x->rec.n = 0;
    uint32_t count = 0;
    put_u32(&x->rec, 0);
    const uint8_t *v = x->val;
    for (size_t i = 0; i < x->n; i++) {
        if (x->nulls && !(x->valid[i >> 3] >> (i & 7) & 1))
            continue;
        uint32_t code;
        memcpy(&code, v + 4 * i, 4);
        if (code < x->named_cap && x->named[code >> 3] >> (code & 7) & 1)
            continue;
        const char *name = tsdb_state_name(x->db, x->series, code);
        if (!name) {
            fprintf(stderr, "tsdb: export: series %" PRIu64 ": state code %u has no name\n", x->series, code);
            return TSDB_ERR_CORRUPT;
        }
        if (strlen(name) > DUMP_NAME_MAX) {
            fprintf(stderr, "tsdb: export: series %" PRIu64 ": state code %u has a name longer than the format allows\n",
                    x->series, code);
            return TSDB_ERR_INVALID;
        }
        if (code >= x->named_cap) {
            size_t cap = x->named_cap ? x->named_cap : 1024;
            while (cap <= code)
                cap *= 2;
            uint8_t *p = realloc(x->named, cap / 8);
            if (!p)
                return TSDB_ERR_NOMEM;
            memset(p + x->named_cap / 8, 0, (cap - x->named_cap) / 8);
            x->named = p;
            x->named_cap = cap;
        }
        if (count && x->rec.n + 8 + strlen(name) > DUMP_STATES_SPLIT) {
            ex_states_flush(x, count);
            x->rec.n = 0;
            count = 0;
            put_u32(&x->rec, 0);
        }
        x->named[code >> 3] |= (uint8_t)(1u << (code & 7));
        put_u32(&x->rec, code);
        put_str32(&x->rec, name);
        count++;
    }
    ex_states_flush(x, count);
    return 0;
}

static int ex_chunk(exporter *x)
{
    if (!x->n)
        return 0;
    int rc;
    if (x->type == TSDB_STATE && (rc = ex_states(x)) != 0)
        return rc;
    /* raw: flags, timestamps (first zigzag, then deltas, varints), values in byte planes, validity bitmap */
    buf *r = &x->raw;
    r->n = 0;
    put_u8(r, x->nulls ? CHUNK_F_NULLS : 0);
    put_varint(r, ((uint64_t)x->ts[0] << 1) ^ (uint64_t)(x->ts[0] >> 63));
    for (size_t i = 1; i < x->n; i++)
        put_varint(r, (uint64_t)x->ts[i] - (uint64_t)x->ts[i - 1]);
    unsigned w = dump_type_width[x->type];
    buf_need(r, x->n * w);
    for (unsigned k = 0; k < w; k++) {
        uint8_t *plane = r->p + r->n + k * x->n;
        for (size_t i = 0; i < x->n; i++)
            plane[i] = x->val[i * w + k];
    }
    r->n += x->n * w;
    if (x->nulls)
        put_bytes(r, x->valid, (x->n + 7) / 8);

    buf *p = &x->rec;
    p->n = 0;
    put_u32(p, (uint32_t)x->n);
    put_u32(p, (uint32_t)r->n);
    if (x->level > 0) {
        size_t bound = ZSTD_compressBound(r->n);
        put_u8(p, COMP_ZSTD);
        buf_need(p, bound);
        size_t z = ZSTD_compressCCtx(x->zc, p->p + p->n, bound, r->p, r->n, x->level);
        if (ZSTD_isError(z)) {
            fprintf(stderr, "tsdb: export: zstd: %s\n", ZSTD_getErrorName(z));
            return TSDB_ERR_IO;
        }
        p->n += z;
    } else {
        put_u8(p, COMP_NONE);
        put_bytes(p, r->p, r->n);
    }
    ex_record(x, REC_CHUNK, p);
    x->s_chunks++;
    x->n = 0;
    x->nulls = false;
    return x->failed ? TSDB_ERR_IO : 0;
}

static int ex_rows(void *arg, const int64_t *ts, const tsdb_values *v, size_t n)
{
    exporter *x = arg;
    unsigned w = dump_type_width[x->type];
    for (size_t i = 0; i < n;) {
        size_t k = n - i < DUMP_CHUNK_ROWS - x->n ? n - i : DUMP_CHUNK_ROWS - x->n;
        memcpy(x->ts + x->n, ts + i, k * 8);
        memcpy(x->val + x->n * w, (const uint8_t *)v->values + i * w, k * w);
        for (size_t j = 0; j < k; j++) {
            size_t d = x->n + j;
            bool ok = !v->valid || (v->valid[(i + j) >> 3] >> ((i + j) & 7) & 1);
            if (d % 8 == 0)
                x->valid[d >> 3] = 0;
            x->valid[d >> 3] |= (uint8_t)(ok << (d & 7));
            if (!ok) {
                memset(x->val + d * w, 0, w); /* a null's value is unspecified: zero it, the same every time */
                x->nulls = true;
                x->s_nulls++;
            }
        }
        x->n += k;
        x->s_rows += k;
        i += k;
        if (x->n == DUMP_CHUNK_ROWS) {
            int rc = ex_chunk(x);
            if (rc)
                return rc;
        }
    }
    return 0;
}

static bool matches(const char *name, char **pat, int npat)
{
    if (npat == 0)
        return true;
    for (int i = 0; i < npat; i++)
        if (fnmatch(pat[i], name, 0) == 0)
            return true;
    return false;
}

static void export_usage(void)
{
    fprintf(stderr, "usage: tsdb <dir> export [-o FILE] [--series PATTERN]... [--from TIME] [--to TIME] "
                    "[--zstd-level N] [--force]\n");
    exit(2);
}

/* One series of the export: its record, then its rows in chunks, then its end record. Returns non-zero to stop
 * tsdb_series_foreach, with the error in x->rc (0 when the export stopped for x->failed). */
static int ex_raw_slots(void *arg, const int64_t *ts, const void *v, size_t n)
{
    exporter *x = arg;
    unsigned w = dump_type_width[x->type];
    const uint8_t *src = v;
    for (size_t i = 0; i < n;) {
        size_t k = n - i < DUMP_CHUNK_ROWS - x->n ? n - i : DUMP_CHUNK_ROWS - x->n;
        memcpy(x->ts + x->n, ts + i, k * 8);
        memcpy(x->val + x->n * w, src + i * w, k * w);
        for (size_t j = 0; j < k; j++) {
            size_t d = x->n + j;
            bool ok = true;
            if (x->type == TSDB_FLOAT32) {
                uint32_t u;
                memcpy(&u, src + (i + j) * w, 4);
                ok = u != TSDB_NULL_F32_BITS;
            } else if (x->type == TSDB_FLOAT64) {
                uint64_t u;
                memcpy(&u, src + (i + j) * w, 8);
                ok = u != TSDB_NULL_F64_BITS;
            } else if (x->type == TSDB_INT64 || x->type == TSDB_COUNTER) {
                uint64_t u;
                memcpy(&u, src + (i + j) * w, 8);
                ok = u != (uint64_t)INT64_MIN;
            }
            if (d % 8 == 0)
                x->valid[d >> 3] = 0;
            x->valid[d >> 3] |= (uint8_t)(ok << (d & 7));
            if (!ok) {
                memset(x->val + d * w, 0, w);
                x->nulls = true;
                x->s_nulls++;
            }
        }
        x->n += k;
        x->s_rows += k;
        i += k;
        if (x->n == DUMP_CHUNK_ROWS) {
            int rc = ex_chunk(x);
            if (rc)
                return rc;
        }
    }
    return 0;
}

static void put_sum_granule(buf *p, int type, const granule *g)
{
    bool is_flt = (type == TSDB_FLOAT32 || type == TSDB_FLOAT64);
    uint64_t mn = 0, mx = 0, slo = 0, m2 = 0;
    int64_t shi = 0;
    uint64_t sq1 = 0, sq2 = 0;
    if (is_flt) {
        memcpy(&mn, &g->fmin, 8);
        memcpy(&mx, &g->fmax, 8);
        memcpy(&slo, &g->fsum, 8);
        memcpy(&m2, &g->fm2, 8);
    } else {
        mn = (uint64_t)g->imin;
        mx = (uint64_t)g->imax;
        slo = g->isum_lo;
        shi = g->isum_hi;
        m2 = g->isq0;
        sq1 = g->isq1;
        sq2 = g->isq2;
    }
    uint64_t twf = 0, twl = 0, tws = 0, twln = 0;
    memcpy(&twf, &g->tw_first, 8);
    memcpy(&twl, &g->tw_last, 8);
    memcpy(&tws, &g->tw_step, 8);
    memcpy(&twln, &g->tw_lin, 8);
    put_u64(p, (uint64_t)g->ts_min);
    put_u64(p, (uint64_t)g->ts_max);
    put_u32(p, g->count);
    put_u32(p, g->nulls);
    put_u64(p, mn);
    put_u64(p, mx);
    put_u64(p, slo);
    put_u64(p, (uint64_t)shi);
    put_u64(p, m2);
    put_u64(p, sq1);
    put_u64(p, sq2);
    put_u64(p, twf);
    put_u64(p, twl);
    put_u64(p, tws);
    put_u64(p, twln);
    put_u64(p, g->tw_step_ms);
    put_u64(p, g->tw_lin_ms);
    put_u32(p, g->tw_gap);
    put_u32(p, g->tw_flags);
    put_u64(p, g->sum_first_bits);
    put_u64(p, g->sum_last_bits);
    put_u64(p, g->sum_lnn_delta);
    put_u64(p, g->sum_lnn_bits);
}

static int ex_summary_emit(void *arg, const tsdb_summary_policy *pol, int64_t locked_iv, const summary_list *sums)
{
    exporter *x = arg;
    buf *p = &x->rec;
    /* Non-optional REC_SUMMARY (flags == 0): older readers must refuse instead of silently dropping summaries. */
    if (pol->summarize_after_ms > 0 || pol->interval_ms > 0 || locked_iv > 0) {
        p->n = 0;
        put_u8(p, REC_SUMMARY_SUB_POLICY);
        put_u8(p, REC_SUMMARY_VER);
        put_u16(p, 0);
        put_u64(p, (uint64_t)pol->summarize_after_ms);
        put_u64(p, (uint64_t)pol->interval_ms);
        put_u64(p, (uint64_t)(locked_iv > 0 ? locked_iv : pol->interval_ms));
        ex_record(x, REC_SUMMARY, p);
        if (x->failed)
            return TSDB_ERR_IO;
    }
    for (size_t off = 0; sums && off < sums->n; off += DUMP_SUMMARY_BATCH_MAX) {
        size_t cnt = sums->n - off > DUMP_SUMMARY_BATCH_MAX ? DUMP_SUMMARY_BATCH_MAX : sums->n - off;
        p->n = 0;
        put_u8(p, REC_SUMMARY_SUB_GRANULES);
        put_u8(p, REC_SUMMARY_VER);
        put_u16(p, 0);
        put_u32(p, (uint32_t)cnt);
        for (size_t i = 0; i < cnt; i++)
            put_sum_granule(p, x->type, &sums->e[off + i].g);
        ex_record(x, REC_SUMMARY, p);
        if (x->failed)
            return TSDB_ERR_IO;
    }
    return 0;
}

static int ex_series(void *ctx, tsdb_sid id)
{
    exporter *x = ctx;
    tsdb *db = x->db;
    if (x->failed)
        return 1;
    int rc = 0;
    const char *name = tsdb_series_name(db, id), *path = tsdb_series_path(db, id);
    if (!name || !matches(name, x->pat, x->npat))
        return 0;
    const char *vpath = x->vol_override ? x->vol_override : (path && x->root && strcmp(path, x->root) != 0 ? path : "");
    if (strlen(name) > DUMP_NAME_MAX || strlen(vpath) > DUMP_NAME_MAX) {
        fprintf(stderr, "tsdb: export: series %" PRIu64 ": its name or volume path is longer than the format allows\n",
                id);
        return x->rc = TSDB_ERR_INVALID;
    }
    int64_t keep = 0;
    uint32_t sflags = 0;
    if ((rc = tsdb_series_type(db, id, &x->type)) != 0 || (rc = tsdb_series_flags(db, id, &sflags)) != 0 ||
        (rc = tsdb_get_retention(db, id, &keep)) != 0)
        return x->rc = rc;
    buf *p = &x->rec;
    p->n = 0;
    put_str32(p, name);
    put_str32(p, vpath); /* "": the database directory */
    put_u8(p, (uint8_t)x->type);
    put_u64(p, (uint64_t)keep);
    put_u8(p, (uint8_t)sflags);
    ex_record(x, REC_SERIES, p);
    /* Optional REC_LOSSY right after REC_SERIES (before STATES, SUMMARY and CHUNK), stream version stays 1. */
    tsdb_lossy hist[TSDB_LOSSY_HISTORY_MAX];
    size_t nhist = 0;
    if (x->type == TSDB_FLOAT32 || x->type == TSDB_FLOAT64) {
        if ((rc = tsdb_series_lossy_history(db, id, hist, TSDB_LOSSY_HISTORY_MAX, &nhist)) != 0)
            return x->rc = rc;
        if (nhist > TSDB_LOSSY_HISTORY_MAX)
            return x->rc = TSDB_ERR_CORRUPT;
        if (nhist > 0) {
            bool has_flt = false;
            for (size_t i = 0; i < nhist; i++)
                if (dump_mode_is_filter(hist[i].mode))
                    has_flt = true;
            p->n = 0;
            put_u16(p, (uint16_t)nhist);
            put_u16(p, has_flt ? REC_LOSSY_F_MAXGAP : 0);
            for (size_t i = 0; i < nhist; i++) {
                uint64_t bb = 0;
                memcpy(&bb, &hist[i].band, 8);
                put_u64(p, (uint64_t)hist[i].from_ts);
                put_u8(p, (uint8_t)hist[i].mode);
                put_u8(p, (uint8_t)(int8_t)hist[i].exp);
                put_u16(p, 0);
                put_u32(p, 0);
                put_u64(p, bb);
                if (has_flt)
                    put_u64(p, (uint64_t)hist[i].max_gap_ms);
            }
            ex_record_flags(x, REC_LOSSY, REC_F_OPTIONAL, p);
        }
#ifdef TSDB_TEST_HOOKS
        if (dump_test_after_lossy_rec)
            dump_test_after_lossy_rec(db, id);
#endif
    }
    x->series = id;
    x->n = 0;
    x->nulls = false;
    x->s_rows = x->s_nulls = 0;
    x->s_chunks = 0;
    if (x->named)
        memset(x->named, 0, x->named_cap / 8);
    bool has_sum = false;
    rc = summary_db_export(db, id, x->from, x->to, &has_sum, ex_summary_emit, ex_raw_slots, x);
    if (!rc && !has_sum)
        rc = tsdb_query_values(db, id, x->from, x->to, NULL, ex_rows, x);
    if (!rc)
        rc = ex_chunk(x);
    if (rc)
        return x->rc = rc;
    /* Re-read lossy history after reading the series' rows: fail if it grew mid-export (mutant exporthistonce). */
    if ((x->type == TSDB_FLOAT32 || x->type == TSDB_FLOAT64) && !dump_lossy_mutant("exporthistonce")) {
        tsdb_lossy hist2[TSDB_LOSSY_HISTORY_MAX];
        size_t nhist2 = 0;
        if ((rc = tsdb_series_lossy_history(db, id, hist2, TSDB_LOSSY_HISTORY_MAX, &nhist2)) != 0)
            return x->rc = rc;
        bool changed = nhist2 != nhist;
        for (size_t i = 0; !changed && i < nhist; i++)
            changed = !dump_lossy_equal(&hist[i], &hist2[i]);
        if (changed) {
            char e[256];
            fprintf(stderr, "tsdb: export: series %s: lossy history changed during export (was %zu, now %zu)\n",
                    esc(name, e, sizeof e), nhist, nhist2);
            return x->rc = TSDB_ERR_UNAVAILABLE;
        }
    }
    p->n = 0;
    put_u64(p, x->s_rows);
    put_u64(p, x->s_nulls);
    put_u32(p, x->s_chunks);
    ex_record(x, REC_END, p);
    x->t_rows += x->s_rows;
    x->t_series++;
    return x->failed;
}

int dump_writer_open(const char *out_name, bool force, int zstd_level, uint32_t src_format, int64_t from, int64_t to,
                     dump_writer **out)
{
    *out = NULL;
    if (from >= to) {
        fprintf(stderr, "tsdb: export: --from must be before --to\n");
        return 2;
    }
    if (zstd_level < 0 || zstd_level > ZSTD_maxCLevel()) {
        fprintf(stderr, "tsdb: export: invalid --zstd-level %d\n", zstd_level);
        return 2;
    }
    crc_init();

    /* to a file: written as FILE.partial and renamed once complete and synced, so FILE is always whole */
    char *tmp = NULL;
    char *out_path = NULL;
    FILE *fp = stdout;
    const char *disp_name = "standard output";
    if (out_name && strcmp(out_name, "-") != 0) {
        /* an existing FILE.partial may be another export writing it now: not truncated without --force. With --force,
         * unlink first and create exclusively with O_NOFOLLOW so a symlink at FILE.partial is never followed. */
        int fd = -1;
        out_path = strdup(out_name);
        if (!out_path || asprintf(&tmp, "%s.partial", out_name) < 0 ||
            (force && unlink(tmp) != 0 && errno != ENOENT) ||
            (fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0644)) < 0 ||
            !(fp = fdopen(fd, "wb"))) {
            if (errno == EEXIST)
                fprintf(stderr, "tsdb: export: %s exists: another export may be writing it, or one was "
                                "interrupted; remove it or pass --force\n", tmp);
            else
                fprintf(stderr, "tsdb: export: %s: %s\n", tmp ? tmp : out_name, strerror(errno));
            if (fd >= 0)
                close(fd);
            free(tmp);
            free(out_path);
            return 1;
        }
        disp_name = out_path;
    } else {
        if (isatty(STDOUT_FILENO)) {
            fprintf(stderr, "tsdb: export: not writing a binary stream to a terminal; use -o FILE or a pipe\n");
            return 2;
        }
    }

    dump_writer *w = calloc(1, sizeof *w);
    if (!w) {
        fprintf(stderr, "tsdb: out of memory\n");
        if (tmp) {
            fclose(fp);
            unlink(tmp);
        }
        free(tmp);
        free(out_path);
        return 1;
    }
    w->out_path = out_path;
    w->tmp = tmp;
    if (tmp) {
        w->obuf = malloc(1 << 20);
        if (w->obuf)
            setvbuf(fp, w->obuf, _IOFBF, 1 << 20);
    } else {
        static char stdout_obuf[1 << 20];
        setvbuf(fp, stdout_obuf, _IOFBF, sizeof stdout_obuf);
    }

    exporter *x = &w->x;
    x->out = fp;
    x->out_name = disp_name;
    x->level = zstd_level;
    x->from = from;
    x->to = to;
    x->zc = ZSTD_createCCtx();
    x->ts = malloc(DUMP_CHUNK_ROWS * 8);
    x->val = malloc(DUMP_CHUNK_ROWS * 8);
    x->valid = malloc(DUMP_CHUNK_ROWS / 8);
    if (!x->zc || !x->ts || !x->val || !x->valid) {
        fprintf(stderr, "tsdb: out of memory\n");
        dump_writer_close(w, false, NULL, NULL, NULL);
        return 1;
    }

    /* header */
    buf h = {0}, hp = {0};
    put_bytes(&h, DUMP_MAGIC, 8);
    put_u32(&h, DUMP_VERSION);
    put_u32(&hp, src_format);
    put_u32(&hp, 0); /* flags */
    put_u64(&hp, (uint64_t)now_ms());
    put_u64(&hp, (uint64_t)from);
    put_u64(&hp, (uint64_t)to);
    put_u16(&hp, (uint16_t)strlen(TSDB_BUILD_VERSION));
    put_bytes(&hp, TSDB_BUILD_VERSION, strlen(TSDB_BUILD_VERSION));
    put_u32(&h, (uint32_t)hp.n);
    put_bytes(&h, hp.p, hp.n);
    put_u32(&h, crc32c(0, h.p, h.n));
    ex_write(x, h.p, h.n);
    free(h.p);
    free(hp.p);
    if (x->failed) {
        dump_writer_close(w, false, NULL, NULL, NULL);
        return 1;
    }
    *out = w;
    return 0;
}

int dump_writer_export_db(dump_writer *w, tsdb *db, const char *vol_override, char **pat, int npat)
{
    if (!w || !db)
        return TSDB_ERR_INVALID;
    exporter *x = &w->x;
    x->db = db;
    x->pat = pat;
    x->npat = npat;
    x->root = tsdb_volume_path(db, 0);
    x->vol_override = vol_override;
    x->rc = 0;
    tsdb_series_foreach(db, ex_series, x); /* stops at the first series that fails or when the output did */
    int rc = x->rc;
    x->db = NULL;
    x->root = NULL;
    x->vol_override = NULL;
    x->pat = NULL;
    x->npat = 0;
    if (rc && rc != TSDB_ERR_IO)
        fprintf(stderr, "tsdb: export: %s\n", tsdb_strerror(rc));
    else if (rc)
        fprintf(stderr, "tsdb: export: reading the database: %s\n", tsdb_strerror(rc));
    return rc ? rc : (x->failed ? TSDB_ERR_IO : 0);
}

int dump_writer_close(dump_writer *w, bool commit, uint64_t *series_out, uint64_t *rows_out, uint64_t *bytes_out)
{
    if (!w)
        return 0;
    exporter *x = &w->x;
    bool ok = commit && !x->failed;
    if (ok) {
        buf *p = &x->rec;
        p->n = 0;
        put_u64(p, x->t_series);
        put_u64(p, x->t_rows);
        put_u64(p, x->seq);
        ex_record(x, REC_TRAILER, p);
        if (x->failed || fflush(x->out) != 0 || (w->tmp && tsdb_fsync(fileno(x->out)) != 0)) {
            if (!x->failed)
                fprintf(stderr, "tsdb: export: writing %s: %s\n", x->out_name, strerror(errno));
            x->failed = true;
            ok = false;
        }
    }
    if (w->tmp) {
        if (fclose(x->out) != 0 && ok) {
            fprintf(stderr, "tsdb: export: closing %s: %s\n", w->tmp, strerror(errno));
            ok = false;
        }
        if (ok && rename(w->tmp, w->out_path) != 0) {
            fprintf(stderr, "tsdb: export: renaming %s to %s: %s\n", w->tmp, w->out_path, strerror(errno));
            ok = false;
        }
        if (ok) { /* the rename is durable once the directory is synced */
            const char *slash = strrchr(w->out_path, '/');
            char *d = slash ? strndup(w->out_path, (size_t)(slash - w->out_path) + (slash == w->out_path)) : strdup(".");
            int fd = d ? open(d, O_RDONLY | O_DIRECTORY) : -1;
            if (fd < 0 || tsdb_fsync(fd) != 0) {
                fprintf(stderr, "tsdb: export: syncing the directory of %s: %s\n", w->out_path, strerror(errno));
                ok = false;
            }
            if (fd >= 0)
                close(fd);
            free(d);
        }
        if (!ok)
            unlink(w->tmp);
    }
    if (series_out)
        *series_out = x->t_series;
    if (rows_out)
        *rows_out = x->t_rows;
    if (bytes_out)
        *bytes_out = x->bytes;
    if (x->zc)
        ZSTD_freeCCtx(x->zc);
    free(x->ts);
    free(x->val);
    free(x->valid);
    free(x->named);
    free(x->rec.p);
    free(x->raw.p);
    free(w->obuf);
    free(w->tmp);
    free(w->out_path);
    free(w);
    return ok ? 0 : 1;
}

int dump_export_main(const char *dir, int argc, char **argv)
{
    const char *out_name = NULL;
    char **pat = calloc((size_t)argc + 1, sizeof *pat);
    int npat = 0, level = 1;
    bool force = false;
    int64_t from = TSDB_TS_MIN, to = TSDB_TS_MAX;
    for (int i = 0; i < argc; i++) {
        const char *a = argv[i], *v = i + 1 < argc ? argv[i + 1] : NULL;
        if ((strcmp(a, "-o") == 0 || strcmp(a, "--output") == 0) && v)
            out_name = argv[++i];
        else if (strcmp(a, "--force") == 0)
            force = true;
        else if (strcmp(a, "--series") == 0 && v)
            pat[npat++] = argv[++i];
        else if (strcmp(a, "--from") == 0 && v && parse_time(v, &from))
            i++;
        else if (strcmp(a, "--to") == 0 && v && parse_time(v, &to))
            i++;
        else if (strcmp(a, "--zstd-level") == 0 && v) {
            char *end;
            long l = strtol(v, &end, 10);
            if (*end || end == v || l < 0 || l > ZSTD_maxCLevel())
                export_usage();
            level = (int)l;
            i++;
        } else
            export_usage();
    }
    if (from >= to) {
        fprintf(stderr, "tsdb: export: --from must be before --to\n");
        free(pat);
        return 2;
    }
    if (access(dir, F_OK) != 0) {
        fprintf(stderr, "tsdb: %s does not exist\n", dir);
        free(pat);
        return 1;
    }
    tsdb_options o;
    tsdb_options_init(&o);
    o.read_only = 1; /* also while a writer (tsdbd) has it open: each series is read from one snapshot */
    o.merge_threads = 0;
    o.create_volumes = 0;
    tsdb *db;
    int rc = tsdb_open(dir, &o, &db);
    if (rc) {
        fprintf(stderr, "tsdb: %s: %s\n", dir, tsdb_strerror(rc));
        free(pat);
        return 1;
    }

    double t0 = now_s();
    dump_writer *w = NULL;
    int orc = dump_writer_open(out_name, force, level, TSDB_FORMAT_VERSION, from, to, &w);
    if (orc != 0) {
        tsdb_close(db);
        free(pat);
        return orc;
    }
    rc = dump_writer_export_db(w, db, NULL, pat, npat);
    uint64_t t_series = 0, t_rows = 0, bytes = 0;
    bool ok = dump_writer_close(w, rc == 0, &t_series, &t_rows, &bytes) == 0 && rc == 0;
    int crc = tsdb_close(db);
    if (crc && ok) {
        fprintf(stderr, "tsdb: close: %s\n", tsdb_strerror(crc));
        ok = false;
    }
    double dt = now_s() - t0;
    if (ok)
        fprintf(stderr, "exported %" PRIu64 " series, %" PRIu64 " rows, %" PRIu64 " bytes in %.2f s (%.1f M rows/s)\n",
                t_series, t_rows, bytes, dt, dt > 0 ? (double)t_rows / dt / 1e6 : 0.0);
    if (ok && npat && !t_series)
        fprintf(stderr, "tsdb: export: no series matched\n");
    free(pat);
    return ok ? 0 : 1;
}

/* ------------------------------------------------------------------ import */

enum { EXIST_ERROR, EXIST_SKIP, EXIST_MERGE, EXIST_REPLACE };

typedef struct vmap {
    char *from, *to;
} vmap;

/* The source's state codes of the series being read -> the target's: open addressing sized by the names the stream
 * gives, never by the code values (a stream may use any u32); a new generation empties it for the next series. */
typedef struct code_slot {
    uint32_t key, val, gen;
} code_slot;

/* The series names read so far, as two independent 64-bit hashes (16 bytes per series): a stream naming a series
 * twice is refused before anything is written. */
typedef struct name_slot {
    uint64_t a, b;
} name_slot;

/* A volume --create-volumes adds, and what its directory held before the import: if the import fails, it removes
 * only files it provably wrote there (vol_drop), and the directory only if it made it and nothing else is in it. */
typedef struct vnote {
    char *path;     /* canonical, as the database names it */
    bool existed;   /* the directory was there before the import */
    bool listed;    /* it could be listed (keep and seen are complete) */
    char **keep;    /* the entries with names the engine writes that were there before: never removed */
    size_t nkeep;
    uint64_t *seen; /* hashes of every name that was there before, sorted: only to tell the user what is new */
    size_t nseen;
} vnote;

typedef struct series_span {
    int64_t lo, hi; /* [first_ts, last_ts + 1) when lo < hi; 0..0 when the series has no rows */
} series_span;

typedef struct imp_sum_span {
    int64_t lo, hi; /* [lo, hi) for each imported REC_SUMMARY granule/interval */
} imp_sum_span;

typedef struct importer {
    tsdb *db;
#ifndef TSDB_FUZZ_H
    tsdbc *cli;             /* --server sink; NULL for embedded or --check */
    const char *server;     /* HOST:PORT[,HOST:PORT...] */
    const char *login;      /* --login USER */
    const char *pwfile;     /* --password-file F */
    int tls;
    const char *tls_ca;
    const char *tls_cert;
    const char *tls_key;
    const char *tls_sni;
    int tls_min_version;
    int tls_insecure;
    char login_pw[TSDBC_PASSWORD_MAX + 1];
    bool has_login_pw;
    bool is_cluster;        /* target server has no root volume (vol 0) */
#ifdef TSDB_TEST_HOOKS
    bool mutant_skiprow;    /* TSDB_TEST_NETIMP_MUTANT=netimpskiprow: drops last row of a batch */
#endif
    double t0, last_progress;
#endif
    char root[PATH_MAX]; /* the target's directory, canonical */
    char final[PATH_MAX]; /* a new database built in a sibling: the name it gets at the end, canonical */
    FILE *in;
    const char *in_name;
    bool apply;  /* false: the verifying pass, which writes nothing */
    bool report; /* this pass warns about rows past retention (the first pass only) */
    int existing;
    bool create_volumes, no_retention, exact;
    vmap *maps, *roots;
    int nmaps, nroots;
    char **vols_ok; /* target volume paths checked already */
    int nvols_ok;
    vnote *vnotes; /* the volumes --create-volumes will add: what was there before */
    int nvnotes;
    size_t batch_rows;
    ZSTD_DCtx *zd;
    uint64_t off; /* bytes of the stream read */
    uint32_t seq;
    int64_t now_ms;
    char err[1024];
    /* header */
    uint32_t version, src_format;
    int64_t from, to, created_ms;
    char *src_version;
    /* record */
    buf rec, raw;
    /* the series being read */
    bool in_series;
    bool series_ready;   /* X3: deferred create/volume-add/retention/X5 check completed for this series */
    bool series_exists;  /* looked up at REC_SERIES */
    bool has_lossy;      /* REC_LOSSY seen for this series */
    tsdb_lossy lossy[TSDB_LOSSY_HISTORY_MAX];
    size_t lossy_n;
    bool has_summary_pol;
    bool has_summary_gran;
    bool sum_pol_pending; /* defer activating summarize_after_ms > 0 until im_end after raw rows flush */
    tsdb_summary_policy sum_pol;
    int64_t sum_locked_iv;
    int64_t sum_last_ts_max;
    imp_sum_span *sum_spans;
    size_t sum_spans_n, sum_spans_cap;
    char *name, *path;
    char vpath[PATH_MAX]; /* its volume in the target */
    tsdb_type type;
    uint32_t sflags;
    int64_t retention, keep; /* the stream's; the one that will apply in the target (0: none) */
    tsdb_sid id;             /* in the target, when apply */
    bool skip;               /* existing, --skip-existing */
    bool created;            /* by this import */
    bool replacing, deleted; /* existing, --replace; its range deleted already (it did not fit one batch) */
    code_slot *codes;
    size_t codes_cap, codes_n;
    uint32_t codes_gen;
    name_slot *names;
    size_t names_cap, names_n;
    int64_t first_ts, last_ts;
    bool any_rows;
    int64_t min_written, max_written;
    bool written;
    uint64_t s_rows, s_nulls, s_expired;
    uint32_t s_chunks;
    /* per-series row spans recorded during Pass 1 (verify pass) for X5 checks in Pass 2 */
    series_span *spans;
    size_t spans_n, spans_cap;
    bool have_spans;
    /* the batch: rows of whole series of one type and write mode (exact vs rounded), then from cur0 current series */
    size_t n, cur0;
    tsdb_type btype;
    bool bexact;
    tsdb_sid *sid;
    int64_t *ts;
    uint8_t *val;
    uint8_t *valid;
    bool nulls;
    /* totals */
    uint64_t t_series, t_rows, t_created, t_skipped, t_skipped_rows, t_written_rows, t_expired, t_expired_series;
    uint64_t trailer_series, trailer_rows;
    bool have_trailer;
    bool write_failed; /* im_write already failed: error path must not re-run it */
} importer;

#define IFAIL(im, ...) (snprintf((im)->err, sizeof (im)->err, __VA_ARGS__), -1)

static int im_read(importer *im, void *p, size_t n, const char *what)
{
    size_t got = fread(p, 1, n, im->in);
    im->off += got;
    if (got == n)
        return 0;
    if (ferror(im->in))
        return IFAIL(im, "reading %s: %s", what, strerror(errno));
    return IFAIL(im, "the stream ends at byte %" PRIu64 " inside %s: it is truncated", im->off, what);
}

static int im_header(importer *im, bool magic_read)
{
    uint8_t h[16];
    memcpy(h, DUMP_MAGIC, 8);
    if (!magic_read) {
        if (im_read(im, h, 8, "the header"))
            return -1;
        if (memcmp(h, DUMP_MAGIC, 8) != 0)
            return IFAIL(im, "not a tsdb export stream");
    }
    if (im_read(im, h + 8, 8, "the header"))
        return -1;
    im->version = get_u32(h + 8);
    uint32_t len = get_u32(h + 12);
    if (im->version == 0 || im->version > DUMP_VERSION)
        return IFAIL(im, "the stream has format version %u; this tsdb reads versions 1 to %u: import it with a "
                         "newer tsdb", im->version, DUMP_VERSION);
    if (len > DUMP_HDR_MAX || len < 34)
        return IFAIL(im, "the header is damaged (length %u)", len);
    buf_need(&im->rec, len + 4);
    if (im_read(im, im->rec.p, len + 4, "the header"))
        return -1;
    uint32_t crc = crc32c(crc32c(0, h, 16), im->rec.p, len);
    if (crc != get_u32(im->rec.p + len))
        return IFAIL(im, "the header's checksum does not match: the stream is damaged");
    cur c = {im->rec.p, im->rec.p + len, false};
    im->src_format = take_u32(&c);
    uint32_t flags = take_u32(&c);
    im->created_ms = (int64_t)take_u64(&c);
    im->from = (int64_t)take_u64(&c);
    im->to = (int64_t)take_u64(&c);
    uint16_t vl = take_u16(&c);
    take_str(&c, vl, &im->src_version);
    if (c.bad || im->from >= im->to)
        return IFAIL(im, "the header is damaged");
    if (flags)
        return IFAIL(im, "the stream uses features this tsdb does not know (header flags %#x): import it with a "
                         "newer tsdb", flags);
    /* fields after these are additions of a later version 1 writer that a reader may ignore */
    return 0;
}

/* --------------------------------------------------------- volume paths */

/* A cluster volume name in an export stream (`tsdb cluster backup export`): single component, no '/' or control chars. */
static bool vname_cluster_valid(const char *p)
{
    if (!p[0] || strlen(p) >= PATH_MAX || strchr(p, '/') || strcmp(p, ".") == 0 || strcmp(p, "..") == 0)
        return false;
    for (const unsigned char *s = (const unsigned char *)p; *s; s++)
        if (*s < 0x20 || *s == 0x7f)
            return false;
    return true;
}

/* As the engine checks a volume path (tsdb_volume_add): absolute, no control characters, no . or .. */
static bool vpath_valid(const char *p)
{
    if (p[0] != '/' || strlen(p) >= PATH_MAX)
        return false;
    for (const unsigned char *s = (const unsigned char *)p; *s; s++)
        if (*s < 0x20 || *s == 0x7f)
            return false;
    for (const char *c = p; *c;) {
        while (*c == '/')
            c++;
        size_t n = strcspn(c, "/");
        if ((n == 1 && c[0] == '.') || (n == 2 && c[0] == '.' && c[1] == '.'))
            return false;
        c += n;
    }
    return true;
}

/* Repeated '/' collapsed, a trailing '/' dropped (in place): "/a//b/" and "/a/b" are the same volume. */
static char *vpath_norm(char *p)
{
    size_t n = 0;
    for (const char *s = p; *s; s++)
        if (*s != '/' || n == 0 || p[n - 1] != '/')
            p[n++] = *s;
    if (n > 1 && p[n - 1] == '/')
        n--;
    p[n] = 0;
    return p;
}

/* a is b or lies under it */
static bool vpath_within(const char *a, const char *b)
{
    size_t n = strlen(b);
    return (n == 1 && b[0] == '/') || (strncmp(a, b, n) == 0 && (a[n] == 0 || a[n] == '/'));
}

static bool is_volume(tsdb *db, const char *path)
{
    char canon[PATH_MAX];
    bool c = realpath(path, canon) != NULL;
    for (uint32_t i = 0; i < tsdb_volume_count(db); i++) {
        const char *v = tsdb_volume_path(db, i);
        if (strcmp(v, path) == 0 || (c && strcmp(v, canon) == 0))
            return true;
    }
    return false;
}

/* Whether --create-volumes can add `path` (valid, not a volume yet): what tsdb_volume_add would refuse, checked
 * before anything is written. NULL if it can, else why not. */
static const char *vpath_creatable(importer *im, const char *path, char *canon, bool *existed)
{
    static const char *const tsdb_files[] = {"ID",   "VOLUMES", "ROOT_ID", "MANIFEST", "SERIES",
                                             "LOCK", "META",    "FNO",     "CLOCK"};
    struct stat st;
    *existed = false;
    /* a new database is not there yet (it is built beside its name): a volume inside it would block the rename */
    if (im->final[0] && (vpath_within(path, im->final) || vpath_within(im->final, path)))
        return "lies inside the database directory or contains it";
    if (stat(path, &st) == 0) {
        if (!S_ISDIR(st.st_mode))
            return "is not a directory";
        *existed = true;
        if (!realpath(path, canon))
            return strerror(errno);
        int fd = open(canon, O_RDONLY | O_DIRECTORY);
        if (fd < 0)
            return strerror(errno);
        bool has = false;
        for (size_t i = 0; i < sizeof tsdb_files / sizeof *tsdb_files && !has; i++)
            has = faccessat(fd, tsdb_files[i], F_OK, AT_SYMLINK_NOFOLLOW) == 0;
        close(fd);
        if (has)
            return "holds tsdb files (a volume or the directory of another database?)";
        if (access(canon, W_OK) != 0)
            return "is not writable";
    } else if (errno == ENOENT) { /* made one level deep: the parent must exist */
        char parent[PATH_MAX], pcanon[PATH_MAX];
        snprintf(parent, sizeof parent, "%s", path);
        char *slash = strrchr(parent, '/');
        const char *base = path + (slash - parent) + 1;
        slash[slash == parent] = 0; /* "/a" -> "/", "/a/b" -> "/a" */
        if (stat(parent, &st) != 0 || !S_ISDIR(st.st_mode))
            return "does not exist, nor does its parent directory (a volume is made one level deep only)";
        if (access(parent, W_OK) != 0)
            return "does not exist, and its parent directory is not writable";
        if (!realpath(parent, pcanon))
            return strerror(errno);
        if (snprintf(canon, PATH_MAX, "%s/%s", strcmp(pcanon, "/") ? pcanon : "", base) >= PATH_MAX)
            return "is too long";
    } else {
        return strerror(errno);
    }
    if (vpath_within(canon, im->root) || vpath_within(im->root, canon) ||
        (im->final[0] && (vpath_within(canon, im->final) || vpath_within(im->final, canon))))
        return "lies inside the database directory or contains it";
    for (uint32_t i = 1; i < tsdb_volume_count(im->db); i++) {
        const char *v = tsdb_volume_path(im->db, i);
        if (vpath_within(canon, v) || vpath_within(v, canon))
            return "lies inside another volume of this database or contains one";
    }
    return NULL;
}

/* Decimal digits (at least one, at most 20) after an optional '-' if `sign`: the end, or NULL. */
static const char *vname_dec(const char *s, bool sign)
{
    if (sign && *s == '-')
        s++;
    const char *d = s;
    while (*s >= '0' && *s <= '9' && s - d < 21)
        s++;
    return s > d && s - d <= 20 ? s : NULL;
}

/* p<partition>_<min_block>_<max_block>_<level>.part (src/part.c), from `s` to its end. */
static bool vname_part(const char *s)
{
    if (*s++ != 'p' || !(s = vname_dec(s, true)))
        return false;
    for (int i = 0; i < 3; i++)
        if (*s++ != '_' || !(s = vname_dec(s, false)))
            return false;
    return strcmp(s, ".part") == 0;
}

/* <prefix><pid>_<seq><suffix> with this process's pid: the tmp files of its part writers and its insert intents. */
static bool vname_ours(const char *s, const char *prefix, const char *suffix)
{
    size_t pl = strlen(prefix);
    char pid[24];
    int n = snprintf(pid, sizeof pid, "%d_", (int)getpid());
    if (strncmp(s, prefix, pl) != 0 || strncmp(s + pl, pid, (size_t)n) != 0 || !(s = vname_dec(s + pl + n, false)))
        return false;
    return strcmp(s, suffix) == 0;
}

/* A name the engine writes in a volume directory, exactly (src/db.c, part.c, manifest.c, memtable.c, retention.c,
 * series.c, volumes.c): the import may remove such a file if it was not there before, and nothing else. All are
 * regular files; the engine makes no directories in a volume. */
static bool vname_engine(const char *s)
{
    static const char *const fixed[] = {"LOCK", "MANIFEST", "META", "META.tmp", "ROOT_ID", "SERIES", "STATES",
                                        "RETENTION", "CLASSES", "LOSSY", "FNO", "FNO.tmp", "CLOCK", "CLOCK.tmp",
                                        "RELOG", "RELOG.tmp", "SESSIONS", "SESSIONS.relog"};
    for (size_t i = 0; i < sizeof fixed / sizeof *fixed; i++)
        if (strcmp(s, fixed[i]) == 0)
            return true;
    if (vname_part(s) || (strncmp(s, "retired_", 8) == 0 && vname_part(s + 8)) ||
        vname_ours(s, "tmp_", ".part") || vname_ours(s, "txn_", ".intent"))
        return true;
    if (strncmp(s, "wal_", 4) != 0)
        return false;
    for (int i = 4; i < 20; i++)
        if (!((s[i] >= '0' && s[i] <= '9') || (s[i] >= 'a' && s[i] <= 'f')))
            return false;
    return strcmp(s + 20, ".log") == 0 || strcmp(s + 20, ".relog") == 0 ||
           strcmp(s + 20, ".relog.tmp") == 0;
}

static uint64_t vname_hash(const char *s)
{
    uint64_t h = 0xcbf29ce484222325ull;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++)
        h = (h ^ *p) * 0x100000001b3ull;
    return h;
}

static int u64_cmp(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return x < y ? -1 : x > y;
}

/* Notes the volume `canon` that --create-volumes will add; an existing directory is listed, so that a failed
 * import can tell what it wrote there from what the user keeps there. 0, or -1 out of memory. */
static int vnote_add(importer *im, const char *canon, bool existed)
{
    vnote *n = realloc(im->vnotes, (size_t)(im->nvnotes + 1) * sizeof *n);
    if (!n)
        return -1;
    im->vnotes = n;
    n += im->nvnotes;
    *n = (vnote){.path = strdup(canon), .existed = existed, .listed = true};
    if (!n->path)
        return -1;
    im->nvnotes++;
    if (!existed)
        return 0;
    DIR *d = opendir(canon);
    struct dirent *de;
    size_t cap = 0;
    int ret = 0;
    for (errno = 0; d && (de = readdir(d)); errno = 0) {
        if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
            continue;
        if (n->nseen == cap) {
            uint64_t *h = realloc(n->seen, (cap = cap ? cap * 2 : 64) * sizeof *h);
            if (!h) {
                ret = -1;
                break;
            }
            n->seen = h;
        }
        n->seen[n->nseen++] = vname_hash(de->d_name);
        if (!vname_engine(de->d_name))
            continue;
        char **k = realloc(n->keep, (n->nkeep + 1) * sizeof *k);
        if (k)
            n->keep = k;
        if (!k || !(k[n->nkeep] = strdup(de->d_name))) {
            ret = -1;
            break;
        }
        n->nkeep++;
    }
    if (!d || (ret == 0 && errno)) /* not known what was there: nothing is removed, the user is told what to */
        n->listed = false;
    if (d)
        closedir(d);
    if (n->nseen)
        qsort(n->seen, n->nseen, sizeof *n->seen, u64_cmp);
    return ret;
}

/* The target volume of the series being read (--volume, then --volume-root, else its own path) into im->vpath,
 * checked: a valid path that is a volume of the target, or one --create-volumes can add. With --server, every
 * non-empty stream volume path must be mapped via --volume OLD=NAME (and on a cluster, the empty root path too). */
static int im_volume(importer *im, const char *name)
{
    char e1[256], e2[256];
    char src[PATH_MAX];
    snprintf(src, sizeof src, "%s", im->path);
    if (src[0])
        vpath_norm(src);
    const char *to = NULL;
    bool mapped = false;
    for (int i = 0; i < im->nmaps && !mapped; i++)
        if (strcmp(im->maps[i].from, src) == 0) {
            to = im->maps[i].to;
            mapped = true;
        }
#ifndef TSDB_FUZZ_H
    if (im->server) {
        if (!mapped) {
            if (src[0])
                return IFAIL(im, "series %s lives in volume %s, which has no --volume mapping for --server: pass "
                                 "--volume %s=NAME", name, esc(src, e1, sizeof e1), esc(src, e2, sizeof e2));
            if (im->is_cluster)
                return IFAIL(im, "series %s lives in the exported database root directory, which has no --volume "
                                 "mapping for a cluster: pass --volume =NAME", name);
            im->vpath[0] = 0;
            return 0;
        }
        if (im->is_cluster && !to[0])
            return IFAIL(im, "series %s: cluster volume name cannot be empty (map it with --volume %s=NAME)", name,
                         esc(src, e1, sizeof e1));
        if (snprintf(im->vpath, sizeof im->vpath, "%s", to) >= (int)sizeof im->vpath)
            return IFAIL(im, "series %s: mapped volume name is too long", name);
        return 0;
    }
#endif
    int root = -1; /* the longest --volume-root that holds the path */
    for (int i = 0; i < im->nroots && !mapped && src[0]; i++)
        if (vpath_within(src, im->roots[i].from) && (root < 0 || strlen(im->roots[i].from) > strlen(im->roots[root].from)))
            root = i;
    if (root >= 0) {
        size_t k = strlen(im->roots[root].from);
        const char *rest = src + (k == 1 ? 0 : k), *nw = strcmp(im->roots[root].to, "/") ? im->roots[root].to : "";
        if (snprintf(im->vpath, sizeof im->vpath, "%s%s", nw, rest[0] || nw[0] ? rest : "/") >= (int)sizeof im->vpath)
            return IFAIL(im, "series %s: volume %s mapped by --volume-root is too long", name,
                         esc(src, e1, sizeof e1));
        to = im->vpath;
        mapped = true;
    }
    if (to != im->vpath)
        snprintf(im->vpath, sizeof im->vpath, "%s", mapped ? to : src);
    vpath_norm(im->vpath);
    if (!im->vpath[0])
        return 0; /* the database directory */
    if (!im->db) {
        if (!vpath_valid(im->vpath) && !vname_cluster_valid(im->vpath))
            return IFAIL(im, "series %s: volume %s (from %s) is not a valid volume path: it must be absolute, without "
                             ". or .. components", name, esc(im->vpath, e1, sizeof e1), esc(src, e2, sizeof e2));
        return 0; /* --check: volumes are the target's business */
    }
    if (!vpath_valid(im->vpath)) {
        if (vname_cluster_valid(im->vpath))
            return IFAIL(im, "series %s lives in cluster volume %s: map it to a target directory "
                             "(--volume %s=NEW or --volume %s= for the database directory)",
                         name, esc(im->vpath, e1, sizeof e1), esc(src, e2, sizeof e2), e2);
        return IFAIL(im, "series %s: volume %s (from %s) is not a valid volume path: it must be absolute, without . "
                         "or .. components", name, esc(im->vpath, e1, sizeof e1), esc(src, e2, sizeof e2));
    }
    for (int i = 0; i < im->nvols_ok; i++)
        if (strcmp(im->vols_ok[i], im->vpath) == 0)
            return 0;
    if (!is_volume(im->db, im->vpath)) {
        if (!im->create_volumes)
            return IFAIL(im, "series %s lives in volume %s, which is not a volume of this database: map it "
                             "(--volume %s=NEW, --volume %s= for the database directory, or --volume-root OLD=NEW "
                             "for every volume under OLD), add it (tsdb DIR volume add PATH) or pass "
                             "--create-volumes", name, esc(im->vpath, e1, sizeof e1), esc(src, e2, sizeof e2),
                         e2);
        char canon[PATH_MAX];
        bool existed;
        const char *why = vpath_creatable(im, im->vpath, canon, &existed);
        if (why)
            return IFAIL(im, "series %s: volume %s %s: it cannot be added; map it elsewhere (--volume %s=NEW or "
                             "--volume-root OLD=NEW)", name, esc(im->vpath, e1, sizeof e1), why,
                         esc(src, e2, sizeof e2));
        if (vnote_add(im, canon, existed))
            return IFAIL(im, "out of memory");
    }
    char **p = realloc(im->vols_ok, (size_t)(im->nvols_ok + 1) * sizeof *p);
    if (!p || !(p[im->nvols_ok] = strdup(im->vpath))) {
        if (p)
            im->vols_ok = p;
        return IFAIL(im, "out of memory");
    }
    im->vols_ok = p;
    im->nvols_ok++;
    return 0;
}

/* ------------------------------------------------- names and state codes */

static void name_hash(const char *s, uint64_t *a, uint64_t *b)
{
    uint64_t x = 0xcbf29ce484222325ull, y = strlen(s) * 0x9e3779b97f4a7c15ull;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        x = (x ^ *p) * 0x100000001b3ull;
        y = (y + *p + 1) * 0xbf58476d1ce4e5b9ull;
        y ^= y >> 31;
    }
    y ^= y >> 29;
    *a = x;
    *b = y | 1; /* never 0: an empty slot is {0, 0} */
}

/* 1: the stream named this series before; 0: it is new (and noted); -1: out of memory */
static int name_seen(importer *im, const char *name)
{
    if ((im->names_n + 1) * 2 > im->names_cap) {
        size_t cap = im->names_cap ? im->names_cap * 2 : 1024;
        name_slot *t = calloc(cap, sizeof *t);
        if (!t)
            return -1;
        for (size_t i = 0; i < im->names_cap; i++)
            if (im->names[i].b) {
                size_t j = im->names[i].a & (cap - 1);
                while (t[j].b)
                    j = (j + 1) & (cap - 1);
                t[j] = im->names[i];
            }
        free(im->names);
        im->names = t;
        im->names_cap = cap;
    }
    uint64_t a, b;
    name_hash(name, &a, &b);
    size_t j = a & (im->names_cap - 1);
    for (; im->names[j].b; j = (j + 1) & (im->names_cap - 1))
        if (im->names[j].a == a && im->names[j].b == b)
            return 1;
    im->names[j] = (name_slot){a, b};
    im->names_n++;
    return 0;
}

static size_t code_hash(uint32_t key, size_t cap) { return (size_t)(((uint64_t)key * 0x9e3779b97f4a7c15ull) >> 32) & (cap - 1); }

/* The slot of a source code in this series: with add, made (val 0) if missing; NULL if missing or out of memory. */
static uint32_t *code_slot_of(importer *im, uint32_t key, bool add)
{
    if (add && (im->codes_n + 1) * 2 > im->codes_cap) {
        size_t cap = im->codes_cap ? im->codes_cap * 2 : 64;
        code_slot *t = calloc(cap, sizeof *t);
        if (!t)
            return NULL;
        for (size_t i = 0; i < im->codes_cap; i++)
            if (im->codes[i].gen == im->codes_gen) {
                size_t j = code_hash(im->codes[i].key, cap);
                while (t[j].gen)
                    j = (j + 1) & (cap - 1);
                t[j] = im->codes[i];
                t[j].gen = 1;
            }
        free(im->codes);
        im->codes = t;
        im->codes_cap = cap;
        im->codes_gen = 1;
    }
    if (!im->codes_cap)
        return NULL;
    for (size_t j = code_hash(key, im->codes_cap);; j = (j + 1) & (im->codes_cap - 1)) {
        code_slot *s = &im->codes[j];
        if (s->gen != im->codes_gen) {
            if (!add)
                return NULL;
            *s = (code_slot){key, 0, im->codes_gen};
            im->codes_n++;
            return &s->val;
        }
        if (s->key == key)
            return &s->val;
    }
}

static void codes_clear(importer *im)
{
    im->codes_n = 0;
    if (++im->codes_gen == 0) { /* wrapped: slots of generation 0 would look current */
        if (im->codes)
            memset(im->codes, 0, im->codes_cap * sizeof *im->codes);
        im->codes_gen = 1;
    }
}

/* ------------------------------------------------------------ writing */

#ifndef TSDB_FUZZ_H
/* Network sink (--server): sends batches well below TSDB_MAX_FRAME (64K rows, multiple of 8 for valid bitmap
 * alignment) and retries idempotent operations across transient UNAVAILABLE, MOVED and leader-kill I/O resets. */
#define NET_BATCH_ROWS 65536u
#define NET_RETRY_BUDGET_MS 60000

/* The time budget of one call's retries; a test shortens it to cut a server off for longer than the budget. */
static int64_t net_retry_budget_ms(void)
{
#ifdef TSDB_TEST_HOOKS
    const char *e = getenv("TSDB_TEST_NET_RETRY_BUDGET_MS");
    if (e && *e) {
        long v = strtol(e, NULL, 10);
        if (v > 0)
            return v;
    }
#endif
    return NET_RETRY_BUDGET_MS;
}

static int64_t net_mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void net_sleep_ms(int64_t ms)
{
    struct timespec ts = {(time_t)(ms / 1000), (long)(ms % 1000) * 1000000L};
    while (ms > 0 && nanosleep(&ts, &ts) != 0 && errno == EINTR)
        ;
}

static int net_load_password(importer *im, bool input_is_stdin)
{
    if (!im->login)
        return 0;
    if (im->pwfile) {
        if (strcmp(im->pwfile, "-") == 0 && input_is_stdin) {
            fprintf(stderr, "tsdb: import: --password-file - cannot be used when reading the stream from stdin\n");
            return 2;
        }
        FILE *f = strcmp(im->pwfile, "-") == 0 ? stdin : fopen(im->pwfile, "r");
        if (!f) {
            fprintf(stderr, "tsdb: %s: %s\n", im->pwfile, strerror(errno));
            return 1;
        }
        int rc = tsdb_read_password(f, im->login_pw);
        int err = errno;
        if (f != stdin)
            fclose(f);
        if (rc != 0) {
            if (rc == -1)
                fprintf(stderr, "tsdb: %s: %s\n", im->pwfile, strerror(err));
            else
                fprintf(stderr, "tsdb: %s: no password in its first line (1 to %d bytes)\n", im->pwfile,
                        TSDBC_PASSWORD_MAX);
            tsdb_wipe(im->login_pw, sizeof im->login_pw);
            return 1;
        }
    } else if (getenv("TSDB_LOGIN_PASSWORD")) {
        const char *env = getenv("TSDB_LOGIN_PASSWORD");
        size_t n = strlen(env);
        if (n == 0 || n > TSDBC_PASSWORD_MAX) {
            fprintf(stderr, "tsdb: TSDB_LOGIN_PASSWORD: a password is 1 to %d bytes\n", TSDBC_PASSWORD_MAX);
            return 1;
        }
        memcpy(im->login_pw, env, n + 1);
    } else {
        FILE *tty = fopen("/dev/tty", "r+");
        if (!tty) {
            fprintf(stderr, "tsdb: no terminal for the password of %s: use --password-file or TSDB_LOGIN_PASSWORD\n",
                    im->login);
            return 1;
        }
        struct termios old, quiet;
        int fd = fileno(tty);
        bool echo_off = tcgetattr(fd, &old) == 0;
        if (echo_off) {
            quiet = old;
            quiet.c_lflag &= ~(tcflag_t)ECHO;
            echo_off = tcsetattr(fd, TCSAFLUSH, &quiet) == 0;
        }
        fprintf(tty, "Password for %s: ", im->login);
        fflush(tty);
        int rc = tsdb_read_password(tty, im->login_pw);
        int err = errno;
        if (echo_off)
            tcsetattr(fd, TCSAFLUSH, &old);
        fprintf(tty, "\n");
        fclose(tty);
        if (rc != 0) {
            if (rc == -1)
                fprintf(stderr, "tsdb: the terminal: %s\n", strerror(err));
            else
                fprintf(stderr, "tsdb: the terminal: no password in its first line (1 to %d bytes)\n",
                        TSDBC_PASSWORD_MAX);
            tsdb_wipe(im->login_pw, sizeof im->login_pw);
            return 1;
        }
    }
    im->has_login_pw = true;
    return 0;
}

static int net_connect(importer *im)
{
    tsdbc_options co = {
        .user = im->login,
        .password = im->has_login_pw ? im->login_pw : NULL,
        .connect_ms = 5000,
        .require_auth = im->login ? 1 : 0,
        .tls = im->tls,
        .tls_ca = im->tls_ca,
        .tls_cert = im->tls_cert,
        .tls_key = im->tls_key,
        .tls_sni = im->tls_sni,
        .tls_min_version = im->tls_min_version,
        .tls_insecure_skip_verify = im->tls_insecure,
    };
    int rc = tsdbc_connect_nodes(im->server, &co, &im->cli);
    if (rc == 0)
        tsdbc_set_timeout(im->cli, 30000);
    return rc;
}

static bool net_should_retry(importer *im, int rc, int64_t deadline, int64_t *backoff_ms)
{
    if (rc != TSDB_ERR_IO && rc != TSDB_ERR_UNAVAILABLE && rc != TSDB_ERR_MOVED)
        return false;
    if (rc == TSDB_ERR_UNAVAILABLE && im->cli) {
        tsdbc_err_info ei;
        tsdbc_last_error(im->cli, &ei);
        for (unsigned i = 0; ei.has_body && i < ei.nunavail; i++)
            if (ei.unavail[i].reason == TSDB_WHY_LOST)
                return false; /* permanent data loss: never retry */
    }
    int64_t now = net_mono_ms();
    if (now >= deadline)
        return false;
    int64_t wait = *backoff_ms;
    if (now + wait > deadline)
        wait = deadline - now;
    net_sleep_ms(wait);
    *backoff_ms = *backoff_ms < 1000 ? *backoff_ms * 2 : 1000;
    /* Reconnect on IO, MOVED, and UNAVAILABLE (after checking TSDB_WHY_LOST above) so retries rotate to a healthy
     * node in the connect list instead of pinning to a degraded/isolated member. */
    if (im->cli) {
        tsdbc_close(im->cli);
        im->cli = NULL;
    }
    while (net_mono_ms() < deadline) {
        int crc = net_connect(im);
        if (crc == 0)
            return true;
        if (crc == TSDB_ERR_AUTH || crc == TSDB_ERR_INVALID || crc == TSDB_ERR_DENIED)
            return false;
        int64_t rem = deadline - net_mono_ms();
        if (rem <= 0)
            break;
        net_sleep_ms(rem < 250 ? rem : 250);
    }
    return false;
}

#define CLI_RETRY(im, call_expr)                                          \
    ({                                                                    \
        int64_t dl_ = net_mono_ms() + net_retry_budget_ms(), bo_ = 100;     \
        int rc_;                                                          \
        for (;;) {                                                        \
            rc_ = (im)->cli ? (call_expr) : TSDB_ERR_IO;                  \
            if (rc_ == 0 || !net_should_retry((im), rc_, dl_, &bo_))      \
                break;                                                    \
        }                                                                 \
        rc_;                                                              \
    })

static int cli_series_lookup(importer *im, const char *name, tsdb_sid *id)
{
    return CLI_RETRY(im, tsdbc_series(im->cli, name, 0, id));
}

static int cli_series_create(importer *im, const char *name, tsdb_type type, const char *path, uint32_t flags,
                             tsdb_sid *id)
{
    return CLI_RETRY(im, tsdbc_series_create_ex(im->cli, name, type, path, flags, id));
}

static int cli_series_type(importer *im, tsdb_sid id, tsdb_type *type)
{
    return CLI_RETRY(im, tsdbc_series_type(im->cli, id, type));
}

static int cli_get_retention(importer *im, tsdb_sid id, int64_t *keep)
{
    return CLI_RETRY(im, tsdbc_get_retention(im->cli, id, keep));
}

static int cli_set_retention(importer *im, tsdb_sid id, int64_t keep)
{
    return CLI_RETRY(im, tsdbc_set_retention(im->cli, id, keep));
}

static int cli_state(importer *im, tsdb_sid id, const char *name, uint32_t *code)
{
    return CLI_RETRY(im, tsdbc_state(im->cli, id, name, code));
}

static int cli_insert_values_ex(importer *im, const tsdb_sid *sids, const int64_t *ts, const tsdb_values *v, size_t n,
                                uint32_t wflags)
{
    if (wflags)
        return CLI_RETRY(im, tsdbc_insert_values_ex(im->cli, sids, ts, v, n, wflags));
    return CLI_RETRY(im, tsdbc_insert_values(im->cli, sids, ts, v, n));
}

static int cli_series_create_lossy_history(importer *im, const char *name, tsdb_type type, const char *path,
                                           uint32_t flags, const tsdb_lossy *hist, size_t nhist, tsdb_sid *id)
{
    return CLI_RETRY(im, tsdbc_series_create_lossy_history(im->cli, name, type, path, flags, hist, nhist, id));
}

static int cli_series_lossy_history(importer *im, tsdb_sid id, tsdb_lossy *out, size_t cap, size_t *count)
{
    return CLI_RETRY(im, tsdbc_series_lossy_history(im->cli, id, out, cap, count));
}

static int net_probe_topology(importer *im)
{
    tsdbc_topo *t = NULL;
    int rc = CLI_RETRY(im, tsdbc_topology(im->cli, &t));
    if (rc == TSDB_ERR_INVALID) {
        im->is_cluster = false; /* protocol 12 server without TOPOLOGY */
        return 0;
    }
    if (rc != 0)
        return rc;
    if (t) {
        /* Standalone tsdbd always exposes root volume 0; cluster nodes have only cluster volumes (>= 1). */
        bool has_root = false;
        for (size_t i = 0; i < t->nvols; i++) {
            if (t->vols[i].vol == 0) {
                has_root = true;
                break;
            }
        }
        im->is_cluster = !has_root;
        tsdbc_topology_free(t);
    }
    return 0;
}

static void net_progress(importer *im)
{
    if (!im->cli || !im->apply)
        return;
    double now = now_s();
    if (now - im->last_progress < 10.0)
        return;
    double dt = now - im->t0;
    fprintf(stderr, "tsdb: import: %" PRIu64 " series, %" PRIu64 " rows imported (%.1f s, %.0f rows/s)\n",
            im->t_series, im->t_written_rows, dt, dt > 0 ? (double)im->t_written_rows / dt : 0.0);
    im->last_progress = now;
}
#endif

/* Writes the first n rows of the batch and drops them. */
static int im_write(importer *im, size_t n)
{
    if (!n)
        return 0;
    uint32_t wflags = im->bexact ? TSDB_WRITE_EXACT : 0;
#ifndef TSDB_FUZZ_H
    if (im->server) {
#ifdef TSDB_TEST_HOOKS
        if (im->mutant_skiprow && n > 0)
            n--; /* planted bug (netimpskiprow): drop the last row of a batch */
        if (!n)
            return 0;
#endif
        unsigned w = dump_type_width[im->btype];
        for (size_t off = 0; off < n; off += NET_BATCH_ROWS) {
            size_t m = n - off < NET_BATCH_ROWS ? n - off : NET_BATCH_ROWS;
            tsdb_values v = {im->btype, im->val + off * w, im->nulls ? im->valid + off / 8 : NULL};
            int rc = cli_insert_values_ex(im, im->sid + off, im->ts + off, &v, m, wflags);
            if (rc) {
                im->write_failed = true;
                return IFAIL(im, "writing rows: %s", tsdbc_strerror(rc));
            }
            im->t_written_rows += m;
            net_progress(im);
        }
        return 0;
    }
#endif
    tsdb_values v = {im->btype, im->val, im->nulls ? im->valid : NULL};
    int rc = tsdb_insert_values_ex(im->db, im->sid, im->ts, &v, n, wflags);
    if (rc) {
        im->write_failed = true;
        return IFAIL(im, "writing rows: %s", tsdb_strerror(rc));
    }
    im->t_written_rows += n;
    return 0;
}

/* Writes the whole batch: the series before the current one and the current one's rows so far. */
static int im_insert(importer *im)
{
    char e[256];
    if (!im->n)
        return 0;
    if (!im->apply) {
        im->n = im->cur0 = 0;
        return 0;
    }
    if (im->in_series && im->replacing && !im->deleted && im->n > im->cur0) {
        /* more rows than one batch: the range is deleted first, so a crash before the import ends leaves it
         * partly written; rerunning the import (from the file) restores it */
        int rc = tsdb_delete_range(im->db, im->id, im->from, im->to);
        if (rc)
            return IFAIL(im, "series %s: deleting the values it replaces: %s", esc(im->name, e, sizeof e),
                         tsdb_strerror(rc));
        im->deleted = true;
    }
    if (im_write(im, im->n))
        return -1;
    if (im->in_series && im->n > im->cur0) {
        if (!im->written || im->ts[im->cur0] < im->min_written)
            im->min_written = im->ts[im->cur0];
        if (!im->written || im->ts[im->n - 1] > im->max_written)
            im->max_written = im->ts[im->n - 1];
        im->written = true;
    }
    im->n = im->cur0 = 0;
    im->nulls = false;
    return 0;
}

static inline bool im_has_target(const importer *im)
{
#ifndef TSDB_FUZZ_H
    return im->db != NULL || im->server != NULL;
#else
    return im->db != NULL;
#endif
}

/* X5: verifies that the existing target series' lossy history covers every timestamp in [lo, hi). */
static int im_check_x5(importer *im, int64_t lo, int64_t hi, bool from_header)
{
    if (dump_lossy_mutant("importmergeany") || lo >= hi)
        return 0;
    char e[256];
    const char *name = esc(im->name, e, sizeof e);
    tsdb_lossy th[TSDB_LOSSY_HISTORY_MAX];
    size_t tn = 0;
    int rc = 0;
#ifndef TSDB_FUZZ_H
    if (im->server) {
        rc = cli_series_lossy_history(im, im->id, th, TSDB_LOSSY_HISTORY_MAX, &tn);
        if (rc)
            return IFAIL(im, "series %s: reading target lossy history: %s", name, tsdbc_strerror(rc));
    } else
#endif
    if (im->db) {
        rc = tsdb_series_lossy_history(im->db, im->id, th, TSDB_LOSSY_HISTORY_MAX, &tn);
        if (rc)
            return IFAIL(im, "series %s: reading target lossy history: %s", name, tsdb_strerror(rc));
    }
    if (tn > TSDB_LOSSY_HISTORY_MAX)
        return IFAIL(im, "series %s: target lossy history exceeds limit (%zu)", name, tn);
    int64_t bad_lo = 0, bad_hi = 0;
    tsdb_lossy bad_sc = {0}, bad_tc = {0};
    if (!dump_lossy_history_covers(im->lossy, im->lossy_n, th, tn, lo, hi, &bad_lo, &bad_hi, &bad_sc, &bad_tc)) {
        char sbuf[64], tbuf[64];
        return IFAIL(im,
                     "series %s: stream has lossy setting %s but target has %s on [%" PRId64 ", %" PRId64 ")%s",
                     name, dump_lossy_fmt(&bad_sc, sbuf, sizeof sbuf), dump_lossy_fmt(&bad_tc, tbuf, sizeof tbuf),
                     bad_lo, bad_hi,
                     from_header ? "; save the stream to a file first to check only the timestamps present" : "");
    }
    return 0;
}

/* X2/X3/X5/X6: runs on the first known record after REC_SERIES (and optional REC_LOSSY): checks protocol version
 * and X5 coverage, flushes any incompatible previous batch, then creates/updates the series and sets btype/bexact. */
static int im_series_prepare(importer *im)
{
    if (im->series_ready)
        return 0;
    char e1[256], e2[256];
    const char *name = esc(im->name, e1, sizeof e1);
#ifndef TSDB_FUZZ_H
    if (im->server && !im->skip && (im->has_lossy || im->exact)) {
        uint32_t ver = im->cli ? tsdbc_server_version(im->cli) : 0;
        if (ver > 0 && ver < 17)
            return IFAIL(im, "series %s: server speaks protocol %u; importing %s requires protocol 17", name, ver,
                         im->has_lossy ? "a lossy series" : "--exact");
    }
    if (im->server && !im->skip && (im->has_summary_pol || im->has_summary_gran))
        return IFAIL(im, "series %s: importing REC_SUMMARY over --server is not supported; import into a local database directory",
                     name);
#endif
    /* §7.5: refuse REC_SUMMARY into an existing series without a matching summary policy BEFORE modifying anything. */
    if (im->apply && (im->has_summary_pol || im->has_summary_gran) && im->series_exists && !im->skip && im->db) {
        tsdb_summary_policy tpol = {0, 0};
        int64_t tlocked = 0;
        int rc = tsdb_series_summary(im->db, im->id, &tpol);
        if (rc != 0)
            return IFAIL(im, "series %s: reading target summary policy: %s", name, tsdb_strerror(rc));
        if ((rc = summary_db_locked_iv(im->db, im->id, &tlocked)) != 0)
            return IFAIL(im, "series %s: reading target summary interval: %s", name, tsdb_strerror(rc));
        int64_t eff_siv = im->sum_pol.interval_ms > 0 ? im->sum_pol.interval_ms : im->sum_locked_iv;
        if (tpol.interval_ms == 0 || (eff_siv > 0 && tpol.interval_ms != eff_siv) ||
            (tlocked > 0 && eff_siv > 0 && tlocked != eff_siv))
            return IFAIL(im,
                         "series %s: cannot import REC_SUMMARY into existing series without matching summary policy "
                         "(target interval %" PRId64 " ms, stream interval %" PRId64 " ms)",
                         name, tpol.interval_ms, eff_siv);
    }
    /* X5: in apply pass, check target lossy history BEFORE modifying retention, deleting, or writing any row.
     * For declared filter entries (A3), extend the checked range end to the stream's range end (`im->to`). */
    if (im->apply && im->has_lossy && im->series_exists && !im->skip && im_has_target(im)) {
        int64_t lo = im->from, hi = im->to;
        bool from_header = true;
        bool has_flt = false;
        for (size_t i = 0; i < im->lossy_n; i++)
            if (dump_mode_is_filter(im->lossy[i].mode))
                has_flt = true;
        if (im->have_spans && im->t_series < im->spans_n) {
            lo = im->spans[im->t_series].lo;
            hi = im->spans[im->t_series].hi;
            from_header = false;
            if (has_flt) {
                if (lo >= hi)
                    lo = im->from;
                if (im->to > hi)
                    hi = im->to;
            }
        }
        if (im_check_x5(im, lo, hi, from_header))
            return -1;
    }
    if (im->apply && !im->skip) {
        bool want_exact = im->has_lossy || im->exact;
        /* X6: flush the batch of previous whole series before changing btype, bexact, or starting a --replace. */
        bool mix_ok = dump_lossy_mutant("importbatchmix");
        if (im->n && (im->btype != im->type || (!mix_ok && im->bexact != want_exact) || im->replacing)) {
            if (im_insert(im))
                return -1;
        }
        int rc = 0;
#ifndef TSDB_FUZZ_H
        if (im->server) {
            if (!im->series_exists) {
                const char *path = im->vpath;
                if (im->has_lossy)
                    rc = cli_series_create_lossy_history(im, im->name, im->type, path[0] ? path : NULL, im->sflags,
                                                         im->lossy, im->lossy_n, &im->id);
                else
                    rc = cli_series_create(im, im->name, im->type, path[0] ? path : NULL, im->sflags, &im->id);
                if (rc != 0) {
                    tsdb_sid id;
                    if (rc == TSDB_ERR_INVALID && cli_series_lookup(im, im->name, &id) == 0) {
                        tsdb_type t;
                        if (cli_series_type(im, id, &t) == 0 && t != im->type)
                            return IFAIL(im, "series %s exists as %s; the stream has it as %s", name, type_name[t],
                                         type_name[im->type]);
                    }
                    if (rc == TSDB_ERR_NOTFOUND && path[0])
                        return IFAIL(im, "creating series %s in volume %s: %s", name, esc(path, e2, sizeof e2),
                                     tsdbc_strerror(rc));
                    return IFAIL(im, "creating series %s: %s", name, tsdbc_strerror(rc));
                }
                im->created = true;
                im->t_created++;
                if (im->keep && (rc = cli_set_retention(im, im->id, im->keep)) != 0)
                    return IFAIL(im, "series %s: setting its retention: %s", name, tsdbc_strerror(rc));
            }
            /* a batch sent to a cluster must name only one volume (server/tsdbd.c route_ids) */
            if (im->n && TSDB_SID_VOLUME(im->sid[0]) != TSDB_SID_VOLUME(im->id)) {
                if (im_insert(im))
                    return -1;
            }
        } else
#endif
        if (im->db) {
            if (!im->series_exists) {
                const char *path = im->vpath;
                uint32_t vol;
                if (path[0] && !is_volume(im->db, path) && (rc = tsdb_volume_add(im->db, path, &vol)) != 0)
                    return IFAIL(im, "series %s: adding volume %s: %s", name, esc(path, e2, sizeof e2),
                                 tsdb_strerror(rc));
                if (im->has_lossy)
                    rc = tsdb_series_create_lossy_history(im->db, im->name, im->type, path[0] ? path : NULL, im->sflags,
                                                          im->lossy, im->lossy_n, &im->id);
                else
                    rc = tsdb_series_create_ex(im->db, im->name, im->type, path[0] ? path : NULL, im->sflags, &im->id);
                if (rc != 0)
                    return IFAIL(im, "creating series %s: %s", name, tsdb_strerror(rc));
                im->created = true;
                im->t_created++;
                if (im->keep && (rc = tsdb_set_retention(im->db, im->id, im->keep)) != 0)
                    return IFAIL(im, "series %s: setting its retention: %s", name, tsdb_strerror(rc));
                if (im->has_summary_pol &&
                    (im->sum_pol.summarize_after_ms > 0 || im->sum_pol.interval_ms > 0 || im->sum_locked_iv > 0)) {
                    /* MUST-FIX 1: validate policy/partition_ms upfront, but defer activating summarize_after_ms > 0
                     * until im_end after all raw REC_CHUNK rows are written so moved horizons never reject raw tail. */
                    if ((rc = summary_db_validate_policy(im->db, im->id, &im->sum_pol, im->sum_locked_iv)) != 0)
                        return IFAIL(im, "series %s: incompatible summary policy for target volume: %s", name,
                                     tsdb_strerror(rc));
                    if (im->sum_pol.summarize_after_ms > 0 || im->sum_pol.interval_ms > 0)
                        im->sum_pol_pending = true;
                }
            } else if (im->replacing) {
                if (!im->no_retention && (rc = tsdb_set_retention(im->db, im->id, im->retention)) != 0)
                    return IFAIL(im, "series %s: setting its retention: %s", name, tsdb_strerror(rc));
            }
        }
        im->btype = im->type;
        im->bexact = want_exact;
        im->cur0 = im->n;
    }
    im->series_ready = true;
    return 0;
}

static int im_lossy(importer *im, cur *c)
{
    if (!im->in_series || im->series_ready || im->has_lossy)
        return IFAIL(im, "record %u (lossy settings) is out of place: the stream is damaged", im->seq);
    if (im->type != TSDB_FLOAT32 && im->type != TSDB_FLOAT64)
        return IFAIL(im, "record %u (lossy settings) on non-float series: the stream is damaged", im->seq);
    uint16_t count = take_u16(c);
    uint16_t rflags = take_u16(c);
    if (c->bad || (rflags & ~REC_LOSSY_F_MAXGAP) != 0 || count == 0 || count > TSDB_LOSSY_HISTORY_MAX)
        return IFAIL(im, "record %u (lossy settings) is damaged", im->seq);
    bool has_mg = (rflags & REC_LOSSY_F_MAXGAP) != 0;
    for (uint16_t i = 0; i < count; i++) {
        int64_t from_ts = (int64_t)take_u64(c);
        uint8_t mode = take_u8(c);
        int8_t exp = (int8_t)take_u8(c);
        uint16_t r1 = take_u16(c);
        uint32_t r2 = take_u32(c);
        uint64_t bb = take_u64(c);
        int64_t mg = has_mg ? (int64_t)take_u64(c) : 0;
        double band = 0.0;
        memcpy(&band, &bb, 8);
        if (c->bad || r1 != 0 || r2 != 0)
            return IFAIL(im, "record %u (lossy settings) is damaged", im->seq);
        if (!has_mg && dump_mode_is_filter((tsdb_lossy_mode)mode))
            return IFAIL(im, "record %u (lossy settings) is damaged", im->seq);
        tsdb_lossy e = {.mode = (tsdb_lossy_mode)mode, .exp = exp, .band = band, .from_ts = from_ts, .max_gap_ms = mg};
        if (!dump_lossy_entry_valid(im->type, &e) || (i > 0 && from_ts <= im->lossy[i - 1].from_ts))
            return IFAIL(im, "record %u (lossy settings) is damaged", im->seq);
        im->lossy[i] = e;
    }
    if (c->bad || c->p != c->end)
        return IFAIL(im, "record %u (lossy settings) is damaged", im->seq);
    im->lossy_n = count;
    im->has_lossy = true;
    return 0;
}

static bool sum_iv_valid(int64_t iv)
{
    return iv >= TSDB_SUMMARY_MIN_INTERVAL_MS && iv <= TSDB_SUMMARY_MAX_INTERVAL_MS && 86400000LL % iv == 0;
}

static bool imp_sum_spans_hit(const imp_sum_span *sp, size_t n, int64_t ts)
{
    size_t lo = 0, hi = n;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if (sp[mid].hi <= ts)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < n && ts >= sp[lo].lo && ts < sp[lo].hi;
}

static int im_summary(importer *im, cur *c)
{
    char e[256];
    if (!im->in_series)
        return IFAIL(im, "record %u (summary) is out of place: the stream is damaged", im->seq);
    if (!lossy_summary_type_ok(im->type))
        return IFAIL(im, "record %u (summary) on unsupported series type: the stream is damaged", im->seq);
    uint8_t sub = take_u8(c);
    uint8_t ver = take_u8(c);
    uint16_t rsv = take_u16(c);
    if (c->bad || ver != REC_SUMMARY_VER || rsv != 0)
        return IFAIL(im, "record %u (summary) is damaged", im->seq);
    if (sub == REC_SUMMARY_SUB_POLICY) {
        if (im->series_ready || im->has_summary_pol || im->has_summary_gran || im->s_chunks > 0)
            return IFAIL(im, "record %u (summary policy) is out of place: the stream is damaged", im->seq);
        int64_t after = (int64_t)take_u64(c);
        int64_t iv = (int64_t)take_u64(c);
        int64_t liv = (int64_t)take_u64(c);
        if (c->bad || c->p != c->end || after < 0 || iv < 0 || liv < 0)
            return IFAIL(im, "record %u (summary policy) is damaged", im->seq);
        if (after == 0 && iv == 0 && liv == 0)
            return IFAIL(im, "record %u (summary policy) is empty: the stream is damaged", im->seq);
        if ((after > 0) != (iv > 0))
            return IFAIL(im, "record %u (summary policy) is damaged", im->seq);
        if (iv > 0) {
            int64_t min_h = lossy_summary_min_horizon_ms();
            if (!sum_iv_valid(iv) || after < min_h || after < iv)
                return IFAIL(im, "record %u (summary policy) has invalid horizon or interval", im->seq);
        }
        if (liv > 0 && (!sum_iv_valid(liv) || (iv > 0 && liv != iv)))
            return IFAIL(im, "record %u (summary policy) has invalid locked interval", im->seq);
        im->has_summary_pol = true;
        im->sum_pol = (tsdb_summary_policy){after, iv};
        im->sum_locked_iv = liv;
        return 0;
    }
    if (sub != REC_SUMMARY_SUB_GRANULES)
        return IFAIL(im, "record %u (summary) has unknown subkind %u: import it with a newer tsdb", im->seq, sub);
    if (im->s_chunks > 0)
        return IFAIL(im, "record %u (summary granules) follows raw rows: the stream is damaged", im->seq);
    if (!im->has_summary_pol || (im->sum_pol.interval_ms <= 0 && im->sum_locked_iv <= 0))
        return IFAIL(im, "record %u (summary granules) has no preceding summary policy with interval", im->seq);
    uint32_t count = take_u32(c);
    if (c->bad || count == 0 || count > DUMP_SUMMARY_BATCH_MAX ||
        (size_t)(c->end - c->p) != (size_t)count * REC_SUMMARY_GRAN_BYTES)
        return IFAIL(im, "record %u (summary granules) is damaged", im->seq);
    granule *gs = calloc(count, sizeof *gs);
    if (!gs)
        return IFAIL(im, "out of memory");
    bool is_flt = (im->type == TSDB_FLOAT32 || im->type == TSDB_FLOAT64);
    int64_t eff_iv = im->sum_pol.interval_ms > 0 ? im->sum_pol.interval_ms : im->sum_locked_iv;
    for (uint32_t i = 0; i < count; i++) {
        granule *g = &gs[i];
        g->ts_min = (int64_t)take_u64(c);
        g->ts_max = (int64_t)take_u64(c);
        g->count = take_u32(c);
        g->nulls = take_u32(c);
        uint64_t mn = take_u64(c);
        uint64_t mx = take_u64(c);
        uint64_t slo = take_u64(c);
        int64_t shi = (int64_t)take_u64(c);
        uint64_t m2 = take_u64(c);
        uint64_t sq1 = take_u64(c);
        uint64_t sq2 = take_u64(c);
        uint64_t twf = take_u64(c);
        uint64_t twl = take_u64(c);
        uint64_t tws = take_u64(c);
        uint64_t twln = take_u64(c);
        g->tw_step_ms = take_u64(c);
        g->tw_lin_ms = take_u64(c);
        g->tw_gap = take_u32(c);
        g->tw_flags = take_u32(c);
        g->sum_first_bits = take_u64(c);
        g->sum_last_bits = take_u64(c);
        g->sum_lnn_delta = take_u64(c);
        g->sum_lnn_bits = take_u64(c);
        if (is_flt) {
            if (shi != 0 || sq1 != 0 || sq2 != 0) {
                free(gs);
                return IFAIL(im, "record %u (summary granules) has non-zero integer fields on float series", im->seq);
            }
            memcpy(&g->fmin, &mn, 8);
            memcpy(&g->fmax, &mx, 8);
            memcpy(&g->fsum, &slo, 8);
            memcpy(&g->fm2, &m2, 8);
        } else {
            g->imin = (int64_t)mn;
            g->imax = (int64_t)mx;
            g->isum_lo = slo;
            g->isum_hi = shi;
            g->isq0 = m2;
            g->isq1 = sq1;
            g->isq2 = sq2;
        }
        memcpy(&g->tw_first, &twf, 8);
        memcpy(&g->tw_last, &twl, 8);
        memcpy(&g->tw_step, &tws, 8);
        memcpy(&g->tw_lin, &twln, 8);
        if (c->bad || !granule_summary_valid(g) || g->ts_min < im->from || g->ts_max >= im->to ||
            g->ts_max >= INT64_MAX) {
            free(gs);
            return IFAIL(im, "record %u (summary granules) has an invalid granule", im->seq);
        }
        if (im->has_summary_gran && g->ts_min <= im->sum_last_ts_max) {
            free(gs);
            return IFAIL(im, "record %u (summary granules): granules overlap or are out of order", im->seq);
        }
        if (eff_iv > 0 && summary_iv_start(g->ts_min, eff_iv) != summary_iv_start(g->ts_max, eff_iv)) {
            free(gs);
            return IFAIL(im, "record %u (summary granules): granule crosses summary interval boundary", im->seq);
        }
        int64_t sp_lo = eff_iv > 0 ? summary_iv_start(g->ts_min, eff_iv) : g->ts_min;
        int64_t sp_hi = eff_iv > 0 ? summary_iv_end(g->ts_max, eff_iv) : sat_add(g->ts_max, 1);
        if (im->sum_spans_n > 0 && sp_lo < im->sum_spans[im->sum_spans_n - 1].hi) {
            free(gs);
            return IFAIL(im, "record %u (summary granules): granules overlap summary intervals", im->seq);
        }
        if (im->sum_spans_n == im->sum_spans_cap) {
            size_t nc = im->sum_spans_cap ? im->sum_spans_cap * 2 : 16;
            imp_sum_span *ns = realloc(im->sum_spans, nc * sizeof *ns);
            if (!ns) {
                free(gs);
                return IFAIL(im, "out of memory");
            }
            im->sum_spans = ns;
            im->sum_spans_cap = nc;
        }
        im->sum_spans[im->sum_spans_n++] = (imp_sum_span){sp_lo, sp_hi};
        im->sum_last_ts_max = g->ts_max;
        im->has_summary_gran = true;
    }
    if (c->bad || c->p != c->end) {
        free(gs);
        return IFAIL(im, "record %u (summary granules) is damaged", im->seq);
    }
    if (im->apply && !im->skip) {
        if (!im->series_ready && im_series_prepare(im)) {
            free(gs);
            return -1;
        }
        if (im->replacing && !im->deleted && im->db) {
            int rc = tsdb_delete_range(im->db, im->id, im->from, im->to);
            if (rc != 0) {
                free(gs);
                return IFAIL(im, "series %s: deleting existing range for --replace: %s", esc(im->name, e, sizeof e),
                             tsdb_strerror(rc));
            }
            im->deleted = true;
        }
        if (im->db) {
            int rc = summary_db_import(im->db, im->id, im->sum_locked_iv, gs, count);
            if (rc != 0) {
                free(gs);
                return IFAIL(im, "series %s: importing summary granules: %s", esc(im->name, e, sizeof e),
                             tsdb_strerror(rc));
            }
        }
    }
    free(gs);
    return 0;
}

static int im_series(importer *im, cur *c)
{
    char e1[256];
    uint32_t nl = take_u32(c);
    take_str(c, nl, &im->name);
    uint32_t pl = c->bad ? 0 : take_u32(c);
    take_str(c, pl, &im->path);
    uint8_t type = take_u8(c);
    im->retention = (int64_t)take_u64(c);
    /* Pre-v0.12 streams omit the flags byte and carry last-write-wins (UNIQUE_TS) series. */
    uint8_t sflags = (c->p < c->end) ? take_u8(c) : (type == TSDB_COUNTER ? 0 : (uint8_t)TSDB_SERIES_UNIQUE_TS);
    if (c->bad || !im->name[0] || type > TSDB_COUNTER || im->retention < 0 ||
        (sflags & ~TSDB_SERIES_UNIQUE_TS) != 0 || (type == TSDB_COUNTER && (sflags & TSDB_SERIES_UNIQUE_TS)))
        return IFAIL(im, "record %u (a series) is damaged", im->seq);
    im->sflags = sflags;
    if (im->path[0] && im->path[0] != '/' && !vname_cluster_valid(im->path))
        return IFAIL(im, "record %u (a series) is damaged: volume path %s is not absolute", im->seq,
                     esc(im->path, e1, sizeof e1));
    const char *name = esc(im->name, e1, sizeof e1);
    int seen = name_seen(im, im->name);
    if (seen < 0)
        return IFAIL(im, "out of memory");
    if (seen)
        return IFAIL(im, "the stream holds series %s twice: it is damaged", name);
    /* X3: nothing of the target or batch changes at REC_SERIES; lookup and read-only checks only. */
    im->type = (tsdb_type)type;
    im->cur0 = im->n;
    im->in_series = true;
    im->series_ready = false;
    im->series_exists = false;
    im->has_lossy = false;
    im->lossy_n = 0;
    im->has_summary_pol = false;
    im->has_summary_gran = false;
    im->sum_pol_pending = false;
    im->sum_pol = (tsdb_summary_policy){0, 0};
    im->sum_locked_iv = 0;
    im->sum_last_ts_max = INT64_MIN;
    im->sum_spans_n = 0;
    im->skip = im->created = im->written = im->any_rows = im->replacing = im->deleted = false;
    im->first_ts = im->last_ts = 0;
    im->s_rows = im->s_nulls = im->s_expired = 0;
    im->s_chunks = 0;
    im->keep = im->no_retention ? 0 : im->retention;
    codes_clear(im);
#ifndef TSDB_FUZZ_H
    if (im->server) {
        if (im_volume(im, name))
            return -1;
        tsdb_sid id;
        int rc = cli_series_lookup(im, im->name, &id);
        if (rc == 0) {
            tsdb_type t;
            if ((rc = cli_series_type(im, id, &t)) != 0)
                return IFAIL(im, "series %s: %s", name, tsdbc_strerror(rc));
            if (t != im->type)
                return IFAIL(im, "series %s exists as %s; the stream has it as %s", name, type_name[t],
                             type_name[im->type]);
            if (im->existing == EXIST_ERROR)
                return IFAIL(im, "series %s exists; pass --merge (also to resume an interrupted import) or "
                                 "--skip-existing (leaves it as it is, also when an interrupted import left it "
                                 "empty)", name);
            im->series_exists = true;
            im->id = id;
            im->skip = im->existing == EXIST_SKIP;
            if (im->skip) {
                im->keep = 0;
            } else { /* EXIST_MERGE */
                int64_t keep = 0;
                im->keep = cli_get_retention(im, id, &keep) == 0 ? keep : 0;
            }
            return 0;
        }
        if (rc != TSDB_ERR_NOTFOUND)
            return IFAIL(im, "series %s: %s", name, tsdbc_strerror(rc));
        return 0;
    }
#endif
    if (!im->db)
        return im_volume(im, name);

    tsdb_sid id;
    int rc = tsdb_series_lookup(im->db, im->name, &id);
    if (rc == 0) {
        tsdb_type t;
        if ((rc = tsdb_series_type(im->db, id, &t)) != 0)
            return IFAIL(im, "series %s: %s", name, tsdb_strerror(rc));
        if (t != im->type)
            return IFAIL(im, "series %s exists as %s; the stream has it as %s", name, type_name[t],
                         type_name[im->type]);
        if (im->existing == EXIST_ERROR)
            return IFAIL(im, "series %s exists; pass --skip-existing, --merge or --replace", name);
        im->series_exists = true;
        im->id = id;
        im->skip = im->existing == EXIST_SKIP;
        if (im->skip) {
            im->keep = 0;
        } else if (im->existing == EXIST_MERGE) {
            int64_t keep = 0;
            im->keep = tsdb_get_retention(im->db, id, &keep) == 0 ? keep : 0;
        } else {
            im->replacing = true;
        }
        return 0;
    }
    if (rc != TSDB_ERR_NOTFOUND)
        return IFAIL(im, "series %s: %s", name, tsdb_strerror(rc));
    return im_volume(im, name);
}

static int im_states(importer *im, cur *c)
{
    char e[256];
    if (!im->in_series || im->type != TSDB_STATE)
        return IFAIL(im, "record %u (state names) is out of place: the stream is damaged", im->seq);
    if (!im->series_ready && im_series_prepare(im))
        return -1;
    uint32_t count = take_u32(c);
    char *name = NULL;
    for (uint32_t i = 0; i < count && !c->bad; i++) {
        uint32_t code = take_u32(c), len = take_u32(c);
        if (c->bad || !take_str(c, len, &name) || code == 0 || !name[0])
            break;
        uint32_t *slot = code_slot_of(im, code, true);
        if (!slot) {
            free(name);
            return IFAIL(im, "out of memory");
        }
        if (*slot) {
            free(name);
            return IFAIL(im, "record %u names state code %u twice: the stream is damaged", im->seq, code);
        }
        uint32_t target = 1; /* the verifying pass only notes that the code is named */
        int rc;
        if (im->apply && !im->skip) {
#ifndef TSDB_FUZZ_H
            if (im->server)
                rc = cli_state(im, im->id, name, &target);
            else
#endif
                rc = tsdb_state(im->db, im->id, name, &target);
            if (rc != 0) {
                const char *msg =
#ifndef TSDB_FUZZ_H
                    im->server ? tsdbc_strerror(rc) :
#endif
                            tsdb_strerror(rc);
                (void)IFAIL(im, "state %s: %s", esc(name, e, sizeof e), msg);
                free(name);
                return -1;
            }
        }
        *slot = target;
    }
    free(name);
    if (c->bad || c->p != c->end)
        return IFAIL(im, "record %u (state names) is damaged", im->seq);
    return 0;
}

static int im_chunk(importer *im, cur *c)
{
    if (!im->in_series)
        return IFAIL(im, "record %u (rows) is outside a series: the stream is damaged", im->seq);
    if (!im->series_ready && im_series_prepare(im))
        return -1;
    uint32_t rows = take_u32(c), raw_len = take_u32(c);
    uint8_t comp = take_u8(c);
    unsigned w = dump_type_width[im->type];
    if (c->bad || rows == 0 || rows > DUMP_CHUNK_MAX || raw_len > 1 + (size_t)rows * (10 + w + 1))
        return IFAIL(im, "record %u (rows) is damaged", im->seq);
    const uint8_t *raw;
    if (comp == COMP_ZSTD) {
        buf_need(&im->raw, raw_len);
        size_t z = ZSTD_decompressDCtx(im->zd, im->raw.p, raw_len, c->p, (size_t)(c->end - c->p));
        if (ZSTD_isError(z) || z != raw_len)
            return IFAIL(im, "record %u (rows) does not decompress: the stream is damaged", im->seq);
        raw = im->raw.p;
    } else if (comp == COMP_NONE) {
        if ((size_t)(c->end - c->p) != raw_len)
            return IFAIL(im, "record %u (rows) is damaged", im->seq);
        raw = c->p;
    } else {
        return IFAIL(im, "record %u uses compression %u, which this tsdb does not know: import it with a newer tsdb",
                     im->seq, comp);
    }
    cur r = {raw, raw + raw_len, false};
    uint8_t flags = take_u8(&r);
    if (flags & ~CHUNK_F_NULLS)
        return IFAIL(im, "record %u (rows) uses features this tsdb does not know: import it with a newer tsdb",
                     im->seq);
    bool write = im->apply && !im->skip;
    /* make room in the batch (only when writing; verifying/skipped series must not touch the batch buffers) */
    if (write && im->n + rows > im->batch_rows && im_insert(im))
        return -1;
    int64_t *ts = write ? im->ts + im->n : NULL;
    int64_t prev_t = im->last_ts;
    int64_t cutoff = im->keep ? im->now_ms - im->keep : INT64_MIN;
    uint64_t z, expired = 0;
    bool strict_ts = im->type == TSDB_COUNTER || (im->sflags & TSDB_SERIES_UNIQUE_TS) != 0;
    for (uint32_t i = 0; i < rows; i++) {
        if (!take_varint(&r, &z))
            return IFAIL(im, "record %u (rows) is damaged", im->seq);
        int64_t t = i == 0 ? (int64_t)(z >> 1) ^ -(int64_t)(z & 1) : (int64_t)((uint64_t)prev_t + z);
        bool bad_order = i ? (strict_ts ? (z == 0 || t <= prev_t) : (t < prev_t))
                           : (im->any_rows && (strict_ts ? t <= im->last_ts : t < im->last_ts));
        if (bad_order || t < im->from || t >= im->to || t == TSDB_TS_MAX)
            return IFAIL(im, "record %u (rows): times out of order or out of range: the stream is damaged", im->seq);
        if (im->has_summary_gran && imp_sum_spans_hit(im->sum_spans, im->sum_spans_n, t))
            return IFAIL(im, "record %u (rows): raw rows overlap summary granules: the stream is damaged", im->seq);
        if (i == 0 && !im->any_rows)
            im->first_ts = t;
        if (write)
            ts[i] = t;
        prev_t = t;
        expired += t < cutoff;
    }
    im->any_rows = true;
    im->last_ts = prev_t;
    const uint8_t *planes = take(&r, (size_t)rows * w);
    const uint8_t *bits = flags & CHUNK_F_NULLS ? take(&r, (rows + 7) / 8) : NULL;
    if (r.bad || r.p != r.end)
        return IFAIL(im, "record %u (rows) is damaged", im->seq);
    uint8_t *val = write ? im->val + im->n * w : NULL;
    if (write) {
        for (unsigned k = 0; k < w; k++)
            for (uint32_t i = 0; i < rows; i++)
                val[(size_t)i * w + k] = planes[(size_t)k * rows + i];
    }
    uint64_t nulls = 0;
    for (uint32_t i = 0; i < rows; i++) {
        bool ok = !bits || (bits[i >> 3] >> (i & 7) & 1);
        if (write) {
            size_t d = im->n + i;
            if (d % 8 == 0)
                im->valid[d >> 3] = 0;
            if (ok)
                im->valid[d >> 3] |= (uint8_t)(1u << (d & 7));
            else
                im->valid[d >> 3] &= (uint8_t)~(1u << (d & 7));
            im->sid[d] = im->id;
        }
        if (!ok) {
            nulls++;
            continue;
        }
        uint8_t tmp[8];
        uint8_t *v;
        if (write) {
            v = val + (size_t)i * w;
        } else {
            for (unsigned k = 0; k < w; k++)
                tmp[k] = planes[(size_t)k * rows + i];
            v = tmp;
        }
        uint32_t u32, *slot;
        uint64_t u64;
        bool bad = false;
        switch (im->type) {
        case TSDB_FLOAT32:
            memcpy(&u32, v, 4);
            bad = u32 == TSDB_NULL_F32_BITS;
            break;
        case TSDB_FLOAT64:
            memcpy(&u64, v, 8);
            bad = u64 == TSDB_NULL_F64_BITS;
            break;
        case TSDB_INT64:
        case TSDB_COUNTER:
            memcpy(&u64, v, 8);
            bad = u64 == (uint64_t)INT64_MIN;
            break;
        case TSDB_BOOL:
            bad = *v > 1;
            break;
        case TSDB_STATE:
            memcpy(&u32, v, 4);
            if (u32 == 0 || !(slot = code_slot_of(im, u32, false)))
                return IFAIL(im, "record %u (rows) has a state code without a name: the stream is damaged",
                             im->seq);
            if (write)
                memcpy(v, slot, 4);
            break;
        }
        if (bad)
            return IFAIL(im, "record %u (rows) holds a value reserved for null: the stream is damaged", im->seq);
    }
    /* the values were copied in the stream's byte order, little-endian, which is the host's (x86-64, arm64) */
    im->s_rows += rows;
    im->s_nulls += nulls;
    im->s_expired += expired;
    im->s_chunks++;
    if (!write)
        return 0; /* checked; nothing to write */
    if (nulls)
        im->nulls = true;
    im->n += rows;
    if (im->n >= im->batch_rows)
        return im_insert(im);
    return 0;
}

static int im_end(importer *im, cur *c)
{
    char e[256];
    if (!im->in_series)
        return IFAIL(im, "record %u (end of series) is out of place: the stream is damaged", im->seq);
    if (!im->series_ready && im_series_prepare(im))
        return -1;
    uint64_t rows = take_u64(c), nulls = take_u64(c);
    uint32_t chunks = take_u32(c);
    if (c->bad || c->p != c->end || rows != im->s_rows || nulls != im->s_nulls || chunks != im->s_chunks)
        return IFAIL(im, "series %s: the stream says %" PRIu64 " rows, %" PRIu64 " nulls in %u chunks, but holds %"
                         PRIu64 ", %" PRIu64 " in %u: it is damaged", esc(im->name, e, sizeof e), rows, nulls,
                     chunks, im->s_rows, im->s_nulls, im->s_chunks);
    if (!im->apply) {
        if (im->spans_n == im->spans_cap) {
            size_t nc = im->spans_cap ? im->spans_cap * 2 : 64;
            series_span *ns = realloc(im->spans, nc * sizeof *ns);
            if (!ns)
                return IFAIL(im, "out of memory");
            im->spans = ns;
            im->spans_cap = nc;
        }
        int64_t slo = im->any_rows ? im->first_ts : 0;
        int64_t shi = im->any_rows ? im->last_ts + 1 : 0;
        im->spans[im->spans_n++] = (series_span){slo, shi};
        if (im->has_lossy && im->series_exists && !im->skip && im_has_target(im)) {
            if (im_check_x5(im, slo, shi, false))
                return -1;
        }
    }
    if (im->apply && im->replacing && !im->deleted) { /* the whole series in one batch: replaced atomically */
        tsdb_values v = {im->type, im->val + im->cur0 * dump_type_width[im->type], NULL};
        if (im->nulls) /* cur0 is 0 here: the batch was written before the series began */
            v.valid = im->valid;
        uint32_t wf = (im->bexact && !dump_lossy_mutant("importreplaceround")) ? TSDB_WRITE_EXACT : 0;
        int rc = tsdb_replace_range_ex(im->db, im->id, im->from, im->to, im->ts + im->cur0, &v, im->n - im->cur0, wf);
        if (rc)
            return IFAIL(im, "series %s: replacing its values: %s", esc(im->name, e, sizeof e), tsdb_strerror(rc));
        im->t_written_rows += im->n - im->cur0;
        im->n = im->cur0;
        im->nulls = false;
    }
    if (im->apply && !im->skip && im->db && im->sum_pol_pending) {
        /* Flush this series' raw rows BEFORE activating summarize_after_ms > 0 (MUST-FIX 1). */
        if (im->n > im->cur0 && im_insert(im))
            return -1;
        int rc = tsdb_series_set_summary(im->db, im->id, &im->sum_pol);
        if (rc != 0)
            return IFAIL(im, "series %s: setting its summary policy: %s", esc(im->name, e, sizeof e),
                         tsdb_strerror(rc));
        im->sum_pol_pending = false;
    }
    if (im->report && im->s_expired) {
        if (im->t_expired_series < 20)
            fprintf(stderr, "tsdb: import: warning: series %s: %" PRIu64 " of its %" PRIu64 " rows are older than "
                            "its retention (%" PRId64 " ms) and will not be visible (--no-retention imports them "
                            "without the stream's retention)\n", esc(im->name, e, sizeof e), im->s_expired, rows,
                    im->keep);
        im->t_expired_series++;
        im->t_expired += im->s_expired;
    }
    im->in_series = false;
    im->cur0 = im->n; /* the series is whole: its rows in the batch may be written with the next ones */
    im->t_series++;
    im->t_rows += rows;
    if (im->skip) {
        im->t_skipped++;
        im->t_skipped_rows += rows;
    }
#ifndef TSDB_FUZZ_H
    net_progress(im);
#endif
    return 0;
}

/* One pass over the stream (after its magic, when magic_read). */
static int im_pass(importer *im, bool magic_read)
{
    char e[256];
    if (im_header(im, magic_read))
        return -1;
    im->seq = 0;
    im->in_series = false;
    im->series_ready = false;
    im->series_exists = false;
    im->has_lossy = false;
    im->lossy_n = 0;
    im->has_summary_pol = false;
    im->has_summary_gran = false;
    im->sum_pol_pending = false;
    im->sum_pol = (tsdb_summary_policy){0, 0};
    im->sum_locked_iv = 0;
    im->sum_last_ts_max = INT64_MIN;
    im->sum_spans_n = 0;
    im->n = im->cur0 = 0;
    im->bexact = false;
    im->nulls = false;
    if (!im->apply)
        im->spans_n = 0;
    im->names_n = 0;
    if (im->names)
        memset(im->names, 0, im->names_cap * sizeof *im->names);
    im->t_series = im->t_rows = im->t_created = im->t_skipped = im->t_skipped_rows = im->t_written_rows = 0;
    im->t_expired = im->t_expired_series = 0;
    im->trailer_series = im->trailer_rows = 0;
    im->have_trailer = false;
    im->write_failed = false;
    for (;;) {
        uint8_t h[16];
        if (im_read(im, h, 16, "a record header"))
            return -1;
        uint32_t len = get_u32(h + 4), seq = get_u32(h + 8);
        if (len > DUMP_PAYLOAD_MAX)
            return IFAIL(im, "record %u at byte %" PRIu64 " is damaged (length %u)", im->seq, im->off - 16, len);
        buf_need(&im->rec, len);
        if (im_read(im, im->rec.p, len, "a record"))
            return -1;
        if (crc32c(crc32c(0, h, 12), im->rec.p, len) != get_u32(h + 12))
            return IFAIL(im, "record %u at byte %" PRIu64 " fails its checksum: the stream is damaged", im->seq,
                         im->off - 16 - len);
        if (seq != im->seq || h[2] || h[3])
            return IFAIL(im, "record %u at byte %" PRIu64 " is out of sequence: the stream is damaged", im->seq,
                         im->off - 16 - len);
        if (h[1] & ~REC_F_OPTIONAL)
            return IFAIL(im, "record %u uses features this tsdb does not know (flags %#x): import it with a newer "
                             "tsdb", im->seq, h[1]);
        cur c = {im->rec.p, im->rec.p + len, false};
        int rc = 0;
        switch (h[0]) {
        case REC_SERIES:
            if (im->in_series)
                return IFAIL(im, "series %s has no end record: the stream is damaged", esc(im->name, e, sizeof e));
            rc = im_series(im, &c);
            break;
        case REC_LOSSY:
            rc = im_lossy(im, &c);
            break;
        case REC_SUMMARY:
            if (h[1] & REC_F_OPTIONAL)
                return IFAIL(im, "record %u (summary) must not be marked optional: the stream is damaged", im->seq);
            rc = im_summary(im, &c);
            break;
        case REC_STATES:
            rc = im_states(im, &c);
            break;
        case REC_CHUNK:
            rc = im_chunk(im, &c);
            break;
        case REC_END:
            rc = im_end(im, &c);
            break;
        case REC_TRAILER: {
            uint64_t series = take_u64(&c), rows = take_u64(&c), records = take_u64(&c);
            if (im->in_series)
                return IFAIL(im, "series %s has no end record: the stream is damaged", esc(im->name, e, sizeof e));
            if (c.bad || series != im->t_series || rows != im->t_rows || records != im->seq)
                return IFAIL(im, "the trailer does not match the stream (%" PRIu64 " series, %" PRIu64
                                 " rows): it is damaged", series, rows);
            if (fgetc(im->in) != EOF)
                return IFAIL(im, "bytes follow the trailer at byte %" PRIu64 ": the stream is damaged", im->off);
            im->trailer_series = series;
            im->trailer_rows = rows;
            im->have_trailer = true;
            return im_insert(im);
        }
        default:
            if (!(h[1] & REC_F_OPTIONAL))
                return IFAIL(im, "record %u has kind %u, which this tsdb does not know: import it with a newer tsdb "
                                 "(the stream was written by tsdb %s)", im->seq, h[0],
                             esc(im->src_version, e, sizeof e));
        }
        if (rc)
            return -1;
        im->seq++;
    }
}

static void import_usage(void)
{
    fprintf(stderr, "usage: tsdb <dir> import [FILE|-] [--skip-existing|--merge|--replace] [--volume OLD=NEW]... "
                    "[--volume-root OLD=NEW]... [--create-volumes] [--no-retention] [--no-verify] [--exact] "
                    "[--batch-rows N]\n"
                    "       tsdb import --server HOST:PORT[,HOST:PORT...] [--login USER --password-file F] [FILE|-]\n"
                    "                   [--volume OLD=NAME]... [--skip-existing|--merge] [--no-retention] "
                    "[--no-verify] [--exact] [--batch-rows N]\n"
                    "       tsdb [<dir>] import --check [FILE|-]\n");
    exit(2);
}

/* The CSV import reads the input from its start: the bytes read to look for the magic come first. */
typedef struct prefixed {
    FILE *f;
    uint8_t head[16];
    size_t n, pos;
} prefixed;

static ssize_t prefixed_read(void *arg, char *out, size_t len)
{
    prefixed *p = arg;
    if (p->pos < p->n) {
        size_t k = p->n - p->pos < len ? p->n - p->pos : len;
        memcpy(out, p->head + p->pos, k);
        p->pos += k;
        return (ssize_t)k;
    }
    size_t k = fread(out, 1, len, p->f);
    return k == 0 && ferror(p->f) ? -1 : (ssize_t)k;
}

static int prefixed_close(void *arg)
{
    prefixed *p = arg;
    int rc = p->f != stdin ? fclose(p->f) : 0;
    free(p);
    return rc;
}

#ifdef __APPLE__ /* no fopencookie: funopen, with int lengths */
static int prefixed_read_bsd(void *arg, char *out, int len) { return (int)prefixed_read(arg, out, (size_t)len); }
static FILE *prefixed_open(prefixed *p) { return funopen(p, prefixed_read_bsd, NULL, NULL, prefixed_close); }
#else
static FILE *prefixed_open(prefixed *p)
{
    return fopencookie(p, "r", (cookie_io_functions_t){.read = prefixed_read, .close = prefixed_close});
}
#endif

/* The target does not exist yet or is an empty directory. */
static bool dir_is_new(const char *dir)
{
    DIR *d = opendir(dir);
    if (!d)
        return errno == ENOENT;
    struct dirent *e;
    bool empty = true;
    while (empty && (e = readdir(d)))
        empty = strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0;
    closedir(d);
    return empty;
}

/* The target must be missing, an empty directory or a database (its ID or META): tsdb_open would otherwise make a
 * database among the files of a directory that is no database, and leave its files mixed with them. 0, or -1 said
 * why. Checked before anything is written; a directory filled after this is still caught by the rename at the end,
 * which does not replace a non-empty directory. */
static int target_check(const char *dir)
{
    char e[256];
    DIR *d = opendir(dir);
    if (!d)
        return 0; /* missing, or no directory: the open says why */
    int fd = dirfd(d);
    bool db = faccessat(fd, "ID", F_OK, AT_SYMLINK_NOFOLLOW) == 0 ||
              faccessat(fd, "META", F_OK, AT_SYMLINK_NOFOLLOW) == 0;
    struct dirent *de;
    bool empty = true;
    while (!db && empty && (de = readdir(d)))
        empty = strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0;
    closedir(d);
    if (db || empty)
        return 0;
    fprintf(stderr, "tsdb: import: %s is not empty and holds no database: import into a new or empty directory, or "
                    "into an existing database\n", esc(dir, e, sizeof e));
    return -1;
}

/* A new database is built in a sibling directory, <target>.importing-<pid>, and renamed to <target> only once all
 * of it is on disk: an interrupted import (a kill, a crash, a power loss, an error) leaves nothing under the
 * target's name. A sibling left behind is reported by the next import into the target. Volumes are named by
 * absolute path in VOLUMES and know the database by its ID (ROOT_ID), so renaming the root does not move or detach
 * them. An empty target directory is replaced by the rename (rename(2) allows that), unless it is a mount point. */
typedef struct {
    bool on;
    char parent[PATH_MAX], stage[PATH_MAX + 64];
} staging;

#define STAGE_SUFFIX ".importing-"

/* Names the volumes a left-behind sibling lists in its VOLUMES ("<check> <path>" per line). */
static void stage_volumes(const char *stage)
{
    char f[2 * PATH_MAX + 16], line[PATH_MAX + 32], e[256];
    snprintf(f, sizeof f, "%s/VOLUMES", stage);
    FILE *v = fopen(f, "r");
    while (v && fgets(line, sizeof line, v)) {
        char *sp = strchr(line, ' '), *nl = strchr(line, '\n');
        if (sp && nl && sp[1] == '/') {
            *nl = 0;
            /* a sibling left by a kill cannot tell a directory the import made from one that was there before */
            fprintf(stderr, "tsdb: import: it added volume %s: remove the tsdb files it wrote there (or the "
                            "directory, if the import made it)\n", esc(sp + 1, e, sizeof e));
        }
    }
    if (v)
        fclose(v);
}

static bool fsync_dir(const char *p)
{
    char e[256];
    int fd = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    bool ok = fd >= 0 && tsdb_fsync(fd) == 0;
    int err = errno;
    if (!ok)
        fprintf(stderr, "tsdb: import: fsync %s: %s\n", esc(p, e, sizeof e), strerror(err));
    if (fd >= 0)
        close(fd);
    return ok;
}

/* Plans a new database in a sibling and makes the sibling: 1 staged (st filled in, im->final set), 0 built in
 * place (the target is "/", "." or "..", or an empty directory that cannot be replaced: a mount point, a parent
 * that is not writable), -1 refused (said why). */
static int stage_make(const char *dir, staging *st, importer *im)
{
    char d[PATH_MAX], e[256], e2[256];
    if (snprintf(d, sizeof d, "%s", dir) >= (int)sizeof d)
        return 0;
    size_t n = strlen(d);
    while (n > 1 && d[n - 1] == '/')
        d[--n] = 0;
    char *slash = strrchr(d, '/');
    const char *base = slash ? slash + 1 : d;
    if (!base[0] || strcmp(base, ".") == 0 || strcmp(base, "..") == 0)
        return 0;
    snprintf(st->parent, sizeof st->parent, "%.*s", slash ? (int)(slash - d) + (slash == d) : 1, slash ? d : ".");
    struct stat ts, ps;
    bool exists = stat(dir, &ts) == 0;
    if (stat(st->parent, &ps) != 0) {
        fprintf(stderr, "tsdb: import: %s: %s\n", esc(st->parent, e, sizeof e), strerror(errno));
        return -1;
    }
    if (exists && ts.st_dev != ps.st_dev)
        return 0;
    char pc[PATH_MAX];
    if (!realpath(st->parent, pc)) {
        fprintf(stderr, "tsdb: import: %s: %s\n", esc(st->parent, e, sizeof e), strerror(errno));
        return -1;
    }
    if (snprintf(im->final, sizeof im->final, "%s/%s", strcmp(pc, "/") ? pc : "", base) >= (int)sizeof im->final) {
        im->final[0] = 0;
        return 0;
    }
    DIR *pd = opendir(st->parent);
    struct dirent *de;
    size_t bl = strlen(base);
    while (pd && (de = readdir(pd))) {
        if (strncmp(de->d_name, base, bl) != 0 || strncmp(de->d_name + bl, STAGE_SUFFIX, strlen(STAGE_SUFFIX)) != 0)
            continue;
        char left[2 * PATH_MAX];
        snprintf(left, sizeof left, "%s/%s", st->parent, de->d_name);
        fprintf(stderr, "tsdb: import: %s is left from an import into %s that was interrupted (or is still running): "
                        "delete it, undo its volumes (named below), and import again\n", esc(left, e, sizeof e),
                esc(dir, e2, sizeof e2));
        stage_volumes(left);
        closedir(pd);
        im->final[0] = 0;
        return -1;
    }
    if (pd)
        closedir(pd);
    snprintf(st->stage, sizeof st->stage, "%s/%s" STAGE_SUFFIX "%d", st->parent, base, (int)getpid());
    if (mkdir(st->stage, exists ? ts.st_mode & 07777 : 0755) != 0) {
        im->final[0] = 0;
        if (exists)
            return 0;
        fprintf(stderr, "tsdb: import: %s: %s\n", esc(st->stage, e, sizeof e), strerror(errno));
        return -1;
    }
    if (exists)
        (void)chmod(st->stage, ts.st_mode & 07777); /* the empty directory's mode, not the umask's */
    /* the sibling's name on disk at once: what a power loss leaves of the import is under it, for the next import
     * to report */
    if (!fsync_dir(st->parent)) {
        rmdir(st->stage);
        im->final[0] = 0;
        return -1;
    }
    st->on = true;
    return 1;
}

static int rm_entry(const char *p, const struct stat *s, int flag, struct FTW *f)
{
    (void)s, (void)flag, (void)f;
    return remove(p) != 0 && errno != ENOENT ? -1 : 0;
}

static bool vnote_kept(const vnote *vn, const char *name)
{
    for (size_t i = 0; i < vn->nkeep; i++)
        if (strcmp(vn->keep[i], name) == 0)
            return true;
    return false;
}

static bool vnote_seen(const vnote *vn, const char *name)
{
    uint64_t h = vname_hash(name);
    return vn->nseen && bsearch(&h, vn->seen, vn->nseen, sizeof h, u64_cmp);
}

#define VOL_TSDB_FILES "LOCK, MANIFEST, META, ROOT_ID, SERIES, STATES, RETENTION, CLASSES, LOSSY, p*.part, " \
                       "wal_*.log, tmp_*, txn_*, retired_*"

/* The import failed: undoes what it did to volume `vn`, removing only what it provably wrote: a regular file, on the
 * directory's file system, with a name the engine writes in a volume (vname_engine), that was not there before. Any
 * other entry stays, whoever made it (another process may write there during the import: a shared --volume-root);
 * one that is new is named. The directory goes only if the import made it and nothing else is in it. Nothing is
 * followed and nothing is entered: the engine makes no directories in a volume. What cannot be undone is named,
 * with what to do about it. */
static void vol_drop(const vnote *vn)
{
    char e[256], e2[256], p[2 * PATH_MAX];
    const char *vp = esc(vn->path, e, sizeof e);
    if (vn->existed && !vn->listed) {
        fprintf(stderr, "tsdb: import: volume %s was a directory before this import and could not be listed then, so "
                        "the import cannot tell what it wrote there: remove the tsdb files it wrote there ("
                        VOL_TSDB_FILES "), not the directory, before importing again\n", vp);
        return;
    }
    int fd = open(vn->path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    DIR *d = fd < 0 ? NULL : dir_open_own(fd);
    struct stat ds;
    if (!d || fstat(fd, &ds) != 0) {
        int err = errno;
        if (d)
            closedir(d);
        if (fd >= 0)
            close(fd);
        if (err != ENOENT)
            fprintf(stderr, "tsdb: import: volume %s: %s: remove the tsdb files the import wrote there (" VOL_TSDB_FILES
                            ")%s before importing again\n", vp, strerror(err),
                    vn->existed ? ", not the directory" : ", and the directory if nothing else is in it");
        return;
    }
    bool left = false;
    size_t foreign = 0;
    struct dirent *de;
    while ((de = readdir(d))) {
        const char *name = de->d_name;
        struct stat es;
        if (strcmp(name, ".") == 0 || strcmp(name, "..") == 0 || vnote_kept(vn, name))
            continue;
        if (!vname_engine(name)) {
            foreign++;
            if (!vnote_seen(vn, name))
                fprintf(stderr, "tsdb: import: volume %s: %s is not written by tsdb: left as it is\n", vp,
                        esc(name, e2, sizeof e2));
            continue;
        }
        if (fstatat(fd, name, &es, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno == ENOENT)
                continue;
            fprintf(stderr, "tsdb: import: volume %s: %s: %s: remove it before importing again if this import wrote "
                            "it\n", vp, esc(name, e2, sizeof e2), strerror(errno));
            left = true;
        } else if (!S_ISREG(es.st_mode) || es.st_dev != ds.st_dev) { /* the engine writes only files there */
            foreign++;
            if (!vnote_seen(vn, name))
                fprintf(stderr, "tsdb: import: volume %s: %s is not written by tsdb (not a file on the volume's file "
                                "system): left as it is\n", vp, esc(name, e2, sizeof e2));
        } else if (snprintf(p, sizeof p, "%s/%s", vn->path, name) >= (int)sizeof p ? (errno = ENAMETOOLONG)
                   : remove(p) != 0 && errno != ENOENT) {
            /* remove(3) by path, as for the stage: the tests' crashfs keeps what unlinkat removes aside in the
             * directory, which would then not be empty for the rmdir */
            fprintf(stderr, "tsdb: import: volume %s: %s was written by this import and could not be removed: %s: "
                            "remove it before importing again\n", vp, esc(name, e2, sizeof e2), strerror(errno));
            left = true;
        }
    }
    closedir(d);
    if (!vn->existed && !left && !foreign && unlinkat(AT_FDCWD, vn->path, AT_REMOVEDIR) != 0 && errno != ENOENT) {
        fprintf(stderr, "tsdb: import: volume %s: %s: remove it before importing again if nothing is in it\n", vp,
                strerror(errno));
        left = true;
    }
    close(fd);
    if (!left)
        fprintf(stderr, "tsdb: import: volume %s was %s\n", vp,
                vn->existed ? "a directory before this import: the files it wrote there were removed, the rest is "
                              "as it was"
                : foreign ? "made by this import: the files it wrote there were removed, the directory is kept for "
                            "what else is in it"
                          : "made by this import and was removed");
}

/* The import failed: the sibling goes (it is this import's own), and so do the volumes it added (vol_drop). */
static void stage_drop(const staging *st, const char *dir, const importer *im, char **vols, uint32_t nv)
{
    char e[256];
    if (nftw(st->stage, rm_entry, 16, FTW_DEPTH | FTW_PHYS | FTW_MOUNT) != 0)
        fprintf(stderr, "tsdb: import: removing %s: %s: delete it before importing again\n",
                esc(st->stage, e, sizeof e), strerror(errno));
    fprintf(stderr, "tsdb: import: %s was not created\n", esc(dir, e, sizeof e));
    for (uint32_t i = 1; i < nv; i++) {
        const vnote *vn = NULL;
        for (int k = 0; k < im->nvnotes && !vn; k++)
            if (strcmp(im->vnotes[k].path, vols[i]) == 0)
                vn = &im->vnotes[k];
        if (vn)
            vol_drop(vn);
        else /* not noted: not known to be the import's */
            fprintf(stderr, "tsdb: import: volume %s was added by this import: remove the tsdb files it wrote "
                            "there (or the directory, if the import made it) before importing again\n",
                    esc(vols[i], e, sizeof e));
    }
}


/* Makes a database written with fsync = 0 durable: every file system it lives on (syncfs reports the writeback
 * errors of each since Linux 5.8) and its directories. Says what failed; the import has failed then. */
static bool sync_all(const char *dir, char **vols, uint32_t nv)
{
    char e[256];
    for (uint32_t i = 0; i <= nv; i++) {
        const char *p = i < nv ? vols[i] : dir;
        int fd = open(p, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        const char *what = fd < 0 ? "open" : syncfs(fd) != 0 ? "syncfs" : tsdb_fsync(fd) != 0 ? "fsync" : NULL;
        int err = errno;
        if (fd >= 0)
            close(fd);
        if (what) {
            fprintf(stderr, "tsdb: import: %s %s: %s\n", what, esc(p, e, sizeof e), strerror(err));
            return false;
        }
    }
    return true;
}

/* --volume and --volume-root: OLD=NEW, both normalised ("/a/b/" is "/a/b"); for --volume, OLD may also be a cluster
 * volume name (from `tsdb cluster backup export`) and NEW may be empty (the database directory). */
static bool add_map(vmap *m, int *n, const char *v, bool root)
{
    const char *eq = strchr(v, '=');
    if (!eq || eq == v)
        return false;
    char *from = strndup(v, (size_t)(eq - v)), *to = strdup(eq + 1);
    bool from_ok = from && ((from[0] == '/' && vpath_valid(vpath_norm(from))) || (!root && vname_cluster_valid(from)));
    if (!from_ok || !to || (to[0] && !vpath_valid(vpath_norm(to))) || (root && !to[0])) {
        fprintf(stderr, "tsdb: import: %s %s: OLD and NEW must be absolute paths without . or .. components%s\n",
                root ? "--volume-root" : "--volume", v,
                root ? "" : " (OLD may also be a cluster volume name; NEW may be empty: the database directory)");
        free(from);
        free(to);
        exit(2);
    }
    m[(*n)++] = (vmap){from, to};
    return true;
}

#ifndef TSDB_FUZZ_H
/* --volume OLD=NAME for --server: OLD is empty (exported database root), a cluster volume name (from
 * `tsdb cluster backup export`), or an absolute path; NAME is a cluster volume name (or an absolute path / empty for a
 * standalone server), without control bytes. */
static bool add_map_net(vmap *m, int *n, const char *v)
{
    const char *eq = strchr(v, '=');
    if (!eq)
        return false;
    char *from = strndup(v, (size_t)(eq - v)), *to = strdup(eq + 1);
    bool ok = from && to;
    if (ok && from[0])
        ok = (from[0] == '/' && vpath_valid(vpath_norm(from))) || vname_cluster_valid(from);
    if (ok && to[0]) {
        size_t tl = strlen(to);
        if (tl >= PATH_MAX || tl > 65535)
            ok = false;
        for (const unsigned char *s = (const unsigned char *)to; ok && *s; s++)
            if (*s < 0x20 || *s == 0x7f)
                ok = false;
        if (ok && to[0] == '/')
            ok = vpath_valid(vpath_norm(to));
    }
    if (!ok) {
        fprintf(stderr, "tsdb: import: --volume %s: OLD must be empty, a cluster volume name, or an absolute path "
                        "without . or .. components, and NAME must be a valid volume name\n", v);
        free(from);
        free(to);
        exit(2);
    }
    for (int i = 0; i < *n; i++) {
        if (strcmp(m[i].from, from) == 0) {
            fprintf(stderr, "tsdb: import: --volume %s: duplicate mapping for '%s'\n", v, from);
            free(from);
            free(to);
            exit(2);
        }
    }
    m[(*n)++] = (vmap){from, to};
    return true;
}
#endif

/* A target that is a symlink (to an empty directory, or dangling) is imported at the end of the link, so that the
 * link keeps pointing at the data: the new database is built beside the real directory and renamed onto it
 * (rename(2) cannot replace a symlink with a directory). Follows relative and chained links; the parent of the
 * end is resolved later, as for any target. 0 and `out` (the target itself if it is no link), or -1 said why. */
static int target_resolve(const char *dir, char *out)
{
    char cur[PATH_MAX], t[PATH_MAX], e[256];
    if (snprintf(cur, sizeof cur, "%s", dir) >= (int)sizeof cur)
        return snprintf(out, PATH_MAX, "%s", dir) >= PATH_MAX ? -1 : 0;
    for (int hops = 0;; hops++) {
        size_t n = strlen(cur);
        while (n > 1 && cur[n - 1] == '/')
            cur[--n] = 0; /* "link/" would be followed by lstat */
        struct stat ls;
        if (lstat(cur, &ls) != 0 || !S_ISLNK(ls.st_mode))
            break;
        if (hops == 40) {
            fprintf(stderr, "tsdb: import: %s: %s\n", esc(dir, e, sizeof e), strerror(ELOOP));
            return -1;
        }
        ssize_t k = readlink(cur, t, sizeof t - 1);
        if (k <= 0) {
            fprintf(stderr, "tsdb: import: %s: %s\n", esc(cur, e, sizeof e), k < 0 ? strerror(errno) : "empty link");
            return -1;
        }
        t[k] = 0;
        char next[PATH_MAX];
        const char *slash = strrchr(cur, '/');
        int w = t[0] == '/' || !slash ? snprintf(next, sizeof next, "%s", t) /* relative to the link's directory: */
                                      : snprintf(next, sizeof next, "%.*s/%s", (int)(slash - cur), cur, t);
        if (w >= (int)sizeof next) {
            fprintf(stderr, "tsdb: import: %s: link target too long\n", esc(cur, e, sizeof e));
            return -1;
        }
        memcpy(cur, next, (size_t)w + 1);
    }
    snprintf(out, PATH_MAX, "%s", cur);
    return 0;
}

/* Everything the importer owns is freed by dump_import_main, so that no return path can leak it. */
static int import_run(const char *dir, int argc, char **argv, FILE **csv, importer *im)
{
    const char *in_name = NULL;
    bool check = false, verify = true, dump_opts = false, batch_rows_set = false;
    const char *server = NULL, *login = NULL, *pwfile = NULL;
    int tls_on = 0, tls_min = 0, tls_have_min = 0, tls_insecure = 0;
    const char *tls_ca = NULL, *tls_cert = NULL, *tls_key = NULL, *tls_sni = NULL;
    im->maps = calloc((size_t)argc + 1, sizeof *im->maps);
    im->roots = calloc((size_t)argc + 1, sizeof *im->roots);
    const char **raw_vols = calloc((size_t)argc + 1, sizeof *raw_vols);
    int nraw_vols = 0;
    if (!im->maps || !im->roots || !raw_vols) {
        free(raw_vols);
        fprintf(stderr, "tsdb: out of memory\n");
        return 1;
    }
    for (int i = 0; i < argc; i++) {
        const char *a = argv[i], *v = i + 1 < argc ? argv[i + 1] : NULL;
        if (a[0] == '-' && a[1])
            dump_opts = true;
        if (strcmp(a, "--check") == 0)
            check = true;
        else if (strcmp(a, "--skip-existing") == 0)
            im->existing = EXIST_SKIP;
        else if (strcmp(a, "--merge") == 0)
            im->existing = EXIST_MERGE;
        else if (strcmp(a, "--replace") == 0)
            im->existing = EXIST_REPLACE;
        else if (strcmp(a, "--create-volumes") == 0)
            im->create_volumes = true;
        else if (strcmp(a, "--no-retention") == 0)
            im->no_retention = true;
        else if (strcmp(a, "--exact") == 0)
            im->exact = true;
        else if (strcmp(a, "--no-verify") == 0)
            verify = false;
        else if (strcmp(a, "--server") == 0 && v)
            server = argv[++i];
        else if (strncmp(a, "--server=", 9) == 0 && a[9])
            server = a + 9;
        else if (strcmp(a, "--login") == 0 && v)
            login = argv[++i];
        else if (strncmp(a, "--login=", 8) == 0 && a[8])
            login = a + 8;
        else if ((strcmp(a, "--password-file") == 0 || strcmp(a, "--login-password-file") == 0) && v)
            pwfile = argv[++i];
        else if (strncmp(a, "--password-file=", 16) == 0 && a[16])
            pwfile = a + 16;
        else if (strncmp(a, "--login-password-file=", 22) == 0 && a[22])
            pwfile = a + 22;
        else if (strcmp(a, "--password") == 0 || strncmp(a, "--password=", 11) == 0 ||
                 strcmp(a, "--login-password") == 0 || strncmp(a, "--login-password=", 17) == 0) {
            free(raw_vols);
            fprintf(stderr, "tsdb: a password is never taken from the command line (ps shows it to every user):\n"
                            "      use --password-file FILE, TSDB_LOGIN_PASSWORD or the prompt\n");
            return 2;
        } else if (strcmp(a, "--tls") == 0 || strcmp(a, "--tls=true") == 0) {
            tls_on = 1;
        } else if (strcmp(a, "--tls=false") == 0) {
            tls_on = 0;
        } else if (strcmp(a, "--tls-insecure") == 0 || strcmp(a, "--tls-insecure=true") == 0) {
            tls_insecure = 1;
        } else if (strcmp(a, "--tls-insecure=false") == 0) {
            tls_insecure = 0;
        } else if (strcmp(a, "--tls-ca") == 0 && v && *v) {
            tls_ca = argv[++i];
        } else if (strncmp(a, "--tls-ca=", 9) == 0 && a[9]) {
            tls_ca = a + 9;
        } else if (strcmp(a, "--tls-cert") == 0 && v && *v) {
            tls_cert = argv[++i];
        } else if (strncmp(a, "--tls-cert=", 11) == 0 && a[11]) {
            tls_cert = a + 11;
        } else if (strcmp(a, "--tls-key") == 0 && v && *v) {
            tls_key = argv[++i];
        } else if (strncmp(a, "--tls-key=", 10) == 0 && a[10]) {
            tls_key = a + 10;
        } else if (strcmp(a, "--tls-sni") == 0 && v && *v) {
            tls_sni = argv[++i];
        } else if (strncmp(a, "--tls-sni=", 10) == 0 && a[10]) {
            tls_sni = a + 10;
        } else if (strcmp(a, "--tls-min-version") == 0 || strncmp(a, "--tls-min-version=", 18) == 0) {
            const char *mv = a[17] == '=' ? a + 18 : (v ? argv[++i] : NULL);
            if (!mv || (strcmp(mv, "1.2") != 0 && strcmp(mv, "1.3") != 0)) {
                free(raw_vols);
                fprintf(stderr, "tsdb: import: --tls-min-version must be 1.2 or 1.3\n");
                return 2;
            }
            tls_min = strcmp(mv, "1.3") == 0 ? 1 : 0;
            tls_have_min = 1;
        } else if (strcmp(a, "--volume") == 0 && v) {
            raw_vols[nraw_vols++] = argv[++i];
        } else if (strcmp(a, "--volume-root") == 0 && v && add_map(im->roots, &im->nroots, v, true))
            i++;
        else if (strcmp(a, "--batch-rows") == 0 && v) {
            char *end;
            unsigned long long n = strtoull(v, &end, 10);
            if (*end || end == v || n < 1 || n > 100000000) {
                free(raw_vols);
                import_usage();
            }
            im->batch_rows = (size_t)n;
            batch_rows_set = true;
            i++;
        } else if (!in_name && (a[0] != '-' || strcmp(a, "-") == 0)) {
            in_name = a;
        } else {
            free(raw_vols);
            import_usage();
        }
    }
    if (pwfile && !login) {
        free(raw_vols);
        fprintf(stderr, "tsdb: import: --password-file requires --login USER\n");
        return 2;
    }
    if (!server && (login || pwfile || tls_on || tls_ca || tls_cert || tls_key || tls_sni || tls_have_min || tls_insecure)) {
        free(raw_vols);
        fprintf(stderr, "tsdb: import: --login and --tls options require --server HOST:PORT\n");
        return 2;
    }
    if (!tls_on && (tls_ca || tls_cert || tls_key || tls_sni || tls_have_min || tls_insecure)) {
        free(raw_vols);
        fprintf(stderr, "tsdb: import: --tls-* options require --tls\n");
        return 2;
    }
    if (tls_on && (tls_cert != NULL) != (tls_key != NULL)) {
        free(raw_vols);
        fprintf(stderr, "tsdb: import: --tls-cert and --tls-key must be given together\n");
        return 2;
    }
    if (server) {
        if (dir) {
            free(raw_vols);
            fprintf(stderr, "tsdb: import: --server does not take a <dir> (use: tsdb import --server HOST:PORT ...)\n");
            return 2;
        }
        if (check) {
            free(raw_vols);
            fprintf(stderr, "tsdb: import: --check checks a stream offline and cannot be used with --server\n");
            return 2;
        }
        if (im->existing == EXIST_REPLACE) {
            free(raw_vols);
            fprintf(stderr, "tsdb: import: --replace cannot be used with --server: replacing a series over the "
                            "network cannot be done atomically across batches and would leave a series partly "
                            "deleted on failure; use --merge or --skip-existing\n");
            return 2;
        }
        if (im->create_volumes) {
            free(raw_vols);
            fprintf(stderr, "tsdb: import: --create-volumes cannot be used with --server: add cluster volumes first "
                            "and map them with --volume OLD=NAME\n");
            return 2;
        }
        if (im->nroots) {
            free(raw_vols);
            fprintf(stderr, "tsdb: import: --volume-root cannot be used with --server: map each volume with "
                            "--volume OLD=NAME\n");
            return 2;
        }
#ifndef TSDB_FUZZ_H
        for (int i = 0; i < nraw_vols; i++) {
            if (!add_map_net(im->maps, &im->nmaps, raw_vols[i])) {
                free(raw_vols);
                import_usage();
            }
        }
        if (!batch_rows_set)
            im->batch_rows = NET_BATCH_ROWS;
        im->server = server;
        im->login = login;
        im->tls = tls_on;
        im->tls_ca = tls_ca;
        im->tls_cert = tls_cert;
        im->tls_key = tls_key;
        im->tls_sni = tls_sni;
        im->tls_min_version = tls_min;
        im->tls_insecure = tls_insecure;
        im->pwfile = pwfile;
#ifdef TSDB_TEST_HOOKS
        const char *mut = getenv("TSDB_TEST_NETIMP_MUTANT");
        if (mut && strcmp(mut, "netimpskiprow") == 0)
            im->mutant_skiprow = true;
#endif
#else
        (void)batch_rows_set;
        (void)tls_min;
        free(raw_vols);
        return 2;
#endif
    } else {
        if (!dir && !check) {
            free(raw_vols);
            import_usage();
        }
        for (int i = 0; i < nraw_vols; i++) {
            if (!add_map(im->maps, &im->nmaps, raw_vols[i], false)) {
                free(raw_vols);
                import_usage();
            }
        }
    }
    free(raw_vols);
    FILE *in = stdin;
    bool named = in_name && strcmp(in_name, "-") != 0;
#ifndef TSDB_FUZZ_H
    if (server && login) {
        int prc = net_load_password(im, !named);
        if (prc != 0)
            return prc;
    }
#endif
    if (named) {
        if (!(in = fopen(in_name, "rb"))) {
            fprintf(stderr, "tsdb: import: %s: %s\n", in_name, strerror(errno));
            return 1;
        }
    } else {
        in_name = "standard input"; /* a terminal: CSV typed in ends with ^D (the first 16 bytes are read first) */
    }
    static char ibuf[1 << 20];
    setvbuf(in, ibuf, _IOFBF, sizeof ibuf);
    prefixed *pre = calloc(1, sizeof *pre);
    if (!pre) {
        fprintf(stderr, "tsdb: out of memory\n");
        if (in != stdin)
            fclose(in);
        return 1;
    }
    pre->f = in;
    pre->n = fread(pre->head, 1, 16, in);
    /* An empty input imports nothing, and a backup cut to a few bytes must not "restore" as such */
    if (pre->n == 0 || (named && pre->n < 16)) {
        if (ferror(in))
            fprintf(stderr, "tsdb: import: %s: %s\n", in_name, strerror(errno));
        else
            fprintf(stderr, "tsdb: import: %s %s: not an export stream or CSV\n", in_name,
                    pre->n ? "is shorter than a stream header" : "is empty");
        free(pre);
        if (in != stdin)
            fclose(in);
        return 1;
    }
    /* A stream has its version, with NUL bytes, in bytes 8..15; CSV text never has NUL bytes, so a CSV line that
     * happens to start with the magic is still CSV, and a stream whose magic is damaged is refused, not read as
     * CSV */
    bool stream = pre->n == 16 && memcmp(pre->head, DUMP_MAGIC, 8) == 0 && memchr(pre->head + 8, 0, 8);
    if (!stream) {
        if (check || dump_opts || memchr(pre->head, 0, pre->n)) {
            fprintf(stderr, "tsdb: import: %s is not a tsdb export stream%s\n", in_name,
                    check || !dump_opts ? (check ? "" : ", nor CSV text (a damaged stream?)")
                                        : " (the options are for export streams; CSV takes none)");
            free(pre);
            if (in != stdin)
                fclose(in);
            return 1;
        }
        *csv = prefixed_open(pre);
        return -1;
    }
    crc_init();
    struct stat st;
    bool seekable = fstat(fileno(in), &st) == 0 && S_ISREG(st.st_mode);
    if (im->existing == EXIST_REPLACE && !check && (!seekable || !verify)) {
        fprintf(stderr, "tsdb: import: --replace %s: it deletes what each series holds in the stream's time range, "
                        "so the whole stream must be checked before anything is deleted, and a pipe cannot be read "
                        "twice; save the stream to a file and import that, or use --merge\n",
                !verify ? "cannot be used with --no-verify" : "needs the stream in a file");
        free(pre);
        if (in != stdin)
            fclose(in);
        return 2;
    }
    /* up to 8 bytes after the magic were read too: a file seeks back to them, a pipe gets them in front */
    if (seekable) {
        free(pre);
        if (fseek(in, 8, SEEK_SET) != 0) {
            fprintf(stderr, "tsdb: import: %s: %s\n", in_name, strerror(errno));
            if (in != stdin)
                fclose(in);
            return 1;
        }
    } else {
        pre->pos = 8;
        in = prefixed_open(pre);
        if (!in) {
            fprintf(stderr, "tsdb: import: %s\n", strerror(errno));
            if (pre->f != stdin)
                fclose(pre->f);
            free(pre);
            return 1;
        }
    }
    im->in = in;
    im->in_name = in_name;
    im->off = 8;
    im->zd = ZSTD_createDCtx();
    struct timespec tsn; /* retention's "now": the wall clock, as the engine's */
    clock_gettime(CLOCK_REALTIME, &tsn);
    im->now_ms = (int64_t)tsn.tv_sec * 1000 + tsn.tv_nsec / 1000000;
    double t0 = now_s();
#ifndef TSDB_FUZZ_H
    im->t0 = im->last_progress = t0;
#endif
    int ret = 1;
    tsdb *db = NULL; /* none with --check or --server: every series is taken as new and every volume as present */
    bool fresh = false;
    staging stg = {0};
    char rdir[PATH_MAX]; /* the target, if it is a symlink: where the link ends */
#ifndef TSDB_FUZZ_H
    if (server) {
        int crc = net_connect(im);
        if (crc != 0) {
            fprintf(stderr, "tsdb: import: %s%s%s: %s\n", server, login ? " as " : "", login ? login : "",
                    tsdbc_strerror(crc));
            if (in != stdin)
                fclose(in);
            return 1;
        }
        int trc = net_probe_topology(im);
        if (trc != 0) {
            fprintf(stderr, "tsdb: import: %s: querying topology: %s\n", server, tsdbc_strerror(trc));
            if (in != stdin)
                fclose(in);
            return 1;
        }
    } else
#endif
    if (!check) {
        tsdb_options o;
        tsdb_options_init(&o);
        o.create_volumes = 0; /* volumes only through --create-volumes */
        /* A new database is built in a sibling directory that becomes the target only once it is complete, so
         * nothing in it is synced file by file (two syncs per new series and one per part otherwise: they bound
         * small series to ~700 per second); every file system of it is synced once at the end instead. An
         * existing database, or an empty directory that cannot be replaced, keeps every sync. */
        if (target_resolve(dir, rdir) != 0) {
            if (in != stdin)
                fclose(in);
            return 1;
        }
        dir = rdir;
        if (target_check(dir) != 0) {
            if (in != stdin)
                fclose(in);
            return 1;
        }
        if (dir_is_new(dir)) {
            int sr = stage_make(dir, &stg, im);
            if (sr < 0) {
                if (in != stdin)
                    fclose(in);
                return 1;
            }
            fresh = sr > 0;
        }
#ifndef __APPLE__ /* no syncfs to make it durable at the end: every part, SERIES and intent synced as written */
        if (fresh)
            o.fsync = 0;
#endif
        /* No WAL: rows of small series collect in the memtable and reach the disk as parts, synced, at the
         * flush at the end (large batches go straight to synced parts). A crash before that loses rows of this
         * import only: rerun it with --merge, which writes the same rows again. */
        o.wal_sync_ms = -1;
        const char *at = fresh ? stg.stage : dir;
        int rc = tsdb_open(at, &o, &db);
        if (rc) {
            fprintf(stderr, "tsdb: %s: %s\n", at, tsdb_strerror(rc));
            if (fresh)
                stage_drop(&stg, dir, im, NULL, 0);
            if (in != stdin)
                fclose(in);
            return 1;
        }
        if (!realpath(at, im->root))
            snprintf(im->root, sizeof im->root, "%s", tsdb_volume_path(db, 0));
    }
    im->db = db;
    size_t cap = im->batch_rows + DUMP_CHUNK_MAX;
    im->ts = malloc(cap * 8);
    im->val = malloc(cap * 8);
    im->sid = malloc(cap * sizeof *im->sid);
    im->valid = malloc(cap / 8 + 1);
    if (!im->ts || !im->val || !im->sid || !im->valid || !im->zd) {
        fprintf(stderr, "tsdb: out of memory\n");
        if (db)
            tsdb_close(db);
        if (in != stdin)
            fclose(in);
        return 1;
    }
    char e[256], e2[256];
    int rc = 0;
    bool verified = false;
    if (check || (seekable && verify)) {
        im->apply = false;
        im->report = true;
        rc = im_pass(im, true);
        verified = !rc;
        if (!rc && !check) {
            im->have_spans = true;
            if (fseek(in, 0, SEEK_SET) != 0) {
                fprintf(stderr, "tsdb: import: %s: %s\n", in_name, strerror(errno));
                if (db)
                    tsdb_close(db);
                if (in != stdin)
                    fclose(in);
                return 1;
            }
            im->off = 0;
        }
    }
    if (!rc && !check) {
        im->apply = true;
        im->report = !verified;
#ifndef TSDB_FUZZ_H
        im->last_progress = now_s();
#endif
        rc = im_pass(im, !verified);
    }
    if (im->t_expired_series > 20)
        fprintf(stderr, "tsdb: import: warning: %" PRIu64 " series in all have %" PRIu64 " rows older than their "
                        "retention\n", im->t_expired_series, im->t_expired);
    if (rc) {
        fprintf(stderr, "tsdb: import: %s: %s\n", in_name, im->err);
        if (im->apply && fresh) {
            /* the new database goes, below */
        } else if (im->apply) {
            /* the series read whole are written; the rows of the one that failed are not */
            uint64_t whole = im->t_series;
            size_t keep = im->in_series ? im->cur0 : im->n;
            bool can_flush = !im->write_failed
#ifndef TSDB_FUZZ_H
                && (!im->server || im->cli != NULL)
#endif
                ;
            if (keep && can_flush && im_write(im, keep)) {
                fprintf(stderr, "tsdb: import: %s\n", im->err);
                whole = 0;
            } else if (keep && !can_flush) {
                whole = 0;
            }
#ifndef TSDB_FUZZ_H /* the fuzzer builds this file without the client */
            if (im->server) {
                /* the series are created as their records are read, their rows go out in batches: the ones of the
                 * unsent batch exist on the server with no rows, and one may be partly written */
                if (im->t_created || im->t_written_rows || im->write_failed)
                    fprintf(stderr, "tsdb: import: series this import created may be empty or partly written: rerun "
                                    "the same import with --merge (--skip-existing would leave them without their "
                                    "rows); a series whose retention could not be set keeps none under --merge: "
                                    "check it\n");
            } else
#endif
            if (db && im->in_series && im->created) {
                const char *name = esc(im->name, e, sizeof e);
                int drc = im->written ? tsdb_delete_range(db, im->id, im->min_written, im->max_written + 1) : 0;
                if (drc)
                    fprintf(stderr, "tsdb: import: series %s, which this import created, could not be emptied "
                                    "again: %s\n", name, tsdb_strerror(drc));
                else
                    fprintf(stderr, "tsdb: import: series %s, which this import created, is left empty: rerun "
                                    "the import with --merge\n", name);
            } else if (im->in_series && (im->written || im->deleted)) {
                fprintf(stderr, "tsdb: import: series %s is partly imported: rerun the import with --merge%s\n",
                        esc(im->name, e2, sizeof e2), im->replacing ? " or --replace" : "");
            }
            fprintf(stderr, "tsdb: import: %" PRIu64 " series before it were imported completely\n", whole);
        } else if (!check) {
            fprintf(stderr, "tsdb: import: nothing was written\n");
        }
    } else if (check) {
        fprintf(stderr, "%s: a whole tsdb export stream, version %u, from tsdb %s (format %u): %" PRIu64 " series, %"
                        PRIu64 " rows\n", in_name, im->version, esc(im->src_version, e, sizeof e), im->src_format,
                im->t_series, im->t_rows);
        ret = 0;
#ifndef TSDB_FUZZ_H
    } else if (im->server) {
        uint64_t expected_rows = im->trailer_rows - im->t_skipped_rows;
        if (!im->have_trailer || im->t_series != im->trailer_series || im->t_written_rows != expected_rows) {
            fprintf(stderr, "tsdb: import: count mismatch against stream trailer: imported %" PRIu64 " series (%" PRIu64
                            " skipped), wrote %" PRIu64 " rows (%" PRIu64 " skipped); trailer has %" PRIu64 " series, %"
                            PRIu64 " rows\n",
                    im->t_series - im->t_skipped, im->t_skipped, im->t_written_rows, im->t_skipped_rows,
                    im->trailer_series, im->trailer_rows);
            ret = 1;
        } else {
            double dt = now_s() - t0;
            fprintf(stderr, "imported %" PRIu64 " series (%" PRIu64 " created, %" PRIu64 " skipped), %" PRIu64
                            " rows in %.2f s (%.1f M rows/s)\n",
                    im->t_series, im->t_created, im->t_skipped, im->t_written_rows, dt,
                    dt > 0 ? (double)im->t_written_rows / dt / 1e6 : 0.0);
            ret = 0;
        }
#endif
    } else if ((rc = tsdb_flush(db)) != 0) {
        fprintf(stderr, "tsdb: import: writing the last rows: %s\n", tsdb_strerror(rc));
    } else {
        ret = 0; /* reported below, once it is on disk */
    }
    if (db) {
        /* the volumes' paths outlive the handle: they are synced after the close */
        char **vols = NULL;
        uint32_t nv = fresh ? tsdb_volume_count(db) : 0;
        bool oom = nv && !(vols = calloc(nv, sizeof *vols));
        for (uint32_t i = 0; i < nv && !oom; i++)
            oom = !(vols[i] = strdup(tsdb_volume_path(db, i)));
        int crc = tsdb_close(db); /* flushes what the error path left in the memtable */
        if (crc) {
            fprintf(stderr, "tsdb: close: %s\n", tsdb_strerror(crc));
            ret = 1;
        }
        if (fresh && oom)
            fprintf(stderr, "tsdb: import: out of memory\n");
        if (fresh && (ret || oom || !sync_all(stg.stage, vols, nv))) {
            stage_drop(&stg, dir, im, vols, oom ? 0 : nv);
            ret = 1;
        } else if (fresh && rename(stg.stage, dir) != 0) {
            int err = errno;
            fprintf(stderr, "tsdb: import: rename %s to %s: %s: the imported database is whole in %s\n",
                    esc(stg.stage, e, sizeof e), esc(dir, e2, sizeof e2), strerror(err), e);
            ret = 1;
        } else if (fresh && !fsync_dir(stg.parent)) {
            fprintf(stderr, "tsdb: import: %s may not be on disk: delete it and import again\n", esc(dir, e, sizeof e));
            ret = 1;
        }
        for (uint32_t i = 0; vols && i < nv; i++)
            free(vols[i]);
        free(vols);
        if (ret == 0 && !check) {
            double dt = now_s() - t0;
            fprintf(stderr, "imported %" PRIu64 " series (%" PRIu64 " created, %" PRIu64 " skipped), %" PRIu64
                            " rows in %.2f s (%.1f M rows/s)\n", im->t_series, im->t_created, im->t_skipped,
                    im->t_written_rows, dt, dt > 0 ? (double)im->t_written_rows / dt / 1e6 : 0.0);
        }
    }
    if (in != stdin)
        fclose(in);
    return ret;
}

int dump_import_main(const char *dir, int argc, char **argv, FILE **csv)
{
    importer im = {.existing = EXIST_ERROR, .batch_rows = 1 << 20};
    int ret = import_run(dir, argc, argv, csv, &im);
#ifndef TSDB_FUZZ_H
    if (im.cli) {
        tsdbc_close(im.cli);
        im.cli = NULL;
    }
    tsdb_wipe(im.login_pw, sizeof im.login_pw);
#endif
    if (im.zd)
        ZSTD_freeDCtx(im.zd);
    free(im.ts);
    free(im.val);
    free(im.sid);
    free(im.valid);
    free(im.codes);
    free(im.names);
    free(im.spans);
    free(im.sum_spans);
    free(im.rec.p);
    free(im.raw.p);
    free(im.name);
    free(im.path);
    free(im.src_version);
    for (int i = 0; i < im.nmaps; i++) {
        free(im.maps[i].from);
        free(im.maps[i].to);
    }
    for (int i = 0; i < im.nroots; i++) {
        free(im.roots[i].from);
        free(im.roots[i].to);
    }
    for (int i = 0; i < im.nvols_ok; i++)
        free(im.vols_ok[i]);
    free(im.vols_ok);
    for (int i = 0; i < im.nvnotes; i++) {
        for (size_t k = 0; k < im.vnotes[i].nkeep; k++)
            free(im.vnotes[i].keep[k]);
        free(im.vnotes[i].keep);
        free(im.vnotes[i].seen);
        free(im.vnotes[i].path);
    }
    free(im.vnotes);
    free(im.maps);
    free(im.roots);
    return ret;
}
