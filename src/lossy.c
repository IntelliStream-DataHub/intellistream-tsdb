/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Per-volume opt-in lossy compression catalog (docs/design-lossy.md Track L2/L3).
 *
 * File format (LOSSY, append-only, 8-byte aligned records):
 *   Every record has u32 check = low 32 bits of xxh64(rec + 4, rec_len - 4, file_offset)
 *   and u16 flags at [18..19]:
 *
 *   1) Series record (32 bytes; flags bit 0 = LOSSY_REC_CREATE, bits 1..15 = 0):
 *      [0..3]   u32 check
 *      [4..7]   u32 series    local series id
 *      [8..15]  i64 from_ts   effective timestamp (inclusive)
 *      [16]     u8  mode      QUANT_NONE .. QUANT_BOUND
 *      [17]     i8  exp       STEP10 / STEP2 / MANTISSA exponent (0 for NONE / BOUND)
 *      [18..19] u16 flags     bit 0 = LOSSY_REC_CREATE
 *      [20..23] u32 reserved  must be 0
 *      [24..31] f64 band      QUANT_BOUND error bound e > 0 (0.0 for all other modes)
 *
 *   2) Rule-add record (48 + pad8(pat_len) bytes; flags = LOSSY_REC_RULE [| LOSSY_REC_RULE_EXISTING]):
 *      [0..3]   u32 check
 *      [4..7]   u32 first_id  first local series id created after this rule
 *      [8..15]  i64 from_ts   effective timestamp (inclusive)
 *      [16]     u8  mode      QUANT_NONE .. QUANT_BOUND
 *      [17]     i8  exp
 *      [18..19] u16 flags     LOSSY_REC_RULE [| LOSSY_REC_RULE_EXISTING]
 *      [20..21] u16 sel_kind  TSDB_LOSSY_SEL_ALL .. TSDB_LOSSY_SEL_GLOB
 *      [22..23] u16 pat_len   pattern length in bytes (< TSDB_LOSSY_RULE_PAT_MAX)
 *      [24..31] f64 band
 *      [32..39] u64 rule_id   monotonic per-volume rule id (>= 1)
 *      [40..47] u64 reserved  must be 0
 *      [48..]   u8  pat[...]  zero-padded to 8-byte boundary
 *
 *   3) Rule-drop record (32 bytes; flags = LOSSY_REC_RULE_DROP):
 *      [0..3]   u32 check
 *      [4..7]   u32 end_id    first local series id created after the drop
 *      [8..15]  u64 rule_id   rule id being dropped
 *      [16..17] u16 reserved  must be 0
 *      [18..19] u16 flags     LOSSY_REC_RULE_DROP
 *      [20..31]     reserved  must be 0
 *
 * Lock order (never inverted):
 *   flush_lock > cls_rw > series.append_lock > lossy_lock > meta_lock > lossy_rw
 */
#include "internal.h"
#include "ondisk.h"
#include "busguard.h"
#include "ecskip.h"
#include "feed.h"
#include "lossy.h"
#include "shlock.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef TSDB_TEST_HOOKS
_Atomic int64_t eng_test_summary_min_horizon_ms = 0;
static _Atomic int g_lossy_mut = -1;

int lossy_mutant_parse(const char *name)
{
    if (!name || !*name || strcmp(name, "none") == 0)
        return LOSSY_MUT_NONE;
    if (strcmp(name, "createseriesfirst") == 0)
        return LOSSY_MUT_CREATE_SERIES_FIRST;
    if (strcmp(name, "createorphankeep") == 0)
        return LOSSY_MUT_CREATE_ORPHAN_KEEP;
    if (strcmp(name, "lossyfinerearly") == 0)
        return LOSSY_MUT_FINER_EARLY;
    if (strcmp(name, "finernoguard") == 0)
        return LOSSY_MUT_FINER_NO_GUARD;
    if (strcmp(name, "wtailnoclass") == 0)
        return LOSSY_MUT_WTAIL_NO_CLASS;
    if (strcmp(name, "createtwomarkers") == 0)
        return LOSSY_MUT_CREATE_TWO_MARKERS;
    if (strcmp(name, "finernofloor") == 0)
        return LOSSY_MUT_FINER_NO_FLOOR;
    if (strcmp(name, "quantafterwal") == 0)
        return LOSSY_MUT_QUANT_AFTER_WAL;
    if (strcmp(name, "replicaquant") == 0)
        return LOSSY_MUT_REPLICA_QUANT;
    if (strcmp(name, "gennocheck") == 0)
        return LOSSY_MUT_GEN_NO_CHECK;
    if (strcmp(name, "filterrowsonly") == 0)
        return LOSSY_MUT_FILTER_ROWS_ONLY;
    if (strcmp(name, "summarycrosspart") == 0)
        return LOSSY_MUT_SUMMARY_CROSS_PART;
    if (strcmp(name, "sumopen") == 0)
        return LOSSY_MUT_SUM_OPEN;
    if (strcmp(name, "sumlate") == 0)
        return LOSSY_MUT_SUM_LATE;
    if (strcmp(name, "sumtwa") == 0)
        return LOSSY_MUT_SUM_TWA;
    if (strcmp(name, "sumpartialdel") == 0)
        return LOSSY_MUT_SUM_PARTIAL_DEL;
    /* Export/import mutants handled in tools/dump.c: valid names, no engine mutation. */
    if (strcmp(name, "exporthistonce") == 0 || strcmp(name, "importmergeany") == 0 ||
        strcmp(name, "importbatchmix") == 0 || strcmp(name, "importreplaceround") == 0)
        return LOSSY_MUT_NONE;
    return -1;
}

void lossy_mutant_set(int mut) { atomic_store_explicit(&g_lossy_mut, mut, memory_order_release); }

int lossy_mutant_get(void)
{
    int m = atomic_load_explicit(&g_lossy_mut, memory_order_acquire);
    if (m >= 0)
        return m;
    const char *e = getenv("TSDB_LOSSY_MUTANT");
    int parsed = LOSSY_MUT_NONE;
    if (e && *e) {
        parsed = lossy_mutant_parse(e);
        if (parsed < 0) {
            fprintf(stderr, "tsdb: TSDB_LOSSY_MUTANT=%s names no mutant: exiting with status 2\n", e);
            _exit(2);
        }
    }
    atomic_store_explicit(&g_lossy_mut, parsed, memory_order_release);
    return parsed;
}
#endif

static size_t pad8(size_t n) { return (n + 7u) & ~(size_t)7u; }

/* ---- Selector normalization & linear-time glob matching (matches server/users.c) ---- */

#define LOSSY_GLOB_WORDS 5

struct lossy_glob_prog {
    uint16_t ntok;
    uint8_t words;
    bool last_star;
    uint16_t cls[256];
    uint64_t star[LOSSY_GLOB_WORDS];
    uint64_t m[];
};

enum { LG_BYTE = 0, LG_ANY = 1, LG_STAR = 2 };

static bool lg_special(char c) { return c == '*' || c == '?' || c == '\\'; }

static size_t lg_tokens(const char *g, size_t gl, uint8_t *kind, uint8_t *byte)
{
    size_t n = 0;
    for (size_t p = 0; p < gl; p++) {
        uint8_t k = g[p] == '*' ? LG_STAR : g[p] == '?' ? LG_ANY : LG_BYTE, c = (uint8_t)g[p];
        if (k == LG_STAR && n && kind[n - 1] == LG_STAR)
            continue;
        if (g[p] == '\\' && p + 1 < gl)
            c = (uint8_t)g[++p];
        if (n == 64 * LOSSY_GLOB_WORDS - 1)
            return SIZE_MAX;
        kind[n] = k;
        byte[n] = c;
        n++;
    }
    return n;
}

static size_t lg_compile(const char *g, size_t gl, struct lossy_glob_prog *p)
{
    uint8_t kind[64 * LOSSY_GLOB_WORDS], byte[64 * LOSSY_GLOB_WORDS];
    uint16_t cls[256] = {0};
    size_t n = lg_tokens(g, gl, kind, byte);
    if (n == SIZE_MAX)
        return 0;
    size_t ncls = 1, words = (n + 1 + 63) / 64;
    for (size_t j = 0; j < n; j++)
        if (kind[j] == LG_BYTE && !cls[byte[j]])
            cls[byte[j]] = (uint16_t)ncls++;
    size_t size = sizeof(struct lossy_glob_prog) + ncls * words * 8;
    if (!p)
        return size;
    memset(p, 0, size);
    p->ntok = (uint16_t)n;
    p->words = (uint8_t)words;
    p->last_star = n && kind[n - 1] == LG_STAR;
    memcpy(p->cls, cls, sizeof cls);
    for (size_t j = 0; j < n; j++) {
        uint64_t bit = 1ull << (j & 63);
        if (kind[j] == LG_STAR) {
            p->star[j >> 6] |= bit;
        } else if (kind[j] == LG_ANY) {
            for (size_t c = 0; c < ncls; c++)
                p->m[c * words + (j >> 6)] |= bit;
        } else {
            p->m[cls[byte[j]] * words + (j >> 6)] |= bit;
        }
    }
    return size;
}

static inline __attribute__((always_inline)) bool lg_run_w(const struct lossy_glob_prog *p, const char *s, size_t sl,
                                                           const size_t w)
{
    size_t end = p->ntok, last = end - 1;
    uint64_t d[LOSSY_GLOB_WORDS] = {1}, st[LOSSY_GLOB_WORDS];
    for (size_t k = 0; k < w; k++)
        st[k] = p->star[k];
    d[0] |= (d[0] & st[0]) << 1;
    for (size_t i = 0; i < sl; i++) {
        if (p->last_star && (d[last >> 6] >> (last & 63) & 1))
            return true;
        const uint64_t *row = &p->m[p->cls[(uint8_t)s[i]] * w];
        uint64_t carry = 0, any = 0;
        for (size_t k = 0; k < w; k++) {
            uint64_t x = d[k] & row[k];
            d[k] = (x << 1) | carry | (d[k] & st[k]);
            carry = x >> 63;
        }
        carry = 0;
        for (size_t k = 0; k < w; k++) {
            uint64_t e = d[k] & st[k];
            d[k] |= (e << 1) | carry;
            carry = e >> 63;
            any |= d[k];
        }
        if (!any)
            return false;
    }
    return (d[end >> 6] >> (end & 63) & 1) != 0;
}

static bool lg_run_prog(const struct lossy_glob_prog *p, const char *s, size_t sl)
{
    switch (p->words) {
    case 1: return lg_run_w(p, s, sl, 1);
    case 2: return lg_run_w(p, s, sl, 2);
    case 3: return lg_run_w(p, s, sl, 3);
    case 4: return lg_run_w(p, s, sl, 4);
    default: return lg_run_w(p, s, sl, LOSSY_GLOB_WORDS);
    }
}

static bool lossy_glob_match(const char *g, size_t gl, const char *s, size_t sl)
{
    uint64_t buf[(sizeof(struct lossy_glob_prog) + 257 * LOSSY_GLOB_WORDS * 8) / 8 + 1];
    struct lossy_glob_prog *p = (struct lossy_glob_prog *)buf;
    size_t sz = lg_compile(g, gl, p);
    if (!sz || sz > sizeof buf)
        return false;
    return lg_run_prog(p, s, sl);
}

int lossy_sel_normalize(uint32_t kind, const char *in, size_t len, uint32_t *out_kind, char *out, size_t *out_len)
{
    if (!out_kind || !out || !out_len)
        return TSDB_ERR_INVALID;
    if (len > 0 && (!in || memchr(in, 0, len) != NULL))
        return TSDB_ERR_INVALID;
    switch (kind) {
    case TSDB_LOSSY_SEL_ALL:
        if (len != 0)
            return TSDB_ERR_INVALID;
        out[0] = '\0';
        *out_kind = TSDB_LOSSY_SEL_ALL;
        *out_len = 0;
        return 0;
    case TSDB_LOSSY_SEL_NAME:
        if (len < 1 || len >= TSDB_LOSSY_RULE_PAT_MAX)
            return TSDB_ERR_INVALID;
        memcpy(out, in, len);
        out[len] = '\0';
        *out_kind = TSDB_LOSSY_SEL_NAME;
        *out_len = len;
        return 0;
    case TSDB_LOSSY_SEL_PREFIX:
        if (len >= TSDB_LOSSY_RULE_PAT_MAX)
            return TSDB_ERR_INVALID;
        if (len == 0) {
            out[0] = '\0';
            *out_kind = TSDB_LOSSY_SEL_ALL;
            *out_len = 0;
            return 0;
        }
        memcpy(out, in, len);
        out[len] = '\0';
        *out_kind = TSDB_LOSSY_SEL_PREFIX;
        *out_len = len;
        return 0;
    case TSDB_LOSSY_SEL_GLOB: {
        if (len < 1 || len > LOSSY_GLOB_MAX)
            return TSDB_ERR_INVALID;
        char lit[LOSSY_GLOB_MAX];
        size_t n = 0, nl = 0, stars = 0, qs = 0;
        bool prev_star = false;
        for (size_t i = 0; i < len; i++) {
            char c = in[i];
            if (c == '*') {
                if (!prev_star) {
                    out[n++] = '*';
                    stars++;
                }
                prev_star = true;
                continue;
            }
            prev_star = false;
            if (c == '?') {
                out[n++] = '?';
                qs++;
                continue;
            }
            if (c == '\\') {
                if (i + 1 == len)
                    return TSDB_ERR_INVALID;
                c = in[++i];
            }
            if (lg_special(c))
                out[n++] = '\\';
            out[n++] = c;
            lit[nl++] = c;
        }
        if (stars + qs == 0) {
            memcpy(out, lit, nl);
            n = nl;
            kind = TSDB_LOSSY_SEL_NAME;
        } else if (qs == 0 && stars == 1 && prev_star) {
            memcpy(out, lit, nl);
            n = nl;
            kind = nl ? TSDB_LOSSY_SEL_PREFIX : TSDB_LOSSY_SEL_ALL;
        }
        out[n] = '\0';
        *out_kind = kind;
        *out_len = n;
        return 0;
    }
    default:
        return TSDB_ERR_INVALID;
    }
}

bool lossy_sel_matches(uint32_t kind, const char *pat, size_t pat_len, const char *name, size_t name_len)
{
    switch (kind) {
    case TSDB_LOSSY_SEL_ALL:
        return true;
    case TSDB_LOSSY_SEL_PREFIX:
        return name_len >= pat_len && (pat_len == 0 || memcmp(name, pat, pat_len) == 0);
    case TSDB_LOSSY_SEL_NAME:
        return name_len == pat_len && memcmp(name, pat, pat_len) == 0;
    case TSDB_LOSSY_SEL_GLOB:
        return lossy_glob_match(pat, pat_len, name, name_len);
    default:
        return false;
    }
}

static bool rule_matches_name(const lossy_rule_entry *r, const char *name, size_t name_len)
{
    if (r->sel_kind == TSDB_LOSSY_SEL_GLOB && r->glob_prog)
        return lg_run_prog(r->glob_prog, name, name_len);
    return lossy_sel_matches(r->sel_kind, r->pattern ? r->pattern : "", r->pat_len, name, name_len);
}

static uint32_t lossy_rec_check(const uint8_t *rec, uint64_t off)
{
    return (uint32_t)xxh64(rec + 4, LOSSY_REC_SIZE - 4, off);
}

static uint32_t lossy_buf_check(const uint8_t *rec, size_t total_len, uint64_t off)
{
    return (uint32_t)xxh64(rec + 4, total_len - 4, off);
}

static size_t lossy_rule_rec_size(size_t pat_len) { return LOSSY_RULE_HDR_SIZE + pad8(pat_len); }

static size_t lossy_rec_bytes(const quant_cfg *cfg)
{
    return (cfg && quant_mode_is_filter(cfg->mode)) ? LOSSY_FILTER_REC_SIZE : LOSSY_REC_SIZE;
}

static void lossy_rule_rec_pack(uint8_t *rec, uint64_t off, uint64_t rule_id, uint32_t first_id, uint32_t sel_kind,
                                const char *pat, size_t pat_len, int64_t from_ts, const quant_cfg *cfg,
                                uint32_t rule_flags)
{
    size_t total = lossy_rule_rec_size(pat_len);
    memset(rec, 0, total);
    store32(rec + 4, first_id);
    memcpy(rec + 8, &from_ts, 8);
    rec[16] = cfg->mode;
    rec[17] = (uint8_t)cfg->exp;
    uint16_t fl = (uint16_t)(LOSSY_REC_RULE | ((rule_flags & TSDB_LOSSY_RULE_EXISTING) ? LOSSY_REC_RULE_EXISTING : 0));
    uint16_t sk = (uint16_t)sel_kind;
    uint16_t pl = (uint16_t)pat_len;
    memcpy(rec + 18, &fl, 2);
    memcpy(rec + 20, &sk, 2);
    memcpy(rec + 22, &pl, 2);
    double band = (cfg->mode == QUANT_BOUND || quant_mode_is_filter(cfg->mode)) ? cfg->band : 0.0;
    memcpy(rec + 24, &band, 8);
    memcpy(rec + 32, &rule_id, 8);
    int64_t mg = quant_mode_is_filter(cfg->mode) ? cfg->max_gap_ms : 0;
    memcpy(rec + 40, &mg, 8);
    if (pat_len)
        memcpy(rec + LOSSY_RULE_HDR_SIZE, pat, pat_len);
    store32(rec, lossy_buf_check(rec, total, off));
}

static void lossy_rule_drop_pack(uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint64_t rule_id, uint32_t end_id)
{
    memset(rec, 0, LOSSY_REC_SIZE);
    store32(rec + 4, end_id);
    memcpy(rec + 8, &rule_id, 8);
    uint16_t fl = LOSSY_REC_RULE_DROP;
    memcpy(rec + 18, &fl, 2);
    store32(rec, lossy_rec_check(rec, off));
}

static bool lossy_rule_drop_unpack(const uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint64_t *rule_id, uint32_t *end_id)
{
    if (load32(rec) != lossy_rec_check(rec, off))
        return false;
    uint16_t fl;
    memcpy(&fl, rec + 18, 2);
    if (fl != LOSSY_REC_RULE_DROP)
        return false;
    if (rec[16] != 0 || rec[17] != 0 || load32(rec + 20) != 0)
        return false;
    uint64_t z;
    memcpy(&z, rec + 24, 8);
    if (z != 0)
        return false;
    uint64_t rid;
    memcpy(&rid, rec + 8, 8);
    if (rid == 0)
        return false;
    *rule_id = rid;
    *end_id = load32(rec + 4);
    return true;
}

static int lossy_rule_rec_unpack_fd(int fd, uint64_t off, uint64_t fsz, uint64_t *rule_id, uint32_t *first_id,
                                    uint32_t *sel_kind, uint32_t *rule_flags, int64_t *from_ts, quant_cfg *cfg,
                                    char *pat_out, size_t *pat_len_out, size_t *total_out)
{
    if (off + LOSSY_RULE_HDR_SIZE > fsz)
        return TSDB_ERR_CORRUPT;
    uint8_t hdr[LOSSY_RULE_HDR_SIZE];
    if (pread(fd, hdr, sizeof hdr, (off_t)off) != (ssize_t)sizeof hdr)
        return TSDB_ERR_IO;
    uint16_t fl, sk, pl;
    memcpy(&fl, hdr + 18, 2);
    memcpy(&sk, hdr + 20, 2);
    memcpy(&pl, hdr + 22, 2);
    if ((fl & LOSSY_REC_RULE) == 0 || (fl & ~(LOSSY_REC_RULE | LOSSY_REC_RULE_EXISTING)) != 0)
        return TSDB_ERR_CORRUPT;
    if (sk > TSDB_LOSSY_SEL_GLOB || pl >= TSDB_LOSSY_RULE_PAT_MAX)
        return TSDB_ERR_CORRUPT;
    if (sk == TSDB_LOSSY_SEL_ALL ? pl != 0 : pl == 0)
        return TSDB_ERR_CORRUPT;
    if (sk == TSDB_LOSSY_SEL_GLOB && pl > LOSSY_GLOB_MAX * 2)
        return TSDB_ERR_CORRUPT;
    size_t total = lossy_rule_rec_size(pl);
    if (off + total > fsz)
        return TSDB_ERR_CORRUPT;
    int64_t max_gap = 0;
    memcpy(&max_gap, hdr + 40, 8);
    uint64_t rid = 0;
    memcpy(&rid, hdr + 32, 8);
    if (rid == 0)
        return TSDB_ERR_CORRUPT;
    int64_t ft;
    memcpy(&ft, hdr + 8, 8);
    if (ft == INT64_MAX)
        return TSDB_ERR_CORRUPT;
    quant_cfg c = {.mode = hdr[16], .exp = (int8_t)hdr[17], .max_gap_ms = max_gap};
    memcpy(&c.band, hdr + 24, 8);
    if (c.mode > QUANT_SWINGDOOR)
        return TSDB_ERR_CORRUPT;
    if (!quant_mode_is_filter(c.mode) && max_gap != 0)
        return TSDB_ERR_CORRUPT;
    if (c.mode != QUANT_BOUND && !quant_mode_is_filter(c.mode)) {
        uint64_t bb;
        memcpy(&bb, &c.band, 8);
        if (bb != 0)
            return TSDB_ERR_CORRUPT;
    } else if (c.mode == QUANT_BOUND && (!isfinite(c.band) || !(c.band > 0.0) || c.exp != 0)) {
        return TSDB_ERR_CORRUPT;
    }
    if (!quant_cfg_valid(TSDB_FLOAT64, &c))
        return TSDB_ERR_CORRUPT;
    uint8_t stack_buf[256];
    uint8_t *buf = total <= sizeof stack_buf ? stack_buf : malloc(total);
    if (!buf)
        return TSDB_ERR_NOMEM;
    if (pread(fd, buf, total, (off_t)off) != (ssize_t)total) {
        if (buf != stack_buf)
            free(buf);
        return TSDB_ERR_IO;
    }
    bool ok = load32(buf) == lossy_buf_check(buf, total, off);
    if (ok) {
        for (size_t i = LOSSY_RULE_HDR_SIZE + pl; i < total; i++)
            if (buf[i] != 0) {
                ok = false;
                break;
            }
    }
    if (ok && pl > 0 && memchr(buf + LOSSY_RULE_HDR_SIZE, 0, pl) != NULL)
        ok = false;
    if (ok) {
        *rule_id = rid;
        *first_id = load32(buf + 4);
        *sel_kind = sk;
        *rule_flags = (fl & LOSSY_REC_RULE_EXISTING) ? TSDB_LOSSY_RULE_EXISTING : 0;
        *from_ts = ft;
        *cfg = c;
        if (pat_out && pl > 0)
            memcpy(pat_out, buf + LOSSY_RULE_HDR_SIZE, pl);
        if (pat_out)
            pat_out[pl] = '\0';
        *pat_len_out = pl;
        *total_out = total;
    }
    if (buf != stack_buf)
        free(buf);
    return ok ? 0 : TSDB_ERR_CORRUPT;
}

void lossy_rec_pack(uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                    uint16_t flags)
{
    memset(rec, 0, LOSSY_REC_SIZE);
    store32(rec + 4, sid);
    memcpy(rec + 8, &from_ts, 8);
    rec[16] = cfg->mode;
    rec[17] = (uint8_t)cfg->exp;
    memcpy(rec + 18, &flags, 2);
    double band = cfg->mode == QUANT_BOUND ? cfg->band : 0.0;
    memcpy(rec + 24, &band, 8);
    store32(rec, lossy_rec_check(rec, off));
}

void lossy_filter_rec_pack(uint8_t rec[LOSSY_FILTER_REC_SIZE], uint64_t off, uint32_t sid, int64_t from_ts,
                           const quant_cfg *cfg, uint16_t flags)
{
    memset(rec, 0, LOSSY_FILTER_REC_SIZE);
    store32(rec + 4, sid);
    memcpy(rec + 8, &from_ts, 8);
    rec[16] = cfg->mode;
    rec[17] = 0;
    uint16_t fl = (uint16_t)((flags & LOSSY_REC_CREATE) | LOSSY_REC_FILTER);
    memcpy(rec + 18, &fl, 2);
    memcpy(rec + 24, &cfg->band, 8);
    memcpy(rec + 32, &cfg->max_gap_ms, 8);
    store32(rec, lossy_buf_check(rec, LOSSY_FILTER_REC_SIZE, off));
}

int64_t lossy_summary_min_horizon_ms(void)
{
#ifdef TSDB_TEST_HOOKS
    int64_t ov = atomic_load_explicit(&eng_test_summary_min_horizon_ms, memory_order_relaxed);
    if (ov > 0)
        return ov;
#endif
    return TSDB_SUMMARY_MIN_HORIZON_MS;
}

bool lossy_summary_type_ok(int type)
{
    return type == TSDB_FLOAT32 || type == TSDB_FLOAT64 || type == TSDB_INT64 || type == TSDB_COUNTER;
}

bool lossy_summary_pol_valid(int type, const tsdb_summary_policy *pol, int64_t partition_ms)
{
    if (!pol || !lossy_summary_type_ok(type))
        return false;
    if (pol->summarize_after_ms == 0 && pol->interval_ms == 0)
        return true;
    if (pol->summarize_after_ms <= 0 || pol->interval_ms <= 0)
        return false;
    int64_t min_h = lossy_summary_min_horizon_ms();
    if (pol->summarize_after_ms < min_h || pol->summarize_after_ms < pol->interval_ms)
        return false;
    if (pol->interval_ms < TSDB_SUMMARY_MIN_INTERVAL_MS || pol->interval_ms > TSDB_SUMMARY_MAX_INTERVAL_MS)
        return false;
    if (86400000LL % pol->interval_ms != 0)
        return false;
    if (lossy_mutant_get() != LOSSY_MUT_SUMMARY_CROSS_PART) {
        if (partition_ms <= 0 || partition_ms % pol->interval_ms != 0)
            return false;
    }
    return true;
}

void lossy_summary_rec_pack(uint8_t rec[LOSSY_SUMMARY_REC_SIZE], uint64_t off, uint32_t sid,
                            const tsdb_summary_policy *pol)
{
    memset(rec, 0, LOSSY_SUMMARY_REC_SIZE);
    store32(rec + 4, sid);
    memcpy(rec + 8, &pol->summarize_after_ms, 8);
    uint16_t fl = LOSSY_REC_SUMMARY;
    memcpy(rec + 18, &fl, 2);
    memcpy(rec + 24, &pol->interval_ms, 8);
    store32(rec, lossy_buf_check(rec, LOSSY_SUMMARY_REC_SIZE, off));
}

static bool lossy_summary_rec_unpack(const uint8_t rec[LOSSY_SUMMARY_REC_SIZE], uint64_t off, uint32_t *sid,
                                     tsdb_summary_policy *pol)
{
    if (load32(rec) != lossy_buf_check(rec, LOSSY_SUMMARY_REC_SIZE, off))
        return false;
    if (rec[16] != 0 || rec[17] != 0 || load32(rec + 20) != 0)
        return false;
    uint64_t rsv;
    memcpy(&rsv, rec + 32, 8);
    if (rsv != 0)
        return false;
    uint16_t fl;
    memcpy(&fl, rec + 18, 2);
    if (fl != LOSSY_REC_SUMMARY)
        return false;
    int64_t after, iv;
    memcpy(&after, rec + 8, 8);
    memcpy(&iv, rec + 24, 8);
    /* (after == 0, iv == 0): disabled, no interval lock.
     * (after == 0, iv > 0): disabled, locked_interval_ms = iv (atomic lock record).
     * (after > 0, iv > 0): active policy. */
    if (after < 0 || iv < 0 || (after > 0 && iv == 0))
        return false;
    if (iv > 0 && (iv < TSDB_SUMMARY_MIN_INTERVAL_MS || iv > TSDB_SUMMARY_MAX_INTERVAL_MS || 86400000LL % iv != 0))
        return false;
    if (sid)
        *sid = load32(rec + 4);
    if (pol) {
        pol->summarize_after_ms = after;
        pol->interval_ms = iv;
    }
    return true;
}

static void lossy_sum_rule_rec_pack(uint8_t *rec, uint64_t off, uint64_t rule_id, uint32_t first_id, uint32_t sel_kind,
                                    const char *pat, size_t pat_len, const tsdb_summary_policy *pol,
                                    uint32_t rule_flags)
{
    size_t total = LOSSY_RULE_HDR_SIZE + pad8(pat_len);
    memset(rec, 0, total);
    store32(rec + 4, first_id);
    memcpy(rec + 8, &pol->summarize_after_ms, 8);
    uint16_t fl = (uint16_t)(LOSSY_REC_RULE | LOSSY_REC_SUMMARY |
                             ((rule_flags & TSDB_LOSSY_RULE_EXISTING) ? LOSSY_REC_RULE_EXISTING : 0));
    uint16_t sk = (uint16_t)sel_kind;
    uint16_t pl = (uint16_t)pat_len;
    memcpy(rec + 18, &fl, 2);
    memcpy(rec + 20, &sk, 2);
    memcpy(rec + 22, &pl, 2);
    memcpy(rec + 24, &pol->interval_ms, 8);
    memcpy(rec + 32, &rule_id, 8);
    if (pat_len > 0)
        memcpy(rec + LOSSY_RULE_HDR_SIZE, pat, pat_len);
    store32(rec, lossy_buf_check(rec, total, off));
}

static void lossy_sum_rule_drop_pack(uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint64_t rule_id, uint32_t end_id)
{
    memset(rec, 0, LOSSY_REC_SIZE);
    store32(rec + 4, end_id);
    memcpy(rec + 8, &rule_id, 8);
    uint16_t fl = LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY;
    memcpy(rec + 18, &fl, 2);
    store32(rec, lossy_buf_check(rec, LOSSY_REC_SIZE, off));
}

static bool lossy_sum_rule_drop_unpack(const uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint64_t *rule_id,
                                       uint32_t *end_id)
{
    if (load32(rec) != lossy_buf_check(rec, LOSSY_REC_SIZE, off))
        return false;
    uint16_t fl;
    memcpy(&fl, rec + 18, 2);
    if (fl != (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY))
        return false;
    if (rec[16] != 0 || rec[17] != 0 || load32(rec + 20) != 0)
        return false;
    uint64_t z;
    memcpy(&z, rec + 24, 8);
    if (z != 0)
        return false;
    uint64_t rid;
    memcpy(&rid, rec + 8, 8);
    if (rid == 0)
        return false;
    if (rule_id)
        *rule_id = rid;
    if (end_id)
        *end_id = load32(rec + 4);
    return true;
}

static int lossy_sum_rule_rec_unpack_fd(int fd, uint64_t off, uint64_t fsz, uint64_t *rule_id, uint32_t *first_id,
                                        uint32_t *sel_kind, uint32_t *rule_flags, tsdb_summary_policy *pol,
                                        char *pat_out, size_t *pat_len_out, size_t *total_out)
{
    if (off + LOSSY_RULE_HDR_SIZE > fsz)
        return TSDB_ERR_CORRUPT;
    uint8_t hdr[LOSSY_RULE_HDR_SIZE];
    if (pread(fd, hdr, LOSSY_RULE_HDR_SIZE, (off_t)off) != LOSSY_RULE_HDR_SIZE)
        return TSDB_ERR_IO;
    uint16_t fl, sk, pl;
    memcpy(&fl, hdr + 18, 2);
    memcpy(&sk, hdr + 20, 2);
    memcpy(&pl, hdr + 22, 2);
    if ((fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) != (LOSSY_REC_RULE | LOSSY_REC_SUMMARY) ||
        (fl & ~(LOSSY_REC_RULE | LOSSY_REC_SUMMARY | LOSSY_REC_RULE_EXISTING)) != 0)
        return TSDB_ERR_CORRUPT;
    if (hdr[16] != 0 || hdr[17] != 0 || sk > TSDB_LOSSY_SEL_GLOB || pl >= TSDB_LOSSY_RULE_PAT_MAX)
        return TSDB_ERR_CORRUPT;
    if (sk == TSDB_LOSSY_SEL_ALL ? pl != 0 : pl == 0)
        return TSDB_ERR_CORRUPT;
    uint64_t rsv;
    memcpy(&rsv, hdr + 40, 8);
    if (rsv != 0)
        return TSDB_ERR_CORRUPT;
    size_t padded = pad8(pl);
    size_t total = LOSSY_RULE_HDR_SIZE + padded;
    if (off + total > fsz)
        return TSDB_ERR_CORRUPT;
    uint8_t stack_buf[LOSSY_RULE_HDR_SIZE + 128];
    uint8_t *buf = total <= sizeof stack_buf ? stack_buf : malloc(total);
    if (!buf)
        return TSDB_ERR_NOMEM;
    memcpy(buf, hdr, LOSSY_RULE_HDR_SIZE);
    if (padded > 0 && pread(fd, buf + LOSSY_RULE_HDR_SIZE, padded, (off_t)(off + LOSSY_RULE_HDR_SIZE)) != (ssize_t)padded) {
        if (buf != stack_buf)
            free(buf);
        return TSDB_ERR_IO;
    }
    bool ok = load32(buf) == lossy_buf_check(buf, total, off);
    if (ok) {
        for (size_t i = pl; i < padded; i++) {
            if (buf[LOSSY_RULE_HDR_SIZE + i] != 0) {
                ok = false;
                break;
            }
        }
    }
    if (ok && pl > 0 && memchr(buf + LOSSY_RULE_HDR_SIZE, 0, pl) != NULL)
        ok = false;
    uint64_t rid = 0;
    int64_t after = 0, iv = 0;
    if (ok) {
        memcpy(&after, buf + 8, 8);
        memcpy(&iv, buf + 24, 8);
        memcpy(&rid, buf + 32, 8);
        if (rid == 0 || after < 0 || iv < 0 || (after == 0 && iv != 0) || (after > 0 && iv == 0))
            ok = false;
    }
    if (ok) {
        if (rule_id)
            *rule_id = rid;
        if (first_id)
            *first_id = load32(buf + 4);
        if (sel_kind)
            *sel_kind = sk;
        if (rule_flags)
            *rule_flags = (fl & LOSSY_REC_RULE_EXISTING) ? TSDB_LOSSY_RULE_EXISTING : 0;
        if (pol) {
            pol->summarize_after_ms = after;
            pol->interval_ms = iv;
        }
        if (pat_out && pl > 0) {
            memcpy(pat_out, buf + LOSSY_RULE_HDR_SIZE, pl);
            pat_out[pl] = '\0';
        } else if (pat_out) {
            pat_out[0] = '\0';
        }
        if (pat_len_out)
            *pat_len_out = pl;
        if (total_out)
            *total_out = total;
    }
    if (buf != stack_buf)
        free(buf);
    return ok ? 0 : TSDB_ERR_CORRUPT;
}

static size_t lossy_rec_pack_any(uint8_t *rec, uint64_t off, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                                 uint16_t flags)
{
    if (quant_mode_is_filter(cfg->mode)) {
        lossy_filter_rec_pack(rec, off, sid, from_ts, cfg, flags);
        return LOSSY_FILTER_REC_SIZE;
    }
    lossy_rec_pack(rec, off, sid, from_ts, cfg, (uint16_t)(flags & LOSSY_REC_CREATE));
    return LOSSY_REC_SIZE;
}

static bool lossy_filter_rec_unpack(const uint8_t rec[LOSSY_FILTER_REC_SIZE], uint64_t off, uint32_t *sid,
                                    int64_t *from_ts, quant_cfg *cfg, uint16_t *flags)
{
    if (load32(rec) != lossy_buf_check(rec, LOSSY_FILTER_REC_SIZE, off))
        return false;
    if (load32(rec + 20) != 0)
        return false;
    uint16_t fl;
    memcpy(&fl, rec + 18, 2);
    if ((fl & LOSSY_REC_FILTER) == 0 || (fl & ~(LOSSY_REC_FILTER | LOSSY_REC_CREATE)) != 0)
        return false;
    quant_cfg c = {0};
    c.mode = rec[16];
    c.exp = (int8_t)rec[17];
    memcpy(&c.band, rec + 24, 8);
    memcpy(&c.max_gap_ms, rec + 32, 8);
    if (!quant_mode_is_filter(c.mode) || !quant_cfg_valid(TSDB_FLOAT64, &c))
        return false;
    *sid = load32(rec + 4);
    memcpy(from_ts, rec + 8, 8);
    *cfg = c;
    *flags = (uint16_t)(fl & LOSSY_REC_CREATE);
    return true;
}

static bool lossy_rec_unpack(const uint8_t rec[LOSSY_REC_SIZE], uint64_t off, uint32_t *sid, int64_t *from_ts,
                             quant_cfg *cfg, uint16_t *flags)
{
    if (load32(rec) != lossy_rec_check(rec, off))
        return false;
    uint32_t res = load32(rec + 20);
    if (res != 0)
        return false;
    uint16_t fl;
    memcpy(&fl, rec + 18, 2);
    if ((fl & ~LOSSY_REC_CREATE) != 0)
        return false;
    uint32_t s = load32(rec + 4);
    int64_t ft;
    memcpy(&ft, rec + 8, 8);
    quant_cfg c = {0};
    c.mode = rec[16];
    c.exp = (int8_t)rec[17];
    memcpy(&c.band, rec + 24, 8);
    if (c.mode > QUANT_BOUND)
        return false;
    if (c.mode != QUANT_BOUND) {
        uint64_t bb;
        memcpy(&bb, &c.band, 8);
        if (bb != 0)
            return false;
    } else if (!isfinite(c.band) || !(c.band > 0.0) || c.exp != 0) {
        return false;
    }
    *sid = s;
    *from_ts = ft;
    *cfg = c;
    *flags = fl;
    return true;
}

bool lossy_from_api(int type, const tsdb_lossy *in, quant_cfg *out)
{
    if (!in || !out)
        return false;
    if (in->mode < TSDB_LOSSY_NONE || in->mode > TSDB_LOSSY_SWINGDOOR)
        return false;
    if (in->exp < -128 || in->exp > 127)
        return false;
    quant_cfg c = {
        .mode = (uint8_t)in->mode,
        .exp = (int8_t)in->exp,
        .band = in->band,
        .max_gap_ms = in->max_gap_ms,
    };
    if (!quant_cfg_valid(type, &c))
        return false;
    if (c.mode != QUANT_BOUND && !quant_mode_is_filter(c.mode)) {
        uint64_t bb;
        memcpy(&bb, &c.band, 8);
        if (bb != 0)
            return false;
    }
    *out = c;
    return true;
}

void lossy_to_api(const lossy_entry *in, tsdb_lossy *out)
{
    if (!in) {
        out->mode = TSDB_LOSSY_NONE;
        out->exp = 0;
        out->band = 0.0;
        out->from_ts = TSDB_LOSSY_TS_ALL;
        out->max_gap_ms = 0;
        return;
    }
    out->mode = (tsdb_lossy_mode)in->cfg.mode;
    out->exp = in->cfg.exp;
    out->band = in->cfg.band;
    out->from_ts = in->from_ts;
    out->max_gap_ms = in->cfg.max_gap_ms;
}

static bool quant_cfg_equal(const quant_cfg *a, const quant_cfg *b)
{
    if (a->mode != b->mode || a->exp != b->exp || a->max_gap_ms != b->max_gap_ms)
        return false;
    uint64_t ba, bb;
    memcpy(&ba, &a->band, 8);
    memcpy(&bb, &b->band, 8);
    return ba == bb;
}

bool lossy_is_finer(int type, const quant_cfg *old_c, const quant_cfg *new_c)
{
    if (!old_c || old_c->mode == QUANT_NONE)
        return false; /* lossless -> anything is coarser (or unchanged) */
    if (!new_c || new_c->mode == QUANT_NONE)
        return true; /* lossy -> lossless is always finer */
    bool old_flt = quant_mode_is_filter(old_c->mode);
    bool new_flt = quant_mode_is_filter(new_c->mode);
    if (old_flt || new_flt) {
        if (old_c->mode != new_c->mode)
            return true; /* switching modes */
        if (new_c->band < old_c->band)
            return true; /* shrinking band */
        /* max_gap_ms: 0 means unbounded gap; positive is tighter forced-write interval */
        if (new_c->max_gap_ms > 0 && (old_c->max_gap_ms == 0 || new_c->max_gap_ms < old_c->max_gap_ms))
            return true;
        return false;
    }
    bool old_rel = old_c->mode == QUANT_MANTISSA;
    bool new_rel = new_c->mode == QUANT_MANTISSA;
    if (old_rel != new_rel)
        return true; /* switching between absolute and relative error units: treat as finer */
    if (old_rel)
        return new_c->exp > old_c->exp; /* more mantissa bits = tighter relative error */
    return quant_abs_error(type, new_c) < quant_abs_error(type, old_c);
}

/* ---- In-memory table (caller holds lossy_rw wrlock or open-time exclusive) ---- */

static int hist_ensure(lossy_state *ls, uint32_t sid)
{
    if (sid < ls->cap)
        return 0;
    size_t ncap = ls->cap ? ls->cap : 64;
    while (ncap <= sid)
        ncap *= 2;
    lossy_hist *nh = realloc(ls->h, ncap * sizeof *nh);
    if (!nh)
        return TSDB_ERR_NOMEM;
    memset(nh + ls->cap, 0, (ncap - ls->cap) * sizeof *nh);
    ls->h = nh;
    ls->cap = ncap;
    return 0;
}

static int hist_reserve_n_locked(lossy_state *ls, uint32_t sid, uint32_t extra)
{
    int rc = hist_ensure(ls, sid);
    if (rc)
        return rc;
    lossy_hist *h = &ls->h[sid];
    uint32_t need = h->n + extra;
    if (need > h->cap) {
        uint32_t nc = h->cap ? h->cap : 4;
        while (nc < need)
            nc *= 2;
        lossy_entry *ne = realloc(h->e, nc * sizeof *ne);
        if (!ne)
            return TSDB_ERR_NOMEM;
        h->e = ne;
        h->cap = nc;
    }
    return 0;
}

static int hist_reserve_locked(lossy_state *ls, uint32_t sid)
{
    return hist_reserve_n_locked(ls, sid, 1);
}

static bool quant_mode_is_quant(uint8_t mode) { return mode != QUANT_NONE && !quant_mode_is_filter(mode); }

static int hist_push_seq(lossy_state *ls, uint32_t sid, int64_t from_ts, const quant_cfg *cfg, bool replace_create,
                         uint64_t finer_seq)
{
    int rc = hist_reserve_locked(ls, sid);
    if (rc)
        return rc;
    lossy_hist *h = &ls->h[sid];
    bool was_lossy = h->n > 0 && h->e[h->n - 1].cfg.mode != QUANT_NONE;
    if (replace_create) {
        h->n = 0;
        h->has_quant = false;
    } else if (h->n > 0) {
        if (from_ts <= h->e[h->n - 1].from_ts)
            return TSDB_ERR_CORRUPT;
        if (h->n >= TSDB_LOSSY_HISTORY_MAX)
            return TSDB_ERR_CORRUPT;
    }
    h->e[h->n].from_ts = from_ts;
    h->e[h->n].cfg = *cfg;
    h->e[h->n].finer_seq = finer_seq;
    h->n++;
    if (quant_mode_is_quant(cfg->mode))
        h->has_quant = true;
    bool now_lossy = cfg->mode != QUANT_NONE;
    if (!was_lossy && now_lossy)
        ls->active_lossy_series++;
    else if (was_lossy && !now_lossy && ls->active_lossy_series > 0)
        ls->active_lossy_series--;
    return 0;
}

static void lossy_free_rules(lossy_state *ls)
{
    for (size_t i = 0; i < ls->nrules; i++) {
        free(ls->rules[i].pattern);
        free(ls->rules[i].glob_prog);
    }
    free(ls->rules);
    ls->rules = NULL;
    ls->nrules = 0;
    ls->rcap = 0;
    ls->next_rule_id = 1;
    atomic_store_explicit(&ls->has_rules, false, memory_order_release);
}

static int rule_push_locked(lossy_state *ls, uint64_t rule_id, uint32_t first_id, uint32_t end_id, uint32_t sel_kind,
                            const char *pat, size_t pat_len, int64_t from_ts, const quant_cfg *cfg, uint32_t flags,
                            uint64_t next_off)
{
    if (ls->nrules == ls->rcap) {
        size_t nc = ls->rcap ? ls->rcap * 2 : 8;
        lossy_rule_entry *nr = realloc(ls->rules, nc * sizeof *nr);
        if (!nr)
            return TSDB_ERR_NOMEM;
        ls->rules = nr;
        ls->rcap = nc;
    }
    char *pc = NULL;
    if (pat_len > 0) {
        pc = malloc(pat_len + 1);
        if (!pc)
            return TSDB_ERR_NOMEM;
        memcpy(pc, pat, pat_len);
        pc[pat_len] = '\0';
    }
    struct lossy_glob_prog *gp = NULL;
    if (sel_kind == TSDB_LOSSY_SEL_GLOB && pat_len > 0) {
        size_t need = lg_compile(pat, pat_len, NULL);
        if (!need) {
            free(pc);
            return TSDB_ERR_INVALID;
        }
        gp = malloc(need);
        if (!gp) {
            free(pc);
            return TSDB_ERR_NOMEM;
        }
        lg_compile(pat, pat_len, gp);
    }
    lossy_rule_entry *r = &ls->rules[ls->nrules++];
    r->id = rule_id;
    r->first_id = first_id;
    r->end_id = end_id;
    r->sel_kind = sel_kind;
    r->flags = flags;
    r->from_ts = from_ts;
    r->cfg = *cfg;
    r->pat_len = (uint16_t)pat_len;
    r->pattern = pc;
    r->glob_prog = gp;
    r->next_off = next_off;
    r->drop_off = 0;
    r->existing_deferred = false;
    if (rule_id >= ls->next_rule_id)
        ls->next_rule_id = rule_id + 1;
    atomic_store_explicit(&ls->has_rules, true, memory_order_release);
    return 0;
}

static ssize_t rule_find_idx_locked(const lossy_state *ls, uint64_t rule_id)
{
    for (size_t i = 0; i < ls->nrules; i++)
        if (ls->rules[i].id == rule_id)
            return (ssize_t)i;
    return -1;
}

/* Sets a single rule-derived entry on h[sid] (replaces any prior rule-only entry; caller holds lossy_rw wrlock). */
static int hist_set_rule_locked(lossy_state *ls, uint32_t sid, int64_t from_ts, const quant_cfg *cfg)
{
    int rc = hist_reserve_locked(ls, sid);
    if (rc)
        return rc;
    lossy_hist *h = &ls->h[sid];
    bool was_lossy = h->n > 0 && h->e[h->n - 1].cfg.mode != QUANT_NONE;
    h->n = 1;
    h->e[0].from_ts = from_ts;
    h->e[0].cfg = *cfg;
    h->e[0].finer_seq = 0;
    h->has_explicit = false;
    h->has_quant = quant_mode_is_quant(cfg->mode);
    bool now_lossy = cfg->mode != QUANT_NONE;
    if (!was_lossy && now_lossy)
        ls->active_lossy_series++;
    else if (was_lossy && !now_lossy && ls->active_lossy_series > 0)
        ls->active_lossy_series--;
    return 0;
}

static void hist_clear_rule_locked(lossy_state *ls, uint32_t sid)
{
    if (sid >= ls->cap)
        return;
    lossy_hist *h = &ls->h[sid];
    if (h->has_explicit || h->n == 0)
        return;
    bool was_lossy = h->e[h->n - 1].cfg.mode != QUANT_NONE;
    h->n = 0;
    h->has_quant = false;
    if (was_lossy && ls->active_lossy_series > 0)
        ls->active_lossy_series--;
}

/* Recomputes rule-derived entry for `sid` from active rules matching [first_id, end_id). */
static int lossy_recompute_future_sid_locked(eng *db, uint32_t sid, const char *name, size_t name_len, int stype)
{
    lossy_state *ls = &db->lossy;
    const lossy_rule_entry *match = NULL;
    for (size_t i = ls->nrules; i > 0; i--) {
        const lossy_rule_entry *r = &ls->rules[i - 1];
        if (sid < r->first_id || sid >= r->end_id)
            continue;
        if (stype != TSDB_FLOAT32 && stype != TSDB_FLOAT64)
            continue;
        if (!quant_cfg_valid(stype, &r->cfg))
            continue;
        if (rule_matches_name(r, name, name_len)) {
            match = r;
            break;
        }
    }
    if (!match) {
        hist_clear_rule_locked(ls, sid);
        return 0;
    }
    return hist_set_rule_locked(ls, sid, match->from_ts, &match->cfg);
}

static void lossy_free_sum_rules(lossy_state *ls)
{
    for (size_t i = 0; i < ls->nsum_rules; i++) {
        free(ls->sum_rules[i].pattern);
        free(ls->sum_rules[i].glob_prog);
    }
    free(ls->sum_rules);
    ls->sum_rules = NULL;
    ls->nsum_rules = 0;
    ls->sum_rcap = 0;
    ls->next_sum_rule_id = 1;
    atomic_store_explicit(&ls->has_sum_rules, false, memory_order_release);
}

static int sum_reserve_locked(lossy_state *ls, uint32_t sid)
{
    if (sid < ls->sum_cap)
        return 0;
    size_t ncap = ls->sum_cap ? ls->sum_cap : 64;
    while (ncap <= sid)
        ncap *= 2;
    lossy_sum_entry *ns = realloc(ls->sum, ncap * sizeof *ns);
    if (!ns)
        return TSDB_ERR_NOMEM;
    memset(ns + ls->sum_cap, 0, (ncap - ls->sum_cap) * sizeof *ns);
    for (size_t i = ls->sum_cap; i < ncap; i++)
        ns[i].phys_sum_max_ts = INT64_MIN;
    ls->sum = ns;
    ls->sum_cap = ncap;
    return 0;
}

void summary_note_phys_batch(eng *db, const uint32_t *sids, const int64_t *ts_max, size_t n)
{
    if (!n)
        return;
    uint32_t max_sid = 0;
    for (size_t i = 0; i < n; i++) {
        if (sids[i] > max_sid)
            max_sid = sids[i];
    }
    pthread_rwlock_wrlock(&db->lossy_rw);
    if (sum_reserve_locked(&db->lossy, max_sid) == 0) {
        for (size_t i = 0; i < n; i++) {
            uint32_t sid = sids[i];
            if (ts_max[i] > db->lossy.sum[sid].phys_sum_max_ts)
                db->lossy.sum[sid].phys_sum_max_ts = ts_max[i];
        }
        atomic_store_explicit(&db->has_summary, true, memory_order_release);
    }
    pthread_rwlock_unlock(&db->lossy_rw);
}

static int sum_rule_push_locked(lossy_state *ls, uint64_t rule_id, uint32_t first_id, uint32_t end_id, uint32_t sel_kind,
                                const char *pat, size_t pat_len, const tsdb_summary_policy *pol, uint32_t flags,
                                uint64_t next_off)
{
    if (ls->nsum_rules == ls->sum_rcap) {
        size_t nc = ls->sum_rcap ? ls->sum_rcap * 2 : 8;
        lossy_sum_rule_entry *nr = realloc(ls->sum_rules, nc * sizeof *nr);
        if (!nr)
            return TSDB_ERR_NOMEM;
        ls->sum_rules = nr;
        ls->sum_rcap = nc;
    }
    char *pc = NULL;
    if (pat_len > 0) {
        pc = malloc(pat_len + 1);
        if (!pc)
            return TSDB_ERR_NOMEM;
        memcpy(pc, pat, pat_len);
        pc[pat_len] = '\0';
    }
    struct lossy_glob_prog *gp = NULL;
    if (sel_kind == TSDB_LOSSY_SEL_GLOB && pat_len > 0) {
        size_t need = lg_compile(pat, pat_len, NULL);
        if (!need) {
            free(pc);
            return TSDB_ERR_INVALID;
        }
        gp = malloc(need);
        if (!gp) {
            free(pc);
            return TSDB_ERR_NOMEM;
        }
        lg_compile(pat, pat_len, gp);
    }
    lossy_sum_rule_entry *r = &ls->sum_rules[ls->nsum_rules++];
    r->id = rule_id;
    r->first_id = first_id;
    r->end_id = end_id;
    r->sel_kind = sel_kind;
    r->flags = flags;
    r->policy = *pol;
    r->pat_len = (uint16_t)pat_len;
    r->pattern = pc;
    r->glob_prog = gp;
    r->next_off = next_off;
    r->drop_off = 0;
    if (rule_id >= ls->next_sum_rule_id)
        ls->next_sum_rule_id = rule_id + 1;
    atomic_store_explicit(&ls->has_sum_rules, true, memory_order_release);
    return 0;
}

static ssize_t sum_rule_find_idx_locked(const lossy_state *ls, uint64_t rule_id)
{
    for (size_t i = 0; i < ls->nsum_rules; i++)
        if (ls->sum_rules[i].id == rule_id)
            return (ssize_t)i;
    return -1;
}

static bool sum_rule_matches_name(const lossy_sum_rule_entry *r, const char *name, size_t name_len)
{
    if (r->sel_kind == TSDB_LOSSY_SEL_ALL)
        return true;
    if (r->sel_kind == TSDB_LOSSY_SEL_GLOB && r->glob_prog)
        return lg_run_prog(r->glob_prog, name, name_len);
    return lossy_sel_matches(r->sel_kind, r->pattern ? r->pattern : "", r->pat_len, name, name_len);
}

static int lossy_recompute_sum_sid_locked(eng *db, uint32_t sid, const char *name, size_t name_len, int stype)
{
    if (!lossy_summary_type_ok(stype))
        return 0;
    lossy_state *ls = &db->lossy;
    const lossy_sum_rule_entry *match = NULL;
    for (size_t i = ls->nsum_rules; i > 0; i--) {
        const lossy_sum_rule_entry *r = &ls->sum_rules[i - 1];
        if (sid < r->first_id || sid >= r->end_id)
            continue;
        if (sum_rule_matches_name(r, name, name_len)) {
            match = r;
            break;
        }
    }
    if (!match) {
        if (sid < ls->sum_cap && !ls->sum[sid].has_explicit) {
            ls->sum[sid].summarize_after_ms = 0;
            ls->sum[sid].interval_ms = 0;
            ls->sum[sid].locked_interval_ms = 0;
        }
        return 0;
    }
    int rc = sum_reserve_locked(ls, sid);
    if (rc)
        return rc;
    ls->sum[sid].summarize_after_ms = match->policy.summarize_after_ms;
    ls->sum[sid].interval_ms = match->policy.interval_ms;
    ls->sum[sid].locked_interval_ms = match->policy.interval_ms;
    ls->sum[sid].has_explicit = false;
    if (match->policy.summarize_after_ms > 0)
        atomic_store_explicit(&db->has_summary, true, memory_order_release);
    return 0;
}

static int lossy_resolve_sum_created_locked(eng *db, uint32_t sid)
{
    if (sid < db->lossy.sum_cap && db->lossy.sum[sid].has_explicit)
        return 0;
    const char *sn = series_name(&db->series, sid);
    if (!sn)
        return 0;
    return lossy_recompute_sum_sid_locked(db, sid, sn, strlen(sn), series_type(&db->series, sid));
}

static void lossy_free_entries(lossy_state *ls)
{
    for (size_t i = 0; i < ls->cap; i++)
        free(ls->h[i].e);
    free(ls->h);
    ls->h = NULL;
    ls->cap = 0;
    lossy_free_rules(ls);
    free(ls->sum);
    ls->sum = NULL;
    ls->sum_cap = 0;
    lossy_free_sum_rules(ls);
    free(ls->cut_tail);
    ls->cut_tail = NULL;
    ls->cut_tail_len = 0;
}

static int lossy_save_tail(lossy_state *ls, int fd, uint64_t off, uint64_t fsz)
{
    free(ls->cut_tail);
    ls->cut_tail = NULL;
    ls->cut_tail_len = 0;
    if (fsz <= off)
        return 0;
    size_t tlen = (size_t)(fsz - off);
    uint8_t *buf = malloc(tlen);
    if (!buf)
        return TSDB_ERR_NOMEM;
    ssize_t r = pread(fd, buf, tlen, (off_t)off);
    if (r != (ssize_t)tlen) {
        free(buf);
        return TSDB_ERR_IO;
    }
    ls->cut_tail = buf;
    ls->cut_tail_len = tlen;
    ls->cut_len = off;
    ls->has_cut = true;
    return 0;
}

/* Re-reads META to check whether a requires= bit is present (for M1 read-only race re-check). */
static bool meta_has_req_word(int dirfd, unsigned req_bit)
{
    int fd = openat(dirfd, "META", O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return false;
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size <= 0 || st.st_size > (1 << 20)) {
        close(fd);
        return false;
    }
    size_t n = (size_t)st.st_size;
    char *buf = malloc(n + 1);
    if (!buf) {
        close(fd);
        return false;
    }
    ssize_t r = pread(fd, buf, n, 0);
    close(fd);
    if (r != (ssize_t)n) {
        free(buf);
        return false;
    }
    buf[n] = '\0';
    unsigned feats = 0;
    meta_requires_parse(buf, &feats, NULL, 0);
    free(buf);
    return (feats & req_bit) != 0;
}

static bool meta_has_lossy_word(int dirfd) { return meta_has_req_word(dirfd, META_REQ_LOSSY); }

static bool meta_has_lossyfilter_word(int dirfd) { return meta_has_req_word(dirfd, META_REQ_LOSSYFILTER); }

struct rule_drop_map {
    uint64_t rule_id;
    uint32_t end_id;
    bool is_sum;
};

static uint32_t rule_drop_lookup(const struct rule_drop_map *dm, size_t ndm, uint64_t rule_id, bool is_sum)
{
    for (size_t i = 0; i < ndm; i++)
        if (dm[i].rule_id == rule_id && dm[i].is_sum == is_sum)
            return dm[i].end_id;
    return UINT32_MAX;
}

/* Scans ahead from `start_off` to see if any valid LOSSY record (series, rule-add, or rule-drop) follows a bad record.
 * Sets *io_err to TSDB_ERR_IO / TSDB_ERR_NOMEM if a read or allocation failed so the caller never treats it as a tail. */
static bool lossy_has_valid_after(int fd, uint64_t start_off, uint64_t fsz, int *io_err)
{
    if (io_err)
        *io_err = 0;
    uint8_t rec[LOSSY_FILTER_REC_SIZE];
    for (uint64_t p = start_off; p + LOSSY_REC_SIZE <= fsz; p += 8) {
        if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)p) != LOSSY_REC_SIZE) {
            if (io_err)
                *io_err = TSDB_ERR_IO;
            return false;
        }
        uint16_t fl;
        memcpy(&fl, rec + 18, 2);
        if ((fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) == (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            tsdb_summary_policy pol;
            size_t pl, total;
            int urc = lossy_sum_rule_rec_unpack_fd(fd, p, fsz, &rid, &fid, &sk, &rfl, &pol, NULL, &pl, &total);
            if (urc == 0)
                return true;
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                if (io_err)
                    *io_err = urc;
                return false;
            }
        } else if (fl == (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t eid;
            if (lossy_sum_rule_drop_unpack(rec, p, &rid, &eid))
                return true;
        } else if (fl == LOSSY_REC_SUMMARY) {
            if (p + LOSSY_SUMMARY_REC_SIZE <= fsz) {
                if (pread(fd, rec, LOSSY_SUMMARY_REC_SIZE, (off_t)p) != LOSSY_SUMMARY_REC_SIZE) {
                    if (io_err)
                        *io_err = TSDB_ERR_IO;
                    return false;
                }
                uint32_t s;
                tsdb_summary_policy pol;
                if (lossy_summary_rec_unpack(rec, p, &s, &pol))
                    return true;
            }
        } else if (fl & LOSSY_REC_RULE) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            int64_t ft;
            quant_cfg cfg;
            size_t pl, total;
            int urc = lossy_rule_rec_unpack_fd(fd, p, fsz, &rid, &fid, &sk, &rfl, &ft, &cfg, NULL, &pl, &total);
            if (urc == 0)
                return true;
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                if (io_err)
                    *io_err = urc;
                return false;
            }
        } else if (fl == LOSSY_REC_RULE_DROP) {
            uint64_t rid;
            uint32_t eid;
            if (lossy_rule_drop_unpack(rec, p, &rid, &eid))
                return true;
        } else if (fl & LOSSY_REC_FILTER) {
            if (p + LOSSY_FILTER_REC_SIZE <= fsz) {
                if (pread(fd, rec, LOSSY_FILTER_REC_SIZE, (off_t)p) != LOSSY_FILTER_REC_SIZE) {
                    if (io_err)
                        *io_err = TSDB_ERR_IO;
                    return false;
                }
                uint32_t s;
                int64_t ft;
                quant_cfg cfg;
                uint16_t fl2;
                if (lossy_filter_rec_unpack(rec, p, &s, &ft, &cfg, &fl2))
                    return true;
            }
        } else {
            uint32_t s;
            int64_t ft;
            quant_cfg cfg;
            uint16_t fl2;
            if (lossy_rec_unpack(rec, p, &s, &ft, &cfg, &fl2))
                return true;
        }
    }
    return false;
}

/* Prescans from the first LOSSY_REC_RULE record to collect all valid (rule_id, end_id) drop entries upfront
 * without modifying any series history, so series created after a drop never inherit a dropped rule. */
static int lossy_scan_drops_from(int fd, uint64_t start_off, uint64_t fsz, uint32_t nseries, bool read_only,
                                 struct rule_drop_map **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    struct rule_drop_map *dm = NULL;
    size_t ndm = 0, cdm = 0;
    uint8_t rec[LOSSY_REC_SIZE];
    uint64_t p = start_off;
    while (p + LOSSY_REC_SIZE <= fsz) {
        if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)p) != LOSSY_REC_SIZE) {
            free(dm);
            return TSDB_ERR_IO;
        }
        uint16_t raw_fl;
        memcpy(&raw_fl, rec + 18, 2);
        if ((raw_fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) == (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            tsdb_summary_policy pol;
            size_t pl, total;
            int urc = lossy_sum_rule_rec_unpack_fd(fd, p, fsz, &rid, &fid, &sk, &rfl, &pol, NULL, &pl, &total);
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                free(dm);
                return urc;
            }
            if (urc != 0 || (read_only && fid > nseries))
                break;
            p += total;
        } else if (raw_fl == (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t eid;
            if (!lossy_sum_rule_drop_unpack(rec, p, &rid, &eid))
                break;
            if (read_only && eid > nseries)
                break;
            if (eid <= nseries && rule_drop_lookup(dm, ndm, rid, true) == UINT32_MAX) {
                if (ndm == cdm) {
                    size_t nc = cdm ? cdm * 2 : 8;
                    struct rule_drop_map *nd = realloc(dm, nc * sizeof *nd);
                    if (!nd) {
                        free(dm);
                        return TSDB_ERR_NOMEM;
                    }
                    dm = nd;
                    cdm = nc;
                }
                dm[ndm++] = (struct rule_drop_map){.rule_id = rid, .end_id = eid, .is_sum = true};
            }
            p += LOSSY_REC_SIZE;
        } else if (raw_fl == LOSSY_REC_SUMMARY) {
            uint8_t srec[LOSSY_SUMMARY_REC_SIZE];
            if (p + LOSSY_SUMMARY_REC_SIZE > fsz)
                break;
            if (pread(fd, srec, LOSSY_SUMMARY_REC_SIZE, (off_t)p) != LOSSY_SUMMARY_REC_SIZE) {
                free(dm);
                return TSDB_ERR_IO;
            }
            uint32_t sid;
            tsdb_summary_policy pol;
            if (!lossy_summary_rec_unpack(srec, p, &sid, &pol))
                break;
            if (read_only && sid >= nseries)
                break;
            p += LOSSY_SUMMARY_REC_SIZE;
        } else if (raw_fl & LOSSY_REC_RULE) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            int64_t ft;
            quant_cfg cfg;
            size_t pl, total;
            int urc = lossy_rule_rec_unpack_fd(fd, p, fsz, &rid, &fid, &sk, &rfl, &ft, &cfg, NULL, &pl, &total);
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                free(dm);
                return urc;
            }
            if (urc != 0 || (read_only && fid > nseries))
                break;
            p += total;
        } else if (raw_fl == LOSSY_REC_RULE_DROP) {
            uint64_t rid;
            uint32_t eid;
            if (!lossy_rule_drop_unpack(rec, p, &rid, &eid))
                break;
            if (read_only && eid > nseries)
                break;
            if (eid <= nseries && rule_drop_lookup(dm, ndm, rid, false) == UINT32_MAX) {
                if (ndm == cdm) {
                    size_t nc = cdm ? cdm * 2 : 8;
                    struct rule_drop_map *nd = realloc(dm, nc * sizeof *nd);
                    if (!nd) {
                        free(dm);
                        return TSDB_ERR_NOMEM;
                    }
                    dm = nd;
                    cdm = nc;
                }
                dm[ndm++] = (struct rule_drop_map){.rule_id = rid, .end_id = eid, .is_sum = false};
            }
            p += LOSSY_REC_SIZE;
        } else if (raw_fl & LOSSY_REC_FILTER) {
            uint8_t frec[LOSSY_FILTER_REC_SIZE];
            if (p + LOSSY_FILTER_REC_SIZE > fsz)
                break;
            if (pread(fd, frec, LOSSY_FILTER_REC_SIZE, (off_t)p) != LOSSY_FILTER_REC_SIZE) {
                free(dm);
                return TSDB_ERR_IO;
            }
            uint32_t sid;
            int64_t ft;
            quant_cfg cfg;
            uint16_t fl;
            if (!lossy_filter_rec_unpack(frec, p, &sid, &ft, &cfg, &fl))
                break;
            if (read_only && sid >= nseries)
                break;
            p += LOSSY_FILTER_REC_SIZE;
        } else {
            uint32_t sid;
            int64_t ft;
            quant_cfg cfg;
            uint16_t fl;
            if (!lossy_rec_unpack(rec, p, &sid, &ft, &cfg, &fl))
                break;
            if (read_only && sid >= nseries)
                break;
            p += LOSSY_REC_SIZE;
        }
    }
    *out = dm;
    *nout = ndm;
    return 0;
}

static int lossy_check_filter_meta_req(eng *db, bool read_only)
{
    if (atomic_load_explicit(&db->lossy_filter_req, memory_order_acquire))
        return 0;
    if (!read_only || !meta_has_lossyfilter_word(db->dirfd)) {
        fprintf(stderr, "tsdb: %s/%s contains filter records but META lacks requires=lossyfilter: refused\n", db->dir,
                LOSSY_FILE);
        return TSDB_ERR_CORRUPT;
    }
    atomic_store_explicit(&db->lossy_filter_req, true, memory_order_release);
    return 0;
}

static bool lossy_unpack_series_fd(int fd, uint64_t off, uint64_t fsz, const uint8_t hdr[LOSSY_REC_SIZE],
                                   uint32_t *sid, int64_t *ft, quant_cfg *cfg, uint16_t *fl, size_t *rsz,
                                   int *io_err)
{
    if (io_err)
        *io_err = 0;
    uint16_t raw_fl;
    memcpy(&raw_fl, hdr + 18, 2);
    if (raw_fl & LOSSY_REC_FILTER) {
        if (off + LOSSY_FILTER_REC_SIZE > fsz)
            return false;
        uint8_t frec[LOSSY_FILTER_REC_SIZE];
        if (pread(fd, frec, LOSSY_FILTER_REC_SIZE, (off_t)off) != LOSSY_FILTER_REC_SIZE) {
            if (io_err)
                *io_err = TSDB_ERR_IO;
            return false;
        }
        *rsz = LOSSY_FILTER_REC_SIZE;
        return lossy_filter_rec_unpack(frec, off, sid, ft, cfg, fl);
    }
    *rsz = LOSSY_REC_SIZE;
    return lossy_rec_unpack(hdr, off, sid, ft, cfg, fl);
}

static int lossy_read_fd(eng *db, int fd, uint64_t fsz, bool read_only, uint64_t from_off, bool allow_finer,
                         bool is_reload, uint32_t nseries)
{
    /* M1: LOSSY exists -> META must declare requires=lossy. */
    if (!atomic_load_explicit(&db->lossy_req, memory_order_acquire)) {
        if (!read_only || !meta_has_lossy_word(db->dirfd)) {
            fprintf(stderr, "tsdb: %s/%s exists but META lacks requires=lossy: refused\n", db->dir, LOSSY_FILE);
            return TSDB_ERR_CORRUPT;
        }
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
    }
    if (fsz < from_off)
        return TSDB_ERR_CORRUPT;
    uint64_t applied_off = from_off;
    uint64_t scan_off = from_off;
    bool had_prior_deferred = !allow_finer && db->lossy.size < from_off;
    bool had_deferred = false;
    bool any_lossy = atomic_load_explicit(&db->has_lossy, memory_order_relaxed);
    uint8_t rec[LOSSY_REC_SIZE];
    uint32_t prev_sid = UINT32_MAX;
    bool prev_create = false;
    struct rule_drop_map *drop_map = NULL;
    size_t ndrop_map = 0;
    bool drops_scanned = false;
    int rc = 0;

    uint64_t off = from_off;
    bool any_summary = atomic_load_explicit(&db->has_summary, memory_order_relaxed);
    bool saw_sum_rule = false;
    while (off + LOSSY_REC_SIZE <= fsz) {
        ssize_t r = pread(fd, rec, LOSSY_REC_SIZE, (off_t)off);
        if (r != LOSSY_REC_SIZE) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint16_t raw_fl;
        memcpy(&raw_fl, rec + 18, 2);

        /* ---- Variable-length LOSSY_REC_RULE | LOSSY_REC_SUMMARY record ---- */
        if ((raw_fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) == (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            tsdb_summary_policy pol;
            char pat[TSDB_LOSSY_RULE_PAT_MAX];
            size_t pl, total;
            int urc = lossy_sum_rule_rec_unpack_fd(fd, off, fsz, &rid, &fid, &sk, &rfl, &pol, pat, &pl, &total);
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                rc = urc;
                break;
            }
            if (urc != 0) {
                int io_err = 0;
                bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
                if (io_err != 0) {
                    rc = io_err;
                } else if (valid_after) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                } else if (!read_only) {
                    rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                }
                break;
            }
            if (fid > nseries) {
                if (read_only)
                    break;
                fprintf(stderr, "tsdb: %s summary rule %" PRIu64 " names first_id %u (SERIES has %u)\n", LOSSY_FILE, rid,
                        fid, nseries);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (!is_reload && !drops_scanned) {
                rc = lossy_scan_drops_from(fd, off, fsz, nseries, read_only, &drop_map, &ndrop_map);
                if (rc != 0)
                    break;
                drops_scanned = true;
            }
            ssize_t existing_idx = sum_rule_find_idx_locked(&db->lossy, rid);
            if (existing_idx >= 0) {
                if (!is_reload || off + total != db->lossy.sum_rules[existing_idx].next_off) {
                    fprintf(stderr, "tsdb: %s duplicate summary rule id %" PRIu64 " at offset %llu\n", LOSSY_FILE, rid,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                prev_sid = UINT32_MAX;
                prev_create = false;
                off += total;
                scan_off = off;
                if (!had_deferred)
                    applied_off = scan_off;
                continue;
            }
            uint32_t end_id = drop_map ? rule_drop_lookup(drop_map, ndrop_map, rid, true) : UINT32_MAX;
            rc = sum_rule_push_locked(&db->lossy, rid, fid, end_id, sk, pat, pl, &pol, rfl, off + total);
            if (rc != 0)
                break;
            saw_sum_rule = true;
            if (pol.summarize_after_ms > 0)
                any_summary = true;
            const lossy_sum_rule_entry *re = &db->lossy.sum_rules[db->lossy.nsum_rules - 1];
            /* Future series (s >= fid) inherit ONLY their single newest active matching rule at creation time (resolved
             * lazily before any explicit/EXISTING touch and in the post-loop), matching live lossy_on_plain_create
             * so a later 0/0 opt-out rule never inherits an earlier rule's locked_interval_ms. */
            if (rc == 0 && (rfl & TSDB_LOSSY_RULE_EXISTING)) {
                for (uint32_t s = 0; s < fid; s++) {
                    if (is_reload && s < db->lossy.sum_cap && db->lossy.sum[s].next_off >= off + total)
                        continue;
                    int st = series_type(&db->series, s);
                    if (!lossy_summary_type_ok(st))
                        continue;
                    const char *sn = series_name(&db->series, s);
                    if (!sn || !sum_rule_matches_name(re, sn, strlen(sn)))
                        continue;
                    rc = lossy_resolve_sum_created_locked(db, s);
                    if (rc != 0)
                        break;
                    rc = sum_reserve_locked(&db->lossy, s);
                    if (rc != 0)
                        break;
                    db->lossy.sum[s].summarize_after_ms = pol.summarize_after_ms;
                    db->lossy.sum[s].interval_ms = pol.interval_ms;
                    if (pol.interval_ms > 0)
                        db->lossy.sum[s].locked_interval_ms = pol.interval_ms;
                    db->lossy.sum[s].has_explicit = true;
                    db->lossy.sum[s].next_off = off + total;
                }
            }
            if (rc != 0) {
                lossy_sum_rule_entry *rb = &db->lossy.sum_rules[--db->lossy.nsum_rules];
                free(rb->pattern);
                free(rb->glob_prog);
                atomic_store_explicit(&db->lossy.has_sum_rules, db->lossy.nsum_rules > 0, memory_order_release);
                break;
            }
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += total;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }

        /* ---- 32-byte LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY record ---- */
        if (raw_fl == (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY)) {
            uint64_t rid;
            uint32_t eid;
            if (!lossy_sum_rule_drop_unpack(rec, off, &rid, &eid)) {
                int io_err = 0;
                bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
                if (io_err != 0) {
                    rc = io_err;
                } else if (valid_after) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                } else if (!read_only) {
                    rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                }
                break;
            }
            if (eid > nseries) {
                if (read_only)
                    break;
                fprintf(stderr, "tsdb: %s summary rule drop %" PRIu64 " names end_id %u (SERIES has %u)\n", LOSSY_FILE,
                        rid, eid, nseries);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            ssize_t idx = sum_rule_find_idx_locked(&db->lossy, rid);
            if (idx < 0) {
                fprintf(stderr, "tsdb: %s summary rule drop names unknown rule %" PRIu64 " at offset %llu\n",
                        LOSSY_FILE, rid, (unsigned long long)off);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (db->lossy.sum_rules[idx].drop_off != 0) {
                if (!is_reload || off + LOSSY_REC_SIZE != db->lossy.sum_rules[idx].drop_off) {
                    fprintf(stderr, "tsdb: %s duplicate drop for summary rule %" PRIu64 " at offset %llu\n", LOSSY_FILE,
                            rid, (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                prev_sid = UINT32_MAX;
                prev_create = false;
                off += LOSSY_REC_SIZE;
                scan_off = off;
                if (!had_deferred)
                    applied_off = scan_off;
                continue;
            }
            db->lossy.sum_rules[idx].end_id = eid;
            db->lossy.sum_rules[idx].drop_off = off + LOSSY_REC_SIZE;
            if (is_reload) {
                for (uint32_t s = eid; s < nseries; s++) {
                    if (s < db->lossy.sum_cap && db->lossy.sum[s].has_explicit)
                        continue;
                    const char *sn = series_name(&db->series, s);
                    if (sn) {
                        rc = lossy_recompute_sum_sid_locked(db, s, sn, strlen(sn), series_type(&db->series, s));
                        if (rc != 0)
                            break;
                    }
                }
                if (rc != 0)
                    break;
            }
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += LOSSY_REC_SIZE;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }

        /* ---- 40-byte LOSSY_REC_SUMMARY per-series record ---- */
        if (raw_fl == LOSSY_REC_SUMMARY) {
            uint8_t srec[LOSSY_SUMMARY_REC_SIZE];
            uint32_t sid;
            tsdb_summary_policy pol;
            bool ok = off + LOSSY_SUMMARY_REC_SIZE <= fsz;
            if (ok) {
                if (pread(fd, srec, LOSSY_SUMMARY_REC_SIZE, (off_t)off) != LOSSY_SUMMARY_REC_SIZE) {
                    rc = TSDB_ERR_IO;
                    break;
                }
                ok = lossy_summary_rec_unpack(srec, off, &sid, &pol);
            }
            if (!ok) {
                int io_err = 0;
                bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
                if (io_err != 0) {
                    rc = io_err;
                } else if (valid_after) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                } else if (!read_only) {
                    rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                }
                break;
            }
            if (sid >= nseries && read_only)
                break;
            if (sid >= nseries) {
                fprintf(stderr, "tsdb: %s summary names unknown series %u (SERIES has %u)\n", LOSSY_FILE, sid, nseries);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            int stype = series_type(&db->series, sid);
            if (!lossy_summary_type_ok(stype)) {
                fprintf(stderr, "tsdb: %s summary record at offset %llu for unsupported type %d\n", LOSSY_FILE,
                        (unsigned long long)off, stype);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (read_only && sid < db->lossy.sum_cap && off < db->lossy.sum[sid].next_off) {
                prev_sid = UINT32_MAX;
                prev_create = false;
                off += LOSSY_SUMMARY_REC_SIZE;
                scan_off = off;
                if (!had_deferred)
                    applied_off = scan_off;
                continue;
            }
            rc = lossy_resolve_sum_created_locked(db, sid);
            if (rc != 0)
                break;
            rc = sum_reserve_locked(&db->lossy, sid);
            if (rc != 0)
                break;
            db->lossy.sum[sid].summarize_after_ms = pol.summarize_after_ms;
            db->lossy.sum[sid].interval_ms = pol.summarize_after_ms > 0 ? pol.interval_ms : 0;
            if (pol.interval_ms > 0)
                db->lossy.sum[sid].locked_interval_ms = pol.interval_ms;
            db->lossy.sum[sid].has_explicit = true;
            db->lossy.sum[sid].next_off = off + LOSSY_SUMMARY_REC_SIZE;
            if (pol.summarize_after_ms > 0 || pol.interval_ms > 0)
                any_summary = true;
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += LOSSY_SUMMARY_REC_SIZE;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }

        /* ---- Variable-length LOSSY_REC_RULE record ---- */
        if (raw_fl & LOSSY_REC_RULE) {
            uint64_t rid;
            uint32_t fid, sk, rfl;
            int64_t ft;
            quant_cfg cfg;
            char pat[TSDB_LOSSY_RULE_PAT_MAX];
            size_t pl, total;
            int urc = lossy_rule_rec_unpack_fd(fd, off, fsz, &rid, &fid, &sk, &rfl, &ft, &cfg, pat, &pl, &total);
            if (urc == TSDB_ERR_IO || urc == TSDB_ERR_NOMEM) {
                rc = urc;
                break;
            }
            if (urc != 0) {
                int io_err = 0;
                bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
                if (io_err != 0) {
                    rc = io_err;
                } else if (valid_after) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                } else if (!read_only) {
                    rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                }
                break;
            }
            if (quant_mode_is_filter(cfg.mode)) {
                rc = lossy_check_filter_meta_req(db, read_only);
                if (rc != 0)
                    break;
            }
            if (fid > nseries) {
                if (read_only)
                    break;
                fprintf(stderr, "tsdb: %s rule %" PRIu64 " names first_id %u (SERIES has %u)\n", LOSSY_FILE, rid, fid,
                        nseries);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (!is_reload && !drops_scanned) {
                rc = lossy_scan_drops_from(fd, off, fsz, nseries, read_only, &drop_map, &ndrop_map);
                if (rc != 0)
                    break;
                drops_scanned = true;
            }
            ssize_t existing_idx = rule_find_idx_locked(&db->lossy, rid);
            if (existing_idx >= 0) {
                if (!is_reload || off + total != db->lossy.rules[existing_idx].next_off) {
                    fprintf(stderr, "tsdb: %s duplicate rule id %" PRIu64 " at offset %llu\n", LOSSY_FILE, rid,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                /* Already installed by an earlier non-finer reload; catch up deferred EXISTING series if any. */
                lossy_rule_entry *er = &db->lossy.rules[existing_idx];
                if (allow_finer && (er->flags & TSDB_LOSSY_RULE_EXISTING) && er->existing_deferred) {
                    for (uint32_t s = 0; s < fid; s++) {
                        if (s >= db->lossy.cap || !db->lossy.h[s].deferred)
                            continue;
                        if (db->lossy.h[s].next_off >= er->next_off)
                            continue;
                        int st = series_type(&db->series, s);
                        if ((st != TSDB_FLOAT32 && st != TSDB_FLOAT64) || !quant_cfg_valid(st, &er->cfg))
                            continue;
                        const char *sn = series_name(&db->series, s);
                        if (!sn || !rule_matches_name(er, sn, strlen(sn)))
                            continue;
                        uint32_t cn = db->lossy.h[s].n;
                        if (cn > 0 && quant_cfg_equal(&db->lossy.h[s].e[cn - 1].cfg, &er->cfg)) {
                            db->lossy.h[s].next_off = er->next_off;
                            continue;
                        }
                        uint64_t fseq = 0;
                        if (cn > 0 && lossy_is_finer(st, &db->lossy.h[s].e[cn - 1].cfg, &er->cfg))
                            fseq = atomic_fetch_add_explicit(&db->lossy_finer_seq, 1, memory_order_acq_rel) + 1;
                        rc = hist_push_seq(&db->lossy, s, er->from_ts, &er->cfg, false, fseq);
                        if (rc != 0) {
                            fprintf(stderr, "tsdb: %s rule %" PRIu64 " breaks monotonic history for series %u\n",
                                    LOSSY_FILE, rid, s);
                            break;
                        }
                        db->lossy.h[s].has_explicit = true;
                        db->lossy.h[s].next_off = er->next_off;
                        if (er->cfg.mode != QUANT_NONE)
                            any_lossy = true;
                    }
                    if (rc != 0)
                        break;
                    er->existing_deferred = false;
                }
                prev_sid = UINT32_MAX;
                prev_create = false;
                off += total;
                scan_off = off;
                if (!had_deferred)
                    applied_off = scan_off;
                continue;
            }
            uint32_t end_id = drop_map ? rule_drop_lookup(drop_map, ndrop_map, rid, false) : UINT32_MAX;
            rc = rule_push_locked(&db->lossy, rid, fid, end_id, sk, pat, pl, ft, &cfg, rfl, off + total);
            if (rc != 0)
                break;
            lossy_rule_entry *re = &db->lossy.rules[db->lossy.nrules - 1];
            if (cfg.mode != QUANT_NONE)
                any_lossy = true;
            /* Apply rule to existing series [0..nseries) in file order (skipping dropped ranges). */
            uint32_t loop_start = (rfl & TSDB_LOSSY_RULE_EXISTING) ? 0 : fid;
            uint32_t loop_end = end_id < nseries ? end_id : nseries;
            for (uint32_t s = loop_start; s < loop_end; s++) {
                int st = series_type(&db->series, s);
                if ((st != TSDB_FLOAT32 && st != TSDB_FLOAT64) || !quant_cfg_valid(st, &cfg))
                    continue;
                const char *sn = series_name(&db->series, s);
                if (!sn)
                    continue;
                if (!rule_matches_name(re, sn, strlen(sn)))
                    continue;
                if (s >= fid) {
                    if (!allow_finer && s < db->lossy.cap && db->lossy.h[s].deferred)
                        continue;
                    rc = hist_set_rule_locked(&db->lossy, s, ft, &cfg);
                    if (rc != 0)
                        break;
                } else if (rfl & TSDB_LOSSY_RULE_EXISTING) {
                    if (is_reload && !allow_finer && s < db->lossy.cap && db->lossy.h[s].deferred) {
                        re->existing_deferred = true;
                        continue;
                    }
                    uint32_t cn = s < db->lossy.cap ? db->lossy.h[s].n : 0;
                    if (cn > 0 && quant_cfg_equal(&db->lossy.h[s].e[cn - 1].cfg, &cfg)) {
                        db->lossy.h[s].next_off = off + total;
                        continue;
                    }
                    uint64_t fseq = 0;
                    if (is_reload && cn > 0 && lossy_is_finer(st, &db->lossy.h[s].e[cn - 1].cfg, &cfg)) {
                        if (!allow_finer && lossy_mutant_get() != LOSSY_MUT_FINER_EARLY) {
                            db->lossy.h[s].deferred = true;
                            had_deferred = true;
                            re->existing_deferred = true;
                            continue;
                        }
                        fseq = atomic_fetch_add_explicit(&db->lossy_finer_seq, 1, memory_order_acq_rel) + 1;
                    }
                    rc = hist_push_seq(&db->lossy, s, ft, &cfg, false, fseq);
                    if (rc != 0) {
                        fprintf(stderr, "tsdb: %s rule %" PRIu64 " breaks monotonic history for series %u\n", LOSSY_FILE,
                                rid, s);
                        break;
                    }
                    db->lossy.h[s].has_explicit = true;
                    db->lossy.h[s].next_off = off + total;
                }
            }
            if (rc != 0) {
                /* Roll back the newly pushed rule so a retried reload applies it completely. */
                lossy_rule_entry *rb = &db->lossy.rules[--db->lossy.nrules];
                free(rb->pattern);
                free(rb->glob_prog);
                atomic_store_explicit(&db->lossy.has_rules, db->lossy.nrules > 0, memory_order_release);
                break;
            }
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += total;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }

        /* ---- 32-byte LOSSY_REC_RULE_DROP record ---- */
        if (raw_fl == LOSSY_REC_RULE_DROP) {
            uint64_t rid;
            uint32_t eid;
            if (!lossy_rule_drop_unpack(rec, off, &rid, &eid)) {
                int io_err = 0;
                bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
                if (io_err != 0) {
                    rc = io_err;
                } else if (valid_after) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                } else if (!read_only) {
                    rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                }
                break;
            }
            if (eid > nseries) {
                if (read_only)
                    break;
                fprintf(stderr, "tsdb: %s rule drop %" PRIu64 " names end_id %u (SERIES has %u)\n", LOSSY_FILE, rid, eid,
                        nseries);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            ssize_t idx = rule_find_idx_locked(&db->lossy, rid);
            if (idx < 0) {
                fprintf(stderr, "tsdb: %s rule drop names unknown rule %" PRIu64 " at offset %llu\n", LOSSY_FILE, rid,
                        (unsigned long long)off);
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (db->lossy.rules[idx].drop_off != 0) {
                if (!is_reload || off + LOSSY_REC_SIZE != db->lossy.rules[idx].drop_off) {
                    fprintf(stderr, "tsdb: %s duplicate drop for rule %" PRIu64 " at offset %llu\n", LOSSY_FILE, rid,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                prev_sid = UINT32_MAX;
                prev_create = false;
                off += LOSSY_REC_SIZE;
                scan_off = off;
                if (!had_deferred)
                    applied_off = scan_off;
                continue;
            }
            db->lossy.rules[idx].end_id = eid;
            db->lossy.rules[idx].drop_off = off + LOSSY_REC_SIZE;
            if (is_reload) {
                for (uint32_t s = eid; s < nseries; s++) {
                    if (s < db->lossy.cap && db->lossy.h[s].has_explicit)
                        continue;
                    const char *sn = series_name(&db->series, s);
                    if (sn) {
                        rc = lossy_recompute_future_sid_locked(db, s, sn, strlen(sn), series_type(&db->series, s));
                        if (rc != 0)
                            break;
                    }
                }
                if (rc != 0)
                    break;
            }
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += LOSSY_REC_SIZE;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }

        /* ---- Series record: 32-byte quant/none or 40-byte filter (LOSSY_REC_FILTER) ---- */
        uint32_t sid;
        int64_t ft;
        quant_cfg cfg;
        uint16_t fl;
        size_t rsz = LOSSY_REC_SIZE;
        int uio = 0;
        if (!lossy_unpack_series_fd(fd, off, fsz, rec, &sid, &ft, &cfg, &fl, &rsz, &uio)) {
            if (uio != 0) {
                rc = uio;
                break;
            }
            /* Torn tail vs mid-file corruption: any valid record after this is damage. */
            int io_err = 0;
            bool valid_after = lossy_has_valid_after(fd, off + 8, fsz, &io_err);
            if (io_err != 0) {
                rc = io_err;
            } else if (valid_after) {
                fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                        (unsigned long long)off);
                rc = TSDB_ERR_CORRUPT;
            } else if (!read_only) {
                rc = lossy_save_tail(&db->lossy, fd, off, fsz);
            }
            break;
        }
        if (quant_mode_is_filter(cfg.mode)) {
            rc = lossy_check_filter_meta_req(db, read_only);
            if (rc != 0)
                break;
        }
        /* Readers (followers / RO opens) read SERIES before LOSSY; stop at the first record for a series not yet in
         * SERIES and pick it up on the next reload (mirrors src/classes.c:317-323). */
        if (sid >= nseries && read_only)
            break;
        /* S5: trailing create-flagged remnant naming the next uncommitted series id -> cut on writer open. */
        if (sid == nseries && (fl & LOSSY_REC_CREATE)) {
            bool all_remnant = true;
            uint64_t p2 = off + rsz;
            while (p2 + LOSSY_REC_SIZE <= fsz) {
                uint32_t s2;
                int64_t ft2;
                quant_cfg c2;
                uint16_t fl2;
                size_t rsz2 = LOSSY_REC_SIZE;
                int uio2 = 0;
                if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)p2) != LOSSY_REC_SIZE) {
                    all_remnant = false;
                    break;
                }
                if (!lossy_unpack_series_fd(fd, p2, fsz, rec, &s2, &ft2, &c2, &fl2, &rsz2, &uio2)) {
                    int io_err = 0;
                    bool valid_after = uio2 != 0 || lossy_has_valid_after(fd, p2, fsz, &io_err);
                    if (io_err != 0 || valid_after)
                        all_remnant = false;
                    break;
                }
                if (s2 != nseries || !(fl2 & LOSSY_REC_CREATE)) {
                    all_remnant = false;
                    break;
                }
                p2 += rsz2;
            }
            if (all_remnant) {
                rc = lossy_save_tail(&db->lossy, fd, off, fsz);
                break;
            }
            fprintf(stderr, "tsdb: %s names unknown series %u (SERIES has %u)\n", LOSSY_FILE, sid, nseries);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (sid >= nseries) {
            fprintf(stderr, "tsdb: %s names unknown series %u (SERIES has %u)\n", LOSSY_FILE, sid, nseries);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        int stype = series_type(&db->series, sid);
        if (!quant_cfg_valid(stype, &cfg)) {
            fprintf(stderr, "tsdb: %s record at offset %llu has invalid mode %u/exp %d for series %u type %d\n",
                    LOSSY_FILE, (unsigned long long)off, cfg.mode, cfg.exp, sid, stype);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        bool is_create = (fl & LOSSY_REC_CREATE) != 0;
        if (read_only && sid < db->lossy.cap && off < db->lossy.h[sid].next_off) {
            prev_sid = sid;
            prev_create = is_create;
            off += rsz;
            scan_off = off;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }
        if (!allow_finer && sid < db->lossy.cap && db->lossy.h[sid].deferred) {
            had_deferred = true;
            prev_sid = UINT32_MAX;
            prev_create = false;
            off += rsz;
            scan_off = off;
            continue;
        }
        /* S3: a create's run is contiguous and precedes every other explicit record of its id;
         * first record of the run replaces any rule-derived entry (has_explicit == false),
         * subsequent create records of the same contiguous run append. */
        bool is_create_first = false;
        if (is_create) {
            bool same_run = prev_create && prev_sid == sid;
            if (!same_run) {
                if (sid < db->lossy.cap && db->lossy.h[sid].has_explicit) {
                    fprintf(stderr, "tsdb: %s create record at offset %llu follows existing history for series %u\n",
                            LOSSY_FILE, (unsigned long long)off, sid);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                is_create_first = true;
            }
        }
        uint64_t fseq = 0;
        if (is_reload && !is_create && sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
            const quant_cfg *prev_c = &db->lossy.h[sid].e[db->lossy.h[sid].n - 1].cfg;
            if (lossy_is_finer(stype, prev_c, &cfg)) {
                if (!allow_finer && lossy_mutant_get() != LOSSY_MUT_FINER_EARLY) {
                    db->lossy.h[sid].deferred = true;
                    had_deferred = true;
                    prev_sid = UINT32_MAX;
                    prev_create = false;
                    off += rsz;
                    scan_off = off;
                    continue;
                }
                fseq = atomic_fetch_add_explicit(&db->lossy_finer_seq, 1, memory_order_acq_rel) + 1;
            }
        }
        rc = hist_push_seq(&db->lossy, sid, ft, &cfg, is_create_first, fseq);
        if (rc) {
            fprintf(stderr, "tsdb: %s record at offset %llu breaks monotonic history for series %u\n", LOSSY_FILE,
                    (unsigned long long)off, sid);
            break;
        }
        db->lossy.h[sid].has_explicit = true;
        db->lossy.h[sid].next_off = off + rsz;
        prev_sid = sid;
        prev_create = is_create;
        if (cfg.mode != QUANT_NONE)
            any_lossy = true;
        off += rsz;
        scan_off = off;
        if (!had_deferred)
            applied_off = scan_off;
    }

    if (rc == 0 && scan_off < fsz && !db->lossy.has_cut && !read_only && (fsz - scan_off) < LOSSY_REC_SIZE)
        rc = lossy_save_tail(&db->lossy, fd, applied_off, fsz);
    if (!had_prior_deferred)
        db->lossy.size = applied_off;
    if (scan_off > db->lossy.nonfiner_size)
        db->lossy.nonfiner_size = scan_off;
    if (allow_finer && rc == 0 && applied_off >= db->lossy.nonfiner_size) {
        for (size_t s = 0; s < db->lossy.cap; s++)
            db->lossy.h[s].deferred = false;
    }
    if (rc == 0 && saw_sum_rule) {
        for (uint32_t s = 0; s < nseries; s++) {
            if (s < db->lossy.sum_cap && db->lossy.sum[s].has_explicit)
                continue;
            rc = lossy_resolve_sum_created_locked(db, s);
            if (rc != 0)
                break;
            if (s < db->lossy.sum_cap && db->lossy.sum[s].summarize_after_ms > 0)
                any_summary = true;
        }
    }
    if (any_lossy)
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
    if (any_summary)
        atomic_store_explicit(&db->has_summary, true, memory_order_release);
    free(drop_map);
    return rc;
}

int lossy_open(eng *db, bool read_only)
{
    db->lossy.fd = -1;
    db->lossy.size = 0;
    db->lossy.nonfiner_size = 0;
    db->lossy.next_rule_id = 1;
    atomic_store_explicit(&db->lossy.has_rules, false, memory_order_relaxed);
    db->lossy.applied_nseries = eng_series_count(db);
    db->lossy.next_sum_rule_id = 1;
    atomic_store_explicit(&db->lossy.has_sum_rules, false, memory_order_relaxed);
    db->lossy.sum_applied_nseries = db->lossy.applied_nseries;
    db->lossy.has_cut = false;
    db->lossy.cut_len = 0;
    db->lossy.cut_tail = NULL;
    db->lossy.cut_tail_len = 0;
    db->lossy.broken = false;
    db->lossy.pin_sticky = false;
    db->lossy.active_lossy_series = 0;
    int fd = openat(db->dirfd, LOSSY_FILE, (read_only ? O_RDONLY : O_RDWR) | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct stat st;
    if ((!read_only && db->opt.fsync && ondisk_file(fd, LOSSY_FILE) != 0) || fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint64_t fsz = (uint64_t)st.st_size;
    int rc = lossy_read_fd(db, fd, fsz, read_only, 0, true, false, db->lossy.applied_nseries);
    if (rc == 0 && !read_only) {
        db->lossy.fd = fd;
        fd = -1;
    }
    if (fd >= 0)
        close(fd);
    return rc;
}

int lossy_cut_tail(eng *db)
{
    if (!db->lossy.has_cut || db->lossy.fd < 0)
        return 0;
    if (lossy_mutant_get() == LOSSY_MUT_CREATE_ORPHAN_KEEP) {
        db->lossy.has_cut = false;
        free(db->lossy.cut_tail);
        db->lossy.cut_tail = NULL;
        db->lossy.cut_tail_len = 0;
        return 0;
    }
    if (db->lossy.cut_tail_len > 0) {
        int crc = tail_confirm(db->dirfd, LOSSY_FILE, db->lossy.cut_tail, db->lossy.cut_len, db->lossy.cut_tail_len);
        if (crc != 0)
            return crc;
    }
    fprintf(stderr, "tsdb: %s: cutting a torn tail to offset %llu\n", LOSSY_FILE,
            (unsigned long long)db->lossy.cut_len);
    if (ftruncate(db->lossy.fd, (off_t)db->lossy.cut_len) != 0)
        return TSDB_ERR_IO;
    if (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)
        return TSDB_ERR_IO;
    db->lossy.size = db->lossy.cut_len;
    db->lossy.nonfiner_size = db->lossy.cut_len;
    db->lossy.has_cut = false;
    free(db->lossy.cut_tail);
    db->lossy.cut_tail = NULL;
    db->lossy.cut_tail_len = 0;
    return 0;
}

void lossy_close(eng *db)
{
    if (db->lossy.fd >= 0) {
        close(db->lossy.fd);
        db->lossy.fd = -1;
    }
    lossy_free_entries(&db->lossy);
}

static int lossy_reload_impl(eng *db, bool allow_finer)
{
    /* Open first, then fstat(fd): revalidates the file size on NFS instead of trusting a cached fstatat attribute. */
    int fd = openat(db->dirfd, LOSSY_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint64_t fsz = (uint64_t)st.st_size;
    pthread_rwlock_wrlock(&db->lossy_rw);
    uint32_t ns = eng_series_count(db);
    int rc = 0;
    /* F3: Match newly arrived SERIES ids against already-loaded active rules BEFORE reading new LOSSY records,
     * so an explicit set_lossy on a plain series arriving in the same refresh sees the rule's base entry
     * (preserving historical bounds and finer-change deferral). */
    if (db->lossy.nrules > 0) {
        for (uint32_t s = db->lossy.applied_nseries; s < ns; s++) {
            if (s < db->lossy.cap && db->lossy.h[s].has_explicit)
                continue;
            const char *sn = series_name(&db->series, s);
            if (sn) {
                rc = lossy_recompute_future_sid_locked(db, s, sn, strlen(sn), series_type(&db->series, s));
                if (rc != 0)
                    break;
            }
        }
    }
    if (db->lossy.nsum_rules > 0) {
        for (uint32_t s = db->lossy.sum_applied_nseries; s < ns; s++) {
            if (s < db->lossy.sum_cap && db->lossy.sum[s].has_explicit)
                continue;
            const char *sn = series_name(&db->series, s);
            if (sn) {
                rc = lossy_recompute_sum_sid_locked(db, s, sn, strlen(sn), series_type(&db->series, s));
                if (rc != 0)
                    break;
            }
        }
    }
    if (rc == 0) {
        uint64_t start_off = allow_finer ? db->lossy.size : db->lossy.nonfiner_size;
        rc = fsz == start_off ? 0 : lossy_read_fd(db, fd, fsz, true, start_off, allow_finer, true, ns);
    }
    if (rc == 0 && ns > db->lossy.applied_nseries)
        db->lossy.applied_nseries = ns;
    if (rc == 0 && ns > db->lossy.sum_applied_nseries)
        db->lossy.sum_applied_nseries = ns;
    pthread_rwlock_unlock(&db->lossy_rw);
    close(fd);
    return rc;
}

int lossy_reload(eng *db) { return lossy_reload_impl(db, true); }

int lossy_reload_nonfiner(eng *db) { return lossy_reload_impl(db, false); }

bool lossy_has_deferred(const eng *db)
{
    pthread_rwlock_rdlock(&((eng *)db)->lossy_rw);
    bool d = db->lossy.size < db->lossy.nonfiner_size;
    pthread_rwlock_unlock(&((eng *)db)->lossy_rw);
    return d;
}

bool lossy_series_deferred(const eng *db, uint32_t sid)
{
    pthread_rwlock_rdlock(&((eng *)db)->lossy_rw);
    bool d = sid < db->lossy.cap && db->lossy.h[sid].deferred;
    pthread_rwlock_unlock(&((eng *)db)->lossy_rw);
    return d;
}

uint64_t lossy_file_size(eng *db)
{
    pthread_mutex_lock(&db->lossy_lock);
    uint64_t sz = db->lossy.size;
    pthread_mutex_unlock(&db->lossy_lock);
    return sz;
}

/* ---- Durable file append (caller holds lossy_lock) ---- */

bool eng_lossy_meta_ready(const eng *db)
{
    return atomic_load_explicit(&db->lossy_req, memory_order_acquire);
}

int eng_lossy_require_meta(eng *db)
{
    if (atomic_load_explicit(&db->lossy_req, memory_order_acquire))
        return 0;
    int rc = meta_require_eng(db, META_REQ_LOSSY);
    if (rc == 0)
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
    return rc;
}

bool eng_lossy_filter_meta_ready(const eng *db)
{
    return atomic_load_explicit(&db->lossy_filter_req, memory_order_acquire);
}

int eng_lossy_filter_require_meta(eng *db)
{
    if (atomic_load_explicit(&db->lossy_req, memory_order_acquire) &&
        atomic_load_explicit(&db->lossy_filter_req, memory_order_acquire))
        return 0;
    int rc = meta_require_eng(db, META_REQ_LOSSY | META_REQ_LOSSYFILTER);
    if (rc == 0) {
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
        atomic_store_explicit(&db->lossy_filter_req, true, memory_order_release);
    }
    return rc;
}

static int lossy_ensure_file_locked(eng *db, bool need_filter)
{
    if (eng_check(db) != 0 || db->lossy.broken)
        return TSDB_ERR_IO;
    bool have_l = atomic_load_explicit(&db->lossy_req, memory_order_acquire);
    bool have_f = atomic_load_explicit(&db->lossy_filter_req, memory_order_acquire);
    if (!have_l || (need_filter && !have_f)) {
        unsigned want = META_REQ_LOSSY | (need_filter ? META_REQ_LOSSYFILTER : 0u);
        int rc = meta_require_eng(db, want);
        if (rc)
            return rc;
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
        if (need_filter)
            atomic_store_explicit(&db->lossy_filter_req, true, memory_order_release);
    }
    if (db->lossy.fd >= 0)
        return 0;
    int fd = openat(db->dirfd, LOSSY_FILE, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
    if (atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL) {
        int lrc = shlock_ofd_lock_fd(fd);
        if (lrc != 0) {
            close(fd);
            return lrc;
        }
    }
    if (db->opt.fsync && eng_sync_dir(db, "create LOSSY") != 0) {
        close(fd);
        db->lossy.broken = true;
        return TSDB_ERR_IO;
    }
    db->lossy.fd = fd;
    return 0;
}

static int lossy_emit_marker_locked(eng *db, uint32_t sid, int64_t from_ts, const quant_cfg *cfg, uint16_t rec_flags,
                                    uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    bool is_flt = quant_mode_is_filter(cfg->mode);
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = is_flt ? MK_LOSSY_FILTER : 0u;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = sid,
        .mode = (uint8_t)cfg->mode,
        .exp = cfg->exp,
        .rec_flags = rec_flags,
        .from_ts = from_ts,
        .band = cfg->band,
        .max_gap_ms = is_flt ? cfg->max_gap_ms : 0,
        .record_off = off,
        .is_filter = is_flt ? 1 : 0,
    };
    return jr_markers(db, &m, 1, "a LOSSY marker was appended but its commit point did not come");
}

static int lossy_append_record_locked(eng *db, uint32_t sid, int64_t from_ts, const quant_cfg *cfg, uint16_t flags,
                                      uint64_t *off_out)
{
    if (eng_check(db) != 0 || db->lossy.broken)
        return TSDB_ERR_IO;
    bool is_flt = quant_mode_is_filter(cfg->mode);
    int rc = lossy_ensure_file_locked(db, is_flt);
    if (rc)
        return rc;
    uint64_t off = db->lossy.size;
    rc = lossy_emit_marker_locked(db, sid, from_ts, cfg, flags, off);
    if (rc)
        return rc;
    uint8_t rec[LOSSY_FILTER_REC_SIZE];
    size_t rlen = lossy_rec_pack_any(rec, off, sid, from_ts, cfg, flags);
    ssize_t wr = pwrite(db->lossy.fd, rec, rlen, (off_t)off);
    if (wr != (ssize_t)rlen || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append to LOSSY", wr >= 0 && wr != (ssize_t)rlen ? ENOSPC : errno);
        return TSDB_ERR_IO;
    }
    db->lossy.size = off + rlen;
    if (off_out)
        *off_out = off;
    return 0;
}

/* ---- Guarded newest-timestamp search for finer changes (W9, W10) ---- */

struct lossy_pn_arg {
    const part *p;
    uint32_t sid;
    int64_t out;
};

static int lossy_part_newest_bg(void *arg)
{
    struct lossy_pn_arg *a = arg;
    uint32_t lo, hi;
    gix_run(&a->p->ix, a->sid, &lo, &hi);
    a->out = lo < hi ? gx_ts_max(a->p, hi - 1) : INT64_MIN;
    return 0;
}

static int64_t lossy_mt_newest(const memtable *m, uint32_t sid)
{
    if (!m || sid >= m->scap || m->s[sid].n == 0)
        return INT64_MIN;
    const mt_series *ms = &m->s[sid];
    if (ms->sorted)
        return mt_series_ts(ms, ms->n - 1);
    int64_t best = INT64_MIN;
    for (uint32_t j = 0; j < ms->n; j++) {
        int64_t tj = mt_series_ts(ms, j);
        if (tj > best)
            best = tj;
    }
    return best;
}

static int64_t lossy_newest_row(eng *db, uint32_t sid)
{
    int64_t best = INT64_MIN;
    /* 1. Listed parts (under db->lock snapshot of part refs; SIGBUS-guarded read W10) */
    pthread_mutex_lock(&db->lock);
    size_t np = db->nparts;
    part **ps = np ? malloc(np * sizeof *ps) : NULL;
    if (ps) {
        for (size_t i = 0; i < np; i++) {
            ps[i] = db->parts[i];
            part_ref(ps[i]);
        }
    } else if (np) {
        /* OOM fallback: conservatively take max_ts across all parts */
        for (size_t i = 0; i < np; i++)
            best = MAX(best, db->parts[i]->max_ts);
    }
    /* Flushing memtables and retained WAL tails (under db->lock; caller holds flush_lock, W11) */
    for (size_t i = 0; i < db->nflushing; i++)
        best = MAX(best, lossy_mt_newest(db->flushing[i], sid));
    int64_t wt = cls_wal_newest_locked(db, sid);
    best = MAX(best, wt);
    pthread_mutex_unlock(&db->lock);

    if (ps) {
        for (size_t i = 0; i < np; i++) {
            part *p = ps[i];
            if (atomic_load_explicit(&p->damaged, memory_order_relaxed)) {
                best = MAX(best, p->max_ts);
            } else {
                struct lossy_pn_arg arg = {p, sid, INT64_MIN};
                int rc = bg_run(p, "lossy newest", lossy_part_newest_bg, &arg);
                best = MAX(best, rc == 0 ? arg.out : p->max_ts);
            }
            part_unref(p);
        }
        free(ps);
    }

    /* 2. Active memtable (under buf_lock) */
    pthread_mutex_lock(&db->buf_lock);
    best = MAX(best, lossy_mt_newest(db->active, sid));
    pthread_mutex_unlock(&db->buf_lock);
    return best;
}

/* ---- C1 WAL segment pin & W12 replay floor helpers ---- */

/* C1: Pin the leader's WAL from before emitting MK_LOSSY until LOSSY (and SERIES on create) are synced,
 * so no concurrent flush can mark the marker's segment in RSTATE.kept or unlink it. */
static void lossy_pin_begin(eng *db)
{
    if (!eng_jr(db) || db->rp || db->lossy.pin_sticky)
        return; /* sticky pin from an earlier INDETERMINATE stays at its lower fno until eng_close */
    pthread_mutex_lock(&db->buf_lock);
    uint64_t pin = db->fno_next;
    pthread_mutex_unlock(&db->buf_lock);
    atomic_store_explicit(&db->lead_lossy_pin, pin ? pin : 1, memory_order_release);
}

static void lossy_pin_end(eng *db, int rc)
{
    if (!eng_jr(db) || db->rp)
        return;
    /* A deposed leader (TSDB_ERR_INDETERMINATE) keeps the pin sticky until eng_close (C1). */
    if (rc == TSDB_ERR_INDETERMINATE) {
        db->lossy.pin_sticky = true;
        return;
    }
    if (!db->lossy.pin_sticky)
        atomic_store_explicit(&db->lead_lossy_pin, 0, memory_order_release);
}

/* W12: On a replicated leader, a finer change immediately returns TSDB_ERR_UNAVAILABLE while the members'
 * replay floor is unknown (0) or below wtail_from. */
static bool lossy_leader_floor_ready(eng *db)
{
    if (!eng_jr(db) || db->rp || lossy_mutant_get() == LOSSY_MUT_FINER_NO_FLOOR)
        return true;
    uint64_t fl = atomic_load_explicit(&db->lead_floor, memory_order_acquire);
    pthread_mutex_lock(&db->lock);
    uint64_t wf = db->wtail_from;
    pthread_mutex_unlock(&db->lock);
    return fl != 0 && fl >= wf;
}

/* ---- Create and Set operations ---- */

struct create_lossy_ctx {
    eng *db;
    const char *name;
    size_t name_len;
    int type;
    uint8_t sflags;
    const quant_cfg *cfgs;
    const int64_t *from_ts;
    size_t nhist;
    bool is_replica_apply;
    bool skip_if_no_rule;  /* explicit NONE create: persist only when a matching active rule exists */
    uint64_t expected_off; /* replica apply only */
    bool pinned;
    bool locked;
};

static bool lossy_has_matching_rule_locked(const lossy_state *ls, uint32_t sid, const char *name, size_t len, int stype)
{
    if (stype != TSDB_FLOAT32 && stype != TSDB_FLOAT64)
        return false;
    for (size_t i = ls->nrules; i > 0; i--) {
        const lossy_rule_entry *r = &ls->rules[i - 1];
        if (sid < r->first_id || sid >= r->end_id)
            continue;
        if (!quant_cfg_valid(stype, &r->cfg))
            continue;
        if (rule_matches_name(r, name, len))
            return true;
    }
    return false;
}

/* Reserves memory before persisting a record, then commits to memory (fail-stop if memory commit ever fails). */
static int lossy_persist_and_push_locked(eng *db, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                                         uint16_t rec_flags, uint64_t finer_seq)
{
    pthread_rwlock_wrlock(&db->lossy_rw);
    int rc = hist_reserve_locked(&db->lossy, sid);
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc)
        return rc;
    rc = lossy_append_record_locked(db, sid, from_ts, cfg, rec_flags, NULL);
    if (rc != 0)
        return rc;
    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = hist_push_seq(&db->lossy, sid, from_ts, cfg, (rec_flags & LOSSY_REC_CREATE) != 0, finer_seq);
    if (rc == 0)
        db->lossy.h[sid].has_explicit = true;
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0) {
        db->lossy.broken = true;
        eng_fail(db, "update LOSSY history after durable append", rc == TSDB_ERR_NOMEM ? ENOMEM : EIO);
        return TSDB_ERR_IO;
    }
    if (cfg->mode != QUANT_NONE)
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
    return 0;
}

/* S5/S6: Runs under series.append_lock. Acquires lossy_lock and KEEPS IT HELD across SERIES write+fdatasync
 * until create_lossy_post_sync releases it, so a create's LOSSY records are always the trailing records at crash. */
static int create_lossy_pre_sync(void *vctx, uint32_t next_id)
{
    struct create_lossy_ctx *c = vctx;
    eng *db = c->db;
    int rc = 0;

    if (!c->is_replica_apply && db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;

    if (c->skip_if_no_rule && !c->is_replica_apply) {
        pthread_rwlock_rdlock(&db->lossy_rw);
        bool matched = lossy_has_matching_rule_locked(&db->lossy, next_id, c->name, c->name_len, c->type);
        pthread_rwlock_unlock(&db->lossy_rw);
        if (!matched) {
            /* No matching quantization rule: keep plain lossless create (no LOSSY file, no requires=lossy),
             * but still apply any matching orthogonal summary rule so live state matches reopen/follower/replica. */
            bool want_sum = atomic_load_explicit(&db->lossy.has_sum_rules, memory_order_acquire) &&
                            lossy_summary_type_ok(c->type);
            if (want_sum) {
                pthread_mutex_lock(&db->lossy_lock);
                pthread_rwlock_wrlock(&db->lossy_rw);
                rc = sum_reserve_locked(&db->lossy, next_id);
                pthread_rwlock_unlock(&db->lossy_rw);
                pthread_mutex_unlock(&db->lossy_lock);
                if (rc != 0)
                    return rc;
            }
            if (db->series.before_append) {
                rc = db->series.before_append(db->series.before_arg, next_id, c->name, c->name_len, c->type, c->sflags);
                if (rc != 0)
                    return rc;
            }
            if (want_sum) {
                pthread_mutex_lock(&db->lossy_lock);
                pthread_rwlock_wrlock(&db->lossy_rw);
                if (db->lossy.nsum_rules > 0) {
                    rc = lossy_recompute_sum_sid_locked(db, next_id, c->name, c->name_len, c->type);
                    if (rc == 0 && next_id + 1 > db->lossy.sum_applied_nseries)
                        db->lossy.sum_applied_nseries = next_id + 1;
                }
                pthread_rwlock_unlock(&db->lossy_rw);
                pthread_mutex_unlock(&db->lossy_lock);
            }
            return rc;
        }
    }

    pthread_mutex_lock(&db->lossy_lock);
    c->locked = true;

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto fail;
    }

    /* Pre-allocate history (and summary rule slot, if any) before marker / disk writes. */
    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = hist_reserve_n_locked(&db->lossy, next_id, (uint32_t)c->nhist);
    if (rc == 0 && atomic_load_explicit(&db->lossy.has_sum_rules, memory_order_acquire) &&
        lossy_summary_type_ok(c->type))
        rc = sum_reserve_locked(&db->lossy, next_id);
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0)
        goto fail;

    bool need_filter = false;
    size_t total_bytes = 0;
    for (size_t i = 0; i < c->nhist; i++) {
        if (quant_mode_is_filter(c->cfgs[i].mode))
            need_filter = true;
        total_bytes += lossy_rec_bytes(&c->cfgs[i]);
    }
    rc = lossy_ensure_file_locked(db, need_filter);
    if (rc != 0)
        goto fail;

    uint64_t off = db->lossy.size;
    uint8_t *recs = malloc(total_bytes);
    if (!recs) {
        rc = TSDB_ERR_NOMEM;
        goto fail;
    }
    size_t wpos = 0;
    for (size_t i = 0; i < c->nhist; i++)
        wpos += lossy_rec_pack_any(recs + wpos, off + wpos, next_id, c->from_ts[i], &c->cfgs[i], LOSSY_REC_CREATE);

    if (c->is_replica_apply) {
        if (c->expected_off < db->lossy.size) {
            /* Partial replay: verify already-written LOSSY records match marker byte-for-byte. */
            if (c->expected_off + total_bytes > db->lossy.size) {
                free(recs);
                rc = TSDB_ERR_CORRUPT;
                goto fail;
            }
            wpos = 0;
            for (size_t i = 0; i < c->nhist; i++)
                wpos += lossy_rec_pack_any(recs + wpos, c->expected_off + wpos, next_id, c->from_ts[i], &c->cfgs[i],
                                           LOSSY_REC_CREATE);
            uint8_t *have = malloc(total_bytes);
            if (!have) {
                free(recs);
                rc = TSDB_ERR_NOMEM;
                goto fail;
            }
            ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, total_bytes, (off_t)c->expected_off) : -1;
            bool ok = r == (ssize_t)total_bytes && memcmp(have, recs, total_bytes) == 0;
            free(have);
            free(recs);
            if (!ok) {
                rc = TSDB_ERR_CORRUPT;
                goto fail;
            }
            goto install;
        }
        if (c->expected_off != db->lossy.size) {
            fprintf(stderr, "tsdb: %s: leader's LOSSY create is at offset %" PRIu64 ", replica ends at %" PRIu64 "\n",
                    db->dir, c->expected_off, db->lossy.size);
            free(recs);
            rc = TSDB_ERR_CORRUPT;
            goto fail;
        }
    } else if (eng_jr(db) && !db->rp) {
        /* S5: Emit ONE MK_LOSSY(MK_LOSSY_CREATE[|MK_LOSSY_FILTER]) carrying series metadata + whole history. */
        size_t esz = need_filter ? MK_LOSSY_FILTER_HIST_ENTRY : MK_LOSSY_HIST_ENTRY;
        uint8_t *hbuf = malloc(c->nhist * esz);
        if (!hbuf) {
            free(recs);
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
        for (size_t i = 0; i < c->nhist; i++) {
            if (need_filter)
                mk_lossy_fhist_put(hbuf, (uint32_t)i, c->cfgs[i].mode, c->cfgs[i].exp, c->from_ts[i], c->cfgs[i].band,
                                   c->cfgs[i].max_gap_ms);
            else
                mk_lossy_hist_put(hbuf, (uint32_t)i, c->cfgs[i].mode, c->cfgs[i].exp, c->from_ts[i], c->cfgs[i].band);
        }
        mk m;
        memset(&m, 0, sizeof m);
        m.type = MK_LOSSY;
        m.flags = (uint16_t)(MK_LOSSY_CREATE | (need_filter ? MK_LOSSY_FILTER : 0u));
        m.span = 1;
        m.u.lossy = (mk_lossy){
            .series = next_id,
            .record_off = off,
            .vtype = (uint32_t)c->type,
            .sflags = c->sflags,
            .name = c->name,
            .name_len = (uint32_t)c->name_len,
            .nhist = (uint32_t)c->nhist,
            .hist = hbuf,
            .is_filter = need_filter ? 1 : 0,
        };
        lossy_pin_begin(db);
        c->pinned = true;
        rc = jr_markers(db, &m, 1, "a LOSSY create marker was appended but its commit point did not come");
        free(hbuf);
        if (rc != 0) {
            free(recs);
            goto fail;
        }
    }

    ssize_t wr = pwrite(db->lossy.fd, recs, total_bytes, (off_t)off);
    free(recs);
    if (wr != (ssize_t)total_bytes || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append to LOSSY", wr >= 0 && wr != (ssize_t)total_bytes ? ENOSPC : errno);
        rc = TSDB_ERR_IO;
        goto fail;
    }
    db->lossy.size = off + total_bytes;

install:;
    bool any_lossy = false;
    pthread_rwlock_wrlock(&db->lossy_rw);
    for (size_t i = 0; i < c->nhist; i++) {
        int prc = hist_push_seq(&db->lossy, next_id, c->from_ts[i], &c->cfgs[i], i == 0, 0);
        if (prc != 0) {
            pthread_rwlock_unlock(&db->lossy_rw);
            db->lossy.broken = true;
            eng_fail(db, "update LOSSY history after durable append", prc == TSDB_ERR_NOMEM ? ENOMEM : EIO);
            rc = TSDB_ERR_IO;
            goto fail;
        }
        if (c->cfgs[i].mode != QUANT_NONE)
            any_lossy = true;
    }
    db->lossy.h[next_id].has_explicit = true;
    /* Orthogonal summary rules apply to lossy-created series too (matches LOSSY reload & follower behavior). */
    if (db->lossy.nsum_rules > 0 && lossy_summary_type_ok(c->type)) {
        int src = lossy_recompute_sum_sid_locked(db, next_id, c->name, c->name_len, c->type);
        if (src != 0) {
            pthread_rwlock_unlock(&db->lossy_rw);
            db->lossy.broken = true;
            eng_fail(db, "update LOSSY summary rule after durable append", src == TSDB_ERR_NOMEM ? ENOMEM : EIO);
            rc = TSDB_ERR_IO;
            goto fail;
        }
        if (next_id + 1 > db->lossy.sum_applied_nseries)
            db->lossy.sum_applied_nseries = next_id + 1;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (any_lossy)
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
    /* Return 0 with lossy_lock STILL HELD; create_lossy_post_sync unlocks it after SERIES sync. */
    return 0;

fail:
    if (c->pinned) {
        lossy_pin_end(db, rc);
        c->pinned = false;
    }
    if (c->locked) {
        pthread_mutex_unlock(&db->lossy_lock);
        c->locked = false;
    }
    return rc;
}

static void create_lossy_post_sync(void *vctx, int rc)
{
    struct create_lossy_ctx *c = vctx;
    if (c->pinned) {
        lossy_pin_end(c->db, rc);
        c->pinned = false;
    }
    if (c->locked) {
        pthread_mutex_unlock(&c->db->lossy_lock);
        c->locked = false;
    }
}

int eng_series_create_lossy_history(eng *db, const char *name, int type, uint32_t flags, const tsdb_lossy *hist,
                                    size_t nhist, uint32_t *id)
{
    if (!hist || nhist == 0)
        return eng_series_ex(db, name, type, (uint8_t)flags, id);
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!name || !name[0] || strlen(name) > MK_SNAME_MAX || nhist > TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;
    if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64)
        return TSDB_ERR_INVALID;
    if (!series_flags_valid(type, (uint8_t)flags))
        return TSDB_ERR_INVALID;

    quant_cfg stack_cfgs[16];
    int64_t stack_fts[16];
    quant_cfg *cfgs = nhist <= 16 ? stack_cfgs : malloc(nhist * sizeof *cfgs);
    int64_t *fts = nhist <= 16 ? stack_fts : malloc(nhist * sizeof *fts);
    if (!cfgs || !fts) {
        if (cfgs != stack_cfgs)
            free(cfgs);
        if (fts != stack_fts)
            free(fts);
        return TSDB_ERR_NOMEM;
    }
    bool any_lossy = false;
    int rc = 0;
    for (size_t i = 0; i < nhist; i++) {
        if (hist[i].from_ts == INT64_MAX || (i > 0 && hist[i].from_ts <= hist[i - 1].from_ts) ||
            !lossy_from_api(type, &hist[i], &cfgs[i])) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        fts[i] = hist[i].from_ts;
        if (cfgs[i].mode != QUANT_NONE)
            any_lossy = true;
    }
    if (rc == 0)
        rc = eng_check(db);
    if (rc == 0 && any_lossy && !atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        /* W4: set has_lossy under flush_lock before series.append_lock/lossy_lock. */
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }
    if (rc == 0) {
        bool explicit_none = (nhist == 1 && cfgs[0].mode == QUANT_NONE);
        struct create_lossy_ctx ctx = {
            .db = db,
            .name = name,
            .name_len = strlen(name),
            .type = type,
            .sflags = (uint8_t)flags,
            .cfgs = cfgs,
            .from_ts = fts,
            .nhist = nhist,
            .is_replica_apply = false,
            .skip_if_no_rule = explicit_none,
        };
        bool created = false;
        rc = eng_series_ex_hook(db, name, type, (uint8_t)flags, id, &created, create_lossy_pre_sync,
                                create_lossy_post_sync, &ctx);
        if (rc == 0 && !created) {
            /* Existing series: accept idempotent retry iff its full history matches requested history. */
            pthread_rwlock_rdlock(&db->lossy_rw);
            uint32_t hlen = *id < db->lossy.cap ? db->lossy.h[*id].n : 0;
            bool match;
            if (explicit_none && hlen == 0) {
                match = true;
            } else {
                match = (hlen == nhist);
                for (size_t i = 0; match && i < nhist; i++) {
                    const lossy_entry *e = &db->lossy.h[*id].e[i];
                    match = e->from_ts == fts[i] && quant_cfg_equal(&e->cfg, &cfgs[i]);
                }
            }
            pthread_rwlock_unlock(&db->lossy_rw);
            if (!match)
                rc = TSDB_ERR_INVALID;
        }
    }
    if (cfgs != stack_cfgs)
        free(cfgs);
    if (fts != stack_fts)
        free(fts);
    return rc;
}

int eng_series_create_lossy(eng *db, const char *name, int type, uint32_t flags, const tsdb_lossy *lossy, uint32_t *id)
{
    if (!lossy)
        return eng_series_ex(db, name, type, (uint8_t)flags, id);
    return eng_series_create_lossy_history(db, name, type, flags, lossy, 1, id);
}

int eng_series_set_lossy_preflight(eng *db, uint32_t sid, const tsdb_lossy *lossy, bool *need_write,
                                   int64_t *noop_from_ts)
{
    *need_write = false;
    if (noop_from_ts)
        *noop_from_ts = INT64_MIN;
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!lossy || lossy->from_ts == INT64_MAX)
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc)
        return rc;
    if (sid >= eng_series_count(db))
        return TSDB_ERR_NOTFOUND;
    int type = series_type(&db->series, sid);
    if (type != TSDB_FLOAT32 && type != TSDB_FLOAT64)
        return TSDB_ERR_INVALID;
    quant_cfg new_cfg;
    if (!lossy_from_api(type, lossy, &new_cfg))
        return TSDB_ERR_INVALID;

    quant_cfg cur_cfg = {.mode = QUANT_NONE, .exp = 0, .band = 0.0};
    int64_t last_ft = INT64_MIN;
    uint32_t cur_n = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        cur_n = db->lossy.h[sid].n;
        cur_cfg = db->lossy.h[sid].e[cur_n - 1].cfg;
        last_ft = db->lossy.h[sid].e[cur_n - 1].from_ts;
    }
    pthread_rwlock_unlock(&db->lossy_rw);

    /* Setting NONE on a plain series or re-applying the exact active config is an idempotent no-op:
     * never creates LOSSY/requires=lossy or consumes a history slot. */
    if ((cur_n == 0 && new_cfg.mode == QUANT_NONE) || (cur_n > 0 && quant_cfg_equal(&cur_cfg, &new_cfg))) {
        if (noop_from_ts)
            *noop_from_ts = cur_n > 0 ? last_ft : INT64_MIN;
        return leader_unlogged(db);
    }
    if (cur_n >= TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;
    *need_write = true;
    return 0;
}

static int series_set_lossy_steps(eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts,
                                  bool publish_manifest)
{
    bool need_write = false;
    int64_t noop_ft = INT64_MIN;
    int rc = eng_series_set_lossy_preflight(db, sid, lossy, &need_write, &noop_ft);
    if (rc)
        return rc;
    if (!need_write) {
        if (eff_from_ts)
            *eff_from_ts = noop_ft;
        return 0;
    }
    int type = series_type(&db->series, sid);
    quant_cfg new_cfg;
    if (!lossy_from_api(type, lossy, &new_cfg))
        return TSDB_ERR_INVALID;

    /* Check current newest setting to decide W3 (coarser) vs W8 (finer). */
    quant_cfg cur_cfg = {.mode = QUANT_NONE, .exp = 0, .band = 0.0};
    int64_t last_ft = INT64_MIN;
    uint32_t cur_n = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        cur_n = db->lossy.h[sid].n;
        cur_cfg = db->lossy.h[sid].e[cur_n - 1].cfg;
        last_ft = db->lossy.h[sid].e[cur_n - 1].from_ts;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if ((cur_n == 0 && new_cfg.mode == QUANT_NONE) || (cur_n > 0 && quant_cfg_equal(&cur_cfg, &new_cfg))) {
        if (eff_from_ts)
            *eff_from_ts = cur_n > 0 ? last_ft : INT64_MIN;
        return leader_unlogged(db);
    }
    if (cur_n >= TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;

    bool finer = lossy_is_finer(type, &cur_cfg, &new_cfg);
    if (!finer) {
        /* W4: set has_lossy under flush_lock before taking lossy_lock */
        if (new_cfg.mode != QUANT_NONE && !atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
            pthread_mutex_lock(&db->flush_lock);
            atomic_store_explicit(&db->has_lossy, true, memory_order_release);
            pthread_mutex_unlock(&db->flush_lock);
        }
        pthread_mutex_lock(&db->lossy_lock);
        /* Re-check under lossy_lock in case a concurrent change raced */
        cur_cfg = (quant_cfg){.mode = QUANT_NONE, .exp = 0, .band = 0.0};
        last_ft = INT64_MIN;
        cur_n = 0;
        pthread_rwlock_rdlock(&db->lossy_rw);
        if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
            cur_n = db->lossy.h[sid].n;
            cur_cfg = db->lossy.h[sid].e[cur_n - 1].cfg;
            last_ft = db->lossy.h[sid].e[cur_n - 1].from_ts;
        }
        pthread_rwlock_unlock(&db->lossy_rw);
        if ((cur_n == 0 && new_cfg.mode == QUANT_NONE) || (cur_n > 0 && quant_cfg_equal(&cur_cfg, &new_cfg))) {
            pthread_mutex_unlock(&db->lossy_lock);
            if (eff_from_ts)
                *eff_from_ts = cur_n > 0 ? last_ft : INT64_MIN;
            return leader_unlogged(db);
        }
        if (cur_n >= TSDB_LOSSY_HISTORY_MAX) {
            pthread_mutex_unlock(&db->lossy_lock);
            return TSDB_ERR_INVALID;
        }
        if (lossy_is_finer(type, &cur_cfg, &new_cfg)) {
            pthread_mutex_unlock(&db->lossy_lock);
            finer = true;
        } else {
            int64_t ft = lossy->from_ts == TSDB_LOSSY_TS_NOW ? eng_now_ms(db) : lossy->from_ts;
            if (cur_n > 0 && ft <= last_ft) {
                if (lossy->from_ts == TSDB_LOSSY_TS_NOW) {
                    if (last_ft == INT64_MAX) {
                        pthread_mutex_unlock(&db->lossy_lock);
                        return TSDB_ERR_INVALID;
                    }
                    ft = last_ft + 1;
                } else {
                    pthread_mutex_unlock(&db->lossy_lock);
                    return TSDB_ERR_INVALID;
                }
            }
            lossy_pin_begin(db);
            rc = lossy_persist_and_push_locked(db, sid, ft, &new_cfg, 0, 0);
            lossy_pin_end(db, rc);
            pthread_mutex_unlock(&db->lossy_lock);
            if (rc == 0) {
                if (publish_manifest)
                    manifest_publish(db);
                if (eff_from_ts)
                    *eff_from_ts = ft;
            }
            return rc;
        }
    }

    /* W12: On a leader, immediately refuse finer change if replay floor < wtail_from (never block). */
    if (!lossy_leader_floor_ready(db))
        return TSDB_ERR_UNAVAILABLE;

    /* W8/W9: Finer change (including back to TSDB_LOSSY_NONE).
     * Lock order: flush_lock > cls_rw (write) > lossy_lock.
     * Use a 5 ms timed wrlock (mirroring classes.c switch_wrlock) so a long large insert never stalls flushes. */
    for (;;) {
        pthread_mutex_lock(&db->flush_lock);
        struct timespec ts_w;
        clock_gettime(CLOCK_REALTIME, &ts_w);
        ts_w.tv_nsec += 5 * 1000000L;
        if (ts_w.tv_nsec >= 1000000000L)
            ts_w.tv_sec++, ts_w.tv_nsec -= 1000000000L;
        if (pthread_rwlock_timedwrlock(&db->cls_rw, &ts_w) == 0)
            break;
        pthread_mutex_unlock(&db->flush_lock);
        if (eng_check(db) != 0)
            return TSDB_ERR_IO;
        usleep(5000);
    }
    pthread_mutex_lock(&db->lossy_lock);

    /* Re-check W12 under flush_lock/lossy_lock. */
    if (!lossy_leader_floor_ready(db)) {
        pthread_mutex_unlock(&db->lossy_lock);
        pthread_rwlock_unlock(&db->cls_rw);
        pthread_mutex_unlock(&db->flush_lock);
        return TSDB_ERR_UNAVAILABLE;
    }

    /* Publish affected series id and turn lossy_gen odd under buf_lock (W5). */
    pthread_mutex_lock(&db->buf_lock);
    db->lossy.active_finer_sids = &sid;
    db->lossy.active_finer_n = 1;
    atomic_fetch_add_explicit(&db->lossy_gen, 1, memory_order_release); /* even -> odd */
    pthread_mutex_unlock(&db->buf_lock);

    /* Re-read history under lock */
    cur_n = 0;
    last_ft = INT64_MIN;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        cur_n = db->lossy.h[sid].n;
        last_ft = db->lossy.h[sid].e[cur_n - 1].from_ts;
    }
    pthread_rwlock_unlock(&db->lossy_rw);

    int64_t ft = 0;
    if (cur_n >= TSDB_LOSSY_HISTORY_MAX) {
        rc = TSDB_ERR_INVALID;
    } else {
        int64_t newest = lossy_mutant_get() == LOSSY_MUT_FINER_NO_GUARD ? INT64_MIN : lossy_newest_row(db, sid);
        if (lossy_mutant_get() == LOSSY_MUT_GEN_NO_CHECK)
            usleep(5000); /* widen the odd-gen window after newest-row snapshot so racing writers expose W5 */
        int64_t now = eng_now_ms(db);
        int64_t min_ft = now;
        if (newest != INT64_MIN) {
            if (newest == INT64_MAX) {
                rc = TSDB_ERR_INVALID;
            } else if (newest + 1 > min_ft) {
                min_ft = newest + 1;
            }
        }
        if (rc == 0 && cur_n > 0 && last_ft >= min_ft) {
            if (last_ft == INT64_MAX)
                rc = TSDB_ERR_INVALID;
            else
                min_ft = last_ft + 1;
        }
        if (rc == 0) {
            ft = (lossy->from_ts == TSDB_LOSSY_TS_NOW || lossy->from_ts < min_ft) ? min_ft : lossy->from_ts;
            uint64_t fseq = atomic_fetch_add_explicit(&db->lossy_finer_seq, 1, memory_order_acq_rel) + 1;
            rc = lossy_persist_and_push_locked(db, sid, ft, &new_cfg, 0, fseq);
        }
    }

    /* Always restore lossy_gen to even before releasing locks (W8). */
    pthread_mutex_lock(&db->buf_lock);
    db->lossy.active_finer_sids = NULL;
    db->lossy.active_finer_n = 0;
    atomic_fetch_add_explicit(&db->lossy_gen, 1, memory_order_release); /* odd -> even */
    pthread_cond_broadcast(&db->lossy_cv);
    pthread_mutex_unlock(&db->buf_lock);

    pthread_mutex_unlock(&db->lossy_lock);
    pthread_rwlock_unlock(&db->cls_rw);
    pthread_mutex_unlock(&db->flush_lock);

    if (rc == 0) {
        if (publish_manifest)
            manifest_publish(db);
        if (eff_from_ts)
            *eff_from_ts = ft;
    }
    return rc;
}

static int eng_series_set_lossy_impl(eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts,
                                     bool publish_manifest)
{
    const bool worked = eng_check(db) == 0;
    return leader_outcome(db, worked, series_set_lossy_steps(db, sid, lossy, eff_from_ts, publish_manifest));
}

int eng_series_set_lossy(eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts)
{
    return eng_series_set_lossy_impl(db, sid, lossy, eff_from_ts, true);
}

int eng_series_set_lossy_batch(eng *db, const uint32_t *sids, size_t n, const tsdb_lossy *lossy, int64_t *eff_from_ts,
                               size_t *done)
{
    if (done)
        *done = 0;
    if (!sids || n == 0 || !lossy)
        return TSDB_ERR_INVALID;
    /* Validate every sid in the batch before mutating anything. */
    for (size_t i = 0; i < n; i++) {
        bool nw = false;
        int rc = eng_series_set_lossy_preflight(db, sids[i], lossy, &nw, NULL);
        if (rc != 0)
            return rc;
    }
    size_t completed = 0;
    int err = 0;
    for (size_t i = 0; i < n; i++) {
        int64_t ft = INT64_MIN;
        int rc = eng_series_set_lossy_impl(db, sids[i], lossy, &ft, false);
        if (rc != 0) {
            err = rc;
            break;
        }
        if (eff_from_ts)
            eff_from_ts[i] = ft;
        completed++;
    }
    /* Publish MANIFEST once for the whole batch (if anything was applied). */
    if (completed > 0 && err != TSDB_ERR_INDETERMINATE)
        manifest_publish(db);
    if (done)
        *done = completed;
    if (err != 0) {
        if (err == TSDB_ERR_INDETERMINATE)
            return TSDB_ERR_INDETERMINATE; /* W13: never mask indeterminate */
        return completed > 0 ? TSDB_ERR_PARTIAL : err;
    }
    return 0;
}

int eng_series_lossy_get(eng *db, uint32_t sid, tsdb_lossy *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    if (sid >= eng_series_count(db))
        return TSDB_ERR_NOTFOUND;
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire) &&
        !atomic_load_explicit(&db->lossy.has_rules, memory_order_acquire)) {
        lossy_to_api(NULL, out);
        return 0;
    }
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0)
        lossy_to_api(&db->lossy.h[sid].e[db->lossy.h[sid].n - 1], out);
    else
        lossy_to_api(NULL, out);
    pthread_rwlock_unlock(&db->lossy_rw);
    return 0;
}

int eng_series_lossy_history(eng *db, uint32_t sid, tsdb_lossy *out, size_t cap, size_t *count)
{
    if (!count)
        return TSDB_ERR_INVALID;
    if (sid >= eng_series_count(db))
        return TSDB_ERR_NOTFOUND;
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire) &&
        !atomic_load_explicit(&db->lossy.has_rules, memory_order_acquire)) {
        *count = 0;
        return 0;
    }
    pthread_rwlock_rdlock(&db->lossy_rw);
    uint32_t n = sid < db->lossy.cap ? db->lossy.h[sid].n : 0;
    *count = n;
    for (uint32_t i = 0; i < n && i < cap && out; i++)
        lossy_to_api(&db->lossy.h[sid].e[i], &out[i]);
    pthread_rwlock_unlock(&db->lossy_rw);
    return 0;
}

static void lossy_accum_entry(int type, const quant_cfg *c, double *ma, double *mr, uint32_t *fl)
{
    if (c->mode == QUANT_NONE)
        return;
    if (c->mode == QUANT_MANTISSA) {
        double r = quant_rel_error(c);
        if (r > *mr)
            *mr = r;
        *fl |= TSDB_LOSSY_F_REL;
    } else if (c->mode == QUANT_DEADBAND) {
        if (c->band > *ma)
            *ma = c->band;
        *fl |= TSDB_LOSSY_F_DEADBAND;
    } else if (c->mode == QUANT_SWINGDOOR) {
        if (c->band > *ma)
            *ma = c->band;
        *fl |= TSDB_LOSSY_F_SWINGDOOR;
    } else {
        double a = quant_abs_error(type, c);
        if (a > *ma)
            *ma = a;
        *fl |= TSDB_LOSSY_F_ABS;
    }
}

int eng_series_lossy_bound(eng *db, uint32_t sid, int64_t start, int64_t end, double *max_abs, double *max_rel,
                           uint32_t *flags)
{
    if (max_abs)
        *max_abs = 0.0;
    if (max_rel)
        *max_rel = 0.0;
    if (flags)
        *flags = 0;
    if (sid >= eng_series_count(db))
        return TSDB_ERR_NOTFOUND;
    if (start >= end || !atomic_load_explicit(&db->has_lossy, memory_order_acquire))
        return 0;
    int type = series_type(&db->series, sid);
    double ma = 0.0, mr = 0.0;
    uint32_t fl = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        const lossy_hist *h = &db->lossy.h[sid];
        for (uint32_t i = 0; i < h->n; i++) {
            int64_t lo = h->e[i].from_ts;
            int64_t hi = (i + 1 < h->n) ? h->e[i + 1].from_ts : INT64_MAX;
            if (hi <= start || lo >= end)
                continue;
            lossy_accum_entry(type, &h->e[i].cfg, &ma, &mr, &fl);
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (max_abs)
        *max_abs = ma;
    if (max_rel)
        *max_rel = mr;
    if (flags)
        *flags = fl;
    return 0;
}

/* ---- Write-path helpers (Track L3) ---- */

uint64_t lossy_gen_now(const eng *db)
{
    return atomic_load_explicit(&db->lossy_gen, memory_order_acquire);
}

/* Finds the active entry for ts in a series history (caller holds lossy_rw rdlock).
 * Also returns *next_from = next entry's from_ts (INT64_MAX if none) so runs avoid per-row searches. */
static inline const quant_cfg *hist_at(const lossy_hist *h, int64_t ts, int64_t *lo_out, int64_t *hi_out)
{
    if (!h || h->n == 0) {
        *lo_out = INT64_MIN;
        *hi_out = INT64_MAX;
        return NULL;
    }
    /* Fast path: common case of 1 entry or ts >= newest entry */
    uint32_t last = h->n - 1;
    if (LIKELY(ts >= h->e[last].from_ts)) {
        *lo_out = h->e[last].from_ts;
        *hi_out = INT64_MAX;
        return quant_mode_is_quant(h->e[last].cfg.mode) ? &h->e[last].cfg : NULL;
    }
    if (ts < h->e[0].from_ts) {
        *lo_out = INT64_MIN;
        *hi_out = h->e[0].from_ts;
        return NULL;
    }
    uint32_t lo = 0, hi = last;
    while (lo + 1 < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (h->e[mid].from_ts <= ts)
            lo = mid;
        else
            hi = mid;
    }
    *lo_out = h->e[lo].from_ts;
    *hi_out = h->e[lo + 1].from_ts;
    return quant_mode_is_quant(h->e[lo].cfg.mode) ? &h->e[lo].cfg : NULL;
}

bool lossy_batch_active(eng *db, int type, const uint32_t *series, uint32_t cs, size_t n)
{
    if (n == 0 || (type != TSDB_FLOAT32 && type != TSDB_FLOAT64))
        return false;
    if (LIKELY(!atomic_load_explicit(&db->has_lossy, memory_order_acquire)))
        return false;
    bool active = false;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (!series) {
        active = cs < db->lossy.cap && db->lossy.h[cs].has_quant;
    } else {
        for (size_t i = 0; i < n; i++) {
            uint32_t s = series[i];
            if (s < db->lossy.cap && db->lossy.h[s].has_quant) {
                active = true;
                break;
            }
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return active;
}

bool lossy_quantize_batch(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *in,
                          void *out, size_t n)
{
    size_t wd = type_width(type);
    if (n == 0)
        return false;
    if ((type != TSDB_FLOAT32 && type != TSDB_FLOAT64) ||
        LIKELY(!atomic_load_explicit(&db->has_lossy, memory_order_acquire))) {
        if (out != in)
            memcpy(out, in, n * wd);
        return false;
    }
    bool did_any = false;
    pthread_rwlock_rdlock(&db->lossy_rw);
    size_t i = 0;
    while (i < n) {
        uint32_t s = series ? series[i] : cs;
        const lossy_hist *h = (s < db->lossy.cap && db->lossy.h[s].has_quant) ? &db->lossy.h[s] : NULL;
        if (!h) {
            size_t j = i + 1;
            if (!series) {
                j = n;
            } else {
                while (j < n && (series[j] == s || series[j] >= db->lossy.cap || !db->lossy.h[series[j]].has_quant))
                    j++;
            }
            if (out != in)
                memcpy((uint8_t *)out + i * wd, (const uint8_t *)in + i * wd, (j - i) * wd);
            i = j;
            continue;
        }
        int64_t lo, hi;
        const quant_cfg *cfg = hist_at(h, ts[i], &lo, &hi);
        size_t j = i + 1;
        while (j < n && (!series || series[j] == s) && ts[j] >= lo && ts[j] < hi)
            j++;
        size_t len = j - i;
        if (!cfg) {
            if (out != in)
                memcpy((uint8_t *)out + i * wd, (const uint8_t *)in + i * wd, len * wd);
        } else {
            quant_vals(type, (const uint8_t *)in + i * wd, (uint8_t *)out + i * wd, len, cfg);
            did_any = true;
        }
        i = j;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return did_any;
}

bool lossy_small_check_locked(eng *db, uint64_t gen_before, const uint32_t *series, uint32_t cs, size_t n)
{
    if (lossy_mutant_get() == LOSSY_MUT_GEN_NO_CHECK)
        return true;
    uint64_t cur = atomic_load_explicit(&db->lossy_gen, memory_order_acquire);
    /* (b) gen_before is even and unchanged */
    if ((gen_before & 1u) == 0 && cur == gen_before)
        return true;
    /* (c) cur is odd, cur == gen_before or cur == gen_before + 1, and none of our series is affected */
    if ((cur & 1u) != 0 && (cur == gen_before || cur == gen_before + 1) && db->lossy.active_finer_n > 0) {
        const uint32_t *af = db->lossy.active_finer_sids;
        size_t afn = db->lossy.active_finer_n;
        bool hit = false;
        if (!series) {
            for (size_t k = 0; k < afn; k++)
                if (cs == af[k]) {
                    hit = true;
                    break;
                }
        } else {
            for (size_t i = 0; i < n && !hit; i++)
                for (size_t k = 0; k < afn; k++)
                    if (series[i] == af[k]) {
                        hit = true;
                        break;
                    }
        }
        if (!hit)
            return true;
    }
    /* Wait while odd, then caller re-rounds from caller's original values (W5). */
    while ((atomic_load_explicit(&db->lossy_gen, memory_order_acquire) & 1u) != 0)
        pthread_cond_wait(&db->lossy_cv, &db->buf_lock);
    return false;
}

static void lossy_note_qstats_impl(eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq,
                                   bool filter_only)
{
    if (!cur_qstats || cur_qstats_probe || start >= end)
        return;
    if (filter_only && lossy_mutant_get() == LOSSY_MUT_FILTER_ROWS_ONLY)
        return;
    if (LIKELY(!atomic_load_explicit(&db->has_lossy, memory_order_acquire)))
        return;
    if (sid >= eng_series_count(db))
        return;
    int type = series_type(&db->series, sid);
    double ma = 0.0, mr = 0.0;
    uint32_t fl = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        const lossy_hist *h = &db->lossy.h[sid];
        bool ignore_cap = lossy_mutant_get() == LOSSY_MUT_FINER_EARLY;
        /* W15: skip any finer entry installed after snap_finer_seq; extend prior entry's hi past skipped entries. */
        for (uint32_t i = 0; i < h->n; i++) {
            if (!ignore_cap && h->e[i].finer_seq > snap_finer_seq)
                continue;
            int64_t lo = h->e[i].from_ts;
            int64_t hi = INT64_MAX;
            for (uint32_t j = i + 1; j < h->n; j++) {
                if (ignore_cap || h->e[j].finer_seq <= snap_finer_seq) {
                    hi = h->e[j].from_ts;
                    break;
                }
            }
            if (hi <= start || lo >= end)
                continue;
            const quant_cfg *c = &h->e[i].cfg;
            if (filter_only && !quant_mode_is_filter(c->mode))
                continue;
            lossy_accum_entry(type, c, &ma, &mr, &fl);
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (fl)
        qstats_note_lossy(cur_qstats, ma, mr, fl);
}

void lossy_note_qstats(eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq)
{
    lossy_note_qstats_impl(db, sid, start, end, snap_finer_seq, false);
}

void lossy_note_qstats_filter(eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq)
{
    lossy_note_qstats_impl(db, sid, start, end, snap_finer_seq, true);
}

uint64_t eng_lossy_series_count(eng *db)
{
    if (!db || !atomic_load_explicit(&db->has_lossy, memory_order_acquire))
        return 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    uint64_t cnt = db->lossy.active_lossy_series;
    pthread_rwlock_unlock(&db->lossy_rw);
    return cnt;
}

double lossy_bound_hint(eng *db, uint32_t sid, int64_t tmin, int64_t tmax)
{
    if (LIKELY(!atomic_load_explicit(&db->has_lossy, memory_order_acquire)))
        return 0.0;
    double e = 0.0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
        const lossy_hist *h = &db->lossy.h[sid];
        int64_t lo, hi;
        const quant_cfg *c = hist_at(h, tmax, &lo, &hi);
        if (c && c->mode == QUANT_BOUND)
            e = c->band;
        else if (tmin < lo) {
            const quant_cfg *c2 = hist_at(h, tmin, &lo, &hi);
            if (c2 && c2->mode == QUANT_BOUND)
                e = c2->band;
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return e;
}

int lossy_apply_create_marker(eng *db, const mk_lossy *ml)
{
    if (!ml || ml->nhist == 0 || ml->nhist > TSDB_LOSSY_HISTORY_MAX || !ml->hist || !ml->name || ml->name_len == 0)
        return TSDB_ERR_CORRUPT;
    if (ml->record_off % 8 != 0)
        return TSDB_ERR_CORRUPT;
    if (ml->vtype != TSDB_FLOAT32 && ml->vtype != TSDB_FLOAT64)
        return TSDB_ERR_CORRUPT;
    quant_cfg stack_cfgs[16];
    int64_t stack_fts[16];
    quant_cfg *cfgs = ml->nhist <= 16 ? stack_cfgs : malloc(ml->nhist * sizeof *cfgs);
    int64_t *fts = ml->nhist <= 16 ? stack_fts : malloc(ml->nhist * sizeof *fts);
    if (!cfgs || !fts) {
        if (cfgs != stack_cfgs)
            free(cfgs);
        if (fts != stack_fts)
            free(fts);
        return TSDB_ERR_NOMEM;
    }
    bool any_lossy = false;
    bool is_flt = ml->is_filter != 0;
    int rc = 0;
    for (uint32_t i = 0; i < ml->nhist; i++) {
        uint8_t em;
        int8_t ee;
        int64_t ft, mg = 0;
        double eb;
        if (is_flt)
            mk_lossy_fhist_get(ml->hist, i, &em, &ee, &ft, &eb, &mg);
        else
            mk_lossy_hist_get(ml->hist, i, &em, &ee, &ft, &eb);
        cfgs[i] = (quant_cfg){.mode = em, .exp = ee, .band = eb, .max_gap_ms = mg};
        fts[i] = ft;
        if (ft == INT64_MAX || (i > 0 && ft <= fts[i - 1]) || !quant_cfg_valid((int)ml->vtype, &cfgs[i])) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (cfgs[i].mode != QUANT_NONE)
            any_lossy = true;
    }
    if (rc == 0 && any_lossy && !atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }
    if (rc == 0) {
        uint32_t count = eng_series_count(db);
        if (ml->series < count) {
            /* Idempotent replay: verify SERIES entry matches AND LOSSY bytes at record_off match. */
            rc = eng_series_apply_hook(db, ml->name, ml->name_len, (int)ml->vtype, ml->sflags, ml->series, NULL, NULL,
                                       NULL);
            if (rc == 0) {
                size_t total = 0;
                for (uint32_t i = 0; i < ml->nhist; i++)
                    total += lossy_rec_bytes(&cfgs[i]);
                uint8_t *want = malloc(total);
                uint8_t *have = malloc(total);
                if (!want || !have) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    size_t wpos = 0;
                    for (uint32_t i = 0; i < ml->nhist; i++)
                        wpos += lossy_rec_pack_any(want + wpos, ml->record_off + wpos, ml->series, fts[i], &cfgs[i],
                                                   LOSSY_REC_CREATE);
                    pthread_mutex_lock(&db->lossy_lock);
                    ssize_t r = (db->lossy.fd >= 0 && ml->record_off + total <= db->lossy.size)
                                    ? pread(db->lossy.fd, have, total, (off_t)ml->record_off)
                                    : -1;
                    pthread_mutex_unlock(&db->lossy_lock);
                    if (r != (ssize_t)total || memcmp(have, want, total) != 0)
                        rc = TSDB_ERR_CORRUPT;
                }
                free(want);
                free(have);
            }
        } else {
            /* S6: Run writer's create under series.append_lock > lossy_lock without marker emission. */
            struct create_lossy_ctx ctx = {
                .db = db,
                .name = ml->name,
                .name_len = ml->name_len,
                .type = (int)ml->vtype,
                .sflags = ml->sflags,
                .cfgs = cfgs,
                .from_ts = fts,
                .nhist = ml->nhist,
                .is_replica_apply = true,
                .expected_off = ml->record_off,
            };
            rc = eng_series_apply_hook(db, ml->name, ml->name_len, (int)ml->vtype, ml->sflags, ml->series,
                                       create_lossy_pre_sync, create_lossy_post_sync, &ctx);
        }
    }
    if (cfgs != stack_cfgs)
        free(cfgs);
    if (fts != stack_fts)
        free(fts);
    return rc;
}

int lossy_apply_marker(eng *db, const mk_lossy *ml)
{
    if (!ml || (ml->rec_flags & ~(uint16_t)LOSSY_REC_CREATE) != 0)
        return TSDB_ERR_CORRUPT;
    if (ml->series >= eng_series_count(db)) {
        fprintf(stderr, "tsdb: %s: LOSSY marker names unknown series %" PRIu32 " (SERIES has %" PRIu32 ")\n",
                db->dir, ml->series, eng_series_count(db));
        return TSDB_ERR_CORRUPT;
    }
    int stype = series_type(&db->series, ml->series);
    quant_cfg cfg = {.mode = ml->mode, .exp = ml->exp, .band = ml->band, .max_gap_ms = ml->max_gap_ms};
    if (!quant_cfg_valid(stype, &cfg)) {
        fprintf(stderr, "tsdb: %s: LOSSY marker for series %" PRIu32 " has invalid mode/param for type %d\n",
                db->dir, ml->series, stype);
        return TSDB_ERR_CORRUPT;
    }
    if (ml->record_off % 8 != 0) {
        fprintf(stderr, "tsdb: %s: LOSSY marker offset %" PRIu64 " is not aligned to 8\n", db->dir, ml->record_off);
        return TSDB_ERR_CORRUPT;
    }
    if (cfg.mode != QUANT_NONE && !atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        /* W4: set has_lossy under flush_lock before taking lossy_lock */
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }
    pthread_mutex_lock(&db->lossy_lock);
    if (ml->record_off < db->lossy.size) {
        /* Replay idempotency: verify existing record matches leader's marker (mirrors src/retention.c:896). */
        uint8_t have[LOSSY_FILTER_REC_SIZE], want[LOSSY_FILTER_REC_SIZE];
        size_t rlen = lossy_rec_pack_any(want, ml->record_off, ml->series, ml->from_ts, &cfg, ml->rec_flags);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, rlen, (off_t)ml->record_off) : -1;
        pthread_mutex_unlock(&db->lossy_lock);
        if (r != (ssize_t)rlen || memcmp(have, want, rlen) != 0) {
            fprintf(stderr, "tsdb: %s: LOSSY record at offset %" PRIu64 " differs from leader's marker: history diverged\n",
                    db->dir, ml->record_off);
            return TSDB_ERR_CORRUPT;
        }
        return 0;
    }
    if (ml->record_off != db->lossy.size) {
        fprintf(stderr, "tsdb: %s: the leader's LOSSY record is at offset %" PRIu64
                        ", this replica's file ends at %" PRIu64 ": its history is not the leader's\n",
                db->dir, ml->record_off, db->lossy.size);
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t fseq = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (ml->series < db->lossy.cap && db->lossy.h[ml->series].n > 0) {
        const quant_cfg *prev_c = &db->lossy.h[ml->series].e[db->lossy.h[ml->series].n - 1].cfg;
        if (lossy_is_finer(stype, prev_c, &cfg))
            fseq = atomic_fetch_add_explicit(&db->lossy_finer_seq, 1, memory_order_acq_rel) + 1;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    int rc = lossy_persist_and_push_locked(db, ml->series, ml->from_ts, &cfg, ml->rec_flags, fseq);
    pthread_mutex_unlock(&db->lossy_lock);
    if (rc == 0)
        manifest_publish(db);
    return rc;
}

/* ---- Rule-based lossy defaults (docs/design-lossy.md §5.4–§5.5, D16, S4/S7/P2-P5) ---- */

int eng_lossy_rule_validate(uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg, uint32_t flags,
                            uint32_t *norm_kind, char *norm_pat, size_t *norm_len, quant_cfg *qcfg)
{
    if (!cfg || !norm_kind || !norm_pat || !norm_len || !qcfg)
        return TSDB_ERR_INVALID;
    if ((flags & ~(uint32_t)TSDB_LOSSY_RULE_EXISTING) != 0)
        return TSDB_ERR_INVALID;
    if (cfg->from_ts == INT64_MAX)
        return TSDB_ERR_INVALID;
    size_t plen = pattern ? strlen(pattern) : 0;
    if (lossy_sel_normalize(sel_kind, pattern ? pattern : "", plen, norm_kind, norm_pat, norm_len) != 0)
        return TSDB_ERR_INVALID;
    /* P3: validate against float64's table (broadest supported float type). */
    if (!lossy_from_api(TSDB_FLOAT64, cfg, qcfg))
        return TSDB_ERR_INVALID;
    return 0;
}

/* Called by series_dict under append_lock right before publishing a plain series id (S7). */
int lossy_on_plain_create(void *arg, uint32_t sid, const char *name, size_t len, int type)
{
    eng *db = arg;
    /* Gate on has_rules / has_sum_rules (not has_lossy) so mode-NONE and summary rules apply identically live and on reopen. */
    bool want_lossy = atomic_load_explicit(&db->lossy.has_rules, memory_order_acquire) &&
                      (type == TSDB_FLOAT32 || type == TSDB_FLOAT64);
    bool want_sum = atomic_load_explicit(&db->lossy.has_sum_rules, memory_order_acquire) && lossy_summary_type_ok(type);
    if (LIKELY(!want_lossy && !want_sum))
        return 0;
    int rc = 0;
    pthread_mutex_lock(&db->lossy_lock);
    pthread_rwlock_wrlock(&db->lossy_rw);
    if (want_lossy && db->lossy.nrules > 0) {
        rc = lossy_recompute_future_sid_locked(db, sid, name, len, type);
        if (rc == 0 && sid + 1 > db->lossy.applied_nseries)
            db->lossy.applied_nseries = sid + 1;
    }
    if (rc == 0 && want_sum && db->lossy.nsum_rules > 0) {
        rc = lossy_recompute_sum_sid_locked(db, sid, name, len, type);
        if (rc == 0 && sid + 1 > db->lossy.sum_applied_nseries)
            db->lossy.sum_applied_nseries = sid + 1;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    pthread_mutex_unlock(&db->lossy_lock);
    return rc;
}

static int lossy_emit_rule_marker_locked(eng *db, uint64_t rule_id, uint32_t first_id, uint32_t sel_kind,
                                         const char *pat, size_t pat_len, int64_t from_ts, const quant_cfg *cfg,
                                         uint32_t rule_flags, uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    bool is_flt = quant_mode_is_filter(cfg->mode);
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = (uint16_t)(MK_LOSSY_RULE | (is_flt ? MK_LOSSY_FILTER : 0u));
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = first_id,
        .mode = (uint8_t)cfg->mode,
        .exp = cfg->exp,
        .from_ts = from_ts,
        .band = cfg->band,
        .max_gap_ms = is_flt ? cfg->max_gap_ms : 0,
        .record_off = off,
        .name = pat_len ? pat : NULL,
        .name_len = (uint32_t)pat_len,
        .rule_id = rule_id,
        .sel_kind = (uint16_t)sel_kind,
        .rule_flags = (uint16_t)rule_flags,
        .is_filter = is_flt ? 1 : 0,
    };
    return jr_markers(db, &m, 1, "a LOSSY rule marker was appended but its commit point did not come");
}

static int lossy_emit_rule_drop_marker_locked(eng *db, uint64_t rule_id, uint32_t end_id, uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_RULE_DROP;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = end_id,
        .rule_id = rule_id,
        .record_off = off,
    };
    return jr_markers(db, &m, 1, "a LOSSY rule drop marker was appended but its commit point did not come");
}

static int lossy_rule_add_impl(eng *db, uint32_t sel_kind, const char *pattern, size_t pat_len, int64_t req_from_ts,
                               const quant_cfg *qcfg, uint32_t flags, bool is_replica, uint64_t rep_rule_id,
                               uint32_t rep_first_id, uint64_t rep_off, uint64_t *rule_id_out)
{
    if (!is_replica) {
        if (db->opt.read_only || db->rp)
            return TSDB_ERR_READONLY;
        if (db->leader_open && !db->rp && !eng_jr(db))
            return TSDB_ERR_UNAVAILABLE;
    }
    int rc = eng_check(db);
    if (rc != 0)
        return rc;
    /* W4: raise has_lossy under flush_lock BEFORE taking series.append_lock or lossy_lock. */
    if (qcfg->mode != QUANT_NONE && !atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }

    /* S4/S6: lock order series.append_lock > lossy_lock. */
    size_t n_apply = 0;
    pthread_mutex_lock(&db->series.append_lock);
    pthread_mutex_lock(&db->lossy_lock);

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }

    uint32_t nseries = eng_series_count(db);
    uint32_t first_id = is_replica ? rep_first_id : nseries;
    if (is_replica && rep_first_id > nseries) {
        fprintf(stderr, "tsdb: %s: LOSSY rule marker names first_id %u (SERIES has %u)\n", db->dir, rep_first_id,
                nseries);
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }

    size_t total = lossy_rule_rec_size(pat_len);
    uint64_t rid = is_replica ? rep_rule_id : db->lossy.next_rule_id;
    int64_t eff_ft = req_from_ts;
    if (!is_replica) {
        if (flags & TSDB_LOSSY_RULE_EXISTING)
            eff_ft = req_from_ts == TSDB_LOSSY_TS_NOW ? eng_now_ms(db) : req_from_ts;
        else
            eff_ft = req_from_ts == TSDB_LOSSY_TS_NOW ? TSDB_LOSSY_TS_ALL : req_from_ts;
    }

    if (is_replica) {
        if (rep_off < db->lossy.size) {
            /* Idempotent replay: verify existing record matches marker byte-for-byte. */
            if (rep_off + total > db->lossy.size) {
                rc = TSDB_ERR_CORRUPT;
                goto out_unlock;
            }
            uint8_t *want = malloc(total);
            uint8_t *have = malloc(total);
            if (!want || !have) {
                free(want);
                free(have);
                rc = TSDB_ERR_NOMEM;
                goto out_unlock;
            }
            lossy_rule_rec_pack(want, rep_off, rid, first_id, sel_kind, pattern, pat_len, eff_ft, qcfg, flags);
            ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, total, (off_t)rep_off) : -1;
            bool ok = r == (ssize_t)total && memcmp(have, want, total) == 0;
            free(want);
            free(have);
            rc = ok ? 0 : TSDB_ERR_CORRUPT;
            goto out_unlock;
        }
        if (rep_off != db->lossy.size) {
            fprintf(stderr, "tsdb: %s: LOSSY rule marker offset %" PRIu64 " != replica size %" PRIu64 "\n", db->dir,
                    rep_off, db->lossy.size);
            rc = TSDB_ERR_CORRUPT;
            goto out_unlock;
        }
    }

    /* P3/P4: check every matched existing series [0..first_id) before writing anything. */
    uint32_t *apply_sids = NULL;
    if (flags & TSDB_LOSSY_RULE_EXISTING) {
        size_t cap_apply = 0;
        struct lossy_glob_prog *gp = NULL;
        if (sel_kind == TSDB_LOSSY_SEL_GLOB && pat_len > 0) {
            size_t need = lg_compile(pattern, pat_len, NULL);
            if (!need) {
                rc = TSDB_ERR_INVALID;
                goto out_unlock;
            }
            gp = malloc(need);
            if (!gp) {
                rc = TSDB_ERR_NOMEM;
                goto out_unlock;
            }
            lg_compile(pattern, pat_len, gp);
        }
        pthread_rwlock_rdlock(&db->lossy_rw);
        for (uint32_t s = 0; s < first_id; s++) {
            int st = series_type(&db->series, s);
            if ((st != TSDB_FLOAT32 && st != TSDB_FLOAT64) || !quant_cfg_valid(st, qcfg))
                continue;
            const char *sn = series_name(&db->series, s);
            if (!sn)
                continue;
            bool m = gp ? lg_run_prog(gp, sn, strlen(sn))
                        : lossy_sel_matches(sel_kind, pattern, pat_len, sn, strlen(sn));
            if (!m)
                continue;
            uint32_t cn = s < db->lossy.cap ? db->lossy.h[s].n : 0;
            if (cn > 0) {
                const lossy_entry *last = &db->lossy.h[s].e[cn - 1];
                if (quant_cfg_equal(&last->cfg, qcfg))
                    continue;
                if (cn >= TSDB_LOSSY_HISTORY_MAX || lossy_is_finer(st, &last->cfg, qcfg) || eff_ft <= last->from_ts) {
                    rc = is_replica ? TSDB_ERR_CORRUPT : TSDB_ERR_INVALID;
                    break;
                }
            }
            if (n_apply == cap_apply) {
                size_t nc = cap_apply ? cap_apply * 2 : 16;
                uint32_t *na = realloc(apply_sids, nc * sizeof *na);
                if (!na) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                apply_sids = na;
                cap_apply = nc;
            }
            apply_sids[n_apply++] = s;
        }
        pthread_rwlock_unlock(&db->lossy_rw);
        free(gp);
        if (rc != 0) {
            free(apply_sids);
            goto out_unlock;
        }
        if (n_apply > 0) {
            pthread_rwlock_wrlock(&db->lossy_rw);
            for (size_t i = 0; i < n_apply; i++) {
                rc = hist_reserve_locked(&db->lossy, apply_sids[i]);
                if (rc != 0)
                    break;
            }
            pthread_rwlock_unlock(&db->lossy_rw);
            if (rc != 0) {
                free(apply_sids);
                goto out_unlock;
            }
        }
    }

    rc = lossy_ensure_file_locked(db, quant_mode_is_filter(qcfg->mode));
    if (rc != 0) {
        free(apply_sids);
        goto out_unlock;
    }

    uint64_t off = db->lossy.size;
    /* Allocate and pack record buffer BEFORE emitting the replication marker so OOM can never diverge replicas. */
    uint8_t *rec = malloc(total);
    if (!rec) {
        free(apply_sids);
        rc = TSDB_ERR_NOMEM;
        goto out_unlock;
    }
    lossy_rule_rec_pack(rec, off, rid, first_id, sel_kind, pattern, pat_len, eff_ft, qcfg, flags);

    bool pinned = false;
    if (!is_replica && eng_jr(db) && !db->rp) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_rule_marker_locked(db, rid, first_id, sel_kind, pattern, pat_len, eff_ft, qcfg, flags, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            free(rec);
            free(apply_sids);
            goto out_unlock;
        }
    }

    ssize_t wr = pwrite(db->lossy.fd, rec, total, (off_t)off);
    free(rec);
    if (wr != (ssize_t)total || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append rule to LOSSY", wr >= 0 && wr != (ssize_t)total ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        free(apply_sids);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + total;
    db->lossy.nonfiner_size = db->lossy.size;

    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = rule_push_locked(&db->lossy, rid, first_id, UINT32_MAX, sel_kind, pattern, pat_len, eff_ft, qcfg, flags,
                          off + total);
    if (rc == 0) {
        for (size_t i = 0; i < n_apply; i++) {
            uint32_t s = apply_sids[i];
            int prc = hist_push_seq(&db->lossy, s, eff_ft, qcfg, false, 0);
            if (prc != 0) {
                rc = prc;
                break;
            }
            db->lossy.h[s].has_explicit = true;
        }
    }
    if (rc == 0 && first_id > db->lossy.applied_nseries)
        db->lossy.applied_nseries = first_id;
    pthread_rwlock_unlock(&db->lossy_rw);
    free(apply_sids);

    if (rc != 0) {
        db->lossy.broken = true;
        eng_fail(db, "commit LOSSY rule in memory", rc == TSDB_ERR_NOMEM ? ENOMEM : EIO);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    if (pinned)
        lossy_pin_end(db, 0);
    if (rule_id_out)
        *rule_id_out = rid;

out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    pthread_mutex_unlock(&db->series.append_lock);
    if (rc == 0 && n_apply > 0)
        manifest_publish(db);
    return rc;
}

int eng_lossy_rule_add(eng *db, uint32_t volume, uint32_t sel_kind, const char *pattern, const tsdb_lossy *cfg,
                       uint32_t flags, uint64_t *rule_id)
{
    (void)volume;
    uint32_t norm_kind = 0;
    char norm_pat[TSDB_LOSSY_RULE_PAT_MAX];
    size_t norm_len = 0;
    quant_cfg qcfg;
    int rc = eng_lossy_rule_validate(sel_kind, pattern, cfg, flags, &norm_kind, norm_pat, &norm_len, &qcfg);
    if (rc != 0)
        return rc;
    const bool worked = eng_check(db) == 0; /* leader_outcome: the rule's marker precedes its record, in all of these */
    rc = lossy_rule_add_impl(db, norm_kind, norm_pat, norm_len, cfg->from_ts, &qcfg, flags, false, 0, 0, 0, rule_id);
    return leader_outcome(db, worked, rc);
}

static int lossy_rule_drop_impl(eng *db, uint64_t rule_id, bool is_replica, uint32_t rep_end_id, uint64_t rep_off)
{
    if (!is_replica) {
        if (db->opt.read_only || db->rp)
            return TSDB_ERR_READONLY;
        if (db->leader_open && !db->rp && !eng_jr(db))
            return TSDB_ERR_UNAVAILABLE;
    }
    if (rule_id == 0)
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc != 0)
        return rc;

    pthread_mutex_lock(&db->series.append_lock);
    pthread_mutex_lock(&db->lossy_lock);

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    uint32_t nseries = eng_series_count(db);
    uint32_t end_id = is_replica ? rep_end_id : nseries;
    if (is_replica && rep_end_id > nseries) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off < db->lossy.size) {
        uint8_t have[LOSSY_REC_SIZE], want[LOSSY_REC_SIZE];
        lossy_rule_drop_pack(want, rep_off, rule_id, end_id);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, LOSSY_REC_SIZE, (off_t)rep_off) : -1;
        rc = (r == LOSSY_REC_SIZE && memcmp(have, want, LOSSY_REC_SIZE) == 0) ? 0 : TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off != db->lossy.size) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }

    ssize_t idx = rule_find_idx_locked(&db->lossy, rule_id);
    if (idx < 0 || db->lossy.rules[idx].end_id != UINT32_MAX) {
        rc = is_replica ? TSDB_ERR_CORRUPT : TSDB_ERR_NOTFOUND;
        goto out_unlock;
    }

    rc = lossy_ensure_file_locked(db, false);
    if (rc != 0)
        goto out_unlock;

    uint64_t off = db->lossy.size;
    bool pinned = false;
    if (!is_replica && eng_jr(db) && !db->rp) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_rule_drop_marker_locked(db, rule_id, end_id, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            goto out_unlock;
        }
    }

    uint8_t rec[LOSSY_REC_SIZE];
    lossy_rule_drop_pack(rec, off, rule_id, end_id);
    ssize_t wr = pwrite(db->lossy.fd, rec, LOSSY_REC_SIZE, (off_t)off);
    if (wr != LOSSY_REC_SIZE || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append rule drop to LOSSY", wr >= 0 && wr != LOSSY_REC_SIZE ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + LOSSY_REC_SIZE;
    db->lossy.nonfiner_size = db->lossy.size;

    pthread_rwlock_wrlock(&db->lossy_rw);
    db->lossy.rules[idx].end_id = end_id;
    db->lossy.rules[idx].drop_off = off + LOSSY_REC_SIZE;
    pthread_rwlock_unlock(&db->lossy_rw);

    if (pinned)
        lossy_pin_end(db, 0);

out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    pthread_mutex_unlock(&db->series.append_lock);
    return rc;
}

int eng_lossy_rule_drop(eng *db, uint64_t rule_id)
{
    const bool worked = eng_check(db) == 0;
    return leader_outcome(db, worked, lossy_rule_drop_impl(db, rule_id, false, 0, 0));
}

int eng_lossy_rule_list(eng *db, uint32_t volume, tsdb_lossy_rule *out, size_t cap, size_t *count)
{
    if (!count)
        return TSDB_ERR_INVALID;
    *count = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    size_t n = 0;
    for (size_t i = 0; i < db->lossy.nrules; i++) {
        const lossy_rule_entry *r = &db->lossy.rules[i];
        if (r->end_id != UINT32_MAX)
            continue;
        if (out && n < cap) {
            tsdb_lossy_rule *d = &out[n];
            memset(d, 0, sizeof *d);
            d->id = r->id;
            d->volume = volume;
            d->flags = r->flags;
            d->sel_kind = r->sel_kind;
            d->first_id = r->first_id;
            d->cfg.mode = (tsdb_lossy_mode)r->cfg.mode;
            d->cfg.exp = r->cfg.exp;
            d->cfg.band = r->cfg.band;
            d->cfg.from_ts = r->from_ts;
            d->cfg.max_gap_ms = r->cfg.max_gap_ms;
            if (r->pattern && r->pat_len > 0)
                memcpy(d->pattern, r->pattern, r->pat_len);
        }
        n++;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    *count = n;
    return 0;
}

int eng_lossy_rule_find(eng *db, uint64_t rule_id, uint32_t *sel_kind, char *pat, size_t pat_cap, size_t *pat_len)
{
    int rc = TSDB_ERR_NOTFOUND;
    pthread_rwlock_rdlock(&db->lossy_rw);
    ssize_t idx = rule_find_idx_locked(&db->lossy, rule_id);
    if (idx >= 0 && db->lossy.rules[idx].end_id == UINT32_MAX) {
        const lossy_rule_entry *r = &db->lossy.rules[idx];
        if (sel_kind)
            *sel_kind = r->sel_kind;
        if (pat_len)
            *pat_len = r->pat_len;
        if (pat && pat_cap > 0) {
            size_t cp = r->pat_len < pat_cap - 1 ? r->pat_len : pat_cap - 1;
            if (r->pattern && cp > 0)
                memcpy(pat, r->pattern, cp);
            pat[cp] = '\0';
        }
        rc = 0;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return rc;
}

int lossy_apply_rule_marker(eng *db, const mk_lossy *ml)
{
    if (!ml || ml->rule_id == 0 || ml->sel_kind > TSDB_LOSSY_SEL_GLOB ||
        (ml->rule_flags & ~(uint16_t)TSDB_LOSSY_RULE_EXISTING) != 0)
        return TSDB_ERR_CORRUPT;
    quant_cfg cfg = {.mode = ml->mode, .exp = ml->exp, .band = ml->band, .max_gap_ms = ml->max_gap_ms};
    if (!quant_cfg_valid(TSDB_FLOAT64, &cfg) || ml->from_ts == INT64_MAX)
        return TSDB_ERR_CORRUPT;
    if (ml->name_len >= TSDB_LOSSY_RULE_PAT_MAX || (ml->sel_kind == TSDB_LOSSY_SEL_ALL ? ml->name_len != 0
                                                                                        : (ml->name_len == 0 || !ml->name)))
        return TSDB_ERR_CORRUPT;
    char pat[TSDB_LOSSY_RULE_PAT_MAX];
    if (ml->name_len > 0)
        memcpy(pat, ml->name, ml->name_len);
    pat[ml->name_len] = '\0';
    return lossy_rule_add_impl(db, ml->sel_kind, pat, ml->name_len, ml->from_ts, &cfg, ml->rule_flags, true,
                               ml->rule_id, ml->series, ml->record_off, NULL);
}

int lossy_apply_rule_drop_marker(eng *db, const mk_lossy *ml)
{
    if (!ml || ml->rule_id == 0)
        return TSDB_ERR_CORRUPT;
    return lossy_rule_drop_impl(db, ml->rule_id, true, ml->series, ml->record_off);
}

/* ---- Offline historical requantization (Milestone 2c, docs/design-lossy.md D11/D19) ---- */

static void requant_emit_upd_prefix(const eng *db, const requant_lossy_upd *u, bool emit_rule_e0, uint8_t *out_buf,
                                    uint64_t *out_off)
{
    size_t u_sz = lossy_rec_pack_any(out_buf + *out_off, *out_off, u->sid, TSDB_LOSSY_TS_ALL, &u->cfg, LOSSY_REC_CREATE);
    *out_off += u_sz;
    if (emit_rule_e0 && u->sid < db->lossy.cap && db->lossy.h[u->sid].n > 0) {
        const lossy_entry *e0 = &db->lossy.h[u->sid].e[0];
        size_t e0_sz = lossy_rec_pack_any(out_buf + *out_off, *out_off, u->sid, e0->from_ts, &e0->cfg, 0);
        *out_off += e0_sz;
    }
}

/* Durably updates LOSSY so every series in `upd[0..nupd-1]` (sorted by ascending sid) has entry
 * (TSDB_LOSSY_TS_ALL, cfg) followed by its preserved existing entries [keep_from_idx .. old_n - 1],
 * while preserving all LOSSY_REC_RULE and LOSSY_REC_RULE_DROP records in exact causal S3 order.
 * Must be called under exclusive offline writer lock BEFORE rewriting any parts. */
static int lossy_requant_update_locked(eng *db, const requant_lossy_upd *upd, size_t nupd)
{
    if (nupd == 0)
        return 0;
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }
    pthread_mutex_lock(&db->lossy_lock);
    int rc = lossy_ensure_file_locked(db, false);
    if (rc != 0) {
        pthread_mutex_unlock(&db->lossy_lock);
        return rc;
    }
    bool need_rewrite = db->lossy.nrules > 0;
    for (size_t i = 0; i < nupd && !need_rewrite; i++) {
        if (upd[i].replace_existing)
            need_rewrite = true;
    }
    if (!need_rewrite) {
        /* Fast path: no rules exist and every update is a fresh lossless series (h->n == 0). */
        for (size_t i = 0; i < nupd && rc == 0; i++)
            rc = lossy_persist_and_push_locked(db, upd[i].sid, TSDB_LOSSY_TS_ALL, &upd[i].cfg, 0, 0);
        pthread_mutex_unlock(&db->lossy_lock);
        return rc;
    }

    /* General path: atomically rewrite LOSSY via LOSSY.tmp -> fdatasync -> renameat -> dir fsync,
     * preserving all LOSSY_REC_RULE and LOSSY_REC_RULE_DROP records and inserting each updated
     * series' LOSSY_REC_CREATE (TSDB_LOSSY_TS_ALL, cfg) at its exact causal creation point (after
     * every rule with first_id <= sid and before any rule with first_id > sid or kept series record). */
    uint32_t nseries = eng_series_count(db);
    uint8_t *replaced = calloc(nseries ? nseries : 1, 1);
    int64_t *keep_ft = malloc((nseries ? nseries : 1) * sizeof *keep_ft);
    uint8_t *emit_rule_e0 = calloc(nupd, 1);
    uint64_t *new_rule_next = db->lossy.nrules ? calloc(db->lossy.nrules, sizeof *new_rule_next) : NULL;
    uint64_t *new_rule_drop = db->lossy.nrules ? calloc(db->lossy.nrules, sizeof *new_rule_drop) : NULL;
    if (!replaced || !keep_ft || !emit_rule_e0 || (db->lossy.nrules && (!new_rule_next || !new_rule_drop))) {
        free(replaced);
        free(keep_ft);
        free(emit_rule_e0);
        free(new_rule_next);
        free(new_rule_drop);
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_NOMEM;
    }
    for (uint32_t s = 0; s < nseries; s++)
        keep_ft[s] = INT64_MAX;

    pthread_rwlock_rdlock(&db->lossy_rw);
    for (size_t i = 0; i < nupd; i++) {
        uint32_t sid = upd[i].sid;
        if (sid < nseries) {
            replaced[sid] = 1;
            if (sid < db->lossy.cap && upd[i].keep_from_idx < db->lossy.h[sid].n)
                keep_ft[sid] = db->lossy.h[sid].e[upd[i].keep_from_idx].from_ts;
            if (upd[i].keep_from_idx == 0 && sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
                /* Tentative: mark e[0] as future-rule-derived unless an EXISTING rule (> sid) or an
                 * explicit series record in LOSSY owns e[0].from_ts. */
                int64_t e0_ft = db->lossy.h[sid].e[0].from_ts;
                int st = series_type(&db->series, sid);
                const char *sn = series_name(&db->series, sid);
                size_t slen = sn ? strlen(sn) : 0;
                bool from_existing_rule = false;
                for (size_t ri = 0; ri < db->lossy.nrules; ri++) {
                    const lossy_rule_entry *r = &db->lossy.rules[ri];
                    if ((r->flags & TSDB_LOSSY_RULE_EXISTING) && r->first_id > sid && r->from_ts == e0_ft &&
                        quant_cfg_valid(st, &r->cfg) && sn && rule_matches_name(r, sn, slen)) {
                        from_existing_rule = true;
                        break;
                    }
                }
                if (!from_existing_rule)
                    emit_rule_e0[i] = 1;
            }
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);

    uint64_t old_sz = db->lossy.size;
    if ((old_sz & 7u) != 0) {
        free(replaced);
        free(keep_ft);
        free(emit_rule_e0);
        free(new_rule_next);
        free(new_rule_drop);
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_CORRUPT;
    }

    /* Pre-scan old LOSSY to clear emit_rule_e0[i] when an explicit series record owns e[0].from_ts. */
    bool need_prescan = false;
    for (size_t i = 0; i < nupd; i++)
        if (emit_rule_e0[i]) {
            need_prescan = true;
            break;
        }
    if (need_prescan) {
        uint8_t prec[LOSSY_REC_SIZE];
        uint64_t poff = 0;
        while (poff + LOSSY_REC_SIZE <= old_sz && rc == 0) {
            if (pread(db->lossy.fd, prec, LOSSY_REC_SIZE, (off_t)poff) != LOSSY_REC_SIZE) {
                rc = TSDB_ERR_IO;
                break;
            }
            uint16_t raw_fl;
            memcpy(&raw_fl, prec + 18, 2);
            if ((raw_fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) == (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) {
                uint64_t rid;
                uint32_t fid, sk, rfl;
                tsdb_summary_policy pol;
                size_t pl, total;
                rc = lossy_sum_rule_rec_unpack_fd(db->lossy.fd, poff, old_sz, &rid, &fid, &sk, &rfl, &pol, NULL, &pl,
                                                  &total);
                if (rc != 0)
                    break;
                poff += total;
            } else if (raw_fl == (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY)) {
                uint64_t rid;
                uint32_t eid;
                if (!lossy_sum_rule_drop_unpack(prec, poff, &rid, &eid)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                poff += LOSSY_REC_SIZE;
            } else if (raw_fl == LOSSY_REC_SUMMARY) {
                uint8_t srec[LOSSY_SUMMARY_REC_SIZE];
                if (poff + LOSSY_SUMMARY_REC_SIZE > old_sz) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                if (pread(db->lossy.fd, srec, LOSSY_SUMMARY_REC_SIZE, (off_t)poff) != LOSSY_SUMMARY_REC_SIZE) {
                    rc = TSDB_ERR_IO;
                    break;
                }
                uint32_t rsid;
                tsdb_summary_policy pol;
                if (!lossy_summary_rec_unpack(srec, poff, &rsid, &pol)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                poff += LOSSY_SUMMARY_REC_SIZE;
            } else if (raw_fl & LOSSY_REC_RULE) {
                uint64_t rid;
                uint32_t fid, sk, rfl;
                int64_t ft;
                quant_cfg rcfg;
                size_t pl, total;
                rc = lossy_rule_rec_unpack_fd(db->lossy.fd, poff, old_sz, &rid, &fid, &sk, &rfl, &ft, &rcfg, NULL, &pl,
                                              &total);
                if (rc != 0)
                    break;
                poff += total;
            } else if (raw_fl == LOSSY_REC_RULE_DROP) {
                uint64_t rid;
                uint32_t eid;
                if (!lossy_rule_drop_unpack(prec, poff, &rid, &eid)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                poff += LOSSY_REC_SIZE;
            } else {
                uint32_t rsid;
                int64_t rft;
                quant_cfg rcfg;
                uint16_t rfl;
                size_t rsz = LOSSY_REC_SIZE;
                int uio = 0;
                if (!lossy_unpack_series_fd(db->lossy.fd, poff, old_sz, prec, &rsid, &rft, &rcfg, &rfl, &rsz, &uio)) {
                    rc = uio ? uio : TSDB_ERR_CORRUPT;
                    break;
                }
                if (rsid < nseries && replaced[rsid] && rft == keep_ft[rsid]) {
                    /* Binary search upd[] for rsid (upd is strictly ascending by sid). */
                    size_t lo = 0, hi = nupd;
                    while (lo < hi) {
                        size_t mid = lo + (hi - lo) / 2;
                        if (upd[mid].sid < rsid)
                            lo = mid + 1;
                        else
                            hi = mid;
                    }
                    if (lo < nupd && upd[lo].sid == rsid)
                        emit_rule_e0[lo] = 0;
                }
                poff += rsz;
            }
        }
        if (rc == 0 && poff != old_sz)
            rc = TSDB_ERR_CORRUPT;
    }

    size_t max_out = (size_t)old_sz + nupd * (LOSSY_REC_SIZE + LOSSY_FILTER_REC_SIZE);
    uint8_t *out_buf = rc == 0 ? malloc(max_out ? max_out : 1) : NULL;
    if (rc == 0 && !out_buf)
        rc = TSDB_ERR_NOMEM;

    uint64_t out_off = 0;
    size_t ui = 0;
    if (rc == 0) {
        uint8_t rec[LOSSY_REC_SIZE];
        uint64_t off = 0;
        pthread_rwlock_rdlock(&db->lossy_rw);
        while (off + LOSSY_REC_SIZE <= old_sz && rc == 0) {
            if (pread(db->lossy.fd, rec, LOSSY_REC_SIZE, (off_t)off) != LOSSY_REC_SIZE) {
                rc = TSDB_ERR_IO;
                break;
            }
            uint16_t raw_fl;
            memcpy(&raw_fl, rec + 18, 2);
            if ((raw_fl & (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) == (LOSSY_REC_RULE | LOSSY_REC_SUMMARY)) {
                uint64_t rid;
                uint32_t fid, sk, rfl;
                tsdb_summary_policy pol;
                char pat[TSDB_LOSSY_RULE_PAT_MAX];
                size_t pl, total;
                rc = lossy_sum_rule_rec_unpack_fd(db->lossy.fd, off, old_sz, &rid, &fid, &sk, &rfl, &pol, pat, &pl,
                                                  &total);
                if (rc != 0)
                    break;
                while (ui < nupd && upd[ui].sid < fid) {
                    requant_emit_upd_prefix(db, &upd[ui], emit_rule_e0[ui] != 0, out_buf, &out_off);
                    ui++;
                }
                lossy_sum_rule_rec_pack(out_buf + out_off, out_off, rid, fid, sk, pat, pl, &pol, rfl);
                out_off += total;
                ssize_t sri = sum_rule_find_idx_locked(&db->lossy, rid);
                if (sri >= 0)
                    db->lossy.sum_rules[sri].next_off = out_off;
                off += total;
            } else if (raw_fl == (LOSSY_REC_RULE_DROP | LOSSY_REC_SUMMARY)) {
                uint64_t rid;
                uint32_t eid;
                if (!lossy_sum_rule_drop_unpack(rec, off, &rid, &eid)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                lossy_sum_rule_drop_pack(out_buf + out_off, out_off, rid, eid);
                out_off += LOSSY_REC_SIZE;
                ssize_t sri = sum_rule_find_idx_locked(&db->lossy, rid);
                if (sri >= 0)
                    db->lossy.sum_rules[sri].drop_off = out_off;
                off += LOSSY_REC_SIZE;
            } else if (raw_fl == LOSSY_REC_SUMMARY) {
                uint8_t srec[LOSSY_SUMMARY_REC_SIZE];
                if (off + LOSSY_SUMMARY_REC_SIZE > old_sz) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                if (pread(db->lossy.fd, srec, LOSSY_SUMMARY_REC_SIZE, (off_t)off) != LOSSY_SUMMARY_REC_SIZE) {
                    rc = TSDB_ERR_IO;
                    break;
                }
                uint32_t rsid;
                tsdb_summary_policy pol;
                if (!lossy_summary_rec_unpack(srec, off, &rsid, &pol)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                lossy_summary_rec_pack(out_buf + out_off, out_off, rsid, &pol);
                out_off += LOSSY_SUMMARY_REC_SIZE;
                if (rsid < db->lossy.sum_cap)
                    db->lossy.sum[rsid].next_off = out_off;
                off += LOSSY_SUMMARY_REC_SIZE;
            } else if (raw_fl & LOSSY_REC_RULE) {
                uint64_t rid;
                uint32_t fid, sk, rfl;
                int64_t ft;
                quant_cfg rcfg;
                char pat[TSDB_LOSSY_RULE_PAT_MAX];
                size_t pl, total;
                rc = lossy_rule_rec_unpack_fd(db->lossy.fd, off, old_sz, &rid, &fid, &sk, &rfl, &ft, &rcfg, pat, &pl,
                                              &total);
                if (rc != 0)
                    break;
                while (ui < nupd && upd[ui].sid < fid) {
                    requant_emit_upd_prefix(db, &upd[ui], emit_rule_e0[ui] != 0, out_buf, &out_off);
                    ui++;
                }
                lossy_rule_rec_pack(out_buf + out_off, out_off, rid, fid, sk, pat, pl, ft, &rcfg, rfl);
                out_off += total;
                ssize_t ridx = rule_find_idx_locked(&db->lossy, rid);
                if (ridx >= 0 && new_rule_next)
                    new_rule_next[ridx] = out_off;
                off += total;
            } else if (raw_fl == LOSSY_REC_RULE_DROP) {
                uint64_t rid;
                uint32_t eid;
                if (!lossy_rule_drop_unpack(rec, off, &rid, &eid)) {
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
                lossy_rule_drop_pack(out_buf + out_off, out_off, rid, eid);
                out_off += LOSSY_REC_SIZE;
                ssize_t ridx = rule_find_idx_locked(&db->lossy, rid);
                if (ridx >= 0 && new_rule_drop)
                    new_rule_drop[ridx] = out_off;
                off += LOSSY_REC_SIZE;
            } else {
                uint32_t rsid;
                int64_t rft;
                quant_cfg rcfg;
                uint16_t rfl;
                size_t rsz = LOSSY_REC_SIZE;
                int uio = 0;
                if (!lossy_unpack_series_fd(db->lossy.fd, off, old_sz, rec, &rsid, &rft, &rcfg, &rfl, &rsz, &uio)) {
                    rc = uio ? uio : TSDB_ERR_CORRUPT;
                    break;
                }
                if (rsid < nseries && replaced[rsid]) {
                    if (rft < keep_ft[rsid]) {
                        off += rsz;
                        continue;
                    }
                    while (ui < nupd && upd[ui].sid <= rsid) {
                        requant_emit_upd_prefix(db, &upd[ui], emit_rule_e0[ui] != 0, out_buf, &out_off);
                        ui++;
                    }
                    out_off += lossy_rec_pack_any(out_buf + out_off, out_off, rsid, rft, &rcfg, 0);
                } else {
                    out_off += lossy_rec_pack_any(out_buf + out_off, out_off, rsid, rft, &rcfg, rfl);
                }
                off += rsz;
            }
        }
        if (rc == 0) {
            if (off != old_sz) {
                rc = TSDB_ERR_CORRUPT;
            } else {
                while (ui < nupd) {
                    requant_emit_upd_prefix(db, &upd[ui], emit_rule_e0[ui] != 0, out_buf, &out_off);
                    ui++;
                }
            }
        }
        pthread_rwlock_unlock(&db->lossy_rw);
    }
    free(replaced);
    free(keep_ft);
    free(emit_rule_e0);
    if (rc == 0) {
        int tfd = openat(db->dirfd, "LOSSY.tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (tfd < 0) {
            rc = TSDB_ERR_IO;
        } else {
            size_t written = 0;
            while (written < (size_t)out_off) {
                ssize_t w = write(tfd, out_buf + written, (size_t)out_off - written);
                if (w < 0) {
                    if (errno == EINTR)
                        continue;
                    rc = TSDB_ERR_IO;
                    break;
                }
                written += (size_t)w;
            }
            if (rc == 0 && db->opt.fsync && tsdb_fdatasync(tfd) != 0)
                rc = TSDB_ERR_IO;
            if (close(tfd) != 0 && rc == 0)
                rc = TSDB_ERR_IO;
        }
    }
    free(out_buf);
    if (rc == 0) {
        pthread_rwlock_wrlock(&db->lossy_rw);
        for (size_t i = 0; i < nupd && rc == 0; i++) {
            uint32_t sid = upd[i].sid;
            uint32_t nkeep =
                (sid < db->lossy.cap && upd[i].keep_from_idx < db->lossy.h[sid].n)
                    ? (db->lossy.h[sid].n - upd[i].keep_from_idx)
                    : 0;
            rc = hist_reserve_n_locked(&db->lossy, sid, 1 + nkeep);
        }
        pthread_rwlock_unlock(&db->lossy_rw);
    }
    if (rc == 0) {
        if (renameat(db->dirfd, "LOSSY.tmp", db->dirfd, LOSSY_FILE) != 0) {
            unlinkat(db->dirfd, "LOSSY.tmp", 0);
            rc = TSDB_ERR_IO;
        } else if (db->opt.fsync && eng_sync_dir(db, "rename LOSSY") != 0) {
            db->lossy.broken = true;
            rc = TSDB_ERR_IO;
        }
    } else {
        unlinkat(db->dirfd, "LOSSY.tmp", 0);
    }
    if (rc == 0) {
        int nfd = openat(db->dirfd, LOSSY_FILE, O_RDWR | O_CLOEXEC);
        if (nfd < 0) {
            db->lossy.broken = true;
            rc = TSDB_ERR_IO;
        } else if (atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL && shlock_ofd_lock_fd(nfd) != 0) {
            close(nfd);
            db->lossy.broken = true;
            rc = TSDB_ERR_IO;
        } else {
            if (db->lossy.fd >= 0)
                close(db->lossy.fd);
            db->lossy.fd = nfd;
            db->lossy.size = out_off;
            db->lossy.nonfiner_size = out_off;
            pthread_rwlock_wrlock(&db->lossy_rw);
            for (size_t ri = 0; ri < db->lossy.nrules; ri++) {
                if (new_rule_next && new_rule_next[ri])
                    db->lossy.rules[ri].next_off = new_rule_next[ri];
                if (new_rule_drop && new_rule_drop[ri])
                    db->lossy.rules[ri].drop_off = new_rule_drop[ri];
            }
            for (size_t i = 0; i < nupd && rc == 0; i++) {
                uint32_t sid = upd[i].sid;
                uint32_t old_n = sid < db->lossy.cap ? db->lossy.h[sid].n : 0;
                uint32_t nkeep = upd[i].keep_from_idx < old_n ? (old_n - upd[i].keep_from_idx) : 0;
                lossy_entry *keep = NULL;
                if (nkeep > 0) {
                    keep = malloc(nkeep * sizeof *keep);
                    if (!keep) {
                        db->lossy.broken = true;
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    memcpy(keep, db->lossy.h[sid].e + upd[i].keep_from_idx, nkeep * sizeof *keep);
                }
                int prc = hist_push_seq(&db->lossy, sid, TSDB_LOSSY_TS_ALL, &upd[i].cfg, true, 0);
                for (uint32_t j = 0; prc == 0 && j < nkeep; j++)
                    prc = hist_push_seq(&db->lossy, sid, keep[j].from_ts, &keep[j].cfg, false, keep[j].finer_seq);
                free(keep);
                if (prc != 0) {
                    db->lossy.broken = true;
                    rc = prc;
                    break;
                }
                db->lossy.h[sid].has_explicit = true;
                db->lossy.h[sid].next_off = out_off;
            }
            pthread_rwlock_unlock(&db->lossy_rw);
        }
    }
    free(new_rule_next);
    free(new_rule_drop);
    pthread_mutex_unlock(&db->lossy_lock);
    return rc;
}

static void requant_track_minmax(int stype, const void *vbuf, size_t n, bool *has_val, double *vmin, double *vmax)
{
    if (stype == TSDB_FLOAT32) {
        const float *fv = vbuf;
        for (size_t i = 0; i < n; i++) {
            float f = fv[i];
            if (!isfinite(f))
                continue;
            double d = (double)f;
            if (!*has_val) {
                *vmin = *vmax = d;
                *has_val = true;
            } else {
                if (d < *vmin)
                    *vmin = d;
                if (d > *vmax)
                    *vmax = d;
            }
        }
    } else {
        const double *dv = vbuf;
        for (size_t i = 0; i < n; i++) {
            double d = dv[i];
            if (!isfinite(d))
                continue;
            if (!*has_val) {
                *vmin = *vmax = d;
                *has_val = true;
            } else {
                if (d < *vmin)
                    *vmin = d;
                if (d > *vmax)
                    *vmax = d;
            }
        }
    }
}

/* Scans all eligible non-EC parts (snapshotted under db->lock with part_ref) for one target series'
 * lossless prefix (ts < before_ts) to compute exact value range, granule byte estimate before/after,
 * and D19 >10% range guard check. */
static int requant_scan_series(eng *db, uint32_t sid, int stype, const quant_cfg *cfg, int64_t before_ts,
                               part *const *parts, size_t nparts, codec_ctx *cc, int64_t *ts_buf, uint8_t *v_buf,
                               uint8_t *q_buf, uint8_t *enc_buf, tsdb_requant_series_report *rep)
{
    bool has_val = false;
    bool changed_any = false;
    double vmin = 0.0, vmax = 0.0;
    size_t wd = type_width(stype);
    int rc = 0;

    for (size_t a = 0, b; a < nparts && rc == 0; a = b) {
        int64_t pk = parts[a]->partition;
        bool skip_part = false;
        for (b = a; b < nparts && parts[b]->partition == pk; b++) {
            part *p = parts[b];
            if (part_is_ec(p) || p->settling || atomic_load(&p->damaged))
                skip_part = true;
        }
        if (skip_part)
            continue;
        for (size_t pi = a; pi < b && rc == 0; pi++) {
            part *p = parts[pi];
            uint32_t lo, hi;
            gix_run(&p->ix, sid, &lo, &hi);
            for (uint32_t gi = lo; gi < hi && rc == 0; gi++) {
                granule g;
                if ((rc = gx_load_g(p, "requantize", gi, GW_LOC, &g)) != 0)
                    break;
                if (g.count == 0 || granule_is_summary(&g))
                    continue;
                if ((rc = granule_read(cc, p, &g, stype, ts_buf, v_buf, db->granule_rows, true)) != 0)
                    break;
                size_t qlen = before_ts == INT64_MAX ? g.count : lower_bound_i64(ts_buf, g.count, before_ts);
                if (qlen == 0)
                    continue;
                requant_track_minmax(stype, v_buf, qlen, &has_val, &vmin, &vmax);
                quant_vals(stype, v_buf, q_buf, qlen, cfg);
                if (memcmp(v_buf, q_buf, qlen * wd) != 0)
                    changed_any = true;
                if (qlen < g.count)
                    memcpy(q_buf + qlen * wd, v_buf + qlen * wd, (g.count - qlen) * wd);
                cc->effort = CODEC_MERGE;
                cc->lossy_hint_e = cfg->mode == QUANT_BOUND ? cfg->band : 0.0;
                size_t est_vl = block_encode_vals(cc, db->opt.zstd_level, db->opt.value_codec, stype, q_buf, g.count,
                                                  enc_buf);
                cc->lossy_hint_e = 0.0;
                if (!est_vl) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                rep->rows += qlen;
                rep->bytes_before += (uint64_t)g.ts_len + (uint64_t)g.val_len;
                rep->bytes_after += (uint64_t)g.ts_len + (uint64_t)est_vl;
            }
        }
    }

    if (rc != 0)
        return rc;
    rep->val_min = has_val ? vmin : 0.0;
    rep->val_max = has_val ? vmax : 0.0;
    if (cfg->mode == QUANT_MANTISSA) {
        rep->max_rel_error = quant_rel_error(cfg);
        rep->step_or_bound = 0.0;
    } else if (cfg->mode == QUANT_BOUND) {
        rep->max_abs_error = cfg->band;
        rep->step_or_bound = cfg->band;
    } else {
        rep->max_abs_error = quant_abs_error(stype, cfg);
        rep->step_or_bound = quant_step_of(stype, cfg);
    }
    if (has_val && rep->step_or_bound > 0.0) {
        double range = vmax - vmin;
        if (isfinite(range) && range > 0.0) {
            rep->range_pct = (rep->step_or_bound / range) * 100.0;
            if (rep->step_or_bound > 0.10 * range)
                rep->guard_exceeded = 1;
        } else if (range == 0.0 && changed_any) {
            rep->range_pct = 100.0;
            rep->guard_exceeded = 1;
        }
    }
    return 0;
}

void lossy_requant_plan_free(requant_plan *plan)
{
    if (!plan)
        return;
    free(plan->active);
    free(plan->before_ts);
    free(plan->cfg);
    free(plan->upds);
    memset(plan, 0, sizeof *plan);
}

int lossy_requant_plan_build(eng *db, uint32_t single_sid, bool all, const tsdb_lossy *spec, uint32_t flags,
                             tsdb_requant_cb cb, void *ctx, requant_plan *out_plan)
{
    memset(out_plan, 0, sizeof *out_plan);
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if (db->replica_req || db->cluster_req) {
        fprintf(stderr, "tsdb: %s: offline requantize is not allowed on a replicated cluster volume\n", db->dir);
        return TSDB_ERR_INVALID;
    }
    bool dry_run = (flags & TSDB_REQUANT_DRY_RUN) != 0;
    uint32_t nseries = eng_series_count(db);
    if (!all && single_sid >= nseries)
        return TSDB_ERR_NOTFOUND;
    if (spec && (spec->mode <= TSDB_LOSSY_NONE || spec->mode > TSDB_LOSSY_BOUND))
        return TSDB_ERR_INVALID;

    out_plan->cap = nseries;
    out_plan->active = calloc(nseries ? nseries : 1, 1);
    out_plan->before_ts = calloc(nseries ? nseries : 1, sizeof *out_plan->before_ts);
    out_plan->cfg = calloc(nseries ? nseries : 1, sizeof *out_plan->cfg);
    if (!out_plan->active || !out_plan->before_ts || !out_plan->cfg) {
        lossy_requant_plan_free(out_plan);
        return TSDB_ERR_NOMEM;
    }

    /* Snapshot db->parts under db->lock with part_ref so concurrent tier settle workers cannot free a part mid-scan. */
    pthread_mutex_lock(&db->lock);
    size_t nparts = db->nparts;
    part **parts = nparts ? malloc(nparts * sizeof *parts) : NULL;
    if (nparts && !parts) {
        pthread_mutex_unlock(&db->lock);
        lossy_requant_plan_free(out_plan);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < nparts; i++) {
        parts[i] = db->parts[i];
        part_ref(parts[i]);
        if (part_is_ec(parts[i]) || parts[i]->settling)
            out_plan->stats.ec_parts_skipped++;
    }
    pthread_mutex_unlock(&db->lock);

    size_t cap_upds = 0;
    codec_ctx *cc = cc_get(db);
    int64_t *ts_buf = malloc(db->granule_rows * sizeof *ts_buf);
    uint8_t *v_buf = malloc(db->granule_rows * sizeof(uint64_t));
    uint8_t *q_buf = malloc(db->granule_rows * sizeof(uint64_t));
    uint8_t *enc_buf = malloc(block_bound(db->granule_rows) + 64);
    int rc = 0;

    if (!cc || !ts_buf || !v_buf || !q_buf || !enc_buf) {
        rc = TSDB_ERR_NOMEM;
        goto done;
    }

    uint32_t s_lo = all ? 0 : single_sid;
    uint32_t s_hi = all ? nseries : single_sid + 1;
    size_t n_targets = 0;

    for (uint32_t sid = s_lo; sid < s_hi && rc == 0; sid++) {
        int stype = series_type(&db->series, sid);
        const char *sname = series_name(&db->series, sid);
        if (stype != TSDB_FLOAT32 && stype != TSDB_FLOAT64) {
            if (!all) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            out_plan->stats.series_skipped++;
            continue;
        }
        quant_cfg spec_cfg = {0};
        if (spec && !lossy_from_api(stype, spec, &spec_cfg)) {
            if (!all) {
                rc = TSDB_ERR_INVALID;
                break;
            }
            out_plan->stats.series_skipped++;
            continue;
        }

        quant_cfg cfg = {0};
        int64_t before_ts = INT64_MAX;
        bool need_upd = false;
        bool replace_existing = false;
        uint32_t keep_from_idx = 0;
        bool skip_series = false;

        pthread_rwlock_rdlock(&db->lossy_rw);
        const lossy_hist *h = (sid < db->lossy.cap && db->lossy.h[sid].n > 0) ? &db->lossy.h[sid] : NULL;
        if (!h) {
            if (!spec) {
                skip_series = true;
            } else {
                cfg = spec_cfg;
                before_ts = INT64_MAX;
                need_upd = true;
                replace_existing = false;
            }
        } else {
            /* Find the first non-NONE entry: rows before it are lossless; rows from it onward are already lossy
             * and must NEVER be re-quantized (avoids double rounding and BOUND PLA drift). */
            uint32_t first_lossy = h->n;
            for (uint32_t i = 0; i < h->n; i++) {
                if (h->e[i].cfg.mode != QUANT_NONE) {
                    first_lossy = i;
                    break;
                }
            }
            if (first_lossy == h->n) {
                /* All history entries are QUANT_NONE (lossless). */
                if (!spec) {
                    skip_series = true;
                } else {
                    cfg = spec_cfg;
                    before_ts = INT64_MAX;
                    need_upd = true;
                    replace_existing = true;
                    keep_from_idx = h->n;
                }
            } else if (spec) {
                /* With explicit --spec: refuse ANY conflicting non-NONE history entry even under --force,
                 * so we never double-round or make LOSSY understate prior error. */
                bool conflict = false;
                for (uint32_t i = first_lossy; i < h->n; i++) {
                    if (h->e[i].cfg.mode != QUANT_NONE && !quant_cfg_equal(&h->e[i].cfg, &spec_cfg)) {
                        conflict = true;
                        break;
                    }
                }
                if (conflict) {
                    pthread_rwlock_unlock(&db->lossy_rw);
                    fprintf(stderr,
                            "tsdb: %s: series %s already has a different lossy history; refusing conflicting --spec "
                            "to avoid double rounding or understating stored error\n",
                            db->dir, sname ? sname : "?");
                    rc = TSDB_ERR_INVALID;
                    break;
                }
                if (first_lossy == 0 && h->e[0].from_ts == TSDB_LOSSY_TS_ALL) {
                    /* Every timestamp already covered by the exact same lossy config: idempotent no-op. */
                    skip_series = true;
                } else {
                    cfg = spec_cfg;
                    before_ts = h->e[first_lossy].from_ts;
                    need_upd = true;
                    replace_existing = true;
                    keep_from_idx = first_lossy + 1;
                }
            } else {
                /* Default (no --spec): use the series' ACTIVE (last) lossy setting.
                 * Skip if the active setting is NONE (switched back to lossless) or already covers ALL. */
                const quant_cfg *active_cfg = &h->e[h->n - 1].cfg;
                if (active_cfg->mode == QUANT_NONE || quant_mode_is_filter(active_cfg->mode) ||
                    (first_lossy == 0 && h->e[0].from_ts == TSDB_LOSSY_TS_ALL)) {
                    skip_series = true;
                } else {
                    cfg = *active_cfg;
                    before_ts = h->e[first_lossy].from_ts;
                    need_upd = true;
                    replace_existing = true;
                    if (quant_cfg_equal(&h->e[first_lossy].cfg, active_cfg)) {
                        keep_from_idx = first_lossy + 1;
                    } else {
                        if ((size_t)(h->n - first_lossy) + 1u > TSDB_LOSSY_HISTORY_MAX) {
                            pthread_rwlock_unlock(&db->lossy_rw);
                            fprintf(stderr,
                                    "tsdb: %s: series %s lossy history is full; cannot prepend TSDB_LOSSY_TS_ALL entry\n",
                                    db->dir, sname ? sname : "?");
                            rc = TSDB_ERR_INVALID;
                            break;
                        }
                        keep_from_idx = first_lossy;
                    }
                }
            }
        }
        /* Across every branch that updates LOSSY: refuse if an EXISTING rule added after sid's creation
         * lies before keep_ft with a different config (on reopen, that rule would re-apply after CREATE(ALL, cfg)
         * and either fail monotonicity with CORRUPT or re-append NONE and understate stored error). */
        if (need_upd && db->lossy.nrules > 0) {
            int64_t keep_ft = (h && keep_from_idx < h->n) ? h->e[keep_from_idx].from_ts : INT64_MAX;
            size_t slen = sname ? strlen(sname) : 0;
            bool rule_conflict = false;
            for (size_t ri = 0; ri < db->lossy.nrules; ri++) {
                const lossy_rule_entry *r = &db->lossy.rules[ri];
                if ((r->flags & TSDB_LOSSY_RULE_EXISTING) && r->first_id > sid && r->from_ts < keep_ft &&
                    !quant_cfg_equal(&r->cfg, &cfg) && quant_cfg_valid(stype, &r->cfg) && sname &&
                    rule_matches_name(r, sname, slen)) {
                    rule_conflict = true;
                    break;
                }
            }
            if (rule_conflict) {
                pthread_rwlock_unlock(&db->lossy_rw);
                fprintf(stderr,
                        "tsdb: %s: series %s has an existing lossy rule before requantize cutoff; refusing to avoid "
                        "reopen history conflict\n",
                        db->dir, sname ? sname : "?");
                rc = TSDB_ERR_INVALID;
                break;
            }
        }
        pthread_rwlock_unlock(&db->lossy_rw);

        if (skip_series) {
            out_plan->stats.series_skipped++;
            if (cb) {
                tsdb_requant_series_report rep = {0};
                rep.name = sname;
                rep.type = (tsdb_type)stype;
                rep.skipped = 1;
                cb(ctx, &rep);
            }
            continue;
        }
        out_plan->stats.series_considered++;

        tsdb_requant_series_report rep = {0};
        rep.name = sname;
        rep.type = (tsdb_type)stype;
        rep.setting.mode = (tsdb_lossy_mode)cfg.mode;
        rep.setting.exp = cfg.exp;
        rep.setting.band = cfg.band;
        rep.setting.from_ts = TSDB_LOSSY_TS_ALL;
        rc = requant_scan_series(db, sid, stype, &cfg, before_ts, parts, nparts, cc, ts_buf, v_buf, q_buf, enc_buf,
                                 &rep);
        if (rc != 0)
            break;
        if (rep.guard_exceeded)
            out_plan->stats.series_guard_fail++;
        if (rep.rows == 0) {
            rep.skipped = !need_upd;
            if (cb)
                cb(ctx, &rep);
            if (!need_upd)
                continue;
        } else {
            if (cb)
                cb(ctx, &rep);
            out_plan->active[sid] = 1;
            out_plan->before_ts[sid] = before_ts;
            out_plan->cfg[sid] = cfg;
            n_targets++;
            if (dry_run) {
                out_plan->stats.series_rewritten++;
                out_plan->stats.rows_rewritten += rep.rows;
                out_plan->stats.bytes_before += rep.bytes_before;
                out_plan->stats.bytes_after += rep.bytes_after;
            }
        }
        if (need_upd) {
            if (out_plan->nupds == cap_upds) {
                size_t nc = cap_upds ? cap_upds * 2 : 16;
                requant_lossy_upd *nu = realloc(out_plan->upds, nc * sizeof *nu);
                if (!nu) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                out_plan->upds = nu;
                cap_upds = nc;
            }
            out_plan->upds[out_plan->nupds++] = (requant_lossy_upd){
                .sid = sid,
                .cfg = cfg,
                .keep_from_idx = keep_from_idx,
                .replace_existing = replace_existing,
            };
        }
    }

    if (rc == 0 && dry_run && n_targets > 0) {
        for (size_t a = 0, b; a < nparts; a = b) {
            int64_t pk = parts[a]->partition;
            bool skip_part = false, hit = false;
            for (b = a; b < nparts && parts[b]->partition == pk; b++) {
                part *p = parts[b];
                if (part_is_ec(p) || p->settling || atomic_load(&p->damaged))
                    skip_part = true;
                for (uint32_t r = 0; r < p->ix.nruns && !hit; r++) {
                    uint32_t rs = p->ix.rser[r];
                    if (rs < out_plan->cap && out_plan->active[rs])
                        hit = true;
                }
            }
            if (!skip_part && hit)
                out_plan->stats.parts_rewritten += (b - a);
        }
    }

done:
    if (cc)
        cc_put(db, cc);
    free(ts_buf);
    free(v_buf);
    free(q_buf);
    free(enc_buf);
    for (size_t i = 0; i < nparts; i++)
        part_unref(parts[i]);
    free(parts);
    if (rc != 0)
        lossy_requant_plan_free(out_plan);
    return rc;
}

int lossy_requant_plan_apply(eng *db, requant_plan *plan, tsdb_requant_stats *out)
{
    int rc = 0;
    size_t n_targets = 0;
    for (size_t s = 0; s < plan->cap; s++)
        if (plan->active[s])
            n_targets++;

    /* Step 1: Durably update LOSSY BEFORE rewriting any part so a crash always leaves LOSSY >= stored error. */
    if (plan->nupds > 0) {
        rc = lossy_requant_update_locked(db, plan->upds, plan->nupds);
        if (rc != 0)
            goto done;
    }

    /* Step 2: Rewrite each eligible non-EC partition atomically via merge_parts_requant + merge_commit_locked. */
    if (n_targets > 0) {
        uint64_t rw_series_hit = 0;
        uint8_t *seen_ser = calloc(plan->cap ? plan->cap : 1, 1);
        if (!seen_ser) {
            rc = TSDB_ERR_NOMEM;
            goto done;
        }
        size_t nkeys = 0, cap_keys = 0;
        int64_t *keys = NULL;
        pthread_mutex_lock(&db->lock);
        for (size_t a = 0, b; a < db->nparts; a = b) {
            int64_t pk = db->parts[a]->partition;
            bool skip_part = false, hit = false;
            for (b = a; b < db->nparts && db->parts[b]->partition == pk; b++) {
                part *p = db->parts[b];
                if (p->merging || part_is_ec(p) || p->settling || atomic_load(&p->damaged))
                    skip_part = true;
                for (uint32_t r = 0; r < p->ix.nruns; r++) {
                    uint32_t rs = p->ix.rser[r];
                    if (rs < plan->cap && plan->active[rs])
                        hit = true;
                }
            }
            if (!skip_part && hit) {
                for (size_t i = a; i < b; i++) {
                    part *p = db->parts[i];
                    for (uint32_t r = 0; r < p->ix.nruns; r++) {
                        uint32_t rs = p->ix.rser[r];
                        if (rs < plan->cap && plan->active[rs] && !seen_ser[rs]) {
                            seen_ser[rs] = 1;
                            rw_series_hit++;
                        }
                    }
                }
                if (nkeys == cap_keys) {
                    size_t nc = cap_keys ? cap_keys * 2 : 16;
                    int64_t *nk = realloc(keys, nc * sizeof *nk);
                    if (!nk) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    keys = nk;
                    cap_keys = nc;
                }
                keys[nkeys++] = pk;
            }
        }
        pthread_mutex_unlock(&db->lock);
        free(seen_ser);

        for (size_t ki = 0; ki < nkeys && rc == 0; ki++) {
            int64_t pk = keys[ki];
            pthread_mutex_lock(&db->lock);
            size_t k = 0;
            for (size_t i = 0; i < db->nparts; i++)
                if (db->parts[i]->partition == pk)
                    k++;
            if (k == 0) {
                pthread_mutex_unlock(&db->lock);
                continue;
            }
            part **src = malloc(k * sizeof *src);
            if (!src) {
                pthread_mutex_unlock(&db->lock);
                rc = TSDB_ERR_NOMEM;
                break;
            }
            size_t j = 0;
            uint64_t pbytes_before = 0;
            bool skip_now = false;
            for (size_t i = 0; i < db->nparts; i++) {
                if (db->parts[i]->partition == pk) {
                    part *p = db->parts[i];
                    if (p->merging || part_is_ec(p) || p->settling || atomic_load(&p->damaged))
                        skip_now = true;
                }
            }
            if (skip_now) {
                pthread_mutex_unlock(&db->lock);
                free(src);
                continue;
            }
            for (size_t i = 0; i < db->nparts; i++) {
                if (db->parts[i]->partition == pk) {
                    part *p = db->parts[i];
                    p->merging = true;
                    p->merge_len_gen = atomic_load(&db->ret_len_gen);
                    part_ref(p);
                    src[j++] = p;
                    pbytes_before += (uint64_t)p->map_len;
                }
            }
            pthread_mutex_unlock(&db->lock);

            part *out_p = NULL;
            rc = merge_parts_requant(db, src, k, plan, &out_p);
            uint64_t pbytes_after = out_p ? (uint64_t)out_p->map_len : 0;
            uint64_t prows = out_p ? out_p->rows : 0;
            pthread_mutex_lock(&db->lock);
            bool listed = merge_commit_locked(db, src, k, out_p, rc);
            pthread_mutex_unlock(&db->lock);
            for (size_t i = 0; i < k; i++)
                part_unref(src[i]);
            free(src);

            if (listed) {
                if (db->opt.fsync)
                    rc = eng_sync_dir(db, "fsync directory after requantize swap");
                if (rc == 0)
                    rc = manifest_publish(db);
                plan->stats.parts_rewritten += k;
                plan->stats.rows_rewritten += prows;
                plan->stats.bytes_before += pbytes_before;
                plan->stats.bytes_after += pbytes_after;
            } else if (rc == 0) {
                int erc = eng_check(db);
                rc = erc ? erc : TSDB_ERR_STOPPED;
            }
        }
        free(keys);
        plan->stats.series_rewritten = rw_series_hit;
    } else if (plan->nupds > 0) {
        rc = manifest_publish(db);
    }

done:
    if (out)
        *out = plan->stats;
    return rc;
}

int lossy_requantize_eng(eng *db, uint32_t single_sid, bool all, const tsdb_lossy *spec, uint32_t flags,
                         tsdb_requant_cb cb, void *ctx, tsdb_requant_stats *out)
{
    requant_plan plan;
    int rc = lossy_requant_plan_build(db, single_sid, all, spec, flags, cb, ctx, &plan);
    if (rc != 0) {
        if (out)
            memset(out, 0, sizeof *out);
        return rc;
    }
    bool force = (flags & TSDB_REQUANT_FORCE) != 0;
    bool dry_run = (flags & TSDB_REQUANT_DRY_RUN) != 0;
    if (plan.stats.series_guard_fail > 0 && !force) {
        if (out)
            *out = plan.stats;
        lossy_requant_plan_free(&plan);
        return TSDB_ERR_INVALID;
    }
    if (dry_run) {
        if (out)
            *out = plan.stats;
        lossy_requant_plan_free(&plan);
        return 0;
    }
    rc = lossy_requant_plan_apply(db, &plan, out);
    lossy_requant_plan_free(&plan);
    return rc;
}

/* ---- Age-based summary policy & rule API (Phase D D2) ---- */

static int lossy_emit_summary_marker_locked(eng *db, uint32_t sid, const tsdb_summary_policy *pol, uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = sid,
        .record_off = off,
        .summarize_after_ms = pol->summarize_after_ms,
        .interval_ms = pol->interval_ms,
    };
    return jr_markers(db, &m, 1, "a LOSSY summary marker was appended but its commit point did not come");
}

static int lossy_emit_sum_rule_marker_locked(eng *db, uint64_t rule_id, uint32_t first_id, uint32_t sel_kind,
                                             const char *pat, size_t pat_len, const tsdb_summary_policy *pol,
                                             uint32_t rule_flags, uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_RULE | MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = first_id,
        .rule_id = rule_id,
        .sel_kind = (uint16_t)sel_kind,
        .rule_flags = (uint16_t)rule_flags,
        .name = pat_len ? pat : NULL,
        .name_len = (uint32_t)pat_len,
        .record_off = off,
        .summarize_after_ms = pol->summarize_after_ms,
        .interval_ms = pol->interval_ms,
    };
    return jr_markers(db, &m, 1, "a LOSSY summary rule marker was appended but its commit point did not come");
}

static int lossy_emit_sum_rule_drop_marker_locked(eng *db, uint64_t rule_id, uint32_t end_id, uint64_t off)
{
    if (db->leader_open && !db->rp && !eng_jr(db))
        return TSDB_ERR_UNAVAILABLE;
    if (!eng_jr(db) || db->rp)
        return 0;
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.flags = MK_LOSSY_RULE_DROP | MK_LOSSY_SUMMARY;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = end_id,
        .rule_id = rule_id,
        .record_off = off,
    };
    return jr_markers(db, &m, 1, "a LOSSY summary rule-drop marker was appended but its commit point did not come");
}

static int series_set_summary_impl(eng *db, uint32_t sid, const tsdb_summary_policy *pol, bool is_replica,
                                   uint64_t rep_off)
{
    if (!pol)
        return TSDB_ERR_INVALID;
    if (!is_replica) {
        if (db->opt.read_only || db->rp)
            return TSDB_ERR_READONLY;
        if (db->leader_open && !db->rp && !eng_jr(db))
            return TSDB_ERR_UNAVAILABLE;
    }
    int rc = eng_check(db);
    if (rc != 0)
        return rc;
    int stype = eng_series_type(db, sid);
    if (stype < 0)
        return TSDB_ERR_NOTFOUND;
    bool is_lock_rec = is_replica && pol->summarize_after_ms == 0 && pol->interval_ms > 0;
    if (is_lock_rec) {
        tsdb_summary_policy probe = {.summarize_after_ms = lossy_summary_min_horizon_ms(),
                                     .interval_ms = pol->interval_ms};
        if (probe.summarize_after_ms < pol->interval_ms)
            probe.summarize_after_ms = pol->interval_ms;
        if (!lossy_summary_pol_valid(stype, &probe, db->partition_ms))
            return TSDB_ERR_INVALID;
    } else if (!lossy_summary_pol_valid(stype, pol, db->partition_ms)) {
        return TSDB_ERR_INVALID;
    }

    bool pinned = false;
    pthread_mutex_lock(&db->lossy_lock);
    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    if (is_replica && rep_off < db->lossy.size) {
        uint8_t have[LOSSY_SUMMARY_REC_SIZE], want[LOSSY_SUMMARY_REC_SIZE];
        lossy_summary_rec_pack(want, rep_off, sid, pol);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, LOSSY_SUMMARY_REC_SIZE, (off_t)rep_off) : -1;
        rc = (r == LOSSY_SUMMARY_REC_SIZE && memcmp(have, want, LOSSY_SUMMARY_REC_SIZE) == 0) ? 0 : TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off != db->lossy.size) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }

    pthread_rwlock_rdlock(&db->lossy_rw);
    int64_t old_iv = 0;
    if (sid < db->lossy.sum_cap)
        old_iv = db->lossy.sum[sid].locked_interval_ms ? db->lossy.sum[sid].locked_interval_ms
                                                       : db->lossy.sum[sid].interval_ms;
    pthread_rwlock_unlock(&db->lossy_rw);
    if (old_iv > 0 && pol->interval_ms > 0 && old_iv != pol->interval_ms) {
        rc = is_replica ? TSDB_ERR_CORRUPT : TSDB_ERR_INVALID;
        goto out_unlock;
    }

    rc = lossy_ensure_file_locked(db, false);
    if (rc != 0)
        goto out_unlock;
    uint64_t off = db->lossy.size;
    if (!is_replica && eng_jr(db)) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_summary_marker_locked(db, sid, pol, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            pinned = false;
            goto out_unlock;
        }
    }

    uint8_t rec[LOSSY_SUMMARY_REC_SIZE];
    lossy_summary_rec_pack(rec, off, sid, pol);
    ssize_t wr = pwrite(db->lossy.fd, rec, LOSSY_SUMMARY_REC_SIZE, (off_t)off);
    if (wr != LOSSY_SUMMARY_REC_SIZE || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append summary record to LOSSY",
                 wr >= 0 && wr != LOSSY_SUMMARY_REC_SIZE ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + LOSSY_SUMMARY_REC_SIZE;
    db->lossy.nonfiner_size = db->lossy.size;

    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = sum_reserve_locked(&db->lossy, sid);
    if (rc == 0) {
        db->lossy.sum[sid].summarize_after_ms = pol->summarize_after_ms;
        db->lossy.sum[sid].interval_ms = pol->summarize_after_ms > 0 ? pol->interval_ms : 0;
        if (pol->interval_ms > 0)
            db->lossy.sum[sid].locked_interval_ms = pol->interval_ms;
        db->lossy.sum[sid].has_explicit = true;
        db->lossy.sum[sid].next_off = off + LOSSY_SUMMARY_REC_SIZE;
        if (pol->summarize_after_ms > 0 || pol->interval_ms > 0)
            atomic_store_explicit(&db->has_summary, true, memory_order_release);
        atomic_fetch_add_explicit(&db->sum_gen, 1, memory_order_release);
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0) {
        db->lossy.broken = true;
        eng_fail(db, "commit summary policy in memory", ENOMEM);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    if (pinned)
        lossy_pin_end(db, 0);
out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    if (rc == 0 && pol->summarize_after_ms > 0) {
        pthread_mutex_lock(&db->lock);
        db->last_sum_ms = 0;
        pthread_cond_signal(&db->merge_cv);
        pthread_mutex_unlock(&db->lock);
    }
    return rc;
}

int eng_series_set_summary(eng *db, uint32_t sid, const tsdb_summary_policy *pol)
{
    const bool worked = eng_check(db) == 0;
    return leader_outcome(db, worked, series_set_summary_impl(db, sid, pol, false, 0));
}

static int series_summary_lock_impl(eng *db, uint32_t sid, int64_t locked_iv)
{
    int stype = eng_series_type(db, sid);
    if (stype < 0)
        return TSDB_ERR_NOTFOUND;
    tsdb_summary_policy probe = {.summarize_after_ms = lossy_summary_min_horizon_ms(), .interval_ms = locked_iv};
    if (probe.summarize_after_ms < locked_iv)
        probe.summarize_after_ms = locked_iv;
    if (!lossy_summary_pol_valid(stype, &probe, db->partition_ms))
        return TSDB_ERR_INVALID;
    /* Write a single atomic disabled-but-locked LOSSY_REC_SUMMARY record {after=0, iv=locked_iv}
     * so there is never an enable-then-disable window that could summarize imported raw rows. */
    tsdb_summary_policy lock_rec = {.summarize_after_ms = 0, .interval_ms = locked_iv};
    bool pinned = false;
    int rc = 0;
    pthread_mutex_lock(&db->lossy_lock);
    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    pthread_rwlock_rdlock(&db->lossy_rw);
    int64_t cur_locked = (sid < db->lossy.sum_cap) ? db->lossy.sum[sid].locked_interval_ms : 0;
    int64_t cur_iv = (sid < db->lossy.sum_cap) ? db->lossy.sum[sid].interval_ms : 0;
    pthread_rwlock_unlock(&db->lossy_rw);
    if (cur_locked == locked_iv || cur_iv == locked_iv)
        goto out_unlock;
    if (cur_locked != 0) {
        rc = TSDB_ERR_INVALID;
        goto out_unlock;
    }
    rc = lossy_ensure_file_locked(db, false);
    if (rc != 0)
        goto out_unlock;
    uint64_t off = db->lossy.size;
    if (eng_jr(db)) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_summary_marker_locked(db, sid, &lock_rec, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            pinned = false;
            goto out_unlock;
        }
    }
    uint8_t rec[LOSSY_SUMMARY_REC_SIZE];
    lossy_summary_rec_pack(rec, off, sid, &lock_rec);
    ssize_t wr = pwrite(db->lossy.fd, rec, LOSSY_SUMMARY_REC_SIZE, (off_t)off);
    if (wr != LOSSY_SUMMARY_REC_SIZE || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append summary lock record to LOSSY",
                 wr >= 0 && wr != LOSSY_SUMMARY_REC_SIZE ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + LOSSY_SUMMARY_REC_SIZE;
    db->lossy.nonfiner_size = db->lossy.size;
    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = sum_reserve_locked(&db->lossy, sid);
    if (rc == 0) {
        db->lossy.sum[sid].locked_interval_ms = locked_iv;
        db->lossy.sum[sid].has_explicit = true;
        db->lossy.sum[sid].next_off = off + LOSSY_SUMMARY_REC_SIZE;
        atomic_store_explicit(&db->has_summary, true, memory_order_release);
        atomic_fetch_add_explicit(&db->sum_gen, 1, memory_order_release);
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0) {
        db->lossy.broken = true;
        eng_fail(db, "commit summary lock in memory", ENOMEM);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    if (pinned)
        lossy_pin_end(db, 0);
out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    return rc;
}

/* Its only caller (an import) refuses a leader's engine; the last step is the same as its neighbours' all the same */
int eng_series_summary_lock_iv(eng *db, uint32_t sid, int64_t locked_iv)
{
    if (!db || locked_iv <= 0)
        return TSDB_ERR_INVALID;
    const bool worked = eng_check(db) == 0;
    return leader_outcome(db, worked, series_summary_lock_impl(db, sid, locked_iv));
}

int eng_series_summary_get(eng *db, uint32_t sid, tsdb_summary_policy *out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    out->summarize_after_ms = 0;
    out->interval_ms = 0;
    if (eng_series_type(db, sid) < 0)
        return TSDB_ERR_NOTFOUND;
    if (LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    if (sid < db->lossy.sum_cap) {
        out->summarize_after_ms = db->lossy.sum[sid].summarize_after_ms;
        out->interval_ms = db->lossy.sum[sid].interval_ms;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    return 0;
}

bool eng_series_has_summary(const eng *db, uint32_t sid)
{
    if (LIKELY(!atomic_load_explicit(&db->has_summary, memory_order_acquire)))
        return false;
    bool has = false;
    pthread_rwlock_rdlock(&((eng *)db)->lossy_rw);
    if (sid < db->lossy.sum_cap)
        has = (db->lossy.sum[sid].summarize_after_ms > 0 && db->lossy.sum[sid].interval_ms > 0) ||
              db->lossy.sum[sid].locked_interval_ms > 0;
    pthread_rwlock_unlock(&((eng *)db)->lossy_rw);
    return has;
}

int eng_summary_rule_validate(uint32_t sel_kind, const char *pattern, const tsdb_summary_policy *pol, uint32_t flags,
                              int64_t partition_ms, uint32_t *norm_kind, char *norm_pat, size_t *norm_len)
{
    if (!pol || (flags & ~TSDB_LOSSY_RULE_EXISTING) != 0)
        return TSDB_ERR_INVALID;
    if (!lossy_summary_pol_valid(TSDB_FLOAT64, pol, partition_ms))
        return TSDB_ERR_INVALID;
    size_t plen = pattern ? strlen(pattern) : 0;
    int rc = lossy_sel_normalize(sel_kind, pattern, plen, norm_kind, norm_pat, norm_len);
    if (rc != 0)
        return rc;
    if (*norm_kind == TSDB_LOSSY_SEL_GLOB && *norm_len > 0 && lg_compile(norm_pat, *norm_len, NULL) == 0)
        return TSDB_ERR_INVALID;
    return 0;
}

static int summary_rule_add_impl(eng *db, uint32_t sel_kind, const char *pattern, size_t pat_len,
                                 const tsdb_summary_policy *pol, uint32_t flags, bool is_replica, uint64_t rep_rid,
                                 uint32_t rep_first_id, uint64_t rep_off, uint64_t *rule_id_out)
{
    if (!is_replica) {
        if (db->opt.read_only || db->rp)
            return TSDB_ERR_READONLY;
        if (db->leader_open && !db->rp && !eng_jr(db))
            return TSDB_ERR_UNAVAILABLE;
    }
    int rc = eng_check(db);
    if (rc != 0)
        return rc;

    size_t total = LOSSY_RULE_HDR_SIZE + pad8(pat_len);
    bool pinned = false;
    uint32_t *apply_sids = NULL;
    size_t n_apply = 0, cap_apply = 0;

    pthread_mutex_lock(&db->series.append_lock);
    pthread_mutex_lock(&db->lossy_lock);

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    uint32_t nseries = eng_series_count(db);
    uint32_t first_id = is_replica ? rep_first_id : nseries;
    if (is_replica && rep_first_id > nseries) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off < db->lossy.size) {
        uint8_t *want = malloc(total), *have = malloc(total);
        if (!want || !have) {
            free(want);
            free(have);
            rc = TSDB_ERR_NOMEM;
            goto out_unlock;
        }
        lossy_sum_rule_rec_pack(want, rep_off, rep_rid, first_id, sel_kind, pattern, pat_len, pol, flags);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, total, (off_t)rep_off) : -1;
        rc = (r == (ssize_t)total && memcmp(have, want, total) == 0) ? 0 : TSDB_ERR_CORRUPT;
        free(want);
        free(have);
        goto out_unlock;
    }
    if (is_replica && rep_off != db->lossy.size) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }

    if ((flags & TSDB_LOSSY_RULE_EXISTING) && first_id > 0) {
        struct lossy_glob_prog *gp = NULL;
        if (sel_kind == TSDB_LOSSY_SEL_GLOB && pat_len > 0) {
            size_t need = lg_compile(pattern, pat_len, NULL);
            if (!need) {
                rc = TSDB_ERR_INVALID;
                goto out_unlock;
            }
            gp = malloc(need);
            if (!gp) {
                rc = TSDB_ERR_NOMEM;
                goto out_unlock;
            }
            lg_compile(pattern, pat_len, gp);
        }
        pthread_rwlock_rdlock(&db->lossy_rw);
        for (uint32_t s = 0; s < first_id; s++) {
            int st = series_type(&db->series, s);
            if (!lossy_summary_type_ok(st))
                continue;
            const char *sn = series_name(&db->series, s);
            if (!sn)
                continue;
            size_t sl = strlen(sn);
            bool hit = (sel_kind == TSDB_LOSSY_SEL_ALL)
                           ? true
                           : (sel_kind == TSDB_LOSSY_SEL_GLOB && gp ? lg_run_prog(gp, sn, sl)
                                                                    : lossy_sel_matches(sel_kind, pattern, pat_len, sn, sl));
            if (!hit)
                continue;
            int64_t old_iv = 0;
            if (s < db->lossy.sum_cap)
                old_iv = db->lossy.sum[s].locked_interval_ms ? db->lossy.sum[s].locked_interval_ms
                                                             : db->lossy.sum[s].interval_ms;
            if (old_iv > 0 && pol->interval_ms > 0 && old_iv != pol->interval_ms) {
                rc = is_replica ? TSDB_ERR_CORRUPT : TSDB_ERR_INVALID;
                break;
            }
            if (n_apply == cap_apply) {
                size_t nc = cap_apply ? cap_apply * 2 : 16;
                uint32_t *na = realloc(apply_sids, nc * sizeof *na);
                if (!na) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                apply_sids = na;
                cap_apply = nc;
            }
            apply_sids[n_apply++] = s;
        }
        pthread_rwlock_unlock(&db->lossy_rw);
        free(gp);
        if (rc != 0) {
            free(apply_sids);
            goto out_unlock;
        }
    }

    rc = lossy_ensure_file_locked(db, false);
    if (rc != 0) {
        free(apply_sids);
        goto out_unlock;
    }
    uint64_t rid = is_replica ? rep_rid : db->lossy.next_sum_rule_id;
    uint64_t off = db->lossy.size;
    /* Allocate and pack record buffer BEFORE emitting the replication marker so OOM can never diverge replicas. */
    uint8_t *rec = malloc(total);
    if (!rec) {
        free(apply_sids);
        rc = TSDB_ERR_NOMEM;
        goto out_unlock;
    }
    lossy_sum_rule_rec_pack(rec, off, rid, first_id, sel_kind, pattern, pat_len, pol, flags);

    if (!is_replica && eng_jr(db)) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_sum_rule_marker_locked(db, rid, first_id, sel_kind, pattern, pat_len, pol, flags, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            pinned = false;
            free(rec);
            free(apply_sids);
            goto out_unlock;
        }
    }

    ssize_t wr = pwrite(db->lossy.fd, rec, total, (off_t)off);
    free(rec);
    if (wr != (ssize_t)total || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append summary rule to LOSSY", wr >= 0 && wr != (ssize_t)total ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        free(apply_sids);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + total;
    db->lossy.nonfiner_size = db->lossy.size;

    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = sum_rule_push_locked(&db->lossy, rid, first_id, UINT32_MAX, sel_kind, pattern, pat_len, pol, flags,
                              off + total);
    if (rc == 0) {
        if (pol->summarize_after_ms > 0)
            atomic_store_explicit(&db->has_summary, true, memory_order_release);
        for (size_t i = 0; i < n_apply && rc == 0; i++) {
            uint32_t s = apply_sids[i];
            rc = sum_reserve_locked(&db->lossy, s);
            if (rc == 0) {
                db->lossy.sum[s].summarize_after_ms = pol->summarize_after_ms;
                db->lossy.sum[s].interval_ms = pol->interval_ms;
                if (pol->interval_ms > 0)
                    db->lossy.sum[s].locked_interval_ms = pol->interval_ms;
                db->lossy.sum[s].has_explicit = true;
                db->lossy.sum[s].next_off = off + total;
            }
        }
    }
    if (rc == 0 && first_id > db->lossy.sum_applied_nseries)
        db->lossy.sum_applied_nseries = first_id;
    if (rc == 0)
        atomic_fetch_add_explicit(&db->sum_gen, 1, memory_order_release);
    pthread_rwlock_unlock(&db->lossy_rw);
    free(apply_sids);

    if (rc != 0) {
        db->lossy.broken = true;
        eng_fail(db, "commit summary rule in memory", ENOMEM);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    if (pinned)
        lossy_pin_end(db, 0);
    if (rule_id_out)
        *rule_id_out = rid;

out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    pthread_mutex_unlock(&db->series.append_lock);
    if (rc == 0 && !is_replica && pol->summarize_after_ms > 0) {
        pthread_mutex_lock(&db->lock);
        db->last_sum_ms = 0;
        pthread_cond_signal(&db->merge_cv);
        pthread_mutex_unlock(&db->lock);
    }
    return rc;
}

int eng_summary_rule_add(eng *db, uint32_t volume, uint32_t sel_kind, const char *pattern,
                         const tsdb_summary_policy *pol, uint32_t flags, uint64_t *rule_id)
{
    (void)volume;
    uint32_t norm_kind = 0;
    char norm_pat[TSDB_LOSSY_RULE_PAT_MAX];
    size_t norm_len = 0;
    int rc = eng_summary_rule_validate(sel_kind, pattern, pol, flags, db->partition_ms, &norm_kind, norm_pat,
                                       &norm_len);
    if (rc != 0)
        return rc;
    const bool worked = eng_check(db) == 0;
    rc = summary_rule_add_impl(db, norm_kind, norm_pat, norm_len, pol, flags, false, 0, 0, 0, rule_id);
    return leader_outcome(db, worked, rc);
}

static int summary_rule_drop_impl(eng *db, uint64_t rule_id, bool is_replica, uint32_t rep_end_id, uint64_t rep_off)
{
    if (!is_replica) {
        if (db->opt.read_only || db->rp)
            return TSDB_ERR_READONLY;
        if (db->leader_open && !db->rp && !eng_jr(db))
            return TSDB_ERR_UNAVAILABLE;
    }
    if (rule_id == 0)
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc != 0)
        return rc;

    bool pinned = false;
    pthread_mutex_lock(&db->series.append_lock);
    pthread_mutex_lock(&db->lossy_lock);

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    uint32_t nseries = eng_series_count(db);
    uint32_t end_id = is_replica ? rep_end_id : nseries;
    if (is_replica && rep_end_id > nseries) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off < db->lossy.size) {
        uint8_t have[LOSSY_REC_SIZE], want[LOSSY_REC_SIZE];
        lossy_sum_rule_drop_pack(want, rep_off, rule_id, end_id);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, LOSSY_REC_SIZE, (off_t)rep_off) : -1;
        rc = (r == LOSSY_REC_SIZE && memcmp(have, want, LOSSY_REC_SIZE) == 0) ? 0 : TSDB_ERR_CORRUPT;
        goto out_unlock;
    }
    if (is_replica && rep_off != db->lossy.size) {
        rc = TSDB_ERR_CORRUPT;
        goto out_unlock;
    }

    ssize_t idx = sum_rule_find_idx_locked(&db->lossy, rule_id);
    if (idx < 0 || db->lossy.sum_rules[idx].end_id != UINT32_MAX) {
        rc = is_replica ? TSDB_ERR_CORRUPT : TSDB_ERR_NOTFOUND;
        goto out_unlock;
    }

    rc = lossy_ensure_file_locked(db, false);
    if (rc != 0)
        goto out_unlock;
    uint64_t off = db->lossy.size;
    if (!is_replica && eng_jr(db)) {
        lossy_pin_begin(db);
        pinned = true;
        rc = lossy_emit_sum_rule_drop_marker_locked(db, rule_id, end_id, off);
        if (rc != 0) {
            lossy_pin_end(db, rc);
            pinned = false;
            goto out_unlock;
        }
    }

    uint8_t rec[LOSSY_REC_SIZE];
    lossy_sum_rule_drop_pack(rec, off, rule_id, end_id);
    ssize_t wr = pwrite(db->lossy.fd, rec, LOSSY_REC_SIZE, (off_t)off);
    if (wr != LOSSY_REC_SIZE || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append summary rule drop to LOSSY", wr >= 0 && wr != LOSSY_REC_SIZE ? ENOSPC : errno);
        if (pinned)
            lossy_pin_end(db, TSDB_ERR_IO);
        rc = TSDB_ERR_IO;
        goto out_unlock;
    }
    db->lossy.size = off + LOSSY_REC_SIZE;
    db->lossy.nonfiner_size = db->lossy.size;

    pthread_rwlock_wrlock(&db->lossy_rw);
    db->lossy.sum_rules[idx].end_id = end_id;
    db->lossy.sum_rules[idx].drop_off = off + LOSSY_REC_SIZE;
    atomic_fetch_add_explicit(&db->sum_gen, 1, memory_order_release);
    pthread_rwlock_unlock(&db->lossy_rw);
    if (pinned)
        lossy_pin_end(db, 0);

out_unlock:
    pthread_mutex_unlock(&db->lossy_lock);
    pthread_mutex_unlock(&db->series.append_lock);
    if (rc == 0 && !is_replica) {
        pthread_mutex_lock(&db->lock);
        db->last_sum_ms = 0;
        pthread_cond_signal(&db->merge_cv);
        pthread_mutex_unlock(&db->lock);
    }
    return rc;
}

int eng_summary_rule_drop(eng *db, uint64_t rule_id)
{
    const bool worked = eng_check(db) == 0;
    return leader_outcome(db, worked, summary_rule_drop_impl(db, rule_id, false, 0, 0));
}

int eng_summary_rule_list(eng *db, uint32_t volume, tsdb_summary_rule *out, size_t cap, size_t *count)
{
    if (!count)
        return TSDB_ERR_INVALID;
    *count = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    size_t n = 0;
    for (size_t i = 0; i < db->lossy.nsum_rules; i++) {
        const lossy_sum_rule_entry *r = &db->lossy.sum_rules[i];
        if (r->end_id != UINT32_MAX)
            continue;
        if (out && n < cap) {
            tsdb_summary_rule *d = &out[n];
            memset(d, 0, sizeof *d);
            d->id = r->id;
            d->volume = volume;
            d->flags = r->flags;
            d->sel_kind = r->sel_kind;
            d->first_id = r->first_id;
            d->policy = r->policy;
            if (r->pat_len > 0 && r->pattern)
                memcpy(d->pattern, r->pattern, r->pat_len);
        }
        n++;
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    *count = n;
    return 0;
}

int lossy_apply_summary_marker(eng *db, const struct mk_lossy *ml)
{
    if (!ml)
        return TSDB_ERR_INVALID;
    tsdb_summary_policy pol = {
        .summarize_after_ms = ml->summarize_after_ms,
        .interval_ms = ml->interval_ms,
    };
    return series_set_summary_impl(db, ml->series, &pol, true, ml->record_off);
}

int lossy_apply_summary_rule_marker(eng *db, const struct mk_lossy *ml)
{
    if (!ml)
        return TSDB_ERR_INVALID;
    tsdb_summary_policy pol = {
        .summarize_after_ms = ml->summarize_after_ms,
        .interval_ms = ml->interval_ms,
    };
    return summary_rule_add_impl(db, ml->sel_kind, ml->name ? ml->name : "", ml->name_len, &pol, ml->rule_flags, true,
                                 ml->rule_id, ml->series, ml->record_off, NULL);
}

int lossy_apply_summary_rule_drop_marker(eng *db, const struct mk_lossy *ml)
{
    if (!ml)
        return TSDB_ERR_INVALID;
    return summary_rule_drop_impl(db, ml->rule_id, true, ml->series, ml->record_off);
}
