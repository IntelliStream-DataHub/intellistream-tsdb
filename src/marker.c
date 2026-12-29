/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * WAL marker payloads: one encoder and one decoder (marker.h has the layouts' contract). Layout of a payload,
 * little endian, the body a multiple of 4 bytes:
 *
 *   all     u16 type, u16 flags, u32 span, body
 *   COMMIT  u8 op, u8 keys_form, u16 nfiles, u32 0, u64 flush_through, u64 rows, u64 events, u64 reserve,
 *           keys (none: nothing; range: u32 series, u32 0, i64 lo, i64 hi; table: 4096 x (i64 lo, i64 hi)),
 *           files: nfiles x (u16 name_len, u16 0, u64 size, u64 xxh64, u64 header_check, name, zeros to 4 bytes)
 *   DROP    u64 wm_gen, i64 dropped_before, u64 block, i64 partition (INT64_MIN: none)
 *   RETENTION u32 series, u32 0, i64 limit_ms, u64 record_off
 *   EPOCH   u64 epoch, u32 owner_len, owner, zeros to 4 bytes
 *   CLASS   u32 series, u32 cls, i64 at, u64 record_off
 *   SERIES  u32 id, u32 vtype, u32 name_len, name, zeros to 4 bytes
 *   STATE   u32 id, u32 name_len, name, zeros to 4 bytes
 *   NOW     i64 now_ms
 *   COLD    u64 z, u64 flush_through, u64 stripe_version, i64 key, u32 nobjs, u32 nfiles, u32 nretired, u32 0,
 *           objects: nobjs x (oid[16], u32 rec_len, u32 0, record, zeros to 4 bytes),
 *           files: nfiles x (as COMMIT's, with the kind in the byte after name_len: u16 name_len, u8 kind, u8 0, ...),
 *           retired: nretired x oid[16] (R10's re-encode: objects replaced by this COLD)
 *   GC      u32 reason, u32 noids, noids x oid[16] (RETIRED/ORPHAN/DONE);
 *           u32 reason, u32 0, u32 rel_vol, u32 rel_pos, u32 rel_node, u32 0, u64 rel_ver (RELEASE/RELEASE_DONE)
 *   DIGEST  i64 key, u64 z, u64 rows, u64 series, u64 xxh64, i64 now_ms, u32 noids, u32 0, noids x oid[16]; flags MKD_TOMBS
 *   UNSETTLE i64 key, u32 noids, u32 0, noids x oid[16]
 *   DROP_OBJ u32 noids, u32 0, noids x oid[16]
 *
 * The decoder refuses what the encoder never writes (a non-zero reserved field or padding, a span other than the
 * type's, trailing bytes), so a payload has exactly one encoding and the fuzz harness compares both directions.
 */
#include <math.h>
#include <stdlib.h>
#include <string.h>

#include "internal.h"

_Static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__, "marker payloads are little endian and written by memcpy");

static const char *const type_names[] = {NULL,    "COMMIT", "DROP", "RETENTION", "EPOCH", "FEED_SLOT", "CLASS",
                                         "SERIES", "STATE",  "SLOT", "NOW",       "COLD",  "GC",        "DIGEST",
                                         "UNSETTLE", "DROP_OBJ", "SESSION", "LOSSY"};
_Static_assert(sizeof type_names / sizeof type_names[0] == MK_TYPE_LAST + 1, "a name per type");

int mk_test_mutant;

const char *mk_type_name(uint16_t type)
{
    return type >= 1 && type <= MK_TYPE_LAST ? type_names[type] : NULL;
}

bool mk_type_known(uint16_t type)
{
    return type >= 1 && type <= MK_TYPE_LAST;
}

bool mk_type_admitted_ex(uint16_t type, uint16_t flags, bool ec, bool tier)
{
    if (mk_test_mutant == MK_MUT_ADMIT_ALL)
        return true;
    if (type == MK_COLD)
        return (flags & MK_COLD_SUMMARY) != 0 || ec || tier;
    return ec || (type != MK_GC && type != MK_DIGEST && type != MK_UNSETTLE && type != MK_DROP_OBJ);
}

bool mk_type_admitted(uint16_t type, bool ec, bool tier)
{
    return mk_type_admitted_ex(type, 0, ec, tier);
}

/* the types whose payload this file defines: their span is 1 (COMMIT: its events) */
static bool defined(uint16_t t)
{
    return (t >= MK_COMMIT && t <= MK_FEED_SLOT) || t == MK_CLASS || t == MK_SERIES || t == MK_STATE || t == MK_NOW ||
           t == MK_COLD || t == MK_GC || t == MK_DIGEST || t == MK_UNSETTLE || t == MK_DROP_OBJ || t == MK_SESSION ||
           t == MK_LOSSY;
}

uint32_t mk_span(const mk *m)
{
    if (m->type == MK_COMMIT && m->u.commit.events > 0)
        return m->u.commit.events > UINT32_MAX ? 0 : (uint32_t)m->u.commit.events;
    return 1;
}

static size_t pad4(size_t n)
{
    return (n + 3) & ~(size_t)3;
}

static uint64_t get64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

static void put64(uint8_t *p, uint64_t v)
{
    memcpy(p, &v, 8);
}

static uint16_t get16(const uint8_t *p)
{
    uint16_t v;
    memcpy(&v, p, 2);
    return v;
}

static void put16(uint8_t *p, uint16_t v)
{
    memcpy(p, &v, 2);
}

/* the bytes from p[from] to p[to] are all zero */
static bool zeros(const uint8_t *p, size_t from, size_t to)
{
    for (size_t i = from; i < to; i++)
        if (p[i])
            return false;
    return true;
}

static bool sname_ok(const char *s, size_t n)
{
    return n > 0 && n <= MK_SNAME_MAX && memchr(s, 0, n) == NULL;
}

static bool name_ok(const char *s, size_t n)
{
    if (n == 0 || n > MK_NAME_MAX)
        return false;
    for (size_t i = 0; i < n; i++)
        if (s[i] == '/' || s[i] == 0)
            return false;
    return true;
}

#define FILE_FIXED 28 /* u16 len, u8 kind (COLD) or 0, u8 0, three u64 */
#define COMMIT_FIXED 40
#define COLD_FIXED 48
#define OBJ_FIXED 24 /* oid, u32 rec_len, u32 0 */
#define GC_FIXED 8
#define GC_RELEASE_LEN 32 /* u32 reason, u32 0, u32 vol, u32 pos, u32 node, u32 0, u64 ver */
#define DIGEST_FIXED 56
#define UNSETTLE_FIXED 16
#define DROP_OBJ_FIXED 8
#define FSLOT_FIXED 56

uint32_t mk_fslot_vol_at(const uint8_t *vols, uint32_t i)
{
    return load32(vols + (size_t)i * 4);
}

size_t mk_file_size(const mk_file *f)
{
    return FILE_FIXED + pad4(f->name_len);
}

size_t mk_file_put(uint8_t *buf, const mk_file *f)
{
    size_t n = mk_file_size(f);
    memset(buf, 0, n);
    put16(buf, (uint16_t)f->name_len);
    buf[2] = f->kind;
    put64(buf + 4, f->size);
    put64(buf + 12, f->xxh64);
    put64(buf + 20, f->header_check);
    memcpy(buf + FILE_FIXED, f->name, f->name_len);
    return n;
}

/* Reads and checks the entry at p[0..avail); gives its size, 0 when it is not one. `kinds`: a COLD's list, whose
 * entries say their kind (a COMMIT's say 0). */
static size_t file_parse(const uint8_t *p, size_t avail, mk_file *f, bool kinds)
{
    if (avail < FILE_FIXED)
        return 0;
    uint32_t nl = get16(p);
    if (nl == 0 || nl > MK_NAME_MAX || p[3] != 0 || (kinds ? p[2] != MK_FILE_EC && p[2] != MK_FILE_Y : p[2] != 0))
        return 0;
    size_t sz = FILE_FIXED + pad4(nl);
    if (sz > avail || !zeros(p, FILE_FIXED + nl, sz) || !name_ok((const char *)p + FILE_FIXED, nl))
        return 0;
    if (f) {
        f->name = (const char *)p + FILE_FIXED;
        f->name_len = nl;
        f->size = get64(p + 4);
        f->xxh64 = get64(p + 12);
        f->header_check = get64(p + 20);
        f->kind = p[2];
    }
    return sz;
}

bool mk_file_next(const mk_commit *c, size_t *pos, mk_file *f)
{
    if (*pos >= c->files_len)
        return false;
    size_t sz = file_parse(c->files + *pos, c->files_len - *pos, f, false);
    if (sz == 0)
        return false;
    *pos += sz;
    return true;
}

size_t mk_cold_obj_size(uint32_t rec_len)
{
    return OBJ_FIXED + pad4(rec_len);
}

size_t mk_cold_obj_put(uint8_t *buf, const uint8_t oid[MK_OID], const uint8_t *rec, uint32_t rec_len)
{
    size_t n = mk_cold_obj_size(rec_len);
    memset(buf, 0, n);
    memcpy(buf, oid, MK_OID);
    memcpy(buf + MK_OID, &rec_len, 4);
    if (rec_len)
        memcpy(buf + OBJ_FIXED, rec, rec_len);
    return n;
}

/* Reads and checks the object at p[0..avail); gives its size, 0 when it is not one. */
static size_t obj_parse(const uint8_t *p, size_t avail, mk_cold_obj *o)
{
    if (avail < OBJ_FIXED)
        return 0;
    uint32_t rl;
    memcpy(&rl, p + MK_OID, 4);
    if (rl == 0 || rl > MK_REC_MAX || !zeros(p, MK_OID + 4, OBJ_FIXED))
        return 0;
    size_t sz = OBJ_FIXED + pad4(rl);
    if (sz > avail || !zeros(p, OBJ_FIXED + rl, sz))
        return 0;
    if (o) {
        memcpy(o->oid, p, MK_OID);
        o->rec = p + OBJ_FIXED;
        o->rec_len = rl;
    }
    return sz;
}

bool mk_cold_obj_next(const mk_cold *c, size_t *pos, mk_cold_obj *o)
{
    if (*pos >= c->objs_len)
        return false;
    size_t sz = obj_parse(c->objs + *pos, c->objs_len - *pos, o);
    if (sz == 0)
        return false;
    *pos += sz;
    return true;
}

bool mk_cold_file_next(const mk_cold *c, size_t *pos, mk_file *f)
{
    if (*pos >= c->files_len)
        return false;
    size_t sz = file_parse(c->files + *pos, c->files_len - *pos, f, true);
    if (sz == 0)
        return false;
    *pos += sz;
    return true;
}

const uint8_t *mk_oid_at(const uint8_t *oids, uint32_t i)
{
    return oids + (size_t)i * MK_OID;
}

void mk_sess_put(uint8_t *buf, uint32_t i, const uint8_t session[16], uint64_t seq)
{
    uint8_t *p = buf + (size_t)i * 24;
    memcpy(p, session, 16);
    put64(p + 16, seq);
}

void mk_sess_get(const uint8_t *buf, uint32_t i, uint8_t session[16], uint64_t *seq)
{
    const uint8_t *p = buf + (size_t)i * 24;
    memcpy(session, p, 16);
    *seq = get64(p + 16);
}

void mk_lossy_hist_put(uint8_t *buf, uint32_t i, uint8_t mode, int8_t exp, int64_t from_ts, double band)
{
    uint8_t *p = buf + (size_t)i * MK_LOSSY_HIST_ENTRY;
    memset(p, 0, MK_LOSSY_HIST_ENTRY);
    p[0] = mode;
    p[1] = (uint8_t)exp;
    put64(p + 8, (uint64_t)from_ts);
    double b = mode == 4 ? band : 0.0;
    memcpy(p + 16, &b, 8);
}

void mk_lossy_hist_get(const uint8_t *buf, uint32_t i, uint8_t *mode, int8_t *exp, int64_t *from_ts, double *band)
{
    const uint8_t *p = buf + (size_t)i * MK_LOSSY_HIST_ENTRY;
    *mode = p[0];
    *exp = (int8_t)p[1];
    *from_ts = (int64_t)get64(p + 8);
    memcpy(band, p + 16, 8);
}

void mk_lossy_fhist_put(uint8_t *buf, uint32_t i, uint8_t mode, int8_t exp, int64_t from_ts, double band,
                        int64_t max_gap_ms)
{
    uint8_t *p = buf + (size_t)i * MK_LOSSY_FILTER_HIST_ENTRY;
    memset(p, 0, MK_LOSSY_FILTER_HIST_ENTRY);
    p[0] = mode;
    p[1] = (uint8_t)exp;
    put64(p + 8, (uint64_t)from_ts);
    double b = (mode == 4 || mode == 5 || mode == 6) ? band : 0.0;
    memcpy(p + 16, &b, 8);
    int64_t mg = (mode == 5 || mode == 6) ? max_gap_ms : 0;
    put64(p + 24, (uint64_t)mg);
}

void mk_lossy_fhist_get(const uint8_t *buf, uint32_t i, uint8_t *mode, int8_t *exp, int64_t *from_ts, double *band,
                        int64_t *max_gap_ms)
{
    const uint8_t *p = buf + (size_t)i * MK_LOSSY_FILTER_HIST_ENTRY;
    *mode = p[0];
    *exp = (int8_t)p[1];
    *from_ts = (int64_t)get64(p + 8);
    memcpy(band, p + 16, 8);
    *max_gap_ms = (int64_t)get64(p + 24);
}

static bool lossy_entry_fields_ok(uint8_t mode, int8_t exp, double band, int64_t max_gap_ms, bool allow_filter)
{
    if (mode == 5 || mode == 6) {
        if (!allow_filter || exp != 0 || max_gap_ms < 0 || !isfinite(band) || !(band >= 0.0))
            return false;
        if (band == 0.0) {
            uint64_t bb;
            memcpy(&bb, &band, 8);
            if (bb != 0)
                return false;
        }
        return true;
    }
    if (mode > 4 || max_gap_ms != 0)
        return false;
    if (mode == 4)
        return isfinite(band) && band > 0.0 && exp == 0;
    uint64_t bb;
    memcpy(&bb, &band, 8);
    return bb == 0;
}

void mk_table_get(const uint8_t *table, uint32_t bucket, int64_t *lo, int64_t *hi)
{
    memcpy(lo, table + (size_t)bucket * 16, 8);
    memcpy(hi, table + (size_t)bucket * 16 + 8, 8);
}

void mk_table_put(uint8_t *table, uint32_t bucket, int64_t lo, int64_t hi)
{
    memcpy(table + (size_t)bucket * 16, &lo, 8);
    memcpy(table + (size_t)bucket * 16 + 8, &hi, 8);
}

static int decode_commit(const uint8_t *b, size_t n, uint16_t flags, mk_commit *c)
{
    if (n < COMMIT_FIXED || (flags & ~MKC_SESSION))
        return TSDB_ERR_CORRUPT;
    c->op = b[0];
    c->keys_form = b[1];
    c->nfiles = get16(b + 2);
    if (c->op < MK_OP_INSERT || c->op > MK_OP_DELETE || c->keys_form > MK_KEYS_TABLE || c->nfiles > MK_FILES_MAX ||
        !zeros(b, 4, 8))
        return TSDB_ERR_CORRUPT;
    c->flush_through = get64(b + 8);
    c->rows = get64(b + 16);
    c->events = get64(b + 24);
    c->reserve = get64(b + 32);
    size_t pos = COMMIT_FIXED;
    c->series = 0, c->lo = c->hi = 0, c->table = NULL;
    if (c->keys_form == MK_KEYS_RANGE) {
        if (n - pos < 24 || !zeros(b, pos + 4, pos + 8))
            return TSDB_ERR_CORRUPT;
        memcpy(&c->series, b + pos, 4);
        c->lo = (int64_t)get64(b + pos + 8);
        c->hi = (int64_t)get64(b + pos + 16);
        pos += 24;
    } else if (c->keys_form == MK_KEYS_TABLE) {
        if (n - pos < (size_t)MK_BUCKETS * 16)
            return TSDB_ERR_CORRUPT;
        c->table = b + pos;
        pos += (size_t)MK_BUCKETS * 16;
    }
    c->files = b + pos;
    size_t at = 0;
    for (uint32_t i = 0; i < c->nfiles; i++) {
        size_t sz = file_parse(c->files + at, n - pos - at, NULL, false);
        if (sz == 0)
            return TSDB_ERR_CORRUPT;
        at += sz;
    }
    c->files_len = at;
    pos += at;
    c->nsessions = 0;
    c->sessions = NULL;
    if (flags & MKC_SESSION) {
        if (n - pos < 4 || !zeros(b, pos + 2, pos + 4))
            return TSDB_ERR_CORRUPT;
        c->nsessions = get16(b + pos);
        pos += 4;
        if (c->nsessions == 0 || c->nsessions > MK_SESSIONS_MAX || n - pos != (size_t)c->nsessions * 24)
            return TSDB_ERR_CORRUPT;
        c->sessions = b + pos;
        for (uint16_t i = 0; i < c->nsessions; i++) {
            uint64_t sq = get64(c->sessions + (size_t)i * 24 + 16);
            if (sq == 0)
                return TSDB_ERR_CORRUPT;
        }
        return 0;
    }
    return pos == n ? 0 : TSDB_ERR_CORRUPT; /* no bytes after the last file */
}

/* Every count is bounded before anything is walked: a list's length is a function of its count only through the
 * entries, so an unbounded count would let one marker name millions of objects (a replica would stage, hold and apply
 * them all). The mutant mkcoldbounds leaves the bounds out (tests/test_marker.c must catch it). */
static bool counts_ok(uint32_t a, uint32_t b, uint32_t c)
{
    if (mk_test_mutant == MK_MUT_COLD_BOUNDS)
        return true;
    return a <= MK_FILES_MAX && b <= MK_FILES_MAX && c <= MK_FILES_MAX;
}

static int decode_cold(const uint8_t *b, size_t n, mk_cold *c)
{
    if (n < COLD_FIXED || !zeros(b, 44, 48))
        return TSDB_ERR_CORRUPT;
    c->z = get64(b);
    c->flush_through = get64(b + 8);
    c->stripe_version = get64(b + 16);
    c->key = (int64_t)get64(b + 24);
    memcpy(&c->nobjs, b + 32, 4);
    memcpy(&c->nfiles, b + 36, 4);
    memcpy(&c->nretired, b + 40, 4);
    if (!counts_ok(c->nobjs, c->nfiles, c->nretired))
        return TSDB_ERR_CORRUPT;
    size_t pos = COLD_FIXED, at = 0;
    c->objs = b + pos;
    for (uint32_t i = 0; i < c->nobjs; i++) {
        size_t sz = obj_parse(b + pos + at, n - pos - at, NULL);
        if (sz == 0)
            return TSDB_ERR_CORRUPT;
        at += sz;
    }
    c->objs_len = at;
    pos += at, at = 0;
    c->files = b + pos;
    for (uint32_t i = 0; i < c->nfiles; i++) {
        size_t sz = file_parse(b + pos + at, n - pos - at, NULL, true);
        if (sz == 0)
            return TSDB_ERR_CORRUPT;
        at += sz;
    }
    c->files_len = at;
    pos += at;
    c->retired = b + pos;
    return n - pos == (size_t)c->nretired * MK_OID ? 0 : TSDB_ERR_CORRUPT; /* the oids, then nothing */
}

static int decode_gc(const uint8_t *b, size_t n, mk_gc *g)
{
    if (n < GC_FIXED)
        return TSDB_ERR_CORRUPT;
    memcpy(&g->reason, b, 4);
    memcpy(&g->noids, b + 4, 4);
    if (g->reason == MK_GC_RELEASE || g->reason == MK_GC_RELEASE_DONE) {
        if (g->noids != 0 || n != GC_RELEASE_LEN || !zeros(b, 20, 24))
            return TSDB_ERR_CORRUPT;
        memcpy(&g->rel_vol, b + 8, 4);
        memcpy(&g->rel_pos, b + 12, 4);
        memcpy(&g->rel_node, b + 16, 4);
        g->rel_ver = get64(b + 24);
        g->oids = NULL;
        if (g->rel_pos >= MK_REL_POS_MAX || g->rel_node == 0 || g->rel_ver == 0)
            return TSDB_ERR_CORRUPT;
        return 0;
    }
    g->oids = b + GC_FIXED;
    if (g->reason < MK_GC_RETIRED || g->reason > MK_GC_DONE || g->noids == 0 || !counts_ok(g->noids, 0, 0) ||
        n - GC_FIXED != (size_t)g->noids * MK_OID)
        return TSDB_ERR_CORRUPT;
    return 0;
}

static int decode_digest(const uint8_t *b, size_t n, mk_digest *d)
{
    if (n < DIGEST_FIXED || !zeros(b, 52, 56))
        return TSDB_ERR_CORRUPT;
    d->key = (int64_t)get64(b);
    d->z = get64(b + 8);
    d->rows = get64(b + 16);
    d->series = get64(b + 24);
    d->xxh64 = get64(b + 32);
    d->now_ms = (int64_t)get64(b + 40);
    memcpy(&d->noids, b + 48, 4);
    d->oids = b + DIGEST_FIXED;
    if (!counts_ok(d->noids, 0, 0) || n - DIGEST_FIXED != (size_t)d->noids * MK_OID)
        return TSDB_ERR_CORRUPT;
    return 0;
}

static int decode_unsettle(const uint8_t *b, size_t n, mk_unsettle *u)
{
    if (n < UNSETTLE_FIXED || !zeros(b, 12, 16))
        return TSDB_ERR_CORRUPT;
    u->key = (int64_t)get64(b);
    memcpy(&u->noids, b + 8, 4);
    u->oids = b + UNSETTLE_FIXED;
    if (u->noids == 0 || !counts_ok(u->noids, 0, 0) || n - UNSETTLE_FIXED != (size_t)u->noids * MK_OID)
        return TSDB_ERR_CORRUPT;
    return 0;
}

static int decode_drop_obj(const uint8_t *b, size_t n, mk_drop_obj *d)
{
    if (n < DROP_OBJ_FIXED || !zeros(b, 4, 8))
        return TSDB_ERR_CORRUPT;
    memcpy(&d->noids, b, 4);
    d->oids = b + DROP_OBJ_FIXED;
    if (d->noids == 0 || !counts_ok(d->noids, 0, 0) || n - DROP_OBJ_FIXED != (size_t)d->noids * MK_OID)
        return TSDB_ERR_CORRUPT;
    return 0;
}

int mk_decode(const uint8_t *p, size_t n, mk *m)
{
    memset(m, 0, sizeof *m);
    if (n < MK_HDR || n % 4 != 0)
        return TSDB_ERR_CORRUPT;
    m->type = get16(p);
    m->flags = get16(p + 2);
    memcpy(&m->span, p + 4, 4);
    m->body = p + MK_HDR;
    m->body_len = n - MK_HDR;
    const uint8_t *b = m->body;
    size_t bn = m->body_len;
    int rc = 0;
    switch (m->type) {
    case MK_COMMIT:
        rc = decode_commit(b, bn, m->flags, &m->u.commit);
        break;
    case MK_DROP:
        if (bn != 32)
            return TSDB_ERR_CORRUPT;
        m->u.drop.wm_gen = get64(b);
        m->u.drop.dropped_before = (int64_t)get64(b + 8);
        m->u.drop.block = get64(b + 16);
        m->u.drop.partition = (int64_t)get64(b + 24);
        break;
    case MK_RETENTION:
        if (bn != 24 || !zeros(b, 4, 8))
            return TSDB_ERR_CORRUPT;
        memcpy(&m->u.retention.series, b, 4);
        m->u.retention.limit_ms = (int64_t)get64(b + 8);
        m->u.retention.record_off = get64(b + 16);
        break;
    case MK_EPOCH: {
        if (bn < 12)
            return TSDB_ERR_CORRUPT;
        uint32_t ol;
        memcpy(&ol, b + 8, 4);
        if (ol > MK_NAME_MAX || bn != 12 + pad4(ol) || !zeros(b, 12 + ol, bn))
            return TSDB_ERR_CORRUPT;
        m->u.epoch.epoch = get64(b);
        m->u.epoch.owner = (const char *)b + 12;
        m->u.epoch.owner_len = ol;
        break;
    }
    case MK_FEED_SLOT: {
        if (m->flags || bn < FSLOT_FIXED)
            return TSDB_ERR_CORRUPT;
        uint8_t op = b[0], reason = b[1];
        uint16_t sflags = get16(b + 2), nl = get16(b + 4), ol = get16(b + 6);
        uint64_t sid = get64(b + 8), ev = get64(b + 16);
        uint32_t chk = load32(b + 24), nv = load32(b + 28);
        int64_t age = (int64_t)get64(b + 32);
        uint64_t mb = get64(b + 40);
        uint64_t fid = get64(b + 48);
        if (op < MK_FSLOT_CREATE || op > MK_FSLOT_DROP || (sflags & ~7u) != 0 ||
            nl == 0 || nl > MK_FSLOT_NAME_MAX || ol > MK_FSLOT_NAME_MAX || sid == 0 ||
            nv > MK_FSLOT_VOLS_MAX || (op != MK_FSLOT_CREATE && nv != 0) || age < 0 || age > INT64_MAX / 1000LL ||
            (op == MK_FSLOT_INVALIDATE ? (reason < 1 || reason > 3) : reason != 0))
            return TSDB_ERR_CORRUPT;
        size_t str_off = FSLOT_FIXED + (size_t)nv * 4;
        size_t want_bn = str_off + pad4((size_t)nl + (size_t)ol);
        if (bn != want_bn || !zeros(b, str_off + nl + ol, bn) ||
            memchr(b + str_off, 0, nl) != NULL || (ol && memchr(b + str_off + nl, 0, ol) != NULL))
            return TSDB_ERR_CORRUPT;
        m->u.fslot = (mk_feed_slot){
            .op = op,
            .reason = reason,
            .sflags = sflags,
            .name_len = nl,
            .owner_len = ol,
            .slot_id = sid,
            .event = ev,
            .check = chk,
            .nvols = nv,
            .max_age_s = age,
            .max_bytes = mb,
            .feed_id = fid,
            .vols = nv ? b + FSLOT_FIXED : NULL,
            .name = (const char *)b + str_off,
            .owner = ol ? (const char *)b + str_off + nl : NULL,
        };
        break;
    }
    case MK_CLASS:
        if (bn != 24)
            return TSDB_ERR_CORRUPT;
        memcpy(&m->u.cls.series, b, 4);
        memcpy(&m->u.cls.cls, b + 4, 4);
        m->u.cls.at = (int64_t)get64(b + 8);
        m->u.cls.record_off = get64(b + 16);
        if (m->u.cls.cls >= PART_CLASSES)
            return TSDB_ERR_CORRUPT;
        break;
    case MK_SERIES: {
        if (bn < 12)
            return TSDB_ERR_CORRUPT;
        uint32_t nl;
        memcpy(&nl, b + 8, 4);
        if (nl == 0 || nl > MK_SNAME_MAX || bn != 12 + pad4(nl) || !zeros(b, 12 + nl, bn) ||
            !sname_ok((const char *)b + 12, nl))
            return TSDB_ERR_CORRUPT;
        memcpy(&m->u.series.id, b, 4);
        memcpy(&m->u.series.vtype, b + 4, 4);
        if (m->u.series.vtype > TSDB_COUNTER || !series_flags_valid((int)m->u.series.vtype, m->flags))
            return TSDB_ERR_CORRUPT;
        m->u.series.sflags = (uint8_t)m->flags;
        m->u.series.name = (const char *)b + 12;
        m->u.series.name_len = nl;
        break;
    }
    case MK_STATE: {
        if (bn < 8)
            return TSDB_ERR_CORRUPT;
        uint32_t nl;
        memcpy(&nl, b + 4, 4);
        if (nl == 0 || nl > MK_SNAME_MAX || bn != 8 + pad4(nl) || !zeros(b, 8 + nl, bn) ||
            !sname_ok((const char *)b + 8, nl))
            return TSDB_ERR_CORRUPT;
        memcpy(&m->u.state.id, b, 4);
        m->u.state.name = (const char *)b + 8;
        m->u.state.name_len = nl;
        break;
    }
    case MK_NOW:
        if (bn != 8)
            return TSDB_ERR_CORRUPT;
        m->u.now.now_ms = (int64_t)get64(b);
        break;
    case MK_COLD:
        if ((m->flags & ~MK_COLD_SUMMARY) != 0)
            return TSDB_ERR_CORRUPT;
        rc = decode_cold(b, bn, &m->u.cold);
        if (rc == 0 && (m->flags & MK_COLD_SUMMARY)) {
            const mk_cold *c = &m->u.cold;
            if (c->nobjs != 0 || c->nretired != 0 || c->nfiles == 0 || c->stripe_version != 0)
                return TSDB_ERR_CORRUPT;
            size_t fp = 0;
            mk_file mf;
            while (mk_cold_file_next(c, &fp, &mf)) {
                if (mf.kind != MK_FILE_Y)
                    return TSDB_ERR_CORRUPT;
            }
        }
        break;
    case MK_GC:
        rc = decode_gc(b, bn, &m->u.gc);
        break;
    case MK_DIGEST:
        rc = decode_digest(b, bn, &m->u.digest);
        break;
    case MK_UNSETTLE:
        rc = decode_unsettle(b, bn, &m->u.unsettle);
        break;
    case MK_DROP_OBJ:
        rc = decode_drop_obj(b, bn, &m->u.drop_obj);
        break;
    case MK_SESSION:
        if (bn != 24 || m->flags != 0)
            return TSDB_ERR_CORRUPT;
        memcpy(m->u.session.session, b, 16);
        m->u.session.seq = get64(b + 16);
        if (m->u.session.seq == 0)
            return TSDB_ERR_CORRUPT;
        break;
    case MK_LOSSY:
        if (m->flags == 0 || m->flags == MK_LOSSY_FILTER) {
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            if (bn != (is_flt ? 40u : 32u))
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = load32(b);
            m->u.lossy.mode = b[4];
            m->u.lossy.exp = (int8_t)b[5];
            memcpy(&m->u.lossy.rec_flags, b + 6, 2);
            m->u.lossy.from_ts = (int64_t)get64(b + 8);
            memcpy(&m->u.lossy.band, b + 16, 8);
            m->u.lossy.record_off = get64(b + 24);
            m->u.lossy.max_gap_ms = is_flt ? (int64_t)get64(b + 32) : 0;
            m->u.lossy.is_filter = is_flt ? 1 : 0;
            if ((m->u.lossy.rec_flags & ~1u) != 0 ||
                (is_flt && m->u.lossy.mode != 5 && m->u.lossy.mode != 6) ||
                !lossy_entry_fields_ok(m->u.lossy.mode, m->u.lossy.exp, m->u.lossy.band, m->u.lossy.max_gap_ms, is_flt))
                return TSDB_ERR_CORRUPT;
        } else if (m->flags == MK_LOSSY_CREATE || m->flags == (MK_LOSSY_CREATE | MK_LOSSY_FILTER)) {
            /* Fixed header (28 bytes): u32 series, u32 vtype, u8 sflags, u8[3] 0, u64 record_off, u32 nhist,
             * u32 name_len; then name[pad4(name_len)] + nhist * (24 or 32 if MK_LOSSY_FILTER) bytes. */
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            size_t esz = is_flt ? MK_LOSSY_FILTER_HIST_ENTRY : MK_LOSSY_HIST_ENTRY;
            if (bn < 28 || !zeros(b, 9, 12))
                return TSDB_ERR_CORRUPT;
            uint32_t sid = load32(b);
            uint32_t vt = load32(b + 4);
            uint8_t sfl = b[8];
            uint64_t roff = get64(b + 12);
            uint32_t nh = load32(b + 20);
            uint32_t nl = load32(b + 24);
            if ((vt != TSDB_FLOAT32 && vt != TSDB_FLOAT64) || !series_flags_valid((int)vt, sfl) ||
                nh == 0 || nh > MK_LOSSY_HIST_MAX || nl == 0 || nl > MK_SNAME_MAX)
                return TSDB_ERR_CORRUPT;
            size_t h_off = 28 + pad4(nl);
            size_t want_bn = h_off + (size_t)nh * esz;
            if (bn != want_bn || !zeros(b, 28 + nl, h_off) || !sname_ok((const char *)b + 28, nl))
                return TSDB_ERR_CORRUPT;
            int64_t prev_ft = INT64_MIN;
            bool saw_flt = false;
            for (uint32_t i = 0; i < nh; i++) {
                const uint8_t *ep = b + h_off + (size_t)i * esz;
                if (!zeros(ep, 2, 8))
                    return TSDB_ERR_CORRUPT;
                uint8_t em;
                int8_t ee;
                int64_t ft, mg = 0;
                double eb;
                if (is_flt)
                    mk_lossy_fhist_get(b + h_off, i, &em, &ee, &ft, &eb, &mg);
                else
                    mk_lossy_hist_get(b + h_off, i, &em, &ee, &ft, &eb);
                if (!lossy_entry_fields_ok(em, ee, eb, mg, is_flt) || ft == INT64_MAX || (i > 0 && ft <= prev_ft))
                    return TSDB_ERR_CORRUPT;
                if (em == 5 || em == 6)
                    saw_flt = true;
                prev_ft = ft;
            }
            if (is_flt && !saw_flt)
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = sid;
            m->u.lossy.vtype = vt;
            m->u.lossy.sflags = sfl;
            m->u.lossy.record_off = roff;
            m->u.lossy.nhist = nh;
            m->u.lossy.name = (const char *)b + 28;
            m->u.lossy.name_len = nl;
            m->u.lossy.hist = b + h_off;
            m->u.lossy.is_filter = is_flt ? 1 : 0;
        } else if (m->flags == MK_LOSSY_RULE || m->flags == (MK_LOSSY_RULE | MK_LOSSY_FILTER)) {
            /* Fixed header (48 bytes, or 56 with MK_LOSSY_FILTER):
             *   u32 first_id, u8 mode, i8 exp, u16 sel_kind,
             *   u16 rule_flags, u16 0, u32 pat_len,
             *   i64 from_ts, f64 band, u64 rule_id, u64 record_off,
             *   [i64 max_gap_ms if MK_LOSSY_FILTER],
             *   then pat[pad4(pat_len)] (zero-padded). */
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            size_t hdr_sz = is_flt ? 56u : 48u;
            if (bn < hdr_sz || !zeros(b, 10, 12))
                return TSDB_ERR_CORRUPT;
            uint32_t first_id = load32(b);
            uint8_t em = b[4];
            int8_t ee = (int8_t)b[5];
            uint16_t sk = get16(b + 6);
            uint16_t rfl = get16(b + 8);
            uint32_t pl = load32(b + 12);
            int64_t ft = (int64_t)get64(b + 16);
            double eb;
            memcpy(&eb, b + 24, 8);
            uint64_t rid = get64(b + 32);
            uint64_t roff = get64(b + 40);
            int64_t mg = is_flt ? (int64_t)get64(b + 48) : 0;
            if (sk > 3 || (rfl & ~1u) != 0 || rid == 0 || ft == INT64_MAX || pl >= MK_LOSSY_RULE_PAT_MAX ||
                (sk == 0 ? pl != 0 : pl == 0) || (is_flt && em != 5 && em != 6) ||
                !lossy_entry_fields_ok(em, ee, eb, mg, is_flt))
                return TSDB_ERR_CORRUPT;
            size_t want_bn = hdr_sz + pad4(pl);
            if (bn != want_bn || !zeros(b, hdr_sz + pl, want_bn) || (pl > 0 && memchr(b + hdr_sz, 0, pl) != NULL))
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = first_id;
            m->u.lossy.mode = em;
            m->u.lossy.exp = ee;
            m->u.lossy.sel_kind = sk;
            m->u.lossy.rule_flags = rfl;
            m->u.lossy.from_ts = ft;
            m->u.lossy.band = eb;
            m->u.lossy.max_gap_ms = mg;
            m->u.lossy.rule_id = rid;
            m->u.lossy.record_off = roff;
            m->u.lossy.name = pl ? (const char *)b + hdr_sz : NULL;
            m->u.lossy.name_len = pl;
            m->u.lossy.is_filter = is_flt ? 1 : 0;
        } else if (m->flags == MK_LOSSY_RULE_DROP || m->flags == (MK_LOSSY_RULE_DROP | MK_LOSSY_SUMMARY)) {
            /* Fixed 24 bytes: u32 end_id, u32 0, u64 rule_id, u64 record_off. */
            if (bn != 24 || !zeros(b, 4, 8))
                return TSDB_ERR_CORRUPT;
            uint32_t end_id = load32(b);
            uint64_t rid = get64(b + 8);
            uint64_t roff = get64(b + 16);
            if (rid == 0)
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = end_id;
            m->u.lossy.rule_id = rid;
            m->u.lossy.record_off = roff;
        } else if (m->flags == MK_LOSSY_SUMMARY) {
            /* Fixed 32 bytes: u32 series, u32 0, i64 summarize_after_ms, i64 interval_ms, u64 record_off. */
            if (bn != 32 || !zeros(b, 4, 8))
                return TSDB_ERR_CORRUPT;
            uint32_t sid = load32(b);
            int64_t after = (int64_t)get64(b + 8);
            int64_t iv = (int64_t)get64(b + 16);
            uint64_t roff = get64(b + 24);
            if (after < 0 || iv < 0 || (after == 0 && iv != 0) || (after > 0 && iv == 0))
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = sid;
            m->u.lossy.summarize_after_ms = after;
            m->u.lossy.interval_ms = iv;
            m->u.lossy.record_off = roff;
        } else if (m->flags == (MK_LOSSY_RULE | MK_LOSSY_SUMMARY)) {
            /* Fixed 48 bytes + pad4(pat_len): u32 first_id, u16 sel_kind, u16 rule_flags, u32 pat_len, u32 0,
             * i64 summarize_after_ms, i64 interval_ms, u64 rule_id, u64 record_off, then pat[pad4(pat_len)]. */
            if (bn < 48 || !zeros(b, 12, 16))
                return TSDB_ERR_CORRUPT;
            uint32_t first_id = load32(b);
            uint16_t sk = get16(b + 4);
            uint16_t rfl = get16(b + 6);
            uint32_t pl = load32(b + 8);
            int64_t after = (int64_t)get64(b + 16);
            int64_t iv = (int64_t)get64(b + 24);
            uint64_t rid = get64(b + 32);
            uint64_t roff = get64(b + 40);
            if (sk > 3 || (rfl & ~1u) != 0 || rid == 0 || pl >= MK_LOSSY_RULE_PAT_MAX ||
                (sk == 0 ? pl != 0 : pl == 0) || after < 0 || iv < 0 || (after == 0 && iv != 0) ||
                (after > 0 && iv == 0))
                return TSDB_ERR_CORRUPT;
            size_t want_bn = 48 + pad4(pl);
            if (bn != want_bn || !zeros(b, 48 + pl, want_bn) || (pl > 0 && memchr(b + 48, 0, pl) != NULL))
                return TSDB_ERR_CORRUPT;
            m->u.lossy.series = first_id;
            m->u.lossy.sel_kind = sk;
            m->u.lossy.rule_flags = rfl;
            m->u.lossy.summarize_after_ms = after;
            m->u.lossy.interval_ms = iv;
            m->u.lossy.rule_id = rid;
            m->u.lossy.record_off = roff;
            m->u.lossy.name = pl ? (const char *)b + 48 : NULL;
            m->u.lossy.name_len = pl;
        } else {
            return TSDB_ERR_CORRUPT;
        }
        break;
    default:
        break; /* reserved and unknown types: the body is theirs */
    }
    if (rc != 0)
        return rc;
    uint32_t want = mk_span(m);
    if (m->span == 0 || (defined(m->type) && m->span != want))
        return TSDB_ERR_CORRUPT;
    return 0;
}

int mk_encode(const mk *m, uint8_t **out, size_t *len)
{
    *out = NULL;
    size_t bn;
    switch (m->type) {
    case MK_COMMIT: {
        const mk_commit *c = &m->u.commit;
        if (c->keys_form > MK_KEYS_TABLE || (c->keys_form == MK_KEYS_TABLE && !c->table) ||
            (c->files_len && !c->files))
            return TSDB_ERR_INVALID;
        size_t sbytes = 0;
        if (m->flags & MKC_SESSION) {
            if (c->nsessions == 0 || c->nsessions > MK_SESSIONS_MAX || !c->sessions)
                return TSDB_ERR_INVALID;
            sbytes = 4 + (size_t)c->nsessions * 24;
        }
        bn = COMMIT_FIXED + (c->keys_form == MK_KEYS_RANGE ? 24 : c->keys_form == MK_KEYS_TABLE ? (size_t)MK_BUCKETS * 16 : 0) +
             c->files_len + sbytes;
        break;
    }
    case MK_DROP:
        bn = 32;
        break;
    case MK_RETENTION:
        bn = 24;
        break;
    case MK_EPOCH:
        if (m->u.epoch.owner_len > MK_NAME_MAX || (m->u.epoch.owner_len && !m->u.epoch.owner))
            return TSDB_ERR_INVALID;
        bn = 12 + pad4(m->u.epoch.owner_len);
        break;
    case MK_FEED_SLOT: {
        const mk_feed_slot *fs = &m->u.fslot;
        if (m->flags != 0 || fs->op < MK_FSLOT_CREATE || fs->op > MK_FSLOT_DROP || (fs->sflags & ~7u) != 0 ||
            fs->slot_id == 0 || fs->name_len == 0 || fs->name_len > MK_FSLOT_NAME_MAX || !fs->name ||
            memchr(fs->name, 0, fs->name_len) != NULL ||
            fs->owner_len > MK_FSLOT_NAME_MAX || (fs->owner_len && (!fs->owner || memchr(fs->owner, 0, fs->owner_len) != NULL)) ||
            fs->nvols > MK_FSLOT_VOLS_MAX || (fs->nvols && !fs->vols) || (fs->op != MK_FSLOT_CREATE && fs->nvols != 0) ||
            fs->max_age_s < 0 || fs->max_age_s > INT64_MAX / 1000LL ||
            (fs->op == MK_FSLOT_INVALIDATE ? (fs->reason < 1 || fs->reason > 3) : fs->reason != 0))
            return TSDB_ERR_INVALID;
        bn = FSLOT_FIXED + (size_t)fs->nvols * 4 + pad4((size_t)fs->name_len + (size_t)fs->owner_len);
        break;
    }
    case MK_CLASS:
        if (m->u.cls.cls >= PART_CLASSES)
            return TSDB_ERR_INVALID;
        bn = 24;
        break;
    case MK_SERIES:
        if (m->u.series.name_len == 0 || m->u.series.name_len > MK_SNAME_MAX || !m->u.series.name)
            return TSDB_ERR_INVALID;
        bn = 12 + pad4(m->u.series.name_len);
        break;
    case MK_STATE:
        if (m->u.state.name_len == 0 || m->u.state.name_len > MK_SNAME_MAX || !m->u.state.name)
            return TSDB_ERR_INVALID;
        bn = 8 + pad4(m->u.state.name_len);
        break;
    case MK_NOW:
        bn = 8;
        break;
    case MK_COLD: {
        const mk_cold *c = &m->u.cold;
        if ((m->flags & ~MK_COLD_SUMMARY) != 0 || !counts_ok(c->nobjs, c->nfiles, c->nretired) ||
            (c->objs_len && !c->objs) || (c->files_len && !c->files) || (c->nretired && !c->retired) ||
            c->objs_len > ((size_t)1 << 27) || c->files_len > ((size_t)1 << 27))
            return TSDB_ERR_INVALID;
        if ((m->flags & MK_COLD_SUMMARY)) {
            if (c->nobjs != 0 || c->nretired != 0 || c->nfiles == 0 || c->stripe_version != 0)
                return TSDB_ERR_INVALID;
            size_t fp = 0;
            uint32_t nf = 0;
            mk_file mf;
            while (fp < c->files_len) {
                size_t sz = file_parse(c->files + fp, c->files_len - fp, &mf, true);
                if (sz == 0 || mf.kind != MK_FILE_Y)
                    return TSDB_ERR_INVALID;
                fp += sz;
                nf++;
            }
            if (nf != c->nfiles)
                return TSDB_ERR_INVALID;
        }
        bn = COLD_FIXED + c->objs_len + c->files_len + (size_t)c->nretired * MK_OID;
        break;
    }
    case MK_GC:
        if (m->u.gc.reason == MK_GC_RELEASE || m->u.gc.reason == MK_GC_RELEASE_DONE) {
            if (m->u.gc.noids != 0 || m->u.gc.rel_pos >= MK_REL_POS_MAX || m->u.gc.rel_node == 0 ||
                m->u.gc.rel_ver == 0)
                return TSDB_ERR_INVALID;
            bn = GC_RELEASE_LEN;
        } else {
            if (!counts_ok(m->u.gc.noids, 0, 0) || (m->u.gc.noids && !m->u.gc.oids))
                return TSDB_ERR_INVALID;
            bn = GC_FIXED + (size_t)m->u.gc.noids * MK_OID;
        }
        break;
    case MK_DIGEST:
        if (!counts_ok(m->u.digest.noids, 0, 0) || (m->u.digest.noids && !m->u.digest.oids))
            return TSDB_ERR_INVALID;
        bn = DIGEST_FIXED + (size_t)m->u.digest.noids * MK_OID;
        break;
    case MK_UNSETTLE:
        if (m->u.unsettle.noids == 0 || !counts_ok(m->u.unsettle.noids, 0, 0) || !m->u.unsettle.oids)
            return TSDB_ERR_INVALID;
        bn = UNSETTLE_FIXED + (size_t)m->u.unsettle.noids * MK_OID;
        break;
    case MK_DROP_OBJ:
        if (m->u.drop_obj.noids == 0 || !counts_ok(m->u.drop_obj.noids, 0, 0) || !m->u.drop_obj.oids)
            return TSDB_ERR_INVALID;
        bn = DROP_OBJ_FIXED + (size_t)m->u.drop_obj.noids * MK_OID;
        break;
    case MK_SESSION:
        if (m->flags != 0 || m->u.session.seq == 0)
            return TSDB_ERR_INVALID;
        bn = 24;
        break;
    case MK_LOSSY:
        if (m->flags == 0 || m->flags == MK_LOSSY_FILTER) {
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            if ((is_flt ? (m->u.lossy.mode != 5 && m->u.lossy.mode != 6) : (m->u.lossy.mode > 4)) ||
                (m->u.lossy.rec_flags & ~1u) != 0)
                return TSDB_ERR_INVALID;
            bn = is_flt ? 40u : 32u;
        } else if (m->flags == MK_LOSSY_CREATE || m->flags == (MK_LOSSY_CREATE | MK_LOSSY_FILTER)) {
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            size_t esz = is_flt ? MK_LOSSY_FILTER_HIST_ENTRY : MK_LOSSY_HIST_ENTRY;
            if (m->u.lossy.nhist == 0 || m->u.lossy.nhist > MK_LOSSY_HIST_MAX || !m->u.lossy.hist ||
                m->u.lossy.name_len == 0 || m->u.lossy.name_len > MK_SNAME_MAX || !m->u.lossy.name)
                return TSDB_ERR_INVALID;
            bn = 28 + pad4(m->u.lossy.name_len) + (size_t)m->u.lossy.nhist * esz;
        } else if (m->flags == MK_LOSSY_RULE || m->flags == (MK_LOSSY_RULE | MK_LOSSY_FILTER)) {
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            if ((is_flt ? (m->u.lossy.mode != 5 && m->u.lossy.mode != 6) : (m->u.lossy.mode > 4)) ||
                m->u.lossy.sel_kind > 3 || (m->u.lossy.rule_flags & ~1u) != 0 ||
                m->u.lossy.rule_id == 0 || m->u.lossy.from_ts == INT64_MAX ||
                m->u.lossy.name_len >= MK_LOSSY_RULE_PAT_MAX ||
                (m->u.lossy.sel_kind == 0 ? m->u.lossy.name_len != 0
                                          : (m->u.lossy.name_len == 0 || !m->u.lossy.name)))
                return TSDB_ERR_INVALID;
            bn = (is_flt ? 56u : 48u) + pad4(m->u.lossy.name_len);
        } else if (m->flags == MK_LOSSY_RULE_DROP || m->flags == (MK_LOSSY_RULE_DROP | MK_LOSSY_SUMMARY)) {
            if (m->u.lossy.rule_id == 0)
                return TSDB_ERR_INVALID;
            bn = 24;
        } else if (m->flags == MK_LOSSY_SUMMARY) {
            if (m->u.lossy.summarize_after_ms < 0 || m->u.lossy.interval_ms < 0 ||
                (m->u.lossy.summarize_after_ms == 0 && m->u.lossy.interval_ms != 0) ||
                (m->u.lossy.summarize_after_ms > 0 && m->u.lossy.interval_ms == 0))
                return TSDB_ERR_INVALID;
            bn = 32;
        } else if (m->flags == (MK_LOSSY_RULE | MK_LOSSY_SUMMARY)) {
            if (m->u.lossy.sel_kind > 3 || (m->u.lossy.rule_flags & ~1u) != 0 || m->u.lossy.rule_id == 0 ||
                m->u.lossy.name_len >= MK_LOSSY_RULE_PAT_MAX ||
                (m->u.lossy.sel_kind == 0 ? m->u.lossy.name_len != 0
                                          : (m->u.lossy.name_len == 0 || !m->u.lossy.name)) ||
                m->u.lossy.summarize_after_ms < 0 || m->u.lossy.interval_ms < 0 ||
                (m->u.lossy.summarize_after_ms == 0 && m->u.lossy.interval_ms != 0) ||
                (m->u.lossy.summarize_after_ms > 0 && m->u.lossy.interval_ms == 0))
                return TSDB_ERR_INVALID;
            bn = 48 + pad4(m->u.lossy.name_len);
        } else {
            return TSDB_ERR_INVALID;
        }
        break;
    default:
        bn = m->body_len;
        if (bn % 4 != 0 || (bn && !m->body))
            return TSDB_ERR_INVALID;
        break;
    }
    if (bn > ((size_t)1 << 27) - MK_HDR)
        return TSDB_ERR_INVALID;
    uint8_t *p = calloc(1, MK_HDR + bn);
    if (!p)
        return TSDB_ERR_NOMEM;
    uint32_t span = defined(m->type) ? mk_span(m) : m->span; /* the defined types' span is a function of them */
    uint16_t mflags = m->type == MK_SERIES ? (uint16_t)(m->flags | m->u.series.sflags) : m->flags;
    put16(p, m->type);
    put16(p + 2, mflags);
    memcpy(p + 4, &span, 4);
    uint8_t *b = p + MK_HDR;
    switch (m->type) {
    case MK_COMMIT: {
        const mk_commit *c = &m->u.commit;
        b[0] = c->op;
        b[1] = c->keys_form;
        put16(b + 2, (uint16_t)c->nfiles);
        put64(b + 8, c->flush_through);
        put64(b + 16, c->rows);
        put64(b + 24, c->events);
        put64(b + 32, c->reserve);
        size_t pos = COMMIT_FIXED;
        if (c->keys_form == MK_KEYS_RANGE) {
            memcpy(b + pos, &c->series, 4);
            put64(b + pos + 8, (uint64_t)c->lo);
            put64(b + pos + 16, (uint64_t)c->hi);
            pos += 24;
        } else if (c->keys_form == MK_KEYS_TABLE) {
            memcpy(b + pos, c->table, (size_t)MK_BUCKETS * 16);
            pos += (size_t)MK_BUCKETS * 16;
        }
        if (c->files_len)
            memcpy(b + pos, c->files, c->files_len);
        pos += c->files_len;
        if (m->flags & MKC_SESSION) {
            put16(b + pos, c->nsessions);
            memcpy(b + pos + 4, c->sessions, (size_t)c->nsessions * 24);
        }
        break;
    }
    case MK_DROP:
        put64(b, m->u.drop.wm_gen);
        put64(b + 8, (uint64_t)m->u.drop.dropped_before);
        put64(b + 16, m->u.drop.block);
        put64(b + 24, (uint64_t)m->u.drop.partition);
        break;
    case MK_RETENTION:
        memcpy(b, &m->u.retention.series, 4);
        put64(b + 8, (uint64_t)m->u.retention.limit_ms);
        put64(b + 16, m->u.retention.record_off);
        break;
    case MK_EPOCH:
        put64(b, m->u.epoch.epoch);
        memcpy(b + 8, &m->u.epoch.owner_len, 4);
        if (m->u.epoch.owner_len)
            memcpy(b + 12, m->u.epoch.owner, m->u.epoch.owner_len);
        break;
    case MK_FEED_SLOT: {
        const mk_feed_slot *fs = &m->u.fslot;
        b[0] = fs->op;
        b[1] = fs->reason;
        put16(b + 2, fs->sflags);
        put16(b + 4, fs->name_len);
        put16(b + 6, fs->owner_len);
        put64(b + 8, fs->slot_id);
        put64(b + 16, fs->event);
        store32(b + 24, fs->check);
        store32(b + 28, fs->nvols);
        put64(b + 32, (uint64_t)fs->max_age_s);
        put64(b + 40, fs->max_bytes);
        put64(b + 48, fs->feed_id);
        size_t pos = FSLOT_FIXED;
        if (fs->nvols) {
            memcpy(b + pos, fs->vols, (size_t)fs->nvols * 4);
            pos += (size_t)fs->nvols * 4;
        }
        memcpy(b + pos, fs->name, fs->name_len);
        pos += fs->name_len;
        if (fs->owner_len)
            memcpy(b + pos, fs->owner, fs->owner_len);
        break;
    }
    case MK_CLASS:
        memcpy(b, &m->u.cls.series, 4);
        memcpy(b + 4, &m->u.cls.cls, 4);
        put64(b + 8, (uint64_t)m->u.cls.at);
        put64(b + 16, m->u.cls.record_off);
        break;
    case MK_SERIES:
        memcpy(b, &m->u.series.id, 4);
        memcpy(b + 4, &m->u.series.vtype, 4);
        memcpy(b + 8, &m->u.series.name_len, 4);
        memcpy(b + 12, m->u.series.name, m->u.series.name_len);
        break;
    case MK_STATE:
        memcpy(b, &m->u.state.id, 4);
        memcpy(b + 4, &m->u.state.name_len, 4);
        memcpy(b + 8, m->u.state.name, m->u.state.name_len);
        break;
    case MK_NOW:
        put64(b, (uint64_t)m->u.now.now_ms);
        break;
    case MK_COLD: {
        const mk_cold *c = &m->u.cold;
        put64(b, c->z);
        put64(b + 8, c->flush_through);
        put64(b + 16, c->stripe_version);
        put64(b + 24, (uint64_t)c->key);
        memcpy(b + 32, &c->nobjs, 4);
        memcpy(b + 36, &c->nfiles, 4);
        memcpy(b + 40, &c->nretired, 4);
        size_t pos = COLD_FIXED;
        if (c->objs_len)
            memcpy(b + pos, c->objs, c->objs_len);
        pos += c->objs_len;
        if (c->files_len)
            memcpy(b + pos, c->files, c->files_len);
        pos += c->files_len;
        if (c->nretired)
            memcpy(b + pos, c->retired, (size_t)c->nretired * MK_OID);
        break;
    }
    case MK_GC:
        memcpy(b, &m->u.gc.reason, 4);
        memcpy(b + 4, &m->u.gc.noids, 4);
        if (m->u.gc.reason == MK_GC_RELEASE || m->u.gc.reason == MK_GC_RELEASE_DONE) {
            memcpy(b + 8, &m->u.gc.rel_vol, 4);
            memcpy(b + 12, &m->u.gc.rel_pos, 4);
            memcpy(b + 16, &m->u.gc.rel_node, 4);
            put64(b + 24, m->u.gc.rel_ver);
        } else if (m->u.gc.noids) {
            memcpy(b + GC_FIXED, m->u.gc.oids, (size_t)m->u.gc.noids * MK_OID);
        }
        break;
    case MK_DIGEST: {
        const mk_digest *d = &m->u.digest;
        put64(b, (uint64_t)d->key);
        put64(b + 8, d->z);
        put64(b + 16, d->rows);
        put64(b + 24, d->series);
        put64(b + 32, d->xxh64);
        put64(b + 40, (uint64_t)d->now_ms);
        memcpy(b + 48, &d->noids, 4);
        if (d->noids)
            memcpy(b + DIGEST_FIXED, d->oids, (size_t)d->noids * MK_OID);
        break;
    }
    case MK_UNSETTLE: {
        const mk_unsettle *u = &m->u.unsettle;
        put64(b, (uint64_t)u->key);
        memcpy(b + 8, &u->noids, 4);
        if (u->noids)
            memcpy(b + UNSETTLE_FIXED, u->oids, (size_t)u->noids * MK_OID);
        break;
    }
    case MK_DROP_OBJ: {
        const mk_drop_obj *d = &m->u.drop_obj;
        memcpy(b, &d->noids, 4);
        if (d->noids)
            memcpy(b + DROP_OBJ_FIXED, d->oids, (size_t)d->noids * MK_OID);
        break;
    }
    case MK_SESSION:
        memcpy(b, m->u.session.session, 16);
        put64(b + 16, m->u.session.seq);
        break;
    case MK_LOSSY:
        if (m->flags == 0 || m->flags == MK_LOSSY_FILTER) {
            store32(b, m->u.lossy.series);
            b[4] = m->u.lossy.mode;
            b[5] = (uint8_t)m->u.lossy.exp;
            memcpy(b + 6, &m->u.lossy.rec_flags, 2);
            put64(b + 8, (uint64_t)m->u.lossy.from_ts);
            memcpy(b + 16, &m->u.lossy.band, 8);
            put64(b + 24, m->u.lossy.record_off);
            if (m->flags & MK_LOSSY_FILTER)
                put64(b + 32, (uint64_t)m->u.lossy.max_gap_ms);
        } else if (m->flags == MK_LOSSY_CREATE || m->flags == (MK_LOSSY_CREATE | MK_LOSSY_FILTER)) {
            size_t esz = (m->flags & MK_LOSSY_FILTER) ? MK_LOSSY_FILTER_HIST_ENTRY : MK_LOSSY_HIST_ENTRY;
            store32(b, m->u.lossy.series);
            store32(b + 4, m->u.lossy.vtype);
            b[8] = m->u.lossy.sflags;
            put64(b + 12, m->u.lossy.record_off);
            store32(b + 20, m->u.lossy.nhist);
            store32(b + 24, m->u.lossy.name_len);
            memcpy(b + 28, m->u.lossy.name, m->u.lossy.name_len);
            size_t h_off = 28 + pad4(m->u.lossy.name_len);
            memcpy(b + h_off, m->u.lossy.hist, (size_t)m->u.lossy.nhist * esz);
        } else if (m->flags == MK_LOSSY_RULE || m->flags == (MK_LOSSY_RULE | MK_LOSSY_FILTER)) {
            bool is_flt = (m->flags & MK_LOSSY_FILTER) != 0;
            size_t hdr_sz = is_flt ? 56u : 48u;
            store32(b, m->u.lossy.series);
            b[4] = m->u.lossy.mode;
            b[5] = (uint8_t)m->u.lossy.exp;
            put16(b + 6, m->u.lossy.sel_kind);
            put16(b + 8, m->u.lossy.rule_flags);
            store32(b + 12, m->u.lossy.name_len);
            put64(b + 16, (uint64_t)m->u.lossy.from_ts);
            memcpy(b + 24, &m->u.lossy.band, 8);
            put64(b + 32, m->u.lossy.rule_id);
            put64(b + 40, m->u.lossy.record_off);
            if (is_flt)
                put64(b + 48, (uint64_t)m->u.lossy.max_gap_ms);
            if (m->u.lossy.name_len)
                memcpy(b + hdr_sz, m->u.lossy.name, m->u.lossy.name_len);
        } else if (m->flags == MK_LOSSY_SUMMARY) {
            store32(b, m->u.lossy.series);
            put64(b + 8, (uint64_t)m->u.lossy.summarize_after_ms);
            put64(b + 16, (uint64_t)m->u.lossy.interval_ms);
            put64(b + 24, m->u.lossy.record_off);
        } else if (m->flags == (MK_LOSSY_RULE | MK_LOSSY_SUMMARY)) {
            store32(b, m->u.lossy.series);
            put16(b + 4, m->u.lossy.sel_kind);
            put16(b + 6, m->u.lossy.rule_flags);
            store32(b + 8, m->u.lossy.name_len);
            put64(b + 16, (uint64_t)m->u.lossy.summarize_after_ms);
            put64(b + 24, (uint64_t)m->u.lossy.interval_ms);
            put64(b + 32, m->u.lossy.rule_id);
            put64(b + 40, m->u.lossy.record_off);
            if (m->u.lossy.name_len)
                memcpy(b + 48, m->u.lossy.name, m->u.lossy.name_len);
        } else {
            store32(b, m->u.lossy.series);
            put64(b + 8, m->u.lossy.rule_id);
            put64(b + 16, m->u.lossy.record_off);
        }
        break;
    default:
        if (bn)
            memcpy(b, m->body, bn);
        break;
    }
    mk back; /* what the decoder refuses, the encoder does not write */
    if (mk_decode(p, MK_HDR + bn, &back) != 0) {
        free(p);
        return TSDB_ERR_INVALID;
    }
    *out = p;
    *len = MK_HDR + bn;
    return 0;
}
