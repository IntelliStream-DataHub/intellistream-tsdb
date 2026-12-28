/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Part files: immutable, sorted by (series, ts), written once and mmap'd.
 *
 *   header (48 bytes) | ts block, value block, ... per granule | pad to 8 |
 *   granule index (bit-packed, gindex.c; index_len bytes, a multiple of 8) | [tombstones] | footer (64 bytes)
 *
 * The tombstone trailer (24 bytes per range tombstone, then u32 count and u32
 * TOMB_MAGIC) is there only in parts that hold deletes, so every other part is
 * byte for byte what it was before deletes existed; a binary that predates
 * them rejects a part with a trailer at open (its size check), it never reads
 * one as if nothing were deleted. A part may hold tombstones and no granules.
 *
 * A granule holds rows of one series; its value block is coded for the
 * series' type and its index entry carries the statistics of its known
 * values. The header also records the newest WAL segment whose rows the part
 * holds. One hash in the footer covers the header, the index and the footer,
 * so a damaged wal_seq, row count or time range is caught at open like a
 * damaged index; each granule's blocks have a checksum of their own. The index
 * is read where it lies in the mapping, never copied (gindex.c).
 * A part is written to tmp_*.part, fsync'd, and renamed to its final name
 * p<partition>_<min_block>_<max_block>_<level>.part, which makes it visible.
 */
#include "internal.h"
#include "ondisk.h"
#include "busguard.h"
#include "fpmode.h"
#include "eccache.h"
#include "ecgc.h"
#include "ecpart.h"
#include "ecswap.h"
#include "ppos.h"
#include "scrub.h"

#include <dirent.h>
#include <stddef.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#define PART_MAGIC "TSDBPART"
#define PART_END_MAGIC "TSDBEND1"
#define PW_FLUSH_BYTES (4u << 20)
#define TOMB_MAGIC 0x424d4f54u /* "TOMB" */

static int write_all(int fd, const void *buf, size_t len)
{
    const uint8_t *p = buf;
    while (len) {
        ssize_t r = write(fd, p, len);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        p += r;
        len -= (size_t)r;
    }
    return 0;
}

/* ---------------------------------------------------------------- reader */

/* Covers everything open trusts besides the granule blocks: chained over three pieces. */
/* The trailer is hashed only when present: parts without tombstones keep their hash. */
static uint64_t part_hash(const part_header *h, size_t hlen, const void *index, size_t len, const void *trailer,
                          size_t tlen, const part_footer *f)
{
    uint64_t x = xxh64(h, hlen, 0);
    x = xxh64(index, len, x);
    if (tlen)
        x = xxh64(trailer, tlen, x);
    return xxh64(f, offsetof(part_footer, index_hash), x);
}

/* Tombstones of the trailer [buf, buf + tlen): checked like the index, since they hide rows. */
static bool trailer_parse(const uint8_t *buf, size_t tlen, const tomb **t, uint32_t *n)
{
    *t = NULL;
    *n = 0;
    if (tlen == 0)
        return true;
    uint32_t cnt, magic;
    if (tlen < 8 || (uintptr_t)buf % _Alignof(tomb) != 0) /* read in place as tombs; part_open checks it too */
        return false;
    memcpy(&cnt, buf + tlen - 8, 4);
    memcpy(&magic, buf + tlen - 4, 4);
    if (magic != TOMB_MAGIC || cnt == 0 || (uint64_t)cnt * sizeof(tomb) + 8 != tlen)
        return false;
    const tomb *x = (const tomb *)buf;
    for (uint32_t i = 0; i < cnt; i++) {
        if (x[i].start >= x[i].end)
            return false;
        if (i && (x[i].series < x[i - 1].series || (x[i].series == x[i - 1].series && x[i].start < x[i - 1].end)))
            return false;
    }
    *t = x;
    *n = cnt;
    return true;
}

int part_open(int dirfd, const char *name, bool pin, part **out)
{
    return part_open_as(dirfd, name, name, pin, out);
}

/* Whether the index, tombstones, header and footer in the mapping still hash to what the open checked. A part read
 * in place (without pin_index) can be damaged after the open; a merge copies granule statistics from the index
 * verbatim and would write them under a fresh hash, so it checks first (about 0.3% of the part's bytes). */
static int index_intact_g(void *arg)
{
    const part *p = arg;
    if (p->ec)
        return ec_index_intact(p); /* its own index and record (R7) */
    return part_map_intact(p);
}

/* Guarded (busguard.h): a hash over map bytes into locals, no lock, no allocation; a fault is "not intact", the part
 * marked damaged. Called under db->lock by the retention check, which the jump never unwinds. */
bool part_index_intact(const part *p)
{
    return bg_run(p, "index check", index_intact_g, (void *)p) == 1;
}

/* A part's tombstones are read by every query, latest lookup, table fold, merge and digest that meets the part, and
 * often before anything else of it: a tombstone-only part (each delete, each replace) meets no guarded read at all
 * (busguard.h). Read in the map, a fault there killed the process. The open has just hashed them, so they are copied
 * here into memory the part owns (24 bytes each), as pin_index copies index and tombstones together. */
int part_own_tombs(part *p, const tomb *src)
{
    if (!p->nt || p->icopy)
        return 0;
#ifdef TSDB_TEST_HOOKS
    if (bg_test_mutant == BG_MUT_TOMBSINMAP)
        return 0;
#endif
    tomb *c = malloc((size_t)p->nt * sizeof *c);
    if (!c)
        return TSDB_ERR_NOMEM;
    memcpy(c, src, (size_t)p->nt * sizeof *c);
    p->t = c;
    p->t_owned = true;
    return 0;
}

bool part_map_intact(const part *p)
{
    if (p->icopy)
        return true; /* the copy is what was checked */
    part_header h;
    part_footer f;
    memcpy(&h, p->map, sizeof h);
    memcpy(&f, p->map + (p->map_len - sizeof f), sizeof f);
    /* the geometry of the open, not the footer's now: damaged lengths must not move the read */
    size_t ilen = (size_t)p->index_len, tlen = p->map_len - sizeof f - (size_t)p->index_off - ilen;
    const uint8_t *ib = p->map + p->index_off;
    return part_hash(&h, sizeof h, ib, ilen, ib + ilen, tlen, &f) == p->index_hash;
}

/* Before a decision that is made for good from a part's index (a merge, which writes what it read under a fresh
 * checksum; a retention drop or a class record, which take its series ids): damage since the open must not decide
 * it. A damaged part is marked once, logged once and counted in st_broken_parts; it is then left out of merges and
 * drops (which would otherwise retry it every second, starving the rest), and stays for the next open to refuse. */
void part_count_fault(eng *db, const part *p)
{
    part *w = (part *)p; /* atomic flags only */
    if (atomic_load(&w->faulted) && !atomic_exchange(&w->fault_counted, true))
        atomic_fetch_add(&db->st_broken_parts, 1);
}

bool part_checked(eng *db, part *p, const char *what)
{
    if (atomic_load(&p->damaged)) {
        part_count_fault(db, p);
        return false;
    }
    if (part_index_intact(p))
        return true;
    part_count_fault(db, p); /* the check itself faulted: marked and logged there (busguard.h) */
    if (!atomic_exchange(&p->damaged, true)) {
        fprintf(stderr, "tsdb: %s: the index of part %s no longer matches the checksum its open checked (damaged "
                        "since): the part is left as it is, out of merges and retention drops; the next open will "
                        "refuse it (restore it from a backup or snapshot)\n", what, p->name);
        atomic_fetch_add(&db->st_broken_parts, 1);
    }
    return false;
}

/* A merge could not decode a granule of p (its checksum, always checked by a merge, or its codec said so): the
 * payload is damaged, which the open does not see (it hashes the header, index and footer only) and a query without
 * verify_checksums does not either. Marked like part_checked marks index damage, so that the merge is not retried
 * every second (the part count would never fall, and inserts into the partition would wait for it: db_wait_merges),
 * logged and counted once in st_broken_parts. The mark is kept in memory only: a misdirected read can damage one
 * mapping of a healthy part, and a restart reads it again; if the damage is real, the merge marks it again. */
void part_mark_payload(eng *db, part *p, const char *what)
{
    part_count_fault(db, p);
    if (atomic_exchange(&p->damaged, true))
        return;
    fprintf(stderr, "tsdb: %s: a granule of part %s cannot be decoded (its payload is damaged, or its index no longer "
                    "matches the part): the part and its partition are left out of merges and retention drops; "
                    "queries that decode that granule fail with TSDB_ERR_CORRUPT (or, without verify_checksums, may "
                    "return wrong values); restore the part from a backup or snapshot\n", what, p->name);
    atomic_fetch_add(&db->st_broken_parts, 1);
}

/* Opens the file `file` as the part called `name` (a follower may find a part
 * under its retired_ name). pin: read the index and tombstones from a checked copy (pin_index). */
int part_open_as(int dirfd, const char *file, const char *name, bool pin, part **out)
{
    *out = NULL;
    part *p = calloc(1, sizeof *p);
    if (!p)
        return TSDB_ERR_NOMEM;
    int consumed = 0;
    if (strlen(name) >= sizeof p->name ||
        sscanf(name, "p%" SCNd64 "_%" SCNu64 "_%" SCNu64 "_%u.part%n", &p->partition, &p->min_block,
               &p->max_block, &p->level, &consumed) != 4 ||
        name[consumed] != '\0') {
        free(p);
        return TSDB_ERR_INVALID;
    }
    snprintf(p->name, sizeof p->name, "%s", name);
    p->dirfd = dirfd;

    int fd = openat(dirfd, file, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        int err = errno;
        free(p);
        return err == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        free(p);
        return TSDB_ERR_IO;
    }
    size_t size = (size_t)st.st_size;
    /* A format-8 part had a 24-byte header (no fno range / written_ms), so check for it before the 48-byte floor
     * and name the remedy (docs/compatibility.md). */
    if (size < 24 + sizeof(part_footer)) {
        close(fd);
        free(p);
        return TSDB_ERR_CORRUPT;
    }
    void *map = mmap(NULL, size, PROT_READ, MAP_SHARED, fd, 0);
    close(fd);
    if (map == MAP_FAILED) {
        free(p);
        return TSDB_ERR_IO;
    }
    p->map = map;
    p->map_len = size;
    p->created = st.st_mtime;
    p->written = st.st_mtime;

    part_header h;
    part_footer f;
    memset(&h, 0, sizeof h);
    memcpy(&h, p->map, 24); /* magic and version are in the first 12 bytes */
    memcpy(&f, p->map + (size - sizeof f), sizeof f);
    int rc = TSDB_ERR_CORRUPT;
    if (memcmp(h.magic, PART_MAGIC, 8) != 0 || memcmp(f.magic, PART_END_MAGIC, 8) != 0)
        goto fail;
    if (h.version == 8 && f.version == 8) {
        fprintf(stderr,
                "tsdb: part %s has a format-8 header, which tsdb %s no longer reads (reads format %d only): "
                "run 0.12.x (the last release that reads them) until the open reports no format-8 part, "
                "or run `tsdb DIR optimize` with it, or export with it and import here (docs/compatibility.md)\n",
                name, TSDB_VERSION, FORMAT_VERSION);
        goto fail;
    }
    if (size < sizeof(part_header) + sizeof(part_footer))
        goto fail;
    memcpy(&h, p->map, sizeof h);
    if (h.version != FORMAT_VERSION || f.version != FORMAT_VERSION || h.granule_rows == 0 ||
        h.granule_rows > MAX_GRANULE_ROWS)
        goto fail;
    p->fno_lo = h.fno_lo;
    p->fno_hi = h.fno_hi;
    p->written_ms = h.written_ms;
    if (h.fno_lo > h.fno_hi || (h.fno_lo == 0) != (h.fno_hi == 0) || h.fno_hi >= FNO_BOUND_MAX)
        goto fail;
    p->grows = h.granule_rows;
    p->wal_seq = h.wal_seq;
    /* checked without wrapping: the hash is no authentication, and a crafted index_off near 2^64 would otherwise
       make part_hash read before the mapping. The writer pads the index to a multiple of 8, so the tombstone
       trailer, read in place as tomb structs, starts 8-byte aligned; a length that is not is refused here,
       before trailer_parse touches it (gix_parse refuses it too, but runs later). */
    if (f.index_off % 8 != 0 || f.index_len % 8 != 0 || f.index_off < sizeof(part_header) ||
        f.index_off > (uint64_t)size - sizeof f || f.index_len > (uint64_t)size - sizeof f - f.index_off)
        goto fail;
    size_t ilen = (size_t)f.index_len, tlen = (size_t)((uint64_t)size - sizeof f - f.index_off - f.index_len);
    const uint8_t *ib = p->map + f.index_off;
    if (pin) {
        /* The index and the tombstones are checked here, once, and then trusted by every query. In the mapping,
           damage that reaches the file later (a misdirected write, a page misread after it was evicted) changes
           them under the readers unchecked: a granule skipped, a statistic wrong (never a read outside the mapping:
           the gix_* readers clamp). pin_index reads them from a copy instead, so the bytes checked are the bytes
           used, at about 32 to 51 bytes of memory per granule. 8 zero bytes follow it, as the footer follows them
           in the file: gix_get loads 8 bytes at a time. */
        rc = TSDB_ERR_NOMEM;
        if (!(p->icopy = malloc(ilen + tlen + 8)))
            goto fail;
        memcpy(p->icopy, ib, ilen + tlen);
        memset(p->icopy + ilen + tlen, 0, 8);
        ib = p->icopy;
        p->pinned = ilen + tlen + 8;
        rc = TSDB_ERR_CORRUPT;
    }
    if (part_hash(&h, sizeof h, ib, ilen, ib + ilen, tlen, &f) != f.index_hash || f.min_ts > f.max_ts ||
        !trailer_parse(ib + ilen, tlen, &p->t, &p->nt) || gix_parse(ib, ilen, f.ngranules, &p->ix) != 0)
        goto fail;
    if ((rc = part_own_tombs(p, p->t)) != 0)
        goto fail;
    p->ng = f.ngranules;
    p->index_off = f.index_off;
    p->index_len = f.index_len;
    p->index_hash = f.index_hash;
    p->rows = f.rows;
    p->min_ts = f.min_ts;
    p->max_ts = f.max_ts;
    atomic_init(&p->refs, 1);
    atomic_init(&p->obsolete, false);
    *out = p;
    return 0;
fail:
    munmap((void *)p->map, p->map_len);
    free(p->icopy);
    if (p->t_owned)
        free((void *)p->t);
    free(p);
    return rc;
}

void part_ref(part *p) { atomic_fetch_add_explicit(&p->refs, 1, memory_order_relaxed); }

void part_unref(part *p)
{
    if (!p || atomic_fetch_sub_explicit(&p->refs, 1, memory_order_acq_rel) != 1)
        return;
    munmap((void *)p->map, p->map_len);
    free(p->icopy);
    if (p->t_owned)
        free((void *)p->t);
    free(p->lf);
    free(p->pending);
    if (atomic_load(&p->obsolete) && !ecgc_owns_name(p)) { /* an .ec part's name goes after its chunks (r7-gc) */
        char retired[sizeof p->name + 8];
        if (p->retired)
            snprintf(retired, sizeof retired, "retired_%s", p->name);
        unlinkat(p->dirfd, p->retired ? retired : p->name, 0);
    }
    if (p->ec)
        ecgc_last_unref(p); /* R7: its object's chunks go once nothing reads them (r7-gc); frees p->ec */
    free(p);
}

__attribute__((aligned(64))) atomic_uint_fast64_t granule_checks;
#ifdef TSDB_TEST_HOOKS
__thread uint64_t *cur_granule_checks;
#endif
__attribute__((aligned(64))) atomic_uint hour_cut_min = HOUR_CUT_MIN;
void (*_Atomic index_reload_hook)(const part *p, uint32_t i, int at);

int granule_read_at(codec_ctx *c, const part *p, uint32_t i, int type, int64_t *ts, void *v, size_t cap, bool verify,
                    granule *g)
{
    gx_load(p, i, GW_LOC, g);
    if (granule_is_summary(g) || g->ts_len == 0 || g->val_len == 0)
        return TSDB_ERR_CORRUPT;
    if (p->ec)
        return ec_granule_read_at(c, p, g, i, type, ts, v, cap, verify); /* R7: the bytes come from the chunk store */
    return granule_read_map(c, p, g, type, ts, v, cap, verify);
}

int granule_read(codec_ctx *c, const part *p, const granule *g, int type, int64_t *ts, void *v, size_t cap,
                 bool verify)
{
    if (granule_is_summary(g) || g->ts_len == 0 || g->val_len == 0)
        return TSDB_ERR_CORRUPT;
    if (p->ec)
        return ec_granule_read(c, p, g, type, ts, v, cap, verify); /* R7: the bytes come from the chunk store */
    return granule_read_map(c, p, g, type, ts, v, cap, verify);
}

typedef struct gdec_arg {
    codec_ctx *c;
    const part *p;
    const granule *g;
    int type;
    int64_t *ts;
    void *v;
    size_t cap;
    bool verify;
} gdec_arg;

static int gdec_g(void *arg)
{
    const gdec_arg *a = arg;
    return granule_decode(a->c, a->p, a->g, a->p->map + a->g->off, a->type, a->ts, a->v, a->cap, a->verify);
}

/* Guarded (busguard.h): the decode writes only ts, v and the codec's scratch, whose buffers are grown (and their
 * pointers stored) before the map is read; zstd's single-shot decompression allocates nothing. A fault is
 * TSDB_ERR_IO for this read, the part marked. */
int granule_read_map(codec_ctx *c, const part *p, const granule *g, int type, int64_t *ts, void *v, size_t cap,
                     bool verify)
{
    if (granule_is_summary(g) || g->ts_len == 0 || g->val_len == 0)
        return TSDB_ERR_CORRUPT;
    uint64_t len = (uint64_t)g->ts_len + g->val_len;
    if (g->off < sizeof(part_header) || g->off > p->index_off || len > p->index_off - g->off)
        return TSDB_ERR_CORRUPT;
    QS_ADD(young_bytes_read, len);
    gdec_arg a = {c, p, g, type, ts, v, cap, verify};
    return bg_run(p, "granule read", gdec_g, &a);
}

int granule_decode(codec_ctx *c, const part *p, const granule *g, const uint8_t *blk, int type, int64_t *ts, void *v,
                   size_t cap, bool verify)
{
    if (granule_is_summary(g) || g->ts_len == 0 || (v && g->val_len == 0))
        return TSDB_ERR_CORRUPT;
    uint64_t len = (uint64_t)g->ts_len + g->val_len;
    if (g->count == 0 || g->count > p->grows || g->count > cap)
        return TSDB_ERR_CORRUPT;
    if (verify) {
        granule_checks_add(1);
        if ((uint32_t)xxh64(blk, len, 0) != g->crc)
            return TSDB_ERR_CORRUPT;
    }
    QS_ADD(rows_decoded, g->count);
    QS_ADD(bytes_read, len);
    /* The rows must strictly increase within the entry's [ts_min, ts_max], as the writer's rows of one entry do:
     * every reader relies on it (src_fill clips a query's range by the entry's ends and lower_bound, and the
     * bucketers index their arrays by the bucket of each row; fold_into wrote outside them). Without the checksum
     * (verify_checksums = 0) damaged bytes decode to any timestamps, and a 32-bit checksum is no proof of memory
     * safety either, so it is checked always: the order inside the decoder, where it costs least (dd_dec), the
     * window here, at the two ends. */
    bool strict = (g->tw_flags & GT_STRICT_TS) != 0 || type == TSDB_COUNTER;
    int rc = strict ? block_decode_ts_sorted(c, blk, g->ts_len, g->count, ts)
                    : block_decode_ts_nondec(c, blk, g->ts_len, g->count, ts);
    if (rc == 0 && (ts[0] < g->ts_min || ts[g->count - 1] > g->ts_max))
        rc = TSDB_ERR_CORRUPT;
    if (rc == 0 && v)
        rc = block_decode_vals(c, type, blk + g->ts_len, g->val_len, g->count, v);
    return rc;
}

static int scrub_pread_exact(int fd, void *buf, size_t len, uint64_t off)
{
    uint8_t *p = buf;
    size_t done = 0;
    while (done < len) {
        ssize_t r = pread(fd, p + done, len - done, (off_t)(off + done));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        if (r == 0)
            return TSDB_ERR_CORRUPT;
        done += (size_t)r;
    }
    return 0;
}

/* Verifies a .part file via pread (never reading p->map, so EIO returns TSDB_ERR_IO instead of SIGBUS).
 * Checks header, footer, header+index+tombstones+footer hash, tombstones, packed granule index, and every
 * granule's xxh64 checksum in [g_start, p->ng). */
int part_scrub_pread(const part *p, uint32_t g_start, uint64_t bytes_budget, uint32_t *g_next, uint64_t *bytes_out)
{
    *g_next = p->ng;
    *bytes_out = 0;

    bool use_mmap = false;
#ifdef TSDB_TEST_HOOKS
    if (scrub_test_mutant == SCRUB_MUT_MMAP)
        use_mmap = true;
#endif

    int fd = -1;
    size_t size = p->map_len;
    if (!use_mmap) {
        fd = openat(p->dirfd, p->name, O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            if (errno == ENOENT)
                return TSDB_ERR_NOTFOUND;
            if (errno == EMFILE || errno == ENFILE || errno == ENOMEM)
                return TSDB_ERR_NOMEM; /* transient resource pressure: retry, never mark part damaged */
            return TSDB_ERR_IO;
        }
        struct stat st;
        if (fstat(fd, &st) != 0) {
            close(fd);
            return TSDB_ERR_IO;
        }
        if (st.st_size < 0 || (size_t)st.st_size != size) {
            close(fd);
            return TSDB_ERR_CORRUPT;
        }
    }

    int rc = TSDB_ERR_CORRUPT;
    uint8_t *ib = NULL;
    uint8_t *gbuf = NULL;
    size_t gbuf_cap = 0;
    uint64_t win_off = 0;
    size_t win_len = 0;

    if (size < sizeof(part_header) + sizeof(part_footer))
        goto out;

    part_header h;
    part_footer f;
    if (use_mmap) {
        memcpy(&h, p->map, sizeof h);
        memcpy(&f, p->map + (size - sizeof f), sizeof f);
    } else {
        if ((rc = scrub_pread_exact(fd, &h, sizeof h, 0)) != 0 ||
            (rc = scrub_pread_exact(fd, &f, sizeof f, size - sizeof f)) != 0)
            goto out;
        rc = TSDB_ERR_CORRUPT;
    }

    if (memcmp(h.magic, PART_MAGIC, 8) != 0 || memcmp(f.magic, PART_END_MAGIC, 8) != 0)
        goto out;
    if (h.version != FORMAT_VERSION || f.version != FORMAT_VERSION ||
        h.granule_rows == 0 || h.granule_rows > MAX_GRANULE_ROWS || h.granule_rows != p->grows)
        goto out;
    if (h.fno_lo > h.fno_hi || (h.fno_lo == 0) != (h.fno_hi == 0) || h.fno_hi >= FNO_BOUND_MAX)
        goto out;
    if (f.index_off % 8 != 0 || f.index_len % 8 != 0 || f.index_off < sizeof(part_header) ||
        f.index_off > (uint64_t)size - sizeof f || f.index_len > (uint64_t)size - sizeof f - f.index_off ||
        f.index_off != p->index_off || f.index_len != p->index_len || f.ngranules != p->ng ||
        f.index_hash != p->index_hash || f.min_ts > f.max_ts || f.min_ts != p->min_ts || f.max_ts != p->max_ts ||
        f.rows != p->rows)
        goto out;

    size_t ilen = (size_t)f.index_len;
    size_t tlen = (size_t)((uint64_t)size - sizeof f - f.index_off - f.index_len);
    ib = malloc(ilen + tlen + 8);
    if (!ib) {
        rc = TSDB_ERR_NOMEM;
        goto out;
    }
    if (use_mmap) {
        memcpy(ib, p->map + f.index_off, ilen + tlen);
    } else {
        if ((rc = scrub_pread_exact(fd, ib, ilen + tlen, f.index_off)) != 0)
            goto out;
        rc = TSDB_ERR_CORRUPT;
    }
    memset(ib + ilen + tlen, 0, 8);

    const tomb *tombs = NULL;
    uint32_t nt = 0;
    gix ix;
    if (part_hash(&h, sizeof h, ib, ilen, ib + ilen, tlen, &f) != f.index_hash ||
        !trailer_parse(ib + ilen, tlen, &tombs, &nt) || gix_parse(ib, ilen, f.ngranules, &ix) != 0)
        goto out;

    /* Count every metadata byte actually read so pacing tracks real I/O, and ensure the granule slice is at least
     * as large as the index+tombstones so multi-step passes over huge parts stay O(part_size), never O(part_size^2). */
    uint64_t meta_bytes = (uint64_t)sizeof h + sizeof f + ilen + tlen;
    *bytes_out += meta_bytes;
    uint64_t eff_budget = bytes_budget;
    if (eff_budget > 0 && eff_budget < ilen + tlen)
        eff_budget = ilen + tlen;

    uint32_t limit = f.ngranules;
#ifdef TSDB_TEST_HOOKS
    if (scrub_test_mutant == SCRUB_MUT_SKIPGRANULE && limit > 0)
        limit--;
#endif

    uint64_t step_bytes = 0;
    for (uint32_t i = g_start; i < limit; i++) {
        uint32_t cnt = (uint32_t)gix_get(&ix, i, GF_COUNT);
        uint32_t nulls = (uint32_t)gix_get(&ix, i, GF_NULLS);
        uint64_t goff = gix_get(&ix, i, GF_OFF);
        uint32_t ts_len = (uint32_t)gix_get(&ix, i, GF_TSLEN);
        uint32_t val_len = (uint32_t)gix_get(&ix, i, GF_VALLEN);
        uint32_t crc = (uint32_t)gix_get(&ix, i, GF_CRC);
        uint64_t flags = gix_get(&ix, i, GF_FLAGS);
        uint64_t glen = (uint64_t)ts_len + val_len;
        if (flags & GT_SUMMARY) {
            if (cnt == 0 || nulls > cnt || ts_len != 0 || val_len != 0 || goff != 0 || crc != 0)
                goto out;
            continue;
        }
        if (cnt == 0 || cnt > h.granule_rows || nulls > cnt || ts_len == 0 || val_len == 0 ||
            goff < sizeof(part_header) || goff > f.index_off || glen > f.index_off - goff)
            goto out;

        const uint8_t *gptr;
        if (use_mmap) {
            gptr = p->map + goff;
        } else {
            if (goff < win_off || goff + glen > win_off + win_len) {
                size_t want = glen > (256u << 10) ? (size_t)glen : (256u << 10);
                uint64_t avail = f.index_off - goff;
                if (want > avail)
                    want = (size_t)avail;
                if (want > gbuf_cap) {
                    uint8_t *nb = realloc(gbuf, want);
                    if (!nb) {
                        rc = TSDB_ERR_NOMEM;
                        goto out;
                    }
                    gbuf = nb;
                    gbuf_cap = want;
                }
                if ((rc = scrub_pread_exact(fd, gbuf, want, goff)) != 0)
                    goto out;
                rc = TSDB_ERR_CORRUPT;
                win_off = goff;
                win_len = want;
            }
            gptr = gbuf + (goff - win_off);
        }

        if ((uint32_t)xxh64(gptr, (size_t)glen, 0) != crc)
            goto out;

        step_bytes += glen;
        *bytes_out += glen;
        if (eff_budget > 0 && step_bytes >= eff_budget && i + 1 < limit) {
            *g_next = i + 1;
            rc = 0;
            goto out;
        }
    }

    *g_next = f.ngranules;
    rc = 0;
out:
    free(gbuf);
    free(ib);
    if (fd >= 0)
        close(fd);
    return rc;
}

/* ---------------------------------------------------------------- writer */

__thread uint64_t cur_fno_lo, cur_fno_hi;
int eng_test_mutant;
atomic_int eng_test_fail_step;
const eng *eng_test_fail_db;

bool eng_test_fails(const eng *db, int step)
{
    if (__builtin_expect(atomic_load(&eng_test_fail_step) != step, 1) || db != eng_test_fail_db)
        return false;
    atomic_store(&eng_test_fail_step, TF_NONE);
    return true;
}

static void pw_header(const part_writer *w, part_header *h)
{
    memset(h, 0, sizeof *h);
    memcpy(h->magic, PART_MAGIC, 8);
    h->version = FORMAT_VERSION;
    h->granule_rows = w->grows;
    h->wal_seq = w->wal_seq;
    h->fno_lo = w->fno_lo;
    h->fno_hi = w->fno_hi;
    h->written_ms = w->written_ms;
}

int pw_begin(part_writer *w, struct eng *db, int64_t partition, uint64_t wal_seq)
{
    memset(w, 0, sizeof *w);
    w->db = db;
    w->fd = -1;
    w->partition = partition;
    w->wal_seq = wal_seq;
    w->fno_lo = cur_fno_lo;
    w->fno_hi = cur_fno_hi;
    w->written_ms = db->rp ? replica_now_ms(db) : eng_wall_ms(); /* a replica has the leader's clock only */
    w->grows = db->granule_rows;
    int64_t cut = db->partition_ms * GRANULE_CUT; /* cls_len is partition_ms for every class without classes */
    w->cut_ms = db->cls_len[partition_class(db, partition)] > cut ? cut : 0;
    w->hc_min = atomic_load_explicit(&hour_cut_min, memory_order_relaxed);
    w->hk_end = INT64_MIN; /* no row given yet */
    /* inserts and flushes (CODEC_FAST) may skip zstd: a merge re-encodes every part no merge wrote (merge.c) */
    w->zstd_level = db->opt.insert_zstd_level < 0 ? db->opt.zstd_level : db->opt.insert_zstd_level;
    w->value_codec = db->opt.value_codec;
    w->lf_on = db->lt != NULL;
    w->min_ts = INT64_MAX;
    w->max_ts = INT64_MIN;
    w->cap = PW_FLUSH_BYTES + 2 * block_bound(w->grows) + sizeof(part_header) + 8;
    w->buf = malloc(w->cap);
    w->pend_ts = malloc(w->grows * sizeof(int64_t));
    w->pend_v = malloc(w->grows * sizeof(uint64_t)); /* the widest slot */
    w->cc = cc_get(db);
    if (!w->buf || !w->pend_ts || !w->pend_v || !w->cc) {
        pw_abort(w);
        return TSDB_ERR_NOMEM;
    }
    snprintf(w->tmp_name, sizeof w->tmp_name, "tmp_%d_%u.part", (int)getpid(),
             atomic_fetch_add(&db->tmp_counter, 1));
    w->fd = openat(db->dirfd, w->tmp_name, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (w->fd < 0) {
        pw_abort(w);
        return TSDB_ERR_IO;
    }
    part_header h;
    pw_header(w, &h);
    memcpy(w->buf, &h, sizeof h);
    w->len = sizeof h;
    return 0;
}

static int pw_flush(part_writer *w)
{
    if (!w->len)
        return 0;
    eng_io_obs_fn io_obs = atomic_load_explicit(&eng_io_obs, memory_order_acquire);
    int io_tok = -1;
    int64_t wt0 = 0;
    uint32_t vol = w->db ? w->db->cvol_num : 0;
    if (io_obs) {
        io_tok = io_obs(vol, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
        wt0 = eng_mono_ns();
    }
    size_t nbytes = w->len;
    int rc = write_all(w->fd, w->buf, nbytes);
    if (io_obs) {
        if (rc == 0) {
            int64_t wns = eng_mono_ns() - wt0;
            io_obs(vol, ENG_IO_WRITE, nbytes, wns > 0 ? wns : 0);
        }
        io_obs(vol, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
    }
    w->off += nbytes;
    w->len = 0;
    return rc;
}

/* A part's rows are sorted by (series, ts), one row per (series, ts): queries binary-search them and merges trust
 * it. Rows out of that order come from a bug upstream (a placement that read two class histories wrote a series
 * run going back in time, once); they fail the call and are never written. */
static int pw_disorder(part_writer *w, uint32_t series, int64_t a, int64_t b)
{
    fprintf(stderr, "tsdb: writing a part of partition %" PRId64 ": rows of series %u out of order (%" PRId64
                    " then %" PRId64 "): refused\n", w->partition, series, a, b);
    return TSDB_ERR_CORRUPT;
}

static int pw_push_index(part_writer *w, const granule *g)
{
    if (g->ts_min > g->ts_max)
        return pw_disorder(w, g->series, g->ts_min, g->ts_max);
    if (w->ng) {
        const granule *p = &w->idx[w->ng - 1];
        bool strict = (g->tw_flags & GT_STRICT_TS) != 0;
        if (g->series < p->series ||
            (g->series == p->series && (strict ? g->ts_min <= p->ts_max : g->ts_min < p->ts_max)))
            return pw_disorder(w, g->series, p->ts_max, g->ts_min);
    }
    if (w->ng == w->idx_cap) {
        size_t cap = w->idx_cap ? w->idx_cap * 2 : 64;
        granule *idx = realloc(w->idx, cap * sizeof *idx);
        if (!idx)
            return TSDB_ERR_NOMEM;
        w->idx = idx;
        w->idx_cap = cap;
    }
    w->idx[w->ng++] = *g;
    w->rows += g->count;
    if (g->ts_min < w->min_ts)
        w->min_ts = g->ts_min;
    if (g->ts_max > w->max_ts)
        w->max_ts = g->ts_max;
    return w->len >= PW_FLUSH_BYTES ? pw_flush(w) : 0;
}

/* A granule's statistics and TWA areas are stored: computed at round-to-nearest whatever the mode of the thread that
 * writes (a host's large insert, a flush, a merge), the caller's mode put back (fpmode.h). noinline: the compiler does
 * not order arithmetic against the control register. */
static __attribute__((noinline)) void pw_stats_body(int type, const int64_t *ts, const void *v, size_t n, granule *g)
{
    granule_stats(type, v, n, g);
    granule_twa(type, ts, v, n, g);
}

static void pw_stats(int type, const int64_t *ts, const void *v, size_t n, granule *g)
{
    if (fp_test_mutant == FP_MUT_PW) { /* planted: the writing thread's mode */
        pw_stats_body(type, ts, v, n, g);
        return;
    }
    fp_mode m = fp_nearest();
    pw_stats_body(type, ts, v, n, g);
    fp_restore(m);
}

/* A copied granule's entry is loaded whole and stored again: its float32 statistics widened (which DAZ would zero) and
 * its derived TWA areas computed (gix_dstep, gix_dlin) at round-to-nearest whatever the mode of the merging thread
 * (tsdb_optimize runs on the caller's), the caller's mode put back (fpmode.h). */
static __attribute__((noinline)) void pw_copy_load_body(const part *src, uint32_t i, granule *g)
{
    gx_load(src, i, GW_ALL, g);
}

static void pw_copy_load(const part *src, uint32_t i, granule *g)
{
    if (fp_test_mutant == FP_MUT_COPY) { /* planted: the merging thread's mode */
        pw_copy_load_body(src, i, g);
        return;
    }
    fp_mode m = fp_nearest();
    pw_copy_load_body(src, i, g);
    fp_restore(m);
}

static int pw_emit(part_writer *w, uint32_t series, int type, const int64_t *ts, const void *v, size_t n)
{
    bool strict = eng_series_mode(w->db, series) != TS_MODE_DUP;
    for (size_t i = 1; i < n; i++)
        if (UNLIKELY(strict ? ts[i] <= ts[i - 1] : ts[i] < ts[i - 1]))
            return pw_disorder(w, series, ts[i - 1], ts[i]);
    granule g;
    memset(&g, 0, sizeof g);
    uint8_t *start = w->buf + w->len;
    w->cc->effort = w->effort; /* the context comes from a pool shared with other writers */
    w->cc->lossy_hint_e = w->db ? lossy_bound_hint(w->db, series, ts[0], ts[n - 1]) : 0.0;
    size_t tl = block_encode_ts(w->cc, w->zstd_level, ts, n, start);
    size_t vl = tl ? block_encode_vals(w->cc, w->zstd_level, w->value_codec, type, v, n, start + tl) : 0;
    w->cc->lossy_hint_e = 0.0;
    if (!vl)
        return TSDB_ERR_NOMEM;
    pw_stats(type, ts, v, n, &g);
    if (strict)
        g.tw_flags |= GT_STRICT_TS;
    if (w->lf_on && lf_granule(&w->lf, &w->nlf, &w->lfcap, series, type, ts, v, n, g.nulls) != 0)
        return TSDB_ERR_NOMEM;
    g.series = series;
    g.count = (uint32_t)n;
    g.ts_min = ts[0];
    g.ts_max = ts[n - 1];
    g.off = w->off + w->len;
    g.ts_len = (uint32_t)tl;
    g.val_len = (uint32_t)vl;
    g.crc = (uint32_t)xxh64(start, tl + vl, 0);
    w->len += tl + vl;
    return pw_push_index(w, &g);
}

static int pw_emit_pending(part_writer *w)
{
    if (!w->pend_n)
        return 0;
    int rc = pw_emit(w, w->pend_series, w->pend_type, w->pend_ts, w->pend_v, w->pend_n);
    w->pend_n = 0;
    return rc;
}

/* The start of hour q (q x HOUR_CUT_MS), clamped to the int64 range. */
static int64_t hc_edge(int64_t q)
{
    return q > INT64_MAX / HOUR_CUT_MS ? INT64_MAX : q < INT64_MIN / HOUR_CUT_MS ? INT64_MIN : q * HOUR_CUT_MS;
}

/* The writer was given cnt rows of series in hour h, the hour of the last one. */
static void hk_set(part_writer *w, uint32_t series, int64_t h, uint64_t cnt)
{
    w->hk_series = series;
    w->hk_hour = h;
    w->hk_end = hc_edge(h + 1);
    w->hk_cnt = cnt;
}

/* Counts ts[0..n) (rows of `series`, after every row given before) into the rows given in the hour of the last. */
static void hk_push(part_writer *w, uint32_t series, const int64_t *ts, size_t n)
{
    if (!w->hc_min || !n)
        return;
    if (w->hk_series == series && ts[n - 1] < w->hk_end) { /* the rows before lie in that hour, and so do all of ts */
        w->hk_cnt += n;
        return;
    }
    int64_t h = floor_div(ts[n - 1], HOUR_CUT_MS);
    hk_set(w, series, h, n - lower_bound_i64(ts, n, hc_edge(h)));
}

/* Whether the writer cuts `series` at the hour edge q x HOUR_CUT_MS when ts[0..m) (all before it) come next: at
 * least hc_min rows of the series given or coming lie in the hour before it. */
static bool hk_cut(const part_writer *w, uint32_t series, int64_t q, const int64_t *ts, size_t m)
{
    uint64_t c = m - lower_bound_i64(ts, m, hc_edge(q - 1));
    if (w->hk_series == series && w->hk_hour == q - 1) /* given rows lie in that hour (then all of ts[0..m) do) */
        c += w->hk_cnt;
    return c >= w->hc_min;
}

/* Rows of g in [a, b), as far as its count, time window and longest gap between consecutive rows (gap; 0: unknown)
 * tell: at least *lo, at most *hi. Rows at most gap apart put at least floor(w / gap) in a window of w ms inside the
 * granule's span, and at least ceil(d / gap) in d ms of it outside the window. */
static void hc_rows_in(const granule *g, uint64_t gap, int64_t a, int64_t b, uint64_t *lo, uint64_t *hi)
{
    if (b <= g->ts_min || a > g->ts_max) {
        *lo = *hi = 0;
        return;
    }
    if (a <= g->ts_min && b > g->ts_max) {
        *lo = *hi = g->count;
        return;
    }
    /* the window cuts the span: ts_min < ts_max */
    uint64_t a1 = a > g->ts_min ? (uint64_t)a : (uint64_t)g->ts_min;
    uint64_t b1 = b > g->ts_max ? (uint64_t)g->ts_max + 1 : (uint64_t)b;
    uint64_t wlen = b1 - a1;
    uint64_t pre = a > g->ts_min ? (uint64_t)a - (uint64_t)g->ts_min : 0;   /* time of the span before a */
    uint64_t post = b <= g->ts_max ? (uint64_t)g->ts_max - (uint64_t)b + 1 : 0; /* and from b on */
    uint64_t out, in;
    if (gap) {
        out = pre / gap + (pre % gap != 0) + post / gap + (post % gap != 0);
        in = wlen / gap;
    } else { /* only the first and the last row are known */
        out = (pre > 0) + (post > 0);
        in = (pre == 0) + (post == 0);
    }
    uint64_t h = g->count > out ? g->count - out : 0;
    bool strict = (g->tw_flags & GT_STRICT_TS) != 0;
    *hi = (strict && h > wlen) ? wlen : h; /* distinct integer stamps only when strict */
    *lo = in < *hi ? in : *hi;
}

static uint64_t hc_gap(const part *src, uint32_t i, uint32_t count)
{
    uint64_t gap = count > 1 ? gix_get(&src->ix, i, GF_GAP) : 0; /* 0 for state series, which keep no TWA */
    return gap >= UINT32_MAX ? 0 : gap;                              /* saturated: not a bound */
}

int pw_copy_fits(part_writer *w, part *src, uint32_t i, const granule *g, bool want_end, int64_t *end)
{
    *end = INT64_MAX;
    w->hk_dsrc = NULL;
    if (granule_is_summary(g) || gx_is_summary(src, i))
        return 1;
    if (!w->hc_min)
        return 1;
    uint64_t gap = hc_gap(src, i, g->count), lo, hi, c = g->count;
    int64_t h0 = floor_div(g->ts_min, HOUR_CUT_MS), h1 = floor_div(g->ts_max, HOUR_CUT_MS);
    uint64_t hk0 = w->hk_series == g->series && w->hk_hour == h0 ? w->hk_cnt : 0; /* given rows in g's first hour */
    bool need = false;                                                            /* the bounds do not decide */
    if (h1 > h0) { /* edges inside at (h0 + 1) x 1 h .. h1 x 1 h */
        hc_rows_in(g, gap, hc_edge(h0), hc_edge(h0 + 1), &lo, &hi);
        if (lo + hk0 >= w->hc_min)
            return 0;
        need = hi + hk0 >= w->hc_min;
        if (!need && h1 > h0 + 1) {
            /* a later hour inside the span (span > 1 h) holds at most count - ceil((span - 1 h + 1) / gap) rows */
            uint64_t d = (uint64_t)g->ts_max - (uint64_t)g->ts_min - HOUR_CUT_MS + 1;
            uint64_t o = gap ? d / gap + (d % gap != 0) : 1, most = c > o ? c - o : 0;
            if (most >= w->hc_min && (uint64_t)(h1 - h0) > 64)
                need = true; /* decoding is cheaper than bounding many hours */
            for (int64_t h = h0 + 1; most >= w->hc_min && h < h1 && !need; h++) {
                hc_rows_in(g, gap, hc_edge(h), hc_edge(h + 1), &lo, &hi);
                if (lo >= w->hc_min)
                    return 0;
                need = hi >= w->hc_min;
            }
        }
    }
    if (want_end && !need && h1 < INT64_MAX / HOUR_CUT_MS) {
        uint64_t hk1 = h1 == h0 ? hk0 : 0;
        hc_rows_in(g, gap, hc_edge(h1), hc_edge(h1 + 1), &lo, &hi);
        if (lo + hk1 >= w->hc_min)
            *end = (h1 + 1) * HOUR_CUT_MS;
        else
            need = hi + hk1 >= w->hc_min;
    }
    if (!need)
        return 1;
    /* the stamps decide: decoded (timestamps only), and kept for pw_copy_granule's count of the hour */
    if (!w->hk_buf && !(w->hk_buf = malloc(MAX_GRANULE_ROWS * sizeof *w->hk_buf)))
        return TSDB_ERR_NOMEM;
    granule gl;
    memset(&gl, 0, sizeof gl);
    IX_HOOK(src, i, IX_FITS);
    gx_load(src, i, GW_TIME | GW_LOC, &gl);
    /* the count bounds the loop below: another than the caller's (the index changed in the mapping) is damage */
    if (gl.count != c) {
        part_mark_payload(w->db, src, "merge");
        return TSDB_ERR_CORRUPT;
    }
    int rc = granule_read(w->cc, src, &gl, 0, w->hk_buf, NULL, MAX_GRANULE_ROWS, true);
    if (rc) {
        if (rc == TSDB_ERR_CORRUPT)
            part_mark_payload(w->db, src, "merge");
        return rc;
    }
    const int64_t *ts = w->hk_buf;
    *end = INT64_MAX;
    for (size_t j = 0; j < c;) {
        int64_t h = floor_div(ts[j], HOUR_CUT_MS);
        if (h >= INT64_MAX / HOUR_CUT_MS)
            break; /* no edge after this hour */
        size_t k = j + lower_bound_i64(ts + j, c - j, (h + 1) * HOUR_CUT_MS);
        uint64_t n = k - j + (j == 0 ? hk0 : 0); /* rows given and of g in hour h */
        if (k < c && n >= w->hc_min)
            return 0; /* the writer cuts at the edge inside */
        if (k == c && want_end && n >= w->hc_min)
            *end = (h + 1) * HOUR_CUT_MS;
        j = k;
    }
    w->hk_dsrc = src;
    w->hk_di = i;
    w->hk_dn = gl.count;
    return 1;
}

bool pw_hcut_before(const part_writer *w, int64_t t)
{
    if (!w->hc_min || !w->pend_n)
        return false;
    int64_t h = floor_div(w->pend_ts[w->pend_n - 1], HOUR_CUT_MS); /* hk_hour: pending rows were given last */
    return h < floor_div(t, HOUR_CUT_MS) && h < INT64_MAX / HOUR_CUT_MS && w->hk_series == w->pend_series &&
           w->hk_hour == h && w->hk_cnt >= w->hc_min;
}

/* Rows that may join the current granule out of ts[0..lim): up to the first hour edge after the pending rows at
 * which the writer cuts, unless the granule fills up first. */
static size_t hour_lim(const part_writer *w, uint32_t series, const int64_t *ts, size_t lim)
{
    if (w->hk_series == series && ts[lim - 1] < w->hk_end)
        return lim; /* all in the hour of the last row given: no edge (one-row calls of a merge take this) */
    int64_t from = w->pend_n ? w->pend_ts[w->pend_n - 1] : ts[0];
    size_t room = w->grows - w->pend_n;
    int64_t q = floor_div(from, HOUR_CUT_MS) + 1; /* the next edge is q x HOUR_CUT_MS, if representable */
    size_t m = 0;
    while (q <= INT64_MAX / HOUR_CUT_MS) {
        size_t e = m + lower_bound_i64(ts + m, lim - m, q * HOUR_CUT_MS); /* rows before the edge */
        if (e >= lim || e >= room)
            break; /* no row past it here, or the granule is full before it */
        if (hk_cut(w, series, q, ts, e))
            return e;
        m = e; /* ts[e] is past the edge: the next one that can cut is the one after it */
        q = floor_div(ts[e], HOUR_CUT_MS) + 1;
    }
    return lim;
}

/* Rows must be in (series, ts) order across calls. Granules never span series, nor a multiple of cut_ms, nor an
 * hour edge where the writer cuts the series (hc_min). */
int pw_add(part_writer *w, uint32_t series, int type, const int64_t *ts, const void *v, size_t n)
{
    int rc;
    size_t wd = type_width(type);
    const uint8_t *vb = v;
    if (w->pend_n && w->pend_series != series && (rc = pw_emit_pending(w)) != 0)
        return rc;
    while (n) {
        size_t lim = n; /* rows that may join the current granule */
        if (w->cut_ms) {
            int64_t first = w->pend_n ? w->pend_ts[0] : ts[0];
            int64_t q = floor_div(first, w->cut_ms) + 1; /* the next edge is q x cut_ms, if representable */
            lim = q > INT64_MAX / w->cut_ms ? n : lower_bound_i64(ts, n, q * w->cut_ms);
        }
        if (w->hc_min && lim)
            lim = hour_lim(w, series, ts, lim);
        if (lim == 0) { /* only with pending rows: they end at the edge */
            if ((rc = pw_emit_pending(w)) != 0)
                return rc;
            continue;
        }
        if (!w->pend_n && lim >= w->grows) {
            if ((rc = pw_emit(w, series, type, ts, vb, w->grows)) != 0)
                return rc;
            hk_push(w, series, ts, w->grows);
            ts += w->grows;
            vb += w->grows * wd;
            n -= w->grows;
            continue;
        }
        size_t take = MIN(lim, w->grows - w->pend_n);
        memcpy(w->pend_ts + w->pend_n, ts, take * sizeof *ts);
        memcpy(w->pend_v + w->pend_n * wd, vb, take * wd);
        w->pend_series = series;
        w->pend_type = type;
        w->pend_n += take;
        hk_push(w, series, ts, take);
        ts += take;
        vb += take * wd;
        n -= take;
        if ((w->pend_n == w->grows || (take == lim && n)) && (rc = pw_emit_pending(w)) != 0)
            return rc;
    }
    return 0;
}

int pw_add_summary(part_writer *w, const granule *sg)
{
    if (!sg || !granule_summary_valid(sg))
        return TSDB_ERR_CORRUPT;
    int rc = pw_emit_pending(w);
    if (rc)
        return rc;
    if (w->lf_on) {
        int type = eng_series_type(w->db, sg->series);
        if (type < 0)
            return TSDB_ERR_CORRUPT;
        if ((rc = lf_summary(&w->lf, &w->nlf, &w->lfcap, sg->series, type, sg)) != 0)
            return rc;
    }
    w->hk_dsrc = NULL;
    return pw_push_index(w, sg);
}

/* Copies an already encoded granule verbatim. Any pending rows are emitted
 * first, so callers only do this when the pending rows belong to an earlier series. */
typedef struct copy_load_arg {
    const part *p;
    uint32_t i;
    granule *g;
    uint64_t gap; /* hc_gap's: GW_ALL loads tw_gap only where a TWA is derived */
} copy_load_arg;

static int copy_load_g(void *arg)
{
    copy_load_arg *a = arg;
    pw_copy_load(a->p, a->i, a->g); /* into the caller's granule, at round-to-nearest (fpmode.h) */
    a->gap = hc_gap(a->p, a->i, a->g->count);
    return 0;
}

int pw_copy_granule(part_writer *w, const part *src, uint32_t i)
{
    int rc = pw_emit_pending(w);
    if (rc)
        return rc;
    granule gb;
    memset(&gb, 0, sizeof gb);
    IX_HOOK(src, i, IX_COPY);
    copy_load_arg la = {src, i, &gb, 0};
    if ((rc = bg_run(src, "merge copy", copy_load_g, &la)) != 0)
        return rc;
    if (granule_is_summary(&gb)) {
        if (!granule_summary_valid(&gb))
            return TSDB_ERR_CORRUPT;
        granule ng = gb;
        ng.off = 0;
        ng.ts_len = 0;
        ng.val_len = 0;
        ng.crc = 0;
        w->hk_dsrc = NULL;
        return pw_push_index(w, &ng);
    }
    if (src->ec) { /* R7: merges never take an .ec part (r7-skip's barriers); its map has no granule bytes to copy */
        fprintf(stderr, "tsdb: bug: a merge was given the erasure-coded part %s as a source\n", src->name);
        return TSDB_ERR_INVALID;
    }
    const granule *g = &gb;
    size_t len = (size_t)g->ts_len + g->val_len;
    if (g->off < sizeof(part_header) || g->off > src->index_off || len > src->index_off - g->off)
        return TSDB_ERR_CORRUPT;
    bool decoded = w->hc_min && w->hk_dsrc == src && w->hk_di == i; /* pw_copy_fits decoded its stamps */
    if (decoded && g->count != w->hk_dn)
        return TSDB_ERR_CORRUPT; /* not the count of the stamps in hk_buf: the index changed in the mapping */
    if (w->len + len > w->cap && (rc = pw_flush(w)) != 0)
        return rc;
    granule ng = *g;
    ng.off = w->off + w->len;
    if (len > w->cap) {
        /* cannot happen with matching granule sizes, but stay safe: through the (flushed, empty) buffer, guarded */
        for (size_t done = 0; done < len;) {
            size_t c = MIN(len - done, w->cap);
            if ((rc = bg_copy(src, "merge copy", w->buf, src->map + g->off + done, c)) != 0 ||
                (rc = write_all(w->fd, w->buf, c)) != 0)
                return rc;
            done += c;
        }
        w->off += len;
    } else {
        /* guarded: w->len moves only after the copy, so a fault leaves the writer as it was (the merge fails) */
        if ((rc = bg_copy(src, "merge copy", w->buf + w->len, src->map + g->off, len)) != 0)
            return rc;
        w->len += len;
    }
    if (w->hc_min && g->count) {
        if (decoded) {
            hk_push(w, g->series, w->hk_buf, g->count);
        } else { /* the rows of its last hour, or at least as many as its window and longest gap give */
            int64_t h = floor_div(g->ts_max, HOUR_CUT_MS);
            uint64_t in = g->count, hi;
            if (floor_div(g->ts_min, HOUR_CUT_MS) != h)
                hc_rows_in(g, la.gap, hc_edge(h), hc_edge(h + 1), &in, &hi); /* read under the guard */
            hk_set(w, g->series, h, w->hk_series == g->series && w->hk_hour == h ? w->hk_cnt + in : in);
        }
    }
    w->hk_dsrc = NULL;
    return pw_push_index(w, &ng);
}

int pw_set_tombs(part_writer *w, const tomb *t, size_t n)
{
    free(w->tombs);
    w->tombs = NULL;
    w->nt = 0;
    if (n == 0)
        return 0;
    if (n > UINT32_MAX || !(w->tombs = malloc(n * sizeof *t)))
        return TSDB_ERR_NOMEM;
    memcpy(w->tombs, t, n * sizeof *t);
    w->nt = n;
    return 0;
}

void pw_abort(part_writer *w)
{
    if (w->fd >= 0) {
        close(w->fd);
        unlinkat(w->db->dirfd, w->tmp_name, 0);
    }
    if (w->cc)
        cc_put(w->db, w->cc);
    /* a flush of a million series has an index of 192 MB here: handed back in slices (compat.h) */
    tsdb_free_big(w->buf, w->cap);
    tsdb_free_big(w->idx, w->idx_cap * sizeof *w->idx);
    free(w->pend_ts);
    free(w->pend_v);
    free(w->tombs);
    free(w->hk_buf);
    tsdb_free_big(w->lf, w->lfcap * sizeof *w->lf);
    memset(w, 0, sizeof *w);
    w->fd = -1;
}

/* Builds a part handle for a file just written by pw_finish_mode, reusing the already-computed header, footer,
 * index_hash and parsed gix instead of re-reading, re-hashing and re-parsing from the mapping. Only called when
 * verify_checksums == 0 (trusting page-cache integrity of the just-written bytes on reliable/checksummed storage;
 * when verify_checksums != 0, pw_finish_mode falls back to part_open_as to verify the mapped bytes on disk).
 * When pin is true and tlen == 0, transfers ownership of *index_p into p->icopy (setting *index_p = NULL). */
static int part_open_written(int dirfd, const char *file, const char *name, bool pin,
                             const part_header *h, const part_footer *f,
                             uint8_t **index_p, size_t ilen, const gix *parsed,
                             size_t e_off, size_t rser_off, size_t rstart_off,
                             const uint8_t *trailer, size_t tlen, uint32_t nt, part **out)
{
    *out = NULL;
    part *p = calloc(1, sizeof *p);
    if (!p)
        return TSDB_ERR_NOMEM;
    int consumed = 0;
    if (strlen(name) >= sizeof p->name ||
        sscanf(name, "p%" SCNd64 "_%" SCNu64 "_%" SCNu64 "_%u.part%n", &p->partition, &p->min_block,
               &p->max_block, &p->level, &consumed) != 4 ||
        name[consumed] != '\0') {
        free(p);
        return TSDB_ERR_INVALID;
    }
    snprintf(p->name, sizeof p->name, "%s", name);
    p->dirfd = dirfd;

    if (h->granule_rows == 0 || h->granule_rows > MAX_GRANULE_ROWS ||
        h->fno_lo > h->fno_hi || (h->fno_lo == 0) != (h->fno_hi == 0) || h->fno_hi >= FNO_BOUND_MAX ||
        f->index_off % 8 != 0 || f->index_len % 8 != 0 || f->index_off < sizeof *h ||
        f->min_ts > f->max_ts) {
        free(p);
        return TSDB_ERR_CORRUPT;
    }

    int fd = openat(dirfd, file, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        int err = errno;
        free(p);
        return err == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        free(p);
        return TSDB_ERR_IO;
    }
    size_t size = (size_t)st.st_size;
    if ((uint64_t)size != f->index_off + ilen + tlen + sizeof *f) {
        close(fd);
        free(p);
        return TSDB_ERR_CORRUPT;
    }
    void *map = mmap(NULL, size, PROT_READ, MAP_SHARED, fd, 0);
    close(fd);
    if (map == MAP_FAILED) {
        free(p);
        return TSDB_ERR_IO;
    }
    p->map = map;
    p->map_len = size;
    p->created = st.st_mtime;
    p->written = st.st_mtime;
    p->fno_lo = h->fno_lo;
    p->fno_hi = h->fno_hi;
    p->written_ms = h->written_ms;
    p->grows = h->granule_rows;
    p->wal_seq = h->wal_seq;

    const uint8_t *ib;
    if (pin) {
        if (tlen == 0) {
            /* gix_encode_parsed allocates at least 16 zero bytes past ilen: transfer ownership directly. */
            p->icopy = *index_p;
            *index_p = NULL;
            memset(p->icopy + ilen, 0, 8);
        } else {
            p->icopy = malloc(ilen + tlen + 8);
            if (!p->icopy) {
                munmap((void *)p->map, p->map_len);
                free(p);
                return TSDB_ERR_NOMEM;
            }
            memcpy(p->icopy, *index_p, ilen);
            memcpy(p->icopy + ilen, trailer, tlen);
            memset(p->icopy + ilen + tlen, 0, 8);
        }
        ib = p->icopy;
        p->pinned = ilen + tlen + 8;
    } else {
        ib = p->map + f->index_off;
    }
    p->ix = *parsed;
    p->ix.e = ib + e_off;
    p->ix.rser = (const uint32_t *)(ib + rser_off);
    p->ix.rstart = (const uint32_t *)(ib + rstart_off);
    if (tlen) {
        p->t = (const tomb *)(ib + ilen);
        p->nt = nt;
        if (part_own_tombs(p, (const tomb *)trailer) != 0) { /* the writer's own bytes, not a read of the map */
            munmap((void *)p->map, p->map_len);
            free(p->icopy);
            free(p);
            return TSDB_ERR_NOMEM;
        }
    }
    p->ng = f->ngranules;
    p->index_off = f->index_off;
    p->index_len = f->index_len;
    p->index_hash = f->index_hash;
    p->rows = f->rows;
    p->min_ts = f->min_ts;
    p->max_ts = f->max_ts;
    atomic_init(&p->refs, 1);
    atomic_init(&p->obsolete, false);
    *out = p;
    return 0;
}

static int pw_finish_mode(part_writer *w, uint64_t min_block, uint64_t max_block, uint32_t level, bool pending,
                          part **out)
{
    *out = NULL;
    eng *db = w->db;
    uint8_t *index = NULL;
    uint8_t *trailer = NULL;
    size_t ilen = 0;
    int rc = pw_emit_pending(w);
    if (rc)
        goto fail;
    if (w->ng == 0 && w->nt == 0 && !w->keep_empty) {
        pw_abort(w);
        return 0;
    }
    while ((w->off + w->len) % 8)
        w->buf[w->len++] = 0;
    part_footer f;
    memset(&f, 0, sizeof f);
    f.index_off = w->off + w->len;
    f.rows = w->rows;
    f.min_ts = w->min_ts;
    f.max_ts = w->max_ts;
    for (size_t i = 0; i < w->nt; i++) { /* the part's time range covers what it deletes: snapshots find it */
        f.min_ts = MIN(f.min_ts, w->tombs[i].start);
        f.max_ts = MAX(f.max_ts, w->tombs[i].end - 1);
    }
    if (w->ng == 0 && w->nt == 0)
        f.min_ts = f.max_ts = w->empty_ts;
    f.ngranules = (uint32_t)w->ng;
    f.version = FORMAT_VERSION;
    gix parsed;
    if ((rc = gix_encode_parsed(w->idx, w->ng, &index, &ilen, &parsed)) != 0)
        goto fail;
    size_t ix_e_off = (size_t)(parsed.e - index);
    size_t ix_rser_off = (size_t)((const uint8_t *)parsed.rser - index);
    size_t ix_rstart_off = (size_t)((const uint8_t *)parsed.rstart - index);
    f.index_len = ilen;
    part_header h;
    pw_header(w, &h);
    size_t tlen = w->nt ? w->nt * sizeof(tomb) + 8 : 0;
    uint32_t nt = 0;
    if (tlen) {
        trailer = malloc(tlen);
        if (!trailer) {
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
        uint32_t cnt = (uint32_t)w->nt, magic = TOMB_MAGIC;
        memcpy(trailer, w->tombs, w->nt * sizeof(tomb));
        memcpy(trailer + tlen - 8, &cnt, 4);
        memcpy(trailer + tlen - 4, &magic, 4);
        const tomb *dummy_t = NULL;
        if (!trailer_parse(trailer, tlen, &dummy_t, &nt)) {
            rc = TSDB_ERR_CORRUPT;
            goto fail;
        }
    }
    f.index_hash = part_hash(&h, sizeof h, index, ilen, trailer, tlen, &f);
    memcpy(f.magic, PART_END_MAGIC, 8);
    /* the range and the write time may be set after pw_begin wrote the header (a merge knows its sources only then):
       the header on disk is the one hashed */
    rc = pw_flush(w);
    eng_io_obs_fn io_obs = atomic_load_explicit(&eng_io_obs, memory_order_acquire);
    if (rc == 0) {
        int io_tok = -1;
        int64_t pt0 = 0;
        if (io_obs) {
            io_tok = io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
            pt0 = eng_mono_ns();
        }
        if (pwrite(w->fd, &h, sizeof h, 0) != (ssize_t)sizeof h)
            rc = TSDB_ERR_IO;
        if (rc == 0)
            rc = write_all(w->fd, index, ilen);
        if (rc == 0 && tlen)
            rc = write_all(w->fd, trailer, tlen);
        if (rc == 0)
            rc = write_all(w->fd, &f, sizeof f);
        if (io_obs) {
            if (rc == 0) {
                uint64_t tail_bytes = (uint64_t)sizeof h + ilen + tlen + sizeof f;
                int64_t wns = eng_mono_ns() - pt0;
                io_obs(db->cvol_num, ENG_IO_WRITE, tail_bytes, wns > 0 ? wns : 0);
            }
            io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
        }
    }
    if (rc != 0)
        goto fail;
    if (!db->opt.pin_index || db->opt.verify_checksums) {
        /* the trailer stays: part_open_written copies the tombstones from it (part_own_tombs), never from the map */
        tsdb_free_big(index, ilen);
        index = NULL;
    }
    /* a deferred sync starts the writeback now: the caller syncs all its parts after the last one is written,
     * by then mostly one journal commit for all of them instead of one each */
    if (db->opt.fsync && pending && w->defer_fd) {
        if (sync_file_range(w->fd, 0, 0, SYNC_FILE_RANGE_WRITE) != 0 && errno != ESPIPE && errno != EINVAL) {
            rc = TSDB_ERR_IO;
            goto fail;
        }
    } else if (db->opt.fsync) {
        int io_tok = -1;
        int64_t st0 = 0;
        if (io_obs) {
            io_tok = io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
            st0 = eng_mono_ns();
        }
        int sfail = tsdb_fdatasync(w->fd) != 0;
        if (io_obs) {
            if (!sfail) {
                int64_t sns = eng_mono_ns() - st0;
                io_obs(db->cvol_num, ENG_IO_SYNC, 0, sns > 0 ? sns : 0);
            }
            io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
        }
        if (sfail) {
            rc = TSDB_ERR_IO;
            goto fail;
        }
    }
    char name[96];
    snprintf(name, sizeof name, "p%" PRId64 "_%" PRIu64 "_%" PRIu64 "_%u.part", w->partition, min_block,
             max_block, level);
    if (pending) {
        if (db->opt.fsync && w->defer_fd)
            *w->defer_fd = w->fd; /* the caller syncs and closes it */
        else
            close(w->fd);
        w->fd = -1; /* the tmp file stays */
        if (db->opt.verify_checksums)
            rc = part_open_as(db->dirfd, w->tmp_name, name, db->opt.pin_index, out);
        else
            rc = part_open_written(db->dirfd, w->tmp_name, name, db->opt.pin_index, &h, &f, &index, ilen, &parsed,
                                   ix_e_off, ix_rser_off, ix_rstart_off, trailer, tlen, nt, out);
        if (rc == 0)
            rc = part_set_pending(*out, w->tmp_name);
        if (rc == 0) {
            (*out)->verify = db->opt.verify_checksums;
            (*out)->lf = w->lf; /* the publisher folds it into the latest table and frees it */
            (*out)->nlf = w->nlf;
            w->lf = NULL;
        } else {
            if (*out) {
                part_unref(*out);
                *out = NULL;
            }
            unlinkat(db->dirfd, w->tmp_name, 0);
        }
        free(trailer);
        tsdb_free_big(index, ilen);
        pw_abort(w);
        return rc;
    }
    /* an ec cluster volume (R8, src/ppos.h): the output's position is durable in PPOS before its name is */
    if (ppos_test_record)
        ppos_test_record(db, name, 1, w->ppos);
    if (db->ppos) {
        const char *nm = name;
        if ((rc = ppos_record(db, &nm, 1, w->ppos)) != 0)
            goto fail;
    }
    /* a merge that finishes after the engine failed: a failed engine names no new files */
    if (eng_check(db) || renameat(db->dirfd, w->tmp_name, db->dirfd, name) != 0) {
        rc = TSDB_ERR_IO;
        goto fail;
    }
    close(w->fd);
    w->fd = -1;
    if (eng_sync_dir(db, "fsync of the directory after naming a merged part") != 0) {
        /* the caller (a merge) would retire the sources next */
        unlinkat(db->dirfd, name, 0);
        free(trailer);
        tsdb_free_big(index, ilen);
        pw_abort(w);
        return TSDB_ERR_IO;
    }
    if (db->opt.verify_checksums)
        rc = part_open_as(db->dirfd, name, name, db->opt.pin_index, out);
    else
        rc = part_open_written(db->dirfd, name, name, db->opt.pin_index, &h, &f, &index, ilen, &parsed,
                               ix_e_off, ix_rser_off, ix_rstart_off, trailer, tlen, nt, out);
    if (rc == 0)
        (*out)->verify = db->opt.verify_checksums;
    else
        unlinkat(db->dirfd, name, 0);
    free(trailer);
    tsdb_free_big(index, ilen);
    pw_abort(w);
    return rc;
fail:
    free(trailer);
    tsdb_free_big(index, ilen);
    pw_abort(w);
    return rc;
}

int pw_finish(part_writer *w, uint64_t min_block, uint64_t max_block, uint32_t level, part **out)
{
    return pw_finish_mode(w, min_block, max_block, level, false, out);
}

int pw_finish_pending(part_writer *w, uint64_t min_block, uint64_t max_block, uint32_t level, part **out)
{
    return pw_finish_mode(w, min_block, max_block, level, true, out);
}

/* ----------------------------------------------------- atomic commits */
/*
 * One insert can make several parts (one per partition). They are written
 * and fsync'd under tmp names; then an intent file listing the renames is
 * made durable, which is the commit point; then the renames happen and the
 * intent is removed. tmp files without an intent are deleted at open. So an
 * insert is all or nothing.
 *
 * An intent reads "tsdb-intent 3 <n>", n lines "<tmp> <final>", and
 * "end <xxh64 of everything before it>". At open, one whose count or
 * checksum does not match was torn while it was written: no rename can have
 * followed it (renames start only after the intent and the directory are
 * synced), so the insert is rolled back whole. A complete intent is rolled
 * forward only when every one of its parts is still there, under its tmp or
 * its final name: after a failed directory fsync the intent's name can be
 * durable while some tmp names are not, and renaming the ones that survived
 * would publish part of the insert. If a part is missing and none was
 * renamed yet, the insert is rolled back; if some were renamed, the insert
 * was published and the missing ones have since been merged or dropped.
 * The renames of a roll-forward are synced (the directory's fsync) before the
 * intent is unlinked: a power cut could otherwise keep the unlink and lose a
 * rename, and the next open, finding no intent, would remove that tmp part.
 * Failing I/O (reading the intent, a rename, that fsync) fails the open.
 * Not covered: an intent damaged on disk after its renames ran (a synced file
 * gone bad) also reads as torn, and the parts it renamed are rolled back
 * although the insert may have been acknowledged.
 *
 * With the change feed on, the intent of a direct commit reads
 * "tsdb-intent 6 <n>" (also for n = 1) and ends with a feed line: it stays
 * until the commit's marker is durable in the log (feedlog.c).
 */

#define INTENT_PREFIX "txn_"

void parts_discard(eng *db, part **ps, size_t n)
{
    /* after a failed commit, files stay as they are: the next open sorts them out */
    bool keep = eng_check(db) != 0;
    for (size_t i = 0; i < n; i++) {
        if (keep)
            ;
        else if (ps[i]->pending)
            unlinkat(db->dirfd, ps[i]->pending, 0);
        else
            atomic_store(&ps[i]->obsolete, true);
        part_unref(ps[i]);
    }
}

int parts_commit(eng *db, part **ps, size_t n)
{
    if (n == 0)
        return 0;
    if (eng_check(db))
        return TSDB_ERR_IO;
    for (size_t i = 0; i < n; i++)
        if (!ps[i]->pending)
            return TSDB_ERR_INVALID;
    /* block numbers in commit order: the caller publishes before anyone else commits */
    uint64_t block;
    int trc = block_take(db, n, &block);
    if (trc)
        return trc;
    for (size_t i = 0; i < n; i++) {
        part *p = ps[i];
        p->min_block = p->max_block = block + i;
        p->level = 0;
        snprintf(p->name, sizeof p->name, "p%" PRId64 "_%" PRIu64 "_%" PRIu64 "_0.part", p->partition, p->min_block,
                 p->max_block);
    }
    /* an ec cluster volume (R8, src/ppos.h): the parts' positions are durable in PPOS before any of their names is (a
     * COMMIT's position on a leader or a replica, jr_part_pos; a flush's from its memtable's map, ppos_flush_begin) */
    uint64_t pos = jr_part_pos(db); /* always: a COMMIT's armed position is used once (src/replica.c) */
    if (ppos_test_record)
        ppos_test_record(db, ps[0]->name, n, pos);
    if (db->ppos) {
        const char **nm = malloc(n * sizeof *nm);
        if (!nm)
            return TSDB_ERR_NOMEM;
        for (size_t i = 0; i < n; i++)
            nm[i] = ps[i]->name;
        int rc = ppos_record(db, nm, n, pos);
        free(nm);
        if (rc)
            return rc;
    }
    char intent[64] = "";
    const tsdb_write_idemp *idemp = (!db->jr && cur_write_idemp && cur_write_idemp->seq) ? cur_write_idemp : NULL;
    feed_commit *fc = cur_feed_commit && cur_feed_commit->armed ? cur_feed_commit : NULL;
    if (fc) {
        int rc = feed_commit_prepare(db, ps, n, fc);
        if (rc)
            return rc;
    }
    if (n > 1 || idemp || fc) {
        size_t cap = 320 + n * 200, len = 0;
        char *buf = malloc(cap);
        if (!buf) {
            if (fc)
                feed_commit_abort(db, fc);
            return TSDB_ERR_NOMEM;
        }
        int r = snprintf(buf + len, cap - len, "tsdb-intent %d %zu\n", fc ? 6 : 3, n);
        if (r > 0)
            len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
        for (size_t i = 0; i < n && len + 1 < cap; i++) {
            r = snprintf(buf + len, cap - len, "%s %s\n", ps[i]->pending, ps[i]->name);
            if (r > 0)
                len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
        }
        if (idemp && len + 1 < cap) {
            char hex[33];
            for (int k = 0; k < 16; k++)
                snprintf(hex + 2 * k, 3, "%02x", idemp->session[k]);
            r = snprintf(buf + len, cap - len, "session %s %" PRIu64 "\n", hex, idemp->seq);
            if (r > 0)
                len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
        }
        if (fc && len + 1 < cap) {
            r = feed_line_write(buf + len, cap - len, fc);
            if (r > 0)
                len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
        }
        if (len + 1 < cap) {
            r = snprintf(buf + len, cap - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0));
            if (r > 0)
                len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
        }
        snprintf(intent, sizeof intent, INTENT_PREFIX "%d_%u.intent", (int)getpid(),
                 atomic_fetch_add(&db->tmp_counter, 1));
        int fd = openat(db->dirfd, intent, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        int rc = fd < 0 || write_all(fd, buf, len) != 0 || (db->opt.fsync && tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
        if (fd >= 0)
            close(fd);
        free(buf);
        if (rc) { /* nothing is committed: the intent's name was not synced, and is gone now */
            unlinkat(db->dirfd, intent, 0);
            if (fc)
                feed_commit_abort(db, fc);
            return rc;
        }
        if (eng_sync_dir(db, "fsync of the directory after writing an insert's intent") != 0)
            goto failed; /* the intent's name is the commit; committed or not: the next open decides */
    }
    for (size_t i = 0; i < n; i++) {
        if (renameat(db->dirfd, ps[i]->pending, db->dirfd, ps[i]->name) != 0) {
            eng_fail(db, "rename of a new part", errno);
            goto failed;
        }
        part_clear_pending(ps[i]);
    }
    if (eng_sync_dir(db, "fsync of the directory after publishing parts") != 0)
        goto failed; /* not published; the next open lists the parts that made it */
    if (idemp && db->sess) {
        sess_tab_record(db->sess, idemp->session, idemp->seq);
        if (sess_tab_save_eng(db, db->opt.fsync) != 0) {
            eng_fail(db, "saving SESSIONS after publishing parts", errno ? errno : EIO);
            goto failed;
        }
    }
    if (fc) {
        if (feedlog_test_mutant == FL_MUT_INTENT_EARLY) { /* planted: the intent goes before the marker is durable */
            unlinkat(db->dirfd, intent, 0);
            (void)eng_sync_dir(db, "planted");
        }
        if (feed_commit_log(db, fc) != 0)
            return TSDB_ERR_IO; /* failed: the open finds the intent */
    }
    if (intent[0])
        unlinkat(db->dirfd, intent, 0);
    return 0;
failed: /* the engine failed: every file stays for the next open, the feed's links too */
    if (fc)
        feed_commit_free(fc);
    return TSDB_ERR_IO;
}

/* An intent renames a part writer's tmp file to a part name, nothing else: the hash is no authentication, and a
 * crafted intent must not rename over MANIFEST or SERIES, or pull a file in from another directory. */
static bool intent_names_valid(const char *tmp, const char *fin) { return part_tmp_name(tmp) && part_file_name(fin); }

/* The names the engine writes, matched exactly. A volume may be a directory that held the user's files before
 * (tsdb_volume_add_dir), so a cleanup at open touches only these, never a user's tmp_notes.txt or txn_list. */
static const char *skip_digits(const char *s)
{
    const char *d = s;
    while (*d >= '0' && *d <= '9')
        d++;
    return d > s && d - s <= 20 ? d : NULL;
}

/* PREFIX <digits>_<digits> SUFFIX, as written with "%d_%u" from getpid() and a counter */
static bool two_numbers_name(const char *name, const char *prefix, const char *suffix)
{
    size_t lp = strlen(prefix);
    if (strncmp(name, prefix, lp) != 0)
        return false;
    const char *s = skip_digits(name + lp);
    if (!s || *s != '_' || !(s = skip_digits(s + 1)))
        return false;
    return strcmp(s, suffix) == 0;
}

bool part_tmp_name(const char *name) { return two_numbers_name(name, "tmp_", ".part"); }

/* p<partition>_<min_block>_<max_block>_<level>.<ext>; the partition may be negative (before 1970) */
static bool part_like_name(const char *name, const char *ext)
{
    if (name[0] != 'p')
        return false;
    const char *s = name + 1 + (name[1] == '-');
    for (int i = 0; i < 4; i++) {
        if (!(s = skip_digits(s)) || *s != (i < 3 ? '_' : '.'))
            return false;
        s++;
    }
    return strcmp(s, ext) == 0;
}

bool part_file_name(const char *name) { return part_like_name(name, "part"); }

/* R7 (src/ecpart.h): an .ec part keeps its source's name with another extension */
bool ec_file_name(const char *name)
{
    if (r7_mutant == R7_MUT_NAMELOOSE)
        return name[0] == 'p' && strstr(name, ".ec") != NULL;
    return part_like_name(name, "ec");
}
bool ec_tmp_name(const char *name) { return two_numbers_name(name, "tmp_", ".ec"); }
bool ec_retired_name(const char *name) { return strncmp(name, "retired_", 8) == 0 && ec_file_name(name + 8); }
bool settled_part_name(const char *name) { return strncmp(name, "settled_", 8) == 0 && part_file_name(name + 8); }

bool intent_file_name(const char *name) { return two_numbers_name(name, INTENT_PREFIX, ".intent"); }

bool intent_unseal(char *buf, size_t len)
{
    if (len < 4 || buf[len - 1] != '\n' || memchr(buf, '\0', len))
        return false;
    buf[len - 1] = '\0';
    char *end = strrchr(buf, '\n'); /* the line before "end <hash>" */
    uint64_t want;
    char extra;
    if (!end || sscanf(end + 1, "end %16" SCNx64 "%c", &want, &extra) != 1 || strlen(end + 1) != 20 ||
        xxh64(buf, (size_t)(end + 1 - buf), 0) != want)
        return false;
    *end = '\0';
    return true;
}

static int hex_nibble(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return 10 + (c - 'a');
    return -1;
}

/* Parses an intent into its n renames, the optional session line and, for version 6, the feed line (*has_feed, fc);
 * false when torn or damaged. */
static bool intent_parse(char *buf, size_t len, char (**tmp)[96], char (**fin)[128], size_t *n, bool *has_sess,
                         uint8_t sess[16], uint64_t *seq, bool *has_feed, feed_commit *fc)
{
    *has_feed = false;
    *tmp = NULL;
    *fin = NULL;
    *n = 0;
    *has_sess = false;
    *seq = 0;
    if (!intent_unseal(buf, len))
        return false;
    char extra;
    char *line = buf, *next = strchr(line, '\n');
    size_t count;
    unsigned ver;
    if (!next)
        return false;
    *next = '\0';
    if (sscanf(line, "tsdb-intent %u %zu%c", &ver, &count, &extra) != 2 || (ver != 3 && ver != 6) || count < 1 ||
        count > 1u << 20)
        return false;
    *tmp = malloc(count * sizeof **tmp);
    *fin = malloc(count * sizeof **fin);
    if (!*tmp || !*fin)
        return false;
    for (line = next + 1; *n < count; line = next + 1) {
        next = strchr(line, '\n');
        if (next)
            *next = '\0';
        if (sscanf(line, "%95s %127s%c", (*tmp)[*n], (*fin)[*n], &extra) != 2 || !intent_names_valid((*tmp)[*n], (*fin)[*n]))
            return false;
        ++*n;
        if (!next)
            break;
    }
    if (*n != count)
        return false;
    if (ver == 6) { /* the feed line is the last */
        char *last = next ? strrchr(next + 1, '\n') : NULL;
        if (!next || !feed_line_parse(last ? last + 1 : next + 1, count, fc))
            return false;
        *has_feed = true;
        if (!last)
            return true;
        *last = '\0';
    }
    if (next) {
        line = next + 1;
        if (strchr(line, '\n') != NULL)
            return false;
        char hex[33];
        uint64_t sq = 0;
        if (sscanf(line, "session %32s %" SCNu64 "%c", hex, &sq, &extra) != 2 || strlen(hex) != 32 || sq == 0)
            return false;
        for (int k = 0; k < 16; k++) {
            int hi = hex_nibble(hex[2 * k]), lo = hex_nibble(hex[2 * k + 1]);
            if (hi < 0 || lo < 0)
                return false;
            sess[k] = (uint8_t)((hi << 4) | lo);
        }
        *has_sess = true;
        *seq = sq;
        return true;
    }
    return count >= 2;
}

/* ------------------------------------------------------ atomic drops */
/*
 * A drop (tsdb_drop_before, the TTL drop of the merge thread, a replica's apply of a DROP marker) retires several
 * parts by renaming each to retired_<name>. Renames are atomic one by one only, so with more than one part a drop
 * intent comes first: "tsdb-drop 1 <n>", the n part names in block order, "end <xxh64>", under the same txn_ names as
 * an insert's intent (intent_file_name). It is written, fdatasync'ed and its directory synced before the first
 * rename; the renames follow, then the caller's directory fsync, and only then is the intent unlinked (an unlink kept
 * with a rename lost would leave the drop half done and nothing to finish it). intents_recover rolls a complete one
 * forward at the open: every listed name still there is renamed retired_<name> (an .ec part retired_<name>.ec, as
 * db_retire_locked does, so r7-gc's load at the listing owns it), a name already retired_ is done, a name with neither
 * was retired and its file deleted (its last reference went, or the graveyard) before the intent's unlink. No other part
 * can carry that name: a process hands a block number out once, and an open, which counts on from the highest listed block
 * and may so give a dropped part's number again, does it only after its intents are done. A torn one was never synced
 * whole, so no rename followed it:
 * the drop never started and nothing is retired. Not covered, as for an insert's intent: an intent damaged on disk
 * after it was synced reads as torn; renames it already led to stay (they were synced before a crash only by luck).
 * One whose checksum holds but whose lines break the rules fails the open (damage). Drop intents are rolled forward
 * after every other intent (intents_recover: a settle's swap may be pending beside one).
 * The renames still run in block order (oldest first): with fsync off the intent is not synced, and a prefix of the
 * renames keeps every remaining key at its newest value. A failed write or sync of the intent retires nothing and
 * fails the call; for tsdb_drop_before it is fail-stop where a DROP marker is already in the log (a leader, eng_jr;
 * a replica, db->rp: drop_marker_logged), because the replicas carry out that marker whatever the leader does; the
 * retention drop logs no marker and is never fail-stop there. A drop of two parts or more now needs a new file: on a
 * full disk it fails until space is found (a drop of one part needs none). Cost: one fdatasync and one directory
 * fsync more per drop of two parts or more. With the change feed on tsdb_drop_before logs its marker first as well
 * (feed_drop_marker) and is fail-stop like a leader's; the open does it again from the marker (drop_redo).
 */
#define DROP_INTENT_HEAD "tsdb-drop 1 "

int drop_test_mutant;
void (*drop_test_hook)(eng *db, const char *name, size_t at);
void (*drop_test_intent_hook)(eng *db);
void (*drop_test_presync)(eng *db);
_Atomic int drop_test_intent_errno;
_Atomic bool drop_test_marker;
const char *drop_test_eio_name;
_Atomic int drop_test_intent_fails;

bool drop_marker_logged(eng *db) { return eng_jr(db) || db->rp || atomic_load(&db->feed_on) || drop_test_marker; }

bool drop_needs_intent(size_t n)
{
    return n > (drop_test_mutant == DROP_MUT_TWO ? 2u : 1u) && drop_test_mutant != DROP_MUT_NO_INTENT;
}

int drop_intent_prepare(eng *db, char (*const names)[96], size_t n, char intent[64], bool fail_stop)
{
    intent[0] = '\0';
    if (!drop_needs_intent(n))
        return 0;
    if (eng_check(db))
        return TSDB_ERR_IO;
    size_t cap = 32 + n * (sizeof names[0] + 1), len = 0;
    char *buf = malloc(cap);
    if (!buf)
        return TSDB_ERR_NOMEM;
    int r = snprintf(buf + len, cap - len, DROP_INTENT_HEAD "%zu\n", n);
    if (r > 0)
        len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    for (size_t i = 0; i < n && len + 1 < cap; i++) {
        r = snprintf(buf + len, cap - len, "%s\n", names[i]);
        if (r > 0)
            len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    }
    if (len + 1 < cap) {
        r = snprintf(buf + len, cap - len, "end %016" PRIx64 "\n", xxh64(buf, len, 0));
        if (r > 0)
            len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    }
    snprintf(intent, 64, INTENT_PREFIX "%d_%u.intent", (int)getpid(), atomic_fetch_add(&db->tmp_counter, 1));
    const bool sync = db->opt.fsync && drop_test_mutant != DROP_MUT_NO_SYNC;
    int inject = atomic_load(&drop_test_intent_errno);
    int fd = -1;
    int rc = 0, err = 0;
    if (inject < 0) { /* tests: simulate openat failing (no file created, no dir sync here) */
        rc = TSDB_ERR_IO;
        err = -inject;
        atomic_fetch_add(&drop_test_intent_fails, 1);
    } else {
        fd = openat(db->dirfd, intent, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        rc = fd < 0 || write_all(fd, buf, len) != 0 || (sync && tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
        err = errno;
        if (rc == 0 && inject > 0) {
            rc = TSDB_ERR_IO;
            err = inject;
            atomic_fetch_add(&drop_test_intent_fails, 1);
        }
        if (fd >= 0 && close(fd) != 0 && rc == 0) { /* on NFS, close sends the data to the server */
            rc = TSDB_ERR_IO;
            err = errno;
        }
    }
    free(buf);
    if (rc) { /* nothing retired: unlink the failed intent; on a non-fail-stop path a concurrent dir fsync may have
               * persisted its directory entry after write_all, so sync the directory after unlinking it too */
        if (fd >= 0)
            unlinkat(db->dirfd, intent, 0);
        intent[0] = '\0';
        if (fail_stop) {
            eng_fail(db, "write of a drop's intent", err);
        } else {
            fprintf(stderr, "tsdb: %s: write of a drop's intent: %s: nothing is dropped\n", db->dir, strerror(err));
            if (fd >= 0 && !eng_check(db) && drop_test_mutant != DROP_MUT_NO_SYNC)
                (void)eng_sync_dir(db, "fsync of the directory after unlinking a failed drop intent");
        }
        return rc;
    }
    if (drop_test_intent_hook)
        drop_test_intent_hook(db);
    if (drop_test_mutant != DROP_MUT_NO_SYNC &&
        eng_sync_dir(db, "fsync of the directory after writing a drop's intent") != 0)
        return TSDB_ERR_IO; /* failed (fail-stop): the intent's name may be durable, the next open decides */
    return 0;
}

void drop_retire_prepared_locked(eng *db, part **ps, size_t n, char intent[64], size_t *done)
{
    *done = 0;
    for (size_t i = 0; i < n && !eng_check(db); i++) { /* a rename failed: the engine failed, the open finishes it */
        char name[sizeof ps[i]->name];
        snprintf(name, sizeof name, "%s", ps[i]->name); /* the list's reference goes in db_retire_locked */
        ps[i]->dropped = true;                           /* an in-flight merge of it discards its result */
        if (drop_test_mutant == DROP_MUT_UNLINK_FIRST && intent[0] && i + 1 == n) {
            unlinkat(db->dirfd, intent, 0); /* planted: the unlink before the directory fsync (and the last rename) */
            intent[0] = '\0';
        }
        db_retire_locked(db, ps[i]);
        ++*done;
        if (drop_test_hook)
            drop_test_hook(db, name, i);
    }
}

int drop_retire_parts_locked(eng *db, part **ps, size_t n, char intent[64], size_t *done, bool fail_stop)
{
    intent[0] = '\0';
    *done = 0;
    if (n == 0)
        return 0;
    if (eng_check(db))
        return TSDB_ERR_IO;
    if (drop_needs_intent(n)) {
        char (*names)[sizeof ps[0]->name] = malloc(n * sizeof *names);
        if (!names)
            return TSDB_ERR_NOMEM;
        for (size_t i = 0; i < n; i++)
            snprintf(names[i], sizeof names[i], "%s", ps[i]->name);
        int rc = drop_intent_prepare(db, names, n, intent, fail_stop);
        free(names);
        if (rc != 0)
            return rc;
    }
    drop_retire_prepared_locked(db, ps, n, intent, done);
    return 0;
}

void drop_intent_done(eng *db, const char *intent)
{
    if (intent[0])
        unlinkat(db->dirfd, intent, 0); /* one left behind is rolled forward again at the open: it finds nothing */
}

/* 1: name is in the directory, 0: it is not, else an error (EIO and the like fail the open: read as "gone", a part
 * a drop named would stay listed while the rest is retired) */
static int drop_name_at(eng *db, const char *name)
{
    int r = faccessat(db->dirfd, name, F_OK, 0) == 0 ? 1 : errno == ENOENT ? 0 : TSDB_ERR_IO;
    if (drop_test_eio_name && strcmp(name, drop_test_eio_name) == 0) {
        errno = EIO;
        r = TSDB_ERR_IO;
    }
    return r < 0 && drop_test_mutant == DROP_MUT_EIO_AS_GONE ? 0 : r;
}

/* The same for a name in an insert's intent, with a line in the log. Read as "gone", a published part would make the rest of
 * the insert roll back, and a part that is not published yet would be left out of it. */
static int insert_name_at(eng *db, const char *intent, const char *name)
{
    int r = drop_name_at(db, name);
    if (r < 0)
        fprintf(stderr, "tsdb: insert intent %s: lookup of %s: %s: the open fails\n", intent, name, strerror(errno));
    return r;
}

/* One name of a drop intent at open: renamed retired_<name> when there, counted when already retired or deleted.
 * A part that a settle's swap replaced by its .ec (settled_<name> there: the swap, rolled forward by this open's
 * first pass or an earlier one, was cut before its renames were synced, so the drop listed the source) is retired
 * through its .ec: the .ec carries the same rows under the same rank, and left listed it would be the oldest part of
 * the dropped partition alone. */
static int drop_name_recover(eng *db, const char *file, const char *name, size_t cnt[3])
{
    char retired[200], settled[200], ec[200];
    snprintf(retired, sizeof retired, "retired_%s", name);
    if (drop_test_mutant == DROP_MUT_SKIP_EC && ec_file_name(name))
        return 0; /* planted: the .ec part is left listed */
    int r = drop_name_at(db, name);
    if (r == 1) {
        if (renameat(db->dirfd, name, db->dirfd, retired) != 0) {
            fprintf(stderr, "tsdb: %s: rolling drop intent %s forward: rename of %s: %s\n", db->dir, file, name,
                    strerror(errno));
            return TSDB_ERR_IO;
        }
        cnt[0]++;
        return 0;
    }
    if (r == 0 && (r = drop_name_at(db, retired)) == 1) {
        if (ec_file_name(name)) {
            /* R15: if P.ec was unsettled back to P.part (retiring P.ec -> retired_P.ec) while this drop intent
             * named P.ec, retire the same-stem P.part too so the drop never leaves a half-dropped partition. */
            size_t l = strlen(name) - (sizeof ".ec" - 1);
            char part_nm[200];
            snprintf(part_nm, sizeof part_nm, "%.*s.part", (int)l, name);
            int pr = drop_name_at(db, part_nm);
            if (pr == 1) {
                fprintf(stderr, "tsdb: %s: drop intent %s: %s was unsettled: its part %s goes in its place\n",
                        db->dir, file, name, part_nm);
                return drop_name_recover(db, file, part_nm, cnt);
            }
            if (pr < 0)
                return pr;
        }
        cnt[1]++;
        return 0;
    }
    if (r == 0 && part_file_name(name) && drop_test_mutant != DROP_MUT_NO_SETTLED) {
        size_t l = strlen(name) - (sizeof ".part" - 1);
        snprintf(ec, sizeof ec, "%.*s.ec", (int)l, name);
        snprintf(settled, sizeof settled, "settled_%s", name);
        if ((r = drop_name_at(db, settled)) == 1 || (r == 0 && (r = drop_name_at(db, ec)) == 1)) {
            fprintf(stderr, "tsdb: %s: drop intent %s: %s was settled: its .ec %s goes in its place\n", db->dir,
                    file, name, ec);
            return drop_name_recover(db, file, ec, cnt);
        }
    }
    if (r == 0 && ec_file_name(name)) {
        size_t l = strlen(name) - (sizeof ".ec" - 1);
        char part_nm[200];
        snprintf(part_nm, sizeof part_nm, "%.*s.part", (int)l, name);
        if ((r = drop_name_at(db, part_nm)) == 1) {
            fprintf(stderr, "tsdb: %s: drop intent %s: %s was unsettled: its part %s goes in its place\n",
                    db->dir, file, name, part_nm);
            return drop_name_recover(db, file, part_nm, cnt);
        }
    }
    if (r == 0) {
        cnt[2]++; /* retired and deleted before the crash (see above) */
        return 0;
    }
    fprintf(stderr, "tsdb: %s: rolling drop intent %s forward: %s: %s: the open fails\n", db->dir, file, name,
            strerror(errno));
    return r;
}

/* At open: a drop intent's roll-forward. Returns 1 when rolled forward (the caller syncs the directory before the
 * unlink), 0 when torn, or an error, which fails the open: an intent whose checksum holds but whose lines break the
 * rules (a count, a name that is no part's: a path, MANIFEST, a retired_ name) is damage or a bug, never torn. */
static int drop_intent_recover(eng *db, const char *file, char *buf, size_t len)
{
    char extra;
    size_t n = 0, cnt[3] = {0, 0, 0};
    char *line = buf, *next = NULL;
    if (!intent_unseal(buf, len)) {
        fprintf(stderr, "tsdb: %s: drop intent %s is torn: the drop never started, nothing is retired\n", db->dir,
                file);
        return 0;
    }
    bool ok = (next = strchr(line, '\n')) != NULL;
    if (ok) {
        *next = '\0';
        ok = sscanf(line, DROP_INTENT_HEAD "%zu%c", &n, &extra) == 1 && n >= 1 && n <= 1u << 20;
        line = next + 1;
    }
    /* first the whole list is checked: a damaged name renames nothing */
    for (size_t i = 0; ok && i < n; i++, line = next + 1) {
        next = strchr(line, '\n');
        size_t l = next ? (size_t)(next - line) : strlen(line);
        ok = l > 0 && l < 128 && (next != NULL) == (i + 1 < n);
        if (ok && drop_test_mutant != DROP_MUT_NO_VALIDATE) {
            char name[128];
            memcpy(name, line, l);
            name[l] = '\0';
            ok = part_file_name(name) || ec_file_name(name); /* a part's name, nothing else: no path, no MANIFEST */
        }
        if (!next)
            break;
    }
    if (!ok) {
        fprintf(stderr, "tsdb: %s: drop intent %s: its checksum holds but a line breaks the rules of a drop's names: "
                        "damage, the open fails\n", db->dir, file);
        return TSDB_ERR_CORRUPT;
    }
    line = strchr(buf, '\0') + 1;
    for (size_t i = 0; i < n; i++) {
        next = strchr(line, '\n');
        if (next)
            *next = '\0';
        int rc = drop_name_recover(db, file, line, cnt);
        if (rc < 0)
            return rc;
        if (next)
            line = next + 1;
    }
    fprintf(stderr, "tsdb: %s: drop intent %s rolled forward: %zu parts retired now, %zu were already, %zu deleted\n",
            db->dir, file, cnt[0], cnt[1], cnt[2]);
    return 1;
}

int intents_test_mutant;

/* At open: finish committed inserts that a crash interrupted, roll back the others. */
int intents_recover(eng *db)
{
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    bool any = false, synced = false;
    int rc = 0;
    /* Two passes: drop intents last. A drop does not wait for a settle (drop_settle_locked), so a settle's swap
     * intent and a drop's can both be on disk, and the order decides. The swap first: rolled forward, its source is
     * settled_ and its .ec listed, and the drop retires the .ec in the source's place (drop_name_recover); rolled
     * back, the drop retires the source. The drop first would be wrong where the drop named the .ec but the swap's
     * renames were lost with the power (the drop's intent name reached the disk before the directory fsync that would
     * have made them durable): the .ec "deleted", then listed by the swap's roll-forward, alone in its partition.
     * An insert's intent goes first for the same reason (its renames, lost, are redone; then the drop retires them). */
    const int drop_pass = drop_test_mutant == DROP_MUT_DROP_FIRST ? 0 : 1;
    for (int pass = 0; pass < 2 && rc == 0; pass++) {
        if (pass > 0)
            rewinddir(d);
        /* readdir returning NULL with errno set is a read error, never the end: an intent skipped would leave a
         * half-committed insert (ha.md 15.5, "damage is never silent") */
        for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
            if (!intent_file_name(e->d_name))
                continue; /* only the names parts_commit writes: a user's txn_* file in a volume is not read, nor
                           * deleted */
            int fd = openat(db->dirfd, e->d_name, O_RDONLY | O_CLOEXEC);
            struct stat st;
            char *buf = NULL;
            /* The process that wrote it may have died before its syncs. The content decides whether it is rolled forward, and
             * the renames then rely on its name: without the directory first, a power loss could keep some of them and
             * lose the intent that finishes the rest. */
            if (fd >= 0 && db->opt.fsync &&
                (ondisk_file(fd, "txn_") != 0 || (!synced && ondisk_dir(db->dirfd, "dir-of-txn_") != 0))) {
                close(fd);
                rc = TSDB_ERR_IO;
                break;
            }
            synced = true;
            if (fd < 0 || fstat(fd, &st) != 0 || !(buf = malloc((size_t)st.st_size + 1)) ||
                pread(fd, buf, (size_t)st.st_size, 0) != st.st_size) {
                fprintf(stderr, "tsdb: cannot read the insert intent %s: %s\n", e->d_name,
                        buf || fd < 0 ? strerror(errno ? errno : EIO) : "out of memory");
                rc = buf || fd < 0 ? TSDB_ERR_IO : TSDB_ERR_NOMEM;
                free(buf);
                if (fd >= 0)
                    close(fd);
                break;
            }
            close(fd);
            bool is_drop = (size_t)st.st_size >= sizeof DROP_INTENT_HEAD - 1 &&
                           memcmp(buf, DROP_INTENT_HEAD, sizeof DROP_INTENT_HEAD - 1) == 0;
            if (is_drop != (pass == drop_pass)) {
                free(buf);
                continue;
            }
            char (*tmp)[96] = NULL, (*fin)[128] = NULL;
            size_t n;
            bool has_sess = false;
            uint8_t isess[16];
            uint64_t iseq = 0;
            bool has_feed = false, keep = false; /* keep: until its marker is in the log (feed_open_finish) */
            feed_commit fc;
            bool forward = false; /* rolled forward: its parts are under their final names, by this open or not */
            if ((size_t)st.st_size >= sizeof INTENT_V4_HEAD - 1 &&
                memcmp(buf, INTENT_V4_HEAD, sizeof INTENT_V4_HEAD - 1) == 0) {
                /* R7: a settle's swap (an .ec part for each source, the source renamed settled_): its own recovery,
                 * which syncs the directory itself before it returns, so the intent's unlink below cannot pass its
                 * renames */
                rc = ecswap_recover(db, e->d_name, buf, (size_t)st.st_size);
            } else if ((size_t)st.st_size >= sizeof INTENT_V5_HEAD - 1 &&
                       memcmp(buf, INTENT_V5_HEAD, sizeof INTENT_V5_HEAD - 1) == 0) {
                rc = ecapply_recover(db, e->d_name, buf, (size_t)st.st_size); /* R8: a replica's apply of MK_COLD */
            } else if (is_drop) {
                int r = drop_intent_recover(db, e->d_name, buf, (size_t)st.st_size);
                rc = r < 0 ? r : 0;
                forward = r > 0;
            } else if (!intent_parse(buf, (size_t)st.st_size, &tmp, &fin, &n, &has_sess, isess, &iseq,
                                     &has_feed, &fc)) {
                fprintf(stderr, "tsdb: insert intent %s is torn: the insert is rolled back\n", e->d_name);
            } else {
                size_t missing = 0, renamed = 0;
                for (size_t i = 0; i < n && rc == 0; i++) {
                    int t = insert_name_at(db, e->d_name, tmp[i]);
                    int f = t == 0 ? insert_name_at(db, e->d_name, fin[i]) : 0;
                    if (t < 0 || f < 0)
                        rc = TSDB_ERR_IO;
                    else if (!t)
                        f ? renamed++ : missing++;
                }
                if (rc) {
                    /* the intent stays for the next open */
                } else if (has_feed && !missing && !renamed && !feed_links_there(db, &fc, fin, n)) {
                    fprintf(stderr, "tsdb: a link of insert intent %s never reached the disk: the insert is rolled "
                                    "back\n", e->d_name);
                } else if (missing && !renamed) {
                    fprintf(stderr,
                            "tsdb: %zu of the %zu parts of insert intent %s are gone: the insert is rolled back\n",
                            missing, n, e->d_name);
                } else {
                    forward = true;
                    for (size_t i = 0; i < n && rc == 0; i++) {
                        int t = insert_name_at(db, e->d_name, tmp[i]);
                        if (t == 0)
                            continue;
                        /* Both names there: this insert published the part, and the tmp file is another process's, which
                         * had the same pid (always 1 in a container) and counts from 0 as well. Such an intent is one
                         * whose unlink a power cut took back; renamed, a few rows of the later process would replace the
                         * whole part. The file goes with the other temporaries (load_parts). With the final name gone
                         * again (merged or dropped) no later process's file can be here: load_parts syncs the directory,
                         * the intent's unlink with it, before a process names its first temporary. */
                        int there = t < 0 ? t : insert_name_at(db, e->d_name, fin[i]);
                        if (there < 0) { /* never read as "not there": the rename could replace a part */
                            rc = TSDB_ERR_IO;
                            break;
                        }
                        if (there && intents_test_mutant != INTENTS_MUT_OVERWRITE) {
                            fprintf(stderr, "tsdb: insert intent %s: %s is there already: %s is not its file and stays "
                                            "out\n", e->d_name, fin[i], tmp[i]);
                            continue;
                        }
                        if (renameat(db->dirfd, tmp[i], db->dirfd, fin[i]) != 0) {
                            fprintf(stderr, "tsdb: rolling insert intent %s forward: rename of %s: %s\n", e->d_name,
                                    tmp[i], strerror(errno));
                            rc = TSDB_ERR_IO;
                        }
                    }
                    if (rc == 0 && has_sess && db->sess) {
                        sess_tab_record(db->sess, isess, iseq);
                        rc = sess_tab_save_eng(db, db->opt.fsync);
                    }
                    if (rc == 0 && has_feed && atomic_load(&db->feed_on)) {
                        rc = feed_note_intent(db, e->d_name, &fc, fin, n);
                        keep = rc == 0;
                    }
                }
            }
            free(tmp);
            free(fin);
            free(buf);
            /* The renames of a roll-forward reach the disk before the intent's unlink can: until the directory is
             * synced its operations are durable in any order, and a power cut that kept the unlink but lost a rename
             * would leave no intent and a tmp_ part, which the open then removes: the insert half there. This holds
             * whoever renamed: parts found under their final names may be renamed in the page cache only (a writer
             * killed before its directory fsync, an open killed in this loop, or one whose fsync below failed), so the
             * sync runs for every intent rolled forward, also when this open renamed nothing. A rolled-back intent
             * renamed nothing; its unlink needs no order (its tmp files go after it, and an intent found again with
             * them gone is rolled back again). */
            if (rc == 0 && forward && db->opt.fsync && intents_test_mutant != INTENTS_MUT_UNLINK_FIRST &&
                tsdb_fsync(db->dirfd) != 0) {
                fprintf(stderr, "tsdb: rolling insert intent %s forward: fsync of the directory: %s: the open fails\n",
                        e->d_name, strerror(errno));
                rc = TSDB_ERR_IO;
            }
            if (rc == 0 && !keep) {
                /* the tmp files of a rolled-back insert go with the other tmp files, after this */
                if (unlinkat(db->dirfd, e->d_name, 0) != 0 && errno != ENOENT)
                    rc = TSDB_ERR_IO;
                any = true;
            }
        }
        if (rc == 0 && errno != 0) {
            fprintf(stderr, "tsdb: reading the directory failed: %s: the open fails\n", strerror(errno));
            rc = TSDB_ERR_IO;
        }
    }
    closedir(d);
    if (rc == 0 && any && db->opt.fsync && tsdb_fsync(db->dirfd) != 0)
        return TSDB_ERR_IO; /* at open: the open fails */
    return rc;
}

#ifdef TSDB_TEST_HOOKS
/* Test hook (design heal 12.1; tests/test_harness_hooks.c): damage that only the mapping shows. The page of p->map that
 * holds byte `off` is replaced, MAP_FIXED, by a private anonymous copy of itself with that byte flipped (xor 0xff), so
 * every reader through the mapping in this process sees the flip, the file on disk and its hashes (pread, scrub, another
 * process) do not. Unlike a bad page in the page cache, the copy is not connected to the file: a write of the range
 * does not replace it, part_test_private_restore does. TSDB_HARNESS_MUTANT (flipwrongbyte, flipnocopy) plants bugs in
 * the hook for tests/test_harness_hooks.c. 0, or a negative TSDB_ERR_*. */
static int hmut(const char *name)
{
    const char *m = getenv("TSDB_HARNESS_MUTANT");
    return m && !strcmp(m, name);
}

int part_test_private_flip(part *p, size_t off)
{
    if (!p || !p->map || off >= p->map_len)
        return TSDB_ERR_INVALID;
    size_t pg = (size_t)sysconf(_SC_PAGESIZE), a = off & ~(pg - 1);
    size_t n = p->map_len - a < pg ? p->map_len - a : pg;
    uint8_t *tmp = malloc(pg);
    if (!tmp)
        return TSDB_ERR_NOMEM;
    memcpy(tmp, p->map + a, n);
    tmp[(hmut("flipwrongbyte") ? (off - a + 1) % pg : off - a)] ^= 0xff;
    void *r = mmap((void *)(p->map + a), pg, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0);
    if (r == MAP_FAILED) {
        free(tmp);
        return TSDB_ERR_IO;
    }
    if (!hmut("flipnocopy"))
        memcpy(r, tmp, n);
    free(tmp);
    return mprotect(r, pg, PROT_READ) == 0 ? 0 : TSDB_ERR_IO;
}

/* The other half of the hook: what a page cache does after a repair. A bad cached page is replaced by the next write of
 * its range, and the mapping then shows the file; the private copy above is not connected to the file, so a test calls
 * this right after its repair write (the engine's repair code never does: it must work on a real page cache). The page
 * of byte `off` is mapped from the part's file again, MAP_SHARED|MAP_FIXED, `dirfd` being the directory that holds it. */
int part_test_private_restore(part *p, int dirfd, size_t off)
{
    if (!p || !p->map || off >= p->map_len)
        return TSDB_ERR_INVALID;
    size_t pg = (size_t)sysconf(_SC_PAGESIZE), a = off & ~(pg - 1);
    int fd = openat(dirfd, p->name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return TSDB_ERR_IO;
    void *r = hmut("norestore") ? (void *)p->map : mmap((void *)(p->map + a), pg, PROT_READ, MAP_SHARED | MAP_FIXED, fd, (off_t)a);
    close(fd);
    return r == MAP_FAILED ? TSDB_ERR_IO : 0;
}

/* TSDB_TEST_CRC32=1: the writers keep 32-bit granule hashes (GF_CRC), for the tests of parts written before the 64-bit
 * hash (heal P1). The part writer takes it from here; until the 64-bit hash exists every part is 32-bit and it changes
 * nothing. Read once. */
bool part_test_crc32(void)
{
    static _Atomic int v = -1;
    int r = atomic_load_explicit(&v, memory_order_relaxed);
    if (r < 0) {
        const char *e = getenv("TSDB_TEST_CRC32");
        r = e && atoi(e) != 0;
        atomic_store_explicit(&v, r, memory_order_relaxed);
    }
    return r;
}
#endif
