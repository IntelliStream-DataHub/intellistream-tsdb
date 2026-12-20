/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Per-volume opt-in lossy compression catalog (docs/design-lossy.md Track L2/L3).
 *
 * File format (LOSSY, append-only, 32-byte records):
 *   [0..3]   u32 check     low 32 bits of xxh64(rec + 4, 28, file_offset)
 *   [4..7]   u32 series    local series id
 *   [8..15]  i64 from_ts   effective timestamp (inclusive)
 *   [16]     u8  mode      QUANT_NONE .. QUANT_BOUND
 *   [17]     i8  exp       STEP10 / STEP2 / MANTISSA exponent (0 for NONE / BOUND)
 *   [18..19] u16 flags     bit 0 = LOSSY_REC_CREATE (all other bits must be 0)
 *   [20..23] u32 reserved  must be 0
 *   [24..31] f64 band      QUANT_BOUND error bound e > 0 (0.0 for all other modes)
 *
 * Lock order (never inverted):
 *   flush_lock > cls_rw > series.append_lock > lossy_lock > meta_lock > lossy_rw
 */
#include "internal.h"
#include "busguard.h"
#include "ecskip.h"
#include "feed.h"
#include "lossy.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef TSDB_TEST_HOOKS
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

static uint32_t lossy_rec_check(const uint8_t *rec, uint64_t off)
{
    return (uint32_t)xxh64(rec + 4, LOSSY_REC_SIZE - 4, off);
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
    if (in->mode < TSDB_LOSSY_NONE || in->mode > TSDB_LOSSY_BOUND)
        return false;
    if (in->exp < -128 || in->exp > 127)
        return false;
    quant_cfg c = {
        .mode = (uint8_t)in->mode,
        .exp = (int8_t)in->exp,
        .band = in->band,
    };
    if (!quant_cfg_valid(type, &c))
        return false;
    if (c.mode != QUANT_BOUND) {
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
        return;
    }
    out->mode = (tsdb_lossy_mode)in->cfg.mode;
    out->exp = in->cfg.exp;
    out->band = in->cfg.band;
    out->from_ts = in->from_ts;
}

static bool quant_cfg_equal(const quant_cfg *a, const quant_cfg *b)
{
    if (a->mode != b->mode || a->exp != b->exp)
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
    bool now_lossy = cfg->mode != QUANT_NONE;
    if (!was_lossy && now_lossy)
        ls->active_lossy_series++;
    else if (was_lossy && !now_lossy && ls->active_lossy_series > 0)
        ls->active_lossy_series--;
    return 0;
}

static void lossy_free_entries(lossy_state *ls)
{
    for (size_t i = 0; i < ls->cap; i++)
        free(ls->h[i].e);
    free(ls->h);
    ls->h = NULL;
    ls->cap = 0;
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

/* Re-reads META to check whether requires=lossy is present (for M1 read-only race re-check). */
static bool meta_has_lossy_word(int dirfd)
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
    return (feats & META_REQ_LOSSY) != 0;
}

static int lossy_read_fd(eng *db, int fd, uint64_t fsz, bool read_only, uint64_t from_off, bool allow_finer,
                         bool is_reload)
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
    uint64_t nrecs = (fsz - from_off) / LOSSY_REC_SIZE;
    bool partial_tail = (fsz - from_off) % LOSSY_REC_SIZE != 0;
    uint32_t nseries = eng_series_count(db);
    uint64_t applied_off = from_off;
    uint64_t scan_off = from_off;
    bool had_prior_deferred = !allow_finer && db->lossy.size < from_off;
    bool had_deferred = false;
    bool any_lossy = atomic_load_explicit(&db->has_lossy, memory_order_relaxed);
    uint8_t rec[LOSSY_REC_SIZE];
    uint32_t prev_sid = UINT32_MAX;
    bool prev_create = false;
    int rc = 0;

    for (uint64_t i = 0; i < nrecs; i++) {
        uint64_t off = from_off + i * LOSSY_REC_SIZE;
        ssize_t r = pread(fd, rec, LOSSY_REC_SIZE, (off_t)off);
        if (r != LOSSY_REC_SIZE) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint32_t sid;
        int64_t ft;
        quant_cfg cfg;
        uint16_t fl;
        if (!lossy_rec_unpack(rec, off, &sid, &ft, &cfg, &fl)) {
            /* Torn tail vs mid-file corruption: any valid record after this is damage. */
            for (uint64_t j = i + 1; j < nrecs; j++) {
                uint64_t off2 = from_off + j * LOSSY_REC_SIZE;
                if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)off2) == LOSSY_REC_SIZE &&
                    lossy_rec_unpack(rec, off2, &sid, &ft, &cfg, &fl)) {
                    fprintf(stderr, "tsdb: %s is damaged at offset %llu, before valid records\n", LOSSY_FILE,
                            (unsigned long long)off);
                    rc = TSDB_ERR_CORRUPT;
                    break;
                }
            }
            if (rc == 0 && !read_only)
                rc = lossy_save_tail(&db->lossy, fd, off, fsz);
            break;
        }
        /* Readers (followers / RO opens) read SERIES before LOSSY; stop at the first record for a series not yet in
         * SERIES and pick it up on the next reload (mirrors src/classes.c:317-323). */
        if (sid >= nseries && read_only)
            break;
        /* S5: trailing create-flagged remnant naming the next uncommitted series id -> cut on writer open.
         * Also tolerate a torn/unwritten trailing record after valid create-remnant records when no later record
         * unpacks validly (e.g. multi-record create pwrite cut by crash). */
        if (sid == nseries && (fl & LOSSY_REC_CREATE)) {
            bool all_remnant = true;
            for (uint64_t j = i + 1; j < nrecs; j++) {
                uint64_t off2 = from_off + j * LOSSY_REC_SIZE;
                uint32_t s2;
                int64_t ft2;
                quant_cfg c2;
                uint16_t fl2;
                if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)off2) != LOSSY_REC_SIZE) {
                    all_remnant = false;
                    break;
                }
                if (!lossy_rec_unpack(rec, off2, &s2, &ft2, &c2, &fl2)) {
                    /* Invalid record: part of torn tail iff no subsequent record unpacks validly. */
                    for (uint64_t k = j + 1; k < nrecs; k++) {
                        uint64_t off3 = from_off + k * LOSSY_REC_SIZE;
                        if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)off3) == LOSSY_REC_SIZE &&
                            lossy_rec_unpack(rec, off3, &s2, &ft2, &c2, &fl2)) {
                            all_remnant = false;
                            break;
                        }
                    }
                    break;
                }
                if (s2 != nseries || !(fl2 & LOSSY_REC_CREATE)) {
                    all_remnant = false;
                    break;
                }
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
        /* Follower full reload re-scanning past a deferred finer record skips records already applied by an earlier
         * lossy_reload_nonfiner pass. */
        if (read_only && sid < db->lossy.cap && off < db->lossy.h[sid].next_off) {
            prev_sid = sid;
            prev_create = is_create;
            scan_off = off + LOSSY_REC_SIZE;
            if (!had_deferred)
                applied_off = scan_off;
            continue;
        }
        /* F7/W15: on follower non-finer reload, defer any finer record AND any later record of that same series
         * without blocking creates or coarser records of other series; follow_refresh applies deferred entries once
         * the new MANIFEST view is swapped in. */
        if (!allow_finer && sid < db->lossy.cap && db->lossy.h[sid].deferred) {
            had_deferred = true;
            prev_sid = UINT32_MAX;
            prev_create = false;
            scan_off = off + LOSSY_REC_SIZE;
            continue;
        }
        /* S3: a create's run is contiguous and precedes every other record of its id; first record of the run
         * replaces (must start an empty history), subsequent create records of the same contiguous run append. */
        bool is_create_first = false;
        if (is_create) {
            bool same_run = prev_create && prev_sid == sid;
            if (!same_run) {
                if (sid < db->lossy.cap && db->lossy.h[sid].n > 0) {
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
                    scan_off = off + LOSSY_REC_SIZE;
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
        db->lossy.h[sid].next_off = off + LOSSY_REC_SIZE;
        prev_sid = sid;
        prev_create = is_create;
        if (cfg.mode != QUANT_NONE)
            any_lossy = true;
        scan_off = off + LOSSY_REC_SIZE;
        if (!had_deferred)
            applied_off = scan_off;
    }

    if (rc == 0 && partial_tail && !db->lossy.has_cut && !read_only)
        rc = lossy_save_tail(&db->lossy, fd, applied_off, fsz);
    /* Advance cursors: size stays at the first deferred record (if any), nonfiner_size tracks the full scanned prefix. */
    if (!had_prior_deferred)
        db->lossy.size = applied_off;
    if (scan_off > db->lossy.nonfiner_size)
        db->lossy.nonfiner_size = scan_off;
    if (allow_finer && rc == 0 && applied_off >= db->lossy.nonfiner_size) {
        for (size_t s = 0; s < db->lossy.cap; s++)
            db->lossy.h[s].deferred = false;
    }
    if (any_lossy)
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
    return rc;
}

int lossy_open(eng *db, bool read_only)
{
    db->lossy.fd = -1;
    db->lossy.size = 0;
    db->lossy.nonfiner_size = 0;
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
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    int rc = lossy_read_fd(db, fd, (uint64_t)st.st_size, read_only, 0, true, false);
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
    uint64_t start_off = allow_finer ? db->lossy.size : db->lossy.nonfiner_size;
    int rc = fsz == start_off ? 0 : lossy_read_fd(db, fd, fsz, true, start_off, allow_finer, true);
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

static int lossy_ensure_file_locked(eng *db)
{
    if (eng_check(db) != 0 || db->lossy.broken)
        return TSDB_ERR_IO;
    if (!atomic_load_explicit(&db->lossy_req, memory_order_acquire)) {
        int rc = meta_require_eng(db, META_REQ_LOSSY);
        if (rc)
            return rc;
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
    }
    if (db->lossy.fd >= 0)
        return 0;
    int fd = openat(db->dirfd, LOSSY_FILE, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0)
        return TSDB_ERR_IO;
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
    mk m;
    memset(&m, 0, sizeof m);
    m.type = MK_LOSSY;
    m.span = 1;
    m.u.lossy = (mk_lossy){
        .series = sid,
        .mode = (uint8_t)cfg->mode,
        .exp = cfg->exp,
        .rec_flags = rec_flags,
        .from_ts = from_ts,
        .band = cfg->band,
        .record_off = off,
    };
    return jr_markers(db, &m, 1, "a LOSSY marker was appended but its commit point did not come");
}

static int lossy_append_record_locked(eng *db, uint32_t sid, int64_t from_ts, const quant_cfg *cfg, uint16_t flags,
                                      uint64_t *off_out)
{
    if (eng_check(db) != 0 || db->lossy.broken)
        return TSDB_ERR_IO;
    int rc = lossy_ensure_file_locked(db);
    if (rc)
        return rc;
    uint64_t off = db->lossy.size;
    rc = lossy_emit_marker_locked(db, sid, from_ts, cfg, flags, off);
    if (rc)
        return rc;
    uint8_t rec[LOSSY_REC_SIZE];
    lossy_rec_pack(rec, off, sid, from_ts, cfg, flags);
    ssize_t wr = pwrite(db->lossy.fd, rec, LOSSY_REC_SIZE, (off_t)off);
    if (wr != LOSSY_REC_SIZE || (db->opt.fsync && tsdb_fdatasync(db->lossy.fd) != 0)) {
        db->lossy.broken = true;
        eng_fail(db, "append to LOSSY", wr >= 0 && wr != LOSSY_REC_SIZE ? ENOSPC : errno);
        return TSDB_ERR_IO;
    }
    db->lossy.size = off + LOSSY_REC_SIZE;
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
    uint64_t expected_off; /* replica apply only */
    bool pinned;
    bool locked;
};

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

    pthread_mutex_lock(&db->lossy_lock);
    c->locked = true;

    if (eng_check(db) != 0 || db->lossy.broken) {
        rc = TSDB_ERR_IO;
        goto fail;
    }

    /* Pre-allocate history capacity and record buffer before marker / disk writes. */
    pthread_rwlock_wrlock(&db->lossy_rw);
    rc = hist_reserve_n_locked(&db->lossy, next_id, (uint32_t)c->nhist);
    pthread_rwlock_unlock(&db->lossy_rw);
    if (rc != 0)
        goto fail;

    rc = lossy_ensure_file_locked(db);
    if (rc != 0)
        goto fail;

    uint64_t off = db->lossy.size;
    size_t total_bytes = c->nhist * LOSSY_REC_SIZE;
    uint8_t *recs = malloc(total_bytes);
    if (!recs) {
        rc = TSDB_ERR_NOMEM;
        goto fail;
    }
    for (size_t i = 0; i < c->nhist; i++)
        lossy_rec_pack(recs + i * LOSSY_REC_SIZE, off + i * LOSSY_REC_SIZE, next_id, c->from_ts[i], &c->cfgs[i],
                       LOSSY_REC_CREATE);

    if (c->is_replica_apply) {
        if (c->expected_off < db->lossy.size) {
            /* Partial replay: verify already-written LOSSY records match marker byte-for-byte. */
            if (c->expected_off + total_bytes > db->lossy.size) {
                free(recs);
                rc = TSDB_ERR_CORRUPT;
                goto fail;
            }
            for (size_t i = 0; i < c->nhist; i++)
                lossy_rec_pack(recs + i * LOSSY_REC_SIZE, c->expected_off + i * LOSSY_REC_SIZE, next_id,
                               c->from_ts[i], &c->cfgs[i], LOSSY_REC_CREATE);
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
        /* S5: Emit ONE MK_LOSSY(MK_LOSSY_CREATE) carrying series metadata + whole history, with ZERO MK_SERIES. */
        uint8_t *hbuf = malloc(c->nhist * MK_LOSSY_HIST_ENTRY);
        if (!hbuf) {
            free(recs);
            rc = TSDB_ERR_NOMEM;
            goto fail;
        }
        for (size_t i = 0; i < c->nhist; i++)
            mk_lossy_hist_put(hbuf, (uint32_t)i, c->cfgs[i].mode, c->cfgs[i].exp, c->from_ts[i], c->cfgs[i].band);
        mk m;
        memset(&m, 0, sizeof m);
        m.type = MK_LOSSY;
        m.flags = MK_LOSSY_CREATE;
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
    if (nhist == 1 && hist[0].mode == TSDB_LOSSY_NONE)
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
        };
        bool created = false;
        rc = eng_series_ex_hook(db, name, type, (uint8_t)flags, id, &created, create_lossy_pre_sync,
                                create_lossy_post_sync, &ctx);
        if (rc == 0 && !created) {
            /* Existing series: accept idempotent retry iff its full history matches requested history. */
            pthread_rwlock_rdlock(&db->lossy_rw);
            bool match = (*id < db->lossy.cap && db->lossy.h[*id].n == nhist);
            for (size_t i = 0; match && i < nhist; i++) {
                const lossy_entry *e = &db->lossy.h[*id].e[i];
                match = e->from_ts == fts[i] && quant_cfg_equal(&e->cfg, &cfgs[i]);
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
    if (!lossy || lossy->mode == TSDB_LOSSY_NONE)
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
        return 0;
    }
    if (cur_n >= TSDB_LOSSY_HISTORY_MAX)
        return TSDB_ERR_INVALID;
    *need_write = true;
    return 0;
}

static int eng_series_set_lossy_impl(eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts,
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
        return 0;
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
            return 0;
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
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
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
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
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
            const quant_cfg *c = &h->e[i].cfg;
            if (c->mode == QUANT_NONE)
                continue;
            if (c->mode == QUANT_MANTISSA) {
                double r = quant_rel_error(c);
                if (r > mr)
                    mr = r;
                fl |= TSDB_LOSSY_F_REL;
            } else {
                double a = quant_abs_error(type, c);
                if (a > ma)
                    ma = a;
                fl |= TSDB_LOSSY_F_ABS;
            }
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
        return h->e[last].cfg.mode != QUANT_NONE ? &h->e[last].cfg : NULL;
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
    return h->e[lo].cfg.mode != QUANT_NONE ? &h->e[lo].cfg : NULL;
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
        active = cs < db->lossy.cap && db->lossy.h[cs].n > 0;
    } else {
        for (size_t i = 0; i < n; i++) {
            uint32_t s = series[i];
            if (s < db->lossy.cap && db->lossy.h[s].n > 0) {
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
        const lossy_hist *h = (s < db->lossy.cap && db->lossy.h[s].n > 0) ? &db->lossy.h[s] : NULL;
        if (!h) {
            size_t j = i + 1;
            if (!series) {
                j = n;
            } else {
                while (j < n && (series[j] == s || series[j] >= db->lossy.cap || db->lossy.h[series[j]].n == 0))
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

void lossy_note_qstats(eng *db, uint32_t sid, int64_t start, int64_t end, uint64_t snap_finer_seq)
{
    if (!cur_qstats || cur_qstats_probe || start >= end)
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
            if (c->mode == QUANT_NONE)
                continue;
            if (c->mode == QUANT_MANTISSA) {
                double r = quant_rel_error(c);
                if (r > mr)
                    mr = r;
                fl |= TSDB_LOSSY_F_REL;
            } else {
                double a = quant_abs_error(type, c);
                if (a > ma)
                    ma = a;
                fl |= TSDB_LOSSY_F_ABS;
            }
        }
    }
    pthread_rwlock_unlock(&db->lossy_rw);
    if (fl)
        qstats_note_lossy(cur_qstats, ma, mr, fl);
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
    if (ml->record_off % LOSSY_REC_SIZE != 0)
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
    int rc = 0;
    for (uint32_t i = 0; i < ml->nhist; i++) {
        uint8_t em;
        int8_t ee;
        int64_t ft;
        double eb;
        mk_lossy_hist_get(ml->hist, i, &em, &ee, &ft, &eb);
        cfgs[i] = (quant_cfg){.mode = em, .exp = ee, .band = eb};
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
                size_t total = (size_t)ml->nhist * LOSSY_REC_SIZE;
                uint8_t *want = malloc(total);
                uint8_t *have = malloc(total);
                if (!want || !have) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    for (uint32_t i = 0; i < ml->nhist; i++)
                        lossy_rec_pack(want + (size_t)i * LOSSY_REC_SIZE, ml->record_off + (uint64_t)i * LOSSY_REC_SIZE,
                                       ml->series, fts[i], &cfgs[i], LOSSY_REC_CREATE);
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
    quant_cfg cfg = {.mode = ml->mode, .exp = ml->exp, .band = ml->band};
    if (!quant_cfg_valid(stype, &cfg)) {
        fprintf(stderr, "tsdb: %s: LOSSY marker for series %" PRIu32 " has invalid mode/param for type %d\n",
                db->dir, ml->series, stype);
        return TSDB_ERR_CORRUPT;
    }
    if (ml->record_off % LOSSY_REC_SIZE != 0) {
        fprintf(stderr, "tsdb: %s: LOSSY marker offset %" PRIu64 " is not aligned to %u\n", db->dir, ml->record_off,
                (unsigned)LOSSY_REC_SIZE);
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
        uint8_t have[LOSSY_REC_SIZE], want[LOSSY_REC_SIZE];
        lossy_rec_pack(want, ml->record_off, ml->series, ml->from_ts, &cfg, ml->rec_flags);
        ssize_t r = db->lossy.fd >= 0 ? pread(db->lossy.fd, have, LOSSY_REC_SIZE, (off_t)ml->record_off) : -1;
        pthread_mutex_unlock(&db->lossy_lock);
        if (r != LOSSY_REC_SIZE || memcmp(have, want, LOSSY_REC_SIZE) != 0) {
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

/* ---- Offline historical requantization (Milestone 2c, docs/design-lossy.md D11/D19) ---- */

/* Durably updates LOSSY so every series in `upd[0..nupd-1]` has entry (TSDB_LOSSY_TS_ALL, cfg)
 * followed by its preserved existing entries [keep_from_idx .. old_n - 1].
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
    int rc = lossy_ensure_file_locked(db);
    if (rc != 0) {
        pthread_mutex_unlock(&db->lossy_lock);
        return rc;
    }
    bool need_rewrite = false;
    for (size_t i = 0; i < nupd; i++) {
        if (upd[i].replace_existing) {
            need_rewrite = true;
            break;
        }
    }
    if (!need_rewrite) {
        /* Fast path: every update is a fresh lossless series (h->n == 0) getting TSDB_LOSSY_TS_ALL. */
        for (size_t i = 0; i < nupd && rc == 0; i++)
            rc = lossy_persist_and_push_locked(db, upd[i].sid, TSDB_LOSSY_TS_ALL, &upd[i].cfg, 0, 0);
        pthread_mutex_unlock(&db->lossy_lock);
        return rc;
    }

    /* General path: atomically rewrite LOSSY via LOSSY.tmp -> fdatasync -> renameat -> dir fsync. */
    uint32_t nseries = eng_series_count(db);
    uint8_t *replaced = calloc(nseries ? nseries : 1, 1);
    if (!replaced) {
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < nupd; i++) {
        if (upd[i].sid < nseries)
            replaced[upd[i].sid] = 1;
    }

    uint64_t old_sz = db->lossy.size;
    if (old_sz % LOSSY_REC_SIZE != 0) {
        free(replaced);
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_CORRUPT;
    }
    size_t extra_keep = 0;
    pthread_rwlock_rdlock(&db->lossy_rw);
    for (size_t i = 0; i < nupd; i++) {
        uint32_t sid = upd[i].sid;
        if (sid < db->lossy.cap && upd[i].keep_from_idx < db->lossy.h[sid].n)
            extra_keep += (size_t)(db->lossy.h[sid].n - upd[i].keep_from_idx);
    }
    pthread_rwlock_unlock(&db->lossy_rw);

    uint64_t old_nrecs = old_sz / LOSSY_REC_SIZE;
    size_t max_out = (size_t)old_sz + (nupd + extra_keep) * LOSSY_REC_SIZE;
    uint8_t *out_buf = malloc(max_out ? max_out : 1);
    if (!out_buf) {
        free(replaced);
        pthread_mutex_unlock(&db->lossy_lock);
        return TSDB_ERR_NOMEM;
    }
    uint64_t out_off = 0;
    uint8_t rec[LOSSY_REC_SIZE];
    for (uint64_t i = 0; i < old_nrecs; i++) {
        uint64_t roff = i * LOSSY_REC_SIZE;
        if (pread(db->lossy.fd, rec, LOSSY_REC_SIZE, (off_t)roff) != LOSSY_REC_SIZE) {
            rc = TSDB_ERR_IO;
            break;
        }
        uint32_t rsid;
        int64_t rft;
        quant_cfg rcfg;
        uint16_t rfl;
        if (!lossy_rec_unpack(rec, roff, &rsid, &rft, &rcfg, &rfl)) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (rsid < nseries && replaced[rsid])
            continue;
        lossy_rec_pack(out_buf + out_off, out_off, rsid, rft, &rcfg, rfl);
        out_off += LOSSY_REC_SIZE;
    }
    free(replaced);
    if (rc == 0) {
        pthread_rwlock_rdlock(&db->lossy_rw);
        for (size_t i = 0; i < nupd; i++) {
            uint32_t sid = upd[i].sid;
            lossy_rec_pack(out_buf + out_off, out_off, sid, TSDB_LOSSY_TS_ALL, &upd[i].cfg, 0);
            out_off += LOSSY_REC_SIZE;
            if (sid < db->lossy.cap) {
                const lossy_hist *h = &db->lossy.h[sid];
                for (uint32_t j = upd[i].keep_from_idx; j < h->n; j++) {
                    lossy_rec_pack(out_buf + out_off, out_off, sid, h->e[j].from_ts, &h->e[j].cfg, 0);
                    out_off += LOSSY_REC_SIZE;
                }
            }
        }
        pthread_rwlock_unlock(&db->lossy_rw);
    }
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
        } else {
            if (db->lossy.fd >= 0)
                close(db->lossy.fd);
            db->lossy.fd = nfd;
            db->lossy.size = out_off;
            db->lossy.nonfiner_size = out_off;
            pthread_rwlock_wrlock(&db->lossy_rw);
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
            }
            pthread_rwlock_unlock(&db->lossy_rw);
        }
    }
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
                if (g.count == 0)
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
                if (active_cfg->mode == QUANT_NONE || (first_lossy == 0 && h->e[0].from_ts == TSDB_LOSSY_TS_ALL)) {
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
