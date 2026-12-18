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

static int hist_reserve_locked(lossy_state *ls, uint32_t sid)
{
    int rc = hist_ensure(ls, sid);
    if (rc)
        return rc;
    lossy_hist *h = &ls->h[sid];
    if (h->n == h->cap) {
        uint32_t nc = h->cap ? h->cap * 2 : 4;
        lossy_entry *ne = realloc(h->e, nc * sizeof *ne);
        if (!ne)
            return TSDB_ERR_NOMEM;
        h->e = ne;
        h->cap = nc;
    }
    return 0;
}

static int hist_push(lossy_state *ls, uint32_t sid, int64_t from_ts, const quant_cfg *cfg, bool replace_create)
{
    int rc = hist_reserve_locked(ls, sid);
    if (rc)
        return rc;
    lossy_hist *h = &ls->h[sid];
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
    h->n++;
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

static int lossy_read_from(eng *db, bool read_only, uint64_t from_off)
{
    int fd = openat(db->dirfd, LOSSY_FILE, (read_only ? O_RDONLY : O_RDWR) | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT)
            return 0;
        return TSDB_ERR_IO;
    }
    /* M1: LOSSY exists -> META must declare requires=lossy. */
    if (!atomic_load_explicit(&db->lossy_req, memory_order_acquire)) {
        if (!read_only || !meta_has_lossy_word(db->dirfd)) {
            fprintf(stderr, "tsdb: %s/%s exists but META lacks requires=lossy: refused\n", db->dir, LOSSY_FILE);
            close(fd);
            return TSDB_ERR_CORRUPT;
        }
        atomic_store_explicit(&db->lossy_req, true, memory_order_release);
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    uint64_t fsz = (uint64_t)st.st_size;
    if (fsz < from_off) {
        close(fd);
        return TSDB_ERR_CORRUPT;
    }
    uint64_t nrecs = (fsz - from_off) / LOSSY_REC_SIZE;
    bool partial_tail = (fsz - from_off) % LOSSY_REC_SIZE != 0;
    uint32_t nseries = eng_series_count(db);
    uint64_t good_off = from_off;
    bool any_lossy = atomic_load_explicit(&db->has_lossy, memory_order_relaxed);
    uint8_t rec[LOSSY_REC_SIZE];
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
        /* S5: trailing create-flagged remnant naming the next uncommitted series id -> cut on writer open. */
        if (sid == nseries && (fl & LOSSY_REC_CREATE)) {
            bool all_remnant = true;
            for (uint64_t j = i + 1; j < nrecs; j++) {
                uint64_t off2 = from_off + j * LOSSY_REC_SIZE;
                uint32_t s2;
                int64_t ft2;
                quant_cfg c2;
                uint16_t fl2;
                if (pread(fd, rec, LOSSY_REC_SIZE, (off_t)off2) != LOSSY_REC_SIZE ||
                    !lossy_rec_unpack(rec, off2, &s2, &ft2, &c2, &fl2) || s2 != nseries || !(fl2 & LOSSY_REC_CREATE)) {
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
        rc = hist_push(&db->lossy, sid, ft, &cfg, (fl & LOSSY_REC_CREATE) != 0);
        if (rc) {
            fprintf(stderr, "tsdb: %s record at offset %llu breaks monotonic history for series %u\n", LOSSY_FILE,
                    (unsigned long long)off, sid);
            break;
        }
        if (cfg.mode != QUANT_NONE)
            any_lossy = true;
        good_off = off + LOSSY_REC_SIZE;
    }

    if (rc == 0 && partial_tail && !db->lossy.has_cut && !read_only)
        rc = lossy_save_tail(&db->lossy, fd, good_off, fsz);
    /* Always advance size to match every record already pushed into db->lossy.h so a reload never replays them. */
    db->lossy.size = good_off;
    if (any_lossy)
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
    if (rc == 0 && !read_only) {
        if (db->lossy.fd >= 0)
            close(db->lossy.fd);
        db->lossy.fd = fd;
        fd = -1;
    }
    if (fd >= 0)
        close(fd);
    return rc;
}

int lossy_open(eng *db, bool read_only)
{
    db->lossy.fd = -1;
    db->lossy.size = 0;
    db->lossy.has_cut = false;
    db->lossy.cut_len = 0;
    db->lossy.cut_tail = NULL;
    db->lossy.cut_tail_len = 0;
    db->lossy.broken = false;
    return lossy_read_from(db, read_only, 0);
}

int lossy_cut_tail(eng *db)
{
    if (!db->lossy.has_cut || db->lossy.fd < 0)
        return 0;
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

int lossy_reload(eng *db)
{
    pthread_rwlock_wrlock(&db->lossy_rw);
    int rc = lossy_read_from(db, true, db->lossy.size);
    pthread_rwlock_unlock(&db->lossy_rw);
    return rc;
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

/* ---- Create and Set operations ---- */

struct create_lossy_ctx {
    eng *db;
    quant_cfg cfg;
    int64_t from_ts;
};

/* Reserves memory before persisting a record, then commits to memory (fail-stop if memory commit ever fails). */
static int lossy_persist_and_push_locked(eng *db, uint32_t sid, int64_t from_ts, const quant_cfg *cfg,
                                         uint16_t rec_flags)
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
    rc = hist_push(&db->lossy, sid, from_ts, cfg, (rec_flags & LOSSY_REC_CREATE) != 0);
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

static int create_lossy_pre_sync(void *vctx, uint32_t next_id)
{
    struct create_lossy_ctx *c = vctx;
    eng *db = c->db;
    pthread_mutex_lock(&db->lossy_lock);
    int rc = lossy_persist_and_push_locked(db, next_id, c->from_ts, &c->cfg, LOSSY_REC_CREATE);
    pthread_mutex_unlock(&db->lossy_lock);
    return rc;
}

int eng_series_create_lossy(eng *db, const char *name, int type, uint32_t flags, const tsdb_lossy *lossy, uint32_t *id)
{
    if (!lossy || lossy->mode == TSDB_LOSSY_NONE)
        return eng_series_ex(db, name, type, flags, id);
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    /* Track L4a will add S5 single-marker replication; refuse replicated leaders until then so two-marker
     * split-brain (MK_SERIES committed before MK_LOSSY) can never occur. */
    if (eng_jr(db) || db->leader_open) {
        fprintf(stderr, "tsdb: %s: opt-in lossy series on replicated cluster volumes is not yet supported\n", db->dir);
        return TSDB_ERR_INVALID;
    }
    if (lossy->from_ts == INT64_MAX)
        return TSDB_ERR_INVALID;
    quant_cfg cfg;
    if (!lossy_from_api(type, lossy, &cfg))
        return TSDB_ERR_INVALID;
    int rc = eng_check(db);
    if (rc)
        return rc;

    /* Ensure has_lossy setup obeys W4: if first lossy series on this volume, take flush_lock briefly
     * before series.append_lock/lossy_lock so in-flight flushes see consistent state. */
    if (!atomic_load_explicit(&db->has_lossy, memory_order_acquire)) {
        pthread_mutex_lock(&db->flush_lock);
        atomic_store_explicit(&db->has_lossy, true, memory_order_release);
        pthread_mutex_unlock(&db->flush_lock);
    }

    struct create_lossy_ctx ctx = {db, cfg, lossy->from_ts};
    bool created = false;
    rc = eng_series_ex_hook(db, name, type, (uint8_t)flags, id, &created, create_lossy_pre_sync, &ctx);
    if (rc != 0)
        return rc;
    if (!created) {
        /* Existing series: accept idempotent retry iff its single history entry matches requested setting. */
        pthread_rwlock_rdlock(&db->lossy_rw);
        bool match = false;
        if (*id < db->lossy.cap && db->lossy.h[*id].n == 1) {
            const lossy_entry *e = &db->lossy.h[*id].e[0];
            match = e->from_ts == lossy->from_ts && quant_cfg_equal(&e->cfg, &cfg);
        }
        pthread_rwlock_unlock(&db->lossy_rw);
        if (!match)
            return TSDB_ERR_INVALID;
    }
    return 0;
}

int eng_series_set_lossy_preflight(eng *db, uint32_t sid, const tsdb_lossy *lossy, bool *need_write,
                                   int64_t *noop_from_ts)
{
    *need_write = false;
    if (noop_from_ts)
        *noop_from_ts = INT64_MIN;
    if (db->opt.read_only || db->rp)
        return TSDB_ERR_READONLY;
    if (eng_jr(db) || db->leader_open) {
        fprintf(stderr, "tsdb: %s: opt-in lossy series on replicated cluster volumes is not yet supported\n", db->dir);
        return TSDB_ERR_INVALID;
    }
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

int eng_series_set_lossy(eng *db, uint32_t sid, const tsdb_lossy *lossy, int64_t *eff_from_ts)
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
            rc = lossy_persist_and_push_locked(db, sid, ft, &new_cfg, 0);
            pthread_mutex_unlock(&db->lossy_lock);
            if (rc == 0) {
                manifest_publish(db);
                if (eff_from_ts)
                    *eff_from_ts = ft;
            }
            return rc;
        }
    }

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

    /* Publish affected series id and turn lossy_gen odd under buf_lock (W5). */
    pthread_mutex_lock(&db->buf_lock);
    db->lossy.active_finer_sid = sid;
    db->lossy.has_active_finer = true;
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
        int64_t newest = lossy_newest_row(db, sid);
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
            rc = lossy_persist_and_push_locked(db, sid, ft, &new_cfg, 0);
        }
    }

    /* Always restore lossy_gen to even before releasing locks (W8). */
    pthread_mutex_lock(&db->buf_lock);
    db->lossy.has_active_finer = false;
    atomic_fetch_add_explicit(&db->lossy_gen, 1, memory_order_release); /* odd -> even */
    pthread_cond_broadcast(&db->lossy_cv);
    pthread_mutex_unlock(&db->buf_lock);

    pthread_mutex_unlock(&db->lossy_lock);
    pthread_rwlock_unlock(&db->cls_rw);
    pthread_mutex_unlock(&db->flush_lock);

    if (rc == 0) {
        manifest_publish(db);
        if (eff_from_ts)
            *eff_from_ts = ft;
    }
    return rc;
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
    uint64_t cur = atomic_load_explicit(&db->lossy_gen, memory_order_acquire);
    /* (b) gen_before is even and unchanged */
    if ((gen_before & 1u) == 0 && cur == gen_before)
        return true;
    /* (c) cur is odd, cur == gen_before or cur == gen_before + 1, and none of our series is affected */
    if ((cur & 1u) != 0 && (cur == gen_before || cur == gen_before + 1) && db->lossy.has_active_finer) {
        uint32_t af = db->lossy.active_finer_sid;
        if (!series) {
            if (cs != af)
                return true;
        } else {
            bool hit = false;
            for (size_t i = 0; i < n; i++) {
                if (series[i] == af) {
                    hit = true;
                    break;
                }
            }
            if (!hit)
                return true;
        }
    }
    /* Wait while odd, then caller re-rounds from caller's original values (W5). */
    while ((atomic_load_explicit(&db->lossy_gen, memory_order_acquire) & 1u) != 0)
        pthread_cond_wait(&db->lossy_cv, &db->buf_lock);
    return false;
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
    int rc = lossy_persist_and_push_locked(db, ml->series, ml->from_ts, &cfg, ml->rec_flags);
    pthread_mutex_unlock(&db->lossy_lock);
    return rc;
}
