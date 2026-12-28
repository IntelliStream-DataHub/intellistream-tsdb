/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Settled EC object re-encoder for disaster-recovery restore and salvage (src/bkrenc.h).
 */
#define _GNU_SOURCE
#include "bkrenc.h"
#include "compat.h"
#include "internal.h"
#include "ppos.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#ifdef TSDB_EC

#define BKRENC_IOBUF (256u << 10)
#define BKRENC_DEFAULT_INFLIGHT 4u
#define BKRENC_MAX_INFLIGHT 8u
#define BKRENC_DEFAULT_RETRIES 5u
#define BKRENC_DEFAULT_BACKOFF_MS 200u
#define BKRENC_MAX_BACKOFF_MS 3200u

#define RENC_PART_MAGIC "TSDBPART"
#define RENC_PART_END_MAGIC "TSDBEND1"

/* ---- little-endian & streaming xxh64 (seed 0; matches xxh64(data, len, 0)) ---- */

static inline uint32_t r32le(const uint8_t *p)
{
    uint32_t v;
    memcpy(&v, p, 4);
    return v;
}

static inline uint64_t r64le(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

static inline void w32le(uint8_t *p, uint32_t v)
{
    for (int i = 0; i < 4; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

static inline void w64le(uint8_t *p, uint64_t v)
{
    for (int i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

#define RX_P1 11400714785074694791ULL
#define RX_P2 14029467366897019727ULL
#define RX_P3 1609587929392839161ULL
#define RX_P4 9650029242287828579ULL
#define RX_P5 2870177450012600261ULL

typedef struct renc_xs {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
} renc_xs;

static inline uint64_t rx_rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
static inline uint64_t rx_round(uint64_t acc, uint64_t in) { return rx_rotl64(acc + in * RX_P2, 31) * RX_P1; }
static inline uint64_t rx_merge(uint64_t acc, uint64_t v) { return (acc ^ rx_round(0, v)) * RX_P1 + RX_P4; }

static void rx_init(renc_xs *s)
{
    memset(s, 0, sizeof *s);
    s->v[0] = RX_P1 + RX_P2;
    s->v[1] = RX_P2;
    s->v[2] = 0;
    s->v[3] = 0 - RX_P1;
}

static void rx_stripe(renc_xs *s, const uint8_t *p)
{
    for (int i = 0; i < 4; i++)
        s->v[i] = rx_round(s->v[i], r64le(p + 8 * i));
}

static void rx_update(renc_xs *s, const void *data, size_t len)
{
    const uint8_t *p = data, *end = p + len;
    s->total += len;
    if (s->nbuf) {
        size_t take = 32 - s->nbuf < len ? 32 - s->nbuf : len;
        memcpy(s->buf + s->nbuf, p, take);
        s->nbuf += take;
        p += take;
        if (s->nbuf < 32)
            return;
        rx_stripe(s, s->buf);
        s->nbuf = 0;
    }
    for (; end - p >= 32; p += 32)
        rx_stripe(s, p);
    memcpy(s->buf, p, (size_t)(end - p));
    s->nbuf = (size_t)(end - p);
}

static uint64_t rx_digest(const renc_xs *s)
{
    uint64_t h;
    if (s->total >= 32) {
        h = rx_rotl64(s->v[0], 1) + rx_rotl64(s->v[1], 7) + rx_rotl64(s->v[2], 12) + rx_rotl64(s->v[3], 18);
        for (int i = 0; i < 4; i++)
            h = rx_merge(h, s->v[i]);
    } else {
        h = RX_P5;
    }
    h += s->total;
    const uint8_t *p = s->buf, *end = p + s->nbuf;
    for (; p + 8 <= end; p += 8)
        h = rx_rotl64(h ^ rx_round(0, r64le(p)), 27) * RX_P1 + RX_P4;
    if (p + 4 <= end) {
        h = rx_rotl64(h ^ ((uint64_t)r32le(p) * RX_P1), 23) * RX_P2 + RX_P3;
        p += 4;
    }
    for (; p < end; p++)
        h = rx_rotl64(h ^ (*p * RX_P5), 11) * RX_P1;
    h ^= h >> 33;
    h *= RX_P2;
    h ^= h >> 29;
    h *= RX_P3;
    h ^= h >> 32;
    return h;
}

/* ---- fd & part helpers ---- */

static int pread_all_fd(int fd, void *buf, size_t len, uint64_t off)
{
    uint8_t *p = buf;
    size_t got = 0;
    while (got < len) {
        ssize_t r = pread(fd, p + got, len - got, (off_t)(off + got));
        if (r < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        if (r == 0)
            return TSDB_ERR_CORRUPT;
        got += (size_t)r;
    }
    return 0;
}

static int write_all_fd(int fd, const void *buf, size_t len)
{
    const uint8_t *p = buf;
    while (len > 0) {
        ssize_t w = write(fd, p, len);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return TSDB_ERR_IO;
        }
        p += (size_t)w;
        len -= (size_t)w;
    }
    return 0;
}

static int hash_fd_exact(int fd, uint64_t want_size, uint64_t *xxh_out)
{
    uint8_t *buf = malloc(BKRENC_IOBUF);
    if (!buf)
        return TSDB_ERR_NOMEM;
    renc_xs xs;
    rx_init(&xs);
    uint64_t off = 0;
    int rc = 0;
    while (off < want_size) {
        size_t chunk = (size_t)((want_size - off) < BKRENC_IOBUF ? (want_size - off) : BKRENC_IOBUF);
        ssize_t r = pread(fd, buf, chunk, (off_t)off);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            rc = TSDB_ERR_IO;
            break;
        }
        if (r == 0) {
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        rx_update(&xs, buf, (size_t)r);
        off += (uint64_t)r;
    }
    if (rc == 0) {
        /* Confirm no trailing bytes past want_size. */
        uint8_t extra = 0;
        ssize_t r;
        do {
            r = pread(fd, &extra, 1, (off_t)off);
        } while (r < 0 && errno == EINTR);
        if (r != 0)
            rc = r > 0 ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    free(buf);
    if (rc == 0)
        *xxh_out = rx_digest(&xs);
    return rc;
}

static uint64_t part_meta_hash(const part_header *h, const uint8_t *ib, size_t ilen, size_t tlen, const part_footer *f)
{
    uint64_t x = xxh64(h, sizeof *h, 0);
    x = xxh64(ib, ilen, x);
    if (tlen)
        x = xxh64(ib + ilen, tlen, x);
    return xxh64(f, offsetof(part_footer, index_hash), x);
}

static bool parse_ec_name(const char *name, int64_t *key, uint64_t *bmin, uint64_t *bmax, uint32_t *lvl,
                          char source[96])
{
    size_t n = strlen(name);
    if (!ec_file_name(name) || n < 3 || n - 3 + 6 > 96)
        return false;
    int consumed = 0;
    if (sscanf(name, "p%" SCNd64 "_%" SCNu64 "_%" SCNu64 "_%u.ec%n", key, bmin, bmax, lvl, &consumed) != 4 ||
        name[consumed] != '\0' || *bmin > *bmax)
        return false;
    memset(source, 0, 96);
    memcpy(source, name, n - 3);
    memcpy(source + n - 3, ".part", 5);
    return true;
}

static int64_t wall_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static bool is_retryable_err(int rc)
{
    return rc == TSDB_ERR_UNAVAILABLE || rc == CHUNK_ERR_BUSY || rc == CHUNK_ERR_EPOCH_UNSURE || rc == TSDB_ERR_IO;
}

/* ---- streaming fill callback for chunk_encode_stream ---- */

struct renc_fill_ctx {
    int fd;
    uint64_t obj_len;
    uint64_t want_raw_xxh;
    const part_header *norm_h;
    const part_footer *norm_f;
    bool normalized;
    const struct bkrenc_ops *ops;
    atomic_int *stop;
    uint64_t next_off;
    renc_xs raw_xs;
    renc_xs enc_xs;
    uint64_t enc_xxh64;
};

static void patch_range(uint8_t *buf, uint64_t off, size_t len, uint64_t dst_off, const void *src, size_t src_len)
{
    uint64_t lo = off > dst_off ? off : dst_off;
    uint64_t end_buf = off + (uint64_t)len;
    uint64_t end_src = dst_off + (uint64_t)src_len;
    uint64_t hi = end_buf < end_src ? end_buf : end_src;
    if (lo >= hi)
        return;
    memcpy(buf + (lo - off), (const uint8_t *)src + (lo - dst_off), (size_t)(hi - lo));
}

static int renc_fill(void *ctx, uint64_t stripe, uint64_t off, uint8_t *buf, size_t len)
{
    (void)stripe;
    struct renc_fill_ctx *f = ctx;
    if (atomic_load_explicit(f->stop, memory_order_acquire))
        return TSDB_ERR_STOPPED;
    if (f->ops->cancelled && f->ops->cancelled(f->ops->ctx))
        return TSDB_ERR_STOPPED;
    if (off != f->next_off || off > f->obj_len || len > f->obj_len - off)
        return TSDB_ERR_INVALID;
    int rc = pread_all_fd(f->fd, buf, len, off);
    if (rc != 0)
        return rc;
    rx_update(&f->raw_xs, buf, len);
    if (f->normalized) {
        patch_range(buf, off, len, 0, f->norm_h, sizeof *f->norm_h);
        patch_range(buf, off, len, f->obj_len - sizeof *f->norm_f, f->norm_f, sizeof *f->norm_f);
    }
    rx_update(&f->enc_xs, buf, len);
    f->next_off = off + (uint64_t)len;
    if (f->next_off == f->obj_len) {
        if (rx_digest(&f->raw_xs) != f->want_raw_xxh)
            return TSDB_ERR_CORRUPT; /* backup file changed between verify and encode (TOCTOU) */
        f->enc_xxh64 = rx_digest(&f->enc_xs);
    }
    return 0;
}

/* ---- shared worker pool state ---- */

struct renc_pool {
    int objs_fd;
    int stage_dfd;
    const struct bks_vol_man *vm;
    const struct bkrenc_ops *ops;
    struct bkrenc_cfg cfg;

    pthread_mutex_t mu;
    size_t next_idx;
    atomic_int stop;
    atomic_uint tmp_seq;
    int first_err;
    char err[256];
    struct bkrenc_stats stats;
};

static bool pool_cancelled(struct renc_pool *p)
{
    if (atomic_load_explicit(&p->stop, memory_order_acquire))
        return true;
    if (p->ops->cancelled && p->ops->cancelled(p->ops->ctx)) {
        atomic_store_explicit(&p->stop, 1, memory_order_release);
        return true;
    }
    return false;
}

static void sleep_interruptible_ms(struct renc_pool *p, unsigned ms)
{
    unsigned left = ms;
    while (left > 0 && !pool_cancelled(p)) {
        unsigned step = left > 50u ? 50u : left;
        struct timespec ts = {0, (long)step * 1000000L};
        nanosleep(&ts, NULL);
        left -= step;
    }
}

static void pool_set_error(struct renc_pool *p, int rc, const char *msg)
{
    pthread_mutex_lock(&p->mu);
    if (p->first_err == 0) {
        p->first_err = rc;
        snprintf(p->err, sizeof p->err, "%s", msg);
    }
    pthread_mutex_unlock(&p->mu);
    atomic_store_explicit(&p->stop, 1, memory_order_release);
}

/* Atomically writes `<stage_dfd>/<ec_name>` from normalized header/index/footer + `rec`, then self-verifies
 * with `part_open_ec_at`. */
static int write_verified_ec_file(struct renc_pool *p, const char *ec_name, const part_header *nh,
                                  const uint8_t *ib, size_t ilen, size_t tlen, const part_footer *nf,
                                  const ec_record *rec, char *lerr, size_t lerr_cap)
{
    size_t hl = sizeof *nh, fl = sizeof *nf;
    size_t R = hl + ilen + tlen + fl;
    size_t n = ec_record_size(rec);
    size_t total = R + n + EC_TRAILER_BYTES;
    uint8_t *buf = calloc(1, total);
    if (!buf) {
        snprintf(lerr, lerr_cap, "out of memory building .ec file %s", ec_name);
        return TSDB_ERR_NOMEM;
    }
    memcpy(buf, nh, hl);
    memcpy(buf + hl, ib, ilen + tlen);
    memcpy(buf + hl + ilen + tlen, nf, fl);
    int rc = ec_record_encode_as(rec, buf + R, n, p->cfg.cluster_ec);
    if (rc != 0) {
        free(buf);
        snprintf(lerr, lerr_cap, "ec_record_encode_as failed for %s (%s)", ec_name, tsdb_strerror(rc));
        return rc;
    }
    uint8_t *tr = buf + R + n;
    memcpy(tr + EC_TR_MAGIC, EC_TRAILER_MAGIC, 8);
    w32le(tr + EC_TR_VERSION, EC_TRAILER_VERSION);
    w32le(tr + EC_TR_REC_VERSION, rec->version);
    w64le(tr + EC_TR_REC_OFF, (uint64_t)R);
    w64le(tr + EC_TR_REC_LEN, (uint64_t)n);
    w64le(tr + EC_TR_REC_HASH, xxh64(buf + R, n, 0));
    w64le(tr + EC_TR_HASH, xxh64(tr, EC_TR_HASH, 0));

    char tmp[96];
    snprintf(tmp, sizeof tmp, "tmp_renc_%d_%u.ec", (int)getpid(), atomic_fetch_add(&p->tmp_seq, 1));
    int wfd = openat(p->stage_dfd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
    if (wfd < 0) {
        int e = errno;
        free(buf);
        snprintf(lerr, lerr_cap, "cannot create staged .ec temp %s: %s", tmp, strerror(e));
        return TSDB_ERR_IO;
    }
    rc = write_all_fd(wfd, buf, total);
    if (rc == 0 && tsdb_fdatasync(wfd) != 0)
        rc = TSDB_ERR_IO;
    if (close(wfd) != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    free(buf);
    if (rc != 0) {
        (void)unlinkat(p->stage_dfd, tmp, 0);
        snprintf(lerr, lerr_cap, "failed to write/sync staged .ec %s (%s)", ec_name, tsdb_strerror(rc));
        return rc;
    }
    if (renameat(p->stage_dfd, tmp, p->stage_dfd, ec_name) != 0) {
        int e = errno;
        (void)unlinkat(p->stage_dfd, tmp, 0);
        snprintf(lerr, lerr_cap, "rename %s -> %s failed: %s", tmp, ec_name, strerror(e));
        return TSDB_ERR_IO;
    }
    part *chk = NULL;
    rc = part_open_ec_at(p->stage_dfd, ec_name, ec_name, p->cfg.cluster_ec, false, &chk);
    if (rc != 0) {
        (void)unlinkat(p->stage_dfd, ec_name, 0);
        snprintf(lerr, lerr_cap, "self-check of staged .ec %s failed (%s)", ec_name, tsdb_strerror(rc));
        return rc;
    }
    part_unref(chk);
    return 0;
}

static int reencode_one(struct renc_pool *p, const struct bks_obj_entry *oe, char *lerr, size_t lerr_cap)
{
    int64_t key = 0;
    uint64_t bmin = 0, bmax = 0;
    uint32_t lvl = 0;
    char source[96];
    if (!parse_ec_name(oe->name, &key, &bmin, &bmax, &lvl, source)) {
        snprintf(lerr, lerr_cap, "invalid backup .ec filename '%s'", oe->name);
        return TSDB_ERR_CORRUPT;
    }

    char oid_hex[33], fname[64];
    bks_hex_encode(oe->oid, 16, oid_hex);
    snprintf(fname, sizeof fname, "%s.part", oid_hex);

    int fd = bks_open_reg_at(p->objs_fd, fname);
    if (fd < 0) {
        int e = errno;
        snprintf(lerr, lerr_cap, "cannot open backup object objects/%s for %s: %s", fname, oe->name, strerror(e));
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != oe->size) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s type/size mismatch (expected %" PRIu64 ")", fname, oe->size);
        return TSDB_ERR_CORRUPT;
    }
    if (oe->size < sizeof(part_header) + sizeof(part_footer)) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s too small (%" PRIu64 " bytes)", fname, oe->size);
        return TSDB_ERR_CORRUPT;
    }

    uint64_t got_xxh = 0;
    int rc = hash_fd_exact(fd, oe->size, &got_xxh);
    if (rc != 0 || got_xxh != oe->xxh64) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s checksum mismatch (got %016" PRIx64 ", expected %016" PRIx64 ")",
                 fname, got_xxh, oe->xxh64);
        return rc ? rc : TSDB_ERR_CORRUPT;
    }
    rc = bks_verify_part_fd(fd, oe->size);
    if (rc != 0) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s failed .part verification (%s)", fname, tsdb_strerror(rc));
        return rc;
    }

    /* Read header, footer, and index+tombstones; normalize wal_seq = 0 if non-zero. */
    part_header nh;
    part_footer nf;
    if ((rc = pread_all_fd(fd, &nh, sizeof nh, 0)) != 0 ||
        (rc = pread_all_fd(fd, &nf, sizeof nf, oe->size - sizeof nf)) != 0) {
        close(fd);
        snprintf(lerr, lerr_cap, "cannot read header/footer of objects/%s", fname);
        return rc;
    }
    if (memcmp(nh.magic, RENC_PART_MAGIC, 8) != 0 || memcmp(nf.magic, RENC_PART_END_MAGIC, 8) != 0 ||
        nh.version != FORMAT_VERSION || nf.version != FORMAT_VERSION || nf.ngranules == 0) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s is not a valid format-%d non-empty part", fname,
                 FORMAT_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    size_t hl = sizeof nh, fl = sizeof nf;
    if (nf.index_off < hl || nf.index_off > oe->size - fl || nf.index_len > oe->size - fl - nf.index_off) {
        close(fd);
        snprintf(lerr, lerr_cap, "backup object objects/%s has invalid index offsets", fname);
        return TSDB_ERR_CORRUPT;
    }
    size_t ilen = (size_t)nf.index_len;
    size_t tlen = (size_t)(oe->size - fl - nf.index_off - ilen);
    uint8_t *ib = malloc(ilen + tlen ? ilen + tlen : 1);
    if (!ib) {
        close(fd);
        snprintf(lerr, lerr_cap, "out of memory reading index of objects/%s", fname);
        return TSDB_ERR_NOMEM;
    }
    if (ilen + tlen > 0 && (rc = pread_all_fd(fd, ib, ilen + tlen, nf.index_off)) != 0) {
        free(ib);
        close(fd);
        snprintf(lerr, lerr_cap, "cannot read index/tombstones of objects/%s", fname);
        return rc;
    }
    if (part_meta_hash(&nh, ib, ilen, tlen, &nf) != nf.index_hash) {
        free(ib);
        close(fd);
        snprintf(lerr, lerr_cap, "index hash mismatch in objects/%s", fname);
        return TSDB_ERR_CORRUPT;
    }
    bool normalized = false;
    if (nh.wal_seq != 0) {
        nh.wal_seq = 0;
        nf.index_hash = part_meta_hash(&nh, ib, ilen, tlen, &nf);
        normalized = true;
    }

#ifdef TSDB_TEST_HOOKS
    if (p->cfg.stall_file && p->cfg.stall_file[0] && access(p->cfg.stall_file, F_OK) == 0) {
        char hit[PATH_MAX + 8], tmp[PATH_MAX + 64];
        snprintf(hit, sizeof hit, "%s.hit", p->cfg.stall_file);
        snprintf(tmp, sizeof tmp, "%s.hit.tmp.%lu.%lu", p->cfg.stall_file, (unsigned long)getpid(),
                 (unsigned long)pthread_self());
        int hfd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (hfd >= 0) {
            char msg[160];
            int l = snprintf(msg, sizeof msg, "%" PRId64 " %s\n", p->vm->volume, oe->name);
            int ok = (l > 0 && write_all_fd(hfd, msg, (size_t)l) == 0);
            if (close(hfd) == 0 && ok)
                (void)rename(tmp, hit);
            else
                (void)unlink(tmp);
        }
        fprintf(stderr, "tsdb: TEST: bkrenc volume %" PRId64 " (%s) stalled at %s\n", p->vm->volume, oe->name,
                p->cfg.stall_file);
        while (access(p->cfg.stall_file, F_OK) == 0 && !pool_cancelled(p)) {
            struct timespec ts = {0, 20 * 1000000L};
            nanosleep(&ts, NULL);
        }
    }
#endif

    /* Encode + put to target stripe group with bounded retries on transient errors. */
    unsigned max_retries = p->cfg.max_retries ? p->cfg.max_retries : BKRENC_DEFAULT_RETRIES;
    unsigned backoff_ms = p->cfg.retry_base_ms ? p->cfg.retry_base_ms : BKRENC_DEFAULT_BACKOFF_MS;
    chunk_geom g;
    memset(&g, 0, sizeof g);
    uint8_t new_oid[16];
    uint64_t epoch = 0, stripe_ver = 0, enc_xxh64 = 0;
    uint64_t *sums = NULL;
    uint64_t retries_used = 0;

    for (unsigned attempt = 0; attempt <= max_retries; attempt++) {
        if (pool_cancelled(p)) {
            rc = TSDB_ERR_STOPPED;
            snprintf(lerr, lerr_cap, "EC restore of %s cancelled", oe->name);
            break;
        }
        unsigned tk = 0, tm = 0;
        rc = p->ops->prepare(p->ops->ctx, &tk, &tm, &epoch, &stripe_ver);
        if (rc == 0)
            rc = chunk_geom_derive(&g, tk, tm, oe->size);
        if (rc == 0)
            rc = chunk_random(new_oid, sizeof new_oid);
        if (rc == 0) {
            sums = malloc(chunk_sums_total(&g) * sizeof *sums);
            if (!sums)
                rc = TSDB_ERR_NOMEM;
        }
        if (rc == 0) {
            struct renc_fill_ctx fctx;
            memset(&fctx, 0, sizeof fctx);
            fctx.fd = fd;
            fctx.obj_len = oe->size;
            fctx.want_raw_xxh = oe->xxh64;
            fctx.norm_h = &nh;
            fctx.norm_f = &nf;
            fctx.normalized = normalized;
            fctx.ops = p->ops;
            fctx.stop = &p->stop;
            rx_init(&fctx.raw_xs);
            rx_init(&fctx.enc_xs);
            chunk_put_src src = {.ctx = &fctx, .fill = renc_fill};
            rc = p->ops->put_stream(p->ops->ctx, new_oid, &g, epoch, &src, sums);
            if (rc == 0 && fctx.next_off != oe->size)
                rc = TSDB_ERR_IO;
            if (rc == 0)
                enc_xxh64 = fctx.enc_xxh64;
        }
        if (rc == 0 && p->ops->verify_after)
            rc = p->ops->verify_after(p->ops->ctx, epoch, stripe_ver);
        if (rc == 0)
            break;

        free(sums);
        sums = NULL;
        if (!is_retryable_err(rc) || attempt == max_retries) {
            snprintf(lerr, lerr_cap, "EC re-encode/put of %s failed after %u attempt(s): %s", oe->name, attempt + 1u,
                     tsdb_strerror(rc));
            break;
        }
        retries_used++;
        fprintf(stderr,
                "tsdb: bkrenc volume %" PRId64 " %s: attempt %u/%u failed (%s); retrying in %u ms\n",
                p->vm->volume, oe->name, attempt + 1u, max_retries + 1u, tsdb_strerror(rc), backoff_ms);
        sleep_interruptible_ms(p, backoff_ms);
        backoff_ms = backoff_ms * 2u;
        if (backoff_ms > BKRENC_MAX_BACKOFF_MS)
            backoff_ms = BKRENC_MAX_BACKOFF_MS;
    }

    close(fd);
    if (rc != 0) {
        free(sums);
        free(ib);
        return rc;
    }

    ec_record rec;
    memset(&rec, 0, sizeof rec);
    rec.version = EC_RECORD_VERSION;
    rec.class_check = EC_CLS_PASSED;
    memcpy(rec.oid, new_oid, 16);
    rec.key = key;
    rec.min_block = bmin;
    rec.max_block = bmax;
    rec.level = lvl;
    rec.k = g.k;
    rec.m = g.m;
    rec.cell_bytes = g.cell;
    rec.positions = 0; /* full k'+m write; degraded puts are never allowed during restore */
    rec.object_len = oe->size;
    rec.object_xxh64 = enc_xxh64;
    rec.writer_epoch = epoch;
    rec.settle_ms = wall_now_ms();
    if (p->cfg.cluster_ec) {
        rec.ppos = (oe->ppos && oe->ppos != PPOS_UNKNOWN && oe->ppos <= p->vm->p) ? oe->ppos : p->vm->p;
        rec.stripe_version = stripe_ver;
    }
    memcpy(rec.source, source, 96);
    rec.nsums = chunk_sums_total(&g);
    rec.sums = sums;

#ifdef TSDB_TEST_HOOKS
    if (p->cfg.mut_nosum) {
        fprintf(stderr, "tsdb: MUTANT: rencnosum: corrupting %" PRIu64 " chunk sum(s) in .ec record %s\n", rec.nsums,
                oe->name);
        for (uint64_t si = 0; si < rec.nsums; si++)
            rec.sums[si] ^= UINT64_C(0x5a5a5a5a5a5a5a5a);
    }
#endif

    rc = write_verified_ec_file(p, oe->name, &nh, ib, ilen, tlen, &nf, &rec, lerr, lerr_cap);
    free(sums);
    free(ib);
    if (rc == 0) {
        pthread_mutex_lock(&p->mu);
        p->stats.objects_encoded++;
        p->stats.bytes_encoded += oe->size;
        p->stats.retries += retries_used;
        pthread_mutex_unlock(&p->mu);
    }
    return rc;
}

static void *renc_worker(void *arg)
{
    struct renc_pool *p = arg;
    for (;;) {
        if (pool_cancelled(p))
            break;
        pthread_mutex_lock(&p->mu);
        size_t idx = p->next_idx;
        if (idx < p->vm->nobjs)
            p->next_idx++;
        pthread_mutex_unlock(&p->mu);
        if (idx >= p->vm->nobjs)
            break;

        char lerr[256] = "";
        int rc = reencode_one(p, &p->vm->objs[idx], lerr, sizeof lerr);
        if (rc != 0) {
            if (!lerr[0])
                snprintf(lerr, sizeof lerr, "re-encode of %s failed (%s)", p->vm->objs[idx].name, tsdb_strerror(rc));
            pool_set_error(p, rc, lerr);
            break;
        }
    }
    return NULL;
}

int bkrenc_restore_vol(const char *backup_root, const struct bks_vol_man *vm, const char *stage_dir,
                       const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                       struct bkrenc_stats *stats_out, char *err, size_t err_cap)
{
    char local_err[256] = "";
    if (!err || err_cap == 0) {
        err = local_err;
        err_cap = sizeof local_err;
    }
    err[0] = '\0';
    if (stats_out)
        memset(stats_out, 0, sizeof *stats_out);
    if (!backup_root || !vm || !stage_dir || !ops || !ops->prepare || !ops->put_stream) {
        snprintf(err, err_cap, "invalid bkrenc_restore_vol arguments");
        return TSDB_ERR_INVALID;
    }
    if (vm->nobjs == 0)
        return 0;

    int broot_fd = open(backup_root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (broot_fd < 0) {
        snprintf(err, err_cap, "cannot open backup root %.160s: %s", backup_root, strerror(errno));
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    int objs_fd = openat(broot_fd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int e = errno;
    close(broot_fd);
    if (objs_fd < 0) {
        snprintf(err, err_cap, "cannot open backup objects/ dir: %s", strerror(e));
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    int stage_dfd = open(stage_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (stage_dfd < 0) {
        e = errno;
        close(objs_fd);
        snprintf(err, err_cap, "cannot open stage dir %.160s: %s", stage_dir, strerror(e));
        return TSDB_ERR_IO;
    }

    struct renc_pool pool;
    memset(&pool, 0, sizeof pool);
    pool.objs_fd = objs_fd;
    pool.stage_dfd = stage_dfd;
    pool.vm = vm;
    pool.ops = ops;
    if (cfg)
        pool.cfg = *cfg;
    else
        pool.cfg.cluster_ec = true;
    pthread_mutex_init(&pool.mu, NULL);
    atomic_init(&pool.stop, 0);
    atomic_init(&pool.tmp_seq, 0);

    unsigned inflight = pool.cfg.max_inflight ? pool.cfg.max_inflight : BKRENC_DEFAULT_INFLIGHT;
    if (inflight > BKRENC_MAX_INFLIGHT)
        inflight = BKRENC_MAX_INFLIGHT;
    if (inflight > vm->nobjs)
        inflight = (unsigned)vm->nobjs;

    if (inflight <= 1) {
        (void)renc_worker(&pool);
    } else {
        pthread_t th[BKRENC_MAX_INFLIGHT];
        unsigned started = 0;
        for (unsigned i = 0; i < inflight; i++) {
            if (tsdb_thread_create_attr(&th[i], NULL, renc_worker, &pool) != 0)
                break;
            started++;
        }
        if (started == 0) {
            /* Fall back inline if thread creation failed. */
            (void)renc_worker(&pool);
        } else {
            for (unsigned i = 0; i < started; i++)
                pthread_join(th[i], NULL);
        }
    }

    int rc = pool.first_err;
    if (rc == 0 && pool_cancelled(&pool)) {
        rc = TSDB_ERR_STOPPED;
        snprintf(err, err_cap, "EC object restore cancelled");
    } else if (rc != 0) {
        snprintf(err, err_cap, "%s", pool.err);
    }
    if (rc == 0 && tsdb_fsync(stage_dfd) != 0) {
        rc = TSDB_ERR_IO;
        snprintf(err, err_cap, "fsync staging dir after EC re-encode failed: %s", strerror(errno));
    }
    if (stats_out)
        *stats_out = pool.stats;

    pthread_mutex_destroy(&pool.mu);
    close(stage_dfd);
    close(objs_fd);
    return rc;
}

int bkrenc_reencode_one(const char *backup_root, const struct bks_obj_entry *oe, bool keep_wal_seq,
                        const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                        ec_record *rec_out, part_header *nh_out, uint8_t **ib_out, size_t *ilen_out,
                        size_t *tlen_out, part_footer *nf_out, char *err, size_t err_cap)
{
    char local_err[256] = "";
    if (!err || err_cap == 0) {
        err = local_err;
        err_cap = sizeof local_err;
    }
    err[0] = '\0';
    if (rec_out)
        memset(rec_out, 0, sizeof *rec_out);
    if (ib_out)
        *ib_out = NULL;
    if (ilen_out)
        *ilen_out = 0;
    if (tlen_out)
        *tlen_out = 0;
    if (!backup_root || !oe || !ops || !ops->prepare || !ops->put_stream || !rec_out || !nh_out || !ib_out ||
        !ilen_out || !tlen_out || !nf_out) {
        snprintf(err, err_cap, "invalid bkrenc_reencode_one arguments");
        return TSDB_ERR_INVALID;
    }

    int64_t key = 0;
    uint64_t bmin = 0, bmax = 0;
    uint32_t lvl = 0;
    char source[96];
    if (!parse_ec_name(oe->name, &key, &bmin, &bmax, &lvl, source)) {
        snprintf(err, err_cap, "invalid backup .ec filename '%s'", oe->name);
        return TSDB_ERR_CORRUPT;
    }

    int broot_fd = open(backup_root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (broot_fd < 0) {
        snprintf(err, err_cap, "cannot open backup root %.160s: %s", backup_root, strerror(errno));
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    }
    int objs_fd = openat(broot_fd, "objects", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    int e = errno;
    close(broot_fd);
    if (objs_fd < 0) {
        snprintf(err, err_cap, "cannot open backup objects/ dir: %s", strerror(e));
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }

    char oid_hex[33], fname[64];
    bks_hex_encode(oe->oid, 16, oid_hex);
    snprintf(fname, sizeof fname, "%s.part", oid_hex);

    int fd = bks_open_reg_at(objs_fd, fname);
    e = errno;
    close(objs_fd);
    if (fd < 0) {
        snprintf(err, err_cap, "cannot open backup object objects/%s for %s: %s", fname, oe->name, strerror(e));
        return (e == ENOENT || e == ELOOP || e == ENOTDIR) ? TSDB_ERR_CORRUPT : TSDB_ERR_IO;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 || (uint64_t)st.st_size != oe->size) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s type/size mismatch (expected %" PRIu64 ")", fname, oe->size);
        return TSDB_ERR_CORRUPT;
    }
    if (oe->size < sizeof(part_header) + sizeof(part_footer)) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s too small (%" PRIu64 " bytes)", fname, oe->size);
        return TSDB_ERR_CORRUPT;
    }

    uint64_t got_xxh = 0;
    int rc = hash_fd_exact(fd, oe->size, &got_xxh);
    if (rc != 0 || got_xxh != oe->xxh64) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s checksum mismatch (got %016" PRIx64 ", expected %016" PRIx64 ")",
                 fname, got_xxh, oe->xxh64);
        return rc ? rc : TSDB_ERR_CORRUPT;
    }
    rc = bks_verify_part_fd(fd, oe->size);
    if (rc != 0) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s failed .part verification (%s)", fname, tsdb_strerror(rc));
        return rc;
    }

    part_header nh;
    part_footer nf;
    if ((rc = pread_all_fd(fd, &nh, sizeof nh, 0)) != 0 ||
        (rc = pread_all_fd(fd, &nf, sizeof nf, oe->size - sizeof nf)) != 0) {
        close(fd);
        snprintf(err, err_cap, "cannot read header/footer of objects/%s", fname);
        return rc;
    }
    if (memcmp(nh.magic, RENC_PART_MAGIC, 8) != 0 || memcmp(nf.magic, RENC_PART_END_MAGIC, 8) != 0 ||
        nh.version != FORMAT_VERSION || nf.version != FORMAT_VERSION || nf.ngranules == 0) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s is not a valid format-%d non-empty part", fname,
                 FORMAT_VERSION);
        return TSDB_ERR_CORRUPT;
    }
    size_t hl = sizeof nh, fl = sizeof nf;
    if (nf.index_off < hl || nf.index_off > oe->size - fl || nf.index_len > oe->size - fl - nf.index_off) {
        close(fd);
        snprintf(err, err_cap, "backup object objects/%s has invalid index offsets", fname);
        return TSDB_ERR_CORRUPT;
    }
    size_t ilen = (size_t)nf.index_len;
    size_t tlen = (size_t)(oe->size - fl - nf.index_off - ilen);
    uint8_t *ib = malloc(ilen + tlen ? ilen + tlen : 1);
    if (!ib) {
        close(fd);
        snprintf(err, err_cap, "out of memory reading index of objects/%s", fname);
        return TSDB_ERR_NOMEM;
    }
    if (ilen + tlen > 0 && (rc = pread_all_fd(fd, ib, ilen + tlen, nf.index_off)) != 0) {
        free(ib);
        close(fd);
        snprintf(err, err_cap, "cannot read index/tombstones of objects/%s", fname);
        return rc;
    }
    if (part_meta_hash(&nh, ib, ilen, tlen, &nf) != nf.index_hash) {
        free(ib);
        close(fd);
        snprintf(err, err_cap, "index hash mismatch in objects/%s", fname);
        return TSDB_ERR_CORRUPT;
    }
    bool normalized = false;
    if (!keep_wal_seq && nh.wal_seq != 0) {
        nh.wal_seq = 0;
        nf.index_hash = part_meta_hash(&nh, ib, ilen, tlen, &nf);
        normalized = true;
    }

    unsigned max_retries = (cfg && cfg->max_retries) ? cfg->max_retries : BKRENC_DEFAULT_RETRIES;
    unsigned backoff_ms = (cfg && cfg->retry_base_ms) ? cfg->retry_base_ms : BKRENC_DEFAULT_BACKOFF_MS;
    atomic_int stop = 0;
    chunk_geom g;
    memset(&g, 0, sizeof g);
    uint8_t new_oid[16];
    uint64_t epoch = 0, stripe_ver = 0, enc_xxh64 = 0;
    uint64_t *sums = NULL;

    for (unsigned attempt = 0; attempt <= max_retries; attempt++) {
        if (ops->cancelled && ops->cancelled(ops->ctx)) {
            rc = TSDB_ERR_STOPPED;
            snprintf(err, err_cap, "EC re-encode of %s cancelled", oe->name);
            break;
        }
        unsigned tk = 0, tm = 0;
        rc = ops->prepare(ops->ctx, &tk, &tm, &epoch, &stripe_ver);
        if (rc == 0)
            rc = chunk_geom_derive(&g, tk, tm, oe->size);
        if (rc == 0)
            rc = chunk_random(new_oid, sizeof new_oid);
        if (rc == 0) {
            sums = malloc(chunk_sums_total(&g) * sizeof *sums);
            if (!sums)
                rc = TSDB_ERR_NOMEM;
        }
        if (rc == 0) {
            struct renc_fill_ctx fctx;
            memset(&fctx, 0, sizeof fctx);
            fctx.fd = fd;
            fctx.obj_len = oe->size;
            fctx.want_raw_xxh = oe->xxh64;
            fctx.norm_h = &nh;
            fctx.norm_f = &nf;
            fctx.normalized = normalized;
            fctx.ops = ops;
            fctx.stop = &stop;
            rx_init(&fctx.raw_xs);
            rx_init(&fctx.enc_xs);
            chunk_put_src src = {.ctx = &fctx, .fill = renc_fill};
            rc = ops->put_stream(ops->ctx, new_oid, &g, epoch, &src, sums);
            if (rc == 0 && fctx.next_off != oe->size)
                rc = TSDB_ERR_IO;
            if (rc == 0)
                enc_xxh64 = fctx.enc_xxh64;
        }
        if (rc == 0 && ops->verify_after)
            rc = ops->verify_after(ops->ctx, epoch, stripe_ver);
        if (rc == 0)
            break;

        free(sums);
        sums = NULL;
        if (!is_retryable_err(rc) || attempt == max_retries) {
            snprintf(err, err_cap, "EC re-encode/put of %s failed after %u attempt(s): %s", oe->name, attempt + 1u,
                     tsdb_strerror(rc));
            break;
        }
        unsigned left = backoff_ms;
        while (left > 0 && !(ops->cancelled && ops->cancelled(ops->ctx))) {
            unsigned step = left > 50u ? 50u : left;
            struct timespec ts = {0, (long)step * 1000000L};
            nanosleep(&ts, NULL);
            left -= step;
        }
        backoff_ms *= 2u;
        if (backoff_ms > BKRENC_MAX_BACKOFF_MS)
            backoff_ms = BKRENC_MAX_BACKOFF_MS;
    }

    close(fd);
    if (rc != 0) {
        free(sums);
        free(ib);
        return rc;
    }

    memset(rec_out, 0, sizeof *rec_out);
    rec_out->version = EC_RECORD_VERSION;
    rec_out->class_check = EC_CLS_PASSED;
    memcpy(rec_out->oid, new_oid, 16);
    rec_out->key = key;
    rec_out->min_block = bmin;
    rec_out->max_block = bmax;
    rec_out->level = lvl;
    rec_out->k = g.k;
    rec_out->m = g.m;
    rec_out->cell_bytes = g.cell;
    rec_out->positions = 0;
    rec_out->object_len = oe->size;
    rec_out->object_xxh64 = enc_xxh64;
    rec_out->writer_epoch = epoch;
    rec_out->settle_ms = wall_now_ms();
    if (!cfg || cfg->cluster_ec)
        rec_out->stripe_version = stripe_ver;
    memcpy(rec_out->source, source, 96);
    rec_out->nsums = chunk_sums_total(&g);
    rec_out->sums = sums;

    *nh_out = nh;
    *nf_out = nf;
    *ib_out = ib;
    *ilen_out = ilen;
    *tlen_out = tlen;
    return 0;
}

#else /* !TSDB_EC */

int bkrenc_restore_vol(const char *backup_root, const struct bks_vol_man *vm, const char *stage_dir,
                       const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                       struct bkrenc_stats *stats_out, char *err, size_t err_cap)
{
    (void)backup_root;
    (void)stage_dir;
    (void)ops;
    (void)cfg;
    if (stats_out)
        memset(stats_out, 0, sizeof *stats_out);
    if (!vm || vm->nobjs == 0)
        return 0;
    if (err && err_cap)
        snprintf(err, err_cap, "cannot restore %" PRIu64 " EC object(s): this build has no erasure codec (NO_EC=1)",
                 (uint64_t)vm->nobjs);
    return TSDB_ERR_INVALID;
}

int bkrenc_reencode_one(const char *backup_root, const struct bks_obj_entry *oe, bool keep_wal_seq,
                        const struct bkrenc_ops *ops, const struct bkrenc_cfg *cfg,
                        ec_record *rec_out, part_header *nh_out, uint8_t **ib_out, size_t *ilen_out,
                        size_t *tlen_out, part_footer *nf_out, char *err, size_t err_cap)
{
    (void)backup_root;
    (void)oe;
    (void)keep_wal_seq;
    (void)ops;
    (void)cfg;
    if (rec_out)
        memset(rec_out, 0, sizeof *rec_out);
    if (nh_out)
        memset(nh_out, 0, sizeof *nh_out);
    if (ib_out)
        *ib_out = NULL;
    if (ilen_out)
        *ilen_out = 0;
    if (tlen_out)
        *tlen_out = 0;
    if (nf_out)
        memset(nf_out, 0, sizeof *nf_out);
    if (err && err_cap)
        snprintf(err, err_cap, "EC re-encode requires the erasure codec (NO_EC=1)");
    return TSDB_ERR_INVALID;
}

#endif /* TSDB_EC */
