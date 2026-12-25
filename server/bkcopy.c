/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Server-side background backup copy worker (server/bkcopy.h; v0.11.0 P3; docs/design-cluster-data.md E42, §14.3).
 */
#define _GNU_SOURCE
#include "bkcopy.h"

#include "../src/bkcut.h"
#include "../src/compat.h"
#include "../src/ecpart.h"
#include "../src/internal.h"

#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define BKCOPY_SLICE_MAX (4u << 20) /* max single chunk_read_range buffer size (unless 1 stripe is larger) */

/* ---- built-in R6 chunk_backend adapter ---- */

static int be_open_source(void *ctx, uint32_t volume, const uint8_t vuuid[16], const struct ec_record *rec,
                          const chunk_geom *g, chunk_source *src_out, void **handle_out)
{
    chunk_backend *be = ctx;
    if (!be)
        return TSDB_ERR_INVALID;
    chunk_obj *co = NULL;
    int rc = chunk_obj_open_pos(be, volume, vuuid, rec->oid, g, rec->sums, rec->positions, &co);
    if (rc)
        return rc;
    rc = chunk_obj_source(co, src_out);
    if (rc) {
        chunk_obj_close(co);
        return rc;
    }
    *handle_out = co;
    return 0;
}

static void be_close_source(void *ctx, void *handle)
{
    (void)ctx;
    if (handle)
        chunk_obj_close((chunk_obj *)handle);
}

void bkcopy_chunk_ops_backend(chunk_backend *be, struct bkcopy_chunk_ops *out)
{
    memset(out, 0, sizeof *out);
    out->open_source = be_open_source;
    out->close_source = be_close_source;
    out->ctx = be;
}

/* ---- synchronous EC decode callback ---- */

static int write_exact_fd(int fd, const void *buf, size_t len)
{
    const uint8_t *p = buf;
    size_t put = 0;
    while (put < len) {
        ssize_t w = write(fd, p + put, len - put);
        if (w < 0 && errno == EINTR)
            continue;
        if (w <= 0)
            return TSDB_ERR_IO;
        put += (size_t)w;
    }
    return 0;
}

static void set_err(char *buf, size_t cap, const char *fmt, ...)
{
    if (!buf || !cap)
        return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, cap, fmt, ap);
    va_end(ap);
}

/* ---- streaming xxh64 (seed 0; matches xxh64(data, len, 0)) ---- */

#define BKC_P1 11400714785074694791ULL
#define BKC_P2 14029467366897019727ULL
#define BKC_P3 1609587929392839161ULL
#define BKC_P4 9650029242287828579ULL
#define BKC_P5 2870177450012600261ULL

typedef struct bkc_xs {
    uint64_t v[4], total;
    uint8_t buf[32];
    size_t nbuf;
} bkc_xs;

static inline uint64_t bkc_r64(const uint8_t *p)
{
    uint64_t x;
    memcpy(&x, p, 8);
    return x;
}

static inline uint32_t bkc_r32(const uint8_t *p)
{
    uint32_t x;
    memcpy(&x, p, 4);
    return x;
}

static inline uint64_t bkc_rotl64(uint64_t x, int r) { return (x << r) | (x >> (64 - r)); }
static inline uint64_t bkc_xround(uint64_t acc, uint64_t in) { return bkc_rotl64(acc + in * BKC_P2, 31) * BKC_P1; }
static inline uint64_t bkc_xmerge(uint64_t acc, uint64_t v) { return (acc ^ bkc_xround(0, v)) * BKC_P1 + BKC_P4; }

static void bkc_xs_init(bkc_xs *s)
{
    memset(s, 0, sizeof *s);
    s->v[0] = BKC_P1 + BKC_P2;
    s->v[1] = BKC_P2;
    s->v[2] = 0;
    s->v[3] = 0 - BKC_P1;
}

static void bkc_xs_stripe(bkc_xs *s, const uint8_t *p)
{
    for (int i = 0; i < 4; i++)
        s->v[i] = bkc_xround(s->v[i], bkc_r64(p + 8 * i));
}

static void bkc_xs_update(bkc_xs *s, const void *data, size_t len)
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
        bkc_xs_stripe(s, s->buf);
        s->nbuf = 0;
    }
    for (; end - p >= 32; p += 32)
        bkc_xs_stripe(s, p);
    memcpy(s->buf, p, (size_t)(end - p));
    s->nbuf = (size_t)(end - p);
}

static uint64_t bkc_xs_digest(const bkc_xs *s)
{
    uint64_t h;
    if (s->total >= 32) {
        h = bkc_rotl64(s->v[0], 1) + bkc_rotl64(s->v[1], 7) + bkc_rotl64(s->v[2], 12) + bkc_rotl64(s->v[3], 18);
        for (int i = 0; i < 4; i++)
            h = bkc_xmerge(h, s->v[i]);
    } else {
        h = BKC_P5;
    }
    h += s->total;
    const uint8_t *p = s->buf, *end = p + s->nbuf;
    for (; p + 8 <= end; p += 8)
        h = bkc_rotl64(h ^ bkc_xround(0, bkc_r64(p)), 27) * BKC_P1 + BKC_P4;
    if (p + 4 <= end) {
        h = bkc_rotl64(h ^ ((uint64_t)bkc_r32(p) * BKC_P1), 23) * BKC_P2 + BKC_P3;
        p += 4;
    }
    for (; p < end; p++)
        h = bkc_rotl64(h ^ (*p * BKC_P5), 11) * BKC_P1;
    h ^= h >> 33;
    h *= BKC_P2;
    h ^= h >> 29;
    h *= BKC_P3;
    h ^= h >> 32;
    return h;
}

int bkcopy_decode_ec_cb(void *ctx, const char *cut_dir, const struct bk_cut_file *ec_file, const struct ec_record *rec,
                        int out_fd)
{
    (void)cut_dir;
    struct bkcopy_decode_ctx *dc = ctx;
    if (!dc || !dc->chunk_ops || !dc->chunk_ops->open_source || !rec || out_fd < 0)
        return TSDB_ERR_INVALID;

    char oid_hex[33];
    bks_hex_encode(rec->oid, 16, oid_hex);

    chunk_geom g;
    int rc = chunk_geom_make(&g, rec->k, rec->m, rec->cell_bytes, rec->object_len);
    if (rc) {
        set_err(dc->err_buf, dc->err_cap, "invalid EC geometry for %s (oid %s)", ec_file->name, oid_hex);
        fprintf(stderr, "tsdbd: bkcopy: %s: invalid EC geometry (oid %s, rc=%d)\n", ec_file->name, oid_hex, rc);
        return TSDB_ERR_CORRUPT;
    }

    chunk_source src;
    memset(&src, 0, sizeof src);
    void *handle = NULL;
    rc = dc->chunk_ops->open_source(dc->chunk_ops->ctx, dc->volume, dc->vuuid, rec, &g, &src, &handle);
    if (rc) {
        set_err(dc->err_buf, dc->err_cap, "open EC object %s (oid %s) failed: rc=%d", ec_file->name, oid_hex, rc);
        fprintf(stderr, "tsdbd: bkcopy: %s: open EC object (oid %s) failed: rc=%d\n", ec_file->name, oid_hex, rc);
        return rc;
    }
    if (src.positions == 0 && rec->positions != 0)
        src.positions = rec->positions;

    size_t stripe_bytes = (size_t)g.k * (size_t)g.cell;
    size_t buf_sz = stripe_bytes;
    if (buf_sz < BKCOPY_SLICE_MAX && stripe_bytes > 0) {
        size_t mult = BKCOPY_SLICE_MAX / stripe_bytes;
        if (mult > 1)
            buf_sz = mult * stripe_bytes;
    }
    if (buf_sz > rec->object_len && rec->object_len > 0)
        buf_sz = (size_t)rec->object_len;
    if (buf_sz == 0)
        buf_sz = 1;

    uint8_t *buf = malloc(buf_sz);
    if (!buf) {
        if (dc->chunk_ops->close_source)
            dc->chunk_ops->close_source(dc->chunk_ops->ctx, handle);
        return TSDB_ERR_NOMEM;
    }

    bkc_xs xs;
    bkc_xs_init(&xs);
    uint64_t off = 0;
    while (off < rec->object_len) {
        size_t take = rec->object_len - off > buf_sz ? buf_sz : (size_t)(rec->object_len - off);
        if (dc->pace) {
            rc = dc->pace(dc->pace_ctx, take);
            if (rc)
                break;
        }
        chunk_report crep;
        memset(&crep, 0, sizeof crep);
        /* flags == 0: verify EVERY cell against rec->sums and reconstruct up to m missing/damaged positions. */
        rc = chunk_read_range(&src, &g, rec->sums, off, take, buf, 0, &crep);
        if (rc) {
            set_err(dc->err_buf, dc->err_cap, "EC decode %s (oid %s) at off %" PRIu64 " failed: rc=%d",
                    ec_file->name, oid_hex, off, rc);
            fprintf(stderr, "tsdbd: bkcopy: %s: EC decode (oid %s) at off %" PRIu64 " failed: rc=%d\n",
                    ec_file->name, oid_hex, off, rc);
            break;
        }
        bkc_xs_update(&xs, buf, take);
        rc = write_exact_fd(out_fd, buf, take);
        if (rc) {
            set_err(dc->err_buf, dc->err_cap, "write decoded %s (oid %s) failed: rc=%d", ec_file->name, oid_hex, rc);
            fprintf(stderr, "tsdbd: bkcopy: %s: write decoded object (oid %s) failed: rc=%d\n",
                    ec_file->name, oid_hex, rc);
            break;
        }
        off += take;
    }

    if (rc == 0) {
        uint64_t got_xxh = bkc_xs_digest(&xs);
        if (got_xxh != rec->object_xxh64) {
            set_err(dc->err_buf, dc->err_cap, "EC decode %s (oid %s) object_xxh64 mismatch (%016" PRIx64 " != %016" PRIx64 ")",
                    ec_file->name, oid_hex, got_xxh, rec->object_xxh64);
            fprintf(stderr, "tsdbd: bkcopy: %s: EC decode (oid %s) object_xxh64 mismatch (%016" PRIx64 " != %016" PRIx64 ")\n",
                    ec_file->name, oid_hex, got_xxh, rec->object_xxh64);
            rc = TSDB_ERR_CORRUPT;
        }
    }

    free(buf);
    if (dc->chunk_ops->close_source)
        dc->chunk_ops->close_source(dc->chunk_ops->ctx, handle);
    return rc;
}

/* ---- worker & token bucket ---- */

struct bkcopy_node {
    uint64_t id;
    struct bkcopy_job job;
    bool cancelled;
    struct bkcopy_node *next;
};

struct bkcopy {
    pthread_mutex_t mu;
    pthread_cond_t cv;      /* signals worker (new job, rate change, cancel, stop) */
    pthread_cond_t done_cv; /* signals waiters when a job finishes */
    pthread_t thr;
    bool started;
    bool stop;

    uint32_t backup_mb_s;
    bool unpaced;

    /* Token bucket state (guarded by mu). */
    double tokens;
    double burst;
    uint64_t last_ns;

    /* Serial queue (`backup_max` = 1 volume at a time). */
    struct bkcopy_node *head;
    struct bkcopy_node *tail;
    uint32_t queued;
    uint64_t next_id;
    uint64_t active_id;
    bool active_cancelled;
    uint64_t act_bytes; /* bytes the active job has put through the pacer so far (live progress, bkcopy_progress) */
    uint64_t act_ticks; /* pacer calls of the active job: also files that move no bytes (a skipped one) */

    /* Aggregate stats (guarded by mu). */
    uint64_t jobs_done;
    uint64_t jobs_failed;
    uint64_t files_copied;
    uint64_t files_skipped;
    uint64_t objects_copied;
    uint64_t objects_skipped;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
    uint64_t pace_wait_ns;
    uint64_t pace_waits;
};

static uint64_t mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static double calc_burst(uint32_t mb_s)
{
    /* Cap burst to ~100 ms of rate (at least 64 KiB, at most 2 MiB) for smooth pacing. */
    double rate = (double)mb_s * (1024.0 * 1024.0);
    double b = rate * 0.1;
    if (b < 65536.0)
        b = 65536.0;
    if (b > (double)(2u << 20))
        b = (double)(2u << 20);
    return b;
}

#ifdef TSDB_TEST_HOOKS
static char g_slow_file[4200];

void bkcopy_test_slow_file(const char *path)
{
    snprintf(g_slow_file, sizeof g_slow_file, "%s", path ? path : "");
}
#endif

/* The active job was cancelled, or the worker is being stopped (under mu). */
static bool told_to_stop(const struct bkcopy *bc, size_t bytes)
{
#ifdef TSDB_TEST_HOOKS
    if (bytes && bks_mutant == BKS_MUT_STOPLATE)
        return false; /* planted bug: heard only between two files */
#endif
    (void)bytes;
    return bc->stop || bc->active_cancelled;
}

static int bkcopy_pace_cb(void *ctx, size_t bytes)
{
    struct bkcopy *bc = ctx;
    if (!bc)
        return 0;
#ifdef TSDB_TEST_HOOKS
    /* tests (2 s a call): a copy that takes long but never stands still, while <dir>/backup_slow exists */
    if (g_slow_file[0] && access(g_slow_file, F_OK) == 0) {
        struct timespec ts = {2, 0};
        nanosleep(&ts, NULL);
    }
#endif

    pthread_mutex_lock(&bc->mu);
    if (told_to_stop(bc, bytes)) {
        pthread_mutex_unlock(&bc->mu);
        return TSDB_ERR_ABANDONED;
    }
    bc->act_ticks++;
    bc->act_bytes += bytes;
    if (bytes == 0 || bc->unpaced) {
        pthread_mutex_unlock(&bc->mu);
        return 0;
    }

    size_t rem = bytes;
    while (rem > 0) {
        if (told_to_stop(bc, bytes)) {
            pthread_mutex_unlock(&bc->mu);
            return TSDB_ERR_ABANDONED;
        }
        uint64_t now = mono_ns();
        double rate = (double)bc->backup_mb_s * (1024.0 * 1024.0);
        if (now > bc->last_ns) {
            double add = (double)(now - bc->last_ns) * (rate / 1e9);
            bc->tokens += add;
            if (bc->tokens > bc->burst)
                bc->tokens = bc->burst;
            bc->last_ns = now;
        }
        size_t chunk = rem;
        if ((double)chunk > bc->burst)
            chunk = (size_t)bc->burst;
        if (bc->tokens >= (double)chunk) {
            bc->tokens -= (double)chunk;
            rem -= chunk;
            continue;
        }
        double need = (double)chunk - bc->tokens;
        int64_t wait_ns = (int64_t)(need * 1e9 / rate) + 1;
        if (wait_ns < 100000LL)
            wait_ns = 100000LL; /* at least 0.1 ms to avoid spin */
        struct timespec dl;
        tsdb_cond_deadline_ns(&dl, wait_ns);
        uint64_t t0 = mono_ns();
        bc->pace_waits++;
        (void)pthread_cond_timedwait(&bc->cv, &bc->mu, &dl);
        uint64_t t1 = mono_ns();
        if (t1 > t0)
            bc->pace_wait_ns += (t1 - t0);
    }

    pthread_mutex_unlock(&bc->mu);
    return 0;
}

static void run_job(struct bkcopy *bc, const struct bkcopy_node *node)
{
    struct bkcopy_result res;
    memset(&res, 0, sizeof res);
    res.job_id = node->id;
    res.backup_id = node->job.backup_id;
    res.volume = -1;

    int rc = 0;
    if (node->cancelled) {
        rc = TSDB_ERR_ABANDONED;
        set_err(res.err, sizeof res.err, "backup job cancelled");
    }

    struct bk_cut_man cm;
    memset(&cm, 0, sizeof cm);
    if (rc == 0) {
        rc = bk_cut_man_read(node->job.cut_dir, &cm);
        if (rc) {
            set_err(res.err, sizeof res.err, "read CUT manifest in %s failed: rc=%d", node->job.cut_dir, rc);
            fprintf(stderr, "tsdbd: bkcopy: %s\n", res.err);
        } else {
            res.volume = cm.volume >= 0 ? cm.volume : 0;
        }
    }

    if (rc == 0) {
        struct bkcopy_decode_ctx dctx;
        memset(&dctx, 0, sizeof dctx);
        dctx.chunk_ops = node->job.has_chunk_ops ? &node->job.chunk_ops : NULL;
        dctx.volume = (uint32_t)(cm.volume >= 0 ? cm.volume : 0);
        memcpy(dctx.vuuid, cm.uuid, 16);
        dctx.pace = bkcopy_pace_cb;
        dctx.pace_ctx = bc;
        dctx.err_buf = res.err;
        dctx.err_cap = sizeof res.err;

        bks_obj_decode_fn dec_fn = node->job.has_chunk_ops ? bkcopy_decode_ec_cb : NULL;
        rc = bks_copy_cut(node->job.store, node->job.backup_id, node->job.cut_dir, node->job.cluster_ec, dec_fn, &dctx,
                          bkcopy_pace_cb, bc, &res.vol_man, &res.stats);
        if (rc && !res.err[0]) {
            set_err(res.err, sizeof res.err, "copy cut %s (backup %" PRIu64 " v%" PRId64 ") failed: rc=%d",
                    node->job.cut_dir, node->job.backup_id, res.volume, rc);
            fprintf(stderr, "tsdbd: bkcopy: %s\n", res.err);
        }
    }
    bk_cut_man_free(&cm);

    /* Always release the live volume's hard-linked cut directory when vol_dir is provided. */
    if (node->job.vol_dir[0]) {
        int rel_rc = bk_release(node->job.vol_dir, node->job.backup_id);
        if (rel_rc != 0) {
            fprintf(stderr, "tsdbd: bkcopy: bk_release(%s, %" PRIu64 ") failed: rc=%d\n", node->job.vol_dir,
                    node->job.backup_id, rel_rc);
            if (rc == 0) {
                rc = rel_rc;
                set_err(res.err, sizeof res.err, "bk_release(%s, %" PRIu64 ") failed: rc=%d", node->job.vol_dir,
                        node->job.backup_id, rel_rc);
            }
        }
    }

    res.status = rc;

    pthread_mutex_lock(&bc->mu);
    if (rc == 0)
        bc->jobs_done++;
    else
        bc->jobs_failed++;
    bc->files_copied += res.stats.files_copied;
    bc->files_skipped += res.stats.files_skipped;
    bc->objects_copied += res.stats.objects_copied;
    bc->objects_skipped += res.stats.objects_skipped;
    bc->bytes_copied += res.stats.bytes_copied;
    bc->bytes_skipped += res.stats.bytes_skipped;
    pthread_mutex_unlock(&bc->mu);

    if (node->job.done)
        node->job.done(node->job.done_ctx, &res);
}

static void *worker_main(void *arg)
{
    struct bkcopy *bc = arg;
    tsdb_thread_name("tsdb-bkcopy");

    for (;;) {
        pthread_mutex_lock(&bc->mu);
        while (!bc->head && !bc->stop)
            pthread_cond_wait(&bc->cv, &bc->mu);
        struct bkcopy_node *n = bc->head;
        if (!n) {
            /* stop && empty queue */
            pthread_mutex_unlock(&bc->mu);
            break;
        }
        bc->head = n->next;
        if (!bc->head)
            bc->tail = NULL;
        bc->queued--;
        bc->active_id = n->id;
        bc->act_bytes = 0;
        bc->act_ticks = 0;
        bc->active_cancelled = n->cancelled || bc->stop;
        if (bc->stop)
            n->cancelled = true;
        pthread_mutex_unlock(&bc->mu);

        run_job(bc, n);
        free(n);

        pthread_mutex_lock(&bc->mu);
        bc->active_id = 0;
        bc->active_cancelled = false;
        pthread_cond_broadcast(&bc->done_cv);
        pthread_mutex_unlock(&bc->mu);
    }
    return NULL;
}

int bkcopy_create(const struct bkcopy_cfg *cfg, struct bkcopy **out)
{
    if (!out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    struct bkcopy *bc = calloc(1, sizeof *bc);
    if (!bc)
        return TSDB_ERR_NOMEM;

    uint32_t mb_s = (cfg && cfg->backup_mb_s > 0) ? cfg->backup_mb_s : BKCOPY_DEFAULT_MB_S;
    bc->backup_mb_s = mb_s;
    bc->unpaced = cfg ? cfg->unpaced : false;
    bc->burst = calc_burst(mb_s);
    bc->tokens = bc->burst * 0.5;
    bc->last_ns = mono_ns();
    bc->next_id = 1;

    if (pthread_mutex_init(&bc->mu, NULL) != 0) {
        free(bc);
        return TSDB_ERR_IO;
    }
    if (tsdb_cond_init_mono(&bc->cv) != 0) {
        pthread_mutex_destroy(&bc->mu);
        free(bc);
        return TSDB_ERR_IO;
    }
    if (tsdb_cond_init_mono(&bc->done_cv) != 0) {
        pthread_cond_destroy(&bc->cv);
        pthread_mutex_destroy(&bc->mu);
        free(bc);
        return TSDB_ERR_IO;
    }
    if (pthread_create(&bc->thr, NULL, worker_main, bc) != 0) {
        pthread_cond_destroy(&bc->done_cv);
        pthread_cond_destroy(&bc->cv);
        pthread_mutex_destroy(&bc->mu);
        free(bc);
        return TSDB_ERR_IO;
    }
    bc->started = true;
    *out = bc;
    return 0;
}

void bkcopy_destroy(struct bkcopy *bc)
{
    if (!bc)
        return;
    pthread_mutex_lock(&bc->mu);
    bc->stop = true;
    bc->active_cancelled = true;
    for (struct bkcopy_node *n = bc->head; n; n = n->next)
        n->cancelled = true;
    pthread_cond_broadcast(&bc->cv);
    pthread_mutex_unlock(&bc->mu);

    if (bc->started)
        pthread_join(bc->thr, NULL);
    pthread_cond_destroy(&bc->done_cv);
    pthread_cond_destroy(&bc->cv);
    pthread_mutex_destroy(&bc->mu);
    free(bc);
}

void bkcopy_set_rate_mb_s(struct bkcopy *bc, uint32_t mb_s)
{
    if (!bc)
        return;
    if (mb_s == 0)
        mb_s = BKCOPY_DEFAULT_MB_S;
    pthread_mutex_lock(&bc->mu);
    bc->backup_mb_s = mb_s;
    bc->burst = calc_burst(mb_s);
    if (bc->tokens > bc->burst)
        bc->tokens = bc->burst;
    pthread_cond_broadcast(&bc->cv);
    pthread_mutex_unlock(&bc->mu);
}

int bkcopy_submit(struct bkcopy *bc, const struct bkcopy_job *job, uint64_t *job_id_out)
{
    if (!bc || !job || !job->store || !job->cut_dir[0])
        return TSDB_ERR_INVALID;
    struct bkcopy_node *n = calloc(1, sizeof *n);
    if (!n)
        return TSDB_ERR_NOMEM;
    n->job = *job;

    pthread_mutex_lock(&bc->mu);
    if (bc->stop) {
        pthread_mutex_unlock(&bc->mu);
        free(n);
        return TSDB_ERR_ABANDONED;
    }
    n->id = bc->next_id++;
    if (bc->tail)
        bc->tail->next = n;
    else
        bc->head = n;
    bc->tail = n;
    bc->queued++;
    if (job_id_out)
        *job_id_out = n->id;
    pthread_cond_signal(&bc->cv);
    pthread_mutex_unlock(&bc->mu);
    return 0;
}

int bkcopy_cancel(struct bkcopy *bc, uint64_t job_id)
{
    if (!bc || job_id == 0)
        return TSDB_ERR_INVALID;
    int rc = TSDB_ERR_NOTFOUND;
    pthread_mutex_lock(&bc->mu);
    if (bc->active_id == job_id) {
        bc->active_cancelled = true;
        pthread_cond_broadcast(&bc->cv);
        rc = 0;
    } else {
        for (struct bkcopy_node *n = bc->head; n; n = n->next) {
            if (n->id == job_id) {
                n->cancelled = true;
                rc = 0;
                break;
            }
        }
    }
    pthread_mutex_unlock(&bc->mu);
    return rc;
}

static bool job_pending_locked(const struct bkcopy *bc, uint64_t job_id)
{
    if (bc->active_id == job_id)
        return true;
    for (const struct bkcopy_node *n = bc->head; n; n = n->next)
        if (n->id == job_id)
            return true;
    return false;
}

int bkcopy_wait(struct bkcopy *bc, uint64_t job_id)
{
    if (!bc || job_id == 0)
        return TSDB_ERR_INVALID;
    pthread_mutex_lock(&bc->mu);
    while (job_pending_locked(bc, job_id))
        pthread_cond_wait(&bc->done_cv, &bc->mu);
    pthread_mutex_unlock(&bc->mu);
    return 0;
}

void bkcopy_wait_all(struct bkcopy *bc)
{
    if (!bc)
        return;
    pthread_mutex_lock(&bc->mu);
    while (bc->active_id != 0 || bc->head != NULL)
        pthread_cond_wait(&bc->done_cv, &bc->mu);
    pthread_mutex_unlock(&bc->mu);
}

int bkcopy_progress(struct bkcopy *bc, uint64_t job_id, uint64_t *bytes, uint64_t *ticks)
{
    *bytes = *ticks = 0;
    if (!bc)
        return -1;
    int rc = -1;
    pthread_mutex_lock(&bc->mu);
    if (job_id && bc->active_id == job_id) {
        *bytes = bc->act_bytes;
        *ticks = bc->act_ticks;
        rc = 0;
    }
    pthread_mutex_unlock(&bc->mu);
    return rc;
}

void bkcopy_stats(struct bkcopy *bc, struct bkcopy_stats *out)
{
    if (!bc || !out)
        return;
    pthread_mutex_lock(&bc->mu);
    out->jobs_done = bc->jobs_done;
    out->jobs_failed = bc->jobs_failed;
    out->files_copied = bc->files_copied;
    out->files_skipped = bc->files_skipped;
    out->objects_copied = bc->objects_copied;
    out->objects_skipped = bc->objects_skipped;
    out->bytes_copied = bc->bytes_copied;
    out->bytes_skipped = bc->bytes_skipped;
    out->pace_wait_ns = bc->pace_wait_ns;
    out->pace_waits = bc->pace_waits;
    out->active = bc->active_id != 0 ? 1u : 0u;
    out->queued = bc->queued;
    out->backup_mb_s = bc->backup_mb_s;
    pthread_mutex_unlock(&bc->mu);
}
