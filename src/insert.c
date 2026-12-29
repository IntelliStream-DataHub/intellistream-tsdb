/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Insert path: bring rows into (partition, series, ts) order and write one
 * part per partition, like a MergeTree INSERT. All sorting is stable, and
 * only the last row of equal (series, ts) keys is written.
 *
 * Already sorted input is written straight from the caller's arrays. Common
 * "one row per series per timestamp" batches are sorted by time but not by
 * series; the radix sort then skips every timestamp digit because a stable
 * sort by series keeps the time order.
 *
 * Values are slots of the batch's type (4 or 8 bytes). The sort moves 16-byte
 * records whatever the type: their payload is the value itself for 4-byte
 * types, and the row's index for 8-byte ones, gathered after sorting.
 */
#include "internal.h"

#include <stdlib.h>
#include <unistd.h>

#define SORT_CHUNK_ROWS (8u << 20) /* bounds sort memory to ~256 MiB */

/* Grow-only per-thread buffers for sorting and import, so steady inserts do not fault
 * in fresh pages every batch. Freed via tsdb_free_big when growing or when the thread exits.
 * SCR_IN_* are the caller's (eng_insert_scratch) and never touched inside eng_insert; SCR_FENCE
 * is the table of lw_fence_rows (lw_table_take); SCR_VALS is vals_import's (vals_scratch_take). */
enum {
    SCR_A,
    SCR_B,
    SCR_S,
    SCR_T,
    SCR_V,
    SCR_CNT,
    SCR_PK,
    SCR_DUP_T,
    SCR_DUP_V,
    SCR_IN_S,
    SCR_IN_T,
    SCR_IN_V,
    SCR_FENCE,
    SCR_VALS,
    SCR_LOSSY,
    SCR_N
};
typedef struct scratch {
    void *p[SCR_N];
    size_t cap[SCR_N];
} scratch;

static pthread_key_t scratch_key;
static bool scratch_key_ok;
static pthread_once_t scratch_once = PTHREAD_ONCE_INIT;

static void scratch_free(void *arg)
{
    scratch *s = arg;
    for (int i = 0; i < SCR_N; i++)
        tsdb_free_big(s->p[i], s->cap[i]);
    free(s);
}

static void scratch_init(void) { scratch_key_ok = pthread_key_create(&scratch_key, scratch_free) == 0; }

static void *scratch_get(int slot, size_t bytes)
{
    if (bytes == 0)
        bytes = 1;
    pthread_once(&scratch_once, scratch_init);
    if (!scratch_key_ok)
        return NULL;
    scratch *s = pthread_getspecific(scratch_key);
    if (!s) {
        s = calloc(1, sizeof *s);
        if (!s || pthread_setspecific(scratch_key, s) != 0) {
            free(s);
            return NULL;
        }
    }
    if (s->cap[slot] < bytes) {
        tsdb_free_big(s->p[slot], s->cap[slot]);
        s->p[slot] = malloc(bytes);
        s->cap[slot] = s->p[slot] ? bytes : 0;
    }
    return s->p[slot];
}

void *eng_insert_scratch(int which, size_t bytes)
{
    return which >= 0 && which < 3 ? scratch_get(SCR_IN_S + which, bytes ? bytes : 1) : NULL;
}

/* Other threads read a registered fence's table until its lw_leave, so it is the thread's only while no fence of the
 * thread holds it: an insert nested in a fence's window (a test hook, another volume) gets NULL and allocates. */
static __thread bool fence_taken;

void *lw_table_take(size_t bytes)
{
    if (fence_taken)
        return NULL;
    void *p = scratch_get(SCR_FENCE, bytes);
    fence_taken = p != NULL;
    return p;
}

void lw_table_put(void) { fence_taken = false; }

static __thread bool vals_taken;

void *vals_scratch_take(size_t bytes)
{
    if (vals_taken)
        return NULL;
    void *p = scratch_get(SCR_VALS, bytes);
    vals_taken = p != NULL;
    return p;
}

void vals_scratch_put(void) { vals_taken = false; }

typedef struct rec {
    int64_t ts;
    uint32_t series;
    uint32_t v; /* 4-byte types: the value's bits; 8-byte types: the row (chunks have < 2^32 rows) */
} rec;

/* How the rows of one batch map to partitions (classes.c): with `ucls` >= 0 every series has that class at
 * every time (series_check saw it), and a row's partition is today's arithmetic with that class's length;
 * else each series' class is looked up where its range runs out. */
typedef struct pctx {
    eng *db;
    int ucls;
    bool do_quant;
} pctx;

typedef struct prange {
    int64_t p, lo, hi; /* partition key, and the time range [lo, hi) where a series' rows have that key */
    int64_t q;         /* number of the partition within its class */
    int c;             /* class */
} prange;

static inline void prange_of(const pctx *x, uint32_t s, int64_t ts, prange *r)
{
    const eng *db = x->db;
    int64_t slo = INT64_MIN, shi = INT64_MAX;
    int c = LIKELY(x->ucls >= 0) ? x->ucls : cls_at(x->db, s, ts, &slo, &shi);
    int64_t len = db->cls_len[c];
    r->c = c;
    r->q = floor_div(ts, len);
    r->p = r->q * db->cls_km[c] + c;
    r->lo = sat_mul(r->q, len);
    r->hi = sat_add(r->lo, len);
    if (UNLIKELY(slo > r->lo))
        r->lo = slo;
    if (UNLIKELY(shi < r->hi))
        r->hi = shi;
}

/* Dense numbers for the partitions a batch's rows can fall in: per class, those its time range spans. */
typedef struct dmap {
    int64_t qmin[PART_CLASSES];
    uint64_t base[PART_CLASSES], np;
} dmap;

/* false when the batch spans too many partitions for a dense table */
static bool dmap_init(const pctx *x, int64_t tmin, int64_t tmax, dmap *m)
{
    m->np = 0;
    for (int c = 0; c < PART_CLASSES; c++) {
        m->base[c] = m->np;
        if (x->ucls >= 0 ? c != x->ucls : (c > 0 && !x->db->cls_on))
            continue;
        m->qmin[c] = floor_div(tmin, x->db->cls_len[c]);
        uint64_t span = (uint64_t)floor_div(tmax, x->db->cls_len[c]) - (uint64_t)m->qmin[c] + 1;
        if (span > (1u << 20))
            return false;
        m->np += span;
    }
    return m->np <= (1u << 20);
}

static inline size_t dmap_idx(const dmap *m, const prange *r) { return (size_t)(m->base[r->c] + (r->q - m->qmin[r->c])); }

/* bucket_write's per-series cursor: the time range of its current partition and that partition's counter */
typedef struct bcur {
    int64_t lo, hi;
    size_t slot; /* dense partition number x series in the batch + this series */
} bcur;

static inline void bcur_set(const pctx *x, const dmap *m, uint32_t s, int64_t ts, size_t k, size_t ns, bcur *b)
{
    prange r;
    prange_of(x, s, ts, &r);
    b->lo = r.lo;
    b->hi = r.hi;
    b->slot = dmap_idx(m, &r) * ns + k;
}

/* hi saturates at INT64_MAX for the last partition, which then includes INT64_MAX itself */

static inline bool in_lohi(int64_t lo, int64_t hi, int64_t ts)
{
    return ts >= lo && (ts < hi || (hi == INT64_MAX && ts == INT64_MAX));
}

static inline bool in_prange(const prange *r, int64_t ts) { return in_lohi(r->lo, r->hi, ts); }

int part_list_push(part_list *l, part *p)
{
    if (l->n == l->cap) {
        size_t cap = l->cap ? l->cap * 2 : 8;
        part **a = realloc(l->p, cap * sizeof *a);
        if (!a)
            return TSDB_ERR_NOMEM;
        l->p = a;
        l->cap = cap;
    }
    l->p[l->n++] = p;
    return 0;
}

static int pw_add_quant(part_writer *w, uint32_t s, int type, const int64_t *ts, const void *v, size_t n,
                        bool do_quant)
{
    if (LIKELY(!do_quant || !lossy_batch_active(w->db, type, NULL, s, n)))
        return pw_add(w, s, type, ts, v, n);
    size_t wd = type_width(type);
    const size_t chunk = 65536;
    size_t cap = n < chunk ? n : chunk;
    uint8_t *qv = scratch_get(SCR_LOSSY, cap * wd);
    if (!qv)
        return TSDB_ERR_NOMEM;
    for (size_t off = 0; off < n; off += chunk) {
        size_t m = n - off < chunk ? n - off : chunk;
        lossy_quantize_batch(w->db, type, NULL, s, ts + off, (const uint8_t *)v + off * wd, qv, m);
        int rc = pw_add(w, s, type, ts + off, qv, m);
        if (rc)
            return rc;
    }
    return 0;
}

/* Adds one series run to w according to its timestamp mode:
 * - TS_MODE_DUP: keep all duplicate timestamps in insertion order;
 * - TS_MODE_UNIQUE: keep only the last row of equal timestamps;
 * - TS_MODE_COUNTER: coalesce equal timestamps by saturating int64 delta sum. */
static int add_run_mode(part_writer *w, uint32_t s, int type, const int64_t *ts, const uint8_t *v, size_t n,
                        bool do_quant)
{
    int mode = eng_series_mode(w->db, s);
    if (mode == TS_MODE_DUP)
        return pw_add_quant(w, s, type, ts, v, n, do_quant);
    size_t dup = 1, wd = type_width(type);
    while (dup < n && ts[dup] != ts[dup - 1])
        dup++;
    if (dup >= n)
        return pw_add_quant(w, s, type, ts, v, n, do_quant); /* the common case: no duplicates */
    int64_t *t2 = scratch_get(SCR_DUP_T, n * sizeof *t2);
    uint8_t *v2 = scratch_get(SCR_DUP_V, n * wd);
    if (!t2 || !v2)
        return TSDB_ERR_NOMEM;
    size_t o = 0;
    if (mode == TS_MODE_COUNTER) {
        int64_t *iv2 = (int64_t *)v2;
        const int64_t *iv = (const int64_t *)v;
        for (size_t i = 0; i < n; i++) {
            if (o && t2[o - 1] == ts[i]) {
                iv2[o - 1] = counter_slot_add(iv2[o - 1], iv[i]);
            } else {
                t2[o] = ts[i];
                iv2[o] = iv[i];
                o++;
            }
        }
    } else {
        for (size_t i = 0; i < n; i++) {
            if (o && t2[o - 1] == ts[i])
                o--;
            t2[o] = ts[i];
            memcpy(v2 + o * wd, v + i * wd, wd);
            o++;
        }
    }
    return pw_add_quant(w, s, type, t2, v2, o, do_quant);
}

/* fdatasyncs and closes the parts' files whose sync write_sorted deferred; the first error wins */
static int sync_deferred(int *fds, size_t n, int rc)
{
    for (size_t i = 0; i < n; i++) {
        if (rc == 0 && tsdb_fdatasync(fds[i]) != 0)
            rc = TSDB_ERR_IO;
        close(fds[i]);
    }
    return rc;
}

/* Writes rows already in (partition, series, ts) order, equal keys in
 * insertion order, as pending parts appended to `collect`. Their files are
 * synced together at the end: a batch spanning several partitions (or classes)
 * then pays about one journal commit, not one per part. */
static int write_sorted(const pctx *x, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                        const void *v, size_t n, uint64_t wal_seq, part_list *collect)
{
    if (x->db->test_midplace)
        x->db->test_midplace(x->db->test_midplace_arg);
    eng *db = x->db;
    size_t wd = type_width(type);
    size_t i = 0;
    int fds_local[8], *fds = fds_local;
    size_t nfd = 0, cap = 8;
    int rc = 0;
    while (i < n) {
        prange r;
        prange_of(x, series ? series[i] : cs, ts[i], &r);
        int64_t key = r.p;
        size_t j = i + 1;
        /* rows of one key are contiguous; in uniform batches every series shares the ranges */
        for (; j < n; j++) {
            uint32_t s = series ? series[j] : cs;
            if (in_prange(&r, ts[j]) && (x->ucls >= 0 || !series || s == series[j - 1]))
                continue;
            prange_of(x, s, ts[j], &r);
            if (r.p != key)
                break;
        }
        if (nfd == cap) {
            int *nf = malloc(2 * cap * sizeof *nf);
            if (!nf) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            memcpy(nf, fds, nfd * sizeof *nf);
            if (fds != fds_local)
                free(fds);
            fds = nf;
            cap *= 2;
        }
        part_writer w;
        if ((rc = pw_begin(&w, db, key, wal_seq)) != 0)
            break;
        int dfd = -1;
        w.defer_fd = &dfd;
        for (size_t k = i; k < j && rc == 0;) {
            uint32_t s = series ? series[k] : cs;
            size_t m = k + 1;
            if (series)
                while (m < j && series[m] == s)
                    m++;
            else
                m = j;
            rc = add_run_mode(&w, s, type, ts + k, (const uint8_t *)v + k * wd, m - k, x->do_quant);
            k = m;
        }
        if (rc) {
            pw_abort(&w);
            break;
        }
        part *p; /* numbered when committed */
        rc = pw_finish_pending(&w, 0, 0, 0, &p);
        if (dfd >= 0)
            fds[nfd++] = dfd;
        if (rc)
            break;
        if (p && (rc = part_list_push(collect, p)) != 0) {
            parts_discard(db, &p, 1);
            break;
        }
        i = j;
    }
    rc = sync_deferred(fds, nfd, rc);
    if (fds != fds_local)
        free(fds);
    return rc;
}

static void insertion_sort(rec *a, size_t n)
{
    for (size_t i = 1; i < n; i++) {
        rec x = a[i];
        size_t j = i;
        while (j > 0 && (a[j - 1].series > x.series || (a[j - 1].series == x.series && a[j - 1].ts > x.ts))) {
            a[j] = a[j - 1];
            j--;
        }
        a[j] = x;
    }
}

/* LSD radix sort by (series, ts) within one partition. Returns the buffer
 * holding the result (a or tmp). Digits that are constant are skipped. */
static rec *lsd_sort(rec *a, rec *tmp, size_t n, bool ts_sorted)
{
    if (n < 64) {
        insertion_sort(a, n);
        return a;
    }
    int64_t tmin = a[0].ts;
    for (size_t i = 1; i < n; i++)
        if (a[i].ts < tmin)
            tmin = a[i].ts;
    static __thread uint32_t h[12][256];
    memset(h, 0, sizeof h);
    for (size_t i = 0; i < n; i++) {
        uint64_t u = (uint64_t)a[i].ts - (uint64_t)tmin;
        uint32_t s = a[i].series;
        for (int b = 0; b < 8; b++)
            h[b][(u >> (8 * b)) & 0xff]++;
        for (int b = 0; b < 4; b++)
            h[8 + b][(s >> (8 * b)) & 0xff]++;
    }
    for (int d = ts_sorted ? 8 : 0; d < 12; d++) {
        uint64_t u = (uint64_t)a[0].ts - (uint64_t)tmin;
        uint32_t first = d < 8 ? (uint32_t)((u >> (8 * d)) & 0xff) : (a[0].series >> (8 * (d - 8))) & 0xff;
        if (h[d][first] == n)
            continue; /* every row has the same digit */
        uint32_t off[256], sum = 0;
        for (int k = 0; k < 256; k++) {
            off[k] = sum;
            sum += h[d][k];
        }
        if (d < 8) {
            int shift = 8 * d;
            for (size_t i = 0; i < n; i++) {
                uint64_t x = (uint64_t)a[i].ts - (uint64_t)tmin;
                tmp[off[(x >> shift) & 0xff]++] = a[i];
            }
        } else {
            int shift = 8 * (d - 8);
            for (size_t i = 0; i < n; i++)
                tmp[off[(a[i].series >> shift) & 0xff]++] = a[i];
        }
        rec *t = a;
        a = tmp;
        tmp = t;
    }
    return a;
}

static inline bool rec_less(const pctx *x, const rec *a, const rec *b)
{
    prange ra, rb;
    prange_of(x, a->series, a->ts, &ra);
    prange_of(x, b->series, b->ts, &rb);
    int64_t pa = ra.p, pb = rb.p;
    if (pa != pb)
        return pa < pb;
    if (a->series != b->series)
        return a->series < b->series;
    return a->ts < b->ts;
}

/* Stable bottom-up merge sort, for batches spanning very many partitions.
 * Returns the buffer holding the result. */
static rec *merge_sort_recs(const pctx *x, rec *a, rec *tmp, size_t n)
{
    for (size_t width = 1; width < n; width *= 2) {
        for (size_t lo = 0; lo < n; lo += 2 * width) {
            size_t mid = MIN(lo + width, n), hi = MIN(lo + 2 * width, n), i = lo, j = mid, k = lo;
            while (i < mid && j < hi)
                tmp[k++] = rec_less(x, &a[j], &a[i]) ? a[j++] : a[i++];
            while (i < mid)
                tmp[k++] = a[i++];
            while (j < hi)
                tmp[k++] = a[j++];
        }
        rec *t = a;
        a = tmp;
        tmp = t;
    }
    return a;
}

/* Rows where every series is in time order (what collectors send, even when
 * series have different intervals): a stable counting sort on (partition,
 * series) keeps each series' time order, so one counting pass and one scatter
 * pass straight into the output arrays sort the batch. Returns 1 when a series
 * goes back in time or the key space is too sparse, and the caller falls back
 * to the radix sort. */
static int bucket_write(const pctx *x, int type, const uint32_t *series, const int64_t *ts, const void *v, size_t n,
                        uint64_t wal_seq, part_list *collect, bool refuse)
{
    size_t wd = type_width(type);
    uint32_t smin = UINT32_MAX, smax = 0;
    int64_t tmin = INT64_MAX, tmax = INT64_MIN;
    for (size_t i = 0; i < n; i++) {
        smin = series[i] < smin ? series[i] : smin;
        smax = series[i] > smax ? series[i] : smax;
        tmin = ts[i] < tmin ? ts[i] : tmin;
        tmax = ts[i] > tmax ? ts[i] : tmax;
    }
    if (refuse && tmax == TS_UNREACHABLE)
        return TSDB_ERR_INVALID;
    dmap dm;
    uint64_t ns = (uint64_t)smax - smin + 1;
    if (!dmap_init(x, tmin, tmax, &dm))
        return 1;
    uint64_t np = dm.np;
    if (ns * np > MAX(n / 2, (size_t)65536))
        return 1;
    size_t nb = (size_t)(ns * np);
    size_t *cnt = scratch_get(SCR_CNT, (nb + 1) * sizeof *cnt);
    bcur *pr = scratch_get(SCR_A, ns * sizeof *pr); /* each series' current partition */
    int64_t *last = scratch_get(SCR_B, ns * sizeof *last);
    uint32_t *os = scratch_get(SCR_S, n * sizeof *os);
    int64_t *ot = scratch_get(SCR_T, n * sizeof *ot);
    uint8_t *ov = scratch_get(SCR_V, n * wd);
    if (!cnt || !pr || !last || !os || !ot || !ov)
        return TSDB_ERR_NOMEM;
    memset(cnt, 0, (nb + 1) * sizeof *cnt);
    for (size_t k = 0; k < ns; k++) {
        pr[k].lo = INT64_MAX; /* forces a lookup on first use */
        pr[k].hi = INT64_MIN;
        last[k] = INT64_MIN;
    }
    /* a series' partition only moves forward, so it is tracked rather than divided out per row */
    for (size_t i = 0; i < n; i++) {
        size_t k = series[i] - smin;
        if (UNLIKELY(ts[i] < last[k]))
            return 1;
        last[k] = ts[i];
        if (UNLIKELY(!in_lohi(pr[k].lo, pr[k].hi, ts[i])))
            bcur_set(x, &dm, series[i], ts[i], k, ns, &pr[k]);
        cnt[pr[k].slot + 1]++;
    }
    for (size_t k = 1; k <= nb; k++)
        cnt[k] += cnt[k - 1];
    for (size_t k = 0; k < ns; k++) {
        pr[k].lo = INT64_MAX;
        pr[k].hi = INT64_MIN;
    }
    for (size_t i = 0; i < n; i++) {
        size_t k = series[i] - smin;
        if (UNLIKELY(!in_lohi(pr[k].lo, pr[k].hi, ts[i])))
            bcur_set(x, &dm, series[i], ts[i], k, ns, &pr[k]);
        size_t o = cnt[pr[k].slot]++;
        os[o] = series[i];
        ot[o] = ts[i];
        if (wd == 4)
            memcpy(ov + 4 * o, (const uint8_t *)v + 4 * i, 4);
        else
            memcpy(ov + 8 * o, (const uint8_t *)v + 8 * i, 8);
    }
    return write_sorted(x, type, os, 0, ot, ov, n, wal_seq, collect);
}

/* The sorted records' values into ov: in the record, or gathered by row. */
static inline void gather(const rec *r, size_t n, const void *v, size_t wd, uint8_t *ov)
{
    if (wd == 4) {
        for (size_t i = 0; i < n; i++)
            memcpy(ov + 4 * i, &r[i].v, 4);
    } else {
        for (size_t i = 0; i < n; i++)
            memcpy(ov + 8 * i, (const uint8_t *)v + 8 * (size_t)r[i].v, 8);
    }
}

static int sort_and_write(const pctx *x, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                          const void *v, size_t n, bool ts_sorted, uint64_t wal_seq, part_list *collect, bool refuse)
{
    if (series) {
        int rc = bucket_write(x, type, series, ts, v, n, wal_seq, collect, refuse);
        if (rc != 1)
            return rc;
    }
    size_t wd = type_width(type);
    rec *a = scratch_get(SCR_A, n * sizeof *a), *b = scratch_get(SCR_B, n * sizeof *b);
    uint32_t *os = scratch_get(SCR_S, n * sizeof *os);
    int64_t *ot = scratch_get(SCR_T, n * sizeof *ot);
    uint8_t *ov = scratch_get(SCR_V, n * wd);
    uint32_t *pk = NULL;
    int rc = TSDB_ERR_NOMEM;
    if (!a || !b || !os || !ot || !ov)
        goto out;

    int64_t tmin = INT64_MAX, tmax = INT64_MIN;
    for (size_t i = 0; i < n; i++) {
        a[i].ts = ts[i];
        a[i].series = series ? series[i] : cs;
        if (wd == 4)
            memcpy(&a[i].v, (const uint8_t *)v + 4 * i, 4);
        else
            a[i].v = (uint32_t)i;
        tmin = MIN(tmin, ts[i]);
        tmax = MAX(tmax, ts[i]);
    }
    if (refuse && tmax == TS_UNREACHABLE) {
        rc = TSDB_ERR_INVALID;
        goto out;
    }
    dmap dm;
    bool dense = dmap_init(x, tmin, tmax, &dm);
    uint64_t np = dense ? dm.np : UINT64_MAX;

    /* each partition group ends up in either a or b; the result is gathered into os/ot/ov */
    rec *res;
    if (np == 1) {
        res = lsd_sort(a, b, n, ts_sorted);
        for (size_t i = 0; i < n; i++) {
            os[i] = res[i].series;
            ot[i] = res[i].ts;
        }
        gather(res, n, v, wd, ov);
    } else if (np <= (1u << 20) && (pk = scratch_get(SCR_PK, n * sizeof *pk)) != NULL) {
        size_t *cnt = scratch_get(SCR_CNT, (2 * np + 1) * sizeof *cnt);
        if (!cnt)
            goto out;
        memset(cnt, 0, (np + 1) * sizeof *cnt);
        prange r = {.lo = INT64_MAX, .hi = INT64_MIN};
        uint32_t rs = 0;
        for (size_t i = 0; i < n; i++) {
            if (!in_prange(&r, a[i].ts) || (x->ucls < 0 && a[i].series != rs))
                prange_of(x, rs = a[i].series, a[i].ts, &r);
            pk[i] = (uint32_t)dmap_idx(&dm, &r);
            cnt[pk[i] + 1]++;
        }
        for (uint64_t k = 1; k <= np; k++)
            cnt[k] += cnt[k - 1];
        size_t *pos = cnt + np + 1;
        memcpy(pos, cnt, np * sizeof *pos);
        for (size_t i = 0; i < n; i++)
            b[pos[pk[i]]++] = a[i];
        for (uint64_t k = 0; k < np; k++) {
            size_t lo = cnt[k], len = cnt[k + 1] - lo;
            if (!len)
                continue;
            res = lsd_sort(b + lo, a + lo, len, ts_sorted);
            for (size_t i = 0; i < len; i++) {
                os[lo + i] = res[i].series;
                ot[lo + i] = res[i].ts;
            }
            gather(res, len, v, wd, ov + lo * wd);
        }
    } else {
        res = merge_sort_recs(x, a, b, n);
        for (size_t i = 0; i < n; i++) {
            os[i] = res[i].series;
            ot[i] = res[i].ts;
        }
        gather(res, n, v, wd, ov);
    }
    rc = write_sorted(x, type, os, 0, ot, ov, n, wal_seq, collect);
out:
    return rc;
}

/* `refuse`: the rows come from a caller, and one at TS_UNREACHABLE fails the whole insert. A flush writes what the
 * WAL holds, as it was acknowledged (an older build accepted such rows), so it does not refuse. The checks ride on
 * passes made anyway: the sort's minimum and maximum per chunk, and here a partition change, since only the last
 * partition can hold TS_UNREACHABLE; a batch that reaches it (292 million years from now) is scanned once more. */
static int insert_rows_into(const pctx *x, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                            const void *v, size_t n, uint64_t wal_seq, part_list *collect, bool refuse)
{
    size_t wd = type_width(type);
    bool sorted = true;
    prange r;
    prange_of(x, series ? series[0] : cs, ts[0], &r);
    bool top = r.hi == INT64_MAX; /* only a range reaching the end of time can hold TS_UNREACHABLE */
    for (size_t i = 1; i < n && sorted; i++) {
        bool snew = series && series[i] != series[i - 1];
        if (!in_prange(&r, ts[i]) || (snew && x->ucls < 0)) {
            int64_t prev = r.p;
            prange_of(x, series ? series[i] : cs, ts[i], &r);
            top |= r.hi == INT64_MAX;
            if (r.p < prev || (r.p == prev && (snew ? series[i] < series[i - 1] : ts[i] < ts[i - 1])))
                sorted = false;
        } else if (snew) {
            if (series[i] < series[i - 1])
                sorted = false;
        } else if (ts[i] < ts[i - 1]) {
            sorted = false;
        }
    }
    if (sorted) {
        for (size_t i = 0; refuse && top && i < n; i++)
            if (ts[i] == TS_UNREACHABLE)
                return TSDB_ERR_INVALID;
        return write_sorted(x, type, series, cs, ts, v, n, wal_seq, collect);
    }
    /* chunks are written in order, so a later chunk's part is newer: last write still wins */
    for (size_t off = 0; off < n; off += SORT_CHUNK_ROWS) {
        size_t m = MIN(n - off, SORT_CHUNK_ROWS);
        bool ts_sorted = true; /* lets the radix sort skip the timestamp digits */
        for (size_t i = off + 1; i < off + m && ts_sorted; i++)
            ts_sorted = ts[i] >= ts[i - 1];
        int rc = sort_and_write(x, type, series ? series + off : NULL, cs, ts + off, (const uint8_t *)v + off * wd,
                                m, ts_sorted, wal_seq, collect, refuse);
        if (rc)
            return rc;
    }
    return 0;
}

/* Commits and publishes pending parts as one step (see publish_lock). */
static int parts_publish_ex(eng *db, part **ps, size_t n, struct jr_staged *staged, bool do_manifest)
{
    if (n == 0)
        return 0;
    struct jr_commit_arg ja = {.ps = ps, .n = n, .op = MK_OP_INSERT, .staged = staged};
    int rc = jr_intent(db, JR_COMMIT, &ja);
    if (rc != 0)
        return rc;
    pthread_mutex_lock(&db->publish_lock);
    db_pub_begin(db, ps, n);
    /* a request parked on a stuck volume (cur_abandon): no block number is taken for it; the caller discards */
    rc = eng_abandoned();
    if (rc == 0)
        rc = jr_precommit(db, n); /* a leader: RSTATE says `doing` before a block is taken (replica.c) */
    if (rc == 0)
        rc = parts_commit(db, ps, n);
    if (rc == 0) {
        jr_commit(db, JR_COMMIT, ps);
        db_add_parts(db, ps, n); /* published (clears pub_active): whatever happens to MANIFEST, do not discard */
    } else {
        db_pub_end(db);
        /* a leader: the COMMIT marker is committed, so the replicas list these files; a leader without them would
         * answer otherwise, and a later COMMIT's `done` would pass this one for good (an ex-leader reopened as a
         * replica skips it). Fail-stop, and the outcome is unknown to the client: the write will be there after a
         * failover. */
        rc = leader_marked(db, rc, "a publish after its committed COMMIT marker");
    }
    pthread_mutex_unlock(&db->publish_lock);
    if (rc == 0 && do_manifest)
        manifest_publish(db); /* published: whatever happens to MANIFEST (it fails the engine), do not discard */
    return rc;
}

int parts_publish(eng *db, part **ps, size_t n)
{
    return parts_publish_ex(db, ps, n, NULL, true);
}

/* Phase 2 group commit for parallel replicated leader bulk inserts: batches multiple threads that already finished
 * Phase 1 (sort + encode + write/fdatasync tmp_*.part + ship + stage hardlink) into a single MK_COMMIT marker,
 * single WAL sync, single quorum RTT, single parts_commit and single manifest_publish under jr_serial. */
enum { P2_MAX_JOBS = 32, P2_MAX_PARTS = 64 };

struct jr_p2_job {
    struct jr_p2_job *next;
    lw_fence fence;
    part **ps;
    size_t n;
    struct jr_staged *staged;
    uint64_t snap_gen;
    uint64_t snap_lgen;
    bool do_quant;
    bool has_idemp;
    uint8_t session[16];
    uint64_t seq;
    int rc;
    bool done;
    bool retry;
    bool become_leader;
    uint64_t owed; /* what this job's answer waits for (leader_owe), when another thread committed it */
    pthread_cond_t cv;
};

struct jr_p2_group {
    pthread_mutex_t mu;
    bool busy;
    struct jr_p2_job *head, *tail;
};

struct jr_p2_group *jr_p2_group_new(void)
{
    struct jr_p2_group *g = calloc(1, sizeof *g);
    if (g)
        pthread_mutex_init(&g->mu, NULL);
    return g;
}

void jr_p2_group_free(struct jr_p2_group *g)
{
    if (!g)
        return;
    pthread_mutex_destroy(&g->mu);
    free(g);
}

size_t jr_p2_test_queued(struct jr_p2_group *g)
{
    size_t n = 0;
    pthread_mutex_lock(&g->mu);
    for (const struct jr_p2_job *j = g->head; j; j = j->next)
        n++;
    pthread_mutex_unlock(&g->mu);
    return n;
}

/* Executes one Phase 2 group commit for `first` plus any queued waiters in `g` (up to P2_MAX_JOBS / P2_MAX_PARTS).
 * Passes leadership baton to the next queued waiter if more arrived while committing. */
static void p2_run_batch(eng *db, struct jr_p2_group *g, struct jr_p2_job *first)
{
    jr_serial_lock(db);

    struct jr_p2_job *jobs[P2_MAX_JOBS];
    size_t nj = 0, tot_parts = 0;
    jobs[nj++] = first;
    tot_parts += first->n;

    pthread_mutex_lock(&g->mu);
    while (g->head && nj < P2_MAX_JOBS && tot_parts + g->head->n <= P2_MAX_PARTS) {
        struct jr_p2_job *j = g->head;
        g->head = j->next;
        if (!g->head)
            g->tail = NULL;
        j->next = NULL;
        jobs[nj++] = j;
        tot_parts += j->n;
    }
    pthread_mutex_unlock(&g->mu);

    lw_fence *fences[P2_MAX_JOBS];
    for (size_t i = 0; i < nj; i++)
        fences[i] = &jobs[i]->fence;

    int rc = lw_enter_batch(db, fences, nj) ? leader_unappended(mt_flush(db)) : 0;

    bool held = cls_freeze(db);
    uint64_t cur_gen = cls_gen_now(db);
    uint64_t cur_lgen = lossy_gen_now(db);

    /* Separate jobs whose class or lossy generation stayed valid from any rare switch retries (W7). */
    struct jr_p2_job *good[P2_MAX_JOBS];
    size_t ng = 0, good_parts = 0, good_files_len = 0, good_keys = 0, good_sess = 0;
    for (size_t i = 0; i < nj; i++) {
        if (rc == 0 && ((db->cls_on && jobs[i]->snap_gen != cur_gen) ||
                        (jobs[i]->do_quant && jobs[i]->snap_lgen != cur_lgen))) {
            jobs[i]->retry = true;
            continue;
        }
        good[ng++] = jobs[i];
        good_parts += jobs[i]->n;
        if (jobs[i]->has_idemp)
            good_sess++;
        if (jobs[i]->staged) {
            good_files_len += jobs[i]->staged->files_len;
            good_keys += jobs[i]->staged->n;
        }
    }

    part *all_ps_stack[P2_MAX_PARTS];
    part **all_ps = good_parts <= P2_MAX_PARTS ? all_ps_stack : malloc(good_parts * sizeof *all_ps);
    struct jr_staged combined = {0};
    bool published = false;

    if (rc == 0 && ng > 0 && good_parts > 0) {
        if (!all_ps) {
            rc = TSDB_ERR_NOMEM;
        } else if (ng == 1) {
            /* Single-job fast path: zero file/key copy; attach job's own idemp (baton may run on another thread). */
            memcpy(all_ps, good[0]->ps, good_parts * sizeof *all_ps);
            struct jr_staged *st0 = good[0]->staged && good[0]->staged->files ? good[0]->staged : NULL;
            if (st0 && good[0]->has_idemp) {
                uint8_t *sb = malloc(24);
                if (!sb) {
                    rc = TSDB_ERR_NOMEM;
                } else {
                    memcpy(sb, good[0]->session, 16);
                    memcpy(sb + 16, &good[0]->seq, 8);
                    st0->sessions = sb;
                    st0->nsessions = 1;
                }
            }
            if (rc == 0) {
                const tsdb_write_idemp *saved_idemp = cur_write_idemp;
                cur_write_idemp = NULL; /* idemp is carried explicitly in st0->sessions */
                rc = parts_publish_ex(db, all_ps, good_parts, st0, false);
                cur_write_idemp = saved_idemp;
                published = (rc == 0);
            }
        } else {
            uint8_t *files = malloc(good_files_len ? good_files_len : 1);
            uint64_t *keys = calloc(good_parts, sizeof *keys);
            uint8_t *sessions = good_sess ? malloc(good_sess * 24) : NULL;
            if (!files || !keys || (good_sess && !sessions)) {
                free(files);
                free(keys);
                free(sessions);
                rc = TSDB_ERR_NOMEM;
            } else {
                size_t po = 0, fo = 0, ko = 0, so = 0;
                for (size_t i = 0; i < ng; i++) {
                    memcpy(all_ps + po, good[i]->ps, good[i]->n * sizeof *all_ps);
                    po += good[i]->n;
                    struct jr_staged *st = good[i]->staged;
                    if (st && st->files && st->files_len) {
                        memcpy(files + fo, st->files, st->files_len);
                        fo += st->files_len;
                    }
                    if (st && st->keys && st->n) {
                        memcpy(keys + ko, st->keys, st->n * sizeof *keys);
                        ko += st->n;
                    }
                    if (good[i]->has_idemp) {
                        memcpy(sessions + so * 24, good[i]->session, 16);
                        memcpy(sessions + so * 24 + 16, &good[i]->seq, 8);
                        so++;
                    }
                }
                /* Transfer ownership from per-job staged structs to `combined` before committing. */
                for (size_t i = 0; i < ng; i++) {
                    struct jr_staged *st = good[i]->staged;
                    if (st) {
                        free(st->files);
                        free(st->keys);
                        free(st->sessions);
                        memset(st, 0, sizeof *st);
                    }
                }
                combined.files = files;
                combined.files_len = fo;
                combined.keys = keys;
                combined.n = ko;
                combined.sessions = sessions;
                combined.nsessions = (uint16_t)so;
                const tsdb_write_idemp *saved_idemp = cur_write_idemp;
                cur_write_idemp = NULL; /* sessions are carried explicitly in combined.sessions */
                rc = parts_publish_ex(db, all_ps, good_parts, &combined, false);
                cur_write_idemp = saved_idemp;
                published = (rc == 0);
            }
        }
    }

    lw_leave_batch(db, fences, nj);
    jr_serial_unlock(db);
    cls_thaw(db, held);

    jr_stage_abort(db, &combined); /* no-op if leader_commit consumed it */
    if (all_ps != all_ps_stack)
        free(all_ps);
    if (published)
        manifest_publish(db); /* once for the entire committed batch, outside jr_serial */

    /* The marker was this thread's, the answers are the jobs' own: each waits for it on its own thread (leader_answer) */
    const uint64_t owed = leader_owed_take(db);

    /* Wake all waiters and hand off leadership baton if more jobs arrived while we ran. */
    pthread_mutex_lock(&g->mu);
    for (size_t i = 0; i < nj; i++) {
        jobs[i]->owed = eng_test_mutant == MUT_LEADER_BATCH_ANSWER && jobs[i] != first ? 0 : owed;
        if (!jobs[i]->retry)
            jobs[i]->rc = rc;
        jobs[i]->done = true;
        if (jobs[i] != first)
            pthread_cond_signal(&jobs[i]->cv);
    }
    if (g->head) {
        struct jr_p2_job *next_ld = g->head;
        g->head = next_ld->next;
        if (!g->head)
            g->tail = NULL;
        next_ld->next = NULL;
        next_ld->become_leader = true;
        pthread_cond_signal(&next_ld->cv);
    } else {
        g->busy = false;
    }
    pthread_mutex_unlock(&g->mu);
}

int insert_rows_leader_parallel_ex(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                                   const void *v, size_t n, int ucls, uint64_t gen, bool do_quant)
{
    if (n == 0)
        return 0;
    part_list mine = {0};
    struct jr_staged staged = {0};

    /* Phase 1 (parallel, outside jr_serial / lw_fence): sort, SIMD-encode, write/fdatasync tmp_*.part, hash,
     * ship to ISR peers on PL_KIND_BULK, hardlink stage_<key> and sync the volume directory. Release cls_rw
     * before shipping and before lw_enter so lock order (jr_serial > flush_lock > cls_rw) is strictly preserved. */
    bool held = cls_freeze(db);
    uint64_t snap_gen = cls_gen_now(db);
    uint64_t snap_lgen = lossy_gen_now(db);
    pctx x = {db, db->cls_on ? ucls : 0, do_quant && held};
    if (db->cls_on && gen != snap_gen)
        x.ucls = -1;
    int rc = insert_rows_into(&x, type, series, cs, ts, v, n, 0, &mine, true);
    cls_thaw(db, held);
    if (rc == 0 && mine.n > 0)
        rc = jr_stage_prepare(db, mine.p, mine.n, &staged);
    if (rc != 0) {
        jr_stage_abort(db, &staged);
        parts_discard(db, mine.p, mine.n);
        free(mine.p);
        return rc;
    }

    int64_t *partitions = malloc((mine.n ? mine.n : 1) * sizeof *partitions);
    if (!partitions) {
        jr_stage_abort(db, &staged);
        parts_discard(db, mine.p, mine.n);
        free(mine.p);
        return TSDB_ERR_NOMEM;
    }
    for (size_t i = 0; i < mine.n; i++)
        partitions[i] = mine.p[i]->partition;

    struct jr_p2_group *g = db->p2_grp;
    bool retry = false;
    if (g && mine.n > 0 && mine.n <= P2_MAX_PARTS) {
        struct jr_p2_job job;
        memset(&job, 0, sizeof job);
        if ((rc = lw_fence_rows(&job.fence, series, cs, ts, n)) != 0) {
            jr_stage_abort(db, &staged);
            parts_discard(db, mine.p, mine.n);
            free(partitions);
            free(mine.p);
            return rc;
        }
        job.ps = mine.p;
        job.n = mine.n;
        job.staged = &staged;
        job.snap_gen = snap_gen;
        job.snap_lgen = snap_lgen;
        job.do_quant = x.do_quant;
        if (cur_write_idemp && cur_write_idemp->seq) {
            job.has_idemp = true;
            memcpy(job.session, cur_write_idemp->session, 16);
            job.seq = cur_write_idemp->seq;
        }
        pthread_cond_init(&job.cv, NULL);

        bool lead = false;
        pthread_mutex_lock(&g->mu);
        if (!g->busy) {
            g->busy = true;
            lead = true;
        } else {
            if (g->tail)
                g->tail->next = &job;
            else
                g->head = &job;
            g->tail = &job;
            while (!job.done && !job.become_leader)
                pthread_cond_wait(&job.cv, &g->mu);
            lead = job.become_leader;
        }
        pthread_mutex_unlock(&g->mu);

        if (lead)
            p2_run_batch(db, g, &job);

        pthread_cond_destroy(&job.cv);
        lw_fence_free(&job.fence); /* free __thread fence table on the owning thread */
        rc = job.rc;
        retry = job.retry;
        if (rc == 0 && !retry && job.owed)
            leader_owe(db, job.owed);
    } else {
        /* Fallback when p2_grp is absent or insert spans > P2_MAX_PARTS partitions. */
        lw_fence f;
        if ((rc = lw_fence_rows(&f, series, cs, ts, n)) != 0) {
            jr_stage_abort(db, &staged);
            parts_discard(db, mine.p, mine.n);
            free(partitions);
            free(mine.p);
            return rc;
        }
        rc = lw_enter(db, &f) ? leader_unappended(mt_flush(db)) : 0;
        if (rc == 0) {
            bool held2 = cls_freeze(db);
            if ((db->cls_on && cls_gen_now(db) != snap_gen) ||
                (x.do_quant && lossy_mutant_get() != LOSSY_MUT_GEN_NO_CHECK && lossy_gen_now(db) != snap_lgen)) {
                retry = true;
            } else {
                bool pub = false;
                rc = parts_publish_ex(db, mine.p, mine.n, staged.files ? &staged : NULL, false);
                pub = (rc == 0 && mine.n > 0);
                lw_leave(db, &f);
                cls_thaw(db, held2);
                if (pub)
                    manifest_publish(db);
                goto finish;
            }
            lw_leave(db, &f);
            cls_thaw(db, held2);
        } else {
            lw_leave(db, &f);
        }
    }

    if (retry) {
        /* Rare class/lossy switch between Phase 1 and Phase 2: discard staged parts and run standard in-fence insert. */
        jr_stage_abort(db, &staged);
        parts_discard(db, mine.p, mine.n);
        free(partitions);
        free(mine.p);
        lw_fence f;
        if ((rc = lw_fence_rows(&f, series, cs, ts, n)) != 0)
            return rc;
        rc = lw_enter(db, &f) ? leader_unappended(mt_flush(db)) : 0;
        if (rc) {
            lw_leave(db, &f);
            return rc;
        }
        return insert_rows_ex(db, type, series, cs, ts, v, n, 0, NULL, true, -1, NULL, &f, do_quant);
    }

finish:
    jr_stage_abort(db, &staged); /* no-op if leader_commit took ownership */
    if (rc) {
        parts_discard(db, mine.p, mine.n);
    } else {
        for (size_t i = 0; i < mine.n; i++)
            db_wait_merges(db, partitions[i]);
    }
    free(partitions);
    free(mine.p);
    return rc;
}

int insert_rows_leader_parallel(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts,
                                const void *v, size_t n, int ucls, uint64_t gen)
{
    return insert_rows_leader_parallel_ex(db, type, series, cs, ts, v, n, ucls, gen, false);
}

/* All parts of one insert are committed together (all or nothing) and
 * published together. With `collect`, they are handed back pending instead,
 * for the caller to publish with parts_commit under publish_lock, the caller
 * holding the class history frozen (cls_freeze) throughout. `gen`: the class
 * generation read before the caller read the class bytes behind ucls. */
int insert_rows_ex(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v, size_t n,
                   uint64_t wal_seq, part_list *collect, bool refuse, int ucls, const uint64_t *gen, lw_fence *fence,
                   bool do_quant)
{
    if (n == 0) {
        if (fence)
            lw_leave(db, fence);
        return 0;
    }
    pctx x = {db, db->cls_on ? ucls : 0, do_quant};
    if (collect)
        return insert_rows_into(&x, type, series, cs, ts, v, n, wal_seq, collect, refuse);
    part_list mine = {0};
    /* one frozen class/lossy history from here until the parts are listed (classes.c, lossy.c); a switch since the
     * caller read the class bytes (gen) makes every class be looked up again */
    bool held = cls_freeze(db);
    x.do_quant = do_quant && held; /* W6: only quantize when cls_rw rdlock is held against finer changes */
    if (db->cls_on && (!gen || *gen != cls_gen_now(db)))
        x.ucls = -1;
    int rc = insert_rows_into(&x, type, series, cs, ts, v, n, wal_seq, &mine, refuse);
    if (rc == 0 && db->test_precommit)
        db->test_precommit(db->test_precommit_arg);
    /* their partitions, for the wait below, are read now: once published, a
     * part can be merged away and freed at any moment */
    int64_t *partitions = rc == 0 ? malloc((mine.n ? mine.n : 1) * sizeof *partitions) : NULL;
    if (rc == 0 && !partitions)
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < mine.n; i++)
        partitions[i] = mine.p[i]->partition;
    if (rc == 0) {
        feed_write_arm(wal_seq == 0); /* a direct commit, not the flush its thread may have run first (feedlog.h) */
        rc = parts_publish(db, mine.p, mine.n);
        feed_write_arm(false);
    }
    if (fence) /* published (newer small writes win from now on) or failed */
        lw_leave(db, fence);
    cls_thaw(db, held); /* before waiting for merges: the merge thread may be switching */
    if (rc) {
        parts_discard(db, mine.p, mine.n);
    } else {
        /* like parts_to_delay_insert: let merges catch up instead of piling up parts */
        for (size_t i = 0; i < mine.n; i++)
            db_wait_merges(db, partitions[i]);
    }
    free(partitions);
    free(mine.p);
    return rc;
}

int insert_rows(eng *db, int type, const uint32_t *series, uint32_t cs, const int64_t *ts, const void *v, size_t n,
                uint64_t wal_seq, part_list *collect, bool refuse, int ucls, const uint64_t *gen, lw_fence *fence)
{
    return insert_rows_ex(db, type, series, cs, ts, v, n, wal_seq, collect, refuse, ucls, gen, fence, false);
}
