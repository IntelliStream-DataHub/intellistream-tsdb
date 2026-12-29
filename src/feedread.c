/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The change feed's reader (step F3, docs/design-cdc.md "F2 to F7 as built"): tsdb_feed_open, _next, _position, _close.
 *
 * One feed_vol per volume walks the volume's log, segment by segment (wal_<seq> while the engine needs it, fwal_<seq>
 * after), with pread and a buffer of its own; it takes no lock a writer waits for. A record is delivered once
 * wal_durable has passed it: what a crash could still take back is never shown.
 *
 * Events and their numbers are a function of the record alone, never of the reader or its selection, so a position that
 * one reader stored means the same to every other:
 *  - rows: the rows of one series in one record, in their order there, cut after each 8192. The event's number is that of
 *    its last row, and the record's events come in the order of their numbers.
 *  - a COMMIT marker takes one number per event: its range first (delete, replace), then each granule of its files in
 *    order. The rows come from the commit's links (feedlog.c), every granule checked.
 *  - DROP, RETENTION: the marker's number. Other markers take their numbers and make no event.
 *
 * A position (feed_id, event, check) is resumed by finding the record that holds `event`. The history is another one
 * (FEED_RESET) when the feed_id differs, the number lies beyond the durable end, or the record found there has another
 * hash than `check`, or is missing altogether. Below the cleaner's floor it is FEED_GONE; at the floor nothing after it was removed.
 *
 * The end of a segment: a segment is complete once a later one holds a durable record, since a flush writes and syncs
 * the old segment's rest before it lets anything into the durable part of the new one. So when no record follows here,
 * the next segment with a durable record is looked up first, then this one is read once more, and only then left. A
 * segment that ends in anything but a record is CORRUPT. Between two segments numbers may be missing for good reasons (an
 * open that skipped ahead), so a hole itself proves nothing: the floor, which is raised before a segment is unlinked, is
 * compared with the position after the next segment has been opened.
 *
 * Waiting: wal_durable_set wakes the waiters of the process through one condition variable, and only when there are any.
 */
#include "internal.h"
#include "feedlog.h"
#include "feedslot.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define EV_ROWS 8192
#define RD_PIECE ((size_t)256 << 10)
#define WAIT_SLICE_MS 1000 /* a waiter looks again at least this often: a volume added, a feed turned off, a reopen */
#define SKIP_BYTES ((size_t)16 << 20) /* log read without an event before next looks at its deadline and the other volumes */

int feedread_test_mutant;
_Atomic size_t feedread_test_max_cap;
_Atomic uint64_t feedread_test_short_eof;
void (*feedread_test_hook)(void);

/* ---------------------------------------------------------------- waiting */

static pthread_mutex_t w_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t w_cv;
static pthread_once_t w_once = PTHREAD_ONCE_INIT;
static uint64_t w_gen; /* w_mu */
static atomic_int w_waiters;

static void w_init(void) { tsdb_cond_init_mono(&w_cv); }

void feed_read_wake(void)
{
    if (atomic_load(&w_waiters) == 0) /* seq_cst, after the store of wal_durable: see feed_wait_begin */
        return;
    pthread_once(&w_once, w_init);
    pthread_mutex_lock(&w_mu);
    w_gen++;
    pthread_cond_broadcast(&w_cv);
    pthread_mutex_unlock(&w_mu);
}

/* Counted as a waiter before its last look at wal_durable, so either that look or the wake's sees the other. */
static uint64_t wait_begin(void)
{
    pthread_once(&w_once, w_init);
    atomic_fetch_add(&w_waiters, 1);
    pthread_mutex_lock(&w_mu);
    uint64_t g = w_gen;
    pthread_mutex_unlock(&w_mu);
    return g;
}

static void wait_end(uint64_t gen, int64_t until_ms, bool wait)
{
    if (wait) {
        struct timespec ts = {until_ms / 1000, (until_ms % 1000) * 1000000};
        pthread_mutex_lock(&w_mu);
        while (w_gen == gen && eng_mono_ms() < until_ms)
            pthread_cond_timedwait(&w_cv, &w_mu, &ts);
        pthread_mutex_unlock(&w_mu);
    }
    atomic_fetch_sub(&w_waiters, 1);
}

/* ------------------------------------------------------------- the reader */

struct rows_ev {
    uint32_t series;
    uint32_t n, at;     /* its rows: [at, at + n) of the gathered arrays */
    uint64_t event;
};

/* where a volume without a cursor starts */
enum { START_NOW, START_OLDEST /* that is still kept */, START_FIRST /* GONE when anything was removed */ };

typedef struct feed_vol {
    uint32_t volume;
    uint8_t start;
    bool started, ended, is_cluster;
    int status;
    uint64_t feed_id;
    uint64_t pos;       /* everything up to here has been returned or was not selected */
    uint32_t check;
    bool locating;      /* the record that holds pos has not been met yet */
    bool found;         /* ...it was */
    uint32_t want_check; /* what the cursor said its hash is; 0: nothing */
    /* the segment: buf holds [off, off + have) of it; the next record begins at off + rd */
    int fd;
    uint64_t seq, off;
    uint8_t *buf;
    size_t cap, have, rd;
    bool seg_sealed;          /* F5 (read_only/follow): v->fd is a sealed fwal_ segment */
    bool have_fpos;           /* F5: last valid FEEDPOS read from disk */
    uint64_t fpos_seq, fpos_off, fpos_fno;
    uint64_t seg_last_fno;    /* F5: last valid record fno read from v->seq (continuity check before seg_advance) */
    uint64_t ro_sealed_last;  /* F5: last event of highest sealed fwal_ segment (for closed/offline RO) */
    uint64_t ro_sealed_seq;   /* F5: cached highest sealed fwal_ seq */
    int64_t ro_sealed_sz;     /* F5: cached highest sealed fwal_ size */
    bool ro_have_meta;        /* F5: cached FEED + FEEDSLOTS */
    uint64_t ro_id, ro_fl;
    uint32_t ro_fc;
    int64_t ro_meta_ms;       /* F5: monotonic ms of last FEED/FEEDSLOTS/FEEDPOS refresh */
    int64_t ro_ser_reload_ms; /* F5: rate-limit eng_series_reload on missing series */
    int64_t ro_ser_wait_ms;   /* F5: when missing series wait began (log once after 5 s) */
    bool ro_ser_logged;
    uint64_t ro_short_cap;    /* tests (feedread_test_short_eof): simulated stale NFS EOF offset until reopen */
    /* the record whose events are being returned */
    enum { IN_NONE, IN_ROWS, IN_COMMIT } in;
    bool served;        /* an event of it was returned */
    uint64_t rec_first, rec_last;
    uint32_t rec_check;
    int64_t commit_ms;
    struct rows_ev *ev;
    size_t nev, evi, capev;
    /* a commit: its marker copied, the file being read */
    uint8_t *mbuf;
    mk m;
    size_t mpos;        /* mk_file_next's */
    uint64_t k;         /* events passed */
    bool range_done;
    part *p;
    uint32_t gi;
    uint8_t *sel;       /* per local id: 0 not asked, 1 no, 2 yes */
    size_t nsel;
    int slot_end_status;      /* F4: immediate END status (e.g. FEED_GONE for INVALID/MISSING slot) */
    uint32_t slot_end_flags;  /* F4: TSDB_FEED_END_SLOT_INVALID | TSDB_FEED_END_SLOT_MISSING */
    bool slot_resyncing;      /* F4: emit TSDB_FEED_EV_SLOT_RESYNCING in ev->reserved */
} feed_vol;

struct tsdb_feed {
    tsdb *t;
    tsdb_sid *ids;
    size_t nids;
    tsdb_feed_selector *sels;
    size_t nsels;
    bool all_volumes, from_oldest, replica_ok, has_ro;
    char slot_name[TSDB_FEED_SLOT_NAME_MAX + 1]; /* F4: non-empty when opened via tsdb_feed_open_slot */
    uint64_t slot_id;
    int (*accept)(void *, tsdb_sid, const char *);
    void *actx;
    feed_vol *v;
    size_t nv, turn; /* turn < nv: the volume being served */
    int last_status;
    /* the rows of the current record: they belong to v[turn] until its record is done, so turn moves only then,
     * whatever volumes are added meanwhile */
    int64_t *ts;
    uint8_t *vals;
    uint32_t *chunk;    /* per row of a record: its event */
    size_t cap_rows;
    uint8_t *valid;     /* the current event's bitmap */
    size_t cap_valid;
    codec_ctx *cc;      /* taken from an engine per call */
};

static int cmp_sid(const void *a, const void *b)
{
    tsdb_sid x = *(const tsdb_sid *)a, y = *(const tsdb_sid *)b;
    return x < y ? -1 : x > y;
}

static int cmp_rows_ev(const void *a, const void *b)
{
    const struct rows_ev *x = a, *y = b;
    return x->event < y->event ? -1 : x->event > y->event;
}

/* Whether the feed delivers series s. The selection is matched once per series; `accept` is asked every time, because its
 * answer may change (a right that was revoked must hold for the very next record). */
static bool wanted(tsdb_feed *f, feed_vol *v, eng *db, uint32_t s)
{
    if (s >= v->nsel) {
        size_t n = MAX((size_t)eng_series_count(db), (size_t)s + 1);
        uint8_t *x = realloc(v->sel, n);
        if (x) { /* else asked every time */
            memset(x + v->nsel, 0, n - v->nsel);
            v->sel = x;
            v->nsel = n;
        }
    }
    if (s < v->nsel && (v->sel[s] == 1 || (v->sel[s] == 2 && !f->accept)))
        return v->sel[s] == 2;
    tsdb_sid id = TSDB_SID(v->volume, s);
    const char *name = eng_series_name(db, s);
    bool y = (f->nids == 0 && f->nsels == 0) || (s < v->nsel && v->sel[s] == 2);
    if (!y && f->nids)
        y = bsearch(&id, f->ids, f->nids, sizeof id, cmp_sid) != NULL;
    for (size_t i = 0; !y && name && i < f->nsels; i++)
        y = lossy_sel_matches(f->sels[i].kind, f->sels[i].pattern, strlen(f->sels[i].pattern), name, strlen(name));
    if (s < v->nsel)
        v->sel[s] = y ? 2 : 1;
    return y && (!f->accept || f->accept(f->actx, id, name ? name : "") != 0);
}

static void vol_seg_close(feed_vol *v)
{
    if (v->fd >= 0)
        close(v->fd);
    v->fd = -1;
    v->off = v->have = v->rd = 0;
}

static void vol_free(feed_vol *v)
{
    vol_seg_close(v);
    if (v->p)
        part_unref(v->p);
    free(v->buf);
    free(v->ev);
    free(v->mbuf);
    free(v->sel);
    memset(v, 0, sizeof *v);
    v->fd = -1;
}

/* ---------------------------------------------------------------- the log */

static int seg_open_ex(eng *db, uint64_t seq, bool *sealed_out)
{
    char name[64];
    for (int i = 0; i < 4; i++) { /* a flush may rename it between two tries */
        bool try_fwal = db->opt.read_only ? ((i & 1) == 0) : ((i & 1) != 0);
        if (try_fwal)
            fwal_name(name, sizeof name, seq);
        else
            wal_name(name, sizeof name, seq);
        int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd >= 0) {
            if (sealed_out)
                *sealed_out = try_fwal;
            return fd;
        }
        if (errno != ENOENT)
            return -1;
    }
    return -1;
}

static int seg_open(eng *db, uint64_t seq) { return seg_open_ex(db, seq, NULL); }

static bool seg_is_fwal(eng *db, uint64_t seq)
{
    char name[64];
    fwal_name(name, sizeof name, seq);
    return faccessat(db->dirfd, name, F_OK, AT_SYMLINK_NOFOLLOW) == 0;
}

static ssize_t pread_all(int fd, void *b, size_t n, uint64_t off)
{
    size_t have = 0;
    while (have < n) {
        ssize_t r = pread(fd, (uint8_t *)b + have, n - have, (off_t)(off + have));
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0)
            return -1;
        if (r == 0)
            break;
        have += (size_t)r;
    }
    return (ssize_t)have;
}

/* The first number of a segment: 0 with *first 0 when it holds no record yet. */
static int seg_first(eng *db, uint64_t seq, uint64_t *first)
{
    uint8_t h[WAL_HDR];
    *first = 0;
    int fd = seg_open(db, seq);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    ssize_t r = pread_all(fd, h, sizeof h, 0);
    close(fd);
    if (r < 0)
        return TSDB_ERR_IO;
    if (r == (ssize_t)sizeof h && wal_head_valid(h, seq, 0))
        memcpy(first, h + 16, 8);
    return 0;
}

static int cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return x < y ? -1 : x > y;
}

static int seg_push(uint64_t **out, size_t *n, size_t *cap, uint64_t s)
{
    if (*n == *cap) {
        size_t nc = *cap ? *cap * 2 : 64;
        uint64_t *x = realloc(*out, nc * sizeof *x);
        if (!x)
            return TSDB_ERR_NOMEM;
        *out = x;
        *cap = nc;
    }
    (*out)[(*n)++] = s;
    return 0;
}

/* The segments above `above`, ascending. Unions wsegs (first) and fidx (second) with readdir so a concurrent
 * wal_N -> fwal_N rename across ext4 htree buckets cannot hide segment N from either seg_advance or seg_locate. */
static int seg_list(eng *db, uint64_t above, uint64_t **out, size_t *n)
{
    *out = NULL;
    *n = 0;
    size_t cap = 0;
    int rc = 0;
    pthread_mutex_lock(&db->wsegs_mu);
    for (size_t i = 0; rc == 0 && i < db->nwsegs; i++)
        if (db->wsegs[i].seq > above)
            rc = seg_push(out, n, &cap, db->wsegs[i].seq);
    pthread_mutex_unlock(&db->wsegs_mu);
    if (rc == 0 && db->rp)
        rc = replica_list_segs(db, above, out, n, &cap);
    pthread_mutex_lock(&db->feed_lock);
    for (size_t i = 0; rc == 0 && i < db->nfidx; i++)
        if (db->fidx[i].seq > above)
            rc = seg_push(out, n, &cap, db->fidx[i].seq);
    pthread_mutex_unlock(&db->feed_lock);
    if (rc) {
        free(*out);
        *out = NULL;
        *n = 0;
        return rc;
    }
    DIR *d = dir_open_own(db->dirfd);
    if (!d) {
        free(*out);
        *out = NULL;
        *n = 0;
        return TSDB_ERR_IO;
    }
    struct dirent *e;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        bool fw = fwal_file_name(e->d_name);
        if (!fw && !wal_file_name(e->d_name))
            continue;
        uint64_t s = strtoull(e->d_name + (fw ? 5 : 4), NULL, 16);
        if (s <= above)
            continue;
        rc = seg_push(out, n, &cap, s);
    }
    if (rc == 0 && errno)
        rc = TSDB_ERR_IO;
    closedir(d);
    if (rc) {
        free(*out);
        *out = NULL;
        *n = 0;
        return rc;
    }
    if (*n)
        qsort(*out, *n, sizeof **out, cmp_u64);
    size_t w = 0; /* a rename while the directory was read can show a segment under both names */
    for (size_t i = 0; i < *n; i++)
        if (w == 0 || (*out)[w - 1] != (*out)[i])
            (*out)[w++] = (*out)[i];
    *n = w;
    return rc;
}

/* The next record: its length with *r (pointing into v->buf), 0 when no valid one is there (yet), or an error.
 * byte_limit bounds how far into the file may be read (UINT64_MAX for sealed segments or writers; FEEDPOS off for followers). */
static int64_t rec_next(feed_vol *v, wal_rec *r, uint64_t byte_limit)
{
    for (bool fresh = false;;) {
        const uint8_t *p = v->buf + v->rd;
        size_t avail = v->have - v->rd, need = WAL_HDR;
        uint64_t at = v->off + v->rd;
        if (v->ro_short_cap && byte_limit > v->ro_short_cap)
            byte_limit = v->ro_short_cap;
        if (at >= byte_limit)
            return 0;
        if (avail > byte_limit - at)
            avail = (size_t)(byte_limit - at);
        if (avail >= WAL_HDR) {
            uint32_t kind = load32(p) >> 28;
            bool ok = (kind == WAL_KIND_ROWS || kind == WAL_KIND_MARKER || kind == WAL_KIND_COL) &&
                      wal_head_valid(p, v->seq, at);
            need = ok ? wal_rec_size(p) : 0;
            if (need && need > byte_limit - at)
                return 0;
            if (need && need <= avail) {
                size_t len = wal_record(p, avail, v->seq, at, r);
                if (len)
                    return (int64_t)len;
                need = 0;
            }
        }
        if (need == 0) { /* not a record: read before it was written whole? */
            if (fresh)
                return 0;
            need = WAL_HDR;
            v->have = v->rd;
            avail = 0;
        }
        if (need > byte_limit - at)
            return 0;
        /* room for the record at the front, and as much more as fits */
        if (avail)
            memmove(v->buf, v->buf + v->rd, avail);
        v->off = at;
        v->rd = 0;
        v->have = avail;
        size_t cap = MAX(need, RD_PIECE);
        if (cap > v->cap) {
            if (need > RD_PIECE) {
                struct stat st;
                if (fstat(v->fd, &st) != 0)
                    return errno == ESTALE ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
                if (st.st_size < 0 || (uint64_t)st.st_size < at || (uint64_t)st.st_size - at < need)
                    return 0;
            }
            uint8_t *b = realloc(v->buf, cap);
            if (!b)
                return TSDB_ERR_NOMEM;
            v->buf = b;
            v->cap = cap;
            size_t prev = atomic_load_explicit(&feedread_test_max_cap, memory_order_relaxed);
            while (cap > prev && !atomic_compare_exchange_weak_explicit(&feedread_test_max_cap, &prev, cap,
                                                                        memory_order_relaxed, memory_order_relaxed))
                ;
        }
        size_t to_read = v->cap - avail;
        if (byte_limit != UINT64_MAX && to_read > byte_limit - (v->off + avail))
            to_read = (size_t)(byte_limit - (v->off + avail));
        if (to_read == 0)
            return 0;
        ssize_t got = pread_all(v->fd, v->buf + avail, to_read, v->off + avail);
        if (got < 0)
            return errno == ESTALE ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
        if (got == 0) /* the file ends here */
            return 0;
        fresh = fresh || avail == 0;
        v->have += (size_t)got;
    }
}

/* F5: last event number of the highest sealed fwal_ segment (for read-only handles without a fresher FEEDPOS).
 * Cached by (seq, size) so repeated polls avoid re-scanning sealed segments over NFS. */
static uint64_t ro_sealed_end(eng *db, feed_vol *v)
{
    uint64_t *s = NULL;
    size_t n = 0;
    if (seg_list(db, 0, &s, &n) != 0 || n == 0) {
        free(s);
        return v->ro_sealed_last;
    }
    uint64_t best = 0;
    for (size_t i = n; i > 0 && best == 0; i--) {
        if (!seg_is_fwal(db, s[i - 1]))
            continue;
        char name[64];
        fwal_name(name, sizeof name, s[i - 1]);
        struct stat st;
        if (fstatat(db->dirfd, name, &st, 0) != 0)
            continue;
        if (s[i - 1] == v->ro_sealed_seq && (int64_t)st.st_size == v->ro_sealed_sz && v->ro_sealed_last > 0) {
            best = v->ro_sealed_last;
            break;
        }
        int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd < 0)
            continue;
        if (fstat(fd, &st) == 0 && st.st_size >= (off_t)WAL_HDR) {
            uint64_t fsz = (uint64_t)st.st_size, off = 0, last_off = 0;
            bool any = false;
            uint8_t h[WAL_HDR];
            while (fsz - off >= WAL_HDR) {
                if (pread_all(fd, h, WAL_HDR, off) != WAL_HDR)
                    break;
                uint32_t kind = load32(h) >> 28;
                if ((kind != WAL_KIND_ROWS && kind != WAL_KIND_MARKER && kind != WAL_KIND_COL) ||
                    !wal_head_valid(h, s[i - 1], off))
                    break;
                size_t len = wal_rec_size(h);
                if (!len || len > fsz - off)
                    break;
                last_off = off;
                any = true;
                off += len;
            }
            if (any) {
                size_t len = (size_t)(off - last_off);
                uint8_t *rec = malloc(len);
                wal_rec wr;
                if (rec && pread_all(fd, rec, len, last_off) == (ssize_t)len &&
                    wal_record(rec, len, s[i - 1], last_off, &wr) == len) {
                    best = wr.fno + wr.span - 1;
                    v->ro_sealed_seq = s[i - 1];
                    v->ro_sealed_sz = (int64_t)st.st_size;
                    v->ro_sealed_last = best;
                }
                free(rec);
            }
        }
        close(fd);
    }
    free(s);
    return best > v->ro_sealed_last ? best : v->ro_sealed_last;
}

/* F5: close and reopen v->seq by name so NFS close-to-open revalidates cached attributes and pages.
 * Returns 0 on success, TSDB_ERR_NOTFOUND if the segment was unlinked (ENOENT/ESTALE; caller checks floor), or IO. */
static int ro_reopen_seg(eng *db, feed_vol *v)
{
    if (v->fd < 0)
        return 0;
    uint64_t at = v->off + v->rd;
    bool sealed = false;
    int fd = seg_open_ex(db, v->seq, &sealed);
    if (fd < 0)
        return (errno == ENOENT || errno == ESTALE) ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    close(v->fd);
    v->fd = fd;
    v->seg_sealed = sealed;
    v->off = at;
    v->rd = 0;
    v->have = 0;
    v->ro_short_cap = 0; /* reopened fd sees full segment */
    return 0;
}

static void ro_arm_short_eof(const eng *db, feed_vol *v)
{
    v->ro_short_cap = 0;
    if (db->opt.read_only && v->seq == atomic_load_explicit(&feedread_test_short_eof, memory_order_relaxed)) {
        uint8_t h[WAL_HDR];
        if (pread_all(v->fd, h, WAL_HDR, 0) == WAL_HDR && wal_head_valid(h, v->seq, 0))
            v->ro_short_cap = wal_rec_size(h);
    }
}

/* F5: rate-limited SERIES reload for read-only followers, logging once if a series stays missing > 5 s. */
static bool ro_ensure_series(eng *db, feed_vol *v, uint32_t s)
{
    if (s < eng_series_count(db)) {
        v->ro_ser_wait_ms = 0;
        v->ro_ser_logged = false;
        return true;
    }
    int64_t now = eng_mono_ms();
    if (v->ro_ser_wait_ms == 0 || now - v->ro_ser_reload_ms >= 25) {
        (void)eng_series_reload(db);
        v->ro_ser_reload_ms = now;
    }
    if (s < eng_series_count(db)) {
        v->ro_ser_wait_ms = 0;
        v->ro_ser_logged = false;
        return true;
    }
    if (v->ro_ser_wait_ms == 0) {
        v->ro_ser_wait_ms = now;
    } else if (!v->ro_ser_logged && now - v->ro_ser_wait_ms >= 5000) {
        fprintf(stderr, "tsdb: %s: follower feed waiting for series %" PRIu32 " (SERIES has %" PRIu32
                        "); SERIES may be lagging or damaged\n",
                db->dir, s, eng_series_count(db));
        v->ro_ser_logged = true;
    }
    return false;
}

/* F5: read FEED, FEEDSLOTS, and FEEDPOS on a read-only/follower handle, cached across bursts to avoid NFS opens per event. */
static int ro_meta_refresh(eng *db, feed_vol *v, bool force, uint64_t *id, uint64_t *fl, uint32_t *fc)
{
    int64_t now = eng_mono_ms();
    int slice = atomic_load_explicit(&feed_pos_write_ms, memory_order_relaxed);
    int ttl = slice > 0 ? slice / 2 : 25;
    if (ttl < 5)
        ttl = 5;
    if (ttl > 50)
        ttl = 50;
    if (!force && v->ro_have_meta && now - v->ro_meta_ms < ttl) {
        *id = v->ro_id;
        *fl = v->ro_fl;
        *fc = v->ro_fc;
        return 0;
    }
    feed_cfg cfg;
    int rc = feed_cfg_read(db->dirfd, &cfg);
    if (rc)
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_INVALID : rc;
    fslots fs;
    rc = fslots_read(db->dirfd, &fs);
    if (rc)
        return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT : rc;
    feed_pos_rec fp;
    if (feed_pos_read(db->dirfd, &fp) == 0) {
        if (!v->have_fpos || fp.fno > v->fpos_fno ||
            (fp.fno == v->fpos_fno && (fp.seq > v->fpos_seq || (fp.seq == v->fpos_seq && fp.off > v->fpos_off)))) {
            v->have_fpos = true;
            v->fpos_seq = fp.seq;
            v->fpos_off = fp.off;
            v->fpos_fno = fp.fno;
        }
    }
    v->ro_id = cfg.feed_id;
    v->ro_fl = fs.floor_event;
    v->ro_fc = fs.floor_check;
    v->ro_have_meta = true;
    v->ro_meta_ms = now;
    *id = cfg.feed_id;
    *fl = fs.floor_event;
    *fc = fs.floor_check;
    return 0;
}

static uint64_t ro_durable_fno(eng *db, feed_vol *v, bool rescan_sealed)
{
    uint64_t d = v->have_fpos ? v->fpos_fno : 0;
    if (v->ro_sealed_last > d)
        d = v->ro_sealed_last;
    if (rescan_sealed || d == 0) {
        uint64_t s = ro_sealed_end(db, v);
        if (s > d)
            d = s;
    }
    return d;
}

/* F5: when a segment disappeared (ENOENT/ESTALE) on a read-only handle, check FEED and FEEDSLOTS first:
 * only return FEED_GONE if v->pos < floor (never false FEED_GONE when a fully-read segment is retired). */
static int ro_check_gone(eng *db, feed_vol *v)
{
    uint64_t id = 0, fl = 0;
    uint32_t fc = 0;
    int mrc = ro_meta_refresh(db, v, true, &id, &fl, &fc);
    if (mrc != 0)
        return mrc;
    if (v->feed_id != id && feedread_test_mutant != FR_MUT_NO_ID)
        return TSDB_ERR_FEED_RESET;
    if (v->pos < fl && feedread_test_mutant != FR_MUT_NO_FLOOR)
        return TSDB_ERR_FEED_GONE;
    return 0;
}

/* Pure in-memory byte bound on active wal_ segments (no syscalls per record). */
static uint64_t ro_byte_limit(eng *db, feed_vol *v)
{
    if (!db->opt.read_only)
        return UINT64_MAX;
    if (!v->seg_sealed && v->fd >= 0 && v->have_fpos && v->fpos_seq > v->seq)
        v->seg_sealed = true;
    if (v->seg_sealed)
        return UINT64_MAX;
    if (!v->have_fpos || v->seq > v->fpos_seq)
        return 0;
    if (v->seq == v->fpos_seq)
        return v->fpos_off;
    return UINT64_MAX;
}

static void floor_get(eng *db, uint64_t *id, uint64_t *event, uint32_t *check)
{
    pthread_mutex_lock(&db->feed_lock);
    *id = db->feed.feed_id;
    *event = db->feed_floor_event;
    *check = db->feed_floor_check;
    pthread_mutex_unlock(&db->feed_lock);
}

/* The segment to begin with: the last whose first number is at or below pos, else the first with a record. 1: found (or
 * it has just been removed: look again), 0: no segment holds a record. */
static int seg_locate(eng *db, feed_vol *v)
{
    uint64_t *s, best = 0;
    size_t n;
    int rc = seg_list(db, 0, &s, &n);
    size_t lo = 0, hi = n; /* the answer is at or after the last probe that was at or below pos */
    while (rc == 0 && lo < hi) {
        size_t mid = lo + (hi - lo) / 2, m = mid;
        uint64_t first = 0;
        while (m < hi && first == 0) { /* empty segments, and those the cleaner has just removed, say nothing */
            rc = seg_first(db, s[m], &first);
            if (rc == TSDB_ERR_NOTFOUND)
                rc = 0;
            if (rc)
                break;
            if (first == 0)
                m++;
        }
        if (rc)
            break;
        if (first && first <= v->pos) {
            best = s[m];
            lo = m + 1;
        } else {
            hi = mid;
        }
    }
    for (size_t i = 0; rc == 0 && best == 0 && i < n; i++) {
        uint64_t first = 0;
        rc = seg_first(db, s[i], &first);
        if (rc == TSDB_ERR_NOTFOUND)
            rc = 0;
        if (first)
            best = s[i];
    }
    free(s);
    if (rc)
        return rc;
    if (!best)
        return 0;
    vol_seg_close(v);
    v->fd = seg_open_ex(db, best, &v->seg_sealed);
    if (v->fd < 0) {
        if (errno == ENOENT || errno == ESTALE) {
            if (db->opt.read_only) {
                int grc = ro_check_gone(db, v);
                if (grc < 0)
                    return grc;
            }
            return 1;
        }
        return TSDB_ERR_IO;
    }
    v->seq = best;
    v->seg_last_fno = 0;
    ro_arm_short_eof(db, v);
    return 1;
}

/* No record follows in this segment. 1: go on (the next segment, or this one had one more record after all), 0: this is
 * the end of what is durable. */
static int seg_advance(eng *db, feed_vol *v)
{
    uint64_t durable;
    uint64_t *s, next = 0, next_first = 0;
    size_t n;
    if (feedread_test_hook)
        feedread_test_hook();
    durable = db->opt.read_only ? ro_durable_fno(db, v, false) : eng_feed_deliverable_fno(db);
    int rc = seg_list(db, v->seq, &s, &n);
    for (size_t i = 0; rc == 0 && next == 0 && i < n; i++) {
        uint64_t first = 0;
        rc = seg_first(db, s[i], &first);
        if (rc == TSDB_ERR_NOTFOUND)
            rc = 0;
        bool ok = first && (db->opt.read_only ? (seg_is_fwal(db, s[i]) ||
                                                 (v->have_fpos && s[i] <= v->fpos_seq && first <= v->fpos_fno))
                                              : first <= durable);
        if (ok) {
            next = s[i];
            next_first = first;
        }
    }
    free(s);
    if (rc || !next)
        return rc;
    wal_rec r;
    bool cur_gone = false;
    int64_t len = rec_next(v, &r, UINT64_MAX); /* complete now */
    if (len == TSDB_ERR_NOTFOUND && db->opt.read_only) {
        cur_gone = true;
    } else if (len < 0) {
        return (int)len;
    } else if (len > 0 && feedread_test_mutant != FR_MUT_NO_REREAD) {
        return 1;
    }
    if (db->opt.read_only && !cur_gone) {
        /* Close-to-open reopen revalidates NFS attribute & page caches before declaring segment end or CORRUPT. */
        int rrc = ro_reopen_seg(db, v);
        if (rrc == TSDB_ERR_NOTFOUND) {
            cur_gone = true;
        } else if (rrc != 0) {
            return rrc;
        } else {
            len = rec_next(v, &r, UINT64_MAX);
            if (len == TSDB_ERR_NOTFOUND)
                cur_gone = true;
            else if (len < 0)
                return (int)len;
            else if (len > 0)
                return 1;
        }
    }
    if (cur_gone) {
        int grc = ro_check_gone(db, v);
        if (grc < 0)
            return grc;
    } else {
        struct stat st;
        if (fstat(v->fd, &st) != 0) {
            if (errno == ESTALE && db->opt.read_only) {
                int grc = ro_check_gone(db, v);
                if (grc < 0)
                    return grc;
            } else {
                return TSDB_ERR_IO;
            }
        } else if ((uint64_t)st.st_size != v->off + v->rd) {
            if (db->opt.read_only && !v->seg_sealed)
                return 0; /* active segment rename/tail not yet settled on NFS: wait */
            fprintf(stderr, "tsdb: %s: the change feed finds no valid record at offset %" PRIu64 " of segment %016" PRIx64
                            " (%" PRIu64 " bytes): the log is damaged\n", db->dir, v->off + v->rd, v->seq,
                    (uint64_t)st.st_size);
            return TSDB_ERR_CORRUPT;
        }
    }
    if (db->opt.read_only && v->seg_last_fno > 0 && next_first != v->seg_last_fno + 1) {
        /* Never skip an unseen segment tail on NFS: check if feed_id reset or cleaner removed segments, else wait. */
        int grc = ro_check_gone(db, v);
        if (grc < 0)
            return grc;
        return 0;
    }
    bool next_sealed = false;
    int fd = seg_open_ex(db, next, &next_sealed);
    if (fd < 0) {
        if (errno == ENOENT || errno == ESTALE) {
            if (db->opt.read_only) {
                int grc = ro_check_gone(db, v);
                if (grc < 0)
                    return grc;
            }
            return 1;
        }
        return TSDB_ERR_IO;
    }
    vol_seg_close(v);
    v->fd = fd;
    v->seq = next;
    v->seg_sealed = next_sealed;
    v->seg_last_fno = 0;
    ro_arm_short_eof(db, v);
    return 1;
}

/* ------------------------------------------------------- a record's events */

static int rows_room(tsdb_feed *f, size_t n)
{
    if (n <= f->cap_rows)
        return 0;
    free(f->ts);
    free(f->vals);
    free(f->chunk);
    n = MAX(n, (size_t)EV_ROWS);
    f->ts = malloc(n * 8);
    f->vals = malloc(n * 8);
    f->chunk = malloc(n * 4);
    f->cap_rows = f->ts && f->vals && f->chunk ? n : 0;
    return f->cap_rows ? 0 : TSDB_ERR_NOMEM;
}

/* The events of a rows record: rows gathered per series and piece. All of the record's rows stand in f's arrays, so no
 * other volume may be read before the record is done. */
static int rows_begin(tsdb_feed *f, feed_vol *v, eng *db, const wal_rec *r)
{
    wal_col_rows cr = {0};
    const bool col = r->kind == WAL_KIND_COL;
    size_t n = col ? 0 : r->n;
    int rc = 0;
    if (col) {
        if ((rc = wal_col_decode(r->payload, r->n, NULL, &cr)) != 0)
            return rc;
        n = cr.nrows;
    }
    /* Pre-scan series ids BEFORE sizing the open-addressing hash table so a follower SERIES reload cannot grow
     * nser past hcap and cause an infinite probe loop. */
    uint32_t nser = eng_series_count(db);
    for (size_t i = 0; i < n; i++) {
        uint32_t s;
        if (col)
            s = cr.ids ? cr.ids[i] : cr.cs;
        else
            memcpy(&s, r->payload + i * WAL_ROW, 4);
        if (s >= nser) {
            if (db->opt.read_only) {
                if (!ro_ensure_series(db, v, s)) {
                    rc = 1; /* wait for SERIES without advancing v->rd */
                    goto out_early;
                }
                nser = eng_series_count(db);
            } else {
                fprintf(stderr,
                        "tsdb: %s: the change feed's log names series %" PRIu32 ", but SERIES has only %" PRIu32 "\n",
                        db->dir, s, nser);
                rc = TSDB_ERR_CORRUPT;
                goto out_early;
            }
        }
    }
    /* open addressing: series -> its open piece */
    size_t hcap = 64;
    while (hcap < 2 * n && hcap < 2 * (size_t)nser)
        hcap *= 2;
    uint32_t *h = NULL;
    v->nev = v->evi = 0;
    if ((rc = rows_room(f, n)) != 0 || !(h = calloc(hcap, sizeof *h))) {
        rc = TSDB_ERR_NOMEM;
        goto out;
    }
    for (size_t i = 0; i < n; i++) {
        uint32_t s;
        if (col)
            s = cr.ids ? cr.ids[i] : cr.cs;
        else
            memcpy(&s, r->payload + i * WAL_ROW, 4);
        size_t at = (s * 0x9e3779b1u) & (hcap - 1);
        while (h[at] && v->ev[h[at] - 1].series != s)
            at = (at + 1) & (hcap - 1);
        if (!h[at] || v->ev[h[at] - 1].n == EV_ROWS) {
            if (v->nev == v->capev) {
                size_t c = v->capev ? v->capev * 2 : 64;
                struct rows_ev *x = realloc(v->ev, c * sizeof *x);
                if (!x) {
                    rc = TSDB_ERR_NOMEM;
                    goto out;
                }
                v->ev = x;
                v->capev = c;
            }
            v->ev[v->nev++] = (struct rows_ev){.series = s};
            h[at] = (uint32_t)v->nev;
        }
        struct rows_ev *e = &v->ev[h[at] - 1];
        e->n++;
        e->event = r->fno + i;
        f->chunk[i] = h[at] - 1;
    }
    uint32_t sum = 0;
    for (size_t k = 0; k < v->nev; k++) {
        v->ev[k].at = sum;
        sum += v->ev[k].n;
        v->ev[k].n = 0;
    }
    for (size_t i = 0; i < n; i++) {
        struct rows_ev *e = &v->ev[f->chunk[i]];
        uint32_t s;
        int64_t ts;
        uint64_t slot;
        if (col) {
            ts = cr.ts[i];
            slot = slot_get(cr.vals, cr.w, i);
        } else {
            wal_row(r->payload + i * WAL_ROW, &s, &ts, &slot);
        }
        size_t w = type_width(eng_series_type(db, e->series));
        f->ts[e->at + e->n] = ts;
        slot_put(f->vals + (size_t)e->at * 8, w, e->n, slot);
        e->n++;
    }
    /* by number: the pieces were made in the order of their first rows */
    for (size_t i = 1; i < v->nev; i++)
        if (v->ev[i].event < v->ev[i - 1].event) {
            qsort(v->ev, v->nev, sizeof *v->ev, cmp_rows_ev);
            break;
        }
    v->in = IN_ROWS;
out:
    free(h);
out_early:
    if (col)
        wal_col_rows_free(&cr);
    return rc;
}

static int commit_begin(feed_vol *v, eng *db, const wal_rec *r)
{
    free(v->mbuf);
    if (!(v->mbuf = malloc(r->n)))
        return TSDB_ERR_NOMEM;
    memcpy(v->mbuf, r->payload, r->n);
    if (mk_decode(v->mbuf, r->n, &v->m) != 0 || v->m.type != MK_COMMIT) {
        fprintf(stderr, "tsdb: %s: the change feed cannot read the marker of event %" PRIu64 "\n", db->dir, r->fno);
        return TSDB_ERR_CORRUPT;
    }
    v->mpos = 0;
    v->k = 0;
    v->range_done = v->m.u.commit.op == MK_OP_INSERT;
    v->in = IN_COMMIT;
    return 0;
}

static void ev_init(feed_vol *v, eng *db, tsdb_feed_event *ev, int kind, uint32_t s, uint64_t event)
{
    *ev = (tsdb_feed_event){.kind = kind, .volume = v->volume, .check = v->rec_check, .feed_id = v->feed_id, .event = event,
                            .group_last = event, .commit_ms = v->commit_ms, .series = TSDB_SID_NONE,
                            .reserved = v->slot_resyncing ? TSDB_FEED_EV_SLOT_RESYNCING : 0u};
    if (s != UINT32_MAX) {
        ev->series = TSDB_SID(v->volume, s);
        ev->name = eng_series_name(db, s);
        ev->series_flags = (uint32_t)eng_series_flags(db, s);
    }
}

/* Slots of the engine to a column as every call has it: a bool in one byte (in place), nulls in a bitmap. 1 or NOMEM. */
static int ev_values(tsdb_feed *f, tsdb_feed_event *ev, uint8_t *slots)
{
    const size_t w = type_width(ev->value_type), n = ev->n;
    const uint64_t null = type_null(ev->value_type);
    bool any = false;
    for (size_t i = 0; i < n && !any; i++)
        any = slot_get(slots, w, i) == null;
    if (any) {
        if (f->cap_valid < (n + 7) / 8) {
            free(f->valid);
            f->cap_valid = (n + 7) / 8 + 1024;
            if (!(f->valid = malloc(f->cap_valid))) {
                f->cap_valid = 0;
                return TSDB_ERR_NOMEM;
            }
        }
        memset(f->valid, 0, (n + 7) / 8);
        for (size_t i = 0; i < n; i++)
            f->valid[i / 8] |= (uint8_t)((slot_get(slots, w, i) != null) << (i & 7));
    }
    if (ev->value_type == TSDB_BOOL)
        for (size_t i = 0; i < n; i++)
            slots[i] = (uint8_t)slot_get(slots, w, i);
    ev->values = (tsdb_values){(tsdb_type)ev->value_type, slots, any ? f->valid : NULL};
    return 1;
}

/* The next event of the commit: 1 an event, 2 wait for follower SERIES reload, 0 no more, or < 0 error. */
static int commit_next(tsdb_feed *f, feed_vol *v, eng *db, tsdb_feed_event *ev)
{
    const mk_commit *c = &v->m.u.commit;
    if (!v->range_done) {
        uint64_t e = v->rec_first + v->k;
        if (e > v->pos && c->series >= eng_series_count(db) && db->opt.read_only) {
            if (!ro_ensure_series(db, v, c->series))
                return 2;
        }
        v->range_done = true;
        v->k++;
        if (e > v->pos && c->series < eng_series_count(db) && wanted(f, v, db, c->series)) {
            ev_init(v, db, ev, TSDB_FEED_DELETE, c->series, e);
            ev->origin = c->op == MK_OP_REPLACE ? TSDB_FEED_ORIGIN_REPLACE : TSDB_FEED_ORIGIN_DELETE;
            ev->start = c->lo;
            ev->end = c->hi;
            ev->group_last = v->rec_last;
            return 1;
        }
    }
    for (;;) {
        if (!v->p) {
            mk_file mf;
            if (!mk_file_next(c, &v->mpos, &mf)) {
                if (v->rec_first + v->k - 1 != v->rec_last) {
                    fprintf(stderr, "tsdb: %s: the files of the commit at event %" PRIu64 " hold %" PRIu64
                                    " events, its marker says %" PRIu64 "\n", db->dir, v->rec_first, v->k,
                            v->rec_last - v->rec_first + 1);
                    return TSDB_ERR_CORRUPT;
                }
                return 0;
            }
            char link[MK_NAME_MAX + 1], open_name[MK_NAME_MAX + 1];
            const char *name = NULL;
            snprintf(link, sizeof link, "%.*s", (int)mf.name_len, mf.name);
            int rc;
            if (feed_link_file(link, NULL, &name)) {
                rc = part_open_as(db->dirfd, link, name, true, &v->p);
            } else if ((eng_jr(db) || db->rp || db->replica_req) && part_file_name(link)) {
                uint64_t key = replica_stage_key(link);
                replica_keep_path(open_name, sizeof open_name, v->rec_first, key);
                rc = part_open_as(db->dirfd, open_name, link, true, &v->p);
                if (rc == TSDB_ERR_NOTFOUND) {
                    char sp[64];
                    replica_stage_name(sp, sizeof sp, key);
                    rc = part_open_as(db->dirfd, sp, link, true, &v->p);
                    if (rc == TSDB_ERR_NOTFOUND) /* concurrent leader_links_drop renamed stage_ -> keep_ */
                        rc = part_open_as(db->dirfd, open_name, link, true, &v->p);
                }
            } else {
                return TSDB_ERR_CORRUPT;
            }
            if (rc == 0 && v->p->index_hash != mf.header_check)
                rc = TSDB_ERR_CORRUPT;
            if (rc) {
                /* the cleaner raises its floor before it removes a link */
                uint64_t id = 0, fl = 0;
                uint32_t fc = 0;
                if (db->opt.read_only)
                    (void)ro_meta_refresh(db, v, true, &id, &fl, &fc);
                else
                    floor_get(db, &id, &fl, &fc);
                if (rc == TSDB_ERR_NOTFOUND && fl >= v->rec_last)
                    return TSDB_ERR_FEED_GONE;
                fprintf(stderr, "tsdb: %s: the change feed cannot read %s: %s\n", db->dir, link, tsdb_strerror(rc));
                return rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT : rc;
            }
            v->gi = 0;
        }
        for (; v->gi < v->p->ng; ) {
            uint32_t gi = v->gi, s = gx_series(v->p, gi);
            uint64_t e = v->rec_first + v->k;
            if (e > v->pos && s >= eng_series_count(db) && db->opt.read_only) {
                if (!ro_ensure_series(db, v, s))
                    return 2;
            }
            v->gi++;
            v->k++;
            if (e <= v->pos || s >= eng_series_count(db) || !wanted(f, v, db, s))
                continue;
            uint32_t cnt = gx_count(v->p, gi);
            if (cnt == 0 || cnt > v->p->grows) {
                fprintf(stderr, "tsdb: %s: the change feed sees granule %" PRIu32 " with invalid row count %" PRIu32
                                " (max %" PRIu32 ")\n", db->dir, gi, cnt, v->p->grows);
                return TSDB_ERR_CORRUPT;
            }
            int type = eng_series_type(db, s), rc = rows_room(f, EV_ROWS);
            granule g;
            if (rc == 0 && cnt > f->cap_rows)
                rc = rows_room(f, cnt);
            if (rc == 0)
                rc = granule_read_at(f->cc, v->p, gi, type, f->ts, f->vals, f->cap_rows, true, &g);
            if (rc)
                return rc;
            ev_init(v, db, ev, TSDB_FEED_ROWS, s, e);
            ev->origin = c->op == MK_OP_REPLACE ? TSDB_FEED_ORIGIN_REPLACE : TSDB_FEED_ORIGIN_BULK;
            ev->group_last = v->rec_last;
            ev->value_type = type;
            ev->n = g.count;
            ev->ts = f->ts;
            return ev_values(f, ev, f->vals);
        }
        part_unref(v->p);
        v->p = NULL;
    }
}

/* The newest event that queries already show. A commit is in the log before its parts are listed, a drop and a new limit
 * before they are carried out; the first holds publish_lock from one to the other, the others flush_lock (feedlog.c). A
 * reader that started behind such an event would neither get it nor find it in a copy it makes next. */
static uint64_t feed_now(eng *db)
{
    if (feedread_test_mutant == FR_MUT_NOW_EARLY)
        return eng_feed_deliverable_fno(db);
    pthread_mutex_lock(&db->flush_lock);
    pthread_mutex_lock(&db->publish_lock);
    uint64_t now = eng_feed_deliverable_fno(db);
    pthread_mutex_unlock(&db->publish_lock);
    pthread_mutex_unlock(&db->flush_lock);
    return now;
}

/* Where the volume begins, as far as it is not said by a cursor: at the open, so that its position can be stored before
 * its first event (feed_id stays 0 when the feed is off or the volume cannot be reached: vol_step ends it). */
static void vol_resolve(feed_vol *v, eng *db)
{
    if (db->replica_req)
        v->is_cluster = true;
    if (v->feed_id != 0)
        return;
    if (db->opt.read_only) {
        uint64_t id, fl;
        uint32_t fc;
        if (ro_meta_refresh(db, v, true, &id, &fl, &fc) == 0) {
            v->feed_id = id;
            /* Skip scanning sealed segments when FEEDPOS already provides the durable head. */
            uint64_t now_fno = MAX(ro_durable_fno(db, v, !v->have_fpos), fl);
            v->pos = v->start == START_NOW ? now_fno : v->start == START_OLDEST ? fl : 0;
            v->check = v->want_check = v->start == START_OLDEST ? fc : 0;
        }
        return;
    }
    if (atomic_load(&db->feed_on)) {
        uint64_t fl;
        uint32_t fc;
        floor_get(db, &v->feed_id, &fl, &fc);
        v->pos = v->start == START_NOW ? MAX(feed_now(db), fl) : v->start == START_OLDEST ? fl : 0;
        v->check = v->want_check = v->start == START_OLDEST ? fc : 0;
    }
}

/* One step of a volume: 1 an event, 0 nothing durable is left, 2 progress without an event, 3 the record of the last
 * event is done, or an error, which ends the volume. */
static int vol_step(tsdb_feed *f, feed_vol *v, eng *db, tsdb_feed_event *ev)
{
    if (v->slot_end_status)
        return v->slot_end_status;
    uint64_t id, fl;
    uint32_t fc;
    if (db->replica_req)
        v->is_cluster = true;
    if (!db->opt.read_only && !atomic_load(&db->feed_on))
        return TSDB_ERR_INVALID;
    if (!f->replica_ok && (db->rp != NULL || atomic_load(&db->lead_deposed)))
        return TSDB_ERR_MOVED;
    if (db->opt.read_only) {
        int mrc = ro_meta_refresh(db, v, false, &id, &fl, &fc);
        if (mrc != 0)
            return mrc;
    } else {
        floor_get(db, &id, &fl, &fc);
    }
    if (!v->started) {
        if (v->feed_id == 0)
            vol_resolve(v, db);
        v->started = v->locating = true;
    }
    if (v->feed_id != id && feedread_test_mutant != FR_MUT_NO_ID)
        return TSDB_ERR_FEED_RESET;
    size_t skipped = 0;
    bool ro_refreshed = false;
    for (;;) {
        while (v->in == IN_ROWS && v->evi < v->nev) {
            struct rows_ev *e = &v->ev[v->evi++];
            if (e->event <= v->pos || !wanted(f, v, db, e->series))
                continue;
            ev_init(v, db, ev, TSDB_FEED_ROWS, e->series, e->event);
            ev->value_type = eng_series_type(db, e->series);
            ev->n = e->n;
            ev->ts = f->ts + e->at;
            v->pos = e->event;
            v->check = v->rec_check;
            return ev_values(f, ev, f->vals + (size_t)e->at * 8);
        }
        if (v->in == IN_COMMIT) {
            int rc = commit_next(f, v, db, ev);
            if (rc < 0)
                return rc;
            if (rc == 2)
                return 0; /* wait for follower SERIES reload */
            if (rc == 1) {
                v->pos = ev->event;
                v->check = v->rec_check;
                return 1;
            }
        }
        if (v->in != IN_NONE) {
            v->in = IN_NONE;
            v->pos = v->rec_last;
            v->check = v->rec_check;
            const bool served = v->served;
            v->served = false;
            if (served && feedread_test_mutant != FR_MUT_HOG)
                return 3;
            if (skipped > SKIP_BYTES)
                return 2;
        }
        /* read before the floor is looked at: a segment that is open here cannot go away under the reader */
        uint64_t durable;
        if (db->opt.read_only) {
            int mrc = ro_meta_refresh(db, v, false, &id, &fl, &fc);
            if (mrc != 0)
                return mrc;
            if (v->feed_id != id && feedread_test_mutant != FR_MUT_NO_ID)
                return TSDB_ERR_FEED_RESET;
            durable = ro_durable_fno(db, v, false);
        } else {
            durable = eng_feed_deliverable_fno(db);
            floor_get(db, &id, &fl, &fc);
        }
        if (v->pos < fl && feedread_test_mutant != FR_MUT_NO_FLOOR)
            return TSDB_ERR_FEED_GONE;
        if (v->pos > MAX(durable, fl)) {
            if (db->opt.read_only) {
                int mrc = ro_meta_refresh(db, v, true, &id, &fl, &fc);
                if (mrc != 0)
                    return mrc;
                if (v->feed_id != id && feedread_test_mutant != FR_MUT_NO_ID)
                    return TSDB_ERR_FEED_RESET;
                if (v->pos < fl && feedread_test_mutant != FR_MUT_NO_FLOOR)
                    return TSDB_ERR_FEED_GONE;
                durable = ro_durable_fno(db, v, !v->have_fpos || v->fpos_fno < v->pos);
                if (v->pos > MAX(durable, fl))
                    return db->opt.follow ? 0 : TSDB_ERR_FEED_RESET; /* live follower waits; offline RO resets */
            } else if (db->rp != NULL) {
                return 0; /* REPLICA_OK: lagging ISR replica waits for replication to reach leader's cursor */
            } else {
                return TSDB_ERR_FEED_RESET;
            }
        }
        if (v->locating && v->pos == fl && v->want_check && fc && v->want_check != fc)
            return TSDB_ERR_FEED_RESET;
        if (!v->locating && !db->opt.read_only && v->pos >= durable)
            return 0;
        if (v->fd < 0) {
            int rc = seg_locate(db, v);
            if (rc < 0)
                return rc;
            if (rc == 0) { /* stays `locating`: what is found later may begin below pos */
                if (v->want_check && v->pos != fl)
                    return TSDB_ERR_FEED_RESET;
                v->want_check = 0;
                return 0;
            }
            if (v->fd < 0)
                continue;
        }
        uint64_t byte_limit = ro_byte_limit(db, v);
        wal_rec r;
        int64_t len = rec_next(v, &r, byte_limit);
        if (len == TSDB_ERR_NOTFOUND && db->opt.read_only) {
            /* ESTALE on open segment: check floor first; if v->pos >= fl, close and re-locate next segment. */
            int grc = ro_check_gone(db, v);
            if (grc < 0)
                return grc;
            vol_seg_close(v);
            continue;
        }
        if (len < 0)
            return (int)len;
        uint64_t last = len ? r.fno + r.span - 1 : 0;
        uint64_t rec_durable = db->opt.read_only ? (v->seg_sealed ? UINT64_MAX : (v->have_fpos ? v->fpos_fno : 0)) : durable;
        if (len == 0 || (last > rec_durable && feedread_test_mutant != FR_MUT_NOT_DURABLE)) {
            if (db->opt.read_only && !ro_refreshed) {
                /* Hit end of cached FEEDPOS/segment: refresh metadata once and check if active segment sealed. */
                ro_refreshed = true;
                int mrc = ro_meta_refresh(db, v, true, &id, &fl, &fc);
                if (mrc != 0)
                    return mrc;
                if (v->feed_id != id && feedread_test_mutant != FR_MUT_NO_ID)
                    return TSDB_ERR_FEED_RESET;
                if (v->pos < fl && feedread_test_mutant != FR_MUT_NO_FLOOR)
                    return TSDB_ERR_FEED_GONE;
                if (!v->seg_sealed && v->fd >= 0 &&
                    ((v->have_fpos && v->fpos_seq > v->seq) || seg_is_fwal(db, v->seq)))
                    v->seg_sealed = true;
                byte_limit = ro_byte_limit(db, v);
                len = rec_next(v, &r, byte_limit);
                if (len == TSDB_ERR_NOTFOUND) {
                    int grc = ro_check_gone(db, v);
                    if (grc < 0)
                        return grc;
                    vol_seg_close(v);
                    continue;
                }
                if (len == 0 && !v->seg_sealed && v->have_fpos && v->seq == v->fpos_seq && v->off + v->rd < v->fpos_off) {
                    /* Active segment on NFS lags behind FEEDPOS due to attribute cache: reopen to revalidate. */
                    int rrc = ro_reopen_seg(db, v);
                    if (rrc == TSDB_ERR_NOTFOUND) {
                        int grc = ro_check_gone(db, v);
                        if (grc < 0)
                            return grc;
                        vol_seg_close(v);
                        continue;
                    }
                    if (rrc != 0)
                        return rrc;
                    len = rec_next(v, &r, byte_limit);
                    if (len == TSDB_ERR_NOTFOUND) {
                        int grc = ro_check_gone(db, v);
                        if (grc < 0)
                            return grc;
                        vol_seg_close(v);
                        continue;
                    }
                }
                if (len < 0)
                    return (int)len;
                last = len ? r.fno + r.span - 1 : 0;
                rec_durable = v->seg_sealed ? UINT64_MAX : (v->have_fpos ? v->fpos_fno : 0);
            }
        }
        if (len == 0 || (last > rec_durable && feedread_test_mutant != FR_MUT_NOT_DURABLE)) {
            bool try_adv = len == 0 &&
                           (!db->opt.read_only || v->seg_sealed || !v->have_fpos || v->fpos_seq > v->seq ||
                            v->off + v->rd != v->fpos_off);
            int rc = try_adv ? seg_advance(db, v) : 0;
            if (rc < 0)
                return rc;
            if (rc == 1) {
                ro_refreshed = false;
                continue;
            }
            if (v->locating) {
                if (!v->found && v->want_check && v->pos != fl)
                    return TSDB_ERR_FEED_RESET;
                v->locating = false;
            }
            return (!db->opt.read_only && eng_check(db)) ? TSDB_ERR_IO : 0;
        }
        v->seg_last_fno = last;
        uint32_t check = load32(v->buf + v->rd + 8); /* the low half of the record's hash */
        if (v->locating) {
            if (last < v->pos) {
                v->rd += (size_t)len;
                continue;
            }
            if (r.fno <= v->pos) { /* the record that holds the position */
                if (v->want_check && v->want_check != check && feedread_test_mutant != FR_MUT_NO_CHECK)
                    return TSDB_ERR_FEED_RESET;
                v->found = true;
                v->check = check;
            } else if (!v->found && v->want_check && v->pos != fl) {
                return TSDB_ERR_FEED_RESET;
            }
            if (r.fno <= v->pos && last == v->pos) {
                v->rd += (size_t)len;
                v->locating = false;
                continue;
            }
            v->locating = false;
        } else if (last <= v->pos) { /* numbers that go back would lose events quietly */
            fprintf(stderr, "tsdb: %s: the change feed's log goes back from event %" PRIu64 " to %" PRIu64 "\n", db->dir,
                    v->pos, last);
            return TSDB_ERR_CORRUPT;
        }
        v->rec_first = r.fno;
        v->rec_last = last;
        v->rec_check = check;
        v->commit_ms = r.commit_ms;
        int rc = 0;
        if (wal_rec_is_rows(&r)) {
            rc = rows_begin(f, v, db, &r);
            if (rc == 1)
                return 0; /* wait for follower SERIES reload without advancing v->rd */
        } else if (r.mtype == MK_COMMIT) {
            rc = commit_begin(v, db, &r);
        } else {
            mk m;
            if (r.mtype == MK_DROP || r.mtype == MK_RETENTION) {
                if (mk_decode(r.payload, r.n, &m) != 0)
                    return TSDB_ERR_CORRUPT;
                bool all = r.mtype == MK_DROP || m.u.retention.series == RET_ALL_SERIES;
                if (!all && m.u.retention.series >= eng_series_count(db) && db->opt.read_only) {
                    if (!ro_ensure_series(db, v, m.u.retention.series))
                        return 0; /* wait for follower SERIES reload without advancing v->rd */
                }
                v->nev = v->evi = 0;
                v->in = IN_ROWS; /* one with nothing in it: passed at the next turn of the loop */
                v->rd += (size_t)len;
                if (!all && (m.u.retention.series >= eng_series_count(db) || !wanted(f, v, db, m.u.retention.series)))
                    continue;
                ev_init(v, db, ev, r.mtype == MK_DROP ? TSDB_FEED_DROP : TSDB_FEED_RETENTION,
                        all ? UINT32_MAX : m.u.retention.series, last);
                if (r.mtype == MK_DROP)
                    ev->end = m.u.drop.dropped_before;
                else
                    ev->limit_ms = m.u.retention.limit_ms;
                v->pos = last;
                v->check = check;
                return 1;
            }
            v->nev = v->evi = 0;
            v->in = IN_ROWS; /* one with nothing in it: passed at the next turn of the loop */
        }
        if (rc)
            return rc;
        v->rd += (size_t)len;
        skipped += (size_t)len;
    }
}

/* ------------------------------------------------------------ the handle */

static int vol_add(tsdb_feed *f, uint32_t volume, const tsdb_feed_cursor *c, uint8_t start)
{
    feed_vol *x = realloc(f->v, (f->nv + 1) * sizeof *x);
    if (!x)
        return TSDB_ERR_NOMEM;
    f->v = x;
    f->v[f->nv] = (feed_vol){.volume = volume, .start = start, .fd = -1};
    if (c) {
        f->v[f->nv].feed_id = c->feed_id;
        f->v[f->nv].pos = c->event;
        f->v[f->nv].want_check = c->check;
        if (feedread_test_mutant != FR_MUT_NO_VCHECK)
            f->v[f->nv].check = c->check; /* here: a volume that is away now still has the position it was given */
    }
    if (feed_db_is_cluster(f->t) && volume > 0)
        f->v[f->nv].is_cluster = true;
    eng *db = feed_volume_ref(f->t, volume);
    if (db) {
        if (db->opt.read_only)
            f->has_ro = true;
        vol_resolve(&f->v[f->nv], db);
        feed_volume_unref(&db);
    }
    f->nv++;
    return 0;
}

/* Whether the feed can want anything of `volume`: one that asks for ids alone, none of them there, does not. */
static bool vol_asked(const tsdb_feed *f, uint32_t volume)
{
    if (f->nsels || !f->nids)
        return true;
    for (size_t k = 0; k < f->nids; k++)
        if (TSDB_SID_VOLUME(f->ids[k]) == volume)
            return true;
    return false;
}

static int cmp_u32(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return x < y ? -1 : x > y;
}

int tsdb_feed_open(tsdb *t, const tsdb_feed_opts *o, tsdb_feed **out)
{
    static const tsdb_feed_opts none;
    if (!t || !out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    if (!o)
        o = &none;
    if ((o->flags & ~(uint32_t)(TSDB_FEED_FROM_OLDEST | TSDB_FEED_REPLICA_OK)) || (o->nids && !o->ids) ||
        (o->nselectors && !o->selectors) || (o->ncursors && !o->cursors) || !o->volumes != !o->nvolumes)
        return TSDB_ERR_INVALID;
    uint32_t nvol = tsdb_volume_count(t);
    for (size_t i = 0; i < o->nselectors; i++)
        if (o->selectors[i].kind > TSDB_FEED_SEL_GLOB ||
            (o->selectors[i].kind != TSDB_FEED_SEL_ALL && !o->selectors[i].pattern))
            return TSDB_ERR_INVALID;
    if ((o->volumes && o->ncursors > o->nvolumes) || (!o->volumes && o->ncursors > nvol))
        return TSDB_ERR_INVALID;
    /* Validate volumes and cursors in O((nvolumes + ncursors) log n) without quadratic scans:
     * cursor membership and duplicate checks run before out-of-range volume NOTFOUND. */
    uint32_t vstack[32], cstack[32];
    uint32_t *sv = NULL, *sc = NULL;
    int vrc = 0;
    if (o->nvolumes) {
        sv = o->nvolumes <= 32 ? vstack : malloc(o->nvolumes * sizeof *sv);
        if (!sv)
            return TSDB_ERR_NOMEM;
        memcpy(sv, o->volumes, o->nvolumes * sizeof *sv);
        qsort(sv, o->nvolumes, sizeof *sv, cmp_u32);
        for (size_t i = 1; i < o->nvolumes; i++)
            if (sv[i] == sv[i - 1]) {
                vrc = TSDB_ERR_INVALID;
                break;
            }
    }
    if (vrc == 0 && o->ncursors) {
        sc = o->ncursors <= 32 ? cstack : malloc(o->ncursors * sizeof *sc);
        if (!sc)
            vrc = TSDB_ERR_NOMEM;
        for (size_t i = 0; vrc == 0 && i < o->ncursors; i++) {
            uint32_t vol = o->cursors[i].volume;
            bool in = o->volumes ? bsearch(&vol, sv, o->nvolumes, sizeof *sv, cmp_u32) != NULL : vol < nvol;
            if (!in || o->cursors[i].feed_id == 0)
                vrc = TSDB_ERR_INVALID;
            else
                sc[i] = vol;
        }
        if (vrc == 0 && o->ncursors > 1) {
            qsort(sc, o->ncursors, sizeof *sc, cmp_u32);
            for (size_t i = 1; i < o->ncursors; i++)
                if (sc[i] == sc[i - 1]) {
                    vrc = TSDB_ERR_INVALID;
                    break;
                }
        }
    }
    if (vrc == 0 && o->nvolumes && sv[o->nvolumes - 1] >= nvol)
        vrc = TSDB_ERR_NOTFOUND;
    if (sv && sv != vstack)
        free(sv);
    if (sc && sc != cstack)
        free(sc);
    if (vrc)
        return vrc;
    tsdb_feed *f = calloc(1, sizeof *f);
    if (!f)
        return TSDB_ERR_NOMEM;
    f->t = t;
    f->all_volumes = !o->volumes;
    f->from_oldest = (o->flags & TSDB_FEED_FROM_OLDEST) != 0;
    f->replica_ok = (o->flags & TSDB_FEED_REPLICA_OK) != 0;
    f->accept = o->accept;
    f->actx = o->accept_ctx;
    int rc = 0;
    if (o->nids) {
        if (!(f->ids = malloc(o->nids * sizeof *f->ids)))
            rc = TSDB_ERR_NOMEM;
        else {
            memcpy(f->ids, o->ids, o->nids * sizeof *f->ids);
            qsort(f->ids, f->nids = o->nids, sizeof *f->ids, cmp_sid);
        }
    }
    if (rc == 0 && o->nselectors && !(f->sels = calloc(o->nselectors, sizeof *f->sels)))
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < o->nselectors; i++) {
        const char *p = o->selectors[i].kind == TSDB_FEED_SEL_ALL ? "" : o->selectors[i].pattern;
        f->sels[i].kind = o->selectors[i].kind;
        if (!(f->sels[i].pattern = strdup(p)))
            rc = TSDB_ERR_NOMEM;
        else
            f->nsels++;
    }
    bool is_cl = feed_db_is_cluster(t);
    size_t n = o->volumes ? o->nvolumes : nvol;
    for (size_t i = (o->volumes || !is_cl) ? 0 : 1; rc == 0 && i < n; i++) {
        uint32_t vol = o->volumes ? o->volumes[i] : (uint32_t)i;
        const tsdb_feed_cursor *c = NULL;
        for (size_t k = 0; k < o->ncursors; k++)
            if (o->cursors[k].volume == vol)
                c = &o->cursors[k];
        /* A reader that has positions, but none of this volume, has not seen it: "now" would leave out what was written
         * to it while the reader was away. */
        rc = vol_add(f, vol, c, f->from_oldest ? START_OLDEST
                                : o->ncursors && vol_asked(f, vol) && feedread_test_mutant != FR_MUT_UNKNOWN_NOW
                                    ? START_FIRST : START_NOW);
    }
    if (rc) {
        tsdb_feed_close(f);
        return rc;
    }
    *out = f;
    return 0;
}

static int vol_add_slot(tsdb_feed *f, uint32_t volume)
{
    eng *db = feed_volume_ref(f->t, volume);
    if (!db)
        return vol_add(f, volume, NULL, START_FIRST);
    uint64_t id = 0, fl = 0;
    uint32_t fc = 0;
    bool have_id = false;
    if (db->opt.read_only) {
        feed_cfg cfg;
        fslots fs;
        if (feed_cfg_read(db->dirfd, &cfg) == 0 && fslots_read(db->dirfd, &fs) == 0) {
            id = cfg.feed_id;
            fl = fs.floor_event;
            fc = fs.floor_check;
            have_id = true;
        }
    } else if (atomic_load(&db->feed_on)) {
        floor_get(db, &id, &fl, &fc);
        have_id = true;
    }
    uint64_t sfid = 0, ev = 0;
    uint32_t chk = 0;
    uint8_t state = 0, inv_reason = 0;
    int lrc = have_id ? feedslot_lookup_vol(db, f->slot_name, f->slot_id, &sfid, &ev, &chk, &state, &inv_reason)
                      : TSDB_ERR_INVALID;
    feed_volume_unref(&db);
    if (!have_id)
        return vol_add(f, volume, NULL, START_FIRST);
    if (lrc == TSDB_ERR_NOTFOUND) {
        int rc = vol_add(f, volume, NULL, START_FIRST);
        if (rc == 0) {
            f->v[f->nv - 1].feed_id = id;
            f->v[f->nv - 1].slot_end_status = TSDB_ERR_FEED_GONE;
            f->v[f->nv - 1].slot_end_flags = TSDB_FEED_END_SLOT_MISSING;
        }
        return rc;
    }
    if (lrc != 0)
        return lrc;
    if (state == TSDB_FEED_SLOT_INVALID) {
        int rc = vol_add(f, volume, NULL, START_FIRST);
        if (rc == 0) {
            f->v[f->nv - 1].feed_id = sfid ? sfid : id;
            f->v[f->nv - 1].pos = ev;
            f->v[f->nv - 1].check = chk;
            f->v[f->nv - 1].slot_end_status = TSDB_ERR_FEED_GONE;
            f->v[f->nv - 1].slot_end_flags = TSDB_FEED_END_SLOT_INVALID;
        }
        return rc;
    }
    uint64_t use_fid = sfid ? sfid : id;
    int rc;
    if (ev > 0 || chk != 0 || use_fid != id) {
        tsdb_feed_cursor cur = {.feed_id = use_fid, .event = ev, .check = chk, .volume = volume};
        rc = vol_add(f, volume, &cur, START_FIRST);
    } else {
        rc = vol_add(f, volume, NULL, START_FIRST);
    }
    if (rc == 0 && state == TSDB_FEED_SLOT_RESYNCING)
        f->v[f->nv - 1].slot_resyncing = true;
    return rc;
}

int tsdb_feed_open_slot(tsdb *t, const char *slot, const tsdb_feed_opts *o, tsdb_feed **out)
{
    static const tsdb_feed_opts none;
    if (!slot)
        return tsdb_feed_open(t, o, out);
    if (!t || !out)
        return TSDB_ERR_INVALID;
    *out = NULL;
    if (!feedslot_name_valid(slot, strlen(slot)))
        return TSDB_ERR_INVALID;
    if (!o)
        o = &none;
    if ((o->flags & ~(uint32_t)TSDB_FEED_REPLICA_OK) || (o->ncursors && !o->cursors) || (o->nids && !o->ids) ||
        (o->nselectors && !o->selectors) || !o->volumes != !o->nvolumes)
        return TSDB_ERR_INVALID;
    for (size_t i = 0; i < o->nselectors; i++)
        if (o->selectors[i].kind > TSDB_FEED_SEL_GLOB ||
            (o->selectors[i].kind != TSDB_FEED_SEL_ALL && !o->selectors[i].pattern))
            return TSDB_ERR_INVALID;
    fslot_open_info info;
    int rc = feedslot_lookup_root(t, slot, &info);
    if (rc != 0)
        return rc;
    if (info.state == TSDB_FEED_SLOT_CREATING) {
        feedslot_open_info_free(&info);
        return TSDB_ERR_INVALID;
    }
    uint32_t nvol = tsdb_volume_count(t);
    for (size_t i = 0; i < o->ncursors; i++) {
        uint32_t vol = o->cursors[i].volume;
        if (vol >= nvol || o->cursors[i].feed_id == 0) {
            feedslot_open_info_free(&info);
            return TSDB_ERR_INVALID;
        }
        for (size_t j = 0; j < i; j++)
            if (o->cursors[j].volume == vol) {
                feedslot_open_info_free(&info);
                return TSDB_ERR_INVALID;
            }
        bool in_sub = false;
        if (o->nvolumes) {
            for (size_t k = 0; k < o->nvolumes; k++)
                if (o->volumes[k] == vol)
                    in_sub = true;
        } else if (info.flags & TSDB_FEED_SLOT_ALL_VOLUMES) {
            in_sub = true;
        } else {
            for (size_t k = 0; k < info.nvols; k++)
                if (info.vols[k] == vol)
                    in_sub = true;
        }
        if (!in_sub) {
            feedslot_open_info_free(&info);
            return TSDB_ERR_INVALID;
        }
    }
    if (o->nvolumes) {
        uint32_t vstack[32];
        uint32_t *sv = o->nvolumes <= 32 ? vstack : malloc(o->nvolumes * sizeof *sv);
        if (!sv) {
            feedslot_open_info_free(&info);
            return TSDB_ERR_NOMEM;
        }
        memcpy(sv, o->volumes, o->nvolumes * sizeof *sv);
        qsort(sv, o->nvolumes, sizeof *sv, cmp_u32);
        for (size_t i = 1; rc == 0 && i < o->nvolumes; i++)
            if (sv[i] == sv[i - 1])
                rc = TSDB_ERR_INVALID;
        if (rc == 0 && sv[o->nvolumes - 1] >= nvol)
            rc = TSDB_ERR_NOTFOUND;
        if (rc == 0 && !(info.flags & TSDB_FEED_SLOT_ALL_VOLUMES)) {
            for (size_t i = 0; rc == 0 && i < o->nvolumes; i++) {
                bool found = false;
                for (size_t k = 0; k < info.nvols; k++)
                    if (info.vols[k] == sv[i]) {
                        found = true;
                        break;
                    }
                if (!found)
                    rc = TSDB_ERR_INVALID;
            }
        }
        if (sv != vstack)
            free(sv);
        if (rc != 0) {
            feedslot_open_info_free(&info);
            return rc;
        }
    }
    tsdb_feed *f = calloc(1, sizeof *f);
    if (!f) {
        feedslot_open_info_free(&info);
        return TSDB_ERR_NOMEM;
    }
    f->t = t;
    snprintf(f->slot_name, sizeof f->slot_name, "%s", slot);
    f->slot_id = info.slot_id;
    f->all_volumes = !o->volumes && (info.flags & TSDB_FEED_SLOT_ALL_VOLUMES) != 0;
    f->replica_ok = (o->flags & TSDB_FEED_REPLICA_OK) != 0;
    f->accept = o->accept;
    f->actx = o->accept_ctx;
    if (o->nids) {
        if (!(f->ids = malloc(o->nids * sizeof *f->ids)))
            rc = TSDB_ERR_NOMEM;
        else {
            memcpy(f->ids, o->ids, o->nids * sizeof *f->ids);
            qsort(f->ids, f->nids = o->nids, sizeof *f->ids, cmp_sid);
        }
    }
    if (rc == 0 && o->nselectors && !(f->sels = calloc(o->nselectors, sizeof *f->sels)))
        rc = TSDB_ERR_NOMEM;
    for (size_t i = 0; rc == 0 && i < o->nselectors; i++) {
        const char *p = o->selectors[i].kind == TSDB_FEED_SEL_ALL ? "" : o->selectors[i].pattern;
        f->sels[i].kind = o->selectors[i].kind;
        if (!(f->sels[i].pattern = strdup(p)))
            rc = TSDB_ERR_NOMEM;
        else
            f->nsels++;
    }
    if (rc == 0) {
        size_t nv = o->volumes ? o->nvolumes : (info.flags & TSDB_FEED_SLOT_ALL_VOLUMES) ? (size_t)nvol : info.nvols;
        for (size_t i = 0; rc == 0 && i < nv; i++) {
            uint32_t vol = o->volumes ? o->volumes[i]
                                      : (info.flags & TSDB_FEED_SLOT_ALL_VOLUMES) ? (uint32_t)i : info.vols[i];
            const tsdb_feed_cursor *ov = NULL;
            for (size_t k = 0; k < o->ncursors; k++)
                if (o->cursors[k].volume == vol)
                    ov = &o->cursors[k];
            rc = ov ? vol_add(f, vol, ov, START_FIRST) : vol_add_slot(f, vol);
        }
    }
    feedslot_open_info_free(&info);
    if (rc) {
        tsdb_feed_close(f);
        return rc;
    }
    *out = f;
    return 0;
}

/* never f->turn % f->nv of a running count: a volume added in the middle of a record would move the turn to another one,
 * whose record would overwrite the rows still to be delivered */
static void feed_turn(tsdb_feed *f) { f->turn = f->turn + 1 < f->nv ? f->turn + 1 : 0; }

int tsdb_feed_next(tsdb_feed *f, int timeout_ms, tsdb_feed_event *ev)
{
    const int64_t deadline = timeout_ms < 0 ? INT64_MAX : eng_mono_ms() + timeout_ms;
    for (;;) {
        uint64_t gen = wait_begin();
        if (f->all_volumes) {
            uint32_t next_vol = f->nv ? (f->v[f->nv - 1].volume + 1u) : (feed_db_is_cluster(f->t) ? 1u : 0u);
            for (uint32_t n = tsdb_volume_count(f->t); next_vol < n; next_vol++) {
                int rc;
                if (f->slot_name[0]) {
                    rc = vol_add_slot(f, next_vol);
                } else {
                    /* its first writes were made before anyone could look */
                    const bool first = vol_asked(f, next_vol) || feedread_test_mutant == FR_MUT_LATE_FIRST;
                    rc = vol_add(f, next_vol, NULL,
                                 f->from_oldest ? START_OLDEST : first ? START_FIRST : START_NOW);
                }
                if (rc) {
                    wait_end(gen, 0, false);
                    return rc;
                }
                if (feedread_test_mutant == FR_MUT_TURN)
                    f->turn = f->nv - 1;
            }
        }
        bool progress = false, alive = false;
        for (size_t i = 0, steps = f->nv; i < steps; i++) {
            feed_vol *v = &f->v[f->turn];
            if (v->ended) {
                feed_turn(f);
                continue;
            }
            eng *db = feed_volume_ref(f->t, v->volume);
            int rc = v->is_cluster ? TSDB_ERR_MOVED : TSDB_ERR_UNAVAILABLE;
            if (db) {
                f->cc = cc_get(db);
                rc = f->cc ? vol_step(f, v, db, ev) : TSDB_ERR_NOMEM;
                if (f->cc)
                    cc_put(db, f->cc);
                feed_volume_unref(&db);
            }
            if (rc == 1) {
                /* the same volume goes on until its record is done: the record's rows stand in f's arrays */
                if (v->in == IN_NONE)
                    feed_turn(f);
                else
                    v->served = true;
                wait_end(gen, 0, false);
                return 0;
            }
            feed_turn(f);
            if (rc < 0) {
                uint32_t end_flags = v->slot_end_flags | (v->slot_resyncing ? TSDB_FEED_EV_SLOT_RESYNCING : 0u);
                if (rc == TSDB_ERR_FEED_GONE && f->slot_name[0] && !v->slot_end_flags) {
                    eng *sdb = feed_volume_ref(f->t, v->volume);
                    if (sdb) {
                        uint8_t st = 0, inv = 0;
                        int lrc = feedslot_lookup_vol(sdb, f->slot_name, f->slot_id, NULL, NULL, NULL, &st, &inv);
                        if (lrc == TSDB_ERR_NOTFOUND)
                            end_flags |= TSDB_FEED_END_SLOT_MISSING;
                        else if (lrc == 0 && st == TSDB_FEED_SLOT_INVALID)
                            end_flags |= TSDB_FEED_END_SLOT_INVALID;
                        feed_volume_unref(&sdb);
                    }
                }
                /* in the middle of a large write: the reader has not got all of it (a rows record's events stand alone) */
                const bool cut = v->in == IN_COMMIT && v->pos >= v->rec_first && v->pos < v->rec_last &&
                                 feedread_test_mutant != FR_MUT_END_GROUP;
                *ev = (tsdb_feed_event){.kind = TSDB_FEED_END, .status = rc, .volume = v->volume, .feed_id = v->feed_id,
                                        .event = v->pos, .group_last = cut ? v->rec_last : v->pos, .check = v->check,
                                        .series = TSDB_SID_NONE, .reserved = end_flags};
                uint32_t vol = v->volume;
                vol_free(v);
                v->volume = vol;
                v->ended = true;
                f->last_status = rc;
                wait_end(gen, 0, false);
                return 0;
            }
            alive = true;
            progress |= rc >= 2;
            /* The record of the last call is done, and the others come before this volume's next one: one that is written
             * faster than it is read would keep them waiting for ever. If they have nothing, it is asked again. */
            steps += rc == 3;
        }
        int64_t now = eng_mono_ms();
        const bool over = now >= deadline;
        int64_t slice = WAIT_SLICE_MS;
        if (f->has_ro) {
            int fms = atomic_load_explicit(&feed_pos_write_ms, memory_order_relaxed);
            slice = fms > 0 ? fms : FEEDPOS_DEFAULT_MS;
            if (slice < 5)
                slice = 5;
            if (slice > 250)
                slice = 250;
        }
        wait_end(gen, MIN(deadline, now + slice), !progress && !over && alive);
        if (!alive)
            return f->last_status ? f->last_status : TSDB_ERR_STOPPED;
        if (over)
            return TSDB_ERR_STOPPED;
    }
}

size_t tsdb_feed_position(tsdb_feed *f, tsdb_feed_cursor *cur, size_t cap)
{
    size_t n = 0;
    for (size_t i = 0; i < f->nv && n < cap; i++) {
        const feed_vol *v = &f->v[i];
        if (!v->ended && !v->slot_end_status && v->feed_id)
            cur[n++] = (tsdb_feed_cursor){.feed_id = v->feed_id, .event = v->pos, .check = v->check, .volume = v->volume};
    }
    return n;
}

uint32_t tsdb_feed_volume_flags(const tsdb_feed *f, uint32_t volume)
{
    if (!f)
        return 0;
    for (size_t i = 0; i < f->nv; i++)
        if (f->v[i].volume == volume)
            return f->v[i].slot_resyncing ? TSDB_FEED_EV_SLOT_RESYNCING : 0u;
    return 0;
}

void tsdb_feed_close(tsdb_feed *f)
{
    if (!f)
        return;
    for (size_t i = 0; i < f->nv; i++)
        vol_free(&f->v[i]);
    for (size_t i = 0; i < f->nsels; i++)
        free((char *)f->sels[i].pattern);
    free(f->sels);
    free(f->ids);
    free(f->v);
    free(f->ts);
    free(f->valid);
    free(f->vals);
    free(f->chunk);
    free(f);
}
