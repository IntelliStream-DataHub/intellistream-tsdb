/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The usage log: usagelog.h says what it is, docs/usage-log.md the format.
 *
 * One thread wakes every second, writes the events that have queued up and, when the interval is over, one line per
 * tenant that did or stores something.
 *
 * Exactness. The counters (tenants.c) only grow. A tenant's baseline, the counts its lines so far add up to, moves only
 * when its new line is in the file whole; a write that fails, a full disk or no memory leaves the baseline, so the next
 * line carries the counts of the longer period. A line is never taken back: the part of a batch that reached the file as
 * whole lines stays and counts as written, and only a torn last line is cut. So is the torn tail that a crash left, before the
 * next append. A failed fdatasync after a whole write does not repeat the lines either (a reader may have them already);
 * it is logged. What a kill -9 or a power cut loses is the time since the last interval.
 *
 * Time. Intervals are kept on the monotonic clock; the wall clock only labels them. When it was stepped, the start of
 * the period is its end less what the monotonic clock says has passed.
 *
 * Locks, all leaves: ev_mu (the queue of events; workers, one copy long), ul_mu (the thread's wakeups), db_mu (held by
 * the thread while it reads the engine, never across file I/O: usagelog_stop takes it to cut a thread that hangs in
 * DIR off from an engine about to close).
 */
#define _GNU_SOURCE
#include "usagelog.h"

#include "../src/compat.h"
#include "cluster.h"
#include "cvol.h"
#include "../client/tsdb_crypto.h"
#include "tenants.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <time.h>
#include <unistd.h>

#define EV_CAP 131072u      /* events queued at most; the two queues are touched only as far as they fill */
#define CHUNK (1u << 20)    /* what is written at a time, about */
#define CHUNK_LINES 8192u   /* lines in a chunk at most */
#define TICK_MS 1000
#define STOP_MS 5000        /* how long a stop waits for a directory that does not answer */
#define EV_RESERVE (10ull << 30) /* events stop at this much free space, or 5% of a smaller file system */

struct slot_state {
    uint64_t prev[TN_NC]; /* in the file */
    uint64_t next[TN_NC]; /* in the line being written */
    uint64_t since_ms;    /* the end of the period of the line before, wall clock */
    int64_t since_mono;
    uint64_t peak;        /* of connections, since that line */
    size_t line_end;      /* of its line in the chunk */
    bool stored, storing; /* the line in the file, and the one being written, said that something is stored here */
};

static struct usagelog_cfg cfg;
static char ul_dir[PATH_MAX], cluster_id[64], boot_id[24];
static uint32_t node_id;
static int dir_fd = -1, lock_fd = -1;
static tsdb *ul_db; /* db_mu */
static pthread_mutex_t db_mu = PTHREAD_MUTEX_INITIALIZER;

static pthread_t thread;
static bool started;
static atomic_bool on, closing;
static pthread_mutex_t ul_mu = PTHREAD_MUTEX_INITIALIZER; /* stop, done, kicked */
static pthread_cond_t ul_cv, done_cv;
static bool stop, done, kicked;

static pthread_mutex_t ev_mu = PTHREAD_MUTEX_INITIALIZER; /* evq, evq_n */
static struct usagelog_event *evq, *evw; /* workers fill evq, the thread writes evw and swaps them when it is empty */
static size_t evq_n, evw_n, evw_at;

/* the thread's own */
static char **names;
static size_t nnames;
static struct slot_state *slots;
static size_t nslots;
static uint64_t last_ms, seq, ev_seq;
static int64_t last_mono;
static int log_errno; /* of the failure said last; 0: the last write worked */

#ifdef TSDB_TEST_HOOKS
/* TSDBD_TEST_USAGE=D (tests/test_usagelog.c): D/clock: ms added to the wall clock; D/hang: appends wait while it is
 * there; D/short: the next append stops with ENOSPC after that many bytes (and the file goes); D/full: no free space. */
static bool hook(const char *name, long long *val)
{
    const char *d = getenv("TSDBD_TEST_USAGE");
    if (!d)
        return false;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/%s", d, name);
    FILE *f = fopen(p, "r");
    if (!f)
        return false;
    if (val && fscanf(f, "%lld", val) != 1)
        *val = 0;
    fclose(f);
    if (strcmp(name, "short") == 0)
        unlink(p);
    return true;
}
#else
static bool hook(const char *name, long long *val)
{
    (void)name, (void)val;
    return false;
}
#endif

static uint64_t wall_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    long long add = 0;
    hook("clock", &add);
    return (uint64_t)((long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000 + add);
}

static int64_t mono_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* ------------------------------------------------------------ the text of a line */

struct jbuf {
    char *p;
    size_t len, cap;
    bool oom; /* what follows is lost: the caller drops what it was writing */
};

static char *jb_need(struct jbuf *b, size_t n)
{
    if (b->oom)
        return NULL;
    if (b->len + n > b->cap) {
        size_t c = b->cap ? b->cap : CHUNK + (64u << 10);
        while (c < b->len + n)
            c *= 2;
        char *np = realloc(b->p, c);
        if (!np) {
            b->oom = true;
            return NULL;
        }
        b->p = np;
        b->cap = c;
    }
    return b->p + b->len;
}

static void jb_put(struct jbuf *b, const char *s, size_t n)
{
    char *o = jb_need(b, n);
    if (o) {
        memcpy(o, s, n);
        b->len += n;
    }
}

static void jb_lit(struct jbuf *b, const char *s) { jb_put(b, s, strlen(s)); }

static void jb_u64(struct jbuf *b, const char *key, uint64_t v)
{
    char t[24];
    size_t i = sizeof t;
    do
        t[--i] = (char)('0' + v % 10);
    while (v /= 10);
    jb_lit(b, key);
    jb_put(b, t + i, sizeof t - i);
}

/* The bytes of the valid UTF-8 sequence at s (no overlong form, surrogate or number past 10FFFF), 0 for none. The
 * string ends with a NUL, which continues nothing. */
static size_t utf8_len(const unsigned char *s)
{
    if (s[0] < 0x80)
        return 1;
    size_t n = s[0] >= 0xc2 && s[0] <= 0xdf ? 2 : (s[0] & 0xf0) == 0xe0 ? 3 : s[0] >= 0xf0 && s[0] <= 0xf4 ? 4 : 0;
    for (size_t i = 1; i < n; i++)
        if ((s[i] & 0xc0) != 0x80)
            return 0;
    if ((s[0] == 0xe0 && s[1] < 0xa0) || (s[0] == 0xed && s[1] > 0x9f) || (s[0] == 0xf0 && s[1] < 0x90) ||
        (s[0] == 0xf4 && s[1] > 0x8f))
        return 0;
    return n;
}

/* s as a JSON string; false when it was not UTF-8 (each such byte is written as U+FFFD). */
static bool jb_str(struct jbuf *b, const char *str)
{
    const unsigned char *s = (const unsigned char *)str;
    bool good = true;
    jb_lit(b, "\"");
    while (*s) {
        const unsigned char *e = s;
        size_t n = 1;
        while (*e && *e >= 0x20 && *e != '"' && *e != '\\' && (n = utf8_len(e)) != 0)
            e += n;
        jb_put(b, (const char *)s, (size_t)(e - s));
        if (!*e)
            break;
        char t[8];
        if (*e >= 0x80) {
            jb_lit(b, "\\ufffd");
            good = false;
        } else {
            snprintf(t, sizeof t, "\\u%04x", *e);
            jb_lit(b, t);
        }
        s = e + 1;
    }
    jb_lit(b, "\"");
    return good;
}

static void jb_tenant(struct jbuf *b, const char *prefix)
{
    jb_lit(b, ",\"tenant\":");
    if (jb_str(b, prefix[0] ? prefix : "(none)"))
        return;
    jb_lit(b, ",\"tenant_hex\":\""); /* two names that are not UTF-8 may read the same above */
    for (const unsigned char *s = (const unsigned char *)prefix; *s; s++) {
        char t[4];
        snprintf(t, sizeof t, "%02x", *s);
        jb_put(b, t, 2);
    }
    jb_lit(b, "\"");
}

/* A server that joins a cluster while it runs gets its names then. */
static void ident(void)
{
    uint8_t u[16];
    uint32_t id;
    if (cfg.role != UL_MEMBER || !cluster_self_id(u, &id))
        return;
    node_id = id;
    for (int k = 0; k < 16; k++)
        snprintf(cluster_id + k * 2, sizeof cluster_id - (size_t)k * 2, "%02x", u[k]);
}

static void jb_head(struct jbuf *b, const char *kind)
{
    jb_lit(b, "{\"schema\":1,\"kind\":\"");
    jb_lit(b, kind);
    jb_lit(b, "\",\"cluster_id\":");
    jb_str(b, cluster_id);
    jb_u64(b, ",\"node_id\":", node_id);
    jb_lit(b, ",\"boot_id\":\"");
    jb_lit(b, boot_id);
    jb_lit(b, "\"");
}

/* ------------------------------------------------------------ the file */

static void fail_note(const char *what, const char *name, int err)
{
    if (err != log_errno)
        fprintf(stderr, "tsdbd: usage log: %s %s/%s: %s: what it should hold is kept and written once it works again "
                        "(events up to %u)\n", what, ul_dir, name, strerror(err), EV_CAP);
    log_errno = err;
}

/* The end of the last whole line in the first `size` bytes, or -1 after a read error. */
static off_t lines_end(int fd, off_t size)
{
    char b[4096];
    while (size > 0) {
        size_t n = size < (off_t)sizeof b ? (size_t)size : sizeof b;
        ssize_t r = pread(fd, b, n, size - (off_t)n);
        if (r != (ssize_t)n) {
            if (r >= 0)
                errno = EIO;
            return -1;
        }
        for (size_t i = n; i > 0; i--)
            if (b[i - 1] == '\n')
                return size - (off_t)(n - i);
        size -= (off_t)n;
    }
    return 0;
}

/* Appends whole lines to the file of ts_ms's UTC day: how many of the n bytes are in it for good (0, or up to the end
 * of a line). `sync` with the last piece of several: it syncs the file, so the pieces before it as well. The server holds
 * the directory's lock, so nothing else writes there. */
static size_t append(uint64_t ts_ms, const char *p, size_t n, bool sync)
{
    char name[40];
    struct tm tm;
    time_t sec = (time_t)(ts_ms / 1000);
    gmtime_r(&sec, &tm);
    snprintf(name, sizeof name, "usage-%04d%02d%02d.jsonl", (tm.tm_year + 1900) % 10000, tm.tm_mon + 1, tm.tm_mday);
    while (hook("hang", NULL))
        usleep(20000);
    int fd = openat(dir_fd, name, O_RDWR | O_APPEND | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    bool made = fd < 0 && errno == ENOENT;
    if (made)
        fd = openat(dir_fd, name, O_RDWR | O_APPEND | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) {
        fail_note("open", name, errno);
        if (fd >= 0)
            close(fd);
        return 0;
    }
    if (!S_ISREG(st.st_mode)) {
        fail_note("open", name, EINVAL);
        close(fd);
        return 0;
    }
    off_t end = lines_end(fd, st.st_size);
    if (end >= 0 && end < st.st_size) {
        fprintf(stderr, "tsdbd: usage log: %s/%s ended in the middle of a line: cut at %lld of %lld bytes\n", ul_dir, name,
                (long long)end, (long long)st.st_size);
        if (ftruncate(fd, end) != 0)
            end = -1;
    }
    if (end < 0) {
        fail_note("repair", name, errno ? errno : EIO);
        close(fd);
        return 0;
    }
    size_t at = 0;
    int err = 0;
    long long limit = 0;
    bool cut = hook("short", &limit);
    while (at < n && !err) {
        size_t want = n - at;
        if (cut && at + want > (size_t)limit)
            want = (size_t)limit - at;
        ssize_t w = want ? write(fd, p + at, want) : -1;
        if (w > 0)
            at += (size_t)w;
        else if (!want || w == 0)
            err = ENOSPC;
        else if (errno != EINTR)
            err = errno;
    }
    if (err) { /* whole lines stay (a reader may have them), the torn one goes; if it cannot, the next append cuts it */
        size_t whole = at;
        while (whole > 0 && p[whole - 1] != '\n')
            whole--;
        if (whole < at && ftruncate(fd, end + (off_t)whole) != 0)
            fprintf(stderr, "tsdbd: usage log: cut %s/%s: %s\n", ul_dir, name, strerror(errno));
        at = whole;
        fail_note("write", name, err);
    }
    if ((sync || err) && fdatasync(fd) != 0) {
        fprintf(stderr, "tsdbd: usage log: fdatasync of %s/%s: %s: a power cut now may lose the last lines\n", ul_dir,
                name, strerror(errno));
    }
    if (made && fsync(dir_fd) != 0 && errno != EINVAL) {
        fprintf(stderr, "tsdbd: usage log: fsync of %s: %s\n", ul_dir, strerror(errno));
    }
    close(fd);
    if (!err && log_errno) {
        fprintf(stderr, "tsdbd: usage log: writing to %s again\n", ul_dir);
        log_errno = 0;
    }
    return at;
}

/* ------------------------------------------------------------ events */

void usagelog_event(const struct usagelog_event *ev)
{
    if (!cfg.events)
        return;
    pthread_mutex_lock(&ev_mu);
    bool room = evq_n < EV_CAP;
    if (room)
        evq[evq_n++] = *ev;
    bool kick = evq_n == EV_CAP / 2;
    pthread_mutex_unlock(&ev_mu);
    if (!room)
        tn_count(ev->slot, TN_EVENTS_DROPPED, 1);
    if (kick) {
        pthread_mutex_lock(&ul_mu);
        kicked = true;
        pthread_cond_signal(&ul_cv);
        pthread_mutex_unlock(&ul_mu);
    }
}

static bool events_room(void)
{
    static bool said;
    struct statvfs v;
    bool room = true;
    if (fstatvfs(dir_fd, &v) == 0 && v.f_blocks) {
        uint64_t avail = (uint64_t)v.f_bavail * v.f_frsize, keep = (uint64_t)v.f_blocks * v.f_frsize / 20;
        room = avail >= (keep < EV_RESERVE ? keep : EV_RESERVE);
    }
    if (hook("full", NULL))
        room = false;
    if (!room && !said)
        fprintf(stderr, "tsdbd: usage log: little space left in %s: no events until there is more (the intervals go on, "
                        "and count what was left out)\n", ul_dir);
    said = !room;
    return room;
}

static void event_line(struct jbuf *b, const struct usagelog_event *e, uint64_t s)
{
    jb_head(b, "event");
    jb_u64(b, ",\"seq\":", s);
    jb_u64(b, ",\"ts_ms\":", e->ts_ms);
    jb_tenant(b, e->slot < nnames ? names[e->slot] : "");
    jb_lit(b, ",\"user_id\":");
    jb_str(b, e->user[0] ? e->user : "anonymous");
    jb_lit(b, ",\"op\":\"");
    jb_lit(b, e->op);
    jb_u64(b, e->status < 0 ? "\",\"status\":-" : "\",\"status\":",
           e->status < 0 ? (uint64_t)(-(int64_t)e->status) : (uint64_t)e->status);
    jb_u64(b, ",\"elapsed_us\":", e->elapsed_us);
    jb_u64(b, ",\"bytes_read\":", e->bytes_read);
    jb_u64(b, ",\"rows_decoded\":", e->rows_decoded);
    jb_u64(b, ",\"result_rows\":", e->result_rows);
    jb_u64(b, ",\"ingested_rows\":", e->ingested_rows);
    jb_u64(b, ",\"net_rx_bytes\":", e->net_rx_bytes);
    jb_u64(b, ",\"net_tx_bytes\":", e->net_tx_bytes);
    jb_lit(b, "}\n");
}

/* Writes the queued events; those a failed write leaves are written by the next call. With `all` until none is left (the
 * stop: no more come), else for a while, as more come meanwhile and the interval must get its turn. */
static void flush_events(struct jbuf *b, bool all)
{
    static size_t ends[CHUNK_LINES];
    for (int round = 0; all || round < 64; round++) {
        if (evw_at == evw_n) {
            pthread_mutex_lock(&ev_mu);
            struct usagelog_event *t = evw;
            evw = evq;
            evq = t;
            evw_n = evq_n;
            evq_n = 0;
            pthread_mutex_unlock(&ev_mu);
            evw_at = 0;
            if (!evw_n)
                return;
        }
        if (!events_room()) {
            for (; evw_at < evw_n; evw_at++)
                tn_count(evw[evw_at].slot, TN_EVENTS_DROPPED, 1);
            continue;
        }
        tn_slot_names(&names, &nnames); /* a worker's slot was given before its event was queued */
        size_t k = 0;
        uint64_t ts = evw[evw_at].ts_ms;
        b->len = 0;
        b->oom = false;
        while (evw_at + k < evw_n && k < CHUNK_LINES && b->len < CHUNK && evw[evw_at + k].ts_ms / 86400000 == ts / 86400000) {
            if (evw[evw_at + k].slot >= nnames)
                break; /* no memory for its name */
            event_line(b, &evw[evw_at + k], ev_seq + k + 1);
            if (b->oom)
                break;
            ends[k++] = b->len;
        }
        if (!k)
            return;
        const struct usagelog_event *after = evw_at + k < evw_n ? &evw[evw_at + k] : NULL;
        size_t wrote = append(ts, b->p, ends[k - 1], !after || after->ts_ms / 86400000 != ts / 86400000), w = 0;
        while (w < k && ends[w] <= wrote)
            w++;
        evw_at += w;
        ev_seq += w;
        if (w < k)
            return;
    }
}

/* ------------------------------------------------------------ intervals */

struct store {
    tsdb_tenant_stats st;
    bool have, whole; /* whole: this server answers for these numbers, and the sweeper has counted everything */
};

static void store_add(tsdb_tenant_stats *a, const tsdb_tenant_stats *b)
{
    a->series += b->series;
    a->active_series_cur += b->active_series_cur;
    a->rows += b->rows;
    a->ts_bytes += b->ts_bytes;
    a->value_bytes += b->value_bytes;
    a->index_bytes += b->index_bytes;
    a->logical_bytes += b->logical_bytes;
    a->resident_bytes += b->resident_bytes;
}

static void store_fields(struct jbuf *b, const tsdb_tenant_stats *s)
{
    jb_u64(b, ",\"series\":", s->series);
    jb_u64(b, ",\"active_1h\":", s->active_series_cur);
    jb_u64(b, ",\"rows\":", s->rows);
    jb_u64(b, ",\"compressed_bytes\":", s->ts_bytes + s->value_bytes + s->index_bytes);
    jb_u64(b, ",\"raw_bytes\":", s->logical_bytes);
    jb_u64(b, ",\"resident_bytes\":", s->resident_bytes);
}

/* The tenant's storage: all of it on a server of its own; in a cluster, where a volume is on several members, that of
 * the volumes led here, so that the members' lines add up to the cluster, with each volume and its epoch in vols. */
static void storage(const char *prefix, struct store *o, struct jbuf *vols)
{
    memset(o, 0, sizeof *o);
    vols->len = 0;
    const char *pre = prefix[0] ? prefix : NULL;
    if (cfg.role != UL_MEMBER) {
        o->have = tsdb_tenant_stats_get(ul_db, pre, TSDB_TENANT_VOLUME_SUM, &o->st) == 0;
        if (!o->have)
            memset(&o->st, 0, sizeof o->st);
        o->whole = o->have && cfg.role == UL_WRITER && !(o->st.flags & TSDB_TENANT_PARTIAL);
        return;
    }
    if (atomic_load(&closing))
        return; /* what is still led here is no longer what this server leads */
    o->whole = true;
    uint32_t n = (uint32_t)tsdb_volume_count(ul_db);
    for (uint32_t v = 0; v < n; v++) {
        uint64_t epoch = 0, after = 0;
        tsdb_tenant_stats s;
        if (!cvol_lead(v, &epoch))
            continue;
        int rc = tsdb_tenant_stats_get(ul_db, pre, v, &s);
        if (!cvol_lead(v, &after) || after != epoch)
            continue; /* deposed meanwhile: the next leader's */
        if (rc != 0 || (s.flags & TSDB_TENANT_PARTIAL))
            o->whole = false;
        if (rc != 0 || (!s.series && !s.rows))
            continue;
        o->have = true;
        store_add(&o->st, &s);
        jb_u64(vols, vols->len ? ",{\"volume\":" : "{\"volume\":", v);
        jb_u64(vols, ",\"epoch\":", epoch);
        store_fields(vols, &s);
        jb_lit(vols, "}");
    }
    if (atomic_load(&closing))
        o->whole = false;
}

static void interval_line(struct jbuf *b, const char *prefix, const struct slot_state *s, uint64_t start, uint64_t end,
                          uint64_t conns, const struct store *st, const struct jbuf *vols)
{
    static const struct {
        const char *key;
        int c;
    } f[] = {{",\"req\":{\"query\":", TN_REQ_QUERY}, {",\"insert\":", TN_REQ_INSERT}, {",\"delete\":", TN_REQ_DELETE},
             {",\"admin\":", TN_REQ_ADMIN}, {",\"other\":", TN_REQ_OTHER}, {",\"latest\":", TN_REQ_LATEST},
             {",\"lttb\":", TN_REQ_LTTB}, {",\"twa\":", TN_REQ_TWA}, {",\"multi\":", TN_REQ_MULTI},
             {",\"multi_sub\":", TN_MULTI_SUBQUERIES}, {",\"err_invalid\":", TN_ERR_INVALID},
             {",\"err_notfound\":", TN_ERR_NOTFOUND}, {",\"err_io\":", TN_ERR_IO}, {",\"err_other\":", TN_ERR_OTHER},
             {",\"denied_req\":", TN_DENIED_REQUESTS}, {",\"denied_series\":", TN_DENIED_SERIES},
             {",\"failed_logins\":", TN_FAILED_LOGINS}, {"},\"net\":{\"rx_bytes\":", TN_NET_RX_BYTES},
             {",\"tx_bytes\":", TN_NET_TX_BYTES}, {"},\"scan\":{\"rows_decoded\":", TN_ROWS_DECODED},
             {",\"rows_stats\":", TN_ROWS_STATS}, {",\"rows_memtable\":", TN_ROWS_MEMTABLE},
             {",\"bytes_read\":", TN_BYTES_READ}, {",\"result_rows\":", TN_RESULT_ROWS}, {",\"query_us\":", TN_QUERY_US},
             {"},\"ingest\":{\"rows\":", TN_INSERTED_ROWS}, {",\"bytes\":", TN_INSERTED_BYTES},
             {",\"replace_rows\":", TN_REPLACE_ROWS}, {",\"replace_bytes\":", TN_REPLACE_BYTES}};
    static const char *const roles[] = {[UL_WRITER] = "writer", [UL_READER] = "reader", [UL_MEMBER] = "member"};
    jb_head(b, "interval");
    jb_lit(b, ",\"role\":\"");
    jb_lit(b, roles[cfg.role]);
    jb_u64(b, "\",\"seq\":", seq);
    jb_u64(b, ",\"period_start_ms\":", start);
    jb_u64(b, ",\"period_end_ms\":", end);
    jb_tenant(b, prefix);
    for (size_t i = 0; i < sizeof f / sizeof f[0]; i++)
        jb_u64(b, f[i].key, s->next[f[i].c] - s->prev[f[i].c]);
    jb_lit(b, st->whole ? "},\"storage\":{\"authoritative\":true" : "},\"storage\":{\"authoritative\":false");
    store_fields(b, &st->st);
    if (cfg.role == UL_MEMBER) {
        jb_lit(b, ",\"volumes\":[");
        jb_put(b, vols->p ? vols->p : "", vols->len);
        jb_lit(b, "]");
    }
    jb_lit(b, "}");
    if (s->next[TN_EVENTS_DROPPED] > s->prev[TN_EVENTS_DROPPED])
        jb_u64(b, ",\"events_dropped\":", s->next[TN_EVENTS_DROPPED] - s->prev[TN_EVENTS_DROPPED]);
    jb_u64(b, ",\"conn\":{\"current\":", conns);
    jb_u64(b, ",\"peak\":", s->peak);
    jb_lit(b, "}}\n");
}

static bool slots_grow(void)
{
    if (tn_slot_names(&names, &nnames) != 0 && nnames == nslots)
        return false;
    if (nnames > nslots) {
        struct slot_state *n = realloc(slots, nnames * sizeof *n);
        if (!n)
            return false;
        slots = n;
        memset(slots + nslots, 0, (nnames - nslots) * sizeof *slots);
        for (; nslots < nnames; nslots++) {
            slots[nslots].since_ms = last_ms;
            slots[nslots].since_mono = last_mono;
        }
    }
    return true;
}

static void flush_interval(struct jbuf *b)
{
    static struct jbuf vols;
    if (!slots_grow())
        return; /* no baseline has moved: the next interval is the longer one */
    uint64_t end = wall_ms();
    int64_t mono = mono_ms();
    seq++;
    bool unsynced = false;
    for (size_t i = 0; i < nslots;) {
        size_t first = i;
        bool oom = false;
        b->len = 0;
        b->oom = false;
        pthread_mutex_lock(&db_mu);
        if (!ul_db) { /* usagelog_stop gave this thread up */
            pthread_mutex_unlock(&db_mu);
            return;
        }
        for (; i < nslots && b->len < CHUNK; i++) {
            struct slot_state *s = &slots[i];
            uint64_t used = 0, conns, peak;
            s->line_end = 0;
            tn_read((uint16_t)i, s->next);
            for (int k = 0; k < TN_NC; k++)
                used |= s->next[k] - s->prev[k];
            tn_conn_take_peak((uint16_t)i, &conns, &peak);
            if (peak > s->peak)
                s->peak = peak;
            struct store st;
            storage(names[i], &st, &vols);
            uint64_t start = s->since_ms, len = (uint64_t)(mono - s->since_mono);
            if (start > end || start + len > end + 1000 || start + len + 1000 < end)
                start = end > len ? end - len : 0; /* the wall clock was stepped */
            s->storing = st.st.series || st.st.rows;
            if (!used && !s->peak && !conns && !s->storing && !s->stored) { /* what went to nothing gets a line too */
                s->since_ms = end;
                s->since_mono = mono;
                continue;
            }
            size_t at = b->len;
            interval_line(b, names[i], s, start, end, conns, &st, &vols);
            if (b->oom || vols.oom) { /* what is before it can still go */
                b->len = at;
                vols.oom = false;
                oom = true;
                break;
            }
            s->line_end = b->len;
        }
        pthread_mutex_unlock(&db_mu);
        size_t wrote = b->len ? append(end, b->p, b->len, i == nslots) : 0;
        if (b->len)
            unsynced = i < nslots;
        for (size_t k = first; k < i; k++) {
            struct slot_state *s = &slots[k];
            if (!s->line_end || s->line_end > wrote)
                continue;
            memcpy(s->prev, s->next, sizeof s->prev);
            s->since_ms = end;
            s->since_mono = mono;
            s->peak = 0;
            s->stored = s->storing;
        }
        if (wrote < b->len || oom)
            break;
    }
    if (unsynced)
        append(end, "", 0, true); /* the rest had nothing to say */
    last_ms = end;
    last_mono = mono;
}

/* ------------------------------------------------------------ the thread */

static void *main_loop(void *arg)
{
    (void)arg;
    struct jbuf b = {0};
    int64_t next = mono_ms() + (int64_t)cfg.interval_s * 1000;
    bool last = false;
    while (!last) {
        int64_t left = next - mono_ms();
        pthread_mutex_lock(&ul_mu);
        if (!stop && !kicked && left > 0)
            tsdb_cond_timedwait_ms(&ul_cv, &ul_mu, left < TICK_MS ? left : TICK_MS);
        last = stop;
        kicked = false;
        pthread_mutex_unlock(&ul_mu);
        ident();
        flush_events(&b, last);
        int64_t now = mono_ms();
        if (last || now >= next) {
            flush_interval(&b);
            next += (int64_t)cfg.interval_s * 1000;
            if (next <= now)
                next = now + (int64_t)cfg.interval_s * 1000;
        }
    }
    pthread_mutex_lock(&ev_mu);
    size_t lost = evw_n - evw_at + evq_n;
    pthread_mutex_unlock(&ev_mu);
    if (lost)
        fprintf(stderr, "tsdbd: usage log: the last %zu events are lost: %s could not be written\n", lost, ul_dir);
    if (log_errno)
        fprintf(stderr, "tsdbd: usage log: the counts since the last interval are lost: %s could not be written\n", ul_dir);
    free(b.p);
    pthread_mutex_lock(&ul_mu);
    done = true;
    pthread_cond_signal(&done_cv);
    pthread_mutex_unlock(&ul_mu);
    return NULL;
}

bool usagelog_enabled(void) { return atomic_load_explicit(&on, memory_order_relaxed); }

static int open_fail(const char *what, int err)
{
    fprintf(stderr, "tsdbd: usage log: %s %s: %s\n", what, ul_dir, strerror(err));
    if (lock_fd >= 0)
        close(lock_fd);
    if (dir_fd >= 0)
        close(dir_fd);
    dir_fd = lock_fd = -1;
    return TSDB_ERR_IO;
}

int usagelog_open(const struct usagelog_cfg *c)
{
    cfg = *c;
    if (cfg.interval_s < 1 || cfg.interval_s > 86400 || strlen(cfg.dir) >= sizeof ul_dir)
        return TSDB_ERR_INVALID;
    snprintf(ul_dir, sizeof ul_dir, "%s", cfg.dir);
    snprintf(cluster_id, sizeof cluster_id, "%s", cfg.cluster_id);
    node_id = cfg.node_id;
    uint64_t r;
    if (tsdb_random(&r, sizeof r) != 0)
        r = (uint64_t)mono_ms() << 20 ^ (uint64_t)getpid() ^ wall_ms() << 40;
    snprintf(boot_id, sizeof boot_id, "%016" PRIx64, r);
    if (mkdir(ul_dir, 0700) != 0 && errno != EEXIST)
        return open_fail("make", errno);
    if ((dir_fd = open(ul_dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC)) < 0)
        return open_fail("open", errno);
    if ((lock_fd = openat(dir_fd, "LOCK", O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600)) < 0)
        return open_fail("lock", errno);
    if (flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
        if (errno == EWOULDBLOCK) {
            open_fail("use", EBUSY);
            fprintf(stderr, "tsdbd: usage log: another tsdbd writes there: give every server a directory of its own\n");
            return TSDB_ERR_LOCKED;
        }
        return open_fail("lock", errno);
    }
    append(wall_ms(), "", 0, true); /* makes today's file and cuts a torn tail: says why when it cannot */
    if (log_errno)
        return open_fail("write to", log_errno);
    atomic_store(&on, true); /* forwarded requests come before this server's own (usagelog_start) */
    return 0;
}

int usagelog_start(tsdb *db)
{
    if (cfg.events && (!(evq = calloc(EV_CAP, sizeof *evq)) || !(evw = calloc(EV_CAP, sizeof *evw)))) {
        free(evq);
        evq = NULL;
        return TSDB_ERR_NOMEM;
    }
    tsdb_cond_init_mono(&ul_cv);
    tsdb_cond_init_mono(&done_cv);
    ul_db = db;
    last_ms = wall_ms();
    last_mono = mono_ms();
    if (pthread_create(&thread, NULL, main_loop, NULL) != 0)
        return TSDB_ERR_NOMEM;
    started = true;
    return 0;
}

void usagelog_closing(void) { atomic_store(&closing, true); }

void usagelog_stop(void)
{
    if (!started)
        return;
    started = false;
    int64_t until = mono_ms() + STOP_MS;
    pthread_mutex_lock(&ul_mu);
    stop = true;
    pthread_cond_signal(&ul_cv);
    for (int64_t left; !done && (left = until - mono_ms()) > 0;)
        tsdb_cond_timedwait_ms(&done_cv, &ul_mu, left);
    bool ended = done;
    pthread_mutex_unlock(&ul_mu);
    pthread_mutex_lock(&db_mu);
    ul_db = NULL;
    pthread_mutex_unlock(&db_mu);
    if (!ended) { /* a thread in a call that does not return: the engine's close must not wait for it */
        fprintf(stderr, "tsdbd: usage log: %s does not answer: what was not written yet is lost\n", ul_dir);
        pthread_detach(thread);
        return;
    }
    pthread_join(thread, NULL);
    free(evq);
    free(evw);
    for (size_t i = 0; i < nnames; i++)
        free(names[i]);
    free(names);
    free(slots);
    close(lock_fd);
    close(dir_fd);
}
