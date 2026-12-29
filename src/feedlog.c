/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * What the change feed needs in the log besides rows (step F2, docs/design-cdc.md). Small writes are in the WAL; three
 * other operations change what a reader sees and were not:
 *
 *  - a direct commit (a large insert, a replace, a delete: parts, no WAL rows). The intent of parts_commit stays the
 *    commit point. With the feed on every direct commit writes one, also of a single part, with a `feed` line:
 *      1. a hard link f<L>_<name> for every part with rows (L: one past what the log holds durably);
 *      2. the intent, synced with its directory (which makes the links durable too);
 *      3. the renames and their directory fsync, as ever;
 *      4. still under publish_lock and inside the write's fence: the COMMIT marker, synced. So the marker's place among
 *         the log's rows is the commit's place in last-write-wins order, and no part is listed (merged, dropped) before
 *         its event is durable. The WAL writer role is taken under publish_lock here; no holder of the role takes
 *         publish_lock;
 *      5. the intent is unlinked.
 *    A crash before 2 left nothing but orphan links; between 2 and 5 the open finds the intent, rolls the renames
 *    forward and appends the marker if the log lacks it.
 *  - tsdb_drop_before: the DROP marker is logged first, as the first record after the flush, then the partitions are
 *    retired; an open that finds the marker in a segment it replays does the drop again (drop_redo).
 *  - tsdb_set_retention: the RETENTION marker first, with the offset of its record, then the record; the open writes a
 *    record that is missing.
 *
 * Why the open needs only the segments it replays (wal_<seq>, never the retained fwal_ ones): a commit holds
 * publish_lock, and a drop and a retention change hold flush_lock, from before their marker until they are done, and a
 * segment becomes fwal_ only after a flush, or a seal (wal_seal_markers), that needs both. A flush that had published
 * before the commit took the lock has its segment synced whole, so L is above it. So the marker of anything unfinished is in a wal_ segment or
 * nowhere, and its L is at or above the first number of those. An intent whose L is below it was finished, and its
 * unlink was lost with the power: it just goes. Links with an L from there on that no marker names are orphans.
 * The same holds for an open cut short in its turn: while there is anything to redo, the replayed segments keep their
 * wal_ names until it is done (feed_replay_pending, wal_open_retire), or the next open would not look at them.
 *
 * What makes no event: flushes, merges, settles, class switches, expiry, summary and requantize rewrites (the feed
 * carries what was written, not how it is stored), and a delete that found no rows.
 */
#include "internal.h"
#include "feedlog.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

__thread feed_commit *cur_feed_commit;
int feedlog_test_mutant;
void (*feedlog_test_hook)(void);

/* ------------------------------------------------------------------ names */

void feed_link_name(char *buf, size_t cap, uint64_t log_at, const char *part_name)
{
    snprintf(buf, cap, "f%016" PRIx64 "_%s", log_at, part_name);
}

bool feed_link_file(const char *name, uint64_t *log_at, const char **part_name)
{
    if (name[0] != 'f' || strspn(name + 1, "0123456789abcdef") != 16 || name[17] != '_' || !part_file_name(name + 18))
        return false;
    if (log_at)
        *log_at = strtoull(name + 1, NULL, 16);
    if (part_name)
        *part_name = name + 18;
    return true;
}

/* ------------------------------------------------------------------- lock */

void feed_rw_init(eng *db)
{
    pthread_rwlockattr_t a;
    pthread_rwlockattr_init(&a);
#ifdef __GLIBC__
    /* a drop would otherwise wait for ever behind a stream of overlapping large inserts; no reader locks it twice */
    pthread_rwlockattr_setkind_np(&a, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
#endif
    pthread_rwlock_init(&db->feed_rw, &a);
    pthread_rwlockattr_destroy(&a);
}
void feed_rw_destroy(eng *db) { pthread_rwlock_destroy(&db->feed_rw); }
void feed_rdlock(eng *db) { pthread_rwlock_rdlock(&db->feed_rw); }
void feed_wrlock(eng *db) { pthread_rwlock_wrlock(&db->feed_rw); }
void feed_rwunlock(eng *db) { pthread_rwlock_unlock(&db->feed_rw); }

bool feed_write_begin(eng *db, feed_commit *fc, uint8_t op, uint32_t series, int64_t lo, int64_t hi)
{
    if (eng_jr(db) || db->rp)
        return false;
    feed_rdlock(db);
    if (atomic_load(&db->feed_on)) {
        *fc = (feed_commit){.op = op, .series = series, .lo = lo, .hi = hi};
        cur_feed_commit = fc;
    }
    return true;
}

void feed_write_end(eng *db, bool begun)
{
    if (!begun)
        return;
    cur_feed_commit = NULL;
    feed_rwunlock(db);
}

/* ---------------------------------------------------------------- markers */

void feed_commit_free(feed_commit *fc)
{
    for (size_t i = 0; fc->files && i < fc->nmks; i++)
        free(fc->files[i]);
    free(fc->files);
    free(fc->mks);
    free(fc->links);
    fc->files = NULL;
    fc->mks = NULL;
    fc->links = NULL;
    fc->nmks = 0;
}

/* The markers of a commit: one per MK_FILES_MAX linked parts, the first with the range. The events of a marker: one
 * for the range, then one per granule, in the order of its files (feedread.c counts them the same way). A marker with
 * no file (a delete) is told from others by flush_through, unused in a volume without replicas: the commit's first
 * block number. */
static int fc_markers(feed_commit *fc, part *const *ps, uint64_t block)
{
    size_t nm = fc->nlinks ? (fc->nlinks + MK_FILES_MAX - 1) / MK_FILES_MAX : 1;
    fc->mks = calloc(nm, sizeof *fc->mks);
    fc->files = calloc(nm, sizeof *fc->files);
    if (!fc->mks || !fc->files)
        return TSDB_ERR_NOMEM;
    fc->nmks = nm;
    for (size_t k = 0; k < nm; k++) {
        size_t from = k * MK_FILES_MAX, to = MIN(from + MK_FILES_MAX, fc->nlinks), len = 0;
        uint64_t rows = 0, events = 0;
        if (to > from && !(fc->files[k] = malloc((to - from) * (24 + 8 + 128))))
            return TSDB_ERR_NOMEM;
        for (size_t i = from; i < to; i++) {
            mk_file f = {.name = fc->links[i], .name_len = (uint32_t)strlen(fc->links[i]), .size = ps[i]->map_len,
                         .xxh64 = 0 /* not computed: the reader checks every granule */, .header_check = ps[i]->index_hash};
            len += mk_file_put(fc->files[k] + len, &f);
            rows += ps[i]->rows;
            events += ps[i]->ng;
        }
        bool range = k == 0 && fc->op != MK_OP_INSERT;
        events += range;
        if (events == 0 || events > UINT32_MAX)
            return TSDB_ERR_INVALID;
        mk *m = &fc->mks[k];
        m->type = MK_COMMIT;
        m->span = (uint32_t)events;
        m->u.commit = (mk_commit){.op = range ? fc->op : MK_OP_INSERT, .nfiles = (uint32_t)(to - from),
                                  .keys_form = range ? MK_KEYS_RANGE : MK_KEYS_NONE, .rows = rows, .events = events,
                                  .series = range ? fc->series : 0, .lo = range ? fc->lo : 0, .hi = range ? fc->hi : 0,
                                  .files = fc->files[k], .files_len = len,
                                  .flush_through = fc->nlinks ? 0 : block};
    }
    return 0;
}

int feed_commit_prepare(eng *db, part **ps, size_t n, feed_commit *fc)
{
    /* what the log holds durably, not fno_next: numbers still in the buffer are given again after a crash, and L must
     * stay at or below every number a later open sees for this commit */
    fc->log_at = atomic_load(&db->wal_durable) + 1;
    size_t first = 0; /* a replace's tombstone parts come first and hold no rows */
    while (first < n && ps[first]->ng == 0)
        first++;
    fc->nlinks = n - first;
    if (fc->nlinks && !(fc->links = malloc(fc->nlinks * sizeof *fc->links)))
        return TSDB_ERR_NOMEM;
    for (size_t i = 0; i < fc->nlinks; i++)
        feed_link_name(fc->links[i], sizeof fc->links[i], fc->log_at, ps[first + i]->name);
    int rc = fc_markers(fc, ps + first, ps[0]->min_block);
    size_t made = 0;
    for (; rc == 0 && made < fc->nlinks; made++) {
        unlinkat(db->dirfd, fc->links[made], 0); /* a try of the same number that failed (parts_commit's retry) */
        if (feedlog_test_mutant != FL_MUT_NO_LINK &&
            linkat(db->dirfd, ps[first + made]->pending, db->dirfd, fc->links[made], 0) != 0) {
            fprintf(stderr, "tsdb: %s: the change feed's link to a new part: %s\n", db->dir, strerror(errno));
            rc = TSDB_ERR_IO;
        }
    }
    if (rc) {
        for (size_t i = 0; i < made; i++)
            unlinkat(db->dirfd, fc->links[i], 0);
        feed_commit_free(fc);
    }
    return rc;
}

void feed_commit_abort(eng *db, feed_commit *fc)
{
    for (size_t i = 0; i < fc->nlinks && fc->links; i++)
        unlinkat(db->dirfd, fc->links[i], 0);
    feed_commit_free(fc);
}

int feed_commit_log(eng *db, feed_commit *fc)
{
    uint64_t fno = 0, last = 0;
    int rc = wal_markers_mk(db, fc->mks, fc->nmks, &fno, &last);
    feed_commit_free(fc);
    if (rc) {
        /* the parts are listed and the feed would silently lack them: only an open, which rebuilds the marker from the
         * intent, is right */
        eng_fail(db, "logging a commit's marker for the change feed", rc == TSDB_ERR_NOMEM ? ENOMEM : EIO);
        return TSDB_ERR_IO;
    }
    if (feedlog_test_hook)
        feedlog_test_hook();
    return 0;
}

int feed_line_write(char *buf, size_t cap, const feed_commit *fc)
{
    return snprintf(buf, cap, "feed %u %" PRIu32 " %" PRId64 " %" PRId64 " %016" PRIx64 " %zu\n", fc->op, fc->series,
                    fc->lo, fc->hi, fc->log_at, fc->nlinks);
}

bool feed_line_parse(const char *line, size_t nparts, feed_commit *fc)
{
    unsigned op;
    char extra;
    memset(fc, 0, sizeof *fc);
    if (sscanf(line, "feed %u %" SCNu32 " %" SCNd64 " %" SCNd64 " %16" SCNx64 " %zu%c", &op, &fc->series, &fc->lo,
               &fc->hi, &fc->log_at, &fc->nlinks, &extra) != 6)
        return false;
    fc->op = (uint8_t)op;
    return op >= MK_OP_INSERT && op <= MK_OP_DELETE && fc->nlinks <= nparts && (op != MK_OP_INSERT || fc->nlinks > 0);
}

int feed_drop_marker(eng *db, int64_t ts)
{
    mk m = {.type = MK_DROP, .span = 1};
    /* Every part older than the drop has a block below this one or, written by the flush below, a segment before the
     * marker's (drop_redo). feed_rw keeps direct commits out, flush_lock the flushes. */
    m.u.drop = (mk_drop){.dropped_before = ts, .partition = MK_NO_PARTITION, .block = atomic_load(&db->next_block)};
    uint64_t fno = 0;
    int rc = eng_commit(db);
    if (rc == 0)
        rc = mt_flush_held(db, &m, &fno);
    if (rc && fno) /* logged, and the flush failed after it: the next open drops, so nothing may go on as if it had not */
        eng_fail(db, "the flush of a drop whose marker is in the change feed", EIO);
    return rc ? rc : fno ? 0 : TSDB_ERR_IO;
}

int feed_retention_marker(eng *db, uint32_t series, int64_t limit_ms, uint64_t record_off)
{
    mk m = {.type = MK_RETENTION, .span = 1};
    m.u.retention = (mk_retention){.series = series, .limit_ms = limit_ms, .record_off = record_off};
    return wal_marker_mk(db, &m, NULL);
}

uint64_t feed_marker_links(eng *db, uint64_t marker_fno, const uint8_t *payload, size_t n, bool unlink)
{
    mk m;
    uint64_t bytes = 0;
    if (mk_decode(payload, n, &m) != 0 || (m.type != MK_COMMIT && m.type != MK_COLD))
        return 0;
    size_t pos = 0;
    mk_file f;
    while (m.type == MK_COMMIT ? mk_file_next(&m.u.commit, &pos, &f) : mk_cold_file_next(&m.u.cold, &pos, &f)) {
        char name[MK_NAME_MAX + 1], target[MK_NAME_MAX + 1];
        snprintf(name, sizeof name, "%.*s", (int)f.name_len, f.name);
        if (m.type == MK_COMMIT && feed_link_file(name, NULL, NULL)) {
            snprintf(target, sizeof target, "%s", name);
        } else if (marker_fno && (part_file_name(name) || (m.type == MK_COLD && ec_file_name(name)))) {
            replica_keep_path(target, sizeof target, marker_fno, replica_stage_key(name));
        } else {
            continue;
        }
        struct stat st;
        if (fstatat(db->dirfd, target, &st, 0) == 0 && st.st_nlink == 1)
            bytes += (uint64_t)st.st_size;
        if (unlink && unlinkat(db->dirfd, target, 0) != 0 && errno != ENOENT)
            fprintf(stderr, "tsdb: %s: removing %s: %s\n", db->dir, target, strerror(errno));
    }
    return bytes;
}

/* --------------------------------------------------------------- the open */

struct fr_intent {
    char file[64];
    feed_commit fc;
    char (*fin)[128];
    size_t n;
    uint64_t block; /* of its first part: the commits' order */
};
struct fr_drop {
    uint64_t seq, block;
    int64_t ts;
};

struct feed_replay {
    uint64_t first; /* the first number in a wal_ segment (W) */
    struct fr_intent *in;
    size_t nin, capin;
    char (*named)[128]; /* the links the markers of those segments name; sorted before use */
    size_t nnamed, capnamed;
    struct fr_drop *dr;
    size_t ndr, capdr;
    mk_retention *re;
    size_t nre, capre;
};

static struct feed_replay *fr_get(eng *db)
{
    if (!db->feed_rp)
        db->feed_rp = calloc(1, sizeof *db->feed_rp);
    return db->feed_rp;
}

/* room for one more */
static int fr_room(void *arr, size_t n, size_t *cap, size_t sz)
{
    void **a = arr;
    if (n < *cap)
        return 0;
    size_t c = *cap ? *cap * 2 : 16;
    void *x = realloc(*a, c * sz);
    if (!x)
        return TSDB_ERR_NOMEM;
    *a = x;
    *cap = c;
    return 0;
}

void feed_replay_free(eng *db)
{
    struct feed_replay *r = db->feed_rp;
    if (!r)
        return;
    for (size_t i = 0; i < r->nin; i++) {
        feed_commit_free(&r->in[i].fc);
        free(r->in[i].fin);
    }
    free(r->in);
    free(r->named);
    free(r->dr);
    free(r->re);
    free(r);
    db->feed_rp = NULL;
}

int feed_note_intent(eng *db, const char *file, const feed_commit *fc, char (*fin)[128], size_t n)
{
    struct feed_replay *r = fr_get(db);
    if (!r || fr_room(&r->in, r->nin, &r->capin, sizeof *r->in))
        return TSDB_ERR_NOMEM;
    struct fr_intent *x = &r->in[r->nin];
    memset(x, 0, sizeof *x);
    if (!(x->fin = malloc(n * sizeof *x->fin)))
        return TSDB_ERR_NOMEM;
    memcpy(x->fin, fin, n * sizeof *x->fin);
    x->n = n;
    x->fc = *fc;
    snprintf(x->file, sizeof x->file, "%s", file);
    int64_t p;
    if (sscanf(fin[0], "p%" SCNd64 "_%" SCNu64, &p, &x->block) != 2)
        x->block = 0;
    /* the file stays until feed_open_finish, and this process may write intents before: in a reopen its pid is the
     * same and the counter starts again */
    int pid;
    unsigned cnt;
    if (sscanf(file, "txn_%d_%u.intent", &pid, &cnt) == 2 && atomic_load(&db->tmp_counter) <= cnt)
        atomic_store(&db->tmp_counter, cnt + 1);
    r->nin++;
    return 0;
}

void feed_note_first(eng *db, uint64_t first)
{
    struct feed_replay *r = fr_get(db);
    if (r)
        r->first = first;
}

bool feed_replay_pending(const eng *db)
{
    const struct feed_replay *r = db->feed_rp;
    return r && (r->nin || r->ndr || r->nre) && feedlog_test_mutant != FL_MUT_SEAL_FIRST;
}

/* Whether every link of an intent is there. The links and the intent become durable by one directory fsync: before it a
 * power loss keeps any of them, so an intent without one of its links, and with nothing renamed, committed nothing. */
bool feed_links_there(eng *db, const feed_commit *fc, char (*fin)[128], size_t n)
{
    for (size_t i = n - fc->nlinks; i < n; i++) {
        char l[128];
        feed_link_name(l, sizeof l, fc->log_at, fin[i]);
        if (faccessat(db->dirfd, l, F_OK, 0) != 0 && errno == ENOENT)
            return feedlog_test_mutant == FL_MUT_LINKLESS;
    }
    return true;
}

int feed_note_marker(eng *db, uint64_t seq, const uint8_t *payload, size_t n)
{
    mk m;
    struct feed_replay *r = fr_get(db);
    if (!r)
        return TSDB_ERR_NOMEM;
    if (mk_decode(payload, n, &m) != 0)
        return TSDB_ERR_CORRUPT; /* its record's hash held: written wrong, or another release's */
    if (m.type == MK_COMMIT) {
        size_t pos = 0;
        mk_file f;
        while (mk_file_next(&m.u.commit, &pos, &f)) {
            if (fr_room(&r->named, r->nnamed, &r->capnamed, sizeof *r->named))
                return TSDB_ERR_NOMEM;
            snprintf(r->named[r->nnamed++], sizeof *r->named, "%.*s", (int)MIN(f.name_len, 127u), f.name);
        }
        if (m.u.commit.nfiles == 0) { /* a delete: known by its range and place, below */
            if (fr_room(&r->named, r->nnamed, &r->capnamed, sizeof *r->named))
                return TSDB_ERR_NOMEM;
            snprintf(r->named[r->nnamed++], sizeof *r->named, "delete %" PRIx64, m.u.commit.flush_through);
        }
    } else if (m.type == MK_DROP) {
        if (fr_room(&r->dr, r->ndr, &r->capdr, sizeof *r->dr))
            return TSDB_ERR_NOMEM;
        r->dr[r->ndr++] = (struct fr_drop){seq, m.u.drop.block, m.u.drop.dropped_before};
    } else if (m.type == MK_RETENTION) {
        if (fr_room(&r->re, r->nre, &r->capre, sizeof *r->re))
            return TSDB_ERR_NOMEM;
        r->re[r->nre++] = m.u.retention;
    }
    return 0;
}

static int cmp_name(const void *a, const void *b) { return strcmp(a, b); }
static int cmp_intent(const void *a, const void *b)
{
    const struct fr_intent *x = a, *y = b;
    return x->block < y->block ? -1 : x->block > y->block;
}
static bool fr_named(const struct feed_replay *r, const char *link)
{
    return r->nnamed && bsearch(link, r->named, r->nnamed, sizeof *r->named, cmp_name);
}

/* The markers of an intent's commit that the log lacks, appended and synced. */
static int fr_append(eng *db, const struct feed_replay *r, struct fr_intent *x)
{
    feed_commit *fc = &x->fc;
    size_t first = x->n - fc->nlinks;
    part **ps = calloc(fc->nlinks ? fc->nlinks : 1, sizeof *ps);
    if (!ps || (fc->nlinks && !(fc->links = malloc(fc->nlinks * sizeof *fc->links)))) {
        free(ps);
        return TSDB_ERR_NOMEM;
    }
    int rc = 0;
    for (size_t i = 0; i < fc->nlinks && rc == 0; i++) {
        feed_link_name(fc->links[i], sizeof fc->links[i], fc->log_at, x->fin[first + i]);
        rc = part_open_as(db->dirfd, fc->links[i], x->fin[first + i], false, &ps[i]);
        if (rc) {
            fprintf(stderr, "tsdb: %s: the link %s of an unfinished commit: %s: the open fails\n", db->dir, fc->links[i],
                    tsdb_strerror(rc));
            rc = rc == TSDB_ERR_NOTFOUND ? TSDB_ERR_CORRUPT : rc;
        }
    }
    if (rc == 0)
        rc = fc_markers(fc, ps, x->block);
    size_t have = 0;
    for (size_t k = 0; rc == 0 && k < fc->nmks; k++) {
        char del[128];
        snprintf(del, sizeof del, "delete %" PRIx64, x->block);
        if (feedlog_test_mutant != FL_MUT_TWICE && fr_named(r, fc->nlinks ? fc->links[k * MK_FILES_MAX] : del))
            have = k + 1; /* appended in one unit: a torn tail keeps a prefix of them */
    }
    if (rc == 0 && have < fc->nmks && feedlog_test_mutant != FL_MUT_NO_RECOVER) {
        uint64_t fno = 0, last = 0;
        rc = wal_markers_mk(db, fc->mks + have, fc->nmks - have, &fno, &last);
        if (rc == 0)
            fprintf(stderr, "tsdb: %s: the change feed gets the marker of a commit that a crash cut short (event %" PRIu64
                            ")\n", db->dir, fno);
    }
    for (size_t i = 0; i < fc->nlinks; i++)
        if (ps[i])
            part_unref(ps[i]);
    free(ps);
    feed_commit_free(fc);
    return rc;
}

/* The links that no marker names: of commits that were rolled back. */
static int fr_orphans(eng *db, struct feed_replay *r)
{
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t at;
        if (!feed_link_file(e->d_name, &at, NULL) || at < r->first || fr_named(r, e->d_name))
            continue;
        bool pending = false;
        for (size_t i = 0; i < r->nin && !pending; i++)
            for (size_t k = r->in[i].n - r->in[i].fc.nlinks; k < r->in[i].n && !pending; k++) {
                char l[128];
                feed_link_name(l, sizeof l, r->in[i].fc.log_at, r->in[i].fin[k]);
                pending = strcmp(l, e->d_name) == 0;
            }
        if (!pending && feedlog_test_mutant != FL_MUT_NO_ORPHANS)
            unlinkat(db->dirfd, e->d_name, 0);
    }
    int rc = errno ? TSDB_ERR_IO : 0;
    closedir(d);
    return rc;
}

/* After the replay, with the new segment open and no thread of the engine running yet. */
int feed_open_finish(eng *db)
{
    struct feed_replay *r = db->feed_rp;
    if (!r)
        return 0;
    int rc = 0;
    if (r->nnamed)
        qsort(r->named, r->nnamed, sizeof *r->named, cmp_name);
    for (size_t i = 0; i < r->nre && rc == 0; i++) /* in log order, which is the file's */
        if (feedlog_test_mutant != FL_MUT_NO_RET_REDO)
            rc = eng_retention_apply(db, r->re[i].series, r->re[i].limit_ms, r->re[i].record_off);
    /* (Later parts have higher numbers than the marker's for as long as an open reads it: wal_open_numbers.) */
    for (size_t i = 0; i < r->ndr && rc == 0; i++)
        if (feedlog_test_mutant != FL_MUT_NO_DROP_REDO)
            rc = drop_redo(db, r->dr[i].seq, r->dr[i].block, r->dr[i].ts);
    if (r->nin)
        qsort(r->in, r->nin, sizeof *r->in, cmp_intent);
    for (size_t i = 0; i < r->nin && rc == 0; i++)
        if (r->in[i].fc.log_at >= r->first) /* else finished before, its unlink lost */
            rc = fr_append(db, r, &r->in[i]);
    if (rc == 0)
        rc = fr_orphans(db, r);
    /* What was redone is durable before the segments that tell of it lose their wal_ names, and before the intents go. */
    if (rc == 0 && db->opt.fsync)
        rc = eng_sync_dir(db, "fsync of the directory after redoing the change feed's commits");
    if (rc == 0)
        wal_open_retire(db);
    for (size_t i = 0; i < r->nin && rc == 0; i++)
        if (unlinkat(db->dirfd, r->in[i].file, 0) != 0 && errno != ENOENT)
            rc = TSDB_ERR_IO;
    feed_replay_free(db);
    return rc ? rc : eng_check(db);
}
