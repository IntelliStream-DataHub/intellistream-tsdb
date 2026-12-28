/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * One writer, any number of followers: on one host, or on several hosts that
 * share the directory over NFS.
 *
 * The writer describes the database in MANIFEST after every change of the
 * part set: a version, the active parts, the number of series, the newest WAL
 * segment that is entirely in parts, and the active segment. Followers poll
 * it and catch up: open new parts, drop removed ones, read new series names,
 * and tail the WAL segments that are not in parts yet into memtables of their
 * own. Dropping the memtable of a segment happens in the same step as adding
 * the parts that hold its rows, so a query never sees a row twice or misses one.
 *
 * NFS needs a few things that a local disk does not:
 *  - MANIFEST is rewritten in place and carries a checksum, never renamed: a
 *    reopened file is revalidated (close-to-open consistency), a name looked
 *    up again may come from the directory cache. A torn read fails the
 *    checksum and is retried at the next poll.
 *  - A file deleted on the server is gone for every other host, mmap'd or not
 *    (reading it raises SIGBUS). Parts replaced by a merge are therefore
 *    renamed to retired_<name> at once and deleted obsolete_part_lifetime_s
 *    later (at a lifetime of 0 or less: by the last reader, the open deletes
 *    leftovers); renaming does not disturb hosts that have them open. The
 *    rename is also what makes a drop durable: an open lists parts by name.
 *  - Followers find new files by name; mount them with lookupcache=positive so
 *    a recently created part or segment is not hidden by a cached "not found".
 */
#include "internal.h"
#include "ecgc.h"
#include "eckeep.h"
#include "ecpart.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

#define MANIFEST_FILE "MANIFEST"
#define RETIRED_PREFIX "retired_"

static int64_t mono_ms(void) { return eng_mono_ms(); }

/* How long a follower lets something look damaged before it reports it: a
 * writer's appends and rewrites can reach it out of order and torn (NFS). */
static int64_t follow_patience_ms(const eng *db) { return MAX(2000, 20 * (int64_t)db->opt.refresh_ms); }

/* How long a part or a WAL row may name a series SERIES does not show yet. A syncing writer synced the record before
 * anything could name the series, so after the usual patience it is damage. A writer without fsync (its MANIFEST
 * says so) leaves the order in which its files reach another host to the NFS client's writeback (up to
 * dirty_expire_centisecs, 30 s by default): that is not damage, so it gets a minute, and the report says what it
 * may also be (a crash of the writer's host loses records that were never synced). */
static int64_t series_patience_ms(const eng *db)
{
    return db->writer_nofsync ? MAX(60000, follow_patience_ms(db)) : follow_patience_ms(db);
}

static const char *series_gap_why(const eng *db)
{
    return db->writer_nofsync ? "SERIES does not show it yet: the writer runs without fsync, so its records may still "
                                "be on their way, or a crash of its host lost them"
                              : "SERIES is damaged (restore it from a backup or snapshot)";
}

/* ------------------------------------------------------------- writer */

/* A failure fails the engine: the file may be torn, and followers would see
 * no further version. */
int manifest_publish(eng *db)
{
    if (db->opt.read_only)
        return 0;
    if (eng_check(db))
        return TSDB_ERR_IO;
    pthread_mutex_lock(&db->manifest_lock);
    pthread_mutex_lock(&db->lock);
    size_t cap = 256 + db->nparts * 112, len = 0;
    char *buf = eng_test_fails(db, TF_MANIFEST) ? NULL : malloc(cap);
    if (!buf) {
        pthread_mutex_unlock(&db->lock);
        pthread_mutex_unlock(&db->manifest_lock);
        return TSDB_ERR_NOMEM;
    }
    /* wal_active is the segment being written: a replica's too, which writes the leader's WAL with wal_enabled off
     * (a reader that took wal_flushed there would see the rows of its parts only). wal_seq is read under buf_lock: a
     * writer's rotation (mt_flush) sets it under db->lock and buf_lock, a replica's (replica_append, replica_cut)
     * under rp->mu and buf_lock, the edge its fno_next already takes; buf_lock is the innermost of the three, so this
     * db->lock > buf_lock is in the order. The reads follow each other under manifest_lock, so the last MANIFEST
     * written names the newest segment (after a rotation that is the appender's own publish). */
    pthread_mutex_lock(&db->buf_lock); /* after db->lock in the order */
    uint64_t fno_next = db->fno_next;
    uint64_t wal_active = db->wal_enabled || db->rp ? db->wal_seq : db->wal_flushed;
    pthread_mutex_unlock(&db->buf_lock);
    /* planted with the unlocked write of replica_append, as main had it (test_replica). Only that write is what TSan
     * can catch: this read follows the unlock by a few instructions, so a rotation's locked write orders after it
     * unless it lands in that window, and a mutant of the read alone passed 5 of 5 runs (no test of the read side) */
    if (eng_test_mutant == MUT_REPLICA_WALSEQ_UNLOCKED)
        wal_active = db->wal_enabled || db->rp ? db->wal_seq : db->wal_flushed;
    int r = snprintf(buf + len, cap - len,
                     "tsdb-manifest %d\nversion %" PRIu64 "\nseries %u\nwal_flushed %" PRIu64
                     "\nwal_active %" PRIu64 "\nfsync %d\nstates %u\nfno_next %" PRIu64 "\nparts %zu\n",
                     FORMAT_VERSION, ++db->manifest_version, atomic_load(&db->series.count), db->wal_flushed,
                     wal_active, db->opt.fsync ? 1 : 0,
                     atomic_load(&db->states.count), fno_next, db->nparts);
    if (r > 0)
        len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    for (size_t i = 0; i < db->nparts && len + 1 < cap; i++) {
        r = snprintf(buf + len, cap - len, "%s\n", db->parts[i]->name);
        if (r > 0)
            len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    }
    pthread_mutex_unlock(&db->lock);
    if (len + 1 < cap) {
        r = snprintf(buf + len, cap - len, "checksum %016" PRIx64 "\n", xxh64(buf, len, 0));
        if (r > 0)
            len += (size_t)r < cap - len ? (size_t)r : cap - len - 1;
    }

    /* in place, never renamed: see the comment at the top */
    int rc = 0;
    int fd = openat(db->dirfd, MANIFEST_FILE, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    int err = 0;
    ssize_t wr = fd < 0 ? -1 : pwrite(fd, buf, len, 0);
    if (wr != (ssize_t)len || ftruncate(fd, (off_t)len) != 0) {
        rc = TSDB_ERR_IO;
        err = wr >= 0 && wr != (ssize_t)len ? ENOSPC : errno;
    }
    if (fd >= 0 && close(fd) != 0 && !rc) { /* on NFS, close sends the data to the server */
        rc = TSDB_ERR_IO;
        err = errno;
    }
    free(buf);
    if (rc)
        eng_fail(db, "MANIFEST rewrite", err);
    pthread_mutex_unlock(&db->manifest_lock);
    return rc;
}

int manifest_publish_done(eng *db)
{
    int rc = manifest_publish(db);
    return rc == TSDB_ERR_NOMEM && eng_test_mutant != MUT_MANIFEST_RC ? 0 : rc;
}

int graveyard_add(eng *db, const char *name, int kind, int64_t deadline)
{
    if (db->ngraveyard == db->graveyard_cap) {
        size_t cap = db->graveyard_cap ? db->graveyard_cap * 2 : 64;
        graveyard_entry *g = realloc(db->graveyard, cap * sizeof *g);
        if (!g)
            return TSDB_ERR_NOMEM;
        db->graveyard = g;
        db->graveyard_cap = cap;
    }
    graveyard_entry *e = &db->graveyard[db->ngraveyard++];
    snprintf(e->name, sizeof e->name, "%s", name);
    e->deadline = deadline;
    e->kind = (uint8_t)kind;
    return 0;
}

/* Takes p out of service. It stays readable under its retired name until its
 * lifetime has passed, for followers that still use it. Caller holds db->lock. */
void db_retire_locked(eng *db, part *p)
{
    char retired[sizeof p->name + sizeof RETIRED_PREFIX];
    snprintf(retired, sizeof retired, RETIRED_PREFIX "%s", p->name);
    if (p->dropped) /* no merged part covers its rows: see cls_dropped */
        cls_dropped_note(db, p);
    if (renameat(db->dirfd, p->name, db->dirfd, retired) != 0) {
        /* still listed after a reopen: a dropped part would come back */
        eng_fail(db, "rename of a replaced part to retired_", errno);
    } else {
        if (p->ec)
            ecgc_retire_locked(db, p); /* R7: retired_<name>.ec; its object goes with it (r7-gc) */
        if (db->opt.obsolete_part_lifetime_s <= 0) {
            /* The name goes at once, even where a query still maps the file: a crash while that reference is held
             * must not list a dropped part again (nothing covers it). The file itself is deleted when the last
             * reference goes, under its retired name, which an open never lists. */
            p->retired = true;
            atomic_store(&p->obsolete, true);
        } else {
            /* an unrecorded one (out of memory) is collected at the next open */
            (void)graveyard_add(db, retired, p->ec ? GY_EC : GY_PART,
                                mono_ms() + (int64_t)db->opt.obsolete_part_lifetime_s * 1000);
        }
    }
    db_parts_remove_locked(db, p);
}

/* Takes a part that was named but never listed (a merge output whose sources were dropped meanwhile) out of
 * service: renamed to retired_<name> and the directory synced, so no crash lists it again; the last reference
 * deletes it. Caller holds db->lock. */
void db_retire_unlisted_locked(eng *db, part *p)
{
    char retired[sizeof p->name + sizeof RETIRED_PREFIX];
    snprintf(retired, sizeof retired, RETIRED_PREFIX "%s", p->name);
    if (renameat(db->dirfd, p->name, db->dirfd, retired) != 0) {
        eng_fail(db, "rename of an unlisted part to retired_", errno);
    } else {
        p->retired = true;
        eng_sync_dir(db, "fsync of the directory after retiring an unlisted part"); /* fail-stop inside */
    }
}

/* Deletes retired parts whose lifetime is over (or all of them). The lifetime runs on the monotonic clock: a step of
 * the wall clock must not delete a part early that a follower on another host still reads (docs/ha.md, B6). */
void graveyard_purge(eng *db, bool all)
{
    if (eng_check(db) || (!db->fno_ready && eng_test_mutant != MUT_FLOOR_EARLYPURGE))
        return; /* a failed engine writes nothing more; the next open collects them. Nor does one whose open was refused
                 * before it had its numbers: the names here may be all that tells which are used (src/fno.c) */
    int64_t now = mono_ms();
    pthread_mutex_lock(&db->lock);
    size_t kept = 0;
    for (size_t i = 0; i < db->ngraveyard; i++) {
        graveyard_entry *e = &db->graveyard[i];
        bool done;
        if (e->kind == GY_EC) /* R7: a retired .ec part (r7-gc) */
            done = ecgc_purge_entry(db, e, all, now);
        else if (e->kind == GY_SETTLED) /* R7: a settle's source (r7-keep) */
            done = eckeep_purge_entry(db, e, all, now);
        else if ((done = all || e->deadline <= now))
            unlinkat(db->dirfd, e->name, 0);
        if (!done)
            db->graveyard[kept++] = *e;
    }
    if (kept != db->ngraveyard)
        jr_commit(db, JR_PURGE, NULL);
    db->ngraveyard = kept;
    pthread_mutex_unlock(&db->lock);
}

/* ------------------------------------------------------------ follower */

typedef struct manifest {
    uint64_t version, wal_flushed, wal_active;
    uint64_t check; /* over the whole text: a new writer counts its versions from 1 again */
    uint32_t series, states; /* records of SERIES and STATES when it was written (synced ones, unless nofsync) */
    bool has_states;
    bool nofsync; /* the writer runs without fsync: its files may reach another host in any order */
    char **parts;
    size_t nparts;
    char *text;
} manifest;

static void manifest_free(manifest *m)
{
    free(m->parts);
    free(m->text);
    memset(m, 0, sizeof *m);
}

/* TSDB_ERR_NOTFOUND: no MANIFEST; TSDB_ERR_CORRUPT: torn or damaged, retry later. */
static int manifest_read(eng *db, manifest *m)
{
    memset(m, 0, sizeof *m);
    int fd = openat(db->dirfd, MANIFEST_FILE, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return TSDB_ERR_IO;
    }
    size_t size = (size_t)st.st_size;
    m->text = malloc(size + 1);
    ssize_t got = m->text ? pread(fd, m->text, size, 0) : -1;
    close(fd);
    if (got != (ssize_t)size) {
        int rc = m->text ? TSDB_ERR_CORRUPT : TSDB_ERR_NOMEM; /* torn: rewritten as we read it */
        manifest_free(m);
        return rc;
    }
    m->text[size] = '\0';
    /* the last line is "checksum <hex>" over everything before it */
    char *ck = size > 1 ? memrchr(m->text, '\n', size - 1) : NULL;
    char *body_end = ck ? ck + 1 : m->text;
    uint64_t want;
    if (!ck || sscanf(body_end, "checksum %" SCNx64, &want) != 1 ||
        xxh64(m->text, (size_t)(body_end - m->text), 0) != want) {
        manifest_free(m);
        return TSDB_ERR_CORRUPT;
    }
    m->check = want;
    *body_end = '\0';
    int format = 0;
    size_t nparts = 0;
    char *line = m->text, *next;
    int fields = 0;
    for (; line && *line; line = next) {
        next = strchr(line, '\n');
        if (next)
            *next++ = '\0';
        if (fields < 6) {
            fields += sscanf(line, "tsdb-manifest %d", &format) == 1;
            fields += sscanf(line, "version %" SCNu64, &m->version) == 1;
            fields += sscanf(line, "series %u", &m->series) == 1;
            fields += sscanf(line, "wal_flushed %" SCNu64, &m->wal_flushed) == 1;
            fields += sscanf(line, "wal_active %" SCNu64, &m->wal_active) == 1;
            int fs;
            if (sscanf(line, "fsync %d", &fs) == 1) /* optional: a MANIFEST without it is a syncing writer's */
                m->nofsync = fs == 0;
            if (sscanf(line, "states %u", &m->states) == 1) /* optional, as fsync */
                m->has_states = true;
            if (sscanf(line, "parts %zu", &nparts) == 1) {
                /* the checksum is no authentication: a crafted count must not wrap the calloc below. Every part
                   takes a line of its own, so more parts than bytes is damage, and so is a second count */
                if (m->parts || nparts > size) {
                    manifest_free(m);
                    return TSDB_ERR_CORRUPT;
                }
                fields++;
                m->parts = calloc(nparts + 1, sizeof *m->parts);
                if (!m->parts) {
                    manifest_free(m);
                    return TSDB_ERR_NOMEM;
                }
            }
            continue;
        }
        if (m->nparts < nparts)
            m->parts[m->nparts++] = line;
    }
    if (fields != 6 || format != FORMAT_VERSION || m->nparts != nparts) {
        manifest_free(m);
        return TSDB_ERR_CORRUPT;
    }
    return 0;
}

int manifest_synced_counts(eng *db, uint32_t *series, uint32_t *states)
{
    manifest m;
    int rc = manifest_read(db, &m);
    if (rc == 0 && m.nofsync)
        rc = TSDB_ERR_NOTFOUND; /* its counts may include records a power loss took */
    if (rc == 0) {
        *series = m.series;
        *states = m.has_states ? m.states : 0;
    }
    manifest_free(&m);
    return rc;
}

static int cmp_part_name(const void *a, const void *b)
{
    return strcmp((*(part *const *)a)->name, (*(part *const *)b)->name);
}

static int cmp_part_order(const void *x, const void *y)
{
    const part *a = *(part *const *)x, *b = *(part *const *)y;
    if (a->partition != b->partition)
        return a->partition < b->partition ? -1 : 1;
    if (a->min_block != b->min_block)
        return a->min_block < b->min_block ? -1 : 1;
    return (a->max_block < b->max_block) - (a->max_block > b->max_block);
}

/* Planted mutations for tests/test_replica.c (0 = none, 1 = old sequential tail walk, 2 = one tail past 2^40) and
 * tests/test_tier.c (3 = rosettledfallback: a listed .part is not looked for under settled_; 4 = roemptyview: a listed
 * part under no name is taken for a newer MANIFEST to come, for as long as it lasts, and an open returns with no view;
 * 5 = rogonereset: the patience for a missing part starts again at every other name that goes missing) and
 * tests/test_relog.c (6 = readon: a segment that the writer wrote again is read on at the old offset; 7 = headguess: so
 * is one whose start cannot be read; 8 = standstill: one that held markers alone is not read from its new start; 9 =
 * sameino: one that begins with the same record is taken for the same file). */
int follow_test_mutant;
int follow_test_head_eio; /* tests/test_relog.c: so many reads of a segment's start fail */
/* tests/test_tier.c rosettle (4): called on the reader's thread at each attempt that misses a listed part, before it
 * is judged, so the test changes which part is missing between two attempts, never inside one (a toggle on a timer
 * let a slow attempt find each part at its own moment, and the open succeeded: TSan on 4 busy CPUs, 2026-12-05) */
void (*_Atomic follow_test_gone_hook)(const char *name);

/* Opens a part by the name MANIFEST lists or, when the writer renamed it after publishing that MANIFEST and before
 * publishing the next, by the name it took (the same file, the same rows): retired_ (a merge, a drop) or settled_ (a
 * settle's or a re-encode's .part source, src/ecswap.c, or a replica's own part in a cold apply, src/ecapply.c; kept
 * for keep_s past the swap). A listed .ec part's other name is retired_ (ecpart_follower_open). */
static int open_listed_part(eng *db, const char *name, part **out)
{
    if (ec_file_name(name))
        return ecpart_follower_open(db, name, out); /* R15 D13: read-only tier reads via eccache; without a tier, stops (D7) */
    int rc = part_open_as(db->dirfd, name, name, db->opt.pin_index, out);
    static const char *const other[] = {RETIRED_PREFIX, "settled_"};
    size_t nother = follow_test_mutant == 3 ? 1 : 2;
    for (size_t i = 0; rc == TSDB_ERR_NOTFOUND && i < nother; i++) {
        char alt[256];
        snprintf(alt, sizeof alt, "%s%s", other[i], name);
        rc = part_open_as(db->dirfd, alt, name, db->opt.pin_index, out);
    }
    if (rc == 0)
        (*out)->verify = db->opt.verify_checksums;
    return rc;
}

/* Reads new records of one WAL segment from an already-open fd into its memtable; closes fd. */
static int tail_segment_fd(eng *db, wal_tail *t, int fd, const char *name)
{
    struct stat st;
    if (fstat(fd, &st) != 0 || (t->off && st.st_size < WAL_HDR)) {
        close(fd);
        return 0;
    }
    /* A writer that came back from a storage outage wrote the segment again (wal_relog): the same name, another file, its
     * rows in another order and in records of another size. Read on at our offset, it could show rows we have a second time.
     * What we read stays as it is until MANIFEST, which comes with the end of that reopen, says that parts hold it.
     * A segment that held markers alone gave us no row: then the new file is read from its start. (Up to 0.13.0 such a
     * number could come back without an outage too: a writer that closed removed the segment, and the next one took its
     * number.) */
    if (t->off && follow_test_mutant != 6) {
        uint8_t head[WAL_HDR];
        ssize_t got = pread(fd, head, sizeof head, 0);
        if (follow_test_head_eio && got > 0)
            follow_test_head_eio--, got = -1, errno = EIO;
        if (got != (ssize_t)sizeof head && follow_test_mutant != 7) { /* not knowing is no reason to read on */
            fprintf(stderr, "tsdb: follower: reading the start of %s: %s\n", name, got < 0 ? strerror(errno) : "short read");
            close(fd);
            return TSDB_ERR_IO;
        }
        /* The inode too: written again in the same millisecond, a first record with the same rows is the same record. */
        if (got == (ssize_t)sizeof head &&
            (memcmp(head, t->head, sizeof head) != 0 || (st.st_ino != t->ino && follow_test_mutant != 9))) {
            if (t->m->rows || follow_test_mutant == 8) {
                close(fd);
                return 0;
            }
            t->off = t->bad_off = 0;
            t->bad_since = 0;
            t->reported = false;
        }
    }
    if ((uint64_t)st.st_size <= t->off) {
        close(fd);
        return 0;
    }
    size_t len = (size_t)((uint64_t)st.st_size - t->off);
    uint8_t *buf = malloc(len);
    ssize_t got = buf ? pread(fd, buf, len, (off_t)t->off) : -1;
    int err = errno;
    close(fd);
    if (got <= 0) {
        free(buf);
        if (!buf)
            return TSDB_ERR_NOMEM;
        if (got < 0)
            fprintf(stderr, "tsdb: follower: reading %s at offset %" PRIu64 ": %s\n", name, t->off, strerror(err));
        return got < 0 ? TSDB_ERR_IO : 0; /* an error is reported (and retried), never taken for the end */
    }
    size_t pos = 0;
    int rc = 0;
    bool reloaded = false, unknown = false, deferred_lossy = false;
    uint32_t unknown_id = 0;
    size_t n, rec;
    wal_rec wr;
    /* a record that does not check out is still being written: next poll */
    while (rc == 0 && (rec = wal_record(buf + pos, (size_t)got - pos, t->seq, t->off + pos, &wr)) != 0) {
        wal_col_rows cr = {0};
        if (wr.kind == WAL_KIND_COL) {
            rc = wal_col_decode(wr.payload, wr.n, NULL, &cr);
            if (rc == TSDB_ERR_CORRUPT && !t->reported) { /* its checks hold: a writer bug or damage, never a tail */
                fprintf(stderr, "tsdb: follower: WAL segment %s: the columnar record at offset %" PRIu64
                                " does not decode: the log is damaged; its later rows are not shown\n",
                        name, t->off + pos);
                t->reported = true;
            }
            if (rc != 0)
                break;
        }
        n = wr.kind == WAL_KIND_ROWS ? wr.n : wr.kind == WAL_KIND_COL ? cr.nrows : 0;
        const uint8_t *r0 = wr.payload, *r = r0;
        uint32_t id;
        int64_t ts;
        uint64_t slot;
        for (size_t i = 0; i < n && rc == 0 && !unknown; i++) {
            if (wr.kind == WAL_KIND_COL) {
                id = cr.ids ? cr.ids[i] : cr.cs;
            } else {
                wal_row(r, &id, &ts, &slot);
                r += WAL_ROW;
            }
            if (id >= eng_series_count(db) && !reloaded) {
                /* created after our last look; without the names the rows would be lost */
                rc = series_reload(&db->series, db->dirfd);
                if (rc == TSDB_ERR_CORRUPT)
                    rc = 0; /* the record waits, as for a name not there yet; the MANIFEST refresh reports SERIES */
                if (rc == 0)
                    rc = series_reload(&db->states, db->dirfd);
                reloaded = true;
            }
            if (rc == 0 && id >= eng_series_count(db)) {
                /* Not in SERIES read after this record: its record was synced before the id was handed out, so
                 * SERIES is damaged, unless this poll reloaded it already for an earlier record or NFS shows it
                 * late. The record and those after it wait (next poll reads SERIES again); never dropped. */
                unknown = true;
                unknown_id = id;
            }
        }
        if (rc || unknown) {
            wal_col_rows_free(&cr);
            break;
        }
        /* F1/F7: reload LOSSY create & coarser records BEFORE new WAL tail rows become visible so followers
         * never serve newly created or coarser-rounded rows with error bound 0 (finer entries wait for MANIFEST). */
        if (n > 0) {
            int lrc = lossy_reload_nonfiner(db);
            if (lrc != 0) {
                wal_col_rows_free(&cr);
                rc = lrc;
                break;
            }
            /* If this record touches a series whose finer LOSSY record is deferred waiting for MANIFEST, hold
             * the WAL record back until follow_refresh installs the new view and finer entry together. */
            if (lossy_has_deferred(db)) {
                r = r0;
                for (size_t i = 0; i < n; i++) {
                    if (wr.kind == WAL_KIND_COL) {
                        id = cr.ids ? cr.ids[i] : cr.cs;
                    } else {
                        wal_row(r, &id, &ts, &slot);
                        r += WAL_ROW;
                    }
                    if (lossy_series_deferred(db, id)) {
                        deferred_lossy = true;
                        break;
                    }
                }
                if (deferred_lossy) {
                    wal_col_rows_free(&cr);
                    break;
                }
            }
        }
        /* A record holds whole inserts (the writer appends an insert to the WAL
         * buffer in one step, and writes what it took of it as one record): its
         * rows become visible together, so queries never see part of an insert. */
        pthread_mutex_lock(&db->buf_lock);
        uint64_t base = atomic_load_explicit(&db->tail_lsn, memory_order_relaxed);
        uint64_t added = 0;
        if (wr.kind == WAL_KIND_COL) {
            for (size_t i = 0; i < n && rc == 0; i++) {
                id = cr.ids ? cr.ids[i] : cr.cs;
                ts = cr.ts[i];
                slot = slot_get(cr.vals, cr.w, i);
                if (id < eng_series_count(db)) {
                    rc = mt_add(t->m, NULL, id, &ts, &slot, 8, 1, base + added + 1, -1);
                    if (rc == 0)
                        added++;
                }
            }
        } else {
            r = r0;
            for (size_t i = 0; i < n && rc == 0; i++, r += WAL_ROW) {
                wal_row(r, &id, &ts, &slot);
                if (id < eng_series_count(db)) {
                    rc = mt_add(t->m, NULL, id, &ts, &slot, 8, 1, base + added + 1, -1);
                    if (rc == 0)
                        added++;
                }
            }
        }
        if (rc == 0 && added)
            atomic_store_explicit(&db->tail_lsn, base + added, memory_order_release);
        pthread_mutex_unlock(&db->buf_lock);
        wal_col_rows_free(&cr);
        pos += rec;
    }
    /* A bad record with a valid one after it is damage, unless the writer's
     * appends reach us out of order (NFS): reported once it outlasts that.
     * So is a record of a series SERIES still lacks. */
    if (rc == 0 && !deferred_lossy && pos < (size_t)got &&
        (unknown || wal_valid_after(buf, (size_t)got, pos, t->seq, t->off))) {
        int64_t now = mono_ms();
        if (t->bad_off != t->off + pos || !t->bad_since) {
            t->bad_off = t->off + pos;
            t->bad_since = now;
        } else if (now - t->bad_since >= (unknown ? series_patience_ms(db) : follow_patience_ms(db))) {
            if (!t->reported && unknown)
                fprintf(stderr, "tsdb: follower: WAL segment %s names series %" PRIu32 " at offset %" PRIu64
                                ", but SERIES has only %" PRIu32 ": %s; its later rows are not shown\n",
                        name, unknown_id, t->bad_off, eng_series_count(db), series_gap_why(db));
            else if (!t->reported)
                fprintf(stderr, "tsdb: follower: WAL segment %s is damaged at offset %" PRIu64
                                ", before valid records; its later rows are not shown\n", name, t->bad_off);
            t->reported = true;
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (t->off == 0 && pos) {
        memcpy(t->head, buf, sizeof t->head);
        t->ino = st.st_ino;
    }
    t->off += pos;
    free(buf);
    return rc;
}

/* Reads new records of one WAL segment into its memtable. */
static int tail_segment(eng *db, wal_tail *t)
{
    char name[64];
    wal_name(name, sizeof name, t->seq);
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC); /* reopened: revalidates the size on NFS */
    if (fd < 0) {
        if (errno == ENOENT || errno == ESTALE)
            return 0; /* not created yet, or already flushed and deleted: the manifest catches up */
        fprintf(stderr, "tsdb: follower: opening %s: %s\n", name, strerror(errno));
        return TSDB_ERR_IO;
    }
    return tail_segment_fd(db, t, fd, name);
}

/* Tails one WAL segment into db->tails (kept oldest-first by seq). When skip_missing is true, a segment that does not
 * exist (not created yet, or unlinked mid-scan on NFS) is skipped without failing or taking a MAX_TAILS slot. If all
 * MAX_TAILS slots are already in use and the segment actually exists on disk, fails with TSDB_ERR_IO instead of
 * silently dropping rows. */
static int follow_tail_one(eng *db, uint64_t seq, bool skip_missing)
{
    wal_tail *t = NULL;
    for (size_t i = 0; i < db->ntails; i++)
        if (db->tails[i].seq == seq)
            t = &db->tails[i];
    if (t)
        return tail_segment(db, t);
    char name[64];
    wal_name(name, sizeof name, seq);
    int fd = -1;
    if (skip_missing || db->ntails == MAX_TAILS) {
        fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd < 0) {
            if (errno == ENOENT || errno == ESTALE)
                return 0; /* not created yet, or unlinked mid-scan: never fail, never waste a tail slot */
            fprintf(stderr, "tsdb: follower: opening %s: %s\n", name, strerror(errno));
            return TSDB_ERR_IO;
        }
        if (db->ntails == MAX_TAILS) {
            close(fd);
            fprintf(stderr, "tsdb: follower: %s has more than %d unflushed WAL segments (cannot open %s)\n",
                    db->dir ? db->dir : "(dir)", MAX_TAILS, name);
            return TSDB_ERR_IO;
        }
    }
    memtable *mt = mt_new(seq);
    if (!mt) {
        if (fd >= 0)
            close(fd);
        return TSDB_ERR_NOMEM;
    }
    pthread_mutex_lock(&db->lock);
    pthread_mutex_lock(&db->buf_lock);
    size_t pos = db->ntails;
    while (pos > 0 && db->tails[pos - 1].seq > seq)
        pos--;
    if (pos < db->ntails)
        memmove(&db->tails[pos + 1], &db->tails[pos], (db->ntails - pos) * sizeof db->tails[0]);
    db->ntails++;
    t = &db->tails[pos];
    *t = (wal_tail){.seq = seq, .m = mt};
    pthread_mutex_unlock(&db->buf_lock);
    pthread_mutex_unlock(&db->lock);
    return fd >= 0 ? tail_segment_fd(db, t, fd, name) : tail_segment(db, t);
}

static int cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static int u64_push(uint64_t **arr, size_t *n, size_t *cap, uint64_t v)
{
    if (*n == *cap) {
        size_t nc = *cap ? *cap * 2 : 16;
        uint64_t *p = realloc(*arr, nc * sizeof *p);
        if (!p)
            return TSDB_ERR_NOMEM;
        *arr = p;
        *cap = nc;
    }
    (*arr)[(*n)++] = v;
    return 0;
}

/* Lists existing wal_<seq>.log files with lo < seq <= hi, sorted ascending and deduplicated. Also includes already-open
 * tails in (lo, hi] and hi itself so a segment just created on NFS is still probed by name (lookupcache=positive). */
static int follow_scan_wal(eng *db, uint64_t lo, uint64_t hi, uint64_t **out, size_t *nout)
{
    *out = NULL;
    *nout = 0;
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    uint64_t *seqs = NULL;
    size_t n = 0, cap = 0;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t seq;
        int consumed = 0;
        if (!wal_file_name(e->d_name) || sscanf(e->d_name, "wal_%" SCNx64 ".log%n", &seq, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        if (seq <= lo || seq > hi)
            continue;
        if ((rc = u64_push(&seqs, &n, &cap, seq)) != 0)
            break;
    }
    if (rc == 0 && errno != 0)
        rc = TSDB_ERR_IO;
    closedir(d);
    for (size_t i = 0; rc == 0 && i < db->ntails; i++)
        if (db->tails[i].seq > lo && db->tails[i].seq <= hi)
            rc = u64_push(&seqs, &n, &cap, db->tails[i].seq);
    if (rc == 0)
        rc = u64_push(&seqs, &n, &cap, hi);
    if (rc != 0) {
        free(seqs);
        return rc;
    }
    if (n > 1) {
        qsort(seqs, n, sizeof *seqs, cmp_u64);
        size_t w = 1;
        for (size_t i = 1; i < n; i++)
            if (seqs[i] != seqs[w - 1])
                seqs[w++] = seqs[i];
        n = w;
    }
    *out = seqs;
    *nout = n;
    return 0;
}

/* A refresh found SERIES with nser records where `need` should be there. Records when each count first went missing,
 * forgets the counts SERIES has reached, and sets series_gap_since to when the first record SERIES lacks (id nser)
 * went missing: the first count above nser. A count noted while the list is full is noted again later, once older
 * ones were reached, which gives it more patience, never less. */
static void series_gap_note(eng *db, uint32_t nser, uint32_t need, int64_t now)
{
    uint32_t k = 0, cap = (uint32_t)(sizeof db->sgap / sizeof db->sgap[0]);
    while (k < db->nsgap && db->sgap[k].need <= nser)
        k++;
    memmove(db->sgap, db->sgap + k, (db->nsgap - k) * sizeof db->sgap[0]);
    db->nsgap -= k;
    if (need > nser && (!db->nsgap || need > db->sgap[db->nsgap - 1].need) && db->nsgap < cap) {
        db->sgap[db->nsgap].need = need;
        db->sgap[db->nsgap].since = now;
        db->nsgap++;
    }
    db->series_gap_since = db->nsgap ? db->sgap[0].since : now;
}

/* A part MANIFEST lists is under none of its names (open_listed_part). The writer renamed it and removed it after
 * publishing that MANIFEST (a merge with obsolete_part_lifetime_s 0, a settled_ copy past keep_s): the next MANIFEST
 * does not list it, so the previous view stays (STOPPED) and the next refresh reads MANIFEST again. Listed parts
 * missing at every attempt past the patience are reported, never an empty or partial view: once, the previous view
 * kept (TSDB_ERR_CORRUPT; an open waits for it, db.c, and then fails). The patience runs from the first attempt that
 * missed a part and ends only at one that found every listed part, whichever names went missing meanwhile: a writer
 * that removes each part before this reader opens it would otherwise keep an open waiting for ever. Caller holds
 * refresh_lock. */
static int follow_part_gone(eng *db, const char *name)
{
    void (*hook)(const char *) = atomic_load(&follow_test_gone_hook);
    if (hook)
        hook(name);
    if (follow_test_mutant == 4)
        return TSDB_ERR_STOPPED; /* planted (roemptyview): taken for a newer MANIFEST, however long it lasts */
    int64_t now = mono_ms();
    bool other = strncmp(db->part_gone, name, sizeof db->part_gone - 1) != 0;
    if (!db->part_gone_since || (other && follow_test_mutant == 5)) { /* 5 = rogonereset: each name starts again */
        db->part_gone_since = now;
        db->part_gone_names = 0;
        db->part_gone_reported = false;
    }
    if (!db->part_gone_names || other) {
        db->part_gone_names++;
        snprintf(db->part_gone, sizeof db->part_gone, "%s", name);
    }
    if (now - db->part_gone_since < follow_patience_ms(db))
        return TSDB_ERR_STOPPED;
    if (!db->part_gone_reported) {
        bool ec = ec_file_name(name);
        if (db->part_gone_names == 1)
            fprintf(stderr, "tsdb: follower: part %s, which MANIFEST lists, has been missing for %" PRId64 " ms (under "
                            "that name, as " RETIRED_PREFIX "%s%s%s); keeping the previous view\n",
                    name, now - db->part_gone_since, name, ec ? "" : " and as settled_", ec ? "" : name);
        else
            fprintf(stderr, "tsdb: follower: for %" PRId64 " ms every MANIFEST read has listed a part missing under "
                            "all its names (the missing part changed %" PRIu32 " times, the last %s): the writer "
                            "removes parts before this reader can open them (obsolete_part_lifetime_s?), or they are "
                            "damaged; keeping the previous view\n",
                    now - db->part_gone_since, db->part_gone_names - 1, name);
        db->part_gone_reported = true;
        atomic_fetch_add(&db->st_broken_parts, 1);
    }
    return TSDB_ERR_CORRUPT;
}

/* An attempt found every part MANIFEST lists: whatever went missing before is over. */
static void follow_parts_found(eng *db)
{
    db->part_gone_since = 0;
    db->part_gone_names = 0;
    db->part_gone_reported = false;
    db->part_gone[0] = '\0';
}

int follow_refresh(eng *db)
{
    if (!db->opt.read_only)
        return 0;
    pthread_mutex_lock(&db->refresh_lock);
    manifest m;
    int rc = manifest_read(db, &m);
    if (rc == TSDB_ERR_CORRUPT) {
        /* caught mid-rewrite: next time, unless it stays so */
        int64_t now = mono_ms();
        if (!db->manifest_bad_since)
            db->manifest_bad_since = now;
        if (now - db->manifest_bad_since < follow_patience_ms(db))
            rc = 0;
        else if (!db->manifest_reported) { /* once, however long a refresh takes */
            db->manifest_reported = true;
            fprintf(stderr, "tsdb: follower: MANIFEST has failed its checks for %" PRId64 " ms\n",
                    now - db->manifest_bad_since);
        }
    } else if (rc == 0) {
        db->manifest_bad_since = 0;
        db->manifest_reported = false;
        db->writer_nofsync = m.nofsync;
    }
    if (rc == TSDB_ERR_NOTFOUND || rc == TSDB_ERR_CORRUPT || (rc == 0 && db->manifest_bad_since)) {
        pthread_mutex_unlock(&db->refresh_lock);
        if (rc == TSDB_ERR_CORRUPT)
            atomic_fetch_add(&db->st_follow_errors, 1);
        return rc == TSDB_ERR_CORRUPT ? rc : 0; /* no writer yet: next time */
    }
    if (rc) {
        pthread_mutex_unlock(&db->refresh_lock);
        return rc;
    }
    /* Not the version alone: every writer counts from 1 again at its open, so a writer restarted after a crash
     * publishes the versions its predecessor did, with other parts and another active WAL segment. Taken for the
     * same MANIFEST, it would keep the follower on the old segment until the new writer published once more. */
    if (m.version != db->follow_version || m.check != db->follow_check) {
        rc = series_reload(&db->series, db->dirfd);
        if (rc == TSDB_ERR_CORRUPT) {
            /* shorter than what was read, its last record read changed, or a bad record before valid ones: damage,
             * or appends reaching this host out of order; the previous view stays, reported past the patience */
            int64_t now = mono_ms();
            if (!db->series_bad_since)
                db->series_bad_since = now;
            if (now - db->series_bad_since < follow_patience_ms(db)) {
                rc = TSDB_ERR_STOPPED;
            } else if (!db->series_bad_reported) {
                db->series_bad_reported = true;
                fprintf(stderr, "tsdb: follower: SERIES has failed its checks for %" PRId64 " ms (shorter than what "
                                "was read, a record read before changed, or damaged before valid records); keeping "
                                "the previous view\n", now - db->series_bad_since);
            }
        } else {
            db->series_bad_since = 0;
            db->series_bad_reported = false;
        }
        if (rc == 0)
            rc = series_reload(&db->states, db->dirfd);
        if (rc == 0)
            rc = ret_reload(db); /* the writer publishes MANIFEST after it changes a retention */
        if (rc == 0)
            rc = cls_reload(db); /* records come before the parts that use them are listed */
        if (rc == 0)
            rc = lossy_reload_nonfiner(db); /* non-finer creates/coarser first; finer entries wait for view swap */
        /* the new part set: parts we have stay, new ones are opened */
        size_t ncur;
        part **cur = db_snapshot(db, INT64_MIN, INT64_MAX, &ncur);
        part **next = calloc(m.nparts + 1, sizeof *next);
        size_t nnext = 0;
        if (!cur || !next)
            rc = TSDB_ERR_NOMEM;
        if (rc == 0 && ncur)
            qsort(cur, ncur, sizeof *cur, cmp_part_name);
        /* SERIES was read after MANIFEST, and the writer synced every record before MANIFEST counted it and before
         * a part could name its series: fewer records, or a new part naming a series beyond them, means SERIES lost
         * records (or, without fsync, has not reached us yet). Served anyway, those series would look never made
         * and their rows gone, without a word. */
        uint32_t nser = eng_series_count(db), gap_series = 0;
        const char *gap_part = NULL;
        bool gap_count = rc == 0 && nser < m.series;
        if (gap_count)
            gap_part = MANIFEST_FILE;
        for (size_t i = 0; rc == 0 && i < m.nparts; i++) {
            part key, *kp = &key, **found = NULL;
            snprintf(key.name, sizeof key.name, "%s", m.parts[i]);
            if (ncur)
                found = bsearch(&kp, cur, ncur, sizeof *cur, cmp_part_name);
            if (found) {
                part_ref(*found);
                next[nnext++] = *found;
                continue;
            }
            part *p;
            int r = open_listed_part(db, m.parts[i], &p);
            uint32_t s;
            if (r == 0 && p->grows == db->granule_rows) {
                next[nnext++] = p;
                if (!gap_part && part_beyond_series(p, nser, &s)) {
                    gap_series = s;
                    gap_part = p->name;
                }
            } else {
                if (r == 0)
                    part_unref(p);
                if (r == TSDB_ERR_NOTFOUND) {
                    rc = follow_part_gone(db, m.parts[i]); /* gone before we opened it: newer manifest next time */
                } else if (r == 0 || r == TSDB_ERR_CORRUPT || r == TSDB_ERR_INVALID) {
                    /* the previous view stays: better older than with rows missing */
                    if (strcmp(db->broken_reported, m.parts[i]) != 0) {
                        fprintf(stderr, "tsdb: follower: part %s is broken; keeping the previous view\n", m.parts[i]);
                        snprintf(db->broken_reported, sizeof db->broken_reported, "%s", m.parts[i]);
                        atomic_fetch_add(&db->st_broken_parts, 1);
                    }
                    rc = TSDB_ERR_CORRUPT;
                } else {
                    rc = r;
                }
            }
        }
        if (rc == 0)
            follow_parts_found(db);
        if (rc == 0 && gap_part) {
            /* A syncing writer's: the previous view stays, as for a broken part; reported once the first series
             * SERIES lacks has been missing longer than the patience. A writer without fsync that creates series
             * steadily leaves a gap open in almost every MANIFEST, each record arriving with writeback: its views are
             * taken (the series SERIES shows are complete; the others' rows show once their names arrive), and a
             * record missing past the patience is reported the same way. */
            int64_t now = mono_ms();
            series_gap_note(db, nser, gap_count ? m.series : gap_series + 1, now);
            if (now - db->series_gap_since < series_patience_ms(db)) {
                rc = m.nofsync ? 0 : TSDB_ERR_STOPPED; /* next poll reads SERIES again */
            } else {
                const char *then = m.nofsync ? "serving the series it has" : "keeping the previous view";
                if (strcmp(db->broken_reported, gap_part) != 0) {
                    if (gap_count)
                        fprintf(stderr, "tsdb: follower: MANIFEST counts %" PRIu32 " series, but SERIES has only %" PRIu32
                                        " after %" PRId64 " ms: %s; %s\n",
                                m.series, nser, now - db->series_gap_since, series_gap_why(db), then);
                    else
                        fprintf(stderr, "tsdb: follower: part %s holds series %" PRIu32 ", but SERIES has only %" PRIu32
                                        " after %" PRId64 " ms: %s; %s\n",
                                gap_part, gap_series, nser, now - db->series_gap_since, series_gap_why(db), then);
                    snprintf(db->broken_reported, sizeof db->broken_reported, "%s", gap_part);
                    atomic_fetch_add(&db->st_broken_parts, 1);
                }
                /* without fsync a record can be later than any patience (dirty_expire is a minimum age, not a
                 * deadline): reported, but the views go on */
                rc = m.nofsync ? 0 : TSDB_ERR_CORRUPT;
            }
        } else if (rc == 0) {
            db->series_gap_since = 0;
            db->nsgap = 0;
        }
        if (rc == 0) {
            if (nnext)
                qsort(next, nnext, sizeof *next, cmp_part_order);
            memtable *dropped[MAX_TAILS];
            size_t ndropped = 0;
            pthread_mutex_lock(&db->lock);
            pthread_mutex_lock(&db->buf_lock);
            part **old = db->parts;
            size_t nold = db->nparts;
            db->parts = next;
            db->nparts = nnext;
            db->parts_cap = m.nparts + 1;
            /* segments now held by parts leave in the same step */
            size_t kept = 0;
            for (size_t i = 0; i < db->ntails; i++) {
                if (db->tails[i].seq <= m.wal_flushed)
                    dropped[ndropped++] = db->tails[i].m;
                else
                    db->tails[kept++] = db->tails[i];
            }
            db->ntails = kept;
            db->follow_flushed = m.wal_flushed;
            db->follow_active = m.wal_active;
            pthread_mutex_unlock(&db->buf_lock);
            pthread_mutex_unlock(&db->lock);
            stats_list_swapped(db); /* no per-part events for a swapped list: the sweeper diffs it with its records */
            /* Install finer LOSSY entries only after the new part view is in place so no query ever pairs
             * the old view with tighter bounds; keep follow_version unchanged on error so the next poll retries. */
            int lrc = lossy_reload(db);
            if (lrc == 0) {
                pthread_mutex_lock(&db->lock);
                db->follow_version = m.version;
                db->follow_check = m.check;
                pthread_mutex_unlock(&db->lock);
            } else {
                rc = lrc;
            }
            for (size_t i = 0; i < nold; i++)
                part_unref(old[i]);
            free(old);
            for (size_t i = 0; i < ndropped; i++)
                mt_unref(dropped[i]);
            next = NULL;
        } else {
            for (size_t i = 0; i < nnext; i++)
                part_unref(next[i]);
        }
        free(next);
        db_release(cur, ncur);
    }
    manifest_free(&m);
    if (rc == TSDB_ERR_STOPPED)
        rc = 0;

    /* rows of the segments the writer has not flushed yet */
    if (rc == 0 && db->follow_flushed < db->follow_active) {
        if (follow_test_mutant == 1) { /* planted (roseqtails): the old sequential walk across a gap */
            for (uint64_t seq = db->follow_flushed + 1; rc == 0 && seq <= db->follow_active && seq; seq++) {
                bool have = false;
                for (size_t i = 0; i < db->ntails; i++)
                    have |= db->tails[i].seq == seq;
                if (!have && db->ntails == MAX_TAILS)
                    break;
                rc = follow_tail_one(db, seq, false);
            }
        } else if (db->follow_active - db->follow_flushed <= MAX_TAILS) {
            /* fast path: at most MAX_TAILS numbers between the bounds, no directory scan needed */
            for (uint64_t seq = db->follow_flushed + 1; rc == 0 && seq <= db->follow_active && seq; seq++) {
                rc = follow_tail_one(db, seq, true);
                if (follow_test_mutant == 2 && db->follow_active >= ((uint64_t)1 << 40) && db->ntails >= 1)
                    break;
            }
        } else {
            /* a gap wider than MAX_TAILS (such as a replica's 2^40 epoch jump): walk only segments that exist */
            uint64_t *seqs = NULL;
            size_t nseqs = 0;
            rc = follow_scan_wal(db, db->follow_flushed, db->follow_active, &seqs, &nseqs);
            for (size_t i = 0; rc == 0 && i < nseqs; i++) {
                rc = follow_tail_one(db, seqs[i], true);
                if (follow_test_mutant == 2 && db->follow_active >= ((uint64_t)1 << 40) && db->ntails >= 1)
                    break;
            }
            free(seqs);
        }
    }
    pthread_mutex_unlock(&db->refresh_lock);
    if (rc)
        atomic_fetch_add(&db->st_follow_errors, 1);
    else
        atomic_store(&db->follow_ok_ms, eng_mono_ms());
    return rc;
}

int eng_refresh(eng *db) { return follow_refresh(db); }

/* A follower's series names and non-finer LOSSY entries (F1/F7: every SERIES reload also reads LOSSY create
 * and coarser records so a newly created lossy series never reads as exact; finer changes wait for MANIFEST). */
int eng_series_reload(eng *db)
{
    int rc = series_reload(&db->series, db->dirfd);
    if (rc == 0)
        rc = lossy_reload_nonfiner(db);
    return rc;
}

void *follower_main(void *arg)
{
    eng *db = arg;
    int ms = db->opt.refresh_ms > 0 ? db->opt.refresh_ms : 100, last = 0;
    tsdb_thread_name("tsdb-follow");
    pthread_mutex_lock(&db->buf_lock);
    while (!db->follower_stop) {
        tsdb_cond_timedwait_ms(&db->flush_cv, &db->buf_lock, ms);
        if (db->follower_stop)
            break;
        pthread_mutex_unlock(&db->buf_lock);
        int rc = follow_refresh(db);
        if (rc && rc != last)
            fprintf(stderr, "tsdb: refresh: %s\n", tsdb_strerror(rc)); /* each new error once: polled often */
        last = rc;
        pthread_mutex_lock(&db->buf_lock);
    }
    pthread_mutex_unlock(&db->buf_lock);
    return NULL;
}
