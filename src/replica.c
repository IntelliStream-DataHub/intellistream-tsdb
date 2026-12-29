/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The engine as a replica of a cluster volume (docs/design-cluster.md 4, 5, 8.2; header: replica.h).
 *
 * The log is the leader's WAL, byte for byte: the records arrive with the segment and offset they have at the leader
 * (their checks bind them to both), are written to the same segment name at the same offset and made durable, and are
 * applied only up to the commit point the driver gives. Applying is one path for the live apply and for the replay at
 * open: it reads the records from the segment files (the page cache has what was just written) from a cursor
 * (apply_seq, apply_off) and puts their rows into the memtable of their segment. A memtable is one leader segment's:
 * when the cursor passes the end of a segment the memtable is sealed (moved to db->flushing) and a new one starts, so a
 * part's wal_seq and the rule "a segment is replayed only into partitions without a part from it" keep their meaning.
 * Only sealed memtables flush (every record of their segment is applied: parts never hold uncommitted rows), and a
 * segment is unlinked only at or below the commit floor the driver has saved durably (8.3).
 *
 * Nothing here assigns an fno. db->fno_next is the log end + 1; db->wal_fd, wal_seq and wal_off are the segment being
 * written, so a promotion (a later step) turns the same fields into a writer's. wal_seq and fno_next change under rp->mu
 * and buf_lock: manifest_publish, on any thread (the flusher, merges), reads them under buf_lock for MANIFEST.
 *
 * Locks: rp->apply_mu (one applier: held across replica_apply) > rp->stage_mu (one replica_stage, and a COMMIT's
 * reads of its staged files) > rp->mu (log, cursor, memtable switching) > flush_lock > db->lock > buf_lock; segs_mu and
 * unl_mu are leaves (the flusher takes flush_lock and then needs the segment list and the unlink list, so those must
 * not sit under rp->mu). The apply holds rp->mu while it reads and applies records, but lets go of it for the slow
 * work of a marker (a COMMIT's flush and the reads of its files, a DROP's flush, a CLASS record's purge): appends,
 * syncs and the ends the driver acknowledges by do not wait for that (R2 REVIEW M1). What it did meanwhile is kept only
 * when no cut came in between (cut_gen); else it is dropped and the record read again from the cursor. Between records
 * it lets go of rp->mu whenever another thread waits for it (mu_want, rp_lock), so a long run of row records does not
 * hold the ACKs back either; one record is applied whole. replica_promote takes apply_mu, so it never sees an apply half
 * way. The log end, the durable end and the applied end are atomics, read without any lock.
 *
 * Not in this step: rebuild and catch-up (R4), the network (R3). Marker records are carried in the log and counted,
 * and applied by apply_marker (later steps add the types).
 */
#include "replica.h"
#include "feedslot.h"
#include "marker.h"
#include "ecapply.h"
#include "eccold.h"
#include "ecdigest.h"
#include "ecgcmk.h"
#include "ecsalvage.h"
#include "ecunsettle.h"
#include "ppos.h"
#include "replfile.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct rseg {
    uint64_t seq;
    uint64_t first; /* the first number of its first record, 0: no record */
    uint64_t len;   /* its valid bytes */
} rseg;

/* The RSTATE file: which COMMIT, DROP and COLD markers are carried out already. A replica writes it as it applies them,
 * a leader as it publishes its own (jr_precommit, jr_commit, leader_rs_drop, jr_cold_precommit, jr_cold_commit), so a
 * deposed leader reopened as a replica skips its own published markers instead of applying them again
 * (design-cluster.md 6.3). A COLD's swap allocates no block numbers, so its `doing` names the marker's key and the
 * recovery asks what is listed (ecapply_cold_decide) instead of looking for a block. */
struct rstate {
    uint64_t done; /* the last position of the last COMMIT, DROP or COLD applied */
    uint64_t doing_pos, doing_b0, doing_n; /* a COMMIT being published: its position, first block, parts (0: none). Only
                                            * rs_settle_doing, at the open, may ask what became of it */
    struct rdrop {
        uint64_t pos;  /* the DROP's position */
        int64_t until; /* dropped_before */
    } *drops;
    size_t ndrops;
    uint64_t kept; /* the wal_ segments up to this seq hold no row outside the parts: a writer's open neither replays nor
                    * removes them (a leader's flushed segments kept for its replicas, a promoted replica's) */
    uint64_t cold_pos; /* a COLD being carried out: its last position (0: none), and its partition key */
    int64_t cold_key;
};

struct replica {
    pthread_mutex_t apply_mu; /* one replica_apply at a time (outermost) */
    atomic_uint mu_want;      /* threads other than the applier waiting for mu (rp_lock): the applier steps aside */
    pthread_mutex_t mu;
    pthread_mutex_t segs_mu;
    pthread_mutex_t unl_mu;
    pthread_mutex_t stage_mu; /* one replica_stage at a time (outermost: taken before mu, held across the file's I/O) */
    rseg *segs; /* the wal_ segments present, ascending by seq (segs_mu) */
    size_t nsegs, capsegs;
    /* the apply cursor: the next record to apply is at apply_off of segment apply_seq (0: before the first segment) */
    uint64_t apply_seq, apply_off;
    _Atomic uint64_t apply_next; /* the next position to apply (written under mu, read anywhere) */
    uint64_t act_seq;    /* the segment the active memtable holds (0: none yet) */
    uint64_t sealed_seq; /* the highest segment whose memtable was sealed: records of it or below are refused */
    uint64_t synced_next;          /* positions below this have been fdatasynced in the WAL (mu; before hold_cap) */
    _Atomic uint64_t durable_next; /* positions below this are durable (written under mu, read anywhere) */
    _Atomic uint64_t log_next;     /* db->fno_next, for readers without a lock (written under mu) */
    uint64_t cut_gen, last_cut_next;
    uint64_t epoch, epoch_pos; /* the newest EPOCH marker applied (0: none): its epoch and position */
    _Atomic uint64_t floor_saved;
    _Atomic int64_t now_ms; /* the replicated retention clock: the newest commit_ms / NOW applied, never the wall clock */
    struct unlseg {
        uint64_t seq, fno_end, bytes, ms; /* ms: CLOCK_MONOTONIC when it was flushed (or found at the open) */
    } *unl; /* flushed segments not yet unlinked, ascending (unl_mu) */
    size_t nunl, capunl;
    /* the retention caps (replica_keep_cap; design-cluster.md 8.3): unset, a segment goes once the floor passes it */
    _Atomic bool keep_set;
    _Atomic uint64_t keep_bytes, keep_ms;
    int rfd; /* the segment the cursor reads (-1: none) */
    uint64_t rfd_seq;
    uint8_t *rbuf;
    size_t rcap;
    uint64_t rbuf_seq, rbuf_off; /* segment and offset currently cached in rbuf (rbuf_len == 0: empty) */
    size_t rbuf_len;
    uint64_t apply_reads; /* pread() calls made by rp_read_at since open (rp->mu; replica_test_apply_reads) */
    /* the sender's cursor (replica_read): where the last read ended */
    uint64_t rd_seq, rd_off, rd_next;
    /* files the leader shipped for its COMMIT markers (replica_stage), and the COMMIT markers appended and not yet
     * applied: a marker's positions are not durable here until every file it names is staged (hold_cap) */
    struct rstg {
        uint64_t key, size, xxh;
    } *stg;
    size_t nstg, capstg;
    struct rcm {
        uint64_t first, last;
        uint32_t nf;
        struct rcf {
            uint64_t key, size, xxh;
            char name[64];
        } *f;
    } *cm; /* ascending by first */
    size_t ncm, capcm;
    struct rstate rs; /* the RSTATE file */
    uint64_t mk_seq;  /* the segment of the marker being applied (the applier's: replica_flush_through) */
    /* RSTATE's `kept` (D17): the flushed segments not yet named there, ascending (unl_mu; replica_flushed adds, kept_save
     * names the newest the saved floor covers), and what the file holds: the replay start is told from those alone */
    struct kseg {
        uint64_t seq, fno_end;
    } *kq;
    size_t nkq, capkq;
    _Atomic uint64_t kept_saved; /* RSTATE's `kept` as last saved (or loaded at the open) */
    uint64_t napplied;           /* records applied since the open (rp->mu; replica_test_napplied) */
    uint64_t open_first;         /* the first position the open's cursor read (replica_test_open_first) */
    ZSTD_DCtx *wal_dctx;         /* reusable ZSTD context for decoding WAL_KIND_COL records */
};

/* The position of the COMMIT whose parts this thread commits (apply_commit) and its engine, for jr_part_pos */
static __thread uint64_t rp_part_pos;
static __thread eng *rp_part_db;

#define RP_CHUNK ((size_t)1 << 20)
/* RP_AGAIN (src/ecapply.h): a marker's apply: a cut came while rp->mu was let go, nothing was done, read it again */

static int replica_apply_locked(eng *db, struct replica *rp, uint64_t commit);
static int rs_load(eng *db, struct rstate *rs);
static int rs_save(eng *db, struct rstate *rs);
static int open_scan(eng *db, struct replica *rp);
static void kq_push(struct replica *rp, uint64_t seq, uint64_t fno_end);
static int kept_save(eng *db, struct replica *rp);
static void open_unl_parts(struct replica *rp);

void replica_now_advance(eng *db, int64_t ms)
{
    struct replica *rp = db->rp;
    int64_t cur = atomic_load_explicit(&rp->now_ms, memory_order_relaxed);
    while (ms > cur && !atomic_compare_exchange_weak(&rp->now_ms, &cur, ms)) {
    }
}

int64_t replica_now_ms(eng *db)
{
    if (eng_test_mutant == MUT_REPLICA_WALL_CLOCK) /* planted: the replica reads its own clock for retention */
        return eng_wall_ms();
    return atomic_load_explicit(&db->rp->now_ms, memory_order_relaxed);
}

static size_t rec_size(const uint8_t *h)
{
    uint32_t w = load32(h), n = w & 0x0fffffffu;
    return WAL_HDR + (size_t)n * ((w >> 28) == WAL_KIND_ROWS ? WAL_ROW : 1);
}

/* ------------------------------------------------------------ segment list */

static int segs_push(struct replica *rp, uint64_t seq, uint64_t first, uint64_t len)
{
    pthread_mutex_lock(&rp->segs_mu);
    if (rp->nsegs == rp->capsegs) {
        size_t c = rp->capsegs ? rp->capsegs * 2 : 16;
        rseg *s = realloc(rp->segs, c * sizeof *s);
        if (!s) {
            pthread_mutex_unlock(&rp->segs_mu);
            return TSDB_ERR_NOMEM;
        }
        rp->segs = s;
        rp->capsegs = c;
    }
    rp->segs[rp->nsegs++] = (rseg){seq, first, len};
    pthread_mutex_unlock(&rp->segs_mu);
    return 0;
}

/* the segment after `seq` (any seq, present or not): its entry in *out */
static bool segs_after(struct replica *rp, uint64_t seq, rseg *out)
{
    bool found = false;
    pthread_mutex_lock(&rp->segs_mu);
    for (size_t i = 0; i < rp->nsegs; i++)
        if (rp->segs[i].seq > seq) {
            *out = rp->segs[i];
            found = true;
            break;
        }
    pthread_mutex_unlock(&rp->segs_mu);
    return found;
}

static bool segs_find(struct replica *rp, uint64_t seq, rseg *out)
{
    bool found = false;
    pthread_mutex_lock(&rp->segs_mu);
    for (size_t i = 0; i < rp->nsegs; i++)
        if (rp->segs[i].seq == seq) {
            *out = rp->segs[i];
            found = true;
            break;
        }
    pthread_mutex_unlock(&rp->segs_mu);
    return found;
}

static void rfd_close(struct replica *rp)
{
    if (rp->rfd >= 0)
        close(rp->rfd);
    rp->rfd = -1;
    rp->rfd_seq = 0;
    rp->rbuf_seq = 0;
    rp->rbuf_off = 0;
    rp->rbuf_len = 0;
}

/* ------------------------------------------------------------------- open */

/* The caps for the replica the next eng_open_replica on this thread opens (the driver's, from the volume's settings):
 * its open replays and flushes the segments it finds, and they must not go by the floor alone before the driver's
 * first save sets the caps (a deposed writer reopened as a replica lost the segments a laggard needed that way) */
static __thread struct {
    bool set;
    uint64_t bytes, ms;
} keep_next;

int replica_open_log(eng *db, uint64_t floor, int (*cut_tails)(eng *))
{
    bool keep_set = keep_next.set;
    uint64_t keep_b = keep_next.bytes, keep_ms = keep_next.ms;
    keep_next.set = false; /* one open only, failed or not */
    struct replica *rp = calloc(1, sizeof *rp);
    if (!rp)
        return TSDB_ERR_NOMEM;
    pthread_mutex_init(&rp->mu, NULL);
    pthread_mutex_init(&rp->segs_mu, NULL);
    pthread_mutex_init(&rp->unl_mu, NULL);
    pthread_mutex_init(&rp->stage_mu, NULL);
    pthread_mutex_init(&rp->apply_mu, NULL);
    rp->rfd = -1;
    atomic_store(&rp->keep_bytes, keep_b);
    atomic_store(&rp->keep_ms, keep_ms);
    atomic_store(&rp->keep_set, keep_set);
    db->rp = rp; /* from here wal_check_segment lets rows name series that SERIES does not hold yet */

    wal_seg *segs = NULL;
    size_t nseg = 0, cap = 0;
    int rc = 0;
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t seq;
        int consumed = 0;
        if (!wal_file_name(e->d_name) || sscanf(e->d_name, "wal_%" SCNx64 ".log%n", &seq, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        if (nseg == cap) {
            cap = cap ? cap * 2 : 16;
            wal_seg *s = realloc(segs, cap * sizeof *s);
            if (!s) {
                closedir(d);
                free(segs);
                return TSDB_ERR_NOMEM;
            }
            segs = s;
        }
        segs[nseg].seq = seq;
        snprintf(segs[nseg].name, sizeof segs[nseg].name, "%s", e->d_name);
        nseg++;
    }
    if (errno != 0) {
        fprintf(stderr, "tsdb: reading the directory failed: %s: the open fails\n", strerror(errno));
        closedir(d);
        free(segs);
        return TSDB_ERR_IO;
    }
    closedir(d);
    if (nseg)
        qsort(segs, nseg, sizeof *segs, cmp_seg);

    uint64_t parts_seq = 0, parts_fno = 0;
    for (size_t i = 0; i < db->nparts; i++) {
        parts_seq = MAX(parts_seq, db->parts[i]->wal_seq);
        parts_fno = MAX(parts_fno, db->parts[i]->fno_hi);
    }
    /* RSTATE's `kept`: the newest segment a leader flushed (leader_rs_kept, saved before the segment can go) or a
     * promotion found flushed. It names a segment whose records are all markers, which no part's wal_seq or fno_hi
     * reaches (below). Read here as well as in the open below: the gap check needs it before anything is listed. */
    uint64_t kept_seq = 0, max_drop_pos = 0; /* 0 = no drops (log positions start at 1) */
    {
        struct rstate rs0 = {0};
        rc = rs_load(db, &rs0);
        if (rc == 0) {
            kept_seq = rs0.kept;
            for (size_t i = 0; i < rs0.ndrops; i++)
                max_drop_pos = MAX(max_drop_pos, rs0.drops[i].pos);
        }
        free(rs0.drops);
    }
    if (rc == 0)
        rc = wal_tail_true(db, segs, nseg);
    for (size_t k = 0; k < nseg && rc == 0; k++)
        rc = wal_check_segment(db, &segs[k]);
    if (rc == 0)
        rc = wal_check_order(segs, nseg, parts_seq);
    if (rc == 0)
        rc = wal_open_numbers(db, segs, nseg);
    if (rc == 0 && db->fno_torn_open) {
        /* A writer skips ahead by a belt here. A replica's numbers are the leader's: it cannot invent a bound, and a
         * wrong log end would make it ack positions it does not hold. It is rebuilt (8.1). */
        fprintf(stderr, "tsdb: %s: FNO has a damaged slot: a replica cannot tell its log end, rebuild it\n", db->dir);
        rc = TSDB_ERR_CORRUPT;
    }
    /* A gap below what the parts and the floor hold is a removal a power loss interrupted, not damage: flushed segments
     * go in batches with one directory fsync after each (unlink_due), and a file system may keep a later unlink of a
     * batch and lose an earlier one (jepsen-cluster power, 2026-11-20: a promoted replica's old segment of position 1
     * came back beside the rest of its retained log, and every later open refused the volume for good). The segments
     * before such a gap hold only rows the parts hold: they go now, before anything is listed, so the log starts after
     * the gap and a laggard below it is sent a snapshot. A gap above the parts or the floor stays damage (below).
     * "Below the parts" is either the segment numbers (the one before the segment after the gap was flushed) or, where
     * the numbers jump at a promotion (epoch << 40) and the old epoch's last number is unknown, the positions: a part
     * holds the row just before the gap's end, and a flush takes every row of the segments it seals, in segment order
     * (jepsen-cluster power, 2026-11-20: a promoted leader's flushed epoch-1 segments went in part, wal_..20000000000
     * followed the gap, and its open refused the volume for good). A marker as the gap's last record fails the positions;
 * RSTATE's `kept` then says the missing segment was flushed (jepsen-cluster power, 2026-11-20: a promoted leader's
 * first segment held only its EPOCH marker; the unlink of it and of the epoch-1 segments went in one batch, a power
 * loss kept the first and lost one of the others, and every open refused the volume for good). */
    if (rc == 0 && eng_test_mutant != MUT_REPLICA_NO_LEFTOVER_DROP) {
        size_t lo = 0;
        uint64_t prev_end = 0;
        for (size_t k = 0; k < nseg; k++) {
            if (!segs[k].fno_first)
                continue;
            if (prev_end && segs[k].fno_first > prev_end &&
                (segs[k].seq - 1 <= MAX(parts_seq, eng_test_mutant != MUT_REPLICA_GAP_NO_KEPT ? kept_seq : 0) ||
                 (parts_fno >= segs[k].fno_first - 1 && eng_test_mutant != MUT_REPLICA_GAP_BY_SEQ)) &&
                segs[k].fno_first - 1 <= floor)
                lo = k;
            prev_end = segs[k].fno_end;
        }
        for (size_t k = 0; k < lo && rc == 0; k++) {
            fprintf(stderr, "tsdb: %s: segment %s lies below a gap that the parts and the floor (%" PRIu64 ") cover: a "
                            "removal a power loss interrupted, it goes now\n", db->dir, segs[k].name, floor);
            if (unlinkat(db->dirfd, segs[k].name, 0) != 0 && errno != ENOENT)
                rc = TSDB_ERR_IO;
        }
        if (rc == 0 && lo > 0) {
            if (db->opt.fsync && tsdb_fsync(db->dirfd) != 0)
                rc = TSDB_ERR_IO;
            memmove(segs, segs + lo, (nseg - lo) * sizeof *segs);
            nseg -= lo;
        }
    }
    /* The log of a replica is contiguous (replica_append enforces it): a segment that does not start where the one before
     * it ends means a file went (damage, or a file system that reordered the unlinks of a cut), and the replica would
     * acknowledge positions it does not hold. FNO is only a bound: it never exceeds what the log and parts hold. */
    if (rc == 0) {
        uint64_t prev_end = 0, last_end = 0;
        for (size_t k = 0; k < nseg && rc == 0; k++) {
            if (!segs[k].fno_first)
                continue;
            if (prev_end && segs[k].fno_first != prev_end && eng_test_mutant != MUT_REPLICA_NO_GAP_CHECK) {
                fprintf(stderr, "tsdb: %s: segment %s starts at position %" PRIu64 ", but the segment before it ends at "
                                "%" PRIu64 ": a segment is missing, the replica's log is damaged\n",
                        db->dir, segs[k].name, segs[k].fno_first, prev_end - 1);
                rc = TSDB_ERR_CORRUPT;
            }
            prev_end = last_end = segs[k].fno_end;
        }
        if (rc == 0 && last_end && atomic_load(&db->fno_durable) > last_end) {
            fprintf(stderr, "tsdb: %s: FNO holds %" PRIu64 ", beyond the end of the log (%" PRIu64 "): the replica's log "
                            "lost records, rebuild it\n", db->dir, (uint64_t)atomic_load(&db->fno_durable), last_end - 1);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    if (rc == 0 && cut_tails)
        rc = cut_tails(db);
    /* every torn tail goes now (the checks passed): a segment's file is its valid records and nothing else */
    bool cutany = false;
    for (size_t k = 0; k < nseg && rc == 0; k++) {
        if (segs[k].end >= segs[k].len || eng_test_mutant == MUT_REPLICA_NO_TORN_CUT)
            continue;
        int fd = openat(db->dirfd, segs[k].name, O_RDWR | O_CLOEXEC);
        if (fd < 0 || ftruncate(fd, (off_t)segs[k].end) != 0 || (db->opt.fsync && tsdb_fdatasync(fd) != 0))
            rc = TSDB_ERR_IO;
        if (fd >= 0)
            close(fd);
        cutany = true;
    }
    /* A trailing empty segment (e.g. a deposed leader's mt_flush pre-opened and dir-fsynced wal_<S+1>.log before
     * syncing wal_<S>.log and crashed before writing to it, or a torn-only-record tail truncated to 0) holds no
     * records. Leaving it as db->wal_seq makes replica_append refuse the missing tail of wal_<S>.log forever. */
    uint64_t high_sealed = MAX(parts_seq, kept_seq);
    while (rc == 0 && nseg > 0 && segs[nseg - 1].end == 0 && segs[nseg - 1].seq > high_sealed) {
        if (unlinkat(db->dirfd, segs[nseg - 1].name, 0) != 0 && errno != ENOENT) {
            rc = TSDB_ERR_IO;
            break;
        }
        nseg--;
        cutany = true;
    }
    /* What is read back is the page cache's: after a process kill it holds bytes no power loss would keep. Only what
     * is synced now is durable (the driver acknowledges positions by durable_next): every segment goes to disk before
     * the open claims its positions, and the directory with it. A segment synced already costs a no-op. */
    for (size_t k = 0; k < nseg && rc == 0 && db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_OPEN_SYNC; k++) {
        if (segs[k].end == 0)
            continue;
        int fd = openat(db->dirfd, segs[k].name, O_RDWR | O_CLOEXEC);
        if (fd < 0 || tsdb_fdatasync(fd) != 0)
            rc = TSDB_ERR_IO;
        else
            atomic_fetch_add_explicit(&db->st_wal_syncs, 1, memory_order_relaxed);
        if (fd >= 0)
            close(fd);
        cutany = true;
    }
    if (rc == 0 && cutany && db->opt.fsync && tsdb_fsync(db->dirfd) != 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && eng_test_mutant == MUT_FLOOR_EARLYREADY)
        rc = fno_open_floors(db, 0); /* planted: before the checks below */
    for (size_t k = 0; k < nseg && rc == 0; k++)
        rc = segs_push(rp, segs[k].seq, segs[k].fno_first, segs[k].end);
    if (rc) {
        free(segs);
        return rc;
    }

    db->wal_seq = nseg ? segs[nseg - 1].seq : parts_seq;
    if (nseg) {
        db->wal_fd = openat(db->dirfd, segs[nseg - 1].name, O_WRONLY | O_APPEND | O_CLOEXEC);
        if (db->wal_fd < 0)
            rc = TSDB_ERR_IO;
        db->wal_off = segs[nseg - 1].end;
    }
    db->wal_open_removed = nseg ? segs[0].seq - 1 : parts_seq;
    /* segments up to parts_seq are in parts (flushes go in segment order; a large write's parts carry no segment):
     * MANIFEST says so, or a reader of the directory would take the rows of a kept segment over a later delete */
    db->wal_flushed = MAX(db->wal_open_removed, parts_seq);
    rp->synced_next = db->fno_next;
    rp->durable_next = db->fno_next; /* synced above (fsync on): the files' bytes are durable now */
    rp->log_next = db->fno_next;
    /* The segments up to RSTATE's `kept` are wholly in parts and applied (kept_save names no other): neither replayed
     * nor removed here (D17); they stay for catch-up and snapshots until the floor and the caps let them go
     * (open_unl_parts). Only those at or below the floor: a deposed leader's `kept` may name a segment that holds
     * records above it, which a new leader may still cut (the cut refuses to go below the applied end). The cursor
     * starts at the first segment above them, which holds the first position any open may replay
     * (replica_replay_start: every later open's floor is at least this one). */
    uint64_t kept_eff = kept_seq;
    size_t ck = nseg; /* the first segment the cursor reads */
    for (size_t k = 0; k < nseg; k++) {
        if (segs[k].seq > kept_seq ||
            (segs[k].fno_first && segs[k].fno_end - 1 > floor && eng_test_mutant != MUT_REPLAY_OPEN_NOFLOOR)) {
            ck = k;
            if (segs[k].seq <= kept_seq)
                kept_eff = k ? segs[k - 1].seq : MIN(kept_seq, segs[k].seq - 1);
            break;
        }
    }
    rp->sealed_seq = MAX(parts_seq, kept_eff);
    atomic_store(&rp->kept_saved, kept_eff);
    db->wal_flushed = MAX(db->wal_flushed, kept_eff); /* in parts, as MANIFEST then says */
    /* apply_drop (via replica_flush) and leader_rs_drop (via mt_flush_held before the marker) both flush every
     * segment strictly below their DROP marker before retiring parts and saving RSTATE.drops. When DROP retired
     * every part of such a segment, parts_seq falls below it, and a read-only open (follow_refresh) reading
     * MANIFEST would otherwise replay the segment and resurrect its dropped rows before the flusher catches up. */
    if (max_drop_pos && eng_test_mutant != MUT_REPLICA_OPEN_DROP_FLUSH) {
        uint64_t df = 0;
        for (size_t k = 0; k < nseg; k++) {
            if (segs[k].fno_first && segs[k].fno_end - 1 >= max_drop_pos) {
                db->wal_flushed = MAX(db->wal_flushed, df);
                break;
            }
            df = segs[k].seq;
        }
    }
    rp->apply_next = db->fno_next;
    for (size_t k = ck; k < nseg; k++)
        if (segs[k].fno_first) {
            rp->apply_next = segs[k].fno_first;
            break;
        }
    rp->open_first = rp->apply_next;
    if (ck < nseg) {
        rp->apply_seq = segs[ck].seq;
        rp->apply_off = 0;
    } else if (nseg) { /* every segment kept: the next record is in a new one */
        rp->apply_seq = segs[nseg - 1].seq;
        rp->apply_off = segs[nseg - 1].end;
    }
    free(segs);
    if (rc)
        return rc;
    db->active = mt_new(0);
    if (!db->active)
        return TSDB_ERR_NOMEM;
    atomic_store(&rp->floor_saved, floor);
    if (floor >= db->fno_next && floor > 0 && eng_test_mutant != MUT_REPLICA_NO_FLOOR_CHECK) {
        fprintf(stderr, "tsdb: %s: the commit floor %" PRIu64 " is beyond the log end %" PRIu64 ": the replica's log lost "
                        "records the floor says were applied\n", db->dir, floor, db->fno_next - 1);
        return TSDB_ERR_CORRUPT;
    }
    if ((rc = rs_load(db, &rp->rs)) == 0)
        rc = open_scan(db, rp);
    /* Invariant: a segment skipped via RSTATE.kept must never contain an unapplied COMMIT/COLD marker
     * (last > rs.done). open_scan scanned every segment on disk and entered all such markers in rp->cm; one
     * below rp->apply_next would never be replayed and a later COMMIT raising rs.done would hide it for good. */
    for (size_t i = 0; rc == 0 && i < rp->ncm && eng_test_mutant != MUT_REPLICA_OPEN_SKIP_CM; i++) {
        if (rp->cm[i].first < rp->apply_next) {
            fprintf(stderr, "tsdb: %s: RSTATE kept (%" PRIu64 ") skips unapplied COMMIT/COLD marker at %" PRIu64
                            " (done %" PRIu64 ", apply_next %" PRIu64 "): rebuild the replica\n",
                    db->dir, kept_eff, rp->cm[i].first, rp->rs.done, rp->apply_next);
            rc = TSDB_ERR_CORRUPT;
        }
    }
    /* Nothing refuses the open any more, and the apply below takes block numbers. Not the segments' numbers: those are the
     * leader's. */
    if (rc == 0)
        rc = fno_open_floors(db, 0);
    if (rc)
        return rc;
    pthread_mutex_lock(&rp->mu);
    rc = replica_apply_locked(db, rp, floor);
    if (rc == 0)
        open_unl_parts(rp);
    pthread_mutex_unlock(&rp->mu);
    return rc;
}

void replica_free(eng *db)
{
    if (db->lrs) { /* a leader's RSTATE (the leader side, below) */
        free(db->lrs->drops);
        free(db->lrs);
        db->lrs = NULL;
    }
    free(db->lf); /* the links of its COMMITs' files: they stay on disk (removed at the next attach) */
    db->lf = NULL;
    db->nlf = db->caplf = 0;
    free(db->lk); /* the leader's kept segments: they stay on disk */
    db->lk = NULL;
    db->nlk = db->caplk = 0;
    free(db->lkq);
    db->lkq = NULL;
    db->nlkq = db->caplkq = 0;
    struct replica *rp = db->rp;
    if (!rp)
        return;
    rfd_close(rp);
    free(rp->rbuf);
    free(rp->segs);
    free(rp->unl);
    free(rp->kq);
    free(rp->stg);
    for (size_t i = 0; i < rp->ncm; i++)
        free(rp->cm[i].f);
    free(rp->cm);
    free(rp->rs.drops);
    if (rp->wal_dctx)
        ZSTD_freeDCtx(rp->wal_dctx);
    pthread_mutex_destroy(&rp->mu);
    pthread_mutex_destroy(&rp->segs_mu);
    pthread_mutex_destroy(&rp->unl_mu);
    pthread_mutex_destroy(&rp->stage_mu);
    pthread_mutex_destroy(&rp->apply_mu);
    free(rp);
    db->rp = NULL;
}

/* ---------------------------------------------------------------- memtables */

/* The list's length changes under db->lock (a flush removes, the apply thread adds): read it there (tsan). */
static size_t nflushing_now(eng *db)
{
    pthread_mutex_lock(&db->lock);
    size_t n = db->nflushing;
    pthread_mutex_unlock(&db->lock);
    return n;
}

/* The active memtable must hold segment `seq`: the first record of a new segment seals the old one (all of its records
 * are applied: the cursor passed its end) and starts the next. */
static int switch_memtable(eng *db, struct replica *rp, uint64_t seq)
{
    if (rp->act_seq == seq)
        return 0;
    if (rp->act_seq == 0) { /* the placeholder of the open takes the first segment */
        pthread_mutex_lock(&db->buf_lock);
        db->active->wal_seq = seq;
        pthread_mutex_unlock(&db->buf_lock);
        rp->act_seq = seq;
        return 0;
    }
    if (nflushing_now(db) >= MAX_FLUSHING) { /* only this thread (under rp->mu) adds to the list */
        int rc = replica_flush(db);
        if (rc)
            return rc;
        if (nflushing_now(db) >= MAX_FLUSHING)
            return TSDB_ERR_IO;
    }
    memtable *nm = mt_new(seq);
    if (!nm)
        return TSDB_ERR_NOMEM;
    pthread_mutex_lock(&db->flush_lock); /* flush_waiting reads the list under flush_lock alone (tsan): add under it too */
    pthread_mutex_lock(&db->lock);
    pthread_mutex_lock(&db->buf_lock);
    memtable *m = db->active;
    db->active = nm;
    m->fno_end = rp->apply_next; /* the end of the old segment: FNO holds it before the segment goes */
    db->flushing[db->nflushing++] = m;
    pthread_cond_signal(&db->flush_cv);
    pthread_mutex_unlock(&db->buf_lock);
    pthread_mutex_unlock(&db->lock);
    pthread_mutex_unlock(&db->flush_lock);
    rp->sealed_seq = MAX(rp->sealed_seq, rp->act_seq);
    if (eng_test_mutant == MUT_REPLAY_KEPT_EARLY && rp->act_seq) { /* planted: named kept when sealed, not flushed */
        pthread_mutex_lock(&rp->unl_mu);
        kq_push(rp, rp->act_seq, m->fno_end);
        pthread_mutex_unlock(&rp->unl_mu);
    }
    rp->act_seq = seq;
    return 0;
}

int replica_flush(eng *db)
{
    pthread_mutex_lock(&db->flush_lock);
    int rc = flush_waiting(db);
    pthread_mutex_unlock(&db->flush_lock);
    return rc;
}

static uint64_t unl_now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

void replica_keep_next(uint64_t max_bytes, uint64_t max_ms)
{
    keep_next.set = true;
    keep_next.bytes = max_bytes;
    keep_next.ms = max_ms;
}

void tsdb_test_replica_drops_floor(void)
{
    eng_test_mutant = MUT_REPLICA_KEEP_FLOOR;
}

void tsdb_test_replay_start_log(void)
{
    eng_test_mutant = MUT_REPLAY_START_LOG;
}

void tsdb_test_replica_drops_files(void)
{
    eng_test_mutant = MUT_REPLICA_DROP_APPLIED_FILES;
}

void tsdb_test_replica_epoch_unstaged(void)
{
    eng_test_mutant = MUT_REPLICA_EPOCH_UNSTAGED;
}

void replica_keep_cap(eng *db, uint64_t max_bytes, uint64_t max_ms)
{
    struct replica *rp = db->rp;
    if (!rp)
        return;
    atomic_store(&rp->keep_bytes, max_bytes);
    atomic_store(&rp->keep_ms, max_ms);
    atomic_store(&rp->keep_set, true);
}

uint64_t replica_keep_excess(eng *db, uint64_t normal_bytes, uint64_t normal_ms)
{
    struct replica *rp = db->rp;
    if (!rp || (!normal_bytes && !normal_ms))
        return 0;
    uint64_t floor = atomic_load(&rp->floor_saved);
    uint64_t ex = 0;
    pthread_mutex_lock(&rp->unl_mu);
    if (rp->nunl > 0) {
        uint64_t now = unl_now_ms(), sum = 0;
        for (size_t i = rp->nunl; i-- > 0;) {
            sum += rp->unl[i].bytes;
            if ((normal_bytes && sum > normal_bytes) ||
                (normal_ms && now > rp->unl[i].ms && now - rp->unl[i].ms > normal_ms)) {
                for (size_t j = 0; j <= i; j++)
                    if (rp->unl[j].fno_end - 1 <= floor)
                        ex += rp->unl[j].bytes;
                break;
            }
        }
    }
    pthread_mutex_unlock(&rp->unl_mu);
    return ex;
}

/* The last position the caps let go (unl_mu held): counted from the newest flushed segment back, as a leader counts
 * its kept ones (lk_cap_bound), so what goes is always a prefix of unl[]; 0: none. Without caps every flushed segment
 * goes once the floor passes it, the rule before failover (a replica that never leads keeps nothing for others). */
static uint64_t unl_cap_bound(struct replica *rp)
{
    uint64_t maxb = atomic_load(&rp->keep_bytes), maxms = atomic_load(&rp->keep_ms);
    if (!atomic_load(&rp->keep_set) || (!maxb && !maxms) || eng_test_mutant == MUT_REPLICA_KEEP_FLOOR)
        return UINT64_MAX - 1; /* planted (replicadropsfloor): the floor alone again */
    uint64_t now = unl_now_ms(), sum = 0;
    for (size_t i = rp->nunl; i-- > 0;) {
        sum += rp->unl[i].bytes;
        if ((maxb && sum > maxb) || (maxms && now > rp->unl[i].ms && now - rp->unl[i].ms > maxms))
            return rp->unl[i].fno_end - 1;
    }
    return 0;
}

/* Unlinks the flushed segments whose last position is at or below the saved floor and that the retention caps let go
 * (flush_lock held). A replica keeps its sealed segments under the same caps as a leader (design-cluster.md 8.3): once
 * a failover promotes it, it is the catch-up source of every member that lags it, and a member whose next record went
 * with a segment needs a snapshot. Never past the floor: a segment above it may hold records a new leader cuts. */
static void unlink_due(eng *db)
{
    struct replica *rp = db->rp;
    uint64_t floor = atomic_load(&rp->floor_saved);
    if (eng_test_mutant == MUT_REPLICA_NO_FLOOR) /* planted: a segment goes before the floor is saved */
        floor = UINT64_MAX - 1;
    struct unlseg seqs[64];
    for (;;) {
        size_t n = 0;
        pthread_mutex_lock(&rp->unl_mu);
        uint64_t bound = MIN(floor, unl_cap_bound(rp));
        while (n < rp->nunl && n < 64 && rp->unl[n].fno_end - 1 <= bound)
            seqs[n] = rp->unl[n], n++;
        if (n > 0) { /* rp->unl is NULL while the list was never used: memmove(NULL, ...) is undefined */
            memmove(rp->unl, rp->unl + n, (rp->nunl - n) * sizeof *rp->unl);
            rp->nunl -= n;
        }
        pthread_mutex_unlock(&rp->unl_mu);
        if (n == 0)
            return;
        if (db->sess) {
            if (sess_tab_save_eng(db, db->opt.fsync) != 0) {
                /* Put segments back in front (growing rp->unl if needed); retry on next call. */
                pthread_mutex_lock(&rp->unl_mu);
                if (rp->nunl + n > rp->capunl) {
                    size_t c = (rp->nunl + n) * 2;
                    void *p = realloc(rp->unl, c * sizeof *rp->unl);
                    if (!p) {
                        pthread_mutex_unlock(&rp->unl_mu);
                        eng_fail(db, "saving SESSIONS before removing replica WAL segments", ENOMEM);
                        return;
                    }
                    rp->unl = p;
                    rp->capunl = c;
                }
                memmove(rp->unl + n, rp->unl, rp->nunl * sizeof *rp->unl);
                memcpy(rp->unl, seqs, n * sizeof *seqs);
                rp->nunl += n;
                pthread_mutex_unlock(&rp->unl_mu);
                return;
            }
        }
        size_t done = 0;
        bool feed = atomic_load(&db->feed_on);
        for (; done < n; done++) {
            if (wal_retire_name(db, seqs[done].seq, feed, NULL) != 0 && errno != ENOENT) {
                char name[64];
                wal_name(name, sizeof name, seqs[done].seq);
                fprintf(stderr, "tsdb: removing %s failed (%s): it stays until a later flush removes it\n", name,
                        strerror(errno));
                break;
            }
        }
        if (done < n) { /* put the rest back, in front */
            pthread_mutex_lock(&rp->unl_mu);
            if (rp->nunl + (n - done) > rp->capunl) {
                size_t c = (rp->nunl + n) * 2;
                void *p = realloc(rp->unl, c * sizeof *rp->unl);
                if (!p) {
                    pthread_mutex_unlock(&rp->unl_mu);
                    return; /* the segments stay on disk and are found again at the next open */
                }
                rp->unl = p;
                rp->capunl = c;
            }
            memmove(rp->unl + (n - done), rp->unl, rp->nunl * sizeof *rp->unl);
            for (size_t i = done; i < n; i++)
                rp->unl[i - done] = seqs[i]; /* due again at the next call: the bound only grows */
            rp->nunl += n - done;
            pthread_mutex_unlock(&rp->unl_mu);
        }
        if (done == 0)
            return;
        pthread_mutex_lock(&rp->segs_mu); /* forget the unlinked ones */
        size_t keep = 0;
        for (size_t i = 0; i < rp->nsegs; i++) {
            bool gone = false;
            for (size_t j = 0; j < done; j++)
                gone |= rp->segs[i].seq == seqs[j].seq;
            if (!gone)
                rp->segs[keep++] = rp->segs[i];
        }
        rp->nsegs = keep;
        pthread_mutex_unlock(&rp->segs_mu);
        pthread_mutex_lock(&db->lock);
        db->wal_removed = MAX(db->wal_removed, seqs[done - 1].seq);
        pthread_mutex_unlock(&db->lock);
        eng_sync_dir(db, "fsync of the directory after removing WAL segments"); /* fails the engine itself */
        leader_links_drop(db, seqs[done - 1].fno_end); /* the keep_ files of their markers go with them */
        if (feed)
            feed_cleaner_wake(db);
        if (done < n)
            return;
    }
}

void (*replica_test_kept_hook)(eng *db); /* tests: in kept_save, before RSTATE's save */

static void kq_push(struct replica *rp, uint64_t seq, uint64_t fno_end)
{
    if (rp->nkq == rp->capkq) {
        size_t c = rp->capkq ? rp->capkq * 2 : 16;
        void *p = realloc(rp->kq, c * sizeof *rp->kq);
        if (!p)
            return; /* not named: an open replays it (its rows are in parts), as before D17 */
        rp->kq = p;
        rp->capkq = c;
    }
    rp->kq[rp->nkq++] = (struct kseg){seq, fno_end};
}

void replica_flushed(eng *db, uint64_t seq, uint64_t fno_end)
{
    struct replica *rp = db->rp;
    pthread_mutex_lock(&rp->unl_mu);
    if (rp->nunl == rp->capunl) {
        size_t c = rp->capunl ? rp->capunl * 2 : 16;
        void *p = realloc(rp->unl, c * sizeof *rp->unl);
        if (!p) {
            pthread_mutex_unlock(&rp->unl_mu);
            return; /* the segment stays on disk; the next open finds it */
        }
        rp->unl = p;
        rp->capunl = c;
    }
    char name[64];
    struct stat st;
    wal_name(name, sizeof name, seq);
    uint64_t bytes = fstatat(db->dirfd, name, &st, 0) == 0 ? (uint64_t)st.st_size : 0; /* gone: nothing to count */
    rp->unl[rp->nunl++] = (struct unlseg){seq, fno_end, bytes, unl_now_ms()};
    if (eng_test_mutant != MUT_REPLAY_KEPT_EARLY)
        kq_push(rp, seq, fno_end); /* its rows are in parts and listed, its records applied (it was sealed) */
    pthread_mutex_unlock(&rp->unl_mu);
    unlink_due(db);
}

/* RSTATE's `kept` (D17): the newest flushed segment whose end the saved floor covers is named there, so an open
 * neither replays nor removes the segments up to it, and the replay start rises past them. Saved here, by the
 * applier (apply_mu held, as by RSTATE's other writers, and never rp->mu: appends and syncs wait for that, REVIEW F3),
 * never by the flusher that queued it: a lost save only
 * means a later open replays what it could have skipped (its rows are in parts: the replay skips them). Under the
 * floor alone: a segment above it may still be cut (it is not, being sealed, but the open checks the floor against the
 * log, and a `kept` past it would put the cursor above the floor). */
static int kept_save(eng *db, struct replica *rp)
{
    uint64_t floor = atomic_load(&rp->floor_saved), seq = 0;
    pthread_mutex_lock(&rp->unl_mu);
    size_t n = 0;
    while (n < rp->nkq && (rp->kq[n].fno_end - 1 <= floor || eng_test_mutant == MUT_REPLAY_KEPT_EARLY))
        seq = rp->kq[n++].seq;
    if (n) {
        memmove(rp->kq, rp->kq + n, (rp->nkq - n) * sizeof *rp->kq);
        rp->nkq -= n;
    }
    pthread_mutex_unlock(&rp->unl_mu);
    if (seq <= rp->rs.kept) {
        if (seq > atomic_load(&rp->kept_saved))
            atomic_store(&rp->kept_saved, seq);
        return 0;
    }
    rp->rs.kept = seq;
    if (eng_test_mutant == MUT_REPLAY_START_UNSAVED) /* planted: told before the save is durable */
        atomic_store(&rp->kept_saved, seq);
    if (replica_test_kept_hook)
        replica_test_kept_hook(db);
    int rc = rs_save(db, &rp->rs); /* fails the engine on error */
    if (rc == 0)
        atomic_store(&rp->kept_saved, seq);
    return rc;
}

/* The segments the open found wholly in parts and applied (a deposed writer's kept ones, a replica's kept under the
 * caps) go as flushed ones do (unlink_due: past the floor, under the caps), with their markers' keep_ files; the age
 * cap counts from the open. Otherwise they stayed until a promotion. rp->mu held, before any flush. */
static void open_unl_parts(struct replica *rp)
{
    struct unlseg add[64];
    size_t n = 0;
    uint64_t now = unl_now_ms(), applied = atomic_load(&rp->apply_next);
    pthread_mutex_lock(&rp->segs_mu);
    for (size_t k = 0; k + 1 < rp->nsegs && n < 64; k++) { /* never the last: it takes the appends */
        uint64_t first = rp->segs[k].first, end = rp->segs[k + 1].first; /* the log is contiguous (checked at the open) */
        if (rp->segs[k].seq > rp->sealed_seq || !first || !end || end > applied)
            break;
        add[n++] = (struct unlseg){rp->segs[k].seq, end, rp->segs[k].len, now};
    }
    pthread_mutex_unlock(&rp->segs_mu);
    pthread_mutex_lock(&rp->unl_mu);
    if (n && rp->nunl == 0 && rp->capunl < n) {
        void *p = realloc(rp->unl, n * sizeof *rp->unl);
        if (p) {
            rp->unl = p;
            rp->capunl = n;
        }
    }
    if (n && rp->nunl == 0 && rp->capunl >= n) { /* else they stay on disk until a promotion, as before */
        memcpy(rp->unl, add, n * sizeof *add);
        rp->nunl = n;
    }
    pthread_mutex_unlock(&rp->unl_mu);
}

int replica_floor_saved(eng *db, uint64_t floor)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    if (floor + 1 > rp->apply_next && floor != 0) /* not applied: a bug of the driver (racy read: it only grows) */
        return TSDB_ERR_INVALID;
    uint64_t cur = atomic_load(&rp->floor_saved);
    while (cur < floor && !atomic_compare_exchange_weak(&rp->floor_saved, &cur, floor)) {
    }
    pthread_mutex_lock(&rp->apply_mu); /* RSTATE's writers: the applier's lock, never rp->mu across its fdatasync */
    int krc = kept_save(db, rp);
    pthread_mutex_unlock(&rp->apply_mu);
    if (krc)
        return krc;
    pthread_mutex_lock(&db->flush_lock);
    unlink_due(db);
    pthread_mutex_unlock(&db->flush_lock);
    return 0;
}

/* ------------------------------------------- staged files, RSTATE, COMMIT and DROP (design-cluster.md 5.2-5.3) */
/*
 * COMMIT (an insert, replace or delete that goes to parts): the leader ships its pending part files before it appends
 * the marker. A replica keeps each as `stage_<xxh64 of the leader's name>.part` (file and directory synced) and the
 * marker's positions are not durable here (hold_cap: not acknowledged, not applied) until every file it names is
 * staged with the size and xxh64 the marker says. The apply flushes every sealed memtable (the leader flushed its own
 * before the marker: last write wins), links the staged files to tmp_0_<n>.part (pid 0 is never a writer's), and
 * commits them like a large insert (parts_commit under publish_lock). A crash anywhere leaves the stage_ files (the
 * link is swept, the stage stays) and RSTATE says whether the commit happened: the open settles that (rs_settle_doing).
 * RSTATE is rewritten whole (tmp, fsync, rename, fsync of the directory): `done` is the last position of the last COMMIT
 * or DROP applied (a replay skips markers up to it), `doing` the COMMIT being published (position, first block, parts),
 * `drops` the DROPs applied, which a replay needs to keep the rows of dropped partitions out of the memtable again.
 */
#define RS_FILE "RSTATE"
#define RS_MAGIC UINT64_C(0x5453544154535232) /* "2RSTATST": format 2 adds the COLD in progress (R8) */
#define RS_MAGIC_1 UINT64_C(0x5453544154535231) /* format 1 (before R8): refused by name, no carry-over (0.11-dev) */

static uint64_t stage_key(const char *name) { return xxh64(name, strlen(name), 0); }

static void stage_path(char *buf, size_t cap, uint64_t key) { snprintf(buf, cap, "stage_%016" PRIx64 ".part", key); }

/* A committed COMMIT marker's file, kept as long as the segment that holds the marker (design-cluster.md 8.3): every
 * member keeps them, so whichever is promoted serves a laggard both the log and the files its markers name. The name
 * holds the marker's position, which no other marker ever has (the marker is committed: no cut goes below it), so a
 * file of an earlier leadership is never confused with one a later marker links under the same stage_ key, as names can
 * repeat across leaderships (stage_other_needs, below; r3a2 R5). */
static void keep_path(char *buf, size_t cap, uint64_t fno, uint64_t key)
{
    snprintf(buf, cap, "keep_%016" PRIx64 "_%016" PRIx64 ".part", fno, key);
}

/* Notes a keep_ file in db->lf (lead_mu, a leaf). False when there is no room: the caller removes the file, a laggard
 * that needs it is then told to take a snapshot, never sent another file. */
static bool links_keep(eng *db, uint64_t fno, uint64_t key)
{
    bool ok = true;
    pthread_mutex_lock(&db->lead_mu);
    for (size_t i = 0; i < db->nlf; i++)
        if (db->lf[i].keep && db->lf[i].fno == fno && db->lf[i].key == key)
            goto out; /* an attach again on the same engine */
    if (db->nlf + db->rlf + 1 > db->caplf) {
        size_t c = db->caplf ? db->caplf * 2 : 16;
        void *p = realloc(db->lf, c * sizeof *db->lf);
        if (!p) {
            ok = false;
            goto out;
        }
        db->lf = p;
        db->caplf = c;
    }
    db->lf[db->nlf++] = (struct lkfile){fno, key, true};
out:
    pthread_mutex_unlock(&db->lead_mu);
    return ok;
}

int (*replica_test_apply_hook)(eng *db, int at); /* test hook: the applier's windows (RH_*, replica.h) */
void (*replica_test_stage_hook)(eng *db);        /* test hook: a stager's window (replica.h) */
#define RP_HOOK(db, at) (replica_test_apply_hook ? replica_test_apply_hook(db, at) : 0)

/* A staged file whose marker is applied (or was published by this member as the leader) becomes keep_<fno>_<key>: the
 * stage_ name is free for the next marker that names the same key. `shared`: a later marker needs that very file, or may
 * (stage_other_needs): the name is left to it and the keep_ one is a second link. */
static void stage_to_keep(eng *db, uint64_t fno, uint64_t key, bool shared)
{
    char sp[40], kp[64];
    stage_path(sp, sizeof sp, key);
    keep_path(kp, sizeof kp, fno, key);
    if (shared ? linkat(db->dirfd, sp, db->dirfd, kp, 0) != 0 && errno != EEXIST /* linked before a crash */
               : renameat(db->dirfd, sp, db->dirfd, kp) != 0)
        return; /* not there: nothing to keep */
    if (!links_keep(db, fno, key))
        unlinkat(db->dirfd, kp, 0);
}

static void put64(uint8_t *p, uint64_t v) { memcpy(p, &v, 8); }

static uint64_t get64(const uint8_t *p)
{
    uint64_t v;
    memcpy(&v, p, 8);
    return v;
}

static struct rstg *stg_find(struct replica *rp, uint64_t key)
{
    for (size_t i = 0; i < rp->nstg; i++)
        if (rp->stg[i].key == key)
            return &rp->stg[i];
    return NULL;
}

static int stg_put(struct replica *rp, uint64_t key, uint64_t size, uint64_t xxh)
{
    struct rstg *s = stg_find(rp, key);
    if (!s) {
        if (rp->nstg == rp->capstg) {
            size_t c = rp->capstg ? rp->capstg * 2 : 16;
            struct rstg *x = realloc(rp->stg, c * sizeof *x);
            if (!x)
                return TSDB_ERR_NOMEM;
            rp->stg = x;
            rp->capstg = c;
        }
        s = &rp->stg[rp->nstg++];
    }
    *s = (struct rstg){key, size, xxh};
    return 0;
}

static void stg_del(struct replica *rp, uint64_t key)
{
    struct rstg *s = stg_find(rp, key);
    if (s)
        *s = rp->stg[--rp->nstg];
}

static bool cm_satisfied(struct replica *rp, const struct rcm *c)
{
    for (uint32_t i = 0; i < c->nf; i++) {
        const struct rstg *s = stg_find(rp, c->f[i].key);
        if (!s || s->size != c->f[i].size || s->xxh != c->f[i].xxh)
            return false;
    }
    return true;
}

/* The lowest position that is not durable here for want of a staged file: durable_next never passes the first COMMIT
 * marker whose files are not all staged (UINT64_MAX: no hold). rp->mu held. */
static uint64_t hold_cap(struct replica *rp)
{
    if (eng_test_mutant == MUT_REPLICA_NO_STAGE_HOLD)
        return UINT64_MAX;
    for (size_t i = 0; i < rp->ncm; i++)
        if (!cm_satisfied(rp, &rp->cm[i]))
            return rp->cm[i].first;
    return UINT64_MAX;
}

static void durable_raise(struct replica *rp, uint64_t v)
{
    uint64_t cap = hold_cap(rp);
    if (v > cap)
        v = cap;
    if (v > rp->durable_next)
        rp->durable_next = v;
}

/* The markers that ship files (COMMIT; COLD's .ec and Y files, R8): their file lists, read the same way. A file of a
 * COLD is a part's name or an .ec index file's; of a COMMIT a part's only. */
static bool mk_ships(const mk *m) { return m->type == MK_COMMIT || m->type == MK_COLD; }

static uint32_t mkf_count(const mk *m) { return m->type == MK_COMMIT ? m->u.commit.nfiles : m->u.cold.nfiles; }

static bool mkf_next(const mk *m, size_t *pos, mk_file *f)
{
    return m->type == MK_COMMIT ? mk_file_next(&m->u.commit, pos, f) : mk_cold_file_next(&m->u.cold, pos, f);
}

static bool mkf_name_ok(const mk *m, const char *name)
{
    return part_file_name(name) || (m->type == MK_COLD && ec_file_name(name));
}

/* A marker that ships files (COMMIT, COLD) that arrived (appended, or found at open): remembered until it is applied or
 * cut. Its positions are not durable here before every file it names is staged (hold_cap), the same for both types: a
 * COLD acknowledged without its .ec and Y files would leave this member, once promoted, unable to carry it out. */
static int cm_add(struct replica *rp, const wal_rec *wr, const mk *m)
{
    uint64_t last = wr->fno + wr->span - 1;
    if (last <= rp->rs.done)
        return 0; /* applied already (RSTATE): nothing to stage */
    if (m->type == MK_COLD && eng_test_mutant == MUT_REPLICA_COLD_NO_STAGE)
        return 0; /* planted: a COLD's files are not waited for */
    const uint32_t nfiles = mkf_count(m);
    if (rp->ncm == rp->capcm) {
        size_t cap = rp->capcm ? rp->capcm * 2 : 8;
        struct rcm *x = realloc(rp->cm, cap * sizeof *x);
        if (!x)
            return TSDB_ERR_NOMEM;
        rp->cm = x;
        rp->capcm = cap;
    }
    struct rcm *x = &rp->cm[rp->ncm];
    memset(x, 0, sizeof *x);
    x->first = wr->fno;
    x->last = last;
    x->f = calloc(nfiles ? nfiles : 1, sizeof *x->f);
    if (!x->f)
        return TSDB_ERR_NOMEM;
    size_t pos = 0;
    mk_file f;
    while (x->nf < nfiles && mkf_next(m, &pos, &f)) {
        struct rcf *e = &x->f[x->nf];
        if (f.name_len == 0 || f.name_len >= sizeof e->name) {
            free(x->f);
            return TSDB_ERR_CORRUPT;
        }
        memcpy(e->name, f.name, f.name_len);
        e->name[f.name_len] = 0;
        e->key = stage_key(e->name);
        e->size = f.size;
        e->xxh = f.xxh64;
        x->nf++;
    }
    for (uint32_t i = 0; i < x->nf; i++)
        if (!mkf_name_ok(m, x->f[i].name) && eng_test_mutant != MUT_REPLICA_COLD_NAME_ANY) {
            free(x->f);
            return TSDB_ERR_CORRUPT;
        }
    if (x->nf != nfiles) {
        free(x->f);
        return TSDB_ERR_CORRUPT;
    }
    rp->ncm++;
    return 0;
}

/* Whether another remembered marker than the i-th needs the file staged under `key` as it is (rp->mu held). A marker's
 * files are staged by their names, and two markers can name a file alike:
 *  - the same file: a COLD carries the young parts above its .ec parts along unchanged (Y), so the settle or re-encode
 *    of the key that follows can carry them again;
 *  - different files: a COLD's names are block numbers of the leader's directory, which can repeat at the next leader,
 *    and a log may still hold COMMITs of a version that named their files by the pid (now commit_tag). Then the staged
 *    file is of one of them, and stage_keep_existing() lets it be the earlier one's. */
static bool stage_other_needs(struct replica *rp, size_t i, uint64_t key)
{
    const struct rstg *s = stg_find(rp, key);
    for (size_t c = 0; s && c < rp->ncm; c++)
        for (uint32_t k = 0; c != i && k < rp->cm[c].nf; k++) {
            const struct rcf *f = &rp->cm[c].f[k];
            if (f->key == key && f->size == s->size && f->xxh == s->xxh)
                return true;
        }
    return false;
}

/* forgets the i-th COMMIT or COLD marker: the files it staged are kept with its segment when it was applied
 * (stage_to_keep), removed when it was cut. Either way a file that another marker needs stays staged: that marker may be
 * acknowledged on the strength of it, and the leader that had the file may be gone. Without it the marker is lost with a
 * promotion of this member, and a replica that comes to apply it stops ("is not staged"). */
static void cm_remove(eng *db, struct replica *rp, size_t i, bool applied)
{
    struct rcm *x = &rp->cm[i];
    for (uint32_t k = 0; k < x->nf; k++) {
        char sp[40];
        const bool shared = eng_test_mutant != (applied ? MUT_REPLICA_APPLY_SHARED : MUT_REPLICA_CUT_SHARED) &&
                            stage_other_needs(rp, i, x->f[k].key);
        stage_path(sp, sizeof sp, x->f[k].key);
        if (applied && eng_test_mutant != MUT_REPLICA_DROP_APPLIED_FILES && eng_test_mutant != MUT_REPLICA_KEEP_STAGED)
            stage_to_keep(db, x->first, x->f[k].key, shared);
        else if (!shared && eng_test_mutant != MUT_REPLICA_KEEP_STAGED)
            unlinkat(db->dirfd, sp, 0);
        if (!shared)
            stg_del(rp, x->f[k].key);
    }
    free(x->f);
    memmove(x, x + 1, (rp->ncm - i - 1) * sizeof *x);
    rp->ncm--;
}

/* Earliest pending COMMIT/COLD marker position naming `key` with exactly this size and checksum, or UINT64_MAX when
 * no pending marker wants it (rp->mu held). */
static uint64_t stage_wanted_pos(struct replica *rp, uint64_t key, uint64_t size, uint64_t xxh)
{
    uint64_t best = UINT64_MAX;
    for (size_t i = 0; i < rp->ncm; i++)
        for (uint32_t k = 0; k < rp->cm[i].nf; k++) {
            const struct rcf *f = &rp->cm[i].f[k];
            if (f->key == key && f->size == size && f->xxh == xxh && rp->cm[i].first < best)
                best = rp->cm[i].first;
        }
    return best;
}

/* Whether a COMMIT/COLD marker still to be applied names `key` with exactly this size and checksum: the staged file is
 * what an acknowledged position relies on (rp->mu held). */
static bool stage_wanted(struct replica *rp, uint64_t key, uint64_t size, uint64_t xxh)
{
    return stage_wanted_pos(rp, key, size, xxh) != UINT64_MAX;
}

/* Whether an existing staged file (old_size, old_xxh) must be kept instead of replaced by (new_size, new_xxh) under
 * the same stage_ key (rp->mu held). An earlier or already-durable marker's file is never overwritten by a later or
 * unknown marker's file. Conversely, when a later marker's file was staged first under a reused part name, the
 * earlier marker blocks hold_cap/durable_next and apply so the later marker cannot be acknowledged or applied until
 * the earlier one is: allowing the earlier marker's fetched bytes to replace it breaks that deadlock. */
static bool stage_keep_existing(struct replica *rp, uint64_t key, uint64_t old_size, uint64_t old_xxh,
                                uint64_t new_size, uint64_t new_xxh)
{
    uint64_t old_pos = stage_wanted_pos(rp, key, old_size, old_xxh);
    if (old_pos == UINT64_MAX)
        return false;
    if (old_pos < rp->durable_next)
        return true;
    uint64_t new_pos = stage_wanted_pos(rp, key, new_size, new_xxh);
    return new_pos >= old_pos;
}

/* A file is never written in place: the driver sends one again after a lost acknowledgement, and the process can die in
 * the middle of that (a torn file under a marker whose positions were acknowledged). The new bytes go to
 * stage_<key>.tmp, are synced and renamed over the name; a stage of what is staged already does nothing, and
 * stage_keep_existing() prevents an earlier or durable marker's staged file from being overwritten by a later or
 * unknown marker while still allowing an earlier blocking marker to replace a later marker's bytes under a reused name.
 * Never O_TRUNC the staged name either: between the link to tmp_0_ and the removal after the apply it is a name of a
 * published part (a mapped file). */
/* rp->mu for a thread other than the applier: it says it waits, so the applier lets go between records */
static void rp_lock(struct replica *rp)
{
    atomic_fetch_add(&rp->mu_want, 1);
    pthread_mutex_lock(&rp->mu);
    atomic_fetch_sub(&rp->mu_want, 1);
}

/* The file `was`, just named stage_<key>, goes into rp->stg, by which the positions that name it count as held here
 * (cm_satisfied), only if the name still is that file: a cut or an apply that forgets another marker of the same name
 * takes the name away (cm_remove), and another stager may have put other bytes there. cm_remove holds rp->mu and not
 * stage_mu, so the look and the record are one step under rp->mu: a cut between the two left a record without a file,
 * and its positions were acknowledged. A file not recorded is asked for again (replica_missing). The caller holds the
 * file open, so its inode number is no other file's yet. (stage_mu held.) */
static int stage_record(eng *db, struct replica *rp, const char *sp, const struct stat *was, uint64_t key, uint64_t len,
                        uint64_t xx)
{
    struct stat st;
    int rc = 0;
    if (replica_test_stage_hook)
        replica_test_stage_hook(db);
    rp_lock(rp);
    if (eng_test_mutant == MUT_REPLICA_STAGE_UNSEEN ||
        (fstatat(db->dirfd, sp, &st, AT_SYMLINK_NOFOLLOW) == 0 && st.st_dev == was->st_dev && st.st_ino == was->st_ino))
        rc = stg_put(rp, key, len, xx);
    pthread_mutex_unlock(&rp->mu);
    return rc;
}

/* The file under this name is about to be replaced (rp->mu held; stage_mu too): its record goes first. A marker that
 * names the old file can arrive before stage_record notes the new one, and would be acknowledged for a file that is
 * gone; without the record its file is asked for again. */
static void stage_forget(struct replica *rp, uint64_t key)
{
    if (eng_test_mutant != MUT_REPLICA_STAGE_STALE)
        stg_del(rp, key);
}

static int stage_name(eng *db, struct replica *rp, const char *tp, const char *sp, const struct stat *was, uint64_t key,
                      uint64_t len, uint64_t xx);

int replica_stage(eng *db, const char *name, const void *buf, size_t len)
{
    struct replica *rp = db->rp;
    if (!rp || !name || !(part_file_name(name) || ec_file_name(name)) || strlen(name) >= 64 || len == 0)
        return TSDB_ERR_INVALID; /* a part, or a COLD's .ec file */
    const bool trunc = eng_test_mutant == MUT_REPLICA_STAGE_TRUNC;
    uint64_t key = stage_key(name), xx = xxh64(buf, len, 0);
    char sp[40], tp[64];
    stage_path(sp, sizeof sp, key);
    if (trunc) {
        pthread_mutex_lock(&rp->stage_mu);
        int rc = 0;
        int fd = openat(db->dirfd, sp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0 || write_full(fd, buf, len) != 0 ||
            (db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_STAGE_SYNC && tsdb_fdatasync(fd) != 0))
            rc = TSDB_ERR_IO;
        if (fd >= 0)
            close(fd);
        if (rc == 0 && db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_STAGE_SYNC && tsdb_fsync(db->dirfd) != 0)
            rc = TSDB_ERR_IO;
        if (rc) {
            unlinkat(db->dirfd, sp, 0);
            pthread_mutex_unlock(&rp->stage_mu);
            return rc;
        }
        rp_lock(rp);
        rc = stg_put(rp, key, len, xx);
        pthread_mutex_unlock(&rp->mu);
        pthread_mutex_unlock(&rp->stage_mu);
        return rc;
    }

    /* Fast duplicate/conflict check only when stage_mu is uncontended (so a concurrent commit_prepare holding
     * stage_mu always blocks replica_stage until prepare finishes, preserving awstage/nostagemu). */
    if (pthread_mutex_trylock(&rp->stage_mu) == 0) {
        rp_lock(rp);
        const struct rstg *old0 = stg_find(rp, key);
        int pre = 0;
        if (old0 && old0->size == len && old0->xxh == xx)
            pre = 1;
        else if (old0 && stage_keep_existing(rp, key, old0->size, old0->xxh, len, xx))
            pre = TSDB_ERR_INVALID;
        pthread_mutex_unlock(&rp->mu);
        pthread_mutex_unlock(&rp->stage_mu);
        if (pre)
            return pre == 1 ? 0 : pre;
    }

    /* Write and fdatasync a unique per-call temp file OUTSIDE rp->stage_mu so concurrent stage workers on the same
     * volume run full NVMe write/fdatasync I/O in parallel without serializing on one mutex. open_scan() sweeps any
     * stage_*.tmp left by a crash. */
    snprintf(tp, sizeof tp, "stage_%016" PRIx64 "_%u.tmp", key, atomic_fetch_add(&db->tmp_counter, 1));
    int rc = 0;
    struct stat st_tmp = {0};
    int fd = openat(db->dirfd, tp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    eng_io_obs_fn io_obs = atomic_load_explicit(&eng_io_obs, memory_order_acquire);
    int io_tok = -1;
    int64_t wt0 = 0;
    if (io_obs && fd >= 0) {
        io_tok = io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
        wt0 = eng_mono_ns();
    }
    if (fd < 0 || write_full(fd, buf, len) != 0) {
        rc = TSDB_ERR_IO;
    } else {
        if (io_obs) {
            int64_t wns = eng_mono_ns() - wt0;
            io_obs(db->cvol_num, ENG_IO_WRITE, len, wns > 0 ? wns : 0);
        }
        if (db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_STAGE_SYNC) {
            int64_t st0 = io_obs ? eng_mono_ns() : 0;
            if (tsdb_fdatasync(fd) != 0) {
                rc = TSDB_ERR_IO;
            } else if (io_obs) {
                int64_t sns = eng_mono_ns() - st0;
                io_obs(db->cvol_num, ENG_IO_SYNC, 0, sns > 0 ? sns : 0);
            }
        }
        if (rc == 0 && fstat(fd, &st_tmp) != 0)
            rc = TSDB_ERR_IO;
    }
    if (io_obs && fd >= 0)
        io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
    if (rc) {
        if (fd >= 0)
            close(fd);
        unlinkat(db->dirfd, tp, 0);
        return rc;
    }
    rc = stage_name(db, rp, tp, sp, &st_tmp, key, len, xx);
    close(fd); /* only now (stage_record) */
    return rc;
}

/* replica_stage's second half: the synced file tp takes the name sp and goes into rp->stg */
static int stage_name(eng *db, struct replica *rp, const char *tp, const char *sp, const struct stat *was, uint64_t key,
                      uint64_t len, uint64_t xx)
{
    int rc = 0;
    pthread_mutex_lock(&rp->stage_mu);
    rp_lock(rp);
    const struct rstg *old = stg_find(rp, key);
    if (old && old->size == len && old->xxh == xx)
        rc = 1; /* staged already by a concurrent worker */
    else if (old && stage_keep_existing(rp, key, old->size, old->xxh, len, xx))
        rc = TSDB_ERR_INVALID;
    else
        stage_forget(rp, key);
    pthread_mutex_unlock(&rp->mu);
    if (rc) {
        unlinkat(db->dirfd, tp, 0);
        pthread_mutex_unlock(&rp->stage_mu);
        return rc == 1 ? 0 : rc;
    }
    if (renameat(db->dirfd, tp, db->dirfd, sp) != 0) {
        unlinkat(db->dirfd, tp, 0);
        pthread_mutex_unlock(&rp->stage_mu);
        return TSDB_ERR_IO;
    }
    pthread_mutex_unlock(&rp->stage_mu);

    /* fail-stop like every other directory fsync of the engine: a replica that only returned the error would let the
     * stagers queued behind this fsync get 0 from the next one (the kernel reports the failure once) and acknowledge
     * names that may never reach the disk. A replicated volume's driver then stops just this volume (LOCAL_FAULT). */
    if (db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_STAGE_SYNC &&
        eng_sync_dir(db, "fsync of the directory after naming a staged file") != 0)
        return TSDB_ERR_IO;
    pthread_mutex_lock(&rp->stage_mu);
    rc = stage_record(db, rp, sp, was, key, len, xx);
    pthread_mutex_unlock(&rp->stage_mu);
    return rc;
}

int replica_spill_open(eng *db, char *tmp, size_t cap)
{
    static unsigned seq;
    if (!db->rp || cap < 48)
        return TSDB_ERR_INVALID;
    snprintf(tmp, cap, "stage_s%d_%u.tmp", (int)getpid(), __atomic_fetch_add(&seq, 1, __ATOMIC_RELAXED));
    unlinkat(db->dirfd, tmp, 0); /* a new inode always (a failed write may have left pages dropped under an old one) */
    int fd = openat(db->dirfd, tmp, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    return fd < 0 ? TSDB_ERR_IO : fd;
}

void replica_spill_drop(eng *db, const char *tmp)
{
    if (db && tmp && tmp[0])
        unlinkat(db->dirfd, tmp, 0);
}

int replica_stage_spilled(eng *db, const char *name, int fd, const char *tmp, size_t len)
{
    struct replica *rp = db->rp;
    struct stat st;
    if (!rp || !name || !(part_file_name(name) || ec_file_name(name)) || strlen(name) >= 64 || len == 0 || fd < 0 ||
        strncmp(tmp, "stage_s", 7) != 0) {
        replica_spill_drop(db, tmp);
        return TSDB_ERR_INVALID;
    }
    if (fstat(fd, &st) != 0 || (uint64_t)st.st_size != len) {
        replica_spill_drop(db, tmp);
        return TSDB_ERR_IO;
    }
    void *m = mmap(NULL, len, PROT_READ, MAP_SHARED, fd, 0); /* the page cache, never the heap */
    if (m == MAP_FAILED) {
        replica_spill_drop(db, tmp);
        return TSDB_ERR_IO;
    }
    uint64_t key = stage_key(name), xx = xxh64(m, len, 0);
    munmap(m, len);
    char sp[40];
    stage_path(sp, sizeof sp, key);
    pthread_mutex_lock(&rp->stage_mu);
    int rc = 0;
    rp_lock(rp);
    const struct rstg *old = stg_find(rp, key);
    if (old && old->size == len && old->xxh == xx)
        rc = 1; /* staged already */
    else if (old && stage_keep_existing(rp, key, old->size, old->xxh, len, xx))
        rc = TSDB_ERR_INVALID;
    else
        stage_forget(rp, key);
    pthread_mutex_unlock(&rp->mu);
    const bool sync = db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_STAGE_SYNC;
    if (rc == 0 && sync && tsdb_fdatasync(fd) != 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && renameat(db->dirfd, tmp, db->dirfd, sp) != 0)
        rc = TSDB_ERR_IO;
    if (rc == 0 && sync && eng_sync_dir(db, "fsync of the directory after naming a spilled staged file") != 0)
        rc = TSDB_ERR_IO; /* a raw fsync of the shared fd could swallow the error the others are waiting on */
    if (rc) {
        unlinkat(db->dirfd, tmp, 0);
        pthread_mutex_unlock(&rp->stage_mu);
        return rc == 1 ? 0 : rc;
    }
    rc = stage_record(db, rp, sp, &st, key, len, xx);
    pthread_mutex_unlock(&rp->stage_mu);
    return rc;
}

int replica_missing(eng *db, uint64_t *pos, char *name, size_t cap, uint64_t *size)
{
    struct replica *rp = db->rp;
    if (!rp)
        return 0;
    int found = 0;
    rp_lock(rp);
    for (size_t i = 0; i < rp->ncm && !found; i++)
        for (uint32_t k = 0; k < rp->cm[i].nf; k++) {
            const struct rcf *f = &rp->cm[i].f[k];
            const struct rstg *s = stg_find(rp, f->key);
            if (s && s->size == f->size && s->xxh == f->xxh)
                continue;
            snprintf(name, cap, "%s", f->name);
            *size = f->size;
            *pos = rp->cm[i].first;
            found = 1;
            break;
        }
    pthread_mutex_unlock(&rp->mu);
    return found;
}

/* ---- RSTATE ---- */

/* RSTATE's bytes (rs_save writes them, a snapshot copies them): malloc'd, *len bytes */
static uint8_t *rs_encode(const struct rstate *rs, size_t *len)
{
    size_t n = 8 + 4 * 8 + 8 + rs->ndrops * 16 + 8 + 16 + 8, o = 0;
    uint8_t *b = malloc(n);
    if (!b)
        return NULL;
    put64(b + o, RS_MAGIC), o += 8;
    put64(b + o, rs->done), o += 8;
    put64(b + o, rs->doing_pos), o += 8;
    put64(b + o, rs->doing_b0), o += 8;
    put64(b + o, rs->doing_n), o += 8;
    put64(b + o, rs->ndrops), o += 8;
    for (size_t i = 0; i < rs->ndrops; i++) {
        put64(b + o, rs->drops[i].pos), o += 8;
        put64(b + o, (uint64_t)rs->drops[i].until), o += 8;
    }
    put64(b + o, rs->kept), o += 8;
    put64(b + o, rs->cold_pos), o += 8;
    put64(b + o, (uint64_t)rs->cold_key), o += 8;
    put64(b + o, xxh64(b, o, 0));
    *len = n;
    return b;
}

static int rs_save(eng *db, struct rstate *rs)
{
    size_t n;
    uint8_t *b = rs_encode(rs, &n);
    if (!b)
        return TSDB_ERR_NOMEM;
    int fd = openat(db->dirfd, RS_FILE ".tmp", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    int rc = fd < 0 || write_full(fd, b, n) != 0 || (db->opt.fsync && tsdb_fdatasync(fd) != 0) ? TSDB_ERR_IO : 0;
    if (fd >= 0)
        close(fd);
    free(b);
    if (rc == 0 && renameat(db->dirfd, RS_FILE ".tmp", db->dirfd, RS_FILE) != 0)
        rc = TSDB_ERR_IO;
    if (rc) {
        eng_fail(db, "saving RSTATE", errno);
        return rc;
    }
    /* the shared directory fd reports a failed fsync once: through eng_sync_dir (which fails the engine itself), so
     * that this save cannot take the report from a stage worker queued on the same fsync, or the other way round */
    if (db->opt.fsync)
        rc = eng_sync_dir(db, "fsync of the directory after saving RSTATE");
    return rc;
}

static int rs_load(eng *db, struct rstate *rs)
{
    uint8_t *b;
    size_t len;
    if (faccessat(db->dirfd, RS_FILE, F_OK, 0) != 0 && errno == ENOENT)
        return 0; /* never applied a COMMIT or a DROP */
    int rc = read_file(db->dirfd, RS_FILE, &b, &len);
    if (rc)
        return rc;
    if (len >= 16 && memcmp(b + 1, "RSTATST", 7) == 0 && b[0] >= '0' && b[0] <= '9' && b[0] != '2' &&
        get64(b + len - 8) == xxh64(b, len - 8, 0)) {
        unsigned rver = (unsigned)(b[0] - '0');
        free(b);
        fprintf(stderr,
                "tsdb: %s/RSTATE: version %u, this build reads 2 — this release needs a maintenance window: see its "
                "CHANGELOG (docs/release.md)\n",
                db->dir, rver);
        return TSDB_ERR_CORRUPT;
    }
    bool ok = len >= 80 && get64(b) == RS_MAGIC && get64(b + len - 8) == xxh64(b, len - 8, 0);
    uint64_t nd = ok ? get64(b + 40) : 0;
    ok = ok && nd <= (len - 80) / 16 && len == 80 + nd * 16;
    if (!ok) {
        free(b);
        fprintf(stderr, "tsdb: %s: RSTATE is damaged: the replica's state is lost, rebuild it\n", db->dir);
        return TSDB_ERR_CORRUPT;
    }
    rs->done = get64(b + 8);
    rs->doing_pos = get64(b + 16);
    rs->doing_b0 = get64(b + 24);
    rs->doing_n = get64(b + 32);
    if (nd) {
        rs->drops = malloc(nd * sizeof *rs->drops);
        if (!rs->drops) {
            free(b);
            return TSDB_ERR_NOMEM;
        }
        for (uint64_t i = 0; i < nd; i++) {
            rs->drops[i].pos = get64(b + 48 + i * 16);
            rs->drops[i].until = (int64_t)get64(b + 56 + i * 16);
        }
        rs->ndrops = nd;
    }
    rs->kept = get64(b + 48 + nd * 16);
    rs->cold_pos = get64(b + 56 + nd * 16);
    rs->cold_key = (int64_t)get64(b + 64 + nd * 16);
    free(b);
    return 0;
}

int rs_kept_seq(eng *db, uint64_t *seq)
{
    struct rstate rs = {0};
    int rc = rs_load(db, &rs);
    free(rs.drops);
    *seq = rc == 0 && eng_test_mutant != MUT_KEPT_REPLAYED ? rs.kept : 0;
    return rc;
}

/* A drop whose position lies below every retained record cannot matter to a replay any more */
static void rs_prune_drops(struct replica *rp)
{
    uint64_t lo = UINT64_MAX;
    pthread_mutex_lock(&rp->segs_mu);
    for (size_t i = 0; i < rp->nsegs; i++)
        if (rp->segs[i].first) {
            lo = rp->segs[i].first;
            break;
        }
    pthread_mutex_unlock(&rp->segs_mu);
    size_t k = 0;
    for (size_t i = 0; i < rp->rs.ndrops; i++)
        if (rp->rs.drops[i].pos > lo || lo == UINT64_MAX)
            rp->rs.drops[k++] = rp->rs.drops[i];
    rp->rs.ndrops = k;
}

/* Whether the COMMIT in `doing` reached the parts: a listed part covers one of the blocks it was about to take (a merge
 * keeps the block range of its sources). Its parts were published all or none (intents_recover ran), so one is enough,
 * and one is asked for rather than the first: a retention pass may have retired the others before `done` was saved. */
static bool rs_doing_listed(eng *db, const struct rstate *rs)
{
    if (eng_test_mutant == MUT_REPLICA_RS_COMMITTED_TRUE || eng_test_mutant == MUT_REPLICA_RS_COMMITTED_FALSE)
        return eng_test_mutant == MUT_REPLICA_RS_COMMITTED_TRUE; /* planted: the answer without looking */
    uint64_t lo = rs->doing_b0, hi = lo + (rs->doing_n ? rs->doing_n - 1 : 0);
    if (eng_test_mutant == MUT_REPLICA_DOING_FIRST)
        hi = lo; /* planted: only the first block counts */
    bool yes = false;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts && !yes; i++)
        yes = db->parts[i]->min_block <= hi && lo <= db->parts[i]->max_block;
    pthread_mutex_unlock(&db->lock);
    return yes;
}

/* The open settles a COMMIT that a crash left as `doing`: published, and then it is `done`, or not, and then the replay
 * applies its marker from the staged files like any other.
 *
 * It must be settled here, between the listing of the parts and the replay, because in a directory that a release without
 * FNO's floors wrote (src/fno.c) a block number says whose part it is only until the next one is handed out: the open
 * numbers from the highest block that is listed (load_parts), so a COMMIT that did not get as far as its parts' names
 * leaves its numbers to whatever is published next. That is usually the flush of a segment the replay seals, and it may
 * come long before the commit point reaches the marker. A replica that asked only
 * then took the flushed part for the COMMIT's, reported the marker applied and lacked an acknowledged large write, with no
 * error: promoted, it answered without the write, and a copy made from it lacked it too (tests/test_replica.c, case BR).
 *
 * Both answers are saved before anything is published, or a second restart would ask again and find the number taken. A
 * `doing` is always a committed marker's (the leader and the replica both write it after the commit point passed it), so
 * calling it done here, before the replay gets to it, is the state a crash right after `done` was saved leaves. Afterwards
 * no question is left in this process: one COMMIT at a time goes from `doing` to `done` (a leader's under publish_lock, a
 * replica's under apply_mu), and one that fails in between fails the engine. */
int rs_settle_doing(eng *db)
{
    struct rstate rs = {0};
    int rc = rs_load(db, &rs);
    if (rc == 0 && rs.doing_pos) {
        bool listed = rs_doing_listed(db, &rs);
        /* A name that this open found may have been in the page cache only (a kill between the rename and its fsync), and
         * unsynced names reach the disk in any order: `done` on disk without the parts would lose them. load_parts synced
         * the directory after it had listed it (mutant doingnodirsync: it did not). */
        if (listed)
            rs.done = MAX(rs.done, rs.doing_pos);
        rs.doing_pos = rs.doing_b0 = rs.doing_n = 0;
        if (eng_test_mutant != (listed ? MUT_REPLICA_DOING_NO_SAVE : MUT_REPLICA_DOING_NO_CLEAR))
            rc = rs_save(db, &rs);
    }
    free(rs.drops);
    return rc;
}

/* ---- the replica API of a COLD's apply (src/ecapply.h; r8h-apply builds on it) ---- */

int rs_cold_begin(eng *db, uint64_t pos, int64_t key)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    rp->rs.cold_pos = pos;
    rp->rs.cold_key = key;
    return rs_save(db, &rp->rs);
}

int rs_cold_done(eng *db, uint64_t pos)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    rp->rs.done = MAX(rp->rs.done, pos);
    rp->rs.cold_pos = 0;
    rp->rs.cold_key = 0;
    return rs_save(db, &rp->rs);
}

uint64_t replica_cut_gen(eng *db) { return db->rp ? db->rp->cut_gen : 0; }

uint64_t replica_mu_drop(eng *db)
{
    struct replica *rp = db->rp;
    uint64_t gen = rp->cut_gen;
    pthread_mutex_unlock(&rp->mu);
    return gen;
}

bool replica_mu_retake(eng *db, uint64_t gen)
{
    struct replica *rp = db->rp;
    pthread_mutex_lock(&rp->mu);
    return rp->cut_gen != gen;
}

void replica_stage_hold(eng *db) { pthread_mutex_lock(&db->rp->stage_mu); }

void replica_stage_release(eng *db) { pthread_mutex_unlock(&db->rp->stage_mu); }

int replica_stage_path(eng *db, const char *name, char *buf, size_t cap)
{
    struct replica *rp = db->rp;
    if (!rp || !name)
        return TSDB_ERR_INVALID;
    const uint64_t key = stage_key(name);
    rp_lock(rp);
    const struct rstg *s = stg_find(rp, key);
    bool ok = s && stage_wanted(rp, key, s->size, s->xxh);
    pthread_mutex_unlock(&rp->mu);
    if (!ok)
        return TSDB_ERR_NOTFOUND;
    stage_path(buf, cap, key);
    return 0;
}

int replica_flush_through(eng *db, uint64_t f)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    if (rp->mk_seq == 0 || f >= rp->mk_seq) {
        fprintf(stderr, "tsdb: %s: a marker in segment %" PRIx64 " asks for a flush through segment %" PRIx64 ", which "
                        "is not below it\n", db->dir, rp->mk_seq, f);
        return TSDB_ERR_CORRUPT;
    }
    /* every sealed memtable holds a segment below the marker's, the active one the marker's own: never flushed here */
    if (ecapply_mutant == ECAPPLY_MUT_COLDNOFLUSHTHROUGH) { /* planted (test_ecapply): the active memtable sealed too */
        memtable *nm = mt_new(rp->act_seq);
        if (!nm)
            return TSDB_ERR_NOMEM;
        pthread_mutex_lock(&db->flush_lock);
        pthread_mutex_lock(&db->lock);
        pthread_mutex_lock(&db->buf_lock);
        memtable *m = db->active;
        db->active = nm;
        m->fno_end = rp->apply_next;
        db->flushing[db->nflushing++] = m;
        pthread_mutex_unlock(&db->buf_lock);
        pthread_mutex_unlock(&db->lock);
        pthread_mutex_unlock(&db->flush_lock);
    }
    return replica_flush(db);
}


/* Drops what a prepare made: the parts and their tmp_0_ links (the staged files stay for the marker, or went with a cut) */
static void prep_discard(eng *db, part **ps, size_t n)
{
    for (size_t i = 0; i < n; i++)
        if (ps[i]) {
            char *tp = ps[i]->pending;
            ps[i]->pending = NULL;
            part_unref(ps[i]);
            if (tp) {
                unlinkat(db->dirfd, tp, 0);
                free(tp);
            }
        }
}

/* A COMMIT's prepare, without rp->mu: every sealed memtable to parts (the leader flushed through F before it wrote),
 * then, under stage_mu, the staged files read, checked against the marker and linked to their pending names, and
 * opened. `fs` is the marker's file list as it was under rp->mu (an append may move rp->cm meanwhile). */
static int commit_prepare(eng *db, struct replica *rp, const wal_rec *wr, const mk_commit *c, const struct rcf *fs,
                          size_t n, part **ps)
{
    int rc = 0;
    if (eng_test_mutant != MUT_REPLICA_NO_COMMIT_FLUSH)
        rc = replica_flush(db);
    RP_HOOK(db, RH_COMMIT_FLUSHED);
    if (rc)
        return rc;
    /* Preserve stage_mu > rp->mu lock order even under the planted applyholdsmu mutant so concurrent
     * replica_stage() (case_leader_parallel_bulk) cannot AB-BA deadlock and time out the mutant run. */
    const bool hold = eng_test_mutant == MUT_REPLICA_APPLY_HOLDS_MU;
    if (hold)
        pthread_mutex_unlock(&rp->mu);
    pthread_mutex_lock(&rp->stage_mu); /* no replica_stage renames a staged file while it is read and linked */
    if (hold)
        pthread_mutex_lock(&rp->mu);
    for (size_t i = 0; i < n && rc == 0; i++) {
        const struct rcf *f = &fs[i];
        char sp[40], tp[64];
        stage_path(sp, sizeof sp, f->key);
        snprintf(tp, sizeof tp, "tmp_0_%" PRIu64 ".part", f->key);
        uint8_t *fb;
        size_t flen;
        if ((rc = read_file(db->dirfd, sp, &fb, &flen)) != 0) {
            fprintf(stderr, "tsdb: %s: staged file %s of the COMMIT at position %" PRIu64 " is not readable\n", db->dir, sp,
                    wr->fno);
            break;
        }
        bool good = flen == f->size && xxh64(fb, flen, 0) == f->xxh;
        free(fb);
        if (!good) {
            fprintf(stderr, "tsdb: %s: staged file %s does not match the COMMIT at position %" PRIu64 "\n", db->dir, sp,
                    wr->fno);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        unlinkat(db->dirfd, tp, 0);
        if (linkat(db->dirfd, sp, db->dirfd, tp, 0) != 0) {
            rc = TSDB_ERR_IO;
            break;
        }
        part *p;
        if ((rc = RP_HOOK(db, RH_COMMIT_OPEN) ? TSDB_ERR_CORRUPT /* a test's refused open */
                                              : part_open_as(db->dirfd, tp, f->name, db->opt.pin_index, &p)) != 0) {
            unlinkat(db->dirfd, tp, 0);
            break;
        }
        if ((rc = part_set_pending(p, tp)) != 0) {
            part_unref(p);
            unlinkat(db->dirfd, tp, 0);
            break;
        }
        ps[i] = p;
        mk_file mf;
        size_t pos = 0;
        uint64_t hc = 0;
        for (size_t k = 0; k <= i && mk_file_next(c, &pos, &mf); k++)
            hc = mf.header_check;
        if (p->index_hash != hc || p->grows != db->granule_rows) {
            fprintf(stderr, "tsdb: %s: staged file %s does not have the header the COMMIT at position %" PRIu64 " names\n",
                    db->dir, sp, wr->fno);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        p->verify = db->opt.verify_checksums;
    }
    pthread_mutex_unlock(&rp->stage_mu);
    return rc;
}

/* rp->mu held; let go of across the prepare (commit_prepare), so the log goes on taking appends and syncs. Returns
 * RP_AGAIN when a cut came meanwhile: what the prepare made is dropped (the cut may have removed this very marker and
 * its files), and the loop reads the record at the cursor again. The publish runs under rp->mu: no cut between the
 * check and the parts. */
static void apply_commit_sessions(eng *db, const mk *m)
{
    if (!db->sess || !(m->flags & MKC_SESSION))
        return;
    const mk_commit *c = &m->u.commit;
    if (!c->sessions)
        return;
    for (uint16_t i = 0; i < c->nsessions; i++) {
        uint8_t sess[16];
        uint64_t sseq = 0;
        mk_sess_get(c->sessions, i, sess, &sseq);
        sess_tab_record(db->sess, sess, sseq);
    }
}

static int apply_commit(eng *db, struct replica *rp, uint64_t seq, const wal_rec *wr, const mk *m)
{
    const mk_commit *c = &m->u.commit;
    uint64_t last = wr->fno + wr->span - 1;
    size_t ci = rp->ncm;
    for (size_t i = 0; i < rp->ncm; i++)
        if (rp->cm[i].last == last)
            ci = i;
    if (last <= rp->rs.done && eng_test_mutant != MUT_REPLICA_NO_DONE_SKIP) {
        apply_commit_sessions(db, m);
        return 0; /* a replay: its parts are listed */
    }
    if (c->flush_through >= seq || c->nfiles == 0 || ci == rp->ncm || rp->cm[ci].nf != c->nfiles) {
        fprintf(stderr, "tsdb: %s: the COMMIT at position %" PRIu64 " (flush through %" PRIu64 ", segment %" PRIx64 ") is "
                        "not one this replica can apply\n", db->dir, wr->fno, c->flush_through, seq);
        return TSDB_ERR_CORRUPT;
    }
    size_t n = c->nfiles;
    part **ps = calloc(n, sizeof *ps);
    struct rcf *fs = malloc(n * sizeof *fs);
    if (!ps || !fs) {
        free(ps);
        free(fs);
        return TSDB_ERR_NOMEM;
    }
    memcpy(fs, rp->cm[ci].f, n * sizeof *fs);
    uint64_t gen = rp->cut_gen;
    const bool hold = eng_test_mutant == MUT_REPLICA_APPLY_HOLDS_MU; /* planted: rp->mu held across the prepare */
    if (!hold)
        pthread_mutex_unlock(&rp->mu);
    int rc = commit_prepare(db, rp, wr, c, fs, n, ps);
    RP_HOOK(db, RH_COMMIT_PREPARED);
    if (!hold)
        pthread_mutex_lock(&rp->mu);
    free(fs);
    if (rp->cut_gen != gen && eng_test_mutant != MUT_REPLICA_PREP_NO_CUT_GEN) {
        prep_discard(db, ps, n);
        free(ps);
        return RP_AGAIN;
    }
    ci = rp->ncm; /* a cut (only with the mutant) may have removed it: found again */
    for (size_t i = 0; i < rp->ncm; i++)
        if (rp->cm[i].last == last)
            ci = i;
    if (rc == 0) {
        pthread_mutex_lock(&db->publish_lock);
        rp->rs.doing_pos = last;
        rp->rs.doing_b0 = atomic_load(&db->next_block);
        rp->rs.doing_n = n;
        rc = rs_save(db, &rp->rs);
        if (rc == 0) {
            rp_part_pos = last, rp_part_db = db; /* the parts' position (ppos_record in parts_commit) */
            rc = parts_commit(db, ps, n);
            rp_part_pos = 0, rp_part_db = NULL;
        }
        if (rc == 0) {
            pthread_mutex_lock(&db->lock);
            for (size_t i = 0; i < n; i++)
                db_parts_insert_locked(db, ps[i]);
            pthread_cond_signal(&db->merge_cv);
            pthread_mutex_unlock(&db->lock);
        }
        pthread_mutex_unlock(&db->publish_lock);
    }
    if (rc) {
        for (size_t i = 0; i < n; i++)
            if (ps[i])
                part_unref(ps[i]); /* the files stay: the engine fails, the next open sorts them out */
        free(ps);
        return rc;
    }
    free(ps);
    rc = manifest_publish(db);
    rp->rs.done = last;
    rp->rs.doing_pos = rp->rs.doing_b0 = rp->rs.doing_n = 0;
    if (rc == 0)
        rc = rs_save(db, &rp->rs);
    if (rc == 0) {
        apply_commit_sessions(db, m);
        if (ci < rp->ncm)
            cm_remove(db, rp, ci, true);
    }
    return rc;
}

static int apply_drop(eng *db, struct replica *rp, uint64_t seq, const wal_rec *wr, const mk *m)
{
    (void)seq;
    uint64_t last = wr->fno + wr->span - 1;
    int64_t ts = m->u.drop.dropped_before;
    if (m->u.drop.partition != MK_NO_PARTITION) {
        fprintf(stderr, "tsdb: %s: a DROP of one partition (position %" PRIu64 ") is not applied by this replica\n", db->dir,
                wr->fno);
        return TSDB_ERR_INVALID;
    }
    if (last <= rp->rs.done)
        return 0;
    pthread_mutex_lock(&db->buf_lock);
    size_t rows = db->active->rows;
    pthread_mutex_unlock(&db->buf_lock);
    if (rows != 0) { /* the leader's marker begins its segment: rows before it would be dropped with it or not by chance */
        fprintf(stderr, "tsdb: %s: the DROP at position %" PRIu64 " found rows of its own segment before it\n", db->dir,
                wr->fno);
        return TSDB_ERR_CORRUPT;
    }
    int rc = 0;
    if (eng_test_mutant != MUT_REPLICA_NO_DROP_FLUSH) {
        /* the flush without rp->mu (a sealed memtable can take seconds); nothing seals meanwhile (one applier) */
        uint64_t gen = rp->cut_gen;
        pthread_mutex_unlock(&rp->mu);
        rc = replica_flush(db);
        RP_HOOK(db, RH_DROP);
        pthread_mutex_lock(&rp->mu);
        if (rp->cut_gen != gen)
            return RP_AGAIN; /* the flush is harmless: the record is read again */
    }
    if (rc)
        return rc;
    /* Persist RSTATE.drops BEFORE drop_retire (without advancing rs.done) so a crash after drop_retire's MANIFEST
     * publish and before rs.done is saved still leaves max_drop_pos in RSTATE.drops; on reopen, replica_open_log
     * keeps wal_flushed past the already-flushed segments below DROP while still replaying drop_retire (the
     * dedupe on pos == last below makes a replayed DROP safe). Note: this adds a second RSTATE fdatasync while
     * rp->mu is held (alongside drop_retire and the final rs_save); DROPs are rare, so this extra sync is ok. */
    bool have_drop = false;
    for (size_t i = 0; i < rp->rs.ndrops; i++)
        if (rp->rs.drops[i].pos == last) {
            have_drop = true;
            break;
        }
    if (!have_drop && eng_test_mutant != MUT_REPLICA_DROP_LATE_SAVE) {
        struct rdrop *d = realloc(rp->rs.drops, (rp->rs.ndrops + 1) * sizeof *d);
        if (!d)
            return TSDB_ERR_NOMEM;
        rp->rs.drops = d;
        rp->rs.drops[rp->rs.ndrops++] = (struct rdrop){last, ts};
        rs_prune_drops(rp);
        if (eng_test_mutant != MUT_REPLICA_DROP_NO_SAVE) {
            rc = rs_save(db, &rp->rs);
            if (rc)
                return rc;
        }
        have_drop = true;
    }
    RP_HOOK(db, RH_DROP_SAVED);
    rc = drop_retire(db, ts);
    if (rc)
        return rc;
    RP_HOOK(db, RH_DROP_RETIRED);
    if (!have_drop) {
        struct rdrop *d = realloc(rp->rs.drops, (rp->rs.ndrops + 1) * sizeof *d);
        if (!d)
            return TSDB_ERR_NOMEM;
        rp->rs.drops = d;
        rp->rs.drops[rp->rs.ndrops++] = (struct rdrop){last, ts};
        rs_prune_drops(rp);
    }
    rp->rs.done = last;
    if (eng_test_mutant == MUT_REPLICA_DROP_NO_SAVE)
        return 0; /* planted: the DROP is carried out but RSTATE does not say so */
    return rs_save(db, &rp->rs);
}

/* A COMMIT or COLD marker at or below RSTATE's `done` found by the open: its files, still staged (a crash between the
 * apply and stage_to_keep, or the stage_ links this member made as the leader before it was deposed), are kept with
 * its segment when they are what the marker names; anything else goes with the orphans below. The stage_ name is left
 * where it is: a marker further on, not read yet, may need the same file (stage_other_needs), and if none does it is
 * such an orphan. */
static void open_keep_done(eng *db, struct replica *rp, const wal_rec *wr, const mk *m)
{
    size_t pos = 0;
    mk_file f;
    for (uint32_t n = 0; n < mkf_count(m) && mkf_next(m, &pos, &f); n++) {
        uint64_t key = xxh64(f.name, f.name_len, 0);
        struct rstg *s = stg_find(rp, key);
        if (!s || s->size != f.size || s->xxh != f.xxh64 || eng_test_mutant == MUT_REPLICA_DROP_APPLIED_FILES)
            continue;
        if (eng_test_mutant == MUT_REPLICA_OPEN_SHARED)
            stg_del(rp, key);
        stage_to_keep(db, wr->fno, key, eng_test_mutant != MUT_REPLICA_OPEN_SHARED);
    }
}

/* The open: the staged files that are on disk, the COMMIT markers above RSTATE's `done` (their files must be staged
 * before their positions are durable), and the staged files no marker names (shipped for a marker that never arrived:
 * the leader sends them again) removed. */
static int open_scan(eng *db, struct replica *rp)
{
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    int rc = 0;
    struct lkfile *kf = NULL; /* the keep_ files found */
    size_t nkf = 0, capkf = 0;
    for (errno = 0; rc == 0 && (e = readdir(d)); errno = 0) {
        uint64_t key, fno;
        int consumed = 0;
        size_t nl = strlen(e->d_name);
        if (sscanf(e->d_name, "keep_%" SCNx64 "_%" SCNx64 ".part%n", &fno, &key, &consumed) == 2 && !e->d_name[consumed]) {
            if (nkf == capkf) {
                size_t c = capkf ? capkf * 2 : 16;
                void *p = realloc(kf, c * sizeof *kf);
                if (!p) {
                    rc = TSDB_ERR_NOMEM;
                    break;
                }
                kf = p;
                capkf = c;
            }
            kf[nkf++] = (struct lkfile){fno, key, true};
            continue;
        }
        consumed = 0;
        if (strncmp(e->d_name, "stage_", 6) == 0 && nl > 4 && strcmp(e->d_name + nl - 4, ".tmp") == 0) {
            unlinkat(db->dirfd, e->d_name, 0); /* a stage that did not finish: the leader sends the file again */
            continue;
        }
        if (strncmp(e->d_name, "stage_", 6) != 0 || sscanf(e->d_name, "stage_%" SCNx64 ".part%n", &key, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        uint8_t *fb;
        size_t flen;
        if ((rc = read_file(db->dirfd, e->d_name, &fb, &flen)) == 0) {
            rc = stg_put(rp, key, flen, xxh64(fb, flen, 0));
            free(fb);
        }
    }
    if (errno != 0 && rc == 0)
        rc = TSDB_ERR_IO;
    closedir(d);
    for (size_t k = 0; k < rp->nsegs && rc == 0; k++) {
        char name[64];
        uint8_t *fb;
        size_t flen;
        wal_name(name, sizeof name, rp->segs[k].seq);
        if ((rc = read_file(db->dirfd, name, &fb, &flen)) != 0)
            break;
        for (size_t pos = 0; pos < flen && pos < rp->segs[k].len && rc == 0;) {
            wal_rec wr;
            size_t sz = wal_record(fb + pos, flen - pos, rp->segs[k].seq, pos, &wr);
            if (sz == 0)
                break;
            mk m;
            if (wr.kind == WAL_KIND_MARKER && (wr.mtype == MK_COMMIT || wr.mtype == MK_COLD) &&
                (rc = mk_decode(wr.payload, wr.n, &m)) == 0 && mk_ships(&m)) {
                rc = cm_add(rp, &wr, &m);
                if (rc == 0 && wr.fno + wr.span - 1 <= rp->rs.done)
                    open_keep_done(db, rp, &wr, &m);
            }
            pos += sz;
        }
        free(fb);
    }
    /* keep_ files of markers whose segment is still here (or retained by the change feed) are kept; the rest went with theirs */
    uint64_t lowest = UINT64_MAX;
    for (size_t k = 0; k < rp->nsegs; k++)
        if (rp->segs[k].first)
            lowest = MIN(lowest, rp->segs[k].first);
    bool feed_on = atomic_load(&db->feed_on);
    uint64_t feed_fl = 0;
    if (feed_on) {
        pthread_mutex_lock(&db->feed_lock);
        feed_fl = db->feed_floor_event;
        pthread_mutex_unlock(&db->feed_lock);
    }
    for (size_t i = 0; i < nkf; i++) {
        if (rc == 0 && kf[i].fno >= lowest && links_keep(db, kf[i].fno, kf[i].key))
            continue;
        if (rc == 0 && kf[i].fno < lowest && feed_on && kf[i].fno > feed_fl)
            continue; /* already retired into fwal_; feedclean owns its unlink */
        char kp[64];
        keep_path(kp, sizeof kp, kf[i].fno, kf[i].key);
        unlinkat(db->dirfd, kp, 0);
    }
    free(kf);
    for (size_t i = rp->nstg; rc == 0 && i-- > 0;) {
        bool named = false;
        for (size_t c = 0; c < rp->ncm && !named; c++)
            for (uint32_t f = 0; f < rp->cm[c].nf; f++)
                named |= rp->cm[c].f[f].key == rp->stg[i].key;
        if (!named) {
            char sp[40];
            stage_path(sp, sizeof sp, rp->stg[i].key);
            unlinkat(db->dirfd, sp, 0);
            stg_del(rp, rp->stg[i].key);
        }
    }
    uint64_t cap = hold_cap(rp);
    if (rc == 0 && rp->durable_next > cap)
        rp->durable_next = cap;
    return rc;
}

/* ------------------------------------------------------------------ apply */

static int apply_rows(eng *db, struct replica *rp, uint64_t seq, const wal_rec *wr, uint64_t pmax)
{
    /* One record is added under one hold of buf_lock, stamped with monotonic non-zero LSNs and published via
     * wal_appended once the whole record is in place: a query sees a committed record whole or not at all, and
     * snapshot_take's captured wal_appended strictly fences concurrent apply_commit + apply_rows. So the rows are
     * collected first (the skip of a replay takes db->lock, which sits above buf_lock) and added in one step. */
    wal_col_rows cr = {0};
    bool is_col = wr->kind == WAL_KIND_COL;
    if (is_col) {
        if (!rp->wal_dctx)
            rp->wal_dctx = ZSTD_createDCtx();
        int drc = wal_col_decode(wr->payload, wr->n, rp->wal_dctx, &cr);
        if (drc != 0)
            return drc;
    }
    size_t nrows = is_col ? (size_t)cr.nrows : (size_t)wr->n;
    /* rows older than a DROP that this replica applied already, in partitions that DROP retired, must not come back
     * from a segment a replay reads again (the part that would have said so is gone with the partition) */
    int64_t dmax = INT64_MIN;
    bool dropped = false;
    for (size_t i = 0; i < rp->rs.ndrops && eng_test_mutant != MUT_REPLICA_NO_DROP_SKIP; i++)
        if (wr->fno + wr->span - 1 < rp->rs.drops[i].pos) {
            dmax = dropped ? MAX(dmax, rp->rs.drops[i].until) : rp->rs.drops[i].until;
            dropped = true;
        }
    uint32_t scount = eng_series_count(db);
    /* Fast path for live single-series WAL_KIND_COL replication: zero per-row unpacking or temporary arrays. */
    if (is_col && !cr.ids && !dropped && seq > pmax) {
        if (cr.cs >= scount && (scount = eng_series_count(db)) <= cr.cs) {
            fprintf(stderr, "tsdb: %s: the record at position %" PRIu64 " names series %" PRIu32 ", which this replica's "
                            "SERIES lacks\n", db->dir, wr->fno, cr.cs);
            wal_col_rows_free(&cr);
            return TSDB_ERR_CORRUPT;
        }
        int ty = eng_series_type(db, cr.cs);
        if (lossy_mutant_get() == LOSSY_MUT_REPLICA_QUANT &&
            (ty == TSDB_FLOAT32 || ty == TSDB_FLOAT64) && lossy_batch_active(db, ty, NULL, cr.cs, nrows)) {
            quant_cfg bad = {.mode = QUANT_STEP10, .exp = 1};
            quant_vals(ty, cr.vals, cr.vals, nrows, &bad);
        }
        pthread_mutex_lock(&db->buf_lock);
        uint64_t app = atomic_load_explicit(&db->wal_appended, memory_order_relaxed);
        int rc = mt_reserve_rows(db->active, NULL, cr.cs, nrows);
        if (rc == 0)
            rc = mt_add(db->active, NULL, cr.cs, cr.ts, cr.vals, cr.w, nrows, app + 1, ty);
        if (rc == 0) {
            mt_note_fno(db->active, wr->fno, nrows);
            eng_ppos_rows(db, db->active, PPOS_SITE_APPLY, cr.ts, nrows, wr->fno, NULL);
            atomic_store_explicit(&db->wal_appended, app + nrows, memory_order_release);
        }
        pthread_mutex_unlock(&db->buf_lock);
        if (rc == 0 && cr.has_session && db->sess)
            sess_tab_record(db->sess, cr.session, cr.seq);
        wal_col_rows_free(&cr);
        if (rc)
            eng_fail(db, "applying a committed record to the memtable", ENOMEM);
        return rc;
    }
    enum { B = 256 };
    uint32_t ids_s[B];
    int64_t ts_s[B];
    uint64_t sl_s[B];
    int ty_s[B];
    uint32_t ix_s[B]; /* each row's index in the record: its position is wr->fno + ix (ppos) */
    uint32_t *ids = ids_s, *ix = ix_s;
    int64_t *ts = ts_s;
    uint64_t *sl = sl_s;
    int *ty = ty_s;
    void *heap = NULL;
    if (nrows > B) {
        heap = malloc(nrows * (sizeof *ids + sizeof *ts + sizeof *sl + sizeof *ty + sizeof *ix));
        if (!heap) {
            wal_col_rows_free(&cr);
            eng_fail(db, "applying a committed record to the memtable", ENOMEM);
            return TSDB_ERR_NOMEM;
        }
        sl = heap;
        ts = (int64_t *)(sl + nrows);
        ids = (uint32_t *)(ts + nrows);
        ty = (int *)(ids + nrows);
        ix = (uint32_t *)(ty + nrows);
    }
    int64_t cached_p = 0;
    uint64_t cached_seq = 0;
    bool have = false;
    const uint8_t *r = wr->payload;
    size_t k = 0;
    int rc = 0;
    for (size_t i = 0; i < nrows; i++) {
        uint32_t id;
        int64_t t;
        uint64_t slot;
        if (is_col) {
            id = cr.ids ? cr.ids[i] : cr.cs;
            t = cr.ts[i];
            slot = slot_get(cr.vals, cr.w, i);
        } else {
            wal_row(r, &id, &t, &slot);
            r += WAL_ROW;
        }
        if (id >= scount && (scount = eng_series_count(db)) <= id) {
            fprintf(stderr, "tsdb: %s: the record at position %" PRIu64 " names series %" PRIu32 ", which this replica's "
                            "SERIES lacks\n", db->dir, wr->fno, id);
            free(heap);
            wal_col_rows_free(&cr);
            return TSDB_ERR_CORRUPT;
        }
        if (dropped) {
            int64_t lo, end;
            partition_range(db, partition_of(db, id, t), &lo, &end);
            if (end <= dmax)
                continue;
        }
        if (seq <= pmax) { /* a replay: rows a part of this segment holds already must not come back */
            int64_t p = partition_of(db, id, t);
            if (!have || p != cached_p) {
                pthread_mutex_lock(&db->lock);
                cached_seq = partition_wal_seq(db, p);
                pthread_mutex_unlock(&db->lock);
                cached_p = p;
                have = true;
            }
            if (cached_seq >= seq && eng_test_mutant != MUT_REPLICA_NO_REPLAY_SKIP)
                continue;
        }
        ids[k] = id, ts[k] = t, sl[k] = slot, ty[k] = eng_series_type(db, id), ix[k] = (uint32_t)i;
        k++;
    }
    if (k > 0) {
        pthread_mutex_lock(&db->buf_lock);
        uint64_t app = atomic_load_explicit(&db->wal_appended, memory_order_relaxed);
        rc = mt_reserve_rows(db->active, ids, 0, k);
        /* planted (test_replica case_atomic): the first half of the record published on its own */
        size_t split = eng_test_mutant == MUT_REPLICA_APPLY_SPLIT ? k / 2 : k;
        for (size_t a = 0; rc == 0 && a < k;) {
            size_t b = a + 1;
            while (b < k && ty[b] == ty[a] && b != split)
                b++;
            if (lossy_mutant_get() == LOSSY_MUT_REPLICA_QUANT &&
                (ty[a] == TSDB_FLOAT32 || ty[a] == TSDB_FLOAT64) &&
                lossy_batch_active(db, ty[a], ids + a, 0, b - a)) {
                quant_cfg bad = {.mode = QUANT_STEP10, .exp = 1};
                for (size_t j = a; j < b; j++) {
                    if (ty[j] == TSDB_FLOAT32) {
                        float fv;
                        memcpy(&fv, &sl[j], 4);
                        quant_vals(TSDB_FLOAT32, &fv, &fv, 1, &bad);
                        memcpy(&sl[j], &fv, 4);
                    } else {
                        double dv;
                        memcpy(&dv, &sl[j], 8);
                        quant_vals(TSDB_FLOAT64, &dv, &dv, 1, &bad);
                        memcpy(&sl[j], &dv, 8);
                    }
                }
            }
            rc = mt_add(db->active, ids + a, 0, ts + a, sl + a, 8, b - a, app + a + 1, ty[a]);
            a = b;
            if (rc == 0 && a == split && split > 0 && split < k) {
                atomic_store_explicit(&db->wal_appended, app + split, memory_order_release);
                pthread_mutex_unlock(&db->buf_lock);
                RP_HOOK(db, RH_ROWS_SPLIT);
                pthread_mutex_lock(&db->buf_lock);
            }
        }
        if (rc == 0) {
            mt_note_fno(db->active, wr->fno, nrows);
            eng_ppos_rows(db, db->active, PPOS_SITE_APPLY, ts, k, wr->fno, ix);
            atomic_store_explicit(&db->wal_appended, app + k, memory_order_release);
        }
        pthread_mutex_unlock(&db->buf_lock);
        if (rc)
            eng_fail(db, "applying a committed record to the memtable", ENOMEM);
    }
    if (rc == 0 && is_col && cr.has_session && db->sess)
        sess_tab_record(db->sess, cr.session, cr.seq);
    free(heap);
    wal_col_rows_free(&cr);
    return rc;
}

/* The objects' oids of a COLD (n x MK_OID bytes, malloc'd), as ecapply_cold_decide takes them */
static int cold_oids(const mk_cold *c, uint8_t **out, uint32_t *n)
{
    uint8_t *o = malloc((size_t)(c->nobjs ? c->nobjs : 1) * MK_OID);
    if (!o)
        return TSDB_ERR_NOMEM;
    size_t pos = 0;
    uint32_t k = 0;
    mk_cold_obj ob;
    while (k < c->nobjs && mk_cold_obj_next(c, &pos, &ob))
        memcpy(o + (size_t)k++ * MK_OID, ob.oid, MK_OID);
    *out = o;
    *n = k;
    return 0;
}

/* A committed COLD (R8; design-cluster-data.md 2.3 step 6): carried out by ecapply_cold (r8h), which records it in
 * RSTATE (rs_cold_begin, rs_cold_done) and may let go of rp->mu (replica_mu_drop: RP_AGAIN when a cut came). Its
 * files are staged (cm_add held the position back until they were). A replay skips one at or below `done`; one in
 * `doing` is decided by what is listed (its swap takes no block numbers, so rs_settle_doing cannot tell). */
static int apply_cold(eng *db, struct replica *rp, uint64_t seq, const wal_rec *wr, const mk *m)
{
    uint64_t last = wr->fno + wr->span - 1;
    size_t ci = rp->ncm;
    for (size_t i = 0; i < rp->ncm; i++)
        if (rp->cm[i].last == last)
            ci = i;
    if (last <= rp->rs.done)
        return 0; /* a replay: carried out already */
    int rc = 0;
    if (rp->rs.cold_pos == last) {
        if (rp->rs.cold_key != m->u.cold.key && eng_test_mutant != MUT_REPLICA_COLD_KEY_ANY) {
            fprintf(stderr, "tsdb: %s: RSTATE says the COLD at position %" PRIu64 " carries key %" PRId64 " out, the "
                            "marker there names key %" PRId64 "\n", db->dir, last, rp->rs.cold_key, m->u.cold.key);
            return TSDB_ERR_CORRUPT;
        }
        if (m->flags & MK_COLD_SUMMARY) {
            rc = ecapply_cold_decide_summary(db, &m->u.cold);
        } else {
            uint8_t *oids;
            uint32_t n;
            if ((rc = cold_oids(&m->u.cold, &oids, &n)) != 0)
                return rc;
            rc = ecapply_cold_decide_ex(db, m->u.cold.key, oids, n, m->u.cold.retired, m->u.cold.nretired);
            free(oids);
        }
        if (rc < 0) {
            fprintf(stderr, "tsdb: %s: the COLD at position %" PRIu64 " (key %" PRId64 ") was being carried out and what "
                            "is listed does not say whether it was\n", db->dir, last, m->u.cold.key);
            return rc;
        }
        if (rc == 1) { /* it was: only the record is left to write */
            ecdigest_cold_rebind_ex(db, m->u.cold.key, m->u.cold.z, m->u.cold.retired, m->u.cold.nretired);
            rc = rs_cold_done(db, last);
            if (rc == 0 && ci < rp->ncm)
                cm_remove(db, rp, ci, true);
            return rc;
        }
    }
    rp->mk_seq = seq;
    rc = ecapply_cold(db, last, m);
    rp->mk_seq = 0;
    if (rc) /* RP_AGAIN included: the marker is read again, its files stay staged */
        return rc;
    ci = rp->ncm; /* found again: rp->mu may have been let go */
    for (size_t i = 0; i < rp->ncm; i++)
        if (rp->cm[i].last == last)
            ci = i;
    if (rp->rs.done < last && (rc = rs_cold_done(db, last)) != 0) /* the stub (and an apply that wrote none) */
        return rc;
    if (ci < rp->ncm)
        cm_remove(db, rp, ci, true);
    return 0;
}

/* One marker, in position order, once committed. Every type is applied in a way a replay can repeat: a restart applies
 * the markers of the segments it still holds again, from the floor. SERIES and STATE entries the dictionary holds
 * already are checked and skipped, RETENTION and CLASS records by the offset they have in their file, NOW only
 * moves the clock up. COMMIT and DROP are applied by apply_commit and apply_drop (staged files, RSTATE), EPOCH sets the
 * epoch and its position. The reserved types and unknown ones are skipped, as every replay does. */
static int apply_marker(eng *db, struct replica *rp, uint64_t seq, const wal_rec *wr)
{
    mk m;
    int rc = mk_decode(wr->payload, wr->n, &m);
    if (rc != 0) {
        fprintf(stderr, "tsdb: %s: the marker at position %" PRIu64 " does not decode: the replica's log is damaged\n", db->dir,
                wr->fno);
        return rc;
    }
    if (m.span != wr->span) {
        fprintf(stderr, "tsdb: %s: the marker at position %" PRIu64 " has span %" PRIu64 " in its header and %" PRIu32 " in its "
                        "payload\n", db->dir, wr->fno, wr->span, m.span);
        return TSDB_ERR_CORRUPT;
    }
    switch (m.type) {
    case MK_NOW:
        if (eng_test_mutant != MUT_REPLICA_NO_NOW_MARKER)
            replica_now_advance(db, m.u.now.now_ms);
        return 0;
    case MK_SERIES:
        return eng_series_apply(db, m.u.series.name, m.u.series.name_len, (int)m.u.series.vtype, m.u.series.sflags,
                                m.u.series.id);
    case MK_SESSION:
        if (db->sess)
            sess_tab_record(db->sess, m.u.session.session, m.u.session.seq);
        return 0;
    case MK_STATE:
        return eng_state_apply(db, m.u.state.name, m.u.state.name_len, m.u.state.id);
    case MK_RETENTION:
        return eng_retention_apply(db, m.u.retention.series, m.u.retention.limit_ms, m.u.retention.record_off);
    case MK_LOSSY:
        if (m.flags & MK_LOSSY_SUMMARY) {
            if (m.flags & MK_LOSSY_RULE)
                return lossy_apply_summary_rule_marker(db, &m.u.lossy);
            if (m.flags & MK_LOSSY_RULE_DROP)
                return lossy_apply_summary_rule_drop_marker(db, &m.u.lossy);
            return lossy_apply_summary_marker(db, &m.u.lossy);
        }
        if (m.flags & MK_LOSSY_CREATE)
            return lossy_apply_create_marker(db, &m.u.lossy);
        if (m.flags & MK_LOSSY_RULE)
            return lossy_apply_rule_marker(db, &m.u.lossy);
        if (m.flags & MK_LOSSY_RULE_DROP)
            return lossy_apply_rule_drop_marker(db, &m.u.lossy);
        return lossy_apply_marker(db, &m.u.lossy);
    case MK_CLASS: {
        /* the purge (a merge, seconds) without rp->mu (R3b M2); then the record under it, unless a cut came */
        uint64_t gen = rp->cut_gen;
        pthread_mutex_unlock(&rp->mu);
        rc = cls_purge(db, m.u.cls.series, (int)m.u.cls.cls, m.u.cls.at, m.u.cls.record_off);
        RP_HOOK(db, RH_CLASS);
        pthread_mutex_lock(&rp->mu);
        if (rp->cut_gen != gen)
            return RP_AGAIN;
        return rc ? rc : cls_apply(db, m.u.cls.series, (int)m.u.cls.cls, m.u.cls.at, m.u.cls.record_off);
    }
    case MK_COMMIT:
        return apply_commit(db, rp, seq, wr, &m);
    case MK_DROP:
        return apply_drop(db, rp, seq, wr, &m);
    case MK_COLD:
        return apply_cold(db, rp, seq, wr, &m);
    case MK_DIGEST:
        return ecdigest_apply(db, wr->fno + wr->span - 1, &m);
    case MK_GC:
        return ecgcmk_apply(db, wr->fno + wr->span - 1, &m);
    case MK_UNSETTLE:
        return ec_unsettle_apply(db, wr->fno + wr->span - 1, &m);
    case MK_DROP_OBJ:
        return ec_salvage_apply(db, wr->fno + wr->span - 1, &m);
    case MK_FEED_SLOT:
        return atomic_load(&db->feed_on) ? feedslot_apply_marker(db, wr->fno, &m.u.fslot) : 0;
    case MK_EPOCH:
        /* The marker sits in the segment its epoch names, (e << 40) (6.2 step 3): segments only go up, so epochs do too,
         * and a record of a lower epoch's leader cannot pass as the new one's. */
        if ((seq >> 40) != m.u.epoch.epoch && eng_test_mutant != MUT_REPLICA_EPOCH_SEG) {
            fprintf(stderr, "tsdb: %s: the EPOCH marker at position %" PRIu64 " names epoch %" PRIu64 " (the log was at %" PRIu64
                            ", the marker is in segment %" PRIx64 "): the replica's log is damaged\n", db->dir, wr->fno,
                    m.u.epoch.epoch, rp->epoch, seq);
            return TSDB_ERR_CORRUPT;
        }
        rp->epoch = m.u.epoch.epoch;
        rp->epoch_pos = wr->fno;
        return 0;
    default:
        return 0; /* the reserved types and unknown ones */
    }
}

static int rp_read_at(eng *db, struct replica *rp, uint64_t seq, uint64_t off, size_t want)
{
    rp->rbuf_len = 0;
    if (rp->rfd < 0 || rp->rfd_seq != seq) {
        rfd_close(rp);
        char name[64];
        wal_name(name, sizeof name, seq);
        rp->rfd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
        if (rp->rfd < 0)
            return TSDB_ERR_IO;
        rp->rfd_seq = seq;
    }
    if (want > rp->rcap) {
        uint8_t *b = realloc(rp->rbuf, want);
        if (!b)
            return TSDB_ERR_NOMEM;
        rp->rbuf = b;
        rp->rcap = want;
    }
    size_t got = 0;
    while (got < want) {
        ssize_t r = pread(rp->rfd, rp->rbuf + got, want - got, (off_t)(off + got));
        if (r < 0 && errno == EINTR)
            continue;
        if (r <= 0)
            return TSDB_ERR_IO;
        rp->apply_reads++;
        got += (size_t)r;
    }
    rp->rbuf_seq = seq;
    rp->rbuf_off = off;
    rp->rbuf_len = want;
    return 0;
}

static int replica_apply_locked(eng *db, struct replica *rp, uint64_t commit)
{
    int rc = eng_check(db);
    uint64_t pmax = 0;
    pthread_mutex_lock(&db->lock);
    for (size_t i = 0; i < db->nparts; i++)
        pmax = MAX(pmax, db->parts[i]->wal_seq);
    pthread_mutex_unlock(&db->lock);
    while (rc == 0) {
        rseg cur;
        if (rp->apply_seq == 0 || !segs_find(rp, rp->apply_seq, &cur)) {
            if (!segs_after(rp, rp->apply_seq, &cur))
                break;
            rp->apply_seq = cur.seq;
            rp->apply_off = 0;
        }
        if (rp->apply_off >= cur.len) { /* the end of what the segment holds: sealed when a later one exists */
            rseg nx;
            if (!segs_after(rp, cur.seq, &nx))
                break;
            rp->apply_seq = nx.seq;
            rp->apply_off = 0;
            continue;
        }
        wal_rec wr;
        size_t sz = 0;
        /* Reuse the buffered RP_CHUNK window across consecutive records of the same segment; only refill when
         * apply_off leaves the window or the next record extends past the buffered bytes (e.g. chunk boundary or
         * record > RP_CHUNK). replica_cut() clears rbuf_len via rfd_close(). */
        if (rp->rbuf_len > 0 && rp->rbuf_seq == cur.seq && rp->apply_off >= rp->rbuf_off &&
            rp->apply_off < rp->rbuf_off + rp->rbuf_len) {
            size_t delta = (size_t)(rp->apply_off - rp->rbuf_off);
            size_t avail = (size_t)MIN((uint64_t)(rp->rbuf_len - delta), cur.len - rp->apply_off);
            const uint8_t *rec = rp->rbuf + delta;
            if (avail >= WAL_HDR && rec_size(rec) <= avail)
                sz = wal_record(rec, avail, cur.seq, rp->apply_off, &wr);
        }
        if (sz == 0) {
            size_t want = (size_t)MIN((uint64_t)RP_CHUNK, cur.len - rp->apply_off);
            bool have_at = rp->rbuf_len >= want && rp->rbuf_seq == cur.seq && rp->rbuf_off == rp->apply_off;
            if (!have_at && (rc = rp_read_at(db, rp, cur.seq, rp->apply_off, want)) != 0)
                break;
            size_t avail = (size_t)MIN((uint64_t)rp->rbuf_len, cur.len - rp->apply_off);
            sz = wal_record(rp->rbuf, avail, cur.seq, rp->apply_off, &wr);
            if (sz == 0 && avail >= WAL_HDR) { /* a record larger than the chunk */
                size_t need = rec_size(rp->rbuf);
                if (need > avail && rp->apply_off + need <= cur.len) {
                    if ((rc = rp_read_at(db, rp, cur.seq, rp->apply_off, need)) != 0)
                        break;
                    sz = wal_record(rp->rbuf, need, cur.seq, rp->apply_off, &wr);
                }
            }
        }
        if (sz == 0) {
            fprintf(stderr, "tsdb: %s: the record at offset %" PRIu64 " of segment %" PRIx64 " fails its checks: the "
                            "replica's log is damaged\n", db->dir, rp->apply_off, cur.seq);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        if (wr.fno != rp->apply_next && eng_test_mutant != MUT_REPLICA_NO_APPLY_CONTIG) {
            fprintf(stderr, "tsdb: %s: the record at offset %" PRIu64 " of segment %" PRIx64 " has number %" PRIu64
                            ", not %" PRIu64 ": the replica's log is damaged\n", db->dir, rp->apply_off, cur.seq, wr.fno,
                    rp->apply_next);
            rc = TSDB_ERR_CORRUPT;
            break;
        }
        uint64_t last = wr.fno + wr.span - 1;
        if (eng_test_mutant == MUT_REPLICA_EARLY_SEAL && (rc = switch_memtable(db, rp, cur.seq)) != 0)
            break; /* planted: the old segment seals when the cursor reaches the next, committed or not */
        if (last > commit || (last + 1 > rp->durable_next && eng_test_mutant != MUT_REPLICA_NO_DURABLE_GATE))
            break;
        /* The memtable switches (and so the old segment seals) only here, at the first COMMITTED record of a later
         * segment: a record that may still be cut must not seal anything. The new leader that cut it holds every
         * committed record, so it holds this segment's first record and starts a segment above it: nobody appends to a
         * sealed segment, which replica_append refuses (rows added to a flushed segment would be skipped by the next
         * replay, which skips what a part of the segment holds). */
        if ((rc = switch_memtable(db, rp, cur.seq)) != 0)
            break;
        /* The clock is the leader's NOW markers (design-cluster.md 5.4, C10), not the commit_ms of a record: the leader
         * stamps commit_ms with its wall clock, which its retention clock (opt.clock_ms, the floor) need not follow. */
        if (eng_test_mutant == MUT_REPLICA_COMMIT_CLOCK) /* planted: the clock follows every record's commit_ms */
            replica_now_advance(db, wr.commit_ms);
        if (wal_rec_is_rows(&wr))
            RP_HOOK(db, RH_ROWS_HELD);
        rc = wal_rec_is_rows(&wr) ? apply_rows(db, rp, cur.seq, &wr, pmax) : apply_marker(db, rp, cur.seq, &wr);
        if (rc == RP_AGAIN) { /* a cut came while the marker's slow part ran without rp->mu: read again from the cursor */
            rp->rbuf_len = 0;
            rc = 0;
            continue;
        }
        if (rc == RP_STOP) { /* interrupted by clean stop/reset: leave apply_next before this marker, no eng_fail */
            rc = TSDB_ERR_STOPPED;
            break;
        }
        if (rc)
            break;
        rp->apply_off += sz;
        rp->apply_next = wr.fno + wr.span;
        rp->napplied++;
        if (atomic_load(&db->feed_on)) {
            if ((wal_rec_is_rows(&wr) ||
                 (wr.kind == WAL_KIND_MARKER &&
                  (wr.mtype == MK_COMMIT || wr.mtype == MK_DROP || wr.mtype == MK_RETENTION))) &&
                wr.span > 0)
                atomic_store_explicit(&db->feed_data_fno, wr.fno + wr.span - 1, memory_order_release);
            feed_read_wake();
        }
        /* Between records the applier lets another thread that wants rp->mu (an append, a sync, a stage) have it, so a
         * commit point that moves over many row records does not stall the ACKs behind them (r3g REVIEW F2). A row
         * record is applied whole under rp->mu: a cut must not remove a record whose rows are half in the memtable.
         * The yield needs no cut_gen check: a cut cannot go below apply_next, and the loop reads again from the
         * cursor, which the cut keeps right. The waiter says it waits (mu_want), and the applier steps aside until it
         * has the lock: glibc's mutex is not fair, and an unlock followed by a lock would keep it. */
        if ((atomic_load(&rp->mu_want) != 0 || replica_test_apply_hook) && eng_test_mutant != MUT_REPLICA_ROWS_HOLD_MU) {
            pthread_mutex_unlock(&rp->mu);
            for (int i = 0; i < 1000 && atomic_load(&rp->mu_want) != 0; i++)
                sched_yield();
            RP_HOOK(db, RH_ROWS_YIELD);
            pthread_mutex_lock(&rp->mu);
        } else if (replica_test_apply_hook)
            RP_HOOK(db, RH_ROWS_YIELD); /* the planted mutant: rp->mu held */
    }
    if (rc && rc != TSDB_ERR_STOPPED && !atomic_load(&db->failed))
        eng_fail(db, "applying the replica's log", EIO); /* it cannot go on from a record it cannot apply */
    return rc;
}

int replica_apply(eng *db, uint64_t commit)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    if (eng_test_mutant == MUT_REPLICA_APPLY_ALL) /* planted: apply above the commit point */
        commit = UINT64_MAX;
    pthread_mutex_lock(&rp->apply_mu);
    pthread_mutex_lock(&rp->mu);
    int rc = replica_apply_locked(db, rp, commit);
    pthread_mutex_unlock(&rp->mu); /* appends and syncs wait for rp->mu: RSTATE's fdatasync runs without it */
    if (rc == 0)
        rc = kept_save(db, rp);
    pthread_mutex_unlock(&rp->apply_mu);
    return rc;
}

/* The three ends are read without a lock: the driver acknowledges by them while an apply holds rp->mu. Each is
 * written under rp->mu as one store, so a reader sees a value the end had (a cut may lower the log and durable ends). */
uint64_t replica_log_end(eng *db) { return atomic_load(&db->rp->log_next) - 1; }

uint64_t replica_durable_end(eng *db) { return atomic_load(&db->rp->durable_next) - 1; }

uint64_t replica_applied_end(eng *db)
{
    uint64_t n = atomic_load(&db->rp->apply_next);
    return n > 0 ? n - 1 : 0;
}

uint64_t replica_floor_saved_get(const eng *db)
{
    return db && db->rp ? atomic_load(&db->rp->floor_saved) : 0;
}

uint64_t replica_stage_key(const char *name) { return stage_key(name); }
void replica_keep_path(char *buf, size_t cap, uint64_t fno, uint64_t key) { keep_path(buf, cap, fno, key); }
void replica_stage_name(char *buf, size_t cap, uint64_t key) { stage_path(buf, cap, key); }

int replica_list_segs(eng *db, uint64_t above, uint64_t **out, size_t *n, size_t *cap)
{
    if (!db || !db->rp)
        return 0;
    int rc = 0;
    pthread_mutex_lock(&db->rp->segs_mu);
    for (size_t i = 0; i < db->rp->nsegs; i++) {
        if (db->rp->segs[i].seq <= above)
            continue;
        if (*n == *cap) {
            size_t nc = *cap ? *cap * 2 : 64;
            uint64_t *x = realloc(*out, nc * sizeof *x);
            if (!x) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            *out = x;
            *cap = nc;
        }
        (*out)[(*n)++] = db->rp->segs[i].seq;
    }
    pthread_mutex_unlock(&db->rp->segs_mu);
    return rc;
}

uint64_t eng_feed_deliverable_fno(eng *db)
{
    if (!db)
        return 0;
    if (db->rp)
        return replica_applied_end(db);
    uint64_t d = atomic_load(&db->wal_durable);
    if (eng_jr(db)) {
        uint64_t c = atomic_load(&db->lead_commit);
        return MIN(d, c);
    }
    return d;
}

void eng_feed_set_isr_free_pct(eng *db, uint32_t pct)
{
    if (db)
        atomic_store_explicit(&db->feed_isr_free_pct, pct > 100 ? 100 : pct, memory_order_release);
}

/* ----------------------------------------------------------------- append */

/* Header-only parse of a WAL record already sealed by wal_seal() or verified by wal_record(). Checks structural bounds
 * without recomputing xxh64 or the header check. */
size_t wal_rec_hdr(const uint8_t *p, size_t avail, wal_rec *r)
{
    if (avail < WAL_HDR)
        return 0;
    uint32_t w = load32(p), kind = w >> 28, n = w & 0x0fffffffu;
    uint64_t fno;
    int64_t commit_ms;
    memcpy(&fno, p + 16, 8);
    memcpy(&commit_ms, p + 24, 8);
    size_t body;
    uint64_t span;
    uint16_t mtype = 0, mflags = 0;
    if (kind == WAL_KIND_ROWS) {
        if (n == 0 || n > (avail - WAL_HDR) / WAL_ROW)
            return 0;
        body = (size_t)n * WAL_ROW;
        span = n;
    } else if (kind == WAL_KIND_MARKER) {
        if (n < WAL_MARKER_HDR || n % 4 != 0 || n > avail - WAL_HDR)
            return 0;
        body = n;
        memcpy(&mtype, p + WAL_HDR, 2);
        memcpy(&mflags, p + WAL_HDR + 2, 2);
        span = load32(p + WAL_HDR + 4);
        if (span == 0)
            return 0;
    } else if (kind == WAL_KIND_COL) {
        uint32_t nrows = 0;
        if (n > avail - WAL_HDR || !wal_col_header_valid(p + WAL_HDR, n, &nrows))
            return 0;
        body = n;
        span = nrows;
    } else {
        return 0;
    }
    if (fno == 0 || fno >= FNO_LIMIT)
        return 0;
    r->kind = kind;
    r->n = n;
    r->fno = fno;
    r->span = span;
    r->commit_ms = commit_ms;
    r->payload = p + WAL_HDR;
    r->mtype = mtype;
    r->mflags = mflags;
    return WAL_HDR + body;
}

static int replica_append_impl(eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len, bool verified)
{
    struct replica *rp = db->rp;
    if (!rp || seq == 0)
        return TSDB_ERR_INVALID;
    if (len == 0)
        return 0;
    rp_lock(rp);
    int rc = eng_check(db);
    const uint8_t *p = buf;
    uint64_t next = db->fno_next, first = 0;
    bool has_ship = false;
    for (size_t pos = 0; rc == 0 && pos < len;) {
        wal_rec wr;
        size_t sz = verified ? wal_rec_hdr(p + pos, len - pos, &wr)
                             : wal_record(p + pos, len - pos, seq, off + pos, &wr);
        if (sz == 0) {
            rc = TSDB_ERR_CORRUPT; /* a record that fails its checks is not the leader's: refused whole */
            break;
        }
        if (wr.fno != next || wr.fno >= FNO_BOUND_MAX || wr.span >= FNO_BOUND_MAX - wr.fno) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        if (wr.kind == WAL_KIND_MARKER && (wr.mtype == MK_COMMIT || wr.mtype == MK_COLD))
            has_ship = true;
        if (!first)
            first = wr.fno;
        next = wr.fno + wr.span;
        pos += sz;
    }
    bool have = db->wal_fd >= 0, fresh = false;
    if (rc == 0) {
        if (have && seq == db->wal_seq)
            rc = off == db->wal_off && (seq > rp->sealed_seq || eng_test_mutant == MUT_REPLICA_NO_SEALED_RULE) ? 0 : TSDB_ERR_INVALID;
        else if ((seq > rp->sealed_seq || eng_test_mutant == MUT_REPLICA_NO_SEALED_RULE) && (!have || seq > db->wal_seq))
            rc = off == 0 ? 0 : TSDB_ERR_INVALID, fresh = true;
        else
            rc = TSDB_ERR_INVALID;
    }
    if (rc == 0 && fresh) {
        /* a torn tail is a torn append only in the newest segment (wal_check_order): the old one is durable first */
        if (have) {
            if (db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_ROT_SYNC && tsdb_fdatasync(db->wal_fd) != 0) {
                eng_fail(db, "replica WAL fdatasync", errno);
                rc = TSDB_ERR_IO;
            } else {
                if (first > rp->synced_next)
                    rp->synced_next = first;
                durable_raise(rp, first);
                close(db->wal_fd);
                db->wal_fd = -1;
            }
        }
        int fd = -1;
        if (rc == 0 && (rc = wal_open_segment(db, seq, &fd)) == 0) {
            db->wal_fd = fd;
            if (eng_test_mutant == MUT_REPLICA_WALSEQ_UNLOCKED) { /* planted: the write of the race TSan found */
                db->wal_seq = seq;
            } else {
                pthread_mutex_lock(&db->buf_lock); /* manifest_publish reads it under buf_lock (wal_active) */
                db->wal_seq = seq;
                pthread_mutex_unlock(&db->buf_lock);
            }
            db->wal_off = 0;
            if ((rc = segs_push(rp, seq, 0, 0)) != 0)
                eng_fail(db, "listing a new segment", ENOMEM);
        }
    }
    if (rc == 0) {
        eng_io_obs_fn io_obs = atomic_load_explicit(&eng_io_obs, memory_order_acquire);
        int io_tok = -1;
        int64_t wt0 = 0;
        if (io_obs) {
            io_tok = io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
            wt0 = eng_mono_ns();
        }
        if (write_full(db->wal_fd, buf, len) != 0) {
            int werr = errno;
            if (io_obs)
                io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
            eng_fail(db, "replica WAL write", werr);
            rc = TSDB_ERR_IO;
        } else if (io_obs) {
            int64_t wns = eng_mono_ns() - wt0;
            io_obs(db->cvol_num, ENG_IO_WRITE, len, wns > 0 ? wns : 0);
            io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
        }
    }
    if (rc == 0) {
        db->wal_off += len;
        pthread_mutex_lock(&db->buf_lock); /* manifest_publish reads it under buf_lock (the flusher's thread) */
        db->fno_next = next;
        pthread_mutex_unlock(&db->buf_lock);
        rp->log_next = next;
        if (eng_test_mutant == MUT_REPLICA_ACK_UNSYNCED) /* planted: acknowledge what is not synced */
            rp->durable_next = next;
        pthread_mutex_lock(&rp->segs_mu);
        rseg *s = &rp->segs[rp->nsegs - 1];
        if (!s->first)
            s->first = first;
        s->len = db->wal_off;
        pthread_mutex_unlock(&rp->segs_mu);
        atomic_fetch_add_explicit(&db->st_wal_bytes, len, memory_order_relaxed);
        /* COMMIT and COLD markers among them: their files must be staged before their positions count as durable */
        if (has_ship) {
            for (size_t pos = 0; pos < len && rc == 0;) {
                wal_rec wr;
                size_t sz = wal_rec_hdr(p + pos, len - pos, &wr);
                mk m;
                if (wr.kind == WAL_KIND_MARKER && (wr.mtype == MK_COMMIT || wr.mtype == MK_COLD) &&
                    (rc = mk_decode(wr.payload, wr.n, &m)) == 0 && mk_ships(&m))
                    rc = cm_add(rp, &wr, &m);
                pos += sz;
            }
            if (rc)
                eng_fail(db, "a COMMIT or COLD marker that cannot be tracked", EIO);
        }
    }
    pthread_mutex_unlock(&rp->mu);
    if (rc == 0 && fresh) /* readers of the directory start on the new segment, as at a writer's (mt_flush); no I/O
                             under rp->mu. A failed write fails the engine; NOMEM returns without (the record is
                             durable, the caller stops the volume all the same). */
        rc = manifest_publish(db);
    return rc;
}

int replica_append(eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len)
{
    return replica_append_impl(db, seq, off, buf, len, false);
}

int replica_append_verified(eng *db, uint64_t seq, uint64_t off, const void *buf, size_t len)
{
    return replica_append_impl(db, seq, off, buf, len, true);
}

void (*replica_test_sync_hook)(eng *db); /* test hook: runs after the fdatasync, before replica_sync takes its lock again */

int replica_sync(eng *db)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    rp_lock(rp);
    int rc = eng_check(db);
    if (rc || db->wal_fd < 0 || rp->durable_next >= db->fno_next) {
        pthread_mutex_unlock(&rp->mu);
        return rc;
    }
    if (rp->synced_next >= db->fno_next) {
        durable_raise(rp, rp->synced_next);
        pthread_mutex_unlock(&rp->mu);
        return 0;
    }
    int fd = db->opt.fsync ? dup(db->wal_fd) : -1;
    uint64_t target = db->fno_next, gen = rp->cut_gen;
    pthread_mutex_unlock(&rp->mu);
    if (db->opt.fsync) {
        eng_wal_sync_fn obs = atomic_load_explicit(&eng_wal_sync_obs, memory_order_acquire);
        eng_io_obs_fn io_obs = atomic_load_explicit(&eng_io_obs, memory_order_acquire);
        int io_tok = -1;
        int64_t t0 = (obs || io_obs) ? eng_mono_ns() : 0;
        if (io_obs)
            io_tok = io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_BEGIN, 0, 0);
        int err = fd < 0 ? errno : tsdb_fdatasync(fd) != 0 ? errno : 0;
        if (fd >= 0)
            close(fd);
        if (err) {
            if (io_obs)
                io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
            eng_fail(db, "replica WAL fdatasync", err);
            return TSDB_ERR_IO;
        }
        if (obs || io_obs) {
            int64_t dt = eng_mono_ns() - t0;
            if (obs)
                obs(dt);
            if (io_obs) {
                io_obs(db->cvol_num, ENG_IO_SYNC, 0, dt > 0 ? dt : 0);
                io_obs(db->cvol_num, ENG_IO_ACTIVE_WRITE_END, 0, io_tok);
            }
        }
        atomic_fetch_add_explicit(&db->st_wal_syncs, 1, memory_order_relaxed);
    }
    if (replica_test_sync_hook)
        replica_test_sync_hook(db);
    rp_lock(rp);
    /* gaps 9 and 12: a sync that began before a cut does not cover what was written again after it */
    uint64_t end = rp->cut_gen == gen || eng_test_mutant == MUT_REPLICA_NO_CUT_GEN ? target : MIN(target, rp->last_cut_next);
    end = MIN(end, db->fno_next);
    if (end > rp->synced_next)
        rp->synced_next = end;
    durable_raise(rp, rp->synced_next);
    pthread_mutex_unlock(&rp->mu);
    return 0;
}

/* -------------------------------------------------------------------- cut */

int replica_cut(eng *db, uint64_t last)
{
    struct replica *rp = db->rp;
    if (!rp)
        return TSDB_ERR_INVALID;
    rp_lock(rp);
    pthread_mutex_lock(&db->flush_lock); /* a flush unlinks segments and edits the list: the cut sees one list */
    int rc = eng_check(db);
    if (rc == 0 && last + 1 == db->fno_next) { /* nothing above it */
        pthread_mutex_unlock(&db->flush_lock);
        pthread_mutex_unlock(&rp->mu);
        return 0;
    }
    if (rc == 0 && last + 1 > db->fno_next)
        rc = TSDB_ERR_INVALID;
    if (rc == 0 && last + 1 < rp->apply_next) {
        fprintf(stderr, "tsdb: %s: a cut after position %" PRIu64 " is below the applied end %" PRIu64 ": refused\n",
                db->dir, last, rp->apply_next - 1);
        rc = TSDB_ERR_CORRUPT;
    }
    rseg *ss = NULL;
    size_t n = 0;
    if (rc == 0) {
        pthread_mutex_lock(&rp->segs_mu);
        n = rp->nsegs;
        ss = malloc((n ? n : 1) * sizeof *ss);
        if (ss && n)
            memcpy(ss, rp->segs, n * sizeof *ss);
        pthread_mutex_unlock(&rp->segs_mu);
        if (!ss)
            rc = TSDB_ERR_NOMEM;
    }
    /* the segment that holds `last` and the offset after its record */
    long t = -1;
    uint64_t off_cut = 0;
    for (long i = (long)n - 1; rc == 0 && i >= 0; i--)
        if (ss[i].first && ss[i].first <= last) {
            t = i;
            break;
        }
    if (rc == 0 && t >= 0) {
        char name[64];
        uint8_t *fb;
        size_t flen;
        wal_name(name, sizeof name, ss[t].seq);
        if ((rc = read_file(db->dirfd, name, &fb, &flen)) == 0) {
            bool found = false;
            for (size_t pos = 0; pos < flen && !found;) {
                wal_rec wr;
                size_t sz = wal_record(fb + pos, flen - pos, ss[t].seq, pos, &wr);
                if (sz == 0 || wr.fno + wr.span - 1 > last)
                    break;
                pos += sz;
                if (wr.fno + wr.span - 1 == last)
                    found = true, off_cut = pos;
            }
            free(fb);
            if (!found) {
                fprintf(stderr, "tsdb: %s: position %" PRIu64 " is not the end of a record: the cut is refused\n",
                        db->dir, last);
                rc = TSDB_ERR_CORRUPT;
            }
        }
    } else if (rc == 0 && (n == 0 || ss[0].first != last + 1)) {
        /* every segment lies above the cut: it must be exactly the start of the retained log */
        fprintf(stderr, "tsdb: %s: position %" PRIu64 " is not a record end of the retained log: the cut is refused\n",
                db->dir, last);
        rc = TSDB_ERR_CORRUPT;
    }
    if (rc == 0 && eng_test_mutant == MUT_REPLICA_KEEP_CUT) { /* planted: a cut that changes nothing on disk */
        free(ss);
        pthread_mutex_unlock(&db->flush_lock);
        pthread_mutex_unlock(&rp->mu);
        return 0;
    }
    /* Newest first, the directory synced after each: a file system may reorder unsynced unlinks, and a crash with the
     * newest segment present and a middle one gone would leave a hole in the log (the open refuses it). With a sync per
     * unlink a crash leaves a prefix of the log. A cut is rare. */
    for (long i = (long)n - 1; rc == 0 && i > t; i--) {
        char name[64];
        wal_name(name, sizeof name, ss[i].seq);
        if (unlinkat(db->dirfd, name, 0) != 0 && errno != ENOENT) {
            eng_fail(db, "removing a segment above a cut", errno);
            rc = TSDB_ERR_IO;
        } else if (eng_test_mutant != MUT_REPLICA_NO_CUT_DIRSYNC) { /* planted: no directory fsync */
            rc = eng_sync_dir(db, "fsync of the directory after a cut"); /* fails the engine itself */
        }
    }
    if (rc == 0 && t >= 0) {
        int fd = db->wal_fd >= 0 && db->wal_seq == ss[t].seq ? dup(db->wal_fd) : -1;
        if (fd < 0) {
            char name[64];
            wal_name(name, sizeof name, ss[t].seq);
            fd = openat(db->dirfd, name, O_RDWR | O_CLOEXEC);
        }
        if (fd < 0 || (ss[t].len != off_cut && ftruncate(fd, (off_t)off_cut) != 0) ||
            (db->opt.fsync && eng_test_mutant != MUT_REPLICA_NO_CUT_SYNC && tsdb_fdatasync(fd) != 0)) {
            eng_fail(db, "cutting a segment", errno);
            rc = TSDB_ERR_IO;
        }
        if (fd >= 0)
            close(fd);
    }
    if (rc == 0) {
        if (db->wal_fd >= 0)
            close(db->wal_fd);
        db->wal_fd = -1;
        if (t >= 0) {
            char name[64];
            wal_name(name, sizeof name, ss[t].seq);
            db->wal_fd = openat(db->dirfd, name, O_WRONLY | O_APPEND | O_CLOEXEC);
            if (db->wal_fd < 0) {
                eng_fail(db, "reopening a segment after a cut", errno);
                rc = TSDB_ERR_IO;
            }
            if (eng_test_mutant == MUT_REPLICA_CUT_WALSEQ_UNLOCKED) { /* planted: the cut's write unlocked (test_replica) */
                db->wal_seq = ss[t].seq;
            } else {
                pthread_mutex_lock(&db->buf_lock); /* manifest_publish reads it under buf_lock (wal_active) */
                db->wal_seq = ss[t].seq;
                pthread_mutex_unlock(&db->buf_lock);
            }
            db->wal_off = off_cut;
        } else {
            db->wal_off = 0;
        }
        pthread_mutex_lock(&rp->segs_mu);
        rp->nsegs = (size_t)(t + 1);
        if (t >= 0)
            rp->segs[t].len = off_cut;
        pthread_mutex_unlock(&rp->segs_mu);
        pthread_mutex_lock(&db->buf_lock);
        db->fno_next = last + 1;
        pthread_mutex_unlock(&db->buf_lock);
        rp->log_next = last + 1;
        for (size_t i = rp->ncm; i-- > 0;) /* the COMMIT markers above the cut never happened: their files go */
            if (rp->cm[i].first > last)
                cm_remove(db, rp, i, false);
        /* what stays was synced (the cut's own sync, the rotations'), but a COMMIT marker below the cut whose files are
         * not staged still holds it: a cut never acknowledges a marker without its files (r3e: the apply then failed) */
        rp->synced_next = last + 1;
        rp->durable_next = eng_test_mutant == MUT_REPLICA_CUT_NO_HOLD ? last + 1 : MIN(last + 1, hold_cap(rp));
        rp->cut_gen++;
        rp->last_cut_next = last + 1;
        /* the cursor: it is at the applied end, which is at or below the cut; if its segment went, it is at the end of
         * the segment that holds the cut */
        rseg dummy;
        if (rp->apply_seq && !segs_find(rp, rp->apply_seq, &dummy)) {
            rp->apply_seq = t >= 0 ? ss[t].seq : 0;
            rp->apply_off = t >= 0 ? off_cut : 0;
        }
        if (rp->act_seq && rp->act_seq > (t >= 0 ? ss[t].seq : 0) && !segs_find(rp, rp->act_seq, &dummy)) {
            /* the memtable of a segment the cut removed: nothing of it was applied (the cut is at or above the applied
             * end), so it is a placeholder again */
            pthread_mutex_lock(&db->buf_lock);
            if (db->active->rows == 0)
                db->active->wal_seq = 0, rp->act_seq = 0;
            pthread_mutex_unlock(&db->buf_lock);
        }
        rfd_close(rp);
        rp->rd_seq = 0;
    }
    free(ss);
    pthread_mutex_unlock(&db->flush_lock);
    pthread_mutex_unlock(&rp->mu);
    return rc;
}

/* ------------------------------------------------------------------- read */

size_t replica_read_win_min = 65536; /* test hook: the smallest read window, so a test reaches the growth of the window */

/* One read of segment r->seq (r->flen bytes of it are the log's) from position r->from: whole records from the one that
 * starts there, at most r->cap bytes unless the first is larger, scanned from byte r->pos0 (a record start at or
 * before it) in windows, never the whole segment: a catch-up in chunks costs the bytes it sends, not a square of the
 * segment. r->found says whether a record starts at r->from; r->tail_ok: a record that does not parse at the end is
 * where the writer's bytes end (a leader's newest segments, written while this reads), not damage. */
struct segrd {
    uint64_t seq, from, last;
    size_t flen, pos0, cap, start, next_off, outlen;
    bool tail_ok, found;
    uint8_t *out;
};

static int seg_scan_fd(int fd, struct segrd *r)
{
    size_t flen = r->flen, pos0 = r->pos0, cap = r->cap;
    uint64_t from = r->from;
    size_t win = MAX(cap, replica_read_win_min);
    uint8_t *fb = NULL;
    size_t blen = 0, outcap = 0;
    bool done = false;
    int rc = 0;
    while (rc == 0 && !done && pos0 < flen) {
        size_t want = MIN(win, flen - pos0);
        uint8_t *nb = realloc(fb, want);
        if (!nb) {
            rc = TSDB_ERR_NOMEM;
            break;
        }
        fb = nb;
        ssize_t got = pread(fd, fb, want, (off_t)pos0);
        if (got < 0 || (size_t)got != want) {
            rc = TSDB_ERR_IO;
            break;
        }
        blen = want;
        size_t pos = 0;
        bool window_end = pos0 + blen < flen; /* the file goes on beyond this window */
        while (pos < blen) {
            wal_rec wr;
            size_t sz = wal_record(fb + pos, blen - pos, r->seq, pos0 + pos, &wr);
            if (sz == 0) {
                if (window_end)
                    break; /* a record that does not fit the window: read from here with a larger one */
                if (r->tail_ok)
                    done = true; /* what the writer has written so far ends here */
                else
                    rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (!r->found) {
                if (wr.fno == from)
                    r->found = true, r->start = pos0 + pos;
                else if (wr.fno > from) {
                    rc = TSDB_ERR_INVALID; /* from is inside a record */
                    break;
                }
            }
            if (r->found) {
                if (r->outlen > 0 && r->outlen + sz > cap) {
                    done = true;
                    break;
                }
                if (r->outlen + sz > outcap) {
                    size_t nc = MAX(r->outlen + sz, outcap * 2);
                    uint8_t *no = realloc(r->out, nc);
                    if (!no) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    r->out = no, outcap = nc;
                }
                memcpy(r->out + r->outlen, fb + pos, sz);
                r->outlen += sz;
                r->last = wr.fno + wr.span - 1;
                r->next_off = pos0 + pos + sz;
            }
            pos += sz;
        }
        if (rc || done)
            break;
        if (pos == 0 && window_end)
            win *= 2; /* one record is larger than the window */
        pos0 += pos;
    }
    free(fb);
    return rc;
}

static int seg_scan(eng *db, struct segrd *r)
{
    char name[64];
    wal_name(name, sizeof name, r->seq);
    int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
    int rc = seg_scan_fd(fd, r);
    close(fd);
    return rc;
}

/* The newest WAL segment below `below` that is on disk (0: none), by a listing: a leader's kept segments need not
 * follow one another (a promotion begins the new leader's log at epoch << 40, above the replica's own segments) */
static int seg_below(eng *db, uint64_t below, uint64_t *prev)
{
    *prev = 0;
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return TSDB_ERR_IO;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t sq;
        int consumed = 0;
        if (!wal_file_name(e->d_name) || sscanf(e->d_name, "wal_%" SCNx64 ".log%n", &sq, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        if (sq < below && sq > *prev)
            *prev = sq;
    }
    int rc = errno ? TSDB_ERR_IO : 0; /* a readdir error is an error, never the end of the directory */
    closedir(d);
    return rc;
}

/* A writer's (a leader's) log by position: what it keeps of it (its retained segments, eng_leader_keep, and the ones
 * not flushed yet) and the current segment as far as the WAL writer role has written it, which is what the driver's
 * `bytes` hook has been handed already or is about to be. The segment that holds `from` is the newest whose first
 * record is at or below it. Numbers follow one another except where a promotion jumped to the epoch's (seg_below finds
 * the kept ones under the jump); no segment below that means the position is in parts (TSDB_ERR_NOTFOUND: a
 * snapshot). The two newest segments may end in a record still being written (the
 * current one, and the one a rotation is finishing): their bytes end at the first record that does not parse. */
static int leader_read(eng *db, uint64_t from, uint8_t **buf, size_t *len, size_t cap, uint64_t *seq, uint64_t *off,
                       uint64_t *last)
{
    pthread_mutex_lock(&db->buf_lock);
    uint64_t cur = db->wal_seq, next = db->fno_next;
    pthread_mutex_unlock(&db->buf_lock);
    if (from == 0 || from > next)
        return TSDB_ERR_INVALID;
    *last = from - 1, *seq = cur, *off = 0;
    /* Fast path: O(log S) lookup in db->wsegs + single openat/seg_scan_fd instead of linear reverse probing.
     * Bypassed for MUT_LEADER_READ_NO_GAP (so the mutant still exercises the fallback gap check) or if wsegs
     * hit an OOM while growing. */
    if (eng_test_mutant != MUT_LEADER_READ_NO_GAP) {
        wseg ws = {0};
        bool found = false, is_last = false, dirty = false;
        pthread_mutex_lock(&db->wsegs_mu);
        dirty = db->wsegs_dirty;
        if (!dirty && db->nwsegs > 0 && db->wsegs[0].first <= from) {
            size_t lo = 0, hi = db->nwsegs;
            while (hi - lo > 1) {
                size_t mid = lo + (hi - lo) / 2;
                if (db->wsegs[mid].first <= from)
                    lo = mid;
                else
                    hi = mid;
            }
            ws = db->wsegs[lo];
            found = true;
            is_last = (lo + 1 == db->nwsegs);
        }
        pthread_mutex_unlock(&db->wsegs_mu);
        if (!dirty) {
            if (!found)
                return TSDB_ERR_NOTFOUND;
            bool newest = ws.seq + 1 >= cur;
            if (newest && is_last && ws.last && from > ws.last)
                return 0; /* not written yet */
            char name[64];
            wal_name(name, sizeof name, ws.seq);
            int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
            if (fd < 0) {
                if (errno == ENOENT) {
                    wsegs_remove(db, ws.seq);
                    if (ws.seq == cur) {
                        pthread_mutex_lock(&db->wsegs_mu);
                        db->wsegs_dirty = true;
                        pthread_mutex_unlock(&db->wsegs_mu);
                    }
                    return TSDB_ERR_NOTFOUND;
                }
                return TSDB_ERR_IO;
            }
            struct stat st;
            if (fstat(fd, &st) != 0) {
                close(fd);
                return TSDB_ERR_IO;
            }
            if (!newest && st.st_size != 0 && (size_t)st.st_size < WAL_HDR) {
                close(fd);
                return TSDB_ERR_CORRUPT;
            }
            pthread_mutex_lock(&db->lead_mu);
            bool behind = db->lrd_next <= from || eng_test_mutant == MUT_LEADER_READ_CURSOR_ANY;
            size_t pos0 = db->lrd_seq == ws.seq && db->lrd_next && behind && db->lrd_off <= (uint64_t)st.st_size
                              ? (size_t)db->lrd_off
                              : 0;
            pthread_mutex_unlock(&db->lead_mu);
            struct segrd r = {.seq = ws.seq, .flen = (size_t)st.st_size, .pos0 = pos0, .from = from, .cap = cap,
                              .tail_ok = newest || eng_test_mutant == MUT_LEADER_READ_TAILOK_SEALED};
            int rc = seg_scan_fd(fd, &r);
            close(fd);
            if (rc == 0 && !r.found && !newest && eng_test_mutant != MUT_LEADER_READ_NOTFOUND_SEALED)
                rc = TSDB_ERR_INVALID;
            if (rc) {
                free(r.out);
                return rc;
            }
            if (!r.found)
                return 0; /* not written yet */
            *buf = r.out, *len = r.outlen, *seq = ws.seq, *off = r.start, *last = r.last;
            pthread_mutex_lock(&db->lead_mu);
            db->lrd_seq = ws.seq, db->lrd_off = r.next_off, db->lrd_next = r.last + 1;
            pthread_mutex_unlock(&db->lead_mu);
            return 0;
        }
    }
    for (uint64_t sq = cur; sq > 0; sq--) {
        char name[64];
        wal_name(name, sizeof name, sq);
        int fd = openat(db->dirfd, name, O_RDONLY | O_CLOEXEC);
        if (fd < 0 && errno == ENOENT) {
            uint64_t prev;
            int lrc = eng_test_mutant == MUT_LEADER_READ_NO_GAP ? (prev = 0, 0) : seg_below(db, sq, &prev);
            if (lrc)
                return lrc;
            if (prev == 0)
                return TSDB_ERR_NOTFOUND; /* gone below `from`'s segment: in parts */
            sq = prev + 1; /* the loop steps to it */
            continue;
        }
        if (fd < 0)
            return TSDB_ERR_IO;
        struct stat st;
        uint8_t h[WAL_HDR];
        uint64_t first = 0;
        bool newest = sq + 1 >= cur;
        int rc = 0;
        if (fstat(fd, &st) != 0)
            rc = TSDB_ERR_IO;
        else if ((size_t)st.st_size >= WAL_HDR && pread(fd, h, WAL_HDR, 0) == WAL_HDR)
            memcpy(&first, h + 16, 8);
        else if (!newest && st.st_size != 0)
            rc = TSDB_ERR_CORRUPT; /* a sealed segment with a torn first record */
        /* An empty sealed one never got a record (a process killed right after the rotation that made it; a writer's
         * open neither replays nor removes a kept segment): it holds no position, as an empty replica segment holds
         * none (rseg.first 0), and the read goes on below it. A missing position is still an error: the segment below
         * must have it, or its scan does not find it (INVALID). */
        close(fd);
        if (rc)
            return rc;
        if (first == 0 || first > from)
            continue; /* empty (just begun), or it starts above `from` */
        pthread_mutex_lock(&db->lead_mu);
        bool behind = db->lrd_next <= from || eng_test_mutant == MUT_LEADER_READ_CURSOR_ANY; /* the cursor is ours */
        size_t pos0 = db->lrd_seq == sq && db->lrd_next && behind && db->lrd_off <= (uint64_t)st.st_size
                          ? (size_t)db->lrd_off
                          : 0;
        pthread_mutex_unlock(&db->lead_mu);
        struct segrd r = {.seq = sq, .flen = (size_t)st.st_size, .pos0 = pos0, .from = from, .cap = cap,
                          .tail_ok = newest || eng_test_mutant == MUT_LEADER_READ_TAILOK_SEALED};
        rc = seg_scan(db, &r);
        if (rc == 0 && !r.found && !newest && eng_test_mutant != MUT_LEADER_READ_NOTFOUND_SEALED)
            rc = TSDB_ERR_INVALID; /* a sealed segment that has the position inside a record, or not at all */
        if (rc) {
            free(r.out);
            return rc;
        }
        if (!r.found)
            return 0; /* not written yet */
        *buf = r.out, *len = r.outlen, *seq = sq, *off = r.start, *last = r.last;
        pthread_mutex_lock(&db->lead_mu);
        db->lrd_seq = sq, db->lrd_off = r.next_off, db->lrd_next = r.last + 1;
        pthread_mutex_unlock(&db->lead_mu);
        return 0;
    }
    return TSDB_ERR_NOTFOUND;
}

int replica_read(eng *db, uint64_t from, uint8_t **buf, size_t *len, size_t cap, uint64_t *seq, uint64_t *off,
                 uint64_t *last)
{
    struct replica *rp = db->rp;
    *buf = NULL;
    *len = 0;
    if (!rp)
        return db->wal_enabled && !db->opt.read_only ? leader_read(db, from, buf, len, cap, seq, off, last)
                                                     : TSDB_ERR_INVALID;
    rp_lock(rp);
    int rc = 0;
    if (from > db->fno_next || from == 0) {
        pthread_mutex_unlock(&rp->mu);
        return TSDB_ERR_INVALID;
    }
    if (from == db->fno_next) {
        *last = from - 1;
        *seq = db->wal_seq;
        *off = db->wal_off;
        pthread_mutex_unlock(&rp->mu);
        return 0;
    }
    rseg s;
    bool ok = false;
    pthread_mutex_lock(&rp->segs_mu);
    {
        /* Binary search rp->segs[] (ascending seq, strictly ascending non-zero first; empty segments have first == 0). */
        size_t lo = 0, hi = rp->nsegs;
        while (lo < hi) {
            size_t mid = lo + (hi - lo) / 2;
            size_t k = mid;
            while (k > lo && rp->segs[k].first == 0)
                k--;
            if (rp->segs[k].first == 0) {
                lo = mid + 1;
            } else if (rp->segs[k].first <= from) {
                s = rp->segs[k];
                ok = true;
                lo = mid + 1;
            } else {
                hi = k;
            }
        }
    }
    pthread_mutex_unlock(&rp->segs_mu);
    if (!ok) {
        pthread_mutex_unlock(&rp->mu);
        return TSDB_ERR_NOTFOUND; /* below the log's start: it is in parts, a snapshot is needed */
    }
    /* pread from where the last read of this segment ended (rd_*: the sender walks the log in order). The segment is
     * append-only between cuts, and a cut holds rp->mu like this does. */
    size_t pos0 = rp->rd_seq == s.seq && rp->rd_next && rp->rd_next <= from && rp->rd_off <= s.len ? (size_t)rp->rd_off : 0;
    struct segrd r = {.seq = s.seq, .flen = (size_t)s.len, .pos0 = pos0, .from = from, .cap = cap};
    rc = seg_scan(db, &r);
    if (rc == 0 && !r.found)
        rc = TSDB_ERR_INVALID;
    if (rc == 0) {
        *buf = r.out;
        *len = r.outlen;
        *seq = s.seq;
        *off = r.start;
        *last = r.last;
        rp->rd_seq = s.seq, rp->rd_off = r.next_off, rp->rd_next = r.last + 1;
    } else {
        free(r.out);
    }
    pthread_mutex_unlock(&rp->mu);
    return rc;
}

int replica_log_start(eng *db, uint64_t *first)
{
    *first = 0;
    if (!db)
        return -1;
    if (db->rp) {
        struct replica *rp = db->rp;
        pthread_mutex_lock(&rp->segs_mu);
        for (size_t i = 0; i < rp->nsegs; i++) {
            if (rp->segs[i].first) {
                *first = rp->segs[i].first;
                break;
            }
        }
        pthread_mutex_unlock(&rp->segs_mu);
        return 0;
    }
    if (!db->wal_enabled || db->opt.read_only)
        return -1;
    pthread_mutex_lock(&db->wsegs_mu);
    bool dirty = db->wsegs_dirty;
    if (!dirty && db->nwsegs > 0)
        *first = db->wsegs[0].first;
    pthread_mutex_unlock(&db->wsegs_mu);
    return dirty ? -1 : 0;
}

/* One segment for replica_log_epochs: its first position, and the epoch its number names when that is a new one */
static void note_epoch(uint64_t seq, uint64_t fno, uint64_t *epochs, uint64_t *starts, uint32_t max_h, uint32_t *nh,
                       uint64_t *last, uint64_t *first)
{
    if (!fno)
        return;
    if (!*first)
        *first = fno;
    uint64_t ep = seq >> 40;
    if (!ep || ep <= *last)
        return;
    *last = ep;
    if (*nh < max_h)
        epochs[*nh] = ep, starts[*nh] = fno;
    (*nh)++;
}

int replica_log_epochs(eng *db, uint64_t *epochs, uint64_t *starts, uint32_t max_h, uint32_t *nh, uint64_t *first)
{
    uint64_t last = 0;
    *nh = 0;
    *first = 0;
    if (!db)
        return -1;
    if (db->rp) {
        struct replica *rp = db->rp;
        pthread_mutex_lock(&rp->segs_mu);
        for (size_t i = 0; i < rp->nsegs; i++)
            note_epoch(rp->segs[i].seq, rp->segs[i].first, epochs, starts, max_h, nh, &last, first);
        pthread_mutex_unlock(&rp->segs_mu);
        return 0;
    }
    if (!db->wal_enabled || db->opt.read_only)
        return -1;
    pthread_mutex_lock(&db->wsegs_mu);
    bool dirty = db->wsegs_dirty;
    for (size_t i = 0; !dirty && i < db->nwsegs; i++)
        note_epoch(db->wsegs[i].seq, db->wsegs[i].first, epochs, starts, max_h, nh, &last, first);
    pthread_mutex_unlock(&db->wsegs_mu);
    return dirty ? -1 : 0;
}

/* -------------------------------------------------------------------- promotion (design-cluster.md 6.2 steps 3-4) */

/* The new leader's first record: an EPOCH marker as the first record of the segment `epoch << 40`, at the end of the
 * durable log it has (the old epoch's durable tail included, as Raft does; any unstaged COMMIT/COLD marker must be cut
 * first, CR-3). The only record a replica engine makes itself, and its number is the next one of the log, never a new
 * sequence. The driver ships the log to the other members, and when the commit point passes the marker (and so the
 * tail) calls replica_apply and then replica_promote. */
int replica_epoch_begin(eng *db, uint64_t epoch, const char *owner, uint64_t *pos)
{
    struct replica *rp = db->rp;
    size_t ol = owner ? strlen(owner) : 0;
    if (!rp || epoch == 0 || epoch >= ((uint64_t)1 << 22) || ol > MK_NAME_MAX)
        return TSDB_ERR_INVALID;
    uint64_t seq = epoch << 40;
    pthread_mutex_lock(&rp->mu);
    int rc = eng_check(db);
    uint64_t fno = db->fno_next;
    /* the segment must be above every one the log has and every one in parts: a lower epoch's leader is not ours */
    if (rc == 0 && ((db->wal_fd >= 0 && seq <= db->wal_seq) || seq <= rp->sealed_seq || seq <= rp->act_seq))
        rc = TSDB_ERR_INVALID;
    /* an unstaged COMMIT or COLD marker in the tail would hold durable_next below the EPOCH marker forever (CR-3):
     * the caller must cut the undurable tail before beginning the new epoch */
    if (rc == 0 && hold_cap(rp) != UINT64_MAX && eng_test_mutant != MUT_REPLICA_EPOCH_UNSTAGED)
        rc = TSDB_ERR_INVALID;
    pthread_mutex_unlock(&rp->mu);
    if (rc)
        return rc;
    mk m = {.type = MK_EPOCH, .span = 1};
    m.u.epoch = (mk_epoch){.epoch = epoch, .owner = owner, .owner_len = (uint32_t)ol};
    uint8_t *pl;
    size_t pn;
    if ((rc = mk_encode(&m, &pl, &pn)) != 0)
        return rc;
    size_t sz = WAL_HDR + pn;
    uint8_t *rec = calloc(1, sz);
    if (!rec) {
        free(pl);
        return TSDB_ERR_NOMEM;
    }
    uint32_t w = (uint32_t)pn | (uint32_t)WAL_KIND_MARKER << 28;
    int64_t now = eng_wall_ms();
    memcpy(rec, &w, 4);
    memcpy(rec + 16, &fno, 8);
    memcpy(rec + 24, &now, 8);
    memcpy(rec + WAL_HDR, pl, pn);
    free(pl);
    wal_reseal(rec, seq, 0);
    rc = replica_append(db, seq, 0, rec, sz);
    free(rec);
    if (rc == 0 && pos)
        *pos = fno;
    return rc;
}

/* Turns the replica engine into a writer: `*dbp` is closed and its directory opened again as a leader's, which the
 * caller then equips (db->jr). Only when nothing uncommitted can be in the way: the EPOCH marker at `epoch_pos` and
 * everything before it is applied, the log is applied to its end and durable, no COMMIT is waiting for its files and
 * the active memtable is empty. Everything applied is put into parts (FNO holds the log's end first, so numbers go on
 * from it) and the replica's segments stay, named in RSTATE (`kept`) as holding nothing outside the parts: the writer's
 * open neither replays them (rows a drop took out of parts would come back) nor removes them, and the leader keeps them
 * for its replicas until the driver's keep bound passes them (eng_leader_keep). The numbers continue (fno_next = the
 * log end + 1), the writer's first segment is above the epoch's. A failure leaves the replica as it was, or (a crash
 * after RSTATE was saved) a directory a replica open or a writer's open recovers; TSDB_ERR_INVALID: a precondition does
 * not hold.
 * The writer gets the caller's latest_cache (a replica runs without the table) and the replica's RSTATE. */
void (*replica_test_promote_hook)(void); /* test hook: after RSTATE names the kept segments, before the engine is closed */

int replica_promote(eng **dbp, uint64_t epoch_pos, eng **out)
{
    eng *db = *dbp;
    struct replica *rp = db->rp;
    if (!rp || epoch_pos == 0)
        return TSDB_ERR_INVALID;
    /* apply_mu first: an apply that let go of rp->mu (a COMMIT's prepare, a DROP's flush, a CLASS purge, between
     * records) ends before the checks, so a promote racing it waits and sees everything applied instead of being
     * refused half way (r3g REVIEW F5) */
    const bool amu = eng_test_mutant != MUT_REPLICA_PROMOTE_NO_APPLY_MU;
    if (amu)
        pthread_mutex_lock(&rp->apply_mu);
    pthread_mutex_lock(&rp->mu);
    int rc = eng_check(db);
    if (rc == 0 && eng_test_mutant != MUT_REPLICA_PROMOTE_UNAPPLIED &&
        (rp->apply_next <= epoch_pos || rp->apply_next != db->fno_next ||
         rp->durable_next < db->fno_next || rp->ncm != 0))
        rc = TSDB_ERR_INVALID;
    if (rc == 0 && rp->epoch_pos != 0 && rp->epoch_pos > epoch_pos)
        rc = TSDB_ERR_INVALID; /* a later EPOCH marker is applied: the caller's is not the last */
    if (rc == 0 && db->active && db->active->rows != 0 && eng_test_mutant != MUT_REPLICA_PROMOTE_UNAPPLIED)
        rc = TSDB_ERR_INVALID;
    if (rc == 0 && (rc = replica_flush(db)) == 0 && nflushing_now(db) != 0)
        rc = TSDB_ERR_IO;
    uint64_t end = db->fno_next;
    if (rc == 0)
        rc = fno_require(db, end, 0); /* the epoch's segment holds it too; the bound is not left to that */
    /* no COMMIT is waiting (ncm == 0): every file still staged was sent after its marker was applied, or for one that
     * never came, and the old leader sends nothing more */
    for (size_t i = rp->nstg; rc == 0 && i-- > 0 && eng_test_mutant != MUT_REPLICA_NO_STAGE_ORPHANS;) {
        char sp[40];
        stage_path(sp, sizeof sp, rp->stg[i].key);
        unlinkat(db->dirfd, sp, 0);
        stg_del(rp, rp->stg[i].key);
    }
    uint64_t *seqs = NULL;
    size_t ns = 0;
    if (rc == 0) {
        pthread_mutex_lock(&rp->segs_mu);
        ns = rp->nsegs;
        seqs = ns ? malloc(ns * sizeof *seqs) : NULL;
        if (ns && !seqs)
            rc = TSDB_ERR_NOMEM;
        for (size_t i = 0; seqs && i < ns; i++)
            seqs[i] = rp->segs[i].seq;
        pthread_mutex_unlock(&rp->segs_mu);
    }
    pthread_mutex_unlock(&rp->mu);
    if (amu)
        pthread_mutex_unlock(&rp->apply_mu);
    if (rc) {
        free(seqs);
        return rc;
    }
    tsdb_options opt = db->opt;
    if (eng_test_mutant != MUT_PROMOTE_NO_CARRY)
        opt.latest_cache = db->latest_cache_asked; /* the replica ran without the latest table; the leader has one */
    char *dir = strdup(db->dir);
    if (!dir) {
        free(seqs);
        return TSDB_ERR_NOMEM;
    }
    /* Every segment stays (the catch-up source of the new leader's replicas, eng_leader_keep): none holds a row outside
     * the parts, which RSTATE says before the writer's open sees them, so the open neither replays them (a drop's rows
     * would come back) nor removes them; the newest is the epoch's, and the writer's first segment is above it. */
    if (ns && eng_test_mutant != MUT_REPLICA_PROMOTE_KEEP_SEGS) { /* planted: the segments stay, unnamed in RSTATE */
        pthread_mutex_lock(&rp->mu);
        rp->rs.kept = MAX(rp->rs.kept, seqs[ns - 1]);
        rc = rs_save(db, &rp->rs);
        if (rc == 0)
            atomic_store(&rp->kept_saved, rp->rs.kept);
        pthread_mutex_unlock(&rp->mu);
    }
    free(seqs);
    if (rc == 0 && replica_test_promote_hook)
        replica_test_promote_hook();
    if (rc == 0 && eng_test_mutant == MUT_PROMOTE_NO_CARRY)
        unlinkat(db->dirfd, RS_FILE, 0); /* planted: the old promote's removal of RSTATE */
    if (rc == 0) {
        /* RSTATE stays: the leader carries it on (leader_rs_open), and should it be deposed and reopened as a replica,
         * the COMMITs and DROPs it applied as a replica are still in its `done` and `drops` */
        eng_close(db);
        *dbp = NULL;
        rc = eng_open_leader(dir, &opt, out); /* no class switch before the driver attaches (db->leader_open) */
    }
    free(dir);
    return rc;
}

int replica_demote(eng **dbp, uint64_t floor, void (*between)(void), eng **out)
{
    eng *db = *dbp;
    tsdb_options opt = db->opt;
    opt.latest_cache = db->latest_cache_asked; /* the replica's open runs without the table and keeps the size asked */
    char *dir = strdup(db->dir);
    if (!dir)
        return TSDB_ERR_NOMEM;
    eng_close(db); /* a leader's close deposes it and never flushes: nothing the commit point did not pass is put in parts */
    *dbp = NULL;
    if (between)
        between();
    int rc = eng_open_replica(dir, &opt, floor, out);
    free(dir);
    return rc;
}

/* ------------------------------------------------------------ the leader side */
/*
 * The replicated backend of the namespace-event hook (internal.h, struct jr_ops; design-cluster.md 5.2, design-ha-modes.md
 * 2.1): what a leader's engine does at a large insert, a replace, a delete and a drop so that every replica carries the
 * same event out. The driver installs struct jr_ops (db->jr) before the engine is used.
 *
 * COMMIT (insert, replace, delete): the pending part files are shipped to every replica, which stages and syncs them
 * (replica_stage); then a COMMIT marker (the leader's file names, sizes, checksums; F) is appended and the writer waits
 * for its commit point; then the leader publishes as it always does (parts_commit under publish_lock). A failure after
 * the marker is out fails the engine: a replica may apply it, so the leader must not go on as if nothing happened.
 * F is the highest segment the leader has flushed (db->wal_flushed) once lw_enter's flush is done: every row of the
 * write's keys that is older than the write is in a part of the leader, in a segment at or below F, so a replica that
 * flushes through F before it commits has the same rows in parts (last write wins on each side the same way).
 *
 * DROP: the marker is the first record of the segment the flush starts (mt_flush_ex), so the replica that applies it
 * has sealed every memtable the leader flushed, and none of the rows written after it.
 */
/* The wait of a marker the leader appended (`what` names it): the driver's (jr_ops.wait, which a test transport pumps
 * in), then the engine's own copy of the commit point. A deposed leader's failed wait is indeterminate and leaves the
 * engine running (fail-stop would end tsdbd and every volume with it; the close and reopen as a replica that follows
 * cut what the new leader's history does not hold). Any other failure fails the engine: a replica may apply the
 * marker, so the leader must not go on as if nothing happened. */
static int leader_marker_wait(eng *db, uint64_t last, const char *what)
{
    const struct jr_ops *jr = eng_jr(db);
    int rc = jr->wait ? jr->wait(jr->ctx, db, last) : 0;
    if (rc == 0)
        rc = eng_leader_wait(db, last, false);
    if (rc == 0)
        return 0;
    if (atomic_load(&db->lead_deposed) && eng_test_mutant != MUT_LEADER_DEPOSE_FAILS)
        return TSDB_ERR_INDETERMINATE;
    eng_fail(db, what, EIO);
    return rc;
}

/* The position of the marker this thread's write appended and saw committed (leader_commit, leader_drop), which the
 * publish that follows on the same thread records in the leader's RSTATE (jr_precommit, jr_commit, leader_rs_drop).
 * It belongs to one operation: jr_intent clears it when the next one begins, because a publish that failed past its
 * marker leaves it set, that volume alone fails, and the thread goes on with others. A delete that matches no part
 * appends no marker, and found the position left there: it recorded another volume's position as `done` in its own
 * RSTATE, and once this directory was a replica again every COMMIT up to there was skipped, silently (Specular D-19;
 * test_replica case_lead_pos_left, mutant leadposleft). */
static __thread uint64_t lead_pos, lead_drop_pos;
/* The engine whose next parts_commit on this thread commits lead_pos's files: armed by jr_precommit, used once. A flush
 * of another volume that runs on this thread before the next operation begins (above) would otherwise record its parts
 * at that position instead of its memtable's. */
static __thread eng *lead_armed;

uint64_t jr_part_pos(eng *db)
{
    if (rp_part_pos && rp_part_db == db)
        return rp_part_pos;
    uint64_t pos = lead_armed == db || eng_test_mutant == MUT_LEADER_PPOS_STALE ? lead_pos : 0;
    lead_armed = NULL;
    return pos;
}

/* ---- the leader's links of its COMMITs' files (design-cluster.md 5.2, M4) ----
 * Each file a leader's COMMIT marker names is hard linked as stage_<key>.part, the name a replica stages it under, so a
 * replica that missed it can fetch it (eng_leader_file_open) after the leader merged the part away, and a deposed
 * leader reopened as a replica finds the files of the markers it had not published (open_scan keeps the stage_ files
 * that a marker above RSTATE's `done` names, and keeps those of the markers at or below it as keep_ files). The links
 * go with the retained segment that holds their marker (leader_links_drop, from leader_unlink_due); the list is in
 * memory only: stage_ links of an earlier leadership are removed at attach (leader_links_sweep). The files of committed
 * markers of earlier leaderships (this member's own, or ones it applied as a replica) are keep_<fno>_<key>.part, kept
 * by every member with the marker's segment and served from the attach on (keep_path). */
/* Whether a marker names this stage_ link: one that is noted, or the COLD on its way, whose links are made and whose
 * marker is not in the log yet (lead_mu held). Two COLDs of a leadership can carry the same late part along
 * (stage_other_needs, above): one link for both, which goes with the later one. A marker in the log without its link
 * cannot be sent to a laggard, stops every snapshot while its segment is kept (snap_make finds no file), and is a
 * position this member no longer holds when it is reopened as a replica. */
static bool leader_link_used(const eng *db, uint64_t key)
{
    for (size_t i = 0; i < db->nlpend; i++)
        if (db->lpend[i] == key && eng_test_mutant != MUT_LEADER_DROP_PENDING)
            return true;
    for (size_t i = 0; i < db->nlf; i++)
        if (!db->lf[i].keep && db->lf[i].key == key)
            return eng_test_mutant != MUT_LEADER_DROP_SHARED;
    return false;
}

/* The links of a marker that was given up, but for those that another marker names */
static void leader_links_unlink(eng *db, const uint64_t *keys, size_t n)
{
    pthread_mutex_lock(&db->links_mu);
    for (size_t i = 0; i < n; i++) {
        char sp[40];
        pthread_mutex_lock(&db->lead_mu);
        const bool used = leader_link_used(db, keys[i]);
        pthread_mutex_unlock(&db->lead_mu);
        if (used)
            continue;
        stage_path(sp, sizeof sp, keys[i]);
        unlinkat(db->dirfd, sp, 0);
    }
    pthread_mutex_unlock(&db->links_mu);
}

/* The names of the COLD that is about to make its links (NULL: noted, or given up). links_mu: a drop that found one of
 * them without a marker has removed it before this returns, so the link made next is not the one it takes. */
static void leader_links_pend(eng *db, const uint64_t *keys, size_t n)
{
    pthread_mutex_lock(&db->links_mu);
    pthread_mutex_lock(&db->lead_mu);
    db->lpend = keys;
    db->nlpend = n;
    pthread_mutex_unlock(&db->lead_mu);
    pthread_mutex_unlock(&db->links_mu);
}

/* Links a marker's file as stage_<key>.part. A link that is there and is this very file (an earlier COLD carries the
 * same late part) stays as it is: that marker names it, and must find it at any time and also when this one fails. Any
 * other file under the name was left by a marker whose append failed, or by an earlier leadership. */
static int leader_link_make(eng *db, const char *src, uint64_t key)
{
    char sp[40];
    struct stat a, b;
    stage_path(sp, sizeof sp, key);
    if (eng_test_mutant == MUT_LEADER_RELINK)
        unlinkat(db->dirfd, sp, 0);
    if (linkat(db->dirfd, src, db->dirfd, sp, 0) == 0)
        return 0;
    if (errno != EEXIST || fstatat(db->dirfd, src, &a, AT_SYMLINK_NOFOLLOW) != 0)
        return TSDB_ERR_IO;
    if (fstatat(db->dirfd, sp, &b, AT_SYMLINK_NOFOLLOW) == 0 && a.st_dev == b.st_dev && a.st_ino == b.st_ino)
        return 0;
    unlinkat(db->dirfd, sp, 0);
    return linkat(db->dirfd, src, db->dirfd, sp, 0) == 0 ? 0 : TSDB_ERR_IO;
}

/* Room for a COMMIT's n links in db->lf, taken before its marker is appended: the note itself (leader_links_note, under
 * buf_lock) cannot fail, and a marker in the log always has its links served (r3g REVIEW F1). */
static int leader_links_reserve(eng *db, size_t n)
{
    pthread_mutex_lock(&db->lead_mu);
    if (db->nlf + db->rlf + n > db->caplf) {
        size_t c = db->caplf ? db->caplf : 16;
        while (c < db->nlf + db->rlf + n)
            c *= 2;
        void *p = realloc(db->lf, c * sizeof *db->lf);
        if (!p) {
            pthread_mutex_unlock(&db->lead_mu);
            return TSDB_ERR_NOMEM;
        }
        db->lf = p;
        db->caplf = c;
    }
    db->rlf += n;
    pthread_mutex_unlock(&db->lead_mu);
    return 0;
}

static void leader_links_release(eng *db, size_t n)
{
    pthread_mutex_lock(&db->lead_mu);
    db->rlf -= n;
    pthread_mutex_unlock(&db->lead_mu);
}

struct lnote {
    const uint64_t *keys;
    size_t n;
};

/* Under buf_lock (wal_markers_mk_at), the marker's number just assigned: the links are served from before any reader
 * can see the marker (noted after the append, a replica that asked between its sync and the note got NOTFOUND, which
 * sends it to a snapshot). Uses the room leader_links_reserve took. */
static void leader_links_note(eng *db, uint64_t fno, void *arg)
{
    const struct lnote *ln = arg;
    pthread_mutex_lock(&db->lead_mu);
    for (size_t i = 0; i < ln->n; i++)
        db->lf[db->nlf++] = (struct lkfile){fno, ln->keys[i], false};
    db->rlf -= ln->n;
    /* a COLD's: noted now, no longer pending. A drop of this very marker between the two would leave the links for good */
    if (db->lpend == ln->keys && eng_test_mutant != MUT_LEADER_PEND_LATE)
        db->lpend = NULL, db->nlpend = 0;
    pthread_mutex_unlock(&db->lead_mu);
}

/* The files of the markers in segments below fno_end, which went: a leader's (leader_unlink_due) or a replica's
 * (unlink_due). No directory sync: a name that comes back after a power loss goes at the next open or attach. */
void leader_links_drop(eng *db, uint64_t fno_end)
{
    struct lkfile ents[64];
    for (;;) {
        size_t n = 0, k = 0;
        pthread_mutex_lock(&db->links_mu);
        pthread_mutex_lock(&db->lead_mu);
        for (size_t i = 0; i < db->nlf; i++) {
            if (db->lf[i].fno < fno_end && n < 64)
                ents[n++] = db->lf[i];
            else
                db->lf[k++] = db->lf[i];
        }
        bool more = n == 64 && k < db->nlf;
        db->nlf = k;
        for (size_t i = k = 0; i < n; i++) /* those that another marker names stay */
            if (ents[i].keep || !leader_link_used(db, ents[i].key))
                ents[k++] = ents[i];
        n = k;
        pthread_mutex_unlock(&db->lead_mu);
        bool feed_on = atomic_load(&db->feed_on);
        for (size_t i = 0; i < n; i++) { /* outside lead_mu, a leaf */
            char p[64];
            if (ents[i].keep) {
                if (!feed_on) {
                    keep_path(p, sizeof p, ents[i].fno, ents[i].key);
                    unlinkat(db->dirfd, p, 0);
                }
            } else if (feed_on) {
                /* Promote stage_<key>.part -> keep_<fno>_<key>.part for feed readers; feedclean removes it with fwal_.
                 * Only unlink stage_ when keep_ is in place so a failed linkat never strands the feed reader. */
                char kp[64];
                stage_path(p, sizeof p, ents[i].key);
                keep_path(kp, sizeof kp, ents[i].fno, ents[i].key);
                if (linkat(db->dirfd, p, db->dirfd, kp, 0) == 0 || errno == EEXIST)
                    unlinkat(db->dirfd, p, 0);
                else if (errno != ENOENT)
                    fprintf(stderr, "tsdb: %s: keeping %s as %s for the change feed failed (%s)\n",
                            db->dir, p, kp, strerror(errno));
            } else {
                stage_path(p, sizeof p, ents[i].key);
                unlinkat(db->dirfd, p, 0);
            }
        }
        pthread_mutex_unlock(&db->links_mu);
        if (!more)
            return;
    }
}

/* At the attach: the stage_ links of an earlier leadership and a promoted replica's stages go (unless the planted
 * mutant keeps them), and the keep_ files are served from here on while their segments are kept (db->lk: every segment
 * a promotion or a writer's open kept; without one, no marker of theirs is in the log any more). */
void leader_links_sweep(eng *db, bool stages)
{
    DIR *d = dir_open_own(db->dirfd);
    if (!d)
        return; /* the links stay: a leak, never a missing file; keep_ ones not served (NOTFOUND: a snapshot) */
    bool feed_on = atomic_load(&db->feed_on);
    uint64_t feed_fl = 0;
    if (feed_on) {
        pthread_mutex_lock(&db->feed_lock);
        feed_fl = db->feed_floor_event;
        pthread_mutex_unlock(&db->feed_lock);
    }
    struct dirent *e;
    while ((e = readdir(d))) {
        uint64_t key, fno;
        int consumed = 0;
        if (sscanf(e->d_name, "stage_%" SCNx64 ".part%n", &key, &consumed) == 1 && !e->d_name[consumed]) {
            if (stages)
                unlinkat(db->dirfd, e->d_name, 0);
        } else if ((consumed = 0, sscanf(e->d_name, "keep_%" SCNx64 "_%" SCNx64 ".part%n", &fno, &key, &consumed)) == 2 &&
                   !e->d_name[consumed]) {
            /* Always record kept files in db->lf when db->nlk > 0 so eng_leader_file_open serves lagging replicas,
             * and separately skip unlinking files still retained by the change feed above feed_floor_event. */
            bool kept_for_repl = db->nlk > 0 && links_keep(db, fno, key);
            if (!kept_for_repl && (!feed_on || fno <= feed_fl))
                unlinkat(db->dirfd, e->d_name, 0);
        }
    }
    closedir(d);
}

/* A file of the COMMIT marker at `pos`, by its name in the marker. Only a link this leadership noted for that very
 * marker, or a keep_ file named by that marker's position, is served: names can repeat across leaderships (a COLD's
 * are block numbers; a COMMIT's held the pid before commit_tag, and such markers may still be in the log), and a
 * promoted leader keeps the replica-era segments, whose markers may name a file that a marker of this leadership links
 * under the same key; serving that one would stall a replica's catch-up on a file that fails its check, where NOTFOUND
 * sends it to a snapshot (r3a2 R5). A link noted and then dropped with its
 * segment between the lookup and the open is ENOENT: NOTFOUND too. */
void (*leader_test_marker_hook)(eng *db, uint64_t fno);
void (*leader_test_after_commit_wait)(eng *db, uint64_t fno);

int eng_leader_file_open(eng *db, uint64_t pos, const char *name)
{
    const uint64_t key = stage_key(name);
    bool noted = eng_test_mutant == MUT_LEADER_LINK_BY_NAME, keep = false;
    pthread_mutex_lock(&db->lead_mu);
    for (size_t i = 0; i < db->nlf && !noted; i++)
        if ((noted = db->lf[i].fno == pos && db->lf[i].key == key))
            keep = db->lf[i].keep;
    pthread_mutex_unlock(&db->lead_mu);
    if (!noted)
        return TSDB_ERR_NOTFOUND;
    char sp[64];
    if (keep)
        keep_path(sp, sizeof sp, pos, key); /* an earlier leadership's committed marker, or one this member applied */
    else
        stage_path(sp, sizeof sp, key);
    int fd = openat(db->dirfd, sp, O_RDONLY | O_CLOEXEC);
    return fd >= 0 ? fd : errno == ENOENT ? TSDB_ERR_NOTFOUND : TSDB_ERR_IO;
}

void jr_stage_abort(eng *db, struct jr_staged *st)
{
    if (!st)
        return;
    if (st->keys)
        leader_links_unlink(db, st->keys, st->n);
    free(st->files);
    free(st->keys);
    free(st->sessions);
    memset(st, 0, sizeof *st);
}

/* 63 bits, so that a reader that takes the numbers of a part name as signed ones is right too */
uint64_t leader_commit_tag(void)
{
    uint64_t t = replfile_new_rid(); /* /dev/urandom; 0: not there */
    if (t == 0) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts); /* the clock differs between two leaderships where the pid does not */
        t = (((uint64_t)ts.tv_sec << 30) ^ (uint64_t)ts.tv_nsec ^ ((uint64_t)getpid() << 40)) * 0x9e3779b97f4a7c15ull;
    }
    return (t >> 1) | 1;
}

int jr_stage_prepare(eng *db, part **ps, size_t n, struct jr_staged *out)
{
    memset(out, 0, sizeof *out);
    const struct jr_ops *jr = eng_jr(db);
    if (!jr || n == 0)
        return 0;
    if (n > MK_FILES_MAX)
        return TSDB_ERR_INVALID;
    size_t cap = n * (24 + 8 + 64);
    uint8_t *files = malloc(cap);
    uint64_t *keys = calloc(n, sizeof *keys);
    if (!files || !keys) {
        free(files);
        free(keys);
        return TSDB_ERR_NOMEM;
    }
    size_t len = 0, linked = 0;
    int rc = 0;
    for (size_t i = 0; i < n && rc == 0; i++) {
        part *p = ps[i];
        if (!p->pending || !p->map) {
            rc = TSDB_ERR_INVALID; /* not a pending part */
            break;
        }
        int pid;
        unsigned cnt;
        char mname[96];
        if (sscanf(p->pending, "tmp_%d_%u.part", &pid, &cnt) != 2) {
            rc = TSDB_ERR_INVALID;
            break;
        }
        /* tmp_ names repeat (the pid and the counter begin anew), a marker's names must not: commit_tag */
        snprintf(mname, sizeof mname, "p%" PRId64 "_%" PRIu64 "_%u_0.part", p->partition,
                 eng_test_mutant == MUT_LEADER_NAME_PID ? (uint64_t)pid : db->commit_tag, cnt);
        mk_file f = {.name = mname, .name_len = (uint32_t)strlen(mname), .size = p->map_len,
                     .xxh64 = xxh64(p->map, p->map_len, 0), .header_check = p->index_hash};
        len += mk_file_put(files + len, &f);
        rc = jr->ship(jr->ctx, db, p->pending, mname, p->map_len);
        keys[i] = stage_key(mname);
        if (rc == 0 && eng_test_mutant != MUT_LEADER_NO_HARDLINK && (rc = leader_link_make(db, p->pending, keys[i])) == 0)
            linked = i + 1;
    }
    if (jr->ship_wait) {
        int wr = jr->ship_wait(jr->ctx, db, rc != 0);
        if (rc == 0)
            rc = wr;
    }
    /* The links are named before the marker can be durable anywhere: a leader that loses power after its marker and
     * before parts_commit has its tmp_ files removed by the open (load_parts, db.c), and reopened as a replica
     * (design-cluster.md 6.3) it applies the marker from these, as any replica does from what it staged. */
    if (rc == 0 && eng_test_mutant != MUT_LEADER_NO_HARDLINK && eng_test_mutant != MUT_LEADER_LINK_NOSYNC /* planted: no sync */)
        rc = eng_sync_dir(db, "the links of a COMMIT's files");
    if (rc != 0) {
        free(files);
        leader_links_unlink(db, keys, linked);
        free(keys);
        return rc;
    }
    out->files = files;
    out->files_len = len;
    out->keys = keys;
    out->n = linked;
    return 0;
}

static int leader_commit(eng *db, const struct jr_commit_arg *ja)
{
    if (ja->n == 0)
        return 0;
    if (ja->n > MK_FILES_MAX)
        return TSDB_ERR_INVALID;
    struct jr_staged local = {0};
    struct jr_staged *st = ja->staged;
    if (!st) {
        int rc = jr_stage_prepare(db, ja->ps, ja->n, &local);
        if (rc != 0)
            return rc;
        st = &local;
    }
    uint8_t *files = st->files;
    size_t len = st->files_len;
    uint64_t *keys = st->keys;
    size_t nkeys = st->n;
    uint8_t *sessions = st->sessions;
    uint16_t nsessions = st->nsessions;
    memset(st, 0, sizeof *st); /* leader_commit owns files/keys/sessions from here */

    int rc = leader_links_reserve(db, ja->n);
    if (rc) {
        free(files);
        free(sessions);
        leader_links_unlink(db, keys, nkeys);
        free(keys);
        return rc;
    }
    pthread_mutex_lock(&db->lock);
    uint64_t through = db->wal_flushed;
    pthread_mutex_unlock(&db->lock);
    mk m = {.type = MK_COMMIT, .span = 1};
    m.u.commit = (mk_commit){.op = (uint8_t)ja->op, .keys_form = MK_KEYS_NONE, .nfiles = (uint32_t)ja->n,
                             .flush_through = through, .events = 1, .files = files, .files_len = len};
    if (atomic_load(&db->feed_on)) {
        uint64_t evs = (ja->op == MK_OP_DELETE || ja->op == MK_OP_REPLACE) ? 1 : 0;
        for (size_t i = 0; i < ja->n; i++)
            evs += ja->ps[i]->ng;
        if (evs == 0)
            evs = 1;
        if (evs > UINT32_MAX) {
            free(files);
            free(sessions);
            leader_links_release(db, ja->n);
            leader_links_unlink(db, keys, nkeys);
            free(keys);
            return TSDB_ERR_INVALID;
        }
        m.span = (uint32_t)evs;
        m.u.commit.events = evs;
        if (ja->op == MK_OP_DELETE || ja->op == MK_OP_REPLACE) {
            m.u.commit.keys_form = MK_KEYS_RANGE;
            m.u.commit.series = ja->series;
            m.u.commit.lo = ja->lo;
            m.u.commit.hi = ja->hi;
        }
    }
    uint8_t sess_stack[24];
    if (nsessions > 0 && sessions) {
        m.flags |= MKC_SESSION;
        m.u.commit.nsessions = nsessions;
        m.u.commit.sessions = sessions;
    } else if (cur_write_idemp && cur_write_idemp->seq) {
        mk_sess_put(sess_stack, 0, cur_write_idemp->session, cur_write_idemp->seq);
        m.flags |= MKC_SESSION;
        m.u.commit.nsessions = 1;
        m.u.commit.sessions = sess_stack;
    }
    uint64_t fno = 0, lst = 0;
    struct lnote ln = {keys, ja->n};
    const bool late = eng_test_mutant == MUT_LEADER_NOTE_LATE; /* planted: noted after the append and its sync */
    bool has_sess = (m.flags & MKC_SESSION) != 0 && db->sess != NULL;
    if (has_sess && (rc = sess_tab_pin_reserve(db->sess)) != 0) {
        free(files);
        free(sessions);
        leader_links_release(db, ja->n);
        leader_links_unlink(db, keys, nkeys);
        free(keys);
        return rc;
    }
    rc = wal_markers_mk_at(db, &m, 1, &fno, &lst, late ? NULL : leader_links_note, &ln);
    free(files);
    if (fno && leader_test_marker_hook)
        leader_test_marker_hook(db, fno);
    if (fno && late)
        leader_links_note(db, fno, &ln);
    if (!fno) {
        leader_links_release(db, ja->n);
        leader_links_unlink(db, keys, nkeys); /* no marker names them */
    } /* else noted: in the log, they go with its segment */
    if (rc) {
        free(keys);
        if (has_sess)
            sess_tab_pin_cancel(db->sess);
        free(sessions);
        if (!fno)
            return leader_unappended(rc); /* no marker in the log: definitely not applied */
        if (eng_test_mutant == MUT_LEADER_COMMIT_SYNC_RC) /* planted: raw code on failed sync */
            return rc;
        if (atomic_load(&db->lead_deposed))
            return TSDB_ERR_INDETERMINATE; /* deposed: next leader's log decides */
        /* the marker's bytes were handed to replicas before fdatasync: outcome is unknown (D12) */
        return leader_marked(db, rc, "a COMMIT marker was appended but its WAL sync failed");
    }
    uint64_t wait_pos = lst ? lst : fno;
    if (has_sess) {
        if (wait_pos)
            sess_tab_pin(db->sess, wait_pos);
        else
            sess_tab_pin_cancel(db->sess);
    }
    rc = leader_marker_wait(db, wait_pos, "a COMMIT marker was appended but its commit point did not come");
    if (rc == 0 && fno && atomic_load(&db->feed_on)) {
        /* Keep committed part files under keep_<fno>_<key>.part right away so feed readers survive crash/demotion
         * before leader_links_drop runs; parts_commit's eng_sync_dir makes these links durable. */
        for (size_t i = 0; i < nkeys; i++) {
            char sp[40], kp[64];
            stage_path(sp, sizeof sp, keys[i]);
            keep_path(kp, sizeof kp, fno, keys[i]);
            if (linkat(db->dirfd, sp, db->dirfd, kp, 0) != 0 && errno != EEXIST) {
                int err = errno;
                if (!(i < ja->n && ja->ps[i]->pending[0] &&
                      (linkat(db->dirfd, ja->ps[i]->pending, db->dirfd, kp, 0) == 0 || errno == EEXIST)))
                    fprintf(stderr, "tsdb: %s: keeping %s as %s for the change feed failed (%s)\n",
                            db->dir, sp, kp, strerror(err));
            }
        }
    }
    free(keys);
    if (has_sess && wait_pos) {
        if (rc == 0) {
            for (uint16_t si = 0; si < m.u.commit.nsessions; si++) {
                uint8_t ss[16];
                uint64_t sq;
                mk_sess_get(m.u.commit.sessions, si, ss, &sq);
                sess_tab_record(db->sess, ss, sq);
            }
        }
        sess_tab_unpin(db->sess, wait_pos);
    }
    free(sessions);
    if (rc == 0) /* published now, answered by leader_answer */
        leader_owe(db, wait_pos);
    lead_pos = rc == 0 ? wait_pos : 0;
    if (rc == 0 && leader_test_after_commit_wait)
        leader_test_after_commit_wait(db, wait_pos);
    return rc;
}

/* ---- the leader's COLD (src/eccold.h; r8g-cut and r8h-apply build on it) ---- */

int jr_cold_ex(eng *db, mk *m, const char *const *src, size_t n, uint64_t *pos, uint64_t *appended_fno)
{
    const struct jr_ops *jr = eng_jr(db);
    *pos = 0;
    if (appended_fno)
        *appended_fno = 0;
    if (!jr || db->rp || !m || m->type != MK_COLD || n != m->u.cold.nfiles || n > MK_FILES_MAX || (n && !src))
        return TSDB_ERR_INVALID;
    uint64_t *keys = calloc(n ? n : 1, sizeof *keys);
    size_t nkeys = 0;
    if (!keys)
        return TSDB_ERR_NOMEM;
    int rc = 0;
    mk_file f;
    char mname[64];
    size_t fp = 0;
    for (size_t i = 0; i < n; i++) {
        if (!mk_cold_file_next(&m->u.cold, &fp, &f) || f.name_len == 0 || f.name_len >= sizeof mname || !src[i])
            break;
        snprintf(mname, sizeof mname, "%.*s", (int)f.name_len, f.name);
        if (!part_file_name(mname) && !ec_file_name(mname))
            break; /* a replica stages neither (replica_stage) */
        keys[i] = stage_key(mname);
        nkeys++;
    }
    if (nkeys < n) {
        free(keys);
        return TSDB_ERR_INVALID;
    }
    leader_links_pend(db, keys, n); /* from here on a drop leaves these links alone */
    fp = 0;
    for (size_t i = 0; i < n && rc == 0; i++) {
        (void)mk_cold_file_next(&m->u.cold, &fp, &f);
        snprintf(mname, sizeof mname, "%.*s", (int)f.name_len, f.name);
        rc = jr->ship(jr->ctx, db, src[i], mname, f.size);
        if (rc == 0) /* served to a replica that missed it, and found by this member reopened as one (as a COMMIT's) */
            rc = leader_link_make(db, src[i], keys[i]);
    }
    if (jr->ship_wait) {
        int wr = jr->ship_wait(jr->ctx, db, rc != 0);
        if (rc == 0)
            rc = wr;
    }
    if (rc == 0)
        rc = eng_sync_dir(db, "the links of a COLD's files");
    if (rc == 0)
        rc = leader_links_reserve(db, n);
    if (rc) {
        leader_links_pend(db, NULL, 0);
        leader_links_unlink(db, keys, n); /* those not made are not there; one that lost its marker meanwhile goes too */
        free(keys);
        return rc;
    }
    if (m->u.cold.flush_through == 0) { /* the replicas flush through the same segment before they carry it out */
        pthread_mutex_lock(&db->lock);
        m->u.cold.flush_through = db->wal_flushed;
        pthread_mutex_unlock(&db->lock);
    }
    m->span = 1;
    uint64_t fno = 0, lst = 0;
    struct lnote ln = {keys, n};
    rc = wal_markers_mk_at(db, m, 1, &fno, &lst, leader_links_note, &ln);
    leader_links_pend(db, NULL, 0); /* given up (a noted one is not pending any more) */
    if (appended_fno)
        *appended_fno = fno;
    if (fno && leader_test_marker_hook)
        leader_test_marker_hook(db, fno);
    if (!fno) {
        leader_links_release(db, n);
        leader_links_unlink(db, keys, n); /* no marker names them */
    }
    free(keys);
    if (rc) {
        if (!fno)
            return leader_unappended(rc);
        if (atomic_load(&db->lead_deposed))
            return TSDB_ERR_INDETERMINATE;
        return leader_marked(db, rc, "a COLD marker was appended but its WAL sync failed");
    }
    rc = leader_marker_wait(db, fno, "a COLD marker was appended but its commit point did not come");
    if (rc == 0)
        *pos = fno;
    return rc;
}

int jr_cold(eng *db, mk *m, const char *const *src, size_t n, uint64_t *pos)
{
    return jr_cold_ex(db, m, src, n, pos, NULL);
}

int jr_cold_precommit(eng *db, uint64_t pos, int64_t key)
{
    struct rstate *rs = db->lrs;
    if (!eng_jr(db) || !rs || !pos)
        return 0;
    rs->cold_pos = pos;
    rs->cold_key = key;
    return rs_save(db, rs);
}

static uint64_t leader_lkq_drain_locked(eng *db, const struct rstate *rs, uint64_t *end_out);
static void lead_replay_note(eng *db, uint64_t seq, uint64_t fno_end);

int jr_cold_commit(eng *db, uint64_t pos)
{
    struct rstate *rs = db->lrs;
    if (!eng_jr(db) || !rs || !pos)
        return 0;
    rs->done = MAX(rs->done, pos);
    rs->cold_pos = 0;
    rs->cold_key = 0;
    uint64_t kend = 0;
    uint64_t kseq = eng_test_mutant != MUT_LEADER_KEPT_NOSAVE ? leader_lkq_drain_locked(db, rs, &kend) : 0;
    if (kseq > rs->kept) {
        rs->kept = kseq;
        if (eng_test_mutant == MUT_REPLAY_START_UNSAVED)
            lead_replay_note(db, kseq, kend);
        if (replica_test_kept_hook)
            replica_test_kept_hook(db);
    } else {
        kend = 0;
    }
    int rc = rs_save(db, rs); /* fails the engine on error: reopened as a replica it would carry the COLD out again */
    if (rc == 0 && kend && eng_test_mutant != MUT_REPLAY_START_UNSAVED)
        lead_replay_note(db, kseq, kend);
    return rc;
}

int jr_cold_pending(eng *db, uint64_t *pos, int64_t *key)
{
    *pos = 0;
    *key = 0;
    const struct rstate *rs = db->rp ? &db->rp->rs : db->lrs;
    struct rstate tmp = {0};
    if (!rs) { /* a leader before its first marker: read the file (a promoted replica's carries on) */
        int rc = rs_load(db, &tmp);
        if (rc)
            return rc;
        free(tmp.drops);
        rs = &tmp;
    }
    *pos = rs->cold_pos;
    *key = rs->cold_key;
    return 0;
}

static int leader_drop(eng *db, int64_t ts)
{
    mk m = {.type = MK_DROP, .span = 1};
    m.u.drop = (mk_drop){.dropped_before = ts, .partition = MK_NO_PARTITION};
    uint64_t fno = 0;
    /* the replicas' clock first (design-cluster.md 5.4); refused or failed, the DROP is refused too: it never goes out
     * without the clock it is judged by (r3d-isr review L3) */
    int nrc = leader_now_marker(db);
    if (nrc)
        return leader_unappended(nrc);
    /* eng_drop_before holds flush_lock until the retire (planted MUT_LEADER_DROP_UNHELD: it does not, as before) */
    int rc = eng_test_mutant == MUT_LEADER_DROP_UNHELD ? mt_flush_ex(db, &m, &fno) : mt_flush_held(db, &m, &fno);
    if (rc) {
        if (!fno)
            return leader_unappended(rc); /* no marker in the log: definitely not applied */
        if (eng_test_mutant == MUT_LEADER_DROP_FLUSH_RC) /* planted: raw code, no fail-stop */
            return rc;
        if (atomic_load(&db->lead_deposed))
            return TSDB_ERR_INDETERMINATE; /* deposed: next leader's log decides */
        /* DROP marker entered the log (and mt_flush_do_inner synced/shipped it even after a flush write failure):
         * replicas may carry out the drop, so fail-stop and answer outcome unknown. */
        return leader_marked(db, rc, "a flush or WAL sync failed after a DROP marker was logged");
    }
    if (fno == 0) /* a backstop: never retire without the marker */
        return TSDB_ERR_IO;
    rc = leader_marker_wait(db, fno, "a DROP marker was appended but its commit point did not come");
    if (rc == 0)
        leader_owe(db, fno);
    lead_drop_pos = rc == 0 ? fno : 0;
    return rc;
}

int jr_markers_append(eng *db, const mk *m, size_t n, const char *what, uint64_t *last_out)
{
    *last_out = 0;
    if (!eng_jr(db) || db->rp || n == 0)
        return 0;
    /* one unit: one admission for the whole batch (wal_markers_mk), so a refusal (min_isr, not leading) leaves none
     * of them in the log and the write is simply refused; one sync for all of them */
    uint64_t fno = 0, last = 0;
    int rc = eng_test_mutant == MUT_LEADER_MARKERS_SPLIT ? 0 : wal_markers_mk(db, m, n, &fno, &last);
    if (eng_test_mutant == MUT_LEADER_MARKERS_SPLIT) /* planted: one admission and one sync per marker */
        for (size_t i = 0; i < n && rc == 0; i++) {
            uint64_t l = 0;
            rc = wal_markers_mk(db, &m[i], 1, &fno, &l);
            if (l)
                last = l;
        }
    if (rc && last == 0)
        return leader_unappended(rc); /* none is in the log: definitely not applied */
    if (rc) {
        /* in the log (a failed sync fails the engine by the WAL's rules; a planted split may leave a prefix): the
         * markers may commit without the records they name, so only a deposed leader (cut by the next one) goes on */
        if (!atomic_load(&db->lead_deposed))
            eng_fail(db, what, EIO);
        return TSDB_ERR_INDETERMINATE;
    }
    *last_out = last;
    return 0;
}

int jr_markers_wait(eng *db, uint64_t last, const char *what)
{
    return last ? leader_marker_wait(db, last, what) : 0;
}

int jr_markers(eng *db, const mk *m, size_t n, const char *what)
{
    uint64_t last = 0;
    int rc = jr_markers_append(db, m, n, what, &last);
    if (rc || last == 0)
        return rc;
    if (eng_test_mutant == MUT_LEADER_DICT_EARLY) /* planted: the record goes to the file before the commit point */
        return 0;
    rc = leader_marker_wait(db, last, what);
    /* The caller writes the record now and lets go of its lock; its client's answer waits after that (leader_answer).
     * A CLASS marker is no client's: the write that made it has a later position of its own. */
    if (rc == 0 && m[0].type != MK_CLASS)
        leader_owe(db, last);
    return rc;
}

static int jr_dict(eng *db, uint16_t type, uint32_t id, const char *name, size_t len, int vtype, uint8_t flags)
{
    mk m = {.type = type, .span = 1};
    if (type == MK_SERIES) {
        m.flags = flags;
        m.u.series = (mk_series){.id = id, .vtype = (uint32_t)vtype, .sflags = flags, .name = name,
                                 .name_len = (uint32_t)len};
    } else {
        m.u.state = (mk_state){.id = id, .name = name, .name_len = (uint32_t)len};
    }
    return jr_markers(db, &m, 1, "a SERIES or STATE marker was appended but its commit point did not come");
}

int jr_dict_series(void *db, uint32_t id, const char *name, size_t len, int type, uint8_t flags)
{
    return jr_dict(db, MK_SERIES, id, name, len, type, flags);
}

int jr_dict_state(void *db, uint32_t id, const char *name, size_t len, int type, uint8_t flags)
{
    (void)flags;
    return jr_dict(db, MK_STATE, id, name, len, type, 0);
}

static void sess_pin_on_append(eng *db, uint64_t fno, void *arg)
{
    uint64_t *pinned_fno = arg;
    if (db->sess && fno) {
        sess_tab_pin(db->sess, fno);
        *pinned_fno = fno;
    }
}

int jr_session(eng *db, const uint8_t session[16], uint64_t seq)
{
    mk m = {.type = MK_SESSION, .span = 1};
    memcpy(m.u.session.session, session, 16);
    m.u.session.seq = seq;
    if (eng_jr(db)) {
        const char *what = "a SESSION marker was appended but its commit point did not come";
        if (db->sess) {
            int prc = sess_tab_pin_reserve(db->sess);
            if (prc)
                return prc;
        }
        uint64_t last = 0;
        int rc = jr_markers_append(db, &m, 1, what, &last);
        if (rc || last == 0) {
            if (db->sess)
                sess_tab_pin_cancel(db->sess);
            return rc;
        }
        if (db->sess)
            sess_tab_pin(db->sess, last);
        rc = leader_marker_wait(db, last, what);
        if (rc == 0)
            leader_owe(db, last);
        if (db->sess) {
            if (rc == 0)
                sess_tab_commit_pin(db->sess, last, session, seq);
            else
                sess_tab_unpin(db->sess, last);
        }
        return rc;
    }
    if (db->wal_enabled) {
        if (db->sess) {
            int prc = sess_tab_pin_reserve(db->sess);
            if (prc)
                return prc;
        }
        uint64_t f = 0, l = 0, pinned_fno = 0;
        int rc = wal_markers_mk_at(db, &m, 1, &f, &l, db->sess ? sess_pin_on_append : NULL, &pinned_fno);
        if (db->sess) {
            if (pinned_fno) {
                if (rc == 0)
                    sess_tab_commit_pin(db->sess, pinned_fno, session, seq);
                else
                    sess_tab_unpin(db->sess, pinned_fno);
            } else {
                sess_tab_pin_cancel(db->sess);
            }
        }
        return rc;
    }
    return 0;
}

static int leader_retention(eng *db, const struct jr_ret_arg *ra)
{
    mk m = {.type = MK_RETENTION, .span = 1};
    m.u.retention = (mk_retention){.series = ra->series, .limit_ms = ra->limit_ms, .record_off = ra->off};
    return jr_markers(db, &m, 1, "a RETENTION marker was appended but its commit point did not come");
}

int leader_outcome(eng *db, bool worked, int rc)
{
    const bool unknown = worked && rc == TSDB_ERR_IO && eng_jr(db) && eng_check(db) != 0;
    if (unknown && eng_test_mutant != MUT_LEADER_MARKED_RC)
        rc = TSDB_ERR_INDETERMINATE;
    return leader_answer(db, rc);
}

int leader_marked(eng *db, int rc, const char *what)
{
    if (rc == 0 || !eng_jr(db))
        return rc;
    if (eng_test_mutant != MUT_LEADER_MARKED_GOES_ON)
        eng_fail(db, what, rc == TSDB_ERR_NOMEM ? ENOMEM : rc == TSDB_ERR_ABANDONED ? ECANCELED : EIO);
    return eng_test_mutant == MUT_LEADER_MARKED_RC ? rc : TSDB_ERR_INDETERMINATE;
}

int jr_intent(eng *db, enum jr_kind kind, const void *arg)
{
    if (kind == JR_COMMIT && eng_test_mutant != MUT_LEADER_POS_LEFT)
        lead_pos = 0; /* what an earlier operation of this thread left; before anything that returns */
    if (!eng_jr(db))
        return 0;
    switch (kind) {
    case JR_COMMIT:
        return leader_commit(db, arg);
    case JR_DROP:
        return leader_drop(db, *(const int64_t *)arg);
    case JR_RETENTION:
        return leader_retention(db, arg);
    default:
        return 0; /* SERIES, STATE and CLASS go through jr_markers from their dictionaries */
    }
}

/* ---- the leader's RSTATE (design-cluster.md 6.3: a deposed leader reopened as a replica) ----
 * A replica records in RSTATE the COMMIT and DROP markers it carried out (apply_commit, apply_drop), so a replay of its
 * log skips them; a leader publishes its own markers' effects without applying them, and records them the same way:
 * `doing` (the position and the first block) before parts_commit, `done` after it, a DROP with its `drops` entry after
 * its retire. Reopened as a replica (eng_open_replica on the same directory), the deposed leader then skips every
 * marker it published (its parts are listed: there are no staged files to apply them from), and the open has settled one
 * whose publish a crash interrupted (rs_settle_doing), as for a replica. All writes under publish_lock. */
/* A leader's replay start (D17) is the first position any open of its directory may replay. A writer's open skips the
 * segments up to RSTATE's `kept`, but the same directory reopened as a replica (a failover: cvol, demote) replays a
 * kept segment whose last position lies above its REPL floor (replica_open_log: a new leader may still cut there), and
 * that floor is saved by the driver on its own clock, after the flush. So a kept segment's end counts only once the
 * saved commit floor covers its last position: lrq holds the ends not yet covered; leader_replay_floor moves them. */
static void lead_replay_raise(eng *db, uint64_t end)
{
    uint64_t cur = atomic_load(&db->lead_replay);
    while (cur < end && !atomic_compare_exchange_weak(&db->lead_replay, &cur, end)) {
    }
}

static void lead_kept_seq_raise(eng *db, uint64_t seq)
{
    uint64_t cur = atomic_load(&db->lead_kept_seq);
    while (cur < seq && !atomic_compare_exchange_weak(&db->lead_kept_seq, &cur, seq)) {
    }
}

static void lrq_pop_locked(eng *db)
{
    uint64_t floor = atomic_load(&db->lead_saved), hi = 0, hi_seq = 0;
    size_t k = 0;
    for (size_t i = 0; i < db->nlrq; i++) {
        if (db->lrq[i].fno_end - 1 <= floor || eng_test_mutant == MUT_REPLAY_LEAD_NOFLOOR) {
            hi = MAX(hi, db->lrq[i].fno_end);
            hi_seq = MAX(hi_seq, db->lrq[i].seq);
        } else {
            db->lrq[k++] = db->lrq[i];
        }
    }
    db->nlrq = k;
    if (hi)
        lead_replay_raise(db, hi);
    if (hi_seq)
        lead_kept_seq_raise(db, hi_seq);
}

static void lead_replay_note(eng *db, uint64_t seq, uint64_t fno_end)
{
    if (!fno_end)
        return;
    pthread_mutex_lock(&db->lrq_mu);
    if (db->nlrq == db->caplrq) {
        size_t c = db->caplrq ? 2 * db->caplrq : 16;
        void *p = realloc(db->lrq, c * sizeof *db->lrq);
        if (!p) { /* not noted: the replay start stays lower than it could be (only the floor's lag), never above */
            pthread_mutex_unlock(&db->lrq_mu);
            return;
        }
        db->lrq = p;
        db->caplrq = c;
    }
    db->lrq[db->nlrq++] = (struct lrq_ent){seq, fno_end};
    lrq_pop_locked(db); /* lead_saved is stored before leader_replay_floor takes lrq_mu: one of the two sees both */
    pthread_mutex_unlock(&db->lrq_mu);
}

void leader_replay_floor(eng *db)
{
    pthread_mutex_lock(&db->lrq_mu);
    lrq_pop_locked(db);
    pthread_mutex_unlock(&db->lrq_mu);
}

int leader_rs_open(eng *db)
{
    struct rstate *rs = calloc(1, sizeof *rs);
    if (!rs)
        return TSDB_ERR_NOMEM;
    int rc = rs_load(db, rs); /* a promoted replica's carries on (replica_promote keeps it) */
    if (rc) {
        free(rs->drops);
        free(rs);
        return rc;
    }
    db->lrs = rs;
    /* the replay start as the writer's open left it: the ends of the kept segments it found on disk (db->lk), each
     * counted once the saved commit floor covers it (leader_replay_floor; the first save after the attach does); until
     * then the log start, below them, is the core's own */
    pthread_mutex_lock(&db->flush_lock);
    for (size_t i = 0; i < db->nlk; i++)
        if (db->lk[i].seq <= rs->kept && eng_test_mutant != MUT_REPLAY_OPEN_NONE)
            lead_replay_note(db, db->lk[i].seq, db->lk[i].fno_end);
    pthread_mutex_unlock(&db->flush_lock);
    return 0;
}

/* Lowest log position of an unpublished COMMIT or COLD marker of this leadership (publish_lock held; 0: none).
 * Every MK_COMMIT (leader_commit) and MK_COLD (jr_cold_ex) notes its files in db->lf with keep=false under buf_lock
 * before its WAL segment can be sealed, and raises rs->done under publish_lock once published. */
static uint64_t leader_unpub_min_locked(eng *db, const struct rstate *rs)
{
    if (eng_test_mutant == MUT_LEADER_KEPT_UNPUB)
        return 0; /* planted: ignores unpublished COMMIT/COLD markers */
    uint64_t lo = 0;
    pthread_mutex_lock(&db->lead_mu);
    for (size_t i = 0; i < db->nlf; i++)
        if (!db->lf[i].keep && db->lf[i].fno > rs->done && (!lo || db->lf[i].fno < lo))
            lo = db->lf[i].fno;
    pthread_mutex_unlock(&db->lead_mu);
    if (rs->doing_pos > rs->done && (!lo || rs->doing_pos < lo))
        lo = rs->doing_pos;
    if (rs->cold_pos > rs->done && (!lo || rs->cold_pos < lo))
        lo = rs->cold_pos;
    return lo;
}

static uint64_t leader_kept_pin_locked(eng *db, const struct rstate *rs)
{
    uint64_t pin = leader_unpub_min_locked(db, rs);
    uint64_t lpin = atomic_load_explicit(&db->lead_lossy_pin, memory_order_acquire);
    if (lpin && (!pin || lpin < pin))
        pin = lpin;
    uint64_t fpin = atomic_load_explicit(&db->feed_slot_pin, memory_order_acquire);
    if (fpin && (!pin || fpin < pin))
        pin = fpin;
    return pin;
}

/* Drains deferred flushed segments in db->lkq whose end lies strictly below any active publish/lossy pin
 * (publish_lock held). Returns the highest unblocked segment seq (0: none) and its fno_end in *end_out. */
static uint64_t leader_lkq_drain_locked(eng *db, const struct rstate *rs, uint64_t *end_out)
{
    uint64_t pin = leader_kept_pin_locked(db, rs);
    size_t n = 0;
    uint64_t seq = 0, end = 0;
    while (n < db->nlkq && (!pin || db->lkq[n].fno_end <= pin)) {
        seq = db->lkq[n].seq;
        end = db->lkq[n].fno_end;
        n++;
    }
    if (n) {
        memmove(db->lkq, db->lkq + n, (db->nlkq - n) * sizeof *db->lkq);
        db->nlkq -= n;
    }
    *end_out = end;
    return seq;
}

uint64_t leader_unpub_pin(eng *db)
{
    struct rstate *rs = db->lrs;
    if (!rs)
        return 0;
    pthread_mutex_lock(&db->publish_lock);
    uint64_t pin = leader_unpub_min_locked(db, rs);
    pthread_mutex_unlock(&db->publish_lock);
    return pin;
}

int leader_rs_kept(eng *db, uint64_t seq, uint64_t fno_end)
{
    struct rstate *rs = db->lrs;
    if (!rs || eng_test_mutant == MUT_LEADER_KEPT_NOSAVE)
        return 0;
    pthread_mutex_lock(&db->publish_lock); /* RSTATE's other writers (jr_precommit, jr_commit, leader_rs_drop) hold it */
    int rc = 0;
    if (seq > rs->kept) {
        uint64_t pin = leader_kept_pin_locked(db, rs);
        uint64_t kseq = 0, kend = 0;
        if (!pin || fno_end <= pin) {
            /* This segment and every earlier deferred one lie below all active pins (flushes go in segment order). */
            db->nlkq = 0;
            kseq = seq;
            kend = fno_end;
        } else {
            /* Blocked by an unpublished COMMIT/COLD or MK_LOSSY pin: drain any strictly earlier unblocked segments
             * and defer (seq, fno_end) until the publish finishes (jr_commit / jr_cold_commit / later flush). */
            kseq = leader_lkq_drain_locked(db, rs, &kend);
            if (db->nlkq == db->caplkq) {
                size_t c = db->caplkq ? db->caplkq * 2 : 8;
                void *p = realloc(db->lkq, c * sizeof *db->lkq);
                if (p) {
                    db->lkq = p;
                    db->caplkq = c;
                }
                /* realloc failure is safe: kept stays lower (never higher), an open replays the segment, and
                 * lk_unlink_upto still pins the segment while any unpublished COMMIT/COLD lies in it. */
            }
            if (db->nlkq < db->caplkq)
                db->lkq[db->nlkq++] = (struct lkept){seq, fno_end};
        }
        if (kseq > rs->kept) {
            rs->kept = kseq;
            if (eng_test_mutant == MUT_REPLAY_START_UNSAVED) /* planted: told before the save is durable */
                lead_replay_note(db, kseq, kend);
            if (replica_test_kept_hook)
                replica_test_kept_hook(db);
            rc = rs_save(db, rs);
            if (rc == 0 && eng_test_mutant != MUT_REPLAY_START_UNSAVED) /* a writer's open replays from the segment above */
                lead_replay_note(db, kseq, kend);
        }
    }
    pthread_mutex_unlock(&db->publish_lock);
    return rc;
}

void leader_rs_prune(eng *db, uint64_t lo)
{
    struct rstate *rs = db->lrs;
    if (!rs || eng_test_mutant == MUT_LEADER_RS_NO_PRUNE)
        return;
    if (eng_test_mutant == MUT_LEADER_RS_PRUNE_ALL)
        lo = UINT64_MAX; /* planted: a DROP the retained log still holds goes too */
    pthread_mutex_lock(&db->publish_lock); /* RSTATE's writers hold it */
    /* As rs_prune_drops on a replica: a DROP below every retained record has no rows before it left to replay. One at
     * `lo` itself is kept (the next segment need not start exactly there). */
    size_t k = 0;
    for (size_t i = 0; i < rs->ndrops; i++)
        if (rs->drops[i].pos >= lo)
            rs->drops[k++] = rs->drops[i];
    rs->ndrops = k;
    pthread_mutex_unlock(&db->publish_lock);
}

long leader_rs_ndrops(eng *db, uint64_t *first)
{
    struct rstate *rs = db->lrs;
    if (!rs)
        return -1;
    pthread_mutex_lock(&db->publish_lock);
    long n = (long)rs->ndrops;
    *first = n ? rs->drops[0].pos : 0;
    pthread_mutex_unlock(&db->publish_lock);
    return n;
}

int jr_precommit(eng *db, size_t n)
{
    struct rstate *rs = db->lrs;
    if (!eng_jr(db) || !lead_pos)
        return 0;
    lead_armed = db; /* the parts_commit that follows is this COMMIT's (jr_part_pos) */
    if (!rs || eng_test_mutant == MUT_LEADER_NO_RSTATE)
        return 0;
    rs->doing_pos = lead_pos;
    /* block numbers are taken under publish_lock: this commit's first */
    rs->doing_b0 = atomic_load(&db->next_block) + (eng_test_mutant == MUT_LEADER_B0_OFF ? 1000 : 0);
    rs->doing_n = n;
    return rs_save(db, rs);
}

void jr_commit(eng *db, enum jr_kind kind, const void *arg)
{
    if (atomic_load_explicit(&db->shlock, memory_order_acquire) != NULL)
        shlock_jr_commit_hook(db, kind, arg);
    struct rstate *rs = db->lrs;
    if (kind != JR_COMMIT || !eng_jr(db) || !rs || !lead_pos)
        return;
    uint64_t pos = lead_pos;
    lead_pos = 0;
    if (eng_test_mutant == MUT_LEADER_NO_RSTATE)
        return;
    rs->done = MAX(rs->done, pos);
    rs->doing_pos = rs->doing_b0 = rs->doing_n = 0;
    uint64_t kend = 0;
    uint64_t kseq = eng_test_mutant != MUT_LEADER_KEPT_NOSAVE ? leader_lkq_drain_locked(db, rs, &kend) : 0;
    if (kseq > rs->kept) {
        rs->kept = kseq;
        if (eng_test_mutant == MUT_REPLAY_START_UNSAVED)
            lead_replay_note(db, kseq, kend);
        if (replica_test_kept_hook)
            replica_test_kept_hook(db);
    } else {
        kend = 0;
    }
    int rc = rs_save(db, rs); /* fails the engine on error: a replica reopened from here would apply the COMMIT again */
    if (rc == 0 && kend && eng_test_mutant != MUT_REPLAY_START_UNSAVED)
        lead_replay_note(db, kseq, kend);
}

int leader_rs_drop(eng *db, int64_t ts)
{
    struct rstate *rs = db->lrs;
    uint64_t pos = lead_drop_pos;
    lead_drop_pos = 0;
    if (!eng_jr(db) || !rs || !pos || eng_test_mutant == MUT_LEADER_NO_RSTATE)
        return 0;
    pthread_mutex_lock(&db->publish_lock);
    struct rdrop *d = realloc(rs->drops, (rs->ndrops + 1) * sizeof *d);
    int rc = d ? 0 : TSDB_ERR_NOMEM;
    if (d) {
        rs->drops = d;
        rs->drops[rs->ndrops++] = (struct rdrop){pos, ts};
        rs->done = MAX(rs->done, pos);
        rc = rs_save(db, rs);
    } else {
        eng_fail(db, "recording a DROP in RSTATE", ENOMEM);
    }
    pthread_mutex_unlock(&db->publish_lock);
    return rc;
}

/* ---- what a snapshot reads (src/snapshot.c) ---- */

int leader_rs_image(eng *db, uint8_t **buf, size_t *len, uint64_t *done)
{
    static const struct rstate none;
    const struct rstate *rs = db->lrs ? db->lrs : &none; /* publish_lock held: RSTATE's writers hold it */
    *buf = rs_encode(rs, len);
    *done = rs->done;
    return *buf ? 0 : TSDB_ERR_NOMEM;
}

int leader_links_list(eng *db, uint64_t hi, struct lkfile **out, size_t *n)
{
    *out = NULL, *n = 0;
    pthread_mutex_lock(&db->lead_mu);
    struct lkfile *v = malloc((db->nlf ? db->nlf : 1) * sizeof *v);
    size_t k = 0;
    for (size_t i = 0; v && i < db->nlf; i++)
        if (db->lf[i].fno <= hi)
            v[k++] = db->lf[i];
    pthread_mutex_unlock(&db->lead_mu);
    if (!v)
        return TSDB_ERR_NOMEM;
    *out = v, *n = k;
    return 0;
}

void leader_link_name(char *buf, size_t cap, const struct lkfile *f, bool keep)
{
    if (keep)
        keep_path(buf, cap, f->fno, f->key);
    else
        stage_path(buf, cap, f->key);
}

uint64_t replica_replay_start(eng *db)
{
    struct replica *rp = db->rp;
    if (!rp) /* a leader (or a writer that is not one: 0) */
        return eng_test_mutant == MUT_REPLAY_START_LOG ? 0 : atomic_load(&db->lead_replay);
    uint64_t kept = atomic_load(&rp->kept_saved), first = 0, logstart = 0;
    bool high = eng_test_mutant == MUT_REPLAY_START_HIGH; /* planted: one segment too high */
    pthread_mutex_lock(&rp->segs_mu);
    for (size_t i = 0; i < rp->nsegs && !first; i++) {
        if (!logstart)
            logstart = rp->segs[i].first;
        if (rp->segs[i].first && (rp->segs[i].seq > kept || eng_test_mutant == MUT_REPLAY_START_LOG)) {
            if (high)
                high = false;
            else
                first = rp->segs[i].first;
        }
    }
    pthread_mutex_unlock(&rp->segs_mu);
    if (!first && logstart) /* every record is in a kept segment: an open replays from the next position appended */
        first = atomic_load(&rp->log_next);
    return MAX(first, logstart);
}

uint64_t replica_kept_seq(eng *db) { return db->rp ? atomic_load(&db->rp->kept_saved) : 0; }

uint64_t leader_kept_seq(eng *db) { return atomic_load(&db->lead_kept_seq); }

bool replica_test_mu_free(eng *db)
{
    if (!db->rp || pthread_mutex_trylock(&db->rp->mu) != 0)
        return false;
    pthread_mutex_unlock(&db->rp->mu);
    return true;
}

uint64_t replica_test_open_first(eng *db)
{
    return db->rp ? db->rp->open_first : 0;
}

uint64_t replica_test_napplied(eng *db)
{
    struct replica *rp = db->rp;
    if (!rp)
        return 0;
    pthread_mutex_lock(&rp->mu);
    uint64_t n = rp->napplied;
    pthread_mutex_unlock(&rp->mu);
    return n;
}

uint64_t replica_test_apply_reads(eng *db)
{
    struct replica *rp = db->rp;
    if (!rp)
        return 0;
    pthread_mutex_lock(&rp->mu);
    uint64_t n = rp->apply_reads;
    pthread_mutex_unlock(&rp->mu);
    return n;
}

size_t replica_test_ndrops(eng *db)
{
    struct replica *rp = db->rp;
    if (!rp)
        return 0;
    pthread_mutex_lock(&rp->mu);
    size_t n = rp->rs.ndrops;
    pthread_mutex_unlock(&rp->mu);
    return n;
}

int replica_disk_log_end(const char *vdir, const struct replfile_state *st, uint64_t *pos_out, uint64_t *epoch_out)
{
    *pos_out = 0;
    *epoch_out = 0;
    if (!st)
        return 0;
    if (st->unsure)
        return TSDB_ERR_CORRUPT;
    int dfd = open(vdir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dfd < 0)
        return errno == ENOENT ? 0 : TSDB_ERR_IO;
    DIR *d = dir_open_own(dfd);
    if (!d) {
        close(dfd);
        return TSDB_ERR_IO;
    }
    wal_seg *segs = NULL;
    size_t nseg = 0, cap = 0;
    int rc = 0;
    struct dirent *e;
    for (errno = 0; (e = readdir(d)); errno = 0) {
        uint64_t seq;
        int consumed = 0;
        if (!wal_file_name(e->d_name) || sscanf(e->d_name, "wal_%" SCNx64 ".log%n", &seq, &consumed) != 1 ||
            e->d_name[consumed])
            continue;
        if (nseg == cap) {
            size_t nc = cap ? cap * 2 : 16;
            wal_seg *s = realloc(segs, nc * sizeof *s);
            if (!s) {
                rc = TSDB_ERR_NOMEM;
                break;
            }
            segs = s;
            cap = nc;
        }
        memset(&segs[nseg], 0, sizeof segs[nseg]);
        segs[nseg].seq = seq;
        snprintf(segs[nseg].name, sizeof segs[nseg].name, "%s", e->d_name);
        nseg++;
    }
    if (rc == 0 && errno != 0)
        rc = TSDB_ERR_IO;
    closedir(d);
    if (rc == 0 && nseg > 1)
        qsort(segs, nseg, sizeof *segs, cmp_seg);

    struct repl_epoch *seg_ep = NULL;
    uint32_t nseg_ep = 0, seg_ep_cap = 0;
    uint64_t last_ep = 0, prev_end = 0, wal_end = 0;

    for (size_t k = 0; k < nseg && rc == 0; k++) {
        uint8_t *buf = NULL;
        size_t len = 0;
        rc = read_file(dfd, segs[k].name, &buf, &len);
        if (rc != 0)
            break;
        size_t pos = 0, rec;
        uint64_t seg_first = 0, seg_end = 0;
        wal_rec wr;
        while ((rec = wal_record(buf + pos, len - pos, segs[k].seq, pos, &wr)) != 0) {
            if (wr.fno >= FNO_BOUND_MAX || wr.span >= FNO_BOUND_MAX - wr.fno || wr.fno < seg_end) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            if (!seg_first)
                seg_first = wr.fno;
            seg_end = wr.fno + wr.span;
            pos += rec;
        }
        if (rc == 0 && pos < len) {
            if (k + 1 < nseg || wal_valid_after(buf, len, pos, segs[k].seq, 0))
                rc = TSDB_ERR_CORRUPT;
        }
        free(buf);
        if (rc != 0)
            break;
        if (seg_first) {
            if (prev_end && seg_first < prev_end) {
                rc = TSDB_ERR_CORRUPT;
                break;
            }
            prev_end = seg_end;
            if (seg_end - 1 > wal_end)
                wal_end = seg_end - 1;
            uint64_t ep = segs[k].seq >> 40;
            if (ep && ep > last_ep) {
                if (nseg_ep == seg_ep_cap) {
                    uint32_t nc = seg_ep_cap ? seg_ep_cap * 2 : 8;
                    struct repl_epoch *p = realloc(seg_ep, nc * sizeof *p);
                    if (!p) {
                        rc = TSDB_ERR_NOMEM;
                        break;
                    }
                    seg_ep = p;
                    seg_ep_cap = nc;
                }
                seg_ep[nseg_ep++] = (struct repl_epoch){.epoch = ep, .start = seg_first};
                last_ep = ep;
            }
        }
    }
    free(segs);
    uint64_t fno_next = 0;
    bool fno_torn = false;
    int frc = rc == 0 ? fno_peek(dfd, &fno_next, &fno_torn) : 0;
    (void)fno_torn;
    close(dfd);

    if (rc == 0 && frc == TSDB_ERR_IO)
        rc = TSDB_ERR_IO;
    if (rc == 0 && wal_end > 0 && wal_end < st->floor)
        rc = TSDB_ERR_CORRUPT;
    if (rc == 0) {
        uint64_t log_end = MAX(st->floor, wal_end);
        /* Match replica_open_log: when FNO is readable and proves the log once passed log_end, WAL records were lost
         * or truncated and the true end is unknown. Corrupt/missing FNO alone is tolerated when WAL + REPL are intact
         * (e.g. corrupt FNO that triggered the refused open, test_cluster snaprefused). */
        if (frc == 0 && (fno_next >= FNO_BOUND_MAX || (fno_next > 0 && fno_next - 1 > log_end)))
            rc = TSDB_ERR_CORRUPT;
    }
    if (rc == 0) {
        uint64_t log_end = MAX(st->floor, wal_end);
        struct repl_epoch *hist = NULL;
        uint32_t nhist = 0;
        rc = replfile_history(st, seg_ep, nseg_ep, log_end, &hist, &nhist);
        if (rc == 0) {
            uint64_t ep = 0;
            for (uint32_t i = 0; i < nhist && hist[i].start <= log_end; i++)
                ep = hist[i].epoch;
            if (log_end > 0 && ep == 0)
                rc = TSDB_ERR_CORRUPT;
            else
                *pos_out = log_end, *epoch_out = ep;
        }
        free(hist);
    }
    free(seg_ep);
    return rc;
}
