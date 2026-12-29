/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * tsdbd's cluster volume manager (docs/design-cluster.md §3.1, §8.5; DECISION D2 of r3-scope/PLAN.md).
 *
 * The cluster thread pushes the replicated volume records that name this server (cluster_set_volume_watch, a copy
 * under `mu`, never blocking); this thread does the I/O. For each record:
 *
 *   1. The directory <dir>/v<N> (server/cvolfs.c does the disk side of steps 1 and 2). A new one is made whole or
 *      not at all: <dir>/v<N>.tmp (removed first if a crash left one), META (the root's format lines, volume=N,
 *      volume_uuid=, cluster=, requires=cluster,replica), REPL (src/replfile.c: the replica instance `rid` from the
 *      record, generation 0) and FNO, each fsynced, the directory fsynced, renamed to v<N>, the root fsynced. An existing one must hold the record's
 *      rid (else it is another instance of the
 *      replica: refused, naming both) and a generation at or above the record's open_gen (else it is an older copy
 *      of the directory: refused, naming both).
 *   2. The open generation: REPL's generation + 1 and a random nonce of this open, saved (replfile_save: the older
 *      slot, fdatasync) before they are reported. The heartbeat carries (rid, gen, nonce); the metadata leader commits
 *      REPLICA_OPEN (cluster.c, propose_opens) when gen is above the record's. Until this server's copy shows exactly
 *      this open (gen and nonce) the volume is declared but not open: requests get UNAVAILABLE (RECOVERING), so
 *      nothing answers, acknowledges or leads under a generation the group has not recorded. The nonce is what tells
 *      two opens with one generation apart: a copy of the directory restored from generation G-1 and opened while
 *      this server's copy of the metadata still showed G-1 saves G again, which the group already holds from the open
 *      that the copy predates. A record at or above this open's generation that is not this open's, and a REPL whose
 *      generation equals the record's under another nonce (that stale open saved it), are an older copy: refused.
 *   3. The engine (tsdb_cvol_open): the record's leader as a writer, every other replica as a replica
 *      (eng_open_replica). Until r3d-stream wires the replication stream a leader takes no writes: it is opened as a
 *      replica too, unless the test switch TSDB_CLUSTER_WRITES=1 (environment, read once at start) says otherwise.
 *      A replica's engine answers READONLY; tsdbd turns that into UNAVAILABLE with TSDB_WHY_FENCED (cvol_why).
 *
 * A REPL that is missing, has no valid slot or cannot be read, one that belongs to another volume, cluster or node, and
 * a failed save (fail-stop for the volume: the handle is dropped, never retried) refuse the volume with a line naming
 * the path. A torn REPL (one slot damaged) is "unsure": its fence, led, floor and log start are not trusted (none is
 * used yet: the replica driver is not wired; the flag is saved with the next open, kept in `unsure` for r3a to gate on,
 * and cleared only by a save that sets fence = led = the group's epoch), and replfile skips a belt in the open
 * generation. The older-copy rule holds on the slot that was read, belt removed: a torn REPL is accepted only when
 * that slot is one open behind the record (rot of the newest slot), one open and a belt behind (the save of the record
 * followed a torn load) or at or above it. A copy exactly one open behind whose newest slot is damaged looks like rot
 * of the current copy: it is let in, reported unsure.
 *
 * A received snapshot's install (server/snapinst.c, R4 plan D5, D6, D18) runs on the snapshot worker through
 * cvol_install, which takes the volume from this manager for its length (MV_INSTALL: requests get UNAVAILABLE
 * RECOVERING, the manager leaves the volume alone, the old open is still what the heartbeat reports). Which path a
 * volume takes depends on what is open: an open one (MV_OPEN) has its driver stopped and its engine closed first
 * (repld_close: tsdb_cvol_replace with nothing new, so no reference, lookup or read of the old copy is left and the
 * engine's DIVERGED flag goes with it), and only then is the old REPL read as the install's `keep`; one with no engine
 * (MV_WAIT: a fresh learner or a reset member before its open was recorded; MV_REFUSED: a volume refused at start)
 * is installed as it is, with the REPL on disk as `keep` if there is one. Only a driver asks for a snapshot
 * (rsnap_need, rsnap_rebuild need its rvol), so that second path is taken only by a copy that completes after its
 * driver was closed and before the volume was opened again (a set change or a reset during the transfer): a fresh
 * learner opens an empty engine and asks from it (the first path), and a volume refused at start never asks; it is
 * not driven by a test (a requester without a driver is R4's open item, docs/tasks/r4-xferinst-followups.md). The
 * install compares the copy with the log the joined driver left (repld_close_end): the driver appends until it is
 * stopped, and the manager's M.op can hold the install that long. Either way the volume then goes through
 * steps 1-3 again as for a new record (MV_REPREP: cvolfs_prepare, whose snapinst_leftovers finishes what a crash left,
 * a new open generation, REPLICA_OPEN waited for, repld_open with the installed REPL's log start, floor and history),
 * whether the install was done, refused or failed: nothing is served from the volume before that open is recorded.
 * The install's fn removes a copy it did not install before the hand-back (or leaves it with its SNAPDONE for
 * snap_leftovers): the prepare that follows runs snap_leftovers on v<N>.snap, which must not meet a removal by
 * another thread. While MV_INSTALL and MV_REPREP the heartbeat reports the volume RECOVERING with its old open
 * generation. A DIVERGED replica may still be in the ISR then (it asks as soon as it stops): the leader still counts
 * on what it acknowledged, which is why a copy older than its log is never taken (repld_end_refuses).
 * tsdb_cvol_replace never opens the installed directory, so it carries no DIVERGED over (the snapshot holds no
 * DIVERGED file: a fresh copy is not the diverged one).
 * Mutants (TSDB_CVOL_MUTANT, tests only): `noopengen` opens the engine before REPLICA_OPEN commits; `anynonce` opens
 * under a record of the right generation whatever its nonce; `salvagestop` leaves a salvage that waits for a replica to
 * itself when the server stops (cvol_stop; test_cluster salvage, step 11); `removeinst` forgets a removed replica while
 * a snapshot's install has its volume (test_cluster removeinst); the others are in cvolfs.h (`samerid`,
 * `replnonce`, `nononce`, `trustunsure`, `tornstale`, `nodirsync`). Test switch: TSDB_CLUSTER_TEST stale_first_watch=1
 * lowers this server's open generations in the first push of its metadata copy by one (a copy one REPLICA_OPEN
 * behind, as when the log catch-up after a restart applies in steps).
 */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdarg.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "bkcopy.h"
#include "chunksrv.h"
#include "cvol.h"
#include "cvolfs.h"
#include "shvol.h"
#include "disks.h"
#include "repld.h"
#include "restore.h"
#include "scrubd.h"
#include "chunkpeer.h"
#include "csalvage.h"
#include "cvolset.h"
#include "../client/tsdb_crypto.h"
#include "../src/bkcut.h"
#include "../src/bkstore.h"
#include "../src/compat.h"
#include "../src/cvol.h"
#include "../src/chunk.h"
#include "../src/ecpart.h"
#include "../src/ecsalvage.h"
#include "../src/internal.h"
#include "../src/replfile.h"
#include "../src/snapshot.h"
#include "tsdb_protocol.h"

enum { MV_NONE = 0, MV_WAIT, MV_OPEN, MV_REFUSED, MV_INSTALL /* cvol_install holds it */, MV_REPREP /* prepare again */,
       MV_RESTORING /* P3: rep[0] waiting for VOLCMD_RESTORE install */ };

#define WAL_RATE_BUCKETS 60 /* 60 x 1 min = 1 hour sliding window (E51) */

struct mvol {
    uint32_t number;
    int state;
    uint8_t fault_reason; /* enum cluster_fault_reason when state == MV_REFUSED (R9, D6) */
    int opened_once;      /* 1 once open_engine ran for this volume in this process */
    int writer;   /* opened as the writer */
    int rec_is_leader; /* 1 when the latest metadata record names this server as leader */
    uint64_t wait_since_ns; /* monotonic ns when this volume entered MV_WAIT (bounds CL_ROLE_PROMOTING report) */
    uint64_t rid; /* the directory's */
    uint64_t gen; /* the generation this open saved */
    uint64_t nonce; /* and its draw */
    int unsure;   /* REPL was unsure at this open: its fence, led and log start are not trusted (r3a gates on it) */
    uint64_t epoch;
    uint64_t push; /* of the record that epoch and rec_is_leader are from */
    int unnamed; /* the push does not name this server for it and it was kept: that line was said, no more than that */
    uint64_t rec_rid; /* the rid the record gave this server when prepare ran (refused or not): CVS_RESET compares it */
    int installed;    /* prepared again after an installed snapshot (TSDB_REPLD_MUTANT=snapservebeforeopen opens it at once) */
    char disk_root[PATH_MAX]; /* R13 (D14): disk root directory holding v<N> */
    uint8_t store_id[16];     /* R13 (D14): disk store_id holding v<N> (reported in HBS_VOLUMES) */
    int refused_disk_down;    /* R13 (r13-fault): 1 when MV_REFUSED solely because its disk was non-UP */
    uint64_t refused_since_ns; /* monotonic ns when open_engine failed with CL_FAULT_CORRUPT_OPEN (R4 follow-up) */
    uint64_t ec_reopen_ns;    /* R10: last monotonic ns of follower EC-attach reopen (rate-limits retries) */
    uint32_t ec_reopen_tries; /* R10: consecutive EC-attach reopen attempts without ec_cluster (caps retry loops) */
    /* E51: 1-hour sliding window of WAL bytes written by this replica. */
    uint64_t wal_last_bytes;
    uint64_t wal_first_s;
    uint64_t wal_last_min;
    uint64_t wal_buckets[WAL_RATE_BUCKETS];
    double wal_bps;
    /* R14: O(1) cache for cvol_vol_has_lost_ec (invalidated on parts_gen, applied, stripe_version, or filled_gen). */
    uint64_t lost_ec_pgen;
    uint64_t lost_ec_applied;
    uint64_t lost_ec_sver;
    uint64_t lost_ec_fgen;
    int8_t lost_ec_valid;
    int8_t lost_ec_val;
};

static struct {
    pthread_mutex_t op; /* above mu: the manager holds it per record, cvol_install across its close and its hand-back */
    int inst_closed;    /* under op: cvol_stop ran, no install takes a volume any more */
    int servebeforeopen; /* TSDB_REPLD_MUTANT=snapservebeforeopen */
    int noenginepath;    /* TSDB_REPLD_MUTANT=noenginepath: refuse cvol_install when no engine is open */
    int installhbok;     /* TSDB_REPLD_MUTANT=installhbok: report CL_HEALTH_OK instead of RECOVERING during install */
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
    int started, stop, dirty, active, disks_ready, storage_only;
    pthread_t feed_th; /* feed_main: hands the records to the volumes that are open */
    pthread_cond_t feed_cv;
    int feed;          /* under mu: a push, or a volume that opened, since feed_main last looked */
    uint64_t pushes;   /* on_watch calls, for cluster_vol_rec.push */
    int feedbymgr;     /* TSDB_CVOL_MUTANT=feedbymgr: the manager's pass hands them on, as before */
    uint32_t storage_warned[CLUSTER_REPORT_VOLS];
    uint32_t nstorage_warned;
    int salvage_active;
    int restore_active;
    pthread_cond_t restore_cv;
    uint32_t restore_busy[CLUSTER_REPORT_VOLS];
    uint32_t nrestore_busy;
    int synced; /* the manager has gone through the volume records of a metadata copy once (every one declared) */
    uint32_t init_vols[CLUSTER_REPORT_VOLS]; /* R9 (D5): volumes held at startup (first push) */
    uint32_t ninit;
    int init_done; /* 1 once every startup volume finished its first open (opened or refused); never cleared again */
    unsigned slow_open_ms; /* TSDB_CLUSTER_TEST slow_open_ms=N (tests only) */
    unsigned slow_open_from; /* slow_open_from=V: only of the volumes numbered V and up */
    tsdb *t;
    char dir[4096];
    _Atomic uint32_t self; /* written by the watch (under mu), read by the manager thread without it */
    uint64_t incarnation; /* of this run: REPL says which run saved last (cvolfs.c) */
    struct cluster_vol_rec recs[CLUSTER_REPORT_VOLS]; /* the latest push */
    uint32_t nrecs;
    struct mvol vols[CLUSTER_REPORT_VOLS]; /* what this manager made of them; under mu */
    uint32_t nvols;
    int writes;  /* TSDB_CLUSTER_WRITES=1 */
    int replica_reads; /* TSDB_REPLICA_READS=1: a replica with a lease answers reads (tests only, until REPLICA_OK) */
    int mutant;  /* 1 noopengen, 3 anynonce, 4 refusedsilent, 5 salvagestop, 6 removeinst, 7 unnamedonce (the others are
                  * cvolfs.h's) */
    bool divergeisr; /* TSDB_REPLD_MUTANT=divergeisr: the planted "DIVERGED stays healthy" skips this report too */
    int stale_first; /* TSDB_CLUSTER_TEST stale_first_watch=1, until the first push */
    unsigned unreach_ms; /* UNREACH_MS, or TSDB_CVOL_TEST unreach_ms=N (tests only: a report later than the leader's
                          * shrink request, which cluster.c's cut_move holds for, test_cluster cuthold) */
    int backup_hold_file; /* TSDB_CVOL_TEST backup_hold_file=1 (tests only: pause mid-copy while <dir>/backup_hold) */
    int sweep_hold_file;  /* TSDB_CVOL_TEST sweep_hold_file=1 (tests only: pause before startup sweep) */
    int mgr_hold_file;    /* TSDB_CVOL_TEST mgr_hold_file=1 (tests only: mgr_test_hold) */
    struct bkcopy *bkcopy; /* P3: background volume backup copy worker (backup_max=1, backup_mb_s=100) */
} M = {.op = PTHREAD_MUTEX_INITIALIZER, .mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER,
       .restore_cv = PTHREAD_COND_INITIALIZER};

#define say cvolfs_say

static struct mvol *mv_get(uint32_t number)
{
    for (uint32_t i = 0; i < M.nvols; i++)
        if (M.vols[i].number == number)
            return &M.vols[i];
    return NULL;
}

static uint64_t mono_sec(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec;
}

static int store_id_nonzero(const uint8_t id[16])
{
    uint8_t acc = 0;
    for (int i = 0; i < 16; i++)
        acc |= id[i];
    return acc != 0;
}

/* Refreshes each open volume's 1-hour WAL ingest rate (bytes/s) off M.mu (mgr_main thread only). */
static void sample_wal_rates(void)
{
    uint32_t nums[CLUSTER_REPORT_VOLS];
    uint32_t n = 0;
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < M.nvols && n < CLUSTER_REPORT_VOLS; i++)
        if (M.vols[i].state == MV_OPEN)
            nums[n++] = M.vols[i].number;
    pthread_mutex_unlock(&M.mu);
    if (n == 0 || !M.t)
        return;
    uint64_t cur_bytes[CLUSTER_REPORT_VOLS];
    uint8_t have[CLUSTER_REPORT_VOLS];
    for (uint32_t i = 0; i < n; i++) {
        struct eng *db = tsdb_cvol_ref(M.t, nums[i]);
        if (db) {
            cur_bytes[i] = atomic_load_explicit(&db->st_wal_bytes, memory_order_relaxed);
            have[i] = 1;
            tsdb_cvol_unref(&db);
        } else {
            cur_bytes[i] = 0;
            have[i] = 0;
        }
    }
    uint64_t now_s = mono_sec();
    uint64_t now_min = now_s / 60;
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < n; i++) {
        if (!have[i])
            continue;
        struct mvol *m = mv_get(nums[i]);
        if (!m)
            continue;
        if (m->wal_first_s == 0) {
            /* Engine opened before first sample without timestamp: baseline at cur_bytes so we never spike on 1 s. */
            m->wal_first_s = now_s ? now_s : 1;
            m->wal_last_min = now_min;
            m->wal_last_bytes = cur_bytes[i];
        } else {
            uint64_t delta = cur_bytes[i] >= m->wal_last_bytes ? cur_bytes[i] - m->wal_last_bytes : cur_bytes[i];
            m->wal_last_bytes = cur_bytes[i];
            if (now_min > m->wal_last_min) {
                uint64_t adv = now_min - m->wal_last_min;
                if (adv >= WAL_RATE_BUCKETS) {
                    memset(m->wal_buckets, 0, sizeof m->wal_buckets);
                } else {
                    for (uint64_t k = 1; k <= adv; k++)
                        m->wal_buckets[(m->wal_last_min + k) % WAL_RATE_BUCKETS] = 0;
                }
                m->wal_last_min = now_min;
            }
            m->wal_buckets[now_min % WAL_RATE_BUCKETS] += delta;
        }
        uint64_t sum = 0;
        for (int b = 0; b < WAL_RATE_BUCKETS; b++)
            sum += m->wal_buckets[b];
        uint64_t elapsed = now_s > m->wal_first_s ? now_s - m->wal_first_s : 1;
        if (elapsed > 3600)
            elapsed = 3600;
        m->wal_bps = (double)sum / (double)elapsed;
    }
    pthread_mutex_unlock(&M.mu);
}

/* Builds the cvolfs_disk table from disks_list() (falling back to M.dir) with per-disk replica counts and 1h WAL bps. */
static int build_cvolfs_disks(struct cvolfs_disk *out, int cap, uint32_t exclude_vol)
{
    int lim = cap < DISKS_MAX ? cap : DISKS_MAX;
    struct disk_info *di = calloc((size_t)lim, sizeof *di);
    int nd = di ? disks_list(di, lim) : 0;
    if (nd == 0) {
        memset(&out[0], 0, sizeof out[0]);
        snprintf(out[0].path, sizeof out[0].path, "%s", M.dir);
        out[0].disk_class = DISK_CLASS_SSD;
        out[0].state = META_STORE_UP;
        out[0].present = 1;
        nd = 1;
    } else {
        for (int i = 0; i < nd; i++) {
            memset(&out[i], 0, sizeof out[i]);
            memcpy(out[i].path, di[i].path, sizeof out[i].path);
            out[i].path[sizeof out[i].path - 1] = '\0';
            memcpy(out[i].store_id, di[i].store_id, 16);
            out[i].disk_class = di[i].disk_class;
            out[i].state = di[i].state;
            out[i].present = di[i].present;
            out[i].recovering = di[i].recovering;
            if (di[i].have_usage) {
                out[i].have_usage = 1;
                if (di[i].young_room_bytes > 0) {
                    out[i].size_bytes = di[i].young_room_bytes;
                    out[i].used_bytes = di[i].young_used_bytes;
                } else {
                    out[i].size_bytes = 1;
                    out[i].used_bytes = 1;
                }
            }
        }
    }
    free(di);
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < M.nvols; i++) {
        const struct mvol *m = &M.vols[i];
        if (m->number == exclude_vol || m->state == MV_NONE || !m->disk_root[0])
            continue;
        int nz = store_id_nonzero(m->store_id);
        for (int d = 0; d < nd; d++) {
            if ((nz && memcmp(out[d].store_id, m->store_id, 16) == 0) ||
                (!nz && strcmp(out[d].path, m->disk_root) == 0)) {
                out[d].nreplicas++;
                out[d].wal_bps += m->wal_bps;
                break;
            }
        }
    }
    pthread_mutex_unlock(&M.mu);
    return nd;
}

static uint64_t cvol_mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* P3 (E42): returns 1 if v<N> is already installed on disk with matching rid (finishing any SNAPDONE swap first),
 * else 0 with chosen target disk root and store_id populated so rep[0] can hold MV_RESTORING until VOLCMD_RESTORE. */
static int check_restore_installed(const struct cluster_vol_rec *r, char root_out[PATH_MAX], uint8_t sid_out[16])
{
    root_out[0] = '\0';
    memset(sid_out, 0, 16);
    struct cvolfs_disk *disks = calloc(DISKS_MAX, sizeof *disks);
    if (!disks) {
        snprintf(root_out, PATH_MAX, "%s", M.dir);
        return 0;
    }
    int nd = build_cvolfs_disks(disks, DISKS_MAX, r->number);
    for (int i = 0; i < nd; i++) {
        if (!cvolfs_disk_scannable(&disks[i], r->log_on_hdd))
            continue;
        (void)snap_leftovers(disks[i].path, r->number);
        char vdir[PATH_MAX + 32];
        snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, disks[i].path, r->number);
        int dfd = open(vdir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dfd < 0)
            continue;
        struct replfile *rf = NULL;
        struct replfile_state st;
        memset(&st, 0, sizeof st);
        bool torn = false;
        int rc = replfile_load(dfd, &rf, &st, &torn);
        close(dfd);
        if (rf)
            replfile_close(rf);
        int match = (rc == 0 && st.rid == r->rid);
        replfile_state_free(&st);
        if (match) {
            snprintf(root_out, PATH_MAX, "%s", disks[i].path);
            memcpy(sid_out, disks[i].store_id, 16);
            free(disks);
            return 1;
        }
    }
    int pick = cvolfs_pick_disk(disks, nd, r->young_move_pct, r->log_on_hdd);
    if (pick >= 0 && pick < nd) {
        snprintf(root_out, PATH_MAX, "%s", disks[pick].path);
        memcpy(sid_out, disks[pick].store_id, 16);
    } else {
        snprintf(root_out, PATH_MAX, "%s", M.dir);
    }
    free(disks);
    return 0;
}

static void hold_restoring(const struct cluster_vol_rec *r, const char *disk_root, const uint8_t store_id[16])
{
    int rc = tsdb_cvol_declare(M.t, r->number, r->name);
    if (rc != 0)
        say("volume %" PRIu32 " (%s): cannot declare for restore: %s", r->number, r->name, tsdb_strerror(rc));
    struct mvol m;
    memset(&m, 0, sizeof m);
    m.number = r->number;
    m.state = MV_RESTORING;
    m.epoch = r->epoch;
    m.rec_rid = r->rid;
    m.rec_is_leader = 1;
    snprintf(m.disk_root, sizeof m.disk_root, "%s", disk_root && disk_root[0] ? disk_root : M.dir);
    memcpy(m.store_id, store_id, 16);
    if (store_id_nonzero(m.store_id))
        disks_io_bind_vol(r->number, m.store_id);
    pthread_mutex_lock(&M.mu);
    struct mvol *old = mv_get(r->number);
    if (old)
        *old = m;
    else if (M.nvols < CLUSTER_REPORT_VOLS)
        M.vols[M.nvols++] = m;
    pthread_mutex_unlock(&M.mu);
    say("volume %" PRIu32 " (%s): awaiting restore install on %s (UNAVAILABLE RECOVERING)", r->number, r->name,
        m.disk_root);
}

/* step 1 and 2 for a record not seen yet (the disk side is cvolfs_prepare_disks); the new state under mu */
static void prepare(const struct cluster_vol_rec *r)
{
    struct mvol m = {.number = r->number, .state = MV_REFUSED, .fault_reason = CL_FAULT_REFUSED,
                     .epoch = r->epoch, .rec_rid = r->rid};
    sample_wal_rates();
    pthread_mutex_lock(&M.mu);
    uint32_t self = M.self;
    int stale_first = M.stale_first;
    pthread_mutex_unlock(&M.mu);
    m.rec_is_leader = (r->leader == self);
    int rc = tsdb_cvol_declare(M.t, r->number, r->name);
    if (rc != 0) {
        if (rc == TSDB_ERR_CORRUPT)
            m.fault_reason = CL_FAULT_CORRUPT_OPEN;
        say("volume %" PRIu32 " (%s): cannot be declared: %s", r->number, r->name, tsdb_strerror(rc));
    } else {
        struct cvolfs_rec fr = {.number = r->number,
                                .node = self,
                                .incarnation = M.incarnation,
                                .rid = r->rid,
                                .open_gen = r->open_gen,
                                .open_nonce = r->open_nonce,
                                .stale_first = stale_first,
                                .young_move_pct = r->young_move_pct,
                                .log_on_hdd = r->log_on_hdd};
        struct cvolfs_open o;
        memset(&o, 0, sizeof o);
        snprintf(fr.name, sizeof fr.name, "%s", r->name);
        memcpy(fr.uuid, r->uuid, 16);
        memcpy(fr.cluster, r->cluster, 16);
        struct cvolfs_disk *disks = calloc(DISKS_MAX, sizeof *disks);
        int prc = -1;
        if (disks) {
            int nd = build_cvolfs_disks(disks, DISKS_MAX, r->number);
            prc = cvolfs_prepare_disks(M.dir, disks, nd, &fr, &o);
            free(disks);
        }
        if (prc == 0) {
            if (r->open_gen == 0)
                scrubd_vol_reset(r->number); /* fresh/reset directory: clear any preloaded damage from set-aside dir */
            m.rid = o.rid;
            m.gen = o.gen;
            m.nonce = o.nonce;
            m.unsure = o.unsure;
            snprintf(m.disk_root, sizeof m.disk_root, "%s", o.disk_root[0] ? o.disk_root : M.dir);
            memcpy(m.store_id, o.store_id, 16);
            if (store_id_nonzero(m.store_id))
                disks_io_bind_vol(r->number, m.store_id);
            m.state = MV_WAIT;
            m.wait_since_ns = cvol_mono_ns();
            m.fault_reason = CL_FAULT_NONE;
            say("volume %" PRIu32 " (%s): open generation %" PRIu64 ", waiting for the metadata group to record it",
                r->number, r->name, m.gen);
        } else if (prc == TSDB_ERR_CORRUPT) {
            m.fault_reason = CL_FAULT_CORRUPT_OPEN;
        } else if (prc == TSDB_ERR_UNAVAILABLE) {
            m.refused_disk_down = 1;
            memcpy(m.store_id, o.store_id, 16);
        }
    }
    int stored = 0;
    pthread_mutex_lock(&M.mu);
    struct mvol *old = mv_get(r->number); /* MV_REPREP: prepared again after an install */
    if (old) {
        m.installed = old->installed;
        m.wal_last_bytes = old->wal_last_bytes;
        m.wal_first_s = old->wal_first_s;
        m.wal_last_min = old->wal_last_min;
        memcpy(m.wal_buckets, old->wal_buckets, sizeof m.wal_buckets);
        m.wal_bps = old->wal_bps;
        *old = m;
        stored = 1;
    } else if (M.nvols < CLUSTER_REPORT_VOLS) {
        M.vols[M.nvols++] = m;
        stored = 1;
    }
    pthread_mutex_unlock(&M.mu);
    if (stored && m.state == MV_WAIT)
        cluster_beat_soon(); /* report the new open generation at the next duty tick instead of waiting heartbeat_ms */
}

/* step 3 once the generation is recorded */
static void open_engine(const struct cluster_vol_rec *r, struct mvol *m)
{
    char root[PATH_MAX], vdir[4200];
    pthread_mutex_lock(&M.mu);
    snprintf(root, sizeof root, "%s", m->disk_root[0] ? m->disk_root : M.dir);
    int first_open = !m->opened_once;
#ifdef TSDB_TEST_HOOKS
    int do_slow = M.slow_open_ms > 0 && !m->opened_once && r->number >= M.slow_open_from;
    unsigned slow_ms = M.slow_open_ms;
#endif
    pthread_mutex_unlock(&M.mu);
    snprintf(vdir, sizeof vdir, "%s/v%" PRIu32, root, r->number);
    if (first_open) {
        char bkname[48];
        snprintf(bkname, sizeof bkname, "v%" PRIu32 ".bkwork", r->number);
        (void)bk_cleanup_stale(root, bkname);
    }
#ifdef TSDB_TEST_HOOKS
    if (do_slow) {
        say("volume %" PRIu32 " (%s): delaying first open by %u ms (TSDB_CLUSTER_TEST slow_open_ms)", r->number,
            r->name, slow_ms);
        unsigned rem = slow_ms;
        while (rem > 0) {
            pthread_mutex_lock(&M.mu);
            int stp = M.stop;
            pthread_mutex_unlock(&M.mu);
            if (stp)
                return;
            unsigned step = rem > 50 ? 50 : rem;
            struct timespec d = {0, (long)step * 1000000L};
            nanosleep(&d, NULL);
            rem -= step;
        }
    }
#endif
    int writer = r->leader == M.self && M.writes;
    /* replication (server/repld.c) opens it as a replica with REPL's floor; the record's leader promotes itself */
    int rc = chunkpeer_cluster_prepare(r->number, vdir); /* r8f: an ec volume's META asks for the peer cold ops */
    if (rc == 0)
        rc = M.writes ? tsdb_cvol_open(M.t, r->number, vdir, !writer, 0) : repld_open(r, root);
    pthread_mutex_lock(&M.mu);
    m->opened_once = 1;
    if (rc == 0) {
        m->state = MV_OPEN;
        M.feed = 1; /* pushes that came during the open: the engine has the record of the pass's start */
        pthread_cond_signal(&M.feed_cv);
        m->installed = 0;
        m->fault_reason = CL_FAULT_NONE;
        m->refused_since_ns = 0;
        m->writer = writer;
        if (m->wal_first_s == 0) {
            uint64_t now_s = mono_sec();
            m->wal_first_s = now_s ? now_s : 1;
            m->wal_last_min = m->wal_first_s / 60;
        }
        m->wal_last_bytes = 0; /* newly opened engine starts with st_wal_bytes == 0 */
    } else {
        m->state = MV_REFUSED;
        m->installed = 0;
        m->fault_reason = rc == TSDB_ERR_CORRUPT ? CL_FAULT_CORRUPT_OPEN : CL_FAULT_REFUSED;
        m->refused_since_ns = rc == TSDB_ERR_CORRUPT ? cvol_mono_ns() : 0;
    }
    pthread_mutex_unlock(&M.mu);
    cluster_beat_soon(); /* publish CL_HEALTH_OK (clearing stale CL_HEALTH_RECOVERING) or LOCAL_FAULT at once */
    if (rc == 0) {
        disk_usage_kick();
        say("volume %" PRIu32 " (%s): open as the %s, generation %" PRIu64, r->number, r->name,
            writer ? "writer" : r->leader == M.self ? "leader (writes off until replication: a replica)" : "replica",
            m->gen);
    } else
        say("volume %" PRIu32 " (%s): the open of %s failed: %s", r->number, r->name, vdir, tsdb_strerror(rc));
}

/* R9 (D5): clear HBS_NODE `opening` once every startup volume (recorded on the first push) has finished its first open
 * (opened, refused, or removed); never sets opening=1 again for volumes added later. */
static void check_init_done(void)
{
    int done = 0;
    pthread_mutex_lock(&M.mu);
    if (M.synced && !M.init_done) {
        done = 1;
        for (uint32_t i = 0; i < M.ninit; i++) {
            const struct mvol *m = mv_get(M.init_vols[i]);
            if (m && m->state != MV_OPEN && m->state != MV_REFUSED) {
                done = 0;
                break;
            }
        }
        if (done)
            M.init_done = 1;
    }
    pthread_mutex_unlock(&M.mu);
    if (done) {
        cluster_set_opening(0);
        cluster_beat_soon();
    }
}

/* cvolset_record's CVS_AGAIN (a replica reset, or a committed removal): the manager drops what it made of the volume, so
 * that prepare runs again on this push (cvolset_prepare sets the old directory aside). cvolset_close closes what is open
 * and sets a removed directory aside; the volume is kept when that fails. The new state: MV_NONE, or `st` when kept. */
static int forget(uint32_t number, int st)
{
    if (st != MV_NONE && cvolset_close(number) != 0)
        return st;
    scrubd_vol_reset(number);
    pthread_mutex_lock(&M.mu);
    struct mvol *m = mv_get(number);
    if (m)
        *m = M.vols[--M.nvols];
    pthread_mutex_unlock(&M.mu);
    return MV_NONE;
}

static int cvol_bk_cut_running(uint32_t vol, uint64_t backup_id, void *ctx); /* below, with BK */

/* A cut left by a crash holds hard links to every part of its volume. open_engine removes it only when this node opens
 * that same volume on that same disk again; one whose replica moved away while the server was down would keep its
 * bytes for good. So every root is swept for the names bk_cut makes, whether or not the volume is held here. */
static void sweep_orphan_cuts(const char *root)
{
    int rc = bk_sweep_orphan_cuts(root, cvol_bk_cut_running, NULL);
    if (rc != 0)
        say("sweep of stale backup cuts in %s failed: %s", root, tsdb_strerror(rc));
}

static void sweep_all_disks(void)
{
    int log_on_hdd = 0;
    const struct cluster_copy *cp = cluster_copy_get();
    if (cp) {
        log_on_hdd = cp->log_on_hdd != 0;
        cluster_copy_put(cp);
    }
    struct disk_info *di = calloc(DISKS_MAX, sizeof *di);
    int nd = di ? disks_list(di, DISKS_MAX) : 0;
    const char *roots[DISKS_MAX];
    int nroots = 0;
    for (int i = 0; i < nd && nroots < DISKS_MAX; i++) {
        struct cvolfs_disk cd = {.disk_class = di[i].disk_class, .state = di[i].state, .present = di[i].present};
        memcpy(cd.path, di[i].path, sizeof cd.path);
        cd.path[sizeof cd.path - 1] = '\0';
        if (cvolfs_disk_scannable(&cd, log_on_hdd))
            roots[nroots++] = di[i].path;
    }
    if (nd == 0) {
        roots[0] = M.dir;
        nroots = 1;
    }
    for (int i = 0; i < nroots; i++)
        sweep_orphan_cuts(roots[i]);
    if (nroots > 0)
        cvolset_sweep_disks(roots, nroots);
    free(di);
}

static int rec_has_isr(const struct cluster_vol_rec *r, uint32_t id)
{
    for (uint32_t k = 0; k < r->nisr; k++)
        if (r->isr[k] == id)
            return 1;
    return 0;
}

static int refused_eligible_locked(const struct mvol *m, const struct cluster_vol_rec *r)
{
    return m && r && !M.writes && m->state == MV_REFUSED && m->fault_reason == CL_FAULT_CORRUPT_OPEN &&
           m->refused_since_ns != 0 && !m->refused_disk_down && !r->restore_active && r->leader &&
           r->leader != M.self && !rec_has_isr(r, M.self);
}

/* Notes the newest record this server saw of a volume (M.mu held). The manager's pass works on a copy that may be older
 * than what feed_main has already handed on. */
static void mv_note_rec(struct mvol *m, const struct cluster_vol_rec *r)
{
    if (r->push < m->push)
        return;
    m->push = r->push;
    m->epoch = r->epoch;
    m->rec_is_leader = r->leader == M.self;
}

/* Hands every new record to the drivers of the volumes that are open (repld_update). On a thread of its own: the manager
 * opens volumes one after the other, and an open can take minutes (a long log, a slow disk). While it did both, the
 * volumes that were open already got no record until the open was done: one that was elected never heard of it, so the
 * group elected it again and again and the volume had no leader; one that led never heard that a dead member had left its
 * ISR, and its writes waited (Specular's D-7). It takes no part in opening and closing: a volume in any other state, or
 * whose replica was reset (another rid), is the manager's. */
static void *feed_main(void *arg)
{
    (void)arg;
    static struct cluster_vol_rec recs[CLUSTER_REPORT_VOLS];
    pthread_mutex_lock(&M.mu);
    for (;;) {
        while (!M.feed && !M.stop)
            pthread_cond_wait(&M.feed_cv, &M.mu);
        if (M.stop)
            break;
        M.feed = 0;
        uint32_t n = M.nrecs;
        memcpy(recs, M.recs, n * sizeof recs[0]);
        for (uint32_t i = 0; i < n && !M.stop; i++) {
            const struct cluster_vol_rec *r = &recs[i];
            struct mvol *m = mv_get(r->number);
            if (!m || m->state != MV_OPEN || (m->rec_rid && r->rid && r->rid != m->rec_rid))
                continue;
            mv_note_rec(m, r);
            pthread_mutex_unlock(&M.mu);
            if (!cvolset_rec_stale(r->number, r->rid))
                repld_update(r);
            pthread_mutex_lock(&M.mu);
        }
    }
    pthread_mutex_unlock(&M.mu);
    return NULL;
}

/* TSDB_CVOL_TEST mgr_hold_file=1: the manager's thread waits here while <dir>/<at> exists, and says of every push that
 * comes meanwhile how many volumes it names; the copy it was made from is published before it (test_cluster
 * removeagain). No lock held. */
static void mgr_test_hold(const char *at)
{
#ifdef TSDB_TEST_HOOKS
    char path[4200];
    snprintf(path, sizeof path, "%s/%s", M.dir, at);
    uint64_t said = UINT64_MAX;
    while (M.mgr_hold_file && access(path, F_OK) == 0) {
        pthread_mutex_lock(&M.mu);
        int stop = M.stop;
        uint64_t push = M.pushes;
        uint32_t n = M.nrecs;
        pthread_mutex_unlock(&M.mu);
        if (stop)
            break;
        if (push != said)
            say("TSDB_CVOL_TEST: the volume manager waits at %s, the latest push names %" PRIu32 " volumes", at, n);
        said = push;
        usleep(10000);
    }
#else
    (void)at;
#endif
}

static void *mgr_main(void *arg)
{
    (void)arg;
    static struct cluster_vol_rec recs[CLUSTER_REPORT_VOLS];
    pthread_mutex_lock(&M.mu);
    uint64_t last_wal_sample_ns = cvol_mono_ns();
    for (;;) {
        while ((!M.dirty || !M.disks_ready) && !M.stop) {
            if (M.disks_ready && M.synced) {
                int want_refused_poll = 0;
                if (!M.writes) {
                    for (uint32_t k = 0; k < M.nvols && !want_refused_poll; k++) {
                        if (M.vols[k].state != MV_REFUSED || M.vols[k].fault_reason != CL_FAULT_CORRUPT_OPEN ||
                            !M.vols[k].refused_since_ns || M.vols[k].refused_disk_down)
                            continue;
                        for (uint32_t j = 0; j < M.nrecs; j++)
                            if (M.recs[j].number == M.vols[k].number && refused_eligible_locked(&M.vols[k], &M.recs[j])) {
                                want_refused_poll = 1;
                                break;
                            }
                    }
                }
                tsdb_cond_timedwait_ms(&M.cv, &M.mu, want_refused_poll ? 500 : 10000);
                if (!M.stop) {
                    uint64_t now_ns = cvol_mono_ns();
                    if (now_ns - last_wal_sample_ns >= 10000000000ull) {
                        last_wal_sample_ns = now_ns;
                        pthread_mutex_unlock(&M.mu);
                        sample_wal_rates();
                        pthread_mutex_lock(&M.mu);
                    }
                    if (!M.dirty && want_refused_poll)
                        M.dirty = 1;
                }
            } else {
                pthread_cond_wait(&M.cv, &M.mu);
            }
        }
        if (M.stop)
            break;
        if (M.mgr_hold_file) {
            pthread_mutex_unlock(&M.mu);
            mgr_test_hold("push_hold");
            pthread_mutex_lock(&M.mu);
        }
        M.dirty = 0;
        uint32_t n = M.nrecs;
        int first = !M.synced;
        memcpy(recs, M.recs, n * sizeof recs[0]);
        if (first) {
            M.ninit = n;
            for (uint32_t i = 0; i < n; i++)
                M.init_vols[i] = recs[i].number;
        }
        pthread_mutex_unlock(&M.mu);
        if (first && !M.writes) {
            if (M.sweep_hold_file) {
                char at[4200], hold[4200];
                snprintf(at, sizeof at, "%s/sweep_at", M.dir);
                snprintf(hold, sizeof hold, "%s/sweep_hold", M.dir);
                int fd = open(at, O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0644);
                if (fd >= 0)
                    close(fd);
                while (!M.stop && access(hold, F_OK) == 0)
                    usleep(10000);
            }
            sweep_all_disks(); /* D12/D14: v<N> of a removal committed while down is set aside per disk */
        }
        for (uint32_t i = 0; i < n && !M.stop; i++) {
            const struct cluster_vol_rec *r = &recs[i];
            if (cvolset_rec_stale(r->number, r->rid)) {
                pthread_mutex_lock(&M.mu);
                int has_m = mv_get(r->number) != NULL;
                pthread_mutex_unlock(&M.mu);
                if (!has_m && !M.writes)
                    cvolset_remove_unheld(r->number);
                continue; /* committed copy already removed or reset this replica (e.g. swept during startup) */
            }
            pthread_mutex_lock(&M.op);
            pthread_mutex_lock(&M.mu);
            struct mvol *m = mv_get(r->number);
            int st = m ? m->state : MV_NONE;
            if (st == MV_INSTALL) { /* cvol_install's until it hands the volume back */
                pthread_mutex_unlock(&M.mu);
                pthread_mutex_unlock(&M.op);
                continue;
            }
            if (m)
                mv_note_rec(m, r);
            uint64_t mrid = m ? m->rec_rid : 0;
            if (m)
                m->unnamed = 0;
            pthread_mutex_unlock(&M.mu);
            if (st == MV_NONE)
                cvolset_record(CVS_NAMED, r->number, r);
            else if (mrid && r->rid && r->rid != mrid && cvolset_record(CVS_RESET, r->number, r) == CVS_AGAIN)
                st = forget(r->number, st);
            if (st == MV_NONE && r->restore_active && r->leader == M.self) {
                char droot[PATH_MAX];
                uint8_t dsid[16];
                if (check_restore_installed(r, droot, dsid))
                    prepare(r);
                else
                    hold_restoring(r, droot, dsid);
            } else if (st == MV_RESTORING) {
                if (!r->restore_active)
                    prepare(r);
            } else if (st == MV_NONE || st == MV_REPREP)
                prepare(r);
            else if (st == MV_REFUSED && !M.writes) {
                /* R4 follow-up: a volume refused due to corrupt engine files (CL_FAULT_CORRUPT_OPEN, REPL intact on
                 * disk, disk UP, already out of the ISR) asks the volume leader for a snapshot after a 2 s reporting
                 * delay so LOCAL_FAULT is observed first and no driver is needed for cvol_install's no-engine path. */
                int ask_snap = 0;
                char droot[PATH_MAX];
                droot[0] = '\0';
                pthread_mutex_lock(&M.mu);
                struct mvol *rm = mv_get(r->number);
                if (refused_eligible_locked(rm, r) && cvol_mono_ns() - rm->refused_since_ns >= 2000000000ull) {
                    ask_snap = 1;
                    snprintf(droot, sizeof droot, "%s", rm->disk_root[0] ? rm->disk_root : M.dir);
                }
                pthread_mutex_unlock(&M.mu);
                if (ask_snap)
                    repld_snap_request_refused(r, droot);
            } else if (st == MV_OPEN && !M.writes) { /* its records: feed_main */
                if (M.feedbymgr)
                    repld_update(r);
#ifdef TSDB_EC
                /* R10 (r10-driver): when a replicas volume converts to EC, attach the EC tier cleanly.
                 * Followers (and a 1-replica leader) reopen right away so chunkpeer_cluster_prepare writes
                 * requires=tier,ec and repld_open attaches the tier; multi-replica leaders attach during the
                 * planned transfer driven by credund.c (promote_fn / demote_fn), avoiding indeterminate writes.
                 * Gated on TSDB_EC and bounded by ec_reopen_tries with exponential backoff so a failed attach
                 * cannot spin open_gen forever. */
                if (r->redundancy == META_RED_EC && r->nstripe > 0 && r->nstripe <= CHUNK_POS_MAX &&
                    (r->leader != M.self || r->nrep <= 1)) {
                    struct timespec ts_now;
                    clock_gettime(CLOCK_MONOTONIC, &ts_now);
                    uint64_t now_ns = (uint64_t)ts_now.tv_sec * 1000000000ull + (uint64_t)ts_now.tv_nsec;
                    int try_reopen = 0;
                    pthread_mutex_lock(&M.mu);
                    struct mvol *cm = mv_get(r->number);
                    if (cm && cm->ec_reopen_tries < 5) {
                        uint64_t wait_ns = cm->ec_reopen_tries ? (1000000000ull << (cm->ec_reopen_tries - 1)) : 0;
                        if (!cm->ec_reopen_ns || now_ns - cm->ec_reopen_ns >= wait_ns)
                            try_reopen = 1;
                    }
                    pthread_mutex_unlock(&M.mu);
                    struct eng *db = try_reopen ? tsdb_cvol_ref(M.t, r->number) : NULL;
                    int has_ec = db && db->ec_cluster;
                    int need_ec = db && !db->ec_cluster;
                    tsdb_cvol_unref(&db);
                    if (has_ec) {
                        pthread_mutex_lock(&M.mu);
                        struct mvol *rm = mv_get(r->number);
                        if (rm)
                            rm->ec_reopen_tries = 0;
                        pthread_mutex_unlock(&M.mu);
                    } else if (need_ec) {
                        say("volume %" PRIu32 " (%s): reopening to attach EC tier (redundancy ec=%u+%u)", r->number,
                            r->name, r->ec_k, r->ec_m);
                        pthread_mutex_lock(&M.mu);
                        struct mvol *rm = mv_get(r->number);
                        if (rm) {
                            rm->state = MV_INSTALL;
                            rm->ec_reopen_ns = now_ns;
                            rm->ec_reopen_tries++;
                        }
                        pthread_mutex_unlock(&M.mu);
                        repld_close(r->number);
                        pthread_mutex_lock(&M.mu);
                        rm = mv_get(r->number);
                        if (rm) {
                            rm->state = MV_REPREP;
                            rm->fault_reason = CL_FAULT_NONE;
                        }
                        M.dirty = 1;
                        pthread_cond_signal(&M.cv);
                        pthread_mutex_unlock(&M.mu);
                        cluster_beat_soon();
                    }
                }
#endif
            }
            pthread_mutex_lock(&M.mu);
            m = mv_get(r->number);
            int ready = 0, older = 0;
            uint64_t gen = 0;
            if (m && m->state == MV_WAIT) {
                gen = m->gen;
                if (M.mutant == 1 || (r->open_gen == m->gen && (r->open_nonce == m->nonce || M.mutant == 3)) ||
                    (r->open_gen > m->gen && M.mutant == 3) || (M.servebeforeopen && m->installed))
                    ready = 1;
                else if (r->open_gen >= m->gen)
                    older = 1, m->state = MV_REFUSED,
                    m->fault_reason = CL_FAULT_REFUSED; /* the group holds another open at or above this one's */
            }
            pthread_mutex_unlock(&M.mu);
            if (ready)
                open_engine(r, m);
            if (older)
                say("volume %" PRIu32 " (%s): the metadata group recorded open generation %" PRIu64 " of another open"
                    " (this one saved %" PRIu64 "): an older copy of the directory, not opened",
                    r->number, r->name, r->open_gen, gen);
            pthread_mutex_unlock(&M.op);
        }
        /* R4 (cvolset.h): the volumes this manager knows that the push no longer names, looked at in every round for as
         * long as that lasts. One that is kept, because the metadata copy names this server again, can be removed next
         * without a push that names it in between, when both changes came while this thread was busy (Specular's D-45).
         * The round for that comes: whatever the copy shows, a push of that state or a later one follows it
         * (vol_watch_duty) */
        uint32_t gone[CLUSTER_REPORT_VOLS], ngone = 0;
        pthread_mutex_lock(&M.mu);
        for (uint32_t k = 0; k < M.nvols && !M.stop; k++) {
            uint32_t i = 0;
            while (i < n && recs[i].number != M.vols[k].number)
                i++;
            /* a push holds at most CLUSTER_REPORT_VOLS records, the lowest numbers: one cut there names nothing past
             * its last, so a volume up there may still be named (cvolset_unnamed) */
            if (i == n && cvolset_unnamed(recs, n, M.vols[k].number) && !(M.mutant == 7 && M.vols[k].unnamed))
                gone[ngone++] = M.vols[k].number;
        }
        pthread_mutex_unlock(&M.mu);
        if (ngone)
            mgr_test_hold("gone_hold");
        for (uint32_t k = 0; k < ngone; k++) {
            pthread_mutex_lock(&M.op); /* as for a named one: no install or reopen takes the volume in between */
            pthread_mutex_lock(&M.mu);
            struct mvol *gm = mv_get(gone[k]);
            int gst = gm ? gm->state : MV_NONE;
            int held = gst == MV_INSTALL && M.mutant != 6, said = gm && gm->unnamed;
            pthread_mutex_unlock(&M.mu);
            /* Forgotten now, the install would still put its new v<N> in place, and nobody would ever remove it. Looked
             * at again once the install hands the volume back (it sets M.dirty) */
            if (!held && cvolset_record(CVS_UNNAMED, gone[k], NULL) == CVS_AGAIN) {
                forget(gone[k], gst); /* a committed removal (cvolset_mgr.c) */
            } else if (!held && !said) {
                say("volume %" PRIu32 ": the latest push does not name this server, the metadata copy does not show a "
                    "removal: kept", gone[k]);
                pthread_mutex_lock(&M.mu);
                if ((gm = mv_get(gone[k])) != NULL)
                    gm->unnamed = 1;
                pthread_mutex_unlock(&M.mu);
            }
            pthread_mutex_unlock(&M.op);
        }
        pthread_mutex_lock(&M.mu);
        M.synced = 1;
        if (n)
            M.stale_first = 0; /* the manager has acted on a lowered push: later ones are as they are */
        pthread_mutex_unlock(&M.mu);
        check_init_done();
        pthread_mutex_lock(&M.mu);
    }
    pthread_mutex_unlock(&M.mu);
    return NULL;
}

static void on_watch(void *arg, uint32_t self, const struct cluster_vol_rec *v, uint32_t n)
{
    (void)arg;
    pthread_mutex_lock(&M.mu);
    M.self = self;
    if (n > CLUSTER_REPORT_VOLS)
        n = CLUSTER_REPORT_VOLS;
    if (M.storage_only) {
        /* Runtime guard: a --role storage node has no client gateway or FWD links and must never open or lead a log
         * replica even if its persisted copy at startup was stale and missed a recent REPLICA_ADD. */
        for (uint32_t i = 0; i < n; i++) {
            int warned = 0;
            for (uint32_t k = 0; k < M.nstorage_warned; k++)
                if (M.storage_warned[k] == v[i].number)
                    warned = 1;
            if (!warned) {
                if (M.nstorage_warned < CLUSTER_REPORT_VOLS)
                    M.storage_warned[M.nstorage_warned++] = v[i].number;
                say("--role storage node cannot serve log replica for volume %" PRIu32
                    " '%s'; restart as --role both and run 'tsdb cluster volume move --log'",
                    v[i].number, v[i].name);
            }
        }
        M.nrecs = 0;
        M.dirty = 1;
        pthread_cond_signal(&M.cv);
        pthread_mutex_unlock(&M.mu);
        return;
    }
    memcpy(M.recs, v, n * sizeof *v);
    M.nrecs = n;
    M.pushes++;
    for (uint32_t i = 0; i < n; i++)
        M.recs[i].push = M.pushes;
    for (uint32_t i = 0; M.stale_first && i < n; i++)
        if (M.recs[i].open_gen)
            M.recs[i].open_gen--;
    M.dirty = 1;
    pthread_cond_signal(&M.cv);
    if (!M.feedbymgr && !M.writes) {
        M.feed = 1;
        pthread_cond_signal(&M.feed_cv);
    }
    pthread_mutex_unlock(&M.mu);
}

#define UNREACH_MS 1000 /* a peer unheard this long on every data link is reported unreachable (repld heartbeats: 5 ms) */
#define MV_WAIT_PROMOTING_NS (30ull * 1000000000ull) /* 10x DEPOSED_HOLD_NS: bounds CL_ROLE_PROMOTING during MV_WAIT */
static void on_report(void *arg, struct cluster_report *out)
{
    (void)arg;
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < M.nvols && out->nvols < CLUSTER_REPORT_VOLS; i++) {
        const struct mvol *m = &M.vols[i];
        /* a refused volume (no valid REPL, an older copy, a failed open) is LOCAL_FAULT, D13: when this server leads
         * it, nothing else would tell the group (the server is up, and no driver runs to resign) */
        if (m->state == MV_NONE || m->state == MV_RESTORING || (m->state == MV_REFUSED && M.mutant == 4))
            continue;
        struct cluster_vol_report *v = &out->vols[out->nvols++];
        v->volume = m->number;
        int writer = m->writer || (m->state == MV_OPEN && tsdb_cvol_role(M.t, m->number) == CVOL_WRITER);
        int wait_promoting = !M.writes && m->state == MV_WAIT && m->rec_is_leader && m->wait_since_ns &&
                             cvol_mono_ns() - m->wait_since_ns < MV_WAIT_PROMOTING_NS;
        int recovering = (m->state == MV_INSTALL || m->state == MV_REPREP || (m->state == MV_WAIT && m->installed)) &&
                         !M.installhbok;
        v->role = (m->state == MV_OPEN && writer) ? CL_ROLE_OWNER
                  : wait_promoting                ? CL_ROLE_PROMOTING
                                                  : CL_ROLE_NONE;
        v->health = m->state == MV_REFUSED ? CL_HEALTH_LOCAL_FAULT
                    : recovering           ? CL_HEALTH_RECOVERING
                                           : CL_HEALTH_OK;
        v->fault_reason = m->state == MV_REFUSED ? m->fault_reason : CL_FAULT_NONE;
        v->epoch = m->epoch;
        v->rid = m->rid;
        v->open_gen = m->gen;
        v->open_nonce = m->nonce;
        memcpy(v->store_id, m->store_id, 16);
    }
    pthread_mutex_unlock(&M.mu);
    for (uint32_t i = 0; i < out->nvols; i++) { /* after M.mu: the driver's locks are never taken under it */
        if (out->vols[i].health == CL_HEALTH_RECOVERING)
            continue; /* R4 follow-up: report RECOVERING throughout install/re-prepare, not stale fault or OK */
        if (repld_failed(out->vols[i].volume)) {
            out->vols[i].health = CL_HEALTH_LOCAL_FAULT; /* D13: reported in the next heartbeat (r3e-failover acts) */
            out->vols[i].fault_reason = CL_FAULT_FAILSTOP;
        }
        /* D8: a DIVERGED volume (its file, read by the open) is LOCAL_FAULT from the first heartbeat after the open,
         * not only once the driver's tick has stopped it: in between, a restarted replica would report OK */
        if (!M.divergeisr && M.t && tsdb_volume_diverged(M.t, out->vols[i].volume) == 1) {
            out->vols[i].health = CL_HEALTH_LOCAL_FAULT;
            if (out->vols[i].fault_reason == CL_FAULT_NONE)
                out->vols[i].fault_reason = CL_FAULT_FAILSTOP;
        }
        /* R12 (D7): young-part or .ec damage found by scrubd: report CL_HEALTH_DAMAGED (does not fail-stop). */
        if (out->vols[i].health == CL_HEALTH_OK && scrubd_vol_damaged(out->vols[i].volume))
            out->vols[i].health = CL_HEALTH_DAMAGED;
        uint64_t pe = 0; /* the driver's writer only while its core leads: a deposed one is no OWNER (promo_holds_lease) */
        int l = repld_led_report(out->vols[i].volume, &pe, out->beat_ns, out->vols[i].health == CL_HEALTH_LOCAL_FAULT);
        if (l >= 0)
            out->vols[i].role = l == 1 ? CL_ROLE_OWNER : l == 2 ? CL_ROLE_PROMOTING : CL_ROLE_NONE;
        if (l == 2)
            out->vols[i].epoch = pe; /* the epoch it promotes to (leader_deposed in cluster.c) */
        /* a damaged copy that is open has a log like any other, and only the start of its log says that it is open
         * (report_open in cluster.c); who needs a healthy copy looks at its health */
        uint64_t ls = 0, le = 0;
        if ((out->vols[i].health == CL_HEALTH_OK || out->vols[i].health == CL_HEALTH_DAMAGED) &&
            repld_log_bounds(out->vols[i].volume, &ls, &le) == 0) {
            out->vols[i].log_start = ls;
            out->vols[i].log_end = le;
        }
    }
    out->nunreach = repld_unreachable(out->unreach, CLUSTER_REPORT_UNREACH, M.unreach_ms);
    out->nisr = repld_isr_requests(out->isr, CLUSTER_REPORT_ISR);
    if (shvol_active())
        shvol_fill_report(out);
}

/* What this server is to volume v: *known 0 when the manager has no such volume, else *open whether it is open. Returns 1
 * when it is open and led here: *epoch as cvol_lead says, *leased whether a read lease counts for it (cvol_why). */
static int vol_lead(uint32_t v, int *known, int *open, uint64_t *epoch, int *leased)
{
    pthread_mutex_lock(&M.mu);
    const struct mvol *m = mv_get(v);
    int writer = m && m->writer;
    *known = m != NULL;
    *open = m && m->state == MV_OPEN;
    pthread_mutex_unlock(&M.mu);
    *epoch = 0;
    *leased = 0;
    if (!*open)
        return 0;
    if (writer) { /* no replication driver: one copy, which nobody can be promoted over */
        *leased = cluster_lease_valid();
        return 1;
    }
    uint64_t beat;
    if (repld_led(v, epoch, &beat) != 1) { /* 1: promoted by the replication driver, and not deposed since */
        *epoch = 0;
        return 0;
    }
    *leased = cluster_lease_covers(beat);
    return 1;
}

static int why_not(uint32_t v, int write)
{
    if (!M.active)
        return -1;
    int known, open, leased;
    uint64_t e;
    int led = vol_lead(v, &known, &open, &e, &leased);
    if (!known)
        return -1;
    if (!open)
        return TSDB_WHY_RECOVERING;
    if (!led)
        return TSDB_WHY_FENCED;
    return leased || (write && cluster_lease_valid()) ? -1 : TSDB_WHY_UNREACHABLE; /* §7.1 */
}

int cvol_why(uint32_t v)
{
    if (shvol_active())
        return shvol_why(v);
    return why_not(v, 0);
}

int cvol_why_write(uint32_t v)
{
    if (shvol_active())
        return shvol_why_write(v);
    return why_not(v, 1);
}

int cvol_replica_reads(void) { return M.replica_reads; }

int cvol_lead(uint32_t v, uint64_t *epoch)
{
    if (shvol_active())
        return shvol_lead(v, epoch);
    int known, open, leased;
    uint64_t e = 0;
    int led = M.active && vol_lead(v, &known, &open, &e, &leased);
    if (epoch)
        *epoch = e;
    return led;
}

int cvol_led(uint32_t v) { return cvol_lead(v, NULL); }

int cvol_lead_leased(uint32_t v, uint64_t *epoch)
{
    if (shvol_active())
        return shvol_lead(v, epoch);
    int known, open, leased = 0;
    uint64_t e = 0;
    int led = M.active && vol_lead(v, &known, &open, &e, &leased);
    if (epoch)
        *epoch = e;
    return led && leased;
}

int cvol_led_leased(uint32_t v) { return cvol_lead_leased(v, NULL); }

int cvol_no_owner(uint32_t v)
{
    if (!M.active)
        return 0;
    int no = 0;
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < M.nrecs; i++)
        if (M.recs[i].number == v) {
            no = M.recs[i].no_owner && M.recs[i].leader != M.self;
            break;
        }
    pthread_mutex_unlock(&M.mu);
    return no;
}

int cvol_active(void) { return M.active; }

int cvol_synced(void)
{
    if (shvol_active())
        return 1;
    pthread_mutex_lock(&M.mu);
    int s = M.synced;
    pthread_mutex_unlock(&M.mu);
    return s;
}

int cvol_vol_disk(uint32_t v, char *root_out, size_t cap, uint8_t store_id_out[16])
{
    int rc = -1;
    pthread_mutex_lock(&M.mu);
    const struct mvol *m = mv_get(v);
    if (m && m->disk_root[0]) {
        if (root_out && cap > 0)
            snprintf(root_out, cap, "%s", m->disk_root);
        if (store_id_out)
            memcpy(store_id_out, m->store_id, 16);
        rc = 0;
    }
    pthread_mutex_unlock(&M.mu);
    return rc;
}

uint32_t cvol_vols_on_disk(const uint8_t store_id[16], uint32_t *vols_out, uint32_t cap)
{
    if (!store_id || !store_id_nonzero(store_id))
        return 0;
    uint32_t n = 0;
    pthread_mutex_lock(&M.mu);
    for (uint32_t i = 0; i < M.nvols && n < cap; i++) {
        const struct mvol *m = &M.vols[i];
        if (m->state == MV_NONE)
            continue;
        if (memcmp(m->store_id, store_id, 16) == 0) {
            if (vols_out)
                vols_out[n] = m->number;
            n++;
        }
    }
    pthread_mutex_unlock(&M.mu);
    return n;
}

void cvol_disks_ready(void)
{
    pthread_mutex_lock(&M.mu);
    M.disks_ready = 1;
    pthread_cond_signal(&M.cv);
    pthread_mutex_unlock(&M.mu);
}

/* Forward declarations for cvol_start(). */
static void cvol_salvage_run(void *arg, const struct cluster_salvage_req *req, cluster_salvage_done_fn done,
                             void *cb_arg);
static void cvol_volcmd(void *arg, const struct cluster_volcmd *c, uint32_t from);

void cvol_set_storage_only(int on)
{
    pthread_mutex_lock(&M.mu);
    M.storage_only = on != 0;
    M.nstorage_warned = 0;
    pthread_mutex_unlock(&M.mu);
}

int cvol_start(tsdb *t, const char *dir)
{
    M.t = t;
    snprintf(M.dir, sizeof M.dir, "%s", dir);
    tsdb_cond_init_mono(&M.cv);
    tsdb_cond_init_mono(&M.feed_cv);
    M.disks_ready = 0;
    repld_init(t, dir);
    while (M.incarnation == 0 && tsdb_random(&M.incarnation, sizeof M.incarnation) == 0)
        ;
    M.unreach_ms = UNREACH_MS;
    M.ninit = 0;
    M.init_done = 0;
    M.slow_open_ms = 0;
    M.slow_open_from = 0;
#ifdef TSDB_TEST_HOOKS
    const char *w = getenv("TSDB_CLUSTER_WRITES");
    M.writes = w && !strcmp(w, "1");
    const char *rr = getenv("TSDB_REPLICA_READS");
    M.replica_reads = rr && !strcmp(rr, "1");
    const char *rmu = getenv("TSDB_REPLD_MUTANT");
    M.divergeisr = rmu && !strcmp(rmu, "divergeisr");
    M.servebeforeopen = rmu && !strcmp(rmu, "snapservebeforeopen");
    M.noenginepath = rmu && !strcmp(rmu, "noenginepath");
    M.installhbok = rmu && !strcmp(rmu, "installhbok");
    const char *mu = getenv("TSDB_CVOL_MUTANT");

    M.mutant = mu && !strcmp(mu, "noopengen")       ? 1
               : mu && !strcmp(mu, "anynonce")      ? 3
               : mu && !strcmp(mu, "refusedsilent") ? 4
               : mu && !strcmp(mu, "salvagestop")   ? 5
               : mu && !strcmp(mu, "removeinst")    ? 6
               : mu && !strcmp(mu, "unnamedonce")   ? 7
                                                    : 0;
    M.feedbymgr = mu && !strcmp(mu, "feedbymgr");
    cvolfs_test_mutant = !mu                         ? CVOLFS_MUT_NONE
                         : !strcmp(mu, "samerid")     ? CVOLFS_MUT_SAMERID
                         : !strcmp(mu, "replnonce")   ? CVOLFS_MUT_REPLNONCE
                         : !strcmp(mu, "nononce")     ? CVOLFS_MUT_NONONCE
                         : !strcmp(mu, "trustunsure") ? CVOLFS_MUT_TRUSTUNSURE
                         : !strcmp(mu, "tornstale")   ? CVOLFS_MUT_TORNSTALE
                         : !strcmp(mu, "nodirsync")   ? CVOLFS_MUT_NODIRSYNC
                         : !strcmp(mu, "staleopen")   ? CVOLFS_MUT_STALEOPEN
                         : !strcmp(mu, "removenodirsync") ? CVOLFS_MUT_REMOVENODIRSYNC
                         : !strcmp(mu, "removedopen") ? CVOLFS_MUT_REMOVEDOPEN
                         : !strcmp(mu, "makemissing") ? CVOLFS_MUT_MAKEMISSING
                         : !strcmp(mu, "lostasstale") ? CVOLFS_MUT_LOSTASSTALE
                         : !strcmp(mu, "cvolfirstdisk") ? CVOLFS_MUT_FIRSTDISK
                         : !strcmp(mu, "cvoldupok")   ? CVOLFS_MUT_DUPOK
                                                      : CVOLFS_MUT_NONE;
    const char *ct = getenv("TSDB_CLUSTER_TEST");
    M.stale_first = ct && strstr(ct, "stale_first_watch=1");
    if (ct) {
        const char *so = strstr(ct, "slow_open_ms=");
        if (so && sscanf(so, "slow_open_ms=%u", &M.slow_open_ms) == 1 && M.slow_open_ms)
            say("TSDB_CLUSTER_TEST: delaying each volume's first open by %u ms (tests only)", M.slow_open_ms);
        const char *sf = strstr(ct, "slow_open_from=");
        if (sf && sscanf(sf, "slow_open_from=%u", &M.slow_open_from) != 1)
            M.slow_open_from = 0;
    }
    const char *cv = getenv("TSDB_CVOL_TEST");
    if (cv) {
        const char *ur = strstr(cv, "unreach_ms=");
        if (ur && sscanf(ur, "unreach_ms=%u", &M.unreach_ms) == 1)
            say("TSDB_CVOL_TEST: a peer is reported unreachable after %u ms (tests only)", M.unreach_ms);
        if (strstr(cv, "backup_hold_file=1")) {
            M.backup_hold_file = 1;
            say("TSDB_CVOL_TEST: holding volume backup mid-copy while <dir>/backup_hold exists (tests only)");
        }
        if (strstr(cv, "sweep_hold_file=1")) {
            M.sweep_hold_file = 1;
            say("TSDB_CVOL_TEST: holding startup sweep while <dir>/sweep_hold exists (tests only)");
        }
        if (strstr(cv, "mgr_hold_file=1")) {
            M.mgr_hold_file = 1;
            say("TSDB_CVOL_TEST: the volume manager waits while <dir>/push_hold or gone_hold exists (tests only)");
        }
        if (strstr(cv, "backup_slow_file=1")) {
            char sp[4200];
            snprintf(sp, sizeof sp, "%s/backup_slow", dir);
            bkcopy_test_slow_file(sp);
            say("TSDB_CVOL_TEST: every step of a volume backup copy takes 2 s while <dir>/backup_slow exists (tests only)");
        }
    }
    if (M.writes)
        say("TSDB_CLUSTER_WRITES=1: a volume's leader takes writes before replication is wired (tests only)");
    if (M.replica_reads)
        say("TSDB_REPLICA_READS=1: a replica holding a read lease answers reads, which may be stale (tests only)");
    if (M.mutant || cvolfs_test_mutant || M.feedbymgr)
        say("MUTANT %s (tests only)", mu);
#endif
    struct bkcopy_cfg bcfg = {.backup_mb_s = BKCOPY_DEFAULT_MB_S, .backup_max = BKCOPY_DEFAULT_MAX};
    if (bkcopy_create(&bcfg, &M.bkcopy) != 0) {
        say("cannot start the backup copy worker");
        return -1;
    }
    /* R9 (D5): opening=1 from cluster thread start until every startup volume finishes its first open */
    cluster_set_opening(1);
    if (pthread_create(&M.th, NULL, mgr_main, NULL) != 0) {
        bkcopy_destroy(M.bkcopy);
        M.bkcopy = NULL;
        cluster_set_opening(0);
        say("cannot start the volume manager thread");
        return -1;
    }
    if (pthread_create(&M.feed_th, NULL, feed_main, NULL) != 0) {
        pthread_mutex_lock(&M.mu);
        M.stop = 1;
        pthread_cond_signal(&M.cv);
        pthread_mutex_unlock(&M.mu);
        pthread_join(M.th, NULL);
        bkcopy_destroy(M.bkcopy);
        M.bkcopy = NULL;
        cluster_set_opening(0);
        say("cannot start the thread that hands volume records on");
        return -1;
    }
    M.started = 1;
    M.active = 1;
    cluster_set_volume_watch(on_watch, NULL);
    cluster_set_fence_handler(repld_fence, NULL);
    cluster_set_drv_counts(repld_transfer_counts);
    cluster_set_volcmd_handler(cvol_volcmd, NULL);
    cluster_set_salvage_handler(cvol_salvage_run, NULL);
    cluster_set_reporter(on_report, NULL);
    return 0;
}

int cvol_install(uint32_t v,
                 int (*fn)(void *ctx, const struct snap_ident *id, int had_engine, const struct repld_end *end),
                 void *ctx)
{
    struct repld_end end = {.pos = REPLD_END_UNKNOWN};
    struct snap_ident id = {0};
    pthread_mutex_lock(&M.op);
    pthread_mutex_lock(&M.mu);
    struct mvol *m = M.inst_closed || M.stop || M.writes ? NULL : mv_get(v);
    const struct cluster_vol_rec *r = NULL;
    for (uint32_t i = 0; m && i < M.nrecs && !r; i++)
        if (M.recs[i].number == v)
            r = &M.recs[i];
    int st = m ? m->state : MV_NONE;
    if (!r || (st != MV_OPEN && st != MV_WAIT && st != MV_REFUSED && st != MV_RESTORING)) {
        pthread_mutex_unlock(&M.mu);
        pthread_mutex_unlock(&M.op);
        return CVOL_NOT_TAKEN;
    }
    int was_restoring = (st == MV_RESTORING);
    if ((M.noenginepath && st != MV_OPEN && !was_restoring) || (st == MV_REFUSED && rec_has_isr(r, M.self))) {
        pthread_mutex_unlock(&M.mu);
        pthread_mutex_unlock(&M.op);
        return CVOL_NOT_TAKEN;
    }
    memcpy(id.volume_uuid, r->uuid, 16);
    memcpy(id.cluster_uuid, r->cluster, 16);
    id.node = M.self;
    id.incarnation = M.incarnation;
    id.rid = r->rid ? r->rid : m->rid;
    m->state = MV_INSTALL; /* from here on requests get RECOVERING (cvol_why) and the manager skips the volume */
    pthread_mutex_unlock(&M.mu);
    cluster_beat_soon();
    if (st == MV_OPEN)
        repld_close_end(v, &end); /* the driver stopped (no REPL save, no append after this) and the engine closed:
                                   * no read of the old copy */
    pthread_mutex_unlock(&M.op);
    int rc = fn(ctx, &id, st == MV_OPEN, &end); /* fn leaves nothing of the copy for after the hand-back below */
    if (rc == 0)
        scrubd_vol_reset(v);
    pthread_mutex_lock(&M.op);
    pthread_mutex_lock(&M.mu);
    if ((m = mv_get(v)) != NULL) {
        if (was_restoring && rc != 0) {
            m->state = MV_RESTORING;
            m->installed = 0;
        } else {
            m->state = MV_REPREP; /* steps 1-3 again on the next push, as for a new record */
            m->installed = rc == 0;
        }
    }
    M.dirty = 1;
    pthread_cond_signal(&M.cv);
    pthread_mutex_unlock(&M.mu);
    pthread_mutex_unlock(&M.op);
    cluster_beat_soon();
    return rc;
}

int cvol_disk_reopen(uint32_t v)
{
    pthread_mutex_lock(&M.op);
    pthread_mutex_lock(&M.mu);
    if (M.inst_closed || M.stop || M.writes) {
        pthread_mutex_unlock(&M.mu);
        pthread_mutex_unlock(&M.op);
        return -1;
    }
    struct mvol *m = mv_get(v);
    int st = m ? m->state : MV_NONE;
    if (!m || (st != MV_OPEN && st != MV_REFUSED)) {
        pthread_mutex_unlock(&M.mu);
        pthread_mutex_unlock(&M.op);
        return 0;
    }
    m->state = MV_INSTALL; /* requests get UNAVAILABLE RECOVERING; mgr_main skips until hand-back */
    char sweep_root[PATH_MAX];
    snprintf(sweep_root, sizeof sweep_root, "%s", m->disk_root[0] ? m->disk_root : M.dir);
    pthread_mutex_unlock(&M.mu);
    sweep_orphan_cuts(sweep_root); /* a disk that comes back later may hold cuts of a crash while it was away */
    if (st == MV_OPEN)
        repld_close(v); /* stops & joins driver, waits for refs, closes engine retiring=true (no retried fsync) */
    pthread_mutex_lock(&M.mu);
    if ((m = mv_get(v)) != NULL) {
        m->state = MV_REPREP; /* prepare + REPLICA_OPEN + repld_open replay from disk as a replica */
        m->fault_reason = CL_FAULT_NONE;
    }
    M.dirty = 1;
    pthread_cond_signal(&M.cv);
    pthread_mutex_unlock(&M.mu);
    pthread_mutex_unlock(&M.op);
    cluster_beat_soon();
    return 0;
}

int cvol_disk_reopen_refused(const uint8_t store_id[16])
{
    if (!store_id)
        return 0;
    pthread_mutex_lock(&M.op);
    pthread_mutex_lock(&M.mu);
    if (M.inst_closed || M.stop || M.writes) {
        pthread_mutex_unlock(&M.mu);
        pthread_mutex_unlock(&M.op);
        return -1;
    }
    int n = 0;
    for (uint32_t i = 0; i < M.nvols; i++) {
        struct mvol *m = &M.vols[i];
        if (m->state != MV_REFUSED || !m->refused_disk_down)
            continue;
        int zero = 1;
        for (int b = 0; b < 16; b++)
            if (m->store_id[b] != 0) {
                zero = 0;
                break;
            }
        if (zero || memcmp(m->store_id, store_id, 16) == 0) {
            m->state = MV_REPREP;
            m->fault_reason = CL_FAULT_NONE;
            m->refused_disk_down = 0;
            n++;
        }
    }
    if (n > 0) {
        M.dirty = 1;
        pthread_cond_signal(&M.cv);
    }
    pthread_mutex_unlock(&M.mu);
    pthread_mutex_unlock(&M.op);
    if (n > 0)
        cluster_beat_soon();
    return n;
}

int cvol_vol_reopening(uint32_t v)
{
    int r = 0;
    pthread_mutex_lock(&M.mu);
    const struct mvol *m = mv_get(v);
    if (m && (m->state == MV_INSTALL || m->state == MV_REPREP || m->state == MV_WAIT))
        r = 1;
    pthread_mutex_unlock(&M.mu);
    return r;
}

int cvol_vol_installing(uint32_t v)
{
    int r = 0;
    pthread_mutex_lock(&M.mu);
    const struct mvol *m = mv_get(v);
    if (m && !M.installhbok &&
        (m->state == MV_INSTALL || m->state == MV_REPREP || (m->state == MV_WAIT && m->installed)))
        r = 1;
    pthread_mutex_unlock(&M.mu);
    return r;
}

struct cvol_salv_ctx {
    const struct cluster_copy *cp;
    const struct cluster_copy_vol *v;
};

static int cvol_salvage_pos(void *ctx, const ec_record *rec, unsigned pos)
{
    const struct cvol_salv_ctx *sc = ctx;
    const struct cluster_copy_vol *v = sc->v;
    if (pos >= v->nstripe || pos >= META_STRIPE_MAX)
        return EC_SALV_DOWN;
    uint32_t holder = v->stripe[pos];
    if (v->stripe_pos[pos].state == META_STRIPE_FILLING) {
        uint64_t barrier = v->stripe_pos[pos].set_ver ? v->stripe_pos[pos].set_ver : v->stripe_version;
        if (barrier == 0 || rec->stripe_version < barrier) {
            if (v->stripe_pos[pos].prev != 0 && !chunkpeer_is_filled(holder, v->number, pos, barrier, rec->oid))
                holder = v->stripe_pos[pos].prev;
        }
    }
    const struct cluster_copy_member *mb = cluster_copy_member(sc->cp, holder);
    if (!mb || mb->state == META_DESTROYED)
        return EC_SALV_DESTROYED;
    if (mb->state == META_OUT)
        return EC_SALV_OUT;
    if (mb->state == META_DOWN)
        return EC_SALV_DOWN;
    return EC_SALV_UP;
}

static int copy_vol_holds_ec(const struct cluster_copy_vol *v)
{
    return v && (v->redundancy == META_RED_EC ||
                 ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
                  v->conv.orig_redundancy == META_RED_EC) ||
                 v->mixed_redundancy == META_RED_EC);
}

int cvol_vol_has_lost_ec(uint32_t v)
{
    if (!M.t)
        return 0;
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp)
        return 0;
    const struct cluster_copy_vol *cv = cluster_copy_vol(cp, v);
    if (!copy_vol_holds_ec(cv)) {
        cluster_copy_put(cp);
        return 0;
    }
    struct eng *db = tsdb_cvol_ref(M.t, v);
    if (!db) {
        cluster_copy_put(cp);
        return 0;
    }
    uint64_t pgen = ec_eng_parts_gen(db);
    uint64_t fgen = chunkpeer_filled_gen();
    pthread_mutex_lock(&M.mu);
    struct mvol *mv = mv_get(v);
    if (mv && mv->lost_ec_valid && mv->lost_ec_pgen == pgen && mv->lost_ec_applied == cp->applied &&
        mv->lost_ec_sver == cv->stripe_version && mv->lost_ec_fgen == fgen) {
        int cached = mv->lost_ec_val;
        pthread_mutex_unlock(&M.mu);
        tsdb_cvol_unref(&db);
        cluster_copy_put(cp);
        return cached;
    }
    pthread_mutex_unlock(&M.mu);

    struct cvol_salv_ctx sctx = {.cp = cp, .v = cv};
    int lost = ec_eng_has_lost_obj(db, cvol_salvage_pos, &sctx) ? 1 : 0;
    if (ec_eng_parts_gen(db) == pgen && chunkpeer_filled_gen() == fgen) {
        pthread_mutex_lock(&M.mu);
        mv = mv_get(v);
        if (mv) {
            mv->lost_ec_pgen = pgen;
            mv->lost_ec_applied = cp->applied;
            mv->lost_ec_sver = cv->stripe_version;
            mv->lost_ec_fgen = fgen;
            mv->lost_ec_val = (int8_t)lost;
            mv->lost_ec_valid = 1;
        }
        pthread_mutex_unlock(&M.mu);
    }
    tsdb_cvol_unref(&db);
    cluster_copy_put(cp);
    return lost;
}

struct cvol_salv_job {
    struct cluster_salvage_req req;
    cluster_salvage_done_fn done;
    void *cb_arg;
};

static void *cvol_salvage_worker(void *arg)
{
    struct cvol_salv_job *j = arg;
    struct cluster_salvage_req req = j->req;
    uint32_t vol = req.volume, flags = req.flags;
    cluster_salvage_done_fn done = j->done;
    void *cb_arg = j->cb_arg;
    free(j);

    int32_t out_rc = 0;
    char msg[4096];
    msg[0] = '\0';

    uint64_t lead_epoch = 0;
    if (repld_leading(vol, &lead_epoch) != 1) {
        out_rc = META_ERR_STATE;
        snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " leader is not ready yet; retry", vol);
        goto finish;
    }
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp || !cluster_copy_caught_up_at(cp)) {
        out_rc = META_ERR_STATE;
        snprintf(msg, sizeof msg, "volume salvage: metadata copy is not caught up yet; retry");
        if (cp)
            cluster_copy_put(cp);
        goto finish;
    }
    const struct cluster_copy_vol *cv = cluster_copy_vol(cp, vol);
    if (!copy_vol_holds_ec(cv)) {
        out_rc = cv ? META_ERR_INVALID : META_ERR_NOTFOUND;
        snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " holds no erasure-coded objects", vol);
        if (cp)
            cluster_copy_put(cp);
        goto finish;
    }
    if (cluster_versions_mixed()) {
        out_rc = META_ERR_STATE;
        snprintf(msg, sizeof msg,
                 "volume salvage: refused while cluster runs mixed versions (finish upgrade first, E38)");
        cluster_copy_put(cp);
        goto finish;
    }
    bool force = (flags & CLUSTER_SALVAGE_FORCE) != 0;
    if (!force) {
        uint32_t out_node = 0;
        for (uint32_t p = 0; p < cv->nstripe && p < META_STRIPE_MAX && !out_node; p++) {
            const struct cluster_copy_member *mb = cluster_copy_member(cp, cv->stripe[p]);
            if (mb && mb->state == META_OUT)
                out_node = mb->id;
            else if (cv->stripe_pos[p].state == META_STRIPE_FILLING && cv->stripe_pos[p].prev != 0) {
                const struct cluster_copy_member *pm = cluster_copy_member(cp, cv->stripe_pos[p].prev);
                if (pm && pm->state == META_OUT)
                    out_node = pm->id;
            }
        }
        if (out_node) {
            out_rc = META_ERR_STATE;
            snprintf(msg, sizeof msg,
                     "volume salvage: refusing while OUT stripe holder node %" PRIu32
                     " may still return (declare it destroyed or pass --force)",
                     out_node);
            cluster_copy_put(cp);
            goto finish;
        }
    }

    struct eng *db = M.t ? tsdb_cvol_ref(M.t, vol) : NULL;
    if (!db) {
        out_rc = META_ERR_STATE;
        snprintf(msg, sizeof msg, "volume salvage: volume %" PRIu32 " is not open on this leader", vol);
        cluster_copy_put(cp);
        goto finish;
    }

    struct cvol_salv_ctx sctx = {.cp = cp, .v = cv};
    if (flags & CLUSTER_SALVAGE_FROM_BACKUP) {
        csalvage_from_backup(db, cp, cv, lead_epoch, cvol_salvage_pos, &sctx, &req, &out_rc, msg, sizeof msg);
        tsdb_cvol_unref(&db);
        cluster_copy_put(cp);
        if (out_rc == 0)
            say("%s", msg);
        goto finish;
    }

    ec_salvage_report rep;
    char why[256] = {0};
    int rc = ec_salvage_leader(db, cvol_salvage_pos, &sctx, force, &rep, why, sizeof why);
    tsdb_cvol_unref(&db);
    char vname[META_NAME_MAX];
    snprintf(vname, sizeof vname, "%s", cv->name);
    cluster_copy_put(cp);

    if (rc != 0) {
        out_rc = rc == TSDB_ERR_INVALID ? META_ERR_INVALID : META_ERR_STATE;
        if (rc == TSDB_ERR_INDETERMINATE && !why[0])
            snprintf(msg, sizeof msg,
                     "volume salvage: outcome unknown (leader deposed during MK_DROP_OBJ commit; check status and retry)");
        else
            snprintf(msg, sizeof msg, "volume salvage: %s", why[0] ? why : tsdb_strerror(rc));
        ec_salvage_report_free(&rep);
        goto finish;
    }
    if (rep.nobjs == 0) {
        snprintf(msg, sizeof msg, "volume %" PRIu32 " (%s): 0 lost objects dropped", vol, vname);
    } else {
        size_t off = (size_t)snprintf(msg, sizeof msg, "volume %" PRIu32 " (%s): dropped %zu lost object(s) (%" PRIu64
                                      " rows):",
                                      vol, vname, rep.nobjs, rep.rows_lost);
        for (size_t i = 0; i < rep.nobjs && off + 80 < sizeof msg; i++) {
            char hex[33];
            chunk_oid_hex(rep.objs[i].oid, hex);
            int w = snprintf(msg + off, sizeof msg - off, "%s %s (partition %" PRId64 ", %" PRIu64 " rows)",
                             i ? "," : "", hex, rep.objs[i].partition, rep.objs[i].rows);
            if (w > 0 && (size_t)w < sizeof msg - off)
                off += (size_t)w;
            else
                break;
        }
        if (rep.shadowed > 0 && off + 100 < sizeof msg) {
            int w = snprintf(msg + off, sizeof msg - off,
                             "; warning: %zu salvaged part(s) shadowed lower-block parts (overwritten/deleted rows may "
                             "reappear)",
                             rep.shadowed);
            if (w > 0 && (size_t)w < sizeof msg - off)
                off += (size_t)w;
        }
    }
    say("%s", msg);
    ec_salvage_report_free(&rep);

finish:
    done(cb_arg, out_rc, msg);
    pthread_mutex_lock(&M.mu);
    M.salvage_active--; /* cvol_stop polls it */
    pthread_mutex_unlock(&M.mu);
    return NULL;
}

static void cvol_salvage_run(void *arg, const struct cluster_salvage_req *req, cluster_salvage_done_fn done,
                             void *cb_arg)
{
    (void)arg;
    pthread_mutex_lock(&M.mu);
    if (M.stop || !M.started) {
        pthread_mutex_unlock(&M.mu);
        done(cb_arg, CLUSTER_ERR_STATE, "volume salvage: server is stopping");
        return;
    }
    struct cvol_salv_job *j = calloc(1, sizeof *j);
    if (!j) {
        pthread_mutex_unlock(&M.mu);
        done(cb_arg, CLUSTER_ERR_RETRY, "volume salvage: out of memory");
        return;
    }
    j->req = *req;
    j->done = done;
    j->cb_arg = cb_arg;
    M.salvage_active++;
    pthread_mutex_unlock(&M.mu);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    if (pthread_create(&th, &attr, cvol_salvage_worker, j) != 0) {
        pthread_attr_destroy(&attr);
        free(j);
        pthread_mutex_lock(&M.mu);
        M.salvage_active--;
        pthread_mutex_unlock(&M.mu);
        done(cb_arg, CLUSTER_ERR_STATE, "volume salvage: cannot spawn worker thread");
        return;
    }
    pthread_attr_destroy(&attr);
}

/* ---- P3 (E42, §14.3): volume-leader physical backup execution (bk_cut + BACKUP_PIN + bkcopy) ---- */

struct cp_bk_handle {
    struct chunkpeer *cp;
    uint32_t volume;
    uint64_t epoch;
    uint8_t vuuid[16];
    uint8_t oid[16];
    chunk_geom g;
    unsigned npos;
    uint32_t node[CHUNK_POS_MAX];
    uint64_t *sums[CHUNK_POS_MAX];
    int sums_st[CHUNK_POS_MAX];
};

static inline uint16_t cb_r16(const uint8_t *p) { return (uint16_t)p[0] | ((uint16_t)p[1] << 8); }
static inline uint32_t cb_r32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}
static inline uint64_t cb_r64(const uint8_t *p) { return (uint64_t)cb_r32(p) | ((uint64_t)cb_r32(p + 4) << 32); }

static int cp_bk_read(void *ctx, unsigned pos, uint64_t off, void *buf, size_t len)
{
    struct cp_bk_handle *h = ctx;
    if (!h || pos >= h->npos)
        return CHUNK_ST_IOERR;
    if (h->sums_st[pos] != CHUNK_ST_OK)
        return h->sums_st[pos];
    if (len == 0)
        return 0;
    int tmo = h->cp->timeout_ms > 0 ? h->cp->timeout_ms : 30000;
    uint8_t *dst = buf;
    size_t done = 0;
    while (done < len) {
        uint32_t take = (len - done) > CS_READ_MAX ? CS_READ_MAX : (uint32_t)(len - done);
        struct cs_req req;
        memset(&req, 0, sizeof req);
        req.op = CS_OP_READ;
        req.volume = h->volume;
        req.epoch = h->epoch;
        memcpy(req.vuuid, h->vuuid, 16);
        memcpy(req.oid, h->oid, 16);
        req.pos = (uint16_t)pos;
        req.off = off + done;
        req.len = take;
        int32_t rrc = 0;
        uint8_t *body = NULL;
        size_t blen = 0;
        int crc = h->cp->net.call(h->cp->net.arg, h->node[pos], &req, tmo, &rrc, &body, &blen);
        if (crc != 0) {
            free(body);
            return CHUNK_ST_DOWN;
        }
        if (rrc != 0) {
            free(body);
            int st = chunksrv_st(rrc);
            return st > 0 ? st : CHUNK_ST_DOWN;
        }
        if (blen != take) {
            free(body);
            return CHUNK_ST_DAMAGED;
        }
        memcpy(dst + done, body, take);
        free(body);
        done += take;
    }
    return 0;
}

static const uint64_t *cp_bk_sums(void *ctx, unsigned pos, int *status)
{
    struct cp_bk_handle *h = ctx;
    if (!h || pos >= h->npos) {
        if (status)
            *status = CHUNK_ST_IOERR;
        return NULL;
    }
    if (h->sums_st[pos] != CHUNK_ST_OK || !h->sums[pos]) {
        if (status)
            *status = h->sums_st[pos] ? h->sums_st[pos] : CHUNK_ST_DOWN;
        return NULL;
    }
    if (status)
        *status = CHUNK_ST_OK;
    return h->sums[pos];
}

static void cp_bk_close_source(void *ctx, void *handle)
{
    (void)ctx;
    struct cp_bk_handle *h = handle;
    if (!h)
        return;
    for (unsigned p = 0; p < CHUNK_POS_MAX; p++)
        free(h->sums[p]);
    free(h);
}

static int cp_bk_open_source(void *ctx, uint32_t volume, const uint8_t vuuid[16], const struct ec_record *rec,
                             const chunk_geom *g, chunk_source *src_out, void **handle_out)
{
    struct chunkpeer *cp = ctx;
    if (!cp || !cp->view || !cp->net.call || !rec || !g || !src_out || !handle_out)
        return TSDB_ERR_INVALID;
    struct chunkpeer_view view;
    memset(&view, 0, sizeof view);
    int rc = cp->view(cp->view_arg, volume, &view);
    if (rc != 0)
        return rc;
    unsigned npos = (unsigned)g->k + (unsigned)g->m;
    if (npos == 0 || npos > CHUNK_POS_MAX || npos > view.nstripe)
        return TSDB_ERR_CORRUPT;

    struct cp_bk_handle *h = calloc(1, sizeof *h);
    if (!h)
        return TSDB_ERR_NOMEM;
    h->cp = cp;
    h->volume = volume;
    h->epoch = view.epoch;
    memcpy(h->vuuid, vuuid, 16);
    memcpy(h->oid, rec->oid, 16);
    h->g = *g;
    h->npos = npos;

    int tmo = cp->timeout_ms > 0 ? cp->timeout_ms : 30000;
    unsigned ok_pos = 0;

    for (unsigned p = 0; p < npos; p++) {
        if (rec->positions != 0 && (p >= 32u || !(rec->positions & (1u << p)))) {
            h->sums_st[p] = CHUNK_ST_UNWRITTEN;
            continue;
        }
        uint64_t ncells = chunk_pos_cells(g, p);
        if (ncells == 0) {
            h->sums_st[p] = CHUNK_ST_ABSENT;
            continue;
        }
        uint64_t barrier = view.stripe_set_ver[p] ? view.stripe_set_ver[p] : view.stripe_version;
        bool pre_barrier = view.stripe_filling[p] && (barrier == 0 || rec->stripe_version < barrier);
        uint32_t node = view.stripe[p];
        if (pre_barrier) {
            if (view.stripe_prev[p] != 0 && view.stripe_prev_up[p]) {
                node = view.stripe_prev[p];
            } else if (!chunkpeer_is_filled(node, volume, p, barrier, rec->oid)) {
                h->sums_st[p] = CHUNK_ST_DOWN;
                continue;
            }
        }
        h->node[p] = node;
        if (!node) {
            h->sums_st[p] = CHUNK_ST_DOWN;
            continue;
        }
        uint64_t *tab = malloc((size_t)ncells * sizeof *tab);
        if (!tab) {
            cp_bk_close_source(ctx, h);
            return TSDB_ERR_NOMEM;
        }
        uint64_t got = 0;
        int st = CHUNK_ST_OK;
        while (got < ncells) {
            uint32_t want = (ncells - got) > CS_SUMS_MAX ? CS_SUMS_MAX : (uint32_t)(ncells - got);
            struct cs_req req;
            memset(&req, 0, sizeof req);
            req.op = CS_OP_SUMS;
            req.volume = volume;
            req.epoch = h->epoch;
            memcpy(req.vuuid, vuuid, 16);
            memcpy(req.oid, rec->oid, 16);
            req.pos = (uint16_t)p;
            req.off = got;
            req.len = want;
            int32_t rrc = 0;
            uint8_t *body = NULL;
            size_t blen = 0;
            int crc = cp->net.call(cp->net.arg, node, &req, tmo, &rrc, &body, &blen);
            if (crc != 0) {
                free(body);
                st = CHUNK_ST_DOWN;
                break;
            }
            if (rrc != 0) {
                free(body);
                int cst = chunksrv_st(rrc);
                st = cst > 0 ? cst : CHUNK_ST_DOWN;
                break;
            }
            if (blen < 36) {
                free(body);
                st = CHUNK_ST_DAMAGED;
                break;
            }
            uint16_t rk = cb_r16(body + 8);
            uint16_t rm = cb_r16(body + 10);
            uint32_t rcell = cb_r32(body + 12);
            uint64_t rlen = cb_r64(body + 16);
            uint64_t rnc = cb_r64(body + 24);
            uint32_t rn = cb_r32(body + 32);
            if (rk != g->k || rm != g->m || rcell != g->cell || rlen != g->len || rnc != ncells || rn == 0 ||
                rn > want || blen != 36 + (size_t)rn * 8) {
                free(body);
                st = CHUNK_ST_DAMAGED;
                break;
            }
            for (uint32_t i = 0; i < rn; i++)
                tab[got + i] = cb_r64(body + 36 + (size_t)i * 8);
            free(body);
            got += rn;
        }
        if (st == CHUNK_ST_OK) {
            h->sums[p] = tab;
            h->sums_st[p] = CHUNK_ST_OK;
            ok_pos++;
        } else {
            free(tab);
            h->sums_st[p] = st;
        }
    }

    uint64_t total_cells = chunk_ncells(g);
    unsigned need_k = total_cells < (uint64_t)g->k ? (unsigned)total_cells : (unsigned)g->k;
    if (ok_pos < need_k) {
        cp_bk_close_source(ctx, h);
        return TSDB_ERR_UNAVAILABLE;
    }

    memset(src_out, 0, sizeof *src_out);
    src_out->ctx = h;
    bks_hex_encode(rec->oid, 16, src_out->name);
    src_out->read = cp_bk_read;
    src_out->sums = cp_bk_sums;
    src_out->positions = rec->positions;
    *handle_out = h;
    return 0;
}

#define CVOL_BK_RECENT 16
#define CVOL_BK_PREPIN_MAX 64

/* Pure leaf lock protecting local pre-pins held from before bk_cut() until META_OP_BACKUP_PIN commits, closing the
 * window where EC GC could delete chunks referenced by an .ec file captured in the cut. */
static struct {
    pthread_mutex_t mu;
    uint32_t vols[CVOL_BK_PREPIN_MAX];
    uint32_t refs[CVOL_BK_PREPIN_MAX];
    uint32_t n;
} BK_PREPIN = {.mu = PTHREAD_MUTEX_INITIALIZER};

static void cvol_prepin_acquire(uint32_t vol)
{
    pthread_mutex_lock(&BK_PREPIN.mu);
    for (uint32_t i = 0; i < BK_PREPIN.n; i++) {
        if (BK_PREPIN.vols[i] == vol) {
            BK_PREPIN.refs[i]++;
            pthread_mutex_unlock(&BK_PREPIN.mu);
            return;
        }
    }
    if (BK_PREPIN.n < CVOL_BK_PREPIN_MAX) {
        BK_PREPIN.vols[BK_PREPIN.n] = vol;
        BK_PREPIN.refs[BK_PREPIN.n] = 1;
        BK_PREPIN.n++;
    }
    pthread_mutex_unlock(&BK_PREPIN.mu);
}

static void cvol_prepin_release(uint32_t vol)
{
    pthread_mutex_lock(&BK_PREPIN.mu);
    for (uint32_t i = 0; i < BK_PREPIN.n; i++) {
        if (BK_PREPIN.vols[i] == vol) {
            if (--BK_PREPIN.refs[i] == 0) {
                BK_PREPIN.n--;
                BK_PREPIN.vols[i] = BK_PREPIN.vols[BK_PREPIN.n];
                BK_PREPIN.refs[i] = BK_PREPIN.refs[BK_PREPIN.n];
            }
            break;
        }
    }
    pthread_mutex_unlock(&BK_PREPIN.mu);
}

bool cvol_backup_local_pinned(uint32_t vol)
{
    bool found = false;
    pthread_mutex_lock(&BK_PREPIN.mu);
    for (uint32_t i = 0; i < BK_PREPIN.n; i++) {
        if (BK_PREPIN.vols[i] == vol && BK_PREPIN.refs[i] > 0) {
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&BK_PREPIN.mu);
    return found;
}

static bool cvol_bk_pin_valid(uint32_t vol, uint64_t backup_id, uint64_t pin_pos)
{
    const struct cluster_copy *cp = cluster_copy_get();
    if (!cp)
        return true;
    bool ok = false;
    if (cp->backup_id == backup_id) {
        const struct cluster_copy_vol *cv = cluster_copy_vol(cp, vol);
        if (cv && cv->backup_pin_id == backup_id && cv->backup_pin_pos == pin_pos)
            ok = true;
    }
    cluster_copy_put(cp);
    return ok;
}

struct cvol_bk_active {
    uint32_t vol;
    uint64_t backup_id;
    uint64_t cut_p;
    int cut_p_ready;
    uint64_t bkcopy_job_id;
    struct cvol_bk_active *next;
};

struct cvol_bk_done_rec {
    uint32_t vol;
    uint64_t backup_id;
    int32_t status;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
};

static struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int stopping;
    int active_threads;
    struct cvol_bk_active *active;
    struct cvol_bk_done_rec recent[CVOL_BK_RECENT];
    unsigned recent_next;
} BK = {.mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER};

static int cvol_bk_cut_running(uint32_t vol, uint64_t backup_id, void *ctx)
{
    (void)ctx;
    int running = 0;
    pthread_mutex_lock(&BK.mu);
    for (struct cvol_bk_active *a = BK.active; a; a = a->next)
        if (a->vol == vol && a->backup_id == backup_id)
            running = 1;
    pthread_mutex_unlock(&BK.mu);
    return running;
}

struct cvol_bk_work {
    uint32_t vol;
    uint64_t backup_id;
    char target_dir[META_BACKUP_DIR_MAX];
    char vol_dir[PATH_MAX];
    uint8_t cluster_uuid[16];
    uint64_t epoch;
    struct snap_epoch *hist;
    size_t nhist;
    struct cvol_bk_active *slot;
};

struct cvol_bk_cb_ctx {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    struct bkcopy_result res;
    int got;
};

static void cvol_bk_done_cb(void *ctx, const struct bkcopy_result *res)
{
    struct cvol_bk_cb_ctx *c = ctx;
    if (!c)
        return;
    pthread_mutex_lock(&c->mu);
    if (res)
        c->res = *res;
    c->got = 1;
    pthread_cond_broadcast(&c->cv);
    pthread_mutex_unlock(&c->mu);
}

/* The PIN doubles as the worker's sign of life: `start` carries the bytes its copy has moved, `rid` a counter that
 * moves with every step of it (a skipped file too). The Raft leader replaces a worker whose counter stands still
 * while another node leads the volume, and shows the bytes in `backup status`. */
static void cvol_bk_send_pin(uint32_t vol, uint64_t backup_id, uint64_t p, uint64_t bytes, uint64_t ticks)
{
    struct cluster_vmsg vm;
    memset(&vm, 0, sizeof vm);
    vm.kind = CL_VMSG_BACKUP_PIN;
    vm.volume = vol;
    vm.epoch = backup_id;
    vm.durable = p;
    vm.start = bytes;
    vm.rid = ticks;
    vm.to = 0; /* current Raft leader */
    cluster_vol_msg(&vm);
}

static void cvol_bk_send_result(uint32_t vol, uint64_t backup_id, int32_t rc, uint64_t copied, uint64_t skipped)
{
    struct cluster_vmsg vm;
    memset(&vm, 0, sizeof vm);
    vm.kind = CL_VMSG_BACKUP_RESULT;
    vm.volume = vol;
    vm.epoch = backup_id;
    vm.start = (uint64_t)(int64_t)rc;
    vm.rid = copied;
    vm.last_epoch = skipped;
    vm.to = 0; /* current Raft leader */
    cluster_vol_msg(&vm);
}

static void *cvol_backup_worker(void *arg)
{
    struct cvol_bk_work *w = arg;
    int32_t final_rc = TSDB_ERR_UNAVAILABLE;
    uint64_t bytes_copied = 0, bytes_skipped = 0;
    char cut_base[PATH_MAX];
    int cut_taken = 0;
    int local_prepin = 0;
    bks_store *st = NULL;
    int lfd = -1;

    /* Build cut base <parent_of_vol_dir>/v<vol>.bkwork so leader failover reopen of v<vol> never deletes our cut. */
    const char *slash = strrchr(w->vol_dir, '/');
    if (!slash || slash == w->vol_dir) {
        final_rc = TSDB_ERR_INVALID;
        goto finish;
    }
    size_t plen = (size_t)(slash - w->vol_dir);
    if (plen + 32 >= sizeof cut_base) {
        final_rc = TSDB_ERR_INVALID;
        goto finish;
    }
    snprintf(cut_base, sizeof cut_base, "%.*s/v%" PRIu32 ".bkwork", (int)plen, w->vol_dir, w->vol);

    /* Assert local pre-pin BEFORE bk_cut() so EC GC cannot delete chunks captured in the cut before META_OP_BACKUP_PIN
     * commits in Raft. Held until the Raft pin is observed committed (or worker exits). */
    cvol_prepin_acquire(w->vol);
    local_prepin = 1;

    /* Step 1: Take hard-linked cut of live volume engine, then release engine ref immediately. */
    struct eng *db = tsdb_cvol_ref(M.t, w->vol);
    if (!db) {
        final_rc = TSDB_ERR_UNAVAILABLE;
        goto finish;
    }
    struct bk_cut_info ci;
    memset(&ci, 0, sizeof ci);
    ci.hist = w->hist;
    ci.nhist = w->nhist;
    ci.epoch = w->epoch;
    /* Whether the cut can hold settled (.ec) parts is the engine's to say (META requires=cluster,ec), never the volume
     * record's redundancy: an EC volume under conversion to replicas is a replicas volume in the record from RECORD on,
     * while its .ec parts stay live until REENCODE has rewritten them. */
    bool cluster_ec = db->ec_cluster;
    int rc = bk_cut(db, cut_base, w->backup_id, &ci);
    tsdb_cvol_unref(&db);
    if (rc != 0) {
        say("volume %" PRIu32 ": backup %" PRIu64 " bk_cut failed: %s", w->vol, w->backup_id, tsdb_strerror(rc));
        final_rc = rc;
        goto finish;
    }
    say("volume %" PRIu32 ": backup %" PRIu64 " cut taken at P=%" PRIu64 " (%s)", w->vol, w->backup_id, ci.p, ci.path);
    cut_taken = 1;

    pthread_mutex_lock(&BK.mu);
    w->slot->cut_p = ci.p;
    w->slot->cut_p_ready = 1;
    pthread_mutex_unlock(&BK.mu);

    /* Step 2: Request and await committed META_OP_BACKUP_PIN(vol, backup_id, P). */
    cvol_bk_send_pin(w->vol, w->backup_id, ci.p, 0, 0);
    int pinned = 0;
    for (int iter = 0; iter < 400; iter++) { /* up to 20 s */
        pthread_mutex_lock(&BK.mu);
        int stp = BK.stopping;
        pthread_mutex_unlock(&BK.mu);
        if (stp) {
            final_rc = TSDB_ERR_UNAVAILABLE;
            goto finish;
        }
        const struct cluster_copy *cp = cluster_copy_get();
        if (cp) {
            if (cp->backup_id == w->backup_id) {
                const struct cluster_copy_vol *cv = cluster_copy_vol(cp, w->vol);
                if (cv && cv->backup_pin_id == w->backup_id && cv->backup_pin_pos == ci.p)
                    pinned = 1;
            } else if (cp->backup_id != 0 || cp->last_backup_id == w->backup_id) {
                cluster_copy_put(cp);
                final_rc = TSDB_ERR_UNAVAILABLE;
                goto finish;
            }
            cluster_copy_put(cp);
        }
        if (pinned)
            break;
        if (iter > 0 && (iter % 20) == 0)
            cvol_bk_send_pin(w->vol, w->backup_id, ci.p, 0, 0);
        struct timespec ts = {0, 50 * 1000000L};
        nanosleep(&ts, NULL);
    }
    if (!pinned) {
        say("volume %" PRIu32 ": backup %" PRIu64 " pin did not commit in time", w->vol, w->backup_id);
        final_rc = TSDB_ERR_UNAVAILABLE;
        goto finish;
    }
    /* Raft pin is now committed; hand off EC GC protection from local pre-pin to committed cluster metadata. */
    cvol_prepin_release(w->vol);
    local_prepin = 0;

#ifdef TSDB_TEST_HOOKS
    /* Test hook (TSDB_CVOL_TEST=backup_hold_file=1): pause mid-copy after cut+pin while <M.dir>/backup_hold exists. */
    if (M.backup_hold_file) {
        char hpath[4200], mpath[4200];
        snprintf(hpath, sizeof hpath, "%s/backup_hold", M.dir);
        snprintf(mpath, sizeof mpath, "%s/backup_in_copy", M.dir);
        int touched = 0;
        while (access(hpath, F_OK) == 0) {
            if (!touched) {
                int mfd = open(mpath, O_WRONLY | O_CREAT | O_TRUNC, 0644);
                if (mfd >= 0)
                    close(mfd);
                touched = 1;
            }
            pthread_mutex_lock(&BK.mu);
            int stp = BK.stopping;
            pthread_mutex_unlock(&BK.mu);
            if (stp || !cvol_bk_pin_valid(w->vol, w->backup_id, ci.p)) {
                final_rc = TSDB_ERR_UNAVAILABLE;
                goto finish;
            }
            struct timespec ts = {0, 20 * 1000000L};
            nanosleep(&ts, NULL);
        }
    }
#endif

    if (!cvol_bk_pin_valid(w->vol, w->backup_id, ci.p)) {
        say("volume %" PRIu32 ": backup %" PRIu64 " pin revoked before copy; aborting worker", w->vol, w->backup_id);
        final_rc = TSDB_ERR_UNAVAILABLE;
        goto finish;
    }

    /* Step 3: Open target store, hold shared lock, submit copy to bkcopy worker (auto-releases cut). */
    rc = bks_open(w->target_dir, w->cluster_uuid, &st);
    if (rc != 0) {
        say("volume %" PRIu32 ": backup %" PRIu64 " bks_open(%s) failed: rc=%d", w->vol, w->backup_id, w->target_dir,
            rc);
        final_rc = rc;
        goto finish;
    }
    lfd = bks_lock_shared(st);
    if (lfd < 0) {
        say("volume %" PRIu32 ": backup %" PRIu64 " bks_lock_shared failed: rc=%d", w->vol, w->backup_id, lfd);
        final_rc = lfd;
        goto finish;
    }

    struct cvol_bk_cb_ctx cb;
    memset(&cb, 0, sizeof cb);
    pthread_mutex_init(&cb.mu, NULL);
    tsdb_cond_init_mono(&cb.cv);
    struct bkcopy_job bjob;
    memset(&bjob, 0, sizeof bjob);
    bjob.store = st;
    bjob.backup_id = w->backup_id;
    snprintf(bjob.vol_dir, sizeof bjob.vol_dir, "%s", cut_base);
    snprintf(bjob.cut_dir, sizeof bjob.cut_dir, "%s", ci.path);
    bjob.cluster_ec = cluster_ec;
    if (cluster_ec && chunkpeer_cluster()) {
        bjob.has_chunk_ops = true;
        bjob.chunk_ops.open_source = cp_bk_open_source;
        bjob.chunk_ops.close_source = cp_bk_close_source;
        bjob.chunk_ops.ctx = chunkpeer_cluster();
    }
    bjob.done = cvol_bk_done_cb;
    bjob.done_ctx = &cb;

    uint64_t jid = 0;
    pthread_mutex_lock(&BK.mu);
    int stp = BK.stopping;
    struct bkcopy *bc = M.bkcopy;
    if (!stp && bc)
        rc = bkcopy_submit(bc, &bjob, &jid);
    else
        rc = TSDB_ERR_UNAVAILABLE;
    if (rc == 0)
        w->slot->bkcopy_job_id = jid;
    pthread_mutex_unlock(&BK.mu);
    if (rc != 0) {
        pthread_cond_destroy(&cb.cv);
        pthread_mutex_destroy(&cb.mu);
        final_rc = rc;
        goto finish;
    }
    /* bkcopy now owns bk_release(cut_base, w->backup_id) on both success and failure/cancel. */
    cut_taken = 0;

    /* Monitor pin/backup validity while copying so a revoked worker cancels before writing v<N>.man. */
    int cancelled = 0;
    pthread_mutex_lock(&cb.mu);
    while (!cb.got) {
        tsdb_cond_timedwait_ms(&cb.cv, &cb.mu, 100);
        if (cb.got)
            break;
        pthread_mutex_unlock(&cb.mu);
        pthread_mutex_lock(&BK.mu);
        int stopping_now = BK.stopping;
        pthread_mutex_unlock(&BK.mu);
        if (!cancelled && (stopping_now || !cvol_bk_pin_valid(w->vol, w->backup_id, ci.p))) {
            cancelled = 1;
            say("volume %" PRIu32 ": backup %" PRIu64 " pin revoked or stopping; cancelling copy", w->vol, w->backup_id);
            (void)bkcopy_cancel(bc, jid);
        }
        pthread_mutex_lock(&cb.mu);
    }
    int got = cb.got;
    struct bkcopy_result bres = cb.res;
    pthread_mutex_unlock(&cb.mu);
    pthread_cond_destroy(&cb.cv);
    pthread_mutex_destroy(&cb.mu);

    if (got) {
        final_rc = bres.status;
        bytes_copied = bres.stats.bytes_copied;
        bytes_skipped = bres.stats.bytes_skipped;
        if (final_rc != 0)
            say("volume %" PRIu32 ": backup %" PRIu64 " bkcopy failed: %s (rc=%d)", w->vol, w->backup_id,
                bres.err[0] ? bres.err : tsdb_strerror(final_rc), final_rc);
    } else {
        final_rc = TSDB_ERR_UNAVAILABLE;
    }

finish:
    if (local_prepin)
        cvol_prepin_release(w->vol);
    if (cut_taken)
        (void)bk_release(cut_base, w->backup_id);
    if (lfd >= 0)
        bks_unlock(lfd);
    if (st)
        bks_close(st);

    pthread_mutex_lock(&BK.mu);
    int send_res = !BK.stopping;
    struct cvol_bk_active **pp = &BK.active;
    while (*pp) {
        if (*pp == w->slot) {
            *pp = w->slot->next;
            break;
        }
        pp = &(*pp)->next;
    }
    /* Cache only successful completions so a retry on this node re-runs instead of replaying a cached error. */
    if (send_res && final_rc == 0) {
        BK.recent[BK.recent_next % CVOL_BK_RECENT] = (struct cvol_bk_done_rec){
            .vol = w->vol,
            .backup_id = w->backup_id,
            .status = 0,
            .bytes_copied = bytes_copied,
            .bytes_skipped = bytes_skipped,
        };
        BK.recent_next++;
    }
    BK.active_threads--;
    if (BK.active_threads == 0)
        pthread_cond_broadcast(&BK.cv);
    pthread_mutex_unlock(&BK.mu);

    if (send_res)
        cvol_bk_send_result(w->vol, w->backup_id, final_rc, bytes_copied, bytes_skipped);

    free(w->slot);
    free(w->hist);
    free(w);
    return NULL;
}

int cvol_backup_check_replay(uint32_t vol, uint64_t backup_id)
{
    int found = 0;
    int resend_pin = 0;
    uint64_t pin_p = 0, pin_bytes = 0, pin_ticks = 0;
    int resend_done = 0;
    struct cvol_bk_done_rec rec;
    memset(&rec, 0, sizeof rec);

    pthread_mutex_lock(&BK.mu);
    for (struct cvol_bk_active *a = BK.active; a; a = a->next) {
        if (a->vol == vol && a->backup_id == backup_id) {
            found = 1;
            if (a->cut_p_ready) {
                resend_pin = 1;
                pin_p = a->cut_p;
                if (a->bkcopy_job_id && M.bkcopy)
                    (void)bkcopy_progress(M.bkcopy, a->bkcopy_job_id, &pin_bytes, &pin_ticks);
            }
            break;
        }
    }
    if (!found) {
        for (unsigned i = 0; i < CVOL_BK_RECENT; i++) {
            if (BK.recent[i].backup_id == backup_id && BK.recent[i].vol == vol) {
                found = 1;
                resend_done = 1;
                rec = BK.recent[i];
                break;
            }
        }
    }
    pthread_mutex_unlock(&BK.mu);

    if (resend_pin)
        cvol_bk_send_pin(vol, backup_id, pin_p, pin_bytes, pin_ticks);
    else if (resend_done)
        cvol_bk_send_result(rec.vol, rec.backup_id, rec.status, rec.bytes_copied, rec.bytes_skipped);
    return found;
}

void cvol_backup_forget_recent(uint32_t vol, uint64_t backup_id)
{
    pthread_mutex_lock(&BK.mu);
    for (unsigned i = 0; i < CVOL_BK_RECENT; i++)
        if (BK.recent[i].backup_id == backup_id && BK.recent[i].vol == vol)
            memset(&BK.recent[i], 0, sizeof BK.recent[i]);
    pthread_mutex_unlock(&BK.mu);
}

void cvol_backup_start(uint32_t vol, uint64_t backup_id, const char *target_dir, const char *vol_dir,
                       const uint8_t cluster_uuid[16], uint64_t epoch, struct snap_epoch *hist, size_t nhist)
{
    if (!backup_id || !target_dir || !target_dir[0] || !vol_dir || !vol_dir[0]) {
        free(hist);
        return;
    }
    if (cvol_backup_check_replay(vol, backup_id)) {
        free(hist);
        return;
    }

    struct cvol_bk_active *slot = calloc(1, sizeof *slot);
    struct cvol_bk_work *w = calloc(1, sizeof *w);
    if (!slot || !w) {
        free(slot);
        free(w);
        free(hist);
        cvol_bk_send_result(vol, backup_id, TSDB_ERR_NOMEM, 0, 0);
        return;
    }
    slot->vol = vol;
    slot->backup_id = backup_id;
    w->vol = vol;
    w->backup_id = backup_id;
    snprintf(w->target_dir, sizeof w->target_dir, "%s", target_dir);
    snprintf(w->vol_dir, sizeof w->vol_dir, "%s", vol_dir);
    memcpy(w->cluster_uuid, cluster_uuid, 16);
    w->epoch = epoch;
    w->hist = hist;
    w->nhist = nhist;
    w->slot = slot;

    pthread_mutex_lock(&BK.mu);
    if (BK.stopping || !M.bkcopy) {
        pthread_mutex_unlock(&BK.mu);
        free(slot);
        free(hist);
        free(w);
        return;
    }
    /* Double-check deduplication under lock. */
    for (struct cvol_bk_active *a = BK.active; a; a = a->next) {
        if (a->vol == vol && a->backup_id == backup_id) {
            pthread_mutex_unlock(&BK.mu);
            free(slot);
            free(hist);
            free(w);
            return;
        }
    }
    slot->next = BK.active;
    BK.active = slot;
    BK.active_threads++;
    pthread_mutex_unlock(&BK.mu);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    if (pthread_create(&th, &attr, cvol_backup_worker, w) != 0) {
        pthread_attr_destroy(&attr);
        pthread_mutex_lock(&BK.mu);
        struct cvol_bk_active **pp = &BK.active;
        while (*pp) {
            if (*pp == slot) {
                *pp = slot->next;
                break;
            }
            pp = &(*pp)->next;
        }
        BK.active_threads--;
        if (BK.active_threads == 0)
            pthread_cond_broadcast(&BK.cv);
        pthread_mutex_unlock(&BK.mu);
        free(slot);
        free(hist);
        free(w);
        cvol_bk_send_result(vol, backup_id, TSDB_ERR_IO, 0, 0);
        return;
    }
    pthread_attr_destroy(&attr);
}

void cvol_backup_stop(void)
{
    pthread_mutex_lock(&BK.mu);
    BK.stopping = 1;
    if (M.bkcopy) {
        for (struct cvol_bk_active *a = BK.active; a; a = a->next)
            if (a->bkcopy_job_id)
                (void)bkcopy_cancel(M.bkcopy, a->bkcopy_job_id);
    }
    while (BK.active_threads > 0)
        pthread_cond_wait(&BK.cv, &BK.mu);
    struct bkcopy *bc = M.bkcopy;
    M.bkcopy = NULL;
    memset(BK.recent, 0, sizeof BK.recent);
    BK.recent_next = 0;
    pthread_mutex_unlock(&BK.mu);
    if (bc)
        bkcopy_destroy(bc);
}


struct cvol_restore_job {
    struct cluster_volcmd cmd;
    uint32_t from;
};

struct cvol_restore_inst_ctx {
    const struct cluster_volcmd *cmd;
    char root[PATH_MAX];
    char err[256];
};

static int cvol_restore_inst_fn(void *ctx, const struct snap_ident *id, int had_engine, const struct repld_end *end)
{
    (void)had_engine;
    (void)end;
    struct cvol_restore_inst_ctx *ic = ctx;
    return restore_install_vol(ic->root, ic->cmd->volume, ic->cmd->restore_dir, ic->cmd->restore_uuid,
                               ic->cmd->epoch, id, ic->err, sizeof ic->err);
}

static void restore_busy_clear_locked(uint32_t vol)
{
    for (uint32_t i = 0; i < M.nrestore_busy; i++) {
        if (M.restore_busy[i] == vol) {
            M.restore_busy[i] = M.restore_busy[--M.nrestore_busy];
            break;
        }
    }
}

static void *cvol_restore_worker(void *arg)
{
    struct cvol_restore_job *j = arg;
    struct cluster_volcmd cmd = j->cmd;
    uint32_t from = j->from;
    free(j);

    struct cvol_restore_inst_ctx ic;
    memset(&ic, 0, sizeof ic);
    ic.cmd = &cmd;

    int rc = CVOL_NOT_TAKEN;
    for (int tries = 0; tries < 50; tries++) {
        pthread_mutex_lock(&M.mu);
        if (M.stop || (cmd.node && cmd.node != M.self)) {
            pthread_mutex_unlock(&M.mu);
            break;
        }
        const struct mvol *m = mv_get(cmd.volume);
        int st = m ? m->state : MV_NONE;
        uint64_t mrid = m ? m->rec_rid : 0;
        if (m && m->disk_root[0])
            snprintf(ic.root, sizeof ic.root, "%s", m->disk_root);
        else
            snprintf(ic.root, sizeof ic.root, "%s", M.dir);
        pthread_mutex_unlock(&M.mu);

        if (cmd.arg && mrid && mrid != cmd.arg)
            break; /* stale command for another replica identity */
        if ((st == MV_OPEN || st == MV_WAIT) && (!cmd.arg || mrid == cmd.arg)) {
            rc = 0; /* already installed */
            break;
        }
        if (st == MV_RESTORING && (!cmd.arg || mrid == cmd.arg)) {
            rc = cvol_install(cmd.volume, cvol_restore_inst_fn, &ic);
            break;
        }
        usleep(20000);
    }

    if (rc != CVOL_NOT_TAKEN) {
        if (rc == 0)
            say("volume %" PRIu32 ": restored from backup %" PRIu64 " into %s", cmd.volume, cmd.epoch, ic.root);
        else
            say("volume %" PRIu32 ": restore install failed: %s", cmd.volume,
                ic.err[0] ? ic.err : tsdb_strerror(rc));
        struct cluster_vmsg vm;
        memset(&vm, 0, sizeof vm);
        vm.kind = CL_VMSG_RESTORE_DONE;
        vm.volume = cmd.volume;
        vm.epoch = cmd.epoch;
        vm.rid = cmd.arg;
        vm.start = (uint64_t)(int64_t)rc;
        vm.to = from;
        cluster_vol_msg(&vm);
    }

    pthread_mutex_lock(&M.mu);
    restore_busy_clear_locked(cmd.volume);
    M.restore_active--;
    if (M.restore_active == 0)
        pthread_cond_broadcast(&M.restore_cv);
    pthread_mutex_unlock(&M.mu);
    return NULL;
}

static void cvol_volcmd(void *arg, const struct cluster_volcmd *c, uint32_t from)
{
    if (!c || c->kind != CL_VOLCMD_RESTORE) {
        repld_volcmd(arg, c, from);
        return;
    }
    pthread_mutex_lock(&M.mu);
    if (M.stop || !M.started) {
        pthread_mutex_unlock(&M.mu);
        return;
    }
    for (uint32_t i = 0; i < M.nrestore_busy; i++) {
        if (M.restore_busy[i] == c->volume) {
            pthread_mutex_unlock(&M.mu);
            return; /* already installing this volume */
        }
    }
    if (M.nrestore_busy >= CLUSTER_REPORT_VOLS) {
        pthread_mutex_unlock(&M.mu);
        return;
    }
    struct cvol_restore_job *j = calloc(1, sizeof *j);
    if (!j) {
        pthread_mutex_unlock(&M.mu);
        return;
    }
    j->cmd = *c;
    j->from = from;
    M.restore_busy[M.nrestore_busy++] = c->volume;
    M.restore_active++;
    pthread_mutex_unlock(&M.mu);

    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    if (pthread_create(&th, &attr, cvol_restore_worker, j) != 0) {
        pthread_attr_destroy(&attr);
        free(j);
        pthread_mutex_lock(&M.mu);
        restore_busy_clear_locked(c->volume);
        M.restore_active--;
        if (M.restore_active == 0)
            pthread_cond_broadcast(&M.restore_cv);
        pthread_mutex_unlock(&M.mu);
        return;
    }
    pthread_attr_destroy(&attr);
}


void cvol_stop(void)
{
    if (!M.started)
        return;
    cvol_backup_stop();
    cluster_set_salvage_handler(NULL, NULL);
    pthread_mutex_lock(&M.mu);
    M.stop = 1;
    pthread_cond_signal(&M.cv);
    pthread_cond_signal(&M.feed_cv);
    while (M.salvage_active > 0) { /* one that waits for replicas would wait for ever: nothing brings them back now */
        pthread_mutex_unlock(&M.mu);
        if (M.mutant != 5)
            repld_end_waits();
        usleep(20000);
        pthread_mutex_lock(&M.mu);
    }
    while (M.restore_active > 0)
        pthread_cond_wait(&M.restore_cv, &M.mu);
    pthread_mutex_unlock(&M.mu);
    pthread_join(M.th, NULL);
    pthread_join(M.feed_th, NULL);
    pthread_mutex_lock(&M.op); /* an install inside repld_close is waited for; later ones take nothing */
    M.inst_closed = 1;
    pthread_mutex_unlock(&M.op);
    M.started = 0;
    repld_stop(); /* after the cluster thread (tsdbd stops it first) and the manager: nothing opens or updates */
    pthread_mutex_lock(&BK.mu);
    BK.stopping = 0;
    pthread_mutex_unlock(&BK.mu);
}
